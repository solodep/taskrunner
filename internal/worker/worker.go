package worker

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"taskrunner/internal/orders"
	"taskrunner/internal/queue"
)

const DefaultPollInterval = 300 * time.Millisecond

type ComputeFunc func(context.Context, string) (orders.Result, error)

func Run(ctx context.Context, once bool, lease time.Duration, compute ComputeFunc) error {
	return RunWithPollInterval(ctx, once, lease, DefaultPollInterval, compute)
}

func RunWithPollInterval(ctx context.Context, once bool, lease, pollInterval time.Duration, compute ComputeFunc) error {
	if lease < time.Millisecond {
		return errors.New("lease < 1ms")
	}
	if pollInterval <= 0 {
		return errors.New("poll interval <= 0")
	}
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return fmt.Errorf("set DATABASE_URL")
	}
	db, err := queue.OpenPool(ctx, url, 4)
	if err != nil {
		return err
	}
	defer db.Close()

	id := make([]byte, 16)
	if _, err := crand.Read(id); err != nil {
		return err
	}
	workerID := fmt.Sprintf("%x", id)

	for {
		task, err := queue.Claim(ctx, db, workerID, lease)
		if err == nil && task != nil {
			err = Process(ctx, db, *task, lease, compute)
			log.Printf("worker %s task %s attempt %d err=%v", workerID, task.ID, task.Attempt, err)
		}
		if once {
			return err
		}
		if err != nil && !errors.Is(err, queue.ErrOwnershipLost) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !queue.TemporaryDBError(err) {
				return err
			}
			log.Printf("worker %s db error: %v", workerID, err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
				continue
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if task == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(pollInterval):
			}
		}
	}
}

func Process(ctx context.Context, db *pgxpool.Pool, task queue.Task, lease time.Duration, compute ComputeFunc) error {
	if lease.Microseconds() <= 0 {
		return errors.New("lease < 1us")
	}
	jobCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var result orders.Result
	var computeErr error
	go func() {
		defer close(done)
		result, computeErr = compute(jobCtx, task.Dataset)
	}()
	defer func() { cancel(); <-done }()

	interval := lease / 3
	renewBy := task.RenewBy
	next := time.Now().Add(interval)
	if !renewBy.IsZero() {
		if due := renewBy.Add(-2 * interval); due.Before(next) {
			next = due
		}
	}
	heartbeat := time.NewTimer(max(0, time.Until(next)))
	defer heartbeat.Stop()

	missedRenewal := false
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			if err := ctx.Err(); err != nil {
				return err
			}
			finishCtx, stopFinish := context.WithCancel(ctx)
			hbDone := make(chan struct{})
			go func() {
				defer close(hbDone)
				for {
					select {
					case <-finishCtx.Done():
						return
					case <-heartbeat.C:
						started := time.Now()
						renewCtx, stop := context.WithTimeout(finishCtx, min(interval, 5*time.Second))
						err := queue.Renew(renewCtx, db, task, lease)
						stop()
						if err != nil {
							if finishCtx.Err() != nil || !queue.TemporaryDBError(err) {
								return
							}
							next = nextRetryAt(next, interval, renewBy)
						} else {
							renewBy = started.Add(lease)
							next = started.Add(interval)
						}
						heartbeat.Reset(max(0, time.Until(next)))
					}
				}
			}()
			err := queue.Finish(ctx, db, task, result, computeErr)
			stopFinish()
			<-hbDone
			return err
		case <-heartbeat.C:
			started := time.Now()
			renewCtx, stop := context.WithTimeout(ctx, min(interval, 5*time.Second))
			err := queue.Renew(renewCtx, db, task, lease)
			stop()
			if err != nil {
				if missedRenewal || ctx.Err() != nil || !queue.TemporaryDBError(err) {
					return err
				}
				missedRenewal = true
				next = nextRetryAt(next, interval, renewBy)
				log.Printf("worker %s task %s attempt %d renew err: %v", task.Worker, task.ID, task.Attempt, err)
			} else {
				missedRenewal = false
				renewBy = started.Add(lease)
				next = started.Add(interval)
			}
			heartbeat.Reset(max(0, time.Until(next)))
		}
	}
}

func nextRetryAt(scheduled time.Time, interval time.Duration, renewBy time.Time) time.Time {
	next := scheduled.Add(interval)
	now := time.Now()
	if next.After(now) {
		return next
	}
	backoff := min(interval, 250*time.Millisecond)
	if !renewBy.IsZero() {
		rem := renewBy.Sub(now)
		if rem <= 0 {
			return now
		}
		backoff = min(backoff, rem/3)
	}
	return now.Add(backoff)
}
