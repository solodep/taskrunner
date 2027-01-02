package worker

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	mrand "math/rand/v2"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/model"
	"github.com/solodep/taskrunner/internal/queue"
)

// Пауза между опросами пустой очереди по умолчанию.
const DefaultPollInterval = 300 * time.Millisecond

// Время на завершение активной задачи при остановке (0 = прерываем сразу).
const DefaultShutdownGrace time.Duration = 0

const DefaultTaskTimeout = time.Minute

var ErrTaskTimeout = errors.New("task computation timed out")
var errComputeStuck = errors.New("computation ignored cancellation")

type Options struct {
	Once            bool
	Lease           time.Duration
	PollInterval    time.Duration
	MaxPollInterval time.Duration
	ShutdownGrace   time.Duration
	TaskTimeout     time.Duration
	HealthAddr      string
}

// Ошибка расчета, которую уже удалось записать в БД со статусом failed.
var errComputeFailed = errors.New("task computation failed")

type ComputeFunc func(context.Context, string) (model.Result, error)

func Run(ctx context.Context, once bool, lease time.Duration, compute ComputeFunc) error {
	return RunWithPollInterval(ctx, once, lease, DefaultPollInterval, compute)
}

func RunWithPollInterval(ctx context.Context, once bool, lease, pollInterval time.Duration, compute ComputeFunc) error {
	return RunWithGrace(ctx, once, lease, pollInterval, DefaultShutdownGrace, compute)
}

// RunWithGrace опрашивает очередь и при отмене ctx в режиме демона дает текущей задаче до shutdownGrace.
func RunWithGrace(ctx context.Context, once bool, lease, pollInterval, shutdownGrace time.Duration, compute ComputeFunc) error {
	return RunWithOptions(ctx, Options{Once: once, Lease: lease, PollInterval: pollInterval,
		ShutdownGrace: shutdownGrace, TaskTimeout: DefaultTaskTimeout}, compute)
}

func RunWithOptions(ctx context.Context, opts Options, compute ComputeFunc) error {
	once, lease, pollInterval := opts.Once, opts.Lease, opts.PollInterval
	if lease < time.Millisecond {
		return errors.New("lease < 1ms")
	}
	if pollInterval <= 0 {
		return errors.New("poll interval <= 0")
	}
	if opts.MaxPollInterval == 0 {
		opts.MaxPollInterval = pollInterval
	}
	if opts.MaxPollInterval < pollInterval {
		return errors.New("max poll interval < poll interval")
	}
	if opts.TaskTimeout <= 0 {
		return errors.New("task timeout <= 0")
	}
	if opts.ShutdownGrace < 0 {
		return errors.New("shutdown grace < 0")
	}
	if compute == nil {
		return errors.New("compute is nil")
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
	if pod := os.Getenv("TASKRUNNER_POD_NAME"); pod != "" {
		workerID = pod + "/" + workerID
	}

	var activity *activityMonitor
	if !once {
		activity = newActivityMonitor(opts)
		stop, err := activity.start(ctx, db, workerID, opts.HealthAddr)
		if err != nil {
			return err
		}
		defer stop()
	}
	for {
		task, err := queue.Claim(ctx, db, workerID, lease)
		if err == nil {
			activity.record()
		}
		if err == nil && task != nil {
			pollInterval = opts.PollInterval
			err = processWithGrace(ctx, db, *task, opts, compute, activity)
			if errors.Is(err, errComputeStuck) {
				// Не накапливаем горутины, которые продолжили работу после отмены.
				return err
			}
			if errors.Is(err, errComputeFailed) || errors.Is(err, ErrTaskTimeout) {
				slog.Error("task failed", "worker", workerID, "task", task.ID, "attempt", task.Attempt, "err", err)
				if !once {
					continue
				}
			} else {
				slog.Info("attempt done", "worker", workerID, "task", task.ID, "attempt", task.Attempt, "err", err)
			}
		}
		if once {
			return err
		}
		if errors.Is(err, queue.ErrResultConflict) {
			slog.Error("result conflict", "worker", workerID, "err", err)
			continue
		}
		if err != nil && !errors.Is(err, queue.ErrOwnershipLost) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !queue.TemporaryDBError(err) {
				return err
			}
			backoff := 500*time.Millisecond + mrand.N(time.Second)
			slog.Warn("db error, retry", "worker", workerID, "backoff", backoff, "err", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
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
				pollInterval += min(pollInterval, opts.MaxPollInterval-pollInterval)
			}
		}
	}
}

func processWithGrace(ctx context.Context, db *pgxpool.Pool, task queue.Task, opts Options, compute ComputeFunc, activity *activityMonitor) error {
	grace := opts.ShutdownGrace
	if opts.Once || grace <= 0 {
		return process(ctx, db, task, opts, compute, activity)
	}
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()

	done := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-done:
			return
		case <-ctx.Done():
			slog.Info("draining active task", "task", task.ID, "grace", grace)
			timer := time.NewTimer(grace)
			defer timer.Stop()
			select {
			case <-done:
			case <-timer.C:
				slog.Warn("grace timeout, cancel task", "task", task.ID)
				cancelWork()
			}
		}
	}()

	err := process(workCtx, db, task, opts, compute, activity)
	close(done)
	<-watchDone
	return err
}

// Process выполняет задачу, продлевает лиз и фиксирует результат в БД.
func Process(ctx context.Context, db *pgxpool.Pool, task queue.Task, lease time.Duration, compute ComputeFunc) error {
	return process(ctx, db, task, Options{Lease: lease, TaskTimeout: DefaultTaskTimeout}, compute, nil)
}

func process(ctx context.Context, db *pgxpool.Pool, task queue.Task, opts Options, compute ComputeFunc, activity *activityMonitor) (retErr error) {
	lease := opts.Lease
	if lease < 3*time.Microsecond {
		return errors.New("lease < 3us")
	}
	if compute == nil {
		return errors.New("compute is nil")
	}
	jobCtx, cancel := context.WithTimeoutCause(ctx, opts.TaskTimeout, ErrTaskTimeout)
	deadline, _ := jobCtx.Deadline()
	done := make(chan struct{})
	var result model.Result
	var computeErr error
	go func() {
		defer close(done)
		result, computeErr = compute(jobCtx, task.Dataset)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
			retErr = fmt.Errorf("%w: %w", errComputeStuck, retErr)
		}
	}()
	interval := lease / 3
	renewBy := task.RenewBy
	next := time.Now().Add(interval)
	if !renewBy.IsZero() {
		// Оставляем запас на повторный heartbeat, если подтверждение Claim пришло с задержкой.
		if due := renewBy.Add(-2 * interval); due.Before(next) {
			next = due
		}
	}
	heartbeat := time.NewTimer(max(0, time.Until(next)))
	defer heartbeat.Stop()
	missedRenewal := false
	for {
		select {
		case <-jobCtx.Done():
			return context.Cause(jobCtx)
		case <-done:
			// Если одновременно готовы оба канала, просроченный результат не принимаем.
			if err := context.Cause(jobCtx); err != nil {
				return err
			}
			if !time.Now().Before(deadline) {
				return ErrTaskTimeout
			}
			cancel()
			// Продолжаем продлевать лиз, пока Finish ждет снятия временных блокировок в БД.
			finishCtx, stopFinish := context.WithCancel(ctx)
			hbDone := make(chan struct{})
			go func() {
				defer close(hbDone)
				for {
					select {
					case <-finishCtx.Done():
						return
					case <-heartbeat.C:
						err := renewStep(finishCtx, db, task, lease, interval, &renewBy, &next)
						if err != nil {
							if finishCtx.Err() != nil || !queue.TemporaryDBError(err) {
								return
							}
							slog.Warn("renew failed in finish", "worker", task.Worker, "task", task.ID, "attempt", task.Attempt, "err", err)
						} else {
							activity.record()
						}
						heartbeat.Reset(max(0, time.Until(next)))
					}
				}
			}()
			err := queue.Finish(ctx, db, task, result, computeErr)
			stopFinish()
			<-hbDone
			if err == nil && computeErr != nil {
				return fmt.Errorf("%w: %w", errComputeFailed, computeErr)
			}
			return err
		case <-heartbeat.C:
			err := renewStep(jobCtx, db, task, lease, interval, &renewBy, &next)
			if cause := context.Cause(jobCtx); cause != nil {
				return cause
			}
			if err != nil {
				if missedRenewal || ctx.Err() != nil || !queue.TemporaryDBError(err) {
					return err
				}
				missedRenewal = true
				slog.Warn("renew failed", "worker", task.Worker, "task", task.ID, "attempt", task.Attempt, "err", err)
			} else {
				activity.record()
				missedRenewal = false
			}
			heartbeat.Reset(max(0, time.Until(next)))
		}
	}
}

func renewStep(ctx context.Context, db *pgxpool.Pool, task queue.Task, lease, interval time.Duration, renewBy, next *time.Time) error {
	started := time.Now()
	renewCtx, stop := context.WithTimeout(ctx, min(interval, 5*time.Second))
	err := queue.Renew(renewCtx, db, task, lease)
	stop()
	if err != nil {
		*next = nextRetryAt(*next, interval, *renewBy)
		return err
	}
	*renewBy = started.Add(lease)
	*next = started.Add(interval)
	return nil
}

// Считаем время следующего повтора heartbeat; если плановый слот уже в прошлом,
// делим остаток лиза, чтобы не жечь попытки с нулевой паузой.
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
