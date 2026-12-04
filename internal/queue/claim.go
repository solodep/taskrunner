package queue

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Claim заодно закрывает просроченные последние попытки, даже если очередь пустая.
func Claim(ctx context.Context, db TransactionStarter, worker string, lease time.Duration) (*Task, error) {
	if strings.TrimSpace(worker) == "" {
		return nil, errors.New("empty worker id")
	}
	if lease.Microseconds() <= 0 {
		return nil, errors.New("lease < 1us")
	}
	// Если ответ на COMMIT потерялся, сначала сверяем эту выдачу, прежде чем брать новую задачу.
	var tentative *Task
	var eventID int64
	for pass := 0; ; pass++ {
		// На реконсиляцию нужен отдельный таймаут, если первый COMMIT отвалился по дедлайну.
		txCtx, cancel := context.WithTimeout(ctx, transactionTimeout)
		claimed, err := claimWithLockWait(txCtx, db, worker, lease, tentative, &eventID)
		cancel()
		if err == nil {
			return claimed, nil
		}
		// claimNext возвращает задачу только после записи события claimed.
		if pass != 0 || claimed == nil || ctx.Err() != nil || (!commitOutcomeUnknown(err) && !TemporaryDBError(err)) {
			return nil, err
		}
		tentative = claimed
		if !errors.Is(err, context.DeadlineExceeded) {
			if sleepErr := sleepWithJitter(ctx, 25*time.Millisecond); sleepErr != nil {
				return nil, sleepErr
			}
		}
	}
}

func claimWithLockWait(ctx context.Context, db TransactionStarter, worker string, lease time.Duration, tentative *Task, eventID *int64) (*Task, error) {
	for delay := 25 * time.Millisecond; ; delay = min(2*delay, 250*time.Millisecond) {
		var claimed *Task
		err := runQueueTx(ctx, db, func(tx pgx.Tx) error {
			if tentative != nil {
				confirmed, err := confirmedClaim(ctx, tx, *tentative, *eventID)
				if err != nil {
					return err
				}
				if confirmed {
					claimed = tentative
					return nil
				}
			}
			var err error
			claimed, err = claimNext(ctx, tx, worker, lease, eventID)
			return err
		})
		if err == nil || claimed != nil || !isLockTimeout(err) {
			return claimed, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
}

func confirmedClaim(ctx context.Context, tx pgx.Tx, task Task, eventID int64) (bool, error) {
	reason, err := ownership(ctx, tx, task)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil || reason != "" {
		return false, err
	}
	// После отката другой опрос с тем же worker_id мог получить тот же attempt,
	// поэтому отличаем свой захват по event_id.
	return eventRecorded(ctx, tx, task.ID, eventID)
}

func claimNext(ctx context.Context, tx pgx.Tx, worker string, lease time.Duration, eventID *int64) (*Task, error) {
	// statement_timestamp() стабилен на время запроса, поэтому планировщик использует индекс по lease_until.
	_, err := tx.Exec(ctx, `WITH exhausted AS (
            SELECT id, worker_id FROM tasks WHERE status = 'running' AND attempt = max_attempts
                AND lease_until <= statement_timestamp()
            ORDER BY lease_until, id LIMIT 16 FOR UPDATE SKIP LOCKED
        ), closed AS (
            UPDATE tasks t SET status = 'failed', worker_id = NULL, lease_until = NULL
            FROM exhausted e WHERE t.id = e.id RETURNING t.id, t.attempt, e.worker_id
        )
        INSERT INTO task_events(task_id, event_type, worker_id, attempt, detail)
        SELECT id, 'failed', worker_id, attempt, 'attempt limit reached after expiry' FROM closed`)
	if err != nil {
		return nil, err
	}

	// Засекаем локальный дедлайн до SQL, чтобы учесть задержку самой транзакции.
	task := Task{Worker: worker, RenewBy: time.Now().Add(lease)}
	err = tx.QueryRow(ctx, `WITH candidate AS (
            SELECT id, attempt + 1 AS next_attempt FROM tasks
            WHERE status IN ('queued', 'running') AND attempt < max_attempts
                AND (status = 'queued' OR lease_until <= clock_timestamp())
            ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
        ), grant_event AS (
            INSERT INTO task_events(task_id, event_type, attempt, worker_id)
            SELECT id, 'claimed', next_attempt, $1 FROM candidate
            RETURNING task_id, attempt, event_id
        )
        UPDATE tasks t SET status = 'running', worker_id = $1, attempt = e.attempt,
            lease_until = clock_timestamp() + $2::bigint * interval '1 microsecond'
        FROM grant_event e WHERE t.id = e.task_id RETURNING t.id::text, t.dataset, t.attempt, e.event_id`,
		worker, lease.Microseconds()).Scan(&task.ID, &task.Dataset, &task.Attempt, eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &task, nil
}
