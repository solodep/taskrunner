package queue

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func Claim(ctx context.Context, db TransactionStarter, worker string, lease time.Duration) (*Task, error) {
	if strings.TrimSpace(worker) == "" {
		return nil, errors.New("empty worker id")
	}
	if lease.Microseconds() <= 0 {
		return nil, errors.New("lease < 1us")
	}
	var claimed *Task
	err := retryTx(ctx, db, 3, func(tx pgx.Tx) error {
		var err error
		claimed, err = claimNext(ctx, tx, worker, lease)
		return err
	})
	return claimed, err
}

func claimNext(ctx context.Context, tx pgx.Tx, worker string, lease time.Duration) (*Task, error) {
	_, err := tx.Exec(ctx, `WITH exhausted AS (
            SELECT id, worker_id FROM tasks WHERE status = 'running' AND attempt = max_attempts
                AND lease_until <= clock_timestamp()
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

	task := Task{Worker: worker, RenewBy: time.Now().Add(lease)}
	err = tx.QueryRow(ctx, `WITH candidate AS (
            SELECT id, attempt + 1 AS next_attempt FROM tasks
            WHERE status IN ('queued', 'running') AND attempt < max_attempts
                AND (status = 'queued' OR lease_until <= clock_timestamp())
            ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
        ), grant_event AS (
            INSERT INTO task_events(task_id, event_type, attempt, worker_id)
            SELECT id, 'claimed', next_attempt, $1 FROM candidate
            RETURNING task_id, attempt
        )
        UPDATE tasks t SET status = 'running', worker_id = $1, attempt = e.attempt,
            lease_until = clock_timestamp() + $2::bigint * interval '1 microsecond'
        FROM grant_event e WHERE t.id = e.task_id RETURNING t.id::text, t.dataset, t.attempt`,
		worker, lease.Microseconds()).Scan(&task.ID, &task.Dataset, &task.Attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &task, nil
}
