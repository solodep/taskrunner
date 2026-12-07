package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Проверяем время отдельным запросом уже после взятия FOR UPDATE (на случай ожидания блокировки).
func ownership(ctx context.Context, tx pgx.Tx, task Task) (string, error) {
	var id string
	if err := tx.QueryRow(ctx, "SELECT id::text FROM tasks WHERE id = $1 FOR UPDATE", task.ID).Scan(&id); err != nil {
		return "", err
	}
	var reason string
	err := tx.QueryRow(ctx, `SELECT CASE
        WHEN attempt <> $2 THEN 'stale attempt'
        WHEN status <> 'running' THEN 'task is ' || status
        WHEN worker_id <> $3 THEN 'different owner'
        WHEN lease_until <= clock_timestamp() THEN 'lease expired'
        ELSE '' END FROM tasks WHERE id = $1`, task.ID, task.Attempt, task.Worker).Scan(&reason)
	return reason, err
}

func Renew(ctx context.Context, db TransactionStarter, task Task, lease time.Duration) error {
	if lease.Microseconds() <= 0 {
		return errors.New("lease < 1us")
	}
	txCtx, cancel := context.WithTimeout(ctx, transactionTimeout)
	defer cancel()
	for delay := 25 * time.Millisecond; ; delay = min(2*delay, 250*time.Millisecond) {
		lockWaitFailed := false
		err := runQueueTx(txCtx, db, func(tx pgx.Tx) error {
			reason, err := ownership(txCtx, tx, task)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: task not found", ErrOwnershipLost)
			}
			if err != nil {
				lockWaitFailed = isLockTimeout(err)
				return err
			}
			if reason != "" {
				return fmt.Errorf("%w: %s", ErrOwnershipLost, reason)
			}
			if err := record(txCtx, tx, task, "renewed", ""); err != nil {
				return err
			}
			tag, err := tx.Exec(txCtx, `UPDATE tasks SET lease_until = clock_timestamp() + $2::bigint * interval '1 microsecond'
            WHERE id = $1 AND lease_until > clock_timestamp()`, task.ID, lease.Microseconds())
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return fmt.Errorf("%w: lease expired", ErrOwnershipLost)
			}
			return nil
		})
		if err == nil || !lockWaitFailed {
			return err
		}
		select {
		case <-txCtx.Done():
			return txCtx.Err()
		case <-time.After(delay):
		}
	}
}
