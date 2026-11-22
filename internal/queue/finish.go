package queue

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"taskrunner/internal/orders"
)

func Finish(ctx context.Context, db TransactionStarter, task Task, result orders.Result, computeErr error) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackTx(tx)

	decision := applyFinish(ctx, tx, task, result, computeErr)
	rejected := errors.Is(decision, ErrOwnershipLost) || errors.Is(decision, ErrResultConflict)
	if decision != nil && !rejected {
		return decision
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return decision
}

func applyFinish(ctx context.Context, tx pgx.Tx, task Task, result orders.Result, computeErr error) error {
	var rejection error
	reason, err := ownership(ctx, tx, task)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrOwnershipLost
	}
	if err != nil {
		return err
	}
	if reason == "task is completed" && computeErr == nil {
		var accepted orders.Result
		var owner string
		err = tx.QueryRow(ctx, `SELECT r.order_count, r.total_kopecks, e.worker_id
				FROM results r JOIN task_events e ON e.task_id = r.task_id
					AND e.attempt = r.accepted_attempt AND e.event_type = 'completed'
				WHERE r.task_id = $1 AND r.accepted_attempt = $2`, task.ID, task.Attempt).
			Scan(&accepted.Count, &accepted.TotalKopecks, &owner)
		if errors.Is(err, pgx.ErrNoRows) {
			reason = "stale attempt"
		} else if err != nil {
			return err
		} else {
			switch {
			case owner != task.Worker:
				reason = "different owner"
			case accepted != result:
				reason = "different result"
				rejection = ErrResultConflict
			default:
				return nil
			}
		}
	}
	if reason != "" {
		if rejection == nil {
			rejection = ErrOwnershipLost
		}
		if err := record(ctx, tx, task, "finish_rejected", reason); err != nil {
			return err
		}
		return rejection
	}
	status := "completed"
	detail := ""
	if computeErr != nil {
		status = "failed"
		detail = computeErr.Error()
	} else {
		_, err = tx.Exec(ctx, `INSERT INTO results(task_id, accepted_attempt, order_count, total_kopecks)
                VALUES ($1, $2, $3, $4)`, task.ID, task.Attempt, result.Count, result.TotalKopecks)
		if err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, "UPDATE tasks SET status = $2, worker_id = NULL, lease_until = NULL WHERE id = $1", task.ID, status)
	if err != nil {
		return err
	}
	return record(ctx, tx, task, status, detail)
}
