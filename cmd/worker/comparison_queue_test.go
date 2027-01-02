package main

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
	"github.com/solodep/taskrunner/internal/worker"
)

// Оба режима используют одну схему; бесконечный срок имитирует отсутствие лизов.
func basicClaim(ctx context.Context, db *pgxpool.Pool, worker string, reissue bool) (*queue.Task, error) {
	state := "queued"
	if reissue {
		state = "running"
	} // ручная перевыдача в опыте с одной задачей
	task := queue.Task{Worker: worker}
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `WITH candidate AS (
            SELECT id FROM tasks WHERE status=$2 ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
        ) UPDATE tasks t SET status='running',worker_id=$1,attempt=attempt+1,lease_until='infinity'
        FROM candidate c WHERE t.id=c.id RETURNING t.id::text,t.dataset,t.attempt`, worker, state).Scan(&task.ID, &task.Dataset, &task.Attempt)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO task_events(task_id,event_type,worker_id,attempt) VALUES($1,'claimed',$2,$3)", task.ID, worker, task.Attempt)
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &task, nil
}

func basicFinish(ctx context.Context, db *pgxpool.Pool, task queue.Task, result orders.Result) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE tasks SET status='completed',worker_id=NULL,lease_until=NULL WHERE id=$1 AND status='running'", task.ID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return queue.ErrOwnershipLost
		}
		_, err = tx.Exec(ctx, "INSERT INTO results(task_id,accepted_attempt,order_count,total_kopecks) VALUES($1,$2,$3,$4)", task.ID, task.Attempt, result.Count, result.TotalKopecks)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO task_events(task_id,event_type,worker_id,attempt) VALUES($1,'completed',$2,$3)", task.ID, task.Worker, task.Attempt)
		return err
	})
}

// Прогоняем пачку напрямую без переписки с родителем на каждую задачу.
func drainComparison(ctx context.Context, db *pgxpool.Pool, workerID string, basic bool) error {
	for {
		var task *queue.Task
		var err error
		if basic {
			task, err = basicClaim(ctx, db, workerID, false)
		} else {
			task, err = queue.Claim(ctx, db, workerID, queue.DefaultLease)
		}
		if err != nil {
			return err
		}
		if task == nil {
			return nil
		}
		if basic {
			result, err := orders.Compute(ctx, task.Dataset)
			if err != nil {
				return err
			}
			if err = basicFinish(ctx, db, *task, result); err != nil {
				return err
			}
		} else if err := worker.Process(ctx, db, *task, queue.DefaultLease, orders.Compute); err != nil {
			return err
		}
	}
}
