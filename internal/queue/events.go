package queue

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func eventRecorded(ctx context.Context, tx pgx.Tx, taskID string, eventID int64) (bool, error) {
	var found bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM task_events WHERE event_id=$1 AND task_id=$2)`, eventID, taskID).Scan(&found)
	return found, err
}

func record(ctx context.Context, tx pgx.Tx, task Task, event, detail string) error {
	_, err := tx.Exec(ctx, `INSERT INTO task_events(task_id,event_type,attempt,worker_id,detail)
        VALUES ($1,$2,$3,$4,$5)`, task.ID, event, task.Attempt, task.Worker, detail)
	return err
}
