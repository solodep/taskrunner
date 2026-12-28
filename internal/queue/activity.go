package queue

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Срок активности не связан с правом на запись результата конкретной задачи.
func RecordActivity(ctx context.Context, db *pgxpool.Pool, id string, ttl time.Duration) error {
	_, err := db.Exec(ctx, `WITH expired AS (
		DELETE FROM worker_heartbeats WHERE expires_at <= now() AND worker_id <> $1
	)
	INSERT INTO worker_heartbeats(worker_id, expires_at)
	VALUES ($1, now() + $2::bigint * interval '1 millisecond')
	ON CONFLICT (worker_id) DO UPDATE SET expires_at = excluded.expires_at`, id, ttl.Milliseconds())
	return err
}

func ForgetWorker(ctx context.Context, db *pgxpool.Pool, id string) error {
	_, err := db.Exec(ctx, "DELETE FROM worker_heartbeats WHERE worker_id=$1", id)
	return err
}

type Activity struct {
	SchemaVersion       int     `json:"schema_version"`
	ActiveWorkers       int64   `json:"active_workers"`
	Queued              int64   `json:"queued"`
	Running             int64   `json:"running"`
	OldestQueuedSeconds float64 `json:"oldest_queued_seconds"`
}

func ReadActivity(ctx context.Context, db *pgxpool.Pool) (Activity, error) {
	var a Activity
	err := db.QueryRow(ctx, `SELECT
		(SELECT max(version) FROM schema_migrations),
		(SELECT count(*) FROM worker_heartbeats WHERE expires_at > now()),
		count(*) FILTER (WHERE status='queued'),
		count(*) FILTER (WHERE status='running'),
		GREATEST(0, extract(epoch FROM now() - min(created_at) FILTER (WHERE status='queued')))
		FROM tasks WHERE status IN ('queued','running')`).
		Scan(&a.SchemaVersion, &a.ActiveWorkers, &a.Queued, &a.Running, &a.OldestQueuedSeconds)
	return a, err
}
