package queue

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/model"
)

const DatasetID = "orders-demo"
const DatasetVersion = "v1"

var ErrInputConflict = errors.New("task id input conflict")
var ErrUnknownDataset = errors.New("unknown dataset")
var ErrQueueFull = errors.New("pending task limit reached")

type Snapshot struct {
	ID             string        `json:"id"`
	DatasetID      string        `json:"dataset_id"`
	DatasetVersion string        `json:"dataset_version"`
	Status         string        `json:"status"`
	Attempt        int           `json:"attempt"`
	Result         *model.Result `json:"result,omitempty"`
	Failure        *string       `json:"failure,omitempty"`
}

type rowReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

const lookupSQL = `SELECT t.id::text, t.status, t.attempt, r.order_count, r.total_kopecks,
      CASE WHEN t.status = 'failed' THEN (SELECT detail FROM task_events e WHERE e.task_id = t.id
        AND e.event_type = 'failed' ORDER BY event_id DESC LIMIT 1) END
      FROM tasks t LEFT JOIN results r ON r.task_id = t.id WHERE t.id = $1`

func SubmissionReady(ctx context.Context, db *pgxpool.Pool) (bool, error) {
	// Проверяем доступность нужных колонок без чтения строк.
	if _, err := db.Exec(ctx, lookupSQL+" LIMIT 0", nil); err != nil {
		return false, err
	}
	// Проверяем миграции 002/003 и права INSERT для роли API.
	var ready bool
	err := db.QueryRow(ctx, `SELECT count(*) = 4
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_column_privilege('tasks', 'id', 'INSERT')
		AND has_column_privilege('task_events', 'task_id', 'INSERT')
		AND has_column_privilege('task_events', 'event_type', 'INSERT')
		AND has_column_privilege('task_events', 'attempt', 'INSERT')
		AND EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conrelid = 'task_events'::regclass
				AND conname = 'task_events_event_type_check'
				AND pg_get_constraintdef(oid) LIKE '%''created''%'
		)
		FROM pg_attribute WHERE NOT attisdropped AND (
			(attrelid = 'tasks'::regclass AND attname IN ('lease_until', 'max_attempts'))
			OR (attrelid = 'results'::regclass AND attname = 'accepted_attempt')
			OR (attrelid = 'task_events'::regclass AND attname = 'worker_id' AND NOT attnotnull)
		)`).Scan(&ready)
	return ready, err
}

func Lookup(ctx context.Context, db rowReader, id string) (Snapshot, error) {
	var s Snapshot
	var count, total *int64
	err := db.QueryRow(ctx, lookupSQL, id).
		Scan(&s.ID, &s.Status, &s.Attempt, &count, &total, &s.Failure)
	if err != nil {
		return Snapshot{}, err
	}
	// В текущей схеме поддерживается только orders-v1.
	s.DatasetID, s.DatasetVersion = DatasetID, DatasetVersion
	if count != nil {
		s.Result = &model.Result{Count: *count, TotalKopecks: *total}
	}
	return s, nil
}

func Submit(ctx context.Context, db *pgxpool.Pool, id, dataset, version string) (Snapshot, bool, error) {
	return SubmitWithLimit(ctx, db, id, dataset, version, 0)
}

func SubmitWithLimit(ctx context.Context, db *pgxpool.Pool, id, dataset, version string, maxPending int) (Snapshot, bool, error) {
	const maxAttempts = 6
	for attempt := 1; ; attempt++ {
		s, created, err := submitOnce(ctx, db, id, dataset, version, maxPending)
		var server *pgconn.PgError
		if attempt == maxAttempts || !errors.As(err, &server) || server.Code != "40001" {
			return s, created, err
		}
		// Ошибка 40001 - чистый откат, делаем небольшую паузу с джиттером перед повтором.
		delay := 10 * time.Millisecond << (attempt - 1)
		select {
		case <-ctx.Done():
			return Snapshot{}, false, ctx.Err()
		case <-time.After(delay + rand.N(delay)):
		}
	}
}

func submitOnce(ctx context.Context, db *pgxpool.Pool, id, dataset, version string, maxPending int) (Snapshot, bool, error) {
	if maxPending == 0 {
		return submitTask(ctx, db, id, dataset, version, 0)
	}
	if maxPending < 0 {
		return Snapshot{}, false, errors.New("negative pending task limit")
	}
	// Экземпляры API с лимитом проверяют свободное место по очереди. В READ COMMITTED
	// запрос после блокировки видит вставку предыдущего клиента. Воркеры не блокируются.
	var s Snapshot
	var created bool
	err := runQueueTx(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock('tasks'::regclass::oid::bigint)"); err != nil {
			return err
		}
		var err error
		s, created, err = submitTask(ctx, tx, id, dataset, version, maxPending)
		return err
	})
	if err != nil {
		return Snapshot{}, false, err
	}
	return s, created, nil
}

func submitTask(ctx context.Context, db rowReader, id, dataset, version string, maxPending int) (Snapshot, bool, error) {
	// Повторная доставка существующего UUID не расходует место в очереди.
	s, err := Lookup(ctx, db, id)
	if err == nil {
		if dataset != s.DatasetID || version != s.DatasetVersion {
			return Snapshot{}, false, ErrInputConflict
		}
		return s, false, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Snapshot{}, false, err
	}
	if dataset != DatasetID || version != DatasetVersion {
		return Snapshot{}, false, ErrUnknownDataset
	}
	if maxPending > 0 {
		var full bool
		err := db.QueryRow(ctx, `SELECT EXISTS(SELECT FROM tasks
			WHERE status IN ('queued','running') OFFSET $1)`, maxPending-1).Scan(&full)
		if err != nil {
			return Snapshot{}, false, err
		}
		if full {
			return Snapshot{}, false, ErrQueueFull
		}
	}

	// Задача и событие created пишутся одним запросом; при гонке с другим POST делаем повторный Lookup.
	err = db.QueryRow(ctx, `WITH added AS (
			INSERT INTO tasks(id) VALUES ($1) ON CONFLICT (id) DO NOTHING
			RETURNING id, status, attempt
		), logged AS (
			INSERT INTO task_events(task_id, event_type, attempt) SELECT id, 'created', 0 FROM added
		)
		SELECT id::text, status, attempt FROM added`, id).Scan(&s.ID, &s.Status, &s.Attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		s, err = Lookup(ctx, db, id)
		if err != nil {
			return Snapshot{}, false, err
		}
		if dataset != s.DatasetID || version != s.DatasetVersion {
			return Snapshot{}, false, ErrInputConflict
		}
		return s, false, nil
	}
	if err != nil {
		return Snapshot{}, false, err
	}
	s.DatasetID, s.DatasetVersion = dataset, version
	return s, true, nil
}
