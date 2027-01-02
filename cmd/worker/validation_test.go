package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/httpapi"
	"github.com/solodep/taskrunner/internal/queue"
)

func TestSubmissionValidation(t *testing.T) {
	ctx, db, _ := testDB(t)
	api := httpapi.Handler(db)
	const id = "8be53bda-90a6-4f90-a948-3c0313e7c0e9"
	const good = `{"id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1"}`
	post := func(body, media string) int {
		r := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body))
		if media != "" {
			r.Header.Set("Content-Type", media)
		}

		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w.Code
	}

	for _, tc := range []struct {
		name, body, media string
		code              int
	}{
		{"duplicate id", strings.Replace(good, `"id":`, `"id":null,"id":`, 1), "", http.StatusBadRequest},
		{"case alias", strings.Replace(good, `"id":`, `"ID":"other","id":`, 1), "", http.StatusBadRequest},
		{"escaped duplicate", strings.Replace(good, `"id":`, `"\u0069d":"other","id":`, 1), "", http.StatusBadRequest},
		{"null duplicate", strings.Replace(good, `"v1"}`, `"v1","dataset_version":null}`, 1), "", http.StatusBadRequest},
		{"trailing JSON", good + " {}", "", http.StatusBadRequest},
		{"foreign field", strings.Replace(good, "}", `,"status":"running"}`, 1), "", http.StatusBadRequest},
		{"wrong type", strings.Replace(good, `"v1"`, "1", 1), "", http.StatusBadRequest},
		{"too large", good + strings.Repeat(" ", 8193-len(good)), "", http.StatusRequestEntityTooLarge},
		{"wrong media", good, "text/plain", http.StatusUnsupportedMediaType},
		{"wrong charset", good, "application/json; charset=utf-16", http.StatusUnsupportedMediaType},
		{"extra media param", good, "application/json; extra=1", http.StatusUnsupportedMediaType},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := post(tc.body, tc.media); got != tc.code {
				t.Errorf("status %d, want %d", got, tc.code)
			}
		})
	}

	var tasks, events int
	if err := db.QueryRow(ctx, "SELECT (SELECT count(*) FROM tasks), (SELECT count(*) FROM task_events)").Scan(&tasks, &events); err != nil {
		t.Fatal(err)
	}
	if tasks != 0 || events != 0 {
		t.Errorf("db changed on bad req: tasks=%d events=%d", tasks, events)
	}

	if got := post(good+strings.Repeat(" ", 8192-len(good)), "application/json; charset=UTF-8"); got != http.StatusCreated {
		t.Errorf("at limit: %d", got)
	}
	if got := post(strings.ReplaceAll(good, id, strings.ToUpper(id)), ""); got != http.StatusOK {
		t.Errorf("uppercase UUID retry: %d", got)
	}
	for _, v := range []string{" ", "\xff"} {
		if got := post(strings.Replace(good, "orders-demo", v, 1), ""); got != http.StatusBadRequest {
			t.Errorf("malformed dataset: %d", got)
		}
	}
}

func TestQueueValidation(t *testing.T) {
	ctx, db, _ := testDB(t)
	if _, err := db.Exec(ctx, "INSERT INTO tasks DEFAULT VALUES"); err != nil {
		t.Fatal(err)
	}
	if task, err := queue.Claim(ctx, db, " \t ", queue.DefaultLease); err == nil || task != nil {
		t.Errorf("accepted blank owner: %v", task)
	}
	var status string
	if err := db.QueryRow(ctx, "SELECT status FROM tasks").Scan(&status); err != nil || status != "queued" {
		t.Errorf("empty owner changed state: %s %v", status, err)
	}

	for _, tc := range []struct{ sql, code string }{
		{"INSERT INTO tasks(max_attempts) VALUES(0)", "23514"},
		{"INSERT INTO tasks(dataset) VALUES('unknown')", "23514"},
		{"INSERT INTO tasks(status,attempt,worker_id,lease_until) VALUES('running',1,'   ',clock_timestamp())", "23514"},
		{"INSERT INTO task_events(task_id,event_type,attempt,worker_id) SELECT id,'claimed',-1,'w' FROM tasks", "23514"},
		{"INSERT INTO task_events(task_id,event_type,attempt,worker_id) SELECT id,'claimed',1,'  ' FROM tasks", "23514"},
		{"INSERT INTO results(task_id,accepted_attempt,order_count,total_kopecks) SELECT id,1,1,-1 FROM tasks", "23514"},
		{"INSERT INTO results(task_id,accepted_attempt,order_count,total_kopecks) VALUES(gen_random_uuid(),1,1,1)", "23503"},
	} {
		_, err := db.Exec(ctx, tc.sql)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != tc.code {
			t.Errorf("constraint: %v, want %s", err, tc.code)
		}
	}
}

func TestReadinessBeforeSubmissionMigration(t *testing.T) {
	t.Run("schema_002", func(t *testing.T) {
		ctx, db, _ := testDB(t)
		// Воспроизводим ограничения схемы 002 (без created и с NOT NULL worker_id).
		if _, err := db.Exec(ctx, `ALTER TABLE task_events DROP CONSTRAINT task_events_event_type_check,
 ALTER COLUMN worker_id SET NOT NULL, ADD CONSTRAINT task_events_event_type_check CHECK(event_type IN ('claimed','renewed','completed','failed','finish_rejected'))`); err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		httpapi.Handler(db).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("readyz old schema: %d", w.Code)
		}
	})

	t.Run("nullable_worker_without_created_check", func(t *testing.T) {
		ctx, db, _ := testDB(t)
		if _, err := db.Exec(ctx, `ALTER TABLE task_events DROP CONSTRAINT task_events_event_type_check,
 ADD CONSTRAINT task_events_event_type_check CHECK(event_type IN ('claimed','renewed','completed','failed','finish_rejected'))`); err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		httpapi.Handler(db).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("readyz no created check: %d", w.Code)
		}
	})
}

func TestReadinessRequiresSnapshotColumns(t *testing.T) {
	ctx, db, _ := testDB(t)
	if _, err := db.Exec(ctx, "ALTER TABLE task_events RENAME COLUMN detail TO old_detail"); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	httpapi.Handler(db).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz no detail col: %d", w.Code)
	}
}

func TestReadinessWithColumnGrants(t *testing.T) {
	ctx, db, _ := testDB(t)
	cfg := db.Config()
	schema := pgx.Identifier{cfg.ConnConfig.RuntimeParams["search_path"]}.Sanitize()
	// У этой встроенной роли нет прав на таблицы в нашей тестовой схеме.
	cfg.ConnConfig.RuntimeParams["role"] = "pg_read_all_settings"
	apiDB, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}

	defer apiDB.Close()
	var denied *pgconn.PgError
	if err := apiDB.Ping(ctx); err != nil {
		if errors.As(err, &denied) && denied.Code == "42501" {
			t.Skip("test login cannot SET ROLE pg_read_all_settings")
		}
		t.Fatal(err)
	}
	_, err = db.Exec(ctx, "GRANT USAGE ON SCHEMA "+schema+` TO pg_read_all_settings;
		GRANT SELECT(id,status,attempt), INSERT(id) ON tasks TO pg_read_all_settings;
		GRANT SELECT(task_id,order_count,total_kopecks) ON results TO pg_read_all_settings;
		GRANT SELECT(task_id,event_type,event_id,detail), INSERT(task_id,event_type,attempt)
			ON task_events TO pg_read_all_settings`)
	if err != nil {
		t.Fatal(err)
	}

	const id = "91bbdce7-54bb-490d-95e1-48ee45a4acb3"
	if _, created, err := queue.Submit(ctx, apiDB, id, queue.DatasetID, queue.DatasetVersion); err != nil || !created {
		t.Fatalf("submit with api role: created=%v err=%v", created, err)
	}
	if ready, err := queue.SubmissionReady(ctx, apiDB); err != nil || !ready {
		t.Fatalf("api role ready=%v err=%v", ready, err)
	}
	_, err = db.Exec(ctx, `GRANT SELECT(lease_until) ON tasks TO pg_read_all_settings;
		GRANT SELECT(accepted_attempt) ON results TO pg_read_all_settings;
		REVOKE SELECT(detail) ON task_events FROM pg_read_all_settings`)
	if err != nil {
		t.Fatal(err)
	}

	if ready, err := queue.SubmissionReady(ctx, apiDB); ready || !errors.As(err, &denied) || denied.Code != "42501" {
		t.Fatalf("incomplete role ready=%v err=%v", ready, err)
	}
}

func TestUpgradePreservesLegacyAttempts(t *testing.T) {
	ctx, db, _ := testSchema(t)
	applyMigrations(t, ctx, db, "001_queue.sql")
	const completed = "cf01858e-ba93-4a5e-ade9-3ffdf6307461"
	const exhausted = "cf01858e-ba93-4a5e-ade9-3ffdf6307462"
	const retryable = "cf01858e-ba93-4a5e-ade9-3ffdf6307463"
	_, err := db.Exec(ctx, `INSERT INTO tasks(id,status,attempt,worker_id) VALUES
		($1,'completed',7,NULL), ($2,'running',4,'old'), ($3,'running',2,'old')`, completed, exhausted, retryable)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(ctx, "INSERT INTO results VALUES ($1,7,3,12500)", completed); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO task_events(task_id,event_type,attempt,worker_id) VALUES ($1,'completed',7,'old')", completed); err != nil {
		t.Fatal(err)
	}
	applyMigrations(t, ctx, db, "002_leases.sql", "003_submission.sql", "004_claim_fifo.sql", "005_indexes_and_checks.sql")
	// Проверяем, что повторная накатка 003 и 005 не плодит дубли ограничений.
	applyMigrations(t, ctx, db, "003_submission.sql", "005_indexes_and_checks.sql")
	var createdChecks int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM pg_constraint
		WHERE conrelid='task_events'::regclass AND contype='c'
		AND pg_get_constraintdef(oid) LIKE '%''created''%worker_id IS NULL%'`).Scan(&createdChecks); err != nil || createdChecks != 1 {
		t.Fatalf("duplicate created/worker_id checks=%d err=%v", createdChecks, err)
	}

	task, err := queue.Claim(ctx, db, "replacement", queue.DefaultLease)
	if err != nil || task == nil || task.ID != retryable || task.Attempt != 3 {
		t.Fatalf("recovery after upgrade: task=%v err=%v", task, err)
	}
	var preserved bool
	err = db.QueryRow(ctx, `SELECT EXISTS(SELECT FROM tasks JOIN results ON task_id=id
		WHERE id=$1 AND status='completed' AND attempt=7 AND accepted_attempt=7
		AND order_count=3 AND total_kopecks=12500
		AND EXISTS(SELECT FROM task_events WHERE task_id=$1 AND event_type='completed' AND attempt=7))
		AND EXISTS(SELECT FROM tasks JOIN task_events ON task_id=id
		WHERE id=$2 AND status='failed' AND tasks.attempt=4 AND max_attempts=4
		AND event_type='failed' AND task_events.attempt=4 AND task_events.worker_id='old')`, completed, exhausted).Scan(&preserved)
	if err != nil || !preserved {
		t.Fatalf("legacy rows ok=%v err=%v", preserved, err)
	}
}
