package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/httpapi"
	"github.com/solodep/taskrunner/internal/queue"
)

func TestConcurrentSubmissionWithDatabaseIsolation(t *testing.T) {
	for _, level := range []string{"read committed", "repeatable read", "serializable"} {
		t.Run(level, func(t *testing.T) {
			ctx, db, dsn := testDB(t)
			config, err := pgxpool.ParseConfig(dsn)
			if err != nil {
				t.Fatal(err)
			}
			config.ConnConfig.RuntimeParams["default_transaction_isolation"] = level
			client, err := pgxpool.NewWithConfig(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			api := httpapi.Handler(client)

			// Первый POST вставляет UUID и ждет на записи события, второй в это время блокируется на том же UUID.
			if _, err := db.Exec(ctx, `CREATE FUNCTION pause_creation() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM pg_advisory_xact_lock('task_events'::regclass::oid::bigint);
					RETURN NEW;
				END $$;
				CREATE TRIGGER pause_created BEFORE INSERT ON task_events FOR EACH ROW
				WHEN (NEW.event_type='created') EXECUTE FUNCTION pause_creation()`); err != nil {
				t.Fatal(err)
			}
			gate, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer gate.Rollback(ctx)
			if _, err := gate.Exec(ctx, "SELECT pg_advisory_xact_lock('task_events'::regclass::oid::bigint)"); err != nil {
				t.Fatal(err)
			}
			const id = "7f1cc053-2c8a-46d4-9c60-43ba253c1e4e"
			const body = `{"id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1"}`
			replies := make(chan *httptest.ResponseRecorder, 2)
			for i := 0; i < 2; i++ {
				go func() {
					w := httptest.NewRecorder()
					api.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body)))
					replies <- w
				}()
			}
			waitForBlockedTransactions(t, ctx, db, 2)
			if err := gate.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			statuses := make(map[int]int)
			for i := 0; i < 2; i++ {
				w := <-replies
				statuses[w.Code]++
				var s queue.Snapshot
				if err := json.Unmarshal(w.Body.Bytes(), &s); err != nil || s.ID != id || s.Status != "queued" || s.Attempt != 0 {
					t.Errorf("HTTP %d: %s (%v)", w.Code, w.Body.String(), err)
				}
			}
			if statuses[http.StatusCreated] != 1 || statuses[http.StatusOK] != 1 {
				t.Errorf("POST statuses %v", statuses)
			}
			var creates int
			if err := db.QueryRow(ctx, "SELECT count(*) FROM task_events WHERE task_id=$1 AND event_type='created'", id).Scan(&creates); err != nil || creates != 1 {
				t.Fatalf("creation events=%d err=%v", creates, err)
			}
		})
	}
}

func TestSubmissionOnCommitError(t *testing.T) {
	for _, code := range []string{"53100", "53200", "40001"} {
		t.Run(code, func(t *testing.T) {
			ctx, db, _ := testDB(t)
			_, err := db.Exec(ctx, fmt.Sprintf(`CREATE SEQUENCE commit_calls;
				CREATE FUNCTION reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM nextval('commit_calls');
					RAISE EXCEPTION 'test commit failure' USING ERRCODE='%s';
				END $$;
				CREATE CONSTRAINT TRIGGER reject_create AFTER INSERT ON task_events
				DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_commit()`, code))
			if err != nil {
				t.Fatal(err)
			}
			const id = "0a10d0dd-7aac-41b2-bde2-91876265dc13"
			s, created, err := queue.Submit(ctx, db, id, queue.DatasetID, queue.DatasetVersion)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != code || created || s != (queue.Snapshot{}) {
				t.Errorf("rolled-back submission: snapshot=%+v created=%v err=%v", s, created, err)
			}
			var commits int
			if err := db.QueryRow(ctx, "SELECT last_value FROM commit_calls").Scan(&commits); err != nil {
				t.Fatal(err)
			}
			want := 1
			if code == "40001" {
				want = 6
			}
			if commits != want {
				t.Errorf("commit attempts=%d, want %d", commits, want)
			}
			if code == "40001" {
				short, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
				s, created, err := queue.Submit(short, db, id, queue.DatasetID, queue.DatasetVersion)
				cancel()
				if !errors.Is(err, context.DeadlineExceeded) || created || s != (queue.Snapshot{}) {
					t.Errorf("submission deadline: snapshot=%+v created=%v err=%v", s, created, err)
				}
			}
			api := httpapi.Handler(db)
			post := func() int {
				w := httptest.NewRecorder()
				api.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"id":"`+id+`","dataset_id":"orders-demo","dataset_version":"v1"}`)))
				return w.Code
			}
			if got := post(); got != http.StatusServiceUnavailable {
				t.Errorf("POST during outage: HTTP %d", got)
			}
			var tasks, events int
			if err := db.QueryRow(ctx, "SELECT (SELECT count(*) FROM tasks), (SELECT count(*) FROM task_events)").Scan(&tasks, &events); err != nil || tasks != 0 || events != 0 {
				t.Fatalf("rollback: tasks=%d events=%d err=%v", tasks, events, err)
			}
			if _, err := db.Exec(ctx, "DROP TRIGGER reject_create ON task_events"); err != nil {
				t.Fatal(err)
			}
			if first, repeat := post(), post(); first != http.StatusCreated || repeat != http.StatusOK {
				t.Errorf("POST after recovery: first=%d repeat=%d", first, repeat)
			}
		})
	}
}
