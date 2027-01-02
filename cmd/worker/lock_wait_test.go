package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
	"github.com/solodep/taskrunner/internal/worker"
)

// testDB выставляет имя тестовой схемы в application_name каждого соединения.
func waitForBlockedTransactions(t *testing.T, ctx context.Context, db *pgxpool.Pool, want int) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for {
		var blocked int
		err := db.QueryRow(wait, `SELECT count(*) FROM pg_stat_activity
			WHERE datname=current_database() AND application_name=current_schema()
			AND wait_event_type='Lock' AND cardinality(pg_blocking_pids(pid))>0`).Scan(&blocked)
		if err != nil {
			t.Fatalf("waiting for %d blocked transactions: %v", want, err)
		}

		if blocked == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestFinalAttemptFinishAgainstExpiry(t *testing.T) {
	for _, first := range []string{"finish", "expiry"} {
		t.Run(first, func(t *testing.T) {
			ctx, db, _ := testDB(t)
			s := trial{t: t, ctx: ctx, db: db, winnerAttempt: 1}
			s.add(1, 1)
			task, err := queue.Claim(ctx, db, "owner", 2*time.Second)
			if err != nil || task == nil {
				t.Fatalf("claim: %v %v", task, err)
			}
			// Ставим паузу перед записью терминального события уже после блокировки строки.
			// OID таблицы в этой схеме дает отдельный ключ advisory lock на тест.
			s.exec(`CREATE FUNCTION pause_terminal() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM pg_advisory_xact_lock('tasks'::regclass::oid::bigint);
					RETURN NEW;
				END $$;
				CREATE TRIGGER terminal_gate BEFORE INSERT ON task_events FOR EACH ROW
				WHEN (NEW.event_type IN ('completed','failed')) EXECUTE FUNCTION pause_terminal()`)
			gate, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer gate.Rollback(ctx)
			if _, err := gate.Exec(ctx, "SELECT pg_advisory_xact_lock('tasks'::regclass::oid::bigint)"); err != nil {
				t.Fatal(err)
			}
			finished, swept := make(chan error, 1), make(chan error, 1)
			finish := func() {
				finished <- queue.Finish(ctx, db, *task, orders.Result{Count: 3, TotalKopecks: 12500}, nil)
			}
			sweep := func() {
				next, err := queue.Claim(ctx, db, "replacement", time.Minute)
				if next != nil {
					err = fmt.Errorf("unexpected grant %+v", next)
				}
				swept <- err
			}
			if first == "finish" {
				go finish()
				waitForBlockedTransactions(t, ctx, db, 1)
				s.exec(`SELECT pg_sleep(greatest(0,extract(epoch FROM lease_until-clock_timestamp()))::float8+0.02) FROM tasks`)
				sweep()
			} else {
				s.expire()
				go sweep()
				waitForBlockedTransactions(t, ctx, db, 1)
				go finish()
				waitForBlockedTransactions(t, ctx, db, 2)
				s.failed, s.rejections = true, 1
			}
			if err := gate.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-swept; err != nil {
				t.Fatal(err)
			}
			var want error
			if s.failed {
				want = queue.ErrOwnershipLost
			}
			if err := <-finished; !errors.Is(err, want) {
				t.Fatalf("finish returned %v, want %v", err, want)
			}
			data, err := s.observe(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.verify(data); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFinishAcrossLockTimeouts(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cancel   bool
		status   string
		accepted int
	}{
		{"lock released", false, "completed", 1},
		{"worker canceled", true, "running", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, db, dsn := testDB(t)
			id := insertTestTask(t, ctx, db, 1)
			task, err := queue.Claim(ctx, db, "owner", 15*time.Second)
			if err != nil || task == nil || task.ID != id {
				t.Fatalf("claim: %v %v", task, err)
			}

			cfg, err := pgxpool.ParseConfig(dsn)
			if err != nil {
				t.Fatal(err)
			}
			cfg.ConnConfig.RuntimeParams["lock_timeout"] = "100ms"
			writer, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			lock, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Rollback(ctx)
			if _, err := lock.Exec(ctx, "SELECT id FROM tasks WHERE id=$1 FOR UPDATE", id); err != nil {
				t.Fatal(err)
			}
			job, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- worker.Process(job, writer, *task, 15*time.Second, orders.Compute) }()
			waitForBlockedTransactions(t, ctx, db, 1)
			// Держим строку заблокированной дольше нескольких серверных lock_timeout.
			time.Sleep(350 * time.Millisecond)
			var wantErr error
			if tc.cancel {
				cancel()
				wantErr = context.Canceled
			} else if err := lock.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; !errors.Is(err, wantErr) {
				t.Fatalf("finish returned %v, want %v", err, wantErr)
			}
			var status string
			var results, completed, grants int
			err = db.QueryRow(ctx, `SELECT status, (SELECT count(*) FROM results WHERE task_id=$1),
				(SELECT count(*) FROM task_events WHERE task_id=$1 AND event_type='completed'),
				(SELECT count(*) FROM task_events WHERE task_id=$1 AND event_type='claimed')
				FROM tasks WHERE id=$1`, id).Scan(&status, &results, &completed, &grants)
			if err != nil || grants != 1 || status != tc.status || results != tc.accepted || completed != tc.accepted {
				t.Fatalf("status=%s results=%d completed=%d grants=%d err=%v", status, results, completed, grants, err)
			}
		})
	}
}

// Оба запроса приходят при живом лизе, но получают блокировку уже после его истечения.
func TestLeaseExpiresDuringLockWait(t *testing.T) {
	ctx, db, _ := testDB(t)
	if _, err := db.Exec(ctx, "INSERT INTO tasks DEFAULT VALUES"); err != nil {
		t.Fatal(err)
	}
	a, err := queue.Claim(ctx, db, "owner", 2*time.Second)
	if err != nil || a == nil {
		t.Fatalf("claim: %v %v", a, err)
	}
	lock, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}

	defer lock.Rollback(ctx)
	var pid int
	if err := lock.QueryRow(ctx, "SELECT pg_backend_pid() FROM tasks WHERE id=$1 FOR UPDATE", a.ID).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	go func() { done <- queue.Renew(ctx, db, *a, time.Minute) }()
	go func() { done <- queue.Finish(ctx, db, *a, orders.Result{Count: 3, TotalKopecks: 12500}, nil) }()
	for {
		var waiting int
		var active bool
		err = lock.QueryRow(ctx, `SELECT (SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND application_name = current_schema() AND wait_event_type = 'Lock'
			AND query = 'SELECT id::text FROM tasks WHERE id = $1 FOR UPDATE'
			AND (cardinality(pg_blocking_pids(pid)) > 0) AND pid <> $2),
			lease_until > clock_timestamp() FROM tasks WHERE id = $1`, a.ID, pid).Scan(&waiting, &active)
		if err != nil {
			t.Fatal(err)
		}

		if !active {
			t.Fatal("lease expired too early")
		}
		if waiting >= 2 {
			break
		}
		if _, err := lock.Exec(ctx, "SELECT pg_stat_clear_snapshot()"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := lock.Exec(ctx, `SELECT pg_sleep(GREATEST(0,extract(epoch FROM lease_until-clock_timestamp()))::float8+0.02) FROM tasks WHERE id=$1`, a.ID); err != nil {
		t.Fatal(err)
	}
	if err := lock.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := <-done; !errors.Is(err, queue.ErrOwnershipLost) {
			t.Fatalf("expired op err=%v", err)
		}
	}
	b, err := queue.Claim(ctx, db, "replacement", time.Minute)
	if err != nil || b == nil || b.Attempt != 2 {
		t.Fatalf("replacement: %v %v", b, err)
	}

	var results int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM results").Scan(&results); err != nil || results != 0 {
		t.Fatalf("results=%d err=%v", results, err)
	}
}
