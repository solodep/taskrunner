package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/httpapi"
	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
	"github.com/solodep/taskrunner/internal/worker"
)

func TestHeartbeatBackoffSurvivesRealOutageAfterDelayedClaim(t *testing.T) {
	ctx, db, dsn := testDB(t)
	t.Setenv("DATABASE_URL", dsn)
	id := insertTestTask(t, ctx, db, 1)

	_, err := db.Exec(ctx, `
		CREATE TABLE initial_deadline(at timestamptz);
		CREATE SEQUENCE renewal_seq;
		CREATE FUNCTION delay_grant_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		DECLARE deadline timestamptz;
		BEGIN
			SELECT lease_until INTO STRICT deadline FROM tasks WHERE id=NEW.task_id;
			PERFORM pg_sleep(greatest(0,extract(epoch FROM deadline-clock_timestamp()-interval '1500 milliseconds'))::float8);
			deadline := clock_timestamp() + interval '1500 milliseconds';
			UPDATE tasks SET lease_until = deadline WHERE id=NEW.task_id;
			INSERT INTO initial_deadline VALUES (deadline);
			RETURN NULL;
		END $$;
		CREATE CONSTRAINT TRIGGER delayed_grant AFTER INSERT ON task_events
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.event_type='claimed')
		EXECUTE FUNCTION delay_grant_commit();

		CREATE FUNCTION fail_for_100ms() RETURNS trigger LANGUAGE plpgsql AS $$
		DECLARE t0 timestamptz;
		BEGIN
			PERFORM nextval('renewal_seq');
			SELECT at INTO STRICT t0 FROM initial_deadline;
			IF t0 - clock_timestamp() > interval '1400 milliseconds' THEN
				RAISE EXCEPTION 'transient 100ms outage' USING ERRCODE='55P03';
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER transient_100ms BEFORE INSERT ON task_events FOR EACH ROW
		WHEN (NEW.event_type='renewed') EXECUTE FUNCTION fail_for_100ms();
	`)
	if err != nil {
		t.Fatal(err)
	}

	compute := func(ctx context.Context, dataset string) (orders.Result, error) {
		select {
		case <-ctx.Done():
			return orders.Result{}, ctx.Err()
		case <-time.After(2200 * time.Millisecond):
			return orders.Compute(ctx, dataset)
		}
	}
	if err := worker.Run(ctx, true, 6*time.Second, compute); err != nil {
		t.Fatalf("worker failed: %v", err)
	}
	s, err := queue.Lookup(ctx, db, id)
	if err != nil || s.Status != "completed" || s.Attempt != 1 || s.Result == nil || s.Result.TotalKopecks != 12500 {
		t.Fatalf("bad snapshot: %+v err=%v", s, err)
	}
}

func TestClaimReconcilesAcrossLockTimeouts(t *testing.T) {
	ctx, db, dsn := testDB(t)
	id := insertTestTask(t, ctx, db, 1)

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "100ms"
	workerPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer workerPool.Close()

	lockHeld := make(chan struct{})
	lockDone := make(chan struct{})
	fault := &lostReplyDB{
		Pool:      workerPool,
		committed: true,
		beforeReplay: func() {
			go func() {
				defer close(lockDone)
				tx, err := db.Begin(ctx)
				if err != nil {
					return
				}
				defer tx.Rollback(ctx)
				_, _ = tx.Exec(ctx, "SELECT id FROM tasks WHERE id=$1 FOR UPDATE", id)
				close(lockHeld)
				time.Sleep(350 * time.Millisecond)
			}()
			<-lockHeld
		},
	}
	task, err := queue.Claim(ctx, fault, "worker-1", 15*time.Second)
	<-lockDone
	if err != nil || task == nil || task.ID != id || task.Attempt != 1 {
		t.Fatalf("claim failed under lock_timeout: task=%+v err=%v", task, err)
	}
	if err := worker.Process(ctx, workerPool, *task, 15*time.Second, orders.Compute); err != nil {
		t.Fatalf("process failed: %v", err)
	}
}

func TestRenewRecoversAcrossRowLockTimeouts(t *testing.T) {
	ctx, db, dsn := testDB(t)
	id := insertTestTask(t, ctx, db, 1)
	task, err := queue.Claim(ctx, db, "worker-1", 15*time.Second)
	if err != nil || task == nil {
		t.Fatalf("claim: %v %v", task, err)
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "80ms"
	workerPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer workerPool.Close()

	lockTx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockTx.Exec(ctx, "SELECT id FROM tasks WHERE id=$1 FOR UPDATE", id); err != nil {
		_ = lockTx.Rollback(ctx)
		t.Fatal(err)
	}
	lockDone := make(chan struct{})
	go func() {
		defer close(lockDone)
		time.Sleep(250 * time.Millisecond)
		_ = lockTx.Rollback(context.Background())
	}()
	defer func() { <-lockDone }()

	renewCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := queue.Renew(renewCtx, workerPool, *task, 15*time.Second); err != nil {
		t.Fatalf("renew failed on lock_timeout: %v", err)
	}
}

func TestHeartbeatContinuesDuringFinishLockWait(t *testing.T) {
	ctx, db, dsn := testDB(t)
	id := insertTestTask(t, ctx, db, 1)

	// Как на стенде: продление должно работать без настройки lock_timeout в DSN.
	workerPool, err := queue.OpenPool(ctx, dsn, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer workerPool.Close()

	const lease = 2400 * time.Millisecond
	task, err := queue.Claim(ctx, workerPool, "worker-1", lease)
	if err != nil || task == nil {
		t.Fatalf("claim: %v %v", task, err)
	}

	lockTx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockTx.Exec(ctx, "LOCK TABLE results IN EXCLUSIVE MODE"); err != nil {
		_ = lockTx.Rollback(ctx)
		t.Fatal(err)
	}
	lockDone := make(chan struct{})
	go func() {
		defer close(lockDone)
		// Блокировка дольше исходного срока и первого пятисекундного окна Finish.
		time.Sleep(5600 * time.Millisecond)
		_ = lockTx.Rollback(context.Background())
	}()
	defer func() { <-lockDone }()

	err = worker.Process(ctx, workerPool, *task, lease, func(ctx context.Context, ds string) (orders.Result, error) {
		time.Sleep(300 * time.Millisecond)
		return orders.Compute(ctx, ds)
	})
	if err != nil {
		t.Fatalf("process failed on lock wait: %v", err)
	}
	var status string
	var results, renewals, rejections int
	err = db.QueryRow(ctx, `SELECT status,
		(SELECT count(*) FROM results WHERE task_id=$1),
		(SELECT count(*) FROM task_events WHERE task_id=$1 AND event_type='renewed'),
		(SELECT count(*) FROM task_events WHERE task_id=$1 AND event_type='finish_rejected')
		FROM tasks WHERE id=$1`, id).Scan(&status, &results, &renewals, &rejections)
	if err != nil || status != "completed" || results != 1 || renewals < 2 || rejections != 0 {
		t.Fatalf("status=%s results=%d renewals=%d rejections=%d err=%v", status, results, renewals, rejections, err)
	}
}

// Транзакции очереди должны работать на READ COMMITTED даже при строгих дефолтах сервера.
func TestWorkersSurviveSerializableAndRepeatableReadDefaults(t *testing.T) {
	for _, level := range []string{"repeatable read", "serializable"} {
		t.Run(level, func(t *testing.T) {
			ctx, db, dsn := testDB(t)
			cfg, err := pgxpool.ParseConfig(dsn)
			if err != nil {
				t.Fatal(err)
			}
			cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = level
			isoPool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer isoPool.Close()

			const totalTasks = 40
			if _, err := db.Exec(ctx, "INSERT INTO tasks SELECT gen_random_uuid() FROM generate_series(1,$1::int)", totalTasks); err != nil {
				t.Fatal(err)
			}
			var failures atomic.Int32
			var wg sync.WaitGroup
			for w := 0; w < 4; w++ {
				wg.Add(1)
				go func(wid string) {
					defer wg.Done()
					for {
						task, err := queue.Claim(ctx, isoPool, wid, 15*time.Second)
						if err != nil {
							failures.Add(1)
							t.Errorf("%s Claim err: %v", wid, err)
							return
						}
						if task == nil {
							return
						}
						if err := worker.Process(ctx, isoPool, *task, 15*time.Second, orders.Compute); err != nil {
							failures.Add(1)
							t.Errorf("%s Process err: %v", wid, err)
							return
						}
					}
				}(fmt.Sprintf("w-%d", w))
			}
			wg.Wait()
			var completed int
			if err := db.QueryRow(ctx, "SELECT count(*) FROM tasks WHERE status='completed'").Scan(&completed); err != nil {
				t.Fatal(err)
			}
			if completed != totalTasks || failures.Load() != 0 {
				t.Fatalf("completed=%d/%d failures=%d", completed, totalTasks, failures.Load())
			}
		})
	}
}

func TestClaimAndFinishHandleMissingOrMismatchedRowsGracefully(t *testing.T) {
	ctx, db, _ := testDB(t)
	id := insertTestTask(t, ctx, db, 1)
	fault := &lostReplyDB{
		Pool:      db,
		committed: true,
		beforeReplay: func() {
			if _, err := db.Exec(ctx, "DELETE FROM task_events WHERE task_id=$1", id); err != nil {
				t.Errorf("delete events: %v", err)
			}
			if _, err := db.Exec(ctx, "DELETE FROM tasks WHERE id=$1", id); err != nil {
				t.Errorf("delete task: %v", err)
			}
		},
	}
	task, err := queue.Claim(ctx, fault, "w1", time.Minute)
	if err != nil || task != nil {
		t.Fatalf("claim after delete: task=%+v err=%v", task, err)
	}

	ctx2, db2, _ := testDB(t)
	id2 := insertTestTask(t, ctx2, db2, 3)
	if _, err := db2.Exec(ctx2, "UPDATE tasks SET status='completed', attempt=2, worker_id=NULL, lease_until=NULL WHERE id=$1", id2); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Exec(ctx2, "INSERT INTO results(task_id, accepted_attempt, order_count, total_kopecks) VALUES ($1, 1, 3, 12500)", id2); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Exec(ctx2, "INSERT INTO task_events(task_id, event_type, attempt, worker_id) VALUES ($1, 'completed', 1, 'w1')", id2); err != nil {
		t.Fatal(err)
	}
	err = queue.Finish(ctx2, db2, queue.Task{ID: id2, Dataset: "orders-v1", Attempt: 2, Worker: "w2"}, orders.Result{Count: 3, TotalKopecks: 12500}, nil)
	if !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("finish mismatch: got %v, want ErrOwnershipLost", err)
	}
}

func TestPoolDefaultMaxConnsAppliedAndOverridable(t *testing.T) {
	ctx, _, dsn := testDB(t)
	p1, err := queue.OpenPool(ctx, dsn, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer p1.Close()
	if got := p1.Config().MaxConns; got != 16 {
		t.Fatalf("default pool MaxConns=%d, want 16", got)
	}

	p2, err := queue.OpenPool(ctx, dsn, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	if got := p2.Config().MaxConns; got != 4 {
		t.Fatalf("default pool MaxConns=%d, want 4", got)
	}

	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	p3, err := queue.OpenPool(ctx, dsn+sep+"pool_max_conns=9", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer p3.Close()
	if got := p3.Config().MaxConns; got != 9 {
		t.Fatalf("explicit pool_max_conns=9 gave MaxConns=%d", got)
	}
}

func TestClientCancelAndReadyzLogging(t *testing.T) {
	_, db, _ := testDB(t)
	api := httpapi.Handler(db)

	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(prev)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	w := httptest.NewRecorder()
	body := `{"id":"c4a7d1e3-5b29-4f82-9a14-7e31c8b02d65","dataset_id":"orders-demo","dataset_version":"v1"}`
	api.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body)).WithContext(canceled))
	if w.Code != http.StatusRequestTimeout {
		t.Errorf("canceled POST status=%d, want 408", w.Code)
	}
	if buf.Len() != 0 {
		t.Errorf("canceled POST logged: %q", buf.String())
	}

	db.Close()
	w2 := httptest.NewRecorder()
	api.ServeHTTP(w2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w2.Code != http.StatusServiceUnavailable {
		t.Errorf("/readyz on closed DB status=%d, want 503", w2.Code)
	}
	if !strings.Contains(buf.String(), "task API readiness:") {
		t.Errorf("/readyz 503 no log: %q", buf.String())
	}
}

func TestExhaustedIndexSkipsExpiredNonFinalAttempts(t *testing.T) {
	ctx, db, _ := testDB(t)
	_, err := db.Exec(ctx, `
		INSERT INTO tasks(status, attempt, max_attempts, worker_id, lease_until)
		SELECT 'running', 1, 3, 'w1', clock_timestamp() - interval '10 seconds'
		FROM generate_series(1, 2000);
		ANALYZE tasks;
	`)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, `EXPLAIN (ANALYZE, BUFFERS)
		SELECT id, worker_id FROM tasks WHERE status = 'running' AND attempt = max_attempts
			AND lease_until <= statement_timestamp()
		ORDER BY lease_until, id LIMIT 16 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var l string
		if err := rows.Scan(&l); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, l)
	}
	plan := strings.Join(lines, "\n")
	if !strings.Contains(plan, "tasks_exhausted_lease_idx") {
		t.Fatalf("no tasks_exhausted_lease_idx in plan:\n%s", plan)
	}
	if strings.Contains(plan, "Rows Removed by Filter:") {
		t.Fatalf("filtered rows with tasks_exhausted_lease_idx:\n%s", plan)
	}
}

func TestWorkerCustomPollInterval(t *testing.T) {
	ctx, db, dsn := testDB(t)
	t.Setenv("DATABASE_URL", dsn)

	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var loopErr error
	go func() {
		defer close(done)
		loopErr = worker.RunWithPollInterval(loopCtx, false, queue.DefaultLease, 20*time.Millisecond, orders.Compute)
	}()
	defer func() {
		cancel()
		<-done
	}()

	// Даем воркеру уйти в паузу на пустой очереди до вставки задачи.
	time.Sleep(40 * time.Millisecond)
	id := insertTestTask(t, ctx, db, 1)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s, err := queue.Lookup(ctx, db, id)
		if err == nil && s.Status == "completed" && s.Attempt == 1 && s.Result != nil && s.Result.TotalKopecks == 12500 {
			cancel()
			<-done
			if !errors.Is(loopErr, context.Canceled) {
				t.Fatalf("worker exit err=%v, want context.Canceled", loopErr)
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("task %s not done", id)
}
