package main

import (
	"context"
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
	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
	"github.com/solodep/taskrunner/internal/worker"
)

func TestWorkerContinuesAfterTransientClaimError(t *testing.T) {
	for _, code := range []string{"57P03", "53100", "53200"} {
		t.Run(code, func(t *testing.T) {
			testWorkerAfterClaimError(t, code)
		})
	}
}

func testWorkerAfterClaimError(t *testing.T, code string) {
	t.Helper()
	ctx, db, dsn := testDB(t)
	t.Setenv("DATABASE_URL", dsn)
	// nextval переживает rollback, так что падает ровно первый захват в этой схеме.
	_, err := db.Exec(ctx, fmt.Sprintf(`CREATE SEQUENCE claim_calls;
	CREATE FUNCTION fail_first_claim() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF NEW.status='running' AND nextval('claim_calls')=1 THEN
			RAISE EXCEPTION 'test database unavailable' USING ERRCODE='%s';
		END IF;
		RETURN NEW;
	END $$;
	CREATE TRIGGER initial_outage BEFORE UPDATE ON tasks FOR EACH ROW EXECUTE FUNCTION fail_first_claim();
	INSERT INTO tasks(max_attempts) VALUES(1);`, code))
	if err != nil {
		t.Fatal(err)
	}
	loop, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var loopErr error
	go func() {
		defer close(done)
		loopErr = worker.Run(loop, false, time.Minute, orders.Compute)
	}()
	defer func() {
		cancel()
		<-done
	}()
	for {
		var complete bool
		err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tasks t JOIN results r ON r.task_id=t.id
			WHERE t.status='completed' AND r.accepted_attempt=1 AND r.total_kopecks=12500)`).Scan(&complete)
		if err != nil {
			t.Fatal(err)
		}

		if complete {
			cancel()
			<-done
			if !errors.Is(loopErr, context.Canceled) {
				t.Errorf("worker stopped: %v", loopErr)
			}
			return
		}
		select {
		case <-done:
			t.Fatalf("worker exited early: %v", loopErr)
		case <-time.After(30 * time.Millisecond):
		}
	}
}

func TestReadOnlyDatabaseIsNotReady(t *testing.T) {
	ctx, db, dsn := testDB(t)
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	readonly, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}

	defer readonly.Close()
	w := httptest.NewRecorder()
	httpapi.Handler(readonly).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("read-only readiness = %d", w.Code)
	}

	w = httptest.NewRecorder()
	httpapi.Handler(readonly).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"id":"10641b8f-b42f-449f-9dd8-4af4073434de","dataset_id":"orders-demo","dataset_version":"v1"}`)))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("read-only submission = %d", w.Code)
	}
	const id = "10641b8f-b42f-449f-9dd8-4af4073434de"
	if _, created, err := queue.Submit(ctx, db, id, queue.DatasetID, queue.DatasetVersion); err != nil || !created {
		t.Fatalf("rw submit: created=%v err=%v", created, err)
	}
	s, created, err := queue.Submit(ctx, readonly, id, queue.DatasetID, queue.DatasetVersion)
	if err != nil || created || s.ID != id || s.Status != "queued" {
		t.Fatalf("ro retry: %+v created=%v err=%v", s, created, err)
	}
}

func missOneRenewal(t *testing.T, ctx context.Context, db *pgxpool.Pool) {
	t.Helper()
	_, err := db.Exec(ctx, `CREATE SEQUENCE renewal_calls;
	CREATE FUNCTION miss_one_renewal() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF NEW.event_type='renewed' AND nextval('renewal_calls')=1 THEN
			RAISE EXCEPTION 'temporary lock timeout' USING ERRCODE='55P03';
		END IF;
		RETURN NEW;
	END $$;
	CREATE TRIGGER miss_renewal BEFORE INSERT ON task_events FOR EACH ROW EXECUTE FUNCTION miss_one_renewal()`)
	if err != nil {
		t.Fatal(err)
	}
}

func TestTransientRenewalPreservesAttempt(t *testing.T) {
	t.Run("shorter_renewal", func(t *testing.T) {
		testChangingLease(t, time.Minute, 1500*time.Millisecond)
	})
	t.Run("longer_renewal", func(t *testing.T) {
		testChangingLease(t, 1200*time.Millisecond, 6*time.Second)
	})
}

func testChangingLease(t *testing.T, grantLease, renewalLease time.Duration) {
	t.Helper()
	ctx, db, _ := testDB(t)
	missOneRenewal(t, ctx, db)
	insertTestTask(t, ctx, db, 1)
	compute := func(ctx context.Context, input string) (orders.Result, error) {
		for {
			var renewed bool
			err := db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM task_events WHERE event_type='renewed')").Scan(&renewed)
			if err != nil {
				return orders.Result{}, err
			}
			if renewed {
				return orders.Compute(ctx, input)
			}
			select {
			case <-ctx.Done():
				return orders.Result{}, ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}

	task, err := queue.Claim(ctx, db, "first", grantLease)
	if err != nil || task == nil {
		t.Fatalf("claim %v: %v", task, err)
	}
	if err := worker.Process(ctx, db, *task, renewalLease, compute); err != nil {
		t.Fatal(err)
	}
	var ok bool
	if err := db.QueryRow(ctx, `SELECT t.status='completed' AND r.accepted_attempt=1 AND r.total_kopecks=12500 FROM tasks t JOIN results r ON t.id=r.task_id`).Scan(&ok); err != nil || !ok {
		t.Fatalf("completed=%v err=%v", ok, err)
	}
}

func TestWorkerComputeFailure(t *testing.T) {
	ctx, db, dsn := testDB(t)
	t.Setenv("DATABASE_URL", dsn)
	badRow := errors.New("bad row 1")
	fail := func(context.Context, string) (orders.Result, error) {
		return orders.Result{}, badRow
	}
	id := insertTestTask(t, ctx, db, 1)
	if err := worker.Run(ctx, true, queue.DefaultLease, fail); !errors.Is(err, badRow) {
		t.Fatalf("one-shot error: %v", err)
	}
	task, err := queue.Lookup(ctx, db, id)
	if err != nil || task.Status != "failed" || task.Failure == nil || *task.Failure != badRow.Error() || task.Result != nil {
		t.Fatalf("failed task: %+v, err=%v", task, err)
	}

	// В режиме демона ошибка одной задачи не мешает взять следующую.
	insertTestTask(t, ctx, db, 1)
	insertTestTask(t, ctx, db, 1)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	calls := 0
	err = worker.Run(runCtx, false, queue.DefaultLease, func(ctx context.Context, dataset string) (orders.Result, error) {
		calls++
		if calls == 2 {
			cancel()
		}
		return fail(ctx, dataset)
	})
	if !errors.Is(err, context.Canceled) || calls != 2 {
		t.Fatalf("daemon stopped after %d calls: %v", calls, err)
	}
}

func TestOnceReportsLostLease(t *testing.T) {
	ctx, db, dsn := testDB(t)
	t.Setenv("DATABASE_URL", dsn)
	if _, err := db.Exec(ctx, "INSERT INTO tasks DEFAULT VALUES"); err != nil {
		t.Fatal(err)
	}
	compute := func(ctx context.Context, input string) (orders.Result, error) {
		if _, err := db.Exec(ctx, "UPDATE tasks SET lease_until=clock_timestamp()"); err != nil {
			return orders.Result{}, err
		}
		return orders.Compute(ctx, input)
	}

	if err := worker.Run(ctx, true, time.Minute, compute); !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("one-shot returned %v", err)
	}
}

func TestInterruptedComputationCanBeReclaimed(t *testing.T) {
	for _, cause := range []string{"shutdown", "renewals unavailable"} {
		t.Run(cause, func(t *testing.T) {
			ctx, db, _ := testDB(t)
			if _, err := db.Exec(ctx, "INSERT INTO tasks(max_attempts) VALUES(2)"); err != nil {
				t.Fatal(err)
			}
			const lease = 900 * time.Millisecond
			// Даем большой запас времени на срабатывание двух инъекций сбоя.
			task, err := queue.Claim(ctx, db, "first", time.Minute)
			if err != nil || task == nil {
				t.Fatalf("claim: %v %v", task, err)
			}
			if cause == "renewals unavailable" {
				_, err = db.Exec(ctx, `CREATE SEQUENCE renewal_calls;
					CREATE FUNCTION block_renewal() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN PERFORM nextval('renewal_calls'); RAISE EXCEPTION 'renewal unavailable' USING ERRCODE='55P03'; END $$;
					CREATE TRIGGER block_renewal BEFORE INSERT ON task_events FOR EACH ROW WHEN (NEW.event_type='renewed') EXECUTE FUNCTION block_renewal()`)
				if err != nil {
					t.Fatal(err)
				}
			}
			running, cancel := context.WithCancel(ctx)
			defer cancel()
			compute := func(job context.Context, _ string) (orders.Result, error) {
				if cause == "shutdown" {
					cancel()
				}
				<-job.Done()
				return orders.Result{}, job.Err()
			}
			err = worker.Process(running, db, *task, lease, compute)
			if cause == "shutdown" {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("shutdown: %v", err)
				}
			} else {
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
					t.Fatalf("renewal failure: %v", err)
				}
				var calls int
				if err := db.QueryRow(ctx, "SELECT last_value FROM renewal_calls").Scan(&calls); err != nil || calls != 2 {
					t.Fatalf("renewal calls=%d err=%v", calls, err)
				}
			}
			// Сдвигаем дедлайн в тесте вручную, чтобы не ждать реального истечения лиза.
			if _, err := db.Exec(ctx, "UPDATE tasks SET lease_until=clock_timestamp() WHERE status='running'"); err != nil {
				t.Fatal(err)
			}
			replacement, err := queue.Claim(ctx, db, "next", time.Minute)
			if err != nil || replacement == nil || replacement.ID != task.ID || replacement.Attempt != 2 {
				t.Fatalf("replacement %v %v", replacement, err)
			}
			if err := worker.Process(ctx, db, *replacement, time.Minute, orders.Compute); err != nil {
				t.Fatal(err)
			}
			var accepted, failures, results int
			err = db.QueryRow(ctx, `SELECT max(accepted_attempt), count(*), (SELECT count(*) FROM task_events WHERE event_type='failed') FROM results`).Scan(&accepted, &results, &failures)
			if err != nil || accepted != 2 || results != 1 || failures != 0 {
				t.Fatalf("accepted=%d results=%d failures=%d err=%v", accepted, results, failures, err)
			}
		})
	}
}

func TestWorkerTimeoutAllowsRetry(t *testing.T) {
	ctx, db, dsn := testDB(t)
	t.Setenv("DATABASE_URL", dsn)
	id := insertTestTask(t, ctx, db, 2)
	opts := worker.Options{Once: true, Lease: 900 * time.Millisecond, PollInterval: 20 * time.Millisecond, TaskTimeout: 500 * time.Millisecond}
	late := func(job context.Context, _ string) (orders.Result, error) {
		<-job.Done()
		return orders.Result{Count: 1}, nil
	}
	if err := worker.RunWithOptions(ctx, opts, late); !errors.Is(err, worker.ErrTaskTimeout) {
		t.Fatalf("one-shot timeout: %v", err)
	}
	var retryable bool
	err := db.QueryRow(ctx, `SELECT status='running' AND attempt=1 AND NOT EXISTS(SELECT FROM results)
		AND EXISTS(SELECT FROM task_events WHERE event_type='renewed') FROM tasks WHERE id=$1`, id).Scan(&retryable)
	if err != nil || !retryable {
		t.Fatalf("timeout must leave task retryable: %v %v", retryable, err)
	}
	// Дожидаемся реального истечения срока и проверяем повторный захват.
	wait, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for {
		next, err := queue.Claim(wait, db, "replacement", queue.DefaultLease)
		if err != nil {
			t.Fatal(err)
		}
		if next != nil {
			if next.ID != id || next.Attempt != 2 {
				t.Fatalf("replacement: %+v", next)
			}
			if err := worker.Process(ctx, db, *next, queue.DefaultLease, orders.Compute); err != nil {
				t.Fatal(err)
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	var ok bool
	err = db.QueryRow(ctx, "SELECT accepted_attempt=2 AND order_count=3 AND total_kopecks=12500 FROM results WHERE task_id=$1", id).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("accepted replacement: %v %v", ok, err)
	}
}

func TestTimeoutDoesNotStopDaemon(t *testing.T) {
	ctx, db, dsn := testDB(t)
	t.Setenv("DATABASE_URL", dsn)
	id := insertTestTask(t, ctx, db, 1)
	opts := worker.Options{Lease: 500 * time.Millisecond, PollInterval: 20 * time.Millisecond, TaskTimeout: 75 * time.Millisecond}
	run, stop := context.WithTimeout(ctx, 4*time.Second)
	done := make(chan error, 1)
	go func() {
		done <- worker.RunWithOptions(run, opts, func(job context.Context, _ string) (orders.Result, error) {
			<-job.Done()
			return orders.Result{}, job.Err()
		})
	}()
	defer func() {
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("daemon: %v", err)
		}
	}()
	for {
		var ok bool
		err := db.QueryRow(run, `SELECT status='failed' AND attempt=1 AND NOT EXISTS(SELECT FROM results)
			AND EXISTS(SELECT FROM worker_heartbeats WHERE expires_at>now()) FROM tasks WHERE id=$1`, id).Scan(&ok)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestReadinessRequiresDatabase(t *testing.T) {
	ctx, db, _ := testDB(t)
	api := httpapi.Handler(db)
	check := func(path string, want int) {
		t.Helper()
		rec := httptest.NewRecorder()
		api.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != want {
			t.Errorf("%s: got %d want %d", path, rec.Code, want)
		}
	}

	check("/readyz", http.StatusOK)
	check("/workersz", http.StatusServiceUnavailable)
	applyMigrations(t, ctx, db, "006_worker_activity.sql")
	insertTestTask(t, ctx, db, 2)
	if err := queue.RecordActivity(ctx, db, "a", time.Minute); err != nil {
		t.Fatal(err)
	}
	check("/workersz", http.StatusOK)
	if _, err := db.Exec(ctx, "UPDATE worker_heartbeats SET expires_at=now()"); err != nil {
		t.Fatal(err)
	}
	check("/workersz", http.StatusServiceUnavailable)
	check("/readyz", http.StatusOK)
	a, err := queue.ReadActivity(ctx, db)
	if err != nil || a.SchemaVersion != 6 || a.ActiveWorkers != 0 || a.Queued != 1 || a.Running != 0 || a.OldestQueuedSeconds < 0 {
		t.Fatalf("activity=%+v err=%v", a, err)
	}
	db.Close()
	check("/workersz", http.StatusServiceUnavailable)
	check("/readyz", http.StatusServiceUnavailable)
	check("/healthz", http.StatusOK)
}
