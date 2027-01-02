package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
	"github.com/solodep/taskrunner/internal/worker"
)

// Дочерний процесс для межпроцессных тестов (запускает тот же цикл воркера).
func TestChildWorker(t *testing.T) {
	if os.Getenv("TASKRUNNER_CHILD") != "1" {
		t.Skip("worker subprocess only")
	}
	lease := queue.DefaultLease
	compute := orders.Compute
	if os.Getenv("TASKRUNNER_HOLD") == "1" {
		lease = 6 * time.Second
		compute = func(ctx context.Context, _ string) (orders.Result, error) {
			<-ctx.Done()
			return orders.Result{}, ctx.Err()
		}
	}

	if err := worker.Run(context.Background(), true, lease, compute); err != nil {
		t.Fatal(err)
	}
}

func TestInterruptedOneShotExit(t *testing.T) {
	if os.Getenv("TASKRUNNER_CHILD_ONCE_CLI") == "1" {
		os.Args = []string{os.Args[0], "-once", "-demo-delay=1m"}
		main()
		return
	}
	if runtime.GOOS == "windows" {
		t.Skip("requires sending SIGTERM to a child process")
	}
	ctx, db, dsn := testDB(t)
	id := insertTestTask(t, ctx, db, 2)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestInterruptedOneShotExit$")
	cmd.Env = append(os.Environ(), "TASKRUNNER_CHILD_ONCE_CLI=1", "DATABASE_URL="+dsn)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	for {
		var status string
		if err := db.QueryRow(ctx, "SELECT status FROM tasks WHERE id=$1", id).Scan(&status); err != nil {
			t.Fatal(err)
		}

		if status == "running" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	var exitErr *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("interrupted -once exit: %v", err)
	}
}

var testSchemaSeq atomic.Uint64

func testDB(t *testing.T) (context.Context, *pgxpool.Pool, string) {
	t.Helper()
	ctx, db, dsn := testSchema(t)
	applyMigrations(t, ctx, db, "001_queue.sql", "002_leases.sql", "003_submission.sql", "004_claim_fifo.sql", "005_indexes_and_checks.sql", "006_worker_activity.sql")
	return ctx, db, dsn
}

func testSchema(t *testing.T) (context.Context, *pgxpool.Pool, string) {
	t.Helper()
	conn := os.Getenv("TEST_DATABASE_URL")
	if conn == "" {
		t.Skip("set TEST_DATABASE_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	t.Cleanup(cancel)
	admin, err := pgxpool.New(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	var nonce [4]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("runner_test_%d_%d_%s", os.Getpid(), testSchemaSeq.Add(1), hex.EncodeToString(nonce[:]))
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	u, err := url.Parse(conn)
	if err != nil {
		t.Fatal(err)
	}
	params := u.Query()
	params.Set("search_path", schema)
	params.Set("application_name", schema)
	u.RawQuery = params.Encode()
	db, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return ctx, db, u.String()
}

func applyMigrations(t *testing.T, ctx context.Context, db *pgxpool.Pool, names ...string) {
	t.Helper()
	for _, name := range names {
		migration, err := os.ReadFile(filepath.Join("..", "..", "migrations", name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, string(migration)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestCompetingProcesses(t *testing.T) {
	ctx, db, dsn := testDB(t)
	var taskID string
	if err := db.QueryRow(ctx, "INSERT INTO tasks DEFAULT VALUES RETURNING id::text").Scan(&taskID); err != nil {
		t.Fatal(err)
	}

	// Блокируем единственную строку в другой транзакции для проверки SKIP LOCKED.
	lock, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	if _, err := lock.Exec(ctx, "SELECT id FROM tasks FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	probe, stopProbe := context.WithTimeout(ctx, 2*time.Second)
	task, err := queue.Claim(probe, db, "probe", queue.DefaultLease)
	stopProbe()
	if err != nil || task != nil {
		t.Fatalf("locked row: task=%v err=%v", task, err)
	}

	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	commands := make([]*exec.Cmd, 2)
	logs := make([]strings.Builder, len(commands))
	for i := range commands {
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestChildWorker$")
		cmd.Env = append(os.Environ(), "TASKRUNNER_CHILD=1", "DATABASE_URL="+dsn)
		cmd.Stdout, cmd.Stderr = &logs[i], &logs[i]
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		commands[i] = cmd
	}

	for i, cmd := range commands {
		if err := cmd.Wait(); err != nil {
			t.Errorf("worker %d: %v: %s", i, err, logs[i].String())
		}
	}
	var status string
	var attempt, accepted, count, total, claims, completions int
	err = db.QueryRow(ctx, `SELECT status, attempt, accepted_attempt, order_count, total_kopecks,
        (SELECT count(*) FROM task_events WHERE task_id=t.id AND event_type='claimed'),
        (SELECT count(*) FROM task_events WHERE task_id=t.id AND event_type='completed')
        FROM tasks t JOIN results r ON r.task_id=t.id WHERE t.id=$1`, taskID).
		Scan(&status, &attempt, &accepted, &count, &total, &claims, &completions)
	if err != nil {
		t.Fatal(err)
	}

	if status != "completed" || attempt != 1 || accepted != 1 || count != 3 || total != 12500 || claims != 1 || completions != 1 {
		t.Fatalf("status=%s attempt=%d accepted=%d count=%d total=%d claims=%d completed=%d", status, attempt, accepted, count, total, claims, completions)
	}
}

func TestLeaseRules(t *testing.T) {
	ctx, db, _ := testDB(t)
	if _, err := db.Exec(ctx, "INSERT INTO tasks(max_attempts) VALUES(2)"); err != nil {
		t.Fatal(err)
	}
	claim := func(name string) *queue.Task {
		task, err := queue.Claim(ctx, db, name, time.Minute)
		if err != nil || task == nil {
			t.Fatalf("claim: %v, %v", task, err)
		}
		return task
	}
	expire := func() {
		if _, err := db.Exec(ctx, "UPDATE tasks SET lease_until=clock_timestamp() WHERE status='running'"); err != nil {
			t.Fatal(err)
		}
	}
	a := claim("A")
	expire()
	if err := queue.Renew(ctx, db, *a, time.Minute); !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("expired renewal: %v", err)
	}

	if err := queue.Finish(ctx, db, *a, orders.Result{}, nil); !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("expired finish: %v", err)
	}
	b := claim("B")
	if b.ID != a.ID || b.Attempt != 2 {
		t.Fatalf("unexpected reissue: %+v", b)
	}
	if err := queue.Finish(ctx, db, *a, orders.Result{}, nil); !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("stale finish: %v", err)
	}

	if err := queue.Renew(ctx, db, *a, time.Minute); !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("stale renewal: %v", err)
	}
	expire()
	task, err := queue.Claim(ctx, db, "C", time.Minute)
	if err != nil || task != nil {
		t.Fatalf("exhausted claim: %v, %v", task, err)
	}
	var ok bool
	err = db.QueryRow(ctx, `SELECT status='failed' AND attempt=2 AND lease_until IS NULL
        AND (SELECT count(*) FROM results)=0
        AND (SELECT count(*) FROM task_events WHERE detail='lease expired' AND event_type='finish_rejected')=1
        AND (SELECT count(*) FROM task_events WHERE detail='stale attempt' AND event_type='finish_rejected')=1
        AND (SELECT count(*) FROM task_events WHERE event_type='failed')=1 FROM tasks`).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("exhaustion/rejection audit: %v %v", ok, err)
	}
}

func TestRecoverKilledWorker(t *testing.T) {
	ctx, db, dsn := testDB(t)
	if _, err := db.Exec(ctx, "INSERT INTO tasks DEFAULT VALUES"); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, exe, "-test.run=^TestChildWorker$")
	child.Env = append(os.Environ(), "DATABASE_URL="+dsn, "TASKRUNNER_CHILD=1", "TASKRUNNER_HOLD=1")
	var childLog strings.Builder
	child.Stdout, child.Stderr = &childLog, &childLog
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	var exitErr error
	go func() { exitErr = child.Wait(); close(exited) }()
	defer func() {
		select {
		case <-exited:
		default:
			_ = child.Process.Kill()
			<-exited
		}
	}()
	// Убиваем процесс уже после первого успешного продления (доп. гонка есть в renew_long).
	for {
		var n int
		if err := db.QueryRow(ctx, "SELECT count(*) FROM task_events WHERE event_type='renewed'").Scan(&n); err != nil {
			t.Fatal(err)
		}

		if n > 0 {
			break
		}
		select {
		case <-exited:
			t.Fatalf("worker exited early: %v: %s", exitErr, childLog.String())
		case <-time.After(30 * time.Millisecond):
		}
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-exited
	if exitErr == nil {
		t.Fatal("worker exited normally")
	}

	var deadline time.Time
	if err := db.QueryRow(ctx, "SELECT lease_until FROM tasks WHERE status='running' AND attempt=1").Scan(&deadline); err != nil {
		t.Fatal(err)
	}
	// Опрашиваем очередь обычным -once воркером и сверяем время перевыдачи с lease_until убитого.
	for {
		replacement := exec.CommandContext(ctx, exe, "-test.run=^TestChildWorker$")
		replacement.Env = append(os.Environ(), "DATABASE_URL="+dsn, "TASKRUNNER_CHILD=1", "TASKRUNNER_HOLD=0")
		if out, err := replacement.CombinedOutput(); err != nil {
			t.Fatalf("replacement: %v %s", err, out)
		}

		var completed bool
		if err := db.QueryRow(ctx, "SELECT status='completed' FROM tasks").Scan(&completed); err != nil {
			t.Fatal(err)
		}
		if completed {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	var ok bool
	err = db.QueryRow(ctx, `SELECT t.status='completed' AND r.accepted_attempt=2 AND r.total_kopecks=12500
        AND (SELECT count(*) FROM task_events WHERE event_type='completed')=1
        AND (SELECT count(DISTINCT worker_id) FROM task_events WHERE event_type='claimed')=2
        AND EXISTS(SELECT FROM task_events WHERE event_type='claimed' AND attempt=2 AND event_time >= $1)
        FROM tasks t JOIN results r ON r.task_id=t.id`, deadline).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("recovery: %v %v", ok, err)
	}
}
