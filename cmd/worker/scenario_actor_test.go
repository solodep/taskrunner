package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
)

// Родитель задает порядок команд через stdin, у каждого дочернего процесса свой пул к БД.
func TestScenarioActor(t *testing.T) {
	name := os.Getenv("TASKRUNNER_ACTOR")
	if name == "" {
		t.Skip("scenario subprocess")
	}
	ctx := context.Background()
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var task *queue.Task
	fmt.Println("ready")
	input := bufio.NewScanner(os.Stdin)
	for input.Scan() {
		command := input.Text()
		reply := "ok"
		switch command {
		case "basic-drain", "protected-drain":
			err = drainComparison(ctx, db, name, command == "basic-drain")
		case "basic-claim", "basic-reissue":
			task, err = basicClaim(ctx, db, name, command == "basic-reissue")
			reply = "idle"
			if task != nil {
				reply = "claimed"
			}
		case "basic-finish":
			if task == nil {
				t.Fatal("finish without task")
			}
			result, computeErr := orders.Compute(ctx, task.Dataset)
			if computeErr != nil {
				t.Fatal(computeErr)
			}
			err = basicFinish(ctx, db, *task, result)
		case "claim", "short":
			lease := queue.DefaultLease
			if command == "short" {
				lease = time.Second
			}
			task, err = queue.Claim(ctx, db, name, lease)
			if task == nil {
				reply = "idle"
			} else {
				reply = "claimed"
			}
		case "submit", "conflict":
			version := queue.DatasetVersion
			if command == "conflict" {
				version = "other"
			}
			var created bool
			_, created, err = queue.Submit(ctx, db, scenarioSubmissionID, queue.DatasetID, version)
			if created {
				reply = "created"
			}
		case "renew":
			if task == nil {
				t.Fatal("renew without task")
			}
			err = queue.Renew(ctx, db, *task, queue.DefaultLease)
		case "finish", "before-commit", "after-commit", "lost-reply":
			if task == nil {
				t.Fatal("finish without task")
			}
			result, computeErr := orders.Compute(ctx, task.Dataset)
			var starter queue.TransactionStarter = db
			if command == "lost-reply" {
				starter = &lostReplyDB{Pool: db, committed: true}
			}
			if command == "before-commit" || command == "after-commit" {
				starter = commitBarrierDB{db, command, input}
			}
			err = queue.Finish(ctx, starter, *task, result, computeErr)
		default:
			t.Fatalf("unknown actor command %q", command)
		}
		switch {
		case errors.Is(err, queue.ErrOwnershipLost):
			reply = "rejected"
		case errors.Is(err, queue.ErrInputConflict):
			reply = "conflict"
		case err != nil:
			t.Fatal(err)
		}
		fmt.Println(reply)
	}
	if err := input.Err(); err != nil {
		t.Fatal(err)
	}
}

type commitBarrierDB struct {
	*pgxpool.Pool
	point string
	input *bufio.Scanner
}

func (db commitBarrierDB) Begin(ctx context.Context) (pgx.Tx, error) {
	return db.BeginTx(ctx, pgx.TxOptions{})
}

func (db commitBarrierDB) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	tx, err := db.Pool.BeginTx(ctx, txOptions)
	if err != nil {
		return nil, err
	}
	return commitBarrierTx{tx, db}, nil
}

type commitBarrierTx struct {
	pgx.Tx
	barrier commitBarrierDB
}

func (tx commitBarrierTx) Commit(ctx context.Context) error {
	if tx.barrier.point == "after-commit" {
		if err := tx.Tx.Commit(ctx); err != nil {
			return err
		}
	}
	fmt.Println(tx.barrier.point)
	if !tx.barrier.input.Scan() {
		return io.EOF
	}
	if tx.barrier.point == "before-commit" {
		return tx.Tx.Commit(ctx)
	}
	return nil
}

type scenarioActor struct {
	cmd  *exec.Cmd
	in   io.WriteCloser
	out  *bufio.Reader
	name string
}

func startScenarioActor(t *testing.T, ctx context.Context, dsn, name string) *scenarioActor {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestScenarioActor$")
	cmd.Env = append(os.Environ(), "TASKRUNNER_ACTOR="+name, "DATABASE_URL="+dsn)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	a := &scenarioActor{cmd, in, bufio.NewReader(out), name}
	t.Cleanup(func() {
		in.Close()
		if cmd.ProcessState == nil {
			if err := cmd.Wait(); err != nil {
				t.Errorf("actor %s: %v", name, err)
			}
		}
	})
	if got := a.read(t); got != "ready" {
		t.Fatalf("%s startup: %s", name, got)
	}
	return a
}

func (a *scenarioActor) send(t *testing.T, command string) {
	t.Helper()
	if _, err := fmt.Fprintln(a.in, command); err != nil {
		t.Fatal(err)
	}
}

func (a *scenarioActor) read(t *testing.T) string {
	t.Helper()
	s, err := a.out.ReadString('\n')
	if err != nil {
		t.Fatalf("%s reply: %s %v", a.name, s, err)
	}
	return strings.TrimSpace(s)
}

func (a *scenarioActor) expect(t *testing.T, command, want string) {
	t.Helper()
	a.send(t, command)
	if got := a.read(t); got != want {
		t.Fatalf("%s %s: got %q, want %q", a.name, command, got, want)
	}
}

func (a *scenarioActor) kill(t *testing.T) {
	t.Helper()
	if err := a.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := a.cmd.Wait(); err == nil {
		t.Fatal("expected killed process")
	}
}
