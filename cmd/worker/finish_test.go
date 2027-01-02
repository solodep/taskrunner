package main

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
)

// По умолчанию перехватываем только первый COMMIT.
type lostReplyDB struct {
	*pgxpool.Pool
	committed       bool
	begins          int
	replyErr        error
	beforeReplay    func()
	loseSecondReply bool
	beforeCommit    func(pgx.Tx)
	afterCommit     func(context.Context)
}

func TestFailedFinishLostReply(t *testing.T) {
	for _, committed := range []bool{true, false} {
		ctx, db, _ := testDB(t)
		if _, err := db.Exec(ctx, "INSERT INTO tasks DEFAULT VALUES"); err != nil {
			t.Fatal(err)
		}
		task, err := queue.Claim(ctx, db, "owner", time.Minute)
		if err != nil || task == nil {
			t.Fatalf("claim %v %v", task, err)
		}
		fault := &lostReplyDB{Pool: db, committed: committed}
		if err := queue.Finish(ctx, fault, *task, orders.Result{}, errors.New("invalid CSV\x00\xff")); err != nil {
			t.Errorf("committed=%v: %v", committed, err)
		}

		var ok bool
		err = db.QueryRow(ctx, `SELECT status='failed' AND (SELECT count(*) FROM results)=0
			AND (SELECT count(*) FROM task_events WHERE event_type='failed' AND detail='invalid CSV��')=1
			AND (SELECT count(*) FROM task_events WHERE event_type='finish_rejected')=0 FROM tasks`).Scan(&ok)
		if err != nil || !ok {
			t.Errorf("committed=%v terminal=%v err=%v", committed, ok, err)
		}
	}
}

func (db *lostReplyDB) Begin(ctx context.Context) (pgx.Tx, error) {
	return db.BeginTx(ctx, pgx.TxOptions{})
}

func (db *lostReplyDB) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	if db.begins == 1 && db.beforeReplay != nil {
		db.beforeReplay()
	}
	tx, err := db.Pool.BeginTx(ctx, txOptions)
	db.begins++
	if err != nil || (db.begins != 1 && !(db.begins == 2 && db.loseSecondReply)) {
		return tx, err
	}
	return lostReplyTx{Tx: tx, committed: db.committed, replyErr: db.replyErr,
		beforeCommit: db.beforeCommit, afterCommit: db.afterCommit}, nil
}

func TestFailedReplayAfterLeaseExhaustion(t *testing.T) {
	ctx, db, _ := testDB(t)
	if _, err := db.Exec(ctx, "INSERT INTO tasks(max_attempts) VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	task, err := queue.Claim(ctx, db, "owner", time.Minute)
	if err != nil || task == nil {
		t.Fatalf("claim %v %v", task, err)
	}
	fault := &lostReplyDB{Pool: db, beforeReplay: func() {
		if _, err := db.Exec(ctx, "UPDATE tasks SET lease_until=clock_timestamp()"); err != nil {
			t.Fatal(err)
		}

		if got, err := queue.Claim(ctx, db, "replacement", time.Minute); err != nil || got != nil {
			t.Fatalf("exhausted claim %v %v", got, err)
		}
	}}
	// Текст и номер попытки совпадают с событием истечения, но первая транзакция откатилась,
	// так что повтор должен получить отказ.
	err = queue.Finish(ctx, fault, *task, orders.Result{}, errors.New("attempt limit reached after expiry"))
	if !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("replay returned %v", err)
	}

	var failures, rejections int
	err = db.QueryRow(ctx, "SELECT count(*) FILTER (WHERE event_type='failed'),count(*) FILTER (WHERE event_type='finish_rejected') FROM task_events").Scan(&failures, &rejections)
	if err != nil || failures != 1 || rejections != 1 {
		t.Fatalf("failures=%d rejections=%d err=%v", failures, rejections, err)
	}
}

type lostReplyTx struct {
	pgx.Tx
	committed    bool
	replyErr     error
	beforeCommit func(pgx.Tx)
	afterCommit  func(context.Context)
}

func (tx lostReplyTx) Commit(ctx context.Context) error {
	if tx.beforeCommit != nil {
		tx.beforeCommit(tx.Tx)
	}
	var err error
	if tx.committed {
		err = tx.Tx.Commit(ctx)
	} else {
		err = tx.Tx.Rollback(ctx)
	}

	if err != nil {
		return err
	}
	if tx.afterCommit != nil {
		tx.afterCommit(ctx)
	}
	if tx.replyErr != nil {
		return tx.replyErr
	}
	return io.ErrUnexpectedEOF
}

func TestFinishLostReply(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
		replyErr  error
	}{
		{"committed", true, nil}, {"rolled_back", false, nil},
		{"unknown_transaction_resolution", true, &pgconn.PgError{Code: "08007"}},
		{"unknown_statement_completion", false, &pgconn.PgError{Code: "40003"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, db, _ := testDB(t)
			if _, err := db.Exec(ctx, "INSERT INTO tasks DEFAULT VALUES"); err != nil {
				t.Fatal(err)
			}
			task, err := queue.Claim(ctx, db, "A", time.Minute)
			if err != nil || task == nil {
				t.Fatalf("claim: %v %v", task, err)
			}
			result := orders.Result{Count: 3, TotalKopecks: 12500}
			fault := &lostReplyDB{Pool: db, committed: tc.committed, replyErr: tc.replyErr}
			if err := queue.Finish(ctx, fault, *task, result, nil); err != nil || fault.begins != 2 {
				t.Fatalf("finish: %v, transactions: %d", err, fault.begins)
			}
			// Повторные подтверждения могут прийти одновременно.
			acks := make(chan error, 2)
			for i := 0; i < 2; i++ {
				go func() { acks <- queue.Finish(ctx, db, *task, result, nil) }()
			}
			for i := 0; i < 2; i++ {
				if err := <-acks; err != nil {
					t.Error(err)
				}
			}
			other := *task
			other.Worker = "B"
			if err := queue.Finish(ctx, db, other, result, nil); !errors.Is(err, queue.ErrOwnershipLost) {
				t.Fatalf("other worker: %v", err)
			}
			other = *task
			other.Attempt--
			if err := queue.Finish(ctx, db, other, result, nil); !errors.Is(err, queue.ErrOwnershipLost) {
				t.Fatalf("other attempt: %v", err)
			}
			if err := queue.Finish(ctx, db, *task, orders.Result{Count: 4, TotalKopecks: 12500}, nil); !errors.Is(err, queue.ErrResultConflict) {
				t.Fatalf("conflict: %v", err)
			}
			var ok bool
			err = db.QueryRow(ctx, `SELECT t.status='completed' AND t.attempt=1 AND r.accepted_attempt=1
				AND r.order_count=3 AND r.total_kopecks=12500
				AND (SELECT count(*) FROM results)=1
				AND (SELECT count(*) FROM task_events WHERE event_type='completed')=1
				AND (SELECT count(*) FROM task_events WHERE event_type='finish_rejected')=3
				FROM tasks t JOIN results r ON r.task_id=t.id WHERE t.id=$1`, task.ID).Scan(&ok)
			if err != nil || !ok {
				t.Fatalf("database after replay: %v %v", ok, err)
			}
		})
	}
}

func TestRejectedFinishLostReply(t *testing.T) {
	for _, committed := range []bool{false, true} {
		for _, conflict := range []bool{false, true} {
			ctx, db, _ := testDB(t)
			if _, err := db.Exec(ctx, "INSERT INTO tasks DEFAULT VALUES"); err != nil {
				t.Fatal(err)
			}
			task, err := queue.Claim(ctx, db, "original", time.Minute)
			if err != nil || task == nil {
				t.Fatalf("claim %v %v", task, err)
			}
			accepted := orders.Result{Count: 3, TotalKopecks: 12500}
			fault := &lostReplyDB{Pool: db, committed: committed}
			wantErr, wantReason, wantAttempt := queue.ErrOwnershipLost, "lease expired", 2
			if conflict {
				wantErr, wantReason, wantAttempt = queue.ErrResultConflict, "different result", 1
				if err := queue.Finish(ctx, db, *task, accepted, nil); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := db.Exec(ctx, "UPDATE tasks SET lease_until=clock_timestamp()"); err != nil {
					t.Fatal(err)
				}
				fault.beforeReplay = func() {
					next, err := queue.Claim(ctx, db, "replacement", time.Minute)
					if err != nil || next == nil {
						t.Fatalf("replacement %v %v", next, err)
					}
					if err := queue.Finish(ctx, db, *next, accepted, nil); err != nil {
						t.Fatal(err)
					}
				}
			}
			err = queue.Finish(ctx, fault, *task, orders.Result{}, nil)
			if !errors.Is(err, wantErr) {
				t.Errorf("committed=%v conflict=%v: %v", committed, conflict, err)
			}
			var ok bool
			err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM task_events WHERE event_type='finish_rejected')=1
				AND EXISTS(SELECT FROM task_events WHERE event_type='finish_rejected' AND detail=$1 AND worker_id='original' AND attempt=1)
				AND (SELECT count(*) FROM results WHERE accepted_attempt=$2 AND total_kopecks=12500)=1`, wantReason, wantAttempt).Scan(&ok)
			if err != nil || !ok {
				t.Errorf("committed=%v conflict=%v consistent=%v err=%v", committed, conflict, ok, err)
			}
		}
	}
}
