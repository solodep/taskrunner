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
	"taskrunner/internal/orders"
	"taskrunner/internal/queue"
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
