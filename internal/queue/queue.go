package queue

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const DefaultLease = 15 * time.Second

var ErrOwnershipLost = errors.New("ownership lost")
var ErrResultConflict = errors.New("result conflict")

type Task struct {
	ID      string
	Dataset string
	Attempt int
	Worker  string
	RenewBy time.Time `json:"-"`
}

type TransactionStarter interface {
	Begin(context.Context) (pgx.Tx, error)
}

func hasPoolMaxConns(dsn string) bool {
	return strings.Contains(strings.ToLower(dsn), "pool_max_conns")
}

// OpenPool разбирает dsn и ограничивает MaxConns сверху, если pool_max_conns не задан явно.
func OpenPool(ctx context.Context, dsn string, defaultMaxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if defaultMaxConns > 0 && !hasPoolMaxConns(dsn) && cfg.MaxConns > defaultMaxConns {
		cfg.MaxConns = defaultMaxConns
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

func rollbackTx(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}

func runQueueTx(ctx context.Context, db TransactionStarter, fn func(pgx.Tx) error) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackTx(tx)
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
