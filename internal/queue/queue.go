package queue

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const DefaultLease = 15 * time.Second
const transactionTimeout = 5 * time.Second

var ErrOwnershipLost = errors.New("ownership lost")
var ErrResultConflict = errors.New("result conflict")

type Task struct {
	ID      string
	Dataset string
	Attempt int
	Worker  string
	// RenewBy - локальная оценка дедлайна для планирования heartbeat;
	// реальную валидность лиза всегда проверяет PostgreSQL.
	RenewBy time.Time `json:"-"`
}

type TransactionStarter interface {
	Begin(context.Context) (pgx.Tx, error)
}

func hasPoolMaxConns(dsn string) bool {
	trimmed := strings.TrimSpace(dsn)
	if strings.HasPrefix(trimmed, "postgres://") || strings.HasPrefix(trimmed, "postgresql://") {
		if u, err := url.Parse(trimmed); err == nil {
			for k := range u.Query() {
				if strings.EqualFold(k, "pool_max_conns") {
					return true
				}
			}
			return false
		}
	}
	return hasKeywordOption(trimmed, "pool_max_conns")
}

func hasKeywordOption(dsn, key string) bool {
	i := 0
	for i < len(dsn) {
		for i < len(dsn) && (dsn[i] == ' ' || dsn[i] == '\t' || dsn[i] == '\n' || dsn[i] == '\r') {
			i++
		}
		if i >= len(dsn) {
			break
		}
		start := i
		for i < len(dsn) && dsn[i] != '=' && dsn[i] != ' ' && dsn[i] != '\t' {
			i++
		}
		name := dsn[start:i]
		for i < len(dsn) && (dsn[i] == ' ' || dsn[i] == '\t') {
			i++
		}
		if i >= len(dsn) || dsn[i] != '=' {
			continue
		}
		i++
		for i < len(dsn) && (dsn[i] == ' ' || dsn[i] == '\t') {
			i++
		}
		if strings.EqualFold(name, key) {
			return true
		}
		if i < len(dsn) && dsn[i] == '\'' {
			i++
			for i < len(dsn) {
				if dsn[i] == '\\' && i+1 < len(dsn) {
					i += 2
					continue
				}
				if dsn[i] == '\'' {
					i++
					break
				}
				i++
			}
		} else {
			for i < len(dsn) && dsn[i] != ' ' && dsn[i] != '\t' && dsn[i] != '\n' && dsn[i] != '\r' {
				i++
			}
		}
	}
	return false
}

// OpenPool разбирает dsn и ставит defaultMaxConns, если в dsn не указан pool_max_conns.
func OpenPool(ctx context.Context, dsn string, defaultMaxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if defaultMaxConns > 0 && !hasPoolMaxConns(dsn) {
		cfg.MaxConns = defaultMaxConns
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

type txOptionsStarter interface {
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

// Явно просим READ COMMITTED, чтобы строгий уровень изоляции на сервере не ломал
// воркеров ошибками 40001. Для вложенных pgx.Tx (savepoint) оставляем обычный Begin.
func beginQueueTx(ctx context.Context, db TransactionStarter) (pgx.Tx, error) {
	if starter, ok := db.(txOptionsStarter); ok {
		return starter.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	}
	return db.Begin(ctx)
}

func rollbackTx(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}

func runQueueTx(ctx context.Context, db TransactionStarter, fn func(pgx.Tx) error) error {
	tx, err := beginQueueTx(ctx, db)
	if err != nil {
		return err
	}
	defer rollbackTx(tx)
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func isLockTimeout(err error) bool {
	var server *pgconn.PgError
	return errors.As(err, &server) && server.Code == "55P03"
}

func sleepWithJitter(ctx context.Context, base time.Duration) error {
	if base <= 0 {
		return ctx.Err()
	}
	wait := base + rand.N(base)
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
