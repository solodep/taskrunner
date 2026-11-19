package queue

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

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
