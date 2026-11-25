package queue

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Временный общий ретрай коротких транзакций на временных ошибках БД.
func retryTx(ctx context.Context, db TransactionStarter, attempts int, fn func(pgx.Tx) error) error {
	var err error
	for i := 0; i < attempts; i++ {
		err = runQueueTx(ctx, db, fn)
		if err == nil || !TemporaryDBError(err) || ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return err
}
