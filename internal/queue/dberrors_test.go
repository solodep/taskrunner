package queue

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type safeRetryCanceled struct{}

func (safeRetryCanceled) Error() string     { return "context already done: context canceled" }
func (safeRetryCanceled) SafeToRetry() bool { return true }
func (safeRetryCanceled) Unwrap() error     { return context.Canceled }

func TestTemporaryDBError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"context.Canceled", context.Canceled, false},
		{"pgconn-style wrapped canceled", safeRetryCanceled{}, false},
		{"context.DeadlineExceeded", context.DeadlineExceeded, true},
		{"wrapped DeadlineExceeded", fmt.Errorf("tx: %w", context.DeadlineExceeded), true},
		{"io.EOF", io.EOF, true},
		{"io.ErrUnexpectedEOF", io.ErrUnexpectedEOF, true},
		{"08006 connection_failure", &pgconn.PgError{Code: "08006"}, true},
		{"53000 insufficient_resources", &pgconn.PgError{Code: "53000"}, true},
		{"53100 disk_full", &pgconn.PgError{Code: "53100"}, true},
		{"53200 out_of_memory", &pgconn.PgError{Code: "53200"}, true},
		{"53300 too_many_connections", &pgconn.PgError{Code: "53300"}, true},
		{"53400 configuration_limit_exceeded", &pgconn.PgError{Code: "53400"}, true},
		{"58030 io_error", &pgconn.PgError{Code: "58030"}, true},
		{"55P03 lock_not_available", &pgconn.PgError{Code: "55P03"}, true},
		{"40001 serialization_failure", &pgconn.PgError{Code: "40001"}, true},
		{"25006 read_only_sql_transaction", &pgconn.PgError{Code: "25006"}, true},
		{"28P01 invalid_password", &pgconn.PgError{Code: "28P01"}, false},
		{"42501 insufficient_privilege", &pgconn.PgError{Code: "42501"}, false},
		{"23514 check_violation", &pgconn.PgError{Code: "23514"}, false},
		{"pgx.ErrNoRows", pgx.ErrNoRows, false},
		{"ErrOwnershipLost", ErrOwnershipLost, false},
		{"ErrResultConflict", ErrResultConflict, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := TemporaryDBError(tc.err); got != tc.want {
				t.Errorf("TemporaryDBError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestCommitOutcomeUnknown(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"EOF", io.EOF, true},
		{"DeadlineExceeded", context.DeadlineExceeded, true},
		{"08007", &pgconn.PgError{Code: "08007"}, true},
		{"40003", &pgconn.PgError{Code: "40003"}, true},
		{"40001 confirmed rollback", &pgconn.PgError{Code: "40001"}, false},
		{"ErrTxCommitRollback", pgx.ErrTxCommitRollback, false},
		{"generic client error", errors.New("broken pipe"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := commitOutcomeUnknown(tc.err); got != tc.want {
				t.Errorf("commitOutcomeUnknown(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestHasPoolMaxConns(t *testing.T) {
	for _, tc := range []struct {
		dsn  string
		want bool
	}{
		{"postgres://runner:secret@127.0.0.1:5432/tasks?sslmode=disable", false},
		{"postgres://runner:pool_max_conns=99@127.0.0.1:5432/tasks?sslmode=disable", false},
		{"postgres://runner:secret@127.0.0.1:5432/tasks?pool_max_conns=20", true},
		{"postgresql://runner:secret@127.0.0.1:5432/tasks?sslmode=disable&pool_max_conns=20", true},
		{"host=127.0.0.1 user=runner dbname=tasks", false},
		{"host=127.0.0.1 password='pool_max_conns=99' dbname=tasks", false},
		{"host=127.0.0.1 pool_max_conns = 20 dbname=tasks", true},
	} {
		if got := hasPoolMaxConns(tc.dsn); got != tc.want {
			t.Errorf("hasPoolMaxConns(%q) = %v, want %v", tc.dsn, got, tc.want)
		}
	}
}
