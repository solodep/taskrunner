package queue

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TemporaryDBError определяет временные сбои БД, после которых можно повторить запрос.
// Если оборвался COMMIT, вызывающий код отдельно сверяет его исход.
func TemporaryDBError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var server *pgconn.PgError
	if errors.As(err, &server) {
		switch server.Code {
		case "57P05", "25P03", "57P01", "57P02", "57P03", "40001", "40003", "40P01", "55P03", "57014", "25006":
			return true
		default:
			return strings.HasPrefix(server.Code, "08") || strings.HasPrefix(server.Code, "53")
		}
	}
	var network net.Error
	return errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func commitOutcomeUnknown(err error) bool {
	var serverErr *pgconn.PgError
	return !errors.Is(err, pgx.ErrTxCommitRollback) &&
		(!errors.As(err, &serverErr) || serverErr.Code == "08007" || serverErr.Code == "40003")
}
