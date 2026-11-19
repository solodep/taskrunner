package queue

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// TemporaryDBError определяет временные сбои БД, после которых можно повторить запрос.
func TemporaryDBError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var server *pgconn.PgError
	if errors.As(err, &server) {
		switch server.Code {
		case "40001", "40P01", "55P03", "57P01":
			return true
		default:
			return strings.HasPrefix(server.Code, "08") || strings.HasPrefix(server.Code, "53")
		}
	}
	var network net.Error
	return errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}
