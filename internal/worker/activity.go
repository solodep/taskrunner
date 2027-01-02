package worker

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/queue"
)

type activityMonitor struct {
	ttl     time.Duration
	last    atomic.Pointer[time.Time]
	updated chan struct{}
}

func newActivityMonitor(opts Options) *activityMonitor {
	return &activityMonitor{
		ttl:     max(15*time.Second, opts.Lease, 3*max(opts.PollInterval, opts.MaxPollInterval)),
		updated: make(chan struct{}, 1),
	}
}

// Учитываем только успешные опросы очереди и продления, в том числе при пустой очереди.
func (m *activityMonitor) record() {
	if m == nil {
		return
	}
	now := time.Now()
	m.last.Store(&now)
	select {
	case m.updated <- struct{}{}:
	default:
	}
}

func (m *activityMonitor) remaining() time.Duration {
	if seen := m.last.Load(); seen != nil {
		return m.ttl - time.Since(*seen)
	}
	return 0
}

func (m *activityMonitor) probes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if m.remaining() <= 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

func (m *activityMonitor) start(ctx context.Context, db *pgxpool.Pool, id, addr string) (func(), error) {
	var srv *http.Server
	if addr != "" {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return nil, err
		}
		srv = &http.Server{Handler: m.probes(), ReadHeaderTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second}
		go func() {
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("worker probes", "err", err)
			}
		}()
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.publish(ctx, db, id)
	}()
	return func() {
		cancel()
		if srv != nil {
			_ = srv.Close()
		}
		<-done
		cleanup, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		_ = queue.ForgetWorker(cleanup, db, id) // При сбое запись истечет сама.
	}, nil
}

// Не задерживаем Claim и Renew записью статистики. При зависании цикла опроса
// фоновая горутина не может самостоятельно продлить присутствие воркера.
func (m *activityMonitor) publish(ctx context.Context, db *pgxpool.Pool, id string) {
	warned := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.updated:
		}
		if ttl := m.remaining(); ttl > 0 {
			pulse, stop := context.WithTimeout(ctx, time.Second)
			err := queue.RecordActivity(pulse, db, id, ttl)
			stop()
			if err != nil && !warned && ctx.Err() == nil {
				slog.Warn("worker monitoring unavailable, check migration 006", "err", err)
			}
			warned = err != nil
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}
