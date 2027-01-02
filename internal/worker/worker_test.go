package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
)

func TestNextRetryAtSpacesDelayedRetries(t *testing.T) {
	now := time.Now()
	// Обычный случай: следующий слот в будущем.
	future := nextRetryAt(now, 5*time.Second, now.Add(15*time.Second))
	if d := future.Sub(now); d < 4900*time.Millisecond || d > 5100*time.Millisecond {
		t.Fatalf("normal slot delta=%v, want ~5s", d)
	}

	// Задержка подтверждения: слот в прошлом, но до конца лиза еще 700ms.
	delayed := nextRetryAt(now.Add(-1300*time.Millisecond), time.Second, now.Add(700*time.Millisecond))
	if d := time.Until(delayed); d < 150*time.Millisecond || d > 260*time.Millisecond {
		t.Fatalf("delayed slot delta=%v, want ~233ms", d)
	}

	// Лиз уже истек: пробуем сразу.
	expired := nextRetryAt(now.Add(-5*time.Second), time.Second, now.Add(-10*time.Millisecond))
	if d := time.Until(expired); d > 20*time.Millisecond {
		t.Fatalf("expired slot delta=%v, want <=0", d)
	}
}

func TestRunWithPollIntervalRejectsInvalidArguments(t *testing.T) {
	noop := func(context.Context, string) (orders.Result, error) { return orders.Result{}, nil }
	opts := Options{Lease: time.Second, TaskTimeout: time.Minute, PollInterval: DefaultPollInterval, MaxPollInterval: time.Millisecond}
	if err := RunWithOptions(context.Background(), opts, noop); err == nil {
		t.Fatal("poll limit shorter than initial interval accepted")
	}
	for _, timeout := range []time.Duration{0, -time.Second} {
		opts := Options{Lease: time.Second, PollInterval: DefaultPollInterval, TaskTimeout: timeout}
		if err := RunWithOptions(context.Background(), opts, noop); err == nil {
			t.Fatalf("invalid task timeout accepted: %s", timeout)
		}
	}
	if err := RunWithPollInterval(context.Background(), true, 0, DefaultPollInterval, noop); err == nil {
		t.Fatal("zero lease accepted")
	}
	if err := RunWithPollInterval(context.Background(), true, time.Second, 0, noop); err == nil {
		t.Fatal("zero poll interval accepted")
	}
	if err := RunWithPollInterval(context.Background(), true, time.Second, -time.Millisecond, noop); err == nil {
		t.Fatal("negative poll interval accepted")
	}
	if err := RunWithPollInterval(context.Background(), true, time.Second, DefaultPollInterval, nil); err == nil {
		t.Fatal("nil compute accepted")
	}
	if err := RunWithGrace(context.Background(), true, time.Second, DefaultPollInterval, -time.Second, noop); err == nil {
		t.Fatal("negative grace accepted")
	}
	if err := Process(context.Background(), nil, queue.Task{}, time.Second, nil); err == nil {
		t.Fatal("Process accepted nil compute")
	}
	for _, lease := range []time.Duration{-time.Second, 0, time.Nanosecond, 2 * time.Microsecond} {
		called := false
		err := Process(context.Background(), nil, queue.Task{}, lease, func(context.Context, string) (orders.Result, error) {
			called = true
			return orders.Result{}, nil
		})
		if err == nil || called {
			t.Fatalf("lease=%s: called=%v err=%v", lease, called, err)
		}
	}
}

func TestComputationIgnoresCancellation(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	done := make(chan error, 1)
	go func() {
		opts := Options{Lease: time.Minute, TaskTimeout: 40 * time.Millisecond}
		done <- process(context.Background(), nil, queue.Task{}, opts, func(context.Context, string) (orders.Result, error) {
			<-release
			return orders.Result{}, nil
		}, nil)
	}()
	select {
	case err := <-done:
		if !errors.Is(err, errComputeStuck) || !errors.Is(err, ErrTaskTimeout) {
			t.Fatalf("unresponsive compute: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker blocked by unresponsive compute")
	}
}

func TestWorkerProbes(t *testing.T) {
	m := newActivityMonitor(Options{Lease: time.Second, PollInterval: DefaultPollInterval})
	h := m.probes()
	check := func(path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want {
			t.Fatalf("%s: got %d want %d", path, w.Code, want)
		}
	}
	check("/readyz", 503)
	m.record()
	check("/readyz", 200)
	stale := time.Now().Add(-m.ttl)
	m.last.Store(&stale)
	check("/readyz", 503)
	check("/healthz", 200)
}

func TestProcessWithGraceCancelsAfterDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	compute := func(jobCtx context.Context, _ string) (orders.Result, error) {
		close(started)
		<-jobCtx.Done()
		return orders.Result{}, jobCtx.Err()
	}

	done := make(chan error, 1)
	go func() {
		opts := Options{Lease: time.Second, ShutdownGrace: 60 * time.Millisecond, TaskTimeout: time.Minute}
		done <- processWithGrace(ctx, nil, queue.Task{}, opts, compute, nil)
	}()

	<-started
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("processWithGrace err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("grace timeout did not cancel")
	}
}
