package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"taskrunner/internal/orders"
	"taskrunner/internal/queue"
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
		done <- processWithGrace(ctx, false, 60*time.Millisecond, nil, queue.Task{}, time.Second, compute)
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
