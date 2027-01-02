package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
	"github.com/solodep/taskrunner/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("worker failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	once := flag.Bool("once", false, "poll once and exit")
	lease := flag.Duration("lease", queue.DefaultLease, "lease duration")
	pollInterval := flag.Duration("poll-interval", worker.DefaultPollInterval, "empty queue poll interval")
	maxPoll := flag.Duration("max-poll-interval", 0, "increase idle interval up to this limit (0 = fixed)")
	shutdownGrace := flag.Duration("shutdown-grace", worker.DefaultShutdownGrace, "grace timeout on shutdown")
	taskTimeout := flag.Duration("task-timeout", worker.DefaultTaskTimeout, "maximum time per computation")
	healthAddr := flag.String("health-addr", "", "worker HTTP probe address (daemon only)")
	delay := flag.Duration("demo-delay", 0, "delay before compute (for demo)")
	flag.Parse()

	if flag.NArg() > 0 {
		return fmt.Errorf("unexpected args: %v", flag.Args())
	}
	if *delay < 0 {
		return errors.New("demo-delay < 0")
	}

	compute := orders.Compute
	if *delay > 0 {
		compute = func(ctx context.Context, dataset string) (orders.Result, error) {
			timer := time.NewTimer(*delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return orders.Result{}, ctx.Err()
			case <-timer.C:
				return orders.Compute(ctx, dataset)
			}
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err := worker.RunWithOptions(ctx, worker.Options{
		Once: *once, Lease: *lease, PollInterval: *pollInterval, MaxPollInterval: *maxPoll,
		ShutdownGrace: *shutdownGrace, TaskTimeout: *taskTimeout, HealthAddr: *healthAddr,
	}, compute)
	if err != nil && (*once || ctx.Err() == nil) {
		return err
	}
	return nil
}
