package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"taskrunner/internal/orders"
	"taskrunner/internal/queue"
	"taskrunner/internal/worker"
)

func main() {
	once := flag.Bool("once", false, "poll once and exit")
	lease := flag.Duration("lease", queue.DefaultLease, "lease duration")
	pollInterval := flag.Duration("poll-interval", worker.DefaultPollInterval, "empty queue poll interval")
	delay := flag.Duration("demo-delay", 0, "delay before compute (for demo)")
	flag.Parse()

	if flag.NArg() > 0 {
		log.Fatalf("unexpected args: %v", flag.Args())
	}
	if *delay < 0 {
		log.Fatal("demo-delay < 0")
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

	if err := worker.RunWithPollInterval(ctx, *once, *lease, *pollInterval, compute); err != nil && (*once || ctx.Err() == nil) {
		log.Fatal(err)
	}
}
