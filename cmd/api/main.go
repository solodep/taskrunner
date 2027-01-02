package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/solodep/taskrunner/internal/httpapi"
	"github.com/solodep/taskrunner/internal/queue"
)

func main() {
	if err := run(); err != nil {
		slog.Error("api failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	maxPending := flag.Int("max-pending", 0, "queued and running task limit (0 = unlimited)")
	checkReady := flag.Bool("check-ready", false, "check /readyz and exit")
	flag.Parse()
	if flag.NArg() > 0 {
		return fmt.Errorf("unexpected args: %v", flag.Args())
	}
	if *checkReady {
		return probeReady(*addr)
	}
	if *maxPending < 0 {
		return errors.New("max-pending < 0")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("set DATABASE_URL")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := queue.OpenPool(ctx, dsn, 16)
	if err != nil {
		return err
	}
	defer db.Close()
	server := http.Server{
		Addr:         *addr,
		Handler:      httpapi.HandlerWithLimit(db, *maxPending),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  time.Minute,
	}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	slog.Info("listening", "addr", listener.Addr().String())
	return serve(ctx, &server, listener)
}

func probeReady(addr string) error {
	target, err := probeHostPort(addr)
	if err != nil {
		return err
	}
	client := http.Client{
		Timeout:       2 * time.Second,
		Transport:     &http.Transport{Proxy: nil},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Get("http://" + target + "/readyz")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("readyz returned %s", resp.Status)
	}
	return nil
}

func probeHostPort(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("bad addr %q: %w", addr, err)
	}
	switch host {
	case "", "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}
	return net.JoinHostPort(host, port), nil
}

func serve(ctx context.Context, server *http.Server, listener net.Listener) error {
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(listener) }()
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			server.Close()
			return err
		}
		if err := <-stopped; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
