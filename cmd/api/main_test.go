package main

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestShutdownDrainsRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	draining := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusCreated)
	})}
	server.RegisterOnShutdown(func() { close(draining) })
	done := make(chan error, 1)
	go func() { done <- serve(ctx, server, listener) }()
	client := http.Client{Timeout: 5 * time.Second}
	response := make(chan int, 1)
	go func() {
		resp, err := client.Get("http://" + listener.Addr().String())
		if err != nil {
			response <- 0
			return
		}

		defer resp.Body.Close()
		response <- resp.StatusCode
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("request did not reach server")
	}

	cancel()
	select {
	case <-draining:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("server did not start shutting down")
	}

	close(release)
	if code := <-response; code != http.StatusCreated {
		t.Errorf("in-flight response = %d", code)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
