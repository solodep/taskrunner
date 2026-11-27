package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestProbeReady(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusFound, http.StatusServiceUnavailable} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/readyz" {
				t.Errorf("probe requested %s %s", r.Method, r.URL.Path)
			}
			if status == http.StatusFound {
				w.Header().Set("Location", "/healthz")
			}
			w.WriteHeader(status)
		}))
		err := probeReady(server.Listener.Addr().String())
		server.Close()
		if (err == nil) != (status == http.StatusOK) {
			t.Fatalf("HTTP %d: probe error %v", status, err)
		}
	}
}

func TestProbeHostPortAndNoProxy(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		ok       bool
	}{
		{":8080", "127.0.0.1:8080", true},
		{"0.0.0.0:8080", "127.0.0.1:8080", true},
		{"[::]:8080", "[::1]:8080", true},
		{"127.0.0.1:9090", "127.0.0.1:9090", true},
		{"::1:8080", "", false},
	} {
		got, err := probeHostPort(tc.in)
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("probeHostPort(%q) = (%q, %v), want (%q, ok=%v)", tc.in, got, err, tc.want, tc.ok)
		}
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("http_proxy", "http://127.0.0.1:1")
	if err := probeReady(server.Listener.Addr().String()); err != nil {
		t.Fatalf("probeReady failed with HTTP_PROXY set: %v", err)
	}
}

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
