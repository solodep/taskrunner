package httpapi

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDecodeSubmission(t *testing.T) {
	const id = "4d91a3c2-7f08-4e6b-b512-90c4e2d8a173"
	const good = `{"id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1"}`
	got, err := decodeSubmission([]byte(good))
	if err != nil || got["id"] != id || got["dataset_id"] != "orders-demo" || got["dataset_version"] != "v1" {
		t.Fatalf("valid payload: got=%v err=%v", got, err)
	}
	for _, tc := range []struct {
		name string
		body string
	}{
		{"invalid JSON escape", `{"id":"` + id + `","dataset_id":"\xff","dataset_version":"v1"}`},
		{"raw invalid UTF-8", "{\"id\":\"" + id + "\",\"dataset_id\":\"\xff\",\"dataset_version\":\"v1\"}"},
		{"duplicate key", `{"id":"` + id + `","id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1"}`},
		{"case alias duplicate", `{"ID":"` + id + `","id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1"}`},
		{"escaped duplicate", `{"\u0069d":"` + id + `","id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1"}`},
		{"nested object", `{"id":{},"dataset_id":"orders-demo","dataset_version":"v1"}`},
		{"blank string", `{"id":"` + id + `","dataset_id":"  ","dataset_version":"v1"}`},
		{"missing field", `{"id":"` + id + `","dataset_id":"orders-demo"}`},
		{"unknown field", `{"id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1","extra":"x"}`},
		{"trailing object", good + ` {}`},
		{"bad UUID", `{"id":"not-a-uuid","dataset_id":"orders-demo","dataset_version":"v1"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeSubmission([]byte(tc.body)); err == nil {
				t.Errorf("accepted invalid body: %q", tc.body)
			}
		})
	}
}

func TestHandlerErrorsAndContentTypeWithoutDB(t *testing.T) {
	h := Handler(nil)

	// дублирующийся Content-Type -> 415
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{}`))
	req.Header.Add("Content-Type", "application/json")
	req.Header.Add("Content-Type", "text/plain")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("duplicate Content-Type: got %d, want 415", w.Code)
	}

	// лишний параметр в Content-Type -> 415
	req = httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json; version=1")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("extra Content-Type param: got %d, want 415", w.Code)
	}

	// тело больше 8192 байт -> 413
	req = httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(strings.Repeat(" ", 8193)))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: got %d, want 413", w.Code)
	}

	// 404 и 405 от роутера должны отдаваться в JSON с заголовком Allow
	for _, tc := range []struct {
		method, path string
		wantStatus   int
		wantAllow    bool
	}{
		{http.MethodGet, "/unknown", http.StatusNotFound, false},
		{http.MethodPost, "/healthz", http.StatusMethodNotAllowed, true},
		{http.MethodDelete, "/tasks/4d91a3c2-7f08-4e6b-b512-90c4e2d8a173", http.StatusMethodNotAllowed, true},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.wantStatus {
			t.Errorf("%s %s: status=%d want=%d", tc.method, tc.path, w.Code, tc.wantStatus)
		}
		if ct := w.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("%s %s: Content-Type=%q want application/json", tc.method, tc.path, ct)
		}
		if tc.wantAllow && w.Header().Get("Allow") == "" {
			t.Errorf("%s %s: missing Allow header", tc.method, tc.path)
		}
		var payload map[string]string
		if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil || payload["error"] == "" {
			t.Errorf("%s %s: body=%q err=%v", tc.method, tc.path, w.Body.String(), err)
		}
	}
}

func TestHeadRequestsProduceNoErrorLogs(t *testing.T) {
	srv := httptest.NewServer(Handler(nil))
	defer srv.Close()

	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(prev)

	for _, tc := range []struct {
		path       string
		wantStatus int
	}{
		{"/healthz", http.StatusOK},
		{"/unknown", http.StatusNotFound},
	} {
		resp, err := srv.Client().Head(srv.URL + tc.path)
		if err != nil {
			t.Fatalf("HEAD %s: %v", tc.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.wantStatus {
			t.Fatalf("HEAD %s: status=%d want=%d", tc.path, resp.StatusCode, tc.wantStatus)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
			t.Fatalf("HEAD %s: Content-Type=%q want application/json", tc.path, ct)
		}
	}
	if buf.Len() > 0 {
		t.Fatalf("HEAD logged: %q", buf.String())
	}
}
