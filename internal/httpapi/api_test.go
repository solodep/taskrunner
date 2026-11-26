package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDecodeSubmit(t *testing.T) {
	const id = "4d91a3c2-7f08-4e6b-b512-90c4e2d8a173"
	good := `{"id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1"}`
	got, err := decodeSubmit([]byte(good))
	if err != nil || got.ID != id || got.DatasetID != "orders-demo" || got.DatasetVersion != "v1" {
		t.Fatalf("valid payload: got=%+v err=%v", got, err)
	}
	for _, body := range []string{
		`{}`,
		`{"id":"not-a-uuid","dataset_id":"orders-demo","dataset_version":"v1"}`,
		`{"id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1","extra":"x"}`,
		good + ` {}`,
	} {
		if _, err := decodeSubmit([]byte(body)); err == nil {
			t.Errorf("accepted invalid body: %q", body)
		}
	}
}

func TestHealthzAndContentType(t *testing.T) {
	h := Handler(nil)

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("healthz: got %d, want 200", w.Code)
	}

	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "text/plain")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("wrong Content-Type: got %d, want 415", w.Code)
	}
}
