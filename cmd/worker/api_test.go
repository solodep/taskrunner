package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"taskrunner/internal/httpapi"
	"taskrunner/internal/orders"
	"taskrunner/internal/queue"
	"taskrunner/internal/worker"
)

func TestRedeliveryWhileWorkerUpdatesTask(t *testing.T) {
	ctx, db, dsn := testDB(t)
	const id = "21f82b7e-975b-4c53-a378-51dd15cf350e"
	if _, created, err := queue.Submit(ctx, db, id, queue.DatasetID, queue.DatasetVersion); err != nil || !created {
		t.Fatalf("submit %v %v", created, err)
	}
	lock, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}

	defer lock.Rollback(ctx)
	// Незакоммиченный UPDATE воркера не должен блокировать чтение и повторный POST по уже существующему UUID.
	_, err = lock.Exec(ctx, `UPDATE tasks SET status='running',attempt=1,worker_id='worker',lease_until=clock_timestamp()+interval '1 minute' WHERE id=$1`, id)
	if err != nil {
		t.Fatal(err)
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["lock_timeout"] = "300ms"
	reader, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}

	defer reader.Close()
	api := httpapi.Handler(reader)
	body := fmt.Sprintf(`{"id":"%s","dataset_id":"orders-demo","dataset_version":"v1"}`, id)
	w := httptest.NewRecorder()
	api.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body)))
	var got queue.Snapshot
	if err = json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != http.StatusOK || got.Status != "queued" || got.Attempt != 0 || got.ID != id {
		t.Fatalf("redelivery HTTP %d: %s (%v)", w.Code, w.Body.String(), err)
	}
	var events int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM task_events WHERE task_id=$1", id).Scan(&events); err != nil || events != 1 {
		t.Fatalf("events=%d err=%v", events, err)
	}
}

func TestTaskAPI(t *testing.T) {
	ctx, db, dsn := testDB(t)
	t.Setenv("DATABASE_URL", dsn)
	api := httpapi.Handler(db)
	call := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRecorder()
		api.ServeHTTP(r, httptest.NewRequest(method, path, strings.NewReader(body)))
		return r
	}
	const id = "d1a5592c-37e3-40f1-9f91-d45c5b8080e0"
	const path = "/tasks/" + id
	const payload = `{"id":"` + id + `","dataset_id":"orders-demo","dataset_version":"v1"}`
	if got := call(http.MethodGet, path, ""); got.Code != http.StatusNotFound {
		t.Fatal(got)
	}

	for _, body := range []string{"{}", payload + "{}", strings.Replace(payload, id, "wrong", 1), strings.Replace(payload, "v1", "v2", 1)} {
		if got := call(http.MethodPost, "/tasks", body); got.Code != http.StatusBadRequest {
			t.Fatal(got)
		}
	}

	const clients = 8
	replies := make(chan *httptest.ResponseRecorder, clients)
	start := make(chan struct{})
	for i := 0; i < clients; i++ {
		go func() { <-start; replies <- call(http.MethodPost, "/tasks", payload) }()
	}
	close(start)
	created := 0
	for i := 0; i < clients; i++ {
		resp := <-replies
		switch resp.Code {
		case http.StatusCreated:
			created++
			if resp.Header().Get("Location") != path {
				t.Error("missing task location")
			}
		case http.StatusOK:
		default:
			t.Errorf("post: %d %s", resp.Code, resp.Body.String())
		}
	}

	if created != 1 {
		t.Fatalf("created %d tasks", created)
	}
	if got := call(http.MethodPost, "/tasks", strings.Replace(payload, "v1", "v2", 1)); got.Code != http.StatusConflict {
		t.Fatal(got)
	}

	if err := worker.Run(ctx, true, queue.DefaultLease, orders.Compute); err != nil {
		t.Fatal(err)
	}
	for _, resp := range []*httptest.ResponseRecorder{call(http.MethodGet, path, ""), call(http.MethodPost, "/tasks", payload)} {
		var s queue.Snapshot
		if err := json.Unmarshal(resp.Body.Bytes(), &s); err != nil {
			t.Fatal(err)
		}
		if resp.Code != http.StatusOK || s.Status != "completed" || s.Attempt != 1 || s.ID != id || s.Result == nil || s.Result.Count != 3 || s.Result.TotalKopecks != 12500 {
			t.Fatal(s)
		}
	}

	var n int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM task_events WHERE event_type = 'created' AND task_id = $1", id).Scan(&n); err != nil || n != 1 {
		t.Fatalf("events %d: %v", n, err)
	}

	const failedID = "d1a5592c-37e3-40f1-9f91-d45c5b8080e1"
	if got := call(http.MethodPost, "/tasks", strings.Replace(payload, id, failedID, 1)); got.Code != http.StatusCreated {
		t.Fatal(got)
	}
	task, err := queue.Claim(ctx, db, "failure-test", time.Minute)
	if err != nil || task == nil {
		t.Fatalf("claim %v: %v", task, err)
	}
	if err := queue.Finish(ctx, db, *task, orders.Result{}, errors.New("invalid input row")); err != nil {
		t.Fatal(err)
	}

	resp := call(http.MethodGet, fmt.Sprintf("/tasks/%s", failedID), "")
	var failed queue.Snapshot
	if err := json.Unmarshal(resp.Body.Bytes(), &failed); err != nil {
		t.Fatal(err)
	}
	if resp.Code != http.StatusOK || failed.Status != "failed" || failed.Failure == nil || *failed.Failure != "invalid input row" || failed.Result != nil {
		t.Fatal(failed)
	}
}
