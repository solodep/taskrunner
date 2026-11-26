package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"taskrunner/internal/queue"
)

var uuid = regexp.MustCompile("(?i)^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$")

func Handler(db *pgxpool.Pool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		ready, err := queue.SubmissionReady(ctx, db)
		if err != nil {
			log.Printf("task API readiness: %v", err)
			fail(w, http.StatusServiceUnavailable, "db unavailable")
			return
		}
		if !ready {
			fail(w, http.StatusServiceUnavailable, "db unavailable")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
		if ct := r.Header.Get("Content-Type"); ct != "" {
			media, _, err := mime.ParseMediaType(ct)
			if err != nil || media != "application/json" {
				fail(w, http.StatusUnsupportedMediaType, "need application/json")
				return
			}
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 8192))
		if err != nil {
			fail(w, http.StatusBadRequest, "read body failed")
			return
		}
		req, err := decodeSubmit(body)
		if err != nil {
			fail(w, http.StatusBadRequest, err.Error())
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		task, created, err := queue.Submit(ctx, db, req.ID, req.DatasetID, req.DatasetVersion)
		if err != nil {
			handleError(w, err)
			return
		}
		status := http.StatusOK
		if created {
			status = http.StatusCreated
			w.Header().Set("Location", "/tasks/"+task.ID)
		}
		writeJSON(w, status, task)
	})
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !uuid.MatchString(id) {
			fail(w, http.StatusBadRequest, "bad task id")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		task, err := queue.Lookup(ctx, db, id)
		if err != nil {
			handleError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, task)
	})
	return mux
}

func handleError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, queue.ErrInputConflict):
		fail(w, http.StatusConflict, err.Error())
	case errors.Is(err, queue.ErrUnknownDataset):
		fail(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, pgx.ErrNoRows):
		fail(w, http.StatusNotFound, "task not found")
	case queue.TemporaryDBError(err):
		log.Printf("api db retry error: %v", err)
		fail(w, http.StatusServiceUnavailable, "db unavailable")
	default:
		log.Printf("api db error: %v", err)
		fail(w, http.StatusInternalServerError, "db error")
	}
}

func fail(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("write resp failed: %v", err)
	}
}
