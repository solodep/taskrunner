package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/queue"
)

var uuid = regexp.MustCompile("(?i)^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$")

func Handler(db *pgxpool.Pool) http.Handler {
	return HandlerWithLimit(db, 0)
}

func HandlerWithLimit(db *pgxpool.Pool, maxPending int) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		ready, err := queue.SubmissionReady(ctx, db)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				slog.Warn("task API readiness: db error", "err", err)
			}
			fail(w, http.StatusServiceUnavailable, "db unavailable")
			return
		}
		if !ready {
			slog.Warn("task API readiness: not ready")
			fail(w, http.StatusServiceUnavailable, "db unavailable")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	// Готовность API читать и принимать задачи не зависит от числа обработчиков.
	mux.HandleFunc("GET /workersz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		activity, err := queue.ReadActivity(ctx, db)
		if err != nil {
			slog.Warn("worker activity unavailable", "err", err)
			fail(w, http.StatusServiceUnavailable, "worker activity unavailable")
			return
		}
		status := http.StatusOK
		if activity.ActiveWorkers == 0 {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, activity)
	})
	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
		if headers := r.Header.Values("Content-Type"); len(headers) > 0 {
			if len(headers) > 1 {
				fail(w, http.StatusUnsupportedMediaType, "need application/json utf-8")
				return
			}
			media, params, err := mime.ParseMediaType(headers[0])
			charset, specified := params["charset"]
			extraParams := len(params) > 1 || (len(params) == 1 && !specified)
			if err != nil || media != "application/json" || extraParams || (specified && !strings.EqualFold(charset, "utf-8")) {
				fail(w, http.StatusUnsupportedMediaType, "need application/json utf-8")
				return
			}
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			fail(w, http.StatusRequestEntityTooLarge, "body too large")
			return
		}
		if err != nil {
			fail(w, http.StatusBadRequest, "read body failed")
			return
		}
		input, err := decodeSubmission(body)
		if err != nil {
			fail(w, http.StatusBadRequest, err.Error())
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		task, created, err := queue.SubmitWithLimit(ctx, db, input["id"], input["dataset_id"], input["dataset_version"], maxPending)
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
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(&jsonFallbackWriter{ResponseWriter: w}, r)
	})
}

type jsonFallbackWriter struct {
	http.ResponseWriter
	replaced bool
}

func (w *jsonFallbackWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *jsonFallbackWriter) WriteHeader(status int) {
	if (status == http.StatusNotFound || status == http.StatusMethodNotAllowed) &&
		strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
		w.replaced = true
		fail(w.ResponseWriter, status, strings.ToLower(http.StatusText(status)))
		return
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *jsonFallbackWriter) Write(p []byte) (int, error) {
	if w.replaced {
		return len(p), nil
	}
	return w.ResponseWriter.Write(p)
}

// Разбираем ключи вручную через Token(), чтобы дубликат поля (в т.ч. в другом регистре) не перезаписал id.
func decodeSubmission(body []byte) (map[string]string, error) {
	if !utf8.Valid(body) {
		return nil, errors.New("bad utf-8")
	}
	d := json.NewDecoder(bytes.NewReader(body))
	open, err := d.Token()
	if err != nil || open != json.Delim('{') {
		return nil, errors.New("need json object")
	}
	fields := make(map[string]string, 3)
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok {
			return nil, errors.New("bad field name")
		}
		name = strings.ToLower(name)
		switch name {
		case "id", "dataset_id", "dataset_version":
		default:
			return nil, errors.New("unknown field")
		}
		if _, exists := fields[name]; exists {
			return nil, errors.New("duplicate field: " + name)
		}
		raw, err := d.Token()
		value, ok := raw.(string)
		if err != nil || !ok || strings.TrimSpace(value) == "" {
			return nil, errors.New("empty value for " + name)
		}
		fields[name] = value
	}
	closeToken, err := d.Token()
	if err != nil || closeToken != json.Delim('}') {
		return nil, errors.New("bad json object")
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, errors.New("extra json data")
	}
	if len(fields) != 3 || !uuid.MatchString(fields["id"]) {
		return nil, errors.New("need id, dataset_id, dataset_version")
	}
	return fields, nil
}

func handleError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		// Клиент сам отменил запрос, не логируем это как 500.
		fail(w, http.StatusRequestTimeout, "request canceled")
		return
	case errors.Is(err, queue.ErrInputConflict):
		fail(w, http.StatusConflict, err.Error())
	case errors.Is(err, queue.ErrQueueFull):
		w.Header().Set("Retry-After", "1")
		fail(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, queue.ErrUnknownDataset):
		fail(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, pgx.ErrNoRows):
		fail(w, http.StatusNotFound, "task not found")
	case queue.TemporaryDBError(err):
		slog.Warn("api db retry error", "err", err)
		fail(w, http.StatusServiceUnavailable, "db unavailable")
	default:
		slog.Error("api db error", "err", err)
		fail(w, http.StatusInternalServerError, "db error")
	}
}

func fail(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil && !errors.Is(err, http.ErrBodyNotAllowed) {
		slog.Warn("write resp failed", "err", err)
	}
}
