package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const scenarioSubmissionID = "8290f85a-094c-4fcf-9879-41dfbf6b8124"

type scenario struct {
	name     string
	expected string
	race     bool
}

var matrix = []scenario{
	{"control", "24 tasks completed on first attempt", false},
	{"claim_race", "one winner; first attempt accepted", true},
	{"batch", "all workers get distinct tasks; all completed", false},
	{"redelivery", "one creation; identical retries succeed; changed input rejected", true},
	{"kill_after_claim", "dead owner replaced; second attempt accepted", false},
	{"renew_long", "original lease deadline passed; renewed owner completes", false},
	{"renew_vs_claim", "renewal or takeover; exactly one current owner", true},
	{"stale_before_finish", "stale owner rejected before replacement writes", false},
	{"stale_after_finish", "stale owner rejected after replacement writes", false},
	{"expired_before_reissue", "expired owner rejected before reissue", false},
	{"kill_before_commit", "pending completion rolled back; second attempt accepted", false},
	{"lost_commit_reply", "successful retry; one completion event", false},
	{"exhausted", "final dead owner times out; failed with no result", false},
	{"kill_after_commit", "committed result survives process death; no reissue", false},
}

type observedTask struct {
	id, status                                                                 string
	attempt, accepted, count, total, claims, completions, rejections, failures int
}
type trial struct {
	t             *testing.T
	ctx           context.Context
	db            *pgxpool.Pool
	actors        []*scenarioActor
	ids           []string
	winnerAttempt int
	rejections    int
	failed        bool
	recovery      time.Duration
}

func (s *trial) exec(sql string, args ...any) {
	s.t.Helper()
	if _, err := s.db.Exec(s.ctx, sql, args...); err != nil {
		s.t.Fatal(err)
	}
}

func (s *trial) add(n, limit int) {
	s.t.Helper()
	for i := 0; i < n; i++ {
		var id string
		if err := s.db.QueryRow(s.ctx, "INSERT INTO tasks(max_attempts) VALUES($1) RETURNING id::text", limit).Scan(&id); err != nil {
			s.t.Fatal(err)
		}
		s.ids = append(s.ids, id)
	}
}

// Отправляем команды всем акторам разом до чтения ответов.
func broadcast(t *testing.T, actors []*scenarioActor, command string) []string {
	t.Helper()
	for _, a := range actors {
		a.send(t, command)
	}
	replies := make([]string, len(actors))
	for i, a := range actors {
		replies[i] = a.read(t)
	}
	return replies
}

func (s *trial) winner(actors []*scenarioActor) *scenarioActor {
	s.t.Helper()
	var winner *scenarioActor
	for i, r := range broadcast(s.t, actors, "claim") {
		if r == "claimed" && winner == nil {
			winner = actors[i]
			continue
		}
		if r != "idle" {
			s.t.Fatalf("bad actor reply: %s", r)
		}
	}

	if winner == nil {
		s.t.Fatal("no winner")
	}
	return winner
}

func (s *trial) observe(ctx context.Context) ([]observedTask, error) {
	rows, err := s.db.Query(ctx, `SELECT t.id::text,t.status,t.attempt,COALESCE(r.accepted_attempt,0),
        COALESCE(r.order_count,0),COALESCE(r.total_kopecks,0),
        count(*) FILTER(WHERE e.event_type='claimed'),count(*) FILTER(WHERE e.event_type='completed'),
        count(*) FILTER(WHERE e.event_type='finish_rejected'),count(*) FILTER(WHERE e.event_type='failed')
        FROM tasks t LEFT JOIN results r ON r.task_id=t.id LEFT JOIN task_events e ON e.task_id=t.id
        GROUP BY t.id,r.task_id ORDER BY t.id`)
	if err != nil {
		return nil, err
	}

	defer rows.Close()
	var data []observedTask
	for rows.Next() {
		var x observedTask
		if err := rows.Scan(&x.id, &x.status, &x.attempt, &x.accepted, &x.count, &x.total, &x.claims, &x.completions, &x.rejections, &x.failures); err != nil {
			return nil, err
		}
		data = append(data, x)
	}
	return data, rows.Err()
}

func (s *trial) verify(data []observedTask) error {
	expected := map[string]bool{}
	for _, id := range s.ids {
		expected[id] = true
	}
	if len(data) != len(expected) {
		return fmt.Errorf("expected %d tasks, got %d", len(expected), len(data))
	}
	for _, x := range data {
		if !expected[x.id] || x.claims != s.winnerAttempt || x.attempt != s.winnerAttempt || x.rejections != s.rejections {
			return fmt.Errorf("unexpected history %+v", x)
		}

		if s.failed {
			if x.status != "failed" || x.failures != 1 || x.accepted != 0 || x.completions != 0 {
				return fmt.Errorf("wrong exhaustion %+v", x)
			}
		} else if x.status != "completed" || x.accepted != s.winnerAttempt || x.count != 3 || x.total != 12500 || x.completions != 1 || x.failures != 0 {
			return fmt.Errorf("wrong result %+v", x)
		}
	}
	return nil
}

func (s *trial) expire() {
	s.exec("UPDATE tasks SET lease_until=clock_timestamp() WHERE status='running'")
}

func (s *trial) run(name string, rep int) {
	t := s.t
	a := s.actors[0]
	peers := s.actors[1:]
	if name == "control" || name == "batch" {
		n := len(s.actors)
		if name == "control" {
			n = 24
		}
		s.add(n, 3)
		for i := 0; i < n; i += len(s.actors) {
			for _, cmd := range []string{"claim", "finish"} {
				want := "ok"
				if cmd == "claim" {
					want = "claimed"
				}
				for _, r := range broadcast(t, s.actors, cmd) {
					if r != want {
						t.Fatalf("%s: %s", cmd, r)
					}
				}
			}
		}
		return
	}

	if name == "redelivery" {
		s.ids = []string{scenarioSubmissionID}
		created := 0
		for _, r := range broadcast(t, s.actors, "submit") {
			switch r {
			case "created":
				created++
			case "ok":
			default:
				t.Fatal(r)
			}
		}

		if created != 1 {
			t.Fatalf("created=%d", created)
		}
		a.expect(t, "conflict", "conflict")
		s.winner(s.actors).expect(t, "finish", "ok")
		a.expect(t, "submit", "ok")
		return
	}
	limit := 3
	if name == "exhausted" {
		limit = 1
	}
	s.add(1, limit)
	if name == "claim_race" {
		s.winner(s.actors).expect(t, "finish", "ok")
		return
	}
	claim := "claim"
	if name == "renew_long" || name == "kill_after_claim" {
		claim = "short"
	}
	a.expect(t, claim, "claimed")
	switch name {
	case "renew_long":
		var firstDeadline time.Time
		if err := s.db.QueryRow(s.ctx, "SELECT lease_until FROM tasks").Scan(&firstDeadline); err != nil {
			t.Fatal(err)
		}
		a.expect(t, "renew", "ok")
		// Ждем по часам PostgreSQL, а не локальной машины.
		s.exec("SELECT pg_sleep(GREATEST(0,EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()))::double precision)", firstDeadline)
		for _, r := range broadcast(t, peers, "claim") {
			if r != "idle" {
				t.Fatal(r)
			}
		}
		a.expect(t, "finish", "ok")
	case "lost_commit_reply":
		a.expect(t, "lost-reply", "ok")
	case "kill_after_commit":
		a.expect(t, "after-commit", "after-commit")
		a.kill(t)
		for _, r := range broadcast(t, peers, "claim") {
			if r != "idle" {
				t.Fatal(r)
			}
		}
	case "renew_vs_claim":
		// Прогоняем валидный, истекший и пограничный лиз.
		switch rep % 3 {
		case 0:
			s.expire()
		case 2:
			s.exec("UPDATE tasks SET lease_until=clock_timestamp()+interval '1 millisecond'")
		}
		a.send(t, "renew")
		replies := broadcast(t, peers, "claim")
		renewed := a.read(t)
		winner := a
		for i, r := range replies {
			if r == "claimed" && winner == a {
				winner = peers[i]
				continue
			}
			if r != "idle" {
				t.Fatal("unexpected claim", r)
			}
		}

		// SKIP LOCKED может пропустить просроченную строку, пока проигравшее продление держит блокировку.
		if winner == a && renewed == "rejected" {
			winner = s.winner(peers)
		}
		if winner == a && renewed != "ok" || winner != a && renewed != "rejected" {
			t.Fatal("inconsistent renewal", renewed, replies)
		}
		if winner != a {
			s.winnerAttempt = 2
		}
		winner.expect(t, "finish", "ok")
	case "exhausted":
		a.kill(t)
		s.expire()
		for _, r := range broadcast(t, peers, "claim") {
			if r != "idle" {
				t.Fatal(r)
			}
		}
		s.failed = true
	default:
		s.winnerAttempt = 2
		if name == "kill_after_claim" {
			a.kill(t)
			start := time.Now()
			// Опрашиваем живыми процессами до реального истечения срока.
			for time.Since(start) < recoveryLimit {
				replies := broadcast(t, peers, "claim")
				var owner *scenarioActor
				for i, r := range replies {
					if r == "claimed" && owner == nil {
						owner = peers[i]
					} else if r != "idle" {
						t.Fatal(r)
					}
				}
				if owner != nil {
					s.recovery = time.Since(start)
					if !recoveredWithin(s.recovery, recoveryLimit) {
						t.Errorf("recovery %s exceeds %s", s.recovery, recoveryLimit)
					}
					owner.expect(t, "finish", "ok")
					return
				}
				time.Sleep(min(20*time.Millisecond, recoveryLimit-time.Since(start)))
			}
			t.Fatalf("no recovery within %s", recoveryLimit)
		}

		if name == "kill_before_commit" {
			a.expect(t, "before-commit", "before-commit")
			a.kill(t)
			var clean bool
			if err := s.db.QueryRow(s.ctx, "SELECT status='running' AND NOT EXISTS(SELECT 1 FROM results) FROM tasks").Scan(&clean); err != nil || !clean {
				t.Fatalf("partial completion: %v %v", clean, err)
			}
		}
		s.expire()
		if name == "expired_before_reissue" {
			a.expect(t, "finish", "rejected")
			s.rejections++
		}
		b := s.winner(peers)
		if name == "stale_before_finish" {
			a.expect(t, "finish", "rejected")
			s.rejections++
		}
		b.expect(t, "finish", "ok")
		if name == "stale_after_finish" {
			a.expect(t, "finish", "rejected")
			s.rejections++
		}
	}
}

func TestScenarioMatrix(t *testing.T) {
	path := os.Getenv("SCENARIO_REPORT")
	if path == "" {
		t.Skip("set SCENARIO_REPORT to a new CSV path")
	}
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Fatal("set TEST_DATABASE_URL")
	}
	repeats := 10
	if v := os.Getenv("SCENARIO_RACE_REPEATS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			t.Fatal("invalid SCENARIO_RACE_REPEATS")
		}
		repeats = n
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		t.Fatal(err)
	}

	defer f.Close()
	w := csv.NewWriter(f)
	save := func(t *testing.T, row []string) {
		t.Helper()
		if err := w.Write(row); err != nil {
			t.Fatal(err)
		}
		w.Flush()
		if err := w.Error(); err != nil {
			t.Fatal(err)
		}
	}
	save(t, []string{"scenario", "workers", "repeat", "expected", "outcome", "duration_ms", "recovery_ms", "observed_tasks", "diagnostics"})
	for _, c := range matrix {
		for _, n := range []int{2, 3} {
			runs := 1
			if c.race {
				runs = repeats
			}
			for rep := 1; rep <= runs; rep++ {
				t.Run(fmt.Sprintf("%s/%dw/%d", c.name, n, rep), func(t *testing.T) {
					start := time.Now()
					var duration, recovery, observed string
					diag := "setup incomplete; see go test output"
					t.Cleanup(func() {
						outcome := "PASS"
						if t.Failed() {
							outcome = "FAIL"
							if diag == "" {
								diag = "see go test output"
							}
						}
						if duration == "" {
							duration = strconv.FormatInt(time.Since(start).Milliseconds(), 10)
						}
						save(t, []string{c.name, strconv.Itoa(n), strconv.Itoa(rep), c.expected, outcome, duration, recovery, observed, diag})
					})
					ctx, db, dsn := testDB(t)
					start = time.Now()
					s := trial{t: t, ctx: ctx, db: db, winnerAttempt: 1}
					// Регистрируем cleanup после удаления схемы, чтобы аудит выполнился до DROP SCHEMA.
					t.Cleanup(func() {
						auditCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						data, err := s.observe(auditCtx)
						if err == nil {
							err = s.verify(data)
						}
						if err != nil {
							t.Error(err)
						}
						diag = ""
						if t.Failed() {
							var events string
							logErr := db.QueryRow(auditCtx, "SELECT COALESCE(json_agg(e ORDER BY event_id)::text,'[]') FROM task_events e").Scan(&events)
							diag = fmt.Sprintf("audit=%v; events=%s; read_error=%v; see go test output", err, events, logErr)
						}
						details := make([]string, 0, len(data))
						for _, x := range data {
							details = append(details, fmt.Sprintf("%s %s attempt=%d accepted=%d claims=%d completions=%d rejected=%d count=%d sum=%d", x.id, x.status, x.attempt, x.accepted, x.claims, x.completions, x.rejections, x.count, x.total))
						}
						if s.recovery > 0 {
							recovery = strconv.FormatInt(s.recovery.Milliseconds(), 10)
						}
						duration = strconv.FormatInt(time.Since(start).Milliseconds(), 10)
						observed = strings.Join(details, " | ")
					})
					for i := 0; i < n; i++ {
						s.actors = append(s.actors, startScenarioActor(t, ctx, dsn, fmt.Sprintf("w%d", i+1)))
					}
					s.run(c.name, rep)
				})
			}
		}
	}
}
