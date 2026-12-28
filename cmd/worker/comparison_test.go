package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

const comparisonBatch = 192
const observationWindow = 1500 * time.Millisecond
const recoveryLimit = 5 * time.Second

func recoveredWithin(elapsed, limit time.Duration) bool {
	return elapsed > 0 && elapsed <= limit
}

func TestRecoveryWindows(t *testing.T) {
	for _, tc := range []struct {
		elapsed                time.Duration
		comparison, acceptance bool
	}{
		{0, false, false},
		{1500 * time.Millisecond, true, true},
		{2 * time.Second, false, true},
		{5 * time.Second, false, true},
		{5*time.Second + time.Nanosecond, false, false},
	} {
		if recoveredWithin(tc.elapsed, observationWindow) != tc.comparison || recoveredWithin(tc.elapsed, recoveryLimit) != tc.acceptance {
			t.Errorf("incorrect recovery assessment for %s", tc.elapsed)
		}
	}
}

func (s *trial) seedComparison(n int) {
	s.exec(`INSERT INTO tasks(id) SELECT md5('bench-orders-' || i::text)::uuid FROM generate_series(1, $1::integer) i`, n)
}

func (s *trial) drain(mode string) {
	for _, reply := range broadcast(s.t, s.actors, mode+"-drain") {
		if reply != "ok" {
			s.t.Fatalf("drain: %s", reply)
		}
	}
}

type comparisonMetrics struct {
	tasks, completed, missing, stuck, duplicates, stale int
	elapsed, recovery                                   time.Duration
	p95                                                 float64
	remainingLeaseMS                                    float64
}

// Проверяем задачи и события завершения в изолированной схеме прогона.
func (s *trial) measure(mode, scenario string) comparisonMetrics {
	t := s.t
	m := comparisonMetrics{tasks: 1}
	basic := mode == "basic"
	acquire, finish := "claim", "finish"
	if basic {
		acquire, finish = "basic-claim", "basic-finish"
	}
	owner := s.actors[0]
	switch scenario {
	case "batch":
		s.seedComparison(12)
		s.drain(mode)
		s.exec("TRUNCATE task_events,results,tasks")
		m.tasks = comparisonBatch
		start := time.Now()
		s.seedComparison(m.tasks)
		s.drain(mode)
		m.elapsed = time.Since(start)
		err := s.db.QueryRow(s.ctx, `SELECT percentile_cont(0.95) WITHIN GROUP
            (ORDER BY extract(epoch FROM e.event_time-t.created_at)*1000)
            FROM task_events e JOIN tasks t ON t.id=e.task_id WHERE e.event_type='completed'`).Scan(&m.p95)
		if err != nil {
			t.Fatal(err)
		}
	case "kill":
		s.seedComparison(1)
		initial := "short"
		if basic {
			initial = acquire
		}
		owner.expect(t, initial, "claimed")
		owner.kill(t)
		start := time.Now()
		if !basic {
			err := s.db.QueryRow(s.ctx, "SELECT GREATEST(0, extract(epoch FROM lease_until-clock_timestamp())*1000) FROM tasks").Scan(&m.remainingLeaseMS)
			if err != nil {
				t.Fatal(err)
			}
		}

		// Для сравнения фиксируем исход в окне 1,5 с, а основную очередь
		// дополнительно наблюдаем до предела 5 с, даже если первое окно пропущено.
		limit := observationWindow
		if !basic {
			limit = recoveryLimit
		}
		for time.Since(start) < limit {
			var next *scenarioActor
			for i, r := range broadcast(t, s.actors[1:], acquire) {
				if r == "claimed" && next == nil {
					next = s.actors[i+1]
				} else if r != "idle" {
					t.Fatal(r)
				}
			}
			if next != nil {
				m.recovery = time.Since(start)
				next.expect(t, finish, "ok")
				break
			}
			time.Sleep(min(20*time.Millisecond, limit-time.Since(start)))
		}
		m.elapsed = time.Since(start)
		if !basic && !recoveredWithin(m.recovery, recoveryLimit) {
			t.Errorf("no confirmed recovery within %s (recovery=%s, elapsed=%s)", recoveryLimit, m.recovery, m.elapsed)
		}
	case "stale":
		s.seedComparison(1)
		owner.expect(t, acquire, "claimed")
		// Оба воркера считают одинаковую сумму, поэтому устаревшую запись видно по accepted_attempt.
		nextClaim := acquire
		if basic {
			nextClaim = "basic-reissue"
		} else {
			s.expire()
		}
		start := time.Now()
		next := s.actors[1]
		next.expect(t, nextClaim, "claimed")
		firstReply, secondReply := "rejected", "ok"
		if basic {
			firstReply, secondReply = "ok", "rejected"
		}
		owner.expect(t, finish, firstReply)
		next.expect(t, finish, secondReply)
		for _, a := range s.actors[2:] {
			a.expect(t, acquire, "idle")
		}
		m.elapsed = time.Since(start)
	}
	data, err := s.observe(s.ctx)
	if err != nil {
		t.Fatal(err)
	}

	err = s.db.QueryRow(s.ctx, `SELECT count(*) FROM generate_series(1, $1::integer) i
		WHERE NOT EXISTS (SELECT 1 FROM tasks WHERE id = md5('bench-orders-' || i::text)::uuid)`, m.tasks).Scan(&m.missing)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range data {
		switch x.status {
		case "running":
			m.stuck++
			if x.accepted != 0 || x.completions != 0 {
				t.Errorf("partial result %+v", x)
			}
		case "completed":
			m.completed++
			if x.count != 3 || x.total != 12500 || x.completions != 1 {
				t.Errorf("invalid completion %+v", x)
			}
			if x.accepted != x.attempt {
				m.stale++
			}
		default:
			t.Errorf("unexpected state %+v", x)
		}

		if x.completions > 1 {
			m.duplicates += x.completions - 1
		}
		// Правильный номер попытки известен из расписания теста заранее.
		wantAttempt := 1
		if scenario == "stale" || scenario == "kill" && !basic {
			wantAttempt = 2
		}
		if x.attempt != wantAttempt || x.claims != wantAttempt {
			t.Errorf("unexpected claim history %+v", x)
		}
	}
	wantStuck, wantStale := 0, 0
	if basic && scenario == "kill" {
		wantStuck = 1
	}

	if basic && scenario == "stale" {
		wantStale = 1
	}
	if len(data) != m.tasks || m.missing != 0 || m.completed != m.tasks-wantStuck || m.stuck != wantStuck || m.stale != wantStale || m.duplicates != 0 {
		t.Errorf("unexpected metrics: %+v", m)
	}
	return m
}

func TestQueueComparison(t *testing.T) {
	path := os.Getenv("COMPARISON_REPORT")
	if path == "" {
		t.Skip("set COMPARISON_REPORT to a new report path")
	}
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Fatal("set TEST_DATABASE_URL")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}

	defer f.Close()
	w := csv.NewWriter(f)
	write := func(t *testing.T, row []string) {
		t.Helper()
		if err := w.Write(row); err != nil {
			t.Fatal(err)
		}
		w.Flush()
		if err := w.Error(); err != nil {
			t.Fatal(err)
		}
	}
	header := []string{"scenario", "workers", "repeat", "mode", "tasks", "completed", "missing", "stuck", "duplicate_accepts", "stale_accepts", "elapsed_ms", "recovery_ms", "remaining_lease_ms", "tasks_per_sec", "batch_p95_ms", "check", "recovered_within_1500ms", "recovered_within_5s"}
	write(t, header)
	for _, scenario := range []string{"batch", "kill", "stale"} {
		for _, workers := range []int{2, 3} {
			for rep := 1; rep <= 6; rep++ {
				modes := []string{"basic", "protected"}
				if rep%2 == 0 {
					modes[0], modes[1] = modes[1], modes[0]
				}
				for _, mode := range modes {
					t.Run(fmt.Sprintf("%s/%dw/%d/%s", scenario, workers, rep, mode), func(t *testing.T) {
						row := make([]string, len(header))
						row[0], row[1], row[2], row[3] = scenario, strconv.Itoa(workers), strconv.Itoa(rep), mode
						t.Cleanup(func() {
							row[15] = "PASS"
							if t.Failed() {
								row[15] = "FAIL"
							}
							write(t, row)
						})
						ctx, db, dsn := testDB(t)
						s := trial{t: t, ctx: ctx, db: db}
						for i := 0; i < workers; i++ {
							s.actors = append(s.actors, startScenarioActor(t, ctx, dsn, fmt.Sprintf("w%d", i+1)))
						}
						m := s.measure(mode, scenario)
						rate, p95, recovery := "", "", ""
						if scenario == "batch" {
							rate = fmt.Sprintf("%.3f", float64(m.completed)/m.elapsed.Seconds())
							p95 = fmt.Sprintf("%.3f", m.p95)
						}
						if m.recovery > 0 {
							recovery = fmt.Sprintf("%.3f", float64(m.recovery)/float64(time.Millisecond))
						}
						remaining := ""
						if scenario == "kill" {
							row[16] = strconv.FormatBool(recoveredWithin(m.recovery, observationWindow))
						}
						if scenario == "kill" && mode == "protected" {
							remaining = fmt.Sprintf("%.3f", m.remainingLeaseMS)
							row[17] = strconv.FormatBool(recoveredWithin(m.recovery, recoveryLimit))
						}
						copy(row[4:], []string{strconv.Itoa(m.tasks), strconv.Itoa(m.completed), strconv.Itoa(m.missing), strconv.Itoa(m.stuck), strconv.Itoa(m.duplicates), strconv.Itoa(m.stale), fmt.Sprintf("%.3f", float64(m.elapsed)/float64(time.Millisecond)), recovery, remaining, rate, p95})
					})
				}
			}
		}
	}
}
