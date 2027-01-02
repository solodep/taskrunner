package main

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solodep/taskrunner/internal/orders"
	"github.com/solodep/taskrunner/internal/queue"
	"github.com/solodep/taskrunner/internal/worker"
)

func insertTestTask(t *testing.T, ctx context.Context, db *pgxpool.Pool, attempts int) string {
	t.Helper()
	var id string
	if err := db.QueryRow(ctx, "INSERT INTO tasks(max_attempts) VALUES($1) RETURNING id::text", attempts).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestClaimAndFinishRetryLimit(t *testing.T) {
	ctx, db, _ := testDB(t)
	id := insertTestTask(t, ctx, db, 1)
	fault := &lostReplyDB{Pool: db, loseSecondReply: true}
	task, err := queue.Claim(ctx, fault, "first", time.Minute)
	if task != nil || !errors.Is(err, io.ErrUnexpectedEOF) || fault.begins != 2 {
		t.Fatalf("claim %v err=%v begins=%d", task, err, fault.begins)
	}
	task, err = queue.Claim(ctx, db, "next", time.Minute)
	if err != nil || task == nil || task.ID != id || task.Attempt != 1 {
		t.Fatalf("next claim %v err=%v", task, err)
	}
	fault = &lostReplyDB{Pool: db, loseSecondReply: true, replyErr: &pgconn.PgError{Code: "40001"}}
	err = queue.Finish(ctx, fault, *task, orders.Result{Count: 3, TotalKopecks: 12500}, nil)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "40001" || fault.begins != 2 {
		t.Fatalf("finish err=%v begins=%d", err, fault.begins)
	}

	var intact bool
	err = db.QueryRow(ctx, `SELECT status='running' AND attempt=1 AND NOT EXISTS(SELECT FROM results)
		AND (SELECT count(*) FROM task_events)=1 FROM tasks`).Scan(&intact)
	if err != nil || !intact {
		t.Fatalf("partial transaction: %v %v", intact, err)
	}
	if err := worker.Process(ctx, db, *task, time.Minute, orders.Compute); err != nil {
		t.Fatal(err)
	}
}

func TestClaimLostReply(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
		replyErr  error
	}{
		{"committed", true, nil}, {"rolled_back", false, nil},
		{"connection_failure_after_commit", true, &pgconn.PgError{Code: "08006"}},
		{"serialization_abort", false, &pgconn.PgError{Code: "40001"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, db, _ := testDB(t)
			id := insertTestTask(t, ctx, db, 1)
			fault := &lostReplyDB{Pool: db, committed: tc.committed, replyErr: tc.replyErr}
			if tc.committed {
				fault.beforeReplay = func() { insertTestTask(t, ctx, db, 1) }
			}
			task, err := queue.Claim(ctx, fault, "A", time.Minute)
			if err != nil || task == nil || task.ID != id || task.Attempt != 1 || fault.begins != 2 {
				t.Fatalf("claim after lost reply: %+v, err=%v, transactions=%d", task, err, fault.begins)
			}
			if err := worker.Process(ctx, db, *task, time.Minute, orders.Compute); err != nil {
				t.Fatal(err)
			}
			var ok bool
			err = db.QueryRow(ctx, `SELECT t.status='completed' AND t.attempt=1 AND r.accepted_attempt=1 AND r.total_kopecks=12500
				AND (SELECT count(*) FROM task_events WHERE event_type='claimed')=1
				AND (SELECT count(*) FROM task_events WHERE event_type='completed')=1
				FROM tasks t JOIN results r ON r.task_id=t.id`).Scan(&ok)
			if err != nil || !ok {
				t.Fatalf("single attempt completed=%v err=%v", ok, err)
			}
		})
	}
}

func TestWorkerRecoversClaimAfterCommitTimeout(t *testing.T) {
	ctx, db, dsn := testDB(t)
	t.Setenv("DATABASE_URL", dsn)
	id := insertTestTask(t, ctx, db, 1)
	// Отложенный триггер задерживает первый COMMIT дольше 5с таймаута воркера,
	// но транзакция все равно может успеть закоммититься на сервере.
	_, err := db.Exec(ctx, `CREATE SEQUENCE claim_commits;
		CREATE FUNCTION slow_first_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('claim_commits')=1 THEN PERFORM pg_sleep(6); END IF;
			RETURN NULL;
		END $$;
		CREATE CONSTRAINT TRIGGER delay_grant AFTER INSERT ON task_events
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.event_type='claimed')
		EXECUTE FUNCTION slow_first_commit()`)
	if err != nil {
		t.Fatal(err)
	}
	runErr := worker.Run(ctx, true, time.Minute, orders.Compute)
	// Ждем завершения первой транзакции на сервере перед чтением журнала.
	var status string
	var attempt int
	err = db.QueryRow(ctx, "SELECT status,attempt FROM tasks WHERE id=$1 FOR UPDATE", id).Scan(&status, &attempt)
	if err != nil {
		t.Fatal(err)
	}

	var claims, completions, results int
	err = db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE event_type='claimed'),
		count(*) FILTER (WHERE event_type='completed'),
		(SELECT count(*) FROM results WHERE task_id=$1 AND accepted_attempt=1 AND order_count=3 AND total_kopecks=12500)
		FROM task_events WHERE task_id=$1`, id).Scan(&claims, &completions, &results)
	if err != nil || runErr != nil || status != "completed" || attempt != 1 || claims != 1 || completions != 1 || results != 1 {
		t.Fatalf("worker=%v status=%s attempt=%d claims=%d completions=%d results=%d err=%v",
			runErr, status, attempt, claims, completions, results, err)
	}
}

func TestClaimTimeoutAfterDurableGrant(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		ctx, db, _ := testDB(t)
		id := insertTestTask(t, ctx, db, 1)
		parent, stop := context.WithTimeout(ctx, 10*time.Second)
		fault := &lostReplyDB{Pool: db, committed: true, replyErr: context.DeadlineExceeded,
			afterCommit: func(txCtx context.Context) {
				if shutdown {
					stop()
				}
				<-txCtx.Done()
			}}
		task, err := queue.Claim(parent, fault, "owner", time.Minute)
		stop()
		if shutdown {
			if err == nil || task != nil || fault.begins != 1 {
				t.Fatalf("shutdown: task=%v err=%v transactions=%d", task, err, fault.begins)
			}
		} else if err != nil || task == nil || task.ID != id || task.Attempt != 1 || fault.begins != 2 {
			t.Fatalf("lost reply: task=%v err=%v transactions=%d", task, err, fault.begins)
		}

		var grants int
		if err := db.QueryRow(ctx, "SELECT count(*) FROM task_events WHERE task_id=$1 AND event_type='claimed'", id).Scan(&grants); err != nil || grants != 1 {
			t.Fatalf("shutdown=%v grants=%d err=%v", shutdown, grants, err)
		}
	}
}

func TestClaimReplayAfterTakeover(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
		accepted  int
	}{{"committed_then_expired", true, 2}, {"rolled_back_then_same_worker_id", false, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, db, _ := testDB(t)
			id := insertTestTask(t, ctx, db, 2)
			var competing *queue.Task
			fault := &lostReplyDB{Pool: db, committed: tc.committed, beforeReplay: func() {
				if tc.committed {
					if _, err := db.Exec(ctx, "UPDATE tasks SET lease_until=clock_timestamp() WHERE id=$1", id); err != nil {
						t.Fatal(err)
					}
				}
				var err error
				// После отката другой вызов с тем же именем воркера и тем же attempt - это уже новая выдача.
				competing, err = queue.Claim(ctx, db, "shared", time.Minute)
				if err != nil || competing == nil || competing.ID != id {
					t.Fatalf("takeover: %v %v", competing, err)
				}
			}}
			got, err := queue.Claim(ctx, fault, "shared", time.Minute)
			if err != nil || got != nil || competing == nil {
				t.Fatalf("replayed=%+v competitor=%+v err=%v", got, competing, err)
			}
			if competing.Attempt != tc.accepted {
				t.Fatalf("issued attempt %d", competing.Attempt)
			}
			if err := worker.Process(ctx, db, *competing, time.Minute, orders.Compute); err != nil {
				t.Fatal(err)
			}
			var ok bool
			err = db.QueryRow(ctx, `SELECT t.status='completed' AND r.accepted_attempt=$1 AND r.total_kopecks=12500
				AND (SELECT count(*) FROM task_events WHERE event_type='claimed')=$1
				AND (SELECT count(*) FROM task_events WHERE event_type='completed')=1
				FROM tasks t JOIN results r ON r.task_id=t.id`, tc.accepted).Scan(&ok)
			if err != nil || !ok {
				t.Fatalf("accepted takeover=%v err=%v", ok, err)
			}
		})
	}
}

func TestFinishAfterTransientWriteError(t *testing.T) {
	ctx, db, _ := testDB(t)
	id := insertTestTask(t, ctx, db, 1)
	task, err := queue.Claim(ctx, db, "A", time.Minute)
	if err != nil || task == nil {
		t.Fatalf("claim %v %v", task, err)
	}
	// Первый INSERT откатывается, а sequence переживает откат и считает число попыток.
	_, err = db.Exec(ctx, `CREATE SEQUENCE result_writes;
		CREATE FUNCTION interrupt_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('result_writes')=1 THEN RAISE EXCEPTION 'temporary lock timeout' USING ERRCODE='55P03'; END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER interrupt_write BEFORE INSERT ON results FOR EACH ROW EXECUTE FUNCTION interrupt_write()`)
	if err != nil {
		t.Fatal(err)
	}

	if err := worker.Process(ctx, db, *task, time.Minute, orders.Compute); err != nil {
		t.Fatal(err)
	}
	s, err := queue.Lookup(ctx, db, id)
	if err != nil || s.Status != "completed" || s.Attempt != 1 || s.Result == nil || s.Result.TotalKopecks != 12500 {
		t.Fatalf("after retry: %+v err=%v", s, err)
	}
}

func TestFinishAfterDisconnectAndTakeover(t *testing.T) {
	ctx, db, _ := testDB(t)
	id := insertTestTask(t, ctx, db, 2)
	a, err := queue.Claim(ctx, db, "A", time.Minute)
	if err != nil || a == nil {
		t.Fatalf("claim A: %v %v", a, err)
	}
	fault := &lostReplyDB{Pool: db, committed: true, beforeCommit: func(tx pgx.Tx) {
		// Обрываем только текущее соединение после записи результата, но до COMMIT.
		var stopped bool
		err := db.QueryRow(ctx, "SELECT pg_terminate_backend($1, 5000)", int32(tx.Conn().PgConn().PID())).Scan(&stopped)
		if err != nil || !stopped {
			t.Fatalf("terminate test connection: %v %v", stopped, err)
		}
	}, beforeReplay: func() {
		if _, err := db.Exec(ctx, "UPDATE tasks SET lease_until=clock_timestamp() WHERE id=$1", id); err != nil {
			t.Fatal(err)
		}
		b, err := queue.Claim(ctx, db, "B", time.Minute)
		if err != nil || b == nil || b.Attempt != 2 {
			t.Fatalf("claim B: %v %v", b, err)
		}

		if err := worker.Process(ctx, db, *b, time.Minute, orders.Compute); err != nil {
			t.Fatal(err)
		}
	}}
	err = queue.Finish(ctx, fault, *a, orders.Result{Count: 1, TotalKopecks: 17}, nil)
	if !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("stale replay: %v", err)
	}
	var ok bool
	err = db.QueryRow(ctx, `SELECT accepted_attempt=2 AND order_count=3 AND total_kopecks=12500
		AND (SELECT count(*) FROM task_events WHERE event_type='completed')=1
		AND (SELECT count(*) FROM task_events WHERE event_type='finish_rejected' AND attempt=1 AND detail='stale attempt')=1 FROM results`).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("accepted attempt and rejection: %v %v", ok, err)
	}
}

func TestTemporaryErrorWritingRejection(t *testing.T) {
	ctx, db, _ := testDB(t)
	id := insertTestTask(t, ctx, db, 2)
	a, err := queue.Claim(ctx, db, "A", time.Minute)
	if err != nil || a == nil {
		t.Fatalf("claim: %v %v", a, err)
	}
	_, err = db.Exec(ctx, `CREATE SEQUENCE rejection_writes;
		CREATE FUNCTION interrupt_rejection() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('rejection_writes')=1 THEN RAISE EXCEPTION 'lock timeout' USING ERRCODE='55P03'; END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER interrupt_rejection BEFORE INSERT ON task_events FOR EACH ROW
			WHEN (NEW.event_type='finish_rejected') EXECUTE FUNCTION interrupt_rejection();
		UPDATE tasks SET lease_until=clock_timestamp()`)
	if err != nil {
		t.Fatal(err)
	}
	fault := &lostReplyDB{Pool: db, beforeReplay: func() {
		b, err := queue.Claim(ctx, db, "B", time.Minute)
		if err != nil || b == nil || b.ID != id || b.Attempt != 2 {
			t.Fatalf("claim: %v %v", b, err)
		}

		if err := worker.Process(ctx, db, *b, time.Minute, orders.Compute); err != nil {
			t.Fatal(err)
		}
	}}
	err = queue.Finish(ctx, fault, *a, orders.Result{}, nil)
	if !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("rejection: %v", err)
	}
	var reason string
	err = db.QueryRow(ctx, `SELECT detail FROM task_events WHERE event_type='finish_rejected' AND worker_id='A'`).Scan(&reason)
	if err != nil || reason != "lease expired" {
		t.Fatalf("original rejection reason=%q err=%v", reason, err)
	}
}

func TestFIFOAmongEligibleTasks(t *testing.T) {
	ctx, db, _ := testDB(t)
	_, err := db.Exec(ctx, `INSERT INTO tasks(id,status,attempt,worker_id,lease_until,created_at) VALUES
	('00000000-0000-0000-0000-000000000001','running',1,'live',clock_timestamp()+interval '1 hour','2000-01-01'),
	('00000000-0000-0000-0000-000000000002','running',1,'old','-infinity','2000-01-02'),
	('00000000-0000-0000-0000-000000000004','queued',0,NULL,NULL,'2000-01-03'),
	('00000000-0000-0000-0000-000000000003','queued',0,NULL,NULL,'2000-01-03')`)
	if err != nil {
		t.Fatal(err)
	}

	const expired = "00000000-0000-0000-0000-000000000002"
	lock, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	if _, err = lock.Exec(ctx, "SELECT id FROM tasks WHERE id=$1 FOR UPDATE", expired); err != nil {
		t.Fatal(err)
	}
	check := func(id string, attempt int) {
		t.Helper()
		task, err := queue.Claim(ctx, db, "next", time.Minute)
		if err != nil || task == nil || task.ID != id || task.Attempt != attempt {
			t.Fatalf("claimed %v err=%v, want %s attempt %d", task, err, id, attempt)
		}

		if err := worker.Process(ctx, db, *task, time.Minute, orders.Compute); err != nil {
			t.Fatal(err)
		}
	}
	check("00000000-0000-0000-0000-000000000003", 1)
	if err = lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	check(expired, 2)
	check("00000000-0000-0000-0000-000000000004", 1)
	if task, err := queue.Claim(ctx, db, "idle", time.Minute); err != nil || task != nil {
		t.Fatalf("idle: %v %v", task, err)
	}
}

func TestClaimLeaseAfterSlowJournal(t *testing.T) {
	ctx, db, _ := testDB(t)
	id := insertTestTask(t, ctx, db, 1)
	_, err := db.Exec(ctx, `CREATE TABLE journal_resumed(at timestamptz);
		CREATE FUNCTION pause_claim_record() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_sleep(0.30);
			INSERT INTO journal_resumed VALUES(clock_timestamp());
			RETURN NEW;
		END $$;
		CREATE TRIGGER pause_record BEFORE INSERT ON task_events FOR EACH ROW
			WHEN (NEW.event_type='claimed') EXECUTE FUNCTION pause_claim_record()`)
	if err != nil {
		t.Fatal(err)
	}

	task, err := queue.Claim(ctx, db, "A", 200*time.Millisecond)
	if err != nil || task == nil || task.ID != id {
		t.Fatalf("claim: %v %v", task, err)
	}
	// Сравниваем оба времени внутри PostgreSQL независимо от планировщика ОС.
	var granted bool
	err = db.QueryRow(ctx, `SELECT t.lease_until >= j.at + interval '200 milliseconds'
		FROM tasks t CROSS JOIN journal_resumed j WHERE t.id=$1`, id).Scan(&granted)
	if err != nil || !granted {
		t.Fatalf("full lease after delayed journal write=%v err=%v", granted, err)
	}
}

func TestHeartbeatAfterDelayedGrant(t *testing.T) {
	for _, tc := range []struct {
		name      string
		timeLeft  string
		expired   bool
		missFirst bool
	}{
		{name: "still_valid", timeLeft: "700 milliseconds"},
		{name: "first_renewal_busy", timeLeft: "700 milliseconds", missFirst: true},
		{name: "already_expired", timeLeft: "-50 milliseconds", expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, db, dsn := testDB(t)
			t.Setenv("DATABASE_URL", dsn)
			id := insertTestTask(t, ctx, db, 1)
			// Задерживаем COMMIT выдачи, чтобы от лиза осталось ровно tc.timeLeft.
			// Перепривязываем lease_until после pg_sleep, чтобы скачки часов в WSL2 не роняли тест.
			_, err := db.Exec(ctx, `CREATE FUNCTION delay_grant_commit() RETURNS trigger LANGUAGE plpgsql AS $$
				DECLARE deadline timestamptz;
				BEGIN
					SELECT lease_until INTO STRICT deadline FROM tasks WHERE id=NEW.task_id;
					PERFORM pg_sleep(greatest(0,extract(epoch FROM deadline-clock_timestamp()-TG_ARGV[0]::interval))::float8);
					UPDATE tasks SET lease_until = clock_timestamp() + TG_ARGV[0]::interval WHERE id=NEW.task_id;
					RETURN NULL;
				END $$;
				CREATE CONSTRAINT TRIGGER delayed_grant AFTER INSERT ON task_events
				DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.event_type='claimed')
				EXECUTE FUNCTION delay_grant_commit('`+tc.timeLeft+`')`)
			if err != nil {
				t.Fatal(err)
			}
			if tc.missFirst {
				missOneRenewal(t, ctx, db)
			}
			compute := func(ctx context.Context, dataset string) (orders.Result, error) {
				select {
				case <-ctx.Done():
					return orders.Result{}, ctx.Err()
				case <-time.After(1500 * time.Millisecond):
					return orders.Compute(ctx, dataset)
				}
			}
			runErr := worker.Run(ctx, true, 3*time.Second, compute)
			next, err := queue.Claim(ctx, db, "sweeper", time.Minute)
			if err != nil || next != nil {
				t.Fatalf("exhausted poll: task=%v err=%v", next, err)
			}
			var wantErr error
			if tc.expired {
				wantErr = queue.ErrOwnershipLost
			}
			if !errors.Is(runErr, wantErr) {
				t.Errorf("worker returned %v, want %v", runErr, wantErr)
			}
			s := trial{t: t, ctx: ctx, db: db, ids: []string{id}, winnerAttempt: 1, failed: tc.expired}
			data, err := s.observe(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.verify(data); err != nil {
				t.Error(err)
			}
			var renewed bool
			err = db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM task_events WHERE task_id=$1 AND event_type='renewed')", id).Scan(&renewed)
			if err != nil || renewed == tc.expired {
				t.Errorf("renewed=%v expired=%v err=%v", renewed, tc.expired, err)
			}
		})
	}
}

func TestRenewExpiresWritingJournal(t *testing.T) {
	ctx, db, _ := testDB(t)
	id := insertTestTask(t, ctx, db, 2)
	_, err := db.Exec(ctx, `CREATE TABLE test_deadline(at timestamptz);
		CREATE SEQUENCE renewal_entered;
		CREATE FUNCTION pause_renewal() RETURNS trigger LANGUAGE plpgsql AS $$
		DECLARE deadline timestamptz;
		BEGIN
			PERFORM nextval('renewal_entered');
			SELECT at INTO STRICT deadline FROM test_deadline;
			WHILE clock_timestamp() <= deadline LOOP PERFORM pg_sleep(0.02); END LOOP;
			RETURN NEW;
		END $$;
		CREATE TRIGGER pause_record BEFORE INSERT ON task_events FOR EACH ROW
			WHEN (NEW.event_type='renewed') EXECUTE FUNCTION pause_renewal()`)
	if err != nil {
		t.Fatal(err)
	}
	a, err := queue.Claim(ctx, db, "A", 3*time.Second)
	if err != nil || a == nil {
		t.Fatalf("claim: %v %v", a, err)
	}

	if _, err := db.Exec(ctx, "INSERT INTO test_deadline SELECT lease_until FROM tasks WHERE id=$1", id); err != nil {
		t.Fatal(err)
	}
	err = queue.Renew(ctx, db, *a, 3*time.Second)
	if !errors.Is(err, queue.ErrOwnershipLost) {
		t.Fatalf("renew after original deadline: %v", err)
	}
	var aborted bool
	err = db.QueryRow(ctx, `SELECT (SELECT is_called FROM renewal_entered)
		AND NOT EXISTS(SELECT FROM task_events WHERE event_type='renewed')
		AND lease_until=(SELECT at FROM test_deadline) FROM tasks WHERE id=$1`, id).Scan(&aborted)
	if err != nil || !aborted {
		t.Fatalf("partial renewal: %v %v", aborted, err)
	}
	b, err := queue.Claim(ctx, db, "B", time.Minute)
	if err != nil || b == nil || b.ID != id || b.Attempt != 2 {
		t.Fatalf("replacement: %v %v", b, err)
	}
}

func TestExpirySweepSkipsLockedAndLiveAttempts(t *testing.T) {
	ctx, db, _ := testDB(t)
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// Все просроченные дедлайны позже старта этой транзакции, но раньше первого sweep;
	// при transaction_timestamp() они бы вообще не попали в выборку.
	_, err = db.Exec(ctx, `INSERT INTO tasks(status,attempt,max_attempts,worker_id,lease_until)
		SELECT 'running',1,1,'old',statement_timestamp() FROM generate_series(1,20);
		INSERT INTO tasks(status,attempt,max_attempts,worker_id,lease_until)
		VALUES ('running',1,1,'live',statement_timestamp()+interval '1 hour')`)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}

	defer lock.Rollback(ctx)
	if _, err := lock.Exec(ctx, "SELECT id FROM tasks WHERE worker_id='old' ORDER BY id LIMIT 1 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{16, 19, 20} {
		if want == 20 {
			if err := lock.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}

		if task, err := queue.Claim(ctx, tx, "poller", time.Minute); err != nil || task != nil {
			t.Fatalf("unexpected grant: %v err=%v", task, err)
		}
		var failures, events, distinctTasks, live int
		err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='failed'),
			count(*) FILTER (WHERE status='running' AND worker_id='live'),
			(SELECT count(*) FROM task_events WHERE event_type='failed' AND worker_id='old'),
			(SELECT count(DISTINCT task_id) FROM task_events WHERE event_type='failed')
			FROM tasks`).Scan(&failures, &live, &events, &distinctTasks)
		if err != nil || failures != want || events != want || distinctTasks != want || live != 1 {
			t.Fatalf("want %d expired: states=%d events=%d distinct=%d live=%d err=%v", want, failures, events, distinctTasks, live, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}
