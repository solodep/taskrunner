-- Индекс для просроченных финальных попыток и дополнительные ограничения.
BEGIN;

CREATE INDEX IF NOT EXISTS tasks_exhausted_lease_idx ON tasks (lease_until, id)
WHERE status = 'running' AND attempt = max_attempts;

CREATE UNIQUE INDEX IF NOT EXISTS task_events_one_created_idx ON task_events (task_id)
WHERE event_type = 'created';

CREATE UNIQUE INDEX IF NOT EXISTS task_events_one_completed_idx ON task_events (task_id)
WHERE event_type = 'completed';

DO $$
DECLARE
    dup record;
BEGIN
    -- Убираем дубли безымянного CHECK, если 003_submission.sql накатывали повторно.
    FOR dup IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'task_events'::regclass
          AND contype = 'c'
          AND conname <> 'task_events_created_worker_check'
          AND pg_get_constraintdef(oid) = 'CHECK (((event_type = ''created''::text) = (worker_id IS NULL)))'
    LOOP
        IF EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conrelid = 'task_events'::regclass
              AND conname = 'task_events_created_worker_check'
        ) THEN
            EXECUTE format('ALTER TABLE task_events DROP CONSTRAINT %I', dup.conname);
        ELSE
            EXECUTE format('ALTER TABLE task_events RENAME CONSTRAINT %I TO task_events_created_worker_check', dup.conname);
        END IF;
    END LOOP;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'tasks'::regclass AND conname = 'tasks_worker_id_nonblank_check'
    ) THEN
        ALTER TABLE tasks
            ADD CONSTRAINT tasks_worker_id_nonblank_check
            CHECK (worker_id IS NULL OR btrim(worker_id) <> '');
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'task_events'::regclass AND conname = 'task_events_worker_id_nonblank_check'
    ) THEN
        ALTER TABLE task_events
            ADD CONSTRAINT task_events_worker_id_nonblank_check
            CHECK (worker_id IS NULL OR btrim(worker_id) <> '');
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'task_events'::regclass AND conname = 'task_events_attempt_nonnegative_check'
    ) THEN
        ALTER TABLE task_events
            ADD CONSTRAINT task_events_attempt_nonnegative_check
            CHECK (attempt >= 0 AND (event_type <> 'created' OR attempt = 0));
    END IF;
END $$;

COMMIT;
