BEGIN;

-- Старые установки не вели журнал миграций. Регистрируем только проверенную
-- точку перехода, не приписывая предыдущим миграциям даты применения.
DO $$
BEGIN
    IF to_regclass('tasks_claim_fifo_idx') IS NULL OR
       to_regclass('tasks_exhausted_lease_idx') IS NULL OR
       to_regclass('task_events_one_created_idx') IS NULL OR
       to_regclass('task_events_one_completed_idx') IS NULL THEN
        RAISE EXCEPTION 'apply queue migrations 001 through 005 first';
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS schema_migrations (
    version integer PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS worker_heartbeats (
    worker_id text PRIMARY KEY,
    expires_at timestamptz NOT NULL
);

INSERT INTO schema_migrations(version) VALUES (6) ON CONFLICT DO NOTHING;

COMMIT;
