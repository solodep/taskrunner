BEGIN;
ALTER TABLE tasks ADD COLUMN lease_until timestamptz,
                  ADD COLUMN max_attempts integer NOT NULL DEFAULT 3;
-- Если в базе уже были строки с attempt > 3, поднимаем для них лимит.
UPDATE tasks SET max_attempts = attempt WHERE attempt > max_attempts;
-- Уже запущенные строки помечаем как истекшие, чтобы их сразу перевыдали.
UPDATE tasks SET lease_until = '-infinity' WHERE status = 'running';
ALTER TABLE tasks ADD CHECK ((status = 'running') = (lease_until IS NOT NULL)),
                  ADD CHECK (max_attempts > 0 AND attempt <= max_attempts);
CREATE INDEX tasks_lease_idx ON tasks(lease_until, id) WHERE status = 'running';
ALTER TABLE task_events DROP CONSTRAINT task_events_event_type_check,
    ADD CHECK (event_type IN ('claimed','renewed','completed','failed','finish_rejected'));
COMMIT;
