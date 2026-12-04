BEGIN;
ALTER TABLE task_events ALTER COLUMN worker_id DROP NOT NULL,
    DROP CONSTRAINT IF EXISTS task_events_event_type_check,
    DROP CONSTRAINT IF EXISTS task_events_created_worker_check,
    ADD CONSTRAINT task_events_event_type_check CHECK (event_type IN ('created','claimed','renewed','completed','failed','finish_rejected')),
    ADD CONSTRAINT task_events_created_worker_check CHECK ((event_type = 'created') = (worker_id IS NULL));
COMMIT;
