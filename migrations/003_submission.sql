BEGIN;
ALTER TABLE task_events ALTER COLUMN worker_id DROP NOT NULL,
    DROP CONSTRAINT task_events_event_type_check,
    ADD CHECK (event_type IN ('created','claimed','renewed','completed','failed','finish_rejected')),
    ADD CHECK ((event_type = 'created') = (worker_id IS NULL));
COMMIT;