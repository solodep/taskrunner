BEGIN;

CREATE TABLE tasks (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset text NOT NULL DEFAULT 'orders-v1' CHECK (dataset = 'orders-v1'),
    status text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    worker_id text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((status = 'running') = (worker_id IS NOT NULL)),
    CHECK ((status = 'queued') = (attempt = 0))
);

CREATE INDEX tasks_queue_idx ON tasks (created_at, id) WHERE status = 'queued';

CREATE TABLE results (
    task_id uuid PRIMARY KEY REFERENCES tasks(id),
    accepted_attempt integer NOT NULL CHECK (accepted_attempt > 0),
    order_count bigint NOT NULL CHECK (order_count >= 0),
    total_kopecks bigint NOT NULL CHECK (total_kopecks >= 0)
);

CREATE TABLE task_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES tasks(id),
    event_type text NOT NULL CHECK (event_type IN ('claimed', 'completed', 'failed')),
    attempt integer NOT NULL,
    worker_id text NOT NULL,
    detail text NOT NULL DEFAULT '',
    event_time timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX task_events_task_idx ON task_events(task_id, event_id);

COMMIT;
