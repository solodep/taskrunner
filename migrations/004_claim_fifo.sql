-- Частичный индекс для FIFO-выборки активной очереди без сканирования завершенных задач.
CREATE INDEX IF NOT EXISTS tasks_claim_fifo_idx ON tasks (created_at, id)
WHERE status IN ('queued','running') AND attempt < max_attempts;
