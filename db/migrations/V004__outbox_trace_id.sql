-- trace_id of one user request goes through outbox into Kafka and the worker.
ALTER TABLE outbox ADD COLUMN trace_id TEXT;
