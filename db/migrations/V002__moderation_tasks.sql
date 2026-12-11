-- Async moderation tasks.
-- item_id intentionally has no cascading foreign key: if the item is deleted while
-- the task waits in the queue, the task must stay and become 'failed', not disappear.
CREATE TABLE moderation_results (
    id SERIAL PRIMARY KEY,
    item_id INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'completed', 'failed')),
    is_violation BOOLEAN,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at TIMESTAMPTZ
);

CREATE INDEX moderation_results_item_id_idx ON moderation_results (item_id);
-- For monitoring: oldest pending tasks and tasks failed during the last hour.
CREATE INDEX moderation_results_pending_idx
    ON moderation_results (created_at)
    WHERE status = 'pending';
CREATE INDEX moderation_results_failed_idx
    ON moderation_results (processed_at)
    WHERE status = 'failed';

-- Outbox: events are written in the same transaction as the data.
-- jobs/outbox_relay.py publishes them to Kafka and sets published_at.
CREATE TABLE outbox (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    topic TEXT NOT NULL,
    key TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_unpublished_idx
    ON outbox (id)
    WHERE published_at IS NULL;

-- Consumer-side deduplication: each event_id is processed once.
CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
