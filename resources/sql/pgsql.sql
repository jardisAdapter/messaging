-- Database transport schema for jardisadapter/messaging — PostgreSQL
-- Create these tables in your application database to use the database transport.
-- MySQL variant: mysql.sql, SQLite variant: sqlite.sql (same columns and indexes).
--
-- Index names carry the table name: in PostgreSQL index names share one namespace
-- per schema with tables and other indexes.

CREATE TABLE IF NOT EXISTS domain_events (
    id BIGSERIAL PRIMARY KEY,
    topic VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    created_at TIMESTAMP(6) NOT NULL,
    processed_at TIMESTAMP(6) NULL DEFAULT NULL,
    attempts SMALLINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error TEXT NULL DEFAULT NULL
);

CREATE INDEX IF NOT EXISTS idx_domain_events_unprocessed ON domain_events (processed_at, created_at);
CREATE INDEX IF NOT EXISTS idx_domain_events_topic ON domain_events (topic, processed_at);

-- Fan-Out support: each consumer group tracks its own processing status.
-- Required only when using consumer groups (Fan-Out mode).
-- Without this table, the consumer operates in Point-to-Point mode
-- using processed_at directly on domain_events.
-- The unique index on (event_id, consumer_group) is required by the consumer's
-- INSERT ... ON CONFLICT (event_id, consumer_group) upsert.

CREATE TABLE IF NOT EXISTS domain_event_subscriptions (
    id BIGSERIAL PRIMARY KEY,
    event_id BIGINT NOT NULL CHECK (event_id >= 0),
    consumer_group VARCHAR(255) NOT NULL,
    processed_at TIMESTAMP(6) NULL DEFAULT NULL,
    attempts SMALLINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error TEXT NULL DEFAULT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_domain_event_subscriptions_event_group
    ON domain_event_subscriptions (event_id, consumer_group);
CREATE INDEX IF NOT EXISTS idx_domain_event_subscriptions_pending
    ON domain_event_subscriptions (consumer_group, processed_at);
