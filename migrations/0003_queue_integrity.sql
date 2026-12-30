-- Build replacement indexes before taking the stronger lock for the checks.
-- The migration runner applies the file in one transaction.
CREATE INDEX ix_events_due_queue ON events (next_attempt_at, created_at, id)
    WHERE status IN ('pending', 'retry_scheduled');
CREATE INDEX ix_events_expired_lease ON events (processing_started_at, created_at, id)
    WHERE status = 'processing';

ALTER TABLE events
    ADD CONSTRAINT ck_events_status CHECK (status IN ('pending', 'processing', 'retry_scheduled', 'delivered', 'failed')),
    ADD CONSTRAINT ck_events_attempts CHECK (attempts >= 0);

ALTER TABLE delivery_attempts
    ADD CONSTRAINT ck_delivery_attempts_status CHECK (status IN ('processing', 'delivered', 'retry_scheduled', 'failed', 'interrupted')),
    ADD CONSTRAINT ck_delivery_attempts_number CHECK (attempt_number >= 1),
    ADD CONSTRAINT ck_delivery_attempts_duration CHECK (duration_ms IS NULL OR duration_ms >= 0);

DROP INDEX ix_events_delivery_queue;
