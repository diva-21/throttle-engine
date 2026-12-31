CREATE TABLE outbox_events (
    id BIGSERIAL PRIMARY KEY,

    policy_id BIGINT NOT NULL
        REFERENCES rate_limit_policies(id), -- fk key on policy id

    event_type VARCHAR(50) NOT NULL, -- policy operation: created, updated, or deactivated

    policy_version BIGINT NOT NULL, -- policy version

    payload JSONB NOT NULL, -- stores a snapshot of the policy configuration at the time of the event

    status VARCHAR(20) NOT NULL DEFAULT 'pending', -- event is 'pending' or 'processed'.

    attempts INTEGER NOT NULL DEFAULT 0, -- the no. of processing attempts made by the worker

    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), -- determines when the event becomes eligible for processing or retry

    processed_at TIMESTAMPTZ, -- time when the event was successfully processed

    last_error TEXT, --  the most recent error encountered during event processing

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), -- when the outbox event was created

    CONSTRAINT uq_outbox_policy_version
        UNIQUE (policy_id, policy_version), -- prevents duplicate events for the same policy version

    CONSTRAINT chk_outbox_event_type
        CHECK (event_type IN ('policy.created', 'policy.updated', 'policy.deactivated')), -- allowing only supported policy event types

    CONSTRAINT chk_outbox_status
        CHECK (status IN ('pending', 'processed')), -- valid status types

    CONSTRAINT chk_outbox_attempts
        CHECK (attempts >= 0), --  attempts count is never negative

    CONSTRAINT chk_outbox_policy_version
        CHECK (policy_version > 0), --  event has a positive policy version

    CONSTRAINT chk_outbox_processed_at
        CHECK (
            (status = 'pending' AND processed_at IS NULL)
            OR
            (status = 'processed' AND processed_at IS NOT NULL)
        ) -- ensures the processing status and processed timestamp remain consistent.
);

CREATE INDEX idx_outbox_pending_events
    ON outbox_events (available_at, id)
    WHERE status = 'pending'; -- partial indexing . indexing only on pending events that are ready for processing
