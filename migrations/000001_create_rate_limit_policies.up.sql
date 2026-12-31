CREATE TABLE rate_limit_policies (
    id BIGSERIAL PRIMARY KEY,

    identity_key TEXT NOT NULL,
    method VARCHAR(10) NOT NULL,
    route TEXT NOT NULL,

    capacity BIGINT NOT NULL,
    refill_tokens BIGINT NOT NULL,
    refill_interval_us BIGINT NOT NULL,
    cost BIGINT NOT NULL DEFAULT 1,

    status VARCHAR(20) NOT NULL DEFAULT 'active',
    version BIGINT NOT NULL DEFAULT 1,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_rate_limit_policy
        UNIQUE (identity_key, method, route),

    CONSTRAINT chk_capacity
        CHECK (capacity > 0),

    CONSTRAINT chk_refill_tokens
        CHECK (refill_tokens > 0),

    CONSTRAINT chk_refill_interval
        CHECK (refill_interval_us > 0),

    CONSTRAINT chk_cost
        CHECK (cost > 0 AND cost <= capacity),

    CONSTRAINT chk_policy_status
        CHECK (status IN ('active', 'inactive')),

    CONSTRAINT chk_policy_version
        CHECK (version > 0)
);
