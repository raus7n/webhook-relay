CREATE TABLE endpoints (
    id                          text PRIMARY KEY,
    merchant_id                 text        NOT NULL,
    url                         text        NOT NULL,
    description                 text        NOT NULL DEFAULT '',
    event_types                 text[]      NOT NULL DEFAULT '{*}',
    status                      text        NOT NULL DEFAULT 'enabled'
                                CHECK (status IN ('enabled', 'disabled', 'deleted')),
    disabled_reason             text,
    secret_enc                  text        NOT NULL,
    previous_secret_enc         text,
    previous_secret_expires_at  timestamptz,
    created_at                  timestamptz NOT NULL DEFAULT now(),
    updated_at                  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX endpoints_merchant ON endpoints (merchant_id) WHERE status <> 'deleted';

CREATE TABLE events (
    id               text PRIMARY KEY,
    merchant_id      text        NOT NULL,
    type             text        NOT NULL,
    idempotency_key  text        NOT NULL,
    fingerprint      bytea       NOT NULL,   -- detects key reuse with a different payload
    body             text        NOT NULL,   -- exact bytes sent, identical on every retry
    created_at       timestamptz NOT NULL,
    UNIQUE (merchant_id, idempotency_key)
);
CREATE INDEX events_created ON events (created_at);

-- One row per (event, endpoint). This table is the durable queue; Redis only speeds up dispatch.
CREATE TABLE deliveries (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id          text        NOT NULL REFERENCES events (id) ON DELETE CASCADE,
    endpoint_id       text        NOT NULL REFERENCES endpoints (id),
    merchant_id       text        NOT NULL,
    status            text        NOT NULL DEFAULT 'pending'
                      CHECK (status IN ('pending', 'in_flight', 'succeeded', 'dead')),
    attempt_count     int         NOT NULL DEFAULT 0,  -- only ever grows: also the fencing token
    max_attempts      int         NOT NULL,
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    -- When the sweeper must look at this row again:
    --   pending   -> time to (re)push it to Redis
    --   in_flight -> lease expiry; past this the worker is presumed dead
    wake_at           timestamptz NOT NULL,
    expires_at        timestamptz NOT NULL,
    last_status_code  int,
    last_error        text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz,
    UNIQUE (event_id, endpoint_id)
) WITH (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.05);
CREATE INDEX deliveries_wake ON deliveries (wake_at) WHERE status IN ('pending', 'in_flight');
CREATE INDEX deliveries_dead ON deliveries (id) WHERE status = 'dead';
CREATE INDEX deliveries_merchant ON deliveries (merchant_id, id);

CREATE TABLE delivery_attempts (
    delivery_id       bigint      NOT NULL REFERENCES deliveries (id) ON DELETE CASCADE,
    attempt           int         NOT NULL,
    outcome           text        NOT NULL,   -- succeeded | retry | dead | worker_lost
    status_code       int,
    error             text,
    response_snippet  text,
    duration_ms       int,
    finished_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (delivery_id, attempt)
);
