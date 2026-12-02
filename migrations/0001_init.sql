-- Money is stored in satang (1 THB = 100 satang) as BIGINT so it is never
-- rounded by floating point arithmetic.

CREATE TABLE events (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       TEXT        NOT NULL,
    venue      TEXT        NOT NULL,
    starts_at  TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A hold reserves a set of seats for one customer while they pay.
CREATE TABLE holds (
    id           UUID PRIMARY KEY,
    event_id     BIGINT      NOT NULL REFERENCES events (id),
    customer_id  TEXT        NOT NULL,
    status       TEXT        NOT NULL CHECK (status IN ('active', 'confirmed', 'expired', 'released')),
    total_satang BIGINT      NOT NULL CHECK (total_satang > 0),
    expires_at   TIMESTAMPTZ NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

-- The hold reaper only ever looks for active holds, oldest expiry first.
CREATE INDEX holds_active_expires_at_idx ON holds (expires_at) WHERE status = 'active';

CREATE TABLE seats (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     BIGINT NOT NULL REFERENCES events (id),
    section      TEXT   NOT NULL,
    row_label    TEXT   NOT NULL,
    seat_number  INT    NOT NULL,
    price_satang BIGINT NOT NULL CHECK (price_satang > 0),
    status       TEXT   NOT NULL DEFAULT 'available' CHECK (status IN ('available', 'held', 'sold')),
    hold_id      UUID REFERENCES holds (id),

    UNIQUE (event_id, section, row_label, seat_number),

    -- Last line of defence against overselling: a seat that is held or sold
    -- always points at exactly one hold, and an available seat points at none.
    CONSTRAINT seats_hold_matches_status CHECK ((status = 'available') = (hold_id IS NULL))
);

CREATE INDEX seats_event_id_idx ON seats (event_id);
CREATE INDEX seats_hold_id_idx ON seats (hold_id) WHERE hold_id IS NOT NULL;

CREATE TABLE bookings (
    id           UUID PRIMARY KEY,
    hold_id      UUID        NOT NULL UNIQUE REFERENCES holds (id),
    event_id     BIGINT      NOT NULL REFERENCES events (id),
    customer_id  TEXT        NOT NULL,
    total_satang BIGINT      NOT NULL,
    charge_id    TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL
);

-- Stored responses for requests sent with an Idempotency-Key header.
CREATE TABLE idempotency_keys (
    customer_id     TEXT        NOT NULL,
    key             TEXT        NOT NULL,
    request_hash    TEXT        NOT NULL,
    status          TEXT        NOT NULL CHECK (status IN ('processing', 'completed')),
    response_status INT,
    response_body   BYTEA,
    locked_at       TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (customer_id, key)
);

CREATE INDEX idempotency_keys_created_at_idx ON idempotency_keys (created_at);

-- Transactional outbox: messages are written in the same transaction as the
-- business change and delivered afterwards by the relay.
CREATE TABLE outbox_messages (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic        TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'published', 'dead')),
    attempts     INT         NOT NULL DEFAULT 0,
    last_error   TEXT,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_messages_pending_idx ON outbox_messages (available_at, id) WHERE status = 'pending';
