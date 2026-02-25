CREATE TABLE IF NOT EXISTS orders_projection (
    order_id    VARCHAR(64)    PRIMARY KEY,
    user_id     VARCHAR(64)    NOT NULL,
    items_count INT            NOT NULL DEFAULT 0,
    total_price NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
    status      VARCHAR(32)    NOT NULL DEFAULT 'created',
    created_at  TIMESTAMPTZ    NOT NULL,
    updated_at  TIMESTAMPTZ    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_user_id ON orders_projection (user_id);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders_projection (status);

CREATE TABLE IF NOT EXISTS user_stats (
    user_id       VARCHAR(64)    PRIMARY KEY,
    total_orders  INT            NOT NULL DEFAULT 0,
    total_spent   NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
    cancelled     INT            NOT NULL DEFAULT 0,
    last_order_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS consumer_offsets (
    topic     VARCHAR(255) NOT NULL,
    partition INT          NOT NULL,
    offset_val BIGINT      NOT NULL,
    PRIMARY KEY (topic, partition)
);
