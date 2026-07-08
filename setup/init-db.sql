-- Postgres tables for Kafka Connect JDBC Sink connectors.
-- Column names are snake_case; the connector configs use ReplaceField SMT
-- to rename camelCase schema fields before writing.

-- Order entries
CREATE TABLE IF NOT EXISTS order_created (
    order_id      VARCHAR(50)      PRIMARY KEY,
    customer_id   VARCHAR(50)      NOT NULL,
    customer_name VARCHAR(100)     NOT NULL,
    items         TEXT             NOT NULL,  -- JSON-serialized array
    total         DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS order_completed (
    order_id       VARCHAR(50)      PRIMARY KEY,
    customer_id    VARCHAR(50)      NOT NULL,
    customer_name  VARCHAR(100)     NOT NULL,
    total          DOUBLE PRECISION NOT NULL,
    transaction_id VARCHAR(100)     NOT NULL
);

CREATE TABLE IF NOT EXISTS order_failed (
    order_id      VARCHAR(50)  PRIMARY KEY,
    customer_id   VARCHAR(50),
    customer_name VARCHAR(100),
    total         DOUBLE PRECISION,
    reason        TEXT         NOT NULL
);

-- Inventory entries
CREATE TABLE IF NOT EXISTS inventory_reserved (
    order_id      VARCHAR(50)  PRIMARY KEY,
    customer_id   VARCHAR(50),
    customer_name VARCHAR(100),
    items         TEXT,  -- JSON-serialized array
    total         DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS inventory_insufficient (
    order_id VARCHAR(50) PRIMARY KEY,
    reason   TEXT        NOT NULL
);

-- Payment entries
CREATE TABLE IF NOT EXISTS payment_processed (
    order_id       VARCHAR(50)      PRIMARY KEY,
    customer_id    VARCHAR(50),
    transaction_id VARCHAR(100),
    amount         DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS payment_failed (
    order_id VARCHAR(50) PRIMARY KEY,
    reason   TEXT        NOT NULL
);
