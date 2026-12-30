-- ShopStream: Real-Time E-Commerce Analytics Platform
-- PostgreSQL schema
--
-- Creates the four tables used by the project:
--   1. processed_orders
--   2. order_metrics_5m
--   3. payment_events
--   4. inventory_events
--
-- Safe to run more than once: CREATE TABLE IF NOT EXISTS leaves existing
-- tables unchanged. This script creates table structures only; it does not
-- delete data or insert sample records.

BEGIN;

-- --------------------------------------------------------------------------
-- 1. Processed order events
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS processed_orders (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    order_id VARCHAR(50) NOT NULL,
    customer_id VARCHAR(50) NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price NUMERIC(12, 2) NOT NULL,
    total_amount NUMERIC(12, 2) NOT NULL,
    currency CHAR(3) NOT NULL
);

-- --------------------------------------------------------------------------
-- 2. Five-minute order and revenue aggregates
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_metrics_5m (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    order_count BIGINT NOT NULL,
    total_revenue NUMERIC(14, 2) NOT NULL,
    PRIMARY KEY (window_start, window_end)
);

-- --------------------------------------------------------------------------
-- 3. Processed payment events
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS payment_events (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    payment_id VARCHAR(50) NOT NULL UNIQUE,
    order_id VARCHAR(50) NOT NULL,
    amount NUMERIC(14, 2) NOT NULL,
    currency CHAR(3) NOT NULL,
    payment_method VARCHAR(30) NOT NULL,
    payment_status VARCHAR(20) NOT NULL
);

-- --------------------------------------------------------------------------
-- 4. Processed inventory events
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS inventory_events (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    quantity INTEGER NOT NULL
);

COMMIT;

-- Optional verification:
-- SELECT table_name
-- FROM information_schema.tables
-- WHERE table_schema = 'public'
--   AND table_name IN (
--       'processed_orders',
--       'order_metrics_5m',
--       'payment_events',
--       'inventory_events'
--   )
-- ORDER BY table_name;