-- =============================================================================
-- NYC Yellow Taxi Streaming Storage Schema (TimescaleDB / PostgreSQL 16)
-- Supports:
--   1. Idempotent raw event ingestion into a time-partitioned hypertable.
--   2. Idempotent upserts of event-time sliding-window aggregations per zone.
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- -----------------------------------------------------------------------------
-- 1. Raw Streaming Events (TimescaleDB Hypertable)
--    Grain: one Kafka trip event, deduplicated by (event_id, event_time).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw_taxi_events (
    event_id             TEXT NOT NULL,
    event_time           TIMESTAMPTZ NOT NULL,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    kafka_partition      SMALLINT NOT NULL,
    kafka_offset         BIGINT NOT NULL,
    is_late_event        BOOLEAN NOT NULL DEFAULT FALSE,
    lateness_seconds     NUMERIC(10, 2) NOT NULL DEFAULT 0,

    -- Core trip attributes
    vendor_id            SMALLINT,
    pickup_location_id   SMALLINT NOT NULL,
    dropoff_location_id  SMALLINT NOT NULL,
    payment_type_id      SMALLINT NOT NULL,
    passenger_count      SMALLINT,
    trip_distance        NUMERIC(10, 2) NOT NULL CHECK (trip_distance >= 0),
    fare_amount          NUMERIC(10, 2) NOT NULL,
    tip_amount           NUMERIC(10, 2) NOT NULL DEFAULT 0,
    total_amount         NUMERIC(10, 2) NOT NULL,

    -- TimescaleDB requires the time partitioning column in any PRIMARY KEY
    PRIMARY KEY (event_id, event_time)
);

-- Partition automatically into 1-day chunks by event_time
SELECT create_hypertable(
    'raw_taxi_events',
    'event_time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_raw_events_zone_time
    ON raw_taxi_events (pickup_location_id, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_raw_events_partition_offset
    ON raw_taxi_events (kafka_partition, kafka_offset);

-- -----------------------------------------------------------------------------
-- 2. Sliding Window Aggregations (Upserted per Pickup Zone & Window)
--    Grain: one (pickup_location_id, window_start, window_end) bucket.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agg_zone_sliding_windows (
    pickup_location_id   SMALLINT NOT NULL,
    window_start         TIMESTAMPTZ NOT NULL,
    window_end           TIMESTAMPTZ NOT NULL,
    trip_count           INTEGER NOT NULL CHECK (trip_count >= 0),
    total_passengers     INTEGER NOT NULL DEFAULT 0,
    total_distance       NUMERIC(12, 2) NOT NULL DEFAULT 0,
    total_fare           NUMERIC(12, 2) NOT NULL DEFAULT 0,
    total_tip            NUMERIC(12, 2) NOT NULL DEFAULT 0,
    total_revenue        NUMERIC(12, 2) NOT NULL DEFAULT 0,
    avg_fare_per_mile    NUMERIC(10, 2),
    late_event_count     INTEGER NOT NULL DEFAULT 0,
    watermark_time       TIMESTAMPTZ NOT NULL,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (pickup_location_id, window_start, window_end),
    CONSTRAINT chk_window_end_after_start CHECK (window_end > window_start)
);

CREATE INDEX IF NOT EXISTS idx_sliding_windows_recent
    ON agg_zone_sliding_windows (window_start DESC, pickup_location_id);