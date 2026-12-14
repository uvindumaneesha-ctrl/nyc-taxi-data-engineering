-- =============================================================================
-- NYC Yellow Taxi Star Schema (PostgreSQL 16)
-- Grain of fact_taxi_trips: one row per taxi trip record.
-- Idempotent: safe to run repeatedly (IF NOT EXISTS + ON CONFLICT DO NOTHING).
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Dimension: Date (calendar day level, populated dynamically by ETL)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_date (
    date_key      INTEGER PRIMARY KEY,         -- Smart key: YYYYMMDD (e.g., 20230115)
    full_date     DATE NOT NULL UNIQUE,
    year          SMALLINT NOT NULL,
    quarter       SMALLINT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month         SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name    VARCHAR(9) NOT NULL,
    day_of_month  SMALLINT NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    day_of_week   SMALLINT NOT NULL CHECK (day_of_week BETWEEN 0 AND 6), -- 0=Sunday
    day_name      VARCHAR(9) NOT NULL,
    is_weekend    BOOLEAN NOT NULL
);

-- -----------------------------------------------------------------------------
-- 2. Dimension: Time (hour-of-day level, pre-seeded 0..23)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_time (
    time_key      SMALLINT PRIMARY KEY CHECK (time_key BETWEEN 0 AND 23),
    hour_24       SMALLINT NOT NULL UNIQUE CHECK (hour_24 BETWEEN 0 AND 23),
    hour_label    VARCHAR(5) NOT NULL,         -- e.g., '00:00', '18:00'
    day_part      VARCHAR(20) NOT NULL,        -- Late Night / Morning Rush / Midday / Evening Rush / Night
    is_rush_hour  BOOLEAN NOT NULL             -- Time-of-day proxy; combine with dim_date.is_weekend for weekdays
);

INSERT INTO dim_time (time_key, hour_24, hour_label, day_part, is_rush_hour)
SELECT
    h,
    h,
    LPAD(h::TEXT, 2, '0') || ':00',
    CASE
        WHEN h BETWEEN 0 AND 5   THEN 'Late Night'
        WHEN h BETWEEN 6 AND 9   THEN 'Morning Rush'
        WHEN h BETWEEN 10 AND 15 THEN 'Midday'
        WHEN h BETWEEN 16 AND 19 THEN 'Evening Rush'
        ELSE 'Night'
    END,
    (h IN (7, 8, 9, 16, 17, 18, 19))
FROM generate_series(0, 23) AS h
ON CONFLICT (time_key) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 3. Dimension: Location (TLC Taxi Zones; loaded from taxi_zone_lookup.csv)
--    Role-playing dimension referenced by both pickup_location_id and dropoff_location_id.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_location (
    location_id   SMALLINT PRIMARY KEY,
    borough       VARCHAR(50) NOT NULL,
    zone          VARCHAR(100) NOT NULL,
    service_zone  VARCHAR(50) NOT NULL
);

-- Fallback row for any unexpected/missing zone IDs
INSERT INTO dim_location (location_id, borough, zone, service_zone)
VALUES (-1, 'Unknown', 'Unknown', 'N/A')
ON CONFLICT (location_id) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 4. Dimension: Payment Type (TLC data dictionary codes)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_payment_type (
    payment_type_id  SMALLINT PRIMARY KEY,
    payment_name     VARCHAR(30) NOT NULL,
    description      VARCHAR(120) NOT NULL
);

INSERT INTO dim_payment_type (payment_type_id, payment_name, description) VALUES
    (0, 'Unknown / Unspecified', 'Missing or unspecified payment type code'),
    (1, 'Credit card',           'Paid via credit or debit card'),
    (2, 'Cash',                  'Paid in cash'),
    (3, 'No charge',             'No fare charged for the trip'),
    (4, 'Dispute',               'Disputed fare transaction'),
    (5, 'Unknown',               'Unknown payment method per TLC coding'),
    (6, 'Voided trip',           'Voided or cancelled trip record')
ON CONFLICT (payment_type_id) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 5. Dimension: Rate Code (TLC data dictionary codes)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_rate_code (
    rate_code_id    SMALLINT PRIMARY KEY,
    rate_code_name  VARCHAR(40) NOT NULL
);

INSERT INTO dim_rate_code (rate_code_id, rate_code_name) VALUES
    (1,  'Standard rate'),
    (2,  'JFK'),
    (3,  'Newark'),
    (4,  'Nassau or Westchester'),
    (5,  'Negotiated fare'),
    (6,  'Group ride'),
    (99, 'Null / Unknown')
ON CONFLICT (rate_code_id) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 6. Central Fact Table: fact_taxi_trips
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_taxi_trips (
    trip_key               BIGSERIAL PRIMARY KEY,

    -- Dimension foreign keys
    pickup_date_key        INTEGER  NOT NULL REFERENCES dim_date(date_key),
    dropoff_date_key       INTEGER  NOT NULL REFERENCES dim_date(date_key),
    pickup_time_key        SMALLINT NOT NULL REFERENCES dim_time(time_key),
    dropoff_time_key       SMALLINT NOT NULL REFERENCES dim_time(time_key),
    pickup_location_id     SMALLINT NOT NULL REFERENCES dim_location(location_id),
    dropoff_location_id    SMALLINT NOT NULL REFERENCES dim_location(location_id),
    payment_type_id        SMALLINT NOT NULL REFERENCES dim_payment_type(payment_type_id),
    rate_code_id           SMALLINT NOT NULL REFERENCES dim_rate_code(rate_code_id),

    -- Low-cardinality / degenerate attributes kept inline to avoid tiny dim tables
    vendor_id              SMALLINT,
    store_and_fwd_flag     CHAR(1),

    -- Exact NYC local wall-clock timestamps as published by TLC
    pickup_datetime        TIMESTAMP NOT NULL,
    dropoff_datetime       TIMESTAMP NOT NULL,

    -- Additive / semi-additive measures (NUMERIC prevents float rounding drift)
    passenger_count        SMALLINT CHECK (passenger_count IS NULL OR passenger_count >= 0),
    trip_distance          NUMERIC(10, 2) NOT NULL CHECK (trip_distance >= 0),
    trip_duration_minutes  NUMERIC(10, 2) NOT NULL CHECK (trip_duration_minutes >= 0),
    fare_amount            NUMERIC(10, 2) NOT NULL,
    extra                  NUMERIC(10, 2) NOT NULL DEFAULT 0,
    mta_tax                NUMERIC(10, 2) NOT NULL DEFAULT 0,
    tip_amount             NUMERIC(10, 2) NOT NULL DEFAULT 0,
    tolls_amount           NUMERIC(10, 2) NOT NULL DEFAULT 0,
    improvement_surcharge  NUMERIC(10, 2) NOT NULL DEFAULT 0,
    congestion_surcharge   NUMERIC(10, 2),
    airport_fee            NUMERIC(10, 2),
    total_amount           NUMERIC(10, 2) NOT NULL,

    -- Batch lineage & idempotent reload metadata
    source_month           CHAR(7) NOT NULL,                 -- Format: YYYY-MM
    loaded_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_dropoff_after_pickup CHECK (dropoff_datetime >= pickup_datetime)
);

-- Selective indexes supporting required analytics and idempotent monthly reloads
CREATE INDEX IF NOT EXISTS idx_fact_pickup_date     ON fact_taxi_trips (pickup_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_pickup_time     ON fact_taxi_trips (pickup_time_key);
CREATE INDEX IF NOT EXISTS idx_fact_payment_type    ON fact_taxi_trips (payment_type_id);
CREATE INDEX IF NOT EXISTS idx_fact_pickup_location ON fact_taxi_trips (pickup_location_id);
CREATE INDEX IF NOT EXISTS idx_fact_source_month    ON fact_taxi_trips (source_month);