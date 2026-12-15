-- =============================================================================
-- NYC Yellow Taxi Analytical Queries (Task 5)
-- Source schema: sql/schema.sql (5,980,339 loaded rows for 2023-01 & 2023-02)
-- Every query documents its inclusion/exclusion rules based on docs/data_profile.md.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Query 1: Average Fare Amount per Mile (Overall & By Month)
-- Notes:
--   * Filter removes zero-distance trips (divide-by-zero), non-positive fares
--     (refunds/disputes), and >100 mi odometer outliers (max 335k mi raw).
--   * Shows BOTH:
--       - weighted_fare_per_mile = SUM(fare_amount) / SUM(trip_distance)
--         (true fleet-level ratio; recommended headline KPI)
--       - simple_avg_fare_per_mile = AVG(fare_amount / trip_distance)
--         (skewed upward by tiny 0.01-0.10 mi trips with $3 base fare)
--       - median_fare_per_mile (robust per-trip center)
--   * Uses base fare_amount (per prompt wording), not total_amount (tips/tolls).
-- -----------------------------------------------------------------------------
WITH tagged AS (
    SELECT
        source_month,
        fare_amount,
        trip_distance,
        (trip_distance > 0 AND trip_distance <= 100 AND fare_amount > 0) AS is_valid_ratio
    FROM fact_taxi_trips
),
by_month AS (
    SELECT
        source_month AS period,
        COUNT(*) AS total_trips,
        COUNT(*) FILTER (WHERE is_valid_ratio) AS included_trips,
        COUNT(*) FILTER (WHERE NOT is_valid_ratio) AS excluded_trips,
        ROUND(
            SUM(fare_amount) FILTER (WHERE is_valid_ratio)
            / NULLIF(SUM(trip_distance) FILTER (WHERE is_valid_ratio), 0),
            2
        ) AS weighted_fare_per_mile_usd,
        ROUND(
            AVG(fare_amount / NULLIF(trip_distance, 0)) FILTER (WHERE is_valid_ratio),
            2
        ) AS simple_avg_fare_per_mile_usd,
        ROUND(
            PERCENTILE_CONT(0.5) WITHIN GROUP (
                ORDER BY (fare_amount / NULLIF(trip_distance, 0))
            ) FILTER (WHERE is_valid_ratio)::NUMERIC,
            2
        ) AS median_fare_per_mile_usd,
        ROUND(AVG(fare_amount) FILTER (WHERE is_valid_ratio), 2) AS avg_fare_usd,
        ROUND(AVG(trip_distance) FILTER (WHERE is_valid_ratio), 2) AS avg_distance_miles
    FROM tagged
    GROUP BY source_month
),
overall AS (
    SELECT
        'ALL'::TEXT AS period,
        COUNT(*) AS total_trips,
        COUNT(*) FILTER (WHERE is_valid_ratio) AS included_trips,
        COUNT(*) FILTER (WHERE NOT is_valid_ratio) AS excluded_trips,
        ROUND(
            SUM(fare_amount) FILTER (WHERE is_valid_ratio)
            / NULLIF(SUM(trip_distance) FILTER (WHERE is_valid_ratio), 0),
            2
        ) AS weighted_fare_per_mile_usd,
        ROUND(
            AVG(fare_amount / NULLIF(trip_distance, 0)) FILTER (WHERE is_valid_ratio),
            2
        ) AS simple_avg_fare_per_mile_usd,
        ROUND(
            PERCENTILE_CONT(0.5) WITHIN GROUP (
                ORDER BY (fare_amount / NULLIF(trip_distance, 0))
            ) FILTER (WHERE is_valid_ratio)::NUMERIC,
            2
        ) AS median_fare_per_mile_usd,
        ROUND(AVG(fare_amount) FILTER (WHERE is_valid_ratio), 2) AS avg_fare_usd,
        ROUND(AVG(trip_distance) FILTER (WHERE is_valid_ratio), 2) AS avg_distance_miles
    FROM tagged
)
SELECT * FROM by_month
UNION ALL
SELECT * FROM overall
ORDER BY period;

-- -----------------------------------------------------------------------------
-- Query 2: Peak Hours for Taxi Rides (by Pickup Hour, Weekday vs Weekend)
-- Notes:
--   * Uses wall-clock NYC local time via dim_time (pickup_time_key) and
--     dim_date.is_weekend so weekday rush hours aren't blurred by weekends.
--   * peak_rank = 1 marks the busiest pickup hour overall.
-- -----------------------------------------------------------------------------
SELECT
    t.hour_24,
    t.hour_label,
    t.day_part,
    t.is_rush_hour AS rush_hour_proxy,
    COUNT(*) AS total_trips,
    COUNT(*) FILTER (WHERE NOT d.is_weekend) AS weekday_trips,
    COUNT(*) FILTER (WHERE d.is_weekend) AS weekend_trips,
    ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS trip_share_pct,
    ROUND(AVG(f.trip_duration_minutes), 2) AS avg_duration_min,
    ROUND(SUM(f.total_amount), 2) AS net_revenue_usd,
    DENSE_RANK() OVER (ORDER BY COUNT(*) DESC) AS peak_rank
FROM fact_taxi_trips AS f
JOIN dim_time AS t
    ON f.pickup_time_key = t.time_key
JOIN dim_date AS d
    ON f.pickup_date_key = d.date_key
GROUP BY t.hour_24, t.hour_label, t.day_part, t.is_rush_hour
ORDER BY t.hour_24;

-- -----------------------------------------------------------------------------
-- Query 3: Total Revenue by Payment Type
-- Notes:
--   * Uses published total_amount rather than summing component columns due to
--     the ~27% -$2.50 congestion-surcharge overlap anomaly in docs/data_profile.md.
--   * Reports BOTH net revenue (matches accounting total including refunds/disputes)
--     and gross positive revenue for full transparency.
-- -----------------------------------------------------------------------------
SELECT
    p.payment_type_id,
    p.payment_name,
    COUNT(*) AS trip_count,
    ROUND(SUM(f.total_amount), 2) AS net_total_revenue_usd,
    ROUND(SUM(f.total_amount) FILTER (WHERE f.total_amount > 0), 2) AS gross_positive_revenue_usd,
    COUNT(*) FILTER (WHERE f.total_amount < 0) AS negative_adjustment_rows,
    ROUND(SUM(f.tip_amount), 2) AS total_tips_usd,
    ROUND(AVG(f.total_amount), 2) AS avg_total_per_trip_usd,
    ROUND(
        SUM(f.total_amount) * 100.0 / NULLIF(SUM(SUM(f.total_amount)) OVER (), 0),
        2
    ) AS net_revenue_share_pct
FROM fact_taxi_trips AS f
JOIN dim_payment_type AS p
    ON f.payment_type_id = p.payment_type_id
GROUP BY p.payment_type_id, p.payment_name
ORDER BY net_total_revenue_usd DESC;

-- -----------------------------------------------------------------------------
-- Query 4 (Bonus): Top 10 Pickup Zones
-- Notes:
--   * Exercises dim_location alongside dim_date/dim_time/dim_payment_type and
--     gives useful operational context on the single-page dashboard.
-- -----------------------------------------------------------------------------
SELECT
    l.location_id,
    l.borough,
    l.zone,
    COUNT(*) AS trip_count,
    ROUND(SUM(f.total_amount), 2) AS net_revenue_usd,
    ROUND(AVG(f.trip_distance), 2) AS avg_distance_miles
FROM fact_taxi_trips AS f
JOIN dim_location AS l
    ON f.pickup_location_id = l.location_id
GROUP BY l.location_id, l.borough, l.zone
ORDER BY trip_count DESC
LIMIT 10;