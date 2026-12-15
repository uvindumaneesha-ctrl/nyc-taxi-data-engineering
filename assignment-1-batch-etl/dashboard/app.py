"""Single-page Streamlit analytical dashboard for NYC Yellow Taxi Star Schema (Task 5)."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import psycopg
import streamlit as st

# Allow running via `streamlit run` from either repo root or assignment-1-batch-etl/
PROJECT_DIR = Path(__file__).resolve().parent.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from src.config import load_settings  # noqa: E402

st.set_page_config(
    page_title="NYC Yellow Taxi Analytics",
    page_icon="🚕",
    layout="wide",
)


def _run_query(query: str, params: tuple[object, ...] = ()) -> pd.DataFrame:
    settings = load_settings()
    with psycopg.connect(**settings.db_conn_kwargs()) as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            columns = [desc.name for desc in (cur.description or [])]
            rows = cur.fetchall()
    return pd.DataFrame(rows, columns=columns)


@st.cache_data(ttl=300)
def get_available_months() -> list[str]:
    df = _run_query(
        "SELECT DISTINCT source_month FROM fact_taxi_trips ORDER BY source_month;"
    )
    return df["source_month"].tolist()


@st.cache_data(ttl=300)
def load_fare_per_mile(month_filter: str | None) -> pd.DataFrame:
    where_clause = "WHERE source_month = %s" if month_filter else ""
    params = (month_filter,) if month_filter else ()
    query = f"""
        WITH tagged AS (
            SELECT
                source_month,
                fare_amount,
                trip_distance,
                (trip_distance > 0 AND trip_distance <= 100 AND fare_amount > 0) AS is_valid_ratio
            FROM fact_taxi_trips
            {where_clause}
        )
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
        ORDER BY source_month;
    """
    return _run_query(query, params)


@st.cache_data(ttl=300)
def load_peak_hours(month_filter: str | None) -> pd.DataFrame:
    where_clause = "WHERE f.source_month = %s" if month_filter else ""
    params = (month_filter,) if month_filter else ()
    query = f"""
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
        {where_clause}
        GROUP BY t.hour_24, t.hour_label, t.day_part, t.is_rush_hour
        ORDER BY t.hour_24;
    """
    return _run_query(query, params)


@st.cache_data(ttl=300)
def load_payment_revenue(month_filter: str | None) -> pd.DataFrame:
    where_clause = "WHERE f.source_month = %s" if month_filter else ""
    params = (month_filter,) if month_filter else ()
    query = f"""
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
        {where_clause}
        GROUP BY p.payment_type_id, p.payment_name
        ORDER BY net_total_revenue_usd DESC;
    """
    return _run_query(query, params)


@st.cache_data(ttl=300)
def load_top_zones(month_filter: str | None) -> pd.DataFrame:
    where_clause = "WHERE f.source_month = %s" if month_filter else ""
    params = (month_filter,) if month_filter else ()
    query = f"""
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
        {where_clause}
        GROUP BY l.location_id, l.borough, l.zone
        ORDER BY trip_count DESC
        LIMIT 10;
    """
    return _run_query(query, params)


def main() -> None:
    st.title("NYC Yellow Taxi Trip Analytics")
    st.caption(
        "Star Schema Warehouse (PostgreSQL) • Data quality rules documented in docs/data_profile.md"
    )

    try:
        months = get_available_months()
    except Exception as exc:
        st.error(f"Could not connect to PostgreSQL warehouse: {exc}")
        st.stop()

    if not months:
        st.warning("fact_taxi_trips is empty. Run `python -m src.flow` first.")
        st.stop()

    filter_col, info_col = st.columns([1, 3])
    with filter_col:
        selected = st.selectbox("Source Month", options=["All Months", *months], index=0)
    month_filter = None if selected == "All Months" else selected

    with info_col:
        st.info(
            "Fare/mile excludes 0-mi trips, non-positive fares, and >100 mi odometer outliers. "
            "Net revenue reflects published total_amount including refunds/disputes."
        )

    fare_df = load_fare_per_mile(month_filter)
    hours_df = load_peak_hours(month_filter)
    payment_df = load_payment_revenue(month_filter)
    zones_df = load_top_zones(month_filter)

    # Headline KPIs
    total_trips = int(payment_df["trip_count"].sum())
    net_revenue = float(payment_df["net_total_revenue_usd"].sum())
    total_tips = float(payment_df["total_tips_usd"].sum())

    # Fleet-weighted fare/mile across the selected period(s)
    valid_trips = fare_df["included_trips"].astype(float)
    avg_fare = fare_df["avg_fare_usd"].astype(float)
    avg_dist = fare_df["avg_distance_miles"].astype(float)
    weighted_fpm = float((avg_fare * valid_trips).sum() / (avg_dist * valid_trips).sum())

    peak_row = hours_df.loc[hours_df["peak_rank"] == 1].iloc[0]

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Total Trips", f"{total_trips:,}")
    k2.metric("Net Revenue", f"${net_revenue:,.2f}", delta=f"${total_tips:,.2f} in tips")
    k3.metric("Weighted Fare / Mile", f"${weighted_fpm:.2f}")
    k4.metric(
        "Peak Pickup Hour",
        f"{peak_row['hour_label']} ({peak_row['day_part']})",
        delta=f"{int(peak_row['total_trips']):,} trips ({float(peak_row['trip_share_pct']):.2f}%)",
    )

    st.divider()

    # Section 1: Average Fare Amount per Mile
    st.subheader("1. Average Fare Amount per Mile")
    fare_display = fare_df.copy()
    for col in (
        "weighted_fare_per_mile_usd",
        "simple_avg_fare_per_mile_usd",
        "median_fare_per_mile_usd",
        "avg_fare_usd",
        "avg_distance_miles",
    ):
        fare_display[col] = fare_display[col].astype(float)

    st.dataframe(
        fare_display.rename(
            columns={
                "period": "Period",
                "total_trips": "Total Trips",
                "included_trips": "Included Trips",
                "excluded_trips": "Excluded Outliers/Zeros",
                "weighted_fare_per_mile_usd": "Weighted $/Mi",
                "simple_avg_fare_per_mile_usd": "Simple Avg $/Mi",
                "median_fare_per_mile_usd": "Median $/Mi",
                "avg_fare_usd": "Avg Base Fare ($)",
                "avg_distance_miles": "Avg Distance (Mi)",
            }
        ),
        use_container_width=True,
        hide_index=True,
    )

    st.divider()

    # Section 2: Peak Hours for Taxi Rides
    st.subheader("2. Peak Hours for Taxi Rides")
    split_mode = st.radio(
        "Hourly Demand View",
        options=["Total Trips", "Weekday vs. Weekend"],
        horizontal=True,
    )

    chart_hours = hours_df.copy()
    chart_hours["total_trips"] = chart_hours["total_trips"].astype(int)
    chart_hours["weekday_trips"] = chart_hours["weekday_trips"].astype(int)
    chart_hours["weekend_trips"] = chart_hours["weekend_trips"].astype(int)
    chart_hours = chart_hours.set_index("hour_label")

    if split_mode == "Total Trips":
        st.bar_chart(chart_hours[["total_trips"]], use_container_width=True)
    else:
        st.bar_chart(chart_hours[["weekday_trips", "weekend_trips"]], use_container_width=True)

    with st.expander("View Hourly Breakdown Table"):
        hours_table = hours_df.copy()
        for col in ("trip_share_pct", "avg_duration_min", "net_revenue_usd"):
            hours_table[col] = hours_table[col].astype(float)
        st.dataframe(hours_table, use_container_width=True, hide_index=True)

    st.divider()

    # Section 3: Total Revenue by Payment Type + Top Pickup Zones
    left_col, right_col = st.columns(2)

    with left_col:
        st.subheader("3. Total Revenue by Payment Type")
        pay_chart = payment_df.copy()
        pay_chart["net_total_revenue_usd"] = pay_chart["net_total_revenue_usd"].astype(float)
        st.bar_chart(
            pay_chart.set_index("payment_name")[["net_total_revenue_usd"]],
            use_container_width=True,
        )

        pay_table = payment_df.copy()
        for col in (
            "net_total_revenue_usd",
            "gross_positive_revenue_usd",
            "total_tips_usd",
            "avg_total_per_trip_usd",
            "net_revenue_share_pct",
        ):
            pay_table[col] = pay_table[col].astype(float)
        st.dataframe(pay_table, use_container_width=True, hide_index=True)

    with right_col:
        st.subheader("4. Top 10 Pickup Zones (Operational Context)")
        zones_table = zones_df.copy()
        for col in ("net_revenue_usd", "avg_distance_miles"):
            zones_table[col] = zones_table[col].astype(float)
        st.dataframe(zones_table, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()