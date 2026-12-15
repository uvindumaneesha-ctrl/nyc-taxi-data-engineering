"""PostgreSQL loading layer using psycopg v3 COPY and atomic monthly replacement."""

from __future__ import annotations

import io
from collections.abc import Iterable

import pandas as pd
import psycopg
from psycopg import sql

from src.config import Settings
from src.transform import DIM_DATE_COLUMNS, FACT_COLUMNS, ZONE_COLUMNS, build_dim_date

UPSERT_ZONE_SQL = """
INSERT INTO dim_location (location_id, borough, zone, service_zone)
VALUES (%s, %s, %s, %s)
ON CONFLICT (location_id) DO UPDATE SET
    borough = EXCLUDED.borough,
    zone = EXCLUDED.zone,
    service_zone = EXCLUDED.service_zone;
"""

UPSERT_DATE_SQL = """
INSERT INTO dim_date (
    date_key, full_date, year, quarter, month, month_name,
    day_of_month, day_of_week, day_name, is_weekend
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (date_key) DO NOTHING;
"""


def upsert_locations(settings: Settings, zones_df: pd.DataFrame) -> int:
    """Idempotently load dim_location (preserves seeded sentinel row -1)."""
    if zones_df.empty:
        return 0

    rows = [
        (int(row.location_id), str(row.borough), str(row.zone), str(row.service_zone))
        for row in zones_df.loc[:, list(ZONE_COLUMNS)].itertuples(index=False)
    ]

    with psycopg.connect(**settings.db_conn_kwargs()) as conn:
        with conn.cursor() as cur:
            cur.executemany(UPSERT_ZONE_SQL, rows)

    return len(rows)


def _upsert_dates(cur: psycopg.Cursor, dim_date_df: pd.DataFrame) -> int:
    if dim_date_df.empty:
        return 0

    rows = [
        (
            int(row.date_key),
            row.full_date,
            int(row.year),
            int(row.quarter),
            int(row.month),
            str(row.month_name),
            int(row.day_of_month),
            int(row.day_of_week),
            str(row.day_name),
            bool(row.is_weekend),
        )
        for row in dim_date_df.loc[:, list(DIM_DATE_COLUMNS)].itertuples(index=False)
    ]
    cur.executemany(UPSERT_DATE_SQL, rows)
    return len(rows)


def _copy_fact_batch(cur: psycopg.Cursor, fact_df: pd.DataFrame) -> None:
    if fact_df.empty:
        return

    ordered = fact_df.loc[:, list(FACT_COLUMNS)]
    copy_sql = sql.SQL("COPY fact_taxi_trips ({cols}) FROM STDIN WITH (FORMAT CSV)").format(
        cols=sql.SQL(", ").join(sql.Identifier(col) for col in FACT_COLUMNS)
    )

    # Empty unquoted fields in CSV mode map directly to SQL NULL for pd.NA / NaN
    buf = io.StringIO()
    ordered.to_csv(buf, index=False, header=False, na_rep="")
    with cur.copy(copy_sql) as copy:
        copy.write(buf.getvalue())


def replace_month_facts(
    settings: Settings,
    source_month: str,
    batches: Iterable[pd.DataFrame],
) -> dict[str, int]:
    """Atomically replace one month of fact_taxi_trips in a single transaction.

    If any batch fails mid-stream, psycopg rolls back the context manager's
    transaction—including the initial DELETE—leaving prior data untouched.
    """
    rows_loaded = 0
    dim_dates_upserted = 0
    seen_date_keys: set[int] = set()

    with psycopg.connect(**settings.db_conn_kwargs()) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM fact_taxi_trips WHERE source_month = %s;", (source_month,))
            rows_deleted = cur.rowcount

            for batch_df in batches:
                if batch_df.empty:
                    continue

                # Ensure every pickup/dropoff calendar day exists before COPY checks FKs
                batch_date_keys = set(
                    pd.concat([batch_df["pickup_date_key"], batch_df["dropoff_date_key"]])
                    .astype(int)
                    .unique()
                )
                new_keys = batch_date_keys - seen_date_keys
                if new_keys:
                    candidate_dates = pd.concat(
                        [batch_df["pickup_datetime"], batch_df["dropoff_datetime"]]
                    )
                    dim_date_df = build_dim_date(candidate_dates)
                    dim_date_df = dim_date_df.loc[dim_date_df["date_key"].isin(new_keys)]
                    dim_dates_upserted += _upsert_dates(cur, dim_date_df)
                    seen_date_keys.update(new_keys)

                _copy_fact_batch(cur, batch_df)
                rows_loaded += len(batch_df)

    return {
        "rows_deleted": max(rows_deleted, 0),
        "rows_loaded": rows_loaded,
        "dim_dates_upserted": dim_dates_upserted,
    }


def analyze_warehouse(settings: Settings) -> None:
    """Refresh PostgreSQL planner statistics after bulk loading."""
    with psycopg.connect(**settings.db_conn_kwargs(), autocommit=True) as conn:
        conn.execute("ANALYZE fact_taxi_trips;")
        conn.execute("ANALYZE dim_date;")
        conn.execute("ANALYZE dim_location;")