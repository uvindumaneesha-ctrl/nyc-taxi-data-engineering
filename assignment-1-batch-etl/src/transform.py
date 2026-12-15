"""Transformation, schema-drift normalization, and data-quality accounting.

Every rule reflects findings verified in docs/data_profile.md:
- Normalize column casing (handles Jan `airport_fee` vs Feb `Airport_fee`).
- Preserve the ~2.5% systematic reporting-gap null block (`payment_type = 0`).
- Retain negative fares/totals and distance outliers in fact_taxi_trips for
  auditable net revenue; filter them inside fare-per-mile analytics queries.
- Drop physically impossible / out-of-month rows and count every drop reason.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import asdict, dataclass

import pandas as pd

MONTH_PATTERN = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")

REQUIRED_ZONE_COLUMNS = ("locationid", "borough", "zone", "service_zone")
ZONE_COLUMNS = ("location_id", "borough", "zone", "service_zone")

REQUIRED_TRIP_COLUMNS = (
    "vendorid",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "ratecodeid",
    "store_and_fwd_flag",
    "pulocationid",
    "dolocationid",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
)

NON_NULL_MONEY_COLUMNS = (
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
)

DIM_DATE_COLUMNS = (
    "date_key",
    "full_date",
    "year",
    "quarter",
    "month",
    "month_name",
    "day_of_month",
    "day_of_week",
    "day_name",
    "is_weekend",
)

# Exact column order matching fact_taxi_trips (excludes BIGSERIAL trip_key & default loaded_at)
FACT_COLUMNS = (
    "pickup_date_key",
    "dropoff_date_key",
    "pickup_time_key",
    "dropoff_time_key",
    "pickup_location_id",
    "dropoff_location_id",
    "payment_type_id",
    "rate_code_id",
    "vendor_id",
    "store_and_fwd_flag",
    "pickup_datetime",
    "dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "trip_duration_minutes",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "congestion_surcharge",
    "airport_fee",
    "total_amount",
    "source_month",
)

VALID_PAYMENT_TYPES = frozenset({0, 1, 2, 3, 4, 5, 6})
VALID_RATE_CODES = frozenset({1, 2, 3, 4, 5, 6, 99})
UNKNOWN_LOCATION_ID = -1


@dataclass
class TransformStats:
    """Batch- and month-level data quality metrics for Task 4 structured logging."""

    rows_in: int = 0
    rows_out: int = 0

    # Mutually exclusive drop buckets (rows_in - total_dropped == rows_out)
    dropped_null_timestamps: int = 0
    dropped_out_of_month: int = 0
    dropped_negative_duration: int = 0
    dropped_invalid_distance: int = 0
    dropped_negative_passengers: int = 0
    dropped_null_financials: int = 0

    # Defensive fallback mappings (unexpected codes mapped to sentinel rows)
    mapped_unknown_rate_code: int = 0
    mapped_unknown_payment_type: int = 0
    mapped_unknown_pickup_zone: int = 0
    mapped_unknown_dropoff_zone: int = 0

    # Retained anomaly flags observed in output rows
    flagged_zero_distance: int = 0
    flagged_distance_over_100: int = 0
    flagged_negative_fare: int = 0
    flagged_null_surcharge_block: int = 0

    @property
    def total_dropped(self) -> int:
        return (
            self.dropped_null_timestamps
            + self.dropped_out_of_month
            + self.dropped_negative_duration
            + self.dropped_invalid_distance
            + self.dropped_negative_passengers
            + self.dropped_null_financials
        )

    def add(self, other: TransformStats) -> None:
        for field_name in self.__dataclass_fields__:
            setattr(self, field_name, getattr(self, field_name) + getattr(other, field_name))

    def to_dict(self) -> dict[str, int]:
        payload = asdict(self)
        payload["total_dropped"] = self.total_dropped
        return payload


def _normalize_columns(raw_df: pd.DataFrame, required: tuple[str, ...]) -> pd.DataFrame:
    df = raw_df.copy()
    lowered = [str(col).strip().lower() for col in df.columns]
    if len(lowered) != len(set(lowered)):
        raise ValueError(f"Duplicate column names found after case normalization: {lowered}")
    df.columns = lowered

    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    return df


def _to_wall_clock_timestamp(series: pd.Series) -> pd.Series:
    ts = pd.to_datetime(series, errors="coerce")
    # TLC files are naive NYC local wall-clock time; guard against future tz-aware files
    if ts.dt.tz is not None:
        ts = ts.dt.tz_convert("America/New_York").dt.tz_localize(None)
    return ts


def _clean_text(series: pd.Series, fill_value: str) -> pd.Series:
    cleaned = series.astype("string").str.strip()
    cleaned = cleaned.mask(cleaned == "", pd.NA)
    return cleaned.fillna(fill_value)


def transform_zones(raw_zones: pd.DataFrame) -> pd.DataFrame:
    """Clean TLC taxi_zone_lookup.csv to match dim_location NOT NULL constraints."""
    df = _normalize_columns(raw_zones, REQUIRED_ZONE_COLUMNS)

    location_id = pd.to_numeric(df["locationid"], errors="coerce")
    valid_mask = location_id.notna()
    df = df.loc[valid_mask].copy()
    df["location_id"] = location_id.loc[valid_mask].astype("int16")

    # Handles documented nulls on LocationID 264 (Unknown) and 265 (Outside of NYC)
    out = pd.DataFrame(
        {
            "location_id": df["location_id"],
            "borough": _clean_text(df["borough"], "Unknown"),
            "zone": _clean_text(df["zone"], "Unknown"),
            "service_zone": _clean_text(df["service_zone"], "N/A"),
        }
    )
    out = out.drop_duplicates(subset=["location_id"], keep="first").sort_values("location_id")
    return out.loc[:, list(ZONE_COLUMNS)].reset_index(drop=True)


def transform_trip_batch(
    raw_df: pd.DataFrame,
    source_month: str,
    valid_location_ids: set[int] | None = None,
) -> tuple[pd.DataFrame, TransformStats]:
    """Normalize, validate, and shape one raw trip batch for fact_taxi_trips."""
    month_match = MONTH_PATTERN.match(source_month)
    if not month_match:
        raise ValueError(f"Invalid source_month {source_month!r}; expected YYYY-MM")
    exp_year = int(month_match.group(1))
    exp_month = int(month_match.group(2))

    df = _normalize_columns(raw_df, REQUIRED_TRIP_COLUMNS)
    stats = TransformStats(rows_in=len(df))

    if df.empty:
        return pd.DataFrame(columns=list(FACT_COLUMNS)), stats

    # 1. Timestamps: drop null, out-of-month pickup, or inverted dropoff < pickup
    df["tpep_pickup_datetime"] = _to_wall_clock_timestamp(df["tpep_pickup_datetime"])
    df["tpep_dropoff_datetime"] = _to_wall_clock_timestamp(df["tpep_dropoff_datetime"])

    null_ts_mask = df["tpep_pickup_datetime"].isna() | df["tpep_dropoff_datetime"].isna()
    stats.dropped_null_timestamps = int(null_ts_mask.sum())
    df = df.loc[~null_ts_mask].copy()

    pickup = df["tpep_pickup_datetime"]
    oom_mask = (pickup.dt.year != exp_year) | (pickup.dt.month != exp_month)
    stats.dropped_out_of_month = int(oom_mask.sum())
    df = df.loc[~oom_mask].copy()

    df["_duration_min"] = (
        df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]
    ).dt.total_seconds() / 60.0
    neg_dur_mask = df["_duration_min"] < 0
    stats.dropped_negative_duration = int(neg_dur_mask.sum())
    df = df.loc[~neg_dur_mask].copy()

    # 2. Physical measures: drop null/negative distance and negative passenger count
    df["trip_distance"] = pd.to_numeric(df["trip_distance"], errors="coerce")
    bad_dist_mask = df["trip_distance"].isna() | (df["trip_distance"] < 0)
    stats.dropped_invalid_distance = int(bad_dist_mask.sum())
    df = df.loc[~bad_dist_mask].copy()

    df["passenger_count"] = pd.to_numeric(df["passenger_count"], errors="coerce")
    neg_pax_mask = (df["passenger_count"] < 0).fillna(False)
    stats.dropped_negative_passengers = int(neg_pax_mask.sum())
    df = df.loc[~neg_pax_mask].copy()

    # 3. Financial columns: drop nulls only in required money cols; keep surcharge nulls intact
    for col in NON_NULL_MONEY_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    null_money_mask = df.loc[:, list(NON_NULL_MONEY_COLUMNS)].isna().any(axis=1)
    stats.dropped_null_financials = int(null_money_mask.sum())
    df = df.loc[~null_money_mask].copy()

    df["congestion_surcharge"] = pd.to_numeric(df["congestion_surcharge"], errors="coerce")
    df["airport_fee"] = pd.to_numeric(df["airport_fee"], errors="coerce")

    if df.empty:
        return pd.DataFrame(columns=list(FACT_COLUMNS)), stats

    # 4. Defensive dimension key mapping (prevents FK failures on unforeseen codes)
    raw_rate = pd.to_numeric(df["ratecodeid"], errors="coerce")
    unexpected_rate_mask = raw_rate.notna() & (~raw_rate.isin(VALID_RATE_CODES))
    stats.mapped_unknown_rate_code = int(unexpected_rate_mask.sum())
    rate_code_id = raw_rate.where(raw_rate.isin(VALID_RATE_CODES), 99).astype("int16")

    raw_payment = pd.to_numeric(df["payment_type"], errors="coerce")
    unexpected_pay_mask = raw_payment.isna() | (~raw_payment.isin(VALID_PAYMENT_TYPES))
    stats.mapped_unknown_payment_type = int(unexpected_pay_mask.sum())
    payment_type_id = raw_payment.where(~unexpected_pay_mask, 0).astype("int16")

    def map_location(series: pd.Series) -> tuple[pd.Series, int]:
        ids = pd.to_numeric(series, errors="coerce")
        if valid_location_ids is not None:
            invalid_mask = ids.isna() | (~ids.isin(valid_location_ids))
        else:
            invalid_mask = ids.isna()
        mapped = ids.where(~invalid_mask, UNKNOWN_LOCATION_ID).astype("int16")
        return mapped, int(invalid_mask.sum())

    pickup_location_id, unk_pu = map_location(df["pulocationid"])
    dropoff_location_id, unk_do = map_location(df["dolocationid"])
    stats.mapped_unknown_pickup_zone = unk_pu
    stats.mapped_unknown_dropoff_zone = unk_do

    # 5. Inline attributes (VendorID 6 appeared in Feb; nullable SMALLINT accepts it safely)
    vendor_id = pd.to_numeric(df["vendorid"], errors="coerce").round().astype("Int16")
    raw_flag = df["store_and_fwd_flag"].astype("string").str.strip().str.upper()
    store_flag = raw_flag.where(raw_flag.isin(["Y", "N"]), pd.NA)

    # 6. Round numeric measures to align with NUMERIC(10, 2)
    trip_distance = df["trip_distance"].round(2)
    trip_duration = df["_duration_min"].round(2)
    fare_amount = df["fare_amount"].round(2)
    extra = df["extra"].round(2)
    mta_tax = df["mta_tax"].round(2)
    tip_amount = df["tip_amount"].round(2)
    tolls_amount = df["tolls_amount"].round(2)
    improvement_surcharge = df["improvement_surcharge"].round(2)
    congestion_surcharge = df["congestion_surcharge"].round(2)
    airport_fee = df["airport_fee"].round(2)
    total_amount = df["total_amount"].round(2)

    # 7. Informational anomaly flags on retained rows
    stats.flagged_zero_distance = int((trip_distance == 0).sum())
    stats.flagged_distance_over_100 = int((trip_distance > 100).sum())
    stats.flagged_negative_fare = int((fare_amount < 0).sum())
    stats.flagged_null_surcharge_block = int(
        (congestion_surcharge.isna() & airport_fee.isna()).sum()
    )

    pickup_dt = df["tpep_pickup_datetime"]
    dropoff_dt = df["tpep_dropoff_datetime"]

    out = pd.DataFrame(
        {
            "pickup_date_key": (
                pickup_dt.dt.year * 10000 + pickup_dt.dt.month * 100 + pickup_dt.dt.day
            ).astype("int32"),
            "dropoff_date_key": (
                dropoff_dt.dt.year * 10000 + dropoff_dt.dt.month * 100 + dropoff_dt.dt.day
            ).astype("int32"),
            "pickup_time_key": pickup_dt.dt.hour.astype("int16"),
            "dropoff_time_key": dropoff_dt.dt.hour.astype("int16"),
            "pickup_location_id": pickup_location_id,
            "dropoff_location_id": dropoff_location_id,
            "payment_type_id": payment_type_id,
            "rate_code_id": rate_code_id,
            "vendor_id": vendor_id,
            "store_and_fwd_flag": store_flag,
            "pickup_datetime": pickup_dt,
            "dropoff_datetime": dropoff_dt,
            "passenger_count": df["passenger_count"].round().astype("Int16"),
            "trip_distance": trip_distance,
            "trip_duration_minutes": trip_duration,
            "fare_amount": fare_amount,
            "extra": extra,
            "mta_tax": mta_tax,
            "tip_amount": tip_amount,
            "tolls_amount": tolls_amount,
            "improvement_surcharge": improvement_surcharge,
            "congestion_surcharge": congestion_surcharge,
            "airport_fee": airport_fee,
            "total_amount": total_amount,
            "source_month": source_month,
        }
    )

    stats.rows_out = len(out)
    return out.loc[:, list(FACT_COLUMNS)].reset_index(drop=True), stats


def build_dim_date(dates: Iterable[object]) -> pd.DataFrame:
    """Build dim_date rows from pickup + dropoff timestamps (0=Sunday convention)."""
    series = pd.Series(pd.to_datetime(list(dates), errors="coerce")).dropna()
    if series.empty:
        return pd.DataFrame(columns=list(DIM_DATE_COLUMNS))

    unique_days = series.dt.normalize().drop_duplicates().sort_values().reset_index(drop=True)
    # pandas uses 0=Monday..6=Sunday; shift to match schema.sql's 0=Sunday..6=Saturday
    day_of_week = ((unique_days.dt.day_of_week + 1) % 7).astype("int16")

    return pd.DataFrame(
        {
            "date_key": (
                unique_days.dt.year * 10000 + unique_days.dt.month * 100 + unique_days.dt.day
            ).astype("int32"),
            "full_date": unique_days.dt.date,
            "year": unique_days.dt.year.astype("int16"),
            "quarter": unique_days.dt.quarter.astype("int16"),
            "month": unique_days.dt.month.astype("int16"),
            "month_name": unique_days.dt.month_name(),
            "day_of_month": unique_days.dt.day.astype("int16"),
            "day_of_week": day_of_week,
            "day_name": unique_days.dt.day_name(),
            "is_weekend": day_of_week.isin([0, 6]),
        }
    ).loc[:, list(DIM_DATE_COLUMNS)]