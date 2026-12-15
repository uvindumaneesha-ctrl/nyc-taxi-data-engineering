"""Unit tests covering real-world anomalies found in docs/data_profile.md."""

from __future__ import annotations

import pandas as pd

from src.transform import build_dim_date, transform_trip_batch, transform_zones


def _base_trip(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "VendorID": 2,
        "tpep_pickup_datetime": pd.Timestamp("2023-02-10 08:15:00"),
        "tpep_dropoff_datetime": pd.Timestamp("2023-02-10 08:30:00"),
        "passenger_count": 1.0,
        "trip_distance": 2.5,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
        "fare_amount": 14.0,
        "extra": 0.0,
        "mta_tax": 0.5,
        "tip_amount": 3.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 21.0,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,  # Capitalized like 2023-02 Parquet
    }
    row.update(overrides)
    return row


def test_transform_zones_fills_nulls_and_deduplicates() -> None:
    raw = pd.DataFrame(
        [
            {"LocationID": 264, "Borough": "Unknown", "Zone": None, "service_zone": None},
            {"LocationID": 265, "Borough": None, "Zone": "Outside of NYC", "service_zone": ""},
            {"LocationID": 265, "Borough": "Dup", "Zone": "Dup", "service_zone": "Dup"},
        ]
    )

    cleaned = transform_zones(raw)

    assert len(cleaned) == 2
    row_264 = cleaned.loc[cleaned["location_id"] == 264].iloc[0]
    row_265 = cleaned.loc[cleaned["location_id"] == 265].iloc[0]
    assert row_264["zone"] == "Unknown"
    assert row_264["service_zone"] == "N/A"
    assert row_265["borough"] == "Unknown"
    assert row_265["service_zone"] == "N/A"


def test_transform_trip_batch_handles_feb_schema_drift_and_null_block() -> None:
    raw = pd.DataFrame(
        [
            _base_trip(
                VendorID=6,  # New vendor appearing in 2023-02
                passenger_count=None,
                RatecodeID=None,
                store_and_fwd_flag=None,
                payment_type=0,
                congestion_surcharge=None,
                Airport_fee=None,
            )
        ]
    )

    out, stats = transform_trip_batch(raw, source_month="2023-02", valid_location_ids={161, 236})

    assert stats.rows_in == 1
    assert stats.rows_out == 1
    assert stats.total_dropped == 0
    assert stats.flagged_null_surcharge_block == 1

    row = out.iloc[0]
    assert row["vendor_id"] == 6
    assert row["rate_code_id"] == 99
    assert row["payment_type_id"] == 0
    assert pd.isna(row["passenger_count"])
    assert pd.isna(row["store_and_fwd_flag"])
    assert pd.isna(row["congestion_surcharge"])
    assert pd.isna(row["airport_fee"])
    assert row["trip_duration_minutes"] == 15.0


def test_transform_trip_batch_drops_invalid_rows_and_reconciles_counts() -> None:
    raw = pd.DataFrame(
        [
            _base_trip(),  # valid
            _base_trip(tpep_pickup_datetime=pd.Timestamp("2008-12-31 23:05:00")),  # out-of-month
            _base_trip(
                tpep_pickup_datetime=pd.Timestamp("2023-02-10 09:00:00"),
                tpep_dropoff_datetime=pd.Timestamp("2023-02-10 08:55:00"),
            ),  # dropoff < pickup
            _base_trip(trip_distance=-1.2),  # negative distance
            _base_trip(passenger_count=-1.0),  # negative passengers
        ]
    )

    out, stats = transform_trip_batch(raw, source_month="2023-02", valid_location_ids={161, 236})

    assert stats.rows_in == 5
    assert stats.rows_out == 1
    assert stats.dropped_out_of_month == 1
    assert stats.dropped_negative_duration == 1
    assert stats.dropped_invalid_distance == 1
    assert stats.dropped_negative_passengers == 1
    assert stats.rows_in - stats.total_dropped == stats.rows_out
    assert len(out) == 1


def test_transform_trip_batch_retains_anomalies_and_maps_unknown_codes() -> None:
    raw = pd.DataFrame(
        [
            _base_trip(trip_distance=0.0, fare_amount=10.0),
            _base_trip(trip_distance=250.5, fare_amount=-20.0, total_amount=-20.0),
            _base_trip(RatecodeID=7.0, payment_type=9, PULocationID=999, DOLocationID=888),
        ]
    )

    out, stats = transform_trip_batch(raw, source_month="2023-02", valid_location_ids={161, 236})

    assert stats.rows_out == 3
    assert stats.flagged_zero_distance == 1
    assert stats.flagged_distance_over_100 == 1
    assert stats.flagged_negative_fare == 1
    assert stats.mapped_unknown_rate_code == 1
    assert stats.mapped_unknown_payment_type == 1
    assert stats.mapped_unknown_pickup_zone == 1
    assert stats.mapped_unknown_dropoff_zone == 1

    mapped = out.iloc[2]
    assert mapped["rate_code_id"] == 99
    assert mapped["payment_type_id"] == 0
    assert mapped["pickup_location_id"] == -1
    assert mapped["dropoff_location_id"] == -1


def test_build_dim_date_uses_sunday_zero_convention() -> None:
    dim = build_dim_date(
        [
            pd.Timestamp("2023-01-01 23:55:00"),  # Sunday
            pd.Timestamp("2023-01-01 08:00:00"),  # Duplicate Sunday
            pd.Timestamp("2023-01-02 00:05:00"),  # Monday
            pd.Timestamp("2023-01-07 12:00:00"),  # Saturday
        ]
    )

    assert list(dim["date_key"]) == [20230101, 20230102, 20230107]
    assert list(dim["day_of_week"]) == [0, 1, 6]
    assert list(dim["is_weekend"]) == [True, False, True]
    assert list(dim["day_name"]) == ["Sunday", "Monday", "Saturday"]