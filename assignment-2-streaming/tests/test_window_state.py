"""Unit tests for sliding-window assignment, watermarks, and delta aggregation."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from src.window_state import (
    ParsedTripEvent,
    WatermarkTracker,
    aggregate_window_deltas,
    compute_sliding_windows,
)


def _make_event(
    event_id: str,
    event_time: datetime,
    zone_id: int = 161,
    distance: str = "2.50",
    fare: str = "12.00",
    tip: str = "3.00",
    total: str = "17.50",
    passengers: int | None = 1,
) -> ParsedTripEvent:
    return ParsedTripEvent(
        event_id=event_id,
        event_time=event_time,
        kafka_partition=0,
        kafka_offset=1,
        vendor_id=2,
        pickup_location_id=zone_id,
        dropoff_location_id=236,
        payment_type_id=1,
        passenger_count=passengers,
        trip_distance=Decimal(distance),
        fare_amount=Decimal(fare),
        tip_amount=Decimal(tip),
        total_amount=Decimal(total),
    )


def test_compute_sliding_windows_produces_five_overlapping_buckets() -> None:
    ts = datetime(2026, 12, 15, 10, 7, 22, tzinfo=timezone.utc)
    windows = compute_sliding_windows(ts, window_size_seconds=300, window_slide_seconds=60)

    assert len(windows) == 5
    assert windows[0] == (
        datetime(2026, 12, 15, 10, 3, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 15, 10, 8, 0, tzinfo=timezone.utc),
    )
    assert windows[-1] == (
        datetime(2026, 12, 15, 10, 7, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 15, 10, 12, 0, tzinfo=timezone.utc),
    )


def test_compute_sliding_windows_half_open_boundary() -> None:
    # Exact minute boundary 10:07:00 belongs to [10:07, 10:12) and NOT [10:02, 10:07)
    ts = datetime(2026, 12, 15, 10, 7, 0, tzinfo=timezone.utc)
    windows = compute_sliding_windows(ts, window_size_seconds=300, window_slide_seconds=60)

    starts = [w[0] for w in windows]
    assert datetime(2026, 12, 15, 10, 2, 0, tzinfo=timezone.utc) not in starts
    assert datetime(2026, 12, 15, 10, 7, 0, tzinfo=timezone.utc) in starts


def test_watermark_tracker_distinguishes_within_and_beyond_watermark() -> None:
    tracker = WatermarkTracker(watermark_delay_seconds=120)

    t0 = datetime(2026, 12, 15, 10, 10, 0, tzinfo=timezone.utc)
    first = tracker.evaluate(_make_event("e1", t0))
    assert not first.is_late
    assert first.within_watermark

    # 90s late -> within 120s watermark tolerance
    within = tracker.evaluate(_make_event("e2", datetime(2026, 12, 15, 10, 8, 30, tzinfo=timezone.utc)))
    assert within.is_late
    assert within.lateness_seconds == Decimal("90.00")
    assert within.within_watermark

    # 150s late -> beyond 120s watermark tolerance
    beyond = tracker.evaluate(_make_event("e3", datetime(2026, 12, 15, 10, 7, 30, tzinfo=timezone.utc)))
    assert beyond.is_late
    assert beyond.lateness_seconds == Decimal("150.00")
    assert not beyond.within_watermark


def test_aggregate_window_deltas_excludes_beyond_watermark_and_sums_correctly() -> None:
    tracker = WatermarkTracker(watermark_delay_seconds=120)
    events = [
        tracker.evaluate(_make_event("e1", datetime(2026, 12, 15, 10, 10, 10, tzinfo=timezone.utc), zone_id=132)),
        tracker.evaluate(_make_event("e2", datetime(2026, 12, 15, 10, 9, 40, tzinfo=timezone.utc), zone_id=132)),
        tracker.evaluate(_make_event("e3", datetime(2026, 12, 15, 10, 6, 0, tzinfo=timezone.utc), zone_id=132)),
    ]

    deltas = aggregate_window_deltas(events, window_size_seconds=300, window_slide_seconds=60)

    # e1 is in [10:06..10:11) .. [10:10..10:15)
    # e2 is in [10:05..10:10) .. [10:09..10:14)
    # e3 is 250s late -> excluded from window deltas
    shared_window = [
        d
        for d in deltas
        if d.window_start == datetime(2026, 12, 15, 10, 9, 0, tzinfo=timezone.utc)
    ]
    assert len(shared_window) == 1
    win = shared_window[0]
    assert win.pickup_location_id == 132
    assert win.trip_count == 2
    assert win.late_event_count == 1
    assert win.total_revenue == Decimal("35.00")