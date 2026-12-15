"""Pure event-time sliding window and watermark engine (unit-testable)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any


@dataclass(frozen=True)
class ParsedTripEvent:
    event_id: str
    event_time: datetime
    kafka_partition: int
    kafka_offset: int
    vendor_id: int | None
    pickup_location_id: int
    dropoff_location_id: int
    payment_type_id: int
    passenger_count: int | None
    trip_distance: Decimal
    fare_amount: Decimal
    tip_amount: Decimal
    total_amount: Decimal


@dataclass(frozen=True)
class EvaluatedEvent:
    event: ParsedTripEvent
    is_late: bool
    lateness_seconds: Decimal
    within_watermark: bool


@dataclass
class WindowDelta:
    pickup_location_id: int
    window_start: datetime
    window_end: datetime
    trip_count: int = 0
    total_passengers: int = 0
    total_distance: Decimal = Decimal("0.00")
    total_fare: Decimal = Decimal("0.00")
    total_tip: Decimal = Decimal("0.00")
    total_revenue: Decimal = Decimal("0.00")
    late_event_count: int = 0


def parse_event_time(raw_value: str) -> datetime:
    dt = datetime.fromisoformat(raw_value)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_kafka_payload(
    payload: dict[str, Any],
    kafka_partition: int,
    kafka_offset: int,
) -> ParsedTripEvent:
    raw_pax = payload.get("passenger_count")
    raw_vendor = payload.get("vendor_id")
    return ParsedTripEvent(
        event_id=str(payload["event_id"]),
        event_time=parse_event_time(str(payload["event_time"])),
        kafka_partition=kafka_partition,
        kafka_offset=kafka_offset,
        vendor_id=int(raw_vendor) if raw_vendor is not None else None,
        pickup_location_id=int(payload["pickup_location_id"]),
        dropoff_location_id=int(payload["dropoff_location_id"]),
        payment_type_id=int(payload["payment_type_id"]),
        passenger_count=int(raw_pax) if raw_pax is not None else None,
        trip_distance=Decimal(str(payload["trip_distance"])).quantize(Decimal("0.01")),
        fare_amount=Decimal(str(payload["fare_amount"])).quantize(Decimal("0.01")),
        tip_amount=Decimal(str(payload["tip_amount"])).quantize(Decimal("0.01")),
        total_amount=Decimal(str(payload["total_amount"])).quantize(Decimal("0.01")),
    )


def compute_sliding_windows(
    event_time: datetime,
    window_size_seconds: int,
    window_slide_seconds: int,
) -> list[tuple[datetime, datetime]]:
    """Return all half-open [window_start, window_end) intervals containing event_time."""
    epoch = event_time.astimezone(timezone.utc).timestamp()
    floor_epoch = math.floor(epoch)

    max_k = floor_epoch // window_slide_seconds
    min_k = math.floor(epoch - window_size_seconds) // window_slide_seconds + 1

    windows: list[tuple[datetime, datetime]] = []
    for k in range(min_k, max_k + 1):
        start_sec = k * window_slide_seconds
        end_sec = start_sec + window_size_seconds
        windows.append(
            (
                datetime.fromtimestamp(start_sec, tz=timezone.utc),
                datetime.fromtimestamp(end_sec, tz=timezone.utc),
            )
        )
    return windows


class WatermarkTracker:
    """Tracks event-time progress and classifies out-of-order arrivals."""

    def __init__(self, watermark_delay_seconds: int) -> None:
        if watermark_delay_seconds < 0:
            raise ValueError("watermark_delay_seconds must be >= 0")
        self.watermark_delay = timedelta(seconds=watermark_delay_seconds)
        self.max_event_time: datetime | None = None

    @property
    def current_watermark(self) -> datetime | None:
        if self.max_event_time is None:
            return None
        return self.max_event_time - self.watermark_delay

    def evaluate(self, event: ParsedTripEvent) -> EvaluatedEvent:
        if self.max_event_time is None:
            self.max_event_time = event.event_time
            return EvaluatedEvent(
                event=event,
                is_late=False,
                lateness_seconds=Decimal("0.00"),
                within_watermark=True,
            )

        if event.event_time >= self.max_event_time:
            self.max_event_time = event.event_time
            return EvaluatedEvent(
                event=event,
                is_late=False,
                lateness_seconds=Decimal("0.00"),
                within_watermark=True,
            )

        lateness = (self.max_event_time - event.event_time).total_seconds()
        watermark = self.max_event_time - self.watermark_delay
        within_wm = event.event_time >= watermark
        return EvaluatedEvent(
            event=event,
            is_late=True,
            lateness_seconds=Decimal(f"{lateness:.2f}"),
            within_watermark=within_wm,
        )


def aggregate_window_deltas(
    evaluated_events: list[EvaluatedEvent],
    window_size_seconds: int,
    window_slide_seconds: int,
) -> list[WindowDelta]:
    """Fold newly inserted, within-watermark events into per-zone window deltas."""
    buckets: dict[tuple[int, datetime, datetime], WindowDelta] = {}

    for item in evaluated_events:
        if not item.within_watermark:
            continue

        ev = item.event
        passengers = ev.passenger_count if ev.passenger_count and ev.passenger_count > 0 else 0
        windows = compute_sliding_windows(
            ev.event_time,
            window_size_seconds=window_size_seconds,
            window_slide_seconds=window_slide_seconds,
        )
        for win_start, win_end in windows:
            key = (ev.pickup_location_id, win_start, win_end)
            delta = buckets.get(key)
            if delta is None:
                delta = WindowDelta(
                    pickup_location_id=ev.pickup_location_id,
                    window_start=win_start,
                    window_end=win_end,
                )
                buckets[key] = delta

            delta.trip_count += 1
            delta.total_passengers += passengers
            delta.total_distance += ev.trip_distance
            delta.total_fare += ev.fare_amount
            delta.total_tip += ev.tip_amount
            delta.total_revenue += ev.total_amount
            if item.is_late:
                delta.late_event_count += 1

    return sorted(
        buckets.values(),
        key=lambda d: (d.window_start, d.pickup_location_id),
    )