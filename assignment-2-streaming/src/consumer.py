"""Task 3: Backpressure-aware Kafka Consumer with sliding-window upserts."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from datetime import datetime, timezone
from typing import Any

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition
from psycopg import OperationalError

from src.config import StreamingSettings, load_settings
from src.metrics import ConsumerMetrics, create_consumer_metrics, start_metrics_endpoint
from src.window_state import (
    EvaluatedEvent,
    ParsedTripEvent,
    WatermarkTracker,
    WindowDelta,
    aggregate_window_deltas,
    parse_kafka_payload,
)

logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","message":"%(message)s"}',
    datefmt="%Y-%m-%dT%H:%M:%S%z",
)
logger = logging.getLogger("taxi_stream_consumer")

INSERT_RAW_EVENT_SQL = """
INSERT INTO raw_taxi_events (
    event_id, event_time, kafka_partition, kafka_offset,
    is_late_event, lateness_seconds, vendor_id,
    pickup_location_id, dropoff_location_id, payment_type_id,
    passenger_count, trip_distance, fare_amount, tip_amount, total_amount
)
VALUES (
    %(event_id)s, %(event_time)s, %(kafka_partition)s, %(kafka_offset)s,
    %(is_late_event)s, %(lateness_seconds)s, %(vendor_id)s,
    %(pickup_location_id)s, %(dropoff_location_id)s, %(payment_type_id)s,
    %(passenger_count)s, %(trip_distance)s, %(fare_amount)s, %(tip_amount)s, %(total_amount)s
)
ON CONFLICT (event_id, event_time) DO NOTHING
RETURNING event_id;
"""

UPSERT_WINDOW_SQL = """
INSERT INTO agg_zone_sliding_windows (
    pickup_location_id, window_start, window_end,
    trip_count, total_passengers, total_distance,
    total_fare, total_tip, total_revenue,
    avg_fare_per_mile, late_event_count, watermark_time, updated_at
)
VALUES (
    %(pickup_location_id)s, %(window_start)s, %(window_end)s,
    %(trip_count)s, %(total_passengers)s, %(total_distance)s,
    %(total_fare)s, %(total_tip)s, %(total_revenue)s,
    CASE
        WHEN %(total_distance)s > 0
        THEN ROUND(%(total_fare)s / %(total_distance)s, 2)
        ELSE NULL
    END,
    %(late_event_count)s, %(watermark_time)s, NOW()
)
ON CONFLICT (pickup_location_id, window_start, window_end) DO UPDATE SET
    trip_count        = agg_zone_sliding_windows.trip_count + EXCLUDED.trip_count,
    total_passengers  = agg_zone_sliding_windows.total_passengers + EXCLUDED.total_passengers,
    total_distance    = agg_zone_sliding_windows.total_distance + EXCLUDED.total_distance,
    total_fare        = agg_zone_sliding_windows.total_fare + EXCLUDED.total_fare,
    total_tip         = agg_zone_sliding_windows.total_tip + EXCLUDED.total_tip,
    total_revenue     = agg_zone_sliding_windows.total_revenue + EXCLUDED.total_revenue,
    avg_fare_per_mile = CASE
        WHEN (agg_zone_sliding_windows.total_distance + EXCLUDED.total_distance) > 0
        THEN ROUND(
            (agg_zone_sliding_windows.total_fare + EXCLUDED.total_fare)
            / (agg_zone_sliding_windows.total_distance + EXCLUDED.total_distance),
            2
        )
        ELSE NULL
    END,
    late_event_count  = agg_zone_sliding_windows.late_event_count + EXCLUDED.late_event_count,
    watermark_time    = GREATEST(agg_zone_sliding_windows.watermark_time, EXCLUDED.watermark_time),
    updated_at        = NOW();
"""


class GracefulShutdown:
    def __init__(self) -> None:
        self.requested = False
        signal.signal(signal.SIGINT, self._handle)
        signal.signal(signal.SIGTERM, self._handle)

    def _handle(self, signum: int, _frame: Any) -> None:
        logger.info("Shutdown signal received (%s); flushing buffered events...", signum)
        self.requested = True


def _persist_batch(
    conn: psycopg.Connection[Any],
    evaluated_batch: list[EvaluatedEvent],
    watermark_time: datetime,
    window_size_seconds: int,
    window_slide_seconds: int,
) -> tuple[int, int]:
    """Write raw events and sliding-window upserts in a single ACID transaction.

    Only event_ids actually inserted into raw_taxi_events (via RETURNING event_id)
    contribute to sliding-window deltas, preventing double-counting if Kafka
    redelivers uncommitted offsets after a consumer restart.
    """
    inserted_ids: set[str] = set()

    with conn.transaction():
        with conn.cursor() as cur:
            for item in evaluated_batch:
                ev = item.event
                cur.execute(
                    INSERT_RAW_EVENT_SQL,
                    {
                        "event_id": ev.event_id,
                        "event_time": ev.event_time,
                        "kafka_partition": ev.kafka_partition,
                        "kafka_offset": ev.kafka_offset,
                        "is_late_event": item.is_late,
                        "lateness_seconds": item.lateness_seconds,
                        "vendor_id": ev.vendor_id,
                        "pickup_location_id": ev.pickup_location_id,
                        "dropoff_location_id": ev.dropoff_location_id,
                        "payment_type_id": ev.payment_type_id,
                        "passenger_count": ev.passenger_count,
                        "trip_distance": ev.trip_distance,
                        "fare_amount": ev.fare_amount,
                        "tip_amount": ev.tip_amount,
                        "total_amount": ev.total_amount,
                    },
                )
                returned = cur.fetchone()
                if returned is not None:
                    inserted_ids.add(str(returned[0]))

            fresh_events = [
                item for item in evaluated_batch if item.event.event_id in inserted_ids
            ]
            deltas: list[WindowDelta] = aggregate_window_deltas(
                fresh_events,
                window_size_seconds=window_size_seconds,
                window_slide_seconds=window_slide_seconds,
            )

            if deltas:
                cur.executemany(
                    UPSERT_WINDOW_SQL,
                    [
                        {
                            "pickup_location_id": d.pickup_location_id,
                            "window_start": d.window_start,
                            "window_end": d.window_end,
                            "trip_count": d.trip_count,
                            "total_passengers": d.total_passengers,
                            "total_distance": d.total_distance,
                            "total_fare": d.total_fare,
                            "total_tip": d.total_tip,
                            "total_revenue": d.total_revenue,
                            "late_event_count": d.late_event_count,
                            "watermark_time": watermark_time,
                        }
                        for d in deltas
                    ],
                )

    return len(inserted_ids), len(deltas)


def run_consumer(
    settings: StreamingSettings,
    flush_batch_size: int = 100,
    flush_interval_sec: float = 1.0,
) -> None:
    shutdown = GracefulShutdown()
    metrics: ConsumerMetrics = create_consumer_metrics()
    start_metrics_endpoint(settings.consumer_metrics_port)
    logger.info(
        "Prometheus consumer metrics listening on http://0.0.0.0:%d/metrics",
        settings.consumer_metrics_port,
    )

    paused_partitions: list[TopicPartition] = []

    def on_assign(_c: Consumer, partitions: list[TopicPartition]) -> None:
        logger.info(
            "Assigned partitions: %s",
            [(p.topic, p.partition) for p in partitions],
        )

    def on_revoke(_c: Consumer, partitions: list[TopicPartition]) -> None:
        nonlocal paused_partitions
        paused_partitions = []
        metrics.paused_partitions.set(0)
        logger.info(
            "Revoked partitions: %s",
            [(p.topic, p.partition) for p in partitions],
        )

    consumer_conf = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.consumer_group_id,
        "client.id": "nyc-taxi-stream-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 30000,
    }
    consumer = Consumer(consumer_conf)
    consumer.subscribe([settings.kafka_topic], on_assign=on_assign, on_revoke=on_revoke)

    tracker = WatermarkTracker(watermark_delay_seconds=settings.watermark_delay_seconds)
    buffer: list[EvaluatedEvent] = []
    last_flush_at = time.perf_counter()
    last_report_at = last_flush_at
    total_committed_events = 0
    total_upserted_windows = 0
    backoff_sec = 0.5

    conn: psycopg.Connection[Any] | None = None

    def get_db_conn() -> psycopg.Connection[Any]:
        nonlocal conn
        if conn is None or conn.closed:
            conn = psycopg.connect(**settings.timescale_conn_kwargs())
        return conn

    def pause_if_needed() -> None:
        nonlocal paused_partitions
        if not paused_partitions:
            assignment = consumer.assignment()
            if assignment:
                consumer.pause(assignment)
                paused_partitions = list(assignment)
                metrics.paused_partitions.set(len(paused_partitions))
                logger.warning(
                    "Backpressure engaged: paused %d partitions (in_flight=%d)",
                    len(paused_partitions),
                    len(buffer),
                )

    def resume_if_paused() -> None:
        nonlocal paused_partitions
        if paused_partitions and len(buffer) < (settings.max_in_flight_records // 2):
            consumer.resume(paused_partitions)
            logger.info(
                "Backpressure cleared: resumed %d partitions", len(paused_partitions)
            )
            paused_partitions = []
            metrics.paused_partitions.set(0)

    def try_flush() -> bool:
        nonlocal buffer, last_flush_at, total_committed_events, total_upserted_windows, backoff_sec, conn
        if not buffer:
            return True

        wm = tracker.current_watermark or datetime.now(timezone.utc)
        started = time.perf_counter()
        try:
            db = get_db_conn()
            raw_inserted, win_upserted = _persist_batch(
                conn=db,
                evaluated_batch=buffer,
                watermark_time=wm,
                window_size_seconds=settings.window_size_seconds,
                window_slide_seconds=settings.window_slide_seconds,
            )
            consumer.commit(asynchronous=False)
        except (OperationalError, psycopg.Error) as exc:
            metrics.db_flush_errors.inc()
            logger.error(
                "TimescaleDB flush failed (buffered=%d, backoff=%.1fs): %s",
                len(buffer),
                backoff_sec,
                exc,
            )
            if conn is not None and not conn.closed:
                try:
                    conn.close()
                except Exception:
                    pass
            conn = None
            pause_if_needed()
            time.sleep(backoff_sec)
            backoff_sec = min(backoff_sec * 2.0, 5.0)
            return False

        elapsed = max(0.0, time.perf_counter() - started)
        metrics.db_flush_latency_seconds.observe(elapsed)
        metrics.events_consumed.inc(len(buffer))
        metrics.windows_upserted.inc(win_upserted)

        total_committed_events += len(buffer)
        total_upserted_windows += win_upserted
        buffer = []
        metrics.in_flight_records.set(0)
        last_flush_at = time.perf_counter()
        backoff_sec = 0.5
        resume_if_paused()
        return True

    logger.info(
        "Consumer started -> topic=%s group=%s window=%ds/%ds watermark_delay=%ds",
        settings.kafka_topic,
        settings.consumer_group_id,
        settings.window_size_seconds,
        settings.window_slide_seconds,
        settings.watermark_delay_seconds,
    )

    try:
        while not shutdown.requested:
            # Even when paused, poll() keeps consumer group heartbeats alive
            msg: Message | None = consumer.poll(timeout=0.25)

            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("Kafka consumer error: %s", msg.error())
                else:
                    raw_bytes = msg.value()
                    if raw_bytes is not None:
                        try:
                            payload = json.loads(raw_bytes.decode("utf-8"))
                            parsed: ParsedTripEvent = parse_kafka_payload(
                                payload,
                                kafka_partition=msg.partition(),
                                kafka_offset=msg.offset(),
                            )
                            evaluated = tracker.evaluate(parsed)
                            if evaluated.is_late:
                                disp = (
                                    "within_watermark"
                                    if evaluated.within_watermark
                                    else "beyond_watermark"
                                )
                                metrics.late_events.labels(disposition=disp).inc()

                            if tracker.current_watermark is not None:
                                metrics.watermark_epoch_seconds.set(
                                    tracker.current_watermark.timestamp()
                                )

                            buffer.append(evaluated)
                            metrics.in_flight_records.set(len(buffer))
                        except (KeyError, ValueError, json.JSONDecodeError) as exc:
                            logger.error(
                                "Skipping malformed event at partition=%d offset=%d: %s",
                                msg.partition(),
                                msg.offset(),
                                exc,
                            )

            if len(buffer) >= settings.max_in_flight_records:
                pause_if_needed()

            now = time.perf_counter()
            if buffer and (
                len(buffer) >= flush_batch_size or (now - last_flush_at) >= flush_interval_sec
            ):
                try_flush()

            if now - last_report_at >= 10.0:
                logger.info(
                    "Consumer progress: committed_events=%d window_upserts=%d in_flight=%d paused=%d",
                    total_committed_events,
                    total_upserted_windows,
                    len(buffer),
                    len(paused_partitions),
                )
                last_report_at = now
    except KafkaException as exc:
        logger.exception("Fatal Kafka consumer error: %s", exc)
        raise
    finally:
        if buffer:
            try_flush()
        consumer.close()
        if conn is not None and not conn.closed:
            conn.close()
        logger.info(
            "Consumer stopped cleanly: total_committed_events=%d total_upserted_windows=%d",
            total_committed_events,
            total_upserted_windows,
        )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="NYC Yellow Taxi Kafka Streaming Consumer")
    parser.add_argument(
        "--flush-batch-size",
        type=int,
        default=100,
        help="Flush to TimescaleDB after N buffered events (default: 100).",
    )
    parser.add_argument(
        "--flush-interval",
        type=float,
        default=1.0,
        help="Max seconds between TimescaleDB flushes (default: 1.0).",
    )
    return parser.parse_args()


def main() -> None:
    settings = load_settings()
    args = _parse_args()
    run_consumer(
        settings=settings,
        flush_batch_size=args.flush_batch_size,
        flush_interval_sec=args.flush_interval,
    )


if __name__ == "__main__":
    main()