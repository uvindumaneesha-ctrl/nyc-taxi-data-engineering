"""Task 2: Rate-controlled Kafka Stream Producer with out-of-order simulation."""

from __future__ import annotations

import argparse
import json
import logging
import random
import signal
import sys
import time
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from confluent_kafka import KafkaError, KafkaException, Message, Producer

from src.config import StreamingSettings, load_settings
from src.metrics import ProducerMetrics, create_producer_metrics, start_metrics_endpoint

logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","message":"%(message)s"}',
    datefmt="%Y-%m-%dT%H:%M:%S%z",
)
logger = logging.getLogger("taxi_stream_producer")


class GracefulShutdown:
    """Tracks SIGINT/SIGTERM so buffered Kafka messages flush cleanly before exit."""

    def __init__(self) -> None:
        self.requested = False
        signal.signal(signal.SIGINT, self._handle)
        signal.signal(signal.SIGTERM, self._handle)

    def _handle(self, signum: int, _frame: Any) -> None:
        logger.info("Shutdown signal received (%s); flushing producer buffer...", signum)
        self.requested = True


def _safe_int(value: Any, default: int | None = None) -> int | None:
    if value is None:
        return default
    try:
        if value != value:  # NaN check
            return default
        return int(round(float(value)))
    except (TypeError, ValueError):
        return default


def _safe_float(value: Any, default: float = 0.0) -> float:
    if value is None:
        return default
    try:
        num = float(value)
        return default if num != num else round(num, 2)
    except (TypeError, ValueError):
        return default


def iter_normalized_trips(parquet_path: Path, batch_size: int = 10_000) -> Iterator[tuple[int, dict[str, Any]]]:
    """Stream raw Parquet rows as lowercased dictionaries without loading entire file."""
    if not parquet_path.exists():
        raise FileNotFoundError(f"Source Parquet file not found: {parquet_path}")

    parquet_file = pq.ParquetFile(parquet_path)
    row_index = 0
    for record_batch in parquet_file.iter_batches(batch_size=batch_size):
        for raw_row in record_batch.to_pylist():
            row_index += 1
            normalized = {str(k).strip().lower(): v for k, v in raw_row.items()}
            yield row_index, normalized


def build_event_payload(
    source_name: str,
    row_index: int,
    row: dict[str, Any],
    rng: random.Random,
    out_of_order_rate: float,
    max_late_seconds: int,
) -> tuple[str, dict[str, Any], bool]:
    """Convert one trip record into a streaming JSON event with optional late jitter."""
    now_utc = datetime.now(timezone.utc)
    is_late = False
    jitter_seconds = 0.0

    if max_late_seconds > 0 and rng.random() < out_of_order_rate:
        is_late = True
        jitter_seconds = round(rng.uniform(5.0, float(max_late_seconds)), 2)

    event_time = now_utc - timedelta(seconds=jitter_seconds)

    pickup_zone = _safe_int(row.get("pulocationid"), default=-1)
    if pickup_zone is None or pickup_zone < -1:
        pickup_zone = -1

    dropoff_zone = _safe_int(row.get("dolocationid"), default=-1)
    if dropoff_zone is None or dropoff_zone < -1:
        dropoff_zone = -1

    payment_type = _safe_int(row.get("payment_type"), default=0)
    if payment_type is None or payment_type not in {0, 1, 2, 3, 4, 5, 6}:
        payment_type = 0

    distance = max(0.0, _safe_float(row.get("trip_distance"), default=0.0))
    historical_pu = row.get("tpep_pickup_datetime")
    historical_iso = (
        historical_pu.isoformat() if hasattr(historical_pu, "isoformat") else str(historical_pu)
    )

    event_id = f"{source_name}:{row_index}"
    payload = {
        "event_id": event_id,
        "event_time": event_time.isoformat(),
        "produced_at": now_utc.isoformat(),
        "historical_pickup_time": historical_iso,
        "simulated_out_of_order": is_late,
        "simulated_jitter_seconds": jitter_seconds,
        "vendor_id": _safe_int(row.get("vendorid"), default=None),
        "pickup_location_id": pickup_zone,
        "dropoff_location_id": dropoff_zone,
        "payment_type_id": payment_type,
        "passenger_count": _safe_int(row.get("passenger_count"), default=None),
        "trip_distance": distance,
        "fare_amount": _safe_float(row.get("fare_amount"), default=0.0),
        "tip_amount": _safe_float(row.get("tip_amount"), default=0.0),
        "total_amount": _safe_float(row.get("total_amount"), default=0.0),
    }
    return str(pickup_zone), payload, is_late


def run_producer(
    settings: StreamingSettings,
    events_per_sec: float,
    max_events: int,
    out_of_order_rate: float,
) -> None:
    shutdown = GracefulShutdown()
    metrics: ProducerMetrics = create_producer_metrics()
    metrics.target_rate_eps.set(events_per_sec)
    start_metrics_endpoint(settings.producer_metrics_port)
    logger.info(
        "Prometheus producer metrics listening on http://0.0.0.0:%d/metrics",
        settings.producer_metrics_port,
    )

    producer_conf = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": "nyc-taxi-stream-producer",
        "acks": "all",
        "enable.idempotence": True,
        "retries": 5,
        "linger.ms": 20,
        "compression.type": "lz4",
    }
    producer = Producer(producer_conf)

    delivered_count = 0
    failed_count = 0

    def on_delivery(err: KafkaError | None, _msg: Message, sent_at: float) -> None:
        nonlocal delivered_count, failed_count
        metrics.delivery_latency_seconds.observe(max(0.0, time.perf_counter() - sent_at))
        if err is not None:
            failed_count += 1
            metrics.events_published.labels(status="failed").inc()
            logger.error("Kafka delivery failed: %s", err)
        else:
            delivered_count += 1
            metrics.events_published.labels(status="delivered").inc()

    rng = random.Random(42)
    source_name = settings.source_parquet_path.name
    interval_sec = 1.0 / events_per_sec
    next_deadline = time.perf_counter()
    emitted = 0
    ooo_emitted = 0
    started_at = time.perf_counter()
    last_report_at = started_at

    logger.info(
        "Starting stream producer -> topic=%s rate=%.1f eps ooo_rate=%.2f max_events=%s",
        settings.kafka_topic,
        events_per_sec,
        out_of_order_rate,
        max_events if max_events > 0 else "unlimited",
    )

    try:
        while not shutdown.requested:
            for row_index, row in iter_normalized_trips(settings.source_parquet_path):
                if shutdown.requested:
                    break
                if max_events > 0 and emitted >= max_events:
                    shutdown.requested = True
                    break

                partition_key, payload, is_late = build_event_payload(
                    source_name=source_name,
                    row_index=row_index,
                    row=row,
                    rng=rng,
                    out_of_order_rate=out_of_order_rate,
                    max_late_seconds=settings.producer_max_late_seconds,
                )
                encoded_value = json.dumps(payload).encode("utf-8")
                encoded_key = partition_key.encode("utf-8")
                sent_at = time.perf_counter()

                while not shutdown.requested:
                    try:
                        producer.produce(
                            topic=settings.kafka_topic,
                            key=encoded_key,
                            value=encoded_value,
                            on_delivery=lambda err, msg, t=sent_at: on_delivery(err, msg, t),
                        )
                        break
                    except BufferError:
                        # Local librdkafka queue full -> poll and back off briefly
                        producer.poll(0.05)

                producer.poll(0)
                emitted += 1
                if is_late:
                    ooo_emitted += 1
                    metrics.out_of_order_events.inc()

                now = time.perf_counter()
                if now - last_report_at >= 10.0:
                    elapsed = now - started_at
                    actual_eps = emitted / elapsed if elapsed > 0 else 0.0
                    logger.info(
                        "Progress: emitted=%d delivered=%d failed=%d out_of_order=%d actual_rate=%.2f eps",
                        emitted,
                        delivered_count,
                        failed_count,
                        ooo_emitted,
                        actual_eps,
                    )
                    last_report_at = now

                next_deadline += interval_sec
                sleep_for = next_deadline - time.perf_counter()
                if sleep_for > 0:
                    time.sleep(sleep_for)
                else:
                    # Reset deadline if system stalled so we don't burst to catch up
                    next_deadline = time.perf_counter()

            if max_events > 0 and emitted >= max_events:
                break
    except KafkaException as exc:
        logger.exception("Fatal Kafka producer error: %s", exc)
        raise
    finally:
        remaining = producer.flush(timeout=10.0)
        total_elapsed = max(0.001, time.perf_counter() - started_at)
        logger.info(
            "Producer stopped: emitted=%d delivered=%d failed=%d unflushed=%d avg_rate=%.2f eps",
            emitted,
            delivered_count,
            failed_count,
            remaining,
            emitted / total_elapsed,
        )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="NYC Yellow Taxi Kafka Stream Producer")
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="Target events per second (Task 2 specifies 10-50; defaults to .env).",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Stop after N events (0 = continuous stream until Ctrl+C).",
    )
    parser.add_argument(
        "--out-of-order-rate",
        type=float,
        default=None,
        help="Fraction [0.0..1.0] of events emitted with backward event-time jitter.",
    )
    return parser.parse_args()


def main() -> None:
    settings = load_settings()
    args = _parse_args()

    rate = args.rate if args.rate is not None else settings.producer_events_per_sec
    if not (10.0 <= rate <= 50.0):
        logger.warning(
            "Configured rate %.1f eps is outside the 10-50 eps guideline in Task 2.", rate
        )

    max_events = args.max_events if args.max_events is not None else settings.producer_max_events
    ooo_rate = (
        args.out_of_order_rate
        if args.out_of_order_rate is not None
        else settings.producer_out_of_order_rate
    )

    run_producer(
        settings=settings,
        events_per_sec=rate,
        max_events=max_events,
        out_of_order_rate=ooo_rate,
    )


if __name__ == "__main__":
    main()