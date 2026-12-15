"""Centralized, immutable configuration for Assignment 2 streaming pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_DIR = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class StreamingSettings:
    # Kafka
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_partitions: int
    kafka_replication_factor: int

    # Producer simulation (Task 2)
    producer_events_per_sec: float
    producer_out_of_order_rate: float
    producer_max_late_seconds: int
    producer_max_events: int
    source_parquet_path: Path

    # Sliding window & backpressure (Task 3)
    window_size_seconds: int
    window_slide_seconds: int
    watermark_delay_seconds: int
    consumer_group_id: str
    max_in_flight_records: int

    # TimescaleDB / PostgreSQL
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str

    # Observability (Task 4)
    producer_metrics_port: int
    consumer_metrics_port: int
    logs_dir: Path

    def timescale_conn_kwargs(self) -> dict[str, str | int]:
        return {
            "host": self.db_host,
            "port": self.db_port,
            "dbname": self.db_name,
            "user": self.db_user,
            "password": self.db_password,
        }

    def safe_summary(self) -> dict[str, object]:
        return {
            "kafka_bootstrap_servers": self.kafka_bootstrap_servers,
            "kafka_topic": self.kafka_topic,
            "producer_events_per_sec": self.producer_events_per_sec,
            "producer_out_of_order_rate": self.producer_out_of_order_rate,
            "window_size_seconds": self.window_size_seconds,
            "window_slide_seconds": self.window_slide_seconds,
            "watermark_delay_seconds": self.watermark_delay_seconds,
            "consumer_group_id": self.consumer_group_id,
            "max_in_flight_records": self.max_in_flight_records,
            "db_host": self.db_host,
            "db_port": self.db_port,
            "db_name": self.db_name,
        }


def load_settings() -> StreamingSettings:
    load_dotenv(PROJECT_DIR / ".env", override=False)

    events_per_sec = float(os.getenv("PRODUCER_EVENTS_PER_SEC", "25"))
    if events_per_sec <= 0:
        raise ValueError(f"PRODUCER_EVENTS_PER_SEC must be > 0, got {events_per_sec}")

    ooo_rate = float(os.getenv("PRODUCER_OUT_OF_ORDER_RATE", "0.10"))
    if not (0.0 <= ooo_rate <= 1.0):
        raise ValueError(f"PRODUCER_OUT_OF_ORDER_RATE must be in [0, 1], got {ooo_rate}")

    max_late_sec = int(os.getenv("PRODUCER_MAX_LATE_SECONDS", "180"))
    if max_late_sec < 0:
        raise ValueError(f"PRODUCER_MAX_LATE_SECONDS must be >= 0, got {max_late_sec}")

    window_size = int(os.getenv("WINDOW_SIZE_SECONDS", "300"))
    window_slide = int(os.getenv("WINDOW_SLIDE_SECONDS", "60"))
    watermark_delay = int(os.getenv("WATERMARK_DELAY_SECONDS", "120"))
    if window_size <= 0 or window_slide <= 0 or window_slide > window_size:
        raise ValueError(
            f"Invalid window config: size={window_size}s, slide={window_slide}s"
        )
    if watermark_delay < 0:
        raise ValueError(f"WATERMARK_DELAY_SECONDS must be >= 0, got {watermark_delay}")

    max_in_flight = int(os.getenv("MAX_IN_FLIGHT_RECORDS", "2000"))
    if max_in_flight <= 0:
        raise ValueError(f"MAX_IN_FLIGHT_RECORDS must be > 0, got {max_in_flight}")

    parquet_name = os.getenv("SOURCE_PARQUET_FILE", "yellow_tripdata_2023-01.parquet")

    return StreamingSettings(
        kafka_bootstrap_servers=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094"
        ),
        kafka_topic=os.getenv("KAFKA_TOPIC", "taxi-trips-stream"),
        kafka_partitions=int(os.getenv("KAFKA_PARTITIONS", "6")),
        kafka_replication_factor=int(os.getenv("KAFKA_REPLICATION_FACTOR", "3")),
        producer_events_per_sec=events_per_sec,
        producer_out_of_order_rate=ooo_rate,
        producer_max_late_seconds=max_late_sec,
        producer_max_events=int(os.getenv("PRODUCER_MAX_EVENTS", "0")),
        source_parquet_path=PROJECT_DIR / "data" / parquet_name,
        window_size_seconds=window_size,
        window_slide_seconds=window_slide,
        watermark_delay_seconds=watermark_delay,
        consumer_group_id=os.getenv("CONSUMER_GROUP_ID", "nyc-taxi-window-consumer"),
        max_in_flight_records=max_in_flight,
        db_host=os.getenv("TIMESCALE_HOST", "127.0.0.1"),
        db_port=int(os.getenv("TIMESCALE_PORT", "5433")),
        db_name=os.getenv("TIMESCALE_DB", "nyc_taxi_stream"),
        db_user=os.getenv("TIMESCALE_USER", "stream_user"),
        db_password=os.getenv("TIMESCALE_PASSWORD", "stream_pass_local"),
        producer_metrics_port=int(os.getenv("PRODUCER_METRICS_PORT", "8001")),
        consumer_metrics_port=int(os.getenv("CONSUMER_METRICS_PORT", "8002")),
        logs_dir=PROJECT_DIR / "logs",
    )