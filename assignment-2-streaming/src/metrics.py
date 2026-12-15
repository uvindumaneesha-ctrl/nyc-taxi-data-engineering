"""Prometheus metrics definitions for the streaming producer and consumer."""

from __future__ import annotations

from dataclasses import dataclass

from prometheus_client import Counter, Gauge, Histogram, start_http_server


@dataclass(frozen=True)
class ProducerMetrics:
    events_published: Counter
    out_of_order_events: Counter
    target_rate_eps: Gauge
    delivery_latency_seconds: Histogram


@dataclass(frozen=True)
class ConsumerMetrics:
    events_consumed: Counter
    late_events: Counter
    windows_upserted: Counter
    db_flush_errors: Counter
    in_flight_records: Gauge
    paused_partitions: Gauge
    watermark_epoch_seconds: Gauge
    db_flush_latency_seconds: Histogram


def start_metrics_endpoint(port: int) -> None:
    """Expose /metrics on 0.0.0.0 so Dockerized Prometheus can scrape host processes."""
    start_http_server(port=port, addr="0.0.0.0")


def create_producer_metrics() -> ProducerMetrics:
    return ProducerMetrics(
        events_published=Counter(
            "taxi_producer_events_published_total",
            "Total taxi events handled by Kafka producer callbacks",
            labelnames=["status"],
        ),
        out_of_order_events=Counter(
            "taxi_producer_out_of_order_events_total",
            "Total simulated out-of-order events injected by producer",
        ),
        target_rate_eps=Gauge(
            "taxi_producer_target_rate_eps",
            "Configured target emission rate in events per second",
        ),
        delivery_latency_seconds=Histogram(
            "taxi_producer_delivery_latency_seconds",
            "End-to-end broker acknowledgment latency for produced events",
            buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
        ),
    )


def create_consumer_metrics() -> ConsumerMetrics:
    return ConsumerMetrics(
        events_consumed=Counter(
            "taxi_consumer_events_consumed_total",
            "Total taxi events processed and committed by streaming consumer",
        ),
        late_events=Counter(
            "taxi_consumer_late_events_total",
            "Total out-of-order/late events observed relative to event-time watermark",
            labelnames=["disposition"],  # within_watermark | beyond_watermark
        ),
        windows_upserted=Counter(
            "taxi_consumer_windows_upserted_total",
            "Total sliding-window zone rows upserted into TimescaleDB",
        ),
        db_flush_errors=Counter(
            "taxi_consumer_db_flush_errors_total",
            "Total transient database flush failures triggering backpressure",
        ),
        in_flight_records=Gauge(
            "taxi_consumer_in_flight_records",
            "Current buffered records awaiting TimescaleDB flush",
        ),
        paused_partitions=Gauge(
            "taxi_consumer_paused_partitions",
            "Number of Kafka partitions currently paused due to backpressure",
        ),
        watermark_epoch_seconds=Gauge(
            "taxi_consumer_watermark_epoch_seconds",
            "Current event-time watermark expressed as Unix epoch seconds",
        ),
        db_flush_latency_seconds=Histogram(
            "taxi_consumer_db_flush_latency_seconds",
            "Latency of transactional batch insert + window upsert into TimescaleDB",
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
        ),
    )