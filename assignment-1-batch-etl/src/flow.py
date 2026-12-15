"""Prefect 3 batch ETL flow for NYC Yellow Taxi data (Tasks 3 & 4)."""

from __future__ import annotations

import argparse
import json
import time
import urllib.request
from datetime import datetime, timezone
from typing import Any

from prefect import flow, get_run_logger, task

from src.config import load_settings
from src.extract import extract_zones, get_parquet_row_count, iter_trip_batches
from src.load import analyze_warehouse, replace_month_facts, upsert_locations
from src.logger import get_logger
from src.transform import TransformStats, transform_trip_batch, transform_zones


def notify_on_failure(flow_obj: Any, flow_run: Any, state: Any) -> None:
    """Prefect on_failure hook: log structured alert and POST to webhook if set."""
    settings = load_settings()
    app_log = get_logger(
        "nyc_taxi_etl",
        log_file=settings.logs_dir / "etl_pipeline.log",
        level=settings.log_level,
    )

    alert_payload = {
        "event": "pipeline_failure",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "flow_name": getattr(flow_obj, "name", "unknown"),
        "flow_run_id": str(getattr(flow_run, "id", "unknown")),
        "flow_run_name": getattr(flow_run, "name", "unknown"),
        "state": getattr(state, "name", "Failed"),
        "message": str(getattr(state, "message", "")),
    }
    app_log.error("pipeline_failed_alert", extra={"context": alert_payload})

    if not settings.alert_webhook_url:
        return

    try:
        req = urllib.request.Request(
            settings.alert_webhook_url,
            data=json.dumps(alert_payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            app_log.info(
                "failure_webhook_sent",
                extra={"context": {"status_code": resp.status}},
            )
    except Exception:
        # Never mask the underlying pipeline failure if webhook delivery fails
        app_log.exception("failure_webhook_delivery_error")


@task(name="load-dim-location", retries=2, retry_delay_seconds=5)
def load_locations_task() -> dict[str, object]:
    """Extract, clean, and upsert taxi_zone_lookup.csv into dim_location."""
    settings = load_settings()
    app_log = get_logger(
        "nyc_taxi_etl",
        log_file=settings.logs_dir / "etl_pipeline.log",
        level=settings.log_level,
    )
    prefect_log = get_run_logger()
    zones_path = settings.data_dir / "taxi_zone_lookup.csv"

    started = time.perf_counter()
    raw_zones = extract_zones(zones_path)
    clean_zones = transform_zones(raw_zones)
    loaded = upsert_locations(settings, clean_zones)
    duration_sec = round(time.perf_counter() - started, 2)

    valid_ids = [int(x) for x in clean_zones["location_id"].tolist()]
    summary = {
        "rows_in": len(raw_zones),
        "rows_loaded": loaded,
        "duration_sec": duration_sec,
    }
    app_log.info("dim_location_loaded", extra={"context": summary})
    prefect_log.info("Loaded %d locations in %.2fs", loaded, duration_sec)
    return {"summary": summary, "valid_location_ids": valid_ids}


@task(name="etl-month", retries=2, retry_delay_seconds=5)
def process_month_task(
    source_month: str,
    valid_location_ids: list[int],
) -> dict[str, object]:
    """Stream, clean, and atomically load one monthly Parquet file."""
    settings = load_settings()
    app_log = get_logger(
        "nyc_taxi_etl",
        log_file=settings.logs_dir / "etl_pipeline.log",
        level=settings.log_level,
    )
    prefect_log = get_run_logger()

    parquet_path = settings.data_dir / f"yellow_tripdata_{source_month}.parquet"
    source_rows = get_parquet_row_count(parquet_path)
    valid_zone_set = set(valid_location_ids)
    total_stats = TransformStats()
    started = time.perf_counter()

    app_log.info(
        "month_etl_started",
        extra={
            "context": {
                "source_month": source_month,
                "source_file": parquet_path.name,
                "source_rows": source_rows,
                "batch_size": settings.batch_size,
            }
        },
    )

    def transformed_batches():
        for raw_batch in iter_trip_batches(parquet_path, settings.batch_size):
            fact_df, batch_stats = transform_trip_batch(
                raw_batch,
                source_month=source_month,
                valid_location_ids=valid_zone_set,
            )
            total_stats.add(batch_stats)
            yield fact_df

    try:
        load_result = replace_month_facts(settings, source_month, transformed_batches())
    except Exception:
        app_log.exception(
            "month_etl_failed",
            extra={
                "context": {
                    "source_month": source_month,
                    "processed_before_error": total_stats.rows_in,
                }
            },
        )
        raise

    if load_result["rows_loaded"] != total_stats.rows_out:
        raise RuntimeError(
            f"Row count mismatch for {source_month}: transformed={total_stats.rows_out}, "
            f"loaded={load_result['rows_loaded']}"
        )

    duration_sec = round(time.perf_counter() - started, 2)
    summary = {
        "source_month": source_month,
        "duration_sec": duration_sec,
        **total_stats.to_dict(),
        **load_result,
    }
    app_log.info("month_etl_completed", extra={"context": summary})
    prefect_log.info(
        "Month %s complete: in=%d out=%d dropped=%d deleted_prev=%d time=%.2fs",
        source_month,
        total_stats.rows_in,
        total_stats.rows_out,
        total_stats.total_dropped,
        load_result["rows_deleted"],
        duration_sec,
    )
    return summary


@task(name="analyze-warehouse", retries=1, retry_delay_seconds=3)
def analyze_warehouse_task() -> None:
    """Update PostgreSQL table statistics after loading."""
    settings = load_settings()
    app_log = get_logger(
        "nyc_taxi_etl",
        log_file=settings.logs_dir / "etl_pipeline.log",
        level=settings.log_level,
    )
    analyze_warehouse(settings)
    app_log.info("warehouse_analyzed")


def _is_retryable(task, task_run, state) -> bool:
    try:
        state.result()
    except (FileNotFoundError, ValueError):
        return False
    except Exception:
        return True
    return False


@flow(name="nyc-taxi-batch-etl", on_failure=[notify_on_failure])
def nyc_taxi_etl_flow(months: list[str] | None = None) -> dict[str, object]:
    """Run the full NYC Yellow Taxi batch ETL pipeline."""
    settings = load_settings()
    app_log = get_logger(
        "nyc_taxi_etl",
        log_file=settings.logs_dir / "etl_pipeline.log",
        level=settings.log_level,
    )
    target_months = months if months else list(settings.taxi_months)
    pipeline_started = time.perf_counter()
    started_at = datetime.now(timezone.utc).isoformat()

    app_log.info(
        "pipeline_started",
        extra={
            "context": {
                "started_at": started_at,
                "months": target_months,
                "config": settings.safe_summary(),
            }
        },
    )

    loc_result = load_locations_task()
    valid_location_ids: list[int] = loc_result["valid_location_ids"]

    month_summaries = [
        process_month_task(month, valid_location_ids)
        for month in target_months
    ]
    analyze_warehouse_task()

    total_in = sum(int(m["rows_in"]) for m in month_summaries)
    total_loaded = sum(int(m["rows_loaded"]) for m in month_summaries)
    total_dropped = sum(int(m["total_dropped"]) for m in month_summaries)
    total_duration = round(time.perf_counter() - pipeline_started, 2)

    final_summary = {
        "started_at": started_at,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "duration_sec": total_duration,
        "months": target_months,
        "total_rows_in": total_in,
        "total_rows_loaded": total_loaded,
        "total_rows_dropped": total_dropped,
        "per_month": month_summaries,
    }
    app_log.info("pipeline_completed", extra={"context": final_summary})
    return final_summary


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run NYC Yellow Taxi batch ETL flow.")
    parser.add_argument(
        "--months",
        nargs="+",
        help="Optional override of YYYY-MM months (defaults to TAXI_MONTHS in .env).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    nyc_taxi_etl_flow(months=args.months)