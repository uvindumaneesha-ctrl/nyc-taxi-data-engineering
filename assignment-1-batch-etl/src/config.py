"""Centralized, immutable configuration loaded from environment / .env."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_DIR = Path(__file__).resolve().parent.parent
MONTH_PATTERN = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


@dataclass(frozen=True)
class Settings:
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str
    taxi_months: tuple[str, ...]
    data_dir: Path
    logs_dir: Path
    batch_size: int
    log_level: str
    alert_webhook_url: str | None

    def db_conn_kwargs(self) -> dict[str, str | int]:
        """Connection args for psycopg.connect() without manual URI escaping."""
        return {
            "host": self.db_host,
            "port": self.db_port,
            "dbname": self.db_name,
            "user": self.db_user,
            "password": self.db_password,
        }

    def safe_summary(self) -> dict[str, object]:
        """Log-safe config snapshot (explicitly omits db_password)."""
        return {
            "db_host": self.db_host,
            "db_port": self.db_port,
            "db_name": self.db_name,
            "db_user": self.db_user,
            "taxi_months": list(self.taxi_months),
            "batch_size": self.batch_size,
            "log_level": self.log_level,
            "webhook_configured": bool(self.alert_webhook_url),
        }


def load_settings() -> Settings:
    # override=False lets shell/CI/Docker env vars take priority over .env
    load_dotenv(PROJECT_DIR / ".env", override=False)

    raw_months = os.getenv("TAXI_MONTHS", "2023-01 2023-02")
    months = tuple(m for m in re.split(r"[\s,]+", raw_months.strip()) if m)
    if not months:
        raise ValueError("TAXI_MONTHS must specify at least one YYYY-MM month.")
    for month in months:
        if not MONTH_PATTERN.match(month):
            raise ValueError(f"Invalid month format in TAXI_MONTHS: {month!r} (expected YYYY-MM)")

    batch_size = int(os.getenv("ETL_BATCH_SIZE", "100000"))
    if batch_size <= 0:
        raise ValueError(f"ETL_BATCH_SIZE must be > 0, got {batch_size}")

    webhook = os.getenv("ALERT_WEBHOOK_URL", "").strip() or None

    return Settings(
        db_host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        db_port=int(os.getenv("POSTGRES_PORT", "5432")),
        db_name=os.getenv("POSTGRES_DB", "nyc_taxi"),
        db_user=os.getenv("POSTGRES_USER", "taxi_user"),
        db_password=os.getenv("POSTGRES_PASSWORD", "taxi_pass_local"),
        taxi_months=months,
        data_dir=PROJECT_DIR / "data",
        logs_dir=PROJECT_DIR / "logs",
        batch_size=batch_size,
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        alert_webhook_url=webhook,
    )