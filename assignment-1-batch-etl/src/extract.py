"""Pure extraction layer for NYC Yellow Taxi Parquet files and zone lookup CSV."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq


def extract_zones(zones_path: Path) -> pd.DataFrame:
    """Read the raw TLC taxi zone lookup CSV."""
    if not zones_path.exists():
        raise FileNotFoundError(f"Zone lookup CSV not found: {zones_path}")
    return pd.read_csv(zones_path)


def get_parquet_row_count(parquet_path: Path) -> int:
    """Read row count from Parquet metadata without loading data into memory."""
    if not parquet_path.exists():
        raise FileNotFoundError(f"Parquet file not found: {parquet_path}")
    return int(pq.ParquetFile(parquet_path).metadata.num_rows)


def iter_trip_batches(parquet_path: Path, batch_size: int) -> Iterator[pd.DataFrame]:
    """Yield raw trip DataFrames in bounded chunks using PyArrow streaming."""
    if not parquet_path.exists():
        raise FileNotFoundError(f"Parquet file not found: {parquet_path}")
    if batch_size <= 0:
        raise ValueError(f"batch_size must be > 0, got {batch_size}")

    parquet_file = pq.ParquetFile(parquet_path)
    for record_batch in parquet_file.iter_batches(batch_size=batch_size):
        yield record_batch.to_pandas()