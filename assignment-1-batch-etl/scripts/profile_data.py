"""Profile raw NYC Yellow Taxi Parquet drops and the zone lookup CSV.

Run before finalizing schema/ETL rules to verify actual source behavior
(schema drift, null patterns, code domains, anomalies, duplicates, and
fare reconciliation) rather than relying solely on documentation.
"""

from __future__ import annotations

import re
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

DATA_DIR = Path(__file__).resolve().parent.parent / "data"


def pct(count: int, total: int) -> str:
    return f"{(count / total * 100):.2f}%" if total else "0.00%"


def resolve_col(df: pd.DataFrame, target: str) -> str | None:
    """Case-insensitive column lookup returning the file's exact raw name."""
    return {col.lower(): col for col in df.columns}.get(target.lower())


def expected_month(filename: str) -> tuple[int, int] | None:
    match = re.search(r"(\d{4})-(\d{2})", filename)
    return (int(match.group(1)), int(match.group(2))) if match else None


def profile_zones(zones_path: Path) -> set[int]:
    if not zones_path.exists():
        raise FileNotFoundError(f"Missing lookup file: {zones_path}")

    print(f"=== {zones_path.name} ===")
    zones = pd.read_csv(zones_path)
    print(f"Rows: {len(zones):,} | Columns: {list(zones.columns)}")
    print("Duplicate LocationIDs:", int(zones["LocationID"].duplicated().sum()))

    nulls = zones.isna().sum()
    print("Non-zero nulls:", nulls[nulls > 0].to_dict() if (nulls > 0).any() else "None")
    print("Sample head:\n" + zones.head(3).to_string(index=False))
    print("Sample tail:\n" + zones.tail(3).to_string(index=False))

    return set(pd.to_numeric(zones["LocationID"], errors="coerce").dropna().astype(int))


def profile_month(path: Path, valid_zones: set[int]) -> list[tuple[str, str]]:
    size_mb = path.stat().st_size / (1024 * 1024)
    pf = pq.ParquetFile(path)
    schema_pairs = [(field.name, str(field.type)) for field in pf.schema_arrow]

    print(f"\n=== {path.name} ({size_mb:.1f} MB) ===")
    print(f"Rows: {pf.metadata.num_rows:,} | Row groups: {pf.metadata.num_row_groups}")
    print("Arrow schema:")
    for name, dtype in schema_pairs:
        print(f"  - {name}: {dtype}")

    df = pd.read_parquet(path)
    total_rows = len(df)

    # 1. Missingness & co-occurrence patterns
    print("\n[1] Missingness & co-occurrence")
    null_counts = df.isna().sum()
    null_cols = null_counts[null_counts > 0].index.tolist()
    if not null_cols:
        print("  No null values found.")
    else:
        for col in null_cols:
            cnt = int(null_counts[col])
            print(f"  {col}: {cnt:,} ({pct(cnt, total_rows)})")
        if 2 <= len(null_cols) <= 10:
            print("  Top null co-occurrence patterns (True = missing):")
            patterns = df[null_cols].isna().value_counts().head(5)
            for combo, cnt in patterns.items():
                missing_fields = [c for c, is_na in zip(null_cols, combo) if is_na]
                label = ", ".join(missing_fields) if missing_fields else "<none missing>"
                print(f"    {cnt:,} ({pct(int(cnt), total_rows)}) -> [{label}]")

    # 2. Categorical code domains & lookup coverage
    print("\n[2] Code domains & zone lookup coverage")
    for target in ("VendorID", "RatecodeID", "payment_type", "store_and_fwd_flag"):
        col = resolve_col(df, target)
        if col:
            counts = df[col].value_counts(dropna=False).to_dict()
            print(f"  {col}: {counts}")

    for target in ("PULocationID", "DOLocationID"):
        col = resolve_col(df, target)
        if col:
            ids = pd.to_numeric(df[col], errors="coerce")
            missing_cnt = int(ids.isna().sum())
            unmapped_ids = sorted(set(ids.dropna().astype(int)) - valid_zones)
            print(f"  {col}: null={missing_cnt:,} | IDs missing from CSV={unmapped_ids}")

    # 3. Temporal behavior
    print("\n[3] Temporal behavior")
    pu_col = resolve_col(df, "tpep_pickup_datetime")
    do_col = resolve_col(df, "tpep_dropoff_datetime")
    if pu_col and do_col:
        pu = df[pu_col]
        do = df[do_col]
        print(f"  Timezone info on {pu_col}: {pu.dt.tz}")
        print(f"  Pickup range : {pu.min()} -> {pu.max()}")
        print(f"  Dropoff range: {do.min()} -> {do.max()}")

        exp = expected_month(path.name)
        if exp:
            exp_year, exp_month = exp
            oom_mask = (pu.dt.year != exp_year) | (pu.dt.month != exp_month)
            oom_cnt = int(oom_mask.sum())
            print(f"  Out-of-month pickups (not {exp_year}-{exp_month:02d}): {oom_cnt:,} ({pct(oom_cnt, total_rows)})")
            if oom_cnt:
                top_oom = pu.loc[oom_mask].dt.strftime("%Y-%m").value_counts().head(5).to_dict()
                print(f"    Top out-of-month pickup months: {top_oom}")

        dur_min = (do - pu).dt.total_seconds() / 60.0
        print(f"  dropoff < pickup : {int((dur_min < 0).sum()):,}")
        print(f"  dropoff == pickup: {int((dur_min == 0).sum()):,}")
        print(f"  duration > 180m  : {int((dur_min > 180).sum()):,}")
        print(f"  duration > 720m  : {int((dur_min > 720).sum()):,}")
        q = dur_min.dropna().quantile([0.01, 0.50, 0.95, 0.99])
        print(
            f"  duration (min) quantiles: p1={q[0.01]:.2f}, p50={q[0.50]:.2f}, "
            f"p95={q[0.95]:.2f}, p99={q[0.99]:.2f}, max={dur_min.max():.2f}"
        )

        hourly = pu.dt.hour.value_counts()
        busiest = hourly.head(3).to_dict()
        quietest = hourly.tail(3).to_dict()
        print(f"  Busiest pickup hours : {busiest}")
        print(f"  Quietest pickup hours: {quietest}")

    # 4. Numeric distributions & anomaly counts
    print("\n[4] Numeric distributions & anomaly counts")
    for target in ("passenger_count", "trip_distance", "fare_amount", "tip_amount", "total_amount"):
        col = resolve_col(df, target)
        if col:
            s = pd.to_numeric(df[col], errors="coerce").dropna()
            q = s.quantile([0.01, 0.50, 0.95, 0.99])
            print(
                f"  {col}: min={s.min():.2f}, p1={q[0.01]:.2f}, p50={q[0.50]:.2f}, "
                f"p95={q[0.95]:.2f}, p99={q[0.99]:.2f}, max={s.max():.2f}"
            )

    def count_where(mask: pd.Series, label: str) -> None:
        cnt = int(mask.fillna(False).sum())
        print(f"  {label}: {cnt:,} ({pct(cnt, total_rows)})")

    pax_col = resolve_col(df, "passenger_count")
    dist_col = resolve_col(df, "trip_distance")
    fare_col = resolve_col(df, "fare_amount")
    tot_col = resolve_col(df, "total_amount")

    if pax_col:
        count_where(df[pax_col] == 0, "passenger_count == 0")
    if dist_col:
        count_where(df[dist_col] < 0, "trip_distance < 0")
        count_where(df[dist_col] == 0, "trip_distance == 0")
        count_where(df[dist_col] > 100, "trip_distance > 100")
    if fare_col:
        count_where(df[fare_col] < 0, "fare_amount < 0")
        count_where(df[fare_col] == 0, "fare_amount == 0")
        count_where(df[fare_col] > 500, "fare_amount > 500")
    if dist_col and fare_col:
        count_where((df[dist_col] == 0) & (df[fare_col] > 0), "distance == 0 & fare > 0")
    if tot_col:
        count_where(df[tot_col] < 0, "total_amount < 0")

    # 5. Duplicate behavior
    print("\n[5] Duplicate behavior")
    exact_dupes = int(df.duplicated().sum())
    print(f"  Exact full-row duplicates: {exact_dupes:,} ({pct(exact_dupes, total_rows)})")
    key_candidates = [
        resolve_col(df, name)
        for name in (
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "trip_distance",
            "fare_amount",
            "total_amount",
        )
    ]
    key_cols = [c for c in key_candidates if c is not None]
    if key_cols:
        key_dupes = int(df.duplicated(subset=key_cols).sum())
        print(f"  Candidate trip-key duplicates ({len(key_cols)} cols): {key_dupes:,} ({pct(key_dupes, total_rows)})")

    # 6. Financial component reconciliation
    print("\n[6] Fare component reconciliation")
    comp_targets = (
        "fare_amount",
        "extra",
        "mta_tax",
        "tip_amount",
        "tolls_amount",
        "improvement_surcharge",
        "congestion_surcharge",
        "airport_fee",
    )
    comp_cols = [c for t in comp_targets if (c := resolve_col(df, t)) is not None]
    if tot_col and comp_cols:
        comp_sum = df[comp_cols].apply(pd.to_numeric, errors="coerce").fillna(0.0).sum(axis=1)
        diff = pd.to_numeric(df[tot_col], errors="coerce") - comp_sum
        mismatch_mask = diff.abs() > 0.01
        mismatch_cnt = int(mismatch_mask.sum())
        print(f"  Components summed ({len(comp_cols)} cols): {comp_cols}")
        print(f"  |total_amount - sum(components)| > 0.01: {mismatch_cnt:,} ({pct(mismatch_cnt, total_rows)})")
        if mismatch_cnt:
            md = diff[mismatch_mask]
            print(f"    Diff range on mismatches: min={md.min():.2f}, median={md.median():.2f}, max={md.max():.2f}")

    return schema_pairs


def main() -> None:
    valid_zones = profile_zones(DATA_DIR / "taxi_zone_lookup.csv")
    parquet_files = sorted(DATA_DIR.glob("yellow_tripdata_*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No yellow_tripdata_*.parquet files found in {DATA_DIR}")

    schemas: dict[str, list[tuple[str, str]]] = {}
    for path in parquet_files:
        schemas[path.name] = profile_month(path, valid_zones)

    print("\n=== Cross-month schema drift check ===")
    names = list(schemas.keys())
    if len(names) < 2:
        print("  Only one monthly file found; drift check skipped.")
        return

    baseline_name = names[0]
    baseline_set = set(schemas[baseline_name])
    drift_found = False
    for other_name in names[1:]:
        other_set = set(schemas[other_name])
        only_base = sorted(baseline_set - other_set)
        only_other = sorted(other_set - baseline_set)
        if only_base or only_other:
            drift_found = True
            print(f"  {baseline_name} vs {other_name}:")
            print(f"    Only in {baseline_name}: {only_base}")
            print(f"    Only in {other_name}: {only_other}")
    if not drift_found:
        print("  No schema differences detected across downloaded months.")


if __name__ == "__main__":
    main()