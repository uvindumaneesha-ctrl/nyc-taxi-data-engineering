# Assignment 1: NYC Yellow Taxi Batch ETL & Dimensional Warehouse

End-to-end local batch ETL pipeline ingesting NYC TLC Yellow Taxi trip records (`2023-01` & `2023-02`, 5,980,721 raw rows) into a PostgreSQL 16 Star Schema, orchestrated with Prefect 3, monitored via structured JSON Logs, and visualized in Streamlit.

## Architecture & Stack Decisions

| Layer | Choice | Rationale |
| :--- | :--- | :--- |
| **Database** | PostgreSQL 16 (Docker) | Enforces PK/FK/CHECK constraints, supports fast `COPY` bulk ingestion, and isolates state in a named Docker volume. |
| **Orchestration** | Prefect 3 | Lightweight `@flow`/`@task` Python API with retries and `on_failure` hooks—avoids Apache Airflow's multi-container scheduler/webserver/metadata overhead for a single-node batch pipeline. |
| **ETL & Validation** | Python 3.10+, PyArrow, pandas, `psycopg` v3 | Streams Parquet batches (`100,000` rows/chunk) to bound memory, normalizes cross-month schema drift, and loads via atomic monthly `DELETE` + `COPY` transactions. |
| **Observability** | Structured JSON Lines + `pytest` | Rotating file + stdout JSON logs capture timings, row-count reconciliation, anomaly counts, and failure alerts. |
| **Visualization** | Streamlit | Single-page interactive dashboard backed directly by `sql/analytics.sql`. |

## Quickstart

```bash
# 1. Provision .venv, install dependencies, start Postgres, and download 2023-01 & 2023-02 data
chmod +x setup.sh
./setup.sh

# 2. Apply Star Schema DDL and seed reference dimensions
set -a; source .env; set +a
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" < sql/schema.sql

# 3. Run unit tests
.venv/bin/python -m pytest -v

# 4. Run the Prefect ETL pipeline (~5.98M rows)
.venv/bin/python -m src.flow

# 5. Launch the Streamlit dashboard
.venv/bin/streamlit run dashboard/app.py