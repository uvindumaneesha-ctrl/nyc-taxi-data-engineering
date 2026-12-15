# NYC Yellow Taxi Data Engineering Assessments

End-to-end **Batch ETL Data Warehouse** (Assignment 1) and **Real-Time Streaming & Observability Platform** (Assignment 2) built on public NYC TLC Yellow Taxi Trip Records.

## Repository Structure

    nyc-taxi-data-engineering/
    ├── README.md                        # Monorepo overview & stage-by-stage demo guide
    ├── .gitignore                       # Excludes .venv, .env, raw Parquet data, and runtime logs
    ├── assignment-1-batch-etl/          # Batch ETL, Star Schema, Prefect 3, Streamlit
    │   ├── README.md                    # Setup, profiling summary, and runbook
    │   ├── setup.sh                     # Automated venv, Docker Postgres 16, and data download
    │   ├── docker-compose.yml           # Local PostgreSQL 16 service (port 5432)
    │   ├── scripts/profile_data.py      # Raw Parquet & zone lookup behavior profiler
    │   ├── docs/data_profile.md         # Verified schema drift & anomaly audit
    │   ├── sql/                         # schema.sql (Star Schema DDL) & analytics.sql
    │   ├── src/                         # config, JSON logger, extract, transform, load, Prefect flow
    │   ├── dashboard/app.py             # Single-page Streamlit analytical dashboard
    │   └── tests/test_transform.py      # Unit tests for cleaning & dimensional rules
    └── assignment-2-streaming/          # 3-Broker Kafka, Sliding Windows, Prometheus/Grafana
        ├── README.md                    # Local runbook + 50,000 events/sec cloud architecture
        ├── setup.sh                     # Automated venv, Parquet link, and Kafka/Timescale setup
        ├── docker-compose.yml           # 3 KRaft Kafka brokers, TimescaleDB, Exporter, Prometheus, Grafana
        ├── sql/schema.sql               # TimescaleDB hypertable + sliding-window aggregation DDL
        ├── src/                         # config, Prometheus metrics, rate producer, window engine, consumer
        ├── monitoring/                  # Prometheus config & auto-provisioned Grafana dashboard
        └── tests/test_window_state.py   # Unit tests for sliding windows & event-time watermarks

## Highlights & Engineering Decisions

* **Evidence-Driven Batch ETL (`assignment-1-batch-etl/`):** Profiled 5,980,721 raw records (`2023-01` & `2023-02`) before finalizing DDL—catching cross-month column casing drift (`airport_fee` vs. `Airport_fee`), a 2.48% systematic null block (`$4.24M` in valid revenue preserved), out-of-month timestamps, and extreme odometer outliers (`$5.46/mi` fleet-weighted fare vs. `$10.27/mi` unweighted). Orchestrated with Prefect 3 using atomic monthly `DELETE` + `COPY` transactions (`5,980,339` clean rows loaded, `$161.23M` net revenue).
* **Fault-Tolerant Real-Time Streaming (`assignment-2-streaming/`):** Provisioned a 3-broker KRaft Apache Kafka cluster (`6` partitions, `RF=3`, `min.insync.replicas=2`) with a rate-controlled Python producer (`10–50` eps + simulated out-of-order jitter), an event-time sliding-window consumer (`5m` window / `1m` slide, `2m` watermark tolerance, consumer `pause()`/`resume()` backpressure, transactional raw insert + window upsert), and live Prometheus + Grafana observability.

## Running Stage by Stage

Both assignments use isolated ports (`5432` for Assignment 1 PostgreSQL; `19092–19094`, `5433`, `9090`, and `3000` for Assignment 2) so they can run independently or side by side without port conflicts. Follow [`assignment-1-batch-etl/README.md`](assignment-1-batch-etl/README.md) and [`assignment-2-streaming/README.md`](assignment-2-streaming/README.md) for exact commands.
