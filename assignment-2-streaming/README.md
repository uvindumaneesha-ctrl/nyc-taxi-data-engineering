# Assignment 2: Real-Time NYC Taxi Streaming Pipeline & 50k Events/Sec Cloud Architecture

Local real-time streaming ingestion, event-time sliding-window aggregation, and observability pipeline built on a **3-broker Apache Kafka (KRaft) cluster**, **Python (`confluent-kafka`)**, **TimescaleDB**, **Prometheus**, and **Grafana**—paired with a production architecture blueprint scaling 1,000x to **50,000 events/sec** on AWS.

---

## Part A: Local Implementation & Demo Guide

### Local Stack Choices & Rationale

| Layer | Local Choice | Why This Choice |
| :--- | :--- | :--- |
| **Message Broker** | Apache Kafka 3.9 (3 brokers, KRaft mode) | Eliminates ZooKeeper overhead while preserving true multi-broker quorum (`replication-factor=3`, `min.insync.replicas=2`) and balanced leader election across 6 partitions. |
| **Stream Producer** | Python + `confluent-kafka` (`librdkafka`) | Paces Parquet replay at `10–50` events/sec (`25` eps default), keys messages by `PULocationID` for per-zone partition affinity, and injects simulated out-of-order jitter (`10%`, up to `180s`) to mirror offline store-and-forward taxi meters. |
| **Stream Consumer** | Python + `confluent-kafka` + `psycopg` v3 | Implements event-time sliding windows (`5m` window, `1m` slide), watermark tracking (`120s` late tolerance), consumer `pause()`/`resume()` backpressure, and single-transaction raw inserts + window upserts before manual offset commits. |
| **Storage / OLAP** | TimescaleDB (PostgreSQL 16, port `5433`) | Stores `raw_taxi_events` as a 1-day time-partitioned hypertable (`ON CONFLICT DO NOTHING`) and upserts `agg_zone_sliding_windows` idempotently (`ON CONFLICT DO UPDATE`). |
| **Observability** | `kafka-exporter` + Prometheus + Grafana | Scrapes broker health, per-partition consumer lag, throughput, late-event rates, and P95 database flush latency every `5s` into an auto-provisioned Grafana dashboard. |

### Quickstart (Stage-by-Stage Demo)

```bash
# 1. Provision .venv, link/download Parquet data, and start Kafka + TimescaleDB
cd assignment-2-streaming
chmod +x setup.sh
./setup.sh

# 2. Create TimescaleDB hypertable and sliding-window aggregation table
set -a; source .env; set +a
docker compose exec -T timescaledb psql -v ON_ERROR_STOP=1 -U "${TIMESCALE_USER}" -d "${TIMESCALE_DB}" < sql/schema.sql

# 3. Start full stack including kafka-exporter, Prometheus (:9090), and Grafana (:3000)
docker compose --env-file .env up -d --wait

# 4. Run unit tests for sliding windows and watermarks
.venv/bin/python -m pytest -v

# 5. Terminal A: start streaming consumer (metrics on :8002/metrics)
.venv/bin/python -m src.consumer

# 6. Terminal B: start rate-controlled producer (metrics on :8001/metrics)
.venv/bin/python -m src.producer --rate 30 --max-events 1800
```

* **Prometheus targets:** `http://localhost:9090/targets`
* **Grafana dashboard:** `http://localhost:3000` (`admin` / `admin`) → **Streaming Pipeline → NYC Yellow Taxi - Real-Time Streaming & Kafka Observability**

---

## Part B: Production Cloud Architecture (Scaling to 50,000 Events/Sec)

Scaling from `50` events/sec locally to **`50,000` events/sec** (a **1,000x** throughput increase, plus burst headroom) requires replacing single-process Python state and single-node relational storage with distributed, horizontally partitioned cloud services.

### 1. Back-of-the-Envelope Capacity Sizing (50,000 Events/Sec)

Assuming ~500 bytes per raw JSON trip event (~200 bytes compressed with Zstandard/Protobuf) and a **2.5x peak burst factor** (`125,000` events/sec peak):

| Dimension | Steady State (50k eps) | Peak Burst (2.5x = 125k eps) | Sizing Decision |
| :--- | :--- | :--- | :--- |
| **Ingress Bandwidth (Raw)** | `~25 MB/s` (`~90 GB/hr`) | `~62.5 MB/s` | Use Protobuf/Avro + Zstd compression (`~2.5x` reduction → `~10 MB/s` steady ingress). |
| **Total Broker Network I/O** | `~50 MB/s` (ingress + 2x RF=3 replication + 2 consumer groups) | `~125 MB/s` (`~1 Gbps`) | 6-broker cluster across 3 Availability Zones (`kafka.m7g.2xlarge` or `4xlarge`) handles this well below NIC limits. |
| **Kafka Storage (7-day retention)** | `~2.16 TB/day` raw (`~860 GB/day` compressed) | `~6.0 TB` total across 7 days | Provision `1.5–2 TB` EBS `gp3` per broker (with Kafka tiered storage offloading older segments to S3). |
| **Topic Partition Count** | `~1,560` events/sec per partition (at 32 partitions) | `~3,900` events/sec per partition | **32 partitions** on `taxi-trips-stream` (keyed by `pickup_location_id`, salted for airport hotspots). |
| **Window State Size** | `~265` zones × `5` active windows × `~200 B` = `< 5 MB` | With high-cardinality keys (e.g., `driver_id`): `~10–50 GB` | Distributed RocksDB state backend in Apache Flink with incremental S3 checkpoints. |

### 2. Cloud Reference Architecture Diagram (AWS)

```text
  [Taxi Meters / Dispatch APIs]  (50,000 events/sec steady, 125,000/sec burst)
                 │
                 ▼  HTTPS / gRPC (Protobuf + Zstd)
  ┌──────────────────────────────┐
  │  Envoy / NLB + Ingestion API │  (Stateless ECS/EKS autoscaling pods; validates auth & schema)
  └──────────────┬───────────────┘
                 │  Async batched produce (acks=all, linger.ms=10, key=pickup_location_id)
                 ▼
  ┌───────────────────────────────────────────────────────────────────────────────┐
  │  Amazon MSK (Managed Kafka, 6 Brokers across 3 AZs, Tiered Storage -> S3)     │
  │  • Topic: taxi-trips-stream (32 partitions, RF=3, min.insync.replicas=2)      │
  │  • Topic: taxi-trips-dlq    (8 partitions, malformed / unparseable payloads)  │
  │  • AWS Glue Schema Registry (Protobuf/Avro backward-compatibility checks)     │
  └──────────────────────┬───────────────────────────────────┬────────────────────┘
                         │ Consumer Group A (Real-Time)      │ Consumer Group B (Lakehouse)
                         ▼                                   ▼
  ┌────────────────────────────────────────────┐   ┌──────────────────────────────┐
  │  Managed Service for Apache Flink (EKS)    │   │  Kafka Connect / Flink Sink  │
  │  • 32 task slots (1:1 with partitions)     │   │  • Micro-batch 60s Parquet     │
  │  • RocksDB incremental checkpoints -> S3   │   │  • Partitioned by event_date   │
  │  • Event-time watermarks (2m out-of-order) │   └──────────────┬───────────────┘
  │  • Sliding windows (5m size, 1m slide)     │                  ▼
  └──────────┬─────────────────────┬───────────┘   ┌──────────────────────────────┐
             │                     │               │  Amazon S3 + Apache Iceberg  │
             │ Async batch insert  │ Idempotent    │  (Cold history, ML training, │
             │ (10k rows / 250ms)  │ upsert        │   audit & replay)            │
             ▼                     ▼               └──────────────────────────────┘
  ┌────────────────────────────────────────────┐
  │  ClickHouse Cloud / Clustered ClickHouse   │
  │  (3 shards x 2 replicas across 3 AZs)      │
  │  • raw_taxi_events (MergeTree, TTL 30d)    │
  │  • agg_zone_sliding_windows (ReplacingMT)  │
  └──────────────────────┬─────────────────────┘
                         │ Sub-second analytical SQL
                         ▼
  ┌────────────────────────────────────────────┐   ┌──────────────────────────────┐
  │  Live Operational Dashboards & Surge APIs  │   │  Amazon Managed Prometheus   │
  └────────────────────────────────────────────┘   │  + Grafana + PagerDuty Alerts│
                                                   └──────────────────────────────┘
```

*(Equivalent stack on **GCP**: Cloud Run/GKE Ingress → Confluent Cloud / Managed Kafka → Dataflow / Flink on GKE → BigQuery Storage Write API + GCS Iceberg. On **Azure**: AKS Ingress → Azure Event Hubs (Kafka endpoint) / Confluent → Flink on AKS → Azure Data Explorer (Kusto) + ADLS Iceberg.)*

---

### 3. Why Each Local Component Evolves at 50,000 Events/Sec

#### A. Ingestion & Kafka Layer (Amazon MSK + Schema Registry)
* **Binary contracts over raw JSON:** At 50,000 events/sec, JSON parsing burns substantial CPU and network bandwidth. Enforcing **Protobuf or Avro via Glue/Confluent Schema Registry** shrinks payload size by ~60%, catches breaking field changes at the producer boundary, and routes malformed payloads to `taxi-trips-dlq` instead of poisoning consumer partitions.
* **Hot-partition mitigation:** In Assignment 1's data profile, **JFK Airport (`LocationID=132`)** and **LaGuardia (`138`)** accounted for ~8% of all trips. At 50,000 events/sec, a single airport zone generates ~4,000 events/sec. If a single zone ever exceeds one partition's throughput ceiling, we apply **salted keys** (`pickup_location_id + "_" + (trip_id % N)`) on ingestion and perform a lightweight two-stage pre-aggregation in Flink.
* **Kafka Tiered Storage:** Keeps recent hours on fast broker NVMe/EBS while automatically tiering older log segments to S3—allowing multi-day replay after a bug fix without sizing broker disks for petabytes.

#### B. Stream Processing Layer (Replacing Single-Process Python with Apache Flink)
* **Why Python `consumer.py` hits a ceiling locally:** Our local Python consumer holds `WatermarkTracker` in single-process RAM and blocks on synchronous database flushes (~500–2,000 events/sec per process due to the GIL and network round-trips).
* **Distributed stateful processing in Flink:**
  * **Parallelism = 32** (matching the 32 Kafka partitions) so each task manager slot reads a dedicated partition with zero cross-network shuffle during keyed windowing (`keyBy(pickup_location_id)`).
  * **Fault-tolerant state:** Flink stores sliding-window accumulators in local **RocksDB** and writes asynchronous incremental checkpoints to **S3 every 30 seconds**. If a worker node dies, Flink recovers state from the last checkpoint and rewinds Kafka offsets automatically.
  * **Per-partition watermarks + late-data side output:** `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofMinutes(2))` tracks event time per partition (eliminating the cross-partition skew seen when reading from offset 0), while events arriving past the 2-minute watermark route to a Flink **side output** for late-arrival auditing and downstream reconciliation.

#### C. Storage Layer (ClickHouse + Apache Iceberg Dual Sink)
* **Why single-node TimescaleDB becomes a bottleneck at 50k writes/sec:** Maintaining B-tree primary keys on `50,000` raw inserts/sec plus `~50,000` window upserts/sec (`250,000` window bucket updates/sec before pre-aggregation) saturates single-node WAL IOPS.
* **Two fixes in production:**
  1. **Emit on window pane close / trigger interval (not per event):** Flink aggregates in RocksDB memory and flushes updated `(pickup_location_id, window_start, window_end)` rows once every **1–5 seconds** per active zone, collapsing `50,000` events/sec into **`< 1,500` upsert rows/sec**.
  2. **ClickHouse (`MergeTree` + `ReplacingMergeTree`):** ClickHouse sustains hundreds of thousands of batched inserts/sec across shards using LSM-tree columnar storage (`ZSTD` compressed), while a parallel Kafka Connect sink writes immutable **Apache Iceberg** Parquet tables on S3 for cheap multi-year history and batch ML training.

#### D. Backpressure, Autoscaling & Operational Guardrails
* **End-to-end backpressure:** Flink's credit-based flow control automatically throttles Kafka `fetch` requests if ClickHouse flush latency spikes, preventing Out-Of-Memory crashes without losing messages.
* **Horizontal Pod Autoscaling (KEDA):** Kubernetes Event-Driven Autoscaling scales ingestion pods on CPU/RPS and scales Flink task managers (up to the 32-partition ceiling) whenever `kafka_consumergroup_lag` exceeds a 30-second threshold.
* **Actionable Alerting (Prometheus + Alertmanager):**
  * **Page (P1):** Under-replicated partitions `> 0` for `> 2m`, consumer lag growing monotonically for `> 5m`, or Flink checkpoint failures `>= 3` consecutive runs.
  * **Ticket (P2):** DLQ rate `> 0.1%` of ingress or late-event watermark drops `> 2%` (indicates upstream mobile carrier delay).