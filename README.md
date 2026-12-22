<div align="center">
  <img src="docs/images/architecture.svg" alt="Pipeline Architecture" width="820">
</div>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python" alt="Python">
  <img src="https://img.shields.io/badge/Apache%20Kafka-7.6-231F20?logo=apache-kafka" alt="Kafka">
  <img src="https://img.shields.io/badge/Spark%20Structured%20Streaming-3.5-E25A1C?logo=apache-spark" alt="Spark">
  <img src="https://img.shields.io/badge/Delta%20Lake-3.2-4BA92B?logo=delta" alt="Delta Lake">
  <img src="https://img.shields.io/badge/DuckDB-FFF000?logo=duckdb" alt="DuckDB">
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker" alt="Docker">
  <img src="https://img.shields.io/badge/GitHub%20Actions-CI/CD-2088FF?logo=github-actions" alt="CI/CD">
  <img src="https://img.shields.io/badge/License-MIT-yellow" alt="License">
</p>

# Streaming Clickstream Pipeline

<p align="center">
  Real-time streaming analytics for e-commerce clickstream data —<br>
  Kafka → Spark Structured Streaming → Delta Lake → DuckDB → Streamlit
</p>

## Live Demo

🔗 **[Live Demo](#)** — TODO: replace with your deployed Streamlit Community Cloud URL (built from `dashboard/app_static.py`, a static snapshot — no Kafka/Spark/Docker required to view it)

## Key Features

- **Event-driven ingestion** — ~50 events/sec from a synthetic generator into Kafka with idempotent exactly-once semantics
- **Stream processing** — Spark Structured Streaming with event-time processing, watermarking, and 10-second micro-batches
- **Medallion lakehouse** — Bronze (raw) → Silver (clean/enriched) → Gold (aggregated) on Delta Lake with ACID transactions
- **Real-time dashboard** — 6-page Streamlit dashboard with sparklines, conversion funnels, geographic heatmaps, and pipeline health monitoring
- **Dead-letter queue** — Invalid messages captured with failure metadata for offline reprocessing
- **Fault tolerance** — Checkpointing, graceful shutdown, consumer group rebalancing, and exactly-once semantics
- **Dockerized** — One command to start all 7 services with health checks and persistent volumes
- **CI/CD** — Automated linting, type checking, testing, and Docker build verification

## Business Problem

E-commerce platforms generate a continuous stream of clickstream events: page views, searches, product interactions, cart actions, and purchases. To understand user behavior, conversion funnels, and product performance in real time, these events must be ingested, processed, and analyzed with minimal latency.

This pipeline solves that problem by:

- Ingesting ~50 events/second from a synthetic clickstream generator into Kafka
- Processing with Spark Structured Streaming at 10-second micro-batch intervals
- Persisting as a Delta Lake medallion (Bronze → Silver → Gold), on S3 when deployed to AWS
- Serving live analytics via DuckDB and a Streamlit dashboard

## Why These Technologies?

| Technology | Rationale |
|---|---|
| **Apache Kafka** | Industry standard for event streaming; provides durable, partitioned, replayable event log with exactly-once semantics |
| **Spark Structured Streaming** | Mature stream processing engine with event-time processing, watermarking, and exactly-once guarantees; same API as batch Spark |
| **Delta Lake** | ACID transactions, schema evolution, and time travel on data lake storage; eliminates need for a separate warehouse |
| **MinIO** | S3-compatible object storage for local development; drop-in replacement for AWS S3 in production |
| **DuckDB** | Embedded OLAP database optimized for analytical queries; zero-config, reads Delta/Parquet directly |
| **Streamlit** | Python-native dashboard framework; rapid iteration for data apps |

## Architecture

### Medallion Layers

| Layer | Description | Transformations |
|---|---|---|
| **Bronze** | Raw events with ingestion metadata | JSON parsing, schema enforcement, partition columns |
| **Silver** | Cleaned, validated, deduplicated events | Time range filtering, validation, enrichment, deduplication, session flags |
| **Gold** | Aggregated business metrics | Funnel conversion, product performance, traffic analytics |

### Data Flow

```
Synthetic Generator ──▶ Kafka ──▶ Spark Streaming ──▶ Delta Lake ──▶ DuckDB ──▶ Dashboard
                              │                         │
                              ▼                         ▼
                         Dead Letter               Bronze → Silver → Gold
                         (invalid events)           (medallion layers)
```

### Streaming Guarantees

- **Exactly-once writes**: each Delta append carries the query and batch ID, so a retried batch is skipped if it already committed
- **One Gold row per window**: each batch recounts the windows it touched from Silver and replaces them, so distinct users are never double-counted
- **Out-of-order handling**: 10-minute watermark delay for late-arriving events
- **Fault tolerance**: Checkpointing, graceful shutdown, consumer group rebalancing
- **Dead letter queue**: Unparseable Kafka messages preserved with failure metadata

### Trade-offs

| Decision | Trade-off |
|---|---|
| Single `foreachBatch` query for all 3 layers | Simpler checkpoint management, but all layers share the same processing cadence |
| Delta Lake over raw Parquet | Schema evolution and ACID transactions at the cost of metadata overhead |
| DuckDB over full warehouse | Zero-config and lightweight, but no multi-user concurrency or role-based access |
| Local disk for dev, S3 on AWS | Nothing to pay for while developing; `docker-compose.aws.yml` switches the Delta paths to S3 |

## Services

| Service | Port | Health Check | Purpose |
|---|---|---|---|
| Dashboard | 8501 | HTTP 200 | Streamlit real-time analytics |
| Kafka UI | 8080 | `/actuator/health` | Kafka cluster management |
| MinIO API | 9000 | `/minio/health/live` | S3-compatible object storage |
| MinIO Console | 9001 | — | Storage management UI |
| Kafka | 9092 | `kafka-broker-api-versions` | Message broker (6 partitions) |
| Zookeeper | 2181 | `ruok` | Kafka coordination |
| Producer | — | Custom | Synthetic event generator (~50 ev/s) |
| Spark | 4040 | Custom | Streaming pipeline (Bronze/Silver/Gold) |

## Quick Start

```bash
git clone https://github.com/suryalionael/streaming-clickstream-pipeline.git
cd streaming-clickstream-pipeline

# Start all services
docker compose up -d

# Verify all containers are healthy
docker compose ps

# Access the dashboard
open http://localhost:8501

# Access Kafka UI
open http://localhost:8080

# Access MinIO Console (credentials: minioadmin/minioadmin)
open http://localhost:9001
```

## Event Schema

| Field | Type | Example |
|---|---|---|
| event_id | string | `a1b2c3d4-...` |
| event_time | string (ISO 8601) | `2026-07-05T06:27:18.123456Z` |
| user_id | string | `user_000042` |
| session_id | string | `sess_3_a1b2c3d4` |
| event_type | enum | `page_view`, `search`, `product_view`, `add_to_cart`, `purchase`, ... |
| page | string | `/products`, `/cart`, `/checkout` |
| product_id | string (nullable) | `prod_042` |
| category | string (nullable) | `electronics`, `clothing` |
| device | string | `mobile`, `desktop`, `tablet` |
| browser | string | `Chrome`, `Safari`, `Firefox` |
| country | string | `United States`, `Germany` |
| traffic_source | string | `direct`, `organic_search`, `social_media` |
| price | float | `99.99` |
| quantity | int | `2` |
| cart_value | float | `199.98` |
| experiment_group | string | `control`, `variant_a` |

## Event Types

```
page_view → search → category_view → product_view → add_to_cart
→ remove_from_cart → begin_checkout → payment → purchase → logout
```

The synthetic generator simulates realistic customer journeys using a state machine: users browse, search, view products, add to cart, proceed through checkout, and purchase. Abandonment and conversion rates are configurable.

## Observability

The **Pipeline Health** page in the dashboard provides live operational metrics:

| Metric | Source | Indicator |
|---|---|---|
| Bronze / Silver / Gold row counts | DuckDB views over Delta tables | 🟢 > 0 rows, 🟡 0 rows |
| Latest event timestamp per layer | `MAX(event_time)` query | 🟢 < 5 min old, 🟡 5–15 min, 🔴 > 15 min |
| Events per second | `funnel_metrics` aggregate | 🟢 ≥ 1.0 eps, 🟡 < 1.0, 🔴 0 |
| Dead-letter event count | Dead-letter Delta table | 🟢 0 (no failures) |
| Kafka UI connectivity | HTTP `/actuator/health` | 🟢 HTTP 200, 🔴 unreachable |
| MinIO connectivity | HTTP `/minio/health/live` | 🟢 HTTP 200, 🔴 unreachable |
| DuckDB connection | Internal connection check | 🟢 connected, 🔴 disconnected |

All metrics auto-refresh on the same interval as the dashboard.

## Project Structure

```
streaming-clickstream-pipeline/
├── producer/           # Synthetic clickstream generator
│   ├── main.py         # Entry point with graceful shutdown
│   ├── generator.py    # State-machine event generation
│   ├── models.py       # ClickstreamEvent dataclass + validation
│   ├── kafka_client.py # Thread-safe Kafka producer
│   └── config.py       # Configuration
├── spark/              # Spark streaming pipeline
│   ├── streaming.py    # foreachBatch pipeline (Bronze/Silver/Gold/dead-letter)
│   ├── schemas.py      # PySpark schemas for all layers
│   ├── transforms.py   # Transform functions (validation, enrichment, aggregation)
│   └── config.py       # Spark configuration
├── dashboard/          # Streamlit dashboard
│   ├── app.py          # Main dashboard with 6 pages
│   ├── config.py       # Dashboard configuration
│   └── components/     # UI components
│       ├── overview.py     # KPI cards, sparklines, pipeline status
│       ├── traffic.py      # Time-series traffic charts
│       ├── funnel.py       # Conversion funnel visualization
│       ├── geography.py    # Geographic distribution
│       ├── products.py     # Product performance table
│       └── infrastructure.py # Pipeline observability & health
├── storage/            # Data lake access layer
│   ├── config.py       # Storage configuration
│   └── queries.py      # DuckDB queries for dashboard
├── replay/             # Static Gold-layer snapshot export
│   ├── export.py       # Reads local Delta tables or generates a sample
│   ├── sample_data.py  # Synthetic Gold-layer sample generator
│   └── snapshots/      # Parquet/CSV output consumed by app_static.py
├── docker/             # Container definitions
│   ├── producer/Dockerfile
│   ├── spark/Dockerfile
│   └── dashboard/Dockerfile
├── tests/              # Test suite (79 tests)
├── docs/               # Documentation
├── docker-compose.yml  # 7-service orchestration
├── Makefile            # Development commands
├── requirements-static.txt  # Minimal deps for the standalone dashboard
└── pyproject.toml      # Project configuration
```

### Standalone Static Dashboard

`dashboard/app_static.py` reads the Parquet/CSV snapshots in `replay/snapshots/` instead of a live DuckDB/Delta connection, so it runs with no Kafka, Spark, or Docker dependency — suitable for deployment to Streamlit Community Cloud.

```bash
python -m replay.export                              # generate/refresh the snapshot
pip install -r requirements-static.txt
streamlit run dashboard/app_static.py
```

## Running on AWS

The same Compose stack runs on one EC2 instance, with the Delta tables on S3. Terraform is in [`infra/`](infra/).

```
 EC2 t3.large (Docker Compose, no inbound ports)
 ┌──────────────────────────────────────────────┐        ┌────────────────────┐
 │ Producer ──▶ Kafka ──▶ Spark (60 s batches) ─┼──s3a──▶│ S3: Delta tables   │
 │                                              │        │ bronze/silver/gold │
 │ Dashboard ◀── DuckDB delta_scan ◀────────────┼──s3────│                    │
 └──────────────────────────────────────────────┘        └────────────────────┘
        ▲ SSM port forwarding                     S3 access: instance role, no stored keys
```

### Screenshots

Taken from the dashboard on EC2 on 2026-12-18 after about 30 minutes of data, reading the Delta tables from S3. The events are synthetic, from 1,000 simulated users.

**Overview:**

![Overview page: 49.8 events per second, 1,000 active users, 90,666 events and 54 purchases](docs/images/aws-overview.png)

**Pipeline health:** Bronze and Silver hold the same 96,645 events, and Gold has one funnel row per 5-minute window.

![Pipeline health page showing row counts for each Delta table](docs/images/aws-infrastructure.png)

**Conversion funnel** for the current window:

![Conversion funnel from page views to purchases](docs/images/aws-funnel.png)

**Products:**

![Top products by revenue and by conversion rate](docs/images/aws-products.png)

### Deploy

```bash
cd infra
terraform init
terraform apply -var alert_email=you@example.com   # budget alarm at 80% of $10/month
$(terraform output -raw dashboard_tunnel)          # then open http://localhost:8501
```

The tunnel needs the AWS CLI and its Session Manager plugin. The instance terminates itself after 3 hours (`max_hours`), so a forgotten demo can't run up a bill.

**AWS Academy Learner Lab:** labs restrict creating IAM roles and block a read that Terraform's bucket resource makes, so use the lab's own role and create the bucket first. This works from CloudShell:

```bash
export TF_VAR_bucket_name=clickstream-lake-$RANDOM$RANDOM TF_VAR_instance_profile_name=LabInstanceProfile
aws s3 mb s3://$TF_VAR_bucket_name
terraform apply
```

### Tear down

```bash
terraform destroy
aws s3 rb --force s3://$TF_VAR_bucket_name   # Learner Lab only
```

### Cost

us-east-1 on-demand list prices, estimated rather than billed:

| Item | Per day if left on |
|---|---|
| t3.large | $2.00 |
| Public IPv4 | $0.12 |
| 30 GB gp3 disk | $0.08 |
| S3 storage and requests | under $1 |

A 3-hour demo costs about $0.30.

### What was tested

Run on AWS on 2026-12-18 at about 50 events/s:

- **Crash recovery:** Spark was force-killed between the Silver and Gold writes of a batch, then restarted. Afterwards the committed Kafka offsets and the Silver table both held 88,525 events, with no duplicates. This was before Gold was changed to replace whole windows.
- **Batch time:** 14 batches in a row took 42-57 s, inside the 60 s trigger. Catch-up batches of 10,000 events, over three times the normal size, took no longer. Earlier runs fell behind because Spark and Delta default to 200 and 50 partitions, which are sized for clusters.
- **Correct totals:** compared window by window during the run, Gold matched Silver exactly.
- **A bug only a live run found:** an event that landed on a whole second had no fraction in its timestamp, which Spark's fixed format rejected, so the same batch failed on every retry. After the fix was deployed, the pipeline resumed from its checkpoint and cleared the 12-minute backlog with no duplicates. Unreadable times now go to the dead-letter table.

Not yet run on AWS: the IAM role and budget alarm (the lab account was used without them) and the tag deploy in [`deploy.yml`](.github/workflows/deploy.yml), which needs a GitHub OIDC role.

### What I would change at scale

- **Kafka:** MSK or a 3-broker cluster. One broker means one disk failure loses unprocessed events.
- **Spark:** EMR Serverless or EMR on EKS, with checkpoints on S3 so a new machine can resume.
- **Gold tables:** each batch rereads its windows from Silver, and a very late event widens that range to every window since. At higher volume I would use approximate distinct counts (HyperLogLog sketches) that can be merged.
- **Table upkeep:** scheduled `OPTIMIZE` and `VACUUM`.
- **Queries:** Athena through a Glue catalog once more than one person needs access.

## Testing

```bash
# Unit and edge-case tests
make test

# With coverage report
make test-cov

# Docker smoke tests (requires running containers)
make compose-smoke
```

**Test Coverage**: 79 tests across unit, edge case, Spark integration, and Docker smoke suites.

| Suite | Tests | Scope |
|---|---|---|
| Unit | 51 | State machine, validation, serialization |
| Edge case | 17 | Malformed JSON, nulls, duplicates, schema evolution |
| Spark integration | 5 | Real Spark and Delta: windows across batches, dead letters, odd timestamps, dashboard totals (needs Java 17) |
| Docker smoke | 6 | Service health, end-to-end pipeline |

## Code Quality

```bash
make lint      # Ruff — 0 errors
make format    # Black + isort — auto-format
make typecheck # mypy — strict mode, 0 errors
```

## CI/CD

GitHub Actions automatically runs on every push:

- Ruff linting
- Black formatting check
- isort import check
- mypy strict type checking
- Unit, edge-case and Spark tests
- Docker build verification

Pushing a `v*` tag also runs [`deploy.yml`](.github/workflows/deploy.yml). Its deploy job is skipped until the `AWS_DEPLOY_ROLE_ARN` repository variable is set.

## Configuration

Copy `.env.example` to `.env` and customize:

```bash
cp .env.example .env
```

Key configuration options:

| Variable | Default | Description |
|---|---|---|
| `EVENTS_PER_SECOND` | 50 | Generator throughput |
| `NUM_USERS` | 1000 | Active user pool size |
| `ABANDONMENT_RATE` | 0.7 | Cart abandonment probability |
| `CONVERSION_RATE` | 0.05 | Purchase conversion probability |
| `SPARK_BATCH_DURATION` | 10 | Micro-batch interval (seconds) |
| `SPARK_WATERMARK_DELAY_MINUTES` | 60 | Late-arriving event tolerance |
| `DASHBOARD_REFRESH_INTERVAL` | 5 | UI refresh rate (seconds) |

## Future Enhancements

- Authentication and TLS for all services
- Kubernetes deployment with resource limits
- Prometheus metrics and Grafana dashboards
- Delta Lake maintenance jobs (VACUUM, OPTIMIZE)
- Schema registry integration
- Rate limiting with backpressure
- End-to-end data quality monitoring (row count SLAs, schema drift detection)

## What I'd Do Differently

_TODO: fill this in yourself — a few honest notes on what you'd change if you rebuilt this pipeline today (design trade-offs, tech choices, things you'd simplify or scale differently)._

## License

MIT
