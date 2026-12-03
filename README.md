# NEXUS — Data Engineering Platform

NEXUS is a personal data engineering project built around historical market data. It explores how to build reliable pipelines, process data at scale, and deliver consistent datasets for analytics.

NEXUS processes historical trades into consistent datasets for market activity analysis, volume aggregation and historical reporting. The intended consumers are analytical models and analysts reviewing historical activity. The design prioritizes complete UTC partitions, exact aggregates and preserving the last validated result during failures; it does not establish a measured freshness target.

[Live demo](https://nex-platform.pages.dev/) · [Architecture](docs/ARCHITECTURE.md) · [Reproduction guide](docs/REPRODUCE.md)

## How it works

The project starts with Binance historical trade archives. Python validates and normalizes the source data into Parquet, which is then used by independent batch, streaming, warehouse and lakehouse workflows. Airflow coordinates the historical batch workflow and its validation steps.

```mermaid
flowchart LR
    A[Trade archives] --> B[Bronze]
    B --> C[Silver Parquet]
    C --> D[Spark batch]
    C --> E[Kafka replay / Spark]
    C --> F[ClickHouse / dbt]
    C --> G[Iceberg / Trino]
```

Additional experiments cover Flink event-time processing, PostgreSQL change data capture with Debezium, object storage, infrastructure automation and failure recovery. The [architecture guide](docs/ARCHITECTURE.md) explains how these components relate.

## What I built

- **Data pipelines:** batch processing, streaming, incremental loads, CDC and partition-level backfills using Python, Spark, Kafka, Flink and Airflow.
- **Storage and analytics:** an Iceberg lakehouse on S3-compatible storage, ClickHouse and dbt models, and Trino queries across data sources.
- **Data quality and recovery:** schema validation, reconciliation, lineage, checkpoint replay, snapshot rollback and targeted partition repair.
- **Platform tooling:** disposable Docker services, Terraform infrastructure, a local evidence API and a task execution system with retries and audit records.

## Selected results

| Experiment | Result |
|---|---|
| Historical BTCUSDT batch | 1,299,165 records; exact Python/Spark parity |
| Warehouse backfill | 3,125,605 records across three partitions |
| Kafka historical replay | 50,000 messages; matching window results after recovery |
| ClickHouse query comparison | 10.387 ms vs. 3.107 ms median for equivalent fact and mart queries |
| Iceberg targeted compaction | Four files reduced to one in the selected partition; other partitions preserved |

Results come from bounded historical workloads and controlled synthetic tests. The [evidence index](https://nex-platform.pages.dev/#evidence-docs) contains the full set of 26 verified capabilities, with experiment details and reproduction steps.

## Run locally

Use Python 3.11 on Linux or WSL2. No cloud account is needed to review the portal and run the local checks.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-etl.txt
PYTHONPATH=src python -m unittest discover -s tests -v
PYTHONPATH=src python -m nexus.reliability
python -m http.server 8000 --directory frontend
```

Open [localhost:8000](http://localhost:8000). For individual integration experiments, see the relevant guide below.

## Documentation

| Guide | Topics |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | System design and engineering decisions |
| [Architecture decisions](docs/DECISIONS.md) | Four retrospective design trade-offs |
| [Data pipelines](docs/PIPELINES.md) | Ingestion, batch, streaming and CDC |
| [Data platform](docs/DATA_PLATFORM.md) | Storage, modeling and query serving |
| [Reliability](docs/RELIABILITY.md) | Data quality, governance and recovery |
| [Platform engineering](docs/PLATFORM_ENGINEERING.md) | Infrastructure, API and task execution |
| [Reproduce and verify](docs/REPRODUCE.md) | Local setup, tests and publication |

The [archived execution reports](frontend/data/evidence/) are included alongside the source code.
