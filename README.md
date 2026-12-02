# NEXUS — Data Engineering Platform

**An evidence-driven data engineering portfolio, from source integrity to reproducible release.**

**Development candidate: V5.6.0 · 26 verified capability groups · 26 archived execution records.** The stable public distribution is reviewed separately. NEXUS uses bounded historical market data and isolated synthetic integration labs; it is not a live production service.

## Engineering highlights

| Area | Implementation and verified evidence |
|---|---|
| Ingestion & batch | Python, Airflow, Spark, typed Parquet; 1,299,165 canonical aggregate-trade rows in the original historical partition, exact Python/Spark parity |
| Streaming & CDC | Kafka, Spark Structured Streaming, Flink, PostgreSQL WAL and Debezium; event-time, checkpoints, bounded replay, downstream reconciliation |
| Warehouse & serving | ClickHouse, dbt, Trino; partition-scoped backfill, exact decimal reconciliation, cross-engine serving and federation |
| Lakehouse & storage | Iceberg, S3-compatible storage, PostgreSQL JDBC catalog; pruning, compaction, conflict recovery, snapshot rollback/restoration and exact Spark/Trino parity |
| Quality & governance | Runtime OpenLineage, independent data profiling, schema contracts, source-scoped IDs, fail-closed quarantine and archived provenance |
| Platform & infrastructure | Terraform lifecycle, isolated Docker API, request telemetry, deterministic resource admission, SQLite leases, worker recovery and hash-linked local audit |

### Selected measured results

- Historical batch: 1,299,165 canonical rows; zero duplicates or rejects in the original BTCUSDT archive for 2025-01-02 UTC. The same rows reused across engines are not additive unique events.
- Historical warehouse backfill: 3,125,605 canonical rows across three symbol/date partitions.
- Bounded Kafka replay: 50,000 messages, one intentional late drop, exact window parity.
- Synthetic Iceberg targeted compaction: four target files reduced to one, with unaffected partition files preserved and exact current/prior snapshot parity.
- Synthetic control plane: 11 recovery checks, 10 admission/audit checks and three joint checks passed in one required CI execution.

Each result has a specific run scope and reproduction guide. These are historical single-host or bounded synthetic experiments, not production throughput, uptime or recovery guarantees.

## Architecture

```mermaid
flowchart TD
    A[Verified historical archive] --> B[Immutable Bronze]
    B --> C[Canonical Silver Parquet]
    C --> D[Spark batch]
    C --> E[Kafka replay / streaming]
    C --> F[ClickHouse / dbt]
    C --> G[Iceberg / Trino]
    D --> H[Integrated Airflow evidence gate]
    E --> H
    F --> H
    G --> H
    I[Separate CDC / Flink / storage labs] --> J[Validated evidence registry]
    K[Separate API / infrastructure / control-plane labs] --> J
    H --> J
    J --> L[Static seven-page console]
```

Arrows describe data or evidence dependencies, not continuous service connectivity. Later labs are independently scoped experiments rather than one continuously deployed end-to-end cluster.

## Review and reproduce

Linux or WSL2, Python 3.11. Review the console locally without cloud accounts or heavy engines:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-etl.txt
PYTHONPATH=src python -m unittest discover -s tests -v
PYTHONPATH=src python -m nexus.reliability
python -m http.server 8000 --directory frontend
```

Open http://localhost:8000. The static frontend has eight pages, including architecture, pipeline, performance, reliability and evidence details. Inspect [snapshot.json](frontend/data/snapshot.json), [archived receipts](frontend/data/evidence/) and the [capability registry](contracts/release_capabilities.json). No backend or JavaScript build is required. Original run links may become inaccessible if the development repository becomes private; archived receipts retain the original provenance and are unsigned copies, not GitHub attestations.

For a fresh historical experiment, use the documented GitHub Actions workflow and its bounded parameters. Do not repeat every historical engine merely to review the portfolio.

## Documentation

| Guide | Focus |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | Logical data, control and evidence planes; design decisions |
| [Data pipelines](docs/PIPELINES.md) | Batch, streaming, orchestration, CDC, backfill |
| [Data platform](docs/DATA_PLATFORM.md) | Parquet, warehouse, object storage, Iceberg and Trino |
| [Reliability](docs/RELIABILITY.md) | Quality, governance, recovery and snapshot lifecycle |
| [Platform engineering](docs/PLATFORM_ENGINEERING.md) | Terraform, API, local control plane and audit |
| [Reproduce and verify](docs/REPRODUCE.md) | Exact local verification and portable distribution |

Explore the [interactive evidence index](https://nex-platform.pages.dev/#evidence-docs) for all 26 capability groups, their experiment scope, provenance and individual guide sections. Original milestone documentation is retained in development; its reproduction notes are grouped in the public guides.

## Boundaries

Historical single-host and bounded synthetic evidence only; no always-on infrastructure, authenticated IAM, production SLA, general distributed atomicity or exactly-once guarantee. Raw source archives and credentials are not distributed. Archived receipts are unsigned copies, not GitHub attestations. Public deployment acceptance is independent from development CI.
