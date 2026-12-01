# NEXUS — Data Engineering Platform

**An evidence-driven data engineering portfolio, from source integrity to reproducible release.**

**Development candidate: V5.5.0 · 26 verified capability groups · 26 archived execution records.** The stable public distribution is reviewed separately. NEXUS uses bounded historical market data and isolated synthetic integration labs; it is not a live production service.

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

Open http://localhost:8000. The static frontend has seven pages, including architecture, pipeline, performance, reliability and evidence details. Inspect [snapshot.json](frontend/data/snapshot.json), [archived receipts](frontend/data/evidence/) and the [capability registry](contracts/release_capabilities.json). No backend or JavaScript build is required. Original run links may become inaccessible if the development repository becomes private; archived receipts retain the original provenance and are unsigned copies, not GitHub attestations.

For a fresh historical experiment, use the documented GitHub Actions workflow and its bounded parameters. Do not repeat every historical engine merely to review the portfolio.

## Verified capability index

| Capability | Reproduction guide |
|---|---|
| Ingestion & canonical Silver | [Guide](docs/V0.2_ETL.md) |
| Spark batch processing | [Guide](docs/V0.3_SPARK.md) |
| Kafka replay & checkpoint recovery | [Guide](docs/V0.4_STREAMING.md) |
| ClickHouse & dbt models | [Guide](docs/V0.5_WAREHOUSE.md) |
| Iceberg snapshot lifecycle | [Guide](docs/V0.6_ICEBERG.md) |
| Integrated Airflow reliability | [Guide](docs/V0.7_RELIABILITY.md) |
| Multi-partition backfill | [Guide](docs/V1.1_BACKFILL.md) |
| PostgreSQL WAL capture | [Guide](docs/V1.2_CDC.md) |
| CDC downstream materialization | [Guide](docs/V1.2.1_CDC_DOWNSTREAM.md) |
| Runtime lineage & independent quality | [Guide](docs/V1.3_OBSERVABILITY.md) |
| Controlled Parquet benchmark | [Guide](docs/V1.4_PERFORMANCE.md) |
| S3 conditional object publication | [Guide](docs/V1.5_OBJECT_STORAGE.md) |
| Direct S3 lakehouse & JDBC catalog | [Guide](docs/V2.1_REMOTE_LAKEHOUSE.md) |
| Iceberg pruning, lifecycle & conflict recovery | [Guide](docs/V2.1_CONFLICTS.md) |
| Trino federation & semantic contract | [Guide](docs/V2.2_TRINO_SERVING.md) |
| Flink event-time windows & late data | [Guide](docs/V2.3_FLINK_EVENT_TIME.md) |
| Flink checkpoint & keyed-state recovery | [Guide](docs/V2.3_FLINK_RECOVERY.md) |
| Flink KafkaSource bounded offset replay | [Guide](docs/V2.3_FLINK_KAFKA.md) |
| Terraform disposable infrastructure lifecycle | [Guide](docs/V2.4_TERRAFORM.md) |
| Spark/Iceberg multi-partition correction & Trino snapshot parity | [Guide](docs/V3.1_PARTITION_RECOVERY.md) |
| Iceberg targeted compaction & cross-engine parity | [Guide](docs/V3.2_TARGETED_COMPACTION.md) |
| Iceberg main snapshot rollback & restoration | [Guide](docs/V3.3_SNAPSHOT_RECOVERY.md) |
| Validated read-only evidence API & HTTP telemetry | [Guide](docs/V4.1_EVIDENCE_API.md) |
| Multi-source adapters & fail-closed quarantine | [Guide](docs/V4.2_SOURCE_ADAPTERS.md) |
| Isolated API container deployment & replacement | [Guide](docs/V4.3_CONTAINER_DEPLOYMENT.md) |
| Bounded control-plane recovery & audited execution | [Guide](docs/V5.5_RELEASE_ACCEPTANCE.md) |

## Release and scope

- [System design](docs/SYSTEM_DESIGN.md): original target architecture; actual implementation is narrower.
- [Development history](docs/DEVELOPMENT_HISTORY.md): preserved historical milestone details.
- [V5 joint acceptance](docs/V5.5_RELEASE_ACCEPTANCE.md), [safe upgrade](docs/V5.6_RELEASE_UPGRADE.md) and [distribution rehearsal](docs/V5.7_DISTRIBUTION_REHEARSAL.md).
- [Portable distribution](docs/V2.0_DISTRIBUTION.md): reviewed source snapshot, evidence continuity and public acceptance.

No paid infrastructure, always-on services, production SLA, authenticated IAM, externally immutable audit log, distributed scheduler, or general exactly-once guarantee. Raw source archives and credentials are excluded. Formal release tagging, public import and deployed asset verification are distinct from development CI.
