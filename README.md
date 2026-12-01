# NEXUS — Data Engineering Platform

**Reproducible data engineering, from source integrity to verified release.**

NEXUS is an independent engineering portfolio with an integrated Airflow workflow and a static, evidence-driven console. It runs bounded historical Binance Spot aggregate-trade workloads using disposable compute rather than operating a continuous production service.

## Verified outcomes

The published experiments use BTCUSDT for 2025-01-02 UTC. Counts refer to aggregate-trade events, not individual executions. The same 1,299,165 canonical rows are reused across batch engines; do not sum them as unique events.

| Capability | Measured evidence | Execution |
|---|---|---|
| Python / Airflow ETL | 1,299,165 rows; 0 duplicates or rejects in this archive | [ETL](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46392654808) |
| Spark batch | Zero canonical differences against independent Python reference | [Spark](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46395659730) |
| Kafka / Spark streaming | 50,000 messages, 1 intentional late drop, exact window parity, 1.435 s checkpoint recovery | [Streaming](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46398536569) |
| ClickHouse / dbt | 4 models and 12 tests in each build; 10.387 vs 3.107 ms median equivalent aggregation | [Warehouse](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46401660291) |
| Iceberg | Four snapshots; 52 to 24 active data files; zero canonical differences | [Lakehouse](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46403398430) |
| Integrated Airflow | Seven tasks, 18 evidence checks, nine isolated fault scenarios | [Reliability](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46406302553) |

All performance figures are historical single-host experiments, not production service levels. See the runbooks for timing scopes, repeat counts and caveats. The public evidence is versioned in [snapshot.json](frontend/data/snapshot.json).

## Architecture

```mermaid
flowchart TD
    A[Binance ZIP and checksum] --> B[Immutable Bronze]
    B --> C[Python Silver Parquet and manifest]
    C --> D[Spark batch parity and benchmarks]
    C --> E[Kafka replay and Spark streaming]
    C --> F[ClickHouse facts and dbt Gold]
    C --> G[Iceberg snapshots and evolution]
    D --> H[Integrated release gate]
    E --> H
    F --> H
    G --> H
    I[Isolated fault laboratory] --> H
    H --> J[Reviewed evidence JSON]
    J --> K[Static NEXUS console]
```

Airflow invokes the engines sequentially in separate Python environments, using a shared verified Silver source. The diagram shows data dependencies, not a continuous service or a direct Iceberg-to-ClickHouse load.

## Quick start

Linux or WSL2, Python 3.11. The static console requires no backend or JavaScript build step.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-etl.txt
PYTHONPATH=src python -m unittest discover -s tests -v
PYTHONPATH=src python -m nexus.reliability
python -m http.server 8000 --directory frontend
```

Open http://localhost:8000. Deploy only `frontend/` to a static host such as Cloudflare Pages, without a build command. The deployment is independent of repository CI.

## Reproduce historical execution

Use GitHub Actions, select **Integrated reliability and release gate**, and dispatch from main. The integrated run uses a fixed, complete UTC partition and installs Airflow, Spark/Kafka and dbt in isolated environments. Independent module workflows support their documented inputs. GitHub Actions downloads the actual archive and verifies its published checksum. No long-running cluster, paid cloud service or secret supplied by the owner is required.

| Path | Purpose |
|---|---|
| `src/nexus/` | Ingestion, normalization, engine labs, validation |
| `contracts/` | Canonical and streaming contracts |
| `orchestration/dags/` | Airflow orchestration |
| `warehouse/` | dbt profiles, SQL models and data tests |
| `tests/` | Offline contract and reliability checks |
| `frontend/` | Seven-page static evidence console |
| `.github/workflows/` | Reproducible CI and historical experiments |
| `docs/` | Architecture, runbooks, limits and release checklist |

## Engineering guides

- [System design](docs/SYSTEM_DESIGN.md)
- [ETL and Airflow](docs/V0.2_ETL.md)
- [Spark batch](docs/V0.3_SPARK.md)
- [Kafka and streaming recovery](docs/V0.4_STREAMING.md)
- [ClickHouse and dbt](docs/V0.5_WAREHOUSE.md)
- [Apache Iceberg](docs/V0.6_ICEBERG.md)
- [Integrated reliability](docs/V0.7_RELIABILITY.md)
- [Release scope, verification and troubleshooting](docs/RELEASE.md)

## Boundaries

The validated workload is one historical symbol/day with bounded streaming replay and isolated synthetic fault tests. The release gate checks independent engine evidence; it is not a direct cross-engine row join or distributed transaction. No uptime, live latency, production SLA, multiwriter durability, or general exactly-once claim. Raw market archives and credentials are not distributed. Consult the upstream source terms before redistributing data.

## v1.1 development

Multi-partition warehouse backfill and incremental recovery have verified historical and isolated synthetic fixture evidence: 3,125,605 canonical rows, three symbol/date partitions, 4,320 minute rows, four successful dbt builds and nine validation checks per experiment. The synthetic correction removed one target minute while preserving two unaffected partitions. Historical source values remained unchanged. See [v1.1 backfill](docs/V1.1_BACKFILL.md). The v1.0 evidence above remains unchanged.

## v1.2 development

PostgreSQL WAL / Debezium CDC and durable SQLite materialization have verified integration evidence: 11 Kafka records, 12/12 validations, 8/8 offline tests, zero final source/sink differences, and a 9.486-second controlled connector restart and catch-up interval. The controlled synthetic table is distinct from historical market data. See [v1.2 CDC](docs/V1.2_CDC.md).

## v1.2.1 development

Actual Debezium Kafka records feed a bounded Spark Structured Streaming lab with Iceberg and ClickHouse current-state materialization. Verified downstream integration: eleven actual Kafka records across four Spark microbatches, eleven downstream validations and four offline tests passed; a controlled post-Iceberg/pre-ClickHouse failure recovered in 4.052 seconds with zero final state differences across PostgreSQL, SQLite, Iceberg and ClickHouse. See [CDC downstream materialization](docs/V1.2.1_CDC_DOWNSTREAM.md).

## v1.3 development

Verified runtime OpenLineage and independent Silver profiling: 1,299,165 historical rows and distinct keys, nine quality rules, 20 SDK events, four successful lineage edges, six isolated rejected fault scenarios, six offline tests, and 3.566 seconds of independent profiling. See [runtime lineage and quality](docs/V1.3_OBSERVABILITY.md). Synthetic fault incidents are separated from historical quality results.

## v1.4 development

A bounded Parquet storage benchmark compares compression and row-group size across nested historical scales, with exact payload parity and repeated interleaved scans. Historical benchmark verified: 12 layouts, three historical prefix scales up to 1,299,165 rows, exact typed result parity, repeated interleaved trials. See [performance benchmark](docs/V1.4_PERFORMANCE.md).

## v1.5 development

Verified S3-compatible content-addressed Bronze/Silver storage on the actual pinned Silo instance: 1,299,165 rows, nine validation checks, stale ETag writer and corrupted candidate rejected. See [object storage](docs/V1.5_OBJECT_STORAGE.md). The original MinIO pull failed before integration; use the pinned maintained Silo image.

## v1.6 development

Evidence-backed dataset catalog, classification and strict proposed-contract compatibility checks. See [governance and metadata](docs/V1.6_GOVERNANCE.md). Policy declarations are not runtime access or retention enforcement.

## v2.0 release candidate

Twelve verified experimental capability groups, a searchable evidence registry, and an evidence-backed local dataset catalog. See [candidate scope and release boundaries](docs/V2.0_RELEASE_CANDIDATE.md). The registry is validated against source reports; it is not a formal release tag or deployment certification. Run `PYTHONPATH=src python -m nexus.release_index` to validate.

## Portable distribution

[Release engineering and evidence continuity](docs/V2.0_DISTRIBUTION.md) documents the history-free source snapshot, local unsigned evidence receipts and independent public CI/deployment acceptance. The original execution timestamps and provenance are retained. This is a release candidate, not an asserted formal tag or successful deployment.
