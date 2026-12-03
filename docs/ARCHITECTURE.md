# NEXUS architecture

NEXUS is a reproducible engineering portfolio, not a production trading platform. Independent bounded historical and synthetic experiments run on disposable compute rather than a continuously operating distributed service.

## Logical layers

| Layer | Scope | Technologies |
|---|---|---|
| Data plane | Source integrity, canonical events, batch and stream paths, storage and serving | Python, PyArrow, Spark, Kafka, Flink, Debezium, S3-compatible storage, Iceberg, ClickHouse, dbt, Trino |
| Control plane | Historical Airflow gate, bounded local planning, durable claims and leases, isolated infrastructure | Airflow, SQLite, Terraform, Docker |
| Evidence plane | Independent validation, lineage, report registry, read-only local evidence API, static console | OpenLineage, Python, JSON, HTML/JS |

The original historical integration exercises the shared verified Bronze/Silver source and validates reports from independently executed engines. Later labs extend coverage; there is no claim of a single end-to-end V5 production deployment.

## Engineering decisions

- Canonical key: venue, market type, symbol, aggregate-trade ID. Identical records collapse; conflicting payloads fail closed.
- Explicit timestamp unit and UTC date validation; exact Decimal(38,18), never silently round or infer source precision.
- Immutable source hashes and generation manifests. Validate before changing the publication pointer.
- Independent parity and reconciliation, not just matching aggregate row counts.
- Partition-scoped correction and snapshot recovery are bounded experiments. No general distributed transaction or exactly-once guarantee.
- Disposable compute and local admission policies keep the portfolio reproducible; caller roles are not authenticated identities.

[Four architecture decisions and trade-offs](DECISIONS.md).

## Implementation reference

[Data pipelines](PIPELINES.md) · [Data platform](DATA_PLATFORM.md) · [Quality and recovery](RELIABILITY.md) · [Platform engineering](PLATFORM_ENGINEERING.md) · [Reproduction and distribution](REPRODUCE.md)

For the contract, see [canonical aggregate-trade schema](../contracts/agg_trade.json). For detailed evidence, use the [console](https://nex-platform.pages.dev/#evidence-docs).
