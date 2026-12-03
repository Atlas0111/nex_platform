# Architecture decisions

These are retrospective ADRs documenting the current implementation and its trade-offs. Alternatives are analytical comparisons, not claims of historical trials or measurements.

## ADR-001 — PostgreSQL JDBC catalog for the remote Iceberg lakehouse

**Context.** The first Iceberg experiment used a local HadoopCatalog. The remote lakehouse adds S3-compatible object storage and independent Spark and Trino readers that need a shared catalog.

**Alternatives.** Keep HadoopCatalog for local simplicity; use a REST catalog for a service boundary; use a managed catalog such as Glue; or use PostgreSQL through the Iceberg JDBC catalog.

**Decision.** Use PostgreSQL JDBC for remote table pointers while Iceberg data and metadata remain in S3-compatible storage. The reviewed Trino experiment shares the JDBC catalog and reads the Spark-written snapshots. See [remote lakehouse](DATA_PLATFORM.md#remote_lakehouse) and [Trino serving](DATA_PLATFORM.md#trino_serving).

**What was given up.** HadoopCatalog's smaller dependency footprint; REST catalog's centralized service interface; the operational convenience of a managed catalog.

**Known costs and limitations.** PostgreSQL introduces a separate metadata service, catalog schema/version compatibility, credentials and operational responsibility. The experiments are disposable and sequential; database recovery, high availability and distributed durability were not demonstrated.

## ADR-002 — Separate lakehouse storage and analytical serving

**Context.** NEXUS exercises snapshot maintenance, partition correction and historical market aggregations. The independent Iceberg and ClickHouse workloads emphasize different access patterns.

**Alternatives.** Serve all queries from Iceberg through Trino; store and serve all data in ClickHouse; or keep Iceberg for versioned storage and ClickHouse for analytical models.

**Decision.** Keep both in independent verified paths from canonical Silver. Iceberg provides snapshot reads, schema/partition evolution and scoped file maintenance. ClickHouse/dbt provides facts and incrementally built minute/day aggregates. See [warehouse](DATA_PLATFORM.md#warehouse), [Iceberg](DATA_PLATFORM.md#iceberg) and [Trino serving](DATA_PLATFORM.md#trino_serving).

**What was given up.** The simplicity of a single storage and serving engine. The implementation does not establish a direct Iceberg-to-ClickHouse ingestion pipeline.

**Known costs and limitations.** Duplicate materialization adds storage and reconciliation effort. Incremental marts need explicit refresh semantics. There is no atomic publication across both engines. Local query benchmarks are exploratory, not evidence of general superiority.

## ADR-003 — Fail-closed publication

**Context.** Invalid source identity, schema drift, conflicting keys or invalid quantities could silently corrupt analytical aggregates. Historical data can be validated before a new generation is exposed.

**Alternatives.** Publish all rows and alert; publish only valid rows with quarantine accounting; or reject the affected candidate and retain the previous validated record.

**Decision.** Reject invalid candidates before advancing the validated generation. Independent profiling checks and isolated synthetic fault jobs verify that an invalid candidate does not replace the earlier release. See [quality and recovery](RELIABILITY.md#observability).

**What was given up.** Continued publication of partial or degraded datasets during input faults. Freshness is traded for correctness until the input is repaired and the candidate revalidated.

**Known costs and limitations.** Delayed delivery, reprocessing, operational intervention and a need to expose failed runs. The local validated record is not an atomic transaction across a mutable warehouse and other sinks.

## ADR-004 — Airflow orchestration and SQLite task leases

**Context.** Airflow coordinates the historical integration. The later local control-plane experiment explores durable task claims, expiring leases, stale completion rejection, admission policy and bounded retries.

**Alternatives.** Use Airflow alone for scheduling/retries; integrate additional control policies into Airflow; or isolate lease and policy semantics in a small local executor.

**Decision.** Keep Airflow as the historical workflow orchestrator. Treat the SQLite executor as a separate synthetic experiment, not a replacement scheduler. See [Airflow](PIPELINES.md#orchestration) and [control acceptance](PLATFORM_ENGINEERING.md#control_acceptance).

**What was given up.** A single operational scheduler and unified control state. The two implementations overlap in dependency ordering, task attempts and retry behavior; this duplication is useful for studying semantics, not necessary architecture for a production pipeline.

**Known costs and limitations.** Custom state-machine maintenance, two sources of orchestration logic, no distributed scheduler or authenticated identity. The SQLite executor runs tasks serially; resource admission estimates are not enforced CPU or memory limits. Leases fence local completion rather than arbitrary external side effects.
