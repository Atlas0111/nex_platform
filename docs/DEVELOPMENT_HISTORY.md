# Development history

Historical milestones; later verified states supersede earlier candidate labels. See the current README and release registry for current scope.

## v1.1 development

Multi-partition warehouse backfill and incremental recovery have verified historical and isolated synthetic fixture evidence: 3,125,605 canonical rows, three symbol/date partitions, 4,320 minute rows, four successful dbt builds and nine validation checks per experiment. The synthetic correction removed one target minute while preserving two unaffected partitions. Historical source values remained unchanged. See [v1.1 backfill](V1.1_BACKFILL.md). The v1.0 evidence above remains unchanged.

## v1.2 development

PostgreSQL WAL / Debezium CDC and durable SQLite materialization have verified integration evidence: 11 Kafka records, 12/12 validations, 8/8 offline tests, zero final source/sink differences, and a 9.486-second controlled connector restart and catch-up interval. The controlled synthetic table is distinct from historical market data. See [v1.2 CDC](V1.2_CDC.md).

## v1.2.1 development

Actual Debezium Kafka records feed a bounded Spark Structured Streaming lab with Iceberg and ClickHouse current-state materialization. Verified downstream integration: eleven actual Kafka records across four Spark microbatches, eleven downstream validations and four offline tests passed; a controlled post-Iceberg/pre-ClickHouse failure recovered in 4.052 seconds with zero final state differences across PostgreSQL, SQLite, Iceberg and ClickHouse. See [CDC downstream materialization](V1.2.1_CDC_DOWNSTREAM.md).

## v1.3 development

Verified runtime OpenLineage and independent Silver profiling: 1,299,165 historical rows and distinct keys, nine quality rules, 20 SDK events, four successful lineage edges, six isolated rejected fault scenarios, six offline tests, and 3.566 seconds of independent profiling. See [runtime lineage and quality](V1.3_OBSERVABILITY.md). Synthetic fault incidents are separated from historical quality results.

## v1.4 development

A bounded Parquet storage benchmark compares compression and row-group size across nested historical scales, with exact payload parity and repeated interleaved scans. Historical benchmark verified: 12 layouts, three historical prefix scales up to 1,299,165 rows, exact typed result parity, repeated interleaved trials. See [performance benchmark](V1.4_PERFORMANCE.md).

## v1.5 development

Verified S3-compatible content-addressed Bronze/Silver storage on the actual pinned Silo instance: 1,299,165 rows, nine validation checks, stale ETag writer and corrupted candidate rejected. See [object storage](V1.5_OBJECT_STORAGE.md). The original MinIO pull failed before integration; use the pinned maintained Silo image.

## v1.6 development

Evidence-backed dataset catalog, classification and strict proposed-contract compatibility checks. See [governance and metadata](V1.6_GOVERNANCE.md). Policy declarations are not runtime access or retention enforcement.

## v2.0 release candidate

Twelve verified experimental capability groups, a searchable evidence registry, and an evidence-backed local dataset catalog. See [candidate scope and release boundaries](V2.0_RELEASE_CANDIDATE.md). The registry is validated against source reports; it is not a formal release tag or deployment certification. Run `PYTHONPATH=src python -m nexus.release_index` to validate.

## Portable distribution

[Release engineering and evidence continuity](V2.0_DISTRIBUTION.md) documents the history-free source snapshot, local unsigned evidence receipts and independent public CI/deployment acceptance. The original execution timestamps and provenance are retained. This is a release candidate, not an asserted formal tag or successful deployment.

## v2.1 development

Direct Spark S3A reads and Iceberg S3FileIO storage with a PostgreSQL JDBC catalog passed actual historical integration: 1,299,165 canonical rows, ten validation flags and seven exact parity comparisons. See [remote lakehouse](V2.1_REMOTE_LAKEHOUSE.md). The private v2.1 candidate has fourteen verified capability groups. The combined synthetic maintenance workflow passed: planned files 4 to 1, retained snapshots 2 to 1, one allowlisted orphan removed, all active files preserved, stale overwrite rejected and six exact recovered rows. See [maintenance and conflict recovery](V2.1_CONFLICTS.md). The two earlier failed integration attempts remain in the development run history. The existing public v2.0.0 release remains unchanged. Packaging now derives its version from the validated registry.

## v2.2 development

Trino 480 cross-engine serving, PostgreSQL federation and a versioned UTC daily semantic contract passed actual integration (1,299,165 historical rows, nine validation checks, 128 exact sampled rows). Exact grouped counts, distinct aggregate-trade IDs, decimal measures and bounded row parity are verified by one combined workflow. See [Trino serving](V2.2_TRINO_SERVING.md). The v2.2 registry contains fifteen verified capability groups.

## v2.3 development

Apache Flink 1.20.5 event-time windows and late-event handling passed actual synthetic integration (eight inputs, five final windows, one revision, one expired late event, six validation checks). See [Flink event time](V2.3_FLINK_EVENT_TIME.md). Eighteen verified capability groups in the v2.3 candidate. [Checkpoint recovery](V2.3_FLINK_RECOVERY.md) passed real task failure and restored offset/keyed state with eight events and seven validation checks. [KafkaSource bounded replay](V2.3_FLINK_KAFKA.md) passed real two-partition Kafka integration with 12 full and 6 suffix records, six checks. Explicit offset replay is not Kafka checkpoint restoration.

## v2.4 development

[Declarative infrastructure lifecycle](V2.4_TERRAFORM.md): Terraform-managed isolated Docker network, Kafka and PostgreSQL, actual plan/apply/service probes/zero-change plan/destroy validation. Verified: [run 46617626509](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46617626509), all eleven checks.


[V3.1 multi-partition cross-engine correction and recovery](V3.1_PARTITION_RECOVERY.md): verified [run 46619531491](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46619531491), eight checks.


[V3.2 targeted Iceberg compaction](V3.2_TARGETED_COMPACTION.md): verified [run 46620922317](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46620922317), ten checks.


[V3.3 snapshot rollback and recovery](V3.3_SNAPSHOT_RECOVERY.md): verified [run 46622011671](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46622011671), nine checks.


[V4.1 local evidence API and operational telemetry](V4.1_EVIDENCE_API.md): verified [run 46623280520](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46623280520), ten checks. No public backend or persistent hosting.


[V4.2 multi-source adapters and quarantine](V4.2_SOURCE_ADAPTERS.md): verified [run 46624123917](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46624123917), eleven checks.


[V4.3 isolated API container deployment and restart](V4.3_CONTAINER_DEPLOYMENT.md): verified [run 46625200713](https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46625200713), twelve checks.


[V5.1 bounded control-plane planning](V5.1_CONTROL_PLAN.md): verified by joint PR #55 integration (run 46627093543).


[V5.2 durable local control plane and worker recovery](V5.2_CONTROL_PLANE.md): verified by joint PR #55 integration (run 46627093543).


[V5.3 control-plane admission policy](V5.3_CONTROL_POLICY.md): verified by joint PR #55 integration (run 46627093543).


[V5.4 audited control-plane execution](V5.4_CONTROL_AUDIT.md): verified by joint PR #55 integration (run 46627093543).


[V5.5 joint acceptance evidence and release handoff](V5.5_RELEASE_ACCEPTANCE.md): joint execution and candidate CI verified.


[V5.6 safe portable release upgrade](V5.6_RELEASE_UPGRADE.md): verified by PR #57 CI.
