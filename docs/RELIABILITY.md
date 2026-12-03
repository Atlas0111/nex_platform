# Quality, lineage and recovery

Exact reconciliation and isolated faults. Recovery of local state and snapshots does not imply general distributed exactly-once semantics.


## Failure stories

### CDC downstream recovery

[Archived execution 46564831093](https://nex-platform.pages.dev/#evidence-docs/cdc_downstream). The synthetic PostgreSQL capture produced 11 source records. Microbatch 1 (3 records) was interrupted after the Iceberg commit and before the ClickHouse write. The checkpoint commit was absent at failure. Replaying the batch retained the same query ID and committed the checkpoint. The final PostgreSQL, SQLite, Iceberg and ClickHouse states each contained 3 rows, with zero state differences against PostgreSQL. The result is logical state reconciliation after a controlled partial write, not cross-sink atomicity.

### Fail-closed quality publication

[Archived execution 46567518242](https://nex-platform.pages.dev/#evidence-docs/observability). The historical Silver scan profiled 1,299,165 rows. The successful publication job was followed by isolated synthetic faults. The duplicate-key fixture failed the `unique_key` rule, emitted a FAIL lifecycle with no output datasets, and preserved the prior release record byte-for-byte. All 6 fault profiles preserved the previous release. The experiment protects the local publication record; it does not demonstrate an atomic transaction across external sinks.


## Contents

- [Runtime lineage & independent quality](#observability)
- [Iceberg pruning, lifecycle & conflict recovery](#lakehouse_maintenance)
- [Flink checkpoint & keyed-state recovery](#flink_recovery)
- [Spark/Iceberg multi-partition correction & Trino snapshot parity](#partition_recovery)
- [Iceberg main snapshot rollback & restoration](#snapshot_recovery)
- [Governance and metadata](#governance)
- [Partition pruning](#pruning)
- [Snapshot lifecycle](#lifecycle)

## observability

**Runtime lineage & independent quality** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/observability).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v1.3 — Runtime lineage and data quality observability

Status: runtime SDK integration and historical execution verified; evidence promotion pending review.

## Scope

Instrument actual Python ingest, normalize, profile and publish operations using the OpenLineage Python SDK (HTTP transport). A disposable loopback collector persists the received event ledger and validates lifecycle and dataset edges. START and COMPLETE are paired by run UUID; a rejected quality gate emits FAIL with no output. The four successful jobs produce four edges. Six isolated synthetic faults each produce a failed job, not a real historical incident. The collector is a bounded lab, not Marquez or an always-on metadata service. No automatic Airflow, Spark or dbt integration is claimed.

Independently scan the committed Parquet after verifying its SHA-256. Compare the ordered Arrow field/type fingerprint with a fixed Silver schema contract; count actual rows, nulls, exact distinct canonical keys (disk-backed SQLite), positive decimals, source identity, trade-ID order, UTC partition and timestamp consistency. Compute exact decimal min/max and event-time bounds. The interval from last event to UTC day end measures historical coverage, not upstream availability or live freshness. Batch size 25,000; maximum five million rows. Schema mismatch fails before the scan. Nulls fail independently rather than silently coercing values.

Fault fixtures change only a separate single-row Parquet file: type drift, null quantity, duplicated key, zero quantity, wrong source hash and out-of-day timestamp. Each fault must hit its expected rule, leave the previously validated release record byte-identical, and produce no successful output lineage. This is local release-record isolation, not a distributed transaction.

## Reproduce

Run the **OpenLineage and data quality observability** workflow. PR CI runs offline tests and a deterministic synthetic fixture through the real SDK. Dispatch from main for BTCUSDT 2025-01-02, with an independent historical profile plus isolated fault profiles. The historical source must match the existing v1.0 baseline. Artifact nexus-v13-observability-evidence contains the sanitized report and the actual runtime event ledger; no raw data or credentials. Review the NEXUS_OBSERVABILITY_EVIDENCE_BEGIN/END markers before promoting historical evidence.

Local: install requirements-observability.txt, set PYTHONPATH=src, and run python -m nexus.observability --fixture with fresh paths. Remove --fixture for the bounded historical experiment. The HTTP collector shuts down after each run.

Reference: https://openlineage.io/docs/client/python/usage/

## Verified execution — 2026-12-01 UTC

Workflow: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46567518242

OpenLineage Python SDK 1.55.0. The independent scan of BTCUSDT 2025-01-02 verified 1,299,165 rows and exactly 1,299,165 distinct canonical keys, with zero nulls across 16 fields, zero duplicates/rejections and zero measured rule violations. All nine quality rules passed. Profiling took 3.566322 seconds, excluding upstream download, transformation, checksum verification and release. The original source SHA-256 and Silver generation match the v1.0 baseline. The observed Arrow schema SHA-256 is b48739237c7c2dee02d9b50ca5cdcb0a2b584af6d0e557bf48cd480da589601c.

The first event was 0.113701 seconds after UTC day start; the last event was 0.320340 seconds before the next UTC day. This measures historical event-time coverage, not live freshness, ingestion delay or completeness of the upstream exchange. Exact observed price range: 94392 to 97839.5; quantity range: 0.00001 to 18.89042. These are dataset profile extrema, not market forecasts.

| Runtime job | Observed input | Observed output | Outcome |
|---|---|---|---|
| ingest | source.archive | bronze.archive | COMPLETE |
| normalize | bronze.archive | silver.parquet | COMPLETE |
| profile | silver.parquet | quality.report | COMPLETE |
| publish | quality.report | validated.release | COMPLETE |

The collector received 20 SDK events for ten paired job lifecycles: four successful jobs and six deliberately failed fault jobs, creating four successful lineage edges. All six isolated faults (schema drift, null quantity, duplicate key, nonpositive quantity, incorrect source hash and out-of-day timestamp) hit their expected quality rules, emitted FAIL without output and preserved the prior release record. The separate offline integration fixture also passed, as did all six unit tests. The incident register represents controlled tests, not historical production incidents. Runtime lineage is explicit Python instrumentation only; no Marquez service, automatic Airflow/Spark/dbt instrumentation or production monitoring is claimed.


</details>

## lakehouse_maintenance

**Iceberg pruning, lifecycle & conflict recovery** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/lakehouse_maintenance).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v2.1 — Optimistic write conflict and recovery

Verified synthetic integration. Use a separate synthetic four-row Iceberg table. Prepare a real Java OverwriteFiles transaction with validateFromSnapshot and validateNoConflictingData, then append two new rows before the stale transaction commits. Require Iceberg ValidationException, check the winner snapshot survives, re-read the new state and commit a fresh overwrite with the intended correction while preserving both appended rows. Verify exact full-row multiset parity. This is deterministic overlapping transaction lifetime interleaving, not simultaneous threads or multi-node stress.

The shared manual **Iceberg pruning lifecycle and write conflicts** workflow runs all three synthetic maintenance labs with one Spark/Silo/JDBC runtime, a 15-minute hard timeout and seven-day report retention. Do not dispatch before the base direct S3 integration is verified and the consolidated PR passes. All three experiments passed; evidence is archived in the private release candidate. See docs/V2.1_PRUNING.md and docs/V2.1_LIFECYCLE.md.
Reference: https://iceberg.apache.org/javadoc/1.8.1/org/apache/iceberg/OverwriteFiles.html


Verified integration: workflow 46604629533 (https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46604629533); completed 2026-12-01T08:12:32.713149+00:00. Archived unsigned evidence: frontend/data/evidence/46604629533.json. The three isolated fixtures ran on a single disposable runner in 92 seconds including setup and cleanup. The actual stale overwrite was rejected, the winning append preserved, and six recovered rows matched the expected multiset exactly. No multi-node concurrency claim.


</details>

## flink_recovery

**Flink checkpoint & keyed-state recovery** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/flink_recovery).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v2.3 — Flink checkpointed source and keyed-state recovery

Status: verified synthetic task recovery.

Use the existing pinned Flink 1.20.5 Java 17 runtime. The eight-event bounded fixture emits a four-event prefix (two events per key) under the source checkpoint lock, records the offset in operator ListState, then waits for a real completed checkpoint notification containing the prefix. Only then inject one source task failure. The restart policy permits one restart. The source must restore offset four on attempt one and emit only the remaining four events. The keyed operator stores running count, integer quantity and last ID in managed ValueState, rejects missing/duplicate IDs, and emits final state only at the last event per key.

Acceptance: actual completed-checkpoint/failure marker precedes restore marker, restored offset is four, one restart, two exact keyed outputs, eight rows and 44 quantity units in total. The independent Python verifier recomputes the expected groups; its fixture tests do not establish actual Flink behavior. Local filesystem checkpoint storage, 200 ms interval, one concurrent checkpoint, 30 second checkpoint timeout, 60 second bounded wait, parallelism one. One standard runner with a 12-minute hard cap and seven-day JSON evidence retention.

This is same-job task restart at a completed checkpoint boundary. It does not test speculative post-checkpoint event replay, Kafka consumer recovery, JobManager or host failure, external transactional sinks, multi-worker durability or end-to-end exactly-once. No additional historical workload or previously verified event-time rerun.

References: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/ and https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/stateful-stream-processing/.

## Verified execution

Workflow 46614080306: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46614080306. Completed 2026-12-01T09:12:27.179798+00:00. Checkpoint 1 completed with offset 4; one injected source failure, restored offset 4 on attempt 1, eight recovered events, 44 conserved quantity units, and seven passed checks. Runner elapsed 29 seconds. Unsigned receipt: frontend/data/evidence/46614080306.json. Same-job local task recovery only; no Kafka checkpoint or transactional external sink claim.


</details>

## partition_recovery

**Spark/Iceberg multi-partition correction & Trino snapshot parity** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/partition_recovery).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V3.1 — Multi-partition cross-engine correction and recovery

Status: verified integration.

A single standard runner reuses the pinned Spark 3.5.5 / Iceberg / Trino 480 JDBC-catalog and S3-compatible deployment from V2.2. Generate a deterministic synthetic fixture of 24 records across six date/symbol partitions. Write the initial Iceberg snapshot, replace exactly one partition using Spark dynamic overwrite, alter one price at 18-digit decimal scale, and verify the current and initial snapshots. Trino reads both snapshots through the shared catalog. Full seven-field fixture multiset comparisons and distinct-key checks detect changed, dropped, duplicated or cross-partition rows. The prior snapshot remains queryable; this is time travel, not a failover or actual restoration of the main pointer.

Run the manual **Multi-partition cross-engine recovery** workflow after merge. One 15-minute standard runner, seven-day sanitized JSON report. No historical download, permanent infrastructure, production claim, or automatic rerun. Evidence is registered only after actual success.

V3 remaining: targeted lakehouse optimization and measured multi-partition performance/recovery. V4: deployment, monitoring, APIs and multi-source adapters. V5: unified control plane, governance and bounded resource scheduling.

## Verified execution

Run 46619531491: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46619531491. All eight checks passed at 2026-12-01T09:46:13.982503+00:00. Six partitions, 24 rows, one corrected row and exact Spark/Trino snapshot parity. Unsigned receipt: frontend/data/evidence/46619531491.json.


</details>

## snapshot_recovery

**Iceberg main snapshot rollback & restoration** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/snapshot_recovery).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V3.3 — Snapshot rollback and recovery

Status: verified integration.

Reuse V3.1 preparation and the verified disposable JDBC/S3/Spark/Trino environment. Start from the corrected snapshot, execute the actual Iceberg rollback_to_snapshot procedure to the original snapshot, then set_current_snapshot to restore the corrected snapshot. Read the current main reference and all 24 rows through Spark and Trino at each phase. Verify the exact price correction, partition row conservation, both retained snapshot IDs and bounded current-read visibility. Trino retries only if the observed data matches the other known snapshot; malformed or unexpected rows fail immediately.

One standard runner, 15-minute timeout, seven-day evidence retention. Visibility duration measures client reads plus retries after Spark verification, not time from commit, service downtime or production RTO. No historical downloads, concurrent writers or automatic rerun. Execute **Iceberg snapshot rollback and recovery** after merge.

## Verified execution

Run 46622011671: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46622011671. All nine checks passed at 2026-12-01T10:01:03.745580+00:00. Corrected, rolled-back and restored current reads each succeeded on the first attempt (1.478629, 0.311318 and 0.211718 seconds respectively). Both snapshot IDs retained; exact Spark/Trino row parity. These are observed query durations, not production RTO. Unsigned receipt: frontend/data/evidence/46622011671.json.


</details>

## governance

**Governance and metadata**.

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v1.6 — Evidence-backed metadata and contract governance

The catalog derives five observed dataset identities and four lineage edges from the verified v1.3 runtime report. It joins the actual Silver schema and row accounting with an explicit local classification, steward-role label, retention intent and publication policy. The dataset names are stable logical identifiers rather than physical endpoints. Row count is shown only where independently observed; unknown counts remain null. Synthetic failed jobs do not create successful edges.

The public release gate recomputes the catalog from verified lineage plus contracts/silver_schema_v1.json and contracts/catalog_policy.json. Missing registrations, unknown classifications, raw payload publication, cycle, duplicate edge, schema mismatch, observed null violations and tampered derived metadata fail validation. The strict proposed-contract compatibility check permits only appended nullable fields with an increased version; existing field order, keys, types and nullability cannot change. This is a deliberately conservative consumer policy, not Avro/Schema Registry compatibility or an automated migration system.

Run PYTHONPATH=src python -m nexus.governance to validate the current catalog, or supply --proposed path/to/contract.json to check a proposed version. The proposed-contract command returns a nonzero exit status for incompatibility. Tests use the verified local snapshot and isolated in-memory mutations. No new hosted service or integration job is required.

Steward labels describe design responsibility, not actual organization roles. Retention labels are declarations, not enforced deletion. The publication policy validates catalog metadata, not S3 access permissions or legal compliance. No DataHub, Atlas, automated access enforcement or column-level lineage is claimed.

## Responsive portal regression

Initial V1.6 browser validation rejected horizontal overflow on the 390px Data Platform route. Long digest text now wraps within panels, lineage grid tracks can shrink, and wide tables remain locally scrollable. Browser regression retains the original document-width assertion and adds overflow diagnostics and catalog wrapper checks.


</details>

## pruning

**Partition pruning**.

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v2.1 — Partition pruning

Verified synthetic integration. Use a separate 24-row synthetic Iceberg table with four identity partitions and query one partition. Count all and filtered planned files via Iceberg TableScan.planFiles, check candidate subset and exact bidirectional Spark row parity. File planning is not physical I/O, network traffic or a latency benchmark. The shared disposable remote catalog/storage integration passed.


Verified integration: workflow 46604629533 (https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46604629533); completed 2026-12-01T08:12:32.713149+00:00. Archived unsigned evidence: frontend/data/evidence/46604629533.json. The three isolated fixtures ran on a single disposable runner in 92 seconds including setup and cleanup. Four planned files reduced to one (75% fewer candidates), with six exact matched rows out of 24. This is not a physical I/O or latency measurement.


</details>

## lifecycle

**Snapshot lifecycle**.

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v2.1 — Snapshot and orphan lifecycle

Verified synthetic integration. Only a disposable synthetic table may be mutated. Create an initial four-row snapshot, overwrite with four distinct values, expire the explicit old snapshot while retaining the current one, and check row parity and active file existence. Stage one orphan in a dedicated table subdirectory. Use the Iceberg Java Action API with actual S3 listing timestamps and a no-op deletion consumer; refuse deletion unless the candidate set is exactly the deliberately created object. Delete only that object through the S3 API and independently verify its absence. The SQL procedure's minimum retention guard is not modified. This fixture does not establish a production retention policy. The isolated future timestamp cutoff is not suitable for production or concurrent writes. Never run this lab on a shared table, bucket or production data. No physical byte-reclamation claim.
Reference: https://iceberg.apache.org/docs/1.8.1/spark-procedures/

Compatibility note: integration run 46600980031 reached lifecycle after pruning returned successfully but failed on the Iceberg 1.8.1 CALL argument parser. Use SparkActions.expireSnapshots(table).expireSnapshotId(long).execute() instead; require the retained snapshot to remain current immediately before expiration and verify the exact remaining snapshot set afterward. Phase markers are diagnostic only; no maintenance report is published until every phase passes. Reference: https://iceberg.apache.org/javadoc/1.8.1/org/apache/iceberg/spark/actions/ExpireSnapshotsSparkAction.html

Run 46603261619 confirmed four planned files reduced to one, six exact matched rows, and successful explicit snapshot expiration. Orphan discovery failed before execution because the callback helper was imported from py4j.java_gateway instead of pyspark.java_gateway. Use the PySpark helper and verify a non-destructive Java Consumer callback with ArrayList.forEach before Iceberg invocation. The consumer records all requested paths; only the known staged object may be deleted after result and callback allowlists match. Each independent lab is attempted even if another raises; the combined report remains fail-closed and is written only if all pass. See https://spark.apache.org/docs/3.5.5/api/python/ and https://iceberg.apache.org/javadoc/1.8.1/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.html.


Verified integration: workflow 46604629533 (https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46604629533); completed 2026-12-01T08:12:32.713149+00:00. Archived unsigned evidence: frontend/data/evidence/46604629533.json. The three isolated fixtures ran on a single disposable runner in 92 seconds including setup and cleanup. Two snapshots reduced to one, four active rows matched exactly, one orphan was discovered and deleted, and all referenced active files remained accessible.


</details>
