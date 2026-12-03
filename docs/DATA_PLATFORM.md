# Storage and analytical serving

Typed Silver Parquet, independently verified warehouse and lakehouse experiments, object publication, snapshot maintenance and federated serving. Bounded local results are not a production SLA.

## Contents

- [ClickHouse & dbt models](#warehouse)
- [Iceberg snapshot lifecycle](#iceberg)
- [S3 conditional object publication](#object_storage)
- [Direct S3 lakehouse & JDBC catalog](#remote_lakehouse)
- [Trino federation & semantic contract](#trino_serving)
- [Controlled Parquet benchmark](#storage_benchmark)
- [Iceberg targeted compaction & cross-engine parity](#targeted_compaction)

## warehouse

**ClickHouse & dbt models** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/warehouse).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v0.5 — ClickHouse and dbt warehouse lab

Status: verified historical warehouse execution; public evidence promotion pending review.

## Reproduce
Use Linux, Python 3.11, Docker, ClickHouse 25.8 LTS and dbt-core 1.10.15, dbt-clickhouse 1.9.8 and dbt-adapters 1.16.7. The GitHub Actions workflow creates a temporary password and binds the HTTP port to localhost. For local use, set NEXUS_CH_PASSWORD to a fresh random value, start the broker-equivalent warehouse container using the workflow command and install requirements-warehouse.txt. Set PYTHONPATH=src.

    python -m unittest discover -s tests -p test_warehouse_oracle.py -v
    python -m nexus.warehouse --fixture --evidence data/evidence/warehouse_fixture.json
    python -m nexus.warehouse --symbol BTCUSDT --date 2025-01-02

PR builds use a six-row deterministic fixture. Dispatch **ClickHouse and dbt warehouse lab** for real data. The default archive is identical to v0.2/v0.3/v0.4. Each run uses a fresh isolated database. The container is disposed after the workflow.

## Data modeling
- Silver Parquet to staging MergeTree, then validated partition replacement into fact_agg_trades.
- Canonical event grain, sorted by symbol/event time/event ID and partitioned by UTC day/symbol.
- dbt source -> stg_agg_trades -> dim_market and mart_market_1m -> mart_market_daily. The dimension is current market identity, not SCD.
- Minute and daily facts include count, exact base quantity, quote notional at scale 36, VWAP truncated to scale 18, deterministic OHLC and maker/nonmaker base quantity.
- Decimal256 preserves product precision; an independent Python integer fixed-point oracle checks aggregate capacity and every Gold field without floating point. No fabricated zero minutes.
- dbt insert_overwrite is an experimental adapter strategy; the scope is a single nonempty symbol/day partition. Both initial build and incremental rebuild run the actual dbt tests and are reconciled to the independent oracle.

## Reliability and performance
A deliberately empty stage is rejected before replacing the serving partition. Reload the same validated data and repeat partition replacement, then run a second incremental dbt build and compare fact count, uniqueness, exact volume/notional and all Gold values. This tests identical-source idempotency, not changed or empty partition correction. Gold publication is not atomic across tables. A failed run leaves the prior public JSON intact; the warehouse is not a public serving database.

Compare count/quantity aggregation over fact rows and the minute mart. One warm-up, three timed HTTP queries, equivalent results, recorded medians. Cache and query order uncontrolled; no claim of general speedup, distributed scaling, or latency SLA. Active storage bytes exclude staging and database overhead. Report only row counts, test results, timings, model lineage, storage metadata and source fingerprint. No raw rows or financial aggregates are included in the public report.

## Evidence
The successful historical run prints JSON between NEXUS_WAREHOUSE_EVIDENCE_BEGIN/END and uploads nexus-v05-warehouse-evidence. Review source hash, row accounting, exact Gold parity, dbt test statuses and benchmark equality before promoting evidence in a separate PR. Prior ETL, Spark and streaming results remain intact.

## Verified historical execution — 2026-11-30

BTCUSDT, 2025-01-02 UTC. Source SHA-256 matches the prior ETL, Spark and streaming experiments. All 1,299,165 Silver rows were loaded into the ClickHouse fact table. The minute mart contains 1,440 rows and the daily mart contains one row. The independent fixed-point oracle matched all Gold metrics; all five warehouse validation checks passed. Both the initial and incremental dbt builds passed four models and twelve data tests. Four Python oracle tests passed. ClickHouse 25.8.33.6, dbt Core 1.10.15, dbt-clickhouse 1.9.8.

| Metric | Measured value |
|---|---:|
| Stage load including oracle | 19.514269 s |
| Fact partition replacement | 0.008097 s |
| Reload including oracle | 19.703045 s |
| Initial dbt build | 7.378728 s |
| Incremental dbt build | 6.983202 s |
| Fact scan median | 10.387 ms |
| Minute mart median | 3.107 ms |
| Fact active storage | 35,371,080 bytes |
| Minute mart active storage | 154,879 bytes |
| Total active published table storage | 35,528,178 bytes |

Equivalent count/quantity queries returned identical results. The minute mart query median was 70.1% lower, or a 3.34x speed ratio, for this particular single-node experiment. One warm-up and three measurements per strategy; OS/database caches and run order uncontrolled. These are not production SLA or general speedup claims. Initial versus incremental timings include dbt invocation and tests, and do not isolate the cost of an individual model. The identical-source rerun passed; changed/empty partition correction and cross-table atomicity remain outside this experiment.

Evidence: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46401660291

The public report is extracted from the successful historical job's printed JSON, validated against the previous archive hash and counts, all dbt model/test results, warehouse validation flags, storage metadata and benchmark medians. No raw data or financial aggregate values are published.


</details>

## iceberg

**Iceberg snapshot lifecycle** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/iceberg).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v0.6 — Apache Iceberg lakehouse

Status: historical Iceberg execution verified; evidence promotion pending review.

## Reproduce

Linux, Python 3.11, Java 17, Spark 3.5.5 and Iceberg Spark runtime 1.8.1 for Scala 2.12. Spark resolves the pinned Maven runtime. The catalog is an actual HadoopCatalog backed by a unique local filesystem warehouse, not a hand-written Parquet versioning simulator.

    pip install -r requirements-spark.txt
    export PYTHONPATH=src
    export SPARK_LOCAL_IP=127.0.0.1
    python -m nexus.iceberg_lab --fixture --evidence data/evidence/iceberg_fixture.json
    python -m nexus.iceberg_lab --symbol BTCUSDT --date 2025-01-02

The pull request workflow runs an eight-row deterministic fixture with exact decimals and both half-day slices. Dispatch **Iceberg lakehouse and snapshot lab** for the real archive. It uses the same verified Python Silver partition as previous experiments; there is no persistent warehouse or paid object store.

## Commit lifecycle

1. Create an Iceberg format-v2 table with the first half-day and identity date partitioning. Verify every canonical field against the first slice.
2. Add a nullable review_tag column and hours(event_time) partition transform. Append the remaining half-day, with a tag, preserving old data files and nulls in earlier rows. Inspect both partition spec IDs and verify full canonical multiset equality.
3. Read the original snapshot through Iceberg time travel and reconcile it to the original slice.
4. MERGE INTO one existing event, changing only a clearly synthetic review metadata tag, not price or quantity. Verify the new snapshot and read the pre-merge snapshot.
5. Roll back to the append snapshot through the Iceberg procedure. Verify restored metadata, unchanged canonical data, and that the abandoned merge snapshot remains readable.
6. Run the real binpack rewrite_data_files procedure; record rewritten and added file counts, actual bytes, snapshot lineage and post-rewrite exact parity. Do not assume compaction improves file count or query latency.

All canonical parity uses the previously tested bidirectional Spark EXCEPT ALL comparator across exact decimal, UTC timestamp, and archive fingerprint fields. Snapshot IDs are serialized as strings to avoid JavaScript integer precision loss. Evidence contains no raw trades, physical file paths or table credentials.

## Limits

Local HadoopCatalog, single-host Spark, one complete UTC day, at most five million source rows. The default historical source must contain records in both UTC half-days. The experiment verifies snapshot transactions, schema/partition evolution, time travel, a metadata-only correction and rollback, not concurrent multiwriter/object-store durability, physical disaster recovery, actual source correction, snapshot expiration, or an integrated warehouse refresh. File rewrite is deliberately forced; compaction timing includes Spark overhead and may increase file counts when evolving partition specs. No synthetic market data is mixed into the historical run. The synthetic review tag is not a source field.

Review the successful historical JSON (NEXUS_ICEBERG_EVIDENCE_BEGIN/END, artifact nexus-v06-iceberg-evidence), source hash, row accounting, snapshot IDs, parity and metadata before publishing in a separate PR. Preserve prior module evidence.

## Verified historical execution — 2026-11-30

BTCUSDT, 2025-01-02 UTC; SHA-256 matches all prior historical modules. Initial snapshot held 460,724 rows; append added 838,441 rows. All 1,299,165 canonical rows matched the independent Silver dataset in both EXCEPT ALL directions after evolution, rollback and file rewrite. All nine validation checks passed.

| Stage | Snapshot ID | Parent ID |
|---|---|---|
| Initial | 3708109291322433272 | — |
| Append | 7717469683698076851 | 3708109291322433272 |
| Metadata MERGE | 5929620805030927356 | 7717469683698076851 |
| Rollback | 7717469683698076851 | 3708109291322433272 |
| Rewrite | 342021554994137377 | 7717469683698076851 |

Rollback restored the append snapshot without a new snapshot commit; the abandoned MERGE snapshot remained queryable. The nullable review_tag was null on all 460,724 existing rows and populated on all 838,441 appended rows before the metadata correction. The two partition specs coexisted until rewrite migrated the old files to the current date/hour spec.

| Metric | Measured value |
|---|---:|
| Initial commit | 3.649198 s |
| Append commit | 3.817853 s |
| Metadata MERGE | 2.615931 s |
| Rollback procedure | 0.096417 s |
| Rewrite procedure | 4.252902 s |
| Active files before / after | 52 / 24 |
| Active bytes before / after | 28,812,728 / 25,464,072 |
| Failed rewritten files | 0 |

Active data file count decreased by 53.8% and active bytes by 11.6% for this single-node lab. Old snapshots are retained; these are not total disk reclamation figures. The rollback duration excludes the subsequent 9.242385-second canonical verification and is not a disaster recovery SLA. No market values were modified.

Evidence: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46403398430

Public JSON is derived from the successful historical log and checked against prior source hashes, row accounting, snapshot ancestry, schema/partition evolution, rewrite counts and exact parity. Existing ETL, Spark, Kafka and warehouse evidence remains intact.


</details>

## object_storage

**S3 conditional object publication** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/object_storage).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v1.5 — S3-compatible object storage and conditional release

Status: actual Silo S3 integration verified in workflow 46573385412.

Use an ephemeral single-node Silo container (community-maintained MinIO fork) and boto3 on a GitHub-hosted Linux runner. Store verified Bronze ZIP and Silver Parquet bytes under content-addressed SHA-256 keys, plus a content-addressed JSON manifest. Conditional If-None-Match prevents accidental overwrites; on conflict, download and verify existing bytes. The current manifest pointer is published with If-None-Match for initialization or If-Match for replacement, using the opaque ETag as the compare-and-swap token rather than a content checksum. All referenced bytes are independently downloaded and SHA-256 verified before pointer publication. Exact historical BTCUSDT 2025-01-02 source identity and row accounting are preserved. Single-object 64 MiB and two-million-row limits apply; no multipart uploads.

A separate synthetic partition verifies identical artifact retry, staged correction, interrupted publication before pointer update, sequential stale ETag conflict, old-generation readability, same-manifest retry and checksum rejection. The invalid candidate is isolated in the fixture namespace. This tests actual server-enforced conditional requests but not concurrent stress, arbitrary writers, process-death recovery or bucket policy immutability. The pointer is one object, not a multi-object transaction. Local ETL still creates Bronze and Silver before upload; Spark/Iceberg do not yet read directly from S3. No AWS account, durable cloud deployment or production SLA is required.

## Reproduce

PR CI uses only existing ETL dependencies and an in-memory protocol double with five tests. Run **S3-compatible object storage and publication** manually from main for actual Silo validation. Report marker NEXUS_OBJECT_STORAGE_BEGIN/END and artifact nexus-v15-object-storage-evidence contain counts, digests and validation outcomes only. Credentials and market data are not published. Review before promoting evidence. Existing v1.4 historical benchmark remains independently dispatchable.

References: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html and https://www.min.io/blog/leading-the-way-minios-conditional-write-feature-for-modern-data-workloads

## Distribution repair

Workflow 46571823618 failed before integration because the original Quay image could not be pulled (unauthorized). Switch to the maintained Pigsty Silo release and pin the published image digest. Reference: https://silo.pgsty.com/compatibility/versions/ . The unchanged conditional PUT and checksum tests must succeed against the actual S3 API; the replacement backend was subsequently verified. No failed run is promoted.

## Verified execution — 2026-12-01 UTC

Workflow: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46573385412

The pinned Silo image was successfully pulled and its published digest matched the runtime pull log. Actual S3 conditional publication, read-back SHA-256 validation and all nine checks passed. Bronze: 19,186,271 bytes. Silver: 26,848,474 bytes; 1,299,165 canonical rows. The source SHA-256 and logical generation match the historical baseline; the Silver file hash is specific to this execution and is not asserted equal to other runs (ingestion metadata may differ). The isolated single-row correction preserved the prior generation, rejected one stale ETag writer and one corrupt candidate, and verified same-manifest retry. No production durability or multi-object atomicity claim.


</details>

## remote_lakehouse

**Direct S3 lakehouse & JDBC catalog** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/remote_lakehouse).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v2.1 — Direct object-store lakehouse

Status: verified historical integration; related maintenance fixtures also passed in workflow 46604629533.

The v1.5 object storage experiment verified remote Bronze/Silver bytes and conditional publication, but Spark and Iceberg still consumed local storage. This lab publishes the verified historical Bronze/Silver manifest into a disposable Silo bucket. Spark reads the actual content-addressed Silver Parquet object over Hadoop S3A. Iceberg uses S3FileIO for remote table data and metadata, and a separate PostgreSQL JDBC catalog for table pointers. Avoid HadoopCatalog rename semantics on an object store. Spark 3.5.5, Hadoop 3.3.4, Iceberg 1.8.1, PostgreSQL 16.6 and JDBC 42.7.5 are fixed; the Silo image digest is retained from the verified v1.5 run. The combined runtime dependencies passed actual integration.

Validate the entire canonical multiset against verified local Silver (up to two million rows). Commit the two UTC half-day slices, read the first snapshot after append, reload through a new uncached SparkSession, check remote data and metadata-log object HEAD requests, roll back and restore the appended snapshot. Check exact bidirectional canonical parity in each phase. The catalog reload is not a driver restart, PostgreSQL recovery or distributed concurrency test. No AWS deployment, cluster throughput or production availability claim.

The PR runs only offline guards in the existing unified CI. After successful exact-head CI and explicit merge, dispatch **Direct S3 Spark and Iceberg JDBC lakehouse** once on main. A single standard Linux runner has a 15-minute hard timeout. Retain the small JSON report for seven days; archive it in the next batched evidence PR only if the actual run and every validation pass. No automatic historical reruns, background service or paid runner. The public v2.0.0 repository and deployed site stay unchanged until a reviewed stable update.

References:
- https://hadoop.apache.org/docs/r3.3.4/hadoop-aws/tools/hadoop-aws/index.html
- https://iceberg.apache.org/docs/1.8.1/aws/
- https://iceberg.apache.org/docs/1.8.1/spark-configuration/

## Verified historical execution

Workflow 46597540958: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46597540958

The run processed 1,299,165 canonical rows with zero duplicates or rejects. All ten validation flags and seven bidirectional canonical parity comparisons passed. Initial/rolled-back rows: 460,724; appended/restored rows: 1,299,165. Four active remote data files (37,842,620 bytes) and two metadata-log files (8,646 bytes) were verified via HEAD. Job elapsed 234 seconds including setup and cleanup. This is not a production benchmark or a physical storage total. The source commit, actual timestamp and unsigned archived receipt are preserved in frontend/data/evidence/46597540958.json.


</details>

## trino_serving

**Trino federation & semantic contract** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/trino_serving).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v2.2 — Trino cross-engine lakehouse serving

Status: verified historical integration. The public stable portfolio remains unchanged.

A single bounded Linux runner creates a disposable S3-compatible bucket and PostgreSQL JDBC catalog, stages verified historical BTCUSDT Silver, and writes two Iceberg snapshots with Spark 3.5.5. Trino 480 uses the same JDBC catalog name and the V0 catalog schema already used by the verified Spark integration; its native S3 file system reads the same Iceberg data and metadata. A separate PostgreSQL connector joins a two-row synthetic buyer-is-maker dimension. No permanently running service or cloud account.

The versioned contracts/serving_metrics.json defines the canonical UTC daily group (venue, market_type, symbol, event_date, buyer_is_maker), row count, distinct aggregate-trade ID count within the group, exact base quantity and price extrema. An allowlisted compiler produces read-only Spark and Trino queries; snapshot IDs must be bounded positive integers. The actual scoped group records and contract SHA-256 are included in evidence. Exact distinct ID count must equal row count in every group; this counts aggregate-trade events, not individual underlying trades. Do not interpret buyer-is-maker as trade direction. Compare current and first-snapshot metrics against Spark, require exact group coverage and total row accounting, then check federated metrics and 128 ordered rows on five canonical fields. Decimal values cross the HTTP boundary as strings. This is exact aggregate parity and a bounded row sample, not full historical row-level reconciliation or a speed benchmark.

The new manual workflow uses one standard runner, 15-minute timeout, ephemeral generated credentials, localhost-only published ports, a dedicated Docker network and 7-day JSON evidence retention. Offline guards run in existing CI. The Trino image is version-pinned, not digest-pinned; actual runtime version must match. Record the integration report only when every check passes. No automatic historical reruns.

References:
- https://trinodb.github.io/docs.trino.io/480/object-storage/metastores.html
- https://trinodb.github.io/docs.trino.io/480/object-storage/file-system-s3.html
- https://trinodb.github.io/docs.trino.io/480/connector/postgresql.html

Compatibility: pin Trino 480 before the first integration because its release notes include a fix for reading Iceberg V0 JDBC catalog tables. See https://trino.io/docs/current/release/release-480.html. No change to the verified Spark/Iceberg version. This pin is not itself evidence of successful interoperability. The same manual workflow exercises the semantic contract, with no extra integration run required.

## Verified execution

Workflow 46609063616: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46609063616. Completed 2026-12-01T08:43:00.482849+00:00. Trino 480 and Spark 3.5.5 agreed on all nine checks, including 1,299,165 current and federated rows, 460,724 initial-snapshot rows, distinct IDs per group and exact decimal measures. Zero discrepancies among 128 ordered five-field samples. Job elapsed 165 seconds including setup and cleanup. Unsigned receipt: frontend/data/evidence/46609063616.json. No full historical row-level parity or speed claim.


</details>

## storage_benchmark

**Controlled Parquet benchmark** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/storage_benchmark).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v1.4 — Controlled storage and scan benchmark

Status: historical benchmark verified in workflow 46571815271; public evidence included.

## Scope

Extend the earlier Spark, ClickHouse and Iceberg experiments with a controlled Parquet storage benchmark rather than rerunning every engine. Use the verified BTCUSDT 2025-01-02 Silver partition, check its SHA-256, retain four typed columns (trade ID, UTC microseconds, exact price and quantity) and sort once by event time and trade ID. Compare nested 100k, 500k and full-partition prefixes, capped at two million source rows. Prefixes have different distributions; do not treat them as randomized scale samples.

At each scale write a 2×2 factorial layout: Snappy/ZSTD (library defaults), 16,384/131,072 rows per group, dictionary encoding and statistics enabled. Verify full ordered typed payload equality against the original projection. Record file bytes, row-group count, write wall and CPU time. Construct a fixed time interval from the middle to the next 5% rank within each scale, retaining all ties; both query methods must return exactly the same ordered rows and decimal values. Compare full projected read followed by filtering against dataset predicate pushdown. One warm-up per query/layout, three measured interleaved seeded randomized rounds. Store every trial and wall/CPU medians. Parquet metadata determines candidate groups and rows from min/max statistics; those counts are estimates, not physical bytes read.

Single Linux runner, warm/mixed filesystem cache (no cache flush), single-threaded Arrow scans, one timed write per layout. Whole-process peak RSS includes ingestion, transformation and benchmarking, and cannot establish per-query memory usage. No distributed scalability, cold-cache or production SLA claim.

## Reproduce

Ordinary PR CI runs tiny real PyArrow fixtures in the existing offline regression job. No extra integration environment, service or automatic historical run. Dispatch **Parquet storage and scalability benchmark** on main once after merge. The artifact nexus-v14-storage-benchmark-evidence and NEXUS_STORAGE_BENCHMARK_BEGIN/END markers record actual measured evidence. Promote only after source identity and parity verification. Preserve earlier Spark, ClickHouse, Iceberg and all other measurements; do not combine unrelated elapsed times into a speedup.

## Verified execution — 2026-12-01 UTC

Workflow: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46571815271

All 12 layouts and both query strategies preserved exact ordered typed results at 100,000, 500,000 and 1,299,165 rows. Four logical CPUs, PyArrow 19.0.1. At the full scale, the predicate returned 64,969 rows. ZSTD/16,384-row groups reduced median projected scan wall time from 44.340866 ms to 7.173116 ms (83.8% lower) within that layout. Five of eighty row groups were eligible according to metadata; this is not measured bytes read. ZSTD/131,072 produced 15,078,296 bytes versus Snappy/131,072 at 22,570,864 bytes. All raw trials are retained in the public snapshot. Process peak RSS was 556,316 KiB across ingestion and all experiments, not per-query memory. No universal or production speedup claim.


</details>

## targeted_compaction

**Iceberg targeted compaction & cross-engine parity** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/targeted_compaction).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V3.2 — Targeted Iceberg compaction

Status: verified integration.

Reuse the verified V3.1 Spark/Iceberg/Trino environment. Four bounded append batches form six date/symbol partitions with four small data files each. Execute the real Iceberg binpack rewrite on one partition using an explicit predicate. Check the rewrite result, before/after file inventories, and exact identity and metadata of all untouched files. Hash file paths before exporting. Verify all 24 fixture records, including decimal precision, in both current and retained prior snapshots with Spark and Trino.

Acceptance: expected four-to-one target file reduction, 24-to-21 total file reduction, no change in the other five partitions, exact seven-field row parity, and two distinct snapshots. Record actual metadata sizes and rewrite duration, with no speedup claim. One standard runner, 15-minute timeout, synthetic data only and seven-day evidence retention. Execute **Targeted Iceberg compaction** once after merge. No historical reruns, paid infrastructure, or public release update.

## Verified execution

Run 46620922317: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46620922317. All ten checks passed at 2026-12-01T09:54:28.974164+00:00. Target files 4 to 1; total files 24 to 21; active file bytes 55,207 to 48,438; rewrite duration 0.72879548 seconds. Untouched file identities and exact row parity verified. Unsigned receipt: frontend/data/evidence/46620922317.json. Synthetic fixture only, not production performance.


</details>

## Query execution evidence

Planned supplemental experiment: use real BTCUSDT complete UTC archives, starting with 2025-01-02 and extending up to seven daily partitions. Target roughly ten million rows (8–12 million acceptance band), without synthetic expansion. Equivalent fact/minute/day count and quantity queries are checked against the independent Decimal oracle. A fixed unique query ID per trial, SYSTEM FLUSH LOGS before and after, disabled query/condition caches, explicit cold mark-cache eviction and warm query priming, three repetitions per condition, original QueryFinish counters and medians are retained. OS page cache is uncontrolled. Sorting key comparison uses identical single-partition data and granularity; actual EXPLAIN indexes and read ratios are recorded, including any null result. Incremental marts and full rebuild are checked against the exact oracle and each other. Builds are timed end-to-end; active storage bytes and refresh semantics are shown independently of query duration.

## Modeled storage and capacity

Planned calculation, not a bill: retrieve the current first-tier S3 Standard OnDemand price from the [AWS Price List](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-1/index.json), recording retrieval time, catalog hash, SKU, rate code, effective date and unit. AWS bills storage in binary GB (GiB). Scale each measured Bronze/Silver object, active Iceberg compaction state and ClickHouse table independently by 10, 100 and 1000; do not add overlapping layers or before/after states. Cost = bytes / 2^30 × price for a full month. Replicated layout scales observed objects/data files/parts; a 128 MiB target yields an optimistic packing lower bound, not a prediction across partition boundaries. Small files increase metadata and listing overhead; lifecycle decisions should preserve required rollback snapshots, expire them explicitly before deleting orphan data, and balance access frequency against minimum-duration and retrieval fees. ClickHouse S3-equivalent values are illustrative, not hosting estimates. No compute, request, transfer, retrieval, tax, replication or discounts included. [AWS billing units and rates](https://aws.amazon.com/s3/pricing/).
