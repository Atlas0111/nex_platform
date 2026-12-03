# Data pipelines

Historical ingestion and replay, Airflow orchestration, and controlled CDC and Flink experiments. The same source events can appear in several independent experiments; never sum them as unique input.

## Contents

- [Ingestion & canonical Silver](#ingestion)
- [Spark batch processing](#spark)
- [Kafka replay & checkpoint recovery](#streaming)
- [Integrated Airflow reliability](#orchestration)
- [Multi-partition backfill](#backfill)
- [PostgreSQL WAL capture](#cdc)
- [CDC downstream materialization](#cdc_downstream)
- [Flink event-time windows & late data](#flink_event_time)
- [Flink KafkaSource bounded offset replay](#flink_kafka)
- [Multi-source adapters & fail-closed quarantine](#source_adapters)

## ingestion

**Ingestion & canonical Silver** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/ingestion).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v0.2 — ETL and orchestration

Status: offline CI and historical Airflow execution passed; evidence promotion pending review.

Run on Linux or Codespaces with Python 3.11. No persistent services are required.

    pip install -r requirements-etl.txt
    PYTHONPATH=src python -m unittest discover -s tests -v
    PYTHONPATH=src python -m nexus.etl --symbols BTCUSDT --start 2025-01-02 --end 2025-01-02

The CLI supports inclusive date ranges and up to seven symbol/date partitions. Repeat with the same local data directory to verify cache hits. The source checksum is fetched again on every attempt so corrected archives create a new generation. Raw ZIPs are never extracted to arbitrary paths. SQLite tracks unique event IDs within each partition and Parquet is written in bounded batches with decimal(38,18), UTC timestamps and Zstandard compression. A versioned manifest pointer is committed only after validation; invalid or conflicting rows fail the partition. Failed attempts retain sanitized metadata, not raw rows.

## Airflow

After the workflow reaches the default branch, dispatch **ETL and Airflow evidence** with a complete date and symbol. It installs Airflow 2.11.0 with official Python 3.11 constraints, initializes a temporary metadata DB, and executes market_daily via dags test. Four tasks: discover, fetch_and_verify, normalize_and_validate, export_metrics. No scheduler or webserver. Airflow metadata is discarded with the runner. Installation compatibility and actual execution were verified in historical run 46392654808.

## Evidence and release

Download the nexus-v02-evidence artifact only from a successful historical workflow. Review source date, hash, counts, quality and execution mode before copying snapshot.json into frontend/data/snapshot.json and committing it in a reviewed PR. The website continues to show unmeasured values until then. The record count and throughput describe newly transformed rows only; cached partitions are excluded. Storage bytes cover raw and Parquet files for requested partitions, not all disk usage. Quality pass rate describes input validation for successful partitions, not historical SLA. No success-rate or automated-test metric is fabricated.

## Limitations

Local files and POSIX locks only; do not run concurrent historical CLI writers against the same data directory. Per-partition atomic pointer publication is not a cross-partition transaction. Retry and archive size limits are intentionally conservative. A socket timeout is not a global download deadline; the workflow has a 30-minute job timeout. Raw bytes are bounded in memory; dedup keys are disk-backed. A missing archive fails rather than fabricating zero activity. Automatic rolling seven-day revalidation, row quarantine payloads, persistent cross-run cache, scheduler/backfill semantics and warehouse publication are not implemented. Airflow DAG takes one partition per run; CLI provides bounded multi-partition backfill. Spark replaces the reference normalization path in v0.3. No evidence has been published by this code change alone.

## Verified historical execution

- Source: BTCUSDT, UTC 2025-01-02.
- Input/output: 1,299,165 aggregate-trade events; zero duplicate and rejected rows.
- Silver transform: 34.357722 seconds, 37,812.9 input events/s (excludes download and setup).
- Archive: 19,186,271 bytes; Parquet: 26,848,474 bytes.
- Eight mandatory validation rules passed; this is not an uptime or long-term quality SLA.
- Offline CI: 16 passing tests. Historical run: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46392654808
- CI: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46391433468
- Evidence was extracted from the JSON printed by the successful job, with counts reconciled and source links added. The raw archive and generated Parquet remain outside Git.


</details>

## spark

**Spark batch processing** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/spark).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v0.3 — Spark batch processing and performance lab

Status: Spark fixtures and historical execution verified; evidence promotion pending review.

## Execution

Use Python 3.11, Java 17, Linux and PySpark 3.5.5. No permanent cluster is required.

    pip install -r requirements-spark.txt
    export PYTHONPATH=src
    export SPARK_LOCAL_IP=127.0.0.1
    python -m unittest discover -s tests -p test_spark_batch.py -v
    python -m nexus.spark_batch --symbol BTCUSDT --date 2025-01-02 --threads 2

The opt-in GitHub Actions workflow **Spark batch and performance lab** runs the same experiment. PR runs use small offline fixtures; workflow dispatch runs the real daily archive. The default date matches v0.2. Check the source SHA-256 before comparing to previous results.

## Pipeline and correctness

The existing Bronze connector verifies the archive. The Python reference transforms it first. Spark independently reads the decompressed source, uses native Spark SQL expressions, exact decimal(38,18), UTC timestamps, full-row deduplication and conflicting-key rejection, then writes Zstandard Parquet. The experiment validates row accounting and bidirectional EXCEPT ALL across canonical columns against the Python reference. Operational ingestion metadata is intentionally excluded from parity. The Spark CSV path supports the actual unquoted numeric/boolean archive format only; quoted fields are rejected rather than silently misparsed. Output is isolated per run, not a replacement for the v0.2 committed Silver pointer. Evidence is written only after all checks and benchmarks succeed.

## Performance lab

- Join: forced sort-merge and broadcast hash join, equal results, eight shuffle partitions.
- Shuffle: compare eight versus 32 shuffle partitions with sort-merge join.
- AQE: compare fixed and adaptive execution with 32 initial shuffle partitions.
- Partition pruning: compare flat versus UTC-hour-partitioned Parquet for an equivalent filter/aggregation.
- Record three elapsed measurements after a warm-up, median, actual physical plans and result equality. This is a single-host local-mode study, not a claim of distributed scale or guaranteed speedup.
- Python and Spark transformation timings are diagnostic: Spark includes validation and writing but excludes ZIP extraction, startup, and full parity. Python includes its own ZIP parsing and disk-backed deduplication. Do not present their ratio as a controlled speedup. Use the within-Spark paired experiments instead.
- Cache, run order, physical file layout, and tiny dimension size affect timings. Pruning evidence is the executed partition filter, not an asserted byte saving. No skew, spill or executor scaling claims without measurement.

## Evidence

The workflow generates data/evidence/spark.json and prints the same JSON between explicit markers. Review CI, parity, source fingerprint, timings and plans before promoting sanitized evidence to frontend/data/snapshot.json in a separate PR. Do not overwrite prior Airflow evidence or publish raw data.

## Limits

One complete UTC day per historical run; five million input rows maximum for the Python reference; bounded local Spark execution. No cross-machine cluster or durable warehouse publication. Benchmarks use real fact rows with a clearly identified synthetic 24-row hour dimension. No fabricated metrics.

## Verified execution — 2026-11-30

Source BTCUSDT, 2025-01-02 UTC, matches the v0.2 archive SHA-256. 1,299,165 input and output rows, zero rejected or duplicate rows, zero canonical differences in both EXCEPT ALL directions. Five Spark fixtures passed. Spark transform and write took 18.253887 seconds; extraction 0.262267 seconds; parity 11.16117 seconds. Python reference transform took 30.553597 seconds in the same job, but timers have different scopes and are not a controlled speedup comparison. Spark generated eight Parquet files totaling 30,413,163 bytes.

| Experiment | Median seconds |
|---|---:|
| Sort-merge join, 8 partitions | 0.602226 |
| Broadcast hash join, 8 partitions | 0.251350 |
| Sort-merge join, 32 partitions | 0.671960 |
| AQE, 32 initial partitions | 0.519911 |
| Flat Parquet, hour filter | 0.098501 |
| Hour-partitioned Parquet | 0.064539 |

Broadcast reduced elapsed time by 58.3% relative to the 8-partition sort-merge baseline; AQE reduced time by 22.6% relative to the 32-partition fixed plan; partitioned layout reduced time by 34.5% relative to flat layout for the selected hour. All compared outputs matched. Results are specific to this single-host experiment, with uncontrolled OS/JVM caches and execution order.

Evidence: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46395659730

The public report is extracted from the successful job's printed JSON and retains all six strategies' three timed repetitions and executed physical plans. No raw trade rows are published.


</details>

## streaming

**Kafka replay & checkpoint recovery** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/streaming).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v0.4 — Kafka and Spark Structured Streaming

Status: historical replay and checkpoint recovery verified; public evidence promotion pending review.

## Reproduce

Linux, Docker, Python 3.11, Java 17, Apache Kafka 3.8.1 and Spark 3.5.5; Maven resolves the matching Spark Kafka connector.

    pip install -r requirements-stream.txt
    export PYTHONPATH=src
    export SPARK_LOCAL_IP=127.0.0.1
    docker run --rm -d --name nexus-kafka -p 127.0.0.1:9092:9092 apache/kafka:3.8.1
    python -m nexus.streaming --fixture --evidence data/evidence/stream_fixture.json
    python -m nexus.streaming --symbol BTCUSDT --date 2025-01-02
    docker rm -f nexus-kafka

The PR workflow executes the real broker and Spark against a tiny deterministic fixture. After merging, dispatch **Kafka and Spark streaming recovery lab** for the actual historical archive. It selects 25,000 first and 25,000 last rows from verified Silver, holds back one early event and validates distinct keys and sufficient event-time separation. The default sample is bounded to 50,000 events; it is not a full-day replay or a statistically representative sample. No synthetic rows are mixed with historical evidence.

## Experiment

1. Publish early events to a new two-partition Kafka topic. Acknowledgements and offsets are captured. Spark consumes via the Kafka connector and writes one-minute UTC count/quantity windows in update mode, with a ten-minute event-time watermark. Compare every output window to an independent Python decimal batch oracle.
2. Publish later events. Inject a failure inside foreachBatch immediately after the transactional SQLite sink commits, before the Spark batch commit file appears.
3. Restart the same query from its checkpoint. Verify the stable query ID, different attempt ID, repeated batch ID, matching payload digest, sink idempotency, checkpoint commit and exact window parity.
4. Publish the withheld early event after the watermark advances. Verify Spark reports a late-row drop, offsets advance, and the sink does not change.

The SQLite ledger and window upsert are one transaction. A replay with the same batch ID and identical output is a no-op; a conflicting payload fails. Spark checkpoint offsets are the consumer progress authority, not Kafka consumer-group commits. The source Silver is already deduplicated; arbitrary duplicate Kafka events are not deduplicated by this experiment.

## Evidence and boundaries

The report includes acknowledgements, offsets per partition, producer throughput, finite query durations, watermark drop count, failed/replayed batch ID, exact parity and sink ledger. Evidence is generated only after all checks pass. Publish sanitized historical JSON in a reviewed PR; never publish raw events, checkpoints or SQLite data. The fixture report must not be described as historical.

This is one broker, two topic partitions, Spark local[2], SQLite and local checkpoint storage in an ephemeral runner. The failure is deliberately injected, not a broker outage, process kill or multi-node disaster. No blanket exactly-once or high availability claim; the demonstrated guarantee is idempotent replay of the same microbatch with an atomic sink ledger. Producer ack throughput excludes source download and is not end-to-end streaming latency. Query durations include startup/catch-up; historical event time is not current wall-clock time. A ten-minute watermark is event-time policy, not a latency SLA. No permanent scheduler, public service or paid infrastructure.

## Verified historical replay — 2026-11-30

The BTCUSDT archive for 2025-01-02 UTC matched the SHA-256 of the prior ETL and Spark batch runs. Kafka acknowledged 50,000 selected historical events. Spark accepted 49,999 and dropped the single intentionally withheld late event. All 84 one-minute output windows exactly matched the independent decimal batch oracle. Four sink/oracle tests passed.

| Phase | Acknowledged | Producer events/s | Query duration (s) | End offsets (0 / 1, exclusive) |
|---|---:|---:|---:|---|
| Initial | 24,999 | 28,670.51 | 4.538569 | 12,500 / 12,499 |
| Recovery | 25,000 | 130,040.27 | 1.434818 | 25,000 / 24,999 |
| Late event | 1 | 227.37 | 0.917259 | 25,001 / 24,999 |

The injected failure occurred in microbatch 2 after the SQLite transaction and before Spark checkpoint commit. The restarted query retained its query ID, replayed the same batch once, committed its checkpoint and preserved exact output parity. Measured recovery duration was 1.434835 seconds, including restart and catch-up. The watermark advanced to 2025-01-02T23:49:59.679Z; the withheld event was dropped without changing the sink. The final exclusive offsets sum to 50,000. No claim of arbitrary message exactly-once, broker failover, full-day replay, live latency or production throughput is made.

Evidence: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46398536569

The reviewed public snapshot is derived from the successful job's printed JSON. Source hash, event accounting, cumulative offsets, stable query ID and the replayed batch ledger were checked before promotion. Existing ETL and Spark benchmark evidence is preserved; no raw trades, checkpoint files or SQLite database are published.


</details>

## orchestration

**Integrated Airflow reliability** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/orchestration).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v0.7 — Integrated reliability and release gate

Status: integrated historical execution verified; evidence promotion pending review.

## Scope
One fixed historical partition (BTCUSDT, 2025-01-02 UTC) keeps comparison aligned with the verified milestone runs. Airflow runs Silver ingestion, Spark batch, Kafka replay, ClickHouse/dbt and Iceberg sequentially in the same ephemeral job. Each engine calls the existing ingestion/ETL adapter and reuses the committed Silver generation after checking its archive and Parquet checksum. Separate Python environments isolate Airflow, Spark/Kafka and dbt dependencies. Actual module reports are read from the fresh run root, not from the static portal.

The release task checks source identity, exact independent engine parity results, fact and Gold accounting, both dbt build results, streaming sample offsets/recovery, Iceberg ancestry and file accounting. This is an evidence-level cross-engine gate with each engine's independently verified canonical or aggregate reference, not a direct all-engine row join. Streaming covers only its bounded sample. The existing public snapshot must also pass the contract gate before a new integrated report is emitted.

## Failure laboratory
Isolated synthetic archives exercise three identical transforms, exact duplicate collapse, corrected generation, conflicting duplicate rejection, missing archive, corrupt archive, interrupted pointer commit and recovery, cached Parquet corruption rejection, and bounded backfill planning. The prior pointer is checked on failed publication. The committed Parquet corruption case verifies detection, not repair of corrupted storage. The gate unit tests mutate source hash, count, dbt status and offsets and verify invalid reports cannot replace previous evidence. Prior release JSON remains untouched during the workflow.

## Reproduce
PR CI runs the offline gate and fault fixtures plus Airflow DAG import. Dispatch **Integrated reliability and release gate** from main for actual historical execution. This workflow has no parameters; the fixed partition is deliberate. The job creates local Kafka and ClickHouse containers and isolated Python environments, then executes airflow dags test integrated_reliability 2025-01-02. No persistent scheduler, service or paid resource is required.

The integrated JSON is printed between NEXUS_RELIABILITY_EVIDENCE_BEGIN/END and uploaded as nexus-v07-reliability-evidence. Review its source hash, row count, engine run IDs, all gate checks and fault results before promoting in a separate PR. Task wall timings include subprocess startup and engine-specific setup. No uptime, end-to-end exactly-once, multiwriter durability, direct Iceberg-to-ClickHouse load or cross-engine atomic publication is claimed. Backfill bounds are tested offline; multi-day historical processing remains separate.

## Verified integrated execution — 2026-11-30

BTCUSDT, 2025-01-02 UTC. Source SHA-256 and Silver generation match the previous verified ETL partition. All seven Airflow DAG tasks succeeded. Spark, ClickHouse/dbt and Iceberg each independently reconciled 1,299,165 rows; streaming replay published a bounded 50,000-event sample. The release gate passed all 18 cross-engine evidence checks and all nine isolated fault scenarios. Seven reliability unit tests passed; both dbt builds passed four models and twelve tests.

| Task | Measured wall time (s) |
|---|---:|
| Silver ingestion | 56.513530 |
| Spark batch | 67.987234 |
| Kafka stream | 33.015254 |
| ClickHouse/dbt | 128.181638 |
| Iceberg | 100.606736 |
| Fault laboratory | 0.037011 |
| Sum of six timed tasks | 386.341403 |

These are sequential task durations including engine setup, not a complete workflow duration. Airflow's logical execution date is historical, so its displayed DagRun duration is not a valid wall-clock measure. Environment installation and release gate overhead are excluded from the sum.

Evidence: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46406302553

The published report is extracted from the successful historical job and verified against prior source identity, generation, row accounting, fresh engine run IDs, all check names and statuses, fault results and task timings. Previous module benchmark evidence is retained, not overwritten by the integrated rerun. The experiment demonstrates coordinated validation on a single host; it does not establish multi-day execution, a distributed transaction, or production availability.


</details>

## backfill

**Multi-partition backfill** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/backfill).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v1.1 — Multi-partition backfill and incremental warehouse recovery

Status: historical and synthetic correction executions verified; evidence promotion pending review.

## Dataset and bounded scope

The lab uses three symbol/date partitions: BTCUSDT and ETHUSDT on 2025-01-02 UTC, plus BTCUSDT on 2025-01-03 UTC. Each source goes through the existing SHA-256 archive verification and versioned Parquet ETL. The per-partition limit remains five million source rows; the combined limit is twelve million. No continuous ingestion, paid service, or change to the v1.0 historical evidence.

## Execution

Use the **Multi-partition backfill and recovery** workflow. PR CI executes the small deterministic synthetic correction fixture. Dispatch from main to run the fixture in an isolated root/database followed by the three actual archives in a separate root/database. ClickHouse 25.8.33.6 matches the previously measured engine patch; dbt uses the existing pinned environment.

Each partition is loaded into its own validated stage; replace the fact partition and run the existing dbt models and tests. The initial build is followed by two incremental appends. Validate exact stage-to-fact payload sets in both directions and global canonical key uniqueness, so duplicates cannot hide behind set comparison. Reconcile all minute and daily Gold fields against the independent fixed-point oracle. Validate dimension and partition coverage.

After all three are validated, write a local release record. Reject an empty stage, then prepare a refresh for the first partition. Inject a controlled exception after fact replacement but before dbt. The validated release record remains unchanged. Retry the same partition replacement, run dbt incrementally, verify all partitions and Gold metrics, and only then update the local release record and emit final evidence.

The synthetic fixture actually removes one minute and changes a quantity, proving changed-source generation, stale minute replacement and affected/unaffected partition semantics. The historical run reuses the same actual archive, verifies a cache hit and unchanged generation, and never modifies market values. The two tests are separate; the historical run must not be described as an actual exchange correction.

The release record is a local evidence manifest, not a live warehouse serving pointer or cross-table atomic transaction. The fixture demonstrates an internal mixed-generation interval. The controlled exception is not process-crash recovery. Recovery is an explicit same-process retry from validated stage. No empty corrected partition, arbitrary historical backfill schedule, concurrent writers, or distributed recovery is claimed.

## Evidence

Review both reports from a successful historical workflow (NEXUS_BACKFILL_EVIDENCE_BEGIN/END; artifact nexus-v11-backfill-evidence). Promote only the verified historical report and separately labeled fixture summary. Preserve v1.0 runs and the original single-partition metrics. Exact Fact comparison is against loaded staging rows; Gold metrics are independently calculated from Silver. Do not claim direct independent full Silver-to-Fact payload parity beyond these checks.

## Verified execution — 2026-11-30

Workflow: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46465172355

ClickHouse 25.8.33.6. The historical run processed three actual archives, with the original BTCUSDT partition matching the v1.0 source hash and Silver generation.

| Symbol | UTC source date | Canonical rows | Minute rows | Daily rows |
|---|---|---:|---:|---:|
| BTCUSDT | 2025-01-02 | 1,299,165 | 1,440 | 1 |
| ETHUSDT | 2025-01-02 | 816,230 | 1,440 | 1 |
| BTCUSDT | 2025-01-03 | 1,010,210 | 1,440 | 1 |
| Total | | 3,125,605 | 4,320 | 3 |

No duplicate or rejected rows. Global canonical key uniqueness, bidirectional typed stage/fact payload equality, independent exact Gold oracle, all-partition accounting, invalid stage rejection, prior release-record preservation, controlled failure recovery, unaffected partition preservation and incremental rerun parity all passed. The historical refresh reused the unchanged BTCUSDT archive and generation.

| Historical phase | dbt wall time (s) | Models | Tests |
|---|---:|---:|---:|
| Initial | 7.083637 | 4/4 | 12/12 |
| Append 1 | 6.231897 | 4/4 | 12/12 |
| Append 2 | 7.586768 | 4/4 | 12/12 |
| Recovery | 7.735718 | 4/4 | 12/12 |

Historical experiment wall time: 220.054913 seconds, excluding environment installation. Four builds passed 16 model executions and 48 data-test executions. These are actual command timings across different data scopes, not a controlled performance comparison.

The isolated synthetic correction fixture passed nine validations and another four dbt builds. The target partition changed from four fact rows and four minute rows to three of each, with two other partitions preserved; total final fact rows and minute rows were eleven each. The prior local release record survived the injected post-fact/pre-dbt exception. Recovery rebuilt the changed partition, removed its stale Gold minute and reconciled every partition. Six offline tests passed. Fixture duration: 14.240994 seconds.

Both reports are published separately within the reviewed backfill evidence, preserving all v1.0 metrics. This validates evidence-record isolation and explicit same-process retry, not atomic reader isolation or recovery from process death. The correction is synthetic; no real market values were changed.


</details>

## cdc

**PostgreSQL WAL capture** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/cdc).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v1.2 — PostgreSQL change data capture and restart recovery

Status: actual connector integration verified; evidence promotion pending review.

## Scope

Actual PostgreSQL 16.6 logical WAL, Debezium PostgreSQL connector (2.7 image series; measured plugin version in report), Apache Kafka 3.8.1, and a Python/SQLite state materializer. A controlled synthetic mutable table is used because historical aggregate-trade archives do not expose database WAL. No synthetic market archive is published as historical data.

PostgreSQL uses pgoutput, a persistent logical slot, publication filtered to public.market_config and REPLICA IDENTITY FULL. Kafka Connect stores its configuration and source offsets in Kafka. The topic is explicitly one partition; source events use a schema-less JSON key/envelope. SQLite commits state, source-event identity and consumed offset in one transaction. Offset replay and matching logical duplicates are no-ops; conflicting payloads, gaps and before-image mismatch fail closed.

## Reproduce

On Linux with Docker Compose and Python 3.11:

    pip install -r requirements-cdc.txt
    export PYTHONPATH=src
    export NEXUS_CDC_PASSWORD=$(python -c 'import secrets; print(secrets.token_hex(24))')
    docker compose -f infra/cdc/compose.yml up -d
    python -m nexus.cdc_lab
    docker compose -f infra/cdc/compose.yml down -v --remove-orphans

Use a fresh local environment and report path. Ports bind to loopback only. PR CI and explicit dispatch run real containers; no permanent infrastructure or paid service.

## Acceptance

Capture three snapshot reads; commit one insert, update and delete. Compare materialized rows to PostgreSQL. Close/reopen SQLite and replay one actual Kafka offset, proving unchanged state and cursor. Wait for replication feedback, gracefully stop Kafka Connect, verify the retained inactive slot, perform a rolled-back transaction and a committed transaction containing update/delete/insert, restart the same worker, and verify final state exactly matches PostgreSQL. Count snapshot/read/create/update/delete/tombstone records, record WAL LSN range, offset ledger, and measured restart interval; no payloads or credentials published.

The worker restart interval includes stop, offline writes, startup and catch-up. It is not production latency or crash recovery. Connector delivery is at-least-once; source-event deduplication is scoped to this table and workload. No cross-partition transaction atomicity, CDC serving on Iceberg or ClickHouse, schema change, long-running replication, or distributed exactly-once guarantee. The next phase can consume the validated CDC changelog with those engines.

References: https://debezium.io/documentation/reference/2.7/connectors/postgresql.html and https://kafka.apache.org/38/getting-started/quickstart/

## Verified execution — 2026-11-30 UTC

Workflow: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46479323580

PostgreSQL 16.6, Debezium 2.7.4.Final, Kafka Connect 3.7.0, Apache Kafka 3.8.1. The controlled synthetic source table had three initial and three final rows. All twelve integration validations and eight offline state tests passed.

| Phase | Measured interval (s) | Next Kafka offset | State rows |
|---|---:|---:|---:|
| Initial snapshot | 0.721368 | 3 | 3 |
| Committed mutations | 1.997581 | 7 | 3 |
| Connector restart and catch-up | 9.486244 | 11 | 3 |

The actual topic contained three snapshot reads, two inserts, two updates, two deletes and two tombstones (eleven records). One previously consumed Kafka offset was replayed after reopening the SQLite state store, with no state or cursor change. No logical duplicate at a new offset occurred in this run; matching logical duplicate and conflict behavior are covered by offline tests. The logical replication slot persisted inactive during worker shutdown and was active after restart. One transaction committed during downtime was recovered, the rolled-back transaction did not appear in the sink, and no additional snapshot reads occurred. Final source/sink differences were zero in both directions. Observed non-snapshot WAL LSN range: 26467664–26747240.

The restart interval includes graceful worker stop, offline writes, startup and catch-up, not single-event latency. This is a single-topic, single-partition synthetic mutation workload; no market values were modified and no production throughput or distributed exactly-once guarantee is inferred. The measured plugin version is recorded separately from the 2.7 image-series tag. Public evidence contains counts, phase timings and validation outcomes, not row payloads or credentials.


</details>

## cdc_downstream

**CDC downstream materialization** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/cdc_downstream).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v1.2.1 — CDC downstream state and checkpoint recovery

Status: actual downstream integration verified; evidence promotion pending review.

Run the existing PostgreSQL/Debezium capture lab in a fresh environment, including connector restart. Retain its actual Kafka topic and stop Connect gracefully before downstream consumption. No synthetic Kafka producer. Spark 3.5.5 Structured Streaming uses the actual Kafka source and Iceberg 1.8.1 extensions in one local session. The bounded topic contains at most 100 records; maxOffsetsPerTrigger=3. Use strict envelope/before-image validation and the existing durable SQLite ledger, sort by partition offset, and collapse each batch to the last unique logical mutation per key. Kafka tombstones are not row mutations.

Iceberg MERGE applies current-state upserts and physical deletes, with offset-derived version guards. ClickHouse 25.8.33.6 stores versioned rows in ReplacingMergeTree(version), with logical tombstones and argMax over the full payload before filtering deletion. Both engines are compared to the SQLite state at each successful batch. Explicitly reinsert identical versions into ClickHouse on the recovered batch and verify that logical state does not change; this is a duplicate-write test, not a second checkpoint failure. A controlled exception after Iceberg commit and before ClickHouse write must show actual mixed sink state. Verify the failed Spark batch is not committed, restart from the same checkpoint, match batch payload digest, replay the same SQLite offsets, and converge both sinks. Compare final state with PostgreSQL, including deleted keys and rolled-back updates. Record actual query identity, offsets, batch ranges, recovery interval and row counts; do not publish source payloads.

The single-partition sequential protocol supports replay of the same failed batch, not arbitrary out-of-order updates after physical deletes. It is not a distributed transaction, production exactly-once guarantee, or process-death recovery. ClickHouse physical part merging is not required; logical state is validated by argMax. Source CDC and downstream restart timing are separate.

## Reproduce

PR CI and explicit main dispatch use **CDC downstream Iceberg and ClickHouse**. Ubuntu 24.04, Java 17, Python 3.11, Docker Compose, pinned Spark/Kafka/Iceberg and ClickHouse client dependencies. Services and volumes are removed after the job. The artifact nexus-v121-cdc-downstream-evidence contains the reviewed report; the log marker NEXUS_CDC_DOWNSTREAM_EVIDENCE_BEGIN/END allows independent inspection. Promote only after actual integration succeeds. All prior historical and CDC evidence remains intact.

## Verified execution — 2026-12-01 UTC

Workflow: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46564831093

Spark 3.5.5, Iceberg 1.8.1 and ClickHouse 25.8.33.6. Fresh PostgreSQL/Debezium capture produced eleven actual Kafka records. All twelve source CDC validations, eleven downstream validations and four downstream offline tests passed.

| Microbatch | Kafka offsets | Records |
|---|---|---:|
| 0 | 0–2 | 3 |
| 1 | 3–5 | 3 |
| 2 | 6–8 | 3 |
| 3 | 9–10 | 2 |

A controlled exception was observed after Iceberg commit and before ClickHouse write in batch 1. Its checkpoint offset existed but commit did not. Spark restarted with the same query ID, replayed three records from the original checkpoint, and committed the batch. The measured recovery interval, including remaining bounded records, was 4.052440 seconds. SQLite recorded three offset replays. ClickHouse received twelve submitted version rows, including three intentionally repeated versions; this count is not a physical storage row count. Both downstream stores preserved the expected logical state after replay. Deleted keys were absent from current Iceberg state and marked deleted in the latest ClickHouse version. PostgreSQL, SQLite, Iceberg and ClickHouse each had three final current rows, with zero differences against PostgreSQL.

The fresh source capture is embedded in the downstream report and is distinct from the earlier v1.2 capture. No historical market records were modified. This is controlled single-partition sequential replay, not a production recovery SLA, process-death recovery, arbitrary out-of-order delete protection or distributed atomicity/ exactly-once guarantee.


</details>

## flink_event_time

**Flink event-time windows & late data** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/flink_event_time).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v2.3 — Flink event-time and late data

Status: verified synthetic Flink execution.

The Java DataStream lab pins Flink 1.20.5 and Java 17. It uses one bounded ordered-arrival eight-event fixture with two keys and explicit event-driven watermarks (max event timestamp minus 1,001 ms). Ten-second tumbling event-time windows retain state for five seconds of allowed lateness. One out-of-order event arrives after the first firing but before cleanup and triggers an updated window emission. One event arrives after cleanup and must appear on the real late-data side output. No timing-dependent sleeps. A bounded end-of-input watermark flushes remaining windows.

The offline validator requires the exact multiset of six window emissions and one late event, checks latest window state against an independently grouped fixture, and conserves input row counts and integer quantity units. The actual Java job and report passed all six validation checks. The fixture demonstrates event-time behavior, not measured latency, Kafka recovery, checkpoint durability, multi-worker throughput or production exactly-once. Use a separate future checkpoint/recovery experiment rather than implying it here.

Manual workflow **Flink event-time windows and late data** compiles the Java source, runs a real local Flink streaming job, verifies its output and retains the small JSON report for seven days. Single standard runner, 12-minute timeout, no cloud account or persistent runtime. Ordinary PR CI validates the offline report contract and release packaging; Java compilation/execution is in the manual workflow. The actual evidence is included in the v2.3 candidate registry.

References:
- https://flink.apache.org/2026/06/08/apache-flink-1.20.5-release-announcement/
- https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/
- https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/

## Verified execution

Workflow 46612732357: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46612732357. Completed 2026-12-01T09:04:09.240266+00:00. Eight inputs, seven accepted events, one expired late side output, five final windows, six emissions (one revision). Exact quantity accounting: 44 input = 35 accepted + 9 late. Six checks passed, 36 seconds runner time including compilation and cleanup. Unsigned receipt: frontend/data/evidence/46612732357.json. This does not establish checkpoint recovery.


</details>

## flink_kafka

**Flink KafkaSource bounded offset replay** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/flink_kafka).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v2.3 — Flink KafkaSource bounded offset replay

Status: verified synthetic integration.

Pinned Flink 1.20.5, Kafka connector 3.3.0-1.20 and existing Kafka broker image 3.8.1. Produce six deterministic synthetic records to each of two partitions using KafkaProducer with acknowledgments and verified record metadata. Inspect actual broker latest offsets. Run two independent real KafkaSource streaming jobs with explicit start and exclusive stop offsets: full [0,6), suffix [3,6), per partition. Deserialize broker partition, offset, key and payload, check exact multisets independently, reject gaps, duplicates and corruption. The actual integration observed 12 full rows and 6 suffix rows.

This complements the separately verified Flink checkpointed synthetic source task recovery. Explicit Kafka offsets are not checkpoint-restored Kafka offsets; no transactional sink, broker-loss recovery, production exactly-once or live throughput claim. One manual standard runner, 12-minute timeout, seven-day small JSON report, no historical reruns.

Reference: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/

## Verified execution

Workflow 46615308596: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46615308596. Completed 2026-12-01T09:20:09.846914+00:00. Actual two-partition broker end offsets 6 and 6, 12 full rows, 6 suffix rows and six validation checks. Runner elapsed 41 seconds. Unsigned receipt: frontend/data/evidence/46615308596.json. This does not establish Kafka checkpoint restore.


</details>

## source_adapters

**Multi-source adapters & fail-closed quarantine** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/source_adapters).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V4.2 — Multi-source adapters and quarantine

Status: verified integration.

Two independently identified synthetic source formats (CSV milliseconds and JSONL microseconds) share an explicitly versioned event schema. They use exact decimal(38,18), UTC dates, nonnegative int64 IDs and source-scoped primary keys. Same IDs across the two sources remain independent; identical duplicates within a source collapse. The separate contract does not reinterpret real Binance aggregate-trade semantics.

The bounded local lab validates both inputs, writes an immutable generation of typed Parquet, verifies the complete roundtrip, and atomically replaces the current manifest only after validation. Identical input is a checked cache hit. Invalid rows or conflicting keys reject the batch, write sanitized source/row/rule quarantine metadata, and preserve the preceding pointer. The lab assumes a single writer; it does not claim multi-process transactional storage, real exchange ingestion, or row-level production quarantine.

Run **Multi-source adapters and quarantine** once after merge. Uses existing PyArrow dependencies, a standard runner, five-minute timeout, and seven-day JSON evidence retention. No external market downloads or public distribution update.

## Verified execution

Run 46624123917: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46624123917. All eleven checks passed at 2026-12-01T10:12:09.051239+00:00. Seven input rows, six accepted records, one identical duplicate, three IDs shared across independent sources, two rejected batches, checked cache hit and unchanged previous pointer. Unsigned receipt: frontend/data/evidence/46624123917.json.


</details>

## Orchestration in practice

Planned supplemental evidence: a dedicated Airflow 2.11.0 DAG uses real BackfillJob and a local scheduler to exercise retry with exponential backoff, two historical UTC partitions, checksum-gate rejection and targeted task clearing. Historical reruns verify the committed Parquet and canonical content hashes; the existing transform may reuse a valid generation. Synthetic fault runs use a separate publication namespace. Graph, Gantt and task logs are captured from the real UI, with file hashes and DagRun identity. Results become visible only after a successful reviewed artifact is registered.

## Spark execution mechanics

Planned supplemental run: a complete historical BTCUSDT partition joined to a synthetic 24-hour dimension, independently reconciled with fixed-point Python arithmetic. Spark event logs map one tagged SQL execution to jobs, completed stages and successful task attempts. Preserve initial/final plans, exchange counts, per-stage partition records and byte counters, shuffle read/write, memory/disk spill, and actual adaptive updates. Local wall time is secondary; no spill or AQE change is assumed. Prior reused stages are excluded from the measured task totals.
