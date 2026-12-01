"""Real Apache Iceberg table commits, evolution, time travel and rollback."""
import argparse
from datetime import date
import hashlib
import json
from pathlib import Path
import time
from uuid import uuid4

from nexus.etl import plan, transform
from nexus.ingestion import ingest, atomic_json, utc_now

ICEBERG_VERSION = "1.8.1"
PACKAGE = f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}"
TABLE = "nexus.lab.agg_trades"
FIXTURE_HASH = hashlib.sha256(b"NEXUS-iceberg-fixture-v1").hexdigest()


def session(warehouse):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName("NEXUS Iceberg lakehouse")
            .master("local[2]")
            .config("spark.jars.packages", PACKAGE)
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.nexus", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.nexus.type", "hadoop")
            .config("spark.sql.catalog.nexus.warehouse", warehouse.resolve().as_uri())
            .config("spark.sql.catalog.nexus.cache-enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


def fixture(spark):
    from pyspark.sql import functions as F
    start = 1735776000000000
    rows = [(i, start + ((i-1)//4)*13*3600_000_000 + i*60_000_000) for i in range(1,9)]
    return (spark.createDataFrame(rows, "agg_trade_id long,event_time_us long")
            .withColumn("venue", F.lit("binance"))
            .withColumn("market_type", F.lit("spot"))
            .withColumn("symbol", F.lit("BTCUSDT"))
            .withColumn("price", F.lit("100.123456789012345678").cast("decimal(38,18)"))
            .withColumn("quantity", F.lit("0.000000000000000001").cast("decimal(38,18)"))
            .withColumn("first_trade_id", F.col("agg_trade_id"))
            .withColumn("last_trade_id", F.col("agg_trade_id"))
            .withColumn("event_time", F.expr("timestamp_micros(event_time_us)"))
            .withColumn("event_date", F.to_date("event_time"))
            .withColumn("buyer_is_maker", F.col("agg_trade_id") % 2 == 0)
            .withColumn("best_price_match", F.lit(True))
            .withColumn("archive_sha256", F.lit(FIXTURE_HASH)))


def current(spark):
    # History can contain multiple entries for the same snapshot after rollback.
    return int(spark.sql(f"SELECT snapshot_id FROM {TABLE}.history ORDER BY made_current_at DESC LIMIT 1").first()[0])


def read_snapshot(spark, snapshot_id):
    return spark.read.format("iceberg").option("snapshot-id", str(snapshot_id)).load(TABLE)


def storage(spark):
    rows = spark.sql(f"""SELECT spec_id, count(*) AS files,
        sum(record_count) AS rows, sum(file_size_in_bytes) AS bytes
        FROM {TABLE}.files WHERE content=0 GROUP BY spec_id ORDER BY spec_id""").collect()
    return [{"spec_id":r.spec_id,"files":r.files,"rows":r.rows,"bytes":r.bytes} for r in rows]


def check_tags(frame, expected):
    from pyspark.sql import functions as F
    observed = {r["review_tag"]:r["count"] for r in frame.groupBy("review_tag").count().collect()}
    if observed != expected:
        raise ValueError(f"tag accounting mismatch: {observed} != {expected}")


def run(args):
    from pyspark.sql import functions as F
    from nexus.spark_batch import CANONICAL, reconcile
    root = args.root.resolve()
    day,symbol = args.date,args.symbol
    if args.evidence.exists():
        raise ValueError("choose a fresh evidence path")
    run_id = uuid4().hex
    work = root/"iceberg"/run_id
    work.mkdir(parents=True,exist_ok=False)
    if args.fixture:
        if symbol!="BTCUSDT" or day!=date(2025,1,2):
            raise ValueError("fixture uses default symbol/date")
        digest,mode,expected = FIXTURE_HASH,"offline_fixture",8
    else:
        plan([symbol],day,day)
        m = ingest(root,symbol,day)
        silver = transform(root,m)
        digest,mode,expected = m["sha256"],"historical_batch",silver["output_rows"]
    spark = session(work/"warehouse")
    spark.sparkContext.setLogLevel("WARN")
    timings = {}
    def timed(name, fn):
        start = time.perf_counter()
        result = fn()
        timings[name] = round(time.perf_counter()-start,6)
        return result
    try:
        spark.sql("CREATE NAMESPACE nexus.lab")
        source = (fixture(spark) if args.fixture else spark.read.parquet(str(root/silver["parquet_path"]))).select(*CANONICAL)
        if source.count()!=expected or source.filter(
                (F.col("symbol")!=symbol)|(F.col("archive_sha256")!=digest)|
                (F.col("event_date")!=F.lit(day))).count():
            raise ValueError("source partition mismatch")
        noon = (day-date(1970,1,1)).days*86_400_000_000 + 43_200_000_000
        early = source.filter(F.col("event_time_us")<noon)
        later = source.filter(F.col("event_time_us")>=noon)
        n1,n2 = early.count(),later.count()
        if not n1 or not n2 or n1+n2!=expected:
            raise ValueError("both UTC half-day slices must be nonempty")
        timed("initial_commit", lambda: early.repartition(4).writeTo(TABLE).using("iceberg")
              .partitionedBy(F.col("event_date"))
              .tableProperty("format-version","2")
              .tableProperty("write.distribution-mode","none")
              .tableProperty("write.target-file-size-bytes","33554432")
              .tableProperty("write.parquet.compression-codec","zstd").create())
        initial = current(spark)
        initial_storage = storage(spark)
        reconcile(read_snapshot(spark,initial),early)

        def evolve():
            spark.sql(f"ALTER TABLE {TABLE} ADD COLUMN review_tag STRING")
            spark.sql(f"ALTER TABLE {TABLE} ADD PARTITION FIELD hours(event_time)")
        timed("schema_and_partition_evolution",evolve)
        if "review_tag" not in spark.table(TABLE).columns:
            raise ValueError("schema evolution missing")
        check_tags(spark.table(TABLE),{None:n1})
        timed("append_commit",lambda: later.withColumn("review_tag",F.lit("historical_import"))
              .repartition(4).sortWithinPartitions("event_date","event_time").writeTo(TABLE).append())
        appended = current(spark)
        if appended==initial:
            raise ValueError("append snapshot unchanged")
        evolved_storage=storage(spark)
        if len(evolved_storage)!=2 or sum(x["rows"] for x in evolved_storage)!=expected:
            raise ValueError("partition evolution did not preserve both file specs")
        check_tags(spark.table(TABLE),{None:n1,"historical_import":n2})
        timed("append_parity",lambda:reconcile(spark.table(TABLE),source))
        timed("time_travel_parity",lambda:reconcile(read_snapshot(spark,initial),early))

        # A synthetic metadata-only correction on one existing real event. No price/quantity alteration.
        key = later.agg(F.min("agg_trade_id")).first()[0]
        update = spark.createDataFrame([(symbol,key,"correction_test")],"symbol string,agg_trade_id long,review_tag string")
        update.createOrReplaceTempView("nexus_correction")
        timed("merge_commit",lambda:spark.sql(f"""MERGE INTO {TABLE} t
            USING nexus_correction s ON t.symbol=s.symbol AND t.agg_trade_id=s.agg_trade_id
            WHEN MATCHED THEN UPDATE SET t.review_tag=s.review_tag""").collect())
        merged = current(spark)
        if merged==appended:
            raise ValueError("MERGE did not create a snapshot")
        tags={None:n1,"correction_test":1}
        if n2>1:
            tags["historical_import"]=n2-1
        check_tags(spark.table(TABLE),tags)
        if spark.table(TABLE).filter((F.col("agg_trade_id")==key)&(F.col("review_tag")=="correction_test")).count()!=1:
            raise ValueError("MERGE target mismatch")
        check_tags(read_snapshot(spark,appended),{None:n1,"historical_import":n2})
        reconcile(spark.table(TABLE),source)

        timed("rollback",lambda:spark.sql(f"CALL nexus.system.rollback_to_snapshot(table => 'lab.agg_trades', snapshot_id => {appended})").collect())
        if current(spark)!=appended:
            raise ValueError("rollback did not restore prior snapshot")
        check_tags(spark.table(TABLE),{None:n1,"historical_import":n2})
        timed("rollback_parity",lambda:reconcile(spark.table(TABLE),source))
        check_tags(read_snapshot(spark,merged),tags)
        before=storage(spark)
        # Actual Iceberg rewrite procedure. Force rewrite for the small, isolated lab.
        rewritten=timed("rewrite_data_files",lambda:spark.sql("""CALL nexus.system.rewrite_data_files(
            table => 'lab.agg_trades',
            strategy => 'binpack',
            options => map('rewrite-all','true','target-file-size-bytes','33554432',
                           'max-concurrent-file-group-rewrites','1'))""").collect())
        rewrite_results=[r.asDict() for r in rewritten]
        if not rewrite_results or sum(r["rewritten_data_files_count"] for r in rewrite_results)<1:
            raise ValueError("rewrite did not process any data files")
        compacted=current(spark)
        if compacted==appended:
            raise ValueError("rewrite did not create a snapshot")
        after=storage(spark)
        check_tags(spark.table(TABLE),{None:n1,"historical_import":n2})
        parity=timed("final_parity",lambda:reconcile(spark.table(TABLE),source))
        if sum(x["rows"] for x in after)!=expected:
            raise ValueError("compacted row accounting mismatch")
        # Both prior snapshots remain queryable; no snapshot expiration in this lab.
        reconcile(read_snapshot(spark,initial),early)
        check_tags(read_snapshot(spark,merged),tags)
        snapshots=[{"snapshot_id":str(r.snapshot_id),"parent_id":str(r.parent_id) if r.parent_id is not None else None,
                    "operation":r.operation,"committed_at":r.committed_at.isoformat()+"Z"}
                   for r in spark.sql(f"SELECT snapshot_id,parent_id,operation,committed_at FROM {TABLE}.snapshots ORDER BY committed_at").collect()]
        history=[{"snapshot_id":str(r.snapshot_id),"made_current_at":r.made_current_at.isoformat()+"Z",
                  "is_current_ancestor":r.is_current_ancestor}
                 for r in spark.sql(f"SELECT snapshot_id,made_current_at,is_current_ancestor FROM {TABLE}.history ORDER BY made_current_at").collect()]
        report={"schema_version":1,"run_id":run_id,"status":"passed","mode":mode,
                "engine":"Apache Iceberg / Spark","completed_at":utc_now(),"symbol":symbol,
                "source_date":str(day),"sha256":digest,"iceberg_version":ICEBERG_VERSION,
                "spark_version":spark.version,"catalog":"HadoopCatalog / local filesystem",
                "input_rows":expected,"output_rows":expected,"initial_rows":n1,"appended_rows":n2,
                "snapshots":snapshots,"history":history,
                "snapshot_refs":{"initial":str(initial),"appended":str(appended),"merged":str(merged),
                                 "rolled_back_to":str(appended),"compacted":str(compacted)},
                "schema_evolution":{"added_column":"review_tag","old_rows_null":n1,"new_rows_tagged":n2},
                "partition_evolution":{"initial":"event_date","evolved":"event_date + hours(event_time)",
                                       "specs_before_evolution":initial_storage,"specs_after_append":evolved_storage},
                "compaction":{"before":before,"after":after,"procedure_results":rewrite_results},
                "validation":{"initial_snapshot_parity":True,"schema_evolution":True,"partition_evolution":True,
                              "append_parity":True,"time_travel":True,"metadata_merge":True,"rollback":True,
                              "rewrite_parity":True,"prior_snapshots_readable":True},
                "parity":parity,"timings":timings,
                "scope":"Ephemeral HadoopCatalog on one host. Metadata-only synthetic correction, real historical canonical rows. File rewrite is measured, not assumed to reduce file count; no distributed ACID, object-store concurrency or durability claim."}
        atomic_json(args.evidence,report)
        print("NEXUS_ICEBERG_EVIDENCE_BEGIN")
        print(json.dumps(report,sort_keys=True))
        print("NEXUS_ICEBERG_EVIDENCE_END")
        return report
    finally:
        spark.stop()


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--symbol",default="BTCUSDT")
    p.add_argument("--date",type=date.fromisoformat,default=date(2025,1,2))
    p.add_argument("--root",type=Path,default=Path("data"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/iceberg.json"))
    p.add_argument("--fixture",action="store_true")
    run(p.parse_args())


if __name__=="__main__":
    main()
