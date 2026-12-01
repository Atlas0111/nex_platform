"""Native Spark SQL normalization and exact parity against the Python reference."""
import argparse
from datetime import date
import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import time
from uuid import uuid4
from zipfile import ZipFile

from nexus.etl import MAX_ROWS, plan, transform
from nexus.ingestion import archive_name, atomic_json, csv_member, ingest, utc_now
from pyspark.sql import SparkSession, functions as F

CANONICAL = [
    "venue", "market_type", "symbol", "agg_trade_id", "price", "quantity",
    "first_trade_id", "last_trade_id", "event_time_us", "event_time", "event_date",
    "buyer_is_maker", "best_price_match", "archive_sha256",
]


def session(threads=2):
    if threads not in (1, 2, 4):
        raise ValueError("supported local thread counts: 1, 2, 4")
    return (SparkSession.builder.appName("NEXUS Spark batch")
            .master(f"local[{threads}]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


def normalize(spark, text, symbol, day, digest, max_rows=MAX_ROWS):
    """Read unquoted numeric/boolean source rows; reject incompatible CSV dialects."""
    archive_name(symbol, day)
    start_us = (day - date(1970, 1, 1)).days * 86_400_000_000
    unit = 1000 if day < date(2025, 1, 1) else 1
    if max_rows < 1 or max_rows > MAX_ROWS:
        raise ValueError("invalid row budget")
    raw = text.select(F.split("value", ",", -1).alias("fields"))
    names = ["id", "price_raw", "qty_raw", "first_id", "last_id", "ts", "maker", "match"]
    # get() is zero-based and returns null for out-of-range indices, including under ANSI mode.
    raw = raw.select(F.size("fields").alias("width"), *[
        F.get("fields", F.lit(i)).alias(n) for i, n in enumerate(names)])
    for col, target in [("id", "agg_trade_id"), ("first_id", "first_trade_id"),
                        ("last_id", "last_trade_id"), ("ts", "timestamp_raw")]:
        raw = raw.withColumn(target, F.expr(f"try_cast({col} as bigint)"))
    for col, target in [("price_raw", "price"), ("qty_raw", "quantity")]:
        raw = raw.withColumn(target, F.expr(f"try_cast({col} as decimal(38,18))"))
    valid = F.col("width") == 8
    for col, target in [("id", "agg_trade_id"), ("first_id", "first_trade_id"),
                        ("last_id", "last_trade_id"), ("ts", "timestamp_raw")]:
        valid = valid & F.col(col).rlike(r"^[0-9]+$") & F.col(target).isNotNull()
    for col, target in [("price_raw", "price"), ("qty_raw", "quantity")]:
        valid = (valid & F.col(col).rlike(r"^[0-9]+(\.[0-9]{1,18})?$")
                 & F.col(target).isNotNull() & (F.col(target) > 0))
    valid = (valid & (F.col("first_trade_id") <= F.col("last_trade_id"))
             & (F.col("timestamp_raw") >= start_us // unit)
             & (F.col("timestamp_raw") < (start_us + 86_400_000_000) // unit)
             & F.lower("maker").isin("true", "false")
             & F.lower("match").isin("true", "false"))
    checked = raw.withColumn("valid", F.coalesce(valid, F.lit(False))).persist()
    unique = None
    try:
        counts = checked.agg(F.count("*").alias("rows"),
                             F.sum(F.when(~F.col("valid"), 1).otherwise(0)).alias("invalid")).first()
        if not counts.rows or counts.rows > max_rows:
            raise ValueError("empty partition or row budget exceeded")
        if counts.invalid:
            raise ValueError(f"invalid source rows: {counts.invalid}")
        typed = (checked.filter("valid").withColumn("event_time_us", F.col("timestamp_raw") * unit)
                 .withColumn("event_time", F.expr("timestamp_micros(event_time_us)"))
                 .withColumn("event_date", F.to_date("event_time"))
                 .withColumn("buyer_is_maker", F.lower("maker") == "true")
                 .withColumn("best_price_match", F.lower("match") == "true")
                 .withColumn("venue", F.lit("binance")).withColumn("market_type", F.lit("spot"))
                 .withColumn("symbol", F.lit(symbol)).withColumn("archive_sha256", F.lit(digest))
                 .select(*CANONICAL))
        unique = typed.distinct().persist()
        output = unique.count()
        if unique.groupBy("agg_trade_id").count().filter("count > 1").limit(1).count():
            raise ValueError("conflicting event key")
        return unique, {"input_rows": counts.rows, "output_rows": output,
                        "duplicates": counts.rows - output, "rejected_rows": 0}
    except BaseException:
        if unique is not None:
            unique.unpersist()
        raise
    finally:
        checked.unpersist()


def reconcile(actual, reference):
    """Compare full canonical multisets, including exact decimal and timestamp values."""
    a, b = actual.select(*CANONICAL), reference.select(*CANONICAL)
    a_only = a.exceptAll(b).count()
    b_only = b.exceptAll(a).count()
    if a_only or b_only:
        raise ValueError(f"canonical mismatch: spark_only={a_only}, reference_only={b_only}")
    return {"spark_only": a_only, "reference_only": b_only, "status": "passed"}


def run(spark, root, symbol, day, evidence, threads):
    from nexus.spark_benchmarks import benchmark
    root = Path(root).resolve()
    plan([symbol], day, day)
    if Path(evidence).exists():
        raise ValueError("choose a new evidence path for each experiment")
    m = ingest(root, symbol, day)
    reference = transform(root, m)
    run_id = uuid4().hex
    work = root / "spark" / run_id
    work.mkdir(parents=True, exist_ok=False)
    # Reference transformation has already verified the archive digest; recheck before extraction.
    archive = root / m["archive_path"]
    with archive.open("rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != m["sha256"]:
            raise ValueError("archive changed")
    extract_start = time.perf_counter()
    with tempfile.TemporaryDirectory(dir=work) as tmp:
        source_path = Path(tmp) / "source.csv"
        with ZipFile(archive) as z, z.open(csv_member(z, archive_name(symbol, day))) as src, source_path.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        extraction_s = time.perf_counter() - extract_start
        start = time.perf_counter()
        frame, counts = normalize(spark, spark.read.text(str(source_path)), symbol, day, m["sha256"])
        target = work / "silver"
        try:
            frame.write.mode("errorifexists").option("compression", "zstd").parquet(str(target))
        finally:
            frame.unpersist()
        spark_s = time.perf_counter() - start
    actual = spark.read.parquet(str(target))
    start = time.perf_counter()
    parity = reconcile(actual, spark.read.parquet(str(root / reference["parquet_path"])))
    parity_s = time.perf_counter() - start
    if any(counts[k] != reference[k] for k in counts):
        raise ValueError("source accounting differs from reference")
    experiments = benchmark(spark, actual, work / "benchmark")
    report = {
        "schema_version": 1, "run_id": run_id, "status": "passed",
        "mode": "historical_batch", "engine": "Apache Spark", "spark_version": spark.version,
        "completed_at": utc_now(), "symbol": symbol, "source_date": str(day),
        "sha256": m["sha256"], **counts, "parity": parity,
        "timings": {"reference_seconds": reference["duration_seconds"] if not reference["cache_hit"] else None,
                    "reference_cache_hit": reference["cache_hit"],
                    "spark_extract_seconds": round(extraction_s, 6),
                    "spark_transform_write_seconds": round(spark_s, 6),
                    "parity_seconds": round(parity_s, 6)},
        "environment": {"master": spark.sparkContext.master, "local_threads": threads,
                        "shuffle_partitions": 8, "timezone": "UTC", "ansi": True},
        "spark_output_bytes": sum(p.stat().st_size for p in target.glob("*.parquet")),
        "spark_output_files": len(list(target.glob("*.parquet"))),
        "experiments": experiments,
    }
    atomic_json(evidence, report)
    print("NEXUS_SPARK_EVIDENCE_BEGIN")
    print(json.dumps(report, sort_keys=True))
    print("NEXUS_SPARK_EVIDENCE_END")
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--date", type=date.fromisoformat, default=date(2025, 1, 2))
    parser.add_argument("--root", type=Path, default=Path("data"))
    parser.add_argument("--evidence", type=Path, default=Path("data/evidence/spark.json"))
    parser.add_argument("--threads", type=int, choices=(1, 2, 4), default=2)
    args = parser.parse_args()
    spark = session(args.threads)
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.root, args.symbol, args.date, args.evidence, args.threads)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
