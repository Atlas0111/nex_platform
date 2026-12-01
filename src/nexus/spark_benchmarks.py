"""Bounded, result-checked Spark experiments. No promised speedups."""
import statistics
import time
from pyspark.sql import functions as F


def measure(build, repeats=3):
    times, result, physical = [], None, None
    # One untimed warm-up; no DataFrame persistence. OS/JVM caches are not controlled.
    warm = build()
    expected = sorted(tuple(str(v) for v in row) for row in warm.collect())
    for _ in range(repeats):
        start = time.perf_counter()
        query = build()
        result = sorted(tuple(str(v) for v in row) for row in query.collect())
        times.append(round(time.perf_counter() - start, 6))
        if result != expected:
            raise ValueError("benchmark result changed between repetitions")
        physical = query._jdf.queryExecution().executedPlan().toString()
    return {"seconds": times, "median_seconds": statistics.median(times),
            "physical_plan": physical[:12000]}, expected


def benchmark(spark, actual, path):
    path.mkdir(parents=True, exist_ok=False)
    # Hour is a derived UTC partition key; use exactly the same fact rows and columns.
    facts = actual.select("agg_trade_id", "event_time_us", "quantity",
                          F.hour("event_time").alias("event_hour"))
    flat = path / "flat"
    partitioned = path / "hour_partitioned"
    facts.write.mode("errorifexists").option("compression", "zstd").parquet(str(flat))
    facts.repartition(24, "event_hour").write.mode("errorifexists").partitionBy("event_hour").option("compression", "zstd").parquet(str(partitioned))
    left = spark.read.parquet(str(flat))
    right = spark.read.parquet(str(partitioned))
    selected_hour = int(left.agg(F.min("event_hour")).first()[0])
    dim = spark.range(24).select(F.col("id").cast("int").alias("event_hour"),
                                (F.col("id") % 4).alias("segment"))
    def aggregate(df):
        return df.agg(F.count("*").alias("rows"), F.min("agg_trade_id").alias("min_id"),
                      F.max("agg_trade_id").alias("max_id"), F.sum("quantity").alias("quantity"))
    def join_agg(hint):
        joined = left.join(dim.hint(hint), "event_hour", "inner")
        return joined.groupBy("segment").agg(F.count("*").alias("rows"),
                                             F.sum("quantity").alias("quantity"))
    old_aqe = spark.conf.get("spark.sql.adaptive.enabled")
    old_broadcast = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    old_shuffle = spark.conf.get("spark.sql.shuffle.partitions")
    try:
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.shuffle.partitions", "8")
        merge, a = measure(lambda: join_agg("merge"))
        broadcast, b = measure(lambda: join_agg("broadcast"))
        if a != b or "SortMergeJoin" not in merge["physical_plan"] or "BroadcastHashJoin" not in broadcast["physical_plan"]:
            raise ValueError("join results or physical strategy did not match")
        spark.conf.set("spark.sql.shuffle.partitions", "32")
        shuffle32, c = measure(lambda: join_agg("merge"))
        if a != c:
            raise ValueError("shuffle experiment mismatch")
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        adaptive, d = measure(lambda: join_agg("merge"))
        if a != d or "AdaptiveSparkPlan" not in adaptive["physical_plan"]:
            raise ValueError("AQE experiment mismatch")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.shuffle.partitions", "8")
        unpartitioned, e = measure(lambda: aggregate(left.filter(F.col("event_hour") == selected_hour)))
        pruned, f = measure(lambda: aggregate(right.filter(F.col("event_hour") == selected_hour)))
        if e != f or "PartitionFilters: [isnotnull(event_hour" not in pruned["physical_plan"]:
            # Exact textual filter ordering is version-dependent; only require a nonempty partition predicate.
            if e != f or "PartitionFilters: [" not in pruned["physical_plan"] or "PartitionFilters: []" in pruned["physical_plan"]:
                raise ValueError("partition experiment mismatch or no pruning evidence")
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", old_aqe)
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", old_broadcast)
        spark.conf.set("spark.sql.shuffle.partitions", old_shuffle)
    return {
        "methodology": "Three timed repetitions per strategy after one warm-up; same input within each comparison; no persisted query cache; OS/JVM caches and execution order uncontrolled. Local-mode single-host experiment.",
        "join": {"sort_merge_8": merge, "broadcast_8": broadcast, "sort_merge_32": shuffle32,
                 "aqe_sort_merge_32": adaptive, "result_match": True},
        "partition_pruning": {"selected_utc_hour": selected_hour, "flat": unpartitioned,
                              "partitioned": pruned, "result_match": True},
    }
