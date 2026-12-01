"""Measure planned Iceberg file pruning; use a separate synthetic table."""
from nexus.reliability import require


def paths_for(table,expr=None):
    scan=table.newScan()
    if expr is not None:
        scan=scan.filter(expr)
    tasks=scan.planFiles()
    try:
        it=tasks.iterator()
        paths=set()
        while it.hasNext():
            task=it.next()
            paths.add(str(task.file().path()))
        return paths
    finally:
        tasks.close()


def load_table(spark,name):
    return spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession,name)


def validate_pruning(r):
    require(r["rows"]==24 and r["matched_rows"]==6 and r["parity"]=={"only_filtered":0,"only_expected":0},
            "pruning exact row parity")
    require(type(r["all_files"]) is int and type(r["candidate_files"]) is int
            and 0<r["candidate_files"]<r["all_files"]<=64,"pruning file accounting")
    require(r["candidate_subset"] is True,"pruning candidate subset")
    return True


def run_pruning(spark,namespace="remote.maintenance"):
    from pyspark.sql import functions as F
    name=namespace+".pruning"
    source=(spark.range(24).withColumnRenamed("id","event_id")
            .withColumn("region",F.floor(F.col("event_id")/6).cast("int"))
            .withColumn("amount",F.col("event_id").cast("decimal(38,18)")))
    # Four deliberately isolated identity partitions, not production distribution.
    source.repartition(4,"region").writeTo(name).using("iceberg").partitionedBy("region").create()
    table=load_table(spark,name)
    jvm=spark.sparkContext._jvm
    expr=jvm.org.apache.iceberg.expressions.Expressions.equal("region",jvm.java.lang.Integer.valueOf(2))
    all_paths=paths_for(table)
    candidates=paths_for(table,expr)
    filtered=spark.table(name).filter("region = 2").select("event_id","region","amount")
    expected=source.filter("region = 2").select("event_id","region","amount")
    report={"rows":spark.table(name).count(),"matched_rows":filtered.count(),
            "all_files":len(all_paths),"candidate_files":len(candidates),
            "candidate_subset":candidates.issubset(all_paths),
            "parity":{"only_filtered":filtered.exceptAll(expected).count(),"only_expected":expected.exceptAll(filtered).count()},
            "scope":"Synthetic four-partition fixture; Java Iceberg scan plan file counts, not measured physical I/O or speedup."}
    validate_pruning(report)
    return report
