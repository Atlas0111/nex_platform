"""Deterministic overlapping write transactions and a fresh-state recovery."""
from nexus.reliability import require
from nexus.lakehouse_pruning import load_table


def validate_conflicts(r):
    require(r["base_rows"]==4 and r["winning_rows"]==6 and r["recovered_rows"]==6,
            "conflict row accounting")
    require(r["conflict_rejected"] is True and r["winner_preserved"] is True
            and r["fresh_commit"] is True,"conflict handling")
    require(r["parity"]=={"only_actual":0,"only_expected":0},"conflict recovery parity")
    return True


def run_conflicts(spark,namespace="remote.maintenance"):
    from pyspark.sql import functions as F
    from py4j.protocol import Py4JJavaError
    name=namespace+".conflicts"
    source=spark.range(4).withColumnRenamed("id","event_id").withColumn("value",F.col("event_id"))
    source.writeTo(name).using("iceberg").create()
    # Two independent Iceberg table handles: prepare writer A before writer B
    # commits; explicitly interleave the transaction lifetimes.
    stale=load_table(spark,name)
    base=stale.currentSnapshot().snapshotId()
    jvm=spark.sparkContext._jvm
    all_rows=jvm.org.apache.iceberg.expressions.Expressions.alwaysTrue()
    overwrite=(stale.newOverwrite().overwriteByRowFilter(all_rows)
               .validateFromSnapshot(base).conflictDetectionFilter(all_rows)
               .validateNoConflictingData())
    # A prepares a full overwrite; B appends two distinct rows after A's read.
    winner=spark.range(4,6).withColumnRenamed("id","event_id").withColumn("value",F.col("event_id"))
    other=spark.newSession()
    winner.writeTo(name).append()
    observed=load_table(other,name)
    observed.refresh()
    winner_id=observed.currentSnapshot().snapshotId()
    require(winner_id!=base,"winner snapshot unchanged")
    won=spark.table(name).count()
    require(won==6,"winner rows")
    rejected=False
    try:
        overwrite.commit()
    except Py4JJavaError as exc:
        # Require Iceberg's actual validation exception, not arbitrary errors.
        err=exc.java_exception
        for _ in range(8):
            if err is None:
                break
            if str(err.getClass().getName())=="org.apache.iceberg.exceptions.ValidationException":
                rejected=True
                break
            err=err.getCause()
        if not rejected:
            raise
    require(rejected,"stale overlapping overwrite accepted")
    observed.refresh()
    after=observed.currentSnapshot().snapshotId()
    require(after==winner_id,"failed overwrite changed table pointer")
    # Re-read winning state, materialize a bounded independent DataFrame, and
    # apply the intended correction while preserving both concurrent additions.
    fresh=other.table(name).select("event_id","value").collect()
    require(len(fresh)==6,"fresh retry row budget")
    retry=other.createDataFrame([(r.event_id,r.value+100 if r.event_id<4 else r.value) for r in fresh],
                                "event_id long,value long")
    retry.writeTo(name).overwrite(F.lit(True))
    observed.refresh()
    final_id=observed.currentSnapshot().snapshotId()
    actual=other.table(name).select("event_id","value")
    expected=source.withColumn("value",F.col("value")+100).unionByName(winner)
    report={"base_rows":source.count(),"winning_rows":won,"recovered_rows":actual.count(),
            "conflict_rejected":rejected,"winner_preserved":after==winner_id,"fresh_commit":final_id!=winner_id,
            "parity":{"only_actual":actual.exceptAll(expected).count(),"only_expected":expected.exceptAll(actual).count()},
            "scope":"Deterministic interleaving of real Iceberg transactions on a synthetic six-row table; stale overwrite is rejected and a new overwrite preserves winning append. Not simultaneous worker threads or distributed stress testing."}
    validate_conflicts(report)
    return report
