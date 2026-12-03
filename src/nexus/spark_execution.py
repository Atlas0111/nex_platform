"""Collect actual SQL execution plans and task metrics from Spark 3.5 event logs."""
import argparse
from collections import defaultdict
from datetime import date
from decimal import Decimal,localcontext
import json
from pathlib import Path
import time

from nexus.etl import transform
from nexus.ingestion import ingest
from nexus.supplemental import require,write_report
from nexus.warehouse_oracle import scaled,fixed

def exchange_count(plan):
    return int("Exchange" in plan.get("nodeName",""))+sum(exchange_count(x) for x in plan.get("children",[]))

def event_metrics(paths,group):
    """Associate SQL execution -> jobs -> stages -> successful task attempts.
    Count a shared stage once per measured SQL execution; exclude prior jobs."""
    jobs=[];starts={};updates={};ends=set();tasks=defaultdict(list);completed=set()
    for path in paths:
        with path.open() as f:
            for line in f:
                e=json.loads(line)
                event=e.get("Event","")
                if event.endswith("SparkListenerSQLExecutionStart"):
                    starts[str(e["executionId"])]=e
                elif event.endswith("SparkListenerSQLAdaptiveExecutionUpdate"):
                    updates[str(e["executionId"])]=e
                elif event.endswith("SparkListenerSQLExecutionEnd"):
                    ends.add(str(e["executionId"]))
                elif event=="SparkListenerJobStart":
                    p=e.get("Properties") or {}
                    if p.get("spark.jobGroup.id")==group:
                        jobs.append(e)
                elif event=="SparkListenerStageCompleted":
                    info=e["Stage Info"]
                    if not info.get("Failure Reason"):
                        completed.add((info["Stage ID"],info["Stage Attempt ID"]))
                elif event=="SparkListenerTaskEnd":
                    tasks[(e["Stage ID"],e["Stage Attempt ID"])].append(e)
    ids={str(x["Properties"]["spark.sql.execution.id"]) for x in jobs if "spark.sql.execution.id" in x["Properties"]}
    require(len(ids)==1 and bool(jobs),"SQL/job group mapping")
    ident=next(iter(ids))
    require(ident in starts and ident in ends,"SQL lifecycle incomplete")
    stages={sid for j in jobs for sid in j["Stage IDs"]}
    stage_results=[]
    for sid in sorted(stages):
        candidates=[key for key in completed if key[0]==sid and key in tasks]
        # A stage skipped due to reuse has no fresh task execution in this group.
        # Job-start timestamps exclude executions before the selected query.
        earliest=min(j["Submission Time"] for j in jobs)
        active=[k for k in candidates if any(t["Task Info"]["Launch Time"]>=earliest for t in tasks[k])]
        if not active:
            continue
        key=max(active,key=lambda k:k[1])
        selected=[e for e in tasks[key] if e["Task Info"]["Launch Time"]>=earliest and e["Task End Reason"]["Reason"]=="Success"]
        require(bool(selected) and len({e["Task Info"]["Index"] for e in selected})==len(selected),"duplicate or missing successful task")
        metrics=[]
        for e in selected:
            m=e["Task Metrics"]
            sr=m["Shuffle Read Metrics"];sw=m["Shuffle Write Metrics"];inp=m["Input Metrics"]
            metrics.append({"partition":e["Task Info"]["Index"],
                "input_records":inp["Records Read"],"input_bytes":inp["Bytes Read"],
                "shuffle_read_bytes":sr["Remote Bytes Read"]+sr["Local Bytes Read"],
                "shuffle_read_records":sr["Total Records Read"],
                "shuffle_write_bytes":sw["Shuffle Bytes Written"],
                "shuffle_write_records":sw["Shuffle Records Written"],
                "memory_spill_bytes":m["Memory Bytes Spilled"],"disk_spill_bytes":m["Disk Bytes Spilled"]})
        stage_results.append({"stage_id":sid,"stage_attempt":key[1],"task_count":len(metrics),"partitions":sorted(metrics,key=lambda x:x["partition"])})
    require(bool(stage_results),"no attributable completed task metrics")
    fields=("input_records","input_bytes","shuffle_read_bytes","shuffle_read_records","shuffle_write_bytes","shuffle_write_records","memory_spill_bytes","disk_spill_bytes")
    initial=starts[ident]["sparkPlanInfo"]
    final=updates.get(ident,starts[ident])["sparkPlanInfo"]
    return {"execution_id":int(ident),"job_ids":[j["Job ID"] for j in jobs],"stages":stage_results,
            "totals":{k:sum(t[k] for s in stage_results for t in s["partitions"]) for k in fields},
            "initial_exchange_count":exchange_count(initial),"final_exchange_count":exchange_count(final),
            "adaptive_updates_observed":ident in updates,
            "initial_event_plan":starts[ident]["physicalPlanDescription"],
            "final_event_plan":updates.get(ident,starts[ident])["physicalPlanDescription"]}

def independent_oracle(path):
    import pyarrow.parquet as pq
    buckets=defaultdict(lambda:[0,0])
    for batch in pq.ParquetFile(path).iter_batches(batch_size=25000,columns=["event_time_us","quantity"]):
        for row in batch.to_pylist():
            hour=(row["event_time_us"]//3_600_000_000)%24
            key=hour%4
            buckets[key][0]+=1
            buckets[key][1]+=scaled(row["quantity"])
    return [(int(k),v[0],fixed(v[1],18)) for k,v in sorted(buckets.items())]

def run(root,out):
    from pyspark.sql import SparkSession,functions as F
    root=root.resolve();out=out.resolve()
    root.mkdir(parents=True,exist_ok=True)
    eventdir=root/"events";eventdir.mkdir(exist_ok=False)
    day=date(2025,1,2)
    manifest=transform(root,ingest(root,"BTCUSDT",day))
    path=root/manifest["parquet_path"]
    oracle=independent_oracle(path)
    spark=(SparkSession.builder.master("local[2]").appName("NEXUS execution metrics")
           .config("spark.sql.session.timeZone","UTC").config("spark.sql.ansi.enabled","true")
           .config("spark.eventLog.enabled","true").config("spark.eventLog.dir",eventdir.as_uri())
           .config("spark.eventLog.compress","false").config("spark.eventLog.rolling.enabled","false")
           .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","8")
           .config("spark.sql.autoBroadcastJoinThreshold","-1").getOrCreate())
    sc=spark.sparkContext
    measured={}
    try:
        version=spark.version
        source=spark.read.parquet(str(path)).select("quantity",F.hour("event_time").alias("event_hour"))
        dim=spark.range(24).select(F.col("id").cast("int").alias("event_hour"),(F.col("id")%4).alias("segment"))
        for name,hint,aqe,parts in (("sort_merge","merge",False,8),("broadcast","broadcast",False,8),("adaptive",None,True,32)):
            spark.conf.set("spark.sql.adaptive.enabled",str(aqe).lower())
            spark.conf.set("spark.sql.shuffle.partitions",str(parts))
            spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold","10485760")
            group="nexus-execution-"+name
            sc.setJobGroup(group,group)
            right=dim.hint(hint) if hint else dim
            q=source.join(right,"event_hour").groupBy("segment").agg(F.count("*").alias("rows"),F.sum("quantity").alias("quantity"))
            initial=q._jdf.queryExecution().executedPlan().toString()
            start=time.perf_counter()
            actual=sorted((int(r["segment"]),int(r["rows"]),format(r["quantity"],".18f")) for r in q.collect())
            ms=(time.perf_counter()-start)*1000
            final=q._jdf.queryExecution().executedPlan().toString()
            require(actual==oracle,"Spark exact oracle mismatch")
            measured[name]={"job_group":group,"initial_plan":initial,"final_plan":final,"duration_ms":ms,
                            "shuffle_partitions_config":parts,"aqe_enabled":aqe,"result":actual}
            sc.setLocalProperty('spark.jobGroup.id',None)
            sc.setLocalProperty('spark.job.description',None)
        require("SortMergeJoin" in measured["sort_merge"]["final_plan"] and "BroadcastHashJoin" in measured["broadcast"]["final_plan"],"join strategy")
    finally:
        spark.stop()
    paths=[p for p in eventdir.iterdir() if p.is_file() and not p.name.startswith(".")]
    require(bool(paths),"missing Spark event logs")
    for name,x in measured.items():
        x["execution"]=event_metrics(paths,x["job_group"])
    write_report(out,"spark",{"spark_version":version,"source":{"symbol":"BTCUSDT","source_date":str(day),"sha256":manifest["sha256"],"rows":manifest["output_rows"]},
        "oracle":oracle,"strategies":measured,
        "validation":{"result_parity":True,"execution_mapping":True,"metrics_complete":True,"plans":True},
        "scope":"Historical trades with a synthetic 24-row hour dimension. Local Spark; metrics count successful task attempts of completed attributed stages; reused prior stages excluded. No forced spill or skew. Actual adaptive changes and zero spill are reported without assuming an effect."})

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/spark-execution"))
    p.add_argument("--out",type=Path,default=Path("data/supplemental/spark"))
    a=p.parse_args()
    run(a.root,a.out)
if __name__=="__main__":
    main()
