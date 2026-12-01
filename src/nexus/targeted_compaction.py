"""Real partition-scoped Iceberg rewrite with cross-engine snapshot parity."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import time
from uuid import uuid4

from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require
from nexus.remote_lakehouse import session,snapshot_id,TABLE,ICEBERG_VERSION
from nexus.trino_serving import query,SQL_TABLE,TRINO_VERSION
from nexus.partition_recovery import fixture,compare,counts,frame,spark_rows,TARGET

KEY="/".join(TARGET)
CHECKS={"runtime_versions","small_file_fixture","target_file_reduction","untouched_files_preserved",
        "rewrite_result_accounting","spark_current_parity","spark_prior_parity",
        "trino_current_parity","trino_prior_parity","distinct_snapshots"}
SCOPE="Synthetic 24-row six-partition Iceberg fixture. Four append batches create four files per partition; selective binpack rewrites one partition only. Exact file identity and seven-field row parity across Spark and Trino. Metadata file sizes and one rewrite duration are observations, not a throughput or production speedup claim."

def inventory(spark):
    rows=spark.sql(f"SELECT cast(partition.event_date as string),partition.symbol,file_path,record_count,file_size_in_bytes FROM {TABLE}.files WHERE content=0").collect()
    result={}
    for day,symbol,path,n,b in rows:
        key=day+"/"+symbol
        result.setdefault(key,[]).append({"id":hashlib.sha256(path.encode()).hexdigest(),"rows":n,"bytes":b})
    return {k:sorted(v,key=lambda x:x["id"]) for k,v in sorted(result.items())}

def validate_inventory(before,after):
    keys=set(counts(fixture()))
    require(set(before)==set(after)==keys,"partition coverage")
    for side in (before,after):
        seen=set()
        for key,items in side.items():
            require(type(items) is list and 1<=len(items)<=4,"file count")
            for item in items:
                ident=item["id"]
                require(isinstance(ident,str) and len(ident)==64 and all(c in "0123456789abcdef" for c in ident) and ident not in seen,"file identity")
                require(type(item["rows"]) is int and item["rows"]>0 and type(item["bytes"]) is int and item["bytes"]>0,"file metadata")
                seen.add(ident)
            require(sum(x["rows"] for x in items)==4,"partition row accounting")
    require(all(len(v)==4 for v in before.values()),"fragmented fixture")
    require(len(after[KEY])==1 and {x["id"] for x in before[KEY]}.isdisjoint({x["id"] for x in after[KEY]}),"target file replacement")
    require(all(before[k]==after[k] for k in keys if k!=KEY),"untouched partition files changed")
    return {"before_files":sum(map(len,before.values())),"after_files":sum(map(len,after.values())),
            "target_before":len(before[KEY]),"target_after":len(after[KEY]),
            "before_bytes":sum(x["bytes"] for v in before.values() for x in v),
            "after_bytes":sum(x["bytes"] for v in after.values() for x in v)}

def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_targeted_compaction" and r["status"]=="passed","report identity")
    require(r["scope"]==SCOPE and r["target_partition"]==list(TARGET),"fixture scope")
    require(r["spark_version"]=="3.5.5" and r["iceberg_version"]==ICEBERG_VERSION and r["trino_version"]==TRINO_VERSION,"runtime versions")
    snapshots=r["snapshots"]
    require(set(snapshots)=={"before","after"} and len(set(snapshots.values()))==2 and all(isinstance(x,str) and x.isdigit() and 0<int(x)<2**63 for x in snapshots.values()),"snapshot identity")
    require(r["file_summary"]==validate_inventory(r["files_before"],r["files_after"]),"summary mismatch")
    require(r["rewrite"]=={"rewritten":4,"added":1},"rewrite accounting")
    t=r["rewrite_seconds"]
    require(type(t) in (float,int) and math.isfinite(t) and t>=0,"rewrite timing")
    observed=r["observed"]
    require(set(observed)=={"spark_before","spark_after","spark_prior","trino_current","trino_prior"},"observations")
    for rows in observed.values():
        compare(rows,fixture())
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"checks")
    return True

def prepare(state_path):
    import boto3
    from botocore.config import Config
    require(not state_path.exists(),"fresh state required")
    run_id=uuid4().hex
    bucket="nexus-"+run_id
    client=boto3.client("s3",endpoint_url="http://127.0.0.1:9000",region_name="us-east-1",
        config=Config(signature_version="s3v4",s3={"addressing_style":"path"},connect_timeout=3,read_timeout=30,retries={"max_attempts":1},request_checksum_calculation="when_required",response_checksum_validation="when_required"))
    deadline=time.monotonic()+60
    while True:
        try:
            client.list_buckets()
            break
        except Exception:
            if time.monotonic()>=deadline:
                raise
            time.sleep(1)
    client.create_bucket(Bucket=bucket)
    spark=session(bucket)
    spark.sparkContext.setLogLevel("WARN")
    try:
        require(spark.version=="3.5.5","Spark runtime")
        spark.sql("CREATE NAMESPACE remote.market")
        rows=fixture()
        for i in range(4):
            batch=frame(spark,rows[i::4])
            writer=batch.writeTo(TABLE)
            if i==0:
                writer.using("iceberg").partitionedBy("event_date","symbol").tableProperty("format-version","2").create()
            else:
                writer.append()
        first=snapshot_id(spark)
        before=inventory(spark)
        require(set(before)==set(counts(rows)) and all(len(v)==4 for v in before.values()),"four small files per partition required")
        initial=spark_rows(spark.table(TABLE))
        compare(initial,rows)
        started=time.monotonic()
        result=spark.sql("""CALL remote.system.rewrite_data_files(
            table => 'market.agg_trades', strategy => 'binpack',
            options => map('rewrite-all','true','target-file-size-bytes','33554432',
                           'max-concurrent-file-group-rewrites','1'),
            where => "event_date = DATE '2025-01-03' AND symbol = 'ETHUSDT'")""").collect()
        elapsed=time.monotonic()-started
        rewrite={"rewritten":sum(x["rewritten_data_files_count"] for x in result),
                 "added":sum(x["added_data_files_count"] for x in result)}
        require(rewrite=={"rewritten":4,"added":1},"rewrite result")
        second=snapshot_id(spark)
        require(first!=second,"compaction snapshot unchanged")
        after=inventory(spark)
        summary=validate_inventory(before,after)
        current=spark_rows(spark.table(TABLE))
        prior=spark_rows(spark.read.format("iceberg").option("snapshot-id",first).load(TABLE))
        compare(current,rows)
        compare(prior,rows)
        atomic_json(state_path,{"run_id":run_id,"bucket":bucket,"spark_version":spark.version,
            "snapshots":{"before":first,"after":second},"files_before":before,"files_after":after,
            "file_summary":summary,"rewrite":rewrite,"rewrite_seconds":elapsed,
            "observed":{"spark_before":initial,"spark_after":current,"spark_prior":prior}})
    finally:
        spark.stop()

def verify(state_path,evidence):
    require(not evidence.exists(),"fresh evidence required")
    s=json.loads(state_path.read_text())
    require(query("SELECT version()")==[[TRINO_VERSION]],"Trino runtime")
    first=s["snapshots"]["before"]
    require(isinstance(first,str) and first.isdigit() and 0<int(first)<2**63,"snapshot ID")
    select="SELECT cast(event_date AS varchar),symbol,agg_trade_id,cast(price AS varchar),cast(quantity AS varchar),event_time_us,buyer_is_maker FROM "+SQL_TABLE
    order=" ORDER BY event_date,symbol,agg_trade_id"
    current=query(select+order)
    prior=query(select+" FOR VERSION AS OF "+first+order)
    compare(current,fixture())
    compare(prior,fixture())
    report={k:v for k,v in s.items() if k!="bucket"}
    report.update({"schema_version":1,"mode":"synthetic_targeted_compaction","status":"passed",
        "completed_at":utc_now(),"engine":"Spark / Iceberg targeted compaction / Trino",
        "trino_version":TRINO_VERSION,"iceberg_version":ICEBERG_VERSION,"target_partition":list(TARGET),
        "observed":{**s["observed"],"trino_current":current,"trino_prior":prior},
        "validation":dict.fromkeys(sorted(CHECKS),True),"scope":SCOPE})
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_TARGETED_COMPACTION_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_TARGETED_COMPACTION_END")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("phase",choices=("prepare","verify"))
    p.add_argument("--state",type=Path,default=Path("data/targeted_compaction/state.json"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/targeted_compaction.json"))
    a=p.parse_args()
    if a.phase=="prepare":
        prepare(a.state)
    else:
        verify(a.state,a.evidence)

if __name__=="__main__":
    main()
