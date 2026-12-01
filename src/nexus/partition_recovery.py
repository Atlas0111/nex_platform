"""Bounded synthetic Spark/Iceberg partition replacement and Trino snapshot parity."""
import argparse
from collections import Counter
from decimal import Decimal
from datetime import date
import json
from pathlib import Path
import time
from uuid import uuid4

from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require
from nexus.remote_lakehouse import session,snapshot_id,TABLE,ICEBERG_VERSION
from nexus.trino_serving import query,SQL_TABLE,TRINO_VERSION

DAYS=("2025-01-02","2025-01-03","2025-01-04")
SYMBOLS=("BTCUSDT","ETHUSDT")
TARGET=(DAYS[1],SYMBOLS[1])
CHECKS={"runtime_versions","initial_spark_parity","corrected_spark_parity","initial_snapshot_spark_parity",
        "partition_scope","current_trino_parity","initial_snapshot_trino_parity","distinct_snapshots"}
SCOPE="Synthetic six date/symbol partitions, full seven-field fixture multiset parity across Spark and Trino. One dynamic partition overwrite, retained initial snapshot and unaffected partition parity. No historical archive, distributed benchmark, production recovery or cross-engine transaction claim."

def fixture(corrected=False):
    rows=[]
    for d,day in enumerate(DAYS):
        base=(date.fromisoformat(day)-date(1970,1,1)).days*86400000000
        for s,symbol in enumerate(SYMBOLS):
            for i in range(4):
                price=Decimal(100+d*10+s*5+i)/Decimal(10)
                if corrected and (day,symbol)==TARGET and i==1:
                    price+=Decimal("0.123456789012345678")
                rows.append([day,symbol,10000+d*100+s*10+i,format(price,"f"),"0.123456789012345678",base+i*1000000,i%2==0])
    return rows

def normalized(rows):
    require(isinstance(rows,list) and len(rows)==24,"fixture row count")
    out=[]
    for day,symbol,ident,price,quantity,stamp,maker in rows:
        require(day in DAYS and symbol in SYMBOLS and type(ident) is int and type(stamp) is int and type(maker) is bool,"fixture types")
        require(isinstance(price,str) and isinstance(quantity,str),"decimal transport")
        p,q=Decimal(price),Decimal(quantity)
        require(p.is_finite() and q.is_finite() and p>0 and q>0,"positive exact decimals")
        out.append((day,symbol,ident,p,q,stamp,maker))
    require(len({(x[1],x[2]) for x in out})==24,"distinct fixture keys")
    return Counter(out)

def compare(actual,expected):
    require(normalized(actual)==normalized(expected),"cross-engine fixture mismatch")

def counts(rows):
    return dict(sorted(Counter(x[0]+"/"+x[1] for x in rows).items()))

def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_partition_recovery" and r["status"]=="passed","report identity")
    require(r["spark_version"]=="3.5.5" and r["trino_version"]==TRINO_VERSION and r["iceberg_version"]==ICEBERG_VERSION,"runtime versions")
    require(r["scope"]==SCOPE and r["target_partition"]==list(TARGET),"fixture scope")
    s=r["snapshots"]
    require(set(s)=={"initial","corrected"} and len(set(s.values()))==2 and all(isinstance(v,str) and v.isdigit() and 0<int(v)<2**63 for v in s.values()),"snapshot IDs")
    observed=r["observed"]
    require(set(observed)=={"spark_initial","spark_corrected","spark_time_travel","trino_current","trino_time_travel"},"observation coverage")
    for name,rows in observed.items():
        compare(rows,fixture(name in ("spark_corrected","trino_current")))
    require(r["partition_counts"]==counts(fixture()) and r["corrected_rows"]==1,"partition accounting")
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"validation coverage")
    return True

def spark_rows(frame):
    return [list(r) for r in frame.selectExpr("cast(event_date as string) as event_date","symbol","agg_trade_id","cast(price as string) as price","cast(quantity as string) as quantity","event_time_us","buyer_is_maker").orderBy("event_date","symbol","agg_trade_id").collect()]

def frame(spark,rows):
    return spark.createDataFrame(rows,"event_date string,symbol string,agg_trade_id long,price string,quantity string,event_time_us long,buyer_is_maker boolean").selectExpr("cast(event_date as date) as event_date","symbol","agg_trade_id","cast(price as decimal(38,18)) as price","cast(quantity as decimal(38,18)) as quantity","event_time_us","buyer_is_maker")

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
        frame(spark,fixture()).writeTo(TABLE).using("iceberg").partitionedBy("event_date","symbol").tableProperty("format-version","2").create()
        initial=snapshot_id(spark)
        before=spark_rows(spark.table(TABLE))
        compare(before,fixture())
        changed=[r for r in fixture(True) if tuple(r[:2])==TARGET]
        require(len(changed)==4,"single partition replacement")
        frame(spark,changed).writeTo(TABLE).overwritePartitions()
        corrected=snapshot_id(spark)
        require(initial!=corrected,"new snapshot")
        after=spark_rows(spark.table(TABLE))
        compare(after,fixture(True))
        old=spark_rows(spark.read.format("iceberg").option("snapshot-id",initial).load(TABLE))
        compare(old,fixture())
        require(counts(before)==counts(after)==counts(old),"partition row accounting")
        atomic_json(state_path,{"run_id":run_id,"bucket":bucket,"spark_version":spark.version,"snapshots":{"initial":initial,"corrected":corrected},"observed":{"spark_initial":before,"spark_corrected":after,"spark_time_travel":old}})
    finally:
        spark.stop()

def verify(state_path,evidence):
    require(not evidence.exists(),"fresh evidence required")
    s=json.loads(state_path.read_text())
    require(query("SELECT version()")==[[TRINO_VERSION]],"Trino runtime")
    snapshots=s["snapshots"]
    require(all(isinstance(v,str) and v.isdigit() and 0<int(v)<2**63 for v in snapshots.values()),"snapshot ID")
    select="SELECT cast(event_date AS varchar),symbol,agg_trade_id,cast(price AS varchar),cast(quantity AS varchar),event_time_us,buyer_is_maker FROM "+SQL_TABLE
    order=" ORDER BY event_date,symbol,agg_trade_id"
    current=query(select+order)
    old=query(select+" FOR VERSION AS OF "+snapshots["initial"]+order)
    compare(current,fixture(True))
    compare(old,fixture())
    observed={**s["observed"],"trino_current":current,"trino_time_travel":old}
    report={"schema_version":1,"mode":"synthetic_partition_recovery","status":"passed","run_id":s["run_id"],"completed_at":utc_now(),"engine":"Spark / Iceberg / Trino multi-partition recovery","spark_version":s["spark_version"],"trino_version":TRINO_VERSION,"iceberg_version":ICEBERG_VERSION,"snapshots":snapshots,"target_partition":list(TARGET),"partition_counts":counts(current),"corrected_rows":1,"observed":observed,"validation":dict.fromkeys(sorted(CHECKS),True),"scope":SCOPE}
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_PARTITION_RECOVERY_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_PARTITION_RECOVERY_END")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("phase",choices=("prepare","verify"))
    p.add_argument("--state",type=Path,default=Path("data/partition_recovery/state.json"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/partition_recovery.json"))
    a=p.parse_args()
    if a.phase=="prepare":
        prepare(a.state)
    else:
        verify(a.state,a.evidence)

if __name__=="__main__":
    main()
