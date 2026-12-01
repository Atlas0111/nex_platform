"""Bounded cross-engine serving: Spark-written Iceberg, Trino and PostgreSQL."""
import argparse
from decimal import Decimal
import json
from pathlib import Path
import re
import time
from urllib.parse import urlsplit
from urllib.request import Request,build_opener,HTTPRedirectHandler
from uuid import uuid4

from nexus.ingestion import ingest,atomic_json,utc_now
from nexus.etl import transform
from nexus.object_storage import Store,IMAGE
from nexus.remote_lakehouse import session,snapshot_id,TABLE
from nexus.reliability import require,digest,integer,DAY,SYMBOL
from nexus.serving_contract import contract,contract_digest,compile_query,compare,validate_group_records,exact_decimal,SPARK_VIEW

TRINO_VERSION="480"
TRINO_IMAGE="trinodb/trino:480"
BASE="http://127.0.0.1:8080"
MAX_BYTES=1024*1024
MAX_RESULT_ROWS=256
MAX_SOURCE_ROWS=2_000_000
SAMPLE_ROWS=128
NOON=1735819200000000
SQL_TABLE="lakehouse.market.agg_trades"
LABELS={True:"buyer_maker",False:"buyer_taker"}
CHECKS={"source_manifest","snapshot_parity","current_metric_parity","federated_metric_parity",
        "exact_bounded_row_parity","dimension_coverage","runtime_version","semantic_contract","exact_distinct_grain"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None


def local_uri(uri):
    u=urlsplit(uri)
    require(u.scheme=="http" and u.netloc=="127.0.0.1:8080" and
            u.path.startswith("/v1/statement") and not u.fragment,"Trino local endpoint only")
    return uri


def query(sql):
    """Consume actual Trino HTTP result pages, never interpolate user input."""
    url=BASE+"/v1/statement"
    data=sql.encode()
    opener=build_opener(NoRedirect())
    rows=[]
    pages=0
    deadline=time.monotonic()+120
    while url:
        require(time.monotonic()<deadline and pages<256,"Trino query budget")
        request=Request(local_uri(url),data=data,headers={"X-Trino-User":"nexus",
                        "X-Trino-Source":"nexus-serving-lab","Content-Type":"text/plain; charset=utf-8"})
        with opener.open(request,timeout=min(30,max(1,deadline-time.monotonic()))) as resp:
            raw=resp.read(MAX_BYTES+1)
        require(len(raw)<=MAX_BYTES,"Trino response budget")
        result=json.loads(raw)
        if result.get("error"):
            raise ValueError("Trino query failed: "+str(result["error"].get("message","unknown"))[:500])
        rows.extend(result.get("data",[]))
        require(len(rows)<=MAX_RESULT_ROWS,"Trino result row budget")
        url=result.get("nextUri")
        data=None
        pages+=1
    return rows


def decimal_text(v):
    # Preserve compatibility with the existing exact-decimal helper.
    return exact_decimal(v)


def normalize_metrics(rows):
    require(isinstance(rows,list) and 0<len(rows)<=2,"maker group count")
    result={}
    for side,count,quantity,low,high in rows:
        require(type(side) is bool and side not in result and integer(count) and count>0,"maker group identity")
        q,lo,hi=(decimal_text(v) for v in (quantity,low,high))
        require(Decimal(q)>0 and 0<Decimal(lo)<=Decimal(hi),"metric bounds")
        result[side]=(count,q,lo,hi)
    return result


def normalize_sample(rows):
    require(isinstance(rows,list) and len(rows)==SAMPLE_ROWS,"bounded sample size")
    output=[]
    ids=set()
    for ident,price,quantity,stamp,maker in rows:
        require(integer(ident) and ident>=0 and ident not in ids and integer(stamp)
                and type(maker) is bool,"sample identity")
        ids.add(ident)
        output.append((ident,decimal_text(price),decimal_text(quantity),stamp,maker))
    require([x[0] for x in output]==sorted(ids),"sample order")
    return output


def equal_metrics(expected,actual):
    a,b=normalize_metrics(expected),normalize_metrics(actual)
    require(a==b,"cross-engine metric mismatch")
    return sum(x[0] for x in a.values())


def spark_metrics(frame,spec):
    frame.createOrReplaceTempView(SPARK_VIEW)
    try:
        return [list(r) for r in frame.sparkSession.sql(compile_query(spec,"spark")).collect()]
    finally:
        frame.sparkSession.catalog.dropTempView(SPARK_VIEW)


def spark_sample(frame):
    return [list(r) for r in frame.selectExpr("agg_trade_id","cast(price as string)",
                "cast(quantity as string)","event_time_us","buyer_is_maker").orderBy("agg_trade_id").limit(SAMPLE_ROWS).collect()]




def prepare(root,state_path):
    """Create both historical snapshots in a fresh S3 bucket and JDBC catalog."""
    import boto3
    from botocore.config import Config
    from pyspark.sql import functions as F
    from nexus.spark_batch import CANONICAL
    require(not state_path.exists(),"fresh state path required")
    run_id=uuid4().hex
    root=root.resolve()/run_id
    root.mkdir(parents=True,exist_ok=False)
    client=boto3.client("s3",endpoint_url="http://127.0.0.1:9000",region_name="us-east-1",
        config=Config(signature_version="s3v4",s3={"addressing_style":"path"},connect_timeout=3,
            read_timeout=30,retries={"max_attempts":1},request_checksum_calculation="when_required",
            response_checksum_validation="when_required"))
    deadline=time.monotonic()+60
    while True:
        try:
            client.list_buckets()
            break
        except Exception:
            if time.monotonic()>=deadline:
                raise
            time.sleep(1)
    bucket="nexus-"+run_id
    client.create_bucket(Bucket=bucket)
    bronze=ingest(root,SYMBOL,DAY)
    silver=transform(root,bronze,max_rows=MAX_SOURCE_ROWS)
    store=Store(client,bucket,"historical")
    ident,objects=store.stage(root,bronze,silver)
    require(store.publish(ident,None)=="published" and store.current()[0]==ident,"source manifest publication")
    manifest=store.manifest(ident)
    require(all(manifest[k]==silver[k] for k in ("sha256","generation","output_rows")),"source manifest identity")
    spark=session(bucket)
    spark.sparkContext.setLogLevel("WARN")
    try:
        source=spark.read.parquet(str(root/silver["parquet_path"])).select(*CANONICAL)
        n=source.count()
        require(SAMPLE_ROWS<=n==silver["output_rows"]<=MAX_SOURCE_ROWS,"source row count")
        early=source.filter(F.col("event_time_us")<NOON)
        late=source.filter(F.col("event_time_us")>=NOON)
        n1=early.count()
        require(0<n1<n and late.count()==n-n1,"historical snapshot split")
        spark.sql("CREATE NAMESPACE remote.market")
        early.repartition(2).writeTo(TABLE).using("iceberg").partitionedBy("event_date").tableProperty("format-version","2").create()
        first=snapshot_id(spark)
        late.repartition(2).writeTo(TABLE).append()
        second=snapshot_id(spark)
        require(first!=second and first.isdigit() and second.isdigit(),"distinct snapshots")
        spec=contract()
        current=spark_metrics(source,spec)
        initial=spark_metrics(early,spec)
        require(sum(x[5] for x in current)==n and sum(x[5] for x in initial)==n1,"Spark metric accounting")
        compare(current,current)
        compare(initial,initial)
        sample=spark_sample(source)
        normalize_sample(sample)
        state={"run_id":run_id,"bucket":bucket,"spark_version":spark.version,"manifest_sha256":ident,
               **{k:silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows","duplicates","rejected_rows")},
               "snapshots":{"initial":first,"current":second},"initial_rows":n1,
               "current_metrics":current,"initial_metrics":initial,"sample":sample,
               "semantic_contract_sha256":contract_digest(spec)}
        atomic_json(state_path,state)
    finally:
        spark.stop()


def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="historical_batch" and r["status"]=="passed","serving report identity")
    require(r["trino_version"]==TRINO_VERSION and r["trino_image"]==TRINO_IMAGE and r["spark_version"]=="3.5.5","serving runtime")
    require(r["symbol"]==SYMBOL and r["source_date"]==str(DAY) and
            all(digest(r[k]) for k in ("sha256","generation","manifest_sha256")),"serving source identity")
    n=r["output_rows"]
    require(integer(n) and SAMPLE_ROWS<=n<=MAX_SOURCE_ROWS and r["input_rows"]==n+r["duplicates"]
            and r["rejected_rows"]==0,"serving row accounting")
    s=r["snapshots"]
    require(set(s)=={"initial","current"} and all(isinstance(v,str) and v.isdigit() and 0<int(v)<2**63 for v in s.values())
            and s["initial"]!=s["current"],"serving snapshots")
    require(0<r["initial_rows"]<n and r["current_rows"]==r["federated_rows"]==n
            and r["sample_rows"]==SAMPLE_ROWS and r["sample_mismatches"]==0,"serving parity accounting")
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"serving checks")
    require(set(r["dimension_labels"])==set(LABELS.values()),"dimension labels")
    require(r["semantic_contract_sha256"]==contract_digest(contract()),"semantic contract hash")
    groups=r["semantic_groups"]
    require(set(groups)=={"current","initial","federated"} and
            validate_group_records(groups["current"])==n and
            validate_group_records(groups["initial"])==r["initial_rows"] and
            validate_group_records(groups["federated"])==n and groups["current"]==groups["federated"],
            "semantic evidence parity")
    return True


def verify(state_path,evidence):
    require(not evidence.exists(),"fresh evidence path required")
    s=json.loads(state_path.read_text())
    require(query("SELECT version()")==[[TRINO_VERSION]],"Trino version mismatch")
    initial=s["snapshots"]["initial"]
    require(initial.isdigit() and 0<int(initial)<2**63,"invalid initial snapshot")
    spec=contract()
    require(s["semantic_contract_sha256"]==contract_digest(spec),"semantic contract changed after preparation")
    current_groups=compare(s["current_metrics"],query(compile_query(spec,"trino")))
    prior_groups=compare(s["initial_metrics"],query(compile_query(spec,"trino",snapshot=int(initial))))
    current=validate_group_records(current_groups)
    prior=validate_group_records(prior_groups)
    require(prior==s["initial_rows"] and current==s["output_rows"],"snapshot metric rows")
    dimensions=query("SELECT buyer_is_maker, label FROM reference.public.maker_dimension ORDER BY buyer_is_maker")
    require(len(dimensions)==2 and {x[0]:x[1] for x in dimensions}==LABELS,"dimension coverage")
    joined=query(compile_query(spec,"trino",federated=True))
    joined_groups=compare(s["current_metrics"],joined,federated=True)
    joined_rows=validate_group_records(joined_groups)
    require(joined_rows==current and joined_groups==current_groups,"federated metric accounting")
    sample=query("SELECT agg_trade_id,cast(price AS varchar),cast(quantity AS varchar),event_time_us,buyer_is_maker FROM "
                 +SQL_TABLE+" ORDER BY agg_trade_id LIMIT "+str(SAMPLE_ROWS))
    require(normalize_sample(s["sample"])==normalize_sample(sample),"bounded exact row mismatch")
    report={"schema_version":1,"status":"passed","mode":"historical_batch","run_id":s["run_id"],
            "completed_at":utc_now(),"engine":"Trino / Spark / Iceberg / PostgreSQL federation",
            "trino_version":TRINO_VERSION,"trino_image":TRINO_IMAGE,"spark_version":s["spark_version"],"s3_image":IMAGE,
            **{k:s[k] for k in ("symbol","source_date","sha256","generation","manifest_sha256","input_rows","output_rows",
                                "duplicates","rejected_rows","snapshots","initial_rows")},
            "current_rows":current,"federated_rows":joined_rows,"sample_rows":len(sample),"sample_mismatches":0,
            "dimension_labels":sorted(LABELS.values()),"semantic_contract_sha256":contract_digest(spec),
            "semantic_groups":{"current":current_groups,"initial":prior_groups,"federated":joined_groups},
            "validation":dict.fromkeys(sorted(CHECKS),True),
            "scope":"One historical symbol/day. Trino reads Spark-written Iceberg snapshots in S3 via shared PostgreSQL JDBC catalog, and joins a two-row synthetic PostgreSQL dimension. Exact daily grouped row/distinct-ID counts, base quantity sum and price extrema versus Spark, plus 128 ordered rows on five fields. Not full historical row-level parity, distributed performance, production semantic service or persistent infrastructure."}
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_TRINO_SERVING_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_TRINO_SERVING_END")


def main():
    p=argparse.ArgumentParser()
    p.add_argument("phase",choices=("prepare","verify"))
    p.add_argument("--root",type=Path,default=Path("data/trino_serving"))
    p.add_argument("--state",type=Path,default=Path("data/trino_serving/state.json"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/trino_serving.json"))
    a=p.parse_args()
    if a.phase=="prepare":
        prepare(a.root,a.state)
    else:
        verify(a.state,a.evidence)


if __name__=="__main__":
    main()
