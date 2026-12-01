"""Disposable ClickHouse warehouse and dbt build with independently checked marts."""
import argparse
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import time
from uuid import uuid4

from nexus.etl import transform, plan
from nexus.ingestion import ingest, atomic_json, utc_now
from nexus.warehouse_oracle import Oracle, FIELDS

COLUMNS = ("venue","market_type","symbol","agg_trade_id","price","quantity","first_trade_id",
           "last_trade_id","event_time_us","event_date","buyer_is_maker","best_price_match","archive_sha256")
DDL = """
venue String, market_type String, symbol String, agg_trade_id Int64,
price Decimal(38,18), quantity Decimal(38,18), first_trade_id Int64, last_trade_id Int64,
event_time_us Int64, event_date Date, buyer_is_maker Bool, best_price_match Bool, archive_sha256 String,
event_time DateTime64(6,'UTC') MATERIALIZED fromUnixTimestamp64Micro(event_time_us,'UTC')
"""
ENGINE = "ENGINE=MergeTree() PARTITION BY (event_date,symbol) ORDER BY (symbol,event_time_us,agg_trade_id)"
FIXTURE_HASH = hashlib.sha256(b"NEXUS-warehouse-fixture-v1").hexdigest()


def client():
    import clickhouse_connect
    deadline = time.monotonic()+90
    while True:
        try:
            return clickhouse_connect.get_client(host=os.environ.get("NEXUS_CH_HOST","127.0.0.1"),
                    port=8123,username=os.environ.get("NEXUS_CH_USER","nexus"),
                    password=os.environ["NEXUS_CH_PASSWORD"],connect_timeout=5,
                    send_receive_timeout=120,settings={"max_threads":2})
        except Exception:
            if time.monotonic()>=deadline:
                raise
            time.sleep(2)


def fixture(path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from decimal import Decimal
    rows=[]
    for i in range(1,7):
        rows.append(dict(venue="binance",market_type="spot",symbol="BTCUSDT",agg_trade_id=i,
            price=Decimal("100.123456789012345678"),quantity=Decimal("0.010000000000000001"),
            first_trade_id=i,last_trade_id=i,event_time_us=1735776000000000+i*60_000_000,
            event_date=date(2025,1,2),buyer_is_maker=bool(i%2),best_price_match=True,archive_sha256=FIXTURE_HASH))
    schema=pa.schema([(k,pa.decimal128(38,18) if k in ("price","quantity") else
        pa.int64() if k in ("agg_trade_id","first_trade_id","last_trade_id","event_time_us") else
        pa.date32() if k=="event_date" else pa.bool_() if k in ("buyer_is_maker","best_price_match") else pa.string())
        for k in COLUMNS])
    path.parent.mkdir(parents=True,exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows,schema=schema),path)
    return len(rows)


def query(c, sql):
    return c.query(sql).result_rows


def fact_summary(c, table):
    return tuple(query(c,f"""SELECT count(),uniqExact(tuple(venue,market_type,symbol,agg_trade_id)),
        toString(sum(toDecimal256(quantity,18))),
        toString(sum(multiplyDecimal(toDecimal256(price,18),toDecimal256(quantity,18),36))),
        uniqExact(archive_sha256),any(archive_sha256)
        FROM {table}""")[0])


def expected_summary(o,digest):
    d=o.daily_rows()
    if len(d)!=1:
        raise ValueError("single partition lab requires exactly one daily row")
    return (d[0][4],d[0][4],d[0][5],d[0][6],1,digest)


def compare_summary(c, table, o, digest):
    # String decimals are normalized to avoid driver precision or display formatting differences.
    from decimal import Decimal
    actual, expected=fact_summary(c,table),expected_summary(o,digest)
    if actual[:2]!=expected[:2] or actual[4:]!=expected[4:] or any(Decimal(actual[i])!=Decimal(expected[i]) for i in (2,3)):
        raise ValueError(f"fact reconciliation failed for {table}")


def load_stage(c, table, path, digest, symbol, day):
    import pyarrow as pa
    import pyarrow.parquet as pq
    o=Oracle()
    start=time.perf_counter()
    for batch in pq.ParquetFile(path).iter_batches(batch_size=25000,columns=list(COLUMNS)):
        for row in batch.to_pylist():
            if row["symbol"]!=symbol or row["event_date"]!=day or row["archive_sha256"]!=digest:
                raise ValueError("unexpected Silver partition or source hash")
            o.add(row)
        c.insert_arrow(table,pa.Table.from_batches([batch]))
    compare_summary(c,table,o,digest)
    return o,round(time.perf_counter()-start,6)


def dbt_build(project, db, symbol, day, target_dir):
    env={**os.environ,"NEXUS_CH_DB":db,"DBT_SEND_ANONYMOUS_USAGE_STATS":"false"}
    args=["dbt","build","--project-dir",str(project),"--profiles-dir",str(project),
          "--target-path",str(target_dir),"--vars",json.dumps({"symbol":symbol,"source_date":str(day)})]
    start=time.perf_counter()
    subprocess.run(args,env=env,check=True,timeout=240)
    results=json.loads((target_dir/"run_results.json").read_text())
    manifest=json.loads((target_dir/"manifest.json").read_text())
    nodes=manifest["nodes"]
    summary=[{"name":nodes[r["unique_id"]]["name"],"kind":nodes[r["unique_id"]]["resource_type"],
              "status":r["status"]} for r in results["results"]]
    if not summary or any(r["status"] not in ("success","pass") for r in summary):
        raise ValueError("dbt build contains failed or skipped nodes")
    models=[{"name":n["name"],"materialization":n["config"]["materialized"],
             "depends_on":n["depends_on"]["nodes"]} for n in nodes.values() if n["resource_type"]=="model"]
    return {"seconds":round(time.perf_counter()-start,6),"results":summary,"models":models,
            "dbt_version":results["metadata"]["dbt_version"]}


def compare_gold(c, db, oracle):
    from decimal import Decimal
    for table, expected, minute in [("mart_market_1m",oracle.minute_rows(),True),
                                    ("mart_market_daily",oracle.daily_rows(),False)]:
        keys="venue,market_type,symbol,toString(event_date)"+(",minute_us" if minute else "")
        fields="aggregate_event_count,"+",".join(f"toString({k})" for k in FIELDS[1:])
        got=sorted(tuple(r) for r in query(c,f"SELECT {keys},{fields} FROM {db}.{table}"))
        n=5 if minute else 4
        if len(got)!=len(expected):
            raise ValueError("Gold row count mismatch")
        for a,b in zip(got,expected):
            if a[:n+1]!=b[:n+1] or any(Decimal(x)!=Decimal(y) for x,y in zip(a[n+1:],b[n+1:])):
                raise ValueError(f"Gold exact parity failed: {table}")


def benchmark(c, db):
    sqls={"fact_scan":f"SELECT count(),toString(sum(toDecimal256(quantity,18))) FROM {db}.fact_agg_trades",
          "minute_mart":f"SELECT sum(aggregate_event_count),toString(sum(base_quantity)) FROM {db}.mart_market_1m"}
    from decimal import Decimal
    def normalized(rows):
        return [(int(r[0]),Decimal(r[1])) for r in rows]
    expected=normalized(query(c,sqls["fact_scan"]))
    out={}
    for name,sql in sqls.items():
        if normalized(query(c,sql))!=expected:
            raise ValueError("benchmark warmup mismatch")
        times=[]
        for _ in range(3):
            start=time.perf_counter()
            actual=normalized(query(c,sql))
            times.append(round(time.perf_counter()-start,6))
            if actual!=expected:
                raise ValueError("benchmark parity failed")
        out[name]={"seconds":times,"median_seconds":statistics.median(times)}
    return {"strategies":out,"result_match":True,
            "methodology":"One warm-up and three timed HTTP queries per strategy, equivalent count and quantity; single-node, cache and run order uncontrolled."}


def run(a):
    root=a.root.resolve()
    day,symbol=a.date,a.symbol
    if a.evidence.exists():
        raise ValueError("choose a fresh evidence path")
    if a.fixture:
        if symbol!="BTCUSDT" or day!=date(2025,1,2):
            raise ValueError("fixture uses default symbol/date")
        path=root/"warehouse_fixture.parquet"
        expected=fixture(path)
        digest,mode=FIXTURE_HASH,"offline_fixture"
    else:
        plan([symbol],day,day)
        m=ingest(root,symbol,day)
        silver=transform(root,m)
        path=root/silver["parquet_path"]
        expected=silver["output_rows"]
        digest,mode=m["sha256"],"historical_batch"
    run_id=uuid4().hex
    db="nexus_"+run_id
    c=client()
    project=Path(__file__).resolve().parents[2]/"warehouse"
    work=root/"warehouse"/run_id
    work.mkdir(parents=True,exist_ok=False)
    fact,stage=f"{db}.fact_agg_trades",f"{db}.stage_agg_trades"
    try:
        version=query(c,"SELECT version()")[0][0]
        c.command(f"CREATE DATABASE {db}")
        for t in (fact,stage):
            c.command(f"CREATE TABLE {t} ({DDL}) {ENGINE}")
        o,load_seconds=load_stage(c,stage,path,digest,symbol,day)
        if o.daily_rows()[0][4]!=expected:
            raise ValueError("Silver row count mismatch")
        partition=f"(toDate('{day}'),'{symbol}')"
        start=time.perf_counter()
        c.command(f"ALTER TABLE {fact} REPLACE PARTITION {partition} FROM {stage}")
        replace_seconds=time.perf_counter()-start
        compare_summary(c,fact,o,digest)
        first=dbt_build(project,db,symbol,day,work/"dbt_first")
        compare_gold(c,db,o)
        # An invalid stage is detected before replacing the serving partition.
        before=fact_summary(c,fact)
        c.command(f"TRUNCATE TABLE {stage}")
        rejected=False
        try:
            compare_summary(c,stage,o,digest)
        except ValueError:
            rejected=True
        if not rejected or fact_summary(c,fact)!=before:
            raise ValueError("invalid-stage isolation failed")
        # Refill the staging table from the same source and replace the same partition.
        o2,reload_seconds=load_stage(c,stage,path,digest,symbol,day)
        c.command(f"ALTER TABLE {fact} REPLACE PARTITION {partition} FROM {stage}")
        compare_summary(c,fact,o2,digest)
        second=dbt_build(project,db,symbol,day,work/"dbt_incremental")
        compare_gold(c,db,o2)
        if o.daily_rows()!=o2.daily_rows() or fact_summary(c,fact)!=before:
            raise ValueError("rerun changed canonical summary")
        # Capture actual active bytes and rows, not a storage estimate.
        parts=query(c,f"""SELECT table,sum(rows),sum(bytes_on_disk),count()
            FROM system.parts WHERE active AND database='{db}'
            GROUP BY table ORDER BY table""")
        storage=[{"table":t,"rows":n,"bytes":b,"parts":p} for t,n,b,p in parts if t!="stage_agg_trades"]
        perf=benchmark(c,db)
        report={"schema_version":1,"run_id":run_id,"mode":mode,"status":"passed",
            "engine":"ClickHouse / dbt","completed_at":utc_now(),"symbol":symbol,"source_date":str(day),
            "sha256":digest,"input_rows":expected,"fact_rows":expected,
            "minute_rows":len(o.minute_rows()),"daily_rows":len(o.daily_rows()),
            "clickhouse_version":version,"dbt_version":first["dbt_version"],
            "validation":{"fact_count_unique_quantity_notional":True,"gold_full_metric_parity":True,
                "invalid_stage_blocked":True,"idempotent_partition_replace":True,"incremental_gold_parity":True},
            "timings":{"stage_load_and_oracle_seconds":load_seconds,"replace_seconds":round(replace_seconds,6),
                "reload_and_oracle_seconds":reload_seconds,"dbt_initial_seconds":first["seconds"],
                "dbt_incremental_seconds":second["seconds"]},
            "dbt":{"models":first["models"],"initial_results":first["results"],"incremental_results":second["results"]},
            "storage":storage,"benchmark":perf,
            "scope":"Disposable single-node warehouse; one nonempty partition, exact count/decimal Gold parity and identical-source rerun. Not a production SLA or cross-table atomic release."}
        atomic_json(a.evidence,report)
        print("NEXUS_WAREHOUSE_EVIDENCE_BEGIN")
        print(json.dumps(report,sort_keys=True))
        print("NEXUS_WAREHOUSE_EVIDENCE_END")
        return report
    finally:
        c.close()


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--symbol",default="BTCUSDT")
    p.add_argument("--date",type=date.fromisoformat,default=date(2025,1,2))
    p.add_argument("--root",type=Path,default=Path("data"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/warehouse.json"))
    p.add_argument("--fixture",action="store_true")
    run(p.parse_args())


if __name__=="__main__":
    main()
