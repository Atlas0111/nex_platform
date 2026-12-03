"""Historical ClickHouse query-log measurements on existing dbt models."""
import argparse
from datetime import date,timedelta
from decimal import Decimal,localcontext
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import time
from urllib.parse import urlencode
from urllib.request import Request,urlopen
from uuid import uuid4

from nexus.etl import transform
from nexus.ingestion import ingest
from nexus.warehouse import DDL,ENGINE,COLUMNS,client,query,load_stage,dbt_build,compare_gold
from nexus.backfill_lab import CombinedOracle,exact_fact,replace
from nexus.supplemental import require,write_report

METRICS=("read_rows","read_bytes","memory_usage","query_duration_ms")
TARGET_MIN=8_000_000
TARGET=9_000_000
MAX_ROWS=12_000_000
SETTINGS={"use_query_cache":0,"use_query_condition_cache":0,"use_uncompressed_cache":0,
          "log_queries":1,"log_queries_min_query_duration_ms":0,"log_queries_probability":1,
          "max_threads":2,"optimize_trivial_count_query":0}

def http_query(sql,query_id):
    host=os.environ.get("NEXUS_CH_HOST","127.0.0.1")
    params={"query_id":query_id,**SETTINGS}
    req=Request("http://"+host+":8123/?"+urlencode(params),data=(sql+" FORMAT JSONCompact").encode(),
                headers={"X-ClickHouse-User":os.environ.get("NEXUS_CH_USER","nexus"),
                         "X-ClickHouse-Key":os.environ["NEXUS_CH_PASSWORD"]})
    with urlopen(req,timeout=180) as response:
        return json.load(response)["data"]

def normalized(rows):
    return [(int(r[0]),Decimal(r[1])) for r in rows]

def oracle_total(oracle):
    with localcontext() as ctx:
        ctx.prec=90
        rows=oracle.daily_rows()
        return [(sum(r[4] for r in rows),sum((Decimal(r[5]) for r in rows),Decimal(0)))]

def measure(c,sql,expected,prefix):
    out={}
    for cache in ("cold_mark","warm_mark"):
        trials=[]
        for i in range(3):
            c.command("SYSTEM DROP MARK CACHE")
            if cache=="warm_mark":
                require(normalized(http_query(sql,prefix+"-prime-"+uuid4().hex))==expected,"warmup parity")
            c.command("SYSTEM FLUSH LOGS")
            ident=prefix+"-"+cache+"-"+str(i+1)+"-"+uuid4().hex
            actual=normalized(http_query(sql,ident))
            require(actual==expected,"query result differs from independent oracle")
            c.command("SYSTEM FLUSH LOGS")
            log=query(c,f"""SELECT read_rows,read_bytes,memory_usage,query_duration_ms,
                    toString(query_cache_usage),ProfileEvents['MarkCacheHits'],ProfileEvents['MarkCacheMisses']
                    FROM system.query_log WHERE type='QueryFinish' AND query_id='{ident}'""")
            require(len(log)==1,"expected one QueryFinish for fixed query ID")
            r=log[0]
            require(str(r[4]).lower()=="none","query cache unexpectedly used")
            trials.append({"query_id":ident,**{k:int(v) for k,v in zip(METRICS,r[:4])},
                           "query_cache_usage":r[4],"mark_cache_hits":int(r[5]),"mark_cache_misses":int(r[6])})
        out[cache]={"trials":trials,"median":{k:statistics.median(r[k] for r in trials) for k in METRICS}}
    return out

def storage(c,db):
    return [{"table":t,"rows":n,"bytes":b,"parts":p} for t,n,b,p in query(c,
        f"SELECT table,sum(rows),sum(bytes_on_disk),count() FROM system.parts WHERE active AND database='{db}' GROUP BY table ORDER BY table")
        if t in ("fact_agg_trades","mart_market_1m","mart_market_daily","dim_market")]

def canonical_gold(c,db):
    out={}
    for table in ("mart_market_1m","mart_market_daily"):
        rows=query(c,f"SELECT * FROM {db}.{table} ORDER BY ALL")
        payload=json.dumps(rows,default=str,separators=(",",":")).encode()
        out[table]=hashlib.sha256(payload).hexdigest()
    return out

def compare_strategies(c,db,entries,label,builds):
    oracle=CombinedOracle(entries)
    compare_gold(c,db,oracle)
    expected=oracle_total(oracle)
    fact=f"{db}.fact_agg_trades"
    n,distinct=query(c,f"SELECT count(),uniqExact(tuple(venue,market_type,symbol,agg_trade_id)) FROM {fact}")[0]
    require(n==distinct==expected[0][0],"fact uniqueness")
    for (symbol,day),entry in entries.items():
        exact_fact(c,fact,entry["stage"],symbol,day,entry["manifest"]["output_rows"])
    sqls={"fact_scan":f"SELECT count(),toString(sum(toDecimal256(quantity,18))) FROM {fact}",
          "minute_mart":f"SELECT sum(aggregate_event_count),toString(sum(base_quantity)) FROM {db}.mart_market_1m",
          "daily_mart":f"SELECT sum(aggregate_event_count),toString(sum(base_quantity)) FROM {db}.mart_market_daily"}
    return {"label":label,"fact_rows":n,"partitions":[{k:v["manifest"][k] for k in ("symbol","source_date","sha256","generation","output_rows","parquet_bytes")} for v in entries.values()],
            "oracle":{"count":expected[0][0],"quantity":str(expected[0][1])},
            "strategies":{k:measure(c,sql,expected,label+"-"+k) for k,sql in sqls.items()},
            "storage":storage(c,db),"dbt_builds":list(builds),"gold_hashes":canonical_gold(c,db)}

def sorting(c,db,entry):
    fact=f"{db}.fact_agg_trades"
    stage=entry["stage"]
    # Identical single-partition data, explicit index granularity and codec defaults.
    tables={"time_order":f"{db}.sort_time","price_order":f"{db}.sort_price"}
    for name,order in (("time_order","symbol,event_time_us,agg_trade_id"),("price_order","symbol,price,agg_trade_id")):
        table=tables[name]
        c.command(f"CREATE TABLE {table} ({DDL}) ENGINE=MergeTree() ORDER BY ({order}) SETTINGS index_granularity=8192,index_granularity_bytes=0")
        cols=",".join(COLUMNS)
        c.command(f"INSERT INTO {table} ({cols}) SELECT {cols} FROM {stage}")
        c.command(f"OPTIMIZE TABLE {table} FINAL")
    low=int(query(c,f"SELECT min(event_time_us) FROM {stage}")[0][0])
    start=low//3_600_000_000*3_600_000_000
    end=start+3_600_000_000
    where=f"event_time_us>={start} AND event_time_us<{end}"
    aggregate="SELECT count(),toString(sum(toDecimal256(quantity,18))) FROM "
    expected=normalized(query(c,aggregate+stage+" WHERE "+where))
    require(expected[0][0]>0,"empty pruning predicate")
    n=entry["manifest"]["output_rows"]
    out={}
    for name,table in tables.items():
        cols=",".join(COLUMNS)
        for a,b in ((table,stage),(stage,table)):
            require(query(c,f"SELECT count() FROM (SELECT {cols} FROM {a} EXCEPT DISTINCT SELECT {cols} FROM {b})")[0][0]==0,"sorting data mismatch")
        require(query(c,f"SELECT count() FROM {table}")[0][0]==n,"sorting row count")
        sql=aggregate+table+" WHERE "+where
        metrics=measure(c,sql,expected,"sort-"+name)
        out[name]={"metrics":metrics,"explain_indexes":"\n".join(str(x[0]) for x in query(c,"EXPLAIN indexes=1 "+sql)),
                   "read_ratio":{k:v["median"]["read_rows"]/n for k,v in metrics.items()}}
    return {"rows":n,"start_us":start,"end_us":end,"result_rows":expected[0][0],"strategies":out,
            "index_granularity":8192}

def run(root,out):
    root=root.resolve()
    out=out.resolve()
    root.mkdir(parents=True,exist_ok=True)
    project=Path(__file__).resolve().parents[2]/"warehouse"
    db="nexus_execution_"+uuid4().hex
    c=client()
    entries={}
    builds=[]
    total=0
    scales=[]
    try:
        version=query(c,"SELECT version()")[0][0]
        c.command(f"CREATE DATABASE {db}")
        fact=f"{db}.fact_agg_trades"
        c.command(f"CREATE TABLE {fact} ({DDL}) {ENGINE}")
        for i in range(7):
            symbol="BTCUSDT"
            day=date(2025,1,2)+timedelta(days=i)
            manifest=transform(root,ingest(root,symbol,day))
            if total+manifest["output_rows"]>MAX_ROWS:
                break
            stage=f"{db}.stage_{i}"
            c.command(f"CREATE TABLE {stage} ({DDL}) {ENGINE}")
            oracle,load_s=load_stage(c,stage,root/manifest["parquet_path"],manifest["sha256"],symbol,day)
            require(oracle.daily_rows()[0][4]==manifest["output_rows"],"source row mismatch")
            replace(c,fact,stage,symbol,day)
            entries[(symbol,day)]={"manifest":manifest,"stage":stage,"oracle":oracle}
            total+=manifest["output_rows"]
            b=dbt_build(project,db,symbol,day,root/"dbt"/str(i))
            builds.append({"day":str(day),"kind":"initial" if i==0 else "incremental",
                           "seconds":b["seconds"],"stage_load_seconds":load_s})
            if i==0:
                scales.append(compare_strategies(c,db,entries,"single_partition",builds))
                pruning=sorting(c,db,entries[(symbol,day)])
                for name in ("sort_time","sort_price"):
                    c.command(f"DROP TABLE {db}.{name}")
            if total>=TARGET:
                break
        require(TARGET_MIN<=total<=MAX_ROWS and len(entries)>1,"historical target not reached within bounded partitions")
        scales.append(compare_strategies(c,db,entries,"multi_day",builds))
        incremental=scales[-1]["gold_hashes"]
        target=root/"dbt"/"full-refresh"
        env={**os.environ,"NEXUS_CH_DB":db,"DBT_SEND_ANONYMOUS_USAGE_STATS":"false"}
        start=time.perf_counter()
        subprocess.run(["dbt","build","--full-refresh","--project-dir",str(project),"--profiles-dir",str(project),
                        "--target-path",str(target),"--vars",json.dumps({"symbol":symbol,"source_date":str(day)})],
                       env=env,check=True,timeout=480)
        full_ms=(time.perf_counter()-start)*1000
        compare_gold(c,db,CombinedOracle(entries))
        full=canonical_gold(c,db)
        require(incremental==full,"incremental and full materialization differ")
        write_report(out,"warehouse",{"clickhouse_version":version,"scales":scales,"sorting_key":pruning,
          "full_refresh":{"duration_ms":full_ms,"incremental_hashes":incremental,"full_hashes":full},
          "validation":{"source_integrity":True,"oracle_parity":True,"incremental_full_parity":True,"query_log":True,"sorting_key":True},
          "scope":"Historical complete UTC partitions only. Query-result, condition and uncompressed caches disabled; cold mark cache drops marks before each trial; warm primes the same query. OS page cache uncontrolled. Build time includes dbt overhead; freshness is a batch refresh design, not a measured service latency."})
    finally:
        c.close()

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/warehouse-execution"))
    p.add_argument("--out",type=Path,default=Path("data/supplemental/warehouse"))
    a=p.parse_args()
    run(a.root,a.out)

if __name__=="__main__":
    main()
