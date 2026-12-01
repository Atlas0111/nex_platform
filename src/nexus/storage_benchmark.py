"""Bounded factorial Parquet layout benchmark over a verified historical Silver partition."""
import argparse
from datetime import date
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import resource
from statistics import median
import time
from uuid import uuid4

from nexus.etl import transform
from nexus.ingestion import ingest, atomic_json, utc_now
from nexus.reliability import require, digest, integer

SYMBOL="BTCUSDT"
DAY=date(2025,1,2)
MAX_ROWS=2_000_000
COLUMNS=("agg_trade_id","event_time_us","price","quantity")
CODECS=("snappy","zstd")
GROUPS=(16384,131072)
METHODS=("post_filter","predicate_pushdown")
TRIALS=3
SEED=42
LAYOUTS=tuple((codec,group) for codec in CODECS for group in GROUPS)


def sizes(total):
    require(integer(total) and 0<total<=MAX_ROWS,"benchmark row budget")
    return sorted({min(total,100_000),min(total,500_000),total})


def measure(fn):
    start=time.perf_counter()
    cpu=time.process_time()
    result=fn()
    return result,{"wall_seconds":time.perf_counter()-start,"cpu_seconds":time.process_time()-cpu}


def metadata(path,low,high):
    import pyarrow.parquet as pq
    pf=pq.ParquetFile(path)
    col=pf.schema_arrow.get_field_index("event_time_us")
    require(col>=0,"missing predicate field")
    groups=pf.metadata.num_row_groups
    eligible=eligible_rows=0
    for i in range(groups):
        rg=pf.metadata.row_group(i)
        stats=rg.column(col).statistics
        require(stats is not None and stats.has_min_max,"missing row-group statistics")
        if stats.max>=low and stats.min<high:
            eligible+=1
            eligible_rows+=rg.num_rows
    return {"file_bytes":path.stat().st_size,"row_groups":groups,
            "eligible_row_groups":eligible,"eligible_rows":eligible_rows}


def filter_rows(table,low,high):
    import pyarrow.compute as pc
    return table.filter(pc.and_(pc.greater_equal(table["event_time_us"],low),
                                pc.less(table["event_time_us"],high)))


def scan(path,method,low,high):
    import pyarrow.dataset as ds
    require(method in METHODS,"unknown scan strategy")
    dataset=ds.dataset(str(path),format="parquet",partitioning=None)
    predicate=(ds.field("event_time_us")>=low)&(ds.field("event_time_us")<high)
    # Both strategies materialize the identical projection and return the identical predicate result.
    table=dataset.to_table(columns=list(COLUMNS),filter=predicate if method=="predicate_pushdown" else None,
                           use_threads=False,batch_size=65536)
    return table if method=="predicate_pushdown" else filter_rows(table,low,high)


def equal(a,b):
    # Chunking may vary with row-group layout; equality is exact and order-sensitive.
    return a.combine_chunks().equals(b.combine_chunks(),check_metadata=False)


def run_scale(table,work,layouts=LAYOUTS,trials=TRIALS):
    import pyarrow.parquet as pq
    n=table.num_rows
    require(n>0 and list(table.column_names)==list(COLUMNS),"benchmark projection")
    low=table["event_time_us"][n//2].as_py()
    high=table["event_time_us"][min(n-1,n//2+max(1,n//20))].as_py()+1
    expected=filter_rows(table,low,high)
    require(0<expected.num_rows<=n,"benchmark predicate cardinality")
    work.mkdir(parents=True,exist_ok=False)
    entries={}
    for codec,group in layouts:
        path=work/f"{codec}-{group}.parquet"
        _,write=measure(lambda:pq.write_table(table,path,compression=codec,row_group_size=group,
                                          use_dictionary=True,write_statistics=True))
        require(equal(pq.ParquetFile(path).read(),table),"full layout payload parity")
        entry={"codec":codec,"row_group_size":group,**metadata(path,low,high),
               "write":write,"queries":{m:{"trials":[]} for m in METHODS}}
        require(entry["eligible_rows"]>=expected.num_rows,"predicate metadata accounting")
        entries[(codec,group)]=(path,entry)
    # Warm each query once, then interleave both strategies and layouts in seeded randomized rounds.
    variants=[(layout,m) for layout in layouts for m in METHODS]
    rng=random.Random(SEED+n)
    for layout,method in variants:
        require(equal(scan(entries[layout][0],method,low,high),expected),"warm-up result parity")
    for _ in range(trials):
        order=list(variants)
        rng.shuffle(order)
        for layout,method in order:
            path,entry=entries[layout]
            got,timing=measure(lambda:scan(path,method,low,high))
            require(equal(got,expected),"timed query result parity")
            entry["queries"][method]["trials"].append(timing)
    for _,entry in entries.values():
        for q in entry["queries"].values():
            q["median_wall_seconds"]=median(x["wall_seconds"] for x in q["trials"])
            q["median_cpu_seconds"]=median(x["cpu_seconds"] for x in q["trials"])
    return {"rows":n,"predicate":{"lower_us":low,"upper_exclusive_us":high,"result_rows":expected.num_rows},
            "layouts":[entries[x][1] for x in layouts],"exact_payload_parity":True}


def finite(value):
    return type(value) in (int,float) and math.isfinite(value) and value>=0


def validate_report(r):
    require(r["schema_version"]==1 and r["status"]=="passed" and r["mode"]=="historical_batch","benchmark identity")
    require(r["symbol"]==SYMBOL and r["source_date"]==str(DAY) and digest(r["sha256"]) and digest(r["generation"]),
            "benchmark source")
    n=r["source_rows"]
    require(integer(n) and 0<n<=MAX_ROWS and r["input_rows"]==n+r["duplicates"] and r["rejected_rows"]==0,
            "benchmark source accounting")
    require(r["projection"]==list(COLUMNS) and r["trials_per_query"]==TRIALS and r["warmups_per_query"]==1
            and r["random_seed"]==SEED,"benchmark protocol")
    require([s["rows"] for s in r["scales"]]==sizes(n),"benchmark scale coverage")
    for s in r["scales"]:
        count=s["rows"]
        p=s["predicate"]
        require(integer(p["result_rows"]) and 0<p["result_rows"]<=count and integer(p["lower_us"])
                and integer(p["upper_exclusive_us"]) and p["lower_us"]<p["upper_exclusive_us"],"predicate bounds")
        require(s["exact_payload_parity"] is True and len(s["layouts"])==len(LAYOUTS)
                and {(x["codec"],x["row_group_size"]) for x in s["layouts"]}==set(LAYOUTS),"layout coverage")
        for x in s["layouts"]:
            require(integer(x["file_bytes"]) and x["file_bytes"]>0 and
                    x["row_groups"]==math.ceil(count/x["row_group_size"]) and
                    0<x["eligible_row_groups"]<=x["row_groups"] and
                    p["result_rows"]<=x["eligible_rows"]<=count,"layout statistics")
            require(set(x["write"])=={"wall_seconds","cpu_seconds"} and all(finite(v) for v in x["write"].values()),"write timing")
            require(set(x["queries"])==set(METHODS),"query coverage")
            for q in x["queries"].values():
                require(len(q["trials"])==TRIALS and all(set(t)=={"wall_seconds","cpu_seconds"} and
                        all(finite(v) for v in t.values()) for t in q["trials"]),"query trials")
                require(q["median_wall_seconds"]==median(t["wall_seconds"] for t in q["trials"])
                        and q["median_cpu_seconds"]==median(t["cpu_seconds"] for t in q["trials"]),"query medians")
    require(integer(r["environment"]["logical_cpus"]) and r["environment"]["logical_cpus"]>0 and
            integer(r["environment"]["process_peak_rss_kib"]) and r["environment"]["process_peak_rss_kib"]>0,
            "resource accounting")
    return True


def run(args):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    if args.evidence.exists():
        raise ValueError("choose a fresh evidence path")
    run_id=uuid4().hex
    work=args.root.resolve()/run_id
    work.mkdir(parents=True,exist_ok=False)
    silver=transform(work,ingest(work,SYMBOL,DAY),max_rows=MAX_ROWS)
    path=work/silver["parquet_path"]
    with path.open("rb") as f:
        require(hashlib.file_digest(f,"sha256").hexdigest()==silver["parquet_sha256"],"Silver checksum")
    source=pq.ParquetFile(path).read(columns=list(COLUMNS))
    require(source.num_rows==silver["output_rows"] and source.num_rows<=MAX_ROWS,"source row count")
    source=source.take(pc.sort_indices(source,sort_keys=[("event_time_us","ascending"),("agg_trade_id","ascending")]))
    scales=[]
    for n in sizes(source.num_rows):
        scale=run_scale(source.slice(0,n),work/"layouts"/str(n))
        scales.append(scale)
    report={"schema_version":1,"run_id":run_id,"status":"passed","mode":"historical_batch",
            "engine":"PyArrow Parquet storage and scan benchmark","completed_at":utc_now(),
            **{k:silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","duplicates","rejected_rows")},
            "source_rows":source.num_rows,"projection":list(COLUMNS),"trials_per_query":TRIALS,"warmups_per_query":1,
            "random_seed":SEED,"scales":scales,
            "environment":{"pyarrow_version":pa.__version__,"python_version":platform.python_version(),
                           "logical_cpus":os.cpu_count() or 1,
                           "process_peak_rss_kib":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss},
            "scope":"Single Linux runner, four-column projection sorted by event time and trade ID. Nested historical prefix scales, four codec/row-group layouts, exact ordered payload parity, same predicate result, one warm-up and three interleaved seeded trials. Warm/mixed OS cache, no cache flushing; row-group eligibility is a metadata estimate, not measured disk I/O. Process peak RSS is whole-process high water, not per-query memory. No cluster-scale or production latency claim."}
    validate_report(report)
    atomic_json(args.evidence,report)
    print("NEXUS_STORAGE_BENCHMARK_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_STORAGE_BENCHMARK_END")
    return report


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/storage_benchmark"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/storage_benchmark.json"))
    run(p.parse_args())


if __name__=="__main__":
    main()
