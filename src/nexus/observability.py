"""Bounded Silver profiling, quality gates and runtime OpenLineage event collection."""
import argparse
from contextlib import contextmanager
from datetime import date, datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.metadata import version
import json
from pathlib import Path
import sqlite3
from threading import Thread
import time
from uuid import uuid4

from nexus.etl import transform, MAX_ROWS
from nexus.ingestion import ingest, atomic_json, utc_now
from nexus.reliability import require, digest, integer, fixture_fetch, ROW, DAY, SYMBOL

NS="nexus"
PRODUCER="https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform"
SCHEMA=[
    ("venue","string"),("market_type","string"),("symbol","string"),("agg_trade_id","int64"),
    ("price","decimal128(38, 18)"),("quantity","decimal128(38, 18)"),
    ("first_trade_id","int64"),("last_trade_id","int64"),("event_time_us","int64"),
    ("event_time","timestamp[us, tz=UTC]"),("event_date","date32[day]"),("buyer_is_maker","bool"),
    ("best_price_match","bool"),("archive_sha256","string"),
    ("ingested_at","timestamp[us, tz=UTC]"),("run_id","string")]
RULES={"schema_contract","row_accounting","non_null","unique_key","positive_decimal",
       "source_identity","trade_id_order","utc_partition","timestamp_consistency"}
FAULTS={"schema_drift":"schema_contract","null_quantity":"non_null","duplicate_key":"unique_key",
        "nonpositive_quantity":"positive_decimal","wrong_source_hash":"source_identity",
        "outside_utc_partition":"utc_partition"}
DAY_US=86_400_000_000


def fingerprint(fields):
    return hashlib.sha256(json.dumps(fields,separators=(",",":")).encode()).hexdigest()


def fields(schema):
    return [(f.name,str(f.type)) for f in schema]


def profile(path,manifest,work):
    """Independently scan every row, bounded batches and disk-backed exact distinct keys."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    start=time.perf_counter()
    pf=pq.ParquetFile(path)
    observed=fields(pf.schema_arrow)
    n=pf.metadata.num_rows
    require(n<=MAX_ROWS,"profile row budget")
    checks={"schema_contract":observed==SCHEMA,
            "row_accounting":0<n==manifest["output_rows"] and
               manifest["input_rows"]==n+manifest["duplicates"] and manifest["rejected_rows"]==0}
    base={"rows":n,"schema_fields":observed,"schema_sha256":fingerprint(observed)}
    if not checks["schema_contract"]:
        return {**base,"checks":checks,"seconds":round(time.perf_counter()-start,6)}
    nulls=dict.fromkeys([x[0] for x in SCHEMA],0)
    counts=dict.fromkeys(("nonpositive","source_mismatch","trade_id_invalid","outside_day","timestamp_mismatch"),0)
    day=date.fromisoformat(manifest["source_date"])
    low=(day-date(1970,1,1)).days*DAY_US
    hi=low+DAY_US
    min_event=max_event=None
    ranges={k:[None,None] for k in ("price","quantity")}
    work.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(work/"keys.sqlite")
    try:
        db.execute("CREATE TABLE seen(venue TEXT,market TEXT,symbol TEXT,id INTEGER, PRIMARY KEY(venue,market,symbol,id)) WITHOUT ROWID")
        def count(mask):
            return pc.sum(pc.cast(pc.fill_null(mask,False),pa.int64())).as_py() or 0
        scanned=0
        for b in pf.iter_batches(batch_size=25000):
            scanned+=b.num_rows
            require(scanned<=MAX_ROWS,"profile scan budget")
            col=lambda k:b.column(b.schema.get_field_index(k))
            for k in nulls:
                nulls[k]+=col(k).null_count
            for k in ranges:
                x=pc.min_max(col(k)).as_py()
                if x["min"] is not None:
                    lo,up=ranges[k]
                    ranges[k]=[x["min"] if lo is None else min(lo,x["min"]),
                               x["max"] if up is None else max(up,x["max"])]
            zero=pa.scalar(0,type=pa.decimal128(38,18))
            counts["nonpositive"]+=count(pc.or_(pc.less_equal(col("price"),zero),pc.less_equal(col("quantity"),zero)))
            mismatch=pc.not_equal(col("venue"),"binance")
            for k,v in (("market_type","spot"),("symbol",manifest["symbol"]),("archive_sha256",manifest["sha256"])):
                mismatch=pc.or_(mismatch,pc.not_equal(col(k),v))
            counts["source_mismatch"]+=count(mismatch)
            invalid=pc.or_(pc.less(col("agg_trade_id"),0),pc.less(col("first_trade_id"),0))
            invalid=pc.or_(invalid,pc.less(col("last_trade_id"),col("first_trade_id")))
            counts["trade_id_invalid"]+=count(invalid)
            us=col("event_time_us")
            outside=pc.or_(pc.less(us,low),pc.greater_equal(us,hi))
            outside=pc.or_(outside,pc.not_equal(col("event_date"),pa.scalar(day,type=pa.date32())))
            counts["outside_day"]+=count(outside)
            counts["timestamp_mismatch"]+=count(pc.not_equal(pc.cast(col("event_time"),pa.int64()),us))
            x=pc.min_max(us).as_py()
            if x["min"] is not None:
                min_event=x["min"] if min_event is None else min(min_event,x["min"])
                max_event=x["max"] if max_event is None else max(max_event,x["max"])
            keys=zip(*(col(k).to_pylist() for k in ("venue","market_type","symbol","agg_trade_id")))
            db.executemany("INSERT OR IGNORE INTO seen VALUES(?,?,?,?)",keys)
            db.commit()
        distinct=db.execute("SELECT count(*) FROM seen").fetchone()[0]
    finally:
        db.close()
    checks.update(row_accounting=checks["row_accounting"] and scanned==n,
                  non_null=not any(nulls.values()),unique_key=distinct==n,
                  positive_decimal=counts["nonpositive"]==0,source_identity=counts["source_mismatch"]==0,
                  trade_id_order=counts["trade_id_invalid"]==0,utc_partition=counts["outside_day"]==0,
                  timestamp_consistency=counts["timestamp_mismatch"]==0)
    return {**base,"checks":checks,"distinct_keys":distinct,"null_counts":nulls,
            "violations":counts,"decimal_ranges":{k:[str(x) if x is not None else None for x in v] for k,v in ranges.items()},
            "event_time_us_min":min_event,"event_time_us_max":max_event,
            "end_of_day_gap_us":hi-max_event if max_event is not None else None,
            "seconds":round(time.perf_counter()-start,6)}


def gate(p):
    require(set(p["checks"])==RULES and all(v is True for v in p["checks"].values()),"quality gate rejected")


@contextmanager
def receiver(path):
    """Disposable loopback collector. Only actual received SDK events enter the lineage ledger."""
    events=[]
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                size=int(self.headers.get("Content-Length","0"))
                require(self.path=="/api/v1/lineage" and 0<size<=256*1024,"lineage request")
                event=json.loads(self.rfile.read(size))
                require(event["eventType"] in ("START","COMPLETE","FAIL") and event["job"]["namespace"]==NS,
                        "lineage event identity")
                require(len(events)<100,"lineage event budget")
                events.append(event)
                atomic_json(path,events)
                self.send_response(200)
                self.end_headers()
            except Exception:
                self.send_response(400)
                self.end_headers()
        def log_message(self,*args):
            pass
    with ThreadingHTTPServer(("127.0.0.1",0),Handler) as server:
        worker=Thread(target=server.serve_forever,daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}",events
        finally:
            server.shutdown()
            worker.join()


class Lineage:
    def __init__(self,url):
        from openlineage.client import OpenLineageClient
        self.client=OpenLineageClient(config={"transport":{"type":"http","url":url,"timeout":10}})
    def emit(self,job,run_id,state,inputs,outputs):
        from openlineage.client.event_v2 import RunEvent,RunState,Run,Job,InputDataset,OutputDataset
        self.client.emit(RunEvent(eventType=RunState[state],eventTime=utc_now(),run=Run(runId=run_id),
            job=Job(namespace=NS,name=job),producer=PRODUCER,
            inputs=[InputDataset(namespace=NS,name=x) for x in inputs],
            outputs=[OutputDataset(namespace=NS,name=x) for x in outputs]))
    def execute(self,job,inputs,outputs,fn):
        ident=str(uuid4())
        self.emit(job,ident,"START",inputs,[])
        try:
            result=fn()
        except Exception:
            self.emit(job,ident,"FAIL",inputs,[])
            raise
        self.emit(job,ident,"COMPLETE",inputs,outputs)
        return result


def summarize(events):
    by_id={}
    edges=set()
    for e in events:
        ident=e["run"]["runId"]
        j=e["job"]["name"]
        require(e["job"]["namespace"]==NS and e["producer"]==PRODUCER and e.get("schemaURL"),"OpenLineage provenance")
        require(datetime.fromisoformat(e["eventTime"].replace("Z","+00:00")).tzinfo is not None,"lineage event time")
        require(all(d["namespace"]==NS for d in e.get("inputs",[])+e.get("outputs",[])),"dataset namespace")
        if e["eventType"]=="START":
            require(ident not in by_id and not e.get("outputs"),"duplicate START or premature output")
            by_id[ident]={"run_id":ident,"job":j,"started_at":e["eventTime"],"inputs":[d["name"] for d in e.get("inputs",[])]}
        else:
            require(ident in by_id and "status" not in by_id[ident] and by_id[ident]["job"]==j,"invalid terminal event")
            run=by_id[ident]
            require(datetime.fromisoformat(e["eventTime"].replace("Z","+00:00"))>=
                    datetime.fromisoformat(run["started_at"].replace("Z","+00:00")),"lineage time order")
            require(run["inputs"]==[d["name"] for d in e.get("inputs",[])],"lineage input drift")
            out=[d["name"] for d in e.get("outputs",[])]
            require(e["eventType"]!="FAIL" or not out,"failed job emitted output")
            run.update(status=e["eventType"],completed_at=e["eventTime"],outputs=out)
            if e["eventType"]=="COMPLETE":
                edges.update((x,j,y) for x in run["inputs"] for y in out)
    require(all("status" in r for r in by_id.values()),"unterminated lineage run")
    return {"events":len(events),"runs":list(by_id.values()),
            "edges":[{"input":x,"job":j,"output":y} for x,j,y in sorted(edges)],
            "complete":sum(x["status"]=="COMPLETE" for x in by_id.values()),
            "failed":sum(x["status"]=="FAIL" for x in by_id.values())}


def fault_files(path,work,manifest):
    """Generate small, isolated Parquet faults; do not modify committed Silver."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from decimal import Decimal
    work.mkdir(parents=True,exist_ok=True)
    t=pq.ParquetFile(path).read()
    require(t.num_rows==1,"fault fixture cardinality")
    def replace(name,array):
        return t.set_column(t.schema.get_field_index(name),name,array)
    cases={
        "schema_drift":replace("price",pa.array(["100"],type=pa.string())),
        "null_quantity":replace("quantity",pa.array([None],type=pa.decimal128(38,18))),
        "duplicate_key":pa.concat_tables([t,t]),
        "nonpositive_quantity":replace("quantity",pa.array([Decimal("0")],type=pa.decimal128(38,18))),
        "wrong_source_hash":replace("archive_sha256",pa.array(["0"*64])),
        "outside_utc_partition":replace("event_time_us",pa.array([t["event_time_us"][0].as_py()+DAY_US],type=pa.int64()))}
    for name,frame in cases.items():
        target=work/(name+".parquet")
        pq.write_table(frame,target)
        m={**manifest,"input_rows":frame.num_rows,"output_rows":frame.num_rows,"duplicates":0}
        yield name,target,m


def validate_report(r):
    require(r["schema_version"]==1 and r["status"]=="passed" and r["mode"] in ("historical_batch","offline_fixture"),"observability identity")
    require(digest(r["sha256"]) and digest(r["generation"]) and r["symbol"]==SYMBOL and r["source_date"]==str(DAY),"observability source")
    p=r["profile"]
    gate(p)
    require(p["schema_sha256"]==fingerprint(SCHEMA) and [tuple(x) for x in p["schema_fields"]]==SCHEMA,"profile schema identity")
    require(integer(p["rows"]) and 0<p["rows"]<=MAX_ROWS and p["rows"]==r["output_rows"]==p["distinct_keys"]
            and r["input_rows"]==r["output_rows"]+r["duplicates"] and r["rejected_rows"]==0,"profile row accounting")
    require(set(p["null_counts"])=={k for k,_ in SCHEMA} and all(v==0 for v in p["null_counts"].values())
            and set(p["violations"])=={"nonpositive","source_mismatch","trade_id_invalid","outside_day","timestamp_mismatch"}
            and all(v==0 for v in p["violations"].values()),"profile violation accounting")
    low=(DAY-date(1970,1,1)).days*DAY_US
    require(low<=p["event_time_us_min"]<=p["event_time_us_max"]<low+DAY_US and
            p["end_of_day_gap_us"]==low+DAY_US-p["event_time_us_max"],"event-time coverage")
    from decimal import Decimal
    require(set(p["decimal_ranges"])=={"price","quantity"} and
            all(Decimal(0)<Decimal(v[0])<=Decimal(v[1]) for v in p["decimal_ranges"].values()),"decimal ranges")
    require(set(r["incidents"])==set(FAULTS) and all(x["expected_rule"]==FAULTS[k] and
            FAULTS[k] in x["failed_rules"] and x["prior_release_preserved"] is True
            for k,x in r["incidents"].items()),"incident accounting")
    l=r["lineage"]
    require(l["events"]==20 and l["complete"]==4 and l["failed"]==6 and len(l["runs"])==10
            and len({x["run_id"] for x in l["runs"]})==10,"lineage lifecycle counts")
    jobs={"ingest","normalize","profile","publish"}|{"fault."+k for k in FAULTS}
    require({x["job"] for x in l["runs"]}==jobs and
            all(x["status"]==("FAIL" if x["job"].startswith("fault.") else "COMPLETE") for x in l["runs"]),"lineage job coverage")
    expected={("source.archive","ingest","bronze.archive"),("bronze.archive","normalize","silver.parquet"),
              ("silver.parquet","profile","quality.report"),("quality.report","publish","validated.release")}
    require({(x["input"],x["job"],x["output"]) for x in l["edges"]}==expected and len(l["edges"])==4,"lineage edge coverage")
    require(all(not x["outputs"] for x in l["runs"] if x["status"]=="FAIL"),"failed lineage output")
    return True


def run(args):
    if args.evidence.exists():
        raise ValueError("choose a fresh evidence path")
    run_id=uuid4().hex
    work=args.root.resolve()/run_id
    work.mkdir(parents=True,exist_ok=False)
    release=work/"validated_release.json"
    root=work/"data"
    with receiver(work/"openlineage.json") as (url,events):
        lineage=Lineage(url)
        manifest=lineage.execute("ingest",["source.archive"],["bronze.archive"],
            lambda:ingest(root,SYMBOL,DAY,fixture_fetch(ROW)) if args.fixture else ingest(root,SYMBOL,DAY))
        silver=lineage.execute("normalize",["bronze.archive"],["silver.parquet"],lambda:transform(root,manifest))
        def scan():
            path=root/silver["parquet_path"]
            with path.open("rb") as f:
                require(hashlib.file_digest(f,"sha256").hexdigest()==silver["parquet_sha256"],"Silver checksum")
            p=profile(path,silver,work/"profile")
            gate(p)
            atomic_json(work/"quality_report.json",p)
            return p
        p=lineage.execute("profile",["silver.parquet"],["quality.report"],scan)
        def publish():
            verified=json.loads((work/"quality_report.json").read_text())
            gate(verified)
            require(verified==json.loads(json.dumps(p)),"quality report changed")
            atomic_json(release,{"generation":silver["generation"],"profile":verified})
        lineage.execute("publish",["quality.report"],["validated.release"],publish)
        prior=release.read_bytes()
        fixture_root=work/"fixture"
        m=transform(fixture_root,ingest(fixture_root,SYMBOL,DAY,fixture_fetch(ROW)))
        incidents={}
        for name,path,meta in fault_files(fixture_root/m["parquet_path"],work/"faults",m):
            failed=[]
            def check_fault():
                bad=profile(path,meta,work/"fault_profiles"/name)
                failed.extend(sorted(k for k,v in bad["checks"].items() if not v))
                require(FAULTS[name] in failed,"expected fault not detected")
                gate(bad)
            try:
                lineage.execute("fault."+name,["fixture."+name],["validated.release"],check_fault)
            except ValueError as exc:
                require(str(exc)=="quality gate rejected","unexpected incident")
            else:
                raise ValueError("fault accepted")
            require(release.read_bytes()==prior,"failed gate changed prior release")
            incidents[name]={"expected_rule":FAULTS[name],"failed_rules":failed,"prior_release_preserved":True}
        summary=summarize(events)
    r={"schema_version":1,"run_id":run_id,"status":"passed","mode":"offline_fixture" if args.fixture else "historical_batch",
       "engine":"OpenLineage / Parquet quality observability","completed_at":utc_now(),
       "openlineage_version":version("openlineage-python"),
       **{k:silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows","duplicates","rejected_rows")},
       "profile":p,"incidents":incidents,"lineage":summary,
       "scope":"Actual runtime OpenLineage SDK events from instrumented Python ingestion, Silver normalization, independent bounded Parquet scan and local quality release. Six isolated synthetic fault profiles. Historical event-time coverage is not live freshness; no automatic Airflow/Spark/dbt instrumentation, Marquez, production monitoring or cross-system atomicity."}
    validate_report(r)
    atomic_json(args.evidence,r)
    print("NEXUS_OBSERVABILITY_EVIDENCE_BEGIN")
    print(json.dumps(r,sort_keys=True))
    print("NEXUS_OBSERVABILITY_EVIDENCE_END")
    return r


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/observability"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/observability.json"))
    p.add_argument("--fixture",action="store_true")
    run(p.parse_args())


if __name__=="__main__":
    main()
