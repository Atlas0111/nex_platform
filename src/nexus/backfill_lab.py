"""Bounded multi-partition warehouse and release-recovery experiments."""
import argparse
from datetime import date
import hashlib
import io
import json
from pathlib import Path
import time
from uuid import uuid4
from zipfile import ZipFile, ZipInfo

from nexus.etl import plan, transform, MAX_ROWS
from nexus.ingestion import archive_name, ingest, atomic_json, utc_now
from nexus.warehouse import (COLUMNS, DDL, ENGINE, client, query, load_stage,
                             compare_summary, compare_gold, dbt_build)
from nexus.reliability import require, digest, integer, QUALITY

DEFAULT_PARTITIONS = (("BTCUSDT", date(2025,1,2)), ("ETHUSDT", date(2025,1,2)),
                      ("BTCUSDT", date(2025,1,3)))
MAX_TOTAL_ROWS = 12_000_000
VALIDATIONS = {"partition_source_accounting", "global_key_uniqueness", "stage_fact_full_payload",
               "all_gold_metrics", "invalid_stage_blocked", "release_pointer_preserved",
               "post_fact_failure_recovered", "unaffected_partitions_preserved",
               "incremental_rerun_parity"}


class InjectedFailure(RuntimeError):
    pass


class CombinedOracle:
    """The existing independent fixed-point oracle, combined across disjoint partitions."""
    def __init__(self, entries):
        self.entries = entries
    def minute_rows(self):
        return sorted(row for e in self.entries.values() for row in e["oracle"].minute_rows())
    def daily_rows(self):
        return sorted(row for e in self.entries.values() for row in e["oracle"].daily_rows())


def fixture_fetch(symbol, day, corrected=False):
    """Only the first synthetic partition may be corrected; remove a minute and change quantity."""
    require(not corrected or (symbol,day)==DEFAULT_PARTITIONS[0],"fixture correction target")
    name = archive_name(symbol,day)
    start = (day-date(1970,1,1)).days*86_400_000_000
    rows=[]
    for i in range(1,5 if not corrected else 4):
        key = (day-DATE_BASE).days*100+i
        qty = "0.020000000000000001" if corrected and i==1 else "0.010000000000000001"
        rows.append(f"{key},100.123456789012345678,{qty},{key},{key},{start+i*60_000_000},true,true\n")
    buf=io.BytesIO()
    with ZipFile(buf,"w") as z:
        info = ZipInfo(name.removesuffix(".zip")+".csv", (2025,1,1,0,0,0))
        z.writestr(info,"".join(rows))
    raw=buf.getvalue()
    sha=hashlib.sha256(raw).hexdigest()
    def fetch(url,limit):
        return f"{sha}  {name}\n".encode() if url.endswith(".CHECKSUM") else raw
    return fetch


DATE_BASE=date(2025,1,1)


def scoped(symbol,day):
    plan([symbol],day,day)
    return f"event_date=toDate('{day}') AND symbol='{symbol}'"


def replace(c,fact,stage,symbol,day):
    plan([symbol],day,day)
    c.command(f"ALTER TABLE {fact} REPLACE PARTITION (toDate('{day}'),'{symbol}') FROM {stage}")


def exact_fact(c,fact,stage,symbol,day,expected):
    """Full typed payload set equality, plus row and key counts (therefore multiset equality)."""
    cols=",".join(COLUMNS)
    predicate=scoped(symbol,day)
    n,unique=query(c,f"SELECT count(),uniqExact(tuple(venue,market_type,symbol,agg_trade_id)) FROM {fact} WHERE {predicate}")[0]
    require(n==unique==expected,"scoped fact row/key count")
    left=f"SELECT {cols} FROM {fact} WHERE {predicate}"
    right=f"SELECT {cols} FROM {stage}"
    for a,b in ((left,right),(right,left)):
        # EXCEPT DISTINCT is sufficient because both inputs have independently checked unique keys.
        require(query(c,f"SELECT count() FROM ({a} EXCEPT DISTINCT {b})")[0][0]==0,
                "stage/fact full payload mismatch")


def validate_all(c,db,entries):
    fact=f"{db}.fact_agg_trades"
    n,unique=query(c,f"SELECT count(),uniqExact(tuple(venue,market_type,symbol,agg_trade_id)) FROM {fact}")[0]
    expected=sum(e["manifest"]["output_rows"] for e in entries.values())
    require(n==unique==expected,"global fact key or row count mismatch")
    observed={(s,d):n for s,d,n in query(c,f"SELECT symbol,event_date,count() FROM {fact} GROUP BY symbol,event_date")}
    require(observed=={k:e["manifest"]["output_rows"] for k,e in entries.items()},"partition coverage")
    for (symbol,day),entry in entries.items():
        exact_fact(c,fact,entry["stage"],symbol,day,entry["manifest"]["output_rows"])
    oracle=CombinedOracle(entries)
    compare_gold(c,db,oracle)
    dim={tuple(r) for r in query(c,f"SELECT venue,market_type,symbol FROM {db}.dim_market")}
    require(dim=={("binance","spot",s) for s,d in entries},"dimension coverage")
    return {"fact_rows":n,"minute_rows":len(oracle.minute_rows()),"daily_rows":len(oracle.daily_rows())}


def partition_report(entries):
    return [{"symbol":s,"source_date":str(d),
             **{k:e["manifest"][k] for k in ("sha256","generation","input_rows","output_rows","duplicates","rejected_rows")},
             "minute_rows":len(e["oracle"].minute_rows()),"daily_rows":len(e["oracle"].daily_rows())}
            for (s,d),e in entries.items()]


def build(c,db,project,work,symbol,day,name):
    result=dbt_build(project,db,symbol,day,work/name)
    nodes=result["results"]
    require(len(nodes)==16 and len({r["name"] for r in nodes})==16 and
            sum(r["kind"]=="model" and r["status"]=="success" for r in nodes)==4 and
            sum(r["kind"]=="test" and r["status"]=="pass" for r in nodes)==12,"dbt build node accounting")
    return {"phase":name,"symbol":symbol,"source_date":str(day),
            "seconds":result["seconds"],"models_passed":4,"tests_passed":12}


def validate_backfill_report(r):
    """Used by local publication and public evidence CI. No external I/O."""
    require(r["schema_version"]==1 and r["status"]=="passed" and
            r["mode"] in ("historical_batch","offline_fixture"),"backfill report identity")
    parts=r["partitions"]
    require(len(parts)==3 and {(p["symbol"],date.fromisoformat(p["source_date"])) for p in parts}
            ==set(DEFAULT_PARTITIONS),"backfill partition coverage")
    for p in parts:
        require(digest(p["sha256"]) and digest(p["generation"]) and
                all(integer(p[k]) for k in ("input_rows","output_rows","duplicates","rejected_rows","minute_rows","daily_rows")) and
                0<p["output_rows"]<=p["input_rows"]<=MAX_ROWS and
                p["input_rows"]==p["output_rows"]+p["duplicates"] and p["rejected_rows"]==0 and
                1<=p["minute_rows"]<=1440 and p["daily_rows"]==1,"backfill partition accounting")
    require(sum(p["input_rows"] for p in parts)<=MAX_TOTAL_ROWS,"backfill total row budget")
    require(all(r["totals"][key]==sum(p[part_key] for p in parts) for key,part_key in
                (("fact_rows","output_rows"),("minute_rows","minute_rows"),("daily_rows","daily_rows"))),"backfill totals")
    require(set(r["validation"])==VALIDATIONS and all(v is True for v in r["validation"].values()),"backfill validation")
    require(len(r["builds"])==4 and [x["phase"] for x in r["builds"]]==["initial","append_1","append_2","recovery"] and
            all(x["models_passed"]==4 and x["tests_passed"]==12 and
                isinstance(x["seconds"],(int,float)) and 0<=x["seconds"]<10000 for x in r["builds"]),"backfill builds")
    correction=r["refresh"]
    target=parts[0]
    require((target["symbol"],target["source_date"])==("BTCUSDT","2025-01-02") and
            correction["new_sha256"]==target["sha256"] and correction["new_generation"]==target["generation"] and
            correction["new_rows"]==target["output_rows"] and
            digest(correction["old_sha256"]) and digest(correction["old_generation"]) and
            correction["unaffected_partitions"]==2,"backfill refresh")
    if r["mode"]=="offline_fixture":
        require(correction["kind"]=="synthetic_correction" and correction["old_sha256"]!=correction["new_sha256"]
                and correction["old_generation"]!=correction["new_generation"] and
                correction["old_rows"]==4 and correction["new_rows"]==3 and
                correction["old_minute_rows"]==4 and correction["new_minute_rows"]==3,"fixture correction")
    else:
        require(correction["kind"]=="identical_source_refresh" and
                correction["old_sha256"]==correction["new_sha256"] and
                correction["old_generation"]==correction["new_generation"] and
                correction["old_rows"]==correction["new_rows"] and
                correction["old_minute_rows"]==correction["new_minute_rows"],"historical refresh")
    return True


def run(args):
    root=args.root.resolve()
    if args.evidence.exists():
        raise ValueError("choose a fresh evidence path")
    run_id=uuid4().hex
    work=root/"backfill"/run_id
    work.mkdir(parents=True,exist_ok=False)
    db="nexus_backfill_"+run_id
    fact=f"{db}.fact_agg_trades"
    release=work/"validated_release.json"
    project=Path(__file__).resolve().parents[2]/"warehouse"
    entries={}
    builds=[]
    c=client()
    start=time.perf_counter()
    def prepare(symbol,day,tag,corrected=False):
        m=ingest(root,symbol,day,fixture_fetch(symbol,day,corrected)) if args.fixture else ingest(root,symbol,day)
        result=transform(root,m)
        require(result["input_rows"]==result["output_rows"]+result["duplicates"] and
                result["rejected_rows"]==0 and set(result["quality_rules"])==QUALITY,"silver accounting")
        stage=f"{db}.stage_{tag}"
        c.command(f"CREATE TABLE {stage} ({DDL}) {ENGINE}")
        oracle,seconds=load_stage(c,stage,root/result["parquet_path"],result["sha256"],symbol,day)
        require(oracle.daily_rows()[0][4]==result["output_rows"],"stage oracle row count")
        return {"manifest":result,"stage":stage,"oracle":oracle,"load_seconds":seconds}
    try:
        version=query(c,"SELECT version()")[0][0]
        c.command(f"CREATE DATABASE {db}")
        c.command(f"CREATE TABLE {fact} ({DDL}) {ENGINE}")
        for idx,(symbol,day) in enumerate(DEFAULT_PARTITIONS):
            entry=prepare(symbol,day,str(idx))
            require(sum(e["manifest"]["input_rows"] for e in entries.values())+entry["manifest"]["input_rows"]<=MAX_TOTAL_ROWS,
                    "total backfill row budget")
            replace(c,fact,entry["stage"],symbol,day)
            entries[(symbol,day)]=entry
            builds.append(build(c,db,project,work,symbol,day,"initial" if idx==0 else f"append_{idx}"))
            totals=validate_all(c,db,entries)
        initial_partitions=partition_report(entries)
        atomic_json(release,{"run_id":run_id,"phase":"initial","partitions":initial_partitions,"totals":totals})
        previous=release.read_bytes()
        symbol,day=DEFAULT_PARTITIONS[0]
        old=entries[(symbol,day)]
        # Empty staging table must fail before any fact replacement.
        empty=f"{db}.stage_invalid"
        c.command(f"CREATE TABLE {empty} ({DDL}) {ENGINE}")
        try:
            compare_summary(c,empty,old["oracle"],old["manifest"]["sha256"])
        except ValueError:
            pass
        else:
            raise ValueError("invalid stage accepted")
        require(validate_all(c,db,entries)==totals and release.read_bytes()==previous,"invalid stage changed release")
        new=prepare(symbol,day,"refresh",corrected=args.fixture)
        require(sum(e["manifest"]["input_rows"] for k,e in entries.items() if k!=(symbol,day))
                +new["manifest"]["input_rows"]<=MAX_TOTAL_ROWS,"refresh row budget")
        if not args.fixture:
            require(new["manifest"]["generation"]==old["manifest"]["generation"] and
                    new["manifest"]["cache_hit"],"historical source changed; restart with reviewed source")
        else:
            require(new["manifest"]["generation"]!=old["manifest"]["generation"],"fixture did not change generation")
        # The fact table is committed, but the validated-release record must remain untouched.
        # This is controlled fault injection, not a process kill or distributed transaction.
        try:
            replace(c,fact,new["stage"],symbol,day)
            exact_fact(c,fact,new["stage"],symbol,day,new["manifest"]["output_rows"])
            raise InjectedFailure("after fact replacement before dbt")
        except InjectedFailure:
            require(release.read_bytes()==previous,"premature release")
        if args.fixture:
            # A changed row count proves Gold is stale during this private interval.
            gold=query(c,f"SELECT sum(aggregate_event_count) FROM {db}.mart_market_daily WHERE {scoped(symbol,day)}")[0][0]
            require(gold==old["manifest"]["output_rows"]!=new["manifest"]["output_rows"],"fixture did not expose mixed generation")
        for (s,d),e in entries.items():
            if (s,d)!=(symbol,day):
                exact_fact(c,fact,e["stage"],s,d,e["manifest"]["output_rows"])
        # Explicit retry against the same validated stage; reapplying replacement is idempotent.
        replace(c,fact,new["stage"],symbol,day)
        entries[(symbol,day)]=new
        builds.append(build(c,db,project,work,symbol,day,"recovery"))
        totals=validate_all(c,db,entries)
        parts=partition_report(entries)
        require(parts[1:]==initial_partitions[1:],"unaffected partition manifests changed")
        require(release.read_bytes()==previous,"release changed before full validation")
        report={"schema_version":1,"run_id":run_id,"status":"passed",
                "mode":"offline_fixture" if args.fixture else "historical_batch",
                "engine":"ClickHouse / dbt multi-partition backfill","completed_at":utc_now(),
                "clickhouse_version":version,"partitions":parts,"totals":totals,"builds":builds,
                "validation":dict.fromkeys(sorted(VALIDATIONS),True),
                "refresh":{"kind":"synthetic_correction" if args.fixture else "identical_source_refresh",
                           "old_sha256":old["manifest"]["sha256"],"new_sha256":new["manifest"]["sha256"],
                           "old_generation":old["manifest"]["generation"],"new_generation":new["manifest"]["generation"],
                           "old_rows":old["manifest"]["output_rows"],"new_rows":new["manifest"]["output_rows"],
                           "old_minute_rows":len(old["oracle"].minute_rows()),"new_minute_rows":len(new["oracle"].minute_rows()),
                           "unaffected_partitions":2},
                "duration_seconds":round(time.perf_counter()-start,6),
                "scope":"Three bounded symbol/date partitions; independent Gold oracle and exact stage-to-fact typed payload equality with global key uniqueness. Controlled post-fact exception and retry; only the local validated evidence record is isolated, not concurrent readers of the mutable warehouse. Synthetic correction is fixture-only; historical refresh uses unchanged source."}
        validate_backfill_report(report)
        atomic_json(release,{"run_id":run_id,"phase":"recovered","partitions":parts,"totals":totals})
        require(json.loads(release.read_text())["phase"]=="recovered","release record")
        atomic_json(args.evidence,report)
        print("NEXUS_BACKFILL_EVIDENCE_BEGIN")
        print(json.dumps(report,sort_keys=True))
        print("NEXUS_BACKFILL_EVIDENCE_END")
        return report
    finally:
        c.close()


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/backfill.json"))
    p.add_argument("--fixture",action="store_true")
    run(p.parse_args())


if __name__=="__main__":
    main()
