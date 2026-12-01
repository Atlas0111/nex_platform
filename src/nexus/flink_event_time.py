"""Fail-closed verification of a real bounded Flink DataStream execution."""
import argparse
from collections import Counter
import json
from pathlib import Path
from uuid import uuid4

from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require

VERSION="1.20.5"
EVENTS=[("A",1,1000,2),("A",2,8000,3),("B",3,4000,7),("A",4,12000,4),
        ("A",5,9000,5),("B",6,18000,6),("A",7,2000,9),("A",8,22000,8)]
EXPECTED_WINDOWS=[
    "W|A|0|2|5", "W|A|0|3|10", "W|B|0|1|7", "W|A|10000|1|4",
    "W|B|10000|1|6", "W|A|20000|1|8"]
EXPECTED_LATE=["L|A|7|2000|9"]
CHECKS={"runtime_version","window_revision_multiset","expired_late_multiset",
        "accepted_count_conservation","quantity_conservation","exact_final_window_state"}


def validate_outputs(version,lines):
    require(version==VERSION,"Flink runtime mismatch")
    require(isinstance(lines,list) and len(lines)<=32 and all(isinstance(x,str) for x in lines),"Flink output budget")
    windows=[x for x in lines if x.startswith("W|")]
    late=[x for x in lines if x.startswith("L|")]
    require(len(windows)+len(late)==len(lines),"unexpected Flink record")
    require(Counter(windows)==Counter(EXPECTED_WINDOWS),"window revision multiset mismatch")
    require(Counter(late)==Counter(EXPECTED_LATE),"expired late multiset mismatch")
    latest={}
    for row in windows:
        _,key,start,count,total=row.split("|")
        window=(key,int(start))
        value=(int(count),int(total))
        if window not in latest or value[0]>latest[window][0]:
            latest[window]=value
    accepted=[e for e in EVENTS if e[1]!=7]
    expected={}
    for key,ident,stamp,qty in accepted:
        w=(key,stamp//10000*10000)
        n,q=expected.get(w,(0,0))
        expected[w]=(n+1,q+qty)
    require(latest==expected,"final window state mismatch")
    accepted_count=sum(x[0] for x in latest.values())
    accepted_qty=sum(x[1] for x in latest.values())
    require(accepted_count+len(late)==len(EVENTS),"accepted count conservation")
    late_qty=sum(int(x.split("|")[-1]) for x in late)
    require(accepted_qty+late_qty==sum(e[3] for e in EVENTS),"quantity conservation")
    return {"input_rows":len(EVENTS),"accepted_rows":accepted_count,"late_rows":len(late),
            "final_windows":len(latest),"window_emissions":len(windows),
            "window_revisions":len(windows)-len(latest),"input_quantity_units":sum(e[3] for e in EVENTS),
            "accepted_quantity_units":accepted_qty,"late_quantity_units":late_qty,
            "observed_outputs":sorted(lines),"validation":dict.fromkeys(sorted(CHECKS),True)}


def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_flink_event_time"
            and r["status"]=="passed" and r["window_ms"]==10000
            and r["out_of_order_ms"]==1000 and r["allowed_lateness_ms"]==5000,"Flink report identity")
    expected=validate_outputs(r["flink_version"],r["observed_outputs"])
    require(all(r[k]==v for k,v in expected.items()),"Flink report accounting")
    return True


def build_report(log,evidence):
    require(not evidence.exists(),"fresh evidence path required")
    require(log.stat().st_size<=4*1024*1024,"Flink log budget")
    lines=log.read_text(encoding="utf-8").splitlines()
    require(lines.count("NEXUS_FLINK_RAW_BEGIN")==1 and lines.count("NEXUS_FLINK_RAW_END")==1,
            "Flink evidence markers")
    start,end=lines.index("NEXUS_FLINK_RAW_BEGIN"),lines.index("NEXUS_FLINK_RAW_END")
    require(end>start+2 and lines[start+1].startswith("VERSION|"),"Flink evidence shape")
    version=lines[start+1].split("|",1)[1]
    report={"schema_version":1,"status":"passed","mode":"synthetic_flink_event_time",
            "run_id":uuid4().hex,"completed_at":utc_now(),"engine":"Apache Flink Java DataStream",
            "flink_version":version,"window_ms":10000,"out_of_order_ms":1000,"allowed_lateness_ms":5000,
            **validate_outputs(version,lines[start+2:end]),
            "scope":"Eight ordered-arrival synthetic events on one bounded streaming job, parallelism one, explicit event-driven watermarks. Real keyed event-time windows and retained window state, allowed-late re-firing and expired-late side output. Integer quantity units. No Kafka, checkpoint/restart, distributed throughput or production exactly-once claim."}
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_FLINK_EVENT_TIME_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_FLINK_EVENT_TIME_END")


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--log",type=Path,required=True)
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/flink_event_time.json"))
    a=p.parse_args()
    build_report(a.log,a.evidence)


if __name__=="__main__":
    main()
