"""Validate actual Flink checkpoint callbacks, restart offset and keyed results."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re
from uuid import uuid4

from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require,integer
from nexus.flink_event_time import VERSION

EXPECTED=["R|A|4|20|7|1","R|B|4|24|8|1"]
CHECKS={"completed_checkpoint_before_failure","single_injected_failure",
        "restored_source_offset","restart_attempt","exact_keyed_state",
        "row_quantity_conservation","runtime_version"}


def validate_outputs(version,injected,restored,outputs):
    require(version==VERSION,"Flink runtime mismatch")
    require(isinstance(injected,list) and len(injected)==1 and
            re.fullmatch(r"NEXUS_RECOVERY_INJECTED\|[1-9][0-9]{0,18}\|4\|0",injected[0]) is not None,
            "single completed-checkpoint failure marker")
    checkpoint=int(injected[0].split("|")[1])
    require(checkpoint<2**63,"checkpoint ID range")
    require(restored==["NEXUS_RECOVERY_RESTORED|4|1"],"restored offset/attempt")
    require(isinstance(outputs,list) and Counter(outputs)==Counter(EXPECTED),"recovered keyed state mismatch")
    # Independently compute expected full-stream keyed state.
    grouped={}
    for ident in range(1,9):
        key="A" if ident%2 else "B"
        n,q,_=grouped.get(key,(0,0,0))
        grouped[key]=(n+1,q+ident+1,ident)
    observed={}
    for row in outputs:
        _,key,n,q,last,attempt=row.split("|")
        observed[key]=(int(n),int(q),int(last))
    require(observed==grouped,"independent state parity")
    rows=sum(x[0] for x in observed.values())
    quantity=sum(x[1] for x in observed.values())
    require(rows==8 and quantity==44,"recovery conservation")
    return {"checkpoint_id":str(checkpoint),"injected_failures":1,"restored_offset":4,
            "restart_attempt":1,"input_rows":8,"recovered_rows":rows,"quantity_units":quantity,
            "keyed_results":{k:{"rows":v[0],"quantity_units":v[1],"last_id":v[2]} for k,v in sorted(observed.items())},
            "failure_markers":injected,"restore_markers":restored,"observed_outputs":sorted(outputs),
            "validation":dict.fromkeys(sorted(CHECKS),True)}


def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_flink_recovery" and
            r["status"]=="passed" and r["checkpoint_storage"]=="local_filesystem"
            and r["checkpoint_interval_ms"]==200 and r["parallelism"]==1,"recovery report identity")
    result=validate_outputs(r["flink_version"],r["failure_markers"],r["restore_markers"],r["observed_outputs"])
    require(all(r[k]==v for k,v in result.items()),"recovery report accounting")
    return True


def build_report(log,evidence):
    require(not evidence.exists() and log.stat().st_size<=8*1024*1024,"recovery evidence budget")
    lines=log.read_text(encoding="utf-8").splitlines()
    require(lines.count("NEXUS_RECOVERY_RAW_BEGIN")==1 and lines.count("NEXUS_RECOVERY_RAW_END")==1,
            "recovery evidence markers")
    start,end=lines.index("NEXUS_RECOVERY_RAW_BEGIN"),lines.index("NEXUS_RECOVERY_RAW_END")
    require(end>start+2 and lines[start+1].startswith("VERSION|"),"recovery evidence shape")
    version=lines[start+1].split("|",1)[1]
    injected=[x for x in lines[:start] if x.startswith("NEXUS_RECOVERY_INJECTED|")]
    restored=[x for x in lines[:start] if x.startswith("NEXUS_RECOVERY_RESTORED|")]
    require(len(injected)==len(restored)==1 and lines.index(injected[0])<lines.index(restored[0]),
            "recovery event chronology")
    report={"schema_version":1,"mode":"synthetic_flink_recovery","status":"passed",
            "run_id":uuid4().hex,"completed_at":utc_now(),"engine":"Apache Flink checkpoint and keyed-state recovery",
            "flink_version":version,"checkpoint_storage":"local_filesystem","checkpoint_interval_ms":200,
            "parallelism":1,**validate_outputs(version,injected,restored,lines[start+2:end]),
            "scope":"One local Flink task failure after a completed four-event prefix checkpoint; checkpointed source offset resumes at four, keyed state retains prefix and processes four remaining events. One permitted restart, local filesystem storage, bounded synthetic fixture. No speculative post-checkpoint replay, Kafka offsets, process/host loss, transactional external sink or production end-to-end exactly-once claim."}
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_FLINK_RECOVERY_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_FLINK_RECOVERY_END")


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--log",type=Path,required=True)
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/flink_recovery.json"))
    a=p.parse_args()
    build_report(a.log,a.evidence)


if __name__=="__main__":
    main()
