"""Deterministic release registry derived from actual validated report identities."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import re

ROOT=Path(__file__).resolve().parents[2]
VERSION="5.6.0"
SCOPE="A candidate index of reviewed experiments, not a service-health dashboard, published version tag or verified deployment."
FIELDS=("run_id","mode","status","workflow_run_id","workflow_url","source_commit","completed_at")
REPORT_KEYS={"etl","spark_runs","stream_runs","warehouse_runs","iceberg_runs","reliability_runs",
             "backfill_runs","cdc_runs","cdc_downstream_runs","observability_runs","storage_benchmark_runs",
             "object_storage_runs","remote_lakehouse_runs","lakehouse_maintenance_runs","trino_serving_runs","flink_event_time_runs","flink_recovery_runs","flink_kafka_runs","terraform_lifecycle_runs","partition_recovery_runs","targeted_compaction_runs","snapshot_recovery_runs","evidence_api_runs","source_adapters_runs","api_container_runs","control_acceptance_runs"}


def require(ok,message):
    if not ok:
        raise ValueError(message)


def load(path):
    return json.loads(Path(path).read_text())


def validate_guide(guide):
    require(isinstance(guide,str) and re.fullmatch(r"docs/[A-Za-z0-9._-]+\.md(?:#[a-z0-9_-]+)?",guide) is not None,"release guide path")
    path,sep,anchor=guide.partition("#")
    file=ROOT/path
    require(file.is_file(),"release guide missing")
    if sep:
        require("## "+anchor in file.read_text(encoding="utf-8").splitlines(),"release guide section missing")


def build(snapshot,definitions):
    require(len(definitions)==len(REPORT_KEYS) and {x["report_key"] for x in definitions}==REPORT_KEYS
            and len({x["id"] for x in definitions})==len(definitions),"release capability coverage")
    runs=snapshot["runs"]
    by_id={x["run_id"]:x for x in runs}
    require(len(by_id)==len(runs),"release duplicate run")
    seen=set()
    caps=[]
    for x in definitions:
        require(set(x)=={"id","name","domain","report_key","guide"} and all(isinstance(v,str) and v for v in x.values()),
                "release capability definition")
        validate_guide(x["guide"])
        candidates=([v for v in runs if v.get("orchestrator")=="airflow"] if x["report_key"]=="etl"
                    else snapshot.get(x["report_key"],[]))
        require(bool(candidates),"release missing evidence: "+x["id"])
        for report in candidates:
            ident=report["run_id"]
            require(ident not in seen and ident in by_id,"release orphan or duplicate report")
            require(all(report[k]==by_id[ident][k] for k in FIELDS),"release report provenance mismatch")
            require(report["status"]=="passed","release nonpassing report")
            require(datetime.fromisoformat(report["completed_at"]).tzinfo is not None,"release time")
            seen.add(ident)
        caps.append({**x,**{k:candidates[-1][k] for k in FIELDS}})
    require(seen==set(by_id),"release unindexed run")
    require(snapshot["last_completed_run"]==max(runs,key=lambda v:datetime.fromisoformat(v["completed_at"]))["completed_at"],
            "release latest timestamp")
    validate_guide("docs/RELIABILITY.md#governance")
    g=snapshot["governance_catalog"]
    require(g["source_run_id"] in seen and len(g["datasets"])==5 and len(g["edges"])==4,"release governance evidence")
    return {"schema_version":1,"target_version":VERSION,"stage":"candidate","capabilities":caps,
            "governance":{"source_run_id":g["source_run_id"],"datasets":len(g["datasets"]),"edges":len(g["edges"]),
                          "guide":"docs/RELIABILITY.md#governance"},"scope":SCOPE}


def validate_index(snapshot):
    expected=build(snapshot,load(ROOT/"contracts/release_capabilities.json"))
    require(snapshot.get("release_index")==expected,"release registry differs from validated reports")
    return expected


def main():
    from nexus.reliability import validate_public
    p=argparse.ArgumentParser()
    p.add_argument("--snapshot",type=Path,default=ROOT/"frontend/data/snapshot.json")
    args=p.parse_args()
    s=load(args.snapshot)
    validate_public(s)
    result=validate_index(s)
    print(json.dumps({"release_candidate":"validated","version":result["target_version"],
                      "capabilities":len(result["capabilities"]),"indexed_runs":len(s["runs"])},sort_keys=True))


if __name__=="__main__":
    main()
