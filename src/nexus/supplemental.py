"""Supplemental evidence linked to existing capability IDs, never replacing receipts."""
import hashlib
import json
import os
from pathlib import Path
import re
from uuid import uuid4

from nexus.ingestion import atomic_json, utc_now

ROOT=Path(__file__).resolve().parents[2]
REGISTRY=ROOT/"frontend/data/supplemental"
OWNERS={"orchestration":"orchestration","warehouse":"warehouse","spark":"spark","capacity":"storage_benchmark"}
CHECKS={
    "orchestration":{"retry","backfill","quality_gate","partition_clear","screenshots"},
    "warehouse":{"source_integrity","oracle_parity","incremental_full_parity","query_log","sorting_key"},
    "spark":{"result_parity","execution_mapping","metrics_complete","plans"},
    "capacity":{"source_hash","formulas","price_source"},
}
def require(ok,message):
    if not ok:
        raise ValueError(message)
def sha(path):
    with Path(path).open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()
def validate_report(kind,report):
    require(kind in OWNERS and report["schema_version"]==1 and report["kind"]==kind and
            report["capability_id"]==OWNERS[kind] and report["status"]=="passed","supplemental report identity")
    require(set(report["validation"])==CHECKS[kind] and all(v is True for v in report["validation"].values()),"supplemental validation")
    require(re.fullmatch(r"[0-9a-f]{40}",report["source_commit"]) is not None,"source commit")
    require(type(report["workflow_run_id"]) is int and report["workflow_run_id"]>0,"workflow run")
    if kind=="orchestration":
        require([e["outcome"] for e in report["retry"]["attempts"]]==["retry","retry","validated"],"retry timeline")
        require(report["backfill"]["first"]==report["backfill"]["rerun"] and report["quality_gate"]["before"]==report["quality_gate"]["after"] and report["clear"]["before_publications"]==report["clear"]["after_publications"],"publication parity")
        require(report["retry"]["before"]==report["retry"]["after"],"retry publication parity")
        clear=report["clear"]
        target,other=clear["target_run_id"],clear["unaffected_run_id"]
        require(target!=other and clear["before"][other]==clear["cleared"][other]==clear["after"][other],"unaffected task instances")
        for task in ("quality_gate","publish_partition"):
            require(clear["cleared"][target]["tasks"][task]["state"] is None and clear["after"][target]["tasks"][task]["state"]=="success" and clear["before"][target]["tasks"][task]["started_at"]!=clear["after"][target]["tasks"][task]["started_at"],"selective task replay")
        require(clear["before"][target]["tasks"]["prepare"]==clear["cleared"][target]["tasks"]["prepare"]==clear["after"][target]["tasks"]["prepare"],"unselected prepare task")
        require(report["quality_gate"]["task_instances"]["publish_partition"]["state"]=="upstream_failed","downstream block")
        require({x["name"] for x in report["screenshots"]}=={"graph","gantt","task-log"},"screenshot coverage")
    if kind=="warehouse":
        import statistics
        scales=report["scales"]
        require([x["label"] for x in scales]==["single_partition","multi_day"],"warehouse scales")
        require(8_000_000<=scales[-1]["fact_rows"]<=12_000_000,"warehouse historical budget")
        ids=set()
        def check_metrics(data):
            require(set(data)=={"cold_mark","warm_mark"},"mark cache coverage")
            for case in data.values():
                rows=case["trials"]
                require(len(rows)==3,"query repetitions")
                for row in rows:
                    require(row["query_id"] not in ids and row["query_cache_usage"].lower()=="none","query ID/cache")
                    ids.add(row["query_id"])
                for k in ("read_rows","read_bytes","memory_usage","query_duration_ms"):
                    require(all(type(x[k]) is int and x[k]>=0 for x in rows) and case["median"][k]==statistics.median(x[k] for x in rows),"query metric median")
        for scale in scales:
            require(scale["fact_rows"]==sum(p["output_rows"] for p in scale["partitions"])==scale["oracle"]["count"],"warehouse row accounting")
            require(all(re.fullmatch(r"[0-9a-f]{64}",p["sha256"]) for p in scale["partitions"]),"warehouse source digests")
            require(set(scale["strategies"])=={"fact_scan","minute_mart","daily_mart"},"query strategies")
            for data in scale["strategies"].values():
                check_metrics(data)
        for data in report["sorting_key"]["strategies"].values():
            check_metrics(data["metrics"])
            require(bool(data["explain_indexes"]),"sorting index evidence")
            for cache,case in data["metrics"].items():
                require(data["read_ratio"][cache]==case["median"]["read_rows"]/report["sorting_key"]["rows"],"read ratio")
        require(report["full_refresh"]["incremental_hashes"]==report["full_refresh"]["full_hashes"],"full refresh parity")
    if kind=="spark":
        strategies=report["strategies"]
        require(set(strategies)=={"sort_merge","broadcast","adaptive"},"Spark strategies")
        require(sum(r[1] for r in report["oracle"])==report["source"]["rows"],"Spark source accounting")
        require(len({x["execution"]["execution_id"] for x in strategies.values()})==3,"Spark execution identity")
        for x in strategies.values():
            require(x["result"]==report["oracle"] and x["initial_plan"] and x["final_plan"],"Spark oracle/plan")
            e=x["execution"]
            require(bool(e["job_ids"]) and bool(e["stages"]),"Spark job/stage coverage")
            for stage in e["stages"]:
                require(stage["task_count"]==len(stage["partitions"])>0,"Spark task count")
            for k,n in e["totals"].items():
                require(n==sum(p[k] for stage in e["stages"] for p in stage["partitions"]) and n>=0,"Spark metric aggregation")
    if kind=="capacity":
        from nexus.capacity_model import calculate,SCALES,PRICE_URL
        require(report["mode"]=="modeled" and report["scales"]==list(SCALES),"modeled capacity identity")
        require(report["price"]["source_url"]==PRICE_URL and report["price"]["region"]=="us-east-1","price source")
        require(report["scenarios"]==calculate(report["observed_baselines"],report["price"]),"capacity formula")
    return report
def write_report(out,kind,data):
    report={**data,"schema_version":1,"kind":kind,"capability_id":OWNERS[kind],"status":"passed",
            "run_id":uuid4().hex,"completed_at":utc_now(),
            "source_commit":os.environ["NEXUS_EXPERIMENT_SHA"],"workflow_run_id":int(os.environ["GITHUB_RUN_ID"])}
    validate_report(kind,report)
    path=Path(out)/"report.json"
    require(not path.exists(),"choose a fresh output directory")
    atomic_json(path,report)
    print("NEXUS_SUPPLEMENTAL_"+kind.upper()+" "+json.dumps(report,sort_keys=True))
    return report
def validate_registry(snapshot,folder=REGISTRY):
    index=json.loads((folder/"index.json").read_text())
    require(index["schema_version"]==1,"supplemental index schema")
    entries=index["entries"]
    require({e["kind"] for e in entries}==set(OWNERS) and len(entries)==len(OWNERS),"supplemental coverage")
    caps={c["id"] for c in snapshot["release_index"]["capabilities"]}
    allowed={"index.json"}
    for e in entries:
        kind=e["kind"]
        require(e["capability_id"]==OWNERS[kind] and e["capability_id"] in caps,"supplemental owner")
        if e["status"]=="planned":
            require(set(e)=={"kind","capability_id","status"},"planned entry must not contain results")
            continue
        require(e["status"]=="passed","supplemental state")
        report_path=folder/kind/"report.json"
        receipt_path=folder/kind/"receipt.json"
        report=validate_report(kind,json.loads(report_path.read_text()))
        receipt=json.loads(receipt_path.read_text())
        w=receipt["workflow"]
        require(w["id"]==report["workflow_run_id"] and w["head_sha"]==report["source_commit"]
                and w["status"]=="completed" and w["conclusion"] in ("success","failure"),"supplemental workflow provenance")
        require(receipt["report_sha256"]==sha(report_path) and e["report_sha256"]==sha(report_path),"supplemental report hash")
        require(receipt["job"]["name"]==kind and receipt["job"]["status"]=="completed" and receipt["job"]["conclusion"]=="success","supplemental job provenance")
        require(receipt["artifact"]["name"]=="supplemental-"+kind and receipt["artifact"]["workflow_run"]["id"]==w["id"],"supplemental artifact provenance")
        if kind=="capacity":
            from nexus.capacity_model import observed
            require(report["observed_baselines"]==observed(snapshot),"capacity baseline does not match evidence")
            require(report["snapshot_sha256"]==sha(ROOT/"frontend/data/snapshot.json"),"capacity snapshot hash")
        allowed.update({kind+"/report.json",kind+"/receipt.json"})
        if kind=="orchestration":
            for x in report["screenshots"]:
                name=x["name"]+".png"
                require(x["file"]==name and name in ("graph.png","gantt.png","task-log.png"),"screenshot path")
                p=folder/kind/name
                require(p.stat().st_size==x["bytes"] and sha(p)==x["sha256"],"screenshot hash")
                allowed.add(kind+"/"+name)
    require({p.relative_to(folder).as_posix() for p in folder.rglob("*") if p.is_file()}==allowed,"supplemental file inventory")
    return entries
