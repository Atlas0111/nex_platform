"""Validate portable copies of the published reports and captured Actions metadata."""
from datetime import datetime
import json
from pathlib import Path
import re

ROOT=Path(__file__).resolve().parents[2]
SCOPE="Selected GitHub Actions run and job metadata captured from the API, with a copy of the validated historical report. This is an unsigned archive, not a GitHub attestation or independent proof of execution."


def require(ok,message):
    if not ok:
        raise ValueError(message)


def timestamp(v):
    require(isinstance(v,str),"receipt timestamp")
    t=datetime.fromisoformat(v.replace("Z","+00:00"))
    require(t.tzinfo is not None,"receipt timezone")
    return t


def validate_pr_integration(receipt,run,report):
    """Only the reviewed joint control acceptance can use PR-CI provenance.

    These are offline consistency checks on captured API metadata, not a
    signature, remote repository verification or attestation.
    """
    require(run["mode"]==report["mode"]=="synthetic_control_acceptance","PR receipt mode")
    x=receipt["integration"]
    require(set(x)=={"pr_number","merged_commit","merged_tree","checkout_parents","acceptance_step"},
            "PR integration metadata")
    require(type(x["pr_number"]) is int and x["pr_number"]>0,"PR number")
    for sha in (x["merged_commit"],x["merged_tree"],report["head_sha"],report["base_sha"],
                report["checkout_sha"],report["checkout_tree"]):
        require(isinstance(sha,str) and re.fullmatch(r"[a-f0-9]{40}",sha) is not None,"PR Git identity")
    require(report["head_sha"]==run["source_commit"] and x["checkout_parents"]==[report["base_sha"],report["head_sha"]]
            and x["merged_tree"]==report["checkout_tree"],"PR merge tree or parent mismatch")
    jobs=receipt["jobs"]
    require(len(jobs)==2 and {j["name"] for j in jobs}=={"verify","merge-gate"},"PR required job coverage")
    step=x["acceptance_step"]
    verify=next(j for j in jobs if j["name"]=="verify")
    require(set(step)=={"name","job_id","status","conclusion"} and step["name"]=="Integrated control-plane acceptance"
            and step["job_id"]==verify["id"] and step["status"]=="completed" and step["conclusion"]=="success",
            "PR acceptance step")
    require(timestamp(verify["started_at"])<=timestamp(run["completed_at"])<=timestamp(verify["completed_at"]),
            "PR acceptance chronology")


def validate_receipt(receipt,run,report):
    require(receipt["schema_version"]==1 and receipt["scope"]==SCOPE,"receipt scope")
    w=receipt["workflow"]
    require(w["id"]==run["workflow_run_id"] and w["head_sha"]==run["source_commit"]
            and w["html_url"]==run["workflow_url"] and w["event"] in ("workflow_dispatch","pull_request")
            and w["status"]=="completed" and w["conclusion"]=="success"
            and type(w["run_attempt"]) is int and w["run_attempt"]>=1,"receipt workflow provenance")
    if w["event"]=="pull_request":
        validate_pr_integration(receipt,run,report)
    else:
        require("integration" not in receipt and run["mode"]!="synthetic_control_acceptance","unexpected PR integration")
    jobs=receipt["jobs"]
    require(bool(jobs) and len({j["id"] for j in jobs})==len(jobs),"receipt job coverage")
    start,end=timestamp(w["run_started_at"]),timestamp(w["updated_at"])
    done=timestamp(run["completed_at"])
    require(start<=done<=end,"receipt run chronology")
    for j in jobs:
        require(type(j["id"]) is int and j["id"]>0 and j["status"]=="completed"
                and j["conclusion"]=="success" and start<=timestamp(j["started_at"])<=timestamp(j["completed_at"])<=end,
                "receipt job provenance")
    require(any(timestamp(j["started_at"])<=done<=timestamp(j["completed_at"]) for j in jobs),"receipt report chronology")
    require(receipt["report"]==report,"receipt report differs from public snapshot")


def validate_receipts(snapshot,root=ROOT):
    folder=root/"frontend/data/evidence"
    expected={str(r["workflow_run_id"])+".json" for r in snapshot["runs"]}
    require(folder.is_dir() and {p.name for p in folder.iterdir()}==expected,"receipt file coverage")
    caps={x["run_id"]:x for x in snapshot["release_index"]["capabilities"]}
    for run in snapshot["runs"]:
        cap=caps.get(run["run_id"])
        # Current candidate contains one experiment per capability. For later
        # historical versions, use the exact owning report collection.
        if run.get("orchestrator")=="airflow":
            report=run
        else:
            collections=[v for k,v in snapshot.items() if k.endswith("_runs") and isinstance(v,list)]
            reports=[r for v in collections for r in v if r["run_id"]==run["run_id"]]
            require(len(reports)==1,"receipt report ownership")
            report=reports[0]
        p=folder/(str(run["workflow_run_id"])+".json")
        require(p.is_file() and not p.is_symlink(),"receipt file type")
        validate_receipt(json.loads(p.read_text(encoding="utf-8")),run,report)
    return len(expected)


def validate_distribution(root=ROOT):
    config=json.loads((root/"frontend/data/distribution.json").read_text(encoding="utf-8"))
    require(set(config)=={"schema_version","repository","original_workflow_links"} and config["schema_version"]==1
            and isinstance(config["repository"],str)
            and re.fullmatch(r"https://github\.com/[A-Za-z0-9-]+/[A-Za-z0-9_.-]+",config["repository"]) is not None
            and config["repository"].rsplit("/",1)[1] not in (".","..")
            and type(config["original_workflow_links"]) is bool,"distribution config")
    return config
