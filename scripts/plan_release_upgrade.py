"""Read-only, fail-closed migration plan from a verified imported release to a candidate ZIP."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import zipfile

from export_release import MANIFEST,CONFIG,MAX_FILE,verify_bundle,allowed
from verify_distribution import verify_import,require

def version(value):
    require(isinstance(value,str) and re.fullmatch(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)",value) is not None,"version format")
    return tuple(map(int,value.split(".")))

def plan_manifests(old,new):
    require(old["public_repository"]==new["public_repository"],"destination mismatch")
    require(version(new["target_version"])>version(old["target_version"]),"candidate must increase version")
    require(old["source_commit"]!=new["source_commit"],"source commit unchanged")
    a,b=old["files"],new["files"]
    require(all(allowed(p) for p in set(a)|set(b)),"unapproved manifest path")
    historical={p for p in a if p.startswith("frontend/data/evidence/")}
    require(bool(historical) and all(p in b and a[p]==b[p] for p in historical),"historical evidence changed or removed")
    require(a[CONFIG]==b[CONFIG],"distribution identity changed")
    added=sorted(b.keys()-a.keys())
    removed=sorted(a.keys()-b.keys())
    changed=sorted(p for p in a.keys()&b.keys() if a[p]!=b[p])
    unchanged=sorted(p for p in a.keys()&b.keys() if a[p]==b[p])
    require(len(added)+len(changed)+len(unchanged)==len(b),"candidate coverage")
    require(len(removed)+len(changed)+len(unchanged)==len(a),"baseline coverage")
    return {"schema_version":1,"status":"planned","destination":new["public_repository"],
            "baseline_version":old["target_version"],"candidate_version":new["target_version"],
            "baseline_source_commit":old["source_commit"],"candidate_source_commit":new["source_commit"],
            "preserved_evidence":len(historical),"added":added,"changed":changed,"removed":removed,
            "unchanged_count":len(unchanged),"baseline_files":len(a),"candidate_files":len(b),
            "manifest_replacement_required":True,
            "scope":"Read-only file plan from verified local baseline and candidate; not an import, merge, release or deployment."}

def plan_upgrade(baseline,bundle):
    baseline=Path(baseline)
    verify_import(baseline,tracked=True)
    old=json.loads((baseline/MANIFEST).read_text(encoding="utf-8"))
    new=verify_bundle(Path(bundle),validate_code=False)
    plan=plan_manifests(old,new)
    with Path(bundle).open("rb") as f:
        plan["candidate_zip_sha256"]=hashlib.file_digest(f,"sha256").hexdigest()
    plan["baseline_manifest_sha256"]=hashlib.sha256((baseline/MANIFEST).read_bytes()).hexdigest()
    return plan

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--baseline",required=True,type=Path,help="Clean checkout of the currently imported public release")
    p.add_argument("--candidate",required=True,type=Path,help="Reviewed portable candidate ZIP")
    p.add_argument("--output",type=Path)
    a=p.parse_args()
    result=plan_upgrade(a.baseline,a.candidate)
    text=json.dumps(result,indent=2,sort_keys=True)+"\n"
    if a.output:
        with a.output.open("x",encoding="utf-8") as out:
            out.write(text)
    else:
        print(text,end="")

if __name__=="__main__":
    main()
