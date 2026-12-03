"""Import reviewed artifacts on the existing PR branch; never push or merge.

Run from a checkout with gh authenticated. This script requires successful run
and job metadata, checks source ancestry, validates reports and exact PNG bytes,
then stages a deterministic supplemental registry. A successful independent job may be reviewed even when another job in the same workflow failed; the original workflow conclusion is retained. Review the diff before commit.
"""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import sys

from nexus.supplemental import ROOT,REGISTRY,OWNERS,validate_report,validate_registry,sha,require
from nexus.ingestion import atomic_json

REPO="Atlas0111/NEXUS-Data-Engineering-Platform"

def api(path):
    return json.loads(subprocess.check_output(["gh","api",f"repos/{REPO}/"+path]))
def selected(d,fields):
    return {k:d[k] for k in fields}
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--run",type=int,required=True)
    p.add_argument("--kind",choices=sorted(OWNERS),action="append",required=True)
    a=p.parse_args()
    run=api(f"actions/runs/{a.run}")
    require(run["path"].split("@")[0]==".github/workflows/supplemental.yml","wrong workflow")
    require(run["status"]=="completed" and run["conclusion"] in ("success","failure"),"workflow not completed")
    subprocess.run(["git","merge-base","--is-ancestor",run["head_sha"],"HEAD"],check=True,cwd=ROOT)
    jobs=api(f"actions/runs/{a.run}/jobs?filter=latest&per_page=100")["jobs"]
    artifacts=api(f"actions/runs/{a.run}/artifacts?per_page=100")["artifacts"]
    snapshot=json.loads((ROOT/"frontend/data/snapshot.json").read_text())
    with tempfile.TemporaryDirectory() as tmp:
        stage=Path(tmp)/"supplemental"
        shutil.copytree(REGISTRY,stage)
        index=json.loads((stage/"index.json").read_text())
        for kind in dict.fromkeys(a.kind):
            entry=next(x for x in index["entries"] if x["kind"]==kind)
            require(entry["status"]=="planned","refusing to overwrite reviewed evidence")
            job=[x for x in jobs if x["name"]==kind and x["conclusion"]=="success"]
            art=[x for x in artifacts if x["name"]=="supplemental-"+kind and not x["expired"]]
            require(len(job)==len(art)==1,"missing successful job or artifact")
            folder=stage/kind;folder.mkdir()
            subprocess.run(["gh","run","download",str(a.run),"--repo",REPO,"--name",art[0]["name"],"--dir",str(folder)],check=True)
            report_path=folder/"report.json"
            report=validate_report(kind,json.loads(report_path.read_text()))
            require(report["workflow_run_id"]==a.run and report["source_commit"]==run["head_sha"],"report execution identity")
            from datetime import datetime
            parse=lambda x:datetime.fromisoformat(x.replace("Z","+00:00"))
            require(parse(job[0]["started_at"])<=parse(report["completed_at"])<=parse(job[0]["completed_at"]),"report chronology")
            receipt={"schema_version":1,"workflow":selected(run,("id","head_sha","status","conclusion","event","path","html_url","run_attempt","run_started_at","updated_at")),
                     "job":selected(job[0],("id","name","status","conclusion","started_at","completed_at")),
                     "artifact":selected(art[0],("id","name","size_in_bytes","created_at","expired","workflow_run")),
                     "report_sha256":sha(report_path)}
            atomic_json(folder/"receipt.json",receipt)
            entry.update(status="passed",report_sha256=sha(report_path))
        atomic_json(stage/"index.json",index)
        validate_registry(snapshot,stage)
        for kind in a.kind:
            shutil.copytree(stage/kind,REGISTRY/kind)
        shutil.copyfile(stage/"index.json",REGISTRY/"index.json")
    validate_registry(snapshot)
    subprocess.run(["node","scripts/prerender_portal.js"],cwd=ROOT,check=True)
    print("Supplemental evidence imported; review git diff before committing. No push performed.")
if __name__=="__main__":
    main()
