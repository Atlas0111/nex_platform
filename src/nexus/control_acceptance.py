"""One bounded integration receipt for planning, worker recovery and audited execution."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import tempfile
from uuid import uuid4

from nexus.control_plane import run as run_plane, validate_report as validate_plane
from nexus.control_audit import run as run_audit, validate_report as validate_audit
from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require

SCOPE="Joint local V5.1–V5.4 acceptance: actual SQLite claims, worker interruption and recovery, typed synthetic publication, policy denial and hash-linked audit. No distributed scheduler, authenticated identity, external immutable log or production resource guarantee."

def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_control_acceptance" and r["status"]=="passed" and r["scope"]==SCOPE,"report identity")
    for k in ("head_sha","base_sha","checkout_sha","checkout_tree"):
        require(isinstance(r[k],str) and re.fullmatch(r"[a-f0-9]{40}",r[k]) is not None,"Git provenance")
    validate_plane(r["recovery"])
    validate_audit(r["audit"])
    require(r["recovery"]["run_id"]!=r["audit"]["run_id"],"distinct experiments")
    require(r["validation"]=={"worker_recovery":True,"admission_audit":True,"same_snapshot":True},"joint checks")
    a=r["recovery"]["tasks"]["verify_evidence"]["result"]
    b=r["audit"]["audit"][-1]["payload"]["tasks"]["verify_evidence"]["result"]
    require(a==b,"validated snapshot parity")
    return True

def git(*args):
    return subprocess.check_output(["git",*args],text=True).strip()

def run(head,base,evidence):
    require(not evidence.exists(),"fresh evidence required")
    for sha in (head,base):
        require(re.fullmatch(r"[a-f0-9]{40}",sha) is not None,"Git revision")
    checkout=git("rev-parse","HEAD")
    parents=git("show","-s","--format=%P",checkout).split()
    require(parents==[base,head],"expected PR merge checkout")
    tree=git("rev-parse","HEAD^{tree}")
    with tempfile.TemporaryDirectory() as temp:
        root=Path(temp)
        a,b=root/"recovery.json",root/"audit.json"
        run_plane(root/"recovery",a)
        run_audit(root/"audit",b)
        report={"schema_version":1,"mode":"synthetic_control_acceptance","status":"passed","run_id":uuid4().hex,
                "completed_at":utc_now(),"engine":"SQLite control plane / PyArrow / policy audit",
                "head_sha":head,"base_sha":base,"checkout_sha":checkout,"checkout_tree":tree,
                "recovery":json.loads(a.read_text()),"audit":json.loads(b.read_text()),
                "validation":{"worker_recovery":True,"admission_audit":True,"same_snapshot":True},"scope":SCOPE}
        validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_CONTROL_ACCEPTANCE_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_CONTROL_ACCEPTANCE_END")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--head",required=True)
    p.add_argument("--base",required=True)
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/control_acceptance.json"))
    a=p.parse_args()
    run(a.head,a.base,a.evidence)

if __name__=="__main__":
    main()
