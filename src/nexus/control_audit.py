"""Audited local admission and execution with a reproducible hash chain."""
import argparse
import copy
import json
from pathlib import Path
import re
from uuid import uuid4

from nexus.control_plan import build,validate,digest
from nexus.control_policy import decision,load_policy
from nexus.control_plane import initialize,claim,complete,status,execute
from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require

GENESIS="0"*64
CHECKS={"policy_identity","allowlisted_execution","denied_no_state","tampered_plan_denied",
        "target_denied","unknown_role_redacted","dependency_order","durable_execution",
        "audit_chain","tamper_detected"}
SCOPE="Local synthetic policy gate and hash-linked audit records around an allowlisted SQLite execution. Role labels are fixture inputs, not authenticated identities. Hash-chain validation detects inconsistent edits, not a fully rewritten chain by an attacker; no immutable external log, IAM or production security boundary."

def append(path,kind,payload):
    rows=json.loads(path.read_text()) if path.exists() else []
    verify_chain(rows)
    require(len(rows)<32 and kind in ("decision","execution"),"audit budget")
    item={"seq":len(rows)+1,"kind":kind,"previous":rows[-1]["hash"] if rows else GENESIS,
          "payload":payload}
    rows.append({**item,"hash":digest(item)})
    atomic_json(path,rows)
    return rows[-1]

def verify_chain(rows):
    require(isinstance(rows,list) and len(rows)<=32,"audit row budget")
    previous=GENESIS
    for i,row in enumerate(rows,1):
        require(isinstance(row,dict) and set(row)=={"seq","kind","previous","payload","hash"} and
                row["seq"]==i and row["previous"]==previous and row["kind"] in ("decision","execution"),"audit structure")
        require(row["hash"]==digest({k:v for k,v in row.items() if k!="hash"}),"audit hash mismatch")
        previous=row["hash"]
    return previous

def audited_execute(root,role,plan,action="execute"):
    root.mkdir(parents=True,exist_ok=True)
    ledger=root/"audit.json"
    db=root/"control.sqlite"
    d=decision(role,action,plan)
    record=append(ledger,"decision",d)
    if not d["allowed"] or action!="execute":
        return d,None
    require(not db.exists(),"fresh execution required")
    initialize(db,plan)
    for _ in range(len(plan["tasks"])):
        lease=claim(db)
        require(lease is not None,"bounded task claim")
        complete(db,lease,execute(lease["name"],root))
    reopened,rows,events=status(db)
    require(reopened==plan and all(v["state"]=="succeeded" for v in rows.values()),"durable execution")
    result={"plan_id":plan["plan_id"],"decision_hash":record["hash"],"tasks":rows,"events":events}
    append(ledger,"execution",result)
    return d,result

def cases():
    plan=build(["verify_evidence"])
    tampered=copy.deepcopy(plan)
    tampered["budget"]["cpu"]=99
    return plan,[("viewer",plan),("reviewer",plan),("unknown-fixture-role",plan),
                 ("operator",tampered),("operator",build(["validate_inputs"]))]

def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_control_audit" and r["status"]=="passed" and r["scope"]==SCOPE,"report identity")
    plan,denials=cases()
    require(r["plan"]==plan and r["policy_sha256"]==digest(load_policy()),"policy and plan identity")
    rows=r["audit"]
    require(len(rows)==7 and verify_chain(rows)==r["audit_head"],"audit chain")
    expected=[decision(role,"execute",p) for role,p in denials]+[decision("operator","execute",plan)]
    require(all(row["kind"]=="decision" and row["payload"]==d for row,d in zip(rows[:6],expected)),"decision replay")
    require(r["denied_without_state"]==5 and r["tamper_detected"] is True,"denial evidence")
    x=rows[-1]["payload"]
    require(rows[-1]["kind"]=="execution" and x["decision_hash"]==rows[-2]["hash"] and x["plan_id"]==plan["plan_id"],"execution linkage")
    tasks=x["tasks"]
    require(set(tasks)==set(plan["tasks"]) and all(v["state"]=="succeeded" and v["attempts"]==1 for v in tasks.values()),"execution state")
    require(tasks["validate_inputs"]["result"]=={"rows":6,"duplicates":1},"input result")
    e=tasks["verify_evidence"]["result"]
    require(re.fullmatch(r"[a-f0-9]{64}",e["snapshot_sha256"]) is not None and type(e["capabilities"]) is int and e["capabilities"]>0,"evidence result")
    require(x["events"]==[{"name":name,"event":event,"attempt":1} for name in ("validate_inputs","verify_evidence") for event in ("claimed","succeeded")],"task order")
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"checks")
    return True

def run(root,evidence):
    require(not root.exists() and not evidence.exists(),"fresh lab required")
    plan,denials=cases()
    denied=0
    for role,p in denials:
        d,result=audited_execute(root,role,p)
        require(not d["allowed"] and result is None and not (root/"control.sqlite").exists(),"denied execution changed state")
        denied+=1
    d,result=audited_execute(root,"operator",plan)
    require(d["allowed"] and result is not None,"admitted execution")
    rows=json.loads((root/"audit.json").read_text())
    head=verify_chain(rows)
    tampered=copy.deepcopy(rows)
    tampered[0]["payload"]["allowed"]=True
    try:
        verify_chain(tampered)
    except ValueError:
        detected=True
    else:
        raise ValueError("tampered audit accepted")
    report={"schema_version":1,"mode":"synthetic_control_audit","status":"passed","run_id":uuid4().hex,
            "completed_at":utc_now(),"engine":"SQLite local control policy / hash-linked audit",
            "plan":plan,"policy_sha256":digest(load_policy()),"audit":rows,"audit_head":head,
            "denied_without_state":denied,"tamper_detected":detected,"scope":SCOPE,
            "validation":dict.fromkeys(sorted(CHECKS),True)}
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_CONTROL_AUDIT_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_CONTROL_AUDIT_END")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/control_audit"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/control_audit.json"))
    a=p.parse_args()
    run(a.root,a.evidence)

if __name__=="__main__":
    main()
