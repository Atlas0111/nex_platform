"""Transactional local execution state, bounded attempts and actual worker crash recovery."""
import argparse
from contextlib import contextmanager,closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from uuid import uuid4

from nexus.control_plan import build,validate,digest
from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require

TARGETS=["verify_publication","verify_evidence"]
CHECKS={"plan_validation","dependency_order","transactional_claim","single_active_worker","worker_exit",
        "lease_reclaim","stale_completion_rejected","bounded_attempts","published_fixture","validated_evidence","durable_reopen"}
SCOPE="Local SQLite state machine executing an allowlisted synthetic DAG serially. Real subprocess interruption, lease expiry, stale-token rejection and bounded retry. Planning resource units are estimates; no distributed scheduling, hard CPU/memory enforcement, or exactly-once external effects."

@contextmanager
def transaction(path):
    with closing(sqlite3.connect(path,timeout=5)) as db:
        db.row_factory=sqlite3.Row
        db.execute("BEGIN IMMEDIATE")
        with db:
            yield db

def initialize(path,plan):
    validate(plan)
    require(not path.exists(),"fresh control database")
    path.parent.mkdir(parents=True,exist_ok=True)
    with transaction(path) as db:
        db.execute("CREATE TABLE plan (body TEXT NOT NULL)")
        db.execute("INSERT INTO plan VALUES (?)",(json.dumps(plan,sort_keys=True),))
        db.execute("CREATE TABLE tasks (name TEXT PRIMARY KEY, state TEXT NOT NULL, attempts INTEGER NOT NULL, token TEXT, lease REAL, result TEXT)")
        db.execute("CREATE TABLE events (seq INTEGER PRIMARY KEY, name TEXT NOT NULL, event TEXT NOT NULL, attempt INTEGER NOT NULL)")
        db.executemany("INSERT INTO tasks VALUES (?, 'pending',0,NULL,NULL,NULL)",[(k,) for k in plan["tasks"]])

def read_plan(db):
    plan=json.loads(db.execute("SELECT body FROM plan").fetchone()[0])
    validate(plan)
    return plan

def event(db,name,kind,attempt):
    db.execute("INSERT INTO events(name,event,attempt) VALUES (?,?,?)",(name,kind,attempt))

def claim(path,now=None,lease_seconds=30):
    require(type(lease_seconds) is int and 1<=lease_seconds<=30,"lease budget")
    now=time.time() if now is None else now
    with transaction(path) as db:
        plan=read_plan(db)
        for row in db.execute("SELECT * FROM tasks WHERE state='running' AND lease<=?",(now,)).fetchall():
            state="pending" if row["attempts"]<plan["tasks"][row["name"]]["attempts"] else "failed"
            db.execute("UPDATE tasks SET state=?,token=NULL,lease=NULL WHERE name=?",(state,row["name"]))
            event(db,row["name"],"expired",row["attempts"])
        rows={r["name"]:r for r in db.execute("SELECT * FROM tasks")}
        if any(r["state"] in ("running","failed") for r in rows.values()):
            return None
        # Serial execution is conservative even when the plan admits a wider wave.
        for wave in plan["waves"]:
            if all(rows[k]["state"]=="succeeded" for k in wave["tasks"]):
                continue
            for name in wave["tasks"]:
                row=rows[name]
                if row["state"]!="pending":
                    continue
                task=plan["tasks"][name]
                require(all(rows[d]["state"]=="succeeded" for d in task["dependencies"]),"dependency gate")
                attempt=row["attempts"]+1
                require(attempt<=task["attempts"],"attempt budget")
                token=uuid4().hex
                db.execute("UPDATE tasks SET state='running', attempts=?,token=?,lease=? WHERE name=?",(attempt,token,now+lease_seconds,name))
                event(db,name,"claimed",attempt)
                return {"name":name,"attempt":attempt,"token":token}
            return None
        return None

def complete(path,lease,result,now=None):
    now=time.time() if now is None else now
    require(isinstance(result,dict) and len(json.dumps(result))<=4096,"bounded result")
    with transaction(path) as db:
        row=db.execute("SELECT * FROM tasks WHERE name=?",(lease["name"],)).fetchone()
        require(row is not None and row["state"]=="running" and row["attempts"]==lease["attempt"] and
                row["token"]==lease["token"] and now<row["lease"],"stale completion")
        db.execute("UPDATE tasks SET state='succeeded',token=NULL,lease=NULL,result=? WHERE name=?",
                   (json.dumps(result,sort_keys=True),lease["name"]))
        event(db,lease["name"],"succeeded",lease["attempt"])

def status(path):
    with transaction(path) as db:
        plan=read_plan(db)
        rows={r["name"]:{"state":r["state"],"attempts":r["attempts"],"result":json.loads(r["result"]) if r["result"] else None}
              for r in db.execute("SELECT * FROM tasks ORDER BY name")}
        events=[dict(r) for r in db.execute("SELECT name,event,attempt FROM events ORDER BY seq")]
    return plan,rows,events

def execute(name,root):
    from nexus.source_adapters import fixture,collect,publish
    if name=="validate_inputs":
        rows,counts,failures=collect(fixture())
        require(len(rows)==6 and not failures,"fixture validation")
        return {"rows":len(rows),"duplicates":sum(x["duplicates"] for x in counts.values())}
    if name=="publish_fixture":
        manifest,_=publish(root/"source",fixture())
        return {"generation":manifest["generation"],"rows":manifest["rows"]}
    if name=="verify_publication":
        before=(root/"source/current.json").read_bytes()
        manifest,cached=publish(root/"source",fixture())
        require(cached and (root/"source/current.json").read_bytes()==before and manifest["rows"]==6,"publication verification")
        return {"generation":manifest["generation"],"rows":6,"cache_hit":cached}
    if name=="verify_evidence":
        from nexus.evidence_api import SNAPSHOT,load_snapshot
        snapshot,sha=load_snapshot(SNAPSHOT)
        return {"snapshot_sha256":sha,"capabilities":len(snapshot["release_index"]["capabilities"])}
    raise ValueError("unknown task")

def validate_report(r):
    require(r["schema_version"]==1 and r["status"]=="passed" and r["mode"]=="synthetic_control_plane" and r["scope"]==SCOPE,"report identity")
    validate(r["plan"])
    require(r["plan"]==build(TARGETS),"plan scope")
    rows=r["tasks"]
    require(set(rows)==set(r["plan"]["tasks"]) and all(x["state"]=="succeeded" for x in rows.values()),"all tasks succeeded")
    require({k:v["attempts"] for k,v in rows.items()}=={"validate_inputs":2,"publish_fixture":1,"verify_publication":1,"verify_evidence":1},"attempt accounting")
    require(rows["validate_inputs"]["result"]=={"rows":6,"duplicates":1},"fixture validation")
    a=rows["publish_fixture"]["result"]
    b=rows["verify_publication"]["result"]
    require(a["rows"]==6 and b=={**a,"cache_hit":True},"publication parity")
    import re
    require(re.fullmatch(r"[a-f0-9]{64}",a["generation"]) is not None,"generation digest")
    e=rows["verify_evidence"]["result"]
    require(re.fullmatch(r"[a-f0-9]{64}",e["snapshot_sha256"]) is not None and type(e["capabilities"]) is int and e["capabilities"]>0,"evidence validation")
    expected=[{"name":"validate_inputs","event":"claimed","attempt":1},{"name":"validate_inputs","event":"expired","attempt":1}]
    for k in ("validate_inputs","publish_fixture","verify_evidence","verify_publication"):
        attempt=2 if k=="validate_inputs" else 1
        expected.extend({"name":k,"event":kind,"attempt":attempt} for kind in ("claimed","succeeded"))
    require(r["events"]==expected,"durable event sequence")
    require(r["worker_exit_code"]==73 and r["stale_completion_rejected"] is True,"crash evidence")
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"validation coverage")
    return True

def run(root,evidence):
    require(not root.exists() and not evidence.exists(),"fresh lab required")
    db=root/"control.sqlite"
    plan=build(TARGETS)
    initialize(db,plan)
    # A real child process exits after the committed claim, before executing any task.
    child=subprocess.run([sys.executable,"-m","nexus.control_plane","crash","--root",str(root)],
                         capture_output=True,text=True,timeout=10)
    require(child.returncode==73,"worker exit")
    old=json.loads(child.stdout)
    require(old["name"]=="validate_inputs" and old["attempt"]==1,"first claim")
    # Before expiry, another worker cannot claim. Use an observed persisted lease,
    # not a guessed sleep interval that could race slow CI.
    with transaction(db) as conn:
        expiry=conn.execute("SELECT lease FROM tasks WHERE name='validate_inputs'").fetchone()[0]
    require(claim(db,now=expiry-0.001) is None,"single active worker")
    time.sleep(max(0,expiry-time.time())+0.05)
    new=claim(db)
    require(new and new["name"]==old["name"] and new["attempt"]==2 and new["token"]!=old["token"],"expired lease reclaimed")
    try:
        complete(db,old,{"unexpected":True})
    except ValueError as exc:
        require(str(exc)=="stale completion","unexpected stale failure")
    else:
        raise ValueError("stale completion accepted")
    complete(db,new,execute(new["name"],root))
    for _ in range(len(plan["tasks"])-1):
        lease=claim(db)
        require(lease is not None,"task claim")
        complete(db,lease,execute(lease["name"],root))
    require(claim(db) is None,"no duplicate task execution")
    reopened,rows,events=status(db)
    require(reopened==plan,"durable plan")
    report={"schema_version":1,"status":"passed","mode":"synthetic_control_plane","run_id":uuid4().hex,
            "completed_at":utc_now(),"engine":"SQLite transactional control plane / PyArrow",
            "plan":plan,"tasks":rows,"events":events,"worker_exit_code":child.returncode,
            "stale_completion_rejected":True,"scope":SCOPE,"validation":dict.fromkeys(sorted(CHECKS),True)}
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_CONTROL_PLANE_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_CONTROL_PLANE_END")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("phase",choices=("verify","crash"))
    p.add_argument("--root",type=Path,default=Path("data/control_plane"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/control_plane.json"))
    a=p.parse_args()
    if a.phase=="crash":
        lease=claim(a.root/"control.sqlite",lease_seconds=2)
        require(lease is not None,"crash claim")
        print(json.dumps(lease),flush=True)
        # Simulated abrupt worker loss after a real durable state commit.
        import os
        os._exit(73)
    run(a.root,a.evidence)

if __name__=="__main__":
    main()
