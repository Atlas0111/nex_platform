"""Bounded deployment and restart verification for the isolated evidence API."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import time
from uuid import uuid4

from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require
from nexus.evidence_api import SNAPSHOT,load_snapshot,public_run

IMAGE="nexus-evidence-api:v4.3-lab"
NAMES=("nexus-v43-api-a","nexus-v43-api-b")
CHECKS={"image_identity","nonroot","read_only","isolated_network","no_published_ports",
        "resource_limits","healthcheck","snapshot_parity","method_guard",
        "recreated_container","telemetry_reset","previous_container_removed"}
SCOPE="Disposable Docker deployment of the read-only evidence API with no runtime network or host ports. Non-root, read-only filesystem and bounded resources. Internal loopback probes and actual container replacement verify readiness and process-local counters. No public hosting, production availability, image registry or persistent service claim."

def docker(*args,timeout=30):
    result=subprocess.run(["docker",*args],capture_output=True,text=True,timeout=timeout)
    require(result.returncode==0,"Docker command failed: "+args[0])
    return result.stdout.strip()

def inspect(name):
    values=json.loads(docker("inspect",name))
    require(len(values)==1,"container identity")
    return values[0]

def configuration(info):
    host=info["HostConfig"]
    cfg=info["Config"]
    return {"user":cfg["User"],"read_only":host["ReadonlyRootfs"],
            "network_mode":host["NetworkMode"],"published_ports":bool(host["PortBindings"]),
            "memory_bytes":host["Memory"],"nano_cpus":host["NanoCpus"],"pids_limit":host["PidsLimit"],
            "cap_drop_all":"ALL" in (host["CapDrop"] or []),
            "no_new_privileges":any(s.startswith("no-new-privileges") for s in (host["SecurityOpt"] or []))}

def validate_configuration(c):
    require(c=={"user":"10001:10001","read_only":True,"network_mode":"none","published_ports":False,
               "memory_bytes":536870912,"nano_cpus":1000000000,"pids_limit":64,
               "cap_drop_all":True,"no_new_privileges":True},"container configuration")
    return True

def start(name):
    ident=docker("run","-d","--name",name,"--network","none","--read-only",
                 "--cap-drop","ALL","--security-opt","no-new-privileges:true",
                 "--memory","512m","--cpus","1","--pids-limit","64",IMAGE)
    require(re.fullmatch(r"[a-f0-9]{64}",ident) is not None,"container ID")
    return ident

def wait_healthy(name):
    deadline=time.monotonic()+45
    while time.monotonic()<deadline:
        info=inspect(name)
        state=info["State"]
        require(state["Running"],"container stopped before readiness")
        status=state["Health"]["Status"]
        if status=="healthy":
            return info
        require(status!="unhealthy","container healthcheck failed")
        time.sleep(1)
    raise ValueError("container healthcheck timeout")

def probe(name,path,method="GET"):
    code=("import json,sys; from nexus.evidence_api import request; "
          "print(json.dumps(request('http://127.0.0.1:8765',sys.argv[1],sys.argv[2])))")
    return json.loads(docker("exec",name,"python","-c",code,path,method))

def observe(name,expected_digest,expected_count,expected_last,exercise_guard):
    info=wait_healthy(name)
    config=configuration(info)
    validate_configuration(config)
    uid=int(docker("exec",name,"python","-c","import os; print(os.getuid())"))
    require(uid==10001,"actual non-root UID")
    ready=probe(name,"/health")
    require(ready==[200,{"status":"ready","scope":"validated_snapshot_only",
                        "snapshot_sha256":expected_digest}],"snapshot readiness")
    caps=probe(name,"/v1/capabilities")
    require(caps[0]==200 and len(caps[1]["items"])==expected_count,"capability count")
    require(probe(name,"/v1/runs/"+str(expected_last["workflow_run_id"]))==[200,expected_last],"run detail parity")
    if exercise_guard:
        require(probe(name,"/v1/runs",method="POST")[0]==405,"method guard")
    code,metrics=probe(name,"/metrics")
    require(code==200,"metrics response")
    status=metrics["status_counts"]
    require(status.get("405",0)==int(exercise_guard) and set(status)<={"200","405"} and
            status.get("200",0)>=3 and metrics["requests_total"]==sum(status.values()),"request counters")
    return {"container_id":info["Id"],"image_id":info["Image"],"configuration":config,"uid":uid,
            "health":info["State"]["Health"]["Status"],"snapshot_sha256":expected_digest,
            "capability_count":len(caps[1]["items"]),"status_counts":status}

def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_api_container" and r["status"]=="passed" and r["scope"]==SCOPE,"report identity")
    require(re.fullmatch(r"[a-f0-9]{64}",r["snapshot_sha256"]) is not None,"snapshot digest")
    require(type(r["capability_count"]) is int and r["capability_count"]>0,"capability count")
    require(set(r["observed"])=={"first","replacement"},"observation coverage")
    a,b=(r["observed"][k] for k in ("first","replacement"))
    for row,guard in ((a,1),(b,0)):
        validate_configuration(row["configuration"])
        require(row["uid"]==10001 and row["health"]=="healthy","runtime identity")
        require(re.fullmatch(r"[a-f0-9]{64}",row["container_id"]) is not None and
                re.fullmatch(r"sha256:[a-f0-9]{64}",row["image_id"]) is not None,"image/container IDs")
        require(row["snapshot_sha256"]==r["snapshot_sha256"] and row["capability_count"]==r["capability_count"],"snapshot identity")
        status=row["status_counts"]
        require(set(status)<={"200","405"} and all(type(v) is int and v>0 for v in status.values()) and
                status.get("405",0)==guard and status.get("200",0)>=3,"counter reset")
    require(a["container_id"]!=b["container_id"] and a["image_id"]==b["image_id"],"replacement identity")
    require(r["previous_container_removed"] is True,"previous container removal")
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"checks")
    return True

def run(evidence):
    require(not evidence.exists(),"fresh evidence required")
    snapshot,digest=load_snapshot(SNAPSHOT)
    count=len(snapshot["release_index"]["capabilities"])
    last=public_run(snapshot["runs"][-1])
    try:
        start(NAMES[0])
        first=observe(NAMES[0],digest,count,last,True)
        docker("rm","-f",NAMES[0])
        require(first["container_id"] not in docker("ps","-a","--no-trunc","--format","{{.ID}}").splitlines(),"old container retained")
        start(NAMES[1])
        second=observe(NAMES[1],digest,count,last,False)
        report={"schema_version":1,"mode":"synthetic_api_container","status":"passed",
                "run_id":uuid4().hex,"completed_at":utc_now(),"engine":"Docker / isolated Python evidence API",
                "snapshot_sha256":digest,"capability_count":count,"observed":{"first":first,"replacement":second},
                "previous_container_removed":True,"validation":dict.fromkeys(sorted(CHECKS),True),"scope":SCOPE}
        validate_report(report)
    finally:
        for name in NAMES:
            subprocess.run(["docker","rm","-f",name],capture_output=True,timeout=30)
    atomic_json(evidence,report)
    print("NEXUS_API_CONTAINER_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_API_CONTAINER_END")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/api_container.json"))
    a=p.parse_args()
    run(a.evidence)

if __name__=="__main__":
    main()
