"""Loopback-only, read-only API over validated public execution evidence."""
import argparse
from collections import Counter
from contextlib import contextmanager
from copy import deepcopy
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import re
import tempfile
from threading import Thread
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen, Request
from uuid import uuid4

from nexus.ingestion import atomic_json, utc_now
from nexus.reliability import require, validate_public

ROOT=Path(__file__).resolve().parents[2]
SNAPSHOT=ROOT/"frontend/data/snapshot.json"
MAX_BYTES=1024*1024
MAX_LIMIT=50
FIELDS=("run_id","mode","status","workflow_run_id","workflow_url","source_commit","completed_at")
CHECKS={"validated_startup","readiness","capability_parity","pagination","run_detail",
        "unknown_run","bad_parameter","read_only","telemetry","tampered_snapshot_rejected"}
SCOPE="Disposable loopback HTTP API serving allowlisted metadata from a validated static evidence snapshot. Observed request counters are process-local synthetic test traffic, not pipeline success rate, production uptime, or a deployed service."

def load_snapshot(path):
    with Path(path).open("rb") as source:
        raw=source.read(MAX_BYTES+1)
    require(len(raw)<=MAX_BYTES,"snapshot byte budget")
    snapshot=json.loads(raw)
    validate_public(snapshot)
    return snapshot,hashlib.sha256(raw).hexdigest()

def public_run(row):
    return {key:row[key] for key in FIELDS}

def page_params(query):
    require(len(query)<=128,"query budget")
    values=parse_qs(query,keep_blank_values=True,strict_parsing=True,max_num_fields=2)
    require(set(values)<= {"limit","offset"} and all(len(v)==1 and re.fullmatch(r"[0-9]{1,6}",v[0]) for v in values.values()),"invalid page parameters")
    limit=int(values.get("limit",["20"])[0])
    offset=int(values.get("offset",["0"])[0])
    require(1<=limit<=MAX_LIMIT,"limit out of range")
    return limit,offset

class Evidence:
    def __init__(self,snapshot,digest):
        self.runs=tuple(public_run(row) for row in snapshot["runs"])
        self.capabilities=deepcopy(snapshot["release_index"]["capabilities"])
        self.by_workflow={str(row["workflow_run_id"]):row for row in self.runs}
        require(len(self.by_workflow)==len(self.runs),"duplicate workflow identity")
        self.digest=digest
        self.version=snapshot["release_index"]["target_version"]
        self.codes=Counter()

    def route(self,path):
        if len(path)>512:
            return 400,{"error":"invalid_request"}
        try:
            url=urlsplit(path)
            require(not url.scheme and not url.netloc and not url.fragment,"relative path only")
            if url.path=="/v1/runs":
                limit,offset=page_params(url.query)
                return 200,{"total":len(self.runs),"limit":limit,"offset":offset,"items":list(self.runs[offset:offset+limit])}
            require(not url.query,"unexpected query")
            if url.path=="/health":
                return 200,{"status":"ready","scope":"validated_snapshot_only","snapshot_sha256":self.digest}
            if url.path=="/v1/capabilities":
                return 200,{"target_version":self.version,"items":self.capabilities}
            if url.path=="/metrics":
                return 200,{"scope":"completed_requests_before_this_response","requests_total":sum(self.codes.values()),"status_counts":dict(sorted(self.codes.items()))}
            match=re.fullmatch(r"/v1/runs/([0-9]{1,20})",url.path)
            if match and match[1] in self.by_workflow:
                return 200,self.by_workflow[match[1]]
            return 404,{"error":"not_found"}
        except ValueError:
            return 400,{"error":"invalid_request"}

class LoopbackServer(HTTPServer):
    def get_request(self):
        connection,address=super().get_request()
        connection.settimeout(3)
        return connection,address

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):
        # Request paths and client headers are deliberately not logged.
        pass

    def respond(self,code,body):
        payload=json.dumps(body,separators=(",",":"),sort_keys=True,allow_nan=False).encode()
        if len(payload)>MAX_BYTES:
            code,payload=500,b'{"error":"response_budget"}'
        self.send_response(code)
        self.send_header("Content-Type","application/json; charset=utf-8")
        self.send_header("Content-Length",str(len(payload)))
        self.send_header("Cache-Control","no-store")
        self.send_header("X-Content-Type-Options","nosniff")
        self.end_headers()
        if self.command!="HEAD":
            self.wfile.write(payload)
        self.server.evidence.codes[str(code)]+=1

    def do_GET(self):
        self.respond(*self.server.evidence.route(self.path))

    def reject(self):
        self.respond(405,{"error":"method_not_allowed"})

    do_POST=do_PUT=do_PATCH=do_DELETE=do_HEAD=do_OPTIONS=reject

def make_server(path=SNAPSHOT,port=0):
    snapshot,digest=load_snapshot(path)
    evidence=Evidence(snapshot,digest)
    server=LoopbackServer(("127.0.0.1",port),Handler)
    server.evidence=evidence
    return server

@contextmanager
def running(server):
    thread=Thread(target=server.serve_forever,kwargs={"poll_interval":0.05},daemon=True)
    thread.start()
    try:
        yield "http://127.0.0.1:"+str(server.server_address[1])
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        require(not thread.is_alive(),"server shutdown")

def request(base,path,method="GET"):
    try:
        response=urlopen(Request(base+path,method=method),timeout=5)
    except HTTPError as error:
        response=error
    with response:
        data=response.read(MAX_BYTES+1)
        require(len(data)<=MAX_BYTES,"client byte budget")
        require(response.headers.get_content_type()=="application/json","JSON response")
        require(response.headers.get("Cache-Control")=="no-store","cache policy")
        return response.code,json.loads(data)

def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_evidence_api" and r["status"]=="passed","report identity")
    require(r["scope"]==SCOPE and re.fullmatch(r"[a-f0-9]{64}",r["snapshot_sha256"]),"snapshot digest and scope")
    require(re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+",r["target_version"]),"target version")
    require(type(r["capability_count"]) is int and type(r["run_count"]) is int and 1<=r["capability_count"]<=r["run_count"],"evidence counts")
    require(r["status_counts"]=={"200":5,"400":1,"404":1,"405":1} and r["requests_total"]==8,"observed request accounting")
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"validation checks")
    return True

def run(path,evidence_path):
    require(not evidence_path.exists(),"fresh evidence required")
    snapshot,digest=load_snapshot(path)
    tampered=deepcopy(snapshot)
    tampered["schema_version"]=999
    with tempfile.TemporaryDirectory() as temp:
        invalid=Path(temp)/"invalid.json"
        invalid.write_text(json.dumps(tampered))
        try:
            rejected=make_server(invalid)
        except ValueError:
            pass
        else:
            rejected.server_close()
            raise ValueError("tampered snapshot accepted")
    expected=[public_run(row) for row in snapshot["runs"]]
    caps=snapshot["release_index"]["capabilities"]
    version=snapshot["release_index"]["target_version"]
    with running(make_server(path)) as base:
        require(request(base,"/health")== (200,{"status":"ready","scope":"validated_snapshot_only","snapshot_sha256":digest}),"readiness")
        require(request(base,"/v1/capabilities")== (200,{"target_version":version,"items":caps}),"capability parity")
        require(request(base,"/v1/runs?limit=1&offset=0")== (200,{"total":len(expected),"limit":1,"offset":0,"items":expected[:1]}),"first page")
        require(request(base,"/v1/runs?limit=2&offset=1")== (200,{"total":len(expected),"limit":2,"offset":1,"items":expected[1:3]}),"second page")
        require(request(base,"/v1/runs/"+str(expected[-1]["workflow_run_id"]))==(200,expected[-1]),"run detail")
        require(request(base,"/v1/runs/0")[0]==404,"unknown run")
        require(request(base,"/v1/runs?limit=51")[0]==400,"limit guard")
        require(request(base,"/v1/runs",method="POST")[0]==405,"read only")
        code,metrics=request(base,"/metrics")
        require(code==200 and metrics["scope"]=="completed_requests_before_this_response","telemetry")
    report={"schema_version":1,"mode":"synthetic_evidence_api","status":"passed","run_id":uuid4().hex,
            "completed_at":utc_now(),"engine":"Python loopback HTTP evidence API",
            "snapshot_sha256":digest,"target_version":version,"capability_count":len(caps),"run_count":len(expected),
            "requests_total":metrics["requests_total"],"status_counts":metrics["status_counts"],
            "scope":SCOPE,"validation":dict.fromkeys(sorted(CHECKS),True)}
    validate_report(report)
    atomic_json(evidence_path,report)
    print("NEXUS_EVIDENCE_API_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_EVIDENCE_API_END")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("phase",choices=("serve","verify"))
    p.add_argument("--snapshot",type=Path,default=SNAPSHOT)
    p.add_argument("--port",type=int,default=8765)
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/evidence_api.json"))
    a=p.parse_args()
    if a.phase=="verify":
        run(a.snapshot,a.evidence)
    else:
        require(1024<=a.port<=65535,"nonprivileged port required")
        with make_server(a.snapshot,a.port) as server:
            print("Validated evidence API: http://127.0.0.1:"+str(a.port),flush=True)
            server.serve_forever()

if __name__=="__main__":
    main()
