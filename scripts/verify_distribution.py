"""Verify an imported source snapshot or a deployed static portal without heavy engines."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import urllib.parse
import urllib.request

from export_release import CONFIG, MANIFEST, MAX_FILE, MAX_TOTAL, allowed, inspect_file

ROOT=Path(__file__).resolve().parents[1]


def require(ok,message):
    if not ok:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def verify_import(root=ROOT):
    """For the initial imported snapshot, verify every file from its unsigned manifest."""
    root=Path(root)
    path=root/MANIFEST
    require(path.is_file() and not path.is_symlink(),"release manifest missing")
    require(path.stat().st_size<=MAX_FILE,"manifest byte budget")
    manifest=json.loads(path.read_text(encoding="utf-8"))
    require(manifest["schema_version"]==1 and manifest["target_version"]=="2.0.0"
            and manifest["stage"]=="candidate" and
            re.fullmatch(r"[a-f0-9]{40}",manifest["source_commit"]) is not None,"manifest identity")
    records=manifest["files"]
    require(isinstance(records,dict) and {"README.md","LICENSE",CONFIG,"frontend/data/snapshot.json"}<=set(records),
            "manifest required files")
    total=0
    for name,record in records.items():
        require(allowed(name),"manifest path rejected: "+name)
        target=root/name
        require(target.is_file() and not any(p.is_symlink() for p in [target,*target.parents] if p!=root.parent),
                "missing or symlinked file: "+name)
        require(target.stat().st_size<=MAX_FILE,"imported file byte budget")
        data=target.read_bytes()
        inspect_file(name,data)
        require(record=={"sha256":sha(data),"bytes":len(data)},"import checksum mismatch: "+name)
        total+=len(data)
        require(total<=MAX_TOTAL,"import byte budget")
    config=json.loads((root/CONFIG).read_text(encoding="utf-8"))
    require(config=={"schema_version":1,"repository":manifest["public_repository"],"original_workflow_links":False},
            "import distribution configuration")
    return {"import_manifest":"passed","source_commit":manifest["source_commit"],"files":len(records),
            "manifest_sha256":sha(path.read_bytes())}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None


def fetch(url,limit):
    opener=urllib.request.build_opener(NoRedirect())
    request=urllib.request.Request(url,headers={"Accept-Encoding":"identity","User-Agent":"NEXUS-release-verifier/2"})
    with opener.open(request,timeout=15) as response:
        require(response.status==200,"deployment HTTP status")
        data=response.read(limit+1)
    require(len(data)<=limit,"deployment response byte budget")
    return data


def deployment_root(url):
    p=urllib.parse.urlsplit(url)
    require(p.scheme=="https" and bool(p.hostname) and not p.username and not p.password
            and not p.query and not p.fragment and p.port in (None,443)
            and p.path in ("","/"),"use the HTTPS root of the public deployment")
    return url.rstrip("/")+"/"


def verify_deployment(url,root=ROOT,download=fetch):
    base=deployment_root(url)
    frontend=Path(root)/"frontend"
    paths=sorted(p.relative_to(frontend).as_posix() for p in frontend.rglob("*") if p.is_file())
    require({"index.html","app.js","style.css","data/snapshot.json","data/distribution.json"}<=set(paths),
            "local portal files missing")
    require(len(paths)<=100,"deployment file budget")
    total=0
    for name in paths:
        local=frontend/name
        require(not local.is_symlink() and allowed("frontend/"+name),"portal path rejected")
        require(local.stat().st_size<=MAX_FILE,"portal byte budget")
        data=local.read_bytes()
        total+=len(data)
        require(total<=MAX_TOTAL,"portal total byte budget")
        # Static assets are immutable expected bytes; do not treat HTTP success
        # or a fallback index page as evidence of a correct deployment.
        remote=download(base+urllib.parse.quote(name,safe="/"),MAX_FILE)
        require(sha(remote)==sha(data),"deployment checksum mismatch: "+name)
    return {"deployment_assets":"passed","url":base,"files":len(paths),"bytes":total,
            "scope":"Exact deployed file parity only; interactive browser verification is separate."}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--imported",action="store_true")
    parser.add_argument("--deployment",help="HTTPS root of the deployed portal")
    args=parser.parse_args()
    require(args.imported or args.deployment,"choose an acceptance check")
    if args.imported:
        print(json.dumps(verify_import(),sort_keys=True))
    if args.deployment:
        print(json.dumps(verify_deployment(args.deployment),sort_keys=True))


if __name__=="__main__":
    main()
