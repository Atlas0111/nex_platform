"""Export a reviewed, history-free source candidate and verify its byte manifest.

No repo creation, git pushes, publication or signing. Historical dates and
provenance remain intact. Only the portal distribution config is transformed.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import tempfile
import zipfile

ROOT=Path(__file__).resolve().parents[1]
MAX_FILE=1024*1024
MAX_TOTAL=16*1024*1024
MANIFEST="release-manifest.json"
CONFIG="frontend/data/distribution.json"
# Keep the exact original milestone notes in private development; publish
# six thematic guides containing their reproduction sections instead.
ARCHIVED_DOCS={
    "docs/CI_POLICY.md",
    "docs/DEVELOPMENT_HISTORY.md",
    "docs/RELEASE.md",
    "docs/SYSTEM_DESIGN.md",
    "docs/V0.2_ETL.md",
    "docs/V0.3_SPARK.md",
    "docs/V0.4_STREAMING.md",
    "docs/V0.5_WAREHOUSE.md",
    "docs/V0.6_ICEBERG.md",
    "docs/V0.7_RELIABILITY.md",
    "docs/V1.1_BACKFILL.md",
    "docs/V1.2.1_CDC_DOWNSTREAM.md",
    "docs/V1.2_CDC.md",
    "docs/V1.3_OBSERVABILITY.md",
    "docs/V1.4_PERFORMANCE.md",
    "docs/V1.5_OBJECT_STORAGE.md",
    "docs/V1.6_GOVERNANCE.md",
    "docs/V2.0_DISTRIBUTION.md",
    "docs/V2.0_RELEASE_CANDIDATE.md",
    "docs/V2.1_CONFLICTS.md",
    "docs/V2.1_LIFECYCLE.md",
    "docs/V2.1_PRUNING.md",
    "docs/V2.1_REMOTE_LAKEHOUSE.md",
    "docs/V2.2_TRINO_SERVING.md",
    "docs/V2.3_FLINK_EVENT_TIME.md",
    "docs/V2.3_FLINK_KAFKA.md",
    "docs/V2.3_FLINK_RECOVERY.md",
    "docs/V2.4_TERRAFORM.md",
    "docs/V3.1_PARTITION_RECOVERY.md",
    "docs/V3.2_TARGETED_COMPACTION.md",
    "docs/V3.3_SNAPSHOT_RECOVERY.md",
    "docs/V4.1_EVIDENCE_API.md",
    "docs/V4.2_SOURCE_ADAPTERS.md",
    "docs/V4.3_CONTAINER_DEPLOYMENT.md",
    "docs/V5.1_CONTROL_PLAN.md",
    "docs/V5.2_CONTROL_PLANE.md",
    "docs/V5.3_CONTROL_POLICY.md",
    "docs/V5.4_CONTROL_AUDIT.md",
    "docs/V5.5_RELEASE_ACCEPTANCE.md",
    "docs/V5.6_RELEASE_UPGRADE.md",
    "docs/V5.7_DISTRIBUTION_REHEARSAL.md",
}
EXCLUDED={"AGENTS.md"}|ARCHIVED_DOCS
ROOT_FILES={"README.md","LICENSE",".gitignore"}
DIRECTORIES={"src","tests","scripts","docs","contracts","frontend","orchestration","warehouse","infra"}
EXTENSIONS={".py",".json",".md",".sql",".yml",".yaml",".html",".js",".css"}
SECRET=re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----|gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{50,}|AKIA[A-Z0-9]{16}")


def require(ok,message):
    if not ok:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def dump(obj):
    return (json.dumps(obj,indent=2,sort_keys=True)+"\n").encode("utf-8")


def allowed(path):
    p=PurePosixPath(path)
    if p.is_absolute() or str(p)!=path or "\\" in path or ".." in p.parts or not p.parts:
        return False
    if path in ROOT_FILES or re.fullmatch(r"requirements-[a-z-]+\.txt",path):
        return True
    if any(x.startswith(".") for x in p.parts[1:]):
        return False
    if len(p.parts)==3 and p.parts[:2]==(".github","workflows"):
        return p.suffix in (".yml",".yaml")
    if path in {"frontend/data/supplemental/orchestration/"+n+".png" for n in ("graph","gantt","task-log")}:
        return True
    if path=="frontend/assets/og-preview.svg":
        return True
    if p.parts[:2]==("infra","api"):
        return path=="infra/api/Dockerfile"
    if p.parts[:2]==("infra","terraform"):
        return path=="infra/terraform/main.tf"
    if p.parts[:2]==("src","flink"):
        return path=="src/flink/pom.xml" or (p.parts[:5]==("src","flink","src","main","java") and p.suffix==".java")
    return len(p.parts)>1 and p.parts[0] in DIRECTORIES and p.suffix in EXTENSIONS


def inspect_file(path,data):
    require(allowed(path),"unapproved release path: "+path)
    require(len(data)<=MAX_FILE,"release file exceeds limit: "+path)
    if path.endswith(".png"):
        import struct,zlib
        require(data.startswith(b"\x89PNG\r\n\x1a\n"),"invalid PNG signature")
        pos=8
        chunks=[]
        while pos<len(data):
            require(pos+12<=len(data),"truncated PNG")
            n,kind=struct.unpack(">I4s",data[pos:pos+8])
            end=pos+12+n
            require(end<=len(data),"truncated PNG chunk")
            body=data[pos+8:pos+8+n]
            require(zlib.crc32(kind+body)&0xffffffff==struct.unpack(">I",data[end-4:end])[0],"PNG checksum")
            require(kind in (b"IHDR",b"IDAT",b"IEND",b"sRGB",b"gAMA",b"pHYs",b"cHRM",b"PLTE",b"tRNS"),"unexpected PNG metadata")
            if kind==b"IHDR":
                require(n==13 and all(0<v<=2000 for v in struct.unpack(">II",body[:8])),"PNG dimensions")
            chunks.append(kind)
            pos=end
        require(chunks[0]==b"IHDR" and chunks[-1]==b"IEND" and b"IDAT" in chunks,"PNG chunk coverage")
        return
    require(b"\0" not in data and not SECRET.search(data),"possible secret or binary: "+path)
    data.decode("utf-8")


def git(*args):
    return subprocess.check_output(["git","-C",str(ROOT),*args])


def source_files(commit):
    require(re.fullmatch(r"[0-9a-f]{40}",commit) is not None,"invalid commit")
    records=git("ls-tree","-r","-z",commit).split(b"\0")
    files={}
    for rec in records:
        if not rec:
            continue
        meta,raw=rec.split(b"\t",1)
        mode,kind,oid=meta.decode("ascii").split()
        path=raw.decode("utf-8")
        if path in EXCLUDED:
            continue
        require(mode in ("100644","100755") and kind=="blob","not a regular tracked file: "+path)
        data=git("cat-file","blob",oid)
        inspect_file(path,data)
        files[path]=data
    require(ROOT_FILES|{CONFIG,"frontend/data/snapshot.json"}<=set(files),"release required files")
    require(sum(map(len,files.values()))<=MAX_TOTAL,"release total exceeds limit")
    return files


def version_of(files):
    snapshot=json.loads(files["frontend/data/snapshot.json"])
    version=snapshot["release_index"]["target_version"]
    require(isinstance(version,str) and re.fullmatch(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)",version)
            is not None,"invalid release version")
    return version


def export(files,commit,repository,output):
    require(re.fullmatch(r"[A-Za-z0-9-]+/[A-Za-z0-9_.-]+",repository) is not None
            and repository.rsplit("/",1)[1] not in (".",".."),"repository owner/name required")
    require(re.fullmatch(r"[a-f0-9]{40}",commit) is not None,"invalid commit")
    files=dict(files)
    require(ROOT_FILES|{CONFIG,"frontend/data/snapshot.json"}<=set(files),"release required files")
    for path,data in files.items():
        inspect_file(path,data)
    require(sum(map(len,files.values()))<=MAX_TOTAL,"release total exceeds limit")
    files[CONFIG]=dump({"schema_version":1,"repository":"https://github.com/"+repository,"original_workflow_links":False})
    manifest={"schema_version":1,"target_version":version_of(files),"stage":"candidate","source_commit":commit,
              "public_repository":"https://github.com/"+repository,
              "transformed_files":[CONFIG],"excluded_development_files":sorted(EXCLUDED),
              "files":{p:{"sha256":sha(v),"bytes":len(v)} for p,v in sorted(files.items())},
              "scope":"Unsigned source snapshot; no Git history or raw datasets. Historical report dates are unchanged."}
    output=Path(output)
    require(not output.exists(),"choose a fresh output path")
    output.parent.mkdir(parents=True,exist_ok=True)
    with zipfile.ZipFile(output,"x",compression=zipfile.ZIP_DEFLATED,compresslevel=6) as z:
        for path,data in sorted({**files,MANIFEST:dump(manifest)}.items()):
            info=zipfile.ZipInfo(path)
            # Fixed archive metadata for reproducible bytes, not a claim about
            # original creation, commit or execution dates.
            info.compress_type=zipfile.ZIP_DEFLATED
            info.external_attr=0o100644<<16
            z.writestr(info,data)
    return manifest


def verify_bundle(path,validate_code=False):
    with zipfile.ZipFile(path) as z:
        names=z.namelist()
        require(len(names)==len(set(names)) and MANIFEST in names,"invalid archive entries")
        require(all(n==MANIFEST or allowed(n) for n in names),"unapproved archive entry")
        require(all(i.file_size<=MAX_FILE and not i.is_dir() for i in z.infolist())
                and sum(i.file_size for i in z.infolist())<=MAX_TOTAL+MAX_FILE,"archive limits")
        m=json.loads(z.read(MANIFEST))
        require(m["schema_version"]==1 and m["target_version"]==version_of({"frontend/data/snapshot.json":z.read("frontend/data/snapshot.json")}) and m["stage"]=="candidate"
                and re.fullmatch(r"[a-f0-9]{40}",m["source_commit"]) is not None,"archive identity")
        require(set(m["files"])==set(names)-{MANIFEST},"archive manifest coverage")
        for p,rec in m["files"].items():
            data=z.read(p)
            inspect_file(p,data)
            require(rec=={"bytes":len(data),"sha256":sha(data)},"archive checksum mismatch: "+p)
        config=json.loads(z.read(CONFIG))
        require(config=={"schema_version":1,"repository":m["public_repository"],"original_workflow_links":False},
                "archive distribution configuration")
        if validate_code:
            # Only use this for our own reviewed source archive; verification of
            # an untrusted archive must not execute its contents.
            with tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp)
                for p in m["files"]:
                    target=root/p
                    target.parent.mkdir(parents=True,exist_ok=True)
                    target.write_bytes(z.read(p))
                subprocess.run([sys.executable,"-m","nexus.reliability"],cwd=root,
                               env={**os.environ,"PYTHONPATH":str(root/"src")},check=True)
    return m


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--repository",help="Destination public repository owner/name")
    p.add_argument("--output",type=Path)
    p.add_argument("--verify",type=Path,help="Verify existing bundle without executing bundled code")
    a=p.parse_args()
    if a.verify:
        m=verify_bundle(a.verify)
    else:
        require(a.repository is not None,"--repository required")
        commit=git("rev-parse","HEAD").decode().strip()
        files=source_files(commit)
        output=a.output or ROOT/"data"/f"nexus-v{version_of(files)}-candidate.zip"
        m=export(files,commit,a.repository,output)
        verify_bundle(output,validate_code=True)
        print("Bundle SHA-256:",sha(output.read_bytes()))
    print(json.dumps({"stage":m["stage"],"version":m["target_version"],"source_commit":m["source_commit"],"files":len(m["files"])},sort_keys=True))


if __name__=="__main__":
    main()
