"""Bounded S3-compatible immutable objects and conditional manifest publication."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import time
from uuid import uuid4

from nexus.etl import transform
from nexus.ingestion import ingest, atomic_json, utc_now
from nexus.reliability import require, digest, integer, fixture_fetch, ROW, DAY, SYMBOL

MAX_BYTES=64*1024*1024
IMAGE="docker.io/pgsty/silo:RELEASE.2026-11-12T00-00-00Z@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329"
FLAGS={"historical_roundtrip","immutable_retry","initial_pointer","corrected_generation",
       "stale_writer_blocked","interrupted_publication_preserved","prior_generation_readable",
       "checksum_failure_blocked","pointer_retry_idempotent"}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def encode(obj):
    return json.dumps(obj,sort_keys=True,separators=(",",":")).encode()


def code(exc):
    return str(getattr(exc,"response",{}).get("Error",{}).get("Code",""))


class Conflict(ValueError):
    pass


class Store:
    def __init__(self,client,bucket,prefix):
        self.client,self.bucket,self.prefix=client,bucket,prefix
        require(prefix in ("historical","fixture"),"object namespace")
    def key(self,suffix):
        return self.prefix+"/"+suffix
    def get(self,key):
        obj=self.client.get_object(Bucket=self.bucket,Key=self.key(key))
        body=obj["Body"]
        try:
            require(0<=obj["ContentLength"]<=MAX_BYTES,"remote byte budget")
            data=body.read(MAX_BYTES+1)
            require(len(data)==obj["ContentLength"],"remote length mismatch")
            return data,obj["ETag"]
        finally:
            body.close()
    def immutable(self,data):
        require(0<len(data)<=MAX_BYTES,"object byte budget")
        identity=sha(data)
        key="objects/"+identity
        try:
            self.client.put_object(Bucket=self.bucket,Key=self.key(key),Body=data,IfNoneMatch="*",
                                   Metadata={"sha256":identity})
            created=True
        except Exception as exc:
            if code(exc) not in ("412","PreconditionFailed"):
                raise
            created=False
        self.read(identity)
        return identity,created
    def read(self,identity):
        require(digest(identity),"invalid object digest")
        data,_=self.get("objects/"+identity)
        require(sha(data)==identity,"remote checksum mismatch")
        return data
    def current(self):
        try:
            data,etag=self.get("current.json")
        except Exception as exc:
            if code(exc) in ("404","NoSuchKey","NotFound"):
                return None,None
            raise
        p=json.loads(data)
        require(set(p)=={"manifest_sha256"} and digest(p["manifest_sha256"]),"invalid release pointer")
        return p["manifest_sha256"],etag
    def stage(self,root,bronze,silver):
        objects={}
        for name,rel,expected in (("bronze",bronze["archive_path"],silver["sha256"]),
                                  ("silver",silver["parquet_path"],silver["parquet_sha256"])):
            path=root/rel
            require(0<path.stat().st_size<=MAX_BYTES,"local byte budget")
            data=path.read_bytes()
            require(sha(data)==expected,"local checksum mismatch")
            ident,created=self.immutable(data)
            objects[name]={"sha256":ident,"bytes":len(data),"created":created}
        manifest={k:silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows","duplicates","rejected_rows")}
        manifest["objects"]={k:{x:v[x] for x in ("sha256","bytes")} for k,v in objects.items()}
        identity,_=self.immutable(encode(manifest))
        return identity,objects
    def manifest(self,identity):
        m=json.loads(self.read(identity))
        require(set(m["objects"])=={"bronze","silver"} and m["objects"]["bronze"]["sha256"]==m["sha256"],
                "manifest object identity")
        for obj in m["objects"].values():
            require(len(self.read(obj["sha256"]))==obj["bytes"],"manifest object length")
        return m
    def publish(self,identity,expected_etag):
        # Revalidate all referenced bytes before changing the pointer. The server,
        # not a client-side read/check, enforces compare-and-swap.
        self.manifest(identity)
        data=encode({"manifest_sha256":identity})
        condition={"IfNoneMatch":"*"} if expected_etag is None else {"IfMatch":expected_etag}
        try:
            self.client.put_object(Bucket=self.bucket,Key=self.key("current.json"),Body=data,**condition)
        except Exception as exc:
            if code(exc) not in ("412","PreconditionFailed","409","ConditionalRequestConflict"):
                raise
            current,_=self.current()
            if current==identity:
                return "already_current"
            raise Conflict("stale release pointer") from exc
        require(self.current()[0]==identity,"release pointer verification")
        return "published"


def validate_report(r):
    require(r["schema_version"]==1 and r["status"]=="passed" and r["mode"]=="historical_batch","object storage identity")
    require(r["symbol"]==SYMBOL and r["source_date"]==str(DAY) and digest(r["sha256"]) and digest(r["generation"]),"object source")
    require(integer(r["output_rows"]) and 0<r["output_rows"]<=2_000_000 and
            r["input_rows"]==r["output_rows"]+r["duplicates"] and r["rejected_rows"]==0,"object rows")
    require(r["image"]==IMAGE and digest(r["manifest_sha256"]) and set(r["objects"])=={"bronze","silver"},"object manifest")
    require(r["objects"]["bronze"]["sha256"]==r["sha256"] and
            all(digest(o["sha256"]) and integer(o["bytes"]) and 0<o["bytes"]<=MAX_BYTES and o["created"] is True
                for o in r["objects"].values()),"object accounting")
    require(set(r["validation"])==FLAGS and all(v is True for v in r["validation"].values()),"object checks")
    f=r["fixture"]
    require(f["old_rows"]==f["new_rows"]==1 and digest(f["old_generation"]) and digest(f["new_generation"]) and
            f["old_generation"]!=f["new_generation"] and digest(f["old_manifest"]) and digest(f["new_manifest"]) and
            f["old_manifest"]!=f["new_manifest"] and f["stale_writer_conflicts"]==1 and f["checksum_rejections"]==1,
            "object fixture")
    return True


def fixture(root,store):
    a=ingest(root,SYMBOL,DAY,fixture_fetch(ROW))
    s=transform(root,a)
    old,objects=store.stage(root,a,s)
    require(all(x["created"] for x in objects.values()),"fixture initial upload")
    require(store.publish(old,None)=="published","initial release")
    before,etag=store.current()
    require(before==old,"initial pointer")
    again,objects=store.stage(root,a,s)
    require(again==old and not any(x["created"] for x in objects.values()),"immutable retry")
    b=ingest(root,SYMBOL,DAY,fixture_fetch(ROW.replace("0.01,","0.02,")))
    t=transform(root,b)
    new,_=store.stage(root,b,t)
    require(new!=old and s["generation"]!=t["generation"],"corrected generation")
    # Stop before pointer update, retaining the prepared immutable objects.
    require(store.current()==(old,etag) and store.manifest(old)["generation"]==s["generation"],"interrupted publication")
    require(store.publish(new,etag)=="published","corrected release")
    try:
        store.publish(old,etag)
    except Conflict:
        pass
    else:
        raise ValueError("stale writer was accepted")
    require(store.current()[0]==new and store.publish(new,etag)=="already_current","pointer retry")
    require(store.manifest(old)["generation"]==s["generation"] and store.manifest(new)["generation"]==t["generation"],"generation readability")
    # Isolated damaged candidate: a valid manifest points at bytes under an incorrect digest.
    damaged=store.manifest(new)
    fake=sha(b"expected bytes")
    store.client.put_object(Bucket=store.bucket,Key=store.key("objects/"+fake),Body=b"corrupt",IfNoneMatch="*")
    damaged["objects"]["silver"]={"sha256":fake,"bytes":7}
    bad,_=store.immutable(encode(damaged))
    prior=store.current()
    try:
        store.publish(bad,prior[1])
    except ValueError as exc:
        require(str(exc)=="remote checksum mismatch","unexpected checksum failure")
    else:
        raise ValueError("corrupted candidate published")
    require(store.current()==prior,"checksum failure changed release")
    return {"old_rows":s["output_rows"],"new_rows":t["output_rows"],
            "old_generation":s["generation"],"new_generation":t["generation"],
            "old_manifest":old,"new_manifest":new,"stale_writer_conflicts":1,"checksum_rejections":1}


def run(args):
    import boto3
    from botocore.config import Config
    if args.evidence.exists():
        raise ValueError("choose a fresh evidence path")
    run_id=uuid4().hex
    root=args.root.resolve()/run_id
    root.mkdir(parents=True,exist_ok=False)
    client=boto3.client("s3",endpoint_url="http://127.0.0.1:9000",region_name="us-east-1",
                       aws_access_key_id=os.environ["MINIO_ROOT_USER"],aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
                       config=Config(signature_version="s3v4",s3={"addressing_style":"path"},
                                     connect_timeout=3,read_timeout=30,retries={"max_attempts":1},
                                     request_checksum_calculation="when_required",response_checksum_validation="when_required"))
    deadline=time.monotonic()+60
    while True:
        try:
            client.list_buckets()
            break
        except Exception:
            if time.monotonic()>=deadline:
                raise
            time.sleep(1)
    bucket="nexus-"+run_id
    client.create_bucket(Bucket=bucket)
    f=fixture(root/"fixture",Store(client,bucket,"fixture"))
    local=root/"historical"
    bronze=ingest(local,SYMBOL,DAY)
    silver=transform(local,bronze,max_rows=2_000_000)
    store=Store(client,bucket,"historical")
    ident,objects=store.stage(local,bronze,silver)
    require(store.publish(ident,None)=="published" and store.current()[0]==ident,"historical publish")
    remote=store.manifest(ident)
    require(all(remote[k]==silver[k] for k in ("sha256","generation","input_rows","output_rows")),"historical manifest parity")
    report={"schema_version":1,"status":"passed","mode":"historical_batch","run_id":run_id,
            "engine":"Silo / S3 conditional object publication","completed_at":utc_now(),"image":IMAGE,
            **{k:silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows","duplicates","rejected_rows")},
            "manifest_sha256":ident,"objects":objects,"fixture":f,"validation":dict.fromkeys(sorted(FLAGS),True),
            "scope":"Disposable single-node Silo (maintained MinIO fork) using actual S3 API conditional PUTs and SHA-256 verified round trips. Historical Bronze/Silver bytes are unchanged; correction, stale writer and corruption are isolated synthetic fixtures. Content-addressed objects and one conditional manifest pointer only; no AWS deployment, bucket policy immutability, multi-object atomicity, distributed durability or production SLA."}
    validate_report(report)
    atomic_json(args.evidence,report)
    print("NEXUS_OBJECT_STORAGE_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_OBJECT_STORAGE_END")
    return report


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/object_storage"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/object_storage.json"))
    run(p.parse_args())


if __name__=="__main__":
    main()
