"""Two independent synthetic source adapters and a fail-closed local publication lab."""
import argparse
import csv
from datetime import date,timedelta
import hashlib
import io
import json
from pathlib import Path
import re
import tempfile
from uuid import uuid4
from collections import Counter

from nexus.contracts import parse_id,parse_decimal,EPOCH,INT64_MAX
from nexus.ingestion import atomic_json,atomic_bytes,utc_now
from nexus.reliability import require

ROOT=Path(__file__).resolve().parents[2]
CONTRACT=ROOT/"contracts/multi_source_event.json"
DAY=date(2025,1,2)
SOURCES=("fixture_csv","fixture_jsonl")
MAX_BYTES=65536
MAX_ROWS=100
CSV_FIELDS=("id","symbol","timestamp_ms","price","quantity")
JSON_FIELDS={"event_id","instrument","timestamp_us","price","size"}
CHECKS={"contract","explicit_timestamp_units","exact_decimal_storage","source_identity",
        "duplicate_collapse","row_accounting","parquet_roundtrip","idempotent_generation",
        "conflict_quarantine","invalid_row_quarantine","previous_pointer_preserved"}
SCOPE="Two synthetic source formats with independently scoped event IDs, explicit timestamp units and decimal(38,18) local Parquet. Invalid or conflicting rows reject the entire batch and preserve the previous generation. No external exchange connectivity, streaming ingestion, distributed transaction or production quarantine store."

def contract_bytes():
    raw=CONTRACT.read_bytes()
    c=json.loads(raw)
    require(c["contract_version"]=="1.0.0" and c["primary_key"]==["source","market_type","symbol","event_id"] and
            c["timestamp"]=="UTC epoch microseconds" and c["decimal"]=={"precision":38,"scale":18,"positive":True} and
            c["sources"]=={"fixture_csv":{"format":"csv","timestamp_unit":"milliseconds"},"fixture_jsonl":{"format":"jsonl","timestamp_unit":"microseconds"}},"contract drift")
    return raw

def strict_object(pairs):
    result={}
    for k,v in pairs:
        require(k not in result,"duplicate JSON field")
        result[k]=v
    return result

def normalize(source,raw):
    require(source in SOURCES,"unknown source")
    if source=="fixture_csv":
        require(set(raw)==set(CSV_FIELDS),"CSV row shape")
        ident,symbol,stamp,p,q=(raw[k] for k in CSV_FIELDS)
        require(all(isinstance(v,str) for v in (ident,symbol,stamp,p,q)),"CSV types")
        ts=parse_id(stamp)*1000
    else:
        require(set(raw)==JSON_FIELDS,"JSON row shape")
        ident,symbol,stamp,p,q=(raw[k] for k in ("event_id","instrument","timestamp_us","price","size"))
        require(type(ident) is int and type(stamp) is int and all(isinstance(v,str) for v in (symbol,p,q)),"JSON types")
        ts=parse_id(str(stamp))
        ident=str(ident)
    require(re.fullmatch(r"[A-Z0-9]{2,24}",symbol) is not None and ts<=INT64_MAX,"symbol or timestamp")
    try:
        day=(EPOCH+timedelta(microseconds=ts)).date()
    except OverflowError as exc:
        raise ValueError("timestamp overflow") from exc
    require(day==DAY,"source UTC date")
    return {"source":source,"market_type":"spot","symbol":symbol,"event_id":parse_id(ident),
            "event_time_us":ts,"price":parse_decimal(p),"quantity":parse_decimal(q)}

def records(source,data):
    require(isinstance(data,bytes) and 0<len(data)<=MAX_BYTES,"input byte budget")
    text=data.decode("utf-8")
    if source=="fixture_csv":
        reader=csv.DictReader(io.StringIO(text,newline=""),strict=True)
        require(tuple(reader.fieldnames or ())==CSV_FIELDS,"CSV header")
        yield from reader
    else:
        for line in text.splitlines():
            require(bool(line.strip()),"empty JSONL record")
            obj=json.loads(line,object_pairs_hook=strict_object)
            require(isinstance(obj,dict),"JSON object required")
            yield obj

def collect(inputs):
    require(set(inputs)==set(SOURCES),"source coverage")
    seen={}
    counts={}
    failures=[]
    for source in SOURCES:
        stat={"input":0,"accepted":0,"duplicates":0,"rejected":0}
        counts[source]=stat
        try:
            for raw in records(source,inputs[source]):
                stat["input"]+=1
                require(stat["input"]<=MAX_ROWS,"row budget")
                try:
                    row=normalize(source,raw)
                    key=tuple(row[k] for k in ("source","market_type","symbol","event_id"))
                    if key in seen:
                        require(row==seen[key],"conflicting event key")
                        stat["duplicates"]+=1
                    else:
                        seen[key]=row
                        stat["accepted"]+=1
                except (ValueError,TypeError,KeyError) as exc:
                    stat["rejected"]+=1
                    failures.append({"source":source,"row":stat["input"],
                        "rule":"conflict" if str(exc)=="conflicting event key" else "invalid_row"})
            require(stat["input"]>0,"empty source")
        except (ValueError,UnicodeError,csv.Error,TypeError) as exc:
            failures.append({"source":source,"row":stat["input"],"rule":"invalid_batch"})
    return [seen[k] for k in sorted(seen)],counts,failures

def publish(root,inputs):
    import pyarrow as pa
    import pyarrow.parquet as pq
    root=Path(root)
    contract_hash=hashlib.sha256(contract_bytes()).hexdigest()
    hashes={k:hashlib.sha256(v).hexdigest() for k,v in inputs.items()}
    generation=hashlib.sha256(json.dumps([contract_hash,hashes],sort_keys=True).encode()).hexdigest()
    rows,counts,failures=collect(inputs)
    if failures:
        atomic_json(root/"quarantine"/(generation+".json"),{"generation":generation,"source_hashes":hashes,"failures":failures,"counts":counts})
        raise ValueError("source batch rejected")
    require(all(v["input"]==v["accepted"]+v["duplicates"] and v["rejected"]==0 for v in counts.values()),"row accounting")
    schema=pa.schema([("source",pa.string()),("market_type",pa.string()),("symbol",pa.string()),
        ("event_id",pa.int64()),("event_time_us",pa.int64()),("price",pa.decimal128(38,18)),("quantity",pa.decimal128(38,18))])
    folder=root/"generations"/generation
    folder.mkdir(parents=True,exist_ok=True)
    path=folder/"events.parquet"
    manifest=folder/"manifest.json"
    cached=manifest.exists()
    if not cached:
        with tempfile.TemporaryDirectory(dir=folder) as temp:
            staged=Path(temp)/"events.parquet"
            pq.write_table(pa.Table.from_pylist(rows,schema=schema),staged,compression="zstd")
            observed=pq.read_table(staged)
            require(observed.schema==schema and observed.to_pylist()==rows,"Parquet roundtrip")
            atomic_bytes(path,staged.read_bytes())
    raw=path.read_bytes()
    observed=pq.read_table(path)
    require(observed.schema==schema and observed.to_pylist()==rows,"committed Parquet parity")
    result={"generation":generation,"contract_sha256":contract_hash,"source_hashes":hashes,
            "parquet_sha256":hashlib.sha256(raw).hexdigest(),"counts":counts,"rows":len(rows)}
    if cached:
        require(json.loads(manifest.read_text())==result,"committed manifest mismatch")
    else:
        atomic_json(manifest,result)
    atomic_json(root/"current.json",result)
    return result,cached

def fixture():
    base=(DAY-EPOCH.date()).days*86400000000
    lines=["id,symbol,timestamp_ms,price,quantity"]
    for i in (1,2,2,3):
        lines.append(f"{i},BTCUSDT,{base//1000+i},10.123456789012345678,0.000000000000000001")
    json_rows=[{"event_id":i,"instrument":"BTCUSDT","timestamp_us":base+i*1000,
                "price":"10.123456789012345678","size":"0.000000000000000001"} for i in (1,2,3)]
    return {"fixture_csv":("\n".join(lines)+"\n").encode(),
            "fixture_jsonl":("\n".join(json.dumps(r) for r in json_rows)+"\n").encode()}

def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_source_adapters" and r["status"]=="passed" and r["scope"]==SCOPE,"report identity")
    require(r["source_counts"]=={"fixture_csv":{"input":4,"accepted":3,"duplicates":1,"rejected":0},
           "fixture_jsonl":{"input":3,"accepted":3,"duplicates":0,"rejected":0}},"source accounting")
    require(r["published_rows"]==6 and r["cross_source_shared_ids"]==3 and r["rejected_batches"]==2 and
            r["quarantine_rules"]==["conflict","invalid_row"] and r["pointer_preserved"] is True and r["cache_hit"] is True,"publication evidence")
    require(r["contract_sha256"]==hashlib.sha256(contract_bytes()).hexdigest(),"contract digest")
    for k in ("generation","parquet_sha256"):
        require(re.fullmatch(r"[a-f0-9]{64}",r[k]) is not None,"artifact digest")
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"checks")
    return True

def run(root,evidence):
    import pyarrow.parquet as pq
    require(not evidence.exists() and not (root/"current.json").exists(),"fresh lab required")
    inputs=fixture()
    manifest,cached=publish(root,inputs)
    require(not cached,"fresh publish")
    before=(root/"current.json").read_bytes()
    replay,cached=publish(root,inputs)
    require(cached and replay==manifest and (root/"current.json").read_bytes()==before,"idempotence")
    observed=pq.read_table(root/"generations"/manifest["generation"]/"events.parquet").to_pylist()
    require(len(observed)==6,"published rows")
    a={x["event_id"] for x in observed if x["source"]==SOURCES[0]}
    b={x["event_id"] for x in observed if x["source"]==SOURCES[1]}
    require(a==b=={1,2,3},"source isolation")
    require({x["event_time_us"] for x in observed if x["source"]==SOURCES[0]}==
            {x["event_time_us"] for x in observed if x["source"]==SOURCES[1]},"timestamp parity")
    conflict={**inputs,"fixture_csv":inputs["fixture_csv"].replace(b"10.123456789012345678",b"11.123456789012345678",1)}
    # Append the original first row: same key, conflicting price.
    conflict["fixture_csv"]+=inputs["fixture_csv"].splitlines()[1]+b"\n"
    invalid={**inputs,"fixture_jsonl":inputs["fixture_jsonl"].replace(b'"size": "0.000000000000000001"',b'"size": "0"',1)}
    for bad in (conflict,invalid):
        try:
            publish(root,bad)
        except ValueError as exc:
            require(str(exc)=="source batch rejected","unexpected failure")
        else:
            raise ValueError("invalid batch published")
        require((root/"current.json").read_bytes()==before,"previous pointer changed")
    quarantines=[json.loads(p.read_text()) for p in (root/"quarantine").glob("*.json")]
    rules=sorted(x["rule"] for q in quarantines for x in q["failures"])
    report={"schema_version":1,"mode":"synthetic_source_adapters","status":"passed","run_id":uuid4().hex,
            "completed_at":utc_now(),"engine":"CSV / JSONL / PyArrow source adapters",
            "source_counts":manifest["counts"],"published_rows":len(observed),"cross_source_shared_ids":len(a&b),
            "rejected_batches":len(quarantines),"quarantine_rules":rules,"pointer_preserved":True,"cache_hit":cached,
            **{k:manifest[k] for k in ("generation","contract_sha256","parquet_sha256")},
            "scope":SCOPE,"validation":dict.fromkeys(sorted(CHECKS),True)}
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_SOURCE_ADAPTERS_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_SOURCE_ADAPTERS_END")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/source_adapters"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/source_adapters.json"))
    a=p.parse_args()
    run(a.root,a.evidence)

if __name__=="__main__":
    main()
