"""Modeled capacity from existing measured storage, with a retrieved AWS public price."""
import argparse
from decimal import Decimal,localcontext
import hashlib
import json
from pathlib import Path
from urllib.request import urlopen

from nexus.ingestion import utc_now
from nexus.supplemental import ROOT,require,sha,write_report

PRICE_URL="https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-1/index.json"
GIB=2**30
TARGET_FILE_BYTES=128*2**20
SCALES=(10,100,1000)

def price_from_catalog(raw):
    data=json.loads(raw)
    matches=[]
    candidates=[]
    for sku,p in data["products"].items():
        a=p["attributes"]
        if p.get("productFamily")!="Storage" or a.get("usagetype") not in {"TimedStorage-ByteHrs","USE1-TimedStorage-ByteHrs"}:
            continue
        if a.get("regionCode","us-east-1")!="us-east-1" or a.get("location")!="US East (N. Virginia)":
            continue
        for term in data["terms"]["OnDemand"].get(sku,{}).values():
            for dim in term["priceDimensions"].values():
                candidates.append({"sku":sku,"usage":a["usagetype"],"unit":dim["unit"],"begin":dim["beginRange"],"end":dim["endRange"],"usd":dim["pricePerUnit"].get("USD"),"storage_class":a.get("storageClass"),"volume_type":a.get("volumeType")})
                if (Decimal(dim["beginRange"])==0 and dim["unit"]=="GB-Mo"
                        and Decimal(dim["pricePerUnit"].get("USD","0"))>0
                        and dim["endRange"]!="Inf" and Decimal(dim["endRange"])==51200):
                    matches.append({"sku":sku,"rate_code":dim["rateCode"],"usage_type":a["usagetype"],
                        "unit":dim["unit"],"begin_range":dim["beginRange"],"end_range":dim["endRange"],
                        "usd_per_gib_month":dim["pricePerUnit"]["USD"],"effective_date":term["effectiveDate"],
                        "catalog_version":data["version"],"catalog_publication_date":data["publicationDate"]})
    require(len(matches)==1,"ambiguous or missing S3 Standard first-tier price: "+json.dumps(candidates,sort_keys=True))
    p=matches[0]
    require(Decimal(p["usd_per_gib_month"])>0 and Decimal(p["end_range"])>0,"invalid storage price")
    return {**p,"region":"us-east-1","source_url":PRICE_URL,"source_sha256":hashlib.sha256(raw).hexdigest(),
            "retrieved_at":utc_now(),"billing_unit_bytes":GIB}

def retrieve_price():
    with urlopen(PRICE_URL,timeout=60) as response:
        raw=response.read(64*1024*1024+1)
    require(len(raw)<=64*1024*1024,"price catalog byte budget")
    return price_from_catalog(raw)

def observed(snapshot):
    o=snapshot["object_storage_runs"][-1]
    i=snapshot["iceberg_runs"][-1]
    w=snapshot["warehouse_runs"][-1]
    out=[]
    for name,x in o["objects"].items():
        out.append({"layer":name,"bytes":x["bytes"],"files":1,"count_kind":"objects","source_run_id":o["run_id"],"workflow_run_id":o["workflow_run_id"]})
    for phase in ("before","after"):
        rows=i["compaction"][phase]
        out.append({"layer":"iceberg_"+phase,"bytes":sum(x["bytes"] for x in rows),"files":sum(x["files"] for x in rows),
                    "count_kind":"data_files","source_run_id":i["run_id"],"workflow_run_id":i["workflow_run_id"]})
    for x in w["storage"]:
        out.append({"layer":"clickhouse_"+x["table"],"bytes":x["bytes"],"files":x["parts"],"count_kind":"parts",
                    "source_run_id":w["run_id"],"workflow_run_id":w["workflow_run_id"]})
    require(all(x["bytes"]>0 and x["files"]>0 for x in out),"missing observed sizes")
    return out

def calculate(baselines,price):
    out=[]
    with localcontext() as ctx:
        ctx.prec=40
        rate=Decimal(price["usd_per_gib_month"])
        for scale in SCALES:
            for x in baselines:
                size=x["bytes"]*scale
                gib=Decimal(size)/GIB
                require(gib<=Decimal(price["end_range"]),"model exceeds retrieved pricing tier")
                row={"scale":scale,"layer":x["layer"],"modeled_bytes":size,"replicated_layout_count":x["files"]*scale,
                     "s3_equivalent_usd_month":format(gib*rate,".12f"),
                     "count_kind":x["count_kind"]}
                if x["count_kind"]=="data_files":
                    row["packing_lower_bound"]=(size+TARGET_FILE_BYTES-1)//TARGET_FILE_BYTES
                out.append(row)
    return out

def run(out):
    path=ROOT/"frontend/data/snapshot.json"
    snapshot=json.loads(path.read_text())
    base=observed(snapshot)
    price=retrieve_price()
    rows=calculate(base,price)
    write_report(out,"capacity",{"mode":"modeled","snapshot_sha256":sha(path),"observed_baselines":base,
        "price":price,"target_file_bytes":TARGET_FILE_BYTES,"scales":list(SCALES),"scenarios":rows,
        "formulas":{"bytes":"observed bytes * scale","replicated_layout":"observed count * scale",
                    "packing_lower_bound":"ceil(modeled bytes / target_file_bytes)",
                    "s3_equivalent_usd_month":"modeled bytes / 2^30 * first-tier USD per GiB-month"},
        "assumptions":["Independent scenarios, not additive; layers and compaction states overlap.",
                       "One full month of S3 Standard retention; constant compression and object sizes under replicated layout.",
                       "Packing lower bound ignores partition boundaries, skew, metadata and snapshot retention.",
                       "ClickHouse parts and bytes are local measurements; S3-equivalent cost is illustrative, not warehouse hosting cost.",
                       "Excludes requests, transfer, retrieval, compute, replication, catalog, taxes and discounts."],
        "validation":{"source_hash":True,"formulas":True,"price_source":True},
        "scope":"Modeled only. Use measured source reports as inputs; no cloud resources or billing records."})

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--out",type=Path,default=Path("data/supplemental/capacity"))
    run(p.parse_args().out)
if __name__=="__main__":
    main()
