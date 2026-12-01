"""Evidence-backed local metadata catalog and conservative Silver contract evolution."""
import argparse
import json
from pathlib import Path
import re

ROOT=Path(__file__).resolve().parents[2]
SCOPE="Derived metadata catalog from verified OpenLineage events and declared local policy. Steward labels and retention are design declarations, not organizational assignments or enforced IAM, retention or compliance controls."


def require(ok,message):
    if not ok:
        raise ValueError(message)


def read_contract(path):
    return json.loads(Path(path).read_text())


def validate_contract(c):
    require(set(c)=={"version","dataset","primary_key","fields","timestamp_unit","timezone"},
            "contract fields")
    require(re.fullmatch(r"\d+\.\d+\.\d+",c["version"]) is not None and c["dataset"]=="silver.parquet",
            "contract identity")
    require(c["timestamp_unit"]=="microseconds" and c["timezone"]=="UTC","contract time semantics")
    require(isinstance(c["fields"],list) and bool(c["fields"]),"schema fields")
    fields={}
    for f in c["fields"]:
        require(set(f)=={"name","type","nullable"} and isinstance(f["name"],str) and f["name"]
                and isinstance(f["type"],str) and f["type"] and type(f["nullable"]) is bool
                and f["name"] not in fields,"invalid field")
        fields[f["name"]]=f
    keys=c["primary_key"]
    require(isinstance(keys,list) and bool(keys) and len(keys)==len(set(keys)) and
            all(k in fields and fields[k]["nullable"] is False for k in keys),"primary key contract")
    return fields


def compatibility(old,new):
    """Strict consumer compatibility policy: only appended nullable fields are allowed.

    This deliberately rejects type widening and reordering, not a universal schema
    registry compatibility definition. It validates declarations, not a migration.
    """
    a,b=validate_contract(old),validate_contract(new)
    reasons=[]
    if old["dataset"]!=new["dataset"] or old["primary_key"]!=new["primary_key"]:
        reasons.append("identity_or_key_changed")
    if list(b)[:len(a)]!=list(a):
        reasons.append("existing_field_order_or_presence_changed")
    for k,v in a.items():
        if k in b:
            if v["type"]!=b[k]["type"]:
                reasons.append("type_changed:"+k)
            if v["nullable"]!=b[k]["nullable"]:
                reasons.append("nullability_changed:"+k)
    for k in b.keys()-a.keys():
        if b[k]["nullable"] is not True:
            reasons.append("required_field_added:"+k)
    if old!=new and tuple(map(int,new["version"].split(".")))<=tuple(map(int,old["version"].split("."))):
        reasons.append("version_not_incremented")
    return sorted(reasons)


def build_catalog(snapshot,contract,policy):
    validate_contract(contract)
    require(policy["schema_version"]==1 and set(policy["classification"])==
            {"source_data","derived_data","publication_metadata"},"catalog policy")
    obs=snapshot["observability_runs"][-1]
    require(obs["status"]=="passed" and obs["mode"]=="historical_batch","catalog evidence")
    require(obs["profile"]["schema_fields"]==[[f["name"],f["type"]] for f in contract["fields"]],
            "observed schema differs from contract")
    require(all(obs["profile"]["null_counts"][f["name"]]==0 for f in contract["fields"] if not f["nullable"]),
            "observed required fields contain nulls")
    require(obs["profile"]["checks"]["unique_key"] is True and obs["profile"]["distinct_keys"]==obs["profile"]["rows"],
            "catalog source key evidence")
    require(contract["primary_key"]==["venue","market_type","symbol","agg_trade_id"],"canonical primary key")
    by_name={}
    for p in policy["datasets"]:
        require(set(p)=={"name","layer","classification","steward","retention","publication"} and
                all(isinstance(v,str) and v for v in p.values()) and p["name"] not in by_name,"dataset policy")
        require(p["classification"] in policy["classification"],"dataset classification")
        expected="validated_metadata_only" if p["classification"]=="publication_metadata" else "metadata_only"
        require(p["publication"]==expected,"raw payload publication forbidden")
        by_name[p["name"]]=p
    edges=obs["lineage"]["edges"]
    require(bool(edges) and len({(e["input"],e["job"],e["output"]) for e in edges})==len(edges),"catalog edges")
    observed={v for e in edges for v in (e["input"],e["output"])}
    require(observed==set(by_name),"dataset registry coverage")
    upstream={k:[] for k in by_name}
    downstream={k:[] for k in by_name}
    for e in edges:
        require(e["input"]!=e["output"],"self lineage")
        upstream[e["output"]].append(e["input"])
        downstream[e["input"]].append(e["output"])
    visiting,done=set(),set()
    def visit(k):
        require(k not in visiting,"lineage cycle")
        if k in done:
            return
        visiting.add(k)
        for y in downstream[k]:
            visit(y)
        visiting.remove(k)
        done.add(k)
    for k in by_name:
        visit(k)
    return {"schema_version":1,"source_run_id":obs["run_id"],"source_workflow_run_id":obs["workflow_run_id"],
            "source_sha256":obs["sha256"],"source_generation":obs["generation"],
            "contract_version":contract["version"],"schema_sha256":obs["profile"]["schema_sha256"],
            "datasets":[{**p,"upstream":sorted(upstream[k]),"downstream":sorted(downstream[k]),
                         "observed_rows":obs["profile"]["rows"] if k=="silver.parquet" else None}
                        for k,p in by_name.items()],
            "edges":edges,"scope":SCOPE}


def validate_catalog(snapshot):
    contract=read_contract(ROOT/"contracts/silver_schema_v1.json")
    policy=read_contract(ROOT/"contracts/catalog_policy.json")
    expected=build_catalog(snapshot,contract,policy)
    require(snapshot["governance_catalog"]==expected,"public metadata catalog differs from verified evidence and policy")
    return expected


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--proposed",type=Path)
    p.add_argument("--snapshot",type=Path,default=ROOT/"frontend/data/snapshot.json")
    a=p.parse_args()
    if a.proposed:
        old=read_contract(ROOT/"contracts/silver_schema_v1.json")
        reasons=compatibility(old,read_contract(a.proposed))
        print(json.dumps({"compatible":not reasons,"reasons":reasons},sort_keys=True))
        if reasons:
            raise SystemExit(1)
    else:
        catalog=validate_catalog(read_contract(a.snapshot))
        print(json.dumps({"catalog":"passed","datasets":len(catalog["datasets"]),"observed_edges":len(catalog["edges"])},sort_keys=True))


if __name__=="__main__":
    main()
