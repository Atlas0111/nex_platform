"""Fail-closed quality gate for independent module reports and integrated execution."""
import argparse
import copy
from datetime import date, datetime
import hashlib
import io
import json
import math
from pathlib import Path
import re
import tempfile
import time
from unittest.mock import patch
from uuid import uuid4
from zipfile import ZipFile

from nexus.etl import plan, transform
from nexus.ingestion import archive_name, ingest, atomic_json, utc_now

MODULES = {"spark":"spark_runs","stream":"stream_runs","warehouse":"warehouse_runs","iceberg":"iceberg_runs"}
PREFIX = "https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/"
QUALITY = {"sha256_verified","schema","utc_date","positive_decimal","trade_id_order","unique_key","row_accounting","parquet_row_count"}
WAREHOUSE = {"fact_count_unique_quantity_notional","gold_full_metric_parity","invalid_stage_blocked",
             "idempotent_partition_replace","incremental_gold_parity"}
ICEBERG = {"initial_snapshot_parity","schema_evolution","partition_evolution","append_parity",
           "time_travel","metadata_merge","rollback","rewrite_parity","prior_snapshots_readable"}


def require(condition, rule):
    if not condition:
        raise ValueError(rule)


def integer(n):
    return type(n) is int and n >= 0


def digest(s):
    return isinstance(s,str) and re.fullmatch(r"[a-f0-9]{64}",s) is not None


def flags(obj, keys):
    return set(obj)==keys and all(v is True for v in obj.values())


def parity(p):
    return p["status"]=="passed" and p["spark_only"]==p["reference_only"]==0


def validate_reports(silver, reports):
    """Validate reported independent engine checks; not a direct cross-engine row join."""
    checks=[]
    def check(rule, condition):
        require(condition,rule)
        checks.append({"rule":rule,"status":"passed"})
    n=silver["output_rows"]
    check("silver_accounting", all(integer(silver[k]) for k in ("input_rows","output_rows","duplicates","rejected_rows"))
          and n>0 and silver["input_rows"]==n+silver["duplicates"] and silver["rejected_rows"]==0)
    check("silver_contract", digest(silver["sha256"]) and digest(silver["generation"])
          and set(silver["quality_rules"])==QUALITY)
    check("required_engines",set(reports)==set(MODULES))
    for name,r in reports.items():
        check(name+"_source_identity",r["schema_version"]==1 and r["status"]=="passed"
              and r["mode"]==("historical_replay" if name=="stream" else "historical_batch")
              and all(r[k]==silver[k] for k in ("symbol","source_date","sha256")))
    s=reports["spark"]
    check("spark_exact_parity",parity(s["parity"]) and all(s[k]==silver[k] for k in
          ("input_rows","output_rows","duplicates","rejected_rows")))
    w=reports["warehouse"]
    check("warehouse_exact_gold",w["input_rows"]==w["fact_rows"]==n and w["daily_rows"]==1
          and 1<=w["minute_rows"]<=1440 and flags(w["validation"],WAREHOUSE))
    for phase in ("initial_results","incremental_results"):
        rs=w["dbt"][phase]
        check("dbt_"+phase,len(rs)==16 and len({r["name"] for r in rs})==16
              and sum(r["kind"]=="model" and r["status"]=="success" for r in rs)==4
              and sum(r["kind"]=="test" and r["status"]=="pass" for r in rs)==12)
    check("warehouse_benchmark_parity",w["benchmark"]["result_match"] is True)
    i=reports["iceberg"]
    check("iceberg_exact_parity",i["input_rows"]==i["output_rows"]==n
          and i["initial_rows"]+i["appended_rows"]==n and parity(i["parity"])
          and flags(i["validation"],ICEBERG))
    refs=i["snapshot_refs"]
    ancestry={x["snapshot_id"]:x["parent_id"] for x in i["snapshots"]}
    check("iceberg_snapshot_lineage",len(ancestry)==4 and ancestry=={
        refs["initial"]:None,refs["appended"]:refs["initial"],
        refs["merged"]:refs["appended"],refs["compacted"]:refs["appended"]}
        and refs["rolled_back_to"]==refs["appended"])
    check("iceberg_file_accounting",all(sum(x["rows"] for x in i["compaction"][stage])==n
          for stage in ("before","after")) and
          sum(x["failed_data_files_count"] for x in i["compaction"]["procedure_results"])==0)
    k=reports["stream"]
    check("stream_sample_accounting",0<k["messages_published"]<=n and k["late_events_dropped"]==1
          and k["messages_published"]==k["accepted_events"]+k["late_events_dropped"]
          and k["batch_parity"] is True)
    check("stream_checkpoint_recovery",all(k["recovery"][v] is True for v in
          ("checkpoint_resume","same_query_id","sink_parity_after_restart"))
          and k["recovery"]["replayed_batch_attempts"]>=1)
    offsets={}
    for p in k["phases"]:
        producer=p["producer"]
        for partition,v in producer["offsets"].items():
            offsets[partition]=offsets.get(partition,0)+v["count"]
        require(offsets==p["offsets"] and producer["messages"]==p["consumer"]["input_rows"]
                and producer["messages"]==sum(v["count"] for v in producer["offsets"].values()),
                "stream_phase_offsets")
    check("stream_offsets",len(k["phases"])==3 and sum(offsets.values())==k["messages_published"]
          and len({x["consumer"]["query_id"] for x in k["phases"]})==1
          and any(x["batch_id"]==k["recovery"]["failed_batch_id"] and x["replay_attempts"]>=1
                  for x in k["sink_ledger"]))
    return checks


def validate_public(snapshot):
    require(snapshot["schema_version"]==1,"public_schema_version")
    require(snapshot["metrics"]["pipeline_success_rate"] is None,"no invented success rate")
    runs=snapshot["runs"]
    by_id={r["run_id"]:r for r in runs}
    require(len(by_id)==len(runs),"unique public run ids")
    for r in runs:
        require(r["status"]=="passed" and r["mode"] in ("historical_batch","historical_replay","synthetic_cdc","synthetic_cdc_downstream","synthetic_lakehouse_maintenance","synthetic_flink_event_time","synthetic_flink_recovery","synthetic_flink_kafka","synthetic_terraform_lifecycle","synthetic_partition_recovery","synthetic_targeted_compaction","synthetic_snapshot_recovery","synthetic_evidence_api","synthetic_source_adapters","synthetic_api_container","synthetic_control_acceptance"),"public run status/mode")
        require(integer(r["workflow_run_id"]) and r["workflow_url"]==PREFIX+str(r["workflow_run_id"])
                and re.fullmatch("[a-f0-9]{40}",r["source_commit"]) is not None,"public provenance")
        require(datetime.fromisoformat(r["completed_at"]).tzinfo is not None,"public timestamp")
    for m in snapshot["modules"]:
        require(m["status"] in ("passed","not_run","failed"),"module status")
        if m["status"]=="passed":
            require(m["run_id"] in by_id,"module evidence reference")
    silver=next(r for r in runs if r.get("orchestrator")=="airflow")["partitions"][0]
    reports={k:snapshot[v][-1] for k,v in MODULES.items()}
    for r in reports.values():
        require(r["run_id"] in by_id and r["workflow_run_id"]==by_id[r["run_id"]]["workflow_run_id"]
                and r["source_commit"]==by_id[r["run_id"]]["source_commit"],"module provenance")
    checks=validate_reports(silver,reports)
    for r in snapshot.get("reliability_runs",[]):
        require(r["run_id"] in by_id and r["workflow_run_id"]==by_id[r["run_id"]]["workflow_run_id"]
                and r["source_commit"]==by_id[r["run_id"]]["source_commit"],"integrated provenance")
        require(r["mode"]=="historical_batch" and r["status"]=="passed"
                and all(r[k]==silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows")),
                "integrated source identity")
        require({x["rule"] for x in r["checks"]}=={x["rule"] for x in checks}
                and len(r["checks"])==len(checks) and all(x["status"]=="passed" for x in r["checks"]),
                "integrated checks")
        require(set(r["faults"])==FAULTS and all(v is True for v in r["faults"].values()),"integrated faults")
        require(set(r["task_seconds"])=={"silver","spark","stream","warehouse","iceberg","fault_lab"}
                and all(isinstance(v,(int,float)) and math.isfinite(v) and v>=0 for v in r["task_seconds"].values()),
                "integrated task timing")
        require(len(r["engines"])==4 and {x["name"] for x in r["engines"]}==set(MODULES)
                and all(x["status"]=="passed" for x in r["engines"]),"integrated engines")
    for r in snapshot.get("backfill_runs",[]):
        from nexus.backfill_lab import validate_backfill_report
        require(r["run_id"] in by_id and r["workflow_run_id"]==by_id[r["run_id"]]["workflow_run_id"]
                and r["source_commit"]==by_id[r["run_id"]]["source_commit"]
                and r["workflow_url"]==by_id[r["run_id"]]["workflow_url"],"backfill provenance")
        require(r["mode"]=="historical_batch","backfill historical evidence")
        validate_backfill_report(r)
        first=r["partitions"][0]
        require(all(first[k]==silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows")),
                "backfill baseline identity")
        fixture=r["correction_fixture"]
        require(fixture["mode"]=="offline_fixture" and fixture["run_id"]!=r["run_id"],"backfill isolated fixture")
        validate_backfill_report(fixture)
    cdc_ids=set()
    for r in snapshot.get("cdc_runs",[]):
        from nexus.cdc_lab import validate_report
        require(r["run_id"] not in cdc_ids and r["run_id"] in by_id and
                r["workflow_run_id"]==by_id[r["run_id"]]["workflow_run_id"] and
                r["source_commit"]==by_id[r["run_id"]]["source_commit"] and
                r["workflow_url"]==by_id[r["run_id"]]["workflow_url"] and
                by_id[r["run_id"]]["mode"]=="synthetic_cdc","CDC public provenance")
        validate_report(r)
        cdc_ids.add(r["run_id"])
    require(cdc_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_cdc"},"CDC public report coverage")
    downstream_ids=set()
    for r in snapshot.get("cdc_downstream_runs",[]):
        from nexus.cdc_downstream import validate_report
        require(r["run_id"] not in downstream_ids and r["run_id"] in by_id and
                r["workflow_run_id"]==by_id[r["run_id"]]["workflow_run_id"] and
                r["source_commit"]==by_id[r["run_id"]]["source_commit"] and
                r["workflow_url"]==by_id[r["run_id"]]["workflow_url"] and
                by_id[r["run_id"]]["mode"]=="synthetic_cdc_downstream","CDC downstream provenance")
        validate_report(r)
        downstream_ids.add(r["run_id"])
    require(downstream_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_cdc_downstream"},
            "CDC downstream report coverage")
    seen_observability=set()
    for r in snapshot.get("observability_runs",[]):
        from nexus.observability import validate_report
        require(r["run_id"] not in seen_observability and r["run_id"] in by_id and
                r["workflow_run_id"]==by_id[r["run_id"]]["workflow_run_id"] and
                r["source_commit"]==by_id[r["run_id"]]["source_commit"] and
                r["workflow_url"]==by_id[r["run_id"]]["workflow_url"],"observability provenance")
        require(r["mode"]==by_id[r["run_id"]]["mode"]=="historical_batch","observability mode")
        require(all(r[k]==silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows")),
                "observability baseline identity")
        validate_report(r)
        seen_observability.add(r["run_id"])
    seen_storage=set()
    for r in snapshot.get("storage_benchmark_runs",[]):
        from nexus.storage_benchmark import validate_report
        require(r["run_id"] not in seen_storage and r["run_id"] in by_id and
                r["workflow_run_id"]==by_id[r["run_id"]]["workflow_run_id"] and
                r["source_commit"]==by_id[r["run_id"]]["source_commit"] and
                r["workflow_url"]==by_id[r["run_id"]]["workflow_url"],"storage benchmark provenance")
        require(r["mode"]==by_id[r["run_id"]]["mode"]=="historical_batch","storage benchmark mode")
        require(all(r[k]==silver[k] for k in ("symbol","source_date","sha256","generation","input_rows"))
                and r["source_rows"]==silver["output_rows"],"storage benchmark baseline")
        validate_report(r)
        seen_storage.add(r["run_id"])
    seen_objects=set()
    for r in snapshot.get("object_storage_runs",[]):
        from nexus.object_storage import validate_report
        require(r["run_id"] not in seen_objects and r["run_id"] in by_id and
                r["workflow_run_id"]==by_id[r["run_id"]]["workflow_run_id"] and
                r["source_commit"]==by_id[r["run_id"]]["source_commit"] and
                r["workflow_url"]==by_id[r["run_id"]]["workflow_url"],"object storage provenance")
        require(r["mode"]==by_id[r["run_id"]]["mode"]=="historical_batch","object storage mode")
        require(all(r[k]==silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows")),
                "object storage baseline")
        validate_report(r)
        seen_objects.add(r["run_id"])
    seen_remote=set()
    for r in snapshot.get("remote_lakehouse_runs",[]):
        from nexus.remote_lakehouse import validate_report
        require(r["run_id"] not in seen_remote and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "remote lakehouse provenance")
        require(all(r[k]==silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows")),
                "remote lakehouse baseline")
        validate_report(r)
        seen_remote.add(r["run_id"])
    maintenance_ids=set()
    for r in snapshot.get("lakehouse_maintenance_runs",[]):
        from nexus.lakehouse_maintenance import validate_report
        require(r["run_id"] not in maintenance_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "maintenance provenance")
        validate_report(r)
        maintenance_ids.add(r["run_id"])
    require(maintenance_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_lakehouse_maintenance"},
            "maintenance report coverage")
    seen_serving=set()
    for r in snapshot.get("trino_serving_runs",[]):
        from nexus.trino_serving import validate_report
        require(r["run_id"] not in seen_serving and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Trino serving provenance")
        require(all(r[k]==silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows")),
                "Trino serving baseline")
        validate_report(r)
        seen_serving.add(r["run_id"])
    flink_ids=set()
    for r in snapshot.get("flink_event_time_runs",[]):
        from nexus.flink_event_time import validate_report
        require(r["run_id"] not in flink_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Flink event-time provenance")
        validate_report(r)
        flink_ids.add(r["run_id"])
    require(flink_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_flink_event_time"},
            "Flink event-time report coverage")
    recovery_ids=set()
    for r in snapshot.get("flink_recovery_runs",[]):
        from nexus.flink_recovery import validate_report
        require(r["run_id"] not in recovery_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Flink recovery provenance")
        validate_report(r)
        recovery_ids.add(r["run_id"])
    require(recovery_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_flink_recovery"},
            "Flink recovery report coverage")
    kafka_ids=set()
    for r in snapshot.get("flink_kafka_runs",[]):
        from nexus.flink_kafka import validate_report
        require(r["run_id"] not in kafka_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Flink Kafka provenance")
        validate_report(r)
        kafka_ids.add(r["run_id"])
    require(kafka_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_flink_kafka"},
            "Flink Kafka report coverage")
    terraform_ids=set()
    for r in snapshot.get("terraform_lifecycle_runs",[]):
        from nexus.terraform_lab import validate_report
        require(r["run_id"] not in terraform_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Terraform provenance")
        validate_report(r)
        terraform_ids.add(r["run_id"])
    require(terraform_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_terraform_lifecycle"},
            "Terraform report coverage")
    recovery_ids=set()
    for r in snapshot.get("partition_recovery_runs",[]):
        from nexus.partition_recovery import validate_report
        require(r["run_id"] not in recovery_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Partition recovery provenance")
        validate_report(r)
        recovery_ids.add(r["run_id"])
    require(recovery_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_partition_recovery"},
            "Partition recovery report coverage")
    compaction_ids=set()
    for r in snapshot.get("targeted_compaction_runs",[]):
        from nexus.targeted_compaction import validate_report
        require(r["run_id"] not in compaction_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Targeted compaction provenance")
        validate_report(r)
        compaction_ids.add(r["run_id"])
    require(compaction_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_targeted_compaction"},
            "Targeted compaction report coverage")
    snapshot_recovery_ids=set()
    for r in snapshot.get("snapshot_recovery_runs",[]):
        from nexus.snapshot_recovery import validate_report
        require(r["run_id"] not in snapshot_recovery_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Snapshot recovery provenance")
        validate_report(r)
        snapshot_recovery_ids.add(r["run_id"])
    require(snapshot_recovery_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_snapshot_recovery"},
            "Snapshot recovery report coverage")
    evidence_api_ids=set()
    for r in snapshot.get("evidence_api_runs",[]):
        from nexus.evidence_api import validate_report
        require(r["run_id"] not in evidence_api_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Evidence API provenance")
        validate_report(r)
        evidence_api_ids.add(r["run_id"])
    require(evidence_api_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_evidence_api"},
            "Evidence API report coverage")
    source_adapter_ids=set()
    for r in snapshot.get("source_adapters_runs",[]):
        from nexus.source_adapters import validate_report
        require(r["run_id"] not in source_adapter_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Source adapters provenance")
        validate_report(r)
        source_adapter_ids.add(r["run_id"])
    require(source_adapter_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_source_adapters"},
            "Source adapters report coverage")
    api_container_ids=set()
    for r in snapshot.get("api_container_runs",[]):
        from nexus.container_lab import validate_report
        require(r["run_id"] not in api_container_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "API container provenance")
        validate_report(r)
        api_container_ids.add(r["run_id"])
    require(api_container_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_api_container"},
            "API container report coverage")
    control_acceptance_ids=set()
    for r in snapshot.get("control_acceptance_runs",[]):
        from nexus.control_acceptance import validate_report
        require(r["run_id"] not in control_acceptance_ids and r["run_id"] in by_id and
                all(r[k]==by_id[r["run_id"]][k] for k in ("workflow_run_id","workflow_url","source_commit","mode","status","completed_at")),
                "Control acceptance provenance")
        validate_report(r)
        control_acceptance_ids.add(r["run_id"])
    require(control_acceptance_ids=={r["run_id"] for r in runs if r["mode"]=="synthetic_control_acceptance"},
            "Control acceptance report coverage")
    from nexus.governance import validate_catalog
    from nexus.release_index import validate_index
    validate_catalog(snapshot)
    validate_index(snapshot)
    from nexus.release_receipts import validate_receipts, validate_distribution
    validate_receipts(snapshot)
    validate_distribution()
    from nexus.supplemental import validate_registry
    validate_registry(snapshot)
    return checks


def publish(silver,reports,faults,steps,output,run_id):
    checks=validate_reports(silver,reports)
    require(set(faults)==FAULTS and all(v is True for v in faults.values()),"fault lab failed")
    require(set(steps)=={"silver","spark","stream","warehouse","iceberg","fault_lab"}
            and all(isinstance(v,(int,float)) and math.isfinite(v) and v>=0 for v in steps.values()),
            "task timing accounting")
    result={"schema_version":1,"run_id":run_id,"mode":"historical_batch","status":"passed",
            "engine":"Airflow integrated reliability","completed_at":utc_now(),
            "symbol":silver["symbol"],"source_date":silver["source_date"],"sha256":silver["sha256"],
            "generation":silver["generation"],"input_rows":silver["input_rows"],"output_rows":silver["output_rows"],
            "checks":checks,"faults":faults,"task_seconds":steps,
            "engines":[{"name":k,"run_id":v["run_id"],"mode":v["mode"],"status":v["status"],
                        "rows":v.get("output_rows",v.get("fact_rows",v.get("messages_published")))}
                       for k,v in reports.items()],
            "scope":"One historical symbol/day, sequential Airflow tasks reuse verified Silver on local disk. Engine-specific parity reports checked against common source identity; streaming is a bounded sample. Fault scenarios use isolated synthetic archives. Not a distributed transaction or production SLA."}
    atomic_json(output,result)
    return result


FAULTS={"three_identical_reruns","exact_duplicate_collapse","corrected_generation",
        "conflicting_duplicate_blocked","missing_archive_blocked","corrupt_archive_blocked",
        "interrupted_pointer_recovered","cached_parquet_corruption_blocked","backfill_bounds"}
DAY=date(2025,1,2)
SYMBOL="BTCUSDT"
ROW="1,100.123456789012345678,0.01,10,11,1735776000000000,true,true\n"


def fixture_fetch(rows, corrupt=False):
    name=archive_name(SYMBOL,DAY)
    buf=io.BytesIO()
    with ZipFile(buf,"w") as z:
        z.writestr(name.removesuffix(".zip")+".csv",rows)
    raw=buf.getvalue()
    checksum=hashlib.sha256(raw).hexdigest()
    def fetch(url,limit):
        if url.endswith(".CHECKSUM"):
            return f"{checksum}  {name}\n".encode()
        return raw+b"corruption" if corrupt else raw
    return fetch


def expect_failure(fn,exc,match):
    try:
        fn()
    except exc as err:
        require(match in str(err),"unexpected fault: "+str(err))
    else:
        raise ValueError("fault was not rejected: "+match)


def fault_lab():
    from urllib.error import HTTPError
    out={}
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        m=ingest(root,SYMBOL,DAY,fixture_fetch(ROW+ROW))
        a=transform(root,m)
        b,c=transform(root,m),transform(root,m)
        require(b["cache_hit"] and c["cache_hit"] and
                len({v["generation"] for v in (a,b,c)})==1 and
                len({v["parquet_sha256"] for v in (a,b,c)})==1,"rerun changed")
        out["three_identical_reruns"]=True
        require((a["input_rows"],a["output_rows"],a["duplicates"])==(2,1,1),"duplicate accounting")
        out["exact_duplicate_collapse"]=True
        pointer=next(root.rglob("current.json"))
        new=ingest(root,SYMBOL,DAY,fixture_fetch(ROW.replace("0.01,","0.02,")))
        updated=transform(root,new)
        require(updated["generation"]!=a["generation"] and (root/a["parquet_path"]).is_file(),"corrected generation")
        out["corrected_generation"]=True
        prior=pointer.read_bytes()
        bad=ingest(root,SYMBOL,DAY,fixture_fetch(ROW+ROW.replace("0.01,","0.03,")))
        expect_failure(lambda:transform(root,bad),ValueError,"conflicting")
        require(pointer.read_bytes()==prior,"conflict changed pointer")
        out["conflicting_duplicate_blocked"]=True
        def missing(url,limit):
            raise HTTPError(url,404,"not found",None,None)
        expect_failure(lambda:ingest(root,SYMBOL,DAY,missing),HTTPError,"404")
        require(pointer.read_bytes()==prior,"missing changed pointer")
        out["missing_archive_blocked"]=True
        expect_failure(lambda:ingest(root,SYMBOL,DAY,fixture_fetch(ROW.replace("0.01,","0.04,"),True)),ValueError,"checksum")
        require(pointer.read_bytes()==prior,"corruption changed pointer")
        out["corrupt_archive_blocked"]=True
        next_m=ingest(root,SYMBOL,DAY,fixture_fetch(ROW.replace("0.01,","0.05,")))
        def interrupted(path,data):
            if Path(path).name=="current.json":
                raise OSError("injected pointer failure")
            atomic_json(path,data)
        with patch("nexus.etl.atomic_json",side_effect=interrupted):
            expect_failure(lambda:transform(root,next_m),OSError,"injected pointer failure")
        require(pointer.read_bytes()==prior,"interruption changed pointer")
        recovered=transform(root,next_m)
        require(recovered["cache_hit"] and json.loads(pointer.read_text())["generation"]==recovered["generation"],
                "committed generation did not recover")
        out["interrupted_pointer_recovered"]=True
        before=pointer.read_bytes()
        with (root/recovered["parquet_path"]).open("ab") as f:
            f.write(b"corruption")
        # A damaged footer may fail in PyArrow before hash verification; both fail closed.
        try:
            transform(root,next_m)
        except (ValueError,OSError):
            pass
        else:
            raise ValueError("corrupted cached parquet accepted")
        require(pointer.read_bytes()==before,"corrupt cache changed pointer")
        out["cached_parquet_corruption_blocked"]=True
        require(len(plan(["BTCUSDT","ETHUSDT"],DAY,date(2025,1,3)))==4,"backfill plan")
        expect_failure(lambda:plan(["BTCUSDT","ETHUSDT"],DAY,date(2025,1,5)),ValueError,"capped")
        out["backfill_bounds"]=True
    return out


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--snapshot",type=Path,default=Path("frontend/data/snapshot.json"))
    a=p.parse_args()
    checks=validate_public(json.loads(a.snapshot.read_text()))
    print(json.dumps({"public_release_gate":"passed","checks":checks},sort_keys=True))


if __name__=="__main__":
    main()
