"""Scheduler/backfill experiments; isolated publication records and real ETL."""
from datetime import timedelta
from pathlib import Path
import hashlib
import json
import os
import shutil

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.operators.python import get_current_context

from nexus.etl import transform
from nexus.ingestion import ingest, atomic_json, utc_now
from nexus.reliability import ROW
from nexus.orchestration_practice import canonical_digest, sha_file, stable_fixture_fetch

def make(dag_id, historical):
    @dag(dag_id=dag_id, start_date=pendulum.datetime(2025,1,2,tz="UTC"),
         schedule="@daily" if historical else None, catchup=False, max_active_runs=1,
         default_args={"end_date":pendulum.datetime(2025,1,3,tz="UTC")} if historical else {},
         tags=["nexus","orchestration"])
    def pipeline():
        @task
        def prepare():
            ctx=get_current_context()
            scenario="historical" if historical else ctx["dag_run"].conf["scenario"]
            day=ctx["logical_date"].date() if historical else pendulum.date(2025,1,2)
            root=Path(os.environ["NEXUS_ORCHESTRATION_ROOT"]).resolve()
            data=root/("historical" if historical else "synthetic")
            source=ingest(data,"BTCUSDT",day) if historical else ingest(data,"BTCUSDT",day,stable_fixture_fetch("BTCUSDT",day,ROW))
            m=transform(data,source)
            p=data/m["parquet_path"]
            if scenario=="quality_failure":
                # Corrupt an isolated copy, never the committed generation.
                p=root/"bad-candidate.parquet"
                shutil.copyfile(data/m["parquet_path"],p)
                with p.open("ab") as f:
                    f.write(b"controlled corruption")
            return {"scenario":scenario,"day":str(day),"path":str(p),
                    "source_sha256":m["sha256"],"generation":m["generation"],
                    "parquet_sha256":m["parquet_sha256"],"rows":m["output_rows"],"cache_hit":m["cache_hit"]}
        @task(retries=2,retry_delay=timedelta(seconds=4),retry_exponential_backoff=True,
              max_retry_delay=timedelta(seconds=30))
        def quality_gate(candidate):
            ctx=get_current_context()
            ti=ctx["ti"]
            root=Path(os.environ["NEXUS_ORCHESTRATION_ROOT"])
            attempt=root/"attempts"/(hashlib.sha256(ctx["run_id"].encode()).hexdigest()+".json")
            events=json.loads(attempt.read_text()) if attempt.exists() else []
            event={"attempt":ti.try_number,"started_at":utc_now()}
            if candidate["scenario"]=="retry" and ti.try_number<3:
                event.update(outcome="retry",ended_at=utc_now())
                atomic_json(attempt,events+[event])
                raise AirflowException("NEXUS controlled transient failure")
            if sha_file(Path(candidate["path"]))!=candidate["parquet_sha256"]:
                event.update(outcome="rejected",ended_at=utc_now())
                atomic_json(attempt,events+[event])
                raise AirflowFailException("NEXUS quality gate: candidate checksum mismatch")
            count,canonical=canonical_digest(Path(candidate["path"]))
            if count!=candidate["rows"]:
                raise AirflowFailException("NEXUS quality gate: row accounting")
            event.update(outcome="validated",ended_at=utc_now())
            atomic_json(attempt,events+[event])
            print("NEXUS candidate validated",candidate["day"],count,canonical)
            return {**candidate,"canonical_sha256":canonical}
        @task
        def publish_partition(candidate):
            root=Path(os.environ["NEXUS_ORCHESTRATION_ROOT"])
            namespace="historical" if historical else "synthetic"
            record={k:candidate[k] for k in ("day","source_sha256","generation","parquet_sha256","rows","canonical_sha256")}
            atomic_json(root/"published"/namespace/(candidate["day"]+".json"),record)
            print("NEXUS publication committed",candidate["day"])
        publish_partition(quality_gate(prepare()))
    return pipeline()

daily=make("nexus_practice_daily",True)
faults=make("nexus_practice_faults",False)
