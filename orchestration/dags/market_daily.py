"""Disposable Airflow DAG; XCom contains only small manifests."""
import os
from pathlib import Path
from datetime import date, timedelta
import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.models.param import Param
from nexus.etl import plan, transform, export_evidence
from nexus.ingestion import ingest


@dag(dag_id="market_daily", start_date=pendulum.datetime(2024,1,1,tz="UTC"),
     schedule=None, catchup=False, max_active_runs=1,
     default_args={"retries":1,"retry_delay":timedelta(seconds=10)},
     params={"symbol":Param("BTCUSDT",type="string",pattern="^[A-Z0-9]{2,24}$"),
             "source_date":Param("2025-01-02",type="string",format="date")},
     tags=["nexus","bounded","historical"])
def market_daily():
    @task
    def discover():
        p = get_current_context()["params"]
        day = date.fromisoformat(p["source_date"])
        return [{"symbol":s,"source_date":str(d)} for s,d in plan([p["symbol"]],day,day)]

    @task
    def fetch_and_verify(partitions):
        root = Path(os.environ.get("NEXUS_DATA_ROOT","data")).resolve()
        return [ingest(root,p["symbol"],date.fromisoformat(p["source_date"])) for p in partitions]

    @task
    def normalize_and_validate(manifests):
        root = Path(os.environ.get("NEXUS_DATA_ROOT","data")).resolve()
        return [transform(root,m) for m in manifests]

    @task
    def export_metrics(results):
        ctx = get_current_context()
        root = Path(os.environ.get("NEXUS_DATA_ROOT","data")).resolve()
        return export_evidence(results,root/"evidence"/"snapshot.json",
            mode="historical_batch",orchestrator="airflow",run_id=ctx["run_id"])["metrics"]

    export_metrics(normalize_and_validate(fetch_and_verify(discover())))


market_daily()
