"""Sequential Airflow integration lab; separate environments isolate dependency sets."""
from datetime import date, timedelta
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

import pendulum
from airflow.decorators import dag, task
from nexus.etl import transform
from nexus.ingestion import ingest
from nexus.reliability import fault_lab, publish, validate_public

DAY=date(2025,1,2)
SYMBOL="BTCUSDT"


def root():
    return Path(os.environ["NEXUS_INTEGRATED_ROOT"]).resolve()


@dag(dag_id="integrated_reliability",start_date=pendulum.datetime(2024,1,1,tz="UTC"),
     schedule=None,catchup=False,max_active_runs=1,default_args={"retries":0},
     tags=["nexus","historical","reliability"])
def integrated_reliability():
    @task
    def silver():
        started=time.perf_counter()
        r=root()
        if (r/"evidence"/"integrated.json").exists():
            raise ValueError("use a fresh integrated root")
        result=transform(r,ingest(r,SYMBOL,DAY))
        return {"manifest":result,"seconds":round(time.perf_counter()-started,6)}

    @task
    def engine(name, previous):
        started=time.perf_counter()
        r=root()
        venv=Path(os.environ["NEXUS_VENV_WAREHOUSE" if name=="warehouse" else "NEXUS_VENV_SPARK"]).resolve()
        module={"spark":"spark_batch","stream":"streaming","warehouse":"warehouse","iceberg":"iceberg_lab"}[name]
        output=r/"evidence"/(name+".json")
        if output.exists():
            raise ValueError("stale engine report")
        env={**os.environ,"PATH":str(venv/"bin")+os.pathsep+os.environ["PATH"],
             "SPARK_LOCAL_IP":"127.0.0.1"}
        subprocess.run([str(venv/"bin/python"),"-m","nexus."+module,"--symbol",SYMBOL,
                        "--date",str(DAY),"--root",str(r),"--evidence",str(output)],
                       env=env,check=True,timeout=720)
        report=json.loads(output.read_text())
        if report["status"]!="passed":
            raise ValueError("engine did not pass")
        return {"name":name,"seconds":round(time.perf_counter()-started,6)}

    @task
    def faults(previous):
        started=time.perf_counter()
        return {"results":fault_lab(),"seconds":round(time.perf_counter()-started,6)}

    @task
    def release_gate(s,sp,st,w,i,f):
        r=root()
        reports={k:json.loads((r/"evidence"/(k+".json")).read_text())
                 for k in ("spark","stream","warehouse","iceberg")}
        validate_public(json.loads(Path(os.environ["NEXUS_PUBLIC_SNAPSHOT"]).read_text()))
        steps={"silver":s["seconds"],"fault_lab":f["seconds"],
               **{x["name"]:x["seconds"] for x in (sp,st,w,i)}}
        report=publish(s["manifest"],reports,f["results"],steps,r/"evidence"/"integrated.json",uuid4().hex)
        print("NEXUS_RELIABILITY_EVIDENCE_BEGIN")
        print(json.dumps(report,sort_keys=True))
        print("NEXUS_RELIABILITY_EVIDENCE_END")
        return report["run_id"]

    s=silver()
    sp=engine.override(task_id="spark_batch")("spark",s)
    st=engine.override(task_id="kafka_stream")("stream",sp)
    w=engine.override(task_id="warehouse_dbt")("warehouse",st)
    i=engine.override(task_id="iceberg_lakehouse")("iceberg",w)
    f=faults(i)
    release_gate(s,sp,st,w,i,f)


integrated_reliability()
