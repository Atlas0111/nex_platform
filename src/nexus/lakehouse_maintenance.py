"""One disposable runtime for three synthetic Iceberg maintenance experiments."""
import argparse
import json
from pathlib import Path
import time
import traceback
from uuid import uuid4

from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require
from nexus.remote_lakehouse import session,IMAGE,HADOOP_VERSION,ICEBERG_VERSION,PG_DRIVER
from nexus.lakehouse_pruning import run_pruning,validate_pruning
from nexus.lakehouse_lifecycle import run_lifecycle,validate_lifecycle
from nexus.lakehouse_conflicts import run_conflicts,validate_conflicts


def validate_report(r):
    require(r["schema_version"]==1 and r["status"]=="passed" and r["mode"]=="synthetic_lakehouse_maintenance",
            "maintenance identity")
    require(r["spark_version"]=="3.5.5" and r["hadoop_version"]==HADOOP_VERSION and
            r["iceberg_version"]==ICEBERG_VERSION and r["postgres_driver"]==PG_DRIVER and r["image"]==IMAGE,
            "maintenance runtime")
    validate_pruning(r["pruning"])
    validate_lifecycle(r["lifecycle"])
    validate_conflicts(r["conflicts"])
    return True


def run_phases(phases):
    """Collect every independent lab result, but never publish partial success."""
    results={}
    failures=[]
    for name,fn in phases:
        try:
            result=fn()
        except Exception:
            failures.append(name)
            print("NEXUS_MAINTENANCE_"+name.upper()+"_FAILED",flush=True)
            traceback.print_exc()
        else:
            results[name]=result
            print("NEXUS_MAINTENANCE_"+name.upper()+"_PASSED",json.dumps(result,sort_keys=True),flush=True)
    require(not failures,"maintenance failed phases: "+", ".join(failures))
    return results


def run(evidence):
    import boto3
    from botocore.config import Config
    require(not evidence.exists(),"choose fresh evidence path")
    run_id=uuid4().hex
    client=boto3.client("s3",endpoint_url="http://127.0.0.1:9000",region_name="us-east-1",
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
    spark=session(bucket)
    spark.sparkContext.setLogLevel("WARN")
    try:
        hadoop=spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
        require(hadoop==HADOOP_VERSION,"Hadoop dependency mismatch")
        spark.sql("CREATE NAMESPACE remote.maintenance")
        results=run_phases((
            ("pruning",lambda:run_pruning(spark)),
            ("lifecycle",lambda:run_lifecycle(spark,client,bucket)),
            ("conflicts",lambda:run_conflicts(spark))))
        pruning,lifecycle,conflicts=(results[k] for k in ("pruning","lifecycle","conflicts"))
        report={"schema_version":1,"run_id":run_id,"status":"passed","mode":"synthetic_lakehouse_maintenance",
                "engine":"Iceberg / S3FileIO / JDBC catalog maintenance","completed_at":utc_now(),
                "spark_version":spark.version,"hadoop_version":hadoop,"iceberg_version":ICEBERG_VERSION,
                "postgres_driver":PG_DRIVER,"image":IMAGE,"pruning":pruning,"lifecycle":lifecycle,"conflicts":conflicts,
                "scope":"Three isolated synthetic experiments in a single disposable S3/JDBC/Spark runtime. No historical source rows, latency benchmark, production deletion policy or multi-node stress test."}
        validate_report(report)
        atomic_json(evidence,report)
        print("NEXUS_LAKEHOUSE_MAINTENANCE_BEGIN")
        print(json.dumps(report,sort_keys=True))
        print("NEXUS_LAKEHOUSE_MAINTENANCE_END")
        return report
    finally:
        spark.stop()


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/lakehouse_maintenance.json"))
    run(p.parse_args().evidence)


if __name__=="__main__":
    main()
