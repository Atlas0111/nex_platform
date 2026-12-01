"""Bounded direct S3A Spark reads and Iceberg S3FileIO writes with a JDBC catalog."""
import argparse
import json
import os
from pathlib import Path
import time
from uuid import uuid4

from nexus.etl import transform
from nexus.ingestion import ingest, atomic_json, utc_now
from nexus.object_storage import Store, IMAGE, MAX_BYTES
from nexus.reliability import require, digest, integer, DAY, SYMBOL
from nexus.iceberg_lab import ICEBERG_VERSION, PACKAGE

HADOOP_VERSION="3.3.4"
PG_DRIVER="42.7.5"
TABLE="remote.market.agg_trades"
MAX_ROWS=2_000_000
FLAGS={"verified_source_manifest","direct_s3a_read","initial_snapshot_parity",
       "appended_snapshot_parity","time_travel_parity","catalog_reload",
       "remote_data_files","remote_metadata_files","rollback_parity","final_restore_parity"}
PARITY={"s3a","initial","append","time_travel","reload","rollback","restored"}


def session(bucket):
    from pyspark.sql import SparkSession
    packages=",".join((PACKAGE,f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
                       f"org.apache.hadoop:hadoop-aws:{HADOOP_VERSION}",
                       f"org.postgresql:postgresql:{PG_DRIVER}"))
    prefix="spark.sql.catalog.remote"
    config={
        "spark.jars.packages":packages,
        "spark.sql.extensions":"org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        prefix:"org.apache.iceberg.spark.SparkCatalog",
        prefix+".type":"jdbc",
        prefix+".uri":"jdbc:postgresql://127.0.0.1:5432/nexus",
        prefix+".jdbc.user":"nexus",
        prefix+".jdbc.password":os.environ["NEXUS_PG_PASSWORD"],
        prefix+".warehouse":f"s3://{bucket}/warehouse",
        prefix+".io-impl":"org.apache.iceberg.aws.s3.S3FileIO",
        prefix+".s3.endpoint":"http://127.0.0.1:9000",
        prefix+".s3.path-style-access":"true",
        prefix+".client.region":"us-east-1",
        prefix+".cache-enabled":"false",
        "spark.hadoop.fs.s3a.endpoint":"http://127.0.0.1:9000",
        "spark.hadoop.fs.s3a.connection.ssl.enabled":"false",
        "spark.hadoop.fs.s3a.path.style.access":"true",
        "spark.hadoop.fs.s3a.aws.credentials.provider":"com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
        "spark.hadoop.fs.s3a.impl":"org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.sql.session.timeZone":"UTC","spark.sql.ansi.enabled":"true",
        "spark.sql.shuffle.partitions":"4","spark.sql.adaptive.enabled":"false",
        "spark.ui.enabled":"false","spark.driver.memory":"3g",
        "spark.redaction.regex":"(?i)secret|password|token|access[.]?key"
    }
    builder=SparkSession.builder.appName("NEXUS direct S3 lakehouse").master("local[2]")
    for k,v in config.items():
        builder=builder.config(k,v)
    return builder.getOrCreate()


def object_key(uri,bucket):
    prefix=f"s3://{bucket}/warehouse/"
    require(isinstance(uri,str) and uri.startswith(prefix),"nonremote Iceberg file")
    key=uri[len(f"s3://{bucket}/"):]
    require(len(key)>len("warehouse/") and all(p not in ("",".","..") for p in key.split("/")),
            "invalid remote Iceberg path")
    return key


def snapshot_id(spark):
    rows=spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name='main'").collect()
    require(len(rows)==1,"main snapshot reference")
    return str(rows[0][0])


def read_snapshot(spark,ident):
    return spark.read.format("iceberg").option("snapshot-id",ident).load(TABLE)


def object_inventory(client,bucket,data_paths,metadata_paths):
    require(bool(data_paths) and bool(metadata_paths),"remote file coverage")
    data={object_key(p,bucket) for p in data_paths}
    metadata={object_key(p,bucket) for p in metadata_paths}
    require(data.isdisjoint(metadata) and len(data)+len(metadata)<=256,"remote file budget")
    sizes={}
    for label,keys in (("data",data),("metadata",metadata)):
        values=[client.head_object(Bucket=bucket,Key=k)["ContentLength"] for k in sorted(keys)]
        require(all(integer(n) and n>0 for n in values),"empty remote file")
        sizes[label]={"files":len(values),"bytes":sum(values)}
    return sizes


def validate_report(r):
    require(r["schema_version"]==1 and r["status"]=="passed" and r["mode"]=="historical_batch",
            "remote lakehouse identity")
    require(r["symbol"]==SYMBOL and r["source_date"]==str(DAY) and
            all(digest(r[k]) for k in ("sha256","generation","silver_sha256","manifest_sha256")),
            "remote lakehouse source")
    n=r["output_rows"]
    require(integer(n) and 0<n<=MAX_ROWS and r["input_rows"]==n+r["duplicates"] and r["rejected_rows"]==0,
            "remote lakehouse rows")
    require(r["spark_version"]=="3.5.5" and r["hadoop_version"]==HADOOP_VERSION and
            r["iceberg_version"]==ICEBERG_VERSION and r["postgres_driver"]==PG_DRIVER and r["image"]==IMAGE
            and r["catalog"]=="PostgreSQL JDBC" and r["file_io"]=="S3FileIO","remote runtime")
    require(integer(r["silver_bytes"]) and 0<r["silver_bytes"]<=MAX_BYTES,"remote Silver bytes")
    s=r["snapshots"]
    require(set(s)=={"initial","appended","reloaded","rolled_back","restored"} and
            all(isinstance(v,str) and v.isdigit() and int(v)>0 for v in s.values()) and
            s["initial"]!=s["appended"] and s["rolled_back"]==s["initial"] and
            s["reloaded"]==s["restored"]==s["appended"],"remote snapshot identity")
    counts=r["snapshot_rows"]
    require(set(counts)=={"initial","appended","rolled_back","restored"} and
            0<counts["initial"]<n and counts["rolled_back"]==counts["initial"] and
            counts["appended"]==counts["restored"]==n,"remote snapshot counts")
    require(set(r["parity"])==PARITY and all(p=={"spark_only":0,"reference_only":0,"status":"passed"}
            for p in r["parity"].values()),"remote exact parity")
    require(set(r["objects"])=={"data","metadata"} and all(integer(v["files"]) and v["files"]>0
            and integer(v["bytes"]) and v["bytes"]>0 for v in r["objects"].values()),"remote object inventory")
    require(set(r["validation"])==FLAGS and all(v is True for v in r["validation"].values()),"remote checks")
    return True


def run(args):
    import boto3
    from botocore.config import Config
    from pyspark.sql import functions as F
    from nexus.spark_batch import CANONICAL,reconcile
    require(not args.evidence.exists(),"choose fresh evidence path")
    run_id=uuid4().hex
    root=args.root.resolve()/run_id
    root.mkdir(parents=True,exist_ok=False)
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
    bronze=ingest(root,SYMBOL,DAY)
    silver=transform(root,bronze,max_rows=MAX_ROWS)
    store=Store(client,bucket,"historical")
    ident,objects=store.stage(root,bronze,silver)
    require(store.publish(ident,None)=="published","source pointer publication")
    m=store.manifest(ident)
    require(all(m[k]==silver[k] for k in ("sha256","generation","output_rows")) and
            store.current()[0]==ident,"source manifest identity")
    source_uri=f"s3a://{bucket}/{store.key('objects/'+objects['silver']['sha256'])}"
    spark=session(bucket)
    spark.sparkContext.setLogLevel("WARN")
    timings={}
    def timed(name,fn):
        start=time.perf_counter()
        result=fn()
        timings[name]=round(time.perf_counter()-start,6)
        return result
    try:
        hadoop=spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
        require(hadoop==HADOOP_VERSION,"Hadoop dependency mismatch")
        source=spark.read.parquet(source_uri).select(*CANONICAL)
        reference=spark.read.parquet(str(root/silver["parquet_path"])).select(*CANONICAL)
        n=source.count()
        require(n==silver["output_rows"] and all(p.startswith("s3a://"+bucket+"/") for p in source.inputFiles())
                and bool(source.inputFiles()),"direct S3A source")
        parity={"s3a":timed("s3a_parity",lambda:reconcile(source,reference))}
        noon=1735776000000000+43_200_000_000
        early=source.filter(F.col("event_time_us")<noon)
        late=source.filter(F.col("event_time_us")>=noon)
        n1=early.count()
        require(0<n1<n,"nonempty half-day splits")
        spark.sql("CREATE NAMESPACE remote.market")
        timed("initial_commit",lambda:early.repartition(2).writeTo(TABLE).using("iceberg")
              .partitionedBy(F.col("event_date")).tableProperty("format-version","2")
              .tableProperty("write.distribution-mode","none").create())
        first=snapshot_id(spark)
        parity["initial"]=timed("initial_parity",lambda:reconcile(spark.table(TABLE),early))
        timed("append_commit",lambda:late.repartition(2).writeTo(TABLE).append())
        second=snapshot_id(spark)
        require(second!=first,"append snapshot unchanged")
        parity["append"]=timed("append_parity",lambda:reconcile(spark.table(TABLE),reference))
        parity["time_travel"]=timed("time_travel",lambda:reconcile(read_snapshot(spark,first),early))
        # A new SparkSession and uncached JDBC catalog must resolve the committed table.
        other=spark.newSession()
        reloaded=snapshot_id(other)
        require(reloaded==second,"catalog reload")
        parity["reload"]=timed("reload_parity",lambda:reconcile(other.table(TABLE),reference))
        data_paths=[x[0] for x in other.sql(f"SELECT file_path FROM {TABLE}.files WHERE content=0").collect()]
        metadata_paths=[x[0] for x in other.sql(f"SELECT file FROM {TABLE}.metadata_log_entries").collect()]
        inventory=object_inventory(client,bucket,data_paths,metadata_paths)
        timed("rollback",lambda:other.sql(f"CALL remote.system.rollback_to_snapshot(table => 'market.agg_trades', snapshot_id => {first})").collect())
        rolled=snapshot_id(other)
        require(rolled==first,"rollback snapshot")
        parity["rollback"]=timed("rollback_parity",lambda:reconcile(other.table(TABLE),early))
        # set_current_snapshot may move to a non-ancestor; the appended snapshot
        # is retained and restored without changing its historical data.
        timed("restore",lambda:other.sql(f"CALL remote.system.set_current_snapshot(table => 'market.agg_trades', snapshot_id => {second})").collect())
        restored=snapshot_id(other)
        require(restored==second,"restored snapshot")
        parity["restored"]=timed("restore_parity",lambda:reconcile(other.table(TABLE),reference))
        counts={"initial":read_snapshot(other,first).count(),"appended":read_snapshot(other,second).count(),
                "rolled_back":n1,"restored":other.table(TABLE).count()}
        report={"schema_version":1,"run_id":run_id,"mode":"historical_batch","status":"passed",
                "engine":"Spark S3A / Iceberg S3FileIO / PostgreSQL JDBC catalog","completed_at":utc_now(),
                **{k:silver[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows","duplicates","rejected_rows")},
                "silver_sha256":objects["silver"]["sha256"],"silver_bytes":objects["silver"]["bytes"],
                "manifest_sha256":ident,"image":IMAGE,"spark_version":spark.version,"hadoop_version":hadoop,
                "iceberg_version":ICEBERG_VERSION,"postgres_driver":PG_DRIVER,"catalog":"PostgreSQL JDBC","file_io":"S3FileIO",
                "snapshots":{"initial":first,"appended":second,"reloaded":reloaded,"rolled_back":rolled,"restored":restored},
                "snapshot_rows":counts,"objects":inventory,"parity":parity,"timings_seconds":timings,
                "validation":dict.fromkeys(sorted(FLAGS),True),
                "scope":"Single ephemeral Linux runner. Spark reads content-addressed Silver directly through S3A; Iceberg data and metadata are stored remotely via S3FileIO and table pointers use PostgreSQL JDBC. Exact canonical multiset parity against verified local Silver. New SparkSession, not a process or service restart. Sequential snapshot rollback/restore, no concurrent writers, distributed durability or AWS production claim. Inventory counts referenced active data and metadata-log files, not all bucket objects."}
        validate_report(report)
        atomic_json(args.evidence,report)
        print("NEXUS_REMOTE_LAKEHOUSE_BEGIN")
        print(json.dumps(report,sort_keys=True))
        print("NEXUS_REMOTE_LAKEHOUSE_END")
        return report
    finally:
        spark.stop()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--root",type=Path,default=Path("data/remote_lakehouse"))
    parser.add_argument("--evidence",type=Path,default=Path("data/evidence/remote_lakehouse.json"))
    run(parser.parse_args())


if __name__=="__main__":
    main()
