"""Consume actual Debezium records with Spark and reconcile two independent sinks."""
import argparse
import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
import time
from uuid import uuid4

from nexus.cdc_lab import run as capture, validate_report as validate_capture, TOPIC, BROKER, source_rows, require
from nexus.cdc_state import Sink, decode, canonical, FIELDS
from nexus.iceberg_lab import PACKAGE, ICEBERG_VERSION
from nexus.streaming import KAFKA_PACKAGE
from nexus.ingestion import atomic_json, utc_now
from nexus.warehouse import client, query

TABLE="nexus.cdc.market_config"
VALIDATIONS={"real_cdc_source","offset_coverage","strict_event_normalization","iceberg_upsert_delete",
             "clickhouse_versioned_state","partial_sink_failure_observed","checkpoint_resume",
             "batch_replay_idempotency","source_sqlite_iceberg_clickhouse_parity","delete_state_parity","clickhouse_duplicate_version_idempotency"}
FAULT="NEXUS_CDC_DOWNSTREAM_INJECTED_AFTER_ICEBERG"
SCHEMA="id long,symbol string,quantity_units long,revision int,version long,deleted int"


def normalize_batch(records,sink):
    """Validate contiguous Kafka offsets and derive latest nonduplicate mutation per key."""
    changes={}
    for offset,key,value in records:
        ident,op,before,after,_,_=decode(key,value)
        sink.apply(offset,key,value)
        # On a replay, consult the durable original ledger; logical duplicate events remain no-ops.
        duplicate=sink.db.execute("SELECT logical_duplicate FROM ledger WHERE offset=?",(offset,)).fetchone()[0]
        if op=="t" or duplicate:
            continue
        data=before if op=="d" else after
        changes[ident]=tuple(data[k] for k in FIELDS)+(offset+1,int(op=="d"))
    return sorted(changes.values())


def spark_session(path):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName("NEXUS downstream CDC")
            .master("local[2]").config("spark.jars.packages",PACKAGE+","+KAFKA_PACKAGE)
            .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.nexus","org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.nexus.type","hadoop")
            .config("spark.sql.catalog.nexus.warehouse",path.resolve().as_uri())
            .config("spark.sql.catalog.nexus.cache-enabled","false")
            .config("spark.sql.session.timeZone","UTC")
            .config("spark.sql.ansi.enabled","true")
            .config("spark.sql.shuffle.partitions","4")
            .config("spark.sql.adaptive.enabled","false")
            .config("spark.ui.enabled","false").getOrCreate())


def iceberg_apply(spark,changes):
    if not changes:
        return
    spark.createDataFrame(changes,SCHEMA).createOrReplaceTempView("cdc_batch")
    spark.sql(f"""MERGE INTO {TABLE} t USING cdc_batch s ON t.id=s.id
       WHEN MATCHED AND s.deleted=1 AND s.version>=t.version THEN DELETE
       WHEN MATCHED AND s.deleted=0 AND s.version>t.version THEN UPDATE SET
           t.symbol=s.symbol,t.quantity_units=s.quantity_units,t.revision=s.revision,t.version=s.version
       WHEN NOT MATCHED AND s.deleted=0 THEN INSERT (id,symbol,quantity_units,revision,version)
           VALUES(s.id,s.symbol,s.quantity_units,s.revision,s.version)""")


def iceberg_rows(spark):
    rows=spark.sql(f"SELECT id,symbol,quantity_units,revision FROM {TABLE} ORDER BY id").collect()
    return [dict(zip(FIELDS,r)) for r in rows]


def ch_rows(c,table):
    # Filter deletion only after selecting the latest version, never before aggregation.
    rows=query(c,f"""SELECT id,tupleElement(v,1),tupleElement(v,2),tupleElement(v,3)
        FROM (SELECT id,argMax(tuple(symbol,quantity_units,revision,deleted),version) AS v
              FROM {table} GROUP BY id)
        WHERE tupleElement(v,4)=0 ORDER BY id""")
    return [dict(zip(FIELDS,r)) for r in rows]


def clickhouse_apply(c,table,changes):
    if changes:
        c.insert(table,changes,column_names=[*FIELDS,"version","deleted"])


def batch_digest(records):
    return hashlib.sha256(canonical([(o,k.hex(),None if v is None else v.hex()) for o,k,v in records]).encode()).hexdigest()


def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_cdc_downstream" and r["status"]=="passed","downstream identity")
    validate_capture(r["source_cdc"])
    require(set(r["validation"])==VALIDATIONS and all(v is True for v in r["validation"].values()),"downstream checks")
    n=r["source_cdc"]["sink"]["next_offset"]
    require(r["source_records"]==r["consumed_offsets"]==n and 0<n<=100,"downstream offset coverage")
    require(r["final_rows"]=={"postgres":3,"sqlite":3,"iceberg":3,"clickhouse":3}
            and r["state_differences"]=={"sqlite":0,"iceberg":0,"clickhouse":0},"downstream parity")
    b=r["batches"]
    require(bool(b) and [x["batch_id"] for x in b]==list(range(len(b)))
            and sum(x["records"] for x in b)==n,"batch accounting")
    offsets=[o for x in b for o in range(x["start_offset"],x["end_offset"]+1)]
    require(offsets==list(range(n)) and all(x["records"]==x["end_offset"]-x["start_offset"]+1 for x in b),"batch range coverage")
    f=r["recovery"]
    require(f["same_query_id"] is True and f["checkpoint_commit_missing_at_failure"] is True
            and f["checkpoint_commit_present_after_retry"] is True and f["replayed_batch_attempts"]==1
            and f["failed_batch_id"] in [x["batch_id"] for x in b] and f["seconds"]>=0
            and f["failed_batch_records"]==b[f["failed_batch_id"]]["records"],"downstream recovery")
    require(r["sqlite_offset_replays"]==f["failed_batch_records"] and r["clickhouse_rows_written"]>=r["final_rows"]["clickhouse"] and
            0<r["clickhouse_duplicate_version_rows"]<=f["failed_batch_records"],"downstream replay accounting")
    return True


def run(args):
    import psycopg
    if args.evidence.exists():
        raise ValueError("choose a fresh evidence path")
    run_id=uuid4().hex
    root=args.root.resolve()/run_id
    root.mkdir(parents=True,exist_ok=False)
    # Capture first, retaining the actual Kafka topic. No new producer is used downstream.
    source=capture(SimpleNamespace(root=root/"capture",evidence=root/"capture.json"))
    require(source["sink"]["records"]<=100,"bounded CDC source budget")
    with psycopg.connect(host="127.0.0.1",port=5432,dbname="nexus",user="nexus",
                         password=os.environ["NEXUS_CDC_PASSWORD"],autocommit=True) as conn:
        expected=source_rows(conn)
    # Stop the producer to make the bounded source stable during downstream replay.
    from nexus.cdc_lab import docker
    docker("stop","--time","30","nexus-cdc-connect")
    spark=spark_session(root/"iceberg")
    spark.sparkContext.setLogLevel("WARN")
    c=client()
    db="nexus_cdc_"+run_id
    ch=f"{db}.market_config"
    checkpoint=root/"checkpoint"
    state=root/"sink.sqlite"
    batch_dir=root/"batches"
    failed=[]
    batches={}
    written=0
    duplicate_written=0
    try:
        spark.sql("CREATE NAMESPACE nexus.cdc")
        spark.sql(f"""CREATE TABLE {TABLE} (id BIGINT,symbol STRING,quantity_units BIGINT,revision INT,version BIGINT)
                      USING iceberg TBLPROPERTIES ('format-version'='2')""")
        c.command(f"CREATE DATABASE {db}")
        c.command(f"""CREATE TABLE {ch} (id Int64,symbol String,quantity_units Int64,revision Int32,
                   version UInt64,deleted UInt8) ENGINE=ReplacingMergeTree(version) ORDER BY id""")
        ch_version=query(c,"SELECT version()")[0][0]
        frame=(spark.readStream.format("kafka").option("kafka.bootstrap.servers",BROKER)
               .option("subscribe",TOPIC).option("startingOffsets","earliest")
               .option("maxOffsetsPerTrigger",3).option("failOnDataLoss","true").load()
               .select("topic","partition","offset","key","value"))

        def consume(inject):
            def apply(batch,batch_id):
                nonlocal written,duplicate_written
                rows=batch.orderBy("offset").limit(101).collect()
                if not rows:
                    return
                require(len(rows)<=100 and all(x.topic==TOPIC and x.partition==0 for x in rows),"unexpected Kafka batch")
                records=[(x.offset,bytes(x.key),None if x.value is None else bytes(x.value)) for x in rows]
                require([x[0] for x in records]==list(range(records[0][0],records[-1][0]+1)),"batch offset gap")
                info={"batch_id":batch_id,"start_offset":records[0][0],"end_offset":records[-1][0],"records":len(records)}
                path=batch_dir/f"{batch_id}.json"
                fingerprint=batch_digest(records)
                if path.exists():
                    require(json.loads(path.read_text())=={"digest":fingerprint,**info},"batch payload changed on retry")
                else:
                    atomic_json(path,{"digest":fingerprint,**info})
                sink=Sink(state)
                try:
                    prior=ch_rows(c,ch)
                    changes=normalize_batch(records,sink)
                    current=sink.rows()
                    iceberg_apply(spark,changes)
                    require(iceberg_rows(spark)==current,"Iceberg batch state mismatch")
                    # Fail on the first actual update/delete batch after an initial successful batch.
                    if inject and batch_id>0 and any(decode(k,v)[1] in ("u","d") for _,k,v in records):
                        require(prior!=current and ch_rows(c,ch)==prior,"partial sink failure not observed")
                        failed.append({"batch_id":batch_id,"records":len(records)})
                        raise RuntimeError(FAULT)
                    clickhouse_apply(c,ch,changes)
                    written+=len(changes)
                    require(ch_rows(c,ch)==current,"ClickHouse batch state mismatch")
                    # Explicit duplicate-version insertion test, separate from the checkpoint failure.
                    if not inject and failed and batch_id==failed[0]["batch_id"]:
                        require(bool(changes),"duplicate-version fixture empty")
                        clickhouse_apply(c,ch,changes)
                        written+=len(changes)
                        duplicate_written+=len(changes)
                        require(ch_rows(c,ch)==current,"duplicate versions changed logical state")
                    batches[batch_id]=info
                finally:
                    sink.close()

            q=(frame.writeStream.foreachBatch(apply).outputMode("append")
               .option("checkpointLocation",str(checkpoint)).trigger(availableNow=True).start())
            query_id,attempt_id=str(q.id),str(q.runId)
            try:
                if not q.awaitTermination(240):
                    q.stop()
                    raise TimeoutError("CDC streaming deadline")
            except Exception as exc:
                if not inject or not failed or FAULT not in str(exc):
                    raise
                return query_id,attempt_id
            finally:
                if q.isActive:
                    q.stop()
            require(not inject,"expected injected failure missing")
            return query_id,attempt_id

        first=consume(True)
        bid=failed[0]["batch_id"]
        commit=checkpoint/"commits"/str(bid)
        require(not commit.exists() and (checkpoint/"offsets"/str(bid)).exists(),"failure not before checkpoint commit")
        started=time.perf_counter()
        second=consume(False)
        recovery=round(time.perf_counter()-started,6)
        require(first[0]==second[0] and first[1]!=second[1] and commit.exists(),"checkpoint restart identity")
        sink=Sink(state)
        try:
            stats=sink.stats()
            require(sink.rows()==expected==iceberg_rows(spark)==ch_rows(c,ch),"final four-engine parity")
            require(stats["next_offset"]==source["sink"]["next_offset"] and stats["operations"]==source["sink"]["operations"],
                    "source offset and op parity")
            require(stats["offset_replays"]==failed[0]["records"],"failed batch replay count")
        finally:
            sink.close()
        require([x["id"] for x in expected]==[1,3,5],"deleted state or rollback leaked")
        # Verify physical Iceberg absence and versioned ClickHouse tombstones.
        require(spark.sql(f"SELECT count(*) FROM {TABLE} WHERE id IN (2,4)").first()[0]==0,"Iceberg delete")
        deleted=query(c,f"SELECT id FROM {ch} GROUP BY id HAVING argMax(deleted,version)=1 ORDER BY id")
        require([x[0] for x in deleted]==[2,4],"ClickHouse delete state")
        report={"schema_version":1,"run_id":run_id,"mode":"synthetic_cdc_downstream","status":"passed",
                "engine":"Spark Structured Streaming / Iceberg / ClickHouse CDC","completed_at":utc_now(),
                "source_cdc":source,"spark_version":spark.version,"iceberg_version":ICEBERG_VERSION,"clickhouse_version":ch_version,
                "source_records":source["sink"]["records"],"consumed_offsets":stats["next_offset"],
                "final_rows":dict.fromkeys(("postgres","sqlite","iceberg","clickhouse"),len(expected)),
                "state_differences":dict.fromkeys(("sqlite","iceberg","clickhouse"),0),
                "batches":[batches[k] for k in sorted(batches)],"sqlite_offset_replays":stats["offset_replays"],
                "clickhouse_rows_written":written,"clickhouse_duplicate_version_rows":duplicate_written,
                "recovery":{"failed_batch_id":bid,"failed_batch_records":failed[0]["records"],
                            "seconds":recovery,"same_query_id":True,"replayed_batch_attempts":1,
                            "checkpoint_commit_missing_at_failure":True,"checkpoint_commit_present_after_retry":True},
                "validation":dict.fromkeys(sorted(VALIDATIONS),True),
                "scope":"Real Debezium Kafka topic from a controlled synthetic PostgreSQL table; bounded single-partition Spark microbatches, Iceberg physical deletes, ClickHouse versioned logical deletes. Controlled failure after Iceberg commit before ClickHouse write; same-checkpoint retry. No cross-sink atomicity, arbitrary out-of-order input, process crash, or distributed exactly-once claim."}
        validate_report(report)
        atomic_json(args.evidence,report)
        print("NEXUS_CDC_DOWNSTREAM_EVIDENCE_BEGIN")
        print(json.dumps(report,sort_keys=True))
        print("NEXUS_CDC_DOWNSTREAM_EVIDENCE_END")
        return report
    finally:
        c.close()
        spark.stop()


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/cdc_downstream"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/cdc_downstream.json"))
    run(p.parse_args())


if __name__=="__main__":
    main()
