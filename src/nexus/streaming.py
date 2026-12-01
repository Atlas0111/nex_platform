"""Actual Kafka and Spark Structured Streaming bounded recovery experiment."""
import argparse
from datetime import date
import hashlib
import json
from pathlib import Path
import time
from uuid import uuid4

from nexus.etl import plan, transform
from nexus.ingestion import ingest, atomic_json, utc_now
from nexus.stream_state import event_payload, oracle, select_phases, validate_phases, WindowSink

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
PARTITIONS = 2
FAULT = "NEXUS_INJECTED_AFTER_SINK_COMMIT"
FIXTURE_SHA = hashlib.sha256(b"NEXUS-stream-fixture-v1").hexdigest()


def fixture():
    start = 1735776000000000
    def row(i, minute):
        return event_payload({"symbol":"BTCUSDT","agg_trade_id":i,"price":"100.000000000000000001",
            "quantity":"0.123456789012345678","first_trade_id":i,"last_trade_id":i,
            "event_time_us":start+minute*60_000_000,"buyer_is_maker":True,
            "best_price_match":True,"archive_sha256":FIXTURE_SHA})
    return validate_phases([row(2,0),row(3,1)], [row(4,40),row(5,40),row(6,41)], row(1,0))


def create_topic(bootstrap, topic):
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient({"bootstrap.servers":bootstrap})
    deadline = time.monotonic()+90
    while True:
        try:
            admin.list_topics(timeout=3)
            break
        except Exception:
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)
    admin.create_topics([NewTopic(topic, num_partitions=PARTITIONS, replication_factor=1)],
                        operation_timeout=30)[topic].result(timeout=40)
    metadata = admin.list_topics(topic=topic,timeout=10).topics[topic]
    if metadata.error or len(metadata.partitions)!=PARTITIONS:
        raise RuntimeError("topic creation did not match requested partition count")


def publish(bootstrap, topic, events):
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers":bootstrap,"acks":"all","enable.idempotence":True,
                  "message.timeout.ms":30000})
    errors, offsets = [], {str(i):[] for i in range(PARTITIONS)}
    def delivery(err, msg):
        if err:
            errors.append(str(err))
        else:
            offsets[str(msg.partition())].append(msg.offset())
    start = time.perf_counter()
    deadline = time.monotonic()+90
    for i,row in enumerate(events):
        while True:
            if time.monotonic()>deadline:
                raise TimeoutError("producer deadline exceeded")
            try:
                p.produce(topic, key=str(row["agg_trade_id"]), value=json.dumps(row,separators=(",",":")),
                          partition=i%PARTITIONS, on_delivery=delivery)
                break
            except BufferError:
                p.poll(0.1)
        p.poll(0)
    if p.flush(30) or errors or sum(map(len,offsets.values()))!=len(events):
        raise RuntimeError("Kafka delivery did not fully acknowledge replay")
    seconds = time.perf_counter()-start
    return {"messages":len(events),"seconds":round(seconds,6),
            "messages_per_second":round(len(events)/seconds,2),
            "offsets":{k:{"count":len(v),"min":min(v) if v else None,"max":max(v) if v else None}
                       for k,v in offsets.items()}}


def spark_session():
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName("NEXUS historical streaming")
            .master("local[2]").config("spark.jars.packages",KAFKA_PACKAGE)
            .config("spark.sql.session.timeZone","UTC")
            .config("spark.sql.ansi.enabled","true")
            .config("spark.sql.shuffle.partitions","4")
            .config("spark.sql.adaptive.enabled","false")
            .config("spark.sql.streaming.noDataMicroBatches.enabled","true")
            .config("spark.ui.enabled","false").getOrCreate())


def streaming_frame(spark, bootstrap, topic, symbol, day, digest):
    from pyspark.sql import functions as F, types as T
    schema = T.StructType([
        T.StructField("symbol",T.StringType()), T.StructField("agg_trade_id",T.LongType()),
        T.StructField("price",T.StringType()), T.StructField("quantity",T.StringType()),
        T.StructField("first_trade_id",T.LongType()), T.StructField("last_trade_id",T.LongType()),
        T.StructField("event_time_us",T.LongType()), T.StructField("buyer_is_maker",T.BooleanType()),
        T.StructField("best_price_match",T.BooleanType()), T.StructField("archive_sha256",T.StringType())])
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers",bootstrap)
           .option("subscribe",topic).option("startingOffsets","earliest")
           .option("failOnDataLoss","true").load()
           .select(F.col("key").cast("string").alias("k"),
                   F.from_json(F.col("value").cast("string"),schema,{"mode":"FAILFAST"}).alias("event"))
           .select("k","event.*"))
    raw = raw.withColumn("p",F.expr("try_cast(price as decimal(38,18))")).withColumn("q",F.expr("try_cast(quantity as decimal(38,18))"))
    start = (day-date(1970,1,1)).days*86_400_000_000
    valid = ((F.col("symbol")==symbol)&(F.col("archive_sha256")==digest)
             &(F.col("agg_trade_id")>=0)&(F.col("k")==F.col("agg_trade_id").cast("string"))
             &(F.col("first_trade_id")>=0)&(F.col("last_trade_id")>=F.col("first_trade_id"))
             &(F.col("event_time_us")>=start)&(F.col("event_time_us")<start+86_400_000_000)
             &F.col("buyer_is_maker").isNotNull()&F.col("best_price_match").isNotNull()
             &F.col("price").rlike(r"^[0-9]+(\.[0-9]{1,18})?$")&F.col("quantity").rlike(r"^[0-9]+(\.[0-9]{1,18})?$")
             &(F.col("p")>0)&(F.col("q")>0))
    checked = raw.filter(F.when(F.coalesce(valid,F.lit(False)),F.lit(True))
                         .otherwise(F.raise_error(F.lit("invalid replay event")).cast("boolean")))
    return (checked.withColumn("event_time",F.expr("timestamp_micros(event_time_us)"))
            .withWatermark("event_time","10 minutes")
            .groupBy("symbol",F.window("event_time","1 minute"))
            .agg(F.count("*").alias("events"),F.sum("q").alias("quantity")))


def consume(frame, checkpoint, sink, inject=False):
    """Start a finite query; optionally fail after SQLite commit before Spark commit."""
    failed = []
    def write_batch(batch, batch_id):
        rows = batch.selectExpr("symbol","unix_micros(window.start) as start_us","events","quantity").collect()
        payload = [(r.symbol,r.start_us,r.events,format(r.quantity,".18f")) for r in rows]
        new = sink.apply(batch_id,payload)
        if inject and new and payload:
            failed.append(batch_id)
            raise RuntimeError(FAULT)
    start = time.perf_counter()
    query = (frame.writeStream.outputMode("update").foreachBatch(write_batch)
             .option("checkpointLocation",str(checkpoint)).trigger(availableNow=True).start())
    query_id, attempt_id = str(query.id), str(query.runId)
    try:
        if not query.awaitTermination(240):
            query.stop()
            raise TimeoutError("stream query deadline exceeded")
    except Exception as exc:
        if not inject or not failed or FAULT not in str(exc):
            raise
        return {"query_id":query_id,"attempt_id":attempt_id,"failed_batch":failed[0],
                "seconds":round(time.perf_counter()-start,6)}
    finally:
        if query.isActive:
            query.stop()
    if inject:
        raise RuntimeError("injected failure was not observed")
    progress = query.recentProgress
    if not progress:
        raise RuntimeError("no Spark streaming progress")
    end_offsets = {}
    for p in progress:
        for src in p.get("sources",[]):
            offset = src.get("endOffset")
            if isinstance(offset,str):
                offset = json.loads(offset)
            if offset:
                end_offsets = offset
    return {"query_id":query_id,"attempt_id":attempt_id,"seconds":round(time.perf_counter()-start,6),
            "input_rows":sum(p["numInputRows"] for p in progress),
            "batch_ids":[p["batchId"] for p in progress],
            "late_rows_dropped":sum(op.get("numRowsDroppedByWatermark",0) for p in progress for op in p.get("stateOperators",[])),
            "watermark":progress[-1].get("eventTime",{}).get("watermark"),
            "end_offsets":end_offsets}


def assert_offsets(topic, phases, observed):
    expected = {str(i):sum(p["offsets"][str(i)]["count"] for p in phases) for i in range(PARTITIONS)}
    actual = observed["end_offsets"].get(topic,{})
    if actual != expected:
        raise ValueError(f"checkpoint offsets mismatch: {actual} != {expected}")
    return expected


def run(args):
    root = args.root.resolve()
    day, symbol = args.date,args.symbol
    if args.fixture:
        if symbol!="BTCUSDT" or day!=date(2025,1,2):
            raise ValueError("fixed fixture requires default symbol/date")
        early,later,late = fixture()
        digest, mode = FIXTURE_SHA,"offline_fixture"
    else:
        plan([symbol],day,day)
        m = ingest(root,symbol,day)
        reference = transform(root,m)
        early,later,late = select_phases(root/reference["parquet_path"],args.sample_size)
        digest,mode = m["sha256"],"historical_replay"
    if args.evidence.exists():
        raise ValueError("choose a new evidence path")
    run_id = uuid4().hex
    topic = "nexus-replay-"+run_id
    work = root/"streaming"/run_id
    work.mkdir(parents=True,exist_ok=False)
    checkpoint = work/"checkpoint"
    sink = WindowSink(work/"windows.sqlite")
    create_topic(args.bootstrap,topic)
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        frame = streaming_frame(spark,args.bootstrap,topic,symbol,day,digest)
        p1 = publish(args.bootstrap,topic,early)
        r1 = consume(frame,checkpoint,sink)
        offsets1 = assert_offsets(topic,[p1],r1)
        if r1["input_rows"]!=len(early) or sink.rows()!=oracle(early):
            raise ValueError("initial phase did not match batch oracle")
        p2 = publish(args.bootstrap,topic,later)
        failed = consume(frame,checkpoint,sink,inject=True)
        batch_id = failed["failed_batch"]
        if (checkpoint/"commits"/str(batch_id)).exists():
            raise ValueError("failure happened after Spark checkpoint commit")
        # External sink commit must be durable before the injected failure.
        if not any(b["batch_id"]==batch_id for b in sink.ledger()):
            raise ValueError("injected failure did not follow sink commit")
        recovery_start = time.perf_counter()
        r2 = consume(frame,checkpoint,sink)
        recovery_seconds = time.perf_counter()-recovery_start
        offsets2 = assert_offsets(topic,[p1,p2],r2)
        ledger = sink.ledger()
        retried = next(b for b in ledger if b["batch_id"]==batch_id)
        if not (checkpoint/"commits"/str(batch_id)).exists() or retried["replay_attempts"]<1:
            raise ValueError("failed batch was not successfully replayed")
        expected = oracle(early+later)
        if r2["input_rows"]!=len(later) or sink.rows()!=expected:
            raise ValueError("recovered windows differ from batch oracle")
        p3 = publish(args.bootstrap,topic,[late])
        r3 = consume(frame,checkpoint,sink)
        offsets3 = assert_offsets(topic,[p1,p2,p3],r3)
        if r3["input_rows"]!=1 or r3["late_rows_dropped"]<1 or sink.rows()!=expected:
            raise ValueError("late event was not dropped without changing output")
        attempts = [r1,failed,r2,r3]
        if len({x["query_id"] for x in attempts})!=1 or len({x["attempt_id"] for x in attempts})!=4:
            raise ValueError("query identity did not demonstrate checkpoint restart")
        report = {"schema_version":1,"run_id":run_id,"mode":mode,"status":"passed",
                  "engine":"Kafka / Spark Structured Streaming","completed_at":utc_now(),
                  "symbol":symbol,"source_date":str(day),"sha256":digest,
                  "spark_version":spark.version,"kafka_image":"apache/kafka:3.8.1",
                  "topic_partitions":PARTITIONS,"watermark_minutes":10,"window_seconds":60,
                  "messages_published":len(early)+len(later)+1,
                  "accepted_events":len(early)+len(later),"late_events_dropped":r3["late_rows_dropped"],
                  "output_windows":len(expected),"batch_parity":True,
                  "recovery":{"injected_fault":"after sink commit, before checkpoint commit",
                              "failed_batch_id":batch_id,"replayed_batch_attempts":retried["replay_attempts"],
                              "recovery_seconds":round(recovery_seconds,6),"checkpoint_resume":True,
                              "same_query_id":True,"sink_parity_after_restart":True},
                  "phases":[{"name":"initial","producer":p1,"consumer":r1,"offsets":offsets1},
                            {"name":"recovery","producer":p2,"consumer":r2,"offsets":offsets2},
                            {"name":"late_event","producer":p3,"consumer":r3,"offsets":offsets3}],
                  "sink_ledger":sink.ledger(),
                  "scope":"Bounded historical replay; one broker and local Spark. Producer acknowledgement throughput and finite catch-up duration, not live latency or general exactly-once delivery."}
        atomic_json(args.evidence,report)
        print("NEXUS_STREAM_EVIDENCE_BEGIN")
        print(json.dumps(report,sort_keys=True))
        print("NEXUS_STREAM_EVIDENCE_END")
        return report
    finally:
        spark.stop()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--symbol",default="BTCUSDT")
    p.add_argument("--date",type=date.fromisoformat,default=date(2025,1,2))
    p.add_argument("--root",type=Path,default=Path("data"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/stream.json"))
    p.add_argument("--sample-size",type=int,default=50_000)
    p.add_argument("--bootstrap",default="127.0.0.1:9092")
    p.add_argument("--fixture",action="store_true")
    run(p.parse_args())


if __name__=="__main__":
    main()
