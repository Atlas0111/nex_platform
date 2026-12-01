"""Actual PostgreSQL WAL -> Debezium -> Kafka -> durable CDC sink experiment."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import time
from urllib.request import Request, urlopen
from uuid import uuid4

from nexus.cdc_state import Sink, FIELDS
from nexus.ingestion import atomic_json, utc_now

TOPIC="nexus_cdc.public.market_config"
CONNECT="http://127.0.0.1:8083"
NAME="nexus-cdc"
BROKER="127.0.0.1:9092"
VALIDATIONS={"initial_snapshot_parity","committed_mutations_parity","rollback_not_captured",
             "connector_restart","offline_writes_recovered","no_resnapshot",
             "delete_tombstones","offset_replay_idempotent","final_source_sink_parity",
             "logical_replication_slot","offset_accounting","wal_provenance"}
EXPECTED={"r":3,"c":2,"u":2,"d":2}


def require(ok,message):
    if not ok:
        raise ValueError(message)


def until(fn,seconds=90,label="service"):
    deadline=time.monotonic()+seconds
    last=None
    while time.monotonic()<deadline:
        try:
            v=fn()
            if v:
                return v
        except Exception as exc:
            last=type(exc).__name__
        time.sleep(.5)
    raise TimeoutError(f"{label} not ready ({last})")


def http(path,method="GET",body=None):
    req=Request(CONNECT+path,method=method,
                data=json.dumps(body).encode() if body is not None else None,
                headers={"Content-Type":"application/json"})
    with urlopen(req,timeout=5) as r:
        data=r.read(1024*1024)
        return json.loads(data) if data else None


def running():
    s=http("/connectors/"+NAME+"/status")
    return s["connector"]["state"]=="RUNNING" and len(s["tasks"])==1 and s["tasks"][0]["state"]=="RUNNING"


def docker(*args):
    subprocess.run(["docker",*args],check=True,timeout=60)


def source_rows(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT id,symbol,quantity_units,revision FROM public.market_config ORDER BY id")
        return [dict(zip(FIELDS,r)) for r in cur.fetchall()]


def create_source(conn):
    with conn.transaction(),conn.cursor() as cur:
        cur.execute("CREATE TABLE public.market_config(id integer PRIMARY KEY, symbol text NOT NULL, quantity_units bigint NOT NULL, revision integer NOT NULL)")
        cur.execute("ALTER TABLE public.market_config REPLICA IDENTITY FULL")
        cur.execute("INSERT INTO public.market_config VALUES(1,'BTCUSDT',100,1),(2,'ETHUSDT',200,1),(3,'SOLUSDT',300,1)")


def phase_one(conn):
    with conn.transaction(),conn.cursor() as cur:
        cur.execute("INSERT INTO public.market_config VALUES(4,'BTCUSDT',400,1)")
        cur.execute("UPDATE public.market_config SET quantity_units=110,revision=2 WHERE id=1")
        cur.execute("DELETE FROM public.market_config WHERE id=2")


def phase_two(conn):
    # Roll back a transaction, then commit a later transaction while Connect is stopped.
    with conn.transaction(force_rollback=True),conn.cursor() as cur:
        cur.execute("INSERT INTO public.market_config VALUES(999,'ROLLBACK',999,1)")
        cur.execute("UPDATE public.market_config SET quantity_units=999,revision=3 WHERE id=1")
    with conn.transaction(),conn.cursor() as cur:
        cur.execute("UPDATE public.market_config SET quantity_units=330,revision=2 WHERE id=3")
        cur.execute("DELETE FROM public.market_config WHERE id=4")
        cur.execute("INSERT INTO public.market_config VALUES(5,'ETHUSDT',500,1)")


def consumer_at(offset):
    from confluent_kafka import Consumer, TopicPartition
    c=Consumer({"bootstrap.servers":BROKER,"group.id":"nexus-cdc-lab",
                "enable.auto.commit":False,"enable.auto.offset.store":False,
                "auto.offset.reset":"error","allow.auto.create.topics":False})
    c.assign([TopicPartition(TOPIC,0,offset)])
    return c


def drain(sink,expected,tombstones,seconds=120):
    c=consumer_at(sink.next_offset())
    last=None
    try:
        deadline=time.monotonic()+seconds
        while time.monotonic()<deadline:
            s=sink.stats()
            if all(s["operations"][k]==v for k,v in expected.items()) and s["operations"]["t"]>=tombstones:
                # Drain the existing high watermark before declaring parity. No late producer beyond lab phases.
                from confluent_kafka import TopicPartition
                _,high=c.get_watermark_offsets(TopicPartition(TOPIC,0),timeout=5)
                if sink.next_offset()==high:
                    return last
            msg=c.poll(.5)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            require(msg.topic()==TOPIC and msg.partition()==0,"unexpected topic or partition")
            sink.apply(msg.offset(),msg.key(),msg.value())
            last=msg.offset()
            require(all(sink.stats()["operations"][k]<=v for k,v in expected.items()),"unexpected source event")
        raise TimeoutError("CDC phase did not reach expected operations")
    finally:
        c.close()


def replay(sink,offset):
    c=consumer_at(offset)
    try:
        deadline=time.monotonic()+20
        while time.monotonic()<deadline:
            msg=c.poll(.5)
            if msg is not None:
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                require(msg.offset()==offset,"wrong replay offset")
                require(sink.apply(offset,msg.key(),msg.value())=="offset_replay","replay changed state")
                return
        raise TimeoutError("no Kafka replay record")
    finally:
        c.close()


def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_cdc" and r["status"]=="passed","CDC identity")
    require(set(r["validation"])==VALIDATIONS and all(x is True for x in r["validation"].values()),"CDC validations")
    require(r["initial_rows"]==3 and r["final_rows"]==3 and r["source_only"]==r["sink_only"]==0,"CDC state parity")
    s=r["sink"]
    require({k:s["operations"][k] for k in EXPECTED}==EXPECTED and s["operations"]["t"]>=2,"CDC operation accounting")
    require(s["records"]==sum(s["operations"].values())+s["logical_duplicates"]==s["next_offset"]
            and s["offset_replays"]==1 and s["wal_lsn_min"]<=s["wal_lsn_max"],"CDC offset accounting")
    require(r["restart"]["offline_transactions_committed"]==1 and r["restart"]["snapshot_reads_after_restart"]==0
            and r["restart"]["seconds"]>=0,"CDC restart")
    require(len(r["phases"])==3 and [p["name"] for p in r["phases"]]==["snapshot","mutations","restart"]
            and r["phases"][-1]["next_offset"]==s["next_offset"],"CDC phases")
    return True


def run(args):
    import psycopg
    from confluent_kafka.admin import AdminClient, NewTopic
    if args.evidence.exists():
        raise ValueError("choose a fresh evidence path")
    run_id=uuid4().hex
    work=args.root.resolve()/run_id
    work.mkdir(parents=True,exist_ok=False)
    password=os.environ["NEXUS_CDC_PASSWORD"]
    conn=until(lambda:psycopg.connect(host="127.0.0.1",port=5432,dbname="nexus",user="nexus",
                       password=password,autocommit=True,connect_timeout=3),label="PostgreSQL")
    sink=Sink(work/"sink.sqlite")
    phases=[]
    try:
        create_source(conn)
        initial=source_rows(conn)
        with conn.cursor() as cur:
            cur.execute("SHOW server_version")
            pg_version=cur.fetchone()[0]
        admin=AdminClient({"bootstrap.servers":BROKER})
        until(lambda:admin.list_topics(timeout=3).brokers,label="Kafka")
        admin.create_topics([NewTopic(TOPIC,num_partitions=1,replication_factor=1)])[TOPIC].result(20)
        until(lambda:http("/"),label="Kafka Connect")
        connect_version=http("/")["version"]
        plugins=http("/connector-plugins")
        plugin=next(x for x in plugins if x["class"]=="io.debezium.connector.postgresql.PostgresConnector")
        config={"connector.class":plugin["class"],"tasks.max":"1","database.hostname":"postgres",
                "database.port":"5432","database.user":"nexus","database.password":password,
                "database.dbname":"nexus","topic.prefix":"nexus_cdc","plugin.name":"pgoutput",
                "slot.name":"nexus_cdc","publication.name":"nexus_cdc_pub",
                "publication.autocreate.mode":"filtered","table.include.list":"public.market_config",
                "snapshot.mode":"initial","tombstones.on.delete":"true",
                "key.converter":"org.apache.kafka.connect.json.JsonConverter",
                "key.converter.schemas.enable":"false","value.converter":"org.apache.kafka.connect.json.JsonConverter",
                "value.converter.schemas.enable":"false","decimal.handling.mode":"precise"}
        # Never print config or REST response containing credentials.
        http("/connectors/"+NAME+"/config","PUT",config)
        until(running,label="Debezium connector")
        started=time.perf_counter()
        drain(sink,{"r":3,"c":0,"u":0,"d":0},0)
        require(sink.rows()==initial,"initial snapshot differs from source")
        phases.append({"name":"snapshot","seconds":round(time.perf_counter()-started,6),
                       "next_offset":sink.next_offset(),"state_rows":len(sink.rows())})
        started=time.perf_counter()
        phase_one(conn)
        last=drain(sink,{"r":3,"c":1,"u":1,"d":1},1)
        require(last is not None and sink.rows()==source_rows(conn),"committed mutation parity")
        phases.append({"name":"mutations","seconds":round(time.perf_counter()-started,6),
                       "next_offset":sink.next_offset(),"state_rows":len(sink.rows())})
        # Reopen the durable sink; replay an actual broker record from its prior offset.
        before=sink.rows()
        next_offset=sink.next_offset()
        sink.close()
        sink=Sink(work/"sink.sqlite")
        replay(sink,last)
        require(sink.rows()==before and sink.next_offset()==next_offset,"reopened sink replay parity")
        # Wait for replication feedback, then gracefully stop the actual Connect container.
        def slot_lsn():
            with conn.cursor() as cur:
                cur.execute("SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='nexus_cdc' AND active")
                v=cur.fetchone()
                if not v or not v[0]:
                    return False
                a,b=v[0].split("/")
                n=(int(a,16)<<32)+int(b,16)
                return n>=sink.stats()["wal_lsn_max"]
        until(slot_lsn,seconds=90,label="WAL feedback")
        started=time.perf_counter()
        docker("stop","--time","30","nexus-cdc-connect")
        # Connect is stopped; the slot and Kafka offset topic persist.
        with conn.cursor() as cur:
            cur.execute("SELECT active FROM pg_replication_slots WHERE slot_name='nexus_cdc'")
            require(cur.fetchone()==(False,),"replication slot not retained inactive")
        phase_two(conn)
        require(source_rows(conn)!=sink.rows(),"offline changes did not affect source")
        docker("start","nexus-cdc-connect")
        until(running,label="restarted Debezium")
        drain(sink,EXPECTED,2)
        elapsed=round(time.perf_counter()-started,6)
        actual,expected=sink.rows(),source_rows(conn)
        require(actual==expected and [r["id"] for r in actual]==[1,3,5],"final source/sink parity")
        require(next(r for r in actual if r["id"]==1)["quantity_units"]==110,"rolled-back update leaked")
        stats=sink.stats()
        phases.append({"name":"restart","seconds":elapsed,"next_offset":sink.next_offset(),"state_rows":len(actual)})
        require(stats["operations"]["r"]==3 and stats["operations"]["t"]>=2,"snapshot or tombstone accounting")
        with conn.cursor() as cur:
            cur.execute("SELECT plugin,slot_type,active FROM pg_replication_slots WHERE slot_name='nexus_cdc'")
            require(cur.fetchone()==("pgoutput","logical",True),"logical replication slot missing")
        report={"schema_version":1,"run_id":run_id,"mode":"synthetic_cdc","status":"passed",
                "engine":"PostgreSQL / Debezium / Kafka / SQLite","completed_at":utc_now(),
                "postgres_version":pg_version,"connect_version":connect_version,"debezium_version":plugin.get("version","not reported"),
                "kafka_image":"apache/kafka:3.8.1","topic_partitions":1,"initial_rows":len(initial),
                "final_rows":len(actual),"source_only":0,"sink_only":0,"sink":stats,"phases":phases,
                "restart":{"seconds":elapsed,"offline_transactions_committed":1,"snapshot_reads_after_restart":0},
                "validation":dict.fromkeys(sorted(VALIDATIONS),True),
                "scope":"Actual WAL capture of a controlled synthetic mutable table; one topic/partition, graceful Connect stop/start and durable SQLite offset/state replay. No historical market correction, production latency, cross-partition ordering or exactly-once connector guarantee."}
        validate_report(report)
        atomic_json(args.evidence,report)
        print("NEXUS_CDC_EVIDENCE_BEGIN")
        print(json.dumps(report,sort_keys=True))
        print("NEXUS_CDC_EVIDENCE_END")
        return report
    finally:
        sink.close()
        conn.close()


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/cdc"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/cdc.json"))
    run(p.parse_args())


if __name__=="__main__":
    main()
