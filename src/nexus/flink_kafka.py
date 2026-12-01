"""Validate bounded KafkaSource range reads, without implying checkpoint recovery."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re
from uuid import uuid4
from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require
from nexus.flink_event_time import VERSION

CONNECTOR="3.3.0-1.20"
BROKER="apache/kafka:3.8.1"
CHECKS={"runtime_version","broker_end_offsets","full_offset_payload_parity","suffix_offset_payload_parity",
        "suffix_subset","partition_row_conservation"}


def expected(start):
    return [f"{p}|{i}|K{p}|{100*p+i+1}" for p in range(2) for i in range(start,6)]


def validate_outputs(version,client,ends,full,suffix):
    require(version==VERSION and isinstance(client,str) and re.fullmatch(r"\d+\.\d+\.\d+",client),"runtime version")
    require(ends==["END|0|6","END|1|6"],"broker end offsets")
    require(isinstance(full,list) and Counter(full)==Counter(expected(0)),"full offset/payload parity")
    require(isinstance(suffix,list) and Counter(suffix)==Counter(expected(3)),"suffix offset/payload parity")
    require(set(suffix)<set(full),"suffix subset")
    counts={str(p):sum(row.startswith(f"{p}|") for row in full) for p in range(2)}
    require(counts=={"0":6,"1":6} and len(full)==12 and len(suffix)==6,"partition conservation")
    return {"flink_version":version,"kafka_client_version":client,"broker_end_offsets":{"0":6,"1":6},
            "full_rows":len(full),"suffix_rows":len(suffix),"partition_rows":counts,
            "start_offsets":{"full":0,"suffix":3},"stop_offset_exclusive":6,
            "observed_full":sorted(full),"observed_suffix":sorted(suffix),"observed_ends":ends,
            "validation":dict.fromkeys(sorted(CHECKS),True)}


def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_flink_kafka" and r["status"]=="passed"
            and r["connector_version"]==CONNECTOR and r["broker_image"]==BROKER,"Kafka report identity")
    result=validate_outputs(r["flink_version"],r["kafka_client_version"],r["observed_ends"],
                            r["observed_full"],r["observed_suffix"])
    require(all(r[k]==v for k,v in result.items()),"Kafka report accounting")
    return True


def build_report(log,evidence):
    require(not evidence.exists() and log.stat().st_size<=8*1024*1024,"Kafka evidence budget")
    lines=log.read_text(encoding="utf-8").splitlines()
    require(lines.count("NEXUS_KAFKA_RAW_BEGIN")==1 and lines.count("NEXUS_KAFKA_RAW_END")==1,"Kafka markers")
    start,end=lines.index("NEXUS_KAFKA_RAW_BEGIN"),lines.index("NEXUS_KAFKA_RAW_END")
    raw=lines[start+1:end]
    require(len(raw)==22 and raw[0].startswith("VERSION|") and raw[1].startswith("KAFKA_CLIENT|"),"Kafka output shape")
    ends=[x for x in raw[2:] if x.startswith("END|")]
    full=[x[5:] for x in raw[2:] if x.startswith("FULL|")]
    suffix=[x[7:] for x in raw[2:] if x.startswith("SUFFIX|")]
    require(2+len(ends)+len(full)+len(suffix)==len(raw),"unknown Kafka output")
    report={"schema_version":1,"mode":"synthetic_flink_kafka","status":"passed","run_id":uuid4().hex,
            "completed_at":utc_now(),"engine":"Apache Flink KafkaSource bounded replay",
            "connector_version":CONNECTOR,"broker_image":BROKER,
            **validate_outputs(raw[0].split("|",1)[1],raw[1].split("|",1)[1],ends,full,suffix),
            "scope":"Two fresh bounded Flink jobs read actual Kafka partition offsets [0,6) and [3,6) on a two-partition synthetic topic. Exact payload and offset parity. Explicit offsets, not restored Kafka checkpoint offsets; no Kafka transactional sink, live ingestion, or end-to-end exactly-once claim."}
    validate_report(report)
    atomic_json(evidence,report)
    print("NEXUS_FLINK_KAFKA_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_FLINK_KAFKA_END")


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--log",type=Path,required=True)
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/flink_kafka.json"))
    a=p.parse_args()
    build_report(a.log,a.evidence)


if __name__=="__main__":
    main()
