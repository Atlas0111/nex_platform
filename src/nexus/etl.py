"""Bounded Silver ETL with precise values, versioned Parquet and evidence."""
import argparse
import csv
from dataclasses import asdict
from datetime import date, timedelta, datetime, timezone
import fcntl
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import time
from uuid import uuid4
from zipfile import ZipFile
from nexus.contracts import normalize_row
from nexus.ingestion import archive_name, atomic_json, csv_member, ingest, utc_now

TRANSFORM_VERSION = "0.2.0"
CONTRACT_VERSION = "1.0.0"
MAX_ROWS = 5_000_000


def fingerprint(m):
    return hashlib.sha256(f"{m['sha256']}:{CONTRACT_VERSION}:{TRANSFORM_VERSION}".encode()).hexdigest()


def transform(root, m, max_rows=MAX_ROWS):
    import pyarrow as pa
    import pyarrow.parquet as pq
    root = Path(root)
    symbol, day = m["symbol"], date.fromisoformat(m["source_date"])
    name = archive_name(symbol,day)
    archive = root/m["archive_path"]
    expected = root/"bronze"/"binance"/"spot"/"aggTrades"/f"symbol={symbol}"/f"date={day}"/f"sha256={m['sha256']}"/"source.zip"
    if archive != expected or not archive.is_file():
        raise ValueError("invalid archive path")
    with archive.open("rb") as f:
        if hashlib.file_digest(f,"sha256").hexdigest()!=m["sha256"]:
            raise ValueError("archive checksum mismatch")
    partition = root/"silver"/f"symbol={symbol}"/f"date={day}"
    partition.mkdir(parents=True,exist_ok=True)
    started = time.perf_counter()
    gen = fingerprint(m)
    schema = pa.schema([
        ("venue",pa.string()),("market_type",pa.string()),("symbol",pa.string()),
        ("agg_trade_id",pa.int64()),("price",pa.decimal128(38,18)),("quantity",pa.decimal128(38,18)),
        ("first_trade_id",pa.int64()),("last_trade_id",pa.int64()),("event_time_us",pa.int64()),
        ("event_time",pa.timestamp("us",tz="UTC")),("event_date",pa.date32()),
        ("buyer_is_maker",pa.bool_()),("best_price_match",pa.bool_()),("archive_sha256",pa.string()),
        ("ingested_at",pa.timestamp("us",tz="UTC")),("run_id",pa.string())])
    with (partition/".lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        generation = partition/"generations"/gen
        committed = generation/"manifest.json"
        pointer = partition/"current.json"
        if committed.exists():
            result = json.loads(committed.read_text())
            p = root/result["parquet_path"]
            if not p.is_file() or pq.ParquetFile(p).metadata.num_rows!=result["output_rows"]:
                raise ValueError("invalid committed generation")
            if result["input_rows"]>max_rows:
                raise ValueError("cached generation exceeds budget")
            with p.open("rb") as f:
                if hashlib.file_digest(f,"sha256").hexdigest()!=result["parquet_sha256"]:
                    raise ValueError("committed parquet checksum mismatch")
            atomic_json(pointer,result)
            return {**result,"cache_hit":True,"duration_seconds":round(time.perf_counter()-started,6)}
        generation.mkdir(parents=True,exist_ok=True)
        run_id = uuid4().hex
        final = generation/"trades.parquet"
        count = duplicates = accepted = 0
        ingested_at = datetime.now(timezone.utc)
        try:
            with tempfile.TemporaryDirectory(dir=partition) as tmp:
                staged = Path(tmp)/"trades.parquet"
                db = sqlite3.connect(Path(tmp)/"keys.sqlite")
                try:
                    db.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
                    batch = []
                    with ZipFile(archive) as z, z.open(csv_member(z,name)) as raw, \
                            io.TextIOWrapper(raw,encoding="utf-8",newline="") as stream, \
                            pq.ParquetWriter(staged,schema,compression="zstd") as writer:
                        for row in csv.reader(stream,strict=True):
                            count += 1
                            if count>max_rows:
                                raise ValueError("partition exceeds row budget")
                            try:
                                event = normalize_row(row,symbol,day)
                            except ValueError as exc:
                                raise ValueError(f"row {count}: {exc}") from exc
                            def exact(d):
                                s = format(d,"f")
                                return s.rstrip("0").rstrip(".") if "." in s else s
                            payload = json.dumps([exact(event.price),exact(event.quantity),event.first_trade_id,
                                event.last_trade_id,event.event_time_us,event.buyer_is_maker,event.best_price_match])
                            old = db.execute("SELECT payload FROM events WHERE id=?",(event.agg_trade_id,)).fetchone()
                            if old:
                                if old[0]!=payload:
                                    raise ValueError(f"conflicting event key at row {count}")
                                duplicates += 1
                                continue
                            db.execute("INSERT INTO events VALUES (?,?)",(event.agg_trade_id,payload))
                            accepted += 1
                            batch.append({**asdict(event),"event_time":event.event_time_us,"event_date":day,
                                "archive_sha256":m["sha256"],"ingested_at":ingested_at,"run_id":run_id})
                            if len(batch)>=25000:
                                writer.write_table(pa.Table.from_pylist(batch,schema=schema))
                                batch.clear()
                                db.commit()
                        if batch:
                            writer.write_table(pa.Table.from_pylist(batch,schema=schema))
                    if not count or count!=accepted+duplicates or pq.ParquetFile(staged).metadata.num_rows!=accepted:
                        raise ValueError("row accounting failed or empty archive")
                    staged.replace(final)
                finally:
                    db.close()
            with final.open("rb") as f:
                parquet_hash = hashlib.file_digest(f,"sha256").hexdigest()
            result = {"run_id":run_id,"symbol":symbol,"source_date":str(day),"sha256":m["sha256"],
                "generation":gen,"contract_version":CONTRACT_VERSION,"transform_version":TRANSFORM_VERSION,
                "input_rows":count,"output_rows":accepted,"duplicates":duplicates,"rejected_rows":0,
                "parquet_bytes":final.stat().st_size,"archive_bytes":m["bytes"],"parquet_sha256":parquet_hash,
                "parquet_path":str(final.relative_to(root)),"completed_at":utc_now(),
                "duration_seconds":round(time.perf_counter()-started,6),"cache_hit":False,
                "quality_rules":["sha256_verified","schema","utc_date","positive_decimal","trade_id_order",
                    "unique_key","row_accounting","parquet_row_count"]}
            atomic_json(committed,result)
            atomic_json(pointer,result)
            return result
        except Exception as exc:
            atomic_json(partition/"failures"/(run_id+".json"),{"run_id":run_id,"generation":gen,
                "input_rows_seen":count,"error_type":type(exc).__name__,"status":"failed","at":utc_now()})
            raise


def export_evidence(results, output, *, mode, orchestrator, run_id):
    if not results or any(r["input_rows"]!=r["output_rows"]+r["duplicates"] or r["rejected_rows"] for r in results):
        raise ValueError("unvalidated results")
    fresh = [r for r in results if not r["cache_hit"]]
    seconds = sum(r["duration_seconds"] for r in fresh)
    count = sum(r["input_rows"] for r in fresh)
    modules = [{"name":n,"technology":t,"status":"not_run"} for n,t in [
        ("Data ingestion","Python / Parquet"),("Batch processing","Apache Spark"),
        ("Stream processing","Apache Kafka / Spark"),("Orchestration","Apache Airflow"),
        ("Warehouse","ClickHouse / dbt"),("Lakehouse","Apache Iceberg")]]
    modules[0].update(status="passed",run_id=run_id)
    if orchestrator=="airflow":
        modules[3].update(status="passed",run_id=run_id)
    partitions = [{k:r[k] for k in ("symbol","source_date","sha256","generation","input_rows","output_rows",
        "duplicates","rejected_rows","archive_bytes","parquet_bytes","duration_seconds","cache_hit","quality_rules")}
        for r in results]
    snapshot = {"schema_version":1,"last_completed_run":utc_now(),"execution_mode":mode,
        "metrics":{"records_processed":count,"pipeline_success_rate":None,
            "throughput_events_per_second":round(count/seconds,2) if seconds else None,
            "quality_pass_rate":100.0,"storage_bytes":sum(r["archive_bytes"]+r["parquet_bytes"] for r in results),
            "automated_tests":None},
        "modules":modules,"runs":[{"run_id":run_id,"mode":mode,"status":"passed","orchestrator":orchestrator,
            "partitions":partitions,"duration_seconds":round(seconds,6),"completed_at":utc_now()}]}
    atomic_json(output,snapshot)
    return snapshot


def plan(symbols,start,end):
    days = (end-start).days+1
    if not 1<=days<=7 or not 1<=len(symbols)<=3 or days*len(symbols)>7 or len(set(symbols))!=len(symbols):
        raise ValueError("backfill capped at seven unique symbol/date partitions")
    if end>=datetime.now(timezone.utc).date():
        raise ValueError("only complete UTC dates are supported")
    for symbol in symbols:
        archive_name(symbol,start)
    return [(s,start+timedelta(days=i)) for i in range(days) for s in symbols]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--symbols",nargs="+",required=True)
    p.add_argument("--start",type=date.fromisoformat,required=True)
    p.add_argument("--end",type=date.fromisoformat,required=True)
    p.add_argument("--root",type=Path,default=Path("data"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/snapshot.json"))
    a = p.parse_args()
    results = [transform(a.root,ingest(a.root,s,d)) for s,d in plan(a.symbols,a.start,a.end)]
    s = export_evidence(results,a.evidence,mode="historical_batch",orchestrator="cli",run_id=uuid4().hex)
    print(json.dumps(s["metrics"],sort_keys=True))


if __name__=="__main__":
    main()
