"""Deterministic replay selection, exact batch oracle and transactional sink."""
from collections import defaultdict
from decimal import Decimal, localcontext
import hashlib
import json
from pathlib import Path
import sqlite3

MINUTE_US = 60_000_000
WATERMARK_US = 10 * MINUTE_US
FIELDS = ("symbol", "agg_trade_id", "price", "quantity", "first_trade_id",
          "last_trade_id", "event_time_us", "buyer_is_maker", "best_price_match", "archive_sha256")


def event_payload(row):
    result = {k: row[k] for k in FIELDS}
    for k in ("price", "quantity"):
        result[k] = format(Decimal(result[k]), "f")
    return result


def select_phases(parquet_path, sample_size=50_000):
    """First and last equal-sized slices from one validated Silver partition."""
    import pyarrow.parquet as pq
    if sample_size < 4 or sample_size > 100_000 or sample_size % 2:
        raise ValueError("sample_size must be even and between 4 and 100000")
    half = sample_size // 2
    pf = pq.ParquetFile(parquet_path)
    if pf.metadata.num_rows < sample_size:
        raise ValueError("archive too small for disjoint replay slices")
    head, tail = [], []
    for batch in pf.iter_batches(batch_size=25_000, columns=list(FIELDS)):
        if len(head) < half:
            head.extend(batch.slice(0, min(half-len(head), batch.num_rows)).to_pylist())
        tail = (tail + batch.slice(max(0, batch.num_rows-half)).to_pylist())[-half:]
    early, later = sorted(head, key=event_key), sorted(tail, key=event_key)
    return validate_phases([event_payload(r) for r in early[1:]],
                           [event_payload(r) for r in later], event_payload(early[0]))


def event_key(row):
    return row["event_time_us"], row["agg_trade_id"]


def validate_phases(early, later, late):
    if not early or not later:
        raise ValueError("both normal phases must contain events")
    rows = early + later + [late]
    if len({(r["symbol"], r["agg_trade_id"]) for r in rows}) != len(rows):
        raise ValueError("replay slices must have disjoint canonical event keys")
    if max(r["event_time_us"] for r in early) > min(r["event_time_us"] for r in later):
        raise ValueError("source slice order incompatible with replay")
    late_end = (late["event_time_us"] // MINUTE_US + 1) * MINUTE_US
    if late_end >= max(r["event_time_us"] for r in later) - WATERMARK_US:
        raise ValueError("insufficient event-time separation for late-data test")
    return early, later, late


def oracle(events):
    """Independent exact-decimal, one-minute batch aggregation."""
    counts = defaultdict(int)
    totals = defaultdict(Decimal)
    with localcontext() as ctx:
        ctx.prec = 70
        for row in events:
            key = (row["symbol"], row["event_time_us"] // MINUTE_US * MINUTE_US)
            counts[key] += 1
            totals[key] += Decimal(row["quantity"])
        return sorted((s, w, counts[(s,w)], format(totals[(s,w)], ".18f")) for s,w in counts)


class WindowSink:
    """Atomic window upsert + batch ledger; same batch ID must carry same output."""
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.path) as db:
            db.execute("CREATE TABLE IF NOT EXISTS windows (symbol TEXT, start_us INTEGER, events INTEGER, quantity TEXT, PRIMARY KEY(symbol,start_us))")
            db.execute("CREATE TABLE IF NOT EXISTS batches (batch_id INTEGER PRIMARY KEY, digest TEXT NOT NULL, output_rows INTEGER NOT NULL, replay_attempts INTEGER NOT NULL DEFAULT 0)")

    def apply(self, batch_id, rows):
        rows = sorted(tuple(r) for r in rows)
        if len({(r[0],r[1]) for r in rows}) != len(rows):
            raise ValueError("duplicate window keys in microbatch")
        digest = hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()
        with sqlite3.connect(self.path) as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT digest FROM batches WHERE batch_id=?", (batch_id,)).fetchone()
            if existing:
                if existing[0] != digest:
                    raise ValueError("conflicting replay for committed batch")
                db.execute("UPDATE batches SET replay_attempts=replay_attempts+1 WHERE batch_id=?", (batch_id,))
                return False
            db.executemany("INSERT INTO windows VALUES (?,?,?,?) ON CONFLICT(symbol,start_us) DO UPDATE SET events=excluded.events,quantity=excluded.quantity", rows)
            db.execute("INSERT INTO batches(batch_id,digest,output_rows) VALUES (?,?,?)",(batch_id,digest,len(rows)))
            return True

    def rows(self):
        with sqlite3.connect(self.path) as db:
            return db.execute("SELECT symbol,start_us,events,quantity FROM windows ORDER BY symbol,start_us").fetchall()

    def ledger(self):
        with sqlite3.connect(self.path) as db:
            return [{"batch_id": b, "output_rows": n, "replay_attempts": r}
                    for b,n,r in db.execute("SELECT batch_id,output_rows,replay_attempts FROM batches ORDER BY batch_id")]
