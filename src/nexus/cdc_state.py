"""Transactional offset ledger and strict CDC state materializer (single topic/partition)."""
import hashlib
import json
import sqlite3
from pathlib import Path

FIELDS=("id","symbol","quantity_units","revision")
OPS=("r","c","u","d","t")


def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True)


def row(value,key):
    if not isinstance(value,dict) or set(value)!=set(FIELDS):
        raise ValueError("unexpected row schema")
    if type(value["id"]) is not int or value["id"]!=key or key<=0:
        raise ValueError("invalid row key")
    if not isinstance(value["symbol"],str) or not value["symbol"] or len(value["symbol"])>24:
        raise ValueError("invalid symbol")
    if type(value["quantity_units"]) is not int or not 0<=value["quantity_units"]<2**63:
        raise ValueError("invalid quantity")
    if type(value["revision"]) is not int or value["revision"]<1:
        raise ValueError("invalid revision")
    return value


def decode(key_bytes,value_bytes):
    key=json.loads(key_bytes)
    if not isinstance(key,dict) or set(key)!={"id"} or type(key["id"]) is not int or key["id"]<=0:
        raise ValueError("invalid message key")
    key=key["id"]
    if value_bytes is None:
        return key,"t",None,None,None,None
    value=json.loads(value_bytes)
    op=value["op"]
    if op not in OPS[:-1]:
        raise ValueError("unsupported CDC operation")
    source=value["source"]
    if source["schema"]!="public" or source["table"]!="market_config":
        raise ValueError("unexpected source relation")
    lsn,tx=source["lsn"],source["txId"]
    if type(lsn) is not int or lsn<0 or (op!="r" and type(tx) is not int):
        raise ValueError("missing WAL provenance")
    before,after=value["before"],value["after"]
    if op in ("r","c"):
        if before is not None:
            raise ValueError("unexpected before image")
        after=row(after,key)
    elif op=="u":
        before,after=row(before,key),row(after,key)
        if after["revision"]!=before["revision"]+1:
            raise ValueError("revision did not increment")
    else:
        before=row(before,key)
        if after is not None:
            raise ValueError("unexpected delete image")
    return key,op,before,after,lsn,tx


class Sink:
    def __init__(self,path):
        Path(path).parent.mkdir(parents=True,exist_ok=True)
        self.db=sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY,payload TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS ledger(offset INTEGER PRIMARY KEY,digest TEXT NOT NULL,
             op TEXT NOT NULL,lsn INTEGER,logical_duplicate INTEGER NOT NULL);
          CREATE TABLE IF NOT EXISTS source_events(identity TEXT PRIMARY KEY,digest TEXT NOT NULL,
             op TEXT NOT NULL,lsn INTEGER NOT NULL);
          CREATE TABLE IF NOT EXISTS cursor(id INTEGER PRIMARY KEY CHECK(id=1),next_offset INTEGER NOT NULL,
             replay_attempts INTEGER NOT NULL);
          INSERT OR IGNORE INTO cursor VALUES(1,0,0);
        """)
        self.db.commit()

    def close(self):
        self.db.close()

    def next_offset(self):
        return self.db.execute("SELECT next_offset FROM cursor WHERE id=1").fetchone()[0]

    def apply(self,offset,key_bytes,value_bytes):
        if type(offset) is not int or offset<0:
            raise ValueError("invalid offset")
        # Encode lengths to separate null from an empty value and preserve exact record bytes.
        raw=canonical([key_bytes.hex(),None if value_bytes is None else value_bytes.hex()])
        digest=hashlib.sha256(raw.encode()).hexdigest()
        key,op,before,after,lsn,tx=decode(key_bytes,value_bytes)
        with self.db:
            current=self.next_offset()
            if offset<current:
                old=self.db.execute("SELECT digest FROM ledger WHERE offset=?",(offset,)).fetchone()
                if old!=(digest,):
                    raise ValueError("offset replay payload conflict")
                self.db.execute("UPDATE cursor SET replay_attempts=replay_attempts+1 WHERE id=1")
                return "offset_replay"
            if offset!=current:
                raise ValueError("offset gap")
            duplicate=0
            if op!="t":
                identity=canonical([lsn,tx,op,key])
                payload=canonical([before,after])
                existing=self.db.execute("SELECT digest FROM source_events WHERE identity=?",(identity,)).fetchone()
                if existing:
                    if existing!=(payload,):
                        raise ValueError("logical event payload conflict")
                    duplicate=1
                else:
                    old=self.db.execute("SELECT payload FROM state WHERE id=?",(key,)).fetchone()
                    expected=canonical(before) if before is not None else None
                    if (old[0] if old else None)!=expected:
                        raise ValueError("before image mismatch")
                    if op=="d":
                        self.db.execute("DELETE FROM state WHERE id=?",(key,))
                    else:
                        self.db.execute("INSERT INTO state VALUES(?,?) ON CONFLICT(id) DO UPDATE SET payload=excluded.payload",
                                        (key,canonical(after)))
                    self.db.execute("INSERT INTO source_events VALUES(?,?,?,?)",(identity,payload,op,lsn))
            self.db.execute("INSERT INTO ledger VALUES(?,?,?,?,?)",(offset,digest,op,lsn,duplicate))
            self.db.execute("UPDATE cursor SET next_offset=? WHERE id=1",(offset+1,))
            return "logical_duplicate" if duplicate else "applied"

    def rows(self):
        return [json.loads(r[0]) for r in self.db.execute("SELECT payload FROM state ORDER BY id")]

    def stats(self):
        ops={k:0 for k in OPS}
        for op,n in self.db.execute("SELECT op,count(*) FROM source_events GROUP BY op"):
            ops[op]=n
        ops["t"]=self.db.execute("SELECT count(*) FROM ledger WHERE op='t'").fetchone()[0]
        count,duplicates=self.db.execute("SELECT count(*),coalesce(sum(logical_duplicate),0) FROM ledger").fetchone()
        replay=self.db.execute("SELECT replay_attempts FROM cursor WHERE id=1").fetchone()[0]
        lo,hi=self.db.execute("SELECT min(lsn),max(lsn) FROM source_events WHERE op!='r'").fetchone()
        return {"operations":ops,"records":count,"logical_duplicates":duplicates,
                "offset_replays":replay,"next_offset":self.next_offset(),"wal_lsn_min":lo,"wal_lsn_max":hi}
