"""Checksum-verified, versioned Binance daily archives."""
import hashlib
import io
import json
import os
import random
import re
import tempfile
import time
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
from uuid import uuid4
from zipfile import ZipFile

BASE = "https://data.binance.vision/data/spot/daily/aggTrades"
MAX_ZIP = 256 * 1024**2
MAX_CSV = 2 * 1024**3


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def atomic_bytes(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
    try:
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def atomic_json(path, data):
    atomic_bytes(path, (json.dumps(data, indent=2, sort_keys=True) + "\n").encode())


def archive_name(symbol, day):
    if not re.fullmatch(r"[A-Z0-9]{2,24}", symbol) or not isinstance(day, date):
        raise ValueError("invalid symbol or date")
    return f"{symbol}-aggTrades-{day.isoformat()}.zip"


def fetch_bytes(url, limit, attempts=3):
    for attempt in range(attempts):
        try:
            with urlopen(url, timeout=30) as r:
                data = r.read(limit+1)
                if len(data) > limit:
                    raise ValueError("download exceeds byte budget")
                return data
        except HTTPError as exc:
            if exc.code not in (408,429,500,502,503,504) or attempt == attempts-1:
                raise
            header = exc.headers.get("Retry-After")
            delay = 2**attempt + random.random()
            if header:
                from email.utils import parsedate_to_datetime
                try:
                    delay = float(header)
                except ValueError:
                    try:
                        delay = (parsedate_to_datetime(header)-datetime.now(timezone.utc)).total_seconds()
                    except (TypeError,ValueError):
                        pass
            if delay > 60:
                raise RuntimeError("Retry-After exceeds retry budget") from exc
            time.sleep(max(0,delay))
        except (URLError, TimeoutError, ConnectionError):
            if attempt == attempts-1:
                raise
            time.sleep(2**attempt + random.random())


def expected_hash(data, name):
    parts = data.decode("ascii").strip().split()
    if len(parts)!=2 or not re.fullmatch(r"[a-fA-F0-9]{64}",parts[0]) or parts[1].lstrip("*")!=name:
        raise ValueError("invalid checksum manifest")
    return parts[0].lower()


def csv_member(z, name):
    members = z.infolist()
    if len(members)!=1 or members[0].filename!=name.removesuffix(".zip")+".csv":
        raise ValueError("unexpected archive member")
    info = members[0]
    if info.is_dir() or info.file_size>MAX_CSV or info.flag_bits&1:
        raise ValueError("unsafe archive")
    return info


def ingest(root, symbol, day, fetch=fetch_bytes):
    root = Path(root)
    name = archive_name(symbol, day)
    url = f"{BASE}/{symbol}/{name}"
    partition = root/"bronze"/"binance"/"spot"/"aggTrades"/f"symbol={symbol}"/f"date={day}"
    attempt = partition/"attempts"/(uuid4().hex+".json")
    try:
        digest = expected_hash(fetch(url+".CHECKSUM",4096),name)
        target = partition/f"sha256={digest}"/"source.zip"
        cached = target.exists()
        raw = target.read_bytes() if cached else fetch(url,MAX_ZIP)
        if len(raw)>MAX_ZIP or hashlib.sha256(raw).hexdigest()!=digest:
            raise ValueError("archive checksum mismatch")
        with ZipFile(io.BytesIO(raw)) as z:
            csv_member(z,name)
        if not cached:
            atomic_bytes(target,raw)
        m = {"symbol":symbol,"source_date":str(day),"source_url":url,"sha256":digest,
             "expected_sha256":digest,"bytes":len(raw),"archive_path":str(target.relative_to(root)),
             "verified_at":utc_now()}
        if not (target.parent/"manifest.json").exists():
            atomic_json(target.parent/"manifest.json",m)
        atomic_json(attempt,{**m,"status":"verified","cache_hit":cached})
        return m
    except Exception as exc:
        atomic_json(attempt,{"symbol":symbol,"source_date":str(day),"status":"failed",
                             "error_type":type(exc).__name__,"at":utc_now()})
        raise
