import hashlib
import io
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from zipfile import ZipFile
from nexus.ingestion import ingest, archive_name
from nexus.etl import transform, export_evidence, plan

DAY = date(2025,1,2)
SYMBOL = "BTCUSDT"
ROW = "1,100.123456789012345678,0.01,10,11,1735776000000000,true,true\n"


def fixture(rows, member=None, bad_hash=False):
    name = archive_name(SYMBOL,DAY)
    buffer = io.BytesIO()
    with ZipFile(buffer,"w") as z:
        z.writestr(member or name.replace(".zip",".csv"),rows)
    raw = buffer.getvalue()
    calls = []
    def fetch(url,limit):
        calls.append(url)
        if url.endswith(".CHECKSUM"):
            return f"{'0'*64 if bad_hash else hashlib.sha256(raw).hexdigest()}  {name}\n".encode()
        return raw
    return fetch,calls


class ETLTests(unittest.TestCase):
    def test_bad_checksum(self):
        with tempfile.TemporaryDirectory() as root:
            fetch,_ = fixture(ROW,bad_hash=True)
            with self.assertRaisesRegex(ValueError,"checksum"):
                ingest(root,SYMBOL,DAY,fetch)
            self.assertFalse(list(Path(root).rglob("source.zip")))

    def test_unsafe_zip(self):
        with tempfile.TemporaryDirectory() as root:
            fetch,_ = fixture(ROW,member="../unsafe.csv")
            with self.assertRaisesRegex(ValueError,"member"):
                ingest(root,SYMBOL,DAY,fetch)

    def test_versioned_ingest(self):
        with tempfile.TemporaryDirectory() as root:
            fetch,calls = fixture(ROW)
            first = ingest(root,SYMBOL,DAY,fetch)
            second = ingest(root,SYMBOL,DAY,fetch)
            self.assertEqual(first["sha256"],second["sha256"])
            self.assertEqual(len([u for u in calls if u.endswith(".zip")]),1)
            corrected,_ = fixture(ROW.replace("100.123456789012345678","101"))
            third = ingest(root,SYMBOL,DAY,corrected)
            self.assertNotEqual(first["sha256"],third["sha256"])
            self.assertEqual(len(list(Path(root).rglob("source.zip"))),2)

    def test_backfill_limit(self):
        self.assertEqual(len(plan([SYMBOL],DAY,DAY)),1)
        with self.assertRaises(ValueError):
            plan([SYMBOL],DAY,date(2025,2,1))

    def test_parquet_and_idempotency(self):
        import pyarrow.parquet as pq
        from decimal import Decimal
        with tempfile.TemporaryDirectory() as root:
            fetch,_ = fixture(ROW+ROW.replace("0.01,","0.0100,"))
            m = ingest(root,SYMBOL,DAY,fetch)
            a = transform(root,m)
            b = transform(root,m)
            self.assertEqual((a["input_rows"],a["output_rows"],a["duplicates"]),(2,1,1))
            self.assertTrue(b["cache_hit"])
            self.assertEqual(a["generation"],b["generation"])
            t = pq.ParquetFile(Path(root)/a["parquet_path"]).read()
            self.assertEqual(t["price"][0].as_py(),Decimal("100.123456789012345678"))
            self.assertEqual(t["event_time"][0].as_py().year,2025)
            s = export_evidence([a],Path(root)/"evidence.json",mode="offline_fixture",orchestrator="cli",run_id="test")
            self.assertEqual(s["metrics"]["records_processed"],2)
            self.assertEqual(s["execution_mode"],"offline_fixture")
            self.assertIsNone(s["metrics"]["pipeline_success_rate"])

    def test_conflict_preserves_current(self):
        with tempfile.TemporaryDirectory() as root:
            fetch,_ = fixture(ROW)
            first = transform(root,ingest(root,SYMBOL,DAY,fetch))
            corrected,_ = fixture(ROW+ROW.replace("0.01,","0.02,"))
            with self.assertRaisesRegex(ValueError,"conflicting"):
                transform(root,ingest(root,SYMBOL,DAY,corrected))
            self.assertEqual(json.loads(next(Path(root).rglob("current.json")).read_text())["generation"],first["generation"])

    def test_row_budget(self):
        with tempfile.TemporaryDirectory() as root:
            fetch,_ = fixture(ROW+ROW)
            with self.assertRaisesRegex(ValueError,"row budget"):
                transform(root,ingest(root,SYMBOL,DAY,fetch),max_rows=1)
            self.assertFalse(list(Path(root).rglob("current.json")))
