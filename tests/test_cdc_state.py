import json
import tempfile
import unittest
from pathlib import Path
from nexus.cdc_state import Sink

def record(op,before=None,after=None,lsn=100):
    k=(after or before)["id"]
    return json.dumps({"id":k}).encode(),json.dumps({
        "op":op,"before":before,"after":after,
        "source":{"schema":"public","table":"market_config","lsn":lsn,"txId":42}
    }).encode()

A={"id":1,"symbol":"BTCUSDT","quantity_units":100,"revision":1}
B={**A,"quantity_units":110,"revision":2}


class CDCStateTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.path=Path(self.tmp.name)/"sink.db"
        self.s=Sink(self.path)
    def tearDown(self):
        self.s.close()
        self.tmp.cleanup()
    def test_snapshot_update_delete_tombstone(self):
        self.s.apply(0,*record("r",after=A))
        self.s.apply(1,*record("u",A,B,101))
        self.s.apply(2,*record("d",B,lsn=102))
        self.s.apply(3,b'{"id":1}',None)
        self.assertEqual(self.s.rows(),[])
        self.assertEqual(self.s.stats()["operations"],{"r":1,"c":0,"u":1,"d":1,"t":1})
    def test_durable_offset_replay(self):
        msg=record("r",after=A)
        self.s.apply(0,*msg)
        self.s.close()
        self.s=Sink(self.path)
        self.assertEqual(self.s.apply(0,*msg),"offset_replay")
        self.assertEqual(self.s.rows(),[A])
        self.assertEqual(self.s.next_offset(),1)
    def test_logical_duplicate_at_new_offset(self):
        msg=record("c",after=A)
        self.s.apply(0,*msg)
        self.assertEqual(self.s.apply(1,*msg),"logical_duplicate")
        self.assertEqual(self.s.stats()["logical_duplicates"],1)
    def test_conflicting_offset_rollback(self):
        self.s.apply(0,*record("r",after=A))
        with self.assertRaisesRegex(ValueError,"offset replay"):
            self.s.apply(0,*record("r",after=B))
        self.assertEqual(self.s.rows(),[A])
        self.assertEqual(self.s.next_offset(),1)
    def test_gap_rejected(self):
        with self.assertRaisesRegex(ValueError,"offset gap"):
            self.s.apply(1,*record("r",after=A))
        self.assertEqual(self.s.next_offset(),0)
    def test_before_mismatch_rolls_back(self):
        self.s.apply(0,*record("r",after=A))
        with self.assertRaisesRegex(ValueError,"before image mismatch"):
            self.s.apply(1,*record("u",{**A,"quantity_units":999},B,101))
        self.assertEqual(self.s.rows(),[A])
        self.assertEqual(self.s.next_offset(),1)
    def test_invalid_schema_rejected(self):
        with self.assertRaisesRegex(ValueError,"row schema"):
            self.s.apply(0,*record("r",after={**A,"unexpected":True}))
        self.assertEqual(self.s.next_offset(),0)


    def test_logical_conflict_rolls_back(self):
        self.s.apply(0,*record("c",after=A))
        with self.assertRaisesRegex(ValueError,"logical event payload conflict"):
            self.s.apply(1,*record("c",after=B))
        self.assertEqual(self.s.rows(),[A])
        self.assertEqual(self.s.next_offset(),1)
