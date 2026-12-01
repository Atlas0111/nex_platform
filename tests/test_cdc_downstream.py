import json
import tempfile
import unittest
from pathlib import Path

from nexus.cdc_state import Sink
from nexus.cdc_downstream import normalize_batch,batch_digest

A={"id":1,"symbol":"BTCUSDT","quantity_units":100,"revision":1}
B={**A,"quantity_units":110,"revision":2}

def event(offset,op,before=None,after=None,lsn=100):
    key=json.dumps({"id":(after or before)["id"]}).encode()
    value=json.dumps({"op":op,"before":before,"after":after,
                      "source":{"schema":"public","table":"market_config","lsn":lsn,"txId":1}}).encode()
    return offset,key,value


class DownstreamTests(unittest.TestCase):
    def test_replay_same_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"sink.db"
            s=Sink(path)
            try:
                records=[event(0,"r",after=A),event(1,"u",A,B,101)]
                expected=[(1,"BTCUSDT",110,2,2,0)]
                self.assertEqual(normalize_batch(records,s),expected)
                self.assertEqual(normalize_batch(records,s),expected)
                self.assertEqual(s.stats()["offset_replays"],2)
                self.assertEqual(s.rows(),[B])
            finally:
                s.close()

    def test_delete_and_tombstone(self):
        with tempfile.TemporaryDirectory() as tmp:
            s=Sink(Path(tmp)/"sink.db")
            try:
                normalize_batch([event(0,"r",after=A)],s)
                self.assertEqual(normalize_batch([event(1,"d",A,lsn=101),(2,b'{"id":1}',None)],s),
                                 [(1,"BTCUSDT",100,1,2,1)])
                self.assertEqual(s.rows(),[])
            finally:
                s.close()

    def test_new_offset_duplicate_is_not_mutation(self):
        with tempfile.TemporaryDirectory() as tmp:
            s=Sink(Path(tmp)/"sink.db")
            try:
                first=event(0,"c",after=A)
                normalize_batch([first],s)
                duplicate=(1,first[1],first[2])
                self.assertEqual(normalize_batch([duplicate],s),[])
                self.assertEqual(normalize_batch([duplicate],s),[])
            finally:
                s.close()

    def test_fingerprint_distinguishes_null(self):
        self.assertNotEqual(batch_digest([(0,b'k',None)]),batch_digest([(0,b'k',b'')]))
