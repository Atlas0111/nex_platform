import tempfile
import unittest
from pathlib import Path
from nexus.source_adapters import collect,fixture,publish,normalize

class SourceAdapterTests(unittest.TestCase):
    def test_scoped_identity_and_units(self):
        rows,counts,failures=collect(fixture())
        self.assertFalse(failures)
        self.assertEqual(len(rows),6)
        self.assertEqual(counts["fixture_csv"]["duplicates"],1)
        self.assertEqual({r["event_time_us"] for r in rows if r["source"]=="fixture_csv"},
                         {r["event_time_us"] for r in rows if r["source"]=="fixture_jsonl"})

    def test_json_duplicate_fields_rejected(self):
        inputs=fixture()
        inputs["fixture_jsonl"]=b'{"event_id":1,"event_id":2}\n'
        self.assertTrue(collect(inputs)[2])

    def test_json_numeric_decimal_rejected(self):
        with self.assertRaises(ValueError):
            normalize("fixture_jsonl",{"event_id":1,"instrument":"BTCUSDT","timestamp_us":1735776000000000,
                       "price":10.1,"size":"1"})

    def test_invalid_batch_does_not_replace_pointer(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            inputs=fixture()
            manifest,cached=publish(root,inputs)
            self.assertFalse(cached)
            self.assertEqual(publish(root,inputs),(manifest,True))
            before=(root/"current.json").read_bytes()
            bad={**inputs,"fixture_jsonl":b'{}\n'}
            with self.assertRaisesRegex(ValueError,"source batch rejected"):
                publish(root,bad)
            self.assertEqual((root/"current.json").read_bytes(),before)
            self.assertEqual(len(list((root/"quarantine").glob("*.json"))),1)
