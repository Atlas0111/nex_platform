import copy
import tempfile
import unittest
from pathlib import Path

from nexus.backfill_lab import DEFAULT_PARTITIONS, VALIDATIONS, fixture_fetch, validate_backfill_report
from nexus.ingestion import ingest
from nexus.etl import transform


class BackfillTests(unittest.TestCase):
    def test_fixture_generation_and_scope(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            results=[]
            for symbol,day in DEFAULT_PARTITIONS:
                result=transform(root,ingest(root,symbol,day,fixture_fetch(symbol,day)))
                self.assertEqual(result["output_rows"],4)
                results.append(result)
            symbol,day=DEFAULT_PARTITIONS[0]
            updated=transform(root,ingest(root,symbol,day,fixture_fetch(symbol,day,True)))
            self.assertEqual(updated["output_rows"],3)
            self.assertNotEqual(updated["generation"],results[0]["generation"])
            self.assertTrue((root/results[0]["parquet_path"]).exists())
            for other in results[1:]:
                self.assertTrue((root/other["parquet_path"]).exists())

    def report(self):
        parts=[dict(symbol=s,source_date=str(d),sha256="a"*64,generation="b"*64,
                    input_rows=4,output_rows=4,duplicates=0,rejected_rows=0,minute_rows=4,daily_rows=1)
               for s,d in DEFAULT_PARTITIONS]
        return {"schema_version":1,"status":"passed","mode":"historical_batch",
                "partitions":parts,"totals":{"fact_rows":12,"minute_rows":12,"daily_rows":3},
                "builds":[dict(phase=p,models_passed=4,tests_passed=12,seconds=1) for p in
                          ("initial","append_1","append_2","recovery")],
                "validation":dict.fromkeys(VALIDATIONS,True),
                "refresh":{"kind":"identical_source_refresh","old_sha256":"a"*64,"new_sha256":"a"*64,
                           "old_generation":"b"*64,"new_generation":"b"*64,
                           "old_rows":4,"new_rows":4,"old_minute_rows":4,"new_minute_rows":4,"unaffected_partitions":2}}

    def test_report_gate(self):
        self.assertTrue(validate_backfill_report(self.report()))

    def test_missing_partition(self):
        r=self.report()
        r["partitions"].pop()
        with self.assertRaisesRegex(ValueError,"partition coverage"):
            validate_backfill_report(r)

    def test_wrong_total(self):
        r=self.report()
        r["totals"]["fact_rows"]+=1
        with self.assertRaisesRegex(ValueError,"backfill totals"):
            validate_backfill_report(r)

    def test_failed_validation(self):
        r=self.report()
        r["validation"]["all_gold_metrics"]=False
        with self.assertRaisesRegex(ValueError,"backfill validation"):
            validate_backfill_report(r)

    def test_changed_historical_source(self):
        r=self.report()
        r["refresh"]["old_sha256"]="c"*64
        with self.assertRaisesRegex(ValueError,"historical refresh"):
            validate_backfill_report(r)
