from decimal import Decimal
from pathlib import Path
import tempfile
import unittest

from nexus.storage_benchmark import sizes,run_scale,scan,filter_rows,equal,COLUMNS,validate_report


class StorageBenchmarkTests(unittest.TestCase):
    def fixture(self):
        import pyarrow as pa
        dec=pa.decimal128(38,18)
        return pa.table({"agg_trade_id":pa.array(range(64),type=pa.int64()),
                         "event_time_us":pa.array(range(100,164),type=pa.int64()),
                         "price":pa.array([Decimal("100.123456789012345678")]*64,type=dec),
                         "quantity":pa.array([Decimal("0.000000000000000001")]*64,type=dec)})

    def test_scale_budget(self):
        self.assertEqual(sizes(200),[200])
        self.assertEqual(sizes(1299165),[100000,500000,1299165])
        with self.assertRaisesRegex(ValueError,"row budget"):
            sizes(2000001)

    def test_layout_parity_and_pruning(self):
        with tempfile.TemporaryDirectory() as tmp:
            t=self.fixture()
            out=run_scale(t,Path(tmp)/"layouts",layouts=(("snappy",4),("zstd",16)),trials=1)
            self.assertTrue(out["exact_payload_parity"])
            self.assertEqual(out["rows"],64)
            self.assertEqual(out["predicate"]["result_rows"],4)
            self.assertEqual([x["row_groups"] for x in out["layouts"]],[16,4])
            self.assertTrue(all(x["eligible_row_groups"]<x["row_groups"] for x in out["layouts"]))
            self.assertTrue(all(x["eligible_rows"]>=4 for x in out["layouts"]))

    def test_exact_decimal_query(self):
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"data.parquet"
            t=self.fixture()
            pq.write_table(t,path,row_group_size=4)
            expected=filter_rows(t,115,120)
            self.assertTrue(equal(scan(path,"post_filter",115,120),expected))
            self.assertTrue(equal(scan(path,"predicate_pushdown",115,120),expected))
            self.assertEqual(expected["quantity"][0].as_py(),Decimal("0.000000000000000001"))

    def test_report_rejects_invalid_identity(self):
        with self.assertRaisesRegex(ValueError,"benchmark identity"):
            validate_report({"schema_version":1,"status":"failed","mode":"historical_batch"})
