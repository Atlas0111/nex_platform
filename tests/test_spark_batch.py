import importlib.util
import unittest
from datetime import date
from decimal import Decimal

HAS_SPARK = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(HAS_SPARK, "Spark tests run in the separate Java/PySpark CI job")
class SparkContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from nexus.spark_batch import session
        cls.spark = session(2)
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def normalize(self, rows, day=date(2025, 1, 2)):
        from nexus.spark_batch import normalize
        df = self.spark.createDataFrame([(r,) for r in rows], ["value"])
        return normalize(self.spark, df, "BTCUSDT", day, "a"*64)

    def test_exact_duplicate_and_decimal(self):
        row = "1,100.123456789012345678,0.01,10,11,1735776000000000,true,true"
        frame, counts = self.normalize([row, row.replace("0.01,", "0.0100,")])
        try:
            self.assertEqual(counts["duplicates"], 1)
            self.assertEqual(counts["output_rows"], 1)
            self.assertEqual(frame.first().price, Decimal("100.123456789012345678"))
        finally:
            frame.unpersist()

    def test_millisecond_timestamp(self):
        frame, _ = self.normalize(["1,1,1,1,1,1704067200000,false,true"], date(2024, 1, 1))
        try:
            self.assertEqual(frame.first().event_time_us, 1704067200000000)
        finally:
            frame.unpersist()

    def test_invalid_precision_and_width(self):
        for row in ["1,1.0000000000000000001,1,1,1,1735776000000000,true,true",
                    "1,1,1,1,1,1735776000000000,true"]:
            with self.assertRaisesRegex(ValueError, "invalid source"):
                self.normalize([row])

    def test_conflicting_key(self):
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.normalize(["1,1,1,1,1,1735776000000000,true,true",
                            "1,2,1,1,1,1735776000000000,true,true"])

    def test_bidirectional_reconciliation(self):
        from nexus.spark_batch import reconcile
        frame, _ = self.normalize(["1,1,1,1,1,1735776000000000,true,true"])
        try:
            self.assertEqual(reconcile(frame, frame)["status"], "passed")
            with self.assertRaisesRegex(ValueError, "canonical mismatch"):
                reconcile(frame, frame.filter("agg_trade_id=2"))
        finally:
            frame.unpersist()
