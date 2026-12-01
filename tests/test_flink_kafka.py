import unittest
from nexus.flink_kafka import VERSION,expected,validate_outputs,validate_report,CONNECTOR,BROKER


class FlinkKafkaTests(unittest.TestCase):
    def result(self,full=None,suffix=None,ends=None):
        return validate_outputs(VERSION,"3.4.0",["END|0|6","END|1|6"] if ends is None else ends,
                                expected(0) if full is None else full,expected(3) if suffix is None else suffix)

    def test_valid(self):
        r=self.result()
        self.assertEqual((r["full_rows"],r["suffix_rows"]),(12,6))

    def test_missing_duplicate_and_corrupt(self):
        for rows in (expected(0)[:-1],expected(0)+expected(0)[:1],["0|0|K0|999"]+expected(0)[1:]):
            with self.assertRaises(ValueError):
                self.result(full=rows)

    def test_suffix_and_end_offset(self):
        with self.assertRaises(ValueError):
            self.result(suffix=expected(2))
        with self.assertRaises(ValueError):
            self.result(ends=["END|0|6","END|1|7"])

    def test_tamper(self):
        r={"schema_version":1,"status":"passed","mode":"synthetic_flink_kafka",
           "connector_version":CONNECTOR,"broker_image":BROKER,**self.result()}
        self.assertTrue(validate_report(r))
        r["full_rows"]=13
        with self.assertRaises(ValueError):
            validate_report(r)
