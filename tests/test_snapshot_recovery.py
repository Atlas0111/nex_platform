import copy
import unittest
from nexus.partition_recovery import fixture,counts
from nexus.snapshot_recovery import PHASES,CHECKS,SCOPE,expected_pointer,validate_report

class SnapshotRecoveryTests(unittest.TestCase):
    def setUp(self):
        s={"initial":"123","corrected":"456"}
        self.report={"schema_version":1,"mode":"synthetic_snapshot_recovery","status":"passed","scope":SCOPE,
                     "spark_version":"3.5.5","iceberg_version":"1.8.1","trino_version":"480",
                     "snapshots":s,"retained_snapshots":["123","456"],"validation":dict.fromkeys(CHECKS,True),"phases":{}}
        for phase in PHASES:
            rows=fixture(phase!="rolled_back")
            self.report["phases"][phase]={"snapshot_id":expected_pointer(s,phase),"spark_rows":rows,
                "trino_rows":copy.deepcopy(rows),"partition_counts":counts(rows),"visibility_attempts":1,"visibility_seconds":0.1}
    def test_expected_recovery(self):
        self.assertTrue(validate_report(self.report))
    def test_pointer_did_not_rollback(self):
        self.report["phases"]["rolled_back"]["snapshot_id"]="456"
        with self.assertRaises(ValueError):
            validate_report(self.report)
    def test_stale_trino_read(self):
        self.report["phases"]["restored"]["trino_rows"]=fixture()
        with self.assertRaises(ValueError):
            validate_report(self.report)
    def test_lost_history(self):
        self.report["retained_snapshots"]=["456"]
        with self.assertRaises(ValueError):
            validate_report(self.report)
