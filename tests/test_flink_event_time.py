import unittest
from nexus.flink_event_time import validate_outputs,validate_report,VERSION,EXPECTED_WINDOWS,EXPECTED_LATE


class FlinkEventTimeTests(unittest.TestCase):
    def observed(self):
        return EXPECTED_WINDOWS+EXPECTED_LATE

    def test_exact_output_and_conservation(self):
        r=validate_outputs(VERSION,self.observed())
        self.assertEqual((r["input_rows"],r["accepted_rows"],r["late_rows"]),(8,7,1))
        self.assertEqual((r["final_windows"],r["window_revisions"]),(5,1))
        self.assertEqual(r["input_quantity_units"],44)
        self.assertEqual(r["accepted_quantity_units"],35)

    def test_missing_revision(self):
        with self.assertRaisesRegex(ValueError,"revision multiset"):
            validate_outputs(VERSION,self.observed()[1:])

    def test_duplicate_late(self):
        with self.assertRaisesRegex(ValueError,"late multiset"):
            validate_outputs(VERSION,self.observed()+EXPECTED_LATE)

    def test_version_and_unknown_record(self):
        with self.assertRaisesRegex(ValueError,"runtime mismatch"):
            validate_outputs("0",self.observed())
        with self.assertRaisesRegex(ValueError,"unexpected"):
            validate_outputs(VERSION,self.observed()+["unknown"])

    def test_report_rejects_invented_count(self):
        r={"schema_version":1,"mode":"synthetic_flink_event_time","status":"passed",
           "flink_version":VERSION,"window_ms":10000,"out_of_order_ms":1000,"allowed_lateness_ms":5000,
           **validate_outputs(VERSION,self.observed())}
        self.assertTrue(validate_report(r))
        r["window_revisions"]=5
        with self.assertRaisesRegex(ValueError,"accounting"):
            validate_report(r)
