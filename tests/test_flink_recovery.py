import unittest
from nexus.flink_recovery import VERSION,EXPECTED,validate_outputs,validate_report


class FlinkRecoveryTests(unittest.TestCase):
    def result(self,fail=None,restore=None,outputs=None):
        return validate_outputs(VERSION,["NEXUS_RECOVERY_INJECTED|2|4|0"] if fail is None else fail,
                                ["NEXUS_RECOVERY_RESTORED|4|1"] if restore is None else restore,
                                EXPECTED if outputs is None else outputs)

    def test_valid(self):
        r=self.result()
        self.assertEqual((r["restored_offset"],r["recovered_rows"],r["quantity_units"]),(4,8,44))
        self.assertEqual(r["keyed_results"]["A"]["quantity_units"],20)

    def test_missing_checkpoint(self):
        for marker in ([],["NEXUS_RECOVERY_INJECTED|0|4|0"],["NEXUS_RECOVERY_INJECTED|2|3|0"]):
            with self.assertRaises(ValueError):
                self.result(fail=marker)

    def test_wrong_offset(self):
        for marker in ([],["NEXUS_RECOVERY_RESTORED|0|1"],["NEXUS_RECOVERY_RESTORED|4|0"]):
            with self.assertRaises(ValueError):
                self.result(restore=marker)

    def test_duplicate_or_lost_state(self):
        for output in (EXPECTED+EXPECTED[:1],EXPECTED[:1],["R|A|2|14|7|1",EXPECTED[1]]):
            with self.assertRaisesRegex(ValueError,"keyed state"):
                self.result(outputs=output)

    def test_tampered_report(self):
        r={"schema_version":1,"status":"passed","mode":"synthetic_flink_recovery","flink_version":VERSION,
           "checkpoint_storage":"local_filesystem","checkpoint_interval_ms":200,"parallelism":1,**self.result()}
        self.assertTrue(validate_report(r))
        r["recovered_rows"]=9
        with self.assertRaisesRegex(ValueError,"accounting"):
            validate_report(r)
