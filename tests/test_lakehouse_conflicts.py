import unittest
from nexus.lakehouse_conflicts import validate_conflicts


class ConflictTests(unittest.TestCase):
    def report(self):
        return {"base_rows":4,"winning_rows":6,"recovered_rows":6,"conflict_rejected":True,
                "winner_preserved":True,"fresh_commit":True,"parity":{"only_actual":0,"only_expected":0}}

    def test_valid(self):
        self.assertTrue(validate_conflicts(self.report()))

    def test_stale_commit(self):
        r=self.report()
        r["conflict_rejected"]=False
        with self.assertRaisesRegex(ValueError,"conflict handling"):
            validate_conflicts(r)

    def test_lost_concurrent_append(self):
        r=self.report()
        r["recovered_rows"]=4
        with self.assertRaisesRegex(ValueError,"row accounting"):
            validate_conflicts(r)
