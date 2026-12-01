import unittest
from nexus.lakehouse_pruning import validate_pruning


class PruningTests(unittest.TestCase):
    def report(self):
        return {"rows":24,"matched_rows":6,"all_files":4,"candidate_files":1,
                "candidate_subset":True,"parity":{"only_filtered":0,"only_expected":0}}

    def test_valid(self):
        self.assertTrue(validate_pruning(self.report()))

    def test_no_pruning(self):
        r=self.report()
        r["candidate_files"]=4
        with self.assertRaisesRegex(ValueError,"file accounting"):
            validate_pruning(r)

    def test_parity_rejection(self):
        r=self.report()
        r["parity"]["only_filtered"]=1
        with self.assertRaisesRegex(ValueError,"row parity"):
            validate_pruning(r)
