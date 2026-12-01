import unittest
from nexus.partition_recovery import fixture,compare,counts,TARGET

class PartitionRecoveryTests(unittest.TestCase):
    def test_fixture_is_exactly_one_row_correction(self):
        original,corrected=fixture(),fixture(True)
        self.assertEqual(len(original),24)
        self.assertEqual(len(counts(original)),6)
        changed=[(a,b) for a,b in zip(original,corrected) if a!=b]
        self.assertEqual(len(changed),1)
        self.assertEqual(tuple(changed[0][0][:2]),TARGET)
        self.assertEqual(counts(original),counts(corrected))
        compare(original,list(reversed(original)))
        with self.assertRaises(ValueError):
            compare(original,corrected)

    def test_duplicate_and_missing_are_rejected(self):
        rows=fixture()
        with self.assertRaises(ValueError):
            compare(rows[:-1]+[rows[0]],rows)
        with self.assertRaises(ValueError):
            compare(rows[:-1],rows)

    def test_decimal_precision_is_not_rounded(self):
        rows=fixture()
        changed=[list(x) for x in rows]
        changed[0][4]="0.123456789012345679"
        with self.assertRaises(ValueError):
            compare(changed,rows)
