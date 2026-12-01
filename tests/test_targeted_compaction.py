import copy
import hashlib
import unittest
from nexus.partition_recovery import counts,fixture
from nexus.targeted_compaction import KEY,validate_inventory

def entry(name,rows=1):
    return {"id":hashlib.sha256(name.encode()).hexdigest(),"rows":rows,"bytes":100}

class TargetedCompactionTests(unittest.TestCase):
    def setUp(self):
        self.before={k:[entry(k+str(i)) for i in range(4)] for k in counts(fixture())}
        self.after=copy.deepcopy(self.before)
        self.after[KEY]=[entry("compacted",4)]

    def test_expected_reduction(self):
        report=validate_inventory(self.before,self.after)
        self.assertEqual((report["before_files"],report["after_files"]),(24,21))
        self.assertEqual((report["target_before"],report["target_after"]),(4,1))

    def test_untouched_change_fails(self):
        key=next(k for k in self.after if k!=KEY)
        self.after[key][0]=entry("unexpected")
        with self.assertRaises(ValueError):
            validate_inventory(self.before,self.after)

    def test_data_loss_fails(self):
        self.after[KEY][0]["rows"]=3
        with self.assertRaises(ValueError):
            validate_inventory(self.before,self.after)
