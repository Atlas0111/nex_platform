import copy
import unittest
from nexus.release_index import ROOT,load,build,validate_index

SNAP=load(ROOT/"frontend/data/snapshot.json")
DEFS=load(ROOT/"contracts/release_capabilities.json")


class ReleaseIndexTests(unittest.TestCase):
    def test_actual_registry(self):
        r=validate_index(SNAP)
        self.assertEqual(len(r["capabilities"]),12)
        self.assertEqual(r["stage"],"candidate")

    def test_missing_report(self):
        s=copy.deepcopy(SNAP)
        s["object_storage_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_unindexed_run(self):
        s=copy.deepcopy(SNAP)
        s["runs"].append({**s["runs"][-1],"run_id":"extra"})
        with self.assertRaisesRegex(ValueError,"unindexed run"):
            build(s,DEFS)

    def test_mismatched_provenance(self):
        s=copy.deepcopy(SNAP)
        s["object_storage_runs"][0]["workflow_run_id"]+=1
        with self.assertRaisesRegex(ValueError,"provenance mismatch"):
            build(s,DEFS)

    def test_tampered_release_index(self):
        s=copy.deepcopy(SNAP)
        s["release_index"]["stage"]="released"
        with self.assertRaisesRegex(ValueError,"registry differs"):
            validate_index(s)

    def test_duplicate_report(self):
        s=copy.deepcopy(SNAP)
        s["object_storage_runs"].append(s["object_storage_runs"][0])
        with self.assertRaisesRegex(ValueError,"duplicate report"):
            build(s,DEFS)

    def test_stale_latest_run(self):
        s=copy.deepcopy(SNAP)
        s["last_completed_run"]=s["runs"][0]["completed_at"]
        with self.assertRaisesRegex(ValueError,"latest timestamp"):
            build(s,DEFS)

    def test_missing_capability(self):
        with self.assertRaisesRegex(ValueError,"capability coverage"):
            build(SNAP,DEFS[:-1])
