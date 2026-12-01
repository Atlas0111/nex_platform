import copy
import json
import unittest
from nexus.release_receipts import ROOT,validate_receipts,validate_receipt,validate_distribution

SNAP=json.loads((ROOT/"frontend/data/snapshot.json").read_text())
RUN=SNAP["runs"][-1]
REPORT=SNAP["object_storage_runs"][-1]
RECEIPT=json.loads((ROOT/"frontend/data/evidence"/(str(RUN["workflow_run_id"])+".json")).read_text())


class ReleaseReceiptTests(unittest.TestCase):
    def test_all_receipts(self):
        self.assertEqual(validate_receipts(SNAP),len(SNAP["runs"]))

    def test_changed_report_rejected(self):
        r=copy.deepcopy(RECEIPT)
        r["report"]["output_rows"]+=1
        with self.assertRaisesRegex(ValueError,"report differs"):
            validate_receipt(r,RUN,REPORT)

    def test_wrong_commit_rejected(self):
        r=copy.deepcopy(RECEIPT)
        r["workflow"]["head_sha"]="0"*40
        with self.assertRaisesRegex(ValueError,"workflow provenance"):
            validate_receipt(r,RUN,REPORT)

    def test_failed_job_rejected(self):
        r=copy.deepcopy(RECEIPT)
        r["jobs"][0]["conclusion"]="failure"
        with self.assertRaisesRegex(ValueError,"job provenance"):
            validate_receipt(r,RUN,REPORT)

    def test_invalid_chronology_rejected(self):
        r=copy.deepcopy(RECEIPT)
        r["workflow"]["run_started_at"]="2030-01-01T00:00:00Z"
        with self.assertRaisesRegex(ValueError,"chronology"):
            validate_receipt(r,RUN,REPORT)

    def test_distribution(self):
        self.assertEqual(validate_distribution()["schema_version"],1)
