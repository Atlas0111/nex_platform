import copy
import json
import unittest
from nexus.release_receipts import ROOT,validate_receipts,validate_receipt,validate_distribution

SNAP=json.loads((ROOT/"frontend/data/snapshot.json").read_text())
REPORT=SNAP["object_storage_runs"][-1]
RUN=next(x for x in SNAP["runs"] if x["run_id"]==REPORT["run_id"])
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

    def pr_fixture(self):
        r=copy.deepcopy(RECEIPT)
        run=copy.deepcopy(RUN)
        report=copy.deepcopy(REPORT)
        run["mode"]=report["mode"]="synthetic_control_acceptance"
        report.update(head_sha=run["source_commit"],base_sha="a"*40,checkout_sha="b"*40,checkout_tree="c"*40)
        r["report"]=copy.deepcopy(report)
        r["workflow"]["event"]="pull_request"
        first=copy.deepcopy(r["jobs"][0])
        first["name"]="verify"
        second={**first,"id":first["id"]+1,"name":"merge-gate"}
        r["jobs"]=[first,second]
        r["integration"]={"pr_number":55,"merged_commit":"d"*40,"merged_tree":"c"*40,
            "checkout_parents":["a"*40,run["source_commit"]],
            "acceptance_step":{"name":"Integrated control-plane acceptance","job_id":first["id"],
                               "status":"completed","conclusion":"success"}}
        return r,run,report

    def test_joint_pr_receipt(self):
        validate_receipt(*self.pr_fixture())

    def test_pr_tree_drift(self):
        r,run,report=self.pr_fixture()
        r["integration"]["merged_tree"]="e"*40
        with self.assertRaisesRegex(ValueError,"merge tree"):
            validate_receipt(r,run,report)

    def test_pr_skipped_acceptance(self):
        r,run,report=self.pr_fixture()
        r["integration"]["acceptance_step"]["conclusion"]="skipped"
        with self.assertRaisesRegex(ValueError,"acceptance step"):
            validate_receipt(r,run,report)

    def test_other_mode_cannot_use_pr_receipt(self):
        r=copy.deepcopy(RECEIPT)
        r["workflow"]["event"]="pull_request"
        with self.assertRaisesRegex(ValueError,"PR receipt mode"):
            validate_receipt(r,RUN,REPORT)
