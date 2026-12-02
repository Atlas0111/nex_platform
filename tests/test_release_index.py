import copy
import unittest
from nexus.release_index import ROOT,load,build,validate_index,validate_guide

SNAP=load(ROOT/"frontend/data/snapshot.json")
DEFS=load(ROOT/"contracts/release_capabilities.json")


class ReleaseIndexTests(unittest.TestCase):
    def test_actual_registry(self):
        r=validate_index(SNAP)
        self.assertEqual(len(r["capabilities"]),26)
        self.assertEqual(r["target_version"],"5.6.0")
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

    def test_remote_report_required(self):
        s=copy.deepcopy(SNAP)
        s["remote_lakehouse_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_maintenance_report_required(self):
        s=copy.deepcopy(SNAP)
        s["lakehouse_maintenance_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_serving_report_required(self):
        s=copy.deepcopy(SNAP)
        s["trino_serving_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_flink_event_time_report_required(self):
        s=copy.deepcopy(SNAP)
        s["flink_event_time_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_flink_recovery_report_required(self):
        s=copy.deepcopy(SNAP)
        s["flink_recovery_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_flink_kafka_report_required(self):
        s=copy.deepcopy(SNAP)
        s["flink_kafka_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_terraform_report_required(self):
        s=copy.deepcopy(SNAP)
        s["terraform_lifecycle_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_partition_recovery_report_required(self):
        s=copy.deepcopy(SNAP)
        s["partition_recovery_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_targeted_compaction_report_required(self):
        s=copy.deepcopy(SNAP)
        s["targeted_compaction_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_snapshot_recovery_report_required(self):
        s=copy.deepcopy(SNAP)
        s["snapshot_recovery_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_evidence_api_report_required(self):
        s=copy.deepcopy(SNAP)
        s["evidence_api_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_source_adapters_report_required(self):
        s=copy.deepcopy(SNAP)
        s["source_adapters_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_api_container_report_required(self):
        s=copy.deepcopy(SNAP)
        s["api_container_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_control_acceptance_report_required(self):
        s=copy.deepcopy(SNAP)
        s["control_acceptance_runs"]=[]
        with self.assertRaisesRegex(ValueError,"missing evidence"):
            build(s,DEFS)

    def test_public_guide_sections(self):
        for cap in DEFS:
            self.assertTrue(cap["guide"].endswith("#"+cap["id"]))
            validate_guide(cap["guide"])
        with self.assertRaisesRegex(ValueError,"guide section missing"):
            validate_guide("docs/PIPELINES.md#no_such_section")
