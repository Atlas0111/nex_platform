import importlib.util
from pathlib import Path
import unittest

spec=importlib.util.spec_from_file_location("ci_scope",Path(__file__).resolve().parents[1]/"scripts/ci_scope.py")
scope=importlib.util.module_from_spec(spec)
spec.loader.exec_module(scope)


class CIScopeTests(unittest.TestCase):
    def enabled(self,*paths):
        return {k for k,v in scope.classify(list(paths)).items() if v}

    def test_docs_only(self):
        self.assertEqual(self.enabled("README.md","docs/guide.md"),set())

    def test_distribution_manifest_refresh(self):
        self.assertEqual(self.enabled("README.md","docs/REPRODUCE.md","release-manifest.json"),{"offline"})
        self.assertEqual(self.enabled("release-manifest.json","src/nexus/observability.py"),{"offline","observability"})

    def test_evidence_only(self):
        self.assertEqual(self.enabled("frontend/data/snapshot.json","docs/guide.md"),{"browser"})

    def test_frontend_only(self):
        self.assertEqual(self.enabled("frontend/app.js"),{"browser"})

    def test_release_validator_only(self):
        self.assertEqual(self.enabled("src/nexus/reliability.py"),{"offline"})

    def test_observability_only(self):
        self.assertEqual(self.enabled("src/nexus/observability.py"),{"offline","observability"})

    def test_cdc_capture_covered_by_downstream(self):
        self.assertEqual(self.enabled("src/nexus/cdc_lab.py"),{"offline","cdc_downstream"})

    def test_explicit_standalone_workflow(self):
        self.assertEqual(self.enabled(".github/workflows/cdc.yml"),{"offline","cdc"})

    def test_shared_etl(self):
        self.assertEqual(self.enabled("src/nexus/etl.py"),{"offline","spark","streaming","warehouse","iceberg","reliability","backfill","observability"})

    def test_unknown_fail_conservative(self):
        self.assertEqual(self.enabled("src/nexus/new_engine.py"),{"offline",*scope.LABS}-{"cdc"})

    def test_union(self):
        self.assertEqual(self.enabled("frontend/app.js","src/nexus/observability.py"),{"offline","browser","observability"})

    def test_storage_benchmark_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/storage_benchmark.py","tests/test_storage_benchmark.py",
                                      ".github/workflows/storage_benchmark.yml"),{"offline"})

    def test_object_storage_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/object_storage.py","tests/test_object_storage.py",
                                      "requirements-object-storage.txt",".github/workflows/object_storage.yml"),{"offline"})

    def test_governance_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/governance.py","tests/test_governance.py",
                                      "contracts/silver_schema_v1.json","contracts/catalog_policy.json"),{"offline"})

    def test_release_index_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/release_index.py","tests/test_release_index.py",
                                      "contracts/release_capabilities.json"),{"offline"})

    def test_distribution_tools_are_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/release_receipts.py","tests/test_release_receipts.py",
                                      "scripts/export_release.py","tests/test_release_bundle.py",
                                      ".github/workflows/release_package.yml"),{"offline"})

    def test_public_acceptance_is_offline_only(self):
        self.assertEqual(self.enabled("scripts/verify_distribution.py","tests/test_verify_distribution.py",
                                      ".github/workflows/public_release_verify.yml"),{"offline"})

    def test_remote_lakehouse_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/remote_lakehouse.py","tests/test_remote_lakehouse.py",
                                      "requirements-remote-lakehouse.txt",".github/workflows/remote_lakehouse.yml"),{"offline"})

    def test_lakehouse_maintenance_batch_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/lakehouse_pruning.py","tests/test_lakehouse_pruning.py",
                                      "src/nexus/lakehouse_lifecycle.py","tests/test_lakehouse_lifecycle.py",
                                      "src/nexus/lakehouse_conflicts.py","tests/test_lakehouse_conflicts.py",
                                      "src/nexus/lakehouse_maintenance.py",".github/workflows/lakehouse_maintenance.yml"),{"offline"})

    def test_trino_serving_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/trino_serving.py","tests/test_trino_serving.py",
                                      ".github/workflows/trino_serving.yml"),{"offline"})

    def test_serving_metric_contract_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/serving_contract.py","tests/test_serving_contract.py",
                                      "contracts/serving_metrics.json"),{"offline"})

    def test_flink_event_time_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/flink_event_time.py","tests/test_flink_event_time.py",
                                      ".github/workflows/flink_event_time.yml","src/flink/pom.xml",
                                      "src/flink/src/main/java/nexus/EventTimeLab.java"),{"offline"})

    def test_flink_recovery_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/flink_recovery.py","tests/test_flink_recovery.py",
                                      ".github/workflows/flink_recovery.yml",
                                      "src/flink/src/main/java/nexus/CheckpointRecoveryLab.java"),{"offline"})

    def test_flink_kafka_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/flink_kafka.py","tests/test_flink_kafka.py",
                                      ".github/workflows/flink_kafka.yml",
                                      "src/flink/src/main/java/nexus/KafkaReplayLab.java"),{"offline"})

    def test_terraform_is_offline_only(self):
        self.assertEqual(self.enabled("infra/terraform/main.tf","src/nexus/terraform_lab.py","tests/test_terraform_lab.py",
                                      ".github/workflows/terraform_lifecycle.yml"),{"offline"})

    def test_partition_recovery_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/partition_recovery.py","tests/test_partition_recovery.py",
                                      ".github/workflows/partition_recovery.yml"),{"offline"})

    def test_targeted_compaction_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/targeted_compaction.py","tests/test_targeted_compaction.py",
                                      ".github/workflows/targeted_compaction.yml"),{"offline"})

    def test_snapshot_recovery_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/snapshot_recovery.py","tests/test_snapshot_recovery.py",
                                      ".github/workflows/snapshot_recovery.yml"),{"offline"})

    def test_evidence_api_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/evidence_api.py","tests/test_evidence_api.py",
                                      ".github/workflows/evidence_api.yml"),{"offline"})

    def test_source_adapters_are_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/source_adapters.py","tests/test_source_adapters.py",
                                      "contracts/multi_source_event.json",".github/workflows/source_adapters.yml"),{"offline"})

    def test_api_container_is_offline_only(self):
        self.assertEqual(self.enabled("infra/api/Dockerfile","src/nexus/container_lab.py",
                                      "tests/test_container_lab.py",".github/workflows/api_container.yml"),{"offline"})

    def test_control_plan_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/control_plan.py","tests/test_control_plan.py"),{"offline","control_acceptance"})

    def test_control_plane_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/control_plane.py","tests/test_control_plane.py",
                                      ".github/workflows/control_plane.yml"),{"offline","control_acceptance"})

    def test_control_policy_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/control_policy.py","tests/test_control_policy.py",
                                      "contracts/control_policy.json"),{"offline","control_acceptance"})

    def test_control_audit_is_offline_only(self):
        self.assertEqual(self.enabled("src/nexus/control_audit.py","tests/test_control_audit.py",
                                      ".github/workflows/control_audit.yml"),{"offline","control_acceptance"})

    def test_control_acceptance_is_scoped(self):
        self.assertEqual(self.enabled("src/nexus/control_acceptance.py"),{"offline","control_acceptance"})
        self.assertEqual(self.enabled("frontend/data/snapshot.json"),{"browser"})

    def test_release_upgrade_is_offline_only(self):
        self.assertEqual(self.enabled("scripts/plan_release_upgrade.py","tests/test_release_upgrade.py"),{"offline"})

    def test_distribution_rehearsal_is_offline_only(self):
        self.assertEqual(self.enabled("scripts/rehearse_release.py"),{"offline"})
