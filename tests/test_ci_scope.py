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
