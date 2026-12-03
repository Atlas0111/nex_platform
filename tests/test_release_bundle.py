import importlib.util
from pathlib import Path
import tempfile
import unittest
import zipfile

ROOT=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location("export_release",ROOT/"scripts/export_release.py")
mod=importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


class ReleaseBundleTests(unittest.TestCase):
    def fixture(self):
        return {"README.md":b"source\n","LICENSE":b"license\n",".gitignore":b"/data/\n",
                mod.CONFIG:b"{}", "frontend/data/snapshot.json":b'{"release_index":{"target_version":"2.0.0"}}'}

    def test_allowlist(self):
        for path in ("../private.txt",".git/config","data/source.zip","src/.env","frontend/data/raw.parquet",
                     "src/../../README.md","/README.md"):
            self.assertFalse(mod.allowed(path),path)
        self.assertTrue(mod.allowed("src/nexus/etl.py"))
        self.assertTrue(mod.allowed("frontend/assets/og-preview.svg"))
        self.assertFalse(mod.allowed("frontend/assets/unreviewed.svg"))
        self.assertTrue(mod.allowed(".github/workflows/ci.yml"))

    def test_secret_scan(self):
        with self.assertRaisesRegex(ValueError,"possible secret"):
            mod.inspect_file("docs/example.md",b"-----BEGIN "+b"PRIVATE KEY-----")

    def test_roundtrip_and_reproducibility(self):
        with tempfile.TemporaryDirectory() as tmp:
            a,b=(Path(tmp)/n for n in ("a.zip","b.zip"))
            files=self.fixture()
            m=mod.export(files,"1"*40,"example/nexus",a)
            mod.export(files,"1"*40,"example/nexus",b)
            self.assertEqual(a.read_bytes(),b.read_bytes())
            self.assertEqual(mod.verify_bundle(a),m)
            self.assertEqual(m["transformed_files"],[mod.CONFIG])
            with zipfile.ZipFile(a) as z:
                self.assertNotIn(".git",z.namelist())

    def test_tampered_bundle(self):
        with tempfile.TemporaryDirectory() as tmp:
            a,b=(Path(tmp)/n for n in ("a.zip","b.zip"))
            mod.export(self.fixture(),"1"*40,"example/nexus",a)
            with zipfile.ZipFile(a) as src,zipfile.ZipFile(b,"w") as dst:
                for n in src.namelist():
                    dst.writestr(n,b"changed" if n=="README.md" else src.read(n))
            with self.assertRaisesRegex(ValueError,"checksum mismatch"):
                mod.verify_bundle(b)

    def test_next_version_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            files=self.fixture()
            files["frontend/data/snapshot.json"]=b'{"release_index":{"target_version":"2.1.0"}}'
            path=Path(tmp)/"next.zip"
            m=mod.export(files,"1"*40,"example/nexus",path)
            self.assertEqual(m["target_version"],"2.1.0")
            self.assertEqual(mod.verify_bundle(path),m)

    def test_flink_source_allowlist(self):
        self.assertTrue(mod.allowed("src/flink/pom.xml"))
        self.assertTrue(mod.allowed("src/flink/src/main/java/nexus/EventTimeLab.java"))
        for path in ("src/flink/target/log.json","src/flink/target/classes/EventTimeLab.class","src/flink/settings.xml","src/flink/src/main/java/.secret.java"):
            self.assertFalse(mod.allowed(path),path)

    def test_terraform_source_allowlist(self):
        self.assertTrue(mod.allowed("infra/terraform/main.tf"))
        for path in ("infra/terraform/terraform.tfstate","infra/terraform/terraform.tfstate.backup","infra/terraform/create.plan","infra/terraform/private.tfvars","infra/terraform/.terraform.lock.hcl","infra/terraform/state.json"):
            self.assertFalse(mod.allowed(path),path)

    def test_api_container_source_allowlist(self):
        self.assertTrue(mod.allowed("infra/api/Dockerfile"))
        for path in ("infra/api/private.json","infra/api/.env","infra/api/image.tar","infra/api/state.json"):
            self.assertFalse(mod.allowed(path),path)

    def test_private_history_and_public_document_inventory(self):
        self.assertEqual(len(mod.ARCHIVED_DOCS),41)
        public={p.relative_to(ROOT).as_posix() for p in (ROOT/"docs").glob("*.md")}-mod.EXCLUDED
        self.assertEqual(public,{"docs/ARCHITECTURE.md","docs/PIPELINES.md","docs/DATA_PLATFORM.md",
                                 "docs/RELIABILITY.md","docs/PLATFORM_ENGINEERING.md","docs/REPRODUCE.md",
                                 "docs/DECISIONS.md","docs/SCOPE.md"})
        self.assertTrue(mod.ARCHIVED_DOCS<=mod.EXCLUDED)
