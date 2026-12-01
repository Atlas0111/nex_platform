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
                mod.CONFIG:b"{}", "frontend/data/snapshot.json":b"{}"}

    def test_allowlist(self):
        for path in ("../private.txt",".git/config","data/source.zip","src/.env","frontend/data/raw.parquet",
                     "src/../../README.md","/README.md"):
            self.assertFalse(mod.allowed(path),path)
        self.assertTrue(mod.allowed("src/nexus/etl.py"))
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
