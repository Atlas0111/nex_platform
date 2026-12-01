import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zipfile

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from export_release import CONFIG,export
from verify_distribution import verify_import
from plan_release_upgrade import plan_upgrade,plan_manifests

class ReleaseUpgradeTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.baseline=self.root/"baseline"
        self.baseline.mkdir()
        self.old_files={"README.md":b"old","LICENSE":b"license",".gitignore":b"/data/",
                        CONFIG:b"{}","frontend/data/snapshot.json":b'{"release_index":{"target_version":"2.0.0"}}',
                        "frontend/data/evidence/123.json":b'{"historical":true}',"docs/obsolete.md":b"old"}
        self.new_files={**self.old_files,"README.md":b"new","docs/new.md":b"new",
                        "frontend/data/snapshot.json":b'{"release_index":{"target_version":"5.5.0"}}',
                        "frontend/data/evidence/456.json":b'{"new":true}'}
        del self.new_files["docs/obsolete.md"]
        old_zip=self.root/"old.zip"
        self.old=export(self.old_files,"1"*40,"example/nexus",old_zip)
        with zipfile.ZipFile(old_zip) as z:
            z.extractall(self.baseline)
        subprocess.run(["git","init","-q",str(self.baseline)],check=True)
        subprocess.run(["git","-C",str(self.baseline),"add","."],check=True)
        self.bundle=self.root/"new.zip"
        self.new=export(self.new_files,"2"*40,"example/nexus",self.bundle)

    def test_verified_upgrade(self):
        p=plan_upgrade(self.baseline,self.bundle)
        self.assertEqual(p["preserved_evidence"],1)
        self.assertEqual(p["removed"],["docs/obsolete.md"])
        self.assertEqual(p["added"],["docs/new.md","frontend/data/evidence/456.json"])
        self.assertEqual(p["changed"],["README.md","frontend/data/snapshot.json"])
        self.assertEqual(p["candidate_files"],8)
        self.assertEqual(len(p["candidate_zip_sha256"]),64)

    def test_unmanifested_tracked_file(self):
        (self.baseline/"extra.md").write_text("unexpected")
        subprocess.run(["git","-C",str(self.baseline),"add","extra.md"],check=True)
        with self.assertRaisesRegex(ValueError,"tracked file coverage"):
            verify_import(self.baseline,tracked=True)

    def test_history_mutation(self):
        for delete in (True,False):
            candidate=copy.deepcopy(self.new)
            path="frontend/data/evidence/123.json"
            if delete:
                del candidate["files"][path]
            else:
                candidate["files"][path]["sha256"]="0"*64
            with self.assertRaisesRegex(ValueError,"historical evidence"):
                plan_manifests(self.old,candidate)

    def test_downgrade_and_wrong_destination(self):
        for change in ({"target_version":"2.0.0"},{"public_repository":"https://github.com/other/repo"}):
            with self.assertRaises(ValueError):
                plan_manifests(self.old,{**self.new,**change})

    def test_index_bytes_must_match_verified_worktree(self):
        target=self.baseline/"README.md"
        original=target.read_bytes()
        target.write_bytes(b"staged different content")
        subprocess.run(["git","-C",str(self.baseline),"add","README.md"],check=True)
        target.write_bytes(original)
        with self.assertRaisesRegex(ValueError,"index content differs"):
            verify_import(self.baseline,tracked=True)
