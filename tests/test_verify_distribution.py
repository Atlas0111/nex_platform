from pathlib import Path
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from verify_distribution import verify_import,verify_deployment,deployment_root
from export_release import export


class DistributionAcceptanceTests(unittest.TestCase):
    def test_import_roundtrip_and_tamper(self):
        import zipfile
        files={"README.md":b"source","LICENSE":b"license",".gitignore":b"/data/",
               "frontend/data/distribution.json":b"{}","frontend/data/snapshot.json":b'{"release_index":{"target_version":"2.0.0"}}'}
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            bundle=root/"package.zip"
            export(files,"1"*40,"example/nexus",bundle)
            target=root/"imported"
            with zipfile.ZipFile(bundle) as z:
                z.extractall(target)
            self.assertEqual(verify_import(target)["files"],5)
            (target/"README.md").write_text("changed")
            with self.assertRaisesRegex(ValueError,"import checksum mismatch"):
                verify_import(target)

    def test_invalid_url(self):
        for url in ("http://example.org","https://user@example.org","https://example.org/path",
                    "https://example.org/?x=1","https://example.org:444"):
            with self.assertRaises(ValueError):
                deployment_root(url)

    def test_deployment_parity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            names=("index.html","architecture/index.html","app.js","style.css","data/snapshot.json","data/distribution.json")
            assets={}
            for name in names:
                p=root/"frontend"/name
                p.parent.mkdir(parents=True,exist_ok=True)
                p.write_text(name)
                assets["https://example.org/"+(name[:-len("index.html")] if name.endswith("index.html") else name)]=p.read_bytes()
            def download(url,limit):
                return assets[url]
            self.assertEqual(verify_deployment("https://example.org",root,download)["files"],6)
            assets["https://example.org/app.js"]=b"stale"
            with self.assertRaisesRegex(ValueError,"deployment checksum mismatch: app.js"):
                verify_deployment("https://example.org",root,download)
