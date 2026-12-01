import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

class PortalBootstrapTests(unittest.TestCase):
    def test_initial_evidence_is_unmeasured(self):
        snapshot = json.loads((ROOT / 'frontend/data/snapshot.json').read_text())
        self.assertEqual(snapshot['schema_version'], 1)
        if not snapshot['runs']:
            self.assertIsNone(snapshot['last_completed_run'])
            self.assertTrue(all(v is None for v in snapshot['metrics'].values()))
            self.assertTrue(all(m['status'] == 'not_run' for m in snapshot['modules']))

    def test_static_assets_exist(self):
        for name in ('index.html', 'style.css', 'app.js', 'data/snapshot.json'):
            self.assertTrue((ROOT / 'frontend' / name).is_file())
