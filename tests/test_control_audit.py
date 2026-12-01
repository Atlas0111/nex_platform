import copy
import json
from pathlib import Path
import tempfile
import unittest

from nexus.control_audit import append,verify_chain,audited_execute,GENESIS
from nexus.control_plan import build

class ControlAuditTests(unittest.TestCase):
    def test_chain_and_tampering(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"audit.json"
            a=append(path,"decision",{"allowed":False})
            b=append(path,"decision",{"allowed":True})
            rows=json.loads(path.read_text())
            self.assertEqual(a["previous"],GENESIS)
            self.assertEqual(b["previous"],a["hash"])
            self.assertEqual(verify_chain(rows),b["hash"])
            altered=copy.deepcopy(rows)
            altered[0]["payload"]["allowed"]=True
            with self.assertRaisesRegex(ValueError,"audit hash mismatch"):
                verify_chain(altered)
            with self.assertRaises(ValueError):
                verify_chain(rows[1:])

    def test_denial_does_not_initialize_database(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            decision,result=audited_execute(root,"viewer",build(["verify_evidence"]))
            self.assertFalse(decision["allowed"])
            self.assertIsNone(result)
            self.assertFalse((root/"control.sqlite").exists())
            self.assertEqual(len(json.loads((root/"audit.json").read_text())),1)
