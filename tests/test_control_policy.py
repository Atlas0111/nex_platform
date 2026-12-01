import copy
import unittest
from nexus.control_plan import build
from nexus.control_policy import admit,decision,load_policy

class ControlPolicyTests(unittest.TestCase):
    def setUp(self):
        self.plan=build(["verify_publication","verify_evidence"])

    def test_operator_admitted(self):
        d=admit("operator","execute",self.plan)
        self.assertTrue(d["allowed"])
        self.assertEqual(d["plan_id"],self.plan["plan_id"])

    def test_viewer_and_reviewer_cannot_execute(self):
        for role in ("viewer","reviewer"):
            self.assertEqual(decision(role,"execute",self.plan)["reason"],"action_denied")
        self.assertTrue(admit("reviewer","review",self.plan)["allowed"])

    def test_unknown_strings_redacted(self):
        d=decision("private-string","arbitrary-command",self.plan)
        self.assertEqual((d["role"],d["action"],d["reason"]),("unknown","unknown","unknown_role"))

    def test_tampered_plan_and_target_denied(self):
        bad=copy.deepcopy(self.plan)
        bad["budget"]["cpu"]=99
        self.assertEqual(decision("operator","execute",bad)["reason"],"invalid_plan")
        self.assertEqual(decision("operator","execute",build(["validate_inputs"]))["reason"],"target_denied")

    def test_policy_drift_rejected(self):
        p=load_policy()
        p["roles"]["viewer"]["actions"].append("execute")
        with self.assertRaises(ValueError):
            admit("viewer","execute",self.plan,p)
