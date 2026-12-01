import copy
import unittest
from nexus.control_plan import build,validate,DEFAULT

class ControlPlanTests(unittest.TestCase):
    def test_dependency_closure_and_determinism(self):
        a=build(["verify_publication","verify_evidence"])
        b=build(["verify_evidence","verify_publication"])
        self.assertEqual(a,b)
        self.assertEqual([w["tasks"] for w in a["waves"]],[["validate_inputs"],["publish_fixture","verify_evidence"],["verify_publication"]])
        self.assertEqual(a["reserved_attempt_seconds"],70)
        self.assertTrue(validate(a))

    def test_budget_guard(self):
        for budget in ({**DEFAULT,"attempt_seconds":69},{**DEFAULT,"memory_mib":127},{**DEFAULT,"cpu":3}):
            with self.subTest(budget=budget),self.assertRaises(ValueError):
                build(["verify_publication","verify_evidence"],budget)

    def test_serial_plan(self):
        a=build(["verify_publication","verify_evidence"],{**DEFAULT,"max_parallel":1})
        self.assertEqual(len(a["waves"]),4)

    def test_tampering_and_unknown_task(self):
        a=build(["verify_publication"])
        a["tasks"]["publish_fixture"]["attempts"]=99
        with self.assertRaises(ValueError):
            validate(a)
        with self.assertRaises(ValueError):
            build(["arbitrary_command"])
