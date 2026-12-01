import copy
import unittest
from nexus.governance import ROOT,read_contract,compatibility,build_catalog,validate_catalog

BASE=read_contract(ROOT/"contracts/silver_schema_v1.json")
POLICY=read_contract(ROOT/"contracts/catalog_policy.json")
SNAP=read_contract(ROOT/"frontend/data/snapshot.json")


class GovernanceTests(unittest.TestCase):
    def proposed(self):
        p=copy.deepcopy(BASE)
        p["version"]="1.1.0"
        return p

    def test_identical_contract(self):
        self.assertEqual(compatibility(BASE,BASE),[])

    def test_optional_addition(self):
        p=self.proposed()
        p["fields"].append({"name":"optional_note","type":"string","nullable":True})
        self.assertEqual(compatibility(BASE,p),[])

    def test_required_addition(self):
        p=self.proposed()
        p["fields"].append({"name":"mandatory","type":"string","nullable":False})
        self.assertIn("required_field_added:mandatory",compatibility(BASE,p))

    def test_decimal_change(self):
        p=self.proposed()
        next(f for f in p["fields"] if f["name"]=="price")["type"]="decimal128(20, 8)"
        self.assertIn("type_changed:price",compatibility(BASE,p))

    def test_drop_field(self):
        p=self.proposed()
        p["fields"].pop()
        self.assertIn("existing_field_order_or_presence_changed",compatibility(BASE,p))

    def test_key_change(self):
        p=self.proposed()
        p["primary_key"]=["agg_trade_id"]
        self.assertIn("identity_or_key_changed",compatibility(BASE,p))

    def test_nullability_change(self):
        p=self.proposed()
        next(f for f in p["fields"] if f["name"]=="quantity")["nullable"]=True
        self.assertIn("nullability_changed:quantity",compatibility(BASE,p))

    def test_version_required(self):
        p=copy.deepcopy(BASE)
        p["fields"].append({"name":"optional_note","type":"string","nullable":True})
        self.assertIn("version_not_incremented",compatibility(BASE,p))

    def test_verified_catalog(self):
        c=validate_catalog(SNAP)
        self.assertEqual(len(c["datasets"]),5)
        self.assertEqual(len(c["edges"]),4)

    def test_policy_rejects_raw_publication(self):
        p=copy.deepcopy(POLICY)
        p["datasets"][0]["publication"]="raw_payload"
        with self.assertRaisesRegex(ValueError,"raw payload publication forbidden"):
            build_catalog(SNAP,BASE,p)

    def test_unknown_dataset(self):
        p=copy.deepcopy(POLICY)
        p["datasets"].pop()
        with self.assertRaisesRegex(ValueError,"registry coverage"):
            build_catalog(SNAP,BASE,p)

    def test_cycle(self):
        s=copy.deepcopy(SNAP)
        s["observability_runs"][-1]["lineage"]["edges"].append(
            {"input":"validated.release","job":"invalid","output":"source.archive"})
        with self.assertRaisesRegex(ValueError,"lineage cycle"):
            build_catalog(s,BASE,POLICY)

    def test_tampered_catalog(self):
        s=copy.deepcopy(SNAP)
        s["governance_catalog"]["datasets"][0]["observed_rows"]=1
        with self.assertRaisesRegex(ValueError,"catalog differs"):
            validate_catalog(s)
