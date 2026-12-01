import copy
import unittest

from nexus.serving_contract import contract,contract_digest,compile_query,compare,validate_group_records,exact_decimal,SCOPE


class ServingContractTests(unittest.TestCase):
    def row(self,side=False):
        return [*SCOPE,side,2,2,"0.000000000000000001","1.00","2.00"]

    def test_contract_digest_and_drift(self):
        spec=contract()
        self.assertEqual(len(contract_digest(spec)),64)
        modified=copy.deepcopy(spec)
        modified["measures"][0]["operation"]="sum_quantity"
        with self.assertRaisesRegex(ValueError,"contract drift"):
            compile_query(modified,"trino")

    def test_query_allowlist(self):
        spec=contract()
        self.assertIn("FROM lakehouse.market.agg_trades FOR VERSION AS OF 12 f",compile_query(spec,"trino",snapshot=12))
        self.assertIn("JOIN reference.public.maker_dimension",compile_query(spec,"trino",federated=True))
        self.assertIn("COUNT(DISTINCT f.agg_trade_id)",compile_query(spec,"spark"))
        for kwargs in ({"snapshot":"1;DROP TABLE x"},{"snapshot":True},{"snapshot":2**63},{"snapshot":1,"federated":True}):
            with self.assertRaises(ValueError):
                compile_query(spec,"trino",**kwargs)
        with self.assertRaises(ValueError):
            compile_query(spec,"spark",snapshot=1)

    def test_exact_decimal_and_scale(self):
        self.assertEqual(exact_decimal("1E-18"),"0.000000000000000001")
        self.assertEqual(exact_decimal("12345678901234567890.123456789012345678"),"12345678901234567890.123456789012345678")
        for bad in (1.0,"1e-19","1e20","NaN","1e999"):
            with self.assertRaises(ValueError):
                exact_decimal(bad)

    def test_federated_parity(self):
        row=self.row()
        result=compare([row],[["buyer_taker",*row]],federated=True)
        self.assertEqual(validate_group_records(result),2)
        with self.assertRaisesRegex(ValueError,"dimension label"):
            compare([row],[["buyer_maker",*row]],federated=True)

    def test_duplicate_id_and_group_guard(self):
        row=self.row()
        bad=row.copy()
        bad[6]=1
        with self.assertRaisesRegex(ValueError,"grain accounting"):
            compare([row],[bad])
        with self.assertRaisesRegex(ValueError,"group identity"):
            compare([row],[row,row])

    def test_partition_and_measure_mismatch(self):
        row=self.row()
        bad=row.copy()
        bad[3]="2025-01-03"
        with self.assertRaisesRegex(ValueError,"group identity"):
            compare([row],[bad])
        bad=row.copy()
        bad[7]="0.02"
        with self.assertRaisesRegex(ValueError,"cross-engine mismatch"):
            compare([row],[bad])

    def test_evidence_canonical_shape(self):
        record=compare([self.row()],[self.row()])
        record[0]["base_quantity"]="0.0000000000000000010"
        with self.assertRaisesRegex(ValueError,"noncanonical"):
            validate_group_records(record)
