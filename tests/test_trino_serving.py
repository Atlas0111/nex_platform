import unittest
from nexus.trino_serving import decimal_text,equal_metrics,normalize_sample,local_uri,SAMPLE_ROWS


class TrinoServingTests(unittest.TestCase):
    def test_exact_decimal(self):
        self.assertEqual(decimal_text("12345678901234567890.123456789012345678"),
                         "12345678901234567890.123456789012345678")
        self.assertEqual(decimal_text("1.000000000000000000"),"1")
        with self.assertRaises(ValueError):
            decimal_text(1.5)

    def test_group_parity(self):
        self.assertEqual(equal_metrics([[True,3,"2.0","1.0","4.00"]],
                                      [[True,3,"2.00","1","4"]]),3)
        with self.assertRaisesRegex(ValueError,"metric mismatch"):
            equal_metrics([[True,3,"2.0","1.0","4.00"]],[[True,3,"2.01","1","4"]])

    def test_reject_duplicate_groups(self):
        with self.assertRaises(ValueError):
            equal_metrics([[True,1,"1","1","1"],[True,1,"1","1","1"]],[[True,2,"2","1","1"]])

    def test_sample(self):
        rows=[[i,"1.0","0.01",1735776000000000+i,True] for i in range(SAMPLE_ROWS)]
        self.assertEqual(len(normalize_sample(rows)),SAMPLE_ROWS)
        rows[-1][0]=0
        with self.assertRaisesRegex(ValueError,"sample identity"):
            normalize_sample(rows)

    def test_local_query_uri(self):
        self.assertEqual(local_uri("http://127.0.0.1:8080/v1/statement/1"),
                         "http://127.0.0.1:8080/v1/statement/1")
        for uri in ("https://example.org/v1/statement","http://127.0.0.1:8080/other",
                    "http://127.0.0.1:8081/v1/statement"):
            with self.assertRaises(ValueError):
                local_uri(uri)
