"""Offline report and path guards; actual S3/JDBC/Spark integration is dispatch-only."""
import copy
import unittest
from nexus.remote_lakehouse import object_key,object_inventory,validate_report,FLAGS,PARITY,IMAGE


class RemoteLakehouseTests(unittest.TestCase):
    def report(self):
        return {"schema_version":1,"status":"passed","mode":"historical_batch","symbol":"BTCUSDT","source_date":"2025-01-02",
                "sha256":"1"*64,"generation":"2"*64,"silver_sha256":"3"*64,"manifest_sha256":"4"*64,
                "input_rows":8,"output_rows":8,"duplicates":0,"rejected_rows":0,"spark_version":"3.5.5",
                "hadoop_version":"3.3.4","iceberg_version":"1.8.1","postgres_driver":"42.7.5","image":IMAGE,
                "catalog":"PostgreSQL JDBC","file_io":"S3FileIO","silver_bytes":100,
                "snapshots":{"initial":"1","appended":"2","reloaded":"2","rolled_back":"1","restored":"2"},
                "snapshot_rows":{"initial":4,"appended":8,"rolled_back":4,"restored":8},
                "parity":{k:{"spark_only":0,"reference_only":0,"status":"passed"} for k in PARITY},
                "objects":{"data":{"files":2,"bytes":100},"metadata":{"files":2,"bytes":200}},
                "validation":dict.fromkeys(FLAGS,True)}

    def test_valid_report(self):
        self.assertTrue(validate_report(self.report()))

    def test_invalid_parity(self):
        r=self.report()
        r["parity"]["reload"]["spark_only"]=1
        with self.assertRaisesRegex(ValueError,"exact parity"):
            validate_report(r)

    def test_wrong_snapshot(self):
        r=self.report()
        r["snapshots"]["rolled_back"]="2"
        with self.assertRaisesRegex(ValueError,"snapshot identity"):
            validate_report(r)

    def test_object_paths(self):
        self.assertEqual(object_key("s3://bucket/warehouse/a.parquet","bucket"),"warehouse/a.parquet")
        for p in ("file:/warehouse/a","s3://other/warehouse/a","s3://bucket/warehouse/../a","s3://bucket/other/a"):
            with self.assertRaises(ValueError):
                object_key(p,"bucket")

    def test_remote_inventory(self):
        class Client:
            def head_object(self,Bucket,Key):
                assert Bucket=="bucket"
                assert Key.startswith("warehouse/")
                return {"ContentLength":10}
        self.assertEqual(object_inventory(Client(),"bucket",
                    ["s3://bucket/warehouse/d.parquet"],["s3://bucket/warehouse/m.json"]),
                    {"data":{"files":1,"bytes":10},"metadata":{"files":1,"bytes":10}})
