import json
from pathlib import Path
import tempfile
import unittest

from nexus.supplemental import validate_registry,OWNERS,ROOT
from nexus.orchestration_practice import canonical_digest

class SupplementalTests(unittest.TestCase):
    def test_planned_entries_have_no_measurements(self):
        snapshot=json.loads((ROOT/"frontend/data/snapshot.json").read_text())
        with tempfile.TemporaryDirectory() as d:
            folder=Path(d)
            entries=[{"kind":k,"capability_id":v,"status":"planned"} for k,v in OWNERS.items()]
            (folder/"index.json").write_text(json.dumps({"schema_version":1,"entries":entries}))
            self.assertEqual(len(validate_registry(snapshot,folder)),4)
            entries[0]["report_sha256"]="fake"
            (folder/"index.json").write_text(json.dumps({"schema_version":1,"entries":entries}))
            with self.assertRaisesRegex(ValueError,"planned entry"):
                validate_registry(snapshot,folder)
    def test_canonical_hash_excludes_operational_metadata(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as d:
            p,q=Path(d)/"a.parquet",Path(d)/"b.parquet"
            pq.write_table(pa.table({"id":[1,2],"run_id":["a","a"],"ingested_at":["x","x"]}),p)
            pq.write_table(pa.table({"id":[1,2],"run_id":["b","b"],"ingested_at":["y","y"]}),q)
            self.assertEqual(canonical_digest(p),canonical_digest(q))
            pq.write_table(pa.table({"id":[1,3],"run_id":["b","b"],"ingested_at":["y","y"]}),q)
            self.assertNotEqual(canonical_digest(p),canonical_digest(q))

    def test_spark_event_log_association(self):
        from nexus.spark_execution import event_metrics
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"events"
            plan={"nodeName":"Exchange","children":[]}
            m={"Input Metrics":{"Records Read":2,"Bytes Read":8},
               "Shuffle Read Metrics":{"Remote Bytes Read":2,"Local Bytes Read":3,"Total Records Read":2},
               "Shuffle Write Metrics":{"Shuffle Bytes Written":7,"Shuffle Records Written":2},
               "Memory Bytes Spilled":0,"Disk Bytes Spilled":0}
            events=[
                {"Event":"SparkListenerSQLExecutionStart","executionId":1,"sparkPlanInfo":plan,"physicalPlanDescription":"initial"},
                {"Event":"SparkListenerJobStart","Job ID":1,"Submission Time":100,"Stage IDs":[1],"Properties":{"spark.jobGroup.id":"test","spark.sql.execution.id":"1"}},
                {"Event":"SparkListenerTaskEnd","Stage ID":1,"Stage Attempt ID":0,"Task Info":{"Launch Time":101,"Index":0},"Task End Reason":{"Reason":"Success"},"Task Metrics":m},
                {"Event":"SparkListenerStageCompleted","Stage Info":{"Stage ID":1,"Stage Attempt ID":0}},
                {"Event":"SparkListenerSQLExecutionEnd","executionId":1}
            ]
            path.write_text("\n".join(json.dumps(e) for e in events))
            actual=event_metrics([path],"test")
            self.assertEqual(actual["totals"]["shuffle_read_bytes"],5)
            self.assertEqual(actual["totals"]["shuffle_write_bytes"],7)
            self.assertEqual(actual["totals"]["disk_spill_bytes"],0)
            self.assertEqual(actual["initial_exchange_count"],1)
            with self.assertRaisesRegex(ValueError,"SQL/job group"):
                event_metrics([path],"unrelated")

    def test_modeled_capacity_formula(self):
        from nexus.capacity_model import calculate
        base=[{"layer":"iceberg_after","bytes":2**30,"files":2,"count_kind":"data_files"}]
        price={"usd_per_gib_month":"0.023","end_range":"51200"}
        rows=calculate(base,price)
        self.assertEqual(rows[0]["modeled_bytes"],10*2**30)
        self.assertEqual(rows[0]["replicated_layout_count"],20)
        self.assertEqual(rows[0]["packing_lower_bound"],80)
        self.assertEqual(rows[0]["s3_equivalent_usd_month"],"0.230000000000")


    def test_s3_price_catalog_filters_nonstandard_and_zero_price_dimensions(self):
        from nexus.capacity_model import price_from_catalog
        def dimension(rate, begin, end, usd):
            return {"rateCode":rate,"beginRange":begin,"endRange":end,"unit":"GB-Mo","pricePerUnit":{"USD":usd}}
        products={
            "standard":{"productFamily":"Storage","attributes":{"usagetype":"TimedStorage-ByteHrs","location":"US East (N. Virginia)","regionCode":"us-east-1"}},
            "other":{"productFamily":"Storage","attributes":{"usagetype":"Other-TimedStorage-ByteHrs","location":"US East (N. Virginia)","regionCode":"us-east-1"}}
        }
        term=lambda dims: {"effectiveDate":"2025-01-01T00:00:00Z","priceDimensions":{x["rateCode"]:x for x in dims}}
        catalog={"version":"fixture","publicationDate":"2025-01-01","products":products,"terms":{"OnDemand":{
            "standard":{"a":term([dimension("free","0","51200","0"),dimension("paid","0.0","51200","0.023"),dimension("next","51200","512000","0.022")])},
            "other":{"b":term([dimension("wrong","0","51200","0.01")])}}}}
        price=price_from_catalog(json.dumps(catalog).encode())
        self.assertEqual(price["rate_code"],"paid")
        self.assertEqual(price["sku"],"standard")
        catalog["terms"]["OnDemand"]["standard"]["a"]["priceDimensions"]["duplicate"]=dimension("duplicate","0","51200","0.024")
        with self.assertRaisesRegex(ValueError,"ambiguous"):
            price_from_catalog(json.dumps(catalog).encode())


    def test_orchestration_fixture_archive_stable_across_wall_clock(self):
        from datetime import date
        from io import BytesIO
        from zipfile import ZipFile
        from unittest.mock import patch
        from nexus.orchestration_practice import stable_fixture_fetch
        from nexus.reliability import ROW
        from nexus.ingestion import ingest
        from nexus.etl import transform
        day=date(2025,1,2)
        with patch("time.time",return_value=1735776000):
            a=stable_fixture_fetch("BTCUSDT",day,ROW)
        with patch("time.time",return_value=1767312000):
            b=stable_fixture_fetch("BTCUSDT",day,ROW)
        self.assertEqual(a("source.zip",100000),b("source.zip",100000))
        self.assertEqual(a("source.zip.CHECKSUM",4096),b("source.zip.CHECKSUM",4096))
        with ZipFile(BytesIO(a("source.zip",100000))) as z:
            self.assertEqual(z.infolist()[0].date_time,(2025,1,1,0,0,0))
        corrected=stable_fixture_fetch("BTCUSDT",day,ROW.replace("0.01,","0.02,"))
        self.assertNotEqual(a("source.zip",100000),corrected("source.zip",100000))
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            m1=transform(root,ingest(root,"BTCUSDT",day,a))
            m2=transform(root,ingest(root,"BTCUSDT",day,b))
            self.assertTrue(m2["cache_hit"])
            for key in ("sha256","generation","parquet_sha256"):
                self.assertEqual(m1[key],m2[key])
