import tempfile
import unittest
from pathlib import Path
from nexus.observability import profile,gate,fault_files,fingerprint,SCHEMA,FAULTS,summarize,NS,PRODUCER
from nexus.reliability import fixture_fetch,ROW,SYMBOL,DAY
from nexus.ingestion import ingest
from nexus.etl import transform


class ObservabilityTests(unittest.TestCase):
    def test_profile_and_faults(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            m=transform(root,ingest(root,SYMBOL,DAY,fixture_fetch(ROW)))
            path=root/m["parquet_path"]
            p=profile(path,m,root/"profile")
            gate(p)
            self.assertEqual(p["rows"],1)
            self.assertEqual(p["distinct_keys"],1)
            self.assertEqual(p["schema_sha256"],fingerprint(SCHEMA))
            for name,corrupt,meta in fault_files(path,root/"faults",m):
                with self.subTest(name=name):
                    bad=profile(corrupt,meta,root/"profiles"/name)
                    self.assertIs(bad["checks"][FAULTS[name]],False)
                    with self.assertRaisesRegex(ValueError,"quality gate rejected"):
                        gate(bad)

    def test_schema_fingerprint_order(self):
        self.assertNotEqual(fingerprint(SCHEMA),fingerprint(list(reversed(SCHEMA))))

    def event(self,state,outputs=None):
        return {"eventType":state,"eventTime":"2025-01-02T00:00:00Z",
                "schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json",
                "producer":PRODUCER,"run":{"runId":"run"},"job":{"namespace":NS,"name":"test"},
                "inputs":[{"namespace":NS,"name":"in"}],
                "outputs":[{"namespace":NS,"name":x} for x in outputs or []]}

    def test_complete_lineage(self):
        r=summarize([self.event("START"),self.event("COMPLETE",["out"])])
        self.assertEqual(r["edges"],[{"input":"in","job":"test","output":"out"}])
        self.assertEqual(r["complete"],1)

    def test_failed_lineage_no_edge(self):
        r=summarize([self.event("START"),self.event("FAIL")])
        self.assertEqual(r["edges"],[])
        self.assertEqual(r["failed"],1)

    def test_reject_failed_output(self):
        with self.assertRaisesRegex(ValueError,"failed job emitted output"):
            summarize([self.event("START"),self.event("FAIL",["out"])])

    def test_reject_missing_terminal(self):
        with self.assertRaisesRegex(ValueError,"unterminated lineage run"):
            summarize([self.event("START")])
