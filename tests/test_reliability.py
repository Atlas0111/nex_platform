import copy
import json
from pathlib import Path
import tempfile
import unittest

from nexus.reliability import FAULTS, fault_lab, validate_public, publish, MODULES

ROOT=Path(__file__).resolve().parents[1]


class ReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.snapshot=json.loads((ROOT/"frontend/data/snapshot.json").read_text())

    def test_published_gate(self):
        self.assertGreaterEqual(len(validate_public(self.snapshot)),15)

    def test_fault_lab(self):
        self.assertEqual(fault_lab(),dict.fromkeys(FAULTS,True))

    def test_wrong_source_rejected(self):
        self.snapshot["warehouse_runs"][-1]["sha256"]="0"*64
        with self.assertRaisesRegex(ValueError,"warehouse_source_identity"):
            validate_public(self.snapshot)

    def test_wrong_count_rejected(self):
        self.snapshot["iceberg_runs"][-1]["output_rows"]+=1
        with self.assertRaisesRegex(ValueError,"iceberg_exact_parity"):
            validate_public(self.snapshot)

    def test_failed_dbt_rejected(self):
        self.snapshot["warehouse_runs"][-1]["dbt"]["incremental_results"][0]["status"]="fail"
        with self.assertRaisesRegex(ValueError,"dbt_incremental_results"):
            validate_public(self.snapshot)

    def test_offset_mismatch_rejected(self):
        self.snapshot["stream_runs"][-1]["phases"][-1]["offsets"]["0"]+=1
        with self.assertRaisesRegex(ValueError,"stream_phase_offsets"):
            validate_public(self.snapshot)

    def test_publication_gate_preserves_previous(self):
        silver=next(r for r in self.snapshot["runs"] if r.get("orchestrator")=="airflow")["partitions"][0]
        reports={k:self.snapshot[v][-1] for k,v in MODULES.items()}
        with tempfile.TemporaryDirectory() as tmp:
            output=Path(tmp)/"report.json"
            output.write_text("previous valid release")
            reports["spark"]["parity"]["spark_only"]=1
            with self.assertRaisesRegex(ValueError,"spark_exact_parity"):
                publish(silver,reports,{}, {},output,"test")
            self.assertEqual(output.read_text(),"previous valid release")
