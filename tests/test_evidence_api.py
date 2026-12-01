import unittest
from nexus.evidence_api import Evidence,page_params,public_run

class EvidenceAPITests(unittest.TestCase):
    def test_page_bounds(self):
        self.assertEqual(page_params(""),(20,0))
        self.assertEqual(page_params("limit=50&offset=2"),(50,2))
        for value in ("limit=0","limit=51","offset=-1","limit=1&limit=2","q=x","limit="):
            with self.subTest(value=value),self.assertRaises(ValueError):
                page_params(value)

    def test_allowlisted_metadata(self):
        row={"run_id":"example","mode":"historical_batch","status":"passed","workflow_run_id":123,
             "workflow_url":"https://example.invalid","source_commit":"a"*40,"completed_at":"2025-01-02T00:00:00Z",
             "partitions":[{"internal":"not exposed"}]}
        model=Evidence({"runs":[row],"release_index":{"capabilities":[],"target_version":"3.3.0"}},"b"*64)
        self.assertEqual(model.route("/v1/runs/123"),(200,public_run(row)))
        self.assertNotIn("partitions",model.route("/v1/runs/123")[1])
        self.assertEqual(model.route("/v1/runs/0")[0],404)
        self.assertEqual(model.route("/v1/runs/123?x=1")[0],400)
        self.assertEqual(model.route("/../../etc/passwd")[0],404)
        self.assertEqual(model.route("http://external.invalid/health")[0],400)
