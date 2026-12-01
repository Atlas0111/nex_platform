from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from nexus.stream_state import oracle, WindowSink, validate_phases
from nexus.streaming import fixture


class StreamStateTests(unittest.TestCase):
    def test_exact_oracle(self):
        early,later,late = fixture()
        rows = oracle(early+later)
        self.assertEqual(sum(r[2] for r in rows),5)
        self.assertIn("0.246913578024691356",[r[3] for r in rows])

    def test_sink_retry_is_idempotent(self):
        early,later,late = fixture()
        with tempfile.TemporaryDirectory() as tmp:
            sink = WindowSink(Path(tmp)/"windows.sqlite")
            data = oracle(early)
            self.assertTrue(sink.apply(0,data))
            self.assertFalse(sink.apply(0,data))
            self.assertEqual(sink.rows(),data)
            self.assertEqual(sink.ledger()[0]["replay_attempts"],1)
            with self.assertRaisesRegex(ValueError,"conflicting"):
                sink.apply(0,oracle(early+later))
            self.assertEqual(sink.rows(),data)

    def test_window_upsert(self):
        early,later,late = fixture()
        with tempfile.TemporaryDirectory() as tmp:
            sink = WindowSink(Path(tmp)/"windows.sqlite")
            sink.apply(0,oracle(early))
            sink.apply(1,oracle(early+[late]))
            self.assertEqual(sink.rows(),oracle(early+[late]))

    def test_late_separation_and_duplicate_keys(self):
        early,later,late = fixture()
        with self.assertRaisesRegex(ValueError,"disjoint"):
            validate_phases(early,later,early[0])
        with self.assertRaisesRegex(ValueError,"separation"):
            validate_phases(early,[dict(later[0],event_time_us=early[-1]["event_time_us"])],late)
