import tempfile
from pathlib import Path
import unittest
from nexus.control_plan import build
from nexus.control_plane import initialize,claim,complete,status

class ControlPlaneTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db=Path(self.temp.name)/"state.sqlite"
        initialize(self.db,build(["verify_publication"]))

    def test_reclaim_and_fence(self):
        old=claim(self.db,now=100,lease_seconds=2)
        self.assertEqual(old["name"],"validate_inputs")
        self.assertIsNone(claim(self.db,now=101))
        new=claim(self.db,now=102)
        self.assertEqual(new["attempt"],2)
        with self.assertRaisesRegex(ValueError,"stale completion"):
            complete(self.db,old,{},now=103)
        complete(self.db,new,{},now=103)
        self.assertEqual(claim(self.db,now=104)["name"],"publish_fixture")

    def test_exhausted_attempt_blocks_downstream(self):
        claim(self.db,now=100,lease_seconds=1)
        claim(self.db,now=101,lease_seconds=1)
        self.assertIsNone(claim(self.db,now=102))
        _,rows,events=status(self.db)
        self.assertEqual(rows["validate_inputs"]["state"],"failed")
        self.assertEqual(rows["publish_fixture"]["state"],"pending")
        self.assertEqual(len(events),4)
