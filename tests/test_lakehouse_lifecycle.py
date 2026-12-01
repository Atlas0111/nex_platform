import unittest
from unittest.mock import Mock
from nexus.lakehouse_lifecycle import validate_lifecycle,expire_one_snapshot,RecordingConsumer


class LifecycleTests(unittest.TestCase):
    def report(self):
        return {"snapshots_before":2,"snapshots_after":1,"expired_snapshot_absent":True,
                "active_rows":4,"active_parity":{"only_actual":0,"only_expected":0},
                "orphan_candidates":1,"orphans_removed":1,"orphan_absent":True,"active_files_preserved":True}

    def test_valid(self):
        self.assertTrue(validate_lifecycle(self.report()))

    def test_unexpected_candidate(self):
        r=self.report()
        r["orphan_candidates"]=2
        with self.assertRaisesRegex(ValueError,"orphan cleanup"):
            validate_lifecycle(r)

    def test_active_file_loss(self):
        r=self.report()
        r["active_files_preserved"]=False
        with self.assertRaisesRegex(ValueError,"orphan cleanup"):
            validate_lifecycle(r)

    def test_expiration_targets_only_old_snapshot(self):
        actions,table=Mock(),Mock()
        table.currentSnapshot.return_value.snapshotId.return_value=200
        expire_one_snapshot(actions,table,100,200)
        actions.expireSnapshots.assert_called_once_with(table)
        actions.expireSnapshots.return_value.expireSnapshotId.assert_called_once_with(100)
        actions.expireSnapshots.return_value.expireSnapshotId.return_value.execute.assert_called_once_with()

    def test_expiration_refuses_current_or_changed_snapshot(self):
        actions,table=Mock(),Mock()
        table.currentSnapshot.return_value.snapshotId.return_value=300
        for old,new in ((200,200),(0,200),(100,200)):
            with self.subTest(old=old,new=new), self.assertRaises(ValueError):
                expire_one_snapshot(actions,table,old,new)
        actions.expireSnapshots.assert_not_called()

    def test_recording_consumer_is_non_destructive(self):
        consumer=RecordingConsumer()
        consumer.accept('s3://test/warehouse/orphan')
        self.assertEqual(consumer.paths,['s3://test/warehouse/orphan'])
        self.assertEqual(consumer.Java.implements,['java.util.function.Consumer'])

    def test_independent_phases_fail_closed(self):
        from contextlib import redirect_stdout,redirect_stderr
        from io import StringIO
        from nexus.lakehouse_maintenance import run_phases
        fail=Mock(side_effect=RuntimeError('isolated failure'))
        later=Mock(return_value={'status':'passed'})
        log=StringIO()
        with redirect_stdout(log),redirect_stderr(log):
            with self.assertRaisesRegex(ValueError,'maintenance failed phases: lifecycle'):
                run_phases((('lifecycle',fail),('conflicts',later)))
        later.assert_called_once_with()
        self.assertIn('NEXUS_MAINTENANCE_CONFLICTS_PASSED',log.getvalue())
