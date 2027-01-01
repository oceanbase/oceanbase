import sys
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import Mock, call, patch

# The upgrade scripts import their sibling modules by name.
with patch.object(sys, "path", [str(Path(__file__).parent / "upgrade")] + sys.path):
    import actions
    import tenant_upgrade_action as tenant
    import upgrade_post_checker as post
    from my_error import MyError


class UpgradePollingTest(unittest.TestCase):
    def setUp(self):
        self.cursor = Mock()
        self.query = Mock()
        self.sleep = self.enter_patch(actions.time, "sleep")
        self.enter_patch(actions, "SetSessionTimeout", return_value=nullcontext())
        self.enter_patch(post, "SetSessionTimeout", return_value=nullcontext())

    def enter_patch(self, module, name, **kwargs):
        patcher = patch.object(module, name, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def test_parameter_mismatch_outlasts_short_timeout(self):
        self.cursor.fetchall.return_value = [(1,)]
        with self.assertRaisesRegex(MyError, "sync timeout"):
            actions.wait_parameter_sync(self.cursor, False, "enable_ddl", "True", 1)
        self.assertEqual(self.cursor.execute.call_count, 2)
        self.sleep.assert_called_once_with(1)

    def test_compatible_timeout_blocks_core_table_check(self):
        self.query.exec_query.side_effect = [(None, [(1,)]), (None, [(1,)]), (None, [(3,)])]
        self.cursor.fetchall.return_value = [(0,)]
        with self.assertRaisesRegex(MyError, "sync timeout"):
            post.check_data_version(self.cursor, self.query, 7)
        self.assertEqual(self.query.exec_query.call_count, 2)
        self.assertEqual(self.sleep.call_args_list, [call(5), call(2)])

    def test_failed_inspection_blocks_reenabling_ddl(self):
        self.query.exec_query.return_value = None, [(1,)]
        self.enter_patch(post, "check_cluster_version")
        self.enter_patch(post, "check_data_version")
        enable = self.enter_patch(post, "enable_ddl", side_effect=AssertionError("DDL enabled too early"))
        with self.assertRaisesRegex(MyError, "root inspection failed"):
            post.do_check(Mock(), self.cursor, self.query, 15)
        enable.assert_not_called()
        self.assertEqual(self.sleep.call_args_list, [call(10), call(5)])

    def test_inspection_can_succeed_on_last_poll(self):
        self.query.exec_query.side_effect = [(None, [(1,)]), (None, [(1,)]), (None, [(0,)])]
        post.check_root_inspection(self.cursor, self.query, 15)
        self.assertEqual(self.query.exec_query.call_count, 3)
        self.assertEqual(self.sleep.call_args_list, [call(10), call(5)])

    def test_exact_interval_has_no_extra_sleep(self):
        self.query.exec_query.return_value = None, [(1,)]
        with self.assertRaisesRegex(MyError, "root inspection failed"):
            post.check_root_inspection(self.cursor, self.query, 10)
        self.sleep.assert_called_once_with(10)

    def test_missing_upgrade_job_times_out(self):
        query = self.enter_patch(tenant, "query", return_value=[])
        with self.assertRaisesRegex(MyError, "job timeout"):
            tenant.check_upgrade_job_result(self.cursor, "UPGRADE", 15, 0)
        self.assertEqual(query.call_count, 3)
        self.assertEqual(self.sleep.call_args_list, [call(10), call(5)])

    def test_running_job_checks_rootserver_on_final_poll(self):
        job = [("INPROGRESS", "127.0.0.1", 2882, "2025-01-01")]
        query = self.enter_patch(tenant, "query", side_effect=[job, job, job, [(0,)]])
        with self.assertRaisesRegex(MyError, "rs changed"):
            tenant.check_upgrade_job_result(self.cursor, "UPGRADE", 15, 0)
        self.assertIn("__all_virtual_core_meta_table", query.call_args[0][1])
        self.assertEqual(self.sleep.call_args_list, [call(10), call(5)])

    def test_completed_job_never_sleeps(self):
        self.enter_patch(tenant, "query", return_value=[("SUCCESS", "", 0, "")])
        tenant.check_upgrade_job_result(self.cursor, "UPGRADE", 15, 0)
        self.sleep.assert_not_called()
