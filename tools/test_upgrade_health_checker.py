import unittest
from unittest.mock import Mock, call, patch

from upgrade import upgrade_health_checker as checker


class UpgradeHealthCheckerTest(unittest.TestCase):
    @patch.object(checker.time, "sleep")
    def test_inactive_observer_cannot_pass_after_timeout(self, sleep):
        for timeout, delays in [(1, [1]), (10, [10]), (15, [10, 5]), (20, [10, 10])]:
            with self.subTest(timeout=timeout):
                sleep.reset_mock()
                cursor = Mock()
                cursor.exec_query.return_value = (None, [(1,)])
                with self.assertRaisesRegex(checker.MyError, "result not expected"):
                    checker.check_observer_status(cursor, "", timeout)
                self.assertEqual(sleep.call_args_list, [call(n) for n in delays])
                self.assertEqual(cursor.exec_query.call_count, len(delays) + 1)

    @patch.object(checker.time, "sleep")
    def test_observer_can_recover_on_last_poll(self, sleep):
        cursor = Mock()
        cursor.exec_query.side_effect = [(None, [(1,)]), (None, [(1,)]), (None, [(0,)])]
        checker.check_observer_status(cursor, "", 15)
        self.assertEqual(sleep.call_args_list, [call(10), call(5)])
        self.assertEqual(cursor.exec_query.call_count, 3)

    @patch.object(checker.time, "sleep")
    def test_healthy_observer_returns_immediately(self, sleep):
        cursor = Mock()
        cursor.exec_query.return_value = (None, [(0,)])
        checker.check_observer_status(cursor, "", 15)
        sleep.assert_not_called()
        self.assertEqual(cursor.exec_query.call_count, 1)

    @patch.object(checker.time, "sleep")
    def test_schema_refresh_requires_a_positive_result(self, sleep):
        cursor = Mock()
        cursor.exec_query.return_value = (None, [(0,)])
        with self.assertRaisesRegex(checker.MyError, "result not expected"):
            checker.check_schema_status(cursor, 9)
        sleep.assert_called_once_with(9)
        self.assertEqual(cursor.exec_query.call_count, 2)
