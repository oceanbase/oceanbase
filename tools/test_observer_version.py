import unittest
from unittest.mock import Mock, patch

from upgrade import upgrade_checker as checker


class ObserverVersionTest(unittest.TestCase):
    def setUp(self):
        failures = patch.object(checker, "fail_list", [])
        self.failures = failures.start()
        self.addCleanup(failures.stop)

    def check(self, rows, minimum="4.3.0.0"):
        cursor = Mock()
        cursor.exec_query.return_value = (None, rows)
        params = checker.UpgradeParams()
        params.old_version = minimum
        with patch.object(checker.logging, "info") as info:
            checker.check_observer_version(cursor, params)
        return info

    def test_numeric_comparison(self):
        for actual, minimum in (
            ("4.3.0.0", "4.3.0.0"),
            ("4.10.0.0", "4.3.0.0"),
            ("4.3.5.10", "4.3.5.9"),
        ):
            with self.subTest(actual=actual, minimum=minimum):
                self.failures.clear()
                self.check([(actual,)], minimum)
                checker.check_fail_list()

    def test_older_version_is_not_logged_as_success(self):
        info = self.check([("4.2.1.0",)])
        info.assert_not_called()
        with self.assertRaisesRegex(checker.MyError, "actual version:4[.]2[.]1[.]0"):
            checker.check_fail_list()

    def test_single_digit_patch_is_older_than_ten(self):
        self.check([("4.3.5.9",)], "4.3.5.10")
        with self.assertRaisesRegex(checker.MyError, "old observer version"):
            checker.check_fail_list()

    def test_missing_version_reaches_failure_summary(self):
        self.check([])
        with self.assertRaisesRegex(checker.MyError, "min_observer_version is not sync"):
            checker.check_fail_list()

    def test_unsynced_versions_do_not_report_success(self):
        info = self.check([("4.3.0.0",), ("4.3.1.0",)])
        self.assertEqual(["min_observer_version is not sync"], self.failures)
        info.assert_not_called()

    def test_invalid_column_count_is_reported(self):
        self.check([()])
        self.assertEqual(["column cnt not match"], self.failures)
