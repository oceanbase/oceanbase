import unittest
from unittest.mock import Mock, patch

from upgrade import upgrade_checker as checker


class UpgradeCheckerVersionTest(unittest.TestCase):
    def setUp(self):
        failures = patch.object(checker, "fail_list", [])
        self.failures = failures.start()
        self.addCleanup(failures.stop)

    def cursor(self, observer, compatible):
        def query(sql):
            if "min_observer_version" in sql:
                return None, [(observer,)]
            if "name='compatible'" in sql:
                return None, [(v,) for v in compatible]
            if "CDB_OB_MAJOR_COMPACTION" in sql:
                return None, [(0,)]
            if "__all_virtual_tablet_compaction_info" in sql:
                return None, [(2,)]
            if "__all_virtual_table " in sql:
                return None, [(1,)]
            self.fail("Unexpected query: " + sql)

        cursor = Mock()
        cursor.exec_query.side_effect = query
        return cursor

    def test_unsynced_compatible_is_reported_before_checking_tablets(self):
        cursor = self.cursor("4.3.5.0", ["4.3.2.0", "4.3.5.0"])
        checker.check_cluster_status(cursor)
        self.assertEqual(self.failures, ["compatible is not sync"])

    def test_compaction_is_checked_for_older_tenants(self):
        cursor = self.cursor("4.3.5.0", ["4.3.5.0"])
        checker.check_cluster_status(cursor)
        self.assertEqual(self.failures, ["2 tablet is merging, please check"])

    def test_old_data_version_skips_cs_encoding_check(self):
        cursor = self.cursor("4.3.2.0", ["4.2.1.0"])
        checker.check_cs_encoding_arch_dependency_compatiblity(cursor, "avx2_not_support")
        self.assertEqual(self.failures, [])

    def test_cs_encoding_still_blocks_incompatible_tables(self):
        cursor = self.cursor("4.3.2.0", ["4.3.0.0"])
        checker.check_cs_encoding_arch_dependency_compatiblity(cursor, "avx2_not_support")
        self.assertEqual(len(self.failures), 1)
        self.assertIn("cs_encoding_row_store", self.failures[0])

    def test_new_observer_skips_legacy_checks(self):
        cursor = self.cursor("4.5.0.0", [])
        checker.check_cluster_status(cursor)
        checker.check_cs_encoding_arch_dependency_compatiblity(cursor, "avx2_not_support")
        self.assertEqual(self.failures, [])
        self.assertEqual(cursor.exec_query.call_count, 3)
