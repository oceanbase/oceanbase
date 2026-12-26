import unittest
from unittest.mock import Mock, call, patch

import mysql.connector

import import_srs_data as srs


class SrsDataImportTest(unittest.TestCase):
    def setUp(self):
        self.importer = srs.SrsDataImporter()
        self.importer.conn = Mock()
        self.importer.cur = Mock()
        self.importer.sql_list = ["START TRANSACTION;", "REPLACE INTO t VALUES (1);", "COMMIT;"]
        self.importer.print_srs_sql = False
        self.importer.upgrade_mode = False

    def test_failed_statement_rolls_back_and_stops(self):
        self.importer.cur.execute.side_effect = [None, mysql.connector.Error("failed statement")]
        with self.assertRaises(SystemExit) as error:
            self.importer.execute_sql()
        self.assertTrue(error.exception.code)
        self.importer.conn.rollback.assert_called_once_with()
        self.assertEqual(self.importer.cur.execute.call_count, 2)

    def test_success_runs_through_commit(self):
        self.importer.execute_sql()
        self.importer.conn.rollback.assert_not_called()
        self.assertEqual(self.importer.cur.execute.call_args_list, [call(sql) for sql in self.importer.sql_list])

    @patch.object(srs, "SrsDataImporter")
    def test_upgrade_mode_reports_failure(self, importer):
        importer.return_value.upgrade_mode = True
        with self.assertRaises(SystemExit) as error:
            srs.main()
        self.assertTrue(error.exception.code)
        importer.return_value.execute_sql.assert_not_called()


if __name__ == "__main__":
    unittest.main()
