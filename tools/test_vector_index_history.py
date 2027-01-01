import unittest

from upgrade import upgrade_health_checker as checker


class VectorIndexHistoryTest(unittest.TestCase):
    def setUp(self):
        self.history = {}

    def poll(self, number, gap, replicas=2, bitmap=None):
        rows = []
        for server in range(replicas):
            sync = "snap_cnt=5,incr_cnt={}".format(server * gap)
            if bitmap is not None:
                sync += ",vbitmap_cnt={}".format(bitmap)
            rows.append((1001, 42, "127.0.0.1", 2882 + server, "{" + sync + "}", 7, 8, 9))
        grouped = checker.group_by_tenant_and_tablet(rows)
        status, _ = checker.check_vector_index_loaded_one_round(
            grouped, {1001: {9: 2}}, self.history, number, 30)
        return status

    def test_threshold_applies_to_all_three_rounds(self):
        statuses = [self.poll(i, gap) for i, gap in enumerate([1200, 1000, 900, 910, 900])]
        self.assertEqual(["retry"] * 4 + ["success"], statuses)

    def test_missing_replica_breaks_the_sequence(self):
        statuses = [self.poll(i, 600, count) for i, count in enumerate([2, 2, 1, 2, 2, 2])]
        self.assertEqual(["retry"] * 5 + ["success"], statuses)

    def test_empty_query_between_rounds(self):
        # Empty query results bypass the per-tenant check for round 2.
        statuses = [self.poll(i, 600) for i in [0, 1, 3, 4, 5]]
        self.assertEqual(["retry"] * 4 + ["success"], statuses)

    def test_bitmap_must_be_observed_in_six_consecutive_rounds(self):
        samples = [4, 4, 4, 4, 4, None, 4, 4, 4, 4, 4, 4]
        statuses = [self.poll(i, 1500, bitmap=value) for i, value in enumerate(samples)]
        self.assertEqual(["retry"] * 11 + ["success"], statuses)

    def test_expansion_limit_still_applies(self):
        statuses = [self.poll(i, gap) for i, gap in enumerate([500, 701, 701, 701])]
        self.assertEqual(["retry"] * 3 + ["success"], statuses)

    def test_small_difference_passes_immediately(self):
        self.assertEqual("success", self.poll(0, 499))
