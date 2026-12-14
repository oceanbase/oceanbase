/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#include <gtest/gtest.h>
#include "share/vector_index/ob_vector_segment_search_policy.h"

namespace oceanbase
{
namespace unittest
{
using namespace share::segment_search;

TEST(TestVectorSegmentSearchPolicy, full_first_search_keeps_original_ef)
{
  // Below the pruning threshold and when the initial budget already covers K.
  for (int64_t k : {10, 50, 63, 64, 100, 128}) {
    EXPECT_EQ(128, search_ef(SearchPhase::FULL, k, 128)) << "k=" << k;
  }
  EXPECT_EQ(256, search_ef(SearchPhase::FULL, 256, 256));
  EXPECT_EQ(5000, search_ef(SearchPhase::FULL, 5000, 5000));
  EXPECT_EQ(128, search_ef(SearchPhase::FULL, 5000, 128));
}

TEST(TestVectorSegmentSearchPolicy, only_escalation_applies_double_k_and_floor)
{
  EXPECT_EQ(128, search_ef(SearchPhase::PRUNED_INITIAL, 50, 128));
  EXPECT_EQ(311, search_ef(SearchPhase::PRUNED_INITIAL, 311, 128));
  EXPECT_EQ(256, search_ef(SearchPhase::ESCALATED, 50, 128));
  EXPECT_EQ(622, search_ef(SearchPhase::ESCALATED, 311, 128));
  EXPECT_EQ(1024, search_ef(SearchPhase::ESCALATED, 311, 1024));
}

TEST(TestVectorSegmentSearchPolicy, id_check_error_discards_partial_results)
{
  const int64_t vids[] = {10, 20, 30};
  const float distances[] = {0.1f, -1.0f, -1.0f};
  VidDistPair pairs[3];
  for (int start : {0, 1}) {
    int64_t kept = -1;
    int64_t comparisons = 0;
    int calls = 0;
    auto fail_check = [&calls](int64_t vid, bool &exist) {
      ++calls;
      EXPECT_EQ(20, vid);
      exist = true; // An error invalidates the out parameter.
      return false;
    };
    EXPECT_FALSE(filter_brute_force_candidates(vids + start, distances + start, 3 - start,
        FLT_MAX, -FLT_MAX, fail_check, pairs, kept, comparisons));
    EXPECT_EQ(0, kept);
    EXPECT_EQ(1, calls);
  }
}

TEST(TestVectorSegmentSearchPolicy, valid_negative_one_and_missing_id_are_distinct)
{
  const int64_t vids[] = {10, 20, 30, 40, 50};
  const float distances[] = {-1.0f, -1.0f, 0.5f, 0.6f, -2.0f};
  VidDistPair pairs[5];
  int64_t kept = 0;
  int64_t comparisons = 0;
  int calls = 0;
  auto check_id = [&calls](int64_t vid, bool &exist) {
    ++calls;
    exist = vid == 10;
    return true;
  };
  ASSERT_TRUE(filter_brute_force_candidates(vids, distances, 5, 0.5f, -2.0f,
      check_id, pairs, kept, comparisons));
  ASSERT_EQ(2, kept);
  EXPECT_EQ(2, calls);
  EXPECT_EQ(10, pairs[0].vid_);
  EXPECT_FLOAT_EQ(-1.0f, pairs[0].dist_);
  EXPECT_EQ(30, pairs[1].vid_);
  EXPECT_EQ(7, comparisons);
}

TEST(TestVectorSegmentSearchPolicy, missing_id_returns_empty_without_retry)
{
  const int64_t vid = 10;
  const float distance = -1.0f;
  VidDistPair pair;
  int64_t kept = -1;
  int64_t comparisons = 0;
  auto missing = [](int64_t, bool &exist) {
    exist = false;
    return true;
  };
  EXPECT_TRUE(filter_brute_force_candidates(&vid, &distance, 1, FLT_MAX, -FLT_MAX,
      missing, &pair, kept, comparisons));
  EXPECT_EQ(0, kept);
}

} // namespace unittest
} // namespace oceanbase

int main(int argc, char **argv)
{
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
