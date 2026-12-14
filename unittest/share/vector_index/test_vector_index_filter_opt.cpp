/**
 * Copyright (c) 2024 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#define USING_LOG_PREFIX SHARE

#include <gtest/gtest.h>
#include <algorithm>
#include <climits>
#include <memory>
#include <utility>
#include <unordered_set>
#include <vector>
#include "lib/alloc/ob_malloc_allocator.h"
#include "roaring/roaring64.h"
#include "share/vector_index/ob_plugin_vector_index_adaptor.h"
#include "share/vector_index/ob_plugin_vector_index_util.h"

using namespace oceanbase::common;
using namespace oceanbase::share;

namespace oceanbase
{
namespace unittest
{

class TestVectorIndexFilterOpt : public ::testing::Test
{
public:
  static const uint64_t TEST_TENANT_ID = 1001;

  static void SetUpTestCase()
  {
    lib::ObMallocAllocator::get_instance()->create_and_add_tenant_allocator(TEST_TENANT_ID);
  }

  static void TearDownTestCase()
  {
    lib::ObMallocAllocator::get_instance()->recycle_tenant_allocator(TEST_TENANT_ID);
  }
};

TEST_F(TestVectorIndexFilterOpt, test_vid_range_overlap)
{
  roaring::api::roaring64_bitmap_t *empty_rb = roaring::api::roaring64_bitmap_create();
  ASSERT_NE(nullptr, empty_rb);
  ObHnswBitmapFilter filter(TEST_TENANT_ID);
  filter.set_roaring_bitmap(empty_rb);
  ASSERT_TRUE(filter.is_empty());
  ASSERT_FALSE(filter.has_overlap_with_vid_range(1, 1000));
  ASSERT_TRUE(filter.has_overlap_with_vid_range(INT64_MAX, 0));   // invalid bound -> conservative true
  ASSERT_TRUE(filter.has_overlap_with_vid_range(-10, 100));       // negative bound -> conservative true

  roaring::api::roaring64_bitmap_t *rb = roaring::api::roaring64_bitmap_create();
  ASSERT_NE(nullptr, rb);
  roaring::api::roaring64_bitmap_add(rb, 100);
  roaring::api::roaring64_bitmap_add(rb, 500);
  roaring::api::roaring64_bitmap_add(rb, 1000);
  roaring::api::roaring64_bitmap_add(rb, 1200);
  filter.set_roaring_bitmap(rb);
  ASSERT_FALSE(filter.is_empty());

  // Disjoint ranges
  ASSERT_FALSE(filter.has_overlap_with_vid_range(0, 99));
  ASSERT_FALSE(filter.has_overlap_with_vid_range(1201, 5000));
  ASSERT_FALSE(filter.has_overlap_with_vid_range(101, 499));
  ASSERT_FALSE(filter.has_overlap_with_vid_range(501, 999));

  // Overlapping and exact-endpoint ranges
  ASSERT_TRUE(filter.has_overlap_with_vid_range(100, 100));
  ASSERT_TRUE(filter.has_overlap_with_vid_range(500, 500));
  ASSERT_TRUE(filter.has_overlap_with_vid_range(1000, 1000));
  ASSERT_TRUE(filter.has_overlap_with_vid_range(1200, 1200));
  ASSERT_TRUE(filter.has_overlap_with_vid_range(0, 100));
  ASSERT_TRUE(filter.has_overlap_with_vid_range(400, 600));
  ASSERT_TRUE(filter.has_overlap_with_vid_range(0, 5000));

  // Invalid / negative bounds remain conservatively true
  ASSERT_TRUE(filter.has_overlap_with_vid_range(INT64_MAX, 0));
  ASSERT_TRUE(filter.has_overlap_with_vid_range(-1, 50));

  filter.set_roaring_bitmap(nullptr);
  filter.reset();
  roaring::api::roaring64_bitmap_free(empty_rb);
  roaring::api::roaring64_bitmap_free(rb);
}

TEST_F(TestVectorIndexFilterOpt, test_dense_bitset_conversion_and_reuse)
{
  // 1. Small span (<= 64K) converts even with small search_budget
  {
    roaring::api::roaring64_bitmap_t *rb = roaring::api::roaring64_bitmap_create();
    ASSERT_NE(nullptr, rb);
    for (uint64_t v = 1000; v <= 50000; v += 37) {
      roaring::api::roaring64_bitmap_add(rb, v);
    }
    const uint64_t expected_cnt = roaring::api::roaring64_bitmap_get_cardinality(rb);

    ObHnswBitmapFilter filter(TEST_TENANT_ID);
    filter.set_roaring_bitmap(rb);
    filter.try_convert_roaring_to_byte_array(10);

    obvsag::FastFilterDesc desc;
    filter.get_fast_filter_desc(desc);
    ASSERT_EQ(obvsag::FastFilterType::BYTE_ARRAY, desc.type_);
    ASSERT_NE(nullptr, desc.byte_array_);
    ASSERT_EQ(static_cast<uint64_t>(1000), desc.base_);
    ASSERT_GE(desc.capacity_, static_cast<uint64_t>(49001));
    ASSERT_EQ(static_cast<int>(expected_cnt), filter.get_valid_cnt());

    const int64_t probe_ids[] = {-1, 0, 999, 1000, 1001, 1037, 49999, 50000, 50001, 100000};
    for (int64_t id : probe_ids) {
      const bool expected = id >= 0 && roaring::api::roaring64_bitmap_contains(rb, static_cast<uint64_t>(id));
      ASSERT_EQ(expected, filter.test(id)) << "mismatch at id=" << id;
    }

    filter.set_roaring_bitmap(nullptr);
    filter.reset();
    roaring::api::roaring64_bitmap_free(rb);
  }

  // 2. Medium span (200K): skipped for small search_budget (<256), converted for large search_budget (>=256)
  {
    roaring::api::roaring64_bitmap_t *rb = roaring::api::roaring64_bitmap_create();
    ASSERT_NE(nullptr, rb);
    for (uint64_t v = 10; v <= 200010; v += 100) {
      roaring::api::roaring64_bitmap_add(rb, v);
    }
    const uint64_t expected_cnt = roaring::api::roaring64_bitmap_get_cardinality(rb);

    ObHnswBitmapFilter filter(TEST_TENANT_ID);
    filter.set_roaring_bitmap(rb);

    // Small budget -> stays ROARING_BITMAP
    filter.try_convert_roaring_to_byte_array(50);
    obvsag::FastFilterDesc desc;
    filter.get_fast_filter_desc(desc);
    ASSERT_EQ(obvsag::FastFilterType::ROARING_BITMAP, desc.type_);
    ASSERT_EQ(static_cast<uint64_t>(10), desc.min_id_);
    ASSERT_EQ(static_cast<uint64_t>(200010), desc.max_id_);

    // Large budget -> converts to BYTE_ARRAY
    filter.try_convert_roaring_to_byte_array(5000);
    filter.get_fast_filter_desc(desc);
    ASSERT_EQ(obvsag::FastFilterType::BYTE_ARRAY, desc.type_);
    ASSERT_EQ(static_cast<int>(expected_cnt), filter.get_valid_cnt());
    ASSERT_TRUE(filter.test(10));
    ASSERT_FALSE(filter.test(11));
    ASSERT_TRUE(filter.test(200010));
    ASSERT_FALSE(filter.test(200011));

    // Multi-round reuse (simulating query_next_result calling set_roaring_bitmap + convert again)
    roaring::api::roaring64_bitmap_add(rb, 200011);
    filter.set_roaring_bitmap(rb);
    filter.try_convert_roaring_to_byte_array(5000);
    filter.get_fast_filter_desc(desc);
    ASSERT_EQ(obvsag::FastFilterType::BYTE_ARRAY, desc.type_);
    ASSERT_EQ(static_cast<int>(expected_cnt + 1), filter.get_valid_cnt());
    ASSERT_TRUE(filter.test(200011));

    filter.set_roaring_bitmap(nullptr);
    filter.reset();
    roaring::api::roaring64_bitmap_free(rb);
  }

  // 3. Oversized span (>= 16M) stays ROARING_BITMAP even with large search_budget
  {
    roaring::api::roaring64_bitmap_t *rb = roaring::api::roaring64_bitmap_create();
    ASSERT_NE(nullptr, rb);
    roaring::api::roaring64_bitmap_add(rb, 100);
    roaring::api::roaring64_bitmap_add(rb, 100 + ObHnswBitmapFilter::DENSE_BITSET_MAX_SPAN);

    ObHnswBitmapFilter filter(TEST_TENANT_ID);
    filter.set_roaring_bitmap(rb);
    filter.try_convert_roaring_to_byte_array(5000);

    obvsag::FastFilterDesc desc;
    filter.get_fast_filter_desc(desc);
    ASSERT_EQ(obvsag::FastFilterType::ROARING_BITMAP, desc.type_);
    ASSERT_EQ(static_cast<uint64_t>(100), desc.min_id_);
    ASSERT_EQ(static_cast<uint64_t>(100) + ObHnswBitmapFilter::DENSE_BITSET_MAX_SPAN, desc.max_id_);
    ASSERT_TRUE(filter.test(100));
    ASSERT_FALSE(filter.test(99));
    ASSERT_TRUE(filter.test(static_cast<int64_t>(static_cast<uint64_t>(100) + ObHnswBitmapFilter::DENSE_BITSET_MAX_SPAN)));
    ASSERT_FALSE(filter.test(static_cast<int64_t>(static_cast<uint64_t>(101) + ObHnswBitmapFilter::DENSE_BITSET_MAX_SPAN)));

    filter.set_roaring_bitmap(nullptr);
    filter.reset();
    roaring::api::roaring64_bitmap_free(rb);
  }
}

TEST_F(TestVectorIndexFilterOpt, conversion_budget_and_inclusive_vid_endpoints)
{
  using namespace roaring::api;
  const int64_t first = (1LL << 32) - 1;
  const int64_t last = first + 65536;
  std::unique_ptr<roaring64_bitmap_t, decltype(&roaring64_bitmap_free)> bitmap(
      roaring64_bitmap_create(), roaring64_bitmap_free);
  ASSERT_NE(nullptr, bitmap.get());
  roaring64_bitmap_add(bitmap.get(), first);
  roaring64_bitmap_add(bitmap.get(), last);
  ObHnswBitmapFilter filter(TEST_TENANT_ID);
  filter.set_roaring_bitmap(bitmap.get());
  filter.try_convert_roaring_to_byte_array(255);
  ASSERT_EQ(ObHnswBitmapFilter::ROARING_BITMAP, filter.type_);
  EXPECT_FALSE(filter.has_overlap_with_vid_range(first + 1, last - 1));
  filter.try_convert_roaring_to_byte_array(256);
  ASSERT_EQ(ObHnswBitmapFilter::BYTE_ARRAY, filter.type_);
  EXPECT_TRUE(filter.test(first));
  EXPECT_TRUE(filter.test(last));
  EXPECT_FALSE(filter.test(last + 1));
  EXPECT_FALSE(filter.has_overlap_with_vid_range(last + 1, last + 7));
  EXPECT_TRUE(filter.has_overlap_with_vid_range(last, last));
  filter.reset();
  EXPECT_EQ(2U, roaring64_bitmap_get_cardinality(bitmap.get()));
}

TEST_F(TestVectorIndexFilterOpt, test_add_and_upgrade_min_max)
{
  ObArenaAllocator alloc(ObMemAttr(TEST_TENANT_ID, "TestVecFlt"));
  ObHnswBitmapFilter filter(TEST_TENANT_ID, ObHnswBitmapFilter::FilterType::BYTE_ARRAY, 0, &alloc);
  ASSERT_EQ(OB_SUCCESS, filter.init(100, 200));
  ASSERT_EQ(OB_SUCCESS, filter.add(110));
  ASSERT_EQ(OB_SUCCESS, filter.add(150));

  obvsag::FastFilterDesc desc;
  filter.get_fast_filter_desc(desc);
  ASSERT_EQ(obvsag::FastFilterType::BYTE_ARRAY, desc.type_);

  // Out-of-range add triggers upgrade_to_roaring_bitmap()
  ASSERT_EQ(OB_SUCCESS, filter.add(500));
  ASSERT_EQ(OB_SUCCESS, filter.add(50));
  ASSERT_EQ(OB_SUCCESS, filter.add(1000));

  filter.get_fast_filter_desc(desc);
  ASSERT_EQ(obvsag::FastFilterType::ROARING_BITMAP, desc.type_);
  ASSERT_EQ(static_cast<uint64_t>(50), desc.min_id_);
  ASSERT_EQ(static_cast<uint64_t>(1000), desc.max_id_);

  ASSERT_TRUE(filter.test(50));
  ASSERT_TRUE(filter.test(110));
  ASSERT_TRUE(filter.test(150));
  ASSERT_TRUE(filter.test(500));
  ASSERT_TRUE(filter.test(1000));
  ASSERT_FALSE(filter.test(49));
  ASSERT_FALSE(filter.test(200));
  ASSERT_FALSE(filter.test(1001));

  filter.reset();
}

TEST_F(TestVectorIndexFilterOpt, test_large_k_multi_segment_merge)
{
  const int64_t seg_sizes[3] = {5000, 5000, 1824};
  std::vector<int64_t> vids[3];
  std::vector<float> dists[3];
  ObVsagQueryResult seg_res[3];

  for (int s = 0; s < 3; ++s) {
    vids[s].resize(seg_sizes[s]);
    dists[s].resize(seg_sizes[s]);
    for (int64_t i = 0; i < seg_sizes[s]; ++i) {
      // Introduce cross-segment duplicate vids on every 10th item
      if (i % 10 == 0 && s > 0) {
        vids[s][i] = i; // overlaps with seg 0
      } else {
        vids[s][i] = s * 1000000LL + i;
      }
      dists[s][i] = static_cast<float>(i) * 0.1f + static_cast<float>(s) * 0.03f;
    }
    seg_res[s].total_ = seg_sizes[s];
    seg_res[s].vids_ = vids[s].data();
    seg_res[s].distances_ = dists[s].data();
    seg_res[s].idx_ = 0;
  }

  ObVsagQueryResultArray results;
  for (int s = 0; s < 3; ++s) {
    ASSERT_EQ(OB_SUCCESS, results.push_back(&seg_res[s]));
  }

  // 1. sort_merge_delta_and_snap_vids for Top-5000
  {
    const int64_t topk = 5000;
    std::vector<int64_t> merged_vids(topk);
    std::vector<float> merged_dists(topk);
    int64_t *vids_ptr = merged_vids.data();
    float *dists_ptr = merged_dists.data();
    ObVecExtraInfoPtr extra_info;
    int64_t actual_cnt = 0;

    ASSERT_EQ(OB_SUCCESS, ObPluginVectorIndexHelper::sort_merge_delta_and_snap_vids(
        results, topk, actual_cnt, vids_ptr, dists_ptr, extra_info));
    ASSERT_EQ(topk, actual_cnt);

    // Independent reference: sort all candidates, then take the first K distinct VIDs.
    std::vector<std::pair<float, int64_t>> reference;
    for (int s = 0; s < 3; ++s) {
      for (int64_t i = 0; i < seg_sizes[s]; ++i) {
        reference.emplace_back(dists[s][i], vids[s][i]);
      }
    }
    std::sort(reference.begin(), reference.end());
    std::unordered_set<int64_t> seen;
    int64_t pos = 0;
    for (const auto &candidate : reference) {
      if (seen.insert(candidate.second).second) {
        ASSERT_EQ(candidate.second, merged_vids[pos]) << pos;
        ASSERT_FLOAT_EQ(candidate.first, merged_dists[pos]) << pos;
        if (++pos == topk) {
          break;
        }
      }
    }
    ASSERT_EQ(topk, pos);
  }

  // 2. driect_merge_delta_and_snap_vids across all 3 segments
  {
    for (int s = 0; s < 3; ++s) {
      seg_res[s].idx_ = 0;
    }
    const int64_t max_total = seg_sizes[0] + seg_sizes[1] + seg_sizes[2];
    std::vector<int64_t> merged_vids(max_total);
    std::vector<float> merged_dists(max_total);
    int64_t *vids_ptr = merged_vids.data();
    float *dists_ptr = merged_dists.data();
    ObVecExtraInfoPtr extra_info;
    int64_t actual_cnt = 0;

    ASSERT_EQ(OB_SUCCESS, ObPluginVectorIndexHelper::driect_merge_delta_and_snap_vids(
        results, actual_cnt, vids_ptr, dists_ptr, extra_info));

    std::unordered_set<int64_t> expected_unique;
    for (int s = 0; s < 3; ++s) {
      for (int64_t v : vids[s]) {
        expected_unique.insert(v);
      }
    }
    ASSERT_EQ(static_cast<int64_t>(expected_unique.size()), actual_cnt);
    std::unordered_set<int64_t> got_unique(merged_vids.begin(), merged_vids.begin() + actual_cnt);
    ASSERT_EQ(expected_unique, got_unique);
  }
}

}  // namespace unittest
}  // namespace oceanbase

int main(int argc, char **argv)
{
  ::testing::InitGoogleTest(&argc, argv);
  OB_LOGGER.set_log_level("INFO");
  return RUN_ALL_TESTS();
}
