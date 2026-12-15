/**
 * Copyright (c) 2024 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#define USING_LOG_PREFIX SHARE

#include <gtest/gtest.h>
#include <algorithm>
#include <climits>
#include <cstdlib>
#include <memory>
#include <utility>
#include <unordered_set>
#include <vector>
#include "lib/alloc/ob_malloc_allocator.h"
#include "roaring/roaring64.h"
#include "lib/alloc/alloc_struct.h"
#include "share/allocator/ob_tenant_vector_allocator.h"
// Install a real VSAG index without starting a tenant's memory throttle service.
#define private public
#include "share/vector_index/ob_vector_index_segment.h"
#undef private
#include "share/vector_index/ob_plugin_vector_index_adaptor.h"
#include "share/vector_index/ob_plugin_vector_index_util.h"
#include "share/vector_index/ob_vector_index_distance_prune.h"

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

TEST_F(TestVectorIndexFilterOpt, test_topk_distance_bound_and_batch_k)
{
  ObArenaAllocator alloc(ObMemAttr(TEST_TENANT_ID, "TestDistBnd"));
  ObTopKDistanceBound bound;
  ASSERT_EQ(OB_SUCCESS, bound.init(&alloc, 5));
  ASSERT_TRUE(bound.is_inited());
  ASSERT_FALSE(bound.has_bound());
  ASSERT_EQ(FLT_MAX, bound.get_bound());

  // 1. First segment has only 3 results (< K=5) -> still no bound
  const int64_t seg0_vids[3] = {10, 20, 30};
  const float seg0_dists[3] = {1.0f, 2.0f, 3.0f};
  ASSERT_EQ(OB_SUCCESS, bound.update_from_segment(seg0_vids, seg0_dists, 3));
  ASSERT_FALSE(bound.has_bound());

  // 2. Duplicate vids from another segment do NOT count toward filling K
  const int64_t dup_vids[2] = {10, 20};
  const float dup_dists[2] = {0.5f, 0.6f};
  ASSERT_EQ(OB_SUCCESS, bound.update_from_segment(dup_vids, dup_dists, 2));
  ASSERT_FALSE(bound.has_bound());

  // 3. Adding 3 more distinct vids fills K=5 -> bound is 5th smallest = 4.0f
  const int64_t seg1_vids[3] = {40, 50, 60};
  const float seg1_dists[3] = {1.5f, 4.0f, 5.0f};
  ASSERT_EQ(OB_SUCCESS, bound.update_from_segment(seg1_vids, seg1_dists, 3));
  ASSERT_TRUE(bound.has_bound());
  ASSERT_FLOAT_EQ(4.0f, bound.get_bound());

  // 4. Closer distinct vids tighten bound: top-5 becomes {0.2, 0.8, 1.0, 1.5, 2.0} -> bound = 2.0f
  const int64_t seg2_vids[3] = {70, 80, 90};
  const float seg2_dists[3] = {0.2f, 0.8f, 9.0f};
  ASSERT_EQ(OB_SUCCESS, bound.update_from_segment(seg2_vids, seg2_dists, 3));
  ASSERT_FLOAT_EQ(2.0f, bound.get_bound());

  // 5. Negative (IP) and zero distances tighten bound cleanly
  const int64_t seg3_vids[2] = {100, 101};
  const float seg3_dists[2] = {-0.8f, 0.0f};
  ASSERT_EQ(OB_SUCCESS, bound.update_from_segment(seg3_vids, seg3_dists, 2));
  ASSERT_FLOAT_EQ(1.0f, bound.get_bound());

  bound.reset();
}

TEST_F(TestVectorIndexFilterOpt, initial_batch_k_uses_poisson_quantile)
{
  const int64_t total = 4000000;
  ASSERT_EQ(5000, ObTopKDistanceBound::calc_initial_batch_k(0, total, 5000));
  ASSERT_EQ(0, ObTopKDistanceBound::calc_initial_batch_k(100, total, 0));
  ASSERT_EQ(4, ObTopKDistanceBound::calc_initial_batch_k(200, total, 5000));
  ASSERT_EQ(5, ObTopKDistanceBound::calc_initial_batch_k(201, total, 5000));
  ASSERT_EQ(20000, ObTopKDistanceBound::calc_initial_batch_k(total, total, 20000));
  ASSERT_EQ(198, ObTopKDistanceBound::calc_initial_batch_k(120000, total, 5000));
  ASSERT_EQ(226, ObTopKDistanceBound::calc_initial_batch_k(120001, total, 5000));
  ASSERT_EQ(46, ObTopKDistanceBound::calc_initial_batch_k(20000, total, 5000));
  ASSERT_EQ(3, ObTopKDistanceBound::calc_initial_batch_k(3, total, 5000));
  ASSERT_EQ(2688, ObTopKDistanceBound::calc_initial_batch_k(2000000, total, 5000));
  ASSERT_EQ(5000, ObTopKDistanceBound::calc_initial_batch_k(3800000, total, 5000));
  ASSERT_EQ(100, ObTopKDistanceBound::calc_initial_batch_k(6000, 6000, 100));
  ASSERT_EQ(5000, ObTopKDistanceBound::calc_initial_batch_k(120000, 0, 5000));
}

// Only the allocation backend is substituted. Both search paths use the real
// HNSW index, segment handler and result merger.
class TestSegmentSearch : public TestVectorIndexFilterOpt
{
protected:
  class IndexAllocator final : public ObVsagMemContext
  {
  public:
    IndexAllocator() : ObVsagMemContext(nullptr) {}
    void *Allocate(size_t size) override { return std::malloc(size); }
    void *Reallocate(void *ptr, size_t size) override { return std::realloc(ptr, size); }
    void Deallocate(void *ptr) override { std::free(ptr); }
  };

  enum { DIM = 32, K_LIMIT = 256, INCR_ROWS = 512, TOTAL_ROWS = 2560 };
  ObArenaAllocator arena_{ObMemAttr(TEST_TENANT_ID, "TestSegSearch")};
  ObVectorQueryAdaptorResultContext ctx_{TEST_TENANT_ID, ObLSID(1001), 0, &arena_, &arena_};
  ObVectorQueryConditions cond_;
  ObVectorIndexSegQueryHandler handler_;
  ObVectorIndexSegmentQuerier base_;
  ObVectorIndexSegmentQuerier incr_;
  float query_[DIM] = {};

  void SetUp() override
  {
    ASSERT_TRUE(obvsag::is_init());
    cond_.query_limit_ = K_LIMIT;
    cond_.ef_search_ = 96;
    handler_.tenant_id_ = TEST_TENANT_ID;
    handler_.ctx_ = &ctx_;
    handler_.query_cond_ = &cond_;
    handler_.query_vector_ = query_;
    handler_.dim_ = DIM;
    handler_.valid_ratio_ = 1.0f;
    handler_.total_vec_cnt_ = TOTAL_ROWS;
    handler_.enable_distance_pruning_ = true;
    incr_.is_incr_ = true;
  }

  void build(ObVectorIndexSegmentQuerier &querier, int first, int count, const char *metric = "l2")
  {
    auto *seg = OB_NEWx(ObVectorIndexSegment, &arena_, &arena_);
    ASSERT_NE(nullptr, seg);
    ASSERT_EQ(OB_SUCCESS, querier.handle_.set_segment(seg));
    seg->tenant_id_ = TEST_TENANT_ID;
    seg->mem_ctx_ = OB_NEWx(IndexAllocator, &arena_);
    ASSERT_NE(nullptr, seg->mem_ctx_);
    ASSERT_EQ(OB_SUCCESS, obvsag::create_index(seg->index_, obvsag::HNSW_TYPE,
        "float32", metric, DIM, 16, 100, 96, seg->mem_ctx_));
    seg->is_inited_ = true;
    // One nonzero coordinate equal to VID gives a known, strictly ordered
    // nearest-neighbour sequence for queries off the half-integer grid.
    std::vector<float> data(count * DIM, 0);
    std::vector<int64_t> ids(count);
    for (int i = 0; i < count; ++i) {
      ids[i] = first + i;
      data[i * DIM] = static_cast<float>(ids[i]);
    }
    ASSERT_EQ(OB_SUCCESS, seg->build_index(data.data(), ids.data(), DIM, count));
  }

  void check_topk(float x, int64_t ef, int64_t expected_incr)
  {
    SCOPED_TRACE(::testing::Message() << "x=" << x << " ef=" << ef);
    query_[0] = x;
    cond_.ef_search_ = ef;
    std::vector<std::pair<float, int64_t>> exact;
    for (int64_t id = 1; id <= TOTAL_ROWS; ++id) {
      float delta = x - id;
      exact.emplace_back(delta * delta, id);
    }
    std::sort(exact.begin(), exact.end());
    for (bool prune : {false, true}) {
      SCOPED_TRACE(prune);
      ObVsagQueryResult base, incr;
      handler_.enable_distance_pruning_ = prune;
      handler_.prune_distance_bound_ = FLT_MAX;
      handler_.segment_querier_ = &base_;
      ASSERT_EQ(OB_SUCCESS, handler_.knn_search(base, 2));
      ASSERT_EQ(K_LIMIT, base.total_);
      handler_.segment_querier_ = &incr_;
      if (prune) {
        handler_.prune_distance_bound_ = base.distances_[K_LIMIT - 1];
      }
      ASSERT_EQ(OB_SUCCESS, handler_.knn_search(incr, 2));
      ASSERT_EQ(prune ? expected_incr : K_LIMIT, incr.total_);
      ObVsagQueryResultArray results;
      ASSERT_EQ(OB_SUCCESS, results.push_back(&base));
      ASSERT_EQ(OB_SUCCESS, results.push_back(&incr));
      int64_t vids[K_LIMIT], *out_ids = vids;
      float distances[K_LIMIT], *out_distances = distances;
      ObVecExtraInfoPtr extra;
      int64_t count = 0;
      ASSERT_EQ(OB_SUCCESS, ObPluginVectorIndexHelper::sort_merge_delta_and_snap_vids(
          results, K_LIMIT, count, out_ids, out_distances, extra));
      ASSERT_EQ(K_LIMIT, count);
      for (int i = 0; i < K_LIMIT; ++i) {
        ASSERT_EQ(exact[i].second, vids[i]) << i;
        ASSERT_FLOAT_EQ(exact[i].first, distances[i]) << i;
      }
    }
  }

  void setup_tiny(const char *metric = "l2")
  {
    ASSERT_NO_FATAL_FAILURE(build(incr_, 1, 16, metric));
    auto *seg = incr_.handle_.get();
    seg->ibitmap_ = OB_NEWx(ObVectorIndexRoaringBitMap, &arena_, &arena_, TEST_TENANT_ID);
    ASSERT_NE(nullptr, seg->ibitmap_);
    ASSERT_EQ(OB_SUCCESS, seg->ibitmap_->init(true, false));
    handler_.segment_querier_ = &incr_;
    handler_.total_vec_cnt_ = 16;
    cond_.query_limit_ = 4;
  }

  void insert_vid(int64_t vid)
  {
    lib::ObMallocHookAttrGuard guard(ObMemAttr(TEST_TENANT_ID, "VIBitmap"));
    roaring::api::roaring64_bitmap_add(incr_.handle_->ibitmap_->insert_bitmap_, vid);
  }
};

TEST_F(TestSegmentSearch, base_first_matches_exhaustive_and_full_k)
{
  ASSERT_NO_FATAL_FAILURE(build(base_, INCR_ROWS + 1, TOTAL_ROWS - INCR_ROWS));
  ASSERT_NO_FATAL_FAILURE(build(incr_, 1, INCR_ROWS));
  // Base covers [513, 2560]. At 630.25 its Kth hit is 768, so only
  // incremental VIDs [493, 512] survive the unmodified distance bound.
  ASSERT_NO_FATAL_FAILURE(check_topk(630.25f, 96, 20));
  ASSERT_NO_FATAL_FAILURE(check_topk(900.25f, 96, 0));
  // All top K are incremental. The Poisson budget is 91, so ef=96
  // escalates to iterator batches 192 + 64, ef=128 to a full-K retry.
  ASSERT_NO_FATAL_FAILURE(check_topk(0.25f, 96, K_LIMIT));
  ASSERT_NO_FATAL_FAILURE(check_topk(0.25f, 128, K_LIMIT));
}

TEST_F(TestSegmentSearch, tiny_bitmap_filter_and_distance_endpoints)
{
  ASSERT_NO_FATAL_FAILURE(setup_tiny());
  ObVsagQueryResult empty;
  ASSERT_EQ(OB_SUCCESS, handler_.knn_search(empty, 2));
  ASSERT_EQ(0, empty.total_);
  ObHnswBitmapFilter filter(TEST_TENANT_ID, ObHnswBitmapFilter::BYTE_ARRAY, 0, &arena_);
  ASSERT_EQ(OB_SUCCESS, filter.init(1, 16));
  for (int id : {1, 2, 3, 4, 5}) {
    insert_vid(id);
    if (id != 3) {
      ASSERT_EQ(OB_SUCCESS, filter.add(id));
    }
  }
  incr_.filter_ = &filter;
  incr_.reverse_filter_ = true;
  cond_.last_distance_ = 1.0f;
  handler_.prune_distance_bound_ = 16.0f;
  ObVsagQueryResult hits;
  ASSERT_EQ(OB_SUCCESS, handler_.knn_search(hits, 2));
  ASSERT_EQ(2, hits.total_);
  EXPECT_EQ(2, hits.vids_[0]);
  EXPECT_EQ(4, hits.vids_[1]);
  EXPECT_FLOAT_EQ(16.0f, hits.distances_[1]);
  filter.reset();
}

TEST_F(TestSegmentSearch, valid_ip_minus_one_and_missing_id_share_the_same_distance)
{
  ASSERT_NO_FATAL_FAILURE(setup_tiny("ip"));
  query_[0] = 1.0f;
  insert_vid(2);  // VSAG IP distance = 1 - dot(query, vector) = -1.
  insert_vid(99); // Missing ID also produces -1.
  ObVsagQueryResult hits;
  ASSERT_EQ(OB_SUCCESS, handler_.knn_search(hits, 2));
  ASSERT_EQ(1, hits.total_);
  EXPECT_EQ(2, hits.vids_[0]);
  EXPECT_FLOAT_EQ(-1.0f, hits.distances_[0]);
}

TEST_F(TestSegmentSearch, failed_id_check_discards_partial_brute_force_results)
{
  ASSERT_NO_FATAL_FAILURE(setup_tiny());
  insert_vid(2);
  insert_vid(99); // Missing ID after a valid candidate.
  ObVsagQueryResult known_missing;
  ASSERT_EQ(OB_SUCCESS, handler_.knn_search(known_missing, 2));
  ASSERT_EQ(1, known_missing.total_);
  ASSERT_EQ(2, known_missing.vids_[0]);

  // Only check_id_exist checks this flag. Keep the underlying graph usable
  // so the public search must retry rather than publish the partial result.
  incr_.handle_->is_inited_ = false;
  ObVsagQueryResult retried;
  ASSERT_EQ(OB_SUCCESS, handler_.knn_search(retried, 2));
  ASSERT_EQ(4, retried.total_);
  for (int i = 0; i < 4; ++i) {
    EXPECT_EQ(i + 1, retried.vids_[i]);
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
