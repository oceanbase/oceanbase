/**
 * Copyright (c) 2024 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#ifndef OCEANBASE_SHARE_VECTOR_INDEX_DISTANCE_PRUNE_H_
#define OCEANBASE_SHARE_VECTOR_INDEX_DISTANCE_PRUNE_H_

#include <float.h>
#include <stdint.h>
#include "lib/allocator/ob_allocator.h"
#include "lib/hash/ob_hashset.h"

namespace oceanbase
{
namespace share
{

// Deduplicated running Top-K distance upper bound tracker across segments.
// Tracks the K-th smallest distance among distinct vids seen so far so subsequent
// incremental segments can prune candidates farther than d_k.
class ObTopKDistanceBound
{
public:
  ObTopKDistanceBound()
    : k_(0), heap_size_(0), heap_(nullptr), seen_vids_(), is_inited_(false) {}
  ~ObTopKDistanceBound() { reset(); }

  int init(common::ObIAllocator *allocator, int64_t k);
  void reset();
  int update_from_segment(const int64_t *vids, const float *dists, int64_t count);
  bool is_inited() const { return is_inited_; }
  bool has_bound() const { return is_inited_ && k_ > 0 && heap_size_ >= k_; }
  float get_bound() const { return has_bound() ? heap_[0] : FLT_MAX; }

  static int64_t calc_initial_batch_k(int64_t seg_vec_cnt, int64_t total_vec_cnt, int64_t query_limit);

private:
  void sift_up(int64_t idx);
  void sift_down(int64_t idx);

  int64_t k_;
  int64_t heap_size_;
  float *heap_;
  common::hash::ObHashSet<int64_t, common::hash::NoPthreadDefendMode> seen_vids_;
  bool is_inited_;
};

}  // namespace share
}  // namespace oceanbase

#endif
