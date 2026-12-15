/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#ifndef OCEANBASE_SHARE_VECTOR_SEGMENT_SEARCH_POLICY_H_
#define OCEANBASE_SHARE_VECTOR_SEGMENT_SEARCH_POLICY_H_

#include <algorithm>
#include <float.h>
#include <stdint.h>

namespace oceanbase
{
namespace share
{
namespace segment_search
{

enum class ObSearchPhase { FULL, PRUNED_INITIAL, ESCALATED };

inline int64_t search_ef(ObSearchPhase phase, int64_t k, int64_t ef)
{
  // A full first search (including small K) keeps the original segment budget.
  int64_t budget = ef;
  if (phase == ObSearchPhase::ESCALATED) {
    const int64_t MIN_EF_SEARCH = 256;
    budget = std::max({ef, 2 * k, MIN_EF_SEARCH});
  } else if (phase == ObSearchPhase::PRUNED_INITIAL) {
    budget = std::max(ef, k);
  }
  return budget;
}

struct ObVidDistPair
{
  int64_t vid_;
  float dist_;
};

// A distance of -1 may be either a missing vector or a valid inner product.
// Discard all partial results if any ID check fails.
template <typename CheckId>
bool filter_brute_force_candidates(const int64_t *vids, const float *distances, int64_t count,
                                   float upper_bound, float lower_bound, CheckId check_id,
                                   ObVidDistPair *pairs, int64_t &keep_cnt)
{
  int64_t kept = 0;
  bool valid = true;
  for (int64_t j = 0; j < count; ++j) {
    const float d = distances[j];
    if (d == -1.0f) {
      bool exist = false;
      if (!check_id(vids[j], exist)) {
        valid = false;
        break;
      } else if (!exist) {
        continue;
      }
    }
    if ((upper_bound != FLT_MAX && d > upper_bound)
        || (lower_bound != -FLT_MAX && d <= lower_bound)) {
      continue;
    }
    pairs[kept++] = {vids[j], d};
  }
  keep_cnt = valid ? kept : 0;
  return valid;
}

} // namespace segment_search
} // namespace share
} // namespace oceanbase

#endif
