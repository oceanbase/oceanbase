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

enum class SearchPhase { FULL, PRUNED_INITIAL, ESCALATED };

inline int64_t search_ef(SearchPhase phase, int64_t k, int64_t ef)
{
  // A full first search (including small K) keeps the original segment budget.
  if (phase == SearchPhase::ESCALATED) {
    return std::max({ef, 2 * k, int64_t{256}});
  }
  return phase == SearchPhase::PRUNED_INITIAL ? std::max(ef, k) : ef;
}

struct VidDistPair
{
  int64_t vid_;
  float dist_;
};

// A distance of -1 may be either a missing vector or a valid inner product.
// Publish the count only after all ambiguous distances have been resolved.
template <typename CheckId>
bool filter_brute_force_candidates(const int64_t *vids, const float *distances, int64_t count,
                                   float upper_bound, float lower_bound, CheckId check_id,
                                   VidDistPair *pairs, int64_t &keep_cnt, int64_t &cmp_cnt)
{
  keep_cnt = 0;
  int64_t kept = 0;
  for (int64_t j = 0; j < count; ++j) {
    const float d = distances[j];
    if (d == -1.0f) {
      bool exist = false;
      if (!check_id(vids[j], exist)) {
        return false;
      } else if (!exist) {
        continue;
      }
    }
    if (upper_bound != FLT_MAX) {
      ++cmp_cnt;
      if (d > upper_bound) {
        continue;
      }
    }
    if (lower_bound != -FLT_MAX) {
      ++cmp_cnt;
      if (d <= lower_bound) {
        continue;
      }
    }
    pairs[kept++] = {vids[j], d};
  }
  keep_cnt = kept;
  return true;
}

} // namespace segment_search
} // namespace share
} // namespace oceanbase

#endif
