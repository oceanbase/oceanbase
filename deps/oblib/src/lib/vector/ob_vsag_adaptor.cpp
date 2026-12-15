/**
 * Copyright (c) 2021 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#define USING_LOG_PREFIX LIB

#include "ob_vsag_adaptor.h"
#include "ob_vsag_hnsw_config.h"
#include <map>
#include <stdexcept>
#include "vsag/vsag.h"
#include "vsag/errors.h"
#include "vsag/dataset.h"
#include "vsag/search_param.h"
#include "vsag/index.h"
#include "vsag/options.h"
#include "vsag/factory.h"
#include "lib/utility/ob_print_utils.h"
#include "lib/utility/ob_tracepoint.h"
#include "lib/oblog/ob_log.h"
#include "lib/worker.h"
#include "lib/allocator/ob_allocator.h"

#ifdef OB_BUILD_CDC_DISABLE_VSAG

namespace oceanbase {
namespace common {
namespace obvsag {

std::string version()
{
  // OBCDC does not link VSAG. Keep a non-empty sentinel so an unexpected
  // runtime comparison cannot be mistaken for an old server without a version.
  return "obcdc-vsag-disabled";
}

} // namespace obvsag
} // namespace common
} // namespace oceanbase

#else

#include "roaring/roaring64.h"

namespace oceanbase {
namespace common {
namespace obvsag {

using namespace vsag;

static int vsag_errcode2ob(vsag::ErrorType vsag_errcode)
{
  int ret = OB_ERR_VSAG_RETURN_ERROR;
  switch (vsag_errcode) {
    case vsag::ErrorType::INVALID_ARGUMENT: {
      ret = OB_INVALID_ARGUMENT;
      LOG_WARN("invalid vsag parameter", K(ret), K(vsag_errcode));
      break;
    }
    case vsag::ErrorType::UNSUPPORTED_INDEX:
    case vsag::ErrorType::UNSUPPORTED_INDEX_OPERATION: {
      ret = OB_NOT_SUPPORTED;
      LOG_WARN("not support vsag feature", K(ret), K(vsag_errcode));
      break;
    }
    case vsag::ErrorType::DIMENSION_NOT_EQUAL: {
      ret = OB_INVALID_ARGUMENT;
      LOG_WARN("the dimension of request is NOT equal to index", K(ret), K(vsag_errcode));
      break;
    }
    case vsag::ErrorType::INDEX_EMPTY: {
      ret = OB_OP_NOT_ALLOW;
      LOG_WARN("index is empty, cannot search or serialize", K(ret), K(vsag_errcode));
      break;
    }
    case vsag::ErrorType::NO_ENOUGH_MEMORY: {
      ret = OB_ALLOCATE_MEMORY_FAILED;
      LOG_WARN("failed to alloc memory in vasg", K(ret), K(vsag_errcode));
      break;
    }
    default: {
      ret = OB_ERR_VSAG_RETURN_ERROR;
      LOG_WARN("vsag return error", K(ret), K(vsag_errcode));
      break;
    }
  }
  return ret;
}

class VidFallbackFunc {
public:
  VidFallbackFunc(FilterInterface *bitmap, bool reverse_filter):
    bitmap_(bitmap), reverse_filter_(reverse_filter)
  {}

  bool operator()(int64_t id) const {
    if (!reverse_filter_) {
      return bitmap_->test(id);
    } else {
      return !(bitmap_->test(id));
    }
  }

  FilterInterface *bitmap_;
  bool reverse_filter_;
};


class ExinfoFallbackFunc {
public:
  ExinfoFallbackFunc(FilterInterface *bitmap, bool reverse_filter):
    bitmap_(bitmap), reverse_filter_(reverse_filter)
  {}

  bool operator()(const char *data) const {
    if (!reverse_filter_) {
      return bitmap_->test(data);
    } else {
      return !(bitmap_->test(data));
    }
  }

  FilterInterface *bitmap_;
  bool reverse_filter_;
};

class ObVasgFilter final : public vsag::Filter {
public:
  ObVasgFilter(float valid_ratio,
               const VidFallbackFunc &vid_fallback_func,
               const ExinfoFallbackFunc &exinfo_fallback_func)
      : valid_ratio_(valid_ratio), vid_fallback_func_(vid_fallback_func),
        exinfo_fallback_func_(exinfo_fallback_func), valid_vid_(nullptr), valid_vid_count_(0) {};
  ~ObVasgFilter() {}

  bool CheckValid(int64_t id) const override { return !vid_fallback_func_(id); }

  bool CheckValid(const char *data) const override {
    return !exinfo_fallback_func_(data);
  }

  float ValidRatio() const override { return valid_ratio_; }

  void GetValidIds(const int64_t **valid_ids, int64_t &count) const override {
    count = 0;
    *valid_ids = nullptr;
    if (OB_NOT_NULL(valid_vid_) && valid_vid_count_ != 0) {
      *valid_ids = valid_vid_;
      count = valid_vid_count_;
    }
  }

  void set_valid_vid(int64_t *valid_vid, int64_t valid_vid_count) {
    valid_vid_ = valid_vid;
    valid_vid_count_ = valid_vid_count;
  }

private:
  float valid_ratio_;
  VidFallbackFunc vid_fallback_func_;
  ExinfoFallbackFunc exinfo_fallback_func_;
  int64_t *valid_vid_;
  int64_t valid_vid_count_;
};

template <bool ReverseFilter>
class ObDenseBitsetVsagFilter final : public vsag::Filter {
public:
  ObDenseBitsetVsagFilter(float valid_ratio,
                          const uint8_t *byte_array,
                          uint64_t base,
                          uint64_t capacity)
      : valid_ratio_(valid_ratio),
        byte_array_(byte_array),
        base_(base),
        capacity_(capacity) {}
  ~ObDenseBitsetVsagFilter() override = default;

  bool CheckValid(int64_t id) const override {
    bool hit = false;
    if (OB_LIKELY(id >= 0)) {
      const uint64_t uid = static_cast<uint64_t>(id);
      if (OB_LIKELY(uid >= base_)) {
        const uint64_t real_idx = uid - base_;
        if (OB_LIKELY(real_idx < capacity_)) {
          hit = (byte_array_[real_idx >> 3] & static_cast<uint8_t>(1U << (real_idx & 7))) != 0;
        }
      }
    }
    return ReverseFilter ? hit : !hit;
  }

  bool CheckValid(const char *data) const override {
    (void)data;
    return true;
  }

  float ValidRatio() const override { return valid_ratio_; }

  void GetValidIds(const int64_t **valid_ids, int64_t &count) const override {
    count = 0;
    *valid_ids = nullptr;
  }

private:
  float valid_ratio_;
  const uint8_t *byte_array_;
  uint64_t base_;
  uint64_t capacity_;
};

template <bool ReverseFilter>
class ObRoaringVsagFilter final : public vsag::Filter {
public:
  ObRoaringVsagFilter(float valid_ratio,
                      const roaring::api::roaring64_bitmap_t *roaring_bitmap,
                      uint64_t min_id,
                      uint64_t max_id)
      : valid_ratio_(valid_ratio),
        roaring_bitmap_(roaring_bitmap),
        min_id_(min_id),
        max_id_(max_id) {}
  ~ObRoaringVsagFilter() override = default;

  bool CheckValid(int64_t id) const override {
    bool hit = false;
    const uint64_t uid = static_cast<uint64_t>(id);
    if (uid >= min_id_ && uid <= max_id_) {
      hit = roaring::api::roaring64_bitmap_contains(roaring_bitmap_, uid);
    }
    return ReverseFilter ? hit : !hit;
  }

  bool CheckValid(const char *data) const override {
    (void)data;
    return true;
  }

  float ValidRatio() const override { return valid_ratio_; }

  void GetValidIds(const int64_t **valid_ids, int64_t &count) const override {
    count = 0;
    *valid_ids = nullptr;
  }

private:
  float valid_ratio_;
  const roaring::api::roaring64_bitmap_t *roaring_bitmap_;
  uint64_t min_id_;
  uint64_t max_id_;
};

static std::shared_ptr<vsag::Filter> make_vsag_filter(float valid_ratio,
                                                      FilterInterface *bitmap,
                                                      bool reverse_filter)
{
  std::shared_ptr<vsag::Filter> filter;
  if (nullptr != bitmap) {
    FastFilterDesc desc;
    bitmap->get_fast_filter_desc(desc);
    if (desc.type_ == FastFilterType::BYTE_ARRAY && desc.byte_array_ != nullptr) {
      if (reverse_filter) {
        filter = std::make_shared<ObDenseBitsetVsagFilter<true>>(
            valid_ratio, desc.byte_array_, desc.base_, desc.capacity_);
      } else {
        filter = std::make_shared<ObDenseBitsetVsagFilter<false>>(
            valid_ratio, desc.byte_array_, desc.base_, desc.capacity_);
      }
    } else if (desc.type_ == FastFilterType::ROARING_BITMAP && desc.roaring_bitmap_ != nullptr) {
      const auto *rb = static_cast<const roaring::api::roaring64_bitmap_t *>(desc.roaring_bitmap_);
      if (reverse_filter) {
        filter = std::make_shared<ObRoaringVsagFilter<true>>(
            valid_ratio, rb, desc.min_id_, desc.max_id_);
      } else {
        filter = std::make_shared<ObRoaringVsagFilter<false>>(
            valid_ratio, rb, desc.min_id_, desc.max_id_);
      }
    } else {
      VidFallbackFunc vid_filter(bitmap, reverse_filter);
      ExinfoFallbackFunc exinfo_filter(bitmap, reverse_filter);
      filter = std::make_shared<ObVasgFilter>(valid_ratio, vid_filter, exinfo_filter);
    }
  }
  return filter;
}

class HnswIndexHandler {
public:
  HnswIndexHandler(bool is_create, bool is_build, bool use_static,
                   const char *dtype, const char *metric, int max_degree,
                   int ef_construction, int ef_search, int dim,
                   IndexType index_type, std::shared_ptr<vsag::Index> index,
                   vsag::Allocator *allocator, uint64_t extra_info_size,
                   int16_t refine_type, int16_t bq_bits_query, bool bq_use_fht)
      : is_created_(is_create), is_build_(is_build), use_static_(use_static),
        dtype_(dtype), metric_(metric), max_degree_(max_degree),
        ef_construction_(ef_construction), ef_search_(ef_search), dim_(dim),
        index_type_(index_type), index_(index), allocator_(allocator),
        extra_info_size_(extra_info_size), refine_type_(refine_type),
        bq_bits_query_(bq_bits_query), bq_use_fht_(bq_use_fht) {}

  HnswIndexHandler(bool is_create, bool is_build, bool use_static, const char *dtype, const char *metric,
      IndexType index_type, std::shared_ptr<vsag::Index> index, vsag::Allocator *allocator, uint64_t extra_info_size,
      bool use_reorder, float doc_prune_ratio, int window_size)
      : is_created_(is_create),
        is_build_(is_build),
        use_static_(use_static),
        dtype_(dtype),
        metric_(metric),
        index_type_(index_type),
        index_(index),
        allocator_(allocator),
        extra_info_size_(extra_info_size),
        use_reorder_(use_reorder),
        doc_prune_ratio_(doc_prune_ratio),
        window_size_(window_size)
  {}

  ~HnswIndexHandler() {
    index_ = nullptr;
    LOG_INFO("[OBVSAG] after deconstruction, hnsw index", KP(allocator_), K(index_.use_count()), K(lbt()));
  }
  void set_build(bool is_build) { is_build_ = is_build; }
  bool is_build(bool is_build) { return is_build_; }
  int build_index(const vsag::DatasetPtr &base);
  int get_index_number();
  int add_index(const vsag::DatasetPtr &incremental);
  int cal_distance_by_id(const float *vector, const int64_t *ids, int64_t count,
                         const float *&dist);
  int cal_distance_by_id(uint32_t len, uint32_t *dims, float *vals,
                        const int64_t *ids, int64_t count, const float *&dist);
  int get_extra_info_by_ids(const int64_t *ids, int64_t count,
                            char *extra_infos);
  int get_raw_vector_by_ids(const int64_t *ids, int64_t count, float *&vectors, void *allocator = nullptr, int64_t dim = 0);
  int get_vid_bound(int64_t &min_vid, int64_t &max_vid);
  int check_id_exist(int64_t id, bool &exist);
  uint64_t estimate_memory(const uint64_t row_count, const bool is_build);
  int knn_search(const vsag::DatasetPtr &query, int64_t topk,
                 const std::string &parameters, const float *&dist,
                 const int64_t *&ids, int64_t &result_size, float valid_ratio,
                 int index_type, FilterInterface *bitmap, bool reverse_filter,
                 bool need_extra_info, const char *&extra_infos,
                 void *allocator, float distance_threshold = FLT_MAX, int64_t *valid_vids = nullptr, int64_t valid_vids_count = 0);
  int knn_search(const vsag::DatasetPtr &query, int64_t topk,
                 const std::string &parameters, const float *&dist,
                 const int64_t *&ids, int64_t &result_size, float valid_ratio,
                 int index_type, FilterInterface *bitmap, bool reverse_filter,
                 bool need_extra_info, const char *&extra_infos,
                 void *&iter_ctx, bool is_last_search, void *allocator);
  int immutable_optimize();

  std::shared_ptr<vsag::Index> &get_index() { return index_; }
  void set_index(std::shared_ptr<vsag::Index> hnsw) { index_ = hnsw; }
  vsag::Allocator *get_allocator() const { return allocator_; }
  inline bool get_use_static() const { return use_static_; }
  inline int get_max_degree() const { return max_degree_; }
  inline int get_ef_construction() const { return ef_construction_; }
  inline int get_index_type() const { return (int)index_type_; }
  void set_index_type(IndexType t) { index_type_ = t; }
  const char *get_dtype() const { return dtype_; }
  const char *get_metric() const { return metric_; }
  inline int get_ef_search() const { return ef_search_; }
  inline int get_dim() const { return dim_; }
  inline uint64_t get_extra_info_size() const { return extra_info_size_; }
  inline int16_t get_refine_type() const { return refine_type_; }
  inline int16_t get_bq_bits_query() const { return bq_bits_query_; }
  inline bool get_bq_use_fht() const { return bq_use_fht_; };
  inline bool get_use_reorder() const { return use_reorder_; }
  inline float get_doc_prune_ratio() const { return doc_prune_ratio_; }
  inline int get_window_size() const { return window_size_; }

  TO_STRING_KV(KP(this), K_(is_created), K_(is_build), K_(use_static), KCSTRING_(dtype),
      KCSTRING_(metric), K_(max_degree), K_(ef_construction), K_(ef_search), K_(dim),
      K_(ef_search), K_(index_type), KP(index_.get()), KP_(allocator), K_(extra_info_size),
      K_(refine_type), K_(bq_bits_query), K_(bq_use_fht), K_(use_reorder), K_(doc_prune_ratio), K_(doc_prune_ratio), K_(window_size));

private:
  bool is_created_;
  bool is_build_;
  bool use_static_;
  const char *dtype_;
  const char *metric_;
  int max_degree_;
  int ef_construction_;
  int ef_search_;
  int dim_;
  IndexType index_type_;
  std::shared_ptr<vsag::Index> index_;
  vsag::Allocator *allocator_;
  uint64_t extra_info_size_;
  int16_t refine_type_;
  int16_t bq_bits_query_;
  bool bq_use_fht_;
  bool use_reorder_;
  float doc_prune_ratio_;
  int window_size_;
};

int HnswIndexHandler::build_index(const vsag::DatasetPtr &base)
{
  int ret = OB_SUCCESS;
  tl::expected<std::vector<int64_t>, Error> result = index_->Build(base);
  if (result.has_value()) {
    const std::vector<int64_t>& failed_id = result.value();
    if (! failed_id.empty()) {
      ret = OB_ERR_VSAG_RETURN_ERROR;
      LOG_WARN("some vector add fail", K(ret), "failed_id", ObArrayWrap<int64_t>(failed_id.data(), failed_id.size()));
    } else {
      LOG_DEBUG("build index success");
    }
  } else {
    ret = vsag_errcode2ob(result.error().type);
  }
  return ret;
}

int HnswIndexHandler::get_index_number()
{
  return index_->GetNumElements();
}

int HnswIndexHandler::add_index(const vsag::DatasetPtr &incremental)
{
  int ret = OB_SUCCESS;
  tl::expected<std::vector<int64_t>, Error> result = index_->Add(incremental);
  if (result.has_value()) {
    const std::vector<int64_t>& failed_id = result.value();
    if (! failed_id.empty()) {
      // currently don't return error
      LOG_WARN("some vector add fail", K(ret), "failed_id", ObArrayWrap<int64_t>(failed_id.data(), failed_id.size()));
    } else {
      LOG_DEBUG("add index success", K(get_index_number()));
    }
  } else {
    ret = vsag_errcode2ob(result.error().type);
  }
  return ret;
}

int HnswIndexHandler::cal_distance_by_id(uint32_t len, uint32_t *dims, float *vals,
                                         const int64_t *ids, int64_t count,
                                         const float *&dist)
{
  int ret = OB_SUCCESS;
  vsag::SparseVector sparse;
  sparse.len_ = len;
  sparse.ids_ = dims;
  sparse.vals_ = vals;
  DatasetPtr query = vsag::Dataset::Make();
  query->NumElements(1)->SparseVectors(&sparse)->Owner(false);
  tl::expected<DatasetPtr, Error> result = index_->CalDistanceById(query, ids, count);
  if (result.has_value()) {
    result.value()->Owner(false);
    dist = result.value()->GetDistances();
  } else {
    ret = vsag_errcode2ob(result.error().type);
  }
  return ret;
}

int HnswIndexHandler::cal_distance_by_id(const float *vector,
                                         const int64_t *ids, int64_t count,
                                         const float *&dist)
{
  int ret = OB_SUCCESS;
  tl::expected<DatasetPtr, Error> result = index_->CalDistanceById(vector, ids, count);
  if (result.has_value()) {
    result.value()->Owner(false);
    dist = result.value()->GetDistances();
  } else {
    ret = vsag_errcode2ob(result.error().type);
  }
  return ret;
}

int HnswIndexHandler::get_extra_info_by_ids(const int64_t *ids, int64_t count,
                                            char *extra_infos)
{
  int ret = OB_SUCCESS;
  tl::expected<void, Error> result = index_->GetExtraInfoByIds(ids, count, extra_infos);
  if (result.has_value()) {
    LOG_DEBUG("get_extra_info_by_ids success", KP(ids), K(count), KP(extra_infos));
  } else {
    ret = vsag_errcode2ob(result.error().type);
  }
  return ret;
}

int HnswIndexHandler::get_raw_vector_by_ids(const int64_t *ids, int64_t count, float *&vectors, void *allocator, int64_t dim)
{
  int ret = OB_SUCCESS;
  vectors = nullptr;
  tl::expected<DatasetPtr, Error> result = index_->GetRawVectorByIds(ids, count);
  if (result.has_value()) {
    DatasetPtr ds = result.value();
    const float *raw_vectors = ds->GetFloat32Vectors();
    if (OB_ISNULL(raw_vectors)) {
      ret = OB_ERR_UNEXPECTED;
      LOG_WARN("[OBVSAG] get_raw_vector_by_ids returned null vectors", K(ret), KP(ids), K(count));
    } else {
      if (OB_NOT_NULL(allocator) && dim > 0) {
        common::ObIAllocator *ob_allocator = static_cast<common::ObIAllocator *>(allocator);
        int64_t total_size = count * dim * sizeof(float);
        float *copied_vectors = static_cast<float *>(ob_allocator->alloc(total_size));
        if (OB_ISNULL(copied_vectors)) {
          ret = OB_ALLOCATE_MEMORY_FAILED;
          LOG_WARN("[OBVSAG] fail to alloc memory for deep copy", K(ret), K(count), K(dim));
        } else {
          MEMCPY(copied_vectors, raw_vectors, total_size);
          vectors = copied_vectors;
        }
      } else {
        ret = OB_INVALID_ARGUMENT;
        LOG_WARN("[OBVSAG] allocator is required for get_raw_vector_by_ids", K(ret), KP(ids), K(count));
      }
    }
  } else {
    ret = vsag_errcode2ob(result.error().type);
    LOG_WARN("[OBVSAG] GetRawVectorByIds error", K(ret), K(result.error().type));
  }
  return ret;
}

int HnswIndexHandler::get_vid_bound(int64_t &min_vid, int64_t &max_vid)
{
  int ret = OB_SUCCESS;
  int64_t element_cnt = index_->GetNumElements();
  if (element_cnt == 0) {
    LOG_TRACE("num elements is zero");
  } else {
    tl::expected<std::pair<int64_t, int64_t>, Error> result = index_->GetMinAndMaxId();
    if (result.has_value()) {
      min_vid = result.value().first;
      max_vid = result.value().second;
    } else {
      ret = vsag_errcode2ob(result.error().type);
    }
  }
  return ret;
}

int HnswIndexHandler::check_id_exist(int64_t id, bool &exist)
{
  int ret = OB_SUCCESS;
  try {
    exist = index_->CheckIdExist(id);
  } catch (const std::runtime_error &e) {
    ret = OB_NOT_SUPPORTED;
    LOG_WARN("[OBVSAG] CheckIdExist not supported or runtime error", K(ret), K(id), K(e.what()));
  } catch (const std::exception &e) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("[OBVSAG] CheckIdExist unexpected exception", K(ret), K(id), K(e.what()));
  } catch (...) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("[OBVSAG] CheckIdExist unknown exception", K(ret), K(id));
  }
  return ret;
}

uint64_t HnswIndexHandler::estimate_memory(const uint64_t row_count, const bool is_build)
{

  uint64_t size = index_->EstimateMemory(row_count);
  if (HNSW_BQ_TYPE == index_type_ && is_build) {
    if (QuantizationType::SQ8 == refine_type_) {
      size += (row_count * dim_ * sizeof(uint8_t));
    } else {
      size += (row_count * dim_ * sizeof(float));
    }
  }
  return size;
}

int HnswIndexHandler::immutable_optimize()
{
  int ret = OB_SUCCESS;
  tl::expected<void, Error> res = index_->SetImmutable();
  if (res.has_value()) {
    LOG_INFO("[OBVSAG] set immutable success", KPC(this));
  } else {
    ret = vsag_errcode2ob(res.error().type);
    LOG_WARN("[OBVSAG] index set immutable error", K(ret), K(res.error().type));
  }

  return ret;
}

int HnswIndexHandler::knn_search(const vsag::DatasetPtr &query, int64_t topk,
                                 const std::string &parameters,
                                 const float *&dist, const int64_t *&ids,
                                 int64_t &result_size, float valid_ratio,
                                 int index_type, FilterInterface *bitmap,
                                 bool reverse_filter, bool need_extra_info,
                                 const char *&extra_infos, void *allocator,
                                 float distance_threshold, int64_t *valid_vids, int64_t valid_vids_count)
{
  int ret = OB_SUCCESS;
  vsag::Allocator *vsag_allocator = nullptr;
  if (allocator != nullptr) vsag_allocator = static_cast<vsag::Allocator *>(allocator);
  tl::expected<std::shared_ptr<vsag::Dataset>, vsag::Error> result;
  if (index_type_ == IPIVF_TYPE || index_type_ == IPIVF_SQ_TYPE) {
    std::shared_ptr<ObVasgFilter> vsag_filter = nullptr;
    if (bitmap != nullptr) {
      VidFallbackFunc vid_filter(bitmap, reverse_filter);
      ExinfoFallbackFunc exinfo_filter(bitmap, reverse_filter);
      vsag_filter = std::make_shared<ObVasgFilter>(valid_ratio, vid_filter, exinfo_filter);
      if (OB_NOT_NULL(valid_vids)) {
        vsag_filter->set_valid_vid(valid_vids, valid_vids_count);
      }
    }
    result = index_->KnnSearch(query, topk, parameters, vsag_filter);
  } else {
    std::shared_ptr<vsag::Filter> vsag_filter =
        make_vsag_filter(valid_ratio, bitmap, reverse_filter);
    vsag::SearchParam search_param(false, parameters,
                                 vsag_filter,
                                 vsag_allocator);
    if (distance_threshold == FLT_MAX) {
      result = index_->KnnSearch(query, topk, search_param);
    } else {
      result = index_->KnnSearch(query, topk, search_param);
    }
  }
  if (result.has_value()) {
    result.value()->Owner(false);
    ids = result.value()->GetIds();
    dist = result.value()->GetDistances();
    result_size = result.value()->GetDim();
    if (need_extra_info) {
      extra_infos = result.value()->GetExtraInfos();
    }
  } else {
    ret = vsag_errcode2ob(result.error().type);
  }
  return ret;
}

int HnswIndexHandler::knn_search(const vsag::DatasetPtr &query, int64_t topk,
                                 const std::string &parameters,
                                 const float *&dist, const int64_t *&ids,
                                 int64_t &result_size, float valid_ratio,
                                 int index_type, FilterInterface *bitmap,
                                 bool reverse_filter, bool need_extra_info,
                                 const char *&extra_infos, void *&iter_ctx,
                                 bool is_last_search, void *allocator)
{
  int ret = OB_SUCCESS;
  std::shared_ptr<vsag::Filter> vsag_filter = make_vsag_filter(valid_ratio, bitmap, reverse_filter);
  vsag::Allocator *vsag_allocator = nullptr;
  if (allocator != nullptr) vsag_allocator = static_cast<vsag::Allocator *>(allocator);
  vsag::IteratorContext *input_iter = static_cast<vsag::IteratorContext *>(iter_ctx);
  vsag::SearchParam search_param(true, parameters,
                                 vsag_filter,
                                 vsag_allocator, input_iter, is_last_search);
  tl::expected<std::shared_ptr<vsag::Dataset>, vsag::Error> result = index_->KnnSearch(query, topk, search_param);
  // may be iter_ctx is alloc, but query failed.
  // so we need to store it always, and release by upper layer
  iter_ctx = search_param.iter_ctx;
  if (result.has_value()) {
    result.value()->Owner(false);
    ids = result.value()->GetIds();
    dist = result.value()->GetDistances();
    result_size = result.value()->GetDim();
    if (need_extra_info) {
      extra_infos = result.value()->GetExtraInfos();
    }
  } else {
    ret = vsag_errcode2ob(result.error().type);
  }
  return ret;
}

void set_log_level(int32_t ob_level_num)
{
  static std::map<int32_t, int32_t> ob2vsag_log_level = {
      {0 /*ERROR*/, vsag::Logger::Level::kERR},
      {1 /*WARN*/, vsag::Logger::Level::kWARN},
      {2 /*INFO*/, vsag::Logger::Level::kINFO},
      {3 /*EDIAG*/, vsag::Logger::Level::kERR},
      {4 /*WDIAG*/, vsag::Logger::Level::kWARN},
      {5 /*TRACE*/, vsag::Logger::Level::kTRACE},
      {6 /*DEBUG*/, vsag::Logger::Level::kDEBUG},
  };
  vsag::Options::Instance().logger()->SetLevel(
      static_cast<vsag::Logger::Level>(ob2vsag_log_level[ob_level_num]));
}

bool is_init_ = vsag::init();
bool is_init()
{
    LOG_INFO("[OBVSAG] Init VsagLib]:");
    if (is_init_) {
        LOG_INFO("[OBVSAG] Init VsagLib success");
    } else {
        LOG_INFO("[OBVSAG] Init VsagLib fail");
    }
    return is_init_;
}

void set_logger(void *logger_ptr)
{
  vsag::Options::Instance().set_logger(static_cast<vsag::Logger *>(logger_ptr));
  vsag::Logger::Level log_level = static_cast<vsag::Logger::Level>(1); // default is debug level
  vsag::Options::Instance().logger()->SetLevel(log_level);
}

void set_block_size_limit(uint64_t size)
{
  vsag::Options::Instance().set_block_size_limit(size);
}

std::string version()
{
  return vsag::version();
}

bool get_is_hgraph_type(uint8_t create_type)
{
  bool res = false;
  switch (create_type) {
    case HNSW_TYPE: {
      res = false;
      break;
    }
    case HNSW_SQ_TYPE:
    case HNSW_BQ_TYPE:
    case HGRAPH_TYPE: {
      res = true;
      break;
    }
  }
  return res;
}

const char* get_index_type_str(uint8_t create_type)
{
  const char* res;
  switch (create_type) {
    case HNSW_TYPE: {
      res = "hnsw";
      break;
    }
    case HNSW_SQ_TYPE:
    case HNSW_BQ_TYPE:
    case HGRAPH_TYPE: {
      res = "hgraph";
      break;
    }
    case IPIVF_TYPE:
    case IPIVF_SQ_TYPE: {
      res = "sindi";
      break;
    }
  }
  return res;
}

const char* get_precise_quantization_type(const uint8_t type)
{
  const char* res = nullptr;
  if (type == QuantizationType::SQ8) {
    res = "sq8";
  } else {
    res = "fp32";
  }
  return res;
}


/**
  eg:
    hnsw: {
            "dtype": dtype, "metric_type": metric, "dim": dim,
            "hnsw": {
              "max_degree": max_degree, "ef_construction": ef_construction, "ef_search": ef_search, "use_static": use_static
            }
          }
    hgraph: {
              "dtype": dtype, "metric_type": metric, "dim": dim, "extra_info_size": extra_info_size,
              "index_param": {
                "base_quantization_type": "fp32", "max_degree": max_degree, "ef_construction": ef_construction, "build_thread_count": 0
              }
            }
    sq: {
          "dtype": dtype, "metric_type": metric, "dim": dim, "extra_info_size": extra_info_size,
          "index_param": {
            "base_quantization_type": "sq8", "max_degree": max_degree, "ef_construction": ef_construction, "build_thread_count": 0
          }
        }
    bq: {
          "dtype": dtype, "metric_type": metric, "dim": dim, "extra_info_size": extra_info_size,
          "index_param": {
            "base_quantization_type": "rabitq", "max_degree": max_degree, "ef_construction": ef_construction, "build_thread_count": 0,
            "use_reorder": true, "ignore_reorder": true, "precise_quantization_type": "fp32", "precise_io_type": "block_memory_io"
          }
        }
*/
int construct_vsag_create_param(
    uint8_t create_type, const char *dtype, const char *metric, int dim,
    int max_degree, int ef_construction, int ef_search, void *allocator,
    int extra_info_size, int16_t refine_type, int16_t bq_bits_query,
    bool bq_use_fht, bool store_raw_vector, bool use_reorder, char *result_param_str)
{
  int ret = OB_SUCCESS;
  bool is_hgraph_type = get_is_hgraph_type(create_type);
  const char *index_type_str = is_hgraph_type ? "index_param" : "hnsw";
  const char *base_quantization_type;
  const int64_t buf_len = 1024;
  switch (create_type) {
  case HNSW_SQ_TYPE: {
    base_quantization_type = "sq8";
    break;
  }
  case HNSW_BQ_TYPE: {
    base_quantization_type = "rabitq";
    break;
  }
  case HGRAPH_TYPE: {
    base_quantization_type = "fp32";
    break;
  }
  default: {
    break;
  }
  }
  int64_t pos = 0;
  int64_t buff_size = 0;
  // TODO aozeliu.azl adapt new vsag serial format
  const bool use_old_serial_format = true;
  if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, "{\"dim\":%d",
                              int(dim)))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(dim));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     ",\"dtype\":\"%s\"",
                                     dtype))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(dtype));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     ",\"metric_type\":\"%s\"",
                                     metric))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(metric));
  } else if (extra_info_size > 0 &&
             OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                 ",\"extra_info_size\": %d",
                                 extra_info_size))) {
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                 ",\"use_old_serial_format\":%s",
                                 (use_old_serial_format ? "true": "false")))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(extra_info_size));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     ",\"%s\":{",
                                     index_type_str))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  } else if (OB_FAIL(databuff_printf(
                 result_param_str, buf_len, pos, "\"ef_construction\":%d",
                 ef_construction))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(ef_construction));
  } else if (! is_hgraph_type && OB_FAIL(databuff_printf(result_param_str,
                                 buf_len, pos, ",\"ef_search\":%d",
                                 ef_search))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(ef_search));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     ",\"max_degree\":%d",
                                     max_degree))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(max_degree));
  } else if (create_type == HGRAPH_TYPE && store_raw_vector &&
             OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                 ",\"store_raw_vector\":true"))) {
    LOG_WARN("failed to fill store_raw_vector", K(ret));
  } else if (is_hgraph_type &&
      OB_FAIL(databuff_printf(
          result_param_str, buf_len, pos,
          ",\"base_quantization_type\":\"%s\"",
          base_quantization_type))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(base_quantization_type));
  } else if (is_hgraph_type &&
             OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     ",\"build_thread_count\":%d",
                                     0))) {
    LOG_WARN("failed to fill result_param_str", K(ret));
  } else if (is_hgraph_type &&
             OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     ",\"label_remap_type\":\"%s\"",
                                     "robin"))) {
    LOG_WARN("failed to fill result_param_str", K(ret));
  } else if (use_reorder && create_type == HNSW_BQ_TYPE &&
             OB_FAIL(databuff_printf(
                 result_param_str, buf_len, pos,
                 ",\"use_reorder\":true"))) {
    LOG_WARN("failed to fill result_param_str", K(ret));
  } else if (use_reorder && create_type == HNSW_BQ_TYPE &&
             OB_FAIL(databuff_printf(
                 result_param_str, buf_len, pos,
                 ",\"ignore_reorder\":true"))) {
    LOG_WARN("failed to fill result_param_str", K(ret));
  } else if (create_type == HNSW_BQ_TYPE &&
             OB_FAIL(databuff_printf(
                 result_param_str, buf_len, pos,
                 ",\"precise_quantization_type\":\"%s\"", get_precise_quantization_type(refine_type)))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(refine_type));
  } else if (create_type == HNSW_BQ_TYPE &&
             OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     ",\"precise_io_type\":\"block_memory_io\""))) {
    LOG_WARN("failed to fill result_param_str", K(ret));
  } else if (create_type == HNSW_BQ_TYPE &&
             OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     ",\"rabitq_bits_per_dim_query\":%d", bq_bits_query))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(bq_bits_query));
  } else if (create_type == HNSW_BQ_TYPE &&
             OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     ",\"rabitq_use_fht\":%s", (bq_use_fht ? "true" : "false")))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(bq_use_fht));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                     "}}"))) {
    LOG_WARN("failed to fill result_param_str", K(ret));
  }
  if (OB_SUCC(ret)) {
    LOG_INFO("build param", K(create_type), KCSTRING(result_param_str), K(lbt()));
  }
  return ret;
}

int construct_vsag_sindi_create_param(uint8_t create_type, const char *dtype, const char *metric,
    void *allocator, int extra_info_size, bool use_reorder, float doc_prune_ratio, int window_size,
    char *result_param_str, uint32_t avg_doc_term_length=120)
{
  int ret = OB_SUCCESS;
  const char *index_type_str = "index_param";
  const int64_t buf_len = 1024;

  int64_t pos = 0;
  int64_t buff_size = 0;
  // to reduce memory usage, implementing reorder on the OB side, currently not using vsag's reorder
  use_reorder = false;
  // TODO(ningxin.ning): adapt vsag serial with seek
  const bool deserialize_without_footer = true;
  const bool deserialize_without_buffer = true;
  bool use_quantization = create_type == IPIVF_TYPE ? false : true;
  const uint32_t term_id_limit = 1000000;
  const uint32_t DEFAULT_AVG_DOC_TERM_LENGTH = 120;
  if (avg_doc_term_length == 0) {
    avg_doc_term_length = DEFAULT_AVG_DOC_TERM_LENGTH;
  }
  if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, "{\"dtype\":\"%s\"", dtype))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(dtype));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, ",\"metric_type\":\"%s\"", metric))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(metric));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, ",\"dim\": 1024"))) {
    LOG_WARN("failed to fill result_param_str", K(ret));
  } else if (extra_info_size > 0 &&
             OB_FAIL(databuff_printf(result_param_str, buf_len, pos, ",\"extra_info_size\": %d", extra_info_size))) {
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, ",\"%s\":{", index_type_str))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  } else if (OB_FAIL(databuff_printf(
                 result_param_str, buf_len, pos, "\"use_reorder\":%s", use_reorder ? "true" : "false"))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(use_reorder));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, ",\"doc_prune_ratio\":%f", doc_prune_ratio))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(doc_prune_ratio));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, ",\"window_size\":%d", window_size))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(window_size));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                 ",\"deserialize_without_footer\":%s",
                                 (deserialize_without_footer ? "true": "false")))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(deserialize_without_footer));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                 ",\"deserialize_without_buffer\":%s",
                                 (deserialize_without_buffer ? "true": "false")))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(deserialize_without_buffer));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos,
                                 ",\"use_quantization\":%s",
                                 use_quantization ? "true" : "false"))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(use_quantization));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, ",\"term_id_limit\":%d", term_id_limit))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(term_id_limit));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, ",\"avg_doc_term_length\":%d", avg_doc_term_length))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(avg_doc_term_length));
  } else if (OB_FAIL(databuff_printf(result_param_str, buf_len, pos, "}}"))) {
    LOG_WARN("failed to fill result_param_str", K(ret));
  }
  if (OB_SUCC(ret)) {
    LOG_INFO("build param", K(create_type), KCSTRING(result_param_str), K(lbt()));
  }
  return ret;
}

/**
  eg:
    hnsw : {"hnsw": {"ef_search": ef_search, "skip_ratio": 0.7}}
    hgraph : {"hgraph": {"ef_search": ef_search, "use_extra_info_filter": use_extra_info_filter}}
*/
int construct_vsag_search_param(uint8_t create_type,
                                int64_t ef_search,
                                bool use_extra_info_filter,
                                char *result_param_str,
                                float timeout_ms,
                                float min_distance)
{
  int ret = OB_SUCCESS;
  bool is_hgraph_type = get_is_hgraph_type(create_type);
  const char *index_type_str = is_hgraph_type ? "hgraph" : "hnsw";
  int64_t pos = 0;
  int64_t buff_size = 0;
  int64_t buf_len = 1024;
  if (OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        "{\"%s\":{", index_type_str))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  } else if (OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        "\"ef_search\":%d", int(ef_search)))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  } else if (OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        ",\"skip_ratio\":%f", 0.7))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  } else if (timeout_ms > 0.0 && OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        ",\"timeout_ms\":%.4f", timeout_ms))) {
    LOG_WARN("failed to fill result_param_str timeout_ms", K(ret), K(timeout_ms));
  } else if (is_hgraph_type && OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        ",\"use_extra_info_filter\":%s", use_extra_info_filter ? "true" : "false"))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  } else if (min_distance != -FLT_MAX && OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        ",\"min_distance\":%.9g", min_distance))) {
    LOG_WARN("failed to fill result_param_str min_distance", K(ret), K(min_distance));
  } else if (OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        "}}"))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  }
  if (OB_SUCC(ret)) {
    LOG_TRACE("search param", KCSTRING(result_param_str), K(lbt()));
  }
  return ret;
}

int construct_vsag_sindi_search_param(float query_prune_ratio, uint64_t n_candidate,
                                char *result_param_str)
{
  int ret = OB_SUCCESS;
  const char *index_type_str = "sindi";
  int64_t pos = 0;
  int64_t buff_size = 0;
  int64_t buf_len = 1024;
  bool use_term_lists_heap_insert = false;
  if (OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        "{\"%s\":{", index_type_str))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  } else if (OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        "\"query_prune_ratio\":%f", query_prune_ratio))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  }  else if (OB_FAIL(databuff_printf(result_param_str,
                 buf_len,
                 pos,
                 ",\"use_term_lists_heap_insert\":%s",
                 use_term_lists_heap_insert ? "true" : "false"))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  } else if (OB_FAIL(databuff_printf(result_param_str,
                        buf_len,
                        pos,
                        ",\"n_candidate\":%lu}}", n_candidate))) {
    LOG_WARN("failed to fill result_param_str", K(ret), K(index_type_str));
  }
  if (OB_SUCC(ret)) {
    LOG_TRACE("search param", KCSTRING(result_param_str), K(lbt()));
  }
  return ret;
}

int create_index(VectorIndexPtr &index_handler,
                 IndexType index_type, const char *dtype,
                 const char *metric, int dim, int max_degree,
                 int ef_construction, int ef_search, void *allocator,
                 int extra_info_size /* = 0*/, int16_t refine_type /*= 0*/,
                 int16_t bq_bits_query /*= 32*/, bool bq_use_fht /*= false*/,
                 bool store_raw_vector /*= false*/)
{
  int ret = OB_SUCCESS;
  if (dtype == nullptr || metric == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer", KP(dtype), KP(metric));
  } else {
    vsag::Allocator *vsag_allocator = nullptr;
    if (allocator == nullptr) {
      vsag_allocator = nullptr;
      LOG_INFO("[OBVSAG] allocator is null , use default_allocator", K(index_type), K(lbt()));
    } else {
      vsag_allocator = static_cast<vsag::Allocator *>(allocator);
      LOG_INFO("[OBVSAG] use caller allocator ", K(index_type), K(lbt()));
    }

    // hgraph of vsag needs to be multiplied by 2 so as to align recall with hnsw
    if (HNSW_SQ_TYPE == index_type || HNSW_BQ_TYPE == index_type || HGRAPH_TYPE == index_type) {
      max_degree *= 2;
      LOG_INFO("change max_degree for hgraph", K(index_type), K(max_degree), K(lbt()));
    }

    const char* index_type_str = get_index_type_str(index_type);
    char result_param_str[1024] = {0};
    if (OB_FAIL(construct_vsag_create_param(
        uint8_t(index_type), dtype, metric, dim, max_degree,
        ef_construction, ef_search, allocator, extra_info_size,
        refine_type, bq_bits_query, bq_use_fht, store_raw_vector, true, result_param_str))) {
      LOG_WARN("construct_vsag_create_param fail", K(ret), K(index_type));
    } else {
      const std::string input_json_str(result_param_str);
      tl::expected<std::shared_ptr<Index>, Error> index = vsag::Factory::CreateIndex(index_type_str, input_json_str, vsag_allocator);
      if (index.has_value()) {
        std::shared_ptr<vsag::Index> hnsw;
        hnsw = index.value();
        HnswIndexHandler *hnsw_index = new HnswIndexHandler(
            true, false, false, dtype, metric, max_degree, ef_construction,
            ef_search, dim, index_type, hnsw, vsag_allocator, extra_info_size,
            refine_type, bq_bits_query, bq_use_fht);
        if (OB_ISNULL(hnsw_index)) {
          ret = OB_ALLOCATE_MEMORY_FAILED;
          LOG_WARN("new HnswIndexHandler fail", K(ret), K(index_type));
        } else {
          index_handler = static_cast<VectorIndexPtr>(hnsw_index);
          LOG_INFO("create vsag index success", KP(index_handler), KPC(hnsw_index));
        }
      } else {
        ret = vsag_errcode2ob(index.error().type);
        LOG_WARN("[OBVSAG] create index error happend", K(ret), KCSTRING(result_param_str), K(index.error().type));
      }
    }
  }
  return ret;
}

int create_index(VectorIndexPtr &index_handler, IndexType index_type, const char *dtype, const char *metric,
    bool use_reorder, float doc_prune_ratio, int window_size, void *allocator, int extra_info_size /* = 0*/, uint32_t avg_doc_term_length /*= 120 */)
{
  int ret = OB_SUCCESS;
  if (dtype == nullptr || metric == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer", KP(dtype), KP(metric));
  } else {
    vsag::Allocator *vsag_allocator = nullptr;
    if (allocator == nullptr) {
      vsag_allocator = nullptr;
      LOG_INFO("[OBVSAG] allocator is null , use default_allocator", K(index_type), K(lbt()));
    } else {
      vsag_allocator = static_cast<vsag::Allocator *>(allocator);
      LOG_INFO("[OBVSAG] use caller allocator ", K(index_type), K(lbt()));
    }

    const char *index_type_str = get_index_type_str(index_type);
    char result_param_str[1024] = {0};
    if (OB_FAIL(construct_vsag_sindi_create_param(uint8_t(index_type),
            dtype,
            metric,
            allocator,
            extra_info_size,
            use_reorder,
            doc_prune_ratio,
            window_size,
            result_param_str,
            avg_doc_term_length))) {
      LOG_WARN("construct_vsag_create_param fail", K(ret), K(index_type));
    } else {
      const std::string input_json_str(result_param_str);
      tl::expected<std::shared_ptr<Index>, Error> index =
          vsag::Factory::CreateIndex(index_type_str, input_json_str, vsag_allocator);
      if (index.has_value()) {
        std::shared_ptr<vsag::Index> hnsw;
        hnsw = index.value();
        HnswIndexHandler *hnsw_index = new HnswIndexHandler(true,
            false,
            false,
            dtype,
            metric,
            index_type,
            hnsw,
            vsag_allocator,
            extra_info_size,
            use_reorder,
            doc_prune_ratio,
            window_size);
        if (OB_ISNULL(hnsw_index)) {
          ret = OB_ALLOCATE_MEMORY_FAILED;
          LOG_WARN("new HnswIndexHandler fail", K(ret), K(index_type));
        } else {
          index_handler = static_cast<VectorIndexPtr>(hnsw_index);
          LOG_INFO("create sparse vsag index success", KP(index_handler), KPC(hnsw_index));
        }
      } else {
        ret = vsag_errcode2ob(index.error().type);
        LOG_WARN("[OBVSAG] create index error happend", K(ret), KCSTRING(result_param_str), K(index.error().type));
      }
    }
  }
  return ret;
}

int build_index(VectorIndexPtr &index_handler, float *vector_list,
                int64_t *ids, int dim, int size, char *extra_infos /* = nullptr*/)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr || vector_list == nullptr || ids == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", KP(index_handler), KP(vector_list), K(ids));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    DatasetPtr dataset = vsag::Dataset::Make();
    dataset->Dim(dim)
        ->NumElements(size)
        ->Ids(ids)
        ->Float32Vectors(vector_list)
        ->Owner(false);
    if (extra_infos != nullptr) {
      dataset->ExtraInfos(extra_infos);
    }
    if (OB_FAIL(hnsw->build_index(dataset))) {
      LOG_WARN("[OBVSAG] build index error happend", K(ret));
    }
  }
  return ret;
}

int build_index(VectorIndexPtr &index_handler, uint32_t *lens, uint32_t *dims, float *vals, int64_t *ids, int size,
    char *extra_info /* = nullptr*/)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr || lens == nullptr || dims == nullptr || vals == nullptr || ids == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", KP(index_handler), KP(lens), KP(dims), KP(vals), KP(vals), KP(ids));
  } else {
    uint32_t *cur_dims_ptr = dims;
    float *cur_vals_ptr = vals;
    std::vector<vsag::SparseVector> sparse_vectors(size);
    for (int i = 0; i < size; i++) {
      sparse_vectors[i].len_ = lens[i];
      sparse_vectors[i].ids_ = cur_dims_ptr;
      sparse_vectors[i].vals_ = cur_vals_ptr;
      cur_dims_ptr += lens[i];
      cur_vals_ptr += lens[i];
    }
    HnswIndexHandler *handler = static_cast<HnswIndexHandler *>(index_handler);
    DatasetPtr dataset = vsag::Dataset::Make();
    dataset->NumElements(size)->Ids(ids)->SparseVectors(sparse_vectors.data())->Owner(false);
    if (extra_info != nullptr) {
      dataset->ExtraInfos(extra_info);
    }
    if (OB_FAIL(handler->build_index(dataset))) {
      LOG_WARN("[OBVSAG] build index error happend", K(ret));
    }
  }
  return ret;
}

int tune_index(VectorIndexPtr &index_handler, int new_index_type)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] tune null pointer", K(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    int max_degree = static_cast<int>(hnsw->get_max_degree());
    char result_param_str[1024];
    if (OB_FAIL(construct_vsag_create_param(
            new_index_type, hnsw->get_dtype(), hnsw->get_metric(), hnsw->get_dim(),
            max_degree, hnsw->get_ef_construction(), hnsw->get_ef_search(),
            hnsw->get_allocator(), static_cast<int>(hnsw->get_extra_info_size()),
            hnsw->get_refine_type(), hnsw->get_bq_bits_query(), hnsw->get_bq_use_fht(),
            false, false, result_param_str))) {
      LOG_WARN("[OBVSAG] construct_vsag_create_param for tune failed", K(ret), K(new_index_type), KP(index_handler));
    } else {
      std::string params_str(result_param_str);
      tl::expected<bool, Error> result = hnsw->get_index()->Tune(params_str, true /* disable_future_tuning */);
      if (result.has_value()) {
        if (!result.value()) {
          ret = OB_ERR_VSAG_RETURN_ERROR;
          LOG_WARN("[OBVSAG] tune returned false", K(ret), KP(index_handler), K(new_index_type));
        } else {
          hnsw->set_index_type(static_cast<IndexType>(new_index_type));
          LOG_INFO("[OBVSAG] tune returned true, index_type updated", K(ret), KP(index_handler), K(new_index_type));
        }
      } else {
        ret = vsag_errcode2ob(result.error().type);
        LOG_WARN("[OBVSAG] tune error", K(ret), K(result.error().type), KP(index_handler), K(new_index_type));
      }
    }
  }
  return ret;
}

int add_index(VectorIndexPtr &index_handler, float *vector,
              int64_t *ids, int dim, int size,
              char *extra_info /* = nullptr*/)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr || vector == nullptr || ids == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", KP(index_handler), KP(vector), KP(ids));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    // add index
    DatasetPtr incremental = vsag::Dataset::Make();
    incremental->Dim(dim)
        ->NumElements(size)
        ->Ids(ids)
        ->Float32Vectors(vector)
        ->Owner(false);
    if (extra_info != nullptr) {
      incremental->ExtraInfos(extra_info);
    }
    if (OB_FAIL(hnsw->add_index(incremental))) {
      LOG_WARN("[OBVSAG] add index error happend", K(ret), KP(index_handler), K(dim), K(size), "vids", ObArrayWrap<int64_t>(ids, size));
    }
  }
  return ret;
}

int add_index(VectorIndexPtr &index_handler, uint32_t *lens, uint32_t *dims, float *vals, int64_t *ids, int size,
    char *extra_info /* = nullptr*/)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr || lens == nullptr || dims == nullptr || vals == nullptr || ids == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", KP(index_handler), KP(lens), KP(dims), KP(vals), KP(vals), KP(ids));
  } else {
    uint32_t *cur_dims_ptr = dims;
    float *cur_vals_ptr = vals;
    std::vector<vsag::SparseVector> sparse_vectors(size);
    for (int i = 0; i < size; i++) {
      sparse_vectors[i].len_ = lens[i];
      sparse_vectors[i].ids_ = cur_dims_ptr;
      sparse_vectors[i].vals_ = cur_vals_ptr;
      cur_dims_ptr += lens[i];
      cur_vals_ptr += lens[i];
    }
    const uint32_t MAX_DIM_LIMIT = 500000;
    uint32_t max_dim = 0;
    for (int i = 0; i < size && OB_SUCC(ret); i++) {
      uint32_t length = sparse_vectors[i].len_;
      for (int j = 0; j < length && OB_SUCC(ret); j++) {
        max_dim = MAX(max_dim, sparse_vectors[i].ids_[j]);
        if (OB_UNLIKELY(max_dim > MAX_DIM_LIMIT)) {
          ret = OB_NOT_SUPPORTED;
          LOG_WARN("sparse vector dimension greater than 500000 is not supported.", K(ret), K(max_dim));
          LOG_USER_ERROR(OB_NOT_SUPPORTED, "sparse vector dimension greater than 500000 is");
        }
      }
    }
    if (OB_FAIL(ret)) {
      // do nothing
    } else {
      HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
      // add index
      DatasetPtr incremental = vsag::Dataset::Make();
      incremental->NumElements(size)->Ids(ids)->SparseVectors(sparse_vectors.data())->Owner(false);
      if (extra_info != nullptr) {
        incremental->ExtraInfos(extra_info);
      }
      if (OB_FAIL(hnsw->add_index(incremental))) {
        LOG_WARN("[OBVSAG] add index error happend", K(ret), KP(index_handler), K(size), "vids", ObArrayWrap<int64_t>(ids, size));
      }
    }
  }
  return ret;
}

int get_index_type(VectorIndexPtr &index_handler)
{
  HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
  return hnsw->get_index_type();
}

int64_t get_hnsw_ef_construction(VectorIndexPtr index_handler)
{
  const auto *hnsw = static_cast<const HnswIndexHandler *>(index_handler);
  return hnsw == nullptr ? 0 : hnsw->get_ef_construction();
}

int get_index_number(VectorIndexPtr &index_handler, int64_t &size)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    size = hnsw->get_index_number();
  }
  return ret;
}

int cal_distance_by_id(VectorIndexPtr &index_handler,
                       const float *vector, const int64_t *ids, int64_t count,
                       const float *&distances)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    if (OB_FAIL(hnsw->cal_distance_by_id(vector, ids, count, distances))) {
      LOG_WARN("[OBVSAG] knn search error happend", K(ret));
    }
  }
  return ret;
}

int cal_distance_by_id(VectorIndexPtr &index_handler, uint32_t len, uint32_t *dims, float *vals, const int64_t *ids,
    int64_t count, const float *&distances)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    if (OB_FAIL(hnsw->cal_distance_by_id(len, dims, vals, ids, count, distances))) {
      LOG_WARN("[OBVSAG] knn search error happend", K(ret));
    }
  }
  return ret;
}

int get_vid_bound(VectorIndexPtr &index_handler,
                         int64_t &min_vid, int64_t &max_vid)
{
  int ret = OB_SUCCESS;
  if (nullptr == index_handler) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", KP(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    const IndexType index_type = static_cast<IndexType>(hnsw->get_index_type());
    if (OB_FAIL(hnsw->get_vid_bound(min_vid, max_vid))) {
      LOG_WARN("[OBVSAG] get vid bound error happend", K(ret));
    }
  }
  return ret;
}

int knn_search(VectorIndexPtr &index_handler, float *query_vector,
               int dim, int64_t topk, const float *&dist, const int64_t *&ids,
               int64_t &result_size, int ef_search, bool need_extra_info,
               const char *&extra_infos, void *invalid, bool reverse_filter,
               bool use_extra_info_filter, void *allocator, float valid_ratio,
               float distance_threshold, float timeout_ms, float last_distance)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr || query_vector == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", KP(index_handler), KP(query_vector));
  } else {
    FilterInterface *bitmap = static_cast<FilterInterface *>(invalid);
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    const IndexType index_type = static_cast<IndexType>(hnsw->get_index_type());
    char result_param_str[1024]= {0};
    const int64_t EF_SEARCH_LIMIT = 1000L;
    const int64_t AMPLIFICATION_FACTOR = 10;
    if (ef_search > EF_SEARCH_LIMIT) {
      int64_t index_number = hnsw->get_index_number();
      if (0 != index_number) {
        topk = topk < index_number ? topk : index_number;
      }
      int64_t ef_search_threshold = AMPLIFICATION_FACTOR * topk > EF_SEARCH_LIMIT ? AMPLIFICATION_FACTOR * topk : EF_SEARCH_LIMIT;
      ef_search = ef_search < ef_search_threshold ? ef_search : ef_search_threshold;
    }
    if (OB_FAIL(construct_vsag_search_param(uint8_t(index_type), ef_search, use_extra_info_filter, result_param_str, timeout_ms, last_distance))) {
      LOG_WARN("[OBVSAG] construct_vsag_search_param fail", K(ret), K(index_type), K(ef_search), K(use_extra_info_filter), K(topk));
    } else {
      const std::string input_json_string(result_param_str);
      DatasetPtr query = vsag::Dataset::Make();
      query->NumElements(1)->Dim(dim)->Float32Vectors(query_vector)->Owner(false);
      if (OB_FAIL(hnsw->knn_search(query, topk, input_json_string, dist, ids,
                          result_size, valid_ratio, index_type, bitmap,
                          reverse_filter, need_extra_info, extra_infos, allocator))) {
        LOG_WARN("[OBVSAG] knn search error happend", K(ret), K(index_type), K(topk), KCSTRING(result_param_str));
      }
    }
  }
  return ret;
}

int knn_search(VectorIndexPtr &index_handler, float *query_vector,
               int dim, int64_t topk, const float *&dist, const int64_t *&ids,
               int64_t &result_size, int ef_search, bool need_extra_info,
               const char *&extra_infos, void *invalid, bool reverse_filter,
               bool use_extra_info_filter, float valid_ratio, void *&iter_ctx,
               bool is_last_search, void *allocator, float timeout_ms, float last_distance)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr || query_vector == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(index_handler), K(query_vector));
  } else {
    FilterInterface *bitmap = static_cast<FilterInterface *>(invalid);
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    const IndexType index_type = static_cast<IndexType>(hnsw->get_index_type());
    char result_param_str[1024]= {0};
    const int64_t EF_SEARCH_LIMIT = 1000L;
    const int64_t AMPLIFICATION_FACTOR = 10;
    if (ef_search > EF_SEARCH_LIMIT) {
      int64_t index_number = hnsw->get_index_number();
      if (0 != index_number) {
        topk = topk < index_number ? topk : index_number;
      }
      int64_t ef_search_threshold = AMPLIFICATION_FACTOR * topk > EF_SEARCH_LIMIT ? AMPLIFICATION_FACTOR * topk : EF_SEARCH_LIMIT;
      ef_search = ef_search < ef_search_threshold ? ef_search : ef_search_threshold;
    }
    if (OB_FAIL(construct_vsag_search_param(uint8_t(index_type), ef_search, use_extra_info_filter, result_param_str, timeout_ms, last_distance))) {
      LOG_WARN("[OBVSAG] construct_vsag_search_param fail", K(ret), K(index_type), K(ef_search), K(use_extra_info_filter), K(topk));
    } else {
      const std::string input_json_string(result_param_str);
      DatasetPtr query = vsag::Dataset::Make();
      query->NumElements(1)->Dim(dim)->Float32Vectors(query_vector)->Owner(false);
      if (OB_FAIL(hnsw->knn_search(query, topk, input_json_string, dist, ids,
                            result_size, valid_ratio, index_type, bitmap,
                            reverse_filter, need_extra_info, extra_infos, iter_ctx,
                            is_last_search, allocator))) {
        LOG_WARN("[OBVSAG] knn search error happend", K(ret), K(index_type), K(topk), KCSTRING(result_param_str));
      }
    }
  }
  return ret;
}

int knn_search(obvsag::VectorIndexPtr &index_handler, uint32_t len, uint32_t *dims, float *vals, int64_t topk,
    const float *&result_dist, const int64_t *&result_ids, const char *&extra_infos, int64_t &result_size,
    float query_prune_ratio, int64_t n_candidate, void *invalid, bool reverse_filter,
    bool is_extra_info_filter, float valid_ratio, void *allocator, bool need_extra_info,
    int64_t *valid_vids, int64_t valid_vids_count)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr || dims == nullptr || vals == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(index_handler), K(dims), K(vals));
  } else {
    FilterInterface *bitmap = static_cast<FilterInterface *>(invalid);
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    const IndexType index_type = static_cast<IndexType>(hnsw->get_index_type());
    char result_param_str[1024]= {0};
    if (OB_FAIL(construct_vsag_sindi_search_param(query_prune_ratio, n_candidate, result_param_str))) {
      LOG_WARN("[OBVSAG] construct_vsag_search_param fail", K(ret), K(index_type), K(n_candidate));
    } else if (len == 0) {
      result_size = 0;
    } else {
      const std::string input_json_string(result_param_str);
      vsag::SparseVector sparse;
      sparse.len_ = len;
      sparse.ids_ = dims;
      sparse.vals_ = vals;
      DatasetPtr query = vsag::Dataset::Make();
      query->NumElements(1)->SparseVectors(&sparse)->Owner(false);
      if (OB_FAIL(hnsw->knn_search(query, topk, input_json_string, result_dist, result_ids,
                            result_size, valid_ratio, index_type, bitmap,
                            reverse_filter, need_extra_info, extra_infos, allocator,
                            0, valid_vids, valid_vids_count))) {
        LOG_WARN("[OBVSAG] knn search error happend", K(ret), K(index_type), KCSTRING(result_param_str));
      }
    }
  }
  return ret;
}

int fserialize(VectorIndexPtr &index_handler, std::ostream &out_stream)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    tl::expected<void, Error> bs = hnsw->get_index()->Serialize(out_stream);
    if (bs.has_value()) {
      LOG_INFO("[OBVSAG] serialize index success");
    } else {
      ret = vsag_errcode2ob(bs.error().type);
      LOG_WARN("[OBVSAG] fserialize error happend", K(ret), K(bs.error().type));
    }
  }
  return ret;
}

int fdeserialize(VectorIndexPtr &index_handler, std::istream &in_stream)
{
  int ret = OB_SUCCESS;
  HnswIndexHandler *hnsw = nullptr;
  if (OB_ISNULL(hnsw = static_cast<HnswIndexHandler *>(index_handler))) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", KP(index_handler));
  } else {
    std::shared_ptr<vsag::Index> &hnsw_index = hnsw->get_index();
    tl::expected<void, Error> res = hnsw_index->Deserialize(in_stream);
    if (res.has_value()) {
      LOG_INFO("[OBVSAG] fdeserialize success", KPC(hnsw));
    } else {
      ret = vsag_errcode2ob(res.error().type);
      LOG_WARN("[OBVSAG] fdeserialize error", K(ret), K(res.error().type), KPC(hnsw));
    }
  }
  return ret;
}

int delete_index(VectorIndexPtr &index_handler)
{
  int ret = OB_SUCCESS;
  LOG_INFO("[OBVSAG] delete index ", KP(index_handler),
      KP((void *)static_cast<HnswIndexHandler *>(index_handler)->get_index().get()),
      K(static_cast<HnswIndexHandler *>(index_handler)->get_index().use_count()), K(lbt()));
  if (index_handler != nullptr) {
    delete static_cast<HnswIndexHandler *>(index_handler);
    index_handler = nullptr;
  }
  return ret;
}

void delete_iter_ctx(void *iter_ctx)
{
  LOG_TRACE("[OBVAG] delete_iter_ctx", KP(iter_ctx), K(lbt()));
  if (iter_ctx != nullptr) {
    delete static_cast<vsag::IteratorContext *>(iter_ctx);
    iter_ctx = nullptr;
  }
}

int get_extra_info_by_ids(VectorIndexPtr &index_handler,
                          const int64_t *ids, int64_t count,
                          char *extra_infos)
{
  int ret = OB_SUCCESS;
  if (index_handler == nullptr) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    if (OB_FAIL(hnsw->get_extra_info_by_ids(ids, count, extra_infos))) {
      LOG_WARN("[OBVSAG] get_extra_info_by_ids error happend", K(ret));
    }
  }
  return ret;
}

int get_raw_vector_by_ids(VectorIndexPtr &index_handler, const int64_t* ids, int64_t count, float *&vectors,
                          void *allocator, int64_t dim)
{
  int ret = OB_SUCCESS;
  if (OB_ISNULL(index_handler)) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(ret), KP(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    if (OB_FAIL(hnsw->get_raw_vector_by_ids(ids, count, vectors, allocator, dim))) {
      LOG_WARN("[OBVSAG] get_raw_vector_by_ids error happend", K(ret));
    }
  }
  return ret;
}

uint64_t estimate_memory(VectorIndexPtr &index_handler, const uint64_t row_count, const bool is_build)
{
  uint64_t estimate_memory_size = 0;
  if (index_handler != nullptr) {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    estimate_memory_size = hnsw->estimate_memory(row_count, is_build);
  }
  return estimate_memory_size;
}

int check_id_exist(VectorIndexPtr &index_handler, int64_t id, bool &exist)
{
  int ret = OB_SUCCESS;
  if (OB_ISNULL(index_handler)) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(ret), KP(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    if (OB_FAIL(hnsw->check_id_exist(id, exist))) {
      LOG_WARN("[OBVSAG] check_id_exist error happend", K(ret), K(id));
    }
  }
  return ret;
}

int immutable_optimize(VectorIndexPtr& index_handler)
{
  int ret = OB_SUCCESS;
  if (OB_ISNULL(index_handler)) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("[OBVSAG] null pointer addr", K(ret), KP(index_handler));
  } else {
    HnswIndexHandler *hnsw = static_cast<HnswIndexHandler *>(index_handler);
    if (OB_FAIL(hnsw->immutable_optimize())) {
      LOG_WARN("[OBVSAG] immutable_optimize error happend", K(ret));
    }
  }
  return ret;
}

} // namespace obvsag
} // namespace common
} // namespace oceanbase
#endif
