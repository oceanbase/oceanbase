/**
 * Copyright (c) 2021 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#define USING_LOG_PREFIX SHARE

#include "ob_vector_index_segment.h"
#include "ob_vector_segment_search_policy.h"
#ifndef OB_BUILD_CDC_DISABLE_VSAG
#include "lib/vector/ob_vsag_hnsw_config.h"
#endif
#include "ob_vector_index_distance_prune.h"
#include <algorithm>
#include <cmath>
#include "lib/roaringbitmap/ob_roaringbitmap.h"
#include "lib/utility/ob_tracepoint.h"
#include "share/ob_debug_sync.h"
#include "share/vector_index/ob_plugin_vector_index_adaptor.h"
#include "share/vector_index/ob_plugin_vector_index_utils.h"
#include "storage/tx_storage/ob_access_service.h"
#include "storage/ddl/ob_direct_load_struct.h"
#include "src/share/vector_index/ob_plugin_vector_index_util.h"

ERRSIM_POINT_DEF(ERRSIM_VEC_ENABLE_SEARCH_TIMEOUT_MS, "When set, add timeout_ms to VSAG search param to limit search time.");
ERRSIM_POINT_DEF(ERRSIM_VEC_ENABLE_SEGMENT_EF_REDUCTION, "When set, reduce ef_search proportionally across segments to improve QPS in multi-segment searches.");
ERRSIM_POINT_DEF(ERRSIM_VEC_DISABLE_DISTANCE_PRUNING,
    "Disable base-first distance pruning and tiny-segment SIMD brute-force.");

namespace oceanbase
{

namespace share
{

int64_t ObVectorIndexSegment::instacnce_cnt_ = 0;
int64_t ObVecIdxActiveData::instacnce_cnt_ = 0;
int64_t ObVecIdxVBitmapData::instacnce_cnt_ = 0;
int64_t ObVectorIndexSegmentBuilder::instacnce_cnt_ = 0;
int64_t ObVecIdxSnapshotData::instacnce_cnt_ = 0;
int64_t ObVecIdxFrozenData::instacnce_cnt_ = 0;

// Compute actual per-segment ef_search and query_limit when segment ef-reduction is active.
// When ERRSIM_VEC_ENABLE_SEGMENT_EF_REDUCTION is not set, returns original values unchanged.
static void calc_segment_ef_params(const ObVectorQueryConditions *query_cond,
                                   int segment_cnt,
                                   int64_t &actual_ef_search,
                                   int64_t &actual_query_limit)
{
  const int eff_seg = (segment_cnt > 1 && ERRSIM_VEC_ENABLE_SEGMENT_EF_REDUCTION != OB_SUCCESS)
                      ? segment_cnt : 1;
  if (eff_seg > 1) {
    // Distribute query_limit evenly across segments, then apply 2.5x empirical headroom factor.
    int64_t q = (query_cond->query_limit_ + eff_seg - 1) / eff_seg;
    q = q * 5 / 2;
    actual_ef_search  = MAX(q, query_cond->ef_search_ / eff_seg);
    actual_query_limit = q;
  } else {
    actual_ef_search  = query_cond->ef_search_;
    actual_query_limit = query_cond->query_limit_;
  }
}

// Compute per-segment timeout_ms from optimizer selectivity and configured ef_search.
// Returns 0 when ERRSIM_VEC_ENABLE_SEARCH_TIMEOUT_MS is not set or segment_cnt <= 1.
static float calc_vsag_search_timeout_ms(int64_t ef_search,
                                         double selectivity,
                                         int segment_cnt)
{
  float timeout_ms = 0.0f;
  if (ERRSIM_VEC_ENABLE_SEARCH_TIMEOUT_MS != OB_SUCCESS && segment_cnt > 1) {
    double s = MAX(0.0, MIN(1.0, selectivity));
    // [TODO] 计算公式还可以继续优化
    // Linear calibration: coef(sel=0.1)=0.02, coef(sel=0.3)=0.0125 ms/ef-step
    const double TIMEOUT_COEF_INTERCEPT = 0.02375; // selectivity=0 时的基础系数
    const double TIMEOUT_COEF_SLOPE     = 0.0375;  // 选择率越高，则所需时间越少。每单位 selectivity 的系数减少量
    const double TIMEOUT_COEF_SCALE     = 8.0;     // segment个数越多，所需时间越少。缩放因子，以 8 个 segment 为基准。
    double coef = (TIMEOUT_COEF_INTERCEPT - TIMEOUT_COEF_SLOPE * s) * TIMEOUT_COEF_SCALE;
    timeout_ms = static_cast<float>(coef * ef_search / segment_cnt);
  }
  return timeout_ms;
}

ObVectorIndexSegmentHandle::ObVectorIndexSegmentHandle(const ObVectorIndexSegmentHandle &other)
  : segment_(nullptr)
{
  *this = other;
}

void ObVectorIndexSegmentHandle::release_segment(ObVectorIndexSegment *segment)
{
  if (OB_NOT_NULL(segment)) {
    const int64_t ref_cnt = segment->dec_ref();
    if (0 == ref_cnt) {
      ObVectorIndexSegment::destroy(segment);
    }
  }
}

ObVectorIndexSegmentHandle &ObVectorIndexSegmentHandle::operator= (const ObVectorIndexSegmentHandle &other)
{
  if (this != &other) {
    ObVectorIndexSegment *old_segment = ATOMIC_LOAD(&segment_);
    ObVectorIndexSegment *new_segment = ATOMIC_LOAD(&other.segment_);
    if (OB_NOT_NULL(new_segment)) {
      new_segment->inc_ref();
    }
    ATOMIC_STORE(&segment_, new_segment);
    release_segment(old_segment);
  }
  return *this;
}

void ObVectorIndexSegmentHandle::reset()
{
  ObVectorIndexSegment *old_segment = ATOMIC_LOAD(&segment_);
  ATOMIC_STORE(&segment_, static_cast<ObVectorIndexSegment *>(nullptr));
  release_segment(old_segment);
}

int ObVectorIndexSegmentHandle::set_segment(ObVectorIndexSegment *segment)
{
  int ret = OB_SUCCESS;
  if (OB_ISNULL(segment)) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid argument", K(ret), KP(segment));
  } else {
    ObVectorIndexSegment *old_segment = ATOMIC_LOAD(&segment_);
    segment->inc_ref();
    ATOMIC_STORE(&segment_, segment);
    release_segment(old_segment);
  }
  return ret;
}

int ObVectorIndexSegmentMeta::get_vector_index_meta_key(ObIAllocator &allocator, const ObTabletID &tablet_id, ObString &key)
{
  int ret = OB_SUCCESS;
  int64_t key_pos = 0;
  char *key_str = nullptr;
  if (OB_ISNULL(key_str = static_cast<char*>(allocator.alloc(OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH)))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
    LOG_WARN("fail to alloc vec key", K(ret));
  } else if (OB_FAIL(databuff_printf(key_str, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH, key_pos, "!%lu_meta_data", tablet_id.id()))) {
    LOG_WARN("fail to build vec snapshot key str", K(ret), K(tablet_id));
  } else {
    key.assign_ptr(key_str, key_pos);
  }
  return ret;
}

int ObVectorIndexSegmentMeta::get_segment_persist_key(
    const ObVectorIndexAlgorithmType index_type, const ObTabletID &tablet_id,
    const int64_t snapshot_version, const int64_t row_id, ObIAllocator &allocator, ObString &key)
{
  int ret = OB_SUCCESS;
  const int64_t key_len = OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH;
  char *key_str = nullptr;
  if (OB_ISNULL(key_str = static_cast<char*>(allocator.alloc(key_len)))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
    LOG_WARN("fail to alloc vec key", K(ret), K(index_type), K(tablet_id), K(snapshot_version), K(row_id));
  } else if (OB_FAIL(get_segment_persist_key(index_type, tablet_id, snapshot_version, row_id, key_str, key_len, key))) {
    LOG_WARN("build segment fail", K(ret), K(index_type), K(tablet_id), K(snapshot_version), K(row_id));
  }
  return ret;
}

int ObVectorIndexSegmentMeta::get_segment_persist_key(
    const ObVectorIndexAlgorithmType index_type, const ObTabletID &tablet_id,
    const int64_t snapshot_version, const int64_t row_id, char *key_str, const int64_t key_len,  ObString &key)
{
  int ret = OB_SUCCESS;
  int64_t key_pos = 0;
  if (OB_ISNULL(key_str) || key_len < OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("key buf arg is invalid", K(ret), KP(key_str), K(key_len), K(tablet_id), K(snapshot_version), K(row_id));
  } else if (index_type == VIAT_HNSW && OB_FAIL(databuff_printf(key_str, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH, key_pos, "%lu_%ld_hnsw_data_part%05ld", tablet_id.id(), snapshot_version, row_id))) {
    LOG_WARN("fail to build vec snapshot key str", K(ret), K(index_type), K(tablet_id), K(snapshot_version), K(row_id));
  } else if (index_type == VIAT_HGRAPH && OB_FAIL(databuff_printf(key_str, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH, key_pos, "%lu_%ld_hgraph_data_part%05ld", tablet_id.id(), snapshot_version, row_id))) {
    LOG_WARN("fail to build vec hgraph snapshot key str", K(ret), K(index_type), K(tablet_id), K(snapshot_version), K(row_id));
  } else if (index_type == VIAT_HNSW_SQ && OB_FAIL(databuff_printf(key_str, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH, key_pos, "%lu_%ld_hnsw_sq_data_part%05ld", tablet_id.id(), snapshot_version, row_id))) {
    LOG_WARN("fail to build sq vec snapshot key str", K(ret), K(index_type), K(tablet_id), K(snapshot_version), K(row_id));
  } else if (index_type == VIAT_HNSW_BQ && OB_FAIL(databuff_printf(key_str, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH, key_pos, "%lu_%ld_hnsw_bq_data_part%05ld", tablet_id.id(), snapshot_version, row_id))) {
    LOG_WARN("fail to build bq vec snapshot key str", K(ret), K(index_type), K(tablet_id), K(snapshot_version), K(row_id));
  } else if (index_type == VIAT_IPIVF && OB_FAIL(databuff_printf(key_str, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH, key_pos, "%lu_%ld_ipivf_data_part%05ld", tablet_id.id(), snapshot_version, row_id))) {
    LOG_WARN("fail to build ipivf vec snapshot key str", K(ret), K(index_type), K(tablet_id), K(snapshot_version), K(row_id));
  } else if (index_type == VIAT_IPIVF_SQ && OB_FAIL(databuff_printf(key_str, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH, key_pos, "%lu_%ld_ipivf_sq_data_part%05ld", tablet_id.id(), snapshot_version, row_id))) {
    LOG_WARN("fail to build ipivf_sq vec snapshot key str", K(ret), K(index_type), K(tablet_id), K(snapshot_version), K(row_id));
  } else {
    key.assign_ptr(key_str, key_pos);
  }
  return ret;
}

int ObVectorIndexSegmentMeta::prepare_new_segment_meta(
    ObIAllocator &allocator,
    ObVectorIndexSegmentMeta &seg_meta,
    const ObVectorIndexSegmentType seg_type,
    const ObVectorIndexAlgorithmType index_type,
    const ObTabletID &tablet_id,
    const int64_t snapshot_version,
    const ObIArray<ObVecIdxSnapshotBlockData> &data_blocks,
    const ObVectorIndexRoaringBitMap *bitmap)
{
  int ret = OB_SUCCESS;
  ObString start_key;
  ObString end_key;
  if (data_blocks.count() <= 0) {
    ret = OB_INVALID_ARGUMENT;
    LOG_INFO("no segment data", K(ret), K(data_blocks.count()));
  } else if (OB_FAIL(ObVectorIndexSegmentMeta::get_segment_persist_key(index_type, tablet_id, snapshot_version, 0, allocator, start_key))) {
    LOG_WARN("get start key fail", K(ret));
  } else if (OB_FAIL(ObVectorIndexSegmentMeta::get_segment_persist_key(index_type, tablet_id, snapshot_version, data_blocks.count() - 1, allocator, end_key))) {
    LOG_WARN("get end key fail", K(ret));
  } else {
    seg_meta.seg_type_ = seg_type;
    seg_meta.index_type_ = index_type;
    seg_meta.scn_ = snapshot_version;
    seg_meta.blocks_cnt_ = data_blocks.count();
    seg_meta.start_key_ = start_key;
    seg_meta.end_key_ = end_key;
    seg_meta.has_segment_meta_row_ = nullptr != bitmap;
  }
  return ret;
}

ObVectorIndexSegmentMeta::ObVectorIndexSegmentMeta(const ObVectorIndexSegmentMeta &other)
  : ObVectorIndexSegmentMeta()
{
  int ret = OB_SUCCESS;
  if (OB_FAIL(assign(other))) {
    LOG_ERROR("failed to assign in copy ctor", K(ret), K(other));
  }
}

ObVectorIndexSegmentMeta &ObVectorIndexSegmentMeta::operator=(const ObVectorIndexSegmentMeta &other)
{
  if (this != &other) {
    int ret = OB_SUCCESS;
    if (OB_FAIL(assign(other))) {
      LOG_ERROR("failed to assign in operator=", K(ret), K(other));
    }
  }
  return *this;
}

int ObVectorIndexSegmentMeta::assign(const ObVectorIndexSegmentMeta &other)
{
  int ret = OB_SUCCESS;
  if (this != &other) {
    seg_type_ = other.seg_type_;
    index_type_ = other.index_type_;
    flags_ = other.flags_;
    scn_ = other.scn_;
    blocks_cnt_ = other.blocks_cnt_;
    segment_handle_ = other.segment_handle_;
    if (other.start_key_.empty() && other.end_key_.empty()) {
      MEMSET(start_key_buf_, 0, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH);
      MEMSET(end_key_buf_, 0, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH);
      start_key_.reset();
      end_key_.reset();
    } else if (OB_FAIL(deep_copy_seg_key(other.start_key_, other.end_key_))) {
      LOG_WARN("failed to deep copy seg key during assign", K(ret), K(other));
    }
  }
  return ret;
}

int ObVectorIndexSegmentMeta::deep_copy_seg_key(const ObString &src_start_key, const ObString &src_end_key)
{
  int ret = OB_SUCCESS;
  if (src_start_key.empty() || src_end_key.empty()) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("start_key or end_key is empty", K(ret), K(src_start_key), K(src_end_key));
  } else if (src_start_key.length() > OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH
      || src_end_key.length() > OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("start_key or end_key is too large", K(ret),
      K(src_start_key.length()), K(src_end_key.length()), K(src_start_key), K(src_end_key));
  } else {
    MEMSET(start_key_buf_, 0, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH);
    MEMSET(end_key_buf_, 0, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH);
    MEMCPY(start_key_buf_, src_start_key.ptr(), src_start_key.length());
    MEMCPY(end_key_buf_, src_end_key.ptr(), src_end_key.length());
    start_key_.assign(start_key_buf_, src_start_key.length());
    end_key_.assign(end_key_buf_, src_end_key.length());
    LOG_INFO("copy segment key success", KPC(this),
      K(src_start_key.length()), K(src_end_key.length()), K(src_start_key), K(src_end_key),
      K(start_key_.length()), K(end_key_.length()), K(start_key_), K(end_key_));
  }
  return ret;
}

void ObVectorIndexSegmentMeta::release()
{
  seg_type_ = ObVectorIndexSegmentType::INVALID;
  index_type_ = ObVectorIndexAlgorithmType::VIAT_MAX;
  segment_handle_.reset();
  scn_ = 0;
  blocks_cnt_ = 0;
  start_key_.reset();
  end_key_.reset();
}

OB_DEF_SERIALIZE_SIZE(ObVectorIndexSegmentMeta)
{
  int ret = OB_SUCCESS;
  int64_t len = 0;
  OB_UNIS_ADD_LEN(seg_type_);
  OB_UNIS_ADD_LEN(index_type_);
  OB_UNIS_ADD_LEN(flags_);
  OB_UNIS_ADD_LEN(scn_);
  OB_UNIS_ADD_LEN(start_key_);
  OB_UNIS_ADD_LEN(end_key_);
  OB_UNIS_ADD_LEN(blocks_cnt_);
  return len;
}

OB_DEF_SERIALIZE(ObVectorIndexSegmentMeta)
{
  int ret = OB_SUCCESS;
  OB_UNIS_ENCODE(seg_type_);
  OB_UNIS_ENCODE(index_type_);
  OB_UNIS_ENCODE(flags_);
  OB_UNIS_ENCODE(scn_);
  OB_UNIS_ENCODE(start_key_);
  OB_UNIS_ENCODE(end_key_);
  OB_UNIS_ENCODE(blocks_cnt_);
  return ret;
}

OB_DEF_DESERIALIZE(ObVectorIndexSegmentMeta)
{
  int ret = OB_SUCCESS;
  OB_UNIS_DECODE(seg_type_);
  OB_UNIS_DECODE(index_type_);
  OB_UNIS_DECODE(flags_);
  OB_UNIS_DECODE(scn_);
  OB_UNIS_DECODE(start_key_);
  OB_UNIS_DECODE(end_key_);
  OB_UNIS_DECODE(blocks_cnt_);
  return ret;
}

int ObVectorIndexMeta::get_meta_scn(const ObString& meta_data, int64_t &scn)
{
  int ret = OB_SUCCESS;
  if (meta_data.length() < ObVectorIndexMetaHeader::HEAD_LEN) {
    ret = OB_DESERIALIZE_ERROR;
    LOG_WARN("no enough data", K(ret), K(meta_data.length()));
  } else {
    scn = reinterpret_cast<const ObVectorIndexMetaHeader*>(meta_data.ptr())->scn_;
  }
  return ret;
}

int64_t ObVectorIndexMeta::get_serialize_size() const
{
  int64_t len = 0;
  len += ObVectorIndexMetaHeader::HEAD_LEN;
  OB_UNIS_ADD_LEN(flags_);
  OB_UNIS_ADD_LEN_ARRAY(bases_, bases_.count());
  OB_UNIS_ADD_LEN_ARRAY(incrs_, incrs_.count());
  return len;
}

int ObVectorIndexMeta::serialize(char *buf, const int64_t buf_len, int64_t &pos) const
{
  int ret = OB_SUCCESS;
  if (! is_persistent_) {
    ret = OB_SERIALIZE_ERROR;
    LOG_WARN("meta is not persistent", K(ret), KPC(this));
  } else if (buf_len - pos < ObVectorIndexMetaHeader::HEAD_LEN) {
    ret = OB_SERIALIZE_ERROR;
    LOG_WARN("no enough buffer", K(ret), K(buf_len), K(pos));
  } else {
    MEMCPY(buf + pos, reinterpret_cast<const char*>(&header_), ObVectorIndexMetaHeader::HEAD_LEN);
    pos += ObVectorIndexMetaHeader::HEAD_LEN;
  }
  OB_UNIS_ENCODE(flags_);
  OB_UNIS_ENCODE_ARRAY(bases_, bases_.count());
  OB_UNIS_ENCODE_ARRAY(incrs_, incrs_.count());
  return ret;
}

int ObVectorIndexMeta::deserialize(const char *buf, const int64_t data_len, int64_t &pos)
{
  int ret = OB_SUCCESS;
  if (data_len - pos < ObVectorIndexMetaHeader::HEAD_LEN) {
    ret = OB_DESERIALIZE_ERROR;
    LOG_WARN("no enough data", K(ret), K(data_len), K(pos));
  } else {
    MEMCPY(reinterpret_cast<char*>(&header_), buf + pos, ObVectorIndexMetaHeader::HEAD_LEN);
    pos += ObVectorIndexMetaHeader::HEAD_LEN;
  }
  OB_UNIS_DECODE(flags_);
  if (OB_FAIL(ret)) {
  } else if (OB_FAIL(deserialize_seg_metas(buf, data_len, pos))) {
    LOG_WARN("deserialize seg metas fail", K(ret), K(data_len), K(pos));
  }
  return ret;
}

int ObVectorIndexMeta::deserialize_seg_metas(const char *buf, const int64_t data_len, int64_t &pos)
{
  int ret = OB_SUCCESS;
  int64_t base_count = 0;
  int64_t incr_count = 0;
  OB_UNIS_DECODE(base_count);
  if (OB_SUCC(ret)) {
    for (int64_t i = 0; OB_SUCC(ret) && i < base_count; ++i) {
      ObVectorIndexSegmentMeta seg_meta;
      if (OB_FAIL(seg_meta.deserialize(buf, data_len, pos))) {
        LOG_WARN("failed to deserialize seg meta", K(ret), K(i));
      } else if (OB_FAIL(add_base_seg_meta(seg_meta))) {
        LOG_WARN("failed to add base seg meta", K(ret), K(i));
      }
    }
  }
  OB_UNIS_DECODE(incr_count);
  if (OB_SUCC(ret)) {
    for (int64_t i = 0; OB_SUCC(ret) && i < incr_count; ++i) {
      ObVectorIndexSegmentMeta seg_meta;
      if (OB_FAIL(seg_meta.deserialize(buf, data_len, pos))) {
        LOG_WARN("failed to deserialize seg meta", K(ret), K(i));
      } else if (OB_FAIL(add_incr_seg_meta(seg_meta))) {
        LOG_WARN("failed to add incr seg meta", K(ret), K(i));
      }
    }
  }
  return ret;
}

int ObVectorIndexMeta::add_incr_seg_meta(const ObVectorIndexSegmentMeta &seg_meta)
{
  int ret = OB_SUCCESS;
  if (OB_FAIL(incrs_.push_back(seg_meta))) {
    LOG_WARN("failed to add incr seg meta", K(ret), K(seg_meta));
  } else {
    ObVectorIndexSegmentMeta &copy_seg_meta = incrs_.at(incrs_.count() - 1);
    if (OB_FAIL(copy_seg_meta.deep_copy_seg_key(seg_meta.start_key_, seg_meta.end_key_))) {
      LOG_WARN("failed to deep copy seg key", K(ret), K(seg_meta));
    }
  }
  return ret;
}

int ObVectorIndexMeta::add_base_seg_meta(const ObVectorIndexSegmentMeta &seg_meta)
{
  int ret = OB_SUCCESS;
  if (OB_FAIL(bases_.push_back(seg_meta))) {
    LOG_WARN("failed to add base seg meta", K(ret), K(seg_meta));
  } else {
    ObVectorIndexSegmentMeta &copy_seg_meta = bases_.at(bases_.count() - 1);
    if (OB_FAIL(copy_seg_meta.deep_copy_seg_key(seg_meta.start_key_, seg_meta.end_key_))) {
      LOG_WARN("failed to deep copy seg key", K(ret), K(seg_meta));
    }
  }
  return ret;
}

int ObVectorIndexMeta::assign(const ObVectorIndexMeta& other)
{
  int ret = OB_SUCCESS;
  header_ = other.header_;
  flags_ = other.flags_;
  if (OB_FAIL(bases_.assign(other.bases_))) {
    LOG_WARN("assign base fail", K(ret));
  } else if (OB_FAIL(incrs_.assign(other.incrs_))) {
    LOG_WARN("assign incr fail", K(ret));
  }
  return ret;
}

void ObVectorIndexMeta::release()
{
  header_.reset();
  flags_ = 0;
  for (int64_t i = 0; i < incrs_.count(); ++i) {
    ObVectorIndexSegmentMeta &seg_meta = incrs_.at(i);
    seg_meta.release();
  }
  incrs_.reset();
  for (int64_t i = 0; i < bases_.count(); ++i) {
    ObVectorIndexSegmentMeta &seg_meta = bases_.at(i);
    seg_meta.release();
  }
  bases_.reset();
}

int ObVectorIndexMeta::serialize(ObIAllocator &allocator, ObString &serde_data)
{
  int ret = OB_SUCCESS;
  int64_t serde_size = get_serialize_size();
  int64_t len = sizeof(ObLobCommon) + serde_size;
  char* ptr = nullptr;
  char* serde_buf = nullptr;
  int64_t pos = 0;
  if (OB_ISNULL(ptr = reinterpret_cast<char*>(allocator.alloc(len)))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
    LOG_WARN("alloc memory fail", K(ret), K(serde_size));
  } else if (OB_FALSE_IT(new (ptr) ObLobCommon())) {
  } else if (OB_FALSE_IT(serde_buf = ptr + sizeof(ObLobCommon))) {
  } else if (OB_FAIL(serialize(serde_buf, serde_size, pos))) {
    LOG_WARN("serialize meta fail", K(ret), K(len), K(serde_size), KP(ptr), KP(serde_buf), K(get_serialize_size()), KPC(this));
  } else {
    serde_data.assign_ptr(ptr, len);
    LOG_INFO("[VECTOR INDEX] build meta serde data success",
        K(len), K(serde_size), KP(ptr), KP(serde_buf), K(this), K(serde_data));
  }
  return ret;
}

int ObVectorIndexMeta::prepare_new_index_meta(
    ObIAllocator &allocator,
    const ObVectorIndexSegmentType seg_type,
    const ObVectorIndexAlgorithmType index_type,
    const ObTabletID &tablet_id,
    const int64_t snapshot_version,
    const ObVectorIndexMeta &old_meta,
    const ObIArray<ObVecIdxSnapshotBlockData> &data_blocks,
    const ObVectorIndexRoaringBitMap *bitmap,
    ObString &meta_data)
{
  int ret = OB_SUCCESS;
  ObVectorIndexMeta meta;
  ObVectorIndexSegmentMeta seg_meta;
  if (OB_FAIL(ObVectorIndexSegmentMeta::prepare_new_segment_meta(
      allocator, seg_meta, seg_type, index_type, tablet_id, snapshot_version, data_blocks, bitmap))) {
    LOG_WARN("prepare new segment meta fail", K(ret));
  } else if (OB_FAIL(meta.assign(old_meta))) {
    LOG_WARN("copy meta fail", K(ret), K(old_meta));
  } else if (OB_FALSE_IT(meta.header_.version_ = 1)) {
  } else if (OB_FALSE_IT(meta.header_.scn_ = snapshot_version)) {
  } else if (OB_FAIL(meta.incrs_.push_back(seg_meta))) {
    LOG_WARN("push back seg meta fail", K(ret), K(index_type), K(snapshot_version));
  } else if (OB_FAIL(meta.serialize(allocator, meta_data))) {
    LOG_WARN("serialize meta fail", K(ret), K(meta));
  } else {
    LOG_INFO("prepare new meta success", K(meta), K(old_meta));
  }
  return ret;
}

void ObVectorIndexSegment::inc_ref()
{
  int64_t cnt = ATOMIC_AAF(&ref_cnt_, 1);
  LOG_TRACE("segment inc ref", KP(this), "ref_cnt", cnt, K(lbt()));
}

int64_t ObVectorIndexSegment::dec_ref()
{
  int64_t cnt = ATOMIC_SAF(&ref_cnt_, 1 /* just sub 1 */);
  LOG_TRACE("segment dec ref", KP(this), "ref_cnt", cnt, K(lbt()));
  return cnt;
}

void ObVectorIndexSegment::inc_write_ref()
{
  int64_t cnt = ATOMIC_AAF(&write_ref_cnt_, 1);
  LOG_TRACE("segment inc ref", KP(this), "ref_cnt", cnt, K(lbt()));
}

int64_t ObVectorIndexSegment::dec_write_ref()
{
  int64_t cnt = ATOMIC_SAF(&write_ref_cnt_, 1 /* just sub 1 */);
  LOG_TRACE("segment dec ref", KP(this), "ref_cnt", cnt, K(lbt()));
  return cnt;
}

ObVectorIndexSegment::~ObVectorIndexSegment()
{
  const int64_t instacnce_cnt = ATOMIC_SAF(&instacnce_cnt_, 1);
  FLOG_INFO("destruct ObVectorIndexSegment", K(instacnce_cnt), KP(this));
}

int ObVectorIndexSegment::create(
    ObVectorIndexSegmentHandle &segment_handle,
    const uint64_t tenant_id,
    ObIAllocator &allocator,
    const ObVectorIndexParam &param,
    const ObVectorIndexAlgorithmType build_type,
    const int max_degree,
    ObPluginVectorIndexAdaptor *adaptor)
{
  int ret = OB_SUCCESS;
  ObVectorIndexSegment *segment = nullptr;
  if (OB_ISNULL(segment = OB_NEWx(ObVectorIndexSegment, &allocator, &allocator))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
    LOG_WARN("allocate memory for vector index segment fail", K(ret), "size", sizeof(ObVectorIndexSegment));
  } else if (OB_FAIL(segment->init(tenant_id, param, build_type, max_degree, adaptor))) {
    LOG_WARN("init segment fail", K(ret), KP(segment), K(build_type), K(max_degree), KP(adaptor), K(param));
  } else if (OB_FAIL(segment_handle.set_segment(segment))) {
    LOG_WARN("set segment fail", K(ret), K(segment_handle));
  } else {
    LOG_INFO("create segment success", KPC(segment), K(build_type), K(max_degree), KP(adaptor), K(param), K(lbt()));
  }

  if (OB_FAIL(ret)) {
    destroy(segment);
    segment = nullptr;
  }
  return ret;
}

void ObVectorIndexSegment::destroy(ObVectorIndexSegment *segment)
{
  if (OB_NOT_NULL(segment)) {
    ObIAllocator *allocator = segment->allocator_;
    segment->reset();
    OB_DELETEx(ObVectorIndexSegment, allocator, segment);
  }
}

int ObVectorIndexSegment::init(
    const uint64_t tenant_id,
    const ObVectorIndexParam &param,
    const ObVectorIndexAlgorithmType build_type,
    const int max_degree,
    ObPluginVectorIndexAdaptor *adaptor)
{
  int ret = OB_SUCCESS;
  const char* const DATATYPE_FLOAT32 = "float32";
  const char* const DATATYPE_SPARSE = "sparse";
  lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id, "VIndexVsagADP"));
  lib::ObLightBacktraceGuard light_backtrace_guard(false);
  if(is_inited_) {
    ret = OB_INIT_TWICE;
    LOG_WARN("segment inited twiced", K(ret), KPC(this));
  } else if (OB_FAIL(adaptor->create_mem_ctx(mem_ctx_))) {
    LOG_WARN("create mem ctx fail", K(ret));
  } else if (VIAT_IPIVF == build_type || VIAT_IPIVF_SQ == build_type) {
    if (OB_FAIL(obvectorutil::create_index(
        index_,
        build_type,
        DATATYPE_SPARSE,
        VEC_INDEX_ALGTH[param.dist_algorithm_],
        param.refine_,
        param.ob_sparse_drop_ratio_build_,
        param.window_size_,
        mem_ctx_,
        param.extra_info_actual_size_))) {
      LOG_WARN("failed to create sparse vsag index.", K(ret), K(build_type), KP(mem_ctx_), K(param));
    }
  } else if (OB_FAIL(obvectorutil::create_index(
      index_,
      build_type,
      DATATYPE_FLOAT32,
      VEC_INDEX_ALGTH[param.dist_algorithm_],
      param.dim_,
      max_degree,
      param.ef_construction_,
      param.ef_search_,
      mem_ctx_,
      param.extra_info_actual_size_,
      param.refine_type_,
      param.bq_bits_query_,
      param.bq_use_fht_))) {
    LOG_WARN("failed to create vsag index.", K(ret), K(build_type), K(max_degree), KP(mem_ctx_), K(param));
  }
  if (OB_SUCC(ret)) {
    tenant_id_ = tenant_id;
    is_inited_ = true;
  }
  return ret;
}

void ObVectorIndexSegment::reset()
{
  LOG_INFO("delete vector index segment", KPC(this), K(lbt()));

  if (0 != ref_cnt_) {
    LOG_ERROR_RET(OB_ERR_UNEXPECTED, "vector index segment ref_cnt is not zero, but trigger reset", KPC(this));
  }
  if (OB_NOT_NULL(index_)) {
    obvectorutil::delete_index(index_);
    index_ = nullptr;
  }
  if (OB_NOT_NULL(mem_ctx_)) {
    mem_ctx_->~ObVsagMemContext();
    allocator_->free(mem_ctx_);
    mem_ctx_ = nullptr;
  }

  ObVectorIndexRoaringBitMap::destroy(ibitmap_);
  ibitmap_ = nullptr;
  ObVectorIndexRoaringBitMap::destroy(vbitmap_);
  vbitmap_ = nullptr;

  is_base_ = false;
  ref_cnt_ = 0;
  tenant_id_ = OB_INVALID_TENANT_ID;
  allocator_ = nullptr;
  is_inited_ = false;
}

int ObVectorIndexSegment::check_id_exist(const int64_t vid, bool &exist) const
{
  int ret = OB_SUCCESS;
  exist = false;
  if (! is_inited() || OB_ISNULL(index_)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("segment is not inited or index is null", K(ret), K(vid), KP(this));
  } else if (OB_FAIL(obvectorutil::check_id_exist(index_, vid, exist))) {
    LOG_WARN("check_id_exist failed", K(ret), K(vid), KP(this));
  }
  return ret;
}

int64_t ObVectorIndexSegment::get_serialize_meta_size() const
{
  int64_t len = ObVectorIndexSegmentHeader::HEAD_LEN;
  bool has_ibitmap = nullptr != ibitmap_;
  OB_UNIS_ADD_LEN(has_ibitmap);
  if (has_ibitmap) {
    const int64_t bitmap_size = ibitmap_->get_serialize_size();
    if (OB_UNLIKELY(bitmap_size < 0)) {
      len = -1;
      LOG_WARN_RET(OB_ALLOCATE_MEMORY_FAILED, "failed to get ibitmap serialize size", KP(ibitmap_));
    } else {
      len += bitmap_size;
    }
  }
  if (len >= 0) {
    bool has_vbitmap = nullptr != vbitmap_;
    OB_UNIS_ADD_LEN(has_vbitmap);
    if (has_vbitmap) {
      const int64_t bitmap_size = vbitmap_->get_serialize_size();
      if (OB_UNLIKELY(bitmap_size < 0)) {
        len = -1;
        LOG_WARN_RET(OB_ALLOCATE_MEMORY_FAILED, "failed to get vbitmap serialize size", KP(vbitmap_));
      } else {
        len += bitmap_size;
      }
    }
  }
  return len;
}

int ObVectorIndexSegment::serialize_meta(char *buf, const int64_t buf_len, int64_t &pos) const
{
  int ret = OB_SUCCESS;
  int64_t len = 0;
  ObVectorIndexSegmentHeader header;
  if (buf_len - pos < ObVectorIndexSegmentHeader::HEAD_LEN) {
    ret = OB_SERIALIZE_ERROR;
    LOG_WARN("no enough buffer", K(ret), K(buf_len), K(pos));
  } else {
    MEMCPY(buf + pos, reinterpret_cast<const char*>(&header), ObVectorIndexSegmentHeader::HEAD_LEN);
    pos += ObVectorIndexSegmentHeader::HEAD_LEN;
  }

  bool has_ibitmap = nullptr != ibitmap_;
  OB_UNIS_ENCODE(has_ibitmap);
  if (has_ibitmap) {
    OB_UNIS_ENCODE(*ibitmap_);
  }
  bool has_vbitmap = nullptr != vbitmap_;
  OB_UNIS_ENCODE(has_vbitmap);
  if (has_vbitmap) {
    OB_UNIS_ENCODE(*vbitmap_);
  }
  return ret;
}

int ObVectorIndexSegment::deserialize_meta(const char *buf, const int64_t data_len, int64_t &pos)
{
  int ret = OB_SUCCESS;
  if (data_len - pos < ObVectorIndexSegmentHeader::HEAD_LEN) {
    ret = OB_DESERIALIZE_ERROR;
    LOG_WARN("no enough data", K(ret), K(data_len), K(pos));
  } else {
    ObVectorIndexSegmentHeader header;
    MEMCPY(reinterpret_cast<char*>(&header), buf + pos, ObVectorIndexSegmentHeader::HEAD_LEN);
    pos += ObVectorIndexSegmentHeader::HEAD_LEN;
    if (! header.is_valid()) {
      ret = OB_DESERIALIZE_ERROR;
      LOG_WARN("segment header is invalid", K(ret), K(data_len), K(pos), K(header));
    }
  }

  bool has_ibitmap = false;
  OB_UNIS_DECODE(has_ibitmap);
  if (has_ibitmap) {
    if (OB_NOT_NULL(ibitmap_)) {
      ret = OB_DESERIALIZE_ERROR;
      LOG_WARN("ibitmap has been created", K(ret), K(data_len), K(pos));
    } else if (OB_ISNULL(ibitmap_ = OB_NEWx(ObVectorIndexRoaringBitMap, allocator_, allocator_, tenant_id_))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
      LOG_WARN("failed to create segment bitmap", K(ret), "size", sizeof(ObVectorIndexRoaringBitMap));
    } else {;
      OB_UNIS_DECODE(*ibitmap_);
      if (OB_NOT_NULL(ibitmap_->insert_bitmap_)) {
        int64_t ii_cnt = roaring64_bitmap_get_cardinality(ibitmap_->insert_bitmap_);
        int64_t ii_min_vid = roaring64_bitmap_minimum(ibitmap_->insert_bitmap_);
        int64_t ii_max_vid = roaring64_bitmap_maximum(ibitmap_->insert_bitmap_);
        LOG_INFO("deserialize ibitmap success", KP(this), KPC(ibitmap_), K(ii_cnt), K(ii_min_vid), K(ii_max_vid));
      } else {
        LOG_INFO("deserialize ibitmap success", KP(this), KPC(ibitmap_));
      }

    }
  }
  bool has_vbitmap = false;
  OB_UNIS_DECODE(has_vbitmap);
  if (has_vbitmap) {
    if (OB_NOT_NULL(vbitmap_)) {
      ret = OB_DESERIALIZE_ERROR;
      LOG_WARN("vbitmap has been created", K(ret), K(data_len), K(pos));
    } else if (OB_ISNULL(vbitmap_ = OB_NEWx(ObVectorIndexRoaringBitMap, allocator_, allocator_, tenant_id_))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
      LOG_WARN("failed to create vbitmap", K(ret), "size", sizeof(ObVectorIndexRoaringBitMap));
    } else {
      OB_UNIS_DECODE(*vbitmap_);
      if (OB_NOT_NULL(vbitmap_->insert_bitmap_)) {
        int64_t vi_cnt = roaring64_bitmap_get_cardinality(vbitmap_->insert_bitmap_);
        int64_t vi_min_vid = roaring64_bitmap_minimum(vbitmap_->insert_bitmap_);
        int64_t vi_max_vid = roaring64_bitmap_maximum(vbitmap_->insert_bitmap_);
        LOG_INFO("deserialize vbitmap success", KP(this), KPC(vbitmap_), K(vi_cnt), K(vi_min_vid), K(vi_max_vid));
      } else {
        LOG_INFO("deserialize vbitmap success", KP(this), KPC(vbitmap_));
      }
    }
  }
  return ret;
}

int ObVectorIndexSegment::serialize(const uint64_t tenant_id, ObHNSWSerializeCallback::CbParam &param)
{
  int ret = OB_SUCCESS;
  ObHNSWSerializeCallback callback;
  ObOStreamBuf::Callback cb = callback;
  ObVectorIndexSerializer index_seri(*param.allocator_);
  int64_t vec_cnt = 0;
  if (OB_FAIL(get_index_number(vec_cnt))) {
    LOG_WARN("failed to get snap index number.", K(ret));
  } else if (OB_FAIL(index_seri.serialize(this, param, cb, tenant_id))) {
    LOG_WARN("serialize index failed.", K(ret));
  } else {
    LOG_INFO("serliaze segment success", K(vec_cnt), KPC(this));
  }
  return ret;
}

int ObVectorIndexSegment::serialize(
    const uint64_t tenant_id,
    ObIAllocator &allocator,
    ObVecIdxSnapshotDataWriteCtx &ctx,
    ObVectorIndexRoaringBitMap *vbitmap,
    transaction::ObTxDesc *tx_desc,
    transaction::ObTxReadSnapshot &snapshot,
    const int64_t lob_inrow_threshold,
    const int64_t timeout,
    ObVectorIndexAlgorithmType &index_type,
    ObVecIndexAsyncTaskCtx* task_ctx)
{
  int ret = OB_SUCCESS;
  ObHNSWSerializeCallback::CbParam param;
  param.vctx_ = &ctx;
  param.allocator_ = &allocator;
  param.tmp_allocator_ = &allocator;
  param.lob_inrow_threshold_ = lob_inrow_threshold;
  param.timeout_ = timeout;
  param.snapshot_ = &snapshot;
  param.tx_desc_ = tx_desc;
  param.need_serde_meta_ = nullptr != ibitmap_;
  param.task_ctx_ = task_ctx;
  vbitmap_ = vbitmap;
  int64_t index_size = 0;
  if (OB_FAIL(get_index_number(index_size))) {
    LOG_WARN("failed to get snap index number.", K(ret));
  } else if (index_size == 0) {
    ret = OB_ERR_UNEXPECTED;
    LOG_INFO("frozen segment is empty", K(ret), K(index_size));
  } else if (OB_FALSE_IT(index_type = get_index_type())) {
  } else if (index_type >= VIAT_MAX) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("get index type invalid.", K(ret), K(index_type));
  } else if (OB_FAIL(serialize(tenant_id, param))) {
    LOG_WARN("serialize index failed.", K(ret));
  }
  vbitmap_ = nullptr;
  return ret;
}


int ObVectorIndexSegment::deserialize(
    ObVectorIndexSegmentHandle &segment_handle, const uint64_t tenant_id, ObPluginVectorIndexAdaptor *adaptor, ObHNSWDeserializeCallback::CbParam &param)
{
  int ret = OB_SUCCESS;
  ObHNSWDeserializeCallback callback(adaptor);
  ObIStreamBuf::Callback cb = callback;
  ObVectorIndexSerializer index_seri(*param.allocator_);
  if (OB_FAIL(index_seri.deserialize(segment_handle, param, cb, tenant_id))) {
    LOG_WARN("serialize index failed.", K(ret));
  } else if (! segment_handle.is_valid()) {
    // for empty snapshot table, segment may be not inited
    // beacuse index type is not sure.....
    LOG_INFO("empty segment data", K(lbt()));
  } else if (OB_FALSE_IT(segment_handle->set_is_base())) {
  } else if (OB_FAIL(segment_handle->immutable_optimize())) {
    LOG_WARN("fail to index immutable_optimize", K(ret));
  } else if (OB_FAIL(segment_handle->get_vid_bound(
      segment_handle->vid_bound_.min_vid_, segment_handle->vid_bound_.max_vid_))) {
    LOG_WARN("get_vid_bound fail", K(ret), K(segment_handle));
  }
  return ret;
}

void ObVectorIndexRoaringBitMap::destroy(ObVectorIndexRoaringBitMap *bitmap)
{
  if (OB_NOT_NULL(bitmap)) {
    ObIAllocator *allocator = bitmap->allocator_;
    if (OB_NOT_NULL(bitmap->insert_bitmap_)) {
      lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(bitmap->tenant_id_, "VIBitmap"));
      roaring::api::roaring64_bitmap_free(bitmap->insert_bitmap_);
      bitmap->insert_bitmap_ = nullptr;
    }
    if (OB_NOT_NULL(bitmap->delete_bitmap_)) {
      lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(bitmap->tenant_id_, "VIBitmap"));
      roaring::api::roaring64_bitmap_free(bitmap->delete_bitmap_);
      bitmap->delete_bitmap_ = nullptr;
    }
    allocator->free(bitmap);
  }
}

int ObVectorIndexRoaringBitMap::init(const bool is_init_ibitmap, const bool is_init_dbitmap)
{
  int ret = OB_SUCCESS;
  if (OB_SUCC(ret) && is_init_ibitmap) {
    lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id_, "VIBitmap"));
    ROARING_TRY_CATCH(insert_bitmap_ = roaring::api::roaring64_bitmap_create());
    if (OB_FAIL(ret)) {
    } else if (OB_ISNULL(insert_bitmap_)) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
      LOG_WARN("failed to create incr insert bitmap", K(ret));
    }
  }
  if (OB_SUCC(ret) && is_init_dbitmap) {
    lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id_, "VIBitmap"));
    ROARING_TRY_CATCH(delete_bitmap_ = roaring::api::roaring64_bitmap_create());
    if (OB_FAIL(ret)) {
    } else if (OB_ISNULL(delete_bitmap_)) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
      LOG_WARN("failed to create incr delete bitmap", K(ret));
    }
  }
  return ret;
}

int64_t ObVectorIndexRoaringBitMap::get_serialize_size() const
{
  int64_t len = get_serialize_size_();
  if (len >= 0) {
    OB_UNIS_ADD_LEN(UNIS_VERSION);
    len += serialization::OB_SERIALIZE_SIZE_NEED_BYTES;
  }
  return len;
}

int64_t ObVectorIndexRoaringBitMap::get_serialize_size_() const
{
  int ret = OB_SUCCESS;
  int64_t len = 0;
  int64_t insert_bitmap_size = 0;
  int64_t delete_bitmap_size = 0;
  if (OB_NOT_NULL(insert_bitmap_)) {
    ROARING_TRY_CATCH(
        insert_bitmap_size = roaring::api::roaring64_bitmap_portable_size_in_bytes(insert_bitmap_));
  }
  if (OB_SUCC(ret)) {
    OB_UNIS_ADD_LEN(insert_bitmap_size);
    len += insert_bitmap_size;
  }
  if (OB_SUCC(ret) && OB_NOT_NULL(delete_bitmap_)) {
    ROARING_TRY_CATCH(
        delete_bitmap_size = roaring::api::roaring64_bitmap_portable_size_in_bytes(delete_bitmap_));
  }
  if (OB_SUCC(ret)) {
    OB_UNIS_ADD_LEN(delete_bitmap_size);
    len += delete_bitmap_size;
  } else {
    len = -1;
    LOG_WARN("failed to get bitmap serialize size", K(ret));
  }
  return len;
}

OB_DEF_SERIALIZE(ObVectorIndexRoaringBitMap)
{
  int ret = OB_SUCCESS;
  int64_t insert_bitmap_size = 0;
  int64_t delete_bitmap_size = 0;
  if (nullptr != insert_bitmap_) {
    ROARING_TRY_CATCH(insert_bitmap_size = roaring::api::roaring64_bitmap_portable_size_in_bytes(insert_bitmap_));
    OB_UNIS_ENCODE(insert_bitmap_size);
    if (OB_SUCC(ret) && insert_bitmap_size > 0) {
      int64_t real_serial_size = 0;
      if (OB_UNLIKELY(pos < 0 || pos > buf_len || insert_bitmap_size > buf_len - pos)) {
        ret = OB_SIZE_OVERFLOW;
        LOG_WARN("buffer is not enough to serialize insert bitmap",
            K(ret), K(buf_len), K(pos), K(insert_bitmap_size));
      } else {
        ROARING_TRY_CATCH(
            real_serial_size = roaring::api::roaring64_bitmap_portable_serialize(insert_bitmap_, buf + pos));
      }
      if (OB_FAIL(ret)) {
      } else if (insert_bitmap_size != real_serial_size) {
        ret = OB_SERIALIZE_ERROR;
        LOG_WARN("serialize size not match", K(ret), K(insert_bitmap_size), K(real_serial_size));
      } else {
        pos += insert_bitmap_size;
      }
    }
  } else {
    insert_bitmap_size = 0;
    OB_UNIS_ENCODE(insert_bitmap_size);
  }
  if (OB_FAIL(ret)) {
  } else if (nullptr != delete_bitmap_) {
    ROARING_TRY_CATCH(delete_bitmap_size = roaring::api::roaring64_bitmap_portable_size_in_bytes(delete_bitmap_));
    OB_UNIS_ENCODE(delete_bitmap_size);
    if (OB_SUCC(ret) && delete_bitmap_size > 0) {
      int64_t real_serial_size = 0;
      if (OB_UNLIKELY(pos < 0 || pos > buf_len || delete_bitmap_size > buf_len - pos)) {
        ret = OB_SIZE_OVERFLOW;
        LOG_WARN("buffer is not enough to serialize delete bitmap",
            K(ret), K(buf_len), K(pos), K(delete_bitmap_size));
      } else {
        ROARING_TRY_CATCH(
            real_serial_size = roaring::api::roaring64_bitmap_portable_serialize(delete_bitmap_, buf + pos));
      }
      if (OB_FAIL(ret)) {
      } else if (delete_bitmap_size != real_serial_size) {
        ret = OB_SERIALIZE_ERROR;
        LOG_WARN("serialize size not match", K(ret), K(delete_bitmap_size), K(real_serial_size));
      } else {
        pos += delete_bitmap_size;
      }
    }
  } else {
    delete_bitmap_size = 0;
    OB_UNIS_ENCODE(delete_bitmap_size);
  }
  return ret;
}

OB_DEF_DESERIALIZE(ObVectorIndexRoaringBitMap)
{
  int ret = OB_SUCCESS;
  int64_t insert_bitmap_size = 0;
  int64_t delete_bitmap_size = 0;
  if (OB_SUCC(ret)) {
    OB_UNIS_DECODE(insert_bitmap_size);
    if (insert_bitmap_size > 0) {
      lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id_, "VIBitmap"));
      ROARING_TRY_CATCH(insert_bitmap_ = roaring::api::roaring64_bitmap_portable_deserialize_safe(buf + pos, data_len - pos));
      if (OB_FAIL(ret)) {
      } else if (OB_ISNULL(insert_bitmap_)) {
        ret = OB_DESERIALIZE_ERROR;
        LOG_WARN("failed to deserialize the bitmap", K(ret));
      } else if (!roaring::api::roaring64_bitmap_internal_validate(insert_bitmap_, NULL)) {
        ret = OB_INVALID_DATA;
        LOG_WARN("bitmap internal consistency checks failed", K(ret));
      } else {
        pos += insert_bitmap_size;
      }
    }
  }

  if (OB_SUCC(ret)) {
    OB_UNIS_DECODE(delete_bitmap_size);
    if (delete_bitmap_size > 0) {
      lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id_, "VIBitmap"));
      ROARING_TRY_CATCH(delete_bitmap_ = roaring::api::roaring64_bitmap_portable_deserialize_safe(buf + pos, data_len - pos));
      if (OB_FAIL(ret)) {
      } else if (OB_ISNULL(delete_bitmap_)) {
        ret = OB_DESERIALIZE_ERROR;
        LOG_WARN("failed to deserialize the bitmap", K(ret));
      } else if (!roaring::api::roaring64_bitmap_internal_validate(delete_bitmap_, NULL)) {
        ret = OB_INVALID_DATA;
        LOG_WARN("bitmap internal consistency checks failed", K(ret));
      } else {
        pos += delete_bitmap_size;
      }
    }
  }
  return ret;
}

void ObVecIdxActiveData::free_memdata_resource(ObIAllocator *allocator, const uint64_t tenant_id)
{
  LOG_INFO("free active memdata", KPC(this), K(lbt())); // remove later
  segment_handle_.reset();
  is_init_ = false;
}

ObVecIdxActiveData::~ObVecIdxActiveData()
{
  const int64_t instacnce_cnt = ATOMIC_SAF(&instacnce_cnt_, 1);
  FLOG_INFO("destruct ObVecIdxActiveData", K(instacnce_cnt), KP(this));
}

int ObVectorIndexSegmentWriteGuard::prepare_write(ObVecIdxActiveDataHandle& incr_data)
{
  int ret = OB_SUCCESS;
  // need read lock to aviod incr_data_->segment_handle that may be modified by freeze
  TCRLockGuard lock_guard(incr_data->mem_data_rwlock_);
  segment_handle_ = incr_data->segment_handle_;
  segment_handle_->inc_write_ref();
  return ret;
}

void ObVecIdxVBitmapData::free_memdata_resource(ObIAllocator *allocator, const uint64_t tenant_id)
{
  LOG_INFO("free vbitmap memdata", KPC(this), K(lbt()));
  ObVectorIndexRoaringBitMap::destroy(bitmap_);
  is_init_ = false;
}

ObVecIdxVBitmapData::~ObVecIdxVBitmapData()
{
  const int64_t instacnce_cnt = ATOMIC_SAF(&instacnce_cnt_, 1);
  FLOG_INFO("destruct ObVecIdxVBitmapData", K(instacnce_cnt), KP(this));
}

void ObVectorIndexSegmentBuilder::free(ObIAllocator &allocator)
{
  LOG_INFO("free segment builder", KPC(this), K(lbt()));
  segment_handle_.reset();
  free_vec_buf_data(allocator);
  ObVectorIndexRoaringBitMap::destroy(ibitmap_);
  ibitmap_ = nullptr;
  ObVectorIndexRoaringBitMap::destroy(vbitmap_);
  vbitmap_ = nullptr;

  seg_type_ = ObVectorIndexSegmentType::INVALID;
  vid_bound_.reset();
  total_cnt_ = 0;
  add_cnt_ = 0;
  skip_cnt_ = 0;
  has_build_ = false;
  need_vid_check_ = false;
  build_finished_ = false;
  is_inited_ = false;
  for (int64_t i = 0; i < merge_source_seg_handles_.count(); ++i) {
    merge_source_seg_handles_.at(i).reset();
  }
  merge_source_seg_handles_.reset();
}

ObVectorIndexSegmentBuilder::~ObVectorIndexSegmentBuilder()
{
  const int64_t instacnce_cnt = ATOMIC_SAF(&instacnce_cnt_, 1);
  FLOG_INFO("destruct ObVectorIndexSegmentBuilder", K(instacnce_cnt), KP(this), K(lbt()));
}

void ObVectorIndexSegmentBuilder::free_vec_buf_data(ObIAllocator &allocator)
{
  TCWLockGuard lock_guard(mem_data_rwlock_);
  free_vec_buf_data_nolock(allocator);
}

void ObVectorIndexSegmentBuilder::free_vec_buf_data_nolock(ObIAllocator &allocator)
{
  LOG_INFO("free vec buf data", KPC(this), K(lbt()));
  if (OB_NOT_NULL(vid_array_)) {
    vid_array_->~ObVecIdxVidArray();
    allocator.free(vid_array_);
    vid_array_ = nullptr;
    DEBUG_SYNC(VECTOR_INDEX_BUILDER_FREE_AFTER_VID);
  }
  if (OB_NOT_NULL(vec_array_)) {
    vec_array_->~ObVecIdxVecArray();
    allocator.free(vec_array_);
    vec_array_ = nullptr;
  }
  if (OB_NOT_NULL(extra_info_buf_)) {
    extra_info_buf_->~ObVecExtraInfoBuffer();
    allocator.free(extra_info_buf_);
    extra_info_buf_ = nullptr;
  }
  // for sparse vector (ipivf_sq)
  if (OB_NOT_NULL(lens_array_)) {
    lens_array_->~ObArray();
    allocator.free(lens_array_);
    lens_array_ = nullptr;
  }
  if (OB_NOT_NULL(dims_array_)) {
    dims_array_->~ObArray();
    allocator.free(dims_array_);
    dims_array_ = nullptr;
  }
  if (OB_NOT_NULL(vals_array_)) {
    vals_array_->~ObArray();
    allocator.free(vals_array_);
    vals_array_ = nullptr;
  }
}

int ObVectorIndexSegmentBuilder::init_vec_buffer(
    const uint64_t tenant_id, ObIAllocator &allocator, const bool is_sparse_vector)
{
  int ret = OB_SUCCESS;
  DEBUG_SYNC(VECTOR_INDEX_BUILDER_INIT_BEFORE_LOCK);
  if (!ATOMIC_LOAD(&has_build_) && OB_ISNULL(ATOMIC_LOAD(&(vid_array_)))) {
    TCWLockGuard lock_guard(mem_data_rwlock_);
    if (ATOMIC_LOAD(&has_build_) || OB_NOT_NULL(ATOMIC_LOAD(&(vid_array_)))) {
      // do nothing
    } else if (OB_ISNULL(vid_array_ = OB_NEWx(ObVecIdxVidArray, &allocator))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
      LOG_WARN("allocate memory for vid array fail", K(ret));
    } else if (OB_ISNULL(extra_info_buf_ = OB_NEWx(ObVecExtraInfoBuffer, &allocator))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
      LOG_WARN("allocate memory for vector array fail", K(ret));
    } else if (OB_FALSE_IT(vid_array_->set_attr(ObMemAttr(tenant_id, "VecIdxBuf")))) {
    } else if (is_sparse_vector) {
      // for sparse vector (ipivf_sq)
      if (OB_ISNULL(lens_array_ = OB_NEWx(ObVecIdxLensArray, &allocator))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
        LOG_WARN("allocate memory for lens array fail", K(ret));
      } else if (OB_ISNULL(dims_array_ = OB_NEWx(ObVecIdxDimsArray, &allocator))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
        LOG_WARN("allocate memory for dims array fail", K(ret));
      } else if (OB_ISNULL(vals_array_ = OB_NEWx(ObVecIdxValsArray, &allocator))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
        LOG_WARN("allocate memory for vals array fail", K(ret));
      } else {
        lens_array_->set_attr(ObMemAttr(tenant_id, "VecIdxIPIVFSQ"));
        dims_array_->set_attr(ObMemAttr(tenant_id, "VecIdxIPIVFSQ"));
        vals_array_->set_attr(ObMemAttr(tenant_id, "VecIdxIPIVFSQ"));
      }
    } else if (OB_ISNULL(vec_array_ = OB_NEWx(ObVecIdxVecArray, &allocator))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
      LOG_WARN("allocate memory for vector array fail", K(ret));
    } else {
      vec_array_->set_attr(ObMemAttr(tenant_id, "VecIdxBuf"));
      DEBUG_SYNC(VECTOR_INDEX_BUILDER_INIT_AFTER_ALLOC);
    }
    if (OB_FAIL(ret)) {
      free_vec_buf_data_nolock(allocator);
    }
  }
  return ret;
}

int ObVectorIndexSegmentBuilder::add_to_buffer(float* vectors, int64_t* vids, int dim, char *extra_info_buf, int num, const int64_t &extra_info_actual_size)
{
  int ret = OB_SUCCESS;
  bool has_skip_vid = false;
  // vid_array_ may be released by other thread.
  if (OB_ISNULL(vid_array_) || OB_ISNULL(vec_array_) || (OB_NOT_NULL(extra_info_buf) && OB_ISNULL(extra_info_buf_))) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("get null array pointer", K(ret), KP(this), K(vid_array_), K(vec_array_), K(extra_info_buf_));
  } else {
    int64_t skip_cnt = 0;
    for (int i = 0; i < num && OB_SUCC(ret); ++i) {
      bool has_skip_vid = false;
      const int64_t vid = vids[i];
      if (OB_FAIL(check_vid_range(vid, has_skip_vid))) {
        LOG_WARN("check vid range fail", K(ret), KP(vids), K(num));
      } else if (has_skip_vid) {
        ++skip_cnt;
      } else {
        if (OB_FAIL(vid_array_->push_back(vids[i]))) {
          LOG_WARN("failed to push back into vid array", K(ret));
        }
        for (int j = 0; OB_SUCC(ret) && j < dim; j++) {
          if (OB_FAIL(vec_array_->push_back(vectors[i * dim + j]))) {
            LOG_WARN("failed to push back into vector array", K(ret));
          }
        }
        if (OB_SUCC(ret) && OB_NOT_NULL(extra_info_buf)) {
          if (OB_FAIL(extra_info_buf_->append(extra_info_buf + i * extra_info_actual_size, extra_info_actual_size))) {
            LOG_WARN("failed to append extra info buf", K(ret));
          }
        }
        if (OB_SUCC(ret) && OB_NOT_NULL(ibitmap_) && OB_NOT_NULL(ibitmap_->insert_bitmap_)) {
          lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(ibitmap_->tenant_id_, "VIBitmap"));
          // no need lock beacuse caller add
          ROARING_TRY_CATCH(roaring::api::roaring64_bitmap_add(ibitmap_->insert_bitmap_, vid));
        }
      }
    }
    LOG_INFO("HgraphIndex add into cache array success", K(ret), K(dim), K(num), K(vids[0]), K(vids[num - 1]), K(vid_array_->count()), K(skip_cnt));
  }
  return ret;
}

int ObVectorIndexSegmentBuilder::add_to_buffer(uint32_t *lens, uint32_t *dims, float *vals, int64_t* vids, char *extra_info_buf, int num, const int64_t &extra_info_actual_size)
{
  int ret = OB_SUCCESS;
  bool has_skip_vid = false;
  // vid_array_ may be released by other thread.
  if (OB_ISNULL(vid_array_) || OB_ISNULL(lens_array_) ||
      OB_ISNULL(dims_array_) || OB_ISNULL(vals_array_) ||
      (OB_NOT_NULL(extra_info_buf) && OB_ISNULL(extra_info_buf_))) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("get null array pointer for sparse vector", K(ret), KP(vid_array_),
      KP(lens_array_), KP(dims_array_), KP(vals_array_), KP(extra_info_buf), KP(extra_info_buf_));
  } else {
    int64_t skip_cnt = 0;
    uint32_t total_length = 0;
    for (int i = 0; i < num && OB_SUCC(ret); ++i) {
      bool has_skip_vid = false;
      const int64_t vid = vids[i];
      if (OB_FAIL(check_vid_range(vid, has_skip_vid))) {
        LOG_WARN("check vid range fail", K(ret), KP(vids), K(num));
      } else if (has_skip_vid) {
        ++skip_cnt;
        if (OB_NOT_NULL(lens)) {
          total_length += lens[i];
        }
      } else {
        if (OB_FAIL(vid_array_->push_back(vids[i]))) {
          LOG_WARN("failed to push back into vid array", K(ret));
        }
        // for sparse vector (ipivf_sq)
        if (OB_SUCC(ret) && OB_NOT_NULL(lens) && OB_NOT_NULL(dims) && OB_NOT_NULL(vals)) {
          if (OB_FAIL(lens_array_->push_back(lens[i]))) {
            LOG_WARN("failed to push back into lens array", K(ret));
          }
          for (int j = 0; OB_SUCC(ret) && j < lens[i]; j++) {
            if (OB_FAIL(dims_array_->push_back(dims[total_length + j]))) {
              LOG_WARN("failed to push back into dims array", K(ret));
            } else if (OB_FAIL(vals_array_->push_back(vals[total_length + j]))) {
              LOG_WARN("failed to push back into vals array", K(ret));
            }
          }
          if (OB_SUCC(ret)) {
            total_length += lens[i];
          }
        }
        if (OB_SUCC(ret) && OB_NOT_NULL(extra_info_buf)) {
          if (OB_FAIL(extra_info_buf_->append(extra_info_buf + i * extra_info_actual_size, extra_info_actual_size))) {
            LOG_WARN("failed to append extra info buf", K(ret));
          }
        }
        if (OB_SUCC(ret) && OB_NOT_NULL(ibitmap_) && OB_NOT_NULL(ibitmap_->insert_bitmap_)) {
          lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(ibitmap_->tenant_id_, "VIBitmap"));
          // no need lock beacuse caller add
          ROARING_TRY_CATCH(roaring::api::roaring64_bitmap_add(ibitmap_->insert_bitmap_, vid));
        }
      }
    }
    LOG_INFO("SindiIndex add into cache array success", K(ret), K(num), K(vids[0]), K(vids[num - 1]), K(vid_array_->count()), K(skip_cnt), K(total_length));
  }
  return ret;
}

int ObVectorIndexSegmentBuilder::create_and_build(
    const uint64_t tenant_id,
    ObIAllocator &allocator,
    const ObVectorIndexParam &param,
    ObPluginVectorIndexAdaptor* adaptor)
{
  int ret = OB_SUCCESS;
  lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id, "VIndexVsagADP"));
  lib::ObLightBacktraceGuard light_backtrace_guard(false);
  if (OB_FAIL(ObVectorIndexSegment::create(segment_handle_,
      tenant_id,
      allocator,
      param,
      param.type_,
      param.m_,
      adaptor))) {
    LOG_WARN("create segment fail", K(ret));
  } else if (OB_FAIL(segment_handle_->build_index(
      vec_array_->get_data(),
      vid_array_->get_data(),
      param.dim_,
      vid_array_->count(),
      extra_info_buf_->ptr()))) {
    LOG_WARN("failed to build vsag index.", K(ret));
  } else {
    LOG_INFO("HgraphIndex build success", K(ret), K(param.dim_), K(vid_array_->count()));
  }
  return ret;
}

int ObVectorIndexSegmentBuilder::create_and_add(
    const uint64_t tenant_id,
    ObIAllocator &allocator,
    const ObVectorIndexParam &param,
    const ObVectorIndexAlgorithmType build_type,
    const int max_degree,
    ObPluginVectorIndexAdaptor* adaptor)
{
  int ret = OB_SUCCESS;
  lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id, "VIndexVsagADP"));
  lib::ObLightBacktraceGuard light_backtrace_guard(false);
  if (OB_FAIL(ObVectorIndexSegment::create(segment_handle_,
      tenant_id,
      allocator,
      param,
      build_type,
      max_degree,
      adaptor))) {
    LOG_WARN("create segment fail", K(ret), K(param));
  } else if (OB_FAIL(segment_handle_->add_index(
      vec_array_->get_data(),
      vid_array_->get_data(),
      param.dim_,
      extra_info_buf_->ptr(),
      vid_array_->count()))) {
    LOG_WARN("failed to add vsag index.", K(ret), KPC(this));
  } else {
    LOG_INFO("HNSW build index success", K(ret), K(param.dim_), K(vid_array_->count()));
  }
  free_vec_buf_data(allocator);
  return ret;
}

int ObVectorIndexSegmentBuilder::build_if_need(
    const uint64_t tenant_id,
    ObIAllocator &allocator,
    const ObVectorIndexParam &param,
    ObPluginVectorIndexAdaptor* adaptor)
{
  int ret = OB_SUCCESS;
  if (need_build()) {
    if (adaptor->is_sparse_vector_index_type()) {
      if (OB_FAIL(create_and_build_sparse_index_from_arrays(
          tenant_id,
          allocator,
          param,
          adaptor))) {
        LOG_WARN("create segment fail", K(ret));
      }
    } else if (OB_FAIL(create_and_build(
        tenant_id,
        allocator,
        param,
        adaptor))) {
      LOG_WARN("create segment fail", K(ret));
    }
    if (OB_SUCC(ret)) {
      TCWLockGuard lock_guard(mem_data_rwlock_);
      free_vec_buf_data_nolock(allocator);
      ATOMIC_STORE(&has_build_, true);
    }
  }
  return ret;
}

int ObVectorIndexSegmentBuilder::create_and_build_sparse_index_from_arrays(
    const uint64_t tenant_id,
    ObIAllocator &allocator,
    const ObVectorIndexParam &param,
    ObPluginVectorIndexAdaptor* adaptor)
{
  int ret = OB_SUCCESS;
  ObVecIdxVidArray *vid_array = vid_array_;
  ObVecExtraInfoBuffer *extra_info_buf = extra_info_buf_;
  ObVecIdxLensArray *lens_array = lens_array_;
  ObVecIdxDimsArray *dims_array = dims_array_;
  ObVecIdxValsArray *vals_array = vals_array_;
  lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id, "VIndexVsagADP"));
  lib::ObLightBacktraceGuard light_backtrace_guard(false);
  if (OB_FAIL(ObVectorIndexSegment::create(segment_handle_,
      tenant_id,
      allocator,
      param,
      param.type_,
      param.m_,
      adaptor))) {
    LOG_WARN("create segment fail", K(ret));
  } else if (OB_FAIL(segment_handle_->build_index(
      lens_array->get_data(),
      dims_array->get_data(),
      vals_array->get_data(),
      vid_array->get_data(),
      vid_array->count(),
      extra_info_buf->ptr()))) {
  } else {
    LOG_INFO("IPIVF Index build success", K(ret), K(vid_array_->count()));
  }
  return ret;
}

int ObVectorIndexSegmentBuilder::create_and_add_sparse_index_from_arrays(
    const uint64_t tenant_id,
    ObIAllocator &allocator,
    const ObVectorIndexParam &param,
    const ObVectorIndexAlgorithmType build_type,
    ObPluginVectorIndexAdaptor* adaptor)
{
  int ret = OB_SUCCESS;
  ObVecIdxVidArray *vid_array = vid_array_;
  ObVecIdxLensArray *lens_array = lens_array_;
  ObVecIdxDimsArray *dims_array = dims_array_;
  ObVecIdxValsArray *vals_array = vals_array_;
  ObVecExtraInfoBuffer *extra_info_buf = extra_info_buf_;
  lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id, "VIndexVsagADP"));
  lib::ObLightBacktraceGuard light_backtrace_guard(false);
  if (OB_FAIL(ObVectorIndexSegment::create(
      segment_handle_,
      tenant_id,
      allocator,
      param,
      build_type,
      param.m_,
      adaptor))) {
    LOG_WARN("failed to create sparse vsag index.", K(ret));
  } else if (OB_FAIL(segment_handle_->add_index(
      lens_array->get_data(),
      dims_array->get_data(),
      vals_array->get_data(),
      vid_array->get_data(),
      vid_array->count(),
      extra_info_buf->ptr()))) {
    LOG_WARN("failed to add sparse vsag index.", K(ret));
  } else {
    LOG_INFO("IPIVF build index success", K(ret), K(vid_array_->count()));
  }
  free_vec_buf_data(allocator);
  return ret;
}

int ObVectorIndexSegmentBuilder::serialize(const uint64_t tenant_id, ObHNSWSerializeCallback::CbParam &param)
{
  int ret = OB_SUCCESS;
  if (nullptr != vbitmap_) {
    if (nullptr == ibitmap_) {
      ret = OB_ERR_UNEXPECTED;
      LOG_WARN("ibitmap is not null", K(ret));
    } else {
      segment_handle_->ibitmap_ = ibitmap_;
      segment_handle_->vbitmap_ = vbitmap_;
      param.need_serde_meta_ = true;
    }
  }
  if (OB_SUCC(ret) && OB_FAIL(segment_handle_->serialize(tenant_id, param))) {
    LOG_WARN("serialize segment fail", K(ret));
  }
  if (OB_SUCC(ret)) {
    ibitmap_ = nullptr;
    vbitmap_ = nullptr;

    int64_t ibitmap_insert = 0;
    int64_t ibitmap_delete = 0;
    int64_t vbitmap_insert = 0;
    int64_t vbitmap_delete = 0;
    int64_t ibitmap_insert_min_vid = 0;
    int64_t ibitmap_insert_max_vid = 0;
    int64_t ibitmap_delete_min_vid = 0;
    int64_t ibitmap_delete_max_vid = 0;
    int64_t vbitmap_insert_min_vid = 0;
    int64_t vbitmap_insert_max_vid = 0;
    int64_t vbitmap_delete_min_vid = 0;
    int64_t vbitmap_delete_max_vid = 0;
    if (OB_NOT_NULL(segment_handle_->ibitmap_) && OB_NOT_NULL(segment_handle_->ibitmap_->insert_bitmap_)) {
      ibitmap_insert = roaring64_bitmap_get_cardinality(segment_handle_->ibitmap_->insert_bitmap_);
      ibitmap_insert_min_vid = roaring64_bitmap_minimum(segment_handle_->ibitmap_->insert_bitmap_);
      ibitmap_insert_max_vid = roaring64_bitmap_maximum(segment_handle_->ibitmap_->insert_bitmap_);
    }
    if (OB_NOT_NULL(segment_handle_->ibitmap_) &&OB_NOT_NULL(segment_handle_->ibitmap_->delete_bitmap_)) {
      ibitmap_delete = roaring64_bitmap_get_cardinality(segment_handle_->ibitmap_->delete_bitmap_);
      ibitmap_delete_min_vid = roaring64_bitmap_minimum(segment_handle_->ibitmap_->delete_bitmap_);
      ibitmap_delete_max_vid = roaring64_bitmap_maximum(segment_handle_->ibitmap_->delete_bitmap_);
    }
    if (OB_NOT_NULL(segment_handle_->vbitmap_) && OB_NOT_NULL(segment_handle_->vbitmap_->insert_bitmap_)) {
      vbitmap_insert = roaring64_bitmap_get_cardinality(segment_handle_->vbitmap_->insert_bitmap_);
      vbitmap_insert_min_vid = roaring64_bitmap_minimum(segment_handle_->vbitmap_->insert_bitmap_);
      vbitmap_insert_max_vid = roaring64_bitmap_maximum(segment_handle_->vbitmap_->insert_bitmap_);
    }
    if (OB_NOT_NULL(segment_handle_->vbitmap_) && OB_NOT_NULL(segment_handle_->vbitmap_->delete_bitmap_)) {
      vbitmap_delete = roaring64_bitmap_get_cardinality(segment_handle_->vbitmap_->delete_bitmap_);
      vbitmap_delete_min_vid = roaring64_bitmap_minimum(segment_handle_->vbitmap_->delete_bitmap_);
      vbitmap_delete_max_vid = roaring64_bitmap_maximum(segment_handle_->vbitmap_->delete_bitmap_);
    }
    LOG_INFO("serialize segment success", K(ret),
      K(ibitmap_insert), K(ibitmap_insert_min_vid), K(ibitmap_insert_max_vid),
      K(ibitmap_delete), K(ibitmap_delete_min_vid), K(ibitmap_delete_max_vid),
      K(vbitmap_insert), K(vbitmap_insert_min_vid), K(vbitmap_insert_max_vid),
      K(vbitmap_delete), K(vbitmap_delete_min_vid), K(vbitmap_delete_max_vid),
      KPC(this));
  } else {
    segment_handle_->ibitmap_ = nullptr;
    segment_handle_->vbitmap_ = nullptr;
  }
  return ret;
}

int ObVectorIndexSegmentBuilder::check_vid_range(const int64_t vid, bool &has_skip_vid)
{
  int ret = OB_SUCCESS;
  has_skip_vid = false;
  ++total_cnt_;
  if (! need_vid_check_) { // skip check
    ++add_cnt_;
  } else if (! vid_bound_.is_valid()) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("vid bound is invalid", K(vid_bound_));
  } else {
    const bool in_vid_bound = vid >= vid_bound_.min_vid_ && vid <= vid_bound_.max_vid_;
    // const bool in_ii_bitmap = roaring::api::roaring64_bitmap_contains(ibitmap_->insert_bitmap_, vid);
    // const bool in_vi_bitmap = roaring::api::roaring64_bitmap_contains(vbitmap_->insert_bitmap_, vid);
    // const bool in_vd_bitmap = roaring::api::roaring64_bitmap_contains(vbitmap_->delete_bitmap_, vid);
    if (! in_vid_bound) {
      has_skip_vid = true;
      ++skip_cnt_;
    } else {
      if (merge_source_seg_handles_.count() > 0) {
        bool any_exist = false;
        for (int64_t i = 0; OB_SUCC(ret) && !any_exist && i < merge_source_seg_handles_.count(); ++i) {
          const ObVectorIndexSegmentHandle &handle = merge_source_seg_handles_.at(i);
          int64_t seg_min_vid = INT64_MAX;
          int64_t seg_max_vid = 0;
          bool exist = false;
          if (! handle.is_valid() || ! handle->is_inited()) {
            ret = OB_ERR_UNEXPECTED;
            LOG_WARN("merge source seg handle is invalid", K(ret), K(i), K(handle));
          } else if (OB_FAIL(handle->get_vid_bound(seg_min_vid, seg_max_vid))) {
            LOG_WARN("merge source get_vid_bound failed", K(ret), K(vid), K(i), K(handle));
          } else if (vid < seg_min_vid || vid > seg_max_vid) {
            // vid is out of this segment's index range, try next source segment
          } else if (OB_FAIL(handle->check_id_exist(vid, exist))) {
            LOG_WARN("merge source check_id_exist failed", K(ret), K(vid), K(i), K(handle));
          } else if (exist) {
            any_exist = true;
          }
        }
        if (OB_SUCC(ret)) {
          if (! any_exist) {
            has_skip_vid = true;
            ++skip_cnt_;
          } else {
            ++add_cnt_;
          }
        }
      } else {
        ++add_cnt_;
      }
    }
  }
  return ret;
}

int ObVectorIndexSegmentBuilder::add_index(float* vecs, int64_t* ids, int dim, char *extra_info, int size, int64_t extra_info_actual_size)
{
  int ret = OB_SUCCESS;
  char *curr_extra_info = nullptr;
  for (int i = 0; i < size && OB_SUCC(ret); ++i) {
    bool has_skip_vid = false;
    const int64_t vid = ids[i];
    if (OB_FAIL(check_vid_range(vid, has_skip_vid))) {
      LOG_WARN("check vid range fail", K(ret), KP(ids), K(size));
    } else if (has_skip_vid) {
    } else {
      curr_extra_info = (OB_NOT_NULL(extra_info) && extra_info_actual_size > 0)
                        ? (extra_info + i * extra_info_actual_size) : extra_info;
      if (OB_FAIL(segment_handle_->add_index(vecs + i * dim, ids + i, dim, curr_extra_info, 1))) {
        LOG_WARN("failed to add index.", K(ret), K(dim), K(size));
      } else if (OB_NOT_NULL(ibitmap_) && OB_NOT_NULL(ibitmap_->insert_bitmap_)) {
        lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(ibitmap_->tenant_id_, "VIBitmap"));
        TCWLockGuard lock_guard(ibitmap_->rwlock_);
        ROARING_TRY_CATCH(roaring::api::roaring64_bitmap_add(ibitmap_->insert_bitmap_, vid));
      }
    }
  }
  return ret;
}

int ObVectorIndexSegmentBuilder::add_index(uint32_t *lens, uint32_t *dims, float *vals, int64_t *ids, int size, char *extra_infos, int64_t extra_info_actual_size)
{
  int ret = OB_SUCCESS;
  uint32_t curr_offset = 0;
  char *curr_extra_infos = nullptr;
  for (int i = 0; i < size && OB_SUCC(ret); ++i) {
    bool has_skip_vid = false;
    const int64_t vid = ids[i];
    if (OB_FAIL(check_vid_range(vid, has_skip_vid))) {
      LOG_WARN("check vid range fail", K(ret), KP(ids), K(size));
    } else if (has_skip_vid) {
      curr_offset += lens[i];
    } else {
      curr_extra_infos = (OB_NOT_NULL(extra_infos) && extra_info_actual_size > 0)
                         ? (extra_infos + i * extra_info_actual_size) : extra_infos;
      if (OB_FAIL(segment_handle_->add_index(lens + i, dims + curr_offset, vals + curr_offset, ids + i, 1, curr_extra_infos))) {
        LOG_WARN("failed to add index.", K(ret), K(size));
      } else if (OB_NOT_NULL(ibitmap_) && OB_NOT_NULL(ibitmap_->insert_bitmap_)) {
        lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(ibitmap_->tenant_id_, "VIBitmap"));
        TCWLockGuard lock_guard(ibitmap_->rwlock_);
        ROARING_TRY_CATCH(roaring::api::roaring64_bitmap_add(ibitmap_->insert_bitmap_, vid));
      }
      curr_offset += lens[i];
    }
  }
  return ret;
}

void ObVecIdxSnapshotData::free_memdata_resource(ObIAllocator *allocator, const uint64_t tenant_id)
{
  LOG_INFO("free snap memdata", KPC(this), K(allocator), K(lbt()));
  if (OB_NOT_NULL(builder_)) {
    builder_->free(*allocator);
    builder_->~ObVectorIndexSegmentBuilder();
    allocator->free(builder_);
    builder_ = nullptr;
  }
  meta_.release();
  is_init_ = false;
}

void ObVecIdxSnapshotData::free_memdata_resource_with_lock(ObIAllocator *allocator, const uint64_t tenant_id) {
  TCWLockGuard lock_guard(mem_data_rwlock_);
  free_memdata_resource(allocator, tenant_id);
}

ObVecIdxSnapshotData::~ObVecIdxSnapshotData()
{
  const int64_t instacnce_cnt = ATOMIC_SAF(&instacnce_cnt_, 1);
  FLOG_INFO("destruct ObVecIdxSnapshotData", K(instacnce_cnt), KP(this));
}

int ObVecIdxSnapshotData::free_segment_memory()
{
  int ret = OB_SUCCESS;
  LOG_INFO("free segment memory", KPC(this), K(lbt()));
  for (int64_t i = 0; i < meta_.incrs_.count(); ++i) {
    ObVectorIndexSegmentMeta &seg_meta = meta_.incrs_.at(i);
    seg_meta.segment_handle_.reset();
  }
  for (int64_t i = 0; i < meta_.bases_.count(); ++i) {
    ObVectorIndexSegmentMeta &seg_meta = meta_.bases_.at(i);
    seg_meta.segment_handle_.reset();
  }
  has_complete_ = false;
  return ret;
}

int ObVecIdxSnapshotData::get_snap_index_row_cnt(int64_t &count) const
{
  int ret = OB_SUCCESS;
  count = 0;
  for (int64_t i = 0; OB_SUCC(ret) && i < meta_.incrs_.count(); ++i) {
    const ObVectorIndexSegmentMeta &seg_meta = meta_.incrs_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    int64_t seg_vec_cnt = 0;
    if (! segment_handle.is_valid()) { // skip
    } else if (OB_FAIL(segment_handle->get_index_number(seg_vec_cnt))) {
      LOG_WARN("cal_distance_by_id fail", K(ret), K(i), K(seg_meta));
    } else {
      LOG_DEBUG("segment vector count", K(seg_vec_cnt), K(count));
      count += seg_vec_cnt;
    }
  }
  for (int64_t i = 0; OB_SUCC(ret) && i < meta_.bases_.count(); ++i) {
    const ObVectorIndexSegmentMeta &seg_meta = meta_.bases_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    int64_t seg_vec_cnt = 0;
    if (! segment_handle.is_valid()) { // skip
    } else if (OB_FAIL(segment_handle->get_index_number(seg_vec_cnt))) {
      LOG_WARN("cal_distance_by_id fail", K(ret), K(i), K(seg_meta));
    } else {
      LOG_DEBUG("segment vector count", K(seg_vec_cnt), K(count));
      count += seg_vec_cnt;
    }
  }
  return ret;
}

int64_t ObVecIdxSnapshotData::get_snap_mem_used() const
{
  int64_t hold = 0;
  for (int64_t i = 0; i < meta_.incrs_.count(); ++i) {
    const ObVectorIndexSegmentMeta &seg_meta = meta_.incrs_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    if (segment_handle.is_valid()) {
      hold += segment_handle->get_mem_used();
    }
  }
  for (int64_t i = 0; i < meta_.bases_.count(); ++i) {
    const ObVectorIndexSegmentMeta &seg_meta = meta_.bases_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    if (segment_handle.is_valid()) {
      hold += segment_handle->get_mem_used();
    }
  }
  return hold;
}

int64_t ObVecIdxSnapshotData::get_snap_mem_hold() const
{
  int64_t hold = 0;
  for (int64_t i = 0; i < meta_.incrs_.count(); ++i) {
    const ObVectorIndexSegmentMeta &seg_meta = meta_.incrs_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    if (segment_handle.is_valid()) {
      hold += segment_handle->get_mem_hold();
    }
  }
  for (int64_t i = 0; i < meta_.bases_.count(); ++i) {
    const ObVectorIndexSegmentMeta &seg_meta = meta_.bases_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    if (segment_handle.is_valid()) {
      hold += segment_handle->get_mem_hold();
    }
  }
  return hold;
}

bool ObVecIdxSnapshotData::check_incr_mem_over_percentage(const int64_t incr_memory_percentage) const
{
  bool is_over_percentage = false;
  int64_t incr_hold = 0;
  int64_t base_hold = 0;
  for (int64_t i = 0; i < meta_.incrs_.count(); ++i) {
    const ObVectorIndexSegmentMeta &seg_meta = meta_.incrs_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    if (segment_handle.is_valid()) {
      incr_hold += segment_handle->get_mem_used();
    }
  }
  for (int64_t i = 0; i < meta_.bases_.count(); ++i) {
    const ObVectorIndexSegmentMeta &seg_meta = meta_.bases_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    if (segment_handle.is_valid()) {
      base_hold += segment_handle->get_mem_used();
    }
  }
  return base_hold > 0 && incr_memory_percentage > 0 && incr_hold * 100 > incr_memory_percentage * (incr_hold + base_hold);
}

bool ObVecIdxSnapshotData::check_incr_can_merge_base() const
{
  bool can_merge = false;
  if (meta_.incrs_.count() == 1) {
    const ObVectorIndexSegmentMeta &seg_meta = meta_.incrs_.at(0);
    const ObVectorIndexSegmentHandle &handle = seg_meta.segment_handle_;
    if (! handle.is_valid()) {
      LOG_INFO("segment handle is not load, so can not merge", KP(this), K(seg_meta));
    } else {
      uint64_t diff_cnt = 0;
      const bool has_vbitmap = (OB_NOT_NULL(handle->vbitmap_) && OB_NOT_NULL(handle->vbitmap_->insert_bitmap_));
      const bool has_ibitmap = (OB_NOT_NULL(handle->ibitmap_) && OB_NOT_NULL(handle->ibitmap_->insert_bitmap_));
      roaring::api::roaring64_bitmap_t *vbitmap = nullptr;
      roaring::api::roaring64_bitmap_t *ibitmap = nullptr;
      if (has_vbitmap && has_ibitmap) {
        vbitmap = handle->vbitmap_->insert_bitmap_;
        ibitmap = handle->ibitmap_->insert_bitmap_;
        diff_cnt = roaring64_bitmap_xor_cardinality(ibitmap, vbitmap);
      } else if (has_vbitmap) {
        vbitmap = handle->vbitmap_->insert_bitmap_;
        diff_cnt = roaring64_bitmap_get_cardinality(vbitmap);
      } else if (has_ibitmap) {
        ibitmap = handle->ibitmap_->insert_bitmap_;
        diff_cnt = roaring64_bitmap_get_cardinality(ibitmap);
      }
      if (0 == diff_cnt) {
        can_merge = true;
        LOG_INFO("diff is empty, merge from base", KP(this), K(diff_cnt));
      } else {
        LOG_INFO("diff is not empty, need to wait", KP(this), K(diff_cnt));
      }
    }
  }
  return can_merge;
}

ObVectorIndexAlgorithmType ObVecIdxSnapshotData::get_snap_index_type() const
{
  ObVectorIndexAlgorithmType index_type = VIAT_MAX;
  if (meta_.bases_.count() > 0) {
    const ObVectorIndexSegmentHandle segment_handle = meta_.bases_.at(0).segment_handle_;
    if (segment_handle.is_valid()) {
      index_type = segment_handle->get_index_type();
    }
  }
  return index_type;
}

int ObVecIdxSnapshotData::get_snap_vid_bound(int64_t &min_vid, int64_t &max_vid)
{
  int ret = OB_SUCCESS;
  for (int64_t i = 0; OB_SUCC(ret) && i < meta_.incrs_.count(); ++i) {
    ObVectorIndexSegmentMeta &seg_meta = meta_.incrs_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    int64_t seg_min_vid = INT64_MAX;
    int64_t seg_max_vid = 0;
    if (! segment_handle.is_valid()) { // skip
    } else if (OB_FAIL(segment_handle->get_vid_bound(seg_min_vid, seg_max_vid))) {
      LOG_WARN("get_vid_bound fail", K(ret), K(i), K(seg_meta));
    } else {
      min_vid = OB_MIN(min_vid, seg_min_vid);
      max_vid = OB_MAX(max_vid, seg_max_vid);
    }
  }
  for (int64_t i = 0; OB_SUCC(ret) && i < meta_.bases_.count(); ++i) {
    ObVectorIndexSegmentMeta &seg_meta = meta_.bases_.at(i);
    const ObVectorIndexSegmentHandle segment_handle = seg_meta.segment_handle_;
    int64_t seg_min_vid = INT64_MAX;
    int64_t seg_max_vid = 0;
    if (! segment_handle.is_valid()) { // skip
    } else if (OB_FAIL(segment_handle->get_vid_bound(seg_min_vid, seg_max_vid))) {
      LOG_WARN("get_vid_bound fail", K(ret), K(i), K(seg_meta));
    } else {
      min_vid = OB_MIN(min_vid, seg_min_vid);
      max_vid = OB_MAX(max_vid, seg_max_vid);
    }
  }
  return ret;
}

int ObVecIdxSnapshotData::build_meta(
    const ObTabletID &tablet_id, const int64_t snapshot_version, const int64_t blocks_cnt)
{
  int ret = OB_SUCCESS;
  ObVectorIndexAlgorithmType index_type = VIAT_MAX;
  ObVectorIndexSegmentMeta seg_meta;
  if (OB_ISNULL(builder_)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("builder is null", K(ret), KPC(this));
  } else if (meta_.is_valid()) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("meta is valid, so can not build again", K(ret), K(meta_));
  } else if (OB_FALSE_IT(index_type = builder_->segment_handle_->get_index_type())) {
  } else if (OB_FAIL(ObVectorIndexSegmentMeta::get_segment_persist_key(
      index_type, tablet_id, snapshot_version, 0,
      seg_meta.start_key_buf_, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH, seg_meta.start_key_))) {
    LOG_WARN("get start key fail", K(ret), K(index_type), K(tablet_id), K(snapshot_version));
  } else if (OB_FAIL(ObVectorIndexSegmentMeta::get_segment_persist_key(
      index_type, tablet_id, snapshot_version, blocks_cnt - 1,
      seg_meta.end_key_buf_, OB_VECTOR_INDEX_SNAPSHOT_KEY_LENGTH, seg_meta.end_key_))) {
    LOG_WARN("get end key fail", K(ret), K(index_type), K(tablet_id), K(snapshot_version));
  } else {
    TCWLockGuard snap_mem_lock_guard(mem_data_rwlock_);
    seg_meta.seg_type_ = builder_->seg_type_;
    seg_meta.index_type_ = index_type;
    builder_->segment_handle_->set_is_base();
    seg_meta.scn_ = snapshot_version;
    seg_meta.blocks_cnt_ = blocks_cnt;
    seg_meta.segment_handle_ = builder_->segment_handle_;
    seg_meta.has_segment_meta_row_ = seg_meta.segment_handle_->vbitmap_ != nullptr;
    meta_.header_.scn_ = snapshot_version;
    if (OB_FAIL(meta_.bases_.push_back(seg_meta))) {
      LOG_WARN("push back seg meta fail", K(ret), K(seg_meta));
    } else if (OB_FAIL(meta_.bases_.at(meta_.bases_.count() - 1).deep_copy_seg_key(seg_meta.start_key_, seg_meta.end_key_))) {
      LOG_WARN("failed to deep copy seg key", K(ret), K(seg_meta), K(index_type), K(tablet_id), K(snapshot_version));
    } else if (! meta_.is_valid()) {
      ret = OB_ERR_UNEXPECTED;
      LOG_WARN("meta is not valid after build", K(ret), K(meta_), K(index_type), K(tablet_id), K(snapshot_version));
    } else {
      LOG_INFO("add_base_segment_meta success", K(meta_));
    }
  }
  return ret;
}

int ObVecIdxSnapshotData::build_finished(ObIAllocator &allocator)
{
  int ret = OB_SUCCESS;
  if (! meta_.is_valid()) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("meta is not valid, so can not finish", K(ret), K(meta_));
  } else if (OB_ISNULL(builder_)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("builder is null, may be finish twice", K(ret));
  } else if (meta_.bases_.count() != 1) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("base count is invalid", K(ret), K(meta_));
  } else if (builder_->segment_handle_.get() != meta_.bases_.at(0).segment_handle_.get()) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("base segment is not build segment", K(ret), KPC(builder_), K(meta_));
  } else {
    last_res_seg_info_.reset();
    int64_t min_vid = 0;
    int64_t max_vid = 0;
    if (OB_FAIL(builder_->segment_handle_->get_index_number(last_res_seg_info_.vector_cnt_))) {
      LOG_WARN("get_index_number fail", K(ret), K(builder_->segment_handle_));
    } else if (OB_FAIL(builder_->segment_handle_->get_vid_bound(min_vid, max_vid))) {
      LOG_WARN("get_vid_bound fail", K(ret), K(builder_->segment_handle_));
    } else {
      builder_->segment_handle_->set_read_vid_bound(ObVidBound(min_vid, max_vid));
      last_res_seg_info_.mem_used_ = builder_->segment_handle_->get_mem_used();
      last_res_seg_info_.min_vid_ = min_vid;
      last_res_seg_info_.max_vid_ = max_vid;
    }
    builder_->free(allocator);
    builder_->set_build_finished(true);
    has_complete_ = true;
  }
  return ret;
}

int ObVecIdxSnapshotData::immutable_optimize_snap()
{
  int ret = OB_SUCCESS;
  if (meta_.bases_.count() == 0) {
    LOG_INFO("empty snap, so donot optimize", K(meta_));
  } else if (meta_.bases_.count() != 1) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("snap count is not expected", K(meta_));
  } else if (meta_.bases_.at(0).segment_handle_.is_valid()
      && OB_FAIL(meta_.bases_.at(0).segment_handle_->immutable_optimize())) {
    LOG_WARN("immutable_optimize fail", K(ret), K(meta_));
  }
  return ret;
}

static int build_rowkey_range(const ObVectorIndexSegmentMeta& seg_meta, const ObCollationType key_col_cs_type, ObArray<ObObj> &rowkey_objs, ObNewRange &range)
{
  int ret = OB_SUCCESS;
  int64_t rowkey_cnt = rowkey_objs.count() / 2;
  for (int64_t i = 0; i < rowkey_cnt; ++i) {
    if (0 == i) {
      rowkey_objs[i].reset();
      rowkey_objs[i].set_varchar(seg_meta.start_key_);
      rowkey_objs[i].set_collation_type(key_col_cs_type);
    } else {
      rowkey_objs[i] = ObObj::make_min_obj();
    }
  }
  ObRowkey min_row_key(rowkey_objs.get_data(), rowkey_cnt);
  for (int64_t i = rowkey_cnt; i < rowkey_objs.count(); ++i) {
    if (i - rowkey_cnt == 0) {
      rowkey_objs[i].reset();
      rowkey_objs[i].set_varchar(seg_meta.end_key_);
      rowkey_objs[i].set_collation_type(key_col_cs_type);
    } else {
      rowkey_objs[i] = ObObj::make_max_obj();
    }
  }
  ObRowkey max_row_key(rowkey_objs.get_data() + rowkey_cnt, rowkey_cnt);

  range.table_id_ = 0; // TODO make sure this is correct
  range.start_key_ = min_row_key;
  range.end_key_ = max_row_key;
  range.border_flag_.set_inclusive_start();
  range.border_flag_.set_inclusive_end();
  return ret;
}

static int rescan(
    const ObVectorIndexSegmentMeta& seg_meta, storage::ObTableScanParam &scan_param,
    const uint64_t timeout, ObTableScanIterator *table_scan_iter, ObArray<ObObj> &rowkey_objs)
{
  int ret = OB_SUCCESS;
  ObAccessService *oas = MTL(ObAccessService*);
  ObCollationType key_col_cs_type = scan_param.table_param_->get_read_info().get_columns()->at(0)->get_meta_type().get_collation_type();
  ObNewRange range;
  scan_param.key_ranges_.reuse();
  // update timeout
  scan_param.timeout_ = timeout;
  scan_param.for_update_wait_timeout_ = scan_param.timeout_;
  if (OB_FAIL(build_rowkey_range(seg_meta, key_col_cs_type, rowkey_objs, range))) {
    LOG_WARN("build_range fail", K(ret));
  } else if (OB_FAIL(scan_param.key_ranges_.push_back(range))) {
    LOG_WARN("push key range fail", K(ret), K(scan_param), K(range));
  } else if (OB_FAIL(oas->reuse_scan_iter(false/*tablet id same*/, table_scan_iter))) {
    LOG_WARN("reuse scan iter fail", K(ret));
  } else if (OB_FAIL(oas->table_rescan(scan_param, table_scan_iter))) {
    LOG_WARN("do table rescan fail", K(ret));
  }
  return ret;
}

int ObVecIdxSnapshotData::load_segment(ObIAllocator &allocator, ObPluginVectorIndexAdaptor *adaptor,
    ObTableScanIterator *snap_data_iter, const uint64_t tenant_id,
    const ObLSID &ls_id, ObVectorIndexSegmentMeta &seg_meta, ObVecIndexAsyncTaskCtx *task_ctx)
{
  int ret = OB_SUCCESS;
  ObArenaAllocator tmp_allocator("VISerde", OB_MALLOC_MIDDLE_BLOCK_SIZE, tenant_id);
  ObHNSWDeserializeCallback::CbParam param;
  param.iter_ = snap_data_iter;
  param.allocator_ = &tmp_allocator;
  param.seg_meta_ = &seg_meta;
  param.task_ctx_ = task_ctx;
  if (OB_FAIL(ObPluginVectorIndexUtils::try_get_ls_index_mgr(ls_id, param.mgr_))) {
    LOG_WARN("fail to try get ls index mgr", K(ret), K(ls_id));
  } else if (OB_ISNULL(param.mgr_)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("ls index mgr is null", K(ret), K(ls_id));
  } else if (OB_FAIL(ObVectorIndexSegment::deserialize(seg_meta.segment_handle_, tenant_id, adaptor, param))) {
    LOG_WARN("serialize index failed.", K(ret));
  } else {
    LOG_INFO("load segment success", K(ret), K(seg_meta));
  }
  if (OB_FAIL(ret)) {
    seg_meta.segment_handle_.reset();
  }
  return ret;
}

int ObVecIdxSnapshotData::load_segment(ObPluginVectorIndexAdaptor *adaptor,
    ObIAllocator &allocator, const uint64_t tenant_id, const ObLSID& ls_id, const ObTabletID &tablet_id,
    const share::SCN &target_scn, ObVectorIndexSegmentMeta &seg_meta,
    ObVecIndexAsyncTaskCtx *task_ctx)
{
  int ret = OB_SUCCESS;
  schema::ObTableParam snap_table_param(allocator);
  storage::ObTableScanParam snap_scan_param;
  common::ObNewRowIterator *snap_data_iter = nullptr;

  if (OB_FAIL(ObPluginVectorIndexUtils::open_segment_data_iter(adaptor, allocator, ls_id,
                                tablet_id, seg_meta.start_key_, seg_meta.end_key_,
                                target_scn, snap_scan_param,
                                snap_table_param,
                                snap_data_iter))) {
    LOG_WARN("open_segment_data_iter fail", K(ret));
  } else {
    ObArenaAllocator tmp_allocator("VISerde", OB_MALLOC_MIDDLE_BLOCK_SIZE, tenant_id);
    ObHNSWDeserializeCallback::CbParam param;
    param.iter_ = snap_data_iter;
    param.allocator_ = &tmp_allocator;
    param.seg_meta_ = &seg_meta;
    param.task_ctx_ = task_ctx;
    if (OB_FAIL(ObPluginVectorIndexUtils::try_get_ls_index_mgr(ls_id, param.mgr_))) {
      LOG_WARN("fail to try get ls index mgr", K(ret), K(ls_id));
    } else if (OB_ISNULL(param.mgr_)) {
      ret = OB_ERR_UNEXPECTED;
      LOG_WARN("ls index mgr is null", K(ret), K(ls_id));
    } else if (OB_FAIL(ObVectorIndexSegment::deserialize(seg_meta.segment_handle_, tenant_id, adaptor, param))) {
      LOG_WARN("serialize index failed.", K(ret));
    }
  }

  if (OB_FAIL(ret)) {
    seg_meta.segment_handle_.reset();
  }
  if (OB_NOT_NULL(snap_data_iter)) {
    int tmp_ret = MTL(ObAccessService*)->revert_scan_iter(snap_data_iter);
    if (tmp_ret != OB_SUCCESS) {
      LOG_WARN("revert snap_data_iter failed", K(ret));
    }
    snap_data_iter = nullptr;
  }

  return ret;
}

int ObVecIdxSnapshotData::load_persist_segments(
    ObPluginVectorIndexAdaptor *adaptor, ObIAllocator &allocator, const ObLSID &ls_id,
    storage::ObTableScanParam &scan_param, ObTableScanIterator *table_scan_iter,
    ObVecIndexAsyncTaskCtx *task_ctx)
{
  int ret = OB_SUCCESS;
  int64_t vec_cnt = 0;
  ObArray<ObObj> rowkey_objs;
  int64_t rowkey_cnt = scan_param.table_param_->get_read_info().get_schema_rowkey_count();
  if (rowkey_objs.count() < rowkey_cnt && OB_FAIL(rowkey_objs.prepare_allocate(rowkey_cnt*2))) {
    LOG_WARN("prepare rowkey array fail", K(ret), K(rowkey_cnt));
  }
  for (int64_t i = 0; i < meta_.incrs_.count() && OB_SUCC(ret); ++i) {
    CHECK_TASK_CANCELLED(ret, task_ctx);
    if (OB_FAIL(ret)) { break; }
    ObVectorIndexSegmentMeta& seg_meta = meta_.incrs_.at(i);
    const uint64_t timeout_us = ObTimeUtility::current_time() + ObInsertLobColumnHelper::LOB_TX_TIMEOUT;
    if (seg_meta.segment_handle_.is_valid()) {
      LOG_INFO("incr segment has been load, so skip", K(i), K(seg_meta));
    } else if (OB_FAIL(rescan(seg_meta, scan_param, timeout_us, table_scan_iter, rowkey_objs))) {
      LOG_WARN("rescan fail", K(ret));
    } else if (OB_FAIL(load_segment(allocator, adaptor, table_scan_iter, adaptor->get_tenant_id(),
                                    ls_id, seg_meta, task_ctx))) {
      LOG_WARN("load_segment fail", K(ret), K(i), K(seg_meta));
    }
  }
  CHECK_TASK_CANCELLED(ret, task_ctx);
  for (int64_t i = 0; i < meta_.bases_.count() && OB_SUCC(ret); ++i) {
    CHECK_TASK_CANCELLED(ret, task_ctx);
    if (OB_FAIL(ret)) { break; }
    ObVectorIndexSegmentMeta& seg_meta = meta_.bases_.at(i);
    const uint64_t timeout_us = ObTimeUtility::current_time() + ObInsertLobColumnHelper::LOB_TX_TIMEOUT;
    if (seg_meta.segment_handle_.is_valid()) {
      LOG_INFO("base segment has been load, so skip", K(i), K(seg_meta));
    } else if (OB_FAIL(rescan(seg_meta, scan_param, timeout_us, table_scan_iter, rowkey_objs))) {
      LOG_WARN("rescan fail", K(ret));
    } else if (OB_FAIL(load_segment(allocator, adaptor, table_scan_iter, adaptor->get_tenant_id(),
                                    ls_id, seg_meta, task_ctx))) {
      LOG_WARN("load_segment fail", K(ret), K(i), K(seg_meta));
    }
  }
  if (OB_FAIL(ret)) {
  } else if (OB_FAIL(get_snap_vid_bound(vid_bound_.min_vid_, vid_bound_.max_vid_))) {
    LOG_WARN("get snap vid bound fail", K(ret), K(meta_));
  } else if (OB_FAIL(get_snap_index_row_cnt(vec_cnt))) {
    LOG_WARN("get snap index row cnt fail", K(ret), K(meta_));
  } else {
    LOG_INFO("load persist segments success", K(vec_cnt), K(vid_bound_), K(meta_));
  }
  return ret;
}

int ObVecIdxSnapshotData::load_persist_segments(
    ObPluginVectorIndexAdaptor *adaptor, ObIAllocator &allocator, const ObLSID& ls_id, const share::SCN &target_scn,
    ObVecIndexAsyncTaskCtx *task_ctx)
{
  int ret = OB_SUCCESS;
  int64_t vec_cnt = 0;
  for (int64_t i = 0; i < meta_.incrs_.count() && OB_SUCC(ret); ++i) {
    ObVectorIndexSegmentMeta& seg_meta = meta_.incrs_.at(i);
    if (seg_meta.segment_handle_.is_valid()) {
      LOG_INFO("incr segment has been load, so skip", K(i), K(seg_meta));
    } else if (OB_FAIL(load_segment(adaptor, allocator, adaptor->get_tenant_id(), ls_id,
        adaptor->get_snap_tablet_id(), target_scn, seg_meta, task_ctx))) {
      LOG_WARN("load_segment fail", K(ret), K(i), K(seg_meta));
    }
  }
  CHECK_TASK_CANCELLED(ret, task_ctx);
  for (int64_t i = 0; i < meta_.bases_.count() && OB_SUCC(ret); ++i) {
    ObVectorIndexSegmentMeta& seg_meta = meta_.bases_.at(i);
    if (seg_meta.segment_handle_.is_valid()) {
      LOG_INFO("base segment has been load, so skip", K(i), K(seg_meta));
    } else if (OB_FAIL(load_segment(adaptor, allocator, adaptor->get_tenant_id(), ls_id,
        adaptor->get_snap_tablet_id(), target_scn, seg_meta, task_ctx))) {
      LOG_WARN("load_segment fail", K(ret), K(i), K(seg_meta));
    }
  }
  if (OB_FAIL(ret)) {
  } else if (OB_FAIL(get_snap_vid_bound(vid_bound_.min_vid_, vid_bound_.max_vid_))) {
    LOG_WARN("get snap vid bound fail", K(ret), K(meta_));
  } else if (OB_FAIL(get_snap_index_row_cnt(vec_cnt))) {
    LOG_WARN("get snap index row cnt fail", K(ret), K(meta_));
  } else {
    LOG_INFO("load persist segments success", K(vec_cnt), K(vid_bound_), K(meta_));
  }
  return ret;
}

int ObVecIdxSnapshotData::load_segment(
    const uint64_t tenant_id, ObPluginVectorIndexAdaptor *adaptor, ObHNSWDeserializeCallback::CbParam &param)
{
  int ret = OB_SUCCESS;
  ObHNSWDeserializeCallback callback(adaptor);
  ObVectorIndexSerializer index_seri(*param.allocator_);
  if (meta_.bases_.count() == 1 && meta_.bases_.at(0).segment_handle_.is_valid()) {
    // already loaded by other thread, so skip this load
    if (OB_FAIL(get_snap_vid_bound(vid_bound_.min_vid_, vid_bound_.max_vid_))) {
      LOG_WARN("get snap vid bound fail on skip load", K(ret), K(meta_));
    } else {
      LOG_INFO("single segment snap data base segment is valid, so skip load", K(ret), KPC(this));
    }
  } else if (OB_FAIL(index_seri.deserialize(meta_, param, callback, tenant_id))) {
    LOG_WARN("deserialize index failed.", K(ret));
  } else if (OB_FAIL(get_snap_vid_bound(vid_bound_.min_vid_, vid_bound_.max_vid_))) {
    LOG_WARN("get snap vid bound fail", K(ret), K(meta_));
  } else {
    LOG_INFO("single segment snap data base segment load success", K(ret), KPC(this));
  }
  return ret;
}

void ObVecIdxFrozenData::reset()
{
  LOG_INFO("reset frozen memdata", KPC(this), K(lbt()));
  state_ = NO_FROZEN;
  ret_code_ = 0;
  retry_cnt_ = 0;
  frozen_scn_.reset();
  segment_handle_.reset();
  vbitmap_.reset();
  is_in_progress_ = false;
}

void ObVecIdxFrozenData::reuse()
{
  LOG_INFO("reuse frozen memdata", KPC(this), K(lbt()));
  state_ = NO_FROZEN;
  ret_code_ = 0;
  retry_cnt_ = 0;
  frozen_scn_.reset();
  segment_handle_.reset();
  vbitmap_.reset();
  is_in_progress_ = false;
}

void ObVecIdxFrozenData::free_memdata_resource(ObIAllocator *allocator, const uint64_t tenant_id)
{
  LOG_INFO("free frozen memdata", KPC(this), K(lbt()));
  segment_handle_.reset();
  vbitmap_.reset();
  is_init_ = false;
}

ObVecIdxFrozenData::~ObVecIdxFrozenData()
{
  const int64_t instacnce_cnt = ATOMIC_SAF(&instacnce_cnt_, 1);
  FLOG_INFO("destruct ObVecIdxFrozenData", K(instacnce_cnt), KP(this));
}


int ObTopKDistanceBound::init(ObIAllocator *allocator, int64_t k)
{
  int ret = OB_SUCCESS;
  reset();
  if (OB_ISNULL(allocator) || k <= 0) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid argument for ObTopKDistanceBound", K(ret), KP(allocator), K(k));
  } else if (OB_ISNULL(heap_ = static_cast<float *>(allocator->alloc(sizeof(float) * k)))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
    LOG_WARN("failed to alloc distance bound heap", K(ret), K(k));
  } else {
    const int64_t bucket_cnt =
        OB_MAX(static_cast<int64_t>(32), OB_MIN(k * 2, static_cast<int64_t>(1 << 18)));
    if (OB_FAIL(seen_vids_.create(bucket_cnt))) {
      LOG_WARN("failed to create seen_vids hashset", K(ret), K(bucket_cnt));
      heap_ = nullptr;
    } else {
      k_ = k;
      heap_size_ = 0;
      is_inited_ = true;
    }
  }
  return ret;
}

void ObTopKDistanceBound::reset()
{
  k_ = 0;
  heap_size_ = 0;
  heap_ = nullptr;
  seen_vids_.destroy();
  is_inited_ = false;
}

void ObTopKDistanceBound::sift_up(int64_t idx)
{
  while (idx > 0) {
    const int64_t parent = (idx - 1) >> 1;
    if (heap_[parent] >= heap_[idx]) {
      break;
    }
    const float tmp = heap_[parent];
    heap_[parent] = heap_[idx];
    heap_[idx] = tmp;
    idx = parent;
  }
}

void ObTopKDistanceBound::sift_down(int64_t idx)
{
  while (true) {
    const int64_t left = (idx << 1) + 1;
    const int64_t right = left + 1;
    int64_t largest = idx;
    if (left < heap_size_ && heap_[left] > heap_[largest]) {
      largest = left;
    }
    if (right < heap_size_ && heap_[right] > heap_[largest]) {
      largest = right;
    }
    if (largest == idx) {
      break;
    }
    const float tmp = heap_[idx];
    heap_[idx] = heap_[largest];
    heap_[largest] = tmp;
    idx = largest;
  }
}

int ObTopKDistanceBound::update_from_segment(const int64_t *vids, const float *dists, int64_t count)
{
  int ret = OB_SUCCESS;
  if (!is_inited_ || OB_ISNULL(vids) || OB_ISNULL(dists) || count <= 0) {
    // no-op
  } else {
    for (int64_t i = 0; OB_SUCC(ret) && i < count; ++i) {
      const float d = dists[i];
      if (heap_size_ >= k_ && d >= heap_[0]) {
        continue;
      }
      int set_ret = seen_vids_.set_refactored(vids[i], 0/* flag=0, not overwrite */);
      if (OB_HASH_EXIST == set_ret) {
        continue;
      } else if (OB_UNLIKELY(OB_SUCCESS != set_ret)) {
        ret = set_ret;
        LOG_WARN("failed to insert vid into seen_vids", K(ret), K(vids[i]));
      } else if (heap_size_ < k_) {
        heap_[heap_size_] = d;
        sift_up(heap_size_);
        ++heap_size_;
      } else {
        heap_[0] = d;
        sift_down(0);
      }
    }
  }
  return ret;
}

int64_t ObTopKDistanceBound::calc_initial_batch_k(
    int64_t seg_vec_cnt, int64_t total_vec_cnt, int64_t query_limit)
{
  struct PoissonQuantile
  {
    double mean_;
    int64_t count_;
  };
  // Precompute the 99.99th percentile of Poisson(mean). Round mean up to the
  // next table entry to leave sufficient headroom between tabulated values.
  static constexpr PoissonQuantile quantiles[] = {
    {0.25, 4}, {0.5, 5}, {1, 6}, {2, 9},
    {3, 11}, {4, 13}, {5, 15}, {6, 17},
    {8, 20}, {10, 24}, {12, 27}, {15, 31},
    {20, 39}, {25, 46}, {30, 52}, {40, 66},
    {50, 78}, {60, 91}, {75, 109}, {90, 127},
    {100, 139}, {125, 169}, {150, 198}, {175, 226},
    {200, 255}, {225, 283}, {250, 311}, {275, 339},
    {300, 367}, {350, 422}, {400, 476}, {450, 531},
    {500, 585}, {550, 639}, {600, 693}, {650, 747},
    {700, 801}, {800, 907}, {900, 1014}, {1000, 1120},
    {1100, 1225}, {1250, 1384}, {1500, 1646}, {1750, 1908},
    {2000, 2168}, {2250, 2429}, {2500, 2688}, {2750, 2947},
    {3000, 3206}, {3500, 3722}, {4000, 4237}, {4500, 4752},
    {5000, 5265}, {5500, 5778}, {6000, 6290}, {7000, 7313},
    {8000, 8335}, {9000, 9355}, {10000, 10374}, {12000, 12410},
    {14000, 14442}, {16384, 16862},
  };

  int64_t batch_k = query_limit;
  if (seg_vec_cnt > 0 && total_vec_cnt > 0 && query_limit > 0) {
    const double mean = static_cast<double>(query_limit)
                        * std::min(seg_vec_cnt, total_vec_cnt) / total_vec_cnt;
    struct CompareMean
    {
      bool operator()(const PoissonQuantile &quantile, double value) const
      {
        return quantile.mean_ < value;
      }
    };
    const PoissonQuantile *end = quantiles + ARRAYSIZEOF(quantiles);
    const PoissonQuantile *entry = std::lower_bound(quantiles, end, mean, CompareMean());
    const int64_t poisson_k = entry == end ? query_limit : entry->count_;
    batch_k = std::min({query_limit, seg_vec_cnt, poisson_k});
  }
  return batch_k;
}

DEF_TO_STRING(ObVectorIndexSegQueryHandler)
{
  int64_t pos = 0;
  J_OBJ_START();
  J_KV(KP(this), K_(tenant_id), KPC_(segment_querier), KP_(ctx), KP_(query_cond),
       K_(valid_ratio), K_(selectivity), K_(extra_info_actual_size), K_(is_sparse_vector),
       K_(total_vec_cnt), K_(prune_distance_bound), K_(enable_distance_pruning),
       KP_(query_vector), K_(dim), KP_(sparse_lens), KP_(sparse_dims), KP_(sparse_vals));
  J_OBJ_END();
  return pos;
}

// Copy the visible IDs under the bitmap lock. Distance calculation runs after unlocking.
static bool collect_brute_force_candidates(ObVectorIndexRoaringBitMap &bitmap,
                                           ObVectorIndexSegmentQuerier &querier,
                                           ObIAllocator &allocator, uint64_t tenant_id,
                                           int64_t eff_max_rows, int64_t *&cand_vids,
                                           int64_t &cand_cnt)
{
  int ret = OB_SUCCESS;
  bool skip_brute_force = false;
  TCRLockGuard lock_guard(bitmap.rwlock_);
  roaring::api::roaring64_bitmap_t *seg_ibitmap = ATOMIC_LOAD(&bitmap.insert_bitmap_);
  if (OB_ISNULL(seg_ibitmap)) {
    skip_brute_force = true;
  } else {
    const uint64_t ibitmap_card = roaring::api::roaring64_bitmap_get_cardinality(seg_ibitmap);
    if (ibitmap_card == 0) {
      // An empty bitmap is a successful search with no candidates.
    } else if (ibitmap_card > static_cast<uint64_t>(eff_max_rows)) {
      skip_brute_force = true;
    } else if (OB_ISNULL(cand_vids = static_cast<int64_t *>(
                   allocator.alloc(sizeof(int64_t) * ibitmap_card)))) {
      skip_brute_force = true;
      LOG_WARN("alloc cand_vids failed, fallback to graph search", K(ibitmap_card));
    } else {
      // Keep ObMallocHookAttrGuard alive across both create and free so roaring_malloc
      // and roaring_free hit the same ob_malloc/ob_free path (label prefix "VIB").
      lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(tenant_id, "VIBitmapADPR"));
      roaring::api::roaring64_iterator_t *it = nullptr;
      ROARING_TRY_CATCH(it = roaring::api::roaring64_iterator_create(seg_ibitmap));
      if (OB_FAIL(ret) || OB_ISNULL(it)) {
        LOG_WARN("create roaring64 iterator failed, fallback to graph search", K(ret));
        if (OB_NOT_NULL(it)) {
          roaring::api::roaring64_iterator_free(it);
        }
        skip_brute_force = true;
      } else {
        ObHnswBitmapFilter *filter = querier.filter_;
        const bool reverse_filter = querier.reverse_filter_;
        while (roaring::api::roaring64_iterator_has_value(it)) {
          const int64_t vid = static_cast<int64_t>(roaring::api::roaring64_iterator_value(it));
          bool valid = true;
          if (OB_NOT_NULL(filter)) {
            const bool hit = filter->test(vid);
            valid = reverse_filter ? hit : !hit;
          }
          if (valid) {
            cand_vids[cand_cnt++] = vid;
          }
          roaring::api::roaring64_iterator_advance(it);
        }
        roaring::api::roaring64_iterator_free(it);
      }
    }
  }
  return !skip_brute_force;
}

static int build_brute_force_result(ObIAllocator &allocator, segment_search::ObVidDistPair *pairs,
                                    int64_t keep_cnt, int64_t orig_k, ObVsagQueryResult &result)
{
  using segment_search::ObVidDistPair;
  int ret = OB_SUCCESS;
  const int64_t out_cnt = MIN(keep_cnt, orig_k);
  struct CompareDistance
  {
    bool operator()(const ObVidDistPair &a, const ObVidDistPair &b) const
    {
      return a.dist_ < b.dist_;
    }
  } cmp;
  if (out_cnt < keep_cnt) {
    std::partial_sort(pairs, pairs + out_cnt, pairs + keep_cnt, cmp);
  } else {
    std::sort(pairs, pairs + keep_cnt, cmp);
  }
  int64_t *out_vids = static_cast<int64_t *>(allocator.alloc(sizeof(int64_t) * out_cnt));
  float *out_dists = static_cast<float *>(
      allocator.alloc(sizeof(float) * out_cnt));
  if (OB_ISNULL(out_vids) || OB_ISNULL(out_dists)) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
    LOG_WARN("alloc brute-force result buffers failed", K(ret), K(out_cnt));
  } else {
    for (int64_t j = 0; j < out_cnt; ++j) {
      out_vids[j] = pairs[j].vid_;
      out_dists[j] = pairs[j].dist_;
    }
    result.vids_ = out_vids;
    result.distances_ = out_dists;
    result.total_ = out_cnt;
  }
  return ret;
}

int ObVectorIndexSegQueryHandler::brute_force_search_incr_segment(
    ObVsagQueryResult &result,
    int64_t vec_cnt,
    int64_t orig_ef,
    int64_t orig_k,
    bool &handled)
{
  int ret = OB_SUCCESS;
  handled = false;
  // Cap brute-force scan payload at ~1 MB of FP32 floats (dim-aware) so high-dim segments
  // (e.g. dim=2560, 1824 rows = 18.7 MB) stay on fast single-shot HNSW instead of linear scan.
  static const int64_t BRUTE_FORCE_SEG_MAX_ROWS = 4096;
  static const int64_t BRUTE_FORCE_ALWAYS_MAX_ROWS = 512;
  static const int64_t BRUTE_FORCE_MAX_FLOATS = 256 * 1024;
  const int64_t dim_max_rows =
      (dim_ > 0) ? (BRUTE_FORCE_MAX_FLOATS / dim_) : BRUTE_FORCE_SEG_MAX_ROWS;
  const int64_t eff_max_rows = MIN(BRUTE_FORCE_SEG_MAX_ROWS, dim_max_rows);
  if (!enable_distance_pruning_
      || ERRSIM_VEC_DISABLE_DISTANCE_PRUNING != OB_SUCCESS
      || is_sparse_vector_
      || query_cond_->is_post_with_filter_
      || query_cond_->extra_column_count_ > 0
      || !segment_querier_->is_incr_
      || OB_ISNULL(segment_querier_->handle_->ibitmap_)
      || OB_ISNULL(segment_querier_->handle_->ibitmap_->insert_bitmap_)
      || (OB_NOT_NULL(segment_querier_->filter_) && segment_querier_->filter_->is_range_filter())
      || vec_cnt <= 0
      || vec_cnt > eff_max_rows
      || (vec_cnt > BRUTE_FORCE_ALWAYS_MAX_ROWS && vec_cnt > orig_ef * 2)) {
    // not eligible for SIMD brute-force
  } else {
    int64_t *cand_vids = nullptr;
    int64_t cand_cnt = 0;
    if (!collect_brute_force_candidates(*segment_querier_->handle_->ibitmap_, *segment_querier_,
                                        *ctx_->tmp_allocator_, ctx_->tenant_id_, eff_max_rows,
                                        cand_vids, cand_cnt)) {
      // Leave handled false to fall back to graph search.
    } else if (cand_cnt == 0) {
      result.total_ = 0;
      handled = true;
    } else {
      using segment_search::ObVidDistPair;
      const float *raw_dists = nullptr;
      ObVidDistPair *pairs = nullptr;
      int64_t keep_cnt = 0;
      bool valid = false;
      const int calc_ret = segment_querier_->handle_->cal_distance_by_id(
          query_vector_, cand_vids, cand_cnt, raw_dists);
      if (OB_SUCCESS != calc_ret || OB_ISNULL(raw_dists)) {
        LOG_WARN("brute-force distance calculation failed, fallback to graph search",
                 K(calc_ret), K(cand_cnt));
      } else if (OB_ISNULL(pairs = static_cast<ObVidDistPair *>(
                     ctx_->tmp_allocator_->alloc(sizeof(ObVidDistPair) * cand_cnt)))) {
        LOG_WARN("alloc brute-force pairs failed, fallback to graph search", K(cand_cnt));
      } else {
        struct CheckCandidateId
        {
          const ObVectorIndexSegmentHandle &handle_;
          int64_t cand_cnt_;

          bool operator()(int64_t vid, bool &exist) const
          {
            const int check_ret = handle_->check_id_exist(vid, exist);
            if (OB_SUCCESS != check_ret) {
              LOG_WARN_RET(check_ret, "check_id_exist failed, fallback to graph search",
                           K(check_ret), K(vid), K_(cand_cnt));
            }
            return OB_SUCCESS == check_ret;
          }
        };
        const CheckCandidateId check_id{segment_querier_->handle_, cand_cnt};
        valid = segment_search::filter_brute_force_candidates(
            cand_vids, raw_dists, cand_cnt, prune_distance_bound_, query_cond_->last_distance_,
            check_id, pairs, keep_cnt);
      }
      if (OB_NOT_NULL(raw_dists)) {
        segment_querier_->handle_->mem_ctx()->Deallocate(const_cast<float *>(raw_dists));
      }
      if (!valid) {
        // Discard partial results and retry the whole segment.
      } else if (keep_cnt == 0) {
        result.total_ = 0;
        handled = true;
      } else if (OB_FAIL(build_brute_force_result(*ctx_->tmp_allocator_, pairs, keep_cnt,
                                                  orig_k, result))) {
        LOG_WARN("failed to build brute-force result", K(ret));
      } else {
        handled = true;
      }
    }
  }
  return ret;
}

static int64_t get_pruned_search_base_ef(
    const ObVectorQueryConditions &query_cond, common::obvsag::VectorIndexPtr index)
{
  constexpr int64_t DEFAULT_HNSW_EF_SEARCH = 64; // SYS_VAR_OB_HNSW_EF_SEARCH
  int64_t base_ef = query_cond.ef_search_;
  if (query_cond.n_candidate_ > 0) {
    // Preserve an explicit statement override, including ef=64.
    base_ef = query_cond.n_candidate_;
  } else if (base_ef == DEFAULT_HNSW_EF_SEARCH) {
#ifndef OB_BUILD_CDC_DISABLE_VSAG
    const int64_t ef_construction = common::obvsag::get_hnsw_ef_construction(index);
    if (ef_construction > 0) {
      base_ef = ef_construction;
    }
#else
    UNUSED(index);
#endif
  }
  return base_ef;
}

// Holds non-owning references for the duration of one segment search.
class ObPrunedSegmentSearch
{
public:
  ObPrunedSegmentSearch(ObVectorIndexSegQueryHandler &handler,
                        common::obvsag::VectorIndexPtr index,
                        ObVsagSearchAlloc &search_allocator, float timeout_ms)
    : handler_(handler), index_(index), search_allocator_(search_allocator), timeout_ms_(timeout_ms)
  {}

  int search_batch(int64_t k, int64_t ef, void **iter_ctx, bool is_last,
                   ObVsagQueryResult &batch, bool &hit_bound) const;
  int search_iterative(int64_t orig_k, int64_t orig_ef, int64_t base_ef, int64_t batch_k,
                       ObVsagQueryResult &result, int64_t &total_rounds) const;

private:
  ObVectorIndexSegQueryHandler &handler_;
  common::obvsag::VectorIndexPtr index_;
  ObVsagSearchAlloc &search_allocator_;
  float timeout_ms_;
  DISALLOW_COPY_AND_ASSIGN(ObPrunedSegmentSearch);
};

// A null context pointer selects single-shot search. The first iterative call passes
// the address of a null context so VSAG can create it.
int ObPrunedSegmentSearch::search_batch(int64_t k, int64_t ef, void **iter_ctx, bool is_last,
                                       ObVsagQueryResult &batch, bool &hit_bound) const
{
  int ret = OB_SUCCESS;
  ObVectorIndexSegmentQuerier &seg = *handler_.segment_querier_;
  const ObVectorQueryConditions &cond = *handler_.query_cond_;
  const float bound = handler_.prune_distance_bound_;
  // Each call only populates these four fields, even when reusing a batch.
  batch.total_ = 0;
  batch.vids_ = nullptr;
  batch.distances_ = nullptr;
  batch.extra_info_buf_ptr_ = nullptr;
  hit_bound = false;
  if (OB_ISNULL(iter_ctx)) {
    ret = obvectorutil::knn_search(index_, handler_.query_vector_, handler_.dim_, k,
        batch.distances_, batch.vids_, batch.extra_info_buf_ptr_, batch.total_, ef,
        seg.filter_, seg.reverse_filter_, seg.is_extra_info_filter(), handler_.valid_ratio_,
        &search_allocator_, cond.extra_column_count_ > 0, cond.distance_threshold_,
        timeout_ms_, cond.last_distance_);
  } else {
    ret = obvectorutil::knn_search(index_, handler_.query_vector_, handler_.dim_, k,
        batch.distances_, batch.vids_, batch.extra_info_buf_ptr_, batch.total_, ef,
        seg.filter_, seg.reverse_filter_, seg.is_extra_info_filter(), handler_.valid_ratio_,
        &search_allocator_, cond.extra_column_count_ > 0, *iter_ctx, is_last,
        timeout_ms_, cond.last_distance_);
  }
  if (OB_SUCC(ret) && batch.total_ > 0 && batch.distances_[batch.total_ - 1] > bound) {
    hit_bound = true;
    // Keep ties at the current bound for the final merge.
    batch.total_ = std::upper_bound(batch.distances_, batch.distances_ + batch.total_, bound)
                   - batch.distances_;
  }
  return ret;
}

static void publish_search_batch(const ObVsagQueryResult &batch, ObVsagQueryResult &result)
{
  result.vids_ = batch.vids_;
  result.distances_ = batch.distances_;
  result.extra_info_buf_ptr_ = batch.extra_info_buf_ptr_;
  result.total_ = batch.total_;
}

// Later batches can contain closer neighbors. Keep extra columns aligned with the sorted IDs.
static int sort_iterative_results(ObIAllocator &allocator, int64_t collected,
                                  int64_t extra_size, int64_t *&acc_vids,
                                  float *&acc_dists, char *&acc_extra)
{
  int ret = OB_SUCCESS;
  if (!std::is_sorted(acc_dists, acc_dists + collected)) {
    int64_t *order = static_cast<int64_t *>(allocator.alloc(sizeof(int64_t) * collected));
    int64_t *sorted_vids = static_cast<int64_t *>(allocator.alloc(sizeof(int64_t) * collected));
    float *sorted_dists = static_cast<float *>(allocator.alloc(sizeof(float) * collected));
    char *sorted_extra = OB_NOT_NULL(acc_extra)
        ? static_cast<char *>(allocator.alloc(extra_size * collected))
        : nullptr;
    if (OB_ISNULL(order) || OB_ISNULL(sorted_vids) || OB_ISNULL(sorted_dists)
        || (OB_NOT_NULL(acc_extra) && OB_ISNULL(sorted_extra))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
      LOG_WARN("alloc buffers for iterative result sort failed", K(ret), K(collected));
    } else {
      for (int64_t j = 0; j < collected; ++j) {
        order[j] = j;
      }
      struct CompareDistanceByIndex
      {
        const float *distances_;

        bool operator()(int64_t a, int64_t b) const
        {
          return distances_[a] < distances_[b];
        }
      };
      std::sort(order, order + collected, CompareDistanceByIndex{acc_dists});
      for (int64_t j = 0; j < collected; ++j) {
        const int64_t src = order[j];
        sorted_vids[j] = acc_vids[src];
        sorted_dists[j] = acc_dists[src];
        if (OB_NOT_NULL(sorted_extra)) {
          MEMCPY(sorted_extra + j * extra_size,
                 acc_extra + src * extra_size,
                 extra_size);
        }
      }
      acc_vids = sorted_vids;
      acc_dists = sorted_dists;
      if (OB_NOT_NULL(sorted_extra)) {
        acc_extra = sorted_extra;
      }
    }
  }
  return ret;
}

int ObPrunedSegmentSearch::search_iterative(int64_t orig_k, int64_t orig_ef, int64_t base_ef,
                                            int64_t batch_k, ObVsagQueryResult &result,
                                            int64_t &total_rounds) const
{
  int ret = OB_SUCCESS;
  ObIAllocator &allocator = *handler_.ctx_->get_tmp_allocator();
  const int64_t extra_size = handler_.extra_info_actual_size_;
  const bool need_extra = handler_.query_cond_->extra_column_count_ > 0 && extra_size > 0;
  const double ef_scale = static_cast<double>(orig_ef) / static_cast<double>(orig_k);
  void *iter_ctx = nullptr;
  int64_t *acc_vids = nullptr;
  float *acc_dists = nullptr;
  char *acc_extra = nullptr;
  int64_t collected = 0;
  int64_t esc_round = 0;
  ObVsagQueryResult batch;

  while (OB_SUCC(ret) && collected < orig_k) {
    const int64_t req_k = MIN(batch_k, orig_k - collected);
    const bool is_last = (collected + req_k >= orig_k);
    const int64_t scaled_ef = static_cast<int64_t>(std::ceil(req_k * ef_scale));
    const int64_t req_ef = segment_search::search_ef(
        segment_search::ObSearchPhase::ESCALATED, req_k, std::max(base_ef, scaled_ef));
    bool hit_bound = false;
    ++total_rounds;
    if (OB_FAIL(search_batch(req_k, req_ef, &iter_ctx, is_last, batch, hit_bound))) {
      LOG_WARN("iterative pruned knn_search failed", K(ret), K(esc_round), K(req_k), K(req_ef));
    } else if (batch.total_ <= 0 && !hit_bound) {
      break;
    } else {
      const bool done = hit_bound || batch.total_ < req_k || is_last;
      if (esc_round == 0 && done) {
        publish_search_batch(batch, result);
        break;
      }
      if (OB_ISNULL(acc_vids)) {
        acc_vids = static_cast<int64_t *>(allocator.alloc(sizeof(int64_t) * orig_k));
        acc_dists = static_cast<float *>(allocator.alloc(sizeof(float) * orig_k));
        if (need_extra) {
          acc_extra = static_cast<char *>(
              allocator.alloc(extra_size * orig_k));
        }
        if (OB_ISNULL(acc_vids) || OB_ISNULL(acc_dists) || (need_extra && OB_ISNULL(acc_extra))) {
          ret = OB_ALLOCATE_MEMORY_FAILED;
          LOG_WARN("alloc iterative pruned result buffers failed", K(ret), K(orig_k));
        }
      }

      if (OB_SUCC(ret) && batch.total_ > 0) {
        MEMCPY(acc_vids + collected, batch.vids_, sizeof(int64_t) * batch.total_);
        MEMCPY(acc_dists + collected, batch.distances_, sizeof(float) * batch.total_);
        if (need_extra && OB_NOT_NULL(batch.extra_info_buf_ptr_)) {
          MEMCPY(acc_extra + collected * extra_size,
                 batch.extra_info_buf_ptr_,
                 extra_size * batch.total_);
        }
        collected += batch.total_;
      }

      if (OB_SUCC(ret)) {
        if (done) {
          break;
        }
        batch_k = MIN(batch_k * 2, orig_k - collected);
        ++esc_round;
      }
    }
  }
  if (OB_NOT_NULL(iter_ctx)) {
    obvectorutil::delete_iter_ctx(iter_ctx);
  }
  if (OB_SUCC(ret) && OB_NOT_NULL(acc_vids)) {
    if (OB_FAIL(sort_iterative_results(allocator, collected, extra_size,
                                       acc_vids, acc_dists, acc_extra))) {
      LOG_WARN("failed to sort iterative results", K(ret));
    } else {
      result.vids_ = acc_vids;
      result.distances_ = acc_dists;
      result.extra_info_buf_ptr_ = acc_extra;
      result.total_ = collected;
    }
  }
  return ret;
}

int ObVectorIndexSegQueryHandler::iterative_pruned_knn_search(
    ObVsagQueryResult &result,
    int64_t vec_cnt,
    int64_t orig_ef,
    int64_t orig_k,
    float timeout_ms,
    bool &handled)
{
  int ret = OB_SUCCESS;
  handled = false;
  static const int64_t ITER_PRUNE_MIN_QUERY_K = 64;
  if (!enable_distance_pruning_
      || ERRSIM_VEC_DISABLE_DISTANCE_PRUNING != OB_SUCCESS
      || is_sparse_vector_
      || query_cond_->is_post_with_filter_
      || prune_distance_bound_ == FLT_MAX
      || orig_k < ITER_PRUNE_MIN_QUERY_K
      || vec_cnt <= 0) {
    // not eligible for distance-bounded iterative search
  } else {
    const int64_t base_ef =
        get_pruned_search_base_ef(*query_cond_, segment_querier_->handle_->index_);
    const int64_t poisson_k =
        ObTopKDistanceBound::calc_initial_batch_k(vec_cnt, total_vec_cnt_, orig_k);
    const int64_t init_batch_k = total_vec_cnt_ > 0
        ? std::min({orig_k, vec_cnt, std::max(base_ef, poisson_k)})
        : orig_k;
    if (init_batch_k >= orig_k) {
      // initial batch already covers full K, use normal single-shot search
    } else {
      handled = true;
      int64_t total_rounds = 0;
      ObPrunedSegmentSearch search(*this, segment_querier_->handle_->index_,
                                   ctx_->search_allocator_, timeout_ms);
      const int64_t init_ef = segment_search::search_ef(
          segment_search::ObSearchPhase::PRUNED_INITIAL, init_batch_k, base_ef);
      ObVsagQueryResult batch;
      bool hit_bound = false;
      ++total_rounds;
      // Defer iterator creation until the initial search exhausts its budget.
      if (OB_FAIL(search.search_batch(init_batch_k, init_ef, nullptr/*iter_ctx*/,
            false/*is_last*/, batch, hit_bound))) {
        LOG_WARN("single-shot pruned knn_search failed", K(ret), K(init_batch_k), K(init_ef));
      } else if (batch.total_ <= 0 && !hit_bound) {
        result.total_ = 0;
      } else if (hit_bound || batch.total_ < init_batch_k
                 || (!segment_querier_->is_incr_ && batch.total_ >= vec_cnt)) {
        publish_search_batch(batch, result);
      } else if (init_batch_k * 2 >= orig_k) {
        const int64_t full_ef = segment_search::search_ef(
            segment_search::ObSearchPhase::ESCALATED, orig_k, std::max(base_ef, orig_ef));
        ObVsagQueryResult full_batch;
        ++total_rounds;
        if (OB_FAIL(search.search_batch(orig_k, full_ef, nullptr/*iter_ctx*/,
              false/*is_last*/, full_batch, hit_bound))) {
          LOG_WARN("escalated full pruned knn_search failed", K(ret), K(orig_k), K(full_ef));
        } else if (full_batch.total_ <= 0 && !hit_bound) {
          result.total_ = 0;
        } else {
          publish_search_batch(full_batch, result);
        }
      } else if (OB_FAIL(search.search_iterative(orig_k, orig_ef, base_ef, init_batch_k * 2,
                                                result, total_rounds))) {
        LOG_WARN("failed to expand pruned search", K(ret));
      }
      LOG_TRACE("iterative pruned knn_search done",
                K(ret), K(vec_cnt), K_(total_vec_cnt), K_(prune_distance_bound),
                K(total_rounds), "result_total", result.total_);
    }
  }
  return ret;
}

int ObVectorIndexSegQueryHandler::knn_search(ObVsagQueryResult &result, int segment_cnt)
{
  int ret = OB_SUCCESS;
  int64_t vec_cnt = 0;
  if (OB_ISNULL(segment_querier_) || OB_ISNULL(ctx_) || OB_ISNULL(query_cond_)) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid argument", K(ret), KP(segment_querier_), KP(ctx_), KP(query_cond_));
  } else if (OB_FAIL(segment_querier_->handle_->get_index_number(vec_cnt))) {
    LOG_WARN("failed to get inc index number.", K(ret));
  } else if (vec_cnt < 0) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("invalid index number", K(ret), K(vec_cnt));
  } else if (vec_cnt == 0) {
    LOG_INFO("empty index, no need seach", K(ret), K(segment_querier_->handle_), K(vec_cnt));
  } else if (query_cond_->query_limit_ <= 0) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("invalid query limit", K(ret), K(query_cond_->query_limit_));
  } else {
    lib::ObMallocHookAttrGuard malloc_guard(lib::ObMemAttr(ctx_->tenant_id_, "VIndexVsagADP"));
    lib::ObLightBacktraceGuard light_backtrace_guard(false);
    result.mem_ctx_ = segment_querier_->handle_->mem_ctx_;
    int64_t actual_ef_search = 0;
    int64_t actual_query_limit = 0;
    calc_segment_ef_params(query_cond_, segment_cnt, actual_ef_search, actual_query_limit);

    const float timeout_ms = calc_vsag_search_timeout_ms(
        query_cond_->ef_search_, static_cast<double>(selectivity_), segment_cnt);

    LOG_TRACE("multi-segment knn_search ef_search adjust",
      K(segment_cnt), K(query_cond_->ef_search_), K(actual_ef_search),
      K(actual_query_limit), K(timeout_ms), K(selectivity_));
    if (! query_cond_->is_post_with_filter_) {
      if (is_sparse_vector_) {
        ObCostGuard incr_cost_guard(this, "sparse_pre", query_cond_->ob_sparse_drop_ratio_search_, query_cond_->query_limit_);
        if (OB_FAIL(obvectorutil::knn_search(segment_querier_->handle_->index_,
            sparse_lens_[0],
            sparse_dims_,
            sparse_vals_,
            query_cond_->query_limit_,
            result.distances_,
            result.vids_,
            result.extra_info_buf_ptr_,
            result.total_,
            query_cond_->ob_sparse_drop_ratio_search_,
            query_cond_->n_candidate_,
            segment_querier_->filter_,
            segment_querier_->reverse_filter_,
            segment_querier_->is_extra_info_filter(),
            valid_ratio_,
            &ctx_->search_allocator_,
            query_cond_->extra_column_count_ > 0,
            segment_querier_->valid_vid_,
            segment_querier_->valid_vid_count_))) {
          LOG_WARN("knn search sparse vector failed.", K(ret));
        }
      } else {
        bool handled = false;
        if (OB_FAIL(brute_force_search_incr_segment(
                result, vec_cnt, actual_ef_search, actual_query_limit, handled))) {
          LOG_WARN("brute force search incr segment failed.", K(ret));
        } else if (handled) {
          // handled by tiny-segment SIMD brute-force
        } else if (OB_FAIL(iterative_pruned_knn_search(
                       result, vec_cnt, actual_ef_search, actual_query_limit,
                       timeout_ms, handled))) {
          LOG_WARN("iterative pruned knn search failed.", K(ret));
        } else if (!handled) {
          const int64_t search_ef = segment_search::search_ef(
              segment_search::ObSearchPhase::FULL, actual_query_limit, actual_ef_search);
          ObCostGuard dense_cost_guard(this, "pre", search_ef, actual_query_limit);
          if (OB_FAIL(obvectorutil::knn_search(segment_querier_->handle_->index_,
            query_vector_,
            dim_,
            actual_query_limit,
            result.distances_,
            result.vids_,
            result.extra_info_buf_ptr_,
            result.total_,
            search_ef,
            segment_querier_->filter_,
            segment_querier_->reverse_filter_,
            segment_querier_->is_extra_info_filter(),
            valid_ratio_,
            &ctx_->search_allocator_,
            query_cond_->extra_column_count_ > 0,
            query_cond_->distance_threshold_,
            timeout_ms,
            query_cond_->last_distance_))) {
            LOG_WARN("knn search dense vector failed.", K(ret));
          }
        }
      }
    } else if (is_sparse_vector_) {
      ret = OB_NOT_SUPPORTED;
      LOG_WARN("spare vector is not support iterative filter", K(ret));
    } else {
      ObCostGuard delta_cost_guard(this, "post", actual_ef_search, actual_query_limit);
      if (OB_FAIL(obvectorutil::knn_search(segment_querier_->handle_->index_,
        query_vector_,
        dim_,
        actual_query_limit,
        result.distances_,
        result.vids_,
        result.extra_info_buf_ptr_,
        result.total_,
        actual_ef_search,
        segment_querier_->filter_,
        segment_querier_->reverse_filter_,
        segment_querier_->is_extra_info_filter(),
        valid_ratio_,
        &ctx_->search_allocator_,
        query_cond_->extra_column_count_ > 0,
        segment_querier_->iter_ctx_,
        query_cond_->is_last_search_,
        timeout_ms,
        query_cond_->last_distance_))) {
        LOG_WARN("knn search delta failed.", K(ret));
      }
    }
    LOG_TRACE("search_result", K(ret),
        "vids", ObArrayWrap<int64_t>(result.vids_, result.total_),
        KPC(segment_querier_), K(actual_query_limit),
        K(query_cond_->ef_search_), K(actual_ef_search), K(query_cond_->is_last_search_),
        K(query_cond_->extra_column_count_), K(query_cond_->distance_threshold_));

    if (OB_SUCC(ret) && query_cond_->distance_threshold_ != FLT_MAX && result.total_ > 0) {
      // TODO: free memory of response.dist_, response.ids_ and so on.
      int64_t *tmp_vids = nullptr;
      float *tmp_distances = nullptr;
      if (OB_ISNULL(tmp_vids = static_cast<int64_t*>(ctx_->tmp_allocator_->alloc(result.total_ * sizeof(int64_t))))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
        LOG_WARN("failed to alloc tmp vids.", K(ret));
      } else if (OB_ISNULL(tmp_distances = static_cast<float*>(ctx_->tmp_allocator_->alloc(result.total_ * sizeof(float))))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
        LOG_WARN("failed to alloc tmp distances.", K(ret));
      } else {
        int64_t tmp_cnt = 0;
        for (int64_t i = 0; i < result.total_; i++) {
          if (result.distances_[i] <= query_cond_->distance_threshold_) {
            tmp_vids[tmp_cnt] = result.vids_[i];
            tmp_distances[tmp_cnt] = result.distances_[i];
            tmp_cnt++;
          }
        }
        result.total_ = tmp_cnt;
        result.vids_ = tmp_vids;
        result.distances_ = tmp_distances;
        // TODO extra info
      }
    }
    if (OB_SUCC(ret) && result.total_ > 0 && query_cond_->extra_column_count_ > 0) {
      if (OB_FAIL(result.extra_info_ptr_.init(ctx_->tmp_allocator_, result.extra_info_buf_ptr_, extra_info_actual_size_, result.total_))) {
        LOG_WARN("failed to init delta_extra_info_ptr.", K(ret));
      }
    }

    if (OB_SUCC(ret) && result.total_ <= 0 && prune_distance_bound_ == FLT_MAX) {
      LOG_INFO("not found match result, but index is not empty", K(vec_cnt),
          K(query_cond_->query_limit_), K(query_cond_->ef_search_),
          K(query_cond_->distance_threshold_), KPC(segment_querier_));
    }
  }
  return ret;
}

}  // namespace share
}  // namespace oceanbase
