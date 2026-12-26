/**
 * Copyright (c) 2023 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#define USING_LOG_PREFIX SERVER
#include "observer/table_load/backup/ob_table_load_backup_micro_block_reader.h"
#include "observer/table_load/backup/ob_table_load_backup_flat_row_reader_v1.h"
#include "observer/table_load/backup/ob_table_load_backup_flat_row_reader_v2.h"

namespace oceanbase
{
namespace observer
{
namespace table_load_backup
{
using namespace storage;

ObMicroBlockReader::ObMicroBlockReader()
  : allocator_("TLD_BMiBReader"),
    backup_version_(ObTableLoadBackupVersion::INVALID),
    column_map_(nullptr),
    row_reader_(nullptr),
    block_header_(nullptr),
    data_begin_(nullptr),
    index_data_(nullptr),
    row_data_size_(0),
    is_inited_(false)
{
  allocator_.set_tenant_id(MTL_ID());
}

ObMicroBlockReader::~ObMicroBlockReader()
{
  reset();
}

void ObMicroBlockReader::reset()
{
  backup_version_ = ObTableLoadBackupVersion::INVALID;
  column_map_ = nullptr;
  if (nullptr != row_reader_) {
    row_reader_->~ObIRowReader();
    allocator_.free(row_reader_);
    row_reader_ = nullptr;
  }
  block_header_ = nullptr;
  data_begin_ = nullptr;
  index_data_ = nullptr;
  row_data_size_ = 0;
  is_inited_ = false;
  allocator_.reset();
}

int ObMicroBlockReader::init(
    const ObMicroBlockData *micro_block_data,
    const ObTableLoadBackupVersion &backup_version,
    const ObIColumnMap *column_map)
{
  int ret = OB_SUCCESS;
  if (IS_INIT) {
    ret = OB_INIT_TWICE;
    LOG_WARN("already init", KR(ret));
  } else if (OB_UNLIKELY(micro_block_data == nullptr || !micro_block_data->is_valid() ||
                         nullptr == column_map || !column_map->is_valid())) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("column_map is invalid", KR(ret), KP(micro_block_data), KP(column_map));
  } else {
    if (backup_version == ObTableLoadBackupVersion::V_1_4 || backup_version == ObTableLoadBackupVersion::V_2_X_LOG || backup_version == ObTableLoadBackupVersion::V_2_X_PHY) {
      ObFlatRowReaderV1 *row_reader = nullptr;
      if (OB_ISNULL(row_reader_ = row_reader = OB_NEWx(ObFlatRowReaderV1, &allocator_))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
        LOG_WARN("fail to new ObFlatRowReaderV1", KR(ret));
      }
    } else {
      ObFlatRowReaderV2 *row_reader = nullptr;
      if (OB_ISNULL(row_reader_ = row_reader = OB_NEWx(ObFlatRowReaderV2, &allocator_))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
        LOG_WARN("fail to new ObFlatRowReaderV2", KR(ret));
      }
    }
    if (OB_FAIL(ret)) {
      if (nullptr != row_reader_) {
        row_reader_->~ObIRowReader();
        allocator_.free(row_reader_);
        row_reader_ = nullptr;
      }
    } else {
      backup_version_ = backup_version;
      column_map_ = column_map;
      const char *buf = micro_block_data->get_buf();
      const int64_t buf_size = micro_block_data->get_buf_size();
      block_header_ = reinterpret_cast<const ObMicroBlockHeader*>(buf);
      if (OB_UNLIKELY(buf_size < static_cast<int64_t>(sizeof(ObMicroBlockHeader)))) {
        ret = OB_BUF_NOT_ENOUGH;
        LOG_WARN("buf not enough for micro block header", KR(ret), K(buf_size));
      } else if (OB_UNLIKELY(block_header_->header_size_ < 0 ||
                             block_header_->header_size_ > buf_size ||
                             block_header_->row_count_ < 0 ||
                             block_header_->row_index_offset_ < 0 ||
                             block_header_->row_index_offset_ > buf_size ||
                             (static_cast<int64_t>(block_header_->row_count_) + 1) * static_cast<int64_t>(sizeof(int32_t))
                                 > buf_size - block_header_->row_index_offset_)) {
        ret = OB_INVALID_DATA;
        LOG_WARN("invalid micro block header", KR(ret), K(buf_size), KPC(block_header_));
      } else {
        data_begin_ = buf + block_header_->header_size_;
        index_data_ = reinterpret_cast<const int32_t *>(buf + block_header_->row_index_offset_);
        row_data_size_ = buf_size - block_header_->header_size_;
        is_inited_ = true;
      }
    }
  }
  return ret;
}

int ObMicroBlockReader::get_row(const int64_t idx, ObNewRow &row)
{
  int ret = OB_SUCCESS;
  if (IS_NOT_INIT) {
    ret = OB_NOT_INIT;
    LOG_WARN("not init", KR(ret), KP(this));
  } else if (OB_UNLIKELY(idx < 0 || idx > block_header_->row_count_ || !row.is_valid())) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid argument", KR(ret), K(idx), K(block_header_->row_count_), K(row));
  } else if (idx == block_header_->row_count_) {
    ret = OB_ITER_END;
  } else if (OB_UNLIKELY(index_data_[idx + 1] > row_data_size_)) {
    ret = OB_INVALID_DATA;
    LOG_WARN("row is out of micro block", KR(ret), K(idx), K(index_data_[idx]), K(index_data_[idx + 1]), K(row_data_size_));
  } else if (OB_FAIL(row_reader_->read_row(data_begin_, index_data_[idx + 1], index_data_[idx], backup_version_, column_map_, allocator_, row))) {
    LOG_WARN("row reader read row failed", KR(ret));
  }
  return ret;
}

} // table_load_backup
} // namespace observer
} // namespace oceanbase
