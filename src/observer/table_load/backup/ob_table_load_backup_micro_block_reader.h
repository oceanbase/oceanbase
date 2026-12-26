/**
 * Copyright (c) 2023 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once
#include "observer/table_load/backup/ob_table_load_backup_imicro_block_reader.h"

namespace oceanbase
{
namespace observer
{
namespace table_load_backup
{

class ObMicroBlockReader : public ObIMicroBlockReader
{
public:
  ObMicroBlockReader();
  virtual ~ObMicroBlockReader();
  int init(const ObMicroBlockData *micro_block_data,
           const ObTableLoadBackupVersion &backup_version,
           const ObIColumnMap *column_map) override;
  void reset() override;
  int get_row(const int64_t idx, common::ObNewRow &row) override;
protected:
  common::ObArenaAllocator allocator_;
  ObTableLoadBackupVersion backup_version_;
  const ObIColumnMap *column_map_;
  ObIRowReader *row_reader_;
  const ObMicroBlockHeader *block_header_;
  const char *data_begin_;
  const int32_t *index_data_;
  int64_t row_data_size_; // size of the buffer starting from data_begin_
  bool is_inited_;
};

} // table_load_backup
} // namespace observer
} // namespace oceanbase
