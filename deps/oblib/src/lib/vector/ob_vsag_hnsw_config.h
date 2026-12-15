/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#ifndef OCEANBASE_LIB_VECTOR_OB_VSAG_HNSW_CONFIG_H_
#define OCEANBASE_LIB_VECTOR_OB_VSAG_HNSW_CONFIG_H_

#include "ob_vsag_adaptor.h"

namespace oceanbase
{
namespace common
{
namespace obvsag
{
int64_t get_hnsw_ef_construction(VectorIndexPtr index_handler);
} // namespace obvsag
} // namespace common
} // namespace oceanbase

#endif
