/**
 * Copyright (c) 2024 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#define USING_LOG_PREFIX LIB

#include <gtest/gtest.h>
#include <algorithm>
#include <cmath>
#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>
#include "lib/vector/ob_vector_util.h"
#include "lib/utility/ob_macro_utils.h"
#include "lib/oblog/ob_log.h"
#include "vsag/vsag.h"
#include "vsag/errors.h"
#include "vsag/dataset.h"
#include "vsag/search_param.h"
#include "vsag/index.h"
#include "vsag/options.h"
#include "vsag/factory.h"
#include "roaring/roaring64.h"

namespace oceanbase
{
namespace common
{

using namespace vsag;
class TestVsagAdaptor : public ::testing::Test
{
public:
  TestVsagAdaptor(): logger_() {}
  ~TestVsagAdaptor() {}

  virtual void SetUp();
  virtual void TearDown() {}

private:
  obvectorutil::ObVsagLogger logger_;
  // disallow copy
  DISALLOW_COPY_AND_ASSIGN(TestVsagAdaptor);
};

void TestVsagAdaptor::SetUp()
{
  obvsag::set_logger(&logger_);
}

class DefaultVsagAllocator : public vsag::Allocator
{
public:
  constexpr static int64_t MEM_PTR_HEAD_SIZE = sizeof(int64_t);
  DefaultVsagAllocator() = default;
  virtual ~DefaultVsagAllocator() = default;

  DefaultVsagAllocator(const DefaultVsagAllocator&) = delete;
  DefaultVsagAllocator(DefaultVsagAllocator&&) = delete;

public:
  std::string Name() override { return "DefaultVsagAllocator"; }

  void* Allocate(size_t size) override;

  void Deallocate(void* p) override;

  void* Reallocate(void* p, size_t size) override;


  int64_t total_{0};
};

void* DefaultVsagAllocator::Allocate(size_t size)
{
  void *ret_ptr = nullptr;
  if (size != 0) {
    int64_t actual_size = MEM_PTR_HEAD_SIZE + size;
    void *ptr = malloc(actual_size);
    if (nullptr != ptr) {
      // total_ += size;
      ATOMIC_AAF(&total_, actual_size);
      *(int64_t*)ptr = actual_size;
      ret_ptr = (char*)ptr + MEM_PTR_HEAD_SIZE;
    }
    // if (total_ < 0) abort();
    // LOG_INFO("allocate memoery", KP(this), KP(ptr), K(size), K(total_));
  }
  if (size != 0 && nullptr == ret_ptr) {
    abort();
  }
  return ret_ptr;
}

void DefaultVsagAllocator::Deallocate(void* p)
{
  if (nullptr != p) {
    void *size_ptr = (char*)p - MEM_PTR_HEAD_SIZE;
    int64_t size = *(int64_t *)size_ptr;
    // total_ -= size;
    ATOMIC_SAF(&total_, size);
    free((char*)p - MEM_PTR_HEAD_SIZE);
    // if (total_ < 0) abort();
    // LOG_INFO("free memoery", KP(this), KP(p), K(size), K(total_));
    p = nullptr;
  }
}

void* DefaultVsagAllocator::Reallocate(void* p, size_t size)
{
  void *new_ptr = nullptr;
  if (size == 0) {
    if (nullptr != p) {
      Deallocate(p);
      p = nullptr;
    }
  } else if (nullptr == p) {
    new_ptr = Allocate(size);
  } else {
    void *size_ptr = (char*)p - MEM_PTR_HEAD_SIZE;
    int64_t old_size = *(int64_t *)size_ptr - MEM_PTR_HEAD_SIZE;
    if (old_size >= size) {
      new_ptr = p;
    } else {
      new_ptr = Allocate(size);
      if (nullptr == new_ptr || nullptr == p) {
      } else {
        memcpy(new_ptr, p, old_size);
        Deallocate(p);
        p = nullptr;
      }
    }
  }
  return new_ptr;
}


class TestFilter : public obvsag::FilterInterface
{
public:
  TestFilter(roaring::api::roaring64_bitmap_t *bitmap) : bitmap_(bitmap) {}
  ~TestFilter() {}
  bool test(int64_t id) override { return roaring::api::roaring64_bitmap_contains(bitmap_, id); }
  bool test(const char* data) override { return true; }
public:
  roaring::api::roaring64_bitmap_t* bitmap_;
};

TEST_F(TestVsagAdaptor, test_hnsw)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = nullptr;
  int dim = 1536;
  int max_degree = 16;
  int ef_search = 200;
  int ef_construction = 100;
  DefaultVsagAllocator default_allocator;
  const char* const METRIC_L2 = "l2";
  const char* const METRIC_IP = "ip";

  const char* const DATATYPE_FLOAT32 = "float32";
  void * test_ptr = default_allocator.Allocate(10);
  ASSERT_EQ(0, obvsag::create_index(index_handler,
                                                    obvsag::HNSW_TYPE,
                                                    DATATYPE_FLOAT32,
                                                    METRIC_L2,
                                                    dim,
                                                    max_degree,
                                                    ef_construction,
                                                    ef_search,
                                                    &default_allocator));
  int num_vectors = 10000;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng;
  rng.seed(47);
  std::uniform_real_distribution<> distrib_real;
  for (int64_t i = 0; i < num_vectors; ++i) {
      ids[i] = i;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
      vectors[i] = distrib_real(rng);
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors));

  int64_t num_size = 0;
  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  std::cout<<"after add index, size is "<< num_size <<std::endl;

  int inc_num = 10000;
  auto inc = new float[dim * inc_num];
  for (int64_t i = 0; i < dim * inc_num; ++i) {
      inc[i] = distrib_real(rng);
  }
  auto ids2 = new int64_t[inc_num];
  for (int64_t i = 0; i < inc_num; ++i) {
      ids2[i] = i + num_vectors;
  }

  ASSERT_EQ(0, obvsag::add_index(index_handler, inc, ids2, dim,inc_num));
  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  std::cout<<"after add index, size is "<< num_size <<std::endl;

  const float* result_dist;
  const int64_t* result_ids;
  int64_t result_size = 0;

  roaring::api::roaring64_bitmap_t* r1 = roaring::api::roaring64_bitmap_create();
  TestFilter testfilter(r1);
  const char *extra_info = nullptr;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 10,
                                                result_dist,result_ids,result_size,
                                                100, false/*need_extra_info*/, extra_info, &testfilter, false, false, nullptr, 1));
  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);
  roaring64_bitmap_add_range(r1, 0, 19800);

  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 10,
                                                result_dist,result_ids,result_size,
                                                100, false/*need_extra_info*/, extra_info, &testfilter, false, false, nullptr, 0.01));
  ASSERT_EQ(nullptr, extra_info);
  // const float *distances;
  // ret_knn_search = obvsag::cal_distance_by_id(index_handler, vectors+dim*(num_vectors-1), result_ids, result_size, distances);
  for (int i = 0; i < result_size; i++) {
      std::cout << "result: " << result_ids[i] << " " << result_dist[i] << std::endl;
      // std::cout << "calres: " << result_ids[i] << " " << distances[i] << std::endl;
  }
  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);
  obvsag::delete_index(index_handler);
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

// Build with raw vsag::Factory (hard-coded hgraph JSON), serialize, then obvsag::fdeserialize and knn search.
TEST_F(TestVsagAdaptor, test_vsag_direct_build_serialize_ob_deserialize_query)
{
  ASSERT_TRUE(obvsag::is_init());
  DefaultVsagAllocator default_allocator;
  const char *const DATATYPE_FLOAT32 = "float32";
  const char *const METRIC_L2 = "l2";
  const int dim = 64;
  const int max_degree = 16;
  const int ef_search = 200;
  const int ef_construction = 100;
  void *test_ptr = default_allocator.Allocate(10);

  // Matches obvsag::create_index for HGRAPH_TYPE: max_degree doubled in param (16 -> 32); store_raw_vector
  // as in construct_vsag_create_param for HGRAPH_TYPE.
  const char *const k_hgraph_create_json =
      "{\"dim\":64,\"dtype\":\"float32\",\"metric_type\":\"l2\",\"use_old_serial_format\":true,"
      "\"index_param\":{\"ef_construction\":100,\"max_degree\":32,"
      "\"base_quantization_type\":\"fp32\",\"build_thread_count\":0}}";

  // Use vsag default allocator for the temporary built index so DefaultVsagAllocator accounting only
  // tracks the ob_handler path (reset + delete_index balance Release in this unittest).
  auto vs_idx_result = vsag::Factory::CreateIndex(
      "hgraph", std::string(k_hgraph_create_json), nullptr);
  ASSERT_TRUE(vs_idx_result.has_value());
  std::shared_ptr<vsag::Index> vs_index = vs_idx_result.value();

  const int num_vectors = 500;
  auto ids = new int64_t[num_vectors];
  auto vecs = new float[dim * num_vectors];
  std::mt19937 rng(47);
  std::uniform_real_distribution<> distrib_real;
  for (int i = 0; i < num_vectors; ++i) {
    ids[i] = i;
  }
  for (int i = 0; i < dim * num_vectors; ++i) {
    vecs[i] = distrib_real(rng);
  }

  vsag::DatasetPtr dataset = vsag::Dataset::Make();
  dataset->Dim(dim)
      ->NumElements(num_vectors)
      ->Ids(ids)
      ->Float32Vectors(vecs)
      ->Owner(false);
  auto build_result = vs_index->Build(dataset);
  ASSERT_TRUE(build_result.has_value());
  ASSERT_TRUE(build_result.value().empty());

  std::stringstream serialized;
  auto ser_result = vs_index->Serialize(serialized);
  ASSERT_TRUE(ser_result.has_value());
  vs_index.reset();

  obvsag::VectorIndexPtr ob_handler = nullptr;
  ASSERT_EQ(0, obvsag::create_index(ob_handler,
      obvsag::HGRAPH_TYPE,
      DATATYPE_FLOAT32,
      METRIC_L2,
      dim,
      max_degree,
      ef_construction,
      ef_search,
      &default_allocator));
  serialized.seekg(0, std::ios::beg);
  ASSERT_EQ(0, obvsag::fdeserialize(ob_handler, serialized));

  int64_t num_size = 0;
  ASSERT_EQ(0, obvsag::get_index_number(ob_handler, num_size));
  ASSERT_EQ(num_vectors, num_size);

  const float *result_dist = nullptr;
  const int64_t *result_ids = nullptr;
  int64_t result_size = 0;
  const char *extra_info = nullptr;
  ASSERT_EQ(0, obvsag::knn_search(
      ob_handler, vecs, dim, 10, result_dist, result_ids, result_size, ef_search,
      false, extra_info, nullptr, false, false, static_cast<void *>(&default_allocator)));
  ASSERT_GT(result_size, 0);
  EXPECT_EQ(0, result_ids[0]);

  default_allocator.Deallocate((void *)result_ids);
  default_allocator.Deallocate((void *)result_dist);
  obvsag::delete_index(ob_handler);
  delete[] ids;
  delete[] vecs;
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

// Expected JSON follows ob_vsag_adaptor.cpp construct_vsag_create_param / create_index call convention:
// store_raw_vector defaults false from create_index; use_reorder is true (last argument).
TEST_F(TestVsagAdaptor, test_construct_vsag_create_param_hnsw_family)
{
  const char *dtype = "float32";
  const char *metric = "l2";
  const int dim = 128;
  const int max_degree = 32;
  const int ef_construction = 100;
  const int ef_search = 200;
  char buf[1024];

  memset(buf, 0, sizeof(buf));
  ASSERT_EQ(
      0,
      obvsag::construct_vsag_create_param(static_cast<uint8_t>(obvsag::HNSW_TYPE),
          dtype,
          metric,
          dim,
          max_degree,
          ef_construction,
          ef_search,
          nullptr,
          0,
          static_cast<int16_t>(0),
          static_cast<int16_t>(32),
          false,
          false,
          true,
          buf));
  EXPECT_STREQ(
      "{\"dim\":128,\"dtype\":\"float32\",\"metric_type\":\"l2\",\"use_old_serial_format\":true,"
      "\"hnsw\":{\"ef_construction\":100,\"ef_search\":200,\"max_degree\":32}}",
      buf);

  memset(buf, 0, sizeof(buf));
  ASSERT_EQ(
      0,
      obvsag::construct_vsag_create_param(static_cast<uint8_t>(obvsag::HGRAPH_TYPE),
          dtype,
          metric,
          dim,
          max_degree,
          ef_construction,
          ef_search,
          nullptr,
          0,
          static_cast<int16_t>(0),
          static_cast<int16_t>(32),
          false,
          false,
          true,
          buf));
  EXPECT_STREQ(
      "{\"dim\":128,\"dtype\":\"float32\",\"metric_type\":\"l2\",\"use_old_serial_format\":true,"
      "\"index_param\":{\"ef_construction\":100,\"max_degree\":32,"
      "\"base_quantization_type\":\"fp32\",\"build_thread_count\":0,\"label_remap_type\":\"robin\"}}",
      buf);

  memset(buf, 0, sizeof(buf));
  ASSERT_EQ(
      0,
      obvsag::construct_vsag_create_param(static_cast<uint8_t>(obvsag::HNSW_SQ_TYPE),
          dtype,
          metric,
          dim,
          max_degree,
          ef_construction,
          ef_search,
          nullptr,
          0,
          static_cast<int16_t>(0),
          static_cast<int16_t>(32),
          false,
          false,
          true,
          buf));
  EXPECT_STREQ(
      "{\"dim\":128,\"dtype\":\"float32\",\"metric_type\":\"l2\",\"use_old_serial_format\":true,"
      "\"index_param\":{\"ef_construction\":100,\"max_degree\":32,\"base_quantization_type\":\"sq8\","
      "\"build_thread_count\":0,\"label_remap_type\":\"robin\"}}",
      buf);

  memset(buf, 0, sizeof(buf));
  ASSERT_EQ(
      0,
      obvsag::construct_vsag_create_param(static_cast<uint8_t>(obvsag::HNSW_BQ_TYPE),
          dtype,
          metric,
          dim,
          max_degree,
          ef_construction,
          ef_search,
          nullptr,
          0,
          static_cast<int16_t>(0),
          static_cast<int16_t>(32),
          true,
          false,
          true,
          buf));
  EXPECT_STREQ(
      "{\"dim\":128,\"dtype\":\"float32\",\"metric_type\":\"l2\",\"use_old_serial_format\":true,"
      "\"index_param\":{\"ef_construction\":100,\"max_degree\":32,\"base_quantization_type\":\"rabitq\","
      "\"build_thread_count\":0,\"label_remap_type\":\"robin\",\"use_reorder\":true,\"ignore_reorder\":true,"
      "\"precise_quantization_type\":\"fp32\",\"precise_io_type\":\"block_memory_io\","
      "\"rabitq_bits_per_dim_query\":32,\"rabitq_use_fht\":true}}",
      buf);
      ASSERT_EQ(
        0,
        obvsag::construct_vsag_create_param(static_cast<uint8_t>(obvsag::HNSW_BQ_TYPE),
            dtype,
            metric,
            dim,
            max_degree,
            ef_construction,
            ef_search,
            nullptr,
            0,
            static_cast<int16_t>(0),
            static_cast<int16_t>(32),
            false,
            false,
            false ,
            buf));
    EXPECT_STREQ(
        "{\"dim\":128,\"dtype\":\"float32\",\"metric_type\":\"l2\",\"use_old_serial_format\":true,"
        "\"index_param\":{\"ef_construction\":100,\"max_degree\":32,\"base_quantization_type\":\"rabitq\","
        "\"build_thread_count\":0,\"label_remap_type\":\"robin\","
        "\"precise_quantization_type\":\"fp32\",\"precise_io_type\":\"block_memory_io\","
        "\"rabitq_bits_per_dim_query\":32,\"rabitq_use_fht\":false}}",
        buf);
}

TEST_F(TestVsagAdaptor, test_hnswsq)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = nullptr;
  int dim = 128;
  int max_degree = 16;
  int ef_search = 200;
  int ef_construction = 100;
  DefaultVsagAllocator default_allocator;
  const char* const METRIC_L2 = "l2";
  const char* const METRIC_IP = "ip";

  const char* const DATATYPE_FLOAT32 = "float32";
  void * test_ptr = default_allocator.Allocate(10);
  ASSERT_EQ(0, obvsag::create_index(index_handler,
                                                    obvsag::HNSW_SQ_TYPE,
                                                    DATATYPE_FLOAT32,
                                                    METRIC_L2,
                                                    dim,
                                                    max_degree,
                                                    ef_construction,
                                                    ef_search,
                                                    &default_allocator));
  int num_vectors = 10000;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng;
  rng.seed(47);
  std::uniform_real_distribution<> distrib_real;
  for (int64_t i = 0; i < num_vectors; ++i) {
      ids[i] = i + num_vectors*10;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
      vectors[i] = distrib_real(rng);
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors));

  int64_t num_size = 0;
  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  std::cout<<"after add index, size is "<< num_size <<std::endl;

  const float* result_dist;
  const int64_t* result_ids;
  int64_t result_size = 0;
  auto query_vector = new float[dim];
  for (int64_t i = 0; i < dim; ++i) {
      query_vector[i] = distrib_real(rng);
  }

  roaring::api::roaring64_bitmap_t* r1 = roaring::api::roaring64_bitmap_create();

  roaring::api::roaring64_bitmap_add(r1, 18);
  roaring::api::roaring64_bitmap_add(r1, 1169);
  roaring::api::roaring64_bitmap_add(r1, 1285);
  std::cout << "before search" << std::endl;
  TestFilter testfilter(r1);
  const char *extra_info = nullptr;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, query_vector, dim, 10,
                                                result_dist,result_ids,result_size,
                                                100, false/*need_extra_info*/, extra_info, &testfilter));

  for (int i = 0; i < result_size; i++) {
      std::cout << "result: " << result_ids[i] << " " << result_dist[i] << std::endl;
  }

  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);

  int inc_num = 1000;
  auto inc = new float[dim * inc_num];
  for (int64_t i = 0; i < dim * inc_num; ++i) {
      inc[i] = distrib_real(rng);
  }
  auto ids2 = new int64_t[inc_num];
  for (int64_t i = 0; i < inc_num; ++i) {
      ids2[i] = i + num_vectors*100;
  }

  // const std::string dir = "./";
  // int ret_serialize_single = obvsag::serialize(index_handler,dir);
  // int ret_deserilize_single_bin =
  //                 obvsag::deserialize_bin(index_handler,dir);
  // ret_knn_search = obvsag::knn_search(index_handler, query_vector, dim, 10,
  //                                              result_dist,result_ids,result_size,
  //                                              100, r1);
  // for (int i = 0; i < result_size; i++) {
  //     std::cout << "result: " << result_ids[i] << " " << result_dist[i] << std::endl;
  // }
  obvsag::delete_index(index_handler);
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

TEST_F(TestVsagAdaptor, test_hgraph_extra_info)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = NULL;
  int dim = 1536;
  int max_degree = 16;
  int ef_search = 200;
  int ef_construction = 100;
  DefaultVsagAllocator default_allocator;
  const char* const METRIC_L2 = "l2";
  const char* const METRIC_IP = "ip";

  const char* const DATATYPE_FLOAT32 = "float32";
  void * test_ptr = default_allocator.Allocate(10);
  int extra_info_sz = 32;
  std::cout<<"test create_index: "<<std::endl;
  ASSERT_EQ(0, obvsag::create_index(index_handler,
                                                    obvsag::HGRAPH_TYPE,
                                                    DATATYPE_FLOAT32,
                                                    METRIC_L2,
                                                    dim,
                                                    max_degree,
                                                    ef_construction,
                                                    ef_search,
                                                    &default_allocator,
                                                    extra_info_sz));

  int num_vectors = 10000;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng;
  rng.seed(47);
  std::uniform_real_distribution<> distrib_real;
  for (int64_t i = 0; i < num_vectors; ++i) {
      ids[i] = i;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
      vectors[i] = distrib_real(rng);
  }
  std::cout<<"test build_index: "<<std::endl;
  char extra_infos[extra_info_sz * num_vectors];
  for (int i = 0; i < extra_info_sz * num_vectors; i++) {
      extra_infos[i] = rand() % 9 + '0';
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors, extra_infos));

  int64_t num_size = 0;
  std::cout<<"test get_index_number: "<<std::endl;
  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  std::cout<<"after add index, size is "<< num_size <<std::endl;

  int inc_num = 10000;
  auto inc = new float[dim * inc_num];
  for (int64_t i = 0; i < dim * inc_num; ++i) {
      inc[i] = distrib_real(rng);
  }
  auto ids2 = new int64_t[inc_num];
  for (int64_t i = 0; i < inc_num; ++i) {
      ids2[i] = i + num_vectors;
  }

  std::cout<<"test add_index: "<<std::endl;
  char extra_info[extra_info_sz];
  for (int i = 0; i < extra_info_sz; i++) {
      extra_info[i] = rand() % 9 + '0';
  }
  ASSERT_EQ(0, obvsag::add_index(index_handler, inc, ids2, dim,inc_num, extra_info));
  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  std::cout<<"after add index, size is "<< num_size <<std::endl;

  const float* result_dist;
  const int64_t* result_ids;
  int64_t result_size = 0;

  roaring::api::roaring64_bitmap_t* r1 = roaring::api::roaring64_bitmap_create();
  const char *extra_info_search = nullptr;
  TestFilter testfilter(r1);
  std::cout<<"test knn_search: "<<std::endl;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 10,
                                                result_dist,result_ids,result_size,
                                                100, true/*need_extra_info*/, extra_info_search, &testfilter));
  std::string s1(extra_info_search, extra_info_search + extra_info_sz);
  std::cout << s1 << std::endl;
  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);
  default_allocator.Deallocate((void*)extra_info_search);
  roaring64_bitmap_add_range(r1, 0, 19800);

  std::cout<<"test knn_search2: "<<std::endl;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 10,
                                                result_dist,result_ids,result_size,
                                                100, true/*need_extra_info*/, extra_info_search, &testfilter));
  std::string s2(extra_info_search, extra_info_search + extra_info_sz);
  std::cout << s2 << std::endl;
  const float *distances = nullptr;
  ASSERT_EQ(0, obvsag::cal_distance_by_id(index_handler, vectors+dim*(num_vectors-1), result_ids, result_size, distances));
  for (int i = 0; i < result_size; i++) {
      std::cout << "result: " << result_ids[i] << " " << result_dist[i] << std::endl;
      std::cout << "calres: " << result_ids[i] << " " << distances[i] << std::endl;
  }
  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);
  default_allocator.Deallocate((void*)extra_info_search);
  default_allocator.Deallocate((void*)distances);
  obvsag::delete_index(index_handler);
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

TEST_F(TestVsagAdaptor, test_hgraph_iter_filter)
{
  std::cout<<"test hgraph_iter_filter_example: "<<std::endl;
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = NULL;
  int dim = 1536;
  int max_degree = 16;
  int ef_search = 200;
  int ef_construction = 100;
  DefaultVsagAllocator default_allocator;
  const char* const METRIC_L2 = "l2";
  const char* const METRIC_IP = "ip";

  const char* const DATATYPE_FLOAT32 = "float32";
  void * test_ptr = default_allocator.Allocate(10);
  ASSERT_EQ(0, obvsag::create_index(index_handler,
                                                    obvsag::HNSW_SQ_TYPE,
                                                    DATATYPE_FLOAT32,
                                                    METRIC_L2,
                                                    dim,
                                                    max_degree,
                                                    ef_construction,
                                                    ef_search,
                                                    &default_allocator));

  int num_vectors = 10000;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng;
  rng.seed(47);
  std::uniform_real_distribution<> distrib_real;
  for (int64_t i = 0; i < num_vectors; ++i) {
      ids[i] = i;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
      vectors[i] = distrib_real(rng);
  }

  int inc_num = 10000;
  auto inc = new float[dim * inc_num];
  for (int64_t i = 0; i < dim * inc_num; ++i) {
      inc[i] = distrib_real(rng);
  }
  auto ids2 = new int64_t[inc_num];
  for (int64_t i = 0; i < inc_num; ++i) {
      ids2[i] = i + num_vectors;
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors));
  ASSERT_EQ(0, obvsag::add_index(index_handler, inc, ids2, dim,inc_num));

  const float* result_dist;
  const int64_t* result_ids;
  int64_t result_size = 0;

  // vsag::IteratorContext *filter_ctx = nullptr;
  void *iter_ctx = nullptr;

  roaring::api::roaring64_bitmap_t* r1 = roaring::api::roaring64_bitmap_create();
  roaring64_bitmap_add_range(r1, 0, 500);
  TestFilter testfilter(r1);
  const float *distances;
  const char* extra_infos = nullptr;

  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 10,
                                                result_dist,result_ids,result_size,
                                                100, false, extra_infos, &testfilter, false, false, 0.97, iter_ctx, false));
  ASSERT_NE(nullptr, iter_ctx);
  ASSERT_EQ(0, obvsag::cal_distance_by_id(index_handler, vectors+dim*(num_vectors-1), result_ids, result_size, distances));
  std::cout << "-------- result1: --------" << std::endl;
  for (int i = 0; i < result_size; i++) {
      std::cout << "result: " << result_ids[i] << " " << result_dist[i] << std::endl;
      std::cout << "calres: " << result_ids[i] << " " << distances[i] << std::endl;
  }
  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);
  default_allocator.Deallocate((void*)distances);

  const float *distances2;
  const float* result_dist2;
  const int64_t* result_ids2;
  int64_t result_size2 = 0;
  std::cout << "-------- result2: --------" << std::endl;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 10,
                                                result_dist2,result_ids2,result_size2,
                                                100, false, extra_infos, &testfilter, false, false, 0.97, iter_ctx, false));
  ASSERT_EQ(0, obvsag::cal_distance_by_id(index_handler, vectors+dim*(num_vectors-1), result_ids2, result_size2, distances2));
  for (int i = 0; i < result_size2; i++) {
      std::cout << "result: " << result_ids2[i] << " " << result_dist2[i] << std::endl;
      std::cout << "calres: " << result_ids2[i] << " " << distances2[i] << std::endl;
  }

  default_allocator.Deallocate((void*)result_ids2);
  default_allocator.Deallocate((void*)result_dist2);
  default_allocator.Deallocate((void*)distances2);

  const float *distances3 = nullptr;
  const float* result_dist3 = nullptr;
  const int64_t* result_ids3 = nullptr;
  int64_t result_size3 = 0;
  std::cout << "-------- result3: --------" << std::endl;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 20,
                                                result_dist3,result_ids3,result_size3,
                                                100, false, extra_infos, &testfilter, false, false, 0.97, iter_ctx, true));
  ASSERT_EQ(0, obvsag::cal_distance_by_id(index_handler, vectors+dim*(num_vectors-1), result_ids3, result_size3, distances3));
  for (int i = 0; i < result_size3; i++) {
      std::cout << "result: " << result_ids3[i] << " " << result_dist3[i] << std::endl;
      std::cout << "calres: " << result_ids3[i] << " " << distances3[i] << std::endl;
  }
  default_allocator.Deallocate((void*)result_ids3);
  default_allocator.Deallocate((void*)result_dist3);
  default_allocator.Deallocate((void*)distances3);
  obvsag::delete_iter_ctx(iter_ctx);
  obvsag::delete_index(index_handler);
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

TEST_F(TestVsagAdaptor, test_hnsw_iter_filter)
{
  std::cout<<"test iter_filter_example: "<<std::endl;
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = NULL;
  int dim = 1536;
  int max_degree = 16;
  int ef_search = 200;
  int ef_construction = 100;
  DefaultVsagAllocator default_allocator;
  const char* const METRIC_L2 = "l2";
  const char* const METRIC_IP = "ip";

  const char* const DATATYPE_FLOAT32 = "float32";
  void * test_ptr = default_allocator.Allocate(10);
  ASSERT_EQ(0, obvsag::create_index(index_handler,
                                                    obvsag::HNSW_TYPE,
                                                    DATATYPE_FLOAT32,
                                                    METRIC_L2,
                                                    dim,
                                                    max_degree,
                                                    ef_construction,
                                                    ef_search,
                                                    &default_allocator));
  int num_vectors = 10000;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng;
  rng.seed(47);
  std::uniform_real_distribution<> distrib_real;
  for (int64_t i = 0; i < num_vectors; ++i) {
      ids[i] = i;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
      vectors[i] = distrib_real(rng);
  }

  int inc_num = 10000;
  auto inc = new float[dim * inc_num];
  for (int64_t i = 0; i < dim * inc_num; ++i) {
      inc[i] = distrib_real(rng);
  }
  auto ids2 = new int64_t[inc_num];
  for (int64_t i = 0; i < inc_num; ++i) {
      ids2[i] = i + num_vectors;
  }

  ASSERT_EQ(0, obvsag::add_index(index_handler, inc, ids2, dim,inc_num));

  const float* result_dist;
  const int64_t* result_ids;
  int64_t result_size = 0;

  // vsag::IteratorContext *filter_ctx = nullptr;
  void *iter_ctx = nullptr;

  roaring::api::roaring64_bitmap_t* r1 = roaring::api::roaring64_bitmap_create();
  roaring64_bitmap_add_range(r1, 0, 500);
  TestFilter testfilter(r1);
  const float *distances;
  const char* extra_infos = nullptr;

  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 10,
                                                result_dist,result_ids,result_size,
                                                100, false, extra_infos, &testfilter, false, false, 0.97, iter_ctx, false));
  ASSERT_NE(nullptr, iter_ctx);
  ASSERT_EQ(0, obvsag::cal_distance_by_id(index_handler, vectors+dim*(num_vectors-1), result_ids, result_size, distances));
  std::cout << "-------- result1: --------" << std::endl;
  for (int i = 0; i < result_size; i++) {
      std::cout << "result: " << result_ids[i] << " " << result_dist[i] << std::endl;
      std::cout << "calres: " << result_ids[i] << " " << distances[i] << std::endl;
  }
  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);
  default_allocator.Deallocate((void*)distances);

  const float *distances2;
  const float* result_dist2;
  const int64_t* result_ids2;
  int64_t result_size2 = 0;
  std::cout << "-------- result2: --------" << std::endl;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 10,
                                                result_dist2,result_ids2,result_size2,
                                                100, false, extra_infos, &testfilter, false, false, 0.97, iter_ctx, false));
  ASSERT_EQ(0, obvsag::cal_distance_by_id(index_handler, vectors+dim*(num_vectors-1), result_ids2, result_size2, distances2));
  for (int i = 0; i < result_size2; i++) {
      std::cout << "result: " << result_ids2[i] << " " << result_dist2[i] << std::endl;
      std::cout << "calres: " << result_ids2[i] << " " << distances2[i] << std::endl;
  }
  default_allocator.Deallocate((void*)result_ids2);
  default_allocator.Deallocate((void*)result_dist2);
  default_allocator.Deallocate((void*)distances2);

  const float *distances3;
  const float* result_dist3;
  const int64_t* result_ids3;
  int64_t result_size3 = 0;
  std::cout << "-------- result3: --------" << std::endl;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors+dim*(num_vectors-1), dim, 20,
                                                result_dist3,result_ids3,result_size3,
                                                100, false, extra_infos, &testfilter, false, false, 0.97, iter_ctx, true));
  ASSERT_EQ(0, obvsag::cal_distance_by_id(index_handler, vectors+dim*(num_vectors-1), result_ids3, result_size3, distances3));
  for (int i = 0; i < result_size3; i++) {
      std::cout << "result: " << result_ids3[i] << " " << result_dist3[i] << std::endl;
      std::cout << "calres: " << result_ids3[i] << " " << distances3[i] << std::endl;
  }
  default_allocator.Deallocate((void*)result_ids3);
  default_allocator.Deallocate((void*)result_dist3);
  default_allocator.Deallocate((void*)distances3);
  obvsag::delete_iter_ctx(iter_ctx);
  obvsag::delete_index(index_handler);
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

// Tune interface: null handler should return error
TEST_F(TestVsagAdaptor, test_tune_null_handler)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = nullptr;
  int ret = obvsag::tune_index(index_handler, obvsag::HGRAPH_TYPE);
  ASSERT_NE(0, ret);
}

TEST_F(TestVsagAdaptor, test_check_id_exist)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr null_handler = nullptr;
  bool exist = true;
  ASSERT_NE(0, obvsag::check_id_exist(null_handler, 0, exist));

  DefaultVsagAllocator default_allocator;
  void *test_ptr = default_allocator.Allocate(10);
  obvsag::VectorIndexPtr index_handler = nullptr;
  const char *const DATATYPE_FLOAT32 = "float32";
  const char *const METRIC_L2 = "l2";
  const int dim = 64;
  const int max_degree = 16;
  const int ef_search = 200;
  const int ef_construction = 100;
  ASSERT_EQ(0, obvsag::create_index(index_handler,
      obvsag::HGRAPH_TYPE,
      DATATYPE_FLOAT32,
      METRIC_L2,
      dim,
      max_degree,
      ef_construction,
      ef_search,
      &default_allocator));

  const int num_vectors = 100;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng(47);
  std::uniform_real_distribution<> distrib_real;
  for (int i = 0; i < num_vectors; ++i) {
    ids[i] = i;
  }
  for (int i = 0; i < dim * num_vectors; ++i) {
    vectors[i] = distrib_real(rng);
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors));

  int ret = obvsag::check_id_exist(index_handler, 0, exist);
  ASSERT_EQ(0, ret);
  EXPECT_TRUE(exist);
  ret = obvsag::check_id_exist(index_handler, static_cast<int64_t>(num_vectors), exist);
  ASSERT_EQ(0, ret);
  EXPECT_FALSE(exist);

  ret = obvectorutil::check_id_exist(index_handler, 0, exist);
  ASSERT_EQ(0, ret);
  EXPECT_TRUE(exist);
  ret = obvectorutil::check_id_exist(index_handler, static_cast<int64_t>(num_vectors), exist);
  ASSERT_EQ(0, ret);
  EXPECT_FALSE(exist);

  obvsag::delete_index(index_handler);
  delete[] ids;
  delete[] vectors;
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

TEST_F(TestVsagAdaptor, test_check_id_exist_hnsw)
{
  ASSERT_TRUE(obvsag::is_init());
  DefaultVsagAllocator default_allocator;
  void *test_ptr = default_allocator.Allocate(10);
  obvsag::VectorIndexPtr index_handler = nullptr;
  const char *const DATATYPE_FLOAT32 = "float32";
  const char *const METRIC_L2 = "l2";
  const int dim = 64;
  const int max_degree = 16;
  const int ef_search = 200;
  const int ef_construction = 100;
  ASSERT_EQ(0, obvsag::create_index(index_handler,
      obvsag::HNSW_TYPE,
      DATATYPE_FLOAT32,
      METRIC_L2,
      dim,
      max_degree,
      ef_construction,
      ef_search,
      &default_allocator));

  const int num_vectors = 100;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng(47);
  std::uniform_real_distribution<> distrib_real;
  for (int i = 0; i < num_vectors; ++i) {
    ids[i] = i;
  }
  for (int i = 0; i < dim * num_vectors; ++i) {
    vectors[i] = distrib_real(rng);
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors));

  bool exist = false;
  int ret = obvsag::check_id_exist(index_handler, 0, exist);
  ASSERT_EQ(0, ret);
  EXPECT_TRUE(exist);
  ret = obvsag::check_id_exist(index_handler, static_cast<int64_t>(num_vectors), exist);
  ASSERT_EQ(0, ret);
  EXPECT_FALSE(exist);

  ret = obvectorutil::check_id_exist(index_handler, 0, exist);
  ASSERT_EQ(0, ret);
  EXPECT_TRUE(exist);
  ret = obvectorutil::check_id_exist(index_handler, static_cast<int64_t>(num_vectors), exist);
  ASSERT_EQ(0, ret);
  EXPECT_FALSE(exist);

  obvsag::delete_index(index_handler);
  delete[] ids;
  delete[] vectors;
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

// Tune interface: HNSW_SQ index after build, tune should succeed
TEST_F(TestVsagAdaptor, test_tune_hnsw_sq)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = nullptr;
  int dim = 128;
  int max_degree = 16;
  int ef_search = 200;
  int ef_construction = 100;
  DefaultVsagAllocator default_allocator;
  const char* const METRIC_L2 = "l2";
  const char* const DATATYPE_FLOAT32 = "float32";
  void* test_ptr = default_allocator.Allocate(10);
  ASSERT_EQ(0, obvsag::create_index(index_handler,
      obvsag::HGRAPH_TYPE,
      DATATYPE_FLOAT32,
      METRIC_L2,
      dim,
      max_degree,
      ef_construction,
      ef_search,
      &default_allocator));
  int num_vectors = 1000;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng;
  rng.seed(47);
  std::uniform_real_distribution<> distrib_real;
  for (int64_t i = 0; i < num_vectors; ++i) {
    ids[i] = i;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
    vectors[i] = distrib_real(rng);
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors));
  int64_t num_size = 0;
  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  ASSERT_EQ(num_vectors, num_size);

  // tune_index(new_index_type): params built via construct_vsag_create_param inside obvsag
  ASSERT_EQ(0, obvsag::tune_index(index_handler, obvsag::HNSW_SQ_TYPE));

  const float* result_dist = nullptr;
  const int64_t* result_ids = nullptr;
  int64_t result_size = 0;
  const char* extra_info = nullptr;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors, dim, 5,
      result_dist, result_ids, result_size, ef_search,
      false /* need_extra_info */, extra_info));
  ASSERT_GT(result_size, 0);
  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);

  obvsag::delete_index(index_handler);
  default_allocator.Deallocate(test_ptr);
  delete[] ids;
  delete[] vectors;
  ASSERT_EQ(0, default_allocator.total_);
}

// Tune interface: HNSW_BQ index after build, tune should succeed
TEST_F(TestVsagAdaptor, test_tune_hnsw_bq)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = nullptr;
  int dim = 128;
  int max_degree = 16;
  int ef_search = 200;
  int ef_construction = 100;
  DefaultVsagAllocator default_allocator;
  const char* const METRIC_L2 = "l2";
  const char* const DATATYPE_FLOAT32 = "float32";
  void* test_ptr = default_allocator.Allocate(10);
  ASSERT_EQ(0, obvsag::create_index(index_handler,
      obvsag::HGRAPH_TYPE,
      DATATYPE_FLOAT32,
      METRIC_L2,
      dim,
      max_degree,
      ef_construction,
      ef_search,
      &default_allocator));
  int num_vectors = 1000;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng;
  rng.seed(47);
  std::uniform_real_distribution<> distrib_real;
  for (int64_t i = 0; i < num_vectors; ++i) {
    ids[i] = i;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
    vectors[i] = distrib_real(rng);
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors));
  int64_t num_size = 0;
  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  ASSERT_EQ(num_vectors, num_size);

  // tune_index(new_index_type): params built via construct_vsag_create_param inside obvsag
  ASSERT_EQ(0, obvsag::tune_index(index_handler, obvsag::HNSW_BQ_TYPE));

  const float* result_dist = nullptr;
  const int64_t* result_ids = nullptr;
  int64_t result_size = 0;
  const char* extra_info = nullptr;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, vectors, dim, 5,
      result_dist, result_ids, result_size, ef_search,
      false /* need_extra_info */, extra_info));
  ASSERT_GT(result_size, 0);
  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);

  obvsag::delete_index(index_handler);
  default_allocator.Deallocate(test_ptr);
  delete[] ids;
  delete[] vectors;
  ASSERT_EQ(0, default_allocator.total_);
}

// HGRAPH build -> tune to HNSW_BQ -> serialize -> new empty HNSW_BQ -> deserialize -> knn search
TEST_F(TestVsagAdaptor, test_tune_hnsw_bq_serialize_deserialize_query)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = nullptr;
  const int dim = 128;
  const int max_degree = 16;
  const int ef_search = 200;
  const int ef_construction = 100;
  DefaultVsagAllocator default_allocator;
  const char *const METRIC_L2 = "l2";
  const char *const DATATYPE_FLOAT32 = "float32";
  void *test_ptr = default_allocator.Allocate(10);

  ASSERT_EQ(0, obvsag::create_index(index_handler,
      obvsag::HGRAPH_TYPE,
      DATATYPE_FLOAT32,
      METRIC_L2,
      dim,
      max_degree,
      ef_construction,
      ef_search,
      &default_allocator));

  const int num_vectors = 1000;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng(47);
  std::uniform_real_distribution<> distrib_real;
  for (int64_t i = 0; i < num_vectors; ++i) {
    ids[i] = i;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
    vectors[i] = distrib_real(rng);
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors));
  int64_t num_size = 0;
  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  ASSERT_EQ(num_vectors, num_size);

  ASSERT_EQ(0, obvsag::tune_index(index_handler, obvsag::HNSW_BQ_TYPE));
  ASSERT_EQ(obvsag::HNSW_BQ_TYPE, obvsag::get_index_type(index_handler));

  std::stringstream serialized;
  ASSERT_EQ(0, obvsag::fserialize(index_handler, serialized));
  obvsag::delete_index(index_handler);
  index_handler = nullptr;

  ASSERT_EQ(0, obvsag::create_index(index_handler,
      obvsag::HNSW_BQ_TYPE,
      DATATYPE_FLOAT32,
      METRIC_L2,
      dim,
      max_degree,
      ef_construction,
      ef_search,
      &default_allocator));
  serialized.seekg(0, std::ios::beg);
  ASSERT_EQ(0, obvsag::fdeserialize(index_handler, serialized));

  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  ASSERT_EQ(num_vectors, num_size);

  const float *result_dist = nullptr;
  const int64_t *result_ids = nullptr;
  int64_t result_size = 0;
  const char *extra_info = nullptr;
  ASSERT_EQ(0, obvsag::knn_search(index_handler,
      vectors,
      dim,
      5,
      result_dist,
      result_ids,
      result_size,
      ef_search,
      false /* need_extra_info */,
      extra_info,
      nullptr,
      false,
      false,
      static_cast<void *>(&default_allocator)));
  ASSERT_GT(result_size, 0);
  default_allocator.Deallocate((void *)result_ids);
  default_allocator.Deallocate((void *)result_dist);

  obvsag::delete_index(index_handler);
  delete[] ids;
  delete[] vectors;
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

TEST_F(TestVsagAdaptor, test_hgraph_bq)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = NULL;
  int dim = 128;
  int max_degree = 16;
  int ef_search = 200;
  int ef_construction = 100;
  DefaultVsagAllocator default_allocator;
  const char* const METRIC_L2 = "l2";

  const char* const DATATYPE_FLOAT32 = "float32";
  void * test_ptr = default_allocator.Allocate(10);
  ASSERT_EQ(0, obvsag::create_index(index_handler,
                                                    obvsag::HNSW_BQ_TYPE,
                                                    DATATYPE_FLOAT32,
                                                    METRIC_L2,
                                                    dim,
                                                    max_degree,
                                                    ef_construction,
                                                    ef_search,
                                                    &default_allocator));

  int num_vectors = 10000;
  auto ids = new int64_t[num_vectors];
  auto vectors = new float[dim * num_vectors];
  std::mt19937 rng;
  rng.seed(47);
  std::uniform_real_distribution<> distrib_real;
  for (int64_t i = 0; i < num_vectors; ++i) {
      ids[i] = i + num_vectors*10;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
      vectors[i] = distrib_real(rng);
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors, ids, dim, num_vectors));

  int64_t num_size = 0;
  ASSERT_EQ(0, obvsag::get_index_number(index_handler, num_size));
  std::cout<<"after add index, size is "<< num_size << std::endl;

  const float* result_dist;
  const int64_t* result_ids;
  int64_t result_size = 0;
  auto query_vector = new float[dim];
  for (int64_t i = 0; i < dim; ++i) {
      query_vector[i] = distrib_real(rng);
  }

  roaring::api::roaring64_bitmap_t* r1 = roaring::api::roaring64_bitmap_create();

  roaring::api::roaring64_bitmap_add(r1, 18);
  roaring::api::roaring64_bitmap_add(r1, 1169);
  roaring::api::roaring64_bitmap_add(r1, 1285);
  std::cout << "before search" << std::endl;
  TestFilter testfilter(r1);
  const char *extra_info = nullptr;
  ASSERT_EQ(0, obvsag::knn_search(index_handler, query_vector, dim, 10,
                                                result_dist,result_ids,result_size,
                                                100, false/*need_extra_info*/, extra_info, &testfilter));

  for (int i = 0; i < result_size; i++) {
      std::cout << "result: " << result_ids[i] << " " << result_dist[i] << std::endl;
  }
  default_allocator.Deallocate((void*)result_ids);
  default_allocator.Deallocate((void*)result_dist);
  int inc_num = 1000;
  auto inc = new float[dim * inc_num];
  for (int64_t i = 0; i < dim * inc_num; ++i) {
      inc[i] = distrib_real(rng);
  }
  auto ids2 = new int64_t[inc_num];
  for (int64_t i = 0; i < inc_num; ++i) {
      ids2[i] = i + num_vectors*100;
  }
  obvsag::delete_index(index_handler);
  default_allocator.Deallocate(test_ptr);
  ASSERT_EQ(0, default_allocator.total_);
}

class TestFastRoaringFilter : public obvsag::FilterInterface
{
public:
  explicit TestFastRoaringFilter(roaring::api::roaring64_bitmap_t *bitmap)
      : bitmap_(bitmap), min_id_(~uint64_t(0)), max_id_(0)
  {
    if (bitmap_ != nullptr && roaring::api::roaring64_bitmap_get_cardinality(bitmap_) > 0) {
      min_id_ = roaring::api::roaring64_bitmap_minimum(bitmap_);
      max_id_ = roaring::api::roaring64_bitmap_maximum(bitmap_);
    }
  }
  bool test(int64_t id) override { return roaring::api::roaring64_bitmap_contains(bitmap_, static_cast<uint64_t>(id)); }
  bool test(const char *data) override { (void)data; return true; }
  void get_fast_filter_desc(obvsag::FastFilterDesc &desc) const override
  {
    desc.type_ = obvsag::FastFilterType::ROARING_BITMAP;
    desc.min_id_ = min_id_;
    desc.max_id_ = max_id_;
    desc.roaring_bitmap_ = bitmap_;
  }
private:
  roaring::api::roaring64_bitmap_t *bitmap_;
  uint64_t min_id_;
  uint64_t max_id_;
};

class TestFastDenseBitsetFilter : public obvsag::FilterInterface
{
public:
  TestFastDenseBitsetFilter(const uint8_t *byte_array, uint64_t base, uint64_t capacity)
      : byte_array_(byte_array), base_(base), capacity_(capacity) {}
  bool test(int64_t id) override
  {
    if (id < 0 || static_cast<uint64_t>(id) < base_) {
      return false;
    }
    const uint64_t idx = static_cast<uint64_t>(id) - base_;
    if (idx >= capacity_) {
      return false;
    }
    return (byte_array_[idx >> 3] & static_cast<uint8_t>(1U << (idx & 7))) != 0;
  }
  bool test(const char *data) override { (void)data; return true; }
  void get_fast_filter_desc(obvsag::FastFilterDesc &desc) const override
  {
    desc.type_ = obvsag::FastFilterType::BYTE_ARRAY;
    desc.base_ = base_;
    desc.capacity_ = capacity_;
    desc.byte_array_ = byte_array_;
  }
private:
  const uint8_t *byte_array_;
  uint64_t base_;
  uint64_t capacity_;
};

TEST_F(TestVsagAdaptor, test_fast_filter_equivalence)
{
  ASSERT_TRUE(obvsag::is_init());
  obvsag::VectorIndexPtr index_handler = nullptr;
  const int dim = 32;
  const int max_degree = 16;
  const int ef_search = 100;
  const int ef_construction = 100;
  const int num_vectors = 2000;
  const int64_t vid_base = 100;
  const int64_t topk = 50;
  DefaultVsagAllocator default_allocator;
  const char *const METRIC_L2 = "l2";
  const char *const DATATYPE_FLOAT32 = "float32";

  ASSERT_EQ(0, obvsag::create_index(index_handler,
                                    obvsag::HNSW_SQ_TYPE,
                                    DATATYPE_FLOAT32,
                                    METRIC_L2,
                                    dim,
                                    max_degree,
                                    ef_construction,
                                    ef_search,
                                    &default_allocator));

  std::vector<int64_t> ids(num_vectors);
  std::vector<float> vectors(dim * num_vectors);
  std::vector<float> query_vector(dim);
  std::mt19937 rng(47);
  std::uniform_real_distribution<float> distrib_real(0.0f, 1.0f);
  for (int64_t i = 0; i < num_vectors; ++i) {
    ids[i] = vid_base + i;
  }
  for (int64_t i = 0; i < dim * num_vectors; ++i) {
    vectors[i] = distrib_real(rng);
  }
  for (int i = 0; i < dim; ++i) {
    query_vector[i] = distrib_real(rng);
  }
  ASSERT_EQ(0, obvsag::build_index(index_handler, vectors.data(), ids.data(), dim, num_vectors));

  auto run_search = [&](void *filter, bool reverse_filter,
                        std::vector<int64_t> &out_ids, std::vector<float> &out_dists) {
    const float *result_dist = nullptr;
    const int64_t *result_ids = nullptr;
    const char *extra_info = nullptr;
    int64_t result_size = 0;
    ASSERT_EQ(0, obvsag::knn_search(index_handler, query_vector.data(), dim, topk,
                                    result_dist, result_ids, result_size,
                                    ef_search, false/*need_extra_info*/, extra_info,
                                    filter, reverse_filter, false, nullptr, 1.0f));
    if (result_size > 0) {
      out_ids.assign(result_ids, result_ids + result_size);
      out_dists.assign(result_dist, result_dist + result_size);
    } else {
      out_ids.clear();
      out_dists.clear();
    }
    default_allocator.Deallocate(const_cast<int64_t *>(result_ids));
    default_allocator.Deallocate(const_cast<float *>(result_dist));
  };

  auto build_dense_bitset = [](roaring::api::roaring64_bitmap_t *rb,
                               uint64_t &base, uint64_t &cap, std::vector<uint8_t> &buf) {
    base = roaring::api::roaring64_bitmap_minimum(rb);
    const uint64_t max_v = roaring::api::roaring64_bitmap_maximum(rb);
    cap = ((max_v - base + 1 + 7) / 8) * 8;
    buf.assign(cap / 8, 0);
    roaring::api::roaring64_iterator_t *it = roaring::api::roaring64_iterator_create(rb);
    while (roaring::api::roaring64_iterator_has_value(it)) {
      const uint64_t idx = roaring::api::roaring64_iterator_value(it) - base;
      buf[idx >> 3] |= static_cast<uint8_t>(1U << (idx & 7));
      roaring::api::roaring64_iterator_advance(it);
    }
    roaring::api::roaring64_iterator_free(it);
  };

  // 1. Blacklist (reverse_filter = false) and Whitelist (reverse_filter = true)
  roaring::api::roaring64_bitmap_t *rb = roaring::api::roaring64_bitmap_create();
  for (int64_t i = 0; i < num_vectors; i += 5) {
    roaring::api::roaring64_bitmap_add(rb, static_cast<uint64_t>(vid_base + i));
  }
  uint64_t dense_base = 0;
  uint64_t dense_cap = 0;
  std::vector<uint8_t> dense_buf;
  build_dense_bitset(rb, dense_base, dense_cap, dense_buf);

  TestFilter fallback_filter(rb);
  TestFastRoaringFilter fast_roaring_filter(rb);
  TestFastDenseBitsetFilter fast_dense_filter(dense_buf.data(), dense_base, dense_cap);

  for (bool reverse_filter : {false, true}) {
    std::vector<int64_t> ids_fb, ids_rb, ids_db;
    std::vector<float> dists_fb, dists_rb, dists_db;
    run_search(&fallback_filter, reverse_filter, ids_fb, dists_fb);
    run_search(&fast_roaring_filter, reverse_filter, ids_rb, dists_rb);
    run_search(&fast_dense_filter, reverse_filter, ids_db, dists_db);

    ASSERT_EQ(ids_fb, ids_rb);
    ASSERT_EQ(dists_fb, dists_rb);
    ASSERT_EQ(ids_fb, ids_db);
    ASSERT_EQ(dists_fb, dists_db);
    ASSERT_GT(ids_db.size(), static_cast<size_t>(0));
    for (int64_t vid : ids_db) {
      const bool in_rb = roaring::api::roaring64_bitmap_contains(rb, static_cast<uint64_t>(vid));
      ASSERT_EQ(reverse_filter, in_rb);
    }
  }
  roaring::api::roaring64_bitmap_free(rb);

  // 2. Empty roaring bitmap: blacklist matches nullptr, whitelist returns 0
  roaring::api::roaring64_bitmap_t *empty_rb = roaring::api::roaring64_bitmap_create();
  TestFilter empty_fb(empty_rb);
  TestFastRoaringFilter empty_fast(empty_rb);
  {
    std::vector<int64_t> ids_null, ids_fb, ids_fast;
    std::vector<float> dists_null, dists_fb, dists_fast;
    run_search(nullptr, false, ids_null, dists_null);
    run_search(&empty_fb, false, ids_fb, dists_fb);
    run_search(&empty_fast, false, ids_fast, dists_fast);
    ASSERT_EQ(ids_null, ids_fb);
    ASSERT_EQ(ids_null, ids_fast);

    std::vector<int64_t> wl_fb, wl_fast;
    std::vector<float> wl_dists_fb, wl_dists_fast;
    run_search(&empty_fb, true, wl_fb, wl_dists_fb);
    run_search(&empty_fast, true, wl_fast, wl_dists_fast);
    ASSERT_EQ(static_cast<size_t>(0), wl_fb.size());
    ASSERT_EQ(static_cast<size_t>(0), wl_fast.size());
  }
  roaring::api::roaring64_bitmap_free(empty_rb);

  // 3. Disjoint blacklist outside segment [vid_base, vid_base + num_vectors - 1]
  roaring::api::roaring64_bitmap_t *disjoint_rb = roaring::api::roaring64_bitmap_create();
  roaring::api::roaring64_bitmap_add(disjoint_rb, 5000);
  roaring::api::roaring64_bitmap_add(disjoint_rb, 5100);
  uint64_t dj_base = 0;
  uint64_t dj_cap = 0;
  std::vector<uint8_t> dj_buf;
  build_dense_bitset(disjoint_rb, dj_base, dj_cap, dj_buf);
  TestFastRoaringFilter dj_roaring(disjoint_rb);
  TestFastDenseBitsetFilter dj_dense(dj_buf.data(), dj_base, dj_cap);
  {
    std::vector<int64_t> ids_null, ids_rb, ids_db;
    std::vector<float> dists_null, dists_rb, dists_db;
    run_search(nullptr, false, ids_null, dists_null);
    run_search(&dj_roaring, false, ids_rb, dists_rb);
    run_search(&dj_dense, false, ids_db, dists_db);
    ASSERT_EQ(ids_null, ids_rb);
    ASSERT_EQ(ids_null, ids_db);
  }
  roaring::api::roaring64_bitmap_free(disjoint_rb);

  obvsag::delete_index(index_handler);
  ASSERT_EQ(0, default_allocator.total_);
}

}  // namespace common
}  // namespace oceanbase

int main(int argc, char **argv)
{
  ::testing::InitGoogleTest(&argc, argv);
  // system("rm -f test_vsag_adaptor.log");
  // OB_LOGGER.set_file_name("test_vsag_adaptor.log");
  OB_LOGGER.set_log_level("INFO");
  return RUN_ALL_TESTS();
}