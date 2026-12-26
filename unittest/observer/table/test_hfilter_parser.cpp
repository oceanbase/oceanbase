/**
 * Copyright (c) 2022 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#include "observer/table/ob_htable_filter_parser.h"
#include "observer/table/ob_htable_filters.h"
#include <gtest/gtest.h>
#include "lib/json/ob_json_print_utils.h"  // for SJ
#include <fstream>
using namespace oceanbase::common;
using namespace oceanbase::table;

class TestHFilterParser: public ::testing::Test
{
public:
  TestHFilterParser();
  virtual ~TestHFilterParser();
  virtual void SetUp();
  virtual void TearDown();
private:
  // disallow copy
  DISALLOW_COPY_AND_ASSIGN(TestHFilterParser);
protected:
  // function members
  void do_parse(const char *filter_cstr, std::ofstream &of_result, int64_t expect_error);
  bool is_prefix_equal(const char* tmp_file, const char* result_file);
  void is_equal_content(const char* tmp_file, const char* result_file);
};

TestHFilterParser::TestHFilterParser()
{
}

TestHFilterParser::~TestHFilterParser()
{
}

void TestHFilterParser::SetUp()
{
}

void TestHFilterParser::TearDown()
{
}

bool TestHFilterParser::is_prefix_equal(const char* tmp_file, const char* result_file)
{
  std::ifstream if_test(tmp_file);
  if_test.is_open();
  EXPECT_EQ(true, if_test.is_open());
  std::istream_iterator<std::string> it_test(if_test);
  std::ifstream if_expected(result_file);
  if_expected.is_open();
  EXPECT_EQ(true, if_expected.is_open());
  std::istream_iterator<std::string> it_expected(if_expected);
  return std::equal(it_test, std::istream_iterator<std::string>(), it_expected);
}

void TestHFilterParser::is_equal_content(const char* tmp_file, const char* result_file)
{
  bool is_equal = is_prefix_equal(tmp_file, result_file) & is_prefix_equal(result_file, tmp_file);
  _OB_LOG_RET(WARN, OB_SUCCESS, "result file is %s, expect file is %s, is_equal:%d", tmp_file, result_file, is_equal);
  if (is_equal) {
    std::remove(tmp_file);
  } else {
    fprintf(stdout, "The result files mismatched, you can choose to\n");
    fprintf(stdout, "diff -u %s %s\n", tmp_file, result_file);
  }
  EXPECT_EQ(true, is_equal);
}

void TestHFilterParser::do_parse(const char *filter_cstr, std::ofstream &of_result, int64_t expect_error)
{
  ObArenaAllocator allocator;
  ObHTableFilterParser parser;
  ASSERT_EQ(OB_SUCCESS, parser.init(&allocator));
  ObString filter_string = ObString::make_string(filter_cstr);
  int ret = OB_SUCCESS;
  _OB_LOG(INFO, "FILTER: >>>%.*s<<<", filter_string.length(), filter_string.ptr());
  hfilter::Filter *filter = NULL;
  ret = parser.parse_filter(filter_string, filter);
  if (OB_FAIL(ret)) {
    _OB_LOG(WARN, "failed to parse filter. msg=%s [%d.%d-%d.%d]", parser.error_msg_,
            parser.first_line_, parser.first_column_, parser.last_line_, parser.last_column_);
  }
  ASSERT_EQ(expect_error, -ret);
  if (NULL != filter){
    of_result << SJ(*filter) << std::endl;
  }
  parser.destroy();
}

TEST_F(TestHFilterParser, basic_test)
{
  const char* test_file = "./table/hfilter_parser.test";
  const char* result_file = "./table/hfilter_parser.result";
  const char* tmp_file = "./table/hfilter_parser.tmp";
  // run tests
  std::ifstream if_tests(test_file);
  ASSERT_TRUE(if_tests.is_open());
  std::ofstream of_result(tmp_file);
  ASSERT_TRUE(of_result.is_open());
  std::string line;
  int64_t case_id = 0;
  int64_t expect_error = 0;
  char *w = NULL;
  char *p = NULL;
  UNUSED(w);
  while (std::getline(if_tests, line)) {
    if (line.size() <= 0) continue;
    if (line.at(0) == '#') continue;
    if (strncmp(line.c_str(), "--error", strlen("--error")) == 0) {
      p = const_cast<char*>(line.c_str());
      w = strsep(&p, " ");
      expect_error = atol(p);
      continue;
    }
    of_result << "**************   Case "<< ++case_id << "   ***************" << std::endl;
    of_result << line << std::endl;
    ASSERT_NO_FATAL_FAILURE(do_parse(line.c_str(), of_result, expect_error));
    if (expect_error != 0) {
      expect_error = 0;
    }
  }
  of_result.close();
  // verify results
  is_equal_content(tmp_file, result_file);
}

typedef hfilter::ObPair<ObString, ObString> FuzzyKey;

static void check_fuzzy_next_row(const ObString &row,
                                 const ObString &key,
                                 const ObString &meta,
                                 bool is_reversed,
                                 const ObString &expected)
{
  ObArenaAllocator allocator;
  ObSEArray<FuzzyKey*, 1> keys;
  FuzzyKey pair(key, meta);
  ASSERT_EQ(OB_SUCCESS, keys.push_back(&pair));
  hfilter::RowTracker tracker(allocator, keys, is_reversed);
  ASSERT_EQ(OB_SUCCESS, tracker.init(row));
  ObString next_row;
  ASSERT_EQ(OB_SUCCESS, tracker.next_row(next_row));
  ASSERT_TRUE(expected == next_row);
}

// meta: -1 is fixed position, 0 is non-fixed position
TEST_F(TestHFilterParser, fuzzy_row_length_mismatch_with_key)
{
  // row is shorter than fuzzy key
  ASSERT_NO_FATAL_FAILURE(check_fuzzy_next_row(ObString(2, "ab"), ObString(4, "abcd"),
      ObString(4, "\xff\xff\xff\xff"), false, ObString(4, "abcd")));
  ASSERT_NO_FATAL_FAILURE(check_fuzzy_next_row(ObString(3, "abc"), ObString(4, "ab\0\0"),
      ObString(4, "\xff\xff\0\0"), false, ObString(4, "abc\0")));
  ASSERT_NO_FATAL_FAILURE(check_fuzzy_next_row(ObString(3, "abc"), ObString(4, "ab\0d"),
      ObString(4, "\xff\xff\0\xff"), true, ObString(4, "abbd")));
  // row is longer than fuzzy key
  ASSERT_NO_FATAL_FAILURE(check_fuzzy_next_row(ObString(4, "aazz"), ObString(2, "ab"),
      ObString(2, "\xff\xff"), false, ObString(2, "ab")));
}

TEST_F(TestHFilterParser, fuzzy_key_and_meta_length_mismatch)
{
  ObArenaAllocator allocator;
  ObObj cells[4];
  cells[0].set_varbinary(ObString(2, "ab"));
  cells[1].set_varbinary(ObString(1, "q"));
  cells[2].set_int(-1);
  cells[3].set_varbinary(ObString(1, "v"));
  ObNewRow row(cells, 4);
  ObHTableCellEntity cell(&row);
  ObSEArray<FuzzyKey*, 1> keys;
  FuzzyKey pair(ObString(1, "a"), ObString(3, "000"));
  ASSERT_EQ(OB_SUCCESS, keys.push_back(&pair));
  hfilter::FuzzyRowFilter filter(allocator, keys);
  hfilter::Filter::ReturnCode ret_code = hfilter::Filter::ReturnCode::INCLUDE;
  ASSERT_EQ(OB_INVALID_ARGUMENT, filter.filter_cell(cell, ret_code));
}

int main(int argc, char **argv)
{
  OB_LOGGER.set_log_level("INFO");
  OB_LOGGER.set_file_name("test_hfilter_parser.log", true);
  ::testing::InitGoogleTest(&argc,argv);
  return RUN_ALL_TESTS();
}
