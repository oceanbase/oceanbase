/**
 * Copyright (c) 2021 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#include <gtest/gtest.h>
#include "lib/container/ob_array_serialization.h"

using namespace oceanbase;
using namespace common;

#define OK(value) ASSERT_EQ(OB_SUCCESS, (value))

class ObSerialzationHelper: public ::testing::Test
{
  public:
    ObSerialzationHelper();
    virtual ~ObSerialzationHelper();
    virtual void SetUp();
    virtual void TearDown();
  private:
    // disallow copy
    ObSerialzationHelper(const ObSerialzationHelper &other);
    ObSerialzationHelper& operator=(const ObSerialzationHelper &other);
  protected:
    // data members
};

ObSerialzationHelper::ObSerialzationHelper()
{
}

ObSerialzationHelper::~ObSerialzationHelper()
{
}

void ObSerialzationHelper::SetUp()
{
}

void ObSerialzationHelper::TearDown()
{
}

enum TestEnum1
{
  TestEnum1Value = 1024,
};

enum TestEnum2
{
  TestEnum2Value = 1L << 33,
};

TEST_F(ObSerialzationHelper, truncated_varint)
{
  // the last byte is outside of the decoded range
  const char buf[] = {static_cast<char>(0x81), static_cast<char>(0x82), 0x03};
  int64_t v64 = 0;
  int32_t v32 = 0;
  for (int64_t len = 0; len < 3; ++len) {
    int64_t pos = 0;
    ASSERT_EQ(OB_DESERIALIZE_ERROR, serialization::decode_vi64(buf, len, pos, &v64));
    ASSERT_EQ(0, pos);
    ASSERT_EQ(OB_DESERIALIZE_ERROR, serialization::decode_vi32(buf, len, pos, &v32));
    ASSERT_EQ(0, pos);
  }
  int64_t pos = 0;
  OK(serialization::decode_vi64(buf, 3, pos, &v64));
  ASSERT_EQ(3, pos);
  ASSERT_EQ(0x1 | (0x2 << 7) | (0x3 << 14), v64);
  pos = 0;
  OK(serialization::decode_vi32(buf, 3, pos, &v32));
  ASSERT_EQ(3, pos);
  ASSERT_EQ(0x1 | (0x2 << 7) | (0x3 << 14), v32);
}

TEST_F(ObSerialzationHelper, enum_type)
{
  char buf[1024];
  ObSArray<TestEnum1> array;

  ASSERT_TRUE(4 == sizeof(TestEnum1Value));

  ASSERT_EQ(OB_SUCCESS, array.push_back(TestEnum1Value));
  int64_t pos = 0;
  ASSERT_LT(0, array.get_serialize_size());
  ASSERT_EQ(OB_SUCCESS, array.serialize(buf, 1024, pos));
  pos = 0;
  array.deserialize(buf, 1024, pos);
  ASSERT_EQ(1, array.count());
  ASSERT_EQ(TestEnum1Value, array.at(0));

  ASSERT_TRUE(8 == sizeof(TestEnum2Value));
  ObSArray<TestEnum2> array2;
  pos = 0;
  // only 4 byte enum supported right now, the following code will fail to compile.
  // array2.get_serialize_size();
  // array2.serialize(buf, 1024, pos);
  // array2.deserialize(buf, 1024, pos);
}

int main(int argc, char **argv)
{
  ::testing::InitGoogleTest(&argc,argv);
  return RUN_ALL_TESTS();
}
