/**
 * Copyright (c) 2021 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#include <gtest/gtest.h>
#include "share/rpc/ob_batch_proxy.h"

using namespace oceanbase;
using namespace oceanbase::common;
using namespace oceanbase::obrpc;

static const int32_t REQ_HEADER_SIZE = static_cast<int32_t>(sizeof(ObBatchPacket::Req));
static const int32_t BODY_SIZE = 8;
static const int32_t PACKET_SIZE = 2 * (REQ_HEADER_SIZE + BODY_SIZE);

// iterate over a packet of two requests, the second one declares second_size bytes
static int64_t count_reqs(const int32_t second_size)
{
  ObBatchPacket::Req reqs[PACKET_SIZE / REQ_HEADER_SIZE];
  MEMSET(reqs, 0, sizeof(reqs));
  char *buf = reinterpret_cast<char *>(reqs);
  reinterpret_cast<ObBatchPacket::Req *>(buf)->set(0, TRX_BATCH_REQ_NODELAY, 0, BODY_SIZE);
  reinterpret_cast<ObBatchPacket::Req *>(buf + REQ_HEADER_SIZE + BODY_SIZE)
      ->set(0, TRX_BATCH_REQ_NODELAY, 0, second_size);
  ObBatchPacket pkt(PACKET_SIZE, 0, buf);
  int64_t pos = 0;
  int64_t cnt = 0;
  while (cnt < 10 && NULL != pkt.next(pos)) {
    ++cnt;
  }
  return cnt;
}

TEST(TestObBatchPacket, next_checks_req_size)
{
  EXPECT_EQ(2, count_reqs(BODY_SIZE));
  EXPECT_EQ(2, count_reqs(0));
  EXPECT_EQ(1, count_reqs(BODY_SIZE + 1));
  EXPECT_EQ(1, count_reqs(INT32_MAX));
  EXPECT_EQ(1, count_reqs(-1));
  EXPECT_EQ(1, count_reqs(INT32_MIN));
}

int main(int argc, char **argv)
{
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
