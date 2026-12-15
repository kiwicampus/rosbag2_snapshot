#include <gtest/gtest.h>

#include "rosbag2_snapshot/snapshotter.hpp"

using rosbag2_snapshot::IngestThrottle;

TEST(IngestThrottle, DisabledAdmitsEverything)
{
  IngestThrottle gate{};
  for (int64_t t = 1; t < 10; ++t) {
    EXPECT_TRUE(gate.admit(t));
  }
}

TEST(IngestThrottle, KeepsOneMessagePerPeriod)
{
  // 30 Hz frames through a 0.2 s gate
  IngestThrottle gate{200'000'000};
  const int64_t start = 1'000'000'000'000;
  int admitted = 0;
  for (int64_t i = 0; i < 300; ++i) {
    admitted += gate.admit(start + i * 33'333'333);
  }
  // 10 s of frames: the first, then one every 7th frame (0.233 s)
  EXPECT_EQ(admitted, 43);
}

TEST(IngestThrottle, AdmitsTheFirstMessageAndDropsWithinThePeriod)
{
  IngestThrottle gate{200'000'000};
  EXPECT_TRUE(gate.admit(5'000'000'000));
  EXPECT_FALSE(gate.admit(5'200'000'000));
  EXPECT_TRUE(gate.admit(5'200'000'001));
}
