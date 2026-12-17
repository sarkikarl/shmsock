// SPDX-License-Identifier: MIT
// remove_stale_channels() sweeps every channel on the machine, including stale channels that
// other tests create on purpose. These tests live in their own executable, which ctest runs
// with RUN_SERIAL so it never overlaps with the others.
#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

TEST(Sweep, RemoveStaleChannelsRemovesDeadOnesAndKeepsLiveOnes) {
  const auto stale = unique_name("stale");
  const auto live = unique_name("live");
  ChannelCleanup cleanup_stale(stale);
  ChannelCleanup cleanup_live(live);
  const pid_t child = spawn([&] {
    auto s = setup(stale, Role::Publisher);
    ::_exit(0);  // dies without leaving: the channel stays behind
  });
  ASSERT_EQ(wait_child(child), 0);
  auto s = setup(live, Role::Publisher);
  ASSERT_TRUE(channel_file_exists(stale));
  const auto info = channel_info(stale);
  ASSERT_TRUE(info.has_value());
  EXPECT_TRUE(info->stale);

  EXPECT_GE(remove_stale_channels(), 1U);
  EXPECT_FALSE(channel_file_exists(stale));
  EXPECT_TRUE(channel_file_exists(live));
}

}  // namespace
}  // namespace shmsock::test
