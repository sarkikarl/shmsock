// SPDX-License-Identifier: MIT
// Inspection and maintenance: list, info, peek, remove.
#include <algorithm>

#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

TEST(Inspect, ListAndInfo) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options o;
  o.capacity = 8192;
  o.max_peers = 4;
  auto reader = setup(name, Role::QueueReader, o);
  auto writer = setup(name, Role::QueueWriter);
  for (int i = 0; i < 3; ++i)
    writer.send(i);

  const auto names = list_channels();
  EXPECT_NE(std::find(names.begin(), names.end(), name), names.end());

  const auto info = channel_info(name);
  ASSERT_TRUE(info.has_value());
  EXPECT_EQ(info->name, name);
  EXPECT_EQ(info->pattern, Pattern::Queue);
  EXPECT_EQ(info->on_full, OnFull::Block);
  EXPECT_EQ(info->capacity, 8192U);
  EXPECT_EQ(info->max_peers, 4U);
  EXPECT_EQ(info->creator_pid, ::getpid());
  EXPECT_FALSE(info->stale);
  ASSERT_EQ(info->peers.size(), 2U);
  EXPECT_TRUE(info->peers[0].alive);
  ASSERT_EQ(info->rings.size(), 1U);
  EXPECT_EQ(info->rings[0].messages, 3U);
  EXPECT_EQ(info->rings[0].head - info->rings[0].consumer_cursor, 3 * 64U);

  EXPECT_FALSE(channel_info(unique_name("missing")).has_value());
}

TEST(Inspect, PeekDoesNotConsume) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto reader = setup(name, Role::QueueReader);
  auto writer = setup(name, Role::QueueWriter);
  for (int i = 0; i < 5; ++i)
    writer.send(i, 9);
  EXPECT_EQ(reader.read<int>(), 0);

  const auto peeked = peek_channel(name, 3);
  ASSERT_EQ(peeked.size(), 3U);
  EXPECT_EQ(peeked[0].message.as<int>(), 1);
  EXPECT_EQ(peeked[2].message.as<int>(), 3);
  EXPECT_EQ(peeked[0].message.tag(), 9U);
  for (int i = 1; i < 5; ++i)
    EXPECT_EQ(reader.read<int>(), i);
}

TEST(Inspect, PeekPubSubShowsTheNewest) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto pub = setup(name, Role::Publisher);
  for (int i = 0; i < 10; ++i)
    pub.send(i);
  const auto peeked = peek_channel(name, 2);
  ASSERT_EQ(peeked.size(), 2U);
  EXPECT_EQ(peeked[0].message.as<int>(), 8);
  EXPECT_EQ(peeked[1].message.as<int>(), 9);
}

TEST(Inspect, RemoveStaleChannels) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  const pid_t child = spawn([&] {
    auto s = setup(name, Role::Publisher);
    ::_exit(0);
  });
  ASSERT_EQ(wait_child(child), 0);
  ASSERT_TRUE(channel_file_exists(name));
  EXPECT_GE(remove_stale_channels(), 1U);
  EXPECT_FALSE(channel_file_exists(name));
}

TEST(Inspect, RemoveStaleLeavesLiveChannelsAlone) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto s = setup(name, Role::Publisher);
  remove_stale_channels();
  EXPECT_TRUE(channel_file_exists(name));
}

TEST(Inspect, ForcedRemoveKeepsConnectedSocketsWorking) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  EXPECT_TRUE(remove_channel(name));
  EXPECT_FALSE(remove_channel(name));
  a.send(1);
  EXPECT_EQ(b.read<int>(), 1);  // still connected to the (now nameless) channel
  auto fresh = setup(name, Role::Pair);
  EXPECT_EQ(fresh.peers().size(), 1U);  // a new, separate channel
}

}  // namespace
}  // namespace shmsock::test
