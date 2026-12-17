// SPDX-License-Identifier: MIT
// Pub/sub channels: every subscriber gets every message published after it joined.
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

TEST(PubSub, EverySubscriberGetsEveryMessage) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto pub = setup(name, Role::Publisher);
  std::vector<Socket> subs;
  for (int i = 0; i < 3; ++i)
    subs.push_back(setup(name, Role::Subscriber));

  for (int i = 0; i < 100; ++i)
    pub.send(Pose{1.0 * i, 0, 0, static_cast<std::uint32_t>(i)});
  for (auto& sub : subs) {
    for (std::uint32_t i = 0; i < 100; ++i)
      ASSERT_EQ(sub.read<Pose>().id, i);
    EXPECT_FALSE(sub.try_read().has_value());
  }
}

TEST(PubSub, LateSubscriberOnlySeesNewMessages) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto pub = setup(name, Role::Publisher);
  pub.send(1);
  auto sub = setup(name, Role::Subscriber);
  EXPECT_FALSE(sub.try_read().has_value());
  pub.send(2);
  EXPECT_EQ(sub.read<int>(), 2);
}

TEST(PubSub, SeveralPublishers) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto sub = setup(name, Role::Subscriber);
  auto p1 = setup(name, Role::Publisher);
  auto p2 = setup(name, Role::Publisher);
  p1.send(1);
  p2.send(2);
  const Message a = sub.read();
  const Message b = sub.read();
  EXPECT_EQ(a.sender(), p1.id());
  EXPECT_EQ(b.sender(), p2.id());
}

TEST(PubSub, DropOldestIsTheDefaultAndCountsMissed) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 4096;
  auto pub = setup(name, Role::Publisher, small);
  EXPECT_EQ(pub.on_full(), OnFull::DropOldest);
  auto sub = setup(name, Role::Subscriber);

  constexpr int kCount = 1000;
  for (int i = 0; i < kCount; ++i)
    pub.send(i);  // never blocks
  std::uint64_t received = 0;
  std::uint64_t missed = 0;
  int last = -1;
  while (auto m = sub.try_read()) {
    missed += m->missed();
    last = m->as<int>();
    ++received;
  }
  EXPECT_EQ(last, kCount - 1);
  EXPECT_EQ(received + missed, static_cast<std::uint64_t>(kCount));
}

TEST(PubSub, BlockPolicyWaitsForTheSlowestSubscriber) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options block;
  block.capacity = 4096;
  block.on_full = OnFull::Block;
  auto pub = setup(name, Role::Publisher, block);
  auto fast = setup(name, Role::Subscriber);
  auto slow = setup(name, Role::Subscriber);

  int sent = 0;
  while (pub.try_send(sent))
    ++sent;
  while (fast.try_read()) {
  }
  EXPECT_FALSE(pub.try_send(-1));  // the slow one has not read anything yet
  EXPECT_EQ(slow.read<int>(), 0);
  EXPECT_TRUE(pub.try_send(sent));
}

TEST(PubSub, NoSubscribersMeansNoBlocking) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options block;
  block.capacity = 4096;
  block.on_full = OnFull::Block;
  auto pub = setup(name, Role::Publisher, block);
  for (int i = 0; i < 10'000; ++i)
    ASSERT_TRUE(pub.try_send(i));
}

TEST(PubSub, CrashedSubscriberDoesNotBlockThePublisher) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options block;
  block.capacity = 4096;
  block.on_full = OnFull::Block;
  auto pub = setup(name, Role::Publisher, block);
  const pid_t child = spawn([&] {
    auto sub = setup(name, Role::Subscriber);
    ::_exit(0);  // never reads, never leaves
  });
  ASSERT_EQ(wait_child(child), 0);
  const auto start = std::chrono::steady_clock::now();
  for (int i = 0; i < 1000; ++i)
    pub.send(i);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 5s);
}

TEST(PubSub, RolesThatCannotDoSomething) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto pub = setup(name, Role::Publisher);
  auto sub = setup(name, Role::Subscriber);
  EXPECT_THROW(pub.read(), UsageError);
  EXPECT_THROW(pub.try_read<int>(), UsageError);
  EXPECT_THROW(sub.send(1), UsageError);
  EXPECT_THROW(sub.loan(4), UsageError);
}

TEST(PubSub, MaxPeersIsEnforced) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options o;
  o.max_peers = 3;
  auto pub = setup(name, Role::Publisher, o);
  auto s1 = setup(name, Role::Subscriber);
  auto s2 = setup(name, Role::Subscriber);
  EXPECT_THROW((void)setup(name, Role::Subscriber), ChannelFull);
  s1.shutdown();
  EXPECT_NO_THROW((void)setup(name, Role::Subscriber));
}

TEST(PubSub, ConcurrentPublisherAndSubscribersKeepOrder) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options block;
  block.capacity = 8192;
  block.on_full = OnFull::Block;
  auto pub = setup(name, Role::Publisher, block);
  std::vector<Socket> subs;
  for (int i = 0; i < 3; ++i)
    subs.push_back(setup(name, Role::Subscriber));

  constexpr std::uint64_t kCount = 20'000;
  std::vector<std::thread> readers;
  for (auto& sub : subs) {
    readers.emplace_back([&sub] {
      for (std::uint64_t i = 0; i < kCount; ++i)
        ASSERT_EQ(sub.read<std::uint64_t>(), i);
    });
  }
  for (std::uint64_t i = 0; i < kCount; ++i)
    pub.send(i);
  for (auto& t : readers)
    t.join();
}

}  // namespace
}  // namespace shmsock::test
