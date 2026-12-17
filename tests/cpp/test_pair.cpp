// SPDX-License-Identifier: MIT
// Pair channels: two peers, both directions.
#include <array>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

TEST(Pair, RoundTripInBothDirections) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);

  a.send(42);
  EXPECT_EQ(b.read<int>(), 42);
  b.send(std::string("hello back"));
  EXPECT_EQ(a.read<std::string>(), "hello back");
}

TEST(Pair, SendsStructsVectorsArraysAndText) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);

  a.send(Pose{1.5, -2.0, 3.25, 7});
  const auto pose = b.read<Pose>();
  EXPECT_DOUBLE_EQ(pose.x, 1.5);
  EXPECT_DOUBLE_EQ(pose.y, -2.0);
  EXPECT_DOUBLE_EQ(pose.z, 3.25);
  EXPECT_EQ(pose.id, 7U);

  a.send(std::vector<float>{1.0F, 2.0F, 3.0F});
  EXPECT_EQ(b.read<std::vector<float>>(), (std::vector<float>{1.0F, 2.0F, 3.0F}));

  a.send(std::array<int, 3>{4, 5, 6});
  EXPECT_EQ((b.read<std::array<int, 3>>()), (std::array<int, 3>{4, 5, 6}));

  a.send("plain C string");
  const Message m = b.read();
  EXPECT_EQ(m.text(), "plain C string");
  EXPECT_EQ(m.size(), 14U);

  a.send(std::vector<std::byte>{});  // empty messages are allowed
  EXPECT_TRUE(b.read().empty());
}

TEST(Pair, CarriesTagSenderAndSequence) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);

  a.send(1, 7);
  a.send(2, 8);
  const Message first = b.read();
  const Message second = b.read();
  EXPECT_EQ(first.tag(), 7U);
  EXPECT_EQ(second.tag(), 8U);
  EXPECT_EQ(first.sender(), a.id());
  EXPECT_EQ(second.seq(), first.seq() + 1);
  EXPECT_EQ(first.missed(), 0U);
  EXPECT_EQ(first.as<int>(), 1);
}

TEST(Pair, ThirdPeerIsRejected) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  EXPECT_THROW((void)setup(name, Role::Pair), ChannelFull);
}

TEST(Pair, MessagesSentBeforeThePeerJoinsAreDelivered) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  for (int i = 0; i < 3; ++i)
    a.send(i);
  auto b = setup(name, Role::Pair);
  for (int i = 0; i < 3; ++i)
    EXPECT_EQ(b.read<int>(), i);
}

TEST(Pair, ReadTimesOutAndTryReadDoesNotWait) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);

  EXPECT_FALSE(b.try_read<int>().has_value());
  const auto start = std::chrono::steady_clock::now();
  EXPECT_FALSE(b.read<int>(60ms).has_value());
  EXPECT_GE(std::chrono::steady_clock::now() - start, 55ms);

  a.send(5);
  EXPECT_EQ(b.read<int>(1s).value(), 5);
}

TEST(Pair, WrongSizeThrowsTypeMismatchWithoutConsuming) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  a.send(std::int16_t{3});
  EXPECT_THROW(b.read<std::int64_t>(), TypeMismatch);
  EXPECT_THROW(b.read<std::vector<std::int32_t>>(), TypeMismatch);
  EXPECT_EQ(b.read<std::int16_t>(), 3);  // still there
}

TEST(Pair, PeerLostAfterCleanShutdownComesAfterTheLastMessages) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  a.send(1);
  a.send(2);
  a.shutdown();

  EXPECT_EQ(b.read<int>(), 1);
  EXPECT_EQ(b.read<int>(), 2);
  EXPECT_THROW(b.read<int>(), PeerLost);
  // Reported once; afterwards the socket waits for a new peer.
  EXPECT_FALSE(b.read<int>(50ms).has_value());
  auto c = setup(name, Role::Pair);
  c.send(3);
  EXPECT_EQ(b.read<int>(), 3);
}

TEST(Pair, PeerLostAfterTheProcessCrashes) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  const pid_t child = spawn([&] {
    auto peer = setup(name, Role::Pair);
    peer.send(99);
    ::_exit(0);  // crash: no shutdown, no destructors
  });
  EXPECT_EQ(a.read<int>(), 99);
  const auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(a.read<int>(), PeerLost);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 3s);
  EXPECT_EQ(wait_child(child), 0);
}

TEST(Pair, BlockingSendWaitsForTheReader) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 4096;
  auto a = setup(name, Role::Pair, small);
  auto b = setup(name, Role::Pair);

  int sent = 0;
  while (a.try_send(sent))
    ++sent;
  EXPECT_EQ(sent, 4096 / 64);  // 32-byte header + 4-byte int rounded to 64
  EXPECT_FALSE(a.send(-1, 30ms));

  std::thread reader([&] {
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(b.read<int>(), 0);
  });
  a.send(sent);  // blocks until the reader frees room
  reader.join();
  for (int i = 1; i <= sent; ++i)
    EXPECT_EQ(b.read<int>(), i);
}

TEST(Pair, DropOldestOverwritesAndReportsMissed) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options drop;
  drop.capacity = 4096;
  drop.on_full = OnFull::DropOldest;
  auto a = setup(name, Role::Pair, drop);
  auto b = setup(name, Role::Pair);

  constexpr int kCount = 1000;
  for (int i = 0; i < kCount; ++i)
    EXPECT_TRUE(a.try_send(i));

  std::uint64_t received = 0;
  std::uint64_t missed = 0;
  int last = -1;
  while (auto m = b.try_read()) {
    missed += m->missed();
    last = m->as<int>();
    ++received;
  }
  EXPECT_EQ(last, kCount - 1);
  EXPECT_EQ(received + missed, static_cast<std::uint64_t>(kCount));
  EXPECT_EQ(b.stats().missed, missed);
  EXPECT_GT(missed, 0U);
}

TEST(Pair, StreamsInOrderThroughASmallRing) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 4096;
  auto a = setup(name, Role::Pair, small);
  auto b = setup(name, Role::Pair);

  constexpr std::uint32_t kCount = 50'000;
  std::thread writer([&] {
    for (std::uint32_t i = 0; i < kCount; ++i)
      a.send(i);
  });
  for (std::uint32_t i = 0; i < kCount; ++i)
    ASSERT_EQ(b.read<std::uint32_t>(), i);
  writer.join();
  EXPECT_EQ(a.stats().sent, kCount);
  EXPECT_EQ(b.stats().received, kCount);
}

TEST(Pair, RolesAndInfo) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  EXPECT_EQ(a.name(), name);
  EXPECT_EQ(a.role(), Role::Pair);
  EXPECT_EQ(a.pattern(), Pattern::Pair);
  EXPECT_EQ(a.on_full(), OnFull::Block);
  EXPECT_EQ(a.capacity(), kDefaultCapacity);
  EXPECT_EQ(a.max_message_size(), kDefaultCapacity - 32);
  EXPECT_TRUE(a.is_open());
  EXPECT_TRUE(a.id().valid());
  auto b = setup(name, Role::Pair);
  EXPECT_EQ(a.peers().size(), 2U);
  EXPECT_THROW(a.send_to(b.id(), 1), UsageError);
}

}  // namespace
}  // namespace shmsock::test
