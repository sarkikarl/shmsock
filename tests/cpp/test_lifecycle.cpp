// SPDX-License-Identifier: MIT
// Lifetimes: creation, joining, leaving, crashes, fork, shutdown from other threads.
#include <sys/stat.h>

#include <thread>

#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

TEST(Lifecycle, TheLastSocketToLeaveRemovesTheChannel) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::QueueWriter);
  auto b = setup(name, Role::QueueReader);
  EXPECT_TRUE(channel_file_exists(name));
  a.shutdown();
  EXPECT_TRUE(channel_file_exists(name));
  b.shutdown();
  EXPECT_FALSE(channel_file_exists(name));
  b.shutdown();  // twice is fine
}

TEST(Lifecycle, DestructorLeaves) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  {
    auto s = setup(name, Role::Publisher);
  }
  EXPECT_FALSE(channel_file_exists(name));
}

TEST(Lifecycle, ShutdownWakesABlockedRead) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto sub = setup(name, Role::Subscriber);
  std::atomic<bool> got_closed{false};
  std::thread reader([&] {
    try {
      sub.read();
    } catch (const Closed&) {
      got_closed = true;
    }
  });
  std::this_thread::sleep_for(50ms);
  const auto start = std::chrono::steady_clock::now();
  sub.shutdown();
  reader.join();
  EXPECT_TRUE(got_closed);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
}

TEST(Lifecycle, ShutdownWakesABlockedSend) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 4096;
  auto writer = setup(name, Role::QueueWriter, small);
  while (writer.try_send(1)) {
  }
  std::atomic<bool> got_closed{false};
  std::thread sender([&] {
    try {
      writer.send(2);
    } catch (const Closed&) {
      got_closed = true;
    }
  });
  std::this_thread::sleep_for(50ms);
  writer.shutdown();
  sender.join();
  EXPECT_TRUE(got_closed);
}

TEST(Lifecycle, UseAfterShutdownThrowsClosed) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto s = setup(name, Role::Pair);
  s.shutdown();
  EXPECT_FALSE(s.is_open());
  EXPECT_THROW(s.send(1), Closed);
  EXPECT_THROW(s.read(), Closed);
  EXPECT_THROW(s.loan(4), Closed);
}

TEST(Lifecycle, EmptyAndMovedFromSockets) {
  Socket empty;
  EXPECT_FALSE(empty.is_open());
  EXPECT_THROW(empty.send(1), UsageError);
  EXPECT_NO_THROW(empty.shutdown());

  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Socket a = setup(name, Role::Pair);
  Socket moved = std::move(a);
  EXPECT_FALSE(a.is_open());  // NOLINT(bugprone-use-after-move): testing exactly that
  EXPECT_TRUE(moved.is_open());
  Socket assigned;
  assigned = std::move(moved);
  EXPECT_TRUE(assigned.is_open());
  EXPECT_TRUE(channel_file_exists(name));
}

TEST(Lifecycle, AChannelLeftByCrashedProcessesIsRebuilt) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  const pid_t child = spawn([&] {
    auto s = setup(name, Role::Pair);
    s.send(1);
    ::_exit(0);  // crash: the channel stays behind with a dead participant
  });
  ASSERT_EQ(wait_child(child), 0);
  ASSERT_TRUE(channel_file_exists(name));
  const auto info = channel_info(name);
  ASSERT_TRUE(info.has_value());
  EXPECT_TRUE(info->stale);

  Options other;
  other.capacity = 1U << 16U;  // different from the stale channel: proves it was rebuilt
  auto s = setup(name, Role::Pair, other);
  EXPECT_EQ(s.capacity(), 1U << 16U);
  EXPECT_FALSE(s.try_read().has_value());  // the dead session's message is gone
}

TEST(Lifecycle, AWriterThatCrashesHoldingALoanDoesNotDeadlockOthers) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto reader = setup(name, Role::QueueReader);
  auto writer = setup(name, Role::QueueWriter);
  writer.send(1);
  const pid_t child = spawn([&] {
    auto w = setup(name, Role::QueueWriter);
    Loan loan = w.loan(64);
    std::memset(loan.data(), 0xAB, 64);
    ::_exit(0);  // dies holding the writer lock, message half-written
  });
  ASSERT_EQ(wait_child(child), 0);
  writer.send(2);  // recovers the lock
  EXPECT_EQ(reader.read<int>(), 1);
  EXPECT_EQ(reader.read<int>(), 2);  // the half-written message never appears
  EXPECT_FALSE(reader.try_read().has_value());
}

TEST(Lifecycle, ForkedChildCannotUseTheParentsSocket) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto s = setup(name, Role::QueueWriter);
  auto reader = setup(name, Role::QueueReader);
  const pid_t child = spawn([&] {
    bool refused = false;
    try {
      s.send(1);
    } catch (const UsageError&) {
      refused = true;
    }
    if (!refused || s.is_open()) ::_exit(3);
    s.shutdown();  // must not free the parent's slot
    auto own = setup(name, Role::QueueWriter);
    own.send(2);
  });
  EXPECT_EQ(wait_child(child), 0);
  EXPECT_EQ(reader.read<int>(), 2);
  s.send(3);  // the parent's socket is untouched
  EXPECT_EQ(reader.read<int>(), 3);
  EXPECT_EQ(s.peers().size(), 2U);
}

TEST(Lifecycle, MismatchedRolesAndOptionsAreConfigErrors) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options o;
  o.capacity = 8192;
  auto pub = setup(name, Role::Publisher, o);
  EXPECT_THROW((void)setup(name, Role::QueueReader), ConfigError);
  EXPECT_THROW((void)setup(name, Role::Pair), ConfigError);

  Options other_capacity;
  other_capacity.capacity = 16384;
  EXPECT_THROW((void)setup(name, Role::Subscriber, other_capacity), ConfigError);
  Options same_capacity;
  same_capacity.capacity = 5000;  // rounds up to 8192: matches
  EXPECT_NO_THROW((void)setup(name, Role::Subscriber, same_capacity));

  Options other_policy;
  other_policy.on_full = OnFull::Block;
  EXPECT_THROW((void)setup(name, Role::Subscriber, other_policy), ConfigError);

  Options other_peers;
  other_peers.max_peers = 3;
  EXPECT_THROW((void)setup(name, Role::Subscriber, other_peers), ConfigError);
  EXPECT_NO_THROW((void)setup(name, Role::Subscriber));
}

TEST(Lifecycle, PermissionsAreApplied) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options o;
  o.permissions = 0660;
  auto s = setup(name, Role::Pair, o);
  struct stat st{};
  ASSERT_EQ(::stat(path_of(name).c_str(), &st), 0);
  EXPECT_EQ(st.st_mode & 0777U, 0660U);
}

TEST(Lifecycle, ForeignFilesAreNotTouched) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  {
    FILE* f = std::fopen(path_of(name).c_str(), "w");
    ASSERT_NE(f, nullptr);
    std::fputs("not a channel, just some file that happens to have the name", f);
    std::fclose(f);
  }
  EXPECT_THROW((void)setup(name, Role::Pair), ConfigError);
  EXPECT_TRUE(channel_file_exists(name));
}

TEST(Lifecycle, ManyProcessesRacingToCreateTheSameChannel) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto reader = setup(name, Role::QueueReader);
  reader.shutdown();  // start with no channel at all
  std::vector<pid_t> children;
  for (int i = 0; i < 8; ++i) {
    children.push_back(spawn([&, i] {
      auto w = setup(name, Role::QueueWriter);
      w.send(i);
      std::this_thread::sleep_for(300ms);  // stay until everyone has joined
    }));
  }
  std::this_thread::sleep_for(100ms);
  auto late_reader = setup(name, Role::QueueReader);
  int count = 0;
  while (late_reader.read<int>(2s))
    ++count;
  for (pid_t c : children)
    EXPECT_EQ(wait_child(c), 0);
  EXPECT_EQ(count, 8);  // they all joined the same channel
}

}  // namespace
}  // namespace shmsock::test
