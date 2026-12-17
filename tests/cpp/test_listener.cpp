// SPDX-License-Identifier: MIT
// on_message(): callbacks on a background thread.
#include <condition_variable>
#include <mutex>
#include <vector>

#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

TEST(Listener, CallsBackForEveryMessage) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto pub = setup(name, Role::Publisher);
  auto sub = setup(name, Role::Subscriber);

  std::mutex mutex;
  std::vector<int> got;
  sub.on_message([&](const Message& m) {
    std::lock_guard lock(mutex);
    got.push_back(m.as<int>());
  });
  EXPECT_TRUE(sub.listening());
  for (int i = 0; i < 100; ++i)
    pub.send(i);
  ASSERT_TRUE(eventually([&] {
    std::lock_guard lock(mutex);
    return got.size() == 100;
  }));
  sub.stop_listening();
  EXPECT_FALSE(sub.listening());
  for (int i = 0; i < 100; ++i)
    EXPECT_EQ(got[static_cast<std::size_t>(i)], i);
}

TEST(Listener, DirectReadsAreRefusedWhileListening) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto sub = setup(name, Role::Subscriber);
  sub.on_message([](const Message&) {});
  EXPECT_THROW(sub.read(), UsageError);
  EXPECT_THROW(sub.on_message([](const Message&) {}), UsageError);
  sub.stop_listening();
  EXPECT_FALSE(sub.try_read().has_value());
}

TEST(Listener, CanStopFromInsideTheCallback) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  std::atomic<int> calls{0};
  b.on_message([&](const Message&) {
    ++calls;
    b.stop_listening();
  });
  a.send(1);
  a.send(2);
  ASSERT_TRUE(eventually([&] { return calls == 1 && !b.listening(); }));
  std::this_thread::sleep_for(150ms);
  EXPECT_EQ(calls, 1);
  EXPECT_EQ(b.read<int>(), 2);  // the second message is still there
}

TEST(Listener, CallbackExceptionsGoToTheErrorHandlerAndListeningContinues) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  std::atomic<int> errors{0};
  std::atomic<int> handled{0};
  b.on_message(
      [&](const Message& m) {
        if (m.as<int>() % 2 == 0) throw std::runtime_error("even numbers are not welcome");
        ++handled;
      },
      [&](std::exception_ptr) { ++errors; });
  for (int i = 0; i < 10; ++i)
    a.send(i);
  ASSERT_TRUE(eventually([&] { return handled == 5 && errors == 5; }));
}

TEST(Listener, PeerLostIsReportedToTheErrorHandler) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  std::atomic<bool> lost{false};
  b.on_message([](const Message&) {},
               [&](std::exception_ptr error) {
                 try {
                   std::rethrow_exception(error);
                 } catch (const PeerLost&) {
                   lost = true;
                 } catch (...) {
                 }
               });
  a.shutdown();
  EXPECT_TRUE(eventually([&] { return lost.load(); }));
}

TEST(Listener, ShutdownStopsTheListener) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto sub = setup(name, Role::Subscriber);
  sub.on_message([](const Message&) {});
  sub.shutdown();
  EXPECT_FALSE(sub.listening());
}

TEST(Listener, WriteOnlyRolesCannotListen) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto pub = setup(name, Role::Publisher);
  EXPECT_THROW(pub.on_message([](const Message&) {}), UsageError);
  EXPECT_FALSE(pub.listening());
}

}  // namespace
}  // namespace shmsock::test
