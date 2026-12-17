// SPDX-License-Identifier: MIT
// Zero-copy: loans (write in place) and views (read in place).
#include <numeric>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

struct Frame {
  std::uint32_t width;
  std::uint32_t height;
  std::uint8_t pixels[64 * 64];
};

TEST(ZeroCopy, LoanCommitAndView) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto pub = setup(name, Role::Publisher);
  auto sub = setup(name, Role::Subscriber);

  Loan loan = pub.loan(sizeof(Frame), 3);
  auto& frame = loan.as<Frame>();
  frame.width = 64;
  frame.height = 64;
  for (std::size_t i = 0; i < sizeof frame.pixels; ++i) {
    frame.pixels[i] = static_cast<std::uint8_t>(i);
  }
  loan.commit();
  EXPECT_FALSE(loan);

  View view = sub.read_view();
  EXPECT_EQ(view.tag(), 3U);
  const Frame& got = view.as<Frame>();
  EXPECT_EQ(got.width, 64U);
  EXPECT_EQ(got.pixels[1000], static_cast<std::uint8_t>(1000));
  EXPECT_EQ(reinterpret_cast<std::uintptr_t>(view.data()) % 32, 0U);  // 32-byte aligned
  EXPECT_TRUE(view.intact());
  view.release();
  EXPECT_FALSE(sub.try_read().has_value());
}

TEST(ZeroCopy, PartialCommit) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  Loan loan = a.loan(1000);
  std::memcpy(loan.data(), "0123456789", 10);
  EXPECT_THROW(loan.commit(1001), UsageError);
  loan.commit(10);
  EXPECT_EQ(b.read<std::string>(), "0123456789");
}

TEST(ZeroCopy, AbortedOrDroppedLoansSendNothingAndReleaseTheLock) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  {
    Loan dropped = a.loan(8);
  }
  Loan aborted = a.loan(8);
  aborted.abort();
  EXPECT_THROW(aborted.commit(), UsageError);
  a.send(1);  // would deadlock if a loan kept the writer lock
  EXPECT_EQ(b.read<int>(), 1);
  EXPECT_FALSE(b.try_read().has_value());
}

TEST(ZeroCopy, OnlyOneViewAtATime) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  a.send(1);
  a.send(2);
  View first = b.read_view();
  EXPECT_THROW(b.read_view(), UsageError);
  EXPECT_THROW(b.read<int>(), UsageError);
  EXPECT_EQ(first.as<int>(), 1);
  first.release();
  EXPECT_EQ(b.read_view().as<int>(), 2);
}

TEST(ZeroCopy, LargeMessagesWrapAroundContiguously) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 8192;
  auto a = setup(name, Role::Pair, small);
  auto b = setup(name, Role::Pair);
  std::vector<std::uint16_t> data(2000);  // 4000 bytes: every other message wraps
  for (std::uint16_t round = 0; round < 50; ++round) {
    std::iota(data.begin(), data.end(), round);
    a.send(data);
    View view = b.read_view();
    const auto values = view.as_span<std::uint16_t>();
    ASSERT_EQ(values.size(), data.size());
    for (std::size_t i = 0; i < values.size(); ++i) {
      ASSERT_EQ(values[i], static_cast<std::uint16_t>(round + i)) << "round " << round;
    }
  }
}

TEST(ZeroCopy, DropOldestViewNoticesBeingOverwritten) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 4096;
  auto pub = setup(name, Role::Publisher, small);
  auto sub = setup(name, Role::Subscriber);
  pub.send(std::uint64_t{0});
  View view = sub.read_view();
  EXPECT_TRUE(view.intact());
  for (std::uint64_t i = 1; i < 200; ++i)
    pub.send(i);  // laps the ring
  EXPECT_FALSE(view.intact());
  view.release();
  const Message next = sub.read();
  EXPECT_GT(next.missed(), 0U);
}

TEST(ZeroCopy, BlockModeProtectsAHeldView) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 4096;
  auto a = setup(name, Role::Pair, small);
  auto b = setup(name, Role::Pair);
  a.send(std::uint64_t{77});
  View view = b.read_view();
  int sent = 0;
  while (a.try_send(std::uint64_t{1}))
    ++sent;
  EXPECT_LT(sent, 64);  // the held message still occupies room
  EXPECT_EQ(view.as<std::uint64_t>(), 77U);
  EXPECT_TRUE(view.intact());
}

TEST(ZeroCopy, LoanMustBeCommittedOnItsOwnThread) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto a = setup(name, Role::Pair);
  auto b = setup(name, Role::Pair);
  Loan loan = a.loan(4);
  std::thread other([&] { EXPECT_THROW(loan.commit(), UsageError); });
  other.join();
  loan.as<int>() = 5;
  loan.commit();
  EXPECT_EQ(b.read<int>(), 5);
}

TEST(ZeroCopy, TooLargeIsRejectedUpFront) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 4096;
  auto a = setup(name, Role::Pair, small);
  EXPECT_EQ(a.max_message_size(), 4064U);
  EXPECT_THROW(a.send(std::vector<char>(4065)), MessageTooLarge);
  EXPECT_THROW(a.loan(4065), MessageTooLarge);
  EXPECT_NO_THROW(a.send(std::vector<char>(4064)));
}

TEST(ZeroCopy, TimedAndTryLoans) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 4096;
  auto a = setup(name, Role::Pair, small);
  auto b = setup(name, Role::Pair);
  auto big = a.try_loan(4000);
  ASSERT_TRUE(big.has_value());
  big->commit();
  EXPECT_FALSE(a.try_loan(1000).has_value());
  EXPECT_FALSE(a.loan(1000, 20ms).has_value());
  EXPECT_EQ(b.read().size(), 4000U);
  EXPECT_TRUE(a.loan(1000, 1s).has_value());
}

}  // namespace
}  // namespace shmsock::test
