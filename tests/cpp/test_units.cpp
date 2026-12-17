// SPDX-License-Identifier: MIT
// Unit tests of the building blocks: parsing, validation, sizing, small helpers.
#include <sys/wait.h>
#include <unistd.h>

#include <cstring>
#include <string>

#include <gtest/gtest.h>

#include "detail/deadline.hpp"
#include "detail/layout.hpp"
#include "detail/ring.hpp"
#include "detail/segment.hpp"
#include "detail/shm_file.hpp"
#include "detail/sys.hpp"
#include "helpers.hpp"
#include "shmsock/shmsock.hpp"

namespace shmsock::test {
namespace {

using detail::parse_proc_stat;

TEST(ProcStat, ParsesCommandNamesWithSpacesAndParentheses) {
  const std::string text =
      "1234 (my (weird) name) S 1 1234 1234 0 -1 4194560 100 0 0 0 1 2 0 0 20 0 1 0 98765 "
      "1000 100 18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0 17 3 0 0 0 0 0\n";
  const auto stat = parse_proc_stat(text.data(), text.size());
  ASSERT_TRUE(stat.has_value());
  EXPECT_EQ(stat->state, 'S');
  EXPECT_EQ(stat->start_time, 98765U);
}

TEST(ProcStat, RejectsTruncatedInput) {
  const std::string text = "1234 (name) S 1 2 3";
  EXPECT_FALSE(parse_proc_stat(text.data(), text.size()).has_value());
  EXPECT_FALSE(parse_proc_stat("", 0).has_value());
}

TEST(ProcStat, ReadsOwnProcess) {
  const auto stat = detail::read_proc_stat(::getpid());
  ASSERT_TRUE(stat.has_value());
  EXPECT_GT(stat->start_time, 0U);
  EXPECT_EQ(stat->start_time, detail::self_start_time());
  EXPECT_TRUE(detail::process_alive(::getpid(), stat->start_time));
}

TEST(ProcessAlive, DetectsExitedZombieAndReapedChildren) {
  const pid_t child = ::fork();
  if (child == 0) ::_exit(0);
  const auto start = detail::read_proc_stat(child);
  // Wait until it is a zombie (exited, not reaped): kill() still succeeds for zombies.
  ASSERT_TRUE(eventually([&] {
    const auto s = detail::read_proc_stat(child);
    return s && s->state == 'Z';
  }));
  EXPECT_FALSE(detail::process_alive(child, start ? start->start_time : 0));
  wait_child(child);
  EXPECT_FALSE(detail::process_alive(child, 0));
}

TEST(ProcessAlive, DetectsPidReuseThroughStartTime) {
  const auto stat = detail::read_proc_stat(::getppid());
  ASSERT_TRUE(stat.has_value());
  EXPECT_TRUE(detail::process_alive(::getppid(), stat->start_time));
  EXPECT_FALSE(detail::process_alive(::getppid(), stat->start_time + 1));
  EXPECT_FALSE(detail::process_alive(0, 0));
  EXPECT_FALSE(detail::process_alive(-5, 0));
}

TEST(Names, AcceptsLettersDigitsDotDashUnderscore) {
  EXPECT_NO_THROW(detail::validate_name("a"));
  EXPECT_NO_THROW(detail::validate_name("robot.arm-1_telemetry"));
  EXPECT_NO_THROW(detail::validate_name(std::string(200, 'x')));
}

TEST(Names, RejectsEverythingElse) {
  EXPECT_THROW(detail::validate_name(""), ConfigError);
  EXPECT_THROW(detail::validate_name(std::string(201, 'x')), ConfigError);
  EXPECT_THROW(detail::validate_name("a/b"), ConfigError);
  EXPECT_THROW(detail::validate_name("has space"), ConfigError);
  EXPECT_THROW(detail::validate_name(".."), ConfigError);
  EXPECT_THROW(detail::validate_name("."), ConfigError);
  EXPECT_THROW(detail::validate_name("tilde~"), ConfigError);
  EXPECT_THROW((void)setup("bad/name", Role::Pair), ConfigError);
}

TEST(Capacity, RoundsUpToPowerOfTwoPages) {
  const auto page = detail::page_size();
  EXPECT_EQ(detail::round_capacity(1), page);
  EXPECT_EQ(detail::round_capacity(page + 1), 2 * page);
  EXPECT_EQ(detail::round_capacity(1U << 20U), 1U << 20U);
  EXPECT_EQ(detail::round_capacity((1U << 20U) + 1), 1U << 21U);
  EXPECT_THROW(detail::round_capacity(detail::kMaxCapacity + 1), ConfigError);
}

TEST(Config, AppliesPerPatternDefaults) {
  const auto pubsub = detail::resolve_config(Role::Publisher, {});
  EXPECT_EQ(pubsub.pattern, Pattern::PubSub);
  EXPECT_EQ(pubsub.on_full, OnFull::DropOldest);
  EXPECT_EQ(pubsub.capacity, kDefaultCapacity);
  EXPECT_EQ(pubsub.max_peers, kDefaultMaxPeers);

  EXPECT_EQ(detail::resolve_config(Role::QueueWriter, {}).on_full, OnFull::Block);
  EXPECT_EQ(detail::resolve_config(Role::Client, {}).on_full, OnFull::Block);
  EXPECT_EQ(detail::resolve_config(Role::Pair, {}).max_peers, 2U);

  Options drop;
  drop.on_full = OnFull::DropOldest;
  EXPECT_EQ(detail::resolve_config(Role::Pair, drop).on_full, OnFull::DropOldest);
}

TEST(Config, RejectsBadOptions) {
  Options o;
  o.max_peers = 1;
  EXPECT_THROW(detail::resolve_config(Role::QueueReader, o), ConfigError);
  EXPECT_NO_THROW(detail::resolve_config(Role::Server, o));  // one client is fine
  o.max_peers = kMaxPeersLimit + 1;
  EXPECT_THROW(detail::resolve_config(Role::Subscriber, o), ConfigError);

  Options perms;
  perms.permissions = 01777;
  EXPECT_THROW(detail::resolve_config(Role::Pair, perms), ConfigError);
  perms.permissions = 0400;
  EXPECT_THROW(detail::resolve_config(Role::Pair, perms), ConfigError);
  perms.permissions = 0660;
  EXPECT_NO_THROW(detail::resolve_config(Role::Pair, perms));
}

TEST(Layout, IsPageAlignedAndSizedForEveryRing) {
  const auto page = detail::page_size();
  for (auto pattern : {Pattern::Pair, Pattern::PubSub, Pattern::Queue, Pattern::Server}) {
    const auto l = detail::compute_layout(pattern, 1U << 16U, 8);
    EXPECT_EQ(l.header_bytes % page, 0U);
    EXPECT_EQ(l.participants_offset % detail::kCacheLine, 0U);
    EXPECT_EQ(l.rings_offset % detail::kCacheLine, 0U);
    EXPECT_EQ(l.file_size, l.header_bytes + l.ring_count * (1U << 16U));
  }
  EXPECT_EQ(detail::compute_layout(Pattern::Server, 4096, 8).ring_count, 9U);
  EXPECT_EQ(detail::compute_layout(Pattern::Server, 4096, 8).participant_count, 9U);
  EXPECT_EQ(detail::compute_layout(Pattern::Pair, 4096, 2).ring_count, 2U);
}

TEST(Records, AreAlignedAndSized) {
  EXPECT_EQ(detail::record_size(0), 32U);
  EXPECT_EQ(detail::record_size(1), 64U);
  EXPECT_EQ(detail::record_size(32), 64U);
  EXPECT_EQ(detail::record_size(33), 96U);
  EXPECT_EQ(detail::max_payload(4096), 4064U);
  EXPECT_EQ(detail::ring::needed_tail(0, 64, 4096), 0U);
  EXPECT_EQ(detail::ring::needed_tail(4096, 64, 4096), 64U);
  EXPECT_EQ(detail::ring::needed_tail(4000, 64, 4096), 0U);
  EXPECT_EQ(detail::ring::needed_tail(4040, 64, 4096), 8U);
}

TEST(PeerId, PacksIntoOneNumber) {
  const PeerId id{7, 123456};
  EXPECT_EQ(PeerId::from_value(id.value()), id);
  EXPECT_TRUE(id.valid());
  EXPECT_FALSE(PeerId{}.valid());
}

TEST(Deadline, Basics) {
  EXPECT_TRUE(detail::Deadline::never().infinite());
  EXPECT_FALSE(detail::Deadline::never().expired());
  EXPECT_TRUE(detail::Deadline::after(0ms).expired());
  EXPECT_TRUE(detail::Deadline::after(-5ms).expired());
  EXPECT_FALSE(detail::Deadline::after(1h).expired());
  EXPECT_LE(detail::Deadline::after(1h).slice(), detail::kPollInterval);
  EXPECT_TRUE(detail::Deadline::from(std::nullopt).infinite());
}

TEST(Strings, NamesAndPatterns) {
  EXPECT_EQ(to_string(Role::QueueWriter), "QueueWriter");
  EXPECT_EQ(to_string(Pattern::PubSub), "pub/sub");
  EXPECT_EQ(to_string(OnFull::DropOldest), "DropOldest");
  EXPECT_EQ(pattern_of(Role::Client), Pattern::Server);
  EXPECT_EQ(pattern_of(Role::Subscriber), Pattern::PubSub);
  EXPECT_EQ(pattern_of(Role::QueueReader), Pattern::Queue);
  EXPECT_EQ(pattern_of(Role::Pair), Pattern::Pair);
}

TEST(Sendable, ConvertsValuesRangesAndText) {
  EXPECT_EQ(detail::to_bytes(std::uint32_t{5}).size(), 4U);
  EXPECT_EQ(detail::to_bytes(std::string("hello")).size(), 5U);
  EXPECT_EQ(detail::to_bytes("hello").size(), 5U);  // no terminating NUL
  EXPECT_EQ(detail::to_bytes(std::vector<double>(3)).size(), 24U);
  const int arr[4] = {1, 2, 3, 4};
  EXPECT_EQ(detail::to_bytes(arr).size(), 16U);
  EXPECT_EQ(detail::to_bytes(Pose{}).size(), sizeof(Pose));

  // char arrays are C strings: up to the first NUL, never past the end of the array.
  const char unterminated[4] = {'a', 'b', 'c', 'd'};
  EXPECT_EQ(detail::to_bytes(unterminated).size(), 4U);
  char zeros[64] = {};
  EXPECT_EQ(detail::to_bytes(zeros).size(), 0U);
  const char with_nul[8] = "abc";
  EXPECT_EQ(detail::to_bytes(with_nul).size(), 3U);
  // Binary buffers are sent whole.
  const std::uint8_t binary[64] = {};
  EXPECT_EQ(detail::to_bytes(binary).size(), 64U);
  const std::array<char, 16> char_array{};
  EXPECT_EQ(detail::to_bytes(char_array).size(), 16U);
  static_assert(!Sendable<int*>);
  static_assert(Sendable<std::array<float, 3>>);
  static_assert(Readable<std::vector<Pose>>);
  static_assert(!Readable<std::vector<std::string>>);
}

TEST(Message, DecodesWithSizeChecks) {
  detail::SizeRule rule = detail::size_rule_for<std::uint64_t>();
  EXPECT_TRUE(rule.exact);
  EXPECT_EQ(rule.unit, 8U);
  EXPECT_NE(rule.type.find("unsigned"), std::string_view::npos);  // compiler-specific spelling
  EXPECT_THROW(detail::check_size(4, rule), TypeMismatch);
  EXPECT_NO_THROW(detail::check_size(8, rule));
  const auto vec = detail::size_rule_for<std::vector<float>>();
  EXPECT_NO_THROW(detail::check_size(12, vec));
  EXPECT_THROW(detail::check_size(13, vec), TypeMismatch);
}

}  // namespace
}  // namespace shmsock::test
