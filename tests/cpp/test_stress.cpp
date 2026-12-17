// SPDX-License-Identifier: MIT
// Stress tests: concurrent writers and readers must never see torn or corrupted messages.
#include <random>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

/// Fill a message of `size` bytes whose content is derived from `seed`.
void fill(std::vector<std::uint8_t>& out, std::uint64_t seed, std::size_t size) {
  out.resize(size);
  std::uint64_t x = seed * 0x9E3779B97F4A7C15ULL + 1;
  for (auto& b : out) {
    x ^= x << 13U;
    x ^= x >> 7U;
    x ^= x << 17U;
    b = static_cast<std::uint8_t>(x);
  }
  if (size >= 8) std::memcpy(out.data(), &seed, 8);  // first 8 bytes: the seed itself
}

bool verify(std::span<const std::byte> bytes) {
  if (bytes.size() < 8) return true;
  std::uint64_t seed = 0;
  std::memcpy(&seed, bytes.data(), 8);
  std::vector<std::uint8_t> expected;
  fill(expected, seed, bytes.size());
  return std::memcmp(expected.data(), bytes.data(), bytes.size()) == 0;
}

TEST(Stress, DropOldestReadersNeverSeeTornMessages) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 16384;  // small ring: readers get lapped constantly
  auto pub = setup(name, Role::Publisher, small);
  std::vector<Socket> subs;
  for (int i = 0; i < 2; ++i)
    subs.push_back(setup(name, Role::Subscriber));

  std::atomic<bool> done{false};
  std::thread writer([&] {
    std::mt19937_64 rng(1234);
    std::vector<std::uint8_t> buffer;
    for (std::uint64_t seed = 1; seed < 200'000; ++seed) {
      fill(buffer, seed, 8 + rng() % 3000);
      pub.send(buffer);
    }
    done = true;
  });

  std::vector<std::thread> readers;
  std::atomic<std::uint64_t> checked{0};
  for (std::size_t r = 0; r < subs.size(); ++r) {
    readers.emplace_back([&, r] {
      std::uint64_t last_seed = 0;
      while (!done || subs[r].poll()) {
        if (r == 0) {
          auto m = subs[r].read(10ms);
          if (!m) continue;
          ASSERT_TRUE(verify(m->bytes())) << "torn message";
          std::uint64_t seed = 0;
          std::memcpy(&seed, m->data(), 8);
          ASSERT_GT(seed, last_seed);
          last_seed = seed;
        } else {
          auto v = subs[r].read_view(10ms);
          if (!v) continue;
          const bool ok = verify(v->bytes());
          ASSERT_TRUE(ok || !v->intact()) << "torn view that claims to be intact";
        }
        ++checked;
      }
    });
  }
  writer.join();
  for (auto& t : readers)
    t.join();
  EXPECT_GT(checked.load(), 1000U);
}

TEST(Stress, BlockModeDeliversEverythingIntactAcrossProcesses) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 16384;
  auto reader = setup(name, Role::QueueReader, small);
  constexpr int kWriters = 3;
  constexpr std::uint64_t kEach = 20'000;
  std::vector<pid_t> children;
  for (int w = 0; w < kWriters; ++w) {
    children.push_back(spawn([&, w] {
      auto writer = setup(name, Role::QueueWriter);
      std::mt19937_64 rng(static_cast<std::uint64_t>(w));
      std::vector<std::uint8_t> buffer;
      for (std::uint64_t i = 0; i < kEach; ++i) {
        fill(buffer, (static_cast<std::uint64_t>(w) << 40U) | (i + 1), 8 + rng() % 1500);
        writer.send(buffer);
      }
    }));
  }
  std::vector<std::uint64_t> next(kWriters, 1);
  for (std::uint64_t i = 0; i < kWriters * kEach; ++i) {
    const Message m = reader.read();
    ASSERT_TRUE(verify(m.bytes()));
    std::uint64_t seed = 0;
    std::memcpy(&seed, m.data(), 8);
    const auto w = static_cast<std::size_t>(seed >> 40U);
    ASSERT_LT(w, next.size());
    ASSERT_EQ(seed & 0xFF'FFFF'FFFFULL, next[w]);
    ++next[w];
  }
  for (pid_t c : children)
    EXPECT_EQ(wait_child(c), 0);
}

}  // namespace
}  // namespace shmsock::test
