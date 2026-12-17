// SPDX-License-Identifier: MIT
// Queue channels: many writers, one reader.
#include <map>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

struct Job {
  std::uint32_t writer;
  std::uint32_t number;
};

TEST(Queue, ManyWriterProcessesOneReaderNothingLost) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 8192;  // forces writers to wait for the reader
  auto reader = setup(name, Role::QueueReader, small);

  constexpr std::uint32_t kWriters = 4;
  constexpr std::uint32_t kPerWriter = 5000;
  std::vector<pid_t> children;
  for (std::uint32_t w = 0; w < kWriters; ++w) {
    children.push_back(spawn([&, w] {
      auto writer = setup(name, Role::QueueWriter);
      for (std::uint32_t n = 0; n < kPerWriter; ++n)
        writer.send(Job{w, n});
      // Leaving is fine: the reader is still connected, so the queue keeps the messages.
    }));
  }

  std::map<std::uint32_t, std::uint32_t> next;  // writer -> next expected number
  for (std::uint32_t i = 0; i < kWriters * kPerWriter; ++i) {
    const Job job = reader.read<Job>();
    ASSERT_LT(job.writer, kWriters);
    ASSERT_EQ(job.number, next[job.writer]) << "out of order from writer " << job.writer;
    ++next[job.writer];
  }
  for (pid_t c : children)
    EXPECT_EQ(wait_child(c), 0);
  EXPECT_FALSE(reader.try_read().has_value());
}

TEST(Queue, OnlyOneReader) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto reader = setup(name, Role::QueueReader);
  EXPECT_THROW((void)setup(name, Role::QueueReader), ChannelFull);
  reader.shutdown();
  EXPECT_NO_THROW((void)setup(name, Role::QueueReader));
}

TEST(Queue, MessagesWaitForTheReader) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto writer = setup(name, Role::QueueWriter);
  for (int i = 0; i < 5; ++i)
    writer.send(i);
  auto reader = setup(name, Role::QueueReader);
  for (int i = 0; i < 5; ++i)
    EXPECT_EQ(reader.read<int>(), i);
}

TEST(Queue, ANewReaderContinuesWhereTheOldOneStopped) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto writer = setup(name, Role::QueueWriter);
  for (int i = 0; i < 10; ++i)
    writer.send(i);
  {
    auto first = setup(name, Role::QueueReader);
    for (int i = 0; i < 4; ++i)
      EXPECT_EQ(first.read<int>(), i);
  }
  auto second = setup(name, Role::QueueReader);
  for (int i = 4; i < 10; ++i)
    EXPECT_EQ(second.read<int>(), i);
}

TEST(Queue, ThreadsWithTheirOwnSockets) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options small;
  small.capacity = 4096;
  auto reader = setup(name, Role::QueueReader, small);
  constexpr std::uint32_t kThreads = 4;
  constexpr std::uint32_t kEach = 10'000;
  std::vector<std::thread> threads;
  for (std::uint32_t t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      auto writer = setup(name, Role::QueueWriter);
      for (std::uint32_t n = 0; n < kEach; ++n)
        writer.send(Job{t, n});
    });
  }
  std::map<std::uint32_t, std::uint32_t> next;
  for (std::uint32_t i = 0; i < kThreads * kEach; ++i) {
    const Job job = reader.read<Job>();
    ASSERT_EQ(job.number, next[job.writer]);
    ++next[job.writer];
  }
  for (auto& t : threads)
    t.join();
}

TEST(Queue, OneSocketSharedByManySendingThreads) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto reader = setup(name, Role::QueueReader);
  auto writer = setup(name, Role::QueueWriter);
  std::vector<std::thread> threads;
  for (std::uint32_t t = 0; t < 4; ++t) {
    threads.emplace_back([&, t] {
      for (std::uint32_t n = 0; n < 2000; ++n)
        writer.send(Job{t, n});
    });
  }
  std::map<std::uint32_t, std::uint32_t> next;
  for (int i = 0; i < 8000; ++i) {
    const Job job = reader.read<Job>();
    ASSERT_EQ(job.number, next[job.writer]);
    ++next[job.writer];
  }
  for (auto& t : threads)
    t.join();
}

TEST(Queue, WriterCannotReadAndReaderCannotSend) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto reader = setup(name, Role::QueueReader);
  auto writer = setup(name, Role::QueueWriter);
  EXPECT_THROW(writer.read(), UsageError);
  EXPECT_THROW(reader.send(1), UsageError);
}

}  // namespace
}  // namespace shmsock::test
