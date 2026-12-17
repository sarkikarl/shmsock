// SPDX-License-Identifier: MIT
// Many producer processes feed one consumer through a Queue channel.
//
//   ./queue_workers [producers] [jobs-per-producer]
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <vector>

#include "shmsock/shmsock.hpp"

struct Job {
  std::uint32_t producer;
  std::uint32_t number;
  double payload[6];
};

int main(int argc, char** argv) {
  const auto producers = argc > 1 ? static_cast<std::uint32_t>(std::atoi(argv[1])) : 4U;
  const auto jobs = argc > 2 ? static_cast<std::uint32_t>(std::atoi(argv[2])) : 250'000U;
  const char* channel = "example-jobs";

  try {
    // The consumer joins first so no producer ever waits for a reader to appear.
    auto consumer = shmsock::setup(channel, shmsock::Role::QueueReader);

    std::vector<pid_t> children;
    for (std::uint32_t p = 0; p < producers; ++p) {
      const pid_t pid = fork();
      if (pid == 0) {
        auto producer = shmsock::setup(channel, shmsock::Role::QueueWriter);
        for (std::uint32_t n = 0; n < jobs; ++n)
          producer.send(Job{p, n, {}});
        producer.shutdown();
        _exit(0);
      }
      children.push_back(pid);
    }

    const auto start = std::chrono::steady_clock::now();
    std::vector<std::uint32_t> next(producers, 0);
    const std::uint64_t total = std::uint64_t{producers} * jobs;
    for (std::uint64_t i = 0; i < total; ++i) {
      const Job job = consumer.read<Job>();
      if (job.number != next[job.producer]++) {
        std::fprintf(stderr, "out of order from producer %u!\n", job.producer);
        return 1;
      }
    }
    const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start;
    for (pid_t c : children)
      waitpid(c, nullptr, 0);

    std::printf("%llu jobs from %u producers in %.3f s: %.2f M jobs/s, all in order\n",
                static_cast<unsigned long long>(total), producers, elapsed.count(),
                static_cast<double>(total) / elapsed.count() / 1e6);
  } catch (const shmsock::Error& e) {
    std::fprintf(stderr, "%s\n", e.what());
    return 1;
  }
  return 0;
}
