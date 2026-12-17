// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// Measures shmsock on this machine and prints Markdown tables:
//   1. latency:    ping-pong between two processes, compared with an AF_UNIX socketpair
//   2. throughput: one writer process -> one reader process, copying and zero-copy. In both
//      modes the writer writes every payload byte and the reader reads every byte, as a real
//      producer and consumer would; zero-copy only removes the copies in between.
//
//   ./shmsock_bench           full run (~20 s)
//   ./shmsock_bench --quick   smaller counts (~3 s)
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "shmsock/shmsock.hpp"

namespace {

using Clock = std::chrono::steady_clock;

struct Percentiles {
  double p50_us;
  double p99_us;
  double p999_us;
};

Percentiles one_way(std::vector<double>& rtt_ns) {
  std::sort(rtt_ns.begin(), rtt_ns.end());
  auto at = [&](double q) {
    const auto index = static_cast<std::size_t>(q * static_cast<double>(rtt_ns.size() - 1));
    return rtt_ns[index] / 2.0 / 1000.0;  // one-way = round trip / 2, in microseconds
  };
  return {at(0.50), at(0.99), at(0.999)};
}

std::string channel(const char* tag) {
  return std::string("bench-") + std::to_string(getpid()) + "-" + tag;
}

// --- latency ---------------------------------------------------------------------------------

Percentiles shmsock_latency(std::size_t size, int rounds) {
  const auto name = channel("latency");
  auto ping = shmsock::setup(name, shmsock::Role::Pair);
  const pid_t child = fork();
  if (child == 0) {
    auto pong = shmsock::setup(name, shmsock::Role::Pair);
    for (;;) {
      const shmsock::Message m = pong.read();
      if (m.empty()) break;
      pong.send_bytes(m.bytes());
    }
    pong.shutdown();
    _exit(0);
  }
  std::vector<std::byte> payload(size, std::byte{0x5A});
  std::vector<double> rtt;
  rtt.reserve(static_cast<std::size_t>(rounds));
  for (int i = 0; i < rounds + 1000; ++i) {  // the first 1000 are warm-up
    const auto start = Clock::now();
    ping.send(payload);
    const shmsock::Message echo = ping.read();
    const auto end = Clock::now();
    if (i >= 1000) rtt.push_back(std::chrono::duration<double, std::nano>(end - start).count());
  }
  ping.send(std::vector<std::byte>{});  // stop the child
  waitpid(child, nullptr, 0);
  return one_way(rtt);
}

Percentiles unix_socket_latency(std::size_t size, int rounds) {
  int fds[2];
  if (socketpair(AF_UNIX, SOCK_SEQPACKET, 0, fds) != 0) return {0, 0, 0};
  const pid_t child = fork();
  std::vector<char> buffer(std::max<std::size_t>(size, 1));
  if (child == 0) {
    close(fds[0]);
    for (;;) {
      const ssize_t n = recv(fds[1], buffer.data(), buffer.size(), 0);
      if (n <= 0) break;
      send(fds[1], buffer.data(), static_cast<std::size_t>(n), 0);
    }
    _exit(0);
  }
  close(fds[1]);
  std::vector<double> rtt;
  for (int i = 0; i < rounds + 1000; ++i) {
    const auto start = Clock::now();
    send(fds[0], buffer.data(), buffer.size(), 0);
    recv(fds[0], buffer.data(), buffer.size(), 0);
    const auto end = Clock::now();
    if (i >= 1000) rtt.push_back(std::chrono::duration<double, std::nano>(end - start).count());
  }
  close(fds[0]);
  waitpid(child, nullptr, 0);
  return one_way(rtt);
}

// --- throughput ------------------------------------------------------------------------------

/// Produce a payload: write every byte (what a real producer does, e.g. render a frame).
void produce(std::byte* out, std::size_t size, std::uint64_t i) {
  std::memset(out, static_cast<int>(i & 0xFFU), size);
}

/// Consume a payload: read every byte (what a real consumer does, e.g. process a frame).
std::uint64_t consume(const std::byte* in, std::size_t size) {
  std::uint64_t sum = 0;
  std::size_t at = 0;
  for (; at + 8 <= size; at += 8) {
    std::uint64_t word = 0;
    std::memcpy(&word, in + at, 8);
    sum += word;
  }
  for (; at < size; ++at)
    sum += static_cast<std::uint64_t>(in[at]);
  return sum;
}

struct Rate {
  double messages_per_s;
  double gigabytes_per_s;
};

Rate throughput(std::size_t size, std::uint64_t count, bool zero_copy) {
  const auto name = channel(zero_copy ? "zc" : "copy");
  shmsock::Options options;
  options.capacity = std::max<std::size_t>(std::size_t{8} << 20U, 8 * (size + 64));
  auto reader = shmsock::setup(name, shmsock::Role::QueueReader, options);

  const pid_t child = fork();
  if (child == 0) {
    auto writer = shmsock::setup(name, shmsock::Role::QueueWriter);
    std::vector<std::byte> payload(size);
    for (std::uint64_t i = 0; i < count; ++i) {
      if (zero_copy) {
        shmsock::Loan loan = writer.loan(size);
        produce(loan.data(), size, i);  // straight into shared memory
        loan.commit();
      } else {
        produce(payload.data(), size, i);  // into a local buffer ...
        writer.send(payload);              // ... then copied into shared memory
      }
    }
    writer.shutdown();
    _exit(0);
  }

  // The clock starts at the first message, so process start-up is not measured.
  std::uint64_t checksum = 0;
  Clock::time_point start;
  for (std::uint64_t i = 0; i < count; ++i) {
    if (zero_copy) {
      shmsock::View view = reader.read_view();
      if (i == 0) start = Clock::now();
      checksum += consume(view.data(), view.size());  // in place
    } else {
      const shmsock::Message m = reader.read();  // copied out of shared memory ...
      if (i == 0) start = Clock::now();
      checksum += consume(m.data(), m.size());  // ... then used
    }
  }
  const std::chrono::duration<double> elapsed = Clock::now() - start;
  waitpid(child, nullptr, 0);
  if (checksum == 0xFFFF'FFFF'FFFF'FFFFULL) std::puts("");  // keep the loop observable
  const double per_s = static_cast<double>(count - 1) / elapsed.count();
  return {per_s, per_s * static_cast<double>(size) / 1e9};
}

std::string size_label(std::size_t size) {
  if (size >= (1U << 20U)) return std::to_string(size >> 20U) + " MiB";
  if (size >= 1024) return std::to_string(size >> 10U) + " KiB";
  return std::to_string(size) + " B";
}

}  // namespace

int main(int argc, char** argv) {
  const bool quick = argc > 1 && std::string(argv[1]) == "--quick";
  const int rounds = quick ? 20'000 : 200'000;

  std::printf("## Latency (one way, two processes, ping-pong)\n\n");
  std::printf("| message | shmsock p50 | p99 | p99.9 | AF_UNIX p50 | p99 | p99.9 |\n");
  std::printf("|---|---|---|---|---|---|---|\n");
  for (const std::size_t size : {std::size_t{8}, std::size_t{1024}}) {
    const auto s = shmsock_latency(size, rounds);
    const auto u = unix_socket_latency(size, rounds);
    std::printf("| %s | %.2f us | %.2f us | %.2f us | %.2f us | %.2f us | %.2f us |\n",
                size_label(size).c_str(), s.p50_us, s.p99_us, s.p999_us, u.p50_us, u.p99_us,
                u.p999_us);
    std::fflush(stdout);
  }

  std::printf("\n## Throughput (one writer process -> one reader process)\n\n");
  std::printf("| message | copy: msgs/s | copy: GB/s | zero-copy: msgs/s | zero-copy: GB/s |\n");
  std::printf("|---|---|---|---|---|\n");
  for (const std::size_t size :
       {std::size_t{64}, std::size_t{4096}, std::size_t{65536}, std::size_t{1} << 20U}) {
    // About 2 GB (0.2 GB quick) per run, capped at 5 M messages.
    const std::uint64_t budget = quick ? 200'000'000ULL : 2'000'000'000ULL;
    const std::uint64_t count =
        std::clamp<std::uint64_t>(budget / size, 1000, quick ? 500'000 : 5'000'000);
    const auto copy = throughput(size, count, false);
    const auto zc = throughput(size, count, true);
    std::printf("| %s | %.2f M | %.2f | %.2f M | %.2f |\n", size_label(size).c_str(),
                copy.messages_per_s / 1e6, copy.gigabytes_per_s, zc.messages_per_s / 1e6,
                zc.gigabytes_per_s);
    std::fflush(stdout);
  }
  std::printf(
      "\nThe writer writes and the reader reads every payload byte in both modes. Zero-copy "
      "(Loan + View)\nworks on the bytes in shared memory directly, so the two copies of the "
      "copying path disappear.\n");
  return 0;
}
