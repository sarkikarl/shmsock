// SPDX-License-Identifier: MIT
// Publish a telemetry struct at 50 Hz; any number of subscribers print it.
//
//   ./pubsub_telemetry pub
//   ./pubsub_telemetry sub        (start as many as you like, in C++ or Python:
//                                  python examples/python/telemetry.py sub)
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdio>
#include <string>
#include <thread>

#include "shmsock/shmsock.hpp"
#include "telemetry.hpp"

namespace {
volatile std::sig_atomic_t g_stop = 0;
void on_signal(int) {
  g_stop = 1;
}

std::uint64_t now_ns() {
  return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                        std::chrono::steady_clock::now().time_since_epoch())
                                        .count());
}

int publish() {
  auto pub = shmsock::setup("example-telemetry", shmsock::Role::Publisher);
  std::printf("publishing on 'example-telemetry' (Ctrl+C stops)\n");
  for (std::uint32_t seq = 0; g_stop == 0; ++seq) {
    const double t = seq * 0.02;
    pub.send(Telemetry{now_ns(),
                       {std::cos(t), std::sin(t), 0.1 * t},
                       1.0F - 0.0001F * static_cast<float>(seq % 10000),
                       seq});
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return 0;
}

int subscribe() {
  auto sub = shmsock::setup("example-telemetry", shmsock::Role::Subscriber);
  std::printf("subscribed to 'example-telemetry' (Ctrl+C stops)\n");
  while (g_stop == 0) {
    auto message = sub.read(std::chrono::milliseconds(200));
    if (!message) continue;
    const auto t = message->as<Telemetry>();
    const double latency_us = static_cast<double>(now_ns() - t.timestamp_ns) / 1000.0;
    std::printf("#%-6u pos=(%+.3f, %+.3f, %+.3f) battery=%.1f%% latency=%.1f us%s\n", t.sequence,
                t.position[0], t.position[1], t.position[2], 100.0 * t.battery, latency_us,
                message->missed() ? " (missed some)" : "");
  }
  return 0;
}
}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  const std::string mode = argc > 1 ? argv[1] : "";
  try {
    if (mode == "pub") return publish();
    if (mode == "sub") return subscribe();
  } catch (const shmsock::Error& e) {
    std::fprintf(stderr, "%s\n", e.what());
    return 1;
  }
  std::fprintf(stderr, "usage: %s pub|sub\n", argv[0]);
  return 2;
}
