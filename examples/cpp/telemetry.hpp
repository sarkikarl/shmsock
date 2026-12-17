// SPDX-License-Identifier: MIT
// The message shared by examples/cpp/pubsub_telemetry.cpp and examples/python/telemetry.py.
// Plain fixed-size fields only, so Python can describe the same layout with ctypes.
#pragma once

#include <cstdint>

struct Telemetry {
  std::uint64_t timestamp_ns;  // steady clock
  double position[3];          // metres
  float battery;               // 0..1
  std::uint32_t sequence;
};
static_assert(sizeof(Telemetry) == 40);
