// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
#pragma once

#include <algorithm>
#include <chrono>
#include <optional>

namespace shmsock::detail {

/// How often blocked calls wake up on their own to notice crashed peers and shutdown().
inline constexpr std::chrono::nanoseconds kPollInterval = std::chrono::milliseconds(100);
/// At most this often a waiting socket checks (via /proc) whether its peer's process died.
inline constexpr std::chrono::nanoseconds kLivenessInterval = std::chrono::milliseconds(100);

/// A point in time after which a blocking call gives up. Default-constructed = never.
class Deadline {
 public:
  using Clock = std::chrono::steady_clock;

  Deadline() = default;

  static Deadline never() noexcept { return Deadline{}; }
  static Deadline after(std::chrono::nanoseconds timeout) noexcept {
    Deadline d;
    d.infinite_ = false;
    d.at_ = Clock::now() + std::max(timeout, std::chrono::nanoseconds::zero());
    return d;
  }
  /// std::nullopt = wait forever, zero = do not wait.
  static Deadline from(std::optional<std::chrono::nanoseconds> timeout) noexcept {
    return timeout ? after(*timeout) : never();
  }

  [[nodiscard]] bool infinite() const noexcept { return infinite_; }
  [[nodiscard]] bool expired() const noexcept { return !infinite_ && Clock::now() >= at_; }

  [[nodiscard]] std::chrono::nanoseconds remaining() const noexcept {
    if (infinite_) return std::chrono::nanoseconds::max();
    return std::max(std::chrono::nanoseconds::zero(),
                    std::chrono::duration_cast<std::chrono::nanoseconds>(at_ - Clock::now()));
  }

  /// How long to sleep next: the remaining time, but at most `max_slice`.
  [[nodiscard]] std::chrono::nanoseconds slice(
      std::chrono::nanoseconds max_slice = kPollInterval) const noexcept {
    return std::min(remaining(), max_slice);
  }

 private:
  bool infinite_ = true;
  Clock::time_point at_{};
};

}  // namespace shmsock::detail
