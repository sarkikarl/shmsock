// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
#include "detail/sys.hpp"

#include <fcntl.h>
#include <linux/futex.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <charconv>
#include <climits>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <string_view>

#include "shmsock/errors.hpp"

namespace shmsock::detail {

namespace {

timespec to_timespec(std::chrono::nanoseconds d) noexcept {
  const auto secs = std::chrono::duration_cast<std::chrono::seconds>(d);
  timespec ts{};
  ts.tv_sec = static_cast<time_t>(secs.count());
  ts.tv_nsec = static_cast<long>((d - secs).count());
  return ts;
}

timespec monotonic_after(std::chrono::nanoseconds d) noexcept {
  timespec now{};
  clock_gettime(CLOCK_MONOTONIC, &now);
  timespec add = to_timespec(d);
  now.tv_sec += add.tv_sec;
  now.tv_nsec += add.tv_nsec;
  if (now.tv_nsec >= 1'000'000'000L) {
    now.tv_sec += 1;
    now.tv_nsec -= 1'000'000'000L;
  }
  return now;
}

std::atomic<std::uint64_t> g_fork_generation{0};

void on_fork_child() noexcept {
  g_fork_generation.fetch_add(1, std::memory_order_relaxed);
}

// Registered before main() so every fork() is counted, even before the first socket exists.
[[maybe_unused]] const int g_atfork_registered = pthread_atfork(nullptr, nullptr, &on_fork_child);

}  // namespace

// --- futex -----------------------------------------------------------------------------------

void futex_wait(std::atomic<std::uint32_t>& word, std::uint32_t expected,
                std::chrono::nanoseconds timeout) noexcept {
  static_assert(sizeof(std::atomic<std::uint32_t>) == sizeof(std::uint32_t));
  if (timeout <= std::chrono::nanoseconds::zero()) return;
  const timespec ts = to_timespec(timeout);
  // Not FUTEX_PRIVATE: the word lives in memory shared with other processes. EINTR, EAGAIN
  // (value changed) and ETIMEDOUT all mean "go and re-check", so the result is ignored.
  syscall(SYS_futex, reinterpret_cast<std::uint32_t*>(&word), FUTEX_WAIT, expected, &ts, nullptr,
          0);
}

void futex_wake_all(std::atomic<std::uint32_t>& word) noexcept {
  syscall(SYS_futex, reinterpret_cast<std::uint32_t*>(&word), FUTEX_WAKE, INT_MAX, nullptr, nullptr,
          0);
}

// --- robust mutex ----------------------------------------------------------------------------

void init_shared_mutex(pthread_mutex_t& mutex) {
  pthread_mutexattr_t attr;
  if (int rc = pthread_mutexattr_init(&attr); rc != 0) {
    throw SystemError(rc, "shmsock: pthread_mutexattr_init");
  }
  int rc = pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
  if (rc == 0) rc = pthread_mutexattr_setrobust(&attr, PTHREAD_MUTEX_ROBUST);
  if (rc == 0) rc = pthread_mutex_init(&mutex, &attr);
  pthread_mutexattr_destroy(&attr);
  if (rc != 0) throw SystemError(rc, "shmsock: initialising a shared mutex");
}

bool lock_shared_mutex(pthread_mutex_t& mutex, std::optional<std::chrono::nanoseconds> timeout) {
  // Uncontended fast path first: no clock reading needed.
  int rc = pthread_mutex_trylock(&mutex);
  if (rc == EBUSY) {
    if (!timeout) {
      rc = pthread_mutex_lock(&mutex);
    } else if (*timeout > std::chrono::nanoseconds::zero()) {
      const timespec at = monotonic_after(*timeout);
      rc = pthread_mutex_clocklock(&mutex, CLOCK_MONOTONIC, &at);
    }
  }
  switch (rc) {
    case 0:
      return true;
    case EBUSY:
    case ETIMEDOUT:
      return false;
    case EOWNERDEAD:
      // The previous owner crashed while holding the lock. Everything it guards is only
      // made visible by a final atomic store, so a half-finished update is simply ignored.
      pthread_mutex_consistent(&mutex);
      return true;
    case ENOTRECOVERABLE:
      throw Error(
          "shmsock: a channel lock is unrecoverable (a process crashed in an unexpected way). "
          "Remove the channel with `shmsock rm <name>` and reconnect.");
    default:
      throw SystemError(rc, "shmsock: locking a shared mutex");
  }
}

int unlock_shared_mutex(pthread_mutex_t& mutex) noexcept {
  return pthread_mutex_unlock(&mutex);
}

// --- processes -------------------------------------------------------------------------------

std::optional<ProcStat> parse_proc_stat(const char* text, std::size_t length) noexcept {
  // Format: "pid (comm) state ppid ... starttime ...". comm may contain spaces and ')', so
  // parse from the LAST ')'. After it, field 3 (state) is first and starttime is field 22.
  const std::string_view s(text, length);
  const auto close = s.rfind(')');
  if (close == std::string_view::npos || close + 2 >= s.size()) return std::nullopt;
  std::string_view rest = s.substr(close + 2);

  ProcStat out;
  out.state = rest.empty() ? '?' : rest.front();
  int field = 3;
  while (!rest.empty() && field < 22) {
    const auto space = rest.find(' ');
    if (space == std::string_view::npos) return std::nullopt;
    rest.remove_prefix(space + 1);
    ++field;
  }
  if (field != 22) return std::nullopt;
  const auto end = rest.find(' ');
  const std::string_view value = rest.substr(0, end);
  const auto [ptr, ec] = std::from_chars(value.data(), value.data() + value.size(), out.start_time);
  if (ec != std::errc{}) return std::nullopt;
  return out;
}

std::optional<ProcStat> read_proc_stat(int pid) noexcept {
  std::array<char, 64> path{};
  std::snprintf(path.data(), path.size(), "/proc/%d/stat", pid);
  const int fd = ::open(path.data(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) return std::nullopt;
  std::array<char, 1024> buffer{};
  ssize_t total = 0;
  for (;;) {
    const ssize_t n =
        ::read(fd, buffer.data() + total, buffer.size() - static_cast<std::size_t>(total));
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) break;
    total += n;
    if (static_cast<std::size_t>(total) == buffer.size()) break;
  }
  ::close(fd);
  if (total <= 0) return std::nullopt;
  return parse_proc_stat(buffer.data(), static_cast<std::size_t>(total));
}

std::uint64_t self_start_time() noexcept {
  const auto stat = read_proc_stat(static_cast<int>(::getpid()));
  return stat ? stat->start_time : 0;
}

bool process_alive(int pid, std::uint64_t start_time) noexcept {
  if (pid <= 0) return false;
  if (pid == ::getpid()) return true;
  if (::kill(pid, 0) != 0 && errno == ESRCH) return false;
  // kill() succeeds for zombies and for unrelated processes that reused the pid, so confirm
  // with /proc. If /proc is unreadable (hidepid), trust kill().
  const auto stat = read_proc_stat(pid);
  if (!stat) return ::kill(pid, 0) == 0 || errno == EPERM;
  if (stat->state == 'Z' || stat->state == 'X' || stat->state == 'x') return false;
  if (start_time != 0 && stat->start_time != start_time) return false;
  return true;
}

std::uint64_t fork_generation() noexcept {
  return g_fork_generation.load(std::memory_order_relaxed);
}

}  // namespace shmsock::detail
