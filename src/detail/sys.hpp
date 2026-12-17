// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// Thin, Linux-specific wrappers: futexes, robust mutexes, process liveness and fork tracking.
#pragma once

#include <pthread.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <optional>

namespace shmsock::detail {

// --- futex -----------------------------------------------------------------------------------

/// Sleep while `word` still equals `expected`, at most `timeout`. Returns early when woken,
/// on a signal, or immediately if the value already changed. Works across processes.
void futex_wait(std::atomic<std::uint32_t>& word, std::uint32_t expected,
                std::chrono::nanoseconds timeout) noexcept;

/// Wake every process and thread sleeping on `word`.
void futex_wake_all(std::atomic<std::uint32_t>& word) noexcept;

// --- robust, process-shared mutex ------------------------------------------------------------

/// Initialise a mutex that lives in shared memory and survives its owner crashing.
void init_shared_mutex(pthread_mutex_t& mutex);

/// Lock `mutex`. timeout: std::nullopt = wait forever, zero = try once.
/// Returns false on timeout. If the previous owner died while holding it, the lock is
/// recovered (the data it protects is designed to stay consistent in that case).
bool lock_shared_mutex(pthread_mutex_t& mutex, std::optional<std::chrono::nanoseconds> timeout);

/// Unlock. Returns the pthread error code (EPERM when called from a thread that is not the
/// owner).
int unlock_shared_mutex(pthread_mutex_t& mutex) noexcept;

/// RAII owner of a locked shared mutex.
class SharedMutexLock {
 public:
  SharedMutexLock() = default;
  explicit SharedMutexLock(pthread_mutex_t& mutex) : mutex_(&mutex) {
    lock_shared_mutex(mutex, std::nullopt);
  }
  /// Adopt a mutex that is already locked.
  static SharedMutexLock adopt(pthread_mutex_t& mutex) noexcept {
    SharedMutexLock lock;
    lock.mutex_ = &mutex;
    return lock;
  }
  SharedMutexLock(SharedMutexLock&& other) noexcept : mutex_(other.mutex_) {
    other.mutex_ = nullptr;
  }
  SharedMutexLock& operator=(SharedMutexLock&&) = delete;
  SharedMutexLock(const SharedMutexLock&) = delete;
  SharedMutexLock& operator=(const SharedMutexLock&) = delete;
  ~SharedMutexLock() {
    if (mutex_ != nullptr) unlock_shared_mutex(*mutex_);
  }
  /// Stop owning the mutex without unlocking it (it stays locked).
  pthread_mutex_t* release() noexcept {
    auto* m = mutex_;
    mutex_ = nullptr;
    return m;
  }

 private:
  pthread_mutex_t* mutex_ = nullptr;
};

// --- processes -------------------------------------------------------------------------------

struct ProcStat {
  char state = '?';              ///< R, S, D, Z, ... from /proc/<pid>/stat
  std::uint64_t start_time = 0;  ///< clock ticks after boot
};

/// Parse /proc/<pid>/stat. std::nullopt if the process does not exist or is unreadable.
std::optional<ProcStat> read_proc_stat(int pid) noexcept;

/// Parse the contents of a /proc/<pid>/stat file (exposed for tests).
std::optional<ProcStat> parse_proc_stat(const char* text, std::size_t length) noexcept;

/// Start time of the calling process (0 if /proc is unavailable).
std::uint64_t self_start_time() noexcept;

/// True if the process `pid` that started at `start_time` is still running (not a zombie,
/// and the pid was not reused by a newer process). start_time 0 skips the reuse check.
bool process_alive(int pid, std::uint64_t start_time) noexcept;

/// Number of fork()s that led to the calling process. A socket remembers the value it was
/// created with to detect that it was inherited by a child process.
std::uint64_t fork_generation() noexcept;

}  // namespace shmsock::detail
