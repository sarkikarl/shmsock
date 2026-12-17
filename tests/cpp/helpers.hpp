// SPDX-License-Identifier: MIT
// Test helpers: unique channel names, child processes, waiting with timeouts.
#pragma once

#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <exception>
#include <functional>
#include <string>
#include <thread>

#include <gtest/gtest.h>

#include "shmsock/shmsock.hpp"

namespace shmsock::test {

using namespace std::chrono_literals;

/// A channel name unique to this process and test, so tests can run in parallel.
inline std::string unique_name(const std::string& tag = "") {
  static std::atomic<int> counter{0};
  const auto* info = ::testing::UnitTest::GetInstance()->current_test_info();
  std::string name = "test-" + std::to_string(::getpid()) + "-" + std::to_string(counter++);
  if (info != nullptr) name += std::string("-") + info->name();
  if (!tag.empty()) name += "-" + tag;
  for (char& c : name) {
    const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                    c == '.' || c == '_' || c == '-';
    if (!ok) c = '_';
  }
  return name.substr(0, 200);
}

inline std::string path_of(const std::string& name) {
  return std::string(shm_directory()) + "/shmsock." + name;
}

inline bool channel_file_exists(const std::string& name) {
  struct stat st{};
  return ::stat(path_of(name).c_str(), &st) == 0;
}

/// Removes a channel when the test ends, even if it fails half-way.
class ChannelCleanup {
 public:
  explicit ChannelCleanup(std::string name) : name_(std::move(name)) {}
  ~ChannelCleanup() { remove_channel(name_); }
  ChannelCleanup(const ChannelCleanup&) = delete;
  ChannelCleanup& operator=(const ChannelCleanup&) = delete;

 private:
  std::string name_;
};

/// Run `body` in a child process. The child exits with 0 if `body` returns, 1 if it throws.
/// The child never returns into the test framework.
inline pid_t spawn(const std::function<void()>& body) {
  std::fflush(nullptr);
  const pid_t pid = ::fork();
  if (pid != 0) return pid;
  int code = 0;
  try {
    body();
  } catch (const std::exception& e) {
    std::fprintf(stderr, "[child %d] %s\n", ::getpid(), e.what());
    code = 1;
  } catch (...) {
    code = 2;
  }
  std::fflush(nullptr);
  ::_exit(code);
}

/// Wait for a child; returns its exit code, or 128+signal if it was killed.
inline int wait_child(pid_t pid) {
  int status = 0;
  while (::waitpid(pid, &status, 0) < 0) {
  }
  if (WIFEXITED(status)) return WEXITSTATUS(status);
  if (WIFSIGNALED(status)) return 128 + WTERMSIG(status);
  return -1;
}

/// Poll `condition` until it holds or `timeout` passes.
inline bool eventually(const std::function<bool()>& condition,
                       std::chrono::milliseconds timeout = 5s) {
  const auto end = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < end) {
    if (condition()) return true;
    std::this_thread::sleep_for(5ms);
  }
  return condition();
}

/// A small fixed-size message used across tests.
struct Pose {
  double x;
  double y;
  double z;
  std::uint32_t id;
};

}  // namespace shmsock::test
