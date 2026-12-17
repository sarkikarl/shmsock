// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// Shared-memory files in /dev/shm and their mappings.
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace shmsock::detail {

/// Directory holding the shared-memory objects (what shm_open() uses on Linux).
inline constexpr std::string_view kShmDir = "/dev/shm";
/// Every channel file is named <kFilePrefix><channel name>.
inline constexpr std::string_view kFilePrefix = "shmsock.";
/// Temporary files used while creating a channel when O_TMPFILE is unavailable.
inline constexpr std::string_view kTempPrefix = "shmsock.~tmp.";
inline constexpr std::size_t kMaxNameLength = 200;

/// Throws ConfigError unless `name` is 1-200 characters of [A-Za-z0-9._-].
void validate_name(std::string_view name);
std::string channel_path(std::string_view name);
std::size_t page_size() noexcept;

/// Owning file descriptor.
class Fd {
 public:
  Fd() = default;
  explicit Fd(int fd) noexcept : fd_(fd) {}
  Fd(Fd&& other) noexcept : fd_(other.fd_) { other.fd_ = -1; }
  Fd& operator=(Fd&& other) noexcept;
  Fd(const Fd&) = delete;
  Fd& operator=(const Fd&) = delete;
  ~Fd();
  [[nodiscard]] int get() const noexcept { return fd_; }
  [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }

 private:
  int fd_ = -1;
};

/// Owning memory mapping.
class Mapping {
 public:
  Mapping() = default;
  Mapping(void* address, std::size_t length) noexcept : address_(address), length_(length) {}
  Mapping(Mapping&& other) noexcept;
  Mapping& operator=(Mapping&& other) noexcept;
  Mapping(const Mapping&) = delete;
  Mapping& operator=(const Mapping&) = delete;
  ~Mapping();
  [[nodiscard]] std::byte* data() const noexcept { return static_cast<std::byte*>(address_); }
  [[nodiscard]] std::size_t size() const noexcept { return length_; }

 private:
  void* address_ = nullptr;
  std::size_t length_ = 0;
};

/// A freshly created, still nameless channel file. publish() gives it its name atomically,
/// so other processes never see a half-initialised channel.
class NewFile {
 public:
  static NewFile create(std::uint32_t permissions);
  [[nodiscard]] const Fd& fd() const noexcept { return fd_; }
  /// Link the file to `path`. Returns false (and keeps the file nameless) if `path` already
  /// exists, i.e. another process created the channel first.
  bool publish(const std::string& path);
  /// Hand over the descriptor (after publish()).
  Fd take_fd() noexcept { return std::move(fd_); }
  NewFile(NewFile&& other) noexcept
      : fd_(std::move(other.fd_)), temp_path_(std::exchange(other.temp_path_, {})) {}
  NewFile& operator=(NewFile&&) = delete;
  NewFile(const NewFile&) = delete;
  NewFile& operator=(const NewFile&) = delete;
  ~NewFile();

 private:
  NewFile() = default;
  Fd fd_;
  std::string temp_path_;  // empty when created with O_TMPFILE
};

/// Open an existing channel file. std::nullopt if it does not exist.
std::optional<Fd> open_channel_file(const std::string& path, bool writable);

/// Size of an open file.
std::uint64_t file_size(const Fd& fd);
void set_file_size(const Fd& fd, std::uint64_t size);

/// Make sure the byte range is backed by memory now, so running out of /dev/shm space is a
/// clean error at setup instead of a SIGBUS later.
void reserve_space(const Fd& fd, std::uint64_t offset, std::uint64_t length);

/// Map `length` bytes at `offset`.
Mapping map_file(const Fd& fd, std::uint64_t offset, std::size_t length, bool writable);

/// Map the ring data at `offset` twice, back to back: [data][same data]. A record that wraps
/// past the end of the ring is then still contiguous in memory. The result is 2*capacity long.
Mapping map_ring(const Fd& fd, std::uint64_t offset, std::size_t capacity, bool writable);

/// Unlink `path` only if it still names the file behind `fd`.
void unlink_if_same(const Fd& fd, const std::string& path) noexcept;

}  // namespace shmsock::detail
