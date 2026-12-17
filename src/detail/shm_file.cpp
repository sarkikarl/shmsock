// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
#include "detail/shm_file.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <string>

#include "shmsock/errors.hpp"

namespace shmsock::detail {

namespace {

std::string shm_path(std::string_view file_name) {
  std::string path(kShmDir);
  path += '/';
  path += file_name;
  return path;
}

bool proc_fd_available() noexcept {
  return ::access("/proc/self/fd", F_OK) == 0;
}

[[noreturn]] void throw_errno(int err, const std::string& what) {
  throw SystemError(err, what);
}

}  // namespace

void validate_name(std::string_view name) {
  if (name.empty() || name.size() > kMaxNameLength) {
    throw ConfigError("shmsock: channel name must be 1-" + std::to_string(kMaxNameLength) +
                      " characters, got " + std::to_string(name.size()));
  }
  for (const char c : name) {
    const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                    c == '.' || c == '_' || c == '-';
    if (!ok) {
      throw ConfigError("shmsock: invalid channel name '" + std::string(name) +
                        "': use only letters, digits, '.', '_' and '-'");
    }
  }
  if (name == "." || name == "..") {
    throw ConfigError("shmsock: '" + std::string(name) + "' is not a valid channel name");
  }
}

std::string channel_path(std::string_view name) {
  std::string file(kFilePrefix);
  file += name;
  return shm_path(file);
}

std::size_t page_size() noexcept {
  static const auto size = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
  return size;
}

// --- Fd / Mapping ----------------------------------------------------------------------------

Fd& Fd::operator=(Fd&& other) noexcept {
  if (this != &other) {
    if (fd_ >= 0) ::close(fd_);
    fd_ = other.fd_;
    other.fd_ = -1;
  }
  return *this;
}

Fd::~Fd() {
  if (fd_ >= 0) ::close(fd_);
}

Mapping::Mapping(Mapping&& other) noexcept : address_(other.address_), length_(other.length_) {
  other.address_ = nullptr;
  other.length_ = 0;
}

Mapping& Mapping::operator=(Mapping&& other) noexcept {
  if (this != &other) {
    if (address_ != nullptr) ::munmap(address_, length_);
    address_ = other.address_;
    length_ = other.length_;
    other.address_ = nullptr;
    other.length_ = 0;
  }
  return *this;
}

Mapping::~Mapping() {
  if (address_ != nullptr) ::munmap(address_, length_);
}

// --- creating --------------------------------------------------------------------------------

NewFile NewFile::create(std::uint32_t permissions) {
  NewFile file;
  const auto mode = static_cast<mode_t>(permissions & 0777U);
  const std::string dir(kShmDir);

  // Preferred: an anonymous file that gets its name only once it is fully initialised.
  if (proc_fd_available()) {
    const int fd = ::open(dir.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, mode);
    if (fd >= 0) {
      file.fd_ = Fd(fd);
    } else if (errno != EOPNOTSUPP && errno != EISDIR && errno != EINVAL && errno != ENOENT) {
      throw_errno(errno, "shmsock: cannot create a file in " + dir);
    }
  }
  // Fallback: a uniquely named temporary file, renamed into place by link().
  if (!file.fd_.valid()) {
    static std::atomic<unsigned> counter{0};
    for (int attempt = 0; attempt < 100; ++attempt) {
      std::string name(kTempPrefix);
      name += std::to_string(::getpid()) + "." + std::to_string(counter.fetch_add(1));
      std::string path = shm_path(name);
      const int fd = ::open(path.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, mode);
      if (fd >= 0) {
        file.fd_ = Fd(fd);
        file.temp_path_ = std::move(path);
        break;
      }
      if (errno != EEXIST) throw_errno(errno, "shmsock: cannot create a file in " + dir);
    }
    if (!file.fd_.valid()) throw Error("shmsock: cannot create a temporary file in " + dir);
  }
  // The umask may have removed permission bits the caller asked for.
  if (::fchmod(file.fd_.get(), mode) != 0) throw_errno(errno, "shmsock: fchmod");
  return file;
}

bool NewFile::publish(const std::string& path) {
  int rc = 0;
  if (temp_path_.empty()) {
    const std::string proc = "/proc/self/fd/" + std::to_string(fd_.get());
    rc = ::linkat(AT_FDCWD, proc.c_str(), AT_FDCWD, path.c_str(), AT_SYMLINK_FOLLOW);
  } else {
    rc = ::link(temp_path_.c_str(), path.c_str());
  }
  if (rc == 0) return true;
  if (errno == EEXIST) return false;
  throw_errno(errno, "shmsock: cannot create " + path);
}

NewFile::~NewFile() {
  if (!temp_path_.empty()) ::unlink(temp_path_.c_str());
}

// --- opening / sizing / mapping --------------------------------------------------------------

std::optional<Fd> open_channel_file(const std::string& path, bool writable) {
  const int flags = (writable ? O_RDWR : O_RDONLY) | O_CLOEXEC | O_NOFOLLOW;
  const int fd = ::open(path.c_str(), flags);
  if (fd >= 0) return Fd(fd);
  if (errno == ENOENT) return std::nullopt;
  if (errno == EACCES) {
    throw SystemError(errno, "shmsock: no permission to open " + path +
                                 " (it was created by another user; see Options::permissions)");
  }
  throw_errno(errno, "shmsock: cannot open " + path);
}

std::uint64_t file_size(const Fd& fd) {
  struct stat st{};
  if (::fstat(fd.get(), &st) != 0) throw_errno(errno, "shmsock: fstat");
  return static_cast<std::uint64_t>(st.st_size);
}

void set_file_size(const Fd& fd, std::uint64_t size) {
  if (::ftruncate(fd.get(), static_cast<off_t>(size)) != 0) {
    throw_errno(
        errno, "shmsock: cannot size the shared-memory file to " + std::to_string(size) + " bytes");
  }
}

void reserve_space(const Fd& fd, std::uint64_t offset, std::uint64_t length) {
  if (length == 0) return;
  int rc = 0;
  do {
    rc = ::fallocate(fd.get(), 0, static_cast<off_t>(offset), static_cast<off_t>(length));
  } while (rc != 0 && errno == EINTR);
  if (rc == 0) return;
  if (errno == EOPNOTSUPP) return;  // not tmpfs: pages are allocated on first touch instead
  if (errno == ENOSPC) {
    throw SystemError(errno, "shmsock: not enough space in " + std::string(kShmDir) + " for " +
                                 std::to_string(length) +
                                 " bytes. Free space there (`df -h /dev/shm`, `shmsock clean`) "
                                 "or use a smaller Options::capacity");
  }
  throw_errno(errno, "shmsock: fallocate");
}

Mapping map_file(const Fd& fd, std::uint64_t offset, std::size_t length, bool writable) {
  const int prot = PROT_READ | (writable ? PROT_WRITE : 0);
  void* address = ::mmap(nullptr, length, prot, MAP_SHARED, fd.get(), static_cast<off_t>(offset));
  if (address == MAP_FAILED) throw_errno(errno, "shmsock: mmap");
  return Mapping(address, length);
}

Mapping map_ring(const Fd& fd, std::uint64_t offset, std::size_t capacity, bool writable) {
  // Reserve 2*capacity of address space, then map the same file range into both halves.
  void* base =
      ::mmap(nullptr, 2 * capacity, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (base == MAP_FAILED) throw_errno(errno, "shmsock: reserving address space for a ring");
  Mapping reservation(base, 2 * capacity);

  const int prot = PROT_READ | (writable ? PROT_WRITE : 0);
  auto* bytes = static_cast<std::byte*>(base);
  for (std::byte* half : {bytes, bytes + capacity}) {
    void* got =
        ::mmap(half, capacity, prot, MAP_SHARED | MAP_FIXED, fd.get(), static_cast<off_t>(offset));
    if (got == MAP_FAILED) throw_errno(errno, "shmsock: mmap of ring data");
  }
  return reservation;
}

void unlink_if_same(const Fd& fd, const std::string& path) noexcept {
  struct stat mine{};
  struct stat named{};
  if (::fstat(fd.get(), &mine) != 0) return;
  if (::stat(path.c_str(), &named) != 0) return;
  if (mine.st_dev == named.st_dev && mine.st_ino == named.st_ino) ::unlink(path.c_str());
}

}  // namespace shmsock::detail
