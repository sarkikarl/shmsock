// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// Looking at channels from the outside: list, inspect, peek, clean up.
#include <dirent.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <deque>
#include <memory>
#include <string>

#include "detail/ring.hpp"
#include "detail/segment.hpp"
#include "detail/shm_file.hpp"
#include "detail/socket_impl.hpp"
#include "detail/sys.hpp"
#include "shmsock/shmsock.hpp"

namespace shmsock {

namespace {

using detail::kFilePrefix;
using detail::kTempPrefix;

constexpr auto kAcquire = std::memory_order_acquire;

/// Every file name in /dev/shm.
std::vector<std::string> shm_entries() {
  std::vector<std::string> names;
  const std::string dir(detail::kShmDir);
  DIR* d = ::opendir(dir.c_str());
  if (d == nullptr) throw SystemError(errno, "shmsock: cannot list " + dir);
  while (const dirent* entry = ::readdir(d))
    names.emplace_back(entry->d_name);
  ::closedir(d);
  return names;
}

/// Temporary files have the form shmsock.~tmp.<pid>.<n>; returns <pid>.
int temp_file_pid(std::string_view file_name) {
  std::string_view rest = file_name.substr(kTempPrefix.size());
  int pid = 0;
  std::from_chars(rest.data(), rest.data() + rest.size(), pid);
  return pid;
}

/// Copy the records of `ring` between `from` and its head (DropOldest-safe).
void collect(const detail::RingRef& ring, std::uint64_t from, std::uint32_t ring_index,
             std::size_t max_messages, bool keep_newest, std::vector<PeekedMessage>& out) {
  std::deque<PeekedMessage> found;
  std::uint64_t pos = from;
  while (auto record = detail::ring::peek(ring, pos)) {
    MessageMeta meta;
    meta.tag = record->header.tag;
    meta.sender = PeerId::from_value(record->header.sender);
    meta.seq = record->header.seq;
    Message copy = detail::MessageBuilder::make({record->payload, record->header.size}, meta);
    if (!detail::ring::intact(ring, record->pos)) continue;  // overwritten meanwhile
    pos = record->next();
    found.push_back(PeekedMessage{ring_index, std::move(copy)});
    if (found.size() > max_messages) {
      if (!keep_newest) {
        found.pop_back();
        break;
      }
      found.pop_front();
    }
  }
  for (auto& m : found)
    out.push_back(std::move(m));
}

}  // namespace

std::string_view shm_directory() noexcept {
  return detail::kShmDir;
}

std::vector<std::string> list_channels() {
  std::vector<std::string> channels;
  for (const auto& entry : shm_entries()) {
    if (!entry.starts_with(kFilePrefix) || entry.starts_with(kTempPrefix)) continue;
    channels.push_back(entry.substr(kFilePrefix.size()));
  }
  std::sort(channels.begin(), channels.end());
  return channels;
}

std::optional<ChannelInfo> channel_info(std::string_view name) {
  auto seg = detail::Segment::open(name, /*writable=*/false);
  if (!seg) return std::nullopt;
  const detail::SegmentHeader& h = seg->header();

  ChannelInfo info;
  info.name = std::string(name);
  info.path = seg->path();
  info.pattern = seg->pattern();
  info.on_full = seg->on_full();
  info.capacity = static_cast<std::size_t>(seg->capacity());
  info.max_peers = h.max_peers;
  info.file_bytes = h.file_size;
  info.permissions = h.permissions;
  info.creator_pid = h.creator_pid;
  info.peers = seg->peers();
  info.stale =
      std::none_of(info.peers.begin(), info.peers.end(), [](const PeerInfo& p) { return p.alive; });
  for (std::uint32_t i = 0; i < seg->ring_count(); ++i) {
    const detail::RingControl& c = seg->ring_control(i);
    RingInfo ring;
    ring.head = c.head.load(kAcquire);
    ring.tail = c.tail.load(kAcquire);
    ring.used = ring.head - std::min(ring.head, ring.tail);
    ring.messages = c.next_seq.load(kAcquire);
    ring.consumer_cursor = c.consumer_cursor.load(kAcquire);
    info.rings.push_back(ring);
  }
  return info;
}

std::vector<PeekedMessage> peek_channel(std::string_view name, std::size_t max_messages) {
  std::vector<PeekedMessage> out;
  auto seg = detail::Segment::open(name, /*writable=*/false);
  if (!seg || max_messages == 0) return out;
  const bool pubsub = seg->pattern() == Pattern::PubSub;
  for (std::uint32_t i = 0; i < seg->ring_count(); ++i) {
    const detail::RingControl& c = seg->ring_control(i);
    if (c.head.load(kAcquire) == 0) continue;  // never written: do not map it
    const detail::RingRef ring = seg->ring(i);
    const std::uint64_t from = pubsub ? c.tail.load(kAcquire) : c.consumer_cursor.load(kAcquire);
    collect(ring, from, i, max_messages, /*keep_newest=*/pubsub, out);
  }
  return out;
}

bool remove_channel(std::string_view name) {
  detail::validate_name(name);
  const std::string path = detail::channel_path(name);
  if (::unlink(path.c_str()) == 0) return true;
  if (errno == ENOENT) return false;
  throw SystemError(errno, "shmsock: cannot remove " + path);
}

std::size_t remove_stale_channels() {
  std::size_t removed = 0;
  for (const auto& entry : shm_entries()) {
    if (entry.starts_with(kTempPrefix)) {
      // Left behind by a process that crashed while creating a channel.
      if (!detail::process_alive(temp_file_pid(entry), 0)) {
        const std::string path = std::string(detail::kShmDir) + "/" + entry;
        if (::unlink(path.c_str()) == 0) ++removed;
      }
      continue;
    }
    if (!entry.starts_with(kFilePrefix)) continue;
    try {
      auto seg = detail::Segment::open(entry.substr(kFilePrefix.size()), /*writable=*/true);
      if (seg && seg->remove_if_stale()) ++removed;
    } catch (const Error&) {
      // Not ours to judge (foreign or incompatible file, no permission): leave it alone.
    }
  }
  return removed;
}

}  // namespace shmsock
