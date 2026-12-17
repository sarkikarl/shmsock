// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// The ring buffer: variable-size records in a power-of-two byte ring.
//
// Positions are 64-bit byte counters that only grow; `pos & (capacity - 1)` is the offset in
// the data region. Writers (serialised by the ring's robust mutex) append at `head`. Before
// overwriting old bytes, a writer first moves `tail` past them; readers copy a record, then
// re-check `tail` (a seqlock), so a record overwritten mid-copy is detected and skipped.
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

#include "detail/layout.hpp"

namespace shmsock::detail {

/// A mapped ring: control block plus double-mapped data.
struct RingRef {
  RingControl* ctrl = nullptr;
  std::byte* data = nullptr;
  std::uint64_t capacity = 0;

  [[nodiscard]] std::byte* at(std::uint64_t pos) const noexcept {
    return data + (pos & (capacity - 1));
  }
  [[nodiscard]] bool valid() const noexcept { return ctrl != nullptr && data != nullptr; }
};

/// A record found by a reader. `header` is a private copy; `payload` points into the ring.
struct RecordRef {
  std::uint64_t pos = 0;
  RecordHeader header{};
  const std::byte* payload = nullptr;

  [[nodiscard]] std::uint64_t next() const noexcept { return pos + record_size(header.size); }
};

namespace ring {

/// Initialise a ring control block (once, before the channel is published).
void init(RingControl& ctrl, std::uint64_t data_offset);

// --- readers ---------------------------------------------------------------------------------

/// The record at `pos`, or std::nullopt if the reader is caught up. If the reader was lapped
/// (DropOldest overwrote its next records), `pos` is first moved forward to `tail`.
std::optional<RecordRef> peek(const RingRef& ring, std::uint64_t& pos);

/// True if the record at `pos` has not been overwritten. Call after copying its payload.
bool intact(const RingRef& ring, std::uint64_t pos) noexcept;

/// Tell writers waiting for room that a reader moved on.
void notify_space(const RingRef& ring) noexcept;

// --- writers (caller holds ctrl->writer_mutex) -----------------------------------------------

/// Lowest position readers must have passed before `record_bytes` can be written at `head`.
[[nodiscard]] constexpr std::uint64_t needed_tail(std::uint64_t head, std::uint64_t record_bytes,
                                                  std::uint64_t capacity) noexcept {
  return head + record_bytes > capacity ? head + record_bytes - capacity : 0;
}

/// Move `tail` past whole records until it is at least `needed`, so readers can tell that
/// those bytes are about to be overwritten.
void evict_until(const RingRef& ring, std::uint64_t needed);

/// Copy a record (header + payload) into the ring at `pos`. Not visible until publish().
void write(const RingRef& ring, std::uint64_t pos, const RecordHeader& header,
           std::span<const std::byte> payload) noexcept;

/// Make everything before `new_head` visible to readers and wake them.
void publish(const RingRef& ring, std::uint64_t new_head, std::uint64_t next_seq) noexcept;

// --- everyone --------------------------------------------------------------------------------

/// Wake every reader and writer sleeping on this ring (e.g. after someone left).
void wake_all(RingControl& ctrl) noexcept;

}  // namespace ring
}  // namespace shmsock::detail
