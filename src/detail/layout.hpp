// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// The in-memory layout of a channel. Every process that joins a channel maps the same file
// and reads these structs directly, so they must be identical in every build: they only use
// fixed-width integers, lock-free atomics and process-shared pthread mutexes.
//
//   file offset 0            SegmentHeader
//   participants_offset      Participant[participant_count]
//   rings_offset             RingControl[ring_count]
//   header_bytes (page)      ring 0 data (capacity bytes)
//   ... + capacity           ring 1 data
//   ...
//
// See docs/design.md for the algorithms that use these fields.
#pragma once

#include <pthread.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace shmsock::detail {

inline constexpr std::uint64_t kMagic = 0x314B'434F'534D'4853ULL;  // "SHMSOCK1" little-endian
inline constexpr std::uint32_t kLayoutVersion = 1;
inline constexpr std::size_t kCacheLine = 64;
/// Records (header + payload) start on this boundary, so payloads are 32-byte aligned.
inline constexpr std::uint64_t kRecordAlign = 32;
/// "Next expected sequence number is not known" (fresh reader).
inline constexpr std::uint64_t kUnknownSeq = ~std::uint64_t{0};
/// A subscriber cursor that writers must ignore (subscriber still joining).
inline constexpr std::uint64_t kCursorJoining = ~std::uint64_t{0};

static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
              "shmsock needs lock-free 64-bit atomics in shared memory");
static_assert(std::atomic<std::uint32_t>::is_always_lock_free,
              "shmsock needs lock-free 32-bit atomics in shared memory");
static_assert(sizeof(void*) == 8, "shmsock supports 64-bit Linux only");

enum class SlotState : std::uint32_t { Free = 0, Active = 1 };

/// Participant::state packs (generation << 32 | SlotState) so a slot can be freed with one
/// compare-and-swap that fails if the slot was meanwhile reused by a new generation.
constexpr std::uint64_t pack_state(std::uint32_t generation, SlotState state) noexcept {
  return (std::uint64_t{generation} << 32U) | static_cast<std::uint32_t>(state);
}
constexpr std::uint32_t state_generation(std::uint64_t word) noexcept {
  return static_cast<std::uint32_t>(word >> 32U);
}
constexpr SlotState state_kind(std::uint64_t word) noexcept {
  return static_cast<SlotState>(static_cast<std::uint32_t>(word & 0xFFFF'FFFFU));
}

/// One connected socket. Fields other than `state` are written while the slot is Free and
/// read by others only after they observe it Active. The three groups live on separate cache
/// lines because they are written at very different rates: identity almost never, the
/// cursor once per message read, the counters once per message sent or read.
struct alignas(kCacheLine) Participant {
  std::atomic<std::uint64_t> state;       ///< pack_state(generation, SlotState)
  std::atomic<std::uint32_t> role;        ///< shmsock::Role
  std::atomic<std::int32_t> pid;          ///< owning process
  std::atomic<std::uint64_t> start_time;  ///< /proc/<pid>/stat starttime, detects pid reuse

  alignas(kCacheLine) std::atomic<std::uint64_t> cursor;  ///< subscriber read position

  alignas(kCacheLine) std::atomic<std::uint64_t> sent;  ///< statistics for `shmsock info`
  std::atomic<std::uint64_t> received;
  std::atomic<std::uint64_t> missed;
};

/// Control block of one ring buffer. The data region lives at `data_offset` in the file and
/// is mapped twice back to back, so every record is contiguous in memory even when it wraps.
struct alignas(kCacheLine) RingControl {
  pthread_mutex_t writer_mutex;         ///< robust + process-shared; serialises writers
  std::uint64_t data_offset;            ///< file offset of this ring's data (constant)
  std::atomic<std::uint64_t> head;      ///< position after the last committed record
  std::atomic<std::uint64_t> tail;      ///< position of the oldest record still kept
  std::atomic<std::uint64_t> next_seq;  ///< sequence number of the next record

  alignas(kCacheLine) std::atomic<std::uint32_t> data_seq;  ///< futex: bumped per commit
  std::atomic<std::uint32_t> readers_waiting;

  alignas(kCacheLine) std::atomic<std::uint32_t> space_seq;  ///< futex: bumped when space frees
  std::atomic<std::uint32_t> writers_waiting;

  /// Single-consumer rings (pair, queue, server) keep the reader position here, so it
  /// survives a reader restart. Pub/sub keeps one cursor per subscriber instead.
  alignas(kCacheLine) std::atomic<std::uint64_t> consumer_cursor;
  std::atomic<std::uint64_t> consumer_seq;  ///< next expected seq, or kUnknownSeq
};

struct alignas(kCacheLine) SegmentHeader {
  std::uint64_t magic;
  std::uint32_t version;
  std::uint32_t pattern;   ///< shmsock::Pattern
  std::uint64_t capacity;  ///< bytes per ring, power of two, >= page size
  std::uint32_t on_full;   ///< shmsock::OnFull
  std::uint32_t max_peers;
  std::uint32_t participant_count;
  std::uint32_t ring_count;
  std::uint64_t header_bytes;  ///< page-aligned size of everything before ring 0's data
  std::uint64_t file_size;
  std::uint64_t participants_offset;
  std::uint64_t rings_offset;
  std::uint64_t created_unix_ns;
  std::int32_t creator_pid;
  std::uint32_t permissions;

  alignas(kCacheLine) pthread_mutex_t control_mutex;  ///< robust; guards join/leave
  std::atomic<std::uint32_t> unlinked;                ///< name removed; joiners must retry
  std::atomic<std::uint32_t> next_generation;         ///< generation for the next participant
  std::atomic<std::uint32_t> membership_seq;          ///< bumped on every join/leave
};

/// Precedes every payload in a ring.
struct RecordHeader {
  std::uint32_t size;      ///< payload bytes
  std::uint32_t tag;       ///< user tag
  std::uint64_t seq;       ///< ring sequence number
  std::uint64_t sender;    ///< PeerId::value() of the sender
  std::uint32_t dest_gen;  ///< generation of the intended reader, 0 = whoever reads
  std::uint32_t flags;     ///< reserved, 0
};
static_assert(sizeof(RecordHeader) == 32);
static_assert(sizeof(RecordHeader) % kRecordAlign == 0);

constexpr std::uint64_t align_up(std::uint64_t value, std::uint64_t alignment) noexcept {
  return (value + alignment - 1) / alignment * alignment;
}

/// Bytes a record with `payload` bytes occupies in the ring.
constexpr std::uint64_t record_size(std::uint64_t payload) noexcept {
  return align_up(sizeof(RecordHeader) + payload, kRecordAlign);
}

/// Largest payload a ring of `capacity` bytes can hold.
constexpr std::uint64_t max_payload(std::uint64_t capacity) noexcept {
  return capacity - sizeof(RecordHeader);
}

}  // namespace shmsock::detail
