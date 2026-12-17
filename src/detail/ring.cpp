// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
#include "detail/ring.hpp"

#include <atomic>
#include <cstring>
#include <new>
#include <string>

#include "detail/sys.hpp"
#include "shmsock/errors.hpp"

namespace shmsock::detail::ring {

namespace {
constexpr auto kSeqCst = std::memory_order_seq_cst;
}  // namespace

void init(RingControl& ctrl, std::uint64_t data_offset) {
  init_shared_mutex(ctrl.writer_mutex);
  ctrl.data_offset = data_offset;
  ctrl.head.store(0);
  ctrl.tail.store(0);
  ctrl.next_seq.store(0);
  ctrl.data_seq.store(0);
  ctrl.readers_waiting.store(0);
  ctrl.space_seq.store(0);
  ctrl.writers_waiting.store(0);
  ctrl.consumer_cursor.store(0);
  ctrl.consumer_seq.store(0);
}

std::optional<RecordRef> peek(const RingRef& ring, std::uint64_t& pos) {
  RingControl& c = *ring.ctrl;
  for (;;) {
    const std::uint64_t head = c.head.load(std::memory_order_acquire);
    if (pos >= head) return std::nullopt;
    const std::uint64_t tail = c.tail.load(std::memory_order_acquire);
    if (pos < tail) {  // lapped: the records we had not read yet were overwritten
      pos = tail;
      continue;
    }
    RecordRef ref;
    ref.pos = pos;
    std::memcpy(&ref.header, ring.at(pos), sizeof(RecordHeader));
    if (!intact(ring, pos)) continue;  // the header was being overwritten while we copied it
    if (ref.header.size > max_payload(ring.capacity) || ref.next() > head) {
      throw Error("shmsock: corrupt record in ring at position " + std::to_string(pos) + " (size " +
                  std::to_string(ref.header.size) +
                  "). Was the channel file modified by something other than shmsock?");
    }
    ref.payload = ring.at(pos) + sizeof(RecordHeader);
    return ref;
  }
}

bool intact(const RingRef& ring, std::uint64_t pos) noexcept {
  // Seqlock read side: the acquire fence orders the preceding (plain) data reads before the
  // tail load. If a writer's tail update is not visible here, it had not started overwriting.
  std::atomic_thread_fence(std::memory_order_acquire);
  return ring.ctrl->tail.load(std::memory_order_relaxed) <= pos;
}

void notify_space(const RingRef& ring) noexcept {
  RingControl& c = *ring.ctrl;
  if (c.writers_waiting.load(kSeqCst) == 0) return;
  c.space_seq.fetch_add(1, kSeqCst);
  futex_wake_all(c.space_seq);
}

void evict_until(const RingRef& ring, std::uint64_t needed) {
  RingControl& c = *ring.ctrl;
  std::uint64_t tail = c.tail.load(std::memory_order_relaxed);
  if (tail >= needed) return;
  const std::uint64_t head = c.head.load(std::memory_order_relaxed);
  while (tail < needed && tail < head) {
    RecordHeader header{};
    std::memcpy(&header, ring.at(tail), sizeof header);
    tail += record_size(header.size);
  }
  // Seqlock write side: publish the new tail, then fence, then overwrite (in write()).
  // The release fence keeps the payload stores that follow from becoming visible before tail.
  c.tail.store(tail, std::memory_order_relaxed);
  std::atomic_thread_fence(std::memory_order_release);
}

void write(const RingRef& ring, std::uint64_t pos, const RecordHeader& header,
           std::span<const std::byte> payload) noexcept {
  std::byte* dst = ring.at(pos);  // contiguous thanks to the double mapping
  std::memcpy(dst, &header, sizeof header);
  if (!payload.empty()) std::memcpy(dst + sizeof header, payload.data(), payload.size());
}

void publish(const RingRef& ring, std::uint64_t new_head, std::uint64_t next_seq) noexcept {
  RingControl& c = *ring.ctrl;
  c.next_seq.store(next_seq, std::memory_order_relaxed);
  c.head.store(new_head, kSeqCst);
  // Only sleeping readers need the futex word to change. A reader registers in
  // readers_waiting before re-checking head, so (seq_cst on both sides) it either sees our
  // head or we see it waiting: no wake-up is lost.
  if (c.readers_waiting.load(kSeqCst) != 0) {
    c.data_seq.fetch_add(1, kSeqCst);
    futex_wake_all(c.data_seq);
  }
}

void wake_all(RingControl& ctrl) noexcept {
  ctrl.data_seq.fetch_add(1, kSeqCst);
  ctrl.space_seq.fetch_add(1, kSeqCst);
  futex_wake_all(ctrl.data_seq);
  futex_wake_all(ctrl.space_seq);
}

}  // namespace shmsock::detail::ring
