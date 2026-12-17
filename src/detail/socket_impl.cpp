// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
#include "detail/socket_impl.hpp"

#include <pthread.h>

#include <cstdio>
#include <cstring>
#include <exception>
#include <limits>
#include <string>
#include <utility>

#include "detail/sys.hpp"

namespace shmsock::detail {

namespace {

constexpr auto kSeqCst = std::memory_order_seq_cst;
constexpr auto kAcquire = std::memory_order_acquire;
constexpr auto kRelaxed = std::memory_order_relaxed;

/// The socket whose listener runs on this thread (its reads are allowed while listening).
thread_local const SocketImpl* t_listener_of = nullptr;

void message_sink(void* context, std::span<const std::byte> payload, const MessageMeta& meta) {
  *static_cast<std::optional<Message>*>(context) = MessageBuilder::make(payload, meta);
}

std::string role_name(Role role) {
  return "Role::" + std::string(to_string(role));
}

std::string describe(PeerId id) {
  return "#" + std::to_string(id.slot) + "." + std::to_string(id.generation);
}

std::uint64_t thread_token() noexcept {
  return static_cast<std::uint64_t>(::pthread_self());
}

/// Add to a counter that only one thread at a time updates: a plain load and store, which is
/// much cheaper than an atomic read-modify-write. Other threads may still read it any time.
inline void add_exclusive(std::atomic<std::uint64_t>& counter, std::uint64_t n) noexcept {
  counter.store(counter.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
}

/// Tell the CPU we are spinning (saves power, frees the core's other hyper-thread).
inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
  __builtin_ia32_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#endif
}

}  // namespace

template <class Ready>
bool SocketImpl::spin_until(Ready ready) const {
  if (spin_ <= std::chrono::nanoseconds::zero()) return false;
  const auto end = std::chrono::steady_clock::now() + spin_;
  for (;;) {
    for (int i = 0; i < 32; ++i) {
      if (ready()) return true;
      cpu_relax();
    }
    if (std::chrono::steady_clock::now() >= end) return ready();
  }
}

// --- construction ----------------------------------------------------------------------------

SocketImpl::SocketImpl(std::string_view name, Role role, const Options& options)
    : name_(name), role_(role), fork_generation_(fork_generation()) {
  // Spinning only helps when the other process can run on another core meanwhile.
  if (std::thread::hardware_concurrency() > 1)
    spin_ = std::max(options.spin, std::chrono::microseconds::zero());
  auto [segment, membership] = Segment::join(name, role, options);
  seg_ = std::move(segment);
  me_ = membership;
  id_ = PeerId{me_.slot, me_.generation};
  min_cursor_cache_.assign(seg_->ring_count(), 0);
  try {
    setup_reader();
    switch (role_) {
      case Role::Pair:
        write_ring_ = seg_->ring(me_.slot);  // ring i is written by pair slot i
        watch_slot_ = 1 - me_.slot;
        break;
      case Role::Client:
        write_ring_ = seg_->ring(0);  // the shared request ring
        watch_slot_ = 0;              // the server
        break;
      case Role::Publisher:
      case Role::QueueWriter:
        write_ring_ = seg_->ring(0);
        break;
      default:
        break;
    }
    if (watch_slot_ != kNoSlot) {
      const std::uint32_t peer = seg_->active_generation(watch_slot_);
      read_watch_.seen_generation = peer;
      send_watch_.seen_generation = peer;
    }
  } catch (...) {
    seg_->leave(me_);
    throw;
  }
}

void SocketImpl::setup_reader() {
  std::uint32_t ring_index = 0;
  bool per_subscriber_cursor = false;
  switch (role_) {
    case Role::Pair:
      ring_index = 1 - me_.slot;  // the ring our peer writes
      filter_by_generation_ = true;
      break;
    case Role::Client:
      ring_index = me_.slot;  // our private reply ring
      filter_by_generation_ = true;
      break;
    case Role::Subscriber:
      per_subscriber_cursor = true;
      break;
    case Role::Server:
    case Role::QueueReader:
      break;
    default:
      return;  // write-only roles
  }
  can_read_ = true;
  read_ring_ = seg_->ring(ring_index);
  if (per_subscriber_cursor) {
    shm_cursor_ = &seg_->participant(me_.slot).cursor;
    // Our cursor was set to the head when we joined; next_seq read now is at least the seq
    // of the first record there, so missed counts are never inflated.
    expected_seq_ = read_ring_.ctrl->next_seq.load(kAcquire);
  } else {
    shm_cursor_ = &read_ring_.ctrl->consumer_cursor;
    shm_seq_ = &read_ring_.ctrl->consumer_seq;
    const std::uint64_t seq = shm_seq_->load(kAcquire);
    if (seq != kUnknownSeq) expected_seq_ = seq;
  }
  cursor_ = shm_cursor_->load(kAcquire);
}

// --- call bookkeeping ------------------------------------------------------------------------

SocketImpl::CallGuard::CallGuard(SocketImpl& socket) : socket_(socket) {
  if (socket.fork_generation_ != fork_generation()) {
    throw UsageError(
        "shmsock: this socket belongs to the parent process; after fork() the child must "
        "call shmsock::setup() itself");
  }
  socket.active_calls_.fetch_add(1, kSeqCst);
  if (socket.closed_.load(kSeqCst)) {
    socket.end_call();
    throw Closed("shmsock: the socket on '" + socket.name_ + "' is shut down");
  }
}

void SocketImpl::end_call() noexcept {
  if (active_calls_.fetch_sub(1, kSeqCst) == 1 && closed_.load(kSeqCst)) {
    std::lock_guard lock(idle_mutex_);
    idle_cv_.notify_all();
  }
}

void SocketImpl::throw_if_closed() const {
  if (closed_.load(kAcquire)) {
    throw Closed("shmsock: the socket on '" + name_ + "' was shut down");
  }
}

void SocketImpl::check_can_read(bool allow_view) const {
  if (!can_read_) {
    const char* hint = role_ == Role::Publisher ? "only Subscribers read a pub/sub channel"
                                                : "only the QueueReader reads a queue";
    throw UsageError("shmsock: " + role_name(role_) + " cannot read; " + hint);
  }
  if (listening_.load() && t_listener_of != this) {
    throw UsageError(
        "shmsock: this socket is listening with on_message(), so messages go to the callback. "
        "Call stop_listening() before reading directly.");
  }
  if (!allow_view && view_held_.load()) {
    throw UsageError(
        "shmsock: release the previous View before reading again (one View per socket)");
  }
}

void SocketImpl::check_payload_size(std::size_t bytes) const {
  if (bytes > max_message_size()) {
    throw MessageTooLarge("shmsock: a " + std::to_string(bytes) +
                          "-byte message does not fit in channel '" + name_ +
                          "' (largest message: " + std::to_string(max_message_size()) +
                          " bytes). Create the channel with a larger Options::capacity.");
  }
}

// --- writing ---------------------------------------------------------------------------------

SocketImpl::Target SocketImpl::target_for(const PeerId* to) const {
  if (to != nullptr && role_ != Role::Server) {
    throw UsageError("shmsock: send_to() and loan_to() are for Role::Server; use send()/loan()");
  }
  switch (role_) {
    case Role::Pair: {
      const std::uint32_t peer = 1 - me_.slot;
      return Target{me_.slot, peer, seg_->active_generation(peer)};
    }
    case Role::Publisher:
    case Role::QueueWriter:
      return Target{0, kNoSlot, 0};
    case Role::Client:
      return Target{0, 0, 0};
    case Role::Server: {
      if (to == nullptr) {
        throw UsageError(
            "shmsock: a Server has many clients: reply with send_to(message.sender(), ...)");
      }
      if (to->slot == 0 || to->slot >= seg_->participant_count() || to->generation == 0) {
        throw UsageError("shmsock: " + describe(*to) + " is not a client of '" + name_ +
                         "' (use Message::sender() of a request)");
      }
      if (seg_->active_generation(to->slot) != to->generation) {
        throw PeerLost("shmsock: client " + describe(*to) + " of server '" + name_ +
                       "' has disconnected");
      }
      return Target{to->slot, to->slot, to->generation};
    }
    case Role::Subscriber:
      throw UsageError("shmsock: Role::Subscriber cannot send; publish with Role::Publisher");
    case Role::QueueReader:
      throw UsageError("shmsock: Role::QueueReader cannot send; write with Role::QueueWriter");
  }
  throw UsageError("shmsock: unknown role");
}

RingRef SocketImpl::ring_for(const Target& target) const {
  return role_ == Role::Server ? seg_->ring(target.ring) : write_ring_;
}

std::optional<SocketImpl::Room> SocketImpl::acquire_room(const Target& target, const RingRef& ring,
                                                         std::uint64_t record_bytes,
                                                         const Deadline& deadline) {
  pthread_mutex_t& mutex = ring.ctrl->writer_mutex;
  for (;;) {
    const auto wait = deadline.infinite() ? kPollInterval : deadline.slice();
    if (lock_shared_mutex(mutex, wait)) break;
    throw_if_closed();
    if (deadline.expired()) return std::nullopt;
  }
  Room room{0, SharedMutexLock::adopt(mutex)};
  throw_if_closed();

  const std::uint64_t head = ring.ctrl->head.load(kRelaxed);
  const std::uint64_t needed = ring::needed_tail(head, record_bytes, ring.capacity);
  if (needed > 0 && seg_->on_full() == OnFull::Block) {
    std::uint64_t& known = min_cursor_cache_[target.ring];
    if (known < needed) known = min_reader_cursor(ring);
    while (known < needed) {
      check_target(target);
      known = min_reader_cursor(ring);
      if (known >= needed) break;
      if (!wait_for_room(ring, needed, deadline)) return std::nullopt;
      known = min_reader_cursor(ring);
    }
  }
  ring::evict_until(ring, needed);
  room.pos = head;
  return room;
}

std::uint64_t SocketImpl::min_reader_cursor(const RingRef& ring) const noexcept {
  if (seg_->pattern() != Pattern::PubSub) return ring.ctrl->consumer_cursor.load(kSeqCst);
  std::uint64_t lowest = std::numeric_limits<std::uint64_t>::max();
  for (std::uint32_t s = 0; s < seg_->participant_count(); ++s) {
    const Participant& p = seg_->participant(s);
    if (state_kind(p.state.load(kAcquire)) != SlotState::Active) continue;
    if (p.role.load(kRelaxed) != static_cast<std::uint32_t>(Role::Subscriber)) continue;
    const std::uint64_t cursor = p.cursor.load(kSeqCst);
    if (cursor != kCursorJoining) lowest = std::min(lowest, cursor);
  }
  return lowest;  // no subscribers: nobody to wait for
}

bool SocketImpl::wait_for_room(const RingRef& ring, std::uint64_t needed,
                               const Deadline& deadline) {
  if (deadline.expired()) {
    // Non-blocking: don't announce a waiter (that would make readers issue a futex wake).
    throw_if_closed();
    return min_reader_cursor(ring) >= needed;
  }
  if (spin_until([&] { return min_reader_cursor(ring) >= needed; })) return true;
  RingControl& c = *ring.ctrl;
  c.writers_waiting.fetch_add(1, kSeqCst);
  const std::uint32_t seen = c.space_seq.load(kSeqCst);
  bool in_time = true;
  if (min_reader_cursor(ring) < needed) {
    if (deadline.expired()) {
      in_time = false;
    } else {
      futex_wait(c.space_seq, seen, deadline.slice());
    }
  }
  c.writers_waiting.fetch_sub(1, kSeqCst);
  throw_if_closed();
  return in_time;
}

void SocketImpl::check_target(const Target& target) {
  switch (role_) {
    case Role::Pair:
    case Role::Client: {
      std::lock_guard lock(send_mutex_);
      if (peer_lost(send_watch_)) throw PeerLost(peer_lost_message());
      return;
    }
    case Role::Server: {
      const bool gone = seg_->active_generation(target.reader_slot) != target.dest_generation ||
                        seg_->evict_if_dead(target.reader_slot);
      if (gone) {
        throw PeerLost("shmsock: client " +
                       describe(PeerId{target.reader_slot, target.dest_generation}) +
                       " of server '" + name_ + "' has disconnected");
      }
      return;
    }
    case Role::Publisher:
      reap_dead_subscribers();
      return;
    default:
      return;  // queue writers wait for a (new) reader: messages are kept for it
  }
}

void SocketImpl::reap_dead_subscribers() {
  std::lock_guard lock(send_mutex_);
  const auto now = std::chrono::steady_clock::now();
  if (now < next_reap_) return;
  next_reap_ = now + kLivenessInterval;
  for (std::uint32_t s = 0; s < seg_->participant_count(); ++s) {
    if (seg_->participant(s).role.load(kRelaxed) == static_cast<std::uint32_t>(Role::Subscriber)) {
      seg_->evict_if_dead(s);
    }
  }
}

void SocketImpl::count_sent(std::size_t bytes) noexcept {
  std::atomic<std::uint64_t>& shared = seg_->participant(me_.slot).sent;
  if (role_ == Role::Server) {
    // Threads replying to different clients hold different ring locks: use real RMWs.
    sent_.fetch_add(1, kRelaxed);
    bytes_sent_.fetch_add(bytes, kRelaxed);
    shared.fetch_add(1, kRelaxed);
    return;
  }
  // Every other role writes one ring, and we are called with its writer lock held.
  add_exclusive(sent_, 1);
  add_exclusive(bytes_sent_, bytes);
  add_exclusive(shared, 1);
}

bool SocketImpl::send(const PeerId* to, std::span<const std::byte> payload, std::uint32_t tag,
                      const Deadline& deadline) {
  CallGuard guard(*this);
  check_payload_size(payload.size());
  const Target target = target_for(to);
  const RingRef ring = ring_for(target);
  auto room = acquire_room(target, ring, record_size(payload.size()), deadline);
  if (!room) return false;

  RecordHeader header{};
  header.size = static_cast<std::uint32_t>(payload.size());
  header.tag = tag;
  header.seq = ring.ctrl->next_seq.load(kRelaxed);
  header.sender = id_.value();
  header.dest_gen = target.dest_generation;
  ring::write(ring, room->pos, header, payload);
  ring::publish(ring, room->pos + record_size(payload.size()), header.seq + 1);
  count_sent(payload.size());
  return true;  // the writer lock is released by Room
}

std::optional<Loan> SocketImpl::loan(const PeerId* to, std::size_t bytes, std::uint32_t tag,
                                     const Deadline& deadline) {
  CallGuard guard(*this);
  check_payload_size(bytes);
  const Target target = target_for(to);
  const RingRef ring = ring_for(target);
  auto room = acquire_room(target, ring, record_size(bytes), deadline);
  if (!room) return std::nullopt;

  Loan loan;
  loan.impl_ = shared_from_this();
  loan.data_ = ring.at(room->pos) + sizeof(RecordHeader);
  loan.size_ = bytes;
  loan.ring_ = target.ring;
  loan.tag_ = tag;
  loan.dest_generation_ = target.dest_generation;
  loan.pos_ = room->pos;
  loan.lock_ = room->lock.release();
  loan.owner_thread_ = thread_token();
  return loan;
}

void SocketImpl::commit(Loan& loan, std::size_t used) {
  if (used > loan.size_) {
    throw UsageError("shmsock: cannot commit " + std::to_string(used) + " bytes of a " +
                     std::to_string(loan.size_) + "-byte loan");
  }
  if (fork_generation_ != fork_generation()) {
    throw UsageError("shmsock: this Loan belongs to the parent process (fork)");
  }
  if (loan.owner_thread_ != thread_token()) {
    throw UsageError(
        "shmsock: commit or abort a Loan on the thread that created it (it holds the "
        "channel's writer lock)");
  }
  SharedMutexLock lock = SharedMutexLock::adopt(*static_cast<pthread_mutex_t*>(loan.lock_));
  loan.lock_ = nullptr;
  if (closed_.load(kAcquire)) {
    throw Closed("shmsock: the socket on '" + name_ + "' was shut down; the loan was dropped");
  }

  const Target target{loan.ring_, kNoSlot, loan.dest_generation_};
  const RingRef ring = ring_for(target);
  RecordHeader header{};
  header.size = static_cast<std::uint32_t>(used);
  header.tag = loan.tag_;
  header.seq = ring.ctrl->next_seq.load(kRelaxed);
  header.sender = id_.value();
  header.dest_gen = loan.dest_generation_;
  std::memcpy(ring.at(loan.pos_), &header, sizeof header);
  ring::publish(ring, loan.pos_ + record_size(used), header.seq + 1);
  count_sent(used);
}

void SocketImpl::abort(Loan& loan) noexcept {
  auto* mutex = static_cast<pthread_mutex_t*>(loan.lock_);
  loan.lock_ = nullptr;
  if (mutex == nullptr || fork_generation_ != fork_generation()) return;  // parent owns it
  if (unlock_shared_mutex(*mutex) != 0) {
    std::fprintf(stderr,
                 "shmsock: a Loan on '%s' was dropped on a different thread than the one that "
                 "created it; the channel's writer lock stays held until that thread exits\n",
                 name_.c_str());
  }
}

// --- reading ---------------------------------------------------------------------------------

std::optional<RecordRef> SocketImpl::next_record() {
  for (;;) {
    auto record = ring::peek(read_ring_, cursor_);
    if (!record) return std::nullopt;
    const std::uint32_t dest = record->header.dest_gen;
    if (filter_by_generation_ && dest != 0 && dest != me_.generation) {
      // Meant for an earlier occupant of our slot: skip it.
      if (!ring::intact(read_ring_, record->pos)) continue;
      expected_seq_ = record->header.seq + 1;
      advance(record->next());
      continue;
    }
    return record;
  }
}

MessageMeta SocketImpl::meta_for(const RecordRef& record) const noexcept {
  MessageMeta meta;
  meta.tag = record.header.tag;
  meta.sender = PeerId::from_value(record.header.sender);
  meta.seq = record.header.seq;
  if (expected_seq_ && record.header.seq > *expected_seq_) {
    meta.missed = record.header.seq - *expected_seq_;
  }
  return meta;
}

void SocketImpl::consume(std::uint64_t seq, std::uint64_t next_pos, std::size_t bytes,
                         std::uint64_t missed, PeerId sender) noexcept {
  // A message from our peer proves we met it, even if it is gone before we look at its slot.
  if (watch_slot_ != kNoSlot && sender.slot == watch_slot_ && read_watch_.seen_generation == 0) {
    read_watch_.seen_generation = sender.generation;
  }
  expected_seq_ = seq + 1;
  advance(next_pos);
  // Reads happen on one thread at a time, so the counters have a single writer.
  add_exclusive(received_, 1);
  add_exclusive(bytes_received_, bytes);
  Participant& p = seg_->participant(me_.slot);
  add_exclusive(p.received, 1);
  if (missed != 0) {
    add_exclusive(missed_, missed);
    add_exclusive(p.missed, missed);
  }
}

void SocketImpl::advance(std::uint64_t pos) noexcept {
  cursor_ = pos;
  if (shm_seq_ != nullptr && expected_seq_) shm_seq_->store(*expected_seq_, kRelaxed);
  shm_cursor_->store(pos, kSeqCst);
  ring::notify_space(read_ring_);
}

bool SocketImpl::wait_for_data(const Deadline& deadline) {
  RingControl& c = *read_ring_.ctrl;
  if (deadline.expired()) {
    // Non-blocking: don't announce a waiter (that would make writers issue a futex wake).
    throw_if_closed();
    return c.head.load(kAcquire) != cursor_;
  }
  if (spin_until([&] { return c.head.load(kAcquire) != cursor_; })) return true;
  c.readers_waiting.fetch_add(1, kSeqCst);
  const std::uint32_t seen = c.data_seq.load(kSeqCst);
  bool in_time = true;
  if (c.head.load(kSeqCst) == cursor_) {
    if (deadline.expired()) {
      in_time = false;
    } else {
      futex_wait(c.data_seq, seen, deadline.slice());
    }
  }
  c.readers_waiting.fetch_sub(1, kSeqCst);
  throw_if_closed();
  return in_time;
}

bool SocketImpl::peer_lost(PeerWatch& watch) {
  std::uint32_t generation = seg_->active_generation(watch_slot_);
  if (generation != 0) {
    // Seeing the slot occupied counts as having met the peer, even if the liveness check
    // below finds it already dead (it may have sent its last words and crashed).
    if (watch.seen_generation == 0) watch.seen_generation = generation;
    const auto now = std::chrono::steady_clock::now();
    if (now >= watch.next_liveness_check) {
      watch.next_liveness_check = now + kLivenessInterval;
      if (seg_->evict_if_dead(watch_slot_)) generation = 0;
    }
  }
  if (generation == watch.seen_generation) return false;
  const bool had_peer = watch.seen_generation != 0;
  watch.seen_generation = generation;
  return had_peer;  // a peer appearing is news, not a loss
}

void SocketImpl::check_peer_on_read() {
  if (watch_slot_ == kNoSlot) return;
  if (!read_lost_pending_ && !peer_lost(read_watch_)) return;
  // The peer committed its last messages before leaving: deliver those first.
  if (read_ring_.ctrl->head.load(kSeqCst) != cursor_) {
    read_lost_pending_ = true;
    return;
  }
  read_lost_pending_ = false;
  throw PeerLost(peer_lost_message());
}

std::string SocketImpl::peer_lost_message() const {
  if (role_ == Role::Client) return "shmsock: the server of '" + name_ + "' disconnected";
  return "shmsock: the other peer of pair channel '" + name_ + "' disconnected";
}

bool SocketImpl::read_raw(const Deadline& deadline, const SizeRule& rule, Socket::ReadSink sink,
                          void* context) {
  CallGuard guard(*this);
  check_can_read(/*allow_view=*/false);
  for (;;) {
    if (auto record = next_record()) {
      const std::size_t size = record->header.size;
      const std::size_t unit = rule.unit == 0 ? 1 : rule.unit;
      const bool size_ok = rule.exact ? size == unit : size % unit == 0;
      if (!size_ok) {
        if (!ring::intact(read_ring_, record->pos)) continue;
        throw_type_mismatch(size, rule);  // not consumed
      }
      const MessageMeta meta = meta_for(*record);
      sink(context, {record->payload, size}, meta);
      if (!ring::intact(read_ring_, record->pos)) continue;  // overwritten while copying
      consume(record->header.seq, record->next(), size, meta.missed, meta.sender);
      return true;
    }
    check_peer_on_read();
    if (read_lost_pending_) continue;
    if (!wait_for_data(deadline)) return false;
  }
}

std::optional<View> SocketImpl::read_view(const Deadline& deadline) {
  CallGuard guard(*this);
  check_can_read(/*allow_view=*/false);
  for (;;) {
    if (auto record = next_record()) {
      View view;
      view.impl_ = shared_from_this();
      view.data_ = record->payload;
      view.size_ = record->header.size;
      view.meta_ = meta_for(*record);
      view.pos_ = record->pos;
      view.next_pos_ = record->next();
      view_held_.store(true);
      return view;
    }
    check_peer_on_read();
    if (read_lost_pending_) continue;
    if (!wait_for_data(deadline)) return std::nullopt;
  }
}

bool SocketImpl::intact(const View& view) const noexcept {
  return ring::intact(read_ring_, view.pos_);
}

void SocketImpl::release(View& view) noexcept {
  if (fork_generation_ != fork_generation()) return;
  // Like a CallGuard: shutdown() waits for us, and after it our cursor is no longer ours.
  active_calls_.fetch_add(1, kSeqCst);
  if (!closed_.load(kSeqCst)) {
    consume(view.meta_.seq, view.next_pos_, view.size_, view.meta_.missed, view.meta_.sender);
  }
  view_held_.store(false);
  end_call();
}

bool SocketImpl::poll(const Deadline& deadline) {
  CallGuard guard(*this);
  if (!can_read_) check_can_read(/*allow_view=*/true);  // throws the role error
  RingControl& c = *read_ring_.ctrl;
  auto ready = [&] { return c.head.load(kAcquire) != shm_cursor_->load(kAcquire); };
  for (;;) {
    if (ready()) return true;
    if (deadline.expired()) {
      throw_if_closed();
      return false;
    }
    if (spin_until(ready)) return true;
    c.readers_waiting.fetch_add(1, kSeqCst);
    const std::uint32_t seen = c.data_seq.load(kSeqCst);
    bool in_time = true;
    if (c.head.load(kSeqCst) == shm_cursor_->load(kSeqCst)) {
      if (deadline.expired()) {
        in_time = false;
      } else {
        futex_wait(c.data_seq, seen, deadline.slice());
      }
    }
    c.readers_waiting.fetch_sub(1, kSeqCst);
    throw_if_closed();
    if (!in_time) return false;
  }
}

bool SocketImpl::poll_send(const PeerId* to, std::size_t bytes, const Deadline& deadline) {
  CallGuard guard(*this);
  check_payload_size(bytes);
  const Target target = target_for(to);
  if (seg_->on_full() == OnFull::DropOldest) return true;
  const RingRef ring = ring_for(target);
  const std::uint64_t record_bytes = record_size(bytes);
  for (;;) {
    const std::uint64_t needed =
        ring::needed_tail(ring.ctrl->head.load(kAcquire), record_bytes, ring.capacity);
    if (min_reader_cursor(ring) >= needed) return true;
    if (role_ == Role::Publisher) reap_dead_subscribers();
    if (!wait_for_room(ring, needed, deadline)) return false;
  }
}

// --- listener --------------------------------------------------------------------------------

void SocketImpl::start_listener(Socket::MessageHandler on_message, Socket::ErrorHandler on_error) {
  CallGuard guard(*this);
  if (!on_message) throw UsageError("shmsock: on_message() needs a callback");
  std::shared_ptr<Listener> finished;
  {
    std::lock_guard lock(listener_mutex_);
    if (listener_ && listening_.load()) {
      throw UsageError("shmsock: this socket is already listening; call stop_listening() first");
    }
    finished = std::move(listener_);  // a listener that stopped on its own
  }
  if (finished && finished->thread.joinable()) finished->thread.join();
  check_can_read(/*allow_view=*/false);

  auto listener = std::make_shared<Listener>();
  std::lock_guard lock(listener_mutex_);
  listening_.store(true);
  try {
    listener->thread = std::thread(
        [self = shared_from_this(), listener, on_message = std::move(on_message),
         on_error = std::move(on_error)] { self->listen_loop(*listener, on_message, on_error); });
  } catch (...) {
    listening_.store(false);
    throw;
  }
  listener_ = std::move(listener);
}

void SocketImpl::stop_listener() noexcept {
  std::shared_ptr<Listener> listener;
  {
    std::lock_guard lock(listener_mutex_);
    listener = std::move(listener_);
    listening_.store(false);
  }
  if (!listener) return;
  listener->stop.store(true);
  if (read_ring_.valid()) ring::wake_all(*read_ring_.ctrl);
  if (!listener->thread.joinable()) return;
  if (listener->thread.get_id() == std::this_thread::get_id()) {
    listener->thread.detach();  // called from the callback: the loop ends when it returns
  } else {
    listener->thread.join();
  }
}

void SocketImpl::listen_loop(Listener& listener, const Socket::MessageHandler& on_message,
                             const Socket::ErrorHandler& on_error) {
  t_listener_of = this;
  auto report = [&](const std::exception_ptr& error) {
    if (on_error) {
      try {
        on_error(error);
      } catch (...) {
        // An error handler that throws has nowhere left to report to.
      }
      return;
    }
    try {
      std::rethrow_exception(error);
    } catch (const std::exception& e) {
      std::fprintf(stderr, "shmsock: listener on '%s' stopped: %s\n", name_.c_str(), e.what());
    } catch (...) {
      std::fprintf(stderr, "shmsock: listener on '%s' stopped: unknown error\n", name_.c_str());
    }
  };

  const SizeRule any{1, false, "shmsock::Message"};
  while (!listener.stop.load()) {
    std::optional<Message> message;
    try {
      if (!read_raw(Deadline::after(kPollInterval), any, &message_sink, &message)) continue;
    } catch (const Closed&) {
      break;
    } catch (const PeerLost&) {
      if (on_error) report(std::current_exception());
      continue;  // a new peer may connect
    } catch (...) {
      report(std::current_exception());
      break;
    }
    try {
      on_message(message.value());  // read_raw() returned true: always set
    } catch (...) {
      report(std::current_exception());
      if (!on_error) break;
    }
  }
  t_listener_of = nullptr;
  std::lock_guard lock(listener_mutex_);
  if (listener_.get() == &listener) listening_.store(false);  // stopped on its own
}

// --- lifetime --------------------------------------------------------------------------------

void SocketImpl::shutdown() noexcept {
  if (closed_.exchange(true, kSeqCst)) return;
  if (fork_generation_ != fork_generation()) {
    // Inherited through fork(): the slot and any listener thread belong to the parent. The
    // listener's std::thread object refers to a thread that does not exist here, so it must
    // never be joined or destroyed: leak it on purpose.
    // NOLINTNEXTLINE(bugprone-unhandled-exception-at-new): out of memory here can only terminate
    static_cast<void>(new std::shared_ptr<Listener>(std::move(listener_)));
    return;
  }
  seg_->wake_all();  // blocked calls notice closed_ now
  stop_listener();
  {
    std::unique_lock lock(idle_mutex_);
    idle_cv_.wait(lock, [&] { return active_calls_.load(kSeqCst) == 0; });
  }
  seg_->leave(me_);
}

bool SocketImpl::is_open() const noexcept {
  return !closed_.load(kAcquire) && fork_generation_ == fork_generation();
}

Stats SocketImpl::stats() const noexcept {
  Stats s;
  s.sent = sent_.load(kRelaxed);
  s.received = received_.load(kRelaxed);
  s.missed = missed_.load(kRelaxed);
  s.bytes_sent = bytes_sent_.load(kRelaxed);
  s.bytes_received = bytes_received_.load(kRelaxed);
  return s;
}

}  // namespace shmsock::detail
