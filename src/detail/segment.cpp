// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
#include "detail/segment.hpp"

#include <unistd.h>

#include <algorithm>
#include <bit>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <limits>
#include <new>
#include <string>

#include "detail/sys.hpp"
#include "shmsock/errors.hpp"

namespace shmsock::detail {

namespace {

constexpr int kJoinAttempts = 100;
constexpr auto kAcquire = std::memory_order_acquire;
constexpr auto kRelease = std::memory_order_release;
constexpr auto kRelaxed = std::memory_order_relaxed;

std::string in_quotes(std::string_view name) {
  return "'" + std::string(name) + "'";
}

std::string bytes_text(std::uint64_t bytes) {
  return std::to_string(bytes) + " bytes";
}

std::uint32_t participants_for(Pattern pattern, std::uint32_t max_peers) {
  switch (pattern) {
    case Pattern::Pair:
      return 2;
    case Pattern::PubSub:
    case Pattern::Queue:
      return max_peers;
    case Pattern::Server:
      return max_peers + 1;  // slot 0 is the server
  }
  return 0;
}

std::uint32_t rings_for(Pattern pattern, std::uint32_t max_peers) {
  switch (pattern) {
    case Pattern::Pair:
      return 2;  // ring i is written by slot i
    case Pattern::PubSub:
    case Pattern::Queue:
      return 1;
    case Pattern::Server:
      return max_peers + 1;  // ring 0: requests; ring k: replies to client slot k
  }
  return 0;
}

/// Rings that exist from the start (server reply rings are reserved when a client joins).
std::uint32_t initial_rings(Pattern pattern, std::uint32_t ring_count) {
  return pattern == Pattern::Server ? 1 : ring_count;
}

bool valid_pattern(std::uint32_t value) {
  return value >= 1 && value <= 4;
}
bool valid_on_full(std::uint32_t value) {
  return value >= 1 && value <= 2;
}

[[noreturn]] void throw_incompatible(const std::string& path, const std::string& why) {
  throw ConfigError("shmsock: " + path + " is not a usable shmsock channel (" + why +
                    "). It may come from a different shmsock version. Remove it with "
                    "`shmsock rm <name>` or pick another channel name.");
}

}  // namespace

// --- configuration ---------------------------------------------------------------------------

std::uint64_t round_capacity(std::size_t requested) {
  if (requested > kMaxCapacity) {
    throw ConfigError("shmsock: capacity " + bytes_text(requested) + " is larger than the " +
                      bytes_text(kMaxCapacity) + " limit");
  }
  const std::uint64_t at_least_a_page = std::max<std::uint64_t>(requested, page_size());
  return std::bit_ceil(at_least_a_page);
}

ChannelConfig resolve_config(Role role, const Options& options) {
  const auto role_value = static_cast<std::uint32_t>(role);
  if (role_value < 1 || role_value > 7) {
    throw ConfigError("shmsock: invalid role value " + std::to_string(role_value));
  }
  ChannelConfig config;
  config.pattern = pattern_of(role);
  config.capacity = options.capacity == 0 ? kDefaultCapacity : round_capacity(options.capacity);
  config.on_full = options.on_full.value_or(config.pattern == Pattern::PubSub ? OnFull::DropOldest
                                                                              : OnFull::Block);
  if (!valid_on_full(static_cast<std::uint32_t>(config.on_full))) {
    throw ConfigError("shmsock: invalid Options::on_full value");
  }

  if (config.pattern == Pattern::Pair) {
    config.max_peers = 2;
  } else {
    config.max_peers = options.max_peers == 0 ? kDefaultMaxPeers : options.max_peers;
    if (config.max_peers > kMaxPeersLimit) {
      throw ConfigError("shmsock: Options::max_peers is " + std::to_string(config.max_peers) +
                        "; the limit is " + std::to_string(kMaxPeersLimit));
    }
    const bool needs_two = config.pattern == Pattern::PubSub || config.pattern == Pattern::Queue;
    if (needs_two && config.max_peers < 2) {
      throw ConfigError(
          "shmsock: Options::max_peers must be at least 2 for pub/sub and queue channels "
          "(it counts writers and readers)");
    }
  }

  if ((options.permissions & ~0777U) != 0) {
    throw ConfigError("shmsock: Options::permissions must be a file mode such as 0600 or 0660");
  }
  if ((options.permissions & 0600U) != 0600U) {
    throw ConfigError("shmsock: Options::permissions must include 0600 (owner read/write)");
  }
  config.permissions = options.permissions;
  return config;
}

Layout compute_layout(Pattern pattern, std::uint64_t capacity, std::uint32_t max_peers) {
  Layout l;
  l.participant_count = participants_for(pattern, max_peers);
  l.ring_count = rings_for(pattern, max_peers);
  l.participants_offset = align_up(sizeof(SegmentHeader), kCacheLine);
  l.rings_offset =
      align_up(l.participants_offset + l.participant_count * sizeof(Participant), kCacheLine);
  l.header_bytes = align_up(l.rings_offset + l.ring_count * sizeof(RingControl), page_size());
  l.file_size = l.header_bytes + l.ring_count * capacity;
  return l;
}

// --- construction ----------------------------------------------------------------------------

Segment::Segment(std::string name, std::string path, bool writable)
    : name_(std::move(name)), path_(std::move(path)), writable_(writable) {}

std::pair<std::shared_ptr<Segment>, Segment::Membership> Segment::join(std::string_view name,
                                                                       Role role,
                                                                       const Options& options) {
  validate_name(name);
  const ChannelConfig config = resolve_config(role, options);
  const std::string path = channel_path(name);

  for (int attempt = 0; attempt < kJoinAttempts; ++attempt) {
    std::optional<Fd> fd = open_channel_file(path, /*writable=*/true);
    if (!fd) {
      if (auto created = create(name, path, role, config)) return std::move(*created);
      continue;  // someone else created it first: join theirs
    }

    std::shared_ptr<Segment> seg(new Segment(std::string(name), path, /*writable=*/true));
    seg->fd_ = std::move(*fd);
    seg->map_and_validate_header();

    SharedMutexLock lock(seg->header().control_mutex);
    if (seg->header().unlinked.load(kAcquire) != 0) continue;  // being removed: start over
    seg->sweep_dead_locked();
    if (seg->count_active() == 0) {
      // Everyone on it crashed. Remove it and build a fresh one with our settings.
      seg->mark_removed_locked();
      continue;
    }
    seg->check_compatible(role, options);
    const Membership me = seg->claim_locked(role);
    return {std::move(seg), me};
  }
  throw Error("shmsock: could not join channel " + in_quotes(name) +
              ": it kept being created and removed by other processes");
}

std::optional<std::pair<std::shared_ptr<Segment>, Segment::Membership>> Segment::create(
    std::string_view name, const std::string& path, Role role, const ChannelConfig& config) {
  const Layout layout = compute_layout(config.pattern, config.capacity, config.max_peers);
  NewFile file = NewFile::create(config.permissions);
  set_file_size(file.fd(), layout.file_size);
  reserve_space(
      file.fd(), 0,
      layout.header_bytes + initial_rings(config.pattern, layout.ring_count) * config.capacity);

  std::shared_ptr<Segment> seg(new Segment(std::string(name), path, /*writable=*/true));
  seg->header_map_ = map_file(file.fd(), 0, layout.header_bytes, /*writable=*/true);
  seg->initialise(config, layout);

  // Claim our own slot before the channel gets its name, so a published channel always has
  // at least one participant (a channel with none is treated as stale).
  Membership me;
  {
    SharedMutexLock lock(seg->header().control_mutex);
    seg->fd_ = Fd(::dup(file.fd().get()));  // claim_locked may need to reserve ring space
    if (!seg->fd_.valid()) throw SystemError(errno, "shmsock: dup");
    me = seg->claim_locked(role);
  }
  if (!file.publish(path)) return std::nullopt;
  return std::make_pair(std::move(seg), me);
}

std::shared_ptr<Segment> Segment::open(std::string_view name, bool writable) {
  validate_name(name);
  const std::string path = channel_path(name);
  std::optional<Fd> fd = open_channel_file(path, writable);
  if (!fd) return nullptr;
  std::shared_ptr<Segment> seg(new Segment(std::string(name), path, writable));
  seg->fd_ = std::move(*fd);
  seg->map_and_validate_header();
  return seg;
}

void Segment::map_and_validate_header() {
  const std::uint64_t size = file_size(fd_);
  if (size < sizeof(SegmentHeader)) throw_incompatible(path_, "file too small");

  // Map just the fixed header first: its plain fields say how big the rest is.
  const Mapping first = map_file(fd_, 0, sizeof(SegmentHeader), /*writable=*/false);
  const SegmentHeader& h = *reinterpret_cast<const SegmentHeader*>(first.data());
  if (h.magic != kMagic) throw_incompatible(path_, "bad magic number");
  if (h.version != kLayoutVersion) {
    throw_incompatible(path_, "layout version " + std::to_string(h.version) + ", expected " +
                                  std::to_string(kLayoutVersion));
  }
  if (!valid_pattern(h.pattern) || !valid_on_full(h.on_full)) {
    throw_incompatible(path_, "bad pattern or policy");
  }
  if (!std::has_single_bit(h.capacity) || h.capacity < page_size() || h.capacity > kMaxCapacity ||
      h.max_peers == 0 || h.max_peers > kMaxPeersLimit) {
    throw_incompatible(path_, "bad capacity or max_peers");
  }
  const Layout layout = compute_layout(static_cast<Pattern>(h.pattern), h.capacity, h.max_peers);
  if (layout.participant_count != h.participant_count || layout.ring_count != h.ring_count ||
      layout.header_bytes != h.header_bytes || layout.file_size != h.file_size ||
      layout.participants_offset != h.participants_offset ||
      layout.rings_offset != h.rings_offset || size != h.file_size) {
    throw_incompatible(path_, "inconsistent sizes");
  }
  header_map_ = map_file(fd_, 0, h.header_bytes, writable_);
}

void Segment::initialise(const ChannelConfig& config, const Layout& layout) {
  auto* h = new (header_map_.data()) SegmentHeader{};
  h->magic = kMagic;
  h->version = kLayoutVersion;
  h->pattern = static_cast<std::uint32_t>(config.pattern);
  h->capacity = config.capacity;
  h->on_full = static_cast<std::uint32_t>(config.on_full);
  h->max_peers = config.max_peers;
  h->participant_count = layout.participant_count;
  h->ring_count = layout.ring_count;
  h->header_bytes = layout.header_bytes;
  h->file_size = layout.file_size;
  h->participants_offset = layout.participants_offset;
  h->rings_offset = layout.rings_offset;
  h->created_unix_ns =
      static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                     std::chrono::system_clock::now().time_since_epoch())
                                     .count());
  h->creator_pid = static_cast<std::int32_t>(::getpid());
  h->permissions = config.permissions;
  init_shared_mutex(h->control_mutex);
  h->unlinked.store(0);
  h->next_generation.store(1);
  h->membership_seq.store(0);

  for (std::uint32_t i = 0; i < layout.participant_count; ++i) {
    auto* p = new (&participant(i)) Participant{};
    p->state.store(pack_state(0, SlotState::Free));
    p->cursor.store(kCursorJoining);
  }
  for (std::uint32_t i = 0; i < layout.ring_count; ++i) {
    auto* ctrl = new (&ring_control(i)) RingControl{};
    ring::init(*ctrl, layout.header_bytes + i * config.capacity);
  }
}

// --- accessors -------------------------------------------------------------------------------

Participant& Segment::participant(std::uint32_t slot) const noexcept {
  auto* base = header_map_.data() + header().participants_offset;
  return reinterpret_cast<Participant*>(base)[slot];
}

RingControl& Segment::ring_control(std::uint32_t index) const noexcept {
  auto* base = header_map_.data() + header().rings_offset;
  return reinterpret_cast<RingControl*>(base)[index];
}

std::uint64_t Segment::ring_data_offset(std::uint32_t index) const noexcept {
  return header().header_bytes + index * header().capacity;
}

RingRef Segment::ring(std::uint32_t index) {
  std::lock_guard lock(rings_mutex_);
  if (ring_maps_.empty()) ring_maps_.resize(ring_count());
  auto& mapping = ring_maps_.at(index);
  if (!mapping) {
    mapping = std::make_unique<Mapping>(
        map_ring(fd_, ring_data_offset(index), static_cast<std::size_t>(capacity()), writable_));
  }
  return RingRef{&ring_control(index), mapping->data(), capacity()};
}

std::uint32_t Segment::active_generation(std::uint32_t slot) const noexcept {
  const std::uint64_t word = participant(slot).state.load(kAcquire);
  return state_kind(word) == SlotState::Active ? state_generation(word) : 0;
}

// --- membership ------------------------------------------------------------------------------

void Segment::check_compatible(Role role, const Options& options) const {
  const Pattern wanted = pattern_of(role);
  if (wanted != pattern()) {
    throw ConfigError(
        "shmsock: channel " + in_quotes(name_) + " is a " + std::string(to_string(pattern())) +
        " channel, but Role::" + std::string(to_string(role)) + " needs a " +
        std::string(to_string(wanted)) + " channel. Use a matching role or another channel name.");
  }
  if (options.capacity != 0 && round_capacity(options.capacity) != capacity()) {
    throw ConfigError("shmsock: channel " + in_quotes(name_) + " already exists with capacity " +
                      bytes_text(capacity()) + ", but you asked for " +
                      bytes_text(round_capacity(options.capacity)) +
                      ". Leave Options::capacity at 0 to use the existing setting.");
  }
  if (options.on_full && *options.on_full != on_full()) {
    throw ConfigError("shmsock: channel " + in_quotes(name_) +
                      " already exists with on_full=" + std::string(to_string(on_full())) +
                      ", but you asked for " + std::string(to_string(*options.on_full)) +
                      ". Leave Options::on_full unset to use the existing setting.");
  }
  if (pattern() != Pattern::Pair && options.max_peers != 0 &&
      options.max_peers != header().max_peers) {
    throw ConfigError("shmsock: channel " + in_quotes(name_) +
                      " already exists with max_peers=" + std::to_string(header().max_peers) +
                      ", but you asked for " + std::to_string(options.max_peers) +
                      ". Leave Options::max_peers at 0 to use the existing setting.");
  }
}

std::string Segment::describe_pid(std::uint32_t slot) const {
  return "pid " + std::to_string(participant(slot).pid.load(kRelaxed));
}

std::uint32_t Segment::choose_slot_locked(Role role) const {
  const std::uint32_t count = participant_count();
  auto active = [&](std::uint32_t s) { return active_generation(s) != 0; };
  auto first_free = [&](std::uint32_t from) {
    for (std::uint32_t s = from; s < count; ++s) {
      if (!active(s)) return s;
    }
    return kNoSlot;
  };

  switch (pattern()) {
    case Pattern::Pair: {
      const std::uint32_t s = first_free(0);
      if (s == kNoSlot) {
        throw ChannelFull("shmsock: pair channel " + in_quotes(name_) + " already has two peers (" +
                          describe_pid(0) + ", " + describe_pid(1) + ")");
      }
      return s;
    }
    case Pattern::PubSub: {
      const std::uint32_t s = first_free(0);
      if (s == kNoSlot) {
        throw ChannelFull("shmsock: pub/sub channel " + in_quotes(name_) + " is full: it allows " +
                          std::to_string(count) + " publishers + subscribers (Options::max_peers)");
      }
      return s;
    }
    case Pattern::Queue: {
      if (role == Role::QueueReader) {
        for (std::uint32_t s = 0; s < count; ++s) {
          if (active(s) &&
              participant(s).role.load(kRelaxed) == static_cast<std::uint32_t>(Role::QueueReader)) {
            throw ChannelFull("shmsock: queue " + in_quotes(name_) + " already has a reader (" +
                              describe_pid(s) + "); a queue has exactly one QueueReader");
          }
        }
      }
      const std::uint32_t s = first_free(0);
      if (s == kNoSlot) {
        throw ChannelFull("shmsock: queue " + in_quotes(name_) + " is full: it allows " +
                          std::to_string(count) + " writers + reader (Options::max_peers)");
      }
      return s;
    }
    case Pattern::Server: {
      if (role == Role::Server) {
        if (active(0)) {
          throw ChannelFull("shmsock: server " + in_quotes(name_) + " is already running (" +
                            describe_pid(0) + ")");
        }
        return 0;
      }
      const std::uint32_t s = first_free(1);
      if (s == kNoSlot) {
        throw ChannelFull("shmsock: server " + in_quotes(name_) + " already has " +
                          std::to_string(count - 1) + " clients (Options::max_peers)");
      }
      return s;
    }
  }
  throw Error("shmsock: unknown channel pattern");
}

Segment::Membership Segment::claim_locked(Role role) {
  const std::uint32_t slot = choose_slot_locked(role);
  SegmentHeader& h = header();

  std::uint32_t generation = h.next_generation.load(kRelaxed);
  if (generation == 0) generation = 1;  // 0 means "nobody"
  h.next_generation.store(generation + 1 == 0 ? 1 : generation + 1, kRelaxed);

  if (role == Role::Client) {
    // This client's reply ring: make sure memory backs it before we start using it.
    reserve_space(fd_, ring_data_offset(slot), capacity());
  }

  Participant& p = participant(slot);
  p.role.store(static_cast<std::uint32_t>(role), kRelaxed);
  p.pid.store(static_cast<std::int32_t>(::getpid()), kRelaxed);
  p.start_time.store(self_start_time(), kRelaxed);
  p.cursor.store(kCursorJoining, kRelaxed);
  p.sent.store(0, kRelaxed);
  p.received.store(0, kRelaxed);
  p.missed.store(0, kRelaxed);
  p.state.store(pack_state(generation, SlotState::Active), kRelease);

  if (role == Role::Subscriber) {
    // Subscribers start at the newest data; writers ignore us until this store.
    p.cursor.store(ring_control(0).head.load(kAcquire), std::memory_order_seq_cst);
  } else if (role == Role::Client) {
    // Skip any replies that were meant for this slot's previous client.
    RingControl& replies = ring_control(slot);
    replies.consumer_cursor.store(replies.head.load(kAcquire), std::memory_order_seq_cst);
    replies.consumer_seq.store(replies.next_seq.load(kAcquire), kRelaxed);
  }
  h.membership_seq.fetch_add(1, kRelease);
  return Membership{slot, generation};
}

std::uint32_t Segment::sweep_dead_locked() noexcept {
  std::uint32_t evicted = 0;
  for (std::uint32_t s = 0; s < participant_count(); ++s) {
    if (evict_if_dead(s)) ++evicted;
  }
  return evicted;
}

std::uint32_t Segment::count_active() const noexcept {
  std::uint32_t n = 0;
  for (std::uint32_t s = 0; s < participant_count(); ++s) {
    if (active_generation(s) != 0) ++n;
  }
  return n;
}

bool Segment::has_live_participants() const noexcept {
  for (std::uint32_t s = 0; s < participant_count(); ++s) {
    if (active_generation(s) == 0) continue;
    const Participant& p = participant(s);
    if (process_alive(p.pid.load(kRelaxed), p.start_time.load(kRelaxed))) return true;
  }
  return false;
}

void Segment::mark_removed_locked() noexcept {
  header().unlinked.store(1, kRelease);
  unlink_if_same(fd_, path_);
}

bool Segment::evict_if_dead(std::uint32_t slot) noexcept {
  if (!writable_) return false;
  Participant& p = participant(slot);
  std::uint64_t word = p.state.load(kAcquire);
  if (state_kind(word) != SlotState::Active) return false;
  if (process_alive(p.pid.load(kRelaxed), p.start_time.load(kRelaxed))) return false;
  const std::uint64_t freed = pack_state(state_generation(word), SlotState::Free);
  if (!p.state.compare_exchange_strong(word, freed, std::memory_order_acq_rel)) return false;
  header().membership_seq.fetch_add(1, kRelease);
  wake_all();
  return true;
}

void Segment::leave(const Membership& membership) noexcept {
  if (!writable_ || membership.slot == kNoSlot) return;
  try {
    SharedMutexLock lock(header().control_mutex);
    Participant& p = participant(membership.slot);
    std::uint64_t mine = pack_state(membership.generation, SlotState::Active);
    p.state.compare_exchange_strong(mine, pack_state(membership.generation, SlotState::Free),
                                    std::memory_order_acq_rel);
    header().membership_seq.fetch_add(1, kRelease);
    sweep_dead_locked();
    if (count_active() == 0) mark_removed_locked();
  } catch (...) {
    // Locking failed (should not happen). Our slot is still freed by crash detection.
  }
  wake_all();
}

bool Segment::remove_if_stale() {
  SharedMutexLock lock(header().control_mutex);
  if (header().unlinked.load(kAcquire) != 0) return false;
  sweep_dead_locked();
  if (count_active() != 0) return false;
  mark_removed_locked();
  return true;
}

void Segment::wake_all() noexcept {
  if (!writable_) return;
  for (std::uint32_t i = 0; i < ring_count(); ++i)
    ring::wake_all(ring_control(i));
}

std::vector<PeerInfo> Segment::peers() const {
  std::vector<PeerInfo> out;
  for (std::uint32_t s = 0; s < participant_count(); ++s) {
    const Participant& p = participant(s);
    const std::uint64_t word = p.state.load(kAcquire);
    if (state_kind(word) != SlotState::Active) continue;
    PeerInfo info;
    info.id = PeerId{s, state_generation(word)};
    info.role = static_cast<Role>(p.role.load(kRelaxed));
    info.pid = p.pid.load(kRelaxed);
    info.alive = process_alive(info.pid, p.start_time.load(kRelaxed));
    info.sent = p.sent.load(kRelaxed);
    info.received = p.received.load(kRelaxed);
    info.missed = p.missed.load(kRelaxed);
    out.push_back(info);
  }
  return out;
}

}  // namespace shmsock::detail
