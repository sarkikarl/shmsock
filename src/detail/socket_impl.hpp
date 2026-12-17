// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "detail/deadline.hpp"
#include "detail/ring.hpp"
#include "detail/segment.hpp"
#include "detail/sys.hpp"
#include "shmsock/shmsock.hpp"

namespace shmsock::detail {

/// Builds Messages (whose fields are private) inside the library.
struct MessageBuilder {
  static Message make(std::span<const std::byte> payload, const MessageMeta& meta) {
    Message m;
    m.data_.assign(payload.begin(), payload.end());
    m.meta_ = meta;
    return m;
  }
};

class SocketImpl : public std::enable_shared_from_this<SocketImpl> {
 public:
  SocketImpl(std::string_view name, Role role, const Options& options);
  SocketImpl(const SocketImpl&) = delete;
  SocketImpl& operator=(const SocketImpl&) = delete;
  ~SocketImpl() = default;

  // sending
  bool send(const PeerId* to, std::span<const std::byte> payload, std::uint32_t tag,
            const Deadline& deadline);
  std::optional<Loan> loan(const PeerId* to, std::size_t bytes, std::uint32_t tag,
                           const Deadline& deadline);
  void commit(Loan& loan, std::size_t used);
  void abort(Loan& loan) noexcept;

  // reading
  bool read_raw(const Deadline& deadline, const SizeRule& rule, Socket::ReadSink sink,
                void* context);
  std::optional<View> read_view(const Deadline& deadline);
  [[nodiscard]] bool intact(const View& view) const noexcept;
  void release(View& view) noexcept;
  bool poll(const Deadline& deadline);
  bool poll_send(const PeerId* to, std::size_t bytes, const Deadline& deadline);

  // listener
  void start_listener(Socket::MessageHandler on_message, Socket::ErrorHandler on_error);
  void stop_listener() noexcept;
  [[nodiscard]] bool listening() const noexcept { return listening_.load(); }

  // lifetime
  void shutdown() noexcept;
  [[nodiscard]] bool is_open() const noexcept;

  // information
  [[nodiscard]] const std::string& name() const noexcept { return name_; }
  [[nodiscard]] Role role() const noexcept { return role_; }
  [[nodiscard]] Pattern pattern() const noexcept { return seg_->pattern(); }
  [[nodiscard]] PeerId id() const noexcept { return id_; }
  [[nodiscard]] std::size_t capacity() const noexcept {
    return static_cast<std::size_t>(seg_->capacity());
  }
  [[nodiscard]] std::size_t max_message_size() const noexcept {
    // RecordHeader::size is 32 bits, which only matters for rings over 4 GiB.
    return static_cast<std::size_t>(
        std::min<std::uint64_t>(max_payload(seg_->capacity()), 0xFFFF'FFFFU));
  }
  [[nodiscard]] OnFull on_full() const noexcept { return seg_->on_full(); }
  [[nodiscard]] std::vector<PeerInfo> peers() const { return seg_->peers(); }
  [[nodiscard]] Stats stats() const noexcept;

 private:
  /// Where a send goes and whom it is for.
  struct Target {
    std::uint32_t ring = 0;
    std::uint32_t reader_slot = kNoSlot;  ///< the participant that will read it, if known
    std::uint32_t dest_generation = 0;    ///< stamped into the record; 0 = whoever reads
  };

  /// Room reserved in a ring, with the ring's writer lock held.
  struct Room {
    std::uint64_t pos = 0;
    SharedMutexLock lock;
  };

  /// Tracks the peer of a Pair / Client socket, to report PeerLost once when it leaves.
  struct PeerWatch {
    std::uint32_t seen_generation = 0;
    std::chrono::steady_clock::time_point next_liveness_check{};
  };

  struct Listener {
    std::thread thread;
    std::atomic<bool> stop{false};
  };

  /// Counts calls in progress, so shutdown() can wait for them before leaving the channel.
  class CallGuard {
   public:
    explicit CallGuard(SocketImpl& socket);
    CallGuard(const CallGuard&) = delete;
    CallGuard& operator=(const CallGuard&) = delete;
    ~CallGuard() { socket_.end_call(); }

   private:
    SocketImpl& socket_;
  };

  void setup_reader();
  void end_call() noexcept;
  void throw_if_closed() const;
  void check_can_read(bool allow_view) const;
  void check_payload_size(std::size_t bytes) const;

  // writing
  Target target_for(const PeerId* to) const;
  std::optional<Room> acquire_room(const Target& target, const RingRef& ring,
                                   std::uint64_t record_bytes, const Deadline& deadline);
  std::uint64_t min_reader_cursor(const RingRef& ring) const noexcept;
  bool wait_for_room(const RingRef& ring, std::uint64_t needed, const Deadline& deadline);
  void check_target(const Target& target);
  void reap_dead_subscribers();
  [[nodiscard]] RingRef ring_for(const Target& target) const;
  void count_sent(std::size_t bytes) noexcept;

  // reading
  std::optional<RecordRef> next_record();
  [[nodiscard]] MessageMeta meta_for(const RecordRef& record) const noexcept;
  void consume(std::uint64_t seq, std::uint64_t next_pos, std::size_t bytes, std::uint64_t missed,
               PeerId sender) noexcept;
  void advance(std::uint64_t pos) noexcept;
  bool wait_for_data(const Deadline& deadline);
  /// Throws PeerLost if the watched peer left and nothing more is waiting.
  void check_peer_on_read();
  bool peer_lost(PeerWatch& watch);
  [[nodiscard]] std::string peer_lost_message() const;

  // listener
  void listen_loop(Listener& listener, const Socket::MessageHandler& on_message,
                   const Socket::ErrorHandler& on_error);

  /// Busy-wait up to spin_ for `ready()`; true if it became ready. Cheap when spin_ is 0.
  template <class Ready>
  bool spin_until(Ready ready) const;

  // identity
  std::shared_ptr<Segment> seg_;
  std::chrono::nanoseconds spin_{0};
  std::string name_;
  Role role_;
  Segment::Membership me_;
  PeerId id_;
  std::uint64_t fork_generation_ = 0;
  std::uint32_t watch_slot_ = kNoSlot;  ///< peer whose departure is PeerLost

  // reading (one reader thread at a time)
  bool can_read_ = false;
  bool filter_by_generation_ = false;
  RingRef read_ring_;
  std::atomic<std::uint64_t>* shm_cursor_ = nullptr;
  std::atomic<std::uint64_t>* shm_seq_ = nullptr;  ///< single-consumer rings only
  std::uint64_t cursor_ = 0;
  std::optional<std::uint64_t> expected_seq_;
  std::atomic<bool> view_held_{false};
  PeerWatch read_watch_;
  bool read_lost_pending_ = false;

  // writing
  RingRef write_ring_;  ///< fixed write ring of every role except Server
  /// Per ring: a lower bound of the slowest reader's position. Reader positions only grow,
  /// so while it shows enough room the readers' cache lines need not be touched. Each entry
  /// is only used while holding that ring's writer lock.
  std::vector<std::uint64_t> min_cursor_cache_;
  std::mutex send_mutex_;  ///< guards send_watch_ and next_reap_
  PeerWatch send_watch_;
  std::chrono::steady_clock::time_point next_reap_{};

  // lifetime
  std::atomic<bool> closed_{false};
  std::atomic<int> active_calls_{0};
  std::mutex idle_mutex_;
  std::condition_variable idle_cv_;

  // listener
  std::mutex listener_mutex_;
  std::shared_ptr<Listener> listener_;
  std::atomic<bool> listening_{false};

  // statistics
  std::atomic<std::uint64_t> sent_{0};
  std::atomic<std::uint64_t> received_{0};
  std::atomic<std::uint64_t> missed_{0};
  std::atomic<std::uint64_t> bytes_sent_{0};
  std::atomic<std::uint64_t> bytes_received_{0};
};

}  // namespace shmsock::detail
