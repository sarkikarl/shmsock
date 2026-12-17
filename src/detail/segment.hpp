// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// A channel's shared-memory file: creating, joining, leaving, crash recovery.
#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "detail/layout.hpp"
#include "detail/ring.hpp"
#include "detail/shm_file.hpp"
#include "shmsock/shmsock.hpp"

namespace shmsock::detail {

inline constexpr std::uint32_t kNoSlot = ~std::uint32_t{0};
inline constexpr std::uint64_t kMaxCapacity = std::uint64_t{1} << 40U;  // 1 TiB per ring

/// Channel settings with every default applied.
struct ChannelConfig {
  Pattern pattern = Pattern::Pair;
  std::uint64_t capacity = 0;
  OnFull on_full = OnFull::Block;
  std::uint32_t max_peers = 0;
  std::uint32_t permissions = 0600;
};

/// Validate `options` for `role` and fill in defaults. Throws ConfigError.
ChannelConfig resolve_config(Role role, const Options& options);
/// Round a requested capacity up to a power of two of at least one page.
std::uint64_t round_capacity(std::size_t requested);

/// Where everything sits in the file for a given configuration.
struct Layout {
  std::uint32_t participant_count = 0;
  std::uint32_t ring_count = 0;
  std::uint64_t participants_offset = 0;
  std::uint64_t rings_offset = 0;
  std::uint64_t header_bytes = 0;
  std::uint64_t file_size = 0;
};
Layout compute_layout(Pattern pattern, std::uint64_t capacity, std::uint32_t max_peers);

class Segment {
 public:
  /// A claimed participant slot.
  struct Membership {
    std::uint32_t slot = kNoSlot;
    std::uint32_t generation = 0;
  };

  /// Join channel `name` as `role`, creating it (or rebuilding a stale one) if needed.
  static std::pair<std::shared_ptr<Segment>, Membership> join(std::string_view name, Role role,
                                                              const Options& options);

  /// Open an existing channel without joining it (inspection and maintenance).
  /// Returns nullptr if it does not exist.
  static std::shared_ptr<Segment> open(std::string_view name, bool writable);

  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;
  ~Segment() = default;

  [[nodiscard]] const std::string& name() const noexcept { return name_; }
  [[nodiscard]] const std::string& path() const noexcept { return path_; }
  [[nodiscard]] SegmentHeader& header() const noexcept {
    return *reinterpret_cast<SegmentHeader*>(header_map_.data());
  }
  [[nodiscard]] Pattern pattern() const noexcept { return static_cast<Pattern>(header().pattern); }
  [[nodiscard]] OnFull on_full() const noexcept { return static_cast<OnFull>(header().on_full); }
  [[nodiscard]] std::uint64_t capacity() const noexcept { return header().capacity; }
  [[nodiscard]] std::uint32_t participant_count() const noexcept {
    return header().participant_count;
  }
  [[nodiscard]] std::uint32_t ring_count() const noexcept { return header().ring_count; }

  [[nodiscard]] Participant& participant(std::uint32_t slot) const noexcept;
  [[nodiscard]] RingControl& ring_control(std::uint32_t index) const noexcept;
  [[nodiscard]] std::uint64_t ring_data_offset(std::uint32_t index) const noexcept;

  /// The ring with its data mapped (mapped on first use).
  RingRef ring(std::uint32_t index);

  /// Generation of the participant in `slot`, or 0 if the slot is free.
  [[nodiscard]] std::uint32_t active_generation(std::uint32_t slot) const noexcept;

  /// Leave the channel. The last participant to leave removes the channel's name.
  void leave(const Membership& membership) noexcept;

  /// Free `slot` if its process died. Lock-free; safe to call from any wait loop.
  bool evict_if_dead(std::uint32_t slot) noexcept;

  /// Remove the channel if every participant died. Returns true if it was removed.
  bool remove_if_stale();

  /// Wake every sleeper on every ring (after membership changes and on shutdown).
  void wake_all() noexcept;

  [[nodiscard]] std::vector<PeerInfo> peers() const;
  [[nodiscard]] bool has_live_participants() const noexcept;

 private:
  Segment(std::string name, std::string path, bool writable);

  static std::optional<std::pair<std::shared_ptr<Segment>, Membership>> create(
      std::string_view name, const std::string& path, Role role, const ChannelConfig& config);

  void map_and_validate_header();
  void initialise(const ChannelConfig& config, const Layout& layout);
  void check_compatible(Role role, const Options& options) const;
  [[nodiscard]] std::uint32_t choose_slot_locked(Role role) const;
  Membership claim_locked(Role role);
  std::uint32_t sweep_dead_locked() noexcept;
  [[nodiscard]] std::uint32_t count_active() const noexcept;
  void mark_removed_locked() noexcept;
  [[nodiscard]] std::string describe_pid(std::uint32_t slot) const;

  std::string name_;
  std::string path_;
  bool writable_ = false;
  Fd fd_;
  Mapping header_map_;
  std::mutex rings_mutex_;
  std::vector<std::unique_ptr<Mapping>> ring_maps_;
};

}  // namespace shmsock::detail
