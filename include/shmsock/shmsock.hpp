// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// shmsock: shared-memory sockets for Linux.
//
//   auto pub = shmsock::setup("telemetry", shmsock::Role::Publisher);
//   pub.send(Pose{1.0, 2.0, 3.0});
//
//   auto sub = shmsock::setup("telemetry", shmsock::Role::Subscriber);
//   Pose p = sub.read<Pose>();
//
//   sub.shutdown();   // or let the destructor do it
//
// See README.md for the full guide.
#pragma once

#include <algorithm>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "shmsock/errors.hpp"
#include "shmsock/version.hpp"

namespace shmsock {

namespace detail {
class SocketImpl;
struct MessageBuilder;
}  // namespace detail

// ---------------------------------------------------------------------------------------------
// Roles, patterns and options
// ---------------------------------------------------------------------------------------------

/// What a socket does on its channel. The role decides the channel's pattern.
enum class Role : std::uint32_t {
  Pair = 1,     ///< One of exactly two peers; both send and read.
  Publisher,    ///< Sends to every Subscriber (pub/sub).
  Subscriber,   ///< Receives everything published after it joined (pub/sub).
  Server,       ///< Reads requests from every Client and answers with send_to().
  Client,       ///< Sends requests to the Server and reads the Server's replies.
  QueueWriter,  ///< One of many writers feeding a single QueueReader.
  QueueReader,  ///< The single reader of a queue.
};

/// The shape of a channel. Every role belongs to exactly one pattern.
enum class Pattern : std::uint32_t {
  Pair = 1,  ///< Pair <-> Pair
  PubSub,    ///< Publisher(s) -> Subscribers
  Server,    ///< Clients <-> Server
  Queue,     ///< QueueWriters -> QueueReader
};

/// What a sender does when a reader is too slow and the ring buffer is full.
enum class OnFull : std::uint32_t {
  Block = 1,   ///< Wait for room (up to the call's timeout). Nothing is ever lost.
  DropOldest,  ///< Never wait: overwrite the oldest unread messages. Readers learn how many
               ///< they lost from Message::missed().
};

[[nodiscard]] std::string_view to_string(Role role) noexcept;
[[nodiscard]] std::string_view to_string(Pattern pattern) noexcept;
[[nodiscard]] std::string_view to_string(OnFull policy) noexcept;
[[nodiscard]] Pattern pattern_of(Role role) noexcept;

/// Ring size used when Options::capacity is left at 0 and the channel is created.
inline constexpr std::size_t kDefaultCapacity = std::size_t{1} << 20U;  // 1 MiB
/// Peers allowed when Options::max_peers is left at 0 and the channel is created.
inline constexpr std::uint32_t kDefaultMaxPeers = 16;
/// Hard upper limit for Options::max_peers.
inline constexpr std::uint32_t kMaxPeersLimit = 256;

/// Settings for setup(). The first socket on a channel creates it with these settings;
/// later sockets join with the channel's settings. A non-default value that differs from
/// the existing channel is reported as ConfigError, so mismatches never go unnoticed.
struct Options {
  /// Bytes per ring buffer, rounded up to a power of two (minimum one page). The largest
  /// message is capacity minus 32 bytes. 0 = kDefaultCapacity / the existing channel's.
  std::size_t capacity = 0;

  /// Full-buffer policy for the whole channel. Unset = Block for Pair, Server and Queue
  /// channels, DropOldest for PubSub channels (or the existing channel's policy).
  std::optional<OnFull> on_full;

  /// Pub/sub and queue: maximum participants (writers + readers). Server: maximum clients.
  /// Ignored for Pair (always 2). 0 = kDefaultMaxPeers / the existing channel's.
  std::uint32_t max_peers = 0;

  /// File permissions of the shared-memory object, applied when the channel is created.
  /// The default 0600 only lets processes of the same user connect.
  std::uint32_t permissions = 0600;

  /// How long a blocked call busy-waits before it goes to sleep (this socket only; not a
  /// channel setting). Spinning turns a ~10 us wake-up into well under 1 us when messages
  /// follow each other quickly, at the cost of CPU time while waiting. Zero = always sleep
  /// right away. Ignored on single-core machines.
  std::chrono::microseconds spin{20};
};

/// Identifies one participant of a channel. Generations make ids unique over time, so a
/// reply addressed to a client that left never reaches a client that later took its slot.
struct PeerId {
  std::uint32_t slot = 0;
  std::uint32_t generation = 0;  ///< 0 = no peer

  [[nodiscard]] constexpr std::uint64_t value() const noexcept {
    return (std::uint64_t{generation} << 32U) | slot;
  }
  [[nodiscard]] static constexpr PeerId from_value(std::uint64_t value) noexcept {
    return PeerId{static_cast<std::uint32_t>(value & 0xFFFF'FFFFU),
                  static_cast<std::uint32_t>(value >> 32U)};
  }
  [[nodiscard]] constexpr bool valid() const noexcept { return generation != 0; }
  friend constexpr bool operator==(PeerId, PeerId) = default;
};

/// One participant of a channel, as reported by Socket::peers() and channel_info().
struct PeerInfo {
  PeerId id;
  Role role = Role::Pair;
  int pid = 0;
  bool alive = false;
  std::uint64_t sent = 0;
  std::uint64_t received = 0;
  std::uint64_t missed = 0;
};

/// Counters of one socket since setup().
struct Stats {
  std::uint64_t sent = 0;
  std::uint64_t received = 0;
  std::uint64_t missed = 0;  ///< messages overwritten before this socket read them
  std::uint64_t bytes_sent = 0;
  std::uint64_t bytes_received = 0;
};

// ---------------------------------------------------------------------------------------------
// What can be sent and read
// ---------------------------------------------------------------------------------------------

/// Plain-old-data: anything that can be copied byte for byte into another process.
/// Raw pointers are rejected because an address means nothing in another process.
/// (Pointers hidden inside structs cannot be detected: don't put them there.)
template <class T>
concept Pod = std::is_trivially_copyable_v<T> && !std::is_pointer_v<T> &&
              !std::is_member_pointer_v<T> && !std::is_array_v<T>;

class Message;

namespace detail {

template <class R>
concept PodRange = std::ranges::contiguous_range<R> && std::ranges::sized_range<R> &&
                   Pod<std::ranges::range_value_t<R>>;

template <class T>
concept TextLike = std::convertible_to<const T&, std::string_view>;

template <class T>
struct is_vector : std::false_type {};
template <class U, class A>
struct is_vector<std::vector<U, A>> : std::true_type {};

/// Human-readable name of T for error messages (GCC and Clang).
template <class T>
constexpr std::string_view type_name() noexcept {
  std::string_view s = __PRETTY_FUNCTION__;
  const auto start = s.find("T = ");
  if (start == std::string_view::npos) return "T";
  const auto end = s.find_first_of(";]", start + 4);
  return s.substr(start + 4, end - start - 4);
}

template <class T>
concept CharArray =
    std::is_array_v<T> && std::same_as<std::remove_cv_t<std::remove_extent_t<T>>, char>;

/// The bytes of a sendable value. Text is sent without a terminating NUL.
template <class T>
std::span<const std::byte> to_bytes(const T& value) noexcept {
  if constexpr (CharArray<T>) {
    // A char array is a C string: stop at the first NUL, but never read past the array.
    const auto* end = std::find(std::begin(value), std::end(value), '\0');
    return std::as_bytes(std::span<const char>(std::begin(value), end));
  } else if constexpr (TextLike<T>) {
    const std::string_view text = value;
    return std::as_bytes(std::span<const char>(text.data(), text.size()));
  } else if constexpr (PodRange<T>) {
    return std::as_bytes(std::span(std::ranges::data(value), std::ranges::size(value)));
  } else {
    return std::as_bytes(std::span<const T, 1>(&value, 1));
  }
}

/// Size rule a message must satisfy before read<T>() consumes it.
struct SizeRule {
  std::size_t unit = 1;   ///< size must be a multiple of this ...
  bool exact = false;     ///< ... or exactly this
  std::string_view type;  ///< for the error message
};

template <class T>
constexpr SizeRule size_rule_for() noexcept {
  if constexpr (std::same_as<T, Message> || std::same_as<T, std::string>) {
    return SizeRule{1, false, type_name<T>()};
  } else if constexpr (is_vector<T>::value) {
    return SizeRule{sizeof(typename T::value_type), false, type_name<T>()};
  } else {
    return SizeRule{sizeof(T), true, type_name<T>()};
  }
}

[[noreturn]] void throw_type_mismatch(std::size_t size, const SizeRule& rule);

inline void check_size(std::size_t size, const SizeRule& rule) {
  const bool ok = rule.exact ? size == rule.unit : size % rule.unit == 0;
  if (!ok) throw_type_mismatch(size, rule);
}

}  // namespace detail

/// Anything send() accepts: POD values, contiguous ranges of POD (std::vector, std::span,
/// std::array, C arrays) and text (std::string, std::string_view, const char*).
/// char arrays and char pointers are C strings (sent up to the first NUL); send binary data
/// as std::byte / std::uint8_t buffers or as a std::vector / std::span / std::array of char.
template <class T>
concept Sendable = detail::TextLike<T> || detail::PodRange<T> || Pod<T>;

/// Anything read<T>() returns: Message (bytes + metadata), std::string,
/// std::vector<Pod> or a single Pod value.
template <class T>
concept Readable = std::same_as<T, Message> || std::same_as<T, std::string> ||
                   (detail::is_vector<T>::value && Pod<typename T::value_type>) || Pod<T>;

/// Metadata carried by every message.
struct MessageMeta {
  std::uint32_t tag = 0;     ///< free-form number chosen by the sender (e.g. a message type)
  PeerId sender;             ///< who sent it (use it with Server::send_to)
  std::uint64_t seq = 0;     ///< position in the channel's ring, increases by one per message
  std::uint64_t missed = 0;  ///< messages this reader lost to DropOldest just before this one
};

namespace detail {
template <Readable T>
T decode(std::span<const std::byte> bytes) {
  constexpr SizeRule rule = size_rule_for<T>();
  check_size(bytes.size(), rule);
  if constexpr (std::same_as<T, std::string>) {
    return std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  } else if constexpr (is_vector<T>::value) {
    T out(bytes.size() / sizeof(typename T::value_type));
    if (!bytes.empty()) std::memcpy(out.data(), bytes.data(), bytes.size());
    return out;
  } else {
    T out;
    std::memcpy(&out, bytes.data(), sizeof(T));
    return out;
  }
}
}  // namespace detail

/// A message copied out of shared memory: owns its bytes.
class Message {
 public:
  Message() = default;

  [[nodiscard]] std::span<const std::byte> bytes() const noexcept { return data_; }
  [[nodiscard]] const std::byte* data() const noexcept { return data_.data(); }
  [[nodiscard]] std::size_t size() const noexcept { return data_.size(); }
  [[nodiscard]] bool empty() const noexcept { return data_.empty(); }
  [[nodiscard]] std::string_view text() const noexcept {
    return {reinterpret_cast<const char*>(data_.data()), data_.size()};
  }
  [[nodiscard]] const MessageMeta& meta() const noexcept { return meta_; }
  [[nodiscard]] std::uint32_t tag() const noexcept { return meta_.tag; }
  [[nodiscard]] PeerId sender() const noexcept { return meta_.sender; }
  [[nodiscard]] std::uint64_t seq() const noexcept { return meta_.seq; }
  [[nodiscard]] std::uint64_t missed() const noexcept { return meta_.missed; }

  /// Decode as T (std::string, std::vector<Pod> or Pod). Throws TypeMismatch on wrong size.
  template <Readable T>
    requires(!std::same_as<T, Message>)
  [[nodiscard]] T as() const {
    return detail::decode<T>(bytes());
  }

 private:
  friend class Socket;
  friend struct detail::MessageBuilder;
  std::vector<std::byte> data_;
  MessageMeta meta_;
};

// ---------------------------------------------------------------------------------------------
// Zero-copy handles
// ---------------------------------------------------------------------------------------------

/// Zero-copy read: a message still sitting in shared memory. Releasing the view (or
/// destroying it) marks the message as read. Only one view per socket can be held at a time.
///
/// With OnFull::Block the bytes stay valid until release. With OnFull::DropOldest a fast
/// writer may overwrite them while you hold the view: check intact() after using the data.
class View {
 public:
  View() = default;
  View(View&& other) noexcept;
  View& operator=(View&& other) noexcept;
  View(const View&) = delete;
  View& operator=(const View&) = delete;
  ~View();

  [[nodiscard]] std::span<const std::byte> bytes() const noexcept { return {data_, size_}; }
  [[nodiscard]] const std::byte* data() const noexcept { return data_; }
  [[nodiscard]] std::size_t size() const noexcept { return size_; }
  [[nodiscard]] std::string_view text() const noexcept {
    return {reinterpret_cast<const char*>(data_), size_};
  }
  [[nodiscard]] const MessageMeta& meta() const noexcept { return meta_; }
  [[nodiscard]] std::uint32_t tag() const noexcept { return meta_.tag; }
  [[nodiscard]] PeerId sender() const noexcept { return meta_.sender; }
  [[nodiscard]] std::uint64_t seq() const noexcept { return meta_.seq; }
  [[nodiscard]] std::uint64_t missed() const noexcept { return meta_.missed; }

  /// The payload as one T, in place. Payloads are 32-byte aligned.
  template <Pod T>
  [[nodiscard]] const T& as() const {
    static_assert(alignof(T) <= 32, "payloads are 32-byte aligned");
    detail::check_size(size_, detail::size_rule_for<T>());
    return *std::launder(reinterpret_cast<const T*>(data_));
  }

  /// The payload as an array of T, in place.
  template <Pod T>
  [[nodiscard]] std::span<const T> as_span() const {
    static_assert(alignof(T) <= 32, "payloads are 32-byte aligned");
    detail::check_size(size_, detail::size_rule_for<std::vector<T>>());
    return {reinterpret_cast<const T*>(data_), size_ / sizeof(T)};
  }

  /// False if a DropOldest writer overwrote this message while the view was held.
  [[nodiscard]] bool intact() const;

  /// Mark the message as read. Called automatically by the destructor.
  void release() noexcept;

  [[nodiscard]] explicit operator bool() const noexcept { return impl_ != nullptr; }

 private:
  friend class detail::SocketImpl;
  std::shared_ptr<detail::SocketImpl> impl_;
  const std::byte* data_ = nullptr;
  std::size_t size_ = 0;
  MessageMeta meta_;
  std::uint64_t pos_ = 0;
  std::uint64_t next_pos_ = 0;
};

/// Zero-copy write: room for a message reserved directly in shared memory. Fill bytes()
/// (or as<T>()), then commit(). Destroying an uncommitted loan aborts it: nothing is sent.
///
/// A loan holds the channel's writer lock, so other writers wait until you commit: fill it
/// promptly, and commit or abort it on the thread that created it.
class Loan {
 public:
  Loan() = default;
  Loan(Loan&& other) noexcept;
  Loan& operator=(Loan&& other) noexcept;
  Loan(const Loan&) = delete;
  Loan& operator=(const Loan&) = delete;
  ~Loan();

  [[nodiscard]] std::span<std::byte> bytes() const noexcept { return {data_, size_}; }
  [[nodiscard]] std::byte* data() const noexcept { return data_; }
  [[nodiscard]] std::size_t size() const noexcept { return size_; }

  /// The loaned bytes as one T. The loan must be exactly sizeof(T) bytes.
  template <Pod T>
  [[nodiscard]] T& as() const {
    static_assert(alignof(T) <= 32, "payloads are 32-byte aligned");
    detail::check_size(size_, detail::size_rule_for<T>());
    return *std::launder(reinterpret_cast<T*>(data_));
  }

  /// The loaned bytes as an array of T.
  template <Pod T>
  [[nodiscard]] std::span<T> as_span() const {
    static_assert(alignof(T) <= 32, "payloads are 32-byte aligned");
    detail::check_size(size_, detail::size_rule_for<std::vector<T>>());
    return {reinterpret_cast<T*>(data_), size_ / sizeof(T)};
  }

  /// Publish all size() bytes.
  void commit();
  /// Publish only the first `used` bytes (used <= size()).
  void commit(std::size_t used);
  /// Give the room back without sending anything.
  void abort() noexcept;

  [[nodiscard]] explicit operator bool() const noexcept { return impl_ != nullptr; }

 private:
  friend class detail::SocketImpl;
  std::shared_ptr<detail::SocketImpl> impl_;
  std::byte* data_ = nullptr;
  std::size_t size_ = 0;
  std::uint32_t ring_ = 0;
  std::uint32_t tag_ = 0;
  std::uint32_t dest_generation_ = 0;
  std::uint64_t pos_ = 0;
  void* lock_ = nullptr;
  std::uint64_t owner_thread_ = 0;
};

// ---------------------------------------------------------------------------------------------
// Socket
// ---------------------------------------------------------------------------------------------

/// Timeouts are any std::chrono duration: 100ms, 2s, ...
using Duration = std::chrono::nanoseconds;

/// A connection to a named shared-memory channel. Create one with setup().
///
/// Threading: send()/send_to()/loan() may be called from several threads at once. Reads
/// (read, read_view, poll) are meant for one thread at a time. shutdown() may be called from
/// any thread and wakes up blocked calls, which then throw Closed.
///
/// Sockets do not survive fork(): the child must call setup() itself.
class Socket {
 public:
  /// An empty, closed socket.
  Socket() = default;
  /// Same as setup(name, role, options).
  Socket(std::string_view name, Role role, const Options& options = {});

  Socket(Socket&&) noexcept = default;
  Socket& operator=(Socket&& other) noexcept;
  Socket(const Socket&) = delete;
  Socket& operator=(const Socket&) = delete;
  /// Calls shutdown().
  ~Socket();

  // --- sending -------------------------------------------------------------------------------

  /// Send a value, waiting for room if the channel uses OnFull::Block.
  template <Sendable T>
  void send(const T& value, std::uint32_t tag = 0) {
    send_bytes_impl(nullptr, detail::to_bytes(value), tag, std::nullopt);
  }
  /// Send, waiting at most `timeout` for room. Returns false (nothing sent) on timeout.
  template <Sendable T>
  bool send(const T& value, Duration timeout, std::uint32_t tag = 0) {
    return send_bytes_impl(nullptr, detail::to_bytes(value), tag, timeout);
  }
  /// Send only if it can be done right now: returns false if the ring is full (Block) or
  /// another writer holds the channel at this moment.
  template <Sendable T>
  bool try_send(const T& value, std::uint32_t tag = 0) {
    return send_bytes_impl(nullptr, detail::to_bytes(value), tag, Duration::zero());
  }

  /// Server only: send to one client (usually message.sender()). Throws PeerLost if it left.
  template <Sendable T>
  void send_to(PeerId client, const T& value, std::uint32_t tag = 0) {
    send_bytes_impl(&client, detail::to_bytes(value), tag, std::nullopt);
  }
  template <Sendable T>
  bool send_to(PeerId client, const T& value, Duration timeout, std::uint32_t tag = 0) {
    return send_bytes_impl(&client, detail::to_bytes(value), tag, timeout);
  }
  template <Sendable T>
  bool try_send_to(PeerId client, const T& value, std::uint32_t tag = 0) {
    return send_bytes_impl(&client, detail::to_bytes(value), tag, Duration::zero());
  }

  /// Raw bytes, for bindings and generic code. timeout: std::nullopt = wait as needed,
  /// zero = do not wait. Returns false on timeout.
  bool send_bytes(std::span<const std::byte> bytes, std::uint32_t tag = 0,
                  std::optional<Duration> timeout = std::nullopt) {
    return send_bytes_impl(nullptr, bytes, tag, timeout);
  }
  bool send_bytes_to(PeerId client, std::span<const std::byte> bytes, std::uint32_t tag = 0,
                     std::optional<Duration> timeout = std::nullopt) {
    return send_bytes_impl(&client, bytes, tag, timeout);
  }

  // --- zero-copy sending ---------------------------------------------------------------------

  /// Reserve `bytes` in shared memory to fill in place (see Loan).
  Loan loan(std::size_t bytes, std::uint32_t tag = 0);
  std::optional<Loan> loan(std::size_t bytes, Duration timeout, std::uint32_t tag = 0);
  std::optional<Loan> try_loan(std::size_t bytes, std::uint32_t tag = 0);
  /// Server only: loan for a reply to one client.
  Loan loan_to(PeerId client, std::size_t bytes, std::uint32_t tag = 0);
  std::optional<Loan> loan_to(PeerId client, std::size_t bytes, Duration timeout,
                              std::uint32_t tag = 0);

  // --- reading -------------------------------------------------------------------------------

  /// Wait for the next message and return it as T (Message by default).
  /// Pair and Client sockets throw PeerLost once their peer is gone and nothing is left.
  template <Readable T = Message>
  T read() {
    return *read_as<T>(std::nullopt);
  }
  /// Wait at most `timeout`. Returns std::nullopt on timeout.
  template <Readable T = Message>
  std::optional<T> read(Duration timeout) {
    return read_as<T>(timeout);
  }
  /// Return a message only if one is already waiting.
  template <Readable T = Message>
  std::optional<T> try_read() {
    return read_as<T>(Duration::zero());
  }

  /// Low-level read for bindings: calls `sink(context, payload, meta)` while the payload is
  /// still in shared memory. With DropOldest the sink may be called again if the message was
  /// overwritten mid-copy (only the last call counts). A message that breaks `rule` is not
  /// consumed and TypeMismatch is thrown. Returns false on timeout.
  using ReadSink = void (*)(void* context, std::span<const std::byte> payload,
                            const MessageMeta& meta);
  bool read_raw(std::optional<Duration> timeout, ReadSink sink, void* context,
                const detail::SizeRule& rule = {});

  // --- zero-copy reading ---------------------------------------------------------------------

  /// Wait for the next message and return it in place (see View).
  View read_view();
  std::optional<View> read_view(Duration timeout);
  std::optional<View> try_read_view();

  // --- waiting without consuming -------------------------------------------------------------

  /// True when unread data is waiting (may be true spuriously). Never consumes anything and
  /// may be called from another thread than the reader, e.g. by an event loop.
  bool poll(Duration timeout = Duration::zero());
  /// True when a message of `bytes` would fit right now (may be true spuriously).
  bool poll_send(std::size_t bytes, Duration timeout = Duration::zero());
  /// Server only: poll_send() for a reply to one client.
  bool poll_send_to(PeerId client, std::size_t bytes, Duration timeout = Duration::zero());

  // --- callback listener ---------------------------------------------------------------------

  using MessageHandler = std::function<void(const Message&)>;
  using ErrorHandler = std::function<void(std::exception_ptr)>;

  /// Start a background thread that calls `on_message` for every message. Errors (PeerLost,
  /// exceptions thrown by on_message) go to `on_error`; the listener keeps running. Without
  /// `on_error`, PeerLost is ignored and any other error is printed and stops the listener.
  /// While listening, read() on this socket is a UsageError.
  void on_message(MessageHandler on_message, ErrorHandler on_error = {});
  /// Stop the listener thread and wait for it (unless called from inside the callback).
  void stop_listening();
  [[nodiscard]] bool listening() const noexcept;

  // --- lifetime ------------------------------------------------------------------------------

  /// Leave the channel: stop the listener, wake blocked calls (they throw Closed) and free
  /// this socket's place. The last socket to leave removes the channel. Safe to call twice.
  void shutdown() noexcept;
  [[nodiscard]] bool is_open() const noexcept;
  [[nodiscard]] explicit operator bool() const noexcept { return is_open(); }

  // --- information ---------------------------------------------------------------------------

  [[nodiscard]] const std::string& name() const;
  [[nodiscard]] Role role() const;
  [[nodiscard]] Pattern pattern() const;
  [[nodiscard]] PeerId id() const;
  [[nodiscard]] std::size_t capacity() const;
  [[nodiscard]] std::size_t max_message_size() const;
  [[nodiscard]] OnFull on_full() const;
  /// Everyone currently on the channel, including this socket.
  [[nodiscard]] std::vector<PeerInfo> peers() const;
  [[nodiscard]] Stats stats() const;

 private:
  bool send_bytes_impl(const PeerId* to, std::span<const std::byte> bytes, std::uint32_t tag,
                       std::optional<Duration> timeout);
  [[nodiscard]] detail::SocketImpl& impl() const;

  template <Readable T>
  std::optional<T> read_as(std::optional<Duration> timeout) {
    constexpr detail::SizeRule rule = detail::size_rule_for<T>();
    std::optional<T> out;
    ReadSink sink = [](void* context, std::span<const std::byte> payload, const MessageMeta& meta) {
      auto& slot = *static_cast<std::optional<T>*>(context);
      if constexpr (std::same_as<T, Message>) {
        Message m;
        m.data_.assign(payload.begin(), payload.end());
        m.meta_ = meta;
        slot = std::move(m);
      } else {
        (void)meta;
        slot = detail::decode<T>(payload);
      }
    };
    if (!read_raw(timeout, sink, &out, rule)) return std::nullopt;
    return out;
  }

  std::shared_ptr<detail::SocketImpl> impl_;
};

/// Connect to (or create) the channel `name` with the given role.
///
/// Names may contain letters, digits, '.', '_' and '-' (up to 200 characters); the channel
/// lives in /dev/shm/shmsock.<name>. The first socket creates it, the last one to leave
/// removes it, and a channel left behind by crashed processes is rebuilt automatically.
[[nodiscard]] Socket setup(std::string_view name, Role role, const Options& options = {});

// ---------------------------------------------------------------------------------------------
// Inspection and maintenance (used by the `shmsock` command-line tool)
// ---------------------------------------------------------------------------------------------

/// State of one ring buffer of a channel.
struct RingInfo {
  std::uint64_t head = 0;             ///< bytes ever written
  std::uint64_t tail = 0;             ///< oldest byte still kept
  std::uint64_t used = 0;             ///< bytes currently buffered (head - tail)
  std::uint64_t messages = 0;         ///< messages ever written
  std::uint64_t consumer_cursor = 0;  ///< read position of the single reader (not pub/sub)
};

/// Snapshot of a channel, read without joining it.
struct ChannelInfo {
  std::string name;
  std::string path;
  Pattern pattern = Pattern::Pair;
  OnFull on_full = OnFull::Block;
  std::size_t capacity = 0;
  std::uint32_t max_peers = 0;
  std::uint64_t file_bytes = 0;
  std::uint32_t permissions = 0;
  int creator_pid = 0;
  std::vector<PeerInfo> peers;
  std::vector<RingInfo> rings;
  /// No live participant: left behind by crashed processes, safe to remove.
  bool stale = false;
};

/// A message still buffered in a channel, copied without consuming it.
struct PeekedMessage {
  std::uint32_t ring = 0;  ///< pair: writer slot; server: 0 = requests, k = replies to client k
  Message message;
};

/// Names of all channels on this machine.
[[nodiscard]] std::vector<std::string> list_channels();
/// Snapshot of one channel, or std::nullopt if it does not exist.
[[nodiscard]] std::optional<ChannelInfo> channel_info(std::string_view name);
/// Copies of up to `max_messages` messages per ring, without consuming anything: the unread
/// ones for pair, queue and server channels, the newest ones for pub/sub.
[[nodiscard]] std::vector<PeekedMessage> peek_channel(std::string_view name,
                                                      std::size_t max_messages = 16);
/// Remove a channel's name now, even if sockets are still connected (they keep working
/// privately; new sockets get a fresh channel). Returns false if it did not exist.
bool remove_channel(std::string_view name);
/// Remove every channel whose participants all died. Returns how many were removed.
std::size_t remove_stale_channels();
/// Directory holding the shared-memory objects (/dev/shm).
[[nodiscard]] std::string_view shm_directory() noexcept;

}  // namespace shmsock
