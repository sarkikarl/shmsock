// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
#include <string>
#include <utility>

#include "detail/deadline.hpp"
#include "detail/socket_impl.hpp"
#include "shmsock/shmsock.hpp"

namespace shmsock {

using detail::Deadline;

// --- names -----------------------------------------------------------------------------------

std::string_view to_string(Role role) noexcept {
  switch (role) {
    case Role::Pair:
      return "Pair";
    case Role::Publisher:
      return "Publisher";
    case Role::Subscriber:
      return "Subscriber";
    case Role::Server:
      return "Server";
    case Role::Client:
      return "Client";
    case Role::QueueWriter:
      return "QueueWriter";
    case Role::QueueReader:
      return "QueueReader";
  }
  return "Unknown";
}

std::string_view to_string(Pattern pattern) noexcept {
  switch (pattern) {
    case Pattern::Pair:
      return "pair";
    case Pattern::PubSub:
      return "pub/sub";
    case Pattern::Server:
      return "server";
    case Pattern::Queue:
      return "queue";
  }
  return "unknown";
}

std::string_view to_string(OnFull policy) noexcept {
  switch (policy) {
    case OnFull::Block:
      return "Block";
    case OnFull::DropOldest:
      return "DropOldest";
  }
  return "Unknown";
}

Pattern pattern_of(Role role) noexcept {
  switch (role) {
    case Role::Pair:
      return Pattern::Pair;
    case Role::Publisher:
    case Role::Subscriber:
      return Pattern::PubSub;
    case Role::Server:
    case Role::Client:
      return Pattern::Server;
    case Role::QueueWriter:
    case Role::QueueReader:
      return Pattern::Queue;
  }
  return Pattern::Pair;
}

namespace detail {
void throw_type_mismatch(std::size_t size, const SizeRule& rule) {
  std::string what = "shmsock: the message is " + std::to_string(size) + " bytes, but " +
                     std::string(rule.type) + " needs ";
  what += rule.exact ? "exactly " + std::to_string(rule.unit) + " bytes"
                     : "a multiple of " + std::to_string(rule.unit) + " bytes";
  what += ". The message was not consumed: read it as shmsock::Message to inspect or skip it.";
  throw TypeMismatch(what);
}
}  // namespace detail

// --- Socket ----------------------------------------------------------------------------------

Socket::Socket(std::string_view name, Role role, const Options& options)
    : impl_(std::make_shared<detail::SocketImpl>(name, role, options)) {}

Socket setup(std::string_view name, Role role, const Options& options) {
  return Socket(name, role, options);
}

Socket& Socket::operator=(Socket&& other) noexcept {
  if (this != &other) {
    shutdown();
    impl_ = std::move(other.impl_);
  }
  return *this;
}

Socket::~Socket() {
  shutdown();
}

detail::SocketImpl& Socket::impl() const {
  if (!impl_) {
    throw UsageError(
        "shmsock: this Socket is empty (default-constructed or moved from); create one with "
        "shmsock::setup()");
  }
  return *impl_;
}

bool Socket::send_bytes_impl(const PeerId* to, std::span<const std::byte> bytes, std::uint32_t tag,
                             std::optional<Duration> timeout) {
  return impl().send(to, bytes, tag, Deadline::from(timeout));
}

Loan Socket::loan(std::size_t bytes, std::uint32_t tag) {
  return std::move(impl().loan(nullptr, bytes, tag, Deadline::never()).value());  // never empty
}
std::optional<Loan> Socket::loan(std::size_t bytes, Duration timeout, std::uint32_t tag) {
  return impl().loan(nullptr, bytes, tag, Deadline::after(timeout));
}
std::optional<Loan> Socket::try_loan(std::size_t bytes, std::uint32_t tag) {
  return impl().loan(nullptr, bytes, tag, Deadline::after(Duration::zero()));
}
Loan Socket::loan_to(PeerId client, std::size_t bytes, std::uint32_t tag) {
  return std::move(impl().loan(&client, bytes, tag, Deadline::never()).value());  // never empty
}
std::optional<Loan> Socket::loan_to(PeerId client, std::size_t bytes, Duration timeout,
                                    std::uint32_t tag) {
  return impl().loan(&client, bytes, tag, Deadline::after(timeout));
}

bool Socket::read_raw(std::optional<Duration> timeout, ReadSink sink, void* context,
                      const detail::SizeRule& rule) {
  return impl().read_raw(Deadline::from(timeout), rule, sink, context);
}

View Socket::read_view() {
  return std::move(impl().read_view(Deadline::never()).value());  // never empty
}
std::optional<View> Socket::read_view(Duration timeout) {
  return impl().read_view(Deadline::after(timeout));
}
std::optional<View> Socket::try_read_view() {
  return impl().read_view(Deadline::after(Duration::zero()));
}

bool Socket::poll(Duration timeout) {
  return impl().poll(Deadline::after(timeout));
}
bool Socket::poll_send(std::size_t bytes, Duration timeout) {
  return impl().poll_send(nullptr, bytes, Deadline::after(timeout));
}
bool Socket::poll_send_to(PeerId client, std::size_t bytes, Duration timeout) {
  return impl().poll_send(&client, bytes, Deadline::after(timeout));
}

void Socket::on_message(MessageHandler on_message, ErrorHandler on_error) {
  impl().start_listener(std::move(on_message), std::move(on_error));
}
void Socket::stop_listening() {
  if (impl_) impl_->stop_listener();
}
bool Socket::listening() const noexcept {
  return impl_ && impl_->listening();
}

void Socket::shutdown() noexcept {
  if (impl_) impl_->shutdown();
}
bool Socket::is_open() const noexcept {
  return impl_ && impl_->is_open();
}

const std::string& Socket::name() const {
  return impl().name();
}
Role Socket::role() const {
  return impl().role();
}
Pattern Socket::pattern() const {
  return impl().pattern();
}
PeerId Socket::id() const {
  return impl().id();
}
std::size_t Socket::capacity() const {
  return impl().capacity();
}
std::size_t Socket::max_message_size() const {
  return impl().max_message_size();
}
OnFull Socket::on_full() const {
  return impl().on_full();
}
std::vector<PeerInfo> Socket::peers() const {
  return impl().peers();
}
Stats Socket::stats() const {
  return impl().stats();
}

// --- View ------------------------------------------------------------------------------------

View::View(View&& other) noexcept
    : impl_(std::move(other.impl_)),
      data_(std::exchange(other.data_, nullptr)),
      size_(std::exchange(other.size_, 0)),
      meta_(other.meta_),
      pos_(other.pos_),
      next_pos_(other.next_pos_) {}

View& View::operator=(View&& other) noexcept {
  if (this != &other) {
    release();
    impl_ = std::move(other.impl_);
    data_ = std::exchange(other.data_, nullptr);
    size_ = std::exchange(other.size_, 0);
    meta_ = other.meta_;
    pos_ = other.pos_;
    next_pos_ = other.next_pos_;
  }
  return *this;
}

View::~View() {
  release();
}

bool View::intact() const {
  return impl_ && impl_->intact(*this);
}

void View::release() noexcept {
  if (!impl_) return;
  auto impl = std::move(impl_);  // keeps the socket alive until release() returns
  impl->release(*this);
  data_ = nullptr;
  size_ = 0;
}

// --- Loan ------------------------------------------------------------------------------------

Loan::Loan(Loan&& other) noexcept
    : impl_(std::move(other.impl_)),
      data_(std::exchange(other.data_, nullptr)),
      size_(std::exchange(other.size_, 0)),
      ring_(other.ring_),
      tag_(other.tag_),
      dest_generation_(other.dest_generation_),
      pos_(other.pos_),
      lock_(std::exchange(other.lock_, nullptr)),
      owner_thread_(other.owner_thread_) {}

Loan& Loan::operator=(Loan&& other) noexcept {
  if (this != &other) {
    abort();
    impl_ = std::move(other.impl_);
    data_ = std::exchange(other.data_, nullptr);
    size_ = std::exchange(other.size_, 0);
    ring_ = other.ring_;
    tag_ = other.tag_;
    dest_generation_ = other.dest_generation_;
    pos_ = other.pos_;
    lock_ = std::exchange(other.lock_, nullptr);
    owner_thread_ = other.owner_thread_;
  }
  return *this;
}

Loan::~Loan() {
  abort();
}

void Loan::commit() {
  commit(size_);
}

void Loan::commit(std::size_t used) {
  if (!impl_) throw UsageError("shmsock: this Loan was already committed or aborted");
  auto impl = impl_;          // keeps the socket alive until commit() returns
  impl->commit(*this, used);  // throws (and keeps the loan) if `used` is too big
  impl_.reset();
  data_ = nullptr;
  size_ = 0;
}

void Loan::abort() noexcept {
  if (!impl_) return;
  auto impl = std::move(impl_);
  if (lock_ != nullptr) impl->abort(*this);
  data_ = nullptr;
  size_ = 0;
}

}  // namespace shmsock
