// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
#pragma once

#include <stdexcept>
#include <string>
#include <system_error>

namespace shmsock {

/// Base class of every exception thrown by shmsock. Catch this to handle all of them.
class Error : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

/// Invalid channel name or options, or options that conflict with an existing channel
/// (for example joining a queue channel with a pub/sub role).
class ConfigError : public Error {
 public:
  using Error::Error;
};

/// The channel has no room for this role: a pair already has two peers, a server or queue
/// reader is already running, or max_peers participants are connected.
class ChannelFull : public Error {
 public:
  using Error::Error;
};

/// The call does not fit the socket's role or state, e.g. read() on a Publisher, a second
/// read while a zero-copy view is still held, or using a socket inherited through fork().
class UsageError : public Error {
 public:
  using Error::Error;
};

/// The socket has been shut down (possibly by another thread while this call was blocked).
class Closed : public Error {
 public:
  using Error::Error;
};

/// The other end of a connection went away: the Pair peer or the Client's server shut down
/// or crashed, or Server::send_to targeted a client that is gone. Messages the peer sent
/// before leaving are still delivered first; this is thrown once they are drained.
class PeerLost : public Error {
 public:
  using Error::Error;
};

/// The message is larger than the channel's ring buffer can ever hold.
/// Raise Options::capacity when creating the channel.
class MessageTooLarge : public Error {
 public:
  using Error::Error;
};

/// read<T>() got a message whose size does not match T. The message is NOT consumed:
/// read it as shmsock::Message to inspect or discard it.
class TypeMismatch : public Error {
 public:
  using Error::Error;
};

/// An operating-system call failed. code() holds the errno value.
class SystemError : public Error {
 public:
  SystemError(int errno_value, const std::string& what)
      : Error(what + ": " + std::generic_category().message(errno_value)),
        code_(errno_value, std::generic_category()) {}

  [[nodiscard]] const std::error_code& code() const noexcept { return code_; }

 private:
  std::error_code code_;
};

}  // namespace shmsock
