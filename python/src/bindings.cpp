// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// shmsock._core: the C++ library exposed to Python with nanobind.
//
// This layer keeps to what needs C++: moving bytes, waiting without the GIL, zero-copy
// buffers and exceptions. The friendly API (decoding into ctypes / numpy, asyncio, the
// listener thread) is plain Python in shmsock/_socket.py.
#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstring>
#include <optional>
#include <regex>
#include <string>
#include <utility>

#include <nanobind/nanobind.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/string_view.h>
#include <nanobind/stl/vector.h>

#include "shmsock/shmsock.hpp"

namespace nb = nanobind;
using namespace nb::literals;

namespace {

using shmsock::Duration;
using shmsock::Loan;
using shmsock::MessageMeta;
using shmsock::OnFull;
using shmsock::Pattern;
using shmsock::PeerId;
using shmsock::Role;
using shmsock::Socket;
using shmsock::View;
using Clock = std::chrono::steady_clock;

// --- waiting -------------------------------------------------------------------------------

/// Blocking calls wait in slices this long with the GIL released, then check for Ctrl+C.
constexpr std::chrono::milliseconds kSlice{50};

/// A Python timeout in seconds (None = no limit) as a deadline.
class Timeout {
 public:
  explicit Timeout(std::optional<double> seconds) {
    if (!seconds) return;
    if (std::isnan(*seconds)) throw nb::value_error("timeout must be a number of seconds or None");
    const double s = std::max(0.0, *seconds);
    if (s > 1e9) return;  // decades: same as no limit
    until_ = Clock::now() +
             std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(s));
  }

  [[nodiscard]] bool expired() const { return until_ && Clock::now() >= *until_; }

  [[nodiscard]] Duration slice() const {
    if (!until_) return kSlice;
    const auto left = *until_ - Clock::now();
    if (left <= Clock::duration::zero()) return Duration::zero();
    return std::min<Duration>(kSlice, left);
  }

 private:
  std::optional<Clock::time_point> until_;
};

void check_signals() {
  if (PyErr_CheckSignals() != 0) throw nb::python_error();
}

/// Call `attempt(slice)` with the GIL released until it returns something truthy or the
/// timeout expires. Between slices, pending signals run (Ctrl+C raises KeyboardInterrupt).
template <class F>
auto blocking(const Timeout& timeout, F&& attempt) {
  for (;;) {
    decltype(attempt(Duration{})) result{};
    {
      nb::gil_scoped_release release;
      result = attempt(timeout.slice());
    }
    if (result || timeout.expired()) return result;
    check_signals();
  }
}

// --- data in -------------------------------------------------------------------------------

/// The bytes of a Python object passed to send(): str (as UTF-8) or anything with the buffer
/// protocol (bytes, bytearray, memoryview, array.array, numpy arrays, ctypes objects, ...).
/// Holding the buffer keeps the memory valid and stops it from being resized, so the bytes
/// can be used with the GIL released.
class InBuffer {
 public:
  explicit InBuffer(nb::handle obj) {
    if (PyUnicode_Check(obj.ptr())) {
      Py_ssize_t size = 0;
      const char* text = PyUnicode_AsUTF8AndSize(obj.ptr(), &size);
      if (text == nullptr) throw nb::python_error();
      bytes_ = {reinterpret_cast<const std::byte*>(text), static_cast<std::size_t>(size)};
      return;
    }
    if (PyObject_CheckBuffer(obj.ptr()) == 0) {
      throw nb::type_error(
          ("shmsock: cannot send objects of type '" + std::string(Py_TYPE(obj.ptr())->tp_name) +
           "'. Send bytes-like data (bytes, bytearray, memoryview, array.array, a numpy array, a "
           "ctypes object) or str. Numbers need a fixed size: ctypes.c_double(x), "
           "numpy.int64(x) or struct.pack(...).")
              .c_str());
    }
    if (PyObject_GetBuffer(obj.ptr(), &view_, PyBUF_C_CONTIGUOUS) != 0) {
      nb::python_error cause;
      nb::raise_from(cause, PyExc_ValueError,
                     "shmsock: send() needs data that is contiguous in memory (C order); "
                     "numpy.ascontiguousarray(x) makes a contiguous copy");
    }
    held_ = true;
    bytes_ = {static_cast<const std::byte*>(view_.buf), static_cast<std::size_t>(view_.len)};
  }
  InBuffer(const InBuffer&) = delete;
  InBuffer& operator=(const InBuffer&) = delete;
  ~InBuffer() {
    if (held_) PyBuffer_Release(&view_);
  }

  [[nodiscard]] std::span<const std::byte> bytes() const noexcept { return bytes_; }

 private:
  Py_buffer view_{};
  bool held_ = false;
  std::span<const std::byte> bytes_;
};

// --- data out ------------------------------------------------------------------------------

/// Receives a message from Socket::read_raw() straight into a new bytes / bytearray object.
struct ReadResult {
  bool writable = false;  ///< bytearray (for numpy / ctypes.from_buffer) instead of bytes
  nb::object payload;
  MessageMeta meta;
};

void read_sink(void* context, std::span<const std::byte> payload, const MessageMeta& meta) {
  auto& result = *static_cast<ReadResult*>(context);
  const auto size = static_cast<Py_ssize_t>(payload.size());
  PyObject* object = result.writable ? PyByteArray_FromStringAndSize(nullptr, size)
                                     : PyBytes_FromStringAndSize(nullptr, size);
  if (object == nullptr) throw nb::python_error();
  char* out = result.writable ? PyByteArray_AS_STRING(object) : PyBytes_AS_STRING(object);
  if (size != 0) std::memcpy(out, payload.data(), payload.size());
  result.payload = nb::steal(object);  // replaces a copy torn by a DropOldest writer
  result.meta = meta;
}

nb::tuple message_tuple(const nb::object& payload, const MessageMeta& meta) {
  return nb::make_tuple(payload, meta.tag, meta.sender, meta.seq, meta.missed);
}

// --- zero-copy objects ---------------------------------------------------------------------

/// shmsock.View: a message still in shared memory, exposed through the buffer protocol
/// (read-only). `owner` is the Socket object: it keeps the mapping alive as long as any
/// memoryview or numpy array made from this view exists.
struct PyView {
  View view;
  nb::object owner;
};

/// shmsock.Loan: room reserved in shared memory, exposed through the buffer protocol
/// (writable). See PyView for `owner`.
struct PyLoan {
  Loan loan;
  nb::object owner;
};

int view_getbuffer(PyObject* exporter, Py_buffer* buffer, int flags) {
  auto* self = nb::inst_ptr<PyView>(exporter);
  if (!self->view) {
    buffer->obj = nullptr;
    PyErr_SetString(PyExc_BufferError, "shmsock: this View was already released");
    return -1;
  }
  return PyBuffer_FillInfo(buffer, exporter, const_cast<std::byte*>(self->view.data()),
                           static_cast<Py_ssize_t>(self->view.size()), /*readonly=*/1, flags);
}

int loan_getbuffer(PyObject* exporter, Py_buffer* buffer, int flags) {
  auto* self = nb::inst_ptr<PyLoan>(exporter);
  if (!self->loan) {
    buffer->obj = nullptr;
    PyErr_SetString(PyExc_BufferError, "shmsock: this Loan was already committed or aborted");
    return -1;
  }
  return PyBuffer_FillInfo(buffer, exporter, self->loan.data(),
                           static_cast<Py_ssize_t>(self->loan.size()), /*readonly=*/0, flags);
}

PyType_Slot view_slots[] = {{Py_bf_getbuffer, reinterpret_cast<void*>(view_getbuffer)},
                            {0, nullptr}};
PyType_Slot loan_slots[] = {{Py_bf_getbuffer, reinterpret_cast<void*>(loan_getbuffer)},
                            {0, nullptr}};

// --- exceptions ----------------------------------------------------------------------------

struct Exceptions {
  PyObject* error = nullptr;
  PyObject* config = nullptr;
  PyObject* full = nullptr;
  PyObject* usage = nullptr;
  PyObject* closed = nullptr;
  PyObject* peer_lost = nullptr;
  PyObject* too_large = nullptr;
  PyObject* type_mismatch = nullptr;
  PyObject* system = nullptr;
};
Exceptions g_exceptions;  // created once at import, alive for the life of the interpreter

PyObject* new_exception(nb::module_& m, const char* name, const char* doc,
                        std::initializer_list<PyObject*> bases) {
  PyObject* tuple = PyTuple_New(static_cast<Py_ssize_t>(bases.size()));
  if (tuple == nullptr) throw nb::python_error();
  Py_ssize_t i = 0;
  for (PyObject* base : bases) {
    Py_INCREF(base);
    PyTuple_SET_ITEM(tuple, i++, base);
  }
  const std::string qualified = std::string("shmsock.") + name;
  PyObject* type = PyErr_NewExceptionWithDoc(qualified.c_str(), doc, tuple, nullptr);
  Py_DECREF(tuple);
  if (type == nullptr) throw nb::python_error();
  m.attr(name) = nb::handle(type);
  return type;
}

std::string upper_snake(const std::string& camel) {
  std::string out;
  for (std::size_t i = 0; i < camel.size(); ++i) {
    const char c = camel[i];
    if (i > 0 && std::isupper(static_cast<unsigned char>(c)) != 0) out += '_';
    out += static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return out;
}

/// C++ spellings in error messages, rewritten the way Python users write them.
std::string pythonize(std::string text) {
  static const std::regex enum_value(R"((Role|OnFull|Pattern)::([A-Za-z]+))");
  std::string out;
  auto last = text.cbegin();
  for (std::sregex_iterator it(text.begin(), text.end(), enum_value), end; it != end; ++it) {
    out.append(last, (*it)[0].first);
    out += (*it)[1].str() + "." + upper_snake((*it)[2].str());
    last = (*it)[0].second;
  }
  out.append(last, text.cend());
  static const std::pair<const char*, const char*> kRewrites[] = {
      {"read it as shmsock::Message", "read it with read() and no kind"},
      {"Options::", ""},
      {"shmsock::", "shmsock."},
      {"Message::sender()", "Message.sender"},
      {"message.sender()", "message.sender"},
      {"read<T>()", "read(kind)"},
  };
  for (const auto& [from, to] : kRewrites) {
    for (std::size_t pos = 0; (pos = out.find(from, pos)) != std::string::npos;) {
      out.replace(pos, std::strlen(from), to);
      pos += std::strlen(to);
    }
  }
  return out;
}

void raise(PyObject* type, const std::exception& e) {
  PyErr_SetString(type, pythonize(e.what()).c_str());
}

void translate_exception(const std::exception_ptr& p, void* /*payload*/) {
  const Exceptions& x = g_exceptions;
  try {
    std::rethrow_exception(p);
  } catch (const shmsock::SystemError& e) {
    nb::object args = nb::make_tuple(e.code().value(), pythonize(e.what()));
    PyErr_SetObject(x.system, args.ptr());
  } catch (const shmsock::ConfigError& e) {
    raise(x.config, e);
  } catch (const shmsock::ChannelFull& e) {
    raise(x.full, e);
  } catch (const shmsock::UsageError& e) {
    raise(x.usage, e);
  } catch (const shmsock::Closed& e) {
    raise(x.closed, e);
  } catch (const shmsock::PeerLost& e) {
    raise(x.peer_lost, e);
  } catch (const shmsock::MessageTooLarge& e) {
    raise(x.too_large, e);
  } catch (const shmsock::TypeMismatch& e) {
    raise(x.type_mismatch, e);
  } catch (const shmsock::Error& e) {
    raise(x.error, e);
  }
}

void register_exceptions(nb::module_& m) {
  Exceptions& x = g_exceptions;
  x.error = new_exception(m, "Error", "Base class of every shmsock error.", {PyExc_Exception});
  x.config = new_exception(
      m, "ConfigError",
      "Invalid channel name or options, or options that conflict with the existing channel.",
      {x.error, PyExc_ValueError});
  x.full = new_exception(m, "ChannelFull",
                         "The channel has no room for this role (pair taken, server or queue "
                         "reader already running, max_peers reached).",
                         {x.error});
  x.usage = new_exception(m, "UsageError",
                          "The call does not fit the socket's role or state (e.g. read() on a "
                          "Publisher, or a second read while a View is held).",
                          {x.error});
  x.closed = new_exception(m, "Closed", "The socket has been shut down.", {x.error});
  x.peer_lost = new_exception(
      m, "PeerLost",
      "The other end went away: the pair peer or the client's server left or crashed, or "
      "send_to() targeted a client that is gone. Earlier messages are delivered first.",
      {x.error, PyExc_ConnectionError});
  x.too_large = new_exception(m, "MessageTooLarge",
                              "The message can never fit the channel's ring buffer; create the "
                              "channel with a larger capacity.",
                              {x.error, PyExc_ValueError});
  x.type_mismatch = new_exception(
      m, "TypeMismatch",
      "read(kind) got a message whose size does not fit kind. The message is not consumed.",
      {x.error, PyExc_ValueError});
  x.system = new_exception(m, "SystemCallError", "An operating-system call failed (errno is set).",
                           {x.error, PyExc_OSError});
  nb::register_exception_translator(translate_exception);
}

// --- Socket helpers ------------------------------------------------------------------------

Socket& socket_of(nb::pointer_and_handle<Socket> self) {
  return *self.p;
}

std::string repr_peer(const PeerId& id) {
  return "PeerId(slot=" + std::to_string(id.slot) +
         ", generation=" + std::to_string(id.generation) + ")";
}

}  // namespace

NB_MODULE(_core, m) {
  m.doc() = "shmsock C++ core. Use the `shmsock` package instead of importing this directly.";
  m.attr("__version__") = shmsock::kVersion;
  register_exceptions(m);

  // --- enums and small value types ---------------------------------------------------------

  nb::enum_<Role>(m, "Role", "What a socket does on its channel. The role decides the pattern.")
      .value("PAIR", Role::Pair, "One of exactly two peers; both send and read.")
      .value("PUBLISHER", Role::Publisher, "Sends to every subscriber.")
      .value("SUBSCRIBER", Role::Subscriber, "Receives everything published after it joined.")
      .value("SERVER", Role::Server, "Reads requests from every client, answers with send_to().")
      .value("CLIENT", Role::Client, "Sends requests to the server and reads its replies.")
      .value("QUEUE_WRITER", Role::QueueWriter, "One of many writers feeding one queue reader.")
      .value("QUEUE_READER", Role::QueueReader, "The single reader of a queue.");

  nb::enum_<Pattern>(m, "Pattern", "The shape of a channel.")
      .value("PAIR", Pattern::Pair)
      .value("PUB_SUB", Pattern::PubSub)
      .value("SERVER", Pattern::Server)
      .value("QUEUE", Pattern::Queue);

  nb::enum_<OnFull>(m, "OnFull", "What a sender does when the ring buffer is full.")
      .value("BLOCK", OnFull::Block, "Wait for room. Nothing is ever lost.")
      .value("DROP_OLDEST", OnFull::DropOldest,
             "Never wait: overwrite the oldest unread messages (readers see Message.missed).");

  m.def("pattern_of", &shmsock::pattern_of, "role"_a, "The pattern a role belongs to.");

  nb::class_<PeerId>(m, "PeerId", "Identifies one participant of a channel over time.")
      .def(
          "__init__",
          [](PeerId* self, std::uint32_t slot, std::uint32_t generation) {
            new (self) PeerId{slot, generation};
          },
          "slot"_a = 0, "generation"_a = 0)
      .def_ro("slot", &PeerId::slot)
      .def_ro("generation", &PeerId::generation, "0 means 'no peer'.")
      .def_prop_ro("value", &PeerId::value, "Both fields packed into one int.")
      .def_prop_ro("valid", &PeerId::valid)
      .def_static("from_value", &PeerId::from_value, "value"_a)
      .def(
          "__eq__", [](const PeerId& a, const PeerId& b) { return a == b; }, nb::is_operator())
      .def("__hash__", [](const PeerId& id) { return std::hash<std::uint64_t>{}(id.value()); })
      .def("__repr__", &repr_peer);

  nb::class_<shmsock::PeerInfo>(m, "PeerInfo", "One participant of a channel.")
      .def_ro("id", &shmsock::PeerInfo::id)
      .def_ro("role", &shmsock::PeerInfo::role)
      .def_ro("pid", &shmsock::PeerInfo::pid)
      .def_ro("alive", &shmsock::PeerInfo::alive)
      .def_ro("sent", &shmsock::PeerInfo::sent)
      .def_ro("received", &shmsock::PeerInfo::received)
      .def_ro("missed", &shmsock::PeerInfo::missed)
      .def("__repr__", [](const shmsock::PeerInfo& p) {
        return "PeerInfo(id=" + repr_peer(p.id) + ", role=Role." +
               upper_snake(std::string(shmsock::to_string(p.role))) +
               ", pid=" + std::to_string(p.pid) + ", alive=" + (p.alive ? "True" : "False") +
               ", sent=" + std::to_string(p.sent) + ", received=" + std::to_string(p.received) +
               ", missed=" + std::to_string(p.missed) + ")";
      });

  nb::class_<shmsock::Stats>(m, "Stats", "Counters of one socket since setup().")
      .def_ro("sent", &shmsock::Stats::sent)
      .def_ro("received", &shmsock::Stats::received)
      .def_ro("missed", &shmsock::Stats::missed)
      .def_ro("bytes_sent", &shmsock::Stats::bytes_sent)
      .def_ro("bytes_received", &shmsock::Stats::bytes_received)
      .def("__repr__", [](const shmsock::Stats& s) {
        return "Stats(sent=" + std::to_string(s.sent) + ", received=" + std::to_string(s.received) +
               ", missed=" + std::to_string(s.missed) +
               ", bytes_sent=" + std::to_string(s.bytes_sent) +
               ", bytes_received=" + std::to_string(s.bytes_received) + ")";
      });

  nb::class_<shmsock::RingInfo>(m, "RingInfo", "State of one ring buffer.")
      .def_ro("head", &shmsock::RingInfo::head)
      .def_ro("tail", &shmsock::RingInfo::tail)
      .def_ro("used", &shmsock::RingInfo::used)
      .def_ro("messages", &shmsock::RingInfo::messages)
      .def_ro("consumer_cursor", &shmsock::RingInfo::consumer_cursor);

  nb::class_<shmsock::ChannelInfo>(m, "ChannelInfo", "Snapshot of a channel.")
      .def_ro("name", &shmsock::ChannelInfo::name)
      .def_ro("path", &shmsock::ChannelInfo::path)
      .def_ro("pattern", &shmsock::ChannelInfo::pattern)
      .def_ro("on_full", &shmsock::ChannelInfo::on_full)
      .def_ro("capacity", &shmsock::ChannelInfo::capacity)
      .def_ro("max_peers", &shmsock::ChannelInfo::max_peers)
      .def_ro("file_bytes", &shmsock::ChannelInfo::file_bytes)
      .def_ro("permissions", &shmsock::ChannelInfo::permissions)
      .def_ro("creator_pid", &shmsock::ChannelInfo::creator_pid)
      .def_ro("peers", &shmsock::ChannelInfo::peers)
      .def_ro("rings", &shmsock::ChannelInfo::rings)
      .def_ro("stale", &shmsock::ChannelInfo::stale)
      .def("__repr__", [](const shmsock::ChannelInfo& c) {
        return "ChannelInfo(name='" + c.name + "', pattern=Pattern." +
               upper_snake(std::string(shmsock::to_string(c.pattern))) +
               ", capacity=" + std::to_string(c.capacity) +
               ", peers=" + std::to_string(c.peers.size()) +
               ", stale=" + (c.stale ? "True" : "False") + ")";
      });

  // --- zero-copy handles -------------------------------------------------------------------

  nb::class_<PyView>(m, "View", nb::type_slots(view_slots),
                     "A message still in shared memory (read-only buffer protocol: use "
                     "memoryview(view) or numpy.frombuffer(view, dtype)). Releasing it marks the "
                     "message as read. Don't use buffers made from it after release().")
      .def_prop_ro("nbytes", [](const PyView& v) { return v.view.size(); })
      .def("__len__", [](const PyView& v) { return v.view.size(); })
      .def_prop_ro("tag", [](const PyView& v) { return v.view.tag(); })
      .def_prop_ro("sender", [](const PyView& v) { return v.view.sender(); })
      .def_prop_ro("seq", [](const PyView& v) { return v.view.seq(); })
      .def_prop_ro("missed", [](const PyView& v) { return v.view.missed(); })
      .def_prop_ro("released", [](const PyView& v) { return !v.view; })
      .def(
          "intact", [](const PyView& v) { return v.view.intact(); },
          "False if a DropOldest writer overwrote the message while the view was held.")
      .def(
          "release", [](PyView& v) { v.view.release(); }, "Mark the message as read.")
      .def("__enter__", [](nb::handle self) { return nb::borrow(self); })
      .def(
          "__exit__", [](PyView& v, nb::handle, nb::handle, nb::handle) { v.view.release(); },
          nb::arg("exc_type").none(), nb::arg("exc").none(), nb::arg("tb").none())
      .def("__bytes__", [](const PyView& v) {
        if (!v.view) throw shmsock::UsageError("shmsock: this View was already released");
        return nb::bytes(v.view.data(), v.view.size());
      });

  nb::class_<PyLoan>(m, "Loan", nb::type_slots(loan_slots),
                     "Room reserved in shared memory (writable buffer protocol: fill "
                     "memoryview(loan) or numpy.frombuffer(loan, dtype)), then commit(). It holds "
                     "the channel's writer lock: commit or abort promptly, on the same thread.")
      .def_prop_ro("nbytes", [](const PyLoan& l) { return l.loan.size(); })
      .def("__len__", [](const PyLoan& l) { return l.loan.size(); })
      .def_prop_ro(
          "done", [](const PyLoan& l) { return !l.loan; }, "True once committed or aborted.")
      .def(
          "commit",
          [](PyLoan& l, std::optional<std::size_t> used) {
            if (used)
              l.loan.commit(*used);
            else
              l.loan.commit();
          },
          "used"_a = nb::none(), "Publish the first `used` bytes (default: all of them).")
      .def(
          "abort", [](PyLoan& l) { l.loan.abort(); }, "Give the room back; nothing is sent.")
      .def("__enter__", [](nb::handle self) { return nb::borrow(self); })
      .def(
          "__exit__",
          [](PyLoan& l, nb::handle exc_type, nb::handle, nb::handle) {
            if (!l.loan) return;
            if (exc_type.is_none())
              l.loan.commit();
            else
              l.loan.abort();
          },
          nb::arg("exc_type").none(), nb::arg("exc").none(), nb::arg("tb").none(),
          "Commit on success, abort if the block raised.");

  // --- Socket ------------------------------------------------------------------------------

  nb::class_<Socket>(m, "Socket", "Low-level socket. Use shmsock.Socket / shmsock.setup().")
      .def(
          "__init__",
          [](Socket* self, std::string_view name, Role role, std::size_t capacity,
             std::optional<OnFull> on_full, std::uint32_t max_peers, std::uint32_t permissions,
             double spin) {
            shmsock::Options options;
            options.capacity = capacity;
            options.on_full = on_full;
            options.max_peers = max_peers;
            options.permissions = permissions;
            if (!(spin >= 0.0)) throw nb::value_error("spin must be >= 0 seconds");
            options.spin = std::chrono::microseconds(static_cast<std::int64_t>(spin * 1e6));
            nb::gil_scoped_release release;
            new (self) Socket(name, role, options);
          },
          "name"_a, "role"_a, "capacity"_a = 0, "on_full"_a = nb::none(), "max_peers"_a = 0,
          "permissions"_a = 0600, "spin"_a = 20e-6)

      // sending
      .def(
          "send",
          [](Socket& s, nb::handle data, std::uint32_t tag, std::optional<double> timeout,
             std::optional<PeerId> to) {
            const InBuffer buffer(data);
            auto attempt = [&](Duration wait) {
              return to ? s.send_bytes_to(*to, buffer.bytes(), tag, wait)
                        : s.send_bytes(buffer.bytes(), tag, wait);
            };
            if (attempt(Duration::zero())) return true;  // fast path, no GIL round trip
            const Timeout t(timeout);
            if (t.expired()) return false;
            return blocking(t, attempt);
          },
          nb::arg("data").none(), "tag"_a = 0, "timeout"_a = nb::none(), "to"_a = nb::none())
      .def(
          "loan",
          [](nb::pointer_and_handle<Socket> self, std::size_t nbytes, std::uint32_t tag,
             std::optional<double> timeout, std::optional<PeerId> to) -> std::optional<PyLoan> {
            Socket& s = socket_of(self);
            auto attempt = [&](Duration wait) {
              return to ? s.loan_to(*to, nbytes, wait, tag) : s.loan(nbytes, wait, tag);
            };
            std::optional<Loan> loan = attempt(Duration::zero());
            if (!loan) {
              const Timeout t(timeout);
              if (!t.expired()) loan = blocking(t, attempt);
            }
            if (!loan) return std::nullopt;
            return PyLoan{std::move(*loan), nb::borrow(self.h)};
          },
          "nbytes"_a, "tag"_a = 0, "timeout"_a = nb::none(), "to"_a = nb::none())

      // reading
      .def(
          "read",
          [](Socket& s, std::optional<double> timeout, std::size_t unit, bool exact,
             const std::string& type_name, bool writable) -> nb::object {
            const shmsock::detail::SizeRule rule{unit == 0 ? 1 : unit, exact, type_name};
            ReadResult result;
            result.writable = writable;
            const Timeout t(timeout);
            for (;;) {
              if (s.read_raw(Duration::zero(), &read_sink, &result, rule)) {
                return message_tuple(result.payload, result.meta);
              }
              if (t.expired()) return nb::none();
              {
                nb::gil_scoped_release release;
                (void)s.poll(t.slice());
              }
              check_signals();
            }
          },
          "timeout"_a = nb::none(), "unit"_a = 1, "exact"_a = false, "type_name"_a = "bytes",
          "writable"_a = false,
          "Read one message as (payload, tag, sender, seq, missed), or None on timeout.")
      .def(
          "read_view",
          [](nb::pointer_and_handle<Socket> self,
             std::optional<double> timeout) -> std::optional<PyView> {
            Socket& s = socket_of(self);
            const Timeout t(timeout);
            for (;;) {
              if (auto view = s.try_read_view())
                return PyView{std::move(*view), nb::borrow(self.h)};
              if (t.expired()) return std::nullopt;
              {
                nb::gil_scoped_release release;
                (void)s.poll(t.slice());
              }
              check_signals();
            }
          },
          "timeout"_a = nb::none())
      .def(
          "poll",
          [](Socket& s, std::optional<double> timeout) {
            if (s.poll(Duration::zero())) return true;
            const Timeout t(timeout);
            if (t.expired()) return false;
            return blocking(t, [&](Duration wait) { return s.poll(wait); });
          },
          "timeout"_a = 0.0)
      .def(
          "poll_send",
          [](Socket& s, std::size_t nbytes, std::optional<double> timeout,
             std::optional<PeerId> to) {
            auto attempt = [&](Duration wait) {
              return to ? s.poll_send_to(*to, nbytes, wait) : s.poll_send(nbytes, wait);
            };
            if (attempt(Duration::zero())) return true;
            const Timeout t(timeout);
            if (t.expired()) return false;
            return blocking(t, attempt);
          },
          "nbytes"_a, "timeout"_a = 0.0, "to"_a = nb::none())

      // lifetime and information
      .def(
          "shutdown", [](Socket& s) { s.shutdown(); }, nb::call_guard<nb::gil_scoped_release>())
      .def_prop_ro("is_open", &Socket::is_open)
      .def_prop_ro("name", &Socket::name)
      .def_prop_ro("role", &Socket::role)
      .def_prop_ro("pattern", &Socket::pattern)
      .def_prop_ro("id", &Socket::id)
      .def_prop_ro("capacity", &Socket::capacity)
      .def_prop_ro("max_message_size", &Socket::max_message_size)
      .def_prop_ro("on_full", &Socket::on_full)
      .def("peers", &Socket::peers)
      .def("stats", &Socket::stats);

  // --- inspection --------------------------------------------------------------------------

  m.def("list_channels", &shmsock::list_channels, "Names of all channels on this machine.");
  m.def("channel_info", &shmsock::channel_info, "name"_a,
        "Snapshot of a channel without joining it, or None if it does not exist.");
  m.def(
      "peek_channel",
      [](std::string_view name, std::size_t max_messages) {
        nb::list out;
        for (const auto& peeked : shmsock::peek_channel(name, max_messages)) {
          const auto bytes = peeked.message.bytes();
          nb::object payload = nb::bytes(bytes.data(), bytes.size());
          out.append(nb::make_tuple(peeked.ring, message_tuple(payload, peeked.message.meta())));
        }
        return out;
      },
      "name"_a, "max_messages"_a = 16);
  m.def("remove_channel", &shmsock::remove_channel, "name"_a);
  m.def("remove_stale_channels", &shmsock::remove_stale_channels);
  m.def("shm_directory", [] { return std::string(shmsock::shm_directory()); });
}
