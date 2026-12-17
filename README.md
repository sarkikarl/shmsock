# shmsock

Shared-memory sockets for Linux: send data between processes in about half a microsecond. Four lines of setup, in C++20 and Python, and both languages talk to each other.

```cpp
auto pub = shmsock::setup("telemetry", shmsock::Role::Publisher);
pub.send(Pose{1.0, 2.0, 3.0});                       // any plain struct, array or text
```
```python
sub = shmsock.setup("telemetry", "subscriber")
pose = sub.read(Pose)  # ctypes struct with the same layout
```

```text
$ shmsock info telemetry
channel      telemetry
file         /dev/shm/shmsock.telemetry (8.0 KiB, mode 600)
pattern      pub/sub
on full      DropOldest
capacity     4.0 KiB per ring (largest message 4064 bytes)
max peers    16
created by   pid 92973
state        ok

participants (3)
  ID         ROLE              PID ALIVE        SENT   RECEIVED   MISSED
  #0.1       Publisher       92973 yes          1000          0        0
  #1.2       Subscriber      92973 yes             0       1000        0
  #2.3       Subscriber      92973 yes             0         40      936

rings
  RING               MESSAGES     BUFFERED       UNREAD
  main                   1000      4.0 KiB            -
```
*A fast and a slow subscriber on a small DropOldest channel: the slow one was told it missed 936 messages.*

## Features

- **Simple API**: `setup(name, role)`, `send(...)`, `read(...)`, `shutdown()`, the same in C++ and Python.
- **Four patterns**, picked by the role: **pair** (1↔1), **pub/sub** (1→N), **server/client** (N↔1 request/reply with routed replies) and **queue** (N→1 work queue).
- **Any plain data**: structs, numbers, arrays, `std::vector`, text in C++; `bytes`, `str`, ctypes structs, numpy arrays, `struct.Struct` and anything with the buffer protocol in Python. Reads check sizes, so a wrong type raises `TypeMismatch` and the message is not lost.
- **Fast**: 0.5 µs one-way latency in C++ (25× faster than a Unix socket), 1.3 µs from Python, more than 3 M messages/s.
- **Zero-copy** for big data: fill a `Loan` directly in shared memory, read a `View` in place (works with numpy).
- **You choose what happens when a reader is slow**: `OnFull::Block` (never lose data) or `OnFull::DropOldest` (never wait; readers learn how many messages they `missed`).
- **Crash-safe**: robust locks, crashed peers detected within ~100 ms (`PeerLost`), channels left behind by dead processes rebuilt automatically. The last process to leave removes the channel.
- **Blocking, timeouts, non-blocking `try_*`, `poll`, a callback listener thread** and **asyncio** (`await sock.read_async()`, `async for message in sock`).
- **`shmsock` command-line tool** to list, inspect, peek into, listen to and send to channels.
- Tested with 95 C++ tests (also under ASan, UBSan and TSan) and 66 Python tests, including cross-process, crash and C++↔Python interop tests.

## Quick start

```bash
git clone https://github.com/sarkikarl/shmsock.git
cd shmsock

# C++: library, tests, examples, CLI and benchmark
# (needs a C++20 compiler: GCC 13+ or Clang 18+, CMake 3.21+, Ninja, GoogleTest)
cmake --preset system-release          # or `--preset release` to get GoogleTest from vcpkg
cmake --build --preset system-release
ctest --preset system-release

# Python: builds the extension and installs the `shmsock` package and CLI
python3 -m venv .venv && source .venv/bin/activate   # activate it in every new terminal
pip install .
```

Try it in two terminals (C++ and Python can be mixed in any combination):

```bash
./build/system-release/examples/cpp/pubsub_telemetry pub     # terminal 1
python examples/python/telemetry.py sub                       # terminal 2
```

## Usage

### C++

Add it to your CMake project:

```cmake
include(FetchContent)
FetchContent_Declare(shmsock
  GIT_REPOSITORY https://github.com/sarkikarl/shmsock.git
  GIT_TAG main)                       # or a release tag
FetchContent_MakeAvailable(shmsock)
target_link_libraries(your_app PRIVATE shmsock::shmsock)
```

Or install it (`cmake --install build/system-release --prefix /usr/local`) and use `find_package(shmsock REQUIRED)`.

```cpp
#include <shmsock/shmsock.hpp>

struct Pose { double x, y, z; std::uint32_t id; };      // plain data: no pointers

int main() {
  // The first socket creates the channel, the others join it. Either side may start first.
  auto pub = shmsock::setup("poses", shmsock::Role::Publisher);
  auto sub = shmsock::setup("poses", shmsock::Role::Subscriber);   // usually another process

  pub.send(Pose{1, 2, 3, 7});                // structs
  pub.send(std::vector<float>{1, 2, 3});     // contiguous ranges
  pub.send("hello", /*tag=*/42);             // text, with an optional user tag

  Pose p = sub.read<Pose>();                           // waits for the next message
  std::vector<float> v = sub.read<std::vector<float>>();
  shmsock::Message m = sub.read();                     // bytes + tag, sender, seq, missed
  std::optional<std::string> s = sub.read<std::string>(std::chrono::milliseconds(100));

  sub.shutdown();                            // optional: the destructor does it too
}
```

Request/reply (each reply goes only to the client that asked):

```cpp
auto server = shmsock::setup("echo", shmsock::Role::Server);
for (;;) {
  shmsock::Message request = server.read();
  server.send_to(request.sender(), request.text());
}
// elsewhere:
auto client = shmsock::setup("echo", shmsock::Role::Client);
client.send("ping");
std::string reply = client.read<std::string>();
```

Zero-copy, for frames, point clouds and other big data:

```cpp
shmsock::Loan loan = pub.loan(frame_bytes);       // room in shared memory
render_into(loan.data(), loan.size());            // write in place
loan.commit();                                    // publish

shmsock::View view = sub.read_view();             // the message, in place
process(view.data(), view.size());
view.release();                                   // or let it go out of scope
```

Background listener:

```cpp
sub.on_message([](const shmsock::Message& m) { handle(m); },
               [](std::exception_ptr e) { /* PeerLost, exceptions from handle(), ... */ });
```

### Python

```python
import ctypes
import numpy as np
import shmsock


class Pose(ctypes.Structure):  # same layout as the C++ struct
    _fields_ = [
        ("x", ctypes.c_double),
        ("y", ctypes.c_double),
        ("z", ctypes.c_double),
        ("id", ctypes.c_uint32),
    ]


with shmsock.setup("poses", "subscriber") as sub:  # roles: Role.SUBSCRIBER or a string
    pose = sub.read(Pose)  # a ctypes struct
    values = sub.read_array(np.float32)  # a numpy array (owns its memory)
    message = sub.read()  # Message: .data .text .tag .sender .seq .missed
    text = sub.read(str, timeout=0.1)  # None on timeout
    maybe = sub.try_read()  # None if nothing is waiting
```

`send()` accepts `str` (sent as UTF-8) and anything bytes-like: `bytes`, `bytearray`, `memoryview`, numpy arrays and scalars, ctypes objects, `array.array`. `read(kind)` accepts `bytes`, `bytearray`, `str`, ctypes types (simple ones like `c_double` return the plain value), `struct.Struct` (returns a tuple), numpy types and dtypes (one item). `read_array(dtype)` returns a numpy array, or a ctypes array for ctypes types. Blocking calls release the GIL and can be stopped with Ctrl+C.

```python
# request/reply
with shmsock.setup("echo", "server") as server:
    for request in server:  # iterates until shutdown
        server.send_to(request, request.text.upper())  # a Message works as the address

# zero-copy with numpy
with pub.loan(frame.nbytes) as loan:  # committed at the end of the block
    np.frombuffer(loan, np.uint8)[:] = frame.ravel()
with sub.read_view() as view:  # released at the end of the block
    image = np.frombuffer(view, np.uint8).reshape(480, 640)

# asyncio
message = await sub.read_async()
await pub.send_async(b"data")
async for message in sub:
    ...

# callback thread
sub.on_message(print, on_error=lambda e: print("error:", e), kind=Pose)
```

### Patterns and roles

| Pattern | Roles | Who reads what | Default on full |
|---|---|---|---|
| pair | `Pair` ×2 | each peer reads what the other sends | Block |
| pub/sub | `Publisher` ×N, `Subscriber` ×N | every subscriber gets every message sent after it joined | DropOldest |
| server | `Server` ×1, `Client` ×N | the server gets all requests; `send_to(client)` reaches one client | Block |
| queue | `QueueWriter` ×N, `QueueReader` ×1 | one reader gets everything, in order per writer | Block |

### Options

Pass them to `setup` (C++ `shmsock::Options`, Python keyword arguments). The first socket creates the channel with them; later sockets use the channel's settings, and a non-default value that differs raises `ConfigError`.

| Option | Default | Meaning |
|---|---|---|
| `capacity` | 1 MiB | bytes per ring buffer, rounded up to a power of two. Largest message = capacity − 32 bytes |
| `on_full` | per pattern (above) | `Block`: wait for room, never lose data. `DropOldest`: overwrite unread messages; readers see `missed` |
| `max_peers` | 16 (max 256) | pub/sub and queue: participants; server: clients |
| `permissions` | `0600` | file mode of the channel; use `0660`/`0666` to let other users connect |
| `spin` | 20 µs | how long a waiting call busy-polls before sleeping (lower latency vs. CPU use); per socket |

### Behaviour worth knowing

- **Errors** are exceptions deriving from `shmsock::Error` / `shmsock.Error`: `ConfigError`, `ChannelFull`, `UsageError`, `Closed`, `PeerLost`, `MessageTooLarge`, `TypeMismatch`, `SystemError` (Python: `SystemCallError`, an `OSError`). Messages say what to change.
- **PeerLost**: a `Pair` or `Client` reader gets every message its peer sent, then `PeerLost` once when the peer has left or crashed; after that it waits for a new peer. `send_to` a client that left raises `PeerLost`. Sending never needs the reader to be there: a message waits in the ring.
- **Timeouts**: every blocking call has a timeout variant (`read(100ms)`, `read(timeout=0.1)`) that returns empty/`None`/`false` instead of waiting forever. `try_*` never waits.
- **Threads**: sending is thread-safe; reads are for one thread at a time; `shutdown()` from any thread wakes blocked calls, which throw `Closed`.
- **fork()**: sockets don't survive it; the child calls `setup()` itself.
- **Types**: only plain data crosses process boundaries. Pointers (including `std::string` or `std::vector` *inside* a struct) are meaningless in another process. In C++, `char` arrays and `const char*` are C strings; send binary buffers as `std::byte`/`std::uint8_t` or containers.

### Command-line tool

```text
shmsock list                         list channels on this machine
shmsock info <name>                  settings, participants and ring usage
shmsock peek <name> [-n N]           show buffered messages without consuming them
shmsock listen <name> [--role R]     join and print messages as they arrive
shmsock send <name> [--tag N] [--hex HEX | --file PATH | TEXT...] [--reply SEC]
shmsock rm <name>...                 remove channel names
shmsock clean                        remove channels whose processes all died
```

It is built as `build/<preset>/tools/shmsock` and installed by `pip install` (also `python -m shmsock`).

### Examples

| Example | C++ (`examples/cpp`) | Python (`examples/python`) |
|---|---|---|
| Chat between two terminals (pair, listener) | `pair_chat` | `chat.py` |
| Telemetry struct at 50 Hz (pub/sub) | `pubsub_telemetry` | `telemetry.py` |
| Upper-case echo server (server/client) | `server_echo` | `echo.py` |
| Many producers, one consumer (queue) | `queue_workers` | `async_jobs.py` (asyncio) |
| 1080p frames at 60 fps, zero-copy | `zero_copy_frames` | `frames.py` (numpy) |

The C++ and Python versions use the same channels and message layouts, so you can mix them freely.

### Performance

`bench/shmsock_bench` (C++) and `bench/python_bench.py`, measured on 2× Xeon E5-2699 v4, Linux 7.0, GCC 15.2, unpinned processes:

| one-way latency | shmsock p50 | p99 | Unix socket p50 | p99 |
|---|---|---|---|---|
| 8 B, C++ | 0.50 µs | 0.85 µs | 12.3 µs | 15.9 µs |
| 1 KiB, C++ | 0.71 µs | 1.31 µs | 12.9 µs | 18.2 µs |
| 8 B, Python ↔ Python | 1.28 µs | 2.82 µs | | |

| throughput, C++ | copying send/read | zero-copy loan/view |
|---|---|---|
| 64 B | 3.5 M msgs/s | 3.2 M msgs/s |
| 4 KiB | 6.4 GB/s | 6.8 GB/s |
| 1 MiB | 6.3 GB/s | 11.0 GB/s |

The writer writes and the reader reads every byte in both columns, as real code would. Python reaches about 0.9 M messages/s.

## How it works

```text
 process A                       /dev/shm/shmsock.<name>                       process B
┌──────────┐   send()   ┌──────────────────────────────────────────┐   read()   ┌──────────┐
│  Socket  │ ─────────► │ header │ participants │ ring controls │ rings │ ─────────► │  Socket  │
└──────────┘            └──────────────────────────────────────────┘            └──────────┘
                     mapped into every process; data never goes through the kernel
```

- A channel is one file in `/dev/shm`, created fully initialised and then published atomically (`O_TMPFILE` + `linkat`), so a joiner never sees half a channel.
- Each ring buffer is **mapped twice back to back**, so every message is contiguous even when it wraps, which is what makes zero-copy views possible.
- Writers take a **robust process-shared mutex** (a crashed writer can't deadlock the channel) and publish by advancing `head`; a half-written message is never visible.
- Readers keep their own cursor. In `DropOldest` mode the writer moves `tail` *before* overwriting and readers check it *after* copying (a seqlock), so overwritten data is detected, never returned.
- Waiting uses **futexes** on the shared memory, after a short spin, and only when somebody waits does a writer pay for a wake-up.
- Every participant has a slot with its pid, process start time and a generation number. Dead processes are found with `kill(pid, 0)` + `/proc` and evicted; generations keep a reply for an old client from reaching a new client in the same slot.
- Python is a thin [nanobind](https://github.com/wjakob/nanobind) layer: blocking calls release the GIL, zero-copy handles implement the buffer protocol and keep the mapping alive.

The details, with memory orderings, are in [docs/design.md](docs/design.md).

**Limits**: Linux only, 64-bit; all processes on one machine, in one PID namespace (for crash detection), with the same struct layouts; one reader per pair side, queue and server.

## Development

```bash
# C++: debug + tests, sanitizers, benchmark
cmake --preset system && cmake --build --preset system && ctest --preset system
cmake --preset system-asan && cmake --build --preset system-asan && ctest --preset system-asan
cmake --preset system-tsan && cmake --build --preset system-tsan && ctest --preset system-tsan
./build/system-release/bench/shmsock_bench --quick
# (the presets without "system-" get GoogleTest from vcpkg: export VCPKG_ROOT first)

# Python: editable install, tests, linters
pip install -e ".[dev]"
pytest
ruff format . && ruff check . && mypy

# C++ formatting and static analysis
clang-format -i $(git ls-files '*.cpp' '*.hpp')
run-clang-tidy -p build/system
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for conventions and [CHANGELOG.md](CHANGELOG.md) for releases.

## License

MIT © sarkikarl — https://github.com/sarkikarl
