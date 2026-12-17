# shmsock design

This document explains how shmsock works inside: the memory layout, how messages move, how
waiting works, and how crashes are survived. It is for contributors and for anyone who wants
to trust the library with their data. The code that implements each part is named in
*italics*.

## Goals

1. **Simple to use**: `setup(name, role)`, `send`, `read`, `shutdown`; no broker process, no
   configuration files, no setup order between processes.
2. **Fast**: no system call on the data path when both sides are busy; one futex call when a
   side sleeps.
3. **Robust**: a process may crash at any instruction (including while holding a lock or
   halfway through writing a message) without corrupting the channel or blocking the others.
4. **Language-neutral**: the shared memory holds only fixed-width integers, atomics and
   process-shared mutexes, so any build of the C++ library and the Python bindings agree on it.

## The channel file

A channel named `orders` is the file `/dev/shm/shmsock.orders` (tmpfs: memory, not disk).
Every participant maps it with `MAP_SHARED`. *src/detail/layout.hpp* defines everything in it:

```text
offset 0               SegmentHeader     magic, layout version, pattern, capacity, policy,
                                          offsets, control mutex, generation counter
participants_offset    Participant[n]    one slot per possible socket
rings_offset           RingControl[m]    head, tail, writer mutex, futex words, cursors
header_bytes (page)    ring 0 data       `capacity` bytes, a power of two >= one page
                       ring 1 data ...
```

Slot and ring counts depend on the pattern:

| pattern | participants | rings |
|---|---|---|
| pair | 2 | 2: ring *i* is written by slot *i* and read by the other |
| pub/sub | max_peers | 1, written by publishers, read by every subscriber |
| queue | max_peers | 1, written by writers, read by the single reader |
| server | max_peers + 1 (slot 0 = server) | max_peers + 1: ring 0 holds requests, ring *k* holds replies to client slot *k* |

Hot fields sit on their own cache lines (`alignas(64)`): a ring's `head`/`tail`, the reader
futex word, the writer futex word and the consumer cursor are written by different processes
at different rates, and sharing lines between them would make every message bounce cache
lines between cores.

### Creating and joining (*src/detail/segment.cpp*)

Joining has to work whatever the timing: two processes may create the same channel at once,
or a channel may still exist after all its processes crashed.

1. Try to open the file. If it exists, map it, check magic, version and sizes, lock the
   control mutex, and check `unlinked` (set when the last participant left).
2. Remove dead participants (see *Crash detection*). If nobody is left alive, the channel is
   stale: mark it `unlinked`, remove the name, and start over. Its settings don't matter, so
   a new program with new options is never stuck with a crashed program's channel.
3. Check that role and options fit the channel (`ConfigError` explains any mismatch), then
   claim a free slot (`ChannelFull` if none) under the control mutex.
4. If the file does not exist, create it **without a name** (`O_TMPFILE`), reserve its memory
   with `fallocate` (so a full `/dev/shm` is an error now instead of a `SIGBUS` later),
   initialise every struct, claim the creator's slot, and only then give it its name with
   `linkat`. If another process named the channel first, `linkat` fails with `EEXIST`, the
   unnamed file disappears, and we join theirs. No process ever sees half a channel. On
   kernels or file systems without `O_TMPFILE`, a uniquely named temporary file and `link()`
   do the same job.

Leaving frees the slot under the control mutex. The last participant to leave marks the
channel `unlinked` and removes the name; processes still mapping it keep working on the
unnamed memory, and the kernel frees it when the last mapping goes.

## Ring buffers (*src/detail/ring.cpp*)

Positions are 64-bit byte counters that only grow (`head`, `tail`, cursors); the offset in
the ring is `position & (capacity - 1)`. At 10 GB/s they wrap after about 58 years.

Each record is a 32-byte `RecordHeader` (payload size, user tag, sequence number, sender id,
intended receiver generation) followed by the payload, padded to 32 bytes, so payloads are
32-byte aligned.

**Double mapping.** The ring's data is mapped twice, back to back, in one reserved address
range (*map_ring* in *src/detail/shm_file.cpp*). A record that runs past the end of the first
mapping continues in the second, which shows the same memory again from offset 0. Every
record is therefore contiguous in the address space, which is why `memcpy`, `View` and
`Loan` never deal with wrap-around.

### Writing

1. Lock the ring's **writer mutex**. It is process-shared and *robust*: if its owner dies,
   the next locker gets `EOWNERDEAD`, marks it consistent and goes on. Nothing the dead
   writer half-wrote is visible, because visibility only changes in step 4.
2. Find room. The record needs `[head, head + size)`, so everything before
   `head + size - capacity` must be free.
   - `OnFull::Block`: wait until every reader's cursor is past that point (see *Waiting*).
     The slowest cursor is cached per ring, so the scan over subscribers happens only when
     the ring looks full.
   - `OnFull::DropOldest`: never wait. Walk `tail` forward record by record until there is
     room (*evict_until*).
3. Copy header and payload to `head` (or let the user fill a `Loan` in place).
4. **Publish**: store the new `next_seq`, then `head` (seq_cst). Wake sleeping readers if
   any are registered.

### Reading

A reader owns a cursor: in shared memory for single-reader rings (`consumer_cursor`, so a
restarted queue reader carries on where the old one stopped) and in its participant slot for
subscribers. Reading is *peek* (header at the cursor, if `cursor < head`), copy or view the
payload, then advance the cursor and wake writers waiting for room.

### Overwrites while reading: a seqlock on `tail`

In `DropOldest` mode a writer may overwrite a record while a reader copies it. The writer
side of *evict_until* stores the new `tail`, then issues a release fence, then overwrites.
The reader copies the data, then issues an acquire fence, then checks `tail <= position`
(*intact*). If the check passes, no overwrite of that record had started when the reader
finished copying. If it fails, the copy is thrown away and the reader skips ahead to `tail`.
`Message::missed()` tells how many messages were lost (from the sequence numbers), and
`View::intact()` lets zero-copy readers run the same check after using the data in place.

If the reader is lapped (`cursor < tail`), it jumps to `tail`. A header that looks impossible
(size larger than the ring, or ending past `head`) after the intact check can only come from
a damaged file, and raises an error instead of reading out of bounds.

### Routing by generation

Pair and server rings carry a `dest_gen` in each record: the generation of the participant
it is meant for. If a client leaves and a new client gets the same slot (and ring), replies
addressed to the old client are skipped by the new one. Pair senders address "whoever is
there" (0) when no peer is connected, so a message can wait for a peer that starts later.

## Waiting (*src/detail/socket_impl.cpp*, *src/detail/sys.cpp*)

A blocked call first spins for `Options::spin` (20 µs by default), checking the condition
with `pause` instructions. Messages that follow each other quickly are caught without
sleeping, which is the difference between 0.5 µs and ~10 µs latency.

Then it sleeps on a **futex** in shared memory (non-private futexes work across processes):

```text
reader                                      writer (publish)
readers_waiting += 1          (seq_cst)     head = new_head            (seq_cst)
seen = data_seq                             if readers_waiting != 0:   (seq_cst)
if head == cursor:                              data_seq += 1
    futex_wait(data_seq, seen)                  futex_wake(data_seq)
readers_waiting -= 1
```

This is Dekker's pattern: with sequentially consistent operations on both sides, either the
writer sees the waiting reader and wakes it, or the reader sees the new `head` and does not
sleep. A writer that sees no sleeper skips the system call entirely, so busy channels make no
system calls at all. Writers waiting for room use the mirror image with `space_seq` and
`writers_waiting`. Non-blocking calls (`try_read`, `try_send`) never register as waiters, so
they never cost the other side a wake-up.

Sleeps last at most 100 ms (`kPollInterval`). After each one the caller checks whether its
socket was shut down, its deadline passed, or its peer died. `shutdown()` bumps every futex
word of the channel, so blocked calls see it right away.

## Crash detection

Each participant slot stores a state word (`generation << 32 | Free/Active`), the role, the
pid, and the process start time from `/proc/<pid>/stat`. A process is considered dead when
`kill(pid, 0)` fails, when `/proc` shows it as a zombie, or when its start time differs
(the pid was reused by another program). *evict_if_dead* frees a dead slot with one
compare-and-swap on the state word, so it can run without the control mutex and can never
free a slot that a new participant has claimed meanwhile (the generation would differ).

Dead participants are swept when someone joins or leaves, when a writer finds a subscriber
cursor holding it back, and every 100 ms while a pair or client socket waits for its peer.
That makes `PeerLost` show up within about 100 ms of a crash. Readers first get everything
the peer managed to publish. A crashed process's robust mutexes are released by the kernel,
and a dead subscriber's cursor stops holding writers back once its slot is freed. A queue or
server whose single reader died keeps the unread messages and the cursor for the next reader;
with `OnFull::Block`, writers wait for that reader rather than lose data.

Liveness uses pids, so all participants must share a PID namespace (containers that talk
through a shared `/dev/shm` need `--pid=host` or a shared PID namespace).

## Sockets in a process (*SocketImpl*)

- **Thread safety**: senders of one socket serialise on the ring's writer mutex; readers are
  single-threaded by contract (one cursor). Counters touched only under the writer lock, or
  only by the reading thread, use plain relaxed load + store instead of atomic
  read-modify-write, which is noticeably cheaper per message.
- **Shutdown** sets `closed_`, wakes the channel, stops the listener thread, waits until no
  call is inside the socket (a counter plus condition variable), and only then frees the
  slot. A call that started before shutdown therefore never touches a slot that someone
  else may already own.
- **Zero-copy handles** hold a `shared_ptr` to the socket internals, so the mapping outlives
  them. A `Loan` holds the writer mutex until commit/abort and records its thread, because a
  pthread mutex must be unlocked by its owner. Only one `View` per socket can be held, since
  releasing it advances the single cursor.
- **fork()**: an `atfork` handler counts forks. A socket notices it was inherited (the count
  changed) and refuses to work in the child, and the child's destructor leaves the parent's
  slot and listener thread alone.

## Python bindings (*python/src/bindings.cpp*, *python/shmsock/_socket.py*)

The extension module (nanobind) keeps to what needs C++:

- `send` takes any object with the buffer protocol (or `str`) and holds the buffer while
  sending, so it can release the GIL. Data must be C-contiguous.
- Every blocking call first tries without waiting while holding the GIL (the fast path),
  then waits in 50 ms slices with the GIL released, checking for signals between slices so
  Ctrl+C raises `KeyboardInterrupt`. Reads wait with `poll()` and take the message with the
  GIL held, which is what lets asyncio cancel a read without losing a message.
- `read` copies the payload straight into a new `bytes`/`bytearray` from inside the C++ read
  (one copy). The size rule is checked before anything is consumed, so `TypeMismatch` keeps
  the message.
- `Loan` and `View` implement the buffer protocol themselves and keep a reference to the
  socket, so a numpy array made from them keeps the mapping alive even after the socket is
  dropped. Using such an array after commit/release is still a logic error, as in C++.
- C++ exceptions become Python exceptions with Python spellings in their messages
  (`Role.PUBLISHER`, `capacity`), and `PeerLost` is also a `ConnectionError`, `ConfigError` a
  `ValueError`, `SystemCallError` an `OSError`.

The Python layer adds decoding (`ctypes`, `struct`, numpy), asyncio (waits run on a small
per-socket thread pool), the listener thread, iteration, and an `atexit` hook that leaves all
channels cleanly.

## Testing

- *tests/cpp*: GoogleTest, including forked processes that crash on purpose, stress tests with
  many threads, DropOldest overwrite races and pid-reuse logic. It runs clean under ASan,
  UBSan and TSan.
- *tests/python*: pytest, including other interpreters, numpy frame streaming, crashes,
  Ctrl+C, asyncio, and C++↔Python interop through the `shmsock` CLI.
- *bench/*: latency against a Unix domain socket, and throughput copying vs zero-copy.
