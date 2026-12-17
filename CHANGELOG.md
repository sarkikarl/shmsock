# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/) (0.x: the API may still change between minor
versions).

## [Unreleased]

## [0.1.0] - 2026-12-17

### Added

- C++20 library `shmsock` with `setup(name, role)`, `send`, `read`, `shutdown`.
- Four channel patterns: pair, pub/sub, server/client with routed replies, and queue.
- Sending and reading any plain data (structs, ranges, text), with size checks on read
  (`TypeMismatch` leaves the message unread).
- Per-channel full-buffer policy: `OnFull::Block` or `OnFull::DropOldest` with `missed` counts.
- Timeouts, `try_*` calls, `poll`, `poll_send`, and a callback listener thread.
- Zero-copy `Loan` (write in place) and `View` (read in place).
- Crash safety: robust locks, crashed-peer detection (`PeerLost`), automatic rebuild of
  channels left behind by dead processes, fork detection.
- Python package (`pip install .`) built with nanobind: ctypes, `struct`, numpy and
  buffer-protocol support, zero-copy with numpy, asyncio, a listener thread, Ctrl+C-friendly
  blocking calls, type hints.
- `shmsock` command-line tool: `list`, `info`, `peek`, `listen`, `send`, `rm`, `clean`.
- Examples in C++ and Python that interoperate, benchmarks, CI for GCC, Clang, sanitizers
  and Python 3.10–3.14.

[Unreleased]: https://github.com/sarkikarl/shmsock/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/sarkikarl/shmsock/releases/tag/v0.1.0
