# SPDX-License-Identifier: MIT
"""Publish or print a telemetry struct at 50 Hz; talks to the C++ example as well.

    python examples/python/telemetry.py pub
    python examples/python/telemetry.py sub        (or ./build/examples/cpp/pubsub_telemetry sub)

The struct is described with ctypes, with the same layout as examples/cpp/telemetry.hpp, so
C++ and Python publishers and subscribers can be mixed freely.
"""

from __future__ import annotations

import contextlib
import ctypes
import math
import sys
import time

import shmsock

CHANNEL = "example-telemetry"


class Telemetry(ctypes.Structure):
    _fields_ = (
        ("timestamp_ns", ctypes.c_uint64),  # CLOCK_MONOTONIC, like std::chrono::steady_clock
        ("position", ctypes.c_double * 3),  # metres
        ("battery", ctypes.c_float),  # 0..1
        ("sequence", ctypes.c_uint32),
    )


def publish() -> None:
    with shmsock.setup(CHANNEL, "publisher") as pub:
        print(f"publishing on {CHANNEL!r} (Ctrl+C stops)")
        seq = 0
        while True:
            t = seq * 0.02
            position = (ctypes.c_double * 3)(math.cos(t), math.sin(t), 0.1 * t)
            battery = 1.0 - 0.0001 * (seq % 10000)
            pub.send(Telemetry(time.monotonic_ns(), position, battery, seq))
            seq += 1
            time.sleep(0.02)


def subscribe() -> None:
    with shmsock.setup(CHANNEL, "subscriber") as sub:
        print(f"subscribed to {CHANNEL!r} (Ctrl+C stops)")
        while True:
            message = sub.read()
            t = message.to(Telemetry)
            latency_us = (time.monotonic_ns() - t.timestamp_ns) / 1000
            x, y, z = t.position
            missed = " (missed some)" if message.missed else ""
            print(
                f"#{t.sequence:<6} pos=({x:+.3f}, {y:+.3f}, {z:+.3f}) "
                f"battery={100 * t.battery:.1f}% latency={latency_us:.1f} us{missed}"
            )


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode not in ("pub", "sub"):
        print(f"usage: {sys.argv[0]} pub|sub", file=sys.stderr)
        return 2
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl+C is how these stop
        publish() if mode == "pub" else subscribe()
    return 0


if __name__ == "__main__":
    sys.exit(main())
