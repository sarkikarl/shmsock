# SPDX-License-Identifier: MIT
"""Real processes: data between interpreters, crashes, Ctrl+C."""

from __future__ import annotations

import ctypes
import signal
import time

import numpy as np
import pytest

import shmsock

from .conftest import eventually, run_python, start_python


def test_numpy_frames_between_processes(channel: str) -> None:
    sub = shmsock.setup(channel, "subscriber", capacity=1 << 22)  # creates the channel
    result = run_python(
        """
        import sys, numpy as np, shmsock
        with shmsock.setup(sys.argv[1], "publisher") as pub:
            for i in range(10):
                pub.send(np.full((240, 320), i, dtype=np.uint8), tag=i)
        """,
        channel,
    )
    assert result.returncode == 0, result.stderr
    for i in range(10):
        message = sub.read(timeout=5)
        assert message is not None
        assert message.tag == i
        frame = message.to_array(np.uint8).reshape(240, 320)
        assert (frame == i).all()


def test_queue_writers_in_many_processes(channel: str) -> None:
    reader = shmsock.setup(channel, "queue-reader")
    writers = [
        start_python(
            """
            import sys, ctypes, shmsock
            with shmsock.setup(sys.argv[1], "queue-writer") as q:
                base = int(sys.argv[2])
                for i in range(1000):
                    q.send(ctypes.c_uint32(base + i))
            """,
            channel,
            str(k * 10_000),
        )
        for k in range(4)
    ]
    values = sorted(reader.read(ctypes.c_uint32, timeout=10) for _ in range(4000))
    for w in writers:
        with w:
            _, err = w.communicate(timeout=30)
            assert w.returncode == 0, err
    assert values == sorted(k * 10_000 + i for k in range(4) for i in range(1000))


def test_crashed_peer_is_detected_after_its_last_message(channel: str) -> None:
    me = shmsock.setup(channel, "pair")
    result = run_python(
        """
        import os, sys, shmsock
        peer = shmsock.setup(sys.argv[1], "pair")
        peer.send(b"about to crash")
        os._exit(1)   # no shutdown, no cleanup: like a segfault
        """,
        channel,
    )
    assert result.returncode == 1
    assert me.read(bytes, timeout=5) == b"about to crash"
    with pytest.raises(shmsock.PeerLost):
        me.read(timeout=5)


def test_channel_left_by_crashed_processes_is_rebuilt(channel: str) -> None:
    result = run_python(
        """
        import os, sys, shmsock
        pub = shmsock.setup(sys.argv[1], "publisher", capacity=8192)
        os._exit(0)   # dies without leaving
        """,
        channel,
    )
    assert result.returncode == 0
    info = shmsock.channel_info(channel)
    assert info is not None
    assert info.stale
    with shmsock.setup(channel, "subscriber", capacity=65536) as sub:  # other settings: fine
        assert sub.capacity == 65536


def test_ctrl_c_interrupts_a_blocking_read(channel: str) -> None:
    process = start_python(
        """
        import sys, time, shmsock
        sock = shmsock.setup(sys.argv[1], "pair")
        print("ready", flush=True)
        start = time.monotonic()
        try:
            sock.read()
        except KeyboardInterrupt:
            print(f"interrupted after {time.monotonic() - start:.2f}s", flush=True)
            sock.shutdown()
            sys.exit(0)
        sys.exit(3)
        """,
        channel,
    )
    with process:
        assert process.stdout is not None
        assert process.stdout.readline().strip() == "ready"
        time.sleep(0.2)
        process.send_signal(signal.SIGINT)
        out, err = process.communicate(timeout=10)
        assert process.returncode == 0, err
        assert out.startswith("interrupted after 0.")  # within one wait slice
    assert eventually(lambda: shmsock.channel_info(channel) is None)


def test_exit_without_shutdown_leaves_cleanly(channel: str) -> None:
    result = run_python(
        """
        import sys, shmsock
        pub = shmsock.setup(sys.argv[1], "publisher")
        pub.on_message  # a listener-free socket left open at exit
        """,
        channel,
    )
    assert result.returncode == 0, result.stderr
    assert shmsock.channel_info(channel) is None  # atexit / finalizer shut it down


def test_listener_thread_does_not_block_exit(channel: str) -> None:
    result = run_python(
        """
        import sys, shmsock
        sub = shmsock.setup(sys.argv[1], "subscriber")
        sub.on_message(print)
        """,
        channel,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr
    assert shmsock.channel_info(channel) is None
