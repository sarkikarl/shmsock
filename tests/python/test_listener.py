# SPDX-License-Identifier: MIT
"""The callback listener: on_message(), errors, stopping."""

from __future__ import annotations

import ctypes
import logging
import queue
import threading

import pytest

import shmsock

from .conftest import eventually


def test_callback_gets_every_message(channel: str) -> None:
    pub = shmsock.setup(channel, "publisher")
    sub = shmsock.setup(channel, "subscriber")
    got: queue.Queue[shmsock.Message] = queue.Queue()
    sub.on_message(got.put)
    assert sub.listening
    for i in range(20):
        pub.send(str(i))
    assert [got.get(timeout=5).text for _ in range(20)] == [str(i) for i in range(20)]
    with pytest.raises(shmsock.UsageError, match="listening"):
        sub.read()
    with pytest.raises(shmsock.UsageError, match="already listening"):
        sub.on_message(print)
    sub.stop_listening()
    assert not sub.listening
    pub.send("direct")
    assert sub.read(str, timeout=5) == "direct"


def test_kind_decodes_before_the_callback(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")
    got: queue.Queue[int] = queue.Queue()
    b.on_message(got.put, kind=ctypes.c_int32)
    a.send(ctypes.c_int32(-40))
    assert got.get(timeout=5) == -40
    b.stop_listening()
    with pytest.raises(TypeError, match="no fixed size"):
        b.on_message(print, kind=int)  # rejected up front, not on the listener thread
    assert not b.listening


def test_errors_go_to_on_error_and_listening_continues(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")
    got: queue.Queue[int] = queue.Queue()
    errors: queue.Queue[BaseException] = queue.Queue()

    def handle(value: int) -> None:
        if value == 13:
            raise ValueError("unlucky")
        got.put(value)

    b.on_message(handle, errors.put, kind=ctypes.c_uint8)
    a.send(ctypes.c_uint8(13))
    a.send(b"too long for a uint8")  # TypeMismatch: reported, skipped
    a.send(ctypes.c_uint8(14))
    assert got.get(timeout=5) == 14
    first, second = errors.get(timeout=5), errors.get(timeout=5)
    assert isinstance(first, ValueError)
    assert isinstance(second, shmsock.TypeMismatch)
    a.shutdown()
    assert isinstance(errors.get(timeout=5), shmsock.PeerLost)
    assert b.listening


def test_without_on_error_a_callback_error_stops_the_listener(
    channel: str, caplog: pytest.LogCaptureFixture
) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")

    def boom(message: shmsock.Message) -> None:
        raise RuntimeError("boom")

    with caplog.at_level(logging.ERROR, logger="shmsock"):
        b.on_message(boom)
        a.send(b"x")
        assert eventually(lambda: not b.listening)
    assert "listener on" in caplog.text
    assert "boom" in caplog.text


def test_shutdown_from_inside_the_callback(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")
    done = threading.Event()

    def last(message: shmsock.Message) -> None:
        b.shutdown()
        done.set()

    b.on_message(last)
    a.send(b"bye")
    assert done.wait(5)
    assert eventually(lambda: not b.listening)
    assert not b.is_open
    with pytest.raises(shmsock.Closed):
        b.on_message(print)
