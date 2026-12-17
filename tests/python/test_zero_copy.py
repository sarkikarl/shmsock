# SPDX-License-Identifier: MIT
"""Loans (zero-copy send) and views (zero-copy read) through the buffer protocol."""

from __future__ import annotations

import gc
import threading

import numpy as np
import pytest

import shmsock


def test_loan_and_view_with_numpy(channel: str) -> None:
    pub = shmsock.setup(channel, "publisher", on_full="block")
    sub = shmsock.setup(channel, "subscriber")
    frame = np.arange(64 * 48, dtype=np.uint16).reshape(64, 48)

    with pub.loan(frame.nbytes, tag=5) as loan:
        np.frombuffer(loan, np.uint16)[:] = frame.ravel()

    with sub.read_view() as view:
        assert view.tag == 5
        assert view.nbytes == len(view) == frame.nbytes
        image = np.frombuffer(view, np.uint16).reshape(64, 48)
        assert not image.flags.writeable  # views are read-only
        np.testing.assert_array_equal(image, frame)
        assert view.intact()
        del image
    assert view.released
    assert sub.try_read() is None  # releasing consumed it


def test_loan_commit_only_part(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")
    loan = a.loan(100)
    memoryview(loan)[:5] = b"hello"
    loan.commit(5)
    assert loan.done
    assert b.read(bytes) == b"hello"
    with pytest.raises(shmsock.UsageError):
        loan.commit()
    with pytest.raises(BufferError, match="already committed"):
        memoryview(loan)


def test_loan_aborts_when_the_block_raises(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")

    def fill_and_fail() -> None:
        with a.loan(8) as loan:
            memoryview(loan)[:] = b"abcdefgh"
            raise RuntimeError

    with pytest.raises(RuntimeError):
        fill_and_fail()
    assert b.try_read() is None
    a.send(b"next")  # the writer lock was given back
    assert b.read(bytes) == b"next"


def test_views_are_one_at_a_time_and_read_only(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")
    a.send(b"first")
    a.send(b"second")
    view = b.read_view()
    with pytest.raises(TypeError):
        memoryview(view)[0] = 0
    with pytest.raises(shmsock.UsageError):
        b.read()
    assert bytes(view) == b"first"
    view.release()
    with pytest.raises(BufferError, match="released"):
        memoryview(view)
    assert b.read(bytes) == b"second"
    assert b.try_read_view() is None
    assert b.read_view(timeout=0.01) is None


def test_buffers_keep_the_mapping_alive(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")
    a.send(np.arange(1000, dtype=np.int64))
    view = b.read_view()
    array = np.frombuffer(view, np.int64)
    del view, b  # the array still points into shared memory: the mapping must stay
    gc.collect()
    assert array[999] == 999


def test_loan_to_a_client(channel: str) -> None:
    server = shmsock.setup(channel, "server")
    client = shmsock.setup(channel, "client")
    client.send(b"?")
    request = server.read()
    with server.loan_to(request, 3) as loan:
        memoryview(loan)[:] = b"!!!"
    assert client.read(bytes) == b"!!!"


def test_loan_must_be_committed_on_its_thread(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    loan = a.loan(4)
    errors: list[BaseException] = []

    def commit_elsewhere() -> None:
        try:
            loan.commit()
        except shmsock.UsageError as exc:
            errors.append(exc)

    t = threading.Thread(target=commit_elsewhere)
    t.start()
    t.join()
    assert len(errors) == 1
    loan.abort()


def test_loan_timeout_when_full(channel: str) -> None:
    a = shmsock.setup(channel, "pair", capacity=4096)
    shmsock.setup(channel, "pair")
    while a.try_send(bytes(1000)):
        pass
    assert a.loan(1000, timeout=0.05) is None
