# SPDX-License-Identifier: MIT
"""What send() accepts and what read(kind) / read_array(dtype) return."""

from __future__ import annotations

import array
import ctypes
import struct
from collections.abc import Iterator
from typing import Any

import numpy as np
import pytest

import shmsock


class Pose(ctypes.Structure):
    _fields_ = (("x", ctypes.c_double), ("y", ctypes.c_double), ("id", ctypes.c_uint32))


@pytest.fixture
def pair(channel: str) -> Iterator[tuple[shmsock.Socket, shmsock.Socket]]:
    with shmsock.setup(channel, "pair") as a, shmsock.setup(channel, "pair") as b:
        yield a, b


def test_bytes_like_inputs(pair: tuple[shmsock.Socket, shmsock.Socket]) -> None:
    a, b = pair
    inputs: list[Any] = [
        b"bytes",
        bytearray(b"bytearray"),
        memoryview(b"memoryview"),
        array.array("i", [1, 2, 3]),
        np.arange(4, dtype=np.uint16),
        Pose(1.0, 2.0, 3),
        ctypes.c_int64(-5),
        np.float64(2.5),
        "text é",
        b"",
    ]
    for value in inputs:
        a.send(value)
    expected = [
        b"bytes",
        b"bytearray",
        b"memoryview",
        array.array("i", [1, 2, 3]).tobytes(),
        np.arange(4, dtype=np.uint16).tobytes(),
        bytes(Pose(1.0, 2.0, 3)),
        bytes(ctypes.c_int64(-5)),
        np.float64(2.5).tobytes(),
        "text é".encode(),
        b"",
    ]
    assert [b.read(bytes) for _ in expected] == expected


@pytest.mark.parametrize("value", [42, 3.14, True, None, [1, 2], {"a": 1}, object()])
def test_values_without_a_byte_layout_are_rejected(
    pair: tuple[shmsock.Socket, shmsock.Socket], value: object
) -> None:
    a, _ = pair
    with pytest.raises(TypeError, match="cannot send objects of type"):
        a.send(value)  # type: ignore[arg-type]


def test_non_contiguous_arrays_are_rejected(pair: tuple[shmsock.Socket, shmsock.Socket]) -> None:
    a, b = pair
    strided = np.arange(10, dtype=np.int32)[::2]
    with pytest.raises(ValueError, match="contiguous"):
        a.send(strided)
    a.send(np.ascontiguousarray(strided))
    assert list(b.read_array(np.int32)) == [0, 2, 4, 6, 8]


def test_read_kinds(pair: tuple[shmsock.Socket, shmsock.Socket]) -> None:
    a, b = pair
    a.send(Pose(1.5, -2.0, 7))
    pose = b.read(Pose)
    assert (pose.x, pose.y, pose.id) == (1.5, -2.0, 7)

    a.send(ctypes.c_double(0.25))
    assert b.read(ctypes.c_double) == 0.25  # simple ctypes types give the plain value

    a.send(struct.pack("<hI", -3, 9))
    assert b.read(struct.Struct("<hI")) == (-3, 9)

    a.send(np.int32(-12))
    value = b.read(np.int32)
    assert isinstance(value, np.int32)
    assert value == -12

    record = np.dtype([("t", "<u8"), ("v", "<f4")])
    a.send(np.array([(5, 1.5)], dtype=record))
    item = b.read(record)
    assert (item["t"], item["v"]) == (5, 1.5)

    a.send(b"\x00\xff")
    assert b.read(bytearray) == bytearray(b"\x00\xff")

    a.send("ünïcode")
    assert b.read(str) == "ünïcode"

    a.send((ctypes.c_float * 3)(1, 2, 3))
    floats = b.read(ctypes.c_float * 3)
    assert list(floats) == [1.0, 2.0, 3.0]


def test_read_array(pair: tuple[shmsock.Socket, shmsock.Socket]) -> None:
    a, b = pair
    data = np.linspace(0, 1, 50, dtype=np.float32)
    a.send(data)
    out = b.read_array(np.float32)
    np.testing.assert_array_equal(out, data)
    assert out.flags.writeable
    out[0] = 42  # owns its memory

    a.send(np.arange(6, dtype=np.int16))
    as_ctypes = b.read_array(ctypes.c_int16)
    assert list(as_ctypes) == [0, 1, 2, 3, 4, 5]

    a.send(b"")
    assert b.read_array("u1").size == 0

    poses = (Pose * 2)(Pose(1, 2, 3), Pose(4, 5, 6))
    a.send(poses)
    received = b.read_array(Pose)
    assert [p.id for p in received] == [3, 6]


def test_wrong_size_is_type_mismatch_and_not_consumed(
    pair: tuple[shmsock.Socket, shmsock.Socket],
) -> None:
    a, b = pair
    a.send(b"12345")
    with pytest.raises(shmsock.TypeMismatch, match="5 bytes, but Pose needs exactly 24"):
        b.read(Pose)
    with pytest.raises(shmsock.TypeMismatch, match="multiple of 4"):
        b.read_array(np.float32)
    with pytest.raises(ValueError, match="read it with read"):
        b.read(ctypes.c_double)
    assert b.read(bytes) == b"12345"  # still there


def test_unsupported_kinds(pair: tuple[shmsock.Socket, shmsock.Socket]) -> None:
    _, b = pair
    with pytest.raises(TypeError, match="no fixed size"):
        b.read(int)
    with pytest.raises(TypeError, match="cannot read a message as"):
        b.read(dict)
    with pytest.raises(TypeError):
        b.read_array(np.dtype("V0"))


def test_message_api(pair: tuple[shmsock.Socket, shmsock.Socket]) -> None:
    a, b = pair
    a.send(Pose(1, 2, 3), tag=99)
    message = b.read()
    assert isinstance(message, shmsock.Message)
    assert len(message) == ctypes.sizeof(Pose)
    assert bytes(message) == bytes(Pose(1, 2, 3))
    assert message.to(Pose).id == 3
    assert message.to_array(np.float64)[:2].tolist() == [1.0, 2.0]
    with pytest.raises(shmsock.TypeMismatch):
        message.to(ctypes.c_double)
    assert "tag=99" in repr(message)
    assert message == shmsock.Message(
        message.data, message.tag, message.sender, message.seq, message.missed
    )

    a.send("x" * 100)
    long = b.read()
    assert long.text == "x" * 100
    assert "..." in repr(long)
