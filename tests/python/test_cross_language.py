# SPDX-License-Identifier: MIT
"""Python and the C++ library in other processes, through the `shmsock` tool (C++)."""

from __future__ import annotations

import ctypes
import subprocess
import time

import shmsock

from .conftest import eventually


class Telemetry(ctypes.Structure):
    """Same layout as struct Telemetry in examples/cpp/telemetry.hpp."""

    _fields_ = (
        ("timestamp_ns", ctypes.c_uint64),
        ("position", ctypes.c_double * 3),
        ("battery", ctypes.c_float),
        ("sequence", ctypes.c_uint32),
    )


def run_cli(cli: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([cli, *args], capture_output=True, text=True, timeout=30, check=False)


def test_cpp_sends_text_and_structs_to_python(cli: str, channel: str) -> None:
    reader = shmsock.setup(channel, "queue-reader")
    assert run_cli(cli, "send", channel, "--tag", "3", "hello from C++").returncode == 0
    message = reader.read(timeout=5)
    assert message is not None
    assert (message.text, message.tag) == ("hello from C++", 3)

    expected = Telemetry(123, (1.0, 2.0, 3.0), 0.5, 42)
    assert run_cli(cli, "send", channel, "--hex", bytes(expected).hex()).returncode == 0
    t = reader.read(Telemetry, timeout=5)
    assert t is not None
    assert (t.timestamp_ns, list(t.position), t.battery, t.sequence) == (123, [1, 2, 3], 0.5, 42)


def test_python_publishes_to_a_cpp_subscriber(cli: str, channel: str) -> None:
    pub = shmsock.setup(channel, "publisher")
    listener = subprocess.Popen(
        [cli, "listen", channel, "-n", "2", "--timeout", "10", "--format", "text"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert eventually(lambda: len(pub.peers()) == 2)
    pub.send("first")
    pub.send("second", tag=9)
    out, err = listener.communicate(timeout=20)
    assert listener.returncode == 0, err
    lines = out.splitlines()
    assert lines[0].endswith("first")
    assert "tag=9" in lines[1]
    assert lines[1].endswith("second")


def test_python_server_answers_a_cpp_client(cli: str, channel: str) -> None:
    server = shmsock.setup(channel, "server")
    client = subprocess.Popen(
        [cli, "send", channel, "what time is it", "--reply", "10"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    request = server.read(timeout=10)
    assert request is not None
    server.send_to(request, request.text.upper())
    out, err = client.communicate(timeout=20)
    assert client.returncode == 0, err
    assert out.strip().endswith("WHAT TIME IS IT")


def test_cli_inspects_python_channels(cli: str, channel: str) -> None:
    with shmsock.setup(channel, "pair", capacity=8192) as a:
        shmsock.setup(channel, "pair")  # dropped immediately: leaves again
        a.send("waiting")
        assert channel in run_cli(cli, "list").stdout
        info = run_cli(cli, "info", channel).stdout
        assert "pair" in info
        assert "8.0 KiB" in info
        assert "waiting" in run_cli(cli, "peek", channel).stdout
        peeked = shmsock.peek_channel(channel)
        assert [p.message.text for p in peeked] == ["waiting"]


def test_cli_cleans_up_stale_channels(cli: str, channel: str) -> None:
    from .conftest import run_python

    run_python(
        "import os, sys, shmsock; s = shmsock.setup(sys.argv[1], 'pair'); os._exit(0)", channel
    )
    info = shmsock.channel_info(channel)
    assert info is not None
    assert info.stale
    result = run_cli(cli, "clean")
    assert result.returncode == 0
    time.sleep(0.05)
    assert shmsock.channel_info(channel) is None
