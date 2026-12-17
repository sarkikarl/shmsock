# SPDX-License-Identifier: MIT
"""Setup, the four patterns, options and errors."""

from __future__ import annotations

import threading
import time

import pytest

import shmsock
from shmsock import OnFull, Pattern, Role


def test_pair_round_trip(channel: str) -> None:
    with shmsock.setup(channel, Role.PAIR) as a, shmsock.setup(channel, "pair") as b:
        assert a.send(b"ping", tag=7)
        message = b.read()
        assert message.data == b"ping"
        assert message.tag == 7
        assert message.sender == a.id
        assert message.missed == 0
        b.send("pong")
        assert a.read(str) == "pong"


def test_pubsub_every_subscriber_gets_every_message(channel: str) -> None:
    pub = shmsock.setup(channel, "publisher")
    subs = [shmsock.setup(channel, "subscriber") for _ in range(3)]
    for i in range(10):
        pub.send(f"tick {i}")
    for sub in subs:
        assert [sub.read(str) for _ in range(10)] == [f"tick {i}" for i in range(10)]
    assert pub.on_full is OnFull.DROP_OLDEST  # pub/sub default


def test_server_routes_replies_to_the_client_that_asked(channel: str) -> None:
    server = shmsock.setup(channel, Role.SERVER)
    clients = [shmsock.setup(channel, Role.CLIENT) for _ in range(3)]
    for i, client in enumerate(clients):
        client.send(f"question {i}")
    for _ in clients:
        request = server.read()
        server.send_to(request, request.text.upper())  # a Message works as the address
    for i, client in enumerate(clients):
        assert client.read(str) == f"QUESTION {i}"
        assert client.try_read() is None


def test_queue_collects_from_many_writers(channel: str) -> None:
    reader = shmsock.setup(channel, "queue-reader")
    writers = [shmsock.setup(channel, "QueueWriter") for _ in range(4)]

    def produce(writer: shmsock.Socket, base: int) -> None:
        for i in range(500):
            writer.send((base + i).to_bytes(4, "little"))

    threads = [threading.Thread(target=produce, args=(w, k * 1000)) for k, w in enumerate(writers)]
    for t in threads:
        t.start()
    received = sorted(int.from_bytes(reader.read(bytes), "little") for _ in range(2000))
    for t in threads:
        t.join()
    assert received == sorted(k * 1000 + i for k in range(4) for i in range(500))


def test_roles_accept_enum_values_and_many_spellings(channel: str) -> None:
    for spelling in ("queue-writer", "queue_writer", "QUEUE_WRITER", "QueueWriter"):
        with shmsock.setup(f"{channel}-{len(spelling)}", spelling) as sock:
            assert sock.role is Role.QUEUE_WRITER
            assert sock.pattern is Pattern.QUEUE
    with pytest.raises(shmsock.ConfigError, match="invalid role 'writer'"):
        shmsock.setup(channel, "writer")
    with pytest.raises(shmsock.ConfigError, match="invalid on_full"):
        shmsock.setup(channel, "pair", on_full="sometimes")
    assert shmsock.pattern_of(Role.SUBSCRIBER) is Pattern.PUB_SUB


def test_information(channel: str) -> None:
    with shmsock.setup(channel, "pair", capacity=10_000) as a:
        assert a.name == channel
        assert a.capacity == 16384  # rounded up to a power of two
        assert a.max_message_size == 16384 - 32
        assert a.on_full is OnFull.BLOCK
        assert a.id.valid
        assert a.is_open
        assert [p.role for p in a.peers()] == [Role.PAIR]
        assert repr(a) == f"<shmsock.Socket '{channel}' PAIR open>"
        stats = a.stats()
        assert (stats.sent, stats.received) == (0, 0)


def test_mismatched_options_and_roles_are_config_errors(channel: str) -> None:
    with shmsock.setup(channel, "publisher", capacity=8192):
        with pytest.raises(shmsock.ConfigError, match="capacity"):
            shmsock.setup(channel, "subscriber", capacity=65536)
        with pytest.raises(shmsock.ConfigError, match=r"Role\.PAIR"):
            shmsock.setup(channel, "pair")
        with pytest.raises(ValueError, match="pub/sub"):  # ConfigError is a ValueError
            shmsock.setup(channel, "client")


def test_invalid_names(channel: str) -> None:
    for bad in ("", "has space", "slash/inside", "x" * 300):
        with pytest.raises(shmsock.ConfigError):
            shmsock.setup(bad, "pair")


def test_full_channels(channel: str) -> None:
    with (
        shmsock.setup(channel, "pair"),
        shmsock.setup(channel, "pair"),
        pytest.raises(shmsock.ChannelFull),
    ):
        shmsock.setup(channel, "pair")


def test_role_misuse_is_a_usage_error(channel: str) -> None:
    pub = shmsock.setup(channel, "publisher")
    sub = shmsock.setup(channel, "subscriber")
    with pytest.raises(shmsock.UsageError, match="PUBLISHER"):
        sub.send(b"x")
    with pytest.raises(shmsock.UsageError):
        pub.read(timeout=0)
    with pytest.raises(shmsock.UsageError, match="SERVER"):
        pub.send_to(pub.id, b"x")


def test_message_too_large(channel: str) -> None:
    with (
        shmsock.setup(channel, "pair", capacity=4096) as a,
        pytest.raises(shmsock.MessageTooLarge, match="capacity"),
    ):
        a.send(bytes(5000))


def test_block_channel_waits_and_times_out(channel: str) -> None:
    a = shmsock.setup(channel, "pair", capacity=4096)
    b = shmsock.setup(channel, "pair")
    chunk = bytes(1000)
    while a.try_send(chunk):
        pass
    assert not a.poll_send(len(chunk))
    start = time.monotonic()
    assert a.send(chunk, timeout=0.1) is False
    assert time.monotonic() - start >= 0.09
    b.read()
    assert a.poll_send(len(chunk), timeout=1)
    assert a.send(chunk, timeout=1)


def test_drop_oldest_reports_missed_messages(channel: str) -> None:
    pub = shmsock.setup(channel, "publisher", capacity=4096)
    sub = shmsock.setup(channel, "subscriber")
    for i in range(100):
        pub.send(i.to_bytes(4, "little") * 64)  # 256 bytes each: the ring holds ~14
    first = sub.read()
    assert first.missed > 0
    assert int.from_bytes(first.data[:4], "little") == first.missed
    assert sub.stats().missed == first.missed


def test_read_timeout_and_try_read(channel: str) -> None:
    with shmsock.setup(channel, "pair") as a, shmsock.setup(channel, "pair") as b:
        assert b.try_read() is None
        start = time.monotonic()
        assert b.read(timeout=0.1) is None
        assert 0.09 <= time.monotonic() - start < 2
        assert not b.poll()
        a.send(b"x")
        assert b.poll(timeout=1)
        assert b.read(bytes, timeout=1) == b"x"


def test_shutdown_wakes_a_blocked_reader(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    shmsock.setup(channel, "pair")
    errors: list[BaseException] = []

    def reader() -> None:
        try:
            a.read()
        except shmsock.Closed as exc:
            errors.append(exc)

    t = threading.Thread(target=reader)
    t.start()
    time.sleep(0.1)
    a.shutdown()
    t.join(timeout=5)
    assert not t.is_alive()
    assert len(errors) == 1
    assert not a.is_open
    a.shutdown()  # twice is fine
    with pytest.raises(shmsock.Closed):
        a.send(b"x")


def test_iteration_ends_when_the_socket_is_shut_down(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")
    for i in range(3):
        a.send(str(i))
    seen: list[str] = []
    for message in b:
        seen.append(message.text)
        if len(seen) == 3:
            b.shutdown()
    assert seen == ["0", "1", "2"]


def test_last_socket_removes_the_channel(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    assert channel in shmsock.list_channels()
    a.shutdown()
    assert channel not in shmsock.list_channels()


def test_dropping_the_last_reference_shuts_down(channel: str) -> None:
    sock = shmsock.setup(channel, "pair")
    assert shmsock.channel_info(channel) is not None
    del sock
    assert shmsock.channel_info(channel) is None


def test_peer_lost_after_pending_messages(channel: str) -> None:
    a = shmsock.setup(channel, "pair")
    b = shmsock.setup(channel, "pair")
    a.send(b"last words")
    a.shutdown()
    assert b.read(bytes) == b"last words"
    with pytest.raises(ConnectionError):  # PeerLost is a ConnectionError
        b.read(timeout=2)
    assert b.read(timeout=0.05) is None  # reported once; now waiting for a new peer
    b.send(b"for whoever comes next")  # sending never needs the peer to be there
    with shmsock.setup(channel, "pair") as c:
        assert c.read(bytes, timeout=2) == b"for whoever comes next"


def test_exception_hierarchy() -> None:
    for name in (
        "ConfigError",
        "ChannelFull",
        "UsageError",
        "Closed",
        "PeerLost",
        "MessageTooLarge",
        "TypeMismatch",
        "SystemCallError",
    ):
        cls = getattr(shmsock, name)
        assert issubclass(cls, shmsock.Error)
        assert cls.__module__ == "shmsock"
    assert issubclass(shmsock.SystemCallError, OSError)
    assert issubclass(shmsock.TypeMismatch, ValueError)


def test_peer_id() -> None:
    peer = shmsock.PeerId(3, 9)
    assert (peer.slot, peer.generation, peer.valid) == (3, 9, True)
    assert shmsock.PeerId.from_value(peer.value) == peer
    assert peer != shmsock.PeerId(3, 10)
    assert peer != "not a peer"
    assert len({peer, shmsock.PeerId(3, 9)}) == 1
    assert not shmsock.PeerId().valid
    assert repr(peer) == "PeerId(slot=3, generation=9)"
