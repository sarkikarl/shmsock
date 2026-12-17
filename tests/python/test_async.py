# SPDX-License-Identifier: MIT
"""asyncio support: read_async, send_async, async iteration, cancellation."""

from __future__ import annotations

import asyncio
import ctypes

import numpy as np
import pytest

import shmsock


@pytest.mark.asyncio
async def test_read_async_waits_for_a_message(channel: str) -> None:
    with shmsock.setup(channel, "pair") as a, shmsock.setup(channel, "pair") as b:
        task = asyncio.create_task(b.read_async(str))
        await asyncio.sleep(0.05)
        assert not task.done()
        await a.send_async("hello", tag=1)
        assert await asyncio.wait_for(task, timeout=5) == "hello"

        a.send(ctypes.c_uint32(7))
        assert await b.read_async(ctypes.c_uint32) == 7
        a.send(np.arange(3, dtype=np.float64))
        assert (await b.read_array_async(np.float64)).tolist() == [0.0, 1.0, 2.0]


@pytest.mark.asyncio
async def test_cancelling_a_read_loses_nothing(channel: str) -> None:
    with shmsock.setup(channel, "pair") as a, shmsock.setup(channel, "pair") as b:
        with pytest.raises(asyncio.TimeoutError):  # builtin TimeoutError only from 3.11
            await asyncio.wait_for(b.read_async(), timeout=0.05)
        a.send(b"kept")
        message = await asyncio.wait_for(b.read_async(), timeout=5)
        assert message.data == b"kept"


@pytest.mark.asyncio
async def test_send_async_waits_for_room(channel: str) -> None:
    a = shmsock.setup(channel, "pair", capacity=4096)
    b = shmsock.setup(channel, "pair")
    chunk = bytes(1000)
    while a.try_send(chunk):
        pass
    last = b"after the backlog".ljust(len(chunk), b".")  # as big as the chunks: must wait
    sending = asyncio.create_task(a.send_async(last))
    await asyncio.sleep(0.05)
    assert not sending.done()
    received = 0
    while True:
        message = await b.read_async()
        received += 1
        if message.data == last:
            break
    await asyncio.wait_for(sending, timeout=5)
    assert received >= 4


@pytest.mark.asyncio
async def test_async_iteration_and_shutdown(channel: str) -> None:
    pub = shmsock.setup(channel, "publisher")
    sub = shmsock.setup(channel, "subscriber")

    async def consume() -> list[str]:
        return [message.text async for message in sub]

    task = asyncio.create_task(consume())
    for i in range(5):
        await pub.send_async(str(i))
    await asyncio.sleep(0.2)
    sub.shutdown()
    assert await asyncio.wait_for(task, timeout=5) == ["0", "1", "2", "3", "4"]


@pytest.mark.asyncio
async def test_server_and_clients_in_one_event_loop(channel: str) -> None:
    server = shmsock.setup(channel, "server")
    clients = [shmsock.setup(channel, "client") for _ in range(5)]

    async def serve(n: int) -> None:
        for _ in range(n):
            request = await server.read_async()
            await server.send_to_async(request, request.data * 2)

    async def ask(client: shmsock.Socket, text: bytes) -> bytes:
        await client.send_async(text)
        return await client.read_async(bytes)

    serving = asyncio.create_task(serve(len(clients)))
    replies = await asyncio.gather(*(ask(c, b"%d" % i) for i, c in enumerate(clients)))
    await serving
    assert replies == [b"%d%d" % (i, i) for i in range(len(clients))]


@pytest.mark.asyncio
async def test_shutdown_while_async_reads_wait_raises_closed(channel: str) -> None:
    # Regression: shutdown() used to cancel waits still queued on the socket's worker pool,
    # so those readers got CancelledError instead of Closed (seen on a slow CI runner). More
    # waiters than pool threads guarantees some waits are queued when shutdown() runs.
    sock = shmsock.setup(channel, "pair")
    tasks = [asyncio.create_task(sock.read_async()) for _ in range(8)]
    await asyncio.sleep(0.01)  # every read has submitted its first wait
    sock.shutdown()
    results = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=5)
    assert all(isinstance(r, shmsock.Closed) for r in results), results
