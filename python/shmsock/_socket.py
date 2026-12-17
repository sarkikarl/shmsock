# SPDX-License-Identifier: MIT
# Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
"""The Python API: Socket, Message and the helpers around them.

The C++ core (shmsock._core) moves the bytes. This module turns them into Python values
(bytes, str, ctypes structures, numpy arrays), and adds asyncio support and the listener
thread.
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import ctypes
import logging
import re
import struct
import sys
import threading
import weakref
from collections.abc import AsyncIterator, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Final, NamedTuple, TypeVar, cast, overload

from . import _core
from ._core import (
    ChannelInfo,
    Closed,
    Loan,
    OnFull,
    Pattern,
    PeerId,
    PeerInfo,
    PeerLost,
    Role,
    Stats,
    TypeMismatch,
    UsageError,
    View,
)

if TYPE_CHECKING:
    from types import TracebackType

    import numpy.typing as npt
    from typing_extensions import Buffer, Self

    #: Anything send() accepts: str (sent as UTF-8) or any bytes-like object.
    Sendable = Buffer | str

__all__ = [
    "Message",
    "PeekedMessage",
    "Socket",
    "channel_info",
    "list_channels",
    "peek_channel",
    "remove_channel",
    "remove_stale_channels",
    "setup",
    "shm_directory",
]

_log: Final = logging.getLogger("shmsock")

#: How long async waits block a worker thread before checking again.
_ASYNC_SLICE: Final = 0.1
#: How long the listener thread waits before checking whether it should stop.
_LISTEN_SLICE: Final = 0.05

_T = TypeVar("_T", bound="bytes | bytearray | str | ctypes.Structure | ctypes.Union")
_C = TypeVar("_C", bound="ctypes._SimpleCData[Any] | ctypes.Structure | ctypes.Union")
_CTYPES_RECORDS: Final = (ctypes.Structure, ctypes.Union, ctypes.Array)


# --------------------------------------------------------------------------------------------
# Messages
# --------------------------------------------------------------------------------------------


class Message:
    """A message copied out of shared memory: its bytes plus metadata.

    Attributes:
        data: The payload.
        tag: Free-form number chosen by the sender (e.g. a message type).
        sender: Who sent it. A server replies with ``send_to(message, ...)``.
        seq: Position in the channel; increases by one per message.
        missed: Messages this reader lost to DropOldest just before this one.
    """

    __slots__ = ("data", "missed", "sender", "seq", "tag")

    def __init__(
        self, data: bytes, tag: int = 0, sender: PeerId | None = None, seq: int = 0, missed: int = 0
    ) -> None:
        self.data: Final = data
        self.tag: Final = tag
        self.sender: Final = sender if sender is not None else PeerId()
        self.seq: Final = seq
        self.missed: Final = missed

    @property
    def text(self) -> str:
        """The payload decoded as UTF-8."""
        return self.data.decode()

    def to(self, kind: Any) -> Any:
        """Decode the payload like ``Socket.read(kind)`` does (ctypes type, struct.Struct,
        numpy dtype, bytes, bytearray or str). Raises TypeMismatch if the size does not fit."""
        decoder = _decoder(kind)
        decoder.check(len(self.data))
        return decoder.convert(bytearray(self.data) if decoder.writable else self.data)

    def to_array(self, dtype: Any) -> Any:
        """Decode the payload as an array, like ``Socket.read_array(dtype)``."""
        decoder = _decoder(dtype, array=True)
        decoder.check(len(self.data))
        return decoder.convert(bytearray(self.data))

    def __len__(self) -> int:
        return len(self.data)

    def __bytes__(self) -> bytes:
        return self.data

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Message):
            return NotImplemented
        return (self.data, self.tag, self.sender, self.seq, self.missed) == (
            other.data,
            other.tag,
            other.sender,
            other.seq,
            other.missed,
        )

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        preview = self.data[:32]
        more = "..." if len(self.data) > len(preview) else ""
        return (
            f"Message({preview!r}{more}, {len(self.data)} bytes, tag={self.tag}, "
            f"sender={self.sender!r}, seq={self.seq}, missed={self.missed})"
        )


class PeekedMessage(NamedTuple):
    """A buffered message copied by peek_channel() without consuming it."""

    ring: int
    """Pair: writer slot. Server: 0 = requests, k = replies to client slot k. Else 0."""
    message: Message


# --------------------------------------------------------------------------------------------
# Decoding: what read(kind) and read_array(dtype) accept
# --------------------------------------------------------------------------------------------


class _Decoder(NamedTuple):
    unit: int  # the size must be a multiple of this ...
    exact: bool  # ... or exactly this
    name: str  # for error messages
    writable: bool  # convert() needs a bytearray (ctypes.from_buffer, numpy writable arrays)
    convert: Callable[[Any], Any]

    def check(self, size: int) -> None:
        ok = size == self.unit if self.exact else size % self.unit == 0
        if not ok:
            need = "exactly" if self.exact else "a multiple of"
            raise TypeMismatch(
                f"shmsock: the message is {size} bytes, but {self.name} needs {need} "
                f"{self.unit} bytes"
            )


_decoders: dict[tuple[Any, bool], _Decoder] = {}


def _decoder(kind: Any, *, array: bool = False) -> _Decoder:
    try:
        return _decoders[kind, array]
    except KeyError:
        decoder = _decoders[kind, array] = _make_decoder(kind, array)
        return decoder
    except TypeError:  # unhashable kind
        return _make_decoder(kind, array)


def _numpy() -> Any:
    try:
        import numpy  # noqa: PLC0415 - optional dependency, imported on first use
    except ImportError:
        raise ImportError(
            "shmsock: numpy dtypes need numpy installed (pip install numpy); "
            "without numpy, use a ctypes type"
        ) from None
    return numpy


def _is_numpy_kind(kind: Any) -> bool:
    np = sys.modules.get("numpy")
    if np is None:
        return False
    return isinstance(kind, np.dtype) or (isinstance(kind, type) and issubclass(kind, np.generic))


def _identity(data: Any) -> Any:
    return data


def _utf8(data: bytes) -> str:
    return data.decode()


def _make_decoder(kind: Any, array: bool) -> _Decoder:
    if array:
        if isinstance(kind, type) and issubclass(kind, (ctypes._SimpleCData, *_CTYPES_RECORDS)):
            size = ctypes.sizeof(kind)
            return _Decoder(
                size,
                False,
                f"an array of {kind.__name__}",
                True,
                lambda data: (kind * (len(data) // size)).from_buffer(data),
            )
        np = _numpy()
        dtype = np.dtype(kind)
        if dtype.itemsize == 0:
            raise TypeError(f"shmsock: cannot read arrays of {dtype} (zero-size items)")
        return _Decoder(
            dtype.itemsize,
            False,
            f"an array of {dtype}",
            True,
            lambda data: np.frombuffer(data, dtype),
        )

    if kind is bytes:
        return _Decoder(1, False, "bytes", False, _identity)
    if kind is bytearray:
        return _Decoder(1, False, "bytearray", True, _identity)
    if kind is str:
        return _Decoder(1, False, "str", False, _utf8)
    if isinstance(kind, struct.Struct):
        return _Decoder(kind.size, True, f"struct.Struct({kind.format!r})", False, kind.unpack)
    if isinstance(kind, type) and issubclass(kind, ctypes._SimpleCData):
        simple = kind
        return _Decoder(
            ctypes.sizeof(simple),
            True,
            simple.__name__,
            False,
            lambda data: simple.from_buffer_copy(data).value,
        )
    if isinstance(kind, type) and issubclass(kind, _CTYPES_RECORDS):
        return _Decoder(ctypes.sizeof(kind), True, kind.__name__, True, kind.from_buffer)
    if _is_numpy_kind(kind):
        np = _numpy()
        dtype = np.dtype(kind)
        return _Decoder(
            dtype.itemsize, True, str(dtype), False, lambda data: np.frombuffer(data, dtype)[0]
        )
    if kind in (int, float, bool):
        raise TypeError(
            f"shmsock: {kind.__name__} has no fixed size in memory. Read a sized type: "
            "ctypes.c_int64 / ctypes.c_double, numpy.int64 / numpy.float64, or a struct.Struct"
        )
    raise TypeError(
        f"shmsock: cannot read a message as {kind!r}. Use None (a Message), bytes, bytearray, "
        "str, a ctypes type (c_double, a Structure, ...), a struct.Struct, or a numpy type; "
        "use read_array() for arrays"
    )


def _to_enum(enum_type: Any, value: Any, what: str) -> Any:
    """Accept Role.QUEUE_WRITER, 'queue-writer', 'queue_writer' or 'QueueWriter'."""
    if isinstance(value, enum_type):
        return value
    if isinstance(value, str):
        key = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", value.strip())
        key = re.sub(r"[-\s]+", "_", key).upper()
        try:
            return enum_type[key]
        except KeyError:
            pass
    names = ", ".join(repr(member.name.lower().replace("_", "-")) for member in enum_type)
    raise _core.ConfigError(
        f"shmsock: invalid {what} {value!r}; use {enum_type.__name__}.<NAME> or one of {names}"
    )


def _peer(client: PeerId | Message | int) -> PeerId:
    if isinstance(client, PeerId):
        return client
    if isinstance(client, Message):
        return client.sender
    if isinstance(client, int):
        return PeerId.from_value(client)
    raise TypeError(
        f"shmsock: expected a PeerId or the Message to reply to, got {type(client).__name__}"
    )


def _message(result: tuple[bytes | bytearray, int, PeerId, int, int] | None) -> Message | None:
    if result is None:
        return None
    data, tag, sender, seq, missed = result
    return Message(cast(bytes, data), tag, sender, seq, missed)  # read as bytes, not bytearray


def _nbytes(data: Sendable) -> int:
    if isinstance(data, str):
        return len(data.encode())
    with memoryview(data) as view:
        return view.nbytes


# --------------------------------------------------------------------------------------------
# Socket
# --------------------------------------------------------------------------------------------

_open_sockets: weakref.WeakSet[Socket] = weakref.WeakSet()


@atexit.register
def _shutdown_all() -> None:
    # Leave channels cleanly at exit, even if the program never called shutdown().
    for sock in list(_open_sockets):
        sock.shutdown()


class Socket:
    """A connection to a named shared-memory channel.

    The first socket on a channel creates it with the given options; later ones join with
    the channel's settings (passing a different non-default value raises ConfigError). The
    last socket to leave removes the channel.

    Args:
        name: Channel name: letters, digits, '.', '_' and '-' (up to 200 characters).
        role: What this socket does: a Role or its name ("publisher", "queue-writer", ...).
        capacity: Ring buffer size in bytes, rounded up to a power of two. 0 = 1 MiB.
        on_full: Full-buffer policy: OnFull.BLOCK (wait for room) or OnFull.DROP_OLDEST
            (overwrite unread messages). None = BLOCK, except DROP_OLDEST for pub/sub.
        max_peers: Pub/sub and queue: participants allowed; server: clients allowed. 0 = 16.
        permissions: File mode of the channel. The default 0o600 allows only this user.
        spin: Seconds a blocked call busy-waits before sleeping (lower latency, more CPU).

    Sending is thread-safe. Reading is meant for one thread at a time. shutdown() may be
    called from any thread and wakes blocked calls, which then raise Closed.
    """

    __slots__ = ("__weakref__", "_core", "_executor", "_listener", "_lock")

    def __init__(
        self,
        name: str,
        role: Role | str,
        *,
        capacity: int = 0,
        on_full: OnFull | str | None = None,
        max_peers: int = 0,
        permissions: int = 0o600,
        spin: float = 20e-6,
    ) -> None:
        self._lock = threading.Lock()
        self._listener: _Listener | None = None
        self._executor: ThreadPoolExecutor | None = None
        policy = None if on_full is None else _to_enum(OnFull, on_full, "on_full")
        self._core = _core.Socket(
            name, _to_enum(Role, role, "role"), capacity, policy, max_peers, permissions, spin
        )
        _open_sockets.add(self)

    # --- sending --------------------------------------------------------------------------

    def send(self, data: Sendable, *, tag: int = 0, timeout: float | None = None) -> bool:
        """Send bytes-like data or str, waiting for room if the channel uses OnFull.BLOCK.

        Returns False (nothing sent) only if ``timeout`` seconds passed without room.
        """
        return self._core.send(data, tag, timeout, None)

    def try_send(self, data: Sendable, *, tag: int = 0) -> bool:
        """Send only if it can be done right now."""
        return self._core.send(data, tag, 0.0, None)

    def send_to(
        self,
        client: PeerId | Message,
        data: Sendable,
        *,
        tag: int = 0,
        timeout: float | None = None,
    ) -> bool:
        """Server only: send to one client, given its PeerId or the request Message.

        Raises PeerLost if that client has left.
        """
        return self._core.send(data, tag, timeout, _peer(client))

    def try_send_to(self, client: PeerId | Message, data: Sendable, *, tag: int = 0) -> bool:
        """Server only: send_to() only if it can be done right now."""
        return self._core.send(data, tag, 0.0, _peer(client))

    @overload
    def loan(self, nbytes: int, *, tag: int = 0, timeout: None = None) -> Loan: ...
    @overload
    def loan(self, nbytes: int, *, tag: int = 0, timeout: float) -> Loan | None: ...
    def loan(self, nbytes: int, *, tag: int = 0, timeout: float | None = None) -> Loan | None:
        """Zero-copy send: reserve ``nbytes`` in shared memory, fill it, commit it.

        ::

            with sock.loan(frame.nbytes) as loan:
                numpy.frombuffer(loan, numpy.uint8)[:] = frame.ravel()
            # committed here (aborted if the block raised)

        The loan holds the channel's writer lock: fill it promptly and commit or abort it on
        the same thread. Don't keep arrays made from it after the commit.
        """
        return self._core.loan(nbytes, tag, timeout, None)

    @overload
    def loan_to(
        self, client: PeerId | Message, nbytes: int, *, tag: int = 0, timeout: None = None
    ) -> Loan: ...
    @overload
    def loan_to(
        self, client: PeerId | Message, nbytes: int, *, tag: int = 0, timeout: float
    ) -> Loan | None: ...
    def loan_to(
        self, client: PeerId | Message, nbytes: int, *, tag: int = 0, timeout: float | None = None
    ) -> Loan | None:
        """Server only: loan() for a reply to one client."""
        return self._core.loan(nbytes, tag, timeout, _peer(client))

    # --- reading --------------------------------------------------------------------------

    @overload
    def read(self, kind: None = None, *, timeout: None = None) -> Message: ...
    @overload
    def read(self, kind: None = None, *, timeout: float) -> Message | None: ...
    @overload
    def read(self, kind: type[_T], *, timeout: None = None) -> _T: ...
    @overload
    def read(self, kind: type[_T], *, timeout: float) -> _T | None: ...
    @overload
    def read(self, kind: object, *, timeout: float | None = None) -> Any: ...
    def read(self, kind: Any = None, *, timeout: float | None = None) -> Any:
        """Wait for the next message and return it as ``kind``.

        kind:
            None: a Message (bytes plus tag, sender, seq, missed).
            bytes, bytearray, str (UTF-8): the payload, any size.
            a ctypes type (c_double, a Structure, ...): exactly its size.
            a struct.Struct: exactly its size, unpacked to a tuple.
            a numpy type or dtype (numpy.float32, numpy.dtype([...])): one item.

        Returns None if ``timeout`` seconds pass first. A message whose size does not fit
        ``kind`` raises TypeMismatch and is not consumed. Pair and client sockets raise
        PeerLost once their peer is gone and nothing is left to read.
        """
        self._check_not_listening()
        return self._read(kind, timeout)

    @overload
    def try_read(self, kind: None = None) -> Message | None: ...
    @overload
    def try_read(self, kind: type[_T]) -> _T | None: ...
    @overload
    def try_read(self, kind: object) -> Any: ...
    def try_read(self, kind: Any = None) -> Any:
        """Return the next message only if one is already waiting, else None."""
        self._check_not_listening()
        return self._read(kind, 0.0)

    @overload
    def read_array(  # type: ignore[overload-overlap]  # ctypes types are also DTypeLike
        self, dtype: type[_C], *, timeout: float | None = None
    ) -> ctypes.Array[_C]: ...
    @overload
    def read_array(
        self, dtype: npt.DTypeLike, *, timeout: float | None = None
    ) -> npt.NDArray[Any]: ...
    def read_array(self, dtype: Any, *, timeout: float | None = None) -> Any:
        """Read a message as an array: a numpy array for numpy dtypes, a ctypes array for
        ctypes types. The size must be a multiple of the item size (else TypeMismatch, and
        the message is not consumed). The array owns its memory and is writable."""
        self._check_not_listening()
        decoder = _decoder(dtype, array=True)
        result = self._core.read(
            timeout, decoder.unit, decoder.exact, decoder.name, decoder.writable
        )
        return None if result is None else decoder.convert(result[0])

    @overload
    def read_view(self, *, timeout: None = None) -> View: ...
    @overload
    def read_view(self, *, timeout: float) -> View | None: ...
    def read_view(self, *, timeout: float | None = None) -> View | None:
        """Zero-copy read: the next message, still in shared memory.

        ::

            with sock.read_view() as view:
                frame = numpy.frombuffer(view, numpy.uint8)  # no copy
                process(frame)
            # released here: the message counts as read

        One view per socket at a time. With OnFull.DROP_OLDEST a fast writer may overwrite
        the data while you hold it: check ``view.intact()`` after using it.
        """
        self._check_not_listening()
        return self._core.read_view(timeout)

    def try_read_view(self) -> View | None:
        """read_view() only if a message is already waiting."""
        self._check_not_listening()
        return self._core.read_view(0.0)

    def poll(self, timeout: float | None = 0.0) -> bool:
        """True when unread data is waiting (may be spuriously true). Never consumes."""
        return self._core.poll(timeout)

    def poll_send(self, nbytes: int, timeout: float | None = 0.0) -> bool:
        """True when a message of ``nbytes`` would fit now (may be spuriously true)."""
        return self._core.poll_send(nbytes, timeout, None)

    def poll_send_to(
        self, client: PeerId | Message, nbytes: int, timeout: float | None = 0.0
    ) -> bool:
        """Server only: poll_send() for a reply to one client."""
        return self._core.poll_send(nbytes, timeout, _peer(client))

    def __iter__(self) -> Iterator[Message]:
        """Messages as they arrive, until the socket is shut down."""
        try:
            while True:
                yield self.read()
        except Closed:
            return

    def _read(self, kind: Any, timeout: float | None) -> Any:
        if kind is None:
            return _message(self._core.read(timeout))
        decoder = _decoder(kind)
        result = self._core.read(
            timeout, decoder.unit, decoder.exact, decoder.name, decoder.writable
        )
        return None if result is None else decoder.convert(result[0])

    def _check_not_listening(self) -> None:
        listener = self._listener
        if listener is not None and listener.thread.is_alive():
            raise UsageError(
                "shmsock: this socket is listening with on_message(), so messages go to the "
                "callback. Call stop_listening() before reading directly."
            )

    # --- asyncio --------------------------------------------------------------------------

    @overload
    async def read_async(self, kind: None = None) -> Message: ...
    @overload
    async def read_async(self, kind: type[_T]) -> _T: ...
    @overload
    async def read_async(self, kind: object) -> Any: ...
    async def read_async(self, kind: Any = None) -> Any:
        """``await`` the next message (same ``kind`` values as read()).

        Waiting happens on a worker thread; the message itself is taken on the event loop's
        thread, so cancelling never loses a message.
        """
        self._check_not_listening()
        while True:
            result = self._read(kind, 0.0)
            if result is not None:
                return result
            await self._wait(self._core.poll, _ASYNC_SLICE)

    async def read_array_async(self, dtype: Any) -> Any:
        """``await`` the next message as an array (see read_array())."""
        self._check_not_listening()
        while True:
            result = self.read_array(dtype, timeout=0.0)
            if result is not None:
                return result
            await self._wait(self._core.poll, _ASYNC_SLICE)

    async def send_async(self, data: Sendable, *, tag: int = 0) -> None:
        """``await`` until the message is sent (only ever waits with OnFull.BLOCK).

        If the coroutine is cancelled while waiting, nothing is sent.
        """
        await self._send_async(data, tag, None)

    async def send_to_async(
        self, client: PeerId | Message, data: Sendable, *, tag: int = 0
    ) -> None:
        """Server only: ``await`` send_to()."""
        await self._send_async(data, tag, _peer(client))

    async def _send_async(self, data: Sendable, tag: int, to: PeerId | None) -> None:
        nbytes: int | None = None
        while not self._core.send(data, tag, 0.0, to):
            if nbytes is None:
                nbytes = _nbytes(data)
            await self._wait(self._core.poll_send, nbytes, _ASYNC_SLICE, to)

    def __aiter__(self) -> AsyncIterator[Message]:
        """``async for message in sock``: messages until the socket is shut down."""
        return self._messages_async()

    async def _messages_async(self) -> AsyncIterator[Message]:
        try:
            while True:
                yield await self.read_async()
        except Closed:
            return

    async def _wait(self, wait: Callable[..., bool], *args: Any) -> None:
        """Run one bounded wait (poll / poll_send) on this socket's worker threads, so the
        event loop keeps running. Raises Closed once the socket is shut down."""
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(self._waiter(), wait, *args)
        except RuntimeError:
            # shutdown() on another thread stopped the pool between _waiter() and submit.
            if self._core.is_open:
                raise
            raise self._closed_error() from None

    def _waiter(self) -> ThreadPoolExecutor:
        with self._lock:
            if self._executor is None:
                if not self._core.is_open:
                    raise self._closed_error()
                self._executor = ThreadPoolExecutor(
                    max_workers=4, thread_name_prefix=f"shmsock-{self._core.name}"
                )
            return self._executor

    def _closed_error(self) -> Closed:
        return Closed(f"shmsock: the socket on '{self._core.name}' was shut down")

    # --- callback listener ----------------------------------------------------------------

    def on_message(
        self,
        callback: Callable[[Any], object],
        on_error: Callable[[BaseException], object] | None = None,
        *,
        kind: Any = None,
    ) -> None:
        """Call ``callback(message)`` on a background thread for every message.

        ``kind`` decodes messages like read(kind) (default: Message). Errors (PeerLost,
        exceptions raised by the callback, messages that don't fit ``kind``) go to
        ``on_error`` and listening continues. Without ``on_error``, PeerLost is ignored and
        any other error is logged and stops the listener. While listening, read() raises
        UsageError.
        """
        if not callable(callback):
            raise UsageError("shmsock: on_message() needs a callable")
        if not self._core.is_open:
            raise self._closed_error()
        with self._lock:
            if self._listener is not None and self._listener.thread.is_alive():
                raise UsageError(
                    "shmsock: this socket is already listening; call stop_listening() first"
                )
            if kind is not None:
                _decoder(kind)  # reject unsupported kinds now, not on the listener thread
            self._listener = _Listener(self, callback, on_error, kind)
            self._listener.thread.start()

    def stop_listening(self) -> None:
        """Stop the listener thread and wait for it (unless called from the callback)."""
        with self._lock:
            listener, self._listener = self._listener, None
        if listener is None:
            return
        listener.stop.set()
        if threading.current_thread() is not listener.thread and listener.thread.is_alive():
            listener.thread.join()

    @property
    def listening(self) -> bool:
        """True while an on_message() listener is running."""
        listener = self._listener
        return listener is not None and listener.thread.is_alive()

    # --- lifetime -------------------------------------------------------------------------

    def shutdown(self) -> None:
        """Leave the channel: stop the listener, wake blocked calls (they raise Closed) and
        free this socket's place. The last socket to leave removes the channel. Safe to call
        more than once."""
        core = getattr(self, "_core", None)
        if core is None:  # __init__ failed
            return
        core.shutdown()
        self.stop_listening()
        with self._lock:
            executor, self._executor = self._executor, None
        if executor is not None:
            # Queued waits still run: they find the socket closed and raise Closed in their
            # coroutines. Cancelling them would surface as CancelledError instead.
            executor.shutdown(wait=False)
        _open_sockets.discard(self)

    close = shutdown

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.shutdown()

    def __del__(self) -> None:
        with contextlib.suppress(Exception):  # never raise from a finalizer
            self.shutdown()

    # --- information ----------------------------------------------------------------------

    @property
    def is_open(self) -> bool:
        return self._core.is_open

    @property
    def name(self) -> str:
        return self._core.name

    @property
    def role(self) -> Role:
        return self._core.role

    @property
    def pattern(self) -> Pattern:
        return self._core.pattern

    @property
    def id(self) -> PeerId:
        """This socket's id on the channel (what receivers see as Message.sender)."""
        return self._core.id

    @property
    def capacity(self) -> int:
        """Bytes per ring buffer."""
        return self._core.capacity

    @property
    def max_message_size(self) -> int:
        return self._core.max_message_size

    @property
    def on_full(self) -> OnFull:
        return self._core.on_full

    def peers(self) -> list[PeerInfo]:
        """Everyone currently on the channel, including this socket."""
        return self._core.peers()

    def stats(self) -> Stats:
        """Counters of this socket since setup()."""
        return self._core.stats()

    def __repr__(self) -> str:
        state = "open" if self._core.is_open else "closed"
        return f"<shmsock.Socket {self._core.name!r} {self._core.role.name} {state}>"


class _Listener:
    """The thread behind Socket.on_message(). It holds the C++ socket, not the Socket, so
    a Socket that is no longer referenced is still shut down by its finalizer."""

    def __init__(
        self,
        owner: Socket,
        callback: Callable[[Any], object],
        on_error: Callable[[BaseException], object] | None,
        kind: Any,
    ) -> None:
        self.core = owner._core
        self.callback = callback
        self.on_error = on_error
        self.kind = kind
        self.stop = threading.Event()
        self.thread = threading.Thread(
            target=self._run, name=f"shmsock-listener-{self.core.name}", daemon=True
        )

    def _read(self) -> Any:
        if self.kind is None:
            return _message(self.core.read(_LISTEN_SLICE))
        decoder = _decoder(self.kind)
        result = self.core.read(
            _LISTEN_SLICE, decoder.unit, decoder.exact, decoder.name, decoder.writable
        )
        return None if result is None else decoder.convert(result[0])

    def _run(self) -> None:
        while not self.stop.is_set():
            try:
                message = self._read()
            except Closed:
                return
            except PeerLost as exc:
                if self.on_error is not None and not self._report(exc):
                    return
                continue
            except TypeMismatch as exc:
                if not self._report(exc):
                    return
                self.core.read(0.0)  # skip the message that does not fit
                continue
            except Exception as exc:
                if not self._report(exc):
                    return
                continue
            if message is None:
                continue
            try:
                self.callback(message)
            except Exception as exc:
                if not self._report(exc):
                    return

    def _report(self, exc: BaseException) -> bool:
        """Hand an error to on_error. Returns False if the listener should stop."""
        if self.on_error is None:
            _log.error("shmsock: listener on '%s' stopped: %s", self.core.name, exc, exc_info=exc)
            return False
        try:
            self.on_error(exc)
        except Exception:
            _log.exception("shmsock: on_error raised; the listener on '%s' stopped", self.core.name)
            return False
        return True


def setup(
    name: str,
    role: Role | str,
    *,
    capacity: int = 0,
    on_full: OnFull | str | None = None,
    max_peers: int = 0,
    permissions: int = 0o600,
    spin: float = 20e-6,
) -> Socket:
    """Connect to (or create) the channel ``name`` with the given role. See Socket."""
    return Socket(
        name,
        role,
        capacity=capacity,
        on_full=on_full,
        max_peers=max_peers,
        permissions=permissions,
        spin=spin,
    )


# --------------------------------------------------------------------------------------------
# Inspection
# --------------------------------------------------------------------------------------------


def list_channels() -> list[str]:
    """Names of all channels on this machine."""
    return _core.list_channels()


def channel_info(name: str) -> ChannelInfo | None:
    """Snapshot of a channel without joining it, or None if it does not exist."""
    return _core.channel_info(name)


def peek_channel(name: str, max_messages: int = 16) -> list[PeekedMessage]:
    """Copies of up to ``max_messages`` buffered messages per ring, without consuming them:
    the unread ones for pair, queue and server channels, the newest ones for pub/sub."""
    return [
        PeekedMessage(ring, Message(*fields))
        for ring, fields in _core.peek_channel(name, max_messages)
    ]


def remove_channel(name: str) -> bool:
    """Remove a channel's name now (connected sockets keep working privately)."""
    return _core.remove_channel(name)


def remove_stale_channels() -> int:
    """Remove every channel whose processes all died. Returns how many were removed."""
    return _core.remove_stale_channels()


def shm_directory() -> str:
    """Directory holding the shared-memory objects (/dev/shm)."""
    return _core.shm_directory()
