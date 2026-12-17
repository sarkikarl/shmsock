"""shmsock C++ core. Use the `shmsock` package instead of importing this directly."""

import enum
from types import TracebackType

from typing_extensions import Buffer, Self

__version__: str

# --- exceptions -------------------------------------------------------------------------------

class Error(Exception):
    """Base class of every shmsock error."""

class ConfigError(Error, ValueError):
    """Invalid channel name or options, or options that conflict with the existing channel."""

class ChannelFull(Error):
    """The channel has no room for this role."""

class UsageError(Error):
    """The call does not fit the socket's role or state."""

class Closed(Error):
    """The socket has been shut down."""

class PeerLost(Error, ConnectionError):
    """The other end went away. Earlier messages are delivered first."""

class MessageTooLarge(Error, ValueError):
    """The message can never fit the channel's ring buffer."""

class TypeMismatch(Error, ValueError):
    """read(kind) got a message whose size does not fit kind. The message is not consumed."""

class SystemCallError(Error, OSError):
    """An operating-system call failed (errno is set)."""

# --- enums and value types --------------------------------------------------------------------

class Role(enum.Enum):
    """What a socket does on its channel. The role decides the pattern."""

    PAIR = 1
    PUBLISHER = 2
    SUBSCRIBER = 3
    SERVER = 4
    CLIENT = 5
    QUEUE_WRITER = 6
    QUEUE_READER = 7

class Pattern(enum.Enum):
    """The shape of a channel."""

    PAIR = 1
    PUB_SUB = 2
    SERVER = 3
    QUEUE = 4

class OnFull(enum.Enum):
    """What a sender does when the ring buffer is full."""

    BLOCK = 1
    DROP_OLDEST = 2

def pattern_of(role: Role) -> Pattern:
    """The pattern a role belongs to."""

class PeerId:
    """Identifies one participant of a channel over time."""

    def __init__(self, slot: int = 0, generation: int = 0) -> None: ...
    @property
    def slot(self) -> int: ...
    @property
    def generation(self) -> int:
        """0 means 'no peer'."""
    @property
    def value(self) -> int:
        """Both fields packed into one int."""
    @property
    def valid(self) -> bool: ...
    @staticmethod
    def from_value(value: int) -> PeerId: ...
    def __eq__(self, other: object, /) -> bool: ...
    def __hash__(self) -> int: ...

class PeerInfo:
    """One participant of a channel."""

    @property
    def id(self) -> PeerId: ...
    @property
    def role(self) -> Role: ...
    @property
    def pid(self) -> int: ...
    @property
    def alive(self) -> bool: ...
    @property
    def sent(self) -> int: ...
    @property
    def received(self) -> int: ...
    @property
    def missed(self) -> int: ...

class Stats:
    """Counters of one socket since setup()."""

    @property
    def sent(self) -> int: ...
    @property
    def received(self) -> int: ...
    @property
    def missed(self) -> int: ...
    @property
    def bytes_sent(self) -> int: ...
    @property
    def bytes_received(self) -> int: ...

class RingInfo:
    """State of one ring buffer."""

    @property
    def head(self) -> int: ...
    @property
    def tail(self) -> int: ...
    @property
    def used(self) -> int: ...
    @property
    def messages(self) -> int: ...
    @property
    def consumer_cursor(self) -> int: ...

class ChannelInfo:
    """Snapshot of a channel."""

    @property
    def name(self) -> str: ...
    @property
    def path(self) -> str: ...
    @property
    def pattern(self) -> Pattern: ...
    @property
    def on_full(self) -> OnFull: ...
    @property
    def capacity(self) -> int: ...
    @property
    def max_peers(self) -> int: ...
    @property
    def file_bytes(self) -> int: ...
    @property
    def permissions(self) -> int: ...
    @property
    def creator_pid(self) -> int: ...
    @property
    def peers(self) -> list[PeerInfo]: ...
    @property
    def rings(self) -> list[RingInfo]: ...
    @property
    def stale(self) -> bool: ...

# --- zero-copy handles ------------------------------------------------------------------------

class View(Buffer):
    """A message still in shared memory, exposed read-only through the buffer protocol."""

    def __buffer__(self, flags: int, /) -> memoryview: ...
    @property
    def nbytes(self) -> int: ...
    def __len__(self) -> int: ...
    @property
    def tag(self) -> int: ...
    @property
    def sender(self) -> PeerId: ...
    @property
    def seq(self) -> int: ...
    @property
    def missed(self) -> int: ...
    @property
    def released(self) -> bool: ...
    def intact(self) -> bool:
        """False if a DropOldest writer overwrote the message while the view was held."""
    def release(self) -> None:
        """Mark the message as read."""
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...
    def __bytes__(self) -> bytes: ...

class Loan(Buffer):
    """Room reserved in shared memory, exposed writable through the buffer protocol."""

    def __buffer__(self, flags: int, /) -> memoryview: ...
    @property
    def nbytes(self) -> int: ...
    def __len__(self) -> int: ...
    @property
    def done(self) -> bool:
        """True once committed or aborted."""
    def commit(self, used: int | None = None) -> None:
        """Publish the first `used` bytes (default: all of them)."""
    def abort(self) -> None:
        """Give the room back; nothing is sent."""
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Commit on success, abort if the block raised."""

# --- socket -----------------------------------------------------------------------------------

_Payload = bytes | bytearray

class Socket:
    """Low-level socket. Use shmsock.Socket / shmsock.setup()."""

    def __init__(
        self,
        name: str,
        role: Role,
        capacity: int = 0,
        on_full: OnFull | None = None,
        max_peers: int = 0,
        permissions: int = 0o600,
        spin: float = 20e-6,
    ) -> None: ...
    def send(
        self,
        data: Buffer | str,
        tag: int = 0,
        timeout: float | None = None,
        to: PeerId | None = None,
    ) -> bool: ...
    def loan(
        self,
        nbytes: int,
        tag: int = 0,
        timeout: float | None = None,
        to: PeerId | None = None,
    ) -> Loan | None: ...
    def read(
        self,
        timeout: float | None = None,
        unit: int = 1,
        exact: bool = False,
        type_name: str = "bytes",
        writable: bool = False,
    ) -> tuple[_Payload, int, PeerId, int, int] | None:
        """Read one message as (payload, tag, sender, seq, missed), or None on timeout."""
    def read_view(self, timeout: float | None = None) -> View | None: ...
    def poll(self, timeout: float | None = 0.0) -> bool: ...
    def poll_send(
        self, nbytes: int, timeout: float | None = 0.0, to: PeerId | None = None
    ) -> bool: ...
    def shutdown(self) -> None: ...
    @property
    def is_open(self) -> bool: ...
    @property
    def name(self) -> str: ...
    @property
    def role(self) -> Role: ...
    @property
    def pattern(self) -> Pattern: ...
    @property
    def id(self) -> PeerId: ...
    @property
    def capacity(self) -> int: ...
    @property
    def max_message_size(self) -> int: ...
    @property
    def on_full(self) -> OnFull: ...
    def peers(self) -> list[PeerInfo]: ...
    def stats(self) -> Stats: ...

# --- inspection -------------------------------------------------------------------------------

def list_channels() -> list[str]: ...
def channel_info(name: str) -> ChannelInfo | None: ...
def peek_channel(
    name: str, max_messages: int = 16
) -> list[tuple[int, tuple[bytes, int, PeerId, int, int]]]: ...
def remove_channel(name: str) -> bool: ...
def remove_stale_channels() -> int: ...
def shm_directory() -> str: ...
