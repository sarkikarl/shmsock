# SPDX-License-Identifier: MIT
# Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
"""shmsock: shared-memory sockets for Linux.

Fast message passing between processes, in C++ and Python alike::

    import shmsock

    pub = shmsock.setup("telemetry", "publisher")
    pub.send(b"hello")

    sub = shmsock.setup("telemetry", "subscriber")
    message = sub.read()  # Message(data=b"hello", ...)

    sub.shutdown()  # or use `with shmsock.setup(...) as sub:`

Channels come in four patterns, chosen by the role: pair (Role.PAIR), pub/sub
(PUBLISHER / SUBSCRIBER), server/client (SERVER / CLIENT) and queue (QUEUE_WRITER /
QUEUE_READER). See https://github.com/sarkikarl/shmsock for the full guide.
"""

from ._core import (
    ChannelFull,
    ChannelInfo,
    Closed,
    ConfigError,
    Error,
    Loan,
    MessageTooLarge,
    OnFull,
    Pattern,
    PeerId,
    PeerInfo,
    PeerLost,
    RingInfo,
    Role,
    Stats,
    SystemCallError,
    TypeMismatch,
    UsageError,
    View,
    __version__,
    pattern_of,
)
from ._socket import (
    Message,
    PeekedMessage,
    Socket,
    channel_info,
    list_channels,
    peek_channel,
    remove_channel,
    remove_stale_channels,
    setup,
    shm_directory,
)

__all__ = [
    "ChannelFull",
    "ChannelInfo",
    "Closed",
    "ConfigError",
    "Error",
    "Loan",
    "Message",
    "MessageTooLarge",
    "OnFull",
    "Pattern",
    "PeekedMessage",
    "PeerId",
    "PeerInfo",
    "PeerLost",
    "RingInfo",
    "Role",
    "Socket",
    "Stats",
    "SystemCallError",
    "TypeMismatch",
    "UsageError",
    "View",
    "__version__",
    "channel_info",
    "list_channels",
    "pattern_of",
    "peek_channel",
    "remove_channel",
    "remove_stale_channels",
    "setup",
    "shm_directory",
]
