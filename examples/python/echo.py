# SPDX-License-Identifier: MIT
"""A request/reply server: clients send text, the server answers in upper case.
Talks to the C++ example as well.

    python examples/python/echo.py server
    python examples/python/echo.py client "hello there"    (from as many terminals as you like)
"""

from __future__ import annotations

import sys

import shmsock

CHANNEL = "example-echo"


def serve() -> None:
    with shmsock.setup(CHANNEL, "server") as server:
        print(f"serving {CHANNEL!r} (Ctrl+C stops)")
        for request in server:
            try:
                server.send_to(request, request.text.upper())  # routed to the client that asked
            except shmsock.PeerLost:
                print("client left before we answered")


def ask(text: str) -> int:
    with shmsock.setup(CHANNEL, "client") as client:
        client.send(text)
        reply = client.read(str, timeout=2)
        if reply is None:
            print("no reply within 2 s: is the server running?", file=sys.stderr)
            return 1
        print(reply)
        return 0


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        if mode == "server":
            serve()
            return 0
        if mode == "client" and len(sys.argv) > 2:
            return ask(" ".join(sys.argv[2:]))
    except KeyboardInterrupt:
        return 0
    except shmsock.Error as error:
        print(error, file=sys.stderr)
        return 1
    print(f"usage: {sys.argv[0]} server | client <text>", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
