# SPDX-License-Identifier: MIT
"""Two-way chat between two terminals over a pair channel; talks to the C++ example as well.

    terminal 1:  python examples/python/chat.py alice
    terminal 2:  python examples/python/chat.py bob       (or ./build/examples/cpp/pair_chat bob)

Type a line and press Enter to send it. Ctrl+D quits.
"""

from __future__ import annotations

import sys

import shmsock


def show_error(error: BaseException) -> None:
    if isinstance(error, shmsock.PeerLost):
        print("* the other side left")
    else:
        print(f"* error: {error}", file=sys.stderr)


def main() -> int:
    me = sys.argv[1] if len(sys.argv) > 1 else "anonymous"
    try:
        # Either side may start first: the first one creates the channel.
        with shmsock.setup("example-chat", "pair") as chat:
            # Incoming lines arrive on a background thread.
            chat.on_message(lambda message: print(message.text), show_error)
            print(f"connected as {me} - type away (Ctrl+D quits)")
            for line in sys.stdin:
                chat.send(f"{me}: {line.rstrip()}")
    except shmsock.Error as error:
        print(error, file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
