# SPDX-License-Identifier: MIT
"""Stream 1080p RGB frames (6 MB each) without copying them, using numpy.

The camera fills frames directly in shared memory (a Loan); viewers look at them in place
(a View). Compatible with examples/cpp/zero_copy_frames.cpp: mix C++ and Python freely.

    python examples/python/frames.py camera
    python examples/python/frames.py viewer       (start several)
"""

from __future__ import annotations

import contextlib
import sys
import time

import numpy as np

import shmsock

CHANNEL = "example-frames"
WIDTH, HEIGHT = 1920, 1080
HEADER = np.dtype([("number", "<u8"), ("width", "<u4"), ("height", "<u4")])  # 16 bytes
FRAME_BYTES = HEADER.itemsize + WIDTH * HEIGHT * 3


def channel() -> shmsock.Socket:
    return shmsock.setup(
        CHANNEL,
        "publisher",
        capacity=4 * FRAME_BYTES,  # room for about 4 frames
        on_full="drop-oldest",  # a slow viewer skips frames, the camera never waits
    )


def camera() -> None:
    with channel() as pub:
        print(f"camera: publishing {WIDTH}x{HEIGHT} frames at 60 fps (Ctrl+C stops)")
        number = 0
        while True:
            with pub.loan(FRAME_BYTES) as loan:  # committed when the block ends
                header = np.frombuffer(loan, HEADER, count=1)
                header[0] = (number, WIDTH, HEIGHT)
                pixels = np.frombuffer(loan, np.uint8, offset=HEADER.itemsize)
                pixels.reshape(HEIGHT, WIDTH, 3)[:] = number & 0xFF  # "render" in place
                del header, pixels  # done with the shared memory before the commit
            number += 1
            time.sleep(1 / 60)


def viewer() -> None:
    with shmsock.setup(CHANNEL, "subscriber") as sub:
        print("viewer: waiting for frames (Ctrl+C stops)")
        frames = skipped = 0
        window = time.monotonic()
        while True:
            view = sub.read_view(timeout=0.2)
            if view is None:
                continue
            with view:
                header = np.frombuffer(view, HEADER, count=1)[0]
                pixels = np.frombuffer(view, np.uint8, offset=HEADER.itemsize)
                image = pixels.reshape(int(header["height"]), int(header["width"]), 3)
                ok = int(image[0, 0, 0]) == int(header["number"]) & 0xFF
                ok = ok and view.intact()  # DropOldest: the camera may have overwritten it
                skipped += view.missed
                if not ok:
                    print(f"frame {int(header['number'])} was overwritten while we looked at it")
                del header, pixels, image
            frames += 1
            if time.monotonic() - window > 1:
                print(
                    f"{frames} fps, {skipped} frames skipped so far, "
                    f"{frames * FRAME_BYTES / 1e6:.1f} MB/s without copying"
                )
                frames = 0
                window = time.monotonic()


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode not in ("camera", "viewer"):
        print(f"usage: {sys.argv[0]} camera|viewer", file=sys.stderr)
        return 2
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl+C is how these stop
        camera() if mode == "camera" else viewer()
    return 0


if __name__ == "__main__":
    sys.exit(main())
