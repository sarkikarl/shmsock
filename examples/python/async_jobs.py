# SPDX-License-Identifier: MIT
"""asyncio: worker coroutines send jobs into a queue, one consumer collects the results.

    python examples/python/async_jobs.py

Every coroutine runs on one event loop; waiting for shared memory never blocks the loop.
The queue could just as well be fed by other processes (in Python or C++).
"""

from __future__ import annotations

import asyncio
import ctypes
import os

import shmsock

CHANNEL = f"example-jobs-{os.getpid()}"


class Result(ctypes.Structure):
    _fields_ = (("worker", ctypes.c_uint32), ("job", ctypes.c_uint32), ("square", ctypes.c_uint64))


async def worker(number: int, jobs: int) -> None:
    with shmsock.setup(CHANNEL, "queue-writer") as queue:
        for job in range(jobs):
            await queue.send_async(Result(number, job, job * job))
            await asyncio.sleep(0)  # let the others run


async def main() -> None:
    workers, jobs = 4, 1000
    with shmsock.setup(CHANNEL, "queue-reader", capacity=4096) as results:
        tasks = [asyncio.create_task(worker(n, jobs)) for n in range(workers)]
        totals = [0] * workers
        for _ in range(workers * jobs):
            result = await results.read_async(Result)
            totals[result.worker] += result.square
        await asyncio.gather(*tasks)
    expected = sum(j * j for j in range(jobs))
    for n, total in enumerate(totals):
        print(f"worker {n}: sum of squares {total} {'ok' if total == expected else 'WRONG'}")


if __name__ == "__main__":
    asyncio.run(main())
