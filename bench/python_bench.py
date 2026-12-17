# SPDX-License-Identifier: MIT
"""Python benchmark: latency and throughput between two Python processes.

    python bench/python_bench.py            (after `pip install .`)

Prints Markdown tables like bench/shmsock_bench.cpp does for C++.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import statistics
import sys
import time

import shmsock


def _echo(name: str, rounds: int) -> None:
    with shmsock.setup(name, "pair") as pong:
        for _ in range(rounds):
            pong.send(pong.read(bytes))


def latency(size: int, rounds: int) -> tuple[float, float]:
    name = f"pybench-{os.getpid()}-latency"
    with shmsock.setup(name, "pair") as ping:
        child = mp.Process(target=_echo, args=(name, rounds))
        child.start()
        payload = bytes(size)
        samples = []
        for _ in range(rounds):
            start = time.perf_counter_ns()
            ping.send(payload)
            ping.read(bytes)
            samples.append(time.perf_counter_ns() - start)
        child.join()
    samples.sort()
    one_way_us = [s / 2 / 1000 for s in samples]
    return statistics.median(one_way_us), one_way_us[int(0.99 * (len(one_way_us) - 1))]


def _produce(name: str, size: int, count: int) -> None:
    with shmsock.setup(name, "queue-writer") as writer:
        payload = bytes(size)
        for _ in range(count):
            writer.send(payload)


def throughput(size: int, count: int) -> float:
    name = f"pybench-{os.getpid()}-throughput"
    with shmsock.setup(name, "queue-reader", capacity=8 << 20) as reader:
        child = mp.Process(target=_produce, args=(name, size, count))
        child.start()
        reader.read(bytes)
        start = time.perf_counter()
        for _ in range(count - 1):
            reader.read(bytes)
        elapsed = time.perf_counter() - start
        child.join()
    return (count - 1) / elapsed


def main() -> int:
    mp.set_start_method("spawn")
    quick = "--quick" in sys.argv
    rounds = 20_000 if quick else 100_000
    print(f"Python {sys.version.split()[0]}, shmsock {shmsock.__version__}\n")
    print("| message | one-way p50 | p99 | throughput |")
    print("|---|---|---|---|")
    for size in (8, 1024, 65536):
        p50, p99 = latency(size, rounds)
        rate = throughput(size, rounds * 5)
        label = f"{size // 1024} KiB" if size >= 1024 else f"{size} B"
        print(f"| {label} | {p50:.2f} us | {p99:.2f} us | {rate / 1e6:.2f} M msgs/s |")
    return 0


if __name__ == "__main__":
    sys.exit(main())
