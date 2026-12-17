# SPDX-License-Identifier: MIT
"""Shared fixtures: unique channel names, cleanup, and helpers to run code in other processes."""

from __future__ import annotations

import itertools
import os
import shutil
import subprocess
import sys
import sysconfig
import textwrap
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

import shmsock

_counter = itertools.count()


@pytest.fixture
def channel(request: pytest.FixtureRequest) -> Iterator[str]:
    """A channel name no other test uses. Whatever is left of it is removed afterwards."""
    test = "".join(c if c.isalnum() else "-" for c in request.node.name)[:60]
    name = f"pytest-{os.getpid()}-{next(_counter)}-{test}"
    yield name
    shmsock.remove_channel(name)


def run_python(code: str, *args: str, timeout: float = 30) -> subprocess.CompletedProcess[str]:
    """Run a Python snippet in a fresh interpreter (another process) and wait for it."""
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code), *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def start_python(code: str, *args: str) -> subprocess.Popen[str]:
    """Start a Python snippet in another process without waiting for it."""
    return subprocess.Popen(
        [sys.executable, "-c", textwrap.dedent(code), *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def eventually(condition: Callable[[], bool], timeout: float = 5.0) -> bool:
    """Poll `condition` until it holds or `timeout` seconds pass."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.01)
    return condition()


def _find_cli() -> str | None:
    scripts = Path(sysconfig.get_path("scripts")) / "shmsock"
    if scripts.is_file():
        return str(scripts)
    return shutil.which("shmsock")


@pytest.fixture(scope="session")
def cli() -> str:
    """Path of the C++ command-line tool (installed with the package)."""
    path = _find_cli()
    if path is None:
        pytest.skip("the shmsock command-line tool is not installed")
    return path
