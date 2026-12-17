# SPDX-License-Identifier: MIT
# Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
"""``python -m shmsock ...`` runs the ``shmsock`` command-line tool installed with the package."""

from __future__ import annotations

import os
import shutil
import sys
import sysconfig
from pathlib import Path


def _find_tool() -> Path | None:
    candidates = [Path(sysconfig.get_path("scripts")) / "shmsock"]
    user_scheme = f"{os.name}_user"
    if user_scheme in sysconfig.get_scheme_names():
        candidates.append(Path(sysconfig.get_path("scripts", user_scheme)) / "shmsock")
    found = shutil.which("shmsock")
    if found:
        candidates.append(Path(found))
    return next((c for c in candidates if c.is_file() and os.access(c, os.X_OK)), None)


def main() -> int:
    tool = _find_tool()
    if tool is not None:
        os.execv(tool, [str(tool), *sys.argv[1:]])  # noqa: S606 - replace this process
    print(
        "shmsock: the command-line tool was not found next to this Python. "
        "It is installed by `pip install shmsock`, or built by CMake as build/tools/shmsock.",
        file=sys.stderr,
    )
    return 2


if __name__ == "__main__":
    sys.exit(main())
