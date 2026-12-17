# Contributing to shmsock

Thanks for helping! Bug reports, fixes, docs and benchmarks on other hardware are all welcome.

## Reporting a bug

Open an issue with the shmsock version, kernel (`uname -r`), compiler or Python version, a
minimal program that shows the problem, and what you expected. `shmsock info <channel>`
output helps a lot for anything involving a live channel.

## Development setup

```bash
git clone https://github.com/sarkikarl/shmsock.git && cd shmsock

# C++ (system GoogleTest: apt install libgtest-dev; or use the vcpkg presets with VCPKG_ROOT)
cmake --preset system && cmake --build --preset system && ctest --preset system

# Python
python3 -m venv .venv && source .venv/bin/activate   # activate it in every new terminal
pip install -e ".[dev]"
pytest
```

An editable install does not rebuild the C++ extension by itself: run
`pip install -e ".[dev]"` again after changing C++ code.

## Before you open a pull request

- **Tests**: add a test for every bug fix and feature. Run the C++ tests, the sanitizer
  presets (`system-asan`, `system-tsan`) for anything touching concurrency or shared memory,
  and `pytest`.
- **Format and lint**:
  ```bash
  clang-format -i $(git ls-files '*.cpp' '*.hpp')
  ruff format . && ruff check . && mypy
  ```
- **Shared-memory layout**: any change to the structs in `src/detail/layout.hpp` must bump
  `kLayoutVersion`, because old and new builds would otherwise read each other's memory
  wrongly. Explain memory-ordering decisions in comments; see `docs/design.md`.
- **Error messages** say what went wrong and how to fix it.
- **Commits** follow [Conventional Commits](https://www.conventionalcommits.org/):
  `feat:`, `fix:`, `perf:`, `docs:`, `test:`, `refactor:`, `chore:`; imperative subject of
  72 characters or fewer.

## Code style

- C++20, RAII, no raw `new`/`delete` outside deliberate cases, `-Wall -Wextra -Wpedantic
  -Wshadow -Wconversion` clean (CI builds with `-Werror`).
- Python: type hints everywhere (`mypy --strict`), `ruff` formatting, Python 3.10+.

By contributing you agree that your contributions are licensed under the MIT License.
