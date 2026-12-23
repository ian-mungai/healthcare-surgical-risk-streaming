"""Finite local programs for the native session check of ``tests/fast/test_cleanup_engine.py``: a root that keeps two members of its session in process groups
of their own, one of which (the peer) starts a helper when the test says so and ends. Every program waits for a marker file of the test and ends by itself at
its cap, so that none is signalled."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path


def wait_marker(marker: Path) -> None:
    end = time.monotonic() + 6
    while not marker.exists():
        if time.monotonic() >= end:
            raise TimeoutError(marker.name)
        time.sleep(0.01)


def argv(role: str, folder: Path) -> list[str]:
    return [sys.executable, "-I", "-B", str(Path(__file__)), role, str(folder)]


def root(folder: Path) -> None:
    leader = subprocess.Popen(argv("leader", folder), process_group=0)  # noqa: S603 - bounded, scratch-only stand-in
    peer = subprocess.Popen(argv("peer", folder), process_group=leader.pid)  # noqa: S603 - bounded, same-session stand-in
    leader.wait(timeout=6)
    (folder / "ready").write_text(f"{leader.pid} {peer.pid}")
    wait_marker(folder / "done")


def peer(folder: Path) -> None:
    (folder / "peer").touch()
    wait_marker(folder / "leave_peer")
    subprocess.Popen(argv("helper", folder))  # noqa: S603 - inherited subgroup, self-exits after the bounded marker wait


def helper(folder: Path) -> None:
    (folder / "helper").write_text(str(os.getpid()))
    wait_marker(folder / "done")


def main() -> None:
    role, name = sys.argv[1:]
    folder = Path(name)
    if role == "leader":
        wait_marker(folder / "peer")
    else:
        {"root": root, "peer": peer, "helper": helper}[role](folder)


if __name__ == "__main__":
    main()
