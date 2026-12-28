"""Fixtures for tests whose programs leave a process behind on purpose.

No fixture signals a process. A process that a test did not start itself (a descendant of a program that the code under test started) is not the test's to
signal: its process ID may be given to another process, and a later read of it cannot say whose it was. A process that a test starts itself is stopped and
confirmed by the cleanup engine (``cleanup_engine.start``, a context manager).

A leftover therefore ends by itself. It waits for the test's release file (``wait_for_release``) and ends when the test creates the file, or at its own cap,
so that a test that dies still leaves nothing for long. The test releases its leftovers and waits for the sessions that they run in to hold no process
(``Leftovers.end``). A session ID is the process ID of the program that the engine started, which the test knows, or a number that a leftover writes itself
(``os.getsid(0)``), so that no later read of a process ID gives it.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

from scripts import cleanup_engine

# The most that a leftover waits for its release file: 60 seconds in ticks of 0.05 seconds.
CAP_TICKS = 1200


def wait_for_release_shell(variable: str) -> str:
    """Shell text that waits until the file that the shell variable ``variable`` names exists, or for the cap."""
    return f'n=0; while [ ! -e "${variable}" ] && [ "$n" -lt {CAP_TICKS} ]; do sleep 0.05; n=$((n+1)); done'


def wait_for_release_python(release: Path) -> str:
    """Python text (whole lines) that waits until ``release`` exists, or for the cap."""
    return f"import pathlib, time\nfor _ in range({CAP_TICKS}):\n    if pathlib.Path({str(release)!r}).exists():\n        break\n    time.sleep(0.05)\n"


def alive(pid: int) -> bool:
    """Whether a process with this ID exists (``kill`` with signal 0, which signals nothing); one of another user counts as existing."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def session_empty(session: int, seconds: float) -> bool:
    """Whether the machine shows no process in the session within the deadline: two whole enumerations in a row (``cleanup_engine.session_members``) show
    none. An enumeration that is not whole is read again until the deadline, and a deadline that passes first gives ``False``."""
    deadline = time.monotonic() + seconds
    empty = 0
    while time.monotonic() < deadline:
        try:
            shown = bool(cleanup_engine.session_members(session, lambda: None))
        except cleanup_engine.Unreadable:
            shown = True
        empty = 0 if shown else empty + 1
        if empty == 2:
            return True
        time.sleep(0.05)
    return False


class OwnProcessError(AssertionError):
    """The file of a program's own process IDs names none or holds a line that is not one."""


def own_ids(path: Path) -> list[int]:
    """The process IDs that a program wrote to ``path``, one a line, in order: at least one, each a whole positive number, so that a program that never
    started cannot pass as gone. Reading them signals nothing."""
    lines = path.read_text().split()
    if not lines or not all(line.isdigit() and int(line) > 0 for line in lines):
        raise OwnProcessError("the file of the program's own process IDs names no process ID or holds another line")
    return [int(line) for line in lines]


def gone_within(path: Path, seconds: float) -> bool:
    """Whether every process named in the file has ended within the deadline, checked every 0.05 seconds with ``alive`` (which signals nothing)."""
    pids = own_ids(path)
    deadline = time.monotonic() + seconds
    while any(alive(pid) for pid in pids):
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)
    return True


class Leftovers:
    """The processes that a test's programs leave behind on purpose, in the sessions that the test names. ``release`` is the file that they wait for."""

    def __init__(self, folder: Path) -> None:
        self.release = folder / "release"
        self.sessions: set[int] = set()

    def expect(self, session: int) -> None:
        """Name a session whose processes the test releases at its end."""
        self.sessions.add(session)

    def end(self, seconds: float = 10.0) -> bool:
        """Release every leftover and give whether the sessions that were named hold no process within the deadline. Nothing is signalled."""
        self.release.touch()
        return all(session_empty(session, seconds) for session in sorted(self.sessions))
