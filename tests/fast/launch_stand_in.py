"""The launcher's part in runner tests whose Docker commands are stood in.

A runner marks what a command can create once the stop rule admits the command's process (``tests.fast.admitted_launch``), so a stand-in of a command that
started starts a process through the project's launcher as it is now (``launched``), and one whose program never started fails there (``never_launched``).
``guarded`` stands in for ``subprocess.Popen`` while a case runs: it starts only those two programs, so no other command reaches the real launcher.
"""

from __future__ import annotations

import subprocess
from typing import Any
from unittest import mock

from scripts import process
from tests.fast import admitted_launch

STARTED = "/usr/bin/true"
MISSING = "/nonexistent/stand-in-docker"


class OnlyStandIns(subprocess.Popen[Any]):
    def __init__(self, args: Any, *rest: Any, **options: Any) -> None:
        if list(args) not in ([STARTED], [MISSING]):
            raise AssertionError("a command reached the real launcher")
        super().__init__(args, *rest, **options)


def guarded() -> Any:
    return mock.patch("scripts.process.subprocess.Popen", OnlyStandIns)


def launched() -> None:
    """A process through the project's launcher as it is now, as a real command's is."""
    vars(process)["subprocess"].Popen([STARTED]).wait()


def never_launched() -> None:
    """A command whose program cannot be started, through the project's launcher as it is now: ``FileNotFoundError``."""
    vars(process)["subprocess"].Popen([MISSING])


def launched_in_launch() -> None:
    """``launched`` when this thread has an open launch whose process has not started (``admitted_launch.marked_at_launch``): a stand-in of a target whose
    real commands go through the launcher, so the launch's mark is made as a real command's is."""
    if any(not launch.started for launch in admitted_launch.own_launches()):
        launched()
