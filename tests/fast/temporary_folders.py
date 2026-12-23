"""Temporary folders of one test that do not depend on where ``TMPDIR`` points or on what other worktrees run at the same time.

Three failures came from the shared temporary folder:

- A runner names its scratch folder from its run token (``run_registry.scratch_folder``), and the tests give every run the same token, so two worktrees
  that run the same test at once make the same folder. ``private_tempdir`` gives the test a temporary folder of its own for the whole test.
- A ``TMPDIR`` inside a Git checkout puts every temporary folder inside a repository. ``outside_repositories`` makes its folder in a system temporary
  folder that Git reads as no repository, whatever ``TMPDIR`` is.
- macOS gives a new file the group of its folder, and ``/private/tmp`` belongs to the group ``wheel``. ``own_folder`` gives its folder the user's own
  group, so a file made in it has the owner and group of the user, as a test that checks the owner expects.
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts.process import run_command
from tests.fast.git_fixture import TIMEOUT_SECONDS, clean_git_env

TEMPORARY_VARIABLES = ("TMPDIR", "TEMP", "TMP")
PRIVATE_ATTRIBUTE = "_private_tempdir"


def own_folder(case: unittest.TestCase, prefix: str) -> Path:
    """A new temporary folder that the test removes at its end, with the user's own group, as its resolved path."""
    folder = Path(case.enterContext(tempfile.TemporaryDirectory(prefix=prefix))).resolve()
    os.chown(folder, -1, os.getgid())
    return folder


def private_tempdir(case: unittest.TestCase, prefix: str = "private_tmp_") -> Path:
    """``own_folder``, which is also the temporary folder of this process (``tempfile.gettempdir``) and of every program it starts (``TMPDIR``) until
    the test ends. A second call in the same test returns the same folder, so a test that runs a runner many times does not nest folders."""
    found: Path | None = getattr(case, PRIVATE_ATTRIBUTE, None)
    if found is not None:
        return found
    folder = own_folder(case, prefix)
    case.enterContext(mock.patch.object(tempfile, "tempdir", str(folder)))
    case.enterContext(mock.patch.dict(os.environ, {"TMPDIR": str(folder)}))
    setattr(case, PRIVATE_ATTRIBUTE, folder)
    case.addCleanup(delattr, case, PRIVATE_ATTRIBUTE)
    return folder


def system_roots() -> list[str]:
    """The system temporary folders, never ``TMPDIR``: on macOS the user's own one, then the one that Python picks when no variable names one."""
    roots: list[str] = []
    if sys.platform == "darwin":
        found = run_command("getconf", ["DARWIN_USER_TEMP_DIR"], timeout=TIMEOUT_SECONDS)
        if found.returncode == 0 and found.stdout.strip():
            roots.append(found.stdout.strip())
    env = {name: value for name, value in clean_git_env().items() if name not in TEMPORARY_VARIABLES}
    found = run_command(sys.executable, ["-c", "import tempfile; print(tempfile.gettempdir())"], cwd=Path("/"), env=env, timeout=TIMEOUT_SECONDS)
    if found.returncode == 0 and found.stdout.strip():
        roots.append(found.stdout.strip())
    return roots


def outside_repository(root: str) -> bool:
    found = run_command("git", ["rev-parse", "--is-inside-work-tree"], cwd=Path(root), env=clean_git_env(), timeout=TIMEOUT_SECONDS)
    return found.returncode != 0


def outside_repositories(case: unittest.TestCase, prefix: str) -> Path:
    """A new temporary folder, removed at the end of the test, in the first system temporary folder that Git reads as no repository."""
    for root in system_roots():
        if Path(root).is_dir() and outside_repository(root):
            return Path(case.enterContext(tempfile.TemporaryDirectory(prefix=prefix, dir=root))).resolve()
    raise AssertionError(f"no system temporary folder is outside a Git repository: {', '.join(system_roots())}")
