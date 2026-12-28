"""The staging folders of the S3 store: a running holder's folder is never removed, and a hard-stopped holder's folder is removed at the next job start.

``S3Store`` stages a payload in a temporary folder and removes it when the read or write ends. A hard stop skips that removal, so each ingestion job calls
``remove_leftover_staging`` when it starts. A holder keeps an exclusive ``flock`` on its folder, which the kernel releases only when the holder's process
closes it or ends, and the folder gets its ``ingestion_*`` name only after the lock is held.

Failure modes, written before the code:

1. The folder of a running holder is removed: while another process reads or writes, between the creation of the folder and its lock, or while the holder
   removes it itself.
2. The folder of a hard-stopped holder stays, for one of the three kinds (range, object, put).
3. A link with a matching name is followed, or a link inside a leftover is followed, and what it points to is removed.
4. An entry that this code did not make is removed: another name, a file with a matching name, or a folder of another user.
5. A failed removal is silent, its message holds a path or data, or it stops the removal of the other leftovers.
6. A temporary folder that cannot be listed passes as clean.
7. A second call, or a folder that another process removed after the listing, is a failure.
8. The holder leaves its own folder after a success or an error.
9. A Dagster job that builds an ``S3Store`` starts without the removal.
10. The AWS program, which runs in a session of its own, outlives its killed holder and its folder is removed while it uses it; or the holder removes the
    folder itself while the launcher cannot confirm that the program ended.
11. A second holder that is given a name in use takes over the first holder's folder.
12. A temporary directory that Python cannot find fails with the operating system's text, which names the paths that it tried.
13. The folder that is removed is not the folder that was locked: another one takes the name after the last look, or the locked descriptor shows another
    user for the same device and inode, as a reused inode can.
14. A folder without the marker that a holder writes after its lock is removed: a holder that has not locked yet can own it.
15. A removal that stops part way has removed the marker before the files, so no later cleanup finishes it.

The holders of the first two cases are real processes that run the real ``S3Store`` and are ended with SIGKILL. The AWS caller of those holders is a
stand-in inside the process, which cannot show case 10: that case runs the real ``Aws`` caller and launcher with a stand-in program named ``aws``.
"""

from __future__ import annotations

import ast
import contextlib
import errno
import fcntl
import gc
import json
import multiprocessing
import os
import shutil
import signal
import sys
import tempfile
import time
import unittest
import warnings
from collections.abc import Callable, Iterator
from functools import partial
from multiprocessing.connection import Connection
from multiprocessing.context import SpawnProcess
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import cleanup_engine
from scripts import process as process_module
from scripts.aws_cli import Aws
from scripts.ingestion import store as store_module
from scripts.ingestion.store import ObjectVersion, S3Store, StoreError, remove_leftover_staging
from tests.fast import own_process

ROOT = Path(__file__).resolve().parents[2]
WAIT_SECONDS = 60
KINDS = ("range", "object", "put")
MARKER = ".locked"
VERSION = ObjectVersion("landing/a", "v1", 4, "2026-01-01T00:00:00Z", True, False)
LEFTOVER = "ingestion_range_abcd1234"


class Held:
    """The AWS stand-in of a holder process: it reports the staged file while its call runs and then stays in the call until the process is ended."""

    def __init__(self, ready: Connection) -> None:
        self.ready = ready

    def call(self, *arguments: str, missing: tuple[str, ...] = (), timeout: float = 0.0, pass_fds: tuple[int, ...] = ()) -> Any:
        if arguments[1] == "get-bucket-versioning":
            return {"Status": "Enabled"}
        if arguments[1] == "put-object":
            target = Path(arguments[arguments.index("--body") + 1])
        else:
            target = Path(arguments[-1])
            target.write_bytes(b"data")
        self.ready.send(str(target))
        time.sleep(2 * WAIT_SECONDS)
        raise SystemExit("the test did not end the holder")


def hold(kind: str, scratch: str, ready: Connection) -> None:
    """The body of a holder process: one staging operation of the real store."""
    tempfile.tempdir = scratch
    operation(S3Store(Held(ready), "example-bucket"), kind)


class Reply:
    """An AWS stand-in that writes ``data`` for a get-object, runs ``during`` while the staged file exists and answers for the requested version."""

    def __init__(self, data: bytes = b"data", during: Callable[[Path], None] | None = None) -> None:
        self.data = data
        self.during = during

    def call(self, *arguments: str, missing: tuple[str, ...] = (), timeout: float = 0.0, pass_fds: tuple[int, ...] = ()) -> Any:
        target = Path(arguments[-1])
        target.write_bytes(self.data)
        if self.during is not None:
            self.during(target)
        return {"VersionId": VERSION.version_id, "ContentLength": len(self.data)}


# A program named ``aws`` that reports itself, waits for the test's release and only then uses the staged file: it writes the file of a read and reads the file
# of a write. It ends by itself after the wait, so no failed test leaves it running.
AWS_PROGRAM = """
import json
import os
import sys
import time
from pathlib import Path

fixture = Path(__file__).parent
if "get-bucket-versioning" in sys.argv:
    print(json.dumps({"Status": "Enabled"}))
    sys.exit(0)
put = "put-object" in sys.argv
target = Path(sys.argv[sys.argv.index("--body") + 1] if put else sys.argv[sys.argv.index("--profile") - 1])


def report(name, value):
    (fixture / f"{name}.part").write_text(json.dumps(value))
    (fixture / f"{name}.part").rename(fixture / name)


report("ready", [os.getpid(), str(target)])
deadline = time.monotonic() + 60
while not (fixture / "release").exists() and time.monotonic() < deadline:
    time.sleep(0.02)
try:
    if put:
        target.read_bytes()
    else:
        target.write_bytes(b"data")
except OSError as error:
    report("result", type(error).__name__)
else:
    report("result", "used")
print(json.dumps({"VersionId": "v1", "ContentLength": 4}))
"""


def operation(store: S3Store, kind: str) -> object:
    operations: dict[str, Callable[[], object]] = {
        "range": lambda: list(store.iter_version(VERSION)),
        "object": lambda: store.get_version_bytes(VERSION, 10),
        "put": lambda: store.create_object("manifests/x", b"data"),
    }
    return operations[kind]()


def hold_with_aws_program(kind: str, scratch: str) -> None:
    """The body of a holder process that runs one staging operation with the real caller, which starts the program named ``aws`` of ``PATH``."""
    tempfile.tempdir = scratch
    operation(S3Store(Aws("no-such-profile", "example-region"), "example-bucket"), kind)


def alive(process_id: int) -> bool:
    try:
        os.kill(process_id, 0)
    except ProcessLookupError:
        return False
    return True


def ended(process_id: int) -> bool:
    return not alive(process_id)


def wait_for(condition: Callable[[], bool]) -> bool:
    deadline = time.monotonic() + WAIT_SECONDS
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.02)
    return True


class TemporaryDirectoryCase(unittest.TestCase):
    """Each test gets its own temporary directory as the one that the store and the removal use, so no test touches the computer's own."""

    def setUp(self) -> None:
        base = tempfile.TemporaryDirectory()
        self.addCleanup(base.cleanup)
        self.base = Path(base.name).resolve()
        self.scratch = self.base / "tmp"
        self.scratch.mkdir()
        patched = mock.patch.object(tempfile, "tempdir", str(self.scratch))
        patched.start()
        self.addCleanup(patched.stop)

    def names(self) -> list[str]:
        return sorted(os.listdir(self.scratch))

    def folder(self, name: str, *, marked: bool = True) -> Path:
        path = self.scratch / name
        path.mkdir(mode=0o700)
        (path / "range").write_bytes(b"data")
        if marked:
            (path / MARKER).write_bytes(b"")
        return path


class RunningAndStoppedHolderTest(TemporaryDirectoryCase):
    @contextlib.contextmanager
    def holder(self, kind: str) -> Iterator[tuple[SpawnProcess, Path]]:
        context = multiprocessing.get_context("spawn")
        ready, report = context.Pipe(duplex=False)
        process = context.Process(target=hold, args=(kind, str(self.scratch), report))
        process.start()
        try:
            report.close()
            self.assertTrue(ready.poll(WAIT_SECONDS), "the holder did not reach its AWS call in time")
            staged = Path(ready.recv())
            self.assertTrue(staged.is_file(), "the holder did not stage a file")
            yield process, staged
        finally:
            process.kill()
            process.join(WAIT_SECONDS)
            ready.close()

    @staticmethod
    def hard_stop(process: SpawnProcess) -> int | None:
        process.kill()
        process.join(WAIT_SECONDS)
        return process.exitcode

    def test_a_running_holders_folder_stays_and_a_hard_stopped_holders_folder_is_removed(self) -> None:
        for kind in KINDS:
            with self.subTest(kind=kind), self.holder(kind) as (process, staged):
                self.assertEqual(self.scratch, staged.parent.parent)
                self.assertTrue(staged.parent.name.startswith(f"ingestion_{kind}_"), staged.parent.name)
                self.assertEqual(0, remove_leftover_staging())
                self.assertEqual(b"data", staged.read_bytes())
                self.assertEqual(-signal.SIGKILL, self.hard_stop(process))
                self.assertEqual(b"data", staged.read_bytes(), "a hard stop leaves the staged file")
                self.assertEqual(1, remove_leftover_staging())
                self.assertEqual([], self.names())
                self.assertEqual(0, remove_leftover_staging())

    def test_one_call_removes_the_stopped_holders_folder_and_keeps_the_running_holders_folder(self) -> None:
        with self.holder("range") as (stopped, left), self.holder("range") as (_, live):
            self.hard_stop(stopped)
            self.assertEqual(1, remove_leftover_staging())
            self.assertFalse(left.parent.exists())
            self.assertEqual(b"data", live.read_bytes())

    def test_a_removal_between_the_creation_of_a_folder_and_its_lock_removes_nothing(self) -> None:
        lock = fcntl.flock
        removed: list[int] = []

        def remove_first(descriptor: int, operation: int) -> None:
            if not removed:
                removed.append(-1)
                removed[0] = remove_leftover_staging()
            lock(descriptor, operation)

        with mock.patch.object(fcntl, "flock", remove_first):
            self.assertEqual(b"data", S3Store(Reply(), "example-bucket").get_version_bytes(VERSION, 10))
        self.assertEqual([0], removed)
        self.assertEqual([], self.names())

    def test_the_holder_keeps_its_lock_while_it_removes_its_own_folder(self) -> None:
        unlink = os.unlink
        counts: list[int] = []

        def unlink_during(path: Any, *, dir_fd: int | None = None) -> None:
            if dir_fd is not None and not counts:
                counts.append(-1)
                counts[0] = remove_leftover_staging()
                self.assertEqual(1, len(self.names()))
            unlink(path, dir_fd=dir_fd)

        with mock.patch.object(os, "unlink", unlink_during):
            S3Store(Reply(), "example-bucket").get_version_bytes(VERSION, 10)
        self.assertEqual([0], counts)
        self.assertEqual([], self.names())

    def test_a_range_read_that_is_between_two_blocks_keeps_its_folder(self) -> None:
        blocks = S3Store(Reply(), "example-bucket", block_bytes=2).iter_version(VERSION)
        self.assertEqual(b"da", next(blocks))
        self.assertEqual(0, remove_leftover_staging())
        self.assertEqual([b"ta"], list(blocks))
        self.assertEqual([], self.names())

    def test_the_holder_removes_its_folder_after_a_success_a_failure_and_an_unfinished_read(self) -> None:
        S3Store(Reply(), "example-bucket").get_version_bytes(VERSION, 10)
        self.assertEqual([], self.names())
        with self.assertRaises(StoreError):
            list(S3Store(Reply(b"short"), "example-bucket").iter_version(VERSION))
        self.assertEqual([], self.names())
        blocks = S3Store(Reply(), "example-bucket", block_bytes=1).iter_version(VERSION)
        next(blocks)
        blocks.close()
        self.assertEqual([], self.names())


class AwsProgramTest(TemporaryDirectoryCase):
    """The real ``Aws`` caller and launcher with a stand-in program named ``aws``, which runs in a session of its own."""

    def setUp(self) -> None:
        super().setUp()
        self.fixture = self.base / "program"
        self.fixture.mkdir()
        program = self.fixture / "aws"
        program.write_text(f"#!{sys.executable}\n{AWS_PROGRAM}")
        program.chmod(0o700)
        patched = mock.patch.dict(os.environ, {"PATH": f"{self.fixture}{os.pathsep}{os.environ['PATH']}", "PYTHONDONTWRITEBYTECODE": "1"})
        patched.start()
        self.addCleanup(patched.stop)
        self.addCleanup(self.end_program)

    def program(self) -> tuple[int, Path]:
        """The stand-in program's process ID, which it wrote itself, and its staging target."""
        process_id, target = json.loads((self.fixture / "ready").read_text())
        return process_id, Path(target)

    def end_program(self) -> None:
        """Release the stand-in program if it still runs, and wait until its session holds no process: the program ends by itself when the release file
        exists, and no process is signalled. The program's ID is its session (the launcher starts it in a session of its own)."""
        if (self.fixture / "ready").exists():
            (self.fixture / "release").touch()
            process_id, _ = self.program()
            self.assertTrue(own_process.session_empty(process_id, WAIT_SECONDS), "the stand-in program did not end")

    def test_an_aws_program_that_outlives_its_killed_holder_keeps_the_folder_until_it_ends(self) -> None:
        for kind in KINDS:
            with self.subTest(kind=kind):
                for name in ("ready", "release", "result"):
                    (self.fixture / name).unlink(missing_ok=True)
                holder = multiprocessing.get_context("spawn").Process(target=hold_with_aws_program, args=(kind, str(self.scratch)))
                holder.start()
                try:
                    self.assertTrue(wait_for((self.fixture / "ready").exists), "the stand-in program did not start")
                    process_id, target = self.program()
                    self.assertEqual(0, remove_leftover_staging(), "while the holder and its program run")
                    holder.kill()
                    holder.join(WAIT_SECONDS)
                    self.assertEqual(-signal.SIGKILL, holder.exitcode)
                    self.assertTrue(alive(process_id), "the program outlives the holder that started it")
                    self.assertEqual(0, remove_leftover_staging(), "the program that outlives its killed holder still uses the folder")
                    self.assertTrue(target.parent.is_dir())
                    (self.fixture / "release").touch()
                    self.assertTrue(wait_for((self.fixture / "result").exists), "the stand-in program did not report")
                    self.assertEqual("used", json.loads((self.fixture / "result").read_text()))
                    self.assertTrue(wait_for(partial(ended, process_id)), "the stand-in program did not end")
                    self.assertEqual(1, remove_leftover_staging())
                    self.assertEqual([], self.names())
                finally:
                    holder.kill()
                    holder.join(WAIT_SECONDS)
                    self.end_program()

    def test_the_holder_leaves_its_folder_when_the_launcher_cannot_confirm_that_the_program_ended(self) -> None:
        with (
            mock.patch.object(store_module, "READ_TIMEOUT_SECONDS", 5),
            mock.patch.object(process_module, "KILL_WAIT_SECONDS", 0.2),
            mock.patch.object(cleanup_engine, "read_row", side_effect=cleanup_engine.Unreadable("a stand-in failure")),
            self.assertRaises(process_module.ProcessGroupSurvived),
        ):
            operation(S3Store(Aws("no-such-profile", "example-region"), "example-bucket"), "object")
        process_id, target = self.program()
        self.assertTrue(alive(process_id))
        self.assertTrue(target.parent.is_dir(), "the holder removed the folder of a program that it could not confirm ended")
        self.assertEqual(0, remove_leftover_staging())
        self.end_program()
        self.assertEqual(1, remove_leftover_staging())
        self.assertEqual([], self.names())
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", ResourceWarning)
            gc.collect()


class Collision:
    """An AWS stand-in whose first call, before it writes into its still empty folder, runs a second range read as far as its first block."""

    def __init__(self, case: unittest.TestCase) -> None:
        self.case = case
        self.staged: list[Path] = []
        self.second: Iterator[bytes] | None = None

    def call(self, *arguments: str, missing: tuple[str, ...] = (), timeout: float = 0.0, pass_fds: tuple[int, ...] = ()) -> Any:
        target = Path(arguments[-1])
        self.staged.append(target)
        if self.second is None:
            self.second = S3Store(self, "example-bucket", block_bytes=2).iter_version(VERSION)
            self.case.assertEqual(b"da", next(self.second))
        target.write_bytes(b"data")
        return {"VersionId": VERSION.version_id, "ContentLength": 4}


class PublicationTest(TemporaryDirectoryCase):
    def test_a_name_in_use_is_never_taken_over_and_the_second_holder_gets_a_fresh_one(self) -> None:
        aws = Collision(self)
        with mock.patch.object(tempfile, "_get_candidate_names", side_effect=lambda: iter(("abcdef12", "zzzzzzzz"))):
            first = S3Store(aws, "example-bucket").iter_version(VERSION)
            self.assertEqual(b"data", next(first))
        first_staged, second_staged = aws.staged
        self.assertEqual(
            ("ingestion_range_abcdef12", "ingestion_range_zzzzzzzz"),
            (first_staged.parent.name, second_staged.parent.name),
            "the second holder was given the name that the first holds",
        )
        first.close()
        self.assertTrue(second_staged.is_file(), "the first holder's removal took the second holder's file")
        if aws.second is None:
            self.fail("the second read did not start")
        self.assertEqual([b"ta"], list(aws.second))
        self.assertEqual([], self.names())


def with_user(found: os.stat_result, user: int) -> os.stat_result:
    return os.stat_result((*found[:4], user, *found[5:10]))


class LockedFolderIdentityTest(TemporaryDirectoryCase):
    def test_a_folder_that_takes_the_name_after_the_last_look_is_not_removed(self) -> None:
        left = self.folder(LEFTOVER)
        other = self.folder("ingestion_object_8765abcd")
        (other / "range").write_bytes(b"live")
        held = os.open(other, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, held)
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        swapped: list[bool] = []

        def swapping(real: Callable[..., Any]) -> Callable[..., Any]:
            def call(*arguments: Any, **keywords: Any) -> Any:
                if not swapped:
                    swapped.append(True)
                    left.rename(self.base / "displaced")
                    other.rename(left)
                return real(*arguments, **keywords)

            return call

        with (
            mock.patch.object(os, "unlink", swapping(os.unlink)),
            mock.patch.object(os, "rmdir", swapping(os.rmdir)),
            mock.patch.object(shutil, "rmtree", swapping(shutil.rmtree)),
        ):
            removed = remove_leftover_staging()
        self.assertEqual([True], swapped)
        self.assertTrue((left / "range").is_file(), "the held folder that took the name was emptied")
        self.assertEqual(b"live", (left / "range").read_bytes())
        self.assertEqual(0, removed)

    def test_a_locked_descriptor_of_another_user_with_the_same_device_and_inode_removes_nothing(self) -> None:
        left = self.folder(LEFTOVER)
        wanted = left.lstat()
        fstat = os.fstat

        def reused(descriptor: int) -> os.stat_result:
            found = fstat(descriptor)
            return with_user(found, os.geteuid() + 1) if os.path.samestat(found, wanted) else found

        with mock.patch.object(os, "fstat", reused):
            self.assertEqual(0, remove_leftover_staging(), "the locked folder is not shown to be this user's")
        self.assertEqual(b"data", (left / "range").read_bytes())


class RemovalScopeTest(TemporaryDirectoryCase):
    def test_a_link_with_a_matching_name_is_not_followed_or_removed(self) -> None:
        victim = self.base / "victim"
        victim.mkdir()
        (victim / "kept").write_text("kept")
        (victim / MARKER).write_bytes(b"")
        link = self.scratch / LEFTOVER
        link.symlink_to(victim, target_is_directory=True)
        self.assertEqual(0, remove_leftover_staging())
        self.assertTrue(link.is_symlink())
        self.assertEqual("kept", (victim / "kept").read_text())

    def test_a_link_inside_a_leftover_is_removed_and_its_target_is_not(self) -> None:
        victim = self.base / "victim"
        victim.mkdir()
        (victim / "kept").write_text("kept")
        left = self.folder(LEFTOVER)
        (left / "folder_link").symlink_to(victim, target_is_directory=True)
        (left / "file_link").symlink_to(victim / "kept")
        self.assertEqual(1, remove_leftover_staging())
        self.assertEqual([], self.names())
        self.assertEqual("kept", (victim / "kept").read_text())

    def test_only_the_exact_names_of_this_code_are_removed(self) -> None:
        others = [
            "checksum_list_abcd1234",
            "claiming_ingestion_range_abcd1234",
            "ingestion_other_abcd1234",
            "ingestion_range_",
            "ingestion_range_abcd123",
            "ingestion_range_abcd12345",
            "ingestion_range_ABCD1234",
            "ingestion_range_abcd-234",
            "ingestion_range_abcd1234.bak",
            "xingestion_range_abcd1234",
        ]
        for name in others:
            self.folder(name)
        for kind in KINDS:
            self.folder(f"ingestion_{kind}_a_0b1c2d")
        self.assertEqual(3, remove_leftover_staging())
        self.assertEqual(sorted(others), self.names())

    def test_a_folder_without_the_marker_stays_because_its_holder_may_not_have_locked_it_yet(self) -> None:
        self.folder(LEFTOVER, marked=False)
        (self.scratch / "ingestion_put_empty000").mkdir()
        self.assertEqual(0, remove_leftover_staging())
        self.assertEqual(["ingestion_put_empty000", LEFTOVER], self.names())

    def test_a_temporary_directory_that_cannot_be_found_fails_with_fixed_text_and_no_path(self) -> None:
        absent = self.base / "no_usable_directory"
        with (
            mock.patch.object(tempfile, "tempdir", None),
            mock.patch.object(tempfile, "_candidate_tempdir_list", return_value=[str(absent)]),
            self.assertRaises(StoreError) as caught,
        ):
            remove_leftover_staging()
        self.assertEqual("leftover staging folders were not looked for: the temporary directory cannot be listed", str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)

    def test_a_file_with_a_matching_name_stays(self) -> None:
        (self.scratch / LEFTOVER).write_text("a file")
        self.assertEqual(0, remove_leftover_staging())
        self.assertEqual([LEFTOVER], self.names())

    def test_a_folder_of_another_user_stays(self) -> None:
        self.folder(LEFTOVER)
        with mock.patch.object(os, "geteuid", return_value=os.geteuid() + 1):
            self.assertEqual(0, remove_leftover_staging())
        self.assertEqual([LEFTOVER], self.names())

    def test_a_folder_that_is_gone_after_the_listing_is_no_failure(self) -> None:
        with mock.patch.object(os, "listdir", return_value=[LEFTOVER]):
            self.assertEqual(0, remove_leftover_staging())

    @unittest.skipIf(os.geteuid() == 0, "root can remove from a folder without write permission")
    def test_a_failed_removal_fails_with_fixed_text_after_the_other_leftovers_are_removed(self) -> None:
        stuck = self.folder("ingestion_object_stuck000")
        stuck.chmod(0o500)
        self.addCleanup(stuck.chmod, 0o700)
        self.folder("ingestion_put_zzzzzzzz")
        with self.assertRaises(StoreError) as caught:
            remove_leftover_staging()
        self.assertEqual("leftover staging folders that could not be removed: 1", str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__, "the operating system's error, which names a path, is not chained")
        self.assertIsNone(caught.exception.__cause__)
        self.assertEqual(["ingestion_object_stuck000"], self.names())

    def test_a_removal_that_stops_part_way_keeps_the_marker_so_the_next_cleanup_finishes_it(self) -> None:
        left = self.folder(LEFTOVER)
        (left / "object").write_bytes(b"data")
        unlink = os.unlink
        attempts: list[str] = []

        def fail_the_second(name: Any, *, dir_fd: int | None = None) -> None:
            if dir_fd is not None:
                attempts.append(name)
                if len(attempts) == 2:
                    raise PermissionError(errno.EACCES, "the planted failure of the second removal")
            unlink(name, dir_fd=dir_fd)

        with mock.patch.object(os, "unlink", fail_the_second), self.assertRaises(StoreError) as caught:
            remove_leftover_staging()
        self.assertEqual("leftover staging folders that could not be removed: 1", str(caught.exception))
        self.assertEqual(2, len(attempts))
        self.assertTrue((left / MARKER).is_file(), f"the marker was removed before the files: {attempts}")
        self.assertEqual(2, len(os.listdir(left)), "one file is removed, and the other file and the marker are left")
        self.assertEqual(1, remove_leftover_staging())
        self.assertEqual([], self.names())

    def test_a_temporary_directory_that_cannot_be_listed_fails_with_fixed_text(self) -> None:
        with self.assertRaises(StoreError) as caught:
            remove_leftover_staging(self.base / "absent")
        self.assertEqual("leftover staging folders were not looked for: the temporary directory cannot be listed", str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)
        self.assertIs(store_module.StoreError, type(caught.exception))


ORCHESTRATION = ROOT / "orchestration" / "surgical_risk"
# The module that builds the S3 store of a job from the code location's settings: ``run_load`` and ``project_store``.
STORE_BUILDER = "scripts.ingestion.record_run"


def op_functions(tree: ast.Module) -> list[ast.FunctionDef]:
    return [node for node in tree.body if isinstance(node, ast.FunctionDef) and any(ast.unparse(item) == "op" for item in node.decorator_list)]


def calls_in_order(function: ast.FunctionDef) -> list[str]:
    found = [node for statement in function.body for node in ast.walk(statement) if isinstance(node, ast.Call)]
    return [ast.unparse(node.func) for node in sorted(found, key=lambda node: (node.lineno, node.col_offset))]


class JobStartWiringTest(unittest.TestCase):
    """Dagster is not installed in the tools environment, so the job modules are read as source, as the record load's wiring test does."""

    def test_every_job_that_builds_an_s3_store_removes_leftover_staging_before_anything_else(self) -> None:
        found = {}
        for path in sorted(ORCHESTRATION.glob("*.py")):
            tree = ast.parse(path.read_text())
            if any(isinstance(node, ast.ImportFrom) and node.module == STORE_BUILDER for node in ast.walk(tree)):
                found[path.name] = op_functions(tree)
        self.assertEqual({"record_load.py", "table_checks.py"}, set(found))
        for name, functions in found.items():
            with self.subTest(module=name):
                self.assertEqual(1, len(functions))
                # The op's body runs inside its failure boundary, the ``@fixed_failure(Failure)`` decorator; the first call of the body removes the leftovers.
                self.assertIn("fixed_failure(Failure)", [ast.unparse(item) for item in functions[0].decorator_list])
                self.assertEqual("remove_leftover_staging", calls_in_order(functions[0])[0])


if __name__ == "__main__":
    unittest.main()
