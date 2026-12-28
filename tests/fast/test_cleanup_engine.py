"""The one cleanup engine (``scripts/cleanup_engine.py``) and its copy for the Ansible checker of a runner checkout's environment.

The engine signals only a program that it started itself (``cleanup_engine.start``, a context manager), by its own process ID, after a fresh read of the
process's start time from the operating system's process interface, and never signals a process group or a descendant. It reads the program's identity once,
when the program is created, from the parent's own unreaped child, and it confirms a stop by session ID: two whole enumerations in a row, after the last
signal, find no process in the program's session. Every case runs a real program or the real interface of this machine. A stand-in replaces only the reply of
the interface (``read_row``, ``read_session``, ``session_members``) or the clock, to make a failure that a real machine does not make on demand. A test that
starts a program stops and confirms it. A leftover that a program starts on purpose waits for the test's release file and ends by itself (``own_process``).
Failure modes covered:

- The checker's copy of the engine differs from the engine, or the engine imports more than the standard library.
- Any process-group signal, a second place that signals, a signal other than SIGKILL, or the text of ``ps`` comes back into the engine.
- A program whose process ID was given to another process is signalled, or an identity is read later than the program's creation.
- A read of the start time that failed, is not whole, is cut off by the deadline or gives another start time still reaches a signal.
- A process of the program's session that the engine does not signal (a descendant, also one in another process group) runs after the stop, and the stop is
  confirmed.
- An enumeration that is partial (an unreadable row, a refusal, a list without this process, a read after the deadline) is taken as the end of the session.
- A verdict that comes at or after the deadline is confirmed.
- A line of ``/proc`` or a reply of libproc that is not whole is accepted.
- An interrupt right after the program started, during its creation or during the stop, leaves the program running or is lost.
"""

from __future__ import annotations

import ast
import contextlib
import ctypes
import errno
import io
import os
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import FrameType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts import cleanup_engine, process
from scripts.cleanup_engine import Row, Unreadable
from scripts.project_config import ROOT
from tests.fast import own_process, run_save
from tests.fast.test_runner_environment import environment_module as checker

CANONICAL = ROOT / "scripts" / "cleanup_engine.py"
HOST_COPY = ROOT / "ansible" / "roles" / "runner_checkout" / "module_utils" / "cleanup_engine.py"
DEADLINE = 10.0
SLEEP = ["/bin/sleep", "300"]
WAIT_SECONDS = 10
# A process ID above the largest that macOS (99999) or Linux (2**22) gives: no process has it.
UNUSED = 2**30
DISCARD: dict[str, Any] = {"stdin": subprocess.DEVNULL, "stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
# The engine's own reads of one process, which a stand-in calls after it replaced the engine's name for it.
REAL_READ = cleanup_engine.read_row
REAL_SESSION = cleanup_engine.read_session
# The identity that the stand-in programs of ``ConfirmationTest`` carry.
IDENTITY = Row(UNUSED, 7)


def wait_for(condition: Callable[[], bool], seconds: float = WAIT_SECONDS) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() >= deadline:
            raise TimeoutError("the finite local program did not reach the expected state")
        time.sleep(0.01)


class Clock:
    """The clock of a stop that only the stand-ins move."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class SourceTest(unittest.TestCase):
    def test_the_checkers_copy_of_the_engine_is_byte_equal_to_the_engine(self) -> None:
        self.assertEqual(CANONICAL.read_bytes(), HOST_COPY.read_bytes())

    def test_the_engine_imports_only_the_standard_library_for_the_hosts_python(self) -> None:
        imports = {name.split(".")[0] for name in re.findall(r"(?m)^(?:from|import) ([a-z_.]+)", CANONICAL.read_text())}
        self.assertTrue(imports)
        self.assertLessEqual(imports, set(sys.stdlib_module_names) | {"__future__"})

    def test_the_engine_has_no_group_signal_one_place_that_signals_only_sigkill_and_no_ps(self) -> None:
        """The contract of the owner's decision of Dec 8 2026 is text: no process-group signal in the module or its copy, one signal call, no ``ps``."""
        tree = ast.parse(CANONICAL.read_text())
        names = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)} | {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
        self.assertFalse(names & {"killpg", "getpgid", "setpgid", "setpgrp", "kill", "check_output", "check_call"}, names)
        sent = {
            node.args[2].attr
            for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "send" and isinstance(node.args[2], ast.Attribute)
        }
        self.assertEqual({"SIGKILL"}, sent, "the engine kills the program and sends no other signal")
        self.assertNotIn("run", {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}, "no subprocess.run: no ps")
        calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "send_signal"]
        self.assertEqual(1, len(calls), "exactly one call sends a signal: the one after a fresh read of the start time")
        self.assertNotIn("/bin/ps", CANONICAL.read_text())
        self.assertNotIn("lstart", CANONICAL.read_text())

    def test_the_engine_reads_an_identity_only_when_a_program_is_created_and_before_its_signal(self) -> None:
        """``read_row`` has two callers: ``record`` (the program's creation) and ``Teardown.identity`` (the read before the one signal)."""
        tree = ast.parse(CANONICAL.read_text())
        callers = set()
        for function in ast.walk(tree):
            if isinstance(function, ast.FunctionDef):
                for node in ast.walk(function):
                    if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "read_row":
                        callers.add(function.name)
        self.assertEqual({"record", "identity"}, callers)


class LinuxInterfaceTest(unittest.TestCase):
    """The ``/proc/<pid>/stat`` line (field 6 is the session, field 22 the start time in clock ticks after boot), read whole."""

    FIELDS = " ".join(["S", "1", "4242", "4241", *["0"] * 15, "987654", "0"])

    def test_a_stat_line_is_read_after_the_last_parenthesis_of_its_command_name(self) -> None:
        self.assertEqual(Row(4242, 987654), cleanup_engine.parse_stat(4242, f"4242 (a) b (c) {self.FIELDS}\n"))
        self.assertEqual(4241, cleanup_engine.parse_session(4242, f"4242 (a) b (c) {self.FIELDS}\n"))

    def test_a_zombie_is_not_a_process_that_runs(self) -> None:
        zombie = f"4242 (a) {self.FIELDS.replace('S', 'Z', 1)}\n"
        self.assertIsNone(cleanup_engine.parse_stat(4242, zombie))
        self.assertIsNone(cleanup_engine.parse_session(4242, zombie))

    def test_a_line_that_is_not_whole_is_refused(self) -> None:
        for broken in (
            f"4242 (a) {self.FIELDS}",
            f"4243 (a) {self.FIELDS}\n",
            "4242 (a) S 1 4242\n",
            f"4242 (a {self.FIELDS}\n",
            f"4242 (a) {self.FIELDS.replace('987654', '98765x')}\n",
            f"4242 (a) {self.FIELDS.replace('4241', '424x', 1)}\n",
            "",
        ):
            with self.subTest(line=broken), self.assertRaises(Unreadable):
                cleanup_engine.parse_stat(4242, broken)
            with self.subTest(line=broken, read="session"), self.assertRaises(Unreadable):
                cleanup_engine.parse_session(4242, broken)

    def test_a_read_of_a_process_that_ends_while_it_is_read_gives_none_and_any_other_failure_is_unreadable(self) -> None:
        for read in (cleanup_engine.read_row, cleanup_engine.read_session):
            for gone in (FileNotFoundError, ProcessLookupError):
                with (
                    mock.patch.object(cleanup_engine, "proc_text", side_effect=gone),
                    mock.patch.object(cleanup_engine, "sys", SimpleNamespace(platform="linux")),
                ):
                    self.assertIsNone(read(4242))
            with (
                mock.patch.object(cleanup_engine, "proc_text", side_effect=PermissionError),
                mock.patch.object(cleanup_engine, "sys", SimpleNamespace(platform="linux")),
                self.assertRaises(Unreadable),
            ):
                read(4242)

    def test_an_enumeration_opens_no_stat_file_after_its_bound(self) -> None:
        clock = Clock()
        opened: list[float] = []

        def text(pid: int) -> str:
            opened.append(clock.now)
            clock.sleep(0.06)
            return f"{pid} (a) {self.FIELDS}\n"

        teardown = cleanup_engine.Teardown(0.05, clock=clock.monotonic, sleep=clock.sleep)
        names = [str(os.getpid()), str(UNUSED), str(UNUSED + 1)]
        with (
            mock.patch.object(cleanup_engine, "sys", SimpleNamespace(platform="linux")),
            mock.patch.object(os, "listdir", return_value=names),
            mock.patch.object(cleanup_engine, "proc_text", text),
            self.assertRaises(cleanup_engine.TimeUp),
        ):
            teardown.members(4241, 0.05)
        self.assertEqual([0.0], opened, "a stat file was opened at or after the bound of the enumeration")


class MacInterfaceTest(unittest.TestCase):
    """The ``proc_pidinfo`` records of libproc: ``PROC_PIDTBSDINFO`` (the start time, refused for another user's process) and ``PROC_PIDT_SHORTBSDINFO`` (the
    status, given for every process), and ``getsid`` for the session."""

    def info(self, **fields: int) -> cleanup_engine.BsdInfo:
        record = cleanup_engine.BsdInfo()
        record.pbi_pid, record.pbi_ppid, record.pbi_pgid, record.pbi_status = 4242, 1, 4242, 3
        record.pbi_start_tvsec, record.pbi_start_tvusec = 1_796_794_022, 460_575
        for name, value in fields.items():
            setattr(record, name, value)
        return record

    def short(self, **fields: int) -> cleanup_engine.ShortInfo:
        record = cleanup_engine.ShortInfo()
        record.pbsi_pid, record.pbsi_ppid, record.pbsi_pgid, record.pbsi_status = 4242, 1, 4242, 3
        for name, value in fields.items():
            setattr(record, name, value)
        return record

    def library(self, size: int, error: int = 0, **fields: int) -> SimpleNamespace:
        def pidinfo(_pid: int, flavor: int, _argument: int, buffer: Any, _size: int) -> int:
            record = self.info(**fields) if flavor == cleanup_engine.PROC_PIDTBSDINFO else self.short(**fields)
            ctypes.memmove(buffer, ctypes.byref(record), ctypes.sizeof(record))
            ctypes.set_errno(error)
            return size

        return SimpleNamespace(proc_pidinfo=pidinfo)

    def read(self, library: SimpleNamespace) -> Row | None:
        with mock.patch.object(cleanup_engine, "sys", SimpleNamespace(platform="darwin")), mock.patch.object(cleanup_engine, "libproc", return_value=library):
            return cleanup_engine.read_row(4242)

    def read_the_session(self, library: SimpleNamespace, getsid: Any = lambda _pid: 4241) -> int | None:
        with (
            mock.patch.object(cleanup_engine, "sys", SimpleNamespace(platform="darwin")),
            mock.patch.object(cleanup_engine, "libproc", return_value=library),
            mock.patch.object(os, "getsid", getsid),
        ):
            return cleanup_engine.read_session(4242)

    def test_a_whole_record_gives_the_row_with_the_start_time_in_microseconds(self) -> None:
        self.assertEqual(Row(4242, 1_796_794_022_460_575), self.read(self.library(ctypes.sizeof(cleanup_engine.BsdInfo))))

    def test_a_zombie_and_a_record_of_another_process_are_not_a_whole_answer(self) -> None:
        whole = ctypes.sizeof(cleanup_engine.BsdInfo)
        self.assertIsNone(self.read(self.library(whole, pbi_status=5)))
        for fields in ({"pbi_pid": 4243}, {"pbi_start_tvsec": 0}):
            with self.subTest(fields=fields), self.assertRaises(Unreadable):
                self.read(self.library(whole, **fields))

    def test_a_short_reply_or_a_failure_is_unreadable_and_only_a_missing_process_is_none(self) -> None:
        whole = ctypes.sizeof(cleanup_engine.BsdInfo)
        for size, error in ((whole - 8, 0), (-1, errno.EINVAL), (0, errno.EINVAL), (0, 0), (0, errno.EPERM)):
            with self.subTest(size=size, error=error), self.assertRaises(Unreadable):
                self.read(self.library(size, error))
        self.assertIsNone(self.read(self.library(0, errno.ESRCH)))

    def test_a_library_that_cannot_be_loaded_is_unreadable_and_not_a_raw_error(self) -> None:
        with (
            mock.patch.object(cleanup_engine, "LIBPROC", []),
            mock.patch.object(cleanup_engine, "sys", SimpleNamespace(platform="darwin")),
            mock.patch.object(ctypes, "CDLL", side_effect=OSError("a stand-in failure")),
            self.assertRaises(Unreadable),
        ):
            cleanup_engine.read_row(4242)

    def test_a_refused_record_is_a_refusal_and_never_the_end_of_a_process(self) -> None:
        with self.assertRaises(cleanup_engine.Refused):
            self.read(self.library(0, errno.EPERM))
        with self.assertRaises(cleanup_engine.Refused):
            self.read_the_session(self.library(0, errno.EPERM))

    def test_the_session_comes_from_getsid_after_a_whole_short_record_and_a_zombie_or_a_missing_process_is_none(self) -> None:
        whole = ctypes.sizeof(cleanup_engine.ShortInfo)
        self.assertEqual(4241, self.read_the_session(self.library(whole)))
        self.assertIsNone(self.read_the_session(self.library(whole, pbsi_status=5)))
        self.assertIsNone(self.read_the_session(self.library(0, errno.ESRCH)))

        def vanished(_pid: int) -> int:
            raise ProcessLookupError

        self.assertIsNone(self.read_the_session(self.library(whole), vanished))

    def test_a_session_that_is_not_read_whole_is_unreadable_or_refused(self) -> None:
        whole = ctypes.sizeof(cleanup_engine.ShortInfo)
        with self.assertRaises(Unreadable):
            self.read_the_session(self.library(whole - 8))
        with self.assertRaises(Unreadable):
            self.read_the_session(self.library(whole, pbsi_pid=4243))

        def refused(_pid: int) -> int:
            raise PermissionError

        def failed(_pid: int) -> int:
            raise OSError(errno.EINVAL, "a stand-in failure")

        with self.assertRaises(cleanup_engine.Refused):
            self.read_the_session(self.library(whole), refused)
        with self.assertRaises(Unreadable):
            self.read_the_session(self.library(whole), failed)

    def test_the_pid_list_that_fills_its_buffer_is_read_again_with_a_larger_one(self) -> None:
        sizes: list[int] = []

        def listpids(_kind: int, _info: int, buffer: Any, size: int) -> int:
            sizes.append(size)
            written = min(size, 4 * 3000)
            ctypes.memmove(buffer, (ctypes.c_int * (written // 4))(*range(1, written // 4 + 1)), written)
            return written

        with (
            mock.patch.object(cleanup_engine, "sys", SimpleNamespace(platform="darwin")),
            mock.patch.object(cleanup_engine, "libproc", return_value=SimpleNamespace(proc_listpids=listpids)),
        ):
            pids = cleanup_engine.process_ids()
        self.assertGreater(len(sizes), 1)
        self.assertEqual(list(range(1, 3001)), pids)


class ThisMachineTest(unittest.TestCase):
    def test_the_reads_of_this_process_agree_with_the_operating_system(self) -> None:
        self.assertEqual(os.getsid(0), REAL_SESSION(os.getpid()))
        own = REAL_READ(os.getpid())
        self.assertIsNotNone(own)
        self.assertEqual(own, REAL_READ(os.getpid()))
        self.assertIsNone(REAL_READ(UNUSED))
        self.assertIsNone(REAL_SESSION(UNUSED))

    def test_a_whole_enumeration_reads_every_process_of_this_machine_other_users_included_and_shows_this_one(self) -> None:
        """The measure that the design rests on: no row of the machine is refused or unreadable, so an empty session is a whole answer."""
        self.assertIn(os.getpid(), cleanup_engine.session_members(os.getsid(0), lambda: None))
        self.assertEqual([], cleanup_engine.session_members(UNUSED, lambda: None))

    def test_a_list_without_this_process_is_not_whole(self) -> None:
        with (
            mock.patch.object(cleanup_engine, "process_ids", return_value=[1]),
            mock.patch.object(cleanup_engine, "read_session", return_value=1),
            self.assertRaises(Unreadable),
        ):
            cleanup_engine.session_members(1, lambda: None)

    def test_a_row_that_cannot_be_read_whole_or_is_refused_ends_the_enumeration_with_an_error(self) -> None:
        for error in (Unreadable("a stand-in failure"), cleanup_engine.Refused("a stand-in refusal")):
            with (
                self.subTest(error=type(error).__name__),
                mock.patch.object(cleanup_engine, "process_ids", return_value=[os.getpid(), UNUSED]),
                mock.patch.object(
                    cleanup_engine, "read_session", side_effect=lambda pid, error=error: 1 if pid == os.getpid() else (_ for _ in ()).throw(error)
                ),
                self.assertRaises(Unreadable),
            ):
                cleanup_engine.session_members(UNUSED, lambda: None)

    def test_a_listed_id_that_another_process_took_is_not_counted_as_a_member_of_the_session(self) -> None:
        """An ID that the list named and that another process took before its read shows that process's own session: it is not the run's."""
        reads = {os.getpid(): 5, UNUSED: 7}
        with (
            mock.patch.object(cleanup_engine, "process_ids", return_value=list(reads)),
            mock.patch.object(cleanup_engine, "read_session", side_effect=reads.get),
        ):
            self.assertEqual([], cleanup_engine.session_members(UNUSED + 1, lambda: None))
            self.assertEqual([UNUSED], cleanup_engine.session_members(7, lambda: None))

    def test_a_process_that_ended_between_the_list_and_its_read_is_gone_and_not_a_gap(self) -> None:
        reads = {os.getpid(): 5, UNUSED: None}
        with (
            mock.patch.object(cleanup_engine, "process_ids", return_value=list(reads)),
            mock.patch.object(cleanup_engine, "read_session", side_effect=reads.get),
        ):
            self.assertEqual([], cleanup_engine.session_members(UNUSED, lambda: None))


class RealProgramCase(unittest.TestCase):
    """A case with real programs that it started itself: each one is stopped and its session confirmed empty at the end of the case, whatever the case did."""

    def setUp(self) -> None:
        self.starts: list[cleanup_engine.Started] = []
        self.children: list[subprocess.Popen[Any]] = []
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="cleanup_engine_")))
        self.leftovers = own_process.Leftovers(self.folder)
        self.addCleanup(self.clean_up)

    def clean_up(self) -> None:
        """A program of the case that still runs is killed through its own child object, which the case started itself (no process ID is signalled), and
        every session that the case named must be empty once the leftovers are released."""
        for child in self.children:
            if child.poll() is None:
                child.kill()
            child.wait()
        self.assertTrue(self.leftovers.end(), "a leftover of the case did not end after its release")

    def start(self, argv: list[str] | None = None, **options: Any) -> subprocess.Popen[Any]:
        started = cleanup_engine.start(argv or SLEEP, **{**DISCARD, **options})
        child = started.__enter__()
        self.starts.append(started)
        self.children.append(child)
        self.leftovers.expect(child.pid)
        return child

    def start_with_descendant(self, tail: str) -> tuple[subprocess.Popen[Any], int]:
        """A shell that starts a leftover and then runs ``tail``; the leftover moves into a process group of its own (``setpgid``) and only then records
        its ID, on every system (``set -m`` of dash, Ubuntu's ``/bin/sh``, makes no group without a terminal)."""
        pids = self.folder / "pids"
        own_group = "import os, sys\nos.setpgid(0, 0)\nwith open(sys.argv[1], 'w') as ids:\n    ids.write(f'{os.getpid()}\\n')\n"
        code = own_group + own_process.wait_for_release_python(self.leftovers.release)
        leftover = f'{shlex.quote(sys.executable)} -I -c {shlex.quote(code)} "$1" >/dev/null 2>&1 &'
        child = self.start(["/bin/sh", "-c", f"{leftover} {tail}", "sh", str(pids)])
        deadline = time.monotonic() + WAIT_SECONDS
        while not (pids.exists() and pids.read_text().endswith("\n")):
            if time.monotonic() > deadline:
                raise TimeoutError("the test program did not record its descendant")
            time.sleep(0.02)
        return child, int(pids.read_text())

    def stop(self, child: subprocess.Popen[Any], seconds: float = DEADLINE) -> cleanup_engine.Run:
        return cleanup_engine.Teardown(seconds).stop(child)

    @contextlib.contextmanager
    def watched_signals(self) -> Iterator[mock.Mock]:
        """Every call of ``os.kill`` (the engine's one signal goes through ``Popen.send_signal``) is traced, and a group signal fails the case."""
        with mock.patch("os.kill", wraps=os.kill) as kill, mock.patch("os.killpg", side_effect=ProcessLookupError) as group:
            yield kill
        self.assertEqual([], group.mock_calls, "a process-group signal was sent")


class StopTest(RealProgramCase):
    def test_a_program_that_runs_is_killed_by_its_own_id_with_one_signal_and_confirmed(self) -> None:
        child = self.start()
        with self.watched_signals() as kill:
            run = self.stop(child)
        self.assertEqual([mock.call(child.pid, signal.SIGKILL)], kill.mock_calls)
        self.assertEqual((True, []), (run.confirmed, run.failures))
        self.assertEqual(-signal.SIGKILL, child.returncode)

    def test_a_descendant_is_never_signalled_and_leaves_the_stop_unconfirmed(self) -> None:
        child, descendant = self.start_with_descendant("wait")
        with self.watched_signals() as kill:
            run = self.stop(child, 1)
        self.assertEqual({child.pid}, {call.args[0] for call in kill.mock_calls})
        self.assertFalse(run.confirmed)
        self.assertTrue(any("still run" in failure for failure in run.failures), run.failures)
        self.assertTrue(own_process.alive(descendant), "the descendant was not started by the engine, so it is not signalled")

    def test_a_descendant_of_a_program_that_ended_by_itself_leaves_the_stop_unconfirmed_and_is_not_signalled(self) -> None:
        child, descendant = self.start_with_descendant("exit 0")
        child.wait()
        with self.watched_signals() as kill:
            run = self.stop(child, 1)
        self.assertEqual([], kill.mock_calls, "the program was reaped: its process ID is not touched again")
        self.assertFalse(run.confirmed)
        self.assertTrue(own_process.alive(descendant))

    def test_a_descendant_that_ends_by_itself_while_the_stop_waits_is_confirmed(self) -> None:
        child = self.start(["/bin/sh", "-c", "sleep 0.4 & wait"])
        time.sleep(0.2)
        run = self.stop(child)
        self.assertTrue(run.confirmed, run.failures)

    def test_a_program_that_ended_by_itself_is_confirmed_with_no_signal(self) -> None:
        child = self.start(["/usr/bin/true"])
        child.wait()
        with self.watched_signals() as kill:
            run = self.stop(child)
        self.assertEqual([], kill.mock_calls)
        self.assertTrue(run.confirmed, run.failures)

    def test_a_program_that_was_not_started_by_the_engine_is_not_signalled(self) -> None:
        child = subprocess.Popen(SLEEP, **DISCARD)  # noqa: S603 - a program that the engine did not start
        self.children.append(child)
        with self.watched_signals() as kill:
            run = self.stop(child)
        self.assertEqual([], kill.mock_calls)
        self.assertFalse(run.confirmed)
        self.assertIsNone(child.poll())

    def test_a_program_whose_start_time_was_not_recorded_is_not_signalled(self) -> None:
        with mock.patch.object(cleanup_engine, "read_row", side_effect=Unreadable("a stand-in failure")):
            child = self.start()
        with self.watched_signals() as kill:
            run = self.stop(child)
        self.assertEqual([], kill.mock_calls)
        self.assertFalse(run.confirmed)
        self.assertIsNone(child.poll())

    def test_a_program_whose_start_time_could_not_be_read_but_ended_by_itself_is_confirmed(self) -> None:
        """A setuid program (``ps``) is refused by the process interface: it needs no signal when it ends by itself, and its end is proved by its reap."""
        with mock.patch.object(cleanup_engine, "read_row", side_effect=Unreadable("a stand-in refusal")):
            child = self.start(["/usr/bin/true"])
        child.wait()
        with self.watched_signals() as kill:
            run = self.stop(child)
        self.assertEqual([], kill.mock_calls)
        self.assertTrue(run.confirmed, run.failures)

    def test_a_failed_cut_or_different_read_of_the_start_time_never_reaches_a_signal(self) -> None:
        clock = Clock()

        def failed(_pid: int) -> Row | None:
            raise Unreadable("a stand-in failure")

        def late(pid: int) -> Row | None:
            clock.now = DEADLINE + 1
            return REAL_READ(pid)

        def other(pid: int) -> Row | None:
            real = REAL_READ(pid)
            return None if real is None else Row(real.pid, real.start + 1)

        for name, read in (("failed", failed), ("cut off by the deadline", late), ("another start time", other)):
            with self.subTest(read=name):
                clock.now = 0.0
                child = self.start()
                teardown = cleanup_engine.Teardown(DEADLINE, clock=clock.monotonic, sleep=clock.sleep)
                began = time.monotonic()
                with mock.patch.object(cleanup_engine, "read_row", read), self.watched_signals() as kill:
                    run = teardown.stop(child)
                self.assertLess(time.monotonic() - began, 3, "a program that was not signalled is not waited for")
                if read is not late:
                    self.assertEqual(0.0, clock.now, "the stop did not wait on its teardown's clock for a program that it did not signal")
                self.assertEqual([], kill.mock_calls)
                self.assertFalse(run.confirmed)
                self.assertIsNone(child.poll(), "a program that was not signalled still runs")

    def test_a_stop_inside_a_cleanup_whose_deadline_passed_reads_and_sends_nothing(self) -> None:
        clock = Clock()
        child = self.start()
        teardown = cleanup_engine.Teardown(DEADLINE, clock=clock.monotonic, sleep=clock.sleep)
        with (
            teardown.held(),
            mock.patch.object(cleanup_engine, "read_row", side_effect=AssertionError("a read")) as read,
            mock.patch.object(cleanup_engine, "read_session", side_effect=AssertionError("a session")) as session,
            self.watched_signals() as kill,
        ):
            clock.now = DEADLINE
            with self.assertRaises(process.ProcessGroupSurvived):
                process.stop_group(child)
        self.assertEqual([], read.mock_calls + session.mock_calls + kill.mock_calls)
        self.assertIsNone(child.poll())

    def test_an_interrupt_during_the_stop_is_raised_after_the_program_is_killed(self) -> None:
        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        self.addCleanup(signal.signal, signal.SIGINT, previous)
        for name, interrupt in (("a signal", lambda: signal.raise_signal(signal.SIGINT)), ("an error of the step", self.raise_interrupt)):
            with self.subTest(interrupt=name):
                child = self.start()

                def members(_session: int, _check: object, interrupt: Callable[[], None] = interrupt) -> list[int]:
                    interrupt()
                    return []

                with mock.patch.object(cleanup_engine, "session_members", members), self.assertRaises(KeyboardInterrupt):
                    self.stop(child)
                self.assertEqual(-signal.SIGKILL, child.returncode)

    @staticmethod
    def raise_interrupt() -> None:
        raise KeyboardInterrupt


class SessionTest(RealProgramCase):
    """The stop is confirmed by the session ID (finding: a subgroup member whose leader had exited spawned a helper and exited during the reap)."""

    def test_a_member_of_another_process_group_of_the_session_is_a_process_of_the_run(self) -> None:
        """The program starts a leftover in a process group of its own (``setpgid``): the group's leader may exit, and the leftover is still in the session."""
        child, descendant = self.start_with_descendant("wait")
        self.assertNotEqual(os.getpgid(descendant), os.getpgid(child.pid))
        self.assertEqual(child.pid, os.getsid(descendant))
        run = self.stop(child, 1)
        self.assertFalse(run.confirmed, "the leftover of the session ran when the stop was confirmed")
        self.assertTrue(own_process.alive(descendant))

    def test_a_helper_that_a_leaving_member_starts_while_the_program_is_reaped_is_found_by_its_session(self) -> None:
        """Sol's native subgroup probe: a member whose group leader exited starts a helper and ends during the reap; the helper stays in the session."""
        standin = Path(__file__).with_name("process_stand_in.py")
        folder = self.folder
        self.addCleanup((folder / "done").touch)
        root = cleanup_engine.start([sys.executable, "-I", "-B", str(standin), "root", str(folder)], **DISCARD)
        child = root.__enter__()
        self.children.append(child)
        self.leftovers.expect(child.pid)
        wait_for(lambda: (folder / "ready").exists() and len((folder / "ready").read_text().split()) == 2)
        group, peer = (int(word) for word in (folder / "ready").read_text().split())
        self.assertIsNone(REAL_READ(group), "the subgroup leader exited and was reaped before the enumeration")

        class OrderedStop(cleanup_engine.Teardown):
            def reap(self, run: cleanup_engine.Run, child: subprocess.Popen[Any], deadline: float) -> None:
                super().reap(run, child, deadline)
                (folder / "leave_peer").touch()
                wait_for(lambda: (folder / "helper").exists() and bool((folder / "helper").read_text()))
                wait_for(lambda: REAL_READ(peer) is None)

        run = OrderedStop(4).stop(child)
        self.assertFalse(run.confirmed, "the stop was confirmed while the helper of the original subgroup ran")
        (folder / "done").touch()

    def test_a_process_that_started_a_session_of_its_own_is_outside_the_run_and_is_not_signalled(self) -> None:
        """The known limit of the criterion: a descendant that leaves the session (``setsid``) is not seen, so it is not waited for or signalled."""
        pids = self.folder / "pids"
        wait = own_process.wait_for_release_python(self.leftovers.release)
        leaver = f"import os, sys; os.setsid(); open(sys.argv[1], 'w').write(str(os.getsid(0)))\n{wait}"
        parent = f"import subprocess, sys, time; subprocess.Popen([sys.executable, '-I', '-c', {leaver!r}, sys.argv[1]]); time.sleep(30)"
        child = self.start([sys.executable, "-I", "-c", parent, str(pids)])
        wait_for(lambda: pids.exists() and pids.read_text() != "")
        session = int(pids.read_text())
        self.leftovers.expect(session)
        self.assertNotEqual(child.pid, session)
        with self.watched_signals() as kill:
            run = self.stop(child)
        self.assertEqual({child.pid}, {call.args[0] for call in kill.mock_calls})
        self.assertTrue(run.confirmed, run.failures)
        self.assertTrue(own_process.alive(session), "the leaver was not signalled and still runs in its own session")


class ConfirmationTest(unittest.TestCase):
    """A stop is confirmed only by two whole enumerations in a row after the last signal that find no process in the session."""

    def stand_in(self) -> tuple[SimpleNamespace, cleanup_engine.Teardown, Clock]:
        clock = Clock()
        child = SimpleNamespace(pid=UNUSED, stdin=None, stdout=None, stderr=None, ended=False, signals=[], wait=mock.Mock(return_value=0))

        def send(number: int) -> None:
            child.signals.append(number)
            child.ended = True

        child.poll, child.send_signal = (lambda: 0 if child.ended else None), send
        vars(child)[cleanup_engine.RECORD] = cleanup_engine.Recorded(IDENTITY)
        return child, cleanup_engine.Teardown(0.2, clock=clock.monotonic, sleep=clock.sleep), clock

    def stop(self, members: Callable[[int, Any], list[int]], *, identity: Row | None = IDENTITY) -> tuple[cleanup_engine.Run, SimpleNamespace]:
        child, teardown, _clock = self.stand_in()
        self.child = child
        with mock.patch.object(cleanup_engine, "read_row", return_value=identity), mock.patch.object(cleanup_engine, "session_members", members):
            return teardown.stop(child), child  # type: ignore[arg-type]

    def test_two_empty_enumerations_in_a_row_after_the_kill_confirm(self) -> None:
        reads: list[bool] = []

        def members(*_: Any) -> list[int]:
            reads.append(self.child.ended)
            return []

        run, child = self.stop(members)
        self.assertEqual([signal.SIGKILL], child.signals)
        self.assertEqual([True, True], reads, "both enumerations came after the kill")
        self.assertTrue(run.confirmed, run.failures)

    def test_one_empty_enumeration_then_a_member_starts_the_count_again(self) -> None:
        answers = iter([[], [UNUSED + 1], [], []])
        run, _child = self.stop(lambda *_: next(answers))
        self.assertTrue(run.confirmed, run.failures)
        self.assertEqual([], list(answers), "four enumerations were read: the member reset the count")

    def test_one_empty_enumeration_alone_is_not_a_confirmation(self) -> None:
        clock = Clock()
        child, teardown, _ = self.stand_in()
        teardown = cleanup_engine.Teardown(0.05, clock=clock.monotonic, sleep=clock.sleep)
        reads: list[int] = []

        def members(_session: int, _check: Any) -> list[int]:
            reads.append(1)
            clock.now = 0.05 if len(reads) == 1 else clock.now
            return []

        with mock.patch.object(cleanup_engine, "read_row", return_value=Row(UNUSED, 7)), mock.patch.object(cleanup_engine, "session_members", members):
            run = teardown.stop(child)  # type: ignore[arg-type]
        self.assertFalse(run.confirmed, run.failures)

    def test_an_unreadable_or_refused_row_is_never_an_end(self) -> None:
        for error in (Unreadable("a stand-in failure"), cleanup_engine.Refused("a stand-in refusal EPERM")):
            with self.subTest(error=type(error).__name__):

                def members(*_: Any, error: Exception = error) -> list[int]:
                    raise error

                run, _child = self.stop(members)
                self.assertFalse(run.confirmed)
                self.assertTrue(any("could not be enumerated whole" in failure for failure in run.failures), run.failures)

    def test_a_row_that_is_unreadable_once_and_then_whole_twice_confirms(self) -> None:
        answers: list[Any] = [Unreadable("a stand-in failure"), [], []]

        def members(*_: Any) -> list[int]:
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return list(answer)

        run, _child = self.stop(members)
        self.assertEqual(([], True), (answers, run.confirmed))

    def test_a_verdict_that_comes_at_the_deadline_is_not_a_confirmation(self) -> None:
        clock = Clock()
        child, _, _ = self.stand_in()
        teardown = cleanup_engine.Teardown(1.0, clock=clock.monotonic, sleep=clock.sleep)
        reads: list[int] = []
        real_before = cleanup_engine.Teardown.before

        def late(self: cleanup_engine.Teardown, by: float, step: str) -> None:
            if step == "the enumeration was judged":
                clock.now = by
            real_before(self, by, step)

        def members(*_: Any) -> list[int]:
            reads.append(1)
            return []

        with (
            mock.patch.object(cleanup_engine, "read_row", return_value=Row(UNUSED, 7)),
            mock.patch.object(cleanup_engine, "session_members", members),
            mock.patch.object(cleanup_engine.Teardown, "before", late),
        ):
            run = teardown.stop(child)  # type: ignore[arg-type]
        self.assertFalse(run.confirmed, run.failures)
        self.assertEqual([1], reads, "no enumeration was read after the deadline")

    def test_an_enumeration_that_ends_at_the_deadline_proves_nothing(self) -> None:
        clock = Clock()
        child, _, _ = self.stand_in()
        teardown = cleanup_engine.Teardown(1.0, clock=clock.monotonic, sleep=clock.sleep)

        def members(_session: int, _check: Any) -> list[int]:
            clock.now = 1.0
            return []

        with mock.patch.object(cleanup_engine, "read_row", return_value=Row(UNUSED, 7)), mock.patch.object(cleanup_engine, "session_members", members):
            run = teardown.stop(child)  # type: ignore[arg-type]
        self.assertFalse(run.confirmed, run.failures)

    def test_a_program_that_the_interface_shows_as_gone_needs_no_signal(self) -> None:
        run, child = self.stop(lambda *_: [], identity=None)
        self.assertEqual(([], True), (child.signals, run.confirmed), "a program that the interface shows as gone (a zombie) is not signalled")


class CreationTest(RealProgramCase):
    """The identity is read when the program is created, from its own unreaped child, with the stop signals held."""

    def test_the_start_time_is_read_once_at_the_creation_before_any_poll_or_wait_and_a_later_stop_does_not_enroll_by_a_later_read(self) -> None:
        order: list[str] = []
        real_poll, real_read = subprocess.Popen.poll, cleanup_engine.read_row

        def poll(self: subprocess.Popen[Any]) -> int | None:
            order.append("poll")
            return real_poll(self)

        def read(pid: int) -> Row | None:
            order.append("read")
            return real_read(pid)

        with mock.patch.object(subprocess.Popen, "poll", poll), mock.patch.object(cleanup_engine, "read_row", read):
            child = self.start(["/usr/bin/true"])
            self.assertEqual(["read"], order, "the first thing that read or polled the program is the read of its start time")
            recorded = cleanup_engine.recorded_of(child)
        self.assertIsNotNone(recorded)

    def test_a_started_program_leads_a_session_of_its_own_and_its_record_is_its_start_time(self) -> None:
        child = self.start()
        self.assertEqual(child.pid, os.getsid(child.pid), "the program's session ID is its process ID")
        self.assertNotEqual(os.getsid(0), os.getsid(child.pid))
        recorded = cleanup_engine.recorded_of(child)
        self.assertEqual(REAL_READ(child.pid), None if recorded is None else recorded.row)

    def test_a_program_that_ended_before_its_record_was_read_is_recorded_as_ended_and_confirmed_without_a_signal(self) -> None:
        with mock.patch.object(cleanup_engine, "read_row", return_value=None):
            child = self.start(["/usr/bin/true"])
        child.wait()
        with self.watched_signals() as kill:
            run = self.stop(child)
        self.assertEqual(([], True), (kill.mock_calls, run.confirmed))

    def test_an_interrupt_right_after_start_returned_still_stops_the_program(self) -> None:
        """Ctrl-C in the body of ``with start(...)``: the program is killed, its session is confirmed empty, and the interrupt goes on."""
        children: list[subprocess.Popen[Any]] = []
        with self.assertRaises(KeyboardInterrupt), cleanup_engine.start(SLEEP, **DISCARD) as child:
            children.append(child)
            raise KeyboardInterrupt
        self.assertEqual(-signal.SIGKILL, children[0].returncode)
        self.assertTrue(own_process.session_empty(children[0].pid, WAIT_SECONDS))

    def test_a_signal_that_arrives_while_the_start_time_is_read_stops_the_program_and_is_raised(self) -> None:
        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        self.addCleanup(signal.signal, signal.SIGINT, previous)
        started: list[subprocess.Popen[Any]] = []
        real_popen = subprocess.Popen

        def popen(*arguments: Any, **options: Any) -> subprocess.Popen[Any]:
            started.append(real_popen(*arguments, **options))
            return started[-1]

        def read(pid: int) -> Row | None:
            signal.raise_signal(signal.SIGINT)
            return REAL_READ(pid)

        with mock.patch.object(subprocess, "Popen", popen), mock.patch.object(cleanup_engine, "read_row", read), self.assertRaises(KeyboardInterrupt):
            cleanup_engine.start(SLEEP, **DISCARD).__enter__()
        self.assertEqual(1, len(started))
        self.assertEqual(-signal.SIGKILL, started[0].poll(), "the program that was recorded when the signal came was stopped")

    def test_an_interrupt_error_that_ends_the_read_of_the_start_time_leaves_the_program_unconfirmed_and_unsignalled(self) -> None:
        """A read that raised is not a whole identity: the program is not signalled, and the stop says so, chained to the interrupt."""
        started: list[subprocess.Popen[Any]] = []
        real_popen = subprocess.Popen

        def popen(*arguments: Any, **options: Any) -> subprocess.Popen[Any]:
            started.append(real_popen(*arguments, **options))
            self.children.append(started[-1])
            self.leftovers.expect(started[-1].pid)
            return started[-1]

        with (
            mock.patch.object(subprocess, "Popen", popen),
            mock.patch.object(cleanup_engine, "read_row", side_effect=[KeyboardInterrupt, REAL_READ(os.getpid())]),
            self.assertRaises(process.ProcessGroupSurvived) as caught,
        ):
            cleanup_engine.start(SLEEP, stop_seconds=0.5, **DISCARD).__enter__()
        self.assertIsInstance(caught.exception.__cause__, KeyboardInterrupt)
        self.assertIsNone(started[0].poll(), "a program whose start time was not read whole is not signalled")

    def test_an_interrupt_whose_stop_cannot_be_confirmed_raises_the_survivor_error_chained_to_it(self) -> None:
        children: list[subprocess.Popen[Any]] = []
        real_popen = subprocess.Popen

        def popen(*arguments: Any, **options: Any) -> subprocess.Popen[Any]:
            children.append(real_popen(*arguments, **options))
            self.children.append(children[-1])
            self.leftovers.expect(children[-1].pid)
            return children[-1]

        with (
            mock.patch.object(subprocess, "Popen", popen),
            mock.patch.object(cleanup_engine, "read_row", side_effect=Unreadable("a stand-in failure")),
            self.assertRaises(process.ProcessGroupSurvived) as caught,
            cleanup_engine.start(SLEEP, stop_seconds=0.5, **DISCARD),
        ):
            raise KeyboardInterrupt
        self.assertIsInstance(caught.exception.__cause__, KeyboardInterrupt)
        self.assertIsNone(children[0].poll(), "a program whose start time cannot be read is not signalled")

    def test_the_creation_holds_the_python_handlers_of_the_stop_signals_and_puts_them_back(self) -> None:
        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        self.addCleanup(signal.signal, signal.SIGINT, previous)
        seen: list[Any] = []

        def read(pid: int) -> Row | None:
            seen.append(signal.getsignal(signal.SIGINT))
            return REAL_READ(pid)

        with mock.patch.object(cleanup_engine, "read_row", read):
            self.start()
        self.assertNotEqual(signal.default_int_handler, seen[0], "no Python handler could raise during the creation")
        self.assertEqual(signal.default_int_handler, signal.getsignal(signal.SIGINT))
        masked = subprocess.run(  # noqa: S603 - a finite local program
            [sys.executable, "-I", "-c", "import signal; print(signal.pthread_sigmask(signal.SIG_BLOCK, []) == set())"],
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual("True\n", masked.stdout)

    def test_a_start_inside_a_cleanup_whose_deadline_passed_starts_nothing(self) -> None:
        clock = Clock()
        teardown = cleanup_engine.Teardown(1.0, clock=clock.monotonic, sleep=clock.sleep)
        with teardown.held(), mock.patch.object(subprocess, "Popen", side_effect=AssertionError("a start")) as popen:
            clock.now = 1.0
            with self.assertRaises(cleanup_engine.TimeUp):
                cleanup_engine.start(SLEEP, **DISCARD).__enter__()
        popen.assert_not_called()

    def test_a_start_time_that_was_read_at_the_deadline_of_the_cleanup_is_not_stored(self) -> None:
        clock = Clock()
        teardown = cleanup_engine.Teardown(1.0, clock=clock.monotonic, sleep=clock.sleep)

        def late(pid: int) -> Row | None:
            clock.now = 1.0
            return REAL_READ(pid)

        with teardown.held(), mock.patch.object(cleanup_engine, "read_row", late):
            child = self.start()
        recorded = cleanup_engine.recorded_of(child)
        self.assertEqual((None, True), (None if recorded is None else recorded.row, recorded is not None and recorded.unread is not None))


class VerdictTest(RealProgramCase):
    def test_a_stop_that_the_teardown_ran_and_did_not_confirm_fails_the_stops(self) -> None:
        for survivor in (False, True):
            with self.subTest(survivor=survivor):
                child = self.start()
                teardown = cleanup_engine.Teardown(0.5)
                with mock.patch.object(cleanup_engine, "session_members", lambda *_, survivor=survivor: [UNUSED] if survivor else []):
                    teardown.stop(child)
                self.assertEqual(not survivor, teardown.stops_confirmed())

    def test_a_stop_that_a_caller_kept_fails_the_stops(self) -> None:
        teardown = cleanup_engine.Teardown(DEADLINE)
        self.assertTrue(teardown.stops_confirmed())
        teardown.not_confirmed("a stand-in client: its stop was not confirmed")
        self.assertFalse(teardown.stops_confirmed())


class CheckerTest(RealProgramCase):
    """The checker of a runner checkout's environment (``runner_environment.run_bounded``) runs the same engine."""

    def watch(self) -> contextlib.AbstractContextManager[Any]:
        """Note each program that the checker starts: its ID is its session, which the case releases and confirms empty at its end."""
        case = self

        class Watched(subprocess.Popen):  # type: ignore[type-arg]
            def __init__(self, *arguments: Any, **options: Any) -> None:
                super().__init__(*arguments, **options)
                case.children.append(self)
                case.leftovers.expect(self.pid)

        return mock.patch.object(subprocess, "Popen", Watched)

    def run_checker(self, argv: list[str], seconds: int = 1) -> str:
        with self.watch(), mock.patch.object(checker, "STOP_SECONDS", 1):
            try:
                checker.run_bounded(argv, seconds)
            except checker.EnvironmentCheckError as error:
                return str(error)
        return ""

    def leftover_script(self, tail: str) -> str:
        return f"({own_process.wait_for_release_shell('RELEASE')}) </dev/null >/dev/null 2>&1 & {tail}"

    def test_a_program_that_passes_its_deadline_is_stopped_and_the_check_says_so(self) -> None:
        self.assertIn("was stopped", self.run_checker(SLEEP))

    def test_a_descendant_of_a_program_that_passes_its_deadline_is_named_as_possibly_left(self) -> None:
        with mock.patch.dict(os.environ, {"RELEASE": str(self.leftovers.release)}):
            said = self.run_checker(["/bin/sh", "-c", self.leftover_script("wait")])
        self.assertIn("may be left", said)

    def test_an_interrupt_during_the_wait_is_raised_after_the_stop_and_a_stop_that_left_a_process_says_so(self) -> None:
        marker = self.folder / "marker"

        def waiting(_self: subprocess.Popen[Any], *_arguments: object, **_options: object) -> tuple[str, str]:
            wait_for(marker.exists)
            raise KeyboardInterrupt

        with (
            self.watch(),
            mock.patch.dict(os.environ, {"RELEASE": str(self.leftovers.release)}),
            mock.patch.object(checker, "STOP_SECONDS", 1),
            mock.patch.object(subprocess.Popen, "communicate", waiting),
            contextlib.redirect_stderr(io.StringIO()) as said,
            self.assertRaises(KeyboardInterrupt),
        ):
            checker.run_bounded(["/bin/sh", "-c", self.leftover_script('echo started > "$1"; wait'), "sh", str(marker)], 1)
        self.assertEqual(f"{checker.INTERRUPTED_TEXT}\n", said.getvalue())

    def test_a_program_that_exits_while_its_helper_runs_fails_the_check_and_the_helper_is_not_signalled(self) -> None:
        with (
            self.watch(),
            mock.patch.dict(os.environ, {"RELEASE": str(self.leftovers.release)}),
            mock.patch.object(checker, "STOP_SECONDS", 0.25),
            self.assertRaisesRegex(checker.EnvironmentCheckError, "a process of its run may be left"),
        ):
            checker.run_bounded(["/bin/sh", "-c", self.leftover_script('echo "Python 1"; exit 0')], 5)

    def test_a_program_that_exits_with_no_helper_still_passes_with_its_output(self) -> None:
        self.assertEqual((0, "Python 1\n"), checker.run_bounded(["/bin/sh", "-c", "echo 'Python 1'"], 5))

    def test_a_ctrl_c_right_after_the_start_stops_the_checkers_program(self) -> None:
        def interrupted(*_arguments: object, **_options: object) -> tuple[str, str]:
            raise KeyboardInterrupt

        with self.watch(), mock.patch.object(subprocess.Popen, "communicate", interrupted), self.assertRaises(KeyboardInterrupt):
            checker.run_bounded(SLEEP, 5)
        self.assertEqual(-signal.SIGKILL, self.children[-1].poll())


class CancellableReapTest(unittest.TestCase):
    def test_a_stop_that_arrived_before_the_reap_of_a_command_does_not_cut_the_reap_short(self) -> None:
        """A command whose readiness read passes its deadline after a stop arrived is stopped by the launcher; the reap of that stop is a wait of a cleanup,
        so its slices go on until the program is reaped (``run_save.AdmittedPopen.stop_if_arrived``)."""
        controller = run_save.StopController()
        waits: list[float] = []

        def start(program: Any, argv: list[str], **_options: object) -> None:
            program.args, program.pid = argv, UNUSED
            program.stdin, program.stdout, program.stderr = mock.Mock(), mock.Mock(), None

        def readiness(*_arguments: object) -> bytes:
            controller.arrive(signal.SIGINT)
            raise subprocess.TimeoutExpired("stand-in readiness", 1)

        def poll(_program: Any) -> int | None:
            return 0 if len(waits) > 1 else None

        def wait(_program: Any, timeout: float | None = None) -> int:
            waits.append(timeout or 0.0)
            if len(waits) == 1:
                raise subprocess.TimeoutExpired("stand-in reap", timeout or 0.0)
            return 0

        with (
            mock.patch.object(cleanup_engine, "session_members", lambda *_: []),
            mock.patch.object(cleanup_engine, "read_row", return_value=None),
            mock.patch.object(run_save, "STOPS", [controller]),
            mock.patch.object(subprocess.Popen, "__init__", start),
            mock.patch.object(subprocess.Popen, "poll", poll),
            mock.patch.object(subprocess.Popen, "wait", wait),
            mock.patch.object(process, "resolve", return_value="/stand-in"),
            mock.patch.object(process, "read_until", readiness),
            run_save.admitted_programs(),
            run_save.cancellable(),
            self.assertRaises(subprocess.TimeoutExpired),
        ):
            process.run_after_ready("stand-in", [], ready=b"ready", answer=lambda _: b"", ready_timeout=1, timeout=1)
        self.assertEqual(2, len(waits), "the reap went on after its first slice and reaped the program")


class CallerBoundaryTest(unittest.TestCase):
    """An interrupt at the line after ``start`` returned, in each launcher entry of ``scripts/process.py``, stops the program."""

    def interrupt_after_start(self, call: Callable[[], object], entry: Callable[..., Any]) -> subprocess.Popen[Any]:
        started: list[subprocess.Popen[Any]] = []
        real = subprocess.Popen

        def popen(*arguments: Any, **options: Any) -> subprocess.Popen[Any]:
            started.append(real(*arguments, **options))
            return started[-1]

        def interrupt_here(frame: FrameType, event: str, _arg: object) -> Any:
            if event == "line" and frame.f_code is entry.__code__ and frame.f_lineno == target:
                raise KeyboardInterrupt
            return interrupt_here

        lines, first = __import__("inspect").getsourcelines(entry)
        target = first + next(index for index, line in enumerate(lines) if "process.args = command[0]" in line)
        with mock.patch.object(subprocess, "Popen", popen):
            earlier = sys.gettrace()
            sys.settrace(interrupt_here)
            try:
                with self.assertRaises(KeyboardInterrupt):
                    call()
            finally:
                sys.settrace(earlier)
        self.assertEqual(1, len(started))
        self.addCleanup(self.kill_if_running, started[0])
        return started[0]

    @staticmethod
    def kill_if_running(child: subprocess.Popen[Any]) -> None:
        if child.poll() is None:
            child.kill()

    def test_every_launcher_entry_stops_its_program_when_an_interrupt_comes_after_the_start(self) -> None:
        entries: dict[str, tuple[Callable[[], object], Callable[..., Any]]] = {
            "run_command": (lambda: process.run_command("/bin/sleep", ["30"], timeout=5), process.run_command),
            "run_bytes": (lambda: process.run_bytes("/bin/sleep", ["30"], timeout=5), process.run_bytes),
            "run_discarding_output": (lambda: process.run_discarding_output("/bin/sleep", ["30"], timeout=5), process.run_discarding_output),
            "run_after_ready": (
                lambda: process.run_after_ready("/bin/sleep", ["30"], ready=b"x", answer=lambda _: b"", ready_timeout=5, timeout=5),
                process.run_after_ready,
            ),
        }
        for name, (call, entry) in entries.items():
            with self.subTest(entry=name):
                self.assertEqual(-signal.SIGKILL, self.interrupt_after_start(call, entry).poll())


if __name__ == "__main__":
    unittest.main()
