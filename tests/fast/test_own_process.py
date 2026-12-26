"""The fixtures for leftover processes (``tests/fast/own_process.py``) signal no process.

A test signals only a program that it started itself, through its own child object (``Popen.kill`` of the object that it holds, or the cleanup engine's
``start``). A process that a program under test started is not the test's to signal: a later read of its process ID cannot say whose it was, and the ID may
have been given to another process. The leftovers of a test end by themselves when the test creates their release file. Failure modes covered:

- A fixture signals a process by an ID that it read from a file, or one that it sighted by a later read, after the ID was given to another process.
- A leftover that never ends by itself, so that a test that dies leaves it for long.
- A session that still holds a process is reported as ended, or one that cannot be enumerated whole is.
- A file of process IDs that names none, or holds another line, is read as an empty list.
- A test of this folder signals a process that it did not start (a bare process ID with a signal other than 0).
"""

from __future__ import annotations

import ast
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import cleanup_engine
from tests.fast import own_process

FAST = Path(__file__).parent
# The signals that end a process, as the names or numbers a test gives ``os.kill``.
ENDING = {"SIGKILL", "SIGTERM", "SIGINT", "SIGHUP", "SIGSTOP", "SIGQUIT", 9, 15, 2, 1, 19, 3}


class LeftoverTest(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="own_process_")))
        self.leftovers = own_process.Leftovers(self.folder)
        self.started: list[subprocess.Popen[Any]] = []
        self.addCleanup(self.finish)

    def finish(self) -> None:
        """A program of the case that still runs is ended through its own child object, and the case then waits for its session."""
        for child in self.started:
            if child.poll() is None:
                child.kill()
            child.wait()
        self.assertTrue(self.leftovers.end(), "a leftover of the case did not end after its release")

    def program(self, shell: str) -> subprocess.Popen[Any]:
        """A shell in a session of its own that the case started itself."""
        child = subprocess.Popen(  # noqa: S603 - a finite local program that the case ends through its own child object
            ["/bin/sh", "-c", shell],
            env={**os.environ, "RELEASE": str(self.leftovers.release)},
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        self.started.append(child)
        self.leftovers.expect(child.pid)
        return child

    def test_a_leftover_ends_by_itself_when_the_release_file_exists_and_nothing_is_signalled(self) -> None:
        child = self.program(f"{own_process.wait_for_release_shell('RELEASE')}")
        self.assertFalse(own_process.session_empty(child.pid, 0.3), "the leftover runs until it is released")
        with mock.patch("os.kill", side_effect=AssertionError("a process was signalled")):
            self.assertTrue(self.leftovers.end(5))
        child.wait(timeout=5)
        self.assertEqual(0, child.returncode)

    def test_a_leftover_that_is_never_released_ends_at_its_cap_and_not_later(self) -> None:
        """The cap is 60 seconds of 0.05 seconds ticks: the ticks are a bounded number, so that a test that dies leaves nothing for long."""
        self.assertEqual(60.0, own_process.CAP_TICKS * 0.05)
        self.assertIn(f"-lt {own_process.CAP_TICKS}", own_process.wait_for_release_shell("RELEASE"))
        self.assertIn(f"range({own_process.CAP_TICKS})", own_process.wait_for_release_python(self.folder / "release"))

    def test_the_python_wait_ends_when_the_release_file_exists(self) -> None:
        wait = own_process.wait_for_release_python(self.leftovers.release)
        child = subprocess.Popen([sys.executable, "-I", "-c", wait], start_new_session=True)  # noqa: S603 - a finite local program
        self.started.append(child)
        self.leftovers.expect(child.pid)
        self.assertFalse(own_process.session_empty(child.pid, 0.3))
        self.assertTrue(self.leftovers.end(5))
        child.wait(timeout=5)

    def test_a_session_that_cannot_be_enumerated_whole_is_never_reported_empty(self) -> None:
        for error in (cleanup_engine.Unreadable("a stand-in failure"), cleanup_engine.Refused("a stand-in refusal")):
            with mock.patch.object(cleanup_engine, "session_members", side_effect=error):
                self.assertFalse(own_process.session_empty(90000000, 0.3))

    def test_a_session_is_empty_only_after_two_whole_enumerations_in_a_row_that_show_no_process(self) -> None:
        answers = iter([[1], [], [2], [], []])
        with mock.patch.object(cleanup_engine, "session_members", side_effect=lambda *_: next(answers)):
            self.assertTrue(own_process.session_empty(90000001, 5))
        self.assertEqual([], list(answers), "the count started again after each enumeration that showed a process")

    def test_an_unused_session_is_empty_on_this_machine(self) -> None:
        self.assertTrue(own_process.session_empty(2**30, 5))


class IdFileTest(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="own_process_ids_")))

    def test_a_file_of_whole_positive_numbers_is_read_in_order(self) -> None:
        path = self.folder / "ids"
        path.write_text("12\n7\n")
        self.assertEqual([12, 7], own_process.own_ids(path))

    def test_a_file_that_names_no_process_or_holds_another_line_is_an_error(self) -> None:
        for text in ("", "\n", "12\nabc\n", "0\n", "-3\n", "1.5\n"):
            path = self.folder / "ids"
            path.write_text(text)
            with self.subTest(text=text), self.assertRaises(own_process.OwnProcessError):
                own_process.own_ids(path)

    def test_a_process_that_never_ends_is_not_gone_within_the_deadline_and_one_that_ended_is(self) -> None:
        path = self.folder / "ids"
        path.write_text(f"{os.getpid()}\n")
        self.assertFalse(own_process.gone_within(path, 0.2))
        child = subprocess.Popen(["/usr/bin/true"])  # noqa: S603 - a finite local program
        child.wait()
        path.write_text(f"{child.pid}\n")
        self.assertTrue(own_process.gone_within(path, 2))


class NoSignalTest(unittest.TestCase):
    def calls_to(self, path: Path) -> list[tuple[int, ast.Call]]:
        tree = ast.parse(path.read_text())
        found: list[tuple[int, ast.Call]] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in {"kill", "killpg", "send_signal"}:
                found.append((node.lineno, node))
        return found

    def test_the_fixture_module_has_no_call_that_signals(self) -> None:
        text = (FAST / "own_process.py").read_text()
        names = {node.attr for node in ast.walk(ast.parse(text)) if isinstance(node, ast.Attribute)}
        self.assertFalse(names & {"killpg", "send_signal"}, names)
        for _line, call in self.calls_to(FAST / "own_process.py"):
            self.assertEqual("0", ast.unparse(call.args[1]), "the only ``os.kill`` of the module is the existence check with signal 0")

    def test_no_test_of_the_fast_folder_signals_a_process_by_an_id_that_it_did_not_start(self) -> None:
        """A call of ``os.kill`` with a signal that ends a process is allowed only on this process (``os.getpid()``): a test ends a program through the child
        object that it started, and a leftover ends by itself."""
        for path in sorted(FAST.glob("*.py")):
            for line, call in self.calls_to(path):
                if not (isinstance(call.func, ast.Attribute) and isinstance(call.func.value, ast.Name) and call.func.value.id == "os") or len(call.args) < 2:
                    continue
                target, number = ast.unparse(call.args[0]), call.args[1]
                ending = (isinstance(number, ast.Attribute) and number.attr in ENDING) or (isinstance(number, ast.Constant) and number.value in ENDING)
                if number is not None and ending and "getpid()" not in target and "getppid()" not in target:
                    self.fail(f"{path.name}:{line} signals {target} with {ast.unparse(number)}: a test signals only a program that it started itself")

    def test_the_waits_of_a_leftover_have_a_cap(self) -> None:
        started = time.monotonic()
        subprocess.run(["/bin/sh", "-c", own_process.wait_for_release_shell("RELEASE")], env={**os.environ, "RELEASE": __file__}, check=True, timeout=5)  # noqa: S603
        self.assertLess(time.monotonic() - started, 2, "a release file that exists ends the wait at once")


if __name__ == "__main__":
    unittest.main()
