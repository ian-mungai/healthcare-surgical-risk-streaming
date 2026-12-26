"""The process launcher stops its program on every exit by the cleanup engine and confirms that no process of the run is left.

The launcher starts each program through the engine, which kills only that program, by its own process ID, and signals no process group and no descendant.
Each case runs a real shell that starts a ``sleep`` of its own and records both process IDs. Failure modes covered:

- A parent interrupt (Ctrl-C) or a deadline leaves the program running, or the original ``TimeoutExpired`` no longer reaches the caller.
- A descendant that outlives the program (a normal exit with its output closed, a deadline, a session of its own) is signalled, or the stop is confirmed
  while it runs. It must be reported as a failure and left to its owner.
- A program that cannot be signalled (its start time cannot be read) is reported as a failure and not as success.
- A failed cleanup after a deadline shows no argument of the timed-out command anywhere in the exception chain or its formatted traceback.
- A stop that came before the cleanup, an interrupt that another thread takes, or a cleanup in another thread, breaks the hold of the stop signals.
- A stop inside a cleanup with a deadline runs past that deadline.
- The result of a normal run and the ``check`` error are unchanged.
- Output that is asked for byte for byte comes back with its carriage returns and bytes that are not UTF-8, so a Git listing keeps each file name.
"""

from __future__ import annotations

import contextlib
import gc
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path
from subprocess import CalledProcessError
from typing import Any
from unittest import mock

from scripts import cleanup_engine, process
from scripts.process import run_command
from tests.fast import own_process, run_save
from tests.fast.traceback_support import raised_text

BUCKET = "example-private-bucket"
ROLE = "private_role_name"
START_SCRIPT = 'echo $$ > "$1"; (' + own_process.wait_for_release_shell("RELEASE") + ') >/dev/null 2>&1 & echo $! >> "$1"; {tail}'
# A program that records its ID and then becomes a ``sleep`` (the same process): it has no descendant.
ALONE_SCRIPT = 'echo $$ > "$1"; {before}exec sleep 60'
# A program that records its ID and then waits for the release file of the test and ends by itself, so that no test has to signal it when the launcher does
# not (the program is in no session but its own).
WAITING_SCRIPT = 'echo $$ > "$1"; ' + own_process.wait_for_release_shell("RELEASE")
# The shell records its own ID and starts a Python program in the background, which stays in the shell's session and forks a child. The child moves to a
# session of its own and forks a second child, which forks a grandchild there and exits: the program stays in the run's session, and the child and the
# grandchild are outside it. Each of them waits for the release file of the test and ends by itself. The shell waits until all four IDs are recorded
# (shell, grandchild, program, session leader).
NESTED_SCRIPT = 'echo $$ > "$1"; "$2" -c "$3" "$1" >/dev/null 2>&1 & while [ "$(wc -l < "$1")" -lt 4 ]; do sleep 0.02; done; {tail}'
NESTED_SESSION = """
import os, sys, time
release = os.environ["RELEASE"]


def hold():
    for _ in range(1200):
        if os.path.exists(release):
            return
        time.sleep(0.05)


if os.fork() == 0:
    os.setsid()
    if (middle := os.fork()) == 0:
        if (grandchild := os.fork()) == 0:
            hold()
            os._exit(0)
        with open(sys.argv[1], "a") as pids:
            pids.write(f"{grandchild}\\n")
        os._exit(0)
    os.waitpid(middle, 0)
    with open(sys.argv[1], "a") as pids:
        pids.write(f"{os.getppid()}\\n{os.getpid()}\\n")
    hold()
    os._exit(0)
hold()
"""
WAIT_SECONDS = 10


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


class LauncherTest(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="process_launcher_")
        self.addCleanup(folder.cleanup)
        self.pids = Path(folder.name) / "pids"
        # Cleanups run last in, first out: the leftovers are released and confirmed gone first, then the unreaped process objects of the launcher are collected
        # here. A case that makes the launcher report a survivor leaves its process object unreaped, and Python warns when it collects that object. Left to a
        # later collection, the warning would land in whichever test runs then and fail one that reads standard error.
        self.leftovers = own_process.Leftovers(Path(folder.name))
        self.addCleanup(self.collect_unreaped)
        self.addCleanup(self.release_leftovers)
        self.addCleanup(gc.collect)

    def collect_unreaped(self) -> None:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", ResourceWarning)
            gc.collect()

    def release_leftovers(self) -> None:
        """Release each leftover that a case's programs started and wait until the sessions that hold them are empty. The ID that the program recorded is its
        session, and no process is signalled."""
        for pid in self.started():
            self.leftovers.expect(pid)
        self.assertTrue(self.leftovers.end(), "a leftover of the case did not end after its release")

    def environment(self) -> dict[str, str]:
        return {**os.environ, "RELEASE": str(self.leftovers.release)}

    def started(self) -> list[int]:
        return [int(line) for line in self.pids.read_text().split()] if self.pids.exists() else []

    def wait_for_start(self, count: int = 2) -> None:
        deadline = time.monotonic() + WAIT_SECONDS
        while len(self.started()) < count:
            if time.monotonic() > deadline:
                raise TimeoutError("the test program did not record its process IDs")
            time.sleep(0.02)

    def run_program(self, tail: str, *, timeout: float = 30) -> process.CompletedProcess[str]:
        return run_command("sh", ["-c", START_SCRIPT.format(tail=tail), "sh", str(self.pids)], timeout=timeout, env=self.environment())

    def run_alone(self, before: str = "", *, timeout: float = 30) -> process.CompletedProcess[str]:
        return run_command("sh", ["-c", ALONE_SCRIPT.format(before=before), "sh", str(self.pids)], timeout=timeout, env=self.environment())

    def run_nested_session(self, tail: str, *, timeout: float) -> process.CompletedProcess[str]:
        arguments = ["-c", NESTED_SCRIPT.format(tail=tail), "sh", str(self.pids), sys.executable, NESTED_SESSION]
        return run_command("sh", arguments, timeout=timeout, env=self.environment())

    def assert_program_gone(self) -> None:
        self.assertTrue(self.started())
        with self.assertRaises(ProcessLookupError):
            os.kill(self.started()[0], 0)

    def assert_descendants_run(self) -> None:
        """The launcher signals no descendant: each one that the program started still runs."""
        self.assertGreater(len(self.started()), 1)
        for pid in self.started()[1:]:
            self.assertTrue(alive(pid), "a descendant was signalled")

    @contextlib.contextmanager
    def signal_after_start(self, signum: int, count: int = 1) -> Iterator[None]:
        previous = signal.signal(signal.SIGINT, signal.default_int_handler)

        def send() -> None:
            self.wait_for_start(count)
            os.kill(os.getpid(), signum)

        sender = threading.Thread(target=send)
        sender.start()
        try:
            yield
        finally:
            sender.join()
            signal.signal(signal.SIGINT, previous)

    def test_an_interrupt_stops_the_program(self) -> None:
        with self.signal_after_start(signal.SIGINT), self.assertRaises(KeyboardInterrupt):
            self.run_alone()
        self.assert_program_gone()

    def test_a_deadline_stops_the_program_and_raises_the_timeout(self) -> None:
        with self.assertRaises(process.TimeoutExpired):
            self.run_alone(timeout=1)
        self.assert_program_gone()

    def test_a_program_with_no_descendant_that_exits_normally_is_confirmed(self) -> None:
        result = run_command("sh", ["-c", 'echo $$ > "$1"; echo done', "sh", str(self.pids)], timeout=10)
        self.assertEqual((0, "done\n"), (result.returncode, result.stdout))

    def test_a_descendant_that_outlives_a_normal_exit_is_reported_and_not_signalled(self) -> None:
        with mock.patch.object(process, "KILL_WAIT_SECONDS", 0.3), self.assertRaises(process.ProcessGroupSurvived) as caught:
            self.run_program("echo done")
        self.assertIn("still run", str(caught.exception))
        self.assert_descendants_run()

    def test_a_descendant_that_outlives_a_deadline_is_reported_and_not_signalled_while_the_program_is_stopped(self) -> None:
        with mock.patch.object(process, "KILL_WAIT_SECONDS", 0.3), self.assertRaises(process.ProcessGroupSurvived) as caught:
            self.run_program("wait", timeout=1)
        self.assertIsInstance(caught.exception.__context__, process.TimeoutExpired)
        self.assert_program_gone()
        self.assert_descendants_run()

    def test_a_descendant_in_a_session_of_its_own_is_reported_and_not_signalled(self) -> None:
        with mock.patch.object(process, "KILL_WAIT_SECONDS", 0.3), self.assertRaises(process.ProcessGroupSurvived) as caught:
            self.run_nested_session("wait", timeout=3)
        self.assertIsInstance(caught.exception.__context__, process.TimeoutExpired)
        self.assert_program_gone()
        self.assertEqual(4, len(self.started()))
        self.assert_descendants_run()

    def test_a_program_that_cannot_be_signalled_is_reported_and_still_runs(self) -> None:
        with (
            mock.patch.object(cleanup_engine, "read_row", side_effect=cleanup_engine.Unreadable("a stand-in failure")),
            mock.patch.object(process, "KILL_WAIT_SECONDS", 0.3),
            self.assertRaises(process.ProcessGroupSurvived) as caught,
        ):
            run_command("sh", ["-c", WAITING_SCRIPT, "sh", str(self.pids)], timeout=1, env=self.environment())
        self.assertIsInstance(caught.exception.__context__, process.TimeoutExpired)
        self.assertTrue(alive(self.started()[0]), "a program whose start time was not recorded was not signalled")

    def run_with_private_arguments(self) -> tuple[BaseException, str]:
        arguments = ["-c", START_SCRIPT.format(tail="wait"), "sh", str(self.pids), BUCKET, ROLE]
        with mock.patch.object(process, "KILL_WAIT_SECONDS", 0.3):
            return raised_text(lambda: run_command("sh", arguments, timeout=1, env=self.environment()), process.ProcessGroupSurvived, "__exit__", "run_command")

    def assert_chain_holds_no_private_argument(self, error: BaseException, text: str) -> None:
        chain: list[BaseException] = []
        link: BaseException | None = error
        while link is not None and link not in chain:
            chain.append(link)
            for part in (link.__context__, link.__cause__):
                if part is not None and part not in chain:
                    chain.append(part)
            link = link.__context__
        for private in (BUCKET, ROLE):
            self.assertNotIn(private, text)
            for link in chain:
                self.assertNotIn(private, f"{link!s} {link!r} {link.args!r} {getattr(link, 'cmd', '')!r}")
        self.assertIn("ProcessGroupSurvived", text)
        self.assertIn("timed out after 1 seconds", text)

    def test_a_survivor_after_a_deadline_shows_no_argument_of_the_timed_out_command(self) -> None:
        error, text = self.run_with_private_arguments()
        self.assertIsInstance(error.__context__, process.TimeoutExpired)
        self.assert_chain_holds_no_private_argument(error, text)

    def test_a_program_that_is_not_reaped_after_a_deadline_shows_no_argument_of_the_timed_out_command(self) -> None:
        with mock.patch.object(cleanup_engine, "read_row", side_effect=cleanup_engine.Unreadable("a stand-in failure")):
            error, text = self.run_with_private_arguments()
        self.assert_chain_holds_no_private_argument(error, text)

    def test_an_interrupt_while_a_deadline_is_handled_shows_no_argument_of_the_timed_out_command(self) -> None:
        def interrupted(started: subprocess.Popen[str], *_arguments: object, **_options: object) -> object:
            try:
                raise subprocess.TimeoutExpired(started.args, 1)
            except subprocess.TimeoutExpired:
                raise KeyboardInterrupt from None

        with mock.patch.object(subprocess.Popen, "communicate", autospec=True, side_effect=interrupted):
            caught, text = raised_text(
                lambda: run_command("sh", ["-c", "exec sleep 60", "sh", BUCKET, ROLE], timeout=1), KeyboardInterrupt, "run_command", "interrupted"
            )
        context = caught.__context__
        for private in (BUCKET, ROLE):
            self.assertNotIn(private, f"{text} {context!s} {context!r}")
        self.assertIsInstance(context, subprocess.TimeoutExpired)

    def test_an_enumeration_that_never_reads_is_a_failed_cleanup_and_the_program_is_still_killed(self) -> None:
        with (
            mock.patch.object(cleanup_engine, "session_members", side_effect=cleanup_engine.Unreadable("stand-in: no enumeration")),
            mock.patch.object(process, "KILL_WAIT_SECONDS", 0.5),
            self.assertRaises(process.ProcessGroupSurvived) as caught,
        ):
            self.run_alone(timeout=1)
        self.assertIsInstance(caught.exception.__context__, process.TimeoutExpired)
        self.assert_program_gone()

    def test_a_stop_that_came_before_the_cleanup_waits_until_the_program_is_killed(self) -> None:
        """The stop rule refuses every command after a stop: the cleanup starts none, so the program is killed and only then is the stop raised."""
        with self.assertRaises(run_save.Stopped), run_save.stop_rule():
            self.run_alone('kill -INT "$PPID"; ', timeout=5)
        self.assert_program_gone()

    def test_a_stop_ends_a_cancellable_command_only_after_its_program_is_stopped(self) -> None:
        with self.assertRaises(run_save.Stopped), run_save.stop_rule(), run_save.cancellable():
            self.run_alone('kill -INT "$PPID"; ', timeout=5)
        self.assert_program_gone()

    def test_an_interrupt_that_another_thread_takes_during_the_cleanup_waits_until_it_ends(self) -> None:
        """The interrupt is sent to the process while the cleanup holds the stop signals and another thread waits: that thread takes the signal, and its
        handler, which Python runs in the main thread, still waits until the cleanup ends."""
        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        self.addCleanup(signal.signal, signal.SIGINT, previous)
        waiting = threading.Event()
        peer = threading.Thread(target=waiting.wait, args=(WAIT_SECONDS,))
        peer.start()
        self.addCleanup(peer.join)
        self.addCleanup(waiting.set)
        real_members = cleanup_engine.session_members
        sent: list[int] = []

        def interrupting(session: int, check: Callable[[], None]) -> list[int]:
            if not sent:
                sent.append(1)
                os.kill(os.getpid(), signal.SIGINT)
                time.sleep(0.05)
            return real_members(session, check)

        with mock.patch.object(cleanup_engine, "session_members", interrupting), self.assertRaises(KeyboardInterrupt):
            self.run_alone(timeout=5)
        self.assertEqual(1, len(sent))
        self.assert_program_gone()

    def test_a_cleanup_in_another_thread_holds_the_stop_signals_in_that_thread(self) -> None:
        masks: list[set[int]] = []
        real_members = cleanup_engine.session_members

        def table(session: int, check: Callable[[], None]) -> list[int]:
            masks.append(set(signal.pthread_sigmask(signal.SIG_BLOCK, [])))
            return real_members(session, check)

        def command() -> None:
            with contextlib.suppress(process.TimeoutExpired):
                self.run_alone(timeout=0.5)

        worker = threading.Thread(target=command)
        with mock.patch.object(cleanup_engine, "session_members", table):
            worker.start()
            worker.join(WAIT_SECONDS)
        self.assertFalse(worker.is_alive())
        self.assertTrue(masks, "the cleanup enumerated the processes")
        self.assertEqual([], [mask for mask in masks if not set(cleanup_engine.STOP_SIGNALS) <= mask])
        self.assert_program_gone()

    def test_a_stop_inside_a_cleanup_with_a_deadline_ends_by_that_deadline(self) -> None:
        """A cleanup with a deadline of its own (the slot's) that runs a command whose descendant keeps running: the stop of the command's program ends by
        the outer deadline even when its own would end later."""
        started = time.monotonic()
        with cleanup_engine.Teardown(0.8).held(), contextlib.suppress(process.TimeoutExpired, process.ProcessGroupSurvived):
            self.run_program("wait", timeout=0.6)
        self.assertLess(time.monotonic() - started, 0.8 + 0.3)
        self.assert_program_gone()

    def test_the_result_and_the_check_error_are_unchanged(self) -> None:
        failed = run_command("sh", ["-c", "echo out; echo err >&2; exit 3"], timeout=10)
        self.assertEqual((3, "out\n", "err\n"), (failed.returncode, failed.stdout, failed.stderr))
        with self.assertRaises(CalledProcessError) as caught:
            run_command("sh", ["-c", "exit 4"], timeout=10, check=True)
        self.assertEqual(4, caught.exception.returncode)

    def test_output_is_converted_to_newlines_by_default(self) -> None:
        result = run_command("printf", ["a\\rb\\r\\nc"], timeout=10)
        self.assertEqual("a\nb\nc", result.stdout)

    def test_output_kept_exact_has_its_carriage_returns_and_undecodable_bytes(self) -> None:
        result = run_command("sh", ["-c", "printf 'a\\rb\\r\\nc\\377'; printf 'e\\rf\\377' >&2"], timeout=10, keep_newlines=True)
        self.assertEqual(b"a\rb\r\nc\xff", os.fsencode(result.stdout))
        self.assertEqual(b"e\rf\xff", os.fsencode(result.stderr))

    def test_input_still_reaches_a_program_whose_output_is_kept_exact(self) -> None:
        result = run_command("cat", [], timeout=10, input_text="x\ry\n", keep_newlines=True)
        self.assertEqual("x\ry\n", result.stdout)

    def test_a_launched_program_is_started_through_the_engine_in_a_session_of_its_own_with_its_start_time_recorded(self) -> None:
        started: list[tuple[subprocess.Popen[Any], dict[str, Any]]] = []

        class Spy(subprocess.Popen):  # type: ignore[type-arg]
            def __init__(self, *arguments: Any, **options: Any) -> None:
                super().__init__(*arguments, **options)
                started.append((self, options))

        with mock.patch.object(subprocess, "Popen", Spy):
            run_command("true", [], timeout=10)
            process.run_bytes("true", [], timeout=10)
            process.run_discarding_output("true", [], timeout=10)
        self.assertEqual(3, len(started))
        for child, options in started:
            self.assertIs(True, options["start_new_session"])
            self.assertIsInstance(cleanup_engine.recorded_of(child), cleanup_engine.Recorded)


if __name__ == "__main__":
    unittest.main()
