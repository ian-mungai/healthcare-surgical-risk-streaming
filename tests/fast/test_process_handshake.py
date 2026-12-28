"""The launcher that answers a program only after the program said it is ready (``scripts.process.run_after_ready``).

The Tailscale join sends a key to one SSH session. OpenSSH runs the remote account's login shell, and its startup files, before the command, so a key that is
on standard input from the start can be read by them. This launcher writes nothing until the program's first line is the exact ready line, and only then asks
for the answer. Failure modes covered:

- The answer is asked for, or its bytes reach standard input, before the exact ready line: a reader that starts first sees them.
- A first line that is only close to the ready line (a carriage return, padding, a missing newline, more text) passes as ready.
- A program that never says ready is answered, or hangs the call: the deadline raises ``TimeoutExpired`` without the arguments and stops the program.
- The rest of the run does not finish within its deadline, or the answer raises: the program is left running.
- A program that ends after the ready line without reading its answer breaks the call instead of giving its exit status and output.
- The deadline after the ready line starts only after the answer was found and written, so a slow answer, or one that never comes (a stalled prompt),
  keeps the session open: one deadline from the ready line covers the answer, the write and the rest.
- The answer is written after the deadline (a pause after the answer was given), or a write to a program that does not read blocks past the deadline.
- An answer still running at the deadline is left running after the call returned (a hidden prompt that keeps its read and the echo off): the call
  ends the answer's time and waits for it to end first.
- The output is changed: a carriage return or a byte that is not UTF-8 comes back as written, as bytes that no filesystem or locale decoder touched
  (a Latin-1 decoder turns 0xff into a character that is valid text; an ASCII one turns valid UTF-8 into characters that are not).
"""

from __future__ import annotations

import contextlib
import gc
import os
import select
import sys
import tempfile
import threading
import time
import unittest
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import process
from scripts.process import Deadline, TimeoutExpired, run_after_ready
from tests.fast.filesystem_decoder import filesystem_decoder

READY = b"ready_for_key\n"
VALUE = b"synthetic-answer-value\n"
PRIVATE = "example_private_argument"
START = 'echo $$ > "$PIDS"; '


@contextlib.contextmanager
def stdin_copy() -> Iterator[list[int]]:
    """A second read end of every pipe made inside the block; the first is the program's standard input. The bytes written to it stay there for
    ``unread`` after the program was stopped."""
    real = os.pipe
    copies: list[int] = []

    def pipe() -> tuple[int, int]:
        read, write = real()
        copies.append(os.dup(read))
        return read, write

    try:
        with mock.patch.object(os, "pipe", pipe):
            yield copies
    finally:
        for copy in copies[1:]:
            os.close(copy)


def unread(stream: int) -> bytes:
    """The bytes left in a pipe, read without waiting; the read end is closed after."""
    os.set_blocking(stream, False)
    found = b""
    try:
        while chunk := os.read(stream, 65536):
            found += chunk
    except BlockingIOError:
        pass
    finally:
        os.close(stream)
    return found


class NotedDeadline(Deadline):
    """The launcher's deadline from the ready line, with the time it was made and the time the launcher first ended it."""

    gave_up: float | None = None

    def __init__(self, at: float) -> None:
        super().__init__(at)
        self.made = time.monotonic()

    def end(self) -> None:
        self.gave_up = self.gave_up or time.monotonic()
        super().end()


@contextlib.contextmanager
def noted_deadlines() -> Iterator[list[NotedDeadline]]:
    """Every deadline that the launcher sets inside the block. Each bound of these tests is measured from one, so the start of the program is no part of it."""
    made: list[NotedDeadline] = []

    def make(at: float) -> NotedDeadline:
        made.append(NotedDeadline(at))
        return made[-1]

    with mock.patch.object(process, "Deadline", make):
        yield made


class WriteWithinTest(unittest.TestCase):
    def test_a_pipe_that_becomes_writable_only_after_the_deadline_gets_no_write(self) -> None:
        read_end, write_end = os.pipe()
        self.addCleanup(os.close, read_end)
        self.addCleanup(os.close, write_end)
        deadline = Deadline(time.monotonic() + 30)
        written: list[bytes] = []

        def ready_after_the_deadline(_readers: Any, writers: Any, _errors: Any, _timeout: float) -> tuple[list[int], list[int], list[int]]:
            deadline.end()
            return [], list(writers), []

        def write(stream: int, data: bytes) -> int:
            written.append(bytes(data))
            return len(data)

        with (
            mock.patch("select.select", ready_after_the_deadline),
            mock.patch("os.write", write),
            self.assertRaises(TimeoutExpired),
        ):
            process.write_within(write_end, b"key", deadline, "tailscale")
        self.assertEqual([], written, "a write ran after the deadline")


class ReadUntilDeadlineTest(unittest.TestCase):
    """A read that ends after the deadline is no answer: the bytes, or the end of the stream, that come after it raise ``TimeoutExpired``."""

    def test_a_line_whose_last_byte_comes_after_the_deadline_raises_the_timeout(self) -> None:
        read_end, write_end = os.pipe()
        self.addCleanup(os.close, read_end)
        os.write(write_end, b"ready\n")
        os.close(write_end)
        now = [10.0]
        real_read = os.read
        reads: list[int] = []

        def late_last_byte(stream: int, size: int) -> bytes:
            reads.append(size)
            if len(reads) == 6:
                now[0] = 20.0
            return real_read(stream, size)

        with (
            mock.patch("scripts.process.time", SimpleNamespace(monotonic=lambda: now[0])),
            mock.patch("scripts.process.os.read", late_last_byte),
            self.assertRaises(TimeoutExpired),
        ):
            process.read_until(read_end, 15.0, "stand-in", limit=6)

    def test_an_end_of_stream_that_comes_after_the_deadline_raises_the_timeout(self) -> None:
        read_end, write_end = os.pipe()
        self.addCleanup(os.close, read_end)
        os.close(write_end)
        ticks = iter([10.0, 20.0, 20.0, 20.0])
        with mock.patch("scripts.process.time", SimpleNamespace(monotonic=lambda: next(ticks))), self.assertRaises(TimeoutExpired):
            process.read_until(read_end, 15.0, "stand-in")

    def test_a_run_whose_output_ends_after_the_deadline_raises_the_timeout_instead_of_its_status(self) -> None:
        now = [100.0]
        real_read_until = process.read_until
        calls: list[int] = []

        def rest_ends_late(stream: int, deadline: float, program: str, limit: int | None = None) -> bytes:
            read = real_read_until(stream, deadline, program, limit)
            calls.append(1)
            if len(calls) == 2:
                now[0] = deadline + 5.0
            return read

        with (
            mock.patch("scripts.process.time", SimpleNamespace(monotonic=lambda: now[0])),
            mock.patch.object(process, "read_until", rest_ends_late),
            self.assertRaises(TimeoutExpired),
        ):
            run_after_ready(
                sys.executable,
                ["-I", "-c", "import sys; print('go'); sys.stdout.flush()"],
                ready=b"go\n",
                answer=lambda _d: b"",
                ready_timeout=30.0,
                timeout=30.0,
            )
        self.assertEqual(2, len(calls))


class HandshakeTest(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="process_handshake_")
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.pids = self.folder / "pids"
        self.asked: list[str] = []
        self.addCleanup(self.collect_unreaped)

    def collect_unreaped(self) -> None:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", ResourceWarning)
            gc.collect()

    def started(self) -> list[int]:
        return [int(line) for line in self.pids.read_text().split()] if self.pids.exists() else []

    def assert_all_gone(self) -> None:
        """The program (one process: it becomes a sleep) is gone: the launcher kills it by its own process ID and finds no process of its run left."""
        self.assertEqual(1, len(self.started()))
        for pid in self.started():
            with self.subTest(pid=pid), self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    def wait_for_start(self) -> None:
        """Until the program wrote its ID, for at most 60 seconds."""
        end = time.monotonic() + 60
        while not (self.pids.exists() and self.pids.read_text().count("\n") == 1):
            self.assertLess(time.monotonic(), end, "the program did not write its ID")
            time.sleep(0.01)

    def answer(self, deadline: Deadline) -> bytes:
        self.asked.append("asked")
        return VALUE

    def launch(self, script: str, *, ready_timeout: float = 10, timeout: float = 10) -> tuple[bool, int, bytes]:
        env = {"PATH": "/usr/bin:/bin", "PIDS": str(self.pids), "EARLY": str(self.folder / "early")}
        answered, result = run_after_ready(
            "/bin/bash", ["-c", script, "bash", PRIVATE], ready=READY, answer=self.answer, ready_timeout=ready_timeout, timeout=timeout, env=env
        )
        return answered, result.returncode, result.stdout

    def test_the_answer_reaches_standard_input_only_after_the_ready_line_and_a_reader_that_starts_first_sees_nothing(self) -> None:
        script = 'IFS= read -r -t 2 early; printf "%s" "$early" > "$EARLY"; printf "ready_for_key\\n"; IFS= read -r late; printf "got %s\\n" "$late"; exit 4'
        answered, code, out = self.launch(script)
        self.assertEqual((True, 4, b"got synthetic-answer-value\n"), (answered, code, out))
        self.assertEqual("", (self.folder / "early").read_text())
        self.assertEqual(["asked"], self.asked)

    def test_a_first_line_that_is_only_close_to_the_ready_line_is_never_answered_and_its_output_and_status_come_back(self) -> None:
        for label, printed in {
            "a carriage return before the newline": "ready_for_key\\r\\n",
            "a carriage return alone": "ready_for_key\\r",
            "a space before": " ready_for_key\\n",
            "a space after": "ready_for_key \\n",
            "no newline": "ready_for_key",
            "more text on the line": "ready_for_keys\\n",
            "a refusal word": "not_root\\n",
            "nothing": "",
        }.items():
            with self.subTest(label=label):
                answered, code, out = self.launch(f'printf "{printed}"; exit 3')
                self.assertEqual((False, 3), (answered, code))
                self.assertEqual(printed.replace("\\r", "\r").replace("\\n", "\n").encode(), out)
                self.assertEqual([], self.asked)

    def test_a_program_that_never_says_ready_raises_the_timeout_without_the_arguments_and_the_program_is_stopped(self) -> None:
        real = process.read_until
        reads: list[tuple[float, float]] = []

        def noted(stream: int, deadline: float, *rest: Any) -> bytes:
            # The launcher set its deadline just now. That time begins again once the program wrote its ID, so the start of the program is no part of it.
            budget = deadline - time.monotonic()
            self.wait_for_start()
            reads.append((time.monotonic(), budget))
            return real(stream, reads[-1][0] + budget, *rest)

        with mock.patch.object(process, "read_until", noted), self.assertRaises(TimeoutExpired) as caught:
            self.launch(START + "exec sleep 60", ready_timeout=2)
        returned = time.monotonic()
        [(began, budget)] = reads
        self.assertLessEqual(budget, 2)
        self.assertLess(returned - began, 3.5, "the wait for the ready line outlasted its own time")
        self.assertNotIn(PRIVATE, f"{caught.exception!s} {caught.exception!r} {caught.exception.cmd!r}")
        self.assertEqual([], self.asked)
        self.assert_all_gone()

    def test_a_run_that_does_not_end_after_the_answer_raises_the_timeout_and_the_program_is_stopped(self) -> None:
        with noted_deadlines() as made, self.assertRaises(TimeoutExpired):
            self.launch(START + 'printf "ready_for_key\\n"; IFS= read -r late; exec sleep 60', timeout=2)
        returned = time.monotonic()
        [deadline] = made
        self.assertLessEqual(deadline.at - deadline.made, 2)
        self.assertLess(returned - deadline.made, 3.5, "the run outlasted its deadline")
        self.assertEqual(["asked"], self.asked)
        self.assert_all_gone()

    def test_an_answer_that_raises_stops_the_program_and_the_error_comes_back(self) -> None:
        def refuse(deadline: Deadline) -> bytes:
            raise RuntimeError("refused before writing")

        env = {"PATH": "/usr/bin:/bin", "PIDS": str(self.pids)}
        with self.assertRaises(RuntimeError):
            run_after_ready(
                "/bin/bash", ["-c", START + 'printf "ready_for_key\\n"; exec sleep 60'], ready=READY, answer=refuse, ready_timeout=10, timeout=10, env=env
            )
        self.assert_all_gone()

    def test_a_program_that_ends_after_the_ready_line_without_reading_gives_its_status_and_output(self) -> None:
        answered, code, out = self.launch('printf "ready_for_key\\nbad_form\\n"; exec 0<&-; exit 3')
        self.assertEqual((True, 3, b"bad_form\n"), (answered, code, out))

    def test_an_answer_slower_than_the_deadline_after_the_ready_line_ends_the_session_and_nothing_is_written(self) -> None:
        def slow(deadline: Deadline) -> bytes:
            time.sleep(0.4)
            return VALUE

        env = {"PATH": "/usr/bin:/bin", "PIDS": str(self.pids), "LATE": str(self.folder / "late")}
        script = START + 'printf "ready_for_key\\n"; IFS= read -r late; printf "%s" "$late" > "$LATE"; exit 0'
        with self.assertRaises(TimeoutExpired):
            run_after_ready("/bin/bash", ["-c", script, "bash", PRIVATE], ready=READY, answer=slow, ready_timeout=10, timeout=0.1, env=env)
        self.assertFalse((self.folder / "late").exists() and (self.folder / "late").read_text(), "nothing was written to the program")
        self.assert_all_gone()

    def test_an_answer_that_never_comes_ends_the_session_at_the_deadline(self) -> None:
        stalled, answered = threading.Event(), threading.Event()
        self.addCleanup(stalled.set)

        def never(deadline: Deadline) -> bytes:
            stalled.wait(120)
            answered.set()
            return VALUE

        env = {"PATH": "/usr/bin:/bin", "PIDS": str(self.pids)}
        with noted_deadlines() as made, self.assertRaises(TimeoutExpired) as caught:
            run_after_ready(
                "/bin/bash",
                ["-c", START + 'printf "ready_for_key\\n"; exec sleep 60', "bash", PRIVATE],
                ready=READY,
                answer=never,
                ready_timeout=10,
                timeout=2,
                env=env,
            )
        returned = time.monotonic()
        self.assertFalse(answered.is_set(), "the deadline, not the answer, ended the call")
        [deadline] = made
        self.assertLessEqual(deadline.at - deadline.made, 2)
        gave_up = deadline.gave_up
        if gave_up is None:
            self.fail("the launcher did not end the deadline of an answer that never came")
        self.assertLess(gave_up - deadline.made, 3.5, "the wait for the answer outlasted the deadline")
        # An answer that does not watch its deadline is waited for 2 seconds more and then left.
        self.assertLess(returned - gave_up, 3.5, "the wait for the answer to stop outlasted its own time")
        self.assertNotIn(PRIVATE, f"{caught.exception!s} {caught.exception!r} {caught.exception.cmd!r}")
        self.assert_all_gone()

    def test_an_answer_that_raises_in_time_raises_its_own_error(self) -> None:
        def refuse(deadline: Deadline) -> bytes:
            raise ValueError("refused in time")

        with self.assertRaisesRegex(ValueError, "refused in time"):
            self.launch_with(refuse, 'printf "ready_for_key\\n"; IFS= read -r late')

    def launch_with(self, answer: Callable[[Deadline], bytes], script: str) -> None:
        run_after_ready("/bin/bash", ["-c", script], ready=READY, answer=answer, ready_timeout=10, timeout=10, env={"PATH": "/usr/bin:/bin"})

    def test_an_answer_given_in_time_but_written_after_the_deadline_never_reaches_the_program(self) -> None:
        real = process.answer_within
        given: list[bytes] = []

        def paused(answer: Callable[[Deadline], bytes], deadline: Deadline, program: str) -> bytes:
            given.append(real(answer, deadline, program))
            time.sleep(deadline.left() + 0.1)
            return given[-1]

        with stdin_copy() as copies, mock.patch.object(process, "answer_within", paused), self.assertRaises(TimeoutExpired):
            self.launch(START + 'printf "ready_for_key\\n"; exec sleep 60', timeout=2)
        self.assertEqual([VALUE], given, "the answer was not given in time, so no write after the deadline was tried")
        self.assertEqual(b"", unread(copies[0]), "nothing reached the program's standard input after the deadline")
        self.assert_all_gone()

    def test_a_write_to_a_program_that_does_not_read_ends_at_the_deadline(self) -> None:
        caught: list[BaseException] = []
        ended: list[float] = []
        env = {"PATH": "/usr/bin:/bin", "PIDS": str(self.pids)}
        real = process.write_within

        def noted(*args: Any) -> None:
            try:
                real(*args)
            finally:
                ended.append(time.monotonic())

        def call() -> None:
            try:
                run_after_ready(
                    "/bin/bash",
                    ["-c", START + 'printf "ready_for_key\\n"; exec sleep 60'],
                    ready=READY,
                    answer=lambda *given: b"x" * (4 << 20),
                    ready_timeout=10,
                    timeout=2,
                    env=env,
                )
            except BaseException as error:
                caught.append(error)

        worker = threading.Thread(target=call, daemon=True)
        with noted_deadlines() as made, mock.patch.object(process, "write_within", noted):
            worker.start()
            # An unbounded write never ends: this wait keeps such a defect from holding the tests.
            worker.join(60)
        self.assertFalse(worker.is_alive(), "the write was bounded by the deadline")
        self.assertEqual([TimeoutExpired], [type(error) for error in caught])
        [deadline] = made
        self.assertLessEqual(deadline.at - deadline.made, 2)
        self.assertLess(ended[0] - deadline.made, 3.5, "the blocked write outlasted the deadline")
        self.assert_all_gone()

    def test_an_answer_still_running_at_the_deadline_is_cancelled_and_has_ended_before_the_call_returns(self) -> None:
        finished = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)
        left_at_start: list[float] = []

        def cooperative(*given: Deadline) -> bytes:
            if given:
                left_at_start.append(given[0].left())
                while given[0].left() > 0:
                    time.sleep(0.01)
            else:
                release.wait(5)
            finished.set()
            return VALUE

        env = {"PATH": "/usr/bin:/bin", "PIDS": str(self.pids)}
        with self.assertRaises(TimeoutExpired):
            run_after_ready(
                "/bin/bash",
                ["-c", START + 'printf "ready_for_key\\n"; exec sleep 60'],
                ready=READY,
                answer=cooperative,
                ready_timeout=10,
                timeout=2,
                env=env,
            )
        self.assertTrue(finished.is_set(), "the answer had ended when the call returned")
        self.assertTrue(left_at_start and left_at_start[0] > 0, "the answer was not running before its deadline")
        self.assert_all_gone()

    def test_the_output_after_the_ready_line_comes_back_as_the_bytes_written_whatever_the_filesystem_decoder(self) -> None:
        for encoding in ("utf-8", "latin-1", "ascii"):
            with self.subTest(encoding=encoding), filesystem_decoder(encoding):
                answered, code, out = self.launch("printf 'ready_for_key\\n'; IFS= read -r late; printf 'joined\\r\\n\\377\\303\\251'")
                self.assertEqual((True, 0, b"joined\r\n\xff\xc3\xa9"), (answered, code, out))


class AnswerChildren(unittest.TestCase):
    """A program that an answer starts ends with the answer's time: an answer cut by its deadline or by an interrupt leaves no program running."""

    SLEEPER = "import os, pathlib, sys, time; pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(30)"

    def started_child(self, folder: Path) -> Callable[[Deadline], bytes]:
        def answer(deadline: Deadline) -> bytes:
            return process.run_bytes(sys.executable, ["-I", "-c", self.SLEEPER, str(folder / "pid")], timeout=60).stdout

        return answer

    def child_pid(self, folder: Path) -> int:
        for _ in range(200):
            if (folder / "pid").exists() and (folder / "pid").read_text():
                return int((folder / "pid").read_text())
            time.sleep(0.01)
        self.fail("the answer's program never started")

    def assert_gone(self, pid: int) -> None:
        with self.assertRaises(ProcessLookupError, msg="the answer's program is still running"):
            os.kill(pid, 0)

    def test_an_answer_cut_by_its_deadline_leaves_no_program_it_started(self) -> None:
        with tempfile.TemporaryDirectory() as name:
            folder = Path(name)
            with self.assertRaises(TimeoutExpired):
                process.answer_within(self.started_child(folder), Deadline(time.monotonic() + 1.0), "program")
            self.assert_gone(self.child_pid(folder))

    def test_an_interrupted_answer_leaves_no_program_it_started(self) -> None:
        with tempfile.TemporaryDirectory() as name:
            folder = Path(name)
            real_join = threading.Thread.join
            calls: list[int] = []

            def interrupted(thread: threading.Thread, timeout: float | None = None) -> None:
                calls.append(1)
                if len(calls) == 1:
                    self.child_pid(folder)
                    raise KeyboardInterrupt
                real_join(thread, timeout)

            with mock.patch.object(threading.Thread, "join", interrupted), self.assertRaises(KeyboardInterrupt):
                process.answer_within(self.started_child(folder), Deadline(time.monotonic() + 20), "program")
            self.assert_gone(self.child_pid(folder))

    def test_an_answer_that_starts_a_program_after_its_time_ended_starts_none(self) -> None:
        with tempfile.TemporaryDirectory() as name:
            folder = Path(name)
            release = threading.Event()

            def late(deadline: Deadline) -> bytes:
                release.wait(5)
                return self.started_child(folder)(deadline)

            with self.assertRaises(TimeoutExpired):
                process.answer_within(late, Deadline(time.monotonic() + 0.3), "program")
            release.set()
            time.sleep(1.0)
            if (folder / "pid").exists() and (folder / "pid").read_text():
                self.assert_gone(int((folder / "pid").read_text()))


class LateReadyLine(unittest.TestCase):
    def test_a_line_whose_last_byte_is_read_after_the_deadline_is_refused(self) -> None:
        # The select of the last byte wakes after the deadline (a late wake-up of the operating system): the line came too late.
        read_end, write_end = os.pipe()
        self.addCleanup(os.close, read_end)
        os.write(write_end, b"ready\n")
        os.close(write_end)
        real = select.select
        calls: list[int] = []
        deadline = time.monotonic() + 0.2

        def late(*arguments: Any) -> Any:
            calls.append(1)
            if len(calls) == 6:
                time.sleep(max(deadline - time.monotonic(), 0) + 0.05)
            return real(*arguments)

        with mock.patch.object(select, "select", late), self.assertRaises(TimeoutExpired):
            process.read_until(read_end, deadline, "program", limit=64)


if __name__ == "__main__":
    unittest.main()
