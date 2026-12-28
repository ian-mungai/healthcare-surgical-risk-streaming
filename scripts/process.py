"""The one place this project's scripts start another program.

Every call resolves the program to its full path, passes a list of arguments, closes stdin or feeds it the given text and applies a deadline. The cleanup
engine starts the program (``cleanup_engine.start``, a context manager that every call here uses) in a session of its own and records its start time as the
program is created. On every exit, a normal one, a deadline that raises ``TimeoutExpired``, an interrupt, also one right after the start, or any other
error, the program is killed by its own process ID and the call waits until it is reaped and no process of its session is left. A process that survives
raises ``ProcessGroupSurvived``. The started process is given the program's path as its only recorded command, so a
``TimeoutExpired`` holds no argument from the moment it is created, and a failed cleanup or an interrupt that follows it shows none. Each tool boundary still
catches it and raises its own error with ``timeout_text``. The stop is the one cleanup engine's (``scripts/cleanup_engine.py``): it signals only the program
that it started, after a fresh read of its start time from the operating system, and sends no process-group signal and no signal to a descendant. A
descendant that runs after the program was killed is found by enumerating the machine's processes by session ID and leaves the stop unconfirmed, so the
call raises ``ProcessGroupSurvived``. The stop holds the stop signals until it ends, and one deadline, the stop's own or the time that is left of the cleanup
that the stop runs in, is checked before every step is sent. Other modules import ``run_command`` instead of ``subprocess``.

Output is text with every line ending converted to a newline. A call with ``keep_newlines`` gets its output exactly as the program wrote
it: carriage returns stay, and a byte that is not UTF-8 comes back as the surrogate that ``os.fsencode`` turns into the same byte.
That form is for the NUL-separated file names of Git, where a carriage return is part of a name. ``run_bytes`` gives the output as the bytes the program
wrote, with no filesystem or locale decoder between them and the caller: that form is for replies that the caller decodes once, strictly.

``run_after_ready`` is the one launcher that writes to a program after it started: it writes nothing until the program's first line is the exact ready
line, and only then asks its caller for the bytes to write. A reader that runs before the program (a remote login shell and its startup files, which
OpenSSH runs before the command) finds standard input open and empty.
"""

from __future__ import annotations

import contextlib
import os
import select
import shutil
import subprocess
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from subprocess import CompletedProcess, TimeoutExpired
from typing import Any

from scripts import cleanup_engine
from scripts.cleanup_engine import ProcessGroupSurvived

__all__ = [
    "CompletedProcess",
    "Deadline",
    "ProcessGroupSurvived",
    "TimeoutExpired",
    "partial_text",
    "run_after_ready",
    "run_bytes",
    "run_command",
    "timeout_text",
]

# The deadline of a stop that runs outside any cleanup: a stop inside one takes the time left of that cleanup's deadline (``stop_group``).
KILL_WAIT_SECONDS = 10
# How long the launcher waits, after it ended an answer's time, for the answer to stop and put back what it changed (a prompt restores the terminal).
ANSWER_STOP_SECONDS = 2


class AnswerPrograms:
    """The programs that one answer of ``answer_within`` started from its own thread. Once the answer's time is over the launcher closes it: it stops
    every program still running, and a program that the answer starts later is stopped at once and refused, so no program of the answer outlives it."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.running: list[subprocess.Popen[Any]] = []
        self.closed = False

    def close(self) -> None:
        with self.lock:
            self.closed = True
            left = list(self.running)
        for started in left:
            stop_group(started)


# The answer programs of the current thread, set only inside an answer of ``answer_within``.
ANSWER = threading.local()


def owned(started: subprocess.Popen[Any]) -> None:
    """Count ``started`` as a program of the current answer, if the thread runs one. After the answer's time ended, stop it and refuse it."""
    programs: AnswerPrograms | None = getattr(ANSWER, "programs", None)
    if programs is None:
        return
    with programs.lock:
        if not programs.closed:
            programs.running.append(started)
            return
    stop_group(started)
    raise TimeoutExpired(str(started.args), 0)


def released(started: subprocess.Popen[Any]) -> None:
    """Stop counting ``started`` once its own stop has run."""
    programs: AnswerPrograms | None = getattr(ANSWER, "programs", None)
    if programs is not None:
        with programs.lock, contextlib.suppress(ValueError):
            programs.running.remove(started)


@contextlib.contextmanager
def answering(started: subprocess.Popen[Any]) -> Iterator[None]:
    """Count ``started`` as a program of the current answer for the block (``owned``, ``released``)."""
    owned(started)
    try:
        yield
    finally:
        released(started)


class Deadline:
    """A deadline on the monotonic clock that its owner can also end early, for an answer that runs in a thread of its own."""

    def __init__(self, at: float) -> None:
        self.at = at
        self.ended = threading.Event()

    def left(self) -> float:
        """The seconds left, or 0 once the deadline passed or was ended."""
        return 0.0 if self.ended.is_set() else max(self.at - time.monotonic(), 0.0)

    def end(self) -> None:
        self.ended.set()


def timeout_text(label: str, deadline: float) -> str:
    """The text of a timeout: the caller's label for the command and the deadline, and never the command's arguments, which can hold private names."""
    return f"{label} timed out after {deadline:g} seconds"


def partial_text(value: bytes | str | None) -> str:
    """The output a timed-out program had written, which ``TimeoutExpired`` holds as bytes or text, or the empty text."""
    return value.decode(errors="replace") if isinstance(value, bytes) else (value or "")


def stop_group(process: subprocess.Popen[Any]) -> None:
    """Kill the program by its own process ID, reap it and confirm that no process of its session is left, through the one cleanup engine
    (``cleanup_engine.Teardown.stop``), or raise ``ProcessGroupSurvived``. No other process is signalled. Only the stop-rule's admitted program calls it
    (``tests/fast/run_save.py``): it was created inside the engine's start, which holds the stop signals, so ``record`` here reads its start time from
    its unreaped child object and does nothing when the engine recorded it already.

    A stop inside a cleanup takes that cleanup's teardown (``cleanup_engine.current``): the time that is left of its one deadline, its signal hold and its
    verdict, which then holds this stop too. Any other stop is a teardown of its own, ``KILL_WAIT_SECONDS`` long."""
    teardown = cleanup_engine.current() or cleanup_engine.Teardown(KILL_WAIT_SECONDS)
    cleanup_engine.record(process)
    run = teardown.stop(process)
    if not run.confirmed:
        raise ProcessGroupSurvived(f"a process of the run of process {process.pid} may be left: " + "; ".join(run.failures))


def resolve(program: str, cwd: Path | None, env: Mapping[str, str] | None) -> str:
    if os.sep in program:
        candidate = Path(program) if Path(program).is_absolute() else (cwd or Path.cwd()) / program
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
        raise FileNotFoundError(f"program not found or not executable: {program}")
    found = shutil.which(program, path=None if env is None else env.get("PATH"))
    if found is None:
        raise FileNotFoundError(f"program not found on PATH: {program}")
    return found


def run_command(
    program: str,
    args: Sequence[str],
    *,
    timeout: float,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    input_text: str | None = None,
    check: bool = False,
    keep_newlines: bool = False,
    pass_fds: tuple[int, ...] = (),
) -> CompletedProcess[str]:
    """Run ``program`` with ``args`` and return its exit code and captured output.

    ``timeout`` is the deadline in seconds. ``check`` raises ``CalledProcessError`` on a non-zero exit. ``keep_newlines`` returns the output
    without newline conversion. The program inherits the descriptors of ``pass_fds`` and no other besides its streams, so a lock that one of them holds
    lasts while the program runs, also when this process ends first.
    """
    if keep_newlines:
        raw = run_bytes(
            program, args, timeout=timeout, cwd=cwd, env=env, input_bytes=None if input_text is None else os.fsencode(input_text), pass_fds=pass_fds
        )
        command, returncode, stdout, stderr = raw.args, raw.returncode, os.fsdecode(raw.stdout), os.fsdecode(raw.stderr)
    else:
        command = [resolve(program, cwd, env), *args]
        with (
            cleanup_engine.start(
                command,
                stop_seconds=KILL_WAIT_SECONDS,
                stdin=subprocess.PIPE if input_text is not None else subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                cwd=cwd,
                env=env,
                pass_fds=pass_fds,
            ) as process,
            answering(process),
        ):
            process.args = command[0]
            stdout, stderr = process.communicate(input_text, timeout=timeout)
        returncode = process.returncode
    if check and returncode != 0:
        raise subprocess.CalledProcessError(returncode, command, stdout, stderr)
    return CompletedProcess(command, returncode, stdout, stderr)


def run_bytes(
    program: str,
    args: Sequence[str],
    *,
    timeout: float,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    input_bytes: bytes | None = None,
    pass_fds: tuple[int, ...] = (),
) -> CompletedProcess[bytes]:
    """Run ``program`` with ``args`` as ``run_command`` does and return its exit code and its output as the bytes it wrote, which no filesystem or
    locale decoder has touched. ``input_bytes``, when given, is written to standard input, which is closed otherwise."""
    command = [resolve(program, cwd, env), *args]
    with (
        cleanup_engine.start(
            command,
            stop_seconds=KILL_WAIT_SECONDS,
            stdin=subprocess.PIPE if input_bytes is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=cwd,
            env=env,
            pass_fds=pass_fds,
        ) as process,
        answering(process),
    ):
        process.args = command[0]
        stdout, stderr = process.communicate(input_bytes, timeout=timeout)
    return CompletedProcess(command, process.returncode, stdout, stderr)


def run_discarding_output(program: str, args: Sequence[str], *, timeout: float, cwd: Path | None = None, env: Mapping[str, str] | None = None) -> int:
    """Run ``program`` with ``args`` and return its exit code, and nothing of what it wrote.

    Stdin, standard output and standard error are all ``/dev/null``: there is no pipe to fill, no byte to decode and no length to record, so no stream of the
    program can change the caller's record or stop the call. The deadline and the stop are those of ``run_command``. A new function and not
    an option of ``run_command``, which keeps its behavior for every other caller.
    """
    command = [resolve(program, cwd, env), *args]
    with (
        cleanup_engine.start(
            command, stop_seconds=KILL_WAIT_SECONDS, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=cwd, env=env
        ) as process,
        answering(process),
    ):
        process.args = command[0]
        return process.wait(timeout=timeout)


def read_until(stream: int, deadline: float, program: str, limit: int | None = None) -> bytes:
    """The bytes of ``stream`` up to the end of the stream, or with ``limit`` up to the first newline or ``limit`` bytes, whichever comes first.

    One byte at a time while a limit is set, so nothing after the line is taken from the stream. Raises ``TimeoutExpired`` naming only the program at the
    deadline."""
    read = b""
    while limit is None or (len(read) < limit and not read.endswith(b"\n")):
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutExpired(program, 0)
        if not select.select([stream], [], [], left)[0]:
            continue
        chunk = os.read(stream, 1 if limit is not None else 65536)
        # The bytes, or the end of the stream, can come only after the deadline: a read that ended then is no answer.
        if time.monotonic() >= deadline:
            raise TimeoutExpired(program, 0)
        if not chunk:
            break
        read += chunk
    # A line whose last byte came after the deadline (a select that woke late) came too late.
    if time.monotonic() > deadline:
        raise TimeoutExpired(program, 0)
    return read


def answer_within(answer: Callable[[Deadline], bytes], deadline: Deadline, program: str) -> bytes:
    """The bytes that ``answer`` gives before ``deadline``, or ``TimeoutExpired`` naming only the program. ``answer`` runs in a thread of its own and is
    given the deadline. When the deadline passes, or the wait is interrupted, the deadline is ended and the call waits up to ``ANSWER_STOP_SECONDS`` for
    the answer to stop, so an answer that watches its deadline (a prompt that restores the terminal) has stopped before the call returns. Every program
    that the answer started through this module is stopped first and any later one is refused (``AnswerPrograms``). Its error, if it raises in time, is
    raised here."""
    given: list[bytes] = []
    failed: list[BaseException] = []
    programs = AnswerPrograms()

    def run() -> None:
        ANSWER.programs = programs
        try:
            given.append(answer(deadline))
        except BaseException as error:
            failed.append(error)

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    try:
        worker.join(deadline.left())
    finally:
        if worker.is_alive():
            deadline.end()
            # The programs that the answer started end with its time (an interrupt included), before the answer is given its time to stop.
            programs.close()
            worker.join(ANSWER_STOP_SECONDS)
    if given and deadline.left() > 0:
        return given[0]
    if failed and deadline.left() > 0:
        raise failed[0]
    raise TimeoutExpired(program, 0)


def write_within(stream: int, data: bytes, deadline: Deadline, program: str) -> None:
    """Write ``data`` to the pipe ``stream`` before ``deadline``, or raise ``TimeoutExpired`` naming only the program. The pipe is written without blocking
    and the deadline is checked before each wait and again before each write, so nothing is written after it, and a program that does not read cannot hold
    the call. A program that closed its end ends the write."""
    os.set_blocking(stream, False)
    written = 0
    while written < len(data):
        left = deadline.left()
        if left <= 0:
            raise TimeoutExpired(program, 0)
        if not select.select([], [stream], [], left)[1]:
            continue
        # The pipe can become writable only after the deadline: no write starts then.
        if deadline.left() <= 0:
            raise TimeoutExpired(program, 0)
        try:
            written += os.write(stream, data[written:])
        except BlockingIOError:
            continue
        except BrokenPipeError:
            return


def run_after_ready(
    program: str,
    args: Sequence[str],
    *,
    ready: bytes,
    answer: Callable[[Deadline], bytes],
    ready_timeout: float,
    timeout: float,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[bool, CompletedProcess[bytes]]:
    """Run ``program``, wait for its first line, and write ``answer()`` to its standard input only when that line is byte for byte ``ready``.

    Returns whether it answered and the result: the exit code and, as ``run_bytes`` gives it, the bytes of the output after the ready line, or all of
    them when there was no ready line. A first line that is only close to ``ready`` (a carriage return, padding, no newline) is not ready: standard input
    is closed with nothing written and ``answer`` is never called. ``ready_timeout`` is the deadline for the ready line and ``timeout`` the one for the rest;
    either raises ``TimeoutExpired``. ``timeout`` starts at the ready line and covers ``answer``, the write and the rest: ``answer`` is given that deadline
    and has stopped before the call returns when it watches it (``answer_within``), and nothing is written after it (``write_within``), so a slow or
    stalled answer, a pause after it or a program that does not read ends the session. Standard error is discarded. The program is stopped on every
    exit, also when ``answer`` raises.
    """
    command = [resolve(program, cwd, env), *args]
    with cleanup_engine.start(
        command, stop_seconds=KILL_WAIT_SECONDS, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, cwd=cwd, env=env
    ) as process:
        process.args = command[0]
        if process.stdin is None or process.stdout is None:
            raise RuntimeError("the program was started without its pipes")
        stream = process.stdout.fileno()
        first = read_until(stream, time.monotonic() + ready_timeout, command[0], len(ready))
        answered = first == ready
        deadline = Deadline(time.monotonic() + timeout)
        if answered:
            write_within(process.stdin.fileno(), answer_within(answer, deadline, command[0]), deadline, command[0])
        with contextlib.suppress(BrokenPipeError):
            process.stdin.close()
        rest = read_until(stream, deadline.at, command[0])
        returncode = process.wait(timeout=deadline.left())
        # A run that ended at or after its deadline fails it, also when the program had already exited.
        if deadline.left() <= 0:
            raise TimeoutExpired(command[0], 0)
    output = rest if answered else first + rest
    return answered, CompletedProcess(command, returncode, output, b"")
