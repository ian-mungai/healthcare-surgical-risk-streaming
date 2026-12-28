"""Run one group of unittest modules in parallel, each test once, from the one discovery of a single process.

Run from the repository root: ``.venv/bin/python -m scripts.quality.parallel_tests tests/fast --workers 4``. One process does the whole discovery of
``python -m unittest discover``, deals the modules (the entries of the suite) into N shares, the longest saved time first and each to the share with the least
time, and then splits (``os.fork``) into N workers. So every worker holds the same tests, in the same order and with the same inputs, whatever a module chose
them by. A worker runs its own share in the order of the discovery, with a temporary folder of its own. The run fails when a test fails, when the discovery
does not come to its end, when a module has no result, more than one or one of another share's worker, when a worker ends early or with another exit status
than its results give, when no test ran, when a test file sits where no run sees it, when the shared Git config changed and at the deadline. It prints each
problem with its output and, last, one line with the counts and the longest modules. The counts are shown and not judged: a class that skips itself in
``setUpClass`` runs none of its tests, as in the single process. An interrupt, SIGTERM and the deadline stop the process group that the run started: with an
interrupt first, so that a test ends its own programs, and then with a kill. A worker that had to be killed is named: a program that its test started in a
session of its own is not this run's to signal, so it can still run.

``--shard 1/2`` runs one part of the group, for machines that share a group. Each part does the whole discovery. The parts are dealt from the test files on disk
and the tracked times of the group (``MODULE_SECONDS``) alone, so the parts of one commit hold each file once whatever a machine saved, however many workers
it has and whatever a module gives there, and a new module needs no entry. What a package itself gives is in every part. Without readable tracked times, or when
the discovery leaves out one of the files, a part fails and runs nothing. A pass of one part proves its own files only.

A pass proves what a pass of the single process proves, with these limits:

1. The tests of the other shares did not run before a test, so a failure that needs what an earlier module's tests left behind can stay hidden. One run in a
   single process shows it: ``.venv/bin/python -m unittest discover --start-directory tests/fast --top-level-directory .``. A class that two modules both
   give runs its fixtures once in each share that holds it, and the failing teardown of a module that is not the last one of its share is shown under the
   heading of the next module.
2. The program is a ``python -c`` program, so ``__main__`` and ``sys.path[0]`` differ. That hides a failure only in a module that reads them.
3. A worker is a copy of the process that loaded the modules. It has its own ``TMPDIR``, writes its output to a file and runs beside the others, and what a
   module opened or started while it was loaded (a file, a thread) is not whole in a copy. A test that this breaks fails visibly. A folder that a module made
   while it was loaded is one for all workers, so a test can pass by what a test of another worker left in it.

A test module may choose its tests (``load_tests``), but only with plain ``unittest.TestSuite`` objects that hold methods of test classes, and with names that
are plain text: the run fails at any other, also where the single process passes, because listing it runs code of the module and can change what the tests do.

The program gets the caller's environment, a Git hook's variables included; the ``tests`` package drops the variables that tie Git to one repository and keeps
``GIT_INDEX_FILE``. It gives its results through open files that the run made for it, so nothing that a test prints is read as a result.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
import re
import signal
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from subprocess import DEVNULL, Popen, TimeoutExpired
from typing import Any
from unittest.loader import VALID_MODULE_NAME

from scripts import cleanup_engine
from scripts.ingestion.closed import ClosedInputError, QuietParser
from scripts.ingestion.folder import list_folder
from scripts.ingestion.output_file import replace_owned_file
from scripts.process import run_command

PATTERN = "test*.py"
DEADLINE_SECONDS = 3600
# The folder of local records, which Git ignores: it keeps the times of each group for the next run.
RUNS = Path("runs")
# In the folder of a group that runs in parts: the seconds of each module, tracked, so that every machine deals the same parts. A module that it does not name
# counts as much as the mean of the others. A run of the whole group writes such a file under runs/ (test_times_<group>.json): copy that file to refresh it.
MODULE_SECONDS = "module_seconds.json"
# The time that an interrupted worker has to end its own programs before its process group is killed: longer than one stop of the cleanup engine, which holds
# the interrupt back until it has ended.
INTERRUPT_SECONDS = cleanup_engine.STOP_SECONDS + 5
KILLED = "it did not end after the interrupt and was killed, so a program that one of its tests started can still run"
POLL_SECONDS = 0.1
GIT_TIMEOUT_SECONDS = 60
SHOWN_CHARACTERS = 6000
LONGEST_SHOWN = 3
# The program of a run. Its argument holds the copy of the saved times, the folder of the group, the time of an interrupt, the file for its own lines and, for
# each worker, the file for its lines, the file for its output and its temporary folder. It runs ``python -m unittest discover``, whose runner here gives the
# table of the suite (for each entry its label, the ids of its tests and its share), forks the workers and then only waits for them and gives the exit status of
# each. A worker runs the entries of its share as one suite and gives one line for each, and a last line with the problems that came after them (the teardown of
# the last class and module). Python gives the random numbers of a fork a new seed, so each worker sets the state that the loaded modules left. A copy of a
# worker that a test makes gives no lines. When a worker cannot start, the program gives a line with the reason at once, interrupts the workers that run and
# kills each one that has not ended within the time of an interrupt. A loaded module can have changed what a signal does to the program, so it reads that time
# from the clock, and it sets the default for ended children before it starts a worker, which gets the module's setting back.
# The position alone selects an entry; the label serves the times and the messages. To list a test runs no code of a test module: the program looks only at the
# exact type of each object, reads the three parts of a test's name without its class (``getattr_static``) and ends at every type that it does not know. The
# exit handlers of the loaded modules run in each worker and can delete what the modules made, so a worker that is done waits until all are: each holds the
# writing end of one pipe until its last line, and a copy of a worker that a test makes closes its own.
PROGRAM = """import json, os, random, signal, sys, tempfile, unittest
from contextlib import suppress
from inspect import getattr_static
from time import monotonic, sleep
given = json.loads(sys.argv[1])
times, workers, lines = given["times"], given["workers"], os.fdopen(given["lines"], "w")
sys.argv = [os.path.basename(sys.executable) + " -m unittest", "discover", "--start-directory", given["group"], "--top-level-directory", "."]
def give(**line):
    lines.write(json.dumps(line) + "\\n")
    lines.flush()
def refuse(what):
    sys.exit(f"{what}, so listing it could change what the tests do")
def tests(part):
    kind = type(part)
    if type(kind) is not type:
        refuse(f"{type(kind).__name__} is not the plain type of a class")
    if kind is unittest.TestSuite and type(getattr_static(part, "_tests")) is list:
        return [test for each in part._tests for test in tests(each)]
    if not issubclass(kind, unittest.TestCase) or issubclass(kind, unittest.FunctionTestCase):
        refuse(f"{kind.__name__} is not a class of test methods or a plain unittest.TestSuite")
    names = [kind.__module__, kind.__qualname__, getattr_static(part, "_testMethodName")]
    if any(type(name) is not str for name in names):
        refuse(f"the name of a test of {kind.__name__} is not plain text")
    return [names]
def described(entry):
    held = tests(entry)
    module, _, method = held[0] if held else ("a module without tests", "", "")
    return method if module == "unittest.loader" else module, [".".join(names) for names in held]
def spread(cost, bins):
    held, dealt = [(0, 0, number) for number in range(bins)], {}
    for position in sorted(cost, key=lambda position: (-cost[position], position)):
        seconds, count, number = min(held)
        held[number] = (seconds + cost[position], count + 1, number)
        dealt[position] = number
    return dealt
def deal(rows):
    with open(times) as saved:
        known, files = json.load(saved)
    (index, count), own = given["part"], range(len(rows))
    if count > 1:
        if missing := sorted(set(files) - set(Files.found)):
            sys.exit(f"the discovery left out {', '.join(missing)}, so the parts cannot be told")
        parts = spread(files, count)
        own = [position for position, (path, _) in enumerate(zip(Files.found, rows, strict=True)) if parts.get(path, index - 1) == index - 1]
    shares = spread({position: max(known.get(rows[position][0], 1), 0.1) for position in own}, len(workers))
    return [shares.get(position) for position in range(len(rows))]
class Files(unittest.TestLoader):
    found = []
    def _find_test_path(self, full_path, *given):
        entry = super()._find_test_path(full_path, *given)
        if entry[0] is not None:
            self.found.append(os.path.relpath(full_path))
        return entry
told = [0, 0, 0]
def news(result):
    bad = result.failures, result.errors, result.unexpectedSuccesses
    failures, errors, unexpected = (each[count:] for each, count in zip(bad, told))
    told[:] = map(len, bad)
    return [f"{test}\\n{text}" for test, text in [*failures, *errors]] + [f"{test}\\nunexpected success" for test in unexpected]
class Entry(unittest.TestSuite):
    def __init__(self, position, entry):
        super().__init__([entry])
        self.position = position
    def run(self, result, debug=False):
        def state():
            return result.testsRun, len(result.skipped), os.fstat(1).st_size, monotonic()
        before = state()
        super().run(result, debug)
        ran, skipped, output, seconds = (now - then for now, then in zip(state(), before))
        give(position=self.position, ran=ran, skipped=skipped, seconds=seconds, output=[before[2], before[2] + output], problems=news(result))
        return result
class Shares(unittest.TextTestRunner):
    def run(self, suite):
        entries = list(suite)
        rows = [described(entry) for entry in entries]
        dealt = deal(rows)
        give(table=[[*row, number] for row, number in zip(rows, dealt)])
        sys.stdout.flush()
        sys.stderr.flush()
        done, state, refused = os.pipe(), random.getstate(), False
        signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGINT])
        ended = signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        children, killed = {}, set()
        for share in range(len(workers)):
            try:
                child = os.fork()
            except OSError as error:
                refused = True
                give(refused=f"the start of worker {share + 1} failed: {error}", first=share)
                break
            if not child:
                begin(share, done, state, ended)
                return super().run(unittest.TestSuite(Entry(position, entry) for position, entry in enumerate(entries) if dealt[position] == share))
            children[child] = share
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.pthread_sigmask(signal.SIG_UNBLOCK, [signal.SIGINT])
        for end in done:
            os.close(end)
        def end_all(number):
            for child in children:
                with suppress(ProcessLookupError):
                    os.kill(child, number)
        limit = monotonic() + given["interrupt"] if refused else None
        if refused:
            end_all(signal.SIGINT)
        while children:
            child, status = os.wait() if limit is None else os.waitpid(-1, os.WNOHANG)
            if child in children:
                share, code = children.pop(child), os.waitstatus_to_exitcode(status)
                give(share=share, code=code, killed=child in killed and code == -signal.SIGKILL)
            elif not child and monotonic() < limit:
                sleep(0.05)
            elif not child:
                killed.update(children)
                end_all(signal.SIGKILL)
                limit = None
        sys.exit(refused)
def begin(share, done, state, ended):
    global lines, others, writer
    own, log, folder = workers[share]
    lines, (others, writer) = os.fdopen(own, "w"), done
    random.setstate(state)
    signal.signal(signal.SIGCHLD, ended)
    os.register_at_fork(after_in_child=copied)
    for number in 1, 2:
        os.dup2(log, number)
    os.environ["TMPDIR"], tempfile.tempdir = folder, None
    signal.pthread_sigmask(signal.SIG_UNBLOCK, [signal.SIGINT])
def copied():
    global lines, writer
    if writer is not None:
        os.close(writer)
    lines, writer = open(os.devnull, "w"), None
loader = Files() if given["part"][1] > 1 else unittest.defaultTestLoader
result = unittest.main(None, testRunner=Shares, testLoader=loader, exit=False).result
give(end=True, problems=news(result))
if writer is not None:
    os.close(writer)
    with suppress(KeyboardInterrupt):
        os.read(others, 1)
sys.exit(not result.wasSuccessful())
"""


@dataclass(frozen=True)
class Problem:
    where: str
    what: str
    output: str = ""


@dataclass(frozen=True)
class Outcome:
    """How the program or one worker ended: its exit code (``None`` when it did not end by itself), its output, the whole lines that it gave and why it is no
    result at all."""

    code: int | None = None
    output: bytes = b""
    lines: list[dict[str, Any]] = field(default_factory=list)
    problem: str | None = None

    @property
    def end(self) -> dict[str, Any] | None:
        """The last line of a worker that came to its end."""
        return self.lines[-1] if self.lines and self.lines[-1].get("end") else None

    @property
    def results(self) -> list[dict[str, Any]]:
        return [line for line in self.lines if "position" in line]


class Run:
    """The program of one run: it starts before the deadline and a stop signal, and is stopped when one of them comes."""

    def __init__(self, seconds: float) -> None:
        self.end = time.monotonic() + seconds
        self.stop = threading.Event()
        self.signals: list[int] = []

    def over(self) -> bool:
        return self.stop.is_set() or time.monotonic() >= self.end

    @contextlib.contextmanager
    def stopping(self) -> Iterator[None]:
        """Turn the stop signals into a stop of the run. A hangup that the caller ignores (``nohup``) stays ignored."""

        def take(number: int, _frame: object) -> None:
            self.signals.append(number)
            self.stop.set()

        numbers = [each for each in cleanup_engine.STOP_SIGNALS if each != signal.SIGHUP or signal.getsignal(each) != signal.SIG_IGN]
        earlier = {number: signal.signal(number, take) for number in numbers}
        try:
            yield
        finally:
            for number, handler in earlier.items():
                signal.signal(number, handler)

    def program(self, group: Path, workers: int, times: Path, part: tuple[int, int]) -> tuple[Outcome, list[Outcome], str | None]:
        """Run the program in a process group of its own. Give how it ended, how each worker ended and what it left behind."""
        if self.over():
            return Outcome(problem="it did not start"), [], None
        problem, code, left, given_before = None, None, None, 0
        with contextlib.ExitStack() as stack:
            # Two files for the program itself and for each worker: that of its lines and that of its output.
            files = [stack.enter_context(tempfile.TemporaryFile()) for _ in range(2 * (workers + 1))]
            folders = [stack.enter_context(temporary_folder()) for _ in range(workers + 1)]
            fds = [file.fileno() for file in files]
            places = [[own, log, folder] for own, log, folder in zip(fds[::2], fds[1::2], folders, strict=True)]
            given = {"times": str(times), "group": str(group), "part": part, "interrupt": INTERRUPT_SECONDS, "lines": fds[0], "workers": places[1:]}
            command = [sys.executable, "-u", "-c", PROGRAM, json.dumps(given)]
            environment = {**os.environ, "TMPDIR": folders[0], "PYTHONDONTWRITEBYTECODE": "1"}
            try:
                with cleanup_engine.start(command, env=environment, stdin=DEVNULL, stdout=fds[1], stderr=fds[1], pass_fds=fds) as child:
                    code = self.wait(child)
                    if code is None:
                        given_before = os.fstat(fds[0]).st_size
                        problem = "it was stopped" if end_group(child) else KILLED
            except cleanup_engine.ProcessGroupSurvived as error:
                left = f"it left a process behind ({error})"
            for file in files:
                file.seek(0)
            by_itself = {line["share"] for line in whole_lines(files[0].read(given_before)) if "share" in line}
            files[0].seek(0)
            (lines, output), *others = [(whole_lines(own.read()), log.read()) for own, log in zip(files[::2], files[1::2], strict=True)]
        codes = {line["share"]: line["code"] for line in lines if "share" in line}
        ended = [Outcome(codes.get(share), log, own, worker_end(problem, lines, share, own, share in by_itself)) for share, (own, log) in enumerate(others)]
        return Outcome(code, output, lines, problem), ended, left

    def wait(self, child: Popen[bytes]) -> int | None:
        while not self.over():
            with contextlib.suppress(TimeoutExpired):
                return child.wait(timeout=POLL_SECONDS)
        return None


def worker_end(problem: str | None, program: list[dict[str, Any]], share: int, lines: list[dict[str, Any]], by_itself: bool) -> str | None:
    """Why a worker is no result, by the lines of the program: it did not start or had to be killed after a refused start. When the run was stopped with
    ``problem``, a worker that had ended by itself (its exit code was there before the stop, or its last line) keeps its result, and one that ended by the
    interrupt was not killed."""
    refusal = next((line for line in program if "refused" in line), None)
    if refusal and share >= refusal["first"]:
        return f"it did not start ({refusal['refused']})"
    ended = next((line for line in program if line.get("share") == share), None)
    if ended and ended["killed"]:
        return KILLED
    if problem is None or by_itself or (ended and lines and lines[-1].get("end")):
        return None
    return "it was stopped" if ended else problem


def temporary_folder() -> tempfile.TemporaryDirectory[str]:
    """A folder at the real path of the temporary folder, also where a link leads to it."""
    return tempfile.TemporaryDirectory(prefix="pt_", dir=os.path.realpath(tempfile.gettempdir()), ignore_cleanup_errors=True)


def whole_lines(given: bytes) -> list[dict[str, Any]]:
    """The lines of a file, up to the first one that is not whole."""
    lines = list[dict[str, Any]]()
    with contextlib.suppress(ValueError):
        for line in given.split(b"\n")[:-1]:
            lines.append(json.loads(line))
    return lines


def end_group(child: Popen[bytes]) -> bool:
    """Interrupt the process group of ``child``, as Ctrl-C does, and kill what is left of it. ``child`` is not reaped here, so its ID stays its own. Give
    whether ``child`` ended by the interrupt: a worker that was killed did not end the programs that its tests had started in sessions of their own."""
    if ended_by(signal.SIGINT, child):
        return True
    ended = child.pid not in session(child)
    ended_by(signal.SIGKILL, child)
    return ended


def ended_by(number: int, child: Popen[bytes]) -> bool:
    """Signal the process group of ``child`` and give whether nothing of its session is left within the time of an interrupt."""
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(child.pid, number)
    end = time.monotonic() + INTERRUPT_SECONDS
    while left := session(child):
        if time.monotonic() >= end:
            break
        time.sleep(POLL_SECONDS)
    return not left


def session(child: Popen[bytes]) -> list[int]:
    """What still runs of the session of ``child``: ``child`` itself when the list cannot be read."""
    try:
        return cleanup_engine.session_members(child.pid, lambda: None)
    except cleanup_engine.Unreadable:
        return [child.pid]


def known_times(path: Path) -> dict[str, float]:
    """The seconds that each module took, or nothing when the file is missing or damaged."""
    try:
        times = {str(module): float(seconds) for module, seconds in json.loads(path.read_text(encoding="utf-8")).items()}
        return times if all(map(math.isfinite, times.values())) else {}
    except OSError, ValueError, TypeError, AttributeError, OverflowError, RecursionError:
        return {}


def keep_times(name: str, times: dict[str, float]) -> None:
    """Keep the times for the order of the next run. A failure to keep them never fails the run."""
    with contextlib.suppress(OSError, ClosedInputError):
        RUNS.mkdir(exist_ok=True)
        replace_owned_file(RUNS / name, json.dumps(times, indent=1, sort_keys=True) + "\n", state_root=RUNS)


def shared_core_settings() -> str:
    """The ``core.*`` settings of the Git config that every worktree reads. A test that changes them can break the other checkouts."""
    return run_command("git", ["config", "--local", "--get-regexp", r"^core\."], timeout=GIT_TIMEOUT_SECONDS).stdout


def named(table: list[Any], position: int) -> str:
    return f"{table[position][0]} (position {position + 1})"


def shown(output: bytes) -> str:
    return output[-SHOWN_CHARACTERS:].decode(errors="replace").strip()


def failures(table: list[Any], outcome: Outcome, worker: str) -> list[Problem]:
    """The failures of each module, and those after the last one, where the teardown of the last class and module runs."""
    found = [
        Problem(named(table, line["position"]), "it failed", "\n".join([shown(outcome.output[slice(*line["output"])]), *line["problems"]]))
        for line in outcome.results
        if line["problems"]
    ]
    late = outcome.end["problems"] if outcome.end else []
    return found + ([Problem(worker, "it failed after its last module", "\n".join([shown(outcome.output), *late]))] if late else [])


def worker_problem(outcome: Outcome) -> str | None:
    """Why the lines of a worker do not count, or ``None``: they count only when it ended by itself, after its last line and with the status that they give."""
    if outcome.problem is not None:
        return outcome.problem
    if outcome.code is None:
        return "it has no exit status"
    if outcome.end is None:
        return f"it exited with {outcome.code} before its last line"
    if outcome.code != int(any(line["problems"] for line in [*outcome.results, outcome.end])):
        return f"it exited with {outcome.code}, which is not the status of its results"
    return None


def judged(program: Outcome, outcomes: list[Outcome]) -> tuple[list[Any], dict[int, dict[str, Any]], list[Problem]]:
    """The table of the discovery, the one result of each position from the worker of its share and every problem."""
    table = next((line["table"] for line in program.lines if "table" in line), None)
    if table is None:
        return [], {}, [Problem("discovery", program.problem or f"it exited with {program.code} before the first test", shown(program.output))]
    problems = [Problem("the run", f"its program exited with {program.code}", shown(program.output))] if program.code else []
    results = dict[int, dict[str, Any]]()
    for share, outcome in enumerate(outcomes):
        problems += failures(table, outcome, f"worker {share + 1}")
        reasons = [reason for reason in [worker_problem(outcome)] if reason is not None]
        for line in outcome.results:
            position = line["position"]
            if (holder := table[position][2]) != share:
                place = "another part" if holder is None else f"the share of worker {holder + 1}"
                reasons.append(f"it gave a result for {named(table, position)}, which is in {place}")
            elif position in results:
                reasons.append(f"it gave more than one result for {named(table, position)}")
            else:
                results[position] = line
        held = [position for position, row in enumerate(table) if row[2] == share]
        if missing := [named(table, position) for position in held if position not in results]:
            reasons.append(f"{len(missing)} of its {len(held)} modules did not run: {', '.join(missing)}")
        if reasons:
            problems.append(Problem(f"worker {share + 1}", "; ".join(reasons), shown(outcome.output)))
    return table, results, problems


def run_group(group: Path, workers: int, seconds: float, part: tuple[int, int] = (1, 1)) -> int:
    """Run the group, or one part of it, in the current folder and return 0 when every test that discovery finds there ran and passed, 1 when not, or 128
    and the stop signal."""
    tracked = known_times(group / MODULE_SECONDS) if part[1] > 1 else {}
    if part[1] > 1 and not tracked:
        sys.stdout.write(f"== the parts: {group / MODULE_SECONDS} gives no time of a module, so the parts could hold a module twice or not at all\n")
        return 1
    began = time.monotonic()
    run = Run(seconds)
    settings = shared_core_settings()
    paths = list_folder(group, PATTERN, recursive=True)
    unseen = [path for path in paths if path.parent != group or not VALID_MODULE_NAME.match(path.name)]
    problems = [Problem(str(path), f"no run sees this file: put it in {group} and give it the name of a Python module") for path in unseen]
    times_file = f"test_times_{group.name}.json"
    times = known_times(RUNS / times_file)
    mean = sum(tracked.values()) / max(len(tracked), 1)
    files = {str(path): max(tracked.get(".".join(path.with_suffix("").parts), mean), 0.1) for path in paths if path not in unseen}
    with run.stopping(), temporary_folder() as folder:
        # A module can change the saved times while it is loaded.
        copy = Path(folder) / times_file
        copy.write_text(json.dumps([tracked | times, files]), encoding="utf-8")
        program, outcomes, left = run.program(group, workers, copy, part)
    table, results, found = judged(program, outcomes)
    problems += found + ([Problem("the run", left)] if left else [])
    ran, skipped = (sum(line[key] for line in results.values()) for key in ("ran", "skipped"))
    if not problems and not ran and not skipped:
        problems.append(Problem("discovery", "no test ran"))
    if shared_core_settings() != settings:
        problems.append(Problem("the shared Git config", "its core settings changed during the run"))
    if not run.signals and time.monotonic() >= run.end:
        problems.append(Problem("the run", f"the deadline of {seconds:g} s ended the run"))
    timed = sorted((round(line["seconds"], 1), table[position][0]) for position, line in results.items() if table[position][1])
    took = {label: spent for spent, label in timed}
    keep_times(times_file, {label: times[label] for label, *_ in table if label in times} | took)
    for problem in problems:
        sys.stdout.write(f"== {problem.where}: {problem.what}\n" + (f"{problem.output[-SHOWN_CHARACTERS:].strip()}\n\n" if problem.output.strip() else ""))
    count = f"{len(problems)} problem{'' if len(problems) == 1 else 's'}"
    longest = ", ".join(f"{label} {took[label]:g} s" for label in list(took)[: -LONGEST_SHOWN - 1 : -1])
    held = [len(ids) for _, ids, share in table if ids and share is not None]
    modules = f"{len(held)} modules"
    if part[1] > 1:
        modules += f" (part {part[0]} of {part[1]} of a group of {sum(bool(ids) for _, ids, _ in table)} modules)"
    counts = f"{ran} of {sum(held)} tests ran in {modules}, {skipped} skipped, {count}, {time.monotonic() - began:.0f} s with {workers} workers"
    sys.stdout.write(f"{counts}{f'; the longest: {longest}' if longest else ''}\n")
    return 128 + run.signals[0] if run.signals else int(bool(problems))


def deadline_seconds(text: str) -> float:
    seconds = float(text)
    if not 0 < seconds < math.inf:
        raise ValueError
    return seconds


def part_of_group(text: str) -> tuple[int, int]:
    found = re.fullmatch(r"(\d+)/(\d+)", text, re.ASCII)
    if found is None or not 1 <= int(found[1]) <= int(found[2]):
        raise ValueError
    return int(found[1]), int(found[2])


def main(arguments: list[str]) -> int:
    parser = QuietParser(description="Run a group of unittest modules in parallel and prove that no test was missed.")
    parser.add_argument("group", type=Path, help="the folder of the group, for example tests/fast")
    parser.add_argument("--workers", type=int, default=4, choices=range(1, 65), metavar="N", help="how many processes share the modules")
    parser.add_argument("--deadline", type=deadline_seconds, default=DEADLINE_SECONDS, metavar="SECONDS", help="when the run is stopped and fails")
    parser.add_argument("--shard", type=part_of_group, default=(1, 1), metavar="INDEX/COUNT", help="run one part of the group, for example 1/2")
    options = parser.parse_args(arguments)
    return run_group(options.group, options.workers, options.deadline, options.shard)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
