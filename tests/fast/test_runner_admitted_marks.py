"""What a runner's command can create is marked as sent only once the stop controller admits its process, and the mark is taken back when that process never
starts, in the shared Spark launch and in the runners that do not go through the stack services' ``up`` (``test_runner_stack_services.LaunchBoundary``).

The runners are Git-ignored, so each case skips a runner that is not here. Each command runs through the project's launcher under the stop rule; the program
that stands in for Docker is a script of the case, and the engine that the cleaner asks is a stand-in.

Failure modes covered here:

- A command was marked as sent before the stop controller admitted its process, so a stop that came while its program was found left the mark, and the
  sweep after it could claim a resource of the same name and label that no command of the run made.
- A command whose program could not start kept its mark.
- A command whose process started lost its mark, also when its parent failed after the fork.
- Another thread's command that was inside the start hook when the last launch ended found no start to call.
- The undo of one launch took back the mark of another launch of the same entry.
- A create whose reply was lost kept its mark, and the runner's teardown still left it: the shared teardown step never proved it, or the stop rule refused
  the teardown's commands after a stop.
- A runner's one-off or Docker create was never marked, so a reply lost after its create left it pending.
- A slot journal or a Dagster ledger listed a launch as pending whose process never started.
"""

from __future__ import annotations

import ast
import concurrent.futures
import contextlib
import functools
import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import process
from scripts.infra import host
from scripts.process import TimeoutExpired, run_command
from scripts.stack import spark_slot
from tests.e2e.run_record import ROOT
from tests.fast import (
    admitted_launch,
    host_target,
    local_secrets,
    own_process,
    proven_gate,
    run_minimal,
    run_registry,
    run_save,
    slot_teardown,
    test_local_secrets,
)
from tests.fast.engine_one_off import OneOffEngine, docker_words
from tests.fast.gate_stand_in import bare, bare_words
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner, present
from tests.fast.test_run_registry import Engine
from tests.fast.test_runner_catalog_host_cases import refused_write

RUN = "0a1b2c3d"
# The seconds that a case waits for another thread or a command of a stand-in.
BOUND = 30
SKIPPED = "the runners are Git-ignored and not in this checkout"
Resolve = Callable[[run_save.StopController], str]
# A site: given the registry, run the runner's own code that sends one command that can create something, and give back the entries that it can create.
Site = Callable[[run_registry.Registry], list[run_registry.Entry]]


@contextlib.contextmanager
def marks_made() -> Iterator[list[run_registry.Entry]]:
    """The entries that the launches of the block marked as their processes started (``Registry.sending``), less those that the undo of a launch whose
    process never started took back. An own answer that ends a creation (``Registry.end_creation``) takes the marks back too; a mark that it ended still
    counts here, as one made at its launch."""
    made: list[run_registry.Entry] = []
    held = threading.Lock()
    original = run_registry.Registry.sending

    def sending(registry: run_registry.Registry, *entries: run_registry.Entry) -> Callable[[], None]:
        undo = original(registry, *entries)
        with held:
            made.extend(entries)

        def undone() -> None:
            undo()
            with held:
                for entry in entries:
                    made.remove(entry)

        return undone

    with mock.patch.object(run_registry.Registry, "sending", sending):
        yield made


def record_of(slug: str) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug=slug, rerun="none", sources=(Path(__file__),))


class AdmittedMarks(unittest.TestCase):
    def program(self, text: str) -> str:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="admitted_")))
        # A command over SSH starts ``ssh``: the launch check of the daemon reads the name of the program.
        for name in ("docker", "ssh"):
            script = folder / name
            script.write_text(f"#!/bin/sh\n{text}\n")
            script.chmod(0o700)
        return str(folder / "docker")

    def stopped(self) -> Resolve:
        """A stop that comes while the program of the command is found: the controller then refuses to start it."""
        started = self.program("exit 0")

        def resolve(controller: run_save.StopController) -> str:
            controller.arrive(signal.SIGTERM)
            return started

        return resolve

    def sent(self, site: Site, resolve: Resolve, error: type[BaseException] | None) -> list[str]:
        """The names of the entries of ``site`` that a launch marked (``marks_made``), with ``error`` raised by the site when it is given."""
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="admitted_registry_"))), RUN)
        engine = Engine()
        with (
            marks_made() as made,
            mock.patch.object(run_registry, "local_docker", lambda _: engine),
            mock.patch.object(run_registry, "local_reader", lambda *_, **__: apart(engine)),
            run_save.stop_rule() as controller,
            mock.patch("scripts.process.resolve", lambda program, *_: str(Path(resolve(controller)).with_name(Path(program).name))),
        ):
            if error is None:
                entries = site(registry)
            else:
                with self.assertRaises(error):
                    site(registry)
                entries = registry.entries()
        return [entry.name for entry in entries if entry in made]

    def check_site(self, site: Site, *, started_error: type[BaseException] | None = None, gated: bool = False) -> None:
        """The marks of ``site`` in the three ends of its launch. A ``gated`` site launches through the gate (``proven_gate.one_off``), which gives a program
        that cannot start back as a lost answer instead of its error."""
        with self.subTest(case="a stop while the program is found"):
            self.assertEqual([], self.sent(site, self.stopped(), run_save.Stopped))
        with self.subTest(case="a program that cannot start"):
            self.assertEqual([], self.sent(site, lambda _: "/nonexistent/docker", None if gated else FileNotFoundError))
        with self.subTest(case="a process that started"):
            # The read of a one-off's name before its launch (``admitted_launch.launched_one_off``) finds it free; every other command exits 1.
            # A command over SSH is one word (``sudo docker ...``), so the whole line is matched.
            failing = self.program('case "$*" in *" inspect "*) exit 1 ;; "ps "*|*" ps "*|*" ls"|*" ls "*) exit 0 ;; esac\nexit 1')
            names = self.sent(site, lambda _: failing, started_error)
            self.assertTrue(names)


class SparkSlot(AdmittedMarks):
    """``launch_in_slot``: ``on_start`` marks once the one-off's process is admitted, after the slot check."""

    @unittest.skipUnless(present("spark_launch"), SKIPPED)
    def test_a_one_off_is_marked_only_at_its_admitted_launch(self) -> None:
        launch = import_runner("spark_launch")

        def site(registry: run_registry.Registry) -> list[run_registry.Entry]:
            entry = registry.add("container", f"p2_{RUN}-one-off", f"{run_registry.COMPOSE_LABEL}=p2_{RUN}")

            def run(words: list[str], timeout: float) -> tuple[int, str, str]:
                # The slot's reads and removals answer that no container holds the slot; only the one-off itself goes through the launcher.
                if words[1:2] != ["compose"]:
                    return 0, "", ""
                result = run_command(words[0], words[1:], timeout=timeout)
                return result.returncode, result.stdout, result.stderr

            launch.launch_in_slot(run, ["docker", "compose", "run", "--no-deps", "spark"], 30, on_start=lambda: registry.sending(entry))
            return [entry]

        self.check_site(site)


class BronzeRunners(AdmittedMarks):
    @unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
    def test_the_clinical_and_laboratory_run_marks_a_job_container_only_at_its_admitted_launch(self) -> None:
        module = import_runner("bronze_clinical_lab")

        def site(registry: run_registry.Registry) -> list[run_registry.Entry]:
            record = record_of("bronze_clinical_lab")
            stack = module.Stack(Path("/nonexistent"), record, registry, f"p5-clinlab-{RUN}", f"image:{RUN}")
            stack.container("job", [])
            return registry.entries()

        self.check_site(site, gated=True)


class SilverAndTableRunners(AdmittedMarks):
    """The patient split's service start, the stream stack's Compose commands and image build, and the table checks' containers."""

    @unittest.skipUnless(present("silver_patient_split"), SKIPPED)
    def test_the_patient_split_marks_a_service_start_only_at_its_admitted_launch(self) -> None:
        module = import_runner("silver_patient_split")

        def site(registry: run_registry.Registry) -> list[run_registry.Entry]:
            folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="split_")))
            project = f"p2_split_{RUN}"
            stack = module.Stack(ROOT / "compose", project, folder, record_of("silver_patient_split"))
            stack.registry = registry
            entries = run_registry.register_compose(registry, project, ["postgres"], ["postgres_data"])
            stack.up("postgres")
            return entries

        self.check_site(site)


def unstartable(folder: Path) -> str:
    """A program that the launcher finds but whose process cannot start: its interpreter is not there, so the start fails with ``FileNotFoundError``."""
    script = folder / "unstartable"
    script.write_text("#!/nonexistent/interpreter\n")
    script.chmod(0o700)
    return str(script)


def groups_view(registry: run_registry.Registry) -> Any:
    """The groups runner's view of a local stack with only the run's registry and record set: its own reader of a name before a launch and its record of a
    refused launch (design M4)."""
    module = import_runner("stack_groups")
    groups = module.Groups.__new__(module.Groups)
    groups.registry, groups.record = registry, record_of("stack_groups")
    return groups


def through_the_launcher(engine: Engine) -> Callable[[list[str]], tuple[int, str]]:
    """The cleaner's Docker: each listing and removal starts a process through the project's launcher first, as a real one does, so it faces the stop rule,
    and the stand-in engine answers it."""

    def docker(words: list[str]) -> tuple[int, str]:
        run_command("/usr/bin/true", [], timeout=BOUND)
        return engine(words)

    return docker


def gate_engine(engine: Engine, create: Callable[..., Any] | None = None) -> Callable[..., Any]:
    """A runner's launcher as its Docker step gate calls it (round 7), with the words after the gate's own daemon option: a create (a command that names its
    container) goes to ``create``; every other command, a read or a removal of the cleanup, starts a process through the project's launcher first, as a real
    one does, so it faces the stop rule, and the stand-in engine answers it."""

    def call(program: str, arguments: list[str], **options: Any) -> Any:
        words = bare_words(program, arguments)
        if create is not None and "--name" in words:
            return create(program, words, **options)
        run_command("/usr/bin/true", [], timeout=BOUND)
        code, out, err = engine.apart(words)
        return SimpleNamespace(returncode=code, stdout=out, stderr=err)

    return call


def apart(docker: Callable[[list[str]], tuple[int, str]]) -> Callable[[list[str]], tuple[int, str, str]]:
    """``docker`` as a reader that gives standard error apart, empty: the read of a one-off's name (``admitted_launch.launched_one_off``)."""
    return lambda words: (*docker(words), "")


# The whole page of S3 that lists no key under the probe key of the catalog's host run (``workload_storage.listing_page``).
EMPTY_PROBE_LISTING = json.dumps({"Name": "synthetic", "Prefix": f"synthetic/probe_{RUN}", "KeyCount": 0, "IsTruncated": False}) + "\n"


class CreateAnswers(OneOffEngine):
    """The gate's Docker of a host run whose every command is answered by ``command``, the stand-in of the host's own commands. The gate creates a one-off and
    then starts it, and ``command`` answers a ``docker run --rm``: it gets the one-off in that form as the create runs. Its exit 0 is a container that was
    created and then ran to that end; any other exit is the answer of the create."""

    def __init__(self, command: Callable[..., tuple[int, str, str]]) -> None:
        super().__init__(lambda *_: self.answer, other=lambda words: command(["docker", *words]))
        self.command = command
        self.answer = (0, "", "")

    def name_read(self, _: list[str]) -> None:
        """The host's own commands answer the read of a name."""

    def __call__(self, program: str, args: list[str], **options: Any) -> SimpleNamespace:
        words, _ = docker_words(program, list(args))
        if words[:1] == ["create"]:
            self.answer = self.command(["docker", "run", "--rm", *words[1:]])
            if self.answer[0] != 0:
                return SimpleNamespace(returncode=self.answer[0], stdout="", stderr=self.answer[2])
        return super().__call__(program, args, **options)


def joined_in(thread: Callable[[], object]) -> None:
    """Run ``thread`` in another thread, as the joined stack's sampler and the stream stack's second submit run, and wait for it within a deadline."""
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as other, contextlib.suppress(FileNotFoundError):
        other.submit(thread).result(timeout=BOUND)


class OwnLaunches(unittest.TestCase):
    """``marked_at_launch`` (tracked): each launch owns its own mark, made when its own process starts and withdrawn on any failure before that, whatever
    another thread launches at the same time."""

    def setUp(self) -> None:
        self.marks: list[str] = []
        self.held = threading.Lock()
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="own_launch_")))

    def mark(self, name: str) -> Callable[[], admitted_launch.Undo]:
        def made() -> admitted_launch.Undo:
            with self.held:
                self.marks.append(name)

            def undo() -> None:
                with self.held:
                    self.marks.remove(name)

            return undo

        return made

    def launch(self, name: str, program: str, *words: str, before: Callable[[], object] = lambda: None, after: Callable[[], object] = lambda: None) -> int:
        with admitted_launch.marked_at_launch(self.mark(name)):
            before()
            code = run_command(program, list(words), timeout=BOUND).returncode
            after()
            return code

    def other(self, program: str, *, own: bool) -> Callable[[], object]:
        """A command of another thread: a launch with its own mark (``own``), or a command that marks nothing, as the joined stack's sampler sends."""
        return lambda: self.launch("sampler", program) if own else run_command(program, [], timeout=BOUND)

    def found_while_another_starts(self, *, own: bool) -> list[str]:
        self.marks.clear()
        with self.assertRaises(FileNotFoundError):
            self.launch("deploy", "/nonexistent/program", before=lambda: joined_in(self.other("/usr/bin/true", own=own)))
        return list(self.marks)

    def started_while_another_cannot_start(self, *, own: bool) -> tuple[int, list[str]]:
        self.marks.clear()
        code = self.launch("deploy", "/usr/bin/false", after=lambda: joined_in(self.other(unstartable(self.folder), own=own)))
        return code, list(self.marks)

    def two_at_once(self) -> tuple[int, int, list[str]]:
        """Two launches of two threads: the first holds its block open, before its command, while the second runs its whole launch."""
        self.marks.clear()
        inside, release = threading.Event(), threading.Event()

        def held() -> None:
            inside.set()
            if not release.wait(BOUND):
                raise AssertionError("the second launch never ended")

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as other:
            started = other.submit(self.launch, "first", "/usr/bin/true", before=held)
            try:
                self.assertTrue(inside.wait(BOUND))
                second = self.launch("second", "/usr/bin/false")
            finally:
                release.set()
            first = started.result(timeout=BOUND)
        return first, second, sorted(self.marks)

    def test_another_thread_s_process_that_starts_while_a_launch_is_found_marks_only_its_own_launch(self) -> None:
        for stopping in (False, True):
            for own in (False, True):
                with self.subTest(stop_rule=stopping, other_launch_marks=own), run_save.stop_rule() if stopping else contextlib.nullcontext():
                    self.assertEqual(["sampler"] if own else [], self.found_while_another_starts(own=own))

    def test_another_thread_s_process_that_cannot_start_leaves_a_started_launch_marked(self) -> None:
        for stopping in (False, True):
            for own in (False, True):
                with self.subTest(stop_rule=stopping, other_launch_marks=own), run_save.stop_rule() if stopping else contextlib.nullcontext():
                    self.assertEqual((1, ["deploy"]), self.started_while_another_cannot_start(own=own))

    def test_two_launches_at_once_keep_their_own_marks_and_give_back_their_own_results(self) -> None:
        for stopping in (False, True):
            with self.subTest(stop_rule=stopping), run_save.stop_rule() if stopping else contextlib.nullcontext():
                self.assertEqual((0, 1, ["first", "second"]), self.two_at_once())

    def started_then_failed(self, error: type[BaseException]) -> tuple[bool, list[str]]:
        """A launch whose child was made, and whose parent then fails before the start returns: ``error`` where the parent closes its ends of the child's
        pipes, as an allocation failure or an interrupt there would. Whether the child was reaped when the error came out, and the marks after it."""
        self.marks.clear()
        made, program = self.folder / f"made_{error.__name__}", self.folder / "makes"
        program.write_text('#!/bin/sh\n: > "$1"\n')
        program.chmod(0o700)
        children: list[Any] = []

        def fail(child: Any, *_: Any) -> None:
            children.append(child)
            raise error("synthetic failure of the parent after its child started")

        with mock.patch.object(subprocess.Popen, "_close_pipe_fds", fail), self.assertRaises(error):
            self.launch("made", str(program), str(made))
        return all(child.returncode is not None for child in children) and bool(children), list(self.marks)

    def test_a_failure_of_the_parent_after_its_child_started_keeps_the_mark(self) -> None:
        for stopping in (False, True):
            for error in (MemoryError, KeyboardInterrupt):
                with self.subTest(stop_rule=stopping, error=error.__name__), run_save.stop_rule() if stopping else contextlib.nullcontext():
                    self.assertEqual((True, ["made"]), self.started_then_failed(error))

    def test_a_command_of_another_thread_that_is_starting_as_the_last_launch_ends_still_starts(self) -> None:
        """Another thread's command (the joined stack's sampler) is inside the start hook when this thread's launch, the last one open, ends and puts the
        start back: it still starts its process with the start that the hook held."""
        inside, release = threading.Event(), threading.Event()

        def held(frame: Any, event: str, _: object) -> None:
            if event == "call" and frame.f_code is admitted_launch.start_child.__code__:
                inside.set()
                if not release.wait(BOUND):
                    raise AssertionError("the launch never ended")

        def sampler() -> int:
            sys.settrace(held)
            try:
                return run_command("/usr/bin/true", [], timeout=BOUND).returncode
            finally:
                sys.settrace(None)

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as other:
            with admitted_launch.marked_at_launch(self.mark("deploy")):
                started = other.submit(sampler)
                self.assertTrue(inside.wait(BOUND))
            release.set()
            self.assertEqual(0, started.result(timeout=BOUND))
        self.assertEqual([], self.marks)

    def test_a_start_that_never_reached_its_program_withdraws_the_mark(self) -> None:
        """An argument that no process can take fails before the fork, and a program that cannot be executed is reported back by its child."""
        for stopping in (False, True):
            with self.subTest(stop_rule=stopping), run_save.stop_rule() if stopping else contextlib.nullcontext():
                self.marks.clear()
                with self.assertRaises(ValueError):
                    self.launch("embedded null", "/usr/bin/true", "a\0b")
                with self.assertRaises(FileNotFoundError):
                    self.launch("no interpreter", unstartable(self.folder))
                self.assertEqual([], self.marks)

    def test_a_process_of_a_launch_opened_inside_another_marks_only_the_inner_launch(self) -> None:
        for stopping in (False, True):
            with self.subTest(stop_rule=stopping), run_save.stop_rule() if stopping else contextlib.nullcontext():
                self.marks.clear()
                with admitted_launch.marked_at_launch(self.mark("outer")):
                    self.assertEqual(0, self.launch("inner", "/usr/bin/true"))
                    self.assertEqual(["inner"], self.marks)
                    run_command("/usr/bin/true", [], timeout=BOUND)
                self.assertEqual(["inner", "outer"], self.marks)

    def test_a_process_that_started_keeps_its_mark_when_its_reply_is_lost(self) -> None:
        for stopping in (False, True):
            with self.subTest(stop_rule=stopping), run_save.stop_rule() if stopping else contextlib.nullcontext():
                self.marks.clear()
                with admitted_launch.marked_at_launch(self.mark("slow")), self.assertRaises(TimeoutExpired):
                    run_command("/bin/sleep", ["5"], timeout=0.2)
                self.assertEqual(["slow"], self.marks)

    def parent_failed_after(self, *, reaped: bool) -> tuple[list[str], list[int]]:
        """A launch whose child runs its program, and whose parent then fails before the start returns: with the child still running, with a process of its
        own, or with the child already reaped after a successful exit. The marks after it, and the child if it is still there. A process of the child's own is
        never signalled: it runs on until the case releases it."""
        self.marks.clear()
        ready, pids, program = self.folder / "ready", self.folder / "pids", self.folder / "tree"
        ready.unlink(missing_ok=True)
        pids.unlink(missing_ok=True)
        release = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="admitted_release_"))) / "release"
        self.enterContext(mock.patch.dict(os.environ, {"RELEASE": str(release)}))
        waits = f"({own_process.wait_for_release_shell('RELEASE')}) </dev/null >/dev/null 2>&1 &"
        body = 'echo "$$" > "$2"\n: > "$1"\n' if reaped else waits + '\necho "$$ $!" > "$2"\n: > "$1"\nwait\n'
        program.write_text(f"#!/bin/sh\n{body}")
        program.chmod(0o700)
        close = vars(admitted_launch.BASE)["_close_pipe_fds"]
        children: list[Any] = []

        def fail(child: Any, *args: Any) -> None:
            close(child, *args)
            children.append(child)
            ends = time.monotonic() + BOUND
            while not ready.exists() and time.monotonic() < ends:
                time.sleep(0.01)
            if reaped:
                child.wait(timeout=BOUND)
            raise MemoryError("synthetic failure of the parent after its child started")

        def left() -> list[int]:
            listed = [int(word) for word in pids.read_text().split()] if pids.exists() else []
            alive: list[int] = []
            for pid in listed:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, 0)
                    alive.append(pid)
            return alive

        def stop_left() -> None:
            release.touch()
            ends = time.monotonic() + BOUND
            while left() and time.monotonic() < ends:
                time.sleep(0.05)
            for child in children:
                with contextlib.suppress(Exception):
                    child.wait(timeout=BOUND)

        self.addCleanup(stop_left)
        with mock.patch.object(subprocess.Popen, "_close_pipe_fds", fail), self.assertRaises(MemoryError):
            self.launch("tree", str(program), str(ready), str(pids))
        own = [int(word) for word in pids.read_text().split()]
        ends = time.monotonic() + BOUND
        while own[0] in left() and time.monotonic() < ends:
            time.sleep(0.05)
        found = left()
        if not reaped:
            self.assertIn(own[1], found, "only the program that was started is signalled, never a process of its own")
        stop_left()
        return list(self.marks), [pid for pid in found if pid == own[0]]

    def test_a_child_whose_parent_failed_is_stopped_and_reaped_without_a_signal_to_its_own_child_and_keeps_its_mark(self) -> None:
        for stopping in (False, True):
            with self.subTest(stop_rule=stopping), run_save.stop_rule() if stopping else contextlib.nullcontext():
                self.assertEqual((["tree"], []), self.parent_failed_after(reaped=False))

    def test_a_start_whose_error_names_no_frame_of_the_start_keeps_its_mark(self) -> None:
        # A child exists (a pid, already reaped) and the error holds no frame of the start that it replaced: nothing proves that its program never ran.
        child = SimpleNamespace(pid=os.getpid(), returncode=0)

        class Start:
            def __call__(self, *_: Any) -> None:
                raise MemoryError("synthetic failure of a start with no frame of its own")

        with admitted_launch.marked_at_launch(self.mark("frameless")), self.assertRaises(MemoryError):
            admitted_launch.start_child(child, Start())
        self.assertEqual(["frameless"], self.marks)

    def test_a_child_that_its_parent_reaped_after_a_successful_exit_keeps_its_mark(self) -> None:
        for stopping in (False, True):
            with self.subTest(stop_rule=stopping), run_save.stop_rule() if stopping else contextlib.nullcontext():
                self.assertEqual((["tree"], []), self.parent_failed_after(reaped=True))

    def keep_the_native_start(self) -> Any:
        native = vars(admitted_launch.BASE)["_execute_child"]

        def put_back() -> None:
            admitted_launch.BASE._execute_child = native
            admitted_launch.OPEN.clear()

        self.addCleanup(put_back)
        return native

    def test_a_hook_left_in_place_with_no_launch_open_still_runs_a_marked_command_and_is_put_back(self) -> None:
        native = self.keep_the_native_start()
        admitted_launch.BASE._execute_child = functools.partialmethod(admitted_launch.start_child, native)
        self.assertEqual(0, self.launch("left", "/usr/bin/true"))
        self.assertEqual((["left"], True, 0), (self.marks, vars(admitted_launch.BASE)["_execute_child"] is native, len(admitted_launch.OPEN)))

    def test_an_error_before_a_launch_is_counted_leaves_the_count_unchanged_and_raises_as_it_was(self) -> None:
        native = self.keep_the_native_start()
        found: list[bool] = []

        def failing() -> Any:
            found.append(True)
            if len(found) == 1:
                raise MemoryError("synthetic failure while the hook is put in")
            return native

        sent: list[bool] = []
        with mock.patch.object(admitted_launch, "native", failing), self.assertRaisesRegex(MemoryError, "synthetic failure"):
            admitted_launch.dispatched(self.mark("uncounted"), lambda: sent.append(True))
        self.assertEqual(([], [], 0, True), (sent, self.marks, len(admitted_launch.OPEN), vars(admitted_launch.BASE)["_execute_child"] is native))

    def cut_hook(self, *, restoring: bool, number: int = signal.SIGTERM) -> tuple[bool, bool, int]:
        """A stop signal raised while the hook is half in place: put in with no launch counted yet, or with the last launch counted out and the start not yet
        put back. ``number`` is SIGTERM under the stop rule, or SIGINT to the interpreter's own handler, which raises ``KeyboardInterrupt``. Whether the
        signal was raised there, whether the hook is whole after it, and the exit of a marked teardown command after it."""
        native = self.keep_the_native_start()
        ran: list[bool] = []
        cut: list[bool] = []

        def trace(frame: Any, event: str, _: object) -> Any:
            if frame.f_code.co_filename != admitted_launch.__file__:
                return None
            installed = vars(admitted_launch.BASE)["_execute_child"] is not native
            if event == "line" and installed and not admitted_launch.OPEN and not cut and bool(ran) == restoring:
                cut.append(True)
                signal.raise_signal(number)
            return trace

        def command() -> int:
            code = run_command("/usr/bin/true", [], timeout=BOUND).returncode
            ran.append(True)
            return code

        def marked() -> int:
            return admitted_launch.dispatched(lambda: None, command)

        if number == signal.SIGINT:
            previous = signal.signal(signal.SIGINT, signal.default_int_handler)
            self.addCleanup(signal.signal, signal.SIGINT, previous)
            sys.settrace(trace)
            try:
                with contextlib.suppress(KeyboardInterrupt):
                    marked()
            finally:
                sys.settrace(None)
            whole = vars(admitted_launch.BASE)["_execute_child"] is native and not admitted_launch.OPEN
            return bool(cut), whole, marked()
        previous = signal.signal(signal.SIGTERM, lambda *_: None)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        with run_save.stop_rule():
            sys.settrace(trace)
            try:
                with contextlib.suppress(run_save.Stopped):
                    run_save.run_steps(marked)
            finally:
                sys.settrace(None)
            whole = vars(admitted_launch.BASE)["_execute_child"] is native and not admitted_launch.OPEN
            with run_save.finalization():
                code = marked()
        return bool(cut), whole, code

    def stop_from_another_thread(self, nth: int) -> tuple[bool, int, bool, bool]:
        """A stop signal that another thread sends at the ``nth`` line that runs of the hook's change, in the steps of a minimal run, as an operator's stop
        reaches a run whose sampler runs: the main thread's block does not hold it, and Python runs its handler in the main thread at once. Whether the signal
        was sent, the count of open launches after the run, whether the start of ``Popen`` is back in place and whether the finalization read back."""
        native = self.keep_the_native_start()
        run = run_minimal.MinimalRun(record_of("stack_joined"), Path(self.enterContext(tempfile.TemporaryDirectory(prefix="hook_stop_"))), token=RUN)
        run.start()
        phases: list[str] = []
        codes = {admitted_launch.hooked.__wrapped__.__code__, admitted_launch.signals_held.__wrapped__.__code__}  # type: ignore[attr-defined]
        fire, sent = threading.Event(), threading.Event()
        seen = [0]

        def trace(frame: Any, event: str, _: object) -> Any:
            if event == "line" and frame.f_code in codes and not fire.is_set():
                if seen[0] == nth:
                    fire.set()
                    sent.wait(2)
                seen[0] += 1
            return trace

        def send() -> None:
            if fire.wait(2):
                os.kill(os.getpid(), signal.SIGTERM)
                sent.set()

        def steps() -> None:
            run.record.check("synthetic control", "control", "one completed check", True)
            sys.settrace(trace)
            try:
                admitted_launch.dispatched(lambda: None, lambda: None)
            finally:
                sys.settrace(None)

        def read_back() -> bool:
            phases.append("read-back")
            return True

        worker = threading.Thread(target=send)
        worker.start()
        try:
            with mock.patch.object(run_minimal, "SETTLE_SECONDS", 0.5), contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                run_minimal.minimal_run(run, steps, lambda _: None, read_back)
        finally:
            worker.join(BOUND)
        return fire.is_set(), len(admitted_launch.OPEN), vars(admitted_launch.BASE)["_execute_child"] is native, phases == ["read-back"]

    def test_a_stop_from_another_thread_at_any_line_of_the_hook_s_change_leaves_no_launch_open(self) -> None:
        # Each line in a process of its own: a stop that a run already took changes how the next run of the same process takes one.
        program = "import sys\nfrom tests.fast import test_runner_admitted_marks as m\n"
        program += "case = m.OwnLaunches('run')\ncase.setUp()\nprint(list(case.stop_from_another_thread(int(sys.argv[1]))))\ncase.doCleanups()\n"
        fired = 0
        for nth in range(60):
            with self.subTest(line=nth):
                done = run_command(sys.executable, ["-c", program, str(nth)], timeout=BOUND * 2, cwd=ROOT)
                self.assertEqual(0, done.returncode, done.stderr[-2000:])
                sent, open_launches, native, settled = ast.literal_eval(done.stdout.strip().splitlines()[-1])
                if not sent:
                    break
                fired += 1
                self.assertEqual((0, True, True), (open_launches, native, settled))
        self.assertGreater(fired, 4)

    def test_a_parent_error_while_the_started_child_is_recorded_stops_and_reaps_its_group_and_keeps_its_mark(self) -> None:
        children: list[Any] = []

        def broken(_command: object) -> bool:
            children.append(sys._getframe(1).f_locals["self"])
            raise MemoryError("synthetic allocation failure of the parent after the start")

        def stop_left() -> None:
            for child in children:
                child.kill()
                child.wait(timeout=BOUND)

        self.addCleanup(stop_left)
        with run_save.stop_rule(), mock.patch.object(run_save, "image_build", broken), self.assertRaises(MemoryError):
            admitted_launch.dispatched(self.mark("tracked"), lambda: run_command("/bin/sleep", ["30"], timeout=BOUND))
        (child,) = children
        self.assertEqual((["tracked"], False), (self.marks, child.poll() is None))

    def test_a_stop_while_the_hook_is_put_in_or_put_back_leaves_it_whole_and_the_teardown_s_commands_start(self) -> None:
        for number in (signal.SIGTERM, signal.SIGINT):
            for restoring in (False, True):
                with self.subTest(signal=signal.Signals(number).name, case="put back" if restoring else "put in"):
                    self.assertEqual((True, True, 0), self.cut_hook(restoring=restoring, number=number))


class EndedGroups(unittest.TestCase):
    """Whether a program, or its process group, may still run (``admitted_launch.may_still_run``). On macOS the group of a program that just ended can answer a
    short time as one that still runs, or with a permission error, until the system has taken its last ended process away."""

    def asked(self, *answers: type[OSError] | None, code: int | None = 0) -> tuple[bool, int]:
        """The verdict on a program with the exit ``code`` whose group gives ``answers`` in turn, the last one again and again, and how often it was asked."""
        given: list[int] = []

        def killpg(group: int, number: int) -> None:
            self.assertEqual((4242, 0), (group, number), "the group is asked and never signalled")
            given.append(number)
            answer = answers[min(len(given), len(answers)) - 1]
            if answer is not None:
                raise answer

        child = SimpleNamespace(pid=4242, poll=lambda: code)
        with mock.patch("os.killpg", killpg), mock.patch.object(admitted_launch, "GROUP_END_SECONDS", 0.2):
            return admitted_launch.may_still_run(child), len(given)

    def test_a_group_that_is_gone_a_moment_after_its_program_ended_does_not_run(self) -> None:
        for label, answers in (
            ("gone at once", (ProcessLookupError,)),
            ("a permission error first", (PermissionError, ProcessLookupError)),
            ("there first", (None, ProcessLookupError)),
            ("both first", (None, PermissionError, None, ProcessLookupError)),
        ):
            with self.subTest(label):
                self.assertEqual((False, len(answers)), self.asked(*answers))

    def test_a_group_that_stays_may_still_run_and_the_question_ends(self) -> None:
        for label, answer in (("there", None), ("a permission error", PermissionError)):
            with self.subTest(label):
                started = time.monotonic()
                runs, times = self.asked(answer)
                seconds = time.monotonic() - started
                self.assertEqual((True, True), (runs, times > 1))
                self.assertGreaterEqual(seconds, 0.2)
                self.assertLess(seconds, 10)

    def test_the_question_ends_with_the_time_that_its_caller_has_left(self) -> None:
        """A cleanup under a deadline gives its remaining time: a group that stays, asked for twice, takes no more than that, and a wider limit inside a
        narrower one does not widen it."""
        with mock.patch("os.killpg", lambda *_: None), mock.patch.object(admitted_launch, "GROUP_END_SECONDS", 10):
            started = time.monotonic()
            with admitted_launch.asked_until(started + 0.15), admitted_launch.asked_until(started + 60):
                child = SimpleNamespace(pid=4242, poll=lambda: 0)
                self.assertEqual([True, True], [admitted_launch.may_still_run(child), admitted_launch.may_still_run(child)])
                self.assertTrue(admitted_launch.out_of_time())
            self.assertLess(time.monotonic() - started, 8)
        self.assertFalse(admitted_launch.out_of_time(), "the limit ends with its block")

    def test_no_removal_is_sent_after_the_time_of_the_cleanup_ended(self) -> None:
        """The first removal loses its reply and its client's group is gone only after the cleanup's time ended: no further attempt is sent, and the name is
        kept. Control: with time left the next attempt follows."""
        for seconds, attempts in ((0.15, 1), (60, run_registry.REMOVAL_ATTEMPTS)):
            with self.subTest(seconds=seconds):
                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ended_groups_"))), RUN)
                entry = registry.add("container", f"synthetic-{RUN}", f"{run_registry.RUN_LABEL}={RUN}")
                launch = admitted_launch.Launch(lambda: lambda: None, children=[SimpleNamespace(pid=4242, poll=lambda: 0)])
                admitted_launch.LEFT[registry] = [launch]
                sent: list[str] = []
                gone = time.monotonic() + 0.4

                def killpg(_group: int, _number: int, gone: float = gone) -> None:
                    if time.monotonic() >= gone:
                        raise ProcessLookupError

                def docker(words: list[str], sent: list[str] = sent) -> tuple[int, str, str]:
                    sent.append(words[0])
                    raise TimeoutExpired("docker", 1)

                cleaner = run_registry.Cleaner(registry, run_registry.TwoStreams(docker))
                with mock.patch("os.killpg", killpg), admitted_launch.asked_until(time.monotonic() + seconds):
                    self.assertFalse(cleaner.removal_attempts(entry, admitted_launch.may_run))
                self.assertEqual(attempts, sent.count(run_registry.REMOVALS["container"][0]), sent)
                self.assertIn(entry, cleaner.left)

    def test_a_removal_is_not_even_begun_after_the_time_of_the_cleanup_ended(self) -> None:
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ended_groups_"))), RUN)
        entry = registry.add("container", f"synthetic-{RUN}", f"{run_registry.RUN_LABEL}={RUN}")
        sent: list[list[str]] = []

        def docker(words: list[str]) -> tuple[int, str, str]:
            sent.append(words)
            return 0, "", ""

        cleaner = run_registry.Cleaner(registry, run_registry.TwoStreams(docker))
        with admitted_launch.asked_until(time.monotonic()):
            self.assertFalse(cleaner.removal_attempts(entry, admitted_launch.may_run))
        self.assertEqual(([], {entry}), (sent, set(cleaner.left)))

    def test_a_program_that_was_not_reaped_runs_and_its_group_is_not_asked(self) -> None:
        self.assertEqual((True, 0), self.asked(ProcessLookupError, code=None))

    def test_a_child_that_outlives_its_program_is_seen_until_it_ends(self) -> None:
        """A real group: the program ends at once and its child waits for the end of its input."""
        reader, writer = os.pipe()
        child = subprocess.Popen(["/bin/sh", "-c", "exec 3<&0; cat <&3 >/dev/null & exit 0"], stdin=reader, start_new_session=True)
        os.close(reader)
        try:
            self.assertEqual(0, child.wait(timeout=30))
            with mock.patch.object(admitted_launch, "GROUP_END_SECONDS", 0.2):
                self.assertTrue(admitted_launch.may_still_run(child))
        finally:
            os.close(writer)
        with mock.patch.object(admitted_launch, "GROUP_END_SECONDS", 30):
            self.assertFalse(admitted_launch.may_still_run(child))


class NameFree(unittest.TestCase):
    """``launched_one_off`` (tracked): a one-off's name is free before its launch, so a create that a name conflict refused never claims the resource of
    that name."""

    def setUp(self) -> None:
        self.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="name_free_"))), RUN)
        self.entry = self.registry.add("container", f"p2_{RUN}_one")
        self.engine = Engine()
        self.sends: list[str] = []

    def send(self) -> int:
        self.sends.append("sent")
        return run_command("/usr/bin/true", [], timeout=BOUND).returncode

    def test_a_one_off_whose_name_is_taken_or_cannot_be_read_is_never_launched_or_marked(self) -> None:
        cases: dict[str, Callable[[], None]] = {
            "the run's label": lambda: self.engine.add("container", self.entry.name, self.entry.label),
            "another label": lambda: self.engine.add("container", self.entry.name, "other=label"),
            "no listing": lambda: setattr(self.engine, "broken_listing", True),
        }
        for case, taken in cases.items():
            with self.subTest(case=case), run_save.stop_rule():
                self.engine = Engine()
                taken()
                with self.assertRaises(admitted_launch.NameTaken):
                    admitted_launch.launched_one_off(self.registry, self.entry, apart(self.engine), self.send)
                self.assertEqual(([], False), (self.sends, self.registry.sent(self.entry)))

    def test_a_read_with_an_error_text_or_a_cut_reply_is_no_answer_and_launches_nothing(self) -> None:
        name = self.entry.name
        inspect, listing = (1, "", ""), (0, "", "")
        cases: dict[str, dict[str, tuple[int, str, str]]] = {
            "an error text beside a failed inspect and an empty listing": {"inspect": (1, "", "synthetic failed inspect"), "ps": (0, "", "synthetic warning")},
            "an error text beside an empty listing": {"inspect": inspect, "ps": (0, "", "synthetic incomplete listing")},
            "an error text beside an inspect that exits 0": {"inspect": (0, "{}", "synthetic warning"), "ps": listing},
            "an inspect reply that was cut": {"inspect": (0, '{"com.docker', ""), "ps": listing},
            "a listing whose last line was cut": {"inspect": inspect, "ps": (0, name, "")},
        }
        for case, replies in cases.items():
            with self.subTest(case=case), run_save.stop_rule():
                self.sends.clear()

                def read(words: list[str], replies: dict[str, tuple[int, str, str]] = replies) -> tuple[int, str, str]:
                    return replies["inspect" if words[1:2] == ["inspect"] else "ps"]

                with self.assertRaises(admitted_launch.NameTaken):
                    admitted_launch.launched_one_off(self.registry, self.entry, read, self.send)
                self.assertEqual(([], False), (self.sends, self.registry.sent(self.entry)))

    def test_a_name_shown_in_any_form_is_taken_whatever_a_later_read_says(self) -> None:
        labels = json.dumps({run_registry.RUN_LABEL: RUN}) + "\n"
        cases = {
            "an inspect that prints the label and fails": (1, labels, ""),
            "an inspect that prints the label beside an error text": (0, labels, "synthetic incomplete inspect\n"),
            "an inspect that exits 0 with no reply": (0, "", ""),
        }
        for number, (case, inspect) in enumerate(cases.items()):
            with self.subTest(case=case), run_save.stop_rule():
                self.sends.clear()
                entry = self.registry.add("container", f"p2_{RUN}_shown_{number}")

                def read(words: list[str], inspect: tuple[int, str, str] = inspect) -> tuple[int, str, str]:
                    return inspect if words[1:2] == ["inspect"] else (0, "", "")

                with self.assertRaises(admitted_launch.NameTaken):
                    admitted_launch.launched_one_off(self.registry, entry, read, self.send)
                self.assertEqual(([], False), (self.sends, self.registry.sent(entry)))

    def test_a_missing_name_diagnostic_on_the_inspect_beside_a_clean_empty_listing_is_free(self) -> None:
        missing = (1, "", f"Error response from daemon: No such container: {self.entry.name}\n")
        with run_save.stop_rule():
            self.assertEqual(
                0, admitted_launch.launched_one_off(self.registry, self.entry, lambda words: missing if words[1:2] == ["inspect"] else (0, "", ""), self.send)
            )
        self.assertEqual((["sent"], True), (self.sends, self.registry.sent(self.entry)))

    def test_a_one_off_whose_name_is_free_is_marked_at_its_launch_and_gives_back_its_reply(self) -> None:
        with run_save.stop_rule():
            self.assertEqual(0, admitted_launch.launched_one_off(self.registry, self.entry, apart(self.engine), self.send))
        self.assertEqual((["sent"], True), (self.sends, self.registry.sent(self.entry)))


class RunnerLaunches(AdmittedMarks):
    """The runner sites of the review: a deploy beside its sampler, two submits at once, Caddy's dispatch, the PostgreSQL role's Compose wrapper, the Bronze
    host's SSH launch, the joined stack's socket one-off and a start that the process constructor refuses."""

    @unittest.skipUnless(present("stack_replay"), SKIPPED)
    def test_two_submits_at_once_each_mark_their_own_one_off_and_give_back_their_own_exit(self) -> None:
        module = import_runner("stack_replay")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="replay_pair_")))
        registry = run_registry.Registry(folder, RUN)
        stack = module.Stack(record_of("stack_replay"), registry, "image", folder, folder / "run")
        stack.engine = Engine()
        stack.register_project()
        service = module.Service(stack, {}, "pair")
        inside, release, first_thread = threading.Event(), threading.Event(), threading.local()

        def docker(*words: str, **options: Any) -> Any:
            # The claim before each create reads the exact name by the shared rule: Docker's missing-name answer, then an empty listing.
            if words[1:2] == ("inspect",) or words[:1] == ("inspect",):
                return process.CompletedProcess([], 1, "", "Error: No such object: synthetic\n")
            if words[:1] == ("ps",) or words[1:2] == ("ls",):
                return process.CompletedProcess([], 0, "", "")
            return run_command("docker", list(words), **options)

        def resolve(program: str, *_: object) -> str:
            if getattr(first_thread, "first", False):
                inside.set()
                if not release.wait(BOUND):
                    raise AssertionError("the second submit never ended")
                return "/usr/bin/true"
            return "/usr/bin/false"

        def submit(first: bool) -> int:
            first_thread.first = first
            return int(service.submit("{}").returncode)

        stack.docker = docker
        with (
            marks_made(),
            mock.patch.object(process, "resolve", resolve),
            run_save.stop_rule(),
            concurrent.futures.ThreadPoolExecutor(max_workers=1) as other,
        ):
            started = other.submit(submit, True)
            try:
                self.assertTrue(inside.wait(BOUND))
                second = submit(False)
            finally:
                release.set()
            first = started.result(timeout=BOUND)
        one_offs = [entry for entry in registry.entries("container") if "-run-" in entry.name]
        self.assertEqual((0, 1, 2), (first, second, len(one_offs)))
        # Design M4: each one-off's own name was read free and marked so before its launch, in its own thread.
        self.assertEqual([True, True], [registry.cleared(entry) for entry in one_offs])

    def host_stack(self, module: Any, run: Callable[..., Any]) -> Any:
        """The Bronze host stack with its target's ``run`` stood in and one launch name of the run recorded."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bronze_pending_")))
        stack = module.HostStack.__new__(module.HostStack)
        stack.registry = run_registry.Registry(folder, RUN)
        stack.pending, stack.ended, stack.cleaning, stack.settle_until, stack.clock = {}, {}, False, None, lambda: 0.0
        stack.target, stack.launched = SimpleNamespace(run=run), [f"bronze-{RUN}-c1"]
        return stack

    def launched_by_ssh(self, module: Any, program: str) -> Any:
        """The stack after one launch whose SSH program is ``program``: one that started and answered, or one that never started."""

        def run(command: list[str], timeout: float) -> tuple[int, str, str]:
            done = run_command("ssh", command, timeout=timeout)
            return done.returncode, done.stdout, done.stderr

        stack = self.host_stack(module, run)
        with mock.patch.object(process, "resolve", lambda *_: program), run_save.stop_rule(), contextlib.suppress(FileNotFoundError):
            stack.launch(stack.launched[0], ["synthetic"], BOUND)
        return stack

    @unittest.skipUnless(present("bronze_host"), SKIPPED)
    def test_a_bronze_host_launch_is_pending_only_once_its_ssh_started(self) -> None:
        module = import_runner("bronze_host")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bronze_ssh_")))
        for ssh, program in (("missing", str(folder / "ssh")), ("unstartable", unstartable(folder)), ("started", "/usr/bin/true")):
            with self.subTest(ssh=ssh):
                stack = self.launched_by_ssh(module, program)
                self.assertEqual(({}, {}), (stack.pending, stack.ended))

    @unittest.skipUnless(present("bronze_host"), SKIPPED)
    def test_a_bronze_host_launch_whose_reply_is_lost_stays_pending(self) -> None:
        module = import_runner("bronze_host")
        stack = self.host_stack(module, lambda command, timeout: run_command("/bin/sleep", ["5"], timeout=0.2))
        name = stack.launched[0]
        with run_save.stop_rule(), self.assertRaises(TimeoutExpired):
            stack.launch(name, ["synthetic"], BOUND)
        self.assertEqual(([name], [name]), (list(stack.pending), list(stack.ended)))

    def lost_create(self, registry: run_registry.Registry, engine: Engine, controller: run_save.StopController, *, stopped: bool) -> Callable[..., Any]:
        """A Docker command that started, made the container that it names under that entry's label, and then lost its reply: by its deadline, or by a stop
        (``stopped``) that ends it."""

        def lost(*arguments: Any, **_: Any) -> Any:
            words = [str(word) for word in (arguments[1] if len(arguments) == 2 and isinstance(arguments[1], list) else arguments)]
            launched()
            (entry,) = [item for item in registry.entries("container") if item.name == words[words.index("--name") + 1]]
            engine.add(entry.kind, entry.name, entry.label, running=True)
            if stopped:
                controller.arrive(signal.SIGTERM)
                controller.deliver()
            raise TimeoutExpired("docker", 1)

        return lost

    def minimal_run(self, slug: str, *steps: str) -> run_minimal.MinimalRun:
        run = run_minimal.MinimalRun(record_of(slug), Path(self.enterContext(tempfile.TemporaryDirectory(prefix=f"{slug}_"))), token=RUN, teardown_steps=steps)
        run.start()
        return run

    def joined_socket_lost(self, *, stopped: bool) -> tuple[bool, bool, bool]:
        """The joined stack's socket one-off loses its reply after its create, and the runner's own teardown and read-back then run in the finalization, with
        each of their Docker commands under the stop rule: whether the entry was sent, whether its container is left and whether the read-back is clean."""
        module = import_runner("stack_joined")
        run = self.minimal_run("stack_joined", module.END_SLOT_STEP)
        engine = Engine()
        stack = module.Run.__new__(module.Run)
        stack.run, stack.project = run, f"p2_join3_{RUN}"
        stack.reader = lambda: engine.apart
        with (
            mock.patch.object(run_registry, "local_docker", lambda _: through_the_launcher(engine)),
            mock.patch.object(spark_slot, "local_docker", lambda: engine),
            run_save.stop_rule() as controller,
        ):
            lost = self.lost_create(run.registry, engine, controller, stopped=stopped)
            with mock.patch.object(module, "run_command", lost), self.assertRaises(run_save.Stopped if stopped else TimeoutExpired):
                stack.socket_gid()
            (entry,) = run.registry.entries("container")
            with run_save.finalization():
                module.teardown(run, None, run_minimal.Teardown(run))
                clean = module.cleaner_of(run).read_back()
        return run.registry.cleared(entry), (entry.kind, entry.name) in engine.held, clean

    @unittest.skipUnless(present("stack_joined"), SKIPPED)
    def test_the_joined_teardown_removes_a_socket_one_off_whose_reply_was_lost_after_its_create(self) -> None:
        for stopped in (False, True):
            with self.subTest(case="a stop" if stopped else "its deadline"):
                self.assertEqual((True, False, True), self.joined_socket_lost(stopped=stopped))

    def caddy_one_off_lost(self, *, refusal: bool, stopped: bool) -> tuple[list[bool], list[bool]]:
        """A Caddy case's first one-off loses its reply after its create, and the runner's own teardown then runs in the finalization, with each of its Docker
        commands under the stop rule: whether each one-off's name was read free and marked before its launch (design M4), and whether its container is left."""
        module = import_runner("stack_caddy")
        run = self.minimal_run("stack_caddy")
        local = module.LocalRun(run)
        local.register_project()
        engine = Engine()
        local.reader = lambda: engine.apart
        with (
            mock.patch.object(module, "run_command", gate_engine(engine)),
            mock.patch.object(module, "caddy_image", lambda _: "image"),
            run_save.stop_rule() as controller,
        ):
            lost = self.lost_create(run.registry, engine, controller, stopped=stopped)
            stack = SimpleNamespace(record=run.record, compose_split=lost, docker=lost)
            with self.assertRaises(run_save.Stopped if stopped else TimeoutExpired):
                if refusal:
                    module.refusal_cases(stack, local)
                else:
                    module.validation_cases(stack, local, Path("/nonexistent"), "100.64.0.1", Path("/nonexistent"))
            with run_save.finalization():
                module.teardown(run, run_minimal.Teardown(run))
        one_offs = [entry for entry in run.registry.entries("container") if "-oneoff-" in entry.name]
        return [run.registry.cleared(entry) for entry in one_offs], [(entry.kind, entry.name) in engine.held for entry in one_offs]

    @unittest.skipUnless(present("stack_caddy"), SKIPPED)
    def test_the_caddy_teardown_removes_a_one_off_whose_reply_was_lost_after_its_create(self) -> None:
        for refusal in (True, False):
            for stopped in (False, True):
                with self.subTest(case="refusal" if refusal else "validation", end="a stop" if stopped else "its deadline"):
                    self.assertEqual(([True], [False]), self.caddy_one_off_lost(refusal=refusal, stopped=stopped))

    @unittest.skipUnless(present("stack_groups"), SKIPPED)
    def test_the_groups_teardown_step_removes_a_one_off_whose_reply_was_lost_after_its_create(self) -> None:
        module = import_runner("stack_groups")
        run = self.minimal_run("stack_groups")
        engine = Engine()
        with run_save.stop_rule() as controller:
            lost = self.lost_create(run.registry, engine, controller, stopped=False)
            with mock.patch.object(module, "run_command", gate_engine(engine, lost)), self.assertRaises(TimeoutExpired):
                module.one_off(groups_view(run.registry), f"p2_groups_{RUN}_probe", ["image"])
            (entry,) = run.registry.entries("container")
            with run_save.finalization(), mock.patch.object(module, "run_command", gate_engine(engine)):
                run_minimal.remove_registered(run_minimal.Teardown(run), module.local_cleaner(run.registry), module.LOCAL_REMOVAL_ORDER)
        self.assertEqual((True, False), (run.registry.cleared(entry), (entry.kind, entry.name) in engine.held))

    def catalog_host(self, command: Callable[..., tuple[int, str, str]], workload: Callable[[Any, str], None]) -> run_minimal.MinimalRun:
        """The catalog proof's own host run (``main``), with ``command`` for every command of the host and ``workload`` for its workload cases."""
        module = import_runner("catalog_proof")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="catalog_host_")))
        made: list[run_minimal.MinimalRun] = []
        original = run_minimal.MinimalRun.__init__

        def configured(run: run_minimal.MinimalRun, *args: Any, **kwargs: Any) -> None:
            # The runner's own run is a ``slot_teardown.SlotRun``: its name parts and its source copy are set where that class starts its base.
            kwargs.update(token=RUN, source_copy=None)
            original(run, *args, **kwargs)
            made.append(run)

        def ready(_: Any, record: run_minimal.MinimalRecord) -> bool:
            return record.check("preflight", "setup", "one synthetic outcome", True)

        with (
            mock.patch.object(module, "ROOT", folder),
            mock.patch.object(module, "recorded_state", return_value=("1" * 40, "2" * 64)),
            mock.patch.object(sys, "argv", ["catalog_proof", "host"]),
            mock.patch.object(run_minimal.MinimalRun, "__init__", configured),
            mock.patch.object(module, "Remote", return_value=SimpleNamespace(run=command, via=("ssh", "synthetic"), project="synthetic")),
            mock.patch.object(proven_gate, "run_command", CreateAnswers(command)),
            mock.patch.object(module, "load_configuration", return_value={"S3_BUCKET": "synthetic"}),
            # The stand-in host holds the images of the run's one-offs.
            mock.patch.object(run_minimal, "one_off_images", lambda *_: True),
            mock.patch.object(module, "deployed_ready", ready),
            mock.patch.object(module, "ExecNessie", return_value=SimpleNamespace(reference=lambda _: SimpleNamespace(hash="synthetic"))),
            mock.patch.object(module, "start_private_trunk"),
            mock.patch.object(module, "run_cases"),
            mock.patch.object(module, "workload_cases", workload),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            module.main()
        (run,) = made
        return run

    def catalog_collision(self, *, before: bool, code: int) -> tuple[list[int], list[str], int]:
        """The first workload one-off of a host run, whose name the engine holds with the run's label: from before the launch (``before``), or made by
        another create as this launch runs. Its reply is ``code``: Docker's refusal of a taken name (125) or a lost connection (255). The exits that the
        launches gave, the names that the teardown removed and the count of resources left."""
        module = import_runner("catalog_proof")
        engine = Engine()
        name, label = f"catalog-proof-{RUN}-aws-1", f"{run_registry.RUN_LABEL}={RUN}"
        if before:
            engine.add("container", name, label, running=True)
        codes: list[int] = []

        def command(words: list[str], **_: Any) -> tuple[int, str, str]:
            run_command("/usr/bin/true", [], timeout=BOUND)
            if words[:2] == ["docker", "run"]:
                engine.add("container", name, label, running=True)
                codes.append(code)
                return code, "", "synthetic"
            answer, text = engine(words[1:])
            return answer, text, ""

        self.catalog_host(command, lambda proof, _: module.workload_aws(proof.stack, proof.registry, "synthetic", "s3api", "list-buckets"))
        return codes, engine.removed(), len(engine.held)

    @unittest.skipUnless(present("catalog_proof"), SKIPPED)
    def test_the_catalog_removes_a_one_off_only_when_its_own_launch_could_have_made_it(self) -> None:
        name = f"catalog-proof-{RUN}-aws-1"
        cases = {
            "the name taken before the launch, Docker's refusal": ((True, 125), ([], [], 1)),
            "the name taken before the launch, a lost reply": ((True, 255), ([], [], 1)),
            "a create that exits 125 and leaves the container": ((False, 125), ([125], [name], 0)),
            "a free name, a lost reply after the create": ((False, 255), ([255], [name], 0)),
        }
        for case, ((before, code), wanted) in cases.items():
            with self.subTest(case=case):
                self.assertEqual(wanted, self.catalog_collision(before=before, code=code))

    @unittest.skipUnless(present("catalog_proof"), SKIPPED)
    def test_the_catalog_reads_its_objects_in_the_teardown_and_removes_the_listing_one_off_before_the_read_back(self) -> None:
        module = import_runner("catalog_proof")
        engine = Engine()

        def command(words: list[str], **_: Any) -> tuple[int, str, str]:
            run_command("/usr/bin/true", [], timeout=BOUND)
            if words[:2] == ["docker", "run"]:
                engine.add("container", words[words.index("--name") + 1], words[words.index("--label") + 1], running=True)
                return 255, "", "synthetic lost connection"
            answer, text = engine(words[1:])
            return answer, text, ""

        def workload(proof: Any, bucket: str) -> None:
            key = f"synthetic/probe_{RUN}"
            entry = proof.registry.add("object", key)
            refused_write(proof.registry, entry)
            proof.stack.probes[key] = module.Probe(entry, "synthetic", bucket)

        run = self.catalog_host(command, workload)
        self.assertEqual(1, len(run.registry.entries("container")), "the object was never read")
        self.assertEqual({}, engine.held, "a one-off that the read-back launched was left")

    @unittest.skipUnless(present("catalog_proof"), SKIPPED)
    def test_the_catalog_read_back_takes_the_answer_that_the_teardown_read_of_its_objects(self) -> None:
        module = import_runner("catalog_proof")
        engine = Engine()
        launched: list[str] = []

        def command(words: list[str], **_: Any) -> tuple[int, str, str]:
            run_command("/usr/bin/true", [], timeout=BOUND)
            if words[:2] == ["docker", "run"]:
                launched.append(words[words.index("--name") + 1])
                return 0, EMPTY_PROBE_LISTING, ""
            answer, text = engine(words[1:])
            return answer, text, ""

        def workload(proof: Any, bucket: str) -> None:
            key = f"synthetic/probe_{RUN}"
            entry = proof.registry.add("object", key)
            refused_write(proof.registry, entry)
            proof.stack.probes[key] = module.Probe(entry, "synthetic", bucket)

        run = self.catalog_host(command, workload)
        self.assertEqual((1, run_minimal.CLEAN), (len(launched), run.record.cleanup))

    @unittest.skipUnless(present("catalog_proof"), SKIPPED)
    def test_the_catalog_launches_and_removes_nothing_when_the_read_of_a_one_off_s_name_is_no_answer(self) -> None:
        module = import_runner("catalog_proof")
        engine = Engine()
        name = f"catalog-proof-{RUN}-aws-1"
        engine.add("container", name, f"{run_registry.RUN_LABEL}={RUN}", running=True)
        launches: list[str] = []

        def command(words: list[str], **_: Any) -> tuple[int, str, str]:
            run_command("/usr/bin/true", [], timeout=BOUND)
            args = words[1:]
            if args[:2] == ["container", "inspect"] and not launches:
                return 1, "", "synthetic failed inspect"
            if args[0] == "ps" and f"name=^/{name}$" in args and not launches:
                return 0, "", "synthetic incomplete listing"
            if args[0] == "run":
                launches.append(name)
                return 255, "", "synthetic lost answer"
            answer, text = engine(args)
            return answer, text, ""

        self.catalog_host(command, lambda proof, _: module.workload_aws(proof.stack, proof.registry, "synthetic", "s3api", "list-buckets"))
        self.assertEqual(([], [], True), (launches, engine.removed(), ("container", name) in engine.held))

    @unittest.skipUnless(present("catalog_proof"), SKIPPED)
    def test_the_catalog_starts_no_listing_one_off_once_a_teardown_journal_write_failed(self) -> None:
        module = import_runner("catalog_proof")
        engine = Engine()
        events: list[str] = []
        original = run_registry.Journal.append

        def append(journal: run_registry.Journal, step: str, ok: bool, *, check: bool = False) -> None:
            if step == run_minimal.REMOVAL_STEPS["object"]:
                events.append("object journal failed")
                raise OSError("synthetic journal write failure")
            original(journal, step, ok, check=check)

        def command(words: list[str], **_: Any) -> tuple[int, str, str]:
            run_command("/usr/bin/true", [], timeout=BOUND)
            if words[:2] == ["docker", "run"]:
                events.append("listing container launched")
                return 0, EMPTY_PROBE_LISTING, ""
            answer, text = engine(words[1:])
            return answer, text, ""

        def workload(proof: Any, bucket: str) -> None:
            key = f"synthetic/probe_{RUN}"
            entry = proof.registry.add("object", key)
            refused_write(proof.registry, entry)
            proof.stack.probes[key] = module.Probe(entry, "synthetic", bucket)

        with mock.patch.object(run_registry.Journal, "append", append):
            run = self.catalog_host(command, workload)
        self.assertEqual((["object journal failed"], 0), (events, len(run.registry.entries("container"))))
        self.assertNotEqual(run_minimal.CLEAN, run.record.cleanup)

    @unittest.skipUnless(present("table_checks"), SKIPPED)
    def test_the_table_checks_never_launch_or_remove_a_one_off_whose_name_is_taken(self) -> None:
        module = import_runner("table_checks")
        run = self.minimal_run("table_checks")
        engine = Engine()
        checks = module.Acceptance.__new__(module.Acceptance)
        checks.state = run
        checks.docker = SimpleNamespace(call=lambda *args, **_: engine(list(args)))
        name = f"p4-checks-review-{RUN}-0badc0de"
        engine.add("container", name, checks.label, running=True)
        launches: list[str] = []

        def stalled(program: str, words: list[str], **_: Any) -> Any:
            if words[:1] == ["run"]:
                launches.append(name)
                run_command("/usr/bin/true", [], timeout=BOUND)
                raise TimeoutExpired("synthetic container launcher", 1)
            answer, text = engine(words)
            return SimpleNamespace(returncode=answer, stdout=text, stderr="")

        with (
            mock.patch.object(module, "run_command", stalled),
            mock.patch.object(run_registry, "local_docker", return_value=through_the_launcher(engine)),
            mock.patch.object(run_registry, "launch_name", return_value=name),
            run_save.stop_rule(),
            self.assertRaises(admitted_launch.NameTaken),
        ):
            checks.one_off("review", [], ["synthetic-argv"], 1)
        self.assertEqual(([], [], True), (launches, engine.removed(), ("container", name) in engine.held))

    @unittest.skipUnless(present("record_load"), SKIPPED)
    def test_the_record_load_never_launches_or_removes_a_script_container_whose_name_is_taken(self) -> None:
        module = import_runner("record_load")
        run = self.minimal_run("record_load")
        engine = Engine()
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="record_load_")))
        resources = module.Resources(run)
        host = module.SparkHost(folder, resources)
        name = f"{module.PROJECT}-seed-{RUN}-0badc0de"
        engine.add("container", name, resources.label, running=True)
        launches: list[str] = []

        def stalled(program: str, words: list[str], **_: Any) -> Any:
            if words[:1] == ["run"]:
                launches.append(name)
                run_command("/usr/bin/true", [], timeout=BOUND)
                raise TimeoutExpired("synthetic container launcher", 1)
            answer, text = engine(words)
            return SimpleNamespace(returncode=answer, stdout=text, stderr="")

        with (
            mock.patch.object(module, "run_command", stalled),
            mock.patch.object(run_registry, "local_docker", return_value=through_the_launcher(engine)),
            mock.patch.object(run_registry, "launch_name", lambda *_: name),
            run_save.stop_rule(),
            self.assertRaises(admitted_launch.NameTaken),
        ):
            host.script("seed", "print('synthetic')")
        self.assertEqual(([], [], True), (launches, engine.removed(), ("container", name) in engine.held))

    def catalog_evidence(self, scenario: str) -> tuple[int, bool, bool, bool]:
        """The catalog's first workload one-off under lead rule E6 (the review's probe): ``missing`` gives its name read the engine's missing-name
        diagnostic; ``warned`` and ``collision`` give the teardown's inspect the run's label beside an error text, after a create that exits 125 and made the
        container (``warned``) or after a launch whose name another resource held while a stale listing showed it free (``collision``). The launches, whether
        the entry kept its mark, whether the teardown removed anything and whether the container is still there."""
        module = import_runner("catalog_proof")
        engine = Engine()
        name = f"catalog-proof-{RUN}-aws-1"
        label = f"{run_registry.RUN_LABEL}={RUN}"
        if scenario == "collision":
            engine.add("container", name, "existing=other-run", running=True)
        launches: list[int] = []

        def command(words: list[str], **_: Any) -> tuple[int, str, str]:
            args = words[1:]
            if args[:1] == ["run"]:
                run_command("/usr/bin/true", [], timeout=BOUND)
                launches.append(0 if scenario == "missing" else 125)
                if scenario == "warned":
                    engine.add("container", name, label)
                return launches[-1], "", ""
            if args[:2] == ["container", "inspect"] and not launches:
                if scenario == "missing":
                    return 1, "", f"Error response from daemon: No such container: {name}\n"
                if scenario == "collision":
                    return 1, "", ""
            if args[:2] == ["container", "inspect"] and launches and scenario in ("warned", "collision"):
                return 0, json.dumps({run_registry.RUN_LABEL: RUN}) + "\n", "synthetic incomplete ownership read\n"
            if args[:1] == ["ps"] and f"name=^/{name}$" in args and not launches and scenario == "collision":
                return 0, "", ""
            return (*engine(args), "")

        run = self.catalog_host(command, lambda proof, _: module.workload_aws(proof.stack, proof.registry, "synthetic", "s3api", "list-buckets"))
        (entry,) = run.registry.entries("container")
        return len(launches), run.registry.sent(entry), bool(engine.removed()), (entry.kind, entry.name) in engine.held

    @unittest.skipUnless(present("catalog_proof"), SKIPPED)
    def test_the_catalog_launches_under_a_name_whose_inspect_says_no_such_container_beside_a_clean_empty_listing(self) -> None:
        self.assertEqual((1, True, False, False), self.catalog_evidence("missing"))

    @unittest.skipUnless(present("catalog_proof"), SKIPPED)
    def test_the_catalog_removes_nothing_on_a_label_read_beside_an_error_text(self) -> None:
        for scenario in ("warned", "collision"):
            with self.subTest(scenario=scenario):
                launches, _, removed, there = self.catalog_evidence(scenario)
                self.assertEqual((1, False, True), (launches, removed, there))

    @unittest.skipUnless(present("table_checks"), SKIPPED)
    def test_the_table_checks_launch_under_a_name_whose_inspect_says_no_such_container_beside_a_clean_empty_listing(self) -> None:
        module = import_runner("table_checks")
        run = self.minimal_run("table_checks")
        engine = Engine()
        checks = module.Acceptance.__new__(module.Acceptance)
        checks.state = run
        checks.docker = SimpleNamespace(call=lambda *args, **_: engine(list(args)))
        checks.names = {}
        name = f"p4-checks-sample-{RUN}-0badc0de"
        launches: list[str] = []

        def command(program: str, words: list[str], **_: Any) -> Any:
            if words[:1] == ["run"]:
                run_command("/usr/bin/true", [], timeout=BOUND)
                launches.append(name)
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            if words[:2] == ["container", "inspect"]:
                return SimpleNamespace(returncode=1, stdout="", stderr=f"Error response from daemon: No such container: {name}\n")
            answer, text = engine(words)
            return SimpleNamespace(returncode=answer, stdout=text, stderr="")

        with (
            mock.patch.object(module, "run_command", command),
            mock.patch.object(proven_gate, "run_command", command),
            mock.patch.object(run_registry, "launch_name", return_value=name),
            run_save.stop_rule(),
        ):
            checks.one_off("sample", [], ["synthetic-command"], 1)
        (entry,) = run.registry.entries("container")
        self.assertEqual(([name], True), (launches, run.registry.cleared(entry)))

    @unittest.skipUnless(present("stack_groups"), SKIPPED)
    def test_the_groups_local_reader_keeps_a_label_beside_an_error_text_as_a_taken_name(self) -> None:
        groups = import_runner("stack_groups")
        run = self.minimal_run("stack_groups")
        launches: list[bool] = []

        def command(program: str, words: list[str], **_: Any) -> Any:
            if words[:2] == ["container", "inspect"]:
                return SimpleNamespace(returncode=0, stdout=json.dumps({run_registry.RUN_LABEL: RUN}) + "\n", stderr="synthetic incomplete inspect\n")
            if words[:1] == ["ps"]:
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            run_command("/usr/bin/true", [], timeout=BOUND)
            launches.append(True)
            return SimpleNamespace(returncode=125, stdout="", stderr="synthetic name refused\n")

        with (
            mock.patch.object(groups, "run_command", bare(command)),
            mock.patch.object(proven_gate, "run_command", command),
            run_save.stop_rule(),
        ):
            view = groups_view(run.registry)
            # Design M4: the name that does not read free launches nothing, and the record says that the launch was refused; a one-off that never ran
            # gives no reply and no exit code (tool-reply part B, item 6: it was ``(1, "", "")``, recorded as the exit code of a probe never launched).
            self.assertIsNone(groups.one_off(view, f"p2-groups-{RUN}-sample", ["synthetic-image"]))
        (entry,) = run.registry.entries("container")
        self.assertEqual(([], False, False), (launches, run.registry.sent(entry), run.registry.cleared(entry)))
        self.assertEqual([False], [item.passed for item in view.record.observations if item.case == groups.REFUSED_CASE])


class StreamsApart(unittest.TestCase):
    """Lead rule E6(3): the Docker adapter that a runner gives its name reads and its cleaner passes each command's error text through, so a label beside an
    error text stays a taken name and no proof."""

    @staticmethod
    def warned(program: str, words: list[str], **_: Any) -> Any:
        return SimpleNamespace(returncode=0, stdout="{}\n", stderr="synthetic warning\n")

    def test_each_environment_adapter_of_the_silver_and_gold_runners(self) -> None:
        for name, arguments in (("silver_hypotension", (5,)), ("silver_signals", (5,)), ("silver_cases", ()), ("gold_dimensions", ())):
            with self.subTest(runner=name):
                if not present(name):
                    self.skipTest(SKIPPED)
                module = import_runner(name)
                with mock.patch.object(module, "run_command", self.warned, create=True), mock.patch.object(proven_gate, "run_command", self.warned):
                    read = run_registry.replies_apart(module.environment_docker(*arguments))
                    self.assertEqual((0, "{}\n", "synthetic warning\n"), read(["container", "inspect", "synthetic"]))

    def test_each_teardown_adapter_of_the_silver_runners(self) -> None:
        for name in ("silver_hypotension", "silver_signals"):
            with self.subTest(runner=name):
                if not present(name):
                    self.skipTest(SKIPPED)
                module = import_runner(name)
                with mock.patch.object(module, "run_command", self.warned):
                    docker = module.teardown_docker()
                    self.assertEqual(
                        ((0, "{}\n", "synthetic warning\n"), (1, "")), (run_registry.replies_apart(docker)(["container", "inspect", "x"]), docker(["ps"], 1))
                    )


class RemoteStreamsApart(unittest.TestCase):
    """Lead rule E6(3) on the hosts: each remote Docker adapter of a cleaner gives standard error apart (``run_registry.TwoStreams``), so an inspect of the
    run's label beside an error text from the host is no proof and no absence: the cleaner reads it as no answer (``False``) and proves nothing."""

    LABELS = json.dumps({run_registry.RUN_LABEL: RUN}) + "\n"

    def setUp(self) -> None:
        self.minimal = run_minimal.MinimalRun(record_of("stack_groups"), Path(self.enterContext(tempfile.TemporaryDirectory(prefix="remote_"))), token=RUN)
        self.minimal.start()
        self.entry = self.minimal.registry.add("container", f"p2_{RUN}_remote")
        self.minimal.registry.sending(self.entry)

    def reply(self, words: list[str]) -> tuple[int, str, str]:
        """The host's reply to ``docker`` with ``words``: the inspect gives the run's label beside an error text, an exact-name listing exits 0 with no row."""
        if words[1:2] == ["inspect"]:
            return 0, self.LABELS, "synthetic host warning\n"
        if words[:1] == ["ps"] or words[1:2] == ["ls"]:
            return 0, "", ""
        return 1, "", ""

    def completed(self, words: list[str]) -> SimpleNamespace:
        code, out, err = self.reply(words)
        return SimpleNamespace(returncode=code, stdout=out, stderr=err)

    def assert_no_answer(self, cleaner: run_registry.Cleaner) -> None:
        self.assertEqual((False, False), (cleaner.labelled(self.entry), cleaner.prove(self.entry)))

    @unittest.skipUnless(present("stack_monitoring"), SKIPPED)
    def test_the_monitoring_cleaner(self) -> None:
        module = import_runner("stack_monitoring")
        target = SimpleNamespace(
            compose_directory="/nonexistent",
            env_files=[],
            project="synthetic",
            read=lambda args, **_: self.reply(args[1:])[:2],
            run=lambda args, **_: self.reply(args[1:])[:2],
            read_apart=lambda args, **_: self.reply(args[1:]),
        )
        self.assert_no_answer(module.Stack(target, self.minimal.record, RUN, self.minimal.registry).cleaner())

    @unittest.skipUnless(present("stack_groups"), SKIPPED)
    def test_the_groups_host_cleaner(self) -> None:
        module = import_runner("stack_groups")
        target = SimpleNamespace(streams=lambda args, **_: self.reply(args[1:]))
        self.assert_no_answer(module.host_cleaner(self.minimal.registry, lambda: SimpleNamespace(stack=SimpleNamespace(target=target))))

    @unittest.skipUnless(present("bronze_host"), SKIPPED)
    def test_the_bronze_host_cleaner(self) -> None:
        module = import_runner("bronze_host")
        stack = SimpleNamespace(registry=self.minimal.registry, docker_split=lambda *words, **_: self.reply(list(words)), capped=lambda seconds: seconds)
        self.assert_no_answer(module.HostCleaner(stack, None))

    @unittest.skipUnless(present("stack_kafka"), SKIPPED)
    def test_the_kafka_deployed_cleaner(self) -> None:
        module = import_runner("stack_kafka")
        stack = SimpleNamespace(target=SimpleNamespace(read_apart=lambda args, **_: self.reply(args[1:])))
        self.assert_no_answer(module.deployed_cleaner(stack, self.minimal.registry, RUN))

    @unittest.skipUnless(present("stream_host"), SKIPPED)
    def test_the_stream_host_cleaner(self) -> None:
        module = import_runner("stream_host")
        with mock.patch.object(module, "run_command", lambda program, args, **_: self.completed(args[2:])):
            self.assert_no_answer(module.host_cleaner(self.minimal.registry, None))


class ListingsApart(unittest.TestCase):
    """Lead item 3: a runner's own name read before a create, after a removal or for a marker's volume decides by the shared rule
    (``run_registry.name_free``) with standard error apart, so an exact-name listing that exits 0 with no row beside an error text is no answer, never a
    free or a gone name."""

    WARNING = "synthetic-warning\n"

    def setUp(self) -> None:
        self.minimal = run_minimal.MinimalRun(record_of("stack_groups"), Path(self.enterContext(tempfile.TemporaryDirectory(prefix="listings_"))), token=RUN)
        self.minimal.start()
        self.error = self.WARNING

    def reply(self, words: list[str]) -> tuple[int, str, str]:
        """``docker`` with ``words``: the inspect finds nothing, an exact-name listing exits 0 with no row beside ``self.error``."""
        if words[1:2] == ["inspect"] or words[:1] == ["inspect"]:
            return 1, "", "Error: No such object: synthetic\n"
        if words[:1] == ["ps"] or words[1:2] == ["ls"]:
            return 0, "", self.error
        return 1, "", ""

    def completed(self, words: list[str]) -> SimpleNamespace:
        code, out, err = self.reply(words)
        return SimpleNamespace(returncode=code, stdout=out, stderr=err)

    @unittest.skipUnless(present("stack_replay"), SKIPPED)
    def test_the_replay_claim_before_a_create(self) -> None:
        module = import_runner("stack_replay")
        stack = module.Stack.__new__(module.Stack)
        stack.registry, stack.containers, stack.shared, stack.one_offs, stack.project = self.minimal.registry, {}, [], 0, f"p2-{RUN}-0a0b0c0d"
        stack.compose_words = lambda *_files, **_flags: ["compose"]
        stack.docker = lambda *words, **_: self.completed(list(words))
        with self.assertRaises(module.Blocked):
            stack.one_off("--rm", "replay")
        self.error = ""
        # The project with a refused name stays refused (design M4); a project of its own launches once its reads are clean.
        with self.assertRaises(module.Blocked):
            stack.one_off("--rm", "replay")
        stack.project, stack.containers = f"p2-{RUN}-1a1b1c1d", {}
        stack.one_off("--rm", "replay")
        self.assertEqual([False, False, True], [self.minimal.registry.cleared(entry) for entry in self.minimal.registry.entries("container")])

    @unittest.skipUnless(present("stack_monitoring"), SKIPPED)
    def test_the_monitoring_name_read_of_its_throwaway_store(self) -> None:
        module = import_runner("stack_monitoring")
        target = SimpleNamespace(
            compose_directory="/nonexistent",
            env_files=[],
            project="synthetic",
            read=lambda args, **_: self.reply(args[1:])[:2],
            read_apart=lambda args, **_: self.reply(args[1:]),
        )
        stack = module.Stack(target, self.minimal.record, RUN, self.minimal.registry)
        self.assertEqual((False, False), (stack.name_free("container", f"p2m_{RUN}"), stack.name_free("volume", f"p2m_{RUN}")))
        self.error = ""
        self.assertEqual((True, True), (stack.name_free("container", f"p2m_{RUN}"), stack.name_free("volume", f"p2m_{RUN}")))

    @unittest.skipUnless(present("stack_dagster"), SKIPPED)
    def test_the_dagster_marker_volume(self) -> None:
        module = import_runner("stack_dagster")

        def combined(args: list[str], **_: Any) -> tuple[int, str]:
            code, out, err = self.reply(args[1:])
            return code, out + err

        registry = gate_record()
        stack = SimpleNamespace(
            target=SimpleNamespace(project="synthetic"), compose_apart=lambda *_, **__: (1, "", ""), run=combined, owned_registry=lambda: registry
        )
        with mock.patch.object(module, "run_command", bare(lambda program, words, **_: self.completed(words))):
            self.assertIsNone(module.Markers(stack).held("/inbox/synthetic"))
            self.error = ""
            self.assertIs(False, module.Markers(stack).held("/inbox/synthetic"))


class QuietSsh(unittest.TestCase):
    """Lead item 2: every SSH call of a remote reader runs with ``-o LogLevel=ERROR`` beside the project's host-key options, so SSH's host-key note or a
    banner never reaches standard error, and a real SSH error still does. The stand-in ``ssh`` writes the note unless it is given ``LogLevel=ERROR``."""

    def setUp(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="quiet_ssh_")))
        stand_in = folder / "bin" / "ssh"
        stand_in.parent.mkdir()
        stand_in.write_text(
            "#!/bin/sh\n"
            'case "$*" in *unreachable*) echo "ssh: connect to host unreachable port 22: Connection refused" >&2; exit 255;; esac\n'
            'case "$*" in *LogLevel=ERROR*) ;; *) echo "Warning: Permanently added \'synthetic-host\' (ED25519) to the list of known hosts." >&2;; esac\n'
            "echo synthetic-reply\n"
        )
        stand_in.chmod(0o700)
        self.enterContext(mock.patch.dict(os.environ, {"PATH": f"{stand_in.parent}:{os.environ['PATH']}"}))
        self.enterContext(mock.patch.object(host, "ROOT", folder))

    def readers(self, address: str) -> dict[str, Callable[[], tuple[int, str, str]]]:
        """Each remote reader that feeds a name read or a proof of an owner, reading one command on ``address``."""
        readers: dict[str, Callable[[], tuple[int, str, str]]] = {}
        if present("stack_monitoring"):
            remote = import_runner("stack_monitoring").Remote.__new__(import_runner("stack_monitoring").Remote)
            remote.machine = host_target.Machine(address, "synthetic")
            readers["stack_monitoring"] = lambda: remote.read_apart(["docker", "ps"])
        if present("stack_groups"):
            groups = import_runner("stack_groups").GroupRemote.__new__(import_runner("stack_groups").GroupRemote)
            groups.machine = host_target.Machine(address, "synthetic")
            readers["stack_groups"] = lambda: groups.streams(["docker", "ps"])
        if present("catalog_proof"):
            # The catalog proof's host, which the Bronze host batch also reads through (``docker_split``).
            catalog = import_runner("catalog_proof").Remote.__new__(import_runner("catalog_proof").Remote)
            catalog.run_id, catalog.address = "synthetic", address
            readers["catalog_proof"] = lambda: catalog.run(["docker", "ps"])
        if present("stack_kafka"):
            kafka = import_runner("stack_kafka").Remote.__new__(import_runner("stack_kafka").Remote)
            kafka.machine = host_target.Machine(address, "synthetic")
            kafka.errors = []
            readers["stack_kafka"] = lambda: kafka.read_apart(["docker", "ps"], timeout=BOUND)
        return readers

    def test_no_host_key_note_reaches_a_reader(self) -> None:
        for name, read in self.readers("synthetic-host").items():
            with self.subTest(runner=name):
                self.assertEqual((0, "synthetic-reply\n", ""), read())

    @staticmethod
    def once(read: Callable[[], tuple[int, str, str]], words: list[str]) -> tuple[int, str, str]:
        """``read`` as the shared rule's reader, whatever Docker words it is given."""
        del words
        return read()

    def test_a_real_ssh_error_still_reaches_a_reader_and_no_name_is_free(self) -> None:
        for name, read in self.readers("unreachable").items():
            with self.subTest(runner=name):
                code, _, err = read()
                self.assertEqual((255, True), (code, "Connection refused" in err))
                self.assertIsNone(run_registry.name_free(functools.partial(self.once, read), "container", f"p2_{RUN}_remote"))


class UnusedNames(unittest.TestCase):
    """Each one-off of the review's callers starts under a name that the engine does not hold: its inspect says so on standard error (Docker's missing-name
    diagnostic) and an exact-name listing exits 0 with no row and no error text (lead rule E6(1))."""

    def setUp(self) -> None:
        self.started: list[str] = []

    def minimal_run(self, slug: str) -> run_minimal.MinimalRun:
        run = run_minimal.MinimalRun(record_of(slug), Path(self.enterContext(tempfile.TemporaryDirectory(prefix=f"{slug}_"))), token=RUN)
        run.start()
        return run

    def docker(self, program: str, words: list[str], **_: Any) -> Any:
        if words[:2] == ["image", "inspect"] and "{{json .Config.Volumes}}" in words:
            return SimpleNamespace(returncode=0, stdout="null\n", stderr="")
        if words[1:2] == ["inspect"]:
            return SimpleNamespace(returncode=1, stdout="", stderr=f"Error response from daemon: No such {words[0]}: {words[-1]}\n")
        if words[:1] == ["ps"] or words[1:2] == ["ls"]:
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        run_command("/usr/bin/true", [], timeout=BOUND)
        self.started.append(words[0])
        return SimpleNamespace(returncode=0, stdout="12345\n", stderr="")

    def test_the_file_owner_one_off(self) -> None:
        fixture = test_local_secrets.Giving()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        with run_save.stop_rule():
            self.assertEqual(0, fixture.give(local_secrets.docker_run(self.docker, BOUND))[0])
        self.assertEqual(["run"], self.started)

    @unittest.skipUnless(present("stack_dagster"), SKIPPED)
    def test_the_dagster_socket_one_off(self) -> None:
        module = import_runner("stack_dagster")
        run = self.minimal_run("stack_dagster")
        stack = module.Stack.__new__(module.Stack)
        stack.registry, stack.sent, stack.outputs, stack.log = run.registry, {}, [], []

        def texts(program: str, words: Sequence[str], *, keep: object, timeout: float, **options: Any) -> Any:
            return bare(self.docker)(program, list(words), timeout=timeout, **options)

        with mock.patch.object(module, "run_texts", texts), run_save.stop_rule():
            self.assertEqual("12345", module.socket_group(stack, SimpleNamespace(project=f"dagster-{RUN}")))
        self.assertEqual(["run"], self.started)

    @unittest.skipUnless(present("stack_monitoring"), SKIPPED)
    def test_the_monitoring_detached_container(self) -> None:
        module = import_runner("stack_monitoring")
        run = self.minimal_run("stack_monitoring")

        def apart_reply(words: list[str], **_: Any) -> tuple[int, str, str]:
            done = self.docker(words[0], words[1:])
            return done.returncode, done.stdout, done.stderr

        def pair(words: list[str], **options: Any) -> tuple[int, str]:
            code, out, _ = apart_reply(words, **options)
            return code, out

        target = SimpleNamespace(compose_directory="/nonexistent", env_files=[], project="synthetic", run=pair, read=pair, read_apart=apart_reply)
        stack = module.Stack(target, run.record, RUN, run.registry)
        with run_save.stop_rule():
            self.assertEqual(0, stack.detached(f"p2m_{RUN}_review", "synthetic-image"))
        self.assertEqual(["run"], self.started)

    @unittest.skipUnless(present("record_load"), SKIPPED)
    def test_the_record_load_script(self) -> None:
        module = import_runner("record_load")
        run = self.minimal_run("record_load")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="record_load_")))
        host = module.SparkHost(folder, module.Resources(run))
        with mock.patch.object(module, "run_command", self.docker), run_save.stop_rule():
            self.assertEqual("12345\n", host.script("seed", "pass\n"))
        self.assertEqual(["run"], self.started)


def terminal(node: ast.AST) -> str:
    return node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else ""


def launches_of(node: ast.AST, entry: str) -> bool:
    """Whether ``node`` holds a ``launched_one_off`` of ``entry``: the shared one-off launch, which checks that the name is free and marks it at its
    admitted start."""
    return any(
        isinstance(call, ast.Call) and terminal(call.func) == "launched_one_off" and len(call.args) > 1 and ast.unparse(call.args[1]) == entry
        for call in ast.walk(node)
    )


def assigned(function: ast.AST) -> dict[str, list[ast.expr]]:
    """Each name of the function with the values given to it, a value given to a tuple of names counting for each of them."""
    values: dict[str, list[ast.expr]] = {}
    for node in ast.walk(function):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                for name in ast.walk(target):
                    if isinstance(name, ast.Name):
                        values.setdefault(name.id, []).append(node.value)
    return values


def recorded(value: ast.expr, entry: str, values: dict[str, list[ast.expr]], seen: frozenset[str] = frozenset()) -> bool:
    """Lead rule E6(4): whether every value that ``value`` can give comes only from a recorded start of ``entry`` (its ``launched_one_off``, or a part of its
    reply) or from a value that starts nothing (a constant, a parameter, the exit of a lost answer). Each branch of a conditional and each operand of an
    ``and``/``or`` counts, and a name counts by every value given to it in the function; any other call (a plain command, or a call that wraps the launch)
    can give an unrecorded command and fails."""
    while isinstance(value, ast.Subscript | ast.Attribute | ast.Starred):
        value = value.value
    if isinstance(value, ast.IfExp):
        return recorded(value.body, entry, values, seen) and recorded(value.orelse, entry, values, seen)
    if isinstance(value, ast.BoolOp):
        return all(recorded(part, entry, values, seen) for part in value.values)
    if isinstance(value, ast.Name):
        if value.id not in values or value.id in seen:
            return True
        return all(recorded(given, entry, values, seen | {value.id}) for given in values[value.id])
    if isinstance(value, ast.Call):
        return terminal(value.func) == "launched_one_off" and len(value.args) > 1 and ast.unparse(value.args[1]) == entry
    return not any(isinstance(node, ast.Call) for node in ast.walk(value))


def reaches_its_launch(value: ast.expr, entry: str, values: dict[str, list[ast.expr]], seen: frozenset[str] = frozenset()) -> bool:
    """Whether ``value``, or a value given to a name that it reads, holds a ``launched_one_off`` of ``entry``."""
    if launches_of(value, entry):
        return True
    names = {node.id for node in ast.walk(value) if isinstance(node, ast.Name) and node.id in values and node.id not in seen}
    return any(reaches_its_launch(given, entry, values, seen | names) for name in names for given in values[name])


def bound_to_its_launch(reply: ast.expr, entry: str, values: dict[str, list[ast.expr]]) -> bool:
    """Whether the reply that settles ``entry`` is the reply of its own launch: it comes only from recorded starts of ``entry`` (``recorded``) and at least
    one of them is there. A launch of another branch or of another entry does not count."""
    return recorded(reply, entry, values) and reaches_its_launch(reply, entry, values)


def unmarked_one_offs(source: str) -> list[int]:
    """The lines of each ``one_off_returned`` whose reply is not that of a ``launched_one_off`` of the same entry: a launch that never checked its name, or
    whose reply that a lost answer leaves pending carries no mark that the teardown's proof could use."""
    found: set[int] = set()
    for function in ast.walk(ast.parse(source)):
        if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        values = assigned(function)
        for call in ast.walk(function):
            if (
                isinstance(call, ast.Call)
                and terminal(call.func) == "one_off_returned"
                and len(call.args) > 1
                and not bound_to_its_launch(call.args[1], ast.unparse(call.args[0]), values)
            ):
                found.add(call.lineno)
    return sorted(found)


# The runners whose one-offs and Docker creates are settled by their own reply. ``secret_sinks`` is changed in another lane and is not here yet.
ONE_OFF_RUNNERS = (
    "bronze_clinical_lab",
    "bronze_decode",
    "catalog_proof",
    "gold_dimensions",
    "signal_profile",
    "silver_cases",
    "silver_hypotension",
    "silver_labels",
    "silver_patient_split",
    "silver_reconcile",
    "silver_signals",
    "snapshot_retention",
    "stack_groups",
    "record_load",
    "stack_dagster",
    "table_checks",
)


# The runners of ``one_off_sites`` whose one-off runs through the gate.
GATED_ONE_OFFS = ("snapshot_retention", "catalog_proof", "bronze_decode")


class OneOffMarks(AdmittedMarks):
    """Each one-off container and each Docker create that a runner settles by its own reply is marked once its process is admitted, so a reply that is lost
    after the create leaves an entry that the shared teardown step proves by its labels and removes (``run_minimal.remove_registered``)."""

    def through(self) -> Callable[..., tuple[int, str, str]]:
        """A runner's ``run`` of a whole command line, through the project's launcher."""

        def run(args: list[str], *_: Any, **__: Any) -> tuple[int, str, str]:
            result = run_command(args[0], args[1:], timeout=BOUND)
            return result.returncode, result.stdout, result.stderr

        return run

    def test_each_one_off_of_the_runners_is_marked_by_its_own_launch(self) -> None:
        for name in ONE_OFF_RUNNERS:
            with self.subTest(runner=name):
                if not present(name):
                    self.skipTest(SKIPPED)
                self.assertEqual([], unmarked_one_offs((ROOT / "tests" / "e2e" / f"{name}.py").read_text()))

    def test_a_mark_of_another_branch_or_entry_does_not_count_for_a_one_off(self) -> None:
        bound = """
def launch(entry, registry, docker):
    code = launched_one_off(registry, entry, docker, command)
    registry.one_off_returned(entry, code)

def lost(entry, registry, docker):
    try:
        code = launched_one_off(registry, entry, docker, command)
    except NO_ANSWER:
        code = LOST
    registry.one_off_returned(entry, code)

def inline(entry, registry, docker):
    registry.one_off_returned(entry, launched_one_off(registry, entry, docker, command)[0])
"""
        unbound = """
def branch(entry, registry, docker, works):
    if works:
        return launched_one_off(registry, entry, docker, command)
    code = command()
    registry.one_off_returned(entry, code)

def other(entry, spare, registry, docker):
    launched_one_off(registry, spare, docker, command)
    code = command()
    registry.one_off_returned(entry, code)

def unchecked(entry, registry):
    registry.one_off_returned(entry, dispatched(lambda: registry.sending(entry), command))

def conditional(registry, entry, docker, command, checked):
    code = launched_one_off(registry, entry, docker, command) if checked else command()
    registry.one_off_returned(entry, code)

def either(registry, entry, docker, command, checked):
    registry.one_off_returned(entry, checked and launched_one_off(registry, entry, docker, command) or command())

def wrapped(registry, entry, docker, command):
    code = settle(launched_one_off(registry, entry, docker, command), command())
    registry.one_off_returned(entry, code)

def previous(registry, entry, docker, command, allowed):
    code = launched_one_off(registry, entry, docker, command)
    registry.one_off_returned(entry, code if allowed else command())

def again(registry, entry, docker, command, retry):
    code = launched_one_off(registry, entry, docker, command)
    if retry:
        code = command()
    registry.one_off_returned(entry, code)
"""
        self.assertEqual([], unmarked_one_offs(bound))
        self.assertEqual([6, 11, 14, 18, 21, 25, 29, 35], unmarked_one_offs(unbound))

    def one_off_sites(self) -> dict[str, Site]:
        """The runners' own one-off functions, each of which sends one ``docker run`` (or ``volume create``) of a registered entry."""
        name = f"p2_{RUN}_one"

        def profile(registry: run_registry.Registry) -> list[run_registry.Entry]:
            import_runner("signal_profile").one_off(registry, f"p2_{RUN}", name, ["image"])
            return registry.entries()

        def on_stack(module: str) -> Site:
            def site(registry: run_registry.Registry) -> list[run_registry.Entry]:
                import_runner(module).one_off(SimpleNamespace(project=f"p2_{RUN}", run=self.through()), registry, name, ["image"])
                return registry.entries()

            return site

        def retention(registry: run_registry.Registry) -> list[run_registry.Entry]:
            module = import_runner("snapshot_retention")
            retained = module.Retention.__new__(module.Retention)
            retained.volume_runs, retained.registry = 0, registry
            retained.env = SimpleNamespace(project=f"p2_{RUN}", volume=f"p2_{RUN}_warehouse", image="image")
            retained.volume_command("true")
            return registry.entries()

        def workload(registry: run_registry.Registry) -> list[run_registry.Entry]:
            stack = SimpleNamespace(target=SimpleNamespace(via=("ssh", "synthetic"), project="synthetic"))
            import_runner("catalog_proof").workload_aws(stack, registry, "workload", "s3api", "list-buckets")
            return registry.entries()

        def decode(registry: run_registry.Registry) -> list[run_registry.Entry]:
            module = import_runner("bronze_decode")
            stack = module.Run.__new__(module.Run)
            stack.containers, stack.project, stack.registry = 0, f"p2_{RUN}", registry
            stack.container("image", [], ["-c", "pass"])
            return registry.entries()

        return {
            "signal_profile": profile,
            "silver_signals": on_stack("silver_signals"),
            "silver_hypotension": on_stack("silver_hypotension"),
            "gold_dimensions": on_stack("gold_dimensions"),
            "snapshot_retention": retention,
            "catalog_proof": workload,
            "bronze_decode": decode,
        }

    def test_each_one_off_function_is_marked_only_at_its_admitted_launch(self) -> None:
        for name, site in self.one_off_sites().items():
            with self.subTest(site=name):
                if not present(name.split()[0]):
                    self.skipTest(SKIPPED)
                self.check_site(site, gated=name in GATED_ONE_OFFS)


class NoPendingWithoutStart(unittest.TestCase):
    """A ledger or journal entry that says a launch is pending is written only for a process that started: a setup that fails before its process starts
    leaves none."""

    def test_a_slot_one_off_whose_mark_fails_leaves_no_pending_launch(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="slot_mark_")))
        journal = run_registry.Journal(folder, slot_teardown.JOURNAL_STEPS)
        slots = slot_teardown.SlotLaunches("1" * 32, lambda: journal)

        def mark() -> admitted_launch.Undo:
            raise IsADirectoryError("synthetic Compose file that cannot be read")

        with run_save.stop_rule(), self.assertRaises(IsADirectoryError):
            admitted_launch.dispatched(lambda: slots.sending(mark), lambda: run_command("/usr/bin/true", [], timeout=BOUND))
        self.assertTrue(slots.proved(), "a pending one-off was left with no process started")

    @unittest.skipUnless(present("stack_dagster"), SKIPPED)
    def test_a_dagster_command_whose_program_cannot_start_leaves_no_pending_change(self) -> None:
        module = import_runner("stack_dagster")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="dagster_pending_")))
        stack = module.Stack(module.Local(folder, folder, f"dagster-{RUN}", gate_record()), record_of("stack_dagster"), [])
        stack.registry = run_registry.Registry(folder, RUN)
        entry = stack.registry.add("container", f"dagster-{RUN}-probe")
        self.own_project(stack)
        with mock.patch.object(process, "resolve", side_effect=FileNotFoundError("synthetic program")), run_save.stop_rule():
            # Design M4: the one-off's name never read free, so nothing is sent or listed.
            self.assertEqual(1, stack.one_off("run of the probe", entry, ["alpine:3.20", "true"], BOUND).returncode)
            with self.assertRaises(FileNotFoundError):
                stack.compose_change("start of the local stack", "up", "synthetic", timeout=BOUND)
        self.assertEqual((False, []), (stack.registry.cleared(entry), stack.open_changes()))

    @unittest.skipUnless(present("stack_dagster"), SKIPPED)
    def test_a_dagster_schedule_start_whose_ssh_cannot_start_leaves_no_pending_change(self) -> None:
        module = import_runner("stack_dagster")
        remote = module.Remote.__new__(module.Remote)
        remote.machine = host_target.Machine("192.0.2.1", "synthetic")
        remote.project = ""
        remote.compose_directory = remote.secrets_directory = "/nonexistent"
        host = module.Stack(remote, record_of("stack_dagster"), [])
        host.port = 3000
        with (
            mock.patch.object(process, "resolve", side_effect=FileNotFoundError("the synthetic SSH program is missing")),
            mock.patch.object(host_target, "ssh_arguments", return_value=[]),
            run_save.stop_rule(),
            self.assertRaises(FileNotFoundError),
        ):
            module.start_schedule(host)
        self.assertEqual(([], False), (host.open_changes(), host.unconfirmed_start))

    def own_project(self, stack: Any) -> None:
        """Register the stack's own project in the run record of its gate, as the one launch path does before an ``up`` (``admitted_launch.launch_up``)."""
        project = f"dagster-{RUN}"
        for service in ("postgres", "synthetic"):
            stack.target.gate.registry.add("container", run_registry.generated_container(project, service), f"{run_registry.COMPOSE_LABEL}={project}")

    def dagster_up(self, program: str, error: type[BaseException] | None) -> tuple[list[str], list[str]]:
        """A Dagster ``up`` of the local stack whose Docker is ``program``, its names read free (the one launch path stood in): whether it was sent, and the
        changes left pending or unconfirmed."""
        module = import_runner("stack_dagster")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="dagster_up_")))
        stack = module.Stack(module.Local(folder, folder, f"dagster-{RUN}", gate_record()), record_of("stack_dagster"), [])
        stack.registry = run_registry.Registry(folder, RUN)
        self.own_project(stack)
        sent: list[str] = []

        def launch_up(*arguments: Any) -> Any:
            sent.append("sent")
            return arguments[-1]()

        with (
            mock.patch.object(admitted_launch, "launch_up", launch_up),
            mock.patch.object(process, "resolve", lambda *_: program),
            run_save.stop_rule(),
            self.assertRaises(error) if error is not None else contextlib.nullcontext(),
        ):
            stack.up("start of the local stack", ("postgres",))
        return sent, stack.open_changes()

    @unittest.skipUnless(present("stack_dagster"), SKIPPED)
    def test_a_dagster_up_lists_its_change_only_as_its_process_starts(self) -> None:
        # The listing of a change is the start hook's (lead answer Q2 a); the names of the up are the one launch path's.
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="dagster_docker_")))
        failing = folder / "docker"
        # The gate's own listings of the project before the ``up`` show nothing; the ``up`` itself fails.
        failing.write_text('#!/bin/sh\ncase "$*" in *"ps --all"* | *"network ls"*) exit 0 ;; esac\nexit 1\n')
        failing.chmod(0o700)
        self.assertEqual((["sent"], ["start of the local stack"]), self.dagster_up(str(failing), None))
        self.assertEqual((["sent"], []), self.dagster_up("/nonexistent/docker", FileNotFoundError))
