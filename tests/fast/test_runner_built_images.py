"""Each runner that builds an image tag registers it, never removes it, and the run's own record says so: owner decision B (Dec 15 2026, round 9).

Every image build is one counted launch of the one launch path (``admitted_launch.launch``): the tag, unique to its run, reads free before it, the free mark
and the launch line are on disk before the build is sent, and the outcome line is written when it ends, unless a process of the launch, or its group, may
still run (``admitted_launch.counted``). The run's registry file (``registry.jsonl``) names the tag. No runner, teardown step or cleaner command removes or
untags an image tag, on a pass, a failure, a deadline or a stop: a tag stays until the operator runs the explicit prune command
(``test_image_tag_prune``). A build that is lost leaves its tag, which the run does not settle, so the cleanup reads clean over it; a build whose process
may still run keeps the cleanup inconclusive. Docker is a stand-in (``Engine``): no image is built and no Docker runs, but the programs of a launch are real
ones through the project's launcher, so that the launch counts them and the survivors are real process groups.

The runners are Git-ignored, so each case skips a runner that is not here.

Kept from rounds 1 to 8, each as a test below: a stop that arrives as the launcher reports a survivor (C1), a command that raises its own error over the
launcher's, or handles it, with the survivor in another cause or in none (C2), a read whose process survived its kill is no answer (C3), a stop signal that
leaves no state attached to the thread (D3), and a refused build that records the refusal alone.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import io
import json
import os
import signal
import subprocess
import tempfile
import threading
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast
from unittest import mock

from scripts import cleanup_engine, process
from scripts.process import ProcessGroupSurvived, TimeoutExpired
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import admitted_launch, image_tag, proven_gate, run_minimal, run_registry
from tests.fast.dagster_state_support import launches_bytes
from tests.fast.gate_stand_in import bare, with_images
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import one_short_write
from tests.slow.test_runner_dagster_local import REFUSED_BUILD

RUN = "0a1b2c3d"
LABEL = f"{run_registry.RUN_LABEL}={RUN}"
IMAGE = f"surgical-risk-test:{RUN}"
SPARK_BUILDERS = ("bronze_clinical_lab", "catalog_proof", "bronze_decode")
BUILDERS = (*SPARK_BUILDERS, "stack_dagster")
SKIPPED = "the runners are Git-ignored and not in this checkout"
TRUE, SLEEP, SHELL = "/usr/bin/true", "/bin/sleep", "/bin/sh"
LEFT_RUNNING = "sleep 30 >/dev/null 2>&1 & exit 0"
# The Docker step gate's daemon option, with the endpoint of the run record: a Docker read of a launch names its daemon (rule G1).
DAEMON = ("--host", run_registry.CONTEXT.endpoint())
OTHER_KINDS = ("container", "network", "volume", "folder")


def path_of(name: str) -> Path:
    return ROOT / "tests" / "e2e" / f"{name}.py"


class Survivors:
    """Real programs that outlive the launcher's kill. ``outliving`` replaces the kill (``scripts.cleanup_engine.Started.stop``): it keeps the program, which
    really runs on, and ends as the launcher does when a process outlived SIGKILL (``ProcessGroupSurvived``), or as a stop that cut the kill short. The test
    kills the programs when it ends."""

    def __init__(self, test: unittest.TestCase) -> None:
        self.groups: list[Any] = []
        test.addCleanup(self.reap)
        # A program named ``docker`` that runs on: the launcher starts it as it starts the engine's client, so it is a plain Docker read (``PLAIN_READS``).
        folder = Path(test.enterContext(tempfile.TemporaryDirectory(prefix="docker_stand_in_")))
        self.docker = folder / "docker"
        self.docker.write_text("#!/bin/sh\nexec /bin/sleep 30\n")
        self.docker.chmod(0o755)

    @contextlib.contextmanager
    def outliving(self, how: Callable[[], BaseException]) -> Iterator[None]:
        def stop(started: Any, error: BaseException | None) -> None:
            self.groups.append(started.child)
            raise how()

        with mock.patch.object(cleanup_engine.Started, "stop", stop):
            yield

    def reap(self) -> None:
        for program in self.groups:
            program.kill()
            program.wait(timeout=30)


def survivor() -> BaseException:
    return ProcessGroupSurvived("a process of the group was still running after SIGKILL")


class Ends:
    """What a command of a launch can end with, each through the project's launcher, so that a program really runs inside the launch (a launch that started no
    program that can create anything is ``unstarted``, and settled)."""

    def __init__(self, survivors: Survivors) -> None:
        self.survivors = survivors
        self.unconfirmed: dict[str, Callable[[], int]] = {
            "a survivor after the command's own exit": self.survivor_after_exit,
            "a survivor in place of a timeout": self.survivor_in_place_of_timeout,
            "a stop that cut the kill short": self.stop_cut_the_kill_short,
            "the command's own error over a survivor, with another cause": self.own_error_over_survivor,
            "a survivor that the command handled and answered over": self.handled_survivor,
        }
        # The ends of a build that the run itself saw: its own exit, a deadline, a stop and a client that a signal ended.
        self.settled: dict[str, Callable[[], int]] = {
            "exit 0": self.exits(0),
            "exit 1": self.exits(1),
            "past its deadline": self.past_its_deadline,
            "a stop": self.stopped,
            "a client that a signal ended": self.exits(-15),
        }

    @staticmethod
    def exits(code: int) -> Callable[[], int]:
        def end() -> int:
            process.run_command(TRUE, [], timeout=30)
            return code

        return end

    @staticmethod
    def past_its_deadline() -> int:
        """A timeout that the launcher ended and confirmed: the program is gone."""
        return process.run_command(SLEEP, ["30"], timeout=0.2).returncode

    @staticmethod
    def stopped() -> int:
        """A stop that arrives while the command runs and ends it, with the launcher's kill confirmed."""
        process.run_command(TRUE, [], timeout=30)
        raise KeyboardInterrupt

    def survivor_after_exit(self) -> int:
        with self.survivors.outliving(survivor):
            return process.run_command(SHELL, ["-c", LEFT_RUNNING], timeout=30).returncode

    def survivor_in_place_of_timeout(self) -> int:
        with self.survivors.outliving(survivor):
            return process.run_command(SLEEP, ["30"], timeout=0.2).returncode

    def stop_cut_the_kill_short(self) -> int:
        with self.survivors.outliving(KeyboardInterrupt):
            return process.run_command(SLEEP, ["30"], timeout=0.2).returncode

    def own_error_over_survivor(self) -> int:
        """C2: the command raises its own error while it handles the launcher's, and names another cause."""
        try:
            return self.survivor_after_exit()
        except ProcessGroupSurvived:
            raise RuntimeError("the command failed") from ValueError("another cause")

    def handled_survivor(self) -> int:
        """The command catches the launcher's error and answers with an exit code of its own: no exception leaves it."""
        try:
            return self.survivor_after_exit()
        except ProcessGroupSurvived:
            return 1


STOPPED = (TimeoutExpired, KeyboardInterrupt, RuntimeError, ProcessGroupSurvived)
# The first words of every Docker command that removes or untags an image: the run sends none of them.
REMOVING = (["image", "rm"], ["rmi"], ["image", "prune"], ["system", "prune"], ["image", "remove"])


class Engine:
    """A stand-in for the Docker of this computer, for image tags and the names of nothing else: each tag with its labels. ``commands`` holds every command
    that it was sent, ``removals`` the names that a command to remove or untag an image named (the run sends none), and ``surviving_reads`` of the first reads
    of a tag's labels start a program that outlives the launcher's kill."""

    def __init__(self, survivors: Survivors | None = None) -> None:
        self.tags: dict[str, dict[str, str]] = {}
        self.commands: list[list[str]] = []
        self.removals: list[str] = []
        self.survivors = survivors
        self.surviving_reads = 0
        # The number of reads of a tag's labels that answer before the next of the ``surviving_reads`` starts its program.
        self.answers_first = 0
        # The registry whose ledger holds every command (failure mode 25), and the commands that ran outside a counted launch of it, or after its seal.
        self.registry: run_registry.Registry | None = None
        self.uncounted: list[list[str]] = []

    def build(self, words: list[str]) -> None:
        """What a build command leaves: its tag, with the labels that it names."""
        labels = dict(words[index + 1].split("=", 1) for index, word in enumerate(words) if word == "--label")
        self.tags[words[words.index("--tag") + 1]] = labels

    def reader(self) -> run_registry.TwoStreams:
        return run_registry.TwoStreams(self.apart)

    def apart(self, words: list[str]) -> tuple[int, str, str]:
        """One command of the launch path or of the shared cleaner, with standard error apart."""
        self.commands.append(words)
        if self.registry is not None and not (self.registry.sealed() or admitted_launch.ledgered()):
            self.uncounted.append(words)
        if any(words[: len(prefix)] == prefix for prefix in REMOVING):
            self.removals.append(words[-1])
            self.tags.pop(words[-1], None)
            return 0, f"Untagged: {words[-1]}\n", ""
        if words[:2] == ["image", "inspect"]:
            return self.inspect(words[-1])
        if words[:2] == ["image", "ls"]:
            return 0, "".join(f"{name}\n" for name in self.listed(words)), ""
        if words[1:2] == ["inspect"]:
            return 1, "", f"Error response from daemon: No such object: {words[-1]}\n"
        return 0, "", ""

    def inspect(self, name: str) -> tuple[int, str, str]:
        if self.surviving_reads and self.answers_first:
            self.answers_first -= 1
        elif self.surviving_reads:
            self.surviving_reads -= 1
            if self.survivors is None:
                raise AssertionError("a surviving read needs the survivors of its test")
            with self.survivors.outliving(survivor):
                process.run_command(str(self.survivors.docker), [*DAEMON, "image", "inspect", name], timeout=0.2)
        if name not in self.tags:
            return 1, "", f"Error response from daemon: No such image: {name}\n"
        return 0, json.dumps(self.tags[name] or None) + "\n", ""

    def listed(self, words: list[str]) -> list[str]:
        names = list(self.tags)
        if "--filter" in words:
            wanted = words[words.index("--filter") + 1]
            if wanted.startswith("reference="):
                names = [name for name in names if name == wanted.removeprefix("reference=")]
            elif wanted.startswith("label="):
                key, _, value = wanted.removeprefix("label=").partition("=")
                names = [name for name in names if self.tags[name].get(key) == value]
        return names

    def sent_about_images(self, after: int = 0) -> list[list[str]]:
        """The commands from number ``after`` on that are about an image: an ``image`` subcommand or ``rmi``."""
        return [words for words in self.commands[after:] if words[:1] in (["image"], ["rmi"])]


class Teardown(run_minimal.Teardown):
    """The removal steps of a teardown with no journal: each runs, and its result is kept by name."""

    # The shared removal step gives the run the registry for its report of what stays.
    run = cast(Any, SimpleNamespace(take=lambda *_: None))

    def __init__(self) -> None:  # No run and no journal: only ``remove`` is used.
        self.journal_failed = False
        self.steps: dict[str, bool] = {}

    def remove(self, step: str, action: Callable[[], object]) -> bool:
        # As ``Teardown.take`` does: a step that raises did not hold, and the next step runs.
        try:
            self.steps[step] = action() is True
        except Exception:
            self.steps[step] = False
        return self.steps[step]


def records(ran: list[int]) -> Callable[..., int]:
    """A command that notes that it ran and exits 0."""

    def run(*_: object) -> int:
        ran.append(1)
        return 0

    return run


def finish(end: int | BaseException | Callable[[], int]) -> int:
    """What a stand-in command ends with: an exit code, an exception that it raises, or the end of a real program of the launcher."""
    if isinstance(end, BaseException):
        raise end
    return end if isinstance(end, int) else end()


class WithEngine(unittest.TestCase):
    """A test with a registry, a stand-in engine, real survivors and the ends of a command."""

    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="built_images_")))
        self.registry = run_registry.Registry(self.folder, RUN)
        self.survivors = Survivors(self)
        self.ends = Ends(self.survivors)
        self.engine = Engine(self.survivors)
        self.engine.registry = self.registry
        self.addCleanup(lambda: self.assertEqual([], self.engine.uncounted, "a Docker command ran outside a counted launch of the run"))

    def sweep(self, kinds: tuple[str, ...] = OTHER_KINDS, engine: Engine | None = None) -> run_registry.Cleaner:
        """The removal steps of the run's teardown over the registry, through the shared cleaner: the kinds that a run removes (an image tag is none)."""
        cleaner = run_registry.Cleaner(self.registry, (engine or self.engine).reader())
        run_minimal.remove_registered(Teardown(), cleaner, kinds)
        return cleaner

    def tear_down(self, kinds: tuple[str, ...] = OTHER_KINDS) -> bool:
        """One teardown and the read-back: whether the cleanup reads clean."""
        return self.sweep(kinds).read_back()

    def reader_over_a_survivor(self) -> Callable[[list[str]], tuple[int, str, str]]:
        """A reader of the engine whose every call also starts a Docker read that outlives the launcher's kill, handled as a command may: the read answers."""

        def read(words: list[str]) -> tuple[int, str, str]:
            with self.survivors.outliving(survivor), contextlib.suppress(ProcessGroupSurvived):
                process.run_command(str(self.survivors.docker), [*DAEMON, "image", "inspect", "left-running"], timeout=0.2)
            return self.engine.apart(words)

        return read

    def outcomes(self) -> list[tuple[str, int | str]]:
        """The ledger as the file holds it: each ``launch`` and ``outcome`` line, in order."""
        lines = run_registry.read_lines(self.registry.path)
        return [(line["event"], line.get("state", line["launch"])) for line in lines if line["event"] in {"launch", "outcome"}]

    def assert_kept(self, name: str = IMAGE, *, in_engine: bool = True) -> None:
        """The run sent no command that removes or untags an image, the tag is as the build left it and the registry file names it."""
        self.assertEqual([], self.engine.removals, "a command removed or untagged an image tag")
        self.assertEqual(in_engine, name in self.engine.tags)
        loaded = run_registry.Registry.load(self.registry.path)
        self.assertIn(name, [entry.name for entry in loaded.entries("image")], "the kept registry file does not list the tag")


class Ledger(WithEngine):
    """The build and the cleanup through the launch ledger, with no runner: one image entry launched by ``admitted_launch.launch``."""

    def build(self, end: int | BaseException | Callable[[], int], *, leaves: bool = True, image: str = IMAGE) -> run_registry.Entry:
        """One build of ``image`` through the one launch path: the tag is left when ``leaves``, and the command ends as ``end`` says. A stop that ends it is
        raised, as a runner's own handler sees it."""
        entry = self.registry.add("image", image)

        def send() -> int:
            if leaves:
                self.engine.build(["build", "--label", LABEL, "--tag", image])
            return finish(end)

        with contextlib.suppress(*STOPPED):
            admitted_launch.launch(self.registry, self.engine.apart, [entry], send)
        return entry

    def test_each_end_of_a_build_keeps_its_tag_and_the_cleanup_reads_clean(self) -> None:
        for case, end in self.ends.settled.items():
            for leaves in (True, False):
                with self.subTest(case, tag_left=leaves):
                    self.setUp()
                    self.build(end, leaves=leaves)
                    self.assertTrue(self.tear_down(), "the cleanup is inconclusive over a tag that the run keeps by design")
                    self.assert_kept(in_engine=leaves)
                    self.assertEqual([], self.registry.unresolved())
                    self.assertEqual([], self.registry.unsettled_launches())

    def test_the_cleanup_sends_no_command_about_an_image_tag(self) -> None:
        """No removal, no retry and no verification listing: the teardown and the read-back send nothing that names an image."""
        for case, end in self.ends.settled.items():
            with self.subTest(case):
                self.setUp()
                self.build(end)
                sent = len(self.engine.commands)
                self.assertTrue(self.tear_down())
                self.assertEqual([], self.engine.sent_about_images(sent))

    def test_the_cleaner_refuses_to_remove_an_image_entry_and_sends_nothing(self) -> None:
        entry = self.build(self.ends.exits(0))
        sent = len(self.engine.commands)
        cleaner = run_registry.Cleaner(self.registry, self.engine.reader())
        with self.assertRaises(ValueError):
            cleaner.remove(entry)
        self.assertEqual([], self.engine.commands[sent:])
        self.assert_kept()

    def test_the_shared_teardown_step_refuses_the_image_kind(self) -> None:
        self.build(self.ends.exits(0))
        with self.assertRaises(ValueError):
            self.sweep(("image",))
        self.assert_kept()

    def test_an_image_tag_is_never_removed_by_the_label_path_either(self) -> None:
        """A tag that the run proved only by its labels (no free mark, the path of the runners that are not on the ledger) is kept as well."""
        legacy = self.registry.add("image", IMAGE + "-legacy")
        self.registry.created(legacy)
        self.engine.tags[IMAGE + "-legacy"] = {run_registry.RUN_LABEL: RUN}
        with self.assertRaises(ValueError):
            run_registry.Cleaner(self.registry, self.engine.reader()).remove(legacy)
        self.assertTrue(self.tear_down())
        self.assert_kept(IMAGE + "-legacy")

    def test_a_lost_reply_of_a_cleanup_command_changes_nothing_for_the_tags(self) -> None:
        for end in (-15, TimeoutExpired(["docker"], 1)):
            with self.subTest(end=repr(end)):
                self.setUp()
                self.build(self.ends.exits(0))

                def lost(_words: list[str], *_: float, end: int | BaseException = end) -> tuple[int, str, str]:
                    if isinstance(end, BaseException):
                        raise end
                    return end, "", ""

                with contextlib.suppress(TimeoutExpired):
                    run_registry.Cleaner(self.registry, run_registry.TwoStreams(lost)).read(["container", "inspect", "x"])
                self.tear_down()
                self.assert_kept()

    def test_a_name_that_is_taken_is_never_launched_or_removed(self) -> None:
        """An unlabelled tag, or one of another run, of the exact name: the launch is refused, the tag is not the run's, and nothing removes it."""
        for labels in ({}, {run_registry.RUN_LABEL: "another-run"}):
            with self.subTest(labels=labels):
                self.setUp()
                self.engine.tags[IMAGE] = labels
                entry = self.registry.add("image", IMAGE)
                sent: list[int] = []
                with self.assertRaises(admitted_launch.NameTaken):
                    admitted_launch.launch(self.registry, self.engine.apart, [entry], records(sent))
                self.assertEqual([], sent)
                self.assertTrue(self.tear_down())
                self.assertEqual([], self.engine.removals)
                self.assertEqual({IMAGE: labels}, self.engine.tags)

    def test_a_build_that_may_still_run_keeps_the_tag_and_the_cleanup_inconclusive(self) -> None:
        """B1, C1 and C2 of rounds 1 to 3, now from the processes of the launch and not from an exception: whatever the command raised, handled or answered, a
        process that may still run leaves its launch with no outcome line, so the cleanup is inconclusive. The tag is kept in any case."""
        for case, end in self.ends.unconfirmed.items():
            for leaves in (True, False):
                with self.subTest(case, tag_left=leaves):
                    self.setUp()
                    entry = self.build(end, leaves=leaves)
                    self.assertTrue(self.registry.awaiting(entry), "the launch was settled though a process of it may still run")
                    self.assertEqual([entry], self.registry.unresolved())
                    self.assertFalse(self.tear_down())
                    self.assertEqual([], self.engine.removals)
                    self.assertEqual(leaves, IMAGE in self.engine.tags)

    def test_a_stop_as_the_launch_ends_leaves_its_outcome_unwritten(self) -> None:
        """C1: a stop delivered at the first step after the command ended. The outcome line is the one thing the ledger needs to write, and a stop before it
        leaves the launch pending, as a crash would."""
        entry = self.registry.add("image", IMAGE)
        with mock.patch.object(self.registry, "launch_ended", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            admitted_launch.launch(self.registry, self.engine.apart, [entry], lambda: self.ends.exits(0)())
        self.assertTrue(self.registry.awaiting(entry))
        self.assertFalse(self.tear_down())
        self.assertEqual([], self.engine.removals)

    def test_a_start_that_failed_after_the_fork_is_a_lost_launch_that_the_run_keeps_by_design(self) -> None:
        """D2: an error after a possible launch, here the start of the program raising once the child exists, is not a start that never ran. The launch is
        lost, and its tag, if any, stays: the cleanup reads clean."""
        start = vars(admitted_launch.BASE)["_execute_child"]

        @functools.wraps(start)
        def fails_after_the_fork(child: Any, *args: Any, **kwargs: Any) -> None:
            start(child, *args, **kwargs)
            raise OSError("the parent failed after the fork")

        entry = self.registry.add("image", IMAGE)
        with (
            mock.patch.object(admitted_launch.BASE, "_execute_child", fails_after_the_fork),
            contextlib.suppress(OSError),
        ):
            admitted_launch.launch(self.registry, self.engine.apart, [entry], lambda: process.run_command(SLEEP, ["30"], timeout=30).returncode)
        self.assertEqual([("launch", 1), ("outcome", run_registry.LOST)], self.outcomes())
        self.assertTrue(self.tear_down())
        self.assertEqual([], self.engine.removals)

    def test_an_error_after_a_survivor_does_not_clear_it(self) -> None:
        """D2: the program of the launch outlives the launcher's kill, and an error of the command's own follows (a broken pipe of its streams). Nothing that
        follows clears the process that may still run."""
        entry = self.registry.add("image", IMAGE)

        def send() -> int:
            with self.survivors.outliving(survivor):
                try:
                    process.run_command(SLEEP, ["30"], timeout=0.2)
                except ProcessGroupSurvived:
                    raise BrokenPipeError("the stream of the build broke") from None
            return 1

        with contextlib.suppress(OSError):
            admitted_launch.launch(self.registry, self.engine.apart, [entry], send)
        self.assertTrue(self.registry.awaiting(entry))
        self.assertFalse(self.tear_down())

    def test_a_start_that_failed_after_the_fork_whose_child_outlives_the_kill_stays_pending(self) -> None:
        """D2: the start of the launch's program raises once the child exists, and the launcher's stop of that child is no confirmed one either."""
        start = vars(admitted_launch.BASE)["_execute_child"]

        @functools.wraps(start)
        def fails_after_the_fork(child: Any, *args: Any, **kwargs: Any) -> None:
            start(child, *args, **kwargs)
            raise OSError("the parent failed after the fork")

        entry = self.registry.add("image", IMAGE)
        with (
            mock.patch.object(admitted_launch.BASE, "_execute_child", fails_after_the_fork),
            # The stop of the child that the failed start left does not end it, as when a process outlives SIGKILL.
            mock.patch.object(admitted_launch, "stop_child", lambda child: self.survivors.groups.append(child)),
            contextlib.suppress(OSError),
        ):
            admitted_launch.launch(self.registry, self.engine.apart, [entry], lambda: process.run_command(SLEEP, ["30"], timeout=30).returncode)
        self.assertTrue(self.registry.awaiting(entry))
        self.assertFalse(self.tear_down())
        self.assertEqual([], self.engine.removals)

    def test_a_stop_signal_leaves_no_state_attached_to_the_thread(self) -> None:
        """D3: SIGTERM arrives while the build's program runs. The ledger holds the build, the hook is back in place and no launch is open in this thread: a
        later build is its own launch."""
        arrived: list[int] = []

        def stopped(number: int, _frame: Any) -> None:
            arrived.append(number)
            raise KeyboardInterrupt

        previous = signal.signal(signal.SIGTERM, stopped)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        native = vars(admitted_launch.BASE)["_execute_child"]
        waits = subprocess.Popen.communicate

        def signalled(child: subprocess.Popen[Any], *arguments: Any, **options: Any) -> Any:
            # The signal's clock starts at the launcher's wait for the program: a slow write of the ledger before the start takes none of its time.
            timer = threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGTERM))
            self.addCleanup(timer.cancel)
            timer.start()
            return waits(child, *arguments, **options)

        def end() -> int:
            with mock.patch.object(subprocess.Popen, "communicate", signalled):
                return process.run_command(SLEEP, ["30"], timeout=30).returncode

        entry = self.build(end)
        self.assertEqual([signal.SIGTERM], arrived, "the build ended without the stop signal")
        self.assertEqual([("launch", 1), ("outcome", run_registry.LOST)], self.outcomes())
        self.assertEqual([], admitted_launch.own_launches())
        self.assertEqual([], admitted_launch.OPEN)
        self.assertIs(native, vars(admitted_launch.BASE)["_execute_child"])
        second = self.registry.add("image", f"{IMAGE}-second")
        admitted_launch.launch(self.registry, self.engine.apart, [second], self.ends.exits(0))
        self.assertEqual(("outcome", run_registry.RETURNED), self.outcomes()[-1])
        self.assertTrue(self.tear_down())
        self.assertEqual({IMAGE}, set(self.engine.tags))
        self.assertEqual([], self.engine.removals)
        self.assertFalse(self.registry.awaiting(entry))

    def test_a_stop_signal_that_cuts_the_kill_short_keeps_the_launch_pending(self) -> None:
        """D3: SIGTERM arrives in the launcher's kill of the build's group. Nothing confirms the group gone, and the ledger says so."""
        previous = signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
        self.addCleanup(signal.signal, signal.SIGTERM, previous)

        def end() -> int:
            def stop(started: Any, error: BaseException | None) -> None:
                self.survivors.groups.append(started.child)
                os.kill(os.getpid(), signal.SIGTERM)
                raise AssertionError("the signal's handler raises before this")

            with mock.patch.object(cleanup_engine.Started, "stop", stop):
                return process.run_command(SLEEP, ["30"], timeout=0.2).returncode

        entry = self.build(end)
        self.assertTrue(self.registry.awaiting(entry))
        self.assertFalse(self.tear_down())
        self.assertEqual([], self.engine.removals)
        self.assertEqual([], admitted_launch.own_launches())

    def test_each_command_of_the_cleaner_is_classified_from_its_real_reply(self) -> None:
        """Round 6, rule 1: a read and a removal of the cleanup, each one launch of the ledger, end ``lost`` for a reply that a signal ended and ``returned``
        for any other exit status, whatever the number."""
        for code, state in (
            (-15, run_registry.LOST),
            (-9, run_registry.LOST),
            (0, run_registry.RETURNED),
            (1, run_registry.RETURNED),
            (255, run_registry.RETURNED),
        ):
            for command in ("read", "stop", "removal"):
                with self.subTest(exit_code=code, command=command):
                    self.setUp()
                    cleaner = run_registry.Cleaner(self.registry, run_registry.TwoStreams(lambda _words, *_, code=code: (code, "", "")))
                    words = {"read": ["container", "inspect", "x"], "stop": ["container", "stop", "x"], "removal": ["volume", "rm", "x"]}[command]
                    (cleaner.read if command == "read" else cleaner.docker)(words)
                    self.assertEqual([("launch", 1), ("outcome", state)], self.outcomes())

    def test_a_read_of_the_sealed_read_back_whose_process_may_still_run_is_no_clean_answer(self) -> None:
        """Round 6, finding 5 and rule 3: the read-back runs on a sealed registry, which holds no ledger line. A read whose client outlives its kill and
        answers cleanly was held by nothing, and the read-back said clean. The run's in-memory record holds it."""
        box = self.registry.add("container", f"surgical-risk-test-{RUN}-box")
        admitted_launch.launch(self.registry, self.engine.apart, [box], self.ends.exits(0))
        self.build(self.ends.exits(0))
        self.assertTrue(self.sweep().read_back())
        self.registry.seal()
        cleaner = run_registry.Cleaner(self.registry, run_registry.TwoStreams(self.reader_over_a_survivor()))
        self.assertFalse(cleaner.read_back(), "the read-back is clean though a read of it may still run")
        self.assertTrue(admitted_launch.may_run(self.registry))

    def test_a_free_name_read_whose_process_survived_sends_nothing_and_leaves_a_pending_launch(self) -> None:
        """Finding 3 of round 4: the read that shows the tag free is a Docker process of the run. One that outlives its kill left no launch behind, and the
        cleanup read clean while it ran."""
        entry = self.registry.add("image", IMAGE)
        self.engine.surviving_reads = 1
        sent: list[int] = []
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch(self.registry, self.engine.apart, [entry], records(sent))
        self.assertEqual([], sent)
        self.assertTrue(self.registry.awaiting(entry))
        self.assertNotEqual([], self.registry.unsettled_launches())
        self.assertFalse(self.tear_down())
        self.assertEqual([], self.engine.removals)

    def test_a_free_name_read_that_answered_and_left_a_process_running_sends_nothing(self) -> None:
        """A read whose process may still run is no answer, though it printed one: the build is withheld and its launch stays pending."""
        entry = self.registry.add("image", IMAGE)
        sent: list[int] = []
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch(self.registry, self.reader_over_a_survivor(), [entry], records(sent))
        self.assertEqual([], sent)
        self.assertTrue(self.registry.awaiting(entry))
        self.assertFalse(self.tear_down())

    def test_a_free_mark_that_the_disk_cuts_leaves_the_launch_that_sent_nothing_settled_in_memory(self) -> None:
        entry = self.registry.add("image", IMAGE)
        sent: list[str] = []

        def build() -> int:
            sent.append("build")
            return 0

        with one_short_write(lambda written: written.startswith(b'{"event": "free"')) as cut, self.assertRaises(run_registry.RegistryWriteError):
            admitted_launch.launch(self.registry, self.engine.apart, [entry], build)
        self.assertEqual(1, len(cut))
        self.assertEqual([], sent)
        self.assertFalse(self.registry.awaiting(entry), "nothing was sent, so no command of the launch can run")
        self.assertEqual([], self.registry.unsettled_launches())
        self.assertFalse(self.registry.whole(), "the cut line is in the file, so the registry is not whole")

    def test_an_exit_code_below_zero_is_a_lost_reply_also_as_a_bare_number(self) -> None:
        """Finding 2 of round 4: a build client that a signal ended answers -15. A bare number was no reply that ``lost_reply`` looked at. The launch is lost,
        and the tag, if any, is kept by design, so no read of it settles anything."""
        entry = self.registry.add("image", IMAGE)
        self.assertEqual(-15, admitted_launch.launch(self.registry, self.engine.apart, [entry], lambda: -15))
        self.assertEqual([("launch", 1), ("outcome", run_registry.LOST)], self.outcomes())
        self.assertEqual([], self.registry.unsettled_launches())
        for reply in (0, 1, 255, True):
            with self.subTest(reply=reply):
                self.assertFalse(admitted_launch.lost_reply(reply))
        self.assertTrue(admitted_launch.lost_reply(-9))
        self.assertTrue(admitted_launch.lost_reply(255, 255))

    def test_the_exit_code_of_a_proof_or_of_a_reply_in_front_of_a_tuple_says_that_the_answer_was_lost(self) -> None:
        """The catalog runner's start and recreate answer with the gate's proof (``proven_gate.Engine``), whose exit code is its ``code``: a client that a
        signal ended was recorded as returned."""
        for make in (lambda code: SimpleNamespace(code=code), lambda code: SimpleNamespace(returncode=code), lambda code: code):
            for wrap in (lambda reply: reply, lambda reply: (reply, "text")):
                with self.subTest(form=type(wrap(make(0))).__name__):
                    ends = [admitted_launch.lost_reply(wrap(make(code)), 255) for code in (-15, 255, 0, 1)]
                    self.assertEqual([True, True, False, False], ends)


class SharedBuild(WithEngine):
    """``image_tag.built_image`` itself, on a registry with no runner."""

    def built(self, end: int | BaseException | Callable[[], int], *, leaves: bool = True) -> int | None:
        def run(_entry: run_registry.Entry) -> int:
            if leaves:
                self.engine.build(["build", "--label", LABEL, "--tag", IMAGE])
            return finish(end)

        return image_tag.built_image(self.registry, IMAGE, run, self.engine.apart)

    def test_the_build_is_one_counted_launch_of_the_ledger(self) -> None:
        self.assertEqual(0, self.built(self.ends.exits(0)))
        [entry] = self.registry.entries("image")
        self.assertTrue(self.registry.owns(entry))
        self.assertEqual([("launch", 1), ("outcome", run_registry.RETURNED)], self.outcomes())

    def test_the_exit_code_of_the_build_is_returned_and_a_stop_is_raised(self) -> None:
        self.assertEqual(7, self.built(self.ends.exits(7)))
        self.setUp()
        with self.assertRaises(KeyboardInterrupt):
            self.built(self.ends.stopped)
        self.assertEqual([("launch", 1), ("outcome", run_registry.LOST)], self.outcomes())

    def test_each_end_keeps_the_tag_and_leaves_the_cleanup_clean(self) -> None:
        cases: dict[str, tuple[bool, int | BaseException | Callable[[], int]]] = {
            "exit 0": (True, 0),
            "exit 1 with the tag left": (True, 1),
            "exit 1 with no tag": (False, 1),
            "past its deadline with the tag left": (True, self.ends.past_its_deadline),
            "past its deadline with no tag": (False, self.ends.past_its_deadline),
            "a stop with the tag left": (True, self.ends.stopped),
        }
        for case, (leaves, end) in cases.items():
            with self.subTest(case):
                self.setUp()
                with contextlib.suppress(*STOPPED):
                    self.built(end, leaves=leaves)
                self.assertTrue(self.tear_down())
                self.assert_kept(in_engine=leaves)

    def test_a_name_that_is_taken_builds_nothing_and_answers_a_failure(self) -> None:
        self.engine.tags[IMAGE] = {}
        built: list[int] = []
        code = image_tag.built_image(self.registry, IMAGE, records(built), self.engine.apart)
        self.assertIsNone(code, "a build that was never sent answers no exit code")
        self.assertEqual([], built)
        self.assertEqual([("launch", 1), ("outcome", run_registry.UNSTARTED)], self.outcomes(), "the free check is part of the launch, which sent nothing")
        self.tear_down()
        self.assertEqual([], self.engine.removals)

    def test_a_read_of_the_free_name_that_does_not_answer_builds_nothing(self) -> None:
        def timed_out(_words: list[str]) -> tuple[int, str, str]:
            raise TimeoutExpired(["docker"], 1)

        answers: dict[str, Callable[[list[str]], tuple[int, str, str]]] = {
            "a read past its deadline": timed_out,
            "a read that fails and prints nothing": lambda _words: (1, "", ""),
            "a read that fails with the daemon's error": lambda _words: (1, "", "daemon\n"),
        }
        for case, unanswered in answers.items():
            with self.subTest(case):
                self.setUp()
                built: list[int] = []
                code = image_tag.built_image(self.registry, IMAGE, records(built), unanswered)
                self.assertIsNone(code, "a build that was never sent answers no exit code")
                self.assertEqual([], built)

    def test_a_build_whose_process_may_still_run_keeps_the_tag(self) -> None:
        for case, end in self.ends.unconfirmed.items():
            with self.subTest(case):
                self.setUp()
                with contextlib.suppress(*STOPPED):
                    self.built(end)
                [entry] = self.registry.entries("image")
                self.assertEqual([entry], self.registry.unresolved())
                self.assertFalse(self.tear_down())
                self.assertEqual([], self.engine.removals)

    def test_a_build_client_that_a_signal_ended_is_lost_and_its_tag_is_kept(self) -> None:
        """Finding 2 of round 4: SIGTERM ends the client with -15, which the shared build passed on as a bare number, so the ledger wrote ``returned``."""
        for leaves in (True, False):
            with self.subTest(tag_left=leaves):
                self.setUp()
                self.assertEqual(-15, self.built(-15, leaves=leaves))
                self.assertEqual([("launch", 1), ("outcome", run_registry.LOST)], self.outcomes())
                self.assertTrue(self.tear_down())
                self.assert_kept(in_engine=leaves)


def spark_image(name: str) -> str:
    return f"surgical-risk-spark:{name}-{RUN}"


class BuildStandIn:
    """The gate's launcher (``proven_gate.run_command``) of a runner whose one command is the build: it leaves the outcome's tag and ends as the outcome
    says. ``record`` is the run's own record with the runner's gated checks."""

    def __init__(
        self, engine: Engine, leaves: bool, end: int | BaseException | Callable[[], int], registry: run_registry.Registry, gated: dict[str, tuple[str, ...]]
    ) -> None:
        self.engine, self.leaves, self.end = engine, leaves, end
        self.builds: list[list[str]] = []
        self.record = run_minimal.MinimalRecord(feature="fast test", slug="built_images", rerun="none", sources=(Path(__file__),), gated=gated)
        self.record.bind(registry)

    def answer(self, words: list[str]) -> int:
        if words[:1] != ["build"]:
            raise AssertionError(f"only the build runs here: {words[:2]}")
        self.builds.append(words)
        if self.leaves:
            self.engine.build(words)
        return finish(self.end)

    def command(self, program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
        if program != "docker":
            raise AssertionError(f"only the build runs here: {program}")
        return SimpleNamespace(returncode=self.answer(list(arguments)), stdout="", stderr="")


class SparkBuilds(WithEngine):
    """The three Spark runners' builds, each followed by the run's own removal steps (``REMOVAL_ORDER``) and its read-back."""

    def runner(self, name: str) -> ModuleType:
        if not path_of(name).is_file():
            self.skipTest(SKIPPED)
        return import_runner(name)

    def build(self, module: Any, name: str, stack: BuildStandIn) -> bool:
        """The runner's own build of its image, on ``stack``, and whether its check of the build held. The decoder builds as the first step of its start, which
        ends here after that check."""
        with (
            mock.patch.object(run_registry, "local_reader", lambda _timeout: self.engine.apart),
            mock.patch.object(proven_gate, "run_command", stack.command),
        ):
            if name != "bronze_decode":
                return bool(module.image_built(self.registry, spark_image(name), stack.record))
            held: list[bool] = []
            check = stack.record.proved

            def proved(*arguments: Any, **options: Any) -> bool:
                held.append(check(*arguments, **options))
                return False

            run = module.Run.__new__(module.Run)
            run.registry, run.image, run.suffix = self.registry, spark_image(name), RUN
            run.record = stack.record
            with mock.patch.object(stack.record, "proved", proved):
                self.assertEqual((None, None, None), run.start_services())
            return held == [True]

    def stand_in(self, module: Any, leaves: bool, end: int | BaseException | Callable[[], int]) -> BuildStandIn:
        return BuildStandIn(self.engine, leaves, end, self.registry, module.GATED_CHECKS)

    def build_and_tear_down(self, module: ModuleType, name: str, leaves: bool, end: int | BaseException | Callable[[], int]) -> tuple[bool, BuildStandIn]:
        """Build with the runner's own build function, then run its removal steps and read back; the end of the build is caught as the run's own end is."""
        stack = self.stand_in(module, leaves, end)
        with contextlib.suppress(*STOPPED):
            self.build(module, name, stack)
        sent = len(self.engine.commands)
        cleaner = run_registry.Cleaner(self.registry, self.engine.reader())
        run_minimal.remove_registered(Teardown(), cleaner, module.REMOVAL_ORDER)
        held = cleaner.read_back()
        self.assertEqual([], self.engine.sent_about_images(sent), "the teardown sent a command about an image")
        return held, stack

    def test_the_removal_order_of_each_runner_names_no_image_kind(self) -> None:
        for name in SPARK_BUILDERS:
            with self.subTest(runner=name):
                self.assertNotIn("image", self.runner(name).REMOVAL_ORDER)

    def test_the_tag_is_kept_after_every_end_of_the_build(self) -> None:
        for name in SPARK_BUILDERS:
            module = self.runner(name)
            for case, end in self.ends.settled.items():
                for leaves in (True, False):
                    with self.subTest(runner=name, outcome=case, tag_left=leaves):
                        self.setUp()
                        held, stack = self.build_and_tear_down(module, name, leaves, end)
                        self.assertEqual(1, len(stack.builds))
                        self.assertIn(LABEL, stack.builds[0], "the build names the run label, which the operator's prune command checks")
                        self.assert_kept(spark_image(name), in_engine=leaves)
                        self.assertTrue(held, "the cleanup is inconclusive over a tag that the run keeps by design")

    def test_a_build_that_may_still_run_leaves_the_cleanup_inconclusive(self) -> None:
        for name in SPARK_BUILDERS:
            module = self.runner(name)
            for case, end in self.ends.unconfirmed.items():
                with self.subTest(runner=name, outcome=case):
                    self.setUp()
                    held, _ = self.build_and_tear_down(module, name, True, end)
                    [entry] = self.registry.entries("image")
                    self.assertEqual([entry], self.registry.unresolved())
                    self.assertEqual([], self.engine.removals)
                    self.assertFalse(held, "the cleanup read back clean while the build may still run")

    def test_a_tag_that_was_there_before_the_build_is_never_removed(self) -> None:
        """A tag of the run's exact name that the engine holds, with or without the run's label, is not the run's: the build is refused and the tag is kept."""
        for name in SPARK_BUILDERS:
            module = self.runner(name)
            for labels in ({}, {run_registry.RUN_LABEL: RUN}):
                with self.subTest(runner=name, labels=labels):
                    self.setUp()
                    self.engine.tags[spark_image(name)] = labels
                    _, stack = self.build_and_tear_down(module, name, False, 1)
                    self.assertEqual([], stack.builds, "a build was sent under a name that was not free")
                    self.assertEqual([], self.engine.removals)
                    self.assertEqual({spark_image(name): labels}, self.engine.tags)

    def test_a_tag_that_was_there_before_the_build_is_a_refused_launch_in_the_record(self) -> None:
        """Finding 4 of round 4: the refusal is the documented flag of a launch that sent nothing, not an ordinary exit 1 of a build."""
        for name in SPARK_BUILDERS:
            module = self.runner(name)
            with self.subTest(runner=name):
                self.setUp()
                self.engine.tags[spark_image(name)] = {}
                _, stack = self.build_and_tear_down(module, name, False, 1)
                observations: list[Any] = stack.record.observations
                refused = [item for item in observations if item.values.get("flags", {}).get(admitted_launch.REFUSED) is True]
                self.assertEqual(1, len(refused), "the record does not say that the build was refused and not launched")
                self.assertFalse(refused[0].passed)
                self.assertEqual("setup", refused[0].step)

    def test_a_refused_build_records_the_refusal_alone(self) -> None:
        """Round 6, finding 4: an occupied tag refuses the build and no build is sent, yet the runner's own check of the build went on to record "exit code 1"
        beside the refusal flag. The refusal is the one observation, as Bronze Decode records it, and a build that was sent keeps its exit code."""
        for name in SPARK_BUILDERS:
            module = self.runner(name)
            with self.subTest(runner=name, case="refused"):
                self.setUp()
                self.engine.tags[spark_image(name)] = {}
                stack = self.stand_in(module, False, 1)
                self.assertFalse(self.build(module, name, stack))
                self.assertEqual([], stack.builds)
                observed: list[Any] = stack.record.observations
                self.assertEqual(1, len(observed), "the refusal is not the one observation of the refused build")
                self.assertEqual({admitted_launch.REFUSED: True}, observed[0].values.get("flags"))
                self.assertNotIn("exit codes", observed[0].values, "a build exit code is recorded beside the refusal, though no build was sent")
            for end, held in ((1, False), (0, True)):
                with self.subTest(runner=name, case=f"a build that was sent and exited {end}"):
                    self.setUp()
                    stack = self.stand_in(module, True, end)
                    self.assertIs(held, self.build(module, name, stack))
                    sent: list[Any] = stack.record.observations
                    self.assertEqual({"exit code": end}, sent[0].values.get("exit codes"))

    def runner_sources(self, name: str) -> tuple[Path, ...]:
        """The source list that the runner gives its record (``sources=`` of its ``MinimalRecord``), evaluated in the runner's module."""
        module = self.runner(name)
        tree = ast.parse(path_of(name).read_text())
        [call] = [node for node in ast.walk(tree) if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "MinimalRecord"]
        [sources] = [keyword.value for keyword in call.keywords if keyword.arg == "sources"]
        found: tuple[Path, ...] = eval(compile(ast.Expression(sources), name, "eval"), vars(module))  # noqa: S307 - the runner's own source list
        return found

    def test_the_refusal_of_a_build_is_in_the_form_of_the_runners_own_record(self) -> None:
        """Round 8, finding 7: a name check that gave no answer prevented the build, and the save showed a generic form failure instead of the refusal,
        because the runner's source list lacked the texts of the refusal (``image_tag``). Each text of the refusal that the shared build records is a text of
        the sources that the record of each Spark runner takes."""
        for name in SPARK_BUILDERS:
            with self.subTest(runner=name):
                self.setUp()
                record = run_minimal.MinimalRecord(feature="fast test", slug="built_images", rerun="none", sources=(Path(__file__),))
                self.engine.tags[spark_image(name)] = {}
                self.assertIsNone(image_tag.built_image(self.registry, spark_image(name), lambda _entry: 0, self.engine.apart, record))
                observations: list[Any] = record.observations
                [refusal] = observations
                literals = run_minimal.literals_of((*run_minimal.SHARED_SOURCES, *self.runner_sources(name)))
                texts = [refusal.case, refusal.step, refusal.expected, *refusal.values["flags"]]
                self.assertEqual([], [text for text in texts if text not in literals], "a text of the refusal is no text of the runner's sources")

    def test_the_refusal_flag_of_the_shared_build_is_the_one_of_the_launch_path(self) -> None:
        self.assertEqual(admitted_launch.REFUSED, image_tag.REFUSED_FLAG)

    def test_the_tag_of_each_runner_is_unique_to_its_run(self) -> None:
        """The tags of two runs of one runner never meet: each holds the run's token."""
        for name in ("bronze_clinical_lab", "bronze_decode"):
            module = self.runner(name)
            with self.subTest(runner=name):
                self.assertIn("0a1b2c3d", module.image_of("0a1b2c3d"))
                self.assertNotEqual(module.image_of("0a1b2c3d"), module.image_of("4e5f6a7b"))


class DagsterBuilds(WithEngine):
    """The Dagster runner's two builds, the image and the tampered copy, through ``image_cases`` and the run's own removal steps."""

    def setUp(self) -> None:
        super().setUp()
        if not path_of("stack_dagster").is_file():
            self.skipTest(SKIPPED)
        self.module: Any = import_runner("stack_dagster")
        self.names = self.module.local_run(self.registry)

    def stack(self) -> Any:
        target = self.module.Local(self.folder / "compose", self.folder / "secrets", self.names.project, self.registry)
        record = run_minimal.MinimalRecord(feature="fast test", slug="stack_dagster", rerun="none", sources=(Path(self.module.__file__),))
        stack = self.module.Stack(target, record, [])
        stack.registry = self.registry
        return stack

    def run_cases(self, tampered_end: int | BaseException | Callable[[], int], *, leaves: bool = True, sweeps: int = 1, printed: str = "") -> tuple[Any, bool]:
        """``image_cases`` with the image's build passing and the tampered build printing ``printed`` and ending as ``tampered_end``, each leaving its tag, then
        the removal steps of a local run (``sweeps`` times) and the read-back."""
        versions = self.module.IMAGE_VERSIONS

        def command(program: str, arguments: list[str], **_: Any) -> Any:
            words = list(arguments)
            if words[:1] == ["build"]:
                tampered = words[words.index("--tag") + 1] == self.names.tampered
                if leaves or not tampered:
                    self.engine.build(words)
                return SimpleNamespace(returncode=finish(tampered_end if tampered else self.ends.exits(0)), stdout=printed if tampered else "", stderr="")
            if words[:1] == ["run"]:
                process.run_command(TRUE, [], timeout=30)
                return SimpleNamespace(returncode=0, stdout=f"{versions}\n", stderr="")
            code, out, err = self.engine.apart(words)
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        stack = self.stack()
        patches: tuple[Any, ...] = (
            mock.patch.object(self.module, "run_bytes", launches_bytes(bare(with_images(command)))),
            mock.patch.object(self.module, "build_contexts", lambda _root: []),
        )
        with contextlib.ExitStack() as stacked:
            for patch in patches:
                stacked.enter_context(patch)
            with contextlib.suppress(*STOPPED):
                self.module.image_cases(stack, self.names, self.folder, tamper=True)
            cleaner = self.module.local_cleaner(None, self.registry)
            for _ in range(sweeps):
                run_minimal.remove_registered(Teardown(), cleaner, self.module.REMOVAL_ORDER)
            return stack, cleaner.read_back()

    def test_the_removal_order_names_no_image_kind(self) -> None:
        self.assertNotIn("image", self.module.REMOVAL_ORDER)

    def test_the_two_tags_are_unique_to_the_run_and_to_each_other(self) -> None:
        other = self.module.local_run(self.registry)
        self.assertIn(RUN, self.names.image)
        self.assertIn(RUN, self.names.tampered)
        self.assertNotEqual(self.names.image, self.names.tampered)
        self.assertNotEqual(self.names.image, other.image, "two launches of the run share a tag")

    def test_both_tags_are_kept_after_a_tampered_build_that_succeeds(self) -> None:
        stack, clean = self.run_cases(0)
        self.assertEqual({self.names.image, self.names.tampered}, set(self.engine.tags))
        self.assertEqual([], self.engine.removals)
        self.assertTrue(clean)
        self.assertFalse(next(item.passed for item in stack.record.observations if item.case == "image build with a changed hash"))
        listed = [entry.name for entry in run_registry.Registry.load(self.registry.path).entries("image")]
        self.assertEqual([self.names.image, self.names.tampered], listed)

    def test_both_tags_are_kept_after_every_end_of_the_tampered_build(self) -> None:
        for case, end in self.ends.settled.items():
            with self.subTest(case):
                self.setUp()
                _, clean = self.run_cases(end)
                self.assertEqual([], self.engine.removals)
                self.assertIn(self.names.image, self.engine.tags)
                self.assertIn(self.names.tampered, self.engine.tags)
                self.assertTrue(clean, "the cleanup is inconclusive over tags that the run keeps by design")

    def test_a_tampered_build_that_left_no_tag_past_its_deadline_reads_clean(self) -> None:
        _, clean = self.run_cases(self.ends.past_its_deadline, leaves=False)
        self.assertTrue(clean)
        self.assertEqual([], self.engine.removals)

    def test_a_tampered_build_that_may_still_run_keeps_its_tag_in_every_sweep(self) -> None:
        for case, end in self.ends.unconfirmed.items():
            with self.subTest(case):
                self.setUp()
                _, clean = self.run_cases(end, sweeps=2)
                self.assertEqual([self.names.tampered], [entry.name for entry in self.registry.unresolved()])
                self.assertEqual([], self.engine.removals)
                self.assertIn(self.names.tampered, self.engine.tags)
                self.assertFalse(clean)

    def test_a_taken_image_tag_sends_no_build_and_the_record_holds_the_refusal_alone(self) -> None:
        """Round 11, finding 4: no build was sent, yet the runner's check of the build recorded "build exit code: 1" beside the refusal."""
        self.engine.tags[self.names.image] = {}
        stack, _ = self.run_cases(0)
        self.assertEqual([], [words for words in self.engine.commands if words[:1] == ["build"]])
        self.assertEqual({self.names.image: {}}, self.engine.tags)
        observed: list[Any] = stack.record.observations
        self.assertEqual([(self.module.REFUSED_CASE, {"flags": {admitted_launch.REFUSED: True}})], [(item.case, item.values) for item in observed])

    def test_a_taken_tag_of_the_tampered_copy_records_the_refusal_alone_for_that_build(self) -> None:
        self.engine.tags[self.names.tampered] = {}
        stack, _ = self.run_cases(0)
        self.assertEqual({}, self.engine.tags[self.names.tampered])
        observed: list[Any] = stack.record.observations
        self.assertEqual(["image build", self.module.REFUSED_CASE], [item.case for item in observed])
        self.assertNotIn("tampered build exit code", repr([item.values for item in observed]))

    def fault_check(self, stack: Any) -> bool:
        [found] = [item for item in stack.record.observations if item.case == "image build with a changed hash"]
        passed: bool = found.passed
        return passed

    def test_the_fault_check_passes_on_pips_refusal_from_a_build_that_exited_by_itself(self) -> None:
        for code in (1, 17):
            with self.subTest(exit_code=code):
                self.setUp()
                stack, clean = self.run_cases(self.ends.exits(code), leaves=False, printed=REFUSED_BUILD)
                self.assertTrue(self.fault_check(stack))
                self.assertTrue(clean)

    def test_the_fault_check_fails_when_the_build_clients_reply_is_lost(self) -> None:
        """Round 10, finding 1: pip printed its refusal and a signal then ended the client. The launch is lost, the tag is kept and the cleanup is clean, so
        nothing but the check itself can fail the run."""
        for code in (-15, -9, -1):
            with self.subTest(exit_code=code):
                self.setUp()
                stack, clean = self.run_cases(self.ends.exits(code), leaves=False, printed=REFUSED_BUILD)
                self.assertIn(("outcome", run_registry.LOST), self.outcomes(), "the tampered build is a lost launch")
                self.assertTrue(clean)
                self.assertFalse(self.fault_check(stack), "a lost build client counted as pip's refusal")

    def test_the_fault_check_fails_when_a_process_of_the_build_may_still_run(self) -> None:
        """The launch has no outcome line, so the build gave no answer, whatever exit code the command made of it."""
        stack, clean = self.run_cases(self.ends.handled_survivor, leaves=False, printed=REFUSED_BUILD)
        self.assertFalse(clean)
        self.assertFalse(self.fault_check(stack), "a build that may still run counted as pip's refusal")


class SnapshotRetentionBuild(unittest.TestCase):
    """Round 10, finding 6: the snapshot retention run whose build is refused saves its own record: the refusal, and that its image tag entry is kept."""

    def saved(self, read: Callable[[list[str]], tuple[int, str, str]]) -> tuple[int, dict[str, Any], list[list[str]]]:
        """``main`` of the runner, with the Docker reader of the build's free check as ``read``, no service and no real command: the exit code, the saved
        record and the builds that were sent."""
        if not path_of("snapshot_retention").is_file():
            self.skipTest(SKIPPED)
        module: Any = import_runner("snapshot_retention")
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="retention_build_")))
        sent: list[list[str]] = []

        def command(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            if arguments[:1] == ["build"]:
                sent.append([program, *arguments])
            return SimpleNamespace(returncode=1, stdout="", stderr="")

        def prepare(run: run_minimal.MinimalRun) -> Any:
            stack = SimpleNamespace(record=run.record)
            return SimpleNamespace(stack=stack, image=module.rs.image_of(run.registry.run))

        patches: tuple[Any, ...] = (
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(module.proof, "preflight", lambda *_: True),
            mock.patch.object(run_minimal, "new_names", lambda *_: True),
            mock.patch.object(module.rs, "prepare", prepare),
            mock.patch.object(module.rs, "remove_run_project", lambda *_: None),
            mock.patch.object(module.rs, "read_back", lambda _run: True),
            mock.patch.object(run_registry, "local_reader", lambda _timeout: read),
            mock.patch.object(proven_gate, "run_command", command),
            mock.patch("scripts.process.subprocess.Popen", side_effect=AssertionError("a command reached the real launcher")),
        )
        with contextlib.ExitStack() as stacked, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for patch in patches:
                stacked.enter_context(patch)
            code: int = module.main()
        (folder,) = (root / "runs").iterdir()
        return code, json.loads((folder / "record.json").read_text()), sent

    def test_a_build_that_is_refused_keeps_the_refusal_and_the_retention_observations_in_the_saved_record(self) -> None:
        def times_out(words: list[str]) -> tuple[int, str, str]:
            raise TimeoutExpired(["docker", *words], 1)

        def listing_fails(words: list[str]) -> tuple[int, str, str]:
            return 1, "", "unexpected EOF\n"

        def taken(words: list[str]) -> tuple[int, str, str]:
            return 0, "null\n", ""

        for case, read in (("the read times out", times_out), ("the exact-name listing fails", listing_fails), ("the tag is taken", taken)):
            with self.subTest(case):
                code, record, sent = self.saved(read)
                self.assertEqual([], sent, "a build was sent under a name that was not read free")
                self.assertEqual((1, "fail"), (code, record["outcome"]))
                cases = [item["case"] for item in record["observations"]]
                self.assertNotIn(run_minimal.FORM_CASE, cases, "the record was withheld")
                self.assertNotIn(run_minimal.STEPS_CASE, cases, "the refusal was handled as an exit code")
                self.assertIn(image_tag.REFUSED_CASE, cases, "the saved record lost the refusal")
                self.assertIn(run_minimal.IMAGE_TAGS_KEPT_BY_DESIGN, cases, "the saved record lost the retention observation of the image tag")
                self.assertIn('"refused, not launched": true', json.dumps(record))
                self.assertEqual(0, cases.count("image build"), "a build check was recorded beside the refusal, though no build was sent")


def image_registrations(source: str) -> list[int]:
    """The lines of each call ``<x>.add("image", ...)``: an image tag registered by hand."""
    return [
        node.lineno
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "add"
        and node.args[:1]
        and isinstance(node.args[0], ast.Constant)
        and node.args[0].value == "image"
    ]


def removal_orders(source: str) -> dict[str, tuple[str, ...]]:
    """The module-level tuples of kinds whose name ends in ``REMOVAL_ORDER``, as each runner gives them to ``run_minimal.remove_registered``."""
    found: dict[str, tuple[str, ...]] = {}
    for node in ast.parse(source).body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Tuple):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id.endswith("REMOVAL_ORDER"):
                    found[target.id] = tuple(str(item.value) for item in node.value.elts if isinstance(item, ast.Constant))
    return found


class Sources(unittest.TestCase):
    def test_the_rule_finds_a_registration_by_hand(self) -> None:
        self.assertEqual([2], image_registrations('x = 1\nentry = registry.add("image", image)\n'))
        self.assertEqual([], image_registrations('entry = registry.add("container", name, label)\n'))

    def test_the_rule_finds_an_image_kind_in_a_removal_order(self) -> None:
        self.assertEqual({"REMOVAL_ORDER": ("container", "image")}, removal_orders('REMOVAL_ORDER = ("container", "image")\nOTHER = ("image",)\n'))
        self.assertEqual({"HOST_REMOVAL_ORDER": ("object",)}, removal_orders('HOST_REMOVAL_ORDER = ("object",)\n'))

    def test_no_runner_names_the_image_kind_in_its_removal_order(self) -> None:
        paths = sorted((ROOT / "tests" / "e2e").glob("*.py"))
        if not paths:
            self.skipTest(SKIPPED)
        found = {f"{path.stem}.{name}": order for path in paths for name, order in removal_orders(path.read_text()).items() if "image" in order}
        self.assertEqual({}, found, "a runner removes its image tags: a run removes none, the operator's prune command does")

    def test_each_spark_runner_builds_its_tag_only_through_the_shared_build(self) -> None:
        for name in SPARK_BUILDERS:
            if not path_of(name).is_file():
                self.skipTest(SKIPPED)
            with self.subTest(runner=name):
                source = path_of(name).read_text()
                self.assertEqual([], image_registrations(source))
                self.assertIn("image_tag.proven_image", source)
                self.assertNotIn("registry.created(image", source)

    def test_the_dagster_runner_registers_each_tag_for_its_one_launch_path_build(self) -> None:
        if not path_of("stack_dagster").is_file():
            self.skipTest(SKIPPED)
        source = path_of("stack_dagster").read_text()
        self.assertEqual(2, len(image_registrations(source)))
        self.assertEqual(2, source.count("stack.build("))


if __name__ == "__main__":
    unittest.main()
