"""A Spark one-off of each Silver and Gold runner, and of the platform's catalog proof and retention runners, that starts one is pending in the teardown journal
from before it is sent until its outcome is proved, and no container of the run holds the one Spark slot after a run that says so.

The runners are Git-ignored, so each case that needs them skips when they are not on this machine. ``main`` runs through the offline drives of each runner's
own tests (the catalog proof and the retention runner through ``Drives.platform``, their local mode with the cases stood in by one-offs of their own launch
path), with Docker stood in by an engine that holds the slot's container as a real engine does. The stop is a real SIGTERM to this process, sent after the
stop controller admitted the one-off's process, as a stop of a running launch is. The cases of the ledger itself run the real launch path
(``tests.e2e.spark_launch.launch_in_slot``) on a stand-in Docker.

Failure modes covered here:

- A SIGTERM after a Spark one-off started (the Gold image probe, or a job's one-off) left its container, with this run's owner label, holding the slot: the
  slot's own cleanup runs outside a cleanup that holds the stop signals, so the stop controller refused each of its commands.
- The engine made the container only after the teardown's first lookup found the slot empty: the container stayed, and the journal said that the slot's step
  held.
- The engine never showed the container of a sent one-off, and the journal, the read-back or the verdict still said clean.
- The removal takes a container that holds the slot's name for another launch.
- A one-off was sent before the journal said that its outcome is pending.
- A one-off that the engine refused to create by the slot's name, or whose program never started, kept the run from being clean; or a container that another
  owner holds, or one container of two pending one-offs, proved more than one launch.
- The container was removed and read gone, and the proof line could not be written or read back (a full disk), so the run saved a pass with the journal
  still showing the launch pending.
- Two processes with different owner labels wrote byte-identical pending lines.
- A Docker call of the 60 s settlement was not capped by the time left, or a lookup that started at second 59 and answered at second 61 still proved, removed
  and returned success.
- The proof line was written, or the journal was read back, after the 60 s deadline (a slow disk), or a line that failed during the settlement was written
  after it, and the settlement, the slot step or a runner's read-back still said clean.
- A journal write or read failed after the deadline, or a journal step started after it (a retry, or the read-back after a late write), and the settlement
  went on or a later retry made it clean.
- An error of a launch after its process started (an ``OSError`` while its reply was read) took its pending mark back, so a container that the engine made
  after the teardown's first lookup stayed while the step held.
- A mark of the registry that failed before the send left the one-off pending, so the step spent its time and failed though nothing was sent.
- A listing of the slot or of the cleanup that exited 0 with nothing on standard output and a diagnostic on standard error read as no container, in a host
  run of the catalog proof and in a launch's own reads of the slot.
- With the platform's runners here and a later phase's runner missing, the platform's cases were skipped; with only the Gold runner missing, the Silver
  runners' cases were skipped too.
"""

from __future__ import annotations

import contextlib
import functools
import importlib.util
import io
import json
import os
import shlex
import signal
import sys
import tempfile
import time
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import cleanup_engine, process
from scripts.process import TimeoutExpired, run_command
from scripts.stack import spark_slot
from scripts.stack.nessie import NessieClient
from scripts.stack.spark_slot import SLOT_NAME, SlotBusy, SlotError
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import (
    host_mode,
    local_secrets,
    proven_gate,
    run_minimal,
    run_registry,
    run_save,
    slot_teardown,
    test_cases_gold_launches,
    test_runner_signal_profile_minimal,
    test_silver_host_minimal,
)
from tests.fast.engine_one_off import OneOffEngine
from tests.fast.inherited_support import asks_for_running, nothing_ran
from tests.fast.launch_stand_in import launched, never_launched
from tests.fast.runner_import import import_runner
from tests.fast.spark_engine import separate_runs
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_run_registry import SlotEngine, made_by, slot_one_off
from tests.fast.test_spark_slot import OTHER, ReadEngine

# The runners of the platform phase, driven by ``Drives.platform``, and those of the later phases.
PLATFORM = ("catalog_proof", "snapshot_retention")
LATER = ("silver_cases", "gold_dimensions", "signal_profile", "silver_signals", "silver_hypotension")
RUNNERS = (*LATER, *PLATFORM)
RUN_HEX = "0a1b2c3d"


def present(names: tuple[str, ...]) -> bool:
    return all((ROOT / "tests" / "e2e" / f"{name}.py").is_file() for name in names)


# The other runner files that the drive of a runner imports: Gold's runner imports the Silver cases and signals runners, and ``Drives.platform`` the catalog
# proof and the retention stack.
DRIVE_NEEDS = {
    "gold_dimensions": ("silver_cases", "silver_signals"),
    "catalog_proof": ("retention_stack",),
    "snapshot_retention": ("catalog_proof", "retention_stack"),
}
# The runners whose cases run here: each one whose own file and the files its drive imports are in this checkout, whatever other runners are missing.
AVAILABLE = tuple(name for name in RUNNERS if present((name, *DRIVE_NEEDS.get(name, ()))))
PRESENT = bool(AVAILABLE)
PLATFORM_PRESENT = present(PLATFORM)
SKIPPED = "the runners are Git-ignored and not in this checkout"
FOREIGN = "0" * 32
SLOT_STEP = "end the run's container of the Spark slot"
PENDING_STEP = "a Spark one-off under this process's owner label is about to be sent: its outcome is pending"
PROVED_STEP = "the outcome of a pending Spark one-off under this process's owner label is proved"


class LateEngine(SlotEngine):
    """A slot engine whose create of a pending one-off completes right after the next lookup of the slot, which still finds it empty."""

    late_owner: str | None = None

    def __call__(self, words: list[str]) -> tuple[int, str]:
        answered = super().__call__(words)
        if self.late_owner is not None and words[:2] == ["container", "ls"] and self.slot_command(words):
            self.hold_slot(self.late_owner)
            self.late_owner = None
        return answered


class Stop:
    """What the stand-in does with the first one-off that takes the slot, once its process is admitted: the engine holds its container (``held``), makes it
    right after the next lookup of the slot (``late``), never makes it (``never``) or holds another launch's container (``foreign``), and the operator sends
    SIGTERM. ``journal`` keeps the journal's lines as they were at that moment."""

    def __init__(self, engine_does: str) -> None:
        self.engine_does = engine_does
        self.armed: str | None = None
        self.sent = 0
        self.engine: LateEngine | None = None
        self.journal: list[tuple[str, bool]] = []

    def seen(self, words: list[str], engine: Any) -> None:
        if not self.sent and (owner := slot_one_off(words)) is not None:
            self.armed, self.engine = owner, engine

    def admitted(self) -> None:
        if self.armed is None or self.engine is None:
            return
        owner, self.armed = self.armed, None
        self.sent += 1
        self.journal = journal_lines(run_record.ROOT / "runs")
        if self.engine_does == "held":
            self.engine.hold_slot(owner)
        elif self.engine_does == "late":
            self.engine.late_owner = owner
        elif self.engine_does == "foreign":
            self.engine.hold_slot(FOREIGN)
        os.kill(os.getpid(), signal.SIGTERM)


def journal_lines(runs: Path) -> list[tuple[str, bool]]:
    (path,) = runs.glob(f"*/{run_registry.JOURNAL_FILE}")
    return [(line["step"], line["ok"]) for line in run_registry.read_lines(path)]


class Drives(unittest.TestCase):
    """The offline ``main`` of each runner, through the drives of its own tests."""

    def drive(self, name: str, stop: Stop | None = None) -> tuple[int, dict[str, Any], str, list[tuple[str, bool]], LateEngine]:
        """``main`` of ``name``, with ``stop`` at its first slot one-off: the exit code, the record, the saved log, the journal and the engine stand-in."""
        if name in PLATFORM:
            return self.platform(name, stop)
        held: list[LateEngine] = []

        def engine() -> LateEngine:
            held.append(LateEngine())
            return held[-1]

        def seen(words: list[str], *_: Any) -> bool:
            if stop is not None:
                stop.seen(words, held[-1])
            return False

        def stood_in(module: Any) -> list[Any]:
            """The patches that give the drive of ``module`` this engine, and that run the stop right after a stood-in process is admitted."""
            admit = module.launched

            def launched() -> None:
                admit()
                if stop is not None:
                    stop.admitted()

            return [mock.patch.object(module, "SlotEngine", engine), mock.patch.object(module, "launched", launched)]

        if name in ("silver_cases", "gold_dimensions"):
            module: Any = test_cases_gold_launches
            case: Any = test_cases_gold_launches.Launches("test_no_spark_service_and_no_one_off_of_the_setup_keeps_a_log")
        elif name == "signal_profile":
            module = test_runner_signal_profile_minimal
            case = test_runner_signal_profile_minimal.LocalRun("test_a_clean_run_passes_its_read_back_and_removes_what_a_spark_one_off_made")
        else:
            module = test_silver_host_minimal
            kind = test_silver_host_minimal.HypotensionHostMinimal if name == "silver_hypotension" else test_silver_host_minimal.SignalsHostMinimal
            case = kind("test_a_local_run_has_no_deadline_however_long_it_has_run")
        self.addCleanup(case.doCleanups)
        for patch in (*stood_in(module), mock.patch.object(slot_teardown, "SETTLE_SECONDS", 1.0, create=True)):
            self.enterContext(patch)
        self.enterContext(mock.patch.object(slot_teardown, "POLL_SECONDS", 0.01, create=True))
        if name in ("silver_cases", "gold_dimensions"):
            settings: Callable[..., Any] | None = None
            if name == "gold_dimensions":

                def settings(runner: Any) -> Any:
                    return test_cases_gold_launches.given_image(runner, test_cases_gold_launches.GIVEN_TAG)

            def answer(words: list[str]) -> tuple[int, str] | None:
                return (0, f"{test_cases_gold_launches.IMAGE_ID}\n") if words[:2] == ["image", "inspect"] and "{{.Id}}" in words else None

            code, _, record, folder = case.drive_with_folder(name, seen, answer=answer, settings=settings)
        elif name == "signal_profile":
            code, folder, _, _, _ = case.drive(seen, cases=lambda run: run.stack.job(["-m", "spark.jobs.signal_profile", "probe"]))
            record = case.record_of(folder)
        else:
            code, record, _, _, folder = case.drive_local(case.module(), seen)
        return code, record, Path(folder / "log.txt").read_text(), journal_lines(folder.parent), held[0]

    def platform(self, name: str, stop: Stop | None) -> tuple[int, dict[str, Any], str, list[tuple[str, bool]], LateEngine]:
        """``main`` of the catalog proof or the retention runner in local mode, as ``drive`` gives it. Every command that the run gives Docker is admitted by
        the stop rule as a real process is (``launched``), and ``stop`` acts right after the admission of the first one-off that takes the slot. The cases
        are one-offs of the runner's own launch path: a job of the catalog proof, or a maintenance run and a script of the retention runner."""
        separate_runs(self)
        private_tempdir(self)
        module = import_runner(name)
        proof = import_runner("catalog_proof")
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix=f"slot_{name}_")))
        (root / "compose").symlink_to(ROOT / "compose")
        held = LateEngine()

        def admitted(words: list[str]) -> None:
            if stop is not None:
                stop.seen(words, held)
            launched()
            if stop is not None:
                stop.admitted()

        def command(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            words = list(arguments)
            admitted(words)
            code, out = 0, ""
            if program == "docker" and asks_for_running(words):
                # The reads of what ran before the run (``inherited_workloads``): nothing did on this engine.
                code, out, _err = nothing_ran(words)
            elif program == "docker" and held.slot_command(words):
                code, out = held(words)
            elif program == "docker" and words[:1] == ["info"]:
                out = f"{10**12}\n"
            elif program == "docker" and words[:1] not in (["ps"], ["container"]):
                made_by(held, words, root / "runs", False)
            return SimpleNamespace(returncode=code, stdout=out, stderr="")

        def engine(words: list[str]) -> tuple[int, str]:
            admitted(words)
            return held(words)

        def cases(*args: Any) -> None:
            if name == "catalog_proof":
                args[0].stack.job(["--rows", "1"])
                return
            retention = module.Retention(args[1], args[0].record, args[0].registry)
            retention.maintenance("tables")
            retention.python_job("pass")

        patches: list[contextlib.AbstractContextManager[Any]] = [
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN_HEX)),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(proof, "ROOT", root),
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(run_registry, "local_docker", lambda _: engine),
            mock.patch.object(proof, "run_command", command),
            mock.patch.object(proven_gate, "run_command", OneOffEngine.wrapping(command)),
            mock.patch.object(module, "run_cases", cases),
            # No engine gives a file or a volume its owner here, so the two reads of an owner are answered as the engine of a real start gives them.
            mock.patch.object(local_secrets.LocalSecrets, "place", lambda *_, **__: True),
            mock.patch.object(local_secrets, "volume_owner_given", lambda *_: True),
            mock.patch.object(NessieClient, "initialise", lambda *_: True),
            mock.patch.object(proof, "free_port", lambda taken: 15750 + len(taken)),
            mock.patch.object(import_runner("retention_stack"), "free_ports", lambda count: [49000 + number for number in range(count)]),
            mock.patch("sys.argv", ["runner"]),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ]
        with contextlib.ExitStack() as entered:
            for patch in patches:
                entered.enter_context(patch)
            code = module.main()
        (folder,) = (root / "runs").iterdir()
        record = dict(json.loads((folder / "record.json").read_text()))
        return code, record, (folder / "log.txt").read_text(), journal_lines(root / "runs"), held

    def slot_observations(self, record: dict[str, Any]) -> list[bool]:
        return [item["passed"] for item in record["observations"] if item["case"] == SLOT_STEP]


@unittest.skipUnless(PRESENT, SKIPPED)
class StopAfterAOneOff(Drives):
    def stopped(self, name: str, engine_does: str) -> tuple[Stop, int, dict[str, Any], str, LateEngine]:
        stop = Stop(engine_does)
        code, record, log, _, engine = self.drive(name, stop)
        self.assertEqual(1, stop.sent, "the run launched no one-off in the slot")
        self.assertEqual("blocked: interrupted", record["outcome"], record["observations"])
        self.assertNotEqual(0, code)
        return stop, code, record, log, engine

    def test_the_run_s_container_that_a_stop_left_in_the_slot_is_removed_and_the_step_holds(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                _, _, record, log, engine = self.stopped(name, "held")
                self.assertEqual((None, [engine.slot_made[-1]]), (engine.slot_owner, engine.slot_removed[-1:]), "the run's container still holds the slot")
                # An engine keeps a network or a volume that a container holds, so the one-off goes before any of them.
                ended = engine.commands.index(["container", "rm", "--force", "--volumes", engine.slot_made[-1]])
                self.assertEqual([], [words for words in engine.commands[:ended] if words[:2] in (["network", "rm"], ["volume", "rm"])])
                self.assertIn(f"teardown: {SLOT_STEP}: True", log)
                self.assertEqual([True], self.slot_observations(record))

    def test_a_container_that_the_engine_makes_after_the_first_empty_lookup_is_removed_before_the_step_holds(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                _, _, _, log, engine = self.stopped(name, "late")
                self.assertEqual((None, True), (engine.slot_owner, engine.slot_made[-1] in engine.slot_removed), "the late container still holds the slot")
                self.assertIn(f"teardown: {SLOT_STEP}: True", log)

    def test_a_sent_one_off_whose_container_never_shows_fails_the_step_and_the_run_is_not_clean(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                _, _, record, log, _ = self.stopped(name, "never")
                self.assertIn(f"teardown: {SLOT_STEP}: False", log)
                self.assertEqual(([False], run_minimal.LEFT), (self.slot_observations(record), record["cleanup"]), record["observations"])

    def test_a_container_of_another_launch_that_holds_the_slot_is_never_removed_and_the_step_fails(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                _, _, record, _, engine = self.stopped(name, "foreign")
                self.assertEqual((FOREIGN, False), (engine.slot_owner, engine.slot_made[-1] in engine.slot_removed))
                self.assertEqual(([False], run_minimal.LEFT), (self.slot_observations(record), record["cleanup"]))

    def test_the_journal_holds_the_one_off_as_pending_before_it_is_sent(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                stop, _, _, _, _ = self.stopped(name, "never")
                pending = [ok for step, ok in stop.journal if step == PENDING_STEP]
                proved = [ok for step, ok in stop.journal if step == PROVED_STEP]
                self.assertEqual(len(proved) + 1, len(pending), "the one-off that is being sent is not pending in the journal")
                self.assertEqual({False}, set(pending))


@unittest.skipUnless(PRESENT, SKIPPED)
class NormalOneOffs(Drives):
    def test_each_one_off_that_ran_is_proved_once_its_container_is_read_back_absent_and_the_slot_step_holds(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                _, record, log, journal, engine = self.drive(name)
                made = len(engine.slot_made)
                self.assertTrue(made, "the run launched no one-off in the slot")
                self.assertEqual((made, None), (len(engine.slot_removed), engine.slot_owner))
                self.assertEqual((made, made), tuple(sum(1 for step, _ in journal if step == wanted) for wanted in (PENDING_STEP, PROVED_STEP)))
                self.assertIn(f"teardown: {SLOT_STEP}: True", log)
                self.assertEqual([True], self.slot_observations(record))


@unittest.skipUnless(PRESENT, SKIPPED)
class ProofLineFailure(Drives):
    def test_a_proof_line_that_cannot_be_written_fails_the_slot_step_and_the_run_of_each_runner(self) -> None:
        real = run_registry.append_line

        def append(path: Path, document: dict[str, object]) -> None:
            if document.get("step") == PROVED_STEP:
                raise OSError("no space left on the device")
            real(path, document)

        for name in AVAILABLE:
            with self.subTest(runner=name), mock.patch.object(run_registry, "append_line", append):
                code, record, log, journal, engine = self.drive(name)
                made = len(engine.slot_made)
                self.assertTrue(made, "the run launched no one-off in the slot")
                self.assertEqual((made, None), (len(engine.slot_removed), engine.slot_owner), "the container itself was removed")
                self.assertEqual((made, 0), tuple(sum(1 for step, _ in journal if step == wanted) for wanted in (PENDING_STEP, PROVED_STEP)))
                self.assertIn(f"teardown: {SLOT_STEP}: False", log)
                self.assertEqual(([False], run_minimal.LEFT), (self.slot_observations(record), record["cleanup"]))
                self.assertNotEqual(0, code)
                self.assertNotEqual("pass", record["outcome"])


@unittest.skipUnless(PRESENT, SKIPPED)
class LateJournalStep(Drives):
    """The settlement's journal steps are inside its deadline: with each Docker reply in time, a proof line that is written late, a journal that is read back
    late, a write or a read that fails after the deadline and a line that fails until the slot step has ended and is written after it leave the step failed
    and the run not clean, in each runner, and no journal step starts after the deadline."""

    PAST_DEADLINE = 1.1
    DEADLINE = 1.0

    def drive_with(self, name: str, mode: str) -> tuple[int, dict[str, Any], str, slot_teardown.SlotRun, list[str]]:
        """``name``'s offline run, stopped after its first one-off took the slot (so the settlement earns and writes the proof), in which, from the first
        command of the settlement: ``append`` the first proof line is written once the deadline has passed, ``read`` the journal read-back ends after it,
        ``append_error`` and ``read_error`` the first write or read fails after it, ``validate`` the pass over the lines that were read ends after it, and
        ``recovers`` each proof line fails until the slot step has ended. The
        last answer lists each journal step that started after the deadline, by its kind."""
        armed: list[float] = []
        late_starts: list[str] = []
        failed_late: list[str] = []
        ended: list[bool] = []
        runs: list[slot_teardown.SlotRun] = []
        real_settle, real_append, real_read, real_take = (
            spark_slot.settle_owned,
            run_registry.append_line,
            run_registry.read_lines,
            run_minimal.Teardown.take,
        )

        def pass_deadline() -> None:
            if (left := armed[0] + self.PAST_DEADLINE - time.monotonic()) > 0:
                time.sleep(left)

        def settle(docker: Any, owner: str, seen: Any = None, **options: Any) -> Any:
            if not armed:
                armed.append(time.monotonic())
            return real_settle(docker, owner, seen, **options)

        real_clear = spark_slot.clear_owned

        def clear(docker: Any, owner: str, seen: Any = None, **options: Any) -> str | None:
            # The run's own cleanup after the stop runs to its end (its commands are admitted), so here the engine cannot remove the container then: the
            # container stays, and the settlement of the teardown is the one that removes it and earns the proof.
            if not armed:
                return "the engine could not remove the container during the run"
            return real_clear(docker, owner, seen, **options)

        def started_late(kind: str) -> None:
            if armed and not ended and time.monotonic() > armed[0] + self.DEADLINE:
                late_starts.append(kind)

        def append(path: Path, document: dict[str, object]) -> None:
            if armed and document.get("step") == PROVED_STEP:
                started_late("append")
                if mode == "recovers" and not ended:
                    raise OSError("no space left on the device")
                if mode == "append_error" and not failed_late:
                    pass_deadline()
                    failed_late.append("append")
                    raise OSError("no space left on the device")
                real_append(path, document)
                if mode == "append":
                    pass_deadline()
                return
            real_append(path, document)

        def read(path: Path) -> list[dict[str, Any]]:
            if armed and path.name == run_registry.JOURNAL_FILE:
                started_late("read")
                if mode == "read_error" and not failed_late:
                    pass_deadline()
                    failed_late.append("read")
                    raise OSError("input/output error")
            lines = real_read(path)
            if armed and mode == "read":
                pass_deadline()
            if armed and mode == "validate" and not ended:
                return ValidatedLate(lines, pass_deadline)
            return lines

        def take(steps: run_minimal.Teardown, step: str, action: Callable[[], object], *, check: bool) -> bool:
            held = real_take(steps, step, action, check=check)
            if step == SLOT_STEP:
                ended.append(held)
                if isinstance(steps.run, slot_teardown.SlotRun):
                    runs.append(steps.run)
            return held

        with (
            mock.patch.object(slot_teardown, "settle_owned", settle),
            mock.patch.object(spark_slot, "clear_owned", clear),
            mock.patch.object(run_registry, "append_line", append),
            mock.patch.object(run_registry, "read_lines", read),
            mock.patch.object(run_minimal.Teardown, "take", take),
        ):
            stop = Stop("held")
            code, record, log, _, _ = self.drive(name, stop)
        self.assertEqual(1, stop.sent, "the run launched no one-off in the slot")
        self.assertTrue(armed, "the settlement ran no command")
        return code, record, log, runs[0], late_starts

    def assert_not_clean(self, name: str, mode: str) -> None:
        code, record, log, run, late_starts = self.drive_with(name, mode)
        self.assertEqual([], late_starts, "a journal step started after the deadline")
        self.assertIn(f"teardown: {SLOT_STEP}: False", log)
        self.assertEqual(([False], run_minimal.LEFT), (self.slot_observations(record), record["cleanup"]))
        self.assertNotEqual(0, code)
        self.assertNotEqual("pass", record["outcome"])
        self.assertFalse(run.slots.proved(), "the read-back of the runner holds with the step failed")

    def test_a_proof_line_written_after_the_deadline_fails_the_step_and_the_run_of_each_runner(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                self.assert_not_clean(name, "append")

    def test_a_journal_read_back_after_the_deadline_fails_the_step_and_the_run_of_each_runner(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                self.assert_not_clean(name, "read")

    def test_a_validation_of_the_journal_that_ends_after_the_deadline_fails_the_step_and_the_run_of_each_runner(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                self.assert_not_clean(name, "validate")

    def test_a_write_or_a_read_that_fails_after_the_deadline_fails_the_step_and_the_run_of_each_runner_and_no_step_starts_after_it(self) -> None:
        for mode in ("append_error", "read_error"):
            for name in AVAILABLE:
                with self.subTest(runner=name, mode=mode):
                    self.assert_not_clean(name, mode)

    def test_a_proof_line_that_is_written_only_after_the_step_has_ended_does_not_make_the_run_of_each_runner_clean(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                self.assert_not_clean(name, "recovers")


@unittest.skipUnless(PRESENT, SKIPPED)
class SlotDockerWithinTheTimeLeft(Drives):
    def seconds_given(self, name: str) -> list[float]:
        """The seconds that the docker of ``name``'s settlement gives two commands that are asked to take 5 and a million seconds, in an offline run: the
        limit of the Docker stand-in of a runner that builds its docker from a limit, and the step limit that a runner with a shared cleanup budget asks the
        budget for."""
        given: list[float] = []
        real = spark_slot.settle_owned

        def asked(timeout: float) -> Any:
            given.append(timeout)
            return lambda _words: (0, "")

        def budget(_started: float | None, _now: float, _limits: Any, step_seconds: float) -> None:
            given.append(step_seconds)

        def settle(docker: Any, owner: str, seen: Any = None, **options: Any) -> Any:
            with mock.patch.object(run_registry, "local_docker", asked), mock.patch.object(host_mode, "cleanup_cap", budget):
                for seconds in (5.0, 1_000_000.0):
                    with contextlib.suppress(TimeoutExpired):
                        docker(["ps"], seconds)
            return real(docker, owner, seen, **options)

        with mock.patch.object(slot_teardown, "settle_owned", settle):
            self.drive(name)
        return given

    def test_each_command_of_each_runner_s_settlement_is_given_the_time_that_is_left(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                given = self.seconds_given(name)
                self.assertEqual(2, len(given), "the settlement's docker asked for no limit of its own for each command")
                self.assertEqual(
                    [], [seconds for seconds in given if not 0 < seconds <= slot_teardown.SETTLE_SECONDS], "a command is not capped by the time left"
                )


@unittest.skipUnless(PRESENT, SKIPPED)
class ReadBack(unittest.TestCase):
    def test_the_read_back_of_each_runner_is_not_clean_while_a_one_off_is_pending(self) -> None:
        for name in AVAILABLE:
            with self.subTest(runner=name):
                module = import_runner(name)
                runs = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="slot_read_back_")))
                record = run_minimal.MinimalRecord(feature="test", slug=name, rerun="none", sources=(Path(str(module.__file__)),))
                run = slot_teardown.SlotRun(record, runs, import_runner("spark_launch").RUN_OWNER)
                run.start()
                docker = (SlotEngine(),) if name in ("silver_signals", "silver_hypotension") else ()
                with mock.patch.object(run_registry.Cleaner, "read_back", lambda *_, **__: True):
                    self.assertTrue(module.read_back(run, *docker))
                    run.slots.sending(lambda: None)
                    self.assertFalse(module.read_back(run, *docker))


class LedgerBase(unittest.TestCase):
    """The ledger of a run's one-offs on the real launch path, with a stand-in Docker."""

    def setUp(self) -> None:
        separate_runs(self)
        self.spark_launch: Any = import_runner("spark_launch")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="slot_ledger_")))
        self.journal = run_registry.Journal(folder, slot_teardown.JOURNAL_STEPS)
        self.slots = slot_teardown.SlotLaunches(self.spark_launch.RUN_OWNER, lambda: self.journal)
        self.engine = SlotEngine()
        self.command = ["docker", "compose", "run", "--no-deps", "--name", SLOT_NAME, "spark_silver"]
        for patch in (mock.patch.object(slot_teardown, "SETTLE_SECONDS", 0.5), mock.patch.object(slot_teardown, "POLL_SECONDS", 0.01)):
            self.enterContext(patch)

    def launch(self, start: Callable[[], tuple[int, str, str]], *, admitted: bool = True) -> None:
        """One launch on the real path: ``start`` is what the one-off's own command does, after the launcher started its process (``launched``) when
        ``admitted``."""

        def run(args: list[str], _timeout: float) -> tuple[int, str, str]:
            if args is self.command:
                if admitted:
                    launched()
                return start()
            return (*self.engine(args[1:]), "")

        with self.slots.launching():
            self.spark_launch.launch_in_slot(self.slots.watched(run), self.command, 5, on_start=lambda: self.slots.sending(lambda: None))

    def settled(self) -> bool:
        return slot_teardown.end_own_slot(lambda words, _seconds: self.engine(words), self.slots)

    def ran(self) -> tuple[int, str, str]:
        self.engine.hold_slot(self.spark_launch.RUN_OWNER)
        return 0, "", ""

    def unanswered(self) -> tuple[int, str, str]:
        """A launch whose command ends with no container that any lookup shows."""
        return 1, "", ""

    def lines(self) -> list[tuple[str, bool]]:
        return [(step, ok) for step, ok, _ in self.journal.read()]


class Ledger(LedgerBase):
    def test_a_launch_whose_container_ran_is_proved_by_its_removal(self) -> None:
        self.launch(self.ran)
        self.assertEqual((True, True), (self.slots.proved(), self.settled()))
        self.assertEqual([(PENDING_STEP, False), (PROVED_STEP, True)], self.lines())

    def test_an_exit_with_no_container_seen_proves_nothing(self) -> None:
        self.launch(self.unanswered)
        self.assertEqual((False, False), (self.slots.proved(), self.settled()))
        self.assertEqual([(PENDING_STEP, False)], self.lines())

    def test_a_create_that_the_engine_refused_by_the_slot_s_name_is_proved_never_made(self) -> None:
        refusal = f'Error response from daemon: Conflict. The container name "/{SLOT_NAME}" is already in use by container "{"e" * 64}". '
        refusal += "You have to remove (or rename) that container to be able to reuse that name."

        def refused() -> tuple[int, str, str]:
            self.engine.hold_slot(FOREIGN)
            return 1, "", refusal

        with self.assertRaises(SlotBusy):
            self.launch(refused)
        self.assertEqual((True, True, FOREIGN), (self.slots.proved(), self.settled(), self.engine.slot_owner))

    def test_a_slot_that_is_taken_before_the_send_records_nothing(self) -> None:
        self.engine.hold_slot(FOREIGN)
        with self.assertRaises(SlotBusy):
            self.launch(self.ran)
        self.assertEqual((True, []), (self.slots.proved(), self.lines()))

    def test_a_program_that_never_started_is_proved_never_made(self) -> None:
        def unstarted() -> tuple[int, str, str]:
            never_launched()
            return self.ran()

        with self.assertRaises(FileNotFoundError):
            self.launch(unstarted, admitted=False)
        self.assertEqual((True, True), (self.slots.proved(), self.settled()))

    def test_one_container_proves_one_of_two_pending_launches_only(self) -> None:
        self.launch(self.unanswered)
        self.launch(self.unanswered)
        self.engine.hold_slot(self.spark_launch.RUN_OWNER)
        self.assertEqual((False, False, None), (self.settled(), self.slots.proved(), self.engine.slot_owner))
        self.assertEqual(1, sum(1 for step, _ in self.lines() if step == PROVED_STEP))
        self.engine.hold_slot(self.spark_launch.RUN_OWNER)
        self.assertEqual((False, False, None), (self.settled(), self.slots.proved(), self.engine.slot_owner), "a settlement that failed stays failed")

    def test_another_owner_s_container_proves_nothing(self) -> None:
        self.launch(self.unanswered)
        self.engine.hold_slot(FOREIGN)
        self.assertEqual((False, FOREIGN), (self.settled(), self.engine.slot_owner))
        self.engine.slot_owner = None
        self.assertFalse(self.settled())

    def test_a_removal_that_leaves_the_container_proves_nothing(self) -> None:
        self.launch(self.unanswered)
        self.engine.hold_slot(self.spark_launch.RUN_OWNER)

        def stuck(words: list[str]) -> tuple[int, str]:
            return (1, "") if words[:2] in (["container", "rm"], ["container", "stop"]) else self.engine(words)

        self.assertEqual((False, False), (slot_teardown.end_own_slot(lambda words, _seconds: stuck(words), self.slots), self.slots.proved()))

    def test_a_settlement_that_failed_proves_nothing_again_whatever_the_journal_now_holds(self) -> None:
        self.launch(self.ran)
        self.assertEqual((True, True), (self.settled(), self.slots.proved()))
        self.slots.expire()
        self.assertEqual(False, self.slots.proved())
        self.assertEqual([(PENDING_STEP, False), (PROVED_STEP, True)], self.lines())
        with_no_journal = slot_teardown.SlotLaunches(self.spark_launch.RUN_OWNER)
        self.assertTrue(with_no_journal.proved())
        with_no_journal.expire()
        self.assertFalse(with_no_journal.proved())

    def test_a_slot_that_cannot_be_read_never_holds_the_step(self) -> None:
        self.assertFalse(slot_teardown.end_own_slot(lambda _words, _seconds: (1, ""), self.slots))


class WarnedListing(LedgerBase):
    """A listing of the slot with a diagnostic beside it proves nothing: a one-off stays pending while its container may still be there."""

    def test_a_warned_listing_after_the_container_was_seen_proves_no_one_off(self) -> None:
        self.slots.sending()
        self.engine.hold_slot(self.spark_launch.RUN_OWNER)
        words = ["docker", "container", "ls", "--filter", f"name=^/{SLOT_NAME}$", "--format", spark_slot.LISTING]
        self.slots.watched(lambda command, _: (*self.engine(command[1:]), ""))(words, 5)
        self.slots.watched(lambda *_: (0, "", "synthetic slot read incomplete\n"))(words, 5)
        self.assertFalse(self.slots.proved())
        self.assertEqual([(slot_teardown.PENDING_STEP, False)], self.lines())
        self.assertEqual(self.spark_launch.RUN_OWNER, self.engine.slot_owner)

    def test_a_warned_read_before_the_start_sends_no_job(self) -> None:
        sent: list[bool] = []

        def run(args: list[str], _timeout: float) -> tuple[int, str, str]:
            if args is self.command:
                sent.append(True)
            return 0, "", "synthetic slot read incomplete\n"

        with self.assertRaises(spark_slot.SlotError):
            self.spark_launch.launch_in_slot(run, self.command, 5)
        self.assertEqual([], sent)


class ProofLine(LedgerBase):
    """Item 1: the verdict depends on the proof line being written and read back."""

    def failing(self, *, times: int | None = None, writes_nothing: bool = False) -> Any:
        """A patch of the journal's file write: a line of the proof raises OSError before any byte is written, ``times`` times (always with None), or is
        taken and written nowhere."""
        real = run_registry.append_line
        left = [times]

        def append(path: Path, document: dict[str, object]) -> None:
            if document.get("step") == PROVED_STEP and (left[0] is None or left[0] > 0):
                if left[0] is not None:
                    left[0] -= 1
                if writes_nothing:
                    return
                raise OSError("no space left on the device")
            real(path, document)

        return mock.patch.object(run_registry, "append_line", append)

    def test_a_proof_line_that_cannot_be_written_leaves_the_launch_pending_and_the_step_failed(self) -> None:
        with self.failing():
            self.launch(self.ran)
            self.assertEqual((False, False), (self.settled(), self.slots.proved()))
        self.assertEqual([(PENDING_STEP, False)], self.lines())
        self.assertIsNone(self.engine.slot_owner, "the container itself was removed")

    def test_a_proof_line_that_fails_once_is_written_again_before_the_step_holds(self) -> None:
        with self.failing(times=1):
            self.launch(self.ran)
            self.assertEqual((True, True), (self.settled(), self.slots.proved()))
        self.assertEqual([(PENDING_STEP, False), (PROVED_STEP, True)], self.lines())

    def test_a_proof_line_that_is_taken_and_not_on_disk_is_not_a_proof(self) -> None:
        with self.failing(writes_nothing=True):
            self.launch(self.ran)
            self.assertEqual((False, False), (self.settled(), self.slots.proved()))
        self.assertEqual([(PENDING_STEP, False)], self.lines())

    def test_a_journal_that_cannot_be_read_back_proves_nothing(self) -> None:
        self.launch(self.ran)
        self.assertTrue(self.settled())
        with mock.patch.object(run_registry, "read_lines", mock.Mock(side_effect=OSError("input/output error"))):
            self.assertFalse(self.slots.proved())
        self.assertTrue(self.slots.proved())


class OwnerLabel(LedgerBase):
    """Item 2: the journal's lines of a launch hold the exact owner label of the process, from before the command is sent."""

    def owners(self) -> list[tuple[str, str | None]]:
        return [(line["step"], line.get("owner")) for line in run_registry.read_lines(self.journal.path)]

    def test_the_pending_line_holds_the_owner_label_before_the_command_is_sent(self) -> None:
        seen: list[list[tuple[str, str | None]]] = []

        def start() -> tuple[int, str, str]:
            seen.append(self.owners())
            return self.ran()

        self.launch(start)
        self.assertEqual([[(PENDING_STEP, self.spark_launch.RUN_OWNER)]], seen)
        self.assertTrue(self.settled())
        self.assertEqual([(PENDING_STEP, self.spark_launch.RUN_OWNER), (PROVED_STEP, self.spark_launch.RUN_OWNER)], self.owners())

    def test_two_owner_labels_do_not_write_the_same_line(self) -> None:
        other = slot_teardown.SlotLaunches(FOREIGN, lambda: self.journal)
        other.sending(lambda: None)
        self.slots.sending(lambda: None)
        lines = [line for line in run_registry.read_lines(self.journal.path) if line["step"] == PENDING_STEP]
        self.assertEqual([FOREIGN, self.spark_launch.RUN_OWNER], [line.get("owner") for line in lines])
        self.assertEqual(2, len({json.dumps(line, sort_keys=True) for line in lines}))

    def test_the_lines_of_another_owner_prove_nothing(self) -> None:
        other = slot_teardown.SlotLaunches(FOREIGN, lambda: self.journal)
        other.sending(lambda: None)
        self.launch(self.ran)
        self.assertEqual((True, False), (self.settled(), other.proved()))

    def test_an_owner_label_that_is_not_the_launcher_s_own_form_is_refused(self) -> None:
        for label in ("", "x" * 32, "0" * 31, "0" * 32 + "\n", "a b"):
            with self.subTest(label), self.assertRaises(ValueError):
                slot_teardown.SlotLaunches(label, lambda: self.journal)


class OneCleanupState(LedgerBase):
    """One cleanup state per teardown: a conflict that one cleanup of the teardown recorded (a kept ID that a newer listing gave another launch's owner)
    blocks every later cleanup of it, the settlement's later rounds and the second cleanup after an SSH failure included, and the teardown is not clean."""

    def test_a_conflict_in_a_round_of_the_settlement_blocks_its_later_rounds_and_the_settlement_fails(self) -> None:
        """Listing 1 names the container as this run's and its removal fails; listing 2 gives it another owner. No later round removes it."""
        engine = ReadEngine(replies={2: OTHER}, fail_removals=1, owner=self.spark_launch.RUN_OWNER)
        self.slots.sending(lambda: None)

        def call(words: list[str], seconds: float) -> tuple[int, str]:
            result = engine.docker(words, seconds)
            return result.returncode, result.stdout

        with contextlib.redirect_stderr(io.StringIO()):
            self.assertFalse(slot_teardown.end_own_slot(call, self.slots))
        self.assertEqual(([1], True), (engine.removed_after, engine.present))
        self.assertFalse(self.slots.proved())

    def test_a_conflict_in_the_launch_s_cleanup_blocks_the_second_cleanup_after_an_ssh_failure(self) -> None:
        """The one-off ends with 255 and the name of a host error: its cleanup reads 2 (this run's), fails the removal, then reads 3 (another owner). The
        second cleanup of the SSH failure uses the same state: it removes nothing and the launch fails."""
        engine = ReadEngine(replies={3: OTHER}, fail_removals=1, owner=self.spark_launch.RUN_OWNER, present=False)

        def run(words: list[str], seconds: float) -> tuple[int, str, str]:
            if words is self.command:
                engine.present = True
                return 255, "", "HostError"
            result = engine.docker(words[1:], seconds)
            return result.returncode, result.stdout, result.stderr

        with contextlib.redirect_stderr(io.StringIO()), self.assertRaisesRegex(SlotError, "another launch"):
            self.spark_launch.launch_in_slot(run, self.command, 5)
        self.assertEqual(([2], True), (engine.removed_after, engine.present))


class FakeClock:
    """A clock that only the stand-ins move (``sleep`` and the Docker calls), for the settlement, the run's teardown and the cleanup engine."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class ReplyAtTheDeadline(unittest.TestCase):
    """A reply of the settlement that comes at or after its deadline is no answer: the ledger takes no note of it and no proof line is written."""

    def test_a_listing_that_comes_back_at_or_after_the_deadline_writes_nothing_to_the_ledger(self) -> None:
        listing = ["container", "ls", "--all", "--filter", f"name=^/{SLOT_NAME}$", "--format", spark_slot.LISTING]
        container = "c" * 64
        for late in (0.0, 0.01):
            with self.subTest(after_the_deadline=late):
                clock = FakeClock()
                folder = self.enterContext(tempfile.TemporaryDirectory(prefix="late_reply_"))
                journal = run_registry.Journal(Path(folder), slot_teardown.JOURNAL_STEPS)
                with (
                    mock.patch.object(slot_teardown, "time", clock),
                    mock.patch.object(spark_slot, "time", clock),
                    mock.patch.object(cleanup_engine, "time", clock),
                ):
                    slots = slot_teardown.SlotLaunches(spark_slot.new_owner(), functools.partial(lambda held: held, journal))
                    slots.sending(lambda: None)
                    slots.listed(listing, 0, f"{container}|exited|{slots.owner}\n")
                    noted: list[list[str]] = []
                    taken = slots.listed

                    def note(words: list[str], code: int, out: str, taken: Any = taken, noted: list[list[str]] = noted) -> None:
                        noted.append(list(words))
                        taken(words, code, out)

                    def docker(_words: list[str], _seconds: float, clock: FakeClock = clock, late: float = late) -> tuple[int, str]:
                        clock.now = slot_teardown.SETTLE_SECONDS + late
                        return 0, ""

                    with mock.patch.object(slots, "listed", note):
                        self.assertFalse(slot_teardown.end_own_slot(docker, slots))
                self.assertEqual([], noted, "a reply at or after the deadline is not taken")
                self.assertNotIn(slot_teardown.PROVED_STEP, [step for step, _, _ in journal.read()])


class DeadlineGate(unittest.TestCase):
    """Every step of the run's teardown checks the deadline of its phase before it starts, and a reply that comes at it is no answer: a journal step
    starts at no deadline, and a listing of a launch's cleanup that answers at its deadline writes no proof."""

    def setUp(self) -> None:
        separate_runs(self)
        self.clock = FakeClock()
        for module in (slot_teardown, spark_slot, cleanup_engine):
            self.enterContext(mock.patch.object(module, "time", self.clock))
        self.launch: Any = import_runner("spark_launch")
        self.enterContext(mock.patch.object(self.launch, "RUN_OWNER", spark_slot.new_owner()))
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="deadline_gate_"))
        self.journal = run_registry.Journal(Path(folder), slot_teardown.JOURNAL_STEPS)
        self.slots = slot_teardown.SlotLaunches(self.launch.RUN_OWNER, functools.partial(lambda held: held, self.journal))
        self.listing = ["container", "ls", "--all", "--filter", f"name=^/{SLOT_NAME}$", "--format", spark_slot.LISTING]
        self.found = f"{'c' * 64}|exited|{self.launch.RUN_OWNER}\n"

    def proofs(self) -> int:
        return [step for step, _, _ in self.journal.read()].count(slot_teardown.PROVED_STEP)

    def test_no_journal_read_starts_after_a_proof_line_that_ended_at_the_deadline(self) -> None:
        self.slots.sending(lambda: None)
        self.slots.listed(self.listing, 0, self.found)
        with mock.patch.object(run_registry, "append_line", side_effect=OSError("a write that fails once")):
            self.slots.listed(self.listing, 0, "")
        self.assertEqual(0, self.proofs())
        write, read = run_registry.append_line, run_registry.read_lines
        reads: list[float] = []

        def ends_at_the_deadline(path: Path, line: dict[str, Any]) -> None:
            write(path, line)
            self.clock.now = slot_teardown.SETTLE_SECONDS

        def noted(path: Path) -> list[dict[str, Any]]:
            reads.append(self.clock.now)
            return read(path)

        with mock.patch.object(run_registry, "append_line", ends_at_the_deadline), mock.patch.object(run_registry, "read_lines", noted):
            settled = slot_teardown.end_own_slot(lambda *_: (0, ""), self.slots)
        self.assertEqual((False, []), (settled, reads), "the proof line ended at the deadline: no read starts and the settlement fails")

    def test_a_listing_of_the_launchs_cleanup_that_answers_at_its_deadline_writes_no_proof(self) -> None:
        command = ["docker", "compose", "run", "--no-deps", "stand-in"]
        present = removed = False

        def client(words: list[str], _seconds: float) -> tuple[int, str, str]:
            nonlocal present, removed
            if words == command:
                launched()
                present = True
                return 0, "", ""
            if words[2] == "rm":
                present, removed = False, True
                return 0, "", ""
            if removed:
                self.clock.now = spark_slot.CLEANUP_SECONDS
            return 0, self.found if present else "", ""

        with contextlib.suppress(SlotError):
            self.launch.launch_in_slot(self.slots.watched(client), command, 5, on_start=lambda: self.slots.sending(lambda: None))
        self.assertTrue(removed)
        self.assertEqual(0, self.proofs(), "the empty listing answered at the cleanup's deadline")


class NestedStopDeadline(LedgerBase):
    """The settlement's deadline is the one deadline of every step under it: the stop of a Docker command's own program, its reads of the process table
    included, ends by the end of the settlement and never takes a deadline of its own."""

    def test_the_stop_of_a_command_of_the_settlement_ends_by_the_settlements_deadline(self) -> None:
        """The command never ends by itself, so the launcher stops it; each enumeration of the processes shows a process of the command's session that
        never ends (an ID above any real one), so the stop enumerates for as long as its deadline lets it."""
        recorded = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="settle_cli_"))) / "pids"
        program = "import os, sys, time; open(sys.argv[1], 'a').write(str(os.getpid()) + chr(10)); time.sleep(30)"
        reads: list[tuple[float, float]] = []
        real_members = cleanup_engine.session_members

        def members(session: int, check: Callable[[], None]) -> list[int]:
            cleanup = cleanup_engine.current()
            reads.append((time.monotonic(), cleanup.begin() if cleanup is not None else 0.0))
            if len(reads) > 1000:
                raise AssertionError("the stop kept reading after the settlement's deadline")
            time.sleep(0.01)
            return [*real_members(session, check), 2**30]

        def docker(_words: list[str], seconds: float) -> tuple[int, str]:
            result = run_command(sys.executable, ["-c", program, str(recorded)], timeout=seconds)
            return result.returncode, result.stdout

        self.enterContext(mock.patch.object(cleanup_engine, "session_members", members))
        self.enterContext(mock.patch.object(slot_teardown, "SETTLE_SECONDS", 1.0))
        self.enterContext(mock.patch.object(process, "KILL_WAIT_SECONDS", 0.4))
        self.slots.sending(lambda: None)
        started = time.monotonic()
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertFalse(slot_teardown.end_own_slot(docker, self.slots))
        ended = time.monotonic()
        self.assertTrue(reads, "the command's stop enumerated the processes")
        self.assertEqual([], [(at, ends) for at, ends in reads if at >= ends], "no enumeration starts at or after the settlement's deadline")
        self.assertLess(max(ends for _, ends in reads), started + 1.0 + 0.1, "the stop's deadline is the settlement's, not its own")
        self.assertGreater(len(reads), 1, "the stop read for as long as the settlement's deadline let it")
        self.assertLess(ended - started, 1.0 + 0.3)
        for pid in (int(line) for line in recorded.read_text().split()):
            with self.subTest(pid=pid), self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)


class ValidatedLate(list[dict[str, Any]]):
    """The lines of a journal read whose validation (the pass over them) first runs ``late``, as a slow validation does."""

    def __init__(self, lines: list[dict[str, Any]], late: Callable[[], None]) -> None:
        super().__init__(lines)
        self.late = late

    def __iter__(self) -> Iterator[dict[str, Any]]:
        self.late()
        return super().__iter__()


class Deadline(LedgerBase):
    """Item 3: each Docker call of the settlement is capped by the time that is left, and no answer after the 60 s deadline counts."""

    def setUp(self) -> None:
        super().setUp()
        self.clock = FakeClock()
        for patch in (
            mock.patch.object(slot_teardown, "SETTLE_SECONDS", 60.0),
            mock.patch.object(slot_teardown, "POLL_SECONDS", 1.0),
            mock.patch.object(slot_teardown, "time", self.clock),
            mock.patch.object(spark_slot, "time", self.clock),
            mock.patch.object(cleanup_engine, "time", self.clock),
        ):
            self.enterContext(patch)
        self.calls: list[tuple[float, float | None, list[str]]] = []

    def docker(self, after: Callable[[int], None]) -> Callable[..., tuple[int, str]]:
        """The settlement's Docker: the engine, with the seconds that each call is given (None when it is given none) kept in ``calls``, and a step that
        runs when a call has ended."""

        def call(words: list[str], seconds: float | None = None) -> tuple[int, str]:
            number = len(self.calls)
            self.calls.append((self.clock.now, seconds, list(words)))
            answered = self.engine(words)
            after(number)
            return answered

        return call

    def test_each_call_is_given_the_time_that_is_left_and_no_more(self) -> None:
        self.launch(self.unanswered)
        self.clock.now = 30.0

        def appears(number: int) -> None:
            if number == 0:
                self.engine.hold_slot(self.spark_launch.RUN_OWNER)

        self.assertTrue(slot_teardown.end_own_slot(self.docker(appears), self.slots))
        self.assertEqual([], [call for call in self.calls if call[1] is None or not 0 < call[1] <= 60.0 - (call[0] - 30.0) + 1e-9], "a call was not capped")
        self.assertTrue(any(words[:2] == ["container", "rm"] for _, _, words in self.calls), "the removal was not sent")

    def test_a_lookup_that_started_at_second_59_and_found_the_container_at_second_61_proves_nothing_and_removes_nothing(self) -> None:
        self.launch(self.unanswered)

        def call(words: list[str], seconds: float | None = None) -> tuple[int, str]:
            self.calls.append((self.clock.now, seconds, list(words)))
            if self.clock.now >= 59.0 and not self.engine.slot_made:
                self.clock.now += 2.0
                self.engine.hold_slot(self.spark_launch.RUN_OWNER)
            return self.engine(words)

        self.assertFalse(slot_teardown.end_own_slot(call, self.slots))
        self.assertGreater(self.clock.now, 60.0)
        self.assertEqual(
            [], [words for _, _, words in self.calls if words[:2] in (["container", "rm"], ["container", "stop"])], "a removal started after the deadline"
        )
        self.assertEqual((False, self.spark_launch.RUN_OWNER), (self.slots.proved(), self.engine.slot_owner))
        self.assertEqual([(PENDING_STEP, False)], self.lines())

    def test_an_absence_that_a_lookup_read_after_the_deadline_proves_nothing(self) -> None:
        self.launch(self.unanswered)
        self.engine.hold_slot(self.spark_launch.RUN_OWNER)

        def call(words: list[str], seconds: float | None = None) -> tuple[int, str]:
            if words[:2] == ["container", "rm"] and self.clock.now < 59.0:
                return 1, ""
            if words[:2] == ["container", "ls"] and self.clock.now >= 59.0 and self.engine.slot_owner is not None:
                self.clock.now += 2.0
                self.engine.slot_owner = None
            return self.engine(words)

        self.assertFalse(slot_teardown.end_own_slot(call, self.slots))
        self.assertGreater(self.clock.now, 60.0)
        self.assertEqual((False, [(PENDING_STEP, False)]), (self.slots.proved(), self.lines()))

    def test_no_command_starts_when_no_time_is_left(self) -> None:
        self.launch(self.unanswered)
        self.assertFalse(slot_teardown.end_own_slot(self.docker(lambda _: None), self.slots))
        self.assertEqual(60.0, self.clock.now)
        self.assertEqual(
            [], [call for call in self.calls if call[1] is None or not 0 < call[1] <= 60.0 - call[0] + 1e-9], "a command started with no time left"
        )
        self.assertTrue(self.calls, "no command was sent")

    def test_a_lookup_that_ends_before_the_deadline_still_counts(self) -> None:
        self.launch(self.unanswered)

        def call(words: list[str], seconds: float | None = None) -> tuple[int, str]:
            if self.clock.now >= 58.0 and not self.engine.slot_made:
                self.clock.now += 1.5
                self.engine.hold_slot(self.spark_launch.RUN_OWNER)
            return self.engine(words)

        self.assertTrue(slot_teardown.end_own_slot(call, self.slots))
        self.assertLess(self.clock.now, 60.0)
        self.assertEqual([(PENDING_STEP, False), (PROVED_STEP, True)], self.lines())

    def held_at_first_call(self) -> Callable[..., tuple[int, str]]:
        """The settlement's Docker, with the run's container in the slot from the first call, so every reply is in time and the proof is earned."""

        def appears(number: int) -> None:
            if number == 0:
                self.engine.hold_slot(self.spark_launch.RUN_OWNER)

        return self.docker(appears)

    def test_a_proof_line_written_after_the_deadline_fails_the_settlement_and_keeps_it_failed(self) -> None:
        self.launch(self.unanswered)
        real = run_registry.append_line

        def append(path: Path, document: dict[str, object]) -> None:
            real(path, document)
            if document.get("step") == PROVED_STEP:
                self.clock.now = 61.0

        with mock.patch.object(run_registry, "append_line", append):
            self.assertFalse(slot_teardown.end_own_slot(self.held_at_first_call(), self.slots))
        self.assertFalse(self.slots.proved())

    def test_a_journal_read_back_after_the_deadline_fails_the_settlement_and_keeps_it_failed(self) -> None:
        self.launch(self.unanswered)
        real = run_registry.read_lines

        def read(path: Path) -> list[dict[str, Any]]:
            lines = real(path)
            self.clock.now = 61.0
            return lines

        with mock.patch.object(run_registry, "read_lines", read):
            self.assertFalse(slot_teardown.end_own_slot(self.held_at_first_call(), self.slots))
        self.assertFalse(self.slots.proved())

    def test_a_proof_line_that_first_recovers_after_the_deadline_leaves_the_settlement_failed(self) -> None:
        self.launch(self.unanswered)
        real = run_registry.append_line

        def append(path: Path, document: dict[str, object]) -> None:
            if document.get("step") == PROVED_STEP and self.clock.now < 61.0:
                raise OSError("no space left on the device")
            real(path, document)

        with mock.patch.object(run_registry, "append_line", append):
            self.assertFalse(slot_teardown.end_own_slot(self.held_at_first_call(), self.slots))
            self.assertEqual(60.0, self.clock.now)
            self.clock.now = 61.0
            self.assertFalse(self.slots.proved())
            self.assertFalse(self.slots.proved())

    def journal_io(self, *, append_fails_late: bool = False, read_fails_late: bool = False, append_ends_late: bool = False) -> tuple[Any, list[str]]:
        """The patches of the journal's file write and read for one settlement, and the kinds of the steps that started after second 60: the first write
        (``append_fails_late``) or the first read (``read_fails_late``) moves the clock to second 61 and then fails, and ``append_ends_late`` moves it there
        after the first write succeeded."""
        late_starts: list[str] = []
        real_append, real_read = run_registry.append_line, run_registry.read_lines
        done: list[str] = []

        def note(kind: str) -> None:
            if self.clock.now > 60.0:
                late_starts.append(kind)

        def append(path: Path, document: dict[str, object]) -> None:
            if document.get("step") != PROVED_STEP:
                real_append(path, document)
                return
            note("append")
            if append_fails_late and "append" not in done:
                done.append("append")
                self.clock.now = 61.0
                raise OSError("no space left on the device")
            real_append(path, document)
            if append_ends_late and "append" not in done:
                done.append("append")
                self.clock.now = 61.0

        def read(path: Path) -> list[dict[str, Any]]:
            note("read")
            if read_fails_late and "read" not in done:
                done.append("read")
                self.clock.now = 61.0
                raise OSError("input/output error")
            return real_read(path)

        patches = mock.patch.multiple(run_registry, append_line=append, read_lines=read)
        return patches, late_starts

    def test_no_journal_step_starts_after_the_deadline_when_a_proof_line_ended_after_it(self) -> None:
        self.launch(self.unanswered)
        patches, late_starts = self.journal_io(append_ends_late=True)
        with patches:
            self.assertFalse(slot_teardown.end_own_slot(self.held_at_first_call(), self.slots))
            self.assertFalse(self.slots.proved())
        self.assertEqual([], late_starts, "a journal step started after the deadline")

    def test_a_proof_line_that_fails_after_the_deadline_fails_the_settlement_and_no_retry_starts(self) -> None:
        self.launch(self.unanswered)
        patches, late_starts = self.journal_io(append_fails_late=True)
        with patches:
            self.assertFalse(slot_teardown.end_own_slot(self.held_at_first_call(), self.slots))
            self.assertFalse(self.slots.proved())
        self.assertEqual([], late_starts, "a journal step started after the deadline")

    def test_a_journal_read_that_fails_after_the_deadline_fails_the_settlement_and_no_retry_starts(self) -> None:
        self.launch(self.unanswered)
        patches, late_starts = self.journal_io(read_fails_late=True)
        with patches:
            self.assertFalse(slot_teardown.end_own_slot(self.held_at_first_call(), self.slots))
            self.assertFalse(self.slots.proved())
        self.assertEqual([], late_starts, "a journal step started after the deadline")

    def test_no_journal_step_starts_when_the_deadline_has_passed_before_any_step_of_the_settlement(self) -> None:
        patches, late_starts = self.journal_io()
        never_started = self.slots.sending(lambda: None)
        self.slots.begin(60.0)
        self.clock.now = 61.0
        with patches:
            never_started()
            self.assertFalse(self.slots.proved())
        self.assertEqual([], late_starts, "a journal step started after the deadline")
        self.assertEqual([(PENDING_STEP, False)], self.lines())

    def test_a_settlement_that_failed_by_the_deadline_starts_no_journal_step_on_a_later_read_back(self) -> None:
        self.launch(self.unanswered)
        patches, late_starts = self.journal_io()

        def appears(number: int) -> None:
            if number == 0:
                self.engine.hold_slot(self.spark_launch.RUN_OWNER)
                self.clock.now = 60.0

        with patches:
            self.assertFalse(slot_teardown.end_own_slot(self.docker(appears), self.slots))
            self.clock.now = 61.0
            self.assertFalse(self.slots.proved())
        self.assertEqual([], late_starts, "a journal step started after the deadline")

    def test_a_validation_of_the_journal_that_ends_after_the_deadline_fails_the_settlement(self) -> None:
        self.launch(self.unanswered)
        real = run_registry.read_lines

        def late() -> None:
            self.clock.now = 60.001

        def read(path: Path) -> list[dict[str, Any]]:
            return ValidatedLate(real(path), late)

        with mock.patch.object(run_registry, "read_lines", read):
            self.assertFalse(slot_teardown.end_own_slot(self.held_at_first_call(), self.slots))
            self.assertFalse(self.slots.proved())

    def test_the_check_in_proved_alone_fails_a_validation_of_the_journal_that_ends_after_the_deadline(self) -> None:
        never_started = self.slots.sending(lambda: None)
        never_started()
        real = run_registry.read_lines

        def late() -> None:
            self.clock.now = 60.001

        def read(path: Path) -> list[dict[str, Any]]:
            return ValidatedLate(real(path), late)

        self.slots.begin(60.0)
        with mock.patch.object(run_registry, "read_lines", read):
            self.assertFalse(self.slots.proved(), "proved accepted a validation that ended after the deadline")

    def test_the_last_check_of_end_own_slot_alone_fails_a_settlement_whose_proof_returns_after_the_deadline(self) -> None:
        self.launch(self.unanswered)
        ends: list[float] = []
        begin, proved = self.slots.begin, self.slots.proved

        def record_begin(at: float) -> None:
            ends.append(at)
            begin(at)

        def proved_then_late() -> bool:
            answer = proved()
            if answer:
                self.clock.now = ends[0] + 0.001
            return answer

        with mock.patch.object(self.slots, "begin", record_begin), mock.patch.object(self.slots, "proved", proved_then_late):
            self.assertFalse(slot_teardown.end_own_slot(self.held_at_first_call(), self.slots), "a settlement that ended after the deadline held")

    def test_a_journal_step_that_ends_late_fails_the_settlement_when_it_returns_and_not_when_the_clock_is_read_again(self) -> None:
        for label, options in (
            ("a write that fails", {"append_fails_late": True}),
            ("a write that succeeds", {"append_ends_late": True}),
        ):
            with self.subTest(label):
                folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="slot_late_step_")))
                self.journal = run_registry.Journal(folder, slot_teardown.JOURNAL_STEPS)
                slots = self.slots = slot_teardown.SlotLaunches(self.spark_launch.RUN_OWNER, lambda: self.journal)
                never_started = slots.sending(lambda: None)
                patches, _ = self.journal_io(**options)
                slots.begin(60.0)
                with patches:
                    never_started()
                self.assertEqual(61.0, self.clock.now)
                self.clock.now = 0.0
                self.assertFalse(slots.proved(), "the step that ended late did not fail the settlement when it returned")

    def test_a_journal_read_that_ends_late_with_an_error_fails_the_settlement_when_it_returns_and_not_when_the_clock_is_read_again(self) -> None:
        never_started = self.slots.sending(lambda: None)
        never_started()
        self.assertTrue(self.slots.proved())
        patches, _ = self.journal_io(read_fails_late=True)
        self.slots.begin(60.0)
        with patches:
            self.assertFalse(self.slots.proved())
        self.assertEqual(61.0, self.clock.now)
        self.clock.now = 0.0
        self.assertFalse(self.slots.proved(), "the read that ended late did not fail the settlement when it returned")

    def test_a_settlement_that_held_stays_proved_when_it_is_read_back_after_the_deadline(self) -> None:
        self.launch(self.unanswered)
        self.assertTrue(slot_teardown.end_own_slot(self.held_at_first_call(), self.slots))
        self.clock.now = 600.0
        self.assertTrue(self.slots.proved())
        self.assertEqual([(PENDING_STEP, False), (PROVED_STEP, True)], self.lines())


class SettlementAtTheDeadline(unittest.TestCase):
    """A settlement whose proof ends exactly at the teardown's deadline fails it, as every other deadline check of the teardown does (``<= 0``)."""

    def test_a_proof_that_ends_exactly_at_the_deadline_does_not_hold(self) -> None:
        owner = spark_slot.new_owner()
        now = [100.0]
        teardown = cleanup_engine.Teardown(10.0, clock=lambda: now[0])
        with (
            mock.patch.dict(spark_slot.RUNS, {owner: teardown}),
            mock.patch("tests.fast.slot_teardown.time", SimpleNamespace(monotonic=lambda: now[0], sleep=time.sleep)),
        ):
            launches = slot_teardown.SlotLaunches(owner)
            proved = launches.proved

            def proved_at_the_deadline() -> bool:
                held = proved()
                now[0] = teardown.begin()
                return held

            with (
                mock.patch.object(launches, "proved", proved_at_the_deadline),
                mock.patch.object(slot_teardown, "settle_owned", lambda _call, _owner, *, teardown: None),
                mock.patch.object(slot_teardown, "slot_settled", return_value=False),
            ):
                held = slot_teardown.end_own_slot(lambda _words, _timeout: (0, ""), launches)
        self.assertFalse(held, "a settlement proved exactly at the deadline was accepted")


def failed_spawn() -> None:
    """A start of a process that the system refuses, as the launcher's own start of a program that cannot run: ``Popen`` itself raises."""
    vars(process)["subprocess"].Popen(["/nonexistent/spark-slot-program"])


class StartOutcome(LedgerBase):
    """Only a failed start of the one-off's own process takes its pending mark back; any other error keeps it pending until its container is seen gone."""

    def test_an_error_after_the_process_was_admitted_keeps_the_launch_pending(self) -> None:
        def broke() -> tuple[int, str, str]:
            raise OSError("the reply could not be read")

        with self.assertRaises(OSError):
            self.launch(broke)
        self.assertEqual((False, False), (self.slots.proved(), self.settled()))
        self.assertEqual([(PENDING_STEP, False)], self.lines())

    def test_a_container_that_appears_after_an_error_of_an_admitted_launch_is_removed_before_the_launch_is_proved(self) -> None:
        def broke() -> tuple[int, str, str]:
            raise OSError("the reply could not be read")

        with self.assertRaises(OSError):
            self.launch(broke)
        self.engine.hold_slot(self.spark_launch.RUN_OWNER)
        self.assertEqual((True, True, None), (self.settled(), self.slots.proved(), self.engine.slot_owner))
        self.assertEqual([(PENDING_STEP, False), (PROVED_STEP, True)], self.lines())

    def test_a_start_that_the_system_refused_is_proved_never_made(self) -> None:
        def refused_start() -> tuple[int, str, str]:
            failed_spawn()
            return 0, "", ""

        with self.assertRaises(FileNotFoundError):
            self.launch(refused_start, admitted=False)
        self.assertEqual((True, True), (self.slots.proved(), self.settled()))
        self.assertEqual([(PENDING_STEP, False), (PROVED_STEP, True)], self.lines())

    def test_a_program_that_is_not_found_before_its_start_is_proved_never_made(self) -> None:
        """The mark is made once the process is admitted to start (``admitted_launch.dispatched``), so a program that is not found marks nothing."""

        def not_found() -> tuple[int, str, str]:
            process.resolve("/nonexistent/spark-slot-program", None, None)
            return 0, "", ""

        with self.assertRaises(FileNotFoundError):
            self.launch(not_found, admitted=False)
        self.assertEqual((True, True), (self.slots.proved(), self.settled()))
        self.assertEqual([], self.lines())

    def test_a_mark_that_fails_before_the_send_leaves_nothing_pending(self) -> None:
        def mark() -> None:
            raise OSError("the Compose model could not be read")

        with self.assertRaises(OSError):
            self.slots.sending(mark)
        self.assertEqual((True, True, []), (self.slots.proved(), self.settled(), self.lines()))

    def test_a_pending_line_that_cannot_be_written_takes_the_mark_back(self) -> None:
        undone: list[bool] = []

        def mark() -> Callable[[], None]:
            return lambda: undone.append(True)

        with mock.patch.object(run_registry, "append_line", side_effect=OSError("no space left on the device")), self.assertRaises(OSError):
            self.slots.sending(mark)
        self.assertEqual(([True], True, []), (undone, self.slots.proved(), self.lines()))


class WholeSlotListing(LedgerBase):
    """A read of the slot through a launch's own ``run`` is judged on its whole reply: exit 0 with nothing on standard output and a diagnostic on standard
    error is no listing, so it proves no one-off gone and frees no slot."""

    def listing(self, err: str) -> Callable[[list[str], float], tuple[int, str, str]]:
        def run(words: list[str], _seconds: float) -> tuple[int, str, str]:
            code, out = self.engine(words[1:])
            return (code, "", err) if err else (code, out, "")

        return run

    def test_a_listing_with_a_diagnostic_proves_no_launch_gone(self) -> None:
        self.slots.sending(lambda: None)
        self.engine.hold_slot(self.spark_launch.RUN_OWNER)
        words = ["docker", "container", "ls", "--all", "--no-trunc", "--filter", f"name=^/{SLOT_NAME}$", "--format", spark_slot.LISTING]
        self.slots.watched(self.listing(""))(words, 5)
        self.slots.watched(self.listing(HOST_DIAGNOSTIC))(words, 5)
        self.assertEqual((False, [(PENDING_STEP, False)]), (self.slots.proved(), self.lines()))

    def test_a_slot_read_with_a_diagnostic_is_no_free_slot(self) -> None:
        with self.assertRaises(SlotError):
            spark_slot.require_free(self.spark_launch.docker_of(self.listing(HOST_DIAGNOSTIC)))
        spark_slot.require_free(self.spark_launch.docker_of(self.listing("")))


@unittest.skipUnless(PLATFORM_PRESENT, SKIPPED)
class PlatformStartOutcome(Drives):
    """The catalog proof and the retention runner, each through its own ``main``: the outcome of a one-off is settled from its start, not from its error."""

    def slot_run(self, behave: Callable[[list[str]], None]) -> Any:
        """``Stack.slot_run`` whose run does ``behave`` to the one-off's own command, where its launcher would run it."""
        proof = import_runner("catalog_proof")
        real = proof.Stack.slot_run

        def slot_run(stack: Any) -> Any:
            inner: Callable[[list[str], float], tuple[int, str, str]] = real(stack)

            def run(words: list[str], seconds: float) -> tuple[int, str, str]:
                if slot_one_off(words) is not None:
                    behave(words)
                return inner(words, seconds)

            return run

        return mock.patch.object(proof.Stack, "slot_run", slot_run)

    def pending_left(self, journal: list[tuple[str, bool]]) -> int:
        return sum(step == PENDING_STEP for step, _ in journal) - sum(step == PROVED_STEP for step, _ in journal)

    def test_a_container_that_appears_after_an_error_of_the_started_one_off_is_removed_before_the_step_holds(self) -> None:
        late: list[str] = []
        listing = LateEngine.__call__

        def broke(words: list[str]) -> None:
            launched()
            late.append(str(slot_one_off(words)))
            raise OSError("the reply could not be read")

        def late_create(engine: LateEngine, words: list[str]) -> tuple[int, str]:
            if late and words[:2] == ["container", "ls"] and run_save.STOPS and run_save.STOPS[0].finalizing:
                engine.late_owner = late.pop()
            return listing(engine, words)

        for name in PLATFORM:
            with self.subTest(runner=name), self.slot_run(broke), mock.patch.object(LateEngine, "__call__", late_create):
                code, _, log, _, engine = self.drive(name)
                self.assertNotEqual(0, code)
                self.assertTrue(engine.slot_made, "the engine never made the one-off's container")
                self.assertEqual(None, engine.slot_owner, "the container that appeared after the error still holds the slot")
                self.assertIn(f"teardown: {SLOT_STEP}: True", log)

    def test_an_error_after_the_start_with_no_container_seen_fails_the_step(self) -> None:
        def broke(_: list[str]) -> None:
            launched()
            raise OSError("the reply could not be read")

        for name in PLATFORM:
            with self.subTest(runner=name), self.slot_run(broke):
                code, record, log, journal, _ = self.drive(name)
                self.assertNotEqual(0, code)
                self.assertEqual((1, run_minimal.LEFT), (self.pending_left(journal), record["cleanup"]))
                self.assertIn(f"teardown: {SLOT_STEP}: False", log)

    def test_a_start_that_the_system_refused_is_proved_and_the_step_holds(self) -> None:
        def refused(_: list[str]) -> None:
            failed_spawn()

        for name in PLATFORM:
            with self.subTest(runner=name), self.slot_run(refused):
                code, _, log, journal, engine = self.drive(name)
                self.assertNotEqual(0, code)
                self.assertEqual(([], 0), (engine.slot_made, self.pending_left(journal)))
                self.assertEqual(1, sum(step == PENDING_STEP for step, _ in journal))
                self.assertIn(f"teardown: {SLOT_STEP}: True", log)

    def test_a_registry_mark_that_fails_before_the_send_leaves_nothing_pending(self) -> None:
        sending = run_registry.sending_compose
        failed: list[bool] = []

        def mark(*args: Any, **kwargs: Any) -> Any:
            if kwargs.get("one_off"):
                failed.append(True)
                raise OSError("the Compose model could not be read")
            return sending(*args, **kwargs)

        for name in PLATFORM:
            with self.subTest(runner=name), mock.patch.object(run_registry, "sending_compose", mark):
                failed.clear()
                code, _, log, journal, engine = self.drive(name)
                self.assertNotEqual(0, code)
                self.assertEqual(([True], [], 0), (failed, engine.slot_made, self.pending_left(journal)))
                self.assertIn(f"teardown: {SLOT_STEP}: True", log)


HOST_DIAGNOSTIC = "synthetic: the listing is incomplete"


def host_reply(status: int, out: str, err: str = "") -> SimpleNamespace:
    return SimpleNamespace(returncode=status, stdout=out, stderr=err)


@unittest.skipUnless(PLATFORM_PRESENT, SKIPPED)
class HostListings(unittest.TestCase):
    """The catalog proof's host mode reads the whole reply of each slot and cleanup listing: a reply with a diagnostic on standard error proves nothing."""

    def drive(self, *, diagnostic: bool) -> tuple[dict[str, Any], SlotEngine, str]:
        """``main`` of the catalog proof on a stand-in host over SSH: its one-off is sent, a stop comes, and the engine makes the container only at the
        second lookup of the teardown. With ``diagnostic`` the removal fails and every later listing exits 0 with nothing on standard output and a
        diagnostic on standard error."""
        proof = import_runner("catalog_proof")
        separate_runs(self)
        engine = SlotEngine()
        waiting: list[str] = []
        state = {"first_empty": False, "remove_failed": False}
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="slot_host_")))

        def ssh(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            self.assertEqual("ssh", program)
            sudo, docker, *words = shlex.split(arguments[-1])
            self.assertEqual(("sudo", "docker"), (sudo, docker))
            launched()
            finalizing = bool(run_save.STOPS) and run_save.STOPS[0].finalizing
            if (owner := slot_one_off(words)) is not None:
                waiting.append(owner)
                os.kill(os.getpid(), signal.SIGTERM)
            if finalizing and waiting and words[:2] == ["container", "ls"]:
                if diagnostic or state["first_empty"]:
                    engine.hold_slot(waiting.pop())
                else:
                    state["first_empty"] = True
            if diagnostic and finalizing and words[:2] == ["container", "rm"]:
                state["remove_failed"] = True
                return host_reply(1, "", "synthetic: the removal failed")
            if state["remove_failed"] and (words[:2] == ["container", "ls"] or words[:1] == ["ps"]):
                return host_reply(0, "", HOST_DIAGNOSTIC)
            if engine.slot_command(words):
                return host_reply(*engine(words))
            if words[:1] == ["ps"]:
                return host_reply(0, engine.slot_id if engine.slot_owner else "")
            return host_reply(0, "")

        patches = (
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN_HEX)),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(proof, "ROOT", root),
            mock.patch.object(proof, "compose_project_name", lambda: "synthetic_project"),
            mock.patch.object(proof, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(proof, "load_configuration", lambda: {"ENVIRONMENT": "synthetic"}),
            mock.patch.object(proof, "load_run", lambda _: SimpleNamespace(run_id="synthetic")),
            mock.patch.object(proof, "host_peer", lambda _: SimpleNamespace(address="synthetic.invalid")),
            mock.patch.object(proof, "ssh_arguments", lambda _: ()),
            mock.patch.object(proof, "run_host", lambda _, stack: stack.job(["--rows", "1"])),
            mock.patch.object(proof, "run_command", ssh),
            mock.patch.object(proven_gate, "run_command", ssh),
            mock.patch.object(run_registry, "local_docker", side_effect=AssertionError("a host run reads the host's engine")),
            mock.patch.object(slot_teardown, "SETTLE_SECONDS", 0.7),
            mock.patch.object(slot_teardown, "POLL_SECONDS", 0.01),
            mock.patch("sys.argv", ["runner", "host"]),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        )
        with contextlib.ExitStack() as entered:
            for patch in patches:
                entered.enter_context(patch)
            code = proof.main()
        self.assertTrue(engine.slot_made, "the engine never made the one-off's container")
        self.assertNotEqual(0, code)
        (folder,) = (root / "runs").iterdir()
        record = dict(json.loads((folder / "record.json").read_text()))
        self.assertEqual("blocked: interrupted", record["outcome"])
        return record, engine, (folder / "log.txt").read_text()

    def test_a_late_container_on_the_host_is_removed_and_the_step_holds(self) -> None:
        record, engine, log = self.drive(diagnostic=False)
        self.assertEqual((None, engine.slot_made), (engine.slot_owner, engine.slot_removed))
        self.assertIn(f"teardown: {SLOT_STEP}: True", log)
        self.assertEqual(run_minimal.CLEAN, record["cleanup"])

    def test_a_host_listing_with_a_diagnostic_on_standard_error_proves_nothing(self) -> None:
        record, engine, log = self.drive(diagnostic=True)
        self.assertIsNotNone(engine.slot_owner, "the stand-in removed the container")
        self.assertIn(f"teardown: {SLOT_STEP}: False", log)
        self.assertEqual(run_minimal.LEFT, record["cleanup"])

    def stack(self, out: str, err: str) -> Any:
        proof = import_runner("catalog_proof")
        target = SimpleNamespace(run=lambda *_, **__: (0, out, err), python="python3")
        return proof.Stack(target, run_minimal.MinimalRecord(feature="test", slug="catalog_proof", rerun="none", sources=()))

    def test_each_host_listing_of_the_slot_and_the_cleanup_reads_standard_error(self) -> None:
        proof = import_runner("catalog_proof")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="slot_host_registry_"))), RUN_HEX)
        listings: dict[str, Callable[[Any], tuple[int, str] | bool]] = {
            "the slot's settlement": lambda stack: proof.slot_docker([stack])(["container", "ls", "--all"]),
            "the run's label": lambda stack: proof.no_labelled_container(stack, RUN_HEX),
            "the cleaner": lambda stack: proof.host_cleaner(registry, stack).docker(["container", "ls", "--all"]),
        }
        for label, read in listings.items():
            with self.subTest(listing=label):
                quiet, noted = read(self.stack("", "")), read(self.stack("", HOST_DIAGNOSTIC))
                self.assertIn(quiet, ((0, ""), True))
                self.assertIn(noted, (False,) if type(noted) is bool else ((1, ""),), "a listing with a diagnostic on standard error was taken as empty")


class PhaseDiscovery(unittest.TestCase):
    def stop_case_without(self, absent: set[str]) -> list[str]:
        """The runners whose stop case runs, in order, when this module is loaded with the runner files ``absent`` missing; the case must hold for each."""
        if not present(tuple(name for name in (*RUNNERS, "retention_stack") if name not in absent)):
            self.skipTest(SKIPPED)
        missing = {ROOT / "tests" / "e2e" / f"{name}.py" for name in absent}
        spec = importlib.util.spec_from_file_location("slot_cases_without_" + "_".join(sorted(absent)), Path(__file__))
        if spec is None or spec.loader is None:
            self.fail("this test module cannot be loaded again")
        module = importlib.util.module_from_spec(spec)
        is_file = Path.is_file

        def here(path: Path) -> bool:
            return path not in missing and is_file(path)

        with mock.patch.object(Path, "is_file", here):
            spec.loader.exec_module(module)
        driven: list[str] = []
        drive = module.Drives.drive

        def noted(case: Any, name: str, stop: Any = None) -> Any:
            driven.append(name)
            return drive(case, name, stop)

        result = unittest.TestResult()
        with mock.patch.object(module.Drives, "drive", noted):
            module.StopAfterAOneOff("test_the_run_s_container_that_a_stop_left_in_the_slot_is_removed_and_the_step_holds").run(result)
        self.assertEqual(([], [], []), (result.skipped, result.failures, result.errors))
        self.assertEqual(1, result.testsRun)
        return driven

    def test_the_platform_stop_case_runs_when_only_the_platform_runners_are_present(self) -> None:
        self.assertEqual(list(PLATFORM), self.stop_case_without(set(LATER)))

    def test_each_present_runner_s_stop_case_runs_when_only_the_gold_runner_is_missing(self) -> None:
        self.assertEqual([name for name in RUNNERS if name != "gold_dimensions"], self.stop_case_without({"gold_dimensions"}))

    def test_a_runner_whose_drive_needs_a_missing_runner_is_not_selected_and_the_others_still_run(self) -> None:
        self.assertEqual([name for name in RUNNERS if name not in ("silver_signals", "gold_dimensions")], self.stop_case_without({"silver_signals"}))
        self.assertEqual(
            ["silver_cases", "gold_dimensions", "signal_profile", "silver_signals", "silver_hypotension"], self.stop_case_without({"retention_stack"})
        )


if __name__ == "__main__":
    unittest.main()
