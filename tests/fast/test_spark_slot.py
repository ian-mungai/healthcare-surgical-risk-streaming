"""One Spark job runs at a time, across all four Spark groups and every way a job starts, and the slot is held as long as the job's container exists.

The memory figure of the host assumes one Spark job's limit (``infra/heavy_memory.tf``), and each Spark service is its own group, so the memory check of one
group does not see another group's job. The slot is the missing rule: a container name that Docker keeps unique on the engine (``spark_slot.SLOT_NAME``). The
launchers that take it are the table checks one-off (``compose_runner``) and the manual one-off (``scripts/stack/spark_run.py``); the runners start their own
Spark containers with the same name. A second launch fails on the name, a client that is killed or a code location that restarts does not free it, and a
paused container holds it. A launch that passes its deadline removes its own container and never another launch's. A Spark group is never started by
``group-up``: its service starts no job. The Dagster runs of the Spark groups share one tag that ``orchestration/dagster.yaml`` limits to one run. The tests run
with ``tests/fast/spark_engine.py``, a stand-in for the Docker engine with the daemon's rule that a name exists once.
"""

from __future__ import annotations

import ast
import contextlib
import io
import os
import signal
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable, Collection, Sequence
from pathlib import Path
from subprocess import CompletedProcess
from typing import Any
from unittest import mock

from orchestration.surgical_risk.concurrency import JOB_GROUPS, SPARK_TAG_KEY, SPARK_TAG_VALUE, heavy_job_tags, job_tags
from scripts import cleanup_engine, operator_output, process
from scripts.ingestion import table_checks as run
from scripts.process import TimeoutExpired, run_command
from scripts.stack import groups, spark_run
from scripts.stack import spark_slot as slot
from scripts.stack.admission import decide, describe
from scripts.stack.job_workloads import SPARK_GROUPS, SPARK_SERVICES
from scripts.stack.limits import LIMITS_FILE, load_limits
from scripts.stack.spark_slot import SlotBusy, SlotError, run_in_slot, spark_holders
from scripts.stack.yaml_text import load_yaml
from tests.fast import run_save
from tests.fast.spark_engine import CONFLICT, OWNER_LABEL, SLOT_NAME, Box, Engine, finishes, separate_runs

ROOT = Path(__file__).resolve().parents[2]
CODE_FOLDER = ROOT / "orchestration" / "surgical_risk"
PLENTY = 10**6


def killed(engine: Engine, box: Box) -> CompletedProcess[str]:
    """The client is killed while the container runs: ``run_command`` raises the deadline, and the container is not stopped by that."""
    raise TimeoutExpired("docker", 5)


# Two whole container IDs, as a whole listing names them.
ID_ONE, ID_TWO = f"{1:064x}", f"{2:064x}"
# A slow engine call: long enough that a cleanup whose removal keeps failing reaches its deadline in its second retry, which then gets less than its limit.
SLOW_CALL_SECONDS = 40.0


class AdmissionTest(unittest.TestCase):
    """The decision refuses a Spark group while any Spark service runs, however much memory is free."""

    def decision(self, group: str, running: Collection[str]) -> tuple[bool, tuple[str, ...]]:
        found = decide(load_limits(LIMITS_FILE), group, running, PLENTY)
        return found.admitted, found.slot_holders

    def test_a_group_of_each_workload_waits_while_a_job_of_every_other_workload_runs(self) -> None:
        for group in SPARK_GROUPS:
            for holder in SPARK_SERVICES:
                with self.subTest(group=group, holder=holder):
                    self.assertEqual((False, (holder,)), self.decision(group, {holder}))

    def test_silver_waits_while_bronze_runs(self) -> None:
        self.assertEqual((False, ("spark_bronze",)), self.decision("batch_silver", {"spark_bronze", "nessie"}))

    def test_a_group_is_admitted_when_no_spark_service_runs(self) -> None:
        for group in SPARK_GROUPS:
            with self.subTest(group=group):
                self.assertEqual((True, ()), self.decision(group, {"nessie", "postgres"}))

    def test_a_group_that_is_not_a_spark_group_ignores_the_slot(self) -> None:
        self.assertEqual((True, ()), self.decision("ingestion", {"spark_bronze"}))
        self.assertEqual((True, ()), self.decision("supporting", {"spark_bronze"}))

    def test_the_message_names_the_slot_and_every_holder(self) -> None:
        text = describe(decide(load_limits(LIMITS_FILE), "batch_gold", {"spark_bronze", "spark_silver"}, PLENTY))
        self.assertIn("waits", text)
        self.assertIn("Spark slot", text)
        self.assertIn("spark_bronze, spark_silver", text)

    def test_every_spark_group_is_a_group_of_the_limits_file_with_one_spark_service(self) -> None:
        limits = load_limits(LIMITS_FILE).services
        for group, service in zip(SPARK_GROUPS, SPARK_SERVICES, strict=True):
            self.assertEqual(group, limits[service].group)


class SlotTest(unittest.TestCase):
    """``run_in_slot`` over the engine stand-in: the name is the lock."""

    def setUp(self) -> None:
        separate_runs(self)
        self.engine = Engine()
        self.now = 0.0
        self.reads: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def build(self, options: Sequence[str]) -> list[str]:
        return ["compose", "run", "--no-TTY", *options, "spark_maintenance", "table_maintenance"]

    def record_read(self, seconds: float) -> list[str]:
        self.reads.append(seconds)
        return []

    def go(self, running: Callable[[float], Collection[str]] | None = None, *, wait: float = 0, poll: float = 5.0) -> CompletedProcess[str]:
        def read(seconds: float) -> Collection[str]:
            self.reads.append(seconds)
            return running(seconds) if running else []

        return run_in_slot(
            self.build, running=read, deadline_seconds=100, wait_seconds=wait, poll_seconds=poll, clock=self.clock, sleep=self.sleep, docker=self.engine.docker
        )

    def test_the_names_are_the_ones_of_the_design(self) -> None:
        self.assertEqual((SLOT_NAME, OWNER_LABEL), (slot.SLOT_NAME, slot.OWNER_LABEL))
        self.assertEqual(["--name", SLOT_NAME, "--label", f"{OWNER_LABEL}=abc"], slot.slot_options("abc"))

    def test_the_holders_are_the_spark_services_that_are_alive_in_name_order(self) -> None:
        self.assertEqual(("spark_bronze", "spark_gold"), spark_holders({"spark_gold", "nessie", "spark_bronze"}))
        self.assertEqual((), spark_holders({"nessie"}))

    def test_a_free_slot_starts_the_job_with_the_slots_name_and_its_own_label_and_leaves_no_container(self) -> None:
        result = self.go()
        self.assertEqual(0, result.returncode)
        (launch,) = self.engine.launches()
        owner = launch[launch.index("--label") + 1]
        self.assertEqual(["--name", SLOT_NAME, "--label", owner], launch[launch.index("--no-TTY") + 1 : launch.index("spark_maintenance")])
        self.assertTrue(owner.startswith(f"{OWNER_LABEL}="))
        self.assertEqual({}, self.engine.boxes)

    def test_each_launch_has_its_own_owner_value(self) -> None:
        self.go()
        self.go()
        owners = {launch[launch.index("--label") + 1] for launch in self.engine.launches()}
        self.assertEqual(2, len(owners))

    def test_the_slot_is_held_while_the_container_runs_and_free_after_it_exits(self) -> None:
        inner: list[str] = []

        def job(engine: Engine, box: Box) -> CompletedProcess[str]:
            with self.assertRaises(SlotBusy) as caught:
                self.go()
            inner.append(str(caught.exception))
            return CompletedProcess([], 0, "", "")

        self.engine.on_start = job
        self.go()
        self.assertIn(SLOT_NAME, inner[0])
        self.go()

    def test_a_container_with_the_slots_name_in_any_state_refuses_the_start_and_no_job_is_launched(self) -> None:
        for state in ("running", "paused", "restarting", "created", "exited"):
            engine = Engine()
            engine.hold(state=state)
            with self.subTest(state=state), self.assertRaisesRegex(SlotBusy, f"{SLOT_NAME} \\({state}\\)"):
                run_in_slot(self.build, running=lambda _: [], deadline_seconds=1, docker=engine.docker)
            self.assertEqual([], engine.launches())
            self.assertEqual(1, len(engine.boxes), "the container of the other launch is left as it is")

    def test_a_live_spark_service_refuses_the_start_with_its_name(self) -> None:
        with self.assertRaisesRegex(SlotBusy, "spark_bronze"):
            self.go(lambda _: ["spark_bronze", "nessie"])
        self.assertEqual([], self.engine.launches())

    def test_a_launch_that_loses_the_name_to_another_launch_after_the_read_is_busy_and_touches_nothing(self) -> None:
        """The race that the engine decides: both read a free slot, and the engine creates one container."""
        listed: list[bool] = []

        def racing(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            reply = self.engine.docker(arguments, timeout)
            if arguments[:2] == ["container", "ls"] and not listed:
                listed.append(True)
                self.engine.hold(owner="the_other_launch")
            return reply

        with self.assertRaisesRegex(SlotBusy, SLOT_NAME):
            run_in_slot(self.build, running=lambda _: [], deadline_seconds=1, docker=racing)
        self.assertEqual(1, len(self.engine.boxes))
        self.assertEqual("the_other_launch", next(iter(self.engine.boxes.values())).labels[OWNER_LABEL])
        self.assertFalse([call for call in self.engine.calls if call[:2] in (["container", "stop"], ["container", "rm"])])

    def taken_when_free(self, owner: str = "the_other_launch") -> Callable[[Sequence[str], float], CompletedProcess[str]]:
        """Another launcher that takes the name as soon as it is free after the first launch: it can take it only when no container has it."""
        launched: list[bool] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            if arguments[:2] == ["container", "ls"] and launched == [True]:
                launched.append(True)
                if not self.engine.named():
                    self.engine.hold(owner=owner)
            reply = self.engine.docker(arguments, timeout)
            if arguments[0] == "compose" and not launched:
                launched.append(True)
            return reply

        return docker

    def test_a_failed_job_whose_output_holds_the_conflict_words_is_never_run_again_even_when_another_launcher_wants_the_name(self) -> None:
        """The probe: the job exits 42 (or 1) and writes the words of the refusal, and another launcher takes the name before the reread."""
        exact = CONFLICT.format(name=SLOT_NAME, other="f" * 64)
        for code, text in ((42, "x is already in use"), (42, exact), (1, "x is already in use"), (1, exact)):
            self.engine = Engine(on_start=finishes(code, "", f"{text}\n"))
            self.now = 0.0

            def leave(seconds: float) -> None:
                self.now += seconds
                for box in self.engine.named():
                    del self.engine.boxes[box.id]

            with self.subTest(code=code, text=text):
                result = run_in_slot(
                    self.build, running=lambda _: [], deadline_seconds=100, wait_seconds=30, clock=self.clock, sleep=leave, docker=self.taken_when_free()
                )
                self.assertEqual(code, result.returncode)
                self.assertEqual(1, len(self.engine.launches()))

    def winner_gone_before_the_reread(self, times: int = 1) -> Callable[[Sequence[str], float], CompletedProcess[str]]:
        """Another launcher takes the name just before the launch, so the engine refuses the create, and its container is gone before the next read."""
        done: list[bool] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            if arguments[0] != "compose" or len(done) >= times:
                return self.engine.docker(arguments, timeout)
            done.append(True)
            winner = self.engine.hold(owner="the_winner")
            reply = self.engine.docker(arguments, timeout)
            del self.engine.boxes[winner.id]
            return reply

        return docker

    def test_only_the_whole_refusal_of_the_slots_name_with_status_1_and_no_output_can_be_a_refused_create(self) -> None:
        exact = CONFLICT.format(name=SLOT_NAME, other="a" * 64)
        progress = f" Container {SLOT_NAME}  Error {exact}\n{exact}\n"
        self.assertTrue(slot.refused_by_name(CompletedProcess([], 1, "", progress)))
        for label, code, out, err in (
            ("another status", 42, "", exact),
            ("success", 0, "", exact),
            ("the job wrote output", 1, "RESULT {}\n", exact),
            ("the words alone", 1, "", "x is already in use"),
            ("a cut refusal", 1, "", exact.split(" You have")[0]),
            ("another name", 1, "", CONFLICT.format(name="another", other="a" * 64)),
            ("a short ID", 1, "", CONFLICT.format(name=SLOT_NAME, other="a" * 12)),
            ("an unrelated error that quotes the whole refusal in its line", 1, "", f"unrelated failure: {exact}\n"),
            ("an unrelated error after the whole refusal", 1, "", f"{exact}\nunrelated failure\n"),
        ):
            with self.subTest(label):
                self.assertFalse(slot.refused_by_name(CompletedProcess([], code, out, err)))

    def test_a_refused_create_whose_winner_is_gone_before_the_reread_is_busy_and_never_a_job_result(self) -> None:
        with self.assertRaisesRegex(SlotBusy, SLOT_NAME):
            run_in_slot(self.build, running=lambda _: [], deadline_seconds=1, docker=self.winner_gone_before_the_reread())
        self.assertEqual(1, len(self.engine.launches()))

    def test_a_refused_create_is_tried_again_within_the_wait_that_is_left(self) -> None:
        result = run_in_slot(
            self.build,
            running=lambda _: [],
            deadline_seconds=100,
            wait_seconds=30,
            poll_seconds=5,
            clock=self.clock,
            sleep=self.sleep,
            docker=self.winner_gone_before_the_reread(),
        )
        self.assertEqual(0, result.returncode)
        self.assertEqual(2, len(self.engine.launches()))
        self.assertEqual(5, self.now)

    def test_the_name_read_gets_the_time_left_after_the_service_read(self) -> None:
        """The probe: the first read takes 0.75 seconds of a wait of 1 second."""
        reads: list[float] = []

        def services(seconds: float) -> list[str]:
            self.now += 0.75
            return []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            if arguments[:2] == ["container", "ls"] and not self.engine.launches():
                reads.append(timeout)
            return self.engine.docker(arguments, timeout)

        run_in_slot(self.build, running=services, deadline_seconds=100, wait_seconds=1, clock=self.clock, sleep=self.sleep, docker=docker)
        self.assertEqual([0.25], reads)

    def test_no_name_read_starts_at_or_after_the_deadline(self) -> None:
        for taken in (1.0, 1.5):
            self.now, self.engine = 0.0, Engine()

            def services(seconds: float, taken: float = taken) -> list[str]:
                self.now += taken
                return []

            with self.subTest(taken=taken), self.assertRaisesRegex(SlotBusy, "wait of 1 seconds ended"):
                run_in_slot(self.build, running=services, deadline_seconds=100, wait_seconds=1, clock=self.clock, sleep=self.sleep, docker=self.engine.docker)
            self.assertEqual([], self.engine.calls)

    def test_a_free_reading_that_lands_exactly_at_the_deadline_does_not_admit(self) -> None:
        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            self.now = 1.0
            return self.engine.docker(arguments, timeout)

        with self.assertRaisesRegex(SlotBusy, "wait of 1 seconds ended"):
            run_in_slot(self.build, running=lambda _: [], deadline_seconds=100, wait_seconds=1, clock=self.clock, sleep=self.sleep, docker=docker)
        self.assertEqual([], self.engine.launches())

    def test_the_reread_after_a_refused_create_gets_the_time_left_and_does_not_start_after_the_deadline(self) -> None:
        for taken, expected in ((0.75, [1, 0.25]), (1.0, [1])):
            self.now, self.engine = 0.0, Engine()
            reads: list[float] = []
            refusing = self.winner_gone_before_the_reread()

            def docker(arguments: Sequence[str], timeout: float, taken: float = taken, reads: list[float] = reads, refusing: Any = refusing) -> Any:
                if arguments[:2] == ["container", "ls"]:
                    reads.append(timeout)
                reply = refusing(arguments, timeout)
                if arguments[0] == "compose":
                    self.now += taken
                return reply

            with self.subTest(taken=taken), self.assertRaises(SlotBusy):
                run_in_slot(self.build, running=lambda _: [], deadline_seconds=100, wait_seconds=1, clock=self.clock, sleep=self.sleep, docker=docker)
            self.assertEqual(expected, reads[: len(expected)])
            self.assertEqual(1, len(self.engine.launches()))

    def job_that_prints_the_refusal(self, taken: float) -> Callable[[Engine, Box], CompletedProcess[str]]:
        """A created job that runs for ``taken`` seconds, then exits 1 with no output and the whole refusal on standard error."""

        def job(engine: Engine, box: Box) -> CompletedProcess[str]:
            self.now += taken
            return CompletedProcess([], 1, "", f"{CONFLICT.format(name=SLOT_NAME, other='f' * 64)}\n")

        return job

    def reread_fails(self, later_reads_fail: bool = False) -> Callable[[Sequence[str], float], CompletedProcess[str]]:
        """An engine whose first listing after the launch fails, or every listing after it."""
        failed: list[bool] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            if arguments[:2] == ["container", "ls"] and self.engine.launches() and (later_reads_fail or not failed):
                failed.append(True)
                return CompletedProcess(list(arguments), 1, "", "")
            return self.engine.docker(arguments, timeout)

        return docker

    def test_a_created_job_that_prints_the_refusal_keeps_its_own_result_when_the_owner_check_cannot_run(self) -> None:
        """The probe: the wait is used up, or the owner check fails, so only the cleanup's own read can find the job's container. When its removal fails
        too, the launch fails with the container named in its ``SlotError``."""
        for label, taken, broken in (("the wait is used up", 1.0, False), ("the owner check fails", 0.0, True)):
            self.now, self.engine = 0.0, Engine(on_start=self.job_that_prints_the_refusal(taken))
            docker = self.reread_fails() if broken else self.engine.docker
            with self.subTest(label), contextlib.redirect_stderr(io.StringIO()) as error:
                result = run_in_slot(self.build, running=lambda _: [], deadline_seconds=100, wait_seconds=1, clock=self.clock, sleep=self.sleep, docker=docker)
                self.assertEqual((1, f"{CONFLICT.format(name=SLOT_NAME, other='f' * 64)}\n"), (result.returncode, result.stderr))
                self.assertEqual(1, len(self.engine.launches()))
                self.assertEqual({}, self.engine.boxes)
                self.assertEqual("", error.getvalue())
        self.now, self.engine = 0.0, Engine(on_start=self.job_that_prints_the_refusal(1.0), removal_fails=True)
        with contextlib.redirect_stderr(io.StringIO()) as error, self.assertRaisesRegex(SlotError, f"still there.*{1:064x}"):
            run_in_slot(self.build, running=lambda _: [], deadline_seconds=100, wait_seconds=1, clock=self.clock, sleep=self.sleep, docker=self.engine.docker)
        self.assertEqual(1, len(self.engine.launches()))
        self.assertEqual(1, len(self.engine.boxes))
        self.assertEqual("", error.getvalue())

    def test_a_failed_owner_check_stays_an_error_when_the_cleanup_confirms_no_container_of_this_launch(self) -> None:
        """Another launch holds the name when the wait is used up, or no later read works: nothing shows that this launch's job ran."""

        def taken_by_a_winner(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            if arguments[0] != "compose":
                return self.engine.docker(arguments, timeout)
            self.engine.hold(owner="the_winner")
            self.now += 1
            return self.engine.docker(arguments, timeout)

        with self.assertRaisesRegex(SlotBusy, "wait of 1 seconds ended"):
            run_in_slot(self.build, running=lambda _: [], deadline_seconds=100, wait_seconds=1, clock=self.clock, sleep=self.sleep, docker=taken_by_a_winner)
        self.assertEqual(["the_winner"], [box.labels[OWNER_LABEL] for box in self.engine.boxes.values()])
        self.now, self.engine = 0.0, Engine(on_start=self.job_that_prints_the_refusal(0.0))
        with contextlib.redirect_stderr(io.StringIO()) as error, self.assertRaisesRegex(SlotError, "cannot be read"):
            run_in_slot(self.build, running=lambda _: [], deadline_seconds=100, docker=self.reread_fails(later_reads_fail=True))
        self.assertEqual("", error.getvalue())

    def test_no_launch_is_dispatched_at_or_after_the_deadline_when_the_arguments_use_up_the_wait(self) -> None:
        """The probe: building the arguments came after the last clock check, so a launch started at exactly the deadline."""
        for taken in (1.0, 1.5):
            self.now, self.engine = 0.0, Engine()

            def build(options: Sequence[str], taken: float = taken) -> list[str]:
                self.now += taken
                return self.build(options)

            with self.subTest(taken=taken):
                with self.assertRaisesRegex(SlotBusy, "wait of 1 seconds ended"):
                    run_in_slot(
                        build, running=lambda _: [], deadline_seconds=100, wait_seconds=1, clock=self.clock, sleep=self.sleep, docker=self.engine.docker
                    )
                self.assertEqual([], self.engine.launches())

    def test_a_finished_job_has_its_container_removed_by_id_whatever_its_exit_status(self) -> None:
        for code in (0, 1, 42):
            self.engine = Engine(on_start=finishes(code))
            with self.subTest(code=code):
                self.assertEqual(code, self.go().returncode)
                self.assertEqual({}, self.engine.boxes)
                self.assertIn(["container", "rm", "--force", "--volumes", f"{1:064x}"], self.engine.calls)

    def test_a_finished_job_whose_container_cannot_be_removed_fails_whatever_it_returned(self) -> None:
        """A job that succeeded and one that failed: the launch raises ``SlotError`` with the container that is left, and its result is not returned. The
        standard error holds nothing of the engine's reply."""
        for code in (0, 3):
            self.engine = Engine(on_start=finishes(code), removal_fails=True)
            with self.subTest(code=code), contextlib.redirect_stderr(io.StringIO()) as error, self.assertRaisesRegex(SlotError, f"still there.*{1:064x}"):
                self.go()
            self.assertEqual("", error.getvalue())
            self.assertEqual(1, len(self.engine.boxes))

    def test_an_interrupt_or_a_failure_whose_cleanup_fails_says_so_in_fixed_text(self) -> None:
        """The probe: an interrupt while the removal fails. The old code hid the cleanup error and said nothing."""
        for kind in (KeyboardInterrupt, OSError):
            self.engine = Engine(removal_fails=True)

            def end(engine: Engine, box: Box, kind: type[BaseException] = kind) -> CompletedProcess[str]:
                raise kind

            self.engine.on_start = end
            with self.subTest(kind=kind.__name__), contextlib.redirect_stderr(io.StringIO()) as error, self.assertRaises(kind):
                self.go()
            self.assertEqual(slot.UNPROVEN_LINE, error.getvalue())

    def test_a_deadline_whose_cleanup_fails_names_the_surviving_container_and_its_state(self) -> None:
        self.engine.on_start = killed
        self.engine.removal_fails = True
        with self.assertRaisesRegex(SlotError, f"{1:064x} \\(exited\\)"):
            self.go()

    def test_an_interrupt_that_lands_in_the_cleanup_does_not_skip_the_removal(self) -> None:
        """Ctrl-C during the stop of a container, after a success and after a deadline: the removal is run again and the interrupt is raised."""
        for start in (finishes(), killed):
            self.engine = Engine(on_start=start)
            pressed: list[bool] = []

            def docker(arguments: Sequence[str], timeout: float, pressed: list[bool] = pressed) -> CompletedProcess[str]:
                if arguments[:2] in (["container", "stop"], ["container", "rm"]) and not pressed:
                    pressed.append(True)
                    raise KeyboardInterrupt
                return self.engine.docker(arguments, timeout)

            with self.subTest(start=start.__name__), self.assertRaises(KeyboardInterrupt):
                run_in_slot(self.build, running=lambda _: [], deadline_seconds=1, docker=docker)
            self.assertEqual({}, self.engine.boxes)

    def test_an_interrupt_in_the_removal_of_an_owned_container_does_not_skip_it(self) -> None:
        """``remove_owned`` is the second cleanup of a run over SSH that ended with no result of its own."""
        self.engine.hold(owner="mine")
        pressed: list[bool] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            if arguments[:2] == ["container", "stop"] and not pressed:
                pressed.append(True)
                raise KeyboardInterrupt
            return self.engine.docker(arguments, timeout)

        with self.assertRaises(KeyboardInterrupt):
            slot.remove_owned(docker, "mine")
        self.assertEqual({}, self.engine.boxes)

    def test_a_free_slot_is_required_and_the_refusal_names_the_holding_container_and_its_state(self) -> None:
        slot.require_free(self.engine.docker)
        held = self.engine.hold(state="paused")
        with self.assertRaisesRegex(SlotBusy, f"{held.id} \\(paused\\)|\\(paused\\).*{held.id}"):
            slot.require_free(self.engine.docker)

    def test_no_launcher_of_the_repository_removes_its_container_with_the_run_option(self) -> None:
        """The container that is left after the job is the engine's proof that the create succeeded, so the shared cleanup removes it and ``--rm`` does not."""
        for path in ("scripts/stack/spark_run.py", "scripts/ingestion/table_checks.py"):
            with self.subTest(path=path):
                self.assertNotIn('"--rm"', (ROOT / path).read_text())

    def test_a_container_of_a_killed_launcher_holds_the_slot_for_every_later_launcher(self) -> None:
        """A restart of the code location clears its memory file system and every file in it: the container is what holds the slot."""
        self.engine.on_start = killed
        with self.assertRaises(TimeoutExpired):
            self.go()
        self.engine.hold(owner="a_launcher_that_is_gone")
        with self.assertRaisesRegex(SlotBusy, SLOT_NAME):
            self.go()
        source = (ROOT / "scripts" / "stack" / "spark_slot.py").read_text()
        for word in ("fcntl", "LOCK_FILE", "flock"):
            self.assertNotIn(word, source)

    def test_a_job_that_passes_its_deadline_is_stopped_and_removed_by_id_before_the_deadline_is_reported(self) -> None:
        self.engine.on_start = killed
        with self.assertRaises(TimeoutExpired):
            self.go()
        self.assertEqual({}, self.engine.boxes)
        box_id = f"{1:064x}"
        self.assertIn(["container", "stop", "--time", str(slot.STOP_SECONDS), box_id], self.engine.calls)
        self.assertIn(["container", "rm", "--force", "--volumes", box_id], self.engine.calls)
        self.engine.on_start = finishes()
        self.assertEqual(0, self.go().returncode)

    def test_a_container_that_cannot_be_removed_is_a_slot_error_and_not_the_deadline(self) -> None:
        self.engine.on_start = killed
        self.engine.removal_fails = True
        with self.assertRaisesRegex(SlotError, f"{SLOT_NAME}.*still there"):
            self.go()

    def test_the_cleanup_removes_only_the_container_that_carries_its_own_owner(self) -> None:
        foreign = self.engine.hold(owner="another_launch")
        slot.remove_owned(self.engine.docker, "mine")
        unlabeled = Engine()
        unlabeled.hold(owner="")
        slot.remove_owned(unlabeled.docker, "mine")
        self.assertIn(foreign.id, self.engine.boxes)
        self.assertEqual(1, len(unlabeled.boxes))
        for engine in (self.engine, unlabeled):
            self.assertFalse([call for call in engine.calls if call[:2] in (["container", "stop"], ["container", "rm"])])

    def test_an_interrupt_ends_the_container_of_this_launch_and_a_failed_cleanup_hides_nothing(self) -> None:
        def interrupt(engine: Engine, box: Box) -> CompletedProcess[str]:
            raise KeyboardInterrupt

        self.engine.on_start = interrupt
        with self.assertRaises(KeyboardInterrupt):
            self.go()
        self.assertEqual({}, self.engine.boxes)
        self.engine.removal_fails = True
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(KeyboardInterrupt):
            self.go()

    def test_a_wait_ends_when_the_holder_is_gone_and_not_later_than_its_deadline(self) -> None:
        holder = self.engine.hold()
        seen: list[float] = []

        def read(seconds: float) -> list[str]:
            seen.append(self.now)
            if self.now >= 20:
                self.engine.boxes.pop(holder.id, None)
            return []

        self.go(read, wait=60, poll=10)
        self.assertEqual([0.0, 10.0, 20.0], seen)
        self.assertEqual(1, len(self.engine.launches()))
        self.now = 0
        self.engine.hold()
        with self.assertRaises(SlotBusy):
            self.go(wait=25, poll=10)
        self.assertEqual(25, self.now)

    def test_a_wait_shorter_than_the_poll_ends_at_its_deadline_and_never_admits_after_it(self) -> None:
        self.engine.hold()
        with self.assertRaises(SlotBusy):
            self.go(wait=1)
        self.assertEqual(1, self.now)

    def test_a_free_reading_that_arrives_after_the_deadline_does_not_admit_even_the_first_one(self) -> None:
        """The read takes 4 seconds, so the slot looked free after the wait of 2 seconds ended. The old code admitted the first reading whatever the wait."""

        def slow(seconds: float) -> list[str]:
            self.now += 4
            return []

        with self.assertRaisesRegex(SlotBusy, "wait of 2 seconds ended"):
            self.go(slow, wait=2)
        self.assertEqual([], self.engine.launches())

    def test_with_no_wait_the_first_reading_admits_a_free_slot_however_long_it_takes(self) -> None:
        def slow(seconds: float) -> list[str]:
            self.now += 30
            return []

        self.assertEqual(0, self.go(slow).returncode)

    def test_every_read_gets_the_time_that_is_left_of_the_wait_and_never_more_than_the_read_limit(self) -> None:
        timeouts: list[float] = []

        def recording(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            timeouts.append(timeout)
            return self.engine.docker(arguments, timeout)

        self.engine.hold()
        with self.assertRaises(SlotBusy):
            run_in_slot(
                self.build,
                running=self.record_read,
                deadline_seconds=100,
                wait_seconds=10,
                poll_seconds=4,
                clock=self.clock,
                sleep=self.sleep,
                docker=recording,
            )
        self.assertEqual([10, 6, 2], self.reads)
        self.assertEqual([10, 6, 2], timeouts)
        self.reads.clear()
        self.engine.boxes.clear()
        self.go(wait=500)
        self.assertEqual([slot.READ_SECONDS], self.reads)
        self.reads.clear()
        self.go()
        self.assertEqual([slot.READ_SECONDS], self.reads)

    def test_a_wait_that_is_not_a_finite_number_that_is_0_or_more_is_refused_before_anything_is_read(self) -> None:
        for wait in (float("nan"), float("inf"), float("-inf"), -1.0):
            with self.subTest(wait=wait), self.assertRaises(SlotError):
                self.go(wait=wait)
        self.assertEqual([], self.reads)
        self.assertEqual([], self.engine.calls)

    def test_the_seconds_parser_takes_finite_numbers_that_are_0_or_more_and_nothing_else(self) -> None:
        self.assertEqual(0.0, slot.finite_seconds("0"))
        self.assertEqual(2.5, slot.finite_seconds("2.5"))
        for text in ("nan", "inf", "-inf", "-1", "1e999", "", "two"):
            with self.subTest(text=text), self.assertRaises(Exception) as caught:
                slot.finite_seconds(text)
            self.assertEqual("ArgumentTypeError", type(caught.exception).__name__)

    def test_a_container_that_cannot_be_read_is_a_slot_error_and_not_a_free_slot(self) -> None:
        def broken(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            return CompletedProcess(arguments, 1, "", "")

        def slow(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            raise TimeoutExpired("docker", timeout)

        for docker in (broken, slow):
            with self.subTest(docker=docker.__name__), self.assertRaisesRegex(SlotError, "cannot be read"):
                run_in_slot(self.build, running=lambda _: [], deadline_seconds=1, docker=docker)


class WarnedReadTest(unittest.TestCase):
    """A listing of the slot with a diagnostic beside it can be cut or stale, so it is no answer: it admits no launch and names no container."""

    def test_a_warned_listing_is_no_answer_whether_it_names_a_container_or_not(self) -> None:
        row = f"{'0' * 64}|running|{'1' * 32}\n"
        for case, out in {"empty": "", "a container": row}.items():

            def docker(words: Sequence[str], timeout: float, out: str = out) -> CompletedProcess[str]:
                return CompletedProcess(list(words), 0, out, "synthetic slot read incomplete\n")

            for read in (slot.slot_container, slot.require_free):
                with self.subTest(case=case, read=read.__name__):
                    with self.assertRaises(SlotError) as refused:
                        read(docker)
                    self.assertNotIsInstance(refused.exception, SlotBusy)
                    self.assertNotIn("synthetic slot read incomplete", str(refused.exception))


class CleanupRetryTest(unittest.TestCase):
    """The cleanup of a launch reads and removes again within its one deadline, keeps every ID it listed and calls the slot free only after a clean listing
    that came back before the deadline. Failed listings and removals have attempts of their own, an interrupt is raised after the cleanup ends, and a kept ID
    that a newer listing gives another owner is not removed.

    The stand-in engine fails chosen listings and removals that come after the launch. Each call takes the seconds it is given on the test's clock, so the
    deadline of the cleanup is the only thing that ends it."""

    def setUp(self) -> None:
        self.engine = Engine()
        self.now = 0.0
        self.starts: list[tuple[float, list[str], float]] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def flaky(self, *, failed_listings: Collection[int] = (), failed_removals: Collection[int] = (), slow: bool = False) -> slot.Docker:
        """An engine whose listings and removals after the launch fail at the given positions (0 is the first); ``slow`` calls take ``SLOW_CALL_SECONDS``."""
        counts = {"ls": 0, "rm": 0}

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            words = list(arguments)
            self.starts.append((self.now, words, timeout))
            if slow and words[0] != "compose":
                self.now += min(timeout, SLOW_CALL_SECONDS)
            kind = words[1] if words[0] == "container" else ""
            if kind in counts and self.engine.launches():
                position = counts[kind]
                counts[kind] += 1
                if position in (failed_listings if kind == "ls" else failed_removals):
                    return CompletedProcess(words, 1, "", "")
            return self.engine.docker(words, timeout)

        return docker

    def go(self, docker: slot.Docker) -> CompletedProcess[str]:
        return run_in_slot(
            lambda options: ["compose", "run", *options, "spark_maintenance", "table_maintenance"],
            running=lambda _: [],
            deadline_seconds=100,
            clock=self.clock,
            sleep=self.sleep,
            docker=docker,
        )

    def removals(self) -> list[list[str]]:
        return [words for _, words, _ in self.starts if words[:2] == ["container", "rm"]]

    def test_a_failed_first_listing_and_a_failed_first_removal_are_tried_again_and_the_job_keeps_its_result(self) -> None:
        for start in (finishes(3), killed):
            self.engine, self.starts = Engine(on_start=start), []
            with self.subTest(start=start.__name__), contextlib.redirect_stderr(io.StringIO()) as error:
                if start is killed:
                    with self.assertRaises(TimeoutExpired):
                        self.go(self.flaky(failed_listings={0}, failed_removals={0}))
                else:
                    self.assertEqual(3, self.go(self.flaky(failed_listings={0}, failed_removals={0})).returncode)
                self.assertEqual({}, self.engine.boxes)
                self.assertEqual("", error.getvalue())
                self.assertEqual([["container", "rm", "--force", "--volumes", ID_ONE]] * 2, self.removals())
                (first, second) = [at for at, words, _ in self.starts if words[:2] == ["container", "rm"]]
                self.assertEqual(slot.RETRY_PAUSE_SECONDS, second - first, "a retry waits its pause after a failure")

    def test_after_a_failed_removal_the_id_is_removed_again_only_after_a_listing_names_it_again(self) -> None:
        """Listing 0 finds the container and removal 0 fails. Listings 1 and 2 fail: no removal follows them, because no fresh listing says whose the
        container is. Listing 3 names it as this launch's again, removal 1 follows it, and listing 4 is clean."""
        self.engine.on_start = finishes()
        with contextlib.redirect_stderr(io.StringIO()) as error:
            self.assertEqual(0, self.go(self.flaky(failed_listings={1, 2}, failed_removals={0})).returncode)
        self.assertEqual({}, self.engine.boxes)
        self.assertEqual("", error.getvalue())
        launch = next(number for number, (_, words, _) in enumerate(self.starts) if words[0] == "compose")
        cleanup = [words[1] for _, words, _ in self.starts[launch + 1 :] if words[0] == "container"]
        self.assertEqual(["ls", "rm", "ls", "ls", "ls", "rm", "ls"], cleanup)

    def test_a_removal_that_worked_is_not_called_free_until_a_listing_is_clean(self) -> None:
        """Every listing after the removal fails: the container is gone, but nothing shows it, so the launch does not end as if the slot were free."""
        self.engine.on_start = killed
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaisesRegex(SlotError, "cannot be read"):
            self.go(self.flaky(failed_listings=set(range(1, 100))))
        self.assertEqual({}, self.engine.boxes)

    def test_a_removal_that_keeps_failing_ends_at_the_cleanup_deadline_and_names_the_container(self) -> None:
        self.engine.on_start = killed
        with self.assertRaisesRegex(SlotError, f"still there.*{ID_ONE} \\(exited\\)"):
            self.go(self.flaky(failed_removals=set(range(100)), slow=True))
        self.assertEqual(1, len(self.engine.boxes))
        self.assertGreater(len(self.removals()), 1)
        cleanup = [(at, timeout) for at, words, timeout in self.starts if words[0] == "container" and at >= self.starts_of_cleanup()]
        ends = cleanup[0][0] + slot.CLEANUP_SECONDS
        # Each call leaves the time of the stop of its own processes: KILL_WAIT_SECONDS, or half of the time that is left when that is less.
        allowed = [ends - min(process.KILL_WAIT_SECONDS, (ends - at) / 2) for at, _ in cleanup]
        for (at, timeout), end in zip(cleanup, allowed, strict=True):
            self.assertLess(at, ends)
            self.assertLessEqual(at + timeout, end + 1e-9)
        self.assertAlmostEqual(allowed[-1], cleanup[-1][0] + cleanup[-1][1])

    def starts_of_cleanup(self) -> float:
        return next(at for at, words, _ in self.starts if words[0] == "compose")

    def test_failed_listings_use_no_removal_attempt_and_the_removals_keep_their_own(self) -> None:
        """Listings 0 and 1 fail before any ID is known, and removal 0 fails: the removal is still tried again, so the slot ends free."""
        self.engine.on_start = killed
        with contextlib.redirect_stderr(io.StringIO()) as error, self.assertRaises(TimeoutExpired):
            self.go(self.flaky(failed_listings={0, 1}, failed_removals={0}))
        self.assertEqual({}, self.engine.boxes)
        self.assertEqual("", error.getvalue())
        self.assertEqual([["container", "rm", "--force", "--volumes", ID_ONE]] * 2, self.removals())

    def test_an_interrupt_during_a_removal_is_raised_after_the_cleanup_ends(self) -> None:
        """The first removal is interrupted (after the stop of the live container) and the next two listings fail: nothing is removed until listing 3
        names the container, now exited, as this launch's again, its removal works, a clean listing ends the cleanup, and only then is the interrupt
        raised, with no warning, because the slot is free."""
        self.engine.on_start = killed
        removals: list[str] = []
        failed: list[int] = []
        order: list[str] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            words = list(arguments)
            if words[0] == "container" and removals:
                order.append(words[1])
            if words[:2] == ["container", "ls"] and self.engine.launches() and self.engine.boxes and removals and len(failed) < 2:
                failed.append(1)
                return CompletedProcess(words, 1, "", "")
            if words[:2] == ["container", "rm"]:
                removals.append(words[-1])
                if len(removals) == 1:
                    raise KeyboardInterrupt
            return self.engine.docker(words, timeout)

        with contextlib.redirect_stderr(io.StringIO()) as error, self.assertRaises(KeyboardInterrupt):
            self.go(docker)
        self.assertEqual({}, self.engine.boxes)
        self.assertEqual("", error.getvalue())
        self.assertEqual([ID_ONE, ID_ONE], removals)
        self.assertEqual(["ls", "ls", "ls", "rm", "ls"], order, "after the interrupted removal, the next removal follows listing 3")

    def test_an_interrupted_removal_is_not_sent_again_while_no_listing_names_the_container(self) -> None:
        """The first removal is interrupted and every later listing fails: no listing after it says whose the container is, so nothing is removed again,
        the slot is not free, and the interrupt is raised after the warning."""
        self.engine.on_start = killed
        removals: list[str] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            words = list(arguments)
            if words[:2] == ["container", "ls"] and self.engine.launches() and removals:
                return CompletedProcess(words, 1, "", "")
            if words[:2] == ["container", "rm"]:
                removals.append(words[-1])
                raise KeyboardInterrupt
            return self.engine.docker(words, timeout)

        with contextlib.redirect_stderr(io.StringIO()) as error, self.assertRaises(KeyboardInterrupt):
            self.go(docker)
        self.assertEqual(1, len(self.engine.boxes))
        self.assertIn(slot.UNPROVEN_TEXT, error.getvalue())
        self.assertEqual([ID_ONE], removals)

    def test_a_newer_listing_that_names_another_owner_blocks_the_removal_and_the_slot_is_not_free(self) -> None:
        """Listing 0 names the container as this launch's and its removal fails. Listing 1 names the same ID with another launch's owner: nothing removes
        it, and the cleanup reports it."""
        self.engine.hold(owner="another-run", state="exited")
        listings: list[int] = []
        removals: list[str] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            words = list(arguments)
            if words[:2] == ["container", "ls"]:
                listings.append(1)
                if len(listings) == 1:
                    return CompletedProcess(words, 0, f"{ID_ONE}|exited|this-run\n", "")
            if words[:2] == ["container", "rm"]:
                removals.append(words[-1])
                if len(removals) == 1:
                    return CompletedProcess(words, 1, "", "")
            return self.engine.docker(words, timeout)

        report = slot.clear_owned(docker, "this-run", teardown=cleanup_engine.Teardown(slot.CLEANUP_SECONDS, clock=self.clock, sleep=self.sleep))
        self.assertEqual([ID_ONE], removals)
        self.assertEqual(1, len(self.engine.boxes))
        self.assertIsNotNone(report)
        self.assertRegex(report or "", f"another launch.*{ID_ONE}")
        self.assertEqual(2, len(listings), "a conflict ends the cleanup: no listing follows it")

    def test_a_clean_listing_that_comes_back_after_the_deadline_does_not_free_the_slot(self) -> None:
        self.engine.on_start = killed
        reads: list[float] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            words = list(arguments)
            if words[:2] == ["container", "ls"] and self.engine.launches():
                reads.append(self.now)
                if len(reads) == 2:
                    self.now = reads[0] + slot.CLEANUP_SECONDS + 1
            return self.engine.docker(words, timeout)

        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SlotError):
            self.go(docker)

    def test_no_call_starts_when_a_pause_ends_at_the_deadline(self) -> None:
        """The first listing fails and takes all but one pause of the cleanup's time: the pause before the retry ends at the deadline, so no listing starts
        after it and the slot is not called free."""
        self.engine.on_start = killed
        listings: list[float] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            words = list(arguments)
            if words[:2] == ["container", "ls"] and self.engine.launches():
                listings.append(self.now)
                if len(listings) == 1:
                    self.now += slot.CLEANUP_SECONDS - slot.RETRY_PAUSE_SECONDS
                    return CompletedProcess(words, 1, "", "")
            return self.engine.docker(words, timeout)

        with contextlib.redirect_stderr(io.StringIO()), self.assertRaisesRegex(SlotError, "cannot be read"):
            self.go(docker)
        self.assertEqual(1, len(listings))

    def test_the_cleanup_runs_its_commands_after_a_stop_that_came_before_it(self) -> None:
        """A stop arrived before the cleanup, so the stop rule refuses every new command but a cleanup's: each command of the slot's cleanup runs, and the
        container is removed."""
        self.engine.hold(owner="this-run", state="exited")

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            run_command("true", [], timeout=10)
            return self.engine.docker(list(arguments), timeout)

        with run_save.stop_rule() as controller:
            controller.arrived.append(signal.SIGTERM)
            report = slot.clear_owned(docker, "this-run", teardown=cleanup_engine.Teardown(slot.CLEANUP_SECONDS, clock=self.clock, sleep=self.sleep))
        self.assertIsNone(report)
        self.assertEqual({}, self.engine.boxes)

    def test_an_interrupted_cleanup_goes_on_within_its_one_deadline(self) -> None:
        """The first removal is interrupted, and every later removal fails; each call takes all the time that it is given: no call of the cleanup ends
        after the deadline that was set when it began."""
        self.engine.on_start = killed
        flaky = self.flaky(failed_removals=set(range(100)), slow=True)
        removals: list[str] = []

        def docker(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            if list(arguments[:2]) == ["container", "rm"]:
                removals.append(arguments[-1])
                if len(removals) == 1:
                    self.starts.append((self.now, list(arguments), 0.0))
                    raise KeyboardInterrupt
            return flaky(arguments, timeout)

        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(KeyboardInterrupt):
            self.go(docker)
        cleanup = [(at, timeout) for at, words, timeout in self.starts if words[0] == "container" and at >= self.starts_of_cleanup()]
        first = cleanup[0][0]
        self.assertGreater(len(removals), 1)
        self.assertLessEqual(max(at + timeout for at, timeout in cleanup), first + slot.CLEANUP_SECONDS)


OURS, OTHER = "1" * 32, "2" * 32


class ReadEngine:
    """One container of the slot's name, ``ID_ONE``, owned by ``owner``: read ``n`` (from 1) gives the owner ``replies[n]``, or fails for ``None``; the first
    ``fail_removals`` removals fail, and a removal that works takes the container away. ``present`` says whether the container is there."""

    def __init__(self, replies: dict[int, str | None] | None = None, fail_removals: int = 0, *, owner: str = OURS, present: bool = True) -> None:
        self.replies, self.fail_removals, self.owner = replies or {}, fail_removals, owner
        self.present = present
        self.reads = 0
        self.removed_after: list[int] = []

    def docker(self, arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
        words = list(arguments)
        if words[:2] == ["container", "ls"]:
            self.reads += 1
            label = self.replies.get(self.reads, self.owner if self.present else "")
            if label is None:
                return CompletedProcess(words, 1, "", "")
            return CompletedProcess(words, 0, f"{ID_ONE}|exited|{label}\n" if label else "", "")
        if words[:2] == ["container", "rm"] and words[-1] == ID_ONE:
            self.removed_after.append(self.reads)
            if len(self.removed_after) <= self.fail_removals:
                return CompletedProcess(words, 1, "", "")
            self.present = False
            return CompletedProcess(words, 0, "", "")
        raise AssertionError(f"an unexpected command: {words[:2]}")


class TeardownStateTest(unittest.TestCase):
    """One cleanup state per teardown (``cleanup_engine.Teardown``): every retry of the teardown uses it, a removal follows only a fresh listing that agrees,
    and listings go on after the removals are used up."""

    def setUp(self) -> None:
        separate_runs(self)
        self.now = 0.0

    def teardown(self) -> cleanup_engine.Teardown:
        return cleanup_engine.Teardown(slot.CLEANUP_SECONDS, clock=lambda: self.now, sleep=self.sleep)

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def test_a_conflict_that_one_cleanup_recorded_blocks_every_later_cleanup_of_the_same_teardown(self) -> None:
        engine = ReadEngine(replies={2: OTHER}, fail_removals=1)
        teardown = self.teardown()
        first = slot.settle_owned(engine.docker, OURS, teardown=teardown)
        second = slot.settle_owned(engine.docker, OURS, teardown=teardown)
        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        self.assertRegex(second or "", "another launch")
        self.assertEqual([1], engine.removed_after)
        self.assertEqual(2, engine.reads, "no call of the teardown follows the conflict")
        self.assertTrue(engine.present)

    def test_a_final_cleanup_that_names_no_teardown_takes_the_runs_teardown_and_its_conflict(self) -> None:
        """A runner's final cleanup (``settle_owned`` with only the owner) takes the teardown of the owner's run: a conflict that an earlier cleanup of the
        run recorded fails it and nothing more is sent, so the other launch's container is never removed."""
        owner = slot.new_owner()
        engine = ReadEngine(replies={2: OTHER}, fail_removals=1)
        engine.owner = owner
        self.assertIsNotNone(slot.settle_owned(engine.docker, owner))
        reads = engine.reads
        self.assertIsNotNone(slot.settle_owned(engine.docker, owner))
        self.assertEqual(reads, engine.reads, "the final cleanup sends nothing after the run's conflict")
        self.assertTrue(engine.present)

    def test_after_a_failed_removal_no_removal_follows_until_a_fresh_listing_agrees(self) -> None:
        """Removal 1 fails and listing 2 fails: the next removal waits for listing 3, which names the container as this launch's again."""
        engine = ReadEngine(replies={2: None}, fail_removals=1)
        self.assertIsNone(slot.clear_owned(engine.docker, OURS, teardown=self.teardown()))
        self.assertEqual([1, 3], engine.removed_after)
        self.assertFalse(engine.present)

    def test_a_failed_stop_is_followed_by_a_listing_and_not_by_the_removal(self) -> None:
        """The first stop of the live container fails: the removal waits for a listing that names the container as this launch's again."""
        calls: list[str] = []

        def docker(arguments: Sequence[str], _timeout: float) -> CompletedProcess[str]:
            words = list(arguments)
            calls.append(words[1])
            if words[1] == "ls":
                return CompletedProcess(words, 0, "" if "rm" in calls else f"{ID_ONE}|running|{OURS}\n", "")
            return CompletedProcess(words, 1 if words[1] == "stop" and calls.count("stop") == 1 else 0, "", "")

        self.assertIsNone(slot.clear_owned(docker, OURS, teardown=self.teardown()))
        self.assertEqual(["ls", "stop", "ls", "stop", "rm", "ls"], calls)

    def test_a_client_stop_that_was_not_confirmed_keeps_the_teardown_not_clean_after_a_clean_listing(self) -> None:
        """The removal's own client process may survive its stop (``ProcessGroupSurvived``), and the next listing shows the slot free: the teardown is still
        not clean, because a stop that it attempted was not confirmed."""
        calls: list[str] = []

        def docker(arguments: Sequence[str], _timeout: float) -> CompletedProcess[str]:
            words = list(arguments)
            calls.append(words[1])
            if words[1] == "ls":
                return CompletedProcess(words, 0, "" if "rm" in calls else f"{ID_ONE}|exited|{OURS}\n", "")
            raise process.ProcessGroupSurvived("a process of the stand-in client may be left")

        report = slot.settle_owned(docker, OURS)
        self.assertEqual(["ls", "rm", "ls"], calls)
        self.assertIsNotNone(report)
        self.assertIn("process", report or "")

    def test_two_cleanups_of_one_teardown_in_two_threads_run_one_after_the_other(self) -> None:
        """A stall watch's cleanup still runs when the launch's own cleanup starts in another thread: the second waits until the first ends, so their
        listings and removals never interleave, and the second sees the slot free."""
        teardown = cleanup_engine.Teardown(slot.CLEANUP_SECONDS)
        present = [True]
        calls: list[tuple[str, str]] = []
        removing, second_started = threading.Event(), threading.Event()

        def docker(arguments: Sequence[str], _timeout: float) -> CompletedProcess[str]:
            words = list(arguments)
            calls.append((threading.current_thread().name, words[1]))
            if words[1] == "rm":
                removing.set()
                second_started.wait(5)
                time.sleep(0.2)
                present[0] = False
            elif present[0]:
                return CompletedProcess(words, 0, f"{ID_ONE}|exited|{OURS}\n", "")
            return CompletedProcess(words, 0, "", "")

        reports: dict[str, str | None] = {}

        def cleanup() -> None:
            reports[threading.current_thread().name] = slot.settle_owned(docker, OURS, teardown=teardown)

        watch = threading.Thread(target=cleanup, name="watch")
        watch.start()
        self.assertTrue(removing.wait(5))
        launch = threading.Thread(target=cleanup, name="launch")
        launch.start()
        second_started.set()
        for thread in (watch, launch):
            thread.join(10)
            self.assertFalse(thread.is_alive())
        self.assertEqual([("watch", "ls"), ("watch", "rm"), ("watch", "ls"), ("launch", "ls")], calls)
        self.assertEqual({"watch": None, "launch": None}, reports)

    def test_listings_go_on_after_the_removals_are_used_up(self) -> None:
        """Removals 1 and 2 fail and removal 3 works; listing 4 fails: listing 5 still runs and shows the slot free."""
        engine = ReadEngine(replies={4: None}, fail_removals=2)
        self.assertIsNone(slot.clear_owned(engine.docker, OURS, teardown=self.teardown()))
        self.assertEqual([1, 2, 3], engine.removed_after)
        self.assertEqual(5, engine.reads)

    def test_the_failed_listings_of_a_phase_are_counted_across_its_retries(self) -> None:
        engine = ReadEngine(replies=dict.fromkeys(range(1, 100)))
        teardown = self.teardown()
        with teardown.phase():
            self.assertIsNotNone(slot.settle_owned(engine.docker, OURS, teardown=teardown))
            self.assertIsNotNone(slot.settle_owned(engine.docker, OURS, teardown=teardown))
        self.assertEqual(slot.CLEANUP_ATTEMPTS, engine.reads)

    def test_the_deadline_of_a_phase_is_set_once_and_holds_for_its_later_cleanups(self) -> None:
        engine = ReadEngine(present=False)
        teardown = self.teardown()
        with teardown.phase():
            self.assertIsNone(slot.settle_owned(engine.docker, OURS, teardown=teardown))
            self.now += slot.CLEANUP_SECONDS
            self.assertIsNotNone(slot.settle_owned(engine.docker, OURS, teardown=teardown))
        self.assertEqual(1, engine.reads, "no call starts after the phase's one deadline")

    def test_each_command_of_the_cleanup_runs_under_the_cleanup_s_deadline(self) -> None:
        """The launcher's stop of each command's processes takes the cleanup's teardown (``cleanup_engine.current``) and so its deadline: it cannot end
        after it."""
        seen: list[float | None] = []

        def docker(words: Sequence[str], _seconds: float) -> CompletedProcess[str]:
            seen.append(getattr(cleanup_engine.current(), "deadline", None))
            return CompletedProcess(list(words), 0, "", "")

        started = time.monotonic()
        self.assertIsNone(slot.clear_owned(docker, OURS))
        self.assertEqual(1, len(seen))
        self.assertAlmostEqual(started + slot.CLEANUP_SECONDS, seen[0] or 0.0, delta=1.0)

    def test_a_command_of_the_cleanup_and_the_stop_of_its_process_end_by_the_cleanup_deadline(self) -> None:
        """Each Docker command of the cleanup runs through the launcher and never ends by itself: its own deadline and the stop of its program (the
        enumerations of the processes included) end before the cleanup's deadline, and the command's process is gone."""
        recorded = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="slot_cli_"))) / "pids"
        program = "import os, sys, time; open(sys.argv[1], 'a').write(str(os.getpid()) + chr(10)); time.sleep(30)"
        reads: list[tuple[float, float]] = []
        real_members = cleanup_engine.session_members

        def members(session: int, check: Callable[[], None]) -> list[int]:
            cleanup = cleanup_engine.current()
            reads.append((time.monotonic(), cleanup.begin() if cleanup is not None else 0.0))
            return real_members(session, check)

        def docker(_words: Sequence[str], seconds: float) -> CompletedProcess[str]:
            return run_command(sys.executable, ["-c", program, str(recorded)], timeout=seconds)

        self.enterContext(mock.patch.object(process, "KILL_WAIT_SECONDS", 0.5))
        self.enterContext(mock.patch.object(slot, "CLEANUP_SECONDS", 2.0))
        self.enterContext(mock.patch.object(cleanup_engine, "session_members", members))
        started = time.monotonic()
        report = slot.clear_owned(docker, OURS)
        ended = time.monotonic()
        self.assertIsNotNone(report)
        self.assertTrue(reads, "the command's stop enumerated the processes")
        self.assertEqual([], [(at, ends) for at, ends in reads if at >= ends], "no read starts at or after the cleanup's deadline")
        self.assertLess(max(ends for _, ends in reads), started + 2.0 + 0.1, "the stop's deadline is the cleanup's, not its own")
        self.assertLess(ended - started, 2.0 + 0.3)
        for pid in (int(line) for line in recorded.read_text().split()):
            with self.subTest(pid=pid), self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)


class OccupancyTest(unittest.TestCase):
    """A container that is alive holds the slot, whatever an older container of the same service name says."""

    ROWS = {"running": "spark_silver|running|none|0|false|0", "exited": "spark_silver|exited|none|0|false|0", "created": "spark_silver|created|none|0|false|0"}

    def test_a_running_container_wins_over_an_exited_one_of_the_same_name_in_either_order(self) -> None:
        for text in ("running", "exited"), ("exited", "running"):
            with self.subTest(order=text):
                found = groups.parse_inspect("\n".join(self.ROWS[name] for name in text))
                self.assertEqual("running", found["spark_silver"].state)

    def test_every_live_state_is_kept_over_a_stopped_one(self) -> None:
        for live in ("running", "restarting", "paused"):
            for stopped in ("exited", "dead", "created"):
                with self.subTest(live=live, stopped=stopped):
                    rows = f"spark_silver|{stopped}|none|0|false|0\nspark_silver|{live}|none|0|false|0\nspark_silver|{stopped}|none|0|false|0"
                    self.assertEqual(live, groups.parse_inspect(rows)["spark_silver"].state)

    def test_two_stopped_containers_keep_the_last_one_as_before(self) -> None:
        rows = "spark_silver|exited|none|3|false|0\nspark_silver|dead|none|4|false|0"
        self.assertEqual("dead", groups.parse_inspect(rows)["spark_silver"].state)

    def test_the_running_services_hold_the_service_of_a_live_one_off_next_to_an_exited_one(self) -> None:
        settings = groups.Settings(compose_directory=ROOT / "compose", project="stack_example")
        listing = f"{ID_ONE}\n{ID_TWO}\n"
        inspected = f"{ID_ONE}|stack_example|False|{self.ROWS['exited']}\n{ID_TWO}|stack_example|True|{self.ROWS['running']}\n"
        with mock.patch.object(groups, "docker", side_effect=[listing, inspected]):
            self.assertIn("spark_silver", groups.running_services(settings, load_limits(LIMITS_FILE)))
            self.assertEqual({"spark_silver"}, set(spark_holders({"spark_silver"})))


class PausedTest(unittest.TestCase):
    """A paused or restarting container holds its memory and the slot, and an exited or created one does not."""

    def alive(self, state: str, timeout: float | None = None) -> frozenset[str]:
        settings = groups.Settings(compose_directory=ROOT / "compose", project="stack_example")
        with mock.patch.object(groups, "docker", side_effect=[f"{ID_ONE}\n", f"{ID_ONE}|stack_example|False|spark_silver|{state}|none|0|false|0\n"]) as asked:
            found = (
                groups.running_services(settings, load_limits(LIMITS_FILE))
                if timeout is None
                else groups.running_services(settings, load_limits(LIMITS_FILE), timeout)
            )
        self.timeouts = [call.kwargs["timeout"] for call in asked.call_args_list]
        return found

    def test_a_running_paused_or_restarting_service_is_alive_and_a_stopped_one_is_not(self) -> None:
        for state in ("running", "paused", "restarting"):
            with self.subTest(state=state):
                self.assertEqual(frozenset({"spark_silver"}), self.alive(state))
        for state in ("exited", "created", "dead", "removing"):
            with self.subTest(state=state):
                self.assertEqual(frozenset(), self.alive(state))

    def test_the_two_reads_together_take_at_most_the_seconds_they_are_given(self) -> None:
        self.alive("paused", 8)
        self.assertEqual(8, self.timeouts[0])
        self.assertLessEqual(self.timeouts[1], 8)
        settings = groups.Settings(compose_directory=ROOT / "compose", project="stack_example")
        with mock.patch.object(groups, "docker", return_value=""), mock.patch("scripts.stack.groups.time.monotonic", side_effect=[0.0, 0.0]):
            self.assertEqual(frozenset(), groups.running_services(settings, load_limits(LIMITS_FILE), 3))
        ticks = iter([0.0, 5.0])
        with (
            mock.patch.object(groups, "docker", return_value=f"{ID_ONE}\n"),
            mock.patch("scripts.stack.groups.time.monotonic", side_effect=lambda: next(ticks)),
            self.assertRaisesRegex(groups.GroupError, "timed out after 3 seconds"),
        ):
            groups.running_services(settings, load_limits(LIMITS_FILE), 3)


class GroupUpTest(unittest.TestCase):
    """``group-up`` starts no Spark group: a stopped container of an older version keeps its old entry point under ``up --no-recreate``."""

    def setUp(self) -> None:
        self.settings = groups.Settings(compose_directory=ROOT / "compose", project="stack_example", available_mib=PLENTY)

    def patched(self) -> contextlib.ExitStack:
        stack = contextlib.ExitStack()
        self.docker = stack.enter_context(mock.patch.object(groups, "docker", return_value=""))
        # The guard's start of a group, which the group command runs in place of its own Compose up (scripts/stack/guard/compose_guard.py).
        self.start = stack.enter_context(mock.patch.object(groups, "start", return_value=[]))
        self.states = stack.enter_context(mock.patch.object(groups, "read_states", return_value={}))
        self.running = stack.enter_context(mock.patch.object(groups, "running_services", return_value=frozenset()))
        stack.enter_context(mock.patch.object(groups, "wait_ready"))
        return stack

    def test_every_spark_group_is_refused_before_compose_starts_a_container_or_anything_is_read(self) -> None:
        for group in SPARK_GROUPS:
            with self.subTest(group=group), self.patched(), self.assertRaises(groups.GroupError) as caught:
                groups.start_group(self.settings, group)
            self.assertIn(group, str(caught.exception))
            self.assertIn("spark_run", str(caught.exception))
            self.docker.assert_not_called()
            self.start.assert_not_called()
            self.states.assert_not_called()
            self.running.assert_not_called()

    def test_the_command_ends_with_exit_status_1_and_a_refusal_for_a_spark_group_and_starts_nothing(self) -> None:
        for group in SPARK_GROUPS:
            error = io.StringIO()
            with (
                self.subTest(group=group),
                self.patched(),
                contextlib.redirect_stderr(error),
                mock.patch.dict("os.environ", {"STACK_TEST_AVAILABLE_MIB": str(PLENTY)}),
            ):
                status = groups.main(["up", group, "--compose-directory", str(ROOT / "compose"), "--project", "stack_example"])
            self.assertEqual(1, status)
            self.assertIn("groups: refused: group-up never starts a Spark group", error.getvalue())
            self.assertIn("spark_run", error.getvalue())
            self.docker.assert_not_called()
            self.start.assert_not_called()

    def test_a_group_that_is_not_a_spark_group_still_starts(self) -> None:
        with self.patched():
            groups.start_group(self.settings, "supporting")
            self.start.assert_called_once()

    def test_a_group_down_of_a_spark_group_is_still_allowed(self) -> None:
        with self.patched():
            groups.stop_group(self.settings, "batch_silver")


class OneOffTest(unittest.TestCase):
    """The table checks one-off holds the slot as long as its container exists, and does not start while a Spark container of any launcher is alive."""

    def setUp(self) -> None:
        self.engine = Engine()
        self.enterContext(mock.patch.object(slot, "run_command", self.engine.run_command))
        self.settings = groups.Settings(compose_directory=ROOT / "compose", project="stack_example")
        # The manual launcher keeps the output of a job in a local file; a temporary folder stands in for runs/local.
        self.enterContext(mock.patch.object(operator_output, "LOCAL_FOLDER", Path(self.enterContext(tempfile.TemporaryDirectory()))))
        self.staging = Path("/opt/dagster/staging/run_one")

    def runner(self, running: list[str] | None = None) -> run.Runner:
        return run.compose_runner(
            self.settings, volume="stack_example_table_check_staging", directory="/opt/dagster/staging", deadline_seconds=77, running=lambda _: running or []
        )

    def manual(self) -> tuple[int, str]:
        error = io.StringIO()
        with contextlib.redirect_stderr(error), contextlib.redirect_stdout(io.StringIO()):
            return spark_run.main(["table_maintenance", "--dry-run"], running=lambda _: []), error.getvalue()

    def test_a_job_of_another_group_that_runs_refuses_the_start_and_no_container_is_made(self) -> None:
        for holder in SPARK_SERVICES:
            with self.subTest(holder=holder), self.assertRaisesRegex(run.TableChecksError, holder):
                self.runner([holder])(self.staging)
            self.assertEqual([], self.engine.launches())

    def test_the_container_has_the_slots_name_and_the_options_come_before_the_service(self) -> None:
        self.assertEqual(0, self.runner()(self.staging).exit_code)
        (launch,) = self.engine.launches()
        self.assertEqual(SLOT_NAME, launch[launch.index("--name") + 1])
        self.assertLess(launch.index("--name"), launch.index("--user"))
        self.assertLess(launch.index("--label"), launch.index("spark_bronze"))
        self.assertEqual({}, self.engine.boxes)

    def test_the_slot_is_held_while_the_container_runs_and_free_when_it_exits(self) -> None:
        seen: list[tuple[int, str]] = []

        def container(engine: Engine, box: Box) -> CompletedProcess[str]:
            seen.append(self.manual())
            return CompletedProcess([], 0, "RESULT {}\n", "")

        self.engine.on_start = container
        self.assertEqual(0, self.runner()(self.staging).exit_code)
        self.assertEqual(1, seen[0][0])
        self.assertEqual("refused: spark slot busy\n", seen[0][1])
        self.assertEqual(0, self.manual()[0])

    def test_a_job_that_passes_its_deadline_returns_124_after_its_container_is_removed(self) -> None:
        self.engine.on_start = killed
        self.assertEqual(124, self.runner()(self.staging).exit_code)
        self.assertEqual({}, self.engine.boxes)

    def test_a_container_that_cannot_be_removed_after_the_deadline_is_a_table_checks_error(self) -> None:
        self.engine.on_start = killed
        self.engine.removal_fails = True
        with self.assertRaisesRegex(run.TableChecksError, "still there"):
            self.runner()(self.staging)

    def test_a_slot_container_of_another_launch_refuses_the_start_in_every_state_and_is_left_alone(self) -> None:
        for state in ("running", "paused"):
            engine = Engine()
            engine.hold(state=state)
            with self.subTest(state=state), mock.patch.object(slot, "run_command", engine.run_command), self.assertRaisesRegex(run.TableChecksError, SLOT_NAME):
                self.runner()(self.staging)
            self.assertEqual([], engine.launches())
            self.assertEqual(1, len(engine.boxes))

    def test_the_table_checks_and_the_manual_one_off_exclude_each_other_through_the_name_in_both_directions(self) -> None:
        manual: list[tuple[int, str]] = []

        def container(engine: Engine, box: Box) -> CompletedProcess[str]:
            manual.append(self.manual())
            return CompletedProcess([], 0, "RESULT {}\n", "")

        self.engine.on_start = container
        self.runner()(self.staging)
        self.assertEqual(1, manual[0][0])
        nested: list[str] = []

        def manual_container(engine: Engine, box: Box) -> CompletedProcess[str]:
            with self.assertRaisesRegex(run.TableChecksError, "do not start") as caught:
                self.runner()(self.staging)
            nested.append(str(caught.exception))
            return CompletedProcess([], 0, "", "")

        self.engine.on_start = manual_container
        self.assertEqual(0, self.manual()[0])
        self.assertIn(SLOT_NAME, nested[0])


class DagsterTagTest(unittest.TestCase):
    """The runs of every Spark group carry one tag that the run queue limits to one, so Dagster starts one Spark job at a time."""

    def tags(self, group: str) -> dict[str, str]:
        return job_tags("a_job", LIMITS_FILE, {"a_job": group}, {"HEAVY_MEMORY_MIB": "10000"})

    def test_a_job_of_each_spark_group_carries_the_one_spark_tag_and_no_other_group_does(self) -> None:
        for group in SPARK_GROUPS:
            with self.subTest(group=group):
                self.assertEqual(SPARK_TAG_VALUE, self.tags(group)[SPARK_TAG_KEY])
        self.assertNotIn(SPARK_TAG_KEY, self.tags("ingestion"))
        self.assertNotIn(SPARK_TAG_KEY, heavy_job_tags("batch_silver", LIMITS_FILE, {"HEAVY_MEMORY_MIB": "10000"}))

    def test_the_run_queue_limits_the_spark_tag_to_one_run_with_no_value_so_every_run_with_the_key_shares_it(self) -> None:
        document: Any = load_yaml((ROOT / "orchestration" / "dagster.yaml").read_text())
        entries: list[dict[str, object]] = document["concurrency"]["runs"]["tag_concurrency_limits"]
        limits = {str(entry["key"]): entry for entry in entries}
        self.assertEqual({"key": SPARK_TAG_KEY, "limit": 1}, limits[SPARK_TAG_KEY])

    def test_every_declared_job_of_a_spark_group_has_the_spark_tag(self) -> None:
        for job, group in JOB_GROUPS.items():
            if group in SPARK_GROUPS:
                self.assertIn(SPARK_TAG_KEY, job_tags(job, LIMITS_FILE, JOB_GROUPS, {"HEAVY_MEMORY_MIB": "10000"}))

    def spark_launching_jobs(self) -> dict[str, ast.Call | None]:
        """Each ``@job`` of a code location file that starts a Spark container (it calls ``compose_runner``), by function name, with its decorator call."""
        found: dict[str, ast.Call | None] = {}
        for path in sorted(CODE_FOLDER.glob("*.py")):
            tree = ast.parse(path.read_text())
            if "compose_runner(" not in path.read_text():
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.FunctionDef):
                    for decorator in node.decorator_list:
                        if getattr(decorator, "id", "") == "job" or getattr(getattr(decorator, "func", None), "id", "") == "job":
                            found[node.name] = decorator if isinstance(decorator, ast.Call) else None
        return found

    def test_the_job_that_starts_the_table_checks_container_is_declared_and_takes_the_spark_tag_from_its_group(self) -> None:
        """The deployed ``table_checks_job`` ran with no tag, so the run queue let it start beside another Spark run."""
        jobs = self.spark_launching_jobs()
        self.assertEqual(["table_checks_job"], sorted(jobs))
        self.assertEqual("batch_bronze", JOB_GROUPS["table_checks_job"])
        for name, decorator in jobs.items():
            tags = next((keyword.value for keyword in (decorator.keywords if decorator else []) if keyword.arg == "tags"), None)
            with self.subTest(job=name):
                self.assertIsInstance(tags, ast.Call)
                self.assertEqual("job_tags", getattr(getattr(tags, "func", None), "id", ""))
        self.assertIn(SPARK_TAG_KEY, job_tags("table_checks_job", LIMITS_FILE, JOB_GROUPS, {"HEAVY_MEMORY_MIB": "10000"}))

    def test_the_record_load_runs_in_the_records_group_and_takes_the_one_spark_tag(self) -> None:
        """Its group is its own, so only the Spark tag keeps the run queue from starting it beside another Spark run."""
        self.assertEqual("batch_records", JOB_GROUPS["record_load_job"])
        self.assertIn(SPARK_TAG_KEY, job_tags("record_load_job", LIMITS_FILE, JOB_GROUPS, {"HEAVY_MEMORY_MIB": "10000"}))
        self.assertEqual(("spark_records",), spark_holders({"spark_records", "nessie"}))

    def test_the_scan_finds_a_spark_launching_job_with_no_tag(self) -> None:
        decorator = ast.parse("@job(executor_def=in_process_executor)\ndef untagged(): ...").body[0].decorator_list[0]  # type: ignore[attr-defined]
        self.assertIsInstance(decorator, ast.Call)
        self.assertEqual([], [keyword for keyword in decorator.keywords if keyword.arg == "tags"])


if __name__ == "__main__":
    unittest.main()
