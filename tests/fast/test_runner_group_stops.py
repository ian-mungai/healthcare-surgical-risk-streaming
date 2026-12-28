"""The runners stop only what their run started: a workload that ran before the run still runs after a pass, a failure and a stop.

What a stop reaches is what the run's own ledger recorded that it started, by exact name (``tests.fast.inherited_workloads``): the group command takes each
name by ``--only``, and no read of the engine or the cluster adds a name. A runner reads the running workloads of its project once before its start, and a
read that fails refuses the start; that read may only refuse. On the host, a run stops only the workloads that a confirmed report names: the warning
rows of the start's own whole reply, or the complete tags of a job. Every workload whose ownership is
unknown (a lost or cut reply, exit 255, 124 or 137, an interrupt, a refused stop, a reply that names another workload, a scale whose answer shows a replica)
is left running, and the run's cleanup is recorded inconclusive with those workloads named. The Docker engine, the code location's group command and
Airbyte's k3s workloads are the stand-in of ``tests.fast.inherited_support``, which holds no rule about what a runner may stop: a test names what ran before
the run, drives the runner's own code and reads what still runs.

The runners stay untracked, so each test skips when its runner is not on this machine.

Failure modes, written before the code (the card "Runners stop whole service groups they did not start"):

1. A runner sends a group down (``make group-down``, the group command in the code location, a Compose ``down``) that names no service, so the run stops a
   workload that ran before it.
2. A stop is built from a read of what runs (a listing, a count, a cluster read): a stale or cut reply that is well formed then names the wrong services
   (round 3, finding 1).
3. A start that failed before it made anything still owes a stop, and the stop reaches what ran before (its own refusal gives the names back).
4. A start whose end is not its own, or a job that gave no end, owes a stop of every workload (round 3), so the stop reaches what the run may not have
   started: it stops nothing and names every workload (round 5).
5. The cleanup after a failure or after a stop of the run sends the stop that a pass sends, with no names.
6. The ledger claims every member of the group before its start, so a workload that wanted a replica before the run, with every read of the run stale or
   cut, is stopped by the run's final stop (round 4, finding 1): the start refuses in the runner's mode when its own reads show a replica, and the ledger
   takes only what the start's own report says it scaled up from zero.
7. An interrupt after the start returned and before the ledger was written skips the stop and says nothing (round 5, finding 1): the start is in the ledger,
   unconfirmed for every workload, before it is sent.
8. The idempotence case sends a second start that is not the runner's after a first one that was refused (round 5, finding 2).
9. A refused stop inside a job leaves its workload out of the tag of what the job left running (round 5, finding 3).
10. A 403 that names another workload drops a landed scale from the report (round 5, finding 4), and a line of another stream completes a report that was cut
    (round 5, finding 5).
11. A lost exit-3 reply, or two stale reads at zero of an inherited server, lead to a stop of that server (round 5, finding 6).
"""

from __future__ import annotations

import ast
import contextlib
import json
import os
import shutil
import tempfile
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

from scripts import results
from scripts.process import run_command
from scripts.stack.groups import EXIT_START_REFUSED
from tests.fast import docker_gate, inherited_workloads, proven_gate, run_minimal, run_registry
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.inherited_support import Daemon, rows_reply
from tests.fast.runner_import import ABSENT, import_runner, present

ROOT_FOLDER = Path(__file__).resolve().parents[2]
HOST_PROJECT = "surgical_risk"
LOCAL_PROJECT = "p3_groups_0a1b2c3d"
RUN = "0a1b2c3d"
LIMITS = """\
host_reserve_mib: 4096
services:
  postgres:
    runtime: compose
    group: supporting
    memory_limit_mib: 1024
  probe_worker:
    runtime: compose
    group: probe_group
    memory_limit_mib: 64
  probe_other:
    runtime: compose
    group: probe_group
    memory_limit_mib: 64
"""
INGESTION = ("airbyte_server", "airbyte_worker", "airbyte_workload_launcher")
SUPPORTING = ("postgres", "dagster_code_location", "dagster_webserver", "kafka")


def merged(reply: tuple[int, str, str]) -> tuple[int, str]:
    return reply[0], reply[1] + reply[2]


def record_of(runner: Any, slug: str) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug=slug, rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))


def verdicts(record: run_minimal.MinimalRecord) -> dict[str, bool]:
    return {item.case: item.passed for item in record.observations}


def host_daemon(*, ingestion_before: tuple[str, ...] = ()) -> Daemon:
    """The deployed host: the supporting services run, Airbyte's workloads are at zero unless ``ingestion_before`` names those that wanted a replica."""
    daemon = Daemon(groups={"ingestion": INGESTION}, k3s=set(INGESTION), group_project=HOST_PROJECT)
    for service in SUPPORTING:
        daemon.add(HOST_PROJECT, service)
    daemon.wanted = set(ingestion_before)
    return daemon


class FakeSteps:
    """The steps of the run's teardown as the shared teardown takes them: each step is run at once and its name and whether it held are kept."""

    def __init__(self) -> None:
        self.taken: list[tuple[str, bool]] = []

    def check(self, step: str, action: Callable[[], object]) -> bool:
        held = action() is True
        self.taken.append((step, held))
        return held


def daemon_that_loses_the_answer_of_the_worker(daemon: Daemon) -> None:
    daemon.lost_scale_answer.add("airbyte_worker")


def daemon_with_stale_zero_reads_of_the_server(daemon: Daemon) -> None:
    daemon.stale_zero.add("airbyte_server")


def sent_reply(code: int, out: str, error: str) -> Callable[..., tuple[int, Any]]:
    """The answer of a group command as ``HostGroups.in_container`` gives it: its exit code and its two streams."""
    return lambda *words, **options: (code, import_runner("stack_groups").Streams(out, error))


@unittest.skipUnless(present("stack_groups"), ABSENT)
class StackGroupsHost(unittest.TestCase):
    """``tests/e2e/stack_groups.py host --start-and-stop-group ingestion``: the deployed ingestion group is started and stopped by the run's cases. A stop names
    only the workloads that a confirmed report of the run's own start or job names (round 5). The ledger holds a provisional entry, unconfirmed for every
    workload of the group, from before a start is sent until its result settles it, so an interrupt anywhere in between leaves the workloads named and none to
    stop. Every workload whose ownership is unknown is left running and named, and the cleanup is recorded inconclusive for it."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")
        self.enterContext(mock.patch.object(self.runner, "ingestion_members", lambda: frozenset(INGESTION)))

    def view(self, daemon: Daemon) -> Any:
        """The host's view over ``daemon``: its Docker reads, the group command in the code location, whose two streams come back apart, and a read of the
        cluster that shows the workloads that want a replica."""
        groups = self.runner.HostGroups.__new__(self.runner.HostGroups)
        groups.record = record_of(self.runner, "stack_groups")
        groups.log = []
        groups.inherited = None
        groups.ledger = inherited_workloads.StartLedger()
        groups.outstanding = {}
        groups.case_steps = SimpleNamespace(journal_failed=False)
        target = SimpleNamespace(streams=lambda words, timeout=None: daemon(words))
        groups.stack = SimpleNamespace(
            project=HOST_PROJECT,
            streams=lambda words, timeout=None: daemon(words),
            compose=["docker", "compose", "--project-name", HOST_PROJECT],
            target=target,
        )
        groups.at_zero = lambda leave=(): not (daemon.wanted - set(leave))
        groups.scale_of_each_workload = lambda: {name: str(int(name in daemon.wanted)) for name in INGESTION}
        return groups

    @staticmethod
    def group_downs(daemon: Daemon) -> list[list[str]]:
        return [words for words in daemon.sent if Daemon.is_group_down(words)]

    @staticmethod
    def named(words: list[str]) -> list[str]:
        return [words[number + 1] for number, word in enumerate(words) if word == "--only"]

    def test_the_read_before_the_run_holds_the_compose_services_and_asks_nothing_of_the_cluster(self) -> None:
        daemon = host_daemon(ingestion_before=("airbyte_server",))
        groups = self.view(daemon)
        self.assertTrue(groups.read_before())
        self.assertEqual(frozenset(SUPPORTING), groups.inherited.services)
        self.assertEqual({"inherited workloads": True}, verdicts(groups.record))

    def test_a_read_that_fails_or_is_cut_short_refuses_the_start_and_sends_no_stop(self) -> None:
        for fault in ("fail", "cut", "cut_rows", "blank", "diagnostic", "hangs"):
            with self.subTest(fault=fault):
                daemon = host_daemon()
                groups = self.view(daemon)
                if fault == "diagnostic":
                    daemon.diagnostic = "a listing can be cut here\n"
                elif fault == "blank":
                    daemon.diagnostic = " \n"
                else:
                    setattr(daemon, fault, True)
                self.assertFalse(groups.read_before())
                self.assertIsNone(groups.inherited)
                self.assertEqual({"inherited workloads": False}, verdicts(groups.record))
                self.assertEqual([], daemon.stops())

    def test_a_pass_stops_what_the_run_started_by_exact_name_and_no_other_workload(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)
        self.assertTrue(groups.read_before())
        self.assertTrue(self.runner.stopped_before(groups, "stop before the cases"))
        self.assertEqual([], daemon.stops(), "no stop is sent before the run started anything")
        code, _ = self.runner.start_group(groups)
        self.assertEqual(0, code)
        self.assertEqual(set(INGESTION), daemon.wanted)
        self.assertTrue(self.runner.ingestion_stopped(groups))
        self.assertEqual(set(), daemon.wanted)
        self.assertEqual(set(SUPPORTING), daemon.alive(HOST_PROJECT))
        (words,) = self.group_downs(daemon)
        self.assertEqual(sorted(INGESTION), self.named(words), words)

    def test_the_names_of_a_stop_come_from_the_ledger_and_never_from_a_read_of_what_runs(self) -> None:
        """Round 3, finding 1: whatever a listing shows (a container that appears only in its own reads, a listing cut after two rows), the stop names
        the ledger."""
        daemon = host_daemon()
        groups = self.view(daemon)
        self.assertTrue(groups.read_before())
        self.runner.start_group(groups)
        daemon.cut_rows = True
        daemon.add(HOST_PROJECT, "a_container_that_appeared_late", "paused")
        self.runner.ingestion_stopped(groups)
        (words,) = self.group_downs(daemon)
        self.assertEqual(sorted(INGESTION), self.named(words))

    def test_the_start_is_in_the_ledger_as_unconfirmed_before_it_is_sent_and_confirmed_when_its_result_comes_back(self) -> None:
        """Round 5, finding 1: the provisional entry is written before the start is sent."""
        daemon = host_daemon()
        groups = self.view(daemon)
        seen: list[tuple[list[str], list[str]]] = []
        call = groups.in_container

        def watched(*words: str, **options: Any) -> tuple[int, Any]:
            seen.append((groups.ledger.of(INGESTION), groups.ledger.unconfirmed(INGESTION)))
            reply: tuple[int, Any] = call(*words, **options)
            return reply

        groups.in_container = watched
        self.runner.start_group(groups)
        self.assertEqual([([], sorted(INGESTION))], seen, "before the start is sent the group's workloads are named and none is to stop")
        self.assertEqual(sorted(INGESTION), groups.ledger.of(INGESTION))
        self.assertEqual([], groups.ledger.unconfirmed(INGESTION), "the report settled the provisional entry")

    def test_the_start_is_sent_in_the_runners_mode(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)
        self.runner.start_group(groups)
        (words,) = [words for words in daemon.sent if "up" in words and "scripts.stack.groups" in words]
        self.assertIn("--runner", words)

    def test_a_stale_all_zero_read_before_the_start_with_the_server_at_one_refuses_the_start_and_stops_nothing(self) -> None:
        """Round 4, finding 1: the two reads before the start were stale and showed every workload at zero; the server wanted one replica. The start's own
        reads saw it, but the start went on, the ledger claimed all three names and the final stop scaled the server to zero."""
        daemon = host_daemon(ingestion_before=("airbyte_server",))
        groups = self.view(daemon)
        groups.at_zero = lambda leave=(): True
        self.assertTrue(groups.read_before())
        self.assertTrue(self.runner.stopped_before(groups, "stop before the cases"), "the stale reads showed the group down")
        code, text = self.runner.start_group(groups)
        self.assertEqual((EXIT_START_REFUSED, "", results.line("groups_start_refused_live")), (code, text.out, text.err))
        self.assertEqual({"airbyte_server"}, daemon.wanted, "nothing was scaled")
        self.assertEqual([], groups.ledger.of(INGESTION), "the run owns no workload")
        self.assertEqual([], groups.ledger.unconfirmed(INGESTION), "a refusal that scaled nothing leaves nothing unknown")
        self.assertFalse(groups.stop_owed)
        with self.assertRaises(inherited_workloads.NothingStarted):
            self.runner.ingestion_stopped(groups)
        self.assertEqual([], daemon.stops())
        self.assertEqual({"airbyte_server"}, daemon.wanted)

    def test_a_start_that_scales_two_of_three_workloads_from_zero_stops_those_two_and_never_the_third(self) -> None:
        """The server ran before the run and the start of this stand-in is not the runner's mode, so it goes on: the report names the two workloads that it
        scaled, and the final stop names those two."""
        daemon = host_daemon(ingestion_before=("airbyte_server",))
        groups = self.view(daemon)
        send = groups.in_container
        groups.in_container = lambda *words, **options: send(*[word for word in words if word != "--runner"], **options)
        code, _ = self.runner.start_group(groups)
        self.assertEqual(0, code)
        self.assertEqual(set(INGESTION), daemon.wanted)
        self.assertEqual(["airbyte_worker", "airbyte_workload_launcher"], groups.ledger.of(INGESTION))
        self.assertTrue(groups.stop_owed)
        code, _ = groups.down_ingestion()
        self.assertEqual(0, code)
        self.assertFalse(groups.stop_owed)
        (words,) = self.group_downs(daemon)
        self.assertEqual(["airbyte_worker", "airbyte_workload_launcher"], self.named(words))
        self.assertEqual({"airbyte_server"}, daemon.wanted, "the server that ran before the run still runs")
        self.assertFalse(self.runner.ingestion_stopped(groups), "a read of the whole cluster does not show it at zero, and the run does not pass for it")

    def test_a_start_that_ended_with_a_report_of_nothing_owes_no_stop_and_names_nothing(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)
        groups.in_container = sent_reply(*rows_reply("groups_up_nothing_to_start", product="groups: group ingestion is up: nothing to start\n"))
        self.runner.start_group(groups)
        self.assertEqual([], groups.ledger.of(INGESTION))
        self.assertEqual([], groups.ledger.unconfirmed(INGESTION))
        self.assertFalse(groups.stop_owed)

    def test_a_start_whose_end_is_not_its_own_or_whose_report_is_not_whole_stops_nothing_and_names_every_workload(self) -> None:
        """Round 5: the rule (c) of round 3 owed a stop of every workload for an unknown outcome, so a lost reply stopped what the run may not have started.
        Now an unknown outcome stops nothing, whatever a read shows, and leaves every workload named as running unconfirmed."""
        said = "groups: group ingestion is up: started airbyte_server\n"
        _, _, whole = rows_reply("groups_up_started", scaled=["airbyte_server"])
        for name, reply in (
            ("a lost reply", (255, "", "")),
            ("a deadline", (124, said, whole)),
            ("a kill", (137, said, whole)),
            ("a done start with no row", (0, said, "")),
            ("a failure with no row", (1, "", "")),
            ("a reply cut before its last line break", (0, said, whole.removesuffix("\n"))),
            ("a reply cut inside a name", (0, said, whole[: whole.index("airbyte_server") + 9])),
            ("a report on standard output alone", (0, said + whole, "")),
            ("the status of a refusal with a row that is not the scaler's", (EXIT_START_REFUSED, "", results.line("exited_3"))),
        ):
            with self.subTest(end=name):
                daemon = host_daemon()
                groups = self.view(daemon)
                groups.in_container = sent_reply(*reply)
                self.runner.start_group(groups)
                self.assertEqual([], groups.ledger.of(INGESTION))
                self.assertEqual(sorted(INGESTION), groups.ledger.unconfirmed(INGESTION))
                self.assertFalse(groups.stop_owed)
                with self.assertRaises(inherited_workloads.NothingStarted):
                    groups.down_ingestion()
                self.assertEqual([], daemon.stops())

    def test_the_warning_rows_of_a_start_whose_last_row_was_lost_are_no_report(self) -> None:
        """Round 5, finding 5, in the closed reply: the rows of the report arrive whole and the command's own last row does not, so the run cannot say how the
        start ended: it stops nothing and names every workload."""
        daemon = host_daemon()
        daemon.cut_report = True
        groups = self.view(daemon)
        code, text = self.runner.start_group(groups)
        self.assertEqual(0, code)
        self.assertEqual("".join(results.line(f"groups_scaled_from_zero_{name}") for name in sorted(INGESTION)), text.err, "every line that arrived is whole")
        self.assertEqual(set(INGESTION), daemon.wanted, "the scales landed")
        self.assertEqual([], groups.ledger.of(INGESTION))
        self.assertEqual(sorted(INGESTION), groups.ledger.unconfirmed(INGESTION))
        self.assertFalse(groups.stop_owed)

    def test_a_start_that_raises_before_its_result_comes_back_names_every_workload_and_stops_none(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)

        def cut(*words: str, **options: Any) -> tuple[int, Any]:
            raise KeyboardInterrupt

        groups.in_container = cut
        with self.assertRaises(KeyboardInterrupt):
            self.runner.start_group(groups)
        self.assertEqual([], groups.ledger.of(INGESTION))
        self.assertEqual(sorted(INGESTION), groups.ledger.unconfirmed(INGESTION))
        self.assertFalse(groups.stop_owed)

    def test_an_interrupt_after_the_start_returned_and_before_the_ledger_write_leaves_the_workloads_named_and_the_cleanup_inconclusive(self) -> None:
        """Round 5, finding 1: SIGINT after ``up`` came back and before the ledger was written skipped the stop and said nothing, with all workloads running."""
        daemon = host_daemon()
        groups = self.view(daemon)

        def interrupted(*words: Any, **options: Any) -> None:
            raise KeyboardInterrupt

        groups.settle_start = interrupted
        with self.assertRaises(KeyboardInterrupt):
            self.runner.start_group(groups)
        self.assertEqual(set(INGESTION), daemon.wanted, "the start had scaled every workload")
        steps = FakeSteps()
        self.runner.settle_group(steps, groups)
        self.assertEqual([], self.group_downs(daemon), "nothing is stopped: the run cannot say that it started them")
        self.assertEqual(sorted((self.runner.UNCONFIRMED_STEPS[name], False) for name in INGESTION), sorted(steps.taken))
        self.assertEqual(set(INGESTION), daemon.wanted)

    def test_an_interrupt_after_the_ledger_settled_and_before_the_duty_was_set_still_owes_the_stop_of_what_the_report_named(self) -> None:
        """Round 6, finding 2: the duty to stop was a flag that ``settle`` set after the ledger write, so an interrupt between the two left confirmed workloads
        wanting a replica with no stop and a clean cleanup. The duty is derived from the ledger alone: one write says both."""
        prefix = f"{self.runner.TAG_PREFIX}/{self.runner.INGESTION}"
        job_tags = {f"{prefix}/left_running": "airbyte_server", f"{prefix}/not_confirmed": "none"}
        for settled_by, begin in (("start", self.runner.start_group), ("job", self.runner.start_job)):
            with self.subTest(settled_by=settled_by):
                daemon = host_daemon()
                groups = self.view(daemon)
                groups.run_job = lambda group, **_options: ("run-1", "FAILURE", job_tags, "")
                write = groups.ledger.settle

                def settled_then_interrupted(key: int, owed: inherited_workloads.Owed, write: Callable[..., None] = write) -> None:
                    write(key, owed)
                    raise KeyboardInterrupt

                groups.ledger.settle = settled_then_interrupted
                with self.assertRaises(KeyboardInterrupt):
                    begin(groups)
                self.assertTrue(groups.stop_owed, "the ledger names what the report confirmed, so the stop is owed")
                steps = FakeSteps()
                self.runner.settle_group(steps, groups)
                self.assertEqual([(self.runner.FINAL_STOP, True)], steps.taken)
                if settled_by == "start":
                    self.assertEqual(set(), daemon.wanted, "the stop took the workloads of the report to zero")
                self.assertFalse(groups.stop_owed, "the stop that ended with its own row ended the duty")

    def test_a_start_that_scaled_two_and_could_not_confirm_a_third_stops_the_two_and_names_the_third(self) -> None:
        """Round 5, findings 4 and 6: a scale whose answer was lost landed, and the start could not confirm it; and the server that ran before the run, read at
        zero twice by stale replies, was scaled by the start but showed a replica in its answer. Neither is stopped."""
        for name, prepare, named, confirmed in (
            # A request that raises ends the scales: the launcher after the worker is never sent, so it is neither scaled nor named.
            ("a scale whose answer was lost", daemon_that_loses_the_answer_of_the_worker, "airbyte_worker", ["airbyte_server"]),
            (
                "two stale zero reads of a server that ran",
                daemon_with_stale_zero_reads_of_the_server,
                "airbyte_server",
                ["airbyte_worker", "airbyte_workload_launcher"],
            ),
        ):
            with self.subTest(case=name):
                daemon = host_daemon(ingestion_before=("airbyte_server",) if named == "airbyte_server" else ())
                prepare(daemon)
                groups = self.view(daemon)
                code, _ = self.runner.start_group(groups)
                self.assertIn(code, (0, 1))
                self.assertEqual(confirmed, groups.ledger.of(INGESTION))
                self.assertEqual([named], groups.ledger.unconfirmed(INGESTION))
                steps = FakeSteps()
                self.runner.settle_group(steps, groups)
                (words,) = self.group_downs(daemon)
                self.assertEqual(confirmed, self.named(words))
                self.assertIn(named, daemon.wanted, "the workload that the run could not confirm that it started still runs")
                self.assertEqual([(self.runner.FINAL_STOP, True), (self.runner.UNCONFIRMED_STEPS[named], False)], steps.taken)

    def test_a_lost_reply_of_a_start_that_the_command_refused_stops_nothing_and_leaves_the_inherited_server_running(self) -> None:
        """Round 5, finding 6: the reply of an exit 3 was lost, so every workload was owed a stop and the final stop took the inherited server to zero."""
        daemon = host_daemon(ingestion_before=("airbyte_server",))
        groups = self.view(daemon)
        groups.in_container = sent_reply(255, "", "")
        self.runner.start_group(groups)
        steps = FakeSteps()
        self.runner.settle_group(steps, groups)
        self.assertEqual([], daemon.stops())
        self.assertEqual({"airbyte_server"}, daemon.wanted)
        self.assertEqual(sorted((self.runner.UNCONFIRMED_STEPS[name], False) for name in INGESTION), sorted(steps.taken))

    def test_the_last_step_of_a_run_that_confirmed_everything_names_nothing_and_stops_what_the_report_named(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)
        self.runner.start_group(groups)
        steps = FakeSteps()
        self.runner.settle_group(steps, groups)
        self.assertEqual([(self.runner.FINAL_STOP, True)], steps.taken)
        self.assertEqual(set(), daemon.wanted)

    def test_the_cleanup_is_not_clean_while_a_workload_is_unconfirmed_or_a_job_is_not_read_as_ended(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)
        groups.in_container = sent_reply(255, "", "")
        self.runner.start_group(groups)
        self.assertFalse(self.runner.cleanup_is_clean(groups))
        clean = self.view(host_daemon())
        self.assertTrue(self.runner.cleanup_is_clean(clean))
        # A job whose end no read showed is not clean either, whatever the ledger says of the workloads.
        clean.outstanding["synthetic"] = self.runner.LaunchedJob("synthetic", 0, "other", "synthetic_run")
        self.assertFalse(self.runner.cleanup_is_clean(clean))

    def test_the_idempotence_case_sends_its_second_start_only_after_a_successful_first_one(self) -> None:
        """Round 5, finding 2: the second start runs without ``--runner``. After a first start that the command refused (exit 3), it started the other seven
        workloads, and a lost reply then stopped the inherited server."""
        daemon = host_daemon(ingestion_before=("airbyte_server",))
        groups = self.view(daemon)
        twice = self.runner.start_twice(groups)
        self.assertEqual(EXIT_START_REFUSED, twice.code_up)
        self.assertIsNone(twice.code_again, "the second start is not sent")
        self.assertEqual(1, len([words for words in daemon.sent if "up" in words and "scripts.stack.groups" in words]))
        self.assertEqual({"airbyte_server"}, daemon.wanted)

    def test_the_idempotence_case_sends_its_second_start_without_the_runners_mode_after_a_first_start_that_succeeded(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)
        twice = self.runner.start_twice(groups)
        self.assertEqual((0, 0), (twice.code_up, twice.code_again))
        self.assertTrue(twice.confirmed)
        self.assertEqual(results.line("groups_up_nothing_to_start"), twice.out_again.err)
        ups = [words for words in daemon.sent if "up" in words and "scripts.stack.groups" in words]
        self.assertEqual([True, False], ["--runner" in words for words in ups])

    def test_a_first_start_that_is_no_confirmed_start_does_not_send_the_second_start(self) -> None:
        """Round 6, finding 5: the first start was judged by its two streams joined, so a success phrase anywhere sent the second start, which is not the
        runner's and starts what the first did not. Only the row of a start that started workloads, at its own exit status and with its report, sends it."""
        phrase = "groups: group ingestion is up: started airbyte_server\n"
        _, _, whole = rows_reply("groups_up_started", scaled=["airbyte_server"])
        for name, reply in (
            ("the phrase on standard error alone", (0, "", phrase)),
            ("the phrase and a report cut before its last row", (0, phrase, whole.removesuffix(results.line("groups_up_started")))),
            ("the phrase on standard output but no row", (0, phrase, "")),
            ("the row of a start beside the exit status of a failure", (1, "", whole)),
            ("the row of a start and a report of nothing scaled", rows_reply("groups_up_started", product=phrase)),
            ("a start that had nothing to start", rows_reply("groups_up_nothing_to_start", product=phrase)),
        ):
            with self.subTest(first=name):
                daemon = host_daemon()
                groups = self.view(daemon)
                groups.in_container = sent_reply(*reply)
                twice = self.runner.start_twice(groups)
                self.assertFalse(twice.confirmed)
                self.assertIsNone(twice.code_again, "the second start is not sent")
                self.assertEqual([], [words for words in daemon.sent if "up" in words and "scripts.stack.groups" in words][1:])

    def test_a_first_start_that_exited_0_and_reported_a_workload_unconfirmed_does_not_send_the_second_start(self) -> None:
        """Round 7, finding 4: a first start that exited 0 with a whole report that named scaled and unconfirmed workloads counted as confirmed, so the second
        start (not the runner's) was sent although a workload's scale was not the run's to claim."""
        phrase = "groups: group ingestion is up: started airbyte_server\n"
        daemon = host_daemon()
        groups = self.view(daemon)
        groups.in_container = sent_reply(*rows_reply("groups_up_started", scaled=["airbyte_server"], unconfirmed=["airbyte_worker"], product=phrase))
        twice = self.runner.start_twice(groups)
        self.assertFalse(twice.confirmed)
        self.assertIsNone(twice.code_again, "the second start is not sent")
        confirmed_alone = self.view(host_daemon())
        confirmed_alone.in_container = sent_reply(*rows_reply("groups_up_started", scaled=["airbyte_server"], product=phrase))
        self.assertTrue(self.runner.start_twice(confirmed_alone).confirmed)

    def test_one_snapshot_of_the_scale_is_taken_after_the_first_start_and_before_the_second(self) -> None:
        """Round 6, finding 5: both snapshots of the case were read after the second start, so a second start that scaled something was compared with
        itself."""
        daemon = host_daemon()
        groups = self.view(daemon)
        order: list[str] = []
        send = groups.in_container

        def starts(*words: str, **options: Any) -> tuple[int, Any]:
            order.append("up" if "--runner" in words else "again")
            reply: tuple[int, Any] = send(*words, **options)
            return reply

        def snapshot() -> dict[str, str]:
            order.append("snapshot")
            return {name: "1" for name in INGESTION}

        groups.in_container = starts
        groups.scale_of_each_workload = snapshot
        twice = self.runner.start_twice(groups)
        self.assertEqual(["up", "snapshot", "again"], order)
        self.assertEqual({name: "1" for name in INGESTION}, twice.before)

    def test_a_job_that_ended_owes_only_what_its_own_complete_tags_say_is_left_running(self) -> None:
        stopped = f"{self.runner.TAG_PREFIX}/{self.runner.INGESTION}/left_running"
        unsure = f"{self.runner.TAG_PREFIX}/{self.runner.INGESTION}/not_confirmed"
        for name, tags, owed, unknown in (
            ("nothing is left", {stopped: "none", unsure: "none"}, [], []),
            ("two are left", {stopped: "airbyte_server,airbyte_worker", unsure: "none"}, ["airbyte_server", "airbyte_worker"], []),
            ("what is left is unknown and nothing is named", {stopped: "unknown", unsure: "none"}, [], sorted(INGESTION)),
            ("a refused stop names its workload", {stopped: "unknown", unsure: "airbyte_worker"}, [], ["airbyte_worker"]),
            ("a refused stop and one that is left", {stopped: "airbyte_server", unsure: "airbyte_worker"}, ["airbyte_server"], ["airbyte_worker"]),
            ("the left tag is cut", {stopped: "airbyte_server,airbyte_wor", unsure: "none"}, [], sorted(INGESTION)),
            ("the other tag is cut", {stopped: "none", unsure: "airbyte_wor"}, [], sorted(INGESTION)),
            ("the other tag is missing", {stopped: "none"}, [], sorted(INGESTION)),
            ("no tag at all", {}, [], sorted(INGESTION)),
        ):
            with self.subTest(job=name):
                daemon = host_daemon()
                groups = self.view(daemon)
                groups.run_job = lambda group, _tags=tags, **options: ("run-1", "FAILURE", _tags, "")
                self.runner.start_job(groups)
                self.assertEqual(owed, groups.ledger.of(INGESTION))
                self.assertEqual(unknown, groups.ledger.unconfirmed(INGESTION))
                self.assertEqual(bool(owed), groups.stop_owed)

    def test_duplicate_tag_rows_of_a_run_are_ambiguous_and_the_second_value_grants_no_authority_to_stop(self) -> None:
        """Round 6, finding 7: the tags of a run were read into a mapping, so of two ``left_running`` rows the second won and named a workload to stop that the
        first (``unknown``) did not. A key that a run holds twice is ambiguous: it is left out, and a job whose tag is missing leaves every workload unknown."""
        daemon = host_daemon()
        groups = self.view(daemon)
        prefix = f"{self.runner.TAG_PREFIX}/{self.runner.INGESTION}"
        rows = [
            {"key": f"{prefix}/left_running", "value": "unknown"},
            {"key": f"{prefix}/not_confirmed", "value": "none"},
            {"key": f"{prefix}/left_running", "value": "airbyte_server"},
            {"key": "other", "value": "kept"},
        ]
        run = {"__typename": "Run", "runId": "run-1", "status": "FAILURE", "startTime": 5.75, "endTime": 6.75, "tags": rows}
        groups.document = lambda query: json.dumps({"data": {"runOrError": run}})
        tags = groups.tags("run-1")
        self.assertEqual({f"{prefix}/not_confirmed": "none", "other": "kept"}, tags)
        groups.run_job = lambda group, **_options: ("run-1", "FAILURE", groups.tags("run-1"), "")
        self.runner.start_job(groups)
        self.assertEqual([], groups.ledger.of(INGESTION))
        self.assertEqual(sorted(INGESTION), groups.ledger.unconfirmed(INGESTION))
        self.assertFalse(groups.stop_owed)

    def test_a_job_that_gave_no_end_stops_nothing_through_a_later_job_and_a_stop_in_the_middle_of_the_run(self) -> None:
        """Round 3, finding 3 in the rule of round 5: the first job gave no end, so every workload is named and none is stopped, whatever a later job or a stop
        in the middle of the run shows."""
        daemon = host_daemon()
        groups = self.view(daemon)
        outcomes: Iterator[tuple[str, str, dict[str, str], str]] = iter([("run-1", "no end", {}, ""), ("run-2", "SUCCESS", {}, "")])
        groups.run_job = lambda group, **_options: next(outcomes)
        self.assertTrue(self.runner.stopped_before(groups, "stop before the cases"))
        self.runner.start_job(groups)
        self.runner.start_job(groups)
        self.assertFalse(groups.stop_owed)
        self.assertEqual([], groups.ledger.of(INGESTION))
        self.assertEqual(sorted(INGESTION), groups.ledger.unconfirmed(INGESTION))
        daemon.wanted |= {"airbyte_worker"}
        steps = FakeSteps()
        self.runner.settle_group(steps, groups)
        self.assertEqual([], self.group_downs(daemon))
        self.assertEqual({"airbyte_worker"}, daemon.wanted)

    def test_a_job_that_is_interrupted_before_its_result_comes_back_names_every_workload_and_stops_none(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)

        def cut(group: str, **options: Any) -> tuple[str, str, dict[str, str], str]:
            raise KeyboardInterrupt

        groups.run_job = cut
        with self.assertRaises(KeyboardInterrupt):
            self.runner.start_job(groups)
        self.assertEqual([], groups.ledger.of(INGESTION))
        self.assertEqual(sorted(INGESTION), groups.ledger.unconfirmed(INGESTION))

    def test_a_group_that_ran_before_the_run_is_not_stopped_by_the_stop_before_the_cases_and_the_run_ends(self) -> None:
        daemon = host_daemon(ingestion_before=("airbyte_server", "airbyte_workload_launcher"))
        groups = self.view(daemon)
        self.assertTrue(groups.read_before())
        self.assertFalse(self.runner.stopped_before(groups, "stop before the cases"))
        self.assertEqual({"airbyte_server", "airbyte_workload_launcher"}, daemon.wanted)
        self.assertEqual([], self.group_downs(daemon))
        self.assertEqual([], groups.ledger.of(INGESTION))

    def test_a_group_that_reads_at_zero_once_and_running_the_next_time_is_not_taken_for_down(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)
        reads = iter([True, False])
        groups.at_zero = lambda leave=(): next(reads)
        self.assertFalse(self.runner.stopped_before(groups, "stop before the cases"))
        self.assertEqual([], self.group_downs(daemon))

    def test_a_stop_is_never_built_for_a_group_that_the_run_did_not_start(self) -> None:
        daemon = host_daemon(ingestion_before=("airbyte_server",))
        groups = self.view(daemon)
        with self.assertRaises(inherited_workloads.NothingStarted):
            self.runner.ingestion_stopped(groups)
        with self.assertRaises(inherited_workloads.NothingStarted):
            groups.down_ingestion()
        self.assertEqual({"airbyte_server"}, daemon.wanted)
        self.assertEqual([], daemon.stops())

    def test_a_start_that_failed_part_way_is_stopped_by_the_names_of_the_ledger(self) -> None:
        daemon = host_daemon()
        daemon.start_fails = daemon.start_partial = True
        groups = self.view(daemon)
        code, _ = self.runner.start_group(groups)
        self.assertNotEqual(0, code)
        self.assertTrue(groups.stop_owed, "what the start made is owed a stop")
        self.assertTrue(self.runner.ingestion_stopped(groups))
        self.assertEqual(set(), daemon.wanted)
        self.assertFalse(groups.stop_owed)

    def test_a_start_that_the_command_refused_before_a_scale_owes_nothing_and_names_nothing(self) -> None:
        """Rule b with a stale 404: two replicas of the server ran before, one reply said that it is not there; the command refused the start and scaled
        nothing, so the run owns nothing and a later stop names nothing."""
        daemon = host_daemon(ingestion_before=("airbyte_server",))
        daemon.replicas = {"airbyte_server": 2}
        daemon.stale_server_404 = True
        groups = self.view(daemon)
        code, text = self.runner.start_group(groups)
        self.assertEqual(EXIT_START_REFUSED, code)
        self.assertIn(text.err, {results.line(row) for row in inherited_workloads.START_REFUSED_ROWS})
        self.assertEqual(2, daemon.replicas["airbyte_server"])
        self.assertFalse(groups.stop_owed)
        self.assertEqual([], groups.ledger.of(INGESTION))
        self.assertEqual([], groups.ledger.unconfirmed(INGESTION))
        self.assertFalse(self.runner.stopped_before(groups, "stop before the cases"))
        self.assertEqual([], self.group_downs(daemon))
        self.assertEqual({"airbyte_server"}, daemon.wanted)

    def test_a_job_that_ended_owes_the_stop_until_a_stop_of_the_run_ends_with_the_row_of_a_stop(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)
        prefix = f"{self.runner.TAG_PREFIX}/{self.runner.INGESTION}"
        groups.run_job = lambda group, **_options: ("run-1", "FAILURE", {f"{prefix}/left_running": "airbyte_server", f"{prefix}/not_confirmed": "none"}, "")
        self.runner.start_job(groups)
        self.assertTrue(groups.stop_owed)
        self.assertEqual(["airbyte_server"], groups.ledger.of(INGESTION))
        self.assertEqual(0, groups.down_ingestion()[0])
        self.assertFalse(groups.stop_owed)

    def test_a_failed_stop_leaves_the_duty(self) -> None:
        daemon = host_daemon()
        groups = self.view(daemon)
        self.runner.start_group(groups)
        failed = rows_reply("the_scale_to_zero_was_not")
        for name, reply in (("a failed stop", failed), ("exit 0 with no row", (0, "", "")), ("exit 0 with the row of a failure", (0, "", failed[2]))):
            with self.subTest(reply=name):
                groups.in_container = sent_reply(*reply)
                self.assertEqual(reply[0], groups.down_ingestion()[0])
                self.assertTrue(groups.stop_owed)

    def test_the_two_streams_of_the_group_command_come_back_apart(self) -> None:
        groups = self.view(host_daemon())
        groups.stack.target = SimpleNamespace(streams=lambda words, timeout=None: (0, "out", "error"))
        code, reply = groups.in_container("x")
        self.assertEqual((0, "out", "error"), (code, reply.out, reply.err))

    def test_each_workload_that_a_start_scales_has_one_fixed_step_of_its_own_for_the_cleanup_that_it_leaves_inconclusive(self) -> None:
        from scripts.stack.groups_k3s import SCALED

        self.assertEqual(set(SCALED), set(self.runner.UNCONFIRMED_STEPS))
        self.assertEqual(len(SCALED), len(set(self.runner.UNCONFIRMED_STEPS.values())))
        self.assertNotIn(self.runner.FINAL_STOP, self.runner.UNCONFIRMED_STEPS.values())


@unittest.skipUnless(present("stack_groups"), ABSENT)
class StackGroupsLocal(unittest.TestCase):
    """``tests/e2e/stack_groups.py``: the run's own local project and its test group, stopped by ``make group-down`` and by the group command, each naming only
    the services that the run's launch ledger recorded (round 3, rule a)."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")
        self.daemon = Daemon(groups={"probe_group": ("probe_worker", "probe_other")}, group_project=LOCAL_PROJECT)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_stops_")))
        self.groups = self.runner.Groups.__new__(self.runner.Groups)
        self.groups.record = record_of(self.runner, "stack_groups")
        self.groups.log = []
        self.groups.compose = folder / "compose"
        self.groups.compose.mkdir()
        (self.groups.compose / "limits.yml").write_text(LIMITS)
        self.groups.project = LOCAL_PROJECT
        self.groups.inherited = None
        self.groups.registry = run_registry.Registry(folder, RUN)
        self.groups.stack = SimpleNamespace(project=LOCAL_PROJECT)
        self.made("postgres")
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(mock.patch.object(self.runner, "run_command", self.daemon.completed))
        stack.enter_context(mock.patch.object(proven_gate, "run_command", self.daemon.completed))

    def recorded(self, service: str) -> run_registry.Entry:
        """The entry of the container of ``service``, whose name read free before its first launch."""
        name = f"{LOCAL_PROJECT}-{service}-1"
        registry = self.groups.registry
        held = [entry for entry in registry.entries("container") if entry.name == name]
        entry: run_registry.Entry = held[0] if held else registry.add("container", name, f"{run_registry.COMPOSE_LABEL}={LOCAL_PROJECT}")
        registry.clear(entry)
        return entry

    def made(self, service: str) -> None:
        """A container of ``service`` that this run made, as its record and the engine both show."""
        self.recorded(service)
        self.daemon.add(LOCAL_PROJECT, service, run=RUN)

    def launched(self, *services: str) -> None:
        """The run's ledger records a launch that can make each of ``services`` (a ``launch`` line, written before the command is sent)."""
        self.groups.registry.launch_sent([self.recorded(service) for service in services])

    def test_make_group_down_names_the_service_that_the_ledger_recorded_and_stops_it(self) -> None:
        self.launched("probe_worker")
        self.made("probe_worker")
        code, _ = self.groups.make("down", "probe_group")
        self.assertEqual(0, code)
        self.assertEqual({"postgres"}, self.daemon.alive(LOCAL_PROJECT))
        (words,) = [words for words in self.daemon.sent if "group-down" in words]
        self.assertIn("ONLY=probe_worker", words)

    def test_a_paused_worker_that_ran_before_the_run_is_never_stopped_whatever_a_listing_shows(self) -> None:
        """Round 3, finding 1: the inherited worker appears only in the listing of every container, and the listing is cut after two rows. The ledger of the run
        names the other service alone, so the worker stays."""
        self.launched("probe_other")
        self.made("probe_other")
        self.daemon.add(LOCAL_PROJECT, "probe_worker", "paused")
        self.daemon.cut_rows = True
        code, _ = self.groups.make("down", "probe_group")
        self.assertEqual(0, code)
        self.assertEqual({"postgres", "probe_worker"}, self.daemon.alive(LOCAL_PROJECT))
        self.assertEqual("paused", self.daemon.state_of(LOCAL_PROJECT, "probe_worker"))

    def test_a_container_of_the_project_that_the_run_did_not_make_refuses_the_whole_group_down(self) -> None:
        """The Docker step gate proves each container that the listing shows before it sends the command: the inherited worker refuses it, so nothing stops."""
        self.launched("probe_other")
        self.made("probe_other")
        self.daemon.add(LOCAL_PROJECT, "probe_worker", "paused")
        for make in (True, False):
            with self.subTest(make=make):
                if make:
                    self.assertEqual(1, self.groups.make("down", "probe_group")[0])
                else:
                    with self.assertRaises(docker_gate.GateRefused):
                        self.groups.cli("down", "probe_group", available=30000)
        self.assertEqual([], self.daemon.stops())
        self.assertEqual({"postgres", "probe_other", "probe_worker"}, self.daemon.alive(LOCAL_PROJECT))
        self.assertEqual("paused", self.daemon.state_of(LOCAL_PROJECT, "probe_worker"))

    def test_a_caller_environment_that_names_a_service_never_reaches_the_group_down(self) -> None:
        self.launched("probe_worker")
        self.made("probe_worker")
        self.made("probe_other")
        with mock.patch.dict(os.environ, {"ONLY": "probe_other"}):
            code, _ = self.groups.make("down", "probe_group")
        self.assertEqual(0, code)
        self.assertEqual({"postgres", "probe_other"}, self.daemon.alive(LOCAL_PROJECT), "the service that the ledger names stops, the other does not")

    @unittest.skipUnless(shutil.which("make"), "make is not on this computer")
    def test_make_itself_takes_only_from_the_command_line_and_refuses_an_empty_one(self) -> None:
        """The stand-in applies make's rules; this runs make itself (a dry run, which sends nothing) so that they are make's own."""
        environment = {**os.environ, "ONLY": "probe_other"}
        down = ["make", "-n", "-C", str(ROOT_FOLDER), "group-down", "GROUP=probe_group"]
        done = run_command("make", down[1:] + ["ONLY=probe_worker"], env=environment, timeout=60)
        self.assertEqual(0, done.returncode, done.stderr)
        self.assertIn("down '--only=probe_worker' -- 'probe_group'", done.stdout)
        self.assertNotIn("probe_other", done.stdout)
        empty = run_command("make", [*down[1:], "ONLY="], env=environment, timeout=60)
        self.assertNotEqual(0, empty.returncode)
        self.assertIn("ONLY names no service", empty.stderr)
        self.assertNotIn("scripts.stack.groups", empty.stdout)

    def test_the_group_command_is_called_with_each_recorded_service_by_only(self) -> None:
        self.launched("probe_worker", "probe_other")
        self.made("probe_worker")
        self.made("probe_other")
        code, _ = self.groups.cli("down", "probe_group", available=30000)
        self.assertEqual(0, code)
        (words,) = [words for words in self.daemon.sent if "scripts.stack.groups" in words and "down" in words]
        self.assertEqual(["--only", "probe_other", "--only", "probe_worker"], words[words.index("probe_group") + 1 :])
        self.assertEqual({"postgres"}, self.daemon.alive(LOCAL_PROJECT))

    def test_the_services_of_other_groups_and_the_networks_and_volumes_of_a_launch_are_not_named(self) -> None:
        self.groups.registry.add("network", f"{LOCAL_PROJECT}_default", f"{run_registry.COMPOSE_LABEL}={LOCAL_PROJECT}")
        self.launched("probe_worker", "postgres")
        self.assertEqual(["probe_worker"], self.groups.started("probe_group"))
        self.assertEqual(["postgres"], self.groups.started("supporting"))

    def test_a_service_that_a_launch_line_does_not_name_is_not_the_runs_whatever_runs(self) -> None:
        self.groups.registry.add("container", f"{LOCAL_PROJECT}-probe_worker-1", f"{run_registry.COMPOSE_LABEL}={LOCAL_PROJECT}")
        self.daemon.add(LOCAL_PROJECT, "probe_worker")
        self.assertEqual([], self.groups.started("probe_group"), "an entry that no command was sent for is pending, and names nothing")

    def test_a_down_is_never_sent_when_the_ledger_names_nothing_of_the_group(self) -> None:
        self.daemon.add(LOCAL_PROJECT, "probe_worker", "paused")
        with self.assertRaises(inherited_workloads.NothingStarted):
            self.groups.make("down", "probe_group")
        with self.assertRaises(inherited_workloads.NothingStarted):
            self.groups.cli("down", "probe_group", available=30000)
        self.assertEqual([], self.daemon.sent)
        self.assertEqual("paused", self.daemon.state_of(LOCAL_PROJECT, "probe_worker"))

    def test_a_read_that_fails_refuses_the_start(self) -> None:
        self.daemon.fail = True
        self.assertFalse(self.groups.read_before())
        self.assertEqual({"inherited workloads": False}, verdicts(self.groups.record))
        self.assertEqual([], self.daemon.stops())

    def test_a_group_up_carries_no_only_list(self) -> None:
        trial = run_registry.guarded_projects(LOCAL_PROJECT)[1]
        self.groups.registry.add("network", f"{trial}_default", f"{run_registry.COMPOSE_LABEL}={trial}")
        self.groups.make("up", "probe_group")
        (words,) = [words for words in self.daemon.sent if "group-up" in words]
        self.assertFalse([word for word in words if word.startswith("ONLY=")])

    def test_the_recreate_of_a_code_location_that_ran_before_the_run_is_refused_and_sends_nothing(self) -> None:
        self.daemon.add(LOCAL_PROJECT, self.runner.CODE_SERVICE)
        self.assertTrue(self.groups.read_before())
        sent: list[Any] = []

        def compose_run(*words: str, **_options: Any) -> tuple[int, str]:
            sent.append(words)
            return 0, ""

        self.groups.stack = SimpleNamespace(compose_run=compose_run)
        with mock.patch.object(self.runner.admitted_launch, "launch_recreate", side_effect=AssertionError("a recreate was launched")):
            code = self.runner.recreate_code_location(self.groups)
        self.assertEqual(1, code)
        self.assertEqual([], sent)
        self.assertEqual([], self.daemon.stops())
        self.assertFalse(verdicts(self.groups.record)["recreate of the code location"])

    def test_no_recreate_of_the_code_location_is_sent_without_the_read(self) -> None:
        self.groups.stack = SimpleNamespace(compose_run=lambda *words, **_options: self.fail("a recreate was sent"))
        with self.assertRaises(inherited_workloads.InheritedUnread):
            self.runner.recreate_code_location(self.groups)


POSTGRES_PROJECT = "stack_postgres_0a1b2c3d"
OTHER_PROJECT = "surgical_risk"


@unittest.skipUnless(present("stack_postgres"), ABSENT)
class StackPostgres(unittest.TestCase):
    """``tests/e2e/stack_postgres.py``: the ``recreate`` case removes the container and the network of the run's own local project, by the IDs recorded at their
    creation (``owned_removal.remove_proven``, tested in ``test_proven_removal``)."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_postgres")
        self.daemon = Daemon()
        self.daemon.add(OTHER_PROJECT, "postgres")
        self.daemon.add(OTHER_PROJECT, "kafka")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_stops_")))
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(mock.patch.object(self.runner, "run_command", self.daemon.completed))
        stack.enter_context(mock.patch.object(proven_gate, "run_command", self.daemon.completed))
        self.deploys: list[str] = []
        stack.enter_context(mock.patch.object(self.runner, "deploy", self.deploy))
        self.removals: list[object] = []
        stack.enter_context(mock.patch.object(self.runner, "local_cleaner", lambda registry: registry))
        stack.enter_context(mock.patch.object(self.runner, "removed_by_down", lambda _registry, project: [project]))
        stack.enter_context(mock.patch.object(self.runner.owned_removal, "remove_proven", self.remove_proven))

    def deploy(
        self, run: Any, scratch: Path, project: str, name: str, variables: dict[str, Any], *args: Any, **options: Any
    ) -> tuple[int, str, tuple[int, int, int]]:
        self.deploys.append(name)
        self.daemon.add(project, "postgres")
        return 0, "", (0, 0, 0)

    def remove_proven(self, _cleaner: object, _created: object, entries: list[str]) -> bool:
        """The removal of the containers that the case names, here those of the named project."""
        self.removals.extend(entries)
        self.daemon.boxes = [box for box in self.daemon.boxes if box.project not in entries]
        return True

    def stack(self, *made: str) -> Any:
        """The runner's stack over a run record of its own, with a container of each service of ``made`` that the record and the engine show as the run's."""
        registry = gate_record()
        for service in made:
            registry.clear(registry.add("container", f"{POSTGRES_PROJECT}-{service}-1", f"{run_registry.COMPOSE_LABEL}={POSTGRES_PROJECT}"))
        stack = self.runner.Stack(
            self.runner.Local(self.folder / "compose", self.folder / "secrets", POSTGRES_PROJECT, registry),
            record_of(self.runner, "stack_postgres"),
            ["a", "b"],
        )
        stack.wait_healthy = lambda _deadline: 1.0
        stack.psql = lambda *_words, **_options: (0, "written before the restart")
        stack.containers = lambda: []
        return stack

    def recreate(self, stack: Any) -> None:
        self.runner.recreate(SimpleNamespace(registry=object()), stack, self.folder, {})

    def test_the_recreate_case_stops_the_services_that_the_run_made_and_nothing_else(self) -> None:
        stack = self.stack()
        self.assertTrue(self.runner.read_before(stack))
        self.daemon.add(POSTGRES_PROJECT, "postgres")
        self.recreate(stack)
        self.assertEqual([POSTGRES_PROJECT], self.removals)
        self.assertEqual([], [words for words in self.daemon.sent if "down" in words], "the case sends no project-wide down")
        self.assertEqual(["recreate"], self.deploys)
        self.assertEqual({"postgres", "kafka"}, self.daemon.alive(OTHER_PROJECT))
        self.assertEqual({"inherited workloads": True, "recreate": True}, verdicts(stack.record))

    def test_a_service_of_the_project_that_ran_before_the_run_is_never_sent_down(self) -> None:
        self.daemon.add(POSTGRES_PROJECT, "postgres")
        stack = self.stack()
        self.assertTrue(self.runner.read_before(stack))
        self.recreate(stack)
        self.assertEqual([], [words for words in self.daemon.sent if "down" in words])
        self.assertEqual([], self.removals)
        self.assertEqual({"postgres"}, self.daemon.alive(POSTGRES_PROJECT))
        self.assertEqual({"inherited workloads": True, "recreate": False}, verdicts(stack.record))
        self.assertEqual([], self.deploys, "the case goes no further after a refused stop")

    def test_no_down_is_sent_without_the_read(self) -> None:
        self.daemon.add(POSTGRES_PROJECT, "postgres")
        stack = self.stack()
        with self.assertRaises(inherited_workloads.InheritedUnread):
            self.recreate(stack)
        self.assertEqual([], [words for words in self.daemon.sent if "down" in words])
        self.assertEqual([], self.removals)
        self.assertEqual({"postgres"}, self.daemon.alive(POSTGRES_PROJECT))

    def test_the_restart_case_restarts_the_postgres_that_the_run_made_and_never_one_that_ran_before(self) -> None:
        stack = self.stack("postgres")
        self.assertTrue(self.runner.read_before(stack))
        self.daemon.add(POSTGRES_PROJECT, "postgres", run=RUN)
        self.runner.restart(stack)
        self.assertEqual(1, len([words for words in self.daemon.sent if "restart" in words]))
        before = self.stack("postgres")
        self.daemon.sent.clear()
        self.daemon.boxes = [box for box in self.daemon.boxes if box.project != POSTGRES_PROJECT]
        self.daemon.add(POSTGRES_PROJECT, "postgres", run=RUN)
        self.assertTrue(self.runner.read_before(before))
        self.runner.restart(before)
        self.assertEqual([], [words for words in self.daemon.sent if "restart" in words])
        self.assertFalse(verdicts(before.record)["restart"])

    def test_a_read_that_fails_refuses_the_start(self) -> None:
        self.daemon.fail = True
        stack = self.stack()
        self.assertFalse(self.runner.read_before(stack))
        self.assertEqual({"inherited workloads": False}, verdicts(stack.record))

    def test_the_down_of_a_run_whose_deploy_then_fails_still_leaves_the_other_project_running(self) -> None:
        stack = self.stack()
        self.assertTrue(self.runner.read_before(stack))
        self.daemon.add(POSTGRES_PROJECT, "postgres")
        with mock.patch.object(self.runner, "deploy", lambda *_words, **_options: (1, "", (-1, -1, -1))):
            self.recreate(stack)
        self.assertEqual({"postgres", "kafka"}, self.daemon.alive(OTHER_PROJECT))
        self.assertFalse(verdicts(stack.record)["recreate"])


MONITORING_PROJECT = "stack_monitoring_0a1b2c3d"


@unittest.skipUnless(present("stack_monitoring"), ABSENT)
class StackMonitoring(unittest.TestCase):
    """``tests/e2e/stack_monitoring.py``: its two cases of a stopped service stop a service of the run's own project and start it again."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_monitoring")
        self.daemon = Daemon()
        self.daemon.add(OTHER_PROJECT, "grafana")
        self.daemon.add(OTHER_PROJECT, "postgres")
        self.daemon.add(OTHER_PROJECT, "loki")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_stops_")))
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(mock.patch.object(self.runner, "run_command", self.daemon.completed))
        stack.enter_context(mock.patch.object(proven_gate, "run_command", self.daemon.completed))
        self.registry = gate_record()
        self.target = self.runner.Local(folder / "compose", folder / "secrets", [], {}, MONITORING_PROJECT, self.registry)
        self.stack = self.runner.Stack(self.target, record_of(self.runner, "stack_monitoring"), "0a1b2c3d", None)
        # The cases read the stack's metrics and wait for them: the stand-in answers what a stop and a start of the service give.
        stack.enter_context(mock.patch.object(self.stack, "prometheus", lambda _expression: [{"value": [0, "1"]}]))
        stack.enter_context(mock.patch.object(self.runner, "wait_for", lambda *_words, **_options: [{"value": [0, "1"]}]))
        stack.enter_context(mock.patch.object(self.runner, "datasource_state", lambda *_words: "ERROR"))
        stack.enter_context(mock.patch.object(self.runner, "datasource_health", lambda *_words: True))
        stack.enter_context(mock.patch.object(self.stack, "wait_ready", lambda *_words: 0.0))

    def stops(self) -> list[list[str]]:
        return [words for words in self.daemon.sent if "stop" in words]

    def made(self, *services: str) -> None:
        """Containers of ``services`` that this run made, as its record and the engine both show."""
        for service in services:
            name = f"{MONITORING_PROJECT}-{service}-1"
            self.registry.clear(self.registry.add("container", name, f"{run_registry.COMPOSE_LABEL}={MONITORING_PROJECT}"))
            self.daemon.add(MONITORING_PROJECT, service, run=self.registry.run)

    def test_a_stopped_service_case_stops_the_services_that_the_run_made_and_nothing_else(self) -> None:
        self.assertTrue(self.runner.read_before(self.stack))
        self.made("grafana", "postgres")
        self.runner.down_case(self.stack)
        self.assertEqual(2, len(self.stops()))
        self.assertEqual({"grafana", "postgres", "loki"}, self.daemon.alive(OTHER_PROJECT))
        self.assertEqual({"grafana", "postgres"}, self.daemon.alive(MONITORING_PROJECT), "each was started again after its stop")

    def test_a_service_of_the_project_that_ran_before_the_run_is_never_stopped(self) -> None:
        self.daemon.add(MONITORING_PROJECT, "grafana")
        self.daemon.add(MONITORING_PROJECT, "postgres")
        self.daemon.add(MONITORING_PROJECT, "loki")
        self.assertTrue(self.runner.read_before(self.stack))
        self.runner.down_case(self.stack)
        self.runner.datasource_stopped(self.stack)
        self.assertEqual([], self.stops())
        self.assertEqual({"grafana", "postgres", "loki"}, self.daemon.alive(MONITORING_PROJECT))
        verdict = verdicts(self.stack.record)
        self.assertFalse(verdict["a stopped service"])
        self.assertFalse(verdict["Grafana data source with Loki stopped"])

    def test_the_datasource_case_stops_the_loki_that_the_run_made_and_starts_it_again(self) -> None:
        self.assertTrue(self.runner.read_before(self.stack))
        self.made("loki")
        self.runner.datasource_stopped(self.stack)
        self.assertEqual(1, len(self.stops()))
        self.assertEqual({"loki"}, self.daemon.alive(MONITORING_PROJECT))
        self.assertEqual({"grafana", "postgres", "loki"}, self.daemon.alive(OTHER_PROJECT))

    def test_no_stop_is_sent_without_the_read(self) -> None:
        self.daemon.add(MONITORING_PROJECT, "loki")
        with self.assertRaises(inherited_workloads.InheritedUnread):
            self.runner.datasource_stopped(self.stack)
        self.assertEqual([], self.stops())
        self.assertEqual({"loki"}, self.daemon.alive(MONITORING_PROJECT))

    def test_a_stop_cannot_be_sent_through_the_general_compose_command(self) -> None:
        self.daemon.add(MONITORING_PROJECT, "loki")
        for verb in ("stop", "down", "kill", "rm", "restart"):
            with self.subTest(verb=verb), self.assertRaises(RuntimeError):
                self.stack.compose_run(verb, "loki")
        self.assertEqual([], self.stops())

    def test_a_read_that_fails_refuses_the_start(self) -> None:
        self.daemon.fail = True
        self.assertFalse(self.runner.read_before(self.stack))
        self.assertEqual({"inherited workloads": False}, verdicts(self.stack.record))

    def test_the_restart_case_restarts_the_services_that_the_run_made_and_never_one_that_ran_before(self) -> None:
        # The read before the run decides, even for a container that the record and the engine show as the run's own.
        self.made("loki")
        self.assertTrue(self.runner.read_before(self.stack))
        self.made("prometheus", "grafana", "alloy")
        with (
            mock.patch.object(self.runner, "probe_series", lambda *_words: lambda: True),
            mock.patch.object(self.runner, "marker_lines", lambda *_words: lambda: True),
            mock.patch.object(self.runner.time, "sleep", lambda _seconds: None),
            mock.patch.object(self.stack, "loki_lines", lambda *_words, **_options: [(1, "", "SEQ 0a1b2c3d-in 1")]),
            mock.patch.object(self.stack, "prometheus_range", lambda *_words: [1]),
            mock.patch.object(self.stack, "grafana", lambda method, *_words, **_options: (200, '{"uid": "x"}' if method == "POST" else '[{"uid": "x"}]')),
        ):
            self.runner.restart_case(self.stack, 0)
        restarted = [words[words.index("restart") + 1] for words in self.daemon.sent if "restart" in words]
        self.assertEqual(["prometheus", "grafana", "alloy"], restarted)
        self.assertIn(False, [item.passed for item in self.stack.record.observations if item.case == "restart of a monitoring service"])


SINKS_PROJECT = "secret_sinks-0a1b2c3d"


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class SecretSinks(unittest.TestCase):
    """``tests/e2e/secret_sinks.py``: the local run stops its own PostgreSQL once, and the host runs start Airbyte's group and never stop it."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("secret_sinks")
        self.daemon = Daemon(groups={"ingestion": INGESTION}, k3s=set(INGESTION), group_project=HOST_PROJECT)
        self.daemon.add(OTHER_PROJECT, "postgres")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_stops_")))
        patches = contextlib.ExitStack()
        self.addCleanup(patches.close)
        patches.enter_context(mock.patch.object(self.runner, "run_command", self.daemon.completed))
        patches.enter_context(mock.patch.object(proven_gate, "run_command", self.daemon.completed))
        self.record = record_of(self.runner, "secret_sinks")
        self.target = self.runner.Local(self.folder, SINKS_PROJECT, {})
        self.stack = self.runner.Stack(self.target, self.record, [])

    def stops(self) -> list[list[str]]:
        return self.daemon.stops()

    def planted(self) -> None:
        secrets = self.folder / "secrets" / "postgres"
        secrets.mkdir(parents=True)
        # The password file is the run's own: the runner replaces it, and a run writes over nothing that it did not journal.
        self.runner.data_cache.write_text(secrets / "postgres.password", "synthetic-password\n")
        with (
            mock.patch.object(self.runner, "run_steps", lambda *_words, **_options: (1, "password authentication failed", (0, 0, 1))),
            mock.patch.object(self.runner.Stack, "wait_healthy", lambda *_words, **_options: True),
        ):
            self.runner.planted_faults(self.stack, self.folder, {}, {}, {})

    def test_the_stopped_server_case_stops_the_postgres_that_the_run_made_and_starts_it_again(self) -> None:
        self.assertTrue(self.runner.read_before(self.stack))
        self.daemon.add(SINKS_PROJECT, "postgres")
        self.planted()
        self.assertEqual(1, len(self.stops()))
        self.assertEqual({"postgres"}, self.daemon.alive(SINKS_PROJECT))
        self.assertEqual({"postgres"}, self.daemon.alive(OTHER_PROJECT))

    def test_a_postgres_that_ran_before_the_run_is_never_stopped(self) -> None:
        self.daemon.add(SINKS_PROJECT, "postgres")
        self.assertTrue(self.runner.read_before(self.stack))
        self.planted()
        self.assertEqual([], self.stops())
        self.assertEqual({"postgres"}, self.daemon.alive(SINKS_PROJECT))
        self.assertFalse(verdicts(self.record)["stopped server"])

    def test_no_stop_is_sent_without_the_read(self) -> None:
        self.daemon.add(SINKS_PROJECT, "postgres")
        with self.assertRaises(inherited_workloads.InheritedUnread):
            self.planted()
        self.assertEqual([], self.stops())

    def test_a_stop_cannot_be_sent_through_the_general_compose_command(self) -> None:
        self.daemon.add(SINKS_PROJECT, "postgres")
        for verb in ("stop", "down", "kill", "rm", "restart"):
            with self.subTest(verb=verb), self.assertRaises(RuntimeError):
                self.stack.compose_run(verb, "postgres")
        self.assertEqual([], self.stops())

    def test_a_read_that_fails_refuses_the_start(self) -> None:
        self.daemon.fail = True
        self.assertFalse(self.runner.read_before(self.stack))
        self.assertEqual({"inherited workloads": False}, verdicts(self.record))

    def test_the_start_of_the_ingestion_group_keeps_a_workload_that_ran_before_and_sends_no_stop(self) -> None:
        self.daemon.wanted = {"airbyte_server"}
        self.runner.start_ingestion_group(self.stack, self.record, True)
        self.assertEqual({"airbyte_server", *INGESTION}, self.daemon.wanted)
        self.assertEqual([], self.stops())
        self.assertTrue(verdicts(self.record)["ingestion group"])

    def test_the_start_of_the_ingestion_group_never_scales_an_inherited_deployment_down(self) -> None:
        """Round 2, item 3: two replicas of Airbyte's server ran before the run. The group start used to scale them to one and the setup passed; it now refuses
        and leaves both, and the run's setup fails."""
        self.daemon.wanted = {"airbyte_server"}
        self.daemon.replicas = {"airbyte_server": 2}
        self.runner.start_ingestion_group(self.stack, self.record, True)
        self.assertEqual(2, self.daemon.replicas["airbyte_server"])
        self.assertEqual({"airbyte_server"}, self.daemon.wanted, "no workload was started either")
        self.assertEqual([], self.stops())
        self.assertFalse(verdicts(self.record)["ingestion group"])

    def test_the_start_of_the_ingestion_group_keeps_the_replicas_of_a_workload_that_wanted_one_before(self) -> None:
        self.daemon.wanted = {"airbyte_server"}
        self.daemon.replicas = {"airbyte_server": 1}
        self.runner.start_ingestion_group(self.stack, self.record, True)
        self.assertEqual(1, self.daemon.replicas["airbyte_server"])
        self.assertTrue(verdicts(self.record)["ingestion group"])

    def test_a_read_of_the_wanted_workloads_that_fails_starts_nothing(self) -> None:
        self.daemon.fail = True
        self.runner.start_ingestion_group(self.stack, self.record, True)
        self.assertEqual([], [words for words in self.daemon.sent if "up" in words and "scripts.stack.groups" in words])
        self.assertEqual(set(), self.daemon.wanted)
        self.assertFalse(verdicts(self.record)["ingestion group"])

    def unsealed(self) -> Any:
        return mock.patch.multiple(
            self.runner.Stack,
            wait_healthy=lambda *_words, **_options: True,
            http=lambda *_words, **_options: (200, '{"sealed": false, "type": "static"}'),
        )

    def test_the_unseal_case_restarts_the_openbao_that_the_run_made_and_never_one_that_ran_before(self) -> None:
        self.assertTrue(self.runner.read_before(self.stack))
        self.daemon.add(SINKS_PROJECT, "openbao")
        with self.unsealed():
            self.runner.unseal_case(self.stack)
        self.assertEqual(1, len([words for words in self.daemon.sent if "restart" in words]))
        self.assertTrue(verdicts(self.record)["openbao unlock key"])

    def test_the_unseal_case_never_restarts_an_openbao_that_ran_before_the_run(self) -> None:
        self.daemon.add(SINKS_PROJECT, "openbao")
        self.assertTrue(self.runner.read_before(self.stack))
        with self.unsealed():
            self.runner.unseal_case(self.stack)
        self.assertEqual([], [words for words in self.daemon.sent if "restart" in words])
        self.assertFalse(verdicts(self.record)["openbao unlock key"])


CATALOG_PROJECT = "p2_spark_trino_0a1b2c3d"


@unittest.skipUnless(present("catalog_proof"), ABSENT)
class CatalogProof(unittest.TestCase):
    """``tests/e2e/catalog_proof.py local``: the run restarts and recreates its own Trino, which it stops for a moment, and nothing else."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("catalog_proof")
        self.daemon = Daemon()
        self.daemon.add(OTHER_PROJECT, "trino")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_stops_")))
        patches = contextlib.ExitStack()
        self.addCleanup(patches.close)
        patches.enter_context(mock.patch.object(self.runner, "run_command", self.daemon.completed))
        patches.enter_context(mock.patch.object(proven_gate, "run_command", self.daemon.completed))
        self.record = record_of(self.runner, "catalog_proof")
        self.registry = run_registry.Registry(folder, "0a1b2c3d")
        self.record.bind(self.registry)
        self.stack = self.runner.Stack(self.runner.Local(folder / "compose", folder / "secrets", CATALOG_PROJECT), self.record)
        patches.enter_context(mock.patch.object(self.runner.Stack, "wait_healthy", lambda *_words, **_options: 1.0))
        self.folder = folder

    def stops(self) -> list[list[str]]:
        return self.daemon.stops()

    def test_the_restart_and_the_recreate_stop_the_trino_that_the_run_made_and_nothing_else(self) -> None:
        self.assertTrue(self.runner.read_before(self.stack))
        held = self.daemon.add(CATALOG_PROJECT, "trino").identifier
        restarted = self.stack.restart_trino(self.registry, held)
        self.assertTrue(restarted is not None and restarted.passed)
        self.assertIsNotNone(self.stack.pin_trino("tag", str(self.folder / "pinned.env")))
        self.assertEqual(2, len(self.stops()))
        self.assertEqual({"trino"}, self.daemon.alive(OTHER_PROJECT))
        self.assertEqual({"trino"}, self.daemon.alive(CATALOG_PROJECT))

    def test_a_trino_that_ran_before_the_run_is_never_restarted_or_recreated(self) -> None:
        held = self.daemon.add(CATALOG_PROJECT, "trino").identifier
        self.assertTrue(self.runner.read_before(self.stack))
        with self.assertRaises(inherited_workloads.InheritedStop):
            self.stack.restart_trino(self.registry, held)
        with self.assertRaises(inherited_workloads.InheritedStop):
            self.stack.pin_trino("tag", str(self.folder / "pinned.env"))
        self.assertEqual([], self.stops())
        self.assertEqual({"trino"}, self.daemon.alive(CATALOG_PROJECT))

    def test_the_restart_case_of_a_trino_that_ran_before_the_run_fails_and_sends_nothing(self) -> None:
        self.daemon.add(CATALOG_PROJECT, "trino")
        self.assertTrue(self.runner.read_before(self.stack))
        proof = self.runner.Proof.__new__(self.runner.Proof)
        proof.stack, proof.record, proof.registry = self.stack, self.record, self.registry
        with (
            mock.patch.object(proof, "trino_rows", lambda *_words: [[1, 1]], create=True),
            mock.patch.object(proof, "trino_snapshot", lambda *_words: "1", create=True),
        ):
            proof.restart("tag")
        self.assertEqual([], self.stops())
        self.assertFalse(verdicts(self.record)["restart of Trino"])

    def test_no_stop_is_sent_without_the_read(self) -> None:
        held = self.daemon.add(CATALOG_PROJECT, "trino").identifier
        with self.assertRaises(inherited_workloads.InheritedUnread):
            self.stack.restart_trino(self.registry, held)
        with self.assertRaises(inherited_workloads.InheritedUnread):
            self.stack.pin_trino("tag", str(self.folder / "pinned.env"))
        self.assertEqual([], self.stops())

    def test_a_stop_cannot_be_sent_through_the_general_compose_command(self) -> None:
        self.daemon.add(CATALOG_PROJECT, "trino")
        for words in (("stop", "trino"), ("down",), ("kill", "trino"), ("rm", "trino"), ("restart", "trino"), ("up", "--force-recreate", "trino")):
            with self.subTest(words=words), self.assertRaises(RuntimeError):
                self.stack.compose_run(*words)
        self.assertEqual([], self.stops())

    def test_a_read_that_fails_refuses_the_start(self) -> None:
        self.daemon.fail = True
        self.assertFalse(self.runner.read_before(self.stack))
        self.assertEqual({"inherited workloads": False}, verdicts(self.record))


JOINED_PROJECT = "p2_join3_0a1b2c3d"
BATCH_PROJECT = "p8-host-0a1b2c3d-0a1b2c3d"


def empty_registry(folder: Path) -> run_registry.Registry:
    return run_registry.Registry(folder, "0a1b2c3d")


@unittest.skipUnless(present("stream_host"), ABSENT)
class StreamHost(unittest.TestCase):
    """``tests/e2e/stream_host.py``, phase 8's, changed only as far as the shared fix needs (it needs none): it sends no ``up`` of a service, no stop and no
    group down of the deployed project, and its cleanup removes only what its registry proves that it made. These cases pin that, with the deployed project and
    a project of the batch's kind running before the run."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stream_host")
        self.daemon = Daemon()
        for service in ("kafka", "apicurio", "nessie", "dagster_webserver"):
            self.daemon.add(self.runner.DEPLOYED_PROJECT, service)
        self.daemon.add(BATCH_PROJECT, "compat_registry")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_stops_")))

    def alive(self) -> tuple[set[str], set[str]]:
        return self.daemon.alive(self.runner.DEPLOYED_PROJECT), self.daemon.alive(BATCH_PROJECT)

    def test_no_command_that_stops_or_replaces_a_service_is_built_for_the_deployed_project(self) -> None:
        for words in (
            ("down",),
            ("down", "replay"),
            ("stop", "kafka"),
            ("kill", "kafka"),
            ("rm", "--force", "kafka"),
            ("restart", "kafka"),
            ("up", "--force-recreate", "kafka"),
            ("down", "--volumes"),
        ):
            with self.subTest(words=words), self.assertRaises(self.runner.PlatformRefusal):
                self.runner.compose_target(words)
            with self.subTest(broker=words), self.assertRaises(self.runner.PlatformRefusal):
                self.runner.broker_command(*words)
        self.assertEqual([], self.daemon.sent)

    def teardown(self, registry: run_registry.Registry) -> tuple[int, list[str]]:
        """The runner's own teardown of a kept batch (``teardown_host``: its removal of the registered resources, its deletion of the references and its
        read-back) over ``registry``, with the deployed host's engine as the stand-in daemon. It gives the exit code and the steps that the teardown took."""
        taken: list[str] = []
        real = run_minimal.remove_registered

        def recording(steps: Any, cleaner: Any, kinds: Any, *rest: Any) -> None:
            taken.extend(run_minimal.REMOVAL_STEPS[kind] for kind in kinds)
            real(steps, cleaner, kinds, *rest)

        runs = self.folder / "runs"
        with (
            mock.patch.object(self.runner, "host_docker", lambda _registry, _seconds: run_registry.TwoStreams(self.daemon)),
            mock.patch.object(self.runner, "connect_catalog", lambda _registry: SimpleNamespace()),
            mock.patch.object(run_registry, "kept_registry", lambda *_words: registry),
            mock.patch.object(run_minimal, "remove_registered", recording),
        ):
            code = self.runner.teardown_host(BATCH_PROJECT, runs)
        return code, taken

    def test_the_teardown_of_a_run_that_registered_nothing_stops_nothing(self) -> None:
        before = self.alive()
        code, taken = self.teardown(empty_registry(self.folder))
        self.assertIn(run_minimal.REMOVAL_STEPS["container"], taken, "the teardown ran its removal of the containers")
        self.assertEqual(0, code)
        self.assertEqual([], self.daemon.stops())
        self.assertEqual(before, self.alive())

    def test_the_teardown_never_removes_a_workload_that_it_did_not_register(self) -> None:
        registry = empty_registry(self.folder)
        registry.add("container", f"{BATCH_PROJECT}-compat_registry-1", f"{run_registry.COMPOSE_LABEL}={BATCH_PROJECT}")
        before = self.alive()
        _, taken = self.teardown(registry)
        self.assertIn(run_minimal.REMOVAL_STEPS["container"], taken, "the teardown ran its removal of the containers")
        self.assertEqual([], self.daemon.stops(), "the name was registered, but nothing proves that this run made it")
        self.assertEqual(before, self.alive())

    def test_a_teardown_that_does_not_run_fails_these_tests(self) -> None:
        with mock.patch.object(self.runner, "teardown_host", lambda *_words: 0), self.assertRaises(AssertionError):
            self.test_the_teardown_never_removes_a_workload_that_it_did_not_register()


@unittest.skipUnless(present("stack_joined"), ABSENT)
class StackJoined(unittest.TestCase):
    """``tests/e2e/stack_joined.py``: it starts the batch group in its own launch-unique project and stops nothing but what its registry proves that it made."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_joined")
        self.daemon = Daemon()
        self.daemon.add(OTHER_PROJECT, "postgres")
        self.daemon.add(JOINED_PROJECT, "postgres")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_stops_")))

    def teardown(self, registry: run_registry.Registry) -> list[tuple[str, bool]]:
        """The runner's own teardown (``teardown``: the end of the run's slot container, then the removal of what its registry holds) with the Docker engine
        as the stand-in daemon, and the steps that it took with whether each held."""
        taken: list[tuple[str, bool]] = []

        class Steps(run_minimal.Teardown):
            def take(self, step: str, action: Any, *, check: bool) -> bool:
                held = action() is True
                taken.append((step, held))
                return held

        run = SimpleNamespace(registry=registry)
        with (
            mock.patch.object(run_registry, "local_docker", lambda _seconds: run_registry.TwoStreams(self.daemon)),
            mock.patch.object(self.runner.spark_slot, "settle_owned", lambda *_words: None),
            mock.patch.object(self.runner.spark_slot, "local_docker", lambda: self.daemon),
        ):
            self.runner.teardown(run, None, Steps(cast(Any, SimpleNamespace(take=lambda *_: None))))
            self.runner.cleaner_of(run).read_back()
        return taken

    def test_the_teardown_of_a_run_that_registered_nothing_stops_nothing(self) -> None:
        taken = self.teardown(empty_registry(self.folder))
        self.assertEqual(self.runner.END_SLOT_STEP, taken[0][0], "the teardown ran")
        self.assertEqual({run_minimal.REMOVAL_STEPS[kind] for kind in self.runner.REMOVAL_ORDER}, {step for step, _ in taken[1:]})
        self.assertTrue(all(held for _, held in taken))
        self.assertEqual([], self.daemon.stops())
        self.assertEqual({"postgres"}, self.daemon.alive(OTHER_PROJECT))
        self.assertEqual({"postgres"}, self.daemon.alive(JOINED_PROJECT))

    def test_the_teardown_never_removes_a_workload_that_it_did_not_prove_that_it_made(self) -> None:
        registry = empty_registry(self.folder)
        registry.add("container", f"{JOINED_PROJECT}-postgres-1", f"{run_registry.COMPOSE_LABEL}={JOINED_PROJECT}")
        taken = self.teardown(registry)
        self.assertEqual(self.runner.END_SLOT_STEP, taken[0][0], "the teardown ran")
        self.assertEqual([], self.daemon.stops())
        self.assertEqual({"postgres"}, self.daemon.alive(JOINED_PROJECT))

    def test_a_teardown_that_does_not_run_fails_these_tests(self) -> None:
        with mock.patch.object(self.runner, "teardown", lambda *_words: None), self.assertRaises(IndexError):
            self.test_the_teardown_never_removes_a_workload_that_it_did_not_prove_that_it_made()


STOP_WORDS = frozenset({"stop", "kill", "rm", "down", "restart", "--force-recreate", "group-down"})
GROUP_COMMAND = "scripts.stack.groups"
GATE_STOPS = frozenset({f"{module}.{name}" for module in ("gate", "proven_gate") for name in ("restart", "recreate")} | {"owned_removal.remove_proven"})
# The functions of each runner whose code holds a word that stops, restarts or recreates a workload, and the name that each of them must call or hold, which
# is the check against the read of what ran before the run. A function of the first kind that is not here is a stop that this test does not know.
STOP_SURFACE: dict[str, dict[str, str | None]] = {
    "catalog_proof": {"<module>": None, "Stack.compose_run": None, "Stack.restart_trino": "refuse_inherited", "Stack.pin_trino": "refuse_inherited"},
    "secret_sinks": {"<module>": None, "Stack.restart": "refuse_inherited", "Stack.stop": "refuse_inherited"},
    "stack_groups": {
        # The one sender of the local group command: a ``down`` names the ledger's services, and the gate builds its words.
        "Groups.through_gate": "inherited_workloads.recorded(self.started(group))",
        # The one sender of a request to the host starter: a stop keeps every service of the group that the ledger does not name.
        "Groups.ask_starter": "inherited_workloads.recorded(self.started(group))",
        "starter_command": "groups.ask_starter(",
        "make_commands": "groups.make(",
        "admission_from_make": "groups.make(",
        "job_cases": "groups.make(",
        "recreate_code_location": "refuse_inherited",
        # The group command of ``up`` alone: no word of this function stops.
        "start_group": None,
    },
    "stack_monitoring": {"<module>": None, "Stack.stop": "refuse_inherited", "Stack.restart": "refuse_inherited", "retention_case.stop": "held()"},
    "stack_postgres": {"recreate": "require_nothing_inherited", "restart": "refuse_inherited"},
    "stream_host": {"<module>": None, "compose_target": "PlatformRefusal"},
    "stack_joined": {"admission_cases": None},
}
# The functions that send a group down: only these, and each names the services of the run's ledger (``Groups.started``), never a read.
GROUP_DOWN_SENDERS = {"stack_groups": {"Groups.through_gate", "HostGroups.down_ingestion"}}


def stop_words_of(name: str) -> tuple[dict[str, set[str]], dict[str, str], list[str]]:
    """The functions of ``tests/e2e/<name>.py`` that hold a string of ``STOP_WORDS`` or of the group command, by dotted name, the source of each function, and
    the functions that call ``group_down_words`` or the Docker step gate's group command."""
    source = Path(str(import_runner(name).__file__)).read_text()
    found: dict[str, set[str]] = {}
    sources: dict[str, str] = {}
    senders: list[str] = []

    def visit(node: ast.AST, scope: list[str]) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                dotted = ".".join([*scope, child.name])
                sources[dotted] = ast.get_source_segment(source, child) or ""
                visit(child, [*scope, child.name])
                continue
            where = ".".join(scope) or "<module>"
            if isinstance(child, ast.Constant) and isinstance(child.value, str) and (child.value in STOP_WORDS or child.value == GROUP_COMMAND):
                found.setdefault(where, set()).add(child.value)
            # The gate's restart and recreate stop a container for a moment, and the proven removal stops and removes it: their words are in those modules.
            if isinstance(child, ast.Call) and ast.unparse(child.func) in GATE_STOPS:
                found.setdefault(where, set()).add(ast.unparse(child.func))
            if isinstance(child, ast.Call) and getattr(child.func, "attr", getattr(child.func, "id", "")) == "group_down_words":
                senders.append(where)
            # The gate's group command: the one with the declared values of a run (``re.Match.group`` takes none).
            if isinstance(child, ast.Call) and getattr(child.func, "attr", "") == "group" and any(word.arg == "declared" for word in child.keywords):
                senders.append(where)
            visit(child, scope)

    visit(ast.parse(source), [])
    return found, sources, senders


@unittest.skipUnless(all(present(name) for name in STOP_SURFACE), ABSENT)
class StopSurface(unittest.TestCase):
    """The runners hold a word that stops, restarts or recreates a workload only where the code checks the read of what ran before the run."""

    def test_a_word_that_stops_is_only_in_a_function_that_checks_the_read(self) -> None:
        for name, allowed in STOP_SURFACE.items():
            found, sources, _ = stop_words_of(name)
            with self.subTest(runner=name):
                self.assertEqual([], sorted(set(found) - set(allowed)), "a stop of a runner that no check of what ran before the run guards")
                for function, needed in allowed.items():
                    if needed is not None and function in found:
                        self.assertIn(needed, sources[function], function)
                if name == "stack_monitoring":
                    self.assertIn('stack.require_registered("container", name)', sources["retention_case.held"])

    def test_the_general_compose_method_lists_no_verb_that_it_refuses_before_that_list_is_read(self) -> None:
        """The general method of ``catalog_proof`` and ``stack_monitoring`` refuses a stopping verb before it reads ``CHANGING_VERBS``: a stop verb in that list
        is a second copy that nothing reaches."""
        for name in ("catalog_proof", "stack_monitoring"):
            runner = import_runner(name)
            with self.subTest(runner=name):
                self.assertEqual([], sorted(set(runner.CHANGING_VERBS) & set(runner.STOPPING_VERBS)))
                self.assertEqual({"up", "start"}, set(runner.CHANGING_VERBS))

    def test_a_group_down_is_built_only_by_the_functions_that_name_the_ledger(self) -> None:
        for name, allowed in GROUP_DOWN_SENDERS.items():
            _, _, senders = stop_words_of(name)
            with self.subTest(runner=name):
                self.assertEqual([], sorted(set(senders) - allowed))
                self.assertEqual(sorted(allowed), sorted(set(senders)))

    def test_each_runner_that_stops_reads_what_ran_before_and_lists_the_helper_as_a_source(self) -> None:
        for name in ("catalog_proof", "secret_sinks", "stack_groups", "stack_monitoring", "stack_postgres"):
            source = Path(str(import_runner(name).__file__)).read_text()
            calls = [
                node
                for node in ast.walk(ast.parse(source))
                if isinstance(node, ast.Call) and getattr(node.func, "attr", getattr(node.func, "id", "")) == "read_before"
            ]
            with self.subTest(runner=name):
                self.assertGreaterEqual(len(calls), 2 if name == "stack_groups" else 1, "the run is not started before the read")
                self.assertTrue("Path(inherited_workloads.__file__)" in source, "the runner does not name the shared module among its sources")

    def test_a_down_of_stack_groups_outside_its_two_commands_and_the_starter_s_request_is_the_action_that_they_take(self) -> None:
        tree = ast.parse(Path(str(import_runner("stack_groups").__file__)).read_text())
        actions = {
            id(call.args[0])
            for call in ast.walk(tree)
            if isinstance(call, ast.Call) and getattr(call.func, "attr", "") in {"make", "cli", "ask_starter"} and call.args
        }
        lines = [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Constant) and node.value == "down" and id(node) not in actions]
        # The comparisons inside ``through_gate``, the one sender of both commands, and ``ask_starter`` are the only other "down"s of the file.
        self.assertEqual(2, len(lines))


if __name__ == "__main__":
    unittest.main()
