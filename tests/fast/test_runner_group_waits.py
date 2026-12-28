"""The host case in which one job waits for the ingestion group that another job holds, of ``tests/e2e/stack_groups.py``.

The runner stays untracked, so each test skips when it is not on this machine. The deployed Dagster is a stand-in (``Queue``): a clock, one slot for the heavy
tag that every job of a group carries, and the jobs' own starts and stops of the group. No SSH, no Docker and no Dagster runs here.

Failure modes covered here:

- The second job runs beside the first one, or it left the queue before its deadline and has no start yet, and the case passes.
- The second job waits for another reason than the first one: the first one never held the group, or it had ended.
- The first job never sees the group healthy, and a second job is launched all the same.
- A job that waits longer than the stated deadline is not canceled, or it is canceled and starts later.
- The cancel is refused, or it ends the job that holds the group, and the case passes.
- Dagster gives a job that was canceled in its queue the time of the cancel as its start, and the case reads that as a job that started.
- The canceled job is taken for one that started the group, so the cleanup names workloads that it never touched, or a job that did start counts as one that
  did not, so a workload that it left running is not named.
- The second job runs after the first one without starting and stopping the group itself, so the group was not free, and the case passes.
- The second job fails after its wait, or a workload stays up, and the case passes.
- The case launches a job although the group could not be shown at zero before it.
- The wait at the deadline has no end of its own.
- The third job starts while the first one still runs, after its hold is over, and the case passes.
- The third job's own step never sees the group healthy, and the case passes.
- An error or an interrupt in the middle of the case leaves a job in the queue, which starts after the run is over.
- The cancel is accepted and the job never ends, and the case goes on or the cleanup counts it as ended.
- The cleanup cancels a job that this run did not launch, waits without an end, or stops at the first job that it cannot cancel.
- A job that is not proven ended is not named, or the read-back of the run is clean with it.
- The cleanup cancels the job that holds the group first, so the queued one starts in its place.
- The answer of a launch is lost, or names another run, and the job starts after the cleanup with nothing that names it.
- The cleanup looks once for a job whose answer was lost, before Dagster has made it, or looks for it without an end.
- The cleanup takes a run that Dagster lists without this launch's own tag for the lost job and cancels it.
"""

from __future__ import annotations

import json
import unittest
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.fast import inherited_workloads, run_minimal
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.fast.test_runner_group_stops import INGESTION, FakeSteps, record_of, verdicts

HOLDS, DEADLINE, WAITS = (
    "job that holds the ingestion group",
    "job that still waits for the held group at its deadline",
    "job that waits for the group that another job holds",
)
# The seconds that a stand-in job takes to start the group and to stop it.
START, STOP = 20, 10
# The seconds after which Dagster makes a job whose launch gave no answer in time.
LATE = 40


class Queue:
    """Dagster with one slot for the heavy tag. Time moves with the runner's sleeps and a little with each request."""

    def __init__(self, runner: Any) -> None:
        self.runner = runner
        self.now = 1000.0
        self.runs: dict[str, dict[str, Any]] = {}
        self.deadlines: list[float] = []
        # Planted faults, each by its name: what the stand-in then does is read where the name is.
        self.faults: set[str] = set()
        # The runs that a cancel named, in the order of the requests, and how many reads of a run came.
        self.cancels: list[str] = []
        self.reads = 0
        # The launches whose answer was lost and that Dagster makes only later: the moment and the parameters of each.
        self.delayed: list[tuple[float, dict[str, Any]]] = []
        self.lookups = 0

    def length(self, run: dict[str, Any]) -> float:
        return float(START + run["seconds"] + STOP)

    def ended(self, run: dict[str, Any]) -> bool:
        return self.end(run) is not None

    def end(self, run: dict[str, Any]) -> float | None:
        if run["canceled"] is not None:
            return float(run["canceled"])
        return None if run["start"] is None or self.now < run["start"] + self.length(run) else float(run["start"] + self.length(run))

    def frees_early(self, run: dict[str, Any]) -> bool:
        """Whether the slot of ``run`` is given away while it still stops the group: its hold is over and its end is not there."""
        return "slot freed early" in self.faults and self.now >= run["start"] + START + run["seconds"]

    def advance(self) -> None:
        """Make each launch that is due, and give the slot to the first job that waits, once no other one holds it."""
        for due in [item for item in self.delayed if item[0] <= self.now]:
            self.delayed.remove(due)
            self.add(due[1])
        for run in self.runs.values():
            holding = [other for other in self.runs.values() if other["start"] is not None and not self.ended(other) and not self.frees_early(other)]
            if run["start"] is None and run["canceled"] is None and not run["canceling"] and (not holding or "no slot" in self.faults):
                run["start"] = self.now

    def status(self, run: dict[str, Any]) -> str:
        if run["canceled"] is not None:
            return "CANCELED"
        if run["canceling"]:
            return "CANCELING"
        if run["start"] is None:
            # A job that left the queue and has no start yet is no waiting job.
            return "STARTING" if f"{run['number']} left the queue" in self.faults else "QUEUED"
        if not self.ended(run):
            return "STARTED"
        return "FAILURE" if run["number"] in self.failing() else "SUCCESS"

    def failing(self) -> set[int]:
        return {number for number, fault in ((1, "holder fails"), (3, "waiting job fails")) if fault in self.faults}

    def group_tags(self, run: dict[str, Any]) -> dict[str, str]:
        """The tags that the job itself writes at its end. One that found the group up says that it stopped nothing."""
        prefix = f"{self.runner.TAG_PREFIX}/ingestion"
        found_up = run["number"] == 3 and "group was up" in self.faults
        lost = f"no tags of {run['number']}" in self.faults
        done = {f"{prefix}/stopped": "none" if found_up else ",".join(INGESTION), f"{prefix}/left_running": "none", f"{prefix}/not_confirmed": "none"}
        return done if run["start"] is not None and self.ended(run) and not lost else {}

    def http(self, port: int, path: str, body: str) -> tuple[int, str]:
        self.now += 0.1
        self.advance()
        request, runner = json.loads(body), self.runner
        query, variables = request["query"], request["variables"]
        if query == runner.LAUNCH:
            return self.launch(variables["p"])
        if query == runner.TAGGED_RUNS_QUERY:
            return self.listed(variables["filter"])
        if query == runner.ingestion_host.TERMINATE:
            return 200, json.dumps({"data": {"terminateRun": self.terminate(variables["id"])}})
        [(run_id, run)] = [(run_id, run) for run_id, run in self.runs.items() if f'"{run_id}"' in query]
        if query == runner.EVENTS_QUERY % run_id:
            healthy = run["start"] is not None and self.now >= run["start"] + START and f"{run['number']} never healthy" not in self.faults
            events = [runner.log_event(run_id, runner.GROUP_HEALTHY_LINE)] if healthy else []
            return 200, json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": [*self.life(run_id, run), *events]}}})
        if query != runner.RUN_QUERY % run_id:
            raise AssertionError("a request that the case never sends")
        self.reads += 1
        if "first read lost" in self.faults and self.reads == 1:
            return 500, ""
        tags = [{"key": key, "value": value} for key, value in {**run["tags"], **self.group_tags(run)}.items()]
        end = None if f"no end of {run['number']}" in self.faults else self.end(run)
        # Dagster answers the time of the cancel as the start of a run that it canceled in its queue (read on the host on Dec 28 2026).
        start = run["start"] if run["start"] is not None else run["canceled"]
        facts = {"__typename": "Run", "runId": run_id, "status": self.status(run), "startTime": start, "endTime": end, "tags": tags}
        return 200, json.dumps({"data": {"runOrError": facts}})

    def life(self, run_id: str, run: dict[str, Any]) -> list[dict[str, Any]]:
        """The events of Dagster's own that the run has so far, in their order, as the host's Dagster answered them on Dec 28 2026."""
        launched = [("RunStartingEvent", ""), ("EngineEvent", "Started process for run (pid: 1).")]
        canceled = [("RunCancelingEvent", "Canceling run from the queue."), ("RunCanceledEvent", "This run has been marked as canceled.")]
        found = [("RunEnqueuedEvent", ""), *(launched if run["start"] is not None else []), *(canceled if run["canceled"] is not None else [])]
        if "canceled as it was launched" in self.faults and run["number"] == 2:
            found[1:1] = launched[:1]
        nullable = ("EngineEvent", "RunCanceledEvent")
        return [{"__typename": kind, "runId": run_id, "message": text, **({"error": None} if kind in nullable else {})} for kind, text in found]

    def launch(self, parameters: dict[str, Any]) -> tuple[int, str]:
        """Dagster's answer to a launch. A lost one is no answer, and the job is made at once, later or never."""
        number = len(self.runs) + len(self.delayed) + 1
        if f"launch {number} never arrives" in self.faults:
            return 500, ""
        if f"job {number} is made late" in self.faults:
            self.delayed.append((self.now + LATE, parameters))
            return 500, ""
        run_id = self.add(parameters)
        if f"connection breaks at launch {number}" in self.faults:
            raise OSError("synthetic")
        if f"answer of {number} is lost" in self.faults:
            return 500, ""
        return 200, json.dumps({"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": run_id}}}})

    def listed(self, asked: dict[str, Any]) -> tuple[int, str]:
        """Dagster's list of the runs that hold each tag of the filter."""
        self.lookups += 1
        if "first listing breaks" in self.faults and self.lookups == 1:
            raise OSError("synthetic")
        wanted = {item["key"]: item["value"] for item in asked["tags"]}
        if set(asked) != {"tags"} or not wanted:
            raise AssertionError("the runs are asked for by their tags alone")
        found = [(run_id, run["tags"]) for run_id, run in self.runs.items() if wanted.items() <= run["tags"].items()]
        if "listing gives a foreign run" in self.faults:
            found = [("run1", {**wanted, **dict.fromkeys(wanted, "another run's own value")})]
        if "listing gives two runs" in self.faults:
            found = [("run1", wanted), *found]
        results = [{"runId": run_id, "tags": [{"key": key, "value": value} for key, value in tags.items()]} for run_id, tags in found]
        return 200, json.dumps({"data": {"runsOrError": {"__typename": "Runs", "results": results}}})

    def add(self, parameters: dict[str, Any]) -> str:
        number = len(self.runs) + 1
        config = parameters["runConfigData"]
        if config["resources"]["group"]["config"]["group"] != "ingestion":
            raise AssertionError("the case launches a job of the ingestion group alone")
        tags = {item["key"]: item["value"] for item in parameters["executionMetadata"]["tags"]}
        seconds = config["ops"]["group_probe"]["config"].get("seconds", 0)
        if f"answer of {number} names another run" in self.faults:
            tags = dict.fromkeys(tags, "another run's own value")
        self.runs[f"run{number}"] = {"number": number, "seconds": seconds, "tags": tags, "start": None, "canceled": None, "canceling": False}
        self.advance()
        return f"run{number}"

    def terminate(self, run_id: str) -> dict[str, Any]:
        self.cancels.append(run_id)
        if "cancel breaks" in self.faults or ("first cancel breaks" in self.faults and len(self.cancels) == 1):
            raise OSError("synthetic")
        if "interrupt at the cancel" in self.faults and len(self.cancels) == 1:
            raise KeyboardInterrupt
        if "cancel hangs" in self.faults:
            self.runs[run_id]["canceling"] = True
            return {"__typename": "TerminateRunSuccess", "run": {"runId": run_id}}
        if "cancel refused" in self.faults:
            return {"__typename": "TerminateRunFailure", "message": "synthetic"}
        self.runs[run_id]["canceled"] = self.now
        if "cancel started it" in self.faults:
            self.runs[run_id]["start"] = self.now
        if "cancel ends the holder" in self.faults:
            self.runs["run1"]["canceled"] = self.now
        return {"__typename": "TerminateRunSuccess", "run": {"runId": run_id}}

    def wait_for(self, deadline_seconds: float, probe: Callable[[], Any]) -> Any:
        self.deadlines.append(deadline_seconds)
        limit = self.now + deadline_seconds
        while self.now < limit:
            answer = probe()
            if answer:
                return answer
            self.now += 2
        return None

    def at_zero(self, leave: Any = ()) -> bool:
        busy = any(run["start"] is not None and not self.ended(run) for run in self.runs.values())
        return not busy and "up before" not in self.faults and not (self.runs and "stays up" in self.faults)


@unittest.skipUnless(present("stack_groups"), ABSENT)
class WaitingJob(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")
        self.enterContext(mock.patch.object(self.runner, "ingestion_members", lambda: frozenset(INGESTION)))

    def drive(self, *faults: str) -> SimpleNamespace:
        """The case against a new stand-in with ``faults``: its queue, its verdicts and the workloads that the run's ledger names."""
        queue = Queue(self.runner)
        queue.faults = set(faults)
        groups = self.driven = self.runner.HostGroups.__new__(self.runner.HostGroups)
        groups.record = record_of(self.runner, "stack_groups")
        groups.ledger = inherited_workloads.StartLedger()
        groups.case_steps = SimpleNamespace(journal_failed=False)
        groups.launched, groups.cancels, groups.outstanding = set(), [], {}
        groups.stack = SimpleNamespace(port=3000, target=SimpleNamespace(http=queue.http), wait_for=queue.wait_for)
        groups.at_zero, groups.mark = queue.at_zero, lambda _service: "absent"
        raised: BaseException | None = None
        try:
            self.runner.k3s_waiting_job(groups)
        except (OSError, KeyboardInterrupt) as error:
            raised = error
        sent, steps = list(queue.cancels), FakeSteps()
        self.runner.end_jobs(steps, groups)
        return SimpleNamespace(queue=queue, found=verdicts(groups.record), groups=groups, raised=raised, sent=sent, steps=steps.taken)

    def test_a_job_waits_while_another_one_holds_the_group_and_runs_after_it(self) -> None:
        result = self.drive()
        self.assertEqual({self.runner.STOPPED_BEFORE_THE_WAITING_JOB: True, HOLDS: True, DEADLINE: True, WAITS: True}, result.found)
        holder, late, waiting = result.queue.runs.values()
        self.assertIsNone(late["start"], "the job that was canceled at its deadline never started")
        self.assertGreaterEqual(waiting["start"], result.queue.end(holder))
        self.assertEqual(([], []), (result.groups.unconfirmed(), result.groups.started("ingestion")), "every job stopped what it started")

    def test_the_hold_is_longer_than_the_deadline_and_within_the_bound_of_the_probe_job(self) -> None:
        self.assertLess(2 * self.runner.QUEUE_DEADLINE_SECONDS, self.runner.WAIT_HOLD_SECONDS)
        self.assertLessEqual(self.runner.WAIT_HOLD_SECONDS, 300)
        result = self.drive()
        self.assertIn(self.runner.QUEUE_DEADLINE_SECONDS, result.queue.deadlines)
        late = result.queue.runs["run2"]
        self.assertGreaterEqual(late["canceled"], result.queue.runs["run1"]["start"] + START + self.runner.QUEUE_DEADLINE_SECONDS)

    def test_each_fault_fails_the_check_that_it_belongs_to(self) -> None:
        for faults, failed, launched in (
            (("no slot",), {DEADLINE, WAITS}, 3),
            (("2 left the queue",), {DEADLINE}, 3),
            (("3 left the queue",), {WAITS}, 3),
            (("holder fails",), {WAITS}, 3),
            (("waiting job fails",), {WAITS}, 3),
            (("group was up",), {WAITS}, 3),
            (("stays up",), {WAITS}, 3),
            (("cancel ends the holder",), {DEADLINE, WAITS}, 3),
            (("cancel started it",), {DEADLINE}, 3),
            # Dagster had begun to launch the job when the cancel came: whether a step of it ran is not known.
            (("canceled as it was launched",), {DEADLINE}, 3),
            (("slot freed early",), {WAITS}, 3),
            (("no end of 1",), {WAITS}, 3),
            (("3 never healthy",), {WAITS}, 3),
            # An accepted cancel is no end: the next job is not launched before the canceled one ended.
            (("cancel hangs",), {DEADLINE}, 2),
            # The case ends at its first job that did not do its part: with no accepted cancel the second job starts next, whatever is launched after it.
            (("cancel refused",), {DEADLINE}, 2),
            (("1 never healthy",), {HOLDS}, 1),
        ):
            with self.subTest(faults=faults):
                result = self.drive(*faults)
                self.assertEqual((failed, launched), ({case for case, passed in result.found.items() if not passed}, len(result.queue.runs)))

    def test_a_run_whose_jobs_all_ended_cancels_none_in_its_cleanup(self) -> None:
        result = self.drive()
        self.assertEqual((["run2"], ["run2"], [], {}), (result.sent, result.queue.cancels, result.steps, result.groups.outstanding))
        self.assertTrue(self.runner.cleanup_is_clean(result.groups))

    def test_a_job_that_waits_when_the_case_breaks_off_is_canceled_and_read_as_ended(self) -> None:
        ends = self.runner.JOB_ENDED
        for fault, kind in (("first cancel breaks", OSError), ("interrupt at the cancel", KeyboardInterrupt)):
            with self.subTest(fault=fault):
                result = self.drive(fault)
                self.assertIsInstance(result.raised, kind)
                holder, late = result.queue.runs.values()
                self.assertIsNone(late["start"], "the queued job never started")
                self.assertIsNotNone(holder["canceled"])
                self.assertEqual(["run2", "run2", "run1"], result.queue.cancels, "the queued job is canceled before the one that holds the group")
                self.assertEqual([(ends["holder"], True), (ends["late"], True)], result.steps)
                self.assertEqual({}, result.groups.outstanding)

    def test_a_job_that_no_read_shows_as_ended_is_named_and_the_cleanup_is_not_clean(self) -> None:
        ends = self.runner.JOB_ENDED
        result = self.drive("cancel hangs")
        self.assertEqual([(ends["late"], False)], result.steps)
        self.assertEqual(["run2"], [job.run_id for job in result.groups.outstanding.values()])
        self.assertEqual(["run2"], result.queue.cancels, "a job that is being canceled is not asked again")
        self.assertIn(self.runner.JOB_END_SECONDS, result.queue.deadlines)
        self.assertFalse(self.runner.cleanup_is_clean(result.groups))

    def test_a_cancel_that_always_breaks_stops_the_cleanup_of_no_other_job(self) -> None:
        ends = self.runner.JOB_ENDED
        result = self.drive("cancel breaks")
        self.assertIsInstance(result.raised, OSError)
        self.assertEqual({"run1", "run2"}, set(result.queue.cancels[1:]))
        # Both jobs end by themselves within the wait: what is judged is the end that was read, not the answer of a cancel.
        self.assertEqual([(ends["holder"], True), (ends["late"], True)], result.steps)

    def test_a_job_with_the_mark_of_another_launch_is_never_canceled(self) -> None:
        result = self.drive("answer of 1 names another run")
        self.assertEqual(sorted(INGESTION), result.groups.unconfirmed())
        for faults in ((), ("first read lost",)):
            with self.subTest(faults=faults):
                result = self.drive("answer of 1 names another run", *faults)
                self.assertEqual([], result.queue.cancels)
                self.assertEqual([(self.runner.JOB_ENDED["holder"], False)], result.steps, "the job that this launch may have started is not found")
                self.assertFalse(self.runner.cleanup_is_clean(result.groups))
        with self.subTest("the lookup itself names it"), mock.patch.object(self.runner.HostGroups, "launched_run", lambda _self, _value: "run1"):
            result = self.drive("answer of 1 names another run")
            self.assertEqual(([], [(self.runner.JOB_ENDED["holder"], False)]), (result.queue.cancels, result.steps))

    def test_a_job_whose_launch_gave_no_answer_is_found_by_its_tag_canceled_and_read_as_ended(self) -> None:
        ends = self.runner.JOB_ENDED
        for faults in (("answer of 2 is lost",), ("job 2 is made late",), ("connection breaks at launch 2",), ("answer of 2 is lost", "first listing breaks")):
            with self.subTest(faults=faults):
                result = self.drive(*faults)
                self.assertEqual(faults[0].startswith("connection"), isinstance(result.raised, OSError))
                self.assertFalse(result.found.get(DEADLINE, False))
                holder, late = result.queue.runs.values()
                self.assertIsNone(late["start"], "the job that no answer named never started")
                self.assertEqual(["run2", "run1"], result.queue.cancels, "the queued job is canceled before the one that holds the group")
                self.assertIsNotNone(holder["canceled"])
                self.assertEqual([(ends["holder"], True), (ends["late"], True)], result.steps)
                self.assertTrue(self.runner.cleanup_is_clean(result.groups))

    def test_a_launch_that_stays_unresolved_fails_by_its_role_at_a_deadline_and_no_other_run_is_canceled_for_it(self) -> None:
        ends = self.runner.JOB_ENDED
        for faults in (
            ("launch 1 never arrives",),
            ("answer of 1 is lost", "listing gives a foreign run"),
            ("answer of 1 is lost", "listing gives two runs"),
        ):
            with self.subTest(faults=faults):
                result = self.drive(*faults)
                self.assertEqual(([], [(ends["holder"], False)]), (result.queue.cancels, result.steps))
                self.assertIn(self.runner.LOST_LAUNCH_SECONDS, result.queue.deadlines)
                self.assertGreater(result.queue.lookups, 1)
                self.assertFalse(self.runner.cleanup_is_clean(result.groups))
                self.assertEqual(sorted(INGESTION), result.groups.unconfirmed())

    def test_each_launch_is_noted_with_its_tag_and_role_before_it_is_sent(self) -> None:
        launch, noted = Queue.launch, list[list[tuple[str, str]]]()

        def sent(queue: Queue, parameters: dict[str, Any]) -> tuple[int, str]:
            (tag,) = parameters["executionMetadata"]["tags"]
            noted.append([(job.role, job.run_id) for value, job in self.driven.outstanding.items() if value == tag["value"]])
            return launch(queue, parameters)

        with mock.patch.object(Queue, "launch", sent):
            self.drive()
        self.assertEqual([[("holder", "")], [("late", "")], [("waiting", "")]], noted)

    def test_a_job_whose_first_read_was_lost_is_still_ended_by_the_cleanup(self) -> None:
        result = self.drive("first read lost")
        self.assertEqual(({**result.found, HOLDS: False}, ["run1"]), (result.found, result.queue.cancels))
        self.assertEqual([(self.runner.JOB_ENDED["holder"], True)], result.steps)

    def test_each_job_that_can_be_left_has_a_step_of_its_own_in_the_teardown(self) -> None:
        self.assertEqual({"holder", "late", "waiting", "other"}, set(self.runner.JOB_ENDED))
        self.assertEqual(4, len(set(self.runner.JOB_ENDED.values()) - set(self.runner.UNCONFIRMED_STEPS.values())))

    def test_no_job_is_launched_when_the_group_is_not_shown_at_zero(self) -> None:
        result = self.drive("up before")
        self.assertEqual(({self.runner.STOPPED_BEFORE_THE_WAITING_JOB: False}, {}), (result.found, result.queue.runs))

    def test_only_a_job_that_never_started_owes_nothing_without_its_own_tags(self) -> None:
        for faults, named in (
            ((), []),
            (("cancel started it", "no tags of 2"), sorted(INGESTION)),
            (("canceled as it was launched",), sorted(INGESTION)),
            (("no tags of 3",), sorted(INGESTION)),
            (("cancel refused", "no tags of 2"), sorted(INGESTION)),
        ):
            with self.subTest(faults=faults):
                result = self.drive(*faults)
                self.assertEqual(named, result.groups.unconfirmed())

    def test_the_case_runs_only_when_the_command_names_the_group(self) -> None:
        self.assertIn("k3s_waiting_job", self.runner.HOST_CASES)
        self.assertIn("k3s_waiting_job", self.runner.MANAGING_CASES)

    def test_the_record_holds_no_text_of_the_stand_in(self) -> None:
        result = self.drive()
        written = json.dumps([[item.case, item.expected, item.observed] for item in result.groups.record.observations])
        for run_id in result.queue.runs:
            self.assertNotIn(run_id, written)
        self.assertNotIn(run_minimal.CLEAN, written)
