"""The Dagster runner passes a schedule or sensor case only on evidence that its own action produced, within its deadlines, and it survives an interrupt.

The runner stays untracked, so each test skips when it is not on this machine. The stand-in of ``tests/fast/dagster_state_support.py`` answers for the stack.

Failure modes covered here:

- Dagster refuses a start and the cases that wait for a run pass.
- A run from earlier in the second of the cutoff, a run that no tick launched or a run that only an earlier tick names passes a start. A run that is created
  exactly at the cutoff is left out of a case that wants none.
- The schedule is enabled again inside the stopped window and the case passes on the reply to the stop.
- The sensor cases pass on evaluations from before the case, on a marker name that a run already carries, on a run that no new tick launched, with a second
  run that lacks the marker's tag, after the file vanished, or with no evaluation or a failed one after the first run.
- A SIGINT during a clean-up, or a second one, leaves the schedule running or the marker in place, or saves a record that does not say that the stack's
  state is unverified.
- A stop or a removal is confirmed after its deadline and counts, or a call that it makes can outlast the time that is left.
- A listing of runs or ticks that fails in a poll counts as an empty one.
- A schedule that the run found running, which it did not start, is stopped, or the case passes. Local mode runs the fresh deploy gate.
- The cutoff comes from the clock of the computer that runs the commands, which is not the clock that stamps the runs.
- A tick that names a run is dropped, shortened or changed in a later listing, and the verdict forgets its claim: a run that two probes claim is then tagged
  for one of them.
"""

from __future__ import annotations

import json
import shutil
import signal
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.fast import host_target, run_minimal, run_registry
from tests.fast.dagster_state_support import (
    MARKER,
    RUN,
    SCHEDULE,
    SCHEDULE_TAG,
    SENSOR,
    SENSOR_TAG,
    START,
    STATE_UNVERIFIED,
    UNVERIFIED,
    Clock,
    Dagster,
    RunnerCase,
    TagWritesNoted,
    case_of,
    flags_of,
    launches_bytes,
)
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import ABSENT, present
from tests.slow.test_runner_dagster_safety import serve


class RefusedStart(Dagster):
    """The reply to a start is an error, while the schedule runs and fires as if it had started."""

    def answer(self, query: str) -> dict[str, Any]:
        reply = super().answer(query)
        return {"startSchedule": {"__typename": "PythonError"}} if "startSchedule" in query else reply


class EarlierInTheSecond(Dagster):
    """At each reading of either clock, a schedule run exists that was created earlier in the same second."""

    def __init__(self, clock: Clock, **settings: Any) -> None:
        super().__init__(clock, schedule_fires=False, **settings)

    def plant(self) -> None:
        self.add({SCHEDULE_TAG: SCHEDULE}, int(self.clock.now) + 0.25)

    def computer_time(self) -> str:
        self.plant()
        return super().computer_time()

    def engine_time(self) -> str:
        self.plant()
        return super().engine_time()


class RunWithoutATick(Dagster):
    """The schedule fires nothing, and a new run with its tag appears after each start: no tick names it, or only a tick from before the start."""

    named_by_an_old_tick = False

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock, schedule_fires=False)
        self.planted = 0
        self.add_tick(self.schedule_ticks, "SUCCESS", START - 600)

    def tick(self) -> None:
        super().tick()
        if self.status[SCHEDULE] == "RUNNING" and self.planted < self.starts:
            self.planted = self.starts
            run_id = self.add({SCHEDULE_TAG: SCHEDULE}, self.clock.now)
            if self.named_by_an_old_tick:
                self.schedule_ticks[-1]["runIds"].append(run_id)


class RunNamedByAnOldTick(RunWithoutATick):
    named_by_an_old_tick = True


class EnabledAgain(Dagster):
    """Something starts the schedule again, once, at the end of the window in which the case holds it stopped."""

    again_at: float | None = None
    done = False

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock)

    def answer(self, query: str) -> dict[str, Any]:
        if "stopRunningSchedule" in query and self.starts == 1 and self.again_at is None:
            self.again_at = self.clock.now + 90
        return super().answer(query)

    def tick(self) -> None:
        super().tick()
        if not self.done and self.again_at is not None and self.clock.now >= self.again_at:
            self.done = True
            self.status[SCHEDULE] = "RUNNING"


class NoEmptyEvaluations(Dagster):
    """The sensor is not evaluated while the inbox is empty, so its newest ticks are the ones from before the case."""

    def evaluate_sensor(self) -> None:
        if self.inbox:
            super().evaluate_sensor()


class RunAtTheCutoff(Dagster):
    """A sensor run is created at the moment that the first reading of a clock gives."""

    planted = False

    def plant(self, reading: str) -> str:
        if not self.planted:
            self.planted = True
            self.add({SENSOR_TAG: SENSOR}, float(reading))
        return reading

    def computer_time(self) -> str:
        return self.plant(super().computer_time())

    def engine_time(self) -> str:
        return self.plant(super().engine_time())


class RunOfTheMarkerWithoutATick(Dagster):
    """The sensor launches nothing, and a run with the marker's tag appears that no tick names."""

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock, sensor_fires=False)

    def tick(self) -> None:
        super().tick()
        for name in self.inbox:
            if not any(run["tags"].get("marker") == name for run in self.history):
                self.add({SENSOR_TAG: SENSOR, "marker": name}, self.clock.now)


class AfterTheFirstRun(Dagster):
    """One thing happens once, as soon as the sensor has launched its run for the marker."""

    done = False

    def evaluate_sensor(self) -> None:
        if self.done:
            self.later()
            return
        super().evaluate_sensor()
        if self.inbox and self.run_keys:
            self.done = True
            self.once()

    def once(self) -> None:
        pass

    def later(self) -> None:
        super().evaluate_sensor()


class SecondRunWithoutTheTag(AfterTheFirstRun):
    def once(self) -> None:
        self.add({SENSOR_TAG: SENSOR}, self.clock.now + 0.1)


class MarkerConsumed(AfterTheFirstRun):
    def once(self) -> None:
        self.inbox.clear()


class NoLaterEvaluation(AfterTheFirstRun):
    def later(self) -> None:
        pass


class FailedLaterEvaluation(AfterTheFirstRun):
    def later(self) -> None:
        self.add_tick(self.sensor_ticks, "FAILURE", self.clock.now)


class LateConfirmation(Dagster):
    """The first read after a stop was asked for takes 61 seconds, and says that the schedule is stopped."""

    late = False

    def answer(self, query: str) -> dict[str, Any]:
        if "workspaceOrError" in query and self.stop_requests and not self.late:
            self.late = True
            self.clock.now += 61
        return super().answer(query)


class StopSeenOnlyAfterItsDeadline(Dagster):
    """The reply to a stop says STOPPED at once, but a read says so only 100 seconds later, after the stop's deadline."""

    stops_at: float | None = None

    def answer(self, query: str) -> dict[str, Any]:
        if "stopRunningSchedule" in query:
            self.stop_requests += 1
            self.stops_at = self.clock.now + 100
            return {"stopRunningSchedule": {"__typename": "ScheduleStateResult", "scheduleState": {"status": "STOPPED"}}}
        return super().answer(query)

    def tick(self) -> None:
        if self.stops_at is not None and self.clock.now >= self.stops_at:
            self.status[SCHEDULE], self.stops_at = "STOPPED", None
        super().tick()


class SlowRemoval(Dagster):
    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if "rm" in args:
            self.clock.now += 61
        return super().run(args, **options)


class OneUnreadListing(Dagster):
    """One listing fails: the first one of ``wanted`` that is asked for once ``armed`` says so."""

    wanted = "runsOrError"
    failed_once = False

    def armed(self) -> bool:
        return bool(self.starts)

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        if not self.failed_once and self.armed() and self.wanted in body:
            self.failed_once = True
            return 503, ""
        return super().http(port, path, body, timeout)


class OneUnreadScheduleTicks(OneUnreadListing):
    wanted = "scheduleOrError"


class OneUnreadSensorRuns(OneUnreadListing):
    def armed(self) -> bool:
        return bool(self.inbox)


class SignalInScheduleCleanup(Dagster):
    """SIGINT arrives while the schedule case's clean-up reads the schedule's state."""

    sent = 0

    def answer(self, query: str) -> dict[str, Any]:
        if "workspaceOrError" in query and self.starts == 2 and not self.sent:
            self.sent += 1
            signal.raise_signal(signal.SIGINT)
        return super().answer(query)


class SignalInSensorCleanup(Dagster):
    """SIGINT arrives while the removal of the marker runs: as with the launcher, the command ends first, and the stop is raised then."""

    sent = 0

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        reply = super().run(args, **options)
        if "rm" in args and not self.sent:
            self.sent += 1
            signal.raise_signal(signal.SIGINT)
        return reply


class SignalInBodyThenCleanup(SignalInScheduleCleanup):
    """A first SIGINT after the start, and a second one while the clean-up that it set off reads the schedule's state."""

    in_body = False

    def answer(self, query: str) -> dict[str, Any]:
        if "runsOrError" in query and self.starts == 1 and not self.in_body:
            self.in_body = True
            signal.raise_signal(signal.SIGINT)
        if "workspaceOrError" in query and self.in_body and not self.sent:
            self.sent += 1
            signal.raise_signal(signal.SIGINT)
        return Dagster.answer(self, query)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class ScheduleEvidence(RunnerCase):
    def run_schedule(self, world: type[Dagster]) -> tuple[Any, Dagster]:
        stack, dagster = self.stack(world)
        self.runner.schedule(stack)
        return stack, dagster

    def test_a_refused_start_fails_both_cases_that_wait_for_a_run(self) -> None:
        stack, dagster = self.run_schedule(RefusedStart)
        self.assertFalse(self.passed(stack, "schedule fires"))
        self.assertFalse(self.passed(stack, "schedule started again"))
        self.assertFalse(self.flags(stack, "schedule fires")["Dagster's reply says that it started"])
        self.assert_left_clean(dagster)

    def test_a_run_from_earlier_in_the_second_of_the_cutoff_passes_no_start(self) -> None:
        stack, _ = self.run_schedule(EarlierInTheSecond)
        self.assertFalse(self.passed(stack, "schedule fires"))
        self.assertFalse(self.passed(stack, "schedule started again"))
        self.assertTrue(self.passed(stack, "schedule starts stopped"), "a run from before the cutoff was counted")

    def test_a_new_run_that_no_new_tick_launched_passes_no_start(self) -> None:
        for world in (RunWithoutATick, RunNamedByAnOldTick):
            with self.subTest(world=world.__name__):
                stack, _ = self.run_schedule(world)
                self.assertFalse(self.passed(stack, "schedule fires"))
                self.assertFalse(self.passed(stack, "schedule started again"))

    def test_a_schedule_enabled_again_inside_the_stopped_window_fails_that_case(self) -> None:
        stack, dagster = self.run_schedule(EnabledAgain)
        self.assertFalse(self.passed(stack, "schedule stopped"))
        # The start's one stop was sent: the clean-up only reads, and fails visibly while the schedule runs.
        self.assertFalse(self.passed(stack, "schedule left stopped"))
        self.assertEqual((1, "RUNNING"), (dagster.stop_requests, dagster.status[SCHEDULE]))


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class SensorEvidence(RunnerCase):
    def run_sensor(self, world: type[Dagster], **settings: Any) -> tuple[Any, Dagster]:
        stack, dagster = self.stack(world, **settings)
        self.runner.sensor(stack)
        return stack, dagster

    def assert_case_fails(self, world: type[Dagster], case: str) -> None:
        stack, dagster = self.run_sensor(world)
        self.assertFalse(self.passed(stack, case))
        self.assert_left_clean(dagster)

    def test_evaluations_from_before_the_case_are_no_quiet_evidence(self) -> None:
        self.assert_case_fails(NoEmptyEvaluations, "sensor without its condition")

    def test_a_run_created_exactly_at_the_cutoff_is_counted(self) -> None:
        self.assert_case_fails(RunAtTheCutoff, "sensor without its condition")

    def test_a_marker_name_that_a_run_already_carries_is_not_used(self) -> None:
        stack, dagster = self.stack(old_sensor_runs=1, sensor_fires=False)
        dagster.add({SENSOR_TAG: SENSOR, "marker": MARKER}, START - 900)
        self.runner.sensor(stack)
        self.assertNotIn(("sensor on its condition", True), [(item.case, item.passed) for item in stack.record.observations])
        self.assertEqual(["sensor marker name unused"], self.failed(stack))
        self.assertEqual({}, dagster.inbox)

    def test_a_marker_run_that_no_new_tick_launched_does_not_meet_the_condition(self) -> None:
        self.assert_case_fails(RunOfTheMarkerWithoutATick, "sensor on its condition")

    def test_a_second_run_without_the_marker_tag_fails_the_repeat_case(self) -> None:
        self.assert_case_fails(SecondRunWithoutTheTag, "sensor on the same marker file")

    def test_a_marker_that_vanished_fails_the_repeat_case(self) -> None:
        self.assert_case_fails(MarkerConsumed, "sensor on the same marker file")

    def test_the_repeat_case_needs_evaluations_after_the_first_run_and_none_that_failed(self) -> None:
        for world in (NoLaterEvaluation, FailedLaterEvaluation):
            with self.subTest(world=world.__name__):
                self.assert_case_fails(world, "sensor on the same marker file")


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class Deadlines(RunnerCase):
    def test_a_stop_confirmed_after_its_deadline_does_not_count(self) -> None:
        stack, dagster = self.stack(LateConfirmation, status="RUNNING")
        stack.bound_id = f"id-of-{SCHEDULE}"
        self.assertFalse(stack.stop_schedule()[0])
        self.assertEqual(1, dagster.stop_requests)

    def test_a_stop_that_no_read_confirmed_in_time_passes_no_case_and_starts_nothing_again(self) -> None:
        stack, dagster = self.stack(StopSeenOnlyAfterItsDeadline)
        self.runner.schedule(stack)
        self.assertFalse(self.passed(stack, "schedule stopped"))
        self.assertFalse(self.passed(stack, "schedule started again"))
        self.assertEqual((1, 1), (dagster.starts, dagster.stop_requests))
        self.assert_left_clean(dagster)

    def test_every_call_of_a_stop_gets_no_more_than_the_time_that_is_left(self) -> None:
        stack, dagster = self.stack(status="RUNNING", stops_that_work=0)
        stack.bound_id = f"id-of-{SCHEDULE}"
        self.assertFalse(stack.stop_schedule()[0])
        of_the_stop = dagster.timeouts
        self.assertGreater(len(of_the_stop), 4)
        self.assertTrue(all(value is not None and 0 < value <= 60 for value in of_the_stop), of_the_stop)
        self.assertEqual(sorted(of_the_stop, reverse=True), of_the_stop)
        self.assertLess(of_the_stop[-1], 10)

    def test_the_host_call_gives_the_deadline_to_ssh_and_to_the_request_on_the_host(self) -> None:
        remote = object.__new__(self.runner.Remote)
        remote.machine = host_target.Machine("host", "run")
        remote.keep = lambda reply: None
        done = SimpleNamespace(returncode=0, stdout='200\n{"data": 1}', stderr="")
        with (
            mock.patch.object(host_target, "ssh_arguments", return_value=[]),
            mock.patch.object(self.runner, "run_bytes", launches_bytes(command := mock.Mock(return_value=done))),
        ):
            self.assertEqual((200, '{"data": 1}'), remote.http(3001, "/graphql", "{}", timeout=7.5))
        self.assertEqual(7.5, command.call_args.kwargs["timeout"])
        self.assertTrue(command.call_args.args[1][-1].endswith(" 7.500"), command.call_args.args[1][-1])
        # The helper takes the deadline from its third argument for the connection and for the time left to each read, and the alarm only sets a flag.
        self.assertIn("budget = max(float(sys.argv[3]), 0.001)", self.runner.REMOTE_HTTP)
        self.assertIn("timeout=budget", self.runner.REMOTE_HTTP)
        self.assertIn("self.link.settimeout(left())", self.runner.REMOTE_HTTP)

    def test_the_local_call_gives_the_deadline_to_the_connection(self) -> None:
        local = self.runner.Local(Path("/compose"), Path("/secrets"), "project", gate_record())
        port = serve(self, b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
        with mock.patch.object(self.runner.http.client, "HTTPConnection", wraps=self.runner.http.client.HTTPConnection) as made:
            self.assertEqual((200, "{}"), local.http(port, "/graphql", "{}", timeout=7.5))
        self.assertEqual(7.5, made.call_args.kwargs["timeout"])

    def test_a_removal_confirmed_after_its_deadline_fails_the_record(self) -> None:
        # The case ends right after it made the marker, so the removal of the clean-up is the one that removes it.
        stack, _ = self.stack(SlowRemoval, raise_after="touch")
        with self.assertRaises(RuntimeError):
            self.runner.sensor(stack)
        self.assertEqual(["sensor marker removed"], self.failed(stack))


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class UnreadPolls(RunnerCase):
    def assert_the_case_stops(self, world: type[Dagster], case: str) -> None:
        stack, dagster = self.stack(world)
        with self.assertRaisesRegex(RuntimeError, "could not be read"):
            getattr(self.runner, case)(stack)
        self.assert_left_clean(dagster)

    def test_a_failed_run_listing_in_the_schedule_poll_stops_the_case(self) -> None:
        self.assert_the_case_stops(OneUnreadListing, "schedule")

    def test_a_failed_tick_listing_in_the_schedule_poll_stops_the_case(self) -> None:
        self.assert_the_case_stops(OneUnreadScheduleTicks, "schedule")

    def test_a_failed_run_listing_in_the_sensor_poll_stops_the_case(self) -> None:
        self.assert_the_case_stops(OneUnreadSensorRuns, "sensor")

    def test_the_poll_for_the_end_of_a_run_does_not_take_a_failed_listing_for_no_end(self) -> None:
        stack, _ = self.stack(runs_readable=False)
        with self.assertRaisesRegex(RuntimeError, "could not be read"):
            stack.final_status("run-0")


class AnErrorBesideTheData(Dagster):
    """Every GraphQL reply holds an error beside the data that it would otherwise give."""

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        status, text = super().http(port, path, body, timeout)
        return status, json.dumps({**json.loads(text), "errors": [{"message": "a part of the query failed"}]})


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class RepliesWithAnError(RunnerCase):
    def test_a_reply_that_holds_an_error_beside_its_data_confirms_nothing(self) -> None:
        stack, _ = self.stack(AnErrorBesideTheData, old_schedule_runs=2)
        self.assertEqual((None, None), (stack.read_runs(), stack.location()))
        with self.assertRaises(self.runner.UnreadListing):
            stack.schedule_ticks()


class AnotherFailureThatRepeatsThePlantedLine(Dagster):
    """The planted run fails with another error. Its stack and its logged text hold the line that would raise the planted one."""

    changed = "cause"

    def failure_events(self) -> list[dict[str, Any]]:
        events = super().failure_events()
        line = 'raise RuntimeError("ping was asked to fail")'
        error = events[1]["error"]
        error["causes"] = [{"message": "TypeError: the op got no config\n", "stack": [f'  File "definitions.py", line 41, in ping\n    {line}\n']}]
        if self.changed == "event type":
            error["causes"] = [{"message": "RuntimeError: ping was asked to fail\n", "stack": []}]
            events[1]["__typename"] = "LogMessageEvent"
        elif self.changed == "more on the line":
            error["causes"] = [{"message": "RuntimeError: ping was asked to fail, twice\n", "stack": []}]
        events[0]["message"] = f"RuntimeError: ping was asked to fail ({line})"
        return events


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class ThePlantedFailure(RunnerCase):
    CASE = "job with the planted failure"

    def test_a_step_that_failed_with_the_planted_error_passes(self) -> None:
        stack, _ = self.stack()
        self.runner.planted_failure(stack)
        self.assertEqual([], self.failed(stack))

    def test_another_failure_whose_text_holds_the_planted_words_is_not_the_planted_failure(self) -> None:
        for changed in ("cause", "event type", "more on the line"):
            with self.subTest(changed=changed):
                world = type("Another", (AnotherFailureThatRepeatsThePlantedLine,), {"changed": changed})
                stack, _ = self.stack(world)
                self.runner.planted_failure(stack)
                self.assertEqual([self.CASE], self.failed(stack))


OF_THE_RUN = "surgical-risk/probe-run-token"
OF_THE_PROBE = "surgical-risk/probe-run"
BOUND = f"id-of-{SCHEDULE}"
KEPT = "the probe runs are in Dagster's history under the run's token"


class TagsCannotBeAdded(Dagster):
    def add_run_tags(self, words: list[str]) -> tuple[int, str]:
        return 1, "sqlalchemy: too many connections"


class TheTokenListingFails(Dagster):
    def run_listing(self, query: str) -> dict[str, Any]:
        return {"runsOrError": {"__typename": "PythonError"}} if OF_THE_RUN in query else super().run_listing(query)


class TagsAreNotStored(Dagster):
    def add_run_tags(self, words: list[str]) -> tuple[int, str]:
        return 0, ""


class ARunOfTheScheduleWithNoTick(Dagster):
    """While the run's schedule runs, a run of it appears that no tick names."""

    extra = False

    def tick(self) -> None:
        super().tick()
        if self.starts and not self.extra:
            self.extra = True
            self.add({"dagster/schedule_name": SCHEDULE}, self.clock.now)


class AnotherRunUnderTheToken(Dagster):
    """After the sensor has launched its run, a run that the run did not tag appears under the run's token, with the probe tag ``identity``."""

    identity = "another"
    extra = False

    def evaluate_sensor(self) -> None:
        super().evaluate_sensor()
        if self.run_keys and not self.extra:
            self.extra = True
            self.add({OF_THE_RUN: RUN, OF_THE_PROBE: self.identity}, self.clock.now)


UNRESOLVED_PROBE = "unresolved: a registered object whose creation the run did not confirm"


class TheReadBackIsAnotherReply(Dagster):
    """In the listing of the runs under the token, the entry of the probe ``probe`` is answered as ``change`` makes it."""

    probe = ""
    change = ""

    def run_listing(self, query: str) -> dict[str, Any]:
        reply = super().run_listing(query)
        if OF_THE_RUN not in query:
            return reply
        results = reply["runsOrError"]["results"]
        for entry in [item for item in results if {"key": OF_THE_PROBE, "value": self.probe} in item["tags"]]:
            others = [tag for tag in entry["tags"] if tag["key"] != OF_THE_RUN]
            token = {"key": OF_THE_RUN, "value": RUN}
            another = {"key": OF_THE_RUN, "value": "ffffffff"}
            if self.change == "another token":
                entry["tags"] = [*others, another]
            elif self.change == "no token":
                entry["tags"] = others
            elif self.change == "a second token":
                entry["tags"] = [*others, another, token]
            elif self.change == "a second probe name":
                entry["tags"] = [{"key": OF_THE_PROBE, "value": "another"}, *entry["tags"]]
            elif self.change == "listed twice":
                results.append({**entry, "tags": entry["tags"]})
                break
        return reply


class AMarkerRunWithNoTick(Dagster):
    """After the sensor launched its run, another run carries the tag of the run's marker, and no tick of the sensor names it."""

    extra = ""

    def evaluate_sensor(self) -> None:
        super().evaluate_sensor()
        if self.run_keys and not self.extra:
            self.extra = self.add({"marker": f"probe_{RUN}.marker"}, self.clock.now)


class AFreshSensorTickAlsoNamesTheSchedulesRun(TagWritesNoted):
    """Each new tick of the sensor that names a run names the newest run of the schedule beside it. The run history is as it is: the sensor's own run carries
    the marker and no run of the schedule does."""

    def evaluate_sensor(self) -> None:
        before = len(self.sensor_ticks)
        super().evaluate_sensor()
        other = self.run_of(SCHEDULE_TAG, SCHEDULE)
        if len(self.sensor_ticks) > before and self.sensor_ticks[0]["runIds"] and other:
            self.sensor_ticks[0]["runIds"].append(other)


class AFreshTickAlsoNamesThePlantedRun(TagWritesNoted):
    """Once a direct launch ran, the newest tick of the sensor and a new tick of the schedule name its run as well. ``identity`` is the probe of that launch."""

    identity = "planted-failure"

    def answer(self, query: str) -> dict[str, Any]:
        planted = self.run_of(OF_THE_PROBE, self.identity)
        if planted and "ticks(limit" in query and not any(planted in tick["runIds"] for tick in self.sensor_ticks):
            self.sensor_ticks[0]["runIds"].append(planted)
            self.add_tick(self.schedule_ticks, "SUCCESS", self.clock.now, runs=(planted,))
        return super().answer(query)


class ARunThatTheScheduleAndTheSensorBothName(TagWritesNoted):
    """The run that the sensor launched for the marker is also a run of the schedule, and a new tick of the schedule names it too. Every tag write is noted."""

    def evaluate_sensor(self) -> None:
        before = len(self.history)
        super().evaluate_sensor()
        for run in [item for item in self.history[before:] if "marker" in item["tags"]]:
            run["tags"][SCHEDULE_TAG] = SCHEDULE
            self.add_tick(self.schedule_ticks, "SUCCESS", self.clock.now, runs=(run["runId"],))


class TheSensorTickAgesOut(Dagster):
    """Before the teardown, more evaluations than one listing holds have followed the one that launched the sensor's run."""

    def answer(self, query: str) -> dict[str, Any]:
        if "launchRun" in query:
            for _ in range(60):
                self.add_tick(self.sensor_ticks, "SKIPPED", self.clock.now)
        return super().answer(query)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class ProbeRunsAreKept(RunnerCase):
    def run_probes(self, world: type[Dagster] = Dagster, cases: str = "schedule,sensor,planted_failure") -> tuple[int | str, dict[str, Any], Dagster]:
        dagster = world(self.clock, old_schedule_runs=3, old_sensor_runs=1)
        self.old = {run["runId"] for run in dagster.history}
        result, [saved] = self.main_run(dagster, "host", cases)
        return result, saved, dagster

    def own(self, dagster: Dagster) -> list[dict[str, Any]]:
        return [run for run in dagster.history if run["runId"] not in self.old]

    def failing(self, saved: dict[str, Any]) -> list[str]:
        return [item["case"] for item in saved["observations"] if not item["passed"]]

    def test_every_probe_run_carries_the_runs_token_is_registered_and_is_read_back_as_kept(self) -> None:
        result, saved, dagster = self.run_probes()
        self.assertEqual((0, "pass", run_minimal.CLEAN, []), (result, saved["outcome"], saved["cleanup"], self.failing(saved)))
        own = self.own(dagster)
        self.assertEqual({"planted-control", "planted-failure", "scheduled", "sensor"}, {run["tags"].get(OF_THE_PROBE) for run in own})
        self.assertEqual({RUN}, {run["tags"].get(OF_THE_RUN) for run in own})
        self.assertEqual([], [run["runId"] for run in dagster.history if run["runId"] in self.old and OF_THE_RUN in run["tags"]])
        self.assertTrue(case_of([saved], KEPT)["passed"])

    def test_the_registry_names_each_probe_run_before_its_launch(self) -> None:
        seen: set[tuple[str, bool]] = set()
        original, runner = Dagster.answer, self.runner

        def answer(dagster: Dagster, query: str) -> dict[str, Any]:
            if "launchRun" in query or "startSchedule" in query:
                lines = [line for path in runner.ROOT.glob("runs/*/registry.jsonl") for line in run_registry.read_lines(path)]
                wanted = "scheduled" if "startSchedule" in query else ("planted-failure" if "fail: true" in query else "planted-control")
                seen.add((wanted, f"dagster-probe-run/{RUN}/{wanted}" in {line.get("name") for line in lines}))
            return original(dagster, query)

        with mock.patch.object(Dagster, "answer", answer):
            self.run_probes(cases="schedule,planted_failure")
        self.assertEqual({("scheduled", True), ("planted-control", True), ("planted-failure", True)}, seen)

    def test_a_probe_run_that_cannot_be_tagged_or_read_back_fails_the_run(self) -> None:
        for world in (TagsCannotBeAdded, TagsAreNotStored, TheTokenListingFails, ARunOfTheScheduleWithNoTick):
            with self.subTest(world=world.__name__):
                result, saved, _ = self.run_probes(world, "schedule")
                self.assertEqual((1, "fail"), (result, saved["outcome"]))
                self.assertFalse(case_of([saved], KEPT)["passed"])

    def test_a_run_under_the_token_that_the_run_did_not_tag_fails_the_read_back_and_proves_no_entry(self) -> None:
        for identity in ("another", "sensor"):
            with self.subTest(identity=identity):
                world = type("Another", (AnotherRunUnderTheToken,), {"identity": identity})
                result, saved, _ = self.run_probes(world, "sensor")
                self.assertEqual((1, "fail"), (result, saved["outcome"]))
                self.assertFalse(case_of([saved], KEPT)["passed"])
                self.assertIn(UNRESOLVED_PROBE, self.failing(saved))

    def test_each_probe_run_is_read_back_only_with_its_exact_token_and_probe_name(self) -> None:
        for probe in ("planted-control", "scheduled", "sensor"):
            for change in ("another token", "no token", "a second token", "a second probe name", "listed twice"):
                with self.subTest(probe=probe, change=change):
                    world = type("Another", (TheReadBackIsAnotherReply,), {"probe": probe, "change": change})
                    result, saved, _ = self.run_probes(world)
                    self.assertEqual((1, "fail"), (result, saved["outcome"]))
                    self.assertFalse(case_of([saved], KEPT)["passed"])
                    self.assertIn(UNRESOLVED_PROBE, self.failing(saved))

    def test_a_registered_probe_whose_run_never_came_is_not_read_back_as_kept(self) -> None:
        silent: tuple[tuple[str, str, Dagster], ...] = (
            ("a schedule that launches nothing", "schedule", Dagster(self.clock, schedule_fires=False)),
            ("a sensor that launches nothing", "sensor", Dagster(self.clock, sensor_fires=False)),
        )
        for what, cases, dagster in silent:
            with self.subTest(what):
                self.clock.daemon = dagster
                result, [saved] = self.main_run(dagster, "host", cases)
                self.assertEqual((1, "fail"), (result, saved["outcome"]))
                self.assertFalse(case_of([saved], KEPT)["passed"])
                self.assertIn(UNRESOLVED_PROBE, self.failing(saved))

    def test_a_run_of_the_marker_that_no_sensor_tick_names_is_not_tagged(self) -> None:
        result, saved, dagster = self.run_probes(AMarkerRunWithNoTick, "sensor")
        [extra] = [run for run in dagster.history if run["runId"] == getattr(dagster, "extra", None)]
        self.assertNotIn(OF_THE_RUN, extra["tags"], "a run that no sensor tick names was tagged")
        self.assertEqual((1, "fail"), (result, saved["outcome"]))
        self.assertFalse(case_of([saved], KEPT)["passed"])

    def test_a_run_that_two_probe_identities_both_name_is_tagged_for_neither_and_proves_no_entry(self) -> None:
        result, saved, dagster = self.run_probes(ARunThatTheScheduleAndTheSensorBothName, "schedule,sensor")
        shared = [run for run in self.own(dagster) if "marker" in run["tags"] and SCHEDULE_TAG in run["tags"]]
        self.assertEqual(1, len(shared), "the world did not plant a run that both name")
        self.assertEqual([], getattr(dagster, "tag_writes", None), "a tag was written although two identities name one run")
        self.assertEqual([], [run["runId"] for run in shared if OF_THE_RUN in run["tags"] or OF_THE_PROBE in run["tags"]])
        self.assertEqual((1, "fail"), (result, saved["outcome"]))
        self.assertFalse(case_of([saved], KEPT)["passed"])
        self.assertIn(UNRESOLVED_PROBE, self.failing(saved))

    def test_a_run_that_two_fresh_claims_name_fails_before_any_tag_is_written_also_when_the_history_names_it_once(self) -> None:
        worlds: tuple[tuple[str, type[Dagster], str], ...] = (
            ("a sensor tick that also names the schedule's run", AFreshSensorTickAlsoNamesTheSchedulesRun, "schedule,sensor"),
            ("a sensor tick that also names a launched run", AFreshTickAlsoNamesThePlantedRun, "sensor,planted_failure"),
        )
        for what, world, cases in worlds:
            with self.subTest(what):
                result, saved, dagster = self.run_probes(world, cases)
                self.assertEqual([], getattr(dagster, "tag_writes", None), "a tag was written although two claims name one run")
                self.assertEqual((1, "fail"), (result, saved["outcome"]))
                self.assertFalse(case_of([saved], KEPT)["passed"])
                self.assertIn(UNRESOLVED_PROBE, self.failing(saved))

    def test_a_sensor_tick_that_the_run_saw_still_counts_after_it_left_the_listing(self) -> None:
        result, saved, _ = self.run_probes(TheSensorTickAgesOut, "sensor,planted_failure")
        self.assertEqual((0, "pass", []), (result, saved["outcome"], self.failing(saved)))

    def test_the_shared_cleaner_never_looks_for_a_kept_probe_run_as_for_a_marker(self) -> None:
        asked: list[str] = []
        original = self.runner.Markers.held

        def held(markers: Any, name: str) -> bool | None:
            asked.append(name)
            return None if original(markers, name) is None else bool(original(markers, name))

        with mock.patch.object(self.runner.Markers, "held", held):
            result, _, _ = self.run_probes()
        self.assertEqual(0, result)
        self.assertTrue(asked)
        self.assertEqual([], [name for name in asked if name.startswith("dagster-probe-run/")])

    def test_a_stopped_run_still_tags_the_runs_that_its_schedule_launched(self) -> None:
        class StopAfterAScheduledRun(Dagster):
            stopped = False

            def tick(self) -> None:
                super().tick()
                if self.schedule_ticks and not self.stopped:
                    self.stopped = True
                    signal.raise_signal(signal.SIGTERM)

        result, saved, dagster = self.run_probes(StopAfterAScheduledRun, "schedule")
        self.assertEqual("blocked: interrupted", saved["outcome"])
        self.assertEqual({RUN}, {run["tags"].get(OF_THE_RUN) for run in self.own(dagster)})
        self.assertTrue(case_of([saved], KEPT)["passed"])


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class Interrupts(RunnerCase):
    def assert_interrupted_clean_and_recorded(self, world: type[Dagster], case: str, cleaned: str) -> None:
        dagster = world(self.clock)
        result, saved = self.main_run(dagster, "host", case)
        self.assertEqual(1, result)
        self.assert_left_clean(dagster)
        self.assertEqual([UNVERIFIED], [record["outcome"] for record in saved])
        self.assertTrue(case_of(saved, cleaned)["passed"])
        self.assertFalse(case_of(saved, STATE_UNVERIFIED)["passed"])
        self.assertIs(signal.getsignal(signal.SIGINT), signal.default_int_handler)

    def test_a_signal_during_the_schedule_cleanup_waits_for_it_and_for_the_record(self) -> None:
        self.assert_interrupted_clean_and_recorded(SignalInScheduleCleanup, "schedule", "schedule left stopped")

    def test_a_signal_during_the_marker_cleanup_waits_for_it_and_for_the_record(self) -> None:
        self.assert_interrupted_clean_and_recorded(SignalInSensorCleanup, "sensor", "sensor marker removed")

    def test_a_signal_in_the_case_and_a_second_one_in_its_cleanup_still_leave_it_clean_and_recorded(self) -> None:
        self.assert_interrupted_clean_and_recorded(SignalInBodyThenCleanup, "schedule", "schedule left stopped")


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class FreshDeployGate(RunnerCase):
    def test_a_running_schedule_right_after_a_fresh_deploy_fails_and_is_left_as_found(self) -> None:
        dagster = Dagster(self.clock, status="RUNNING")
        result, saved = self.main_run(dagster, "host-fresh", "schedule")
        self.assertEqual(1, result)
        self.assertEqual((0, 0, "RUNNING"), (dagster.stop_requests, dagster.starts, dagster.status[SCHEDULE]))
        [record] = saved
        self.assertEqual("fail", record["outcome"])
        self.assertFalse(case_of(saved, "schedule stopped at the start")["passed"])
        self.assertTrue(flags_of(saved, "schedule stopped at the start")["found RUNNING"])
        self.assertEqual("on", record["environment"]["fresh deploy gate"])
        self.assertIn("host-fresh", record["rerun"])

    def test_a_stopped_schedule_passes_the_gate_and_a_selection_that_skips_the_gate_is_refused(self) -> None:
        result, saved = self.main_run(Dagster(self.clock), "host-fresh", "schedule")
        self.assertEqual((0, ["pass"]), (result, [record["outcome"] for record in saved]))
        dagster = Dagster(self.clock)
        self.assertEqual((2, []), self.main_run(dagster, "host-fresh", "sensor"))
        self.assertEqual([], dagster.timeouts)

    def test_a_rerun_on_a_used_host_leaves_a_running_schedule_fails_its_case_and_says_that_the_gate_is_off(self) -> None:
        dagster = Dagster(self.clock, status="RUNNING")
        result, saved = self.main_run(dagster, "host", "schedule")
        self.assertEqual((1, "off"), (result, saved[0]["environment"]["fresh deploy gate"]))
        self.assertEqual((0, 0, "RUNNING"), (dagster.stop_requests, dagster.starts, dagster.status[SCHEDULE]))
        self.assertFalse(case_of(saved, "schedule stopped at the start")["passed"])

    def test_the_local_stack_is_always_a_fresh_deploy(self) -> None:
        seen: list[bool] = []
        empty = SimpleNamespace(returncode=0, stdout="", stderr="")
        runs = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="dagster_local_")))
        record = self.record()
        run = run_minimal.MinimalRun(record, runs, token=RUN)
        run.start()
        with (
            mock.patch.object(self.runner, "free_port", return_value=15700),
            mock.patch.object(self.runner, "preflight", return_value=True),
            mock.patch.object(run_minimal, "one_off_images", return_value=True),
            mock.patch.object(self.runner, "image_cases", return_value=True),
            mock.patch.object(self.runner, "first_start", return_value=True),
            mock.patch.object(self.runner, "cases", lambda stack, scratch, local: seen.append(stack.fresh_deploy)),
            mock.patch.object(self.runner, "run_bytes", launches_bytes(lambda *_, **__: empty)),
        ):
            self.runner.run_local(run, frozenset(), [])
        for entry in run.registry.entries("folder"):
            shutil.rmtree(entry.name, ignore_errors=True)
        self.assertEqual([True], seen)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class CutoffClock(RunnerCase):
    def test_the_cutoff_follows_the_clock_that_stamps_the_runs_and_not_the_computers(self) -> None:
        for skew in (3600.0, -3600.0):
            with self.subTest(skew=skew):
                stack, dagster = self.stack(skew=skew, old_schedule_runs=222, old_sensor_runs=1)
                dagster.name = "local Docker"
                self.runner.schedule(stack)
                self.runner.sensor(stack)
                self.assertEqual([], self.failed(stack))
                self.assert_left_clean(dagster)

    def test_a_clock_reading_without_nanoseconds_is_no_reading(self) -> None:
        class WholeSeconds(Dagster):
            def engine_time(self) -> str:
                return f"{int(self.clock.now)}.N"

        stack, dagster = self.stack(WholeSeconds)
        with self.assertRaisesRegex(RuntimeError, "clock"):
            self.runner.sensor(stack)
        self.assert_left_clean(dagster)


class ClaimsOfTwoRuns(TagWritesNoted):
    """A run of the schedule and a run of the marker, both created after the cutoff. The schedule has a tick for the first. When ``twice`` is set it has one for
    the marker's run as well. The sensor has a tick for the marker's run."""

    twice = True

    def __init__(self, *arguments: Any, **settings: Any) -> None:
        super().__init__(*arguments, **settings)
        self.first = self.add({SCHEDULE_TAG: SCHEDULE}, START + 5)
        self.marked = self.add({SENSOR_TAG: SENSOR, "marker": MARKER}, START + 6)
        self.add_tick(self.schedule_ticks, "SUCCESS", START + 5, runs=(self.first,))
        if self.twice:
            self.add_tick(self.schedule_ticks, "SUCCESS", START + 6, runs=(self.marked,))
        self.add_tick(self.sensor_ticks, "SUCCESS", START + 6, runs=(self.marked,))


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class EveryClaimOfARunIsKeptForTheVerdict(RunnerCase):
    def keep(self, world: type[ClaimsOfTwoRuns], later: Callable[[Any], None], *, planted: bool = False) -> tuple[bool, Any]:
        """Read the ticks of the schedule once, let ``later`` change the stand-in, then give the verdict of the probe runs."""
        stack, dagster = self.stack(world)
        stack.bound_id = BOUND
        for identity in (self.runner.SCHEDULED_PROBE, self.runner.SENSED_PROBE):
            stack.register_probe(identity)
        found = self.runner.Before(START, frozenset(), frozenset())
        stack.before_schedule = found
        stack.before_marker = (MARKER, found)
        if planted:
            dagster.add_tick(dagster.schedule_ticks, "SUCCESS", START + 7, runs=(stack.launch(False),))
        stack.schedule_ticks()
        later(dagster)
        return self.runner.keep_probe_runs(stack), dagster

    def assert_refused(self, kept: bool, dagster: Any, why: str) -> None:
        self.assertFalse(kept, why)
        self.assertEqual([], dagster.tag_writes, f"a tag was written: {why}")

    def test_a_claim_that_a_later_listing_drops_still_counts_against_a_second_claim_of_the_run(self) -> None:
        def dropped(dagster: Any) -> None:
            dagster.schedule_ticks[:] = [tick for tick in dagster.schedule_ticks if dagster.marked not in tick["runIds"]]

        kept, dagster = self.keep(ClaimsOfTwoRuns, dropped)
        self.assert_refused(kept, dagster, "the marker's run was claimed by a tick of the schedule that the later listing dropped")

    def test_a_claim_that_a_later_listing_shortens_still_counts(self) -> None:
        def shortened(dagster: Any) -> None:
            for tick in dagster.schedule_ticks:
                tick["runIds"] = [run for run in tick["runIds"] if run != dagster.marked]

        kept, dagster = self.keep(ClaimsOfTwoRuns, shortened)
        self.assert_refused(kept, dagster, "the marker's run was claimed by a tick of the schedule that the later listing shows without it")

    def test_a_claim_of_a_direct_launch_still_counts_against_a_dropped_claim_of_the_schedule(self) -> None:
        def dropped(dagster: Any) -> None:
            dagster.schedule_ticks[:] = [tick for tick in dagster.schedule_ticks if tick["timestamp"] != START + 7]

        kept, dagster = self.keep(type("Once", (ClaimsOfTwoRuns,), {"twice": False}), dropped, planted=True)
        self.assert_refused(kept, dagster, "the planted run was claimed by a tick of the schedule that the later listing dropped")

    def test_a_tick_that_changes_its_time_between_two_listings_fails_the_verdict(self) -> None:
        def moved(dagster: Any) -> None:
            for tick in dagster.schedule_ticks:
                if dagster.first in tick["runIds"]:
                    tick["timestamp"] = START + 9

        kept, dagster = self.keep(type("Once", (ClaimsOfTwoRuns,), {"twice": False}), moved)
        self.assert_refused(kept, dagster, "a tick changed its time between two listings")

    def test_every_claim_that_stays_in_its_listing_and_names_its_own_run_gives_the_verdict(self) -> None:
        kept, dagster = self.keep(type("Once", (ClaimsOfTwoRuns,), {"twice": False}), lambda dagster: None)
        self.assertTrue(kept)
        self.assertEqual(2, len(dagster.tag_writes))


if __name__ == "__main__":
    unittest.main()
