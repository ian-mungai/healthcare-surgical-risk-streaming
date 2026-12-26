"""The Dagster runner works on a stack that an earlier run used, and it leaves the stack with its schedule stopped and none of its markers.

A deployed stack keeps its schedule state and its run history. A schedule that the run did not start and a marker that it did not make stay as they are
(the hard boundary of the runners). The runner stays untracked, so each test skips when it is not on this machine. The stand-in of
``tests/fast/dagster_state_support.py`` answers for the stack.

Failure modes covered here:

- An earlier run left the schedule running, and the runner stops it, although this run did not start it, or passes the case.
- Schedule runs or sensor runs of an earlier run are counted: a quiet case fails on a correct stack, and a case that waits for a run passes on an old one,
  also for a schedule or a sensor that launches nothing.
- The tracked default of the schedule is running, and stopping it at the start hides that from the case that holds the default.
- Another schedule is listed first, and the runner reads or stops that one.
- The runner goes on to judge or start a schedule that it found running.
- A stale first reply says STOPPED and a later correct one says RUNNING: the precheck fails, and the runner goes on and stops that inherited schedule.
- A well-formed state ID of another schedule is read for the schedule, or answered to the start, and the runner stops that other schedule, or counts its
  STOPPED reading as the stop of its own.
- After the run bound its state ID, one read of the state or of its ticks, or one reply to its stop, names another ID, and the runner goes on: it passes the
  stop on the final STOPPED read of another state, sends the second start, sends a stop on a later read or sends any other request in that case.
- The schedule case or the sensor case raises or is interrupted after it started the schedule or placed a marker, and either one stays.
- The stop or the marker's removal fails at the end, and the record passes or says that nothing is wrong.
- A marker that an earlier run left, or any other file that this run did not make, is removed, or the sensor case passes with it in the inbox.
- A read of the runs fails and counts as "no runs", or a read of the target's clock fails and every earlier run counts.
- A sensor that launches without a marker, or a second run for the same marker, passes.
"""

from __future__ import annotations

import contextlib
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from tests.fast import run_minimal, run_registry
from tests.fast.dagster_state_support import OTHER_SCHEDULE, SCHEDULE, START, Dagster, RunnerCase, case_of
from tests.fast.runner_import import ABSENT, present

EARLIER_MARKER = "probe_0badc0de.marker"


class StaleStoppedFirst(Dagster):
    """The first read of the workspace is stale and says STOPPED. Every later read is correct."""

    reads = 0

    def answer(self, query: str) -> dict[str, Any]:
        reply = super().answer(query)
        if "workspaceOrError" in query:
            self.reads += 1
            if self.reads == 1:
                schedule_state(reply)["status"] = "STOPPED"
        return reply


def schedule_state(reply: dict[str, Any]) -> dict[str, Any]:
    """The runner's schedule's state in a workspace reply, to change it in place."""
    repository = reply["workspaceOrError"]["locationEntries"][0]["locationOrLoadError"]["repositories"][0]
    state: dict[str, Any] = next(item for item in repository["schedules"] if item["name"] == SCHEDULE)["scheduleState"]
    return state


class OtherIdFromTheStart(Dagster):
    """Every read of the schedule's state gives the other schedule's state ID."""

    def answer(self, query: str) -> dict[str, Any]:
        reply = super().answer(query)
        if "workspaceOrError" in query and self.swapped():
            schedule_state(reply)["id"] = f"id-of-{OTHER_SCHEDULE}"
        return reply

    def swapped(self) -> bool:
        return True


class OtherIdOnceStarted(OtherIdFromTheStart):
    def swapped(self) -> bool:
        return bool(self.starts)


class OtherIdInTheStartReply(Dagster):
    """The reply to the start names another state than the one read before it."""

    def answer(self, query: str) -> dict[str, Any]:
        reply = super().answer(query)
        if "startSchedule" in query:
            reply["startSchedule"]["scheduleState"]["id"] = f"id-of-{OTHER_SCHEDULE}"
        return reply


class OtherStoppedAfterTheStart(Dagster):
    """After the start, the schedule's name is answered with the STOPPED state of another schedule."""

    def answer(self, query: str) -> dict[str, Any]:
        reply = super().answer(query)
        if "workspaceOrError" in query and self.starts:
            schedule_state(reply).update(id="id-of-another-state", status="STOPPED")
        return reply


ANOTHER_ID = "id-of-another-state"
ONE_STATE = "schedule bound to one state ID"


class OneOtherId(Dagster):
    """One reply, the first that ``name_another`` changes, names another state ID. Every later request is noted."""

    later: list[str] | None = None
    another: Any = ANOTHER_ID
    # How the reply that names the other ID arrives: whole, with an error entry beside its data (a partial reply), or with a status other than 200.
    shape = "whole"

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        waiting = self.later is None
        status, text = super().http(port, path, body, timeout)
        if waiting and self.later is not None:
            if self.shape == "partial":
                text = json.dumps({**json.loads(text), "errors": [{"message": "a field could not be resolved"}]})
            elif self.shape == "status":
                status = 500
        return status, text

    def answer(self, query: str) -> dict[str, Any]:
        if self.later is not None:
            self.later.append(query)
        reply = super().answer(query)
        if self.later is None and self.name_another(query, reply):
            self.later = []
        return reply

    def name_another(self, query: str, reply: dict[str, Any]) -> bool:
        raise NotImplementedError


class InTheFinalRead(OneOtherId):
    """The read of the state after the stopped window, the second read after the stop, says STOPPED with another state's ID."""

    reads_after_the_stop = 0

    def name_another(self, query: str, reply: dict[str, Any]) -> bool:
        if "workspaceOrError" not in query or not self.stop_requests:
            return False
        self.reads_after_the_stop += 1
        if self.reads_after_the_stop < 2:
            return False
        schedule_state(reply)["id"] = self.another
        return True


class InTheStopReply(OneOtherId):
    def name_another(self, query: str, reply: dict[str, Any]) -> bool:
        if "stopRunningSchedule" not in query:
            return False
        reply["stopRunningSchedule"]["scheduleState"]["id"] = self.another
        return True


class InTheTicks(OneOtherId):
    def name_another(self, query: str, reply: dict[str, Any]) -> bool:
        if not self.starts or "scheduleOrError" not in query or "ticks(" not in query:
            return False
        reply["scheduleOrError"]["scheduleState"]["id"] = self.another
        return True


class InTheStartReply(OneOtherId):
    def name_another(self, query: str, reply: dict[str, Any]) -> bool:
        if "startSchedule" not in query:
            return False
        reply["startSchedule"]["scheduleState"]["id"] = self.another
        return True


class InOneReadOfTheStopPoll(OneOtherId):
    """The first read of the workspace after the start names another ID; every later one would name the bound one again."""

    def name_another(self, query: str, reply: dict[str, Any]) -> bool:
        if not self.starts or "workspaceOrError" not in query:
            return False
        schedule_state(reply)["id"] = self.another
        return True


class InTheTeardownTicks(OneOtherId):
    """The first read of the schedule's ticks after its second stop, which the teardown makes, names another state ID."""

    def name_another(self, query: str, reply: dict[str, Any]) -> bool:
        if self.stop_requests < 2 or self.status[SCHEDULE] != "STOPPED" or "scheduleOrError" not in query or "ticks(" not in query:
            return False
        reply["scheduleOrError"]["scheduleState"]["id"] = self.another
        return True


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class OneStateID(RunnerCase):
    def test_the_first_reply_that_names_another_state_id_fails_the_case_before_any_further_request(self) -> None:
        # The starts and stops that were sent up to the reply that names another ID.
        cases: tuple[tuple[type[OneOtherId], int, int], ...] = (
            (InTheFinalRead, 1, 1),
            (InTheStopReply, 1, 1),
            (InTheTicks, 1, 0),
            (InOneReadOfTheStopPoll, 1, 0),
        )
        for world, starts, stops in cases:
            with self.subTest(world=world.__name__):
                stack, dagster = self.stack(world)
                self.runner.schedule(stack)
                self.assertEqual((starts, stops), (dagster.starts, dagster.stop_requests), "a start or a stop followed the other ID")
                self.assertEqual([], dagster.later, "a request followed the other ID")
                self.assertIn(ONE_STATE, self.failed(stack))
                passed = {observation.case for observation in stack.record.observations if observation.passed}
                self.assertEqual(set(), passed & {"schedule started again", "schedule left stopped"})

    def test_any_present_state_id_that_is_not_the_bound_one_fails_the_case_before_any_further_request(self) -> None:
        cases: tuple[tuple[type[OneOtherId], int, int], ...] = (
            (InTheFinalRead, 1, 1),
            (InTheStopReply, 1, 1),
            (InTheTicks, 1, 0),
            (InOneReadOfTheStopPoll, 1, 0),
        )
        # IDs that the stop's request cannot carry as they are (a space, a quote, a backslash, a length over 512), and one that is no text. An empty ID or none
        # names no state: the stops are always sent with the bound ID.
        malformed: tuple[Any, ...] = ("another state", 'id"of', "id\\of", "x" * 600, 7)
        for world, starts, stops in cases:
            for named in malformed:
                with self.subTest(world=world.__name__, named=type(named).__name__, size=len(str(named))):
                    stack, dagster = self.stack(type("Malformed", (world,), {"another": named}))
                    self.runner.schedule(stack)
                    self.assertEqual((starts, stops), (dagster.starts, dagster.stop_requests), "a start or a stop followed the other ID")
                    self.assertEqual([], dagster.later, "a request followed the other ID")
                    self.assertIn(ONE_STATE, self.failed(stack))

    def test_a_reply_that_is_discarded_still_has_its_state_id_held_to_the_bound_one(self) -> None:
        # The starts and stops that were sent up to the reply that names another ID.
        cases: tuple[tuple[type[OneOtherId], int, int], ...] = (
            (InTheFinalRead, 1, 1),
            (InTheStopReply, 1, 1),
            (InTheStartReply, 1, 0),
            (InTheTicks, 1, 0),
            (InOneReadOfTheStopPoll, 1, 0),
        )
        for world, starts, stops in cases:
            for shape in ("partial", "status"):
                for named in (ANOTHER_ID, "another state"):
                    with self.subTest(world=world.__name__, shape=shape, named=named):
                        stack, dagster = self.stack(type("Discarded", (world,), {"shape": shape, "another": named}))
                        self.runner.schedule(stack)
                        self.assertEqual((starts, stops), (dagster.starts, dagster.stop_requests), "a start or a stop followed the other ID")
                        self.assertEqual([], dagster.later, "a request followed the other ID")
                        self.assertIn(ONE_STATE, self.failed(stack))

    def test_a_partial_reply_stays_no_proof_of_a_state(self) -> None:
        class PartialStopPoll(OneOtherId):
            """A poll after the start is partial and names the bound ID: it is no proof, so no stop is sent for it, and the next whole poll is."""

            shape = "partial"

            def name_another(self, query: str, reply: dict[str, Any]) -> bool:
                if not self.starts or "workspaceOrError" not in query:
                    return False
                schedule_state(reply)["status"] = "STOPPED"
                return True

        stack, dagster = self.stack(PartialStopPoll)
        self.runner.schedule(stack)
        self.assertEqual("STOPPED", dagster.status[SCHEDULE])
        self.assertFalse(self.failed(stack), "a case failed on a partial reply that names the bound ID")

    def test_every_reader_of_a_graphql_reply_holds_each_state_id_in_it_to_the_bound_one_also_in_a_partial_reply(self) -> None:
        class ExtraStateInEveryReply(Dagster):
            """Every reply holds one more state beside its own data, with ``named`` as its ID, and an error entry as a partial reply does."""

            named: Any = "another state"

            def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
                status, text = super().http(port, path, body, timeout)
                reply = json.loads(text)
                reply["data"]["extra"] = {"scheduleState": {"id": self.named}}
                reply["errors"] = [{"message": "a field could not be resolved"}]
                return status, json.dumps(reply)

        readers: dict[str, Any] = {
            "the location": lambda stack: stack.location(),
            "the schedule entry": lambda stack: stack.schedule_read()[0],
            "the bound state": lambda stack: stack.bound_state(),
            "the ticks of the schedule": lambda stack: stack.schedule_ticks(),
            "the ticks of the sensor": lambda stack: stack.sensor_ticks(),
            "a listing of runs": lambda stack: stack.runs(),
            "a listing of runs with a tag": lambda stack: stack.read_runs(("a", "b")),
            "a listing of the tags of runs": lambda stack: stack.tagged_runs("a", "b"),
            "the events of a run": lambda stack: stack.step_errors("run-0"),
        }
        for name, read in readers.items():
            with self.subTest(reader=name):
                stack, _ = self.stack(ExtraStateInEveryReply)
                stack.bound_id = f"id-of-{SCHEDULE}"
                with self.assertRaises(self.runner.OtherScheduleState):
                    read(stack)
            with self.subTest(reader=name, named="the bound ID"):
                stack, _ = self.stack(type("Bound", (ExtraStateInEveryReply,), {"named": f"id-of-{SCHEDULE}"}))
                stack.bound_id = f"id-of-{SCHEDULE}"
                with contextlib.suppress(self.runner.UnreadListing):
                    self.assertIn(read(stack), ({}, None, [], set()))

    def test_after_another_id_the_teardown_reads_the_schedule_no_more_and_tags_none_of_its_runs(self) -> None:
        for named in (ANOTHER_ID, "another state"):
            with self.subTest(named=named):
                self.teardown_after_another_id(named)

    def test_another_id_that_the_teardown_itself_reads_leaves_the_history_of_the_schedule_unread(self) -> None:
        for named in (ANOTHER_ID, "another state"):
            with self.subTest(named=named):
                dagster = type("Another", (InTheTeardownTicks,), {"another": named})(self.clock)
                result, [saved] = self.main_run(dagster, "host", "schedule")
                self.assertIsNotNone(dagster.later, "the other ID was never read")
                self.assertEqual(1, result)
                history = [query for query in dagster.later or [] if "runsOrError" in query and f'value: "{SCHEDULE}"' in query]
                self.assertEqual([], history, "the run history of the schedule was read after the other ID")
                self.assertEqual([], [run["runId"] for run in dagster.history if "surgical-risk/probe-run-token" in run["tags"]])
                self.assertFalse(case_of([saved], "the probe runs are in Dagster's history under the run's token")["passed"])

    def teardown_after_another_id(self, named: str) -> None:
        dagster = type("Another", (InTheTicks,), {"another": named})(self.clock)
        result, [saved] = self.main_run(dagster, "host", "schedule")
        self.assertEqual(1, result)
        of_the_schedule = [query for query in dagster.later or [] if any(word in query for word in ("scheduleOrError", "workspaceOrError", "Schedule("))]
        self.assertEqual([], of_the_schedule, "the schedule was read or changed after the other ID")
        history_of_the_schedule = [query for query in dagster.later or [] if "runsOrError" in query and f'value: "{SCHEDULE}"' in query]
        self.assertEqual([], history_of_the_schedule, "the run history of the schedule was read after the other ID")
        self.assertEqual([], [run["runId"] for run in dagster.history if "surgical-risk/probe-run-token" in run["tags"]])
        self.assertFalse(case_of([saved], "the probe runs are in Dagster's history under the run's token")["passed"])

    def test_a_stop_reply_or_a_final_read_with_no_state_id_confirms_nothing(self) -> None:
        class NoIdInTheStopReply(Dagster):
            def answer(self, query: str) -> dict[str, Any]:
                reply = super().answer(query)
                if "stopRunningSchedule" in query:
                    del reply["stopRunningSchedule"]["scheduleState"]["id"]
                return reply

        class NoIdInTheTicks(Dagster):
            def answer(self, query: str) -> dict[str, Any]:
                reply = super().answer(query)
                if "scheduleOrError" in query and "ticks(" in query and self.starts:
                    del reply["scheduleOrError"]["scheduleState"]["id"]
                return reply

        stack, dagster = self.stack(NoIdInTheStopReply)
        self.runner.schedule(stack)
        self.assertEqual((1, False), (dagster.starts, self.passed(stack, "schedule stopped")))
        stack, dagster = self.stack(NoIdInTheTicks)
        with self.assertRaises(self.runner.UnreadListing):
            self.runner.schedule(stack)
        self.assertEqual("STOPPED", dagster.status[SCHEDULE], "the schedule that the run started is left running")


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class DagsterRunnerState(RunnerCase):
    def test_a_fresh_stack_passes_and_is_left_clean(self) -> None:
        stack, dagster = self.stack()
        self.runner.schedule(stack)
        self.runner.sensor(stack)
        self.assertEqual([], self.failed(stack))
        self.assert_left_clean(dagster)
        self.assertEqual("RUNNING", dagster.status[OTHER_SCHEDULE], "the runner stopped a schedule that it did not start")

    def test_the_runner_reads_and_stops_its_schedule_when_another_one_is_listed_first(self) -> None:
        stack, dagster = self.stack(listed=(OTHER_SCHEDULE, SCHEDULE))
        self.runner.schedule(stack)
        self.assertEqual([], self.failed(stack))
        self.assertEqual("RUNNING", dagster.status[OTHER_SCHEDULE], "the runner stopped a schedule that it did not start")
        self.assert_left_clean(dagster)

    def test_a_schedule_found_running_fails_and_is_left_as_found_with_no_stop_sent(self) -> None:
        stack, dagster = self.stack(status="RUNNING", old_schedule_runs=222, old_sensor_runs=1)
        self.runner.schedule(stack)
        self.assertEqual(["schedule stopped at the start"], self.failed(stack))
        self.assertEqual(1, len(stack.record.observations))
        self.assertTrue(self.flags(stack, "schedule stopped at the start")["found RUNNING"])
        self.assertEqual((0, 0, "RUNNING"), (dagster.stop_requests, dagster.starts, dagster.status[SCHEDULE]))
        self.assertLess(self.clock.now - START, 120)
        stack.record = self.record()
        self.runner.sensor(stack)
        self.assertEqual([], self.failed(stack))

    def test_a_stale_stopped_reply_before_a_running_one_starts_nothing_and_stops_nothing(self) -> None:
        stack, dagster = self.stack(StaleStoppedFirst, status="RUNNING")
        self.runner.schedule(stack)
        self.assertEqual((0, 0, "RUNNING"), (dagster.starts, dagster.stop_requests, dagster.status[SCHEDULE]))
        self.assertFalse(self.passed(stack, "schedule starts stopped"))
        self.assertEqual([], [item.case for item in stack.record.observations if item.case in ("schedule fires", "schedule left stopped")])

    def test_another_schedules_state_id_before_the_start_starts_nothing(self) -> None:
        stack, dagster = self.stack(OtherIdFromTheStart)
        self.runner.schedule(stack)
        self.assertEqual((0, 0, "RUNNING"), (dagster.starts, dagster.stop_requests, dagster.status[OTHER_SCHEDULE]))
        self.assertFalse(self.passed(stack, "schedule stopped at the start"), "the gate took a STOPPED read of a state that is not the schedule's own")

    def test_another_schedules_state_id_after_the_start_stops_neither_schedule(self) -> None:
        for world in (OtherIdOnceStarted, OtherIdInTheStartReply):
            with self.subTest(world=world.__name__):
                stack, dagster = self.stack(world)
                self.runner.schedule(stack)
                self.assertEqual((0, "RUNNING"), (dagster.stop_requests, dagster.status[OTHER_SCHEDULE]), "another schedule was stopped")
                self.assertFalse(self.passed(stack, "schedule left stopped"))

    def test_a_stopped_reading_of_another_state_confirms_no_stop_of_the_runs_schedule(self) -> None:
        stack, dagster = self.stack(OtherStoppedAfterTheStart, stops_that_work=0)
        self.runner.schedule(stack)
        self.assertFalse(self.passed(stack, ONE_STATE))
        self.assertFalse(self.passed(stack, "schedule left stopped"))
        self.assertEqual("RUNNING", dagster.status[SCHEDULE])

    def test_two_runs_in_a_row_on_one_stack_both_pass(self) -> None:
        stack, dagster = self.stack()
        for token in (stack.registry.run, "0a1b2c3e"):
            if token != stack.registry.run:
                folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="dagster_registry_")))
                stack.registry = run_registry.Registry(folder, token)
            stack.record = self.record()
            self.runner.schedule(stack)
            self.runner.sensor(stack)
            self.assertEqual([], self.failed(stack))
            self.assert_left_clean(dagster)

    def test_old_runs_do_not_satisfy_a_schedule_that_launches_nothing(self) -> None:
        stack, dagster = self.stack(old_schedule_runs=222, schedule_fires=False)
        self.runner.schedule(stack)
        self.assertFalse(self.passed(stack, "schedule fires"))
        self.assertFalse(self.passed(stack, "schedule started again"))
        self.assert_left_clean(dagster)

    def test_an_old_run_does_not_satisfy_a_sensor_that_launches_nothing(self) -> None:
        stack, dagster = self.stack(old_sensor_runs=1, sensor_fires=False)
        self.runner.sensor(stack)
        self.assertFalse(self.passed(stack, "sensor on its condition"))
        self.assertFalse(self.passed(stack, "sensor on the same marker file"))
        self.assert_left_clean(dagster)

    def test_a_running_default_fails_the_case_that_holds_the_default(self) -> None:
        stack, dagster = self.stack(default="RUNNING")
        self.runner.schedule(stack)
        self.assertFalse(self.passed(stack, "schedule starts stopped"))
        self.assertFalse(self.flags(stack, "schedule starts stopped")["declared STOPPED by default"])
        self.assert_left_clean(dagster)

    def test_the_schedule_is_stopped_when_the_case_raises_or_is_interrupted_after_the_start(self) -> None:
        for error in (RuntimeError, KeyboardInterrupt):
            with self.subTest(error=error.__name__):
                stack, dagster = self.stack(raise_after="start", error=error)
                with self.assertRaises(error):
                    self.runner.schedule(stack)
                self.assertEqual(1, dagster.starts)
                self.assertTrue(self.passed(stack, "schedule left stopped"))
                self.assert_left_clean(dagster)

    def test_the_marker_is_removed_when_the_case_raises_or_is_interrupted_after_the_touch(self) -> None:
        for error in (RuntimeError, KeyboardInterrupt):
            with self.subTest(error=error.__name__):
                stack, dagster = self.stack(raise_after="touch", error=error)
                with self.assertRaises(error):
                    self.runner.sensor(stack)
                self.assertTrue(self.passed(stack, "sensor marker removed"))
                self.assert_left_clean(dagster)

    def test_a_stop_that_fails_at_the_end_fails_the_record_within_its_deadline(self) -> None:
        stack, dagster = self.stack(stops_that_work=1)
        self.runner.schedule(stack)
        self.assertEqual(["schedule left stopped"], self.failed(stack))
        self.assertEqual("RUNNING", dagster.status[SCHEDULE])
        self.assertLess(self.clock.now - START, 900)

    def test_a_removal_that_fails_at_the_end_fails_the_record(self) -> None:
        stack, _ = self.stack(removal_works=False)
        self.runner.sensor(stack)
        # The repeat case cannot close its window either.
        self.assertEqual(["sensor on the same marker file", "sensor marker removed"], self.failed(stack))

    def test_a_marker_that_an_earlier_run_left_stays_and_fails_the_case(self) -> None:
        stack, dagster = self.stack(owned=(EARLIER_MARKER,), old_sensor_runs=1)
        self.runner.sensor(stack)
        self.assertEqual(["sensor marker left by an earlier run"], self.failed(stack))
        self.assertEqual([EARLIER_MARKER], list(dagster.inbox))
        self.assertEqual([], stack.registry.entries())

    def test_a_file_that_the_runner_did_not_make_stays_and_fails_the_quiet_case(self) -> None:
        stack, dagster = self.stack(inbox=("operator.marker",))
        self.runner.sensor(stack)
        self.assertIn("operator.marker", dagster.inbox)
        self.assertFalse(self.passed(stack, "sensor without its condition"))

    def test_a_sensor_that_launches_without_a_marker_fails(self) -> None:
        stack, _ = self.stack(sensor_fires_without_marker=True, old_sensor_runs=1)
        self.runner.sensor(stack)
        self.assertFalse(self.passed(stack, "sensor without its condition"))

    def test_a_second_run_for_the_same_marker_fails(self) -> None:
        stack, _ = self.stack(sensor_repeats=True, old_sensor_runs=1)
        self.runner.sensor(stack)
        self.assertFalse(self.passed(stack, "sensor on the same marker file"))

    def test_a_failed_read_of_the_runs_is_not_no_runs(self) -> None:
        stack, dagster = self.stack(runs_readable=False)
        self.runner.schedule(stack)
        self.assertFalse(self.passed(stack, "schedule starts stopped"))
        self.assertEqual(0, dagster.starts)
        self.runner.sensor(stack)
        self.assertFalse(self.passed(stack, "sensor marker name unused"))
        self.assert_left_clean(dagster)

    def test_an_unread_clock_stops_the_case_before_it_starts_anything(self) -> None:
        for name in ("schedule", "sensor"):
            with self.subTest(case=name):
                stack, dagster = self.stack(clock_readable=False)
                with self.assertRaisesRegex(RuntimeError, "clock"):
                    getattr(self.runner, name)(stack)
                self.assertEqual(0, dagster.starts)
                self.assert_left_clean(dagster)

    def restores(self, record: dict[str, Any]) -> dict[str, bool]:
        names = ("schedule left stopped", "sensor marker removed")
        return {item["case"]: item["passed"] for item in record["observations"] if item["case"] in names}

    def test_the_host_record_says_what_the_cleanup_did(self) -> None:
        record, dagster, result = self.host_run(old_schedule_runs=5)
        self.assertEqual((0, "pass", run_minimal.CLEAN), (result, record["outcome"], record["cleanup"]))
        self.assertEqual({"schedule left stopped": True, "sensor marker removed": True}, self.restores(record))
        self.assert_left_clean(dagster)

    def test_the_host_record_of_a_run_that_stopped_early_still_says_what_the_cleanup_did(self) -> None:
        record, dagster, result = self.host_run(raise_after="start")
        self.assertEqual((1, "fail"), (result, record["outcome"]))
        self.assertEqual({"schedule left stopped": True}, self.restores(record))
        self.assertFalse(case_of([record], run_minimal.STEPS_CASE)["passed"])
        self.assert_left_clean(dagster)

    def test_the_host_record_of_a_failed_cleanup_says_that_it_failed(self) -> None:
        record, _, result = self.host_run(stops_that_work=1)
        self.assertEqual((1, "fail"), (result, record["outcome"]))
        self.assertEqual({"schedule left stopped": False, "sensor marker removed": True}, self.restores(record))


if __name__ == "__main__":
    unittest.main()
