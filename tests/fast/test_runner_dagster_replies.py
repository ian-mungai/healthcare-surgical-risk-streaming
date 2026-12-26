"""The Dagster runner reads every GraphQL reply through one strict layer.

The runner stays untracked, so each test skips when it is not on this machine. The stand-in of ``tests/fast/dagster_state_support.py`` answers for the stack.

Failure modes covered here:

- A schedule entry whose name is null, empty or not text hides the state ID that it names, and the runner reads the entry beside it as the only one.
- A reply repeats a key (``id`` twice in one state, or any other key), and the parser keeps the last value: the first one, which names another state, is lost.
- A reply breaks its form (a null or empty name, an ID that is not text, a missing status, a run ID that is null or empty, a tick with no run list, an unknown
  type name) and the runner still takes its data as proof.
- A query that has no form is sent, so that a reply is read with no check.
- A form reads the fields that it checks from the whole query, filter included, and not from the selection set alone: a listing of runs with a tag filter
  that selects no tags is refused, because Dagster sends no field that the query does not select.
- A form checks a list with a loop that a number or a boolean breaks: the error escapes the layer as a ``TypeError`` instead of a refusal.
- The health path's answer is taken as the web server's when its text holds the field's name anywhere, also as a value or in a body that is no JSON.
- A reply that the stand-in sent is read by code that does not judge it with ``graphql_reply``.
- The fresh deploy gate and the gate before the schedule case accept a STOPPED read whose state has no ID, an empty one, one that cannot be sent in a stop, or
  one that another schedule of the same reply has too.
"""

from __future__ import annotations

import contextlib
import json
import re
import unittest
from collections.abc import Callable
from typing import Any
from unittest import mock

from tests.fast.dagster_state_support import (
    OTHER_SCHEDULE,
    SCHEDULE,
    SCHEDULE_TAG,
    START,
    Dagster,
    RunnerCase,
)
from tests.fast.runner_import import ABSENT, present

ONE_STATE = "schedule bound to one state ID"
SCHEDULE_STOPPED_AT_START = "schedule stopped at the start"
BOUND = f"id-of-{SCHEDULE}"
ANOTHER_ID = "id-of-another-state"
RAW_QUERY = "{ assetNodes { id } }"


class Reply(Dagster):
    """The stand-in with one change of each reply: ``change`` edits the data of a reply, ``rewrite`` the text that is sent. Both do nothing here."""

    def change(self, query: str, data: dict[str, Any]) -> None:
        return None

    def rewrite(self, query: str, text: str) -> str:
        return text

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        status, text = super().http(port, path, body, timeout)
        query = json.loads(body)["query"]
        reply = json.loads(text)
        self.change(query, reply["data"])
        return status, self.rewrite(query, json.dumps(reply))


class Populated(Reply):
    """A run of the schedule, a tick of the schedule that names it and a sensor tick, so that each listing has an entry whose fields a test can break."""

    def __init__(self, *arguments: Any, **settings: Any) -> None:
        super().__init__(*arguments, **settings)
        run = self.add({SCHEDULE_TAG: SCHEDULE}, START + 1)
        self.add_tick(self.schedule_ticks, "SUCCESS", START + 1, runs=(run,))


def schedules_of(data: dict[str, Any]) -> list[dict[str, Any]]:
    """The schedules of the one repository in a reply to the workspace query."""
    return list(data["workspaceOrError"]["locationEntries"][0]["locationOrLoadError"]["repositories"][0]["schedules"])


def own_entry(data: dict[str, Any]) -> dict[str, Any]:
    return next(item for item in schedules_of(data) if item["name"] == SCHEDULE)


def other_entry(data: dict[str, Any]) -> dict[str, Any]:
    return next(item for item in schedules_of(data) if item["name"] == OTHER_SCHEDULE)


def location_entry(data: dict[str, Any]) -> dict[str, Any]:
    entry: dict[str, Any] = data["workspaceOrError"]["locationEntries"][0]
    return entry


def repository_of(data: dict[str, Any]) -> dict[str, Any]:
    repository: dict[str, Any] = location_entry(data)["locationOrLoadError"]["repositories"][0]
    return repository


def put(holder: Callable[[dict[str, Any]], dict[str, Any]], key: str, value: Any) -> Callable[[dict[str, Any]], None]:
    """An edit that sets ``key`` of the part that ``holder`` finds."""

    def edit(data: dict[str, Any]) -> None:
        holder(data)[key] = value

    return edit


def drop(holder: Callable[[dict[str, Any]], dict[str, Any]], key: str) -> Callable[[dict[str, Any]], None]:
    """An edit that removes ``key`` from the part that ``holder`` finds."""

    def edit(data: dict[str, Any]) -> None:
        holder(data).pop(key)

    return edit


def state_of(data: dict[str, Any]) -> dict[str, Any]:
    state: dict[str, Any] = own_entry(data)["scheduleState"]
    return state


def schedule_state(data: dict[str, Any]) -> dict[str, Any]:
    state: dict[str, Any] = data["scheduleOrError"]["scheduleState"]
    return state


def newest_schedule_tick(data: dict[str, Any]) -> dict[str, Any]:
    tick: dict[str, Any] = schedule_state(data)["ticks"][0]
    return tick


def newest_sensor_tick(data: dict[str, Any]) -> dict[str, Any]:
    tick: dict[str, Any] = data["sensorOrError"]["sensorState"]["ticks"][0]
    return tick


def listing(data: dict[str, Any]) -> dict[str, Any]:
    found: dict[str, Any] = data["runsOrError"]
    return found


def first_run(data: dict[str, Any]) -> dict[str, Any]:
    run: dict[str, Any] = listing(data)["results"][0]
    return run


def first_tag(data: dict[str, Any]) -> dict[str, Any]:
    tag: dict[str, Any] = first_run(data)["tags"][0]
    return tag


def reply_of(root: str) -> Callable[[dict[str, Any]], dict[str, Any]]:
    def holder(data: dict[str, Any]) -> dict[str, Any]:
        found: dict[str, Any] = data[root]
        return found

    return holder


def unusable_by(read: Callable[[Any], Any], runner: Any) -> Callable[[Any], bool]:
    """Whether ``read`` gave nothing to build on: a listing that raises is no listing."""

    def usable(stack: Any) -> bool:
        try:
            return bool(read(stack))
        except runner.UnreadListing:
            return False

    return usable


def a_tick_with(change: Callable[[dict[str, Any]], None], tick: Callable[[dict[str, Any]], dict[str, Any]]) -> Callable[[dict[str, Any]], None]:
    """An edit of the newest tick that ``tick`` finds."""

    def edit(data: dict[str, Any]) -> None:
        change(tick(data))

    return edit


def tick_breaks(tick: Callable[[dict[str, Any]], dict[str, Any]], root: str) -> dict[str, Callable[[dict[str, Any]], None]]:
    """The breaks of the form of a tick, with the typename of the reply's root."""
    return {
        "a tick has a null id": a_tick_with(lambda item: item.update(id=None), tick),
        "a tick has an empty id": a_tick_with(lambda item: item.update(id=""), tick),
        "a tick has no status": a_tick_with(lambda item: item.pop("status"), tick),
        "a tick's timestamp is text": a_tick_with(lambda item: item.update(timestamp="soon"), tick),
        "a tick's timestamp is a boolean": a_tick_with(lambda item: item.update(timestamp=True), tick),
        "a tick's run list is null": a_tick_with(lambda item: item.update(runIds=None), tick),
        "a tick has no run list": a_tick_with(lambda item: item.pop("runIds"), tick),
        "a tick names a null run": a_tick_with(lambda item: item.update(runIds=[None]), tick),
        "a tick names an empty run ID": a_tick_with(lambda item: item.update(runIds=[""]), tick),
        "a tick's skip reason is a number": a_tick_with(lambda item: item.update(skipReason=5), tick),
        "the reply has a type name that is not known": put(reply_of(root), "__typename", "Surprise"),
    }


def run_breaks(*, times: bool) -> dict[str, Callable[[dict[str, Any]], None]]:
    """The breaks of the form of a listing of runs. A listing that is read for the tags of its runs asks for no creation time."""
    breaks: dict[str, Callable[[dict[str, Any]], None]] = {
        "a run has a null ID": put(first_run, "runId", None),
        "a run has an empty ID": put(first_run, "runId", ""),
        "a run's ID is not text": put(first_run, "runId", 7),
        "the results are no list": put(listing, "results", None),
        "the reply has a type name that is not known": put(listing, "__typename", "Surprise"),
    }
    if times:
        breaks.update(
            {
                "a run has no status": drop(first_run, "status"),
                "a run's status is not text": put(first_run, "status", 7),
                "a run's creation time is text": put(first_run, "creationTime", "soon"),
                "a run's creation time is a boolean": put(first_run, "creationTime", True),
            }
        )
    else:
        breaks.update(
            {
                "the tags are no list": put(first_run, "tags", None),
                "a run has no tags": drop(first_run, "tags"),
                "a tag has a null key": put(first_tag, "key", None),
                "a tag's value is not text": put(first_tag, "value", 5),
            }
        )
    return breaks


LOCATION_BREAKS: dict[str, Callable[[dict[str, Any]], None]] = {
    "a schedule has a null name": put(own_entry, "name", None),
    "a schedule has an empty name": put(own_entry, "name", ""),
    "a schedule's name is not text": put(own_entry, "name", 5),
    "a schedule has no name": drop(own_entry, "name"),
    "a state has no ID": drop(state_of, "id"),
    "a state's ID is empty": put(state_of, "id", ""),
    "a state's ID is null": put(state_of, "id", None),
    "a state has no status": drop(state_of, "status"),
    "a schedule has no state": drop(own_entry, "scheduleState"),
    "a location has a null name": put(location_entry, "name", None),
    "a repository has a null name": put(repository_of, "name", None),
    "the workspace has a type name that is not known": put(reply_of("workspaceOrError"), "__typename", "Surprise"),
    "the location has a type name that is not known": put(lambda data: location_entry(data)["locationOrLoadError"], "__typename", "Surprise"),
}
SCHEDULE_TICK_BREAKS = {
    **tick_breaks(newest_schedule_tick, "scheduleOrError"),
    "the state has no ID": drop(schedule_state, "id"),
    "the state's ID is empty": put(schedule_state, "id", ""),
}
SENSOR_TICK_BREAKS = tick_breaks(newest_sensor_tick, "sensorOrError")
START_BREAKS = {
    "the reply has a type name that is not known": put(reply_of("startSchedule"), "__typename", "Surprise"),
    "the state has no ID": drop(lambda data: data["startSchedule"]["scheduleState"], "id"),
    "the state's ID is null": put(lambda data: data["startSchedule"]["scheduleState"], "id", None),
    "the state has no status": drop(lambda data: data["startSchedule"]["scheduleState"], "status"),
}
STOP_BREAKS = {
    "the reply has a type name that is not known": put(reply_of("stopRunningSchedule"), "__typename", "Surprise"),
    "the state has no ID": drop(lambda data: data["stopRunningSchedule"]["scheduleState"], "id"),
    "the state's ID is null": put(lambda data: data["stopRunningSchedule"]["scheduleState"], "id", None),
    "the state has no status": drop(lambda data: data["stopRunningSchedule"]["scheduleState"], "status"),
}
LAUNCH_BREAKS = {
    "the reply has a type name that is not known": put(reply_of("launchRun"), "__typename", "Surprise"),
    "the run has a null ID": put(lambda data: data["launchRun"]["run"], "runId", None),
    "the run has an empty ID": put(lambda data: data["launchRun"]["run"], "runId", ""),
    "the run is null": put(reply_of("launchRun"), "run", None),
}
LOG_BREAKS = {
    "the reply has a type name that is not known": put(reply_of("logsForRun"), "__typename", "Surprise"),
    "the events are no list": put(reply_of("logsForRun"), "events", None),
    "an event has no type name": drop(lambda data: data["logsForRun"]["events"][0], "__typename"),
    "a failure's message is not text": put(lambda data: data["logsForRun"]["events"][1]["error"], "message", 5),
    "a failure's causes are a number": put(lambda data: data["logsForRun"]["events"][1]["error"], "causes", 5),
    "a failure's causes are true": put(lambda data: data["logsForRun"]["events"][1]["error"], "causes", True),
    "a cause is not an object": put(lambda data: data["logsForRun"]["events"][1]["error"], "causes", [5]),
}


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class TheStrictReplyLayer(RunnerCase):
    def readers(self) -> dict[str, tuple[Callable[[Any], bool], dict[str, Callable[[dict[str, Any]], None]]]]:
        """Each reader of a GraphQL reply, the answer that says that it got something to build on, and the breaks of the form of its reply."""
        runner = self.runner
        return {
            "the location": (lambda stack: stack.location() is not None, LOCATION_BREAKS),
            "the schedule entry": (lambda stack: bool(stack.schedule_read()[0]), LOCATION_BREAKS),
            "the bound state": (lambda stack: bool(stack.bound_state()), LOCATION_BREAKS),
            "the ticks of the schedule": (unusable_by(lambda stack: stack.schedule_ticks(), runner), SCHEDULE_TICK_BREAKS),
            "the ticks of the sensor": (unusable_by(lambda stack: stack.sensor_ticks(), runner), SENSOR_TICK_BREAKS),
            "a listing of runs": (unusable_by(lambda stack: stack.runs(), runner), run_breaks(times=True)),
            "a listing of runs with a tag filter": (unusable_by(lambda stack: stack.runs((SCHEDULE_TAG, SCHEDULE)), runner), run_breaks(times=True)),
            "a listing of runs read for the tags": (unusable_by(lambda stack: stack.tagged_runs(SCHEDULE_TAG, SCHEDULE), runner), run_breaks(times=False)),
            "the reply to the start": (lambda stack: runner.start_schedule(stack)[0], START_BREAKS),
            "the reply to the stop": (lambda stack: stack.ask_to_stop(BOUND, "schedule stop", "schedule start") == "STOPPED", STOP_BREAKS),
            "the reply to the launch of a run": (lambda stack: bool(stack.launch(False)), LAUNCH_BREAKS),
            "the events of a run": (lambda stack: bool(stack.step_errors("run-0")), LOG_BREAKS),
        }

    def reading(self, world: type[Dagster], read: Callable[[Any], bool]) -> bool:
        """Whether ``read`` gets something to build on from ``world``, on a stack that is bound to the schedule's state ID."""
        stack, _ = self.stack(world)
        stack.bound_id = BOUND
        return read(stack)

    def test_every_reader_gets_what_to_build_on_from_a_reply_that_keeps_its_form(self) -> None:
        for name, (read, _) in self.readers().items():
            with self.subTest(reader=name):
                self.assertTrue(self.reading(Populated, read), "a reply of the right form was not read: the stand-in is wrong")

    def test_a_reply_that_breaks_its_form_is_no_proof_for_any_reader(self) -> None:
        for name, (read, breaks) in self.readers().items():
            for broken, edit in breaks.items():
                with self.subTest(reader=name, broken=broken):

                    def change(_: Any, query: str, data: dict[str, Any], edit: Callable[[dict[str, Any]], None] = edit) -> None:
                        # An edit of a part that the reply of this query does not hold changes nothing.
                        with contextlib.suppress(KeyError):
                            edit(data)

                    self.assertFalse(
                        self.reading(type("Broken", (Populated,), {"change": change}), read), f"the reader took a reply that breaks its form: {broken}"
                    )

    def test_a_reply_that_repeats_a_key_is_no_proof_for_any_reader_also_when_the_repeats_agree(self) -> None:
        class Repeating(Populated):
            def rewrite(self, query: str, text: str) -> str:
                return re.sub(r'"__typename": "([^"]*)"', r'"__typename": "\1", "__typename": "\1"', text, count=1)

        for name, (read, _) in self.readers().items():
            with self.subTest(reader=name):
                self.assertFalse(self.reading(Repeating, read), "the reader took a reply that repeats a key")

    def test_a_reply_that_repeats_a_key_deep_inside_is_no_proof_either(self) -> None:
        class RepeatingInATick(Populated):
            def rewrite(self, query: str, text: str) -> str:
                return text.replace('"status": "SUCCESS"', '"status": "SUCCESS", "status": "SUCCESS"')

        stack, _ = self.stack(RepeatingInATick)
        stack.bound_id = BOUND
        with self.assertRaises(self.runner.UnreadListing):
            stack.schedule_ticks()

    def test_a_tag_filter_selects_no_tags_and_a_listing_without_them_is_read(self) -> None:
        class Kept(Populated):
            def __init__(self, *arguments: Any, **settings: Any) -> None:
                super().__init__(*arguments, **settings)
                self.replies: list[dict[str, Any]] = []

            def change(self, query: str, data: dict[str, Any]) -> None:
                self.replies.append(json.loads(json.dumps(data)))

        stack, dagster = self.stack(Kept)
        self.assertEqual({"run-0": "SUCCESS"}, stack.read_runs((SCHEDULE_TAG, SCHEDULE)))
        [reply] = dagster.replies
        self.assertEqual([{"runId": "run-0", "status": "SUCCESS", "creationTime": START + 1}], reply["runsOrError"]["results"])

    def test_a_listing_read_for_the_tags_still_needs_the_tags_that_it_selects(self) -> None:
        stack, _ = self.stack(type("NoTags", (Populated,), {"change": lambda _, query, data: drop(first_run, "tags")(data)}))
        with self.assertRaises(self.runner.UnreadListing):
            stack.tagged_runs(SCHEDULE_TAG, SCHEDULE)

    def test_a_query_with_no_form_is_not_sent(self) -> None:
        stack, dagster = self.stack(Populated)
        with self.assertRaises(ValueError):
            stack.graphql(RAW_QUERY)
        self.assertEqual([], dagster.timeouts, "a request was sent for a query with no form")
        self.assertEqual([], stack.outputs)

    def test_every_reply_that_the_stand_in_sent_was_judged_by_the_reader_module(self) -> None:
        judge = getattr(self.runner, "graphql_reply", None)
        if judge is None:
            self.fail("the runner does not judge a reply with graphql_reply")
        counted = {"sent": 0, "judged": 0}

        class Counting(Dagster):
            def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
                counted["sent"] += path == "/graphql"
                return super().http(port, path, body, timeout)

        def judging(document: Any, shape: Any) -> Any:
            counted["judged"] += 1
            return judge(document, shape)

        with mock.patch.object(self.runner, "graphql_reply", judging):
            result, _ = self.main_run(Counting(self.clock), "host", "schedule,sensor,planted_failure")
        self.assertEqual(0, result)
        self.assertGreater(counted["sent"], 20, "the run sent too few requests to show anything")
        self.assertEqual(counted["sent"], counted["judged"], "a reply was read with no judgment by the reader module")


class ANullNameInTheFinalRead(Reply):
    """Once the stop was sent, the workspace holds one more entry beside the schedule's own, with a name that is not a name and the state of another ID."""

    named: Any = None

    def change(self, query: str, data: dict[str, Any]) -> None:
        if self.stop_requests and "workspaceOrError" in data:
            repository_of(data)["schedules"].append({"name": self.named, "defaultStatus": "RUNNING", "scheduleState": {"id": ANOTHER_ID, "status": "STOPPED"}})


class ARepeatedIdInTheFinalRead(Reply):
    """Once the stop was sent, the workspace reply holds the schedule's state with ``ids`` as its IDs, in that order, as the text repeats the key."""

    ids: tuple[str, ...] = (ANOTHER_ID, BOUND)

    def rewrite(self, query: str, text: str) -> str:
        if self.stop_requests and "workspaceOrError" in query:
            repeated = ", ".join(f'"id": "{item}"' for item in self.ids)
            return text.replace(f'{{"id": "{BOUND}", "status"', f'{{{repeated}, "status"')
        return text


class NoIdInTheFirstReads(Reply):
    """Before the first start, the schedule's state in each workspace reply is as ``edit`` leaves it."""

    def edit(self, data: dict[str, Any]) -> None:
        return None

    def change(self, query: str, data: dict[str, Any]) -> None:
        if not self.starts and "workspaceOrError" in data:
            self.edit(data)


def no_id(data: dict[str, Any]) -> None:
    state_of(data).pop("id")


def empty_id(data: dict[str, Any]) -> None:
    state_of(data)["id"] = ""


def null_id(data: dict[str, Any]) -> None:
    state_of(data)["id"] = None


def number_id(data: dict[str, Any]) -> None:
    state_of(data)["id"] = 7


def unusable_id(data: dict[str, Any]) -> None:
    state_of(data)["id"] = "an id with spaces"


def shared_id(data: dict[str, Any]) -> None:
    other_entry(data)["scheduleState"]["id"] = BOUND


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class TheStateIdsOfEveryEntryAreHeldToTheBoundOne(RunnerCase):
    def run_schedule(self, world: type[Dagster]) -> tuple[Any, Dagster]:
        stack, dagster = self.stack(world)
        self.runner.schedule(stack)
        return stack, dagster

    def test_an_entry_whose_name_is_not_a_name_still_has_its_state_id_held_to_the_bound_one(self) -> None:
        for named in (None, "", 7, ["x"]):
            with self.subTest(named=named):
                stack, dagster = self.run_schedule(type("Named", (ANullNameInTheFinalRead,), {"named": named}))
                self.assertIn(ONE_STATE, self.failed(stack))
                self.assertEqual(1, dagster.stop_requests, "a stop followed the other state")

    def test_a_state_id_that_a_repeated_key_loses_is_still_held_to_the_bound_one(self) -> None:
        for ids in ((ANOTHER_ID, BOUND), (BOUND, ANOTHER_ID), (BOUND, ANOTHER_ID, BOUND)):
            with self.subTest(ids=ids):
                stack, _ = self.run_schedule(type("Repeated", (ARepeatedIdInTheFinalRead,), {"ids": ids}))
                self.assertIn(ONE_STATE, self.failed(stack))

    def test_a_repeated_key_whose_repeats_agree_confirms_no_stop(self) -> None:
        stack, dagster = self.run_schedule(type("Agreeing", (ARepeatedIdInTheFinalRead,), {"ids": (BOUND, BOUND)}))
        self.assertIn("schedule stopped", self.failed(stack))
        self.assertNotIn(ONE_STATE, self.failed(stack), "both repeats name the bound ID")
        self.assertEqual("STOPPED", dagster.status[SCHEDULE], "the run left the schedule it started running")

    def test_the_gate_before_the_schedule_case_needs_a_state_id_that_the_stop_can_use(self) -> None:
        worlds = (
            ("no ID", no_id),
            ("an empty ID", empty_id),
            ("a null ID", null_id),
            ("an ID that is not text", number_id),
            ("an ID that a stop request cannot hold", unusable_id),
            ("an ID that the other schedule of the reply has too", shared_id),
        )
        for fresh in (True, False):
            for what, edit in worlds:
                with self.subTest(fresh_deploy=fresh, state=what):
                    world = type("Gate", (NoIdInTheFirstReads,), {"edit": staticmethod(edit)})
                    stack, dagster = self.stack(world)
                    stack.fresh_deploy = fresh
                    self.runner.schedule(stack)
                    self.assertFalse(self.passed(stack, SCHEDULE_STOPPED_AT_START), "the gate accepted a STOPPED read with no usable state ID")
                    self.assertEqual(0, dagster.starts, "the schedule was started")
                    if fresh:
                        self.assertTrue(stack.left_as_found, "the fresh deploy gate left no word of what it found")

    def test_the_gate_accepts_a_stopped_read_that_names_one_state_of_its_own(self) -> None:
        for fresh in (True, False):
            with self.subTest(fresh_deploy=fresh):
                stack, _ = self.stack(Reply)
                stack.fresh_deploy = fresh
                self.runner.schedule(stack)
                self.assertTrue(self.passed(stack, SCHEDULE_STOPPED_AT_START))
                self.assertEqual("", stack.left_as_found)


class HealthAnswer(Dagster):
    """The web port is published on 127.0.0.1 only, and the health path answers 200 with ``body``."""

    body = ""

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if args[:2] == ["docker", "inspect"] and "NetworkSettings" in args[3]:
            return 0, '[{"HostIp": "127.0.0.1"}]' if "3000/tcp" in args[3] else "{}"
        return super().run(args, **options)

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        return (200, self.body) if path != "/graphql" else super().http(port, path, body, timeout)

    def addresses(self, admit: Any = None) -> list[str]:
        return ["10.0.0.1"]

    def probe(self, address: str, port: int, path: str) -> str:
        return "no answer (ConnectionRefusedError)"


HEALTH_CASE = "health path on the loopback address"
WEB_SERVER_FIELD = "dagster_webserver_version"


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class TheHealthAnswerIsReadByItsField(RunnerCase):
    def health_passed(self, body: str) -> bool:
        stack, _ = self.stack(type("Answer", (HealthAnswer,), {"body": body}))
        self.runner.web_server(stack)
        return self.passed(stack, HEALTH_CASE)

    def test_the_answer_of_dagster_names_the_web_server_s_version(self) -> None:
        self.assertTrue(self.health_passed(json.dumps({WEB_SERVER_FIELD: "1.13.31", "dagster": "1.13.31", "dagster_graphql": "1.13.31"})))

    def test_the_field_s_name_elsewhere_in_the_answer_is_not_the_field(self) -> None:
        bodies = {
            "a value": json.dumps({"error": WEB_SERVER_FIELD}),
            "a body that is no JSON": f"<html>{WEB_SERVER_FIELD} is not available</html>",
            "a nested object": json.dumps({"server": {WEB_SERVER_FIELD: "1.13.31"}}),
            "an empty version": json.dumps({WEB_SERVER_FIELD: ""}),
            "a version that is a number": json.dumps({WEB_SERVER_FIELD: 1}),
            "a list": json.dumps([{WEB_SERVER_FIELD: "1.13.31"}]),
            "a repeated key": f'{{"{WEB_SERVER_FIELD}": "1.13.31", "{WEB_SERVER_FIELD}": "1.13.31"}}',
        }
        for name, body in bodies.items():
            with self.subTest(answer=name):
                self.assertFalse(self.health_passed(body), f"the health answer was taken from {name}")


if __name__ == "__main__":
    unittest.main()
