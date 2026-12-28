"""A stand-in for a deployed Dagster stack, as the Dagster runner reaches it, and the base of the tests that drive the runner against it.

It answers the runner's commands and GraphQL requests in the shapes of Dagster 1.13.31, with ticks, run creation times and a clock of its own: no SSH,
Docker, Dagster or real wait runs. It has two clocks: the Docker engine's, which stamps runs and ticks and is read inside a container, and the one of the
computer that runs the commands, which can be off by ``skew`` seconds. A test plants a boundary failure with a subclass that changes one answer.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import signal
import tempfile
import unittest
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

from scripts.process import run_command
from tests.e2e import run_record
from tests.fast import data_cache, host_target, local_secrets, run_minimal, run_registry
from tests.fast.launch_stand_in import launched_in_launch
from tests.fast.runner_import import import_runner
from tests.fast.temporary_folders import private_tempdir

SCHEDULE = "ping_every_minute"
OTHER_SCHEDULE = "prune_old_runs_daily"
SENSOR = "marker_file_sensor"
SCHEDULE_TAG = "dagster/schedule_name"
SENSOR_TAG = "dagster/sensor_name"
INBOX = "/opt/dagster/data/inbox"
START = 1_800_000_000.5
OWNER = "surgical-risk stack_dagster probe marker"
# The token of every run that these tests start, which the run's marker holds in its name.
RUN = "0a1b2c3d"
MARKER = f"probe_{RUN}.marker"
# The outcome of a run that a stop reached, and the case that then says that the stack's state is unverified.
UNVERIFIED = "blocked: interrupted"
STATE_UNVERIFIED = "interrupted: stack state unverified"


def launches_bytes(stand_in: Callable[..., Any]) -> Callable[..., SimpleNamespace]:
    """The stand-in of a command launcher that answers in text (as ``run_command`` gave its result) as the ``run_bytes`` that the Dagster runner launches
    now: the text of its answer is given as the UTF-8 bytes that a command writes, and the input that the runner gives as bytes is given to it as text."""

    def run_bytes(program: str, args: Sequence[str], *, input_bytes: bytes | None = None, **options: Any) -> SimpleNamespace:
        if input_bytes is not None:
            options["input_text"] = input_bytes.decode()
        done = stand_in(program, args, **options)
        return SimpleNamespace(args=program, returncode=done.returncode, stdout=done.stdout.encode(), stderr=done.stderr.encode())

    return run_bytes


def run_in_folder(script: str, files: dict[str, str]) -> tuple[int, str, dict[str, str]]:
    """``script``, which works on the inbox, run by a real shell on a folder that holds ``files`` in the inbox's place, so that its redirections, links and
    moves do what a shell does. Gives its exit code, its output and the files after it."""
    with tempfile.TemporaryDirectory(prefix="dagster_inbox_") as folder:
        for name, content in files.items():
            data_cache.write_text(Path(folder) / name, content)
        done = run_command("sh", ["-c", script.replace(INBOX, folder)], timeout=30, env={"PATH": os.environ["PATH"]})
        return done.returncode, done.stdout + done.stderr, {item.name: item.read_text() for item in Path(folder).iterdir()}


def results_fields(query: str) -> set[str]:
    """The fields that a listing of runs selects in its ``results { ... }`` block, which are the only ones that Dagster sends. The text of the filter and of
    its strings selects nothing."""
    text = re.sub(r'"(?:[^"\\]|\\.)*"', '""', query)
    opening = re.search(r"\bresults\s*\{", text)
    if opening is None:
        return set()
    depth, inner = 1, ""
    for char in text[opening.end() :]:
        depth += (char == "{") - (char == "}")
        if depth == 0:
            break
        inner += char if depth == 1 and char != "}" else " "
    return set(re.findall(r"\w+", inner))


class UnhandledSignal(BaseException):
    """A SIGTERM or SIGHUP that the code under test installed no handler for. Its default action would end the test run."""


def unhandled(number: int, frame: object) -> None:
    raise UnhandledSignal(signal.Signals(number).name)


class Clock:
    """The ``time`` module that the runner sees: a sleep moves the clock and lets the stand-in's daemon work, and no real time passes."""

    def __init__(self) -> None:
        self.now = START
        self.daemon: Dagster | None = None

    def monotonic(self) -> float:
        return self.now

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        end = self.now + seconds
        while self.now < end:
            self.now = min(end, self.now + 1)
            if self.daemon:
                self.daemon.tick()


class Dagster:
    """A deployed stack as the runner reaches it: two schedules' states, a sensor on the inbox, their ticks, the run history and the container's inbox."""

    name = "live host"
    compose_directory = "/opt/platform/compose"
    secrets_directory = "/opt/platform/secrets"
    project = ""

    def __init__(
        self,
        clock: Clock,
        *,
        status: str = "STOPPED",
        default: str = "STOPPED",
        old_schedule_runs: int = 0,
        old_sensor_runs: int = 0,
        inbox: tuple[str, ...] = (),
        schedule_fires: bool = True,
        sensor_fires: bool = True,
        sensor_fires_without_marker: bool = False,
        sensor_repeats: bool = False,
        stops_that_work: int = 1000,
        removal_works: bool = True,
        runs_readable: bool = True,
        clock_readable: bool = True,
        raise_after: str = "",
        error: type[BaseException] = RuntimeError,
        listed: tuple[str, ...] = (SCHEDULE, OTHER_SCHEDULE),
        skew: float = 0.0,
        owned: tuple[str, ...] = (),
    ) -> None:
        self.clock = clock
        clock.daemon = self
        self.status = {SCHEDULE: status, OTHER_SCHEDULE: "RUNNING"}
        self.default = default
        self.schedule_fires, self.sensor_fires = schedule_fires, sensor_fires
        self.sensor_fires_without_marker, self.sensor_repeats = sensor_fires_without_marker, sensor_repeats
        self.stops_that_work, self.removal_works = stops_that_work, removal_works
        self.runs_readable, self.clock_readable = runs_readable, clock_readable
        self.raise_after, self.error, self.listed, self.skew = raise_after, error, listed, skew
        self.inbox: dict[str, float] = {name: START - 5000 for name in (*inbox, *owned)}
        self.contents: dict[str, str] = {name: f"{OWNER} {name}\n" for name in owned}
        self.stopped_services: set[str] = set()
        self.history: list[dict[str, Any]] = []
        self.run_keys: set[str] = set()
        self.schedule_ticks: list[dict[str, Any]] = []
        self.sensor_ticks: list[dict[str, Any]] = []
        self.tick_count = 0
        if not self.inbox:
            for age in (15, 10, 5):
                self.add_tick(self.sensor_ticks, "SKIPPED", START - age, skip=f"no .marker file in {INBOX}")
        self.minute = int(clock.now // 60)
        self.starts = 0
        self.stop_requests = 0
        self.timeouts: list[float | None] = []
        for index in range(old_schedule_runs):
            self.add({SCHEDULE_TAG: SCHEDULE}, START - 60 * (index + 20))
        for index in range(old_sensor_runs):
            self.add({SENSOR_TAG: SENSOR, "marker": f"probe_{index:08x}.marker"}, START - 600 - index)

    def add(self, tags: dict[str, str], created: float) -> str:
        run_id = f"run-{len(self.history)}"
        self.history.append({"runId": run_id, "status": "SUCCESS", "tags": tags, "created": created})
        return run_id

    def add_tick(self, ticks: list[dict[str, Any]], status: str, timestamp: float, *, skip: str | None = None, runs: tuple[str, ...] = ()) -> None:
        self.tick_count += 1
        ticks.insert(0, {"id": f"tick-{self.tick_count}", "status": status, "timestamp": timestamp, "skipReason": skip, "runIds": list(runs)})

    def tick(self) -> None:
        minute = int(self.clock.now // 60)
        if minute != self.minute:
            self.minute = minute
            if self.status[SCHEDULE] == "RUNNING" and self.schedule_fires:
                self.add_tick(self.schedule_ticks, "SUCCESS", minute * 60.0, runs=(self.add({SCHEDULE_TAG: SCHEDULE}, self.clock.now),))
        if not int(self.clock.now) % 5:
            self.evaluate_sensor()

    def evaluate_sensor(self) -> None:
        markers = sorted(name for name in self.inbox if name.endswith(".marker"))
        if not markers:
            runs = (self.add({SENSOR_TAG: SENSOR}, self.clock.now),) if self.sensor_fires_without_marker else ()
            self.add_tick(self.sensor_ticks, "SKIPPED", self.clock.now, skip=f"no .marker file in {INBOX}", runs=runs)
            return
        key = f"{markers[0]}-{self.inbox[markers[0]]}"
        again = self.sensor_repeats and sum(run["tags"].get("marker") == markers[0] for run in self.history) < 2
        if self.sensor_fires and (key not in self.run_keys or again):
            self.run_keys.add(key)
            run_id = self.add({SENSOR_TAG: SENSOR, "marker": markers[0]}, self.clock.now)
            self.add_tick(self.sensor_ticks, "SUCCESS", self.clock.now, runs=(run_id,))
        else:
            self.add_tick(self.sensor_ticks, "SKIPPED", self.clock.now)

    def computer_time(self) -> str:
        """What ``date +%s`` prints on the computer that runs the commands, whose clock is not the one that stamps the runs."""
        return str(int(self.clock.now + self.skew))

    def engine_time(self) -> str:
        """What ``date +%s.%N`` prints inside a container: the clock that stamps the runs and ticks."""
        return f"{self.clock.now:.9f}"

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 180, env: dict[str, str] | None = None) -> tuple[int, str]:
        launched_in_launch()
        self.timeouts.append(timeout)
        if args[0] == "date":
            return (0, f"{self.computer_time()}\n") if self.clock_readable else (255, "TimeoutExpired")
        if args[:2] == ["docker", "inspect"]:
            return 0, "healthy\n"
        if "port" in args:
            return 0, "127.0.0.1:3001\n"
        if "ps" in args:
            return 0, "0" * 64 + "\n"
        if len(args) > 2 and args[-2] in ("restart", "stop", "start"):
            return self.service(args[-2], args[-1])
        if "exec" not in args:
            raise AssertionError(f"unexpected command {args}")
        command = args[args.index("exec") + 3 :]
        if command == ["date", "+%s.%N"]:
            return (0, f"{self.engine_time()}\n") if self.clock_readable else (1, "service is not running")
        names = [word.removeprefix(f"{INBOX}/") for word in command if word.startswith(f"{INBOX}/")]
        if command[0] == "touch":
            return self.make_file(names[0], "")
        if command[0] == "rm":
            return self.remove_files(names)
        if command[:2] == ["python", "-c"] and "add_run_tags" in command[2]:
            return self.add_run_tags(command[3:])
        if command[:2] == ["python", "-c"] and "mismatch" in command[2]:
            # The check that runs in the container: it compares the file with the token there, and prints one word.
            if names[0] not in self.inbox:
                return 0, "unreadable\n"
            return 0, "match\n" if self.contents.get(names[0]) == f"{command[4]}\n" else "mismatch\n"
        if command[0] == "cat":
            return (0, self.contents.get(names[0], "")) if names[0] in self.inbox else (1, "cat: No such file or directory\n")
        listing = (
            re.fullmatch(rf"mkdir -p {INBOX} && ls( -A)? {INBOX}( && printf '\\n%s\\n' 'the search ended')?", command[2])
            if command[:2] == ["sh", "-c"]
            else None
        )
        if listing:
            shown = "".join(f"{name}\n" for name in sorted(self.inbox) if listing[1] or not name.startswith("."))
            return 0, shown + ("\nthe search ended\n" if listing[2] else "")
        if command[:2] == ["sh", "-c"] and "printf" in command[2]:
            return self.write_script(command[2])
        raise AssertionError(f"unexpected command in the container {command}")

    def run_apart(self, args: list[str], **options: Any) -> tuple[int, str, str]:
        """``run`` for a reader that takes the standard output alone: the stand-in answers on the standard output and has nothing on the error output."""
        code, output = self.run(args, **options)
        return code, output, ""

    def add_run_tags(self, words: list[str]) -> tuple[int, str]:
        """Dagster's own ``add_run_tags``, as the runner's script in the code location calls it: two tags, then the IDs of the runs."""
        tags = {words[0]: words[1], words[2]: words[3]}
        by_id = {run["runId"]: run for run in self.history}
        if not set(words[4:]) <= set(by_id):
            return 1, "DagsterRunNotFoundError"
        for run_id in words[4:]:
            by_id[run_id]["tags"] = {**by_id[run_id]["tags"], **tags}
        return 0, ""

    def write_script(self, script: str) -> tuple[int, str]:
        code, output, files = run_in_folder(script, {name: self.contents.get(name, "") for name in self.inbox})
        for name in set(self.inbox) - set(files):
            del self.inbox[name]
            self.contents.pop(name, None)
        changed = {name: content for name, content in files.items() if name not in self.inbox or self.contents.get(name, "") != content}
        for name, content in changed.items():
            if name.endswith(".marker"):
                self.make_file(name, content)
            else:
                self.inbox[name] = self.clock.now
                self.contents[name] = content
        return code, output

    def make_file(self, name: str, content: str) -> tuple[int, str]:
        self.inbox[name] = self.clock.now
        self.contents[name] = content
        self.maybe_raise("touch")
        return 0, ""

    def remove_files(self, names: list[str]) -> tuple[int, str]:
        if not self.removal_works:
            return 1, "rm: cannot remove: Read-only file system\n"
        for name in names:
            self.inbox.pop(name, None)
            self.contents.pop(name, None)
        return 0, ""

    def service(self, verb: str, name: str) -> tuple[int, str]:
        if verb == "stop":
            self.stopped_services.add(name)
        else:
            self.stopped_services.discard(name)
        return 0, ""

    def maybe_raise(self, point: str) -> None:
        if self.raise_after == point:
            self.raise_after = ""
            raise self.error("planted at " + point)

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        # A host's request is a process (SSH) that starts, as the runner's host target sends it.
        launched_in_launch()
        self.timeouts.append(timeout)
        return 200, json.dumps({"data": self.answer(json.loads(body)["query"])})

    def answer(self, query: str) -> dict[str, Any]:
        """Dagster's reply to ``query``, chosen by the query's first field, as Dagster chooses it: a word elsewhere in the query, such as in a filter, is
        not read."""
        first = re.match(r"\s*(?:mutation\s*)?\{\s*(\w+)", query)
        root = first[1] if first else ""
        if root == "startSchedule":
            if f'scheduleName: "{SCHEDULE}"' not in query:
                raise AssertionError(f"another schedule was started: {query}")
            self.status[SCHEDULE] = "RUNNING"
            self.starts += 1
            return {"startSchedule": {"__typename": "ScheduleStateResult", "scheduleState": {"id": f"id-of-{SCHEDULE}", "status": "RUNNING"}}}
        if root == "stopRunningSchedule":
            name = re.search(r'id: "id-of-([a-z_]+)"', query)
            if name is None:
                raise AssertionError(f"no schedule state id: {query}")
            self.stop_requests += 1
            if self.stops_that_work > 0:
                self.stops_that_work -= 1
                self.status[name[1]] = "STOPPED"
            stopped: dict[str, Any] = {"id": f"id-of-{name[1]}", "status": self.status[name[1]]}
            return {"stopRunningSchedule": {"__typename": "ScheduleStateResult", "scheduleState": stopped}}
        if root == "workspaceOrError":
            schedules = [
                {
                    "name": name,
                    "defaultStatus": self.default if name == SCHEDULE else "RUNNING",
                    "scheduleState": {"id": f"id-of-{name}", "status": self.status[name]},
                }
                for name in self.listed
            ]
            repository = {"name": "__repository__", "jobs": [], "schedules": schedules, "sensors": []}
            loaded = {"__typename": "RepositoryLocation", "repositories": [repository]}
            entries = [{"name": "surgical_risk", "loadStatus": "LOADED", "locationOrLoadError": loaded}]
            return {"workspaceOrError": {"__typename": "Workspace", "locationEntries": [] if "dagster_code_location" in self.stopped_services else entries}}
        limit = re.search(r"ticks\(limit: ([0-9]+)\)", query)
        if root == "scheduleOrError" and limit:
            state = {"id": f"id-of-{SCHEDULE}", "ticks": self.schedule_ticks[: int(limit[1])]}
            return {"scheduleOrError": {"__typename": "Schedule", "scheduleState": state}}
        if root == "sensorOrError" and limit:
            return {"sensorOrError": {"__typename": "Sensor", "sensorState": {"ticks": self.sensor_ticks[: int(limit[1])]}}}
        if root == "launchRun":
            tags = dict(re.findall(r'\{key: "([^"]+)", value: "([^"]+)"\}', query))
            run_id = self.add(tags, self.clock.now)
            self.history[-1]["status"] = "FAILURE" if "fail: true" in query else "SUCCESS"
            return {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": run_id}}}
        if root == "logsForRun":
            return {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": self.failure_events()}}
        if root == "runsOrError":
            return self.run_listing(query)
        raise AssertionError(f"unexpected query {query}")

    def failure_events(self) -> list[dict[str, Any]]:
        """The event log of the run with the planted failure: Dagster wraps the error of the op, and names it as the cause."""
        wrapper = 'dagster._core.errors.DagsterExecutionStepExecutionError: Error occurred while executing op "ping":\n'
        error = {"message": wrapper, "stack": [], "causes": [{"message": "RuntimeError: ping was asked to fail\n", "stack": []}]}
        return [
            {"__typename": "ExecutionStepStartEvent", "message": 'Started execution of step "ping".'},
            {"__typename": "ExecutionStepFailureEvent", "message": 'Execution of step "ping" failed.', "error": error},
        ]

    def run_listing(self, query: str) -> dict[str, Any]:
        if self.starts:
            self.maybe_raise("start")
        if not self.runs_readable:
            return {"runsOrError": {"__typename": "PythonError"}}
        tags = re.findall(r'\{key: "([^"]+)", value: "([^"]+)"\}', query)
        after = re.search(r"createdAfter: ([0-9.]+)", query)
        fields = results_fields(query)
        found = [
            {
                name: value
                for name, value in (
                    ("runId", run["runId"]),
                    ("status", run["status"]),
                    ("creationTime", run["created"]),
                    ("tags", [{"key": key, "value": value} for key, value in run["tags"].items()]),
                )
                if name in fields
            }
            for run in sorted(self.history, key=lambda item: -item["created"])
            if all(run["tags"].get(key) == value for key, value in tags) and (after is None or run["created"] > float(after[1]))
        ]
        return {"runsOrError": {"__typename": "Runs", "results": found[:500]}}


class TagWritesNoted(Dagster):
    """Every write of tags to a run is noted."""

    def __init__(self, *arguments: Any, **settings: Any) -> None:
        super().__init__(*arguments, **settings)
        self.tag_writes: list[list[str]] = []

    def add_run_tags(self, words: list[str]) -> tuple[int, str]:
        self.tag_writes.append(words)
        return super().add_run_tags(words)

    def run_of(self, tag: str, value: str) -> str | None:
        """The ID of the newest run that carries ``tag`` with ``value``."""
        return next((run["runId"] for run in reversed(self.history) if run["tags"].get(tag) == value), None)


class RunnerCase(unittest.TestCase):
    """The runner on the stand-in's clock, with Python's own SIGINT handler: a test that sends the signal needs it, also under a shell that ignores it."""

    @staticmethod
    def runner_module() -> Any:
        return import_runner("stack_dagster")

    def setUp(self) -> None:
        private_tempdir(self)
        self.runner: Any = self.runner_module()
        self.clock = Clock()
        patcher = mock.patch.object(self.runner, "time", self.clock)
        patcher.start()
        self.addCleanup(patcher.stop)
        for number, handler in ((signal.SIGINT, signal.default_int_handler), (signal.SIGTERM, unhandled), (signal.SIGHUP, unhandled)):
            self.addCleanup(signal.signal, number, signal.signal(number, handler))

    def record(self) -> Any:
        return run_minimal.MinimalRecord(feature="fast test", slug="stack_dagster", rerun="none", sources=(Path(self.runner.__file__),))

    def stack(self, world: type[Dagster] = Dagster, **settings: Any) -> tuple[Any, Any]:
        """The runner's stack on the stand-in, with a run registry of its own and no teardown journal: each restore is then the record's observation."""
        dagster = world(self.clock, **settings)
        stack = self.runner.Stack(dagster, self.record(), [])
        stack.port = 3001
        stack.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="dagster_registry_"))), RUN)
        return stack, dagster

    @contextlib.contextmanager
    def recreated_in_place(self, given: tuple[int, list[str]] = (0, [])) -> Iterator[None]:
        """The runner's recreate on the stand-in, which is no local project of the run: the case's ``up --force-recreate`` goes to the stand-in as the
        recreate sends it. The fresh name of each recreate (rule M4.1(c)) is tested on a local project (``FreshDaemonRecreate``). The one-off that
        gives the wrong password's file ends as ``given`` says: the stand-in has no engine for it."""
        runner = self.runner
        self.given: list[tuple[str, list[tuple[tuple[int, int], str]]]] = []

        def give(files: Any, registry: Any, *, project: str, **_: Any) -> tuple[int, list[str]]:
            self.given.append((project, [(item.owner, item.relative) for item in files.plan]))
            return given

        def recreate(stack: Any, name: str, service: str, *, env: dict[str, str] | None = None) -> tuple[int, str]:
            words = ("up", "--detach", "--no-deps", "--force-recreate", service)
            return cast(tuple[int, str], stack.compose_change(name, *words, timeout=runner.START_DEADLINE_SECONDS, env=env))

        with mock.patch.object(runner.Stack, "recreate", recreate), mock.patch.object(local_secrets.LocalSecrets, "give", give):
            yield

    def passed(self, stack: Any, case: str) -> bool:
        found = [observation.passed for observation in stack.record.observations if observation.case == case]
        self.assertEqual(1, len(found), f"one observation of {case!r} expected: {[item.case for item in stack.record.observations]}")
        return bool(found[0])

    def failed(self, stack: Any) -> list[str]:
        return [observation.case for observation in stack.record.observations if not observation.passed]

    def text(self, stack: Any, case: str) -> str:
        return str(next(observation.observed for observation in stack.record.observations if observation.case == case))

    def flags(self, stack: Any, case: str) -> dict[str, bool]:
        """The true or false answers of the one observation of ``case``."""
        [found] = [observation for observation in stack.record.observations if observation.case == case]
        return dict(found.values.get("flags", {}))

    def assert_left_clean(self, dagster: Dagster) -> None:
        self.assertEqual("STOPPED", dagster.status[SCHEDULE], "the schedule is left running")
        self.assertEqual([], [name for name in dagster.inbox if RUN in name], "a marker of the run is left in the inbox")

    def host_run(self, **settings: Any) -> tuple[dict[str, Any], Dagster, int | str]:
        """The schedule and sensor cases of the host mode through ``main``: the saved record, the stand-in and the result."""
        dagster = Dagster(self.clock, **settings)
        result, [record] = self.main_run(dagster, "host", "schedule,sensor")
        return record, dagster, result

    def main_run(self, dagster: Dagster, *arguments: str, printed: io.StringIO | None = None) -> tuple[int | str, list[dict[str, Any]]]:
        """The runner's ``main`` on the stand-in as the host: its exit code, or the name of what it raised, and every record that it saved."""
        with tempfile.TemporaryDirectory() as folder:
            result: int | str
            with (
                mock.patch.object(host_target.HostTarget, "machine", return_value=None),
                mock.patch.object(self.runner, "Remote", lambda *_: dagster),
                mock.patch.object(self.runner, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
                mock.patch.object(self.runner, "run_bytes", launches_bytes(lambda *_, **__: SimpleNamespace(stdout="", stderr="", returncode=0))),
                mock.patch.object(self.runner.sys, "argv", ["stack_dagster", *arguments]),
                mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
                mock.patch.object(self.runner, "ROOT", Path(folder)),
                mock.patch.object(run_record, "ROOT", Path(folder)),
                contextlib.redirect_stdout(io.StringIO() if printed is None else printed),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                try:
                    result = self.runner.main()
                except KeyboardInterrupt:
                    result = "KeyboardInterrupt"
            saved = [json.loads(path.read_text()) for path in sorted(Path(folder).glob("runs/*/record.json"))]
        return result, saved


def case_of(saved: list[dict[str, Any]], case: str) -> dict[str, Any]:
    """The one observation of ``case`` in the one saved record."""
    [record] = saved
    [found] = [item for item in record["observations"] if item["case"] == case]
    return dict(found)


def flags_of(saved: list[dict[str, Any]], case: str) -> dict[str, bool]:
    return dict(case_of(saved, case)["values"].get("flags", {}))
