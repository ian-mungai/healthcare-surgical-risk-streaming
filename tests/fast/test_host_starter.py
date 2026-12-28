"""The code location asks the host starter for a group's start or stop through a request folder, and the starter runs it on the host.

Owner decision of Dec 5 2026 13:44 PST: guarded starts run on the host, not inside Dagster. The failure modes listed before the code was written: a request
that names more than an action, a group and services of that group to start or to keep (an image, a mount, a path, an argument, an extra key); a start of a
service that the request does not name; a request read while it is still being written; a link, a folder or a file of another name in the ready folder; a
request taken twice; a request of a group that the limits file does not hold, a Spark group, a stop of the always-on group or a service of another group; a
request older than any caller still waits for; a guard refusal, a failed step or an error in one request that stops the others; a result of another form, a
link or a code outside the closed list; a result that the code location could not read or that names a container's text; a wait with no deadline; a timeout
that leaves the request to run later; a code location that still starts or stops a Compose service itself; partial requests and old results that are never
removed.

The starter runs here against temporary folders, with the steps (the guard's start and Compose's stop) as stand-ins; the protocol, the client and the
starter's own code are the tracked ones.
"""

from __future__ import annotations

import fcntl
import functools
import json
import os
import signal
import stat
import tempfile
import time
import unittest
from collections.abc import Callable, Collection
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.notice import Code, Notice, Refusal
from scripts.ingestion.output_file import write_new_file
from scripts.project_config import ROOT
from scripts.stack import host_starter, start_requests
from scripts.stack.groups import (
    GroupError,
    GuardRefused,
    ServiceState,
    Settings,
    SparkGroupRefused,
    find_group,
    settings_from_environment,
    start_compose,
    stop_compose,
    stop_group,
)
from scripts.stack.guard.compose_guard import ACCESS_SETTINGS, MESSAGES, refusal
from scripts.stack.limits import Limits, parse_limits, render_environment
from scripts.stack.spark_slot import READ_SECONDS, SLOT_NAME, STOP_SECONDS, UNPROVEN_TEXT
from scripts.stack.yaml_text import load_yaml
from tests.fast.test_compose_services import service_document, services_folder
from tests.fast.test_created_check import DAEMON, IMAGE_ENV, PROJECT, Case, Engine
from tests.fast.test_groups import GOOD, LICENSED

IDENTIFIER = "0123456789abcdef0123456789abcdef"


class Steps:
    """The stand-in steps of the starter: they record each call and raise what a case plants."""

    def __init__(self) -> None:
        self.starts: list[tuple[str, tuple[str, ...]]] = []
        self.stops: list[tuple[str, tuple[str, ...]]] = []
        self.error: Exception | None = None
        self.seen_ready: list[list[str]] = []
        self.ready: Path | None = None
        self.runs: list[tuple[str, tuple[str, ...], float]] = []

    def start(self, settings: Settings, limits: Limits, group: Any) -> None:
        del settings, limits
        self.record()
        self.starts.append((group.name, group.compose))
        if self.error is not None:
            raise self.error

    def stop(self, settings: Settings, limits: Limits, group: Any, keep: Collection[str]) -> None:
        del settings, limits
        self.record()
        self.stops.append((group.name, tuple(keep)))
        if self.error is not None:
            raise self.error

    def one_off(self, settings: Settings, limits: Limits, job: str, arguments: tuple[str, ...], seconds: float) -> start_requests.OneOffResult:
        del settings, limits
        self.runs.append((job, arguments, seconds))
        if self.error is not None:
            raise self.error
        return start_requests.OneOffResult("done", 0, "")

    def record(self) -> None:
        if self.ready is not None:
            self.seen_ready.append(sorted(os.listdir(self.ready)))

    def steps(self) -> host_starter.Steps:
        return host_starter.Steps(start=self.start, stop=self.stop, one_off=self.one_off)


class Folders:
    def __init__(self, test: unittest.TestCase) -> None:
        scratch = tempfile.TemporaryDirectory()
        test.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.requests = self.root / "requests"
        self.ready = self.requests / start_requests.READY_FOLDER
        self.results = self.root / "results"
        self.compose = self.root / "compose"
        for folder in (self.ready, self.results, self.compose):
            folder.mkdir(parents=True)
        (self.compose / "limits.yml").write_text(GOOD)
        self.settings = Settings(compose_directory=self.compose, project="stack_project")
        self.fake = Steps()
        self.fake.ready = self.ready

    def write(self, document: Any, name: str = f"{IDENTIFIER}.json", age: float = 0.0) -> Path:
        path = self.ready / name
        path.write_bytes(document if isinstance(document, bytes) else json.dumps(document).encode())
        if age:
            moment = time.time() - age
            os.utime(path, (moment, moment))
        return path

    def run(self) -> list[str]:
        return host_starter.run_once(self.requests, self.results, self.settings, self.fake.steps())

    def pause(self, _seconds: float) -> None:
        self.run()

    def result(self, identifier: str = IDENTIFIER) -> dict[str, Any]:
        loaded: dict[str, Any] = json.loads((self.results / f"{identifier}.json").read_text())
        return loaded

    def client(self, clock: Callable[[], float], pause: Callable[[float], None]) -> start_requests.StarterClient:
        return start_requests.StarterClient(self.requests, self.results, clock=clock, pause=pause)


def up(group: str = "batch", only: list[str] | None = None) -> dict[str, Any]:
    return {"action": "up", "group": group, "only": ["batch_helper", "batch_worker"] if only is None else only}


def down(group: str = "batch", keep: list[str] | None = None) -> dict[str, Any]:
    return {"action": "down", "group": group, "keep": keep or []}


class RequestFormTest(unittest.TestCase):
    def test_a_request_holds_an_action_a_group_and_the_services_to_start_or_to_keep_and_nothing_else(self) -> None:
        self.assertEqual(("up", "batch", ("batch_helper", "batch_worker")), start_requests.parse_request(json.dumps(up()).encode()))
        self.assertEqual(("up", "batch", ("batch_worker",)), start_requests.parse_request(json.dumps(up(only=["batch_worker"])).encode()))
        self.assertEqual(("down", "batch", ()), start_requests.parse_request(json.dumps(down()).encode()))
        self.assertEqual(("down", "batch", ("batch_worker",)), start_requests.parse_request(json.dumps(down(keep=["batch_worker"])).encode()))

    def test_a_request_of_any_other_form_is_refused(self) -> None:
        bad: list[bytes] = [
            b"",
            b"not json",
            b"\xff\xfe",
            b"[]",
            json.dumps(up() | {"image": "synthetic/image"}).encode(),
            json.dumps(up() | {"arguments": ["--plan", "x"]}).encode(),
            json.dumps({"action": "up", "group": "batch"}).encode(),
            json.dumps({"action": "up", "group": "batch", "keep": []}).encode(),
            json.dumps({"action": "up", "group": "batch", "keep": ["batch_worker"]}).encode(),
            json.dumps({"action": "down", "group": "batch", "only": ["batch_worker"]}).encode(),
            json.dumps(up(only=[])).encode(),
            json.dumps(up(only=["/srv/data"])).encode(),
            json.dumps(up(only=["batch_worker", "batch_worker"])).encode(),
            json.dumps(up() | {"only": "batch_worker"}).encode(),
            json.dumps({"action": ["up"], "group": "batch", "only": ["batch_worker"]}).encode(),
            json.dumps(up() | {"action": "start"}).encode(),
            json.dumps(up() | {"action": "run"}).encode(),
            json.dumps(up("Batch")).encode(),
            json.dumps(up("../batch")).encode(),
            json.dumps(up("batch worker")).encode(),
            json.dumps(up() | {"group": 7}).encode(),
            json.dumps(up() | {"keep": ["batch_worker"]}).encode(),
            json.dumps(down(keep=["/srv/data"])).encode(),
            json.dumps(down(keep=["batch_worker", "batch_worker"])).encode(),
            json.dumps(down() | {"keep": "batch_worker"}).encode(),
            json.dumps(down() | {"keep": [True]}).encode(),
            json.dumps(down(keep=[f"service_{index}" for index in range(start_requests.MAX_NAMES + 1)])).encode(),
            json.dumps(up()).encode() + b" " * start_requests.MAX_REQUEST_BYTES,
            json.dumps(up()).encode().replace(b'"action"', b'"action": "down", "action"'),
            json.dumps(down()).encode().replace(b'"group"', b'"group": "ingestion", "group"'),
        ]
        for data in bad:
            with self.subTest(data=data[:60]):
                self.assertIsNone(start_requests.parse_request(data))

    def test_the_client_writes_no_request_of_another_form(self) -> None:
        folders = Folders(self)
        client = folders.client(time.monotonic, lambda _seconds: None)
        for action, group, names in (
            ("start", "batch", ("batch_worker",)),
            ("up", "Batch", ("batch_worker",)),
            ("up", "batch", ()),
            ("down", "batch", ("../x",)),
        ):
            with self.subTest(action=action, group=group, names=names), self.assertRaises(start_requests.StarterError) as caught:
                client.ask(action, group, names, 5)
            self.assertEqual(start_requests.MESSAGES["request"], str(caught.exception))
        self.assertEqual([start_requests.READY_FOLDER], os.listdir(folders.requests))
        self.assertEqual([], os.listdir(folders.ready))


class ClientTest(unittest.TestCase):
    def test_a_request_is_written_whole_into_the_ready_folder_by_the_shared_helper_and_holds_only_its_three_keys(self) -> None:
        folders = Folders(self)
        written: list[tuple[Path, str]] = []
        real_write = write_new_file

        def write(path: Path, data: str, **options: Any) -> None:
            written.append((path, data))
            real_write(path, data, **options)

        def pause(_seconds: float) -> None:
            folders.run()

        with mock.patch("scripts.stack.start_requests.write_new_file", side_effect=write):
            self.assertEqual("done", folders.client(iter(range(100)).__next__, pause).ask("down", "batch", ("batch_worker",), 30))
            self.assertEqual("done", folders.client(iter(range(100)).__next__, pause).ask("up", "batch", ("batch_helper",), 30))
        ((path, data), (_, start_data)) = written
        self.assertEqual(folders.ready, path.parent)
        self.assertRegex(path.name, r"^[0-9a-f]{32}\.json$")
        self.assertEqual({"action": "down", "group": "batch", "keep": ["batch_worker"]}, json.loads(data))
        self.assertEqual({"action": "up", "group": "batch", "only": ["batch_helper"]}, json.loads(start_data))
        self.assertEqual([("batch", ("batch_worker",))], folders.fake.stops)
        self.assertEqual([("batch", ("batch_helper",))], folders.fake.starts)

    def test_a_request_that_cannot_be_written_is_a_fixed_refusal(self) -> None:
        folders = Folders(self)
        folders.ready.rmdir()
        with self.assertRaises(start_requests.StarterError) as caught:
            folders.client(time.monotonic, lambda _seconds: None).ask("up", "batch", ("batch_worker",), 5)
        self.assertEqual(start_requests.MESSAGES["write"], str(caught.exception))

    def test_the_client_returns_the_starter_s_closed_code(self) -> None:
        folders = Folders(self)
        folders.fake.error = refusal("environment")
        client = folders.client(iter(range(100)).__next__, folders.pause)
        self.assertEqual("guard_environment", client.ask("up", "batch", ("batch_worker",), 30))
        folders.fake.error = None
        self.assertEqual("done", folders.client(iter(range(100)).__next__, folders.pause).ask("down", "batch", ("batch_worker",), 30))
        self.assertEqual([("batch", ("batch_worker",))], folders.fake.stops)

    def test_a_result_of_another_form_is_a_fixed_refusal_that_shows_none_of_it(self) -> None:
        planted = "synthetic-planted-result-7e2a"
        forms: list[Callable[[Path], object]] = [
            lambda path: path.write_text(json.dumps({"code": planted})),
            lambda path: path.write_text(json.dumps({"code": "done", "detail": planted})),
            lambda path: path.write_text(planted),
            lambda path: path.write_text('{"code": "failed", "code": "done"}'),
            lambda path: path.write_text('{"code": "done", "code": "done"}'),
            lambda path: path.write_text(json.dumps({"code": "done"}) + " " * start_requests.MAX_RESULT_BYTES),
            lambda path: path.mkdir(),
            lambda path: path.symlink_to(path.parent / "elsewhere.json"),
        ]
        for index, form in enumerate(forms):
            with self.subTest(index=index):
                folders = Folders(self)
                (folders.results / "elsewhere.json").write_text(json.dumps({"code": "done"}))

                def pause(_seconds: float, folders: Folders = folders, form: Callable[[Path], object] = form) -> None:
                    (name,) = os.listdir(folders.ready)
                    form(folders.results / name)

                with self.assertRaises(start_requests.StarterError) as caught:
                    folders.client(iter(range(100)).__next__, pause).ask("up", "batch", ("batch_worker",), 30)
                self.assertEqual(start_requests.MESSAGES["result"], str(caught.exception))
                self.assertNotIn(planted, str(caught.exception))

    def test_at_the_deadline_a_request_that_the_starter_did_not_take_is_taken_back(self) -> None:
        folders = Folders(self)
        clock = iter([0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0]).__next__
        pauses: list[float] = []
        with self.assertRaises(start_requests.StarterError) as caught:
            folders.client(clock, pauses.append).ask("up", "batch", ("batch_worker",), 3)
        self.assertEqual(start_requests.MESSAGES["not_taken"], str(caught.exception))
        self.assertEqual([], os.listdir(folders.ready), "the request is left for the starter to run after the caller gave up")
        self.assertTrue(pauses and all(0 < pause <= start_requests.POLL_SECONDS for pause in pauses))
        self.assertEqual([], folders.run(), "the starter ran a request that was taken back")

    def test_at_the_deadline_a_request_that_the_starter_took_has_an_unknown_outcome(self) -> None:
        folders = Folders(self)
        clock = iter([0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0]).__next__

        def pause(_seconds: float) -> None:
            for name in os.listdir(folders.ready):
                (folders.ready / name).unlink()

        with self.assertRaises(start_requests.StarterError) as caught:
            folders.client(clock, pause).ask("up", "batch", ("batch_worker",), 3)
        self.assertEqual(start_requests.MESSAGES["unknown"], str(caught.exception))

    def test_a_result_that_is_there_only_at_the_deadline_is_not_read_and_leaves_an_unknown_outcome(self) -> None:
        folders = Folders(self)
        now = [0.0]

        def pause(_seconds: float) -> None:
            folders.run()
            now[0] = 3.0

        real_read = start_requests.read_small
        moments: list[float] = []

        def reading(*arguments: Any, **options: Any) -> bytes | None:
            moments.append(now[0])
            return real_read(*arguments, **options)

        with mock.patch("scripts.stack.start_requests.read_small", side_effect=reading), self.assertRaises(start_requests.StarterError) as caught:
            folders.client(lambda: now[0], pause).ask("up", "batch", ("batch_worker",), 3)
        self.assertEqual(start_requests.MESSAGES["unknown"], str(caught.exception))
        self.assertEqual({"done"}, {json.loads(path.read_text())["code"] for path in folders.results.iterdir()}, "the starter wrote no result")
        self.assertEqual([0.0], moments, "the wait read the result at or after its deadline")

    def test_a_result_whose_read_ends_after_the_deadline_is_not_returned(self) -> None:
        folders = Folders(self)
        now = [0.0]

        def late(path: Path) -> str:
            folders.run()
            code = start_requests.result_code(path)
            now[0] = 9.0
            return str(code)

        with self.assertRaises(start_requests.StarterError) as caught:
            request = folders.write(up())
            folders.client(lambda: now[0], lambda _seconds: None).wait(request, lambda: late(folders.results / request.name), 3, 0.0)
        self.assertEqual(start_requests.MESSAGES["unknown"], str(caught.exception))
        self.assertEqual({"code": "done"}, folders.result())

    def test_the_wait_ends_at_its_deadline_and_never_pauses_past_it(self) -> None:
        folders = Folders(self)
        now = [0.0]
        pauses: list[float] = []

        def pause(seconds: float) -> None:
            pauses.append(seconds)
            now[0] += seconds

        with self.assertRaises(start_requests.StarterError):
            folders.client(lambda: now[0], pause).ask("up", "batch", ("batch_worker",), 2.5)
        self.assertEqual(2.5, sum(pauses))


def job(name: str = "record_load") -> dict[str, Any]:
    return {"action": "run", "one_off": name}


def job_input(arguments: list[str] | None = None, deadline: float = 30) -> dict[str, Any]:
    return {"arguments": ["--plan", "synthetic-plan"] if arguments is None else arguments, "deadline_seconds": deadline}


class JobFolders(Folders):
    """The folders of a one-off request: ``jobs`` holds the requests and ``inputs`` each request's arguments and deadline."""

    def __init__(self, test: unittest.TestCase) -> None:
        super().__init__(test)
        self.jobs = self.requests / start_requests.JOBS_FOLDER
        self.inputs = self.requests / start_requests.INPUTS_FOLDER
        for folder in (self.jobs, self.inputs):
            folder.mkdir()
        self.now = 0.0
        self.pauses: list[float] = []

    def waiting_client(self, pause: Callable[[str], None] | None = None) -> start_requests.StarterClient:
        """A client on a clock that only its own pauses move; ``pause`` gets the identifier of the request that still waits, if any."""

        def pausing(seconds: float) -> None:
            self.pauses.append(seconds)
            self.now += seconds
            for name in os.listdir(self.jobs):
                if pause is not None:
                    pause(name.removesuffix(".json"))

        return self.client(lambda: self.now, pausing)

    def answer(self, identifier: str, document: Any, output: bytes | None = None) -> None:
        """What a starter does with a request: take it and its input, then write the output and the result."""
        (self.jobs / f"{identifier}.json").unlink()
        (self.inputs / f"{identifier}.json").unlink()
        if output is not None:
            (self.results / f"{identifier}.out").write_bytes(output)
        (self.results / f"{identifier}.json").write_bytes(document if isinstance(document, bytes) else json.dumps(document).encode())


class JobProtocolTest(unittest.TestCase):
    """Owner decision of Dec 8 2026 (Q9 "A"): the one-offs start through the host starter. The failure modes listed before the code: a job request that
    names more than one job (an image, a service, a path, an extra key); arguments or a deadline of another form, without a bound or past the longest job
    deadline; a request that the starter can read before its input is whole; an input left behind for a request that was never sent or was taken back; a
    done result with no exit status or no output, an exit status on a refusal, a result or an output that is a link, too large or not text; a wait that is
    shorter than the job and its start and removal, or that has no end."""

    def test_a_job_request_holds_the_run_action_and_one_job_and_nothing_else(self) -> None:
        self.assertEqual("record_load", start_requests.parse_job_request(json.dumps(job()).encode()))
        bad: list[bytes] = [
            b"",
            b"\xff\xfe",
            b"[]",
            json.dumps(job() | {"arguments": []}).encode(),
            json.dumps(job() | {"image": "synthetic/image"}).encode(),
            json.dumps({"action": "run"}).encode(),
            json.dumps(job() | {"action": "up"}).encode(),
            json.dumps(job("../record_load")).encode(),
            json.dumps(job("record load")).encode(),
            json.dumps(job() | {"one_off": 7}).encode(),
            json.dumps(up()).encode(),
            json.dumps(job()).encode() + b" " * start_requests.MAX_REQUEST_BYTES,
            b'{"action": "run", "one_off": "silver_build", "one_off": "record_load"}',
        ]
        for data in bad:
            with self.subTest(data=data[:60]):
                self.assertIsNone(start_requests.parse_job_request(data))
        self.assertIsNone(start_requests.parse_request(json.dumps(job()).encode()), "a job request is read as a group request")

    def test_an_input_holds_the_arguments_and_a_bounded_deadline_and_nothing_else(self) -> None:
        self.assertEqual((("--plan", "synthetic-plan"), 30.0), start_requests.parse_input(json.dumps(job_input()).encode()))
        self.assertEqual(((), 86400.0), start_requests.parse_input(json.dumps(job_input([], 86400)).encode()))
        self.assertEqual(86400, start_requests.MAX_JOB_SECONDS, "the longest deadline is not the longest of the job's own settings")
        bad: list[bytes] = [
            b"",
            b"[]",
            json.dumps({"arguments": []}).encode(),
            json.dumps(job_input() | {"volume": "/srv/data:/data"}).encode(),
            json.dumps(job_input() | {"arguments": "--plan"}).encode(),
            json.dumps(job_input() | {"arguments": ["--plan", 7]}).encode(),
            json.dumps(job_input(["a\x00b"])).encode(),
            json.dumps(job_input(["x"] * (start_requests.MAX_ARGUMENTS + 1))).encode(),
            json.dumps(job_input(deadline=0)).encode(),
            json.dumps(job_input(deadline=-1)).encode(),
            json.dumps(job_input(deadline=start_requests.MAX_JOB_SECONDS + 1)).encode(),
            json.dumps(job_input() | {"deadline_seconds": True}).encode(),
            json.dumps(job_input() | {"deadline_seconds": "30"}).encode(),
            b'{"arguments": [], "deadline_seconds": NaN}',
            b'{"arguments": [], "deadline_seconds": Infinity}',
            b'{"arguments": [], "deadline_seconds": 60, "deadline_seconds": 30}',
            json.dumps(job_input()).encode() + b" " * start_requests.MAX_INPUT_BYTES,
        ]
        for data in bad:
            with self.subTest(data=data[:80]):
                self.assertIsNone(start_requests.parse_input(data))

    def test_a_deadline_too_large_for_a_float_refuses_that_request_and_the_batch_goes_on(self) -> None:
        """Round 1 of the Q9 review (M3)."""
        huge = json.dumps(job_input(deadline=10**400)).encode()
        folders = JobFolders(self)
        (folders.inputs / f"{IDENTIFIER}.json").write_bytes(huge)
        (folders.jobs / f"{IDENTIFIER}.json").write_text(json.dumps(job()))
        os.utime(folders.jobs / f"{IDENTIFIER}.json", (time.time() - 5, time.time() - 5))
        (folders.inputs / f"{'a' * 32}.json").write_text(json.dumps(job_input()))
        (folders.jobs / f"{'a' * 32}.json").write_text(json.dumps(job()))
        self.assertEqual(["request", "done"], host_starter.run_jobs_once(folders.requests, folders.results, folders.settings, folders.fake.steps()))
        self.assertIsNone(start_requests.parse_input(huge))
        with self.assertRaises(start_requests.StarterError):
            JobFolders(self).waiting_client().run("record_load", (), 10**400)

    def test_the_client_writes_the_whole_input_before_the_request_and_returns_the_exit_status_and_the_output(self) -> None:
        folders = JobFolders(self)
        written: list[tuple[Path, str]] = []
        real_write = write_new_file

        def write(path: Path, data: str, **options: Any) -> None:
            written.append((path, data))
            real_write(path, data, **options)

        client = folders.waiting_client(lambda identifier: folders.answer(identifier, {"code": "done", "exit": 3}, b"synthetic line\n"))
        with mock.patch("scripts.stack.start_requests.write_new_file", side_effect=write):
            result = client.run("record_load", ("--plan", "synthetic-plan"), 30)
        self.assertEqual(start_requests.OneOffResult("done", 3, "synthetic line\n"), result)
        (input_path, input_text), (request_path, request_text) = written
        self.assertEqual((folders.inputs, folders.jobs), (input_path.parent, request_path.parent))
        self.assertEqual(input_path.name, request_path.name)
        self.assertRegex(request_path.name, r"^[0-9a-f]{32}\.json$")
        self.assertEqual(job(), json.loads(request_text))
        self.assertEqual(job_input(), json.loads(input_text))
        self.assertEqual([], os.listdir(folders.ready), "a job request was put among the group requests")

    def test_a_refusal_code_returns_with_no_exit_status_and_no_output(self) -> None:
        for code in ("unknown_job", "slot_busy", "deadline", "not_removed", "failed", "stale", "request", "guard_mount", "guard_start"):
            with self.subTest(code=code):
                folders = JobFolders(self)
                client = folders.waiting_client(functools.partial(folders.answer, document={"code": code}))
                self.assertEqual(start_requests.OneOffResult(code, None, ""), client.run("record_load", (), 30))

    def test_the_client_sends_no_job_request_of_another_form(self) -> None:
        folders = JobFolders(self)
        client = folders.waiting_client()
        cases: list[tuple[Any, Any, Any]] = [
            ("../x", (), 30),
            ("record_load", ("a\x00b",), 30),
            ("record_load", (7,), 30),
            ("record_load", (), 0),
            ("record_load", (), float("nan")),
            ("record_load", (), start_requests.MAX_JOB_SECONDS + 1),
            ("record_load", ("x" * start_requests.MAX_INPUT_BYTES,), 30),
        ]
        for name, arguments, deadline in cases:
            with self.subTest(name=name, deadline=deadline), self.assertRaises(start_requests.StarterError) as caught:
                client.run(name, arguments, deadline)
            self.assertEqual(start_requests.MESSAGES["job_request"], str(caught.exception))
        self.assertEqual(([], []), (os.listdir(folders.jobs), os.listdir(folders.inputs)))

    def test_a_job_request_that_cannot_be_written_leaves_no_input_behind(self) -> None:
        folders = JobFolders(self)
        folders.jobs.rmdir()
        with self.assertRaises(start_requests.StarterError) as caught:
            folders.client(time.monotonic, lambda _seconds: None).run("record_load", (), 30)
        self.assertEqual(start_requests.MESSAGES["write"], str(caught.exception))
        self.assertEqual([], os.listdir(folders.inputs))

    def test_a_job_result_or_output_of_another_form_is_a_fixed_refusal_that_shows_none_of_it(self) -> None:
        planted = "synthetic-planted-result-5b1c"
        done = {"code": "done", "exit": 0}

        def linked_output(folders: JobFolders, identifier: str) -> None:
            (folders.root / "elsewhere.out").write_text(planted)
            (folders.results / f"{identifier}.out").symlink_to(folders.root / "elsewhere.out")
            folders.answer(identifier, done)

        forms: dict[str, tuple[Any, bytes | None]] = {
            "no exit": ({"code": "done"}, planted.encode()),
            "boolean exit": ({"code": "done", "exit": False}, planted.encode()),
            "text exit": ({"code": "done", "exit": "0"}, planted.encode()),
            "large exit": ({"code": "done", "exit": 256}, planted.encode()),
            "negative exit": ({"code": "done", "exit": -1}, planted.encode()),
            "extra key": ({**done, "detail": planted}, planted.encode()),
            "exit on a refusal": ({"code": "failed", "exit": 0}, None),
            "unknown code": ({"code": planted}, None),
            "not json": (planted.encode(), None),
            "repeated code": (b'{"code": "failed", "code": "done", "exit": 0}', planted.encode()),
            "repeated exit": (b'{"code": "done", "exit": 1, "exit": 0}', planted.encode()),
            "no output": (done, None),
            "large output": (done, b"x" * (start_requests.MAX_OUTPUT_BYTES + 1)),
            "not text": (done, b"\xff\xfe" + planted.encode()),
        }
        cases: list[tuple[str, Callable[[JobFolders, str], None]]] = [
            (label, functools.partial(JobFolders.answer, document=document, output=output)) for label, (document, output) in forms.items()
        ]
        for label, answer in [*cases, ("linked output", linked_output)]:
            with self.subTest(label):
                folders = JobFolders(self)
                client = folders.waiting_client(functools.partial(answer, folders))
                with self.assertRaises(start_requests.StarterError) as caught:
                    client.run("record_load", (), 30)
                self.assertEqual(start_requests.MESSAGES["result"], str(caught.exception))
                self.assertNotIn(planted, str(caught.exception))

    def test_a_job_request_that_was_not_taken_is_taken_back_with_its_input_after_the_deadline_and_the_margin(self) -> None:
        folders = JobFolders(self)
        with self.assertRaises(start_requests.StarterError) as caught:
            folders.waiting_client().run("record_load", (), 30)
        self.assertEqual(start_requests.MESSAGES["not_taken"], str(caught.exception))
        self.assertEqual(([], []), (os.listdir(folders.jobs), os.listdir(folders.inputs)))
        self.assertEqual(30 + start_requests.JOB_MARGIN_SECONDS, sum(folders.pauses))
        self.assertGreater(start_requests.JOB_MARGIN_SECONDS, start_requests.STALE_SECONDS, "the wait ends before a queued request is stale")

    def test_a_job_request_that_was_taken_and_has_no_result_has_an_unknown_outcome(self) -> None:
        folders = JobFolders(self)
        client = folders.waiting_client(lambda identifier: (folders.jobs / f"{identifier}.json").unlink())
        with self.assertRaises(start_requests.StarterError) as caught:
            client.run("record_load", (), 30)
        self.assertEqual(start_requests.MESSAGES["unknown"], str(caught.exception))
        self.assertEqual(1, len(os.listdir(folders.inputs)), "the client removed the input of a request that the starter holds")


class StarterTest(unittest.TestCase):
    def test_a_start_request_runs_the_guarded_start_of_its_group_once_and_writes_done(self) -> None:
        folders = Folders(self)
        folders.write(up())
        self.assertEqual(["done"], folders.run())
        self.assertEqual([("batch", ("batch_helper", "batch_worker"))], folders.fake.starts)
        self.assertEqual({"code": "done"}, folders.result())
        self.assertEqual([[]], folders.fake.seen_ready, "the request was still in the ready folder while it ran, so it could run twice")
        self.assertEqual([], folders.run(), "a request ran twice")

    def test_a_result_is_written_whole_by_the_shared_helper_for_the_result_folder_s_group_alone(self) -> None:
        folders = Folders(self)
        folders.write(up())
        written: list[tuple[Path, str, dict[str, Any]]] = []
        real_write = write_new_file

        def write(path: Path, data: str, **options: Any) -> None:
            written.append((path, data, options))
            real_write(path, data, **options)

        with mock.patch("scripts.stack.host_starter.write_new_file", side_effect=write):
            folders.run()
        self.assertEqual([(folders.results / f"{IDENTIFIER}.json", json.dumps({"code": "done"}), {"mode": 0o640})], written)
        status = (folders.results / f"{IDENTIFIER}.json").lstat()
        self.assertEqual((0o640, folders.results.stat().st_gid), (stat.S_IMODE(status.st_mode), status.st_gid))

    def test_a_stop_request_keeps_the_named_services_of_its_group(self) -> None:
        folders = Folders(self)
        folders.write(down(keep=["batch_worker"]))
        self.assertEqual(["done"], folders.run())
        self.assertEqual([("batch", ("batch_worker",))], folders.fake.stops)

    def test_a_request_outside_the_fixed_list_is_refused_and_runs_nothing(self) -> None:
        cases = [
            (up("training"), "unknown_group"),
            (up(only=["batch_worker", "postgres"]), "request"),
            (up("ingestion", only=["ingest_gateway", "airbyte_worker"]), "request"),
            (up() | {"keep": []}, "request"),
            (down(keep=["postgres"]), "request"),
            (down(keep=["airbyte_worker"]), "request"),
            (down("ingestion", keep=["batch_worker"]), "request"),
            (up() | {"image": "synthetic/image"}, "request"),
            (down("supporting"), "always_on"),
        ]
        for document, code in cases:
            with self.subTest(document=document):
                folders = Folders(self)
                folders.write(document)
                self.assertEqual([code], folders.run())
                self.assertEqual(([], []), (folders.fake.starts, folders.fake.stops))
                self.assertEqual({"code": code}, folders.result())

    def test_a_start_names_exactly_the_services_of_its_request_and_fails_when_a_gate_of_the_host_leaves_one_out(self) -> None:
        """The caller waits for and accounts for the services that it named, so the starter adds none (AIStor, once its step recorded a start) and never
        reports ``done`` for a start without one of them."""
        both, trino = ("aistor", "postgres"), "  trino:\n    runtime: compose\n    group: supporting\n    memory_limit_mib: 512\n"
        for record, only, code, starts in (
            ("started\n", ("postgres",), "done", [("postgres",)]),
            ("started\n", both, "done", [both]),
            ("started\n", ("postgres", "aistor"), "done", [both]),
            ("skipped\n", ("postgres",), "done", [("postgres",)]),
            (None, ("postgres",), "done", [("postgres",)]),
            ("skipped\n", both, "failed", []),
            (None, both, "failed", []),
            ("started\n", ("postgres", "trino"), "failed", []),
        ):
            with self.subTest(record=record, only=only):
                folders = Folders(self)
                (folders.compose / "limits.yml").write_text(LICENSED + trino)
                if record is not None:
                    (folders.compose / "aistor.state").write_text(record)
                folders.write(up("supporting", only=list(only)))
                self.assertEqual([code], folders.run())
                self.assertEqual([("supporting", services) for services in starts], folders.fake.starts)

    def test_a_spark_group_is_refused_before_any_step(self) -> None:
        folders = Folders(self)
        (folders.compose / "limits.yml").write_text(GOOD + "  spark_records:\n    runtime: compose\n    group: batch_records\n    memory_limit_mib: 512\n")
        folders.write(up("batch_records", only=["spark_records"]))
        self.assertEqual(["spark_group"], folders.run())
        self.assertEqual([], folders.fake.starts)

    def test_a_guard_refusal_is_its_code_and_a_failed_step_is_a_fixed_code(self) -> None:
        for document, error, code in (
            (up(), refusal("mount"), "guard_mount"),
            (up(), GroupError("synthetic-planted-group-text"), "failed"),
            (down(), GroupError("synthetic-planted-group-text"), "stop"),
            (up(), RuntimeError("synthetic-planted-runtime-text"), "failed"),
        ):
            with self.subTest(code=code, error=type(error).__name__):
                folders = Folders(self)
                folders.fake.error = error
                folders.write(document)
                self.assertEqual([code], folders.run())
                self.assertEqual({"code": code}, folders.result())

    def test_a_stop_that_was_sent_and_not_confirmed_has_a_code_of_its_own_and_only_a_stop_has_it(self) -> None:
        for request, codes, expected in (
            (down(), (Refusal.GROUP_SERVICE_NOT_STOPPED,), "stop_not_confirmed"),
            (down(), (), "stop"),
            (up(), (Refusal.GROUP_SERVICE_NOT_STOPPED,), "failed"),
        ):
            with self.subTest(action=request["action"], codes=codes):
                folders = Folders(self)
                folders.fake.error = GroupError("group batch: a planted error")
                if codes:
                    folders.fake.error = GroupError("group batch: a planted error").coded(*codes)
                folders.write(request)
                self.assertEqual([expected], folders.run())
                self.assertEqual({"code": expected}, folders.result())

    def test_an_error_in_one_request_does_not_stop_the_next(self) -> None:
        folders = Folders(self)
        folders.fake.error = RuntimeError("synthetic-planted-runtime-text")
        folders.write(up(), name=f"{'a' * 32}.json", age=2)
        folders.write(up(), name=f"{'b' * 32}.json", age=1)
        self.assertEqual(["failed", "failed"], folders.run())
        self.assertEqual(2, len(folders.fake.starts))

    def test_an_entry_that_is_not_a_whole_request_file_is_removed_and_runs_nothing(self) -> None:
        folders = Folders(self)
        folders.write(up(), name="not-a-request.json")
        folders.write(up(), name=f"{IDENTIFIER.upper()}.json")
        folders.write(json.dumps(up()).encode() + b" " * start_requests.MAX_REQUEST_BYTES, name=f"{'c' * 32}.json")
        (folders.root / "target.json").write_text(json.dumps(up()))
        (folders.ready / f"{'d' * 32}.json").symlink_to(folders.root / "target.json")
        (folders.ready / f"{'e' * 32}.json").mkdir()
        (folders.ready / f"{'e' * 32}.json" / "inner.json").write_text("{}")
        codes = folders.run()
        self.assertEqual(["request", "request", "request"], codes)
        self.assertEqual([], os.listdir(folders.ready))
        self.assertTrue((folders.root / "target.json").exists(), "the starter followed a link out of the ready folder")
        self.assertEqual(sorted(f"{letter * 32}.json" for letter in "cde"), sorted(os.listdir(folders.results)))
        self.assertEqual([], folders.fake.starts)

    def test_a_request_taken_back_between_the_starter_s_read_and_its_removal_runs_nothing(self) -> None:
        """The caller that removes its request is told that nothing ran, so a request that is gone at the starter's own removal never runs."""
        for document in (up(), down()):
            with self.subTest(action=document["action"]):
                folders = Folders(self)
                folders.write(document, name=f"{'a' * 32}.json", age=2)
                folders.write(up(), name=f"{'b' * 32}.json", age=1)
                with taken_back_after_the_read(folders.ready, f"{'a' * 32}.json"):
                    self.assertEqual(["done"], folders.run())
                self.assertEqual(([("batch", ("batch_helper", "batch_worker"))], []), (folders.fake.starts, folders.fake.stops))
                self.assertEqual([f"{'b' * 32}.json"], os.listdir(folders.results), "a result was written for a request that was taken back")

    def test_a_group_result_that_cannot_be_published_is_not_reported_done(self) -> None:
        folders = Folders(self)
        folders.write(up())
        log: list[str] = []
        with unwritable_results(folders):
            self.assertEqual(["failed"], host_starter.run_once(folders.requests, folders.results, folders.settings, folders.fake.steps(), log.append))
        self.assertNotIn(f"request {IDENTIFIER}: done", log)

    def test_a_linked_request_folder_is_refused_and_nothing_behind_the_link_is_read_or_removed(self) -> None:
        """Round 1 of the Q9 review (H5): the code location can write the request folder, and the starter runs as root."""
        for name in (start_requests.READY_FOLDER, start_requests.JOBS_FOLDER, start_requests.INPUTS_FOLDER, "requests"):
            with self.subTest(name):
                folders = JobFolders(self)
                run = host_starter.run_once if name == start_requests.READY_FOLDER else host_starter.run_jobs_once
                elsewhere = folders.root / "elsewhere"
                if name == "requests":
                    folders.requests.rename(elsewhere)
                    folders.requests.symlink_to(elsewhere, target_is_directory=True)
                    behind = elsewhere / start_requests.JOBS_FOLDER
                else:
                    elsewhere.mkdir()
                    (folders.requests / name).rmdir()
                    (folders.requests / name).symlink_to(elsewhere, target_is_directory=True)
                    behind = elsewhere
                (behind / f"{IDENTIFIER}.json").write_text(json.dumps(down() if name == start_requests.READY_FOLDER else job()))
                os.utime(behind / f"{IDENTIFIER}.json", (1, 1))
                if name == start_requests.INPUTS_FOLDER:
                    (folders.jobs / f"{'a' * 32}.json").write_text(json.dumps(job()))
                before = sorted(path.name for path in behind.iterdir())
                with self.assertRaises(OSError):
                    run(folders.requests, folders.results, folders.settings, folders.fake.steps())
                self.assertEqual(before, sorted(path.name for path in behind.iterdir()))
                self.assertEqual(([], [], []), (folders.fake.starts, folders.fake.stops, folders.fake.runs))

    def test_a_folder_that_a_link_replaces_during_a_run_leads_the_starter_nowhere_else(self) -> None:
        folders = Folders(self)
        folders.write(up(), name=f"{'a' * 32}.json", age=2)
        folders.write(up(), name=f"{'b' * 32}.json", age=1)
        elsewhere = folders.root / "elsewhere"
        elsewhere.mkdir()
        (elsewhere / f"{'b' * 32}.json").write_text("not a request of this folder")

        def swap(*_arguments: object) -> None:
            if not folders.ready.is_symlink():
                folders.ready.rename(folders.root / "moved")
                folders.ready.symlink_to(elsewhere, target_is_directory=True)

        steps = host_starter.Steps(start=swap, stop=folders.fake.stop, one_off=folders.fake.one_off)
        self.assertEqual(["done", "done"], host_starter.run_once(folders.requests, folders.results, folders.settings, steps))
        self.assertEqual("not a request of this folder", (elsewhere / f"{'b' * 32}.json").read_text())
        self.assertEqual([], os.listdir(folders.root / "moved"))

    def test_a_result_and_its_output_expire_together_by_the_result_s_age(self) -> None:
        """Round 1 of the Q9 review (L1): the output is written before the result, so it is the older of the two."""
        folders = Folders(self)
        now = time.time()
        old, young = now - host_starter.RESULT_KEEP_SECONDS - 5, now - host_starter.RESULT_KEEP_SECONDS + 5
        files = {
            f"{'a' * 32}.out": old,
            f"{'a' * 32}.json": young,
            f"{'b' * 32}.out": old,
            f"{'b' * 32}.json": old,
            f"{'c' * 32}.out": old,
            f"{'d' * 32}.out": young,
        }
        for name, moment in files.items():
            (folders.results / name).write_text("{}")
            os.utime(folders.results / name, (moment, moment))
        folders.run()
        self.assertEqual([f"{'a' * 32}.json", f"{'a' * 32}.out", f"{'d' * 32}.out"], sorted(os.listdir(folders.results)))

    def test_a_lock_that_first_becomes_free_at_the_deadline_is_not_taken(self) -> None:
        folders = Folders(self)
        now = [0.0]

        def pause(seconds: float) -> None:
            now[0] += seconds

        def flock(_descriptor: int, _operation: int) -> None:
            if now[0] < 1:
                raise BlockingIOError

        with (
            mock.patch("scripts.stack.host_starter.GUARD_LOCK_SECONDS", 1),
            mock.patch("scripts.stack.host_starter.time.monotonic", side_effect=lambda: now[0]),
            mock.patch("scripts.stack.host_starter.time.sleep", side_effect=pause),
            mock.patch("scripts.stack.host_starter.fcntl.flock", side_effect=flock),
            self.assertRaises(GroupError),
            host_starter.guard_lock(folders.root / host_starter.GUARD_LOCK_NAME),
        ):
            self.fail("a lock that first became free at the deadline admitted a start")

    def test_a_request_older_than_any_caller_waits_is_refused_as_stale(self) -> None:
        folders = Folders(self)
        folders.write(up(), age=start_requests.STALE_SECONDS + 5)
        self.assertEqual(["stale"], folders.run())
        self.assertEqual([], folders.fake.starts)

    def test_a_request_still_being_written_is_left_alone_and_an_old_part_or_an_old_result_is_removed(self) -> None:
        folders = Folders(self)
        old = time.time() - start_requests.PART_SECONDS - 5
        (folders.ready / ".aaaaaaaa.part").write_text("{")
        os.utime(folders.ready / ".aaaaaaaa.part", (old, old))
        (folders.ready / ".bbbbbbbb.part").write_text("{")
        very_old = time.time() - host_starter.RESULT_KEEP_SECONDS - 5
        for name in (f"{'a' * 32}.json", ".cccccccc.part"):
            (folders.results / name).write_text("{}")
            os.utime(folders.results / name, (very_old, very_old))
        (folders.results / f"{'b' * 32}.json").write_text("{}")
        self.assertEqual([], folders.run())
        self.assertEqual([".bbbbbbbb.part"], os.listdir(folders.ready))
        self.assertEqual([f"{'b' * 32}.json"], os.listdir(folders.results))
        self.assertEqual([], folders.fake.starts)

    def test_the_command_refuses_to_run_where_the_request_folders_are_set_and_runs_the_folder_otherwise(self) -> None:
        folders = Folders(self)
        folders.write(up())
        both = {start_requests.REQUESTS_VARIABLE: str(folders.requests), start_requests.RESULTS_VARIABLE: str(folders.results)}
        arguments = ["--requests", str(folders.requests), "--results", str(folders.results)]
        stack = {"STACK_COMPOSE_DIRECTORY": str(folders.compose), "COMPOSE_PROJECT_NAME": "stack_project"}
        steps = mock.patch("scripts.stack.host_starter.host_steps", return_value=folders.fake.steps())
        with mock.patch.dict(os.environ, both | stack, clear=True), steps, mock.patch("sys.stderr"):
            self.assertEqual(1, host_starter.main(arguments))
        self.assertEqual([], folders.fake.starts)
        with mock.patch.dict(os.environ, stack, clear=True), steps, mock.patch("sys.stdout"):
            self.assertEqual(0, host_starter.main(arguments))
        self.assertEqual([("batch", ("batch_helper", "batch_worker"))], folders.fake.starts)

    def test_every_code_the_starter_writes_is_in_the_closed_list(self) -> None:
        groups = {"done", "request", "unknown_group", "spark_group", "always_on", "stale", "stop", "stop_not_confirmed", "failed"}
        jobs = {"unknown_job", "slot_busy", "deadline", "not_removed"}
        self.assertEqual(groups | jobs | {f"guard_{code}" for code in MESSAGES}, set(start_requests.RESULT_CODES))


def code_starter(code: str) -> Any:
    starter = mock.Mock(spec=start_requests.StarterClient)
    starter.ask.return_value = code
    return starter


class GroupRouteTest(unittest.TestCase):
    """The code location starts and stops no Compose service itself: with the request folders set, every start and stop of a group is a request."""

    def setUp(self) -> None:
        self.limits = parse_limits(GOOD)
        self.group = find_group(self.limits, "batch")

    def settings(self, starter: Any) -> Settings:
        return Settings(compose_directory=Path("/stack/compose"), project="stack_project", starter=starter)

    def test_a_start_asks_the_starter_and_runs_no_guard_or_docker_here_then_waits_for_health(self) -> None:
        starter = code_starter("done")
        with (
            mock.patch("scripts.stack.groups.start") as guard,
            mock.patch("scripts.stack.groups.docker") as docker,
            mock.patch("scripts.stack.groups.read_states", return_value={}),
            mock.patch("scripts.stack.groups.wait_ready") as wait,
        ):
            start_compose(self.settings(starter), self.limits, self.group, 5, lambda _text: None)
        self.assertEqual((0, 0, 1), (guard.call_count, docker.call_count, wait.call_count))
        (action, group, only, deadline), _ = starter.ask.call_args
        self.assertEqual(("up", "batch", ("batch_helper", "batch_worker")), (action, group, only))
        self.assertGreater(deadline, 5)

    def test_a_stop_asks_the_starter_with_the_group_s_own_services_to_keep_and_runs_no_docker_stop_here(self) -> None:
        starter = code_starter("done")
        alive = {name: mock.Mock(state="running") for name in ("batch_worker", "batch_helper", "postgres")}
        after = {name: mock.Mock(state="exited") for name in alive}
        with (
            mock.patch("scripts.stack.groups.docker") as docker,
            mock.patch("scripts.stack.groups.read_states", side_effect=[alive, after]),
        ):
            stopped = stop_compose(self.settings(starter), self.limits, self.group, ("postgres", "batch_worker"), lambda _text: None)
        self.assertEqual(0, docker.call_count)
        (action, group, keep, _deadline), _ = starter.ask.call_args
        self.assertEqual(("down", "batch", ("batch_worker",)), (action, group, keep))
        self.assertEqual(("batch_helper",), stopped)

    def test_each_refusal_of_the_starter_is_a_fixed_group_error(self) -> None:
        for code, kind, text in (
            ("guard_environment", GuardRefused, str(refusal("environment"))),
            ("spark_group", SparkGroupRefused, "Spark group"),
            ("unknown_group", GroupError, "unknown_group"),
            ("failed", GroupError, "failed"),
        ):
            with (
                self.subTest(code=code),
                mock.patch("scripts.stack.groups.read_states", return_value={}),
                mock.patch("scripts.stack.groups.wait_ready"),
                self.assertRaises(kind) as caught,
            ):
                start_compose(self.settings(code_starter(code)), self.limits, self.group, 5, lambda _text: None)
            self.assertIn(text, str(caught.exception))

    def test_a_starter_that_gives_no_result_is_a_fixed_group_error(self) -> None:
        starter = mock.Mock(spec=start_requests.StarterClient)
        starter.ask.side_effect = start_requests.StarterError(start_requests.MESSAGES["not_taken"])
        with mock.patch("scripts.stack.groups.read_states", return_value={}), self.assertRaises(GroupError) as caught:
            start_compose(self.settings(starter), self.limits, self.group, 5, lambda _text: None)
        self.assertIn(start_requests.MESSAGES["not_taken"], str(caught.exception))

    def test_the_settings_take_the_starter_from_both_folders_and_refuse_one_alone(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "limits.yml").write_text(GOOD)
            both = {start_requests.REQUESTS_VARIABLE: "/run/start/requests", start_requests.RESULTS_VARIABLE: "/run/start/results"}
            with mock.patch.dict(os.environ, both, clear=True):
                found = settings_from_environment(folder, "stack_project")
            starter: Any = found.starter
            self.assertEqual((Path("/run/start/requests"), Path("/run/start/results")), (starter.requests, starter.results))
            with mock.patch.dict(os.environ, {}, clear=True):
                self.assertIsNone(settings_from_environment(folder, "stack_project").starter)
            for name in both:
                with mock.patch.dict(os.environ, {name: both[name]}, clear=True), self.assertRaisesRegex(GroupError, "both"):
                    settings_from_environment(folder, "stack_project")


class StopThroughTheStarterTest(unittest.TestCase):
    """The owner's rule that a run never stops what it did not create: the group resource keeps the services that ran before the run, and the stop that
    the host starter runs for it leaves them untouched. The code location's stop, the client, the request files and the starter are the tracked ones; only
    the engine is a stand-in."""

    def test_a_service_that_ran_before_the_run_is_left_running_by_the_stop_that_the_starter_runs(self) -> None:
        folders = Folders(self)
        engine = {name: "running" for name in ("batch_helper", "batch_worker", "postgres")}
        stopped_words: list[list[str]] = []

        def states(*_arguments: object, **_keywords: object) -> dict[str, ServiceState]:
            return {name: ServiceState(name, state, "none", 0, False, 0) for name, state in engine.items()}

        def docker(arguments: list[str], **_keywords: object) -> str:
            names = arguments[arguments.index("stop") + 3 :]
            stopped_words.append(names)
            for name in names:
                engine[name] = "exited"
            return ""

        def pause(_seconds: float) -> None:
            steps = host_starter.host_steps(lambda _text: None, folders.root / host_starter.GUARD_LOCK_NAME)
            host_starter.run_once(folders.requests, folders.results, folders.settings, steps)

        starter = folders.client(iter(range(1000)).__next__, pause)
        code_location = Settings(compose_directory=folders.compose, project="stack_project", starter=starter)
        before = ("batch_helper", "postgres")
        with mock.patch("scripts.stack.groups.read_states", side_effect=states), mock.patch("scripts.stack.groups.docker", side_effect=docker):
            stopped = stop_group(code_location, "batch", keep=before)
        self.assertEqual(("batch_worker",), stopped)
        self.assertEqual([["batch_worker"]], stopped_words, "the stop that the host ran named a service that was running before the run")
        self.assertEqual({"batch_helper": "running", "batch_worker": "exited", "postgres": "running"}, engine)

    def test_a_service_that_still_runs_after_the_stop_reaches_the_code_location_as_a_stop_that_is_not_confirmed(self) -> None:
        folders = Folders(self)
        running = {name: ServiceState(name, "running", "none", 0, False, 0) for name in ("batch_helper", "batch_worker")}

        def pause(_seconds: float) -> None:
            steps = host_starter.host_steps(lambda _text: None, folders.root / host_starter.GUARD_LOCK_NAME)
            host_starter.run_once(folders.requests, folders.results, folders.settings, steps)

        starter = folders.client(iter(range(1000)).__next__, pause)
        code_location = Settings(compose_directory=folders.compose, project="stack_project", starter=starter)
        with (
            mock.patch("scripts.stack.groups.read_states", return_value=running),
            mock.patch("scripts.stack.groups.docker", return_value=""),
            self.assertRaises(GroupError) as caught,
        ):
            stop_group(code_location, "batch")
        self.assertEqual((Refusal.GROUP_SERVICE_NOT_STOPPED,), caught.exception.refusal_codes)
        self.assertEqual([{"code": "stop_not_confirmed"}], [json.loads(path.read_text()) for path in folders.results.iterdir()])


SPARK_LIMITS = GOOD + "  spark_records:\n    runtime: compose\n    group: batch_records\n    memory_limit_mib: 512\n"
SPARK_FILE = """services:
  spark_records:
    image: example.invalid/spark:1
    environment:
      SPARK_WORKLOAD: records
"""
OTHER_ID = "d" * 64
JOB_LOGS = "synthetic result line\n"


class SparkCase(Case):
    """The created-check case with one batch Spark service, whose container mounts the project's shared input volume read-only at ``/run/one_off``."""

    def __init__(self, folder: Path) -> None:
        super().__init__(folder)
        self.input_folder = folder / "input_volume"
        self.input_folder.mkdir()
        self.volume_changes: dict[str, Any] = {}
        (self.compose / "compose.yml").write_text(f"name: {PROJECT}\ninclude:\n  - services/spark_records.yml\n")
        (self.compose / "services" / "alpha.yml").unlink()
        (self.compose / "services" / "spark_records.yml").write_text(SPARK_FILE)
        (self.compose / "limits.yml").write_text(SPARK_LIMITS)
        (self.compose / "limits.env").write_text(render_environment(parse_limits(SPARK_LIMITS)))
        mount = {"type": "volume", "source": "one_off_input", "target": "/run/one_off", "read_only": True}
        self.model = {
            "services": {"spark_records": {"image": "example.invalid/spark:1", "volumes": [mount]}},
            "volumes": {"one_off_input": {"name": f"{PROJECT}_one_off_input"}},
        }
        container = self.container("spark_records")
        container["Config"]["Env"] = [*IMAGE_ENV, "SPARK_WORKLOAD=records"]
        container["Mounts"] = [
            {"Type": "volume", "Name": f"{PROJECT}_one_off_input", "Source": str(self.input_folder), "Destination": "/run/one_off", "RW": False}
        ]
        self.created = {"spark_records": container}
        self.engine = JobEngine(self)

    def volume(self, name: str) -> dict[str, Any]:
        """Any volume of the project or of its trial is a plain local one of that project, so a check of a volume's name is the starter's own."""
        project = f"{PROJECT}-guardtrial" if name.startswith(f"{PROJECT}-guardtrial_") else PROJECT
        found = {"Name": name, "Driver": "local", "Options": None, "Labels": {"com.docker.compose.project": project}}
        return found | {"Mountpoint": str(self.input_folder)} | self.volume_changes


class JobEngine(Engine):
    """The stand-in engine with what a one-off needs: names, the rename, the wait, the logs, the stop and the removal by ID."""

    case: SparkCase

    def __init__(self, case: SparkCase) -> None:
        super().__init__(case)
        self.names: dict[str, str] = {}
        self.alive: set[str] = set()
        self.exit_text: str | None = "0\n"
        self.on_wait: Callable[[], None] = lambda: None
        self.on_rename: Callable[[], None] = lambda: None
        self.on_stop: Callable[[], None] = lambda: None
        self.logs = (0, JOB_LOGS, "synthetic log of the job's standard error\n")
        self.waits: list[tuple[str, float]] = []
        self.stopped: list[str] = []
        self.failing_rm = False
        # The first words of the calls that raise, as a Docker client whose process group cannot be ended does.
        self.raising: set[str] = set()
        # What the engine held when the job's container started: its name and the input file's text.
        self.at_start: list[tuple[str, str]] = []
        self.input_modes: list[int] = []

    def hold_slot(self) -> None:
        other = {"Config": {"Labels": {"com.docker.compose.project": "other"}}, "Id": OTHER_ID, "State": {"Status": "running"}}
        self.containers[OTHER_ID] = other
        self.names[OTHER_ID] = SLOT_NAME

    def docker(self, words: list[str], data: str | None) -> tuple[int, str, str]:
        # Only a call that names the job's own container or filters by an ID: the guard's trial removes its containers with other words.
        named = bool(set(words) & set(self.of_project())) or any(word.startswith("id=") for word in words)
        if words[0] in self.raising and named:
            raise RuntimeError("a planted error of the client")
        if words[:2] == ["container", "ls"]:
            return 0, "".join(f"{key}|{self.containers[key]['State']['Status']}|\n" for key, name in self.names.items() if name == SLOT_NAME), ""
        if words[:1] == ["rename"]:
            self.on_rename()
            identifier, name = words[words.index("--") + 1 :]
            if name in self.names.values():
                return 1, "", "the name is already in use"
            self.names[identifier] = name
            return 0, "", ""
        if words[:1] == ["start"]:
            for identifier in words[words.index("--") + 1 :]:
                path = self.case.input_folder / "input.json"
                self.at_start.append((self.names.get(identifier, ""), path.read_text() if path.exists() else ""))
                if path.exists():
                    self.input_modes.append(stat.S_IMODE(path.lstat().st_mode))
                self.containers[identifier]["State"]["Status"] = "running"
        if words[:1] == ["logs"]:
            return self.logs
        if words[:1] == ["stop"]:
            self.on_stop()
            self.stopped.extend(words[words.index("--") + 1 :])
            return 0, "", ""
        if words[:1] == ["rm"]:
            if self.failing_rm and set(words) & set(self.of_project()):
                return 1, "", "the removal failed"
            for identifier in words[words.index("--") + 1 :]:
                self.names.pop(identifier, None)
        if words[:1] == ["ps"] and any(word.startswith("id=") for word in words):
            wanted = next(word.removeprefix("id=") for word in words if word.startswith("id="))
            return 0, f"{wanted}\n" if wanted in self.containers else "", ""
        return super().docker(words, data)

    def wait(self, arguments: list[str], seconds: float) -> str | None:
        self.waits.append((arguments[-1], seconds))
        self.on_wait()
        return self.exit_text

    def one_off_engine(self) -> host_starter.OneOffEngine:
        return host_starter.OneOffEngine(run=self, wait=self.wait, running=lambda _settings, _limits: frozenset(self.alive))

    def of_project(self) -> list[str]:
        return [key for key, value in self.containers.items() if value["Config"]["Labels"].get("com.docker.compose.project") == PROJECT]


def unwritable_results(folders: Folders) -> Any:
    """The result file of a request cannot be written, as with a full disk; its output can."""

    def writing(path: Path, data: str, **options: Any) -> None:
        if path.parent == folders.results and path.suffix == ".json":
            raise ClosedInputError(Notice(Code.OUTPUT_FOLDER))
        write_new_file(path, data, **options)

    return mock.patch("scripts.stack.host_starter.write_new_file", side_effect=writing)


def taken_back_after_the_read(folder: Path, name: str) -> Any:
    """The starter's read, after which the caller of the request ``name`` in ``folder`` takes it back, before the starter removes it."""
    read = start_requests.read_small
    inode = folder.stat().st_ino

    def reading(path: Any, limit: int, **options: Any) -> bytes | None:
        data = read(path, limit, **options)
        within = os.fstat(options["dir_fd"]).st_ino if "dir_fd" in options else Path(path).parent.stat().st_ino
        if Path(path).name == name and within == inode:
            (folder / name).unlink()
        return data

    return mock.patch("scripts.stack.host_starter.read_small", side_effect=reading)


def held(path: Path) -> bool:
    """Whether another holder has the lock of ``path`` now."""
    with path.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False


class OneOffRunTest(unittest.TestCase):
    """The starter runs a job request through the guard in the one Spark slot. The failure modes listed before the code: a job with no batch service; a
    second Spark job beside a running one, also one that takes the slot between the check and the claim; an input written before the slot is this job's, or
    left after the job, so that a later start of the service runs it again; a job that never ends; a container left in any ending, also a stop of the starter;
    a removal that is not proven; an exit status or output that is not the job's; standard error or an argument in a result or a log; a request of another
    folder, form or age that runs."""

    def setUp(self) -> None:
        scratch = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(scratch.cleanup)
        self.case = SparkCase(Path(scratch.name))
        self.addCleanup(self.case.close)
        self.engine: JobEngine = self.case.engine  # type: ignore[assignment]
        self.folders = JobFolders(self)
        self.settings = Settings(compose_directory=self.case.compose, project=PROJECT)
        self.log: list[str] = []
        self.lock = self.folders.root / host_starter.GUARD_LOCK_NAME
        environment = mock.patch.dict(os.environ, {"PATH": str(self.case.folder), "DOCKER_HOST": DAEMON})
        environment.start()
        self.addCleanup(environment.stop)

    def send(self, name: str = "record_load", identifier: str = IDENTIFIER, document: Any = None, age: float = 0.0) -> None:
        (self.folders.inputs / f"{identifier}.json").write_text(json.dumps(job_input(deadline=40) if document is None else document))
        path = self.folders.jobs / f"{identifier}.json"
        path.write_text(json.dumps(job(name)))
        if age:
            os.utime(path, (time.time() - age, time.time() - age))

    def steps(self) -> host_starter.Steps:
        return host_starter.host_steps(self.log.append, self.lock, self.engine.one_off_engine())

    def run_jobs(self) -> list[str]:
        return host_starter.run_jobs_once(self.folders.requests, self.folders.results, self.settings, self.steps(), self.log.append)

    def assert_nothing_left(self) -> None:
        self.assertEqual([], self.engine.of_project(), "a container of the job is left")
        self.assertEqual([], os.listdir(self.case.input_folder), "the input is left for a later start to run")
        self.assertEqual(([], []), (os.listdir(self.folders.jobs), os.listdir(self.folders.inputs)))

    def assert_ends(self, code: str, started: bool) -> None:
        self.assertEqual([code], self.run_jobs())
        self.assertEqual({"code": code}, self.folders.result())
        self.assertEqual([f"{IDENTIFIER}.json"], os.listdir(self.folders.results), "an ending that is not done left an output")
        self.assertEqual(started, bool(self.engine.started_ids))

    def test_a_job_runs_in_the_slot_with_its_input_and_returns_its_exit_status_and_standard_output_alone(self) -> None:
        self.engine.exit_text = "3\n"
        # The input that a starter which was killed left behind is not the input of this job.
        (self.case.input_folder / "input.json").write_text('{"job": "table_checks", "arguments": []}')
        self.send()
        self.assertEqual(["done"], self.run_jobs())
        self.assertEqual({"code": "done", "exit": 3}, self.folders.result())
        output = self.folders.results / f"{IDENTIFIER}.out"
        self.assertEqual(JOB_LOGS, output.read_text())
        self.assertEqual([0o444], self.engine.input_modes, "the job's user cannot read its input, or can change it")
        self.assertEqual(0o640, stat.S_IMODE(output.lstat().st_mode))
        ((name, text),) = self.engine.at_start
        self.assertEqual(SLOT_NAME, name, "the job started outside the slot")
        self.assertEqual({"job": "record_load", "arguments": ["--plan", "synthetic-plan"]}, json.loads(text))
        (identifier,) = self.engine.started_ids
        self.assertEqual([(identifier, 40.0)], self.engine.waits)
        self.assertIn(identifier, self.engine.removed)
        self.assert_nothing_left()
        self.assertNotIn("synthetic", " ".join(self.log), "the starter logged an argument or the job's output")

    def test_a_job_with_no_batch_service_creates_nothing(self) -> None:
        for name in ("no_such_job", "stream_features"):
            with self.subTest(name):
                self.send(name)
                self.assert_ends("unknown_job", started=False)
                self.assertEqual([], self.engine.up_models)
                (self.folders.results / f"{IDENTIFIER}.json").unlink()

    def test_a_job_does_not_start_while_a_spark_service_runs_or_the_slot_is_held(self) -> None:
        for holder in ("service", "container"):
            with self.subTest(holder):
                if holder == "service":
                    self.engine.alive = {"spark_bronze"}
                else:
                    self.engine.alive = set()
                    self.engine.hold_slot()
                self.send()
                self.assert_ends("slot_busy", started=False)
                self.assertEqual([], self.engine.up_models, "a container was created beside a Spark job")
                (self.folders.results / f"{IDENTIFIER}.json").unlink()
        self.assertIn(OTHER_ID, self.engine.containers, "the container that holds the slot was removed")
        self.assertEqual([], self.engine.removed)

    def test_a_job_that_loses_the_slot_between_the_check_and_the_claim_writes_no_input_and_removes_only_its_container(self) -> None:
        other = self.case.input_folder / "input.json"

        def taken() -> None:
            self.engine.hold_slot()
            other.write_text("the other job's input")

        self.engine.on_rename = taken
        self.send()
        self.assert_ends("slot_busy", started=False)
        self.assertEqual("the other job's input", other.read_text(), "the input of the job that holds the slot was touched")
        self.assertEqual([], self.engine.of_project())
        self.assertIn(OTHER_ID, self.engine.containers)
        self.assertNotIn(OTHER_ID, self.engine.removed + self.engine.stopped)

    def test_a_service_without_the_project_s_read_only_input_volume_starts_nothing(self) -> None:
        (mounted,) = self.case.created["spark_records"]["Mounts"]
        changed: dict[str, list[dict[str, Any]]] = {
            "no mount": [],
            "another volume": [mounted | {"Name": f"{PROJECT}_data"}],
            "writable": [mounted | {"RW": True}],
            "another place": [mounted | {"Destination": "/run/other"}],
        }
        for label, mounts in changed.items():
            with self.subTest(label):
                self.case.created["spark_records"]["Mounts"] = mounts
                self.send()
                self.assert_ends("failed", started=False)
                self.assert_nothing_left()
                (self.folders.results / f"{IDENTIFIER}.json").unlink()

    def test_a_guard_refusal_is_its_code_and_a_failed_start_leaves_nothing(self) -> None:
        self.case.created["spark_records"]["Config"]["Env"].append("REVIEW_KEY=review_value")
        self.send()
        self.assert_ends("guard_environment", started=False)
        self.assert_nothing_left()
        (self.folders.results / f"{IDENTIFIER}.json").unlink()
        self.case.created["spark_records"]["Config"]["Env"].pop()
        self.engine.failing_start = True
        self.send()
        self.assert_ends("guard_start", started=False)
        self.assert_nothing_left()

    def test_a_job_past_its_deadline_is_stopped_and_removed_with_no_output(self) -> None:
        self.engine.exit_text = None
        self.send()
        self.assert_ends("deadline", started=True)
        self.assertEqual(self.engine.started_ids, self.engine.stopped)
        self.assert_nothing_left()

    def test_a_reply_that_gives_no_exit_status_or_output_is_a_failure_that_leaves_nothing(self) -> None:
        too_large = "x" * (start_requests.MAX_OUTPUT_BYTES + 1)
        for label, exit_text, logs in (
            ("no status", "", (0, JOB_LOGS, "")),
            ("not a number", "done\n", (0, JOB_LOGS, "")),
            ("two lines", "0\n0\n", (0, JOB_LOGS, "")),
            ("past a status", "256\n", (0, JOB_LOGS, "")),
            ("logs failed", "0\n", (1, JOB_LOGS, "")),
            ("output too large", "0\n", (0, too_large, "")),
        ):
            with self.subTest(label):
                self.engine.exit_text, self.engine.logs, self.engine.started_ids = exit_text, logs, []
                self.send()
                self.assert_ends("failed", started=True)
                self.assert_nothing_left()
                (self.folders.results / f"{IDENTIFIER}.json").unlink()

    def test_a_removal_that_is_not_proven_is_its_code_but_a_finished_job_keeps_its_result(self) -> None:
        self.engine.failing_rm = True
        self.engine.exit_text = None
        self.send()
        self.assert_ends("not_removed", started=True)
        self.assertEqual([], os.listdir(self.case.input_folder), "the input is left in a container that stays")
        for key in self.engine.of_project():
            del self.engine.containers[key]
        self.engine.names.clear()
        (self.folders.results / f"{IDENTIFIER}.json").unlink()
        self.engine.exit_text, self.log[:] = "0\n", []
        self.send()
        self.assertEqual(["done"], self.run_jobs())
        self.assertEqual({"code": "done", "exit": 0}, self.folders.result())
        self.assertIn(UNPROVEN_TEXT, " ".join(self.log))

    def test_a_client_that_raises_during_the_removal_skips_no_step_of_it(self) -> None:
        for raising, code, left in (("stop", "done", 0), ("ps", "done", 0), ("rm", "done", 1)):
            with self.subTest(raising):
                self.engine.raising, self.log[:] = {raising}, []
                self.send()
                self.assertEqual([code], self.run_jobs())
                self.assertEqual(left, len(self.engine.of_project()))
                self.assertEqual(raising != "stop", UNPROVEN_TEXT in " ".join(self.log), "a removal was shown as proven when it was not")
                self.assertEqual([], os.listdir(self.case.input_folder))
                for path in self.folders.results.iterdir():
                    path.unlink()

    def test_an_output_that_cannot_be_written_is_a_failure(self) -> None:
        (self.folders.results / f"{IDENTIFIER}.out").write_text("in the way")
        self.send()
        self.assertEqual(["failed"], self.run_jobs())
        self.assertEqual({"code": "failed"}, self.folders.result())

    def test_a_stop_of_the_starter_during_a_job_removes_the_container_and_writes_a_result(self) -> None:
        def stop() -> None:
            raise SystemExit(1)

        self.engine.on_wait = stop
        self.send()
        with self.assertRaises(SystemExit):
            self.run_jobs()
        self.assertEqual({"code": "failed"}, self.folders.result())
        self.assert_nothing_left()

    def test_a_job_request_taken_back_between_the_starter_s_read_and_its_removal_runs_nothing(self) -> None:
        self.send()
        with taken_back_after_the_read(self.folders.jobs, f"{IDENTIFIER}.json"):
            self.assertEqual([], self.run_jobs())
        self.assertEqual(([], []), (self.engine.up_models, self.engine.started_ids))
        self.assertEqual([], os.listdir(self.folders.results), "a result was written for a request that was taken back")
        self.assertEqual([f"{IDENTIFIER}.json"], os.listdir(self.folders.inputs), "the input is the caller's to remove, as its request was")

    def test_a_container_of_the_job_s_service_that_the_job_did_not_create_stays_and_refuses_the_job(self) -> None:
        old = self.engine.made("spark_records", PROJECT) | {"Id": OTHER_ID}
        old["State"]["Status"] = "exited"
        self.engine.containers[OTHER_ID] = old
        self.send()
        self.assert_ends("guard_exists", started=False)
        self.assertIn(OTHER_ID, self.engine.containers)
        self.assertNotIn(OTHER_ID, self.engine.removed + self.engine.stopped)
        self.assertEqual([], os.listdir(self.case.input_folder))

    def test_the_input_is_written_and_removed_only_where_both_replies_name_the_same_plain_folder(self) -> None:
        """Round 1 of the Q9 review (H3): the container's reply and the volume's reply must name one folder before anything is written or removed."""
        unrelated = self.case.folder / "unrelated"
        unrelated.mkdir()
        (unrelated / "input.json").write_text("not this job's")
        link = self.case.folder / "link"
        link.symlink_to(unrelated, target_is_directory=True)
        (mounted,) = self.case.created["spark_records"]["Mounts"]
        bind = {"type": "none", "o": "bind", "device": str(self.case.access)}
        cases: dict[str, tuple[str, dict[str, Any]]] = {
            "another folder in the container's reply": (str(unrelated), {}),
            "another folder in the volume's reply": (str(self.case.input_folder), {"Mountpoint": str(unrelated)}),
            "no folder in the volume's reply": (str(self.case.input_folder), {"Mountpoint": ""}),
            "a volume that binds another folder": (str(self.case.input_folder), {"Options": bind}),
            "a link in both replies": (str(link), {"Mountpoint": str(link)}),
        }
        for label, (source, volume) in cases.items():
            with self.subTest(label):
                self.case.created["spark_records"]["Mounts"] = [mounted | {"Source": source}]
                self.case.volume_changes = volume
                self.send()
                self.assert_ends("failed", started=False)
                self.assertEqual("not this job's", (unrelated / "input.json").read_text())
                self.assertEqual(["input.json"], os.listdir(unrelated))
                self.assert_nothing_left()
                (self.folders.results / f"{IDENTIFIER}.json").unlink()

    def test_a_first_stop_signal_during_the_final_removal_lets_it_finish(self) -> None:
        previous = signal.signal(signal.SIGTERM, host_starter.terminated)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        self.engine.on_stop = lambda: signal.raise_signal(signal.SIGTERM)
        self.send()
        with self.assertRaises(SystemExit):
            self.run_jobs()
        self.assertEqual({"code": "failed"}, self.folders.result())
        self.assert_nothing_left()

    def test_a_create_whose_client_raised_leaves_no_container_of_the_job(self) -> None:
        creating = self.engine.compose

        def compose(tail: list[str], data: str | None, project: str) -> tuple[int, str, str]:
            reply = creating(tail, data, project)
            if project == PROJECT and tail[0] == "up":
                raise RuntimeError("a planted error of the client")
            return reply

        self.engine.compose = compose  # type: ignore[method-assign]
        self.send()
        self.assert_ends("failed", started=False)
        self.assert_nothing_left()

    def test_a_result_that_cannot_be_published_is_not_done_and_leaves_no_output(self) -> None:
        self.send()
        with unwritable_results(self.folders):
            self.assertEqual(["failed"], self.run_jobs())
        self.assertEqual([], os.listdir(self.folders.results))
        self.assertNotIn(f"request {IDENTIFIER}: done", self.log)

    def test_a_request_of_another_folder_form_or_age_runs_nothing_and_takes_its_input(self) -> None:
        cases: list[tuple[str, Callable[[], None], str]] = [
            ("a group request", lambda: self.send_raw(up()), "request"),
            ("no input", self.send_without_input, "request"),
            ("an input of another form", lambda: self.send(document={"arguments": []}), "request"),
            ("stale", lambda: self.send(age=start_requests.STALE_SECONDS + 5), "stale"),
        ]
        for label, send, code in cases:
            with self.subTest(label):
                send()
                self.assert_ends(code, started=False)
                self.assertEqual([], self.engine.up_models)
                self.assert_nothing_left()
                (self.folders.results / f"{IDENTIFIER}.json").unlink()

    def send_without_input(self) -> None:
        (self.folders.jobs / f"{IDENTIFIER}.json").write_text(json.dumps(job()))

    def send_raw(self, document: Any) -> None:
        (self.folders.inputs / f"{IDENTIFIER}.json").write_text(json.dumps(job_input()))
        (self.folders.jobs / f"{IDENTIFIER}.json").write_text(json.dumps(document))

    def test_old_outputs_go_with_their_results_and_only_the_old_inputs_of_no_request_are_removed(self) -> None:
        very_old = time.time() - host_starter.RESULT_KEEP_SECONDS - 5
        old_input = time.time() - start_requests.STALE_SECONDS - 5
        old_part = time.time() - start_requests.PART_SECONDS - 5

        def aged(path: Path, moment: float) -> None:
            path.write_text("{}")
            os.utime(path, (moment, moment))

        aged(self.folders.results / f"{'a' * 32}.json", very_old)
        aged(self.folders.results / f"{'a' * 32}.out", very_old)
        (self.folders.results / f"{'b' * 32}.out").write_text("kept")
        aged(self.folders.inputs / f"{'c' * 32}.json", old_input)
        (self.folders.inputs / f"{'d' * 32}.json").write_text("{}")
        aged(self.folders.inputs / ".aaaaaaaa.part", old_part)
        (self.folders.inputs / ".bbbbbbbb.part").write_text("{")
        aged(self.folders.jobs / ".cccccccc.part", old_part)
        self.assertEqual([], self.run_jobs())
        self.assertEqual([f"{'b' * 32}.out"], os.listdir(self.folders.results))
        self.assertEqual([".bbbbbbbb.part", f"{'d' * 32}.json"], sorted(os.listdir(self.folders.inputs)))
        self.assertEqual([], os.listdir(self.folders.jobs))

    def test_one_lock_is_held_around_each_guard_call_and_not_while_a_job_runs(self) -> None:
        """The two units' starts share the guard's trial project, so only one guard call runs at a time; a long job must not delay a group's start."""
        seen: list[tuple[str, bool]] = []
        creating = self.engine.compose

        def compose(tail: list[str], data: str | None, project: str) -> tuple[int, str, str]:
            if tail[0] == "up":
                seen.append(("a job's create", held(self.lock)))
            return creating(tail, data, project)

        def group_start(*_arguments: object) -> None:
            seen.append(("a group's start", held(self.lock)))

        self.engine.compose = compose  # type: ignore[method-assign]
        self.engine.on_wait = lambda: seen.append(("a job runs", held(self.lock)))
        self.send()
        self.assertEqual(["done"], self.run_jobs())
        with mock.patch("scripts.stack.host_starter.guarded_start", side_effect=group_start):
            self.steps().start(self.settings, parse_limits(GOOD), find_group(parse_limits(GOOD), "batch"))
        expected = [("a job's create", True), ("a job's create", True), ("a job runs", False), ("a group's start", True)]
        self.assertEqual(expected, seen)
        self.assertFalse(held(self.lock), "the lock stays held after the calls")

    def test_a_lock_that_stays_held_ends_the_start_at_its_deadline_with_nothing_created(self) -> None:
        with self.lock.open("a") as other, mock.patch("scripts.stack.host_starter.GUARD_LOCK_SECONDS", 0.05):
            fcntl.flock(other, fcntl.LOCK_EX)
            self.send()
            self.assert_ends("failed", started=False)
            with mock.patch("scripts.stack.host_starter.guarded_start") as start, self.assertRaises(GroupError):
                self.steps().start(self.settings, parse_limits(GOOD), find_group(parse_limits(GOOD), "batch"))
        self.assertEqual((0, []), (start.call_count, self.engine.up_models))
        self.assert_nothing_left()

    def test_the_command_runs_the_jobs_with_one_offs_and_a_termination_signal_still_removes_the_container(self) -> None:
        seen: list[int] = []
        previous = signal.signal(signal.SIGTERM, lambda number, _frame: seen.append(number))
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        arguments = ["--requests", str(self.folders.requests), "--results", str(self.folders.results), "--one-offs"]
        stack = {"STACK_COMPOSE_DIRECTORY": str(self.case.compose), "COMPOSE_PROJECT_NAME": PROJECT}
        self.engine.on_wait = lambda: signal.raise_signal(signal.SIGTERM)
        self.send()
        with (
            mock.patch.dict(os.environ, stack),
            mock.patch("scripts.stack.host_starter.host_steps", return_value=self.steps()) as steps,
            mock.patch("sys.stdout"),
            mock.patch("sys.stderr"),
        ):
            self.assertEqual(1, host_starter.main(arguments))
        self.assertEqual(self.folders.requests.parent / "guard.lock", steps.call_args.args[1], "the two units do not share one lock file")
        self.assertEqual([], seen, "the starter did not take the termination signal itself")
        self.assertEqual({"code": "failed"}, self.folders.result())
        self.assert_nothing_left()


ROLE = ROOT / "ansible" / "roles" / "host_starter" / "tasks" / "main.yml"
REQUESTS_MOUNT = "start_requests:/run/start/requests"
RESULTS_MOUNT = "start_results:/run/start/results:ro"


def role_tasks() -> list[dict[str, Any]]:
    tasks: Any = load_yaml(ROLE.read_text())
    return list(tasks)


def unit_text(dest: str) -> str:
    (task,) = [task for task in role_tasks() if task.get("ansible.builtin.copy", {}).get("dest") == dest]
    return str(task["ansible.builtin.copy"]["content"])


class TrackedSetupTest(unittest.TestCase):
    """The code location writes only to the request folder and reads the results; the host runs the starter from a path unit."""

    def test_the_code_location_names_both_folders_and_mounts_requests_writable_and_results_read_only(self) -> None:
        document = service_document("dagster_code_location")
        service = document["services"]["dagster_code_location"]
        self.assertEqual("/run/start/requests", service["environment"][start_requests.REQUESTS_VARIABLE])
        self.assertEqual("/run/start/results", service["environment"][start_requests.RESULTS_VARIABLE])
        self.assertIn(REQUESTS_MOUNT, service["volumes"])
        self.assertIn(RESULTS_MOUNT, service["volumes"])
        written: Any = load_yaml((ROOT / "compose" / "services" / "dagster_code_location.yml").read_text())
        for key, setting in (("start_requests", "START_REQUESTS_ACCESS_DIR"), ("start_results", "START_RESULTS_ACCESS_DIR")):
            volume = written["volumes"][key]
            self.assertEqual(("local", "none", "bind"), (volume["driver"], volume["driver_opts"]["type"], volume["driver_opts"]["o"]))
            self.assertTrue(volume["driver_opts"]["device"].startswith(f"${{{setting}:-"), volume["driver_opts"]["device"])
            self.assertIn(setting, ACCESS_SETTINGS, "the guard refuses a volume that binds a folder of no access setting")

    def test_no_other_service_mounts_the_request_or_result_folder(self) -> None:
        for path in services_folder().glob("*.yml"):
            if path.stem == "dagster_code_location":
                continue
            mounted = [volume for volume in service_document(path.stem)["services"][path.stem].get("volumes") or [] if "start_re" in str(volume)]
            with self.subTest(service=path.stem):
                self.assertEqual([], mounted)

    def test_the_host_settings_name_both_folders_from_the_role_s_variables(self) -> None:
        text = (ROOT / "ansible" / "roles" / "compose_stack" / "tasks" / "render_environment.yml").read_text()
        self.assertIn("START_REQUESTS_ACCESS_DIR={{ host_starter_requests_directory }}", text)
        self.assertIn("START_RESULTS_ACCESS_DIR={{ host_starter_results_directory }}", text)

    def test_the_host_play_runs_the_role_after_the_runner_checkout(self) -> None:
        plays: Any = load_yaml((ROOT / "ansible" / "host.yml").read_text())
        (play,) = plays
        roles = play["roles"]
        self.assertIn("host_starter", roles)
        self.assertLess(roles.index("runner_checkout"), roles.index("host_starter"))

    def test_the_path_unit_watches_the_ready_folder_and_starts_the_service(self) -> None:
        text = unit_text("/etc/systemd/system/host-starter.path")
        self.assertIn("DirectoryNotEmpty={{ host_starter_requests_directory }}/ready", text)
        self.assertIn("Unit=host-starter.service", text)
        self.assertIn("WantedBy=paths.target", text)

    def test_the_service_runs_the_starter_once_from_the_deployed_commit_with_the_stack_s_settings(self) -> None:
        text = unit_text("/etc/systemd/system/host-starter.service")
        self.assertIn("Type=oneshot", text)
        self.assertIn(
            "ExecStart={{ runner_checkout_folder }}/.venv/bin/python -m scripts.stack.host_starter --requests {{ host_starter_requests_directory }}"
            " --results {{ host_starter_results_directory }}",
            text,
        )
        for line in (
            "WorkingDirectory={{ runner_checkout_folder }}",
            "Environment=STACK_COMPOSE_DIRECTORY={{ compose_stack_compose_directory }}",
            "Environment=COMPOSE_PROJECT_NAME={{ compose_stack_project }}",
            "Environment=DOCKER_HOST={{ compose_stack_docker_host }}",
        ):
            self.assertIn(line, text)
        self.assertNotIn(start_requests.REQUESTS_VARIABLE, text, "the starter would send its requests to itself")
        self.assertRegex(text, r"TimeoutStartSec=[0-9]+")

    def test_the_jobs_have_their_own_path_and_service_so_that_a_long_job_delays_no_group(self) -> None:
        path_unit = unit_text("/etc/systemd/system/host-starter-jobs.path")
        self.assertIn("DirectoryNotEmpty={{ host_starter_requests_directory }}/jobs\n", path_unit)
        self.assertIn("Unit=host-starter-jobs.service", path_unit)
        self.assertIn("WantedBy=paths.target", path_unit)
        service = unit_text("/etc/systemd/system/host-starter-jobs.service")
        group_service = unit_text("/etc/systemd/system/host-starter.service")
        command = next(line for line in group_service.splitlines() if line.startswith("ExecStart="))
        self.assertNotIn("--one-offs", command)
        self.assertIn(f"{command} --one-offs\n", service)
        shared = [line for line in group_service.splitlines() if line.startswith(("Type=", "WorkingDirectory=", "Environment="))]
        self.assertEqual(shared, [line for line in service.splitlines() if line.startswith(("Type=", "WorkingDirectory=", "Environment="))])
        (limit,) = [int(line.partition("=")[2]) for line in service.splitlines() if line.startswith("TimeoutStartSec=")]
        (stopping,) = [int(line.partition("=")[2]) for line in service.splitlines() if line.startswith("TimeoutStopSec=")]
        removal = STOP_SECONDS + 3 * READ_SECONDS
        self.assertGreater(stopping, removal, "systemd kills the starter before its removal can end")
        longest = start_requests.MAX_JOB_SECONDS + start_requests.JOB_MARGIN_SECONDS
        self.assertGreaterEqual(limit, longest, "systemd ends the run before the longest job and its removal")

    def test_both_paths_are_enabled_and_every_deploy_reloads_the_units_after_it_installed_them(self) -> None:
        installed = [task for task in role_tasks() if str(task.get("ansible.builtin.copy", {}).get("dest", "")).startswith("/etc/systemd/system/")]
        self.assertEqual(4, len(installed))
        (enable,) = [task for task in role_tasks() if "ansible.builtin.systemd_service" in task]
        self.assertEqual(["host-starter.path", "host-starter-jobs.path"], enable["loop"])
        options = enable["ansible.builtin.systemd_service"]
        self.assertEqual(("{{ item }}", "started", True), (options["name"], options["state"], options["enabled"]))
        self.assertIs(True, options["daemon_reload"])
        self.assertLess(max(role_tasks().index(task) for task in installed), role_tasks().index(enable))

    def test_the_folders_let_the_code_location_write_requests_and_only_read_results(self) -> None:
        (task,) = [task for task in role_tasks() if "ansible.builtin.file" in task]
        folders = {item["path"]: item for item in task["loop"]}
        uid, gid = "{{ host_starter_code_location_uid }}", "{{ host_starter_code_location_gid }}"
        self.assertEqual((uid, gid, "0700"), tuple(folders["{{ host_starter_requests_directory }}"][key] for key in ("owner", "group", "mode")))
        for name in (start_requests.READY_FOLDER, start_requests.JOBS_FOLDER, start_requests.INPUTS_FOLDER):
            with self.subTest(name):
                folder = folders[f"{{{{ host_starter_requests_directory }}}}/{name}"]
                self.assertEqual((uid, gid, "0700"), tuple(folder[key] for key in ("owner", "group", "mode")))
        self.assertEqual(("root", gid, "2750"), tuple(folders["{{ host_starter_results_directory }}"][key] for key in ("owner", "group", "mode")))
        variables: Any = load_yaml((ROOT / "ansible" / "group_vars" / "all.yml").read_text())
        service = service_document("dagster_code_location")["services"]["dagster_code_location"]
        self.assertEqual(service["user"], f"{variables['host_starter_code_location_uid']}:{variables['host_starter_code_location_gid']}")
