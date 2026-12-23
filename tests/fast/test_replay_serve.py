"""The replay's always-on service: it waits for a run record, runs it, returns to waiting and keeps its health file fresh.

The loop is tested here with a stand-in for one replay run, because a real run needs Kafka, the registry and the decoder, which only the replay image
holds. Isolation covers what a real run cannot produce on demand: a run that stops on a signal, a run that fails, a record that cannot be read and a loop
that stops making progress. The replay image, its real run and its Compose health check are proved by the acceptance test of the joined stack.

Failure modes, each with its case: an empty inbox (waits, health fresh, no run), a malformed record (moved to failed, serving continues), a failed run
(moved to failed with its exit code, serving continues), a stop while waiting (returns at once), a stop during a run (the record stays in the inbox
for the restart, which resumes it), two records (run one at a time in name order), a stale, future, infinite or not-a-number health stamp (unhealthy),
a record submitted twice (one record), a record that differs from the one already submitted under its run ID (refused, the first kept, also when two
submits race and after the run was archived, and when the ID already holds a record in the inbox, in done or in failed from before reservations
existed), a delayed submit that meets an archival (waits for it, then queues nothing), a record whose timing field is not a finite number from 0 to
86,400 or whose speed is not a finite number from 0.01 to 1,000 (refused at submit, and failed with its reason when planted in the queue), a restart
after a result was written but before the record was archived (the result stays, the record is archived, nothing runs again), a replay that raises an
arithmetic or value error (that request fails at once), a request that stops the service three starts in a row whatever the error (fails on the fourth
start and the next request runs), a record whose state folder is the inbox, inside it or around it, or whose read log is inside it, or with a path that is not
a path (refused at submit and failed with a fixed code before the run writes anything or the start is counted, links, ``..``, relative paths and two
spellings of one folder resolved), a health file or a service folder that is the inbox or lands in it (the start stops), a stop by signal
(not counted) and a submission that is not valid UTF-8 (refused with its reason).
"""

from __future__ import annotations

import contextlib
import importlib
import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from replay.service import serve as serve_module
from replay.service.run_record import RunRecord, parse_run_record
from replay.service.serve import (
    Outcome,
    SubmitError,
    archive,
    healthy,
    held,
    keep,
    kept_outcome,
    queued_record,
    read_result,
    read_submission,
    result_text,
    serve,
    submit,
    submit_command,
)
from replay.service.state_file import StateFile
from scripts import results
from scripts.ingestion.gate import GateRefused, Problem
from scripts.ingestion.manifest import ManifestRef
from scripts.ingestion.notice import Cause, Code, Notice
from scripts.ingestion.output_file import replace_owned_file
from tests.fast.fake_vitaldb import installed
from tests.fast.whole_reply import reply_row

REFERENCE = ManifestRef("bucket", "manifests/replay/" + "a" * 64 + ".json", "version_1", "b" * 64).to_json()
OTHER_REFERENCE = ManifestRef("bucket", "manifests/replay/" + "c" * 64 + ".json", "version_2", "d" * 64).to_json()
BAD_TIMES = (1e308, float("inf"), float("-inf"), float("nan"), -1, 86_401, 10**400)
BAD_SPEEDS = (0, -5, float("inf"), float("nan"), 10**400, 5e-324, 0.0099, 1000.5, 1001)
GOOD_SPEEDS = (0.01, 1000, 60)
TIMING_FIELDS = ("idle_checkpoint_seconds", "stagger_seconds", "turnover_seconds", "window_seconds")

RECORD = {
    "run_id": "replay_0a1b2c3d",
    "rooms": 1,
    "speed": 60.0,
    "stagger_seconds": 0,
    "turnover_seconds": 0,
    "window_seconds": 600,
    "manifest_reference": "/opt/replay/run/manifest_reference.json",
    "object_store": {"kind": "folder", "root": "/landed"},
    "kafka_bootstrap": "kafka:9092",
    "registry_url": "http://apicurio:8080/apis/registry/v3",
    "state_dir": "/opt/replay/state/replay_0a1b2c3d",
}


class Clock:
    """Wall seconds that move only when the loop sleeps or a run takes time."""

    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


def serve_until_idle(inbox: Path, state: Path, run_request: Callable[[Path, Callable[[], None]], Outcome]) -> int:
    """Serve the inbox until it is empty and the loop would sleep: the stop comes from the idle wait, never from a request."""
    stop = [False]
    return serve(inbox, state, run_request, lambda: stop[0], Clock(), lambda seconds: stop.__setitem__(0, True), 1.0)


class Loop:
    """One serve loop over a temporary inbox, with a stand-in run that follows a script of outcomes and stops the loop after a set number of sleeps."""

    def __init__(self, outcomes: dict[str, Outcome], sleeps_before_stop: int = 3) -> None:
        folder = tempfile.TemporaryDirectory(prefix="replay_serve_")
        self.folder = folder
        self.root = Path(folder.name)
        self.inbox = self.root / "inbox"
        self.inbox.mkdir()
        self.health = self.root / "health.json"
        self.clock = Clock()
        self.outcomes = outcomes
        self.ran: list[str] = []
        self.sleeps = 0
        self.sleeps_before_stop = sleeps_before_stop
        self.stop = False
        self.health_seen: list[dict[str, Any]] = []
        self.logged: list[str] = []

    def run_request(self, path: Path, beat: Callable[[], None]) -> Outcome:
        self.ran.append(path.name)
        self.clock.now += 5
        beat()
        self.health_seen.append(json.loads(self.health.read_text()))
        outcome = self.outcomes[path.name]
        if outcome.kind == "stopped":
            self.stop = True
        return outcome

    def sleep(self, seconds: float) -> None:
        self.sleeps += 1
        self.clock.now += seconds
        if self.sleeps >= self.sleeps_before_stop:
            self.stop = True

    def serve(self) -> int:
        return serve(
            self.inbox,
            self.root,
            self.run_request,
            lambda: self.stop,
            self.clock,
            self.sleep,
            poll_seconds=2.0,
            log=lambda event, **fields: self.logged.append(json.dumps({"event": event, **fields})),
        )

    def put(self, name: str, text: str, reference: str | None = REFERENCE) -> None:
        (self.inbox / name).write_text(text)
        if reference is not None and name.endswith(".json"):
            (self.inbox / name).with_suffix(".reference").write_text(reference)


def unreadable(path: Path) -> None:
    path.write_text("{}")
    path.chmod(0)


def gate_refusal_text(count: int, cause: Cause = Cause.MISSING) -> str:
    """The text of a gate refusal that names ``count`` keys: the reviewer's input is 6,389 missing versions."""
    problems = [Problem(position, cause, False) for position in range(1, count + 1)]
    return str(GateRefused(Notice(Code.GATE_REFUSED), *[problem.notice for problem in problems], problems=problems))


def open_descriptors() -> int:
    return len(os.listdir("/dev/fd"))


def nested(depth: int) -> str:
    return "[" * depth + "]" * depth


STATE_DIR_CODE = "state_dir_overlaps_inbox"


def linked(inbox: Path) -> str:
    link = inbox.parent / "link_to_inbox"
    link.symlink_to(inbox, target_is_directory=True)
    return str(link)


OVERLAPPING_STATE_DIRS: dict[str, Callable[[Path], str]] = {
    "the inbox": str,
    "the inbox with a trailing slash": lambda inbox: f"{inbox}/",
    "the inbox with a dot": lambda inbox: f"{inbox}/.",
    "the inbox through a parent": lambda inbox: str(inbox.parent / "elsewhere" / ".." / inbox.name),
    "a link to the inbox": linked,
    "a folder of the inbox": lambda inbox: str(inbox / "done"),
    "a folder inside the inbox that does not exist": lambda inbox: str(inbox / "runs" / "replay_0a1b2c3d"),
    "the folder that holds the inbox": lambda inbox: str(inbox.parent),
    "a folder above the inbox": lambda inbox: str(inbox.parent.parent),
}
SEPARATE_STATE_DIRS: dict[str, Callable[[Path], str]] = {
    "a sibling folder": lambda inbox: str(inbox.parent / "state" / "replay_0a1b2c3d"),
    "a sibling whose name begins with the inbox's": lambda inbox: f"{inbox}_state",
    "a folder far from the inbox": lambda inbox: "/opt/replay/state/replay_0a1b2c3d",
    "a name too long for the file system": lambda inbox: "/" + "x" * 5000,
}

READ_LOG_CODE = "read_log_in_inbox"
INVALID_PATH_CODE = "invalid_path"
SERVICE_FOLDER_CODE = "service_folder_is_inbox"
# The rows of a refused start (``scripts.results``), the one line that a refused start shows, and the event that a start logs once its folders are usable.
HEALTH_ROW = "replay_health_file_in_inbox"
SERVICE_FOLDER_ROW = "replay_service_folder_is_inbox"
INVALID_PATH_ROW = "replay_invalid_path"
SERVE_START = '{"event": "serve_start"}'
SERVICE_FOLDERS = ("results", "done", "failed", "reserved", "locks")
MALFORMED_PATHS = {"a NUL": "bad\u0000dir", "a lone surrogate": "bad\ud800dir"}


def with_read_log(path: str, **changes: Any) -> dict[str, Any]:
    return {**RECORD, "object_store": {"kind": "folder", "root": "/landed", "read_log": path}, **changes}


def linked_request(inbox: Path) -> str:
    link = inbox.parent / "link_to_request"
    link.symlink_to(inbox / "b.json")
    return str(link)


def linked_inbox_file(inbox: Path) -> str:
    return f"{linked(inbox)}/reads.log"


READ_LOGS_IN_THE_INBOX: dict[str, Callable[[Path], str]] = {
    "a request of the inbox": lambda inbox: str(inbox / "b.json"),
    "a new file in the inbox": lambda inbox: str(inbox / "reads.log"),
    "a file in a folder of the inbox": lambda inbox: str(inbox / "done" / "reads.log"),
    "a file through a parent": lambda inbox: str(inbox.parent / "elsewhere" / ".." / inbox.name / "reads.log"),
    "a file through a link to the inbox": linked_inbox_file,
    "a link to a request": linked_request,
    "a path relative to the folder that holds the inbox": lambda inbox: f"{inbox.name}/b.json",
}
READ_LOGS_OUTSIDE_THE_INBOX: dict[str, Callable[[Path], str]] = {
    "a file beside the inbox": lambda inbox: str(inbox.parent / "reads.log"),
    "a file in a sibling whose name begins with the inbox's": lambda inbox: f"{inbox}_state/reads.log",
    "a path relative to the folder that holds the inbox": lambda inbox: "state/reads.log",
}


@contextlib.contextmanager
def working_in(folder: Path) -> Iterator[None]:
    """Run with ``folder`` as the working folder, as a second process that started elsewhere would."""
    before = os.getcwd()
    os.chdir(folder)
    try:
        yield
    finally:
        os.chdir(before)


def case_insensitive_volume() -> bool:
    with tempfile.TemporaryDirectory(prefix="replay_case_probe_") as folder:
        (Path(folder) / "Probe").mkdir()
        return (Path(folder) / "probe").is_dir()


class ServeTest(unittest.TestCase):
    def loop(self, outcomes: dict[str, Outcome], sleeps_before_stop: int = 3) -> Loop:
        loop = Loop(outcomes, sleeps_before_stop)
        self.addCleanup(loop.folder.cleanup)
        return loop

    def test_an_empty_inbox_waits_with_a_fresh_health_file_and_runs_nothing(self) -> None:
        loop = self.loop({})
        self.assertEqual(0, loop.serve())
        self.assertEqual([], loop.ran)
        document = json.loads(loop.health.read_text())
        self.assertEqual("stopped", document["status"])
        self.assertEqual(3, loop.sleeps)

    def test_a_record_is_run_then_kept_in_done_with_its_result_and_the_loop_returns_to_waiting(self) -> None:
        loop = self.loop({"a.json": Outcome("finished", 0)})
        loop.put("a.json", json.dumps(RECORD))
        self.assertEqual(0, loop.serve())
        self.assertEqual(["a.json"], loop.ran)
        self.assertEqual("running", loop.health_seen[0]["status"])
        self.assertEqual("a", loop.health_seen[0]["request"])
        self.assertEqual([], sorted(path.name for path in loop.inbox.glob("*.json")))
        self.assertTrue((loop.inbox / "done" / "a.json").is_file())
        result = json.loads((loop.inbox / "results" / "a.json").read_text())
        self.assertEqual({"request": "a", "outcome": "finished", "exit_code": 0, "error": ""}, result)
        self.assertEqual([SERVE_START], loop.logged, "a request with no result file is not a result to set aside")
        self.assertEqual(3, loop.sleeps)

    def test_records_run_one_at_a_time_in_name_order(self) -> None:
        loop = self.loop({"a.json": Outcome("finished", 0), "b.json": Outcome("finished", 0)})
        loop.put("b.json", json.dumps(RECORD))
        loop.put("a.json", json.dumps(RECORD))
        loop.serve()
        self.assertEqual(["a.json", "b.json"], loop.ran)

    def test_a_failed_run_is_kept_in_failed_with_its_exit_code_and_serving_continues(self) -> None:
        loop = self.loop({"a.json": Outcome("failed", 3, "refused before any payload was read"), "b.json": Outcome("finished", 0)})
        loop.put("a.json", json.dumps(RECORD))
        loop.put("b.json", json.dumps(RECORD))
        loop.serve()
        self.assertEqual(["a.json", "b.json"], loop.ran)
        self.assertTrue((loop.inbox / "failed" / "a.json").is_file())
        self.assertEqual(
            {"request": "a", "outcome": "failed", "exit_code": 3, "error": "refused before any payload was read"},
            json.loads((loop.inbox / "results" / "a.json").read_text()),
        )
        self.assertTrue((loop.inbox / "done" / "b.json").is_file())

    def test_a_run_stopped_by_a_signal_stays_in_the_inbox_for_the_restart(self) -> None:
        loop = self.loop({"a.json": Outcome("stopped", 2)})
        loop.put("a.json", json.dumps(RECORD))
        self.assertEqual(0, loop.serve())
        self.assertTrue((loop.inbox / "a.json").is_file())
        self.assertFalse((loop.inbox / "results" / "a.json").exists())
        restarted = Loop({"a.json": Outcome("finished", 0)})
        self.addCleanup(restarted.folder.cleanup)
        restarted.inbox.rmdir()
        restarted.inbox = loop.inbox
        restarted.serve()
        self.assertEqual(["a.json"], restarted.ran)
        self.assertTrue((loop.inbox / "done" / "a.json").is_file())

    def test_the_reference_beside_a_record_is_kept_with_it(self) -> None:
        loop = self.loop({"a.json": Outcome("finished", 0), "b.json": Outcome("failed", 2, "no")})
        for name in ("a", "b"):
            loop.put(f"{name}.json", json.dumps(RECORD))
            loop.put(f"{name}.reference", REFERENCE)
        loop.serve()
        self.assertEqual(REFERENCE, (loop.inbox / "done" / "a.reference").read_text())
        self.assertEqual(REFERENCE, (loop.inbox / "failed" / "b.reference").read_text())
        self.assertEqual([], sorted(path.name for path in loop.inbox.glob("*.reference")))

    def test_a_queued_record_that_does_not_parse_or_validate_fails_with_its_reason_and_serving_continues(self) -> None:
        missing = (
            "the run record must be an object with the fields: kafka_bootstrap, manifest_reference, object_store, registry_url, rooms, run_id, speed, "
            "stagger_seconds, state_dir, turnover_seconds, window_seconds; optional: cases, checkpoint_every, idle_checkpoint_seconds, input_topic"
        )
        planted = [("not json", "the run record is not valid JSON"), ("{}", missing)]
        planted.append((json.dumps({**RECORD, "rooms": "one"}), "the run record has a field of the wrong type: rooms"))
        for field in TIMING_FIELDS:
            for value in BAD_TIMES:
                wrong_type = field != "idle_checkpoint_seconds" and isinstance(value, float)
                advice = f"the run record has a field of the wrong type: {field}" if wrong_type else f"{field} must be a finite number from 0 to 86,400"
                planted.append((json.dumps({**RECORD, field: value}), advice))
        planted += [(json.dumps({**RECORD, "speed": value}), "speed must be a finite number from 0.01 to 1,000") for value in BAD_SPEEDS]
        for index, (text, advice) in enumerate(planted):
            with self.subTest(text=text[:70]):
                loop = self.loop({"b.json": Outcome("finished", 0)})
                loop.put("a.json", text)
                loop.put("b.json", json.dumps(RECORD))
                self.assertEqual(0, loop.serve(), index)
                self.assertEqual(["b.json"], loop.ran)
                self.assertTrue((loop.inbox / "failed" / "a.json").is_file())
                self.assertFalse((loop.inbox / "a.json").exists())
                result = json.loads((loop.inbox / "results" / "a.json").read_text())
                self.assertEqual(("failed", 2), (result["outcome"], result["exit_code"]))
                self.assertEqual((True, results.code_of(advice)), (results.code_of(advice) is not None, result["error"]))
                self.assertTrue((loop.inbox / "done" / "b.json").is_file())

    def test_a_record_whose_state_folder_is_the_inbox_or_shares_a_place_with_it_fails_with_a_fixed_code_before_anything_is_written_and_serving_continues(
        self,
    ) -> None:
        for label, state_dir_of in OVERLAPPING_STATE_DIRS.items():
            with self.subTest(label):
                other = self.loop({"a.json": Outcome("finished", 0), "b.json": Outcome("finished", 0)})
                other.put("a.json", json.dumps({**RECORD, "state_dir": state_dir_of(other.inbox)}))
                other.put("b.json", json.dumps(RECORD))
                before = sorted(path.name for path in other.inbox.iterdir())
                self.assertEqual(0, other.serve())
                self.assertEqual(["b.json"], other.ran, "the request that overlaps the inbox must not run")
                self.assertFalse((other.inbox / "state.json").exists())
                self.assertFalse((other.inbox / "schedule.json").exists())
                self.assertTrue((other.inbox / "failed" / "a.json").is_file())
                result = json.loads((other.inbox / "results" / "a.json").read_text())
                self.assertEqual(("failed", 2), (result["outcome"], result["exit_code"]))
                self.assertEqual(f"replay_{STATE_DIR_CODE}", result["error"])
                self.assertNotIn(str(other.inbox), result["error"], "the text is fixed: it names no path")
                self.assertTrue((other.inbox / "done" / "b.json").is_file())
                self.assertEqual(["a.json", "a.reference", "b.json", "b.reference"], before)

    def test_a_run_that_checkpoints_into_its_state_folder_never_has_its_checkpoint_archived_as_a_request(self) -> None:
        """The defect as it happened: the stand-in run writes its checkpoint where the record says, and the loop must not see it as a request."""
        loop = self.loop({})
        written: list[Path] = []

        def run_request(path: Path, beat: Callable[[], None]) -> Outcome:
            loop.ran.append(path.name)
            checkpoint = Path(json.loads(path.read_text())["state_dir"]) / "state.json"
            checkpoint.parent.mkdir(parents=True, exist_ok=True)
            checkpoint.write_text("{}")
            written.append(checkpoint)
            return Outcome("finished", 0)

        loop.run_request = run_request  # type: ignore[method-assign]
        loop.put("a.json", json.dumps({**RECORD, "state_dir": str(loop.inbox)}))
        loop.serve()
        self.assertEqual([], written)
        self.assertFalse((loop.inbox / "state.json").exists())
        self.assertFalse((loop.inbox / "failed" / "state.json").exists())

    def test_a_record_whose_state_folder_shares_no_place_with_the_inbox_runs(self) -> None:
        for label, state_dir_of in SEPARATE_STATE_DIRS.items():
            with self.subTest(label):
                loop = self.loop({"a.json": Outcome("finished", 0)})
                loop.put("a.json", json.dumps({**RECORD, "state_dir": state_dir_of(loop.inbox)}))
                loop.serve()
                self.assertEqual(["a.json"], loop.ran)
                self.assertTrue((loop.inbox / "done" / "a.json").is_file())

    def refused_request(self, record: dict[str, Any], code: str) -> Loop:
        """Serve a request with this record next to a good one: it fails with the fixed ``code`` before anything is written, and the good one runs."""
        loop = self.loop({"a.json": Outcome("finished", 0), "b.json": Outcome("finished", 0)})
        loop.put("a.json", json.dumps(record))
        loop.put("b.json", json.dumps(RECORD))
        self.assertEqual(0, loop.serve())
        self.assertEqual(["b.json"], loop.ran, "the refused request must not run")
        self.assertTrue((loop.inbox / "failed" / "a.json").is_file())
        result = json.loads((loop.inbox / "results" / "a.json").read_text())
        self.assertEqual(("failed", 2), (result["outcome"], result["exit_code"]))
        self.assertEqual(f"replay_{code}", result["error"])
        self.assertNotIn(str(loop.inbox), result["error"], "the text is fixed: it names no path")
        self.assertTrue((loop.inbox / "done" / "b.json").is_file())
        return loop

    def test_a_record_whose_read_log_is_a_file_of_the_inbox_fails_with_a_fixed_code_and_never_appends_to_another_request(self) -> None:
        for label, read_log_of in READ_LOGS_IN_THE_INBOX.items():
            with self.subTest(label):
                loop = self.loop({"a.json": Outcome("finished", 0), "b.json": Outcome("finished", 0)})
                loop.put("a.json", json.dumps(with_read_log(read_log_of(loop.inbox))))
                loop.put("b.json", json.dumps(RECORD))
                self.assertEqual(0, loop.serve())
                self.assertEqual(["b.json"], loop.ran)
                result = json.loads((loop.inbox / "results" / "a.json").read_text())
                self.assertEqual(f"replay_{READ_LOG_CODE}", result["error"])
                self.assertNotIn(str(loop.inbox), result["error"])
                self.assertFalse((loop.inbox / "reads.log").exists())

    def test_a_record_whose_read_log_is_outside_the_inbox_runs(self) -> None:
        for label, read_log_of in READ_LOGS_OUTSIDE_THE_INBOX.items():
            with self.subTest(label):
                loop = self.loop({"a.json": Outcome("finished", 0)})
                loop.put("a.json", json.dumps(with_read_log(read_log_of(loop.inbox))))
                loop.serve()
                self.assertEqual(["a.json"], loop.ran)

    def test_a_record_with_a_malformed_state_folder_or_read_log_fails_with_a_fixed_code_and_serving_continues(self) -> None:
        for label, text in MALFORMED_PATHS.items():
            for field, record in {"state_dir": {**RECORD, "state_dir": text}, "read_log": with_read_log(text)}.items():
                with self.subTest(label, field=field):
                    self.refused_request(record, INVALID_PATH_CODE)

    def test_a_relative_state_folder_or_read_log_is_taken_from_the_folder_that_holds_the_inbox_whatever_the_working_folder_is(self) -> None:
        elsewhere = tempfile.TemporaryDirectory(prefix="replay_elsewhere_")
        self.addCleanup(elsewhere.cleanup)
        with working_in(Path(elsewhere.name)):
            for relative in ("inbox", "inbox/runs/replay_0a1b2c3d", "."):
                with self.subTest(relative):
                    self.refused_request({**RECORD, "state_dir": relative}, STATE_DIR_CODE)

    def test_a_queued_record_gives_the_run_its_relative_paths_from_the_folder_that_holds_the_inbox(self) -> None:
        elsewhere = tempfile.TemporaryDirectory(prefix="replay_elsewhere_")
        self.addCleanup(elsewhere.cleanup)
        loop = self.loop({})
        loop.put("a.json", json.dumps(with_read_log("state/reads.log", state_dir="state/replay_0a1b2c3d")))
        with working_in(Path(elsewhere.name)):
            record = queued_record(loop.inbox / "a.json")
        base = loop.inbox.resolve().parent
        self.assertEqual(str(base / "state" / "replay_0a1b2c3d"), record.state_dir)
        self.assertEqual(str(base / "state" / "reads.log"), record.object_store.read_log)
        self.assertEqual(base / "state" / "replay_0a1b2c3d" / "state.json", StateFile(Path(record.state_dir)).path)

    def aliased(self, loop: Loop) -> Path:
        """A link to the loop's inbox, in a folder other than the one that holds the inbox."""
        folder = loop.root / "aliases"
        folder.mkdir()
        link = folder / "alias"
        link.symlink_to(loop.inbox, target_is_directory=True)
        return link

    def test_the_inbox_spelled_through_a_link_gives_a_relative_path_the_same_base_as_its_real_path(self) -> None:
        loop = self.loop({})
        link = self.aliased(loop)
        loop.put("a.json", json.dumps(with_read_log("state/reads.log", state_dir="state/replay_0a1b2c3d")))
        through_link, through_real = queued_record(link / "a.json"), queued_record(loop.inbox / "a.json")
        self.assertEqual(str(loop.root.resolve() / "state" / "replay_0a1b2c3d"), through_real.state_dir)
        self.assertEqual(through_real.state_dir, through_link.state_dir)
        self.assertEqual(through_real.object_store.read_log, through_link.object_store.read_log)
        self.assertEqual(str(loop.root.resolve() / "state" / "reads.log"), through_link.object_store.read_log)

    def test_a_state_folder_that_is_in_the_inbox_by_the_real_base_is_refused_when_the_service_names_the_inbox_by_a_link(self) -> None:
        loop = self.loop({"a.json": Outcome("finished", 0), "b.json": Outcome("finished", 0)})
        link = self.aliased(loop)
        loop.put("a.json", json.dumps({**RECORD, "state_dir": "inbox/runs/replay_0a1b2c3d"}))
        loop.put("b.json", json.dumps(RECORD))
        loop.inbox = link
        self.assertEqual(0, loop.serve())
        self.assertEqual(["b.json"], loop.ran, "the request whose state folder is in the inbox must not run")
        result = json.loads((link / "results" / "a.json").read_text())
        self.assertEqual(f"replay_{STATE_DIR_CODE}", result["error"])

    def test_a_refused_record_is_refused_before_its_start_count_is_written_and_before_the_retry_cap(self) -> None:
        refused: dict[str, Callable[[Path], dict[str, Any]]] = {
            "a state folder that is the inbox": lambda inbox: {**RECORD, "state_dir": str(inbox)},
            "a read log in the inbox": lambda inbox: with_read_log(str(inbox / "reads.log")),
            "a malformed state folder": lambda inbox: {**RECORD, "state_dir": "bad\u0000dir"},
        }
        for label, record_of in refused.items():
            with self.subTest(label, case="no count is written"):
                loop = self.loop({})
                loop.put("a.json", json.dumps(record_of(loop.inbox)))
                written: list[str] = []

                def recording(path: Path, data: str | bytes, written: list[str] = written, **options: Any) -> None:
                    written.append(path.name)
                    replace_owned_file(path, data, **options)

                with mock.patch("replay.service.serve.replace_owned_file", recording):
                    loop.serve()
                self.assertEqual([], [name for name in written if name.endswith(".attempts")], written)
            with self.subTest(label, case="the retry cap does not hide the reason"):
                loop = self.loop({})
                loop.put("a.json", json.dumps(record_of(loop.inbox)))
                (loop.inbox / "a.attempts").write_text(f"{serve_module.MAX_ATTEMPTS}\n")
                loop.serve()
                error = json.loads((loop.inbox / "results" / "a.json").read_text())["error"]
                self.assertFalse(error.startswith("the service stopped"), error)
                self.assertFalse((loop.inbox / "a.attempts").exists())

    @unittest.skipUnless(case_insensitive_volume(), "the volume tells the inbox's name in another case apart")
    def test_a_state_folder_or_read_log_that_spells_the_inbox_in_another_case_is_the_same_folder_on_a_case_insensitive_volume(self) -> None:
        for field in ("state_dir", "read_log"):
            with self.subTest(field):
                folder = tempfile.TemporaryDirectory(prefix="replay_case_")
                self.addCleanup(folder.cleanup)
                inbox = Path(folder.name) / "inbox"
                inbox.mkdir()
                loop = self.loop({"a.json": Outcome("finished", 0)})
                loop.inbox = inbox
                loop.health = Path(folder.name) / "health.json"
                shouted = str(inbox.parent / "INBOX")
                record = {**RECORD, "state_dir": shouted} if field == "state_dir" else with_read_log(f"{shouted}/reads.log")
                loop.put("a.json", json.dumps(record))
                loop.serve()
                self.assertEqual([], loop.ran)
                code = STATE_DIR_CODE if field == "state_dir" else READ_LOG_CODE
                self.assertEqual(f"replay_{code}", json.loads((inbox / "results" / "a.json").read_text())["error"])

    def test_a_queued_record_without_its_reference_fails_and_the_reference_beside_a_record_replaces_the_one_in_it(self) -> None:
        loop = self.loop({"b.json": Outcome("finished", 0)})
        loop.put("a.json", json.dumps(RECORD), None)
        loop.put("b.json", json.dumps(RECORD))
        loop.serve()
        self.assertEqual(["b.json"], loop.ran)
        self.assertEqual(
            results.code_of("the manifest reference that was submitted with this record is missing"),
            json.loads((loop.inbox / "results" / "a.json").read_text())["error"],
        )
        record = queued_record(loop.inbox / "done" / "b.json")
        self.assertEqual(str(loop.inbox / "done" / "b.reference"), record.manifest_reference)
        self.assertNotEqual(RECORD["manifest_reference"], record.manifest_reference)

    def test_a_restart_after_the_result_was_written_archives_the_record_and_runs_nothing_again(self) -> None:
        for kind, target in (("finished", "done"), ("failed", "failed")):
            with self.subTest(kind=kind):
                loop = self.loop({"a.json": Outcome("failed", 2, "a replay of a finished run"), "b.json": Outcome("finished", 0)})
                loop.put("a.json", json.dumps(RECORD))
                loop.put("a.reference", REFERENCE)
                loop.put("b.json", json.dumps(RECORD))
                kept = (
                    json.dumps({"request": "a", "outcome": kind, "exit_code": 0 if kind == "finished" else 3, "error": "" if kind == "finished" else "x"})
                    + "\n"
                )
                (loop.inbox / "results").mkdir()
                (loop.inbox / "results" / "a.json").write_text(kept)
                self.assertEqual(0, loop.serve())
                self.assertEqual(["b.json"], loop.ran)
                self.assertEqual(kept, (loop.inbox / "results" / "a.json").read_text())
                self.assertTrue((loop.inbox / target / "a.json").is_file())
                self.assertTrue((loop.inbox / target / "a.reference").is_file())
                self.assertFalse((loop.inbox / "a.json").exists())

    def test_a_result_that_is_not_a_terminal_one_does_not_keep_the_record_from_running_and_is_kept_beside_it_as_invalid(self) -> None:
        planted = (
            "not json",
            "[]",
            "",
            json.dumps({"outcome": "stopped"}),
            json.dumps({"outcome": "running"}),
            json.dumps({"request": "a"}),
            json.dumps({"outcome": []}),
            json.dumps({"outcome": {"finished": 1}}),
            json.dumps({"outcome": None}),
            json.dumps({"outcome": 7}),
            json.dumps({"outcome": ["finished"]}),
        )
        for text in planted:
            with self.subTest(text=text):
                loop = self.loop({"a.json": Outcome("finished", 0)})
                loop.put("a.json", json.dumps(RECORD))
                (loop.inbox / "results").mkdir()
                (loop.inbox / "results" / "a.json").write_text(text)
                loop.serve()
                self.assertEqual(["a.json"], loop.ran)
                self.assertEqual("finished", json.loads((loop.inbox / "results" / "a.json").read_text())["outcome"])
                self.assertEqual(text, (loop.inbox / "results" / "a.json.invalid").read_text())
                # The event names the request by its run ID and never the path of the result in the configured inbox.
                self.assertTrue(any("result_invalid" in line and '"request": "a"' in line for line in loop.logged), loop.logged)
                self.assertFalse(any(str(loop.inbox) in line for line in loop.logged), loop.logged)
                self.assertTrue((loop.inbox / "done" / "a.json").is_file())

    def test_a_valid_terminal_result_is_not_renamed_and_nothing_is_logged(self) -> None:
        for outcome in ("finished", "failed"):
            with self.subTest(outcome=outcome):
                loop = self.loop({})
                loop.put("a.json", json.dumps(RECORD))
                (loop.inbox / "results").mkdir()
                (loop.inbox / "results" / "a.json").write_text(json.dumps({"request": "a", "outcome": outcome, "exit_code": 0, "error": ""}))
                loop.serve()
                self.assertEqual([], loop.ran)
                self.assertFalse((loop.inbox / "results" / "a.json.invalid").exists())
                self.assertEqual([SERVE_START], loop.logged)

    def test_an_invalid_result_that_cannot_be_renamed_is_logged_and_still_counts_as_no_result(self) -> None:
        loop = self.loop({})
        (loop.inbox / "results").mkdir()
        (loop.inbox / "results" / "a.json").write_text("not json")
        with mock.patch("os.replace", side_effect=PermissionError("read-only")):
            self.assertIsNone(kept_outcome(loop.inbox, loop.inbox / "a.json", lambda event, **fields: loop.logged.append(event)))
        self.assertEqual(["result_invalid", "result_invalid_not_kept"], loop.logged)

    def planted_result(self, plant: Callable[[Path], object]) -> Loop:
        loop = self.loop({"a.json": Outcome("finished", 0)})
        loop.put("a.json", json.dumps(RECORD))
        (loop.inbox / "results").mkdir()
        plant(loop.inbox / "results" / "a.json")
        loop.serve()
        return loop

    def assert_set_aside(self, loop: Loop) -> None:
        self.assertEqual(["a.json"], loop.ran)
        self.assertEqual("finished", json.loads((loop.inbox / "results" / "a.json").read_text())["outcome"])
        self.assertTrue((loop.inbox / "results" / "a.json.invalid").exists())
        self.assertTrue(any("result_invalid" in line for line in loop.logged), loop.logged)
        self.assertTrue((loop.inbox / "done" / "a.json").is_file())

    def test_a_result_file_that_cannot_be_judged_never_stops_the_serve_loop_and_is_set_aside(self) -> None:
        padded = json.dumps({"outcome": "finished", "pad": "x" * 70_000})
        cases: dict[str, Callable[[Path], object]] = {
            "the reviewers deeply nested array of 256 KB": lambda path: path.write_text(nested(128_000)),
            "a nested array under the size cap": lambda path: path.write_text(nested(30_000)),
            "a file that cannot be opened": unreadable,
            "a result that is too large": lambda path: path.write_text(padded),
            "bytes that are not UTF-8": lambda path: path.write_bytes(b'{"outcome": "\xff"}'),
            "a directory in place of the file": lambda path: path.mkdir(),
        }
        for label, plant in cases.items():
            with self.subTest(case=label):
                self.assert_set_aside(self.planted_result(plant))

    def test_a_result_that_raises_a_recursion_error_while_it_is_parsed_is_invalid_and_does_not_raise(self) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="replay_result_")
        self.addCleanup(scratch.cleanup)
        path = Path(scratch.name) / "a.json"
        path.write_text(nested(100))
        with mock.patch("json.loads", side_effect=RecursionError("maximum recursion depth exceeded")):
            outcome, reason = serve_module.read_result(path)
        self.assertIsNone(outcome)
        self.assertIn("RecursionError", reason)

    def test_read_result_leaves_no_descriptor_open_on_any_path(self) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="replay_descriptors_")
        self.addCleanup(scratch.cleanup)
        folder = Path(scratch.name)
        plants: dict[str, Callable[[Path], object]] = {
            "a directory": lambda path: path.mkdir(),
            "a fifo": lambda path: os.mkfifo(path),
            "an unreadable file": unreadable,
            "a valid result": lambda path: path.write_text(json.dumps({"outcome": "finished"})),
            "a result that is too large": lambda path: path.write_text(json.dumps({"outcome": "finished", "pad": "x" * 70_000})),
            "text that is not JSON": lambda path: path.write_text("not json"),
            "no file": lambda path: None,
        }
        for label, plant in plants.items():
            with self.subTest(case=label):
                path = folder / label.replace(" ", "_")
                plant(path)
                before = open_descriptors()
                for _ in range(20):
                    read_result(path)
                self.assertEqual(before, open_descriptors())

    def test_a_fifo_in_place_of_the_result_file_is_set_aside_without_a_wait(self) -> None:
        self.assert_set_aside(self.planted_result(lambda path: os.mkfifo(path)))

    def test_a_valid_terminal_result_at_the_size_cap_is_kept_and_one_byte_more_is_not(self) -> None:
        def sized(size: int) -> str:
            base = json.dumps({"request": "a", "outcome": "finished", "exit_code": 0, "error": "", "pad": ""})
            return json.dumps({"request": "a", "outcome": "finished", "exit_code": 0, "error": "", "pad": "x" * (size - len(base))})

        loop = self.planted_result(lambda path: path.write_text(sized(serve_module.RESULT_LIMIT_BYTES)))
        self.assertEqual([], loop.ran)
        self.assertFalse((loop.inbox / "results" / "a.json.invalid").exists())
        self.assert_set_aside(self.planted_result(lambda path: path.write_text(sized(serve_module.RESULT_LIMIT_BYTES + 1))))

    def test_a_planted_invalid_result_still_counts_the_start_and_three_stops_with_it_fail_the_request(self) -> None:
        loop = self.loop({"a.json": Outcome("stopped", 2)})
        loop.put("a.json", json.dumps(RECORD))
        (loop.inbox / "results").mkdir()
        (loop.inbox / "results" / "a.json").write_text(json.dumps({"outcome": []}))
        (loop.inbox / "a.attempts").write_text("3\n")
        loop.serve()
        self.assertEqual([], loop.ran)
        self.assertEqual("failed", json.loads((loop.inbox / "results" / "a.json").read_text())["outcome"])

    def test_a_stop_while_waiting_returns_at_once(self) -> None:
        loop = self.loop({}, sleeps_before_stop=1)
        self.assertEqual(0, loop.serve())
        self.assertEqual(1, loop.sleeps)

    def test_only_json_files_are_requests(self) -> None:
        loop = self.loop({})
        loop.put("a.json.writing", json.dumps(RECORD))
        loop.serve()
        self.assertEqual([], loop.ran)


class ServeStartTest(unittest.TestCase):
    """The loop's start-up check of its own files: the health file is a ``.json`` file too, so inside the inbox the loop would take it for a request."""

    def start(self, health_of: Callable[[Path], Path], before: Callable[[Path], None] = lambda inbox: None) -> tuple[int, list[str], list[str], list[str]]:
        folder = tempfile.TemporaryDirectory(prefix="replay_start_")
        self.addCleanup(folder.cleanup)
        inbox = Path(folder.name) / "inbox"
        inbox.mkdir()
        (inbox / "link").symlink_to(inbox, target_is_directory=True)
        before(inbox)
        self.inbox = inbox
        logged: list[str] = []
        ran: list[str] = []

        def run_request(path: Path, beat: Callable[[], None]) -> Outcome:
            ran.append(path.name)
            return Outcome("finished", 0)

        stop = [False]
        shown = io.StringIO()
        with contextlib.redirect_stderr(shown):
            code = serve(
                inbox,
                health_of(inbox).parent,  # the service takes its state folder; the health file is health.json in it
                run_request,
                lambda: stop[0],
                Clock(),
                lambda seconds: stop.__setitem__(0, True),
                1.0,
                lambda event, **fields: logged.append(json.dumps({"event": event, **fields})),
            )
        files = sorted(str(path.relative_to(folder.name)) for path in Path(folder.name).rglob("*") if path.is_file())
        self.shown = reply_row("", shown.getvalue(), code) if shown.getvalue() else None
        return code, files, logged, ran

    def test_a_file_in_place_of_the_inbox_ends_the_start_with_one_table_line_and_no_serve_start(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="replay_start_")))
        inbox = folder / "ordinary_file"
        inbox.write_text("synthetic")
        state = folder / "state"
        state.mkdir()
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
            code = program().main(["serve", "--inbox", str(inbox), "--state", str(state)])
        self.assertNotIn("serve_start", err.getvalue())
        row = reply_row(out.getvalue(), err.getvalue(), code) or ""
        self.assertIn(row, results.TABLE, err.getvalue())
        self.assertEqual((results.TABLE[row].status, "", results.line(row)), (code, out.getvalue(), err.getvalue()))

    def test_a_folder_in_place_of_the_health_file_ends_the_start_with_one_table_line_and_no_serve_start(self) -> None:
        """The start was logged before the first health write, so a refused start showed it before its row (review half A, L1)."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="replay_start_")))
        state = folder / "state"
        (state / "health.json").mkdir(parents=True)
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
            code = program().main(["serve", "--inbox", str(folder / "inbox"), "--state", str(state)])
        row = reply_row(out.getvalue(), err.getvalue(), code) or ""
        self.assertIn(row, results.TABLE, err.getvalue())
        self.assertEqual((results.TABLE[row].status, "", results.line(row)), (code, out.getvalue(), err.getvalue()))

    def test_a_health_file_inside_the_inbox_stops_the_start_with_exit_2_and_a_fixed_code_and_nothing_is_written(self) -> None:
        for label, health_of in {
            "in the inbox": lambda inbox: inbox / "health.json",
            "in a folder of the inbox": lambda inbox: inbox / "done" / "health.json",
            "through a link": lambda inbox: inbox / "link" / "health.json",
            "through a parent": lambda inbox: inbox.parent / "elsewhere" / ".." / "inbox" / "health.json",
        }.items():
            with self.subTest(label):
                code, files, logged, ran = self.start(health_of)
                self.assertEqual(2, code)
                self.assertEqual([], files)
                self.assertEqual([], ran)
                self.assertEqual(([], HEALTH_ROW), (logged, self.shown))

    def test_a_health_file_that_is_a_link_in_the_inbox_is_refused_and_the_link_stays(self) -> None:
        def link_out(target: str) -> Callable[[Path], Path]:
            def make(inbox: Path) -> Path:
                (inbox.parent / "outside").mkdir(exist_ok=True)
                link = inbox / "health.json"
                link.symlink_to(target if target.startswith("..") else inbox.parent / target)
                return link

            return make

        for label, health_of in {
            "a link to a file outside": link_out("outside/health.json"),
            "a relative link to a file outside": link_out("../outside/health.json"),
        }.items():
            with self.subTest(label):
                code, files, logged, ran = self.start(health_of)
                self.assertEqual((2, [], []), (code, files, ran))
                self.assertEqual(([], HEALTH_ROW), (logged, self.shown))
                self.assertTrue((self.inbox / "health.json").is_symlink(), "the link must still be the link")

    def test_a_health_file_that_is_a_link_outside_the_inbox_to_a_file_in_it_is_refused(self) -> None:
        def link_in(inbox: Path) -> Path:
            link = inbox.parent / "health.json"
            link.symlink_to(inbox / "health.json")
            return link

        code, files, logged, _ = self.start(link_in)
        self.assertEqual((2, []), (code, files))
        self.assertEqual(([], HEALTH_ROW), (logged, self.shown))

    def test_a_service_folder_that_is_the_inbox_stops_the_start_with_exit_2_and_a_fixed_code_before_anything_is_written(self) -> None:
        for name in SERVICE_FOLDERS:
            for label, target in {
                "a link to the inbox": lambda inbox: inbox,
                "a relative link": lambda inbox: Path("."),
                "a link through a link": lambda inbox: inbox / "link",
            }.items():
                with self.subTest(folder=name, link=label):

                    def plant(inbox: Path, name: str = name, target: Callable[[Path], Path] = target) -> None:
                        (inbox / name).symlink_to(target(inbox), target_is_directory=True)

                    code, files, logged, ran = self.start(lambda inbox: inbox.parent / "health.json", plant)
                    self.assertEqual((2, [], []), (code, files, ran))
                    self.assertEqual(([], SERVICE_FOLDER_ROW), (logged, self.shown))
                    self.assertEqual(sorted(["link", name]), sorted(path.name for path in self.inbox.iterdir()))

    @unittest.skipUnless(case_insensitive_volume(), "the volume tells the inbox's name in another case apart")
    def test_a_service_folder_that_links_to_the_inbox_by_another_spelling_stops_the_start_on_a_case_insensitive_volume(self) -> None:
        def plant(inbox: Path) -> None:
            (inbox / "done").symlink_to(inbox.parent / "INBOX", target_is_directory=True)

        code, files, logged, _ = self.start(lambda inbox: inbox.parent / "health.json", plant)
        self.assertEqual((2, []), (code, files))
        self.assertEqual(([], SERVICE_FOLDER_ROW), (logged, self.shown))

    def test_a_service_folder_that_is_a_link_to_another_folder_starts_the_service(self) -> None:
        for name in SERVICE_FOLDERS:
            with self.subTest(name):

                def plant(inbox: Path, name: str = name) -> None:
                    (inbox.parent / "elsewhere").mkdir()
                    (inbox / name).symlink_to(inbox.parent / "elsewhere", target_is_directory=True)

                code, _, logged, _ = self.start(lambda inbox: inbox.parent / "health.json", plant)
                self.assertEqual((0, [SERVE_START]), (code, logged))

    def test_a_health_file_with_a_malformed_path_stops_the_start_with_exit_2_and_the_fixed_code_invalid_path(self) -> None:
        for label, text in MALFORMED_PATHS.items():
            with self.subTest(label):

                def health_of(inbox: Path, text: str = text) -> Path:
                    return inbox.parent / text / "health.json"  # the state folder that holds the health file has the malformed name

                code, files, logged, _ = self.start(health_of)
                self.assertEqual((2, []), (code, files))
                self.assertEqual(([], INVALID_PATH_ROW), (logged, self.shown))

    def test_a_health_file_inside_an_inbox_that_does_not_exist_yet_leaves_the_inbox_uncreated(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="replay_start_")
        self.addCleanup(folder.cleanup)
        inbox = Path(folder.name) / "inbox"
        code = serve(inbox, inbox, lambda path, beat: Outcome("finished", 0), lambda: True, Clock(), lambda seconds: None, 1.0)
        self.assertEqual(2, code)
        self.assertEqual([], list(Path(folder.name).iterdir()))

    def test_a_health_file_beside_the_inbox_starts_the_service(self) -> None:
        for label, health_of in {
            "beside the inbox": lambda inbox: inbox.parent / "health.json",
            "in a folder whose name begins with the inbox's": lambda inbox: inbox.parent / "inbox_state" / "health.json",
        }.items():
            with self.subTest(label):
                code, files, logged, _ = self.start(health_of)
                self.assertEqual((0, [SERVE_START]), (code, logged))
                self.assertEqual(1, sum(name.endswith("health.json") for name in files), files)


class ResultSizeTest(unittest.TestCase):
    """The writer and the reader of a result file share one limit, so every result the service writes is a result it reads back."""

    def request(self, name: str = "a") -> Path:
        return Path("/inbox") / f"{name}.json"

    def test_a_result_that_is_short_is_written_as_it_was_and_the_fields_are_the_known_four(self) -> None:
        written = result_text(self.request(), Outcome("failed", 2, "KafkaStartError: the broker cannot be reached"))
        self.assertEqual({"request": "a", "outcome": "failed", "exit_code": 2, "error": "KafkaStartError: the broker cannot be reached"}, json.loads(written))
        self.assertEqual({"request": "a", "outcome": "finished", "exit_code": 0, "error": ""}, json.loads(result_text(self.request(), Outcome("finished", 0))))

    def test_the_largest_result_that_each_failure_kind_can_give_is_under_the_limit_and_valid(self) -> None:
        long_name = "é" * 120
        kinds: dict[str, Outcome] = {
            "a gate refusal of every manifest entry": Outcome("failed", 3, gate_refusal_text(6389)),
            "a gate refusal far larger": Outcome("failed", 3, gate_refusal_text(60_000, Cause.VERSION_SUBSTITUTED)),
            "an error with a huge text": Outcome("failed", 2, "ValueError: " + "x" * 5_000_000),
            "an error whose text escapes to six bytes a character": Outcome("failed", 2, '\x01é"\\' * 3_000_000),
            "an error of characters outside the plane": Outcome("failed", 2, "\U0001f600" * 1_000_000),
            "the count of stops": Outcome("failed", 2, serve_module.STOPPED_TOO_OFTEN),
            "a finish": Outcome("finished", 0),
        }
        for label, outcome in kinds.items():
            for name in ("a", long_name):
                with self.subTest(kind=label, request=name[:3]):
                    written = result_text(self.request(name), outcome)
                    self.assertLessEqual(len(written.encode()), serve_module.RESULT_LIMIT_BYTES)
                    document = json.loads(written)
                    self.assertIn(document["outcome"], serve_module.TERMINAL_OUTCOMES)
                    self.assertNotIn("reason", document, "the cut error text was too wide, so the result fell back to the short failure")

    def test_a_result_that_is_still_too_large_is_replaced_by_a_short_failure_with_a_reason_code_and_never_raises(self) -> None:
        written = result_text(self.request(), Outcome("failed", 3, "x" * 200_000))
        self.assertLessEqual(len(written.encode()), 1_000)
        self.assertEqual({"outcome": "failed", "exit_code": 2, "error": "replay_result_too_large"}, json.loads(written))


class CrashLoopTest(unittest.TestCase):
    """A request that stops the whole service is counted at each start, so a service that restarts on it cannot loop for ever, whatever the error."""

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="replay_crash_")
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.inbox = self.root / "inbox"
        self.inbox.mkdir()
        self.ran: list[str] = []
        self.stop = False

    def put(self, name: str) -> None:
        (self.inbox / f"{name}.json").write_text(json.dumps(RECORD))
        (self.inbox / f"{name}.reference").write_text(REFERENCE)

    def start(self, run_request: Callable[[Path, Callable[[], None]], Outcome]) -> int:
        self.stop = False

        def sleep(seconds: float) -> None:
            self.stop = True

        return serve(self.inbox, self.root, run_request, lambda: self.stop, Clock(), sleep, 1.0)

    def crash_on_a(self, path: Path, beat: Callable[[], None]) -> Outcome:
        self.ran.append(path.name)
        if path.name == "a.json":
            raise KeyError("an error that nothing handles")
        return Outcome("finished", 0)

    def test_no_result_is_written_after_the_stop_was_seen_whatever_the_request_ended_in_and_the_next_start_repeats_it(self) -> None:
        endings: dict[str, Exception | Outcome] = {
            "a value error": ValueError("a value"),
            "an arithmetic error": OverflowError("int too large"),
            "a gate refusal": Outcome("failed", 3, "an object version was refused"),
            "a failed run": Outcome("failed", 2, "KafkaStartError: the broker cannot be reached"),
            "a finish": Outcome("finished", 0),
        }
        for label, ending in endings.items():
            with self.subTest(ending=label):
                self.setUp()
                self.put("a")

                def run(path: Path, beat: Callable[[], None], ending: Exception | Outcome = ending) -> Outcome:
                    self.ran.append(path.name)
                    self.stop = True
                    if isinstance(ending, Exception):
                        raise ending
                    return ending

                self.assertEqual(0, self.start(run))
                self.assertEqual(["a.json"], self.ran)
                self.assertTrue((self.inbox / "a.json").is_file())
                self.assertTrue((self.inbox / "a.reference").is_file())
                self.assertFalse((self.inbox / "results" / "a.json").exists())
                self.assertFalse((self.inbox / "failed").exists() or (self.inbox / "done").exists())
                self.assertEqual("0", (self.inbox / "a.attempts").read_text().strip())
                self.assertEqual(0, self.start(lambda path, beat: Outcome("finished", 0)))
                self.assertTrue((self.inbox / "done" / "a.json").is_file())

    def test_control_a_gate_refusal_and_an_error_without_a_stop_are_kept_as_failed(self) -> None:
        for ending in (Outcome("failed", 3, "an object version was refused"), ValueError("a value")):
            with self.subTest(ending=type(ending).__name__):
                self.setUp()
                self.put("a")

                def run(path: Path, beat: Callable[[], None], ending: Exception | Outcome = ending) -> Outcome:
                    if isinstance(ending, Exception):
                        raise ending
                    return ending

                self.assertEqual(0, self.start(run))
                result = json.loads((self.inbox / "results" / "a.json").read_text())
                self.assertEqual("failed", result["outcome"])
                self.assertTrue((self.inbox / "failed" / "a.json").is_file())
                self.assertFalse((self.inbox / "a.json").exists())

    def test_a_request_that_stops_the_service_three_starts_in_a_row_fails_on_the_fourth_and_the_next_request_runs(self) -> None:
        self.put("a")
        self.put("b")
        for count in (1, 2, 3):
            with self.assertRaises(KeyError):
                self.start(self.crash_on_a)
            self.assertEqual(str(count), (self.inbox / "a.attempts").read_text().strip())
        self.assertEqual(["a.json"] * 3, self.ran)
        self.assertEqual(0, self.start(self.crash_on_a))
        self.assertEqual(["a.json"] * 3 + ["b.json"], self.ran)
        result = json.loads((self.inbox / "results" / "a.json").read_text())
        self.assertEqual(("failed", serve_module.STOPPED_TOO_OFTEN), (result["outcome"], result["error"]))
        self.assertTrue((self.inbox / "failed" / "a.json").is_file())
        self.assertTrue((self.inbox / "failed" / "a.reference").is_file())
        self.assertTrue((self.inbox / "done" / "b.json").is_file())
        self.assertEqual([], sorted(path.name for path in self.inbox.glob("*.attempts")))

    def fail_checking_a(self) -> Any:
        """Make the check of the request ``a.json`` raise an error that nothing handles, as a defect in the check would."""
        original = serve_module.queued_record

        def queued(request: Path) -> RunRecord:
            if request.name == "a.json":
                raise KeyError("an error that nothing handles")
            return original(request)

        return mock.patch.object(serve_module, "queued_record", queued)

    def test_an_unexpected_error_while_a_request_is_checked_counts_as_a_start_so_three_in_a_row_fail_it_on_the_fourth_and_the_next_request_runs(self) -> None:
        self.put("a")
        self.put("b")
        with self.fail_checking_a():
            for count in (1, 2, 3):
                with self.assertRaises(KeyError):
                    self.start(lambda path, beat: Outcome("finished", 0))
                self.assertEqual(str(count), (self.inbox / "a.attempts").read_text().strip())
            self.assertEqual(0, self.start(self.crash_on_a))
        self.assertEqual(["b.json"], self.ran)
        result = json.loads((self.inbox / "results" / "a.json").read_text())
        self.assertEqual(("failed", serve_module.STOPPED_TOO_OFTEN), (result["outcome"], result["error"]))
        self.assertTrue((self.inbox / "failed" / "a.json").is_file())
        self.assertTrue((self.inbox / "done" / "b.json").is_file())
        self.assertEqual([], sorted(path.name for path in self.inbox.glob("*.attempts")))

    def test_an_ordinary_refusal_is_not_counted_however_often_it_is_met(self) -> None:
        (self.inbox / "a.json").write_text("not json")
        (self.inbox / "a.reference").write_text(REFERENCE)
        written: list[str] = []

        def recording(path: Path, data: str | bytes, **options: Any) -> None:
            written.append(path.name)
            replace_owned_file(path, data, **options)

        with mock.patch.object(serve_module, "replace_owned_file", recording):
            self.assertEqual(0, self.start(self.crash_on_a))
        self.assertEqual([], [name for name in written if name.endswith(".attempts")], written)
        self.assertEqual([], self.ran)
        self.assertEqual([], sorted(path.name for path in self.inbox.glob("*.attempts")))
        self.assertTrue((self.inbox / "failed" / "a.json").is_file())

    def test_two_stops_then_a_finish_is_not_a_failure_and_the_count_goes_with_the_archived_request(self) -> None:
        self.put("a")
        for _ in range(2):
            with self.assertRaises(KeyError):
                self.start(self.crash_on_a)
        self.assertEqual(0, self.start(lambda path, beat: Outcome("finished", 0)))
        self.assertTrue((self.inbox / "done" / "a.json").is_file())
        self.assertEqual([], sorted(path.name for path in self.inbox.glob("*.attempts")))

    def test_a_stop_by_signal_is_not_counted_so_any_number_of_deploys_keep_the_run(self) -> None:
        self.put("a")
        for _ in range(6):
            self.start(lambda path, beat: Outcome("stopped", 2))
            self.assertTrue((self.inbox / "a.json").is_file())
        self.assertEqual("0", (self.inbox / "a.attempts").read_text().strip())
        self.assertEqual(0, self.start(lambda path, beat: Outcome("finished", 0)))
        self.assertTrue((self.inbox / "done" / "a.json").is_file())

    def test_an_arithmetic_or_value_error_of_a_replay_fails_that_request_at_once_and_the_next_runs(self) -> None:
        # The kept result holds the row of the error's class (``held_output.describe``), never its text.
        arithmetic = "replay_stopped_arithmetic_error"
        ERROR_ROWS = {"OverflowError": arithmetic, "ZeroDivisionError": arithmetic, "ValueError": "replay_stopped_value_error"}
        for error in (OverflowError("int too large"), ZeroDivisionError("division"), ValueError("a value")):
            with self.subTest(error=type(error).__name__):
                self.setUp()
                self.put("a")
                self.put("b")

                def run(path: Path, beat: Callable[[], None], error: Exception = error) -> Outcome:
                    self.ran.append(path.name)
                    if path.name == "a.json":
                        raise error
                    return Outcome("finished", 0)

                self.assertEqual(0, self.start(run))
                self.assertEqual(["a.json", "b.json"], self.ran)
                result = json.loads((self.inbox / "results" / "a.json").read_text())
                self.assertEqual(("failed", 2, ERROR_ROWS[type(error).__name__]), (result["outcome"], result["exit_code"], result["error"]))
                self.assertTrue((self.inbox / "failed" / "a.json").is_file())
                self.assertTrue((self.inbox / "done" / "b.json").is_file())

    def test_a_queued_record_with_a_speed_that_overflows_the_loop_fails_without_a_run(self) -> None:
        (self.inbox / "a.json").write_text(json.dumps({**RECORD, "speed": 5e-324}))
        (self.inbox / "a.reference").write_text(REFERENCE)
        self.put("b")
        self.assertEqual(0, self.start(self.crash_on_a))
        self.assertEqual(["b.json"], self.ran)
        self.assertTrue((self.inbox / "failed" / "a.json").is_file())


class HealthTest(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="replay_health_")
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "health.json"

    def write(self, status: str, updated: object) -> None:
        self.path.write_text(json.dumps({"status": status, "updated": updated, "request": "", "last": None}))

    def test_a_fresh_waiting_or_running_file_is_healthy(self) -> None:
        for status in ("waiting", "running"):
            with self.subTest(status=status):
                self.write(status, 1000.0)
                self.assertTrue(healthy(self.path, 1000.0 + 60, 60))

    def test_a_stamp_in_the_future_or_not_finite_is_unhealthy_and_the_limits_are_the_edges(self) -> None:
        for stamp in (1000.0 + 1, 1000.0 + 10**6, float("inf"), float("-inf"), float("nan"), True, "1000"):
            with self.subTest(stamp=stamp):
                self.write("waiting", stamp)
                self.assertFalse(healthy(self.path, 1000.0, 60))
        self.write("running", 1000.0)
        self.assertTrue(healthy(self.path, 1000.0, 60))
        self.assertFalse(healthy(self.path, 1000.0 + 61, 60))

    def test_a_stale_stopped_absent_or_unreadable_file_is_unhealthy(self) -> None:
        self.write("waiting", 1000.0)
        self.assertFalse(healthy(self.path, 1000.0 + 61, 60))
        self.write("stopped", 1000.0)
        self.assertFalse(healthy(self.path, 1000.0, 60))
        self.path.write_text("not json")
        self.assertFalse(healthy(self.path, 1000.0, 60))
        self.path.unlink()
        self.assertFalse(healthy(self.path, 1000.0, 60))


class SubmitTest(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="replay_submit_")
        self.addCleanup(folder.cleanup)
        self.inbox = Path(folder.name) / "inbox"
        self.name = "replay_0a1b2c3d"

    def files(self) -> list[str]:
        return sorted(str(path.relative_to(self.inbox)) for path in self.inbox.rglob("*") if path.is_file())

    def test_a_valid_record_lands_in_the_inbox_under_its_run_id_once_with_its_reference_beside_it(self) -> None:
        text = json.dumps(RECORD)
        self.assertEqual("submitted", submit(self.inbox, text, REFERENCE))
        self.assertEqual("already submitted", submit(self.inbox, text, REFERENCE))
        self.assertEqual(
            [f"locks/{self.name}", f"{self.name}.json", f"{self.name}.reference", f"reserved/{self.name}", f"reserved/{self.name}.reference"], self.files()
        )
        self.assertEqual(text, (self.inbox / f"{self.name}.json").read_text())
        self.assertEqual(REFERENCE, (self.inbox / f"{self.name}.reference").read_text())
        self.assertEqual(text, (self.inbox / "reserved" / self.name).read_text())
        self.assertEqual(REFERENCE, (self.inbox / "reserved" / f"{self.name}.reference").read_text())

    def test_a_record_already_done_is_not_submitted_again(self) -> None:
        text = json.dumps(RECORD)
        submit(self.inbox, text, REFERENCE)
        (self.inbox / "done").mkdir()
        for suffix in (".json", ".reference"):
            (self.inbox / f"{self.name}{suffix}").rename(self.inbox / "done" / f"{self.name}{suffix}")
        self.assertEqual("already submitted", submit(self.inbox, text, REFERENCE))
        self.assertFalse((self.inbox / f"{self.name}.json").exists())

    def test_another_record_under_the_same_run_id_is_refused_and_the_first_kept(self) -> None:
        submit(self.inbox, json.dumps(RECORD), REFERENCE)
        with self.assertRaises(SubmitError):
            submit(self.inbox, json.dumps({**RECORD, "speed": 120.0}), REFERENCE)
        self.assertEqual(json.dumps(RECORD), (self.inbox / f"{self.name}.json").read_text())
        self.assertEqual(json.dumps(RECORD), (self.inbox / "reserved" / self.name).read_text())

    def test_the_same_record_with_another_reference_is_refused_and_the_first_kept(self) -> None:
        submit(self.inbox, json.dumps(RECORD), REFERENCE)
        with self.assertRaises(SubmitError):
            submit(self.inbox, json.dumps(RECORD), OTHER_REFERENCE)
        self.assertEqual(REFERENCE, (self.inbox / f"{self.name}.reference").read_text())

    def test_the_reservation_outlives_the_archival_and_the_loss_of_the_archived_files(self) -> None:
        text = json.dumps(RECORD)
        submit(self.inbox, text, REFERENCE)
        folder = tempfile.TemporaryDirectory(prefix="replay_submit_serve_")
        self.addCleanup(folder.cleanup)
        ran: list[str] = []

        def run_request(path: Path, beat: object) -> Outcome:
            ran.append(path.name)
            return Outcome("finished", 0)

        serve_until_idle(self.inbox, Path(folder.name), run_request)
        self.assertEqual([f"{self.name}.json"], ran)
        self.assertTrue((self.inbox / "done" / f"{self.name}.json").is_file())
        self.assertEqual(text, (self.inbox / "reserved" / self.name).read_text())
        self.assertEqual("already submitted", submit(self.inbox, text, REFERENCE))
        for path in (self.inbox / "done" / f"{self.name}.json", self.inbox / "done" / f"{self.name}.reference", self.inbox / "results" / f"{self.name}.json"):
            path.unlink()
        with self.assertRaises(SubmitError):
            submit(self.inbox, json.dumps({**RECORD, "speed": 120.0}), REFERENCE)
        self.assertFalse((self.inbox / f"{self.name}.json").exists())

    def test_a_submit_that_stopped_after_the_reservation_is_completed_by_the_same_submit_again(self) -> None:
        text = json.dumps(RECORD)
        submit(self.inbox, text, REFERENCE)
        for suffix in (".json", ".reference"):
            (self.inbox / f"{self.name}{suffix}").unlink()
        self.assertEqual("submitted", submit(self.inbox, text, REFERENCE))
        self.assertEqual(text, (self.inbox / f"{self.name}.json").read_text())
        self.assertEqual("already submitted", submit(self.inbox, text, REFERENCE))

    def race(self, texts: list[str], references: list[str]) -> list[str | SubmitError]:
        results: list[str | SubmitError] = [""] * len(texts)
        barrier = threading.Barrier(len(texts))

        def work(index: int) -> None:
            barrier.wait(timeout=30)
            try:
                results[index] = submit(self.inbox, texts[index], references[index])
            except SubmitError as error:
                results[index] = error

        threads = [threading.Thread(target=work, args=(index,)) for index in range(len(texts))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
            self.assertFalse(thread.is_alive())
        return results

    def test_two_different_records_submitted_at_once_under_one_run_id_give_one_success_and_one_refusal(self) -> None:
        for round_ in range(40):
            with self.subTest(round=round_):
                folder = tempfile.TemporaryDirectory(prefix="replay_submit_race_")
                self.addCleanup(folder.cleanup)
                self.inbox = Path(folder.name) / "inbox"
                first, second = json.dumps(RECORD), json.dumps({**RECORD, "speed": 120.0})
                results = self.race([first, second], [REFERENCE, REFERENCE])
                self.assertEqual(1, sum(result == "submitted" for result in results), results)
                self.assertEqual(1, sum(isinstance(result, SubmitError) for result in results), results)
                winner = first if results[0] == "submitted" else second
                self.assertEqual(winner, (self.inbox / f"{self.name}.json").read_text())
                self.assertEqual([f"{self.name}.json"], sorted(path.name for path in self.inbox.glob("*.json")))

    def test_the_same_record_submitted_at_once_leaves_one_queue_entry_and_no_refusal(self) -> None:
        for round_ in range(40):
            with self.subTest(round=round_):
                folder = tempfile.TemporaryDirectory(prefix="replay_submit_race_")
                self.addCleanup(folder.cleanup)
                self.inbox = Path(folder.name) / "inbox"
                results = self.race([json.dumps(RECORD)] * 3, [REFERENCE] * 3)
                self.assertTrue(all(result in ("submitted", "already submitted") for result in results), results)
                self.assertEqual([f"{self.name}.json"], sorted(path.name for path in self.inbox.glob("*.json")))
                self.assertEqual(json.dumps(RECORD), (self.inbox / f"{self.name}.json").read_text())

    def test_a_timing_field_that_is_not_a_finite_number_from_0_to_86400_is_refused_and_nothing_lands(self) -> None:
        for field in TIMING_FIELDS:
            for value in BAD_TIMES:
                with self.subTest(field=field, value=value), self.assertRaises(SubmitError) as caught:
                    submit(self.inbox, json.dumps({**RECORD, field: value}), REFERENCE)
                self.assertIn(field, str(caught.exception))
        self.assertFalse(self.inbox.exists() and any(self.inbox.iterdir()))

    def test_the_edges_of_the_timing_range_are_accepted(self) -> None:
        for field in TIMING_FIELDS:
            for value in (0, 86_400, 0.5 if field == "idle_checkpoint_seconds" else 1):
                with self.subTest(field=field, value=value):
                    folder = tempfile.TemporaryDirectory(prefix="replay_submit_edge_")
                    self.addCleanup(folder.cleanup)
                    self.assertEqual("submitted", submit(Path(folder.name) / "inbox", json.dumps({**RECORD, field: value}), REFERENCE))

    def test_an_invalid_record_run_id_or_reference_is_refused_and_nothing_lands(self) -> None:
        cases = [("not json", REFERENCE), (json.dumps({**RECORD, "rooms": "one"}), REFERENCE), (json.dumps({**RECORD, "run_id": "../escape"}), REFERENCE)]
        cases += [(json.dumps(RECORD), "not json"), (json.dumps(RECORD), "{}"), (json.dumps(RECORD), "")]
        for text, reference in cases:
            with self.subTest(text=text[:30], reference=reference[:10]), self.assertRaises(SubmitError):
                submit(self.inbox, text, reference)
        self.assertFalse(self.inbox.exists() and any(self.inbox.iterdir()))

    def test_a_record_whose_state_folder_shares_a_place_with_the_inbox_is_refused_with_a_fixed_code_and_nothing_is_written(self) -> None:
        for label, state_dir_of in OVERLAPPING_STATE_DIRS.items():
            with self.subTest(label):
                folder = tempfile.TemporaryDirectory(prefix="replay_submit_")
                self.addCleanup(folder.cleanup)
                inbox = Path(folder.name) / "inbox"
                inbox.mkdir()
                with self.assertRaisesRegex(SubmitError, f"^{STATE_DIR_CODE}: ") as caught:
                    submit(inbox, json.dumps({**RECORD, "state_dir": state_dir_of(inbox)}), REFERENCE)
                self.assertNotIn(str(inbox), str(caught.exception))
                self.assertEqual([], sorted(str(path.relative_to(inbox)) for path in inbox.rglob("*")))

    def test_a_record_whose_state_folder_shares_no_place_with_the_inbox_is_submitted(self) -> None:
        for label, state_dir_of in SEPARATE_STATE_DIRS.items():
            with self.subTest(label):
                folder = tempfile.TemporaryDirectory(prefix="replay_submit_")
                self.addCleanup(folder.cleanup)
                inbox = Path(folder.name) / "inbox"
                self.assertEqual("submitted", submit(inbox, json.dumps({**RECORD, "state_dir": state_dir_of(inbox)}), REFERENCE))

    def refused(self, record: dict[str, Any], code: str) -> None:
        """The submission is refused with the fixed ``code`` and nothing is written in the inbox."""
        with self.assertRaisesRegex(SubmitError, f"^{code}: ") as caught:
            submit(self.inbox, json.dumps(record), REFERENCE)
        self.assertNotIn(str(self.inbox), str(caught.exception))
        self.assertEqual([], sorted(str(path.relative_to(self.inbox)) for path in self.inbox.rglob("*")) if self.inbox.exists() else [])

    def test_a_record_whose_read_log_is_in_the_inbox_is_refused_with_a_fixed_code_and_nothing_is_written(self) -> None:
        for label, read_log_of in READ_LOGS_IN_THE_INBOX.items():
            with self.subTest(label):
                self.setUp()
                self.inbox.mkdir()
                self.refused(with_read_log(read_log_of(self.inbox)), READ_LOG_CODE)

    def test_a_record_whose_read_log_is_outside_the_inbox_is_submitted(self) -> None:
        for label, read_log_of in READ_LOGS_OUTSIDE_THE_INBOX.items():
            with self.subTest(label):
                self.setUp()
                self.assertEqual("submitted", submit(self.inbox, json.dumps(with_read_log(read_log_of(self.inbox))), REFERENCE))

    def test_a_malformed_state_folder_or_read_log_is_refused_with_the_fixed_code_invalid_path_and_the_command_exits_2(self) -> None:
        for label, text in MALFORMED_PATHS.items():
            for field, record in {"state_dir": {**RECORD, "state_dir": text}, "read_log": with_read_log(text)}.items():
                with self.subTest(label, field=field):
                    self.setUp()
                    self.refused(record, INVALID_PATH_CODE)
                    self.assertEqual(2, self.command(json.dumps(record).encode(), REFERENCE.encode()))
                    self.assertFalse(self.inbox.exists() and any(self.inbox.iterdir()))

    def test_a_relative_state_folder_or_read_log_is_taken_from_the_folder_that_holds_the_inbox_whatever_the_working_folder_is(self) -> None:
        elsewhere = tempfile.TemporaryDirectory(prefix="replay_elsewhere_")
        self.addCleanup(elsewhere.cleanup)
        with working_in(Path(elsewhere.name)):
            for relative in ("inbox", "inbox/runs/replay_0a1b2c3d", "."):
                with self.subTest(relative):
                    self.refused({**RECORD, "state_dir": relative}, STATE_DIR_CODE)
            self.refused(with_read_log("inbox/reads.log"), READ_LOG_CODE)
            self.assertEqual("submitted", submit(self.inbox, json.dumps({**RECORD, "state_dir": "state/replay_0a1b2c3d"}), REFERENCE))

    def test_a_relative_state_folder_is_taken_from_the_folder_that_holds_the_real_inbox_when_the_inbox_is_given_as_a_link(self) -> None:
        self.inbox.mkdir()
        (self.inbox.parent / "aliases").mkdir()
        link = self.inbox.parent / "aliases" / "alias"
        link.symlink_to(self.inbox, target_is_directory=True)
        with self.assertRaisesRegex(SubmitError, f"^{STATE_DIR_CODE}: "):
            submit(link, json.dumps({**RECORD, "state_dir": "inbox/runs/replay_0a1b2c3d"}), REFERENCE)
        self.assertEqual([], self.files())
        self.assertEqual("submitted", submit(link, json.dumps({**RECORD, "state_dir": "state/replay_0a1b2c3d"}), REFERENCE))

    def test_a_service_folder_that_is_the_inbox_refuses_the_submission_with_a_fixed_code_and_writes_nothing(self) -> None:
        for name in SERVICE_FOLDERS:
            with self.subTest(name):
                self.setUp()
                self.inbox.mkdir()
                (self.inbox / name).symlink_to(self.inbox, target_is_directory=True)
                self.refused_with_links(RECORD, SERVICE_FOLDER_CODE, name)

    def refused_with_links(self, record: dict[str, Any], code: str, link: str) -> None:
        with self.assertRaisesRegex(SubmitError, f"^{code}: "):
            submit(self.inbox, json.dumps(record), REFERENCE)
        self.assertEqual([link], sorted(path.name for path in self.inbox.iterdir()))

    @unittest.skipUnless(case_insensitive_volume(), "the volume tells the inbox's name in another case apart")
    def test_a_state_folder_or_read_log_that_spells_the_inbox_in_another_case_is_refused_on_a_case_insensitive_volume(self) -> None:
        self.inbox.mkdir()
        shouted = str(self.inbox.parent / "INBOX")
        self.refused({**RECORD, "state_dir": shouted}, STATE_DIR_CODE)
        self.refused(with_read_log(f"{shouted}/reads.log"), READ_LOG_CODE)

    def plant(self, folder: str, text: str = "", reference: str | None = REFERENCE) -> None:
        """A record that is held under this run ID without a reservation, as one was before reservations existed."""
        target = self.inbox / folder if folder else self.inbox
        target.mkdir(parents=True, exist_ok=True)
        (target / f"{self.name}.json").write_text(text or json.dumps(RECORD))
        if reference is not None:
            (target / f"{self.name}.reference").write_text(reference)

    def test_a_record_held_in_the_inbox_done_or_failed_without_a_reservation_is_already_submitted_and_gets_its_reservation(self) -> None:
        text = json.dumps(RECORD)
        for folder in ("", "done", "failed"):
            with self.subTest(folder=folder):
                self.setUp()
                self.plant(folder)
                self.assertEqual("already submitted", submit(self.inbox, text, REFERENCE))
                self.assertEqual(text, (self.inbox / "reserved" / self.name).read_text())
                self.assertEqual(REFERENCE, (self.inbox / "reserved" / f"{self.name}.reference").read_text())
                self.assertEqual(folder == "", (self.inbox / f"{self.name}.json").exists())
                self.assertEqual("already submitted", submit(self.inbox, text, REFERENCE))

    def test_a_different_record_or_reference_under_an_id_that_a_record_already_holds_is_refused_and_nothing_is_reserved(self) -> None:
        other_record = json.dumps({**RECORD, "speed": 120.0})
        for folder in ("", "done", "failed"):
            for label, text, reference in (("record", other_record, REFERENCE), ("reference", json.dumps(RECORD), OTHER_REFERENCE)):
                with self.subTest(folder=folder, different=label):
                    self.setUp()
                    self.plant(folder)
                    with self.assertRaises(SubmitError):
                        submit(self.inbox, text, reference)
                    self.assertFalse((self.inbox / "reserved").exists())
                    self.assertEqual(json.dumps(RECORD), (self.inbox / folder / f"{self.name}.json").read_text())

    def test_a_record_held_without_its_reference_is_not_the_same_submission(self) -> None:
        for folder in ("", "done", "failed"):
            with self.subTest(folder=folder):
                self.setUp()
                self.plant(folder, reference=None)
                with self.assertRaises(SubmitError):
                    submit(self.inbox, json.dumps(RECORD), REFERENCE)
                self.assertFalse((self.inbox / "reserved").exists())

    def test_a_delayed_submit_waits_for_the_lock_of_its_run_id_and_queues_nothing_when_the_record_was_archived_meanwhile(self) -> None:
        text = json.dumps(RECORD)
        reserved = self.inbox / "reserved"
        reserved.mkdir(parents=True)
        (reserved / self.name).write_text(text)
        (reserved / f"{self.name}.reference").write_text(REFERENCE)
        results: list[str] = []
        with held(self.inbox, self.name):
            thread = threading.Thread(target=lambda: results.append(submit(self.inbox, text, REFERENCE)))
            thread.start()
            thread.join(timeout=0.5)
            self.assertTrue(thread.is_alive())
            self.plant("done")
        thread.join(timeout=30)
        self.assertFalse(thread.is_alive())
        self.assertEqual(["already submitted"], results)
        self.assertFalse((self.inbox / f"{self.name}.json").exists())
        self.assertFalse((self.inbox / f"{self.name}.reference").exists())

    def test_an_archival_waits_for_the_lock_of_its_run_id(self) -> None:
        submit(self.inbox, json.dumps(RECORD), REFERENCE)
        thread = threading.Thread(target=lambda: archive(self.inbox, self.inbox / f"{self.name}.json", "finished"))
        with held(self.inbox, self.name):
            thread.start()
            thread.join(timeout=0.5)
            self.assertTrue(thread.is_alive())
            self.assertTrue((self.inbox / f"{self.name}.json").is_file())
        thread.join(timeout=30)
        self.assertTrue((self.inbox / "done" / f"{self.name}.json").is_file())

    def test_a_lock_that_is_not_released_in_time_fails_visibly(self) -> None:
        submit(self.inbox, json.dumps(RECORD), REFERENCE)
        failures: list[BaseException] = []

        def contend() -> None:
            try:
                with mock.patch.object(serve_module, "LOCK_SECONDS", 0.3), held(self.inbox, self.name):
                    pass
            except TimeoutError as error:
                failures.append(error)

        with held(self.inbox, self.name):
            thread = threading.Thread(target=contend)
            started = time.monotonic()
            thread.start()
            thread.join(timeout=30)
        self.assertLess(time.monotonic() - started, 10)
        self.assertEqual(1, len(failures))
        self.assertIn(self.name, str(failures[0]))

    def test_a_run_id_without_a_reservation_has_a_lock_too(self) -> None:
        results: list[str] = []

        def contend() -> None:
            with held(self.inbox, "nothing_reserved"):
                results.append("held")

        with held(self.inbox, "nothing_reserved"):
            thread = threading.Thread(target=contend)
            thread.start()
            thread.join(timeout=0.5)
            self.assertTrue(thread.is_alive())
        thread.join(timeout=30)
        self.assertEqual(["held"], results)

    def archive_paused_after_its_first_move(self, attempt: Callable[[], str]) -> list[str | SubmitError]:
        """Archive the queued request of this run ID and, between its two moves (the reference is in ``done/``, the record is still in the inbox), run
        ``attempt`` in a thread. The attempt gets half a second to finish, so one that waits for the lock is still waiting when the archival goes on."""
        results: list[str | SubmitError] = []
        threads: list[threading.Thread] = []
        real = os.replace

        def work() -> None:
            try:
                results.append(attempt())
            except SubmitError as error:
                results.append(error)

        def pausing(source: Any, target: Any) -> None:
            real(source, target)
            if Path(target).parent.name == "done" and str(target).endswith(".reference"):
                thread = threading.Thread(target=work)
                threads.append(thread)
                thread.start()
                thread.join(timeout=0.5)

        with mock.patch("os.replace", pausing):
            archive(self.inbox, self.inbox / f"{self.name}.json", "finished")
        for thread in threads:
            thread.join(timeout=30)
            self.assertFalse(thread.is_alive())
        return results

    def test_an_identical_submit_during_the_archival_of_a_reserved_request_is_not_refused_and_queues_nothing(self) -> None:
        text = json.dumps(RECORD)
        submit(self.inbox, text, REFERENCE)
        results = self.archive_paused_after_its_first_move(lambda: submit(self.inbox, text, REFERENCE))
        self.assertEqual(["already submitted"], results)
        self.assertFalse((self.inbox / f"{self.name}.json").exists())
        self.assertFalse((self.inbox / f"{self.name}.reference").exists())
        self.assertTrue((self.inbox / "done" / f"{self.name}.json").is_file())

    def test_an_identical_submit_during_the_archival_of_a_request_without_a_reservation_is_not_refused_and_gets_its_reservation(self) -> None:
        text = json.dumps(RECORD)
        self.plant("")
        results = self.archive_paused_after_its_first_move(lambda: submit(self.inbox, text, REFERENCE))
        self.assertEqual(["already submitted"], results)
        self.assertEqual(text, (self.inbox / "reserved" / self.name).read_text())
        self.assertFalse((self.inbox / f"{self.name}.json").exists())

    def test_a_different_submit_during_the_archival_is_still_refused_with_and_without_a_reservation(self) -> None:
        other = json.dumps({**RECORD, "speed": 120.0})
        for reserved in (True, False):
            with self.subTest(reserved=reserved):
                self.setUp()
                if reserved:
                    submit(self.inbox, json.dumps(RECORD), REFERENCE)
                else:
                    self.plant("")
                results = self.archive_paused_after_its_first_move(lambda: submit(self.inbox, other, REFERENCE))
                self.assertEqual(1, len(results))
                self.assertIsInstance(results[0], SubmitError)
                self.assertFalse((self.inbox / f"{self.name}.json").exists())

    def interrupted_archival(self, outcome: Outcome) -> None:
        """The result is written and the archival is cut off right after the reference moved: the reference is in ``done/`` or ``failed/`` and the record is
        still in the inbox."""
        real = os.replace

        def interrupting(source: Any, target: Any) -> None:
            real(source, target)
            if str(target).endswith(".reference") and Path(target).parent.name in ("done", "failed"):
                raise KeyboardInterrupt

        with mock.patch("os.replace", interrupting), self.assertRaises(KeyboardInterrupt):
            keep(self.inbox, self.inbox / f"{self.name}.json", outcome)

    def test_an_identical_submit_of_an_id_without_a_reservation_after_an_interrupted_archival_is_already_submitted_and_a_different_one_is_refused(self) -> None:
        text = json.dumps(RECORD)
        for outcome, folder in ((Outcome("finished", 0), "done"), (Outcome("failed", 2, "an error"), "failed")):
            with self.subTest(outcome=outcome.kind):
                self.setUp()
                self.plant("")
                self.interrupted_archival(outcome)
                self.assertTrue((self.inbox / folder / f"{self.name}.reference").is_file())
                self.assertTrue((self.inbox / f"{self.name}.json").is_file())
                for label, record, reference in (("record", json.dumps({**RECORD, "speed": 120.0}), REFERENCE), ("reference", text, OTHER_REFERENCE)):
                    with self.subTest(different=label), self.assertRaises(SubmitError):
                        submit(self.inbox, record, reference)
                    self.assertFalse((self.inbox / "reserved").exists())
                self.assertEqual("already submitted", submit(self.inbox, text, REFERENCE))
                self.assertEqual(text, (self.inbox / "reserved" / self.name).read_text())
                self.assertEqual(REFERENCE, (self.inbox / "reserved" / f"{self.name}.reference").read_text())
                self.assertEqual("already submitted", submit(self.inbox, text, REFERENCE))
                serve_until_idle(self.inbox, self.inbox.parent, lambda path, beat: Outcome("finished", 0))
                self.assertTrue((self.inbox / folder / f"{self.name}.json").is_file())
                self.assertFalse((self.inbox / f"{self.name}.json").exists())

    def test_an_interrupted_archival_of_the_reviewers_result_archives_the_request_without_a_second_run_or_result(self) -> None:
        self.plant("")
        self.interrupted_archival(Outcome("failed", 3, gate_refusal_text(6389)))
        written = (self.inbox / "results" / f"{self.name}.json").read_bytes()
        self.assertLessEqual(len(written), serve_module.RESULT_LIMIT_BYTES)
        ran: list[str] = []

        def gate_again(path: Path, beat: Callable[[], None]) -> Outcome:
            ran.append(path.name)
            return Outcome("failed", 3, "the gate refused again")

        serve_until_idle(self.inbox, self.inbox.parent, gate_again)
        self.assertEqual([], ran)
        self.assertTrue((self.inbox / "failed" / f"{self.name}.json").is_file())
        self.assertFalse((self.inbox / f"{self.name}.json").exists())
        self.assertEqual(written, (self.inbox / "results" / f"{self.name}.json").read_bytes())
        self.assertFalse((self.inbox / "results" / f"{self.name}.json.invalid").exists())

    def test_a_reserved_run_id_is_compared_with_its_reservation_only_whatever_the_files_that_archival_moved_hold(self) -> None:
        text = json.dumps(RECORD)
        submit(self.inbox, text, REFERENCE)
        for suffix in (".json", ".reference"):
            (self.inbox / f"{self.name}{suffix}").unlink()
        self.assertEqual("submitted", submit(self.inbox, text, REFERENCE))
        (self.inbox / f"{self.name}.json").write_text(json.dumps({**RECORD, "speed": 120.0}))
        self.assertEqual("already submitted", submit(self.inbox, text, REFERENCE))
        with self.assertRaises(SubmitError):
            submit(self.inbox, text, OTHER_REFERENCE)

    def test_a_record_with_crlf_line_ends_is_stored_with_its_exact_bytes_and_the_same_text_with_lf_is_another_record(self) -> None:
        lf = json.dumps(RECORD, indent=1).encode()
        crlf = lf.replace(b"\n", b"\r\n")
        reference_lf = REFERENCE.encode()
        reference_crlf = reference_lf.replace(b"\n", b"\r\n") if b"\n" in reference_lf else reference_lf + b"\r\n"
        self.assertNotEqual(lf, crlf)
        self.assertEqual("submitted", submit(self.inbox, crlf, reference_crlf))
        self.assertEqual(crlf, (self.inbox / f"{self.name}.json").read_bytes())
        self.assertEqual(reference_crlf, (self.inbox / f"{self.name}.reference").read_bytes())
        self.assertEqual(crlf, (self.inbox / "reserved" / self.name).read_bytes())
        self.assertEqual("already submitted", submit(self.inbox, crlf, reference_crlf))
        for label, record, reference in (("record", lf, reference_crlf), ("reference", crlf, reference_lf)):
            with self.subTest(different=label), self.assertRaises(SubmitError):
                submit(self.inbox, record, reference)
        self.assertEqual(crlf, (self.inbox / f"{self.name}.json").read_bytes())

    def test_a_record_with_invalid_utf_8_in_either_input_is_refused_with_its_reason_and_nothing_lands(self) -> None:
        for label, record, reference in (
            ("record", b'{"run_id": "\xff"}', REFERENCE.encode()),
            ("reference", json.dumps(RECORD).encode(), b'{"bucket": "\xff"}'),
        ):
            with self.subTest(label=label), self.assertRaises(SubmitError) as caught:
                submit(self.inbox, record, reference)
            self.assertIn(label, str(caught.exception))
            self.assertIn("UTF-8", str(caught.exception))
        self.assertFalse(self.inbox.exists() and any(self.inbox.iterdir()))

    def command(self, record: bytes, reference: bytes) -> int:
        """The submit command as the container runs it: the record on standard input as bytes and the reference in a file."""
        scratch = tempfile.TemporaryDirectory(prefix="replay_command_")
        self.addCleanup(scratch.cleanup)
        reference_file = Path(scratch.name) / "manifest_reference.json"
        reference_file.write_bytes(reference)
        with contextlib.redirect_stderr(io.StringIO()):
            return submit_command(self.inbox, reference_file, io.BytesIO(record))

    def test_the_submit_command_keeps_exact_bytes_and_exits_2_on_a_different_line_end_or_invalid_utf_8(self) -> None:
        lf = json.dumps(RECORD, indent=1).encode()
        crlf = lf.replace(b"\n", b"\r\n")
        reference = REFERENCE.encode()
        self.assertEqual(0, self.command(crlf, reference))
        self.assertEqual(crlf, (self.inbox / f"{self.name}.json").read_bytes())
        self.assertEqual(0, self.command(crlf, reference))
        self.assertEqual(2, self.command(lf, reference))
        self.assertEqual(2, self.command(b'{"run_id": "\xff"}', reference))
        self.assertEqual(2, self.command(crlf, b'{"bucket": "\xff"}'))
        self.assertEqual(crlf, (self.inbox / f"{self.name}.json").read_bytes())

    def test_a_speed_outside_0_01_to_1000_is_refused_and_the_edges_and_a_normal_speed_are_accepted(self) -> None:
        for value in BAD_SPEEDS:
            with self.subTest(speed=value), self.assertRaises(SubmitError) as caught:
                submit(self.inbox, json.dumps({**RECORD, "speed": value}), REFERENCE)
            self.assertIn("speed", str(caught.exception))
        self.assertFalse(self.inbox.exists() and any(self.inbox.iterdir()))
        for value in GOOD_SPEEDS:
            with self.subTest(speed=value):
                folder = tempfile.TemporaryDirectory(prefix="replay_submit_speed_")
                self.addCleanup(folder.cleanup)
                self.assertEqual("submitted", submit(Path(folder.name) / "inbox", json.dumps({**RECORD, "speed": value}), REFERENCE))

    def test_a_submission_is_read_as_exact_bytes_and_a_reference_file_that_is_missing_is_refused_with_its_reason(self) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="replay_read_")
        self.addCleanup(scratch.cleanup)
        folder = Path(scratch.name)
        good, missing = folder / "good.reference", folder / "missing.reference"
        exact = REFERENCE.encode().replace(b"\n", b"\r\n") + b"\r\n\xff"
        good.write_bytes(exact)
        self.assertEqual((b'{"a": 1}\r\n', exact), read_submission(good, io.BytesIO(b'{"a": 1}\r\n')))
        with self.assertRaises(SubmitError) as caught:
            read_submission(missing, io.BytesIO(b"{}"))
        self.assertIn("reference", str(caught.exception))


def program() -> Any:
    """The program module with stand-ins for the libraries that only the replay image holds (the publisher's, and Avro), which are dropped again from the
    modules that Python has loaded, so no other test sees them. The tests here call the program's own ``main`` and commands' wiring, never those libraries."""
    with installed(), mock.patch.dict(sys.modules, {"fastavro": mock.MagicMock()}):
        return importlib.import_module("replay.service.__main__")


class QueuedOutputTest(unittest.TestCase):
    """A queued request's output is the same as the standalone command's: its counts are shown only when it finished (review half A, M7)."""

    SENT = 801726

    def drive(self, *, finished: bool, queued: bool, error: Exception | None = None) -> tuple[int, str, str, Path]:
        cli = program()
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="replay_queued_output_")))
        state, inbox = root / "state", root / "inbox"
        inbox.mkdir()
        request = inbox / "replay_0a1b2c3d.json"
        request.write_text(json.dumps({**RECORD, "state_dir": str(state)}))
        request.with_suffix(".reference").write_text(REFERENCE)
        stop = [False]

        def run() -> Any:
            stop[0] = True
            if error is not None:
                sys.stdout.write(f"{self.SENT}\n")
                raise error
            return SimpleNamespace(finished=finished, sent=self.SENT)

        flag = SimpleNamespace(is_set=lambda: stop[0], wait=lambda _seconds: None)
        argv = ["serve", "--inbox", str(inbox), "--state", str(state)] if queued else ["run", "--run-record", str(request)]
        with (
            mock.patch.object(cli, "StopFlag", return_value=flag),
            mock.patch.object(cli, "partition_count", return_value=1),
            mock.patch.object(cli, "verify_inputs"),
            mock.patch.object(cli, "freeze_run", return_value=SimpleNamespace(schedule=None, decoded={})),
            mock.patch.object(cli, "RegistryClient"),
            mock.patch.object(cli, "Writer"),
            mock.patch.object(cli, "KafkaSink"),
            mock.patch.object(cli, "Replayer", return_value=SimpleNamespace(run=run)),
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            code = cli.main(argv)
        return code, out.getvalue(), err.getvalue(), request

    def test_a_queued_request_stopped_after_part_of_its_events_shows_no_count_as_the_standalone_stop_does(self) -> None:
        code, out, err, _ = self.drive(finished=False, queued=False)
        self.assertEqual((2, ""), (code, out))
        self.assertNotIn(str(self.SENT), err)
        code, out, err, request = self.drive(finished=False, queued=True)
        self.assertEqual((0, ""), (code, out))
        self.assertNotIn(str(self.SENT), err)
        self.assertTrue(request.exists(), "a stopped request stays queued")
        self.assertIn('"event": "replay_start"', err)

    def test_a_queued_request_that_failed_after_writing_output_shows_none_of_it(self) -> None:
        _, out, err, _ = self.drive(finished=False, queued=True, error=ValueError("synthetic"))
        self.assertEqual("", out)
        self.assertNotIn(str(self.SENT), err)

    def test_a_queued_request_that_finished_shows_its_summary(self) -> None:
        code, out, _, _ = self.drive(finished=True, queued=True)
        self.assertEqual((0, json.dumps({"sent": self.SENT, "finished": True}) + "\n"), (code, out))


class ArchivedRecordTest(unittest.TestCase):
    """A command that reads a record the service archived takes its relative paths from the folder that holds the resolved inbox, as the run did."""

    def setUp(self) -> None:
        self.cli = program()
        folder = tempfile.TemporaryDirectory(prefix="replay_archived_")
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()
        self.inbox = self.root / "real" / "inbox"
        (self.inbox / "done").mkdir(parents=True)
        self.archived = self.inbox / "done" / "a.json"
        self.archived.write_text(json.dumps(with_read_log("state/reads.log", state_dir="state/replay_0a1b2c3d")))
        (self.root / "aliases").mkdir()
        self.link = self.root / "aliases" / "alias"
        self.link.symlink_to(self.inbox, target_is_directory=True)

    def arguments(self, name: str, *inbox: Path) -> list[str]:
        extra = {
            "manifest": ["--out", str(self.root / "manifest.json")],
            "observe": ["--out", str(self.root / "observed.json")],
            "compare": ["--manifest", str(self.root / "manifest.json"), "--observed", str(self.root / "observed.json")],
        }
        return [name, "--run-record", str(self.archived), *[item for place in inbox for item in ("--inbox", str(place))], *extra.get(name, [])]

    def test_every_command_that_takes_a_run_record_takes_the_inbox_and_resolves_the_relative_paths_from_the_folder_that_holds_it(self) -> None:
        expected_state = str(self.root / "real" / "state" / "replay_0a1b2c3d")
        for name in self.cli.COMMANDS:
            for spelled in (self.inbox, self.link):
                with self.subTest(command=name, inbox=spelled.name):
                    seen: list[RunRecord] = []

                    def capture(record: RunRecord, arguments: Any, seen: list[RunRecord] = seen) -> int:
                        seen.append(record)
                        return 0

                    with mock.patch.dict(self.cli.COMMANDS, {name: capture}):
                        self.assertEqual(0, self.cli.main(self.arguments(name, spelled)))
                    self.assertEqual(expected_state, seen[0].state_dir)
                    self.assertEqual(str(self.root / "real" / "state" / "reads.log"), seen[0].object_store.read_log)

    def test_a_record_whose_paths_the_service_refuses_runs_no_command_and_writes_nothing(self) -> None:
        cases = {
            "read_log in the inbox": (with_read_log("inbox/next.json", state_dir="state/replay_0a1b2c3d"), "read_log_in_inbox"),
            "state_dir the inbox": (with_read_log("state/reads.log", state_dir="inbox"), "state_dir_overlaps_inbox"),
            "state_dir inside the inbox": (with_read_log("state/reads.log", state_dir="inbox/runs/replay_0a1b2c3d"), "state_dir_overlaps_inbox"),
        }
        queued = self.inbox / "next.json"
        queued.write_text('{"queued": true}')
        for label, (document, code) in cases.items():
            self.archived.write_text(json.dumps(document))
            for name in self.cli.COMMANDS:
                for spelled in (self.inbox, self.link):
                    with self.subTest(case=label, command=name, inbox=spelled.name):
                        calls: list[str] = []

                        def capture(record: RunRecord, arguments: Any, calls: list[str] = calls) -> int:
                            calls.append("called")
                            return 0

                        stderr = io.StringIO()
                        with mock.patch.dict(self.cli.COMMANDS, {name: capture}), contextlib.redirect_stderr(stderr):
                            self.assertEqual(2, self.cli.main(self.arguments(name, spelled)))
                        self.assertEqual([], calls)
                        self.assertIn(code, stderr.getvalue())
                        self.assertEqual('{"queued": true}', queued.read_text())

    def test_without_the_inbox_the_record_is_read_as_it_is(self) -> None:
        seen: list[RunRecord] = []

        def capture(record: RunRecord, arguments: Any) -> int:
            seen.append(record)
            return 0

        with mock.patch.dict(self.cli.COMMANDS, {"run": capture}):
            self.assertEqual(0, self.cli.main(self.arguments("run")))
        self.assertEqual(parse_run_record(self.archived.read_text()), seen[0])

    def test_a_gate_refusal_of_a_command_ends_it_with_3_and_its_one_row(self) -> None:
        """A ``GateRefused`` is also a ``ClosedError``: the program must take it as the gate's refusal (exit 3 and its row), not as any closed error. Its
        row names its cause (owner, Dec 8 2026)."""
        problem = Problem(2, Cause.VERSION_SUBSTITUTED, True)
        refusal = GateRefused(Notice(Code.GATE_REFUSED), problem.notice, problems=[problem])
        stderr = io.StringIO()
        with mock.patch.dict(self.cli.COMMANDS, {"run": mock.Mock(side_effect=refusal)}), contextlib.redirect_stderr(stderr):
            code = self.cli.main(self.arguments("run"))
        self.assertEqual(3, code)
        self.assertEqual(results.line("replay_gate_version_substituted"), stderr.getvalue())

    def test_manifest_looks_for_the_frozen_schedule_where_the_run_froze_it(self) -> None:
        looked: list[str] = []

        class Nothing:
            def __init__(self, path: Path) -> None:
                looked.append(str(path))

            def load(self) -> None:
                return None

        with mock.patch.object(self.cli, "ScheduleFile", Nothing), contextlib.redirect_stderr(io.StringIO()):
            self.assertNotEqual(0, self.cli.main(self.arguments("manifest", self.link)))
        self.assertEqual([str(self.root / "real" / "state" / "replay_0a1b2c3d" / "schedule.json")], looked)


if __name__ == "__main__":
    unittest.main()
