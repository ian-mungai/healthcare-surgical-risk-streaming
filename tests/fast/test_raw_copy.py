"""The driver of the raw copy's sync, which the live batch of phase 4 runs inside the code location container on the host.

Failure modes covered here, each against a stand-in of Airbyte's API (the real API is proven on the host):

- A sync starts on a connection that selects more or other files than the fixed sample (the full release on a dev host, a missing file, a repeated file),
  which would copy the full release or an incomplete sample.
- A sync starts on a connection whose destination is another bucket or another prefix than the project's landing prefix, which would copy into the wrong place.
- A sync starts while a job of the connection is active, which would make two copies at once.
- A cancel or a wait that cancels acts on a job that this command did not start (another connection's, one that a person started, or one of an earlier
  command, whose start record holds another secret's hash or none).
- A job's success that is read after its deadline passes for a success in time.
- A job that passes its deadline is left running, or a job whose cancellation is not confirmed is reported as stopped.
- The job record shows more than the closed set of facts, or a field of another type passes for a count.
- A command writes a glob, an ID of Airbyte, a credential or the text of an exception.
- A start whose reply is lost, or whose job is not proven the start's own, is acted on: the attempt is kept in the ledger before it is sent, and nothing
  ever resolves it later or cancels its job.
- A ledger row acts that a failed write left, or that an earlier ledger format holds; a listing that names a job twice or holds an active job passes; a
  reply of Airbyte that names a field twice is taken.
- A reply that is not whole and accepted is followed by another request of the same command (clean slate).
- A sync starts while a connection, a source or the destination of the earlier release's record load is still in Airbyte, whose interrupted sync could run
  beside the copy and write unchecked rows.
- A wait whose ownership reads are slow gets more than its deadline.
- A start or a status trusts the connection while AIStor does not serve at this host's route now (a deploy that recorded a licence skip leaves an
  earlier connection as it is), or refuses a route port that the deploy saved other than the default.
"""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import http.server
import io
import json
import os
import shutil
import socket
import tempfile
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import operator_output, results
from scripts.deadline import Deadline
from scripts.ingestion import output_file, raw_copy
from scripts.ingestion.airbyte_api import AirbyteError, NoReply
from scripts.ingestion.connection import CONNECTION_NAME, fixed_sample_selection
from scripts.ingestion.landing import LANDING_PREFIX
from scripts.ingestion.raw_copy import HttpRawCopyApi, JobLedger, RawConnection, RawCopyError, cancel, record_facts, start, wait
from scripts.ingestion.record_run import SettingsError
from scripts.stack import wire
from tests.fast.record_support import FakeClock

ROOT = Path(__file__).resolve().parents[2]
WANTED = tuple(sorted(fixed_sample_selection().source_keys))
# IDs of the form that Airbyte's public API gives them (a UUID), which the client's declarations hold every reply to.
CONNECTION = "00000000-0000-0000-0000-00000000c001"
OTHER_CONNECTION = "22222222-2222-2222-2222-222222222222"
WORKSPACE = "00000000-0000-0000-0000-00000000a001"
TOKEN_REPLY = {"access_token": "token", "token_type": "Bearer", "expires_in": 600}
BUCKET = "example-bucket"
LANDING_PATH = LANDING_PREFIX.rstrip("/")
ENDPOINT = "http://10.42.0.1:9000"
PUBLISHER_ENDPOINT = "http://10.42.0.1:9100"
ENDPOINTS = raw_copy.Endpoints(ENDPOINT, PUBLISHER_ENDPOINT)


def ledger_in(test: unittest.TestCase) -> JobLedger:
    folder = tempfile.TemporaryDirectory()
    test.addCleanup(folder.cleanup)
    return JobLedger(Path(folder.name))


RUN = "0a1b2c3d"
# The one line of a command line that the parser refuses (``scripts.held_output``).
USAGE = results.line("notice_usage")
EARLIER_RUN = "9f8e7d6c"
# The launching command's secret of a stand-in run: the raw copy keeps only its hash.
SECRET = "5" * 64  # noqa: S105 - a stand-in secret
SECRET_LINE = f"{SECRET}\n"


def held_jobs(ledger: JobLedger) -> list[int]:
    """The jobs that the ledger's rows hold, in order: what a start left resolved."""
    return [job for job, _ in ledger.entries()]


def keep(ledger: JobLedger, job: int, connection: str = CONNECTION, run: str | None = RUN) -> None:
    """A job that the ledger holds, as a start leaves it: its attempt was kept, with the run that sent it, and then named the job."""
    ledger.resolve(ledger.begin(connection, 0.0, run=run, secret=SECRET), job)


def open_attempts(ledger: JobLedger) -> list[SimpleNamespace]:
    """The start records whose job is not proven: each an attempt with its token, connection, start time, listing before it and run."""
    return [
        SimpleNamespace(
            token=row["token"], connection_id=row["connection_id"], started=row["started"], before=tuple(row.get("before") or ()), run=row.get("run")
        )
        for row in ledger.rows()
        if row["job"] is None
    ]


def start_attempts(ledger: JobLedger) -> list[SimpleNamespace]:
    """The open start records that name their connection."""
    return [attempt for attempt in open_attempts(ledger) if attempt.connection_id]


# The folder of the reports that a command keeps when it exits 1 (lead rule E7), for every case of this module.
LOCAL = tempfile.TemporaryDirectory(prefix="raw_copy_local_")
LOCAL_PATCH = mock.patch.object(operator_output, "LOCAL_FOLDER", Path(LOCAL.name))


def setUpModule() -> None:
    LOCAL_PATCH.start()


def tearDownModule() -> None:
    LOCAL_PATCH.stop()
    LOCAL.cleanup()


def result(code: int, out: str) -> Any:
    """The command's report: what it printed after it succeeded. A command that failed prints nothing and keeps no report: its result is its row of the
    result table alone (``scripts.held_output``), so its report is empty."""
    if code == 0:
        return json.loads(out or "{}")
    if out != "":
        raise AssertionError("a command that failed printed a report")
    return {}


class StandIn:
    """Airbyte's job calls for one connection, with a switch for each fault."""

    def __init__(
        self,
        globs: tuple[str, ...] = WANTED,
        *,
        active: tuple[int, ...] = (),
        bucket: str = BUCKET,
        path: str = LANDING_PATH,
        endpoint: str | None = ENDPOINT,
        source_endpoint: str | None = PUBLISHER_ENDPOINT,
        status: str = "active",
    ) -> None:
        self.globs = globs
        self.endpoint = endpoint
        self.source_endpoint = source_endpoint
        self.connection_status = status
        self.legacy: tuple[str, ...] = ()
        self.legacy_error = False
        self.bucket = bucket
        self.path = path
        self.job_connection_id = CONNECTION
        self.clock: Any = None
        self.read_takes = 0.0
        self.active = list(active)
        self.log: list[str] = []
        self.statuses: dict[int, list[str]] = {}
        self.started = 0
        self.cancel_stops = True
        self.status_error = False
        self.created: list[tuple[int, float]] = []
        self.during: list[tuple[int, float]] = []
        self.seen: dict[str, list[float | None]] = {}
        self.capture_error = False
        self.lost_reply = False
        self.never_arrives = False
        self.created_at = 0.0
        self.serves = True
        self.probed: list[str] = []
        self.ledger: JobLedger | None = None
        self.attempts_at_send: list[Any] | None = None
        self.unreadable_jobs: set[int] = set()
        self.ownership_takes = 0.0
        self.listed_status: dict[int, str] = {}
        self.made_at: dict[int, float] = {}
        self.document: dict[str, Any] = {
            "jobId": 7,
            "status": "succeeded",
            "rowsSynced": 11,
            "bytesSynced": 123456,
            "connectionId": CONNECTION,
            "jobType": "sync",
        }

    def raw_connection(self, *, deadline: Deadline | None = None) -> RawConnection:
        self.log.append("raw_connection")
        self.seen.setdefault("raw_connection", []).append(None if deadline is None else deadline.budget())
        if self.clock is not None:
            self.clock.now += self.ownership_takes
        return RawConnection(CONNECTION, self.globs, self.bucket, self.path, self.endpoint, self.source_endpoint, self.connection_status)

    def legacy_record_objects(self, *, deadline: Deadline | None = None) -> list[str]:
        self.log.append("legacy_record_objects")
        if self.legacy_error:
            raise NoReply("GET sources did not finish within its deadline")
        return list(self.legacy)

    def running_jobs(self, connection_id: str, *, deadline: Deadline | None = None) -> list[int]:
        self.log.append(f"running_jobs {connection_id}")
        return list(self.active)

    def storage_serves(self, endpoint: str, *, deadline: Deadline | None = None) -> bool:
        """Whether AIStor answers its health read at the endpoint now: the stand-in of the read through the host's route."""
        self.log.append("storage_serves")
        self.probed.append(endpoint)
        return self.serves

    def start_sync(self, connection_id: str, *, deadline: Deadline | None = None) -> tuple[int, str | None]:
        self.log.append(f"start_sync {connection_id}")
        self.started += 1
        if self.ledger is not None:
            self.attempts_at_send = [row for row in self.ledger.rows() if row["job"] is None]
        if not self.never_arrives:
            self.created.append((7, self.created_at))
        self.created.extend(self.during)
        if self.lost_reply:
            raise NoReply("POST jobs did not finish within its deadline")
        return 7, connection_id

    def job_listing(self, connection_id: str, *, deadline: Deadline | None = None) -> list[tuple[int, str]]:
        self.log.append(f"job_listing {connection_id}")
        self.seen.setdefault("job_listing", []).append(None if deadline is None else deadline.budget())
        if self.capture_error and not self.started:
            raise NoReply("GET jobs did not finish within its deadline")
        return [(job, "running") for job in self.active] + [(job, self.listed_status.get(job, "succeeded")) for job, _ in self.created]

    def job_origin(self, job: int, *, deadline: Deadline | None = None) -> tuple[str, float]:
        """The job's connection and the time Airbyte made it: by default a time after every attempt of the tests."""
        return self.job_connection(job, deadline=deadline), self.made_at.get(job, float("inf"))

    def job_connection(self, job: int, *, deadline: Deadline | None = None) -> str:
        self.log.append(f"job_connection {job}")
        self.seen.setdefault("job_connection", []).append(None if deadline is None else deadline.budget())
        if self.clock is not None:
            self.clock.now += self.ownership_takes
        if job in self.unreadable_jobs:
            raise NoReply(f"GET jobs/{job} did not finish within its deadline")
        return self.job_connection_id

    def job_status(self, job: int, *, deadline: Deadline | None = None, connection_id: str | None = None) -> str:
        self.log.append(f"job_status {job}")
        if self.clock is not None:
            self.clock.now += self.read_takes
        if self.status_error:
            raise NoReply("GET jobs/7 did not finish within its deadline")
        queue = self.statuses.get(job, ["running"])
        return queue.pop(0) if len(queue) > 1 else queue[0]

    def cancel_job(self, job: int, *, deadline: Deadline | None = None, connection_id: str | None = None, gate: Callable[[], None] | None = None) -> None:
        if gate is not None:
            gate()
        self.log.append(f"cancel_job {job}")
        if self.cancel_stops:
            self.statuses[job] = ["cancelled"]

    def job_document(self, job: int, *, deadline: Deadline | None = None) -> dict[str, Any]:
        self.log.append(f"job_document {job}")
        return self.document


class StartTest(unittest.TestCase):
    def start(self, api: StandIn, ledger: JobLedger | None = None, *, at: float = 100.0, deployed: bool = True) -> int:
        clock = FakeClock()
        clock.now = at
        self.ledger = ledger or ledger_in(self)
        api.ledger = self.ledger
        return start(api, WANTED, self.ledger, BUCKET, ENDPOINTS, deployed=deployed, now=clock.time)

    def test_a_start_while_the_deploy_records_aistor_as_not_started_is_refused_before_any_job_call_and_any_read_of_aistor(self) -> None:
        api = StandIn()
        with self.assertRaises(RawCopyError) as caught:
            self.start(api, deployed=False)
        self.assertEqual("storage_not_serving", caught.exception.error_code)
        self.assertEqual(["legacy_record_objects", "raw_connection"], api.log)
        self.assertEqual((0, []), (api.started, api.probed))

    def test_a_start_while_aistor_does_not_serve_at_the_route_is_refused_before_any_job_call(self) -> None:
        api = StandIn()
        api.serves = False
        with self.assertRaises(RawCopyError) as caught:
            self.start(api)
        self.assertEqual("storage_not_serving", caught.exception.error_code)
        self.assertEqual(0, api.started)
        self.assertEqual(["legacy_record_objects", "raw_connection", "storage_serves"], api.log)
        self.assertEqual([ENDPOINT], api.probed, "the read goes to the destination's own endpoint")

    def test_a_connection_that_selects_exactly_the_fixed_sample_starts_one_sync_and_returns_its_job(self) -> None:
        api = StandIn()
        self.assertEqual(7, self.start(api))
        self.assertEqual(
            [
                "legacy_record_objects",
                "raw_connection",
                "storage_serves",
                f"job_listing {CONNECTION}",
                f"start_sync {CONNECTION}",
                f"job_listing {CONNECTION}",
                "job_connection 7",
            ],
            api.log,
        )

    def test_the_job_and_its_connection_are_kept_from_the_start_answer_before_the_job_is_returned(self) -> None:
        ledger = ledger_in(self)
        self.assertEqual(7, self.start(StandIn(), ledger))
        self.assertEqual(CONNECTION, ledger.connection_of(7))
        self.assertEqual([7], held_jobs(ledger))
        self.assertIsNone(ledger.connection_of(8))

    def test_an_attempt_that_cannot_be_kept_sends_nothing(self) -> None:
        api = StandIn()
        ledger = ledger_in(self)
        with mock.patch.object(ledger, "begin", side_effect=OSError("disk full")), self.assertRaises(RawCopyError) as caught:
            self.start(api, ledger)
        self.assertEqual("state_unwritable", caught.exception.error_code)
        self.assertEqual(0, api.started)
        self.assertNotIn(f"start_sync {CONNECTION}", api.log)

    def test_the_jobs_of_the_connection_are_read_and_kept_in_the_attempt_before_the_start_is_sent(self) -> None:
        api = StandIn()
        api.created.extend([(5, 50.0), (6, 60.0)])
        self.assertEqual(7, self.start(api))
        (seen,) = api.attempts_at_send or []
        self.assertEqual([5, 6], seen["before"])
        self.assertLess(api.log.index(f"job_listing {CONNECTION}"), api.log.index(f"start_sync {CONNECTION}"))

    def test_a_sync_that_another_operator_starts_between_the_capture_and_a_lost_reply_is_never_adopted(self) -> None:
        api = StandIn()
        api.lost_reply, api.never_arrives = True, True
        api.during.append((12, 100.0))
        with self.assertRaises(RawCopyError) as caught:
            self.start(api)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        self.assertEqual([], held_jobs(self.ledger))

    def test_a_job_that_a_listing_shows_after_a_lost_reply_is_neither_adopted_nor_cancelled(self) -> None:
        """Clean slate (owner, Dec 4 2026): no job is adopted after a lost reply, because it may be one that an operator started. The start is unconfirmed
        before any job could be kept, and nothing is cancelled."""
        api = StandIn()
        api.lost_reply = True
        ledger = ledger_in(self)
        with mock.patch.object(ledger, "resolve", side_effect=OSError("disk full")) as resolve, self.assertRaises(RawCopyError) as caught:
            self.start(api, ledger)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        resolve.assert_not_called()
        self.assertEqual([], held_jobs(ledger))
        self.assertFalse([entry for entry in api.log if entry.startswith("cancel_job")])

    def test_a_start_reply_that_names_a_job_from_before_the_start_is_refused_and_that_job_is_neither_kept_nor_cancelled(self) -> None:
        api = StandIn()
        api.created.append((7, 50.0))
        ledger = ledger_in(self)
        with self.assertRaises(RawCopyError) as caught:
            self.start(api, ledger)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        self.assertEqual([], held_jobs(ledger))
        self.assertEqual([CONNECTION], [attempt.connection_id for attempt in start_attempts(ledger)], "the attempt stays open")
        self.assertFalse([entry for entry in api.log if entry.startswith("cancel_job")])

    def test_the_order_of_the_globs_is_not_a_difference(self) -> None:
        api = StandIn(tuple(reversed(WANTED)))
        self.assertEqual(7, self.start(api))

    def test_a_connection_that_selects_the_full_release_is_refused_before_any_job_call(self) -> None:
        api = StandIn((*WANTED, "vital_files/0001.vital"))
        with self.assertRaises(RawCopyError) as caught:
            self.start(api)
        self.assertEqual("selection_differs", caught.exception.error_code)
        self.assertEqual(0, api.started)
        self.assertEqual(["legacy_record_objects", "raw_connection"], api.log)

    def test_a_connection_that_lacks_one_file_of_the_sample_is_refused(self) -> None:
        api = StandIn(WANTED[1:])
        with self.assertRaises(RawCopyError) as caught:
            self.start(api)
        self.assertEqual("selection_differs", caught.exception.error_code)
        self.assertEqual(0, api.started)

    def test_a_connection_whose_list_holds_the_whole_sample_and_one_file_twice_is_refused(self) -> None:
        api = StandIn((*WANTED, WANTED[0]))
        with self.assertRaises(RawCopyError) as caught:
            self.start(api)
        self.assertEqual("selection_differs", caught.exception.error_code)
        self.assertEqual(0, api.started)

    def test_a_destination_in_another_bucket_or_under_another_prefix_is_refused_before_any_job_call(self) -> None:
        for bucket, path in (("another-bucket", LANDING_PATH), (BUCKET, "other"), (BUCKET, f"{LANDING_PATH}/sub"), (BUCKET, "")):
            with self.subTest(bucket=bucket, path=path):
                api = StandIn(bucket=bucket, path=path)
                with self.assertRaises(RawCopyError) as caught:
                    self.start(api)
                self.assertEqual("destination_differs", caught.exception.error_code)
                self.assertEqual(0, api.started)
                self.assertEqual(["legacy_record_objects", "raw_connection"], api.log)

    def test_a_destination_that_is_not_the_aistor_route_of_this_host_is_refused_before_any_job_call_and_so_is_an_aws_destination_with_no_endpoint(self) -> None:
        for label, endpoint in (
            ("an AWS destination, which has no endpoint", None),
            ("an empty endpoint", ""),
            ("another bridge address", "http://10.42.9.1:9000"),
            ("another port", "http://10.42.0.1:9001"),
            ("TLS", "https://10.42.0.1:9000"),
            ("a trailing slash", f"{ENDPOINT}/"),
            ("AWS's own endpoint", "https://s3.us-west-2.amazonaws.com"),
        ):
            with self.subTest(label):
                api = StandIn(endpoint=endpoint)
                with self.assertRaises(RawCopyError) as caught:
                    self.start(api)
                self.assertEqual("destination_differs", caught.exception.error_code)
                self.assertEqual(0, api.started)
                self.assertEqual(["legacy_record_objects", "raw_connection"], api.log)

    def test_a_source_that_does_not_read_through_the_publisher_proxy_of_this_host_is_refused_before_any_job_call_and_so_is_one_with_no_endpoint(self) -> None:
        for label, endpoint in (
            ("the default endpoint, where the connector signs with the default credentials", None),
            ("an empty endpoint", ""),
            ("another bridge address", "http://10.42.9.1:9100"),
            ("the port of AIStor", ENDPOINT),
            ("another port", "http://10.42.0.1:9101"),
            ("TLS", "https://10.42.0.1:9100"),
            ("a trailing slash", f"{PUBLISHER_ENDPOINT}/"),
            ("the publisher's own endpoint", "https://s3.us-east-1.amazonaws.com"),
        ):
            with self.subTest(label):
                api = StandIn(source_endpoint=endpoint)
                with self.assertRaises(RawCopyError) as caught:
                    self.start(api)
                self.assertEqual("source_differs", caught.exception.error_code)
                self.assertEqual(0, api.started)
                self.assertEqual(["legacy_record_objects", "raw_connection"], api.log)

    def test_a_connection_that_is_not_active_is_refused_before_any_job_call(self) -> None:
        for status in ("inactive", "deprecated", "locked", ""):
            with self.subTest(status=status):
                api = StandIn(status=status)
                with self.assertRaises(RawCopyError) as caught:
                    self.start(api)
                self.assertEqual("connection_inactive", caught.exception.error_code)
                self.assertEqual(0, api.started)
                self.assertEqual(["legacy_record_objects", "raw_connection"], api.log)

    def test_an_active_job_of_the_connection_stops_the_start_and_names_no_second_sync(self) -> None:
        api = StandIn(active=(3,))
        with self.assertRaises(RawCopyError) as caught:
            self.start(api)
        self.assertEqual("job_active", caught.exception.error_code)
        self.assertEqual(0, api.started)

    def test_the_attempt_is_kept_in_the_ledger_before_the_start_is_sent_and_is_resolved_to_the_job_after_it(self) -> None:
        api = StandIn()
        self.assertEqual(7, self.start(api))
        (seen,) = api.attempts_at_send or []
        self.assertEqual((CONNECTION, 100.0), (seen["connection_id"], seen["started"]))
        self.assertEqual([], open_attempts(self.ledger))
        self.assertEqual([7], held_jobs(self.ledger))

    def test_a_lost_reply_adopts_no_job_and_leaves_the_attempt_unresolved(self) -> None:
        for name, created, at in (("a job made after the attempt", (7, 101.0), 100.0), ("a job of the attempt's own second", (7, 100.0), 100.7)):
            with self.subTest(name):
                api = StandIn()
                api.lost_reply, api.never_arrives = True, True
                api.during.append(created)
                ledger = ledger_in(self)
                with self.assertRaises(RawCopyError) as caught:
                    self.start(api, ledger, at=at)
                self.assertEqual("start_unconfirmed", caught.exception.error_code)
                self.assertEqual((1, []), (len(start_attempts(ledger)), held_jobs(ledger)))
                self.assertNotIn("cancel_job 7", api.log)

    def test_a_job_that_the_connection_had_before_the_attempt_or_that_the_ledger_holds_is_never_taken_for_a_lost_reply(self) -> None:
        for earlier, known in (((5, 150.0), False), ((8, 150.0), True)):
            with self.subTest(earlier=earlier, known=known):
                api = StandIn()
                api.lost_reply, api.never_arrives = True, True
                (api.during if known else api.created).append(earlier)
                ledger = ledger_in(self)
                if known:
                    keep(ledger, earlier[0], CONNECTION)
                with self.assertRaises(RawCopyError) as caught:
                    self.start(api, ledger)
                self.assertEqual("start_unconfirmed", caught.exception.error_code)
                self.assertEqual(1, len(start_attempts(ledger)))
                self.assertEqual([earlier[0]] if known else [], held_jobs(ledger))

    def test_the_jobs_of_the_connection_that_cannot_be_read_before_the_attempt_stop_the_start_before_anything_is_kept_or_sent(self) -> None:
        api = StandIn()
        api.capture_error = True
        ledger = ledger_in(self)
        with self.assertRaises(RawCopyError) as caught:
            self.start(api, ledger)
        self.assertEqual("jobs_unreadable", caught.exception.error_code)
        self.assertEqual(0, api.started)
        # Round 21: no attempt of a start is kept when the listing before it failed.
        self.assertEqual(([], []), (start_attempts(ledger), held_jobs(ledger)))

    def test_a_job_whose_ownership_cannot_be_saved_is_never_cancelled_and_its_attempt_stays_unresolved(self) -> None:
        api = StandIn()
        ledger = ledger_in(self)
        with mock.patch.object(ledger, "resolve", side_effect=OSError("disk full")), self.assertRaises(RawCopyError) as caught:
            self.start(api, ledger)
        self.assertEqual("state_unwritable", caught.exception.error_code)
        self.assertNotIn("cancel_job 7", api.log)
        self.assertEqual((1, []), (len(open_attempts(ledger)), held_jobs(ledger)))

    def test_a_start_reply_that_names_a_job_of_another_connection_is_never_taken_or_cancelled(self) -> None:
        for failed_write in (False, True):
            with self.subTest(failed_write=failed_write):
                api = StandIn()
                api.job_connection_id = "connection_2"
                ledger = ledger_in(self)
                patch = mock.patch.object(ledger, "resolve", side_effect=OSError("disk full")) if failed_write else contextlib.nullcontext()
                with patch, self.assertRaises(RawCopyError) as caught:
                    self.start(api, ledger)
                self.assertEqual("start_unconfirmed", caught.exception.error_code)
                self.assertNotIn("cancel_job 7", api.log)
                self.assertEqual((1, []), (len(open_attempts(ledger)), held_jobs(ledger)))

    def test_a_start_reply_whose_connection_cannot_be_read_is_never_taken(self) -> None:
        api = StandIn()
        api.unreadable_jobs = {7}
        ledger = ledger_in(self)
        with self.assertRaises(RawCopyError) as caught:
            self.start(api, ledger)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        self.assertEqual((1, []), (len(start_attempts(ledger)), held_jobs(ledger)))

    def test_a_start_reply_that_names_a_job_older_than_the_newest_one_listed_before_the_start_is_never_taken(self) -> None:
        api = StandIn()
        api.created.append((9, 50.0))
        ledger = ledger_in(self)
        with self.assertRaises(RawCopyError) as caught:
            self.start(api, ledger)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        self.assertEqual((1, []), (len(open_attempts(ledger)), held_jobs(ledger)))
        self.assertNotIn("cancel_job 7", api.log)


class LegacyRecordObjectsTest(unittest.TestCase):
    def test_control_a_start_asks_for_the_legacy_objects_before_any_call_of_the_connection(self) -> None:
        api = StandIn()
        self.assertEqual(7, start(api, WANTED, ledger_in(self), BUCKET, ENDPOINTS, deployed=True))
        self.assertEqual("legacy_record_objects", api.log[0])

    def test_a_start_while_one_of_them_is_left_or_while_they_cannot_be_read_sends_nothing(self) -> None:
        for legacy, error, expected in (
            (("vitaldb_track_list_records",), False, RawCopyError),
            (("vitaldb_records_destination",), False, RawCopyError),
            ((), True, RawCopyError),
        ):
            with self.subTest(legacy=legacy, error=error):
                api = StandIn()
                api.legacy, api.legacy_error = legacy, error
                ledger = ledger_in(self)
                with self.assertRaises(expected) as caught:
                    start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True)
                # A read that failed is a reply that is not whole: the command is not clean and refuses (clean slate).
                self.assertEqual("run_in_doubt" if error else "legacy_record_objects", caught.exception.error_code)
                # Nothing of a start is kept.
                self.assertEqual((0, ["legacy_record_objects"], []), (api.started, api.log, [row for row in ledger.rows() if row["connection_id"]]))

    def test_the_client_names_each_connection_source_and_destination_of_the_earlier_release_and_no_other(self) -> None:
        listed = {
            "connections": ["vitaldb_clinical_data_records", "vitaldb_lab_data_records", "vitaldb_track_list_records", CONNECTION_NAME],
            "sources": ["vitaldb_clinical_data_source", "vitaldb_lab_data_source", "vitaldb_track_list_source", "vitaldb_raw_source"],
            "destinations": ["vitaldb_records_destination", "vitaldb_raw_destination"],
        }

        class ByPath(Fake):
            def listing(self, path: str, *, deadline: Deadline | None = None, seen: list[Any] | None = None, check: Any = None) -> list[dict[str, Any]]:
                self.calls.append(path)
                return [{"name": name, "workspaceId": "workspace_1"} for name in listed[path.strip("/").partition("?")[0]]]

        found = ByPath([], {}).legacy_record_objects()
        self.assertEqual(
            sorted(listed["connections"][:3] + listed["sources"][:3] + listed["destinations"][:1]),
            sorted(found),
        )

    def test_the_client_and_the_deploys_module_retire_the_same_names(self) -> None:
        module = (ROOT / "ansible" / "roles" / "airbyte" / "library" / "airbyte_connection.py").read_text()
        for name in (*raw_copy.LEGACY_RECORD_CONNECTIONS, *raw_copy.LEGACY_RECORD_SOURCES, raw_copy.LEGACY_RECORD_DESTINATION):
            with self.subTest(name=name):
                self.assertEqual(1, module.count(f'"{name}"'))


class WaitTest(unittest.TestCase):
    def wait(self, api: StandIn, deadline: float = 100.0, *, owned: bool = True, clock: FakeClock | None = None) -> tuple[str, FakeClock]:
        clock = clock or FakeClock()
        ledger = self.ledger = ledger_in(self)
        if owned:
            keep(ledger, 7, CONNECTION)
        return wait(
            api,
            7,
            ledger,
            run=RUN,
            secret=SECRET,
            deadline_seconds=deadline,
            poll_seconds=5.0,
            cancel_confirm_seconds=30.0,
            clock=clock.time,
            sleep=clock.sleep,
        ), clock

    def test_a_job_that_ends_in_time_gives_its_terminal_status_and_is_not_cancelled(self) -> None:
        api = StandIn()
        api.statuses[7] = ["running", "running", "succeeded"]
        status, clock = self.wait(api)
        self.assertEqual("succeeded", status)
        self.assertEqual(2, len(clock.sleeps))
        self.assertNotIn("cancel_job 7", api.log)

    def test_a_failed_job_is_returned_as_failed_and_not_as_an_error(self) -> None:
        api = StandIn()
        api.statuses[7] = ["running", "failed"]
        self.assertEqual("failed", self.wait(api)[0])

    def test_a_job_that_passes_its_deadline_is_cancelled_confirmed_and_reported_as_a_deadline(self) -> None:
        api = StandIn()
        with self.assertRaises(RawCopyError) as caught:
            self.wait(api, deadline=20.0)
        self.assertEqual("deadline", caught.exception.error_code)
        self.assertEqual(1, api.log.count("cancel_job 7"))
        self.assertEqual(["cancelled"], api.statuses[7])

    def test_a_job_that_a_cancellation_does_not_stop_is_reported_as_still_active(self) -> None:
        api = StandIn()
        api.cancel_stops = False
        with self.assertRaises(RawCopyError) as caught:
            self.wait(api, deadline=20.0)
        self.assertEqual("job_still_active", caught.exception.error_code)

    def test_the_deadline_starts_before_the_ownership_reads_so_slow_reads_cannot_stretch_it(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.clock, api.ownership_takes = clock, 15.0
        api.statuses[7] = ["succeeded"]
        with self.assertRaises(RawCopyError) as caught:
            self.wait(api, deadline=20.0, clock=clock)
        # The second ownership answer arrives after the deadline, so it confirms nothing: no status is read and nothing is cancelled.
        self.assertEqual("ownership_unconfirmed", caught.exception.error_code)
        self.assertEqual([], [line for line in api.log if line.startswith(("cancel_job", "job_status"))])

    def test_a_job_that_this_tool_did_not_start_is_never_waited_for_or_cancelled(self) -> None:
        api = StandIn()
        with self.assertRaises(RawCopyError) as caught:
            self.wait(api, deadline=20.0, owned=False)
        self.assertEqual("job_not_owned", caught.exception.error_code)
        self.assertEqual([], [line for line in api.log if line.startswith(("cancel_job", "job_status"))])

    def test_a_success_that_is_read_after_the_deadline_is_a_deadline_and_not_a_success(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.clock, api.read_takes = clock, 60.0
        api.statuses[7] = ["succeeded"]
        with self.assertRaises(RawCopyError) as caught:
            self.wait(api, deadline=20.0, clock=clock)
        # Round 17: a read that came back after the deadline is a refused reply that names the job: every job of the run is in doubt, so the cancel that
        # follows refuses the job before any action.
        self.assertEqual("run_in_doubt", caught.exception.error_code)
        self.assertNotIn("cancel_job 7", api.log)

    def test_a_status_that_cannot_be_read_ends_the_command_and_is_not_taken_for_a_stop(self) -> None:
        # Round 21: a status read that was sent and not answered ends the command's clean state, so the wait sends no cancel after it. Until round 20 the
        # wait cancelled the job after the failed read.
        api = StandIn()
        api.status_error = True
        with self.assertRaises(RawCopyError) as caught:
            self.wait(api)
        self.assertEqual("run_in_doubt", caught.exception.error_code)
        self.assertNotIn("cancel_job 7", api.log)


class OwnershipBudgetTest(unittest.TestCase):
    """The ownership reads of ``wait`` and ``cancel`` spend the budget of the operation: each read gets only the time that is left, and none is sent."""

    def owned(self) -> JobLedger:
        ledger = ledger_in(self)
        keep(ledger, 7, CONNECTION)
        return ledger

    def test_each_ownership_read_is_given_the_time_that_is_left_of_the_deadline(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.clock, api.ownership_takes = clock, 2.0
        api.statuses[7] = ["succeeded"]
        wait(
            api,
            7,
            self.owned(),
            run=RUN,
            secret=SECRET,
            deadline_seconds=10.0,
            poll_seconds=5.0,
            cancel_confirm_seconds=30.0,
            clock=clock.time,
            sleep=clock.sleep,
        )
        self.assertEqual([10.0], api.seen["raw_connection"])
        self.assertEqual([8.0], api.seen["job_connection"])

    def test_a_wait_whose_budget_is_spent_by_the_first_ownership_read_sends_no_second_read(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.clock, api.ownership_takes = clock, 5.0
        with self.assertRaises(RawCopyError) as caught:
            wait(
                api,
                7,
                self.owned(),
                run=RUN,
                secret=SECRET,
                deadline_seconds=0.25,
                poll_seconds=5.0,
                cancel_confirm_seconds=30.0,
                clock=clock.time,
                sleep=clock.sleep,
            )
        self.assertEqual("ownership_unconfirmed", caught.exception.error_code)
        self.assertNotIn("job_connection 7", api.log)
        self.assertNotIn("cancel_job 7", api.log)

    def test_a_wait_whose_ownership_reads_end_at_the_deadline_sends_no_status_read_and_is_a_deadline(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.clock, api.ownership_takes = clock, 10.0
        api.statuses[7] = ["succeeded"]
        with self.assertRaises(RawCopyError) as caught:
            wait(
                api,
                7,
                self.owned(),
                run=RUN,
                secret=SECRET,
                deadline_seconds=20.0,
                poll_seconds=5.0,
                cancel_confirm_seconds=30.0,
                clock=clock.time,
                sleep=clock.sleep,
            )
        self.assertEqual("deadline", caught.exception.error_code)
        self.assertEqual(1, api.log.count("job_status 7"), "only the cancellation reads the status: the wait sends none at zero time left")

    def test_an_ownership_answer_that_arrives_after_the_deadline_confirms_nothing(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.clock, api.ownership_takes = clock, 16.0
        with self.assertRaises(RawCopyError) as caught:
            cancel(api, 7, self.owned(), run=RUN, secret=SECRET, confirm_seconds=30.0, poll_seconds=5.0, clock=clock.time, sleep=clock.sleep)
        self.assertEqual("ownership_unconfirmed", caught.exception.error_code)
        self.assertEqual([], [line for line in api.log if line.startswith(("cancel_job", "job_status"))])

    def test_a_cancel_gives_each_ownership_read_the_time_that_is_left_of_its_confirm_time(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.clock, api.ownership_takes = clock, 3.0
        cancel(api, 7, self.owned(), run=RUN, secret=SECRET, confirm_seconds=30.0, poll_seconds=5.0, clock=clock.time, sleep=clock.sleep)
        self.assertEqual([30.0], api.seen["raw_connection"])
        self.assertEqual([27.0], api.seen["job_connection"])

    def test_a_cancel_whose_budget_is_spent_by_the_first_ownership_read_sends_no_second_read_and_cancels_nothing(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.clock, api.ownership_takes = clock, 40.0
        with self.assertRaises(RawCopyError) as caught:
            cancel(api, 7, self.owned(), run=RUN, secret=SECRET, confirm_seconds=30.0, poll_seconds=5.0, clock=clock.time, sleep=clock.sleep)
        self.assertEqual("ownership_unconfirmed", caught.exception.error_code)
        self.assertNotIn("job_connection 7", api.log)
        self.assertNotIn("cancel_job 7", api.log)


class CancelDeadlineTest(unittest.TestCase):
    """Each status read of a cancellation is checked against the cancellation's one deadline when its answer arrives: a stop read after it is no stop."""

    def cancel_with(self, statuses: list[str], takes: float) -> tuple[str | None, list[str]]:
        clock = FakeClock()
        api = StandIn()
        api.clock, api.read_takes = clock, takes
        api.statuses[7] = statuses
        ledger = ledger_in(self)
        keep(ledger, 7, CONNECTION)
        try:
            return cancel(api, 7, ledger, run=RUN, secret=SECRET, confirm_seconds=1.0, poll_seconds=0.25, clock=clock.time, sleep=clock.sleep), api.log
        except RawCopyError as error:
            return error.error_code, api.log

    def test_a_first_read_that_answers_ended_after_the_deadline_is_no_stop(self) -> None:
        self.assertEqual("job_still_active", self.cancel_with(["cancelled"], 1.001)[0])

    def test_a_confirmation_read_that_answers_cancelled_after_the_deadline_is_no_stop(self) -> None:
        found, log = self.cancel_with(["running", "running", "cancelled"], 0.5005)
        self.assertEqual("job_still_active", found)
        self.assertIn("cancel_job 7", log)

    def test_control_a_stop_read_inside_the_deadline_is_a_stop(self) -> None:
        self.assertEqual("cancelled", self.cancel_with(["running", "cancelled"], 0.25)[0])


class CancelTest(unittest.TestCase):
    def cancel(self, api: StandIn, ledger: JobLedger | None = None) -> str:
        clock = FakeClock()
        if ledger is None:
            ledger = ledger_in(self)
            keep(ledger, 7, CONNECTION)
        return cancel(api, 7, ledger, run=RUN, secret=SECRET, confirm_seconds=30.0, poll_seconds=5.0, clock=clock.time, sleep=clock.sleep)

    def test_a_running_job_is_cancelled_and_its_terminal_status_is_returned(self) -> None:
        api = StandIn()
        self.assertEqual("cancelled", self.cancel(api))
        self.assertEqual(["raw_connection", "job_connection 7", "job_status 7", "cancel_job 7"], api.log[:4])

    def test_a_job_that_ended_before_the_cancellation_keeps_its_own_status(self) -> None:
        api = StandIn()
        api.statuses[7] = ["succeeded"]
        self.assertEqual("succeeded", self.cancel(api))
        self.assertNotIn("cancel_job 7", api.log)

    def test_a_job_that_stays_active_after_the_cancellation_is_reported(self) -> None:
        api = StandIn()
        api.cancel_stops = False
        with self.assertRaises(RawCopyError) as caught:
            self.cancel(api)
        self.assertEqual("job_still_active", caught.exception.error_code)

    def test_a_job_that_is_not_in_the_ledger_is_refused_and_nothing_is_cancelled(self) -> None:
        api = StandIn()
        with self.assertRaises(RawCopyError) as caught:
            self.cancel(api, ledger_in(self))
        self.assertEqual("job_not_owned", caught.exception.error_code)
        self.assertNotIn("cancel_job 7", api.log)

    def test_a_job_that_airbyte_says_belongs_to_another_connection_is_refused(self) -> None:
        api = StandIn()
        api.job_connection_id = "connection_2"
        with self.assertRaises(RawCopyError) as caught:
            self.cancel(api)
        self.assertEqual("job_not_owned", caught.exception.error_code)
        self.assertNotIn("cancel_job 7", api.log)

    def test_a_job_that_the_ledger_ties_to_another_connection_is_refused(self) -> None:
        api = StandIn()
        ledger = ledger_in(self)
        keep(ledger, 7, "connection_2")
        with self.assertRaises(RawCopyError) as caught:
            self.cancel(api, ledger)
        self.assertEqual("job_not_owned", caught.exception.error_code)
        self.assertNotIn("cancel_job 7", api.log)


class LedgerFormatTest(unittest.TestCase):
    """A ledger that an earlier build wrote (``raw_copy_jobs_1``: one row for each job, no attempt) is still the ledger of its jobs."""

    def first_format(self, rows: list[Any]) -> JobLedger:
        ledger = ledger_in(self)
        ledger.directory.mkdir(parents=True, exist_ok=True)
        ledger.path.write_text(json.dumps({"format": "raw_copy_jobs_1", "jobs": rows}))
        return ledger

    def test_the_jobs_of_the_first_format_are_kept_when_the_ledger_is_written_in_the_current_format(self) -> None:
        ledger = self.first_format([{"job": 3, "connection_id": CONNECTION}])
        keep(ledger, 8, CONNECTION)
        self.assertEqual("raw_copy_jobs_5", json.loads(ledger.path.read_text())["format"])
        self.assertEqual([3, 8], held_jobs(ledger))
        self.assertEqual(CONNECTION, JobLedger(ledger.directory).connection_of(3))

    def test_a_row_of_the_first_format_of_another_shape_is_an_unreadable_state(self) -> None:
        for rows in ([{"job": "3", "connection_id": CONNECTION}], [{"job": 3}], [{"job": 3, "connection_id": 5}], [3], "x"):
            with self.subTest(rows=rows), self.assertRaises(RawCopyError) as caught:
                held_jobs(self.first_format(rows))  # type: ignore[arg-type]
            self.assertEqual("state_unreadable", caught.exception.error_code)

    def test_the_rows_of_the_first_format_are_read_as_resolved_jobs(self) -> None:
        ledger = self.first_format([{"job": 3, "connection_id": CONNECTION}, {"job": 4, "connection_id": "connection_2"}])
        self.assertEqual([3, 4], held_jobs(ledger))
        self.assertEqual((CONNECTION, "connection_2", None), (ledger.connection_of(3), ledger.connection_of(4), ledger.connection_of(5)))
        self.assertEqual([], open_attempts(ledger))


class DoubtfulRecordTest(unittest.TestCase):
    """A ledger row authorizes an action only when the write that made it fully succeeded and it carries this ledger version's proof; a listing is complete
    only when it is consistent; a reply of Airbyte is strict JSON."""

    def run_start(self, api: StandIn, ledger: JobLedger, at: float = 100.0) -> int:
        clock = FakeClock()
        clock.now = at
        api.ledger = ledger
        return start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=clock.time)

    def test_a_listing_that_repeats_a_job_is_incomplete_and_nothing_is_sent(self) -> None:
        api = StandIn()
        api.created = [(6, 0.0), (6, 0.0)]
        with self.assertRaises(RawCopyError) as caught:
            self.run_start(api, ledger_in(self))
        self.assertEqual("jobs_unreadable", caught.exception.error_code)
        self.assertEqual(0, api.started)

    def test_a_running_job_in_the_second_listing_refuses_the_start_though_the_first_omitted_it(self) -> None:
        for status in ("running", "pending", "queued"):
            with self.subTest(status=status):
                api = StandIn()
                api.created = [(6, 0.0)]
                api.listed_status[6] = status
                with self.assertRaises(RawCopyError) as caught:
                    self.run_start(api, ledger_in(self))
                self.assertEqual("job_active", caught.exception.error_code)
                self.assertEqual(0, api.started)

    def test_a_job_whose_ledger_write_failed_after_the_file_was_replaced_is_unresolved_and_never_cancelled(self) -> None:
        api = StandIn()
        api.statuses[7] = ["running"]
        ledger = ledger_in(self)
        real = output_file.replace_owned_file

        def replace_then_fail(path: Path, data: str, **options: Any) -> None:
            real(path, data, **options)
            if '"job": 7' in data:
                raise OSError("the folder could not be synced")

        with mock.patch.object(raw_copy, "replace_owned_file", replace_then_fail), self.assertRaises(RawCopyError) as caught:
            self.run_start(api, ledger)
        self.assertEqual("state_unwritable", caught.exception.error_code)
        self.assertNotIn("cancel_job 7", api.log)
        self.assertNotIn(7, ledger.jobs_of(RUN, SECRET))
        with self.assertRaises(RawCopyError) as refused:
            cancel(api, 7, ledger, run=RUN, secret=SECRET, confirm_seconds=30.0)
        self.assertEqual("job_not_owned", refused.exception.error_code)

    def test_a_row_whose_proof_does_not_match_its_fields_is_unresolved(self) -> None:
        ledger = ledger_in(self)
        keep(ledger, 7)
        document = json.loads(ledger.path.read_text())
        document["jobs"][0]["job"] = 9
        ledger.path.write_text(json.dumps(document))
        self.assertEqual([], ledger.jobs_of(RUN, SECRET))

    def test_a_first_listing_that_cannot_be_read_whole_is_incomplete_and_nothing_is_kept_or_sent(self) -> None:
        api = StandIn()
        ledger = ledger_in(self)
        unreadable = mock.patch.object(api, "job_listing", side_effect=AirbyteError("GET jobs gave a listing that names a job twice"))
        with unreadable, self.assertRaises(RawCopyError) as caught:
            self.run_start(api, ledger)
        self.assertEqual("jobs_unreadable", caught.exception.error_code)
        # Round 17: a listing that the client refused for its form may have named any job: no attempt is kept and nothing is sent.
        self.assertEqual((0, [], []), (api.started, held_jobs(ledger), open_attempts(ledger)))

    def test_a_reply_of_airbyte_that_names_a_field_twice_is_no_answer(self) -> None:
        class Wire(HttpRawCopyApi):
            body = b""

            def wire(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
                return 200, self.body

        client = Wire("http://10.0.0.5:8000", "client", "secret")
        client.token = "b" * 16
        whole = json.dumps(sync_row(7, "succeeded")).encode()
        for body in (whole[:-1] + b', "jobId": 7}', whole[:-1] + b', "status": "running"}', whole[:-1] + b', "bytesSynced": NaN}'):
            with self.subTest(body=body):
                client.body = body
                with self.assertRaises(AirbyteError), raw_copy.tokenless(client):
                    client.job_status(7)
        client.body = whole
        with raw_copy.tokenless(client):
            self.assertEqual("succeeded", client.job_status(7))

    def test_a_row_of_an_earlier_format_that_names_a_job_of_the_run_is_never_this_command_s_and_never_cancelled(self) -> None:
        # Clean slate: a row of an earlier format holds no secret hash, so no command acts on its job.
        for fmt in ("raw_copy_jobs_2", "raw_copy_jobs_3"):
            with self.subTest(fmt=fmt):
                api = StandIn()
                api.statuses[7] = ["running"]
                ledger = ledger_in(self)
                ledger.directory.mkdir(parents=True, exist_ok=True)
                row = {"token": "a" * 16, "job": 7, "connection_id": CONNECTION, "started": 100.0, "before": [], "run": RUN}
                if fmt == "raw_copy_jobs_3":
                    fields = [fmt, row["token"], 7, CONNECTION, 100.0, [], RUN]
                    row["proof"] = hashlib.sha256(json.dumps(fields, sort_keys=True).encode()).hexdigest()
                ledger.path.write_text(json.dumps({"format": fmt, "jobs": [row]}))
                self.assertEqual([], ledger.jobs_of(RUN, SECRET))
                with self.assertRaises(RawCopyError) as refused:
                    cancel(api, 7, ledger, run=RUN, secret=SECRET, confirm_seconds=30.0)
                self.assertEqual("job_not_owned", refused.exception.error_code)
                self.assertNotIn("cancel_job 7", api.log)

    def test_a_start_reply_that_names_a_job_made_before_the_attempt_is_no_job_of_the_start(self) -> None:
        for made in (50.0, 99.0):
            with self.subTest(made=made):
                api = StandIn()
                api.statuses[7] = ["running"]
                api.made_at[7] = made
                ledger = ledger_in(self)
                with self.assertRaises(RawCopyError) as caught:
                    self.run_start(api, ledger, at=100.4)
                self.assertEqual(("start_unconfirmed", []), (caught.exception.error_code, ledger.jobs_of(RUN, SECRET)))
                self.assertNotIn("cancel_job 7", api.log)


class WireStart(HttpRawCopyApi):
    """The client on the wire of a start: each listing of the connection's jobs answers the next of ``listings``, the start answers ``reply`` and the job's own
    document says that the job belongs to the raw connection and was made after the attempt."""

    def __init__(self, listings: list[list[tuple[int, str]]], reply: dict[str, Any]) -> None:
        self.listings = listings
        self.reply = reply
        self.calls: list[str] = []

    def storage_serves(self, endpoint: str, *, deadline: Deadline) -> bool:
        return True

    def legacy_record_objects(self, *, deadline: Deadline | None = None) -> list[str]:
        return []

    def raw_connection(self, *, deadline: Deadline | None = None) -> RawConnection:
        return RawConnection(CONNECTION, WANTED, BUCKET, LANDING_PATH, ENDPOINT, PUBLISHER_ENDPOINT, "active")

    def listing(self, path: str, *, deadline: Deadline | None = None, seen: list[Any] | None = None, check: Any = None) -> list[dict[str, Any]]:
        self.calls.append(f"GET {path}")
        found = self.listings.pop(0) if len(self.listings) > 1 else self.listings[0]
        rows = [{"jobId": job, "status": status, "jobType": "sync", "connectionId": CONNECTION} for job, status in found]
        (seen if seen is not None else []).extend(rows)
        if check is not None:
            # One page, whose reply names the jobs of its rows.
            check(rows, frozenset(job for job, _ in found))
        return rows

    def call(self, method: str, path: str, body: Any = None, *, deadline: Deadline | None = None, gate: Callable[[], None] | None = None) -> dict[str, Any]:
        self.calls.append(f"{method} {path}")
        if method == "POST":
            return self.reply
        if method == "DELETE":
            return {}
        job = int(path.rsplit("/", 1)[1])
        return {"jobId": job, "status": "running", "jobType": "sync", "connectionId": CONNECTION, "startTime": "2099-01-01T00:00:00Z"}


class EveryObservationTest(unittest.TestCase):
    """Every observation of an attempt counts: a job in any listing and every field of the start's reply is compared with every other; any disagreement leaves
    the attempt unresolved, names its job and cancels nothing."""

    def attempt(self, api: WireStart) -> tuple[JobLedger, str]:
        ledger = ledger_in(self)
        clock = FakeClock()
        clock.now = 100.0
        with self.assertRaises(RawCopyError) as caught:
            start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=clock.time)
        return ledger, caught.exception.error_code

    def assert_unresolved_and_never_cancelled(self, api: WireStart, ledger: JobLedger, job: int) -> None:
        self.assertEqual([], ledger.jobs_of(RUN, SECRET))
        clock = FakeClock()
        with self.assertRaises(RawCopyError) as caught:
            cancel(api, job, ledger, run=RUN, secret=SECRET, confirm_seconds=30.0, poll_seconds=5.0, clock=clock.time, sleep=clock.sleep)
        self.assertEqual("job_not_owned", caught.exception.error_code)
        self.assertEqual([], [call for call in api.calls if call.startswith("DELETE")])

    def test_a_job_that_a_listing_before_the_start_showed_and_a_later_listing_omits_leaves_the_start_unresolved(self) -> None:
        api = WireStart([[(4, "succeeded")], [], [(7, "running")]], {"jobId": 7, "status": "running", "jobType": "sync", "connectionId": CONNECTION})
        ledger, code = self.attempt(api)
        self.assertEqual("start_unconfirmed", code)
        self.assert_unresolved_and_never_cancelled(api, ledger, 7)

    def test_a_start_reply_that_names_another_connection_leaves_its_job_unresolved(self) -> None:
        for connection in ("connection_other", None, 5):
            with self.subTest(connection=connection):
                reply = {"jobId": 7, "status": "running", "jobType": "sync", **({} if connection is None else {"connectionId": connection})}
                api = WireStart([[(4, "succeeded")], [(4, "succeeded")], [(4, "succeeded"), (7, "running")]], reply)
                ledger, code = self.attempt(api)
                self.assertEqual("start_unconfirmed", code)
                # Round 20: no ID of the refused start reply is kept, and no job is proven.
                self.assertEqual([], ledger.jobs_of(RUN, SECRET))
                self.assertEqual([], [call for call in api.calls if call.startswith("DELETE")])


class DurableProofTest(unittest.TestCase):
    """The proof of a job becomes visible only once it is durable: the row is written without it and synced, then the proof is written and synced again. A
    failure or an interruption before that last sync leaves no proof that any command could act on."""

    def run_start(self, api: StandIn, ledger: JobLedger) -> int:
        clock = FakeClock()
        clock.now = 100.0
        api.ledger = ledger
        return start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=clock.time)

    def test_the_row_is_written_and_synced_without_its_proof_before_the_proof_is_written(self) -> None:
        api = StandIn()
        ledger = ledger_in(self)
        real = output_file.replace_owned_file
        writes: list[tuple[str, bool, bool]] = []

        def recorded(path: Path, data: str, **options: Any) -> None:
            writes.append((path.name, '"job": 7' in data, '"proof"' in data))
            real(path, data, **options)

        with mock.patch.object(raw_copy, "replace_owned_file", recorded):
            self.assertEqual(7, self.run_start(api, ledger))
        ledger_writes = [(job, proof) for name, job, proof in writes if name == "owned_jobs.json"]
        self.assertEqual([(False, False), (True, False), (True, True)], ledger_writes)
        self.assertEqual([7], JobLedger(ledger.directory).jobs_of(RUN, SECRET))

    def test_a_folder_sync_that_fails_after_the_proof_replaced_the_file_and_a_recovery_write_that_cannot_start_leave_no_proof(self) -> None:
        api = StandIn()
        api.statuses[7] = ["running"]
        ledger = ledger_in(self)
        real = output_file.replace_owned_file
        failed: list[str] = []

        def sync_fails_then_nothing_can_be_written(path: Path, data: str, **options: Any) -> None:
            if failed:
                raise OSError("no file can be made")
            real(path, data, **options)
            if '"proof"' in data:
                failed.append(path.name)
                raise OSError("the folder could not be synced")

        with mock.patch.object(raw_copy, "replace_owned_file", sync_fails_then_nothing_can_be_written), self.assertRaises(RawCopyError) as caught:
            self.run_start(api, ledger)
        self.assertEqual("state_unwritable", caught.exception.error_code)
        self.assertEqual(["owned_jobs.json"], failed, "the proof reached the file before its sync failed")
        # No proof is left: the start proves no job for the command's secret.
        self.assertEqual([], JobLedger(ledger.directory).jobs_of(RUN, SECRET))
        self.assertNotIn("cancel_job 7", api.log)

    def test_a_later_write_drops_the_proof_that_an_interrupted_write_left_and_a_later_job_is_still_proven(self) -> None:
        class Interrupted(BaseException):
            pass

        ledger = ledger_in(self)
        real = output_file.replace_owned_file

        def interrupted_after_the_replacement(path: Path, data: str, **options: Any) -> None:
            real(path, data, **options)
            if '"proof"' in data:
                raise Interrupted

        with mock.patch.object(raw_copy, "replace_owned_file", interrupted_after_the_replacement), self.assertRaises(Interrupted):
            keep(ledger, 7)
        keep(ledger, 8)
        self.assertEqual([8], JobLedger(ledger.directory).jobs_of(RUN, SECRET))


class ProofOfCreationTest(unittest.TestCase):
    """A job is the start's own only beyond doubt: a job made in the attempt's own second, a listing after the start that lacks the job or a job of the listing
    before it, and a listing after the start that holds another new job leave the attempt unresolved, and nothing cancels the job."""

    def run_start(self, api: StandIn, ledger: JobLedger, at: float = 100.0) -> int:
        clock = FakeClock()
        clock.now = at
        api.ledger = ledger
        return start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=clock.time)

    def refused_and_named(self, api: StandIn, ledger: JobLedger, at: float = 100.0, named: tuple[int, ...] = (7,)) -> None:
        api.statuses[7] = ["running"]
        with self.assertRaises(RawCopyError) as caught:
            self.run_start(api, ledger, at)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        self.assertEqual(([], []), (ledger.jobs_of(RUN, SECRET), [line for line in api.log if line.startswith("cancel_job")]))

    def test_a_job_made_in_the_attempts_own_second_is_unresolved_and_named(self) -> None:
        for made, at in ((100.0, 100.4), (100.9, 100.0), (100.0, 100.0)):
            with self.subTest(made=made, at=at):
                api = StandIn()
                api.made_at[7] = made
                self.refused_and_named(api, ledger_in(self), at)

    def test_a_listing_after_the_start_that_lacks_the_job_is_a_gap_and_the_job_is_unresolved(self) -> None:
        api = StandIn()
        api.never_arrives = True
        self.refused_and_named(api, ledger_in(self))

    def test_a_listing_after_the_start_that_lacks_a_job_of_the_listing_before_is_a_gap(self) -> None:
        api = StandIn()
        api.created.append((5, 50.0))
        real = api.job_listing

        def without_five(connection_id: str, *, deadline: Deadline | None = None) -> list[tuple[int, str]]:
            listed = real(connection_id, deadline=deadline)
            return [entry for entry in listed if entry[0] != 5] if api.started else listed

        api.job_listing = without_five  # type: ignore[method-assign]
        self.refused_and_named(api, ledger_in(self))

    def test_a_start_reply_that_names_another_job_than_the_new_one_of_the_listing_is_unresolved(self) -> None:
        for name, never_arrives in (("another job is the only new one", True), ("another job is new beside it", False)):
            with self.subTest(name):
                api = StandIn()
                api.never_arrives = never_arrives
                api.during.append((8, 100.0))
                self.refused_and_named(api, ledger_in(self), named=(7, 8))

    def test_a_start_reply_that_repeats_an_old_job_while_the_service_made_a_new_one_names_both(self) -> None:
        for name, kept in (("the old job is in the listing before", False), ("the old job is in the ledger", True)):
            with self.subTest(name):
                api = StandIn()
                api.never_arrives = True
                api.created.append((7, 50.0))
                api.during.append((8, 100.0))
                ledger = ledger_in(self)
                if kept:
                    api.created.clear()
                    keep(ledger, 7, run="b" * 16)
                self.refused_and_named(api, ledger, named=(7, 8))

    def test_control_a_job_made_in_a_later_second_than_the_attempt_is_the_starts_own(self) -> None:
        api = StandIn()
        api.made_at[7] = 101.0
        ledger = ledger_in(self)
        self.assertEqual(7, self.run_start(api, ledger, at=100.9))
        self.assertEqual([7], ledger.jobs_of(RUN, SECRET))

    def test_a_listing_after_the_start_that_cannot_be_read_leaves_the_job_unresolved(self) -> None:
        api = StandIn()
        real = api.job_listing

        def unreadable_after(connection_id: str, *, deadline: Deadline | None = None) -> list[tuple[int, str]]:
            if api.started:
                raise NoReply("GET jobs did not finish within its deadline")
            return real(connection_id, deadline=deadline)

        api.job_listing = unreadable_after  # type: ignore[method-assign]
        # Round 21: the listing that got no reply proves no job, and nothing is cancelled.
        ledger = ledger_in(self)
        api.statuses[7] = ["running"]
        with self.assertRaises(RawCopyError) as caught:
            self.run_start(api, ledger, 100.0)
        self.assertEqual(("start_unconfirmed", []), (caught.exception.error_code, ledger.jobs_of(RUN, SECRET)))
        self.assertEqual([], [line for line in api.log if line.startswith("cancel_job")])


class RecordTest(unittest.TestCase):
    def test_the_record_holds_exactly_the_closed_facts_and_nothing_else_of_airbyte_s_answer(self) -> None:
        api = StandIn()
        api.document = api.document | {"configuration": {"secret": "marker_value"}, "startTime": "2026-11-25T00:00:00Z", "duration": "PT2M"}
        self.assertEqual(
            {"jobId": 7, "status": "succeeded", "rowsSynced": 11, "bytesSynced": 123456, "duration": "PT2M"},
            record_facts(api.document, 7),
        )

    def test_a_count_that_is_not_a_whole_number_is_refused(self) -> None:
        for value in ("11", 11.0, True, None, -1):
            with self.subTest(value=value):
                api = StandIn()
                api.document = api.document | {"rowsSynced": value}
                with self.assertRaises(RawCopyError) as caught:
                    record_facts(api.document, 7)
                self.assertEqual("bad_job_record", caught.exception.error_code)

    def test_a_record_of_another_job_is_refused(self) -> None:
        api = StandIn()
        api.document = api.document | {"jobId": 8}
        with self.assertRaises(RawCopyError) as caught:
            record_facts(api.document, 7)
        self.assertEqual("bad_job_record", caught.exception.error_code)

    def test_a_duration_that_is_not_an_iso_8601_duration_is_refused_before_anything_is_printed(self) -> None:
        # I22: the duration is the one text of the reply that the record prints, so a value of another shape (a held-out marker, a count) never reaches stdout.
        marker = "sealed_synthetic_review_marker"
        for duration in (marker, "P", "PT", "PT2M ", "PT2H1H", "2 minutes", "P1W"):
            with self.subTest(duration=duration):
                document = wire_job(7, "succeeded") | {"rowsSynced": 11, "bytesSynced": 5, "duration": duration}
                out, errors = io.StringIO(), io.StringIO()
                ledger = ledger_in(self)
                own_job(ledger)
                with (
                    mock.patch.object(raw_copy, "open_api", return_value=SendApi(replies=(document,))),
                    mock.patch.object(raw_copy, "open_ledger", return_value=ledger),
                    mock.patch.object(raw_copy, "open_endpoints", return_value=ENDPOINTS),
                    mock.patch.object(raw_copy, "aistor_started", return_value=True),
                    mock.patch("sys.stdin", io.StringIO(SECRET_LINE)),
                    contextlib.redirect_stdout(out),
                    contextlib.redirect_stderr(errors),
                ):
                    status = raw_copy.main(["record", "--job", "7", "--run", RUN])
                self.assertEqual((1, ""), (status, out.getvalue()))
                self.assertEqual("raw_copy refused: bad_job_record\n", errors.getvalue())

    def test_control_an_iso_8601_duration_is_printed_with_the_record(self) -> None:
        for duration in ("PT2M", "PT1H2M3.5S", "P1DT4H", "P2D"):
            with self.subTest(duration=duration):
                document = wire_job(7, "succeeded") | {"rowsSynced": 11, "bytesSynced": 5, "duration": duration}
                ledger = ledger_in(self)
                own_job(ledger)
                self.assertEqual(
                    (0, {"jobId": 7, "status": "succeeded", "rowsSynced": 11, "bytesSynced": 5, "duration": duration}),
                    run_command(SendApi(replies=(document,)), ledger, "record", "--job", "7", "--run", RUN),
                )


class Fake(HttpRawCopyApi):
    """The client with its two reads answered from memory."""

    def __init__(self, connections: list[dict[str, Any]], sources: dict[str, dict[str, Any]]) -> None:
        self.connections = connections
        self.sources = sources
        self.calls: list[str] = []

    def workspace_id(self, *, deadline: Deadline | None = None) -> str:
        return "workspace_1"

    def listing(self, path: str, *, deadline: Deadline | None = None, seen: list[Any] | None = None, check: Any = None) -> list[dict[str, Any]]:
        self.calls.append(path)
        (seen if seen is not None else []).extend(self.connections)
        if check is not None:
            # One page, whose reply names the jobs of its rows.
            check(self.connections, frozenset(row["jobId"] for row in self.connections if type(row.get("jobId")) is int))
        return self.connections

    def call(self, method: str, path: str, body: Any = None, *, deadline: Deadline | None = None, gate: Callable[[], None] | None = None) -> dict[str, Any]:
        self.calls.append(f"{method} {path}")
        if path not in self.sources:
            raise AirbyteError(f"{method} {path} was refused with status 404")
        return self.sources[path]


def source_document(globs: list[Any], endpoint: Any = PUBLISHER_ENDPOINT) -> dict[str, Any]:
    configuration = {"streams": [{"name": "vitaldb_files", "globs": globs}]}
    return {
        "sourceId": "source_1",
        "workspaceId": "workspace_1",
        "configuration": configuration if endpoint is None else configuration | {"endpoint": endpoint},
    }


def destination_document(bucket: Any = BUCKET, path: Any = LANDING_PATH, endpoint: Any = ENDPOINT) -> dict[str, Any]:
    configuration = {"s3_bucket_name": bucket, "s3_bucket_path": path}
    return {
        "destinationId": "destination_1",
        "workspaceId": "workspace_1",
        "configuration": configuration if endpoint is None else configuration | {"s3_endpoint": endpoint},
    }


class ConnectionReadTest(unittest.TestCase):
    def api(self, connections: list[dict[str, Any]] | None = None, globs: list[Any] | None = None) -> Fake:
        found = (
            connections
            if connections is not None
            else [
                {
                    "name": CONNECTION_NAME,
                    "connectionId": CONNECTION,
                    "sourceId": "source_1",
                    "destinationId": "destination_1",
                    "status": "active",
                    "workspaceId": "workspace_1",
                }
            ]
        )
        return Fake(
            found, {"/sources/source_1": source_document(list(WANTED) if globs is None else globs), "/destinations/destination_1": destination_document()}
        )

    def test_the_connection_is_found_by_its_name_and_its_globs_are_read_from_its_source(self) -> None:
        found = self.api(
            [
                {"name": "another", "connectionId": "x", "sourceId": "y", "destinationId": "z", "status": "active", "workspaceId": "workspace_1"},
                {
                    "name": CONNECTION_NAME,
                    "connectionId": CONNECTION,
                    "sourceId": "source_1",
                    "destinationId": "destination_1",
                    "status": "active",
                    "workspaceId": "workspace_1",
                },
            ]
        ).raw_connection()
        self.assertEqual(RawConnection(CONNECTION, WANTED, BUCKET, LANDING_PATH, ENDPOINT, PUBLISHER_ENDPOINT, "active"), found)

    def test_the_endpoint_and_the_status_are_read_and_a_destination_with_no_endpoint_reads_as_none(self) -> None:
        api = self.api()
        api.sources["/destinations/destination_1"] = destination_document(endpoint=None)
        self.assertIsNone(api.raw_connection().endpoint)
        api.sources["/destinations/destination_1"] = destination_document(endpoint=7)
        with self.assertRaises(AirbyteError):
            api.raw_connection()
        paused = self.api(
            [
                {
                    "name": CONNECTION_NAME,
                    "connectionId": CONNECTION,
                    "sourceId": "source_1",
                    "destinationId": "destination_1",
                    "status": "inactive",
                    "workspaceId": "workspace_1",
                }
            ]
        )
        self.assertEqual("inactive", paused.raw_connection().status)
        missing = self.api(
            [{"name": CONNECTION_NAME, "connectionId": CONNECTION, "sourceId": "source_1", "destinationId": "destination_1", "workspaceId": "workspace_1"}]
        )
        with self.assertRaises(AirbyteError):
            missing.raw_connection()

    def test_the_endpoint_of_the_source_is_read_and_a_source_with_none_reads_as_none_and_one_that_is_not_text_is_refused(self) -> None:
        api = self.api()
        api.sources["/sources/source_1"] = source_document(list(WANTED), None)
        self.assertIsNone(api.raw_connection().source_endpoint)
        api.sources["/sources/source_1"] = source_document(list(WANTED), 7)
        with self.assertRaises(AirbyteError):
            api.raw_connection()

    def test_no_connection_of_the_name_and_two_connections_of_the_name_are_refused(self) -> None:
        for connections in (
            [],
            [
                {
                    "name": CONNECTION_NAME,
                    "connectionId": "a",
                    "sourceId": "source_1",
                    "destinationId": "destination_1",
                    "status": "active",
                    "workspaceId": "workspace_1",
                }
            ]
            * 2,
        ):
            with self.subTest(count=len(connections)), self.assertRaises(AirbyteError):
                self.api(connections).raw_connection()

    def test_globs_of_another_shape_are_refused(self) -> None:
        for globs in ([1], [""], "vital_files/0001.vital"):
            with self.subTest(globs=globs), self.assertRaises(AirbyteError):
                self.api(globs=globs).raw_connection()  # type: ignore[arg-type]

    def test_a_source_with_two_streams_is_refused(self) -> None:
        api = self.api()
        api.sources["/sources/source_1"]["configuration"]["streams"].append({"name": "other", "globs": []})
        with self.assertRaises(AirbyteError):
            api.raw_connection()

    def test_a_destination_without_a_bucket_name_or_a_path_as_text_is_refused(self) -> None:
        for bucket, path in ((None, LANDING_PATH), (BUCKET, None), (7, LANDING_PATH), ("", "")):
            with self.subTest(bucket=bucket, path=path):
                api = self.api()
                api.sources["/destinations/destination_1"] = destination_document(bucket, path)
                if bucket == "" and path == "":
                    self.assertEqual(("", ""), (api.raw_connection().bucket, api.raw_connection().landing_path))
                else:
                    with self.assertRaises(AirbyteError):
                        api.raw_connection()

    def test_the_connection_of_a_job_is_read_from_the_job_route_and_only_a_sync_counts(self) -> None:
        api = Fake([], {"/jobs/7": {"jobId": 7, "status": "running", "connectionId": CONNECTION, "jobType": "sync"}})
        self.assertEqual(CONNECTION, api.job_connection(7))
        for document in (
            {"jobId": 7, "status": "running", "connectionId": CONNECTION, "jobType": "reset"},
            {"jobId": 8, "status": "running", "connectionId": CONNECTION, "jobType": "sync"},
            {"jobId": 7, "status": "running", "jobType": "sync"},
        ):
            with self.subTest(document=document):
                other = Fake([], {"/jobs/7": document})
                with self.assertRaises(AirbyteError):
                    other.job_connection(7)

    def test_the_jobs_of_the_connection_are_read_from_the_sync_job_list_of_the_connection_with_their_statuses(self) -> None:
        sync = {"jobType": "sync", "connectionId": CONNECTION}
        api = Fake([{"jobId": 5, "status": "succeeded", **sync}, {"jobId": 6, "status": "running", **sync}], {})
        self.assertEqual([(5, "succeeded"), (6, "running")], api.job_listing(CONNECTION))
        self.assertTrue(api.calls[0].startswith(f"/jobs?connectionId={CONNECTION}&jobType=sync"))

    def test_the_origin_of_a_job_is_its_connection_and_the_time_airbyte_made_it_with_its_zone(self) -> None:
        sync = {"jobId": 7, "status": "running", "jobType": "sync", "connectionId": CONNECTION}
        made = Fake([], {"/jobs/7": {**sync, "startTime": "2026-11-25T00:00:01Z"}}).job_origin(7)
        self.assertEqual((CONNECTION, 1795564801.0), made)
        for document in (
            {**sync, "startTime": "2026-11-25T00:00:01"},
            {**sync, "startTime": "yesterday"},
            {**sync, "startTime": 1795564801},
            sync,
            {**sync, "jobId": 8, "startTime": "2026-11-25T00:00:01Z"},
            {**sync, "jobType": "reset", "startTime": "2026-11-25T00:00:01Z"},
        ):
            with self.subTest(document=document), self.assertRaises(AirbyteError):
                Fake([], {"/jobs/7": document}).job_origin(7)

    def test_the_job_document_is_read_from_the_job_route(self) -> None:
        api = Fake([], {"/jobs/7": {"jobId": 7, "status": "running"}})
        self.assertEqual({"jobId": 7, "status": "running"}, api.job_document(7))
        self.assertEqual(["GET /jobs/7"], api.calls)


class ReplyIdentityTest(unittest.TestCase):
    """Round 2 (R1): the raw copy takes a reply only about the object that it asked for. The real client runs over a wire that answers from memory."""

    def test_a_start_reply_about_another_connections_job_is_unconfirmed_and_that_job_is_neither_kept_nor_cancelled(self) -> None:
        own = "11111111-1111-1111-1111-111111111111"
        api = HttpRawCopyApi("http://10.0.0.1:8001", "synthetic-client", "synthetic-value")
        api.token = own
        calls: list[tuple[str, str]] = []
        endpoints = raw_copy.Endpoints(ENDPOINT, PUBLISHER_ENDPOINT)
        connection = RawConnection(own, WANTED, BUCKET, LANDING_PATH, ENDPOINT, PUBLISHER_ENDPOINT, "active")

        def send(method: str, target: str, *_: object) -> tuple[int, bytes]:
            calls.append((method, target.partition("?")[0]))
            if method == "GET":
                return 200, b'{"data":[],"next":""}'
            reply = {"jobId": 7, "status": "running", "jobType": "sync", "startTime": "t", "connectionId": OTHER_CONNECTION}
            return 200, json.dumps(reply).encode()

        ledger = ledger_in(self)
        with (
            mock.patch.object(api, "legacy_record_objects", return_value=[]),
            mock.patch.object(api, "raw_connection", return_value=connection),
            mock.patch.object(api, "storage_serves", return_value=True),
            mock.patch.object(api, "send", side_effect=send),
            self.assertRaises(RawCopyError) as caught,
        ):
            start(api, WANTED, ledger, BUCKET, endpoints, deployed=True, now=lambda: 1.0)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        self.assertNotIn(("DELETE", "/api/public/v1/jobs/7"), calls)
        self.assertEqual([], held_jobs(ledger))

    def api(self, source_id: str = "source_1", destination_id: str = "destination_1", workspace: str = "workspace_1") -> Fake:
        row = {
            "name": CONNECTION_NAME,
            "connectionId": CONNECTION,
            "sourceId": "source_1",
            "destinationId": "destination_1",
            "status": "active",
            "workspaceId": workspace,
        }
        source = source_document(list(WANTED)) | {"sourceId": source_id}
        destination = destination_document() | {"destinationId": destination_id}
        return Fake([row], {"/sources/source_1": source, "/destinations/destination_1": destination})

    def test_a_source_or_destination_read_that_names_another_object_is_refused(self) -> None:
        for label, api in (("another source", self.api(source_id="source_2")), ("another destination", self.api(destination_id="destination_2"))):
            with self.subTest(label):
                with self.assertRaises(AirbyteError) as raised:
                    api.raw_connection()
                self.assertNotIn("_2", str(raised.exception))

    def test_a_source_or_destination_read_of_another_workspace_is_refused(self) -> None:
        """Round 3: a read by the asked ID that names another workspace is no object of the raw copy's workspace."""
        for kind in ("/sources/source_1", "/destinations/destination_1"):
            api = self.api()
            api.sources[kind] = api.sources[kind] | {"workspaceId": "workspace_2"}
            with self.subTest(kind), self.assertRaises(AirbyteError):
                api.raw_connection()

    def test_a_listed_connection_of_another_workspace_is_refused(self) -> None:
        with self.assertRaises(AirbyteError):
            self.api(workspace="workspace_2").raw_connection()

    def test_control_the_reads_that_name_what_was_asked_for_are_taken(self) -> None:
        self.assertEqual(CONNECTION, self.api().raw_connection().connection_id)

    def test_a_legacy_object_listed_for_another_workspace_is_refused(self) -> None:
        api = Fake([{"name": "vitaldb_clinical_data_records", "workspaceId": "workspace_2"}], {})
        with self.assertRaises(AirbyteError):
            api.legacy_record_objects()
        listed = Fake([{"name": "vitaldb_clinical_data_records", "workspaceId": "workspace_1"}], {})
        self.assertIn("vitaldb_clinical_data_records", listed.legacy_record_objects())


class BudgetClient(HttpRawCopyApi):
    """The client whose every call takes a fixed time on a clock of the test and refuses a call that has no time left, as the real call does."""

    def __init__(self, clock: FakeClock, takes: float, answers: dict[str, dict[str, Any]], pages: int = 1) -> None:
        self.clock = clock
        self.takes = takes
        self.answers = answers
        self.pages = pages
        self.timeouts: list[float | None] = []

    def workspace_id(self, *, deadline: Deadline | None = None) -> str:
        return "workspace_1"

    def call(self, method: str, path: str, body: Any = None, *, deadline: Deadline | None = None, gate: Callable[[], None] | None = None) -> dict[str, Any]:
        budget = None if deadline is None else deadline.budget()
        if deadline is not None and budget is None:
            raise NoReply(f"{method} {path.partition('?')[0]} had no time left in the budget of its operation")
        self.timeouts.append(budget)
        self.clock.now += self.takes
        route = path.partition("?")[0]
        if route == "/jobs":
            offset = int(path.rpartition("offset=")[2])
            number = offset // 100
            entry = {"jobId": number + 1, "status": "succeeded", "jobType": "sync", "connectionId": CONNECTION}
            # Airbyte gives a next on every page that holds objects and ends the list with an empty page (PaginationMapper.getNextOffset).
            return {"data": [entry], "next": "more"} if number < self.pages else {"data": [], "next": ""}
        if route == "/connections":
            if not path.endswith("offset=0"):
                return {"data": [], "next": ""}
            return {
                "data": [
                    {
                        "name": CONNECTION_NAME,
                        "connectionId": CONNECTION,
                        "sourceId": "source_1",
                        "destinationId": "destination_1",
                        "status": "active",
                        "workspaceId": "workspace_1",
                    }
                ],
                "next": "more",
            }
        return self.answers[route]


class BudgetTest(unittest.TestCase):
    def client(self, takes: float, pages: int = 1) -> tuple[BudgetClient, FakeClock]:
        clock = FakeClock()
        answers = {"/sources/source_1": source_document(list(WANTED)), "/destinations/destination_1": destination_document()}
        return BudgetClient(clock, takes, answers, pages), clock

    def test_every_page_of_the_job_list_gets_only_the_time_that_is_left_and_no_page_is_asked_for_after_it(self) -> None:
        api, clock = self.client(4.0, pages=4)
        with mock.patch("scripts.deadline.time.monotonic", clock.time), self.assertRaises(AirbyteError):
            api.job_listing(CONNECTION, deadline=Deadline(10.0))
        self.assertEqual([10.0, 6.0, 2.0], api.timeouts)

    def test_the_jobs_of_a_connection_are_every_sync_job_of_its_list_and_the_list_has_no_time_of_its_own_when_none_is_given(self) -> None:
        api, clock = self.client(1.0, pages=3)
        with mock.patch("scripts.deadline.time.monotonic", clock.time):
            self.assertEqual([(1, "succeeded"), (2, "succeeded"), (3, "succeeded")], api.job_listing(CONNECTION))
        self.assertEqual([None, None, None, None], api.timeouts, "three pages of jobs and the empty page that ends the list")

    def test_a_job_list_entry_that_is_not_a_sync_of_the_connection_refuses_the_lookup(self) -> None:
        sync = {"jobId": 7, "status": "running", "jobType": "sync", "connectionId": CONNECTION}
        for entry in ({**sync, "connectionId": "x"}, {**sync, "jobType": "reset"}, {**sync, "jobId": "7"}):
            with self.subTest(entry=entry), self.assertRaises(AirbyteError):
                Fake([entry], {}).job_listing(CONNECTION)

    def test_the_three_reads_of_the_connection_share_one_budget(self) -> None:
        api, clock = self.client(2.0)
        with mock.patch("scripts.deadline.time.monotonic", clock.time):
            api.raw_connection(deadline=Deadline(10.0))
        self.assertEqual([10.0, 8.0, 6.0, 4.0], api.timeouts, "the connection's page, the empty page that ends the list and the two reads")

    def test_a_connection_read_with_no_time_left_before_its_last_read_is_refused_and_does_not_send_it(self) -> None:
        api, clock = self.client(4.0)
        with mock.patch("scripts.deadline.time.monotonic", clock.time), self.assertRaises(AirbyteError):
            api.raw_connection(deadline=Deadline(7.0))
        self.assertEqual([7.0, 3.0], api.timeouts)


class StorageProbeTest(unittest.TestCase):
    """The read of AIStor's write readiness through this host's route: MinIO's cluster probe (``/minio/health/cluster``), which answers 200 only while
    the server has write quorum, as a complete reply. Liveness alone, a refusal, a redirect, another status, a reply cut short of its declared length,
    one with no declared length, a closed port and a server that does not answer within the budget are all "not ready", and none raises."""

    def serve(self, statuses: dict[str, int], *, location: str | None = None, declared: str | None = "0", body: bytes = b"") -> str:
        paths = self.paths

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                paths.append(self.path)
                self.send_response(statuses.get(self.path, 404))
                if location:
                    self.send_header("Location", location)
                # MinIO's health handlers answer with no body, so Go's server declares a length of 0.
                if declared is not None:
                    self.send_header("Content-Length", declared)
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *arguments: object) -> None:
                return

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_address[1]}"

    def silent(self) -> str:
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        self.addCleanup(listener.close)
        return f"http://127.0.0.1:{listener.getsockname()[1]}"

    def setUp(self) -> None:
        self.paths: list[str] = []

    def test_a_complete_200_of_the_write_quorum_probe_is_ready(self) -> None:
        self.assertIs(True, raw_copy.aistor_serves(self.serve({"/minio/health/cluster": 200}), deadline=Deadline(5.0)))
        self.assertEqual(["/minio/health/cluster"], self.paths)

    def test_a_server_that_is_live_without_write_quorum_is_not_ready(self) -> None:
        endpoint = self.serve({"/minio/health/live": 200, "/minio/health/ready": 200, "/minio/health/cluster": 503})
        self.assertIs(False, raw_copy.aistor_serves(endpoint, deadline=Deadline(5.0)))
        self.assertEqual(["/minio/health/cluster"], self.paths)

    def test_a_200_that_is_cut_short_of_its_declared_length_or_declares_none_is_not_ready(self) -> None:
        every = {"/minio/health/live": 200, "/minio/health/ready": 200, "/minio/health/cluster": 200}
        for label, endpoint in (
            ("a declared length of 10 and then the end of the stream", self.serve(every, declared="10", body=b"abc")),
            ("no declared length", self.serve(every, declared=None)),
            ("a length that is not a number", self.serve(every, declared="ten")),
        ):
            with self.subTest(label):
                self.assertIs(False, raw_copy.aistor_serves(endpoint, deadline=Deadline(5.0)))

    def test_every_other_answer_and_no_answer_is_not_ready(self) -> None:
        ready = self.serve({"/minio/health/cluster": 200})
        for label, endpoint in (
            ("a server without write quorum", self.serve({"/minio/health/cluster": 503})),
            ("no such path", self.serve({})),
            ("a refusal", self.serve({"/minio/health/cluster": 403})),
            ("a redirect to a ready server", self.serve({"/minio/health/cluster": 307}, location=f"{ready}/minio/health/cluster")),
            ("a server error", self.serve({"/minio/health/cluster": 500})),
            ("a server that does not answer", self.silent()),
        ):
            with self.subTest(label):
                self.assertIs(False, raw_copy.aistor_serves(endpoint, deadline=Deadline(0.5)))
        closed = socket.socket()
        closed.bind(("127.0.0.1", 0))
        port = closed.getsockname()[1]
        closed.close()
        self.assertIs(False, raw_copy.aistor_serves(f"http://127.0.0.1:{port}", deadline=Deadline(0.5)))
        self.assertEqual(["/minio/health/cluster"] * 5, self.paths, "one read of each answering server, and the redirect is not followed")

    def raw(self, reply: bytes) -> str:
        """A server that reads one request and answers it with these bytes, then closes the connection."""
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        self.addCleanup(listener.close)

        def answer() -> None:
            with contextlib.suppress(OSError):
                client, _ = listener.accept()
                with client:
                    client.recv(65536)
                    client.sendall(reply)

        thread = threading.Thread(target=answer, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        return f"http://127.0.0.1:{listener.getsockname()[1]}"

    def test_a_200_that_did_not_come_whole_is_not_ready(self) -> None:
        self.assertIs(True, raw_copy.aistor_serves(self.raw(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"), deadline=Deadline(5.0)), "control: a whole 200")
        for label, reply in (
            ("a header block cut before its empty line", b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n"),
            ("a header line cut short", b"HTTP/1.1 200 OK\r\nContent-Len"),
            ("a length and chunks both", b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"),
            ("two lengths", b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n"),
            ("a signed length", b"HTTP/1.1 200 OK\r\nContent-Length: +0\r\n\r\n"),
            (
                "a line that is not a header, which hides the chunks after it",
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nhidden\r\nTransfer-Encoding: chunked\r\n\r\n",
            ),
            ("a space before the colon of the chunks", b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding : chunked\r\n\r\n0\r\n\r\n"),
            ("a folded header", b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Note: a\r\n Transfer-Encoding: chunked\r\n\r\n"),
        ):
            with self.subTest(label):
                self.assertIs(False, raw_copy.aistor_serves(self.raw(reply), deadline=Deadline(5.0)))


class AistorStateTest(unittest.TestCase):
    """The deploy's current record of the AIStor step, as the code location container reads it: only the exact text ``started`` counts."""

    def state(self, text: str | None) -> dict[str, str]:
        folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, folder)
        if text is not None:
            (folder / "state").write_text(text)
        return {"AIRBYTE_AISTOR_STATE_FILE": str(folder / "state")}

    def test_only_the_started_record_counts(self) -> None:
        self.assertIs(True, raw_copy.aistor_started(self.state("started\n")))
        for label, text in (
            ("a recorded licence skip", "skipped: no AIStor licence file was on the host at the last deploy; place the licence and deploy again\n"),
            ("no record, which a failed step leaves", None),
            ("an empty record", ""),
            ("a record cut short", "start"),
            ("another text", "started\nstarted\n"),
            ("a record that ends in CRLF", "started\r\n"),
            ("a record that ends in a carriage return", "started\r"),
        ):
            with self.subTest(label):
                self.assertIs(False, raw_copy.aistor_started(self.state(text)))

    def test_an_unreadable_record_does_not_count(self) -> None:
        folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, folder)
        (folder / "a_folder").mkdir()
        (folder / "not_text").write_bytes(b"started\xff\n")
        for label, name in (("a record that is a folder", "a_folder"), ("a record that is not UTF-8 text", "not_text")):
            with self.subTest(label):
                self.assertIs(False, raw_copy.aistor_started({"AIRBYTE_AISTOR_STATE_FILE": str(folder / name)}))

    def test_no_setting_is_a_settings_error_that_names_the_setting_only(self) -> None:
        with self.assertRaises(SettingsError) as caught:
            raw_copy.aistor_started({})
        self.assertIn("AIRBYTE_AISTOR_STATE_FILE", str(caught.exception))


class CommandTest(unittest.TestCase):
    def run_main(
        self,
        argv: list[str],
        api: StandIn | None = None,
        *,
        error: Exception | None = None,
        owned: tuple[int, ...] = (),
        endpoints: tuple[str, str] = (ENDPOINT, PUBLISHER_ENDPOINT),
        aistor_state: str | None = "started\n",
    ) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        factory: Callable[[], Any] = (lambda: api or StandIn()) if error is None else mock.Mock(side_effect=error)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        for job in owned:
            keep(JobLedger(Path(folder.name)), job, CONNECTION)
        # The files that the deploy writes for the container: Airbyte's address and the two endpoints of the saved bridge record.
        settings = Path(folder.name) / "settings"
        settings.mkdir()
        environment = {}
        for name, value in (
            ("AIRBYTE_API_URL_FILE", "http://10.42.0.1:8001"),
            ("AIRBYTE_AISTOR_ENDPOINT_FILE", endpoints[0]),
            ("AIRBYTE_PUBLISHER_ENDPOINT_FILE", endpoints[1]),
        ):
            (settings / name.lower()).write_text(value + "\n")
            environment[name] = str(settings / name.lower())
        # The deploy's authoritative record of the AIStor step, as the container reads it; None leaves it missing.
        if aistor_state is not None:
            (settings / "state").write_text(aistor_state)
        environment["AIRBYTE_AISTOR_STATE_FILE"] = str(settings / "state")
        with (
            mock.patch.object(raw_copy, "open_api", factory),
            mock.patch.dict("os.environ", environment),
            mock.patch.object(raw_copy, "open_ledger", lambda: JobLedger(Path(folder.name))),
            mock.patch("sys.stdin", io.StringIO(SECRET_LINE)),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            code = raw_copy.main(argv)
        self.last_ledger = JobLedger(Path(folder.name))
        return code, out.getvalue(), err.getvalue()

    def test_status_says_whether_the_selection_is_the_fixed_sample_and_how_many_jobs_are_active_and_writes_no_glob_or_id(self) -> None:
        code, out, err = self.run_main(["status", "--bucket", BUCKET], StandIn(active=(1, 2)))
        self.assertEqual(0, code)
        self.assertEqual({"selection_is_fixed_sample": True, "destination_is_project_landing": True, "files": len(WANTED), "active_jobs": 2}, result(code, out))
        self.assertEqual("the command finished\n", err)
        self.assertNotIn(CONNECTION, out)

    def test_status_of_the_full_release_says_false_and_exits_0(self) -> None:
        code, out, _ = self.run_main(["status", "--bucket", BUCKET], StandIn((*WANTED, "vital_files/0001.vital")))
        self.assertEqual(0, code)
        self.assertEqual(False, result(code, out)["selection_is_fixed_sample"])

    def test_status_of_another_destination_says_false_and_exits_0(self) -> None:
        code, out, _ = self.run_main(["status", "--bucket", BUCKET], StandIn(bucket="another-bucket"))
        self.assertEqual((0, False), (code, result(code, out)["destination_is_project_landing"]))

    def test_status_does_not_call_a_destination_correct_that_is_an_aws_destination_or_another_endpoint_or_a_paused_connection(self) -> None:
        for label, api, field in (
            ("an AWS destination", StandIn(endpoint=None), "destination_is_project_landing"),
            ("another endpoint", StandIn(endpoint="http://10.42.9.1:9000"), "destination_is_project_landing"),
            ("a paused connection", StandIn(status="inactive"), "destination_is_project_landing"),
            ("a source with no proxy endpoint", StandIn(source_endpoint=None), "destination_is_project_landing"),
            ("a source at another endpoint", StandIn(source_endpoint="http://10.42.9.1:9100"), "destination_is_project_landing"),
        ):
            with self.subTest(label):
                code, out, _ = self.run_main(["status", "--bucket", BUCKET], api)
                self.assertEqual((0, False), (code, json.loads(out)[field]))

    def test_status_and_start_read_whether_aistor_is_ready_now_and_a_recorded_skip_with_an_active_connection_is_not_ready(self) -> None:
        """The status keeps the four fields that the ingestion runner compares; readiness is inside the destination flag."""
        fields = {"selection_is_fixed_sample", "destination_is_project_landing", "files", "active_jobs"}
        skip = "skipped: no AIStor licence file was on the host at the last deploy; place the licence and deploy again\n"
        for label, api, state in (
            ("a server without write quorum", StandIn(), "started\n"),
            ("a recorded licence skip and a server that answers", StandIn(), skip),
        ):
            with self.subTest(label):
                if state == "started\n":
                    api.serves = False
                code, out, _ = self.run_main(["status", "--bucket", BUCKET], api, aistor_state=state)
                self.assertEqual((0, fields, False), (code, set(result(code, out)), result(code, out)["destination_is_project_landing"]))
                code, out, err = self.run_main(["start", "--bucket", BUCKET, "--run", RUN], api, aistor_state=state)
                self.assertEqual((1, "", "raw_copy refused: storage_not_serving\n"), (code, out, err))
                self.assertEqual(0, api.started)
        ready = StandIn()
        code, out, _ = self.run_main(["status", "--bucket", BUCKET], ready)
        self.assertEqual((fields, True), (set(result(code, out)), result(code, out)["destination_is_project_landing"]))
        self.assertEqual([ENDPOINT], ready.probed)

    def test_a_start_with_no_authoritative_record_is_refused_although_the_host_copy_says_started(self) -> None:
        """The AIStor step writes the host's copy (``aistor.state`` in the compose folder) after the authoritative record and removes it before; the raw copy
        reads the authoritative record only, so a copy that says ``started`` beside a missing record starts nothing."""
        api = StandIn()
        folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, folder)
        (folder / "aistor.state").write_text("started\n")
        code, out, err = self.run_main(["start", "--bucket", BUCKET, "--run", RUN], api, aistor_state=None)
        self.assertEqual((1, "", "raw_copy refused: storage_not_serving\n"), (code, out, err))
        self.assertEqual(0, api.started)
        code, out, _ = self.run_main(["status", "--bucket", BUCKET], api, aistor_state=None)
        self.assertEqual((0, False), (code, result(code, out)["destination_is_project_landing"]))

    def test_route_ports_that_the_deploy_saved_other_than_the_defaults_are_the_ones_that_status_and_start_require(self) -> None:
        moved = ("http://10.42.0.1:19000", "http://10.42.0.1:19100")
        api = StandIn(endpoint=moved[0], source_endpoint=moved[1])
        code, out, _ = self.run_main(["status", "--bucket", BUCKET], api, endpoints=moved)
        self.assertEqual((0, True), (code, result(code, out)["destination_is_project_landing"]))
        code, out, err = self.run_main(["start", "--bucket", BUCKET, "--run", RUN], api, endpoints=moved)
        self.assertEqual((0, {"job": 7}, "the command finished\n"), (code, result(code, out), err))
        self.assertEqual([moved[0], moved[0]], api.probed)
        for label, connection in (
            ("the default ports", StandIn()),
            ("the saved destination and the default source port", StandIn(endpoint=moved[0])),
        ):
            with self.subTest(label):
                code, _, err = self.run_main(["start", "--bucket", BUCKET, "--run", RUN], connection, endpoints=moved)
                self.assertEqual(1, code)
                self.assertIn("_differs", err)
                self.assertEqual(0, connection.started)

    def test_start_prints_the_job_id_only(self) -> None:
        code, out, _ = self.run_main(["start", "--bucket", BUCKET, "--run", RUN])
        self.assertEqual((0, {"job": 7}), (code, result(code, out)))
        self.assertEqual(CONNECTION, self.last_ledger.connection_of(7))
        self.assertEqual([7], self.last_ledger.jobs_of(RUN, SECRET))

    def test_start_on_another_destination_exits_1_with_the_code_word_and_starts_nothing(self) -> None:
        api = StandIn(path="other")
        code, out, err = self.run_main(["start", "--bucket", BUCKET, "--run", RUN], api)
        self.assertEqual((1, "", "raw_copy refused: destination_differs\n"), (code, out, err))
        self.assertEqual(0, api.started)

    def test_start_on_the_full_release_exits_1_with_the_code_word_and_starts_nothing(self) -> None:
        api = StandIn((*WANTED, "vital_files/0001.vital"))
        code, out, err = self.run_main(["start", "--bucket", BUCKET, "--run", RUN], api)
        self.assertEqual((1, "", "raw_copy refused: selection_differs\n"), (code, out, err))
        self.assertEqual(0, api.started)

    def test_wait_keeps_the_job_and_its_status_shows_only_fixed_advice_and_exits_1_for_a_failed_sync(self) -> None:
        api = StandIn()
        api.statuses[7] = ["failed"]
        code, out, err = self.run_main(["wait", "--job", "7", "--run", RUN, "--deadline-seconds", "60"], api, owned=(7,))
        self.assertEqual((1, "", results.line(raw_copy.SYNC_FAILED)), (code, out, err))

    def test_wait_exits_0_for_a_succeeded_sync(self) -> None:
        api = StandIn()
        api.statuses[7] = ["succeeded"]
        code, out, _ = self.run_main(["wait", "--job", "7", "--run", RUN, "--deadline-seconds", "60"], api, owned=(7,))
        self.assertEqual((0, {"job": 7, "status": "succeeded"}), (code, result(code, out)))

    def test_wait_and_cancel_of_a_job_that_was_not_started_by_this_tool_exit_1_with_the_code_word(self) -> None:
        for command in (["wait", "--job", "7", "--run", RUN, "--deadline-seconds", "60"], ["cancel", "--job", "7", "--run", RUN]):
            with self.subTest(command=command[0]):
                api = StandIn()
                code, out, err = self.run_main(command, api)
                # Clean slate: a job that no start of this command's secret recorded is refused before any send.
                self.assertEqual((1, "", "raw_copy refused: not_this_command\n", []), (code, out, err, api.log))

    def test_cancel_prints_the_status_after_the_cancellation(self) -> None:
        code, out, _ = self.run_main(["cancel", "--job", "7", "--run", RUN], owned=(7,))
        self.assertEqual((0, {"job": 7, "status": "cancelled"}), (code, result(code, out)))

    def test_record_prints_the_closed_facts(self) -> None:
        code, out, _ = self.run_main(["record", "--job", "7", "--run", RUN], owned=(7,))
        self.assertEqual(0, code)
        self.assertEqual({"jobId", "status", "rowsSynced", "bytesSynced"}, set(result(code, out)))

    def test_an_error_of_another_kind_shows_its_type_and_never_its_text(self) -> None:
        code, out, err = self.run_main(["status", "--bucket", BUCKET], error=AirbyteError("secret marker_5521 in the text"))
        self.assertEqual((1, ""), (code, out))
        self.assertEqual("refused: airbyte error\n", err)

    def test_a_job_number_that_is_not_a_whole_number_is_refused_by_the_parser_without_echoing_it(self) -> None:
        err = io.StringIO()
        with mock.patch.object(raw_copy, "open_api", lambda: StandIn()), contextlib.redirect_stderr(err):
            code = raw_copy.main(["wait", "--job", "marker_9", "--run", RUN, "--deadline-seconds", "60"])
        self.assertEqual((2, USAGE), (code, err.getvalue()))


class RowsClient(HttpRawCopyApi):
    """The client whose job listing answers ``pages`` in turn (a page that is an exception is raised), through the real page reader."""

    def __init__(self, pages: list[Any]) -> None:
        self.pages = list(pages)

    def call(self, method: str, path: str, body: Any = None, *, deadline: Deadline | None = None, gate: Callable[[], None] | None = None) -> dict[str, Any]:
        page = self.pages.pop(0) if self.pages else []
        if isinstance(page, Exception):
            raise page
        return {"data": page, "next": "more" if page else ""}


def sync_row(job: int, status: Any = "running") -> dict[str, Any]:
    return {"jobId": job, "status": status, "jobType": "sync", "connectionId": CONNECTION, "startTime": "2099-01-01T00:00:00Z"}


class PartialListingTest(unittest.TestCase):
    """A job listing with a row that is not of its documented form is not whole, never empty: every job that any of its rows names stays in doubt, so a
    start whose next listing is partial names each of them unresolved and cancels nothing (I16)."""

    def test_a_listing_with_a_malformed_row_names_every_job_that_its_rows_name(self) -> None:
        for name, pages in (
            ("a status outside the API", [[sync_row(8), sync_row(7, "synthetic-status")]]),
            ("a null row", [[sync_row(8), None, sync_row(7, "succeeded")]]),
            ("a second page that fails", [[sync_row(8), sync_row(7)], AirbyteError("GET jobs did not finish within its deadline")]),
        ):
            with self.subTest(name), self.assertRaises(AirbyteError) as caught:
                RowsClient(pages).job_listing(CONNECTION)
            # A page refused for its form (the stand-in's failed page is such a refusal: no ``NoReply``) may have named any job (``UNSURE_JOB``).
            self.assertEqual((0, 7, 8), getattr(caught.exception, "named", None))

    def test_a_start_whose_next_listing_has_a_malformed_row_names_both_jobs_and_cancels_nothing(self) -> None:
        api = StandIn()
        real = api.job_listing

        def partial_after(connection_id: str, *, deadline: Deadline | None = None) -> list[tuple[int, str]]:
            if api.started:
                return RowsClient([[sync_row(8), sync_row(7, "synthetic-status")]]).job_listing(connection_id, deadline=deadline)
            return real(connection_id, deadline=deadline)

        api.job_listing = partial_after  # type: ignore[method-assign]
        ledger = ledger_in(self)
        api.ledger = ledger
        with self.assertRaises(RawCopyError) as caught:
            start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=FakeClock().time)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        # Round 20: no ID of the refused listing is kept (job 8): the start's own job and the doubt of every job of the run are.
        self.assertEqual([], ledger.jobs_of(RUN, SECRET))
        self.assertEqual([], [line for line in api.log if line.startswith("cancel_job")])


class SlowLedger(JobLedger):
    """A ledger whose read of the run's jobs takes ``takes`` seconds on the test's clock."""

    def __init__(self, directory: Path, clock: FakeClock, takes: float) -> None:
        super().__init__(directory)
        self.clock, self.takes = clock, takes

    def jobs_of(self, run: str | None, secret: str | None) -> list[int]:
        self.clock.now += self.takes
        return super().jobs_of(run, secret)


class OneDeadlineTest(unittest.TestCase):
    """One deadline per operation, passed down: the ownership reads of a cancel or a wait get only what the operation's own deadline has left after its
    ledger read, no read is sent when nothing is left, and a start's proof reads share one deadline whose late reply proves nothing (I17)."""

    def slow_ledger(self, clock: FakeClock, takes: float) -> JobLedger:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        keep(JobLedger(Path(folder.name)), 7)
        return SlowLedger(Path(folder.name), clock, takes)

    def test_a_cancel_whose_ledger_read_spends_its_budget_sends_no_ownership_read(self) -> None:
        clock = FakeClock()
        api = StandIn()
        with self.assertRaises(RawCopyError) as caught:
            cancel(api, 7, self.slow_ledger(clock, 31.0), run=RUN, secret=SECRET, confirm_seconds=30.0, poll_seconds=5.0, clock=clock.time, sleep=clock.sleep)
        self.assertEqual("ownership_unconfirmed", caught.exception.error_code)
        self.assertEqual([], api.log)

    def test_a_wait_whose_ledger_read_spends_its_deadline_sends_no_ownership_read(self) -> None:
        clock = FakeClock()
        api = StandIn()
        with self.assertRaises(RawCopyError) as caught:
            wait(
                api, 7, self.slow_ledger(clock, 31.0), run=RUN, secret=SECRET, deadline_seconds=30.0, poll_seconds=5.0,
                cancel_confirm_seconds=30.0, clock=clock.time, sleep=clock.sleep,
            )  # fmt: skip
        self.assertEqual("ownership_unconfirmed", caught.exception.error_code)
        self.assertNotIn("raw_connection", api.log)

    def test_control_a_cancel_whose_ledger_read_leaves_time_reads_with_what_is_left(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.statuses[7] = ["succeeded"]
        self.assertEqual(
            "succeeded",
            cancel(api, 7, self.slow_ledger(clock, 10.0), run=RUN, secret=SECRET, confirm_seconds=30.0, poll_seconds=5.0, clock=clock.time, sleep=clock.sleep),
        )
        self.assertEqual([20.0], api.seen["raw_connection"])

    def test_a_listing_after_the_start_that_answers_after_the_start_deadline_proves_nothing(self) -> None:
        clock = FakeClock()
        api = StandIn()
        real = api.job_listing

        def late_after(connection_id: str, *, deadline: Deadline | None = None) -> list[tuple[int, str]]:
            if api.started:
                clock.now += raw_copy.START_SECONDS + 1
            return real(connection_id, deadline=deadline)

        api.job_listing = late_after  # type: ignore[method-assign]
        ledger = ledger_in(self)
        api.ledger = ledger
        with mock.patch("scripts.deadline.time.monotonic", clock.time), self.assertRaises(RawCopyError) as caught:
            start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=FakeClock().time)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        self.assertEqual([], ledger.jobs_of(RUN, SECRET))


def wire_job(number: int, status: str = "running", connection: str = CONNECTION, kind: str = "sync") -> dict[str, Any]:
    return {"jobId": number, "status": status, "connectionId": connection, "jobType": kind, "startTime": "2099-01-01T00:00:00Z"}


# A whole job but for its ID, which the reply names twice.
TWICE_NAMED = f'{{"jobId":7,"jobId":8,"status":"running","connectionId":"{CONNECTION}","jobType":"sync","startTime":"2099-01-01T00:00:00Z"}}'


def wire_listing(*jobs: dict[str, Any]) -> dict[str, Any]:
    """A page of a job list as Airbyte gives it: a ``next`` on a page that holds jobs and an empty one only on the empty page that ends the list
    (PaginationMapper.getNextOffset)."""
    return {"data": list(jobs), "next": "more" if jobs else ""}


def later_page(method: str, target: str) -> bool:
    """Whether a request asks for a page of a list after its first one: a stand-in of one page answers it with the empty page that ends the list."""
    return method == "GET" and "offset=" in target and not target.endswith("offset=0")


class SendApi(HttpRawCopyApi):
    """The raw copy's client with only its wire exchange (``send``) replaced, so every reply goes through the one reader, the gate and the job reads. Each
    listing answers the next of ``lists``, the start answers ``post`` and a job read the next of ``replies`` (a document, raw bytes, or a status and either);
    a cancel is accepted. The empty page that ends each listing is answered here and is not in ``sent``."""

    def storage_serves(self, endpoint: str, *, deadline: Deadline) -> bool:
        return True

    def __init__(self, *, lists: tuple[Any, ...] = (), replies: tuple[Any, ...] = (), post: Any = None, token_first: Any = None) -> None:
        super().__init__("http://10.0.0.1:8001", "client", "secret")
        self.token = "token"  # noqa: S105 - a stand-in token, no secret
        self.lists, self.replies = iter(lists), iter(replies)
        self.post = post if post is not None else wire_job(7)
        self.posts = [token_first] if token_first is not None else []
        self.sent: list[tuple[str, str]] = []

    def legacy_record_objects(self, *, deadline: Deadline | None = None) -> list[str]:
        return []

    def raw_connection(self, *, deadline: Deadline | None = None) -> RawConnection:
        return RawConnection(CONNECTION, WANTED, BUCKET, LANDING_PATH, ENDPOINT, PUBLISHER_ENDPOINT, "active")

    def wire(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        path = target.removeprefix("/api/public/v1").partition("?")[0]
        if later_page(method, target):
            return 200, json.dumps(wire_listing()).encode()
        self.sent.append((method, path))
        if path == "/applications/token":
            return 200, json.dumps(TOKEN_REPLY).encode()
        if method == "DELETE":
            return 200, json.dumps(wire_job(int(path.rsplit("/", 1)[-1]), "cancelled")).encode()
        if method == "POST":
            value = self.posts.pop(0) if self.posts else self.post
        elif path == "/jobs":
            value = next(self.lists, wire_listing())
        else:
            value = next(self.replies, wire_job(int(path.rsplit("/", 1)[-1]), "cancelled"))
        status, document = value if isinstance(value, tuple) else (200, value)
        return status, document if isinstance(document, bytes) else json.dumps(document).encode()

    def deleted(self, job: int = 7) -> bool:
        return ("DELETE", f"/jobs/{job}") in self.sent


def run_command(api: SendApi, ledger: JobLedger, *arguments: str) -> tuple[int, dict[str, Any]]:
    """One command of the raw copy, through its entry point, on a clock that moves only when the command sleeps: its exit and its printed document."""
    clock = FakeClock()
    out = io.StringIO()
    with (
        mock.patch.object(raw_copy, "open_api", return_value=api),
        mock.patch.object(raw_copy, "open_ledger", return_value=ledger),
        mock.patch.object(raw_copy, "open_endpoints", return_value=ENDPOINTS),
        mock.patch.object(raw_copy, "aistor_started", return_value=True),
        mock.patch("scripts.deadline.time.monotonic", clock.time),
        mock.patch("scripts.ingestion.raw_copy.time.sleep", clock.sleep),
        mock.patch("sys.stdin", io.StringIO(SECRET_LINE)),
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(io.StringIO()),
    ):
        status = raw_copy.main(list(arguments))
    return status, result(status, out.getvalue())


def own_job(ledger: JobLedger, job: int = 7) -> None:
    ledger.resolve(ledger.begin(CONNECTION, 10.0, [4], RUN, SECRET), job)


class SingleReaderTest(unittest.TestCase):
    """One reader per transport (I20) and a gate whose state lasts for the command (I21): a reply that is not whole (a status other than 200, a 206, a
    redirect, a field named twice, a short body) is a refusal whose job IDs are never kept; a reply that contradicts what was asked (another job, a status
    outside the API, another connection or job type) ends the command's clean state, so it cancels and credits nothing more."""

    def test_a_cancel_whose_status_read_contradicts_or_is_not_whole_sends_no_delete(self) -> None:
        for name, contradiction in (
            ("another job", wire_job(8)),
            ("a status outside the API", wire_job(7, "synthetic-status")),
            ("another connection", wire_job(7, connection=OTHER_CONNECTION)),
            ("another job type", wire_job(7, kind="reset")),
            ("status 206", (206, wire_job(7))),
            ("a redirect that names a job", (307, wire_job(8))),
            ("a field named twice", TWICE_NAMED.encode()),
        ):
            with self.subTest(name):
                ledger = ledger_in(self)
                own_job(ledger)
                api = SendApi(replies=(wire_job(7), contradiction, wire_job(7, "cancelled")))
                status, _ = run_command(api, ledger, "cancel", "--job", "7", "--run", RUN)
                self.assertEqual((1, False), (status, api.deleted()))

    def test_a_wait_does_not_credit_a_success_read_with_another_connection_or_job_type(self) -> None:
        for name, terminal in (
            ("another connection", wire_job(7, "succeeded", connection=OTHER_CONNECTION)),
            ("another job type", wire_job(7, "succeeded", kind="reset")),
        ):
            with self.subTest(name):
                ledger = ledger_in(self)
                own_job(ledger)
                status, printed = run_command(SendApi(replies=(wire_job(7), terminal)), ledger, "wait", "--job", "7", "--run", RUN)
                self.assertEqual(1, status)
                self.assertNotEqual("succeeded", printed.get("status"))

    def test_a_body_shorter_than_its_content_length_is_no_reply(self) -> None:
        payload = json.dumps(wire_listing(wire_job(4, "succeeded"), wire_job(7))).encode()

        class Wire:
            def makefile(self, *_: Any, **__: Any) -> io.BytesIO:
                return io.BytesIO(f"HTTP/1.1 200 OK\r\nContent-Length: {len(payload) + 100}\r\n\r\n".encode() + payload)

            def settimeout(self, _: float) -> None:
                return None

        wire_stand_in = Wire()
        response = http.client.HTTPResponse(wire_stand_in)  # type: ignore[arg-type]
        response.begin()
        with self.assertRaises(wire.WireRefused) as refused:
            wire.read_text(response, 1_000_000, Deadline(2.0, clock=FakeClock().time), wire_stand_in)  # type: ignore[arg-type]
        # Round 17: the refusal keeps no byte of the reply; it says only that a reply came.
        self.assertEqual(("short", True), (refused.exception.reason, refused.exception.came))
        self.assertFalse(hasattr(refused.exception, "partial"))

    def test_control_a_clean_cancel_of_an_own_running_job_sends_its_delete_and_passes(self) -> None:
        ledger = ledger_in(self)
        own_job(ledger)
        api = SendApi(replies=(wire_job(7), wire_job(7), wire_job(7, "cancelled")))
        self.assertEqual((0, True), (run_command(api, ledger, "cancel", "--job", "7", "--run", RUN)[0], api.deleted()))

    def test_a_listing_with_a_field_named_twice_proves_no_job(self) -> None:
        ledger = ledger_in(self)
        twice = f'{{"data":[{TWICE_NAMED}],"next":"more"}}'.encode()
        self.assertEqual("start_unconfirmed", attempt_start(SendApi(lists=(wire_listing(wire_job(4, "succeeded")), twice)), ledger))
        self.assertEqual([], ledger.jobs_of(RUN, SECRET))

    def test_a_start_reply_that_is_not_strict_json_names_no_job(self) -> None:
        # Round 17: no ID is read from a reply that is not whole or not strict JSON (job 71 in a nested object or under an escaped key).
        for name, body in (("nested", b'{"outer":{"jobId":71,'), ("escaped key", b'{"job\\u0049d":71,')):
            with self.subTest(name):
                ledger = ledger_in(self)
                api = SendApi(lists=(wire_listing(wire_job(4, "succeeded")), wire_listing(wire_job(4, "succeeded"))), post=(500, body))
                self.assertEqual("start_unconfirmed", attempt_start(api, ledger))

    def test_a_partial_pre_start_listing_refuses_the_start_before_it_is_sent(self) -> None:
        ledger = ledger_in(self)
        api = SendApi(lists=((206, wire_listing(wire_job(7, "synthetic-status"), wire_job(8))),))
        self.assertEqual("jobs_unreadable", attempt_start(api, ledger))
        self.assertNotIn(("POST", "/jobs"), api.sent)

    def test_a_contradiction_in_one_command_refuses_it_and_sends_no_delete(self) -> None:
        for command, replies in (
            (("cancel", "--job", "7"), (wire_job(7), wire_job(7, "synthetic-status"), wire_job(7, "cancelled"))),
            (("wait", "--job", "7"), (wire_job(7, connection=OTHER_CONNECTION),)),
        ):
            with self.subTest(command[0]):
                ledger = ledger_in(self)
                own_job(ledger)
                api = SendApi(replies=replies)
                first, _ = run_command(api, ledger, *command, "--run", RUN)
                self.assertEqual((1, False), (first, api.deleted()))

    def test_a_refused_start_reply_that_names_the_job_of_its_retry_proves_nothing(self) -> None:
        ledger = ledger_in(self)
        api = SendApi(lists=(wire_listing(wire_job(4, "succeeded")), wire_listing(wire_job(4, "succeeded"), wire_job(7))), token_first=(401, wire_job(7)))
        self.assertEqual(("start_unconfirmed", []), (attempt_start(api, ledger), ledger.jobs_of(RUN, SECRET)))

    def test_a_reply_whose_job_ids_cannot_all_be_read_refuses_the_cancel_and_sends_no_delete(self) -> None:
        # Round 16: a reply about job 7 that is not whole and names a job whose ID the end of its bytes cuts (it may be any job).
        for name, refused in (
            ("a nested ID the end cuts", (500, b'{"jobId":7,"attempts":[{"jobId":1')),
            ("a nested key with no value yet", (500, b'{"jobId":7,"attempts":[{"jobId":')),
        ):
            with self.subTest(name):
                ledger = ledger_in(self)
                own_job(ledger, 7)
                api = SendApi(replies=(refused,))
                first, _ = run_command(api, ledger, "cancel", "--job", "7", "--run", RUN)
                self.assertEqual((1, False), (first, api.deleted()))


MARKER = "sealed_synthetic_review_marker"


class SlowListingApi(SendApi):
    """The wire client whose first listing of jobs comes back ``delay`` seconds after it was sent, on ``clock``."""

    def __init__(self, clock: FakeClock, delay: float) -> None:
        super().__init__()
        self.clock, self.delay, self.slowed = clock, delay, False

    def wire(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        reply = super().wire(method, target, payload, headers, budget)
        if method == "GET" and "/jobs?" in target and not self.slowed:
            self.slowed = True
            self.clock.now += self.delay
        return reply


class OnePartDeadlineTest(unittest.TestCase):
    """I19: each read is a part of its operation's one deadline with the operation's absolute end (``Deadline.within``). A reply after its own part is no
    reply, so nothing that rests on it is sent."""

    def test_a_listing_that_comes_back_after_its_read_limit_sends_no_start(self) -> None:
        for delay in (31.0, 121.0):
            with self.subTest(delay=delay):
                clock = FakeClock()
                api = SlowListingApi(clock, delay)
                with self.assertRaises(RawCopyError) as caught:
                    start(api, WANTED, ledger_in(self), BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=lambda: 10.0, clock=clock.time)
                self.assertEqual("jobs_unreadable", caught.exception.error_code)
                self.assertNotIn(("POST", "/jobs"), api.sent)

    def test_control_a_listing_inside_its_read_limit_lets_the_start_be_sent(self) -> None:
        clock = FakeClock()
        api = SlowListingApi(clock, 29.0)
        with contextlib.suppress(RawCopyError):
            start(api, WANTED, ledger_in(self), BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=lambda: 10.0, clock=clock.time)
        self.assertIn(("POST", "/jobs"), api.sent)


def finished(job: int = 7, **fields: Any) -> dict[str, Any]:
    """A whole record reply of a finished sync job of the raw connection, with ``fields`` changed."""
    return wire_job(job, "succeeded") | {"rowsSynced": 11, "bytesSynced": 5} | fields


class GatedRecordTest(unittest.TestCase):
    """I21: ``record`` reads a job through the same gate as every other command. It prints the record only of a job of this command's own start record,
    and a reply that names another job, connection or job type is refused."""

    def record(self, api: SendApi, ledger: JobLedger) -> tuple[int, dict[str, Any]]:
        return run_command(api, ledger, "record", "--job", "7", "--run", RUN)

    def test_the_record_of_a_job_that_the_run_does_not_own_is_refused_before_any_read(self) -> None:
        api = SendApi(replies=(finished(),))
        self.assertEqual((1, {}), self.record(api, ledger_in(self)))
        self.assertNotIn(("GET", "/jobs/7"), api.sent)

    def test_control_the_record_of_an_own_job_in_no_doubt_is_printed(self) -> None:
        ledger = ledger_in(self)
        own_job(ledger)
        self.assertEqual((0, {"jobId": 7, "status": "succeeded", "rowsSynced": 11, "bytesSynced": 5}), self.record(SendApi(replies=(finished(),)), ledger))

    def test_a_record_reply_of_another_job_connection_or_type_is_refused(self) -> None:
        for name, reply in (
            ("another job", finished(8)),
            ("another connection", finished(connectionId=OTHER_CONNECTION)),
            ("another job type", finished(jobType="reset")),
        ):
            with self.subTest(name):
                ledger = ledger_in(self)
                own_job(ledger)
                self.assertEqual((1, {}), self.record(SendApi(replies=(reply,)), ledger))


Answer = Callable[[str, str, int], tuple[int, Any]]


class ScriptApi(SendApi):
    """The raw copy's client whose wire exchange answers by ``answer``: the method, the path and the count of sends of that method and path so far (from 1).
    ``late`` names the (method, path, count) sends whose reply comes back after the call's deadline: the command's clock moves past it during the send."""

    def __init__(self, answer: Answer, late: frozenset[tuple[str, str, int]] = frozenset()) -> None:
        super().__init__()
        self.answer, self.late = answer, late

    def wire(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        path = target.removeprefix("/api/public/v1").partition("?")[0]
        if later_page(method, target):
            return 200, json.dumps(wire_listing()).encode()
        self.sent.append((method, path))
        count = self.sent.count((method, path))
        clock = getattr(time.monotonic, "__self__", None)
        if (method, path, count) in self.late and isinstance(clock, FakeClock):
            clock.now += budget + 1
        status, document = self.answer(method, path, count)
        return status, document if isinstance(document, bytes) else json.dumps(document).encode()

    def deletes(self, job: int = 7) -> int:
        return self.sent.count(("DELETE", f"/jobs/{job}"))


def cancelling(delete: Callable[[int], tuple[int, Any]], job: int = 7) -> Answer:
    """A server whose token is renewed, whose DELETE of ``job`` answers ``delete`` (by its count) and whose reads of the job show it running until a DELETE."""

    def answer(method: str, path: str, count: int) -> tuple[int, Any]:
        if path == "/applications/token":
            return 200, {**TOKEN_REPLY, "access_token": "renewed"}
        if method == "DELETE":
            return delete(count)
        return 200, wire_job(job, "cancelled" if ("DELETE", f"/jobs/{job}") in api_sends else "running")

    api_sends: list[tuple[str, str]] = []
    answer.sends = api_sends  # type: ignore[attr-defined]
    return answer


def scripted(answer: Answer, late: frozenset[tuple[str, str, int]] = frozenset()) -> ScriptApi:
    api = ScriptApi(answer, late)
    sends = getattr(answer, "sends", None)
    if sends is not None:
        api.sent = sends
    return api


class WireApi(HttpRawCopyApi):
    """The raw copy's client with only its exchange on the wire replaced, so every reply goes through the real call, page reader and job reads. Each listing of
    the connection's jobs answers the next of ``listings`` (a status and its rows), the start answers ``post`` (a status and a document), a read of job N
    answers ``documents[N]`` when it is there (a status and a document) and otherwise a running sync of the connection made after the attempt, and a
    cancel is accepted. The empty page that ends each listing is answered here and is not in ``calls``."""

    def storage_serves(self, endpoint: str, *, deadline: Deadline) -> bool:
        return True

    def __init__(self, listings: list[tuple[int, list[Any]]], post: tuple[int, Any], documents: dict[int, tuple[int, Any]] | None = None) -> None:
        super().__init__("http://10.0.0.1:8001", "client", "secret")
        self.token = "token"  # noqa: S105 - a stand-in token, no secret
        self.listings, self.post, self.documents = listings, post, documents or {}
        self.calls: list[str] = []

    def legacy_record_objects(self, *, deadline: Deadline | None = None) -> list[str]:
        return []

    def raw_connection(self, *, deadline: Deadline | None = None) -> RawConnection:
        return RawConnection(CONNECTION, WANTED, BUCKET, LANDING_PATH, ENDPOINT, PUBLISHER_ENDPOINT, "active")

    def wire(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        path = target.removeprefix("/api/public/v1")
        if later_page(method, target):
            return 200, json.dumps(wire_listing()).encode()
        self.calls.append(f"{method} {path.partition('?')[0]}")
        if path == "/applications/token":
            return 200, json.dumps(TOKEN_REPLY).encode()
        job = int(path.partition("?")[0].rsplit("/", 1)[1]) if path.partition("?")[0].rsplit("/", 1)[1].isdigit() else 0
        made = {"jobId": job, "status": "running", "jobType": "sync", "connectionId": CONNECTION, "startTime": "2099-01-01T00:00:00Z"}
        if method == "POST":
            status, document = self.post
        elif method == "DELETE":
            status, document = 200, {**made, "status": "cancelled"}
        elif "?" in path:
            status, rows = self.listings.pop(0) if len(self.listings) > 1 else self.listings[0]
            document = {"data": rows, "next": "more" if rows else ""}
        else:
            status, document = self.documents.get(job, (200, made))
        return status, json.dumps(document).encode()


def attempt_start(api: SendApi, ledger: JobLedger) -> str:
    try:
        start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=lambda: 10.0, clock=FakeClock().time)
    except RawCopyError as error:
        return error.error_code
    return "started"


def chain_text(error: BaseException) -> str:
    """The text of an exception and of every exception of its chain (its cause and its context), as a traceback would show them."""
    texts: list[str] = []
    current: BaseException | None = error
    while current is not None:
        texts.append(f"{type(current).__name__}: {current}")
        current = current.__cause__ or current.__context__
    return "\n".join(texts)


# An ID that a reply gives, of Airbyte's own form, which no error may hold.
GIVEN_ID = "9d5e1c7a-6f3b-4e2d-8a10-51937c0ffee5"


class RoutedApi(HttpRawCopyApi):
    """The raw copy's client with its wire exchange answered by route: the workspace, the connection, whose source and destination IDs are ``named``, and a
    source or destination read that answers ``status``. Each list is one page, which the empty page ends."""

    def __init__(self, named: str, status: int) -> None:
        super().__init__("http://10.0.0.1:8001", "client", "secret")
        self.token = "token"  # noqa: S105 - a stand-in token, no secret
        self.named, self.status = named, status

    def wire(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        path = target.removeprefix("/api/public/v1").partition("?")[0]
        if later_page(method, target):
            return 200, json.dumps(wire_listing()).encode()
        if path == "/workspaces":
            workspace = {"workspaceId": WORKSPACE, "name": "w", "dataResidency": "auto", "notifications": {}}
            return 200, json.dumps({"data": [workspace], "next": "more"}).encode()
        if path == "/connections":
            row = {
                "name": CONNECTION_NAME,
                "workspaceId": WORKSPACE,
                "connectionId": CONNECTION,
                "sourceId": self.named,
                "destinationId": self.named,
                "status": "active",
                "schedule": {"scheduleType": "manual"},
                "configurations": {"streams": []},
                "createdAt": 1,
                "tags": [],
            }
            return 200, json.dumps({"data": [row], "next": "more"}).encode()
        # A source or destination read is whole, as Airbyte's own reply is, but for its configuration.
        kind = "source" if path.startswith("/sources/") else "destination"
        actor = {f"{kind}Id": self.named, "name": kind, f"{kind}Type": "s3", "definitionId": CONNECTION, "workspaceId": WORKSPACE, "createdAt": 1}
        return self.status, json.dumps(actor).encode()


def unfinished_chunks(*parts: bytes) -> bytes:
    """A chunked reply of ``parts`` without its last chunk."""
    return b"HTTP/1.1 200 Synthetic\r\nTransfer-Encoding: chunked\r\n\r\n" + b"".join(f"{len(part):x}\r\n".encode() + part + b"\r\n" for part in parts)


class TimesOut(io.BytesIO):
    """A socket's stream whose reads after its bytes time out, as a socket with a timeout does when nothing more comes."""

    def readinto(self, buffer: Any) -> int:
        count = super().readinto(buffer)
        if not count:
            raise TimeoutError("timed out")
        return count


class ScopedRefusalTest(unittest.TestCase):
    """Round 12: a refused reply (401 included) to a call about one job that names another job puts the job asked about in doubt before any repeat, so the
    repeat is never sent; and once a reply of the cancel puts the job in doubt, the cancel stops (``job_not_owned``) without reading the job again."""

    def test_control_a_cancel_refused_with_401_that_names_no_other_job_is_repeated_once_and_confirmed(self) -> None:
        ledger = ledger_in(self)
        own_job(ledger)
        api = scripted(cancelling(lambda count: (401, {"message": "synthetic"}) if count == 1 else (200, wire_job(7, "cancelled"))))
        status, printed = run_command(api, ledger, "cancel", "--job", "7", "--run", RUN)
        self.assertEqual((0, 2, "cancelled"), (status, api.deletes(), printed.get("status")))

    def test_a_cancel_refused_with_401_that_names_another_job_sends_no_second_delete(self) -> None:
        ledger = ledger_in(self)
        own_job(ledger)
        api = scripted(cancelling(lambda count: (401, {"jobId": 8, "message": "synthetic"}) if count == 1 else (200, wire_job(7, "cancelled"))))
        status, printed = run_command(api, ledger, "cancel", "--job", "7", "--run", RUN)
        self.assertEqual((1, 1), (status, api.deletes()))
        self.assertNotEqual("cancelled", printed.get("status"))
        # A 401 whose bytes hold an ID-shaped value is no refused token: it may have named any job, so the run is in doubt and no ID is read from it.

    def test_a_status_read_refused_with_401_that_names_another_job_is_not_repeated_and_nothing_is_cancelled(self) -> None:
        ledger = ledger_in(self)
        own_job(ledger)
        answer = cancelling(lambda _: (200, wire_job(7, "cancelled")))

        def refuses_once(method: str, path: str, count: int) -> tuple[int, Any]:
            if (method, path) == ("GET", "/jobs/7") and count == 2:
                return 401, {"jobId": 8}
            if (method, path) == ("GET", "/jobs/7") and count > 2:
                return 200, wire_job(7, "succeeded")
            return answer(method, path, count)

        api = scripted(refuses_once)
        api.sent = answer.sends  # type: ignore[attr-defined]
        status, _ = run_command(api, ledger, "wait", "--job", "7", "--run", RUN)
        self.assertEqual((1, 2, 0), (status, api.sent.count(("GET", "/jobs/7")), api.deletes()))

    def test_a_cancel_whose_delete_reply_puts_the_job_in_doubt_reads_the_job_no_more(self) -> None:
        for name, reply in (
            ("another connection", (200, wire_job(7, "cancelled", connection=OTHER_CONNECTION))),
            ("refused naming another job", (409, {"jobId": 8})),
        ):
            with self.subTest(name):
                ledger = ledger_in(self)
                own_job(ledger)
                api = scripted(cancelling(lambda _, reply=reply: reply))  # type: ignore[misc]
                status, _ = run_command(api, ledger, "cancel", "--job", "7", "--run", RUN)
                after = api.sent[api.sent.index(("DELETE", "/jobs/7")) + 1 :]
                self.assertEqual((1, 1, []), (status, api.deletes(), [send for send in after if send[0] == "GET"]))


def framed(status: int, body: bytes) -> bytes:
    return f"HTTP/1.1 {status} Synthetic\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body


def cut_reply(body: bytes) -> bytes:
    """A reply whose length promises more than its body holds."""
    return f"HTTP/1.1 500 Synthetic\r\nContent-Length: {len(body) + 50}\r\n\r\n".encode() + body


class WireSendApi(SendApi):
    """The raw copy's client on the real wire exchange: only the socket is stood in (``routed``)."""

    wire = HttpRawCopyApi.wire


def routed(handler: Callable[[str, str], bytes], stream: Callable[[bytes], io.BytesIO] = io.BytesIO, *, every_page: bool = False) -> Any:
    """Every connection of the client answers the raw bytes that ``handler`` gives for the request's method and target, read by ``http.client`` from
    ``stream`` over them. The page after the first of a list is the empty page that ends it, which ``handler`` is asked for only with ``every_page``."""

    class Socket:
        def __init__(self) -> None:
            self.raw = b""

        def makefile(self, _mode: str) -> io.BufferedReader:
            # As a socket's own file: a buffered reader over its raw stream, which a caller may detach (``scripts.exact_framing.WholeResponse``).
            return io.BufferedReader(stream(self.raw))

    class Connection:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            self.sock: Any = None
            self.wire = Socket()
            self.method = "GET"

        def request(self, method: str, target: str, *_args: Any, **_kwargs: Any) -> None:
            self.method = method
            self.wire.raw = page(wire_listing()) if later_page(method, target) and not every_page else handler(method, target)

        def getresponse(self) -> http.client.HTTPResponse:
            response: http.client.HTTPResponse = getattr(self, "response_class", http.client.HTTPResponse)(self.wire, method=self.method)  # type: ignore[arg-type]
            response.begin()
            return response

        def close(self) -> None:
            return

    return mock.patch.object(http.client, "HTTPConnection", side_effect=Connection)


def refused_command(api: SendApi, ledger: JobLedger, *arguments: str) -> tuple[int, str]:
    """One command of the raw copy through its entry point: its exit and its standard error."""
    err = io.StringIO()
    clock = FakeClock()
    with (
        mock.patch.object(raw_copy, "open_api", return_value=api),
        mock.patch.object(raw_copy, "open_ledger", return_value=ledger),
        mock.patch.object(raw_copy, "open_endpoints", return_value=ENDPOINTS),
        mock.patch.object(raw_copy, "aistor_started", return_value=True),
        mock.patch("scripts.deadline.time.monotonic", clock.time),
        mock.patch("scripts.ingestion.raw_copy.time.sleep", clock.sleep),
        mock.patch("sys.stdin", io.StringIO(SECRET_LINE)),
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(err),
    ):
        status = raw_copy.main(list(arguments))
    return status, err.getvalue()


def command_streams(api: SendApi, ledger: JobLedger, *arguments: str) -> tuple[int, str, str]:
    """One command of the raw copy through its entry point: its exit and its two streams."""
    out, err = io.StringIO(), io.StringIO()
    clock = FakeClock()
    with (
        mock.patch.object(raw_copy, "open_api", return_value=api),
        mock.patch.object(raw_copy, "open_ledger", return_value=ledger),
        mock.patch.object(raw_copy, "open_endpoints", return_value=ENDPOINTS),
        mock.patch.object(raw_copy, "aistor_started", return_value=True),
        mock.patch("scripts.deadline.time.monotonic", clock.time),
        mock.patch("scripts.ingestion.raw_copy.time.sleep", clock.sleep),
        mock.patch("sys.stdin", io.StringIO(SECRET_LINE)),
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
    ):
        status = raw_copy.main(list(arguments))
    return status, out.getvalue(), err.getvalue()


def other_job(job: int, sent: list[tuple[str, int]]) -> bytes:
    """The reply about a job that the cut reply did not name: running until a DELETE of it was sent, cancelled after it."""
    return framed(200, json.dumps(wire_job(job, "cancelled" if ("DELETE", job) in sent else "running")).encode())


def page(document: dict[str, Any]) -> bytes:
    return framed(200, json.dumps(document).encode())


class VerifiedStepTest(unittest.TestCase):
    """Round 22: the time left is read again after the clean check and before the send, no client keeps a send of its own, each change of the proof
    marker reads back before the start is credited, and each page of a job listing is judged before the next page is asked for."""

    def test_a_refused_listing_after_the_start_stores_no_job_of_it(self) -> None:
        # Round 22 (rule I30g): the listing after the start named job 11 twice, and job 11 was written to the ledger.
        ledger = ledger_in(self)
        own_job(ledger, 7)
        sends: list[str] = []

        def answer(method: str, target: str) -> bytes:
            sends.append(method)
            if method == "POST":
                return page(wire_job(9))
            if target.partition("?")[0].endswith("/jobs"):
                prior = wire_job(7, "succeeded")
                return page(wire_listing(prior) if sends == ["GET"] else wire_listing(prior, wire_job(9), wire_job(11), wire_job(11)))
            return page(wire_job(9))

        with routed(answer):
            code, _, _ = command_streams(WireSendApi(), ledger, "start", "--run", RUN, "--bucket", BUCKET)
        named = set(ledger.known())
        self.assertEqual((1, False, ["GET", "POST", "GET"]), (code, 11 in named, sends))

    def test_each_change_of_the_proof_marker_reads_back_before_the_start_is_credited(self) -> None:
        # Round 22 (rule I30f): a dropped write or removal of the proof marker (``PENDING_FILE``) still ended the start with its job and a closed mark.
        for fault in ("create", "remove"):
            with self.subTest(fault=fault):
                self.check_proof_marker(fault)

    def check_proof_marker(self, fault: str) -> None:
        ledger = ledger_in(self)
        replace = output_file.replace_owned_file
        unlink = os.unlink
        dropped: list[str] = []

        def write(path: Path, text: str, **kwargs: Any) -> None:
            if fault == "create" and path == ledger.pending:
                dropped.append(path.name)
                return
            replace(path, text, **kwargs)

        def remove(path: str | Path, *args: Any, **kwargs: Any) -> None:
            if fault == "remove" and Path(path) == ledger.pending:
                dropped.append(ledger.pending.name)
                return
            unlink(path, *args, **kwargs)

        started = False

        def answer(method: str, target: str) -> bytes:
            nonlocal started
            if method == "POST":
                started = True
                return page(wire_job(9))
            if target.partition("?")[0].endswith("/jobs"):
                return page(wire_listing(wire_job(9)) if started else wire_listing())
            return page(wire_job(9))

        with routed(answer), mock.patch.object(raw_copy, "replace_owned_file", write), mock.patch.object(os, "unlink", remove):
            code, out, _ = command_streams(WireSendApi(), ledger, "start", "--bucket", BUCKET, "--run", RUN)
        self.assertEqual(1, len(dropped))
        self.assertEqual((1, "", []), (code, out, ledger.jobs_of(RUN, SECRET)))

    def test_no_send_after_the_hold_read_used_up_the_deadline(self) -> None:
        # Round 22 finding 4 (rule I30d): the hold was read before the start, the start's deadline passed while it was read, and the start was sent.
        ledger = ledger_in(self)
        clock = FakeClock()
        sends: list[str] = []
        check_clean = raw_copy.JobEvidence.check_clean

        def answer(method: str, _target: str) -> bytes:
            sends.append(method)
            return page(wire_job(9) if method == "POST" else wire_listing())

        def slow_check(gate: raw_copy.JobEvidence) -> None:
            check_clean(gate)
            if gate.sending is not None and sends == ["GET"]:
                clock.sleep(raw_copy.START_SECONDS + 1.0)

        with routed(answer), mock.patch.object(raw_copy.JobEvidence, "check_clean", slow_check), mock.patch(f"{__name__}.FakeClock", return_value=clock):
            code, _, _ = command_streams(WireSendApi(), ledger, "start", "--run", RUN, "--bucket", BUCKET)
        self.assertEqual((1, ["GET"]), (code, sends))

    def test_a_bad_first_page_holds_the_token_before_the_next_page_is_asked_for(self) -> None:
        # Round 22 (rule I30g): a page that names a job outside its rows, or a row of another form, was judged only after the next page was sent.
        for first in ({"data": [], "next": "next-page", "extra": {"jobId": 31}}, {"data": [wire_job(31, "unknown")], "next": "next-page"}):
            with self.subTest(first=first):
                ledger = ledger_in(self)
                sends: list[str] = []

                def answer(method: str, _target: str, first: dict[str, Any] = first, sends: list[str] = sends) -> bytes:
                    sends.append(method)
                    return page(first if len(sends) == 1 else wire_listing())

                with routed(answer, every_page=True):
                    code, _, _ = command_streams(WireSendApi(), ledger, "start", "--run", RUN, "--bucket", BUCKET)
                self.assertEqual((1, ["GET"], []), (code, sends, [job for job in ledger.known() if job > 0]))

    def test_a_send_saved_before_the_gate_took_the_client_never_reaches_the_wire(self) -> None:
        # Round 22 finding 5: a name for the client's send taken before the gate watched the client still sent a cancel of a command that was not clean.
        ledger = ledger_in(self)
        own_job(ledger, 7)
        client = WireSendApi()
        send = client.send
        gate = raw_copy.JobEvidence(ledger, RUN, SECRET).watch(client)
        gate.clean = False
        sends: list[str] = []

        def answer(method: str, _target: str) -> bytes:
            sends.append(method)
            return page(wire_job(7, "cancelled"))

        with routed(answer), contextlib.suppress(AirbyteError):
            send("DELETE", "/api/public/v1/jobs/7", None, {}, 2.0)
        self.assertEqual([], sends)


class RunScopeTest(unittest.TestCase):
    """A command acts only on the jobs that its own starts recorded under its run token and secret: a job of an earlier run, of an operator or of an
    earlier build that the shared ledger holds is never acted on."""

    def test_a_start_keeps_the_run_with_its_attempt_and_its_job_also_when_its_reply_is_lost(self) -> None:
        api = StandIn()
        ledger = ledger_in(self)
        self.assertEqual(7, start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET))
        self.assertEqual([7], ledger.jobs_of(RUN, SECRET))
        lost = StandIn()
        lost.lost_reply, lost.never_arrives = True, True
        with self.assertRaises(RawCopyError):
            start(lost, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=EARLIER_RUN)
        self.assertEqual([EARLIER_RUN], [attempt.run for attempt in start_attempts(ledger)])

    def test_a_start_reply_that_names_a_job_of_the_ledger_is_not_taken_for_the_runs_own_job(self) -> None:
        api = StandIn()
        api.statuses[7] = ["running"]
        ledger = ledger_in(self)
        keep(ledger, 7, CONNECTION, EARLIER_RUN)
        with self.assertRaises(RawCopyError) as caught:
            start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        self.assertEqual(([], [RUN]), (ledger.jobs_of(RUN, SECRET), [attempt.run for attempt in open_attempts(ledger)]))
        self.assertNotIn("cancel_job 7", api.log)

    def test_a_start_reply_that_names_a_job_of_the_listing_before_the_start_is_not_taken_for_the_runs_own_job(self) -> None:
        api = StandIn()
        api.created.append((7, 0.0))
        api.statuses[7] = ["running"]
        ledger = ledger_in(self)
        with self.assertRaises(RawCopyError) as caught:
            start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET)
        self.assertEqual("start_unconfirmed", caught.exception.error_code)
        self.assertEqual([], ledger.jobs_of(RUN, SECRET))
        self.assertNotIn("cancel_job 7", api.log)

    def test_a_job_that_another_row_also_names_or_that_its_own_listing_held_before_is_not_the_runs(self) -> None:
        api = StandIn()
        api.statuses[7], api.statuses[8] = ["running"], ["running"]
        ledger = ledger_in(self)
        keep(ledger, 7, CONNECTION, EARLIER_RUN)
        keep(ledger, 7, CONNECTION, RUN)
        ledger.resolve(ledger.begin(CONNECTION, 0.0, (8,), RUN, SECRET), 8)
        self.assertEqual([], ledger.jobs_of(RUN, SECRET))
        self.assertNotIn("cancel_job 7", api.log)
        self.assertNotIn("cancel_job 8", api.log)

    def test_a_cancel_or_a_wait_of_a_job_of_another_run_is_refused_and_cancels_nothing(self) -> None:
        clock = FakeClock()
        for name in ("cancel", "wait"):
            with self.subTest(name):
                api = StandIn()
                api.statuses[7] = ["running"]
                ledger = ledger_in(self)
                keep(ledger, 7, CONNECTION, EARLIER_RUN)
                with self.assertRaises(RawCopyError) as caught:
                    if name == "cancel":
                        cancel(api, 7, ledger, run=RUN, secret=SECRET, confirm_seconds=30.0, poll_seconds=5.0, clock=clock.time, sleep=clock.sleep)
                    else:
                        wait(
                            api,
                            7,
                            ledger,
                            run=RUN,
                            secret=SECRET,
                            deadline_seconds=0.0,
                            poll_seconds=5.0,
                            cancel_confirm_seconds=30.0,
                            clock=clock.time,
                            sleep=clock.sleep,
                        )
                self.assertEqual("job_not_owned", caught.exception.error_code)
                self.assertNotIn("cancel_job 7", api.log)

    def test_control_a_cancel_and_a_wait_of_the_runs_own_job_go_on(self) -> None:
        clock = FakeClock()
        api = StandIn()
        api.statuses[7] = ["running", "running", "cancelled"]
        ledger = ledger_in(self)
        keep(ledger, 7, CONNECTION, RUN)
        self.assertEqual(
            "cancelled", cancel(api, 7, ledger, run=RUN, secret=SECRET, confirm_seconds=30.0, poll_seconds=5.0, clock=clock.time, sleep=clock.sleep)
        )

    def test_the_cancel_and_the_wait_of_the_command_ask_for_the_run(self) -> None:
        for argv in (["cancel", "--job", "7"], ["wait", "--job", "7", "--deadline-seconds", "60"], ["cancel", "--job", "7", "--run", "R"]):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual((2, USAGE), (raw_copy.main(argv), err.getvalue()))

    def test_the_command_asks_for_its_run_and_refuses_a_form_that_is_no_token(self) -> None:
        for argv in (
            ["start", "--bucket", BUCKET],
            ["cancel", "--job", "7"],
            ["cancel", "--job", "7", "--run", "RUN"],
            ["cancel", "--job", "7", "--run", ""],
            ["start", "--bucket", BUCKET, "--run", "x" * 40],
        ):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual((2, USAGE), (raw_copy.main(argv), err.getvalue()))


class LedgerTrimTest(unittest.TestCase):
    def test_trimming_keeps_every_unresolved_attempt(self) -> None:
        ledger = ledger_in(self)
        token = ledger.begin(CONNECTION, 1.0)
        for job in range(1, 60):
            keep(ledger, job, CONNECTION)
        self.assertEqual([token], [attempt.token for attempt in open_attempts(ledger)])
        self.assertEqual(list(range(40, 60)), held_jobs(ledger))

    def test_the_ledger_keeps_the_latest_jobs_only_and_survives_a_reopen(self) -> None:
        ledger = ledger_in(self)
        for job in range(1, 40):
            keep(ledger, job, CONNECTION)
        self.assertEqual(list(range(20, 40)), held_jobs(ledger))
        self.assertEqual(CONNECTION, JobLedger(ledger.directory).connection_of(39))


class EvidenceGateTest(unittest.TestCase):
    """Every reply of Airbyte passes through one gate, so no call site can drop what a reply named: a partial, 206, refused or misdirected reply proves no
    job and ends the command's clean state, and a job that a proven attempt owns is never cancelled because a later listing names it in a malformed row
    (I18)."""

    def start_with(self, api: WireApi, ledger: JobLedger, at: float = 100.0) -> str:
        clock = FakeClock()
        clock.now = at
        try:
            start(api, WANTED, ledger, BUCKET, ENDPOINTS, deployed=True, run=RUN, secret=SECRET, now=clock.time)
        except RawCopyError as error:
            return error.error_code
        return "started"

    def deletes(self, api: WireApi) -> list[str]:
        return [call for call in api.calls if call.startswith("DELETE")]

    def test_a_job_that_one_attempt_proved_and_a_later_partial_listing_names_in_a_malformed_row_is_never_cancelled(self) -> None:
        ledger = ledger_in(self)
        first = WireApi(
            [(200, [sync_row(4, "succeeded")]), (200, [sync_row(4, "succeeded"), sync_row(7)])],
            (200, sync_row(7)),
        )
        self.assertEqual("started", self.start_with(first, ledger))
        self.assertEqual([7], ledger.jobs_of(RUN, SECRET))
        second = WireApi(
            [(200, [sync_row(4, "succeeded"), sync_row(7, "succeeded")]), (200, [sync_row(4, "succeeded"), sync_row(7, "synthetic-status"), sync_row(8)])],
            (200, sync_row(8)),
        )
        self.assertEqual("start_unconfirmed", self.start_with(second, ledger, at=200.0))
        self.assertEqual(([], [7]), (self.deletes(second), ledger.jobs_of(RUN, SECRET)))

    def test_a_listing_after_the_start_answered_with_status_206_proves_no_job(self) -> None:
        ledger = ledger_in(self)
        api = WireApi(
            [(200, [sync_row(4, "succeeded")]), (206, [sync_row(4, "succeeded"), sync_row(7), sync_row(8)])],
            (200, sync_row(7)),
        )
        self.assertEqual("start_unconfirmed", self.start_with(api, ledger))
        self.assertEqual(([], []), (ledger.jobs_of(RUN, SECRET), self.deletes(api)))

    def test_an_origin_read_of_the_new_job_that_names_another_job_proves_no_job(self) -> None:
        ledger = ledger_in(self)
        other = {"jobId": 7, "status": "running", "jobType": "sync", "connectionId": CONNECTION, "startTime": "2099-01-01T00:00:00Z"}
        api = WireApi(
            [(200, [sync_row(4, "succeeded")]), (200, [sync_row(4, "succeeded"), sync_row(8)])],
            (200, sync_row(8)),
            {8: (200, other)},
        )
        self.assertEqual("start_unconfirmed", self.start_with(api, ledger))
        self.assertEqual(([], []), (ledger.jobs_of(RUN, SECRET), self.deletes(api)))

    def test_a_start_reply_without_a_readable_job_id_sends_nothing_more(self) -> None:
        # Round 21: the refused start reply ends the command's clean state at once, so no listing follows it and no job ID is kept.
        ledger = ledger_in(self)
        api = WireApi(
            [(200, [sync_row(4, "succeeded")]), (200, [sync_row(4, "succeeded"), sync_row(7)])],
            (200, {"jobID": 7, "status": "running", "jobType": "sync", "connectionId": CONNECTION, "startTime": "2099-01-01T00:00:00Z"}),
        )
        self.assertEqual("start_unconfirmed", self.start_with(api, ledger))
        self.assertEqual((1, []), (sum(1 for call in api.calls if call == "GET /jobs"), ledger.jobs_of(RUN, SECRET)))

    def test_a_status_read_of_an_own_job_that_names_another_job_cancels_nothing(self) -> None:
        ledger = ledger_in(self)
        keep(ledger, 7)
        stray = {"jobId": 7, "status": "running", "jobType": "sync", "connectionId": CONNECTION, "attempts": [{"jobId": 9}]}
        api = WireApi([(200, [])], (200, {}), {7: (200, stray)})
        clock = FakeClock()
        with self.assertRaises(RawCopyError):
            cancel(api, 7, ledger, run=RUN, secret=SECRET, confirm_seconds=30.0, clock=clock.time, sleep=clock.sleep)
        self.assertEqual([], self.deletes(api))

    def test_control_a_clean_start_proves_its_job_and_its_cancel_ends_it(self) -> None:
        ledger = ledger_in(self)
        api = WireApi(
            [(200, [sync_row(4, "succeeded")]), (200, [sync_row(4, "succeeded"), sync_row(7)])],
            (200, sync_row(7)),
        )
        self.assertEqual("started", self.start_with(api, ledger))
        api.documents[7] = (200, sync_row(7, "cancelled"))
        clock = FakeClock()
        status = cancel(api, 7, ledger, run=RUN, secret=SECRET, confirm_seconds=30.0, clock=clock.time, sleep=clock.sleep)
        self.assertEqual(("cancelled", [7]), (status, ledger.jobs_of(RUN, SECRET)))


class OutputBoundaryTest(unittest.TestCase):
    """I22: a value of a reply reaches no exception message and no exception of its chain unless it was validated first. A route of the client names the
    route's fixed words only, never an ID that a reply gave (a source or destination ID)."""

    def test_an_id_that_a_reply_gave_never_reaches_the_error_of_a_later_call(self) -> None:
        for status in (500, 302, 206):
            with self.subTest(status=status):
                api = RoutedApi(GIVEN_ID, status)
                with self.assertRaises(AirbyteError) as caught, raw_copy.tokenless(api):
                    api.raw_connection(deadline=Deadline(30))
                self.assertNotIn(GIVEN_ID, chain_text(caught.exception))
                self.assertIn("GET sources", str(caught.exception))

    def test_control_a_call_that_is_answered_reads_on(self) -> None:
        api = RoutedApi(GIVEN_ID, 200)
        with self.assertRaises(AirbyteError) as caught, raw_copy.tokenless(api):
            api.raw_connection(deadline=Deadline(30))
        self.assertNotIn(GIVEN_ID, chain_text(caught.exception))
        self.assertIn("configuration", str(caught.exception))


class GatedActionTest(unittest.TestCase):
    """Round 11 (I23 to I25): every send of an action is one gate call, the repeat after a refused token too; a reply that a call refuses or reads late, a
    token reply too, and a start or cancel reply that names another connection or job type end the command's clean state, so it acts on nothing more."""

    def test_a_cancel_refused_with_401_that_names_the_job_sends_no_second_delete(self) -> None:
        ledger = ledger_in(self)
        own_job(ledger)
        api = scripted(cancelling(lambda count: (401, {"jobId": 7}) if count == 1 else (200, wire_job(7, "cancelled"))))
        status, _ = run_command(api, ledger, "cancel", "--job", "7", "--run", RUN)
        self.assertEqual((1, 1), (status, api.deletes()))

    def test_a_cancel_reply_that_names_another_connection_is_no_cancel_and_keeps_the_job_in_doubt(self) -> None:
        ledger = ledger_in(self)
        own_job(ledger)
        api = scripted(cancelling(lambda _: (200, wire_job(7, "cancelled", connection=OTHER_CONNECTION))))
        status, printed = run_command(api, ledger, "cancel", "--job", "7", "--run", RUN)
        self.assertEqual(1, status)
        self.assertNotEqual("cancelled", printed.get("status"))

    def test_a_late_reply_is_no_answer_and_refuses_the_cancel(self) -> None:
        ledger = ledger_in(self)
        own_job(ledger)
        answer = cancelling(lambda _: (200, wire_job(7, "cancelled")))

        def late_names_another(method: str, path: str, count: int) -> tuple[int, Any]:
            return (200, wire_job(8)) if (method, count) == ("GET", 2) else answer(method, path, count)

        api = scripted(late_names_another, frozenset({("GET", "/jobs/7", 2)}))
        api.sent = answer.sends  # type: ignore[attr-defined]
        status, printed = run_command(api, ledger, "cancel", "--job", "7", "--run", RUN)
        self.assertEqual(1, status)
        self.assertNotEqual("cancelled", printed.get("status"))
        # Round 17: the late reply is no answer and no ID is read from it.

    def test_a_start_reply_of_another_job_type_or_connection_proves_nothing_and_sends_no_delete(self) -> None:
        for name, post in (("another job type", wire_job(7, kind="reset")), ("another connection", wire_job(7, connection=OTHER_CONNECTION))):
            with self.subTest(name):
                ledger = ledger_in(self)
                api = SendApi(lists=(wire_listing(wire_job(4, "succeeded")), wire_listing(wire_job(4, "succeeded"), wire_job(7))), post=post)
                self.assertNotEqual("started", attempt_start(api, ledger))
                self.assertEqual(([], False), (ledger.jobs_of(RUN, SECRET), api.deleted()))


class RunDoubtTest(unittest.TestCase):
    """Round 17: a reply that is not whole, or a refused reply whose bytes hold an ID-shaped value, ends the command's clean state: the command sends
    nothing more and refuses with its fixed reason (clean slate)."""

    def test_control_a_whole_record_of_its_form_puts_no_job_in_doubt(self) -> None:
        ledger = ledger_in(self)
        own_job(ledger, 7)
        own_job(ledger, 8)
        self.assertEqual(0, run_command(SendApi(replies=(finished(7),)), ledger, "record", "--job", "7", "--run", RUN)[0])

    def test_a_request_that_got_no_byte_back_ends_the_command(self) -> None:
        # Round 21: a request that was sent and got no byte back may have been acted on, so the command sends nothing more.
        ledger = ledger_in(self)
        own_job(ledger, 7)
        own_job(ledger, 8)
        sent: list[tuple[str, int]] = []

        def answer(method: str, target: str) -> bytes:
            job = int(target.partition("?")[0].rsplit("/", 1)[-1])
            sent.append((method, job))
            return b"" if job == 7 else other_job(job, sent)

        with routed(answer):
            self.assertEqual(1, refused_command(WireSendApi(), ledger, "cancel", "--job", "7", "--run", RUN)[0])
        self.assertEqual([("GET", 7)], sent)

    def test_a_whole_refusal_whose_bytes_hold_an_id_shaped_value_holds_every_job_of_the_run(self) -> None:
        for name, refused in (
            ("a job's number in a message of status 404", (404, {"message": "job 8 was not found"})),
            ("an ID in a body of status 500 that is not JSON", (500, b'{"jobId":7,"attempts":[{"jobId":')),
        ):
            with self.subTest(name):
                ledger = ledger_in(self)
                own_job(ledger, 7)
                own_job(ledger, 8)
                self.assertEqual(1, refused_command(SendApi(replies=(refused,)), ledger, "cancel", "--job", "7", "--run", RUN)[0])

    def test_a_reply_whose_headers_time_out_after_its_status_line_holds_every_job_of_the_run(self) -> None:
        # Round 18 Medium: a valid status line, then a header read that timed out, was no reply: the cancel ended as job_still_active and a later cancel
        # of job 8 was sent.
        ledger = ledger_in(self)
        own_job(ledger, 7)
        own_job(ledger, 8)
        sent: list[tuple[str, int]] = []

        def answer(method: str, target: str) -> bytes:
            job = int(target.partition("?")[0].rsplit("/", 1)[-1])
            sent.append((method, job))
            if job == 7 and len(sent) == 2:
                return b"HTTP/1.1 200 OK\r\nContent-Length: 99\r\n"
            return other_job(job, sent)

        with routed(answer, TimesOut):
            self.assertEqual(1, refused_command(WireSendApi(), ledger, "cancel", "--job", "7", "--run", RUN)[0])

    def test_a_record_that_is_refused_for_a_field_of_another_form_holds_every_job_of_the_run(self) -> None:
        # Round 18 Medium: a whole record of job 7 with an invalid field was refused, and a later cancel of job 8 under the same token sent DELETE.
        for name, record in (
            ("a duration that is not ISO 8601", finished(7, duration="invalid")),
            ("a count below zero", finished(7, rowsSynced=-1)),
            ("a count that is no whole number", finished(7, bytesSynced="5")),
            ("a status of no job", finished(7, status="paused")),
        ):
            with self.subTest(name):
                ledger = ledger_in(self)
                own_job(ledger, 7)
                own_job(ledger, 8)
                self.assertEqual(
                    (1, "raw_copy refused: bad_job_record\n"), refused_command(SendApi(replies=(record,)), ledger, "record", "--job", "7", "--run", RUN)
                )

    def test_a_reply_whose_interim_status_came_before_its_headers_ended_holds_every_job_of_the_run(self) -> None:
        # Round 19 Medium: a 100 Continue, a header and the end of the stream was no reply at all, and a later cancel of job 8 was sent and credited.
        ledger = ledger_in(self)
        own_job(ledger, 7)
        own_job(ledger, 8)

        def answer(method: str, target: str) -> bytes:
            job = int(target.partition("?")[0].rsplit("/", 1)[-1])
            return b"HTTP/1.1 100 Continue\r\nX-Synthetic: interim\r\n" if job == 7 else other_job(job, [])

        with routed(answer):
            self.assertEqual(1, refused_command(WireSendApi(), ledger, "cancel", "--job", "7", "--run", RUN)[0])

    def test_a_reply_about_one_job_that_is_not_whole_ends_the_command_and_sends_no_delete(self) -> None:
        # Round 16 High 2: a cut reply about job 7 was followed by a DELETE for job 8. Clean slate: the command ends at the cut reply.
        for name, raw in (
            ("a reply cut after a nested key", cut_reply(b'{"jobId":7,"attempts":[{"jobId":')),
            ("a reply cut inside a nested key", cut_reply(b'{"jobId":7,"attempts":[{"jobI')),
            ("a key split across two chunks with no last chunk", unfinished_chunks(b'{"jobId":7,"attempts":[{"jobI', b'd":8}]}')),
        ):
            with self.subTest(name):
                ledger = ledger_in(self)
                own_job(ledger, 7)
                own_job(ledger, 8)
                sent: list[tuple[str, int]] = []

                def answer(method: str, target: str, raw: bytes = raw, sent: list[tuple[str, int]] = sent) -> bytes:
                    job = int(target.partition("?")[0].rsplit("/", 1)[-1])
                    sent.append((method, job))
                    return raw if job == 7 else other_job(job, sent)

                with routed(answer):
                    first = refused_command(WireSendApi(), ledger, "cancel", "--job", "7", "--run", RUN)[0]
                self.assertEqual((1, [("GET", 7)]), (first, sent))


class GateOwnsTheSendTest(unittest.TestCase):
    """Round 20: every request of a command is sent inside the gate's request, which owns the client's send. An exception inside a request or a refusal ends
    the command's clean state, so it sends nothing more; a refused reply stores no ID."""

    def test_a_send_outside_the_gate_s_request_never_reaches_the_wire(self) -> None:
        # Round 21 (rule I29b): the gate owns the client's send. A call, a send by the client's own name or by a local name for it, made outside the gate's
        # request, reaches no wire; until round 20 a static guard matched call sites by name and missed a local name.
        ledger = ledger_in(self)
        own_job(ledger, 7)
        reached: list[str] = []

        def answer(method: str, target: str) -> bytes:
            reached.append(method)
            return framed(200, json.dumps(wire_job(7)).encode())

        api = WireSendApi()
        raw_copy.JobEvidence(ledger, RUN).watch(api)
        send = api.send
        headers = {"Accept": "application/json"}
        planted: list[Callable[[], Any]] = [
            lambda: api.send("GET", "/api/public/v1/jobs/7", None, headers, 5.0),
            lambda: send("DELETE", "/api/public/v1/jobs/7", None, headers, 5.0),
            lambda: api.job_document(7),
            lambda: api.cancel_job(7),
        ]
        with routed(answer):
            for call in planted:
                with self.subTest(call=planted.index(call)), contextlib.suppress(Exception):
                    call()
        self.assertEqual([], reached)

    def test_a_delete_reply_that_names_another_job_refuses_the_cancel_and_stores_no_id_of_it(self) -> None:
        # Round 20 (pre-existing): the DELETE reply's other job was kept in the ledger.
        ledger = ledger_in(self)
        own_job(ledger, 7)
        stray = 314159
        sent: list[tuple[str, int]] = []

        def answer(method: str, target: str) -> bytes:
            job = int(target.partition("?")[0].rsplit("/", 1)[-1])
            sent.append((method, job))
            return framed(200, json.dumps(wire_job(stray, "cancelled") if method == "DELETE" else wire_job(job, "running")).encode())

        with routed(answer):
            code, out, err = command_streams(WireSendApi(), ledger, "cancel", "--job", "7", "--run", RUN)
        self.assertEqual((1, "", 1), (code, out, sent.count(("DELETE", 7))))
        self.assertTrue(err.startswith("raw_copy refused: "), err)
        self.assertNotIn(stray, JobLedger(ledger.directory).known())
        self.assertEqual(("DELETE", 7), sent[-1])

    def test_an_exception_inside_any_request_ends_the_command_with_no_further_send(self) -> None:
        for method in ("GET", "DELETE"):
            with self.subTest(method=method):
                ledger = ledger_in(self)
                own_job(ledger, 7)
                sent: list[tuple[str, int]] = []

                def answer(asked: str, target: str, method: str = method, sent: list[tuple[str, int]] = sent) -> bytes:
                    job = int(target.partition("?")[0].rsplit("/", 1)[-1])
                    sent.append((asked, job))
                    if job == 7 and asked == method and sent.count((asked, 7)) == (2 if method == "GET" else 1):
                        raise RuntimeError("synthetic failure inside the request")
                    return other_job(job, sent)

                with routed(answer), self.assertRaises(RawCopyError) as refused, contextlib.redirect_stdout(io.StringIO()):
                    cancel(WireSendApi(), 7, ledger, run=RUN, secret=SECRET, clock=FakeClock().time, sleep=lambda _s: None)
                self.assertEqual(("run_in_doubt", (method, 7)), (refused.exception.error_code, sent[-1]))


class NotAcceptedReplyTest(unittest.TestCase):
    """Round 21: a request that was sent and whose whole reply the gate did not accept ends the command's clean state at once, so the rest of the command
    sends nothing; a reply that names another job stores no ID."""

    def test_a_start_reply_that_names_another_job_stores_no_id_and_sends_nothing_more(self) -> None:
        # Round 21 High 4: the start reply's nested job ID was kept in the ledger and two more reads were sent after the refused reply.
        ledger = ledger_in(self)
        sends: list[str] = []

        def answer(method: str, target: str) -> bytes:
            sends.append(method)
            if method == "POST":
                return framed(200, json.dumps({**wire_job(9), "extra": {"jobId": 86751}}).encode())
            if target.partition("?")[0].endswith("/jobs"):
                return framed(200, json.dumps(wire_listing(wire_job(9)) if "POST" in sends else wire_listing()).encode())
            return framed(200, json.dumps(wire_job(9)).encode())

        with routed(answer):
            code, out, err = command_streams(WireSendApi(), ledger, "start", "--run", RUN, "--bucket", BUCKET)
        known = [job for job in JobLedger(ledger.directory).known() if job > 0]
        self.assertEqual((1, "", "raw_copy refused: start_unconfirmed\n", [], ["GET", "POST"]), (code, out, err, known, sends))

    def test_a_pre_start_listing_that_names_another_job_stops_the_start(self) -> None:
        # Round 21 High 4: a listing whose reply nested another job ID was taken, the start was sent and both IDs were kept.
        ledger = ledger_in(self)
        sends: list[str] = []

        def answer(method: str, target: str) -> bytes:
            sends.append(method)
            if method == "POST":
                return framed(200, json.dumps(wire_job(9)).encode())
            return framed(200, json.dumps({**wire_listing(), "extra": {"jobId": 86751}}).encode())

        with routed(answer):
            code = command_streams(WireSendApi(), ledger, "start", "--run", RUN, "--bucket", BUCKET)[0]
        self.assertEqual((1, ["GET"], []), (code, sends, [job for job in ledger.known() if job > 0]))


if __name__ == "__main__":
    unittest.main()
