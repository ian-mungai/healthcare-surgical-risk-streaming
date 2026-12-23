"""The Airbyte client that the raw copy builds on, against a stand-in of Airbyte's public API.

The stand-in holds only what this reading of the API needs: the token call, the workspace, the paged lists and the job calls. It is the test's statement of
that reading, which is the one the raw connection's module makes of the same API, and the real API is proven on the host: a case here shows that the code does
what it means to do, not that Airbyte answers as the stand-in does.

A list is paged by the client's own offset, every answer that is read is held to its documented shape, a status outside the closed set is refused, a failed or
late call becomes one error that holds no body, and the credentials go to one private address only, with no redirect followed.
"""

from __future__ import annotations

import contextlib
import functools
import gc
import http.client
import io
import json
import pathlib
import re
import socket
import sys
import threading
import time
import traceback
import unittest
import warnings
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, urlsplit

from scripts import results
from scripts.deadline import Deadline
from scripts.ingestion import airbyte_api
from scripts.ingestion.airbyte_api import ACTIVE_STATUSES, JOB_STATUSES, TERMINAL_STATUSES, AirbyteError, HttpAirbyteApi, check_api_origin, main
from scripts.stack import wire

CLIENT_VALUE = "client_value"
PREFIX = "/api/public/v1"
ORIGIN = "http://10.42.0.1:8001"
MARKER = "marker_6f1c2e_never_in_a_message"
ENDLESS_LIMIT = 5000
WORKSPACE = "00000000-0000-0000-0000-00000000a001"
CONNECTION_1 = "00000000-0000-0000-0000-00000000c001"
CONNECTION_2 = "00000000-0000-0000-0000-00000000c002"
DEFINITION = "00000000-0000-0000-0000-00000000d001"
STARTED = "2026-12-10T00:00:00Z"


def object_id(kind: str, number: int) -> str:
    """The UUID of the stand-in's object ``number`` of a kind (``connections``, ``sources`` or ``destinations``)."""
    return f"00000000-0000-0000-0000-{('connections', 'sources', 'destinations').index(kind) + 1:04d}{number:08d}"


def whole_object(kind: str, number: int) -> dict[str, Any]:
    """An object of the kind as Airbyte's public API answers it whole (ConnectionResponse, SourceResponse, DestinationResponse)."""
    name = f"{kind[:-1]} {number}"
    if kind == "connections":
        return {
            "connectionId": object_id(kind, number),
            "name": name,
            "sourceId": object_id("sources", number),
            "destinationId": object_id("destinations", number),
            "workspaceId": WORKSPACE,
            "status": "active",
            "schedule": {"scheduleType": "manual"},
            "configurations": {"streams": []},
            "createdAt": 1,
            "tags": [],
        }
    actor = kind[:-1]
    return {
        f"{actor}Id": object_id(kind, number),
        "name": name,
        f"{actor}Type": "s3",
        "definitionId": DEFINITION,
        "workspaceId": WORKSPACE,
        "configuration": {},
        "createdAt": 1,
    }


def workspace_row(identifier: str = WORKSPACE) -> dict[str, Any]:
    return {"workspaceId": identifier, "name": "w", "dataResidency": "auto", "notifications": {}}


def job_row(number: int, connection: str, status: str, job_type: str = "sync") -> dict[str, Any]:
    """A job as Airbyte's public API answers it whole (JobResponse)."""
    return {"jobId": number, "status": status, "jobType": job_type, "startTime": STARTED, "connectionId": connection}


class StandIn:
    """Airbyte's public API in memory. ``log`` lists each call as its method and path; ``bodies`` keeps each request body."""

    def __init__(self) -> None:
        self.log: list[str] = []
        self.bodies: list[tuple[str, dict[str, Any]]] = []
        self.lists: dict[str, list[dict[str, Any]]] = {
            kind: [whole_object(kind, number) for number in (1, 2, 3)] for kind in ("connections", "sources", "destinations")
        }
        self.jobs: dict[int, dict[str, Any]] = {}
        self.tokens = 0
        self.expire_next_token = False
        self.failures: dict[str, tuple[int, bytes] | type[Exception]] = {}
        self.workspaces = [workspace_row()]
        self.replies: dict[tuple[str, int], Any] = {}
        self.endless: set[str] = set()
        self.link = f"{ORIGIN}{PREFIX}/more"
        self.requested: list[tuple[str, int, list[str]]] = []
        self.budgets: list[float] = []
        self.mutations: dict[str, Any] = {}

    def send(self, method: str, target: str, payload: bytes | None, headers: dict[str, str]) -> tuple[int, bytes]:
        parts = urlsplit(target)
        path = parts.path.removeprefix(PREFIX)
        query = parse_qs(parts.query)
        body = json.loads(payload) if payload else {}
        label = f"{method} {path.strip('/')}"
        self.log.append(label)
        self.bodies.append((label, body))
        failure = self.failures.get(label)
        if isinstance(failure, tuple):
            return failure
        if failure is not None:
            raise failure()
        if label == "POST applications/token":
            self.tokens += 1
            token = {"access_token": f"token{self.tokens}", "token_type": "Bearer", "expires_in": 600}
            if label in self.mutations:
                self.mutations[label](token)
            return 200, json.dumps(token).encode()
        if headers.get("Authorization") != f"Bearer token{self.tokens}" or self.expire_next_token:
            self.expire_next_token = False
            return 401, b'{"message":"expired"}'
        answer = self.route(method, path.strip("/").split("/"), query, body)
        if label in self.mutations and answer is not None:
            self.mutations[label](answer)
        return (200, json.dumps(answer).encode()) if answer is not None else (404, b"{}")

    def route(self, method: str, parts: list[str], query: dict[str, list[str]], body: dict[str, Any]) -> Any:
        if parts == ["workspaces"] and method == "GET":
            entries = [dict(entry) for entry in self.workspaces] if not int(query.get("offset", ["0"])[0]) else []
            return {"data": entries, "next": self.link if entries else ""}
        if parts[0] in self.lists and method == "GET" and len(parts) == 1:
            return self.page(parts[0], query)
        if parts[0] == "jobs":
            return self.job(method, parts[1:], query, body)
        return None

    def page(self, kind: str, query: dict[str, list[str]]) -> Any:
        data = [dict(entry) for entry in self.lists[kind]]
        offset = int(query.get("offset", ["0"])[0])
        self.requested.append((kind, offset, query.get("workspaceIds", [])))
        if (kind, offset) in self.replies:
            reply = self.replies[(kind, offset)]
            return reply(data) if callable(reply) else reply
        limit = int(query.get("limit", ["100"])[0])
        if kind in self.endless:
            return {"data": data[:1], "next": self.link} if offset < ENDLESS_LIMIT else {"data": [], "next": ""}
        # Airbyte gives a next on every page that holds objects and an empty next only on the empty page that ends the list (PaginationMapper.getNextOffset).
        page = data[offset : offset + limit]
        return {"data": page, "next": self.link if page else ""}

    def job(self, method: str, rest: list[str], query: dict[str, list[str]], body: dict[str, Any]) -> Any:
        if method == "POST":
            number = len(self.jobs) + 1
            self.jobs[number] = job_row(number, body["connectionId"], "running", body["jobType"])
            return dict(self.jobs[number])
        if method == "GET" and not rest:
            jobs = [dict(job) for job in self.jobs.values() if job["connectionId"] == query["connectionId"][0]] if not int(query["offset"][0]) else []
            return {"data": jobs, "next": self.link if jobs else ""}
        if method == "GET":
            return dict(self.jobs[int(rest[0])])
        self.jobs[int(rest[0])]["status"] = "cancelled"
        return dict(self.jobs[int(rest[0])])


class Api(HttpAirbyteApi):
    def __init__(self, stand_in: StandIn) -> None:
        super().__init__(ORIGIN, "client", CLIENT_VALUE)
        self.stand_in = stand_in

    def send(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        self.stand_in.budgets.append(budget)
        return self.stand_in.send(method, target, payload, headers)


def prepared() -> tuple[Api, StandIn]:
    stand_in = StandIn()
    return Api(stand_in), stand_in


def destinations(api: Api) -> list[dict[str, Any]]:
    return api.listing(f"/destinations?workspaceIds={api.workspace_id()}")


def whole_stream(raw: bytes) -> io.BufferedReader:
    """The bytes as a socket's own file: a buffered reader over its raw stream, which the client's reader detaches (``scripts.exact_framing``)."""
    return io.BufferedReader(io.BytesIO(raw))


class CutReply(wire.WireRefused):
    """A reply that came cut, as the client's wire raises it."""

    def __init__(self) -> None:
        super().__init__("short", 200)


class TokenTest(unittest.TestCase):
    def test_one_token_serves_every_call_and_the_first_call_is_the_token_call(self) -> None:
        api, stand_in = prepared()
        destinations(api)
        api.start_sync(CONNECTION_1)
        self.assertEqual("POST applications/token", stand_in.log[0])
        self.assertEqual(1, stand_in.tokens)

    def test_an_expired_token_is_renewed_once_and_the_call_is_repeated_once(self) -> None:
        api, stand_in = prepared()
        api.running_jobs(CONNECTION_1)
        stand_in.expire_next_token = True
        stand_in.log.clear()
        api.running_jobs(CONNECTION_1)
        self.assertEqual(["GET jobs", "POST applications/token", "GET jobs"], stand_in.log)

    def test_a_write_answered_401_is_sent_again_only_after_a_clean_refused_token_and_otherwise_ends_unconfirmed(self) -> None:
        """A start or a cancel whose 401 is not a clean refused token (``RefusedToken``) may have taken effect, as may one whose reply came cut: the client
        renews no token for it and sends it once only. A whole, in-time 401 that is strict JSON of an object and names no job is a refused token, so the
        write is sent once more with a new token, and never a third time."""
        cases: tuple[tuple[str, Callable[[Api], object], Any], ...] = (
            ("POST jobs", lambda api: api.start_sync(CONNECTION_1), (401, b'{"message":"expired","message":"other"}')),
            ("POST jobs", lambda api: api.start_sync(CONNECTION_1), (401, b'{"message":"expired","jobId":7}')),
            ("DELETE jobs/1", lambda api: api.cancel_job(1), (401, b'{"message":"expired","jobId":1}')),
            ("POST jobs", lambda api: api.start_sync(CONNECTION_1), CutReply),
        )
        for label, call, reply in cases:
            with self.subTest(label=label, reply=str(reply)):
                api, stand_in = prepared()
                api.running_jobs(CONNECTION_1)
                stand_in.failures[label] = reply
                stand_in.log.clear()
                with self.assertRaises(AirbyteError):
                    call(api)
                self.assertEqual([label], stand_in.log, "one request, and no token renewal")
        for label, call in (("POST jobs", lambda api: api.start_sync(CONNECTION_1)), ("DELETE jobs/1", lambda api: api.cancel_job(1))):
            with self.subTest(label=label, reply="a clean refused token twice"):
                api, stand_in = prepared()
                api.running_jobs(CONNECTION_1)
                stand_in.failures[label] = (401, b'{"message":"expired"}')
                stand_in.log.clear()
                with self.assertRaises(AirbyteError):
                    call(api)
                self.assertEqual([label, "POST applications/token", label], stand_in.log, "one renewal and one repeat")

    def test_a_token_that_is_refused_twice_stops_with_an_error(self) -> None:
        api, stand_in = prepared()
        api.running_jobs(CONNECTION_1)
        stand_in.failures["GET jobs"] = (401, b"{}")
        with self.assertRaises(AirbyteError):
            api.running_jobs(CONNECTION_1)

    def test_a_reply_of_status_401_that_is_not_whole_is_not_repeated_and_a_start_stays_in_doubt(self) -> None:
        # Only a whole reply of status 401 is a refused token: a reply that is not whole may hide a start that was made, so no second start is sent.
        for reason in ("headers", "two_lengths", "length_and_chunked", "close_delimited", "short", "chunk_framing", "over_cap", "not_utf8"):
            calls: tuple[tuple[str, Callable[[Api], object]], ...] = (
                ("POST jobs", lambda api: api.start_sync(CONNECTION_1)),
                ("GET jobs", lambda api: api.running_jobs(CONNECTION_1)),
            )
            for label, call in calls:

                class NotWhole(wire.WireRefused):
                    def __init__(self, _reason: str = reason) -> None:
                        super().__init__(_reason, 401)

                with self.subTest(reason=reason, call=label):
                    api, stand_in = prepared()
                    named: list[tuple[set[int], bool]] = []
                    api.observer = lambda found, refused, _named=named: _named.append((set(found), refused))
                    api.workspace_id()
                    stand_in.log.clear()
                    named.clear()
                    stand_in.failures[label] = NotWhole
                    with self.assertRaises(airbyte_api.ReplyRefused):
                        call(api)
                    self.assertEqual([label], stand_in.log)
                    # Round 17: such a reply may have named any job, so it names the run-wide marker alone and no ID of its bytes.
                    self.assertEqual([({airbyte_api.UNSURE_JOB}, True)], named)
        # Control: a whole reply of status 401 to a start renews the token and repeats the start once.
        api, stand_in = prepared()
        api.workspace_id()
        stand_in.expire_next_token = True
        stand_in.log.clear()
        api.start_sync(CONNECTION_1)
        self.assertEqual(["POST jobs", "POST applications/token", "POST jobs"], stand_in.log)

    def test_a_reply_of_status_401_whose_body_is_no_strict_json_object_is_not_repeated_and_a_start_stays_in_doubt(self) -> None:
        # Round 15: a refused token is a reply of status 401 whose body is strict JSON of an object. Any other body may hide a start that was made, so no
        # second start is sent.
        bodies = (b"<html>401</html>", b"", b'["expired"]', b"null", b'{"m": 1, "m": 2}', b'{"m": NaN}', b'{"m": Infinity}', b'{"m": 1e500}', b"\xff")
        for body in bodies:
            calls: tuple[tuple[str, Callable[[Api], object]], ...] = (
                ("POST jobs", lambda api: api.start_sync(CONNECTION_1)),
                ("GET jobs", lambda api: api.running_jobs(CONNECTION_1)),
            )
            for label, call in calls:
                with self.subTest(body=body, call=label):
                    api, stand_in = prepared()
                    named: list[tuple[set[int], bool]] = []
                    api.observer = lambda found, refused, _named=named: _named.append((set(found), refused))
                    api.workspace_id()
                    stand_in.log.clear()
                    named.clear()
                    stand_in.failures[label] = (401, body)
                    with self.assertRaises(airbyte_api.ReplyRefused) as caught:
                        call(api)
                    self.assertIs(airbyte_api.ReplyRefused, type(caught.exception))
                    self.assertEqual([label], stand_in.log)
                    # Round 17: such a reply may have named any job, so it names the run-wide marker alone and no ID of its bytes.
                    self.assertEqual([({airbyte_api.UNSURE_JOB}, True)], named)
        # Control: a reply of status 401 whose body is strict JSON of an object renews the token and repeats the start once.
        api, stand_in = prepared()
        api.workspace_id()
        stand_in.expire_next_token = True
        stand_in.log.clear()
        api.start_sync(CONNECTION_1)
        self.assertEqual(["POST jobs", "POST applications/token", "POST jobs"], stand_in.log)


PLANTED = "tokenvalue_5b7e91"
MALFORMED_TOKENS = {
    "a trailing line feed": f"{PLANTED}\n",
    "a trailing carriage return and line feed": f"{PLANTED}\r\n",
    "a space inside": f"{PLANTED} more",
    "a leading space": f" {PLANTED}",
    "a NUL byte": f"{PLANTED}\x00",
    "a tab": f"{PLANTED}\t",
    "a letter outside ASCII": f"{PLANTED}\u00e9",
    "an equals sign before other characters": f"{PLANTED}=x",
    "an opening bracket": f"{PLANTED}[",
    "a second line": f"{PLANTED}\nInjected: yes",
}
VALID_TOKENS = ("abc", "A-b.c_d~e+f/g", "abc=", "abc==", PLANTED, "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln")


def whole_text(error: BaseException) -> str:
    """The message, the traceback with its causes and contexts, and the arguments of the error."""
    return "".join(traceback.format_exception(error)) + repr(error.args)


def raised_text(call: Callable[[], object]) -> tuple[AirbyteError, str]:
    """The error that the call raises and its whole text, formatted inside the handler: ``assertRaises`` clears the traceback before the test can read it."""
    try:
        call()
    except AirbyteError as error:
        return error, whole_text(error)
    raise AssertionError("the call raised no AirbyteError")


class TokenFormTest(unittest.TestCase):
    """A token that is not of the bearer form (RFC 6750 b64token, as the Ansible client reads it) is refused before it is cached or put in a header."""

    def refused(self, token: str) -> tuple[Api, StandIn, AirbyteError, str]:
        api, stand_in = prepared()
        stand_in.mutations["POST applications/token"] = lambda answer: answer.update({"access_token": token})
        error, text = raised_text(lambda: api.running_jobs(CONNECTION_1))
        return api, stand_in, error, text

    def assert_text_is_clean(self, text: str) -> None:
        self.assertIn("renew_token", text, "the text holds the traceback, which names the function that refused the token")
        self.assertNotIn(PLANTED, text)

    def test_a_malformed_token_is_refused_with_a_fixed_message_that_holds_no_part_of_it(self) -> None:
        messages = set()
        for what, token in MALFORMED_TOKENS.items():
            with self.subTest(what):
                _, _, error, text = self.refused(token)
                self.assert_text_is_clean(text)
                self.assertIn("POST applications/token", str(error))
                messages.add(str(error))
        self.assertEqual(1, len(messages), "the message is one fixed text, whatever the token held")

    def test_a_malformed_token_is_not_cached_and_no_call_follows_the_token_call(self) -> None:
        self.assertGreaterEqual(len(MALFORMED_TOKENS), 10)
        for what, token in MALFORMED_TOKENS.items():
            with self.subTest(what):
                api, stand_in, _, _ = self.refused(token)
                self.assertIsNone(api.token)
                self.assertEqual(["POST applications/token"], stand_in.log)

    def test_a_malformed_token_that_comes_with_a_renewal_is_refused_the_same_way(self) -> None:
        api, stand_in = prepared()
        api.running_jobs(CONNECTION_1)
        stand_in.expire_next_token = True
        stand_in.mutations["POST applications/token"] = lambda answer: answer.update({"access_token": f"{PLANTED}\n"})
        _, text = raised_text(lambda: api.running_jobs(CONNECTION_1))
        self.assert_text_is_clean(text)
        self.assertEqual(["GET jobs", "GET jobs", "POST applications/token"], stand_in.log[-3:])

    def test_control_each_character_that_the_form_allows_is_accepted(self) -> None:
        self.assertGreaterEqual(len(VALID_TOKENS), 6)
        for token in VALID_TOKENS:
            with self.subTest(token):
                api, stand_in = prepared()
                stand_in.mutations["POST applications/token"] = lambda answer, token=token: answer.update({"access_token": token})
                api.renew_token(Deadline(1.0))
                self.assertEqual(token, api.token)

    def test_control_the_text_check_sees_a_token_in_a_message_in_a_cause_and_in_arguments(self) -> None:
        in_message = AirbyteError(f"bad {PLANTED}")
        in_cause = AirbyteError("fixed")
        in_cause.__cause__ = ValueError(PLANTED)
        in_arguments = AirbyteError("fixed", PLANTED)
        for error in (in_message, in_cause, in_arguments):
            self.assertIn(PLANTED, whole_text(error))
        self.assertNotIn(PLANTED, whole_text(AirbyteError("fixed")))

    def test_the_client_declares_the_token_in_the_shared_bearer_form(self) -> None:
        root = pathlib.Path(__file__).resolve().parents[2]
        shared = (root / "ansible/roles/secret_files/module_utils/airbyte_replies.py").read_text(encoding="utf-8")
        found = re.search(r'^BEARER_PATTERN = r"(.*)"$', shared, re.MULTILINE)
        self.assertIsNotNone(found, "the shared BEARER_PATTERN line was not found")
        self.assertEqual(found.group(1) if found else None, airbyte_api.REPLIES["airbyte.token"].required["access_token"].pattern)

    def test_the_whole_client_over_http_refuses_a_token_with_a_line_break_before_it_goes_into_a_header(self) -> None:
        seen: list[str | None] = []

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:  # noqa: N802
                self.rfile.read(int(self.headers.get("Content-Length", "0")))
                # The whole token answer but for the token's form (round 2, R5): a missing field would refuse it whatever the form check does.
                body = json.dumps({"access_token": f"{PLANTED}\n", "token_type": "Bearer", "expires_in": 600}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:  # noqa: N802
                seen.append(self.headers.get("Authorization"))
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            def log_message(self, *args: Any) -> None:
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            api = HttpAirbyteApi(ORIGIN, "client", CLIENT_VALUE)
            api.host, api.port = "127.0.0.1", server.server_address[1]
            _, text = raised_text(lambda: api.call("GET", "/workspaces", deadline=Deadline(5.0)))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
        self.assert_text_is_clean(text)
        self.assertEqual([], seen)
        self.assertIsNone(api.token)


class SyncTest(unittest.TestCase):
    def test_a_sync_is_started_polled_and_cancelled_by_its_job_ID(self) -> None:
        api, stand_in = prepared()
        self.assertEqual([], api.running_jobs(CONNECTION_2))
        job, _ = api.start_sync(CONNECTION_2)
        self.assertEqual("running", api.job_status(job))
        self.assertEqual([job], api.running_jobs(CONNECTION_2))
        self.assertEqual({"connectionId": CONNECTION_2, "jobType": "sync"}, [body for label, body in stand_in.bodies if label == "POST jobs"][0])
        api.cancel_job(job)
        self.assertEqual("cancelled", api.job_status(job))
        self.assertEqual([], api.running_jobs(CONNECTION_2))

    def test_only_jobs_of_the_connection_count_as_running(self) -> None:
        api, _ = prepared()
        api.start_sync(CONNECTION_2)
        self.assertEqual([], api.running_jobs(CONNECTION_1))


class StartTest(unittest.TestCase):
    """The job ID is all that the start of a sync needs from its answer, because the ID is what lets the caller record the job and cancel it."""

    def test_a_started_job_whose_answer_has_no_readable_status_is_refused_as_unconfirmed_and_the_job_stays_readable(self) -> None:
        """Lead rule C11: the answer of a start is the whole job or nothing, so a status that is missing or outside the set refuses it with the message that
        the job may have started; the caller reconciles the start by reading the jobs, where the job that started is found."""
        for name, status in (("null", None), ("missing", ...), ("an object", {MARKER: MARKER}), ("a text outside the set", MARKER)):
            with self.subTest(name):
                api, stand_in = prepared()

                def corrupt(answer: dict[str, Any], status: Any = status) -> None:
                    if status is ...:
                        answer.pop("status")
                    else:
                        answer["status"] = status

                stand_in.mutations["POST jobs"] = corrupt
                error, text = raised_text(functools.partial(api.start_sync, CONNECTION_2))
                self.assertIn("cannot cancel", str(error))
                self.assertNotIn(MARKER, text)
                stand_in.mutations.clear()
                self.assertEqual([1], api.running_jobs(CONNECTION_2))

    def test_a_reply_with_no_job_ID_is_refused_with_a_message_that_says_nothing_can_be_cancelled_and_holds_no_answer(self) -> None:
        for name, corrupt in (
            ("missing", lambda answer: answer.pop("jobId")),
            ("null", lambda answer: answer.__setitem__("jobId", None)),
            ("a text", lambda answer: answer.__setitem__("jobId", MARKER)),
            ("a boolean", lambda answer: answer.__setitem__("jobId", True)),
        ):
            with self.subTest(name):
                api, stand_in = prepared()
                stand_in.mutations["POST jobs"] = corrupt
                with self.assertRaises(AirbyteError) as raised:
                    api.start_sync(CONNECTION_2)
                self.assertIn("cannot cancel", str(raised.exception))
                self.assertIn("jobId", str(raised.exception))
                self.assertNotIn(MARKER, str(raised.exception))


class PagingTest(unittest.TestCase):
    """A list is paged by the client's own offset: it starts at 0, adds the page size after each page, keeps its route and filters and ends at the first
    empty page, whose ``next`` is empty text: Airbyte gives a ``next`` on every page that holds objects (PaginationMapper.getNextOffset). No ``next`` link
    is parsed: only whether it is empty matters."""

    def offsets(self, stand_in: StandIn) -> list[int]:
        return [offset for kind, offset, _ in stand_in.requested if kind == "destinations"]

    def behind_a_first_page(self, following: Any) -> tuple[Api, StandIn]:
        """The first destination page holds one destination and says ``following``; the others are on the page at offset 100, and the empty page at offset
        200 ends the list."""
        api, stand_in = prepared()
        stand_in.replies[("destinations", 0)] = lambda data: {"data": data[:1], "next": following}
        stand_in.replies[("destinations", 100)] = lambda data: {"data": data[1:], "next": stand_in.link}
        return api, stand_in

    def test_a_page_with_a_next_moves_to_the_next_page_and_the_objects_behind_it_are_found(self) -> None:
        api, stand_in = self.behind_a_first_page(f"{ORIGIN}{PREFIX}/destinations?workspaceIds={WORKSPACE}&limit=100&offset=100")
        self.assertEqual(stand_in.lists["destinations"], destinations(api))
        self.assertEqual([0, 100, 200], self.offsets(stand_in))

    def test_each_request_keeps_the_route_and_the_filters_whatever_the_next_says(self) -> None:
        api, stand_in = self.behind_a_first_page("http://8.8.8.8:80/other/route?workspaceIds=other&limit=1&offset=100")
        destinations(api)
        self.assertEqual([("destinations", offset, [WORKSPACE]) for offset in (0, 100, 200)], stand_in.requested)

    def test_a_next_of_any_form_is_never_parsed_the_next_page_is_the_one_after_the_page_size(self) -> None:
        for name, following in (
            ("a text", MARKER),
            ("no offset", f"{ORIGIN}{PREFIX}/destinations?workspaceIds={WORKSPACE}&limit=100"),
            ("a text offset", f"{ORIGIN}{PREFIX}/destinations?offset={MARKER}"),
            ("a blank first offset before a second", f"{ORIGIN}{PREFIX}/destinations?offset=&offset=200"),
            ("an offset split by a line break", f"{ORIGIN}{PREFIX}/destinations?offset=2\n00"),
            ("an offset split by an encoded line break", f"{ORIGIN}{PREFIX}/destinations?offset=1%0A00"),
            ("two offsets", f"{ORIGIN}{PREFIX}/destinations?offset=100&offset=200"),
            ("an offset that is the one just read", f"{ORIGIN}{PREFIX}/destinations?offset=0"),
            ("an offset that goes back", f"{ORIGIN}{PREFIX}/destinations?offset=-100"),
            ("an offset far ahead", f"{ORIGIN}{PREFIX}/destinations?offset=900"),
            ("an offset that is too long", f"{ORIGIN}{PREFIX}/destinations?offset=99999999999"),
            ("an address that cannot be read", "http://[::1"),
        ):
            with self.subTest(name):
                api, stand_in = self.behind_a_first_page(following)
                self.assertEqual(stand_in.lists["destinations"], destinations(api))
                self.assertEqual([0, 100, 200], self.offsets(stand_in))

    def test_a_list_that_has_a_next_for_ever_is_refused_at_the_page_cap_and_each_offset_is_one_page_size_further(self) -> None:
        api, stand_in = prepared()
        stand_in.endless = {"destinations"}
        with mock.patch.object(airbyte_api, "MAX_PAGES", 5), self.assertRaises(AirbyteError) as raised:
            destinations(api)
        self.assertIn("more pages than 5", str(raised.exception))
        self.assertEqual([0, 100, 200, 300, 400], self.offsets(stand_in))

    def test_a_list_in_pages_of_one_is_read_to_its_end_by_the_clients_own_offsets_and_stops_at_the_empty_page(self) -> None:
        api, stand_in = prepared()
        with mock.patch.object(airbyte_api, "PAGE_SIZE", 1):
            self.assertEqual(stand_in.lists["destinations"], destinations(api))
        self.assertEqual([0, 1, 2, 3], self.offsets(stand_in))

    def test_an_empty_page_with_an_empty_next_ends_the_list(self) -> None:
        api, stand_in = prepared()
        stand_in.lists["destinations"] = []
        self.assertEqual([], destinations(api))
        self.assertEqual([0], self.offsets(stand_in))

    def test_a_page_with_objects_and_an_empty_next_is_not_whole_and_stops_the_list(self) -> None:
        """Airbyte clears next only on an empty page, so a page with objects and an empty next is cut: the objects of the later pages would be unseen."""
        api, stand_in = prepared()
        stand_in.replies[("destinations", 0)] = lambda data: {"data": data[:1], "next": ""}
        with self.assertRaises(AirbyteError) as raised:
            destinations(api)
        self.assertIn("not of the documented form", str(raised.exception))
        self.assertEqual([0], self.offsets(stand_in))

    def test_an_empty_page_with_a_next_is_not_whole_and_stops_the_list(self) -> None:
        api, stand_in = prepared()
        stand_in.replies[("destinations", 0)] = {"data": [], "next": stand_in.link}
        with self.assertRaises(AirbyteError):
            destinations(api)
        self.assertEqual([0], self.offsets(stand_in))

    def test_running_jobs_on_a_page_of_jobs_with_an_empty_next_stops_and_reports_no_count(self) -> None:
        api, stand_in = prepared()
        stand_in.jobs[1] = job_row(1, CONNECTION_1, "succeeded")
        stand_in.failures["GET jobs"] = (200, json.dumps({"data": [stand_in.jobs[1]], "next": ""}).encode())
        with self.assertRaises(AirbyteError):
            api.running_jobs(CONNECTION_1)

    def test_a_page_with_no_next_a_null_next_or_a_next_that_is_not_text_is_not_whole_and_stops_the_list(self) -> None:
        """Airbyte gives next on every page of these lists, so a page without it is not whole; the client lists no definitions, the one unpaged list."""
        for name, extra in (("no next", {}), ("a null next", {"next": None}), ("a number", {"next": 7}), ("a list", {"next": ["more"]})):
            with self.subTest(name):
                api, stand_in = prepared()
                stand_in.replies[("destinations", 0)] = lambda data, extra=extra: {"data": data, **extra}
                with self.assertRaises(AirbyteError) as raised:
                    destinations(api)
                self.assertIn("not of the documented form", str(raised.exception))
                self.assertEqual([0], self.offsets(stand_in))

    def test_a_job_with_its_status_twice_is_refused_in_a_list_and_in_a_read_of_its_id(self) -> None:
        """A reply that holds a key twice says two things; a reader that keeps the last one would decide on half of it."""
        row = b'{"jobId":1,"status":"running","connectionId":"' + CONNECTION_1.encode() + b'","jobType":"sync","startTime":"t","status":"succeeded"}'
        calls: tuple[tuple[str, Callable[[Api], object], bytes], ...] = (
            ("GET jobs", lambda api: api.running_jobs(CONNECTION_1), b'{"data":[' + row + b'],"next":""}'),
            ("GET jobs/1", lambda api: api.job_status(1), row),
        )
        for label, call, body in calls:
            with self.subTest(label):
                api, stand_in = prepared()
                stand_in.failures[label] = (200, body)
                with self.assertRaises(AirbyteError) as raised:
                    call(api)
                self.assertIn("not strict JSON", str(raised.exception))


def first_entry(change: Callable[[Any], Any], answer: Any) -> None:
    """``change`` made to the first entry of a page; the empty page that ends a list has none."""
    if answer["data"]:
        change(answer["data"][0])


class ClosedReplyTest(unittest.TestCase):
    """Lead rule C11: every answer that the client reads is taken only when the whole of it fits the one declaration of its kind (the shared Airbyte
    declarations, through the shared strict validator): an error beside it, an unknown field or a field of another type refuses the call, and the message
    holds none of the answer."""

    def refused(self, label: str, change: Callable[[Any], Any], call: Callable[[Api], object], setup: Callable[[Api], object] | None = None) -> str:
        api, stand_in = prepared()
        if setup is not None:
            setup(api)
        stand_in.mutations[label] = change
        error, text = raised_text(lambda: call(api))
        self.assertNotIn(MARKER, text)
        return str(error)

    def test_an_empty_page_beside_an_error_is_no_end_of_the_list(self) -> None:
        """The brief's case: a page that says it is empty and the last one, beside an error, would make every object of the list count as absent."""
        api, stand_in = prepared()
        stand_in.replies[("destinations", 0)] = {"data": [], "next": "", "error": {"message": MARKER}}
        error, text = raised_text(lambda: destinations(api))
        self.assertNotIn(MARKER, text)
        self.assertIn("GET destinations", str(error))

    def test_a_page_with_an_error_an_unknown_field_or_an_item_that_is_not_whole_is_refused(self) -> None:
        for label, change in (
            ("errors beside a page", lambda answer: answer.update({"errors": [MARKER]})),
            ("an error beside a page", lambda answer: answer.update({"error": MARKER})),
            ("an unknown field beside a page", lambda answer: answer.update({"synthetic": MARKER})),
            ("an error in an item", lambda answer: answer["data"] and answer["data"][0].update({"error": MARKER})),
            ("an unknown field in an item", lambda answer: answer["data"] and answer["data"][0].update({"synthetic": 1})),
            ("an item without a field that its schema requires", lambda answer: answer["data"] and answer["data"][0].pop("createdAt")),
            ("a field of another type in an item", lambda answer: answer["data"] and answer["data"][0].update({"name": 5})),
            ("a previous of another type", lambda answer: answer.update({"previous": 5})),
        ):
            with self.subTest(label):
                message = self.refused("GET destinations", change, destinations)
                self.assertIn("GET destinations", message)

    def test_a_job_answer_with_an_error_an_unknown_field_or_a_field_of_another_type_is_refused(self) -> None:
        def start(api: Api) -> None:
            api.start_sync(CONNECTION_1)

        for label, change in (
            ("errors beside the job", lambda answer: answer.update({"errors": [MARKER]})),
            ("an unknown field", lambda answer: answer.update({"synthetic": 1})),
            ("no start time", lambda answer: answer.pop("startTime")),
            ("a job type outside the API's", lambda answer: answer.update({"jobType": MARKER})),
        ):
            with self.subTest(read=label):
                self.refused("GET jobs/1", change, lambda api: api.job_status(1), start)
            with self.subTest(listed=label):
                self.refused("GET jobs", functools.partial(first_entry, change), lambda api: api.running_jobs(CONNECTION_1), start)
            with self.subTest(cancelled=label):
                self.refused("DELETE jobs/1", change, lambda api: api.cancel_job(1), start)
            with self.subTest(started=label):
                message = self.refused("POST jobs", change, start)
                self.assertIn("cannot cancel", message)

    def test_a_token_answer_with_an_error_or_an_unknown_field_beside_the_token_is_refused_and_not_kept(self) -> None:
        for label, change in (
            ("errors beside the token", lambda answer: answer.update({"errors": [MARKER]})),
            ("an unknown field", lambda answer: answer.update({"synthetic": MARKER})),
            ("no token type", lambda answer: answer.pop("token_type")),
            ("an expiry of another type", lambda answer: answer.update({"expires_in": "600"})),
        ):
            with self.subTest(label):
                api, stand_in = prepared()
                stand_in.mutations["POST applications/token"] = change
                error, text = raised_text(functools.partial(api.running_jobs, CONNECTION_1))
                self.assertNotIn(MARKER, text)
                self.assertIn("POST applications/token", str(error))
                self.assertIsNone(api.token)
                self.assertEqual(["POST applications/token"], stand_in.log)

    def test_a_workspace_list_with_an_error_or_a_workspace_that_is_not_whole_is_refused(self) -> None:
        for label, change in (
            ("errors beside the list", lambda answer: answer.update({"errors": [MARKER]})),
            ("a workspace without its name", lambda answer: answer["data"] and answer["data"][0].pop("name")),
        ):
            with self.subTest(label):
                self.assertIn("GET workspaces", self.refused("GET workspaces", change, lambda api: api.workspace_id()))

    def test_a_204_framed_with_a_body_is_refused_at_the_http_boundary(self) -> None:
        """Round 2 (R3): a 204 carries no body; the HTTP library reads the chunks of a chunked 204, so a job could be taken from one. The real library reads
        each reply from a socket that sends nothing."""
        body = json.dumps(job_row(7, CONNECTION_1, "running")).encode()
        for label, head, tail in (
            ("chunks", b"Transfer-Encoding: chunked\r\n", f"{len(body):x}\r\n".encode() + body + b"\r\n0\r\n\r\n"),
            ("a length", f"Content-Length: {len(body)}\r\n".encode(), body),
        ):
            sock = mock.Mock()
            sock.makefile.return_value = whole_stream(b"HTTP/1.1 204 No Content\r\n" + head + b"Connection: close\r\n\r\n" + tail)

            def connect(transport: http.client.HTTPConnection, sock: Any = sock) -> None:
                transport.sock = sock

            api = HttpAirbyteApi(ORIGIN, "client", CLIENT_VALUE)
            api.token = PLANTED
            with self.subTest(label), mock.patch.object(http.client.HTTPConnection, "connect", connect):
                with self.assertRaises(AirbyteError) as raised:
                    api.start_sync(CONNECTION_1)
                self.assertIn("POST jobs gave a reply that is not whole", str(raised.exception))

    def test_a_header_block_that_hides_a_field_behind_a_malformed_line_is_refused_at_the_http_boundary(self) -> None:
        """Round 3 (S2): a line that is not a header ends the header block for the HTTP library and hides the fields after it."""
        body = json.dumps(job_row(1, CONNECTION_1, "running")).encode()
        for label, status, fields, tail in (
            ("a 204 with a length", b"204 No Content", b"malformed header\r\n" + f"Content-Length: {len(body)}".encode(), body),
            (
                "a 204 with chunks",
                b"204 No Content",
                b"malformed header\r\nTransfer-Encoding: chunked",
                f"{len(body):x}\r\n".encode() + body + b"\r\n0\r\n\r\n",
            ),
            ("a 200 with a length", b"200 OK", b"malformed header\r\n" + f"Content-Length: {len(body)}".encode(), body),
            ("a field name that is not a token", b"200 OK", b"Bad(Name): synthetic\r\n" + f"Content-Length: {len(body)}".encode(), body),
            # Round 4: one framing exactly, as the connection step requires; a body ended only by the close may have been cut.
            ("a 200 with no framing", b"200 OK", b"Server: synthetic", body),
        ):
            sock = mock.Mock()
            sock.makefile.return_value = whole_stream(b"HTTP/1.1 " + status + b"\r\nConnection: close\r\n" + fields + b"\r\n\r\n" + tail)

            def connect(transport: http.client.HTTPConnection, sock: Any = sock) -> None:
                transport.sock = sock

            api = HttpAirbyteApi(ORIGIN, "client", CLIENT_VALUE)
            api.token = PLANTED
            with self.subTest(label), mock.patch.object(http.client.HTTPConnection, "connect", connect):
                with self.assertRaises(AirbyteError) as raised:
                    api.start_sync(CONNECTION_1)
                self.assertIn("POST jobs gave a reply that is not whole", str(raised.exception))

    def test_a_call_whose_answer_has_no_declaration_is_refused_before_it_is_sent(self) -> None:
        api, stand_in = prepared()
        with self.assertRaises(AirbyteError) as raised:
            api.call("GET", "/health")
        self.assertIn("GET health", str(raised.exception))
        self.assertEqual([], stand_in.log)


class IdentityTest(unittest.TestCase):
    """Round 2 (R1): a reply is taken only about the object that was asked for. A start's reply names the connection asked for and a sync, and a cancel's
    reply names the job asked for; a reply about another object is unconfirmed, and its message holds no ID of it."""

    def test_a_start_whose_reply_names_another_connection_or_another_job_type_is_unconfirmed(self) -> None:
        for label, change in (
            ("another connection", lambda answer: answer.update({"connectionId": CONNECTION_2})),
            ("another job type", lambda answer: answer.update({"jobType": "reset"})),
        ):
            with self.subTest(label):
                api, stand_in = prepared()
                stand_in.mutations["POST jobs"] = change
                error, text = raised_text(functools.partial(api.start_sync, CONNECTION_1))
                self.assertIn("cannot cancel", str(error))
                self.assertNotIn(CONNECTION_2, text)
                self.assertNotIn("DELETE jobs/1", stand_in.log)

    def test_a_cancel_whose_reply_names_another_job_is_unconfirmed(self) -> None:
        api, stand_in = prepared()
        api.start_sync(CONNECTION_1)
        stand_in.mutations["DELETE jobs/1"] = lambda answer: answer.update({"jobId": 8})
        with self.assertRaises(AirbyteError) as raised:
            api.cancel_job(1)
        self.assertIn("DELETE jobs", str(raised.exception))
        self.assertIn("another job", str(raised.exception))

    def test_control_a_start_and_a_cancel_whose_replies_name_what_was_asked_for_are_taken(self) -> None:
        api, _ = prepared()
        job, _ = api.start_sync(CONNECTION_1)
        api.cancel_job(job)
        self.assertEqual("cancelled", api.job_status(job))


class FailureTest(unittest.TestCase):
    def test_a_refused_call_a_dropped_connection_and_a_deadline_are_each_one_error_that_names_the_call(self) -> None:
        for name, failure in (("refused", (500, b"{}")), ("dropped", ConnectionResetError), ("late", TimeoutError)):
            with self.subTest(name):
                api, stand_in = prepared()
                stand_in.failures["GET workspaces"] = failure
                with self.assertRaises(AirbyteError) as raised:
                    api.workspace_id()
                self.assertIn("GET workspaces", str(raised.exception))

    def test_an_answer_that_is_not_an_object_is_refused(self) -> None:
        api, stand_in = prepared()
        stand_in.failures["GET workspaces"] = (200, b"[1]")
        with self.assertRaises(AirbyteError):
            api.workspace_id()

    def test_a_workspace_list_that_does_not_hold_exactly_one_workspace_is_refused(self) -> None:
        for workspaces in ([], [workspace_row(), workspace_row("00000000-0000-0000-0000-00000000a002")]):
            with self.subTest(count=len(workspaces)):
                api, stand_in = prepared()
                stand_in.workspaces = workspaces
                with self.assertRaises(AirbyteError):
                    api.workspace_id()


class AddressTest(unittest.TestCase):
    """The address is where both credentials go, so only a plain ``http://<private IPv4 literal>:<port>`` is accepted: no name, no userinfo, no path."""

    REFUSED = (
        ("a host name", "http://airbyte.example:8001"),
        ("localhost by name", "http://localhost:8001"),
        ("a public address", "http://8.8.8.8:8001"),
        ("a public address that looks private", "http://10.42.0.1.example:8001"),
        ("loopback", "http://127.0.0.1:8001"),
        ("the unspecified address", "http://0.0.0.0:8001"),
        ("a multicast address", "http://224.0.0.1:8001"),
        ("userinfo", "http://user:pass@10.42.0.1:8001"),
        ("userinfo with an at sign in the host part", "http://10.42.0.1@8.8.8.8:8001"),
        ("no port", "http://10.42.0.1"),
        ("port 0", "http://10.42.0.1:0"),
        ("a port over 65535", "http://10.42.0.1:70000"),
        ("a path", "http://10.42.0.1:8001/api"),
        ("a slash after the port", "http://10.42.0.1:8001/"),
        ("an empty query", "http://10.42.0.1:8001?"),
        ("an empty fragment", "http://10.42.0.1:8001#"),
        ("a line end after the port", "http://10.42.0.1:8001\n"),
        ("a port with leading zeros", "http://10.42.0.1:08001"),
        ("a port with a sign", "http://10.42.0.1:+8001"),
        ("an address in the 172 block outside the private range", "http://172.32.0.1:8001"),
        ("a query", "http://10.42.0.1:8001?a=1"),
        ("a fragment", "http://10.42.0.1:8001#x"),
        ("an IPv6 literal", "http://[fd00::1]:8001"),
        ("https", "https://10.42.0.1:8001"),
        ("no scheme", "10.42.0.1:8001"),
        ("an empty text", ""),
        ("leading zeros", "http://010.042.000.001:8001"),
        ("a space", "http://10.42.0.1 :8001"),
        ("a decimal address", "http://170524673:8001"),
    )
    ACCEPTED = ("http://10.42.0.1:8001", "http://172.16.4.1:8001", "http://192.168.1.1:80", "http://169.254.10.2:8001")

    def test_each_address_that_could_send_a_credential_elsewhere_is_refused(self) -> None:
        for name, address in self.REFUSED:
            with self.subTest(name), self.assertRaises(AirbyteError):
                HttpAirbyteApi(address, "client", CLIENT_VALUE)
            with self.subTest(f"{name} by the check"), self.assertRaises(AirbyteError):
                check_api_origin(address)

    def test_a_private_or_link_local_IPv4_literal_with_a_port_is_accepted_as_a_host_and_a_port(self) -> None:
        for address in self.ACCEPTED:
            with self.subTest(address):
                host, port = check_api_origin(address)
                api = HttpAirbyteApi(address, "client", CLIENT_VALUE)
                self.assertEqual((host, port), (api.host, api.port))
        self.assertEqual(("10.42.0.1", 8001), check_api_origin("http://10.42.0.1:8001"))

    def test_the_messages_name_the_rule_and_never_the_address(self) -> None:
        with self.assertRaises(AirbyteError) as raised:
            check_api_origin("http://user:hunter2@8.8.8.8:8001")
        self.assertNotIn("hunter2", str(raised.exception))
        self.assertNotIn("8.8.8.8", str(raised.exception))


def first(answer: Any) -> dict[str, Any]:
    entry: dict[str, Any] = answer["data"][0]
    return entry


def whole_answer(answer: Any) -> dict[str, Any]:
    whole: dict[str, Any] = answer
    return whole


def started(api: Api, stand_in: StandIn) -> None:
    api.start_sync(CONNECTION_1)


def read_jobs(api: Api) -> None:
    api.running_jobs(CONNECTION_1)


def read_workspace(api: Api) -> None:
    api.workspace_id()


def read_status(api: Api) -> None:
    api.job_status(1)


def start_one(api: Api) -> None:
    api.start_sync(CONNECTION_1)


def nothing(api: Api, stand_in: StandIn) -> None:
    return None


# (name, label of the call, the object of the answer that holds the field, the field, the setup before the call, the call)
FIELD_CASES = (
    ("token", "POST applications/token", whole_answer, "access_token", nothing, read_jobs),
    ("workspace", "GET workspaces", first, "workspaceId", nothing, read_workspace),
    ("job id in the list", "GET jobs", first, "jobId", started, read_jobs),
    ("job status in the list", "GET jobs", first, "status", started, read_jobs),
    ("job connection in the list", "GET jobs", first, "connectionId", started, read_jobs),
    ("job type in the list", "GET jobs", first, "jobType", started, read_jobs),
    ("job id of a started sync", "POST jobs", whole_answer, "jobId", nothing, start_one),
    ("job id of a read job", "GET jobs/1", whole_answer, "jobId", started, read_status),
    ("job status of a read job", "GET jobs/1", whole_answer, "status", started, read_status),
)


def run_corrupted(case: tuple[Any, ...], corrupt: Any) -> tuple[Api, StandIn, AirbyteError]:
    _, label, locate, field, setup, call = case
    api, stand_in = prepared()
    setup(api, stand_in)
    stand_in.log.clear()
    # The empty page that ends a list has no entry to corrupt.
    stand_in.mutations[label] = lambda answer: None if answer.get("data") == [] else corrupt(locate(answer), field)
    try:
        call(api)
    except AirbyteError as error:
        return api, stand_in, error
    raise AssertionError(f"{case[0]}: the corrupted answer was accepted")


class FieldTest(unittest.TestCase):
    """Every field of every answer that is read is checked: a missing or wrong field refuses the call, and no message holds the marker."""

    def test_a_missing_field_and_a_field_of_the_wrong_type_each_refuse_the_call_and_no_message_holds_the_marker(self) -> None:
        corruptions = {
            "missing": lambda entry, field: entry.pop(field),
            "an object": lambda entry, field: entry.__setitem__(field, {MARKER: MARKER}),
            "a list": lambda entry, field: entry.__setitem__(field, [MARKER]),
            "a boolean": lambda entry, field: entry.__setitem__(field, True),
            "a number": lambda entry, field: entry.__setitem__(field, 17),
            "an empty text": lambda entry, field: entry.__setitem__(field, ""),
            "null": lambda entry, field: entry.__setitem__(field, None),
        }
        for case in FIELD_CASES:
            for how, corrupt in corruptions.items():
                if case[3] in ("jobId",) and how == "a number":
                    continue
                with self.subTest(f"{case[0]}: {how}"):
                    _, _, error = run_corrupted(case, corrupt)
                    self.assertNotIn(MARKER, str(error))
                    self.assertIn(case[3] if case[3] != "access_token" else "token", str(error))

    def test_a_status_outside_the_closed_set_refuses_the_call_and_the_message_does_not_hold_it(self) -> None:
        for case in FIELD_CASES:
            if case[3] != "status":
                continue
            with self.subTest(case[0]):
                _, _, error = run_corrupted(case, lambda entry, field: entry.__setitem__(field, MARKER))
                self.assertNotIn(MARKER, str(error))

    def test_the_closed_set_is_the_documented_one_and_active_and_terminal_make_it_whole(self) -> None:
        self.assertEqual({"pending", "queued", "running", "incomplete", "failed", "succeeded", "cancelled"}, set(JOB_STATUSES))
        self.assertEqual(set(JOB_STATUSES), set(ACTIVE_STATUSES) | set(TERMINAL_STATUSES))
        self.assertEqual(set(), set(ACTIVE_STATUSES) & set(TERMINAL_STATUSES))

    def test_each_documented_status_is_read_and_only_the_active_ones_count_as_running(self) -> None:
        for status in JOB_STATUSES:
            with self.subTest(status):
                api, stand_in = prepared()
                job, _ = api.start_sync(CONNECTION_2)
                stand_in.jobs[job]["status"] = status
                self.assertEqual(status, api.job_status(job))
                self.assertEqual([job] if status in ACTIVE_STATUSES else [], api.running_jobs(CONNECTION_2))

    def test_a_job_entry_that_is_not_an_object_or_of_another_connection_or_type_refuses_the_list(self) -> None:
        for name, entry in (
            ("a number", 5),
            ("a text", MARKER),
            ("a list", [MARKER]),
            ("another connection", job_row(9, CONNECTION_2, "running")),
            ("another type", job_row(9, CONNECTION_1, "running", "reset")),
        ):
            with self.subTest(name):
                api, stand_in = prepared()
                stand_in.mutations["GET jobs"] = lambda answer, entry=entry: answer["data"].append(entry)
                with self.assertRaises(AirbyteError) as raised:
                    api.running_jobs(CONNECTION_1)
                self.assertNotIn(MARKER, str(raised.exception))

    def test_a_listing_that_names_a_job_twice_refuses_the_running_jobs_also_when_the_job_has_ended(self) -> None:
        for status in ("succeeded", "cancelled", "running"):
            with self.subTest(status):
                api, stand_in = prepared()
                job, _ = api.start_sync(CONNECTION_1)
                stand_in.jobs[job]["status"] = status
                stand_in.mutations["GET jobs"] = lambda answer: answer["data"].extend(dict(row) for row in answer["data"][:1])
                with self.assertRaises(AirbyteError):
                    api.running_jobs(CONNECTION_1)

    def test_an_answer_with_any_status_but_200_is_refused_however_whole_its_body(self) -> None:
        for status in (201, 202, 204, 206, 299):
            with self.subTest(status=status):
                api, stand_in = prepared()
                job, _ = api.start_sync(CONNECTION_1)
                stand_in.failures[f"GET jobs/{job}"] = (
                    status,
                    json.dumps(job_row(job, CONNECTION_1, "succeeded")).encode(),
                )
                with self.assertRaises(AirbyteError):
                    api.job_status(job)
                fresh, fresh_stand_in = prepared()
                fresh_stand_in.tokens = 1
                fresh_stand_in.failures["POST applications/token"] = (status, b'{"access_token": "token1", "token_type": "Bearer", "expires_in": 600}')
                with self.assertRaises(AirbyteError):
                    fresh.workspace_id()

    def test_a_job_that_is_not_the_one_that_was_asked_for_refuses_the_read(self) -> None:
        api, stand_in = prepared()
        job, _ = api.start_sync(CONNECTION_2)
        stand_in.mutations[f"GET jobs/{job}"] = lambda answer: answer.__setitem__("jobId", job + 1)
        with self.assertRaises(AirbyteError):
            api.job_status(job)

    def test_a_list_page_with_an_entry_that_is_not_an_object_or_a_next_that_is_not_text_refuses_the_list_of_every_kind(self) -> None:
        for kind in ("workspaces", "sources", "destinations", "connections"):
            for name, corrupt in (
                ("an entry that is a text", lambda answer: answer["data"].append(MARKER)),
                ("a next that is a number", lambda answer: answer.__setitem__("next", 7)),
                ("data that is an object", lambda answer: answer.__setitem__("data", {MARKER: MARKER})),
                ("data that is missing", lambda answer: answer.pop("data")),
            ):
                with self.subTest(f"{kind}: {name}"):
                    api, stand_in = prepared()
                    stand_in.mutations[f"GET {kind}"] = corrupt
                    with self.assertRaises(AirbyteError) as raised:
                        api.listing(f"/{kind}")
                    self.assertNotIn(MARKER, str(raised.exception))


class DeadlineTest(unittest.TestCase):
    """The deadline of an exchange is one elapsed time, whatever the server does, and the call that has no time left makes no request."""

    def test_a_call_with_no_time_left_makes_no_request(self) -> None:
        api, stand_in = prepared()
        with self.assertRaises(AirbyteError):
            api.call("GET", "/jobs/1", deadline=Deadline(0.0))
        self.assertEqual([], stand_in.log)

    def test_every_request_of_a_call_is_given_what_is_left_of_the_smaller_of_the_two_limits(self) -> None:
        api, stand_in = prepared()
        api.timeout_seconds = 60.0
        started_at = time.monotonic()
        api.call("GET", "/workspaces", deadline=Deadline(5.0))
        self.assertEqual(2, len(stand_in.budgets))
        self.assertTrue(all(0 < budget <= 5.0 for budget in stand_in.budgets), stand_in.budgets)
        self.assertEqual(sorted(stand_in.budgets, reverse=True), stand_in.budgets)
        self.assertLess(time.monotonic() - started_at, 1.0)

    def test_the_clients_own_limit_bounds_a_call_that_is_given_more_time(self) -> None:
        api, stand_in = prepared()
        api.timeout_seconds = 3.0
        api.call("GET", "/workspaces", deadline=Deadline(500.0))
        self.assertTrue(all(0 < budget <= 3.0 for budget in stand_in.budgets), stand_in.budgets)

    def test_an_expired_token_renewal_and_repeat_stay_inside_one_deadline(self) -> None:
        api, stand_in = prepared()
        api.call("GET", "/workspaces", deadline=Deadline(4.0))
        stand_in.expire_next_token = True
        stand_in.budgets.clear()
        api.call("GET", "/workspaces", deadline=Deadline(4.0))
        self.assertEqual(3, len(stand_in.budgets))
        self.assertTrue(all(0 < budget <= 4.0 for budget in stand_in.budgets), stand_in.budgets)

    def serve(self, behaviour: str) -> tuple[int, threading.Thread, threading.Event, socket.socket]:
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(0.2)
        stop = threading.Event()

        def run() -> None:
            clients: list[socket.socket] = []
            try:
                while not stop.is_set():
                    try:
                        client, _ = listener.accept()
                    except OSError:
                        continue
                    clients.append(client)
                    client.settimeout(0.1)
                    with contextlib.suppress(OSError):
                        client.recv(65536)
                    if behaviour == "silent":
                        continue
                    for byte in b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n" + b"x" * 1000:
                        if stop.is_set():
                            break
                        with contextlib.suppress(OSError):
                            client.sendall(bytes([byte]))
                        time.sleep(0.05)
            finally:
                for client in clients:
                    client.close()

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        return listener.getsockname()[1], thread, stop, listener

    def check(self, behaviour: str) -> None:
        port, thread, stop, listener = self.serve(behaviour)
        try:
            api, _ = prepared()
            api.host, api.port = "127.0.0.1", port
            started_at = time.monotonic()
            with self.assertRaises(wire.WireLate):
                HttpAirbyteApi.send(api, "GET", "/api/public/v1/workspaces", None, {}, 0.5)
            elapsed = time.monotonic() - started_at
            self.assertLess(elapsed, 1.5, f"the exchange ended after {elapsed:.2f} s")
            self.assertGreaterEqual(elapsed, 0.4)
        finally:
            stop.set()
            thread.join(timeout=5)
            listener.close()
            self.assertFalse(thread.is_alive())

    def test_a_server_that_never_answers_ends_the_exchange_at_the_deadline(self) -> None:
        self.check("silent")

    def test_a_server_that_trickles_one_byte_at_a_time_ends_the_exchange_at_the_deadline(self) -> None:
        self.check("trickle")

    def test_the_deadline_is_one_error_that_names_the_call_through_the_whole_client(self) -> None:
        port, thread, stop, listener = self.serve("trickle")
        try:
            api = HttpAirbyteApi(ORIGIN, "client", CLIENT_VALUE)
            api.host, api.port = "127.0.0.1", port
            started_at = time.monotonic()
            with self.assertRaises(AirbyteError) as raised:
                api.exchange("POST", "/applications/token", {}, Deadline(0.5), authorized=False)
            self.assertLess(time.monotonic() - started_at, 1.5)
            self.assertIn("POST applications/token", str(raised.exception))
            self.assertIn("deadline", str(raised.exception))
        finally:
            stop.set()
            thread.join(timeout=5)
            listener.close()


class ReplyServer:
    """A local server that sends one reply of a kind: ``close`` (``Connection: close``, no length), ``length`` (``Content-Length``), ``length_close`` (both) or
    ``chunked``.

    ``gap`` is the seconds between two bytes of the body: 0 sends the body at once, in blocks, and any other value trickles it one byte at a time.
    """

    HEADS = {
        "close": b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n",
        "chunked": b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
        "chunked_extension": b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
    }

    def __init__(self, kind: str, size: int, gap: float, stall_after: int | None = None) -> None:
        self.kind, self.size, self.gap, self.stall_after = kind, size, gap, stall_after
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(1)
        self.listener.settimeout(0.2)
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    @property
    def port(self) -> int:
        return int(self.listener.getsockname()[1])

    def pieces(self) -> list[bytes]:
        if self.kind == "chunked_extension":
            return [b"1;", *([b"e"] * self.size), b"\r\nx\r\n0\r\n\r\n"]
        body = b"x" * self.size
        blocks = [body[start : start + 1 if self.gap else start + 40_000] for start in range(0, self.size, 1 if self.gap else 40_000)]
        if self.kind == "chunked":
            return [f"{len(block):x}\r\n".encode() + block + b"\r\n" for block in blocks] + [b"0\r\n\r\n"]
        return blocks

    def run(self) -> None:
        clients: list[socket.socket] = []
        closing = "Connection: close\r\n" if self.kind == "length_close" else ""
        head = self.HEADS.get(self.kind, f"HTTP/1.1 200 OK\r\nContent-Length: {self.size}\r\n{closing}\r\n".encode())
        try:
            while not self.stop.is_set():
                try:
                    client, _ = self.listener.accept()
                except OSError:
                    continue
                clients.append(client)
                client.settimeout(0.5)
                with contextlib.suppress(OSError):
                    client.recv(65536)
                try:
                    client.sendall(head)
                    for number, piece in enumerate(self.pieces()):
                        if self.stop.is_set():
                            break
                        if self.stall_after is not None and number >= self.stall_after:
                            self.stop.wait(30)
                            break
                        client.sendall(piece)
                        if self.gap:
                            time.sleep(self.gap)
                except OSError:
                    continue
                if self.kind in ("close", "chunked_extension", "length_close"):
                    client.close()
        finally:
            for client in clients:
                client.close()

    def close(self) -> None:
        self.stop.set()
        self.thread.join(timeout=5)
        self.listener.close()


class WholeReplyTest(unittest.TestCase):
    """A reply counts only when it came whole: one framing that every header line shows, and all of a declared length. A cut or hidden framing would let an
    empty or partial body pass as an answer, and an empty body is no answer: the client asks for nothing that a 204 answers."""

    def exchange(self, reply: bytes) -> tuple[int, dict[str, Any], set[int]]:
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
        api = HttpAirbyteApi(ORIGIN, "client", CLIENT_VALUE)
        api.host, api.port = "127.0.0.1", int(listener.getsockname()[1])
        return api.exchange("GET", "/jobs", None, Deadline(5.0), authorized=False)

    def test_a_reply_that_did_not_come_whole_is_an_error(self) -> None:
        self.assertEqual((200, {}, set()), self.exchange(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}"), "control: a whole reply")
        for label, reply in (
            ("a declared length with no body", b"HTTP/1.1 200 OK\r\nContent-Length: 30\r\n\r\n"),
            ("a declared length cut short", b'HTTP/1.1 200 OK\r\nContent-Length: 30\r\n\r\n{"data": []'),
            (
                "a line that is not a header, which hides the chunks after it",
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nhidden\r\nTransfer-Encoding: chunked\r\n\r\n{}",
            ),
            ("a length and chunks both", b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n"),
            ("two lengths", b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Length: 2\r\n\r\n{}"),
            ("a folded header", b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nX-Note: a\r\n Transfer-Encoding: chunked\r\n\r\n{}"),
            ("a 204 cut before the end of its header block", b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n"),
            ("a 200 cut before the end of its header block", b"HTTP/1.1 200 OK\r\nConnection: close\r\n"),
            ("two Transfer-Encoding fields", b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n[]\r\n0\r\n\r\n"),
            ("chunks cut in the trailer, before its empty line", b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n[]\r\n0\r\n"),
            ("chunks cut inside a trailer line", b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n[]\r\n0\r\nX-Note: a"),
            ("chunk data not ended by its line end", b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n[]XY0\r\n\r\n"),
            ("chunk data ended by a bare new line", b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n[]\n\n0\r\n\r\n"),
            ("a chunk size line of another form", b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n+2\r\n[]\r\n0\r\n\r\n"),
            ("a length that is not a number", b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: unreadable\r\n\r\n{}"),
            ("a negative length", b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: -1\r\n\r\n{}"),
            ("a signed length", b"HTTP/1.1 200 OK\r\nContent-Length: +2\r\n\r\n{}"),
            ("a coding other than chunked", b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: gzip\r\n\r\n{}"),
            ("chunked after another coding", b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n"),
            ("chunked with a space and a tab after it, read to the close", b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked \t\r\n\r\n{}"),
            (
                "a length of more digits than int converts, read to the close",
                b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " + b"9" * (sys.get_int_max_str_digits() + 1) + b"\r\n\r\n{}",
            ),
            ("a length of nineteen digits", b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " + b"1" * 19 + b"\r\n\r\n{}"),
        ):
            with self.subTest(label), self.assertRaisesRegex(AirbyteError, "gave a reply that is not whole"):
                self.exchange(reply)

    def test_an_empty_body_and_a_204_are_no_object_and_whole_chunks_of_one_are(self) -> None:
        """Every status but 200 is refused, so a whole 204 is no answer either, whatever length it declares."""
        for label, reply in (
            ("one chunked field", b"2\r\n{}\r\n0\r\n\r\n"),
            ("two chunks, an extension and a trailer field", b"1;ext=a\r\n{\r\n1\r\n}\r\n0\r\nX-Note: a\r\n\r\n"),
        ):
            with self.subTest(label):
                self.assertEqual((200, {}, set()), self.exchange(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" + reply))
        for label, reply, told in (
            ("a 204", b"HTTP/1.1 204 No Content\r\n\r\n", "answered with status 204, not 200"),
            ("a 204 with a length of zero", b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n", "answered with status 204, not 200"),
            ("an empty success", b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", "not strict JSON"),
            ("a list", b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n[]\r\n0\r\n\r\n", "not an object"),
        ):
            with self.subTest(label), self.assertRaisesRegex(AirbyteError, told):
                self.exchange(reply)


class BodyDeadlineTest(unittest.TestCase):
    """A body is read in bounded reads and the clock is read after each, so the exchange ends at its deadline whatever the reply's framing says.

    Measured on this machine against a 0.5 s budget with a body of 200 bytes at one byte every 0.02 s, five runs for each kind: ``Content-Length`` ended at
    0.501 to 0.503 s and chunked at 0.501 to 0.502 s. A reply with no framing is refused at its headers. The margin that the tests allow is 0.25 s.
    """

    BUDGET = 0.5
    MARGIN = 0.25

    def api(self, server: ReplyServer) -> HttpAirbyteApi:
        api = HttpAirbyteApi(ORIGIN, "client", CLIENT_VALUE)
        api.host, api.port = "127.0.0.1", server.port
        return api

    def test_a_reply_with_no_framing_is_refused_before_its_trickled_body_is_read(self) -> None:
        # The body would take all of the budget and more: a refusal well before the budget's end shows that none of it was waited for.
        server = ReplyServer("close", 200, 0.02)
        try:
            started_at = time.monotonic()
            with self.assertRaises(wire.WireRefused):
                self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, self.BUDGET)
            elapsed = time.monotonic() - started_at
        finally:
            server.close()
        self.assertLess(elapsed, self.MARGIN, f"the refusal took {elapsed:.3f} s")

    def test_a_body_that_trickles_ends_within_the_budget_and_a_small_margin_for_each_kind_of_reply(self) -> None:
        for kind in ("length", "chunked"):
            with self.subTest(kind):
                server = ReplyServer(kind, 200, 0.02)
                try:
                    started_at = time.monotonic()
                    with self.assertRaises(wire.WireLate):
                        self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, self.BUDGET)
                    elapsed = time.monotonic() - started_at
                finally:
                    server.close()
                self.assertGreaterEqual(elapsed, self.BUDGET - 0.05)
                self.assertLess(elapsed, self.BUDGET + self.MARGIN, f"{kind}: the exchange ended after {elapsed:.3f} s")

    def test_a_chunk_extension_that_trickles_under_connection_close_ends_at_the_deadline_although_one_read_is_waiting_for_its_line(self) -> None:
        server = ReplyServer("chunked_extension", 200, 0.02)
        try:
            started_at = time.monotonic()
            with self.assertRaises(wire.WireLate):
                self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, self.BUDGET)
            elapsed = time.monotonic() - started_at
        finally:
            server.close()
        self.assertGreaterEqual(elapsed, self.BUDGET - 0.05)
        self.assertLess(elapsed, self.BUDGET + self.MARGIN, f"the exchange ended after {elapsed:.3f} s")

    def test_control_a_chunked_close_reply_with_a_short_extension_arrives_whole(self) -> None:
        server = ReplyServer("chunked_extension", 5, 0)
        try:
            self.assertEqual((200, b"x"), self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0))
        finally:
            server.close()

    def test_a_body_that_stalls_part_way_ends_at_the_deadline_and_not_a_whole_socket_timeout_later_for_each_kind_of_reply(self) -> None:
        for kind in ("length", "chunked"):
            with self.subTest(kind):
                server = ReplyServer(kind, 200, 0.02, stall_after=20)
                try:
                    started_at = time.monotonic()
                    with self.assertRaises(wire.WireLate):
                        self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, self.BUDGET)
                    elapsed = time.monotonic() - started_at
                finally:
                    server.close()
                self.assertGreaterEqual(elapsed, self.BUDGET - 0.05)
                self.assertLess(elapsed, self.BUDGET + self.MARGIN, f"{kind}: the exchange ended after {elapsed:.3f} s")

    def test_a_body_that_ends_only_when_the_connection_closes_is_not_whole_whatever_its_size(self) -> None:
        for size in (0, 5, 65_536):
            with self.subTest(size):
                server = ReplyServer("close", size, 0)
                try:
                    with self.assertRaises(wire.WireRefused) as refused:
                        self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0)
                finally:
                    server.close()
                self.assertEqual("close_delimited", refused.exception.reason)

    def test_a_body_that_is_larger_than_one_read_arrives_whole_for_each_kind_of_reply(self) -> None:
        for kind in ("length", "chunked"):
            for size in (0, 5, 65_536, 300_000):
                with self.subTest(f"{kind} {size}"):
                    server = ReplyServer(kind, size, 0)
                    try:
                        status, body = self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0)
                    finally:
                        server.close()
                    self.assertEqual((200, b"x" * size), (status, body))

    def test_a_close_reply_that_trickles_is_refused_at_once_and_its_body_is_not_read(self) -> None:
        # Round 17: a body that ends only when the connection closes is refused on its headers, before any byte of it is read, so it ends long before the
        # deadline whatever it trickles.
        for stall in (None, 20):
            with self.subTest(stall_after=stall):
                server = ReplyServer("close", 200, 0.02, stall_after=stall)
                try:
                    started_at = time.monotonic()
                    with self.assertRaises(wire.WireRefused) as refused:
                        self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, self.BUDGET)
                    elapsed = time.monotonic() - started_at
                finally:
                    server.close()
                self.assertEqual(("close_delimited", False), (refused.exception.reason, isinstance(refused.exception, wire.WireLate)))
                self.assertLess(elapsed, self.BUDGET - 0.05)

    def test_a_reply_framed_by_its_close_alone_is_refused_before_its_body_is_read(self) -> None:
        """Round 4: the shared rule takes exactly one framing; a body that only the close ends may have been cut anywhere, so it is refused at once, before
        a byte of it is read and long before the deadline of one that trickles."""
        for size, gap in ((0, 0.0), (300_000, 0.0), (200, 0.02)):
            with self.subTest(size=size, gap=gap):
                server = ReplyServer("close", size, gap)
                try:
                    started_at = time.monotonic()
                    with self.assertRaises(wire.WireRefused):
                        self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, self.BUDGET)
                    elapsed = time.monotonic() - started_at
                finally:
                    server.close()
                self.assertLess(elapsed, self.BUDGET / 2)

    def test_the_whole_client_names_the_call_and_the_deadline_when_a_reply_trickles(self) -> None:
        server = ReplyServer("length", 200, 0.02)
        try:
            with self.assertRaises(airbyte_api.LateReply) as raised:
                self.api(server).exchange("POST", "/applications/token", {}, Deadline(self.BUDGET), authorized=False)
        finally:
            server.close()
        self.assertIn("POST applications/token", str(raised.exception))
        self.assertIn("deadline", str(raised.exception))

    def test_the_whole_client_names_the_call_and_the_deadline_when_a_chunked_reply_trickles(self) -> None:
        server = ReplyServer("chunked", 200, 0.02)
        try:
            started_at = time.monotonic()
            with self.assertRaises(airbyte_api.LateReply) as raised:
                self.api(server).exchange("POST", "/applications/token", {}, Deadline(self.BUDGET), authorized=False)
            elapsed = time.monotonic() - started_at
        finally:
            server.close()
        self.assertLess(elapsed, self.BUDGET + self.MARGIN)
        self.assertIn("POST applications/token", str(raised.exception))
        self.assertIn("deadline", str(raised.exception))
        self.assertEqual((airbyte_api.UNSURE_JOB,), raised.exception.named)

    def test_the_whole_client_names_the_call_when_a_close_reply_trickles(self) -> None:
        server = ReplyServer("close", 200, 0.02)
        try:
            started_at = time.monotonic()
            with self.assertRaises(airbyte_api.ReplyRefused) as raised:
                self.api(server).exchange("POST", "/applications/token", {}, Deadline(self.BUDGET), authorized=False)
            elapsed = time.monotonic() - started_at
        finally:
            server.close()
        self.assertLess(elapsed, self.BUDGET)
        self.assertIn("POST applications/token", str(raised.exception))
        self.assertEqual((airbyte_api.UNSURE_JOB,), raised.exception.named)

    def test_a_reply_that_ends_at_the_deadline_leaves_no_socket_open_for_the_garbage_collector(self) -> None:
        """The deadline path closes the reply's socket itself: a socket that only the garbage collector closes warns on standard error at a later, unrelated
        moment (the check command's case, which requires an empty standard error, failed so when a collection fell inside it)."""

        def one_late_exchange() -> None:
            # Chunks under Connection: close: the HTTP library drops its own reference to the socket, so only the reply holds it.
            server = ReplyServer("chunked_extension", 200, 0.02)
            try:
                # The caught error is kept, as a case keeps it to read its message: its traceback and this frame then hold each other, so only a
                # collection frees what the traceback holds.
                with self.assertRaises(AirbyteError) as raised:
                    self.api(server).exchange("POST", "/applications/token", {}, Deadline(self.BUDGET), authorized=False)
            finally:
                server.close()
            self.assertIn("deadline", str(raised.exception))

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", ResourceWarning)
            one_late_exchange()
            gc.collect()
        self.assertEqual([], [str(item.message) for item in caught if issubclass(item.category, ResourceWarning) and "socket" in str(item.message)])

    def late_clock(self, trigger: str) -> tuple[Any, Any]:
        """A clock that jumps 10 s ahead once ``trigger`` has happened: ``headers`` (``getresponse`` returned) or ``end`` (the read that found the end of the
        body came with it). Each of the two clock checks of the shared reader is then the only thing that can end the exchange."""
        real = time.monotonic
        late = [False]
        came = [0]
        original_timed, original_get = wire.BodyReader.timed, http.client.HTTPConnection.getresponse

        def read1(reader: wire.BodyReader, read: Callable[[], bytes]) -> bytes:
            def ending() -> bytes:
                block = read()
                came[0] += len(block)
                if trigger == "end" and came[0] >= 100:
                    late[0] = True
                return block

            return original_timed(reader, ending)

        def getresponse(connection: http.client.HTTPConnection) -> http.client.HTTPResponse:
            reply = original_get(connection)
            if trigger == "headers":
                late[0] = True
            return reply

        def clock() -> float:
            return real() + (10.0 if late[0] else 0.0)

        return clock, (read1, getresponse)

    def test_a_reply_whose_headers_took_all_the_time_is_a_timeout_before_the_first_read_of_its_body(self) -> None:
        clock, (read1, getresponse) = self.late_clock("headers")
        server = ReplyServer("length", 100, 0)
        try:
            with (
                mock.patch("scripts.deadline.time.monotonic", clock),
                mock.patch.object(http.client.HTTPConnection, "getresponse", getresponse),
                self.assertRaises(wire.WireLate),
            ):
                self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0)
        finally:
            server.close()

    def test_a_body_whose_last_read_came_back_after_the_deadline_is_a_timeout_although_the_whole_body_arrived(self) -> None:
        clock, (read1, getresponse) = self.late_clock("end")
        server = ReplyServer("length", 100, 0)
        try:
            with (
                mock.patch("scripts.deadline.time.monotonic", clock),
                mock.patch.object(wire.BodyReader, "timed", read1),
                self.assertRaises(wire.WireLate),
            ):
                self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0)
        finally:
            server.close()

    def test_control_the_same_reply_with_a_clock_that_never_jumps_is_returned(self) -> None:
        clock, (read1, getresponse) = self.late_clock("never")
        server = ReplyServer("length", 100, 0)
        try:
            with mock.patch("scripts.deadline.time.monotonic", clock), mock.patch.object(wire.BodyReader, "timed", read1):
                self.assertEqual((200, b"x" * 100), self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0))
        finally:
            server.close()

    def test_a_body_over_the_cap_is_not_whole_whatever_its_framing(self) -> None:
        """What was read up to the cap may be part of a longer answer, so it is no answer: a declared length, chunks or a close at the end. A body that is
        whole exactly at the cap stands, because the shared reader sees its end (``WireEndTest``)."""
        for kind, size in (("length", 300_000), ("chunked", 300_000), ("close", 300_000), ("length", 100_001), ("chunked", 100_001)):
            with self.subTest(kind=kind, size=size):
                server = ReplyServer(kind, size, 0)
                try:
                    with mock.patch.object(airbyte_api, "BODY_LIMIT_BYTES", 100_000), self.assertRaises(wire.WireRefused):
                        self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0)
                finally:
                    server.close()

    def test_control_a_body_below_the_cap_is_returned_whole(self) -> None:
        for kind in ("length", "chunked"):
            with self.subTest(kind=kind):
                server = ReplyServer(kind, 99_999, 0)
                try:
                    with mock.patch.object(airbyte_api, "BODY_LIMIT_BYTES", 100_000):
                        status, body = self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0)
                finally:
                    server.close()
                self.assertEqual((200, 99_999), (status, len(body)))

    def test_a_body_larger_than_the_cap_is_not_whole_and_no_part_of_it_is_returned(self) -> None:
        server = ReplyServer("length", 300_000, 0)
        try:
            with mock.patch.object(airbyte_api, "BODY_LIMIT_BYTES", 100_000), self.assertRaises(wire.WireRefused) as refused:
                self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0)
            self.assertEqual("over_cap", refused.exception.reason)
        finally:
            server.close()

    def test_a_body_over_the_cap_is_refused_and_never_cut_at_the_cap(self) -> None:
        for kind in ("length", "chunked"):
            with self.subTest(kind):
                server = ReplyServer(kind, 300_000, 0)
                try:
                    with mock.patch.object(airbyte_api, "BODY_LIMIT_BYTES", 100_000), self.assertRaises(wire.WireRefused) as refused:
                        self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0)
                finally:
                    server.close()
                self.assertEqual("over_cap", refused.exception.reason)


class RecordedConnection(http.client.HTTPConnection):
    """A connection that keeps each socket it opens, so a test can see whether the client closed it."""

    opened: list[socket.socket] = []

    def connect(self) -> None:
        super().connect()
        RecordedConnection.opened.append(self.sock)


class WireEndTest(unittest.TestCase):
    """A reply that ends at the byte cap, and a reply that is refused early, leave no socket open and no error of a closed socket.

    Under ``Connection: close`` the HTTP library hands its socket to the response, which closes it at the end of the declared length. A read loop that sets
    the socket's timeout before it asks whether the length is spent fails with EBADF on a reply that is exactly at the cap. A reply that is refused on its
    framing was never closed, and the exception that is kept holds its socket.
    """

    CAP = 100_000

    def api(self, server: ReplyServer) -> HttpAirbyteApi:
        api = HttpAirbyteApi(ORIGIN, "client", CLIENT_VALUE)
        api.host, api.port = "127.0.0.1", server.port
        return api

    def send(self, kind: str, size: int) -> tuple[int, bytes]:
        server = ReplyServer(kind, size, 0)
        try:
            with mock.patch.object(airbyte_api, "BODY_LIMIT_BYTES", self.CAP):
                return self.api(server).send("GET", "/api/public/v1/workspaces", None, {}, 5.0)
        finally:
            server.close()

    def test_a_whole_reply_at_the_cap_stands_for_each_kind_of_reply(self) -> None:
        for kind in ("length", "length_close", "chunked"):
            for size in (self.CAP - 1, self.CAP):
                with self.subTest(kind=kind, size=size):
                    self.assertEqual((200, b"x" * size), self.send(kind, size))

    def test_a_reply_one_byte_over_the_cap_is_refused_for_each_kind_of_reply(self) -> None:
        for kind in ("length", "length_close", "chunked"):
            with self.subTest(kind=kind), self.assertRaises(wire.WireRefused) as refused:
                self.send(kind, self.CAP + 1)
            self.assertEqual("over_cap", refused.exception.reason)

    def test_a_reply_that_is_refused_leaves_its_socket_closed_while_the_error_is_kept(self) -> None:
        for kind, size in (("close", 5), ("length_close", self.CAP + 1), ("length", self.CAP + 1), ("chunked", self.CAP + 1)):
            RecordedConnection.opened.clear()
            with self.subTest(kind=kind), mock.patch.object(http.client, "HTTPConnection", RecordedConnection):
                try:
                    self.send(kind, size)
                except wire.WireRefused as kept:
                    # The error is alive here with its traceback, which holds the frames and their response: the socket must be closed all the same.
                    self.assertEqual(1, len(RecordedConnection.opened))
                    self.assertEqual(-1, RecordedConnection.opened[0].fileno(), f"{kind}: the socket is still open")
                    self.assertIsNotNone(kept.__traceback__)
                else:
                    self.fail("the reply was taken")


class CheckCommandTest(unittest.TestCase):
    def run_main(self, address: str) -> tuple[int, str, str]:
        """The status, standard output and standard error of the command: the output boundary leaves the one row of the table on standard error."""
        output, error = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(error):
            code = main(["check", "--address", address])
        return code, output.getvalue(), error.getvalue()

    def test_the_command_accepts_what_the_client_accepts_and_refuses_what_it_refuses_without_naming_the_address(self) -> None:
        for address in AddressTest.ACCEPTED:
            with self.subTest(address):
                self.assertEqual((0, "", results.line("exited_0")), self.run_main(address))
        for name, address in AddressTest.REFUSED:
            with self.subTest(name):
                row = results.TABLE["the_airbyte_address_must_be_exactly"]
                code, output, message = self.run_main(address)
                # The card fixes the status at 1; it is written here, not read from the table, so a changed row fails the test.
                self.assertEqual((1, "", results.line(row.code)), (code, output, message))
                self.assertNotIn(address or "\0", message)


class RedirectTest(unittest.TestCase):
    """A redirect would send the credentials, or the bearer token, to the place it names, so it is refused and followed nowhere."""

    def test_a_redirect_of_any_call_is_refused_and_no_second_request_is_made(self) -> None:
        for status in (301, 302, 303, 307, 308):
            with self.subTest(status):
                api, stand_in = prepared()
                api.running_jobs(CONNECTION_1)
                stand_in.failures["GET jobs"] = (status, b"")
                stand_in.log.clear()
                with self.assertRaises(AirbyteError) as raised:
                    api.running_jobs(CONNECTION_1)
                self.assertIn("redirect", str(raised.exception))
                self.assertEqual(["GET jobs"], stand_in.log)

    def test_a_redirect_of_the_token_call_is_refused_before_any_credential_is_sent_again(self) -> None:
        api, stand_in = prepared()
        stand_in.failures["POST applications/token"] = (307, b"")
        with self.assertRaises(AirbyteError) as raised:
            api.running_jobs(CONNECTION_1)
        self.assertIn("redirect", str(raised.exception))
        self.assertEqual(["POST applications/token"], stand_in.log)

    def test_every_request_goes_to_the_one_origin_of_the_client(self) -> None:
        api, _ = prepared()
        self.assertEqual(("10.42.0.1", 8001), (api.host, api.port))


if __name__ == "__main__":
    unittest.main()
