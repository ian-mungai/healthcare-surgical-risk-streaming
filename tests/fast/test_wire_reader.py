"""Every client of the project's own services reads a reply through one strict reader (``scripts/stack/wire.py``), and refuses every reply that is not whole.

One table of reply forms goes to each client through the real ``http.client`` parser, with only the socket stood in: the Airbyte client, the Nessie
client, the tag step's client and the ingestion runner's Dagster helper (run as the text that the runner sends to the host). Failure modes covered, each
refused by every client:

- two ``Content-Length`` headers, even equal ones; a ``Content-Length`` beside chunked; a coding other than chunked; a body that ends only when the
  connection closes;
- a chunked body without its last chunk, or without the CRLF and the empty trailer line after the last chunk; a chunk without its CRLF;
- a body shorter than its length;
- a body over the client's cap (a body of exactly the cap is whole, in both framings);
- a body that is not UTF-8.

A refused reply's job or run IDs reach the client's gate as named (Airbyte's observer, the runner's ``RefusedReply``). The Dagster helper writes nothing
to its standard error and nothing of a reply but validated values to its standard output, also for a reply whose error message or status line holds a
marker, or whose run ID is of another form.
"""

from __future__ import annotations

import ast
import contextlib
import http.client
import importlib.util
import io
import itertools
import json
import sys
import tempfile
import time
import types
import unittest
from collections.abc import Callable
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import urllib3

from scripts.deadline import Deadline
from scripts.ingestion import airbyte_api
from scripts.ingestion.airbyte_api import BODY_LIMIT_BYTES as AIRBYTE_CAP
from scripts.ingestion.airbyte_api import UNSURE_JOB, AirbyteError, HttpAirbyteApi, ReplyRefused
from scripts.ingestion.record_catalog import CatalogError, NessieCatalog
from scripts.ingestion.record_load import FixedLoadError, LoadError
from scripts.stack import wire
from scripts.stack.nessie import BODY_LIMIT_BYTES as NESSIE_CAP
from scripts.stack.nessie import REFERENCE_NOT_FOUND, NessieClient, NessieConflict, NessieError, absent
from scripts.stack.tags import TagClient
from tests.fast import run_registry
from tests.fast.nessie_host import NESSIE_HOST_PORT, NESSIE_SCRIPT, HostNessie
from tests.fast.runner_import import ABSENT, import_runner, present

MARKER = "SYNTHETIC_SEALED_REPLY"
# The whole record of a launch's run ``r-7`` (token ``abcd1234-1``) as the web server answers a read of it.
RUN_RECORD = json.dumps(
    {
        "data": {
            "runOrError": {
                "__typename": "Run",
                "runId": "r-7",
                "status": "STARTED",
                "jobName": "record_load_job",
                "tags": [{"key": "p4_host_token", "value": "abcd1234-1"}],
            }
        }
    }
).encode()
ORIGIN = "http://10.0.0.1:8001"
NESSIE_URL = "http://127.0.0.1:1/api/v2"
CONNECTION_ID = "00000000-0000-4000-8000-000000000001"
STAND_IN_BEARER = "stand-in-bearer"


class Wire:
    """The socket of one reply: the parser reads its bytes."""

    def __init__(self, raw: bytes) -> None:
        self.raw = raw

    def makefile(self, _mode: str) -> io.BufferedReader:
        # As a socket's own file: a buffered reader over its raw stream, which a caller may detach (``scripts.exact_framing.WholeResponse``).
        return io.BufferedReader(io.BytesIO(self.raw))


class Connection:
    """An ``HTTPConnection`` with no network: the request is kept and the reply is the given bytes, parsed by ``http.client``."""

    sock = None

    def __init__(self, raw: bytes) -> None:
        self.raw = raw
        self.method = "GET"

    def request(self, method: str, _target: str, *_args: Any, **_kwargs: Any) -> None:
        self.method = method

    def getresponse(self) -> http.client.HTTPResponse:
        # As ``HTTPConnection.getresponse``: the response class that the caller set on the connection, else http.client's own.
        response_class = getattr(self, "response_class", http.client.HTTPResponse)
        response: http.client.HTTPResponse = response_class(Wire(self.raw), method=self.method)  # type: ignore[arg-type]
        response.begin()
        return response

    def close(self) -> None:
        return


def chunked(payload: bytes, end: bytes = b"0\r\n\r\n") -> bytes:
    return f"{len(payload):x}\r\n".encode() + payload + b"\r\n" + end


def reply(payload: bytes, headers: bytes, body: bytes | None = None, status: int = 200) -> bytes:
    return f"HTTP/1.1 {status} Local\r\n".encode() + headers + b"\r\n" + (payload if body is None else body)


def length(payload: bytes) -> bytes:
    return f"Content-Length: {len(payload)}\r\n".encode()


def sized(cap: int, key: str, value: Any) -> bytes:
    """A JSON object of exactly ``cap`` bytes that names ``key``."""
    start = json.dumps({key: value, "pad": ""}).encode()
    return start[:-2] + b"x" * (cap - len(start)) + start[-2:]


DOCUMENT = {"data": [], "jobId": 7, "runId": "r-7", "x": "t-1"}
RECORD = {"__typename": "Run", "runId": "r-7", "status": "STARTED", "jobName": "record_load_job", "tags": [{"key": "p4_host_token", "value": "t-1"}]}


def graphql_sized(size: int | None) -> bytes:
    """A whole reply of the web server about the run ``r-7``, of exactly ``size`` bytes (its tags fill it), or of its own size for None."""
    document: dict[str, Any] = {"data": {"runOrError": {**RECORD, "tags": list(RECORD["tags"])}}}
    if size is None:
        return json.dumps(document).encode()
    tags = document["data"]["runOrError"]["tags"]
    length = len(json.dumps(document))
    while size - length > 1100:
        tag = {"key": f"k{len(tags)}", "value": "v" * 1000}
        tags.append(tag)
        length += len(json.dumps(tag)) + 2
    last = {"key": "last", "value": ""}
    last["value"] = "v" * (size - length - len(json.dumps(last)) - 2)
    tags.append(last)
    raw = json.dumps(document).encode()
    assert len(raw) == size, (len(raw), size)  # noqa: S101
    return raw


def client_sized(size: int | None) -> bytes:
    return json.dumps(DOCUMENT).encode() if size is None else sized(size, "jobId", 7)


def page_sized(size: int | None) -> bytes:
    """A whole page of the Airbyte client's workspaces (the declared answer of ``GET /workspaces``), of exactly ``size`` bytes (spaces fill it)."""
    raw = json.dumps({"data": [], "next": "", "previous": "t-1"}).encode()
    return raw if size is None else raw[:-1] + b" " * (size - len(raw)) + raw[-1:]


def forms(cap: int, body_of: Callable[[int | None], bytes] = client_sized) -> list[tuple[str, bytes, bool]]:
    """The reply forms for a client of byte cap ``cap``: the name, the bytes and whether the reply is whole. ``body_of`` gives a whole body of the client's
    form, of exactly the size that it is given."""
    payload = body_of(None)
    at_cap = body_of(cap)
    over = body_of(cap + 1)
    return [
        ("length", reply(payload, length(payload)), True),
        ("chunked", reply(payload, b"Transfer-Encoding: chunked\r\n", chunked(payload)), True),
        ("two equal lengths", reply(payload, length(payload) + length(payload)), False),
        ("two lengths", reply(payload, length(payload) + f"Content-Length: {len(payload) + 5}\r\n".encode()), False),
        ("length and chunked", reply(payload, length(payload) + b"Transfer-Encoding: chunked\r\n", chunked(payload)), False),
        ("another coding", reply(payload, b"Transfer-Encoding: gzip, chunked\r\n", chunked(payload)), False),
        ("close delimited", reply(payload, b"Connection: close\r\n"), False),
        ("no last chunk", reply(payload, b"Transfer-Encoding: chunked\r\n", chunked(payload, b"")), False),
        ("no trailer end", reply(payload, b"Transfer-Encoding: chunked\r\n", chunked(payload, b"0\r\n")), False),
        ("chunk without its CRLF", reply(payload, b"Transfer-Encoding: chunked\r\n", f"{len(payload):x}\r\n".encode() + payload + b"0\r\n\r\n"), False),
        ("short length", reply(payload, f"Content-Length: {len(payload) + 5}\r\n".encode()), False),
        ("at the cap", reply(at_cap, length(at_cap)), True),
        ("chunked at the cap", reply(at_cap, b"Transfer-Encoding: chunked\r\n", chunked(at_cap)), True),
        ("over the cap", reply(over, length(over)), False),
        ("chunked over the cap", reply(over, b"Transfer-Encoding: chunked\r\n", chunked(over)), False),
        ("not utf-8", reply(bad := payload.replace(b"t-1", b"t-\xff"), length(bad)), False),
    ]


def stood_in(raw: bytes) -> Any:
    return mock.patch.object(http.client, "HTTPConnection", side_effect=lambda *_a, **_k: Connection(raw))


def run_helper(script: str, argv: list[str], stdin: str, raw: bytes) -> tuple[int, str, str]:
    """Run a host helper's text as the host runs it, with only its HTTP socket stood in: its exit code and its two streams."""
    out, err = io.StringIO(), io.StringIO()
    code = 0
    with (
        stood_in(raw),
        mock.patch.object(sys, "argv", ["-c", *argv]),
        mock.patch.object(sys, "stdin", io.StringIO(stdin)),
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
    ):
        try:
            exec(compile(script, "<host helper>", "exec"), {"__name__": "__main__"})  # noqa: S102
        except SystemExit as stopped:
            code = int(stopped.code or 0)
        except Exception:  # noqa: BLE001
            code = 99
    return code, out.getvalue(), err.getvalue()


class WireReaderTest(unittest.TestCase):
    def check(self, cap: int, read: Callable[[bytes], bool], body_of: Callable[[int | None], bytes] = client_sized) -> None:
        for name, raw, whole in forms(cap, body_of):
            with self.subTest(name):
                self.assertEqual(whole, read(raw))

    def test_the_airbyte_client_reads_only_whole_replies_and_a_refused_one_names_the_run_wide_marker_alone(self) -> None:
        named: list[tuple[set[int], bool]] = []
        client = HttpAirbyteApi(ORIGIN, "client", "placeholder")
        client.token = STAND_IN_BEARER
        client.observer = lambda found, refused: named.append((set(found), refused))

        def read(raw: bytes) -> bool:
            named.clear()
            with stood_in(raw):
                try:
                    client.call("GET", "/workspaces")
                except AirbyteError:
                    self.assertEqual(({UNSURE_JOB}, {True}), (set().union(*(found for found, _ in named)), {refused for _, refused in named}))
                    return False
            return True

        self.check(AIRBYTE_CAP, read, page_sized)

    def test_the_nessie_client_reads_only_whole_replies(self) -> None:
        def read(raw: bytes) -> bool:
            with stood_in(raw):
                try:
                    NessieClient(NESSIE_URL).config()
                except NessieError:
                    return False
            return True

        self.check(NESSIE_CAP, read)

    def test_the_tag_client_reads_only_whole_replies(self) -> None:
        def read(raw: bytes) -> bool:
            with stood_in(raw):
                try:
                    TagClient(NESSIE_URL).config()
                except NessieError:
                    return False
            return True

        self.check(NESSIE_CAP, read)


def header_defect(payload: bytes) -> bytes:
    """A reply whose framing is whole but whose header block holds a line without a colon after its length, which urllib3 refuses as unparsed headers."""
    return reply(payload, length(payload) + b"No colon here\r\n")


def status_line(word: str, payload: bytes) -> bytes:
    """A reply whose status line holds ``word`` where the three digits of the status go, framed whole by its length."""
    return f"HTTP/1.1 {word} Local\r\n".encode() + length(payload) + b"\r\n" + payload


# Status words that http.client reads as a number but that are not exactly three ASCII digits after one space: each is no whole reply.
PADDED = {
    "a leading zero": "0{}",
    "a sign": "+{}",
    "an underscore": "{0}_{1}",
    "two spaces": " {}",
    "a tab": "\t{}",
}


def padded(form: str, status: int) -> str:
    text = str(status)
    return form.format(text[:1], text[1:]) if "{0}" in form else form.format(text)


def cut(payload: bytes) -> bytes:
    """A reply whose length promises more than its body holds: refused as short, with ``payload`` as the bytes that came."""
    return f"HTTP/1.1 200 Local\r\nContent-Length: {len(payload) + 50}\r\n\r\n".encode() + payload


# A whole answer of Nessie for the reference ``work``, which a client that let its status through would read, and two refusals that it would take.
VALID_REFERENCE = b'{"reference":{"type":"BRANCH","name":"work","hash":"' + b"a" * 64 + b'"}}'
NOT_FOUND = b'{"errorCode": "REFERENCE_NOT_FOUND", "message": "m"}'
CONFLICT = b'{"errorCode": "REFERENCE_CONFLICT", "message": "m"}'


class CallerResponseClassTest(unittest.TestCase):
    """The join of the ingestion lane into integrate/phase-2: the exchange reads each reply as ``wire.StrictResponse`` on top of the response class that
    the caller set on the connection (the exact-framing rule of ``scripts.exact_framing``), and a connection that an earlier exchange used still reads."""

    def test_the_callers_response_class_still_reads_the_reply(self) -> None:
        began: list[bool] = []

        class Caller(http.client.HTTPResponse):
            def begin(self) -> None:
                began.append(True)
                super().begin()

        connection = Connection(reply(b"{}", length(b"{}")))
        connection.response_class = Caller  # type: ignore[attr-defined]
        self.assertEqual((200, "{}"), wire.exchange(connection, "GET", "/", None, {}, 100))  # type: ignore[arg-type]
        self.assertEqual([True], began)

    def test_a_second_exchange_on_the_same_connection_reads_its_reply(self) -> None:
        connection = Connection(reply(b"{}", length(b"{}")))
        for _ in range(2):
            self.assertEqual((200, "{}"), wire.exchange(connection, "GET", "/", None, {}, 100))  # type: ignore[arg-type]


class StatusLineTest(unittest.TestCase):
    """Round 16: a status is whole only as exactly three ASCII digits after one space; any other form that http.client takes (a leading zero, a sign, an
    underscore, more space) is a reply that is not whole, for every client and both host helpers, and the IDs of what came stay named."""

    def test_the_airbyte_client_refuses_a_padded_status_and_names_the_jobs_of_the_reply(self) -> None:
        named: list[tuple[set[int], bool]] = []
        client = HttpAirbyteApi(ORIGIN, "client", "placeholder")
        client.token = STAND_IN_BEARER
        client.observer = lambda found, refused: named.append((set(found), refused))
        for name, form in PADDED.items():
            for status in (200, 401):
                with self.subTest(name, status=status), stood_in(status_line(padded(form, status), client_sized(None))):
                    named.clear()
                    with self.assertRaises(ReplyRefused) as caught:
                        client.call("POST", "/jobs", {"connectionId": "c"})
                    self.assertIs(airbyte_api.ReplyRefused, type(caught.exception))
                    self.assertEqual((UNSURE_JOB,), caught.exception.named)
                    self.assertEqual({UNSURE_JOB}, set().union(*(found for found, refused in named if refused)))

    def test_the_nessie_and_tag_clients_refuse_a_padded_status_as_no_whole_refusal(self) -> None:
        # Round 17: the 2xx fixture is a valid reference, so a client that let a padded status through would answer with the branch and fail here.
        for name, form in PADDED.items():
            for status, body in ((200, VALID_REFERENCE), (404, NOT_FOUND), (409, CONFLICT)):
                for client in (NessieClient(NESSIE_URL), TagClient(NESSIE_URL)):
                    with self.subTest(name, status=status, client=type(client).__name__), stood_in(status_line(padded(form, status), body)):
                        with self.assertRaises(NessieError) as caught:
                            client.reference("work")
                        self.assertIs(NessieError, type(caught.exception))
                        self.assertEqual((None, False), (caught.exception.status, absent(caught.exception, REFERENCE_NOT_FOUND)))

    def test_the_nessie_host_helper_refuses_a_padded_status(self) -> None:
        for name, form in PADDED.items():
            for status, body in ((200, VALID_REFERENCE), (404, NOT_FOUND), (409, CONFLICT)):
                with self.subTest(name, status=status), self.assertRaises(NessieError) as caught:
                    HostNessieAnswerTest.host_client(status_line(padded(form, status), body)).reference("work")
                self.assertIs(NessieError, type(caught.exception))
                self.assertEqual((None, False), (caught.exception.status, absent(caught.exception, REFERENCE_NOT_FOUND)))

    def test_control_the_valid_reference_fixture_is_read_with_a_status_of_three_digits_by_every_nessie_client(self) -> None:
        raw = status_line("200", VALID_REFERENCE)
        for client in (NessieClient(NESSIE_URL), TagClient(NESSIE_URL)):
            with self.subTest(type(client).__name__), stood_in(raw):
                self.assertEqual("work", client.reference("work").name)
        self.assertEqual("work", HostNessieAnswerTest.host_client(raw).reference("work").name)

    def test_control_every_client_reads_a_status_of_three_digits_with_or_without_its_reason(self) -> None:
        body = page_sized(None)
        for line in (b"HTTP/1.1 200 Local\r\n", b"HTTP/1.1 200\r\n", b"HTTP/1.1 200 \r\n"):
            with self.subTest(line=line), stood_in(line + length(body) + b"\r\n" + body):
                client = HttpAirbyteApi(ORIGIN, "client", "placeholder")
                client.token = STAND_IN_BEARER
                self.assertEqual("t-1", client.call("GET", "/workspaces")["previous"])


def routed(handler: Callable[[str, str], bytes]) -> Any:
    """Every connection of a client answers what ``handler`` gives for the request's method and target."""

    class RoutedConnection(Connection):
        def request(self, method: str, _target: str, *args: Any, **kwargs: Any) -> None:
            self.raw = handler(method, _target)
            super().request(method, _target, *args, **kwargs)

    return mock.patch.object(http.client, "HTTPConnection", side_effect=lambda *_a, **_k: RoutedConnection(b""))


class NoSalvageTest(unittest.TestCase):
    """Round 17: no ID is read from a reply that is not whole. Such a reply, and a whole reply that the client refuses whose bytes hold an ID-shaped value
    anywhere (a number or a UUID, in a message, a nested error or a body of another status), puts every job of the run in doubt: the refusal names the
    run-wide marker ``UNSURE_JOB`` alone. A whole refused reply that holds no ID-shaped value names nothing, and only a whole 401 of strict JSON of an
    object that holds no ID-shaped value renews the token and repeats the call."""

    def refused(self, raw: bytes, deadline: Deadline | None = None, connection: Callable[[], Connection] | None = None) -> tuple[set[int], ReplyRefused]:
        """The jobs that a read of job 7 names and its refusal, for a reply of ``raw`` (or of the connection that ``connection`` makes)."""
        named: list[tuple[set[int], bool]] = []
        client = HttpAirbyteApi(ORIGIN, "client", "placeholder")
        client.token = STAND_IN_BEARER
        client.observer = lambda found, refused: named.append((set(found), refused))
        connections = stood_in(raw) if connection is None else mock.patch.object(http.client, "HTTPConnection", side_effect=lambda *_a, **_k: connection())
        with connections, self.assertRaises(ReplyRefused) as caught:
            client.call("GET", "/jobs/7", deadline=deadline)
        self.assertTrue(all(refused for _, refused in named), named)
        return set().union(*(found for found, _ in named)), caught.exception

    def test_a_cut_reply_names_the_run_wide_marker_and_no_job_of_its_bytes(self) -> None:
        for name, payload in (
            ("two jobs, the second one's key cut", b'{"jobId":7,"attempts":[{"jobId":8},{"jobI'),
            ("two whole jobs", b'{"jobId":7,"attempts":[{"jobId":8}],'),
            ("an escaped key", b'{"job\\u0049d":71,'),
            ("JSON inside a message", b'{"message":"{\\"jobId\\":71}","x":'),
            ("text with no ID", b"<html>cut"),
        ):
            with self.subTest(name):
                named, error = self.refused(cut(payload))
                self.assertEqual(({UNSURE_JOB}, (UNSURE_JOB,)), (named, error.named))

    def test_a_reply_cut_in_its_chunks_names_the_run_wide_marker_alone(self) -> None:
        body = chunked(b'{"jobId":7,"attempts":[{"jobI', end=b"") + chunked(b'd":8}]}', end=b"")
        named, _ = self.refused(reply(b"", b"Transfer-Encoding: chunked\r\n", body))
        self.assertEqual({UNSURE_JOB}, named)

    def test_a_whole_refused_reply_whose_bytes_hold_an_id_shaped_value_names_the_run_wide_marker(self) -> None:
        for name, status, body in (
            ("a number in a message of status 404", 404, b'{"message":"job 8 was not found"}'),
            ("a UUID with no digit in a nested error of status 500", 500, b'{"errors":[{"detail":"abcdefab-cdef-abcd-efab-cdefabcdefab"}]}'),
            ("a number in a message of status 200 that is no object", 200, b'["job 8"]'),
            ("a body of status 502 that is not JSON", 502, b"<html>bad gateway</html>"),
        ):
            with self.subTest(name):
                named, error = self.refused(reply(body, length(body), status=status))
                self.assertEqual(({UNSURE_JOB}, (UNSURE_JOB,)), (named, error.named))

    def test_control_a_whole_refused_reply_that_holds_no_id_shaped_value_names_nothing(self) -> None:
        body = b'{"message":"Internal Server Error"}'
        named, error = self.refused(reply(body, length(body), status=500))
        self.assertEqual((set(), (), airbyte_api.ReplyRefused), (named, error.named, type(error)))

    def sends(self, refusal: bytes) -> tuple[list[str], ReplyRefused | None]:
        """A start whose first answer is a 401 of ``refusal``: the routes that were sent, and the refusal that the call raised (None after a repeat)."""
        sent: list[str] = []

        def answer(method: str, target: str) -> bytes:
            route = f"{method} {target.removeprefix('/api/public/v1')}"
            sent.append(route)
            if route == "POST /applications/token":
                body = b'{"access_token":"renewed","token_type":"Bearer","expires_in":900}'
            elif sent.count(route) == 1:
                return reply(refusal, length(refusal), status=401)
            else:
                started = {"jobId": 9, "status": "pending", "jobType": "sync", "startTime": "2026-11-20T00:00:00Z", "connectionId": CONNECTION_ID}
                body = json.dumps(started).encode()
            return reply(body, length(body))

        client = HttpAirbyteApi(ORIGIN, "client", "placeholder")
        client.token = STAND_IN_BEARER
        with routed(answer):
            try:
                client.call("POST", "/jobs", {"connectionId": CONNECTION_ID, "jobType": "sync"})
            except ReplyRefused as error:
                return sent, error
        return sent, None

    def test_a_401_whose_bytes_hold_an_id_shaped_value_is_not_repeated(self) -> None:
        for name, body in (
            ("a job's number", b'{"message":"the token of job 8 expired"}'),
            ("a UUID", b'{"message":"session abcdefab-cdef-abcd-efab-cdefabcdefab"}'),
        ):
            with self.subTest(name):
                sent, error = self.sends(body)
                self.assertEqual(["POST /jobs"], sent)
                self.assertIs(airbyte_api.ReplyRefused, type(error))
                self.assertEqual((UNSURE_JOB,), error.named if error is not None else None)

    def test_control_a_whole_401_that_holds_no_id_shaped_value_renews_the_token_and_repeats_once(self) -> None:
        sent, error = self.sends(b'{"message":"the synthetic token expired"}')
        self.assertEqual((["POST /jobs", "POST /applications/token", "POST /jobs"], None), (sent, error))

    def test_a_cut_reply_of_32_kb_of_escaped_quotes_returns_within_its_deadline(self) -> None:
        # Round 16 Medium 4: the quote scanner took 2.064 s on this reply with a 1 s deadline.
        payload = b'{"message":"' + b'\\"' * 16_000
        started = time.monotonic()
        named, _ = self.refused(cut(payload), Deadline(1.0))
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertEqual({UNSURE_JOB}, named)

    def test_the_scan_for_an_id_shaped_value_stops_at_its_deadline_and_then_answers_that_one_may_be_there(self) -> None:
        raw = b"x" * (8 * wire.SCAN_BYTES)
        reads: list[int] = []

        def expired() -> bool:
            reads.append(1)
            return len(reads) > 2

        self.assertTrue(wire.holds_id(raw, wire.UUID_SHAPE, expired))
        self.assertEqual(3, len(reads))
        self.assertFalse(wire.holds_id(raw, wire.UUID_SHAPE, lambda: False))

    def test_an_id_shaped_value_across_two_scan_windows_is_found(self) -> None:
        uuid = b"0f1e2d3c-4b5a-4978-8a6b-5c4d3e2f1a0b"
        for at in range(wire.SCAN_BYTES - len(uuid), wire.SCAN_BYTES + 1):
            raw = b"x" * at + uuid + b"x" * 10
            self.assertTrue(wire.holds_id(raw, wire.UUID_SHAPE, None), at)

    def test_a_scan_whose_deadline_passes_during_its_last_window_answers_that_an_id_may_be_there(self) -> None:
        # Round 18 Medium: the last window ran past the deadline, found nothing, and the scan answered that no ID was there.
        for size in (0, 10, wire.SCAN_BYTES, 3 * wire.SCAN_BYTES + 5):
            windows = max(1, -(-size // wire.SCAN_BYTES))
            reads: list[int] = []

            def expired(reads: list[int] = reads, windows: int = windows) -> bool:
                reads.append(1)
                return len(reads) > windows

            with self.subTest(size=size):
                self.assertTrue(wire.holds_id(b"x" * size, wire.UUID_SHAPE, expired))
                self.assertEqual(windows + 1, len(reads))
                self.assertFalse(wire.holds_id(b"x" * size, wire.UUID_SHAPE, lambda: False))

    def test_a_reply_whose_headers_time_out_after_its_status_line_names_the_run_wide_marker(self) -> None:
        # Round 18 Medium: a valid status line followed by a header read that timed out was no reply at all, so no job was put in doubt.
        real, shift = time.monotonic, [0.0]

        def spend() -> None:
            shift[0] = 10.0

        for name, deadline, late in (("no deadline", None, False), ("a deadline that the header read spends", Deadline(5.0), True)):
            shift[0] = 0.0
            with self.subTest(name), mock.patch("scripts.deadline.time.monotonic", lambda: real() + shift[0]):
                named, error = self.refused(b"", deadline, partial(HeadersTimeOut, spend=spend))
                self.assertEqual(({UNSURE_JOB}, (UNSURE_JOB,), late), (named, error.named, isinstance(error, airbyte_api.LateReply)))

    def test_a_reply_whose_interim_status_came_before_the_stream_ended_names_the_run_wide_marker(self) -> None:
        # Round 19 Medium: a 100 Continue, a header and the end of the stream was no reply, so no job was put in doubt.
        for raw in (b"HTTP/1.1 100 Continue\r\nX-Synthetic: interim\r\n", b"HTTP/1.1 100 Continue\r\n\r\n", b"HTTP/1.1 100 Continue\r\n"):
            with self.subTest(raw=raw):
                named, error = self.refused(raw)
                self.assertEqual(({UNSURE_JOB}, (UNSURE_JOB,)), (named, error.named))

    def test_control_a_request_whose_status_line_never_came_is_no_reply_and_names_no_job(self) -> None:
        client = HttpAirbyteApi(ORIGIN, "client", "placeholder")
        client.token = STAND_IN_BEARER
        found: list[set[int]] = []
        client.observer = lambda named, _refused: found.append(set(named))
        with mock.patch.object(http.client, "HTTPConnection", side_effect=lambda *_a, **_k: HeadersTimeOut(b"")), self.assertRaises(airbyte_api.NoReply):
            client.call("GET", "/jobs/7")
        self.assertEqual([], found)


class LateLines(io.RawIOBase):
    """A socket's raw stream whose reads after its bytes time out, as a socket with a timeout does when nothing more comes; ``spend`` runs first."""

    def __init__(self, raw: bytes, spend: Callable[[], None]) -> None:
        super().__init__()
        self.data = io.BytesIO(raw)
        self.spend = spend

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        count = self.data.readinto(buffer)
        if not count:
            self.spend()
            raise TimeoutError("timed out")
        return count


class HeadersTimeOut(Connection):
    """A connection whose reply sends a valid status line and one header, and whose next header read times out."""

    def __init__(self, raw: bytes = b"HTTP/1.1 200 OK\r\nContent-Length: 99\r\n", spend: Callable[[], None] = lambda: None) -> None:
        super().__init__(raw)
        self.spend = spend

    def getresponse(self) -> http.client.HTTPResponse:
        stream = io.BufferedReader(LateLines(self.raw, self.spend))
        response_class = getattr(self, "response_class", http.client.HTTPResponse)
        response: http.client.HTTPResponse = response_class(SimpleNamespace(makefile=lambda _mode: stream), method=self.method)  # type: ignore[arg-type]
        try:
            response.begin()
        except Exception:
            # As ``HTTPConnection.getresponse``: a response whose start failed is closed before the error goes on.
            response.close()
            raise
        return response


class Urllib3ReaderTest(unittest.TestCase):
    """The shared reader judges headers with urllib3 2 (2.0.7 on the host's Python 3.12, 2.8.0 in the images), keeps its own refusals on top, and refuses
    to load on another major version of urllib3."""

    def test_the_reader_refuses_to_load_on_another_major_version_of_urllib3(self) -> None:
        # Another major version, a version that is not text (each with the text of the refusal, never an AttributeError) and no version at all.
        absent = object()
        for version in ("1.26.20", "3.0.0", "", None, 2, 2.8, b"2.8.0", ("2", "8"), absent):
            with self.subTest(repr(version)):
                stand_in = types.ModuleType("urllib3")
                stand_in.__dict__.update(urllib3.__dict__)
                stand_in.__dict__["__version__"] = version
                if version is absent:
                    del stand_in.__dict__["__version__"]
                spec = importlib.util.spec_from_file_location("wire_under_test", wire.__file__)
                assert spec is not None and spec.loader is not None  # noqa: S101
                with mock.patch.dict(sys.modules, {"urllib3": stand_in}), self.assertRaises(ImportError) as caught:
                    spec.loader.exec_module(importlib.util.module_from_spec(spec))
                self.assertEqual("scripts.stack.wire runs on urllib3 2 only", str(caught.exception))

    def test_every_client_refuses_a_header_block_that_urllib3_could_not_parse(self) -> None:
        named: list[tuple[set[int], bool]] = []
        airbyte = HttpAirbyteApi(ORIGIN, "client", "placeholder")
        airbyte.token = STAND_IN_BEARER
        airbyte.observer = lambda found, refused: named.append((set(found), refused))
        raw = header_defect(client_sized(None))
        with stood_in(raw), self.assertRaises(AirbyteError):
            airbyte.call("GET", "/workspaces")
        self.assertEqual({UNSURE_JOB}, set().union(*(found for found, refused in named if refused)))
        for name, client in (("nessie", NessieClient(NESSIE_URL)), ("tags", TagClient(NESSIE_URL))):
            with self.subTest(name), stood_in(raw), self.assertRaises(NessieError) as caught:
                client.config()
            self.assertTrue(str(caught.exception).endswith("not whole: headers"))

    def test_the_host_helpers_parse_on_the_hosts_python(self) -> None:
        texts = {"wire": wire.source(), "nessie helper": NESSIE_SCRIPT}
        if present("ingestion_host"):
            texts["graphql helper"] = import_runner("ingestion_host").GRAPHQL_SCRIPT
        for name, text in texts.items():
            with self.subTest(name):
                ast.parse(text, feature_version=(3, 12))


def controlled(seconds: float) -> Deadline:
    """A budget for a test of a reply's form, on a clock that only its own readings move: no reading of a reply depends on the machine's speed, and a wait
    that no reply ever ends still ends, after 200 readings."""
    readings = itertools.count()
    return Deadline(seconds, clock=lambda: next(readings) * seconds / 200)


@unittest.skipUnless(present("ingestion_host"), ABSENT)
class DagsterHelperTest(unittest.TestCase):
    """The runner's GraphQL helper runs on the host as the runner sends it, with the shared reader inside it."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.host = self.module.Host.__new__(self.module.Host)
        self.host.port = 1
        self.streams: list[tuple[int, str, str]] = []

    def exchange(self, raw: bytes, query: str = "") -> tuple[str, Any]:
        limits: list[tuple[list[str], float]] = []

        def run(args: list[str], *, stdin: str, timeout: float, **_options: Any) -> tuple[int, str, str]:
            self.assertEqual(["python3", "-c"], args[:2])
            limits.append((args[3:], timeout))
            answer = run_helper(args[2], args[3:], stdin, raw)
            self.streams.append(answer)
            return answer

        self.host.run = run
        # A direct exchange reads the helper's reply; that only the gate's request can send is tested in test_runner_ingestion_host.
        self.host._sender = lambda: None
        reply: tuple[str, Any] = self.host._graphql_exchange(query or self.module.RUN_QUERY, {"id": "r-7"}, controlled(600.0))
        # The limits that a budget of 600 seconds gives: 60 seconds on the host and 180 for the command here.
        self.assertEqual([(["1", "60"], 180)], limits)
        return reply

    def test_the_helper_reads_only_whole_replies_and_a_refused_one_puts_every_run_in_doubt(self) -> None:
        def read(raw: bytes) -> bool:
            status, document = self.exchange(raw)
            if status == "200":
                return True
            self.assertIsInstance(document, self.module.RefusedReply)
            self.assertEqual(frozenset({self.module.UNNAMED_RUN}), document.named)
            return False

        for name, raw, whole in forms(self.module.GRAPHQL_CAP, graphql_sized):
            with self.subTest(name):
                self.assertEqual(whole, read(raw))
        self.assertTrue(all(err == "" for _, _, err in self.streams))

    def test_the_helper_writes_no_reply_text_to_its_streams(self) -> None:
        record = {"__typename": "Run", "runId": "r-7", "status": "STARTED", "jobName": "record_load_job", "tags": [], "message": MARKER}
        for name, raw in (
            ("an error message", reply(body := json.dumps({"errors": [{"message": MARKER}]}).encode(), length(body))),
            ("a status line", f"{MARKER}\r\n".encode()),
            ("a header", f"HTTP/1.1 200 OK\r\nX-{MARKER}\r\n\r\n".encode()),
            ("a field that is not read", reply(body := json.dumps({"data": {"runOrError": record}}).encode(), length(body))),
            ("a run ID of another form", reply(body := json.dumps({"data": {"runOrError": {**record, "runId": f"{MARKER} x"}}}).encode(), length(body))),
            ("a typename of another form", reply(body := json.dumps({"data": {"runOrError": {**record, "__typename": MARKER}}}).encode(), length(body))),
        ):
            with self.subTest(name):
                self.streams.clear()
                self.exchange(raw)
                code, out, err = self.streams[0]
                self.assertEqual("", err)
                self.assertNotIn(MARKER, out)
                self.assertIn(code, (0, 1))

    def test_an_object_with_a_key_outside_its_schema_or_a_field_that_no_query_asks_is_refused_and_is_no_record(self) -> None:
        row = {"runId": "r-7", "status": "STARTED", "jobName": "record_load_job", "tags": [{"key": "p4_host_token", "value": "abcd1234-1"}]}
        cases = (
            ("a Run with a message", {"runOrError": {"__typename": "Run", **row, "message": "synthetic"}}),
            # Clean slate: the lookup by the token is gone, so a listing of runs is a field that no query asks.
            ("a listing of runs", {"runsOrError": {"__typename": "Runs", "results": []}}),
            ("a launch run with another key", {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "r-7", "status": "STARTED"}}}),
            ("a launch success with a message", {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "r-7"}, "message": "x"}}),
            ("an error with a run", {"terminateRun": {"__typename": "TerminateRunFailure", "message": "x", "run": {"runId": "r-7"}}}),
        )
        for name, data in cases:
            with self.subTest(name):
                body = json.dumps({"data": data}).encode()
                self.streams.clear()
                status, _ = self.exchange(reply(body, length(body)))
                code, out, err = self.streams[0]
                self.assertEqual((1, "refused", "", ""), (code, out.partition("\n")[0], err, status))
        body = json.dumps({"data": cases[0][1]}).encode()
        self.assertIsNone(self.read_record(reply(body, length(body))))

    def refused_naming(self, data: dict[str, Any], status_code: int = 200, top: dict[str, Any] | None = None) -> frozenset[str]:
        """The run IDs that the runner keeps as named from a reply of ``data`` (with the top-level fields ``top``) that the helper must refuse, after the
        refusal is checked."""
        body = json.dumps({**(top or {}), "data": data}).encode()
        self.streams.clear()
        status, document = self.exchange(reply(body, length(body), status=status_code))
        code, out, err = self.streams[0]
        self.assertEqual((1, "refused", "", ""), (code, out.partition("\n")[0], err, status))
        self.assertIsInstance(document, self.module.RefusedReply)
        named: frozenset[str] = document.named
        return named

    def test_a_field_that_answers_with_a_type_of_another_field_is_refused_and_its_runs_stay_named(self) -> None:
        run = {"runId": "r-7", "status": "STARTED", "jobName": "record_load_job", "tags": []}
        cases = (
            ("runsOrError as a Run", {"runsOrError": {"__typename": "Run", **run}}),
            ("runsOrError as a launch success", {"runsOrError": {"__typename": "LaunchRunSuccess", "run": {"runId": "r-7"}}}),
            ("launchRun as a Run", {"launchRun": {"__typename": "Run", **run}}),
            ("launchRun as a termination", {"launchRun": {"__typename": "TerminateRunSuccess", "run": {"runId": "r-7"}}}),
            ("runOrError as a launch success", {"runOrError": {"__typename": "LaunchRunSuccess", "run": {"runId": "r-7"}}}),
            ("terminateRun as a launch success", {"terminateRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "r-7"}}}),
        )
        for name, data in cases:
            with self.subTest(name):
                self.assertEqual(frozenset({self.module.UNNAMED_RUN}), self.refused_naming(data))

    def test_a_launch_whose_config_errors_name_a_run_is_refused_and_the_run_stays_named(self) -> None:
        for name, errors in (
            ("a run ID beside the message", [{"message": "synthetic", "runId": "r-9"}]),
            ("a run ID inside the message", [{"message": {"runId": "r-9"}}]),
            ("errors that are one object", {"runId": "r-9"}),
        ):
            with self.subTest(name):
                named = self.refused_naming({"launchRun": {"__typename": "RunConfigValidationInvalid", "errors": errors}})
                self.assertEqual(frozenset({self.module.UNNAMED_RUN}), named)

    def test_control_a_launch_refused_for_its_config_reaches_the_runner_without_its_messages(self) -> None:
        body = json.dumps({"data": {"launchRun": {"__typename": "RunConfigValidationInvalid", "errors": [{"message": MARKER}]}}}).encode()
        self.streams.clear()
        self.assertEqual(
            ("200", {"data": {"launchRun": {"__typename": "RunConfigValidationInvalid"}}}), self.exchange(reply(body, length(body)), self.module.LAUNCH)
        )
        self.assertNotIn(MARKER, self.streams[0][1])

    def test_control_a_whole_record_of_the_launchs_run_is_read(self) -> None:
        self.assertEqual("r-7", (self.read_record(reply(RUN_RECORD, length(RUN_RECORD))) or {}).get("runId"))

    def read_record(self, raw: bytes) -> dict[str, Any] | None:
        """A read of the record of the launch's run ``r-7`` through the runner's gate, with the helper reading ``raw``: a read that is not whole is None,
        and the command is then not clean."""
        self.exchange(raw)
        gate = self.module.CommandGate(host=self.host)
        attempt = self.module.LaunchAttempt("record_load_job", "abcd1234-1")
        # The test seeds the gate's attempt by its private name: only a launch keeps one in the runner.
        gate._attempts[attempt.token] = attempt
        try:
            found: dict[str, Any] = in_step(gate, partial(gate.record, attempt, "r-7", controlled(30.0)))
        except self.module.NotClean:
            self.assertFalse(gate.clean)
            return None
        return found

    def test_an_error_whose_bytes_name_a_run_anywhere_puts_every_run_in_doubt(self) -> None:
        # Round 16 High 1 among them: a launch reply that names a run of Dagster's form in a top-level error or in an error of status 500.
        uuid = "0f1e2d3c-4b5a-4978-8a6b-5c4d3e2f1a0b"
        message = f"Run {uuid} started before the synthetic launch callback failed."
        for name, data, status, top in (
            ("a message that is an object", {"launchRun": {"__typename": "PythonError", "message": {"runId": "r-9"}}}, 200, None),
            (
                "an object message with a number that is not finite",
                {"launchRun": {"__typename": "PythonError", "message": {"runId": "r-9", "n": 1e500}}},
                200,
                None,
            ),
            ("a message that holds JSON", {"launchRun": {"__typename": "PythonError", "message": '{"runId": "r-9"}'}}, 200, None),
            ("a message with a run of Dagster's form", {"launchRun": {"__typename": "PythonError", "message": f"run {uuid} failed"}}, 200, None),
            ("a refusal that names the asked run", {"runOrError": {"__typename": "RunNotFoundError", "message": "Run r-7 could not be found."}}, 200, None),
            ("a refusal whose message holds JSON", {"terminateRun": {"__typename": "TerminateRunFailure", "message": 'x {"runId":"r-9"} y'}}, 200, None),
            ("a run of Dagster's form in a top-level error", {"launchRun": None}, 200, {"errors": [{"message": message}]}),
            ("a run of Dagster's form in an error of status 500", {"launchRun": {"__typename": "PythonError", "message": message}}, 500, None),
        ):
            with self.subTest(name):
                self.assertEqual(frozenset({self.module.UNNAMED_RUN}), self.refused_naming(data, status, top))

    def test_a_run_of_dagsters_form_spelled_with_json_escapes_in_a_refused_reply_puts_every_run_in_doubt(self) -> None:
        body = b'{"data":{"launchRun":{"__typename":"PythonError","message":"run 0f1e2d3c\\u002d4b5a-4978-8a6b-5c4d3e2f1a0b failed"}}}'
        status, document = self.exchange(reply(body, length(body), status=500))
        self.assertEqual(("", frozenset({self.module.UNNAMED_RUN})), (status, getattr(document, "named", None)))

    def test_a_whole_reply_with_a_number_that_is_not_finite_is_not_whole_and_puts_every_run_in_doubt(self) -> None:
        # The only difference from the control below is the number: a body that strict JSON cannot read is not whole, whatever else it holds.
        for number in (b"1e500", b"NaN", b"-Infinity"):
            body = b'{"data":{"runsOrError":{"__typename":"Runs","results":[]}},"n":' + number + b"}"
            with self.subTest(number=number):
                status, document = self.exchange(reply(body, length(body)))
                self.assertEqual(("", frozenset({self.module.UNNAMED_RUN})), (status, getattr(document, "named", None)))

    def test_control_a_whole_reply_with_a_finite_number_outside_its_schema_is_refused_and_names_no_run(self) -> None:
        # Round 20 (rule I28): the refusal names no run, and it is still a refusal (no lost reply), which the gate's request hold holds.
        body = b'{"data":{"runsOrError":{"__typename":"Runs","results":[]}},"n":1}'
        self.streams.clear()
        status, document = self.exchange(reply(body, length(body)))
        self.assertEqual(("", frozenset()), (status, getattr(document, "named", None)))
        self.assertEqual((1, "refused\n[]"), self.streams[0][:2])

    def launch_flow(self, first: bytes) -> tuple[bool, int, bool, str]:
        """A launch whose reply is ``first`` (raw bytes of a whole HTTP reply), then reads that show the launch's run running, through the real helper and
        the runner's gate and cleanup: whether a run was proven, how many terminations were sent, whether the run cleanup passed and what they wrote to
        standard error."""
        uuid = "0f1e2d3c-4b5a-4978-8a6b-5c4d3e2f1a0b"
        launch = "abcd1234-1"
        terminations = 0

        def run(args: list[str], *, stdin: str, **_options: Any) -> tuple[int, str, str]:
            nonlocal terminations
            query = json.loads(stdin)["query"]
            info = {
                "runId": uuid,
                "status": "CANCELED" if terminations else "STARTED",
                "jobName": "record_load_job",
                "tags": [{"key": "p4_host_token", "value": launch}],
            }
            if "mutation Launch" in query:
                return run_helper(args[2], args[3:], stdin, first)
            data: dict[str, Any]
            if "query Run" in query:
                data = {"runOrError": {"__typename": "Run", **info}}
            else:
                terminations += 1
                data = {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": uuid}}}
            body = json.dumps({"data": data}).encode()
            return run_helper(args[2], args[3:], stdin, reply(body, length(body)))

        self.host.run = run
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory())), "abcd1234")
        gate = self.module.CommandGate(registry, host=self.host)
        # The test seeds the cleanup's deadline by its private name, so that it is short.
        gate._cleanup = controlled(2.0)
        attempt = self.module.LaunchAttempt("record_load_job", launch)
        attempt.entry = registry.add(run_registry.DAGSTER_LAUNCH, launch)
        # The stand-in host command marks nothing at launch, so the test seeds the gate's attempt by its private name, as the launch's mark does.
        gate._attempts[launch] = attempt
        context = SimpleNamespace(evidence=gate, registry=registry, record=self.module.new_record("synthetic"))
        with contextlib.redirect_stderr(io.StringIO()) as err:
            try:
                proved = bool(in_step(gate, partial(gate.launch, attempt, "record_load_job", {}, controlled(2.0))))
            except self.module.NotClean:
                proved = False
            # The capability structure: a gated step of a command that is not clean never runs, so its cleanup sends nothing and fails.
            passed = bool(in_step(gate, partial(self.module.end_dagster_runs, context))) if gate.clean else False
        return proved, terminations, passed, err.getvalue()

    def test_a_launch_reply_that_names_its_run_in_an_error_proves_no_run_and_the_cleanup_fails_and_terminates_nothing(self) -> None:
        # Round 16 High 1: the UUID in a top-level error or in an error of status 500 was dropped, a matching lookup proved the run and it was terminated.
        # Clean slate: the reply is not accepted, so the command sends nothing more and its fixed notice (``execute``) asks for the run to be ended by hand.
        message = "Run 0f1e2d3c-4b5a-4978-8a6b-5c4d3e2f1a0b started before the synthetic launch callback failed."
        for name, status, document in (
            ("a top-level error", 200, {"errors": [{"message": message}], "data": {"launchRun": None}}),
            ("an error of status 500", 500, {"data": {"launchRun": {"__typename": "PythonError", "message": message}}}),
        ):
            with self.subTest(name):
                body = json.dumps(document).encode()
                proved, terminations, runs, err = self.launch_flow(reply(body, length(body), status=status))
                self.assertEqual((False, 0, False, ""), (proved, terminations, runs, err))

    def test_control_a_whole_launch_reply_proves_its_run_and_the_cleanup_terminates_it(self) -> None:
        document = {"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "0f1e2d3c-4b5a-4978-8a6b-5c4d3e2f1a0b"}}}}
        body = json.dumps(document).encode()
        proved, terminations, runs, _ = self.launch_flow(reply(body, length(body)))
        self.assertEqual((True, 1, True), (proved, terminations, runs))

    def test_a_padded_status_is_refused_and_is_no_record(self) -> None:
        for name, form in PADDED.items():
            with self.subTest(name):
                self.assertIsNone(self.read_record(status_line(padded(form, 200), RUN_RECORD)))

    def test_a_cut_reply_names_no_run_of_its_bytes_and_puts_every_run_in_doubt(self) -> None:
        for name, payload in (
            ("nested with no space", b'{"data":{"launchRun":{"__typename":"LaunchRunSuccess","run":{"runId":"r-9",'),
            ("an escaped key", b'{"data":{"launchRun":{"__typename":"LaunchRunSuccess","run":{"run\\u0049d":"r-9",'),
            ("a run ID the end cuts", b'{"data":{"launchRun":{"__typename":"LaunchRunSuccess","run":{"runId":"r-9'),
            ("text with no run", b"<html>cut"),
        ):
            with self.subTest(name):
                status, document = self.exchange(cut(payload))
                self.assertIsInstance(document, self.module.RefusedReply)
                self.assertEqual(frozenset({self.module.UNNAMED_RUN}), document.named)

    def test_control_an_error_whose_message_names_no_run_reaches_the_runner_without_its_message(self) -> None:
        body = json.dumps({"data": {"launchRun": {"__typename": "PythonError", "message": MARKER}}}).encode()
        self.streams.clear()
        self.assertEqual(("200", {"data": {"launchRun": {"__typename": "PythonError"}}}), self.exchange(reply(body, length(body)), self.module.LAUNCH))
        self.assertNotIn(MARKER, self.streams[0][1])

    def test_a_whole_reply_reaches_the_runner_with_the_fields_it_reads(self) -> None:
        tags = [{"key": "p4_host_token", "value": "t-1"}, {"key": "surgical_risk/records/load_branch", "value": "load_x"}]
        record = {"__typename": "Run", "runId": "r-7", "status": "SUCCESS", "jobName": "record_load_job", "tags": tags}
        body = json.dumps({"data": {"runOrError": record}}).encode()
        self.assertEqual(("200", {"data": {"runOrError": record}}), self.exchange(reply(body, length(body))))


@unittest.skipUnless(present("ingestion_host"), ABSENT)
class NessieHelperTest(unittest.TestCase):
    """The runner's Nessie helper (``ExecNessie``) runs on the host as the runner sends it, with the shared reader inside it, and its answer reaches the
    Nessie client: only a whole reply is data, and the helper's streams hold only fixed words and strict JSON."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.host = self.module.Host.__new__(self.module.Host)
        self.streams: list[tuple[int, str, str]] = []
        self.sent: list[tuple[list[str], str]] = []

    def client(self, raw: bytes) -> NessieClient:
        def run(args: list[str], *, stdin: str, **_options: Any) -> tuple[int, str, str]:
            self.assertEqual(["python3", "-c"], args[:2])
            self.sent.append((args[3:], stdin))
            answer = run_helper(args[2], args[3:], stdin, raw)
            self.streams.append(answer)
            return answer

        self.host.run = run
        client: NessieClient = self.module.ExecNessie(self.host)
        return client

    def test_the_helper_reads_only_whole_replies(self) -> None:
        def read(raw: bytes) -> bool:
            try:
                self.client(raw).config()
            except NessieError:
                return False
            return True

        for name, raw, whole in forms(NESSIE_CAP):
            with self.subTest(name):
                self.assertEqual(whole, read(raw))
        self.assertTrue(all(err == "" for _, _, err in self.streams))

    def test_the_helper_sends_the_call_to_nessies_port_on_the_hosts_loopback_with_the_body_on_its_input(self) -> None:
        body = json.dumps({"reference": {"type": "BRANCH", "name": "work", "hash": "a" * 64}}).encode()
        self.client(reply(body, length(body))).request("POST", "/trees", {"name": "work"})
        ((argv, stdin),) = self.sent
        self.assertEqual([NESSIE_HOST_PORT, "POST", "/api/v2/trees", '["reference"]'], [argv[0], *argv[2:]])
        self.assertEqual('{"name": "work"}', stdin)

    def test_a_refusal_of_nessie_keeps_its_status_and_code_and_a_body_that_is_not_json_gives_no_code(self) -> None:
        refusal = json.dumps({"errorCode": "REFERENCE_NOT_FOUND", "message": MARKER}).encode()
        with self.assertRaises(NessieError) as caught:
            self.client(reply(refusal, length(refusal), status=404)).reference("work")
        self.assertEqual((404, "REFERENCE_NOT_FOUND"), (caught.exception.status, caught.exception.error_code))
        page = f"<html>{MARKER}</html>".encode()
        with self.assertRaises(NessieError) as caught:
            self.client(reply(page, length(page), status=404)).reference("work")
        self.assertEqual((404, None), (caught.exception.status, caught.exception.error_code))
        with self.assertRaises(NessieError):
            self.client(reply(page, length(page))).config()

    def test_the_helper_writes_no_reply_text_that_is_not_strict_json_to_its_streams(self) -> None:
        for name, raw in (
            ("a body that is not JSON", reply(page := f"<html>{MARKER}</html>".encode(), length(page), status=500)),
            ("a status line", f"{MARKER}\r\n".encode()),
            ("a header", f"HTTP/1.1 200 OK\r\nX-{MARKER}\r\n\r\n".encode()),
            ("a short body", reply(page, f"Content-Length: {len(page) + 5}\r\n".encode())),
        ):
            with self.subTest(name):
                self.streams.clear()
                with contextlib.suppress(NessieError):
                    self.client(raw).config()
                code, out, err = self.streams[0]
                self.assertEqual("", err)
                self.assertNotIn(MARKER, out)
                self.assertIn(code, (0, 1))

    def test_an_answer_of_the_helper_that_is_not_of_its_forms_is_no_reply(self) -> None:
        client = self.module.ExecNessie(self.host)
        for code, out in ((0, "200"), (0, " 200\njson\n{}"), (0, "302\njson\n{}"), (1, "refused\nsome text"), (1, f"late\n{MARKER}"), (255, ""), (0, "")):
            with self.subTest(code=code, out=out):
                self.host.run = lambda *_a, _code=code, _out=out, **_k: (_code, _out, "")
                with self.assertRaises(NessieError) as caught:
                    client.config()
                self.assertNotIn(MARKER, str(caught.exception))


def host_command(answers: list[tuple[list[str], str, tuple[int, str, str]]], raw: bytes) -> Callable[..., tuple[int, str, str]]:
    """A host that runs every command as the host helper with only its HTTP socket stood in, and keeps each command line, input and answer."""

    def run(args: list[str], *, stdin: str | None = None, **_options: Any) -> tuple[int, str, str]:
        answer = run_helper(args[2], args[3:], stdin or "", raw) if args[1:2] == ["-c"] else (127, "", "")
        answers.append((args, stdin or "", answer))
        return answer

    return run


def in_step(gate: Any, action: Callable[[], Any]) -> Any:
    """Run ``action`` inside a gated step of the runner's gate, as the runner runs every step, and give its own result: its code reaches the host only
    through the gate."""
    result: list[Any] = []

    def step() -> bool:
        result.append(action())
        return True

    gate.run_step(gate.gated(step))
    return result[0]


def runner_clients(answers: list[tuple[list[str], str, tuple[int, str, str]]], raw: bytes) -> dict[str, NessieClient]:
    """The Nessie client that each present runner uses for a host whose Nessie port only the host can reach, on a host that runs ``host_command``."""
    run = host_command(answers, raw)
    clients: dict[str, NessieClient] = {}
    if present("ingestion_host"):
        module = import_runner("ingestion_host")
        host = module.Host.__new__(module.Host)
        host.run = run
        clients["ingestion_host"] = module.ExecNessie(host)
    if present("catalog_proof"):
        module = import_runner("catalog_proof")
        target = SimpleNamespace(run=run, python="python3")
        clients["catalog_proof"] = module.ExecNessie(SimpleNamespace(target=target, compose=["docker", "compose"]))
    if present("stack_nessie"):
        module = import_runner("stack_nessie")
        target = SimpleNamespace(read=lambda args, **options: run(args, **options)[:2], python="python3")
        clients["stack_nessie"] = module.ExecClient(SimpleNamespace(target=target, compose=["docker", "compose"]))
    return clients


@unittest.skipUnless(present("ingestion_host") and present("catalog_proof") and present("stack_nessie"), ABSENT)
class RunnerNessieHelperTest(unittest.TestCase):
    """The ingestion runner, the catalog proof and the Nessie stack runner reach a host's Nessie through one tracked host helper (``NESSIE_SCRIPT``), run
    with the host's Python against Nessie's port on the host's loopback address: no runner reads Nessie with ``curl`` inside the container. Each one reads
    the table of reply forms with the same verdicts, and the helper's streams carry no reply text."""

    def test_every_runner_sends_each_call_as_the_one_host_helper_to_nessies_loopback_port(self) -> None:
        answers: list[tuple[list[str], str, tuple[int, str, str]]] = []
        body = json.dumps({"reference": {"type": "BRANCH", "name": "work", "hash": "a" * 64}}).encode()
        scripts = set()
        for name, client in runner_clients(answers, reply(body, length(body))).items():
            with self.subTest(name):
                answers.clear()
                client.request("POST", "/trees", {"name": "work"})
                ((args, stdin, _),) = answers
                self.assertEqual((["python3", "-c"], ["19120", "POST", "/api/v2/trees", '["reference"]']), (args[:2], [args[3], *args[5:]]))
                self.assertEqual('{"name": "work"}', stdin)
                scripts.add(args[2])
        self.assertEqual(1, len(scripts))

    def test_every_runner_reads_only_whole_replies_and_its_helper_writes_no_reply_text(self) -> None:
        for form, raw, whole in [
            *forms(NESSIE_CAP),
            ("a body that is not JSON", reply(page := f"<html>{MARKER}</html>".encode(), length(page), status=500), False),
        ]:
            answers: list[tuple[list[str], str, tuple[int, str, str]]] = []
            for name, client in runner_clients(answers, raw).items():
                with self.subTest(form=form, runner=name):
                    answers.clear()
                    try:
                        client.config()
                        read = True
                    except NessieError as error:
                        self.assertNotIn(MARKER, str(error))
                        read = False
                    self.assertEqual(whole, read)
                    ((_, _, (code, out, err)),) = answers
                    self.assertEqual(("", False), (err, MARKER in out))
                    self.assertIn(code, (0, 1))

    def answers_of(self, raw: bytes, call: Callable[[NessieClient], Any]) -> dict[str, tuple[Any, list[tuple[list[str], str, tuple[int, str, str]]]]]:
        """For each runner: what ``call`` gave (its result or its ``NessieError``) and the commands that its host ran, on a host whose Nessie replies
        ``raw``."""
        found: dict[str, tuple[Any, list[tuple[list[str], str, tuple[int, str, str]]]]] = {}
        answers: list[tuple[list[str], str, tuple[int, str, str]]] = []
        for name, client in runner_clients(answers, raw).items():
            answers.clear()
            try:
                result: Any = call(client)
            except NessieError as error:
                result = error
            found[name] = (result, list(answers))
        return found

    def test_the_helper_writes_only_the_fields_that_the_call_reads(self) -> None:
        hashed = "a" * 64
        document = {"reference": {"type": "BRANCH", "name": "work", "hash": hashed, "metadata": {"note": MARKER}}, "note": MARKER}
        body = json.dumps(document).encode()
        for name, (result, answers) in self.answers_of(reply(body, length(body)), lambda client: client.reference("work")).items():
            with self.subTest(name):
                ((_, _, (code, out, err)),) = answers
                self.assertEqual((0, "", False), (code, err, MARKER in out))
                self.assertEqual(f'200\njson\n{{"reference": {{"type": "BRANCH", "name": "work", "hash": "{hashed}"}}}}', out)
                self.assertEqual(("BRANCH", "work", hashed), (result.kind, result.name, result.hash))

    def test_a_page_of_history_keeps_only_each_commits_hash_writers_manifest_line_and_parent(self) -> None:
        line = "records-manifest: " + "b" * 64
        meta = {"hash": "c" * 64, "message": f"merge {MARKER}\n{line}\n{MARKER}", "author": MARKER, "allProperties": {"app-id": ["record_load"], "x": [MARKER]}}
        plain = {"hash": "d" * 64, "message": f"create namespace {MARKER}", "allProperties": {}}
        body = json.dumps({"logEntries": [{"commitMeta": meta, "parentCommitHash": "e" * 64}, {"commitMeta": plain}], "hasMore": False}).encode()
        read = self.answers_of(reply(body, length(body)), lambda client: client.request("GET", "/trees/main/history", None, {"max-records": "2"}))
        expected = {
            "logEntries": [
                {"commitMeta": {"hash": "c" * 64, "message": line, "allProperties": {"app-id": ["record_load"]}}, "parentCommitHash": "e" * 64},
                {"commitMeta": {"hash": "d" * 64, "message": "", "allProperties": {}}},
            ],
            "hasMore": False,
        }
        for name, (result, answers) in read.items():
            with self.subTest(name):
                ((_, _, (code, out, err)),) = answers
                self.assertEqual((0, "", False, expected), (code, err, MARKER in out, result))

    def test_a_refusal_keeps_its_code_and_a_known_reason_and_no_word_of_its_message(self) -> None:
        body = json.dumps({"errorCode": "REFERENCE_CONFLICT", "message": f"No common ancestor {MARKER}", "status": 409}).encode()
        for name, (error, answers) in self.answers_of(reply(body, length(body), status=409), lambda client: client.reference("work")).items():
            with self.subTest(name):
                ((_, _, (code, out, err)),) = answers
                self.assertEqual((0, "", '409\njson\n{"errorCode": "REFERENCE_CONFLICT", "message": "No common ancestor"}'), (code, err, out))
                self.assertIsInstance(error, NessieError)
                self.assertEqual((409, "REFERENCE_CONFLICT", True), (error.status, error.error_code, str(error).endswith(": No common ancestor")))

    def test_a_field_of_another_form_refuses_the_reply(self) -> None:
        for case, document, status in (
            ("a hash of another form", {"reference": {"type": "BRANCH", "name": "work", "hash": f"x{MARKER}"}}, 200),
            ("a name of another form", {"reference": {"type": "BRANCH", "name": f"{MARKER} x", "hash": "a" * 64}}, 200),
            ("an error code of another form", {"errorCode": f"{MARKER} x", "message": "m"}, 404),
            ("a reply that is no object", ["work"], 200),
        ):
            body = json.dumps(document).encode()
            for name, (error, answers) in self.answers_of(reply(body, length(body), status=status), lambda client: client.reference("work")).items():
                with self.subTest(case=case, runner=name):
                    ((_, _, (code, out, err)),) = answers
                    self.assertEqual((1, "refused\nreply_form", ""), (code, out, err))
                    self.assertIsInstance(error, NessieError)
                    self.assertNotIn(MARKER, str(error))

    def test_a_call_whose_reply_the_helper_does_not_read_is_never_sent(self) -> None:
        body = json.dumps({"logEntries": [{"commitMeta": {"message": MARKER}}]}).encode()
        for name, (error, answers) in self.answers_of(reply(body, length(body)), lambda client: client.request("GET", "/trees/work/diff/main")).items():
            with self.subTest(name):
                self.assertEqual([], answers)
                self.assertIsInstance(error, NessieError)


def outcome(client: NessieClient) -> type[NessieError] | None:
    """The exact class of the error that a reference read raises, so a ``NessieConflict`` never passes as a ``NessieError``, or None for a whole answer."""
    try:
        client.request("GET", "/trees/work")
    except NessieError as error:
        return type(error)
    return None


class HostNessieAnswerTest(unittest.TestCase):
    """The tracked client for a host's Nessie (``HostNessie``) reads what Nessie's own client reads: the host helper runs as the host runs it, with only
    its HTTP socket stood in, and the client reads the helper's answer."""

    @staticmethod
    def host_client(raw: bytes) -> NessieClient:
        def command(args: list[str], stdin: str, _seconds: float) -> tuple[int, str]:
            code, out, _ = run_helper(args[2], args[3:], stdin, raw)
            return code, out

        return HostNessie(command, 5.0)

    def test_the_host_client_takes_the_same_statuses_as_a_whole_answer_as_nessies_client(self) -> None:
        body = json.dumps({"reference": {"type": "BRANCH", "name": "work", "hash": "a" * 64}}).encode()

        verdicts = {}
        for status in (200, 201, 202, 204, 206, 299, 301, 304, 400, 404, 409, 500, 503):
            raw = reply(b"", length(b""), status=status) if status in wire.NO_BODY else reply(body, length(body), status=status)
            with self.subTest(status=status):
                with stood_in(raw):
                    direct = outcome(NessieClient(NESSIE_URL))
                verdicts[status] = outcome(self.host_client(raw))
                self.assertEqual(direct, verdicts[status])
        # A read stands on a 200 only (``NessieClient.request``): another success, a partial answer or a redirect is no answer in either client.
        self.assertEqual({200}, {status for status, kind in verdicts.items() if kind is None})
        self.assertEqual({409: NessieConflict}, {status: kind for status, kind in verdicts.items() if kind not in (None, NessieError)})

    def test_a_refusal_that_is_no_strict_json_object_is_an_error_and_no_conflict(self) -> None:
        # Round 15: only a refusal whose body is strict JSON of an object is a conflict. Any other reply of status 409 may follow a call that was done, so its
        # outcome stays unresolved (``NessieError``), as Nessie's own client reads it.
        conflict = b'{"errorCode": "REFERENCE_CONFLICT", "message": "m"}'
        bodies = (b"[]", b"null", b"409", b'"conflict"', b"", b'{"errorCode": "REFERENCE_CONFLICT", "message": NaN}')
        numbers = (b'{"errorCode": "REFERENCE_CONFLICT", "n": Infinity}', b'{"errorCode": "REFERENCE_CONFLICT", "n": -Infinity}')
        large = (b'{"errorCode": "REFERENCE_CONFLICT", "n": 1e500}', b'{"errorCode": "REFERENCE_CONFLICT", "n": [-1e500]}')
        for body, expected in ((conflict, NessieConflict), *((other, NessieError) for other in (*bodies, *numbers, *large))):
            raw = reply(body, length(body), status=409)
            with self.subTest(body=body):
                with stood_in(raw):
                    direct = outcome(NessieClient(NESSIE_URL))
                self.assertEqual((expected, expected), (direct, outcome(self.host_client(raw))))

    def test_a_400_whose_body_is_no_strict_json_object_leaves_the_delete_unresolved_on_both_paths(self) -> None:
        # Round 16: only a whole refusal (strict JSON of an object) is Nessie's word that the reference is not a branch and was left undeleted.
        whole = b'{"errorCode": "BAD_REQUEST", "message": "Expected reference type"}'
        others = (b'{"errorCode":NaN}', b'{"errorCode": "BAD_REQUEST", "n": 1e500}', b"[]", b"null", b"<html>400</html>", b"", b'{"m": 1, "m": 2}')

        def deleted(client: NessieClient) -> tuple[type[Exception], bool]:
            try:
                NessieCatalog(client).delete_branch("work", "a" * 64)
            except LoadError as error:
                return type(error), "not deleted" in str(error)
            return type(None), False  # type: ignore[return-value]

        for body, expected in ((whole, (FixedLoadError, True)), *((other, (CatalogError, False)) for other in others)):
            raw = reply(body, length(body), status=400)
            with self.subTest(body=body):
                with stood_in(raw):
                    direct = deleted(NessieClient(NESSIE_URL))
                self.assertEqual((expected, expected), (direct, deleted(self.host_client(raw))))

    def test_a_commit_that_added_no_contents_is_read_with_null_or_an_empty_list(self) -> None:
        branch = {"type": "BRANCH", "name": "work", "hash": "a" * 64}
        empty: tuple[list[object] | None, ...] = (None, [])
        for added in empty:
            body = json.dumps({"targetBranch": branch, "addedContents": added}).encode()
            with self.subTest(added=added):
                found = self.host_client(reply(body, length(body))).request("POST", "/trees/work/history/commit", {"operations": []})
                self.assertEqual({"targetBranch": branch, "addedContents": added}, found)
        other_forms: tuple[object, ...] = ("", {}, [None], False)
        for other in other_forms:
            body = json.dumps({"targetBranch": branch, "addedContents": other}).encode()
            with self.subTest(added=other), self.assertRaises(NessieError):
                self.host_client(reply(body, length(body))).request("POST", "/trees/work/history/commit", {"operations": []})


if __name__ == "__main__":
    unittest.main()
