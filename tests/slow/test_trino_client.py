"""The Trino client follows the statement protocol to its end, ends every query at its deadline and names what Trino refused.

A small server on the loopback address stands in for Trino only to produce what a healthy Trino does not give on demand: a query that never
finishes, a refusal with its error name and a result in several pages. The queries themselves are proven against a real Trino by the catalog proof.
"""

from __future__ import annotations

import json
import threading
import time
import unittest
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

from scripts.stack.trino import TrinoClient, TrinoError


def serving(script: Sequence[dict[str, Any] | str], seen: list[tuple[str, str, str]]) -> Any:
    """A handler that answers the first request with the first reply of ``script``, the next with the next and the last one for every later one. A text is
    sent as it is, with status 200: the body of a reply that no mapping can hold."""
    calls = iter(range(10**6))

    class Handler(BaseHTTPRequestHandler):
        def respond(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            seen.append((self.command, self.path, self.headers.get("X-Trino-User", "") + "|" + self.rfile.read(length).decode()))
            reply = script[min(next(calls), len(script) - 1)]
            document = {} if isinstance(reply, str) else dict(reply)
            status = document.pop("http_status", 200)
            payload = (reply if isinstance(reply, str) else json.dumps(document)).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = do_DELETE = respond

        def log_message(self, format: str, *args: Any) -> None:
            return

    return Handler


@contextmanager
def fake_trino(script: Sequence[dict[str, Any] | str]) -> Iterator[tuple[str, list[tuple[str, str, str]]]]:
    seen: list[tuple[str, str, str]] = []
    server = HTTPServer(("127.0.0.1", 0), serving(script, seen))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", seen
    finally:
        server.shutdown()
        server.server_close()
        thread.join(5)


def page(next_uri: str | None, rows: list[list[Any]] | None = None, **extra: Any) -> dict[str, Any]:
    document: dict[str, Any] = {"id": "q1", "stats": {"state": "RUNNING" if next_uri else "FINISHED"}, **extra}
    if next_uri:
        document["nextUri"] = f"http://trino.example:8080{next_uri}"
    if rows is not None:
        document["data"] = rows
    return document


class Recorded(TrinoClient):
    """A client whose wire gives a first page with the next address ``address`` and then a last page, and records each request. It needs no time, so a deadline
    of 0 reaches the cancel."""

    def __init__(self, address: str, deadline_seconds: float) -> None:
        super().__init__("http://127.0.0.1:8080", deadline_seconds=deadline_seconds)
        self.address = address
        self.requests: list[tuple[str, str]] = []

    def send(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], timeout_seconds: float) -> tuple[int, bytes]:
        self.requests.append((method, target))
        first = page(None, [[1]], stats={"state": "RUNNING"}, nextUri=self.address)
        return 200, json.dumps(first if method == "POST" else page(None, [[2]])).encode()


class QueryTest(unittest.TestCase):
    def test_the_statement_goes_to_the_statement_path_with_the_user_and_every_page_of_rows_is_collected_in_order(self) -> None:
        script = [page("/v1/statement/queued/q1/1"), page("/v1/statement/executing/q1/2", [[1], [2]]), page(None, [[3]])]
        with fake_trino(script) as (url, seen):
            rows = TrinoClient(url, user="reader").query("SELECT n FROM t")
        self.assertEqual([[1], [2], [3]], rows)
        self.assertEqual(("POST", "/v1/statement", "reader|SELECT n FROM t"), seen[0])
        self.assertEqual(["/v1/statement/queued/q1/1", "/v1/statement/executing/q1/2"], [path for _, path, _ in seen[1:]])

    def test_a_query_with_no_rows_returns_an_empty_list(self) -> None:
        with fake_trino([page(None)]) as (url, _):
            self.assertEqual([], TrinoClient(url).query("SHOW TABLES"))

    def test_a_reply_that_is_not_a_finished_query_or_of_another_form_gives_no_rows(self) -> None:
        cases = {
            "a last page that did not finish": (page(None, [[1]], stats={"state": "RUNNING"}), "does not say that the query finished"),
            "a success shaped HTTP 503": (page(None, [[1]], http_status=503), "status 503"),
            "a next address that is no text": ({**page(None, [[1]]), "nextUri": 5}, "next address"),
            "a next address outside the statement path": (page("/ui/x", [[1]]), "next address"),
            "rows that are no lists": (page(None, data=["numbers"]), "rows in another form"),
            "a next address of another query": (page("/v1/statement/executing/q2/y/1", [[1]]), "next address"),
            "a next address that is neither queued nor executing": (page("/v1/statement/q1/1", [[1]]), "next address"),
            "a first page with no query ID": (page(None, [[1]], id=7), "no query ID"),
            "a query ID of another form": (page(None, [[1]], id="q1/x"), "no query ID"),
            "a next address of a query whose ID only starts alike": (page("/v1/statement/executing/q10/y/1", [[1]]), "next address"),
            "a success of another status than 200": (page(None, [[1]], http_status=201), "status 201"),
        }
        for name, (document, expected) in cases.items():
            with self.subTest(reply=name), fake_trino([document, page(None)]) as (url, _), self.assertRaisesRegex(TrinoError, expected):
                TrinoClient(url).query("SELECT 1")

    def test_a_page_of_another_query_gives_no_rows(self) -> None:
        script = [page("/v1/statement/queued/q1/y/1", [[1]]), page(None, [[2]], id="q2")]
        with fake_trino(script) as (url, _), self.assertRaisesRegex(TrinoError, "another query"):
            TrinoClient(url).query("SELECT 1")

    def test_an_error_that_comes_with_another_status_than_200_has_no_error_name_of_trinos(self) -> None:
        refusal = {"message": "Access Denied: Cannot create table", "errorName": "PERMISSION_DENIED"}
        for status in (403, 503):
            with self.subTest(status=status):
                reply = page(None, stats={"state": "FAILED"}, error=refusal, http_status=status)
                with fake_trino([reply]) as (url, _), self.assertRaisesRegex(TrinoError, f"status {status}") as caught:
                    TrinoClient(url).query("CREATE TABLE t (n bigint)")
                self.assertIsNone(caught.exception.error_name, "only a refusal that Trino's own statement reply carries is named")

    def test_an_error_without_a_text_name_on_a_page_of_this_query_has_no_error_name_of_trinos(self) -> None:
        refusal = {"message": "Access Denied: Cannot create table", "errorName": "PERMISSION_DENIED"}
        failed = {"state": "FAILED"}
        cases = {
            "an error on a page of another query": ([page("/v1/statement/queued/q1/y/1"), page(None, stats=failed, error=refusal, id="q2")], "another query"),
            "an error with no name": ([page(None, stats=failed, error={"message": "x"})], "no error name"),
            "an error whose name is empty": ([page(None, stats=failed, error={**refusal, "errorName": ""})], "no error name"),
            "an error whose name is null": ([page(None, stats=failed, error={**refusal, "errorName": None})], "no error name"),
            "an error whose name is a number": ([page(None, stats=failed, error={**refusal, "errorName": 7})], "no error name"),
            "an error whose name is a list": ([page(None, stats=failed, error={**refusal, "errorName": ["PERMISSION_DENIED"]})], "no error name"),
        }
        for name, (script, expected) in cases.items():
            with self.subTest(reply=name):
                with fake_trino(script) as (url, _), self.assertRaises(TrinoError) as caught:
                    TrinoClient(url).query("CREATE TABLE t (n bigint)")
                self.assertIsNone(caught.exception.error_name)
                self.assertIn(expected, str(caught.exception))

    def test_an_error_field_that_is_no_object_gives_no_rows_from_any_page(self) -> None:
        values: dict[str, Any] = {"an empty list": [], "null": None, "a text": "x", "false": False}
        for name, value in values.items():
            scripts = {
                "a page before the last": [page("/v1/statement/queued/q1/y/1", [[1]], error=value), page(None, [[2]])],
                "the last page": [page(None, [[1]], error=value)],
            }
            for position, script in scripts.items():
                with self.subTest(error=name, page=position), fake_trino(script) as (url, _), self.assertRaisesRegex(TrinoError, "error in another form"):
                    TrinoClient(url).query("SELECT 1")

    def test_a_reply_that_names_a_key_twice_at_any_depth_is_no_answer(self) -> None:
        done = '"stats": {"state": "FINISHED"}'
        first = page("/v1/statement/queued/q1/y/1", [[1]])
        cases: dict[str, list[dict[str, Any] | str]] = {
            "a first reply with another ID before this one": [f'{{"id": "q2", "id": "q1", {done}, "data": [[1]]}}'],
            "a continuation with another query's ID before this one": [first, f'{{"id": "q2", "id": "q1", {done}, "data": [[2]]}}'],
            "an ID spelled once with an escape": [first, f'{{"id": "q2", "\\u0069d": "q1", {done}, "data": [[2]]}}'],
            "two lists of rows": [f'{{"id": "q1", {done}, "data": [[1]], "data": [[2]]}}'],
            "a state twice in the figures": ['{"id": "q1", "stats": {"state": "RUNNING", "state": "FINISHED"}, "data": [[1]]}'],
            "a key twice inside a row": [f'{{"id": "q1", {done}, "data": [[{{"a": 1, "a": 2}}]]}}'],
            "two error names": ['{"id": "q1", "error": {"errorName": "SYNTAX_ERROR", "errorName": "PERMISSION_DENIED", "message": "x"}}'],
        }
        for name, script in cases.items():
            with self.subTest(reply=name):
                with fake_trino(script) as (url, _), self.assertRaisesRegex(TrinoError, "names a key twice") as caught:
                    TrinoClient(url).query("SELECT 1")
                self.assertIsNone(caught.exception.error_name)

    def test_only_a_canonical_page_path_of_the_query_is_polled_or_cancelled(self) -> None:
        host = "http://trino.example:8080"
        base = "/v1/statement/executing/q1"
        paths = {
            "a third kind of statement path": "/v1/statement/partialCancel/q1/y/1",
            "a parent folder segment": f"{base}/../q2/y/1",
            "a parent folder segment at the end": f"{base}/y/..",
            "a current folder segment": f"{base}/./y/1",
            "an encoded parent folder segment": f"{base}/%2e%2e/q2/y/1",
            "an encoded current folder segment": f"{base}/%2E/y/1",
            "a half encoded parent folder segment": f"{base}/.%2e/y/1",
            "an encoded separator": f"{base}/y%2f..%2fq2/1",
            "a backslash": f"{base}/y\\q2/1",
            "an empty segment": f"{base}//y/1",
            "an empty last segment": f"{base}/y/1/",
            "nothing after the query ID": f"{base}/",
            "a query": f"{base}/y/1?x=/../../q2",
            "an empty query": f"{base}/y/1?",
            "a fragment": f"{base}/y/1#f",
            "an empty fragment": f"{base}/y/1#",
        }
        # Each of these parses to a path of the right form: urlsplit drops tabs and line breaks, trims the start and keeps such a character in the host.
        marked = {
            "a tab in the path": f"{host}{base}/y\t_9/1",
            "a newline in the path": f"{host}{base}/y\n_9/1",
            "a carriage return in the path": f"{host}{base}/y\r_9/1",
            "a tab at the end": f"{host}{base}/y/1\t",
            "a newline in the host": f"http://trino\n.example:8080{base}/y/1",
            "a space before the address": f" {host}{base}/y/1",
            "a null before the address": f"\x00{host}{base}/y/1",
            "a unit separator in the host": f"http://trino\x1f.example:8080{base}/y/1",
            "a space in the host": f"http://trino .example:8080{base}/y/1",
            "a delete character in the host": f"http://trino\x7f.example:8080{base}/y/1",
        }
        refused = {name: f"{host}{path}" for name, path in paths.items()} | marked
        for deadline, act in ((60.0, "polled"), (0.0, "cancelled")):
            for name, address in refused.items():
                with self.subTest(next_address=name, would_be=act):
                    client = Recorded(address, deadline)
                    with self.assertRaisesRegex(TrinoError, "next address"):
                        client.query("SELECT 1")
                    self.assertEqual([("POST", "/v1/statement")], client.requests)
        accepted = "/v1/statement/executing/q1/y0aF-b_9/12"
        polled = Recorded(f"{host}{accepted}", 60.0)
        self.assertEqual([[1], [2]], polled.query("SELECT 1"))
        self.assertEqual(("GET", accepted), polled.requests[-1])
        cancelled = Recorded(f"{host}{accepted}", 0.0)
        with self.assertRaisesRegex(TrinoError, "was cancelled"):
            cancelled.query("SELECT 1")
        self.assertEqual(("DELETE", accepted), cancelled.requests[-1])

    def test_an_error_on_a_page_with_a_next_address_in_another_form_has_no_error_name_of_trinos(self) -> None:
        refusal = {"message": "Access Denied: Cannot create table", "errorName": "PERMISSION_DENIED"}
        failed = {"state": "FAILED"}
        host = "http://trino.example:8080"
        base = "/v1/statement/executing/q1"
        valid = f"{host}{base}/token/1"
        addresses: dict[str, object] = {
            "a trailing slash": f"{valid}/",
            "a parent folder segment": f"{host}{base}/../q2/token/1",
            "another query's path": f"{host}/v1/statement/executing/q2/token/1",
            "a query": f"{valid}?x=1",
            "a fragment": f"{valid}#f",
            "a tab": f"{valid}\t",
            "an address that cannot be read": f"http://[trino.example:8080{base}/token/1",
            "a number": 5,
            "null": None,
        }
        before = page("/v1/statement/queued/q1/y/1")
        for name, address in addresses.items():
            reply = page(None, stats=failed, error=refusal, nextUri=address)
            for position, script in {"the first page": [reply], "a later page": [before, reply]}.items():
                with self.subTest(next_address=name, page=position):
                    with fake_trino(script) as (url, seen), self.assertRaises(TrinoError) as caught:
                        TrinoClient(url).query("CREATE TABLE t (n bigint)")
                    self.assertIsNone(caught.exception.error_name)
                    self.assertIn("next address", str(caught.exception))
                    self.assertEqual(len(script), len(seen), "no request follows a page that is no answer")
        with fake_trino([before, page(None, stats=failed, error=refusal, nextUri=valid)]) as (url, seen), self.assertRaises(TrinoError) as caught:
            TrinoClient(url).query("CREATE TABLE t (n bigint)")
        self.assertEqual(("PERMISSION_DENIED", 2), (caught.exception.error_name, len(seen)), "with a next address of the right form the error is Trino's")

    def test_a_refusal_names_the_error_and_holds_trinos_message(self) -> None:
        refusal = {"id": "q1", "stats": {"state": "FAILED"}, "error": {"message": "Access Denied: Cannot create table", "errorName": "PERMISSION_DENIED"}}
        with fake_trino([refusal]) as (url, _), self.assertRaises(TrinoError) as caught:
            TrinoClient(url).query("CREATE TABLE t (n bigint)")
        self.assertEqual("PERMISSION_DENIED", caught.exception.error_name)
        self.assertIn("Access Denied", str(caught.exception))

    def test_a_query_that_never_finishes_ends_at_its_deadline_and_says_so(self) -> None:
        started = time.monotonic()
        with fake_trino([page("/v1/statement/queued/q1/1")]) as (url, seen), self.assertRaisesRegex(TrinoError, "did not finish within 1 seconds"):
            TrinoClient(url, deadline_seconds=1.0).query("SELECT 1")
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual("DELETE", seen[-1][0], "the unfinished query is cancelled")

    def test_a_server_that_cannot_be_reached_is_an_error_that_names_the_address_and_not_a_hang(self) -> None:
        with self.assertRaisesRegex(TrinoError, "127.0.0.1:9"):
            TrinoClient("http://127.0.0.1:9", deadline_seconds=3.0).query("SELECT 1")

    def test_an_address_that_is_not_plain_http_is_refused(self) -> None:
        for url in ("https://trino:8080", "trino:8080", "http://trino:8080/path", ""):
            with self.subTest(url=url), self.assertRaises(TrinoError):
                TrinoClient(url)


if __name__ == "__main__":
    unittest.main()
