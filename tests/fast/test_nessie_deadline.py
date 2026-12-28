"""A call to Nessie that has a run deadline takes the rest of the run at its own start, and never starts after the deadline.

No test opens a socket: the connection class of ``http.client`` is replaced by a stand-in that records the timeout it was given.

Failure modes covered here:

- A call got its full ``timeout_seconds`` (30) with only seconds of the run left, because the rest of the run was read before an earlier step and not at the
  start of the call, so one call ended after the run deadline.
- A call started after the run deadline had passed.
- A client with no run deadline (a local run, the deploy's own first-commit step) was shortened or refused.
- A refusal put the body of Nessie's reply (a ``message`` field, an ``errorCode`` field, a plain-text body or the start of a body that names a field twice)
  into the text of the error, so a value from the service reached an exception, a log or a job's failure.
"""

from __future__ import annotations

import http.client
import inspect
import io
import json
import traceback
import unittest
from collections.abc import Callable
from typing import Any
from unittest import mock

from scripts.deadline import Deadline
from scripts.stack.nessie import NessieClient, NessieError, PlainText

URL = "http://127.0.0.1:19120/api/v2"


class Connection:
    """Stands for ``http.client.HTTPConnection``: it records the timeout of each call and answers an empty JSON object with status 200."""

    timeouts: list[float] = []

    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.timeouts.append(timeout)

    def request(self, *_: Any, **__: Any) -> None:
        return None

    def getresponse(self) -> http.client.HTTPResponse:
        response = http.client.HTTPResponse(mock.Mock(makefile=lambda *_, **__: io.BytesIO(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")))
        response.begin()
        return response

    def close(self) -> None:
        return None


class NessieDeadlineTest(unittest.TestCase):
    def setUp(self) -> None:
        Connection.timeouts = []
        self.now = 1000.0
        for patch in (
            mock.patch("scripts.stack.nessie.http.client.HTTPConnection", Connection),
            mock.patch("scripts.deadline.time.monotonic", lambda: self.now),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def test_a_client_with_no_run_deadline_keeps_its_own_timeout(self) -> None:
        NessieClient(URL, 30).request("GET", "/config")
        self.assertEqual([30], Connection.timeouts)

    def test_a_call_gets_the_smaller_of_its_own_timeout_and_the_rest_of_the_run(self) -> None:
        NessieClient(URL, 30, deadline=Deadline(5.5)).request("GET", "/config")
        NessieClient(URL, 30, deadline=Deadline(500.0)).request("GET", "/config")
        self.assertEqual([5.5, 30], Connection.timeouts)

    def test_each_call_gets_what_is_left_of_the_one_command_deadline_at_its_start(self) -> None:
        client = NessieClient(URL, 30, deadline=Deadline(100.0))
        for now in (1000.0, 1088.0, 1097.0):
            self.now = now
            client.request("GET", "/config")
        self.assertEqual([30, 12.0, 3.0], Connection.timeouts)

    def test_a_call_that_would_start_at_or_after_the_deadline_is_not_sent(self) -> None:
        for left in (0.0, -1.0):
            with self.subTest(left=left), self.assertRaises(NessieError) as caught:
                NessieClient(URL, 30, deadline=Deadline(left)).request("GET", "/config")
            self.assertIn("deadline", str(caught.exception))
        self.assertEqual([], Connection.timeouts)

    def test_an_absolute_end_fixes_every_call_and_no_reading_of_the_clock_moves_it(self) -> None:
        # Medium 11: a caller passes its run's end as an absolute time (``Deadline.at``) and the client takes no reading of the seconds that are left, so the
        # reviewer's stale sample (the rest read at 2.75 s of a 3.0 s end while the clock moved to 3.1 s) can no longer extend the end.
        self.assertNotIn("remaining", inspect.signature(NessieClient).parameters)
        client = NessieClient(URL, 30, deadline=Deadline.at(1100.0))
        for now in (1000.0, 1088.0, 1097.0):
            self.now = now
            client.request("GET", "/config")
        self.assertEqual([30, 12.0, 3.0], Connection.timeouts)
        Connection.timeouts = []
        self.now = 1100.5
        with self.assertRaises(NessieError):
            client.request("GET", "/config")
        self.assertEqual([], Connection.timeouts)
        self.now = 1000.0
        NessieClient(URL, 30, deadline=Deadline.at(None)).request("GET", "/config")
        self.assertEqual([30], Connection.timeouts)

    def test_a_command_deadline_with_no_end_keeps_the_own_timeout(self) -> None:
        NessieClient(URL, 30, deadline=Deadline(None)).request("GET", "/config")
        self.assertEqual([30], Connection.timeouts)

    def test_a_call_whose_transport_would_open_after_the_deadline_is_not_sent(self) -> None:
        # I19: the call's part keeps the command's absolute end, so a call made at 2.5 s of 3 s whose transport would open at 3.2 s is refused, and no part is
        # rebuilt from the half second that was left when it was made.
        times = iter([0.0, 2.5, 3.2, 3.2, 3.25])
        with mock.patch("scripts.deadline.time.monotonic", lambda: next(times, 2.7)):
            client = NessieClient(URL, 30, deadline=Deadline(3.0))
            with self.assertRaises(NessieError) as caught:
                client.request("GET", "/config")
        self.assertIn("deadline", str(caught.exception))
        self.assertEqual([], Connection.timeouts)

    def test_control_a_call_inside_the_deadline_is_sent_with_what_is_left(self) -> None:
        times = iter([0.0, 2.5, 2.6, 2.6, 2.7])
        with mock.patch("scripts.deadline.time.monotonic", lambda: next(times, 2.7)):
            NessieClient(URL, 30, deadline=Deadline(3.0)).request("GET", "/config")
        self.assertEqual(1, len(Connection.timeouts))
        self.assertAlmostEqual(0.4, Connection.timeouts[0])


class StrictAnswerTest(unittest.TestCase):
    def test_an_answer_that_names_a_field_twice_is_not_json(self) -> None:
        # Joined with integrate: a body that names a field twice is a NessieError of ``decode`` (``RepeatedKey`` of ``read``), never an answer.
        with self.assertRaises(NessieError):
            NessieClient.decode('{"name": "other", "name": "main", "hash": "ab"}')
        self.assertIsInstance(NessieClient.read('{"name": "other", "name": "main", "hash": "ab"}'), PlainText)
        self.assertEqual({"name": "main", "hash": "ab"}, NessieClient.decode('{"name": "main", "hash": "ab"}'))


MARKER = "reply_marker_5x1"


class FixedRefusalTextTest(unittest.TestCase):
    """A refusal names the operation, the status and a fixed reason; the code of the error stays an attribute for the caller's choice."""

    def refusal(self, status: int, body: bytes) -> NessieError:
        class Refusing(NessieClient):
            def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
                return status, body

        with self.assertRaises(NessieError) as caught:
            Refusing(URL, 30).request("GET", "/trees/main")
        return caught.exception

    def test_no_word_of_a_refusal_body_reaches_the_error_text(self) -> None:
        bodies = {
            "a repeated field": f'{{"message": "{MARKER}", "message": "{MARKER}"}}'.encode(),
            "a message field": f'{{"errorCode": "REFERENCE_NOT_FOUND", "message": "{MARKER}"}}'.encode(),
            "an error code field": f'{{"errorCode": "{MARKER}", "message": "x"}}'.encode(),
            "a plain-text body": MARKER.encode(),
        }
        for status in (404, 409, 500):
            for label, body in bodies.items():
                with self.subTest(status=status, body=label):
                    text = str(self.refusal(status, body))
                    self.assertNotIn(MARKER, text)
                    self.assertIn(f"GET /api/v2/trees/{{reference}} was refused with status {status}", text)

    def test_a_known_refusal_is_named_by_its_fixed_reason_and_nothing_else_of_the_message(self) -> None:
        for phrase in ("No common ancestor", "Could not find commit"):
            with self.subTest(phrase=phrase):
                body = f'{{"errorCode": "REFERENCE_NOT_FOUND", "message": "{phrase} in parents of {MARKER} and x"}}'.encode()
                self.assertEqual(f"GET /api/v2/trees/{{reference}} was refused with status 404: {phrase}", str(self.refusal(404, body)))

    def test_the_error_code_of_a_well_formed_refusal_stays_an_attribute(self) -> None:
        error = self.refusal(404, b'{"errorCode": "REFERENCE_NOT_FOUND", "message": "x"}')
        self.assertEqual((404, "REFERENCE_NOT_FOUND"), (error.status, error.error_code))
        self.assertIsNone(self.refusal(500, b'{"errorCode": "A", "errorCode": "B"}').error_code)


class ReplyValueTextTest(unittest.TestCase):
    """A refusal of an answer's content is fixed text: no value of the reply (an answered hash, the merge's flags) reaches the error (I13)."""

    def test_an_answer_for_another_hash_names_no_value_of_the_reply(self) -> None:
        reply = {"effectiveReference": {"hash": "synthetic-reply-hash"}, "entries": []}
        with mock.patch.object(NessieClient, "request", return_value=reply), self.assertRaises(NessieError) as caught:
            NessieClient(URL, 30).has_namespace("main", "a" * 64, "clinical_data")
        self.assertNotIn("synthetic-reply-hash", str(caught.exception))

    def test_a_merge_that_was_not_applied_names_no_value_of_the_reply(self) -> None:
        reply = {"targetBranch": "main", "expectedHash": "a" * 64, "wasApplied": "synthetic-applied-word", "wasSuccessful": "synthetic-success-word"}
        with mock.patch.object(NessieClient, "request", return_value=reply), self.assertRaises(NessieError) as caught:
            NessieClient(URL, 30).merge("work", "main", "a" * 64, "synthetic message", source_hash="b" * 64)
        self.assertNotIn("synthetic-applied-word", str(caught.exception))
        self.assertNotIn("synthetic-success-word", str(caught.exception))

    def test_a_merge_that_was_not_applied_names_neither_branch(self) -> None:
        # The target is often the default branch that the configuration reply gave, so the error is fixed text.
        asked = {"targetBranch": "synthetic-target-marker", "expectedHash": "a" * 64}
        for reply in (
            {**asked, "wasApplied": False, "resultantTargetHash": "c" * 64},
            {**asked, "wasApplied": True, "resultantTargetHash": "synthetic-target-marker"},
        ):
            with self.subTest(reply=reply), mock.patch.object(NessieClient, "request", return_value=reply), self.assertRaises(NessieError) as caught:
                NessieClient(URL, 30).merge("synthetic-source-marker", "synthetic-target-marker", "a" * 64, "message", source_hash="b" * 64)
            self.assertEqual("the merge was not applied", str(caught.exception))

    def test_control_an_applied_merge_gives_the_new_hash(self) -> None:
        reply = {"targetBranch": "main", "expectedHash": "a" * 64, "wasApplied": True, "resultantTargetHash": "c" * 64}
        with mock.patch.object(NessieClient, "request", return_value=reply):
            self.assertEqual("c" * 64, NessieClient(URL, 30).merge("work", "main", "a" * 64, "message", source_hash="b" * 64))


class LateReplyTest(unittest.TestCase):
    """A reply that arrives after the run's deadline is refused, though the call was sent in time (I17)."""

    def client(self, left: float, takes: float) -> NessieClient:
        clock = Clock()
        patch = mock.patch("scripts.deadline.time.monotonic", clock.time)
        patch.start()
        self.addCleanup(patch.stop)

        class Answering(NessieClient):
            def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
                self.call_timeout()
                clock.now += takes
                return 200, b'{"defaultBranch": "main"}'

        return Answering(URL, 30, deadline=Deadline(left))

    def test_a_reply_that_arrives_after_the_run_deadline_is_refused(self) -> None:
        with self.assertRaises(NessieError) as caught:
            self.client(3.0, 4.0).request("GET", "/config")
        self.assertIn("deadline", str(caught.exception))

    def test_control_a_reply_inside_the_run_deadline_is_the_answer(self) -> None:
        self.assertEqual({"defaultBranch": "main"}, self.client(3.0, 2.0).request("GET", "/config"))


class ConfigValueTextTest(unittest.TestCase):
    """A branch or a hash that Nessie's configuration answer gave never reaches an error: the refusals of ``initialise`` are fixed text (I13)."""

    def refusal(self, answers: dict[str, Any], branch: str | None = None) -> str:
        def request(method: str, path: str, body: Any = None, query: Any = None) -> Any:
            return answers[path]

        client = NessieClient(URL, 30)
        with mock.patch.object(client, "request", request), self.assertRaises(NessieError) as caught:
            client.initialise(branch, "clinical_data")
        return str(caught.exception)

    def test_no_branch_of_the_configuration_reaches_an_error(self) -> None:
        marker = "synthetic-config-branch"
        head = {"reference": {"type": "BRANCH", "name": marker, "hash": "a" * 64}}
        config = {"/config": {"defaultBranch": marker, "noAncestorHash": "0" * 64}}
        entries = {"effectiveReference": {"hash": "b" * 64}, "entries": []}
        for name, answers, branch in (
            ("entries for another hash", {**config, f"/trees/{marker}": head, f"/trees/{marker}@{'a' * 64}/entries": entries}, None),
            ("another branch was asked for", config, "main"),
            ("a head of another form", {**config, f"/trees/{marker}": {"reference": {"type": "BRANCH", "name": marker, "hash": "x"}}}, None),
        ):
            with self.subTest(name):
                self.assertNotIn(marker, self.refusal(answers, branch))


class Clock:
    """A monotonic clock that moves only when a call says it took time."""

    def __init__(self) -> None:
        self.now = 1000.0

    def time(self) -> float:
        return self.now


class CallDeadlineTest(unittest.TestCase):
    """One deadline per call and per command: a reply that arrives after the call's own limit, or after the command's deadline, is refused, whether or not
    the caller has more time or a deadline at all."""

    def setUp(self) -> None:
        self.clock = Clock()
        patch = mock.patch("scripts.deadline.time.monotonic", self.clock.time)
        patch.start()
        self.addCleanup(patch.stop)

    def taking(self, seconds: float, **options: Any) -> NessieClient:
        clock = self.clock

        class Slow(NessieClient):
            def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
                clock.now += seconds
                return 200, b'{"defaultBranch": "main"}'

        return Slow(URL, 30, **options)

    def test_a_reply_after_the_calls_own_limit_is_refused_with_no_deadline_or_more_time_left(self) -> None:
        for name, options in (("no deadline", {}), ("a long command", {"deadline": Deadline(500.0)})):
            with self.subTest(name), self.assertRaises(NessieError) as caught:
                self.taking(31.0, **options).request("GET", "/config")
            self.assertEqual("GET /api/v2/config answered after its deadline", str(caught.exception))

    def test_a_reply_after_the_commands_deadline_is_refused(self) -> None:
        with self.assertRaises(NessieError):
            self.taking(11.0, deadline=Deadline(10.0)).request("GET", "/config")

    def test_a_command_deadline_is_shared_by_its_calls_and_no_call_is_sent_after_it(self) -> None:
        client = self.taking(6.0, deadline=Deadline(10.0))
        client.request("GET", "/config")
        with self.assertRaises(NessieError):
            client.request("GET", "/config")
        sent = self.clock.now
        with self.assertRaises(NessieError) as caught:
            client.request("GET", "/config")
        self.assertEqual((sent, "the deadline of the run passed before the call was sent"), (self.clock.now, str(caught.exception)))

    def test_control_a_reply_inside_the_calls_limit_is_the_answer(self) -> None:
        self.assertEqual({"defaultBranch": "main"}, self.taking(29.0).request("GET", "/config"))


class FixedLabelTest(unittest.TestCase):
    """The label of a request's error is fixed words: a reference in the path (a default branch or a head hash that a reply gave) never reaches it."""

    def test_no_reference_of_the_path_reaches_a_refusal_a_failure_or_a_late_reply(self) -> None:
        branch, head = "synthetic-reply-branch", "c" * 64
        path = f"/trees/{branch}@{head}/entries"
        replies: dict[str, Callable[[], tuple[int, bytes]]] = {
            "refusal": lambda: (404, b"{}"),
            "failure": lambda: (_ for _ in ()).throw(ConnectionResetError()),
            "timeout": lambda: (_ for _ in ()).throw(TimeoutError()),
        }
        for name, reply in replies.items():

            class Answering(NessieClient):
                answer = staticmethod(reply)

                def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
                    return self.answer()

            with self.subTest(name), self.assertRaises(NessieError) as caught:
                Answering(URL, 30).request("GET", path)
            text = str(caught.exception)
            self.assertNotIn(branch, text)
            self.assertNotIn(head, text)
            self.assertIn("GET /api/v2/trees/{reference}/entries", text)


class WholeEntriesTest(unittest.TestCase):
    """A listing of entries counts only when it is whole: a namespace beside an entry of another form, a listing without entries and one that says more
    follow are refused before any answer or write."""

    HASH = "a" * 64

    def answer(self, document: Any) -> bool:
        with mock.patch.object(NessieClient, "request", return_value=document):
            return NessieClient(URL, 30).has_namespace("main", self.HASH, "clinical_data")

    def listing(self, entries: Any, **extra: Any) -> dict[str, Any]:
        return {"effectiveReference": {"type": "BRANCH", "name": "main", "hash": self.HASH}, "entries": entries, "hasMore": False, **extra}

    def test_a_listing_that_is_not_whole_is_refused(self) -> None:
        namespace = {"type": "NAMESPACE", "name": {"elements": ["clinical_data"]}}
        for name, document in (
            ("a namespace beside null", self.listing([None, namespace])),
            ("a namespace beside an entry without a name", self.listing([namespace, {"type": "ICEBERG_TABLE"}])),
            ("an entry whose elements are not text", self.listing([namespace, {"type": "NAMESPACE", "name": {"elements": [1]}}])),
            ("no entries", {"effectiveReference": {"hash": self.HASH}}),
            ("entries that are not a list", self.listing({"x": namespace})),
            ("more entries follow", self.listing([namespace], hasMore=True)),
        ):
            with self.subTest(name), self.assertRaises(NessieError):
                self.answer(document)

    def test_control_a_whole_listing_is_read(self) -> None:
        namespace = {"type": "NAMESPACE", "name": {"elements": ["clinical_data"]}}
        table = {"type": "ICEBERG_TABLE", "name": {"elements": ["clinical_data", "cases"]}}
        self.assertEqual((True, False), (self.answer(self.listing([table, namespace], hasMore=False)), self.answer(self.listing([table]))))

    def test_a_listing_without_entries_commits_nothing(self) -> None:
        sent: list[str] = []

        def request(method: str, path: str, body: Any = None, query: Any = None) -> Any:
            sent.append(method)
            if path == "/config":
                return {"defaultBranch": "main", "noAncestorHash": "0" * 64}
            if path == "/trees/main":
                return {"reference": {"type": "BRANCH", "name": "main", "hash": self.HASH}}
            return {"effectiveReference": {"hash": self.HASH}}

        client = NessieClient(URL, 30)
        with mock.patch.object(client, "request", request), self.assertRaises(NessieError):
            client.initialise(None, "clinical_data")
        self.assertNotIn("POST", sent)


class Replies(NessieClient):
    """A client whose wire exchange answers ``replies`` in turn (a status and a document), so every reply goes through the client's one reader."""

    def __init__(self, replies: list[tuple[int, Any]]) -> None:
        super().__init__(URL)
        self.replies = list(replies)
        self.sent: list[str] = []

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        self.sent.append(method)
        status, document = self.replies.pop(0)
        return status, json.dumps(document).encode()


class WholeReplyTest(unittest.TestCase):
    """One reader for every reply of Nessie (I20): a status other than 2xx, a 206, a listing that says more pages follow (a page token) and a body shorter
    than its ``Content-Length`` are no answer, so nothing is credited or written from them; and a transport error reaches no error text, cause or traceback
    (I22)."""

    CURRENT = "a" * 64
    CONFIG = {"defaultBranch": "trunk", "noAncestorHash": "0" * 64}
    HEAD = {"reference": {"type": "BRANCH", "name": "trunk", "hash": "a" * 64}}
    NAMESPACE = {"type": "NAMESPACE", "name": {"elements": ["example"]}}

    @classmethod
    def page(cls, entries: Any, **extra: Any) -> dict[str, Any]:
        """A last page of the listing of the trunk at its current hash that holds ``entries``, with ``extra`` over its fields."""
        return {"effectiveReference": {"type": "BRANCH", "name": "trunk", "hash": cls.CURRENT}, "entries": entries, "hasMore": False, **extra}

    def initialise(self, listing: tuple[int, Any]) -> tuple[str, list[str]]:
        client = Replies(
            [
                (200, self.CONFIG),
                (200, self.HEAD),
                listing,
                (200, {"targetBranch": self.HEAD["reference"]}),
                (200, self.page([self.NAMESPACE])),
            ]
        )
        try:
            outcome = "committed" if client.initialise(None, "example").committed else "unchanged"
        except NessieError:
            outcome = "refused"
        return outcome, client.sent

    def test_a_listing_that_is_not_whole_is_neither_credited_nor_written_from(self) -> None:
        for name, listing in (
            ("206 with the namespace", (206, self.page([self.NAMESPACE]))),
            ("206 with no entries", (206, self.page([]))),
            ("a page token", (200, self.page([self.NAMESPACE]) | {"token": "next-page"})),
            ("a redirect", (307, self.page([self.NAMESPACE]))),
        ):
            with self.subTest(name):
                self.assertEqual(("refused", ["GET", "GET", "GET"]), self.initialise(listing))

    def test_a_body_shorter_than_its_content_length_is_no_answer(self) -> None:
        payload = json.dumps(self.CONFIG).encode()

        class Wire:
            def makefile(self, *_: Any, **__: Any) -> io.BytesIO:
                return io.BytesIO(f"HTTP/1.1 200 OK\r\nContent-Length: {len(payload) + 100}\r\n\r\n".encode() + payload)

        class Short:
            def __init__(self, *_: Any, **__: Any) -> None:
                return None

            def request(self, *_: Any, **__: Any) -> None:
                return None

            def getresponse(self) -> http.client.HTTPResponse:
                response = http.client.HTTPResponse(Wire())  # type: ignore[arg-type]
                response.begin()
                return response

            def close(self) -> None:
                return None

        with mock.patch.object(http.client, "HTTPConnection", Short), self.assertRaises(NessieError):
            NessieClient(URL).config()

    def test_a_transport_error_reaches_no_error_text_cause_or_traceback(self) -> None:
        marker = "synthetic_status_marker"

        class Broken(NessieClient):
            def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
                raise http.client.BadStatusLine(marker)

        with self.assertRaises(NessieError) as caught:
            Broken(URL).config()
        self.assertNotIn(marker, "".join(traceback.format_exception(caught.exception)))

    def test_control_a_whole_listing_with_the_namespace_is_unchanged(self) -> None:
        self.assertEqual(("unchanged", ["GET", "GET", "GET"]), self.initialise((200, self.page([self.NAMESPACE]))))


if __name__ == "__main__":
    unittest.main()
