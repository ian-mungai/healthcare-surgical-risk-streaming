"""The registry client, proved against a stand-in for Apicurio Registry's answers.

The tests of whole answers give the client, in place of its connected socket, one that holds one reply's bytes, so the standard library reads them as it
reads a server's. The tests of the deadline give it one end of a socket pair, whose other end gets the reply a few bytes at a time. Nothing listens on a port.
Each of them keeps the time that the client gave each of its waits, so a longer one fails on a machine of any speed. The tests of the connection run on a
clock of their own, which moves only when a stand-in says that something took time.

Failure modes covered here:

- A format whose content changed is registered under the version name of its first version. Apicurio Registry 3.3.5 creates the new version with
  the name that the request holds, so a name that exists is refused as a repeated version (its primary key) and the writer cannot start after a
  format gains a field or a symbol. The request must leave the name out, so that the registry gives the next one
  (``AbstractSqlRegistryStorage.createArtifactVersion`` of the 3.3.5 tag generates the name when it is null).
- A format that is already registered with the same bytes gets a new version.
- A reply that ends before its declared length, or before its last chunk, counts as an answer, so a deletion or a rule change is reported as done.
- A chunked reply that ends after its last chunk's size and before the blank line that ends its trailer, a chunk whose data does not end with a line end, or a
  reply cut inside its headers counts as an answer, so a cut 409 still replaces the rule.
- A reply whose body is over the cap is cut at the cap and counts as an answer.
- A reply whose framing headers are not in their exact forms, which ``http.client`` then reads to the end of the stream, counts as an answer when the stream
  ends before its first byte, so a cut 409 still replaces the rule.
- A reply with neither a length nor chunks, other than a 204, is read to the end of the stream, so a 409 that a closed connection cuts still replaces the
  rule.
- A carriage return inside a header line ends the line for ``http.client``'s header parser and not for ``http.client``, so the parser drops a second framing
  header with every line after it and notes no defect, or makes a header of a part of a line.
- The lookup of the registry's address takes no timeout, so a lookup that stalls holds a call past its deadline, and each address that the lookup gives gets
  the call's whole time again.
- The making of a socket takes time that its connection still gets, so a call ends after its deadline, or connects when no time is left.
- A refused reply that says ``Connection: close`` keeps its socket open for as long as the caller holds the error.
- A body of spaces only counts as no body, so a rule that the registry did not clearly report as present is replaced.
- The deadline of a call bounds each read alone, so a reply that trickles in stands long after the deadline.
- A call whose time is up still sends its request, or takes the end of the stream that its own shut socket gives for the end of the reply.
"""

from __future__ import annotations

import contextlib
import errno
import io
import json
import socket
import threading
import time
import unittest
from collections.abc import Callable
from concurrent.futures import Future
from types import SimpleNamespace
from typing import Any
from unittest import mock

from replay.service import registry
from replay.service.registry import RegistryClient, RegistryError
from scripts import exact_framing
from scripts.exact_framing import AnswerNotWhole


class Recording(RegistryClient):
    def __init__(self) -> None:
        super().__init__("http://127.0.0.1:1/apis/registry/v3")
        self.requests: list[tuple[str, str, dict[str, Any]]] = []

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        self.requests.append((method, target, json.loads(payload) if payload else {}))
        named = {"groupId": "g", "artifactId": "subject", "artifactType": "AVRO"}
        answer = {"artifact": named, "version": {**named, "version": "2", "contentId": 7, "globalId": 9}}
        return 200, json.dumps(answer).encode()


class Register(unittest.TestCase):
    def test_the_request_names_no_version_so_the_registry_gives_the_next_one(self) -> None:
        client = Recording()
        registered = client.register("g", "subject", '{"type": "record"}')
        ((method, target, body),) = client.requests
        self.assertEqual("POST", method)
        self.assertIn("ifExists=FIND_OR_CREATE_VERSION", target)
        self.assertNotIn("version", body["firstVersion"])
        self.assertEqual({"content": '{"type": "record"}', "contentType": "application/json"}, body["firstVersion"]["content"])
        self.assertEqual(("2", 7), (registered.version, registered.content_id))


CAP = 64
ADDRESS = "http://127.0.0.1:1/apis/registry/v3"


class Wire:
    """A socket that holds one reply and keeps what is sent."""

    def __init__(self, reply: bytes) -> None:
        self.reply = reply
        self.sent = b""

    def sendall(self, data: bytes) -> None:
        self.sent += data

    def makefile(self, *arguments: object, **options: object) -> io.BufferedReader:
        return io.BufferedReader(io.BytesIO(self.reply))

    def close(self) -> None:
        pass


def head(status: int, *headers: str) -> bytes:
    return "".join(f"{line}\r\n" for line in (f"HTTP/1.1 {status} Synthetic", *headers, "Connection: close", "")).encode()


def declared(status: int, body: bytes, length: int | None = None) -> bytes:
    return head(status, f"Content-Length: {len(body) if length is None else length}") + body


def chunked(status: int, *chunks: bytes, ended: bool = True) -> bytes:
    pieces = b"".join(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n" for chunk in chunks)
    return head(status, "Transfer-Encoding: chunked") + pieces + (b"0\r\n\r\n" if ended else b"")


def undeclared(status: int, body: bytes) -> bytes:
    return head(status) + body


def padded_to(size: int) -> bytes:
    """A JSON object of ``size`` bytes."""
    return b'{"a":"' + b"x" * (size - 8) + b'"}'


# Each call with the statuses of the answers that come before the last one, and the statuses that the last one can have and still stand.
CALLS: dict[str, tuple[Callable[[RegistryClient], object], tuple[int, ...], tuple[int, ...]]] = {
    "a rule is set": (lambda client: client.set_global_rule("BACKWARD"), (), (200, 409)),
    "a rule is replaced": (lambda client: client.set_global_rule("BACKWARD"), (409,), (200,)),
    "the rule is read": (lambda client: client.global_rule(), (), (200, 404)),
    "the latest version is read": (lambda client: client.latest("group", "artifact"), (), (200, 404)),
    "a schema is read": (lambda client: client.schema_by_content_id(3), (), (200,)),
}


class WholeAnswers(unittest.TestCase):
    def answered(self, call: Callable[[RegistryClient], object], *replies: bytes) -> tuple[object, list[Wire]]:
        """What ``call`` returns when the connections get ``replies`` in turn, with the connections that it made."""
        waiting, made = list(replies), []

        def connect(*_: object) -> Wire:
            made.append(Wire(waiting.pop(0)))
            return made[-1]

        with mock.patch.object(registry, "connected_socket", connect), mock.patch.object(registry, "BODY_LIMIT_BYTES", CAP):
            try:
                return call(RegistryClient(ADDRESS)), made
            except RegistryError as error:
                return error, made

    def refused_replies(self, replies: Callable[[int], dict[str, bytes]], *, but: tuple[str, ...] = ()) -> None:
        for call_name, (call, before, statuses) in CALLS.items():
            if call_name in but:
                continue
            for status in statuses:
                for name, reply in replies(status).items():
                    with self.subTest(call=call_name, status=status, reply=name):
                        earlier = [declared(each, b'{"name":"Synthetic"}') for each in before]
                        found, made = self.answered(call, *earlier, reply, declared(200, b""))
                        self.assertIsInstance(found, RegistryError, "the answer stood")
                        self.assertEqual(len(earlier) + 1, len(made), "a call followed the answer that is not whole")

    def test_an_answer_that_ends_before_its_declared_length_or_its_last_chunk_is_a_failure(self) -> None:
        self.refused_replies(
            lambda status: {
                "no byte of its declared length": declared(status, b"", 10),
                "a whole value and less than its declared length": declared(status, b"{}", 10),
                "a declared length over the cap and a short body": declared(status, b"{}", CAP + 100),
                "chunks without the last one": chunked(status, b"{}", ended=False),
                "a chunk cut short": head(status, "Transfer-Encoding: chunked") + b"10\r\n{}",
            }
        )

    def test_chunk_framing_that_is_not_whole_is_a_failure(self) -> None:
        framed = head(0, "Transfer-Encoding: chunked")

        def cut(status: int, body: bytes) -> bytes:
            return framed.replace(b" 0 ", f" {status} ".encode(), 1) + body

        self.refused_replies(
            lambda status: {
                "no blank line after the last chunk's size": cut(status, b"2\r\n{}\r\n0\r\n"),
                "only the last chunk's size and no blank line": cut(status, b"0\r\n"),
                "a last chunk's size with no line end": cut(status, b"2\r\n{}\r\n0"),
                "a trailer field and no blank line": cut(status, b"0\r\nX-Synthetic: 1\r\n"),
                "half of the blank line": cut(status, b"0\r\n\r"),
                "chunk data that no line end follows": cut(status, b"2\r\n{}XX0\r\n\r\n"),
                "a size line that ends with a bare line feed": cut(status, b"2\n{}\r\n0\r\n\r\n"),
            }
        )

    def test_a_reply_cut_inside_its_headers_is_a_failure(self) -> None:
        self.refused_replies(
            lambda status: {
                "only the status line": f"HTTP/1.1 {status} Synthetic\r\n".encode(),
                "a status line with no line end": f"HTTP/1.1 {status} Synthetic".encode(),
                "a header and no blank line": f"HTTP/1.1 {status} Synthetic\r\nContent-Type: application/json\r\n".encode(),
                "a header with no line end": f"HTTP/1.1 {status} Synthetic\r\nContent-Ty".encode(),
            }
        )

    def test_framing_headers_that_are_not_in_their_exact_forms_are_no_answer(self) -> None:
        framings = {
            "chunked with a space after it": ("Transfer-Encoding: chunked ",),
            "chunked with a tab after it": ("Transfer-Encoding: chunked\t",),
            "a coding before chunked": ("Transfer-Encoding: gzip, chunked",),
            "a coding that is not chunked": ("Transfer-Encoding: identity",),
            "an empty coding": ("Transfer-Encoding: ",),
            "a space before the coding's colon": ("Transfer-Encoding : chunked",),
            "a length that is a word": ("Content-Length: two",),
            "a length below zero": ("Content-Length: -1",),
            "a length with a plus": ("Content-Length: +0",),
            "a length with a space after it": ("Content-Length: 0 ",),
            "a length with an underscore": ("Content-Length: 0_0",),
            "a length in hexadecimal": ("Content-Length: 0x0",),
            "a length that is a superscript": ("Content-Length: \u00b2",),
            "an empty length": ("Content-Length: ",),
            "two lengths in one line": ("Content-Length: 0, 0",),
            "two equal lengths": ("Content-Length: 0", "Content-Length: 0"),
            "two lengths that differ": ("Content-Length: 0", "Content-Length: 5"),
            "a length folded over two lines": ("Content-Length: 1", " 0"),
            "a length too long for a number": (f"Content-Length: {'0' * 20}",),
            "a space before the length's colon": ("Content-Length : 10",),
            "a line with no colon before the length": ("synthetic line", "Content-Length: 10"),
            "a first line that is folded": (" synthetic: line",),
            "a second length that a line ending in two carriage returns hides": ("Content-Length: 0", "X-Synthetic: a\r", "Content-Length: 10"),
            "a coding that a line ending in two carriage returns hides": ("Content-Length: 0", "X-Synthetic: a\r", "Transfer-Encoding: chunked"),
            "a second length that a first one ending in a carriage return hides": ("Content-Length: 0\r", "Content-Length: 10"),
            "a second length that begins with a carriage return": ("Content-Length: 0", "\rContent-Length: 10"),
            "a second length after a line of one carriage return": ("Content-Length: 0", "\r", "Content-Length: 10"),
            "a second length after two carriage returns inside a line": ("Content-Length: 0", "X-Synthetic: a\r\rContent-Length: 10"),
            "a length that a carriage return makes of a part of a line": ("X-Synthetic: a\rContent-Length: 0",),
        }

        # A client that takes these framings reads the body as chunks, so each body is whole as chunks: only the framing refuses the reply.
        chunk_framed = {
            "chunked twice": ("Transfer-Encoding: chunked", "Transfer-Encoding: chunked"),
            "chunked and a length": ("Transfer-Encoding: chunked", "Content-Length: 2"),
        }
        whole_chunks = {"then no data in whole chunks": b"0\r\n\r\n", "then a body in whole chunks": b"2\r\n{}\r\n0\r\n\r\n"}

        def framed(status: int, lines: tuple[str, ...], body: bytes) -> bytes:
            return "".join(f"{line}\r\n" for line in (f"HTTP/1.1 {status} Synthetic", *lines, "Connection: close", "")).encode("latin-1") + body

        self.refused_replies(
            lambda status: {
                **{f"{name}, then the end": framed(status, lines, b"") for name, lines in framings.items()},
                **{f"{name}, then a body": framed(status, lines, b"{}") for name, lines in framings.items()},
                **{f"{name}, {what}": framed(status, lines, body) for name, lines in chunk_framed.items() for what, body in whole_chunks.items()},
            }
        )

    def test_a_reply_with_no_framing_is_no_answer_unless_it_is_a_204(self) -> None:
        # The end of the stream would end these bodies, so a cut one could not be told from a whole one.
        self.refused_replies(lambda status: {"no framing, then the end": undeclared(status, b""), "no framing, then a body": undeclared(status, b"{}")})
        found, made = self.answered(CALLS["a rule is set"][0], declared(409, b'{"name":"RuleAlreadyExistsException"}'), undeclared(409, b"{}"))
        self.assertIsInstance(found, RegistryError, "a 409 with no framing replaced the rule")
        self.assertIsInstance(getattr(found, "__cause__", None), AnswerNotWhole, "the call failed for another reason than the reply's framing")
        self.assertEqual(2, len(made), "a call followed the answer with no framing")

    def test_a_whole_answer_that_ends_at_the_deadline_is_a_failure_and_one_that_ends_before_it_stands(self) -> None:
        # A controlled clock moves on while the whole answer is read, so only the check after the read can see that the deadline passed.
        read_rule = CALLS["the rule is read"][0]
        timeout = RegistryClient(ADDRESS).timeout_seconds
        read_whole = registry.whole_reply
        for took, stands in ((timeout, False), (timeout - 0.001, True)):
            with self.subTest(took=took):
                clock = [100.0]

                def whole_then_later(response: Any, took: float = took, clock: list[float] = clock) -> tuple[int, bytes]:
                    answer = read_whole(response)
                    clock[0] += took
                    return answer

                with (
                    mock.patch.object(registry, "time", SimpleNamespace(monotonic=lambda clock=clock: clock[0])),
                    mock.patch.object(registry, "whole_reply", whole_then_later),
                ):
                    found, _ = self.answered(read_rule, declared(200, b'{"ruleType":"COMPATIBILITY","config":"BACKWARD"}'))
                if stands:
                    self.assertEqual("BACKWARD", found)
                else:
                    self.assertIsInstance(found, RegistryError, "an answer that ended at the deadline stood")
                    self.assertIn("did not finish within", str(found))

    def test_control_exact_framing_in_other_letter_cases_stands(self) -> None:
        set_rule = CALLS["a rule is set"][0]
        for name, reply in (
            ("chunked in capitals", head(200, "TRANSFER-ENCODING: Chunked") + b"2\r\n{}\r\n0\r\n\r\n"),
            ("a length in small letters", head(200, "content-length:2") + b"{}"),
        ):
            with self.subTest(name):
                self.assertIsNone(self.answered(set_rule, reply)[0])

    def test_control_a_chunked_answer_with_a_whole_trailer_stands(self) -> None:
        set_rule = CALLS["a rule is set"][0]
        reply = chunked(200, b"{}", ended=False) + b"0\r\nX-Synthetic: 1\r\n\r\n"
        self.assertIsNone(self.answered(set_rule, reply)[0])

    def test_an_answer_over_the_cap_is_a_failure(self) -> None:
        long = padded_to(CAP) + b" "
        self.refused_replies(
            lambda status: {
                "a declared length one over the cap": declared(status, long),
                "chunks one over the cap": chunked(status, long[:10], long[10:]),
                "one chunk one over the cap": chunked(status, long),
            }
        )

    def test_a_body_of_spaces_only_is_not_an_empty_body(self) -> None:
        # A schema is not decoded by the client: it gives the text, which the reader of the schema refuses when it is not JSON.
        self.refused_replies(lambda status: {"spaces": declared(status, b"  \r\n\t"), "one space": chunked(status, b" ")}, but=("a schema is read",))

    def test_control_a_whole_answer_stands_up_to_the_cap(self) -> None:
        body = padded_to(CAP)
        set_rule = CALLS["a rule is set"][0]
        for name, reply in (
            ("a declared length at the cap", declared(200, body)),
            ("chunks up to the cap", chunked(200, body[:10], body[10:])),
            ("an empty body", declared(200, b"")),
            ("a status with no body", head(204)),
        ):
            with self.subTest(name):
                self.assertIsNone(self.answered(set_rule, reply)[0])
        schema, _ = self.answered(CALLS["a schema is read"][0], declared(200, body))
        self.assertEqual(body.decode(), schema)

    def test_any_status_but_the_one_of_the_call_is_no_answer_whatever_its_body_holds(self) -> None:
        """A read stands on a 200 only. A write stands on a 200 or a 204. Any other status, a 206 and the other 2xx and the redirects too, is an error."""
        body = b'{"ruleType":"COMPATIBILITY","config":"BACKWARD","version":"1","contentId":1,"globalId":1}'
        for call_name, (call, before, _) in CALLS.items():
            write = call_name.startswith("a rule is")
            for status in (201, 202, 203, 204, 205, 206, 207, 301, 302, 303, 307, 308):
                if write and status == 204:
                    continue
                with self.subTest(call=call_name, status=status):
                    earlier = [declared(each, b'{"name":"Synthetic"}') for each in before]
                    found, _ = self.answered(call, *earlier, declared(status, body))
                    self.assertIsInstance(found, RegistryError, "the status stood")

    def test_a_field_of_another_json_type_is_no_answer(self) -> None:
        """A content ID that is ``true`` is not the number 1, and a rule that is a number or a list is no rule text."""
        for name, body in (
            ("a content ID that is true", b'{"version":"1","contentId":true,"globalId":1}'),
            ("a global ID that is true", b'{"version":"1","contentId":1,"globalId":true}'),
            ("a content ID that is a float", b'{"version":"1","contentId":1.0,"globalId":1}'),
            ("a content ID that is text", b'{"version":"1","contentId":"1","globalId":1}'),
        ):
            with self.subTest(name):
                found, _ = self.answered(CALLS["the latest version is read"][0], declared(200, body))
                self.assertIsInstance(found, RegistryError)
        for name, body in (
            ("a rule that is a number", b'{"ruleType":"COMPATIBILITY","config":1}'),
            ("a rule that is true", b'{"ruleType":"COMPATIBILITY","config":true}'),
            ("a rule that is a list", b'{"ruleType":"COMPATIBILITY","config":["BACKWARD"]}'),
            ("no rule", b"{}"),
        ):
            with self.subTest(name):
                found, _ = self.answered(CALLS["the rule is read"][0], declared(200, body))
                self.assertIsInstance(found, RegistryError)
        found, _ = self.answered(CALLS["the rule is read"][0], declared(200, b'{"ruleType":"COMPATIBILITY","config":"BACKWARD"}'))
        self.assertEqual("BACKWARD", found)

    def test_a_document_that_names_a_key_twice_is_no_answer(self) -> None:
        for call_name in ("the rule is read", "the latest version is read"):
            with self.subTest(call=call_name):
                found, _ = self.answered(
                    CALLS[call_name][0],
                    declared(200, b'{"ruleType":"COMPATIBILITY","config":"NONE","config":"BACKWARD","version":"1","contentId":1,"globalId":1}'),
                )
                self.assertIsInstance(found, RegistryError)

    def test_control_a_rule_that_is_there_is_replaced(self) -> None:
        found, made = self.answered(CALLS["a rule is set"][0], declared(409, b'{"name":"RuleAlreadyExistsException"}'), declared(204, b""))
        self.assertIsNone(found)
        self.assertEqual([b"POST", b"PUT"], [wire.sent.split(b" ", 1)[0] for wire in made])


# The deadline of a call that is meant to reach it. A call over a real socket must end before twice this time, which a loaded machine meets too.
DEADLINE_SECONDS = 1.0
PAUSE_SECONDS = 0.1
# A deadline for a call that must not reach it: far above the time that the slowest machine needs.
AMPLE_SECONDS = 30.0
# A rule whose reply is long, so that sent one piece for each pause it takes far longer than the deadline, however slow the machine.
LONG_RULE = b'{"ruleType":"COMPATIBILITY","config":"BACKWARD"}' + b" " * 600


# The errors that a send to a client that has closed or shut its end can raise. Any other error of the sending thread fails the test.
CLIENT_GONE = (errno.EPIPE, errno.ECONNRESET, errno.ECONNABORTED, errno.ENOTCONN)


def pieces(*parts: bytes, count: int = 600) -> list[bytes]:
    """The parts, the last one cut into ``count`` pieces."""
    *first, last = parts
    size = max(1, -(-len(last) // count))
    return [*first, *(last[start : start + size] for start in range(0, len(last), size))]


class OneDeadline(unittest.TestCase):
    def exchange(
        self, reply: list[bytes], *, pause: float = PAUSE_SECONDS, connect_seconds: float = 0.0, deadline: float = DEADLINE_SECONDS
    ) -> tuple[object, bool, bytes]:
        """What ``global_rule`` returns or raises when the connection takes ``connect_seconds`` and the reply arrives one piece for each ``pause``, with
        whether the whole reply had been sent when the call ended and the bytes that the client sent. ``self.took`` gets the seconds of the call,
        ``self.connect_left`` the time left of the deadline that the connection was given, ``self.watchdogs`` the time of each watchdog and ``self.reads`` the
        time that the reading of each reply was given."""
        near, far = socket.socketpair()
        self.addCleanup(far.close)
        self.addCleanup(near.close)
        self.near = near
        over, whole = threading.Event(), threading.Event()
        failures: list[Exception] = []
        self.connect_left = float("inf")
        self.watchdogs: list[float] = []
        self.reads: list[float] = []

        def serve() -> None:
            try:
                for piece in reply:
                    if over.wait(pause):
                        return
                    far.sendall(piece)
                whole.set()
                far.shutdown(socket.SHUT_WR)
            except Exception as error:
                if isinstance(error, OSError) and error.errno in CLIENT_GONE:
                    return  # The client has closed its end.
                failures.append(error)
                with contextlib.suppress(OSError):
                    far.shutdown(socket.SHUT_RDWR)  # So the call ends now, not at its deadline.

        def connect(_host: str, _port: int, ends: float) -> socket.socket:
            self.connect_left = ends - time.monotonic()
            time.sleep(connect_seconds)
            near.settimeout(deadline)
            return near

        def watchdog(seconds: float, *arguments: Any) -> threading.Timer:
            self.watchdogs.append(seconds)
            return threading.Timer(seconds, *arguments)

        make_stream = exact_framing.DeadlineStream.__init__

        def stream(made: exact_framing.DeadlineStream, inner: Any, ends: float) -> None:
            self.reads.append(ends - time.monotonic())
            make_stream(made, inner, ends)

        writer = threading.Thread(target=serve)
        with (
            mock.patch.object(registry, "connected_socket", connect),
            mock.patch.object(registry, "threading", SimpleNamespace(Thread=threading.Thread, Timer=watchdog)),
            mock.patch.object(exact_framing.DeadlineStream, "__init__", stream),
        ):
            writer.start()
            started = time.monotonic()
            try:
                found: object = RegistryClient(ADDRESS, timeout_seconds=deadline).global_rule()
            except RegistryError as error:
                found = error
            finally:
                self.took = time.monotonic() - started
                sent_whole = whole.is_set()
                over.set()
                writer.join(timeout=10)
        self.assertFalse(writer.is_alive())
        self.assertEqual([], failures, "the thread that sends the reply failed")
        far.setblocking(False)
        try:
            sent = far.recv(65_536)
        except BlockingIOError:
            sent = b""
        return found, sent_whole, sent

    def assert_out_of_time(self, found: object) -> None:
        self.assertIsInstance(found, RegistryError, "the answer stood")
        self.assertIn(f"did not finish within {DEADLINE_SECONDS:g} seconds", str(found))

    def test_a_reply_that_trickles_past_the_deadline_is_a_failure_at_the_deadline(self) -> None:
        body = LONG_RULE
        framed = chunked(200, body)
        plain = declared(200, body)
        for name, reply in (
            ("headers", pieces(plain)),
            ("a declared body", pieces(plain[: -len(body)], body)),
            ("a chunked body and its trailer", pieces(head(200, "Transfer-Encoding: chunked"), framed.split(b"\r\n\r\n", 1)[1])),
        ):
            with self.subTest(name):
                found, sent_whole, _ = self.exchange(reply)
                self.assert_out_of_time(found)
                self.assertFalse(sent_whole, "the call ended only after the whole reply had come")
                self.assertLessEqual(self.connect_left, DEADLINE_SECONDS, "the connection was given more than the deadline")
                self.assertEqual([DEADLINE_SECONDS], self.watchdogs, "the watchdog was not set to the deadline")
                self.assertEqual(1, len(self.reads), "the reply was not read under one deadline")
                self.assertLessEqual(self.reads[0], DEADLINE_SECONDS, "the reply was given more than the deadline")
                self.assertLess(self.took, 2 * DEADLINE_SECONDS, "the call ended long after its deadline")

    def test_a_connection_that_is_made_after_the_deadline_sends_no_request(self) -> None:
        # No reply waits unread at the client's end, so its close is a plain end of stream on Linux too, not a reset that hides what it sent.
        found, _, sent = self.exchange([], connect_seconds=DEADLINE_SECONDS + 0.2)
        self.assert_out_of_time(found)
        self.assertEqual(b"", sent)

    def test_a_refused_reply_leaves_no_socket_open_while_its_error_is_held(self) -> None:
        for name, reply in (
            ("short of its declared length", declared(200, b"{}", 10)),
            ("chunks with no last one", chunked(200, b"{}", ended=False)),
            ("a chunk cut short", head(200, "Transfer-Encoding: chunked") + b"10\r\n{}"),
            ("over the cap", declared(200, b"x" * (registry.BODY_LIMIT_BYTES + 1), registry.BODY_LIMIT_BYTES + 1)[:200]),
            ("framing that is not exact", head(409, "Transfer-Encoding: chunked ")),
        ):
            with self.subTest(name):
                found, _, _ = self.exchange([reply], pause=0.01)
                self.assertIsInstance(found, RegistryError, "the answer stood")
                self.assertEqual(-1, self.near.fileno(), "the socket of the refused reply is open")

    def test_control_a_reply_that_trickles_inside_the_deadline_stands(self) -> None:
        body = b'{"ruleType":"COMPATIBILITY","config":"BACKWARD"}'
        found, _, sent = self.exchange(pieces(declared(200, body)[: -len(body)], body, count=4), pause=0.02, deadline=AMPLE_SECONDS)
        self.assertEqual("BACKWARD", found)
        self.assertTrue(sent.startswith(b"GET /apis/registry/v3/admin/rules/COMPATIBILITY "))


# Addresses of the range that RFC 5737 keeps for documentation.
ADDRESSES = [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (f"192.0.2.{number}", 8080)) for number in (1, 2, 3)]
# How long a stalled lookup or connection stays in the way when nothing releases it.
STALL_SECONDS = 30.0


class ConnectionClock:
    """The monotonic clock of the registry client, which moves only when a stand-in says that something took time."""

    def __init__(self) -> None:
        self.now = 100.0

    def monotonic(self) -> float:
        return self.now

    def take(self, seconds: float) -> None:
        self.now += seconds


def recorded_lookup(clock: ConnectionClock, asked: list[float], *, stalls: bool) -> type[Future[Any]]:
    """The future of the address lookup, which keeps in ``asked`` the time that the client gives each wait for it. The wait for a lookup that ``stalls``
    takes that time; the wait for one that answers is given ``AMPLE_SECONDS``, so a thread that starts late on a loaded machine is still in time."""

    class Lookup(Future[Any]):
        def result(self, timeout: float | None = None) -> Any:
            if timeout is None:
                raise AssertionError("the wait for the lookup has no timeout")
            asked.append(timeout)
            try:
                return super().result(timeout if stalls else AMPLE_SECONDS)
            except TimeoutError:
                clock.take(timeout)
                raise

    return Lookup


class Attempt(Wire):
    """A stand-in for the socket of one connection attempt, whose connection takes ``seconds`` and then fails with ``failure``, or holds when there is none. A
    connection that its timeout does not leave room for ends at the timeout, as a socket's does. The time passes on the clock of the call."""

    def __init__(self, seconds: float, failure: type[OSError] | None) -> None:
        super().__init__(declared(200, b'{"ruleType":"COMPATIBILITY","config":"BACKWARD"}'))
        self.seconds, self.failure = seconds, failure
        self.timeouts: list[float] = []
        self.asked = False
        self.closed = False
        self.clock = ConnectionClock()

    def settimeout(self, seconds: float) -> None:
        self.timeouts.append(seconds)

    def setsockopt(self, *_: object) -> None:
        return None

    def connect(self, address: object) -> None:
        self.asked = True
        allowed = self.timeouts[-1]
        self.clock.take(min(self.seconds, allowed))
        if self.seconds > allowed:
            raise TimeoutError("synthetic")
        if self.failure is not None:
            raise self.failure("synthetic")

    def shutdown(self, how: int) -> None:
        return None

    def close(self) -> None:
        self.closed = True


class ConnectionDeadline(unittest.TestCase):
    """The lookup and the sockets are stood in at the ``socket`` module. No address is looked up and nothing is sent to a network."""

    def called(
        self,
        lookup: Callable[..., object],
        attempts: list[Attempt],
        deadline: float = DEADLINE_SECONDS,
        setup: float = 0.0,
        *,
        stalls: bool = False,
    ) -> tuple[object, list[Attempt]]:
        """What ``global_rule`` returns or raises with ``lookup`` as the address lookup and ``attempts`` as the sockets that are made in turn, each in ``setup``
        seconds, with the sockets that were made. ``self.waits`` gets the time that each wait for the lookup was given."""
        waiting, made = list(attempts), []
        clock = ConnectionClock()
        self.waits: list[float] = []

        def make(*_: object, **__: object) -> Attempt:
            clock.take(setup)
            made.append(waiting.pop(0))
            made[-1].clock = clock
            return made[-1]

        with (
            mock.patch.object(registry, "time", SimpleNamespace(monotonic=clock.monotonic)),
            mock.patch.object(registry, "Future", recorded_lookup(clock, self.waits, stalls=stalls)),
            mock.patch.object(socket, "getaddrinfo", lookup),
            mock.patch.object(socket, "socket", make),
        ):
            try:
                found: object = RegistryClient(ADDRESS, timeout_seconds=deadline).global_rule()
            except RegistryError as error:
                found = error
        return found, made

    def assert_seconds(self, expected: list[float], found: list[float]) -> None:
        """The times that were given, to the microsecond: sums on the clock are not exact."""
        self.assertEqual(expected, [round(seconds, 6) for seconds in found])

    def assert_out_of_time(self, found: object) -> None:
        self.assertIsInstance(found, RegistryError, "the answer stood")
        self.assertIn(f"did not finish within {DEADLINE_SECONDS:g} seconds", str(found))

    def test_a_lookup_that_stalls_past_the_deadline_ends_the_call_at_the_deadline_and_connects_nothing(self) -> None:
        release, answered, lookups = threading.Event(), threading.Event(), []

        def stalled(*_: object, **__: object) -> object:
            lookups.append(threading.current_thread())
            release.wait(STALL_SECONDS)
            answered.set()
            return ADDRESSES[:1]

        found, made = self.called(stalled, [Attempt(0.0, None)], stalls=True)
        self.assertFalse(answered.is_set(), "the call ended only after the lookup had answered")
        self.assert_seconds([DEADLINE_SECONDS], self.waits)
        release.set()
        for lookup in lookups:
            if lookup is not threading.current_thread():
                lookup.join(timeout=10)
                self.assertFalse(lookup.is_alive())
        self.assert_out_of_time(found)
        self.assertEqual([], made, "a connection was started after the deadline")

    def test_each_attempt_gets_only_the_time_that_is_left_of_the_one_deadline(self) -> None:
        attempts = [Attempt(0.3, ConnectionRefusedError), Attempt(0.3, ConnectionRefusedError), Attempt(0.0, None)]
        found, made = self.called(lambda *_, **__: ADDRESSES, attempts, deadline=AMPLE_SECONDS)
        self.assertEqual("BACKWARD", found)
        self.assertEqual(3, len(made))
        self.assert_seconds([AMPLE_SECONDS], self.waits)
        for attempt, left in zip(made, (AMPLE_SECONDS, AMPLE_SECONDS - 0.3, AMPLE_SECONDS - 0.6), strict=True):
            self.assertTrue(attempt.asked, "a socket was made and no connection was asked of it")
            self.assert_seconds([left], attempt.timeouts)
        self.assertEqual([True, True], [attempt.closed for attempt in made[:2]], "a socket of a failed attempt is open")

    def test_addresses_that_do_not_answer_share_the_deadline_and_no_attempt_starts_after_it(self) -> None:
        attempts = [Attempt(STALL_SECONDS, None) for _ in ADDRESSES]
        found, made = self.called(lambda *_, **__: ADDRESSES, attempts)
        self.assert_out_of_time(found)
        self.assertEqual(1, len(made))
        self.assertTrue(made[0].closed)
        self.assert_seconds([DEADLINE_SECONDS], made[0].timeouts)

    def test_the_connection_gets_only_the_time_that_is_left_when_its_socket_is_made(self) -> None:
        found, made = self.called(lambda *_, **__: ADDRESSES[:1], [Attempt(0.0, None)], deadline=AMPLE_SECONDS, setup=0.5)
        self.assertEqual("BACKWARD", found)
        self.assertTrue(made[0].asked, "a socket was made and no connection was asked of it")
        self.assert_seconds([AMPLE_SECONDS - 0.5], made[0].timeouts)

    def test_a_socket_that_is_made_after_the_deadline_is_closed_and_asked_for_no_connection(self) -> None:
        attempts = [Attempt(0.0, None) for _ in ADDRESSES]
        found, made = self.called(lambda *_, **__: ADDRESSES, attempts, setup=DEADLINE_SECONDS + 0.1)
        self.assert_out_of_time(found)
        self.assertEqual([(False, [], True)], [(attempt.asked, attempt.timeouts, attempt.closed) for attempt in made])

    def test_a_lookup_or_every_address_that_fails_is_named_by_its_error(self) -> None:
        def unknown(*_: object, **__: object) -> object:
            raise socket.gaierror(socket.EAI_NONAME, "synthetic")

        refused = [Attempt(0.0, ConnectionRefusedError) for _ in ADDRESSES]
        for name, lookup, attempts, error in (
            ("the lookup fails", unknown, [], "gaierror"),
            ("every address refuses", lambda *_, **__: ADDRESSES, refused, "ConnectionRefusedError"),
            ("the lookup gives no address", lambda *_, **__: [], [], "OSError"),
        ):
            with self.subTest(name):
                found, made = self.called(lookup, attempts, deadline=AMPLE_SECONDS)
                self.assertIsInstance(found, RegistryError)
                self.assertTrue(str(found).endswith(f" failed: {error}"), str(found))
                self.assertEqual([True] * len(made), [attempt.closed for attempt in made])


class RegisteredVersion(unittest.TestCase):
    """A registered version is read from the registry's answer only when each of its fields has its exact JSON type: the version a string, the IDs integers."""

    def test_a_version_that_is_missing_or_not_a_string_is_no_registered_version(self) -> None:
        named = {"groupId": "group", "artifactId": "artifact", "artifactType": "AVRO"}
        for name, version in (
            ("no version", {**named, "contentId": 7, "globalId": 9}),
            ("a number", {**named, "version": 2, "contentId": 7, "globalId": 9}),
            ("null", {**named, "version": None, "contentId": 7, "globalId": 9}),
            ("a list", {**named, "version": ["2"], "contentId": 7, "globalId": 9}),
        ):
            with self.subTest(name), self.assertRaises(RegistryError):
                RegistryClient.registered("group", "artifact", version)

    def test_control_a_version_with_a_string_and_two_integer_ids_is_registered(self) -> None:
        self.assertEqual(
            registry.Registered("group", "artifact", "2", 7, 9),
            RegistryClient.registered(
                "group", "artifact", {"groupId": "group", "artifactId": "artifact", "artifactType": "AVRO", "version": "2", "contentId": 7, "globalId": 9}
            ),
        )


if __name__ == "__main__":
    unittest.main()
