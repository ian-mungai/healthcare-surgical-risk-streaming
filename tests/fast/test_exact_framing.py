"""The shared reading rule for a reply of the project's services (``scripts/exact_framing.py``) and its copies that run on the host.

Failure modes covered here:

- curl prints a reply with no framing, a header block that is cut before its blank line, two ``Content-Length`` headers or ``Content-Length`` together with
  chunked, exits 0 and its output is taken as an answer.
- curl exits 0 for a chunk list that ends with a line feed alone or after the last carriage return, and prints a trailer after the body. The output is read
  as the bytes of ``curl --include --raw``, so every chunk, the last chunk with its blank line and every trailer are checked, and no trailer reaches the
  body.
- A line end of text hides a stray carriage return in the header block and shortens a body of line ends under its cap. The output is read as bytes.
- The newline of a ``--write-out`` suffix ends a cut header block, so a cut reply is read as whole. The callers add no suffix, and a status line and one header
  with no blank line are refused.
- A body over the cap is cut at the cap, or read without a bound, and stands as the answer.
- A copy of the rule that runs on the host differs from the rule that the project's own code runs.
"""

from __future__ import annotations

import ast
import http.client
import io
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import exact_framing
from scripts.exact_framing import AnswerNotWhole, WholeResponse, curl_reply, strict_json, whole_reply
from scripts.project_config import ROOT
from tests.fast.framing_wire import (
    Wire,
    chunked,
    chunked_ending,
    close_delimited,
    curl_like,
    curl_not_whole,
    cut_headers,
    declared,
    head,
    length_and_chunked,
    not_whole,
    over_cap,
    over_cap_with_line_ends,
    stood_connections,
    two_lengths,
    with_trailer,
)

CANONICAL = ROOT / "scripts" / "exact_framing.py"
HOST_COPY = ROOT / "ansible" / "roles" / "secret_files" / "module_utils" / "exact_framing.py"
GUARD = ROOT / "ansible" / "roles" / "airbyte" / "files" / "nessie_main_guard.py"
BLOCK_START = "# Copy of scripts/exact_framing.py:"
BLOCK_END = "# End of the copy of scripts/exact_framing.py."
GUARD_NAMES = {
    "DEFAULT_BODY_LIMIT_BYTES",
    "LINE_END",
    "LINE_LIMIT_BYTES",
    "CHUNK_SIZE_LINE",
    "CONTENT_LENGTH",
    "NO_CONTENT",
    "FIELD_LINE",
    "STATUS_LINE",
    "DEFAULT_READ_SECONDS",
    "AnswerNotWhole",
    "DeadlineStream",
    "LineKeeper",
    "WholeResponse",
    "chunked_body",
    "require_exact_framing",
    "whole_reply",
    "reject_repeats",
    "strict_json",
    "JSON_KINDS",
    "json_value",
}


def printed(reply: bytes) -> bytes:
    """The exact output of ``curl --include --raw`` for ``reply``, as the process launcher gives it with its newlines kept."""
    return curl_like(reply, include=True, write_out=False, raw=True)


class CurlOutput(unittest.TestCase):
    def test_a_header_block_that_does_not_frame_the_body_exactly_is_no_answer(self) -> None:
        replies = {
            "no framing, 200": close_delimited(200, b"{}"),
            "no framing, 409": close_delimited(409, b"{}"),
            "cut after the framing header": cut_headers(200),
            "cut after the status line": b"HTTP/1.1 409 Synthetic\r\n",
            "two lengths": two_lengths(200, b"{}"),
            "a length and chunked": length_and_chunked(200, b"{}"),
            "a coding that is not chunked": head(200, "Transfer-Encoding: gzip, chunked") + b"{}",
            "a length that is a word": head(200, "Content-Length: two") + b"{}",
            "a line with no colon": head(200, "synthetic line", "Content-Length: 2") + b"{}",
            "a header block that ends with line feeds alone": b"HTTP/1.1 200 Synthetic\nContent-Length: 2\n\n{}",
            "a body that is shorter than its length": head(200, "Content-Length: 3") + b"{}",
            "a body that is longer than its length": head(200, "Content-Length: 1") + b"{}",
            "a 204 with a body and no framing": head(204) + b"{}",
            "a 204 that declares one byte": head(204, "Content-Length: 1") + b"x",
            "a 304 that declares one byte": head(304, "Content-Length: 1") + b"x",
            "a header with a NUL byte": head(200, "Content-Length: 2", "X-Synthetic: a\x00b") + b"{}",
            "a header with a control byte": head(200, "Content-Length: 2", "X-Synthetic: a\x07b") + b"{}",
        }
        for name, reply in replies.items():
            with self.subTest(reply=name), self.assertRaises(AnswerNotWhole):
                curl_reply(printed(reply))

    def test_chunk_framing_that_curl_accepts_but_is_not_whole_is_no_answer(self) -> None:
        for name, reply in curl_not_whole(200, b'{"a": 1}').items():
            for status in (200, 409):
                with self.subTest(reply=name, status=status), self.assertRaises(AnswerNotWhole):
                    curl_reply(printed(reply.replace(b"HTTP/1.1 200", f"HTTP/1.1 {status}".encode())))
        wrong_chunks = {
            "a size that is not hexadecimal": chunked_ending(200, b"{}", b"0\r\n\r\n").replace(b"2\r\n{}", b"zz\r\n{}"),
            "data that is shorter than its size": head(200, "Transfer-Encoding: chunked") + b"5\r\n{}\r\n0\r\n\r\n",
            "data with no line end after it": head(200, "Transfer-Encoding: chunked") + b"2\r\n{}0\r\n\r\n",
            "bytes after the blank line": chunked_ending(200, b"{}", b"0\r\n\r\n") + b"x",
            "a trailer with a control byte": chunked_ending(200, b"{}", b"0\r\nX-Synthetic: a\x01b\r\n\r\n"),
            "a trailer name with a space": chunked_ending(200, b"{}", b"0\r\nX Synthetic: a\r\n\r\n"),
            "a bare line feed in the size line": head(200, "Transfer-Encoding: chunked") + b"2\n{}\r\n0\r\n\r\n",
            "no last chunk": head(200, "Transfer-Encoding: chunked") + b"2\r\n{}\r\n",
        }
        for name, reply in wrong_chunks.items():
            with self.subTest(reply=name), self.assertRaises(AnswerNotWhole):
                curl_reply(printed(reply))

    def test_output_with_no_header_block_is_no_answer(self) -> None:
        for name, output in (
            ("nothing", b""),
            ("a body alone", b"{}\r\n"),
            ("a body and a status suffix", b"{}\r\n\r\n200"),
            ("interim only", b"HTTP/1.1 100 Go\r\n\r\n"),
        ):
            with self.subTest(name), self.assertRaises(AnswerNotWhole):
                curl_reply(output)

    def test_the_output_is_read_as_bytes_and_never_as_text(self) -> None:
        with self.assertRaises(TypeError):
            curl_reply("HTTP/1.1 204 Synthetic\r\n\r\n")  # type: ignore[arg-type]

    def test_a_body_that_is_not_utf_8_is_no_answer(self) -> None:
        with self.assertRaises(AnswerNotWhole):
            curl_reply(printed(declared(200, b"\xff\xfe")))

    def test_control_a_framed_reply_gives_its_status_and_its_whole_body(self) -> None:
        body = '{"a": 1}\n\n{"b": 2}\r\n'
        for name, reply, found in (
            ("a length", declared(200, body.encode()), (200, body)),
            ("a body of line ends alone", declared(200, b"\r\n\n\r"), (200, "\r\n\n\r")),
            ("chunks", chunked(409, body.encode()), (409, body)),
            ("chunks and a trailer", with_trailer(200, body.encode()), (200, body)),
            ("chunks with an extension", chunked_ending(200, b"{}", b"0;x=y\r\n\r\n").replace(b"2\r\n{}", b"2;a=b\r\n{}"), (200, "{}")),
            ("no body", chunked(200, b""), (200, "")),
            ("a 204 with no framing", head(204), (204, "")),
            ("a 204 with a zero length", head(204, "Content-Length: 0"), (204, "")),
            ("a trailer with a tab and a high byte", chunked_ending(200, b"{}", b"0\r\nX-Synthetic: a\tb\xe9\r\n\r\n"), (200, "{}")),
            ("an interim block first", b"HTTP/1.1 100 Continue\r\n\r\n" + declared(200, body.encode()), (200, body)),
        ):
            with self.subTest(reply=name):
                self.assertEqual(found, curl_reply(printed(reply)))

    def test_a_body_over_the_cap_is_no_answer_and_one_at_the_cap_stands(self) -> None:
        self.assertEqual(16_000_000, exact_framing.DEFAULT_BODY_LIMIT_BYTES)
        self.assertEqual((200, "x" * 8), curl_reply(printed(declared(200, b"x" * 8)), limit=8))
        self.assertEqual((200, "x" * 8), curl_reply(printed(chunked(200, b"x" * 8)), limit=8))
        for name, reply in (("a length", declared(200, b"x" * 9)), ("chunks", chunked(200, b"x" * 9))):
            with self.subTest(name), self.assertRaises(AnswerNotWhole) as refused:
                curl_reply(printed(reply), limit=8)
            self.assertTrue(refused.exception.over_cap)

    def test_a_body_one_byte_over_the_default_cap_is_no_answer_even_when_it_is_made_of_line_ends(self) -> None:
        cap = exact_framing.DEFAULT_BODY_LIMIT_BYTES
        for name, reply in (("json", over_cap(200, cap)), ("line ends", over_cap_with_line_ends(200, cap))):
            with self.subTest(name), self.assertRaises(AnswerNotWhole) as refused:
                curl_reply(printed(reply))
            self.assertTrue(refused.exception.over_cap)
        self.assertEqual((200, "\r\n" * (cap // 2)), curl_reply(printed(declared(200, b"\r\n" * (cap // 2)))))


class HttpClientReplies(unittest.TestCase):
    def read(self, reply: bytes, limit: int | None = None) -> tuple[int, bytes]:
        connection = http.client.HTTPConnection("127.0.0.1", 1, timeout=1)
        connection.response_class = WholeResponse
        with stood_connections(reply):
            connection.request("GET", "/")
            with connection.getresponse() as response:
                return whole_reply(response, limit)

    def test_a_reply_that_is_not_whole_is_no_answer(self) -> None:
        for status in (200, 409):
            for name, reply in not_whole(status, b"{}").items():
                with self.subTest(reply=name, status=status), self.assertRaises(AnswerNotWhole) as refused:
                    self.read(reply)
                self.assertFalse(refused.exception.over_cap)

    def test_a_body_over_the_cap_is_no_answer_by_its_length_and_in_chunks(self) -> None:
        for name, reply in (("a length", declared(200, b"x" * 9)), ("chunks", chunked(200, b"x" * 9))):
            with self.subTest(name), self.assertRaises(AnswerNotWhole) as refused:
                self.read(reply, limit=8)
            self.assertTrue(refused.exception.over_cap)
        with self.assertRaises(AnswerNotWhole):
            self.read(over_cap(200, exact_framing.DEFAULT_BODY_LIMIT_BYTES))

    def test_control_a_whole_reply_stands_up_to_the_cap(self) -> None:
        for name, reply, found in (
            ("a length at the cap", declared(200, b"x" * 8), (200, b"x" * 8)),
            ("chunks at the cap", chunked(409, b"x" * 8), (409, b"x" * 8)),
            ("a 204", head(204), (204, b"")),
        ):
            with self.subTest(name):
                self.assertEqual(found, self.read(reply, limit=8))

    def test_control_the_stand_in_socket_gets_the_request(self) -> None:
        with stood_connections(declared(200, b"")) as made:
            connection = http.client.HTTPConnection("127.0.0.1", 1, timeout=1)
            connection.request("GET", "/synthetic")
        self.assertIsInstance(made[0], Wire)
        self.assertTrue(made[0].sent.startswith(b"GET /synthetic "))


def definitions(source: str) -> dict[str, str]:
    """Each function, class and constant of a module, by name, as its syntax tree without line numbers."""
    found: dict[str, str] = {}
    for node in ast.parse(source).body:
        if isinstance(node, ast.FunctionDef | ast.ClassDef):
            found[node.name] = ast.dump(node)
        elif isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            found[node.targets[0].id] = ast.dump(node)
    return found


class BodylessStatuses(unittest.TestCase):
    """A 1xx, a 204 and a 304 carry no body: a length other than 0 or any coding is no answer, and no framing at all stands."""

    def read(self, reply: bytes) -> tuple[int, bytes]:
        connection = http.client.HTTPConnection("127.0.0.1", 1, timeout=1)
        connection.response_class = WholeResponse
        with stood_connections(reply):
            connection.request("GET", "/")
            with connection.getresponse() as response:
                return whole_reply(response)

    def test_a_declared_body_or_a_coding_is_no_answer_for_every_status_without_a_body(self) -> None:
        for status in (102, 103, 204, 304):
            for name, headers in (
                ("a length of 1", ("Content-Length: 1",)),
                ("chunked", ("Transfer-Encoding: chunked",)),
                ("a length of 0 and chunked", ("Content-Length: 0", "Transfer-Encoding: chunked")),
            ):
                reply = head(status, *headers, "Connection: close") + (b"1\r\nx\r\n0\r\n\r\n" if "chunked" in name else b"x")
                with self.subTest(status=status, reply=name), self.assertRaises(AnswerNotWhole):
                    self.read(reply)
                with self.subTest(status=status, reply=name, reader="curl"), self.assertRaises(AnswerNotWhole):
                    curl_reply(printed(reply))

    def test_control_a_status_without_a_body_stands_with_a_zero_length_or_none(self) -> None:
        for status in (102, 103, 204, 304):
            for name, reply in (("no framing", head(status, "Connection: close")), ("a zero length", head(status, "Content-Length: 0", "Connection: close"))):
                with self.subTest(status=status, reply=name):
                    self.assertEqual((status, b""), self.read(reply))
                if status >= 200:
                    with self.subTest(status=status, reply=name, reader="curl"):
                        self.assertEqual((status, ""), curl_reply(printed(reply)))


class FieldLines(unittest.TestCase):
    """Every field line of the Python reader is in the form of RFC 9112: a token, a colon, a value with no control byte and a CRLF."""

    def test_a_field_line_that_is_not_in_that_form_is_no_answer_for_the_python_reader_too(self) -> None:
        for name, reply in {
            "a NUL in a value": head(200, "Content-Length: 2", "X-Synthetic: a\x00b") + b"{}",
            "a control byte in a value": head(200, "Content-Length: 2", "X-Synthetic: a\x7fb") + b"{}",
            "a control byte in a name": head(200, "X\x01Name: a", "Content-Length: 2") + b"{}",
            "a space in a name": head(200, "X Name: a", "Content-Length: 2") + b"{}",
            "a line feed ending a field line": b"HTTP/1.1 200 Synthetic\r\nX-Synthetic: a\nContent-Length: 2\r\n\r\n{}",
            "a folded field line": head(200, "X-Synthetic: a", " folded", "Content-Length: 2") + b"{}",
            "a NUL in the reason phrase": b"HTTP/1.1 200 Syn\x00thetic\r\nContent-Length: 2\r\n\r\n{}",
            "a status line with a colon as a header line": head(200, "HTTP/1.1 200 OK: fake", "Content-Length: 2") + b"{}",
            "a status line as the last header line": head(200, "Content-Length: 2", "HTTP/1.1 200 OK: fake") + b"{}",
            "a status line as a header line of an interim block": head(100, "HTTP/1.1 200 OK: fake") + head(200, "Content-Length: 2") + b"{}",
        }.items():
            with self.subTest(reply=name), self.assertRaises(AnswerNotWhole):
                HttpClientReplies().read(reply)

    def test_control_a_field_line_with_a_tab_a_space_and_a_high_byte_in_its_value_stands(self) -> None:
        reply = head(200, "X-Synthetic: a\tb \u00e9", "Content-Length: 2") + b"{}"
        self.assertEqual((200, b"{}"), HttpClientReplies().read(reply))

    def test_control_the_status_line_of_a_reply_after_an_interim_block_stands(self) -> None:
        reply = head(100, "X-Synthetic: interim") + head(200, "Content-Length: 2") + b"{}"
        self.assertEqual((200, b"{}"), HttpClientReplies().read(reply))


class RepeatedKeys(unittest.TestCase):
    def test_a_key_that_is_repeated_at_any_depth_is_refused(self) -> None:
        for text in ('{"available": false, "available": true}', '{"a": {"b": 1, "b": 2}}', '[{"a": 1, "a": 1}]'):
            with self.subTest(text), self.assertRaises(ValueError):
                strict_json(text)

    def test_control_a_document_with_distinct_keys_is_decoded(self) -> None:
        self.assertEqual({"available": True, "a": [1, {"b": 2}]}, strict_json('{"available": true, "a": [1, {"b": 2}]}'))


class TypedReader(unittest.TestCase):
    """Rule R8: a value at a path counts only when every step is a JSON object and the value has exactly the JSON type asked for."""

    DOCUMENT = '{"a": {"text": "t", "number": 7, "flag": true, "items": [1], "object": {}, "none": null, "real": 7.0, "zero": 0, "false": false}}'

    def test_each_kind_is_read_at_its_path_in_its_exact_type(self) -> None:
        document = strict_json(self.DOCUMENT)
        for kind, key, value in ((str, "text", "t"), (int, "number", 7), (bool, "flag", True), (list, "items", [1]), (dict, "object", {})):
            with self.subTest(key=key):
                self.assertEqual(value, exact_framing.json_value(document, kind, "a", key))
        self.assertIs(False, exact_framing.json_value(document, bool, "a", "false"))
        self.assertEqual(0, exact_framing.json_value(document, int, "a", "zero"))
        self.assertEqual(document, exact_framing.json_value(document, dict))

    def test_another_type_a_missing_step_or_a_step_that_is_no_object_is_no_value(self) -> None:
        document = strict_json(self.DOCUMENT)
        cases: tuple[tuple[Any, type, tuple[str, ...]], ...] = (
            (document, int, ("a", "flag")),
            (document, bool, ("a", "number")),
            (document, int, ("a", "real")),
            (document, str, ("a", "number")),
            (document, list, ("a", "object")),
            (document, dict, ("a", "items")),
            (document, str, ("a", "none")),
            (document, str, ("a", "missing")),
            (document, str, ("missing", "text")),
            (document, str, ("a", "items", "0")),
            (document, str, ("a", "text", "t")),
            ([{"a": "t"}], str, ("a",)),
            (None, str, ("a",)),
            ("abc", str, ("a",)),
            (123, str, ()),
        )
        for value, kind, path in cases:
            with self.subTest(value=value, kind=kind, path=path):
                self.assertIsNone(exact_framing.json_value(value, kind, *path))

    def test_a_kind_that_is_no_json_type_is_refused(self) -> None:
        kinds: tuple[Any, ...] = (float, tuple, object, type(None))
        for kind in kinds:
            with self.subTest(kind=kind), self.assertRaises(TypeError):
                exact_framing.json_value({}, kind)


class AbsentReader(unittest.TestCase):
    """Rule R9: a check that nothing came back at a path passes only when the key is missing or its value is null; a value of any other type there, or at
    any step on the path, is something that came back."""

    def test_a_missing_key_or_a_null_is_absent(self) -> None:
        cases: tuple[tuple[Any, tuple[str, ...]], ...] = (
            ({}, ("data", "data")),
            ({"data": {}}, ("data", "data")),
            ({"data": None}, ("data", "data")),
            ({"data": {"data": None}}, ("data", "data")),
            (strict_json('{"auth": {"client_token": null}}'), ("auth", "client_token")),
            (None, ("auth",)),
            (None, ()),
        )
        for document, path in cases:
            with self.subTest(document=document, path=path):
                self.assertTrue(exact_framing.json_absent(document, *path))

    def test_a_value_of_any_type_at_the_key_or_at_a_step_is_not_absent(self) -> None:
        cases: tuple[tuple[Any, tuple[str, ...]], ...] = (
            ({"data": "secret-leak"}, ("data", "data")),
            ({"data": {"data": "secret-leak"}}, ("data", "data")),
            ({"data": {"data": {"data": "secret-leak"}}}, ("data", "data")),
            ({"data": ["x"]}, ("data", "data")),
            ({"data": {"data": ["x"]}}, ("data", "data")),
            ({"data": {"data": {}}}, ("data", "data")),
            ({"data": {"data": []}}, ("data", "data")),
            ({"data": {"data": ""}}, ("data", "data")),
            ({"data": {"data": 0}}, ("data", "data")),
            ({"data": {"data": False}}, ("data", "data")),
            ({"data": 0}, ("data", "data")),
            ({"auth": {"client_token": 123}}, ("auth", "client_token")),
            ({"auth": 123}, ("auth", "client_token")),
            ({"auth": ["x"]}, ("auth", "client_token")),
            ("abc", ("auth",)),
            ([], ("auth",)),
            ({}, ()),
        )
        for document, path in cases:
            with self.subTest(document=document, path=path):
                self.assertFalse(exact_framing.json_absent(document, *path))


class TotalDeadline(unittest.TestCase):
    """A reply is read within one total time, not only within a time for each wait: a body that arrives a byte at a time is cut at the deadline."""

    def test_a_read_after_the_deadline_is_a_timeout_whatever_the_stream_is(self) -> None:
        stream = exact_framing.DeadlineStream(io.BytesIO(b"abc"), time.monotonic() - 1)
        with self.assertRaises(TimeoutError):
            stream.readinto(bytearray(3))
        self.assertEqual(3, exact_framing.DeadlineStream(io.BytesIO(b"abc"), time.monotonic() + 60).readinto(bytearray(3)))

    def test_every_reply_has_a_total_deadline_when_its_caller_names_none(self) -> None:
        self.assertEqual(300.0, WholeResponse.deadline_seconds)
        clock = iter([0.0, *([10_000.0] * 50)])
        with mock.patch("scripts.exact_framing.time.monotonic", lambda: next(clock)), self.assertRaises(TimeoutError):
            HttpClientReplies().read(declared(200, b"{}"))


class TimedWire:
    """A stand-in for a connected socket that keeps its timeout as a socket does."""

    def __init__(self, seconds: float | None) -> None:
        self.seconds = seconds

    def gettimeout(self) -> float | None:
        return self.seconds

    def settimeout(self, seconds: float | None) -> None:
        self.seconds = seconds


class TimedStream(io.RawIOBase):
    """The raw stream of a stand-in socket, which notes the timeout that each of its reads waits with."""

    def __init__(self, wire: TimedWire) -> None:
        super().__init__()
        self._sock = wire
        self.waits: list[float | None] = []

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        self.waits.append(self._sock.gettimeout())
        buffer[:1] = b"x"
        return 1


class EachWait(unittest.TestCase):
    """The total deadline only shortens a wait: each read waits the caller's own socket timeout or the time that is left, whichever is shorter."""

    def waits(self, caller_seconds: float | None, left_seconds: float) -> tuple[list[float | None], TimedWire]:
        wire = TimedWire(caller_seconds)
        raw = TimedStream(wire)
        exact_framing.DeadlineStream(raw, time.monotonic() + left_seconds).readinto(bytearray(1))
        return raw.waits, wire

    def test_a_read_waits_no_longer_than_the_callers_own_timeout_when_more_of_the_deadline_is_left(self) -> None:
        found, _ = self.waits(0.5, 300.0)
        self.assertEqual([0.5], found)

    def test_the_socket_has_the_callers_own_timeout_again_after_a_read(self) -> None:
        _, wire = self.waits(0.5, 300.0)
        self.assertEqual(0.5, wire.seconds)

    def test_control_a_read_waits_no_longer_than_the_time_that_is_left_when_the_callers_timeout_is_longer(self) -> None:
        for caller_seconds in (60.0, None):
            with self.subTest(caller_seconds=caller_seconds):
                found, _ = self.waits(caller_seconds, 1.0)
                self.assertEqual(1, len(found))
                self.assertTrue(found[0] is not None and 0.5 < found[0] <= 1.0, found)


class HostCopies(unittest.TestCase):
    def test_the_module_utils_copy_is_byte_identical(self) -> None:
        self.assertEqual(CANONICAL.read_bytes(), HOST_COPY.read_bytes())

    def test_each_definition_of_the_cutover_guards_copy_is_the_rules_own(self) -> None:
        source = GUARD.read_text()
        block = definitions(source[source.index(BLOCK_START) : source.index(BLOCK_END)])
        self.assertEqual(GUARD_NAMES, set(block))
        rule, whole = definitions(CANONICAL.read_text()), definitions(source)
        for name in sorted(GUARD_NAMES):
            with self.subTest(name):
                self.assertEqual(rule[name], block[name])
                self.assertEqual(rule[name], whole[name], "a later definition of the script replaces the copy")

    def test_the_rule_parses_as_the_host_python(self) -> None:
        ast.parse(CANONICAL.read_text(), filename=Path(CANONICAL).name, feature_version=(3, 12))


if __name__ == "__main__":
    unittest.main()
