"""The one strict reader of an HTTP reply, shared by every client of the project's own services: Airbyte, Nessie, the tag step and the ingestion runner's
host helpers for Dagster and Nessie.

``http.client`` parses the status line and the header lines. urllib3 (major version 2: 2.0.7 on the host's system Python, 2.8.0 in the images) checks
that every header line parsed, reads the headers into its ``HTTPHeaderDict``, judges the framing (``chunked``, one length) and reads a body of a known
length, refusing a short one. This module keeps its own refusals on top of urllib3's, for the forms that urllib3 accepts: two equal lengths, a length that
is not plain digits, a length beside chunked, a coding other than exactly chunked, a body that ends only when the connection closes, any body over the cap
and a body that is not UTF-8. It reads a chunked body itself, from the response's buffered stream, because urllib3 does not check the two bytes after a
chunk, ends a chunked body at the connection's end without the trailer's empty line and reads chunk lines with no bound. A reply is whole only when:

- its status line is ``HTTP/<digit>.<digit>``, one space and exactly three ASCII digits, then the end of the line or one space and its reason. A status
  that ``http.client`` takes as a number but that is not three plain digits (``0200``, ``+200``, ``2_00``, two spaces before it) is refused at once
  (``StrictResponse``, which ``exchange`` gives its connection);
- it carries exactly one framing: one ``Content-Length`` of digits, or one ``Transfer-Encoding`` that is exactly ``chunked``. Two lengths, a length beside
  chunked, another coding and a body that ends only when the connection closes are refused; a status that has no body (204, 304) may carry no framing;
- its body is read to its framing's end: every byte of its length, or every chunk with its CRLF, the last chunk and the trailer up to its empty line;
- its body is at most ``cap`` bytes (exactly ``cap`` is allowed);
- its body is UTF-8 (a strict decode, before any JSON reader sees it).

Anything else is ``WireRefused`` with a fixed reason and no byte of the reply: the reader fails closed, so no ID is read from a reply that is not
whole. A caller holds every ID of its run in doubt for such a reply (``came``: some of a reply came back), and also for a whole reply that it refuses
whose raw bytes hold an ID-shaped value anywhere (``holds_id``, a bounded linear scan of the raw bytes that stops at the call's deadline and then
answers yes). ``WireLate`` is a refusal whose read passed its deadline. No exception of this module carries reply text in its message or its cause.
The module imports only the standard library and urllib3 2, so the ingestion runner sends its source to the host as the helper's own reader
(``source``): the host and the clients read through the same code. It refuses to load on another major version of urllib3.
"""

from __future__ import annotations

import http.client
import re
import socket
from collections.abc import Callable, Mapping
from functools import partial
from pathlib import Path
from typing import Any, Protocol

import urllib3
from urllib3 import exceptions as urllib3_errors
from urllib3.util.response import assert_header_parsing

URLLIB3_MAJOR = "2"
URLLIB3_VERSION = getattr(urllib3, "__version__", None)
# A version that is not text refuses with the same text as another major version.
if not isinstance(URLLIB3_VERSION, str) or URLLIB3_VERSION.partition(".")[0] != URLLIB3_MAJOR:
    raise ImportError("scripts.stack.wire runs on urllib3 2 only")
READ_BYTES = 65_536
LINE_LIMIT = 4096
TRAILER_LINES = 64
NO_BODY = frozenset({204, 304})
LENGTH = re.compile(rb"[0-9]{1,15}")
CHUNK_SIZE = re.compile(rb"([0-9A-Fa-f]{1,15})(;[^\r\n]*)?\r\n")
CRLF = b"\r\n"
# A field line of a trailer (RFC 9112, section 5), as ``scripts/exact_framing.py`` holds it: a token, a colon and a value of tabs, spaces, visible characters
# and the bytes from 0x80, with no NUL, CR or LF in it.
FIELD_LINE = re.compile(rb"[!#$%&'*+.^_`|~0-9A-Za-z-]+:[\t \x21-\x7e\x80-\xff]*\r\n")
STATUS_LINE = re.compile(rb"(?P<version>HTTP/[0-9]\.[0-9]) (?P<code>[0-9]{3})(?: (?P<reason>[^\r\n]*))?\r\n")
FIRST_STATUS = 100
# The ID shapes that ``holds_id`` looks for: a UUID in any case, and any JSON escape, which can spell an ID of any form.
UUID_SHAPE = re.compile(rb"[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}|\\u")
# ``holds_id`` scans this many bytes between two reads of the deadline, each window overlapping the one before by more than the longest shape a caller
# gives, so a value across two windows is found.
SCAN_BYTES = 65_536
SCAN_OVERLAP = 256


class Deadline(Protocol):
    def budget(self, most: float | None = None) -> float | None: ...

    def answered(self) -> bool: ...


class WireRefused(Exception):
    """A reply that is not whole. ``reason`` is one fixed word, the message too. ``came`` says that some of a reply came back (at least a status line),
    so the reply may have named any ID of the run: no ID is read from it."""

    def __init__(self, reason: str, status: int | None = None, *, came: bool = True) -> None:
        super().__init__(reason)
        self.reason, self.status, self.came = reason, status, came


class WireLate(WireRefused):
    """A reply whose read passed its deadline: no answer. With ``came``, some of a reply came back first."""


class WireLost(Exception):
    """No reply at all: the request was not sent or nothing of a status line came back. Its message is fixed text."""


def judged(response: http.client.HTTPResponse, method: str | None) -> tuple[urllib3.HTTPResponse, int | None]:
    """urllib3's reading of the reply, and the body length that its headers frame (None for chunked), or ``WireRefused``: urllib3's refusals first, then
    this module's refusals of the forms that urllib3 accepts."""
    try:
        assert_header_parsing(response.msg)
        headers = urllib3.HTTPHeaderDict(response.msg.items())
        reply = urllib3.HTTPResponse(
            body=response, headers=headers, status=response.status, version=response.version, reason=response.reason, preload_content=False,
            decode_content=False, original_response=response, enforce_content_length=True, request_method=method,
        )  # fmt: skip
    except urllib3_errors.InvalidHeader:
        raise WireRefused("two_lengths", status=response.status) from None
    except urllib3_errors.HTTPError:
        raise WireRefused("headers", status=response.status) from None
    except TypeError:
        raise WireRefused("headers", status=response.status) from None
    lengths = headers.getlist("Content-Length")
    codings = headers.getlist("Transfer-Encoding")
    if len(lengths) > 1:
        raise WireRefused("two_lengths", status=response.status)
    if lengths and codings:
        raise WireRefused("length_and_chunked", status=response.status)
    if codings:
        if len(codings) != 1 or codings[0].strip().lower() != "chunked" or not reply.chunked:
            raise WireRefused("coding", status=response.status)
        return reply, None
    if lengths:
        if LENGTH.fullmatch(lengths[0].strip().encode("latin-1", "replace")) is None or reply.length_remaining is None:
            raise WireRefused("length_form", status=response.status)
        return reply, reply.length_remaining
    if response.status in NO_BODY:
        return reply, 0
    raise WireRefused("close_delimited", status=response.status)


def cut_short(error: Exception) -> bool:
    """Whether urllib3 refused a read because the body ended before its length."""
    return any(isinstance(part, http.client.IncompleteRead) for part in (error, *error.args))


class BodyReader:
    """The reads of one body from the response's stream, each sent only with time left and judged against the deadline when it returns."""

    def __init__(self, stream: Any, status: int | None, cap: int, deadline: Deadline | None, wire: socket.socket | None) -> None:
        self.stream, self.cap, self.deadline, self.wire, self.status = stream, cap, deadline, wire, status
        self.reply: urllib3.HTTPResponse | None = None

    def refuse(self, reason: str) -> WireRefused:
        return WireRefused(reason, self.status)

    def timed(self, read: Callable[[], bytes]) -> bytes:
        if self.deadline is not None:
            left = self.deadline.budget()
            if left is None:
                raise WireLate("late", self.status)
            if self.wire is not None:
                self.wire.settimeout(left)
        try:
            block = read()
        except (OSError, ValueError, http.client.HTTPException, urllib3_errors.HTTPError) as error:
            late = isinstance(error, TimeoutError | urllib3_errors.ReadTimeoutError) or (self.deadline is not None and not self.deadline.answered())
            reason = "short" if cut_short(error) else "transport"
            raise (WireLate("late", self.status) if late else self.refuse(reason)) from None
        if self.deadline is not None and not self.deadline.answered():
            raise WireLate("late", self.status)
        return block

    def exactly(self, size: int) -> bytes:
        """``size`` bytes of the body: through urllib3 for a body of a known length, else from the stream (a chunk and its CRLF)."""
        got = bytearray()
        while len(got) < size:
            want = min(READ_BYTES, size - len(got))
            block = self.timed(partial(self.reply.read, want, decode_content=False) if self.reply is not None else partial(self.stream.read1, want))
            if not block:
                raise self.refuse("short")
            got += block
        return bytes(got)

    def line(self) -> bytes:
        found = self.timed(lambda: self.stream.readline(LINE_LIMIT + 1))
        if not found.endswith(CRLF) or len(found) > LINE_LIMIT:
            raise self.refuse("chunk_framing")
        return found

    def sized(self, reply: urllib3.HTTPResponse, length: int) -> bytes:
        self.reply = reply
        if length > self.cap:
            raise self.refuse("over_cap")
        return self.exactly(length)

    def chunked(self) -> bytes:
        body = bytearray()
        while True:
            found = CHUNK_SIZE.fullmatch(self.line())
            if found is None:
                raise self.refuse("chunk_framing")
            size = int(found.group(1), 16)
            if size == 0:
                break
            if len(body) + size > self.cap:
                raise self.refuse("over_cap")
            body += self.exactly(size)
            if self.exactly(2) != CRLF:
                raise self.refuse("chunk_framing")
        for _ in range(TRAILER_LINES):
            trailer = self.line()
            if trailer == CRLF:
                return bytes(body)
            if FIELD_LINE.fullmatch(trailer) is None:
                raise self.refuse("chunk_framing")
        raise self.refuse("chunk_framing")


def read_text(
    response: http.client.HTTPResponse, cap: int, deadline: Deadline | None = None, wire: socket.socket | None = None, method: str | None = None
) -> str:
    """The whole body of a reply to a request of ``method`` as text, by the rules of this module, or ``WireRefused`` (``WireLate`` past ``deadline``). A
    reply whose headers frame it in no allowed form is refused before any of its body is read."""
    reader = BodyReader(response.fp, response.status, cap, deadline, wire)
    reply, length = judged(response, method)
    body = reader.chunked() if length is None else reader.sized(reply, length)
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        raise WireRefused("not_utf8", response.status) from None


class StatusRefused(http.client.HTTPException):
    """A status line of another form than ``STATUS_LINE``. It holds the response's stream, which the exchange closes: nothing after the line is read."""

    def __init__(self, stream: Any) -> None:
        super().__init__("status_line")
        self.stream = stream


class StrictResponse(http.client.HTTPResponse):
    """``http.client``'s response whose status line is read by ``STATUS_LINE`` alone: any other line, also one that ``http.client`` takes as a number, is
    ``StatusRefused``, and the response lets go of its stream for the exchange to close."""

    def _read_status(self) -> tuple[str, int, str]:
        line = self.fp.readline(LINE_LIMIT + 1)
        if not line:
            raise http.client.RemoteDisconnected("no reply came back")
        found = STATUS_LINE.fullmatch(line)
        if found is None or int(found["code"]) < FIRST_STATUS:
            stream = self.fp
            vars(self)["fp"] = None
            raise StatusRefused(stream)
        return found["version"].decode("ascii"), int(found["code"]), (found["reason"] or b"").decode("latin-1").strip()


def exchange(
    connection: http.client.HTTPConnection,
    method: str,
    target: str,
    payload: bytes | None,
    headers: Mapping[str, str],
    cap: int,
    deadline: Deadline | None = None,
    keep: Callable[[socket.socket | None], None] | None = None,
) -> tuple[int, str]:
    """Send one request on ``connection`` and read its reply: the status and the whole body as text. ``WireLost`` when no status line came back,
    ``WireRefused`` for a reply that is not whole (``WireLate`` past ``deadline``; one with ``came`` false when nothing of a reply came back). A reply whose
    status line came and whose headers did not is not whole, also when that line was an interim (1xx) one and the stream then ended.
    ``keep`` is given the socket before the reply is read (a watchdog shuts it at the deadline).
    The connection reads its reply as ``StrictResponse`` on top of the response class that the caller gave it, so a caller's own rule for the lines before
    the body (``scripts.exact_framing.WholeResponse``) still holds."""
    began: list[bool] = []
    given = getattr(connection, "response_class", None)
    own = given if isinstance(given, type) and issubclass(given, http.client.HTTPResponse) else http.client.HTTPResponse

    def read_status(self: StrictResponse) -> tuple[str, int, str]:
        found = StrictResponse._read_status(self)
        began.append(True)
        return found

    # A connection that an earlier exchange gave its class already reads as ``StrictResponse``.
    bases = (own,) if issubclass(own, StrictResponse) else (StrictResponse, own)
    connection.response_class = type("Response", bases, {"_read_status": read_status})
    wire: socket.socket | None = None
    try:
        connection.request(method, target, body=payload, headers=dict(headers))
        wire = getattr(connection, "sock", None)
        if keep is not None:
            keep(wire)
        response = connection.getresponse()
    except http.client.RemoteDisconnected:
        raise WireRefused("headers") if began else WireLost("no reply came back") from None
    except StatusRefused as refused:
        refused.stream.close()
        raise WireRefused("status_line") from None
    except http.client.BadStatusLine:
        raise WireRefused("status_line") from None
    except (http.client.HTTPException, ValueError) as error:
        raise WireRefused("headers") if began or isinstance(error, http.client.HTTPException) else WireLost("the request could not be sent") from None
    except OSError:
        late = deadline is not None and not deadline.answered()
        if began:
            raise WireLate("late") if late else WireRefused("headers") from None
        if late:
            raise WireLate("late", came=False) from None
        raise WireLost("no reply came back") from None
    try:
        return response.status, read_text(response, cap, deadline, wire, method)
    finally:
        response.close()


def holds_id(raw: bytes, shape: re.Pattern[bytes], expired: Callable[[], bool] | None = None) -> bool:
    """Whether the raw bytes of a reply hold a value of ``shape`` anywhere: one linear scan, window by window, that reads ``expired`` before each window
    and once more after the last, and answers yes once it says so, so a reply whose scan does not end in time puts every ID in doubt. A caller runs it on
    a reply's raw bytes before it reads the reply as JSON."""
    for start in range(0, max(len(raw), 1), SCAN_BYTES):
        if expired is not None and expired():
            return True
        if shape.search(raw, start, min(len(raw), start + SCAN_BYTES + SCAN_OVERLAP)) is not None:
            return True
    return expired is not None and expired()


def source() -> str:
    """The text of this module, which a host helper runs as its own reader."""
    return Path(__file__).read_text(encoding="utf-8")
