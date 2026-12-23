"""The one reading rule for a reply of the project's own services, with the standard library.

An answer counts only when it is whole: its header block ends with its blank line and frames the body with exactly one header, ``Content-Length`` with digits
or ``Transfer-Encoding: chunked`` (a 204 may carry none), its declared length is there, or every chunk with the blank line after the last one, and its body is
at most the caller's cap long. A reply with neither framing header is no answer: it would be read to the end of the stream, so a cut one would look whole.

``whole_reply`` reads a reply of ``http.client`` whose connection takes ``WholeResponse`` as its ``response_class``. ``curl_reply`` reads the exact bytes of
the output of ``curl --include --raw``, which a caller takes only after exit 0. curl itself exits with an error for a body that is short of its framing, but not
for a reply with no framing, a header block that is cut before its blank line, two framing headers, a chunked body that lacks its last line end or a chunk
list that ends with a line feed alone. ``--raw`` keeps the chunk framing in the output, so the rule checks every chunk, the last chunk with its blank line and
every trailer itself. The caller reads the output of curl without newline conversion or text decoding, as bytes, because a conversion turns a carriage
return that hides a header, or a body that is over the cap, into a form that passes. A caller adds no ``--write-out`` suffix, whose new line would end a cut
header block.

Four rules hold for every reader. A field line, in the header block and in a trailer, is a token, a colon, a value with no control byte and a carriage
return and a line feed, whichever reader parses it (RFC 9112, section 5). A 1xx, a 204 and a 304 carry no body, so a length other than 0 or any coding is no
answer. A reply is read within one total time (``WholeResponse.within``), not only within a time for each wait, and that time only shortens a wait: each
read waits the socket's own timeout or the time that is left, whichever is shorter, and a caller whose budget is longer than the default names it with
``within``. A JSON body that a verdict reads is decoded with ``strict_json``, which refuses a key that is named twice. A caller of a positive read takes the
status 200 only, and judges the statuses of its own cases (a 404 for an absence, a 409 for a conflict) itself. A value of a decoded reply is read only
through ``json_value``, which gives it only in the exact JSON type that the caller asks for and gives no value for anything else.

The host runs this rule with Python 3.12. ``ansible/roles/secret_files/module_utils/exact_framing.py`` is a byte-identical copy of this file, and
``ansible/roles/airbyte/files/nessie_main_guard.py``, which is sent to the host alone, holds a copy of the definitions that it needs.
``tests/fast/test_exact_framing.py`` holds both identical.
"""

from __future__ import annotations

import http.client
import io
import json
import re
import socket
import time
from typing import Any

# The cap of a caller that has none of its own.
DEFAULT_BODY_LIMIT_BYTES = 16_000_000
LINE_END = b"\r\n"
# The longest line of a reply's framing that is read, as ``http.client`` limits its own lines.
LINE_LIMIT_BYTES = 65_536
CHUNK_SIZE_LINE = re.compile(rb"([0-9A-Fa-f]{1,8})(?:;[^\r\n]*)?\r\n")
CONTENT_LENGTH = re.compile(r"[0-9]{1,19}")
# The one status that has no body, and so may come with no framing (RFC 9110, section 15.3.5).
NO_CONTENT = 204
HEADER_END = LINE_END + LINE_END
# A field line (RFC 9112, section 5): a token, a colon and a value of tabs, spaces, visible characters and the bytes from 0x80, with no NUL, CR or LF in it.
FIELD_LINE = re.compile(rb"[!#$%&'*+.^_`|~0-9A-Za-z-]+:[\t \x21-\x7e\x80-\xff]*\r\n")
STATUS_LINE = re.compile(rb"HTTP/1\.[01] ([1-5][0-9]{2})(?: [\t \x21-\x7e\x80-\xff]*)?")
FIRST_FINAL_STATUS = 200
# The total time that a reader of a reply has when its caller names none.
DEFAULT_READ_SECONDS = 300.0


class AnswerNotWhole(http.client.HTTPException):
    """An answer that ended before its declared length or inside its framing, whose framing is not in its exact form or whose body is over the cap, which
    ``over_cap`` says."""

    def __init__(self, *, over_cap: bool = False) -> None:
        super().__init__()
        self.over_cap = over_cap


class DeadlineStream(io.RawIOBase):
    """The raw stream of one reply under a total deadline: each read first looks at the clock, and waits the socket's timeout as the caller set it for this
    read or the time that is left, whichever is shorter, so a peer that sends a byte in each wait cannot hold the read past the deadline, and the deadline
    never makes a wait longer than its caller gave it: a caller that shortened the socket's timeout for a read (``scripts.stack.wire``) keeps that shorter
    wait. The socket has the caller's timeout again after each read."""

    def __init__(self, inner: io.RawIOBase | io.BufferedIOBase, ends: float) -> None:
        super().__init__()
        self.inner = inner
        self.ends = ends
        self.wire = getattr(inner, "_sock", None)

    def readable(self) -> bool:
        return True

    def fileno(self) -> int:
        return self.inner.fileno()

    def readinto(self, buffer: Any) -> int | None:
        left = self.ends - time.monotonic()
        if left <= 0:
            raise TimeoutError
        if self.wire is None:
            return self.inner.readinto(buffer)
        given = self.wire.gettimeout()
        self.wire.settimeout(left if given is None else min(given, left))
        try:
            return self.inner.readinto(buffer)
        finally:
            self.wire.settimeout(given)

    def close(self) -> None:
        self.inner.close()
        super().close()


class LineKeeper(io.BufferedReader):
    """The stream of one reply, which keeps the lines that were read from it until the header block has been checked."""

    def __init__(self, raw: io.RawIOBase) -> None:
        super().__init__(raw)
        self.kept: list[bytes] = []
        self.keeping = True

    def readline(self, size: int | None = -1, /) -> bytes:
        line = super().readline(size)
        if self.keeping:
            self.kept.append(line)
        return line


class WholeResponse(http.client.HTTPResponse):
    """A reply whose lines before its body are all in their exact forms: the status line, each field line and the blank line that ends the headers, every one
    ended by a carriage return and a line feed, and no control byte in a name, a value or a reason. ``http.client`` also takes the end of the stream for that
    blank line, ends a line at a line feed, ends its header parser's line at a carriage return too and keeps a NUL, so it would take a reply cut inside its
    headers, a part of a line for the blank line, or a second framing header that it dropped. The reply is read within ``deadline_seconds`` from its start, if
    it has one (``within`` makes a class that has)."""

    deadline_seconds: float | None = DEFAULT_READ_SECONDS
    deadline_ends: float | None = None

    @classmethod
    def within(cls, seconds: float) -> type[WholeResponse]:
        """A class of this one that reads a reply within ``seconds`` in all, from the time that the reply starts to be read."""
        return type(cls.__name__, (cls,), {"deadline_seconds": seconds})

    @classmethod
    def ending(cls, ends: float) -> type[WholeResponse]:
        """A class of this one that reads a reply by ``ends`` on the monotonic clock: the end of the call that sent the request, so the time that sending
        took is not given to the reply again."""
        return type(cls.__name__, (cls,), {"deadline_seconds": None, "deadline_ends": ends})

    def __init__(self, sock: socket.socket, debuglevel: int = 0, method: str | None = None, url: str | None = None) -> None:
        super().__init__(sock, debuglevel, method, url)
        raw: Any = self.fp.detach()
        if self.deadline_ends is not None:
            raw = DeadlineStream(raw, self.deadline_ends)
        elif self.deadline_seconds is not None:
            raw = DeadlineStream(raw, time.monotonic() + self.deadline_seconds)
        self.lines = LineKeeper(raw)
        self.fp = self.lines

    def begin(self) -> None:
        try:
            super().begin()
        except ValueError:
            # From Python 3.14.11 ``http.client`` converts any decimal length, and ``int`` refuses one of more digits than its limit.
            raise AnswerNotWhole from None
        kept, self.lines.kept, self.lines.keeping = self.lines.kept, [], False
        if not kept or kept[-1] != LINE_END:
            raise AnswerNotWhole
        # Each block, an interim one or the final one, starts with its status line; every other line is a field line or the blank line that ends the block.
        for before, line in zip([LINE_END, *kept], kept, strict=False):
            if before == LINE_END:
                if STATUS_LINE.fullmatch(line.removesuffix(LINE_END)) is None or not line.endswith(LINE_END):
                    raise AnswerNotWhole
            elif line != LINE_END and FIELD_LINE.fullmatch(line) is None:
                raise AnswerNotWhole


def chunked_body(stream: io.BufferedIOBase, limit: int) -> bytes:
    """The body of a chunked reply, at most ``limit`` bytes long, only when every part of its framing is there: each chunk's size line, its data and the line
    end after it, the last chunk and the blank line after its trailer. ``http.client``'s own reader takes the end of the stream for that blank line and does
    not look at what follows a chunk's data."""
    body = bytearray()
    while True:
        found = CHUNK_SIZE_LINE.fullmatch(stream.readline(LINE_LIMIT_BYTES))
        if found is None:
            raise AnswerNotWhole
        size = int(found[1], 16)
        if not size:
            break
        if len(body) + size > limit:
            raise AnswerNotWhole(over_cap=True)
        data = stream.read(size + len(LINE_END))
        if len(data) != size + len(LINE_END) or not data.endswith(LINE_END):
            raise AnswerNotWhole
        body += data[:size]
    while (line := stream.readline(LINE_LIMIT_BYTES)) != LINE_END:
        if FIELD_LINE.fullmatch(line) is None:
            raise AnswerNotWhole
    return bytes(body)


def require_exact_framing(status: int, headers: http.client.HTTPMessage) -> None:
    """Raise ``AnswerNotWhole`` unless the header block was parsed whole and frames the body with exactly one header, or at most one for a 204:
    ``Transfer-Encoding`` with the value ``chunked`` or ``Content-Length`` with digits. ``http.client`` reads a body that no header or other values frame
    to the end of the stream, so a cut reply could not be told from a whole one, and its parser drops every line after one that is no header line."""
    codings = headers.get_all("transfer-encoding", [])
    lengths = headers.get_all("content-length", [])
    framings = len(codings) + len(lengths)
    # These statuses carry no body (RFC 9110, section 6.4.1), and ``http.client`` takes their length as 0 whatever the header says, so a body that follows would
    # not show: they may come with no framing, and with a length of 0 and no coding only.
    bodyless = status < http.client.OK or status in (NO_CONTENT, http.client.NOT_MODIFIED)
    if headers.defects or framings > 1 or (framings == 0 and not bodyless):
        raise AnswerNotWhole
    if any(coding.lower() != "chunked" for coding in codings) or any(CONTENT_LENGTH.fullmatch(length) is None for length in lengths):
        raise AnswerNotWhole
    if bodyless and (codings or any(int(length) for length in lengths)):
        raise AnswerNotWhole


def whole_reply(response: http.client.HTTPResponse, limit: int | None = None) -> tuple[int, bytes]:
    """The status and the body of a reply, only when its framing is exact and the body is whole and at most ``limit`` bytes long, which is
    ``DEFAULT_BODY_LIMIT_BYTES`` when none is given."""
    cap = DEFAULT_BODY_LIMIT_BYTES if limit is None else limit
    require_exact_framing(response.status, response.headers)
    if response.chunked:
        return response.status, chunked_body(response.fp, cap)
    answer = response.read(cap + 1)
    if len(answer) > cap:
        raise AnswerNotWhole(over_cap=True)
    # A read with a size gives a short body without an error and leaves the rest of the declared length in ``length``.
    if response.length:
        raise AnswerNotWhole
    return response.status, answer


def curl_reply(output: bytes, limit: int | None = None) -> tuple[int, str]:
    """The status and the body in the exact bytes of the output of a ``curl --include --raw`` that exited 0, only when the header block ends with its blank
    line and frames the body exactly, the body is there whole with its framing (a length that equals what follows, or every chunk, the last chunk and the
    blank line after its trailers, with nothing after it) and at most ``limit`` bytes long, which is ``DEFAULT_BODY_LIMIT_BYTES`` when none is given. Interim
    blocks before it are skipped. The framing is checked on the bytes, and the body is decoded as UTF-8 only after that."""
    if not isinstance(output, bytes):
        raise TypeError("the output of curl is read as bytes, without newline conversion")
    cap = DEFAULT_BODY_LIMIT_BYTES if limit is None else limit
    rest, status = output, 0
    while status < FIRST_FINAL_STATUS:
        block, end, rest = rest.partition(HEADER_END)
        lines = block.split(LINE_END)
        found = STATUS_LINE.fullmatch(lines[0])
        if not end or found is None or any(b"\r" in line or b"\n" in line for line in lines):
            raise AnswerNotWhole
        if any(FIELD_LINE.fullmatch(line + LINE_END) is None for line in lines[1:]):
            raise AnswerNotWhole
        status = int(found[1])
    headers = http.client.parse_headers(io.BytesIO(b"".join(line + LINE_END for line in lines[1:]) + LINE_END))
    require_exact_framing(status, headers)
    if headers.get_all("transfer-encoding"):
        stream = io.BytesIO(rest)
        body = chunked_body(stream, cap)
        if stream.read(1):
            raise AnswerNotWhole
    else:
        declared = int((headers.get_all("content-length") or ["0"])[0])
        if declared > cap:
            raise AnswerNotWhole(over_cap=True)
        if len(rest) != declared:
            raise AnswerNotWhole
        body = rest
    try:
        return status, body.decode("utf-8")
    except UnicodeDecodeError:
        raise AnswerNotWhole from None


def reject_repeats(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """The object of a list of pairs, or ``ValueError`` when a key is named twice."""
    found = dict(pairs)
    if len(found) != len(pairs):
        raise ValueError("a key is named twice")
    return found


def strict_json(text: str | bytes) -> Any:
    """The JSON in ``text``, with a key that is named twice, at any depth, refused: the second value would silently replace the first."""
    return json.loads(text, object_pairs_hook=reject_repeats)


# The JSON types that a reply's value is read as: text, an integer that is not a Boolean, a Boolean, a list and an object.
JSON_KINDS = (str, int, bool, list, dict)


def json_value[Kind: (str, int, bool, list[Any], dict[str, Any])](document: Any, kind: type[Kind], *path: str) -> Kind | None:
    """The value at ``path`` in a decoded reply, only when every step is a JSON object and the value has exactly the type ``kind``, one of
    ``JSON_KINDS``. A missing step, a step that is no object, a null or a value of another type is None, no value, for the caller to handle: no value is
    converted, and a Boolean is never an integer."""
    if kind not in JSON_KINDS:
        raise TypeError("a reply's value is read as text, an integer, a Boolean, a list or an object")
    value = document
    for step in path:
        if type(value) is not dict:
            return None
        value = value.get(step)
    return value if type(value) is kind else None


def json_absent(document: Any, *path: str) -> bool:
    """Whether nothing came back at ``path`` in a decoded reply: true only when a step or the key is missing or its value is null. A value of any other
    type at the key, or at any step on its path, is something that came back, so a check that a reply holds no value, token or content fails on it."""
    value = document
    for step in path:
        if value is None:
            return True
        if type(value) is not dict:
            return False
        value = value.get(step)
    return value is None
