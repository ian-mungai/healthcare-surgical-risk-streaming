#!/usr/bin/python3
"""Hold the cutover from the Airbyte record load to an unchanged Nessie ``main``. Run as root on the host by the deploy, with the host's own Python.

``record`` runs once the earlier forwarder is gone and before anything is retired. It is needed only where the earlier release's route policy file is still
there (a later step of the deploy removes it). It reads ``main``'s head and its newest commit and writes the head to the state file. When that commit was made
since the host started, a service of the earlier release wrote ``main`` at boot: the file then holds no head and the deploy stops (``main_moved_since_boot``),
also after a later restart. A ``main`` with no commit was not written, and its head is recorded like any other.
A state file that is there is kept, so a retry after a failed deploy still holds the first head.

``verify`` runs at the end of the deploy, before the orchestration services start: where the state file is, ``main``'s head must be the recorded one, else the
release is refused (``main_moved``) and the file is kept, so every later deploy refuses until the owner has judged ``main`` and removed the file. A verified
file is renamed to ``<name>.verified``, so later merges refuse nothing.

Nessie may still be starting, so a read is tried again until ``--wait-seconds`` have passed (``unreachable``). Each run prints one fixed word and no data:
``recorded``, ``kept``, ``not_needed``, ``verified`` or ``no_cutover`` with exit 0, and a refusal (``unreadable`` included) on standard error with exit 1.
"""

from __future__ import annotations

import argparse
import datetime
import http.client
import io
import json
import re
import socket
import sys
import time
import urllib.parse
from collections.abc import Callable
from pathlib import Path
from typing import Any, NoReturn

HASH = re.compile(r"[0-9a-f]{64}")
REQUEST_SECONDS = 10
RETRY_SECONDS = 3
# The host runs this with Python 3.12, so the caught classes are named here: a formatter for a later version drops the parentheses of an ``except`` tuple.
UNREADABLE = (AttributeError, IndexError, KeyError, TypeError, ValueError)
UNREACHABLE = (OSError, http.client.HTTPException)
Fetch = Callable[[str], Any]

# Copy of scripts/exact_framing.py: the deploy sends this script to the host alone, so it cannot import the rule.
# The cap of a caller that has none of its own.
DEFAULT_BODY_LIMIT_BYTES = 16_000_000
LINE_END = b"\r\n"
# The longest line of a reply's framing that is read, as ``http.client`` limits its own lines.
LINE_LIMIT_BYTES = 65_536
CHUNK_SIZE_LINE = re.compile(rb"([0-9A-Fa-f]{1,8})(?:;[^\r\n]*)?\r\n")
CONTENT_LENGTH = re.compile(r"[0-9]{1,19}")
# The one status that has no body, and so may come with no framing (RFC 9110, section 15.3.5).
NO_CONTENT = 204
# A field line (RFC 9112, section 5): a token, a colon and a value of tabs, spaces, visible characters and the bytes from 0x80, with no NUL, CR or LF in it.
FIELD_LINE = re.compile(rb"[!#$%&'*+.^_`|~0-9A-Za-z-]+:[\t \x21-\x7e\x80-\xff]*\r\n")
STATUS_LINE = re.compile(rb"HTTP/1\.[01] ([1-5][0-9]{2})(?: [\t \x21-\x7e\x80-\xff]*)?")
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


# End of the copy of scripts/exact_framing.py.


class GuardError(RuntimeError):
    """The deploy must stop. The message is one fixed word."""


def head_and_time(fetch: Fetch) -> tuple[str, float | None]:
    """``main``'s head and the time of the commit at that head, from the reference and the newest entry of its history, which must agree. A ``main`` with no
    commit has no time: its whole history is empty and its head is the hash that Nessie's configuration gives for an empty history. Each value of a reply
    is read with ``json_value``, and a value that is not there in its exact type is ``unreadable``."""
    answer = fetch("/trees/main")
    reference = json_value(answer, dict, "reference")
    history = fetch("/trees/main/history?max-records=1")
    entries = json_value(history, list, "logEntries")
    head = json_value(reference, str, "hash")
    if json_value(reference, str, "name") != "main" or head is None or HASH.fullmatch(head) is None or entries is None:
        raise GuardError("unreadable")
    if entries == [] and json_value(history, bool, "hasMore") is False and json_value(fetch("/config"), str, "noAncestorHash") == head:
        return head, None
    meta = json_value(entries[0], dict, "commitMeta") if entries else None
    stamp = json_value(meta, str, "commitTime")
    if json_value(meta, str, "hash") != head or stamp is None:
        raise GuardError("unreadable")
    try:
        committed = datetime.datetime.fromisoformat(stamp)
    except ValueError:
        raise GuardError("unreadable") from None
    if committed.tzinfo is None:
        raise GuardError("unreadable")
    return head, committed.timestamp()


def saved(state: Path) -> dict[str, Any]:
    try:
        found = json.loads(state.read_text(encoding="utf-8"))
        if "main" not in found:
            raise ValueError
    except UNREADABLE:
        raise GuardError("unreadable") from None
    return dict(found)


def save(state: Path, document: dict[str, Any]) -> None:
    partial = state.with_name(f"{state.name}.partial")
    partial.write_text(json.dumps(document) + "\n", encoding="utf-8")
    partial.replace(state)


def record(fetch: Fetch, state: Path, legacy: Path, booted: float) -> str:
    if state.exists():
        if saved(state)["main"] is None:
            raise GuardError("main_moved_since_boot")
        return "kept"
    if not legacy.exists():
        return "not_needed"
    head, committed = head_and_time(fetch)
    if committed is not None and committed >= booted:
        save(state, {"main": None})
        raise GuardError("main_moved_since_boot")
    save(state, {"main": head})
    return "recorded"


def verify(fetch: Fetch, state: Path) -> str:
    if not state.exists():
        return "no_cutover"
    recorded = saved(state)["main"]
    if head_and_time(fetch)[0] != recorded:
        raise GuardError("main_moved")
    state.replace(state.with_name(f"{state.name}.verified"))
    return "verified"


def http_fetch(base: str, wait_seconds: float) -> Fetch:
    """A read of the Nessie API on the host's local address, tried again until ``wait_seconds`` have passed since this call. A reply that is not whole under
    the copied rule is tried again as one that did not come."""
    if not base.startswith("http://127.0.0.1:"):
        raise GuardError("unreadable")
    address = urllib.parse.urlsplit(base)
    ends = time.monotonic() + wait_seconds

    def read(path: str) -> bytes:
        connection = http.client.HTTPConnection(str(address.hostname), address.port, timeout=REQUEST_SECONDS)
        connection.response_class = WholeResponse.within(REQUEST_SECONDS)
        try:
            connection.request("GET", f"{address.path}{path}")
            with connection.getresponse() as reply:
                status, body = whole_reply(reply)
        finally:
            connection.close()
        if status != http.client.OK:
            raise OSError
        return body

    def fetch(path: str) -> Any:
        while True:
            try:
                return strict_json(read(path))
            except UNREACHABLE:
                if time.monotonic() + RETRY_SECONDS >= ends:
                    raise GuardError("unreachable") from None
                time.sleep(RETRY_SECONDS)
            except ValueError:
                raise GuardError("unreadable") from None

    return fetch


class QuietParser(argparse.ArgumentParser):
    """An argument parser whose only error output is the word ``usage``. It runs alone on the host, so it holds its own copy."""

    def error(self, message: str) -> NoReturn:
        sys.stderr.write("usage\n")
        raise SystemExit(1)


def main(argv: list[str] | None = None) -> int:
    parser = QuietParser(description="Hold the record load's cutover to an unchanged Nessie main.")
    parser.add_argument("command", choices=["record", "verify"])
    parser.add_argument("--nessie", required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--legacy", type=Path, help="record: the file whose presence says that the host still needs the cutover")
    parser.add_argument("--wait-seconds", type=float, default=90.0)
    parser.add_argument("--uptime-file", type=Path, default=Path("/proc/uptime"))
    arguments = parser.parse_args(argv)
    try:
        fetch = http_fetch(arguments.nessie, arguments.wait_seconds)
        if arguments.command == "verify":
            word = verify(fetch, arguments.state)
        else:
            if arguments.legacy is None:
                raise GuardError("unreadable")
            needed = not arguments.state.exists() and arguments.legacy.exists()
            booted = time.time() - float(arguments.uptime_file.read_text().split()[0]) if needed else 0.0
            word = record(fetch, arguments.state, arguments.legacy, booted)
    except GuardError as error:
        sys.stderr.write(f"{error}\n")
        return 1
    sys.stdout.write(f"{word}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
