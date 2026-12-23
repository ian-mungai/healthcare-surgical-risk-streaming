"""Stand-ins for the replies of the project's services, for the tests of exact reply framing. Nothing listens on a port and nothing is sent.

``stood_connections`` gives every connection of ``http.client`` one socket that holds the next canned reply, so the standard library reads it as it reads a
server's. ``curl_like`` gives the bytes that ``curl`` prints for a canned reply. It follows what loopback probes of curl 8.7.1 and 7.76.1 showed: a reply with
no framing, a header block that is cut before its blank line, two framing headers, a chunk list that ends with a line feed alone and one that ends after the
last carriage return are printed with exit 0, and without ``--raw`` the chunk framing is gone and a trailer follows the body. A body that is short of its
framing ends with exit 18, which every caller already refuses, so no canned reply here is of that kind. ``curl_run_command`` stands in for the project's
process launcher and gives that output as the launcher does: with every line end turned into a new line, unless the caller asks to keep newlines.
"""

from __future__ import annotations

import contextlib
import http.client
import io
import os
import socket
from collections.abc import Callable, Iterator, Sequence
from typing import Any, cast
from unittest import mock

from scripts.exact_framing import WholeResponse
from scripts.process import CompletedProcess


class Wire:
    """A socket that holds one reply and keeps what is sent."""

    def __init__(self, reply: bytes) -> None:
        self.reply = reply
        self.sent = b""
        self.closed = False

    def sendall(self, data: bytes) -> None:
        self.sent += data

    def makefile(self, *arguments: object, **options: object) -> io.BufferedReader:
        return io.BufferedReader(io.BytesIO(self.reply))

    def settimeout(self, seconds: float | None) -> None:
        return None

    def setsockopt(self, *arguments: object) -> None:
        return None

    def shutdown(self, how: int) -> None:
        return None

    def close(self) -> None:
        self.closed = True


@contextlib.contextmanager
def stood_connections(*replies: bytes, also: tuple[type, ...] = ()) -> Iterator[list[Wire]]:
    """Every connection of ``http.client``, plain or TLS, and of each class in ``also``, gets the next of ``replies`` in turn. Yields the sockets made."""
    waiting, made = list(replies), []

    def connect(connection: http.client.HTTPConnection) -> None:
        made.append(Wire(waiting.pop(0)))
        connection.sock = made[-1]

    with contextlib.ExitStack() as patches:
        for kind in (http.client.HTTPConnection, http.client.HTTPSConnection, *also):
            patches.enter_context(mock.patch.object(kind, "connect", connect))
        yield made


def response_of(reply: bytes) -> http.client.HTTPResponse:
    """The reply that a connection with the rule's response class reads from ``reply``, for a stand-in connection to give."""
    response = WholeResponse(cast(socket.socket, Wire(reply)))
    response.begin()
    return response


def head(status: int, *headers: str) -> bytes:
    return "".join(f"{line}\r\n" for line in (f"HTTP/1.1 {status} Synthetic", *headers, "")).encode()


def declared(status: int, body: bytes) -> bytes:
    """A whole reply with a length. A 204 or a 304 carries no body, so it declares none."""
    if status in (204, 304):
        body = b""
    return head(status, f"Content-Length: {len(body)}", "Connection: close") + body


def chunked(status: int, body: bytes) -> bytes:
    pieces = (f"{len(body):x}\r\n".encode() + body + b"\r\n" if body else b"") + b"0\r\n\r\n"
    return head(status, "Transfer-Encoding: chunked", "Connection: close") + pieces


def close_delimited(status: int, body: bytes) -> bytes:
    """A reply with no framing: its body ends where the connection closes, so a cut one looks whole."""
    return head(status, "Connection: close") + body


def cut_headers(status: int) -> bytes:
    """A reply that was cut after its framing header and before the blank line that ends its headers."""
    return f"HTTP/1.1 {status} Synthetic\r\nContent-Length: 0\r\n".encode()


def two_lengths(status: int, body: bytes) -> bytes:
    return head(status, f"Content-Length: {len(body)}", f"Content-Length: {len(body)}", "Connection: close") + body


def length_and_chunked(status: int, body: bytes) -> bytes:
    pieces = f"{len(body):x}\r\n".encode() + body + b"\r\n0\r\n\r\n"
    return head(status, f"Content-Length: {len(pieces)}", "Transfer-Encoding: chunked", "Connection: close") + pieces


def over_cap(status: int, cap: int, document: bytes = b'{"a":"') -> bytes:
    """A whole reply whose body is one byte longer than ``cap``: ``document``, the start of a JSON object whose last string is open, padded and closed. Given a
    document that a client accepts, only the size can refuse the reply."""
    return declared(status, document + b"x" * (cap + 1 - len(document) - len(b'"}')) + b'"}')


def chunk_list(body: bytes, end: bytes) -> bytes:
    return (f"{len(body):x}\r\n".encode() + body + b"\r\n" if body else b"") + end


def chunked_ending(status: int, body: bytes, end: bytes) -> bytes:
    """A chunked reply whose chunk list ends with ``end`` after the data: the bytes from the zero chunk on."""
    return head(status, "Transfer-Encoding: chunked", "Connection: close") + chunk_list(body, end)


def with_trailer(status: int, body: bytes) -> bytes:
    """A whole chunked reply with a trailer after its last chunk, as RFC 9112 allows."""
    return chunked_ending(status, body, b"0\r\nX-Synthetic: final\r\n\r\n")


def nul_in_trailer(status: int, body: bytes) -> bytes:
    """A chunked reply whose trailer holds a NUL byte in its value. curl 8.7.1 with ``--raw`` exits 0 on it."""
    return chunked_ending(status, body, b"0\r\nX-Synthetic: a\x00b\r\n\r\n")


def no_content_with_length() -> bytes:
    """A 204 that declares one byte and then ends. ``http.client`` takes the length of a 204 as 0, so it reads no short body."""
    return head(204, "Content-Length: 1", "Connection: close")


def bare_line_feed_field(status: int, body: bytes) -> bytes:
    """A reply whose field line ends with a line feed alone, then the length. ``http.client`` splits lines at it."""
    return f"HTTP/1.1 {status} Synthetic\r\nX-Synthetic: a\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body


def control_in_field_name(status: int, body: bytes) -> bytes:
    return head(status, "X\x01Name: a", f"Content-Length: {len(body)}", "Connection: close") + body


def no_content_with_chunks() -> bytes:
    """A 204 that frames one data byte as chunks: the status carries no body, and ``http.client`` would not read it."""
    return head(204, "Transfer-Encoding: chunked", "Connection: close") + b"1\r\nx\r\n0\r\n\r\n"


def informational_with_length() -> bytes:
    """A 103, which ``http.client`` takes for the final reply, that declares a body."""
    return head(103, "Content-Length: 2", "Connection: close") + b"{}"


def nul_in_header(status: int, body: bytes) -> bytes:
    return head(status, f"Content-Length: {len(body)}", "X-Synthetic: a\x00b", "Connection: close") + body


def lone_line_feed_ending(status: int, body: bytes) -> bytes:
    """A chunked reply whose last chunk ends with a line feed alone. libcurl 7.76.1 and 8.7.1 both take it for whole."""
    return chunked_ending(status, body, b"0\r\n\n")


def final_carriage_return_only(status: int, body: bytes) -> bytes:
    """A chunked reply that ends after the carriage return of its last blank line. curl 7.76.1 exits 0 on it."""
    return chunked_ending(status, body, b"0\r\n\r")


def carriage_return_in_headers(status: int) -> bytes:
    """A reply with two ``Content-Length`` headers, the first followed by a stray carriage return. Read as text with its line ends turned into new lines, the
    stray one ends the header block after the first header, and the second stands as the start of a body."""
    return f"HTTP/1.1 {status} Synthetic\r\nContent-Length: 0\r\r\nContent-Length: 0\r\n\r\n".encode()


def over_cap_with_line_ends(status: int, cap: int) -> bytes:
    """A reply whose body is one byte longer than ``cap`` and holds many carriage return and line feed pairs, which text with new lines for line ends would
    shorten to under the cap."""
    return declared(status, b"\r\n" * (cap // 2) + b"x")


def not_whole(status: int, body: bytes) -> dict[str, bytes]:
    """The replies that every client of ``http.client`` must refuse as no answer, apart from the one over its own cap."""
    unended = head(status, "Transfer-Encoding: chunked", "Connection: close") + f"{len(body):x}\r\n".encode() + body + b"\r\n0\r\n"
    return {
        "no framing": close_delimited(status, body),
        "headers cut before the blank line": cut_headers(status),
        "a body short of its length": head(status, f"Content-Length: {len(body) + 1}", "Connection: close") + body,
        "chunks with no blank line after the last one": unended,
        "two lengths": two_lengths(status, body),
        "a trailer with a NUL byte": nul_in_trailer(status, body),
        "a 204 that declares a body and ends": no_content_with_length(),
        "a NUL byte in a field value": nul_in_header(status, body),
        "a bare line feed ending a field line": bare_line_feed_field(status, body),
        "a control byte in a field name": control_in_field_name(status, body),
        "a 204 that frames a body as chunks": no_content_with_chunks(),
        "a 103 that declares a body": informational_with_length(),
    }


def curl_not_whole(status: int, body: bytes) -> dict[str, bytes]:
    """The replies that curl prints with exit 0 and that every reader of its output must refuse as no answer, apart from the ones over their own cap."""
    return {
        "no framing": close_delimited(status, body),
        "headers cut before the blank line": cut_headers(status),
        "two lengths": two_lengths(status, body),
        "a length and chunked": length_and_chunked(status, body),
        "a last chunk that ends with a line feed alone": lone_line_feed_ending(status, body),
        "chunks that end after the last carriage return": final_carriage_return_only(status, body),
        "a stray carriage return that hides a second length": carriage_return_in_headers(status),
        "a trailer line that is no header": chunked_ending(status, body, b"0\r\nsynthetic\r\n\r\n"),
        "a trailer with a NUL byte": nul_in_trailer(status, body),
        "a header with a NUL byte": nul_in_header(status, body),
        "a bare line feed ending a field line": bare_line_feed_field(status, body),
        "a control byte in a field name": control_in_field_name(status, body),
        "a 204 that declares a body and ends": no_content_with_length(),
        "a 204 that frames a body as chunks": no_content_with_chunks(),
        "a 103 that declares a body": informational_with_length(),
    }


def split_reply(reply: bytes) -> tuple[bytes, bytes, int]:
    """The header block of a canned reply with its blank line when it has one, the body as curl prints it without ``--raw`` and the status. curl takes a line
    feed alone for a line end of the chunk framing, and prints the trailers after the body."""
    block, blank, body = reply.partition(b"\r\n\r\n")
    status = int(block.split(b" ", 2)[1])
    if b"transfer-encoding: chunked" in block.lower():
        stream, decoded = io.BytesIO(body), bytearray()
        while size := int(stream.readline().strip() or b"0", 16):
            decoded += stream.read(size)
            stream.read(2)
        body = bytes(decoded) + stream.read()
    return block + blank, body, status


def curl_like(reply: bytes, *, include: bool, write_out: bool, raw: bool = False) -> bytes:
    """The exact standard output of a curl that exited 0 on ``reply``: with its header block when ``include`` holds, the body as it came with its chunk
    framing when ``raw`` holds, and with a new line and the status after the body when ``write_out`` holds."""
    if raw:
        block, blank, body = reply.partition(b"\r\n\r\n")
        block, status = block + blank, int(reply.split(b" ", 2)[1])
    else:
        block, body, status = split_reply(reply)
    return (block if include else b"") + body + (f"\n{status}".encode() if write_out else b"")


def as_launcher_text(output: bytes, *, keep_newlines: bool) -> str:
    """The text that the project's process launcher (``scripts/process.py``) gives for ``output``: every line end turned into a new line, or the bytes exactly
    as ``os.fsdecode`` reads them when it keeps newlines."""
    if keep_newlines:
        return os.fsdecode(output)
    return output.decode(errors="replace").replace("\r\n", "\n").replace("\r", "\n")


def curl_printed(status: int, body: str) -> str:
    """What the launcher gives, with newlines kept, for ``curl --include --raw`` that exited 0 on a whole reply of ``status`` with ``body``."""
    return as_launcher_text(curl_like(declared(status, body.encode()), include=True, write_out=False, raw=True), keep_newlines=True)


def curl_asked(arguments: Sequence[str], config: str | None = None) -> dict[str, bool]:
    """What a curl command asks for, for ``curl_like``: the options in its arguments (or in the script words that hold them) and in its config text."""
    names = {line.partition("=")[0].strip() for line in (config or "").splitlines()}
    words = " ".join(arguments)
    return {
        "include": "--include" in words or "include" in names,
        "write_out": "--write-out" in words or "write-out" in names,
        "raw": "--raw" in words or "raw" in names,
    }


def curl_run_command(reply: bytes) -> Callable[..., CompletedProcess[str]]:
    """A stand-in for ``run_command`` that runs a curl, which prints what it prints for ``reply``, and gives its output as the launcher does."""

    def run(program: str, arguments: Sequence[str], *, keep_newlines: bool = False, input_text: str | None = None, **keywords: Any) -> CompletedProcess[str]:
        asked = curl_asked([program, *arguments], input_text)
        return CompletedProcess([program], 0, as_launcher_text(curl_like(reply, **asked), keep_newlines=keep_newlines), "")

    return run
