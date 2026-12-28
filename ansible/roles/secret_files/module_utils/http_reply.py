"""The one rule for an HTTP reply that came whole (class rule A9, lead rule C11), shared by every HTTP client of the setup step.

The connection step (``airbyte_connection``) and the AIStor step's OpenBao client (``openbao_client``) each read their replies only through it, so one
client cannot hold a looser rule than another. The rule itself is the project's exact framing (``exact_framing``, the copy of ``scripts/exact_framing.py``,
which the raw copy's Airbyte client reads through too): the forms of the lines, the one framing header, every chunk, the cap and the total deadline. This
module adds what a setup step needs beside it:

- the connection reads its replies as ``WholeReply``, which keeps the status line and the header block as they came and refuses nothing itself, so the
  client still holds the reply and closes it with its socket;
- ``framing`` is called before any read of the body. It refuses a header block that is not whole or that has a second block (as an interim 1xx reply makes)
  and any framing but exactly one: a 204 with no ``Transfer-Encoding`` and a ``Content-Length`` that is absent or 0, and any other reply with one decimal
  ``Content-Length`` of at most ``LENGTH_DIGITS`` digits or ``Transfer-Encoding: chunked`` alone, never both and never neither. It returns the declared
  length, or None for chunks;
- ``whole_body`` calls ``framing``, reads the body, at most the cap of ``exact_framing``, and refuses one that is not all of its length, or chunks that did
  not each come whole with the trailer's empty line.

A refusal is ``IncompleteReply`` with one fixed message, which holds no part of the reply. The module uses only the standard library and ``exact_framing``
and runs on the host's Python.
"""

from __future__ import annotations

import http.client
from typing import Any

from ansible.module_utils.exact_framing import (
    DEFAULT_BODY_LIMIT_BYTES,
    FIELD_LINE,
    LINE_END,
    STATUS_LINE,
    AnswerNotWhole,
    WholeResponse,
    chunked_body,
    require_exact_framing,
)

# The most digits of a Content-Length that is read as a number.
LENGTH_DIGITS = 18


class IncompleteReply(http.client.HTTPException):
    """A reply that did not come whole. Its message is one of the fixed texts of this module."""


class WholeReply(WholeResponse):
    """A reply of the HTTP library under the exact-framing rule that keeps its status line and header block (``header_lines``) for ``framing`` to judge."""

    header_lines: list[bytes] | None = None

    def begin(self) -> None:
        self.header_lines = self.lines.kept
        try:
            super().begin()
        except AnswerNotWhole:
            # ``framing`` refuses the same lines, once the client holds the reply that it has to close.
            return


def header_block_whole(lines: list[bytes] | None) -> bool:
    """Whether the status line and the header block came whole and say one thing: one status line, each header line of the field form, and the empty line
    that ends the block (no second block, as an interim 1xx reply would make)."""
    if not lines or len(lines) < 2 or lines[-1] != LINE_END:
        return False
    if not lines[0].endswith(LINE_END) or STATUS_LINE.fullmatch(lines[0].removesuffix(LINE_END)) is None:
        return False
    return all(FIELD_LINE.fullmatch(line) for line in lines[1:-1])


def framing(reply: Any) -> int | None:
    """The declared length of a reply's body (0 for a 204), or None for chunks, once its header block came whole and frames the body exactly one way.
    Called before any read of the body; ``IncompleteReply`` otherwise."""
    if not header_block_whole(getattr(reply, "header_lines", None)):
        raise IncompleteReply("the header block did not end or holds a line that is not a header")
    lengths = reply.headers.get_all("Content-Length") or []
    codings = reply.headers.get_all("Transfer-Encoding") or []
    if reply.status == http.client.NO_CONTENT:
        if codings or lengths not in ([], ["0"]):
            raise IncompleteReply("a 204 is framed with a body")
        return 0
    if codings and (lengths or [coding.lower() for coding in codings] != ["chunked"]):
        raise IncompleteReply("the body is framed other than by chunks alone")
    if not codings and (len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdigit() or len(lengths[0]) > LENGTH_DIGITS):
        raise IncompleteReply("the body has no one decimal length")
    try:
        require_exact_framing(reply.status, reply.headers)
    except AnswerNotWhole:
        raise IncompleteReply("the reply is framed with a body that its status does not have") from None
    return None if codings else int(lengths[0])


def whole_body(reply: Any) -> bytes:
    """The whole body of a reply, read at once after ``framing``. The reply is closed whatever the result: under ``Connection: close`` the reply alone holds
    the socket's file, so a reply refused before its body was read would keep the socket open."""
    try:
        length = framing(reply)
        if length is None:
            try:
                return chunked_body(reply.fp, DEFAULT_BODY_LIMIT_BYTES)
            except AnswerNotWhole as error:
                raise IncompleteReply("the body is over the cap" if error.over_cap else "the chunks did not end with the trailer's empty line") from None
        if length > DEFAULT_BODY_LIMIT_BYTES:
            raise IncompleteReply("the body is over the cap")
        body = bytes(reply.read(length))
        if len(body) != length:
            raise IncompleteReply("the body is not its length")
        return body
    finally:
        reply.close()
