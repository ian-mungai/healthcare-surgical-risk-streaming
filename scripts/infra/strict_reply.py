"""The one reader of every JSON reply and record of the host commands: strict UTF-8 JSON of its form, or the command's own refusal.

The bytes are decoded as strict UTF-8 first (a byte sequence that is not UTF-8 is never repaired), then read with the project's ``strict_json`` (``scripts/
ingestion/closed.py``), which refuses an object that names a key twice, a number that is not finite and text that is not JSON. A reader that needs one JSON
type names it, and any other type is refused. Every refusal is the exception that the caller's ``refusal`` makes: the command's own fixed-text error, which
names no byte and no value of the reply. Nothing under ``scripts/infra`` calls ``json.loads`` or decodes with ``errors="replace"``
(``tests/fast/test_infra_strict_replies.py`` scans for both).
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.ingestion.closed import strict_json


def decode_json(raw: bytes | str, refusal: Callable[[], Exception], kind: type | None = None) -> Any:
    """The JSON value of ``raw``, or ``refusal()`` raised when ``raw`` is not strict UTF-8 JSON, or its value is not exactly of type ``kind``.

    Text must be encodable as UTF-8, so a lone surrogate that a lossy decoder left in it is refused too. A document that nests so deep that the parser runs
    out of stack is refused."""
    try:
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        text.encode("utf-8")
        value = strict_json(text)
    except ValueError, RecursionError:
        raise refusal() from None
    if kind is not None and type(value) is not kind:
        raise refusal()
    return value


def strict_text(raw: bytes) -> str | None:
    """``raw`` decoded as strict UTF-8, or None when it is not UTF-8 (never repaired)."""
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return None


def read_json(path: Path, refusal: Callable[[], Exception], kind: type | None = None) -> Any:
    """The JSON value of the file at ``path``, read as bytes and decoded as ``decode_json`` does. A file that cannot be read raises ``OSError``."""
    return decode_json(path.read_bytes(), refusal, kind)
