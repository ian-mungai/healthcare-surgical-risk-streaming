"""The one reader of every JSON reply and record of the host commands: strict UTF-8 JSON of its form, or the command's own refusal.

The bytes are decoded as strict UTF-8 first (a byte sequence that is not UTF-8 is never repaired), then read with the project's ``strict_json`` (``scripts/
ingestion/closed.py``), which refuses an object that names a key twice, a number that is not finite and text that is not JSON. A reader that needs one JSON
type names it, and any other type is refused. Every refusal is the exception that the caller's ``refusal`` makes: the command's own fixed-text error, which
names no byte and no value of the reply. Nothing under ``scripts/infra`` calls ``json.loads`` or decodes with ``errors="replace"``
(``tests/fast/test_infra_strict_replies.py`` scans for both).

The same holds for whether a file or a folder is there. ``Path.is_file``, ``is_dir``, ``exists`` and ``is_symlink`` answer no for a path that they cannot
examine, so ``is_file``, ``is_folder``, ``exists`` and ``mode_at`` here ask instead: only a path that names nothing says no, and any other failure raises
``OSError`` and stops the command (``tests/fast/test_infra_presence.py`` scans for the four methods).
"""

from __future__ import annotations

import stat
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


def mode_at(path: Path, *, follow: bool = True) -> int | None:
    """The mode of what ``path`` names, of a link itself with ``follow=False``, or None when it names nothing: a missing final component, a missing folder
    above it, a file in the place of such a folder or a link to nothing. Any other failure to examine the path raises ``OSError``, so what cannot be seen is
    never read as "nothing is there"."""
    try:
        return path.stat(follow_symlinks=follow).st_mode
    except FileNotFoundError, NotADirectoryError:
        return None


def is_file(path: Path) -> bool:
    """Whether ``path`` names a regular file. See ``mode_at`` for what says no."""
    return stat.S_ISREG(mode_at(path) or 0)


def is_folder(path: Path) -> bool:
    """Whether ``path`` names a folder. See ``mode_at`` for what says no."""
    return stat.S_ISDIR(mode_at(path) or 0)


def exists(path: Path) -> bool:
    """Whether ``path`` names anything. See ``mode_at`` for what says no."""
    return mode_at(path) is not None
