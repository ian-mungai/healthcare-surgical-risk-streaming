"""Closed input: a JSON object is accepted only with exactly its known fields, each of its known type.

A field named twice is refused, because the second value would silently replace the first. A pin file is read the same way: ``one_row_per_key`` gives
its rows by their key and refuses a second row for a key, so neither the first nor the last row of a key decides (card "Other runners: first or last pin
row wins"). ``strict_json`` and ``STRICT_DECODER`` also refuse a number
that is not finite. A refusal of ``parse_json`` or ``closed_object`` is a ``Notice`` that names the input by its
``Subject`` and the fields of its schema, never a value of the file. The command lines are closed the same way: ``QuietParser`` refuses a command line
that is not valid without repeating any of its words, under a fixed program name.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Callable, Hashable, Iterable, Mapping
from typing import Any, NoReturn

from scripts.held_output import advise, show_notices
from scripts.ingestion.notice import ClosedError, Code, Notice, Subject

APPROVED_STORAGE_ENDPOINT = "http://aistor:9000"


def is_approved_storage_endpoint(value: object) -> bool:
    """Whether ``value`` is exactly the address of the AIStor service on the Compose network. Every reader of the lake takes its S3 address through this one
    check, so none takes a cloud address, the instance metadata service, another port or another spelling of the approved one."""
    return isinstance(value, str) and value == APPROVED_STORAGE_ENDPOINT


class ClosedInputError(ClosedError, ValueError):
    """An input is not valid JSON or is an object with an unknown, missing or mistyped field."""


class RepeatedFieldError(ValueError):
    """A JSON object names one field twice."""


def reject_repeats(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    if len({name for name, _ in pairs}) != len(pairs):
        raise RepeatedFieldError
    return dict(pairs)


class PinRowError(ClosedError, ValueError):
    """A pin names one key in more than one row (``one_row_per_key``)."""


def one_row_per_key[Row, Key: Hashable](rows: Iterable[Row], key: Callable[[Row], Key], what: Subject) -> dict[Key, Row]:
    """The rows of a pin by their key, in their order: the one shared reader of a pin by its key. A second row for a key raises ``PinRowError`` with the
    notice ``PIN_KEY_TWICE``, which names the pin by its role (``what``) and the row by its place among ``rows`` (1 for the first), never a value of a row; a
    reader that kept the first or the last row of the key would let a row that nobody reviewed decide."""
    found: dict[Key, Row] = {}
    for position, item in enumerate(rows, 1):
        name = key(item)
        if name in found:
            raise PinRowError(Notice(Code.PIN_KEY_TWICE, subject=what, position=position))
        found[name] = item
    return found


def refuse_constant(_: str) -> NoReturn:
    """``NaN``, ``Infinity`` and ``-Infinity`` are not JSON."""
    raise ValueError("a number that is not finite")


def finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("a number that is not finite")
    return value


STRICT_DECODER = json.JSONDecoder(object_pairs_hook=reject_repeats, parse_constant=refuse_constant, parse_float=finite_float)


def strict_json(text: str | bytes) -> Any:
    """The JSON value of ``text``, for a reader that raises its own refusal on any ``ValueError``: text that is not JSON, a number that is not finite and an
    object that names a field twice, at any depth."""
    return json.loads(text, object_pairs_hook=reject_repeats, parse_constant=refuse_constant, parse_float=finite_float)


def parse_json(text: str | bytes, what: Subject) -> Any:
    """The JSON value of ``text``. Raise ``ClosedInputError`` when it is not JSON or when any object in it names a field twice."""
    try:
        return json.loads(text, object_pairs_hook=reject_repeats)
    except RepeatedFieldError:
        raise ClosedInputError(Notice(Code.REPEATED_FIELD, subject=what)) from None
    except ValueError:
        raise ClosedInputError(Notice(Code.NOT_JSON, subject=what)) from None


def closed_object(value: Any, required: Mapping[str, type], what: Subject, optional: Mapping[str, type] | None = None) -> dict[str, Any]:
    """Return ``value`` when it is an object whose fields are the required ones and any of the optional ones, each of exactly its type."""
    known = {**required, **(optional or {})}
    if type(value) is not dict or set(required) - set(value) or set(value) - set(known):
        if optional:
            raise ClosedInputError(Notice(Code.OBJECT_FIELDS_OPTIONAL, subject=what, fields=tuple(sorted(required)), optional=tuple(sorted(optional))))
        raise ClosedInputError(Notice(Code.OBJECT_FIELDS, subject=what, fields=tuple(sorted(required))))
    wrong = tuple(sorted(name for name, expected in known.items() if name in value and type(value[name]) is not expected))
    if wrong:
        raise ClosedInputError(Notice(Code.WRONG_TYPE, subject=what, fields=wrong))
    return value


class QuietParser(argparse.ArgumentParser):
    """An argument parser whose usage error names no word of the command line, so a mistyped value is never repeated on standard error."""

    def error(self, message: str) -> NoReturn:
        # The usage row: no word of the command line, and the command's other output is held and dropped (``scripts.held_output``).
        show_notices((Notice(Code.USAGE),))
        sys.exit(2)

    def exit(self, status: int = 0, message: str | None = None) -> NoReturn:
        # The usage line is fixed advice, so it shows also when the command's other output is held and dropped (``scripts.held_output``).
        if message:
            advise(message)
        sys.exit(status)
