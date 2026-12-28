"""The one reader of a process's reply and of a GraphQL answer (lead rule E9, Dec 9 2026). Every judgment of a reply that decides a result (a job, a launcher, a
wrapper, a controller, a Dagster or GraphQL answer, a runner) goes through the two functions here; nothing else in ``scripts/``, ``spark/``,
``orchestration/`` or ``tests/`` parses process output or a GraphQL answer (``tests/fast/test_reply_sources.py``).

``process_reply(stdout, stderr, exit_status)`` judges the reply of a process of the project, one of three closed verdicts:

- ``Pass(product, row, warnings)``: the exit status is 0 and standard error is whole lines of the result table (``scripts.results``), each ended by its line
  break: warning rows and, as the last line and once only, a row whose status is 0. The standard output, the product, is released only with this verdict.
- ``Refused(row, warnings)``: the same, with a last row whose status is the exit status, which is not 0. Standard output is empty.
- ``Invalid(exit_status)``: any other reply: a negative status (the process was killed), no terminal row or two, a row of another status, the generic row of
  an invalid reply (``results.INVALID``, which is never a pass or a refusal at any status), a line that is no row of the table (a traceback, a line of a
  tool, a line without its line break), a warning that marks a failed check beside a status of 0, bytes or a text that UTF-8 cannot hold, or a product beside
  a failure. It keeps the status of the process (owner Q2, Dec 5 2026: the original status is preserved, including zero), and its ``row`` is what a wrapper
  of the reply shows: ``results.INVALID`` at every status (rule E9.9 d), never ``exited_0`` and never the row of a refusal.

The bytes reach the function as the process wrote them (rule E9.5): no layer before it completes a cut line, translates a newline, replaces a bad byte or
decodes with replacement. A product whose last line is cut is a ``Pass`` whose ``whole_lines`` is ``None``, which no reader of a product credits.

``graphql_reply(document, expected_shape)`` judges the answer of a GraphQL server: ``Answer(data)`` only for one JSON object whose only member is
``data``, with no key given twice at any depth, and whose ``data`` is exactly ``expected_shape``, else ``NoAnswer()``. A shape is: a dict, which holds
exactly its keys, each of its own shape; a one item list, a list of items of that shape; a tuple, any one of its shapes; a type (``str``, ``int``,
``bool``), a value of exactly that type; a text, a number, a boolean or None, exactly that value; ``Other(names)``, any text but one of the names;
``Text()``, a text that is not empty. A union member that is not the expected ``__typename``, an ``errors`` member at any level, an extra or a missing
key and an event that is not complete are no answer. ``Answer.named`` and ``NoAnswer.named`` give the values that the text names for a key, with every
repeat kept and also in text that is no JSON: the doubt of a gate that must see an ID that an answer refused.

The module holds the standard library and the result table only.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any

from scripts import results

FAILED_CHECK_WARNINGS = frozenset(code for code in results.WARNINGS if code.startswith("check_failed_"))


@dataclass(frozen=True, slots=True)
class Pass:
    """A reply that ended with a row of the status 0: the product that it releases, its row and its warnings."""

    product: str
    row: str
    warnings: tuple[str, ...] = ()

    def whole_lines(self) -> tuple[str, ...] | None:
        """The lines of the product, each ended by its line break, or None when the last line is cut."""
        if not self.product:
            return ()
        return tuple(self.product[:-1].split("\n")) if self.product.endswith("\n") else None


@dataclass(frozen=True, slots=True)
class Refused:
    """A reply that ended with a row of the status of the process, which is not 0: its row and its warnings. It releases no product."""

    row: str
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Invalid:
    """A reply that is no whole reply of the grammar. It keeps the exit status of the process."""

    exit_status: int

    @property
    def row(self) -> str:
        """The row that a wrapper of the reply shows: ``results.INVALID`` at every status (rule E9.9 d), so that no wrapper turns an invalid reply into a
        refusal row or into ``exited_0``, and a reader of the wrapper judges it invalid again with the status of the process."""
        return results.INVALID


Verdict = Pass | Refused | Invalid


def text_of(data: object) -> str | None:
    """The text of ``data``, which is never changed to make it text: bytes that are not UTF-8, and a text that UTF-8 cannot write (a byte that a lossless
    decoder, ``os.fsdecode``, kept as a lone surrogate), are no text (rule E9.5)."""
    if isinstance(data, bytes):
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(data, str):
        return None
    try:
        data.encode("utf-8")
    except UnicodeEncodeError:
        return None
    return data


def process_reply(stdout: bytes | str, stderr: bytes | str, exit_status: int) -> Verdict:
    """The verdict of the reply of one process (the module's docstring)."""
    status = exit_status if isinstance(exit_status, int) and not isinstance(exit_status, bool) else 1
    out, err = text_of(stdout), text_of(stderr)
    if status != exit_status or status < 0 or out is None or err is None or not err.endswith("\n"):
        return Invalid(status)
    codes = [results.code_of(line) for line in err[:-1].split("\n")]
    *before, terminal = codes
    if terminal is None or terminal in results.WARNINGS or terminal == results.INVALID or any(code not in results.WARNINGS for code in before):
        return Invalid(status)
    if results.TABLE[terminal].status != status:
        return Invalid(status)
    warnings = tuple(dict.fromkeys(code for code in before if code is not None))
    if status != 0:
        return Invalid(status) if out else Refused(terminal, warnings)
    return Invalid(status) if FAILED_CHECK_WARNINGS.intersection(warnings) else Pass(out, terminal, warnings)


def unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    found = dict(pairs)
    if len(found) != len(pairs):
        raise ValueError("a key is given twice")
    return found


def refuse_constant(name: str) -> Any:
    raise ValueError(f"{name} is no JSON value")


@dataclass(frozen=True, slots=True)
class Text:
    """A shape: a text that is not empty (``Text()``)."""


@dataclass(frozen=True, slots=True)
class Other:
    """A shape: any text but one of ``names``, so that the event of a type whose fields are not asked for never takes the place of an event of ``names`` that
    lacks its fields."""

    names: tuple[str, ...]


class Pairs(list[tuple[str, Any]]):
    """A JSON object with every pair kept, so that a key given twice is seen twice."""


def pairs_of(pairs: list[tuple[str, Any]]) -> Pairs:
    return Pairs(pairs)


def tree_of(text: str) -> Any:
    try:
        return json.loads(text, object_pairs_hook=pairs_of, parse_constant=refuse_constant)
    except ValueError, RecursionError:
        return None


def objects(tree: Any) -> list[Pairs]:
    found: list[Pairs] = []
    waiting = [tree]
    while waiting:
        item = waiting.pop()
        if isinstance(item, Pairs):
            found.append(item)
            waiting.extend(value for _, value in item)
        elif isinstance(item, list):
            waiting.extend(item)
    return found


def named_in(text: str, key: str, parent: str | None, scope: str | None) -> tuple[object, ...]:
    """Every value that ``text``, JSON or not, names for ``key``. Without ``parent``: each member ``key`` of any object, and each ``"key": value`` that the
    text holds as plain text, a value that is not JSON being None. With ``parent``: for each object under a member ``parent`` (of an object that no other name
    than ``scope`` heads), its member ``key``, or None when it has none; text that is no JSON names nothing."""
    tree = tree_of(text)
    if parent is None:
        found: list[object] = []
        for value in re.findall(r'"' + re.escape(key) + r'"\s*:\s*("(?:[^"\\]|\\.)*"|[^\s,}\]]+)', text):
            try:
                found.append(json.loads(value))
            except ValueError:
                found.append(None)
        found.extend(value for item in objects(tree) for name, value in item if name == key)
        return tuple(found)
    ids: list[object] = []
    for item in objects(tree):
        names = [value for name, value in item if name == "name"]
        ours = scope is None or not names or scope in names or not all(isinstance(name, str) and name for name in names)
        for name, value in item:
            if name == parent and ours and isinstance(value, Pairs):
                ids.extend([found for member, found in value if member == key] or [None])
    return tuple(ids)


@dataclass(frozen=True, slots=True)
class Answer:
    """The ``data`` of a whole answer, and the text that it came from."""

    data: dict[str, Any]
    text: str = field(default="", compare=False, repr=False)

    def named(self, key: str, *, parent: str | None = None, scope: str | None = None) -> tuple[object, ...]:
        return named_in(self.text, key, parent, scope)


@dataclass(frozen=True, slots=True)
class NoAnswer:
    """An answer that is not whole, and the text that it came from. ``named`` gives what that text names for a key (``named_in``), also when it is no JSON."""

    text: str = field(default="", compare=False, repr=False)

    def named(self, key: str, *, parent: str | None = None, scope: str | None = None) -> tuple[object, ...]:
        return named_in(self.text, key, parent, scope)


def fits(value: object, shape: object) -> bool:
    if isinstance(shape, dict):
        return isinstance(value, dict) and value.keys() == shape.keys() and all(fits(value[key], wanted) for key, wanted in shape.items())
    if isinstance(shape, list):
        return isinstance(value, list) and all(fits(item, shape[0]) for item in value)
    if isinstance(shape, tuple):
        return any(fits(value, wanted) for wanted in shape)
    if isinstance(shape, Text):
        return type(value) is str and value != ""
    if isinstance(shape, Other):
        return type(value) is str and value not in shape.names
    if isinstance(shape, type):
        return type(value) is shape
    return type(value) is type(shape) and value == shape


def graphql_reply(document: bytes | str, expected_shape: dict[str, Any]) -> Answer | NoAnswer:
    """The verdict of the answer of a GraphQL server (the module's docstring)."""
    text = text_of(document)
    if text is None:
        return NoAnswer()
    try:
        found = json.loads(text, object_pairs_hook=unique_keys, parse_constant=refuse_constant)
    except ValueError, RecursionError:
        return NoAnswer(text)
    if not isinstance(found, dict) or found.keys() != {"data"} or not fits(found["data"], expected_shape):
        return NoAnswer(text)
    return Answer(found["data"], text)
