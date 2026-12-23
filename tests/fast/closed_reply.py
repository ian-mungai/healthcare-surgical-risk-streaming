"""The one way an end-to-end runner reads what a job replies: one line, in the closed form that the runner asked for.

A job's output is not trusted to hold only what the runner expects. A reply is taken only when the output holds exactly one line with the prefix, the line is
one JSON document with no key twice and no number that standard JSON does not have or that is too large, and the document is exactly the schema: the same
keys, no more and no less, and each value of its exact type (``True`` is no number, ``1.0`` is no whole number). Anything else gives ``None``: nothing of it
is kept, and the caller records one fixed failure (``refuse``). No other line of the output is read.

A schema is:

- a type (``bool``, ``int``, ``str``, ``float``): a value of exactly that type; a ``float`` is finite;
- a mapping of names to schemas: an object with exactly those keys;
- a tuple of schemas: a value that fits one of them;
- ``Exactly(value)``: that value, with the same types all the way down;
- ``OneOf(texts)``: one of those texts;
- ``Matching(pattern)``: a text that is the whole pattern;
- ``ListOf(schema)``: a list whose items all fit;
- ``Items(schemas)``: a list of exactly those items, in that order;
- ``SomeOf(names, schema)``: an object whose keys are some of those names and whose values all fit;
- ``MapOf(pattern, schema)``: an object whose keys each are the whole pattern and whose values all fit;
- ``Fields(forms)``: an object whose keys are some of those of ``forms``, which the source writes, and whose values each fit the form of their key;
- ``Checked(check)``: a value that the runner's own closed check of every key and type accepts. Its check cannot be read, so it counts as leaving keys open;
- ``NOTHING``: ``None``.

A form proves the shape of a value and never where the value came from: a value that a service or a job replied has the form that it fits and nothing more. A
reply may be read in any form; a runner saves a value only after it bound the value to what the run asked for, and a sealed run saves no document in a form
that leaves its keys open.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from scripts.process import run_command
from scripts.reply_reader import Pass, process_reply
from scripts.stack.limits import load_limits, variable_name
from tests.e2e.run_record import ROOT, Record, output_lines
from tests.e2e.run_record import strict_document as strict_document
from tests.e2e.run_record import strict_json as strict_json
from tests.fast.sealed_record import mint_written

REFUSED = "the reply is not one line in the closed form that was asked for"
REPLY_CASE = "the reply of a job"
REPLY_EXPECTED = "the job prints one reply in the closed form of its step: exactly its keys, each value of its type, and nothing else"
NOTHING = type(None)
HASH = r"[0-9a-f]{64}"


@dataclass(frozen=True)
class Exactly:
    value: object


@dataclass(frozen=True)
class OneOf:
    texts: Collection[str]


@dataclass(frozen=True)
class Matching:
    pattern: str


@dataclass(frozen=True)
class ListOf:
    item: object


@dataclass(frozen=True)
class Items:
    """A list of exactly these items, in this order."""

    items: Sequence[object]


@dataclass(frozen=True)
class Fields:
    """An object whose keys are some of those of ``fields`` and whose values each fit the form of their key: the keys are the source's, never any other."""

    fields: Mapping[str, object]


@dataclass(frozen=True)
class Checked:
    """A value that the runner's own closed check accepts: the check reads every key and every type of the value and gives ``True`` only for the exact form."""

    check: Callable[[object], bool]


@dataclass(frozen=True)
class MapOf:
    """An object whose keys each are the whole pattern and whose values all fit."""

    pattern: str
    item: object


@dataclass(frozen=True)
class SomeOf:
    names: Collection[str]
    item: object


COLUMN_TYPES: dict[str, type] = {"bigint": int, "int": int, "double": float, "string": str, "boolean": bool}


def row_schema(columns: Sequence[tuple[str, str]], **override: object) -> dict[str, object]:
    """One row of a table as a reply holds it: exactly its columns, each of its type or null. ``override`` gives a column a closer schema."""
    return {name: override[name] if name in override else (NOTHING, COLUMN_TYPES[kind]) for name, kind in columns}


def keys_open(schema: object) -> bool:
    """Whether the schema, or a part of it, leaves the keys of an object open: to any text of a shape (``MapOf``) or to whatever a function accepts
    (``Checked``, whose inside cannot be read). A reply may be read in such a form; a sealed run saves no document in one, because a key is saved as a value
    is."""
    if isinstance(schema, MapOf | Checked):
        return True
    if isinstance(schema, Fields):
        return any(keys_open(item) for item in schema.fields.values())
    if isinstance(schema, Mapping):
        return any(keys_open(item) for item in schema.values())
    if isinstance(schema, tuple):
        return any(keys_open(item) for item in schema)
    if isinstance(schema, ListOf | SomeOf):
        return keys_open(schema.item)
    return isinstance(schema, Items) and any(keys_open(item) for item in schema.items)


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, allow_nan=False)


def fits(schema: object, value: object) -> bool:
    """Whether ``value`` is exactly what ``schema`` allows."""
    if isinstance(schema, type):
        return type(value) is schema and (not isinstance(value, float) or math.isfinite(value))
    if isinstance(schema, Mapping):
        return isinstance(value, dict) and set(value) == set(schema) and all(fits(item, value[name]) for name, item in schema.items())
    if isinstance(schema, tuple):
        return any(fits(item, value) for item in schema)
    if isinstance(schema, Exactly):
        return type(value) is type(schema.value) and canonical(value) == canonical(schema.value)
    if isinstance(schema, OneOf):
        return type(value) is str and value in schema.texts
    if isinstance(schema, Matching):
        return type(value) is str and re.fullmatch(schema.pattern, value) is not None
    if isinstance(schema, ListOf):
        return isinstance(value, list) and all(fits(schema.item, item) for item in value)
    if isinstance(schema, Items):
        return isinstance(value, list) and len(value) == len(schema.items) and all(fits(item, found) for item, found in zip(schema.items, value, strict=True))
    if isinstance(schema, Fields):
        return isinstance(value, dict) and set(value) <= set(schema.fields) and all(fits(schema.fields[name], item) for name, item in value.items())
    if isinstance(schema, Checked):
        return schema.check(value) is True
    if isinstance(schema, MapOf):
        return isinstance(value, dict) and all(re.fullmatch(schema.pattern, name) and fits(schema.item, item) for name, item in value.items())
    if isinstance(schema, SomeOf):
        return isinstance(value, dict) and set(value) <= set(schema.names) and all(fits(schema.item, item) for item in value.values())
    raise TypeError("not a schema")


def read_reply(output: str, schema: object, prefix: str = "RESULT ", then: tuple[tuple[str, object], ...] = ()) -> dict[str, Any] | None:
    """The reply of a job from its standard output: the one line that starts with ``prefix``, whole with its final newline, when it fits ``schema``, else
    ``None``. One answer per read (rule S8): the reply, then one whole line for each ``(prefix, schema)`` of ``then`` in that order (the other replies of the
    same program, each in its own closed form), end the output, so any text after them (a cut line, a bare ``RESULT``, a repeated line or a trailing message),
    a follow-on line that does not fit its own form and any other line that starts with the word of one of the prefixes make the read unproved. Lines before
    the reply are not read."""
    lines = output_lines(output) or []
    at = len(lines) - 1 - len(then)
    words = [start.strip() for start in (prefix, *(start for start, _ in then))]
    claimed = [index for index, line in enumerate(lines) if any(line.startswith(word) for word in words)]
    if at < 0 or claimed != list(range(at, len(lines))) or not lines[at].startswith(prefix):
        return None
    for line, (start, form) in zip(lines[at + 1 :], then, strict=True):
        follow = strict_document(line[len(start) :]) if line.startswith(start) else None
        if not isinstance(follow, dict) or not fits(form, follow):
            return None
    document = strict_document(lines[at][len(prefix) :])
    return document if isinstance(document, dict) and fits(schema, document) else None


def job_product(code: int, out: str, err: str, *, row: str, warnings: Collection[str] = ()) -> str | None:
    """The product of a job whose reply ``process_reply`` passes (rule E9) with the row ``row`` that the caller expects, no warning but ``warnings`` and its
    last line whole, else ``None``: the one way that a runner takes the standard output of a job, which no reader credits alone. A pass of any other row (the
    success row of another command) gives ``None``."""
    verdict = process_reply(out, err, code)
    if not isinstance(verdict, Pass) or verdict.row != row or not set(verdict.warnings) <= set(warnings) or verdict.whole_lines() is None:
        return None
    return verdict.product


# One line of the limits environment that ``python -m scripts.stack.limits render`` writes (``scripts.stack.limits.render_environment``).
LIMIT_LINE = re.compile(r"MEM_LIMIT_[A-Z0-9_]+=[1-9][0-9]*m")


def rendered_limits(timeout: float = 60) -> str | None:
    """The limits environment that ``python -m scripts.stack.limits render`` writes, when its whole reply passes with ``exited_0`` (``job_product``) and its
    product is one whole limit line (``LIMIT_LINE``) for each Compose service of the tracked limits file, each once and in name order, as the renderer gives
    them, else None: a runner writes no limits file from a reply that the reader did not pass (rule E9.9 b), nor from one that leaves a service out."""
    result = run_command(str(ROOT / ".venv" / "bin" / "python"), ["-m", "scripts.stack.limits", "render"], cwd=ROOT, timeout=timeout, keep_newlines=True)
    product = job_product(result.returncode, result.stdout, result.stderr, row="exited_0")
    lines = Pass(product, "exited_0").whole_lines() if product else None
    if not lines or not all(LIMIT_LINE.fullmatch(line) for line in lines):
        return None
    services = [variable_name(name) for name, entry in sorted(load_limits().services.items()) if entry.runtime == "compose"]
    return product if [line.partition("=")[0] for line in lines] == services else None


def closing_lines(output: str, receipts: Sequence[str], word: str | None = None) -> bool:
    """Whether a program's whole output (``output_lines``) ends with exactly the fixed lines ``receipts``, in that order, with nothing after them (rule S8),
    and no line before them starts with ``word``, by default the first word of the first receipt: a receipt said once more, or another line of its kind
    before it, makes the read unproved. Lines of another kind before the receipts are not read."""
    lines = output_lines(output)
    if lines is None or not receipts or len(lines) < len(receipts) or lines[len(lines) - len(receipts) :] != list(receipts):
        return False
    start = receipts[0].split(" ")[0] if word is None else word
    return not any(line.startswith(start) for line in lines[: len(lines) - len(receipts)])


def job_document(code: int, out: str, err: str, prefix: str = "RESULT ", *, row: str, warnings: Collection[str] = ()) -> dict[str, Any]:
    """The document on the one ``prefix`` line of the product of a job whose whole reply ``process_reply`` passes with the row ``row`` (``job_product``, rule
    E9), or an empty one: for a runner that checks the document's keys itself and has no closed form of it."""
    product = job_product(code, out, err, row=row, warnings=warnings)
    lines = [line for line in (Pass(product, "exited_0").whole_lines() or ()) if line.startswith(prefix)] if product is not None else []
    document = strict_document(lines[0][len(prefix) :]) if len(lines) == 1 else None
    return document if isinstance(document, dict) else {}


def read_reply_file(text: str, schema: object) -> dict[str, Any] | None:
    """The reply that a job left as one file, when the whole file is one document that fits ``schema``, else ``None``."""
    document = strict_document(text)
    return document if isinstance(document, dict) and fits(schema, document) else None


def refuse(record: Record) -> None:
    """The one fixed failure of a reply that is not in its closed form. Nothing of the reply is in it."""
    record.expect(mint_written(REPLY_CASE), mint_written("control"), mint_written(REPLY_EXPECTED), REFUSED, False)


def accepted_job_reply(record: Record, code: int, out: str, err: str, schema: object, prefix: str = "RESULT ", *, row: str) -> tuple[int, dict[str, Any]]:
    """``accepted_reply`` for a job of the project, which ends with a row of the result table (rule E9.7): the standard output is the product only when the
    whole reply passes ``process_reply`` with the row ``row`` (``job_product``). A job that exited 0 with a reply that is no such pass (a refusal row, the
    success row of another command, a traceback, a second row, a cut line or no row on standard error) is refused (``refuse``) and gives 1 and no reply,
    whether or not the runner reads a line of its output."""
    if code != 0:
        return code, {}
    product = job_product(code, out, err, row=row)
    if product is None:
        refuse(record)
        return 1, {}
    return accepted_reply(record, code, product, schema, prefix)


def accepted_reply(record: Record, code: int, output: str, schema: object, prefix: str = "RESULT ") -> tuple[int, dict[str, Any]]:
    """The exit code and the reply that a runner may use: those of a job that exited 0 with a reply in its closed form. A job that exited with another code
    gives its code and no reply. A job that exited 0 with anything else is refused (``refuse``) and gives 1 and no reply. With no ``schema`` (``None``), no line
    of the output is read."""
    if code != 0 or schema is None:
        return code, {}
    reply = read_reply(output, schema, prefix)
    if reply is None:
        refuse(record)
        return 1, {}
    return code, reply
