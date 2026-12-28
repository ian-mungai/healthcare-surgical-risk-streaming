"""The one way a stack runner compares what the project's own command replied, a file that the command kept, or an event of the project's Dagster op: to
its complete expected form (lead rules E6, Dec 5 2026, and E9, Dec 9 2026).

Rule E9: every judgment of a process's reply or of a GraphQL answer goes through ``scripts/reply_reader.py`` (``process_reply`` and ``graphql_reply``);
nothing here parses either. ``tests/fast/test_reply_sources.py`` scans the runners for a parse of one outside that module.

- ``reply_row(stdout, stderr, status, warnings)``: the row of the reply of a process that exited with ``status``, or None. It is the row of the verdict
  of ``process_reply`` (a pass or a refusal) and only when every warning of the verdict is one that the check names (``warnings``); an invalid reply, a
  killed process (negative status) and a status that is not the row's give None. No runner takes a row without the status: ``constant_statuses`` of
  ``tests/fast/test_reply_sources.py`` refuses a constant in the place of the status.

- ``reply_warnings(stdout, stderr, status)``: the warnings of a whole reply, for a run's own record of what a job made.

- ``make_refusal(stdout, stderr, status, target)``: the row of the command's refusal inside the reply of one call of Make that failed its recipe, else None.

- ``last_line(reply, pattern)``: the match of ``pattern`` on the last line of a whole reply, for a command whose product ends with the line that says how it
  ended.

- ``same_reply(reply, lines)``: the text is exactly ``lines``, each ended by one line break, in that order, and nothing else. ``no_reply(reply)`` is the
  empty text.

- ``one_line(reply, pattern)`` and ``lines_match(reply, patterns)``: the text is exactly one line, or one line for each pattern, each ended by its line
  break and each the whole of its pattern (``re.fullmatch``). They give the matches, so that a runner reads a figure that the command measured from a
  line whose every other part is fixed, and then checks the figure. The lines come from ``Pass.whole_lines``.

- ``same_event(answer, event)``: the answer is a whole GraphQL answer of the Dagster log query (``graphql_reply`` with ``EVENTS_SHAPE``) and exactly one
  event of it is ``event``: the same keys and values, its type, its run and its message included, and nothing more. The answer logs no other result of a
  failure: a log message that is a row of the result table with a status other than 0 is ``event`` itself, or the answer fails.

- ``same_life(answer, run_id, kinds)``: the answer is a whole GraphQL answer of the Dagster log query, and its events are the whole life of the run: each is of
  ``run_id``, and their types are exactly ``kinds``, in that order.

- ``holds_none(reply, values)``: no value of ``values`` is in the reply, as written or as its JSON strings mean it. It accepts nothing by itself: it is the
  guard that a refusal names no secret or figure, beside a check of the whole reply. ``events_hold_none(answer, values)`` is that guard for the events of a
  run: only a whole answer passes it. ``whole_log(code, text)`` is the proof that a container's log was read, for a search of it,
  ``whole_table(code, text, names)`` that a table with a row for each name was, ``whole_model(code, text, services)`` that a rendered Compose model was,
  and ``ended_text(code, out)`` the text of a read whose command closes with the fixed last line of ``READ_ENDED``.

- ``kept_code(value)`` is the code that a kept field or file holds, or None when the value is no code of the table. ``kept_codes(text)`` is the list of
  codes that a kept list of codes holds. A check of a result passes only on the code that it expects.

- ``same_record(document, expected)``: a kept record (a parsed JSON object) is exactly ``expected``: the same keys and values, each of the same type,
  and nothing more. ``kept_record(text)`` is the one JSON object that a kept file holds as its whole text, with each key once at every depth, or None.

- ``same_text(kept, expected)``: a kept file is exactly ``expected``, text or bytes of the same kind.

- ``ip_addresses(code, out, err)``: the addresses of a whole read of ``ip -o -4 addr show`` (``tool_lines`` with its one-line form), or None.
"""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Mapping, Sequence
from typing import Any

from scripts import results
from scripts.ingestion.closed import strict_json
from scripts.reply_reader import Answer, Invalid, Other, Pass, Refused, graphql_reply, process_reply
from tests.fast.secret_inputs import ScanUnfinished, decoded_strings

# The last line of a shell read whose text may be empty (a listing, a search, a file), and the command that writes it after all of the read's own text.
READ_END = "the search ended"
READ_ENDED = f"printf '\\n%s\\n' '{READ_END}'"


def lines_text(lines: Sequence[str]) -> str:
    """The text of ``lines``, each ended by one line break."""
    return "".join(f"{line}\n" for line in lines)


def same_reply(reply: object, lines: Sequence[str]) -> bool:
    """Whether ``reply`` is text that is exactly ``lines``, each ended by one line break, and nothing else."""
    if not isinstance(reply, str) or isinstance(lines, str):
        return False
    return all(isinstance(line, str) and "\n" not in line for line in lines) and reply == lines_text(lines)


def no_reply(reply: object) -> bool:
    """Whether ``reply`` is empty text."""
    return same_reply(reply, ())


def one_line(reply: object, pattern: re.Pattern[str]) -> re.Match[str] | None:
    """The match of ``pattern`` on the one line of ``reply``, or None when the reply is not exactly one line, ended by its line break, that is the whole
    pattern."""
    found = lines_match(reply, [pattern])
    return None if found is None else found[0]


def one_text(reply: object, pattern: re.Pattern[str]) -> re.Match[str] | None:
    """The match of ``pattern`` on the whole of ``reply``, a text that its script writes with no line break, or None for any other reply."""
    return pattern.fullmatch(reply) if isinstance(reply, str) and reply.splitlines() == [reply] else None


def lines_match(reply: object, patterns: Sequence[re.Pattern[str]]) -> list[re.Match[str]] | None:
    """The match of each pattern on its own line of ``reply``, or None when the reply is not exactly one line, ended by its line break, for each pattern,
    each line the whole of its pattern (``re.fullmatch``). A runner reads the figures that the command measured from them and then compares the whole reply
    with ``same_reply`` to the lines that those figures give."""
    lines = Pass(reply, "exited_0").whole_lines() if isinstance(reply, str) else None
    if lines is None or len(lines) != len(patterns) or not patterns:
        return None
    found = [pattern.fullmatch(line) for pattern, line in zip(patterns, lines, strict=True)]
    return None if any(match is None for match in found) else [match for match in found if match is not None]


def last_line(reply: object, pattern: re.Pattern[str]) -> re.Match[str] | None:
    """The match of ``pattern`` on the last line of ``reply``, when the reply is whole (every line, the last included, ended by its line break) and that line is
    the whole of the pattern, else None: for a command whose product ends with one line that says how it ended."""
    lines = Pass(reply, "exited_0").whole_lines() if isinstance(reply, str) else None
    return pattern.fullmatch(lines[-1]) if lines else None


def identical(found: object, expected: object) -> bool:
    """Whether two parsed JSON values are equal and of the same type at every depth: ``3.0`` is not ``3`` and ``True`` is not ``1``."""
    if type(found) is not type(expected):
        return False
    if isinstance(found, dict) and isinstance(expected, dict):
        return found.keys() == expected.keys() and all(identical(value, expected[key]) for key, value in found.items())
    if isinstance(found, list) and isinstance(expected, list):
        return len(found) == len(expected) and all(identical(item, wanted) for item, wanted in zip(found, expected, strict=True))
    return found == expected


ERROR = {"message": str, "stack": [str], "causes": ([{"message": str, "stack": [str]}], None)}
# The types of the error events (``ErrorEvent`` in dagster_graphql 1.13.31, schema/logs/events.py). The query asks the error of each, so each carries its error
# member and none is a plain message (rule E9.8). The server gives the first three a null error when they have none (``from_dagster_event_record`` in
# implementation/events.py): each run logs an ``EngineEvent`` that reports no error. The others always have one: each maker of a step failure sets it, and a
# retry, a hook's error and a failed resource cannot be answered without it.
NULLABLE_ERROR_EVENTS = ("EngineEvent", "RunCanceledEvent", "RunFailureEvent")
ERROR_EVENTS = (*NULLABLE_ERROR_EVENTS, "ExecutionStepFailureEvent", "ExecutionStepUpForRetryEvent", "HookErroredEvent", "ResourceInitFailureEvent")
# One event of the query of ``EVENTS_QUERY`` (``tests/e2e/stack_groups.py``): a log message, any other message event that is no error event, or an error event
# with its error, each complete and with the run that it is of. No branch takes an error event without its error member. Dagster answers at
# most its own limit of events in one reply, so a reply that more events follow (``hasMore``) is no whole log.
EVENTS_SHAPE: dict[str, Any] = {
    "logsForRun": {
        "__typename": "EventConnection",
        "hasMore": False,
        "events": [
            (
                {"__typename": "LogMessageEvent", "runId": str, "message": str},
                {"__typename": Other(ERROR_EVENTS), "runId": str, "message": str},
                *({"__typename": name, "runId": str, "message": str, "error": None} for name in NULLABLE_ERROR_EVENTS),
                {"__typename": str, "runId": str, "message": str, "error": ERROR},
            )
        ],
    }
}


def events_of(answer: object, shape: Mapping[str, Any] = EVENTS_SHAPE) -> list[dict[str, Any]] | None:
    """The events of a whole answer of the Dagster log query, or None."""
    whole = graphql_reply(answer, dict(shape)) if isinstance(answer, str | bytes) else None
    return list(whole.data["logsForRun"]["events"]) if isinstance(whole, Answer) else None


def failure_logged(event: Mapping[str, Any]) -> bool:
    """Whether the event is a log message that is a failure's row of the result table."""
    code = results.code_of(event.get("message")) if event.get("__typename") == "LogMessageEvent" else None
    return code is not None and code not in results.WARNINGS and results.TABLE[code].status != 0


def same_event(answer: object, event: Mapping[str, Any], shape: Mapping[str, Any] = EVENTS_SHAPE) -> bool:
    """Whether exactly one event of the answer is ``event`` (its type, its run, its message and every other key that the query asks for, and no other key) and
    the answer logs no other failure's row."""
    events = events_of(answer, shape)
    if events is None:
        return False
    matched = [found for found in events if identical(found, dict(event))]
    return len(matched) == 1 and all(identical(found, dict(event)) for found in events if failure_logged(found))


def same_life(answer: object, run_id: str, kinds: Sequence[str], shape: Mapping[str, Any] = EVENTS_SHAPE) -> bool:
    """Whether the answer holds the whole life of the run ``run_id``: every event is of it, and their types are exactly ``kinds``, at least one, in that
    order."""
    events = events_of(answer, shape)
    return bool(events) and [(event["runId"], event["__typename"]) for event in events or []] == [(run_id, kind) for kind in kinds]


def events_hold_none(answer: object, values: Collection[str]) -> bool:
    """Whether ``answer`` is a whole answer of the Dagster log query and no text of ``values`` is anywhere in it. An answer that is not whole holds nothing that
    can be judged, so it is no proof."""
    events = events_of(answer)
    return events is not None and holds_none(answer, values) and holds_none(events, values)


def holds_none(reply: object, values: Collection[str]) -> bool:
    """Whether no text of ``values`` is in ``reply``, a text, or anywhere in a parsed value (a Dagster answer, or a list of the texts that a runner read), as
    it is written or in what a JSON string of it means, at every depth (``decoded_strings``: JSON can write any character as an escape). Every value is a
    non-empty text. A search that could not finish is no proof. The caller proves that each text was read whole."""
    texts = [reply] if isinstance(reply, str) else [json.dumps(reply), *decoded_texts(reply)]
    try:
        texts += [decoded for text in (texts if isinstance(reply, str) else texts[1:]) for decoded in decoded_strings(text)]
    except ScanUnfinished:
        return False
    return all(isinstance(value, str) and value and not any(value in text for text in texts) for value in values)


def ended_text(code: int, out: object, end: str = READ_END) -> str | None:
    """The text of a read whose command writes, after all of it, one line break and the line ``end``, when it exited 0 and its output ends so; else None. A
    listing or a file that ends early with exit 0 has no such last line, so an empty text is a text that was read to its end."""
    closing = f"\n{end}\n"
    return out[: -len(closing)] if code == 0 and isinstance(out, str) and out.endswith(closing) else None


def whole_log(code: int, text: object) -> bool:
    """Whether the read of a log that must hold something exited 0 and gave text whose last line is ended by its line break. An empty log of a container that
    must have written something is a failed read, and so is one that ends inside a line. ``text`` is the client's standard output alone: Compose writes the
    lines of the containers there and its own warnings on standard error, so a warning is no log. The caller still searches both streams.

    Exit 0 of a direct Docker or Compose client is the proof that its answer was whole, so such a read needs no other one: ``docker logs`` and ``docker top``
    exit 1 with "unexpected EOF" when the daemon's answer is cut, also after a complete line (measured on Dec 22 2026 with the Docker client 29.10.2 on macOS
    and Linux against a stand-in daemon)."""
    return code == 0 and isinstance(text, str) and bool(text.strip()) and text.endswith("\n")


def whole_table(code: int, text: object, names: Collection[str]) -> bool:
    """Whether the read of a tool's table exited 0 and gave whole lines (``whole_log``), with a row of its own for each of ``names`` below the header: a row
    that holds the name, and no other of ``names``, as a word. An empty table, and one that ends inside a row or before a name, is a failed read."""
    if not whole_log(code, text) or not isinstance(text, str) or not names:
        return False
    held = [set(names) & set(line.split()) for line in text.splitlines()[1:]]
    return all({name} in held for name in names)


def whole_model(code: int, text: object, services: Collection[str]) -> bool:
    """Whether ``docker compose config --format json`` exited 0 and gave one JSON document, with no key twice, whose services are objects, that of each of
    ``services`` (at least one) not empty. ``text`` is the client's standard output alone."""
    model = kept_record(text) if code == 0 else None
    defined = None if model is None else model.get("services")
    if not isinstance(defined, dict) or not services or not all(isinstance(body, dict) for body in defined.values()):
        return False
    return all(defined.get(name) for name in services)


def decoded_texts(value: object) -> list[str]:
    """Each text of a parsed JSON value, at every depth, the keys included."""
    if isinstance(value, dict):
        return [text for item in value.items() for part in item for text in decoded_texts(part)]
    if isinstance(value, list):
        return [text for item in value for text in decoded_texts(item)]
    return [value] if isinstance(value, str) else []


def reply_row(stdout: object, stderr: object, status: int, warnings: Collection[str] = ()) -> str | None:
    """The row of the verdict of ``process_reply`` (a pass or a refusal) of a process that exited with ``status``, when every warning of the verdict is one that
    the check names; None for any other reply."""
    if not results.WARNINGS.issuperset(warnings):
        raise ValueError("a check names as warnings only warnings of the result table")
    if not isinstance(stdout, bytes | str) or not isinstance(stderr, bytes | str):
        return None
    verdict = process_reply(stdout, stderr, status)
    if isinstance(verdict, Invalid):
        return None
    return verdict.row if set(verdict.warnings) <= set(warnings) else None


# Make's own report of a failed recipe, which ends the standard error of a refused ``make <target>``: the command's reply (the bytes before it, which the recipe
# wrote) and then the report, which names the target and the status of the recipe. A Make that found no target reports something else and never fits.
MAKE_FAILED = re.compile(r"(?P<child>.*)make: \*\*\* \[(?:Makefile:[0-9]+: )?(?P<target>[a-z][a-z-]*)\] Error (?P<status>[1-9][0-9]{0,2})\n", re.DOTALL)
MAKE_FAILURE_STATUS = 2


def make_refusal(stdout: object, stderr: object, status: int, target: str) -> str | None:
    """The row of the command's refusal in the reply of one call of Make for ``target``, else None. Make ends a failed recipe with its own status, 2, and
    its own report on standard error (``MAKE_FAILED``); the bytes before the report are the command's own reply, judged as they are by ``process_reply``
    with the status that the report names (rule E9.9 b): the row is read from this call and never from another. Make's own report of a missing target, a
    killed Make, a product and a reply of the command that is no refusal give None."""
    if status != MAKE_FAILURE_STATUS or not isinstance(stdout, bytes | str) or not isinstance(stderr, str):
        return None
    found = MAKE_FAILED.fullmatch(stderr)
    if found is None or found["target"] != target:
        return None
    verdict = process_reply(stdout, found["child"], int(found["status"]))
    return verdict.row if isinstance(verdict, Refused) and not verdict.warnings else None


def tool_lines(code: int, out: object, err: object, form: re.Pattern[str]) -> list[re.Match[str]] | None:
    """The whole-form reading of a third-party program's output (lead answer to rule E9.9 c): the match of ``form`` on each line, when the program exited 0,
    wrote nothing on standard error and wrote whole lines only (none cut, none empty), each the whole of ``form``; else None. An empty output is no lines."""
    if code != 0 or err != "" or not isinstance(out, str):
        return None
    if out == "":
        return []
    if out[-1:] != "\n":
        return None
    found = [form.fullmatch(line) for line in out[:-1].split("\n")]
    return [item for item in found if item is not None] if all(found) else None


# One line of ``ip -o -4 addr show``: the index, the device and the IPv4 address with its prefix length, then the fields of the address.
IP_LINE = re.compile(r"[0-9]+: +[^ ]+ +inet (?P<address>[0-9]{1,3}(?:\.[0-9]{1,3}){3})/[0-9]{1,2} .*")


def ip_addresses(code: int, out: object, err: object) -> list[str] | None:
    """The IPv4 addresses, each once and sorted, of a whole read of ``ip -o -4 addr show`` (``tool_lines`` with ``IP_LINE``), the loopback ones left out;
    else None."""
    found = tool_lines(code, out, err, IP_LINE)
    return None if found is None else sorted({match["address"] for match in found if not match["address"].startswith("127.")})


def tool_document(code: int, out: object, err: object) -> object | None:
    """The one JSON document that a third-party program printed (``docker inspect --format '{{json ...}}'``), when it exited 0, wrote nothing on standard
    error and its output is that document and one line break, with no key twice; else None."""
    if code != 0 or err != "" or not isinstance(out, str) or out[-1:] != "\n" or "\n" in out[:-1]:
        return None
    try:
        document: object = strict_json(out[:-1])
    except ValueError, RecursionError:
        return None
    return document


def reply_warnings(stdout: object, stderr: object, status: int) -> tuple[str, ...]:
    """The warnings that a whole reply of a process (a pass or a refusal of ``process_reply``) shows, in order; none for any other reply."""
    if not isinstance(stdout, bytes | str) or not isinstance(stderr, bytes | str):
        return ()
    verdict = process_reply(stdout, stderr, status)
    return () if isinstance(verdict, Invalid) else verdict.warnings


def kept_code(value: object) -> str | None:
    """The code of the result table that ``value`` is, as a kept field holds it (the code) or a kept file holds it (the code and one line break), or None."""
    if isinstance(value, str) and value.endswith("\n") and value.count("\n") == 1:
        value = value[:-1]
    return value if isinstance(value, str) and value in results.TABLE else None


def kept_codes(text: object) -> list[str] | None:
    """The codes that a kept list of codes holds, one a line and each ended by its line break, every one a code of the table, or None for any other text."""
    if not isinstance(text, str) or not text.endswith("\n"):
        return None
    codes = text[:-1].split("\n")
    return codes if all(code in results.TABLE for code in codes) else None


def same_record(document: object, expected: Mapping[str, Any]) -> bool:
    """Whether ``document`` is a parsed JSON object with exactly the keys and values of ``expected``, each of the same type."""
    return identical(document, dict(expected))


def same_text(kept: object, expected: str | bytes) -> bool:
    """Whether ``kept`` is exactly ``expected``, of the same kind (text or bytes)."""
    return type(kept) is type(expected) and kept == expected


def kept_record(text: object) -> dict[str, Any] | None:
    """The JSON object that ``text`` is as a whole, or None when it is not one object or names a key twice."""
    if not isinstance(text, str):
        return None
    try:
        document = strict_json(text)
    except ValueError:
        return None
    return document if isinstance(document, dict) else None
