"""Lead rule E6 (Dec 5 2026): every check of a stack runner in scope compares a reply of the project's own command, a file that it kept or an event of its
Dagster op to the complete expected form, through ``tests/fast/whole_reply.py``, and reads operator output only through the table parser (owner, Dec 5
2026: "Error messages use one closed result table"; ``OPERATOR_SOURCES``).

The scan reads each runner of ``RUNNERS`` and follows the replies: the values that a call of ``REPLY_SOURCES`` gives (each the project's own command, its
kept file, the replay service or the Dagster events of the project's op), where the call is read in place or assigned to a name, every value made from one,
and each parameter of a function of the runner that a reply reaches. An entry ``name:word`` is a call of ``name`` whose first argument is ``word``. It
fails for any other comparison of a reply: an ``in`` or ``not in`` test (a substring), an ``==`` or ``!=`` of a reply's text, a prefix or suffix test, a
pattern search or match, a split, a strip, a count, a search for a part or a JSON read of a part. An exit status (``returncode`` or a name that stands for
``code`` or ``exit``) is no reply. Replies of tools that are not the project's (Docker, kubectl, k3s, PostgreSQL, shell tools such as ``ls``, ``grep``,
``cat`` and ``sha256sum``, the HTTP APIs of other services) have no fixed form under lead rule E3 and are out of the scope of this rule. A function of
``READERS`` reads figures from a reply only after it compared the whole reply, so what it returns is no reply.
"""

from __future__ import annotations

import ast
import json
import re
import unittest
from collections.abc import Iterator
from pathlib import Path
from unittest import mock

from tests.fast import secret_inputs
from tests.fast.whole_reply import (
    ended_text,
    events_hold_none,
    events_of,
    holds_none,
    last_line,
    lines_match,
    lines_text,
    no_reply,
    one_line,
    one_text,
    same_event,
    same_life,
    same_reply,
    whole_log,
    whole_model,
    whole_table,
)

ROOT = Path(__file__).resolve().parents[2]
RUNNERS = ("stack_admission", "stack_groups", "stack_joined", "stack_jobs_records", "stack_replay", "ingestion_check")
# The calls whose result holds a reply of the project's own command, a file that the command kept, a reply of the replay service or the events of the
# project's Dagster op, for each runner, with the places of the replies in a result that is a tuple (None: every value of the result).
REPLY_SOURCES: dict[str, dict[str, tuple[int, ...] | None]] = {
    "stack_admission": {"command": (1, 2), "kept_decision": None},
    "stack_groups": {
        "make": (1,),
        "cli": (1,),
        "job": (3,),
        "start_job": (3,),
        "start_group": (1,),
        "in_container": (1,),
        "folder_script": (1,),
        "events": None,
    },
    "stack_joined": {"replay_command": (1, 2), "admission_reply": None, "kept_text": None, "wait_result": (0,)},
    "stack_jobs_records": {"code_location_reply": (1,)},
    "stack_replay": {"command": None, "replay": None, "submit": None, "file": None},
    "ingestion_check": {"command": (1,), "cli": (1,), "check_and_publish": (1,)},
}
# The functions of a runner that return figures read from a reply only after they compared the whole reply (``same_reply``) to the lines that those
# figures give: what they return is no reply. ``test_each_reader_compares_the_whole_reply`` holds each to that.
READERS: dict[str, frozenset[str]] = {"stack_replay": frozenset({"formats_reply"}), "stack_joined": frozenset({"manifest_events"})}
WHOLE_REPLY = frozenset(
    {
        "same_reply",
        "no_reply",
        "one_line",
        "one_text",
        "lines_match",
        "same_event",
        "same_life",
        "holds_none",
        "lines_text",
        "reply_row",
        "reply_warnings",
        "make_refusal",
        "start_report",
        "process_reply",
        "job_product",
        "kept_code",
        "same_record",
        "same_text",
        "kept_record",
        "kept_codes",
    }
)
# Design point 4 (owner, Dec 5 2026: "Error messages use one closed result table"): a runner reads the operator output of the project's command (its error
# stream, the combined output of a command whose product is on its own stream, a file that a failed command kept) only through the table parser. These are
# the calls whose result holds such output, for each runner, with its places in a result that is a tuple (None: every value). A reply's ``stderr`` is
# operator output in every runner. The code location probe of ``stack_jobs_records`` and ``folder_script`` of ``stack_groups`` run a
# script of the runner, no command of the project: their replies are followed only as replies (``REPLY_SOURCES``).
OPERATOR_SOURCES: dict[str, dict[str, tuple[int, ...] | None]] = {
    "stack_admission": {"command": (2,), "kept_decision": None},
    "stack_groups": {"make": (1,), "cli": (1,), "start_group": (1,), "in_container": (1,), "job": (3,), "start_job": (3,), "events": None},
    # The submit command has no product: its whole reply is operator output (owner, Dec 5 2026).
    "stack_joined": {"replay_command": (2,), "replay_command:submit": (1, 2), "kept_text": None, "wait_result": (0,)},
    "stack_jobs_records": {},
    "stack_replay": {"submit": None},
    "ingestion_check": {"command": (1,), "cli": (1,), "check_and_publish": (1, 3)},
}
# The table parser (``tests/fast/whole_reply.py``): each reads a whole result line, a kept code, a kept record or the one event of a result, and no other
# text; ``holds_none`` accepts nothing by itself. ``start_report`` (``tests/fast/inherited_workloads.py``) reads a whole reply through ``process_reply``.
TABLE_PARSERS = frozenset(
    {
        "reply_row",
        "make_refusal",
        "start_report",
        "reply_warnings",
        "process_reply",
        "job_product",
        "kept_code",
        "same_record",
        "kept_record",
        "no_reply",
        "kept_codes",
        "same_event",
        "same_life",
        "holds_none",
    }
)
PART_CALLS = frozenset(
    {
        "startswith",
        "endswith",
        "strip",
        "lstrip",
        "rstrip",
        "split",
        "rsplit",
        "splitlines",
        "partition",
        "rpartition",
        "find",
        "rfind",
        "index",
        "rindex",
        "count",
        "removeprefix",
        "removesuffix",
        "search",
        "match",
        "fullmatch",
        "findall",
        "finditer",
        "sub",
        "loads",
        "get",
    }
)
COMPARES = (ast.In, ast.NotIn, ast.Eq, ast.NotEq)


def runner_path(name: str) -> Path:
    return ROOT / "tests" / "e2e" / f"{name}.py"


def terminal(node: ast.AST) -> str:
    return node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else ""


STATUS_NAME = re.compile(r"(?:.*_)?(?:code|exit)(?:_.*)?")


def is_status(node: ast.AST) -> bool:
    """An exit status, which is no reply: ``returncode`` of a finished process, or a name whose word ``code`` or ``exit`` stands alone (``code``,
    ``code_up``, ``exit_code``, ``check_exit``)."""
    return (isinstance(node, ast.Attribute) and node.attr == "returncode") or (isinstance(node, ast.Name) and STATUS_NAME.fullmatch(node.id) is not None)


def reply_names(node: ast.AST, tainted: set[str], readers: frozenset[str] = frozenset()) -> set[str]:
    """The followed names that ``node`` reads, outside an exit status and outside a call of the whole-reply helpers or of the runner's ``readers``."""
    if is_status(node):
        return set()
    if isinstance(node, ast.Call) and terminal(node.func) in WHOLE_REPLY | readers:
        return set()
    if isinstance(node, ast.ListComp | ast.SetComp | ast.GeneratorExp):
        # What a comprehension gives is its element: the iterated reply reaches it only through the names that the comprehension binds (``follow``).
        return reply_names(node.elt, tainted, readers) | {name for part in node.generators for test in part.ifs for name in reply_names(test, tainted, readers)}
    if isinstance(node, ast.Name):
        # A name that is bound here (a target of a comprehension) is read nowhere, and ``_`` is a value that the runner drops.
        return {node.id} & tainted if isinstance(node.ctx, ast.Load) and node.id != "_" else set()
    return {name for child in ast.iter_child_nodes(node) for name in reply_names(child, tainted, readers)}


def functions(tree: ast.Module) -> dict[str, ast.FunctionDef]:
    return {node.name: node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}


def bound_names(target: ast.AST) -> Iterator[str]:
    for node in ast.walk(target):
        if isinstance(node, ast.Name) and STATUS_NAME.fullmatch(node.id) is None and node.id != "_":
            yield node.id


def source_key(call: ast.Call, sources: dict[str, tuple[int, ...] | None]) -> str | None:
    """The entry of ``sources`` that the call is: ``name:word`` when its first argument is that word and the entry is there, else ``name``, else None."""
    name = terminal(call.func)
    first = call.args[0] if call.args else None
    if isinstance(first, ast.Constant) and isinstance(first.value, str) and f"{name}:{first.value}" in sources:
        return f"{name}:{first.value}"
    return name if name in sources else None


def read_in_place(node: ast.AST, sources: dict[str, tuple[int, ...] | None], readers: frozenset[str] = frozenset()) -> bool:
    """Whether ``node`` reads a reply where a source is called, with no name between: the call's result, or a place of the replies taken by its number,
    outside an exit status and outside a call of the whole-reply helpers or of the runner's ``readers``."""
    if is_status(node) or (isinstance(node, ast.Call) and terminal(node.func) in WHOLE_REPLY | readers):
        return False
    if isinstance(node, ast.Subscript) and isinstance(node.value, ast.Call) and (key := source_key(node.value, sources)) is not None:
        places, index = sources[key], node.slice.value if isinstance(node.slice, ast.Constant) else None
        return places is None or not isinstance(index, int) or index in places
    if isinstance(node, ast.Call) and source_key(node, sources) is not None:
        return True
    return any(read_in_place(child, sources, readers) for child in ast.iter_child_nodes(node))


def source_targets(value: ast.AST, target: ast.AST, sources: dict[str, tuple[int, ...] | None]) -> list[ast.AST]:
    """The parts of ``target`` that a call of a reply source in ``value`` binds: the places of the replies when the target is a tuple, else the target."""
    calls = [(call, key) for call in ast.walk(value) if isinstance(call, ast.Call) and (key := source_key(call, sources)) is not None]
    if not calls:
        return []
    places = sources[calls[0][1]]
    if places is not None and isinstance(target, ast.Tuple) and value is calls[0][0]:
        return [item for index, item in enumerate(target.elts) if index in places]
    return [target]


def follow(tree: ast.Module, sources: dict[str, tuple[int, ...] | None], readers: frozenset[str] = frozenset()) -> dict[str, set[str]]:
    """The followed names of each function: bound from a reply source or from a followed value, and the parameters that a followed value reaches."""
    defined = functions(tree)
    tainted: dict[str, set[str]] = {name: set() for name in defined}
    changed = True
    while changed:
        changed = False
        for name, function in defined.items():
            mine = tainted[name]
            for node in ast.walk(function):
                value, targets = None, []
                if isinstance(node, ast.Assign):
                    value, targets = node.value, node.targets
                elif (isinstance(node, ast.AnnAssign | ast.AugAssign) and node.value is not None) or isinstance(node, ast.NamedExpr):
                    value, targets = node.value, [node.target]
                elif isinstance(node, ast.For | ast.comprehension):
                    value, targets = node.iter, [node.target]
                elif isinstance(node, ast.withitem) and node.optional_vars is not None:
                    value, targets = node.context_expr, [node.optional_vars]
                if value is not None:
                    for target in targets:
                        reached = [target] if reply_names(value, mine, readers) else source_targets(value, target, sources)
                        for bound in (name for part in reached for name in bound_names(part)):
                            if bound not in mine:
                                mine.add(bound)
                                changed = True
                if isinstance(node, ast.Call) and terminal(node.func) in defined and terminal(node.func) not in WHOLE_REPLY | readers:
                    callee = defined[terminal(node.func)]
                    parameters = [argument.arg for argument in (*callee.args.posonlyargs, *callee.args.args) if argument.arg not in ("self", "cls")]
                    for index, argument in enumerate(node.args):
                        reaches = reply_names(argument, mine, readers) or read_in_place(argument, sources, readers)
                        if index < len(parameters) and reaches and parameters[index] not in tainted[callee.name]:
                            tainted[callee.name].add(parameters[index])
                            changed = True
                    for keyword in node.keywords:
                        reaches = reply_names(keyword.value, mine, readers) or read_in_place(keyword.value, sources, readers)
                        if keyword.arg in parameters and reaches and keyword.arg not in tainted[callee.name]:
                            tainted[callee.name].add(keyword.arg)
                            changed = True
    return tainted


def part_comparisons(source: str, sources: dict[str, tuple[int, ...] | None], readers: frozenset[str] = frozenset()) -> list[tuple[int, str]]:
    """The line and the kind of each comparison of a followed reply that is not a call of the whole-reply helpers. A function of ``readers`` is scanned as a
    reply's reader: each of its parameters is a reply."""
    tree = ast.parse(source)
    tainted = follow(tree, sources, readers)
    found: set[tuple[int, str]] = set()
    for name, function in functions(tree).items():
        mine = tainted[name]

        def read(operand: ast.AST, mine: set[str] = mine) -> bool:
            return bool(reply_names(operand, mine, readers)) or read_in_place(operand, sources, readers)

        for node in ast.walk(function):
            compared = isinstance(node, ast.Compare) and any(isinstance(op, COMPARES) for op in node.ops)
            if compared and isinstance(node, ast.Compare) and any(read(operand) for operand in (node.left, *node.comparators)):
                found.add((node.lineno, "compare"))
            if isinstance(node, ast.Call) and terminal(node.func) in PART_CALLS:
                operands = [node.func.value] if isinstance(node.func, ast.Attribute) else []
                if any(read(operand) for operand in (*operands, *node.args)):
                    found.add((node.lineno, terminal(node.func)))
    return sorted(found)


def operator_comparisons(
    source: str, replies: dict[str, tuple[int, ...] | None], operator: dict[str, tuple[int, ...] | None], readers: frozenset[str] = frozenset()
) -> list[tuple[int, str]]:
    """The line and the helper of each whole-reply helper that is not the table parser and that reads operator output: a value of ``operator``'s calls, or
    the ``stderr`` of a reply of ``replies``' calls, read where it is called or through a name."""
    tree = ast.parse(source)
    followed, outputs = follow(tree, replies, readers), follow(tree, operator, readers)
    found: set[tuple[int, str]] = set()
    for name, function in functions(tree).items():
        for node in ast.walk(function):
            if not (isinstance(node, ast.Call) and terminal(node.func) in WHOLE_REPLY - TABLE_PARSERS and node.args):
                continue
            argument = node.args[0]
            error_stream = any(
                isinstance(part, ast.Attribute)
                and part.attr == "stderr"
                and ((isinstance(part.value, ast.Name) and part.value.id in followed[name]) or read_in_place(part.value, replies, readers))
                for part in ast.walk(argument)
            )
            if error_stream or reply_names(argument, outputs[name], readers) or read_in_place(argument, operator, readers):
                found.add((node.lineno, terminal(node.func)))
    return sorted(found)


class WholeReplyHelpers(unittest.TestCase):
    LINE = "groups: waits: the group waits for memory; its admission decision is in runs/local as admission_wait.txt"

    def test_a_reply_is_only_its_exact_lines(self) -> None:
        reply = f"{self.LINE}\n"
        self.assertTrue(same_reply(reply, [self.LINE]))
        for label, other in (
            ("an extra line after", f"{reply}  a diagnostic\n"),
            ("an extra line before", f"a diagnostic\n{reply}"),
            ("a re-indented line", f"  {reply}"),
            ("the same line twice", reply * 2),
            ("no line break", self.LINE),
            ("a longer line", f"{self.LINE} and more\n"),
            ("a carriage return", f"{self.LINE}\r\n"),
            ("no reply", ""),
        ):
            with self.subTest(label):
                self.assertFalse(same_reply(other, [self.LINE]))
        self.assertTrue(no_reply(""))
        self.assertFalse(no_reply("\n"))
        self.assertFalse(same_reply(reply, self.LINE))
        self.assertFalse(same_reply(f"{reply}", [f"{self.LINE}\n"]))
        self.assertEqual(reply, lines_text([self.LINE]))

    def test_one_line_reads_figures_only_from_one_whole_line(self) -> None:
        pattern = re.compile(r"admission: group g admitted: available (\d+) MiB")
        self.assertEqual("7", getattr(one_line("admission: group g admitted: available 7 MiB\n", pattern), "group", lambda _: None)(1))
        for other in (
            "admission: group g admitted: available 7 MiB",
            " admission: group g admitted: available 7 MiB\n",
            "admission: group g admitted: available 7 MiB\nmore\n",
            "earlier\nadmission: group g admitted: available 7 MiB\n",
        ):
            with self.subTest(other=other):
                self.assertIsNone(one_line(other, pattern))

    def test_one_text_reads_figures_only_from_a_whole_text_with_no_line_break(self) -> None:
        pattern = re.compile(r"(\d+):(\d+)\s*")
        self.assertEqual("7", getattr(one_text("64:7", pattern), "group", lambda _: None)(2))
        for other in ("64:7\n", "\n64:7", "64:7\r", "64:7\u2028", "64:7\x85", "64:7 and more", "", b"64:7", None):
            with self.subTest(other=other):
                self.assertIsNone(one_text(other, pattern))

    def test_lines_match_reads_figures_only_from_whole_lines_in_order(self) -> None:
        patterns = [re.compile(r"first (\d+)"), re.compile(r"second (\d+)")]
        found = lines_match("first 1\nsecond 2\n", patterns)
        self.assertEqual(["1", "2"], [match[1] for match in found or []])
        for other in ("first 1\nsecond 2", "first 1\n", "first 1\nsecond 2\nthird\n", "second 2\nfirst 1\n", " first 1\nsecond 2\n", ""):
            with self.subTest(other=other):
                self.assertIsNone(lines_match(other, patterns))
        self.assertIsNone(lines_match("", []))

    def test_last_line_reads_the_closing_line_of_a_whole_reply_only(self) -> None:
        pattern = re.compile(r"run [a-z0-9]+: done")
        self.assertIsNotNone(last_line("first: x\nrun a1: done\n", pattern))
        self.assertIsNotNone(last_line("run a1: done\n", pattern))
        for other in (
            "",
            "run a1: done",
            "run a1: done\nmore\n",
            "first\nrun a1: done",
            " run a1: done\n",
            "run a1: done \n",
            "run A1: done\n",
            b"run a1: done\n",
        ):
            with self.subTest(other=other):
                self.assertIsNone(last_line(other, pattern))

    def test_an_event_is_only_its_exact_type_and_message(self) -> None:
        def answer(*events: object) -> str:
            return json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": list(events)}}})

        event = {"__typename": "LogMessageEvent", "runId": "run", "message": self.LINE}
        self.assertTrue(same_event(answer({"__typename": "ExecutionStepStartEvent", "runId": "run", "message": "start"}, event), event))
        for label, other in (
            ("a message with a word before", {**event, "message": f"earlier: {self.LINE}"}),
            ("a re-indented message", {**event, "message": f"  {self.LINE}"}),
            ("another type", {**event, "__typename": "EngineEvent", "error": None}),
            ("another type with no error field", {**event, "__typename": "ExecutionStepStartEvent"}),
            ("an extra key", {**event, "error": None}),
            ("another run", {**event, "runId": "another"}),
            ("no run", {key: value for key, value in event.items() if key != "runId"}),
        ):
            with self.subTest(label):
                self.assertFalse(same_event(answer(other), event))
        self.assertFalse(same_event("not JSON", event))
        self.assertFalse(same_event(answer("text"), event))
        self.assertFalse(same_event(answer({"__typename": "LogMessageEvent", "runId": "run"}, event), event))

    def test_the_life_of_a_run_is_the_exact_types_of_all_its_events_in_their_order(self) -> None:
        def answer(*kinds: str, run: str = "run", more: bool = False) -> str:
            nullable = ("EngineEvent", "RunCanceledEvent")
            events = [{"__typename": kind, "runId": run, "message": "", **({"error": None} if kind in nullable else {})} for kind in kinds]
            return json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": more, "events": events}}})

        life = ("RunEnqueuedEvent", "RunCancelingEvent", "RunCanceledEvent")
        self.assertTrue(same_life(answer(*life), "run", life))
        for label, other in (
            ("a run that Dagster began to launch", answer(life[0], "RunStartingEvent", *life[1:])),
            ("an event after the end", answer(*life, "EngineEvent")),
            ("an event is missing", answer(*life[:2])),
            ("another order", answer(life[1], life[0], life[2])),
            ("another run", answer(*life, run="another")),
            ("more events follow", answer(*life, more=True)),
            ("no event", answer()),
            ("no answer", ""),
        ):
            with self.subTest(label):
                self.assertFalse(same_life(other, "run", life))
        self.assertFalse(same_life(answer(), "run", ()), "an answer without an event proves nothing")

    def test_a_failure_event_without_its_error_member_is_no_answer_whatever_its_message_and_every_other_event_still_passes(self) -> None:
        def answer(*events: object) -> str:
            return json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": list(events)}}})

        error: dict[str, object] = {"message": "synthetic", "stack": [], "causes": None}
        for kind in ("ExecutionStepFailureEvent", "RunFailureEvent"):
            with self.subTest(kind):
                self.assertIsNone(events_of(answer({"__typename": kind, "runId": "run", "message": "synthetic failure"})))
                self.assertIsNone(events_of(answer({"__typename": kind, "runId": "run", "message": self.LINE})))
                self.assertIsNotNone(events_of(answer({"__typename": kind, "runId": "run", "message": "synthetic failure", "error": error})))
        self.assertIsNotNone(events_of(answer({"__typename": "ExecutionStepStartEvent", "runId": "run", "message": "start"})))
        self.assertIsNotNone(events_of(answer({"__typename": "LogMessageEvent", "runId": "run", "message": self.LINE})))

    def test_a_null_error_is_whole_only_for_the_types_that_dagster_answers_with_one(self) -> None:
        """dagster_graphql 1.13.31, ``from_dagster_event_record``: an engine event, a cancellation and a run failure are given no error when they have none.
        A step failure's error is set by each of its makers, and a retry, a hook's error and a failed resource cannot be made without theirs."""

        def answer(*events: object) -> str:
            return json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": list(events)}}})

        error: dict[str, object] = {"message": "synthetic", "stack": [], "causes": []}
        line = {"__typename": "LogMessageEvent", "runId": "run", "message": self.LINE}
        nullable = ("EngineEvent", "RunCanceledEvent", "RunFailureEvent")
        for kind in (*nullable, "ExecutionStepFailureEvent", "ExecutionStepUpForRetryEvent", "HookErroredEvent", "ResourceInitFailureEvent"):
            with self.subTest(kind):
                event = {"__typename": kind, "runId": "run", "message": "synthetic"}
                self.assertEqual(kind in nullable, same_event(answer({**event, "error": None}, line), line))
                self.assertTrue(same_event(answer({**event, "error": error}, line), line))
                self.assertIsNone(events_of(answer(event, line)), "the query asks the error of each error event, so one without the member is cut")
                self.assertIsNone(events_of(answer({**event, "error": {"message": "synthetic"}}, line)))

    def test_events_hold_none_of_something_only_in_a_whole_answer(self) -> None:
        whole = json.dumps(
            {
                "data": {
                    "logsForRun": {
                        "__typename": "EventConnection",
                        "hasMore": False,
                        "events": [{"__typename": "LogMessageEvent", "runId": "run", "message": self.LINE}],
                    }
                }
            }
        )
        self.assertTrue(events_hold_none(whole, ["secret"]))
        self.assertFalse(events_hold_none(whole, ["secret", self.LINE]))
        for label, other in (("an empty text", ""), ("a cut answer", whole[:-1]), ("another text", "not JSON"), ("no text", None)):
            with self.subTest(label):
                self.assertFalse(events_hold_none(other, ["secret"]))

    def test_events_hold_none_reads_the_decoded_texts(self) -> None:
        # The same texts, written with an escape of JSON: a dash and a slash as code points, a quote with a backslash.
        for value, written in (("probe-secret", "probe\\u002dsecret"), ("a/b", "a\\/b"), ('say "x"', 'say \\"x\\"')):
            with self.subTest(value=value):
                event = f'{{"__typename": "LogMessageEvent", "runId": "run", "message": "before {written} after"}}'
                whole = f'{{"data": {{"logsForRun": {{"__typename": "EventConnection", "hasMore": false, "events": [{event}]}}}}}}'
                self.assertFalse(events_hold_none(whole, [value]))
                self.assertFalse(holds_none(json.loads(whole), [value]))
                self.assertTrue(events_hold_none(whole, ["another"]))

    def test_holds_none_is_a_guard_that_needs_every_value(self) -> None:
        self.assertTrue(holds_none("fixed text\n", ["secret"]))
        self.assertFalse(holds_none("a secret here\n", ["secret"]))
        self.assertFalse(holds_none("fixed text\n", [""]))

    def test_holds_none_reads_what_the_json_strings_of_a_text_mean(self) -> None:
        """The same value as a tool writes it in JSON: a raw search of the text finds none of these (review 2 of the local Docker change, F4)."""
        for value, written in (("a&b-secret", "a\\u0026b-secret"), ('say "x"', 'say \\"x\\"'), ("a\\b-secret", "a\\\\b-secret"), ("a/b", "a\\/b")):
            document = f'[{{"Config": {{"Env": ["KEY={written}"]}}}}]\n'
            with self.subTest(value=value):
                self.assertNotIn(value, document)
                self.assertFalse(holds_none(document, [value]))
                self.assertFalse(holds_none(f"2026-01-01 a log line {document}", [value]))
                self.assertFalse(holds_none(["fixed text\n", document], [value]), "each text of a list is read the same way")
                self.assertFalse(holds_none(json.dumps({"log": document}), [value]), "a JSON text held in a string of another one")
                self.assertTrue(holds_none([document, "fixed text\n"], ["another-secret"]))

    def test_a_search_that_cannot_finish_is_no_proof(self) -> None:
        text = json.dumps("a line\n")
        with mock.patch.multiple(secret_inputs, DECODED_FLOOR=0, DECODED_PER_CHARACTER=0):
            self.assertFalse(holds_none(text, ["secret"]))

    def test_a_read_with_a_fixed_last_line_gives_its_text_only_when_it_ended(self) -> None:
        for text in ("", "one line\n", "a line with no break"):
            with self.subTest(text=text):
                self.assertEqual(text, ended_text(0, f"{text}\nthe end\n", "the end"))
        for label, code, out in (
            ("cut inside a line", 0, "pgp"),
            ("cut inside the last line", 0, "one line\n\nthe en"),
            ("no last line", 0, "one line\n"),
            ("nothing", 0, ""),
            ("text after the last line", 0, "one\n\nthe end\nmore\n"),
            ("a failed read", 1, "one\n\nthe end\n"),
            ("no text", 0, None),
        ):
            with self.subTest(label):
                self.assertIsNone(ended_text(code, out, "the end"))

    def test_a_log_is_read_whole_only_with_exit_0_and_text_whose_last_line_is_ended(self) -> None:
        self.assertTrue(whole_log(0, "a line\nthe last line\n"))
        for label, code, text in (
            ("a failed read", 1, "a line\n"),
            ("an empty log", 0, ""),
            ("blank lines alone", 0, "\n \n"),
            ("a cut last line", 0, "a line\nthe la"),
            ("no text", 0, None),
        ):
            with self.subTest(label):
                self.assertFalse(whole_log(code, text))

    def test_a_table_is_read_whole_only_with_a_whole_row_for_each_expected_name(self) -> None:
        table = "NAME SERVICE\none-1 one\ntwo-1 two\n"
        self.assertTrue(whole_table(0, table, ("one", "two")))
        for label, code, text, names in (
            ("a failed read", 1, table, ("one",)),
            ("nothing", 0, "", ("one",)),
            ("the header alone", 0, "NAME SERVICE\n", ("SERVICE",)),
            ("cut inside a row", 0, table[:-2], ("one",)),
            ("cut before a row", 0, "NAME SERVICE\none-1 one\n", ("one", "two")),
            ("a name inside another word", 0, table, ("tw",)),
            ("one row that holds two names", 0, "NAME SERVICE\none two\n", ("one", "two")),
            ("a name only beside another", 0, "NAME SERVICE\none-1 one\none two\n", ("one", "two")),
            ("no expected name", 0, table, ()),
        ):
            with self.subTest(label):
                self.assertFalse(whole_table(code, text, names))

    def test_a_compose_model_is_read_whole_only_as_one_document_with_each_expected_service(self) -> None:
        model = '{"services": {"one": {"image": "x"}, "two": {"image": "y"}}}\n'
        self.assertTrue(whole_model(0, model, ("one",)))
        self.assertTrue(whole_model(0, model, ("one", "two")))
        for label, code, text, services in (
            ("a failed read", 1, model, ("one",)),
            ("nothing", 0, "", ("one",)),
            ("a cut document", 0, model[:-4], ("one",)),
            ("no service", 0, '{"services": {}}\n', ("one",)),
            ("no expected service", 0, model, ()),
            ("a named service that is null", 0, '{"services": {"one": null}}\n', ("one",)),
            ("a named service that is empty", 0, '{"services": {"one": {}}}\n', ("one",)),
            ("a named service that is no object", 0, '{"services": {"one": "x"}}\n', ("one",)),
            ("another service that is null", 0, '{"services": {"one": {"image": "x"}, "two": null}}\n', ("one",)),
            ("a missing service", 0, model, ("three",)),
            ("a key given twice", 0, '{"services": {"one": {"image": "x"}}, "services": {"one": {"image": "x"}}}\n', ("one",)),
        ):
            with self.subTest(label):
                self.assertFalse(whole_model(code, text, services))


class RunnerScan(unittest.TestCase):
    def test_the_scan_finds_each_kind_of_partial_comparison_and_follows_a_reply_into_a_function(self) -> None:
        source = """
def case(run):
    code, out, err = run.command("g")
    a = "waits" in out
    b = out.startswith("admission")
    c = out.strip() == "x"
    d = re.search("x", err)
    e = same_reply(out, ["x"]) and code == 0
    lines = out.splitlines()
    f = lines[0] == "x"
    check(err)

def check(text):
    return text.endswith("x")
"""
        found = part_comparisons(source, {"command": (1, 2)})
        self.assertEqual(
            [(4, "compare"), (5, "startswith"), (6, "compare"), (6, "strip"), (7, "search"), (9, "splitlines"), (10, "compare"), (14, "endswith")], found
        )

    def test_the_scan_takes_no_exit_status_and_no_dropped_value_for_a_reply(self) -> None:
        source = """
def case(run):
    code_up, out = run.command("g")
    exit_code, _ = run.command("g")
    check_exit, _ = run.command("g")
    a = code_up == 0 and exit_code != 2 and check_exit == 0
    kept = {name for name, _ in PAIRS if name == "x"}
    b = out == "x"
"""
        self.assertEqual([(8, "compare")], part_comparisons(source, {"command": None}))

    def test_every_runner_in_scope_compares_a_reply_only_whole(self) -> None:
        for name in RUNNERS:
            with self.subTest(runner=name):
                path = runner_path(name)
                if not path.is_file():
                    self.skipTest(f"tests/e2e/{name}.py is not in this checkout")
                self.assertEqual([], part_comparisons(path.read_text(), REPLY_SOURCES[name], READERS.get(name, frozenset())))

    def test_the_operator_scan_finds_a_whole_reply_of_operator_output_and_passes_the_table_parser_and_the_product(self) -> None:
        source = """
def case(run):
    code, out, err = run.command("g")
    a = same_reply(err, ["refused"])
    b = reply_row(out, err, code) == "x"
    c = same_reply(out, ["product"])
    done = run.command("h")
    d = same_text(done.stderr, "x\\n")
    e = no_reply(done.stderr)
    kept = run.kept("f")
    f = same_text(kept, "x\\n")
    g = kept_code(kept) == "x"
"""
        found = operator_comparisons(source, {"command": None, "kept": None}, {"command": (2,), "kept": None})
        self.assertEqual([(4, "same_reply"), (8, "same_text"), (11, "same_text")], found)

    def test_every_runner_in_scope_reads_operator_output_only_through_the_table_parser(self) -> None:
        self.assertEqual(set(RUNNERS), set(OPERATOR_SOURCES))
        for name in RUNNERS:
            with self.subTest(runner=name):
                path = runner_path(name)
                if not path.is_file():
                    self.skipTest(f"tests/e2e/{name}.py is not in this checkout")
                self.assertEqual([], operator_comparisons(path.read_text(), REPLY_SOURCES[name], OPERATOR_SOURCES[name], READERS.get(name, frozenset())))

    def test_each_reader_compares_the_whole_reply_before_it_returns_a_figure(self) -> None:
        """A reader returns None, or what it read only where the whole reply was compared: each ``return`` of a value other than None is a conditional
        expression whose test calls ``same_reply``."""
        for name, readers in READERS.items():
            path = runner_path(name)
            if not path.is_file():
                continue
            defined = functions(ast.parse(path.read_text()))
            for reader in readers:
                with self.subTest(runner=name, reader=reader):
                    self.assertIn(reader, defined)
                    returns = [node.value for node in ast.walk(defined[reader]) if isinstance(node, ast.Return) and node.value is not None]
                    values = [value for value in returns if not (isinstance(value, ast.Constant) and value.value is None)]
                    self.assertTrue(values)
                    for value in values:
                        test = value.test if isinstance(value, ast.IfExp) else None
                        self.assertIsNotNone(test, "a reader returns its figures only from a conditional expression")
                        self.assertIn("same_reply", {terminal(call.func) for call in ast.walk(test or ast.Constant(None)) if isinstance(call, ast.Call)})
                        self.assertIsInstance(getattr(value, "orelse", None), ast.Constant)

    def test_each_runner_in_scope_uses_the_helpers(self) -> None:
        for name in RUNNERS:
            path = runner_path(name)
            if path.is_file():
                with self.subTest(runner=name):
                    called = {terminal(node.func) for node in ast.walk(ast.parse(path.read_text())) if isinstance(node, ast.Call)}
                    self.assertTrue(called & {"same_reply", "no_reply", "one_line", "lines_match", "same_event"})


if __name__ == "__main__":
    unittest.main()
