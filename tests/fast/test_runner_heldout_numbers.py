"""No record, attached source or command line of the Silver signal runners holds a held-out number, and no attached source holds the data from which the size
of the synthetic held-out case follows.

A runner's source is attached to every record that it writes, so a number in it is evidence too. The held-out numbers are read when the test runs, from the
candidate list's test slots and from ``tests/fixtures/boundary/held_out_event_case.json``: none is written here. The synthetic held-out case gets the planted
waveform of ``tests/fixtures/boundary/hypotension_plant_waveform.json``, so the number of its seconds is that case's size. The runners are Git-ignored, so each
case that needs them skips when they are not on this machine. ``main`` runs through the offline drives of each runner's own tests, with Docker stood in.

Failure modes covered here:

- A synthetic held-out case's number, and then its size, stood in the record and in the attached copy of the script.
- A runner named the held-out case of the candidate list in a comment, a docstring or a check, so the attached copy of the script held it.
- A text put a number, written in digits or as a word, beside a held-out or test-set word: in the source, in a case of the record or in a command.
- The attached source held the planted waveform that the synthetic held-out case gets, so that case's size followed from it.
- The scan of the planted waveform read the runner's own code only, so a program that the runner holds in a string, which the attached copy holds too, could
  hold it.
- The scan read such a program only from a string of more than one line, so the one-line program of a ``python -c`` argument or of a shell line, in the
  source or in a command, could hold it.
- The scan read only the positional arguments of a call, so a plant that a one-line ``python -c`` program gave as keyword arguments passed.
- The scan read a string only as a program, so a sample list that a log string or a command argument wrote out as text passed, also when the string was built
  by a format, a ``+`` or a ``join``.
- The scan read an f-string's literal as ``str`` shows it, ignoring its format spec, and took an empty string of a ``+`` or a ``join`` for an unknown part, so
  ``{7.499:.1f}`` for a sample or a ``+ "" +`` inside a list hid the plant.
- The scan took an unknown part of a string (a name or a call) and a literal ``?`` for the same text, so a sample formatted with the literal spec
  ``:?{'>'}.1f`` (a ``?`` fill) hid the plant, in the source and in a ``python -c`` program. An unknown part is its own kind of fragment now, and a literal
  number that a spec with an unknown part formats is refused, as its text is not known.
"""

from __future__ import annotations

import ast
import io
import json
import re
import shlex
import textwrap
import tokenize
import unittest
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.sample.candidates import CANDIDATES_FILE, Candidate, read_candidates
from tests.e2e.run_record import ROOT
from tests.fast import run_minimal, test_cases_gold_launches, test_runner_signal_profile_minimal, test_silver_host_minimal
from tests.fast.runner_import import import_runner

E2E = ROOT / "tests" / "e2e"
RUNNERS = ("signal_profile", "silver_hypotension", "silver_signals", "silver_cases", "gold_dimensions", "gold_dimensions_checks")
PRESENT = all((E2E / f"{name}.py").is_file() for name in RUNNERS)
SKIPPED = "the runners are Git-ignored and not in this checkout"
STAND_IN_FILE = ROOT / "tests" / "fixtures" / "boundary" / "held_out_event_case.json"
WAVEFORM_FILE = ROOT / "tests" / "fixtures" / "boundary" / "hypotension_plant_waveform.json"
WORD = re.compile(r"held[-_ ]?out|test[-_ ]?sets?\b|test[-_ ](?:patients?|cases?|rows?)\b", re.IGNORECASE)
NUMBER = re.compile(r"\d|\b(?:zero|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|twenty|hundred|thousand)\b", re.IGNORECASE)
WHOLE_NUMBER = re.compile(r"(?<![0-9A-Za-z])\d+(?:_\d+)*(?![0-9A-Za-z])")
SENTENCE_END = re.compile(r"(?<=[.;])\s+")


def held_out_numbers() -> set[int]:
    """The case and patient numbers of the candidate list's test slots, and the synthetic held-out case."""
    held = [item for item in read_candidates(CANDIDATES_FILE) if item.slot.endswith("_test")]
    synthetic = int(json.loads(STAND_IN_FILE.read_text())["case"])
    return {number for item in held for number in (item.case, item.patient)} | {synthetic}


def word_of(text: str) -> str:
    """The held-out or test-set word of ``text``, or the empty text."""
    found = WORD.search(text)
    return found.group(0) if found else ""


def beside(text: str) -> bool:
    return bool(WORD.search(text) and NUMBER.search(text))


def holds(text: str, numbers: set[int]) -> bool:
    return any(int(found.replace("_", "")) in numbers for found in WHOLE_NUMBER.findall(text))


def plant() -> dict[str, Any]:
    found: dict[str, Any] = json.loads(WAVEFORM_FILE.read_text())
    return found


def second_key(second: Any) -> str:
    return json.dumps(list(second))


def planted_seconds(fixture: dict[str, Any]) -> set[str]:
    """Each planted second as the runner would hold it: the second, its samples and its offset."""
    return {second_key((s, fixture["samples"][run["samples"]], 0)) for run in fixture["runs"] for s in range(run["first"], run["last"] + 1)}


def written(node: ast.AST) -> object:
    try:
        return ast.literal_eval(node)
    except ValueError, TypeError:
        return None


BRACKETED = re.compile(r"[\[(][^\[\](){}]*[\])]")
NULL_WORD = re.compile(r"\bnull\b")


class Unknown:
    """A part of a string that a name or a call gives, so that its text is not known. It is not text and equals none, a literal ``?`` included."""


UNKNOWN = Unknown()
Fragment = str | Unknown


def static_text(node: ast.AST) -> str | None:
    """The text that a string expression writes, with ``?`` for each part that a name or a call gives, or None when it is no string expression: a constant, an
    f-string (a literal that it formats is written as its conversion and format spec give it), a sum of strings and ``"sep".join`` of a list or tuple of
    strings. An empty string is a fragment like any other: it adds nothing and hides nothing."""
    found = fragments(node)
    return None if found is None else "".join("?" if isinstance(each, Unknown) else each for each in found)


def fragments(node: ast.AST) -> list[Fragment] | None:
    """The fragments that a string expression writes, each a text or ``UNKNOWN`` (a part that a name or a call gives), or None when it is no string
    expression. A literal ``?`` is a text."""
    if isinstance(node, ast.Constant):
        return [node.value] if isinstance(node.value, str) else None
    if isinstance(node, ast.JoinedStr):
        return [each for part in node.values for each in ([formatted(part)] if isinstance(part, ast.FormattedValue) else known(fragments(part)))]
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = fragments(node.left), fragments(node.right)
        return None if left is None and right is None else [*known(left), *known(right)]
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "join" and len(node.args) == 1:
        separator, items = fragments(node.func.value), node.args[0]
        if separator is not None and isinstance(items, (ast.List, ast.Tuple)):
            return [each for place, item in enumerate(items.elts) for each in [*(separator if place else []), *known(fragments(item))]]
    return None


def known(found: list[Fragment] | None) -> list[Fragment]:
    """``found``, or one unknown fragment where no text is known. An empty text is known."""
    return [UNKNOWN] if found is None else found


CONVERSIONS: dict[int, Callable[[object], str]] = {ord("s"): str, ord("r"): repr, ord("a"): ascii}


def spec_of(node: ast.expr | None) -> str | None:
    """The format spec that an f-string part writes, or None when a name or a call gives any of it. No spec is the empty one. A literal ``?`` is part of the
    spec."""
    if node is None:
        return ""
    if not isinstance(node, ast.JoinedStr):
        return None
    parts = [each for part in node.values for each in ([formatted(part)] if isinstance(part, ast.FormattedValue) else known(fragments(part)))]
    return None if any(isinstance(part, Unknown) for part in parts) else "".join(part for part in parts if isinstance(part, str))


def formatted(part: ast.FormattedValue) -> Fragment:
    """The text of one ``{}`` of an f-string: a literal as its conversion and its format spec show it, else an unknown fragment."""
    try:
        value = ast.literal_eval(part.value)
        converted = CONVERSIONS[part.conversion](value) if part.conversion in CONVERSIONS else value
        spec = spec_of(part.format_spec)
        return UNKNOWN if spec is None else format(converted, spec)
    except ValueError, TypeError, SyntaxError, MemoryError, RecursionError:
        return UNKNOWN


def unknown_spec_of_a_number(part: ast.FormattedValue) -> bool:
    """Whether ``part`` is a literal number that a format spec with an unknown part formats: how the number is written is not known, so it is refused."""
    return isinstance(part.format_spec, ast.JoinedStr) and type(written(part.value)) in (int, float) and spec_of(part.format_spec) is None


def listed_in(text: str, fixture: dict[str, Any]) -> list[str]:
    """Each bracketed list of numbers in ``text`` that writes a sample pattern of the plant, or holds the first and last second of one of its runs. JSON's
    ``null`` counts as ``None``. The answer names the kind only."""
    patterns = [list(samples) for samples in fixture["samples"].values()]
    ends = [{run["first"], run["last"]} for run in fixture["runs"] if run["first"] != run["last"]]
    found = []
    for group in BRACKETED.findall(text):
        try:
            value = ast.literal_eval(NULL_WORD.sub("None", group))
        except ValueError, SyntaxError, MemoryError, RecursionError:
            continue
        if not isinstance(value, (list, tuple)):
            continue
        if list(value) in patterns:
            found.append("a sample pattern of the plant written as text")
        numbers = {part for part in value if type(part) is int}
        found += ["a run of the plant written as text" for run in ends if run <= numbers]
    return found


def sources_in(text: str) -> Iterator[str]:
    """Each source that a string literal or a command argument can hold: the text as a program, or as a piece of one that is indented or begins at an
    ``elif``, and what each word of the command line that it spells can hold, as the program after the ``-c`` of a shell line."""
    for source in (text, textwrap.dedent(text), "if _:\n    pass\n" + textwrap.dedent(text)):
        try:
            ast.parse(source)
        except SyntaxError, ValueError:
            continue
        yield source
        break
    try:
        words = shlex.split(text)
    except ValueError:
        return
    # Each word of a line of several words is shorter than the line, so that this ends.
    if len(words) > 1:
        for word in words:
            yield from sources_in(word)


def waveform_in_text(text: str, fixture: dict[str, Any]) -> list[str]:
    """Each line of a source that ``text`` can hold that writes the planted waveform, and each list of it that ``text`` writes out as text (``listed_in``)."""
    return [*(item for source in sources_in(text) for item in waveform_in_source(source, fixture)), *listed_in(text, fixture)]


def waveform_in_arguments(words: list[str], fixture: dict[str, Any]) -> list[str]:
    """Each argument of a command that writes the planted waveform, by its place in the command only."""
    return [f"argument {place}: {item}" for place, word in enumerate(words) for item in waveform_in_text(word, fixture)]


def waveform_in_source(source: str, fixture: dict[str, Any]) -> list[str]:
    """Each line of a source that writes the planted waveform: one of its sample patterns, or the first and last second of one of its runs together in one
    call (as arguments or keywords), dict, tuple or list, also in a program that one of its strings holds, at any depth (``sources_in``), and in the text of
    a string however it is built (``static_text``). The answer names lines only."""
    patterns = [list(samples) for samples in fixture["samples"].values()]
    ends = [{run["first"], run["last"]} for run in fixture["runs"] if run["first"] != run["last"]]
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            found += [f"line {node.lineno}, in a program or a text that a string holds: {item}" for item in waveform_in_text(node.value, fixture)]
            continue
        if isinstance(node, ast.FormattedValue) and unknown_spec_of_a_number(node):
            found.append(f"line {node.lineno}: a number that a format spec with an unknown part writes")
        if isinstance(node, ast.expr) and (built := static_text(node)) is not None:
            found += [f"line {node.lineno}, in a program or a text that a built string holds: {item}" for item in waveform_in_text(built, fixture)]
        if isinstance(node, ast.Call):
            parts = [*node.args, *(keyword.value for keyword in node.keywords)]
        elif isinstance(node, ast.Dict):
            parts = node.values
        elif isinstance(node, (ast.List, ast.Tuple)):
            parts = node.elts
            if isinstance(value := written(node), (list, tuple)) and list(value) in patterns:
                found.append(f"line {node.lineno}: a sample pattern of the plant")
        else:
            continue
        numbers = {part.value for part in parts if isinstance(part, ast.Constant) and type(part.value) is int}
        found += [f"line {node.lineno}: a run of the plant" for run in ends if run <= numbers]
    return found


def waveform_in_values(module: ModuleType, seconds: set[str]) -> list[str]:
    """The names of the module that hold seconds of the planted waveform, however the source made them."""
    held = []
    for name, value in vars(module).items():
        if isinstance(value, (list, tuple)):
            items = [item for item in value if isinstance(item, (list, tuple)) and len(item) == 3]
            if any(second_key(item) in seconds for item in items if isinstance(item[1], (list, tuple))):
                held.append(name)
    return held


def program(text: str) -> bool:
    """Whether a string constant is a program that the runner sends to a container, which is read as source."""
    if text.count("\n") < 5:
        return False
    try:
        return len(ast.parse(text).body) > 2
    except SyntaxError:
        return False


def literals(node: ast.AST) -> list[str]:
    return [item.value for item in ast.walk(node) if isinstance(item, ast.Constant) and isinstance(item.value, str)]


def source_units(source: str) -> Iterator[str]:
    """Each stretch of a source in which a number stands beside a word: a line, a sentence of a comment block or of a string (adjacent literals are one
    string), and the texts of one ``record.check`` call together, as the record holds them in one observation."""
    yield from source.splitlines()
    comments: list[tuple[int, str]] = [
        (token.start[0], token.string.lstrip("# ")) for token in tokenize.generate_tokens(io.StringIO(source).readline) if token.type == tokenize.COMMENT
    ]
    blocks: list[list[str]] = []
    last = -2
    for line, text in comments:
        if line != last + 1:
            blocks.append([])
        blocks[-1].append(text)
        last = line
    for block in blocks:
        yield from SENTENCE_END.split(" ".join(block))
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if program(node.value):
                yield from source_units(node.value)
            else:
                yield from SENTENCE_END.split(" ".join(node.value.split()))
        if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "check" and ast.unparse(node.func).endswith("record.check"):
            texts = [text for argument in node.args[:3] for text in literals(argument)]
            texts += [text for item in node.keywords if item.arg == "flags" and isinstance(item.value, ast.Dict) for key in item.value.keys if key
                      for text in literals(key)]  # fmt: skip
            yield " | ".join(texts)


def record_units(record: dict[str, Any]) -> Iterator[str]:
    """Each stretch of a record: the texts of one observation together, its flag names (not the exit codes and seconds that the form records), and each other
    text."""
    for item in record["observations"]:
        flags = [part.rsplit(": ", 1)[0] for part in item["observed"].split(", ") if part.rsplit(": ", 1)[-1] in ("True", "False")]
        yield " | ".join([item["case"], item["step"], item["expected"], *flags])
    for key, value in record.items():
        if key in ("environment", "limits", "feature", "rerun", "cleanup", "blocked_reason"):
            yield from (str(each) for each in (value.values() if isinstance(value, dict) else value if isinstance(value, list) else [value]))


class Scanner(unittest.TestCase):
    """The scan finds what it is for, with or without the runners, on stand-in numbers."""

    def found(self, source: str) -> bool:
        return any(beside(unit) for unit in source_units(source))

    def test_a_number_beside_a_held_out_or_test_set_word_is_found_wherever_the_source_puts_it(self) -> None:
        for label, source in (
            ("a name on one line", "HELD_OUT_CASE = 7771\n"),
            ("a number word", 'x = "two held-out rows"\n'),
            ("a sentence split over two literals", 'x = ("the case of the test "\n     "set holds 7771 rows")\n'),
            ("a comment over two lines", "# the patient of the test\n# set has three cases\n"),
            ("a docstring over two lines", '"""It never reads the held-out\ncase 7771."""\n'),
            ("the texts of one observation", 'record.check("moved to the test set", "x", "fewer rows than all four cases", True)\n'),
        ):
            with self.subTest(label):
                self.assertTrue(self.found(source), source)

    def test_a_word_with_no_number_and_a_number_with_no_word_are_not_found(self) -> None:
        for source in ('x = "the held-out rule: only a flag. A rebuild writes nothing."\n', "rows = 7771\n# a held-out case is never read\n"):
            with self.subTest(source):
                self.assertFalse(self.found(source))

    def test_a_written_run_or_sample_pattern_of_a_plant_is_found_and_other_numbers_are_not(self) -> None:
        fixture: dict[str, Any] = {
            "samples": {"x": [7.5, None]},
            "runs": [{"first": 7771, "last": 7779, "samples": "x"}, {"first": 7780, "last": 7780, "samples": "x"}],
        }
        for source in ("PLANT = [*run_of(7771, 7779, X)]\n", "RUNS = [(7771, 7779)]\n", "X = [7.5, None]\n", "def f():\n    return (7.5, None)\n"):
            with self.subTest(source):
                self.assertTrue(waveform_in_source(source, fixture), source)
        for source in ("PROBES = {7771: (7.5, True)}\n", "EVENTS = [(7771, 60)]\n", "x = f(7780, 7780)\n", "X = [7.5, 7.5]\n"):
            with self.subTest(source):
                self.assertEqual([], waveform_in_source(source, fixture), source)
        for source in (
            'STAND_IN = r"""\nimport json\n\n\ndef main():\n    return [*run_of(7771, 7779, X)]\n"""\n',
            'STAND_IN = r"""\nimport json\n\nx = [7.5, None]\n\n\ndef main():\n    return x\n"""\n',
            'MODES = """        elif mode == "a":\n            seconds = (7771, 7779)\n"""\n',
            'def build():\n    return \'run("""\\nplant = (7.5, None)\\n""")\\nx = 1\\n\'\n',
        ):
            with self.subTest(source):
                self.assertTrue(waveform_in_source(source, fixture), source)
        for source in ('"""Seconds 7771 to 7779 of the plant.\nMore words of the text."""\n', 'P = """\nimport json\n\nPROBES = {7771: (7.5, True)}\n"""\n'):
            with self.subTest(source):
                self.assertEqual([], waveform_in_source(source, fixture), source)
        module = ModuleType("planted")
        vars(module)["MADE"] = [(second, list(fixture["samples"]["x"]), 0) for second in range(7771, 7773)]
        self.assertEqual(["MADE"], waveform_in_values(module, planted_seconds(fixture)))

    def test_the_plant_is_found_in_a_one_line_program_of_a_string_and_of_a_command_argument(self) -> None:
        fixture: dict[str, Any] = {"samples": {"x": [7.5, None]}, "runs": [{"first": 7771, "last": 7779, "samples": "x"}]}
        for label, source in (
            ("a one-line string", 'P = "x = [7.5, None]"\n'),
            ("a one-line -c program in a command list", 'WORDS = ["python", "-c", "plant = (7771, 7779)"]\n'),
            ("a one-line -c program of a call", 'run(["sh", "-c", "run_of(7771, 7779, X)"])\n'),
            ("a -c program in a shell line", "LINE = \"exec python -c 'plant = (7.5, None)'\"\n"),
            ("a shell line in a shell line", 'LINE = "sh -c \\"python -c \'plant = (7771, 7779)\'\\""\n'),
            ("an indented one-line piece", 'P = "    seconds = (7771, 7779)"\n'),
        ):
            with self.subTest(label):
                self.assertTrue(waveform_in_source(source, fixture), source)
        for source in ("P = \"python -c 'x = [7.5, 7.5]'\"\n", 'P = "seconds 7771 to 7779 of the plant"\n', 'P = "it\'s not a command"\n'):
            with self.subTest(source):
                self.assertEqual([], waveform_in_source(source, fixture), source)
        for label, words in (
            ("a -c argument", ["python", "-c", "x = [7.5, None]"]),
            ("a shell argument", ["sh", "-c", "exec python -c 'plant = (7771, 7779)'"]),
        ):
            with self.subTest(label):
                self.assertTrue(waveform_in_arguments(words, fixture), words)
        self.assertEqual([], waveform_in_arguments(["docker", "compose", "run", "--rm", "-c", "pass", "7771", "7779"], fixture))

    def test_the_plant_is_found_in_keyword_arguments_and_dict_values(self) -> None:
        fixture: dict[str, Any] = {"samples": {"x": [7.5, None]}, "runs": [{"first": 7771, "last": 7779, "samples": "x"}]}
        for label, source in (
            ("a one-line -c program in a command list", 'WORDS = ["python", "-c", "run_of(first=7771, last=7779, samples=X)"]\n'),
            ("a one-line -c program of a shell line", "LINE = \"exec python -c 'plant(first=7771, last=7779)'\"\n"),
            ("the keywords of a call", "run_of(first=7771, last=7779)\n"),
            ("one positional and one keyword", "run_of(7771, last=7779)\n"),
            ("the keys of a spread dict", 'run_of(**{"first": 7771, "last": 7779})\n'),
            ("the values of a dict", 'RUN = {"first": 7771, "last": 7779}\n'),
        ):
            with self.subTest(label):
                self.assertTrue(waveform_in_source(source, fixture), source)
        for source in ("run_of(first=7771, last=7780)\n", 'RUN = {"first": 7771}\n', "PROBES = {7771: 7779}\n", 'x = f(a="7771 7779")\n'):
            with self.subTest(source):
                self.assertEqual([], waveform_in_source(source, fixture), source)
        self.assertTrue(waveform_in_arguments(["python", "-c", "print(run_of(first=7771, last=7779))"], fixture))

    def test_the_plant_is_found_as_text_in_a_string_however_it_is_built(self) -> None:
        fixture: dict[str, Any] = {"samples": {"x": [7.5, None]}, "runs": [{"first": 7771, "last": 7779, "samples": "x"}]}
        for label, source in (
            ("a log string", 'log.info("the case gets [7.5, None] for each second")\n'),
            ("a tuple in a log string", 'log.info("the case gets (7.5, None) for each second")\n'),
            ("JSON in a log string", 'LINE = "samples: [7.5, null]"\n'),
            ("a list over two lines", 'LINE = "samples: [7.5,\\n   None]"\n'),
            ("the run's ends in a log string", 'log.info("planted seconds (7771, 7779) of the case")\n'),
            ("an f-string", 'log.info(f"samples [7.5, {None}] sent")\n'),
            ("an f-string with a name beside it", 'log.info(f"{case}: samples [7.5, None]")\n'),
            ("a sum of strings", 'log.info("samples [7.5, " + "None] sent")\n'),
            ("a join", 'log.info(" ".join(["samples", "[7.5,", "None]"]))\n'),
            ("a join of a name and parts", 'log.info(", ".join([name, "[7.5", "None]"]))\n'),
            ("a docstring", '"""The case gets [7.5, None]\nfor each second."""\n'),
        ):
            with self.subTest(label):
                self.assertTrue(waveform_in_source(source, fixture), source)
        for source in (
            'log.info("the case gets [7.5, 7.5] for each second")\n',
            'log.info("samples [7.5, None, 1.0]")\n',
            'log.info("planted seconds (7771, 7780)")\n',
            'log.info("seconds 7771 to 7779 of the plant")\n',
            'log.info(f"samples [{first}, {second}]")\n',
            'log.info("[" + first + ", " + second + "]")\n',
            'log.info(", ".join([first, second]))\n',
            'log.info("a (7.5) and [None] in words")\n',
        ):
            with self.subTest(source):
                self.assertEqual([], waveform_in_source(source, fixture), source)
        for label, words in (
            ("a log argument", ["echo", "samples [7.5, None] sent"]),
            ("a shell argument", ["sh", "-c", "echo 'seconds (7771, 7779)'"]),
        ):
            with self.subTest(label):
                self.assertTrue(waveform_in_arguments(words, fixture), words)
        self.assertEqual([], waveform_in_arguments(["docker", "compose", "run", "--rm", "-c", "pass", "[7.5, 7.5]"], fixture))

    def test_the_plant_is_found_through_a_literal_format_spec_and_an_empty_fragment(self) -> None:
        fixture: dict[str, Any] = {"samples": {"x": [7.5, None]}, "runs": [{"first": 7771, "last": 7779, "samples": "x"}]}
        for label, source in (
            ("a precision spec", 'log.info(f"samples [{7.499:.1f}, None] sent")\n'),
            ("a spec with a nested literal", 'log.info(f"samples [{7.499:.{1}f}, None] sent")\n'),
            ("a conversion and then a spec", 'log.info(f"samples [{7.51!s:.3}, None] sent")\n'),
            ("a spec in a -c program", 'WORDS = ["python", "-c", f"plant = [{7.499:.1f}, None]"]\n'),
            ("a spec for the run's ends", 'log.info(f"planted seconds ({7771.4:.0f}, {7779.2:.0f}) of the case")\n'),
            ("an empty fragment in a sum", 'log.info("samples [7.5," + "" + " None] sent")\n'),
            ("an empty fragment in a sum in a -c program", 'WORDS = ["python", "-c", "plant = [7.5," + "" + " None]"]\n'),
            ("an empty fragment in a join", 'log.info(" ".join(["samples", "[7.5,", "", "None]"]))\n'),
            ("an empty fragment in a join with no separator", 'log.info("".join(["samples [7.5,", "", " None]"]))\n'),
            ("an empty fragment in a join in a -c program", 'WORDS = ["python", "-c", "".join(["plant = [7.5,", "", " None]"])]\n'),
        ):
            with self.subTest(label):
                self.assertTrue(waveform_in_source(source, fixture), source)
        for source in (
            'log.info(f"samples [{7.4:.1f}, None] sent")\n',
            'log.info(f"samples [{7.499!s:.3}, None] sent")\n',
            'log.info(f"samples [{7.4:.2f}, None] sent")\n',
            'log.info("samples [7.5," + "" + " 7.5] sent")\n',
            'log.info(" ".join(["samples", "[7.5,", "", "1.0]"]))\n',
            'log.info("samples [" + first + "" + ", None] sent")\n',
        ):
            with self.subTest(source):
                self.assertEqual([], waveform_in_source(source, fixture), source)

    def test_a_literal_question_mark_of_a_format_spec_is_text_and_an_unknown_part_of_it_is_refused(self) -> None:
        fixture: dict[str, Any] = {"samples": {"x": [7.5, None]}, "runs": [{"first": 7771, "last": 7779, "samples": "x"}]}
        for label, source in (
            ("a question mark as the fill and a nested literal as the align", "log.info(f\"samples [{7.499:?{'>'}.1f}, None] sent\")\n"),
            ("a nested question mark as the fill", "log.info(f\"samples [{7.499:{'?'}>.1f}, None] sent\")\n"),
            ("a question mark as the fill", 'log.info(f"samples [{7.499:?>.1f}, None] sent")\n'),
            ("a question mark as the fill in a -c program", 'WORDS = ["python", "-c", f"plant = [{7.499:?{\'>\'}.1f}, None]"]\n'),
            ("a question mark in a shell line", "LINE = f\"exec python -c 'plant = [{7.499:?{'>'}.1f}, None]'\"\n"),
            ("a precision that a name gives", 'log.info(f"samples [{7.499:.{n}f}, None] sent")\n'),
            ("a fill that a call gives", 'log.info(f"samples [{7.499:{fill()}>.1f}, None] sent")\n'),
            ("a whole spec that a name gives", 'log.info(f"samples [{7.499:{spec}}, None] sent")\n'),
        ):
            with self.subTest(label):
                self.assertTrue(waveform_in_source(source, fixture), source)
        for source in (
            "log.info(f\"samples [{7.4:?{'>'}.1f}, None] sent\")\n",
            "log.info(f\"samples [{7.4:{'?'}>.1f}, None] sent\")\n",
            "log.info(f\"samples [{value:?{'>'}.1f}, None] sent\")\n",
            'log.info(f"samples [{value:.{n}f}, None] sent")\n',
            "log.info(f\"samples [{7.499:?{'>'}.1f}, 7.5] sent\")\n",
        ):
            with self.subTest(source):
                self.assertEqual([], waveform_in_source(source, fixture), source)
        for label, spec, written_as in (("a question mark", "?", "?"), ("a nested literal", "{'>'}", ">"), ("none", "", ""), ("a name", "{n}", None)):
            with self.subTest(label):
                (part,) = (item for item in ast.walk(ast.parse(f'f"{{7.5:{spec}}}"', mode="eval")) if isinstance(item, ast.FormattedValue) and item.format_spec)
                self.assertEqual(written_as, spec_of(part.format_spec))

    def test_a_held_out_number_is_found_as_a_whole_number_only(self) -> None:
        self.assertTrue(holds("not in CASES: 7_771.", {7771}))
        self.assertFalse(holds("sha256 a7771b and 77710", {7771}))


@unittest.skipUnless(PRESENT, SKIPPED)
class HeldOutWaveform(unittest.TestCase):
    def test_no_runner_source_holds_the_planted_waveform_that_the_held_out_case_gets(self) -> None:
        fixture = plant()
        for name in RUNNERS:
            with self.subTest(runner=name):
                self.assertEqual([], waveform_in_source((E2E / f"{name}.py").read_text(), fixture))
                if name != "gold_dimensions_checks":
                    self.assertEqual([], waveform_in_values(import_runner(name), planted_seconds(fixture)))


LISTED = "every case is a listed development case"


@unittest.skipUnless(PRESENT, SKIPPED)
class ListedCases(unittest.TestCase):
    """The case check of each preflight names no held-out case: it passes only when the candidate list marks every case that the run uses as a development
    case."""

    def listed(self, name: str, candidates: list[Candidate]) -> str:
        """The observation of the case files of ``name``'s preflight, with the candidate list ``candidates`` and no case file."""
        module = import_runner(name)
        record = run_minimal.MinimalRecord(feature="test", slug=name, rerun="none", sources=(Path(str(module.__file__)),))
        answer = SimpleNamespace(returncode=0, stdout="1\n", stderr="")
        stack = SimpleNamespace(run=lambda *_, **__: (0, "1\n", ""))
        nowhere = Path("/nonexistent")
        arguments: dict[str, tuple[Any, ...]] = {
            "signal_profile": (record, nowhere),
            "silver_hypotension": (record, nowhere, nowhere, stack),
            "silver_signals": (record, nowhere, nowhere, candidates, stack),
        }
        with mock.patch.object(module, "run_command", lambda *_, **__: answer), mock.patch.object(module, "read_candidates", lambda _: candidates):
            module.preflight(*arguments[name])
        (found,) = [item for item in record.observations if item.case == "the case files"]
        return found.observed

    def test_a_case_that_the_candidate_list_does_not_mark_as_development_fails_the_case_check(self) -> None:
        tracked = read_candidates(CANDIDATES_FILE)
        for name in ("signal_profile", "silver_hypotension", "silver_signals"):
            used = import_runner(name).CASES[0]
            for label, candidates, listed in (
                ("as tracked", tracked, True),
                ("one used case in a test slot", [replace(item, slot="arterial_test") if item.case == used else item for item in tracked], False),
                ("one used case not listed", [item for item in tracked if item.case != used], False),
            ):
                with self.subTest(runner=name, list=label):
                    self.assertIn(f"{LISTED}: {listed}", self.listed(name, candidates))


@unittest.skipUnless(PRESENT, SKIPPED)
class RunnerSources(unittest.TestCase):
    def test_no_runner_source_holds_a_held_out_number_or_a_number_beside_a_held_out_word(self) -> None:
        numbers = held_out_numbers()
        for name in RUNNERS:
            with self.subTest(runner=name):
                source = (E2E / f"{name}.py").read_text()
                # A failure shows line numbers only, so that its output holds no held-out number.
                self.assertEqual([], [line for line, text in enumerate(source.splitlines(), 1) if holds(text, numbers)], "lines with a held-out number")
                found = sorted({unit for unit in source_units(source) if beside(unit)})
                shown = sorted({f"{word_of(unit)}: {unit[:80]}" for unit in found if not holds(unit, numbers)})
                self.assertEqual(0, len(found), "\n".join(shown))


@unittest.skipUnless(PRESENT, SKIPPED)
class RunEvidence(unittest.TestCase):
    """The record, the attached sources and the commands of one offline ``main`` of each runner."""

    def evidence(self, name: str) -> tuple[dict[str, Any], list[str], list[list[str]]]:
        """The record, the attached source copies and the arguments of each command of an offline run of ``name``, through the drive of the runner's own
        tests."""
        commands: list[list[str]] = []

        def seen(words: list[str], *_: Any) -> bool:
            commands.append(list(words))
            return False

        if name in ("silver_cases", "gold_dimensions"):
            launches = test_cases_gold_launches.Launches("test_no_spark_service_and_no_one_off_of_the_setup_keeps_a_log")
            self.addCleanup(launches.doCleanups)
            _, _, record, folder = launches.drive_with_folder(name, seen)
        elif name == "signal_profile":
            local = test_runner_signal_profile_minimal.LocalRun("test_a_clean_run_passes_its_read_back_and_removes_what_a_spark_one_off_made")
            self.addCleanup(local.doCleanups)
            _, folder, _, _, _ = local.drive(seen, cases=lambda run: run.stack.job(["-m", "spark.jobs.signal_profile", "probe"]))
            record = local.record_of(folder)
        else:
            case = test_silver_host_minimal.HypotensionHostMinimal if name == "silver_hypotension" else test_silver_host_minimal.SignalsHostMinimal
            host = case("test_a_local_run_has_no_deadline_however_long_it_has_run")
            self.addCleanup(host.doCleanups)
            _, record, _, _, folder = host.drive_local(host.module(), seen)
        sources = [path.read_text() for path in sorted(folder.glob("*.py.txt"))]
        return record, sources, commands

    def test_no_record_attached_source_or_command_holds_a_held_out_number_or_a_number_beside_a_held_out_word(self) -> None:
        numbers = held_out_numbers()
        for name in RUNNERS[:-1]:
            with self.subTest(runner=name):
                record, sources, commands = self.evidence(name)
                self.assertEqual((1, True), (len(sources), bool(record["observations"] and commands)), "the run attached no source or made no command")
                units = [*record_units(record), *(" ".join(words) for words in commands)]
                self.assertEqual(0, sum(1 for unit in units if holds(unit, numbers)), "a record or a command holds a held-out number")
                self.assertEqual([], [unit[:80] for unit in units if beside(unit) and not holds(unit, numbers)])
                self.assertFalse(holds(sources[0], numbers), "the attached source holds a held-out number")
                self.assertEqual([], waveform_in_source(sources[0], plant()), "the attached source holds the planted waveform")
                fixture = plant()
                held = [found for words in commands for found in waveform_in_arguments(words, fixture)]
                self.assertEqual([], held, "a command argument holds the planted waveform")
                self.assertEqual(0, sum(1 for unit in source_units(sources[0]) if beside(unit)), "the attached source has a number beside a held-out word")


if __name__ == "__main__":
    unittest.main()
