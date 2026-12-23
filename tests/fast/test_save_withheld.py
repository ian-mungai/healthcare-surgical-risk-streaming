"""A run whose scan finds what must not be saved writes and prints none of it: only a fixed failure record.

Every marker here is synthetic. No Docker, Nessie or Spark runs: the Silver labels steps are stand-ins.

Failure modes covered here:

- The scan ran after the log and the attachments were written, and its hit only failed the record: the planted text stayed in ``log.txt``, ``record.json`` and
  the environment file, and the reporter printed it.
- The scan read the record as JSON only, where a number that follows a line break inside a text sits behind the letter of the escape (``\\n``), so the pattern
  that looks for a number standing alone missed it.
- A scan that could not run was taken as a scan with no hit.
- The runner kept the planted text in its record object, where a later print could still show it.
- The Silver labels runner formatted a stand-in's reply flag before it knew that the reply was a Boolean, so a number answered by ``held_flag``, ``seed`` or
  ``split_flag`` reached the record while both identifier scans passed.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import tempfile
import unittest
from collections.abc import Callable, Iterable
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.e2e import run_record
from tests.e2e.run_record import Record
from tests.fast import run_minimal, run_registry, run_save
from tests.fast.runner_import import import_runner

MARKER = "91738261"


def alone(texts: Iterable[str]) -> int:
    """A scan as the Silver labels runner makes it: the lines that hold the marker as a number that stands alone."""
    pattern = re.compile(rf"(?<![0-9A-Za-z_.]){MARKER}(?![0-9])")
    return sum(1 for text in texts for line in text.splitlines() if pattern.search(line))


def passing() -> Record:
    record = Record(feature="a trial run", slug="trial", rerun="none")
    record.expect("a passing step", "control", "it holds", "it held", True)
    return record


def planted(where: str) -> tuple[Record, list[str], dict[str, Callable[[], str]]]:
    """A passing run with the marker in one place of what it would save."""
    record, log = passing(), ["a log line"]
    attachments: dict[str, Callable[[], str]] = {"run.json": lambda: "{}\n"}
    if where == "log":
        log.append(f"one row {MARKER}")
    elif where == "environment":
        record.environment["value"] = MARKER
    elif where == "environment key":
        record.environment[f"row {MARKER}"] = "x"
    elif where == "observation":
        record.expect("a read", "control", "it holds", f"row {MARKER}", True)
    elif where == "after a line break":
        record.expect("a read", "control", "it holds", f"a row\n{MARKER}", True)
    elif where == "after a tab":
        record.limits.append(f"a row\t{MARKER}")
    elif where == "cleanup":
        record.cleanup = f"removed {MARKER}"
    elif where == "command":
        record.commands.append(f"docker run {MARKER}")
    elif where == "feature":
        record.feature = f"row {MARKER}"
    elif where == "attachment":
        attachments["run.json"] = lambda: f"{MARKER}\n"
    return record, log, attachments


PLACES = (
    "log",
    "environment",
    "environment key",
    "observation",
    "after a line break",
    "after a tab",
    "cleanup",
    "command",
    "feature",
    "attachment",
)


class Withheld(unittest.TestCase):
    def save(
        self, record: Record, log: list[str], attachments: dict[str, Callable[[], str]], scan: Callable[[Iterable[str]], int] = alone
    ) -> tuple[int, Path, str, list[str]]:
        """``save_run`` with the report on: the exit code, the folder of runs, everything that was printed and every text that was written to any file."""
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="withheld_"))).resolve()
        written: list[str] = []

        def write(path: Path, text: str) -> None:
            written.append(text)
            path.write_text(text)

        out, errors = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(run_save, "ROOT", root),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(errors),
        ):
            code = run_save.save_run(record, log, attachments, scan=scan, runs=root / "runs", write=write)
        return code, root / "runs", out.getvalue() + errors.getvalue(), written

    def assert_withheld(self, record: Record, code: int, runs: Path, printed: str, written: list[str]) -> None:
        self.assertEqual(1, code)
        self.assertNotIn(MARKER, printed)
        self.assertEqual([], [text for text in written if MARKER in text], "a planted text was written before the scan")
        files = [path for path in runs.rglob("*") if path.is_file()]
        self.assertEqual({"record.json", "retention.json"}, {path.name for path in files})
        self.assertEqual([], [path.name for path in files if MARKER in path.read_text() or MARKER in path.parent.name])
        stored = json.loads(next(runs.rglob("record.json")).read_text())
        self.assertEqual("fail", stored["outcome"])
        self.assertEqual([False], [item["passed"] for item in stored["observations"]])
        self.assertEqual(run_record.FAILED_END, json.loads(next(runs.rglob("retention.json")).read_text())["end_condition"])
        self.assertNotIn(MARKER, json.dumps(asdict(record)), "the record object still holds the text")

    def test_a_hit_in_any_part_of_the_run_writes_and_prints_nothing_of_it(self) -> None:
        for where in PLACES:
            with self.subTest(where):
                record, log, attachments = planted(where)
                self.assert_withheld(record, *self.save(record, log, attachments))

    def test_a_hit_that_the_save_would_add_through_an_attachment_name_is_withheld(self) -> None:
        record = passing()
        self.assert_withheld(record, *self.save(record, [], {f"row {MARKER}.txt": lambda: "x\n"}))

    def test_a_scan_that_cannot_run_withholds_the_run(self) -> None:
        def broken(texts: Iterable[str]) -> int:
            raise OSError("the list of the numbers cannot be read")

        record, log, attachments = planted("observation")
        self.assert_withheld(record, *self.save(record, log, attachments, scan=broken))

    def test_the_failing_observation_of_a_withheld_run_names_the_scan_that_failed(self) -> None:
        record, log, attachments = planted("log")
        _, runs, _, _ = self.save(record, log, attachments)
        stored = json.loads(next(runs.rglob("record.json")).read_text())
        self.assertEqual([run_save.SET_NAME_SCAN.case], [item["case"] for item in stored["observations"]])

    def test_a_run_with_no_hit_is_saved_whole_and_passes(self) -> None:
        record, log, attachments = passing(), ["a log line"], {"run.json": lambda: "{}\n"}
        code, runs, printed, _ = self.save(record, log, attachments)
        self.assertEqual(0, code)
        self.assertEqual({"log.txt", "run.json", "retention.json", "record.json"}, {path.name for path in runs.rglob("*") if path.is_file()})
        self.assertIn("pass: record in", printed)


def set_name_scan(texts: Iterable[str]) -> int:
    """The scan of the Silver runners: a line that holds the marker beside a set name."""
    return run_save.leaks(texts, {MARKER})


class ExactTexts(unittest.TestCase):
    """The scan reads each text exactly as it is written or printed: the joined line of the report, and every rewrite of the record."""

    def save(self, record: Record, *, reasons: list[str] | None = None, when: str = "", scan: Any = set_name_scan, write: Any = None) -> tuple[int, str, str]:
        """``save_run`` into a fresh folder: the exit code, every saved text and every printed text. With ``when``, ``reasons`` gets a blocked reason that
        holds the marker at that moment: ``flush``, after the outcome line is flushed, or ``record``, as ``record.json`` takes its name."""
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="exact_texts_"))).resolve()
        found: list[str] = [] if reasons is None else reasons
        reason = f"a test row {MARKER}"

        class Out(io.StringIO):
            def flush(self) -> None:
                if when == "flush" and not found and ": record in " in self.getvalue():
                    found.append(reason)

        real = os.link

        def replace(source: Any, target: Any, **keywords: Any) -> None:
            real(source, target, **keywords)
            if when == "record" and not found and Path(target).name == "record.json":
                found.append(reason)

        written: list[str] = []

        def put(path: Path, text: str) -> None:
            written.append(text)
            (write or run_save.write_text)(path, text)

        out, errors = Out(), io.StringIO()
        with (
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(os, "link", replace),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(errors),
        ):
            code = run_save.save_run(record, [], {}, scan=scan, blocked=lambda: "".join(found), runs=root / "runs", write=put)
        saved = "".join(path.read_text() for path in (root / "runs").rglob("*") if path.is_file())
        return code, saved + "".join(written), out.getvalue() + errors.getvalue()

    def assert_nowhere(self, saved: str, printed: str) -> None:
        self.assertNotIn(MARKER, saved)
        self.assertNotIn(MARKER, printed)

    def test_an_identifier_that_the_report_joins_with_a_set_name_of_another_field_is_withheld(self) -> None:
        for case, observed in (("test case", f"case {MARKER}"), (f"case {MARKER}", "in the test group")):
            with self.subTest(case=case):
                record = passing()
                record.expect(case, "control", "it holds", observed, True)
                code, saved, printed = self.save(record)
                self.assertEqual(1, code)
                self.assert_nowhere(saved, printed)
                self.assertIn("fail: record in", printed)

    def test_a_blocked_reason_that_arrives_after_the_last_flush_or_at_the_publication_is_withheld(self) -> None:
        for when in ("flush", "record"):
            with self.subTest(when=when):
                reasons: list[str] = []
                code, saved, printed = self.save(passing(), reasons=reasons, when=when)
                self.assertTrue(reasons, "the reason must have arrived")
                self.assertEqual(1, code)
                self.assert_nowhere(saved, printed)

    def test_the_message_of_a_record_that_cannot_be_written_holds_no_blocked_reason(self) -> None:
        def refuse(path: Path, text: str) -> None:
            if path.name == "record.json.part":
                raise OSError("planted write failure")
            path.write_text(text)

        code, _, printed = self.save(passing(), reasons=[f"a test row {MARKER}"], scan=None, write=refuse)
        self.assertEqual(1, code)
        self.assertNotIn(MARKER, printed)


class LabelsReplies(unittest.TestCase):
    """The Silver labels runner with synthetic markers: a stand-in that answers a number where one flag belongs. Its record is of the minimal form."""

    def run_of(self, module: Any) -> Any:
        record = run_minimal.MinimalRecord(feature="boundary", slug="silver_labels", rerun="none", sources=(Path(str(module.__file__)), Path(__file__)))
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="withheld_labels_"))), "0a1b2c3d")
        nessie = SimpleNamespace(
            create_branch=lambda *_: SimpleNamespace(hash="a" * 64), reference=lambda _: SimpleNamespace(hash="a" * 64), merge=lambda *_, **__: "d" * 64
        )
        return module.Run(SimpleNamespace(), nessie, record, registry)

    def held_out_read(self, reply: Any) -> Any:
        module = import_runner("silver_labels")
        run = self.run_of(module)
        run.label_branch = "synthetic"

        def stand_in(mode: str, *_: Any, **__: Any) -> tuple[int, dict[str, Any], str, float]:
            return 0, {"match": reply} if mode == "held_flag" else {}, "", 0.1

        run.stack = SimpleNamespace(write_spec=lambda _: None, stand_in=stand_in)
        run.independent_read()
        return run.record

    def test_a_held_flag_reply_that_is_no_boolean_never_reaches_the_record_and_fails_the_case(self) -> None:
        for reply in (int(MARKER), MARKER, [int(MARKER)], {"rows": int(MARKER)}, 1.0):
            with self.subTest(reply=reply):
                record = self.held_out_read(reply)
                found = [item for item in record.observations if item.case == "the held-out labels"]
                self.assertEqual([False], [item.passed for item in found])
                self.assertNotIn(MARKER, json.dumps(asdict(record)))
                self.assertFalse(run_minimal.form_problem(record))

    def test_a_held_flag_that_is_the_boolean_true_passes_and_false_fails(self) -> None:
        for reply, wanted in ((True, True), (False, False)):
            with self.subTest(reply=reply):
                found = [item for item in self.held_out_read(reply).observations if item.case == "the held-out labels"]
                self.assertEqual([wanted], [item.passed for item in found])
                self.assertIn(f"match flag: {reply}", found[0].observed)

    def setup_of(self, seeded: Any, match: Any) -> Any:
        module = import_runner("silver_labels")
        run = self.run_of(module)
        answers = {"seed": {"seeded": seeded}, "split_flag": {"match": match}}
        run.stack = SimpleNamespace(
            write_spec=lambda *_: None,
            stand_in=lambda mode, branch, **_: (0, answers[mode], branch, 1.0),
            split=lambda branch, *_: (0, 1.0, "a" * 64, branch),
        )
        run.setup()
        return run.record

    def test_a_seed_or_split_reply_that_is_no_boolean_never_reaches_the_record(self) -> None:
        for seeded, match in ((int(MARKER), True), (True, int(MARKER))):
            with self.subTest(seeded=seeded, match=match):
                record = self.setup_of(seeded, match)
                self.assertNotIn(MARKER, json.dumps(asdict(record)))
                self.assertFalse(all(item.passed for item in record.observations))


if __name__ == "__main__":
    unittest.main()
