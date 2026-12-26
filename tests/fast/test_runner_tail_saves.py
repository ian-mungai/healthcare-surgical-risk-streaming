"""The signal profile and Gold dimensions runners save their run folder
through ``run_save``: every attachment and the retention label first, ``record.json`` last. The Silver runners that already did are in ``test_run_save``.

The runners stay untracked, so each test skips when its runner is not on this machine. Docker, Nessie and Spark are not started: each runner's run step is
replaced by a step that adds one passing observation, and the run folder goes to a temporary folder.

Failure modes covered here:

- The runner wrote ``record.json`` (and the retention label) with ``Record.close`` and then copied its script and its environment file into the folder, so a
  failed copy left a record that says pass although the folder is incomplete, or ended the run with an uncaught error after the record was written.
- A failed write of an attachment or of the label gave a passing record and exit code 0.
- A record that cannot be written ended the run with an uncaught error, or left a folder with a half record, instead of no record and exit code 1.
- A line that cannot be printed (standard output closed or broken) left a record that says pass, and a rewrite of the record that failed after it left the
  first record that says pass.
- A file that the save reported as written but that is not in the folder, or cannot be read back, passed: the runners give no scan, so nothing opened it.
- A run that ended before it made a single observation passed, because the save adds observations of its own. So did a Gold dimensions run, whose planted
  save failures are observations of their own.
- The Gold dimensions runner wrote through a save of its own that never compared a saved file with its text, so a script that was cut short passed.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from tests.e2e import run_record
from tests.e2e.run_record import Record
from tests.fast import data_cache, run_data, run_save
from tests.fast.sealed_record import sealed_observed
from tests.fast.test_runner_gold_sealed import runner

COMMON = {"log.txt", "retention.json", "record.json"}
# The stand-in number of a held-out case: the planted attachment holds it.
HELD = 987654321
SIDE: dict[str, set[str]] = {}
SCRIPTS: dict[str, str] = {}


def stubs(name: str, module: ModuleType, root: Path, observes: bool = True) -> tuple[list[tuple[Any, str, Any]], dict[str, str]]:
    """The names of the runner that start Docker, Nessie or Spark or read Git, replaced; and the environment variables that the runner reads. A run step
    adds one passing observation, or none when ``observes`` is false."""

    def passing(record: Record) -> None:
        if observes:
            record.expect(
                run_data.written("a passing step"), run_data.written("control"), run_data.written("it holds"), sealed_observed({"it held": True}), True
            )

    raise AssertionError(f"no stand-in for {name}")


class Broken:
    """A standard output that cannot be written to."""

    def write(self, text: str) -> int:
        raise OSError("planted print failure")

    def flush(self) -> None:
        raise OSError("planted print failure")


@contextlib.contextmanager
def watching(order: list[str], broken: str | None, dropped: str | None = None, unreadable: str | None = None, again: str | None = None) -> Iterator[None]:
    """Log the name of every file that is written (a record that is staged as ``record.json.part`` counts when it is put in place). The write of the file named
    ``broken`` fails, whichever call writes it; the write of ``again`` fails from its second write on (a part file and the replace that puts it in place are one
    write); the write of ``dropped`` reports success and writes
    nothing; ``unreadable`` cannot be read."""
    real_write, real_read, real_replace = data_cache.write_new, Path.read_text, os.link
    counts: dict[str, int] = {}

    def hit(target: Any, staged: bool = False) -> bool:
        name = Path(target).name.removesuffix(".part")
        if not staged:
            counts[name] = counts.get(name, 0) + 1
        if name == broken or (name == again and counts.get(name, 0) > 1):
            raise OSError("planted write failure")
        if not Path(target).name.endswith(".part") or staged:
            order.append(name)
        return name != dropped

    def write_text(path: Path, text: str, mode: int = 0o644) -> None:
        if hit(path):
            real_write(path, text, mode)

    def read_text(self: Path, *arguments: Any, **keywords: Any) -> str:
        if self.name == unreadable:
            raise OSError("planted read failure")
        return real_read(self, *arguments, **keywords)

    def replace(source: Any, target: Any, **keywords: Any) -> None:
        hit(target, staged=True)
        real_replace(source, target, **keywords)

    with (
        mock.patch.object(data_cache, "write_new", write_text),
        mock.patch.object(Path, "read_text", read_text),
        mock.patch.object(os, "link", replace),
    ):
        yield


class SavedRuns(unittest.TestCase):
    """Run ``main`` of a runner and read the run folder that it saved."""

    last_runs: Path

    def execute(
        self,
        name: str,
        *,
        broken: str | None = None,
        out: Any = None,
        observes: bool = True,
        dropped: str | None = None,
        unreadable: str | None = None,
        again: str | None = None,
        extra: list[tuple[Any, str, Any]] | None = None,
        watch: bool = True,
    ) -> tuple[int | str, Path, list[str]]:
        """Run ``main`` of the runner. Returns its exit code (or ``raised <error>`` when it ended with an error), the folder of runs and the names written."""
        module = runner(name)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="tail_saves_")))
        patches, environment = stubs(name, module, root, observes)
        order: list[str] = []
        self.last_runs = root / "runs"
        with contextlib.ExitStack() as stack:
            for target, attribute, value in [*patches, *(extra or [])]:
                stack.enter_context(mock.patch.object(target, attribute, value))
            for target in (module, run_record, run_save):
                stack.enter_context(mock.patch.object(target, "ROOT", root))
            # A development run passes the real development data check on a stand-in table whose development set holds every release case.
            stack.enter_context(mock.patch.object(run_data, "pinned_cases", lambda _: (frozenset(range(1, 6389)), frozenset(range(1, 6389)))))
            stack.enter_context(mock.patch.dict(os.environ, environment))
            stack.enter_context(mock.patch("sys.argv", [name, "local"]))
            stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
            stack.enter_context(contextlib.redirect_stdout(out if out is not None else io.StringIO()))
            if watch:
                stack.enter_context(watching(order, broken, dropped, unreadable, again))
            try:
                code: int | str = module.main()
            except Exception as error:
                code = f"raised {type(error).__name__}"
        return code, root / "runs", order

    def folder(self, runs: Path) -> Path:
        found = [path for path in runs.iterdir() if path.is_dir()] if runs.is_dir() else []
        self.assertEqual(1, len(found), [str(path) for path in runs.rglob("*")])
        return found[0]

    def stored(self, runs: Path) -> dict[str, Any]:
        return dict(json.loads((self.folder(runs) / "record.json").read_text()))

    def claims_pass(self, runs: Path) -> list[str]:
        """The files of the run folder that say pass: a record whose outcome is pass, a label with the end condition of a passing run."""
        folder, found = self.folder(runs), []
        if (folder / "record.json").exists() and json.loads((folder / "record.json").read_text())["outcome"] == "pass":
            found.append("record.json")
        if (folder / "retention.json").exists() and json.loads((folder / "retention.json").read_text())["end_condition"] == run_record.PASSED_END:
            found.append("retention.json")
        return found


class TailSaves(SavedRuns):
    def test_a_clean_run_saves_the_log_every_attachment_and_the_label_and_then_the_record(self) -> None:
        for name, side in SIDE.items():
            with self.subTest(name):
                code, runs, order = self.execute(name)
                self.assertEqual(0, code)
                folder = self.folder(runs)
                self.assertEqual(COMMON | side, {path.name for path in folder.iterdir()})
                self.assertEqual("pass", self.stored(runs)["outcome"])
                self.assertEqual("record.json", order[-1], order)
                self.assertEqual(1, order.count("record.json"), order)
                self.assertEqual(COMMON | side, set(order), order)

    def test_a_script_attachment_is_the_text_of_the_runner(self) -> None:
        for file, name in SCRIPTS.items():
            with self.subTest(name):
                _, runs, _ = self.execute(name)
                module = runner(name)
                self.assertIsNotNone(module.__file__)
                self.assertEqual(Path(str(module.__file__)).read_text(), (self.folder(runs) / file).read_text())

    def test_the_json_attachments_hold_what_the_run_found(self) -> None:
        names: tuple[tuple[str, str], ...] = ()
        for name, file in names:
            with self.subTest(name):
                _, runs, _ = self.execute(name)
                self.assertEqual("local Docker", json.loads((self.folder(runs) / file).read_text())["target"])

    def test_a_failed_write_of_an_attachment_the_log_or_the_label_gives_a_failing_record_and_a_nonzero_exit(self) -> None:
        for name, side in SIDE.items():
            for broken in sorted(side | {"log.txt", "retention.json"}):
                with self.subTest(runner=name, broken=broken):
                    code, runs, _ = self.execute(name, broken=broken)
                    self.assertIsInstance(code, int, code)
                    self.assertNotEqual(0, code)
                    self.assertEqual("fail", self.stored(runs)["outcome"])
                    self.assertTrue(any(not item["passed"] for item in self.stored(runs)["observations"]))

    def test_a_record_that_cannot_be_written_leaves_no_record_and_a_nonzero_exit(self) -> None:
        for name in SIDE:
            with self.subTest(name):
                code, runs, _ = self.execute(name, broken="record.json")
                self.assertIsInstance(code, int, code)
                self.assertNotEqual(0, code)
                self.assertEqual([], sorted(runs.rglob("record.json*")))

    def test_a_line_that_cannot_be_printed_gives_a_failing_record_and_a_nonzero_exit(self) -> None:
        for name in SIDE:
            with self.subTest(name):
                code, runs, _ = self.execute(name, out=Broken())
                self.assertIsInstance(code, int, code)
                self.assertNotEqual(0, code)
                self.assertEqual("fail", self.stored(runs)["outcome"])

    def test_a_file_that_is_reported_written_but_is_not_in_the_folder_or_cannot_be_read_back_gives_a_failing_record_and_no_file_that_says_pass(self) -> None:
        for name, side in SIDE.items():
            for target in sorted(side | {"log.txt", "retention.json"}):
                for how in ("dropped", "unreadable"):
                    with self.subTest(runner=name, file=target, how=how):
                        code, runs, _ = self.execute(name, dropped=target if how == "dropped" else None, unreadable=target if how == "unreadable" else None)
                        self.assertIsInstance(code, int, code)
                        self.assertNotEqual(0, code)
                        self.assertEqual("fail", self.stored(runs)["outcome"])
                        self.assertEqual([], self.claims_pass(runs))

    def test_a_script_that_is_cut_short_in_the_folder_gives_a_failing_record(self) -> None:
        for file, name in SCRIPTS.items():
            with self.subTest(name):
                real = data_cache.write_new

                def cut(path: Path, text: str, mode: int = 0o644, file: str = file, real: Any = real) -> None:
                    real(path, text[: len(text) // 2] if path.name == file else text, mode)

                with mock.patch.object(data_cache, "write_new", cut):
                    code, runs, _ = self.execute(name)
                self.assertIsInstance(code, int, code)
                self.assertNotEqual(0, code)
                self.assertEqual("fail", self.stored(runs)["outcome"])

    def test_a_run_that_made_no_observation_gives_a_failing_record_that_names_it_and_a_nonzero_exit(self) -> None:
        for name in SIDE:
            with self.subTest(name):
                code, runs, _ = self.execute(name, observes=False)
                self.assertIsInstance(code, int, code)
                self.assertNotEqual(0, code)
                stored = self.stored(runs)
                self.assertEqual("fail", stored["outcome"])
                self.assertEqual([False], [item["passed"] for item in stored["observations"] if item["case"] == "the run made an observation"])
                self.assertEqual([], self.claims_pass(runs))

    def test_a_line_that_cannot_be_printed_and_a_rewrite_that_fails_leave_no_file_that_says_pass(self) -> None:
        for name in SIDE:
            for again in ("record.json", "retention.json"):
                with self.subTest(runner=name, again=again):
                    code, runs, _ = self.execute(name, out=Broken(), again=again)
                    self.assertEqual(1, code)
                    self.assertEqual([], self.claims_pass(runs))
