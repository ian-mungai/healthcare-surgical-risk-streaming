"""Offline cases of the one verdict of a minimal run (``tests.fast.run_minimal``): a stop that a worker thread takes after the verdict is formed and before it
is saved, and a verdict that cannot be printed. Each run saves into a temporary folder; no case needs Docker, a server or AWS."""

from __future__ import annotations

import errno
import io
import json
import signal
import sys
import textwrap
import threading
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.process import run_command
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import run_minimal, run_registry, run_save
from tests.fast.test_run_minimal import MinimalCase, held, new_record, noted, read_run

WAIT_SECONDS = 10


class Worker:
    """A thread that is started during the steps, so it inherits no blocked signal. When asked, it takes a real stop signal itself."""

    def __init__(self, number: signal.Signals = signal.SIGTERM) -> None:
        self.number = number
        self.ask = threading.Event()
        self.took = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self) -> None:
        if self.ask.wait(WAIT_SECONDS):
            signal.pthread_kill(threading.get_ident(), self.number)
            self.took.set()

    def stop_now(self) -> None:
        if not self.ask.is_set():
            self.ask.set()
            if not self.took.wait(WAIT_SECONDS):
                raise AssertionError("the worker took no signal")


class WorkerThreadStops(MinimalCase):
    def during(self, target: Any, name: str, number: signal.Signals) -> None:
        """A run whose worker takes ``number`` when the save first calls ``target.name``."""
        worker = Worker(number)
        real: Callable[..., Any] = getattr(target, name)

        def with_a_stop(*arguments: Any) -> Any:
            worker.stop_now()
            return real(*arguments)

        def steps(run: run_minimal.MinimalRun) -> None:
            held(run)
            worker.thread.start()

        with mock.patch.object(target, name, with_a_stop):
            ran = self.run_it(steps)
        worker.thread.join(WAIT_SECONDS)
        self.assertEqual("blocked: interrupted", ran.saved["outcome"], ran.console)
        self.assertEqual(1, ran.code, ran.console)
        self.assertEqual(1, ran.console.count(": record in "), ran.console)
        self.assertNotIn("pass: record in ", ran.console)

    def test_a_stop_that_a_worker_takes_while_the_attachments_are_written_blocks_the_verdict(self) -> None:
        for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            with self.subTest(number=number):
                self.during(run_save, "write_text", number)

    def test_a_stop_that_a_worker_takes_while_the_saved_files_are_read_back_blocks_the_verdict(self) -> None:
        self.during(run_save, "read_back", signal.SIGTERM)

    def test_a_real_process_never_saves_prints_or_exits_a_pass_after_a_worker_took_a_stop(self) -> None:
        code, outcome, output = self.real_process("run_save.write_text")
        self.assertEqual("blocked: interrupted", outcome, output)
        self.assertEqual(1, code, output)
        self.assertIn("blocked: interrupted: record in ", output)
        self.assertNotIn("pass: record in ", output)

    def test_a_stop_after_the_last_check_of_a_real_process_changes_neither_its_record_nor_its_exit_code(self) -> None:
        code, outcome, output = self.real_process("run_record.Record.write_record")
        self.assertEqual(("pass", 0), (outcome, code), output)
        self.assertIn("pass: record in ", output)

    def real_process(self, hooked: str) -> tuple[int, str, str]:
        """A runner's own process (``sealed_exit`` with ``final``) whose worker takes a real SIGTERM when the save first calls ``hooked``: its exit code, its
        saved outcome and its output."""
        program = textwrap.dedent(
            """
            import signal, sys, threading
            from pathlib import Path
            from tests.e2e import run_record
            from tests.fast import run_data, run_minimal, run_save
            runs = Path(sys.argv[1])
            run_record.ROOT = runs
            record = run_minimal.MinimalRecord(feature="a proof", slug="catalog_proof", rerun="rerun it", sources=(Path(sys.argv[2]),))
            run_data.admit_no_case_tables(record)
            run = run_minimal.MinimalRun(record, runs)
            ask, took = threading.Event(), threading.Event()

            def take():
                if ask.wait(10):
                    signal.pthread_kill(threading.get_ident(), signal.SIGTERM)
                    took.set()

            owner, name = {"run_save.write_text": (run_save, "write_text"), "run_record.Record.write_record": (run_record.Record, "write_record")}[sys.argv[3]]
            real = getattr(owner, name)

            def with_a_stop(*arguments):
                ask.set()
                took.wait(10)
                return real(*arguments)

            setattr(owner, name, with_a_stop)

            def steps():
                run.record.check("the case", "control", "it holds", True)
                threading.Thread(target=take, daemon=True).start()

            main = lambda: run_minimal.minimal_run(run, steps, lambda done: None, lambda: True)
            sys.exit(run_save.sealed_exit(main, final=True))
            """
        )
        fixed = self.runs / "texts.py"
        fixed.write_text('TEXTS = ("a proof", "rerun it", "the case", "control", "it holds")\n')
        runs = self.runs / "runs"
        runs.mkdir()
        ran = run_command(sys.executable, ["-c", program, str(runs), str(fixed), hooked], cwd=ROOT, timeout=120)
        (folder,) = runs.iterdir()
        return ran.returncode, read_run(folder)["outcome"], ran.stdout + ran.stderr


def full_disk_for(name: str, at: int) -> Callable[[Path, dict[str, object]], None]:
    """An ``append_line`` that finds the disk full from the ``at``th line of the file ``name`` on."""
    real = run_registry.append_line
    lines: list[object] = []

    def append(path: Path, document: dict[str, object]) -> None:
        if path.name == name:
            lines.append(document)
            if len(lines) >= at:
                raise OSError(errno.ENOSPC, "No space left on device")
        real(path, document)

    return append


class UnwrittenJournal(MinimalCase):
    """The first teardown step that cannot be written to the journal ends the teardown: no later step starts, and the record is settled as failed."""

    def run_with_a_full_disk(self, at: int, leftover: bool = False) -> tuple[list[str], Any]:
        done: list[str] = []

        def steps(run: run_minimal.MinimalRun) -> None:
            held(run)
            if leftover:
                # Cleanups that the run registered and did not run: the end of the run takes them, the last registered first.
                controller = run_save.STOPS[0]
                controller.cleanups.extend([run_save.Cleanup(lambda: noted(done, "earlier")), run_save.Cleanup(lambda: noted(done, "later"))])

        def teardown(run: run_minimal.MinimalRun, journaled: run_minimal.Teardown) -> None:
            journaled.check("restore", lambda: noted(done, "restore"))
            journaled.remove("remove the containers", lambda: noted(done, "remove"))
            journaled.check("restore", lambda: noted(done, "restore again"))

        with mock.patch.object(run_registry, "append_line", full_disk_for(run_registry.JOURNAL_FILE, at)):
            ran = self.run_it(steps, teardown, read_back=lambda: noted(done, "read back"))
        return done, ran

    def test_no_step_starts_after_the_first_journal_write_that_fails(self) -> None:
        for at, taken in ((1, ["restore"]), (2, ["restore", "remove"])):
            with self.subTest(at=at):
                done, ran = self.run_with_a_full_disk(at)
                self.assertEqual(taken, done)
                self.assertEqual("fail", ran.saved["outcome"], ran.console)
                self.assertEqual(1, ran.code)
                self.assertEqual(run_minimal.LEFT, ran.saved["cleanup"])
                failing = [item["case"] for item in ran.saved["observations"] if not item["passed"]]
                self.assertIn(run_minimal.JOURNAL_STEP, failing)
                self.assertNotIn("pass: record in ", ran.console)

    def test_no_registered_cleanup_runs_after_a_journal_write_that_fails_and_the_end_is_reached(self) -> None:
        def never_ended(*_: Any) -> None:
            raise AssertionError("the end of the run did not come within its deadline")

        self.addCleanup(signal.signal, signal.SIGALRM, signal.signal(signal.SIGALRM, never_ended))
        self.addCleanup(signal.alarm, 0)
        signal.alarm(WAIT_SECONDS)
        done, ran = self.run_with_a_full_disk(1, leftover=True)
        signal.alarm(0)
        self.assertEqual(["later"], done)
        self.assertEqual("fail", ran.saved["outcome"], ran.console)
        self.assertEqual(run_minimal.LEFT, ran.saved["cleanup"])


class BrokenOutput(io.StringIO):
    def write(self, text: str) -> int:
        raise BrokenPipeError


class Unprinted(MinimalCase):
    def run_with_stdout(self, stdout: Any) -> tuple[int, dict[str, Any], Path]:
        run = run_minimal.MinimalRun(new_record(), self.runs)
        with mock.patch.object(run_record, "ROOT", self.runs), mock.patch.object(sys, "stdout", stdout):
            code = run_minimal.minimal_run(run, lambda: held(run), lambda done: None, lambda: True)
        if run.folder is None:
            raise AssertionError("the run made no folder")
        return code, read_run(run.folder), run.folder

    def test_a_verdict_that_cannot_be_printed_leaves_a_failing_record_and_label(self) -> None:
        closed = io.StringIO()
        closed.close()
        for name, stdout in (("a closed stream", closed), ("no stream", None), ("a broken pipe", BrokenOutput())):
            with self.subTest(name):
                code, saved, folder = self.run_with_stdout(stdout)
                self.assertEqual(1, code)
                self.assertEqual("fail", saved["outcome"])
                self.assertEqual([run_record.FAILED_END], [json.loads((folder / "retention.json").read_text())["end_condition"]])
                self.assertEqual(["the case", "run"], [item["case"] for item in saved["observations"] if item["case"] in ("the case", "run")])

    def test_a_real_process_with_its_standard_output_closed_saves_a_failing_record(self) -> None:
        program = textwrap.dedent(
            """
            import os, sys
            from pathlib import Path
            from tests.e2e import run_record
            from tests.fast import run_data, run_minimal, run_save
            runs = Path(sys.argv[1])
            run_record.ROOT = runs
            record = run_minimal.MinimalRecord(feature="a proof", slug="catalog_proof", rerun="rerun it", sources=(Path(sys.argv[2]),))
            run_data.admit_no_case_tables(record)
            run = run_minimal.MinimalRun(record, runs)

            def steps():
                run.record.check("the case", "control", "it holds", True)
                os.close(1)

            code = run_minimal.minimal_run(run, steps, lambda done: None, lambda: True)
            os._exit(code)
            """
        )
        fixed = self.runs / "texts.py"
        fixed.write_text('TEXTS = ("a proof", "rerun it", "the case", "control", "it holds")\n')
        runs = self.runs / "runs"
        runs.mkdir()
        ran = run_command(sys.executable, ["-c", program, str(runs), str(fixed)], cwd=ROOT, timeout=120)
        (folder,) = runs.iterdir()
        self.assertEqual("fail", read_run(folder)["outcome"], ran.stderr)
        self.assertEqual(1, ran.returncode, ran.stderr)


if __name__ == "__main__":
    unittest.main()
