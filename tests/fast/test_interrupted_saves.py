"""A run that is interrupted while it saves or prints its record never leaves a pass: the record and its label are settled as blocked first, and only then is
the signal handed on.

A real signal is sent to this process. Every case installs its own handler first, so that a signal that is handed on never ends the test run. No Docker runs.

Failure modes covered here:

- A SIGTERM during the last flush of the report left ``record.json`` saying pass: the Silver labels runner held the signal and raised it after the print.
- A SIGTERM during the publication of ``record.json`` left a pass in a run folder, and the signal was raised after the save.
- A signal that came during the cleanup of a run, before the save, was held by the runner and the record still said pass.
- A signal handed on before the record is settled ends the process with a pass on disk.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import json
import os
import signal
import tempfile
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import FrameType
from typing import Any
from unittest import mock

from tests.e2e import run_record
from tests.e2e.run_record import Record

KINDS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)


def setUpModule() -> None:
    """The shared save copies ``ROOT`` when it is first imported, and a record imports it only when it closes, so it is imported before a test moves it."""
    importlib.import_module("tests.fast.run_save")


class Handed:
    """The handler of the test: it notes each signal that is handed on and what the run folder said at that moment."""

    def __init__(self, runs: Path) -> None:
        self.runs = runs
        self.seen: list[tuple[int, list[str]]] = []

    def __call__(self, number: int, _frame: FrameType | None) -> None:
        self.seen.append((number, verdicts(self.runs)))


def verdicts(runs: Path) -> list[str]:
    """The outcome of each saved record and the end condition of each saved label under ``runs``."""
    found = [json.loads(path.read_text())["outcome"] for path in sorted(runs.rglob("record.json"))]
    return found + [json.loads(path.read_text())["end_condition"] for path in sorted(runs.rglob("retention.json"))]


BLOCKED = ["blocked: interrupted", run_record.FAILED_END]


@contextlib.contextmanager
def handled(handler: Any) -> Iterator[None]:
    previous = {number: signal.signal(number, handler) for number in KINDS}
    try:
        yield
    finally:
        for number, old in previous.items():
            signal.signal(number, old)


class InterruptedOutput(io.StringIO):
    """A standard output that sends ``kind`` to this process at the first flush after the outcome line."""

    def __init__(self, kind: int) -> None:
        super().__init__()
        self.kind, self.sent = kind, False

    def flush(self) -> None:
        if not self.sent and ": record in " in self.getvalue():
            self.sent = True
            os.kill(os.getpid(), self.kind)


def at_publish(kind: int, name: str = "record.json") -> Any:
    """An ``os.link`` that sends ``kind`` to this process just before the first link of ``name``, which gives a part file its name."""
    real = os.link
    sent: list[bool] = []

    def replace(source: Any, target: Any, **keywords: Any) -> None:
        if Path(target).name == name and not sent:
            sent.append(True)
            os.kill(os.getpid(), kind)
        real(source, target, **keywords)

    return mock.patch.object(os, "link", replace)


class RecordClose(unittest.TestCase):
    def run_close(self, kind: int, *, publish: bool, close: Callable[[Record], int] | None = None) -> tuple[Handed, int, str, Path]:
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="interrupted_"))).resolve()
        record = Record(feature="a trial run", slug="trial", rerun="none")
        record.expect("a passing step", "control", "it holds", "it held", True)
        handler = Handed(root / "runs")
        out = io.StringIO() if publish else InterruptedOutput(kind)
        sending = at_publish(kind) if publish else contextlib.nullcontext()
        with handled(handler), mock.patch.object(run_record, "ROOT", root), contextlib.redirect_stdout(out), sending:
            code = (close or (lambda item: item.close(["a log line"])))(record)
        return handler, code, out.getvalue(), root / "runs"

    def test_a_signal_at_the_publication_of_the_record_or_at_the_last_flush_is_saved_as_blocked_before_it_is_handed_on(self) -> None:
        for kind in KINDS:
            for publish in (True, False):
                with self.subTest(signal=kind.name, publish=publish):
                    handler, code, printed, runs = self.run_close(kind, publish=publish)
                    self.assertEqual(1, code)
                    self.assertEqual(BLOCKED, verdicts(runs))
                    self.assertEqual([(kind, BLOCKED)], handler.seen, "the signal is handed on once, after the record and the label say blocked")
                    self.assertIn("blocked: interrupted: record in", printed.splitlines()[-1])

    def test_close_after_is_settled_the_same_way(self) -> None:
        handler, code, _, runs = self.run_close(signal.SIGTERM, publish=True, close=lambda item: item.close_after(lambda: None, []))
        self.assertEqual((1, BLOCKED), (code, verdicts(runs)))
        self.assertEqual([(signal.SIGTERM, BLOCKED)], handler.seen)

    def test_the_default_interrupt_handler_raises_after_the_record_says_blocked(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="interrupted_default_"))).resolve()
        record = Record(feature="a trial run", slug="trial", rerun="none")
        record.expect("a passing step", "control", "it holds", "it held", True)
        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        self.addCleanup(signal.signal, signal.SIGINT, previous)
        out = InterruptedOutput(signal.SIGINT)
        with mock.patch.object(run_record, "ROOT", root), contextlib.redirect_stdout(out), self.assertRaises(KeyboardInterrupt):
            record.close([])
        self.assertEqual(BLOCKED, verdicts(root / "runs"))
        self.assertIs(signal.default_int_handler, signal.getsignal(signal.SIGINT))

    def test_the_handlers_are_put_back_after_a_save_with_no_signal(self) -> None:
        def sentinel(_number: int, _frame: FrameType | None) -> None:
            raise AssertionError("no signal is sent")

        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="interrupted_none_"))).resolve()
        record = Record(feature="a trial run", slug="trial", rerun="none")
        record.expect("a passing step", "control", "it holds", "it held", True)
        with handled(sentinel), mock.patch.object(run_record, "ROOT", root), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(0, record.close([]))
            self.assertEqual([sentinel] * len(KINDS), [signal.getsignal(number) for number in KINDS])


def first_restore(_handler: Any) -> bool:
    return True


def outer_restore(handler: Any) -> bool:
    """The restore of the handler that was there before the run: the test's own, or the default of SIGINT."""
    return isinstance(handler, Handed) or handler is signal.default_int_handler


WHEN = {"the first restore": first_restore, "the restore of the caller's handler": outer_restore}


def at_restore(root: Callable[[], Path], kind: int, when: Callable[[Any], bool], sent: list[int]) -> Any:
    """A ``signal.signal`` that sends ``kind`` to this process right after the first handler that ``when`` picks is put back once a record is saved."""
    real = signal.signal

    def restore(number: int, handler: Any) -> Any:
        previous = real(number, handler)
        if number in KINDS and not sent and when(handler) and list(root().rglob("record.json")):
            sent.append(number)
            signal.raise_signal(kind)
        return previous

    return mock.patch.object(signal, "signal", restore)


class DuringHandlerRestore(unittest.TestCase):
    """A signal that arrives while the handlers are put back, after the record says pass, is saved as blocked before it is handed on."""

    def saved_then_handed(self, kind: int, when: Callable[[Any], bool], root: Path, run: Callable[[], object]) -> None:
        handler = Handed(root)
        raised = False
        sent: list[int] = []
        with handled(handler), at_restore(lambda: root, kind, when, sent), contextlib.redirect_stdout(io.StringIO()) as out:
            try:
                run()
            except KeyboardInterrupt:
                raised = True
            except BaseException as error:
                if type(error).__name__ != "Terminated":
                    raise
                raised = True
        self.assertTrue(sent, "the signal was never sent")
        self.assertTrue(raised or handler.seen, "the signal was lost")
        self.assertEqual(BLOCKED, verdicts(root))
        self.assertEqual(BLOCKED, handler.seen[0][1] if handler.seen else BLOCKED, "handed on before the record said blocked")
        self.assertIn("blocked: interrupted: record in", out.getvalue().splitlines()[-1])

    def folder(self) -> Path:
        return Path(self.enterContext(tempfile.TemporaryDirectory(prefix="interrupted_restore_"))).resolve()

    def passing(self) -> Record:
        record = Record(feature="a trial run", slug="trial", rerun="none")
        record.expect("a passing step", "control", "it holds", "it held", True)
        return record

    def test_record_close(self) -> None:
        for kind in KINDS:
            for label, when in WHEN.items():
                with self.subTest(signal=kind.name, restore=label):
                    root = self.folder()
                    with mock.patch.object(run_record, "ROOT", root):
                        self.saved_then_handed(kind, when, root / "runs", lambda: self.passing().close([]))


if __name__ == "__main__":
    unittest.main()
