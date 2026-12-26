"""A stop signal (SIGINT, SIGTERM or SIGHUP) ends an end-to-end run the same way everywhere: no further command starts, the cleanup runs once with its signals
held, and the saved record says interrupted, never pass. No record path is printed for a rewrite that failed.

Each case that sends a real signal runs in a process of its own, so a signal that is not handled ends that process and never the test run. The runners stay
untracked, so each of their tests skips when the runner is not on this machine. No Docker runs: the steps of a run are stand-ins, and the commands are small
shell commands through the project's launcher. The runners that start a Spark one-off in the one Spark slot (``SLOT_RUNNERS``) run their real cleanup
against Docker, so their cases are in ``tests/slow/test_stop_rule_docker.py``, where Docker's own read-back judges the cleanup.

Failure modes covered here:

- SIGTERM or SIGHUP ended a runner's process with no cleanup and no record, and Ctrl-C ended it with no record.
- A command started after a stop, because something took the exception that the stop raised.
- A stop during the cleanup cut the cleanup short, or refused its commands.
- A SIGTERM that came after the handlers were put back and before the signals were unblocked ended the process with a pass on disk.
- A record that could not be written again after a stop was announced with its path, and a streaming run then left its containers running.
- A runner's cleanup ran outside the signal guard.
"""

from __future__ import annotations

import ast
import contextlib
import io
import signal
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import FrameType
from typing import Any
from unittest import mock

from tests.e2e import run_record
from tests.e2e.run_record import ROOT, Record
from tests.fast import run_save
from tests.fast.stop_rule_children import FAST_CASES, KINDS, RUNNER_BODY, RUNNERS, SLOT_RUNNERS, ChildRuns, present

CLEANED = (
    "bronze_clinical_lab",
    "bronze_host",
    "catalog_proof",
    "gold_dimensions",
    "signal_profile",
    "silver_cases",
    "silver_hypotension",
    "silver_labels",
    "silver_patient_split",
    "silver_reconcile",
    "silver_signals",
)
CLEANUP_CALLS = frozenset({"clean_local", "clean_up", "delete_reference", "finish", "record_end", "remove_project", "run_cleanup"})

STREAM_BODY = """
from tests.fast import proven_gate, run_registry
from tests.fast.runner_import import import_runner

module = import_runner("stream_features")
kind = getattr(signal, os.environ["STOP_KIND"])


def stopped(*_args, **_kwargs):
    os.kill(os.getpid(), kind)
    for _ in range(100000):
        pass
    (root / "went_on").write_text("yes")
    raise AssertionError("the run went on after the stop")


def no_command(*_args, **_kwargs):
    raise AssertionError("no command runs in this test")


patches = [mock.patch.object(run_record, "ROOT", root), mock.patch.object(run_save, "ROOT", root), mock.patch.object(module, "ROOT", root)]
patches.append(mock.patch.object(module, "EVIDENCE_RUNS", root / "runs"))
for name, stand_in in (
    ("recorded_state", lambda *_: ("a" * 40, "b" * 64)),
    ("free_memory_bytes", lambda: 10**12),
    ("fill_landed_cache", stopped),
):
    patches.append(mock.patch.object(module, name, stand_in))
# Every command of the registry starts through the gate's one launcher: none runs here.
patches.append(mock.patch.object(proven_gate, "run_command", no_command))
# The clean-start listing of Docker is stood in: it reaches no engine.
patches.append(mock.patch.object(run_registry, "names_unused", lambda *_: True))
with contextlib.ExitStack() as stack:
    for patch in patches:
        stack.enter_context(patch)
    sys.exit(module.main([]))
"""

HOST_STREAM_BODY = """
from tests.fast.runner_import import import_runner

module = import_runner("stream_host")
kind = getattr(signal, os.environ["STOP_KIND"])
every_release_case = frozenset(range(1, 6389))


def stopped(*_args, **_kwargs):
    os.kill(os.getpid(), kind)
    for _ in range(100000):
        pass
    (root / "went_on").write_text("yes")
    raise AssertionError("the run went on after the stop")


patches = [mock.patch.object(run_record, "ROOT", root), mock.patch.object(run_save, "ROOT", root), mock.patch.object(module, "read_source_manifest", stopped)]
patches.append(mock.patch.object(module, "EVIDENCE_ROOT", root / "runs"))
patches.append(mock.patch.object(module, "fill_landed_cache", lambda *_a: {"clinical_data.csv": root / "clinical_data.csv"}))
patches.append(mock.patch.object(module, "clinical_for_check", lambda table, _work: table))
patches.append(mock.patch.object(run_data, "pinned_cases", lambda _path: (every_release_case, every_release_case)))
from tests.fast import run_registry

# The clean-start listing of the host's Docker is stood in: it reaches no engine.
patches.append(mock.patch.object(run_registry, "names_unused", lambda *_: True))
with contextlib.ExitStack() as stack:
    for patch in patches:
        stack.enter_context(patch)
    sys.exit(run_save.sealed_exit(lambda: module.main(["--landed-cache", str(root / "landed")]), final=True))
"""

HOST_COMMAND_BODY = HOST_STREAM_BODY.replace(
    "def stopped(*_args, **_kwargs):\n    os.kill(os.getpid(), kind)\n    for _ in range(100000):\n        pass\n",
    "def stopped(*_args, **_kwargs):\n    run_command('/bin/sh', ['-c', f'kill -{int(kind)} {os.getpid()}; sleep 40; : > {root}/waited'], timeout=90)\n",
)

REFUSAL_BODY = """
def run():
    record = control()

    def steps():
        try:
            try:
                # The signal comes once the run waits for the command: one that comes while the command is created ends it at once.
                shell(f"sleep 2; kill -TERM {os.getpid()}; sleep 1; : > {root}/finished")
                (root / "returned").write_text("yes")
            except BaseException:
                (root / "swallowed").write_text("yes")
            shell(f": > {root}/after")
        finally:
            with run_save.finalization():
                shell(f": > {root}/cleanup")

    with contextlib.suppress(KeyboardInterrupt):
        steps()
    return run_save.save_run(record, [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""

CLEANUP_BODY = """
def run():
    record = control()
    with contextlib.suppress(KeyboardInterrupt):
        with run_save.finalization():
            shell(f"kill -HUP {os.getpid()}; sleep 1; : > {root}/first")
            shell(f": > {root}/second")
    return run_save.save_run(record, [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""

UNMASK_BODY = """
mode = sys.argv[2]
signal.signal(signal.SIGTERM, signal.SIG_DFL)
real = signal.pthread_sigmask
sent = []


def before_unmask(how, mask):
    if how == signal.SIG_SETMASK and not sent and list(root.rglob("record.json")):
        sent.append(True)
        signal.raise_signal(signal.SIGTERM)
    return real(how, mask)


def run():
    return run_save.save_run(control(), [], {}, runs=root / "runs", echo=False)


with mock.patch.object(signal, "pthread_sigmask", side_effect=before_unmask):
    sys.exit(run_save.sealed_exit(run) if mode == "rule" else run())
"""

LAST_LOOK_BODY = """
def run():
    return run_save.save_run(control(), [], {}, runs=root / "runs", echo=False)


code = run_save.sealed_exit(run, final=True)
signal.raise_signal(signal.SIGTERM)
signal.raise_signal(signal.SIGHUP)
sys.exit(code)
"""


class Children(ChildRuns):
    def test_each_runner_whose_run_cleans_the_spark_slot_has_its_case_in_the_slow_group(self) -> None:
        """A ``SlotRun`` ends with Docker commands, which only the slow group's read-back judges: a case of one in the fast group passes with no engine."""
        there = [name for name in RUNNERS if present(name)]
        slot = {name for name in there if "SlotRun(" in (ROOT / "tests" / "e2e" / f"{name}.py").read_text()}
        self.assertEqual(slot, SLOT_RUNNERS & set(there))

    def test_a_stop_during_the_steps_of_any_runner_is_cleaned_up_and_saved_as_interrupted(self) -> None:
        for name, kind in FAST_CASES:
            if not present(name):
                continue
            with self.subTest(runner=name, signal=kind):
                root, done = self.child(RUNNER_BODY, name, STOP_KIND=kind)
                if done.returncode != 1:
                    self.fail("the runner did not end with exit status 1 after its stop")
                if self.saved(root) != ["blocked: interrupted"]:
                    self.fail("the saved record does not say interrupted")
                self.assertFalse((root / "went_on").exists())

    def test_a_stop_during_the_steps_of_a_streaming_run_is_cleaned_up_and_saved_as_interrupted(self) -> None:
        cases = [(name, body, kind) for name, body in (("stream_features", STREAM_BODY), ("stream_host", HOST_STREAM_BODY)) for kind in KINDS]
        for name, body, kind in cases:
            if not present(name):
                continue
            with self.subTest(runner=name, signal=kind):
                root, done = self.child(body, STOP_KIND=kind)
                self.assertNotEqual(0, done.returncode, done.stderr[-2000:])
                self.assertEqual(["blocked: interrupted"], self.saved(root), f"exit {done.returncode}\n{done.stderr[-2000:]}")
                self.assertFalse((root / "went_on").exists())

    def test_a_stop_ends_a_running_command_of_the_host_streaming_run_at_once(self) -> None:
        if not present("stream_host"):
            self.skipTest("the temporary runner is not on this machine")
        # The command would sleep for 40 seconds and then leave the mark, so a missing mark shows an ended wait, however long the child's start takes.
        root, done = self.child(HOST_COMMAND_BODY, STOP_KIND="SIGTERM")
        self.assertEqual((False, ["blocked: interrupted"]), ((root / "waited").exists(), self.saved(root)), done.stderr[-2000:])

    def test_a_command_that_runs_finishes_and_none_starts_after_a_stop_save_the_cleanup(self) -> None:
        root, done = self.child(REFUSAL_BODY)
        self.assertEqual(1, done.returncode, done.stderr[-2000:])
        found = {name: (root / name).exists() for name in ("finished", "returned", "swallowed", "after", "cleanup")}
        self.assertEqual({"finished": True, "returned": False, "swallowed": True, "after": False, "cleanup": True}, found, done.stderr[-2000:])
        self.assertEqual(["blocked: interrupted"], self.saved(root))

    def test_a_stop_during_the_cleanup_lets_every_cleanup_command_run(self) -> None:
        root, done = self.child(CLEANUP_BODY)
        self.assertEqual(1, done.returncode, done.stderr[-2000:])
        self.assertEqual((True, True), ((root / "first").exists(), (root / "second").exists()), done.stderr[-2000:])
        self.assertEqual(["blocked: interrupted"], self.saved(root))

    def test_a_signal_just_before_the_unblock_never_leaves_a_pass(self) -> None:
        for mode, code in (("plain", -signal.SIGTERM), ("rule", 1)):
            with self.subTest(mode=mode):
                root, done = self.child(UNMASK_BODY, mode)
                outcomes = self.saved(root)
                if done.returncode == 0:
                    self.fail(f"the process ended with 0 and {outcomes}")
                self.assertEqual((code, ["blocked: interrupted"]), (done.returncode, outcomes), done.stderr[-2000:])

    def test_after_the_last_look_of_a_runner_no_signal_can_end_its_process_beside_a_pass(self) -> None:
        root, done = self.child(LAST_LOOK_BODY)
        self.assertEqual((0, ["pass"]), (done.returncode, self.saved(root)), done.stderr[-2000:])


class FixedFailureText(unittest.TestCase):
    def test_the_failure_of_a_runner_stop_case_holds_no_text_of_the_child_and_no_exit_status(self) -> None:
        marker = "synthetic child diagnostic"
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        done = subprocess.CompletedProcess([], 7919, "", marker)
        with (
            mock.patch("tests.fast.test_stop_rule.FAST_CASES", [("synthetic-runner", "SIGINT")]),
            mock.patch("tests.fast.test_stop_rule.present", return_value=True),
            mock.patch.object(Children, "child", return_value=(root, done)),
        ):
            result = unittest.TestResult()
            Children("test_a_stop_during_the_steps_of_any_runner_is_cleaned_up_and_saved_as_interrupted").run(result)
        text = "".join(text for _, text in result.failures + result.errors)
        self.assertFalse(result.wasSuccessful())
        self.assertNotIn(marker, text)
        self.assertNotIn("7919", text)


class Delivered(BaseException):
    """The handler that was there before the run got the signal."""


def delivered(_number: int, _frame: FrameType | None) -> None:
    raise Delivered


@contextlib.contextmanager
def signal_at_restore(kind: int) -> Any:
    """Send ``kind`` once, right after the handler of the test is put back, which is after the record is saved."""
    real = signal.signal
    previous = real(kind, delivered)
    sent: list[bool] = []

    def restore(number: int, handler: Any) -> Any:
        old = real(number, handler)
        if number == kind and handler is delivered and not sent:
            sent.append(True)
            signal.raise_signal(kind)
        return old

    try:
        with mock.patch.object(signal, "signal", side_effect=restore):
            yield
    finally:
        real(kind, previous)


def failing_blocked_write() -> Any:
    real = run_save.write_text

    def write(path: Path, text: str) -> None:
        if path.name == "record.json.part" and '"outcome": "blocked:' in text:
            raise OSError("planted write failure")
        real(path, text)

    return mock.patch.object(run_save, "write_text", side_effect=write)


class FailedRewrite(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stop_rewrite_")))

    def run_to_the_stop(self, run: Any, handed_on: tuple[type[BaseException], ...] = ()) -> tuple[str, str, bool]:
        printed, errors, raised = io.StringIO(), io.StringIO(), False
        passed_on: tuple[type[BaseException], ...] = (Delivered, KeyboardInterrupt, *handed_on)
        with (
            mock.patch.object(run_record, "ROOT", self.root),
            mock.patch.object(run_save, "ROOT", self.root),
            contextlib.redirect_stdout(printed),
            contextlib.redirect_stderr(errors),
            signal_at_restore(signal.SIGTERM),
            failing_blocked_write(),
        ):
            try:
                run()
            except passed_on:
                raised = True
        return printed.getvalue(), errors.getvalue(), raised

    def test_no_record_path_is_printed_for_a_blocked_record_that_cannot_be_written(self) -> None:
        record = Record(feature="a trial run", slug="trial", rerun="none")
        record.expect("a step", "control", "it holds", "it held", True)
        printed, errors, raised = self.run_to_the_stop(lambda: run_save.save_run(record, [], {}, runs=self.root / "runs"))
        self.assertTrue(raised)
        self.assertNotIn("blocked: interrupted: record in", printed)
        self.assertIn("there is no record", errors)
        self.assertEqual([], list(self.root.rglob("record.json")))


def outside_the_guard(source: str) -> list[str]:
    """Each ``finally`` that removes what a run made and does not start by holding the signals (``with finalization():``)."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Try) or not node.finalbody:
            continue
        calls = {
            item.func.attr if isinstance(item.func, ast.Attribute) else getattr(item.func, "id", "")
            for statement in node.finalbody
            for item in ast.walk(statement)
            if isinstance(item, ast.Call)
        }
        first = node.finalbody[0]
        held = isinstance(first, ast.With) and ast.unparse(first.items[0].context_expr).startswith("finalization(")
        if calls & CLEANUP_CALLS and not (held and len(node.finalbody) == 1):
            found.append(f"line {node.finalbody[0].lineno}: a cleanup that a stop can cut short")
    return found


class HeldCleanups(unittest.TestCase):
    def test_the_check_finds_a_cleanup_outside_the_guard(self) -> None:
        self.assertTrue(outside_the_guard("try:\n    pass\nfinally:\n    remove_project(project)\n"))
        self.assertTrue(outside_the_guard("try:\n    pass\nfinally:\n    with finalization():\n        pass\n    finish(run)\n"))
        self.assertEqual([], outside_the_guard("try:\n    pass\nfinally:\n    with finalization():\n        remove_project(project)\n"))

    def test_every_runner_removes_what_it_made_with_the_signals_held(self) -> None:
        sources = {name: (ROOT / "tests" / "e2e" / f"{name}.py").read_text() for name in CLEANED if present(name)}
        self.assertEqual({}, {name: hits for name, source in sources.items() if (hits := outside_the_guard(source))})


if __name__ == "__main__":
    unittest.main()
