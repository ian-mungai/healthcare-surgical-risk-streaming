"""The child processes of the runner stop cases, shared by the fast group and the slow group.

A stop signal ends an end-to-end run the same way everywhere (``tests/fast/test_stop_rule.py``). Each case that sends a real signal runs in a process
of its own, so a signal that is not handled ends that process and never the test run. The runners that start a Spark one-off in the one Spark slot run
their real cleanup against Docker, so their cases run in the slow group on the VM (``tests/slow/test_stop_rule_docker.py``), where Docker's own
read-back judges the cleanup. The other cases of the runners run in the fast group.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from typing import Any

from scripts.process import run_command
from tests.e2e.run_record import ROOT

KINDS = ("SIGTERM", "SIGHUP", "SIGINT")
RUNNERS = (
    "silver_reconcile",
    "silver_patient_split",
    "silver_cases",
    "signal_profile",
    "silver_labels",
    "silver_signals",
    "silver_hypotension",
    "gold_dimensions",
    "catalog_proof",
    "fixed_sample",
)
# The runners that run as a ``SlotRun``: each ends its run with the cleanup of its container in the one Spark slot, which reads and removes it with Docker.
SLOT_RUNNERS = frozenset({"silver_cases", "signal_profile", "silver_signals", "silver_hypotension", "gold_dimensions", "catalog_proof"})
CASES = [(name, KINDS[index % 3]) for index, name in enumerate(RUNNERS)] + [("silver_reconcile", kind) for kind in KINDS[1:]]
FAST_CASES = [case for case in CASES if case[0] not in SLOT_RUNNERS]
DOCKER_CASES = [case for case in CASES if case[0] in SLOT_RUNNERS]

PRELUDE = """
import contextlib, json, os, signal, sys
from pathlib import Path
from unittest import mock

from scripts.process import run_command
from tests.e2e import run_record
from tests.e2e.run_record import Record
from tests.fast import run_data, run_save
from tests.fast.sealed_record import sealed_observed

run_data.CLASSES = {**run_data.CLASSES, "trial": run_data.Policy(run_data.SEALED, scanned=False)}
root = Path(sys.argv[1])


def shell(script):
    run_command("/bin/sh", ["-c", script], timeout=60)


def control():
    record = Record(feature=run_data.written("a trial run"), slug="trial", rerun=run_data.written("none"))
    record.expect(run_data.written("a step"), run_data.written("control"), run_data.written("it holds"), sealed_observed({"it held": True}), True)
    return record
"""

RUNNER_BODY = """
from tests.fast.runner_import import import_runner

module = import_runner(sys.argv[2])
sys.argv = [sys.argv[0]] + ([] if len(sys.argv) < 4 else [sys.argv[3]])
kind = getattr(signal, os.environ["STOP_KIND"])


def run(record, *args, **kwargs):
    # A runner of the minimal form gives its run, which holds the record.
    getattr(record, "record", record).expect("a step", "control", "it holds", "it held", True)
    os.kill(os.getpid(), kind)
    for _ in range(100000):
        pass
    (root / "went_on").write_text("yes")


patches = [mock.patch.object(run_record, "ROOT", root), mock.patch.object(run_save, "ROOT", root)]
patches += [mock.patch.object(module, "ROOT", root)] if hasattr(module, "ROOT") else []
patches += [mock.patch.object(module, name, run) for name in ("run_local", "run_cases") if hasattr(module, name)]
patches += [mock.patch.object(module, name, lambda *_a, **_k: ("revision", "tree")) for name in ("recorded_state", "checkout_state") if hasattr(module, name)]
patches += [mock.patch.object(module, "sealed_start", lambda: None)] if hasattr(module, "sealed_start") else []
# A development run passes the real development data check on a stand-in table whose development set holds every release case.
patches.append(mock.patch.object(run_data, "pinned_cases", lambda _path: (frozenset(range(1, 6389)), frozenset(range(1, 6389)))))
with contextlib.ExitStack() as stack:
    for patch in patches:
        stack.enter_context(patch)
    sys.exit(run_save.sealed_exit(module.main))
"""


def present(name: str) -> bool:
    return (ROOT / "tests" / "e2e" / f"{name}.py").is_file()


class ChildRuns(unittest.TestCase):
    def child(self, body: str, *arguments: str, **environment: str) -> tuple[Path, subprocess.CompletedProcess[str] | Any]:
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stop_rule_"))).resolve()
        script = root / "child.py"
        script.write_text(textwrap.dedent(PRELUDE) + textwrap.dedent(body))
        env = {**os.environ, "PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1", **environment}
        done = run_command(sys.executable, [str(script), str(root), *arguments], cwd=ROOT, env=env, timeout=120)
        return root, done

    def saved(self, root: Path) -> list[str]:
        return [json.loads(path.read_text())["outcome"] for path in sorted((root / "runs").rglob("record.json"))]
