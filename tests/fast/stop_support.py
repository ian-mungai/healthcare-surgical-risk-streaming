"""The child processes of the stop tests: a signal that is not handled ends the child and never the test run."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from typing import Any

from scripts.process import run_command
from tests.e2e.run_record import ROOT
from tests.fast import data_cache

PRELUDE = """
import contextlib, json, os, signal, sys, threading, time
from pathlib import Path
from unittest import mock

from scripts import process
from scripts.process import run_command, run_discarding_output
from tests.e2e import run_record
from tests.e2e.run_record import Record
from tests.fast import run_data, run_save
from tests.fast.sealed_record import sealed_observed

run_data.CLASSES = {**run_data.CLASSES, "trial": run_data.Policy(run_data.SEALED, scanned=False)}
subprocess_popen = process.subprocess.Popen
root = Path(sys.argv[1])


def shell(script):
    run_command("/bin/sh", ["-c", script], timeout=60)


def control(slug="trial"):
    record = Record(feature=run_data.written("a trial run"), slug=slug, rerun=run_data.written("none"))
    record.expect(run_data.written("a step"), run_data.written("control"), run_data.written("it holds"), sealed_observed({"it held": True}), True)
    return record
"""


class Children(unittest.TestCase):
    def child(self, body: str, *arguments: str, **environment: str) -> tuple[Path, Any]:
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stop_rule_"))).resolve()
        script = root / "child.py"
        data_cache.write_text(script, textwrap.dedent(PRELUDE) + textwrap.dedent(body))
        env = {**os.environ, "PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1", **environment}
        done = run_command(sys.executable, [str(script), str(root), *arguments], cwd=ROOT, env=env, timeout=120)
        return root, done

    def saved(self, root: Path) -> list[str]:
        return [json.loads(path.read_text())["outcome"] for path in sorted((root / "runs").rglob("record.json"))]
