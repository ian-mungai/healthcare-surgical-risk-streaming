"""The job modules that a runner starts directly (``python -m spark.jobs.<job>``, without ``spark.launcher``) end their reply with the one row of the result
table that the reader requires (lead rule E9.9, Dec 9 2026), as the Gold job does (``tests/fast/test_gold_launch_reply.py``): a job that succeeded ends with
the row of status 0 beside its product, and a job that failed ends with its own row and no product. The job's own work is a stand-in."""

from __future__ import annotations

import contextlib
import functools
import importlib
import io
import os
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from scripts import held_output
from scripts.process import run_bytes
from scripts.reply_reader import Pass, Refused, process_reply

ROOT = Path(__file__).resolve().parents[2]
# The jobs that a runner of ``tests/e2e`` starts with ``-m spark.jobs.<job>``, and the name of the function in each that does the job's work.
DIRECT_JOBS = {
    "gold_dimensions": "run",
    "silver_cases": "run",
    "patient_split": "run",
    "silver_labels": "run",
    "silver_signals": "run",
    "signal_profile": "run",
    "bronze_clinical_lab": "run",
    "silver_hypotension": "run",
    "silver_reconcile": "run",
    "bronze_decode": "command",
}
LINE = 'RESULT {"synthetic": 1}\n'


def job(name: str) -> ModuleType:
    return importlib.import_module(f"spark.jobs.{name}")


def reply_of(main: Callable[[], object]) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        status = main()
    return status if isinstance(status, int) else -1, out.getvalue(), err.getvalue()


def succeeds(*_: Any, **__: Any) -> int:
    sys.stdout.write(LINE)
    return 0


def fails(*_: Any, **__: Any) -> int:
    sys.stdout.write(LINE)
    sys.stderr.write("synthetic library note\n")
    return 1


class DirectJobReplies(unittest.TestCase):
    def test_a_job_that_succeeded_ends_with_the_row_of_status_zero_beside_its_product(self) -> None:
        for name, work in DIRECT_JOBS.items():
            with self.subTest(job=name):
                module = job(name)
                with mock.patch.object(module, work, succeeds, create=True):
                    status, out, err = reply_of(functools.partial(module.main, []))
                self.assertEqual(Pass(LINE, "exited_0"), process_reply(out, err, status))

    def test_a_job_that_failed_ends_with_one_row_of_its_status_and_no_product(self) -> None:
        for name, work in DIRECT_JOBS.items():
            with self.subTest(job=name):
                module = job(name)
                with mock.patch.object(module, work, fails, create=True):
                    status, out, err = reply_of(functools.partial(module.main, []))
                self.assertEqual(Refused("exited_1"), process_reply(out, err, status))

    def test_inside_the_launcher_the_reply_still_has_one_terminal_row(self) -> None:
        for name, work in DIRECT_JOBS.items():
            with self.subTest(job=name):
                module = job(name)
                with mock.patch.object(module, work, succeeds, create=True):
                    status, out, err = reply_of(functools.partial(held_output.run_held, functools.partial(module.main, [])))
                self.assertEqual(Pass(LINE, "exited_0"), process_reply(out, err, status))

    def test_the_real_command_line_with_no_settings_ends_with_one_row_of_its_status(self) -> None:
        environment = {key: value for key, value in os.environ.items() if not key.startswith(("NESSIE", "AWS", "SPARK", "JOB_"))}
        environment.update(
            {"AWS_PROFILE": "no-such-profile", "AWS_CONFIG_FILE": os.devnull, "AWS_SHARED_CREDENTIALS_FILE": os.devnull, "PYTHONPATH": str(ROOT)}
        )
        for name in DIRECT_JOBS:
            with self.subTest(job=name), tempfile.TemporaryDirectory() as folder:
                done = run_bytes(sys.executable, ["-m", f"spark.jobs.{name}"], env=environment, cwd=Path(folder), timeout=120)
                self.assertIsInstance(process_reply(done.stdout, done.stderr, done.returncode), Refused)


if __name__ == "__main__":
    unittest.main()
