"""The configured launch of the Gold job supplies the terminal row of the result table (lead rule E9.9, Dec 9 2026): the runner starts the job module itself
(``python -m spark.jobs.gold_dimensions``), so a job that succeeded must end its reply with the row of status 0 and a failure with its own row. Spark and
Nessie are stand-ins; the synthetic executor returns a fixed product."""

from __future__ import annotations

import contextlib
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts import held_output, results
from scripts.process import run_bytes
from scripts.reply_reader import Pass, Refused, process_reply
from spark.jobs import gold_dimensions

ROOT = Path(__file__).resolve().parents[2]
ARGUMENTS = ["verify", "--branch", "synthetic_branch"]
PRODUCT = {"branch": "synthetic_branch", "snapshot_id": 7}
LINE = 'RESULT {"branch": "synthetic_branch", "snapshot_id": 7}\n'


def reply_of(main: object, arguments: list[str]) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        status = main(arguments)  # type: ignore[operator]
    return status, out.getvalue(), err.getvalue()


class GoldLaunchReplyTest(unittest.TestCase):
    def test_a_successful_job_ends_with_the_row_of_status_zero_and_the_runner_reads_a_pass(self) -> None:
        with mock.patch.object(gold_dimensions, "execute", return_value=PRODUCT):
            status, out, err = reply_of(gold_dimensions.main, ARGUMENTS)
        self.assertEqual((0, LINE, results.line("exited_0")), (status, out, err))
        self.assertEqual(Pass(LINE, "exited_0"), process_reply(out, err, status))

    def test_the_boundary_nests_inside_the_launcher_with_one_terminal_row(self) -> None:
        with mock.patch.object(gold_dimensions, "execute", return_value=PRODUCT):
            status, out, err = reply_of(lambda arguments: held_output.run_held(lambda: gold_dimensions.main(arguments)), ARGUMENTS)
        self.assertEqual(Pass(LINE, "exited_0"), process_reply(out, err, status))

    def test_a_failed_job_ends_with_its_own_row_and_no_product(self) -> None:
        with mock.patch.object(gold_dimensions, "execute", side_effect=RuntimeError("synthetic")):
            status, out, err = reply_of(gold_dimensions.main, ARGUMENTS)
        self.assertEqual("", out)
        self.assertNotEqual(0, status)
        self.assertIsInstance(process_reply(out, err, status), Refused)

    def test_the_real_command_line_with_no_settings_ends_with_one_row_of_its_status(self) -> None:
        environment = {key: value for key, value in os.environ.items() if not key.startswith(("NESSIE", "AWS", "SPARK", "JOB_"))}
        environment.update(
            {"AWS_PROFILE": "no-such-profile", "AWS_CONFIG_FILE": os.devnull, "AWS_SHARED_CREDENTIALS_FILE": os.devnull, "PYTHONPATH": str(ROOT)}
        )
        with tempfile.TemporaryDirectory() as folder:
            done = run_bytes(sys.executable, ["-m", "spark.jobs.gold_dimensions", *ARGUMENTS], env=environment, cwd=Path(folder), timeout=120)
        verdict = process_reply(done.stdout, done.stderr, done.returncode)
        self.assertIsInstance(verdict, Refused)


if __name__ == "__main__":
    unittest.main()
