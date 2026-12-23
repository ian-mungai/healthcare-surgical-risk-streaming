"""One table of malformed synthetic replies of the expectation library, fed to every caller that judges a reply.

Each shape breaks the success flag, the result body, the unexpected count or the observed rows. Every caller reads a reply only through
``spark.bronze.quality.read_reply``, so a broken field fails each check that reads it, in every caller alike: the Bronze clinical and laboratory job ends with
exit 1 and ``checks_failed``, a Silver label table raises the flag of each failed group, the Bronze signal job prints a result that names the failed check,
and the row-count helpers answer false. No shape raises. The library is a stand-in, so no Spark and no Great Expectations run here.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import json
import os
import unittest
from argparse import Namespace
from types import SimpleNamespace
from typing import Any
from unittest import mock

from spark.bronze import quality
from spark.bronze.checks import plan
from spark.bronze.commands import branch_report
from spark.bronze_clinical_lab_cli import ending
from spark.silver.label_checks import ICU
from spark.silver.label_frames import quality_flags
from tests.fast.fake_vitaldb import installed
from tests.fast.test_bronze_adapters import AdapterKeys, RecordingSession, adapter
from tests.fast.test_bronze_job_sequence import BRANCH, HASH, Harness
from tests.fast.test_check_replies import answered

with installed():
    bronze_decode = importlib.import_module("spark.jobs.bronze_decode")  # it imports the publisher's library when it loads

ROWS = 3
GOOD = {"unexpected_count": 0, "observed_value": ROWS}
# Each shape: the reply, whether it breaks the unexpected count and whether it breaks the observed rows.
SHAPES: dict[str, tuple[SimpleNamespace, bool, bool]] = {
    "no result": (SimpleNamespace(success=True), True, True),
    "result None": (SimpleNamespace(success=True, result=None), True, True),
    "result a list": (SimpleNamespace(success=True, result=[GOOD]), True, True),
    "success missing": (SimpleNamespace(result=GOOD), True, True),
    "success 'true'": (SimpleNamespace(success="true", result=GOOD), True, True),
    "success 1": (SimpleNamespace(success=1, result=GOOD), True, True),
    "count absent": (SimpleNamespace(success=True, result={"observed_value": ROWS}), True, False),
    "count 0.5": (SimpleNamespace(success=True, result={"unexpected_count": 0.5, "observed_value": 0.5}), True, True),
    "observed missing": (SimpleNamespace(success=True, result={"unexpected_count": 0}), False, True),
    "a good reply": (SimpleNamespace(success=True, result=GOOD), False, False),
}
SIGNAL_CHECKS = [check for check in plan() if (check.table, check.name) in (("numeric_observations", "key unique"), ("tracks", "rows at least 1"))]


class Session:
    catalog = SimpleNamespace(tableExists=lambda name: True)

    def table(self, name: str) -> str:
        return name


def every_reply(outcome: SimpleNamespace) -> Any:
    return answered(lambda name: outcome)


def clinical_ending(outcome: SimpleNamespace) -> tuple[int, dict[str, Any]]:
    """The exit status and the result document of the Bronze clinical and laboratory ``verify`` with the production adapter's key checks."""
    harness = Harness()
    harness.spark = AdapterKeys(harness.calls, adapter(RecordingSession(), quality.column_checks))
    with every_reply(outcome), mock.patch.dict(os.environ), contextlib.redirect_stderr(io.StringIO()):
        status, document, _ = ending(Namespace(command="verify", branch=BRANCH), lambda arguments: harness.run("verify"))
    return status, document


class ReplyShapesTest(unittest.TestCase):
    def test_the_bronze_clinical_job_fails_the_checks_that_read_a_broken_field(self) -> None:
        for shape, (outcome, count_broken, _) in SHAPES.items():
            with self.subTest(shape=shape):
                status, document = clinical_ending(outcome)
                tables = document.get("tables", {})
                failed = {(table, check["name"]) for table, entry in tables.items() for check in entry["checks"] if check["passed"] is not True}
                if count_broken:
                    self.assertEqual((1, [{"code": "checks_failed"}]), (status, document["diagnostics"]))
                    self.assertEqual({("clinical_cases", "key not null"), ("lab_results", "key not null")}, failed)
                else:
                    self.assertEqual((0, [], set()), (status, document["diagnostics"], failed))

    def test_a_silver_label_table_raises_the_flag_of_each_group_that_reads_a_broken_field(self) -> None:
        for shape, (outcome, count_broken, observed_broken) in SHAPES.items():
            expected = {"icu_not_every_case": int(observed_broken), "icu_duplicate_key": int(count_broken), "icu_label_value": int(count_broken)}
            with self.subTest(shape=shape), every_reply(outcome), mock.patch.dict(os.environ):
                self.assertEqual(expected, quality_flags("frame", ICU, ROWS))

    def test_the_bronze_signal_job_prints_a_result_that_names_each_check_that_reads_a_broken_field(self) -> None:
        ops = mock.Mock()
        ops.is_branch.return_value = True
        ops.head.return_value = HASH

        def commands(arguments: Any) -> dict[str, Any]:
            return branch_report(ops, lambda commit: quality.run_checks(Session(), SIGNAL_CHECKS), BRANCH, "main", {}, publishing=False)

        for shape, (outcome, count_broken, observed_broken) in SHAPES.items():
            out = io.StringIO()
            with (
                self.subTest(shape=shape),
                every_reply(outcome),
                mock.patch.dict(os.environ),
                mock.patch.object(bronze_decode, "start_deadline"),
                mock.patch.object(bronze_decode, "run_command", side_effect=commands),
                contextlib.redirect_stdout(out),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                # The job's own work, before the output boundary of ``main``, which releases no product beside a failure (rule E9).
                code = bronze_decode.command(["verify", "--branch", BRANCH])
            self.assertTrue(out.getvalue().startswith(bronze_decode.RESULT_PREFIX), shape)
            document = json.loads(out.getvalue().removeprefix(bronze_decode.RESULT_PREFIX))
            expected = [name for name, broken in (("key unique", count_broken), ("rows at least 1", observed_broken)) if broken]
            self.assertEqual(expected, [item["name"] for item in document["checks"]["failed"]], shape)
            self.assertEqual(expected, [item["name"] for item in document["checks"]["checks"] if item["passed"] is not True], shape)
            self.assertEqual((int(bool(expected)), not expected), (code, document["passed"]), shape)

    def test_the_row_count_helpers_answer_false_for_a_reply_whose_observed_rows_cannot_be_read(self) -> None:
        for shape, (outcome, _, observed_broken) in SHAPES.items():
            with self.subTest(shape=shape), every_reply(outcome), mock.patch.dict(os.environ):
                self.assertIs(not observed_broken, quality.row_count_is("frame", ROWS))
                self.assertIs(not observed_broken, quality.row_count_at_least("frame", 1))


if __name__ == "__main__":
    unittest.main()
