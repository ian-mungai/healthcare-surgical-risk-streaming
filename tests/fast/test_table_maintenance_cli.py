"""The command line of the table maintenance job: every refusal is one fixed code, and no text of an error, an argument or Spark reaches a stream.

No Spark runs here.

Failure modes covered here:

- A tagged read that fails forwards the exception name and the first line of Spark's message, which can name a path or a value.
- A refusal prints the text of its error (a table, a branch, a tag, a difference between two reads) or Nessie's own message.
- A bad argument is echoed by the argument parser, and an exception that nobody mapped prints a traceback.
"""

from __future__ import annotations

import contextlib
import io
import json
import re
import unittest
from typing import Any
from unittest import mock

from scripts.stack.nessie import NessieError
from scripts.stack.tags import TableSnapshot
from spark.jobs import table_maintenance as job
from spark.maintenance import RetentionError
from spark.settings import SettingsError
from tests.fast import test_table_maintenance as base
from tests.fast.internal_line_support import assert_row_only

MARKER = "MARKER_6633"
CODES = re.compile(r"^table_maintenance: [a-z_]+\n$")


def main(argv: list[str], error: Exception | None = None, result: dict[str, Any] | None = None) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    code = 0
    with (
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
        mock.patch.object(job, "start_deadline"),
        mock.patch.object(job, "maintain", side_effect=error, return_value=result),
    ):
        try:
            code = job.main(argv)
        except SystemExit as stop:
            code = int(stop.code or 0)
    return code, out.getvalue(), err.getvalue()


class Endings(unittest.TestCase):
    def test_a_clean_run_prints_one_result_line(self) -> None:
        code, out, err = main([], result={"trunk": "main"})
        self.assertEqual((0, ""), (code, err))
        self.assertEqual({"trunk": "main"}, json.loads(out.removeprefix("RESULT ")))

    def test_every_refusal_is_one_fixed_code_and_the_text_of_the_error_is_in_no_output(self) -> None:
        endings: tuple[tuple[Exception, int, str], ...] = (
            (RetentionError(f"{MARKER} unsafe", code="unsafe_gc_enabled"), 1, "unsafe_gc_enabled"),
            (RetentionError(f"{MARKER} plain"), 1, "refused"),
            (NessieError(f"{MARKER} down", status=500), 1, "catalog_error"),
            (SettingsError(MARKER), 2, "settings"),
            (RuntimeError(MARKER), 70, "internal_error"),
            (KeyError(MARKER), 70, "internal_error"),
        )
        for error, status, expected in endings:
            with self.subTest(expected=expected, error=type(error).__name__):
                code, out, err = main([], error)
                if expected == "internal_error":
                    self.assertEqual((status, ""), (code, out))
                    assert_row_only(self, err, "table_maintenance: internal_error", MARKER)
                else:
                    self.assertEqual((status, "", f"table_maintenance: {expected}\n"), (code, out, err))

    def test_a_bad_argument_is_usage_and_is_not_echoed(self) -> None:
        for argv in (["--table", f"a.{MARKER}!"], ["--table", f"{MARKER}"], ["--deadline-seconds", MARKER], [f"--{MARKER}"], ["--table"], ["--trunk"]):
            with self.subTest(argv=argv):
                self.assertEqual((2, "", "table_maintenance: usage\n"), main(argv))


class Codes(unittest.TestCase):
    """Each refusal that the job makes has its own code."""

    def refusal(self, call: Any) -> RetentionError:
        with self.assertRaises(RetentionError) as caught:
            call()
        return caught.exception

    def maintain(self, properties: dict[str, dict[str, str | None]], argv: list[str], side: bool = False) -> RetentionError:
        return self.refusal(lambda: base.Rewrites(properties).run(argv, base.stand_in(side=side)))

    def test_each_refusal_of_maintain_has_its_code(self) -> None:
        safe, unsafe = {"bronze.one": base.SAFE, "silver.two": base.SAFE}, {"bronze.one": base.SAFE, "silver.two": base.UNSAFE_GC}
        self.assertEqual("unsafe_gc_enabled", self.maintain(unsafe, []).code)
        self.assertEqual("tables_not_on_trunk", self.maintain(safe, ["--table", "gold.three"]).code)
        self.assertEqual("trunk_not_default", self.maintain(safe, ["--trunk", "side"], side=True).code)
        self.assertEqual("branches_in_flight", self.maintain(safe, [], side=True).code)

    def test_each_unsafe_property_has_its_own_code_and_both_have_a_third(self) -> None:
        both: dict[str, str | None] = {base.GC: "true", base.AFTER_COMMIT: "true"}
        wrong: tuple[tuple[dict[str, dict[str, str | None]], str], ...] = (
            ({"bronze.one": base.UNSAFE_GC, "silver.two": base.SAFE}, "unsafe_gc_enabled"),
            ({"bronze.one": base.SAFE, "silver.two": base.UNSAFE_DELETE}, "unsafe_delete_after_commit"),
            ({"bronze.one": base.UNSAFE_GC, "silver.two": base.UNSAFE_DELETE}, "unsafe_both_properties"),
            ({"bronze.one": both, "silver.two": base.SAFE}, "unsafe_both_properties"),
        )
        for properties, code in wrong:
            with self.subTest(code=code, properties=properties):
                self.assertEqual(code, self.maintain(properties, []).code)

    def test_a_tag_that_cannot_be_read_after_the_rewrite_has_another_code_than_one_that_cannot_be_read_before_it(self) -> None:
        safe = {"bronze.one": base.SAFE, "silver.two": base.SAFE}
        reads: list[dict[str, object]] = [{"tag": "t", "table": "bronze.one", "snapshot_id": 1, "rows": 1, "checksum": 1}]
        for failing, code in ((1, "tag_unreadable"), (2, "tag_unreadable_after_rewrite")):
            with self.subTest(code=code):
                calls: list[str] = []

                def read(
                    _session: object, _tagged: object, _pins: object, unreadable: str = "tag_unreadable", failing: int = failing, calls: list[str] = calls
                ) -> list[dict[str, object]]:
                    calls.append(unreadable)
                    if len(calls) == failing:
                        raise RetentionError("planted detail", code=unreadable)
                    return reads

                with mock.patch.object(job, "read_tagged", side_effect=read):
                    self.assertEqual(code, self.refusal(lambda: base.Rewrites(safe).run([], base.stand_in())).code)

    def test_a_tagged_read_that_fails_has_a_code_and_its_message_holds_no_text_of_spark(self) -> None:
        tagged: dict[str, tuple[TableSnapshot, ...]] = {"run-a": (TableSnapshot("x.t", 5, "file:/w/m.json"),)}
        with mock.patch.object(job, "iceberg_table", side_effect=RuntimeError(f"Metadata not found {MARKER} s3://bucket/key")):
            error = self.refusal(lambda: job.read_tagged(mock.Mock(), tagged, {"run-a": "pin0"}))
        self.assertEqual("tag_unreadable", error.code)
        self.assertNotIn(MARKER, str(error))
        self.assertNotIn("RuntimeError", str(error))

    def test_a_tag_that_reads_at_another_snapshot_has_a_code(self) -> None:
        current = mock.Mock()
        current.snapshotId.return_value = 8
        table = mock.Mock()
        table.currentSnapshot.return_value = current
        session = mock.Mock()
        session.table.return_value.selectExpr.return_value.collect.return_value = [{"rows": 1, "checksum": 1}]
        tagged: dict[str, tuple[TableSnapshot, ...]] = {"run-a": (TableSnapshot("x.t", 5, "file:/w/m.json"),)}
        with mock.patch.object(job, "iceberg_table", return_value=table):
            error = self.refusal(lambda: job.read_tagged(session, tagged, {"run-a": "pin0"}))
        self.assertEqual("tag_snapshot_mismatch", error.code)

    def test_a_tag_that_does_not_read_as_it_did_has_a_code(self) -> None:
        nessie = base.stand_in()
        rewrites = base.Rewrites({"bronze.one": base.SAFE, "silver.two": base.SAFE})
        reads = iter(
            [
                [{"tag": "t", "table": "bronze.one", "snapshot_id": 1, "rows": 1, "checksum": 1}],
                [{"tag": "t", "table": "bronze.one", "snapshot_id": 2, "rows": 1, "checksum": 1}],
            ]
        )
        with mock.patch.object(job, "read_tagged", side_effect=lambda *_: next(reads)):
            error = self.refusal(lambda: rewrites.run([], nessie))
        self.assertEqual("tag_changed", error.code)


if __name__ == "__main__":
    unittest.main()
