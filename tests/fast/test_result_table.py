"""The one closed result table and its output boundary (owner, Dec 5 2026: "Error messages use one closed result table").

Failure modes covered here:
- A row has a code that is not lower_snake, advice of more than one line, a placeholder in its advice, or a status outside 0 to 255.
- Two rows have the same advice, so a reader cannot take a line back to its code.
- A warning, an exception's row or a status's row names no row of the table.
- A failed command shows a line that is not of the table: its progress, a job's line, a measured figure or a recap count.
- A failed command loses a warning that the operator needs, or shows more than one last line.
- A command exits with another status than the row that it ended with.
- An unfinished held line runs into the row.
- A nested command's row does not pass through the outer command unchanged, or the outer command adds a row of its own.
- A command that succeeded loses its held output, or shows it after its last line.
- An exception's text reaches the output instead of the row of its fixed text, its refusal code, its notice or its class.
- A process that ends at once (a deadline) shows nothing.
"""

from __future__ import annotations

import io
import re
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

from scripts import held_output, results
from scripts.ingestion.notice import Code, Notice, Refusal, RefusalCoded
from scripts.operator_output import operator_command
from scripts.reply_reader import Invalid, process_reply

MARKER = "synthetic_marker_51937"
SLOT_LEFT = "spark_slot_left"


def captured_run(body: object) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        code = held_output.run_held(body)  # type: ignore[arg-type]
    return code, out.getvalue(), err.getvalue()


class TableRows(unittest.TestCase):
    def test_every_row_is_a_code_one_fixed_line_and_a_status(self) -> None:
        for row in results.ROWS:
            with self.subTest(row.code):
                self.assertRegex(row.code, r"^[a-z][a-z0-9]*(_[a-z0-9]+)*$")
                self.assertTrue(row.advice)
                self.assertNotIn("\n", row.advice)
                self.assertIsNone(re.search(r"\{[a-z_]*\}", row.advice), "a placeholder in the advice")
                self.assertEqual(row.advice, row.advice.strip())
                self.assertIn(row.status, range(256))

    def test_every_row_keeps_the_exit_status_that_is_pinned_for_it(self) -> None:
        """Tests that read a row's status from the table passed when the status changed, as both sides moved together (error table slow tests, round 3
        review): every row's status is pinned in ``pinned_result_statuses.json``, so a changed status fails here until it is changed there on purpose."""
        import json
        from pathlib import Path

        pinned = json.loads((Path(__file__).with_name("pinned_result_statuses.json")).read_text())["statuses"]
        expected = {code: int(status) for status, codes in pinned.items() for code in codes}
        self.assertEqual(expected, {code: row.status for code, row in results.TABLE.items()})

    def test_no_row_of_a_notice_reads_as_a_template(self) -> None:
        """One fixed line with no placeholder: no count's letter, no angle or brace field."""
        placeholder = re.compile(r"(?<![A-Za-z0-9_.])N(?![A-Za-z0-9_])|N\.N|<[A-Za-z][A-Za-z0-9 -]*>|[{}]")
        notices = [row for row in results.ROWS if row.code.startswith(("notice_", "replay_stopped_notice_"))]
        self.assertGreater(len(notices), 200)
        self.assertEqual([], [row.code for row in notices if placeholder.search(row.advice)])

    def test_no_two_rows_share_a_code_or_an_advice(self) -> None:
        self.assertEqual(len(results.ROWS), len({row.code for row in results.ROWS}))
        self.assertEqual(len(results.ROWS), len({row.advice for row in results.ROWS}))

    def test_every_named_row_is_in_the_table(self) -> None:
        self.assertLessEqual(results.WARNINGS, set(results.TABLE))
        self.assertLessEqual(set(results.RAISED.values()), set(results.TABLE))
        self.assertLessEqual(set(results.BY_STATUS.values()), set(results.TABLE))
        self.assertIn(results.UNEXPECTED, results.TABLE)
        for status, code in results.BY_STATUS.items():
            self.assertEqual(status, results.TABLE[code].status)


class Boundary(unittest.TestCase):
    def test_a_failed_command_shows_only_its_row_and_exits_with_its_status(self) -> None:
        def body() -> int:
            sys.stdout.write(f"{MARKER} progress\n")
            sys.stderr.write(f"{MARKER} warning\n")
            return held_output.show("exited_124")

        self.assertEqual((124, "", results.line("exited_124")), captured_run(body))

    def test_a_warning_is_shown_before_the_last_row_also_when_the_command_failed(self) -> None:
        def body() -> int:
            held_output.show(SLOT_LEFT)
            sys.stderr.write(f"{MARKER}\n")
            raise SystemExit(1)

        self.assertEqual((1, "", results.line(SLOT_LEFT) + results.line("exited_1")), captured_run(body))

    def test_a_command_that_succeeded_shows_its_held_output_then_its_row(self) -> None:
        def body() -> int:
            sys.stdout.write("product 1\n")
            sys.stderr.write("a note\n")
            return 0

        self.assertEqual((0, "product 1\n", results.line("exited_0")), captured_run(body))

    def test_the_row_s_status_is_the_exit_status(self) -> None:
        for code in ("exited_2", "exited_75", "exited_0"):
            with self.subTest(code):
                self.assertEqual(results.TABLE[code].status, captured_run(lambda code=code: held_output.show(code))[0])

    def test_a_nonzero_status_of_the_body_wins_over_a_row_of_another_status(self) -> None:
        for shown, status, row in (
            ("exited_0", 137, "exited_137"),
            ("exited_0", 1, "exited_1"),
            ("exited_2", 42, "unlisted_status"),
            ("exited_4", 2, "exited_2"),
        ):
            for ending in ("returned", "exited"):
                with self.subTest(shown=shown, status=status, ending=ending):

                    def body(shown: str = shown, status: int = status, ending: str = ending) -> int:
                        sys.stdout.write(f"{MARKER} product\n")
                        held_output.show(SLOT_LEFT)
                        sys.stderr.write(results.line(shown))
                        if ending == "exited":
                            raise SystemExit(status)
                        return status

                    self.assertEqual((status, "", results.line(SLOT_LEFT) + results.line(row)), captured_run(body))

    def test_a_status_of_0_is_kept_beside_a_shown_failure_and_the_reply_is_a_conflict_that_no_reader_credits(self) -> None:
        for ending in ("returned", "exited"):

            def body(ending: str = ending) -> int:
                sys.stdout.write(f"{MARKER} product\n")
                held_output.show("exited_4")
                if ending == "exited":
                    raise SystemExit(0)
                return 0

            with self.subTest(ending):
                status, out, err = captured_run(body)
                self.assertEqual((0, "", results.line("exited_4")), (status, out, err))
                self.assertEqual(Invalid(status), process_reply(out, err, status))

    def test_no_fallback_row_of_an_exit_status_shows_a_number(self) -> None:
        for code in (*results.BY_STATUS.values(), results.UNLISTED):
            with self.subTest(code):
                self.assertIsNone(re.search(r"[0-9]", results.TABLE[code].advice))

    def test_the_row_of_a_failed_replay_comparison_names_no_report(self) -> None:
        self.assertEqual("compare: the run did not pass; a run that did not pass writes no report", results.TABLE["replay_compare_failed"].advice)

    def test_an_unfinished_held_line_is_ended_before_the_row(self) -> None:
        self.assertEqual((0, "", results.line("exited_0")), captured_run(lambda: (sys.stderr.write("half"), 0)[1]))

    def test_a_nested_command_s_row_passes_through_unchanged(self) -> None:
        def inner() -> int:
            sys.stderr.write(f"{MARKER}\n")
            return held_output.show("exited_4")

        def outer() -> int:
            return held_output.run_held(inner)

        self.assertEqual((4, "", results.line("exited_4")), captured_run(outer))

    def test_a_table_line_that_code_writes_itself_is_the_command_s_row(self) -> None:
        def body() -> int:
            sys.stderr.write(results.line("exited_3"))
            return 3

        self.assertEqual((3, "", results.line("exited_3")), captured_run(body))

    def test_an_exception_ends_with_the_row_of_its_refusal_its_notice_or_its_class(self) -> None:
        class Coded(RefusalCoded, RuntimeError):
            pass

        refusal = next(iter(Refusal))
        fixed = next(row for row in results.ROWS if row.code not in results.BY_STATUS.values() and row.status == 1 and not row.advice.startswith("refused:"))
        cases = (
            (Coded(fixed.advice).coded(refusal), fixed.code),
            (RuntimeError(fixed.advice), fixed.code),
            (Coded(MARKER).coded(refusal), refusal.value),
            (OSError(MARKER), "os_error"),
            (KeyError(MARKER), results.UNEXPECTED),
            (type("ClosedStandIn", (Exception,), {"notices": (Notice(Code.USAGE),)})(MARKER), "notice_usage"),
        )
        for error, code in cases:
            with self.subTest(code):

                def body(error: Exception = error) -> int:
                    raise error

                self.assertEqual((results.TABLE[code].status, "", results.line(code)), captured_run(body))

    def test_an_operator_command_ends_with_one_row(self) -> None:
        @operator_command
        def main() -> int:
            sys.stdout.write(f"{MARKER}\n")
            raise RuntimeError(MARKER)

        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main()
        self.assertEqual((1, "", results.line(results.UNEXPECTED)), (code, out.getvalue(), err.getvalue()))

    def test_an_operator_s_interrupt_ends_with_its_one_row_and_status_130_and_no_traceback(self) -> None:
        """An interrupt left the command as a traceback with source paths and no line of the table (review half A, L1)."""

        def body() -> int:
            sys.stdout.write(f"{MARKER}\n")
            sys.stderr.write(f"{MARKER}\n")
            raise KeyboardInterrupt

        self.assertEqual((130, "", results.line("command_interrupted")), captured_run(body))

    def test_an_interrupt_of_a_nested_command_stops_the_outer_command_too_and_shows_one_row(self) -> None:
        went_on: list[bool] = []

        @operator_command
        def inner() -> int:
            held_output.show(SLOT_LEFT)
            raise KeyboardInterrupt

        def outer() -> int:
            inner()
            went_on.append(True)
            return 0

        self.assertEqual((130, "", results.line(SLOT_LEFT) + results.line("command_interrupted")), captured_run(outer))
        self.assertEqual([], went_on)

    def test_a_row_shown_at_once_reaches_the_real_error_stream_of_the_outermost_command(self) -> None:
        seen: list[str] = []

        def body() -> int:
            held_output.show_now("exited_124")
            seen.append(sys.stderr.getvalue() if isinstance(sys.stderr, io.StringIO) else "held")
            return 124

        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch.object(held_output, "_FRAMES", []):
            held_output.run_held(body)
            self.assertTrue(err.getvalue().startswith(results.line("exited_124")))
        self.assertEqual(["held"], seen)


if __name__ == "__main__":
    unittest.main()
