"""Rule E9 (lead, Dec 9 2026): every process reader of the project's own code takes a reply through ``scripts.reply_reader.process_reply``. Each case is a reply
that rule E8 credited and that the register of the third rejection of the error table reproduced (synthetic values only): the table checks controller, the
Spark wrapper (``scripts.stack.spark_run``), the launcher (``spark.launcher``), the output boundary (``scripts.held_output``) and the record load."""

from __future__ import annotations

import contextlib
import io
import subprocess
import sys
import unittest
from collections.abc import Callable, Sequence
from pathlib import Path
from unittest import mock

from scripts import held_output, results
from scripts.ingestion import record_job, record_load, table_checks
from scripts.process import run_command
from scripts.reply_reader import Pass, process_reply
from spark import launcher
from spark import table_checks as rules
from tests.fast import test_record_job, test_record_load, test_spark_run
from tests.fast import test_table_checks_run as checks
from tests.fast.ingestion_support import list_text_for, synthetic_pin
from tests.fast.record_support import BASE_HASH, RELEASE_FILES, RUN
from tests.fast.spark_engine import finishes

ROOT = Path(__file__).resolve().parents[2]
SUCCESS = results.line("exited_0")
REFUSAL = results.line("spark_launcher_wrong_workload")
FAILED = results.line("exited_1")
FAILED_CHECK = results.line("check_failed_row_count")
BRANCHES = results.line("table_maintenance_branches_in_flight")
INVALID = results.line("reply_invalid")
SYNTHETIC = "synthetic product only\n"


def setUpModule() -> None:
    checks.setUpModule()


class Controller(unittest.TestCase):
    def controller(self, error: str, *, cut_product: bool = False, status: int = 0) -> tuple[bool, bool, str]:
        fixture = checks.ComposeRunnerTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        case = checks.Case(self)

        def start(staging: Path) -> table_checks.RunnerReply:
            plan = rules.parse_plan((staging / "plan.json").read_text())
            product = checks.result_line(plan)
            fixture.engine.on_start = finishes(status, product.removesuffix("\n") if cut_product else product, error)
            return fixture.runner()(Path("/opt/dagster/staging/review"))

        try:
            observed = case.go(start)
        except table_checks.FixedTableChecksError:
            kept = case.run_folder / table_checks.JOB_OUTPUT_FILE
            return False, not case.main_untouched(), kept.read_text()
        return observed.passed, observed.merged, ""

    def test_a_whole_success_row_beside_the_passing_result_merges(self) -> None:
        self.assertEqual((True, True, ""), self.controller(SUCCESS))

    def test_nothing_merges_beside_a_failed_check_a_second_row_a_cut_row_or_a_foreign_line(self) -> None:
        trace = "Traceback (most recent call last):\nValueError: synthetic\n"
        for label, error in (
            ("a failed check beside the success row", FAILED_CHECK + SUCCESS),
            ("a refusal then a success row", REFUSAL + SUCCESS),
            ("a refusal only", REFUSAL),
            ("a success row then a cut row", SUCCESS + REFUSAL.removesuffix("\n")),
            ("a cut success row", SUCCESS.removesuffix("\n")),
            ("a traceback before the row", trace + SUCCESS),
            ("no row", ""),
        ):
            with self.subTest(label):
                self.assertEqual((False, False, "job_no_result\n"), self.controller(error))

    def test_nothing_merges_when_the_result_line_has_no_line_break(self) -> None:
        self.assertEqual((False, False, "job_no_result\n"), self.controller(SUCCESS, cut_product=True))


class Wrapper(unittest.TestCase):
    def wrapper(self, status: int, error: str, stdout: str = SYNTHETIC) -> tuple[int, str, str, str]:
        fixture = test_spark_run.SparkRunTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.engine.on_start = finishes(status, stdout, error)
        code = fixture.go(["table_maintenance", "--dry-run"])
        return code, fixture.output.getvalue(), fixture.error.getvalue(), (fixture.local / "spark_run_output.txt").read_text()

    def test_the_product_passes_only_with_one_success_row(self) -> None:
        self.assertEqual((0, SYNTHETIC, SUCCESS, "exited_0\n"), self.wrapper(0, SUCCESS))

    def test_an_exit_0_reply_that_is_no_whole_reply_forwards_no_product(self) -> None:
        for label, error in (("no row", ""), ("a refusal", REFUSAL), ("a refusal then a success row", REFUSAL + SUCCESS), ("a cut row", SUCCESS[:-1])):
            with self.subTest(label):
                self.assertEqual((0, "", INVALID, "reply_invalid\n"), self.wrapper(0, error))

    def test_a_refusal_keeps_its_specific_row_and_an_invalid_reply_keeps_the_invalid_row_with_the_status(self) -> None:
        self.assertEqual((1, "", BRANCHES, "table_maintenance_branches_in_flight\n"), self.wrapper(1, BRANCHES, ""))
        self.assertEqual((1, "", INVALID, "reply_invalid\n"), self.wrapper(1, FAILED + BRANCHES, ""))
        self.assertEqual((2, "", INVALID, "reply_invalid\n"), self.wrapper(2, FAILED + BRANCHES, ""))


class Launcher(unittest.TestCase):
    def launch_job(self, codes: tuple[str, ...], status: int) -> tuple[int, str, str]:
        def stub(*args: object, **kwargs: object) -> None:
            sys.stdout.write(SYNTHETIC)
            for code in codes:
                sys.stderr.write(results.line(code))
            raise SystemExit(status)

        with (
            mock.patch("runpy.run_module", side_effect=stub),
            mock.patch("sys.argv", ["launcher"]),
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            result = launcher.main(["table_maintenance"], {"SPARK_WORKLOAD": "maintenance"})
        return result, out.getvalue(), err.getvalue()

    def test_a_refusal_and_a_success_row_release_no_product(self) -> None:
        self.assertEqual((0, "", INVALID), self.launch_job(("table_maintenance_branches_in_flight", "exited_0"), 0))
        self.assertEqual((0, "", INVALID), self.launch_job(("exited_0", "table_maintenance_branches_in_flight"), 0))
        self.assertEqual((1, "", INVALID), self.launch_job(("table_maintenance_branches_in_flight", "exited_1"), 1))

    def test_one_success_row_releases_the_product_and_a_status_of_0_is_kept_beside_a_refusal(self) -> None:
        self.assertEqual((0, SYNTHETIC, SUCCESS), self.launch_job(("exited_0",), 0))
        self.assertEqual((0, "", BRANCHES), self.launch_job(("table_maintenance_branches_in_flight",), 0))


class Boundary(unittest.TestCase):
    def run_body(self, shows: Sequence[str], status: int) -> tuple[int, str, str]:
        def body() -> int:
            sys.stdout.write(SYNTHETIC)
            for code in shows:
                held_output.show(code)
            return status

        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = held_output.run_held(body)
        return code, out.getvalue(), err.getvalue()

    def test_two_terminal_rows_at_any_status_release_no_product_and_end_with_the_invalid_row(self) -> None:
        self.assertEqual((0, "", INVALID), self.run_body(("table_maintenance_branches_in_flight", "exited_0"), 0))
        self.assertEqual((0, "", INVALID), self.run_body(("exited_0", "table_maintenance_branches_in_flight"), 0))
        self.assertEqual((1, "", INVALID), self.run_body(("exited_1", "exited_1"), 1))

    def test_one_terminal_row_and_warnings_are_the_reply(self) -> None:
        warning = "groups_record_written"
        self.assertEqual((0, SYNTHETIC, results.line(warning) + SUCCESS), self.run_body((warning, "exited_0"), 0))
        self.assertEqual((1, "", BRANCHES), self.run_body(("table_maintenance_branches_in_flight",), 1))

    def ended(self, shows: Sequence[str], leaving: BaseException) -> tuple[int, str, str]:
        def body() -> int:
            sys.stdout.write(SYNTHETIC)
            for code in shows:
                held_output.show(code)
            raise leaving

        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = held_output.run_held(body)
        return code, out.getvalue(), err.getvalue()

    def test_a_row_then_an_exception_is_two_terminal_rows_and_ends_invalid_at_the_status_of_the_exception(self) -> None:
        status = results.TABLE[held_output.describe(ValueError("synthetic"))].status
        self.assertEqual((status, "", INVALID), self.ended((results.INVALID,), ValueError("synthetic")))
        self.assertEqual((status, "", INVALID), self.ended(("table_maintenance_branches_in_flight",), ValueError("synthetic")))

    def test_an_exception_alone_ends_with_its_own_row(self) -> None:
        row = held_output.describe(ValueError("synthetic"))
        self.assertEqual((results.TABLE[row].status, "", results.line(row)), self.ended((), ValueError("synthetic")))

    def test_an_interrupt_after_a_row_ends_with_the_interrupt_row_and_the_invalid_row_stays(self) -> None:
        interrupted = (130, "", results.line("command_interrupted"))
        self.assertEqual(interrupted, self.ended(("table_maintenance_branches_in_flight",), KeyboardInterrupt()))
        self.assertEqual(interrupted, self.ended(("exited_0",), KeyboardInterrupt()))
        self.assertEqual(interrupted, self.ended((), KeyboardInterrupt()))
        self.assertEqual((130, "", INVALID), self.ended((results.INVALID,), KeyboardInterrupt()))

    def test_a_reply_invalid_row_then_a_return_or_an_exit_keeps_the_invalid_row(self) -> None:
        self.assertEqual((0, "", INVALID), self.run_body((results.INVALID,), 0))
        self.assertEqual((0, "", INVALID), self.ended((results.INVALID,), SystemExit()))
        self.assertEqual((2, "", INVALID), self.ended((results.INVALID,), SystemExit(2)))

    def test_every_exception_that_leaves_the_body_ends_with_one_failure_row_and_no_product(self) -> None:
        """An exception whose text is the advice of a warning row or of a row of status 0 left an empty list of terminal rows (an IndexError and no row) or,
        after a success row, released the product with the status 0 (final review of the error table, M1). Each row of the table is planted as the text of
        an exception, alone and after a success row: the command ends with a failure row at a status that is not 0 and releases nothing."""
        for row in results.ROWS:
            for shows in ((), ("exited_0",)):
                with self.subTest(row=row.code, shows=shows):
                    status, out, err = self.ended(shows, ValueError(row.advice))
                    lines = err.splitlines()
                    last = str(results.code_of(lines[-1]))
                    self.assertNotEqual(0, status)
                    self.assertEqual("", out)
                    self.assertNotIn(last, results.WARNINGS)
                    self.assertTrue(all(results.code_of(line) in results.WARNINGS for line in lines[:-1]))
                    # After a success row, the exception's row is a second terminal row: the invalid row at the exception's status (rule E9.9 d).
                    self.assertEqual(results.INVALID if shows else last, last)
                    self.assertEqual(status, status if shows else results.TABLE[last].status)

    def test_an_interrupt_of_a_nested_command_that_showed_the_invalid_row_ends_the_outer_command_with_it(self) -> None:
        """A nested command that showed ``reply_invalid`` and was then interrupted became ``command_interrupted`` at the outer boundary (final review, L1):
        the invalid row stays at status 130, through every nesting."""

        def inner() -> int:
            held_output.show(results.INVALID)
            raise KeyboardInterrupt

        def outer() -> int:
            return held_output.run_held(inner)

        def outermost() -> int:
            return held_output.run_held(outer)

        for body in (outer, outermost):
            with self.subTest(body=body.__name__):
                out, err = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                    code = held_output.run_held(body)
                self.assertEqual((130, "", INVALID), (code, out.getvalue(), err.getvalue()))

    def test_an_exception_coded_with_a_warning_row_shows_the_warning_and_ends_with_the_row_of_its_status(self) -> None:
        """An exception whose refusal code is a warning row (``spark_slot_left``: a Spark container may still hold the slot) ended with another row alone, so
        the operator lost the warning (fix of the hook failure after the delta recheck's fix round; round 8 passed warning rows over). The warning is shown
        first, and the command ends with the row of the warning's status, whether the exception leaves the body or the command shows it (``show_error``)."""
        warning = "spark_slot_left"
        ending = results.line(warning) + results.line(results.BY_STATUS[results.TABLE[warning].status])

        class Coded(RuntimeError):
            refusal_codes = (warning,)

        self.assertEqual((1, "", ending), self.ended((), Coded("synthetic")))
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = held_output.run_held(lambda: held_output.show_error(Coded("synthetic")))
        self.assertEqual((1, "", ending), (code, out.getvalue(), err.getvalue()))

    def test_a_system_exit_gives_the_status_that_python_gives(self) -> None:
        """``SystemExit(False)`` ended with status 1 and ``exited_1``, where Python exits 0 (final review, L1); ``True`` is 1, as in Python."""
        self.assertEqual((0, SYNTHETIC, SUCCESS), self.ended((), SystemExit(False)))
        self.assertEqual((1, "", FAILED), self.ended((), SystemExit(True)))
        self.assertEqual((0, SYNTHETIC, SUCCESS), self.ended((), SystemExit(None)))
        self.assertEqual((1, "", FAILED), self.ended((), SystemExit("synthetic")))

    def test_an_int_subclass_status_is_its_own_value_as_python_takes_it(self) -> None:
        """``int()`` of an int subclass whose ``__int__`` differs gave that method's value, where Python exits with the number itself (delta recheck of the
        error table, N6): a ``SystemExit`` with it or a body that returns it ends with the status that a child Python process ends with."""

        class Status(int):
            def __int__(self) -> int:
                return 0

            def __index__(self) -> int:
                return 0

        script = "class Status(int):\n    __int__ = __index__ = lambda self: 0\nraise SystemExit(Status(1))\n"
        native = run_command(str(ROOT / ".venv" / "bin" / "python"), ["-c", script], timeout=60, keep_newlines=True).returncode
        self.assertEqual(1, native)
        self.assertEqual((native, "", FAILED), self.ended((), SystemExit(Status(1))))
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = held_output.run_held(lambda: Status(1))
        self.assertEqual((native, "", FAILED), (code, out.getvalue(), err.getvalue()))


class LibraryNotes(unittest.TestCase):
    def test_a_library_note_on_a_passing_run_reaches_neither_stream_and_the_product_is_the_jobs_own_stdout(self) -> None:
        def body() -> int:
            sys.stderr.write("a library warning\nan unfinished ")
            sys.stdout.write("first product line\n")
            sys.stderr.write("another note\n")
            sys.stdout.write("second product line")
            return 0

        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            status = held_output.run_held(body)
        # The product is released as the job wrote it: its cut last line stays cut (rule E9.5), which a reader of a product refuses.
        self.assertEqual((0, "first product line\nsecond product line", SUCCESS), (status, out.getvalue(), err.getvalue()))
        self.assertEqual(Pass(out.getvalue(), "exited_0"), process_reply(out.getvalue(), err.getvalue(), status))

    def test_the_launcher_releases_only_the_jobs_stdout_and_drops_its_stderr_lines(self) -> None:
        def stub(*args: object, **kwargs: object) -> None:
            sys.stderr.write("table_maintenance: the job's own line\n")
            sys.stdout.write(SYNTHETIC)

        with (
            mock.patch("runpy.run_module", side_effect=stub),
            mock.patch("sys.argv", ["launcher"]),
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            status = launcher.main(["table_maintenance"], {"SPARK_WORKLOAD": "maintenance"})
        self.assertEqual((0, SYNTHETIC, SUCCESS), (status, out.getvalue(), err.getvalue()))


class RecordLoad(unittest.TestCase):
    def test_the_record_load_publishes_no_receipt_beside_a_conflicting_terminal_reply(self) -> None:
        self.enterContext(synthetic_pin(list_text_for(RELEASE_FILES).encode()))
        for error in (results.line("record_load_internal_error") + SUCCESS, "", SUCCESS.removesuffix("\n"), "Traceback\n" + SUCCESS):
            with self.subTest(error=error):
                fixture = test_record_load.Setup(self)
                compose_job = test_record_job.LauncherCase().job()

                def completion(
                    build: Callable[[Sequence[str]], list[str]], error: str = error, fixture: test_record_load.Setup = fixture, **options: object
                ) -> subprocess.CompletedProcess[str]:
                    unsent = build([])
                    child_result = fixture.job.run(unsent[-1])
                    return subprocess.CompletedProcess(unsent, child_result.exit_code, child_result.product, error)

                with (
                    mock.patch.object(record_job, "run_in_slot", side_effect=completion),
                    mock.patch.object(record_job, "require_free"),
                    self.assertRaises(record_load.LoadError),
                ):
                    record_load.load_records(
                        store=fixture.store,
                        reference=fixture.reference,
                        run_id=RUN,
                        catalog=fixture.catalog,
                        job=compose_job,
                        record_dir=fixture.folder,
                    )
                self.assertNotIn(f"{RUN}.load_record.json", fixture.records())
                self.assertEqual(BASE_HASH, fixture.catalog.heads["main"])


if __name__ == "__main__":
    unittest.main()
