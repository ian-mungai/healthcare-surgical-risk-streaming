"""Rule E9, parts E9.5 and E9.6 (lead, Dec 9 2026): the bytes of a process's reply reach ``scripts/reply_reader.py`` as the process wrote them, and an invalid
reply stays invalid across the wrappers that relay it. Each case is a reply that the fourth rejection of the error table reproduced (synthetic values only).

- A layer between the child and the reader never completes a cut line, translates a newline, replaces a bad byte or relabels an invalid reply as finished.
- The table has one generic row for an invalid reply, ``reply_invalid``, which is never a pass at any status; ``Invalid(0)`` shows it, never ``exited_0``.
- A wrapper that relays a reply (``spark_run``, ``held_output``, ``spark.launcher``) emits that row for an invalid reply of its child, keeps the child's exit
  status (owner Q2) and keeps no ``exited_0``. Held standard output is released only with a passing reply.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import io
import os
import runpy
import stat
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from unittest import mock

from scripts import held_output, operator_output, results
from scripts.reply_reader import Invalid, Pass, Refused, process_reply
from scripts.stack import spark_run
from scripts.stack import spark_slot as slot
from spark import launcher
from tests.fast.closed_reply import job_document, job_product, read_reply
from tests.fast.runner_import import import_runner, present
from tests.fast.spark_engine import Engine, finishes
from tests.fast.test_runner_minimal_runners import SKIPPED

SUCCESS = results.line("exited_0")
CUT = 'RESULT {"synthetic": 1'
FAILED_CHECK = results.line("check_failed_row_count")


def invalid() -> str:
    """The line of the generic row of an invalid reply, read when a test runs so that a missing row fails that test alone."""
    return results.line("reply_invalid")


def held(body: object) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with mock.patch.object(sys, "stdout", out), mock.patch.object(sys, "stderr", err):
        code = held_output.run_held(body)  # type: ignore[arg-type]
    return code, out.getvalue(), err.getvalue()


class TheTableHasOneRowForAnInvalidReply(unittest.TestCase):
    def test_the_row_is_a_failure_row_and_no_warning(self) -> None:
        row = results.TABLE["reply_invalid"]
        self.assertNotEqual(0, row.status)
        self.assertNotIn("reply_invalid", results.WARNINGS)
        self.assertEqual("reply_invalid", results.code_of(invalid().removesuffix("\n")))

    def test_the_row_is_never_a_pass_or_a_refusal_at_any_status(self) -> None:
        for status in (0, 1, 2, 137):
            for product in (b"", b"synthetic product\n"):
                with self.subTest(status=status, product=product):
                    self.assertEqual(Invalid(status), process_reply(product, invalid().encode(), status))

    def test_an_invalid_reply_shows_the_invalid_row_at_every_status_and_never_a_refusal_or_exited_0(self) -> None:
        for status in (0, 1, 2, 42, 124, 137):
            self.assertEqual("reply_invalid", Invalid(status).row)


class HeldOutputKeepsTheBytes(unittest.TestCase):
    def test_a_cut_stdout_line_is_released_as_it_was_cut(self) -> None:
        def body() -> int:
            sys.stdout.write(CUT)
            return 0

        code, out, err = held(body)
        self.assertEqual((0, CUT, SUCCESS), (code, out, err))
        verdict = process_reply(out, err, code)
        self.assertEqual(Pass(CUT, "exited_0"), verdict)
        self.assertIsNone(verdict.whole_lines() if isinstance(verdict, Pass) else ())
        self.assertIsNone(job_product(code, out, err, row="exited_0"), "a cut RESULT line is no product")

    def test_a_cut_line_after_whole_lines_stays_cut_and_the_whole_lines_stay_whole(self) -> None:
        def body() -> int:
            sys.stdout.write('RESULT {"synthetic": 0}\nRESULT {"synthetic": 1')
            return 0

        _, out, _ = held(body)
        self.assertEqual('RESULT {"synthetic": 0}\nRESULT {"synthetic": 1', out)

    def test_a_carriage_return_stays(self) -> None:
        def body() -> int:
            sys.stdout.write("one\rtwo\r\nthree\n")
            return 0

        self.assertEqual("one\rtwo\r\nthree\n", held(body)[1])

    def test_a_cut_line_of_standard_error_is_never_completed_into_a_row_or_released(self) -> None:
        def body() -> int:
            sys.stderr.write(SUCCESS.removesuffix("\n"))
            return 0

        code, out, err = held(body)
        self.assertEqual((0, "", SUCCESS), (code, out, err), "the cut text is dropped with the rest of the library noise and the command ends with its own row")

    def test_the_launcher_releases_a_cut_result_line_as_it_was_cut(self) -> None:
        def job(*_: object, **__: object) -> dict[str, object]:
            sys.stdout.write(CUT)
            return {}

        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(launcher, "refusal_of", return_value=None),
            mock.patch.object(launcher, "native_output_dropped", side_effect=contextlib.nullcontext),
            mock.patch.object(runpy, "run_module", side_effect=job),
            mock.patch.object(sys, "stdout", out),
            mock.patch.object(sys, "stderr", err),
            mock.patch.object(sys, "argv", ["launcher"]),
        ):
            code = launcher.main(["table_checks"])
        self.assertEqual((0, CUT, SUCCESS), (code, out.getvalue(), err.getvalue()))
        self.assertIsNone(job_product(code, out.getvalue(), err.getvalue(), row="exited_0"))

    def test_the_launcher_writes_its_streams_without_replacing_a_character(self) -> None:
        tree = ast.parse(Path(launcher.__file__).read_text())
        replacing = [
            node.lineno for node in ast.walk(tree) if isinstance(node, ast.keyword) and node.arg == "errors" and getattr(node.value, "value", None) == "replace"
        ]
        self.assertEqual([], replacing, "no stream of the launcher replaces a character that it cannot write")


class AnInvalidReplyStaysInvalid(unittest.TestCase):
    def test_a_failed_check_warning_beside_exit_0_releases_no_output_and_ends_with_the_invalid_row(self) -> None:
        def body() -> int:
            sys.stdout.write('RESULT {"synthetic": 1}\n')
            sys.stderr.write(FAILED_CHECK)
            return 0

        code, out, err = held(body)
        self.assertEqual((0, "", invalid()), (code, out, err))
        self.assertEqual(Invalid(0), process_reply(out, err, code))

    def test_two_terminal_rows_at_exit_0_end_with_the_invalid_row_and_release_no_output(self) -> None:
        def body() -> int:
            sys.stdout.write("synthetic product\n")
            sys.stderr.write(SUCCESS + SUCCESS)
            return 0

        code, out, err = held(body)
        self.assertEqual((0, "", invalid()), (code, out, err))
        self.assertEqual(Invalid(0), process_reply(out, err, code))

    def test_two_terminal_rows_at_a_failure_end_with_the_invalid_row_and_the_status(self) -> None:
        def body() -> int:
            sys.stderr.write(SUCCESS + results.line("exited_3"))
            return 3

        code, out, err = held(body)
        self.assertEqual((3, "", invalid()), (code, out, err))
        self.assertEqual(Invalid(3), process_reply(out, err, code))

    def test_one_row_of_another_status_beside_a_failure_gives_way_to_the_row_of_the_status(self) -> None:
        # Owner, Dec 8 2026: the original status wins and the row of that status takes the shown row's place; only two terminal rows are invalid here.
        for shown, status in (("exited_0", 1), ("exited_1", 2), ("table_maintenance_branches_in_flight", 124)):
            with self.subTest(shown=shown, status=status):
                code, out, err = held(lambda shown=shown, status=status: (held_output.show(shown), status)[1])
                self.assertEqual((status, "", results.line(results.BY_STATUS[status])), (code, out, err))

    def test_a_failure_with_its_own_row_or_no_row_still_ends_with_that_row(self) -> None:
        self.assertEqual((2, "", results.line("exited_2")), held(lambda: held_output.show("exited_2")))
        self.assertEqual((3, "", results.line("exited_3")), held(lambda: 3))

    def test_a_command_that_showed_no_row_and_exited_0_still_ends_with_exited_0(self) -> None:
        self.assertEqual((0, "synthetic product\n", SUCCESS), held(lambda: sys.stdout.write("synthetic product\n") and 0))

    def test_an_unwritable_character_makes_the_reply_invalid_and_is_never_replaced(self) -> None:
        def body() -> int:
            sys.stdout.write("RESULT \udcff\n")
            return 0

        code, out, err = held(body)
        self.assertEqual((0, "", invalid()), (code, out, err))
        self.assertEqual(Invalid(0), process_reply("RESULT \udcff\n", SUCCESS, 0))


class SparkRunRelaysAnInvalidReply(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = Engine()
        self.enterContext(mock.patch.object(slot, "run_command", self.engine.run_command))
        self.local = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="spark_run_local_")))
        self.enterContext(mock.patch.object(operator_output, "LOCAL_FOLDER", self.local))

    def go(self, status: int, out: str, err: str) -> tuple[int, str, str, str]:
        self.engine.on_start = finishes(status, out, err)
        output, error = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(error):
            code = spark_run.main(["table_maintenance"], running=lambda _: [])
        return code, output.getvalue(), error.getvalue(), (self.local / spark_run.OUTPUT_FILE).read_text()

    def test_an_invalid_reply_at_status_0_ends_with_the_invalid_row_and_writes_no_exited_0(self) -> None:
        for label, error in (
            ("a failed check beside a success row", FAILED_CHECK + SUCCESS),
            ("a traceback", "Traceback (most recent call last):\nRuntimeError: synthetic\n"),
            ("a refusal row", results.line("table_maintenance_branches_in_flight")),
            ("no row", ""),
            ("two success rows", SUCCESS + SUCCESS),
            ("a cut row", SUCCESS.removesuffix("\n")),
        ):
            with self.subTest(label):
                code, out, err, kept = self.go(0, "synthetic product\n", error)
                self.assertEqual((0, "", invalid(), "reply_invalid\n"), (code, out, err, kept))
                self.assertEqual(Invalid(0), process_reply(out, err, code))

    def test_an_invalid_reply_keeps_its_nonzero_status_with_the_invalid_row_and_forwards_no_product(self) -> None:
        for status in (1, 2, 7, 124):
            with self.subTest(status=status):
                code, out, err, kept = self.go(status, "synthetic product\n", results.line(results.BY_STATUS.get(status, "exited_1")))
                self.assertEqual((status, "", invalid(), "reply_invalid\n"), (code, out, err, kept))
                self.assertEqual(Invalid(status), process_reply(out, err, code))
        code, out, err, kept = self.go(7, "synthetic product\n", "Traceback\n")
        self.assertEqual((7, "", invalid(), "reply_invalid\n"), (code, out, err, kept))

    def test_an_explicit_invalid_row_survives_nested_boundaries_at_every_status(self) -> None:
        for status in (1, 2, 124):
            for depth in (1, 2, 3):

                def body(status: int = status) -> int:
                    held_output.show(results.INVALID)
                    return status

                nested: Callable[[], int | None] = body
                for _ in range(depth):
                    nested = functools.partial(held_output.run_held, nested)
                code, out, err = held(nested)
                self.assertEqual((status, "", invalid()), (code, out, err), (status, depth))
                self.assertEqual(Invalid(status), process_reply(out, err, code))

    def test_a_whole_reply_still_passes_with_its_product(self) -> None:
        self.assertEqual((0, "synthetic product\n", SUCCESS, "exited_0\n"), self.go(0, "synthetic product\n", SUCCESS))
        self.assertEqual(Refused("exited_1"), process_reply("", results.line("exited_1"), 1))

    def test_standard_output_is_forwarded_byte_for_byte(self) -> None:
        code, out, _, _ = self.go(0, "one\rtwo\r\nthree", SUCCESS)
        self.assertEqual((0, "one\rtwo\r\nthree"), (code, out))


class TheReadersOfAProductTakeItAsItIs(unittest.TestCase):
    def test_a_product_whose_last_line_is_cut_gives_no_reply_and_no_newline_is_added_to_make_it_whole(self) -> None:
        whole, cut = 'RESULT {"synthetic": 1}\n', 'RESULT {"synthetic": 1}'
        self.assertEqual({"synthetic": 1}, read_reply(whole, {"synthetic": int}))
        self.assertIsNone(read_reply(cut, {"synthetic": int}))
        self.assertIsNone(read_reply("", {"synthetic": int}))

    def test_a_document_comes_from_the_whole_reply_of_a_job_only(self) -> None:
        whole, cut = 'RESULT {"synthetic": 1}\n', 'RESULT {"synthetic": 1}'
        self.assertEqual({"synthetic": 1}, job_document(0, whole, SUCCESS, row="exited_0"))
        self.assertEqual({}, job_document(0, cut, SUCCESS, row="exited_0"))
        self.assertEqual({}, job_document(0, whole, "", row="exited_0"))
        self.assertEqual({}, job_document(0, whole, "Traceback (most recent call last):\n" + SUCCESS, row="exited_0"))
        self.assertEqual({}, job_document(0, whole + whole, SUCCESS, row="exited_0"))


class TheCommandsThatFeedTheReaderDoNotChangeTheBytes(unittest.TestCase):
    def shim(self, body: str) -> dict[str, str]:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="shim_")))
        program = folder / "docker"
        program.write_text(f"#!/bin/sh\n{body}\n")
        program.chmod(program.stat().st_mode | stat.S_IXUSR)
        return {"PATH": f"{folder}:/bin:/usr/bin"}

    def test_the_docker_of_the_spark_slot_gives_the_bytes_that_the_job_wrote(self) -> None:
        env = self.shim("printf 'a\\rb\\r\\nc\\377'; printf 'e\\rf\\377' >&2")
        done = slot.local_docker(env)(["x"], 10)
        self.assertEqual(b"a\rb\r\nc\xff", os.fsencode(done.stdout))
        self.assertEqual(b"e\rf\xff", os.fsencode(done.stderr))
        self.assertEqual(Invalid(0), process_reply(done.stdout, done.stderr, 0))

    def test_a_reply_with_a_carriage_return_before_its_row_is_no_row(self) -> None:
        env = self.shim("printf 'the command finished\\r\\n' >&2")
        done = slot.local_docker(env)(["x"], 10)
        self.assertEqual(Invalid(0), process_reply(done.stdout, done.stderr, 0))

    @unittest.skipUnless(present("catalog_proof"), SKIPPED)
    def test_the_catalog_proof_runner_gives_the_exact_bytes_also_without_its_exact_flag(self) -> None:
        runner = import_runner("catalog_proof")
        local = runner.Local(Path("compose"), Path("secrets"), "synthetic")
        code, out, err = local.run([sys.executable, "-c", "import sys; sys.stdout.buffer.write(b'a\\r'); sys.stderr.buffer.write(b'b\\r\\n')"])
        self.assertEqual((0, "a\r", "b\r\n"), (code, out, err))


if __name__ == "__main__":
    unittest.main()
