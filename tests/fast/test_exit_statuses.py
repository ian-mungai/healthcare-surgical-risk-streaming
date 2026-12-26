"""The original exit status wins (owner, Dec 8 2026): each path exits with the status it had before the one result table, so a row that paths of different
statuses shared is split, and a status that the table has no row for passes through unchanged under one fixed row.

The statuses below are written out by hand from the commands as they were at 42beb17e: the replay program ended every refusal of a command or a request with
2, its gate with 3 and a comparison that did not pass with 1.
"""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import results
from scripts.held_output import run_held
from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.manifest import ManifestError
from scripts.ingestion.notice import Code, Notice, Refusal
from scripts.ingestion.store import StoreError
from tests.fast.test_replay_serve import RECORD, program
from tests.fast.whole_reply import reply_row


def shown(call: Any) -> tuple[int, str]:
    """The status and standard error of ``call``; a reply that writes on standard output is no refusal of one row, so it fails here."""
    with contextlib.redirect_stderr(io.StringIO()) as err, contextlib.redirect_stdout(io.StringIO()) as out:
        code = call()
    if out.getvalue():
        raise AssertionError("the command wrote on standard output")
    return code, err.getvalue()


def replay_errors() -> dict[str, BaseException]:
    from replay.events.identity import IdentityError

    return {
        "an operating system error": OSError("synthetic"),
        "a value error": ValueError("synthetic"),
        "an arithmetic error": ZeroDivisionError("synthetic"),
        "a runtime error": RuntimeError("synthetic"),
        "a notice of an output that exists": ClosedInputError(Notice(Code.OUTPUT_EXISTS)),
        "a notice of the store": StoreError(Notice(Code.READ_ONLY_STORE)),
        "a manifest error": ManifestError(Notice(Code.MANIFEST_UNREADABLE)),
        "more rooms than partitions": IdentityError("synthetic").coded(Refusal.ROOMS_OVER_PARTITIONS),
        "an error that the table does not name": NotImplementedError("synthetic"),
    }


class ReplayStatuses(unittest.TestCase):
    def setUp(self) -> None:
        self.cli = program()
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="exit_statuses_")))
        self.record = folder / "run.json"
        self.record.write_text(json.dumps(RECORD))
        self.folder = folder

    def run_command(self, error: BaseException) -> tuple[int, str]:
        with mock.patch.dict(self.cli.COMMANDS, {"run": mock.Mock(side_effect=error)}):
            return shown(lambda: self.cli.main(["run", "--run-record", str(self.record)]))

    def test_every_refusal_of_a_command_exits_2_with_one_table_line_of_that_status(self) -> None:
        for label, error in replay_errors().items():
            with self.subTest(label):
                code, err = self.run_command(error)
                row = reply_row("", err, code)
                self.assertIsNotNone(row, err)
                self.assertEqual((2, 2), (code, results.TABLE[str(row)].status), err)

    def test_the_row_still_names_the_cause_when_other_commands_share_it(self) -> None:
        for label, error, base in (
            ("os", OSError("synthetic"), "os_error"),
            ("output exists", ClosedInputError(Notice(Code.OUTPUT_EXISTS)), "notice_output_exists"),
            ("store", StoreError(Notice(Code.READ_ONLY_STORE)), "notice_read_only_store"),
        ):
            with self.subTest(label):
                self.assertEqual((2, results.line(f"replay_stopped_{base}")), self.run_command(error))

    def test_a_row_that_only_the_replay_ends_with_keeps_its_code_at_status_2(self) -> None:
        from replay.events.identity import IdentityError

        error = IdentityError("synthetic").coded(Refusal.ROOMS_OVER_PARTITIONS)
        self.assertEqual((2, results.line("rooms_over_partitions")), self.run_command(error))

    def test_a_request_of_the_service_that_stops_is_kept_as_failed_with_2(self) -> None:
        with (
            mock.patch.object(self.cli, "queued_record"),
            mock.patch.object(self.cli, "inside_state"),
            mock.patch.object(self.cli, "replay_record", side_effect=OSError("synthetic")),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            outcome = self.cli.run_request(self.folder / "request.json", lambda: None, mock.Mock(), self.folder)
        self.assertEqual(("failed", 2, "replay_stopped_os_error"), (outcome.kind, outcome.exit_code, outcome.error))

    def test_a_row_that_no_replay_list_names_still_exits_2(self) -> None:
        from replay.service.serve import stopped_row

        self.assertEqual("replay_stopped_unlisted", stopped_row("bronze_decode_refused"))
        for code in results.TABLE:
            with self.subTest(code=code):
                self.assertEqual(2, results.TABLE[stopped_row(code)].status)


class TagUsageStatuses(unittest.TestCase):
    """A value of the tag command line that it cannot use is wrong usage, status 2, and no request is sent."""

    def test_a_run_id_a_hash_or_a_deadline_that_cannot_be_used_exits_2_with_a_row_of_that_status(self) -> None:
        from scripts.stack import tags

        for label, run_id, merged, extra, row in (
            ("a short hash", "synthetic_run", "short", [], "tags_usage_hash"),
            ("a run ID with a space", "invalid name", "a" * 64, [], "tags_usage_run_id"),
            ("a deadline of 0", "synthetic_run", "a" * 64, ["--deadline-seconds", "0"], "the_deadline_must_be_a_finite"),
        ):
            argv = ["tag", "--run-id", run_id, "--hash", merged, "--run-folder", "synthetic_folder", *extra]
            with (
                self.subTest(label),
                mock.patch.dict("os.environ", {"NESSIE_URI": "http://synthetic.invalid/api/v2"}),
                mock.patch.object(tags, "TagClient") as client,
            ):
                self.assertEqual((2, results.line(row)), shown(lambda argv=argv: tags.main(argv)))
                client.assert_not_called()


class PublishStatuses(unittest.TestCase):
    """A publish that stopped on a Docker command exits with that command's status."""

    def test_the_docker_status_is_the_command_s_status(self) -> None:
        from scripts import operator_output
        from scripts.images import publish

        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="exit_statuses_"))).resolve()
        for status, code, row in ((None, 1, "publish_stopped"), (1, 1, "publish_stopped"), (125, 125, "exited_125"), (45, 45, "unlisted_status")):
            with (
                self.subTest(status=status),
                mock.patch.object(operator_output, "LOCAL_FOLDER", folder),
                mock.patch.object(publish, "default_settings"),
                mock.patch.object(publish, "publish", side_effect=publish.PublishError("synthetic", status)),
            ):
                self.assertEqual((code, results.line(row)), shown(lambda: publish.main([])))


class ClosedStandardStreams(unittest.TestCase):
    """A process started with a standard stream closed (``>&-``) has ``None`` for it: the command still ends with its row and its status, and what it wrote
    to the closed stream goes nowhere, as it did before the boundary."""

    def test_a_closed_standard_output_ends_the_command_with_its_row_and_status(self) -> None:
        def body() -> int:
            sys.stdout.write("a product\n")
            return 0

        for ended, status, row in ((body, 0, "exited_0"), (lambda: 1, 1, "exited_1")):
            with self.subTest(status=status), mock.patch.object(sys, "stdout", None), contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(status, run_held(ended))
                self.assertEqual(results.line(row), err.getvalue())

    def test_a_closed_standard_error_ends_the_command_with_its_status(self) -> None:
        out = io.StringIO()
        with mock.patch.object(sys, "stderr", None), contextlib.redirect_stdout(out):
            self.assertEqual(0, run_held(lambda: sys.stdout.write("a product\n") and 0))
        self.assertEqual("a product\n", out.getvalue())


class UnlistedStatuses(unittest.TestCase):
    """A child's status with no row of its own is the command's status, under the one fixed row."""

    def test_the_number_is_never_replaced(self) -> None:
        for status in (5, 6, 42, 88, 139, -9):
            for label, body in (("returned", lambda status=status: status), ("exited", lambda status=status: sys.exit(status))):
                with self.subTest(status=status, label=label):
                    self.assertEqual((status, results.line("unlisted_status")), shown(lambda body=body: run_held(body)))

    def test_a_status_with_a_row_ends_with_that_row(self) -> None:
        for status, row in ((1, "exited_1"), (2, "exited_2"), (3, "exited_3"), (4, "exited_4"), (124, "exited_124"), (137, "exited_137")):
            with self.subTest(status=status):
                self.assertEqual((status, results.line(row)), shown(lambda status=status: run_held(lambda: status)))

    def test_a_job_of_the_spark_run_command_with_an_unlisted_status_and_no_row_keeps_its_number_and_the_invalid_row_is_kept(self) -> None:
        from scripts import operator_output
        from scripts.process import CompletedProcess
        from scripts.stack import spark_run

        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="exit_statuses_"))).resolve()
        with (
            mock.patch.object(operator_output, "LOCAL_FOLDER", folder),
            mock.patch.object(spark_run, "settings_from_environment"),
            mock.patch.object(spark_run, "load_limits"),
            mock.patch.object(spark_run, "rendered_environment", return_value={}),
            mock.patch.object(spark_run, "run_in_slot", return_value=CompletedProcess(["docker"], 42, "", "synthetic")),
        ):
            result = shown(lambda: spark_run.main(["record_load"]))
        self.assertEqual((42, results.line("reply_invalid")), result)
        self.assertEqual("reply_invalid\n", (folder / spark_run.OUTPUT_FILE).read_text())


if __name__ == "__main__":
    unittest.main()
