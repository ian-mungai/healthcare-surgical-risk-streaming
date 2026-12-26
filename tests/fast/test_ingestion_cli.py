"""The ingestion command line, run through ``main`` with the stand-in store in the place of S3.

Every refusal exits 1 with its cause on standard error and raises nothing: an input error is reported, never a traceback, and no message echoes a value of
an input. Each case has the passing run of the same three commands as its control.

A failed check's result file holds one code of the result table for each kind of fault and nothing else (owner, Dec 8 2026), and the two readers of the
runners take no other file. The gate ends with the row of its refusal's cause, so the runner credits a substituted version with that row alone.
"""

from __future__ import annotations

import ast
import contextlib
import dataclasses
import io
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import aws_cli, results
from scripts.ingestion import cli, gate
from scripts.ingestion.notice import Cause, Code
from scripts.process import CompletedProcess, TimeoutExpired
from scripts.project_config import ConfigurationError
from tests.fast.ingestion_support import Landed, landed_set, pin_the_synthetic_list, tracked_pin
from tests.fast.memory_store import MemoryStore
from tests.fast.runner_import import import_runner

MARKER = "private-value"
PIN_LIST_KEY = "vitaldb/1.0.0/SHA256SUMS.txt"
CONFIGURATION = {"AWS_PROFILE": "example_profile", "AWS_REGION": "us-west-2", "S3_BUCKET": "example-bucket"}
FAILED_CODES = ["ingestion_check_checksum_differs", "ingestion_check_missing"]
# The whole result file of a failed check with those two kinds of fault.
FAILED_RESULT = '{\n "format": "check_failed_1",\n "problems": [\n  "ingestion_check_checksum_differs",\n  "ingestion_check_missing"\n ]\n}\n'


def setUpModule() -> None:
    pin_the_synthetic_list()


class Workspace:
    """The files of one run of the commands: the selection, the publisher's list, the pairing records, the result and the reference."""

    def __init__(self, folder: str, landed: Landed) -> None:
        self.landed = landed
        self.folder = Path(folder)
        selection = landed.selection
        self.selection_document: dict[str, Any] = {
            "name": selection.name,
            "release": selection.release,
            "source_bucket": selection.source_bucket,
            "source_prefix": selection.source_prefix,
            "measurement_period": selection.measurement_period,
            "checksum_list": {"key": selection.checksum_list_key, "sha256": selection.checksum_list_sha256},
            "files": list(selection.files),
        }
        self.selection = self.write("selection.json", json.dumps(self.selection_document))
        self.checksum_list = self.folder / "SHA256SUMS.txt"
        self.checksum_list.write_bytes(landed.list_bytes)
        self.pairings = self.write("pairings.json", json.dumps([dataclasses.asdict(record) for record in landed.pairings()]))
        self.result = self.folder / "result.json"
        self.reference = self.folder / "reference.json"

    def write(self, name: str, text: str) -> Path:
        path = self.folder / name
        path.write_text(text)
        return path

    def run(self, *arguments: str, store: MemoryStore | None = None) -> tuple[int, str, str]:
        output, errors = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(cli, "load_configuration", return_value=CONFIGURATION),
            mock.patch.object(cli, "S3Store", return_value=store or self.landed.store),
            contextlib.redirect_stdout(output),
            contextlib.redirect_stderr(errors),
        ):
            code = cli.main(list(arguments))
        return code, output.getvalue(), errors.getvalue()

    def check(self) -> tuple[int, str, str]:
        return self.run(
            "check",
            "--selection",
            str(self.selection),
            "--checksum-list",
            str(self.checksum_list),
            "--pairings",
            str(self.pairings),
            "--result",
            str(self.result),
        )

    def publish(self) -> tuple[int, str, str]:
        return self.run("publish", "--selection", str(self.selection), "--result", str(self.result), "--reference", str(self.reference))

    def verify(self, *keys: str) -> tuple[int, str, str]:
        return self.run("verify", "--reference", str(self.reference), *[argument for key in keys for argument in ("--source-key", key)])


class CommandTest(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="ingestion_cli_")
        self.addCleanup(folder.cleanup)
        self.work = Workspace(folder.name, landed_set())

    def refused(self, outcome: tuple[int, str, str], row: str) -> None:
        """The command failed with exactly the one line of ``row`` and that row's status, and printed nothing else."""
        self.assertEqual((results.TABLE[row].status, "", results.line(row)), outcome)

    def test_a_failed_check_ends_with_the_check_failed_row_alone(self) -> None:
        records = [dataclasses.asdict(record) for record in self.work.landed.pairings()]
        kept = [record for record in records if record["source_key"].endswith("clinical_data.csv")]
        self.work.write("pairings.json", json.dumps(kept))
        self.work.landed.land("clinical_data.csv", b"x" * self.work.landed.sizes["clinical_data.csv"])
        code, output, errors = self.work.check()
        self.assertEqual((1, ""), (code, output))
        # Each finding and the progress lines are held and dropped: the result is the one row that the runner reads, with no file and no figure.
        self.assertEqual(results.line("notice_check_failed"), errors)

    def failed_check(self) -> dict[str, Any]:
        """A check of a set with two kinds of fault, two files of one of them, and the document of its result file."""
        records = [dataclasses.asdict(record) for record in self.work.landed.pairings()]
        kept = [record for record in records if record["source_key"].endswith("clinical_data.csv")]
        self.work.write("pairings.json", json.dumps(kept))
        self.work.landed.land("clinical_data.csv", b"x" * self.work.landed.sizes["clinical_data.csv"])
        self.refused(self.work.check(), "notice_check_failed")
        document: dict[str, Any] = json.loads(self.work.result.read_text())
        return document

    def test_a_failed_check_keeps_one_code_for_each_kind_of_fault_and_no_key_place_bucket_or_version(self) -> None:
        self.failed_check()
        self.assertEqual(FAILED_RESULT, self.work.result.read_text())
        self.assertEqual([FAILED_CODES, True], [list(FAILED_CODES), set(FAILED_CODES) <= set(results.TABLE)])

    def test_the_result_of_a_failed_check_publishes_nothing_and_says_that_the_check_did_not_pass(self) -> None:
        self.failed_check()
        self.refused(self.work.publish(), "notice_not_passed")
        self.assertFalse(self.work.reference.exists())

    def test_a_result_file_of_the_passed_form_that_lists_a_finding_publishes_nothing(self) -> None:
        self.assertEqual(0, self.work.check()[0])
        document = json.loads(self.work.result.read_text())
        document["findings"] = [{"position": 1, "cause": "missing", "source_key": ""}]
        self.work.write("result.json", json.dumps(document))
        self.refused(self.work.publish(), "notice_not_passed")

    def test_control_the_three_commands_pass_for_a_complete_landed_set(self) -> None:
        self.assertEqual(0, self.work.check()[0])
        self.assertEqual(0, self.work.publish()[0])
        code, output, _ = self.work.verify()
        self.assertEqual(0, code)
        self.assertIn("verified: 3 object versions", output)

    def test_an_input_file_that_cannot_be_used_is_reported_and_the_command_exits_1(self) -> None:
        self.work.selection.unlink()
        self.refused(self.work.check(), "notice_cannot_read")

    def test_a_selection_a_pairing_file_a_result_and_a_reference_that_are_not_valid_are_reported(self) -> None:
        self.work.write("selection.json", json.dumps({**self.work.selection_document, MARKER: 1}))
        self.refused(self.work.check(), "notice_object_fields_optional")
        self.work.write("selection.json", json.dumps(self.work.selection_document))
        self.work.write("pairings.json", f'[{{"source_key": "{MARKER}"}}]')
        self.refused(self.work.check(), "notice_object_fields")
        self.work.write("pairings.json", json.dumps([dataclasses.asdict(record) for record in self.work.landed.pairings()]))
        self.work.write("result.json", f"{MARKER}")
        self.refused(self.work.publish(), "notice_not_json")
        self.work.write("reference.json", f"{MARKER}")
        self.refused(self.work.verify(), "notice_not_json")

    def test_a_checksum_list_that_is_not_the_pinned_one_is_reported(self) -> None:
        self.work.checksum_list.write_bytes(self.work.landed.list_bytes + b"\n")
        self.refused(self.work.check(), "notice_list_not_pinned")

    def test_a_failed_check_is_reported_and_its_result_publishes_nothing(self) -> None:
        self.work.landed.land("vital_files/0001.vital", b"another copy with other bytes")
        self.work.write("pairings.json", json.dumps([dataclasses.asdict(record) for record in self.work.landed.pairings()]))
        self.refused(self.work.check(), "notice_check_failed")
        self.refused(self.work.publish(), "notice_not_passed")

    def test_a_publication_that_the_check_did_not_cover_is_reported(self) -> None:
        self.assertEqual(0, self.work.check()[0])
        self.work.write("selection.json", json.dumps({**self.work.selection_document, "measurement_period": "another period"}))
        self.refused(self.work.publish(), "notice_not_this_selection")

    def test_the_gate_ends_with_the_row_of_its_cause_without_echoing_the_key(self) -> None:
        self.assertEqual(0, self.work.check()[0])
        self.assertEqual(0, self.work.publish()[0])
        self.refused(self.work.verify(MARKER), "ingestion_gate_not_in_manifest")
        self.work.landed.land("vital_files/0001.vital", b"a substituted copy of the recording")
        self.refused(self.work.verify(), "ingestion_gate_version_substituted")
        self.work.landed.store.put_delete_marker(self.work.landed.keys["vital_files/0001.vital"])
        self.refused(self.work.verify(), "ingestion_gate_missing")

    def test_a_gate_that_could_not_read_the_manifest_ends_with_the_refusal_of_no_cause(self) -> None:
        self.assertEqual(0, self.work.check()[0])
        self.assertEqual(0, self.work.publish()[0])
        reference = json.loads(self.work.reference.read_text())
        self.work.write("reference.json", json.dumps(reference | {"version_id": "version9999"}))
        self.refused(self.work.verify(), "notice_gate_refused")

    def test_each_cause_that_the_gate_refuses_a_key_for_has_its_own_row(self) -> None:
        calls = [node for node in ast.walk(ast.parse(Path(gate.__file__).read_text())) if isinstance(node, ast.Call)]
        named = [node.args[1] for node in calls if isinstance(node.func, ast.Name) and node.func.id == "Problem"]
        raised = {Cause[argument.attr] for argument in named if isinstance(argument, ast.Attribute)}
        self.assertEqual(len(named), len(raised))
        self.assertEqual(raised, set(cli.GATE_ROWS))
        self.assertEqual([f"ingestion_gate_{cause.value}" for cause in cli.GATE_ROWS], list(cli.GATE_ROWS.values()))
        self.assertEqual(len(raised), len({results.TABLE[code].advice for code in cli.GATE_ROWS.values()}))

    def test_a_full_release_that_is_shortened_is_reported_before_anything_is_read(self) -> None:
        self.enterContext(tracked_pin())
        reversed_range = {"case_files": {"pattern": "vital_files/{:04d}.vital", "first": 6388, "last": 1}}
        one_case_short = {"case_files": {"pattern": "vital_files/{:04d}.vital", "first": 1, "last": 6387}}
        for change, cause in (
            (reversed_range, "notice_case_range"),
            (one_case_short, "notice_full_release_files"),
            ({"checksum_list": {"key": "k", "sha256": "0" * 64}}, "notice_source_not_pin"),
            ({"checksum_list": {"key": PIN_LIST_KEY, "sha256": "0" * 64}}, "notice_source_not_pin"),
        ):
            self.work.write("selection.json", json.dumps(self.full_release(change)))
            with self.subTest(cause=cause):
                self.refused(self.work.check(), cause)
                self.assertEqual([], self.work.landed.store.reads)

    def full_release(self, change: dict[str, Any]) -> dict[str, Any]:
        pin = json.loads(Path("tests/fixtures/vitaldb/release.json").read_text())
        document: dict[str, Any] = {
            "name": "full_release",
            "release": "1.0.0",
            "source_bucket": pin["source"]["bucket"],
            "source_prefix": pin["source"]["release_path"],
            "measurement_period": "2016-08 to 2017-06",
            "checksum_list": {"key": pin["checksum_list"]["key"], "sha256": pin["checksum_list"]["sha256"]},
            "files": ["clinical_data.csv", "lab_data.csv"],
            "case_files": {"pattern": "vital_files/{:04d}.vital", "first": 1, "last": 6388},
        }
        return document | change

    def test_a_selected_file_that_the_list_does_not_name_is_reported_by_its_cause_and_never_echoed(self) -> None:
        files = [*self.work.selection_document["files"], f"{MARKER}.csv"]
        self.work.write("selection.json", json.dumps({**self.work.selection_document, "files": files}))
        self.refused(self.work.check(), "notice_check_failed")
        problems = ["ingestion_check_missing", "ingestion_check_not_in_checksum_list"]
        self.assertEqual({"format": "check_failed_1", "problems": problems}, json.loads(self.work.result.read_text()))

    def test_a_malformed_source_prefix_is_refused_before_anything_is_read_and_never_echoed(self) -> None:
        for prefix in (f"{MARKER} x/", f"vitaldb/../{MARKER}/", f"vitaldb/./{MARKER}/", f"vitaldb//{MARKER}/", f"/{MARKER}/", MARKER, "/"):
            self.work.write("selection.json", json.dumps({**self.work.selection_document, "source_prefix": prefix}))
            with self.subTest(prefix=prefix):
                self.refused(self.work.check(), "notice_source_not_pin")
                self.assertFalse(self.work.result.exists())
                self.assertEqual([], self.work.landed.store.reads)

    def test_a_command_line_that_is_not_valid_is_refused_without_echoing_it(self) -> None:
        for arguments in ([MARKER], ["check", f"--{MARKER}"], ["verify", "--reference", "r.json", MARKER], []):
            errors = io.StringIO()
            with self.subTest(arguments=arguments), contextlib.redirect_stderr(errors):
                self.assertEqual((2, results.line("notice_usage")), (cli.main(arguments), errors.getvalue()))

    def test_a_configuration_error_is_reported(self) -> None:
        errors = io.StringIO()
        with mock.patch.object(cli, "load_configuration", side_effect=ConfigurationError(".env is missing")), contextlib.redirect_stderr(errors):
            self.assertEqual(1, cli.main(["verify", "--reference", str(self.work.reference)]))
        self.assertIn(".env is missing", errors.getvalue())


class AwsFailureTest(unittest.TestCase):
    """A failed AWS call is reported through the real AWS helper with one fixed notice: a data command keeps no text of the AWS command line (lead rule E4,
    item 3), on a failure and on a timeout."""

    def verify(self, child: mock.Mock) -> tuple[int, str, list[str]]:
        with tempfile.TemporaryDirectory(prefix="ingestion_cli_aws_") as folder:
            reference = Path(folder) / "reference.json"
            sha256 = "0" * 64
            reference.write_text(json.dumps({"bucket": "example-bucket", "key": f"manifests/probe_set/{sha256}.json", "version_id": "v1", "sha256": sha256}))
            raw = Path(folder) / "raw_errors"
            errors = io.StringIO()
            with (
                mock.patch.object(cli, "load_configuration", return_value=CONFIGURATION),
                mock.patch.object(aws_cli, "run_command", child),
                mock.patch.object(aws_cli, "RAW_ERRORS", raw),
                contextlib.redirect_stderr(errors),
            ):
                code = cli.main(["verify", "--reference", str(reference)])
            kept = sorted(path.name for path in raw.rglob("*")) if raw.exists() else []
        self.assertTrue(child.called)
        return code, errors.getvalue(), kept

    def test_a_failed_call_keeps_no_error_text_and_shows_the_fixed_notice(self) -> None:
        failed = CompletedProcess(["aws"], 255, "", "An error occurred (AccessDenied) when calling the ListObjectVersions operation: denied\n")
        self.assertEqual((1, f"{Code.AWS_FAILED.value}\n", []), self.verify(mock.Mock(return_value=failed)))

    def test_a_timed_out_call_keeps_no_partial_error_text(self) -> None:
        timeout = TimeoutExpired(["aws"], 5, stderr=b"An error occurred (AccessDenied) partial")
        self.assertEqual((1, f"{Code.AWS_TIMED_OUT.value}\n", []), self.verify(mock.Mock(side_effect=timeout)))


class RunnersReadTheWholeResult(unittest.TestCase):
    """The two runners judge a refusal from the whole of what the command ended with and kept."""

    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ingestion_cli_runner_")))
        self.result = self.folder / "result.json"

    def readers(self) -> list[tuple[str, Any]]:
        return [("ingestion_check", import_runner("ingestion_check").fault_kinds), ("ingestion_host", import_runner("ingestion_host").fault_kinds)]

    def test_each_reader_takes_the_kinds_of_a_failed_check_s_file(self) -> None:
        self.result.write_text(FAILED_RESULT)
        for name, reader in self.readers():
            with self.subTest(name):
                self.assertEqual({Cause.CHECKSUM_DIFFERS, Cause.MISSING}, reader(self.result))

    def test_each_reader_takes_no_file_that_holds_anything_else(self) -> None:
        document = json.loads(FAILED_RESULT)
        old_finding = {"source_key": "vitaldb/1.0.0/clinical_data.csv", "cause": "missing"}
        others = {
            "an extra field": document | {"extra": "synthetic detail"},
            "the earlier findings": {"findings": [old_finding | {"extra": "synthetic detail"}]},
            "findings beside the codes": document | {"findings": [old_finding]},
            "an unknown code": document | {"problems": [*FAILED_CODES, "ingestion_check_synthetic"]},
            "a value among the codes": document | {"problems": [*FAILED_CODES, "vitaldb/1.0.0/clinical_data.csv"]},
            "no code": document | {"problems": []},
            "a code twice": document | {"problems": [FAILED_CODES[0], *FAILED_CODES]},
            "another order": document | {"problems": list(reversed(FAILED_CODES))},
            "another format": document | {"format": "check_failed_2"},
        }
        texts = {name: json.dumps(other, indent=1, sort_keys=True) + "\n" for name, other in others.items()}
        texts["a repeated field"] = FAILED_RESULT.replace('"format"', '"format": "synthetic detail",\n "format"')
        texts["more after the file"] = FAILED_RESULT + "synthetic detail\n"
        texts["not text"] = "\udcff"
        for name, reader in self.readers():
            for what, text in texts.items():
                with self.subTest(name=name, what=what):
                    self.result.write_bytes(text.encode("utf-8", "surrogateescape"))
                    self.assertIsNone(reader(self.result))
            with self.subTest(name=name, what="no file"):
                self.assertIsNone(reader(self.folder / "absent.json"))

    def test_the_check_runner_credits_a_substitution_only_with_its_own_row(self) -> None:
        runner = import_runner("ingestion_check")
        work = Workspace(str(self.folder), landed_set())
        self.assertEqual((0, 0), (work.check()[0], work.publish()[0]))
        relative = next(iter(work.landed.keys))
        present = work.landed.selection.source_prefix + relative
        other, out, err = work.verify("synthetic_source_key_not_in_manifest")
        self.assertNotEqual(runner.SUBSTITUTED, runner.reply_row(out, err, other))
        work.landed.land(relative, b"synthetic replacement")
        code, out, err = work.verify(present)
        self.assertEqual((results.TABLE[runner.SUBSTITUTED].status, runner.SUBSTITUTED), (code, runner.reply_row(out, err, code)))
        self.assertEqual("ingestion_gate_version_substituted", runner.SUBSTITUTED)


if __name__ == "__main__":
    unittest.main()
