"""Each changed runner check of a hidden refusal passes on the refusal of the step, event, case and code that it plants, and on nothing else.

Each check is driven offline with a stand-in stack. The refusal that it reads is made by the real code of its source: the tag step's ``main``, the table
maintenance job (``maintain`` and ``main``, and the planted damage script of the runner), the Bronze decoder job's ``main`` over the real check of planted
case files, the replay program's ``main`` and ``submit`` command and the catalog proof job's ``main``. A wrong refusal and a missing one must not pass. The
runners are Git-ignored, so a class is skipped where its runner is not present.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import json
import os
import sys
import tempfile
import unittest
from collections.abc import Callable, Sequence
from pathlib import Path
from subprocess import CompletedProcess
from types import SimpleNamespace
from typing import Any
from unittest import mock

from replay.service.check import OBSERVED_FORMAT
from replay.service.serve import submit_command
from scripts import results
from scripts.held_output import run_held
from scripts.ingestion.gate import GateRefused, Problem
from scripts.ingestion.notice import Cause, Code, Notice, Refusal
from scripts.stack import tags
from scripts.stack.trino import TrinoClient
from spark import session as spark_session
from spark.jobs import catalog_proof, table_maintenance
from spark.maintenance import RetentionError
from tests.fast import gate_issued, proven_gate, run_registry
from tests.fast import test_table_maintenance as maintenance
from tests.fast.fake_vitaldb import installed
from tests.fast.nessie_stand_in import HASH_TWO as TAGGED_HASH
from tests.fast.runner_import import import_runner, present
from tests.fast.test_refusal_codes import HASH_ONE, HASH_TWO, RUN_ID, FakeNessie
from tests.fast.test_replay_serve import RECORD, program
from tests.fast.test_runner_minimal_runners import SKIPPED, minimal

with installed():
    bronze_job = importlib.import_module("spark.jobs.bronze_decode")
    library = importlib.import_module("spark.bronze.library")

PROPERTY_TABLE = "catalog_proof.numbers"


def observations(record: Any) -> dict[str, bool]:
    return {item.case: item.passed for item in record.observations}


def captured(call: Callable[[], int]) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = call()
    return code, out.getvalue(), err.getvalue()


# The table maintenance job.


def refusal_of(properties: dict[str, str | None] | None = None, *, side: bool = False) -> RetentionError:
    """The refusal that ``maintain`` raises for one table with ``properties``, or for a branch in the way when ``side``."""
    rewrites = maintenance.Rewrites({PROPERTY_TABLE: properties or maintenance.SAFE})
    try:
        rewrites.run([], maintenance.stand_in((PROPERTY_TABLE,), side=side))
    except RetentionError as error:
        return error
    raise AssertionError("maintain did not refuse")


def job_output(error: RetentionError) -> tuple[int, dict[str, Any], tuple[str, str]]:
    """The exit code, result and both streams of the job's ``main`` for the refusal ``error``, as the runner's ``maintenance`` returns them."""

    def run() -> int:
        with mock.patch.object(table_maintenance, "start_deadline"), mock.patch.object(table_maintenance, "maintain", side_effect=error):
            return table_maintenance.main([])

    code, out, err = captured(run)
    return code, {}, (out, err)


def damage_output(script: str, *, outage: bool) -> tuple[int, dict[str, Any], tuple[str, str]]:
    """What the runner's planted damage script writes when it runs the real job over one tagged table. With ``outage`` the warehouse answers no read from the
    start, so the job fails on its read before the rewrite and the script never reaches its deletion."""
    folder = tempfile.TemporaryDirectory(prefix="refusal_damage_")
    metadata = Path(folder.name) / "m.json"
    metadata.write_text("{}")
    nessie = maintenance.stand_in((PROPERTY_TABLE,))
    nessie.references["run-a"] = ("TAG", TAGGED_HASH)
    session = mock.MagicMock()
    session.table.return_value.selectExpr.return_value.collect.return_value = [{"rows": 1, "checksum": 1}]

    def iceberg_table(_: Any, name: str) -> Any:
        if name.startswith("pin") and (outage or not metadata.exists()):
            raise RuntimeError("planted detail of a read that failed")
        loaded = mock.Mock(properties=lambda: maintenance.SAFE)
        loaded.currentSnapshot.return_value.snapshotId.return_value = 100
        return loaded

    def compact(*_: Any) -> dict[str, Any]:
        return {"rewrite_data_files": {"rewritten_data_files_count": 1}}

    def run() -> int:
        variables = {"NESSIE_URI": "http://nessie.invalid:19120/api/v2", "WAREHOUSE_LOCATION": "file:///warehouse/"}
        patches = (
            mock.patch.object(table_maintenance, "TagClient", lambda *_: nessie),
            mock.patch.object(table_maintenance, "build_session", lambda *_: session),
            mock.patch.object(table_maintenance, "iceberg_table", iceberg_table),
            mock.patch.object(table_maintenance, "compact", compact),
            mock.patch.object(table_maintenance, "start_deadline"),
            mock.patch.dict("os.environ", variables, clear=True),
        )
        with contextlib.ExitStack() as stack:
            for patched in patches:
                stack.enter_context(patched)
            try:
                exec(compile(script % (str(metadata), ["--rewrite-all"]), "planted_damage", "exec"), {})  # noqa: S102 - the runner's own planted script
            except SystemExit as stop:
                return int(stop.code or 0)
        raise AssertionError("the planted script did not exit")

    with folder:
        code, out, err = captured(run)
    return code, {}, (out, err)


def files_reply(*names: str) -> tuple[int, str]:
    """A complete answer of the warehouse listing: its names, then its own end line with their count."""
    return 0, "".join(f"{name}\n" for name in names) + f"FILES {len(names)}\n"


def snapshot_reply(*snapshots: int) -> str:
    """A complete answer of the snapshot script: its snapshots, then its own end line with their count."""
    return "".join(f"SNAPSHOT {snapshot}\n" for snapshot in snapshots) + f"SNAPSHOTS {len(snapshots)}\n"


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class MaintenanceRefusals(unittest.TestCase):
    CASES = ("a private branch in the way", "a table whose gc flag is true", "a table that deletes metadata files after each commit")

    def retention(self, outputs: list[tuple[int, dict[str, Any], tuple[str, str]]]) -> tuple[Any, Any, Any]:
        module = import_runner("snapshot_retention")
        record = minimal(module, "snapshot_retention")
        retention = mock.MagicMock()
        retention.record, retention.run_a, retention.run_b, retention.suffix = record, "a", "b", "0a1b2c3d"
        retention.folders = {"a": Path("a"), "b": Path("b")}
        retention.folder_record.return_value = {"tables": [{"snapshot_id": 1, "metadata_location": "file:/warehouse/m"}]}
        retention.file_set.return_value = set()
        retention.snapshots_on_main.return_value = []
        retention.maintenance.side_effect = outputs + [(0, {}, ("", ""))] * 2
        retention.references.return_value = {"run-a": "1", "run-b": "2"}
        retention.trino_at.return_value = ([], 1, True)
        retention.file_exists.return_value = True
        retention.python_job.return_value = (0, "PROPERTIES ['gc.enabled'] false\n", "")
        retention.properties_at_main.side_effect = lambda: module.Retention.properties_at_main(retention)
        return module, record, retention

    def drive(self, outputs: list[tuple[int, dict[str, Any], tuple[str, str]]], branches: tuple[str, ...] = ("main",)) -> dict[str, bool]:
        module, record, retention = self.retention(outputs)
        listed = {name: "1" * 64 for name in branches}
        with mock.patch.object(module, "list_references", return_value=listed):
            module.Retention.maintenance_cases(retention)
        return observations(record)

    def real(self) -> list[tuple[int, dict[str, Any], tuple[str, str]]]:
        return [
            job_output(refusal_of(side=True)),
            job_output(refusal_of(maintenance.UNSAFE_GC)),
            job_output(refusal_of(maintenance.UNSAFE_DELETE)),
        ]

    def test_each_case_passes_on_the_real_refusal_of_what_it_plants(self) -> None:
        found = self.drive(self.real())
        for case in self.CASES:
            with self.subTest(case=case):
                self.assertTrue(found[case])

    def test_a_setter_that_enables_metadata_deletion_and_leaves_gc_disabled_does_not_pass_the_gc_case(self) -> None:
        outputs = self.real()
        outputs[1] = job_output(refusal_of(maintenance.UNSAFE_DELETE))
        self.assertFalse(self.drive(outputs)["a table whose gc flag is true"])

    def test_the_refusal_of_another_case_or_no_refusal_does_not_pass(self) -> None:
        real = self.real()
        for label, outputs in (
            ("another case's", [real[2], real[0], real[1]]),
            ("missing", [(1, {}, ("", "a Spark line\n"))] * 3),
            ("passing", [(0, {}, ("", ""))] * 3),
        ):
            found = self.drive(list(outputs))
            for case in self.CASES:
                with self.subTest(outputs=label, case=case):
                    self.assertFalse(found[case])

    def test_an_expected_row_beside_another_row_of_the_job_does_not_pass(self) -> None:
        extra = results.line("table_maintenance_catalog_error")
        found = self.drive([(code, out, (streams[0], streams[1] + extra)) for code, out, streams in self.real()])
        for case in self.CASES:
            with self.subTest(case=case):
                self.assertFalse(found[case])

    def read_through(
        self, files: list[tuple[int, str]], snapshots: Sequence[int | tuple[int, str]], file_sets: list[set[str]] | None = None
    ) -> tuple[Any, Any]:
        """The real file and snapshot reads of the runner over stand-in one-offs: ``files`` are the answers of the volume one-offs in order (the last one
        repeats) and ``snapshots`` the answers of the snapshot scripts in order (the last one repeats): an exit code alone answers the snapshot 1 and its
        count after exit 0 and nothing after any other exit. ``file_sets``, when given, stand in for the file reads themselves, in order (the last one
        repeats). Every maintenance run but the refused three rewrites."""
        module, record, retention = self.retention(self.real())
        rewrite = {"rewrite_data_files": {"rewritten_data_files_count": 1, "added_data_files_count": 1}}
        reads = [{"tag": "run-a", "table": PROPERTY_TABLE}, {"tag": "run-b", "table": PROPERTY_TABLE}]
        done = {"tables": {PROPERTY_TABLE: rewrite}, "tagged_reads_before": reads, "tagged_reads_after": reads}
        retention.maintenance.side_effect = [*self.real(), (0, {"tables": {PROPERTY_TABLE: {"would_rewrite": []}}}, ("", "")), (0, done, ("", ""))]
        # Main moves only with the rewrite of the table maintenance case, the fifth run.
        retention.trunk_hash.side_effect = lambda: str(retention.maintenance.call_count >= 5)
        retention.file_set.side_effect = lambda: module.Retention.file_set(retention)
        sets = list(file_sets or [])
        if sets:
            retention.file_set.side_effect = lambda: sets.pop(0) if len(sets) > 1 else sets[0]
        retention.snapshots_on_main.side_effect = lambda: module.Retention.snapshots_on_main(retention)
        answers, codes = list(files), list(snapshots)
        retention.volume_command.side_effect = lambda script: answers.pop(0) if len(answers) > 1 else answers[0]

        def python_job(code: str, *_: Any) -> tuple[int, str, str]:
            if code == module.SNAPSHOT_SCRIPT:
                answer = codes.pop(0) if len(codes) > 1 else codes[0]
                exit_code, out = answer if isinstance(answer, tuple) else (answer, snapshot_reply(1) if answer == 0 else "")
                return exit_code, out, ""
            return 0, "PROPERTIES ['gc.enabled'] false\n", ""

        retention.python_job.side_effect = python_job
        with mock.patch.object(module, "list_references", return_value={"main": "1" * 64}):
            module.Retention.maintenance_cases(retention)
        return observations(record), record

    def properties_verdict(self, before: dict[str, str], after: dict[str, str], tail: str = "", main: str = "b" * 64) -> bool:
        """The verdict of the properties case over two real reads of the property script (``table_properties``): ``before`` and ``after`` are the maps that
        the script prints, ``tail`` any text after the second read's count line and ``main`` the hash that main holds when it is read after the compaction
        (the fifth maintenance run): before it, main is at ``a`` * 64."""
        module, record, retention = self.retention(self.real())

        def answer(found: dict[str, str], extra: str = "") -> tuple[int, str, str]:
            return 0, "PROPERTIES " + json.dumps(found, sort_keys=True) + "\n" + f"PROPERTY_COUNT {len(found)}\n" + extra, ""

        retention.python_job.side_effect = [answer(before), answer(after, tail)]
        retention.trunk_hash.side_effect = lambda: main if retention.maintenance.call_count >= 5 else "a" * 64
        with mock.patch.object(module, "list_references", return_value={"main": "1" * 64}):
            module.Retention.maintenance_cases(retention)
        return observations(record)["the table's properties"]

    def test_the_properties_are_compared_without_the_catalog_commit_which_must_be_mains_hash_after_the_compaction(self) -> None:
        # Fix round 10 item 4: Iceberg 1.12.0's NessieUtil adds nessie.commit.id to the properties of a loaded table, so it moves with every commit. The
        # comparison leaves it out, and the read after the compaction must name main's hash read in the same step.
        module = import_runner("snapshot_retention")
        commit = "nessie.commit.id"
        before, after = {**module.SAFE_FLAGS, commit: "a" * 64}, {**module.SAFE_FLAGS, commit: "b" * 64}
        self.assertTrue(self.properties_verdict(before, after))
        for label, first, second, main in (
            ("the commit after is not main's", before, {**module.SAFE_FLAGS, commit: "c" * 64}, "b" * 64),
            ("no commit after", before, dict(module.SAFE_FLAGS), "b" * 64),
            ("another property changed", before, {**after, "write.format.default": "orc"}, "b" * 64),
            ("a property dropped", {**before, "write.format.default": "parquet"}, after, "b" * 64),
            ("a flag turned on", before, {**after, "gc.enabled": "true"}, "b" * 64),
        ):
            with self.subTest(label):
                self.assertFalse(self.properties_verdict(first, second, main=main))

    def test_a_property_read_with_text_after_its_count_is_unproved(self) -> None:
        # Fix round 10 item 5, rule S8: the count line closes the read; any line after it, a blank one too, is no proved read.
        module = import_runner("snapshot_retention")
        found = {**module.SAFE_FLAGS, "nessie.commit.id": "b" * 64}
        whole = "PROPERTIES " + json.dumps(found) + "\n" + f"PROPERTY_COUNT {len(found)}\n"
        self.assertEqual(found, module.table_properties(0, "a line of Spark\n" + whole))
        for tail in ("unexpected follow-on\n", "\n", "PROPERTY_COUNT 3\n"):
            with self.subTest(tail=tail):
                self.assertIsNone(module.table_properties(0, whole + tail))
                self.assertFalse(self.properties_verdict({**found, "nessie.commit.id": "a" * 64}, found, tail))

    def test_a_listing_with_a_row_of_another_form_or_a_blank_line_is_unproved(self) -> None:
        # Fix round 10 item 5, rule S8: every line of a listing is one of its rows or its one end line, which closes it.
        module = import_runner("snapshot_retention")
        self.assertEqual(["a"], module.counted_lines(0, "/w/a\nFILES 1\n", "/w/", "FILES "))
        for out in ("/w/a\nunproved row\nFILES 1\n", "/w/a\nFILES 1\n\n", "\n/w/a\nFILES 1\n", "/w/a\nFILES 1\nmore\n"):
            with self.subTest(out=out):
                self.assertIsNone(module.counted_lines(0, out, "/w/", "FILES "))

    def test_a_snapshot_id_written_twice_in_two_forms_is_no_whole_listing(self) -> None:
        # Fix round 10 item 5: "7" and "07" are one snapshot ID; a listing that names it twice is no proved read.
        module = import_runner("snapshot_retention")
        retention = module.Retention.__new__(module.Retention)
        retention.python_job = lambda *_: (0, "SNAPSHOT 7\nSNAPSHOT 8\nSNAPSHOTS 2\n", "")
        self.assertEqual([7, 8], retention.snapshots_on_main())
        for out in ("SNAPSHOT 7\nSNAPSHOT 07\nSNAPSHOTS 2\n", "SNAPSHOT 07\nSNAPSHOTS 1\n", "SNAPSHOT +7\nSNAPSHOTS 1\n"):
            with self.subTest(out=out):
                retention.python_job = lambda *_, out=out: (0, out, "")
                self.assertIsNone(retention.snapshots_on_main())

    def test_a_file_or_snapshot_listed_twice_is_no_whole_listing(self) -> None:
        # Fix round 9, rule S8: a repeated row is no proved read, though the count line counts it.
        module = import_runner("snapshot_retention")
        self.assertEqual(["a", "b"], module.counted_lines(0, "/w/a\n/w/b\nFILES 2\n", "/w/", "FILES "))
        self.assertIsNone(module.counted_lines(0, "/w/a\n/w/a\nFILES 2\n", "/w/", "FILES "))
        self.assertIsNone(module.counted_lines(0, "SNAPSHOT 7\nSNAPSHOT 7\nSNAPSHOTS 2\n", "SNAPSHOT ", "SNAPSHOTS "))

    def test_a_failed_or_lost_file_read_is_no_empty_folder_and_fails_each_case_that_compares_files(self) -> None:
        cases = (*self.CASES[1:], "a dry run")
        found, _ = self.read_through([files_reply("/w/a")], [0])
        for case in cases:
            with self.subTest(control=case):
                self.assertTrue(found[case])
        for label, code in (("lost", run_registry.LOST_EXIT), ("not launched", run_registry.NOT_LAUNCHED), ("an exit of its own", 2)):
            found, record = self.read_through([(code, "")], [0])
            for case in (self.CASES[0], *cases):
                with self.subTest(read=label, case=case):
                    self.assertFalse(found[case])
            flags = [item for item in record.observations if item.case == "a dry run"][0]
            with self.subTest(read=label, reason="named"):
                self.assertIn("files read", json.dumps(flags.values))

    def test_a_failed_snapshot_read_fails_the_branch_case_and_a_failed_read_before_the_compaction_fails_its_kept_checks(self) -> None:
        self.assertFalse(self.read_through([files_reply("/w/a")], [1])[0][self.CASES[0]])
        written = [files_reply("/w/a")] * 8
        found, _ = self.read_through([*written, files_reply("/w/a"), files_reply("/w/a", "/w/b")], [0])
        self.assertTrue(found["table maintenance"])
        for label, files, snapshots in (
            ("files before", [*written, (run_registry.LOST_EXIT, ""), files_reply("/w/a", "/w/b")], [0]),
            ("files before, not launched", [*written, (run_registry.NOT_LAUNCHED, ""), files_reply("/w/a", "/w/b")], [0]),
            ("snapshots before", [*written, files_reply("/w/a"), files_reply("/w/a", "/w/b")], [1, 0]),
        ):
            with self.subTest(failed=label):
                self.assertFalse(self.read_through(files, snapshots)[0]["table maintenance"])

    def test_a_read_that_exits_0_without_its_own_end_line_or_count_is_a_failed_read_and_fails_each_case_that_uses_it(self) -> None:
        cases = (*self.CASES, "a dry run", "table maintenance")
        complete = [*[files_reply("/w/a")] * 9, files_reply("/w/a", "/w/b")]
        for label, files in (
            ("no file and no end line", [(0, "")]),
            ("names and no end line", [(0, "/w/a\n")]),
            ("a count that is not the names'", [(0, "/w/a\nFILES 2\n")]),
            ("the end line before a name", [(0, "FILES 1\n/w/a\n")]),
            ("a listing with no file after the writes", [(0, "FILES 0\n")]),
            ("the end line without its newline", [(0, "/w/a\nFILES 1")]),
        ):
            found, _ = self.read_through(files, [0])
            for case in cases:
                with self.subTest(files=label, case=case):
                    self.assertFalse(found[case])
        for label, answer in (
            ("no snapshot and no count", (0, "")),
            ("snapshots and no count", (0, "SNAPSHOT 1\n")),
            ("a count that is not the snapshots'", (0, "SNAPSHOT 1\nSNAPSHOTS 2\n")),
            ("no snapshot after the writes", (0, "SNAPSHOTS 0\n")),
            ("the count line without its newline", (0, "SNAPSHOT 1\nSNAPSHOTS 1")),
        ):
            found, _ = self.read_through(complete, [answer])
            for case in (cases[0], cases[-1]):
                with self.subTest(snapshots=label, case=case):
                    self.assertFalse(found[case])

    def test_a_snapshot_that_the_compaction_must_keep_is_kept_only_when_the_complete_read_after_it_holds_it(self) -> None:
        # The file reads stand in whole, so that only the snapshot reads decide the case.
        complete = [*[{"/w/a"}] * 9, {"/w/a", "/w/b"}]
        both = (0, snapshot_reply(1, 2))
        with self.subTest("control"):
            self.assertTrue(self.read_through([], [both], complete)[0]["table maintenance"])
        for label, before, after in (
            ("a partial read before: the second snapshot lost", (0, "SNAPSHOT 1\n"), (0, snapshot_reply(1, 3))),
            ("a complete read before and a partial one after", both, (0, "SNAPSHOT 1\n")),
            ("a complete read after without a kept snapshot", both, (0, snapshot_reply(1, 3))),
            ("the record's snapshot missing after the compaction", (0, snapshot_reply(2)), (0, snapshot_reply(2, 3))),
        ):
            with self.subTest(label):
                self.assertFalse(self.read_through([], [before, both, after], complete)[0]["table maintenance"])

    def test_a_branch_that_the_case_did_not_plant_does_not_pass_the_branch_case(self) -> None:
        self.assertFalse(self.drive(self.real(), branches=("main", "leftover_branch"))["a private branch in the way"])

    def damaged(
        self,
        output: tuple[int, dict[str, Any], tuple[str, str]],
        reads: dict[tuple[str, str], Any] | None = None,
        unpinned: tuple[str, ...] = (),
        recorded: int | None = 2,
        deleted: bool | None = True,
    ) -> bool:
        """The damaged-tag case with the runner's own reads: its methods run on an instance with the job's ``output``, a pin that fails for the tags in
        ``unpinned``, ``recorded`` as the snapshot of the other tag's record, whether the listing of the warehouse shows the metadata file ``deleted`` (None
        for a listing that failed) and the real Trino client over a stand-in wire that answers as ``reads`` says."""
        module = import_runner("snapshot_retention")
        record = minimal(module, "snapshot_retention")
        pinned: list[str] = []
        self.trino = StandInTrino({**TAG_READS, **(reads or {})}, pinned)

        def pin_trino(reference: str, _: str) -> float | None:
            if reference in unpinned:
                return None
            pinned.append(reference)
            return 1.0

        retention = module.Retention.__new__(module.Retention)
        retention.record, retention.run_a, retention.run_b = record, "a", "b"
        retention.folders = {"a": Path("a"), "b": Path("b")}
        snapshots = {"a": 1, "b": recorded}
        # The snapshot that the run's own first write returned, and the metadata file of that snapshot in the run's own warehouse: the damaging case acts
        # only on that proof (test_retention_damage_proof).
        retention.snapshots = {module.ROW_COUNTS[0]: 1}
        metadata = "file:/warehouse/lake/vitals/metadata/00001-0a1b2c3d-0000-4000-8000-000000000000.metadata.json"
        retention.folder_record = lambda folder: {"tables": [{"snapshot_id": snapshots[folder.name], "metadata_location": metadata}]}
        retention.maintenance = mock.Mock(return_value=output)
        kept = metadata.replace("file:/warehouse/", "/w/")
        retention.file_set = lambda: None if deleted is None else {"/w/other"} if deleted else {"/w/other", kept}
        retention.stack = SimpleNamespace(pin_trino=pin_trino)
        retention.env = SimpleNamespace(pin_file="pin.env")
        retention.trino = self.trino
        module.Retention.damaging_case(retention)
        return observations(record)["a tag whose metadata file is deleted after the rewrite"]

    def real_damage(self) -> tuple[int, dict[str, Any], tuple[str, str]]:
        return damage_output(self.script(), outage=False)

    def script(self) -> str:
        return str(import_runner("snapshot_retention").PLANTED_DAMAGE)

    def test_the_damaged_tag_passes_on_the_real_script_s_deletion_and_the_refusal_of_the_read_after_it(self) -> None:
        self.assertTrue(self.damaged(damage_output(self.script(), outage=False)))

    def test_a_warehouse_outage_before_the_damage_is_planted_does_not_pass(self) -> None:
        self.assertFalse(self.damaged(damage_output(self.script(), outage=True), deleted=False))

    def test_the_refusal_with_the_file_still_there_or_an_outage_of_every_tag_does_not_pass(self) -> None:
        output = self.real_damage()
        code, result, (out, err) = output
        self.assertFalse(self.damaged(output, deleted=False))
        self.assertFalse(self.damaged(output, deleted=None), "a listing that failed shows no deletion")
        self.assertFalse(self.damaged(output, reads={("run-b", "sum"): REFUSED}))
        self.assertFalse(self.damaged(output, unpinned=("run-b",)))
        self.assertFalse(self.damaged((0, result, ("", ""))))
        self.assertFalse(self.damaged((code, result, ("a line of a tool\n", err))), "a product beside a refusal is no refusal")
        self.assertFalse(self.damaged((code, result, (out, "a Spark line that names nothing\n" + err))), "a line that is no row is no reply")

    def test_a_damaged_tag_that_trino_was_not_pinned_on_does_not_pass_and_no_statement_is_sent_for_it(self) -> None:
        self.assertFalse(self.damaged(self.real_damage(), unpinned=("run-a",)))
        self.assertNotIn("run-a", [tag for tag, _ in self.trino.sent])

    def test_a_read_of_the_damaged_tag_that_trino_did_not_refuse_with_a_query_error_of_its_own_does_not_pass(self) -> None:
        output = self.real_damage()
        for label, reply in (
            ("a connection that fails", OSError("planted detail")),
            ("a query that does not answer", TimeoutError()),
            ("a gateway's refusal", (502, b"<html>bad gateway</html>")),
            ("a reply that is not JSON", (200, b"not json")),
            ("an error with no name", reply_of({"error": {"message": "planted detail"}})),
            ("rows that are read", finished([[10, 55]])),
            ("the error's name with another message", reply_of({"error": {"errorName": "ICEBERG_MISSING_METADATA", "message": "planted detail"}})),
        ):
            with self.subTest(read=label):
                self.assertFalse(self.damaged(output, reads={("run-a", "sum"): reply}))

    def test_a_damaged_tag_s_error_that_did_not_come_with_http_200_or_holds_no_error_name_of_text_does_not_pass(self) -> None:
        output = self.real_damage()
        named = {"errorName": "ICEBERG_MISSING_METADATA", "message": "planted detail"}
        for label, reply in (
            ("a refusal with HTTP 502", reply_of({"error": named}, status=502)),
            ("an empty error name", reply_of({"error": {**named, "errorName": ""}})),
            ("an array as the error name", reply_of({"error": {**named, "errorName": ["ICEBERG_MISSING_METADATA"]}})),
            ("an empty array as the error name", reply_of({"error": {**named, "errorName": []}})),
            ("a number as the error name", reply_of({"error": {**named, "errorName": 5}})),
        ):
            with self.subTest(read=label):
                self.assertFalse(self.damaged(output, reads={("run-a", "sum"): reply}))

    def test_the_other_tag_s_read_does_not_pass_on_another_status_or_a_next_address_that_is_none(self) -> None:
        output = self.real_damage()
        rows: dict[str, Any] = {"data": [[20, 210]], "stats": {"state": "FINISHED"}}
        for label, read, reply in (
            ("the expected rows with HTTP 503", "sum", reply_of(rows, status=503)),
            ("the recorded snapshot with HTTP 503", "snapshot", reply_of({**rows, "data": [[2]]}, status=503)),
            ("a next address that is an object", "sum", reply_of({**rows, "nextUri": {}})),
        ):
            with self.subTest(read=label):
                self.assertFalse(self.damaged(output, reads={("run-b", read): reply}))

    def test_the_other_tag_s_snapshot_is_one_row_of_one_integer_cell_equal_to_the_record_s(self) -> None:
        output = self.real_damage()
        for label, cells, recorded in (
            ("a fraction that cuts to the recorded one", [[2.9]], 2),
            ("a whole number written as a fraction", [[2.0]], 2),
            ("two rows", [[2], [3]], 2),
            ("two cells", [[2, 3]], 2),
            ("a flag", [[True]], 1),
            ("a text", [["2"]], 2),
            ("no cell", [[]], 2),
            ("no row", [], 2),
            ("no snapshot in the record and none read", [], None),
        ):
            with self.subTest(snapshot=label):
                self.assertFalse(self.damaged(output, reads={("run-b", "snapshot"): finished(cells)}, recorded=recorded))

    def test_a_named_error_on_a_page_of_another_query_does_not_pass_as_the_damaged_tag_s_refusal(self) -> None:
        first = reply_of({"id": "qa", "nextUri": next_page("qa"), "stats": {"state": "RUNNING"}})
        other = reply_of({"id": "qb", "error": {"errorName": "ICEBERG_MISSING_METADATA", "message": "planted detail"}, "stats": {"state": "FAILED"}})
        self.assertFalse(self.damaged(self.real_damage(), reads={("run-a", "sum"): [first, other]}))

    def test_the_other_tag_does_not_pass_on_a_page_whose_error_field_is_not_an_error(self) -> None:
        rows = {"id": "qb", "error": [], "data": [[20, 210]], "nextUri": next_page("qb"), "stats": {"state": "RUNNING"}}
        last = reply_of({"id": "qb", "stats": {"state": "FINISHED"}})
        self.assertFalse(self.damaged(self.real_damage(), reads={("run-b", "sum"): [reply_of(rows), last]}))

    def test_the_other_tag_s_count_and_sum_are_one_row_of_two_integer_cells(self) -> None:
        output = self.real_damage()
        for label, cells in (
            ("the count written as a fraction", [[20.0, 210]]),
            ("the sum written as a fraction", [[20, 210.0]]),
            ("both written as fractions", [[20.0, 210.0]]),
            ("texts", [["20", "210"]]),
            ("a flag in the place of the count", [[True, 210]]),
            ("one cell", [[20]]),
            ("three cells", [[20, 210, 0]]),
            ("two rows", [[20, 210], [20, 210]]),
        ):
            with self.subTest(read=label):
                self.assertFalse(self.damaged(output, reads={("run-b", "sum"): finished(cells)}))

    def test_the_other_tag_passes_only_with_its_expected_rows_and_snapshot(self) -> None:
        output = self.real_damage()
        for label, reads in (
            ("no row of the aggregate", {("run-b", "sum"): finished([])}),
            ("another count and sum", {("run-b", "sum"): finished([[20, 0]])}),
            ("the other tag's snapshot", {("run-b", "snapshot"): finished([[1]])}),
        ):
            with self.subTest(read=label):
                self.assertFalse(self.damaged(output, reads=reads))


def reply_of(document: dict[str, Any], status: int = 200) -> tuple[int, bytes]:
    return status, json.dumps({"id": "q1", **document}).encode()


def next_page(query: str) -> str:
    """The address of the next page of the statement ``query``."""
    return f"http://trino.invalid:8080/v1/statement/executing/{query}/token/1"


def finished(rows: list[list[Any]]) -> tuple[int, bytes]:
    """The last page of a statement that finished, with ``rows``."""
    return reply_of({"data": rows, "stats": {"state": "FINISHED"}})


# Trino 484's error for a table whose metadata file is not there (``IcebergExceptions.translateMetadataException``).
REFUSED = reply_of({"error": {"errorName": "ICEBERG_MISSING_METADATA", "message": "Metadata not found in metadata location for table catalog_proof.numbers"}})
# What Trino answers after the damage: it refuses the damaged tag's table with that error and reads the other tag's rows and snapshot.
TAG_READS: dict[tuple[str, str], Any] = {
    ("run-a", "sum"): REFUSED,
    ("run-a", "snapshot"): REFUSED,
    ("run-b", "sum"): finished([[20, 210]]),
    ("run-b", "snapshot"): finished([[2]]),
}


class StandInTrino(TrinoClient):
    """The project's Trino client with its one wire method replaced: ``answers`` gives the reply, or the wire's error, for the tag that Trino is pinned
    on (the last of ``pinned``) and the read, the count and sum or the snapshot. A list is the pages of that read, each answered once and in turn."""

    def __init__(self, answers: dict[tuple[str, str], Any], pinned: list[str]) -> None:
        super().__init__("http://trino.invalid:8080", deadline_seconds=5.0)
        self.answers, self.pinned = answers, pinned
        self.sent: list[tuple[str, str]] = []

    def send(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], timeout_seconds: float) -> tuple[int, bytes]:
        tag = self.pinned[-1] if self.pinned else "no pin"
        read = "snapshot" if b"snapshot_id" in (payload or b"") else "sum"
        answer = self.answers[(tag, read)]
        if isinstance(answer, list):
            answer = answer[self.sent.count((tag, read))]
        self.sent.append((tag, read))
        if isinstance(answer, BaseException):
            raise answer
        return int(answer[0]), bytes(answer[1])


# The tag step.


def tag_output(*extra: str, value: str = HASH_ONE, held: str = "") -> tuple[int, str, str]:
    """The real tag step: ``held`` is the hash of a record of this run that its folder already holds."""
    with tempfile.TemporaryDirectory(prefix="refusal_tag_step_") as folder:
        target = Path(folder) / "run"
        if held:
            target.mkdir()
            (target / tags.RECORD_NAME).write_text(json.dumps({"run_id": RUN_ID, "tag": f"run-{RUN_ID}", "hash": held}))
        argv = ["tag", "--run-id", RUN_ID, "--hash", value, "--run-folder", str(target), *extra]
        with mock.patch.object(tags, "TagClient", lambda *_: FakeNessie()), mock.patch.dict(os.environ, {"NESSIE_URI": "http://nessie.invalid:19120/api/v2"}):
            return captured(lambda: tags.main(argv))


# The tag step's refusal of a hash that no commit has: it is in no history of the trunk.
UNKNOWN_HASH = (1, "", results.line("hash_not_on_trunk"))


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class TagRefusals(unittest.TestCase):
    CASES = (
        "the same tag name on another hash",
        "a commit that exists only on an unmerged branch",
        "the unmerged branch named as the trunk",
        "a restored record of another hash with the run's tag absent",
    )

    def real(self) -> list[tuple[int, str, str]]:
        return [tag_output(held=HASH_TWO), tag_output(), tag_output("--trunk", "side"), tag_output(held=HASH_TWO)]

    def drive(
        self,
        refusals: list[tuple[int, str, str]],
        unknown: tuple[int, str, str] = UNKNOWN_HASH,
        receipts: Callable[[list[tuple[int, str, str]]], list[tuple[int, str, str]]] | None = None,
    ) -> dict[str, bool]:
        module = import_runner("snapshot_retention")
        record = minimal(module, "snapshot_retention")
        folder = tempfile.TemporaryDirectory(prefix="refusal_tag_cases_")
        self.addCleanup(folder.cleanup)
        suffix_hex = "0a1b2c3d"
        (Path(folder.name) / "registry").mkdir()
        registry = run_registry.Registry(Path(folder.name) / "registry", suffix_hex)
        # A gated check passes only on proofs of the run's registry (``MinimalRun.start`` binds it in a run).
        record.bind(registry)
        # Each write gives a merge into main that the gate confirmed, the head that the tag command takes through the gate.
        merged = [gate_issued.confirmed_merge(registry, f"proof_{rows}_{suffix_hex}") for rows in module.ROW_COUNTS[:2]]
        retention = mock.MagicMock()
        retention.record, retention.run_a, retention.run_b, retention.suffix = record, f"a{suffix_hex}", f"b{suffix_hex}", suffix_hex
        retention.registry, retention.entries, retention.nessie_uri = registry, {}, "http://nessie.invalid:19120/api/v2"
        retention.scratch = Path(folder.name)
        (retention.scratch / "run_a").mkdir()
        (retention.scratch / "run_a" / "data_version.json").write_text("{}")
        retention.write.side_effect = [(merged[0], {"snapshot_id": 1}), (merged[1], {"snapshot_id": 2})]
        # The runner's own claim and tag commands, which the gate runs.
        retention.claim.side_effect = lambda kind, name: module.Retention.claim(retention, kind, name)
        # The steps that the checks name come from the runner's own plan (``Retention.merge_steps``).
        retention.branch_of.side_effect = lambda rows: module.Retention.branch_of(retention, rows)
        retention.merge_steps.side_effect = lambda: module.Retention.merge_steps(retention)
        retention.tag_command.side_effect = lambda *arguments: module.Retention.tag_command(retention, *arguments)
        retention.refused_tag.side_effect = lambda *arguments: module.Retention.refused_tag(retention, *arguments)
        # The run folder record that the tag step of run A writes: its tag, its hash and the table's snapshot.
        named = {"tag": f"run-{retention.run_a}", "hash": merged[0].head}
        retention.folder_record.return_value = {**named, "tables": [{"snapshot_id": 1, "table": module.TABLE}]}
        side_name = f"unmerged_{suffix_hex}"
        tags = {f"run-{retention.run_a}": merged[0].head, f"run-{retention.run_b}": merged[1].head}

        def reference(name: str) -> SimpleNamespace:
            # The side branch at the head that its job reported, and each run's tag at its merge.
            if name == side_name:
                return SimpleNamespace(kind="BRANCH", name=name, hash="c" * 64)
            return SimpleNamespace(kind="TAG", name=name, hash=tags.get(name, "0" * 64))

        retention.nessie.reference.side_effect = reference
        retention.references.return_value = {}
        retention.says = lambda *words: module.Retention.says(retention, *words)
        side = {
            "branch": side_name, "branch_hash": "c" * 64, "table": module.TABLE, "rows": 5, "memory_limit_mib": 1, "python_version": "3.14.0",
            "uid": 1, "snapshot_id": 3, "spark_version": "4.1.4", "jvm_max_heap_mib": 1,
        }  # fmt: skip
        # The side job's whole closed reply and its error output, its created row and then the row of its exit, which the run reads once (``job_answer``) before
        # the side branch is the run's.
        closed = results.line("catalog_proof_branch_created") + results.line("exited_0")
        retention.stack.job.return_value = (0, "RESULT " + json.dumps(side) + "\n", closed, 0.0)
        retention.job_answer.side_effect = lambda branch, rows: module.Retention.job_answer(retention, branch, rows)
        # Nessie's answer to the plain tag on the side branch's head: a tag of that name at exactly that head.
        retention.nessie.create_tag.side_effect = lambda name, at, _from_name: SimpleNamespace(kind="TAG", name=name, hash=at)
        clash, unmerged, trunk, restored = refusals
        # The tag step's whole replies (scripts.stack.tags.main), each its receipt and its closed terminal row: the first tag, its rerun and the tag of run B.
        ended = results.line("exited_0")
        first = (0, module.tag_receipt("tagged", retention.run_a, merged[0].head, retention.scratch / "run_a"), ended)
        again = (0, module.tag_receipt("unchanged", retention.run_a, merged[0].head, retention.scratch / "run_a"), ended)
        second = (0, module.tag_receipt("tagged", retention.run_b, merged[1].head, retention.scratch / "run_b"), ended)
        whole = [first, again, second]
        answers = iter([*(receipts(whole) if receipts else whole), clash, unknown, unmerged, trunk, restored])

        def command(_program: str, _arguments: list[str], **_: Any) -> SimpleNamespace:
            code, out, err = next(answers)
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        with mock.patch.object(module, "unmoved_named", return_value="c" * 64), mock.patch.object(proven_gate, "run_command", command):
            module.Retention.workload_and_tags(retention)
        self.observed = {item.case: item.observed for item in record.observations}
        return observations(record)

    def test_each_case_passes_on_the_real_refusal_of_its_step(self) -> None:
        found = self.drive(self.real())
        for case in self.CASES:
            with self.subTest(case=case):
                self.assertTrue(found[case])

    def test_a_receipt_that_is_not_the_whole_receipt_of_the_step_does_not_pass(self) -> None:
        # Fix round 9, rule S8: "untagged" is not "tagged", and a receipt cut before its newline or said twice is no proved read.
        for label, case, flag, change in (
            ("untagged", "tag step", "says tagged", lambda whole: [(0, "un" + whole[0][1], results.line("exited_0")), *whole[1:]]),
            ("tagged cut", "tag step", "says tagged", lambda whole: [(0, whole[0][1][:-1], results.line("exited_0")), *whole[1:]]),
            ("unchanged cut", "tag step rerun", "says unchanged", lambda whole: [whole[0], (0, whole[1][1][:-1], results.line("exited_0")), whole[2]]),
            ("unchanged twice", "tag step rerun", "says unchanged", lambda whole: [whole[0], (0, whole[1][1] * 2, results.line("exited_0")), whole[2]]),
            ("tagged with a trailing line", "tag step", "says tagged", lambda whole: [(0, whole[0][1] + "done\n", results.line("exited_0")), *whole[1:]]),
        ):
            with self.subTest(receipt=label):
                self.drive(self.real())
                self.assertIn(f"{flag}: True", self.observed[case])
                self.assertFalse(self.drive(self.real(), receipts=change)[case])
                self.assertIn(f"{flag}: False", self.observed[case])

    def passing_control(self) -> None:
        """The same stand-in with the real refusals passes every case, so that a negative case below fails only for what it changes (fix round 10 item 7)."""
        found = self.drive(self.real())
        self.assertEqual({case: True for case in self.CASES}, {case: found[case] for case in self.CASES})

    def test_the_refusal_of_another_step_or_no_refusal_does_not_pass(self) -> None:
        self.passing_control()
        clash, unmerged, trunk, restored = self.real()
        for label, refusals in (("another step's", [unmerged, trunk, restored, unmerged]), ("missing", [(1, "", "")] * 4)):
            found = self.drive(list(refusals))
            for case in self.CASES:
                with self.subTest(refusals=label, case=case):
                    self.assertFalse(found[case])

    def test_the_expected_line_beside_any_other_line_does_not_pass(self) -> None:
        self.passing_control()
        extra = "a second line: the default branch could not be read\n"
        found = self.drive([(code, out, err + extra) for code, out, err in self.real()])
        for case in self.CASES:
            with self.subTest(case=case):
                self.assertFalse(found[case])

    def test_the_unknown_hash_passes_only_on_its_own_refusal(self) -> None:
        """Fix round 6 item 6 and rule S5: exit 1 with no error text, or another refusal, passed the case of the hash that is in no history."""
        case = "a hash that is not in the history"
        self.assertTrue(self.drive(self.real())[case])
        for label, answer in (
            ("no error text", (1, "", "")),
            ("another refusal", (1, "", "TagConflict: record_other_run\n")),
            ("the refusal and another line", (1, "", "NotOnTrunk: hash_not_on_trunk\nNessieError\n")),
            ("another exit", (2, "", "NotOnTrunk: hash_not_on_trunk\n")),
        ):
            with self.subTest(answer=label):
                self.assertFalse(self.drive(self.real(), answer)[case])

    def test_another_text_that_mentions_the_default_branch_does_not_pass_the_trunk_case(self) -> None:
        self.passing_control()
        refusals = self.real()
        refusals[2] = (1, "", "NessieError: the default branch cannot be read\n")
        self.assertFalse(self.drive(refusals)["the unmerged branch named as the trunk"])


# The Bronze decoder.

PACKET_PROBLEMS = ("reference_oversized.json", "reference_malformed.json")
STRUCTURE_REFUSALS = (
    Refusal.CASE_FILE_CUT_SHORT,
    Refusal.CASE_FILE_GZIP_INCOMPLETE,
    Refusal.CASE_FILE_REFUSED,
    Refusal.NUMERIC_RECORD_LENGTH,
    Refusal.PACKET_TOO_LARGE,
)


def decoder_output(requested: tuple[int, ...], verdicts: list[tuple[int, Any]]) -> tuple[int, str]:
    """The real decoder job over the cases ``requested`` whose structural check answers ``verdicts``."""
    session = mock.MagicMock()
    session.sparkContext.parallelize.return_value.mapPartitions.return_value.collect.return_value = verdicts
    reference = SimpleNamespace(bucket="example-bucket", key="k", version_id="v", sha256="0" * 64)
    patches = (
        mock.patch.object(bronze_job, "start_deadline"),
        mock.patch.object(bronze_job, "read_own_file", return_value=b"{}"),
        mock.patch.object(bronze_job.ManifestRef, "from_json", return_value=reference),
        mock.patch.object(bronze_job, "open_store"),
        mock.patch.object(bronze_job, "verify_inputs", return_value=SimpleNamespace(cases=tuple(SimpleNamespace(case_id=case) for case in requested))),
        mock.patch.object(bronze_job, "caseend_times", return_value={}),
        mock.patch.object(bronze_job, "nessie_client"),
        mock.patch.object(bronze_job, "build_session", return_value=session),
    )
    argv = ["write", "--branch", "b", "--manifest-reference", "r.json", "--landed-folder", "landed", "--cases", ",".join(map(str, requested))]
    with contextlib.ExitStack() as stack:
        for patched in patches:
            stack.enter_context(patched)
        code, _, err = captured(lambda: bronze_job.main(argv))
    return code, err


def planted_problems(module: Any, folder: Path) -> dict[tuple[str, int], Any]:
    """The real structural check of each planted file, made by the runner's own builders from synthetic case files."""
    paths = {}
    for name in ("vital_files/0908.vital", "vital_files/5754.vital"):
        paths[name] = folder / name.rpartition("/")[2]
        paths[name].write_bytes(module.synthetic_case(100))
    broken = module.corrupt_files(paths)
    files = {
        ("reference_corrupt.json", 908): broken["vital_files/0908.vital"],
        ("reference_corrupt.json", 5754): broken["vital_files/5754.vital"],
        ("reference_oversized.json", 908): module.synthetic_case(100, oversized=True),
        ("reference_malformed.json", 908): module.synthetic_case(100, malformed=True),
    }
    found = {}
    for number, (key, data) in enumerate(files.items()):
        path = folder / f"planted_{number}.vital"
        path.write_bytes(data)
        with installed():
            found[key] = library.case_problem(path, key[1], 100_000_000)
    return found


class DecoderCauseRows(unittest.TestCase):
    """The decoder's structural refusal ends with the row of its first cause, so a reader tells one planted fault from another (owner's result table)."""

    def test_each_structural_cause_ends_the_job_with_its_own_row(self) -> None:
        for refusal in STRUCTURE_REFUSALS:
            with self.subTest(refusal=refusal.value):
                problem = library.CaseProblem("synthetic", refusal)
                code, err = decoder_output((908,), [(908, problem)])
                self.assertEqual((1, results.line(f"bronze_decode_refused_{refusal.value}")), (code, err))

    def test_a_check_that_did_not_answer_for_each_case_ends_the_job_with_its_own_row(self) -> None:
        code, err = decoder_output((908,), [])
        self.assertEqual((1, results.line("bronze_decode_refused_case_check_incomplete")), (code, err))


@unittest.skipUnless(present("bronze_decode"), SKIPPED)
class DecoderRefusals(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="refusal_decoder_runner_")
        self.addCleanup(folder.cleanup)
        self.module = import_runner("bronze_decode")
        self.problems = planted_problems(self.module, Path(folder.name))
        self.requested: list[tuple[str, tuple[int, ...]]] = []

    def real(self, reference: str, cases: tuple[int, ...]) -> tuple[int, str]:
        return decoder_output(cases, [(case, self.problems.get((reference, case))) for case in cases])

    def drive(self, name: str, answer: Callable[[str, tuple[int, ...]], tuple[int, str]]) -> list[bool]:
        record = minimal(self.module, "bronze_decode")
        run = mock.MagicMock()
        run.record, run.suffix, run.cases = record, "0a1b2c3d", (908, 4016, 5754)
        run.last_output = ""

        def decode(branch: str, reference: str, cases: tuple[int, ...], **_: Any) -> tuple[int, dict[str, Any], str, float]:
            self.requested.append((reference, tuple(cases)))
            code, err = answer(reference, tuple(cases))
            return code, {}, err, 0.0

        run.decode.side_effect = decode
        with mock.patch.object(self.module, "nessie_names", return_value=[]):
            getattr(self.module, name)(run, mock.MagicMock())
        return [item.passed for item in record.observations]

    def test_the_planted_files_are_refused_for_the_causes_that_their_checks_expect(self) -> None:
        self.assertEqual(
            ["case_file_gzip_incomplete", "case_file_cut_short", "packet_too_large", "numeric_record_length"],
            [str(problem.refusal) for problem in self.problems.values()],
        )

    def test_each_planted_corruption_is_requested_alone_and_passes_on_its_real_refusal(self) -> None:
        self.assertEqual([True, True], self.drive("corrupt_file_refusals", self.real))
        self.assertEqual([("reference_corrupt.json", (908,)), ("reference_corrupt.json", (5754,))], self.requested)

    def test_each_packet_case_passes_on_its_real_refusal(self) -> None:
        self.assertEqual([True, True], self.drive("packet_refusals", self.real))

    def test_two_verdicts_for_one_unrelated_case_with_the_planted_cases_omitted_pass_nothing(self) -> None:
        gzip_cut, cut_short = self.problems[("reference_corrupt.json", 908)], self.problems[("reference_corrupt.json", 5754)]

        def unrelated(reference: str, cases: tuple[int, ...]) -> tuple[int, str]:
            return decoder_output(cases, [(4417, gzip_cut), (4417, cut_short)])

        found = self.drive("corrupt_file_refusals", unrelated)
        self.assertNotIn(True, found)

    def test_the_refusal_of_another_planted_file_or_no_refusal_does_not_pass(self) -> None:
        other: dict[tuple[str, tuple[int, ...]], tuple[str, tuple[int, ...]]] = {
            ("reference_corrupt.json", (908,)): ("reference_corrupt.json", (5754,)),
            ("reference_corrupt.json", (5754,)): ("reference_corrupt.json", (908,)),
            ("reference_oversized.json", (908,)): ("reference_malformed.json", (908,)),
            ("reference_malformed.json", (908,)): ("reference_oversized.json", (908,)),
        }

        def swapped(reference: str, cases: tuple[int, ...]) -> tuple[int, str]:
            return self.real(*other.get((reference, cases), ("reference_corrupt.json", (908,))))

        def beside(reference: str, cases: tuple[int, ...]) -> tuple[int, str]:
            code, err = self.real(reference, cases)
            return code, err + results.line("bronze_decode_refused")

        for name in ("corrupt_file_refusals", "packet_refusals"):
            for label, answer in (
                ("swapped", swapped),
                ("beside another", beside),
                ("missing", lambda *_: (1, "a Spark line\n")),
                ("none", lambda *_: (0, "")),
            ):
                with self.subTest(check=name, answer=label):
                    found = self.drive(name, answer)
                    self.assertEqual([False, False], found)


# The replay.


def program_output(arguments: dict[str, Any], run: Callable[..., int] | None = None, partitions: Exception | None = None) -> tuple[int, str]:
    """What the replay program writes for ``run`` of a record with ``arguments``, on a topic of ten partitions."""
    cli = program()
    with tempfile.TemporaryDirectory(prefix="refusal_program_") as folder:
        record = Path(folder) / "run.json"
        record.write_text(json.dumps({**RECORD, **arguments}))
        counted = mock.patch.object(cli, "partition_count", return_value=10, side_effect=partitions)
        patches: list[Any] = [counted, mock.patch.object(cli, "verify_inputs")]
        if run is not None:
            patches.append(mock.patch.dict(cli.COMMANDS, {"run": run}))
        with contextlib.ExitStack() as stack:
            for patched in patches:
                stack.enter_context(patched)
            code, _, err = captured(lambda: cli.main(["run", "--run-record", str(record)]))
    return code, err


def gate_output(position: int, *, requested: bool = True, cause: Cause = Cause.VERSION_SUBSTITUTED) -> tuple[int, str]:
    problem = Problem(position, cause, requested)
    refusal = GateRefused(Notice(Code.GATE_REFUSED), problem.notice, problems=[problem])
    return program_output({}, run=mock.Mock(side_effect=refusal))


class GateCauseRows(unittest.TestCase):
    """Owner, Dec 8 2026: a replay gate refusal ends with the table row of its cause, one row for each ``Cause``, with the gate's exit status 3, no
    position and no split between a requested key and a manifest entry."""

    def test_the_table_holds_one_row_for_each_cause_and_one_for_a_refusal_with_no_cause_and_no_other_gate_row(self) -> None:
        held = sorted(code for code in results.TABLE if code.startswith("replay_gate_"))
        self.assertEqual(sorted([f"replay_gate_{cause.value}" for cause in Cause] + ["replay_gate_inputs_unread"]), held)
        self.assertEqual(12, len(Cause))
        self.assertEqual({3}, {results.TABLE[code].status for code in held})

    def test_each_cause_ends_the_command_with_its_own_row_for_a_requested_key_and_for_a_manifest_entry(self) -> None:
        for cause in Cause:
            for requested in (True, False):
                with self.subTest(cause=cause.value, requested=requested):
                    self.assertEqual((3, results.line(f"replay_gate_{cause.value}")), gate_output(2, requested=requested, cause=cause))

    def test_several_problems_end_the_command_with_the_row_of_the_first(self) -> None:
        problems = [Problem(1, Cause.SIZE_DIFFERS, True), Problem(2, Cause.MISSING, True)]
        refusal = GateRefused(Notice(Code.GATE_REFUSED), *(problem.notice for problem in problems), problems=problems)
        self.assertEqual((3, results.line("replay_gate_size_differs")), program_output({}, run=mock.Mock(side_effect=refusal)))

    def test_a_refusal_with_no_cause_ends_with_its_own_row(self) -> None:
        refusal = GateRefused(Notice(Code.GATE_REFUSED))
        self.assertEqual((3, results.line("replay_gate_inputs_unread")), program_output({}, run=mock.Mock(side_effect=refusal)))

    def test_the_service_keeps_the_code_of_the_cause_in_the_request_s_result(self) -> None:
        cli = program()
        problem = Problem(1, Cause.BUCKET_DIFFERS, False)
        refusal = GateRefused(Notice(Code.GATE_REFUSED), problem.notice, problems=[problem])
        with (
            mock.patch.object(cli, "queued_record"),
            mock.patch.object(cli, "inside_state"),
            mock.patch.object(cli, "replay_record", side_effect=refusal),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            outcome = cli.run_request(Path("request.json"), lambda: None, mock.Mock(), Path("state"))
        self.assertEqual(("failed", 3, "replay_gate_bucket_differs"), (outcome.kind, outcome.exit_code, outcome.error))


REPLAY_RUN_ID = "replay_synthetic_rooms"
SILENT_OBSERVATION = json.dumps(
    {
        "format": OBSERVED_FORMAT,
        "run_id": REPLAY_RUN_ID,
        "messages": 0,
        "topics": {},
        "content_ids": {},
        "room_partitions": {},
        "replay_time_regressions": 0,
        "events": {},
    }
)


@unittest.skipUnless(present("stack_replay"), SKIPPED)
class ReplayRefusals(unittest.TestCase):
    def setUp(self) -> None:
        self.module = import_runner("stack_replay")
        folder = tempfile.TemporaryDirectory(prefix="refusal_replay_runner_")
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def observing(self, case: mock.MagicMock, observed: str | None) -> None:
        """Give the stand-in case the runner's own reading of a kept observation and the observation that the replay kept: by default the whole form
        of one that found no message."""
        case.run_id = REPLAY_RUN_ID
        reading = getattr(self.module.Case, "silent", None)
        if reading is not None:
            case.silent.side_effect = lambda text: reading(case, text)
        case.observe.return_value = SILENT_OBSERVATION if observed is None else observed

    def gate(self, output: tuple[int, str], observed: str | None = None, step: str = "substituted object version") -> bool:
        record = minimal(self.module, "stack_replay")
        control, fresh = mock.MagicMock(), mock.MagicMock()
        control.freeze.return_value = CompletedProcess(["replay"], 0, "", "")
        fresh.command.return_value = CompletedProcess(["replay"], output[0], "", output[1])
        fresh.document = {"cases": [908, 4016]}
        fresh.state.return_value = fresh.schedule.return_value = None
        self.observing(fresh, observed)
        store = mock.MagicMock()
        store.list_versions.return_value = [SimpleNamespace(key="landing/vital_files/0908.vital")]
        files = [self.root / "target.vital", self.root / "substitute.vital"]
        for path in files:
            path.write_bytes(b"synthetic bytes")
        store.path_of.side_effect = files
        store.root.parent = self.root
        patches = (
            mock.patch.object(self.module, "Case", side_effect=[control, fresh]),
            mock.patch.object(self.module, "run_record", return_value={}),
            mock.patch.object(self.module, "derived", return_value={}),
            mock.patch.object(self.module, "logging_record", return_value={}),
            mock.patch.object(self.module, "landing_reads", side_effect=[["landing/x v0001"], []]),
        )
        with contextlib.ExitStack() as stack:
            for patched in patches:
                stack.enter_context(patched)
            self.module.substituted_version(mock.MagicMock(), record, store, mock.MagicMock())
        return next(item.passed for item in record.observations if item.step == step)

    def rooms(self, output: tuple[int, str], observed: str | None = None) -> bool:
        record = minimal(self.module, "stack_replay")
        case = mock.MagicMock()
        case.command.return_value = CompletedProcess(["replay"], output[0], "", output[1])
        self.observing(case, observed)
        case.schedule.return_value = None
        patches = (
            mock.patch.object(self.module, "Case", return_value=case),
            mock.patch.object(self.module, "run_record", return_value={}),
            mock.patch.object(self.module, "derived", return_value={}),
        )
        with contextlib.ExitStack() as stack:
            for patched in patches:
                stack.enter_context(patched)
            self.module.too_many_rooms(mock.MagicMock(), record, mock.MagicMock())
        return next(item.passed for item in record.observations if item.step == "more rooms than partitions")

    def test_the_gate_passes_on_its_real_refusal_of_the_substituted_file_at_its_place(self) -> None:
        self.assertTrue(self.gate(gate_output(2)))

    def test_the_gate_s_log_names_no_place_so_the_run_cannot_check_one(self) -> None:
        """The shown form of the gate's notice names no place among the keys (lead rule E4): the logs of a refusal at another place are the same, so the run
        checks the cause and the kind of entry and no place."""
        self.assertEqual(gate_output(2), gate_output(1))
        self.assertEqual(gate_output(2), gate_output(-1))

    def test_the_gate_does_not_pass_on_another_row_another_status_or_no_refusal(self) -> None:
        code, real = gate_output(2)
        wrong = {
            "another row": (code, results.line("rooms_over_partitions")),
            "the row of another cause": gate_output(2, cause=Cause.MISSING),
            "another status": (1, real),
            "a line after the row": (code, real + "a library line\n"),
            "twice": (code, real + real),
            "none": (code, ""),
        }
        for label, output in wrong.items():
            with self.subTest(output=label):
                self.assertFalse(self.gate(output))

    def test_more_rooms_than_partitions_passes_on_the_program_s_real_refusal(self) -> None:
        self.assertTrue(self.rooms(program_output({"rooms": 11})))

    def test_no_message_is_credited_only_on_the_whole_form_of_an_empty_observation(self) -> None:
        for label, observed in (
            ("a partial observation", '{"messages": 0, "partial": true}\n'),
            ("only the message count", json.dumps({"messages": 0})),
            ("another run's observation", SILENT_OBSERVATION.replace(REPLAY_RUN_ID, "replay_another")),
            ("no observation", ""),
        ):
            with self.subTest(observed=label):
                self.assertFalse(self.rooms(program_output({"rooms": 11}), observed))
                self.assertFalse(self.gate(gate_output(2), observed, "nothing sent"))
        self.assertTrue(self.gate(gate_output(2), None, "nothing sent"))

    def test_more_rooms_does_not_pass_on_another_event_or_another_stop(self) -> None:
        code, real = program_output({"rooms": 11})
        stopped_elsewhere = program_output({}, partitions=OSError("planted detail"))
        wrong = {
            "another row": (code, results.line("replay_gate_missing")),
            "another status": (1, real),
            "another stop": stopped_elsewhere,
            "another stop beside a line that names a partition": (code, stopped_elsewhere[1] + "a library line: partition 0 has no leader\n"),
            "twice": (code, real + real),
        }
        for label, output in wrong.items():
            with self.subTest(output=label):
                self.assertFalse(self.rooms(output))

    def submitted(self, reference: bytes) -> str:
        path = self.root / "submitted.reference"
        path.write_bytes(reference)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            submit_command(self.root / "inbox", path, io.BytesIO(json.dumps(RECORD).encode()))
        return err.getvalue()

    def test_the_encoding_refusal_is_its_one_table_line_and_nothing_that_only_names_the_encoding(self) -> None:
        real = self.submitted(b"\xff\xfe")
        self.assertEqual(results.line("replay_reference_not_text"), real)
        status = results.TABLE["replay_reference_not_text"].status
        self.assertTrue(self.module.encoding_refused(CompletedProcess(["submit"], status, "", real)))
        for label, text, exit_status in (
            ("a line after the row", real + "a library line\n", status),
            ("another refusal of the submission", self.submitted(b"{}"), status),
            ("a line that only names the encoding", "a library line: the file is read as UTF-8\n", status),
            ("none", "", status),
            ("an exit status that is not the row's", real, 0),
        ):
            with self.subTest(text=label):
                self.assertFalse(self.module.encoding_refused(CompletedProcess(["submit"], exit_status, "", text)))


# The catalog proof.


@unittest.skipUnless(present("catalog_proof"), SKIPPED)
class SmallLimitRefusal(unittest.TestCase):
    CASE = "a limit too small for any job"

    def real(self) -> tuple[int, str]:
        with (
            mock.patch.object(catalog_proof, "start_deadline"),
            mock.patch.object(catalog_proof, "NessieClient"),
            mock.patch.object(spark_session, "read_memory_limit_mib", return_value=600),
            mock.patch.dict(sys.modules, {"pyspark": mock.MagicMock(), "pyspark.sql": mock.MagicMock()}),
            mock.patch.dict(os.environ, {"NESSIE_URI": "http://nessie.invalid:19120/api/v2"}),
        ):
            code, _, err = captured(lambda: run_held(lambda: catalog_proof.main(["--branch", "b", "--rows", "3"])))
        self.assertEqual(results.line("catalog_proof_branch_created") + results.line("catalog_proof_memory_limit"), err)
        return code, err

    def passed(self, output: tuple[int, str]) -> bool:
        module = import_runner("catalog_proof")
        record = minimal(module, "catalog_proof")
        proof = mock.MagicMock()
        proof.record = record
        proof.stack.target.run.return_value = (0, "MEM_LIMIT_SPARK_MAINTENANCE=4096m\n", "")
        # The launch reads the job's answer once (``job_answer``), as the real launch does.
        proof.launch.side_effect = lambda branch, rows: (output[0], module.job_answer(output[0], "", output[1], branch, rows), 1.0)
        module.Proof.too_small_limit(proof, "limits.env")
        return observations(record)[self.CASE]

    def test_the_small_limit_passes_on_the_job_s_real_refusal(self) -> None:
        self.assertTrue(self.passed(self.real()))

    def test_lines_that_only_hold_the_figure_and_the_file_or_another_refusal_do_not_pass(self) -> None:
        code, real = self.real()
        wrong = {
            "the words in other lines": (code, "the limit is 600 MiB\nsee compose/limits.yml\n"),
            "another refusal beside them": (code, "catalog_proof: SettingsError\nthe limit is 600 MiB; see compose/limits.yml\n"),
            "the refusal beside another": (code, real + results.line("catalog_proof_catalog_error")),
            "none": (code, ""),
        }
        for label, output in wrong.items():
            with self.subTest(output=label):
                self.assertFalse(self.passed(output))


if __name__ == "__main__":
    unittest.main()
