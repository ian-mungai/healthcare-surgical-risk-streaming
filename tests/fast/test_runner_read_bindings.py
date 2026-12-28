"""Each read that a file-owner runner credits is bound to what it must prove: the reference it was read at, every table it names and every identity it lists.

The runners stay untracked, so each test skips when its runner is not on this machine. Nessie, Docker and Spark are stand-ins.

Failure modes covered here:

- The table's catalog commit was compared with main's hash only after the compaction, so a properties read before it with no commit, or with another
  commit, passed.
- The stand-in helper's receipt said the same line once for each table, so one table written and the line said twice merged a branch with one table.
- The moved-seconds measure took any four tracks whose names ended like the ECG and pleth tracks, four of one case too.
- A container ID one digit short, a service listed twice and the warehouse folder itself listed as a file were read as listings.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.fast import run_minimal, run_registry
from tests.fast import test_runner_minimal_runners as minimal_runners
from tests.fast.host_nessie_stand_in import HostNessie
from tests.fast.runner_import import import_runner

RUN_HEX = "123abcd0"
BEFORE, AFTER = "a" * 64, "b" * 64


def record_of(module: Any) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(
        feature="t", slug="read_bindings", rerun="none", sources=(Path(str(module.__file__)),), gated=getattr(module, "GATED_CHECKS", None)
    )


class RetentionProperties(unittest.TestCase):
    """Medium 4: each read's catalog commit is main's hash at that read, before and after the compaction."""

    def verdict(self, before_commit: str | None, after_commit: str | None) -> bool:
        retention = import_runner("snapshot_retention")
        record = record_of(retention)
        head = [BEFORE]
        subject = mock.MagicMock()
        subject.record, subject.run_a, subject.run_b, subject.suffix = record, "a", "b", RUN_HEX
        subject.folders = {"a": Path("a"), "b": Path("b")}
        subject.nessie = HostNessie()
        subject.folder_record.return_value = {"tables": [{"snapshot_id": 1, "metadata_location": "file:/warehouse/synthetic"}]}
        subject.file_set.return_value = {"/w/synthetic"}
        subject.snapshots_on_main.return_value = [1]
        subject.references.return_value = {"run-a": "x", "run-b": "y"}
        subject.trino_at.return_value = ([], 1, True)
        subject.file_exists.return_value = True
        subject.trunk_hash.side_effect = lambda: head[0]
        subject.properties_at_main.side_effect = lambda: retention.Retention.properties_at_main(subject)

        def maintenance(*_: Any) -> tuple[int, dict[str, Any], tuple[str, str]]:
            # The fifth job is the compaction, which moves main.
            if subject.maintenance.call_count == 5:
                head[0] = AFTER
            return 0, {}, ("", "")

        def reply(commit: str | None) -> tuple[int, str, str]:
            properties = {**retention.SAFE_FLAGS, "format-version": "2", **({retention.COMMIT_PROPERTY: commit} if commit is not None else {})}
            return 0, f"PROPERTIES {json.dumps(properties)}\nPROPERTY_COUNT {len(properties)}\n", ""

        subject.maintenance.side_effect = maintenance
        replies = iter((reply(before_commit), reply(after_commit)))
        subject.python_job.side_effect = lambda *_: next(replies)
        retention.Retention.maintenance_cases(subject)
        return next(item.passed for item in record.observations if item.case == "the table's properties")

    def test_a_read_whose_commit_is_not_mains_hash_at_that_read_fails(self) -> None:
        for label, before, after in (
            ("no commit before the compaction", None, AFTER),
            ("another commit before the compaction", AFTER, AFTER),
            ("main's earlier hash after the compaction", BEFORE, BEFORE),
            ("no commit after the compaction", BEFORE, None),
        ):
            with self.subTest(label):
                self.assertFalse(self.verdict(before, after))

    def test_each_read_at_mains_hash_of_its_own_moment_passes(self) -> None:
        self.assertTrue(self.verdict(BEFORE, AFTER))


class ClinicalStandIn(unittest.TestCase):
    """Medium 7: the receipts and the branch establish both distinct tables before the merge."""

    TABLES = {"clinical_data": 41, "lab_data": 42}

    def stand_in(self, written: tuple[str, ...], said: str) -> bool:
        clinical = import_runner("bronze_clinical_lab")
        nessie = HostNessie()
        nessie.commit("main", nessie.head("main"), "seed", [{"type": "PUT", "key": {"elements": ["raw_records"]}, "content": {"type": "NAMESPACE"}}])
        before = nessie.head("main")

        def helper(_module: str, arguments: list[str], **__: Any) -> tuple[int, str, str, float]:
            branch = arguments[arguments.index("--branch") + 1]
            for table in written:
                content = {"type": "ICEBERG_TABLE", "metadataLocation": "file:/synthetic/m", "snapshotId": self.TABLES[table]}
                nessie.commit(branch, nessie.head(branch), table, [{"type": "PUT", "key": {"elements": ["raw_records", table]}, "content": content}])
            return 0, said, "", 0.1

        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bindings_standin_")))
        registry = run_registry.Registry(folder, RUN_HEX)
        stack = SimpleNamespace(claim=lambda name: registry.add("branch", name), container=helper, stalls=0)
        record = record_of(clinical)
        record.bind(registry)
        clinical.Run(stack, nessie, SimpleNamespace(folder=folder), record, registry).stand_in()
        passed = next(item.passed for item in record.observations if item.case == "stand-in loaded tables")
        self.assertEqual(passed, nessie.head("main") != before)
        return passed

    def test_one_table_or_one_tables_receipt_twice_is_never_merged(self) -> None:
        old = "wrote a raw_records table\n"
        clinical_line, lab_line = "wrote raw_records.clinical_data\n", "wrote raw_records.lab_data\n"
        for label, written, said in (
            ("one table written and the old line said twice", ("clinical_data",), old * 2),
            ("one table written and its line said twice", ("clinical_data",), clinical_line * 2),
            ("both tables written and one table's line twice", ("clinical_data", "lab_data"), clinical_line * 2),
            ("one table written and both lines", ("clinical_data",), clinical_line + lab_line),
            ("both lines in the other order", ("clinical_data", "lab_data"), lab_line + clinical_line),
        ):
            with self.subTest(label):
                self.assertFalse(self.stand_in(written, said))

    def test_both_tables_written_and_named_in_order_are_merged(self) -> None:
        self.assertTrue(self.stand_in(("clinical_data", "lab_data"), "a line of Spark\nwrote raw_records.clinical_data\nwrote raw_records.lab_data\n"))


class MovedTracks(unittest.TestCase):
    """Medium 6: the measured tracks are the exact ECG and pleth tracks of both cases."""

    def passed(self, moved: dict[str, int]) -> bool:
        probe = minimal_runners.IndependentReader()
        self.addCleanup(probe.doCleanups)
        record, _ = probe.run_cases([(0, "MOVED " + json.dumps(moved) + "\n")], cases=(1147, 5754))
        return bool(probe.check_of(record))

    def test_tracks_that_only_end_like_the_measured_ones_do_not_pass(self) -> None:
        for label, moved in (
            ("four tracks of one case", {f"1147/demo-fake-{index}/ECG_II": 1 for index in range(4)}),
            ("another device's tracks", {f"{case}/OTHER/{track}": 1 for case in (1147, 5754) for track in ("ECG_II", "PLETH")}),
            ("one track missing", {f"{case}/SNUADC/{track}": 1 for case, track in ((1147, "ECG_II"), (1147, "PLETH"), (5754, "ECG_II"))}),
        ):
            with self.subTest(label):
                self.assertFalse(self.passed(moved))

    def test_the_four_exact_tracks_pass(self) -> None:
        self.assertTrue(self.passed({f"{case}/SNUADC/{track}": 1 for case in (1147, 5754) for track in ("ECG_II", "PLETH")}))


class WholeListings(unittest.TestCase):
    """Medium 8: a listing row that is not a whole identity of its kind makes the listing unread."""

    def test_a_container_id_that_is_not_whole_is_unread(self) -> None:
        catalog = import_runner("catalog_proof")
        for out, whole in (("a" * 63 + "\n", False), ("a" * 65 + "\n", False), ("A" * 64 + "\n", False), ("a" * 64 + "\n", True)):
            with self.subTest(out=out):
                stack = SimpleNamespace(compose=["compose"], target=SimpleNamespace(run=lambda *_, out=out, **__: (0, out, "")))
                self.assertEqual(whole, isinstance(catalog.Stack.listed_container(stack, "trino"), str))

    def test_a_service_listed_twice_is_unread_and_spark_is_not_called_stopped(self) -> None:
        catalog = import_runner("catalog_proof")
        for out, stopped in (("postgres\npostgres\nnessie\ntrino\n", False), ("postgres\nnessie\ntrino\n", True)):
            with self.subTest(out=out):
                stack = SimpleNamespace(compose=["compose"], target=SimpleNamespace(run=lambda *_, out=out, **__: (0, out, "")))
                self.assertEqual(stopped, catalog.spark_stopped(stack))

    def test_the_warehouse_folder_listed_as_a_file_is_a_failed_read(self) -> None:
        retention = import_runner("snapshot_retention")
        subject = mock.MagicMock()
        for out, files in (("/w/\nFILES 1\n", None), ("/w/\n/w/a\nFILES 2\n", None), ("/w/a\nFILES 1\n", {"/w/a"})):
            with self.subTest(out=out):
                subject.volume_command.return_value = (0, out)
                self.assertEqual(files, retention.Retention.file_set(subject))


if __name__ == "__main__":
    unittest.main()
