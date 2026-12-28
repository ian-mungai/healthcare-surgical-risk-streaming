"""The record load: the gate, the exact-version copy, the load branch, the one Spark job and the record of what was loaded, in that order.

Each planted fault has a passing control. A fault before the copy leaves the job and the catalog untouched, a fault of the job leaves no record and keeps the
copies, a commit of another writer on the load branch is refused, and a second call of a finished run changes nothing. The stand-ins record every call, so each
case proves what was and was not called. The load never merges: main does not move in any case.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import re
import tempfile
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest import mock

from orchestration.surgical_risk.run_folder import SECRET_KEY
from scripts.ingestion import record_load, record_run
from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.gate import GateRefused
from scripts.ingestion.manifest import ManifestRef
from scripts.ingestion.record_catalog import NessieCatalog
from scripts.ingestion.record_copy import CopyChanged, CopyError
from scripts.ingestion.record_load import (
    BranchMoved,
    LoadError,
    LoadResult,
    earlier_record,
    load_records,
    manifest_line,
    read_record,
    recorded_manifest,
    result_tags,
    write_record,
)
from scripts.ingestion.record_state import RunState, StateError
from scripts.ingestion.table_checks import TableChecksError, parse_load_record
from spark import record_load as job_rules
from tests.fast.ingestion_support import list_text_for, pin_the_synthetic_list
from tests.fast.locale_support import non_utf_8_locale
from tests.fast.record_support import BASE_HASH, RELEASE_FILES, RUN, CopyingMemoryStore, FakeCatalog, FakeRecordJob, Stopped, landed_records
from tests.fast.temporary_folders import own_folder
from tests.fast.test_record_catalog import NOT_ABSENCE, Client, Server

BRANCH = f"load_{RUN}"
SCRATCH = re.compile(rf"scratch_{RUN}_[0-9a-f]{{8}}")
PREFIX = f"records_input/{RUN}/"
TABLES = ["clinical_data", "lab_data", "track_list"]
RECORD_FILES = sorted([f"{RUN}.json", f"{RUN}.load_record.json", f"{RUN}.state.json"])
CLINICAL_KEY = f"records_input/{RUN}/{hashlib.sha256(RELEASE_FILES['clinical_data.csv']).hexdigest()}/clinical_data.csv"
LAB_KEY = f"records_input/{RUN}/{hashlib.sha256(RELEASE_FILES['lab_data.csv']).hexdigest()}/lab_data.csv"
TAG_VALUE_LIMIT = 250  # the limit of orchestration/surgical_risk/groups.py, which needs Dagster to import


def setUpModule() -> None:
    pin_the_synthetic_list(list_text_for(RELEASE_FILES).encode())


def files_of(folder: Path) -> list[str]:
    """The run's files: its lock file, which holds nothing, is not one of them."""
    return sorted(path.name for path in folder.iterdir() if path.suffix != ".lock")


class Setup:
    def __init__(self, test: unittest.TestCase) -> None:
        self.landed, self.reference = landed_records()
        self.catalog = FakeCatalog()
        self.job = FakeRecordJob(self.catalog)
        self.folder = Path(test.enterContext(tempfile.TemporaryDirectory(prefix="record_load_test_")))
        self.catalog.state_dir = self.folder

    @property
    def store(self) -> Any:
        return self.landed.store

    def load(self, reference: ManifestRef | None = None, run: str = RUN) -> LoadResult:
        return load_records(
            store=self.store,
            reference=reference or self.reference,
            run_id=run,
            catalog=self.catalog,
            job=self.job,
            record_dir=self.folder,
        )

    def records(self) -> list[str]:
        """The files of the run's records, not its state file: a load that did not finish has none."""
        return sorted(path.name for path in self.folder.iterdir() if not path.name.endswith((".state.json", ".lock")))

    def untouched(self, test: unittest.TestCase) -> None:
        """Nothing was copied, no job was asked for and the catalog was not asked for a branch or a head."""
        test.assertEqual([], self.store.copies)
        test.assertEqual([], self.job.calls)
        test.assertEqual([], self.catalog.calls)
        test.assertEqual([], sorted(path.name for path in self.folder.iterdir()))


class OrderTest(unittest.TestCase):
    def test_control_a_passed_manifest_loads_three_tables_on_the_load_branch_and_leaves_main_where_it_was(self) -> None:
        setup = Setup(self)
        result = setup.load()
        self.assertEqual((RUN, BRANCH, BASE_HASH), (result.run_id, result.branch, result.base_hash))
        self.assertNotEqual(BASE_HASH, result.head_hash)
        self.assertEqual(setup.catalog.heads[BRANCH], result.head_hash)
        self.assertEqual(BASE_HASH, setup.catalog.heads["main"], "main did not move")
        self.assertEqual(TABLES, sorted(result.snapshots))
        self.assertEqual(["require_idle", "run"], setup.job.calls)

    def test_the_job_gets_a_scratch_branch_of_the_run_the_recorded_head_the_bucket_and_each_copy_by_its_exact_version(self) -> None:
        setup = Setup(self)
        result = setup.load()
        (plan,) = setup.job.plans
        self.assertEqual((RUN, BASE_HASH, setup.store.bucket), (plan.run_id, plan.base_hash, plan.bucket))
        self.assertRegex(plan.branch, SCRATCH)
        self.assertEqual(
            [(copy.table, copy.key, copy.version_id, copy.sha256, copy.size) for copy in result.copies],
            [(copy.table, copy.key, copy.version_id, copy.sha256, copy.size) for copy in plan.copies],
        )
        self.assertEqual([CLINICAL_KEY, LAB_KEY], [copy.key for copy in plan.copies])

    def test_the_copies_and_the_recorded_branch_are_made_before_the_job_starts(self) -> None:
        setup = Setup(self)
        seen: list[tuple[int, tuple[str, str] | None, bool]] = []
        setup.job.on_run = lambda: seen.append((len(setup.store.copies), RunState(setup.folder, RUN).branch, BRANCH in setup.catalog.heads))
        setup.load()
        self.assertEqual([(2, (BRANCH, BASE_HASH), True)], seen)

    def test_a_free_spark_slot_is_checked_after_the_ownership_and_before_the_first_copy_and_branch(self) -> None:
        setup = Setup(self)
        seen: list[tuple[int, bool, list[str]]] = []
        setup.job.on_require_idle = lambda: seen.append((len(setup.store.copies), BRANCH in setup.catalog.heads, list(setup.catalog.calls)))
        setup.load()
        self.assertEqual([(0, False, ["has_recorded_manifest", f"reference {BRANCH}"])], seen)


class FaultBeforeTheCopyTest(unittest.TestCase):
    def test_a_manifest_that_does_not_exist_leaves_everything_untouched(self) -> None:
        setup = Setup(self)
        absent = ManifestRef(setup.reference.bucket, f"manifests/probe_set/{'0' * 64}.json", "version9999", "0" * 64)
        with self.assertRaises(GateRefused):
            setup.load(absent)
        setup.untouched(self)

    def test_a_substituted_version_leaves_everything_untouched(self) -> None:
        setup = Setup(self)
        setup.store.put_object(setup.landed.keys["lab_data.csv"], b"caseid\n9\n")
        with self.assertRaises(GateRefused):
            setup.load()
        setup.untouched(self)

    def test_a_missing_version_leaves_everything_untouched(self) -> None:
        setup = Setup(self)
        setup.store.put_delete_marker(setup.landed.keys["clinical_data.csv"])
        with self.assertRaises(GateRefused):
            setup.load()
        setup.untouched(self)

    def test_a_copy_whose_hash_differs_starts_no_job_and_makes_no_branch(self) -> None:
        setup = Setup(self)
        setup.store.corrupt.add(setup.landed.keys["clinical_data.csv"])
        with self.assertRaises(CopyError):
            setup.load()
        self.assertEqual(["require_idle"], setup.job.calls, "no job was started")
        self.assertEqual(["has_recorded_manifest", f"reference {BRANCH}"], setup.catalog.calls, "the catalog was asked two questions and made no branch")
        self.assertEqual([], setup.records())

    def test_a_run_ID_that_is_not_a_plain_name_leaves_everything_untouched(self) -> None:
        setup = Setup(self)
        with self.assertRaises(ValueError):
            setup.load(run="../x")
        setup.untouched(self)


def state_of(setup: Setup) -> tuple[list[str], bool, list[tuple[str, str]]]:
    """What a failed load leaves: its record files, whether the load branch is there and the deletes of the copies."""
    return setup.records(), BRANCH in setup.catalog.heads, list(setup.store.deletes)


class FaultInTheLoadTest(unittest.TestCase):
    def test_a_live_spark_container_stops_the_load_before_any_copy_or_branch(self) -> None:
        setup = Setup(self)
        setup.job.busy = True
        with self.assertRaisesRegex(LoadError, "Spark slot"):
            setup.load()
        self.assertEqual([], setup.store.copies)
        self.assertEqual([], [call for call in setup.catalog.calls if call.startswith(("create_branch", "delete_branch"))])
        self.assertEqual(["require_idle"], setup.job.calls)

    def test_a_copy_replaced_after_its_confirmation_stops_the_load_before_the_job_starts(self) -> None:
        setup = Setup(self)
        original = setup.catalog.create_branch

        def create_and_replace(branch: str, at: str) -> str:
            setup.store.put_object(CLINICAL_KEY, b"caseid\n9\n")
            return original(branch, at)

        with mock.patch.object(setup.catalog, "create_branch", create_and_replace), self.assertRaises(CopyError):
            setup.load()
        self.assertEqual(["require_idle"], setup.job.calls)
        self.assertEqual([], setup.records())

    def test_each_end_of_the_job_but_success_is_a_failure_with_its_fixed_meaning_that_records_nothing_and_keeps_the_copies(self) -> None:
        cases = {
            2: "refused its plan or its settings",
            3: "not the verified bytes",
            4: "not at the recorded head",
            70: "internal error",
            124: "deadline",
            1: "^the record job ended with an exit code that names no known end: the load branch is left unmerged and nothing is recorded$",
            137: "^the record job ended with an exit code that names no known end: the load branch is left unmerged and nothing is recorded$",
        }
        for exit_code, meaning in cases.items():
            with self.subTest(exit_code):
                setup = Setup(self)
                setup.job.exit_code = exit_code
                with self.assertRaisesRegex(LoadError, meaning):
                    setup.load()
                self.assertEqual(([], True, []), state_of(setup))
                self.assertEqual(BASE_HASH, setup.catalog.heads["main"])

    def test_a_job_that_cannot_start_records_nothing(self) -> None:
        setup = Setup(self)

        def refused(plan: str) -> Any:
            raise LoadError("the record job does not start: the one Spark slot is held")

        with mock.patch.object(setup.job, "run", refused), self.assertRaisesRegex(LoadError, "does not start"):
            setup.load()
        self.assertEqual([], setup.records())

    def test_a_success_without_exactly_one_result_for_this_plan_is_a_failure(self) -> None:
        replies: dict[str, Callable[[Any, str], str]] = {
            "no result": lambda plan, writer: "",
            "two results": lambda plan, writer: f"{job_rules.result_line(plan, writer)}\n" * 2,
            "another run": lambda plan, writer: job_rules.result_line(plan, writer).replace(RUN, "run_other"),
            "another base": lambda plan, writer: job_rules.result_line(plan, writer).replace(BASE_HASH, "b" * 64),
        }
        for label, reply in replies.items():
            with self.subTest(label):
                setup = Setup(self)
                setup.job.reply = reply
                with self.assertRaisesRegex(LoadError, "result"):
                    setup.load()
                self.assertEqual(([], True, []), state_of(setup))

    def test_a_job_that_commits_nothing_is_a_failure(self) -> None:
        setup = Setup(self)
        setup.job.commits = False
        with self.assertRaisesRegex(LoadError, "did not move"):
            setup.load()
        self.assertEqual([], setup.records())

    def test_a_table_whose_snapshot_did_not_change_is_a_failure_even_when_main_already_held_one(self) -> None:
        setup = Setup(self)
        setup.catalog.tables["main"]["raw_records.lab_data"] = 555
        setup.job.skip_tables = {"lab_data"}
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertIn("lab_data", str(raised.exception))
        self.assertNotIn("clinical_data", str(raised.exception))

    def test_a_table_missing_on_the_branch_after_the_job_is_a_failure(self) -> None:
        setup = Setup(self)
        setup.job.skip_tables = {"track_list"}
        with self.assertRaisesRegex(LoadError, "track_list"):
            setup.load()
        self.assertEqual([], setup.records())


class LineageTest(unittest.TestCase):
    """The job cannot be pinned to a hash and still write (Iceberg refuses a write through a pinned reference), so every commit above the recorded head must
    carry the application ID of this job, and the history must reach that head."""

    def refused(self, setup: Setup, text: str = "another writer") -> None:
        with self.assertRaisesRegex(LoadError, text):
            setup.load()
        self.assertEqual([], setup.records())
        self.assertEqual(BASE_HASH, setup.catalog.heads["main"])
        self.assertEqual([], setup.store.deletes, "the copies are kept for inspection")

    def test_a_commit_of_another_writer_before_between_or_after_the_job_s_writes_is_refused(self) -> None:
        for table in TABLES:
            with self.subTest(f"before {table}"):
                setup = Setup(self)

                def another_writes(branch: str, setup: Setup = setup) -> None:
                    setup.catalog.commit_table(branch, "other_table")

                setup.job.during[table] = another_writes
                self.refused(setup)
        with self.subTest("after the last write"):
            setup = Setup(self)
            original = setup.job.run

            def then_another(plan: str, setup: Setup = setup, original: Any = original) -> Any:
                reply = original(plan)
                setup.catalog.commit_table(setup.job.plans[-1].branch, "clinical_data")
                return reply

            with mock.patch.object(setup.job, "run", then_another):
                self.refused(setup)

    def test_a_branch_that_was_made_again_during_the_job_and_does_not_reach_the_recorded_head_is_refused(self) -> None:
        setup = Setup(self)

        def remade(branch: str) -> None:
            setup.catalog.chains[branch] = ["e" * 64]

        setup.job.during["clinical_data"] = remade
        self.refused(setup)

    def test_a_branch_that_moves_while_the_head_and_the_snapshots_are_read_is_refused(self) -> None:
        setup = Setup(self)
        reads: list[str] = []

        def move_on_the_second_read(branch: str) -> None:
            reads.append(branch)
            if len(reads) == 2:
                setup.catalog.chains[branch].append("f" * 64)

        setup.catalog.on_snapshot_ids = move_on_the_second_read
        self.refused(setup, "moved while")


def folder_state(folder: Path) -> dict[str, tuple[bytes, int, int]]:
    """Each file of the folder as its bytes, its change time and its inode, so a write, a replacement or a touch shows."""
    return {path.name: (path.read_bytes(), path.stat().st_mtime_ns, path.stat().st_ino) for path in sorted(folder.iterdir())}


class SidecarWriteTest(unittest.TestCase):
    """The file for the table checks belongs to its run: a try that stopped before the run record leaves one that the retry replaces whole, a link or a
    folder in its place is refused, and the run record is created and never replaced."""

    def test_a_file_that_a_stopped_try_left_is_replaced_whole_by_the_retry(self) -> None:
        setup = Setup(self)
        setup.load()
        (setup.folder / f"{RUN}.json").unlink()
        (setup.folder / f"{RUN}.load_record.json").write_text("left by a stopped try\n")
        again = setup.load()
        self.assertEqual(again.load_record_json(), (setup.folder / f"{RUN}.load_record.json").read_text())
        self.assertEqual(sorted(RECORD_FILES), files_of(setup.folder))

    def test_a_link_or_a_folder_in_place_of_the_file_is_refused_and_not_followed(self) -> None:
        for label in ("a link", "a dangling link", "a folder"):
            with self.subTest(case=label):
                setup = Setup(self)
                setup.load()
                (setup.folder / f"{RUN}.json").unlink()
                sidecar = setup.folder / f"{RUN}.load_record.json"
                sidecar.unlink()
                elsewhere = own_folder(self, "record_load_elsewhere_") / f"elsewhere_{label.replace(' ', '_')}"
                if label == "a link":
                    elsewhere.write_text("kept\n")
                    sidecar.symlink_to(elsewhere)
                elif label == "a dangling link":
                    sidecar.symlink_to(elsewhere)
                else:
                    sidecar.mkdir()
                with self.assertRaises(LoadError):
                    setup.load()
                self.assertEqual("kept\n" if label == "a link" else None, elsewhere.read_text() if elsewhere.exists() else None)
                self.addCleanup(elsewhere.unlink, missing_ok=True)

    def test_the_second_call_of_a_finished_run_makes_a_missing_file_and_refuses_one_that_disagrees(self) -> None:
        setup = Setup(self)
        result = setup.load()
        sidecar = setup.folder / f"{RUN}.load_record.json"
        sidecar.unlink()
        self.assertEqual(result, setup.load())
        self.assertEqual(result.load_record_json(), sidecar.read_text())
        before = folder_state(setup.folder)
        self.assertEqual(result, setup.load())
        self.assertEqual(before, folder_state(setup.folder), "a file that agrees is left alone")
        sidecar.write_text("other\n")
        with self.assertRaises(LoadError):
            setup.load()
        self.assertEqual("other\n", sidecar.read_text())

    def test_the_run_record_is_created_through_the_helper_and_a_held_one_is_never_replaced(self) -> None:
        setup = Setup(self)
        result = setup.load()
        (setup.folder / f"{RUN}.load_record.json").unlink()
        run_record = setup.folder / f"{RUN}.json"
        before = run_record.read_bytes(), run_record.stat().st_ino
        with self.assertRaises(LoadError):
            write_record(setup.folder, result)
        self.assertEqual(before, (run_record.read_bytes(), run_record.stat().st_ino))


class SecondCallTest(unittest.TestCase):
    def test_a_second_call_of_a_finished_run_copies_starts_and_branches_nothing(self) -> None:
        setup = Setup(self)
        first = setup.load()
        copies, writes = list(setup.store.copies), list(setup.store.writes)
        job_calls, catalog_calls = list(setup.job.calls), list(setup.catalog.calls)
        chain = list(setup.catalog.chains[BRANCH])
        second = setup.load()
        self.assertEqual(first, second)
        self.assertEqual((copies, writes, job_calls), (setup.store.copies, setup.store.writes, setup.job.calls))
        self.assertEqual(chain, setup.catalog.chains[BRANCH], "no commit was added")
        self.assertEqual([], [call for call in setup.catalog.calls[len(catalog_calls) :] if call.startswith(("create_branch", "delete_branch"))])

    def test_a_second_call_still_runs_the_gate_first(self) -> None:
        setup = Setup(self)
        setup.load()
        setup.store.put_object(setup.landed.keys["lab_data.csv"], b"caseid\n9\n")
        with self.assertRaises(GateRefused):
            setup.load()

    def test_a_finished_run_whose_branch_moved_is_refused_and_not_loaded_again(self) -> None:
        setup = Setup(self)
        setup.load()
        setup.catalog.heads[BRANCH] = "f" * 64
        runs = setup.job.runs
        with self.assertRaises(LoadError):
            setup.load()
        self.assertEqual(runs, setup.job.runs)

    def test_a_finished_run_whose_snapshot_changed_is_refused(self) -> None:
        setup = Setup(self)
        setup.load()
        setup.catalog.tables[BRANCH]["raw_records.lab_data"] = 99999
        with self.assertRaises(LoadError):
            setup.load()

    def test_a_run_ID_that_was_loaded_from_another_manifest_is_refused(self) -> None:
        setup = Setup(self)
        setup.load()
        record = setup.folder / f"{RUN}.json"
        document = json.loads(record.read_text())
        document["manifest_sha256"] = "0" * 64
        document["manifest"]["sha256"] = "0" * 64
        record.write_text(json.dumps(document))
        with self.assertRaises(LoadError):
            setup.load()

    def test_an_unfinished_try_leaves_a_branch_that_the_retry_replaces_and_then_loads(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        self.assertIn(BRANCH, setup.catalog.heads)
        result = setup.load()
        self.assertIn(f"delete_branch {BRANCH}", setup.catalog.calls)
        self.assertEqual(TABLES, sorted(result.snapshots))
        self.assertEqual(2, len([call for call in setup.store.copies]), "the copies of the first try were reused, not made again")


class RecordTest(unittest.TestCase):
    def test_the_record_names_the_branch_the_hashes_the_snapshots_the_manifest_and_the_copies(self) -> None:
        setup = Setup(self)
        result = setup.load()
        document = json.loads((setup.folder / f"{RUN}.json").read_text())
        self.assertEqual(
            (RUN, BRANCH, BASE_HASH, result.head_hash, setup.reference.sha256),
            (document["run_id"], document["branch"], document["base_hash"], document["head_hash"], document["manifest_sha256"]),
        )
        self.assertEqual(TABLES, sorted(document["snapshots"]))
        self.assertTrue(all(isinstance(snapshot, int) for snapshot in document["snapshots"].values()))
        self.assertEqual(["clinical_data", "lab_data"], [copy["table"] for copy in document["copies"]])

    def test_the_record_holds_no_secret_and_no_object_key_outside_the_read_prefix(self) -> None:
        setup = Setup(self)
        setup.load()
        text = "".join(path.read_text() for path in setup.folder.iterdir())
        for word in ("access_key", "secret", "password", "token"):
            self.assertNotIn(word, text)

    def test_the_record_is_written_once_and_whole(self) -> None:
        setup = Setup(self)
        setup.load()
        self.assertEqual(RECORD_FILES, files_of(setup.folder))


LOAD_RECORD_FIELDS = {"format", "branch", "branch_hash", "base_hash", "manifest", "tables"}


def table_checks_accept(text: str) -> bool:
    """Whether the table checks' own parser (``parse_load_record``) accepts the text as a load record."""
    try:
        parse_load_record(text)
    except TableChecksError:
        return False
    return True


class LoadRecordShapeTest(unittest.TestCase):
    """The shape that the table checks read: ``load_record_2``."""

    EXTRA = {"format", "branch_hash", "manifest", "tables"}

    def test_the_run_record_holds_the_load_record_fields_beside_its_own(self) -> None:
        setup = Setup(self)
        result = setup.load()
        document = json.loads((setup.folder / f"{RUN}.json").read_text())
        self.assertEqual({"run_id", "manifest_sha256", "branch", "base_hash", "head_hash", "snapshots", "copies"} | self.EXTRA, set(document))
        self.assertEqual("load_record_2", document["format"])
        self.assertEqual((BRANCH, result.head_hash), (document["branch"], document["branch_hash"]))
        self.assertEqual(
            {"bucket": setup.reference.bucket, "key": setup.reference.key, "version_id": setup.reference.version_id, "sha256": setup.reference.sha256},
            document["manifest"],
        )
        self.assertEqual(document["snapshots"], document["tables"])
        self.assertEqual(TABLES, sorted(document["tables"]))
        self.assertTrue(all(type(snapshot) is int for snapshot in document["tables"].values()))

    def test_a_second_file_holds_exactly_the_six_fields_that_the_table_checks_accept_and_no_others(self) -> None:
        setup = Setup(self)
        result = setup.load()
        text = (setup.folder / f"{RUN}.load_record.json").read_text()
        document = json.loads(text)
        self.assertEqual(LOAD_RECORD_FIELDS, set(document))
        self.assertTrue(table_checks_accept(text))
        self.assertEqual(
            (BRANCH, result.head_hash, BASE_HASH, result.snapshots), (document["branch"], document["branch_hash"], document["base_hash"], document["tables"])
        )
        self.assertEqual(setup.reference.sha256, document["manifest"]["sha256"])

    def test_the_run_record_alone_is_refused_by_the_table_checks_rules_because_of_its_other_fields_which_is_why_the_second_file_exists(self) -> None:
        setup = Setup(self)
        setup.load()
        self.assertFalse(table_checks_accept((setup.folder / f"{RUN}.json").read_text()))

    def test_the_load_record_file_is_not_read_as_a_run_record(self) -> None:
        setup = Setup(self)
        result = setup.load()
        other = ManifestRef(setup.reference.bucket, setup.reference.key, setup.reference.version_id, "0" * 64)
        self.assertIsNone(earlier_record(setup.folder, "0" * 64), "no record holds another manifest")
        self.assertEqual(result, earlier_record(setup.folder, setup.reference.sha256))
        self.assertEqual("0" * 64, other.sha256)

    def test_a_record_file_of_invalid_utf_8_is_refused_by_name_when_read_and_is_not_a_record_when_searched(self) -> None:
        """Join round 2, class of finding 2: ``UnicodeDecodeError`` is not an ``OSError`` or a ``LoadError``, so such a file ended in a traceback."""
        setup = Setup(self)
        result = setup.load()
        (setup.folder / "zzz_not_text.json").write_bytes(b"\xff\xfe")
        self.assertEqual(result, earlier_record(setup.folder, setup.reference.sha256), "a file that is not text is not a record")
        unreadable = setup.folder / "zzz_unreadable.json"
        unreadable.write_text("{}")
        unreadable.chmod(0)
        try:
            with self.assertRaises(PermissionError, msg="a file that cannot be opened is an error and is not skipped as not a record"):
                earlier_record(setup.folder, setup.reference.sha256)
        finally:
            unreadable.chmod(0o644)
        unreadable.unlink()
        (setup.folder / f"{RUN}.json").write_bytes(b"\xff\xfe")
        with self.assertRaises(LoadError) as raised:
            read_record(setup.folder, RUN)
        self.assertEqual("the record of this run cannot be read", str(raised.exception))

    def test_a_record_with_a_byte_that_is_not_utf_8_is_refused_and_skipped_under_a_locale_that_would_decode_it(self) -> None:
        """Join round 3, finding 2: ``read_text()`` used the locale's encoding, so under ``ISO8859-1`` a record with a ``0xff`` byte was accepted."""
        setup = Setup(self)
        result = setup.load()
        record = setup.folder / f"{RUN}.json"
        document = json.loads(record.read_text(encoding="utf-8"))
        document["branch"] += "MARK"
        broken = json.dumps(document).encode().replace(b"MARK", b"\xff")
        record.write_bytes(broken)
        (setup.folder / "zzz_other.json").write_bytes(broken)
        with non_utf_8_locale():
            self.assertEqual(document["branch"].replace("MARK", "\xff"), LoadResult.from_json(record.read_text()).branch, "the simulation reads the byte")
            with self.assertRaises(LoadError) as raised:
                read_record(setup.folder, RUN)
            self.assertEqual("the record of this run cannot be read", str(raised.exception))
            self.assertIsNone(earlier_record(setup.folder, setup.reference.sha256), "files that are not UTF-8 text are not records")
        self.assertIsNotNone(result)

    def test_the_run_record_is_written_last_so_a_stop_between_the_two_files_is_an_unfinished_load_that_a_retry_completes(self) -> None:
        setup = Setup(self)
        with mock.patch("scripts.ingestion.output_file.os.link", side_effect=OSError("stopped")), self.assertRaises(ClosedInputError):
            setup.load()
        self.assertEqual([f"{RUN}.load_record.json"], setup.records())
        result = setup.load()
        self.assertEqual(RECORD_FILES, files_of(setup.folder))
        self.assertEqual(RUN, result.run_id)
        self.assertTrue(table_checks_accept((setup.folder / f"{RUN}.load_record.json").read_text()))

    def test_a_run_record_whose_load_record_fields_disagree_with_its_own_is_refused(self) -> None:
        setup = Setup(self)
        setup.load()
        path = setup.folder / f"{RUN}.json"
        original = json.loads(path.read_text())
        edits: tuple[tuple[str, Callable[[dict[str, Any]], object]], ...] = (
            ("another format", lambda document: document.update(format="load_record_0")),
            ("another branch hash", lambda document: document.update(branch_hash="f" * 64)),
            ("another table snapshot", lambda document: document["tables"].update(lab_data=1)),
            ("another manifest", lambda document: document["manifest"].update(sha256="f" * 64)),
            ("manifest without a field", lambda document: document["manifest"].pop("key")),
            ("a field missing", lambda document: document.pop("tables")),
            ("a field added", lambda document: document.update(extra=1)),
        )
        for name, edit in edits:
            with self.subTest(name):
                document = json.loads(json.dumps(original))
                edit(document)
                path.write_text(json.dumps(document))
                with self.assertRaises(LoadError):
                    setup.load()
        path.write_text(json.dumps(original))
        self.assertEqual(RUN, setup.load().run_id)


class TagTest(unittest.TestCase):
    def test_the_run_tags_state_the_branch_the_two_heads_and_each_snapshot_never_the_manifest_digest_and_survive_the_run_folder_rules(self) -> None:
        setup = Setup(self)
        result = setup.load()
        tags = result_tags(result, "surgical_risk/records")
        self.assertEqual(
            {
                "surgical_risk/records/load_branch": BRANCH,
                "surgical_risk/records/base_hash": BASE_HASH,
                "surgical_risk/records/head_hash": result.head_hash,
                **{f"surgical_risk/records/snapshot_{table}": str(result.snapshots[table]) for table in TABLES},
            },
            tags,
        )
        self.assertTrue(all(len(value) <= TAG_VALUE_LIMIT for value in tags.values()))
        self.assertEqual([], [key for key in tags if SECRET_KEY.search(key)], "the run folder would replace the value of a tag whose key looks secret")


class CleanupTest(unittest.TestCase):
    """The run's copies are removed once the record is written, and kept when the load fails."""

    def prefix_versions(self, setup: Setup) -> list[tuple[str, str]]:
        return [(version.key, version.version_id) for version in setup.store.list_versions(PREFIX)]

    def test_the_copies_are_removed_by_key_and_version_ID_after_the_record_is_written(self) -> None:
        setup = Setup(self)
        result = setup.load()
        self.assertEqual([], self.prefix_versions(setup))
        self.assertEqual(2, len(setup.store.deletes))
        self.assertEqual({CLINICAL_KEY, LAB_KEY}, {key for key, _ in setup.store.deletes})
        self.assertEqual({copy.version_id for copy in result.copies}, {version for _, version in setup.store.deletes})
        self.assertEqual(RECORD_FILES, files_of(setup.folder))

    def test_a_failed_load_keeps_the_copies_for_inspection(self) -> None:
        setup = Setup(self)
        setup.job.fail_before = "lab_data"
        with self.assertRaises(LoadError):
            setup.load()
        self.assertEqual(sorted([CLINICAL_KEY, LAB_KEY]), sorted(key for key, _ in self.prefix_versions(setup)))
        self.assertEqual([], setup.store.deletes)

    def test_a_job_past_its_deadline_keeps_the_copies_too(self) -> None:
        setup = Setup(self)
        setup.job.exit_code = 124
        with self.assertRaises(LoadError):
            setup.load()
        self.assertEqual(2, len(self.prefix_versions(setup)))

    def test_a_removal_that_fails_leaves_the_record_and_a_second_call_removes_the_copies_and_changes_nothing_else(self) -> None:
        setup = Setup(self)
        setup.store.fail_deletes = True
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertIn("call again", str(raised.exception))
        self.assertEqual(RECORD_FILES, files_of(setup.folder))
        self.assertEqual(2, len(self.prefix_versions(setup)))
        setup.store.fail_deletes = False
        runs = setup.job.runs
        result = setup.load()
        self.assertEqual([], self.prefix_versions(setup))
        self.assertEqual(runs, setup.job.runs)
        self.assertEqual(RUN, result.run_id)

    def test_every_version_of_a_table_copy_is_removed_not_only_the_last_one(self) -> None:
        setup = Setup(self)
        setup.store.corrupt.add(setup.landed.keys["clinical_data.csv"])
        with self.assertRaises(CopyError):
            setup.load()
        setup.store.corrupt.clear()
        setup.load()
        self.assertEqual([], self.prefix_versions(setup))
        self.assertEqual(3, len(setup.store.deletes), "the corrupted first copy and the replacement of clinical_data, and the copy of lab_data")

    def test_a_second_call_of_a_finished_run_makes_no_copy_and_no_removal(self) -> None:
        setup = Setup(self)
        setup.load()
        copies, deletes, writes = list(setup.store.copies), list(setup.store.deletes), list(setup.store.writes)
        setup.load()
        self.assertEqual((copies, deletes, writes), (setup.store.copies, setup.store.deletes, setup.store.writes))

    def test_an_object_in_the_prefix_that_is_not_a_table_is_left_where_it_is(self) -> None:
        setup = Setup(self)
        setup.load()
        extra = setup.store.put_object(PREFIX + "other.csv", b"x")
        setup.load()
        self.assertEqual([(extra.key, extra.version_id)], self.prefix_versions(setup))


class ManifestConventionTest(unittest.TestCase):
    def test_the_merge_message_line_is_the_key_a_space_and_the_manifest_SHA_256(self) -> None:
        digest = "ab" * 32
        self.assertEqual(f"records-manifest: {digest}", manifest_line(digest))
        self.assertEqual(digest, recorded_manifest(f"load raw records\n\n{manifest_line(digest)}\n"))
        self.assertEqual(digest, recorded_manifest(manifest_line(digest)))

    def test_a_message_without_a_well_formed_line_records_nothing(self) -> None:
        digest = "ab" * 32
        for message in (
            "",
            "merge raw_records",
            f"records-manifest:{digest}",
            f"records-manifest: {digest.upper()}",
            f"records-manifest: {digest[:-1]}",
            f"x records-manifest: {digest}",
            f"records-manifest: {digest}0",
        ):
            with self.subTest(message=message):
                self.assertIsNone(recorded_manifest(message))

    def test_a_digest_that_is_not_64_lower_case_hex_digits_is_refused_when_a_line_is_made(self) -> None:
        for digest in ("", "ab", "AB" * 32, "zz" * 32):
            with self.subTest(digest=digest), self.assertRaises(ValueError):
                manifest_line(digest)


def write_earlier(setup: Setup, run: str = "run_earlier", age: float = 0.0) -> LoadResult:
    """The record of an earlier run of the same manifest, written to the record folder with a file time that is ``age`` seconds after the epoch's start."""
    earlier = LoadResult(
        run,
        setup.reference,
        f"load_{run}",
        BASE_HASH,
        "c" * 64,
        {"clinical_data": 1, "lab_data": 2, "track_list": 3},
        (),
    )
    path = write_record(setup.folder, earlier)
    os.utime(path, (1_000_000 + age, 1_000_000 + age))
    return earlier


class SameManifestTest(unittest.TestCase):
    """A load whose manifest any commit of the default branch's history already records returns the record of the earlier run and starts nothing."""

    def earlier(self, setup: Setup, run: str = "run_earlier", age: float = 0.0) -> LoadResult:
        return write_earlier(setup, run, age)

    def test_the_earlier_runs_record_is_returned_and_nothing_is_copied_started_or_branched(self) -> None:
        setup = Setup(self)
        earlier = self.earlier(setup)
        setup.catalog.recorded = {setup.reference.sha256}
        self.assertEqual(earlier, setup.load())
        self.assertEqual([], setup.store.copies)
        self.assertEqual([], setup.job.calls)
        self.assertEqual(["has_recorded_manifest"], setup.catalog.calls)
        self.assertEqual(["run_earlier.json", "run_earlier.load_record.json"], files_of(setup.folder))

    def test_control_another_manifest_on_main_or_none_loads_as_usual(self) -> None:
        for recorded in (set(), {"0" * 64}):
            with self.subTest(recorded=recorded):
                setup = Setup(self)
                self.earlier(setup)
                setup.catalog.recorded = recorded
                result = setup.load()
                self.assertEqual(RUN, result.run_id)

    def test_the_gate_still_runs_first_so_a_substituted_version_is_refused_even_when_main_records_the_manifest(self) -> None:
        setup = Setup(self)
        self.earlier(setup)
        setup.catalog.recorded = {setup.reference.sha256}
        setup.store.put_object(setup.landed.keys["lab_data.csv"], b"caseid\n9\n")
        with self.assertRaises(GateRefused):
            setup.load()
        self.assertEqual([], setup.catalog.calls)

    def test_a_manifest_that_main_records_with_no_record_of_its_load_here_is_refused_and_starts_nothing(self) -> None:
        setup = Setup(self)
        setup.catalog.recorded = {setup.reference.sha256}
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertIn("no record", str(raised.exception))
        self.assertEqual([], setup.job.calls)
        self.assertEqual([], setup.store.copies)

    def test_when_several_records_hold_the_manifest_the_newest_file_is_returned(self) -> None:
        setup = Setup(self)
        self.earlier(setup, "run_old", age=0.0)
        newest = self.earlier(setup, "run_new", age=50.0)
        self.earlier(setup, "run_middle", age=10.0)
        setup.catalog.recorded = {setup.reference.sha256}
        self.assertEqual(newest, setup.load())

    def test_a_record_of_another_manifest_is_not_returned(self) -> None:
        setup = Setup(self)
        absent = ManifestRef("example-bucket", f"manifests/probe_set/{'0' * 64}.json", "v1", "0" * 64)
        other = LoadResult("run_other", absent, "load_run_other", BASE_HASH, "c" * 64, {"clinical_data": 1}, ())
        write_record(setup.folder, other)
        setup.catalog.recorded = {setup.reference.sha256}
        with self.assertRaises(LoadError):
            setup.load()

    def test_the_run_that_has_its_own_record_is_returned_before_the_catalog_is_asked_about_the_manifest(self) -> None:
        setup = Setup(self)
        setup.load()
        setup.catalog.recorded = {setup.reference.sha256}
        setup.catalog.calls.clear()
        self.assertEqual(RUN, setup.load().run_id)
        self.assertNotIn("has_recorded_manifest", setup.catalog.calls)


class ReadKeyVerificationTest(unittest.TestCase):
    """After the job every read key holds exactly the one version the run wrote, or the load fails as ``copy_changed`` and records nothing."""

    def finished_nothing(self, setup: Setup) -> None:
        self.assertEqual([], setup.records())
        self.assertIn(BRANCH, setup.catalog.heads, "the load branch is left, unmerged, for inspection")
        self.assertEqual(BASE_HASH, setup.catalog.heads["main"])
        self.assertEqual([], setup.store.deletes, "the copies are kept for inspection")

    def test_a_version_substituted_during_the_job_and_still_current_fails_the_load_as_copy_changed(self) -> None:
        setup = Setup(self)
        setup.job.during["track_list"] = lambda branch: setup.store.put_object(CLINICAL_KEY, b"substituted")
        with self.assertRaises(CopyChanged) as raised:
            setup.load()
        self.assertIn("copy_changed", str(raised.exception))
        self.finished_nothing(setup)

    def test_a_version_substituted_and_then_the_original_bytes_written_again_fails_the_load_although_the_current_bytes_are_right(self) -> None:
        setup = Setup(self)

        def substitute_then_restore(branch: str) -> None:
            setup.store.put_object(LAB_KEY, b"substituted")
            setup.store.put_object(LAB_KEY, RELEASE_FILES["lab_data.csv"])

        setup.job.during["track_list"] = substitute_then_restore
        with self.assertRaises(CopyChanged):
            setup.load()
        self.finished_nothing(setup)

    def test_a_delete_marker_written_during_the_job_fails_the_load(self) -> None:
        setup = Setup(self)
        setup.job.during["track_list"] = lambda branch: setup.store.put_delete_marker(CLINICAL_KEY)
        with self.assertRaises(CopyChanged):
            setup.load()
        self.finished_nothing(setup)

    def test_control_when_nothing_else_is_written_the_load_finishes_and_the_run_record_is_written(self) -> None:
        setup = Setup(self)
        setup.load()
        self.assertEqual(RECORD_FILES, files_of(setup.folder))

    def test_the_check_runs_before_the_head_and_the_snapshots_are_judged_and_before_the_record(self) -> None:
        setup = Setup(self)
        setup.job.during["track_list"] = lambda branch: setup.store.put_object(CLINICAL_KEY, b"substituted")
        setup.job.commits = False
        with self.assertRaises(CopyChanged):
            setup.load()


class RunStateTest(unittest.TestCase):
    """A retry deletes only what the run's state file names, and refuses a version or a branch it does not name."""

    def test_the_state_names_each_copy_and_the_branch_with_its_base_hash(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        state = RunState(setup.folder, RUN)
        self.assertEqual({CLINICAL_KEY, LAB_KEY}, set(state.keys()))
        self.assertEqual((BRANCH, BASE_HASH), state.branch)

    def test_a_version_at_a_read_key_that_the_state_does_not_name_is_refused_on_a_retry_and_never_deleted(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        stranger = setup.store.put_object(CLINICAL_KEY, b"stranger")
        with self.assertRaises(CopyError) as raised:
            setup.load()
        self.assertIn("not recorded", str(raised.exception))
        self.assertEqual([], setup.store.deletes)
        self.assertIn((stranger.key, stranger.version_id), [(version.key, version.version_id) for version in setup.store.list_versions(CLINICAL_KEY)])

    def test_a_branch_of_the_run_s_name_that_the_state_does_not_record_is_refused_and_never_deleted(self) -> None:
        setup = Setup(self)
        setup.catalog.make_branch(BRANCH)
        setup.catalog.calls.clear()
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertIn("no record that this run created it", str(raised.exception))
        self.assertNotIn(f"delete_branch {BRANCH}", setup.catalog.calls)
        self.assertIn(BRANCH, setup.catalog.heads)
        self.assertEqual([], setup.job.calls)
        self.assertEqual([], setup.store.copies, "the refusal came before the first copy")

    def test_a_branch_that_the_state_records_is_deleted_at_its_current_head_and_made_again(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        setup.catalog.calls.clear()
        result = setup.load()
        self.assertEqual(RUN, result.run_id)
        self.assertIn(f"delete_branch {BRANCH}", setup.catalog.calls)
        self.assertEqual((BRANCH, BASE_HASH), RunState(setup.folder, RUN).branch)

    def test_a_recorded_branch_that_is_gone_is_made_again_without_a_delete(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        del setup.catalog.heads[BRANCH], setup.catalog.tables[BRANCH]
        setup.catalog.calls.clear()
        setup.load()
        self.assertNotIn(f"delete_branch {BRANCH}", setup.catalog.calls)

    def test_a_state_file_that_is_not_of_its_form_stops_the_load_before_anything_is_touched(self) -> None:
        setup = Setup(self)
        (setup.folder / f"{RUN}.state.json").write_text("{}")
        with self.assertRaises(StateError):
            setup.load()
        self.assertEqual([], setup.store.copies)
        self.assertEqual([], setup.job.calls)

    def test_the_removal_after_a_finished_load_deletes_exactly_the_recorded_versions_and_leaves_a_stranger(self) -> None:
        setup = Setup(self)
        result = setup.load()
        stranger = setup.store.put_object(CLINICAL_KEY, b"stranger")
        setup.load()
        self.assertEqual({(copy.key, copy.version_id) for copy in result.copies}, set(setup.store.deletes))
        self.assertEqual([(stranger.key, stranger.version_id)], [(version.key, version.version_id) for version in setup.store.list_versions(CLINICAL_KEY)])


# The fields that the Airbyte release added to its receipts, typed here as that release wrote them (``scripts/ingestion/record_load.py`` and
# ``record_state.py`` at 52fc950): one sync job of each table, and the pinned connector images.
OLD_JOBS = {"clinical_data": 41, "lab_data": 42, "track_list": 43}
OLD_CONNECTORS = ["airbyte/source-s3:4.17.1", "airbyte/source-file:0.6.0", "airbyte/destination-s3-data-lake:0.3.20"]
AWS_STORE = "aws_s3"
RETIRE_MESSAGE = (
    "this run is an unfinished record load of the earlier Airbyte release, which this release does not continue: retire it as the README section"
    " 'Retire an unfinished Airbyte record load' says, then load with a new run ID"
)


def old_state(folder: Path, *, copies: dict[str, list[str]] | None = None, branch: dict[str, str] | None = None, **changes: Any) -> Path:
    document = {"format": "load_state_1", "run_id": RUN, "copies": copies or {}, "branch": branch, "jobs": dict(OLD_JOBS)} | changes
    path = folder / f"{RUN}.state.json"
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")
    return path


def as_the_airbyte_release_left_it(setup: Setup) -> str:
    """A finished load whose receipts are then written as the Airbyte release wrote them: its record has the two more fields and its state the old form.
    Returns the text of the record."""
    setup.load()
    record = setup.folder / f"{RUN}.json"
    document = json.loads(record.read_text()) | {"jobs": dict(OLD_JOBS), "connectors": list(OLD_CONNECTORS)}
    record.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")
    old_state(setup.folder, branch={"name": BRANCH, "created_from": BASE_HASH})
    return record.read_text()


class AirbyteReceiptTest(unittest.TestCase):
    """A finished run of the Airbyte release still gives its record; an unfinished one is refused with the way to retire it."""

    def test_control_a_finished_run_of_the_airbyte_release_returns_its_record_and_starts_copies_and_branches_nothing(self) -> None:
        setup = Setup(self)
        text = as_the_airbyte_release_left_it(setup)
        copies, job_calls, calls = list(setup.store.copies), list(setup.job.calls), len(setup.catalog.calls)
        result = setup.load()
        self.assertEqual((RUN, BRANCH, BASE_HASH), (result.run_id, result.branch, result.base_hash))
        self.assertEqual(text, result.to_json(), "the record is read whole and written back as it was")
        self.assertEqual((copies, job_calls), (setup.store.copies, setup.job.calls))
        self.assertEqual([], [call for call in setup.catalog.calls[calls:] if call.startswith(("create_branch", "delete_branch", "assign_branch"))])
        self.assertEqual(result, read_record(setup.folder, RUN))
        self.assertEqual("load_state_1", json.loads((setup.folder / f"{RUN}.state.json").read_text())["format"])

    def test_a_copy_that_the_airbyte_release_could_not_remove_is_removed_by_its_recorded_version_in_the_store_that_holds_it(self) -> None:
        setup = Setup(self)
        setup.store.store_name = AWS_STORE
        as_the_airbyte_release_left_it(setup)
        left = setup.store.put_object(CLINICAL_KEY, RELEASE_FILES["clinical_data.csv"])
        old_state(setup.folder, copies={CLINICAL_KEY: [left.version_id]}, branch={"name": BRANCH, "created_from": BASE_HASH})
        setup.store.deletes.clear()
        setup.load()
        self.assertEqual([(CLINICAL_KEY, left.version_id)], setup.store.deletes)
        state = RunState(setup.folder, RUN)
        self.assertEqual(set(), set(state.keys()))
        self.assertEqual(OLD_JOBS, json.loads((setup.folder / f"{RUN}.state.json").read_text())["jobs"], "what the old release recorded is kept")

    def test_the_same_manifest_on_another_run_returns_the_record_of_the_airbyte_release(self) -> None:
        setup = Setup(self)
        text = as_the_airbyte_release_left_it(setup)
        setup.catalog.recorded.add(setup.reference.sha256)
        runs = setup.job.runs
        self.assertEqual(text, setup.load(run="run_20261127_0ther000").to_json())
        self.assertEqual(runs, setup.job.runs)

    def test_an_unfinished_run_of_the_airbyte_release_is_refused_with_the_fixed_message_before_anything_is_touched(self) -> None:
        for label, copies, branch, recorded in (
            ("copies and a branch", {CLINICAL_KEY: ["v1"]}, {"name": BRANCH, "created_from": BASE_HASH}, False),
            ("nothing yet", {}, None, False),
            ("main records the manifest", {}, None, True),
        ):
            with self.subTest(label):
                setup = Setup(self)
                setup.store.store_name = AWS_STORE
                setup.catalog.make_branch(BRANCH)
                setup.catalog.calls.clear()
                if recorded:
                    setup.catalog.recorded.add(setup.reference.sha256)
                path = old_state(setup.folder, copies=copies, branch=branch)
                before = path.read_text()
                with self.assertRaises(LoadError) as raised:
                    setup.load()
                self.assertEqual(RETIRE_MESSAGE, str(raised.exception))
                self.assertEqual(([], [], [], []), (setup.store.copies, setup.store.deletes, setup.job.calls, setup.catalog.calls))
                self.assertEqual((before, [path.name]), (path.read_text(), [item.name for item in setup.folder.iterdir() if item.suffix != ".lock"]))

    def test_the_readme_holds_the_section_that_the_message_names(self) -> None:
        self.assertIn("### Retire an unfinished Airbyte record load\n", (Path(__file__).resolve().parents[2] / "README.md").read_text())

    def test_a_receipt_that_is_not_of_the_form_that_the_airbyte_release_wrote_is_refused(self) -> None:
        setup = Setup(self)
        text = as_the_airbyte_release_left_it(setup)
        document = json.loads(text)
        cases: dict[str, dict[str, Any]] = {
            "a job of one table is missing": document | {"jobs": {"clinical_data": 41, "lab_data": 42}},
            "a job of another table": document | {"jobs": OLD_JOBS | {"other": 4}},
            "a job that is not a number": document | {"jobs": OLD_JOBS | {"lab_data": "42"}},
            "a job that is a truth value": document | {"jobs": OLD_JOBS | {"lab_data": True}},
            "no connector": document | {"connectors": []},
            "a connector that is not text": document | {"connectors": [7]},
            "jobs without connectors": {name: value for name, value in document.items() if name != "connectors"},
            "connectors without jobs": {name: value for name, value in document.items() if name != "jobs"},
            "another field": document | {"extra": 1},
        }
        for label, changed in cases.items():
            with self.subTest(label), self.assertRaisesRegex(LoadError, "not a record of this form"):
                LoadResult.from_json(json.dumps(changed))
        self.assertEqual(text, LoadResult.from_json(text).to_json())

    def test_a_state_file_of_the_airbyte_release_that_is_not_of_its_form_is_refused(self) -> None:
        for label, changes in (
            ("a job that is not a number", {"jobs": {"clinical_data": "1"}}),
            ("jobs that are a list", {"jobs": [1]}),
            ("a job of another table", {"jobs": {"other": 1}}),
            ("another field", {"scratch": []}),
        ):
            with self.subTest(label):
                setup = Setup(self)
                old_state(setup.folder, **changes)
                with self.assertRaises(StateError):
                    setup.load()
                self.assertEqual(([], []), (setup.store.copies, setup.job.calls))
        setup = Setup(self)
        old_state(setup.folder, jobs={"clinical_data": 1})
        self.assertEqual({}, RunState(setup.folder, RUN).copies, "a run that stopped after its first sync is a state of the old form")


def failed_scratch(setup: Setup) -> str:
    """A first try that failed, and the name of the scratch branch that its job wrote."""
    failed_first_try(setup)
    branch = str(setup.job.plans[-1].branch)
    if SCRATCH.fullmatch(branch) is None:
        raise AssertionError(f"the job did not write on a scratch branch of the run: {branch}")
    return branch


class ScratchBranchTest(unittest.TestCase):
    """Each attempt writes on a scratch branch of its own, made at the recorded head. The load branch takes the checked head of that branch by an assignment
    that Nessie refuses when the load branch is no longer at the recorded head, so a job of an earlier attempt can reach neither."""

    def test_control_the_job_writes_on_its_scratch_branch_and_the_load_branch_is_assigned_to_the_checked_head(self) -> None:
        setup = Setup(self)
        seen: list[tuple[str, str, dict[str, str]]] = []

        def during(branch: str) -> None:
            seen.append((branch, setup.catalog.heads[BRANCH], dict(RunState(setup.folder, RUN).scratch)))

        setup.job.during["clinical_data"] = during
        result = setup.load()
        (plan,) = setup.job.plans
        self.assertRegex(plan.branch, SCRATCH)
        self.assertEqual([(plan.branch, BASE_HASH, {plan.branch: BASE_HASH})], seen, "the load branch is at its base and the scratch is recorded")
        self.assertEqual(BASE_HASH, setup.catalog.created_at[plan.branch])
        self.assertEqual([(BRANCH, BASE_HASH, plan.branch, result.head_hash)], setup.catalog.assignments)
        self.assertEqual((BRANCH, result.head_hash), (result.branch, setup.catalog.heads[BRANCH]))
        calls = setup.catalog.calls
        self.assertLess(calls.index(f"written_only_by {plan.branch}"), calls.index(f"assign_branch {BRANCH}"))
        self.assertNotIn(plan.branch, setup.catalog.heads, "the scratch branch is deleted")
        self.assertEqual(({}, []), (RunState(setup.folder, RUN).scratch, setup.catalog.violations))

    def test_a_failed_attempt_keeps_its_scratch_branch_recorded_and_leaves_the_load_branch_at_its_base(self) -> None:
        setup = Setup(self)
        first = failed_scratch(setup)
        self.assertEqual(BASE_HASH, setup.catalog.heads[BRANCH])
        self.assertNotEqual(BASE_HASH, setup.catalog.heads[first])
        self.assertEqual({first: BASE_HASH}, RunState(setup.folder, RUN).scratch)
        self.assertEqual([], setup.catalog.assignments)

    def test_each_attempt_has_a_scratch_branch_of_its_own_and_the_retry_deletes_the_leftover_that_it_owns(self) -> None:
        setup = Setup(self)
        first = failed_scratch(setup)
        setup.catalog.calls.clear()
        setup.load()
        second = setup.job.plans[-1].branch
        self.assertRegex(second, SCRATCH)
        self.assertNotEqual(first, second)
        self.assertLess(setup.catalog.calls.index(f"delete_branch {first}"), setup.catalog.calls.index(f"create_branch {second}"))
        self.assertEqual(([BRANCH, "main"], {}, []), (sorted(setup.catalog.chains), RunState(setup.folder, RUN).scratch, setup.catalog.violations))

    def test_a_commit_on_the_load_branch_while_the_job_runs_refuses_the_assignment_and_records_nothing(self) -> None:
        setup = Setup(self)

        def stale(_branch: str) -> None:
            setup.catalog.commit_table(BRANCH, "clinical_data", "a-job-of-an-earlier-attempt")

        setup.job.during["lab_data"] = stale
        with self.assertRaisesRegex(LoadError, "moved while the job ran"):
            setup.load()
        scratch = setup.job.plans[-1].branch
        self.assertEqual([], setup.records())
        self.assertEqual("a-job-of-an-earlier-attempt", setup.catalog.writers[setup.catalog.heads[BRANCH]], "the load branch is left as it was found")
        self.assertIn(scratch, setup.catalog.heads)
        self.assertEqual({scratch: BASE_HASH}, RunState(setup.folder, RUN).scratch)
        self.assertEqual([], setup.store.deletes)

    def test_a_commit_that_lands_on_the_scratch_branch_after_the_check_is_not_published(self) -> None:
        setup = Setup(self)
        original = setup.catalog.assign_branch
        late: list[str] = []

        def late_commit(branch: str, expected_head: str, source: str, source_head: str) -> None:
            setup.catalog.commit_table(source, "clinical_data", "a-late-writer")
            late.append(setup.catalog.heads[source])
            original(branch, expected_head, source, source_head)

        with mock.patch.object(setup.catalog, "assign_branch", late_commit):
            result = setup.load()
        self.assertEqual(result.head_hash, setup.catalog.heads[BRANCH])
        self.assertNotIn(late[0], setup.catalog.chains[BRANCH])
        self.assertEqual({}, RunState(setup.folder, RUN).scratch)

    def test_a_stop_after_the_assignment_and_before_the_record_is_an_unfinished_load_that_a_retry_completes(self) -> None:
        setup = Setup(self)
        setup.catalog.stop_after.add("assign_branch")
        with self.assertRaises(Stopped):
            setup.load()
        self.assertEqual([], setup.records())
        result = setup.load()
        self.assertEqual(result.head_hash, setup.catalog.heads[BRANCH])
        self.assertEqual(([BRANCH, "main"], {}, []), (sorted(setup.catalog.chains), RunState(setup.folder, RUN).scratch, setup.catalog.violations))

    def test_a_scratch_branch_that_cannot_be_deleted_after_the_record_stays_recorded_and_a_second_call_deletes_it(self) -> None:
        setup = Setup(self)
        original = setup.catalog.delete_branch

        def refuse_scratch(branch: str, head: str) -> None:
            if SCRATCH.fullmatch(branch):
                raise LoadError("catalog_error: delete_branch failed")
            original(branch, head)

        with mock.patch.object(setup.catalog, "delete_branch", refuse_scratch), self.assertRaisesRegex(LoadError, "the load is recorded"):
            setup.load()
        scratch = setup.job.plans[-1].branch
        self.assertIn(f"{RUN}.json", setup.records())
        self.assertEqual({scratch: BASE_HASH}, RunState(setup.folder, RUN).scratch)
        runs = setup.job.runs
        setup.load()
        self.assertEqual((runs, [BRANCH, "main"], {}), (setup.job.runs, sorted(setup.catalog.chains), RunState(setup.folder, RUN).scratch))
        self.assertEqual([], setup.catalog.violations)

    def test_a_scratch_branch_that_this_run_does_not_record_is_never_deleted(self) -> None:
        setup = Setup(self)
        stranger = f"scratch_{RUN}_deadbeef"
        setup.catalog.make_branch(stranger)
        setup.load()
        self.assertRegex(setup.job.plans[-1].branch, SCRATCH, "the run has a scratch branch of its own beside the stranger")
        self.assertNotEqual(stranger, setup.job.plans[-1].branch)
        self.assertIn(stranger, setup.catalog.heads)
        self.assertNotIn(f"delete_branch {stranger}", setup.catalog.calls)

    def test_a_recorded_scratch_that_is_not_the_branch_that_the_run_made_is_refused_before_any_copy_and_stays(self) -> None:
        for label in ("another history", "a tag"):
            with self.subTest(label):
                setup = Setup(self)
                first = failed_scratch(setup)
                if label == "a tag":
                    setup.catalog.kinds[first] = "TAG"
                else:
                    setup.catalog.chains[first] = ["e" * 64]
                copies, calls = len(setup.store.copies), len(setup.job.calls)
                with self.assertRaisesRegex(LoadError, "refused and not deleted"):
                    setup.load()
                self.assertEqual((copies, [], []), (len(setup.store.copies), setup.job.calls[calls:], setup.catalog.deleted))
                self.assertIn(first, setup.catalog.heads)

    def test_a_recorded_scratch_that_is_gone_is_forgotten_without_a_delete(self) -> None:
        setup = Setup(self)
        first = failed_scratch(setup)
        del setup.catalog.heads[first], setup.catalog.tables[first]
        setup.catalog.calls.clear()
        setup.load()
        self.assertNotIn(f"delete_branch {first}", setup.catalog.calls)
        self.assertEqual({}, RunState(setup.folder, RUN).scratch)

    def test_a_state_that_names_anything_but_a_scratch_branch_of_the_run_with_a_hash_is_refused(self) -> None:
        good = {"format": "load_state_2", "run_id": RUN, "copies": {}, "branch": None, "scratch": {f"scratch_{RUN}_0123abcd": BASE_HASH}}
        for label, scratch in (
            ("main", {"main": BASE_HASH}),
            ("the load branch", {BRANCH: BASE_HASH}),
            ("another run's scratch", {"scratch_other_0123abcd": BASE_HASH}),
            ("a hash that is short", {f"scratch_{RUN}_0123abcd": "a" * 63}),
            ("a list", [f"scratch_{RUN}_0123abcd"]),
        ):
            with self.subTest(label), tempfile.TemporaryDirectory() as folder:
                (Path(folder) / f"{RUN}.state.json").write_text(json.dumps(good | {"scratch": scratch}))
                with self.assertRaises(StateError):
                    RunState(Path(folder), RUN)
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / f"{RUN}.state.json").write_text(json.dumps(good))
            self.assertEqual({f"scratch_{RUN}_0123abcd": BASE_HASH}, RunState(Path(folder), RUN).scratch)
            with self.assertRaises(StateError):
                RunState(Path(folder), RUN).record_scratch("main", BASE_HASH)


def current_text(path: Path) -> str:
    """The text that the table checks read from the file, as the controller makes it."""
    reader: Any = record_load.current_load_record_text
    return str(reader(path))


def as_version_1(setup: Setup, *, record: bool, sidecar: bool) -> dict[str, Any]:
    """The receipts of a finished Airbyte run, with the full record, the file for the table checks or both written in version 1. Returns the full fields."""
    document: dict[str, Any] = json.loads(as_the_airbyte_release_left_it(setup))
    full = setup.folder / f"{RUN}.json"
    if record:
        full.write_text(json.dumps(document | {"format": "load_record_1"}, indent=2, sort_keys=True) + "\n")
    if sidecar:
        five = {name: document[name] for name in ("branch", "branch_hash", "manifest", "tables")} | {"format": "load_record_1"}
        (setup.folder / f"{RUN}.load_record.json").write_text(json.dumps(five, indent=2, sort_keys=True) + "\n")
    return document


class VersionOneReceiptTest(unittest.TestCase):
    """A finished load of version 1 still reopens: its full record is read as a whole, and its five-field file for the table checks is made again in memory
    from the full record only after its five fields agree with it."""

    def test_a_finished_run_reopens_and_gives_the_table_checks_their_record_whatever_version_each_receipt_has(self) -> None:
        for record, sidecar in ((True, True), (True, False), (False, True), (False, False)):
            with self.subTest(record_of_version_1=record, sidecar_of_version_1=sidecar):
                setup = Setup(self)
                document = as_version_1(setup, record=record, sidecar=sidecar)
                final = setup.folder / f"{RUN}.load_record.json"
                before = final.read_bytes()
                read = parse_load_record(current_text(final))
                self.assertEqual((document["base_hash"], document["branch_hash"]), (read.base_hash, read.branch_hash))
                runs = setup.job.runs
                result = setup.load()
                self.assertEqual((document["head_hash"], runs), (result.head_hash, setup.job.runs))
                self.assertEqual(before, final.read_bytes(), "nothing is rewritten")
                self.assertEqual(result, earlier_record(setup.folder, setup.reference.sha256))

    def test_a_version_1_file_that_disagrees_with_the_full_record_in_any_of_its_five_fields_is_refused(self) -> None:
        setup = Setup(self)
        as_version_1(setup, record=False, sidecar=True)
        final = setup.folder / f"{RUN}.load_record.json"
        good = json.loads(final.read_text())
        changes: dict[str, object] = {
            "branch": "load_run_other",
            "branch_hash": "e" * 64,
            "manifest": good["manifest"] | {"sha256": "0" * 64},
            "tables": good["tables"] | {"lab_data": 1},
            "base_hash": "d" * 64,
        }
        for name, value in changes.items():
            with self.subTest(name):
                final.write_text(json.dumps(good | {name: value}))
                with self.assertRaisesRegex(LoadError, "does not agree"):
                    current_text(final)
                with self.assertRaisesRegex(LoadError, "does not agree"):
                    setup.load()
        final.write_text(json.dumps(good))
        (setup.folder / f"{RUN}.json").unlink()
        with self.assertRaisesRegex(LoadError, "missing"):
            current_text(final)

    def test_the_table_checks_step_reads_the_file_through_that_reader(self) -> None:
        text = (Path(__file__).resolve().parents[2] / "orchestration" / "surgical_risk" / "table_checks.py").read_text()
        self.assertIn("checks.parse_load_record(current_load_record_text(Path(config.load_record)))", text)


class RunLockTest(unittest.TestCase):
    """The command line and Dagster can call one run at once: one kernel lock of the run, held from the first state read to the end of the cleanup, lets one
    call go on and refuses the other before it reads the run's state."""

    REFUSED = "another call of this run holds its lock"

    def interleave(self, setup: Setup, owner: Any, name: str, when: Callable[..., bool]) -> list[str]:
        """Call the same run again inside the first call, at the first call of ``owner.name`` for which ``when`` holds. Returns what the second call met."""
        original = getattr(owner, name)
        met: list[str] = []

        def during(*arguments: Any) -> Any:
            if not met and when(*arguments):
                met.append("entered")
                try:
                    setup.load()
                    met.append("the second call went on")
                except LoadError as error:
                    met.append(str(error))
            return original(*arguments)

        with mock.patch.object(owner, name, during):
            self.result = setup.load()
        return met[1:]

    def test_a_second_call_during_the_publication_is_refused_and_the_receipts_agree_with_the_winner(self) -> None:
        setup = Setup(self)
        met = self.interleave(setup, record_load, "write_record", lambda *_: True)
        self.assertEqual(1, len(met), met)
        self.assertIn(self.REFUSED, met[0])
        self.assertEqual(1, setup.job.runs)
        self.assertEqual(self.result.load_record_json(), (setup.folder / f"{RUN}.load_record.json").read_text())
        self.assertEqual(self.result, setup.load())

    def test_a_second_call_while_the_scratch_branch_is_made_is_refused_so_no_scratch_branch_is_orphaned(self) -> None:
        setup = Setup(self)
        met = self.interleave(setup, setup.catalog, "create_branch", lambda branch, at: SCRATCH.fullmatch(branch) is not None)
        self.assertIn(self.REFUSED, met[0])
        self.assertEqual(([BRANCH, "main"], {}), (sorted(setup.catalog.chains), RunState(setup.folder, RUN).scratch))

    def test_the_lock_is_the_run_s_own_and_ends_with_the_call_whatever_its_end(self) -> None:
        setup = Setup(self)
        lock: Any = record_load.run_lock
        with lock(setup.folder, RUN):
            with lock(setup.folder, "run_20261127_0ther000"):
                pass
            with self.assertRaisesRegex(LoadError, self.REFUSED):
                setup.load()
            self.assertEqual(([], []), (setup.store.copies, setup.job.calls))
        failed_first_try(setup)
        self.assertEqual(TABLES, sorted(setup.load().snapshots))


class RetireAirbyteLoadTest(unittest.TestCase):
    """Retiring an unfinished Airbyte run deletes only what its saved state proves is the run's own, and only after the whole state proves it."""

    def unfinished(self, *, key: str = CLINICAL_KEY, branch: str | None = BRANCH, store: str = AWS_STORE) -> tuple[Setup, str]:
        """An unfinished run of the Airbyte release, retired through ``store``: by default the store that the release copied to, AWS S3."""
        setup = Setup(self)
        setup.store.store_name = store
        version = setup.store.put_object(key, RELEASE_FILES["clinical_data.csv"])
        setup.catalog.make_branch(BRANCH)
        setup.catalog.calls.clear()
        saved = None if branch is None else {"name": branch, "created_from": BASE_HASH}
        old_state(setup.folder, copies={key: [version.version_id]}, branch=saved)
        return setup, version.version_id

    def retire(self, setup: Setup) -> None:
        function: Any = record_load.retire_airbyte_load
        setup.catalog.state_dir = None
        function(store=setup.store, catalog=setup.catalog, record_dir=setup.folder, run_id=RUN)

    def test_control_the_run_s_own_copies_and_branch_are_deleted_and_the_state_is_kept_aside(self) -> None:
        setup, version = self.unfinished()
        self.retire(setup)
        self.assertEqual(([(CLINICAL_KEY, version)], [BRANCH]), (setup.store.deletes, setup.catalog.deleted))
        self.assertEqual([f"{RUN}.retired"], sorted(path.name for path in setup.folder.iterdir() if not path.name.endswith(".lock")))

    def test_a_branch_delete_that_was_acknowledged_and_not_applied_stops_the_retirement_and_keeps_the_state(self) -> None:
        setup, _ = self.unfinished()
        setup.catalog.unapplied_deletes = {BRANCH}
        with self.assertRaises(LoadError) as raised:
            self.retire(setup)
        self.assertIn("acknowledged", str(raised.exception))
        self.assertIn(BRANCH, setup.catalog.heads)
        self.assertTrue((setup.folder / f"{RUN}.state.json").exists())
        self.assertFalse((setup.folder / f"{RUN}.retired").exists())
        self.assertEqual(BRANCH, (RunState(setup.folder, RUN).branch or ("", ""))[0])

    def retire_with_read_back(self, setup: Setup, body: bytes) -> list[str]:
        """Retire with a branch delete that is acknowledged and not applied, and the read after it answered by Nessie with a 404 of ``body``."""
        server = Server()
        server.fail, server.fail_body = (f"/trees/{BRANCH}", 404), body
        answered = NessieCatalog(Client(server))
        deleted: list[str] = []
        delete, read = setup.catalog.delete_branch, setup.catalog.reference

        def delete_branch(branch: str, head: str) -> None:
            delete(branch, head)
            deleted.append(branch)

        def reference(branch: str) -> Any:
            return answered.reference(branch) if deleted else read(branch)

        with (
            mock.patch.object(setup.catalog, "delete_branch", delete_branch),
            mock.patch.object(setup.catalog, "reference", reference),
            self.assertRaises(LoadError),
        ):
            self.retire(setup)
        return deleted

    def test_a_branch_whose_read_back_is_a_404_other_than_reference_not_found_stops_the_retirement_and_keeps_the_state(self) -> None:
        for name, body in NOT_ABSENCE:
            with self.subTest(name):
                setup, _ = self.unfinished()
                setup.catalog.unapplied_deletes = {BRANCH}
                self.assertEqual([BRANCH], self.retire_with_read_back(setup, body))
                self.assertTrue((setup.folder / f"{RUN}.state.json").exists())
                self.assertFalse((setup.folder / f"{RUN}.retired").exists())
                self.assertEqual(BRANCH, (RunState(setup.folder, RUN).branch or ("", ""))[0])

    def test_a_copy_delete_that_was_acknowledged_and_not_applied_stops_the_retirement_and_keeps_the_state(self) -> None:
        setup, version = self.unfinished()
        setup.store.unapplied_deletes = {version}
        with self.assertRaises(LoadError):
            self.retire(setup)
        self.assertEqual(frozenset({version}), RunState(setup.folder, RUN).versions(CLINICAL_KEY))
        self.assertFalse((setup.folder / f"{RUN}.retired").exists())

    def test_a_state_that_names_anything_that_is_not_the_run_s_own_is_refused_before_any_deletion(self) -> None:
        other = CLINICAL_KEY.replace(f"/{RUN}/", "/run_20261127_0ther000/")
        for label, key, branch, extra in (
            ("a copy key of another run", other, BRANCH, False),
            ("one own key and one of another run", CLINICAL_KEY, BRANCH, True),
            ("the load branch of another run", CLINICAL_KEY, "load_run_20261127_0ther000", False),
            ("a branch that the state does not record", CLINICAL_KEY, None, False),
        ):
            with self.subTest(label):
                setup, version = self.unfinished(key=key, branch=branch)
                if extra:
                    added = setup.store.put_object(other, b"another run")
                    old_state(setup.folder, copies={key: [version], other: [added.version_id]}, branch={"name": BRANCH, "created_from": BASE_HASH})
                state = (setup.folder / f"{RUN}.state.json").read_text()
                with self.assertRaisesRegex(LoadError, "refused"):
                    self.retire(setup)
                self.assertEqual(([], []), (setup.store.deletes, setup.catalog.deleted))
                self.assertEqual(state, (setup.folder / f"{RUN}.state.json").read_text())

    def test_a_finished_run_a_run_of_this_release_a_missing_state_and_a_held_run_are_refused(self) -> None:
        setup = Setup(self)
        as_the_airbyte_release_left_it(setup)
        with self.assertRaisesRegex(LoadError, "refused"):
            self.retire(setup)
        fresh = Setup(self)
        failed_first_try(fresh)
        for refused in (fresh, Setup(self)):
            deletes, deleted = list(refused.store.deletes), list(refused.catalog.deleted)
            with self.assertRaisesRegex(LoadError, "refused"):
                self.retire(refused)
            self.assertEqual((deletes, deleted), (refused.store.deletes, refused.catalog.deleted))
        held, _ = self.unfinished()
        lock: Any = record_load.run_lock
        with lock(held.folder, RUN), self.assertRaisesRegex(LoadError, "holds its lock"):
            self.retire(held)
        self.assertEqual([], held.store.deletes)

    def test_the_command_retires_through_the_same_rules_with_the_container_s_settings(self) -> None:
        for finished, code in ((False, 0), (True, 1)):
            with self.subTest(finished=finished):
                setup, version = self.unfinished()
                if finished:
                    (setup.folder / f"{RUN}.json").write_text("{}")
                settings = mock.Mock(record_dir=setup.folder, nessie_uri="http://nessie:19120/api/v2", aws_profile="p", region="us-west-2", bucket="b")
                output, errors = io.StringIO(), io.StringIO()
                with (
                    mock.patch.object(record_run, "settings_from_environment", return_value=settings),
                    mock.patch.object(record_run, "S3CopyStore", return_value=setup.store),
                    mock.patch.object(record_run, "NessieCatalog", return_value=setup.catalog),
                    contextlib.redirect_stdout(output),
                    contextlib.redirect_stderr(errors),
                ):
                    self.assertEqual(code, record_run.main(["retire-airbyte", "--run-id", RUN], {}), errors.getvalue())
                self.assertEqual(("retired\n" if code == 0 else ""), output.getvalue())
                self.assertEqual([(CLINICAL_KEY, version)] if code == 0 else [], setup.store.deletes)

    def test_a_run_whose_copies_are_in_another_store_than_the_retirement_s_is_refused_before_anything_is_changed(self) -> None:
        setup, _ = self.unfinished(store="aistor")
        state = (setup.folder / f"{RUN}.state.json").read_text()
        with self.assertRaises(LoadError) as raised:
            self.retire(setup)
        self.assertEqual(record_load.OTHER_STORE, str(raised.exception))
        self.assertEqual(([], [], []), (setup.store.deletes, setup.catalog.deleted, setup.catalog.calls))
        self.assertEqual(state, (setup.folder / f"{RUN}.state.json").read_text())
        self.assertFalse((setup.folder / f"{RUN}.retired").exists())

    def test_the_command_in_the_container_which_reaches_aistor_refuses_a_run_whose_copies_are_in_aws_s3_and_changes_nothing(self) -> None:
        setup, _ = self.unfinished(store="aistor")
        state = (setup.folder / f"{RUN}.state.json").read_text()
        settings = mock.Mock(record_dir=setup.folder, nessie_uri="http://nessie:19120/api/v2", aws_profile="p", region="us-east-1", bucket="b")
        output, errors = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(record_run, "settings_from_environment", return_value=settings),
            mock.patch.object(record_run, "S3CopyStore", return_value=setup.store),
            mock.patch.object(record_run, "NessieCatalog", return_value=setup.catalog),
            contextlib.redirect_stdout(output),
            contextlib.redirect_stderr(errors),
        ):
            self.assertEqual(1, record_run.main(["retire-airbyte", "--run-id", RUN], {}))
        self.assertEqual(("", [], []), (output.getvalue(), setup.store.deletes, setup.catalog.deleted))
        self.assertEqual(state, (setup.folder / f"{RUN}.state.json").read_text())

    def test_the_readme_command_is_the_tool_s_own_retirement(self) -> None:
        text = (Path(__file__).resolve().parents[2] / "README.md").read_text()
        section = text[text.index("### Retire an unfinished Airbyte record load\n") :]
        self.assertIn(
            "cd /opt/platform/compose\n"
            "env -u IMAGE_DAGSTER -u IMAGE_REPLAY -u IMAGE_SPARK -u COMPOSE_PROFILES docker compose "
            "--env-file limits.env --env-file host.env --env-file profiles.env \\\n"
            "  exec -T dagster_code_location python -m scripts.ingestion.record_run retire-airbyte --run-id <RUN_ID>\n",
            section[: section.index("\n## ")],
        )


@contextlib.contextmanager
def stopping(owner: Any, name: str, when: str) -> Iterator[None]:
    """The process stops right before or right after the call of ``owner.name``, which a test plants to interrupt a pair of steps."""
    original = getattr(owner, name)

    def stop(*arguments: Any, **keywords: Any) -> Any:
        if when == "before":
            raise Stopped(name)
        original(*arguments, **keywords)
        raise Stopped(name)

    with mock.patch.object(owner, name, stop):
        yield


# What a retry of a failed first try deletes: the first scratch branch, the load branch that it makes again, then its own scratch branch.
ONE_RETRY = ["scratch", BRANCH, "scratch"]


def kinds_of(branches: list[str]) -> list[str]:
    """Each scratch branch of the run as ``scratch``, whose name is new for each attempt, and every other branch as its name."""
    return ["scratch" if SCRATCH.fullmatch(branch) else branch for branch in branches]


def failed_first_try(setup: Setup) -> None:
    """A first try whose job wrote ``clinical_data`` and then ended with an internal error."""
    setup.job.fail_before = "lab_data"
    with contextlib.suppress(LoadError):
        setup.load()
    setup.job.fail_before = ""


class StoreBindingTest(unittest.TestCase):
    """A version ID means something only in the store that issued it, so the state names its store and a load through another store changes nothing."""

    def test_a_load_records_its_copies_with_the_store_that_holds_them(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        document = json.loads((setup.folder / f"{RUN}.state.json").read_text())
        self.assertEqual(("load_state_4", "aistor", setup.store.bucket), (document["format"], document["store"], document["bucket"]))
        self.assertTrue(document["copies"])

    def test_a_finished_run_of_the_aws_release_with_a_copy_left_is_refused_before_any_delete_or_change(self) -> None:
        setup = Setup(self)
        setup.load()
        left = setup.store.put_object(CLINICAL_KEY, RELEASE_FILES["clinical_data.csv"])
        path = setup.folder / f"{RUN}.state.json"
        path.write_text(json.dumps({"format": "load_state_2", "run_id": RUN, "copies": {CLINICAL_KEY: [left.version_id]}, "branch": None, "scratch": {}}))
        before, deletes, calls = path.read_text(), list(setup.store.deletes), len(setup.catalog.calls)
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertEqual(record_load.OTHER_STORE, str(raised.exception))
        self.assertEqual((before, deletes, []), (path.read_text(), setup.store.deletes, setup.catalog.calls[calls:]))

    def test_a_run_whose_copies_are_in_another_bucket_is_refused_by_a_load_in_this_bucket_before_any_change(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        path = setup.folder / f"{RUN}.state.json"
        document = json.loads(path.read_text())
        self.assertEqual(setup.store.bucket, document["bucket"], "the state names the bucket that holds its copies")
        first = setup.store
        left = sorted((version.key, version.version_id) for version in first.list_versions(f"records_input/{RUN}/"))
        before, calls = path.read_text(), len(setup.catalog.calls)
        # The same run ID with a valid manifest in another bucket of the same store.
        setup.landed, setup.reference = landed_records(store=CopyingMemoryStore("example-other-bucket"))
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertEqual(record_load.OTHER_STORE, str(raised.exception))
        self.assertEqual((before, [], [], []), (path.read_text(), setup.store.copies, setup.store.deletes, setup.catalog.calls[calls:]))
        self.assertEqual([], first.deletes)
        self.assertEqual(left, sorted((version.key, version.version_id) for version in first.list_versions(f"records_input/{RUN}/")))
        self.assertTrue(left, "the first bucket still holds the run's copies")

    def test_a_run_of_this_release_on_aistor_is_refused_by_a_load_through_aws_s3(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        path = setup.folder / f"{RUN}.state.json"
        before, copies = path.read_text(), list(setup.store.copies)
        setup.store.store_name = AWS_STORE
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertEqual(record_load.OTHER_STORE, str(raised.exception))
        self.assertEqual((before, copies), (path.read_text(), setup.store.copies))


class BranchDeleteReadBackTest(unittest.TestCase):
    """A branch delete that the catalog acknowledged counts only when a read of the reference shows that the branch is gone: until then the state keeps it."""

    def test_a_leftover_load_branch_whose_delete_was_not_applied_stays_recorded(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        recorded = RunState(setup.folder, RUN).branch
        setup.catalog.unapplied_deletes = {BRANCH}
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertIn("acknowledged", str(raised.exception))
        self.assertEqual(recorded, RunState(setup.folder, RUN).branch)

    def test_a_scratch_branch_whose_delete_was_not_applied_stays_recorded(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        scratch = dict(RunState(setup.folder, RUN).scratch)
        self.assertTrue(scratch)
        setup.catalog.unapplied_deletes = set(scratch)
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertIn("acknowledged", str(raised.exception))
        self.assertEqual(scratch, RunState(setup.folder, RUN).scratch)


class BranchOwnershipTest(unittest.TestCase):
    """A branch of a run is owned by the triple of its kind (a branch), its name and the hash that it was made at. The state file holds the name and the hash,
    written before the run uses the branch, and the catalog says the kind."""

    def test_a_branch_of_the_name_that_does_not_descend_from_the_recorded_creation_is_refused_and_not_deleted(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        del setup.catalog.heads[BRANCH], setup.catalog.tables[BRANCH]
        setup.catalog.make_branch(BRANCH, root="e" * 64)
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertIn("not the branch that this run created", str(raised.exception))
        self.assertEqual([], setup.catalog.deleted)
        self.assertIn(BRANCH, setup.catalog.heads)

    def test_a_recorded_branch_that_moved_after_the_check_is_refused_by_the_hash_that_the_check_read_and_stays(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        setup.job.on_require_idle = lambda: setup.catalog.chains[BRANCH].append("f" * 64)
        with self.assertRaises(BranchMoved):
            setup.load()
        self.assertNotIn(BRANCH, setup.catalog.deleted)
        self.assertEqual("f" * 64, setup.catalog.heads[BRANCH])

    def test_the_ownership_of_the_branch_is_checked_before_the_first_copy_and_the_first_settings_change(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        del setup.catalog.heads[BRANCH], setup.catalog.tables[BRANCH]
        setup.catalog.make_branch(BRANCH, root="e" * 64)
        copies, calls = len(setup.store.copies), len(setup.job.calls)
        with self.assertRaises(LoadError):
            setup.load()
        self.assertEqual(copies, len(setup.store.copies))
        self.assertEqual([], setup.job.calls[calls:])

    def test_a_branch_made_by_the_run_is_recorded_with_its_creation_hash_before_anything_else_uses_it(self) -> None:
        setup = Setup(self)
        setup.catalog.stop_after.add("create_branch")
        with self.assertRaises(Stopped):
            setup.load()
        self.assertEqual((BRANCH, BASE_HASH), RunState(setup.folder, RUN).branch)

    def test_a_recreation_records_the_new_pair_and_the_old_entry_is_gone_before_the_new_branch_exists(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        moved = setup.catalog.advance_main()
        setup.catalog.stop_before.add("create_branch")
        with self.assertRaises(Stopped):
            setup.load()
        self.assertNotIn(BRANCH, setup.catalog.heads)
        self.assertEqual((BRANCH, moved), RunState(setup.folder, RUN).branch, "the new pair is recorded before the branch is made")

    def test_a_creation_that_finds_the_name_taken_forgets_the_pair_it_had_just_recorded(self) -> None:
        setup = Setup(self)
        original = setup.catalog.create_branch

        def taken(branch: str, at: str) -> str:
            setup.catalog.make_branch(branch)
            return original(branch, at)

        with mock.patch.object(setup.catalog, "create_branch", taken), self.assertRaises(LoadError):
            setup.load()
        self.assertIsNone(RunState(setup.folder, RUN).branch, "a branch that this run did not make is not owned")
        self.assertEqual([], setup.catalog.deleted)

    def test_a_deletion_is_always_of_a_branch_that_the_state_file_named_at_the_hash_it_was_made_at(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        setup.catalog.advance_main()
        setup.load()
        self.assertEqual(ONE_RETRY, kinds_of(setup.catalog.deleted))
        self.assertEqual([], setup.catalog.violations)


class InterruptionTest(unittest.TestCase):
    """A stop between two steps of the branch, the state file or the jobs leaves a run that a retry finishes or refuses, and nothing unowned is deleted."""

    STEPS = (
        ("after the branch delete", lambda setup: setup.catalog.stop_after.add("delete_branch")),
        ("before the entry is cleared", lambda setup: stopping(RunState, "forget_branch", "before")),
        ("after the entry is cleared", lambda setup: stopping(RunState, "forget_branch", "after")),
        ("before the new pair is recorded", lambda setup: stopping(RunState, "record_branch", "before")),
        ("after the new pair is recorded", lambda setup: stopping(RunState, "record_branch", "after")),
        ("before the branch is made", lambda setup: setup.catalog.stop_before.add("create_branch")),
        ("after the branch is made", lambda setup: setup.catalog.stop_after.add("create_branch")),
    )

    def interrupted(self, setup: Setup, install: Callable[[Setup], Any]) -> None:
        planted = install(setup)
        with planted if planted is not None else contextlib.nullcontext(), self.assertRaises(Stopped):
            setup.load()

    def test_a_retry_after_a_stop_at_any_step_of_the_branch_finishes_the_load_and_deletes_only_what_the_state_file_named(self) -> None:
        for name, install in self.STEPS:
            with self.subTest(name):
                setup = Setup(self)
                failed_first_try(setup)
                setup.catalog.advance_main()
                self.interrupted(setup, install)
                result = setup.load()
                self.assertEqual([], setup.catalog.violations)
                self.assertEqual((BRANCH, result.base_hash), RunState(setup.folder, RUN).branch)
                self.assertEqual(TABLES, sorted(result.snapshots))

    def test_two_stops_in_a_row_the_second_after_the_branch_is_made_do_not_let_the_third_try_delete_an_unrecorded_branch(self) -> None:
        for first, second in (("delete_branch", "create_branch"), ("create_branch", "delete_branch")):
            with self.subTest(f"{first} then {second}"):
                setup = Setup(self)
                failed_first_try(setup)
                setup.catalog.advance_main()
                setup.catalog.stop_after.add(first)
                with self.assertRaises(Stopped):
                    setup.load()
                setup.catalog.advance_main()
                setup.catalog.stop_after.add(second)
                with self.assertRaises(Stopped):
                    setup.load()
                result = setup.load()
                self.assertEqual([], setup.catalog.violations)
                self.assertEqual(TABLES, sorted(result.snapshots))

    def test_a_stop_before_or_after_the_job_makes_the_retry_load_again_on_a_branch_it_remade_with_no_table_written_twice(self) -> None:
        for when in ("stop_before", "stop_after"):
            with self.subTest(when):
                setup = Setup(self)
                getattr(setup.job, when).add("run")
                with self.assertRaises(Stopped):
                    setup.load()
                result = setup.load()
                self.assertEqual(ONE_RETRY, kinds_of(setup.catalog.deleted))
                self.assertEqual([], setup.catalog.violations)
                self.assertEqual([BASE_HASH, *setup.catalog.chains[BRANCH][1:]], setup.catalog.chains[BRANCH], "the branch starts at main's head")
                self.assertEqual(1 + len(TABLES), len(setup.catalog.chains[BRANCH]), "only the retry's commits are on the branch")
                self.assertEqual(result.head_hash, setup.catalog.heads[BRANCH])

    def test_a_stop_after_the_job_s_checks_and_before_the_record_makes_the_retry_load_again_on_a_branch_it_owns(self) -> None:
        setup = Setup(self)
        with mock.patch("scripts.ingestion.record_load.write_record", side_effect=Stopped("write_record")), self.assertRaises(Stopped):
            setup.load()
        result = setup.load()
        self.assertEqual(ONE_RETRY, kinds_of(setup.catalog.deleted))
        self.assertEqual([], setup.catalog.violations)
        self.assertEqual(TABLES, sorted(result.snapshots))

    def test_a_stop_between_the_record_and_the_removal_of_the_copies_leaves_a_record_and_the_retry_removes_the_copies(self) -> None:
        setup = Setup(self)
        with mock.patch("scripts.ingestion.record_load.remove_all", side_effect=Stopped("remove_all")), self.assertRaises(Stopped):
            setup.load()
        self.assertEqual(2, len(setup.store.list_versions(PREFIX)))
        setup.load()
        self.assertEqual([], setup.store.list_versions(PREFIX))


class OwnershipFirstTest(unittest.TestCase):
    """Whatever the run would touch and does not own is found before anything is copied, branched or started."""

    def test_a_live_spark_container_at_a_retry_deletes_no_branch(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        setup.job.busy = True
        with self.assertRaises(LoadError):
            setup.load()
        self.assertEqual([], setup.catalog.deleted)

    def test_a_stranger_version_at_a_read_key_stops_the_load_before_the_branch_is_deleted_or_a_job_is_started(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        setup.store.put_object(CLINICAL_KEY, b"stranger")
        runs = setup.job.runs
        with self.assertRaises(CopyError):
            setup.load()
        self.assertEqual([], setup.catalog.deleted)
        self.assertEqual(runs, setup.job.runs)

    def test_when_both_a_read_key_and_the_branch_are_foreign_nothing_is_written(self) -> None:
        setup = Setup(self)
        setup.store.put_object(CLINICAL_KEY, b"stranger")
        setup.catalog.make_branch(BRANCH)
        with self.assertRaises((CopyError, LoadError)):
            setup.load()
        self.assertEqual([], setup.store.copies)
        self.assertEqual([], setup.store.deletes)
        self.assertEqual([], setup.catalog.deleted)


class TagOfTheNameTest(unittest.TestCase):
    """Ownership is the triple of kind, name and creation hash: a tag of the run's branch name is never a leftover branch, whatever hash it is at."""

    def retry_over_a_tag(self, setup: Setup, *, recorded: bool = True) -> LoadError:
        failed_first_try(setup)
        creation = RunState(setup.folder, RUN).branch
        self.assertIsNotNone(creation)
        del setup.catalog.heads[BRANCH], setup.catalog.tables[BRANCH]
        setup.catalog.make_tag(BRANCH, at=creation[1] if creation else BASE_HASH)
        if not recorded:
            (setup.folder / f"{RUN}.state.json").unlink()
        copies, calls = len(setup.store.copies), len(setup.job.calls)
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertEqual(copies, len(setup.store.copies), "the refusal came before any copy")
        self.assertEqual([], setup.job.calls[calls:])
        return raised.exception

    def test_a_tag_of_the_name_at_the_recorded_creation_hash_is_refused_and_no_delete_is_sent(self) -> None:
        setup = Setup(self)
        error = self.retry_over_a_tag(setup)
        self.assertIn("not a branch", str(error))
        self.assertEqual([], setup.catalog.deleted)
        self.assertEqual([], setup.catalog.typed_misses, "not even a delete that the typed call would have missed was sent")
        self.assertNotIn(f"delete_branch {BRANCH}", setup.catalog.calls)
        self.assertEqual("TAG", setup.catalog.kinds[BRANCH])
        self.assertIn(BRANCH, setup.catalog.heads)

    def test_a_tag_of_the_name_with_no_state_record_is_refused_too(self) -> None:
        setup = Setup(self)
        self.retry_over_a_tag(setup, recorded=False)
        self.assertEqual([], setup.catalog.deleted)
        self.assertNotIn(f"delete_branch {BRANCH}", setup.catalog.calls)

    def test_a_finished_run_whose_branch_name_is_now_a_tag_at_the_recorded_head_is_refused(self) -> None:
        setup = Setup(self)
        setup.load()
        setup.catalog.kinds[BRANCH] = "TAG"
        with self.assertRaises(LoadError):
            setup.load()

    def test_control_a_branch_of_the_name_at_the_recorded_creation_is_still_the_run_s_leftover(self) -> None:
        setup = Setup(self)
        failed_first_try(setup)
        self.assertEqual(TABLES, sorted(setup.load().snapshots))
        self.assertEqual(ONE_RETRY, kinds_of(setup.catalog.deleted))


class AbsenceTest(unittest.TestCase):
    def test_an_older_merged_manifest_is_found_among_all_the_markers_and_returns_the_earlier_record(self) -> None:
        setup = Setup(self)
        earlier = write_earlier(setup)
        setup.catalog.recorded = {"0" * 64, setup.reference.sha256}
        self.assertEqual(earlier, setup.load())

    def test_a_history_that_cannot_prove_absence_refuses_the_load_before_anything_is_copied_or_started(self) -> None:
        setup = Setup(self)
        setup.catalog.cannot_establish_absence = True
        with self.assertRaises(LoadError) as raised:
            setup.load()
        self.assertIn("cannot establish absence", str(raised.exception))
        self.assertEqual([], setup.store.copies)
        self.assertEqual([], setup.job.calls)

    def test_a_manifest_that_is_found_is_returned_even_when_the_rest_of_the_history_is_too_long(self) -> None:
        setup = Setup(self)
        earlier = write_earlier(setup)
        setup.catalog.cannot_establish_absence = True
        setup.catalog.recorded = {setup.reference.sha256}
        self.assertEqual(earlier, setup.load())


if __name__ == "__main__":
    unittest.main()
