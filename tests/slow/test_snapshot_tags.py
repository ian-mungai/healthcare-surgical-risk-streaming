"""The tag step of a reported run: the merged hash gets a tag with the run ID in its name, and the tag, the hash and each table's snapshot go in the run folder.

A stand-in for Nessie's API version 2 keeps the references and the contents at each hash, in the shapes that a real Nessie 0.110.1 gave in the acceptance run
of this slice, so the cases prove the step's decisions: a rerun with the same hash changes nothing, the same tag name on another hash is refused and the
folder's record is never overwritten by a different one. The calls against a real Nessie are proved by that acceptance run.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import signal
import tempfile
import threading
import time
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, unquote, urlsplit

from scripts import results
from scripts.ingestion.notice import describe_error
from scripts.stack import tags
from scripts.stack.nessie import BODY_LIMIT_BYTES, PAGE_SIZE, NessieError
from tests.fast.nessie_stand_in import (
    HASH_ONE,
    HASH_SIDE,
    HASH_TWO,
    HASH_UNKNOWN,
    METADATA,
    NAMESPACE_ENTRY,
    RUN_ID,
    TABLE,
    StandIn,
    table_entry,
)


class TagNameTest(unittest.TestCase):
    def test_the_tag_name_holds_the_run_id(self) -> None:
        self.assertEqual(f"run-{RUN_ID}", tags.tag_name(RUN_ID))
        self.assertEqual("run-6b1d2c3e-0000-4000-8000-000000000001", tags.tag_name("6b1d2c3e-0000-4000-8000-000000000001"))

    def test_a_run_id_that_is_not_a_plain_name_is_refused(self) -> None:
        for run_id in ("", " ", "a b", "../main", "run/1", "-leading-dash", "x" * 97, "run.1", "ü"):
            with self.subTest(run_id=run_id), self.assertRaises(tags.TagError):
                tags.tag_name(run_id)


class ReadTest(unittest.TestCase):
    def test_every_tag_is_listed_across_pages_and_branches_are_left_out(self) -> None:
        nessie = StandIn()
        nessie.references.update({"run-a": ("TAG", HASH_ONE), "run-b": ("TAG", HASH_TWO), "run-c": ("TAG", HASH_ONE), "side": ("BRANCH", HASH_ONE)})
        self.assertEqual({"run-a": HASH_ONE, "run-b": HASH_TWO, "run-c": HASH_ONE}, tags.list_tags(nessie))

    def test_the_branches_are_listed_the_same_way(self) -> None:
        nessie = StandIn()
        nessie.references.update({"run-a": ("TAG", HASH_ONE), "side": ("BRANCH", HASH_ONE), "other": ("BRANCH", HASH_TWO)})
        self.assertEqual({"main": HASH_TWO, "side": HASH_ONE, "other": HASH_TWO}, tags.list_references(nessie, "BRANCH"))

    def test_the_tables_at_a_reference_are_listed_across_pages_with_their_snapshots_and_the_namespace_is_left_out(self) -> None:
        nessie = StandIn()
        nessie.entries_at[HASH_TWO] = [
            NAMESPACE_ENTRY,
            table_entry(["catalog_proof", "numbers"], 222, METADATA),
            table_entry(["catalog_proof", "other"], 333, "file:/warehouse/o/metadata/1.metadata.json"),
            table_entry(["catalog_proof", "empty"], -1, "file:/warehouse/e/metadata/1.metadata.json"),
        ]
        found = tags.table_snapshots(nessie, "main")
        self.assertEqual(
            (
                tags.TableSnapshot("catalog_proof.empty", None, "file:/warehouse/e/metadata/1.metadata.json"),
                tags.TableSnapshot("catalog_proof.numbers", 222, METADATA),
                tags.TableSnapshot("catalog_proof.other", 333, "file:/warehouse/o/metadata/1.metadata.json"),
            ),
            found,
        )

    def test_a_table_with_no_snapshot_is_recorded_with_none_and_a_negative_id_counts_as_none(self) -> None:
        nessie = StandIn()
        nessie.entries_at[HASH_TWO] = [table_entry(["a", "t"], -1, "file:/w/t/metadata/1.metadata.json")]
        self.assertEqual(None, tags.table_snapshots(nessie, "main")[0].snapshot_id)


class TagRunTest(unittest.TestCase):
    def test_the_merged_hash_is_tagged_and_each_table_snapshot_is_read_at_the_merged_hash(self) -> None:
        nessie = StandIn()
        result = tags.tag_run(nessie, RUN_ID, HASH_ONE)
        self.assertEqual(("TAG", HASH_ONE), nessie.references[f"run-{RUN_ID}"])
        self.assertEqual((f"run-{RUN_ID}", HASH_ONE, True), (result.tag, result.hash, result.created))
        self.assertEqual((tags.TableSnapshot(TABLE, 111, METADATA),), result.tables)

    def test_the_snapshots_are_the_ones_at_the_tag_not_those_at_the_trunk_head(self) -> None:
        nessie = StandIn()
        result = tags.tag_run(nessie, RUN_ID, HASH_ONE)
        self.assertNotEqual(222, result.tables[0].snapshot_id)

    def test_a_rerun_with_the_same_run_and_hash_changes_nothing(self) -> None:
        nessie = StandIn()
        first = tags.tag_run(nessie, RUN_ID, HASH_ONE)
        writes = len(nessie.writes())
        second = tags.tag_run(nessie, RUN_ID, HASH_ONE)
        self.assertEqual((True, False), (first.created, second.created))
        self.assertEqual(first.tables, second.tables)
        self.assertEqual(writes, len(nessie.writes()))

    def test_the_same_tag_name_on_another_hash_is_refused_and_the_tag_stays_where_it_was(self) -> None:
        nessie = StandIn()
        tags.tag_run(nessie, RUN_ID, HASH_ONE)
        writes = len(nessie.writes())
        with self.assertRaises(tags.TagConflict) as caught:
            tags.tag_run(nessie, RUN_ID, HASH_TWO)
        self.assertIn(f"run-{RUN_ID}", str(caught.exception))
        self.assertIn(HASH_ONE, str(caught.exception))
        self.assertEqual(("TAG", HASH_ONE), nessie.references[f"run-{RUN_ID}"])
        self.assertEqual(writes, len(nessie.writes()))

    def test_a_branch_of_the_tag_name_is_refused_even_at_the_same_hash(self) -> None:
        nessie = StandIn()
        nessie.references[f"run-{RUN_ID}"] = ("BRANCH", HASH_ONE)
        with self.assertRaises(tags.TagConflict):
            tags.tag_run(nessie, RUN_ID, HASH_ONE)

    def test_a_tag_that_appears_between_the_read_and_the_create_is_compared_not_trusted(self) -> None:
        nessie = StandIn()
        real_send = nessie.send
        raced = {"done": False}

        def racing(method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
            if method == "POST" and not raced["done"]:
                raced["done"] = True
                nessie.references[f"run-{RUN_ID}"] = ("TAG", HASH_TWO)
            return real_send(method, target, payload)

        with mock.patch.object(nessie, "send", racing), self.assertRaises(tags.TagConflict):
            tags.tag_run(nessie, RUN_ID, HASH_ONE)
        self.assertEqual(("TAG", HASH_TWO), nessie.references[f"run-{RUN_ID}"])

    def test_a_refusal_other_than_not_found_when_the_tag_is_read_is_an_error_and_no_tag_is_made(self) -> None:
        nessie = StandIn()
        real_send = nessie.send

        def refusing(method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
            if method == "GET" and target.endswith(f"/trees/run-{RUN_ID}"):
                return 500, b'{"errorCode": "UNKNOWN", "message": "refused"}'
            return real_send(method, target, payload)

        with mock.patch.object(nessie, "send", refusing), self.assertRaises(NessieError) as caught:
            tags.tag_run(nessie, RUN_ID, HASH_ONE)
        self.assertEqual(500, caught.exception.status)
        self.assertEqual([], nessie.writes())

    def test_a_hash_that_is_not_a_hash_or_not_in_the_history_is_refused_and_no_tag_is_made(self) -> None:
        for value in ("main", "abc", "A" * 64, ""):
            with self.subTest(value=value):
                nessie = StandIn()
                with self.assertRaises(tags.TagError):
                    tags.tag_run(nessie, RUN_ID, value)
                self.assertEqual([], nessie.writes())
        nessie = StandIn()
        with self.assertRaises(NessieError):
            tags.tag_run(nessie, RUN_ID, HASH_UNKNOWN)
        self.assertNotIn(f"run-{RUN_ID}", nessie.references)

    def test_an_answer_to_the_create_call_that_does_not_show_a_tag_at_the_hash_is_an_error_naming_the_tag(self) -> None:
        nessie = StandIn()
        real_send = nessie.send

        def lying(method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
            status, body = real_send(method, target, payload)
            if method == "POST":
                return status, json.dumps({"reference": {"type": "TAG", "name": f"run-{RUN_ID}", "hash": HASH_TWO}}).encode()
            return status, body

        with mock.patch.object(nessie, "send", lying), self.assertRaises(NessieError) as caught:
            tags.tag_run(nessie, RUN_ID, HASH_ONE)
        self.assertIn(HASH_ONE, str(caught.exception))
        self.assertIn(f"run-{RUN_ID}", str(caught.exception))
        self.assertNotIn(HASH_TWO, str(caught.exception))


class TrunkTest(unittest.TestCase):
    def test_a_commit_that_is_only_on_another_branch_is_refused_and_no_tag_is_made(self) -> None:
        nessie = StandIn()
        with self.assertRaises(tags.NotOnTrunk) as caught:
            tags.tag_run(nessie, RUN_ID, HASH_SIDE)
        self.assertIn(HASH_SIDE, str(caught.exception))
        self.assertIn("main", str(caught.exception))
        self.assertNotIn(f"run-{RUN_ID}", nessie.references)
        self.assertEqual([], nessie.writes())

    def test_a_tag_that_already_sits_on_such_a_commit_is_refused_and_not_called_unchanged(self) -> None:
        nessie = StandIn()
        nessie.references[f"run-{RUN_ID}"] = ("TAG", HASH_SIDE)
        with self.assertRaises(tags.NotOnTrunk):
            tags.tag_run(nessie, RUN_ID, HASH_SIDE)

    def test_a_commit_that_the_log_of_main_reaches_on_a_later_page_is_accepted(self) -> None:
        nessie = StandIn()
        nessie.blank_history_pages = 3
        self.assertTrue(tags.tag_run(nessie, RUN_ID, HASH_ONE).created)

    def test_a_log_that_never_ends_is_an_error_after_the_page_limit_and_no_tag_is_made(self) -> None:
        nessie = StandIn()
        nessie.endless_history = True
        with mock.patch.object(tags, "MAX_PAGES", 5), self.assertRaises(NessieError) as caught:
            tags.tag_run(nessie, RUN_ID, HASH_ONE)
        self.assertIn("pages", str(caught.exception))
        self.assertEqual(5, len([call for call in nessie.calls if "/history" in call[1]]))
        self.assertEqual([], nessie.writes())

    def test_the_log_is_asked_at_the_head_that_was_read_whole_and_in_pages_of_bounded_size(self) -> None:
        nessie = StandIn()
        tags.tag_run(nessie, RUN_ID, HASH_ONE)
        asked = [urlsplit(target) for _, target in nessie.calls if unquote(urlsplit(target).path).endswith("/history")]
        self.assertEqual([f"/api/v2/trees/main@{HASH_TWO}/history"], [unquote(parts.path) for parts in asked])
        self.assertEqual({"max-records": [str(PAGE_SIZE)]}, parse_qs(asked[0].query))

    def test_a_commit_that_the_chain_from_the_head_does_not_reach_does_not_count_and_one_that_it_reaches_does(self) -> None:
        nessie = StandIn()
        with self.assertRaises(tags.NotOnTrunk):
            tags.tag_run(nessie, RUN_ID, HASH_SIDE)
        self.assertTrue(tags.tag_run(nessie, RUN_ID, HASH_ONE).created)

    def test_a_trunk_that_is_not_a_branch_is_refused(self) -> None:
        nessie = StandIn()
        nessie.references["fake_trunk"] = ("TAG", HASH_TWO)
        nessie.logs["fake_trunk"] = [HASH_TWO, HASH_ONE]
        nessie.default_branch = "fake_trunk"
        with self.assertRaises(tags.NotOnTrunk):
            tags.tag_run(nessie, RUN_ID, HASH_ONE)


class DefaultBranchTest(unittest.TestCase):
    """The trunk is the default branch that Nessie names. ``--trunk`` only asserts it."""

    def test_a_commit_that_exists_only_on_a_side_branch_is_refused_when_that_branch_is_named_as_the_trunk(self) -> None:
        nessie = StandIn()
        with self.assertRaises(tags.NotOnTrunk) as caught:
            tags.tag_run(nessie, RUN_ID, HASH_SIDE, "side")
        self.assertEqual(
            "the trunk argument is not Nessie's default branch: a run's tag is made on a hash of the default branch", describe_error(caught.exception)
        )
        self.assertEqual([], nessie.writes())
        self.assertEqual(["/api/v2/config"], [target for _, target in nessie.calls])

    def test_the_trunk_is_the_default_branch_that_nessie_names_when_none_is_given(self) -> None:
        nessie = StandIn()
        nessie.default_branch = "side"
        self.assertTrue(tags.tag_run(nessie, RUN_ID, HASH_SIDE).created)
        with self.assertRaises(tags.NotOnTrunk):
            tags.tag_run(nessie, f"{RUN_ID}x", HASH_TWO)

    def test_a_trunk_that_is_the_default_branch_is_accepted_as_an_assertion(self) -> None:
        self.assertEqual("main", tags.tag_run(StandIn(), RUN_ID, HASH_ONE, "main").trunk)
        self.assertEqual("main", tags.tag_run(StandIn(), RUN_ID, HASH_ONE).trunk)

    def test_a_configuration_without_a_default_branch_is_an_error_and_nothing_is_written(self) -> None:
        for name in (None, "", 7, ["main"]):
            with self.subTest(name=name):
                nessie = StandIn()
                nessie.default_branch = name
                with self.assertRaises(NessieError):
                    tags.tag_run(nessie, RUN_ID, HASH_ONE)
                self.assertEqual([], nessie.writes())

    def test_the_command_refuses_a_trunk_that_is_not_the_default_branch_before_any_other_call(self) -> None:
        nessie = StandIn()
        with tempfile.TemporaryDirectory() as directory:
            folder = str(Path(directory) / "run")
            code, out, err = run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_SIDE, "--run-folder", folder, "--trunk", "side"], nessie)
            written = Path(folder).exists()
        self.assertEqual((1, "", results.line("the_trunk_argument_is_not_nessie")), (code, out, err))
        self.assertEqual([], nessie.writes())
        self.assertNotIn(f"run-{RUN_ID}", nessie.references)
        self.assertFalse(written)
        self.assertEqual(1, len(nessie.calls))


class EntriesTest(unittest.TestCase):
    """Every table entry carries its content: a metadata location and a snapshot ID. Nothing incomplete is recorded as verified."""

    def entries(self, *entries: dict[str, Any]) -> StandIn:
        nessie = StandIn()
        nessie.entries_at[HASH_ONE] = [NAMESPACE_ENTRY, *entries]
        return nessie

    def test_an_entry_without_content_is_an_error_naming_the_table_and_the_tag_step_exits_1_with_no_record(self) -> None:
        bare = {"type": "ICEBERG_TABLE", "name": {"elements": ["catalog_proof", "numbers"]}}
        nessie = self.entries(bare)
        with self.assertRaises(NessieError) as caught:
            tags.tag_run(nessie, RUN_ID, HASH_ONE)
        self.assertIn("catalog_proof.numbers", str(caught.exception))
        with tempfile.TemporaryDirectory() as directory:
            code, out, err = run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", str(Path(directory) / "run")], nessie)
            self.assertFalse((Path(directory) / "run").exists())
        self.assertEqual((1, "", results.line("entry_refused")), (code, out, err))

    def test_content_with_no_metadata_location_or_an_empty_one_or_one_that_is_not_text_is_an_error(self) -> None:
        for location in (None, "", 5, ["x"]):
            with self.subTest(location=location):
                entry = table_entry(["catalog_proof", "numbers"], 111, "x")
                entry["content"]["metadataLocation"] = location
                with self.assertRaises(NessieError) as caught:
                    tags.tag_run(self.entries(entry), RUN_ID, HASH_ONE)
                self.assertIn("catalog_proof.numbers", str(caught.exception))
        entry = table_entry(["catalog_proof", "numbers"], 111, "x")
        del entry["content"]["metadataLocation"]
        with self.assertRaises(NessieError):
            tags.tag_run(self.entries(entry), RUN_ID, HASH_ONE)

    def test_a_snapshot_id_that_is_missing_or_not_an_integer_or_below_the_no_snapshot_value_is_an_error(self) -> None:
        for snapshot in ("5", 5.0, True, None, -2, [1]):
            with self.subTest(snapshot=snapshot):
                entry = table_entry(["catalog_proof", "numbers"], 111, METADATA)
                entry["content"]["snapshotId"] = snapshot
                with self.assertRaises(NessieError) as caught:
                    tags.tag_run(self.entries(entry), RUN_ID, HASH_ONE)
                self.assertIn("catalog_proof.numbers", str(caught.exception))
        entry = table_entry(["catalog_proof", "numbers"], None, METADATA)
        with self.assertRaises(NessieError):
            tags.tag_run(self.entries(entry), RUN_ID, HASH_ONE)

    def test_the_explicit_no_snapshot_value_is_recorded_as_none_and_a_table_with_a_snapshot_is_recorded_with_it(self) -> None:
        empty = table_entry(["catalog_proof", "empty"], -1, "file:/w/e/metadata/1.metadata.json")
        full = table_entry(["catalog_proof", "numbers"], 111, METADATA)
        found = tags.tag_run(self.entries(empty, full), RUN_ID, HASH_ONE).tables
        self.assertEqual([None, 111], [item.snapshot_id for item in found])

    def test_an_entry_with_no_name_or_a_name_that_is_not_a_list_of_text_is_an_error(self) -> None:
        names: list[Any] = [None, {}, {"elements": []}, {"elements": "x"}, {"elements": [1]}]
        for name in names:
            with self.subTest(name=name):
                entry = table_entry(["catalog_proof", "numbers"], 111, METADATA)
                entry["name"] = name
                with self.assertRaises(NessieError):
                    tags.tag_run(self.entries(entry), RUN_ID, HASH_ONE)

    def test_entries_that_are_not_tables_are_still_left_out(self) -> None:
        view = {"type": "ICEBERG_VIEW", "name": {"elements": ["catalog_proof", "v"]}, "content": {"type": "ICEBERG_VIEW"}}
        found = tags.tag_run(self.entries(view, table_entry(["catalog_proof", "numbers"], 111, METADATA)), RUN_ID, HASH_ONE).tables
        self.assertEqual(["catalog_proof.numbers"], [item.table for item in found])


class RecordFirstTest(unittest.TestCase):
    """A record of another hash in the run folder refuses before any write to Nessie."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.folder = Path(self.directory.name) / "run"

    def restore_record(self, value: str) -> None:
        self.folder.mkdir()
        record = tags.version_record(tags.tag_run(StandIn(), RUN_ID, value))
        (self.folder / "data_version.json").write_text(json.dumps(record, indent=2) + "\n")

    def arguments(self, value: str) -> list[str]:
        return ["tag", "--run-id", RUN_ID, "--hash", value, "--run-folder", str(self.folder)]

    def test_a_restored_record_at_one_hash_and_no_tag_refuses_a_request_for_another_hash_and_creates_no_tag(self) -> None:
        self.restore_record(HASH_ONE)
        nessie = StandIn()
        code, out, err = run_command(self.arguments(HASH_TWO), nessie)
        self.assertEqual((1, "", results.line("record_other_run")), (code, out, err))
        self.assertEqual([], nessie.writes())
        self.assertNotIn(f"run-{RUN_ID}", nessie.references)
        self.assertEqual(HASH_ONE, json.loads((self.folder / "data_version.json").read_text())["hash"])

    def test_the_refusal_comes_before_any_call_to_nessie(self) -> None:
        self.restore_record(HASH_ONE)
        nessie = StandIn()
        run_command(self.arguments(HASH_TWO), nessie)
        self.assertEqual([], nessie.calls)

    def test_a_record_that_cannot_be_read_or_is_not_a_record_of_this_run_refuses_before_any_write(self) -> None:
        by_one_field = [
            json.dumps({"hash": HASH_ONE, "tag": f"run-{RUN_ID}", "run_id": "other"}),
            json.dumps({"hash": HASH_ONE, "tag": "run-other", "run_id": RUN_ID}),
            json.dumps({"hash": HASH_TWO, "tag": f"run-{RUN_ID}", "run_id": RUN_ID}),
        ]
        for text in (
            "not json",
            "[]",
            "{}",
            json.dumps({"hash": HASH_ONE}),
            json.dumps({"hash": HASH_ONE, "tag": "run-other", "run_id": "other"}),
            *by_one_field,
        ):
            with self.subTest(text=text[:30]):
                self.folder.mkdir(exist_ok=True)
                (self.folder / "data_version.json").write_text(text)
                nessie = StandIn()
                # A text that is no JSON object is a tag conflict; an object that is not this run's record is another run's record.
                row = "record_other_run" if isinstance(json_object(text), dict) else "tag_conflict"
                self.assertEqual((1, "", results.line(row)), run_command(self.arguments(HASH_ONE), nessie))
                self.assertEqual([], nessie.writes())
                self.assertNotIn(f"run-{RUN_ID}", nessie.references)

    def test_a_restored_record_at_the_same_hash_and_no_tag_makes_the_tag_and_leaves_the_record(self) -> None:
        self.restore_record(HASH_ONE)
        before = (self.folder / "data_version.json").read_bytes()
        nessie = StandIn()
        code, out, _ = run_command(self.arguments(HASH_ONE), nessie)
        self.assertEqual(0, code)
        self.assertIn("tagged", out)
        self.assertEqual(("TAG", HASH_ONE), nessie.references[f"run-{RUN_ID}"])
        self.assertEqual(before, (self.folder / "data_version.json").read_bytes())

    def test_the_library_call_judges_the_record_first_too(self) -> None:
        self.restore_record(HASH_ONE)
        nessie = StandIn()
        with self.assertRaises(tags.TagConflict):
            tags.tag_and_record(nessie, RUN_ID, HASH_TWO, self.folder)
        self.assertEqual([], nessie.calls)


class TagLastTest(unittest.TestCase):
    """Every check runs before the tag is created, and the tag is the last step before the record is published."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.folder = Path(self.directory.name) / "run"
        self.record_path = self.folder / "data_version.json"

    def run_it(self, nessie: StandIn, value: str = HASH_ONE) -> tuple[int, str, str]:
        return run_command(["tag", "--run-id", RUN_ID, "--hash", value, "--run-folder", str(self.folder)], nessie)

    def full_record(self, **changes: Any) -> str:
        record = tags.version_record(tags.tag_run(StandIn(), RUN_ID, HASH_ONE))
        return json.dumps({**record, **changes}, indent=2) + "\n"

    def refuse_with_no_tag(self, nessie: StandIn, *, calls_allowed: bool) -> None:
        # The refusal is exactly the tag-conflict row: the status written here, nothing on standard output and the row's line alone on standard error.
        self.assertEqual((1, "", results.line("tag_conflict")), self.run_it(nessie))
        self.assertEqual([], nessie.writes())
        self.assertNotIn(f"run-{RUN_ID}", nessie.references)
        if not calls_allowed:
            self.assertEqual([], nessie.calls)

    def test_a_dangling_link_in_the_place_of_the_record_is_refused_before_any_call_and_no_tag_is_made(self) -> None:
        self.folder.mkdir()
        os.symlink(Path(self.directory.name) / "nowhere.json", self.record_path)
        self.refuse_with_no_tag(StandIn(), calls_allowed=False)

    def test_a_link_to_a_good_record_a_directory_or_a_pipe_in_the_place_of_the_record_is_refused_too(self) -> None:
        self.folder.mkdir()
        good = Path(self.directory.name) / "good.json"
        good.write_text(self.full_record())
        os.symlink(good, self.record_path)
        self.refuse_with_no_tag(StandIn(), calls_allowed=False)
        self.record_path.unlink()
        self.record_path.mkdir()
        self.refuse_with_no_tag(StandIn(), calls_allowed=False)
        self.record_path.rmdir()
        os.mkfifo(self.record_path)
        self.refuse_with_no_tag(StandIn(), calls_allowed=False)

    def test_a_record_with_the_right_run_tag_and_hash_but_an_empty_table_list_is_refused_and_no_tag_is_made(self) -> None:
        self.folder.mkdir()
        self.record_path.write_text(self.full_record(tables=[]))
        nessie = StandIn()
        self.refuse_with_no_tag(nessie, calls_allowed=True)
        self.assertEqual(json.loads(self.full_record(tables=[]))["tables"], json.loads(self.record_path.read_text())["tables"])

    def test_a_record_that_differs_in_any_other_field_is_refused_and_no_tag_is_made(self) -> None:
        changed = {
            "tables": [{"table": TABLE, "snapshot_id": 999, "metadata_location": METADATA}],
            "trunk": "other",
            "extra": 1,
        }
        for field, value in changed.items():
            with self.subTest(field=field):
                self.folder.mkdir(exist_ok=True)
                self.record_path.write_text(self.full_record(**{field: value}))
                self.refuse_with_no_tag(StandIn(), calls_allowed=True)

    def test_a_fresh_run_whose_table_content_is_missing_in_nessie_makes_no_tag_and_writes_no_record(self) -> None:
        nessie = StandIn()
        nessie.entries_at[HASH_ONE] = [NAMESPACE_ENTRY, {"type": "ICEBERG_TABLE", "name": {"elements": ["catalog_proof", "numbers"]}}]
        code, out, err = self.run_it(nessie)
        self.assertEqual((1, "", results.line("entry_refused")), (code, out, err))
        self.assertEqual([], nessie.writes())
        self.assertNotIn(f"run-{RUN_ID}", nessie.references)
        self.assertFalse(self.folder.exists())

    def test_the_inventory_is_read_at_the_exact_merged_hash_and_not_at_a_name(self) -> None:
        nessie = StandIn()
        self.run_it(nessie)
        entries = [target for _, target in nessie.calls if target.split("?")[0].endswith("/entries")]
        self.assertTrue(entries)
        self.assertTrue(unquote(urlsplit(entries[0]).path).endswith(f"/trees/main@{HASH_ONE}/entries"))

    def test_every_validating_read_comes_before_the_tag_is_created_and_the_record_is_published_after_it(self) -> None:
        nessie = StandIn()
        seen: dict[str, list[tuple[str, str]]] = {}
        real_link = os.link

        def watching(source: Any, target: Any) -> None:
            seen["at_publish"] = list(nessie.calls)
            real_link(source, target)

        with mock.patch("scripts.stack.tags.os.link", watching):
            self.assertEqual(0, self.run_it(nessie)[0])
        create = next(index for index, call in enumerate(nessie.calls) if call[0] == "POST")
        before = [target for _, target in nessie.calls[:create]]
        after = [target for _, target in nessie.calls[create + 1 :]]
        for needed in ("/config", "/history", "/entries"):
            self.assertTrue(any(needed in target for target in before), needed)
            self.assertFalse(any(needed in target for target in after), needed)
        self.assertIn("POST", [method for method, _ in seen["at_publish"]])

    def test_each_step_left_out_in_turn_is_seen(self) -> None:
        for step, patch in (("inventory", "table_snapshots"), ("trunk proof", "require_on_trunk"), ("default branch", "default_branch")):
            with self.subTest(step=step):
                nessie = StandIn()
                with mock.patch.object(tags, patch, side_effect=NessieError(f"{step} failed")):
                    code, out, err = self.run_it(nessie)
                self.assertEqual([], nessie.writes())
                self.assertEqual((1, "", results.line("nessie_error")), (code, out, err))

    def test_an_identical_existing_record_with_its_tag_in_place_makes_no_write_to_nessie_and_no_new_record(self) -> None:
        nessie = StandIn()
        self.assertEqual(0, self.run_it(nessie)[0])
        before, writes = self.record_path.read_bytes(), len(nessie.writes())
        code, out, _ = self.run_it(nessie)
        self.assertEqual(0, code)
        self.assertIn("unchanged", out)
        self.assertEqual(writes, len(nessie.writes()))
        self.assertEqual(before, self.record_path.read_bytes())

    def test_a_record_that_cannot_be_published_after_the_tag_was_made_ends_with_the_not_published_row_and_leaves_the_tag(self) -> None:
        nessie = StandIn()
        with mock.patch("scripts.stack.tags.os.link", side_effect=OSError("disk full")):
            code, out, err = self.run_it(nessie)
        self.assertEqual((1, "", results.line("record_not_published")), (code, out, err))
        self.assertEqual(("TAG", HASH_ONE), nessie.references[f"run-{RUN_ID}"])
        self.assertEqual([], [name for name in os.listdir(self.folder) if name != "."])

    def test_a_record_that_a_racing_writer_published_with_another_content_ends_with_the_not_published_row_after_the_tag_was_made(self) -> None:
        nessie = StandIn()
        other = tags.tag_run(StandIn(), RUN_ID, HASH_TWO)
        real_link = os.link
        raced = {"done": False}

        def racing(source: Any, target: Any) -> None:
            if not raced["done"]:
                raced["done"] = True
                tags.write_version_record(self.folder, other)
            real_link(source, target)

        with mock.patch("scripts.stack.tags.os.link", racing):
            code, out, err = self.run_it(nessie)
        self.assertEqual((1, "", results.line("record_not_published")), (code, out, err))
        self.assertEqual(("TAG", HASH_ONE), nessie.references[f"run-{RUN_ID}"])


class StageFirstTest(unittest.TestCase):
    """The record's staging file is made and synced before the tag is created, so the folder's failures come first and only the publish follows it."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.folder = self.root / "run"

    def run_it(self, nessie: StandIn, folder: Path | None = None) -> tuple[int, str, str]:
        return run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", str(folder or self.folder)], nessie)

    def test_a_run_folder_that_is_a_dangling_link_exits_1_with_no_tag_made(self) -> None:
        link = self.root / "link"
        os.symlink(self.root / "nowhere", link)
        nessie = StandIn()
        code, out, err = self.run_it(nessie, link)
        self.assertEqual((1, "", results.line("tag_conflict")), (code, out, err))
        self.assertEqual([], nessie.writes())
        self.assertNotIn(f"run-{RUN_ID}", nessie.references)

    def test_a_run_folder_that_is_a_file_or_has_a_file_in_its_path_exits_1_with_no_tag_made(self) -> None:
        (self.root / "afile").write_text("x")
        for folder in (self.root / "afile", self.root / "afile" / "deeper"):
            with self.subTest(folder=folder.name):
                nessie = StandIn()
                code, out, err = self.run_it(nessie, folder)
                self.assertEqual((1, "", results.line("tag_conflict")), (code, out, err))
                self.assertEqual([], nessie.writes())

    def test_a_read_only_run_folder_exits_1_with_no_tag_made(self) -> None:
        if os.geteuid() == 0:
            self.skipTest("a user with every right can write to a read-only folder")
        self.folder.mkdir()
        self.folder.chmod(0o500)
        self.addCleanup(self.folder.chmod, 0o700)
        nessie = StandIn()
        code, out, err = self.run_it(nessie)
        self.assertEqual((1, "", results.line("tag_conflict")), (code, out, err))
        self.assertEqual([], nessie.writes())
        self.assertNotIn(f"run-{RUN_ID}", nessie.references)

    def test_the_staging_file_exists_when_the_tag_is_created_and_the_tag_is_created_only_after_it(self) -> None:
        nessie = StandIn()
        seen: list[list[str]] = []
        real_send = nessie.send

        def watching(method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
            if method == "POST":
                seen.append(sorted(name for name in os.listdir(self.folder)))
            return real_send(method, target, payload)

        with mock.patch.object(nessie, "send", watching):
            self.assertEqual(0, self.run_it(nessie)[0])
        self.assertEqual(1, len(seen))
        self.assertEqual(1, len(seen[0]))
        self.assertTrue(seen[0][0].startswith(".writing_"))
        self.assertEqual(["data_version.json"], sorted(os.listdir(self.folder)))

    def test_nothing_is_read_from_nessie_after_the_tag_is_created_and_only_the_publish_is_left(self) -> None:
        nessie = StandIn()
        at_publish: list[int] = []
        real_link = os.link

        def watching(source: Any, target: Any) -> None:
            at_publish.append(len(nessie.calls))
            real_link(source, target)

        with mock.patch("scripts.stack.tags.os.link", watching):
            self.assertEqual(0, self.run_it(nessie)[0])
        create = next(index for index, call in enumerate(nessie.calls) if call[0] == "POST")
        self.assertEqual(create + 1, len(nessie.calls))
        self.assertEqual([create + 1], at_publish)

    def test_a_failure_while_the_staging_file_is_written_leaves_no_file_and_no_tag(self) -> None:
        nessie = StandIn()
        with mock.patch("scripts.stack.tags.os.fsync", side_effect=OSError("disk error")):
            code, out, err = self.run_it(nessie)
        self.assertEqual((1, "", results.line("tag_conflict")), (code, out, err))
        self.assertEqual([], nessie.writes())
        self.assertEqual([], sorted(os.listdir(self.folder)))

    def test_a_staging_file_is_removed_after_every_failure(self) -> None:
        refused = StandIn()
        real_send = refused.send

        def refusing(method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
            if method == "POST":
                return 500, b'{"errorCode": "UNKNOWN", "message": "refused"}'
            return real_send(method, target, payload)

        with mock.patch.object(refused, "send", refusing):
            self.assertEqual(1, self.run_it(refused)[0])
        self.assertEqual([], sorted(os.listdir(self.folder)))
        with mock.patch("scripts.stack.tags.os.link", side_effect=OSError("disk full")):
            self.assertEqual(1, self.run_it(StandIn())[0])
        self.assertEqual([], sorted(os.listdir(self.folder)))


class CleanupAfterTagTest(unittest.TestCase):
    def test_a_staging_file_that_cannot_be_removed_after_the_publish_does_not_fail_a_run_whose_tag_and_record_are_in_place(self) -> None:
        real_unlink = Path.unlink

        def failing(self: Path, missing_ok: bool = False) -> None:
            if self.name.startswith(".writing_"):
                raise PermissionError("cannot remove")
            real_unlink(self, missing_ok=missing_ok)

        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory) / "run"
            nessie = StandIn()
            with mock.patch.object(Path, "unlink", failing):
                code, out, _ = run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", str(folder)], nessie)
            self.assertEqual(0, code)
            self.assertIn("tagged", out)
            self.assertEqual(HASH_ONE, json.loads((folder / "data_version.json").read_text())["hash"])


class AfterTagTest(unittest.TestCase):
    """Any failure after the tag may have been made ends with the one row ``record_not_published`` and nothing else on the screen (the advice about the tag is
    in the exception's own text, which the screen never shows), and the tag is kept, a deadline included."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.folder = Path(self.directory.name) / "run"

    def run_it(self, nessie: StandIn) -> tuple[int, str, str]:
        return run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", str(self.folder)], nessie)

    def test_a_deadline_that_ends_the_publish_ends_with_the_not_published_row_and_the_tag_is_kept(self) -> None:
        nessie = StandIn()
        with mock.patch("scripts.stack.tags.os.link", side_effect=tags.DeadlineExceeded("the run passed its deadline")):
            code, out, err = self.run_it(nessie)
        self.assertEqual((1, "", results.line("record_not_published")), (code, out, err))
        self.assertEqual(("TAG", HASH_ONE), nessie.references[f"run-{RUN_ID}"])

    def test_a_deadline_during_the_create_call_ends_with_the_same_row_and_the_tag_is_kept(self) -> None:
        nessie = StandIn()
        real_send = nessie.send

        def late(method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
            answer = real_send(method, target, payload)
            if method == "POST":
                raise tags.DeadlineExceeded("the run passed its deadline")
            return answer

        with mock.patch.object(nessie, "send", late):
            code, out, err = self.run_it(nessie)
        self.assertEqual((1, "", results.line("record_not_published")), (code, out, err))
        self.assertEqual(("TAG", HASH_ONE), nessie.references[f"run-{RUN_ID}"])

    def test_every_kind_of_failure_after_the_create_call_ends_with_the_same_row(self) -> None:
        for error in (OSError("disk full"), tags.TagConflict("a record"), NessieError("a late read"), PermissionError("read-only")):
            with self.subTest(error=type(error).__name__):
                nessie = StandIn()
                folder = Path(self.directory.name) / f"run_{type(error).__name__}"
                with mock.patch("scripts.stack.tags.os.link", side_effect=error):
                    code, out, err = run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", str(folder)], nessie)
                self.assertEqual((1, "", results.line("record_not_published")), (code, out, err))

    def test_a_failure_before_the_create_call_does_not_claim_a_tag(self) -> None:
        nessie = StandIn()
        nessie.references[f"run-{RUN_ID}"] = ("TAG", HASH_TWO)
        code, out, err = self.run_it(nessie)
        self.assertEqual((1, "", results.line("tag_conflict")), (code, out, err))


class StrictRecordTest(unittest.TestCase):
    """Records are compared type for type: a Boolean is never an integer and an integer is never a float, in every field."""

    def test_the_strict_comparison_tells_a_boolean_an_integer_and_a_float_apart_at_any_depth(self) -> None:
        same = tags.same_record
        self.assertTrue(same({"a": [1, {"b": None, "c": "x"}]}, {"a": [1, {"b": None, "c": "x"}]}))
        for left, right in (
            (True, 1),
            (1, True),
            (1, 1.0),
            (0, False),
            (0.0, 0),
            (None, 0),
            ("1", 1),
            ([1], [True]),
            ({"a": 1}, {"a": 1.0}),
            ({"a": 1}, {"a": 1, "b": 1}),
            ([1, 2], [2, 1]),
            ([1], (1,)),
        ):
            with self.subTest(left=left, right=right):
                self.assertFalse(same(left, right))
                self.assertFalse(same(right, left))

    def folder_with(self, directory: str, record: dict[str, Any]) -> Path:
        folder = Path(directory) / "run"
        folder.mkdir()
        (folder / "data_version.json").write_text(json.dumps(record, indent=2) + "\n")
        return folder

    def nessie_with_snapshot_one(self) -> StandIn:
        nessie = StandIn()
        nessie.entries_at[HASH_ONE] = [NAMESPACE_ENTRY, table_entry(["catalog_proof", "numbers"], 1, METADATA)]
        return nessie

    def good_record(self) -> dict[str, Any]:
        return tags.version_record(tags.tag_run(self.nessie_with_snapshot_one(), RUN_ID, HASH_ONE))

    def test_a_restored_record_with_a_boolean_or_a_float_for_the_snapshot_id_is_refused_and_no_tag_is_made(self) -> None:
        for value in (True, 1.0):
            with self.subTest(value=value), tempfile.TemporaryDirectory() as directory:
                record = self.good_record()
                record["tables"][0]["snapshot_id"] = value
                nessie = self.nessie_with_snapshot_one()
                code, out, err = run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", str(self.folder_with(directory, record))], nessie)
                self.assertEqual((1, "", results.line("tag_conflict")), (code, out, err))
                self.assertEqual([], nessie.writes())

    def test_an_equal_record_of_the_same_types_is_unchanged(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            nessie = self.nessie_with_snapshot_one()
            code, out, _ = run_command(
                ["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", str(self.folder_with(directory, self.good_record()))], nessie
            )
            self.assertEqual(0, code)
            self.assertIn("tagged", out)

    def test_a_racing_writer_whose_record_is_equal_only_under_loose_comparison_is_refused_at_the_publish(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory) / "run"
            nessie = self.nessie_with_snapshot_one()
            record = self.good_record()
            loose = json.loads(json.dumps(record))
            loose["tables"][0]["snapshot_id"] = True
            real_link = os.link
            raced = {"done": False}

            def racing(source: Any, target: Any) -> None:
                if not raced["done"]:
                    raced["done"] = True
                    folder.mkdir(exist_ok=True)
                    (folder / "data_version.json").write_text(json.dumps(loose))
                real_link(source, target)

            with mock.patch("scripts.stack.tags.os.link", racing):
                code, out, err = run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", str(folder)], nessie)
            self.assertEqual((1, "", results.line("record_not_published")), (code, out, err))


class ForgedPages(StandIn):
    """A server that answers the list of references with pages that a client must not trust."""

    def __init__(self, pages: list[dict[str, Any]]) -> None:
        super().__init__()
        self.pages = pages

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        self.calls.append((method, target))
        number = len([call for call in self.calls if call[1].startswith("/api/v2/trees?")]) - 1
        return self.answer(200, self.pages[min(number, len(self.pages) - 1)])


class PagingTest(unittest.TestCase):
    def test_a_token_that_comes_back_is_an_error_and_not_a_loop(self) -> None:
        forged = ForgedPages(
            [
                {"references": [], "hasMore": True, "token": "t1"},
                {"references": [], "hasMore": True, "token": "t2"},
                {"references": [], "hasMore": True, "token": "t1"},
            ]
        )
        with self.assertRaises(NessieError) as caught:
            tags.list_tags(forged)
        self.assertIn("token", str(caught.exception))
        self.assertLessEqual(len(forged.calls), 4)

    def test_a_token_that_does_not_move_on_is_an_error(self) -> None:
        forged = ForgedPages([{"references": [], "hasMore": True, "token": "t1"}, {"references": [], "hasMore": True, "token": "t1"}])
        with self.assertRaises(NessieError):
            tags.list_tags(forged)

    def test_more_pages_with_no_token_is_an_error_and_not_the_end_of_the_list(self) -> None:
        for page in ({"references": [], "hasMore": True}, {"references": [], "hasMore": True, "token": ""}, {"references": [], "hasMore": True, "token": 7}):
            with self.subTest(page=page), self.assertRaises(NessieError):
                tags.list_tags(ForgedPages([page]))

    def test_a_page_without_its_list_or_with_items_that_are_not_objects_is_an_error_and_not_an_empty_list(self) -> None:
        forged: list[Any] = [{}, {"hasMore": False}, {"references": "x"}, {"references": [1, 2]}, {"references": None}, []]
        for page in forged:
            with self.subTest(page=page), self.assertRaises(NessieError):
                tags.list_tags(ForgedPages([page]))

    def test_a_has_more_that_is_not_true_or_false_is_an_error_and_not_a_page_to_follow(self) -> None:
        last = {"references": [], "hasMore": False}
        forged: list[Any] = [{"references": []}, {"references": [], "hasMore": "yes", "token": "t1"}, {"references": [], "hasMore": 1, "token": "t1"}]
        for page in forged:
            with self.subTest(page=page), self.assertRaises(NessieError):
                tags.list_tags(ForgedPages([page, last]))

    def test_pages_are_asked_with_a_bounded_size_and_the_names_of_the_pinned_server(self) -> None:
        nessie = StandIn()
        tags.list_tags(nessie)
        tags.table_snapshots(nessie, "main")
        listings = [target for _, target in nessie.calls if urlsplit(target).path.endswith(("/trees", "/entries"))]
        self.assertEqual({"trees", "entries"}, {urlsplit(target).path.rpartition("/")[2] for target in listings})
        for target in listings:
            self.assertEqual([str(PAGE_SIZE)], parse_qs(urlsplit(target).query)["max-records"])

    def test_a_chain_of_pages_that_passes_the_page_limit_is_an_error(self) -> None:
        nessie = StandIn()
        nessie.references.update({f"run-{number}": ("TAG", HASH_ONE) for number in range(10)})
        with mock.patch("scripts.stack.nessie.MAX_PAGES", 3), self.assertRaises(NessieError) as caught:
            tags.list_tags(nessie)
        self.assertIn("pages", str(caught.exception))


@contextmanager
def serving(body: bytes, delay_seconds: float = 0.0, status: int = 200) -> Iterator[tuple[str, list[str]]]:
    seen: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            seen.append(self.path)
            time.sleep(delay_seconds)
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except OSError:
                return

        def do_POST(self) -> None:
            seen.append(f"POST {self.path}")
            self.send_response(500)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}/api/v2", seen
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


class TagClientTest(unittest.TestCase):
    def test_an_answer_over_the_byte_cap_is_an_error_and_not_an_empty_inventory(self) -> None:
        padding = "x" * (BODY_LIMIT_BYTES + 100)
        body = json.dumps({"references": [{"type": "TAG", "name": "run-a", "hash": HASH_ONE, "note": padding}], "hasMore": False}).encode()
        with serving(body) as (url, _), self.assertRaises(NessieError) as caught:
            tags.list_tags(tags.TagClient(url, 30))
        self.assertTrue(str(caught.exception).endswith("gave a reply that is not whole: over_cap"), str(caught.exception))

    def test_a_404_over_the_byte_cap_is_no_proof_that_the_tag_is_absent_and_no_tag_is_made(self) -> None:
        prepared = tags.TagResult(RUN_ID, f"run-{RUN_ID}", HASH_ONE, "main", False, ())
        body = json.dumps({"errorCode": "REFERENCE_NOT_FOUND", "message": "x" * (BODY_LIMIT_BYTES + 100)}).encode()
        with serving(body, status=404) as (url, seen):
            for step in (tags.find_tag, tags.create_tag):
                with self.subTest(step=step.__name__):
                    with self.assertRaises(NessieError) as caught:
                        step(tags.TagClient(url, 30), prepared)
                    self.assertIn("larger", str(caught.exception))
                    self.assertIsNone(caught.exception.status, "a refused body is no reply: its status is dropped with it")
            self.assertEqual([f"/api/v2/trees/run-{RUN_ID}"] * 2, seen, "no create was sent")

    def test_control_a_whole_404_is_the_absence_of_the_tag(self) -> None:
        prepared = tags.TagResult(RUN_ID, f"run-{RUN_ID}", HASH_ONE, "main", False, ())
        body = json.dumps({"errorCode": "REFERENCE_NOT_FOUND", "message": "no such reference"}).encode()
        with serving(body, status=404) as (url, _):
            self.assertIsNone(tags.find_tag(tags.TagClient(url, 30), prepared))

    def test_an_answer_just_inside_the_cap_is_read_whole(self) -> None:
        body = json.dumps({"references": [{"type": "TAG", "name": "run-a", "hash": HASH_ONE}], "hasMore": False}).encode()
        with serving(body) as (url, _):
            self.assertEqual({"run-a": HASH_ONE}, tags.list_tags(tags.TagClient(url, 30)))

    def test_a_deadline_that_has_passed_stops_a_call_before_it_is_sent(self) -> None:
        with serving(b"{}") as (url, seen):
            client = tags.TagClient(url, 0.5)
            with mock.patch("scripts.deadline.time.monotonic", return_value=time.monotonic() + 10), self.assertRaises(NessieError) as caught:
                client.reference("main")
        self.assertIn("deadline", str(caught.exception))
        self.assertEqual([], seen)

    def test_a_call_gets_only_the_time_that_is_left_of_the_deadline(self) -> None:
        with serving(b"{}", delay_seconds=3) as (url, _):
            started = time.monotonic()
            with self.assertRaises(NessieError):
                tags.TagClient(url, 0.5).reference("main")
            elapsed = time.monotonic() - started
        self.assertLess(elapsed, 2.5)


class FindTagTest(unittest.TestCase):
    """Round 12: only Nessie's own word that the reference is not there (status 404 with the error code ``REFERENCE_NOT_FOUND``) makes the tag absent; any
    other 404 is an error, never an absence on which a tag is made."""

    def prepared(self) -> tags.TagResult:
        return tags.TagResult(RUN_ID, tags.tag_name(RUN_ID), HASH_ONE, "main", False, ())

    def test_a_404_that_is_not_nessies_reference_not_found_is_an_error_and_not_an_absent_tag(self) -> None:
        for name, body in (
            ("a page that is not JSON", b"<html>synthetic</html>"),
            ("another error code", b'{"errorCode":"CONTENT_NOT_FOUND","message":"synthetic"}'),
            ("no error code", b'{"message":"synthetic"}'),
        ):
            with self.subTest(name), serving(body, status=404) as (url, _), self.assertRaises(NessieError):
                tags.find_tag(tags.TagClient(url, 30), self.prepared())

    def test_control_nessies_reference_not_found_is_an_absent_tag(self) -> None:
        body = b'{"errorCode":"REFERENCE_NOT_FOUND","message":"synthetic"}'
        with serving(body, status=404) as (url, _):
            self.assertIsNone(tags.find_tag(tags.TagClient(url, 30), self.prepared()))


class SharedDeadlineTest(unittest.TestCase):
    def test_the_calls_of_one_run_share_the_deadline_and_the_second_gets_only_what_the_first_left(self) -> None:
        with serving(b"{}", delay_seconds=0.7) as (url, seen):
            client = tags.TagClient(url, 1.0)
            started = time.monotonic()
            client.config()
            with self.assertRaises(NessieError):
                client.config()
            elapsed = time.monotonic() - started
        self.assertEqual(2, len(seen))
        self.assertLess(elapsed, 1.35)


class DeadlineCommandTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.folder = str(Path(self.directory.name) / "run")

    def test_a_deadline_that_is_not_finite_or_not_positive_exits_2_before_any_call(self) -> None:
        for value in ("inf", "-inf", "nan", "0", "-5", "1e999", "1e20", "86400.5", "86401"):
            nessie = StandIn()
            with self.subTest(value=value):
                code, out, err = run_command(
                    ["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", self.folder, f"--deadline-seconds={value}"], nessie
                )
                self.assertEqual((2, ""), (code, out))
                self.assertEqual("the deadline must be a finite number of seconds above 0 and at most 86400\n", err)
                self.assertEqual([], nessie.calls)

    def test_a_deadline_of_exactly_one_day_is_accepted_and_the_timer_is_cleared_afterwards(self) -> None:
        nessie = StandIn()
        code, _, _ = run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", self.folder, "--deadline-seconds=86400"], nessie)
        self.assertEqual(0, code)
        self.assertEqual(0.0, signal.getitimer(signal.ITIMER_REAL)[0])

    def test_a_run_that_outlasts_its_deadline_exits_1_and_says_so_and_leaves_nothing(self) -> None:
        nessie = StandIn()
        real_send = nessie.send

        def slow(method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
            time.sleep(4)
            return real_send(method, target, payload)

        started = time.monotonic()
        with mock.patch.object(nessie, "send", slow):
            code, out, err = run_command(["tag", "--run-id", RUN_ID, "--hash", HASH_ONE, "--run-folder", self.folder, "--deadline-seconds", "0.5"], nessie)
        self.assertEqual((1, ""), (code, out))
        self.assertEqual("the run passed its deadline and was stopped\n", err)
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual([], nessie.writes())
        self.assertFalse(Path(self.folder).exists())


class RunFolderTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.folder = Path(self.directory.name) / "run"
        self.result = tags.tag_run(StandIn(), RUN_ID, HASH_ONE)

    def test_the_record_holds_the_tag_the_hash_and_each_tables_snapshot(self) -> None:
        self.assertTrue(tags.write_version_record(self.folder, self.result))
        record = json.loads((self.folder / "data_version.json").read_text())
        self.assertEqual(
            {
                "run_id": RUN_ID,
                "tag": f"run-{RUN_ID}",
                "hash": HASH_ONE,
                "trunk": "main",
                "tables": [{"table": TABLE, "snapshot_id": 111, "metadata_location": METADATA}],
            },
            record,
        )

    def test_a_second_write_of_the_same_record_changes_nothing(self) -> None:
        tags.write_version_record(self.folder, self.result)
        before = (self.folder / "data_version.json").stat().st_mtime_ns
        self.assertFalse(tags.write_version_record(self.folder, self.result))
        self.assertEqual(before, (self.folder / "data_version.json").stat().st_mtime_ns)

    def test_a_record_of_another_hash_in_the_folder_is_refused_and_kept(self) -> None:
        tags.write_version_record(self.folder, self.result)
        other = tags.tag_run(StandIn(), RUN_ID, HASH_TWO)
        with self.assertRaises(tags.TagConflict) as caught:
            tags.write_version_record(self.folder, other)
        self.assertIn(HASH_ONE, str(caught.exception))
        self.assertEqual(HASH_ONE, json.loads((self.folder / "data_version.json").read_text())["hash"])

    def test_two_writers_that_both_passed_their_checks_leave_the_record_of_the_first_and_refuse_the_second(self) -> None:
        other = tags.tag_run(StandIn(), RUN_ID, HASH_TWO)
        real_link = os.link
        raced = {"done": False}

        def second_writer_first(source: Any, target: Any) -> None:
            if not raced["done"]:
                raced["done"] = True
                tags.write_version_record(self.folder, other)
            real_link(source, target)

        with mock.patch("scripts.stack.tags.os.link", second_writer_first), self.assertRaises(tags.TagConflict):
            tags.write_version_record(self.folder, self.result)
        self.assertEqual(HASH_TWO, json.loads((self.folder / "data_version.json").read_text())["hash"])
        self.assertEqual(["data_version.json"], sorted(path.name for path in self.folder.iterdir()))

    def test_two_writers_of_the_same_record_both_succeed_and_the_second_changes_nothing(self) -> None:
        real_link = os.link
        results: list[bool] = []

        def second_writer_first(source: Any, target: Any) -> None:
            if not results:
                results.append(False)
                results[0] = tags.write_version_record(self.folder, self.result)
            real_link(source, target)

        with mock.patch("scripts.stack.tags.os.link", second_writer_first):
            results.append(tags.write_version_record(self.folder, self.result))
        self.assertEqual([True, False], [results[0], results[1]])
        self.assertEqual(["data_version.json"], sorted(path.name for path in self.folder.iterdir()))

    def test_no_partial_file_is_left_beside_the_record(self) -> None:
        tags.write_version_record(self.folder, self.result)
        self.assertEqual(["data_version.json"], sorted(path.name for path in self.folder.iterdir()))


def run_command(arguments: list[str], nessie: StandIn | None, environment: bool = True) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    patched = mock.patch.object(tags, "TagClient", lambda *_: nessie)
    variables = {"NESSIE_URI": "http://nessie.invalid:19120/api/v2"} if environment else {}
    with patched, mock.patch.dict("os.environ", variables, clear=True), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = tags.main(arguments)
    return code, out.getvalue(), err.getvalue()


class CommandTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.folder = str(Path(self.directory.name) / "run")

    def arguments(self, value: str = HASH_ONE) -> list[str]:
        return ["tag", "--run-id", RUN_ID, "--hash", value, "--run-folder", self.folder]

    def test_a_first_run_tags_and_records_and_a_second_run_says_unchanged(self) -> None:
        nessie = StandIn()
        first = run_command(self.arguments(), nessie)
        writes = len(nessie.writes())
        second = run_command(self.arguments(), nessie)
        self.assertEqual((0, 0), (first[0], second[0]))
        self.assertIn("tagged", first[1])
        self.assertIn(f"run-{RUN_ID}", first[1])
        self.assertIn("unchanged", second[1])
        self.assertNotIn("tagged:", second[1])
        self.assertEqual(writes, len(nessie.writes()))
        self.assertEqual(HASH_ONE, json.loads((Path(self.folder) / "data_version.json").read_text())["hash"])

    def test_the_same_run_on_another_hash_exits_1_with_the_other_run_row_and_changes_nothing(self) -> None:
        nessie = StandIn()
        run_command(self.arguments(), nessie)
        code, out, err = run_command(self.arguments(HASH_TWO), nessie)
        self.assertEqual((1, "", results.line("record_other_run")), (code, out, err))
        self.assertEqual(("TAG", HASH_ONE), nessie.references[f"run-{RUN_ID}"])
        self.assertEqual(HASH_ONE, json.loads((Path(self.folder) / "data_version.json").read_text())["hash"])

    def test_an_unset_address_or_a_bad_run_id_or_hash_exits_2_before_any_call(self) -> None:
        nessie = StandIn()
        unset = run_command(self.arguments(), nessie, environment=False)
        bad_run = run_command(["tag", "--run-id", "a b", "--hash", HASH_ONE, "--run-folder", self.folder], nessie)
        bad_hash = run_command(self.arguments("main"), nessie)
        self.assertEqual((2, "", results.line("nessie_uri_is_not_set_it")), unset)
        self.assertEqual((2, "", results.line("tags_usage_run_id")), bad_run)
        self.assertEqual((2, "", results.line("tags_usage_hash")), bad_hash)
        self.assertEqual([], nessie.calls)
        self.assertFalse(Path(self.folder).exists())


def json_object(text: str) -> object:
    """The JSON value of ``text``, or None when it is no JSON."""
    try:
        return json.loads(text)
    except ValueError:
        return None


if __name__ == "__main__":
    unittest.main()
