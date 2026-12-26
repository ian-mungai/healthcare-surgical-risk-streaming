"""The catalog calls of the record load over the Nessie client: the load branch from main's head, the head, and each raw table's snapshot on the branch.

A stand-in answers the Nessie API version 2 calls that the adapter makes. The calls themselves are proven against a real Nessie by the acceptance test.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, unquote, urlsplit

from scripts.ingestion import record_catalog, record_load
from scripts.ingestion.record_catalog import CatalogError, NessieCatalog
from scripts.ingestion.record_load import BranchExists, BranchMoved, LoadError, RefState, owned_leftover
from scripts.ingestion.record_state import RunState
from scripts.stack.nessie import NessieClient, NessieConflict, NessieError
from tests.fast.traceback_support import HEADER, raised_text

MAIN = "a" * 64


class Server:
    def __init__(self) -> None:
        self.refs: dict[str, str] = {"main": MAIN}
        self.contents: dict[str, dict[str, dict[str, Any]]] = {"main": {}}
        self.calls: list[str] = []
        self.fail: tuple[str, int] | None = None
        self.history: list[str] = []
        self.branch_history: dict[str, list[str]] = {}
        self.page = 100
        self.fault: Callable[[dict[str, Any]], None] | None = None
        self.bodies: list[dict[str, Any]] = []
        self.entry_fault: Callable[[dict[str, Any]], None] | None = None
        self.content_fault: Callable[[dict[str, Any]], None] | None = None
        self.created_hash: str | None = None
        self.kinds: dict[str, str] = {}
        self.reference_override: dict[str, Any] = {}
        self.created_reply: Any = None
        self.delete_queries: list[str] = []
        self.assign_queries: list[str] = []
        self.assigned_hash: str | None = None
        self.properties: dict[str, Any] = {}
        self.fail_body = b'{"errorCode":"REFERENCE_NOT_FOUND","message":"x"}'

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        parts = urlsplit(target)
        path = unquote(parts.path).removeprefix("/api/v2")
        self.calls.append(f"{method} {path}")
        if self.fail and self.fail[0] in (path, path.partition("@")[0] + "/history" if path.endswith("/history") else path):
            return self.fail[1], self.fail_body
        if method == "GET" and path == "/config":
            # Main at ``MAIN`` with no history is the empty history, as Nessie names it in its configuration.
            return 200, json.dumps({"defaultBranch": "main", "noAncestorHash": MAIN if not self.history else "0" * 64}).encode()
        if method == "POST" and path == "/trees":
            name = parse_qs(parts.query)["name"][0]
            body = json.loads(payload or b"{}")
            self.bodies.append(body)
            if name in self.refs:
                return 409, b'{"errorCode":"REFERENCE_ALREADY_EXISTS","message":"x"}'
            self.refs[name] = body["hash"]
            self.contents[name] = dict(self.contents["main"])
            if self.created_reply is not None:
                return 200, json.dumps(self.created_reply).encode()
            return 200, json.dumps({"reference": {"type": "BRANCH", "name": name, "hash": self.created_hash or self.refs[name]}}).encode()
        if method == "PUT":
            name, _, expected = path.removeprefix("/trees/").partition("@")
            body = json.loads(payload or b"{}")
            self.bodies.append(body)
            self.assign_queries.append(parts.query)
            if self.refs.get(name) != expected:
                return 409, b'{"errorCode":"REFERENCE_CONFLICT","message":"x"}'
            self.refs[name] = body["hash"]
            answered = {"type": "BRANCH", "name": name, "hash": self.assigned_hash or body["hash"]}
            return 200, json.dumps({"reference": answered}).encode()
        if method == "DELETE":
            name, _, expected = path.removeprefix("/trees/").partition("@")
            self.delete_queries.append(parts.query)
            asked_kind = parse_qs(parts.query).get("type", [None])[0]
            if name not in self.refs:
                return 404, b'{"errorCode":"REFERENCE_NOT_FOUND","message":"x"}'
            if asked_kind is not None and self.kinds.get(name, "BRANCH") != asked_kind:
                return 400, b'{"errorCode":"BAD_REQUEST","message":"Expected reference type does not match"}'
            if self.refs.get(name) != expected:
                return 409, b'{"errorCode":"REFERENCE_CONFLICT","message":"x"}'
            del self.refs[name]
            return 200, json.dumps({"reference": {"type": self.kinds.get(name, "BRANCH"), "name": name, "hash": expected}}).encode()
        if method == "GET" and path.endswith("/history"):
            name, _, head = path.removeprefix("/trees/").removesuffix("/history").partition("@")
            query = parse_qs(parts.query)
            start = int(query.get("page-token", ["0"])[0])
            asked = int(query["max-records"][0])
            if not 1 <= asked <= 100:
                return 400, b'{"message":"max-records out of range"}'
            size = min(asked, self.page)
            # The log of ``name@head`` starts at ``head``, as Nessie's does, and each commit's parent is the next one of the list.
            commits = (
                [(head if number == 0 else f"{1000 + number:064x}", message) for number, message in enumerate(self.history)]
                if name == "main"
                else [(commit, "a commit") for commit in self.branch_history[name]]
            )
            if name != "main" and (not commits or commits[0][0] != head):
                commits.insert(0, (head, "a commit"))
            parents = [commit for commit, _ in commits[1:]] + ["0" * 64][: len(commits)]
            chunk = list(zip(commits, parents, strict=True))[start : start + size]
            more = start + size < len(commits)
            document: dict[str, Any] = {
                "hasMore": more,
                "token": str(start + size) if more else None,
                "logEntries": [
                    {
                        "commitMeta": {"hash": commit, "message": message, **({"allProperties": self.properties[commit]} if commit in self.properties else {})},
                        "parentCommitHash": parent,
                    }
                    for (commit, message), parent in chunk
                ],
            }
            if self.fault is not None:
                self.fault(document)
            return 200, json.dumps(document).encode()
        if path.endswith("/entries"):
            name, _, at = path.removeprefix("/trees/").removesuffix("/entries").partition("@")
            document = {
                "hasMore": False,
                "entries": [
                    {"type": item["type"], "name": {"elements": key.split(".")}, "contentId": item.get("id", f"id-{key}")}
                    for key, item in self.contents[name].items()
                ],
                "effectiveReference": {"type": self.kinds.get(name, "BRANCH"), "name": name, "hash": at or self.refs[name]},
            }
            if self.entry_fault is not None:
                self.entry_fault(document)
            return 200, json.dumps(document).encode()
        if "/contents/" in path:
            named, _, key = path.removeprefix("/trees/").partition("/contents/")
            name, _, at = named.partition("@")
            effective = {"type": self.kinds.get(name, "BRANCH"), "name": name, "hash": at or self.refs[name]}
            document = {"content": {"id": f"id-{key}", **self.contents[name][key]}, "effectiveReference": effective}
            if self.content_fault is not None:
                self.content_fault(document)
            return 200, json.dumps(document).encode()
        name = path.removeprefix("/trees/")
        if name in self.reference_override:
            return 200, json.dumps(self.reference_override[name]).encode()
        if name not in self.refs:
            return 404, b'{"errorCode":"REFERENCE_NOT_FOUND","message":"x"}'
        return 200, json.dumps({"reference": {"type": self.kinds.get(name, "BRANCH"), "name": name, "hash": self.refs[name]}}).encode()


class Client(NessieClient):
    def __init__(self, server: Server) -> None:
        super().__init__("http://nessie.example:19120/api/v2")
        self.server = server

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        return self.server.send(method, target, payload)


def table(snapshot: int | None) -> dict[str, Any]:
    return {"type": "ICEBERG_TABLE", **({"snapshotId": snapshot} if snapshot is not None else {})}


class CatalogTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = Server()
        self.catalog = NessieCatalog(Client(self.server))

    def test_the_branch_is_created_at_exactly_the_hash_that_is_asked_for_and_that_hash_is_returned(self) -> None:
        older = "c" * 64
        self.assertEqual(older, self.catalog.create_branch("load_run1", older))
        self.assertEqual(older, self.server.refs["load_run1"])
        self.assertEqual({"type": "BRANCH", "name": "main", "hash": older}, self.server.bodies[0])
        self.assertEqual(older, self.catalog.head("load_run1"))

    def test_a_creation_that_answers_with_another_hash_than_the_one_asked_for_is_refused(self) -> None:
        self.server.created_hash = "d" * 64
        with self.assertRaises(LoadError):
            self.catalog.create_branch("load_run1", MAIN)

    def test_a_branch_of_that_name_that_exists_is_a_branch_exists_error_and_is_not_touched(self) -> None:
        self.catalog.create_branch("load_run1", MAIN)
        with self.assertRaises(BranchExists):
            self.catalog.create_branch("load_run1", MAIN)
        self.assertIn("load_run1", self.server.refs)

    def test_a_creation_whose_conflict_is_not_whole_keeps_the_attempt_and_is_no_branch_exists(self) -> None:
        # A refusal of status 409 counts as a taken name only when its body is a whole JSON object: any other 409 may follow a branch that was made, so
        # the outcome is unresolved, the recorded branch stays for the next attempt to prove and no caller reads it as a conflict.
        for case, body in (
            ("a field named twice", b'{"errorCode":"REFERENCE_ALREADY_EXISTS","errorCode":"REFERENCE_ALREADY_EXISTS","message":"x"}'),
            ("a body that is not JSON", b"<html>conflict</html>"),
            ("no body", b""),
            ("a body that is not an object", b'["REFERENCE_ALREADY_EXISTS"]'),
        ):
            with self.subTest(case), tempfile.TemporaryDirectory() as folder:
                server = Server()
                server.fail, server.fail_body = ("/trees", 409), body
                catalog = NessieCatalog(Client(server))
                state = RunState(Path(folder), "run1")
                with self.assertRaises(LoadError) as caught:
                    record_load.make_branch(catalog, state, "load_run1", None)
                self.assertNotIsInstance(caught.exception, BranchExists)
                self.assertEqual(("load_run1", MAIN), RunState(Path(folder), "run1").branch)
                with self.assertRaises(LoadError) as caught:
                    record_load.make_scratch(catalog, state, "run1", MAIN)
                self.assertNotIsInstance(caught.exception, BranchExists)
                self.assertEqual(1, len(RunState(Path(folder), "run1").scratch))
                creations: tuple[Callable[[NessieClient], object], ...] = (
                    lambda client: client.create_branch("load_run1"),
                    lambda client: client.create_tag("tag_run1", MAIN),
                )
                for create in creations:
                    with self.assertRaises(NessieError) as refused:
                        create(Client(server))
                    self.assertNotIsInstance(refused.exception, NessieConflict)
        # Control: a whole refusal of status 409 is a taken name, and the attempt forgets the branch that it did not make.
        with tempfile.TemporaryDirectory() as folder:
            server = Server()
            server.fail, server.fail_body = ("/trees", 409), b'{"errorCode":"REFERENCE_ALREADY_EXISTS","message":"x"}'
            state = RunState(Path(folder), "run1")
            with self.assertRaises(BranchExists):
                record_load.make_branch(NessieCatalog(Client(server)), state, "load_run1", None)
            self.assertIsNone(RunState(Path(folder), "run1").branch)

    def test_a_reference_is_found_with_its_kind_and_hash_and_one_that_does_not_exist_is_none(self) -> None:
        self.server.refs["tag_run1"], self.server.kinds["tag_run1"] = "c" * 64, "TAG"
        self.assertEqual(RefState("BRANCH", MAIN), self.catalog.reference("main"))
        self.assertEqual(RefState("TAG", "c" * 64), self.catalog.reference("tag_run1"))
        self.assertIsNone(self.catalog.reference("load_run1"))

    def test_a_reply_that_is_not_the_reference_that_was_asked_for_is_a_catalog_error_for_the_head_and_for_the_reference(self) -> None:
        good = {"type": "BRANCH", "name": "load_run1", "hash": "3" * 64}
        replies: dict[str, Any] = {
            "another name": {"reference": {**good, "name": "load_run2"}},
            "no name": {"reference": {"type": "BRANCH", "hash": "3" * 64}},
            "an empty hash": {"reference": {**good, "hash": ""}},
            "a short hash": {"reference": {**good, "hash": "3" * 63}},
            "an upper case hash": {"reference": {**good, "hash": "A" * 64}},
            "a hash that is a number": {"reference": {**good, "hash": 5}},
            "an unknown kind": {"reference": {**good, "type": "DETACHED"}},
            "no kind": {"reference": {"name": "load_run1", "hash": "3" * 64}},
            "no reference": {"other": good},
            "a reference that is a list": {"reference": [good]},
            "a list": [good],
            "a text": "load_run1",
            "a number": 7,
            "null": None,
            "an empty object": {},
        }
        for name, reply in replies.items():
            for operation in ("head", "reference"):
                with self.subTest(f"{name} {operation}"):
                    self.server.refs["load_run1"] = "3" * 64
                    self.server.reference_override["load_run1"] = reply
                    with self.assertRaises(CatalogError) as raised:
                        self.catalog.head("load_run1") if operation == "head" else self.catalog.reference("load_run1")
                    self.assertTrue(str(raised.exception).startswith("catalog_error: "), str(raised.exception))
                    self.assertNotIsInstance(raised.exception, AttributeError)

    def test_the_head_of_a_branch_is_a_branch_and_a_tag_is_a_catalog_error_but_the_reference_tells_a_tag_from_a_branch(self) -> None:
        self.server.refs["tag_run1"], self.server.kinds["tag_run1"] = "c" * 64, "TAG"
        with self.assertRaises(CatalogError):
            self.catalog.head("tag_run1")
        self.assertEqual(RefState("TAG", "c" * 64), self.catalog.reference("tag_run1"))

    def test_a_reply_with_an_empty_hash_stops_the_ownership_check_before_any_delete_is_sent(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            state = RunState(Path(folder), "run1")
            state.record_branch("load_run1", "3" * 64)
            self.server.refs["load_run1"] = "3" * 64
            self.server.branch_history["load_run1"] = ["3" * 64]
            self.server.reference_override["load_run1"] = {"reference": {"type": "BRANCH", "name": "load_run1", "hash": ""}}
            with self.assertRaises(CatalogError):
                owned_leftover(self.catalog, state, "load_run1")
        self.assertEqual([], self.server.delete_queries)
        self.assertEqual([], [call for call in self.server.calls if call.startswith("DELETE")])

    def test_a_reply_that_is_not_an_object_is_a_catalog_error_on_creation_too(self) -> None:
        replies: list[Any] = [[], "x", 7]
        for number, reply in enumerate(replies):
            with self.subTest(repr(reply)):
                self.server.created_reply = reply
                with self.assertRaises(CatalogError):
                    self.catalog.create_branch(f"load_run3_{number}", MAIN)

    def test_any_failure_but_a_missing_reference_is_an_error_not_a_no(self) -> None:
        self.server.fail = ("/trees/load_run1", 500)
        with self.assertRaises(CatalogError):
            self.catalog.reference("load_run1")

    def test_a_branch_is_deleted_only_at_the_head_that_was_read_and_another_head_is_a_branch_moved_error(self) -> None:
        self.catalog.create_branch("load_run1", MAIN)
        with self.assertRaises(BranchMoved):
            self.catalog.delete_branch("load_run1", "b" * 64)
        self.assertIn("load_run1", self.server.refs)
        self.catalog.delete_branch("load_run1", MAIN)
        self.assertNotIn("load_run1", self.server.refs)

    def test_a_branch_that_is_already_gone_is_not_an_error_to_delete_and_any_other_refusal_is(self) -> None:
        self.catalog.delete_branch("load_run1", MAIN)
        self.server.fail = ("/trees/load_run1@" + MAIN, 500)
        with self.assertRaises(CatalogError):
            self.catalog.delete_branch("load_run1", MAIN)

    def test_the_delete_names_the_kind_so_a_tag_of_the_name_at_the_same_hash_is_not_deleted(self) -> None:
        self.server.refs["load_run1"], self.server.kinds["load_run1"] = MAIN, "TAG"
        with self.assertRaises(LoadError) as raised:
            self.catalog.delete_branch("load_run1", MAIN)
        self.assertIn("not a branch", str(raised.exception))
        self.assertIn("load_run1", self.server.refs, "the tag is still there")
        self.assertEqual(["type=BRANCH"], self.server.delete_queries)

    def test_the_delete_of_a_branch_carries_the_type_parameter_of_the_typed_call(self) -> None:
        self.catalog.create_branch("load_run1", MAIN)
        self.catalog.delete_branch("load_run1", MAIN)
        self.assertEqual(["type=BRANCH"], self.server.delete_queries)
        self.assertNotIn("load_run1", self.server.refs)

    def test_the_client_sends_no_type_when_it_is_not_asked_to(self) -> None:
        self.catalog.create_branch("load_run1", MAIN)
        self.catalog.client.delete_reference("load_run1", MAIN)
        self.assertEqual([""], self.server.delete_queries)

    def test_the_snapshot_of_each_raw_table_is_read_and_other_entries_are_ignored(self) -> None:
        self.server.contents["main"] = {
            "raw_records": {"type": "NAMESPACE"},
            "raw_records.clinical_data": table(11),
            "raw_records.lab_data": table(22),
            "raw_records.no_snapshot": table(None),
            "bronze.cases": table(33),
        }
        self.assertEqual({"clinical_data": 11, "lab_data": 22}, self.catalog.snapshot_ids("main"))

    def test_a_table_whose_content_holds_the_snapshot_minus_one_has_no_snapshot_and_is_not_listed(self) -> None:
        """Iceberg and Nessie write -1 for a table that has no snapshot yet, so it is never a snapshot that a load wrote."""
        self.server.contents["main"] = {"raw_records.clinical_data": table(-1), "raw_records.lab_data": table(22), "raw_records.track_list": table(-7)}
        self.assertEqual({"lab_data": 22}, self.catalog.snapshot_ids("main"))

    def test_a_branch_without_tables_has_no_snapshots(self) -> None:
        self.assertEqual({}, self.catalog.snapshot_ids("main"))


class AssignTest(unittest.TestCase):
    """The load branch takes the checked head of an attempt's scratch branch, through Nessie's assignment with the load branch's expected hash."""

    BASE, HEAD = "1" * 64, "2" * 64
    SCRATCH = "scratch_run1_0123abcd"

    def setUp(self) -> None:
        self.server = Server()
        self.catalog = NessieCatalog(Client(self.server))
        self.server.refs["load_run1"] = self.BASE

    def test_control_the_branch_is_assigned_to_the_commit_of_the_source_while_it_is_at_the_expected_hash(self) -> None:
        self.catalog.assign_branch("load_run1", self.BASE, self.SCRATCH, self.HEAD)
        self.assertEqual(self.HEAD, self.server.refs["load_run1"])
        self.assertEqual([{"type": "BRANCH", "name": self.SCRATCH, "hash": self.HEAD}], self.server.bodies)
        self.assertEqual(["type=BRANCH"], self.server.assign_queries)
        self.assertEqual([f"PUT /trees/load_run1@{self.BASE}"], self.server.calls)

    def test_a_branch_that_is_no_longer_at_the_expected_hash_is_not_assigned(self) -> None:
        self.server.refs["load_run1"] = "3" * 64
        with self.assertRaises(BranchMoved):
            self.catalog.assign_branch("load_run1", self.BASE, self.SCRATCH, self.HEAD)
        self.assertEqual("3" * 64, self.server.refs["load_run1"])

    def test_another_failure_is_a_catalog_error_and_an_answer_at_another_hash_is_refused(self) -> None:
        self.server.fail = (f"/trees/load_run1@{self.BASE}", 500)
        with self.assertRaisesRegex(CatalogError, "catalog_error: assign_branch failed"):
            self.catalog.assign_branch("load_run1", self.BASE, self.SCRATCH, self.HEAD)
        self.server.fail = None
        self.server.assigned_hash = "4" * 64
        with self.assertRaisesRegex(CatalogError, "^catalog_error: assign_branch failed$"):
            self.catalog.assign_branch("load_run1", self.BASE, self.SCRATCH, self.HEAD)


class DescentTest(unittest.TestCase):
    """A branch descends from a hash when that hash is among the commits of the branch's history, read whole or until it is found."""

    def setUp(self) -> None:
        self.server = Server()
        self.catalog = NessieCatalog(Client(self.server))
        self.server.refs["load_run1"] = "3" * 64
        self.server.branch_history["load_run1"] = ["3" * 64, "2" * 64, "1" * 64]

    def test_a_hash_in_the_history_of_the_branch_is_an_ancestor_and_one_that_is_not_there_is_not(self) -> None:
        self.assertTrue(self.catalog.descends_from("load_run1", "1" * 64))
        self.assertTrue(self.catalog.descends_from("load_run1", "3" * 64))
        self.assertFalse(self.catalog.descends_from("load_run1", "9" * 64))

    def test_the_head_itself_needs_no_history_call(self) -> None:
        self.catalog.descends_from("load_run1", "3" * 64)
        self.assertEqual([], [call for call in self.server.calls if call.endswith("/history")])

    def test_pages_are_followed_to_the_ancestor(self) -> None:
        self.server.page = 1
        self.assertTrue(self.catalog.descends_from("load_run1", "1" * 64))
        self.assertEqual(3, len([call for call in self.server.calls if call.endswith("/history")]))

    def test_a_history_longer_than_the_scan_that_does_not_hold_the_hash_is_a_refusal_not_a_no(self) -> None:
        self.server.branch_history["load_run1"] = [f"{number:064x}" for number in range(2000, 1000, -1)]
        with mock.patch.object(record_catalog, "HISTORY_LIMIT", 200), self.assertRaises(LoadError) as raised:
            self.catalog.descends_from("load_run1", "1" * 64)
        self.assertIn("cannot establish", str(raised.exception))

    def test_a_page_that_is_not_well_formed_is_a_refusal_not_a_no(self) -> None:
        self.server.page = 1
        for name, fault in MALFORMED_PAGES.items():
            with self.subTest(name):
                self.server.fault = fault
                with self.assertRaises(LoadError):
                    self.catalog.descends_from("load_run1", "9" * 64)

    def test_a_ancestor_that_is_not_64_lower_case_hex_digits_is_refused_before_any_call(self) -> None:
        for value in ("", "ab", "A" * 64):
            with self.subTest(value), self.assertRaises(ValueError):
                self.catalog.descends_from("load_run1", value)
        self.assertEqual([], self.server.calls)


class WriterTest(unittest.TestCase):
    """Whether every commit from the head down to the hash that the branch was made at carries one application's ID, which Iceberg writes on each of its commits
    as the property ``app-id``."""

    def setUp(self) -> None:
        self.server = Server()
        self.catalog = NessieCatalog(Client(self.server))
        self.head, self.middle, self.base, self.older = "4" * 64, "3" * 64, "2" * 64, "1" * 64
        self.server.refs["load_run1"] = self.head
        self.server.branch_history["load_run1"] = [self.head, self.middle, self.base, self.older]
        self.server.properties = {commit: {"app-id": ["local-1"], "application-type": ["iceberg"]} for commit in (self.head, self.middle)}

    def only(self) -> bool:
        return self.catalog.written_only_by("load_run1", self.head, self.base, "local-1")

    def test_control_the_commits_above_the_base_are_the_writer_s_and_the_base_and_older_commits_need_no_writer(self) -> None:
        self.assertTrue(self.only())
        self.server.page = 1
        self.assertTrue(self.only(), "the pages are followed to the base")

    def test_a_head_that_is_the_base_has_no_commit_to_judge(self) -> None:
        self.server.branch_history["load_run1"] = [self.base, self.older]
        self.assertTrue(self.catalog.written_only_by("load_run1", self.base, self.base, "local-1"))

    def test_a_commit_of_another_writer_or_with_no_writer_or_with_two_is_not_the_writer_s(self) -> None:
        for commit in (self.head, self.middle):
            for label, properties in (
                ("another application", {"app-id": ["local-2"]}),
                ("no application", {"application-type": ["iceberg"]}),
                ("two applications", {"app-id": ["local-1", "local-2"]}),
                ("a text for the list", {"app-id": "local-1"}),
                ("not an object", ["app-id"]),
                ("no properties", None),
            ):
                with self.subTest(commit=commit[0], label=label):
                    self.setUp()
                    if properties is None:
                        del self.server.properties[commit]
                    else:
                        self.server.properties[commit] = properties
                    self.assertFalse(self.only())

    def test_a_history_that_does_not_start_at_the_head_is_refused_and_one_that_never_reaches_the_base_is_not_the_writer_s(self) -> None:
        self.server.properties["5" * 64] = {"app-id": ["local-1"]}

        def elsewhere(document: dict[str, Any]) -> None:
            document["logEntries"][0]["commitMeta"]["hash"] = "5" * 64

        self.server.fault = elsewhere
        with self.assertRaisesRegex(LoadError, "cannot establish"):
            self.only()
        self.server.fault = None
        self.server.branch_history["load_run1"] = [self.head, self.middle]
        self.assertFalse(self.only(), "the history ends before the base")

    def test_a_malformed_page_or_a_history_longer_than_the_scan_is_a_refusal_not_a_yes(self) -> None:
        self.server.page = 1
        for name, fault in MALFORMED_PAGES.items():
            with self.subTest(name):
                self.server.fault = fault
                with self.assertRaises(LoadError):
                    self.only()
        self.server.fault = None
        with mock.patch.object(record_catalog, "HISTORY_LIMIT", 1), self.assertRaisesRegex(LoadError, "cannot establish"):
            self.only()

    def test_a_hash_that_is_not_64_lower_case_hex_digits_is_refused_before_any_call(self) -> None:
        for head, base in (("ab", self.base), (self.head, "A" * 64)):
            with self.subTest(head=head[:2], base=base[:2]), self.assertRaises(ValueError):
                self.catalog.written_only_by("load_run1", head, base, "local-1")
        self.assertEqual([], self.server.calls)


MARKER = "marker_c41f9a_never_in_a_message"


def drop(field: str) -> Callable[[dict[str, Any]], None]:
    return lambda document: document.pop(field)


def put(field: str, value: Any) -> Callable[[dict[str, Any]], None]:
    return lambda document: document.__setitem__(field, value)


def entries_of(change: Callable[[dict[str, Any]], None]) -> Callable[[dict[str, Any]], None]:
    def apply(document: dict[str, Any]) -> None:
        for entry in document["logEntries"]:
            change(entry)

    return apply


def meta_of(change: Callable[[dict[str, Any]], None]) -> Callable[[dict[str, Any]], None]:
    return entries_of(lambda entry: change(entry["commitMeta"]))


DROP = object()


def more_and(fields: dict[str, Any]) -> Callable[[dict[str, Any]], None]:
    """A page that says there are more pages, with these fields changed or, for ``DROP``, removed."""

    def apply(document: dict[str, Any]) -> None:
        document["hasMore"] = True
        for name, value in fields.items():
            if value is DROP:
                document.pop(name, None)
            else:
                document[name] = value

    return apply


# Each is a page that must not be taken for the page that ends a history. It is applied to every page, so the first page is the wrong one.
MALFORMED_PAGES: dict[str, Callable[[dict[str, Any]], None]] = {
    "more pages and no token": more_and({"token": DROP}),
    "more pages and a null token": more_and({"token": None}),
    "more pages and an empty token": more_and({"token": ""}),
    "more pages and a token that is a number": more_and({"token": 7}),
    "more pages and a token that is a list": more_and({"token": [MARKER]}),
    "more pages and a token that this scan already used": more_and({"token": "0"}),
    "more pages and no entries": more_and({"logEntries": []}),
    "has-more that is not a boolean": put("hasMore", "yes"),
    "has-more that is missing": drop("hasMore"),
    "no list of entries": drop("logEntries"),
    "entries that are not a list": put("logEntries", {MARKER: MARKER}),
    "an entry that is not an object": lambda document: document["logEntries"].append(MARKER),
    "an entry without commit meta": entries_of(lambda entry: entry.pop("commitMeta")),
    "commit meta that is not an object": entries_of(lambda entry: entry.__setitem__("commitMeta", [MARKER])),
    "commit meta without a message": meta_of(lambda meta: meta.pop("message")),
    "a message that is not text": meta_of(lambda meta: meta.__setitem__("message", {MARKER: MARKER})),
    "commit meta without a hash": meta_of(lambda meta: meta.pop("hash")),
    "a hash that is not 64 hex digits": meta_of(lambda meta: meta.__setitem__("hash", MARKER)),
    "a hash that is a number": meta_of(lambda meta: meta.__setitem__("hash", 5)),
}


class IncompletePageTest(unittest.TestCase):
    """A page of the history that is not well formed never proves that a manifest is absent."""

    def setUp(self) -> None:
        self.server = Server()
        self.catalog = NessieCatalog(Client(self.server))
        self.server.page = 2
        self.server.history = ["one", "two", "three", "four", "five"]

    def test_each_malformed_page_is_refused_as_not_able_to_establish_absence_and_no_message_holds_the_answer(self) -> None:
        for name, fault in MALFORMED_PAGES.items():
            with self.subTest(name):
                self.server.fault = fault
                with self.assertRaises(LoadError) as raised:
                    self.catalog.has_recorded_manifest("a" * 64)
                self.assertIn("cannot establish absence", str(raised.exception))
                self.assertNotIn(MARKER, str(raised.exception))

    def test_a_repeated_token_on_a_later_page_is_refused_too(self) -> None:
        self.server.fault = lambda document: document.__setitem__("token", "2") if document["hasMore"] else None
        with self.assertRaises(LoadError) as raised:
            self.catalog.has_recorded_manifest("a" * 64)
        self.assertIn("cannot establish absence", str(raised.exception))

    def test_a_token_that_comes_back_ends_the_scan_at_the_second_request_and_not_at_the_cap(self) -> None:
        self.server.fault = more_and({"token": "0"})
        with self.assertRaises(LoadError):
            self.catalog.has_recorded_manifest("a" * 64)
        self.assertLessEqual(len([call for call in self.server.calls if call.endswith("/history")]), 2)

    def test_the_last_page_may_carry_no_token_when_it_says_there_is_no_more(self) -> None:
        self.assertFalse(self.catalog.has_recorded_manifest("a" * 64))

    def test_a_manifest_on_a_well_formed_page_is_found_even_though_a_later_page_would_be_malformed(self) -> None:
        self.server.history = [f"merge raw\n\nrecords-manifest: {'a' * 64}", "two", "three"]
        pages: list[int] = []

        def later_pages_lose_their_token(document: dict[str, Any]) -> None:
            pages.append(1)
            if len(pages) > 1:
                document.pop("token", None)

        self.server.fault = later_pages_lose_their_token
        self.assertTrue(self.catalog.has_recorded_manifest("a" * 64))
        self.assertEqual(1, len(pages), "the scan stopped at the page that held the line")

    def test_an_entry_without_the_fields_that_the_scan_reads_is_refused_even_before_the_line_it_would_have_found(self) -> None:
        self.server.history = [f"merge raw\n\nrecords-manifest: {'a' * 64}", "two"]
        self.server.fault = lambda document: document["logEntries"].insert(0, {"commitMeta": {"hash": "b" * 64}})
        with self.assertRaises(LoadError):
            self.catalog.has_recorded_manifest("a" * 64)


class AnswerShapeTest(unittest.TestCase):
    """The entries and the contents that the snapshots are read from are checked in the same way: a malformed answer is refused, never read as no table."""

    def setUp(self) -> None:
        self.server = Server()
        self.catalog = NessieCatalog(Client(self.server))
        self.server.contents["main"] = {"raw_records.clinical_data": table(11), "raw_records.lab_data": table(22)}

    def test_each_malformed_answer_of_the_entries_is_refused_and_no_message_holds_it(self) -> None:
        faults: dict[str, Callable[[dict[str, Any]], None]] = {
            "more entries": put("hasMore", True),
            "no entries": drop("entries"),
            "entries that are not a list": put("entries", {MARKER: MARKER}),
            "an entry that is not an object": lambda document: document["entries"].append(MARKER),
            "an entry without a name": lambda document: document["entries"][0].pop("name"),
            "a name that is not an object": lambda document: document["entries"][0].__setitem__("name", MARKER),
            "elements that are not a list": lambda document: document["entries"][0]["name"].__setitem__("elements", MARKER),
            "an element that is not text": lambda document: document["entries"][0]["name"]["elements"].append(5),
        }
        for name, fault in faults.items():
            with self.subTest(name):
                self.server.entry_fault = fault
                with self.assertRaises(LoadError) as raised:
                    self.catalog.snapshot_ids("main")
                self.assertNotIn(MARKER, str(raised.exception))

    def test_each_malformed_content_of_a_table_is_refused_and_a_table_without_a_snapshot_is_still_not_listed(self) -> None:
        faults: dict[str, Callable[[dict[str, Any]], None]] = {
            "no content": drop("content"),
            "a content that is not an object": put("content", [MARKER]),
            "a snapshot that is text": lambda document: document["content"].__setitem__("snapshotId", MARKER),
            "a snapshot that is a boolean": lambda document: document["content"].__setitem__("snapshotId", True),
            "a snapshot that is a fraction": lambda document: document["content"].__setitem__("snapshotId", 1.5),
            "a snapshot that is null": lambda document: document["content"].__setitem__("snapshotId", None),
        }
        for name, fault in faults.items():
            with self.subTest(name):
                self.server.content_fault = fault
                with self.assertRaises(LoadError) as raised:
                    self.catalog.snapshot_ids("main")
                self.assertNotIn(MARKER, str(raised.exception))
        self.server.content_fault = None
        self.server.contents["main"]["raw_records.no_snapshot"] = table(None)
        self.assertEqual({"clinical_data": 11, "lab_data": 22}, self.catalog.snapshot_ids("main"))


NOT_ABSENCE = (
    ("an empty 404", b""),
    ("a 404 of CONTENT_NOT_FOUND", b'{"errorCode":"CONTENT_NOT_FOUND","message":"x"}'),
    ("a 404 with no error code", b'{"message":"x"}'),
    ("a 404 of null", b"null"),
    ("a 404 in plain text that names REFERENCE_NOT_FOUND", b"REFERENCE_NOT_FOUND"),
    ("a 404 whose errorCode is named twice with two values", b'{"errorCode":"CONTENT_NOT_FOUND","message":"x","errorCode":"REFERENCE_NOT_FOUND"}'),
    ("a 404 that names REFERENCE_NOT_FOUND twice", b'{"errorCode":"REFERENCE_NOT_FOUND","errorCode":"REFERENCE_NOT_FOUND","message":"x"}'),
    ("a 404 of REFERENCE_NOT_FOUND with another field named twice", b'{"errorCode":"REFERENCE_NOT_FOUND","message":"x","message":"y"}'),
)


class ReferenceAbsenceTest(unittest.TestCase):
    """Only Nessie's own answer REFERENCE_NOT_FOUND proves that a reference is gone. Any other 404 (an empty body, another code, no code) is no proof: the
    read and the delete raise the fixed catalog error, and the caller keeps its entry."""

    def setUp(self) -> None:
        self.server = Server()
        self.server.refs["load_run1"] = "3" * 64
        self.catalog = NessieCatalog(Client(self.server))

    def test_nessie_s_reference_not_found_is_absence_for_the_read_and_the_delete(self) -> None:
        self.server.fail_body = b'{"errorCode":"REFERENCE_NOT_FOUND","message":"x"}'
        self.server.fail = ("/trees/load_run1", 404)
        self.assertIsNone(self.catalog.reference("load_run1"))
        self.server.fail = (f"/trees/load_run1@{'3' * 64}", 404)
        self.catalog.delete_branch("load_run1", "3" * 64)

    def test_any_other_404_is_a_catalog_error_for_the_read_and_the_delete(self) -> None:
        for name, body in NOT_ABSENCE:
            self.server.fail_body = body
            calls: tuple[tuple[str, Callable[[], object]], ...] = (
                ("/trees/load_run1", lambda: self.catalog.reference("load_run1")),
                (f"/trees/load_run1@{'3' * 64}", lambda: self.catalog.delete_branch("load_run1", "3" * 64)),
            )
            for path, call in calls:
                with self.subTest(name=name, path=path):
                    self.server.fail = (path, 404)
                    with self.assertRaises(CatalogError) as raised:
                        call()
                    self.assertTrue(str(raised.exception).startswith("catalog_error: "))
        self.assertEqual("3" * 64, self.server.refs["load_run1"])


class CatalogErrorTest(unittest.TestCase):
    """A failure of Nessie reaches the caller as a fixed code and the name of the operation, and never as a word of what Nessie answered."""

    MARKER = "marker_catalog_5d90b1_never_in_an_output"

    def setUp(self) -> None:
        self.server = Server()
        self.server.refs["load_run1"] = "3" * 64
        self.server.branch_history["load_run1"] = ["3" * 64, "2" * 64, "1" * 64]
        self.server.contents["main"] = {"raw_records.clinical_data": table(11)}
        self.server.fail_body = json.dumps({"errorCode": "SOMETHING", "message": self.MARKER}).encode()
        self.catalog = NessieCatalog(Client(self.server))

    def test_each_failing_call_of_the_load_s_path_is_a_catalog_error_with_the_chain_suppressed_and_no_word_of_the_answer(self) -> None:
        operations: dict[str, tuple[str, Callable[[], object], tuple[str, ...]]] = {
            "head": ("/trees/load_run1", lambda: self.catalog.head("load_run1"), ("head", "read_reference")),
            "reference": ("/trees/load_run1", lambda: self.catalog.reference("load_run1"), ("reference", "read_reference")),
            "create_branch": ("/trees", lambda: self.catalog.create_branch("load_run2", MAIN), ("create_branch",)),
            "delete_branch": (f"/trees/load_run1@{'3' * 64}", lambda: self.catalog.delete_branch("load_run1", "3" * 64), ("delete_branch",)),
            "history": ("/trees/main/history", lambda: self.catalog.has_recorded_manifest("a" * 64), ("has_recorded_manifest", "history")),
            "history of a branch": ("/trees/load_run1/history", lambda: self.catalog.descends_from("load_run1", "9" * 64), ("descends_from", "history")),
            "entries": (f"/trees/main@{MAIN}/entries", lambda: self.catalog.snapshot_ids("main"), ("snapshot_ids", "keys_at")),
            "contents": (f"/trees/main@{MAIN}/contents/raw_records.clinical_data", lambda: self.catalog.snapshot_ids("main"), ("snapshot_ids",)),
        }
        for name, (path, call, raising_functions) in operations.items():
            for status in (500, 403) if name == "delete_branch" else (500, 400, 403):
                with self.subTest(f"{name} {status}"):
                    self.server.fail = (path, status)
                    error, text = raised_text(call, CatalogError, *raising_functions)
                    self.assertTrue(str(error).startswith("catalog_error: "), str(error))
                    self.assertNotIn(self.MARKER, str(error))
                    self.assertIsNone(error.__cause__)
                    self.assertTrue(error.__suppress_context__)
                    self.assertNotIn(self.MARKER, text)

    def refused_head(self, branch: str, *values: str) -> None:
        """The head of the branch is refused by ``head`` itself: its fixed message, nothing chained or added to it, and none of the values in its traceback."""
        error, text = raised_text(lambda: self.catalog.head(branch), CatalogError, "head")
        self.assertEqual(("catalog_error: head failed",), error.args)
        self.assertEqual("catalog_error: head failed", str(error))
        self.assertIsNone(error.__cause__)
        self.assertIsNone(error.__context__)
        self.assertFalse(getattr(error, "__notes__", ()))
        innermost = error.__traceback__
        while innermost is not None and innermost.tb_next is not None:
            innermost = innermost.tb_next
        self.assertIsNotNone(innermost)
        self.assertEqual("NessieCatalog.head", innermost.tb_frame.f_code.co_qualname if innermost else None)
        self.assertEqual(1, text.count(HEADER), text)
        self.assertTrue(text.endswith(".CatalogError: catalog_error: head failed\n"), text)
        for value in (self.MARKER, *values):
            self.assertNotIn(value, text)

    def test_the_head_of_a_missing_reference_is_the_fixed_catalog_error_and_its_traceback_holds_no_name_or_answer(self) -> None:
        branch = f"load_{self.MARKER}"
        # A missing reference is Nessie's REFERENCE_NOT_FOUND: a 404 of any other code is no proof of absence (ReferenceAbsenceTest, EvidenceOfAbsenceTest).
        self.server.fail, self.server.fail_body = (f"/trees/{branch}", 404), json.dumps({"errorCode": "REFERENCE_NOT_FOUND", "message": self.MARKER}).encode()
        self.refused_head(branch)
        self.assertEqual([f"GET /trees/{branch}"], self.server.calls)

    def test_the_head_of_a_tag_is_the_fixed_catalog_error_and_its_traceback_holds_no_name_or_hash(self) -> None:
        name, tag_hash = f"tag_{self.MARKER}", "5d90b1c7" * 8
        self.server.refs[name], self.server.kinds[name] = tag_hash, "TAG"
        self.refused_head(name, tag_hash)
        self.assertEqual([f"GET /trees/{name}"], self.server.calls)

    def test_a_refusal_of_the_typed_delete_as_a_wrong_kind_says_so_in_a_fixed_text_and_holds_no_answer(self) -> None:
        self.server.fail = (f"/trees/load_run1@{'3' * 64}", 400)
        error, text = raised_text(lambda: self.catalog.delete_branch("load_run1", "3" * 64), LoadError, "delete_branch")
        self.assertNotIsInstance(error, CatalogError)
        self.assertIn("not a branch", str(error))
        self.assertNotIn(self.MARKER, text)

    def test_a_conflict_on_delete_and_on_create_keep_their_own_meaning_and_hold_no_answer_either(self) -> None:
        self.server.fail_body = json.dumps({"errorCode": "REFERENCE_CONFLICT", "message": self.MARKER}).encode()
        self.server.fail = (f"/trees/load_run1@{'3' * 64}", 409)
        _, moved_text = raised_text(lambda: self.catalog.delete_branch("load_run1", "3" * 64), BranchMoved, "delete_branch")
        self.assertNotIn(self.MARKER, moved_text)
        self.server.fail = ("/trees", 409)
        _, exists_text = raised_text(lambda: self.catalog.create_branch("load_run2", MAIN), BranchExists, "create_branch")
        self.assertNotIn(self.MARKER, exists_text)


class RecordedManifestTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = Server()
        self.catalog = NessieCatalog(Client(self.server))

    def line(self, digit: str) -> str:
        return f"merge raw\n\nrecords-manifest: {digit * 64}"

    def test_a_manifest_is_found_among_all_the_markers_not_only_the_newest(self) -> None:
        self.server.history = ["merge something else", self.line("b"), "later merge", self.line("a")]
        self.assertTrue(self.catalog.has_recorded_manifest("a" * 64))
        self.assertTrue(self.catalog.has_recorded_manifest("b" * 64))

    def test_a_manifest_that_no_marker_names_is_absent_when_the_whole_history_was_read(self) -> None:
        self.server.history = ["initial", self.line("b"), f"records-manifest:{'a' * 64}", f"x records-manifest: {'a' * 64}"]
        self.assertFalse(self.catalog.has_recorded_manifest("a" * 64))

    def test_pages_are_followed_until_the_manifest_is_found_or_the_history_ends(self) -> None:
        self.server.page = 2
        self.server.history = ["one", "two", "three", "four", self.line("c"), "six"]
        self.assertTrue(self.catalog.has_recorded_manifest("c" * 64))
        self.assertEqual(3, len([call for call in self.server.calls if call.endswith("/history")]))
        self.server.calls.clear()
        self.assertFalse(self.catalog.has_recorded_manifest("d" * 64))
        self.assertEqual(3, len([call for call in self.server.calls if call.endswith("/history")]), "the history ends after three pages of two")

    def test_reaching_the_cap_without_finding_the_manifest_is_a_refusal_not_an_absence(self) -> None:
        self.server.history = ["x"] * 600 + [self.line("d")]
        with mock.patch.object(record_catalog, "HISTORY_LIMIT", 500), self.assertRaises(LoadError) as raised:
            self.catalog.has_recorded_manifest("e" * 64)
        self.assertIn("cannot establish absence", str(raised.exception))
        self.assertEqual(5, len([call for call in self.server.calls if call.endswith("/history")]), "500 commits in pages of 100, and no more")

    def test_a_manifest_found_inside_the_cap_is_found_although_more_history_follows(self) -> None:
        self.server.history = ["x"] * 10 + [self.line("d")] + ["y"] * 600
        with mock.patch.object(record_catalog, "HISTORY_LIMIT", 500):
            self.assertTrue(self.catalog.has_recorded_manifest("d" * 64))

    def test_a_history_that_is_exactly_as_long_as_the_cap_and_ends_is_an_absence(self) -> None:
        self.server.history = ["x"] * 200
        with mock.patch.object(record_catalog, "HISTORY_LIMIT", 200):
            self.assertFalse(self.catalog.has_recorded_manifest("e" * 64))

    def test_a_failing_history_call_is_an_error_not_an_absence(self) -> None:
        self.server.fail = ("/trees/main/history", 500)
        with self.assertRaises(CatalogError):
            self.catalog.has_recorded_manifest("a" * 64)

    def test_a_digest_that_is_not_64_lower_case_hex_digits_is_refused_before_any_call(self) -> None:
        for digest in ("", "ab", "A" * 64):
            with self.subTest(digest), self.assertRaises(ValueError):
                self.catalog.has_recorded_manifest(digest)
        self.assertEqual([], self.server.calls)


class EvidenceOfAbsenceTest(unittest.TestCase):
    """Round 11 (High 8): absence rests only on a whole answer that says so. An empty listing of entries or a last history page that still names a token,
    and a 404 whose body is not Nessie's whole refusal naming the missing reference, prove no absence."""

    def setUp(self) -> None:
        self.server = Server()
        self.catalog = NessieCatalog(Client(self.server))

    def test_an_empty_listing_of_entries_that_names_a_page_token_is_no_empty_branch(self) -> None:
        self.server.entry_fault = lambda document: document.update({"token": "another-page"})
        with self.assertRaises(LoadError):
            self.catalog.table_keys("main")

    def test_a_404_that_is_not_nessies_whole_refusal_of_the_reference_is_no_absence(self) -> None:
        for name, body in (
            ("a body that is not whole JSON", b'{"errorCode":'),
            ("another error code", b'{"errorCode":"CONTENT_NOT_FOUND","message":"x"}'),
            ("no error code", b'{"message":"x"}'),
        ):
            with self.subTest(name):
                self.server.fail, self.server.fail_body = ("/trees/load_synthetic", 404), body
                with self.assertRaises(CatalogError):
                    self.catalog.reference("load_synthetic")

    def test_control_nessies_own_refusal_of_a_missing_reference_is_absence(self) -> None:
        self.assertIsNone(self.catalog.reference("load_synthetic"))

    def test_a_last_history_page_that_names_a_token_proves_no_absence(self) -> None:
        self.server.history = ["one"]
        self.server.fault = lambda document: document.update({"token": "another-page"})
        with self.assertRaises(LoadError) as raised:
            self.catalog.has_recorded_manifest("a" * 64)
        self.assertIn("cannot establish absence", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
