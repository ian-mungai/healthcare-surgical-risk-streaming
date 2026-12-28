"""Every shared client binds each reply to the name, type, ID and hash that it asked for, and reads every page of a paged listing.

The Nessie cases run the project's real client behind an in-memory Nessie (``tests.fast.memory_nessie``) whose replies a case may change; the registry and
Airbyte cases give the real client a stand-in for its one exchange. All values are synthetic.

Failure modes covered here:

- Nessie's reply to a read of a reference names a type that is neither a branch nor a tag, or the default branch that ``initialise`` commits to is a tag.
- A listing of entries is read from its first page only, so a branch with more entries than one page is refused, or a namespace on a later page is missed.
- A page of a listing of entries names another type, name or hash than the reference that was read, and its entries are taken.
- A listing whose next page repeats a token, that says more follow with no token, or that never ends is taken for a whole listing.
- A creation's reply names the asked type and name at another hash; an assignment's reply names another branch, a tag or another hash.
- A content reply names another reference than the pinned one, in the load checks and in the record load.
- The record load reads only the first page of its tables, or reads a page or a content of another reference.
- The tag step reads the tables of a bare name from pages that name another hash.
- The load checks follow a repeated token of the log until the page limit.
- The registry's reply to a registration, a new version or a read of the latest version names another group, artifact or version.
- The raw copy takes the reply for its source or destination when it names another ID than the one that was asked for.
- A log is read from a name and not from the head that was read, or its first commit is not that head, or a later commit, on the same page or the next,
  is not the parent that the one before it named; a log that says more pages follow names no token, repeats one or names one that no request can carry; an
  empty log is taken for a head that is a commit. So a load's checks are saved as passed and merged from another log, an unrelated log proves that a
  leftover branch is the run's own, and a job credits a write that is not the head of its branch.
- A merge reply names another target branch or another expected hash; a deletion reply names another name, type or hash; the host helper drops the
  merge reply's identity fields, so the client cannot check them.
- A content of the record load holds another content ID than the listing named; the Bronze adapter takes a content of another reference or hash.
- The registry takes a registration of another artifact type or a compatibility read of another rule type, and its refusal quotes the registry's text.
- The raw copy runs a connection of another workspace than the run's.
"""

from __future__ import annotations

import dataclasses
import functools
import json
import unittest
from collections.abc import Callable
from typing import Any
from unittest import mock

from replay.service.registry import RegistryClient, RegistryError
from scripts.ingestion.airbyte_api import AirbyteError
from scripts.ingestion.connection import CONNECTION_NAME
from scripts.ingestion.manifest import ManifestRef
from scripts.ingestion.raw_copy import HttpRawCopyApi
from scripts.ingestion.record_catalog import NessieCatalog
from scripts.ingestion.record_load import LoadError, owned_head
from scripts.ingestion.table_checks import LoadRecord, MergeCommit, TableChecksError, branch_line, manifest_line, merged_commit, source_line, table_snapshot
from scripts.stack import nessie as nessie_module
from scripts.stack.nessie import OTHER_CREATION, NessieClient, NessieError, OtherAnswer, Reference, log_entries, put_namespace
from scripts.stack.tags import TagResult, post_tag, reaches, table_snapshots
from spark.bronze_clinical_lab_run import NessieAdapter
from spark.jobs.patient_split import Lake
from spark.jobs.signal_profile import ProfileLake
from tests.fast.framing_wire import declared
from tests.fast.memory_nessie import EMPTY, MemoryNessie, Reply
from tests.fast.nessie_host import HostNessie, read_fields
from tests.fast.runner_import import import_runner, present
from tests.fast.test_exact_framing_clients import helper_run_command

OTHER_HASH = "e" * 64
Change = Callable[[str, str, dict[str, str], Reply], Reply]


def table(snapshot: int) -> Reply:
    return {"type": "ICEBERG_TABLE", "metadataLocation": f"s3://synthetic/metadata/{snapshot}.json", "snapshotId": snapshot, "specId": 0, "sortOrderId": 0}


class Changed(MemoryNessie):
    """The in-memory Nessie whose every reply ``change`` may replace: it gets the method, the path, the query and the true reply."""

    def __init__(self, page_size: int = 100, named: Callable[[str, int, Reply], Reply] | None = None) -> None:
        super().__init__(page_size, named)
        self.change: Change = lambda _method, _path, _query, reply: reply
        self.calls: list[tuple[str, str, dict[str, str]]] = []

    def request(self, method: str, path: str, body: Reply | None = None, query: dict[str, str] | None = None) -> Any:
        self.calls.append((method, path, dict(query or {})))
        return self.change(method, path, dict(query or {}), super().request(method, path, body, query))


def seeded(page_size: int = 100, keys: tuple[str, ...] = ("raw_records.cases", "raw_records.labs", "raw_records.vitals")) -> Changed:
    """A Nessie whose ``main`` holds the namespace ``raw_records`` and one table for each of ``keys``, made by one commit through the real client."""
    found = Changed(page_size)
    operations = [put_namespace("raw_records")] + [
        {"type": "PUT", "key": {"elements": key.split(".")}, "content": table(number + 5)} for number, key in enumerate(keys)
    ]
    found.commit("main", EMPTY, "seed", operations)
    return found


def on_reference(method: str, part: str, replace: Callable[[Reply], Reply]) -> Change:
    """A change of the reference that a reply of ``method`` to a path that ends in ``part`` names under ``reference``."""

    def change(asked: str, path: str, _query: dict[str, str], reply: Reply) -> Reply:
        return {**reply, "reference": replace(reply["reference"])} if asked == method and path.endswith(part) else reply

    return change


def on_effective(part: str, replace: Callable[[Reply], Reply], page: str | None = None) -> Change:
    """A change of the effective reference of a reply to a path that holds ``part``, on the page of the token ``page`` ("" for the first) or on every one."""

    def change(_method: str, path: str, query: dict[str, str], reply: Reply) -> Reply:
        if part in path and (page is None or query.get("page-token", "") == page) and "effectiveReference" in reply:
            return {**reply, "effectiveReference": replace(reply["effectiveReference"])}
        return reply

    return change


REPLACEMENTS: tuple[tuple[str, Callable[[Reply], Reply]], ...] = (
    ("a tag", lambda reference: {**reference, "type": "TAG"}),
    ("another name", lambda reference: {**reference, "name": "synthetic_other"}),
    ("another hash", lambda reference: {**reference, "hash": OTHER_HASH}),
)


class ReferenceReads(unittest.TestCase):
    def test_a_reference_of_a_type_that_is_neither_a_branch_nor_a_tag_is_refused(self) -> None:
        nessie = seeded()
        self.assertEqual("BRANCH", nessie.reference("main").kind)
        nessie.change = on_reference("GET", "/trees/main", lambda reference: {**reference, "type": "DETACHED"})
        with self.assertRaises(NessieError):
            nessie.reference("main")

    def test_initialise_refuses_a_default_branch_that_is_answered_as_a_tag(self) -> None:
        self.assertTrue(Changed().initialise(None, "surgical_risk").committed)
        nessie = Changed()
        nessie.change = on_reference("GET", "/trees/main", lambda reference: {**reference, "type": "TAG"})
        with self.assertRaises(NessieError):
            nessie.initialise(None, "surgical_risk")
        self.assertEqual(EMPTY, nessie.references["main"][1])


class EveryPage(unittest.TestCase):
    def test_every_page_of_a_listing_of_entries_is_read(self) -> None:
        self.assertEqual(["raw_records", "raw_records.cases", "raw_records.labs", "raw_records.vitals"], seeded(page_size=1).entries("main"))

    def test_initialise_finds_a_namespace_that_is_on_a_later_page(self) -> None:
        nessie = seeded(page_size=1, keys=("a_first.one", "a_first.two"))
        self.assertFalse(nessie.initialise(None, "raw_records").committed)

    def test_a_page_that_names_another_type_name_or_hash_is_refused(self) -> None:
        for page in ("", "1"):
            for label, replace in REPLACEMENTS:
                with self.subTest(page=page, named=label):
                    nessie = seeded(page_size=4 if page == "" else 1)
                    self.assertEqual(4, len(nessie.entries("main")))
                    nessie.change = on_effective("/entries", replace, page)
                    with self.assertRaises(NessieError):
                        nessie.entries("main")

    def test_a_namespace_listing_that_names_another_branch_at_the_asked_hash_is_refused(self) -> None:
        for label, replace in REPLACEMENTS[:2]:
            with self.subTest(named=label):
                nessie = seeded()
                self.assertFalse(nessie.initialise(None, "raw_records").committed)
                nessie.change = on_effective("/entries", replace)
                with self.assertRaises(NessieError):
                    nessie.initialise(None, "raw_records")

    def test_a_repeated_token_no_token_or_a_listing_that_never_ends_is_refused(self) -> None:
        def repeated(_method: str, path: str, query: dict[str, str], reply: Reply) -> Reply:
            return {**reply, "token": "1"} if path.endswith("/entries") and query.get("page-token") == "1" else reply

        def missing(_method: str, path: str, query: dict[str, str], reply: Reply) -> Reply:
            return {key: value for key, value in reply.items() if key != "token"} if path.endswith("/entries") and query.get("page-token") == "1" else reply

        def endless(_method: str, path: str, query: dict[str, str], reply: Reply) -> Reply:
            if not path.endswith("/entries"):
                return reply
            return {**reply, "entries": [], "hasMore": True, "token": str(int(query.get("page-token") or "0") + 1)}

        for label, change, calls in (("a repeated token", repeated, 2), ("no token", missing, 2), ("no end", endless, nessie_module.MAX_PAGES)):
            with self.subTest(label):
                nessie = seeded(page_size=1)
                self.assertEqual(4, len(nessie.entries("main")))
                nessie.change, nessie.calls = change, []
                with self.assertRaises(NessieError):
                    nessie.entries("main")
                self.assertEqual(calls, len([call for call in nessie.calls if call[1].endswith("/entries")]))


class WriteReceipts(unittest.TestCase):
    def test_a_creation_reply_at_another_hash_is_refused(self) -> None:
        nessie = seeded()
        head = nessie.reference("main").hash
        self.assertEqual(Reference("TAG", "run-synthetic-1", head), nessie.create_tag("run-synthetic-1", head))
        nessie.change = on_reference("POST", "/trees", lambda reference: {**reference, "hash": OTHER_HASH})
        with self.assertRaises(NessieError):
            nessie.create_tag("run-synthetic-2", head)

    def test_an_assignment_reply_that_names_another_branch_a_tag_or_another_hash_is_refused(self) -> None:
        for label, replace in REPLACEMENTS:
            with self.subTest(named=label):
                nessie = seeded()
                head = nessie.reference("main").hash
                nessie.create_branch("load", "main")
                nessie.commit("load", head, "write", [{"type": "PUT", "key": {"elements": ["raw_records", "extra"]}, "content": table(9)}])
                moved = nessie.reference("load").hash
                nessie.create_branch("target", "main")
                self.assertEqual(Reference("BRANCH", "target", moved), nessie.assign_branch("target", head, Reference("BRANCH", "load", moved)))
                nessie.create_branch("second", "main")
                nessie.change = on_reference("PUT", "/trees/second@" + head, replace)
                with self.assertRaises(NessieError):
                    nessie.assign_branch("second", head, Reference("BRANCH", "load", moved))


class ContentReads(unittest.TestCase):
    def test_the_load_checks_refuse_a_content_reply_of_another_reference(self) -> None:
        nessie = seeded()
        head = nessie.reference("main").hash
        self.assertEqual(5, table_snapshot(nessie, "main", head, "cases"))
        for label, replace in REPLACEMENTS:
            with self.subTest(named=label):
                nessie.change = on_effective("/contents/", replace)
                with self.assertRaises((NessieError, TableChecksError)):
                    table_snapshot(nessie, "main", head, "cases")

    def test_the_record_load_reads_every_page_of_its_tables(self) -> None:
        self.assertEqual({"cases": 5, "labs": 6, "vitals": 7}, NessieCatalog(seeded(page_size=1)).snapshot_ids("main"))

    def test_the_record_load_refuses_a_page_or_a_content_of_another_reference(self) -> None:
        for part in ("/entries", "/contents/"):
            for label, replace in REPLACEMENTS:
                with self.subTest(part=part, named=label):
                    nessie = seeded()
                    nessie.change = on_effective(part, replace)
                    with self.assertRaises(LoadError):
                        NessieCatalog(nessie).snapshot_ids("main")

    def test_the_tag_step_reads_a_bare_name_from_pages_that_name_its_head(self) -> None:
        nessie = seeded(page_size=1)
        self.assertEqual(["raw_records.cases", "raw_records.labs", "raw_records.vitals"], [item.table for item in table_snapshots(nessie, "main")])
        for label, replace in REPLACEMENTS:
            with self.subTest(named=label):
                nessie.change = on_effective("/entries", replace, "2")
                with self.assertRaises(NessieError):
                    table_snapshots(nessie, "main")


class LogTokens(NessieClient):
    """A Nessie whose log of ``main`` from ``"c" * 64`` is one chain of parents with no merge, and whose second page names the token of the first again."""

    def __init__(self) -> None:
        super().__init__("http://127.0.0.1:1/api/v2")
        self.pages = 0
        self.chain = ["c" * 64, "1" * 64, "2" * 64, EMPTY]

    def request(self, method: str, path: str, body: dict[str, Any] | None = None, query: dict[str, str] | None = None) -> Any:
        if path == "/config":
            return {"defaultBranch": "main", "noAncestorHash": EMPTY}
        self.pages += 1
        commit, parent = self.chain[self.pages - 1], self.chain[self.pages]
        return {"logEntries": [{"commitMeta": {"hash": commit, "message": "synthetic"}, "parentCommitHash": parent}], "hasMore": True, "token": "t1"}


class LogPages(unittest.TestCase):
    def test_the_load_checks_refuse_a_repeated_token_of_the_log_at_once(self) -> None:
        nessie = LogTokens()
        manifest = ManifestRef("synthetic-bucket", "synthetic/manifest.json", "synthetic-version", "b" * 64)
        record = LoadRecord("load", "a" * 64, manifest, {"cases": 5}, "d" * 64)
        with self.assertRaises(TableChecksError):
            merged_commit(nessie, record, "c" * 64)
        self.assertEqual(2, nessie.pages)


class Registry(RegistryClient):
    def __init__(self, answer: Any) -> None:
        super().__init__("http://127.0.0.1:1/apis/registry/v3")
        self.answer = answer

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        return 200, json.dumps(self.answer).encode()


def version(group: str = "synthetic_group", artifact: str = "synthetic.subject", name: str = "2") -> Reply:
    return {"groupId": group, "artifactId": artifact, "artifactType": "AVRO", "version": name, "contentId": 7, "globalId": 9}


class RegistryReceipts(unittest.TestCase):
    OTHERS = (("another group", {"groupId": "other_group"}), ("another artifact", {"artifactId": "other.subject"}))

    def test_a_registration_reply_that_names_another_group_or_artifact_is_refused(self) -> None:
        good = {"artifact": {"groupId": "synthetic_group", "artifactId": "synthetic.subject", "artifactType": "AVRO"}, "version": version()}
        self.assertEqual(7, Registry(good).register("synthetic_group", "synthetic.subject", "{}").content_id)
        for part in ("artifact", "version"):
            for label, changed in self.OTHERS:
                with self.subTest(part=part, named=label), self.assertRaises(RegistryError):
                    Registry({**good, part: {**good[part], **changed}}).register("synthetic_group", "synthetic.subject", "{}")

    def test_a_new_version_or_latest_reply_that_names_another_group_artifact_or_version_is_refused(self) -> None:
        self.assertEqual("2", Registry(version()).new_version("synthetic_group", "synthetic.subject", "2", "{}").version)
        self.assertEqual(7, getattr(Registry(version()).latest("synthetic_group", "synthetic.subject"), "content_id", None))
        for label, changed in (*self.OTHERS, ("another version", {"version": "3"})):
            with self.subTest(named=label), self.assertRaises(RegistryError):
                Registry(version() | changed).new_version("synthetic_group", "synthetic.subject", "2", "{}")
        for label, changed in self.OTHERS:
            with self.subTest(named=label), self.assertRaises(RegistryError):
                Registry(version() | changed).latest("synthetic_group", "synthetic.subject")


class RawCopyApi(HttpRawCopyApi):
    def __init__(self, source_id: str = "synthetic-source", destination_id: str = "synthetic-destination") -> None:
        super().__init__("http://10.0.0.1:8000", "synthetic-id", "synthetic-secret")
        self.source_id, self.destination_id = source_id, destination_id
        self.listed_workspace = "synthetic-workspace"

    def workspace_id(self, **_: Any) -> str:
        return "synthetic-workspace"

    def listing(self, path: str, **_: Any) -> list[dict[str, Any]]:
        return [
            {
                "name": CONNECTION_NAME,
                "workspaceId": self.listed_workspace,
                "connectionId": "synthetic-connection",
                "sourceId": "synthetic-source",
                "destinationId": "synthetic-destination",
                "status": "active",
            }
        ]

    def call(self, method: str, path: str, body: Any = None, **_: Any) -> dict[str, Any]:
        if path.startswith("/sources/"):
            return {
                "sourceId": self.source_id,
                "workspaceId": "synthetic-workspace",
                "configuration": {"streams": [{"globs": ["synthetic/*.csv"]}]},
            }
        return {
            "destinationId": self.destination_id,
            "workspaceId": "synthetic-workspace",
            "configuration": {"s3_bucket_name": "synthetic-bucket", "s3_bucket_path": "synthetic/landing"},
        }


class AirbyteReceipts(unittest.TestCase):
    def test_a_source_or_destination_reply_that_names_another_id_is_refused(self) -> None:
        self.assertEqual("synthetic-connection", RawCopyApi().raw_connection().connection_id)
        for label, api in (("source", RawCopyApi(source_id="other-source")), ("destination", RawCopyApi(destination_id="other-destination"))):
            with self.subTest(label), self.assertRaises(AirbyteError):
                api.raw_connection()

    def test_a_connection_of_another_workspace_than_the_run_s_is_refused(self) -> None:
        api = RawCopyApi()
        api.listed_workspace = "other-workspace"
        with self.assertRaises(AirbyteError):
            api.raw_connection()


def history_of(nessie: MemoryNessie, head: str) -> list[str]:
    return [item for item in nessie.history(head) if item != EMPTY]


def three_commits(page_size: int = 100) -> Changed:
    """``seeded`` with two more commits on ``main``, each putting one table: the log of main holds three commits."""
    nessie = seeded(page_size)
    for number, key in enumerate(("raw_records.extra", "raw_records.more")):
        head = nessie.reference("main").hash
        nessie.commit("main", head, f"write {key}", [{"type": "PUT", "key": {"elements": key.split(".")}, "content": table(20 + number)}])
    return nessie


def on_log(page: str, change: Callable[[list[Reply]], list[Reply]]) -> Change:
    """A change of the log entries of the page of the token ``page`` ("" for the first) of any log."""

    def changed(method: str, path: str, query: dict[str, str], reply: Reply) -> Reply:
        if method == "GET" and path.endswith("/history") and query.get("page-token", "") == page:
            return {**reply, "logEntries": change([dict(entry) for entry in reply["logEntries"]])}
        return reply

    return changed


def first_named(commit: str) -> Callable[[list[Reply]], list[Reply]]:
    return lambda entries: [{**entries[0], "commitMeta": {**entries[0]["commitMeta"], "hash": commit}}, *entries[1:]]


def first_parent(parent: str) -> Callable[[list[Reply]], list[Reply]]:
    return lambda entries: [{**entries[0], "parentCommitHash": parent}, *entries[1:]]


def log_paths(nessie: Changed) -> list[str]:
    return [path for method, path, _ in nessie.calls if method == "GET" and path.endswith("/history")]


class LogReads(unittest.TestCase):
    def test_a_log_is_read_at_the_asked_head_as_one_chain_of_parents_across_pages(self) -> None:
        nessie = three_commits()
        head = nessie.reference("main").hash
        nessie.calls = []
        found = [entry["commitMeta"]["hash"] for entry in nessie_module.log_entries(nessie, "main", head, page_size=1)]
        self.assertEqual(history_of(nessie, head), found)
        self.assertEqual([f"/trees/main@{head}/history"] * 3, log_paths(nessie))

    def test_a_log_that_starts_elsewhere_or_whose_chain_breaks_on_the_same_or_the_next_page_is_refused(self) -> None:
        for label, page, size, change in (
            ("first commit", "", 1, first_named(OTHER_HASH)),
            ("parent on the same page", "", 3, lambda entries: [entries[0], {**entries[1], "commitMeta": {**entries[1]["commitMeta"], "hash": OTHER_HASH}}]),
            ("parent across pages", "", 1, first_parent(OTHER_HASH)),
            ("commit on the next page", "1", 1, first_named(OTHER_HASH)),
        ):
            with self.subTest(label):
                nessie = three_commits()
                head = nessie.reference("main").hash
                nessie.change = on_log(page, change)
                with self.assertRaises(NessieError) as raised:
                    list(nessie_module.log_entries(nessie, "main", head, page_size=size))
                self.assertNotIn(OTHER_HASH, str(raised.exception))

    def test_a_log_page_that_names_no_token_a_repeated_one_or_one_that_no_request_can_carry_is_refused(self) -> None:
        for label, token in (("no token", None), ("a repeated token", "1"), ("an unpaired surrogate", "\ud800")):
            with self.subTest(label):
                nessie = three_commits()
                head = nessie.reference("main").hash

                def changed(method: str, path: str, query: dict[str, str], reply: Reply, token: str | None = token) -> Reply:
                    if not path.endswith("/history") or query.get("page-token") != "1":
                        return reply
                    return {key: value for key, value in reply.items() if key != "token"} | ({} if token is None else {"token": token})

                nessie.change = changed
                with self.assertRaises(NessieError) as raised:
                    list(nessie_module.log_entries(nessie, "main", head, page_size=1))
                self.assertNotIn("\ud800", str(raised.exception))
                self.assertEqual(2, len(log_paths(nessie)))

    def test_a_log_page_is_checked_whole_before_its_first_entry_is_given(self) -> None:
        nessie = three_commits()
        head = nessie.reference("main").hash
        self.assertEqual(head, next(nessie_module.log_entries(nessie, "main", head))["commitMeta"]["hash"])

        def cut(_method: str, path: str, _query: dict[str, str], reply: Reply) -> Reply:
            return {key: value for key, value in reply.items() if key != "token"} | {"hasMore": True} if path.endswith("/history") else reply

        nessie.change = cut
        with self.assertRaises(NessieError):
            next(nessie_module.log_entries(nessie, "main", head))

    def test_an_entries_page_with_a_token_that_no_request_can_carry_is_refused_with_fixed_text(self) -> None:
        nessie = seeded(page_size=1)

        def changed(_method: str, path: str, query: dict[str, str], reply: Reply) -> Reply:
            return {**reply, "token": "\ud800"} if path.endswith("/entries") and query.get("page-token") == "1" else reply

        nessie.change = changed
        with self.assertRaises(NessieError):
            nessie.entries("main")

    def test_an_empty_log_is_refused_for_a_head_that_is_a_commit_and_is_the_log_of_the_empty_history(self) -> None:
        self.assertEqual([], list(nessie_module.log_entries(Changed(), "main", EMPTY)))
        nessie = seeded()
        head = nessie.reference("main").hash
        nessie.change = on_log("", lambda _entries: [])
        with self.assertRaises(NessieError):
            list(nessie_module.log_entries(nessie, "main", head))


def load_record(branch: str, branch_hash: str) -> LoadRecord:
    manifest = ManifestRef("synthetic-bucket", "synthetic/manifest.json", "synthetic-version", "b" * 64)
    return LoadRecord(branch, branch_hash, manifest, {"cases": 5}, "d" * 64)


def merged_load() -> tuple[Changed, LoadRecord, MergeCommit]:
    """A Nessie whose main holds the merge of a load, under the three lines that name it, and one later commit."""
    nessie = seeded()
    base = nessie.reference("main").hash
    nessie.create_branch("load", "main")
    nessie.commit("load", base, "write", [{"type": "PUT", "key": {"elements": ["raw_records", "extra"]}, "content": table(9)}])
    record = load_record("load", nessie.reference("load").hash)
    lines = [branch_line(record.branch), source_line(record.branch_hash), manifest_line(record.manifest.sha256)]
    merged = nessie.merge("load", "main", base, "\n".join(["merge load", "", *lines]), source_hash=record.branch_hash)
    later = nessie.commit("main", merged, "later", [{"type": "PUT", "key": {"elements": ["raw_records", "later"]}, "content": table(10)}])
    del later
    return nessie, record, MergeCommit(merged, base)


class LoadLogs(unittest.TestCase):
    def test_the_merge_of_the_load_is_found_in_the_log_read_at_the_asked_hash(self) -> None:
        nessie, record, merge = merged_load()
        at = nessie.reference("main").hash
        with mock.patch("scripts.ingestion.table_checks.HISTORY_PAGE_SIZE", 1):
            self.assertEqual(merge, merged_commit(nessie, record, at))

    def test_a_log_that_starts_elsewhere_or_whose_chain_breaks_is_refused_and_never_credits_a_merge(self) -> None:
        for label, page, change in (("first commit", "", first_named(OTHER_HASH)), ("parent across pages", "", first_parent(OTHER_HASH))):
            with self.subTest(label):
                nessie, record, _ = merged_load()
                at = nessie.reference("main").hash
                nessie.change = on_log(page, change)
                with mock.patch("scripts.ingestion.table_checks.HISTORY_PAGE_SIZE", 1), self.assertRaises(TableChecksError) as raised:
                    merged_commit(nessie, record, at)
                self.assertNotIn(OTHER_HASH, str(raised.exception))

    def test_an_empty_log_of_a_commit_is_refused_and_the_empty_history_holds_no_merge(self) -> None:
        nessie, record, _ = merged_load()
        at = nessie.reference("main").hash
        nessie.change = on_log("", lambda _entries: [])
        with self.assertRaises(TableChecksError):
            merged_commit(nessie, record, at)
        self.assertIsNone(merged_commit(Changed(), record, EMPTY))


class RecordLoadLogs(unittest.TestCase):
    def leftover(self) -> tuple[Changed, str, str]:
        nessie = seeded()
        made_at = nessie.reference("main").hash
        nessie.create_branch("load_run1", "main")
        nessie.commit("load_run1", made_at, "write", [{"type": "PUT", "key": {"elements": ["raw_records", "extra"]}, "content": table(9)}])
        return nessie, made_at, nessie.reference("load_run1").hash

    def test_a_leftover_is_owned_only_through_the_log_read_at_its_head(self) -> None:
        nessie, made_at, head = self.leftover()
        nessie.calls = []
        self.assertEqual(head, owned_head(NessieCatalog(nessie), "load_run1", made_at))
        self.assertEqual([f"/trees/load_run1@{head}/history"], log_paths(nessie))

    def test_an_unrelated_log_never_proves_that_a_leftover_is_owned(self) -> None:
        for label, change in (("first commit", first_named(OTHER_HASH)), ("broken chain", first_parent(OTHER_HASH))):
            with self.subTest(label):
                nessie, made_at, _ = self.leftover()
                nessie.change = on_log("", change)
                with self.assertRaises(LoadError):
                    owned_head(NessieCatalog(nessie), "load_run1", made_at)

    def test_the_writer_proof_refuses_a_broken_parent_chain(self) -> None:
        nessie, made_at, head = self.leftover()
        self.assertTrue(NessieCatalog(nessie).written_only_by("load_run1", head, made_at, "synthetic-writer"))
        nessie.change = on_log("", first_parent(OTHER_HASH))
        with self.assertRaises(LoadError):
            NessieCatalog(nessie).written_only_by("load_run1", head, made_at, "synthetic-writer")

    def test_the_manifest_search_reads_the_log_of_main_at_its_head(self) -> None:
        nessie, record, _ = merged_load()
        head = nessie.reference("main").hash
        nessie.calls = []
        self.assertTrue(NessieCatalog(nessie).has_recorded_manifest(record.manifest.sha256))
        self.assertEqual({f"/trees/main@{head}/history"}, set(log_paths(nessie)))
        nessie.change = on_log("", first_named(OTHER_HASH))
        with self.assertRaises(LoadError):
            NessieCatalog(nessie).has_recorded_manifest(record.manifest.sha256)


def lake(kind: type[Lake], nessie: NessieClient) -> Lake:
    found = kind.__new__(kind)
    found.client, found.branch = nessie, "main"
    return found


class JobLogs(unittest.TestCase):
    def test_a_job_credits_a_write_or_a_drop_only_from_the_log_of_its_branch_head(self) -> None:
        nessie = seeded()
        checked = nessie.reference("main").hash
        nessie.commit("main", checked, "write", [{"type": "PUT", "key": {"elements": ["silver", "patient_split"]}, "content": table(9)}])
        head = nessie.reference("main").hash
        allowed = (("silver", "patient_split"),)
        self.assertEqual(head, lake(Lake, nessie).write_commit(checked, allowed))
        nessie.calls = []
        nessie.change = on_log("", first_named(OTHER_HASH))
        with self.assertRaises(NessieError):
            lake(Lake, nessie).write_commit(checked, allowed)
        self.assertEqual([f"/trees/main@{head}/history"], log_paths(nessie))
        with self.assertRaises(NessieError):
            lake(ProfileLake, nessie).drop_hash_of(checked, "unscored_share")  # type: ignore[attr-defined]


class MergeAndDeleteReceipts(unittest.TestCase):
    def test_a_merge_reply_that_names_another_target_or_expected_hash_is_refused(self) -> None:
        for label, changed in (
            ("another target", {"targetBranch": "synthetic_other"}),
            ("another expected hash", {"expectedHash": OTHER_HASH}),
            ("none", None),
        ):
            with self.subTest(label):
                nessie = seeded()
                base = nessie.reference("main").hash
                nessie.create_branch("load", "main")
                nessie.commit("load", base, "write", [{"type": "PUT", "key": {"elements": ["raw_records", "extra"]}, "content": table(9)}])
                source = nessie.reference("load").hash

                def change(method: str, path: str, _query: dict[str, str], reply: Reply, changed: Reply | None = changed) -> Reply:
                    if not path.endswith("/history/merge"):
                        return reply
                    return (
                        reply | changed if changed is not None else {key: value for key, value in reply.items() if key not in ("targetBranch", "expectedHash")}
                    )

                nessie.change = change
                with self.assertRaises(NessieError) as raised:
                    nessie.merge("load", "main", base, "merge", source_hash=source)
                self.assertNotIn("synthetic_other", str(raised.exception))
        nessie = seeded()
        base = nessie.reference("main").hash
        nessie.create_branch("load", "main")
        nessie.commit("load", base, "write", [{"type": "PUT", "key": {"elements": ["raw_records", "extra"]}, "content": table(9)}])
        merged = nessie.merge("load", "main", base, "merge", source_hash=nessie.reference("load").hash)
        self.assertEqual(nessie.reference("main").hash, merged)

    def test_a_deletion_reply_that_names_another_name_type_or_hash_is_refused(self) -> None:
        for kind in ("BRANCH", None):
            nessie = seeded()
            head = nessie.reference("main").hash
            nessie.create_branch("load", "main")
            nessie.delete_reference("load", head, kind)
            self.assertNotIn("load", nessie.references)
            for label, replace in REPLACEMENTS if kind is not None else REPLACEMENTS[1:]:
                with self.subTest(kind=kind, named=label):
                    nessie.create_branch("load", "main")
                    nessie.change = on_reference("DELETE", f"/trees/load@{head}", replace)
                    with self.assertRaises(NessieError):
                        nessie.delete_reference("load", head, kind)
                    nessie.change = lambda _method, _path, _query, reply: reply

    def test_the_host_helper_keeps_the_identity_fields_of_a_merge_and_a_deletion(self) -> None:
        self.assertLessEqual(
            {"targetBranch", "expectedHash", "resultantTargetHash", "wasApplied"}, set(read_fields("POST", f"/trees/main@{EMPTY}/history/merge"))
        )
        self.assertIn("reference", read_fields("DELETE", f"/trees/load@{EMPTY}"))


def through_helper(document: Any) -> HostNessie:
    """A host client whose one call runs the real host helper on a whole reply of ``document`` with status 200."""
    run = helper_run_command(declared(200, json.dumps(document).encode()))

    def command(arguments: list[str], stdin: str, _seconds: float) -> tuple[int, str]:
        done = run(arguments[0], arguments[1:], input_text=stdin)
        return done.returncode, done.stdout

    return HostNessie(command, 30)


class HostHelperForms(unittest.TestCase):
    """The host helper passes on, in their form, the identity fields that the client now checks: a merge's target branch name and expected hash, a log
    entry's parent and operations and a listing entry's content ID."""

    HEAD, NEXT = "1" * 64, "2" * 64

    def test_a_merge_reply_reaches_the_client_with_its_target_branch_and_expected_hash(self) -> None:
        reply = {"targetBranch": "main", "expectedHash": self.HEAD, "effectiveTargetHash": self.HEAD, "resultantTargetHash": self.NEXT, "wasApplied": True}
        self.assertEqual(self.NEXT, through_helper(reply).merge("load", "main", self.HEAD, "message", source_hash="3" * 64))

    def test_a_log_page_reaches_the_reader_with_each_parent_and_operation(self) -> None:
        entry = {"commitMeta": {"hash": self.HEAD}, "parentCommitHash": self.NEXT, "operations": [{"type": "PUT", "key": {"elements": ["silver", "cases"]}}]}
        (found,) = log_entries(through_helper({"logEntries": [entry], "hasMore": False}), "main", self.HEAD, {"fetch": "ALL"})
        self.assertEqual((self.NEXT, [{"type": "PUT", "key": {"elements": ["silver", "cases"]}}]), (found["parentCommitHash"], found["operations"]))

    def test_a_listing_reaches_the_client_with_each_content_id(self) -> None:
        at = Reference("BRANCH", "main", self.HEAD)
        reply = {
            "effectiveReference": {"type": "BRANCH", "name": "main", "hash": self.HEAD},
            "entries": [{"type": "ICEBERG_TABLE", "name": {"elements": ["silver", "cases"]}, "contentId": "synthetic-content-1"}],
            "hasMore": False,
        }
        self.assertEqual({"silver.cases": "synthetic-content-1"}, through_helper(reply).listed_ids(at))


UNCARRIED = "tok\ud800"


def uncarried(_method: str, path: str, query: dict[str, str], reply: Reply) -> Reply:
    """The first page of any log says that more pages follow and names a token that no request can carry (an unpaired surrogate has no UTF-8 form)."""
    return {**reply, "hasMore": True, "token": UNCARRIED} if path.endswith("/history") and not query.get("page-token") else reply


class UncarriedLogTokens(unittest.TestCase):
    """Each log reader refuses a page whose token no request can carry before any entry of that page counts, also when the match is on that page, and never
    with an untyped encoding error when the next page is needed."""

    def assert_refused(self, kind: type[Exception], call: Callable[[], Any], nessie: Changed) -> None:
        nessie.calls = []
        with self.assertRaises(kind) as raised:
            call()
        self.assertNotIn(UNCARRIED, str(raised.exception))
        self.assertEqual(1, len(log_paths(nessie)))

    def test_the_record_load_refuses_the_page_with_the_ancestor_on_it_and_the_page_without(self) -> None:
        nessie = three_commits()
        head = nessie.reference("main").hash
        on_page = history_of(nessie, head)[1]
        self.assertTrue(NessieCatalog(nessie).descends_from("main", on_page))
        nessie.change = uncarried
        for ancestor in (on_page, OTHER_HASH):
            with self.subTest(on_page=ancestor == on_page):
                self.assert_refused(LoadError, functools.partial(NessieCatalog(nessie).descends_from, "main", ancestor), nessie)

    def test_the_load_checks_refuse_the_page_with_the_merge_on_it_and_the_page_without(self) -> None:
        nessie, record, merge = merged_load()
        at = nessie.reference("main").hash
        self.assertEqual(merge, merged_commit(nessie, record, at))
        other = dataclasses.replace(record, manifest=dataclasses.replace(record.manifest, sha256="c" * 64))
        nessie.change = uncarried
        for label, asked in (("the merge on the page", record), ("no merge on the page", other)):
            with self.subTest(label):
                self.assert_refused(TableChecksError, functools.partial(merged_commit, nessie, asked, at), nessie)

    def test_the_tag_step_refuses_the_page_with_the_hash_on_it_and_the_page_without(self) -> None:
        nessie = three_commits()
        head = nessie.reference("main").hash
        on_page = history_of(nessie, head)[1]
        self.assertTrue(reaches(nessie, "main", head, on_page))
        nessie.change = uncarried
        for wanted in (on_page, OTHER_HASH):
            with self.subTest(on_page=wanted == on_page):
                self.assert_refused(NessieError, functools.partial(reaches, nessie, "main", head, wanted), nessie)


class LogEntryForms(unittest.TestCase):
    """A log entry that a reader cannot read whole refuses its page: a merge search entry with no message, and a tag step entry at the empty history."""

    def test_the_load_checks_refuse_a_log_entry_with_no_message(self) -> None:
        nessie, record, merge = merged_load()
        at = nessie.reference("main").hash
        self.assertEqual(merge, merged_commit(nessie, record, at))
        nessie.change = on_log("", lambda entries: [{**entries[0], "commitMeta": {"hash": entries[0]["commitMeta"]["hash"]}}, *entries[1:]])
        with self.assertRaises(TableChecksError):
            merged_commit(nessie, record, at)

    def test_the_tag_step_refuses_an_entry_at_the_hash_of_the_empty_history(self) -> None:
        nessie = three_commits()
        head = nessie.reference("main").hash
        self.assertFalse(reaches(nessie, "main", head, EMPTY))
        nessie.change = on_log("", lambda entries: [*entries, {"commitMeta": {"hash": EMPTY}, "parentCommitHash": EMPTY}])
        with self.assertRaises(NessieError):
            reaches(nessie, "main", head, EMPTY)


class AnotherAnswerKinds(unittest.TestCase):
    """A reply of another reference stays ``OtherAnswer`` through the listing pager, the tag step and the runners' content reads, so no caller can take
    it for an absence; and the record load refuses an empty log of a commit."""

    def test_a_listing_page_of_another_reference_is_another_answer(self) -> None:
        nessie = seeded()
        nessie.change = on_effective("/entries", lambda reference: {**reference, "hash": OTHER_HASH})
        with self.assertRaises(OtherAnswer):
            nessie.entries("main")

    def test_a_tag_creation_answer_of_another_hash_names_the_prepared_tag_and_hash(self) -> None:
        nessie = seeded()
        head = nessie.reference("main").hash
        nessie.change = on_reference("POST", "/trees", lambda reference: {**reference, "hash": OTHER_HASH})
        with self.assertRaises(OtherAnswer) as raised:
            post_tag(nessie, TagResult("synthetic_run", "synthetic_tag", head, "main", False, ()))
        self.assertEqual(f"synthetic_tag was sent for creation at {head}: {OTHER_CREATION}", str(raised.exception))

    def test_the_record_load_refuses_an_empty_log_of_a_commit(self) -> None:
        nessie = three_commits()
        nessie.change = on_log("", lambda _entries: [])
        with self.assertRaises(LoadError):
            NessieCatalog(nessie).descends_from("main", OTHER_HASH)

    def assert_runner_refuses(self, name: str, owner: str, keys: tuple[str, ...], read: Callable[[Any], Any]) -> None:
        module = import_runner(name)
        run = getattr(module, owner).__new__(getattr(module, owner))
        run.nessie = seeded(keys=keys)
        self.assertEqual(5, read(run))
        run.nessie.change = on_effective("/contents/", lambda reference: {**reference, "hash": OTHER_HASH})
        with self.assertRaises(OtherAnswer):
            read(run)

    @unittest.skipUnless(present("silver_signals"), "the runners are Git-ignored and not in this checkout")
    def test_the_silver_signals_runner_passes_on_a_content_of_another_hash(self) -> None:
        self.assert_runner_refuses("silver_signals", "Run", ("raw_records.cases",), lambda run: run.table_snapshot("main", "raw_records.cases"))

    @unittest.skipUnless(present("catalog_proof"), "the runners are Git-ignored and not in this checkout")
    def test_the_catalog_proof_runner_passes_on_a_content_of_another_hash(self) -> None:
        table_name = import_runner("catalog_proof").TABLE
        self.assert_runner_refuses("catalog_proof", "Proof", (table_name,), lambda run: run.table_snapshot("main"))


class ContentIdentity(unittest.TestCase):
    def test_the_record_load_refuses_a_content_whose_id_is_not_the_listing_s(self) -> None:
        nessie = seeded()
        self.assertEqual({"cases": 5, "labs": 6, "vitals": 7}, NessieCatalog(nessie).snapshot_ids("main"))

        def changed(_method: str, path: str, _query: dict[str, str], reply: Reply) -> Reply:
            return {**reply, "content": {**reply["content"], "id": "synthetic-other-id"}} if "/contents/" in path else reply

        nessie.change = changed
        with self.assertRaises(LoadError) as raised:
            NessieCatalog(nessie).snapshot_ids("main")
        self.assertNotIn("synthetic-other-id", str(raised.exception))

    def test_the_bronze_adapter_reads_a_content_only_of_the_asked_reference_and_hash(self) -> None:
        nessie = seeded()
        head = nessie.reference("main").hash
        for asked in ("main", f"main@{head}"):
            self.assertEqual(5, getattr(NessieAdapter(nessie).content(asked, "raw_records.cases"), "snapshot_id", None))
            self.assertIsNone(NessieAdapter(nessie).content(asked, "raw_records.absent"))
        for label, replace in REPLACEMENTS:
            for asked in ("main", f"main@{head}"):
                with self.subTest(named=label, asked=asked):
                    nessie.change = on_effective("/contents/", replace)
                    with self.assertRaises(NessieError):
                        NessieAdapter(nessie).content(asked, "raw_records.cases")


class StatusRegistry(Registry):
    def __init__(self, answer: Any, status: int) -> None:
        super().__init__(answer)
        self.status = status

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        return self.status, json.dumps(self.answer).encode()


class RegistryKinds(unittest.TestCase):
    def test_a_registration_of_another_artifact_type_is_refused(self) -> None:
        good = {"artifact": {"groupId": "synthetic_group", "artifactId": "synthetic.subject", "artifactType": "AVRO"}, "version": version()}
        for part in ("artifact", "version"):
            with self.subTest(part=part), self.assertRaises(RegistryError):
                Registry({**good, part: {**good[part], "artifactType": "JSON"}}).register("synthetic_group", "synthetic.subject", "{}")
        other = Registry(version() | {"artifactType": "JSON"})
        with self.subTest("new version"), self.assertRaises(RegistryError):
            other.new_version("synthetic_group", "synthetic.subject", "2", "{}")
        with self.subTest("latest"), self.assertRaises(RegistryError):
            other.latest("synthetic_group", "synthetic.subject")

    def test_a_compatibility_read_of_another_rule_type_is_refused(self) -> None:
        self.assertEqual("BACKWARD", Registry({"ruleType": "COMPATIBILITY", "config": "BACKWARD"}).global_rule())
        with self.assertRaises(RegistryError):
            Registry({"ruleType": "VALIDITY", "config": "BACKWARD"}).global_rule()

    def test_a_refusal_holds_no_text_of_the_registry_s_reply(self) -> None:
        with self.assertRaises(RegistryError) as raised:
            StatusRegistry({"name": "synthetic-reply-name", "title": "synthetic-reply-title"}, 400).global_rule()
        self.assertNotIn("synthetic-reply", str(raised.exception))
        self.assertEqual(("synthetic-reply-name", 400), (raised.exception.name, raised.exception.status))


if __name__ == "__main__":
    unittest.main()
