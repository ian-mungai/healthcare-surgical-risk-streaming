"""The replies of Nessie that a verdict, a tag step or a cleanup read-back uses are read in one way (``scripts.stack.nessie`` and ``scripts.stack.tags``).

Failure modes covered here:

- A reply with a repeated key is read as its last value, so a reference that says TAG and then BRANCH is a branch.
- A listing of the references, or of the entries at a pinned reference, is used although one page names another type, name or hash than the one asked for.
- An entry with no name, or with an empty component in its name, is taken for a table of the catalog.
- A trunk whose reply holds a hash that is not a hash is taken for a head.
- The proof that a commit is on the trunk follows a page of the log that the server answered from another hash than the head that was read (a continuation
  that leaves the pinned log), or a log whose commits are not one chain of parents from that head.
- An inventory entry with no type, an empty name component, a key that is there twice or a table key whose components are joined into one is taken for a
  table, or a table that is there twice is read as its last entry.
- The hash of an empty history is taken for a commit: an empty trunk is tagged, or a log entry that names that hash is a commit of the trunk.
- A commit on a page of the log is accepted before the rest of the page is checked: an item after it that is no entry, more pages with no token, or a token
  on the last page.
- The publication's base proof or the clinical source check follows a continuation of the log that leaves the chain of parents from the head.
- A reader of a pinned inventory (the tag step, the publication, the load checks) uses a reply that names another tag or branch at the asked hash, or an
  entry whose type is empty, unknown or not the type of its content (a namespace that holds a table).
"""

from __future__ import annotations

import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path

from scripts.ingestion.table_checks import TableChecksError, reference_contents
from scripts.stack.nessie import NessieClient, NessieError, PlainText
from scripts.stack.tags import RECORD_NAME, NotOnTrunk, list_references, require_on_trunk, table_snapshots, tag_and_record
from spark.bronze_clinical_lab_run import NessieAdapter
from spark.publication import NessiePublisher
from tests.fast.nessie_stand_in import HASH_ONE, HASH_SIDE, HASH_TWO, METADATA, NAMESPACE_ENTRY, NO_ANCESTOR, RUN_ID, StandIn, table_entry


def accepted(proof: Callable[[], object]) -> bool:
    """Whether a proof accepted: it returned a true value. A refusal is a false value or a ``NessieError``."""
    try:
        return bool(proof())
    except NessieError:
        return False


class Decoding(unittest.TestCase):
    def test_a_reply_with_a_repeated_key_at_any_depth_is_refused(self) -> None:
        for raw in (b'{"a": 1, "a": 2}', b'{"reference": {"type": "TAG", "type": "BRANCH"}}', b'[{"a": 1}, {"b": {"c": 1, "c": 1}}]'):
            with self.subTest(raw=raw), self.assertRaises(NessieError):
                NessieClient.decode(raw)

    def test_a_reply_without_a_repeated_key_is_read_as_before(self) -> None:
        self.assertEqual({"a": [{"b": 1}, {"b": 2}], "c": {"b": 1}}, NessieClient.decode(b'{"a": [{"b": 1}, {"b": 2}], "c": {"b": 1}}'))
        self.assertIsNone(NessieClient.decode(b"  "))
        self.assertIsInstance(NessieClient.decode(b"<html>"), PlainText)


class Listings(unittest.TestCase):
    def setUp(self) -> None:
        self.nessie = StandIn()

    def test_a_listing_of_references_names_each_type_and_a_hash_of_64_digits(self) -> None:
        self.assertEqual({"main": HASH_TWO}, {name: value for name, value in list_references(self.nessie, "BRANCH").items() if name == "main"})
        for held in (("BRANCH", "invalid"), ("OTHER", HASH_ONE), ("BRANCH", "A" * 64)):
            with self.subTest(held=held):
                self.nessie.references["side"] = held
                with self.assertRaises(NessieError):
                    list_references(self.nessie, "BRANCH")

    def test_the_tables_of_a_reference_are_read_at_a_branch_and_a_hash_that_every_page_names(self) -> None:
        self.assertEqual(["catalog_proof.numbers"], [item.table for item in table_snapshots(self.nessie, f"main@{HASH_TWO}")])
        for label, named in (("tag", ("TAG", "main", HASH_TWO)), ("name", ("BRANCH", "side", HASH_TWO)), ("hash", ("BRANCH", "main", HASH_ONE))):
            with self.subTest(named=label):
                self.nessie.listed_as["main"] = named
                with self.assertRaises(NessieError):
                    table_snapshots(self.nessie, f"main@{HASH_TWO}")


class Inventory(unittest.TestCase):
    def setUp(self) -> None:
        self.nessie = StandIn()

    def read(self) -> object:
        return table_snapshots(self.nessie, f"main@{HASH_TWO}")

    def test_every_table_keeps_the_components_of_its_key(self) -> None:
        self.assertEqual([("catalog_proof", "numbers")], [item.key for item in table_snapshots(self.nessie, f"main@{HASH_TWO}")])

    def test_an_entry_with_no_type_or_an_empty_name_component_is_refused_whatever_its_type(self) -> None:
        for label, entry in (
            ("untyped", {"name": {"elements": ["x", "y"]}}),
            ("typed by an empty text", {"type": "", "name": {"elements": ["x", "y"]}}),
            ("empty namespace", {"type": "NAMESPACE", "name": {"elements": [""]}}),
            ("not an object", ["x"]),
        ):
            with self.subTest(entry=label):
                self.nessie.entries_at[HASH_TWO] = [NAMESPACE_ENTRY, table_entry(["catalog_proof", "numbers"], 222, METADATA), entry]  # type: ignore[list-item]
                with self.assertRaises(NessieError):
                    self.read()

    def test_a_key_that_is_there_twice_is_refused(self) -> None:
        for label, other in (
            ("same table", table_entry(["catalog_proof", "numbers"], 999, METADATA)),
            ("joined key", table_entry(["catalog_proof.numbers"], 1, METADATA)),
        ):
            with self.subTest(other=label):
                self.nessie.entries_at[HASH_TWO] = [NAMESPACE_ENTRY, other, table_entry(["catalog_proof", "numbers"], 222, METADATA)]
                with self.assertRaises(NessieError):
                    self.read()


class Trunk(unittest.TestCase):
    def test_a_trunk_whose_reply_holds_a_hash_that_is_not_a_hash_is_refused(self) -> None:
        nessie = StandIn()
        require_on_trunk(nessie, "main", HASH_TWO)
        nessie.references["main"] = ("BRANCH", "invalid")
        with self.assertRaises((NessieError, NotOnTrunk)):
            require_on_trunk(nessie, "main", HASH_TWO)

    def test_a_continuation_of_the_log_that_leaves_the_pinned_head_is_refused(self) -> None:
        nessie = StandIn()
        nessie.jump_log = nessie.logs["side"]
        with self.assertRaises((NessieError, NotOnTrunk)):
            require_on_trunk(nessie, "main", HASH_SIDE)
        self.assertEqual([], nessie.writes())

    def test_a_log_that_is_not_one_chain_of_parents_from_the_head_is_refused(self) -> None:
        nessie = StandIn()
        nessie.parents[HASH_TWO] = HASH_SIDE
        with self.assertRaises((NessieError, NotOnTrunk)):
            require_on_trunk(nessie, "main", HASH_ONE)

    def test_an_empty_trunk_at_the_hash_of_an_empty_history_is_not_tagged_and_gets_no_record(self) -> None:
        nessie = StandIn()
        nessie.references["main"] = ("BRANCH", NO_ANCESTOR)
        nessie.logs["main"] = []
        nessie.history.add(NO_ANCESTOR)
        nessie.entries_at[NO_ANCESTOR] = []
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(NessieError):
                tag_and_record(nessie, RUN_ID, NO_ANCESTOR, Path(folder))
            self.assertFalse((Path(folder) / RECORD_NAME).exists())
        self.assertEqual([], nessie.writes())

    def test_a_log_entry_that_names_the_hash_of_an_empty_history_is_no_commit_of_the_trunk(self) -> None:
        nessie = StandIn()
        nessie.logs["main"] = [HASH_TWO, NO_ANCESTOR]
        with self.assertRaises(NessieError):
            require_on_trunk(nessie, "main", NO_ANCESTOR)

    def test_a_page_of_the_log_is_checked_whole_before_a_commit_on_it_is_accepted(self) -> None:
        cases: tuple[tuple[str, list[str], list[object], dict[str, object]], ...] = (
            ("an item after the commit that is no entry", [HASH_TWO, HASH_ONE], ["x"], {}),
            ("more pages and no token", [HASH_TWO, HASH_ONE, HASH_SIDE], [], {"token": None}),
            ("a token on the last page", [HASH_TWO, HASH_ONE], [], {"token": "1"}),
        )
        for label, log, tail, fields in cases:
            with self.subTest(page=label):
                nessie = StandIn()
                nessie.logs["main"], nessie.log_tail, nessie.log_page_fields = log, tail, fields
                with self.assertRaises(NessieError):
                    require_on_trunk(nessie, "main", HASH_ONE)
                self.assertEqual([], nessie.writes())

    def test_a_commit_that_the_chain_from_the_head_reaches_is_on_the_trunk(self) -> None:
        nessie = StandIn()
        nessie.blank_history_pages = 2
        require_on_trunk(nessie, "main", HASH_ONE)
        require_on_trunk(nessie, "main", HASH_TWO)
        with self.assertRaises(NotOnTrunk):
            require_on_trunk(nessie, "main", HASH_SIDE)


class HistoryCallers(unittest.TestCase):
    """The publication's proof that the branch was made on the base, and the clinical job's check that the source hash is on the default branch."""

    def proofs(self, nessie: StandIn, wanted: str) -> dict[str, Callable[[], object]]:
        return {
            "publication": lambda: NessiePublisher(nessie).descends("main", HASH_TWO, wanted),
            "clinical source": lambda: NessieAdapter(nessie).history_contains("main", wanted),
        }

    def test_a_continuation_of_the_log_that_leaves_the_chain_from_the_head_is_not_followed(self) -> None:
        nessie = StandIn()
        nessie.jump_log = nessie.logs["side"]
        for label, proof in self.proofs(nessie, HASH_SIDE).items():
            with self.subTest(caller=label):
                self.assertFalse(accepted(proof))

    def test_a_log_that_is_not_one_chain_of_parents_from_the_head_is_not_followed(self) -> None:
        nessie = StandIn()
        nessie.parents[HASH_TWO] = HASH_SIDE
        for label, proof in self.proofs(nessie, HASH_ONE).items():
            with self.subTest(caller=label):
                self.assertFalse(accepted(proof))

    def test_a_commit_that_the_chain_from_the_head_reaches_is_found_and_another_is_not(self) -> None:
        nessie = StandIn()
        for label, proof in self.proofs(nessie, HASH_ONE).items():
            with self.subTest(caller=label):
                self.assertTrue(accepted(proof))
        for label, proof in self.proofs(nessie, HASH_SIDE).items():
            with self.subTest(caller=label):
                self.assertFalse(accepted(proof))


class EntriesCallers(unittest.TestCase):
    """Every reader of a pinned inventory: the tag step's tables, the publication's inventory and the load checks' contents."""

    def readers(self, nessie: StandIn) -> dict[str, Callable[[], object]]:
        return {
            "tag tables": lambda: table_snapshots(nessie, f"main@{HASH_TWO}"),
            "publication": lambda: NessiePublisher(nessie).entries(f"main@{HASH_TWO}"),
            "load checks": lambda: reference_contents(nessie, f"main@{HASH_TWO}"),
        }

    def refused(self, nessie: StandIn) -> None:
        for label, read in self.readers(nessie).items():
            with self.subTest(reader=label), self.assertRaises((NessieError, TableChecksError)):
                read()

    def test_a_listing_whose_pages_name_another_reference_at_the_asked_hash_is_refused(self) -> None:
        for label, named in (
            ("another tag", ("TAG", "other", HASH_TWO)),
            ("the name as a tag", ("TAG", "main", HASH_TWO)),
            ("another branch", ("BRANCH", "other", HASH_TWO)),
        ):
            with self.subTest(named=label):
                nessie = StandIn()
                nessie.listed_as["main"] = named
                self.refused(nessie)

    def test_an_entry_whose_type_is_empty_unknown_or_not_the_type_of_its_content_is_refused(self) -> None:
        location = {"metadataLocation": METADATA, "snapshotId": 5}
        for label, entry in (
            ("an empty type", {"type": "", "name": {"elements": ["catalog_proof", "x"]}, "content": {"type": "", **location}}),
            (
                "a namespace that holds a table",
                {"type": "NAMESPACE", "name": {"elements": ["catalog_proof", "x"]}, "content": {"type": "ICEBERG_TABLE", **location}},
            ),
            (
                "a table that holds a view",
                {"type": "ICEBERG_TABLE", "name": {"elements": ["catalog_proof", "x"]}, "content": {"type": "ICEBERG_VIEW", **location}},
            ),
            ("an unknown type", {"type": "OTHER", "name": {"elements": ["catalog_proof", "x"]}, "content": {"type": "OTHER"}}),
            ("no content", {"type": "NAMESPACE", "name": {"elements": ["other"]}}),
        ):
            with self.subTest(entry=label):
                nessie = StandIn()
                nessie.entries_at[HASH_TWO] = [NAMESPACE_ENTRY, table_entry(["catalog_proof", "numbers"], 222, METADATA), entry]
                self.refused(nessie)

    def test_a_listing_of_known_entries_that_names_the_asked_branch_and_hash_is_read(self) -> None:
        nessie = StandIn()
        view = {"type": "ICEBERG_VIEW", "name": {"elements": ["catalog_proof", "v"]}, "content": {"type": "ICEBERG_VIEW", "metadataLocation": METADATA}}
        nessie.entries_at[HASH_TWO] = [NAMESPACE_ENTRY, table_entry(["catalog_proof", "numbers"], 222, METADATA), view]
        self.assertEqual([("catalog_proof", "numbers")], [item.key for item in table_snapshots(nessie, f"main@{HASH_TWO}")])
        self.assertEqual(222, NessiePublisher(nessie).entries(f"main@{HASH_TWO}")[("catalog_proof", "numbers")].snapshot_id)
        self.assertEqual({("catalog_proof",), ("catalog_proof", "numbers"), ("catalog_proof", "v")}, set(reference_contents(nessie, f"main@{HASH_TWO}")))


if __name__ == "__main__":
    unittest.main()
