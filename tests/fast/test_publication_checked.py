"""The publication step that every Silver and Gold job shares: the job's checks run at the head of the branch, the snapshots that they read are the ones of that
commit, the change from the base to it is only the job's declared tables, and the base is assigned to it or refused (``spark/publication.py``).

A job leaves a table that already holds its rows as it is, and some tables are frozen, so a declared table may be the same on the base and on the branch: every
declared table must be on the branch, and no other content may differ. The checks must report the snapshot of exactly the tables that the job reads, its
inputs and its own tables. A refusal is a fixed code and the flag. The Nessie side is the fake of the Bronze publication tests, which records every
assignment that it is asked for.
"""

from __future__ import annotations

import unittest
from collections.abc import Mapping
from dataclasses import replace

from scripts.stack.nessie import NessieError
from spark.publication import PublicationRefused, publish_checked
from spark.silver.checks import SilverSignalsError
from tests.fast.test_bronze_publish import BASE, BASE_HEAD, BRANCH, HEAD, MOVED, NAMESPACE, FakeNessie, table

KEYS = ["silver.numeric_observations", "silver.waveform_seconds"]
INPUTS = ["bronze.tracks"]
TABLE_KEYS = [("silver", "numeric_observations"), ("silver", "waveform_seconds")]
INPUT_KEY = ("bronze", "tracks")
# The snapshot of each table as the branch of the fake holds it.
READ: dict[str, int | None] = {KEYS[0]: 10, KEYS[1]: 11, INPUTS[0]: 12}


class Checks:
    """A job's checks at a hash: it records each hash that it was asked to check and answers with the snapshots that its reads saw and its facts."""

    def __init__(self, read: dict[str, int | None] | None = None, error: Exception | None = None) -> None:
        self.read = dict(READ) if read is None else read
        self.error = error
        self.hashes: list[str] = []
        self.pins: list[dict[tuple[str, ...], int | None]] = []

    def __call__(self, at: str, pins: Mapping[tuple[str, ...], int | None] | None = None) -> tuple[dict[str, int | None], str]:
        self.hashes.append(at)
        self.pins.append(dict(pins or {}))
        if self.error is not None:
            raise self.error
        return self.read, "the facts of the checks"


def unchanged_fields(_at: str, _name: str, _snapshot: int) -> tuple[dict[str, int], dict[str, int]]:
    """A table whose columns are those of its snapshot's schema."""
    return {"column": 1}, {"column": 1}


def nessie() -> FakeNessie:
    found = FakeNessie(BASE, [*KEYS, *INPUTS])
    found.entries_at[f"{BRANCH}@{HEAD}"][("silver",)] = NAMESPACE
    found.entries_at[f"{BASE}@{BASE_HEAD}"] = {("bronze",): NAMESPACE, INPUT_KEY: found.entries_at[f"{BRANCH}@{HEAD}"][INPUT_KEY]}
    return found


class SharedPublicationTest(unittest.TestCase):
    def refused(self, ops: FakeNessie, code: str, checks: Checks | None = None) -> PublicationRefused:
        with self.assertRaises(PublicationRefused) as raised:
            publish_checked(ops, checks or Checks(), BRANCH, BASE, KEYS, INPUTS, unchanged_fields)
        self.assertEqual([f"{code}: failed"], raised.exception.problems)
        self.assertNotEqual(HEAD, ops.heads[BASE])
        return raised.exception

    def test_the_checks_run_once_at_the_head_of_the_branch_and_the_base_is_assigned_to_that_commit_expecting_the_head_that_was_read(self) -> None:
        ops, checks = nessie(), Checks()
        facts, published = publish_checked(ops, checks, BRANCH, BASE, KEYS, INPUTS, unchanged_fields)
        self.assertEqual([HEAD], checks.hashes)
        self.assertEqual([(BASE, BASE_HEAD, BRANCH, HEAD)], ops.assign_calls)
        self.assertEqual("the facts of the checks", facts)
        self.assertEqual({"base": BASE, "base_hash_before": BASE_HEAD, "published_hash": HEAD}, published)

    def test_the_checks_are_given_the_snapshot_of_each_table_that_the_commit_holds_from_its_inventory(self) -> None:
        checks = Checks()
        publish_checked(nessie(), checks, BRANCH, BASE, KEYS, INPUTS, unchanged_fields)
        self.assertEqual([{TABLE_KEYS[0]: 10, TABLE_KEYS[1]: 11, INPUT_KEY: 12}], checks.pins)

    def test_a_table_that_the_job_reads_and_the_commit_holds_with_no_snapshot_is_refused_before_the_checks_run(self) -> None:
        for key in (INPUT_KEY, *TABLE_KEYS):
            with self.subTest(table=key):
                ops, checks = nessie(), Checks()
                ops.entries_at[f"{BRANCH}@{HEAD}"][key] = replace(table(0), snapshot_id=None)
                self.refused(ops, "read_differs", checks)
                self.assertEqual(([], []), (checks.hashes, ops.assign_calls))

    def test_a_second_run_assigns_nothing_and_names_the_same_published_commit(self) -> None:
        ops = nessie()
        publish_checked(ops, Checks(), BRANCH, BASE, KEYS, INPUTS, unchanged_fields)
        _, published = publish_checked(ops, Checks(), BRANCH, BASE, KEYS, INPUTS, unchanged_fields)
        self.assertEqual({"base": BASE, "base_hash_before": HEAD, "published_hash": HEAD}, published)
        self.assertEqual(1, len(ops.assign_calls))

    def test_a_declared_table_that_the_base_holds_as_the_branch_has_it_is_published_with_the_ones_that_changed(self) -> None:
        ops = nessie()
        ops.entries_at[f"{BASE}@{BASE_HEAD}"].update({("silver",): NAMESPACE, TABLE_KEYS[0]: table(10)})
        _, published = publish_checked(ops, Checks(), BRANCH, BASE, KEYS, INPUTS, unchanged_fields)
        self.assertEqual(HEAD, published["published_hash"])
        self.assertEqual([(BASE, BASE_HEAD, BRANCH, HEAD)], ops.assign_calls)

    def test_a_base_that_the_branch_was_not_made_on_is_refused_as_moved_before_any_assignment(self) -> None:
        ops = nessie()
        ops.base_moved = True
        self.refused(ops, "base_moved")
        self.assertEqual(([], BASE_HEAD), (ops.assign_calls, ops.heads[BASE]))

    def test_a_base_that_moves_before_the_assignment_is_refused_as_moved_and_keeps_its_new_head(self) -> None:
        ops = nessie()
        ops.before_assign = lambda: ops.heads.update({BASE: MOVED})
        self.refused(ops, "base_moved")
        self.assertEqual(MOVED, ops.heads[BASE])

    def test_a_table_in_the_diff_that_is_not_declared_is_refused_before_any_assignment(self) -> None:
        ops = nessie()
        ops.entries_at[f"{BRANCH}@{HEAD}"][("silver", "cases")] = table(77)
        error = self.refused(ops, "publication_refused")
        self.assertIn("silver.cases", str(error.__cause__))
        self.assertEqual([], ops.assign_calls)

    def test_checks_that_report_another_set_of_tables_than_the_job_reads_are_refused_before_any_assignment(self) -> None:
        for name, read in (
            ("an input left out", {key: snapshot for key, snapshot in READ.items() if key != INPUTS[0]}),
            ("a table of the job left out", {key: snapshot for key, snapshot in READ.items() if key != KEYS[1]}),
            ("a table that is not declared", {**READ, "bronze.numeric_observations": 5}),
            ("nothing", {}),
        ):
            with self.subTest(read=name):
                ops = nessie()
                self.refused(ops, "read_differs", Checks(read))
                self.assertEqual([], ops.assign_calls)

    def test_a_reported_snapshot_that_is_not_the_one_of_the_commit_is_refused_before_any_assignment(self) -> None:
        for key in READ:
            for reported in (9, None, True):
                with self.subTest(table=key, reported=reported):
                    ops = nessie()
                    self.refused(ops, "read_differs", Checks({**READ, key: reported}))
                    self.assertEqual([], ops.assign_calls)

    def test_a_branch_that_moves_while_it_is_checked_is_refused_before_any_assignment(self) -> None:
        ops = nessie()
        ops.move_after_reads = 1
        ops.entries_at[f"{BRANCH}@{MOVED}"] = ops.entries_at[f"{BRANCH}@{HEAD}"]
        self.refused(ops, "branch_moved")
        self.assertEqual([], ops.assign_calls)

    def test_a_declared_table_that_the_branch_does_not_hold_is_refused_before_any_check_runs(self) -> None:
        ops, checks = nessie(), Checks()
        del ops.entries_at[f"{BRANCH}@{HEAD}"][TABLE_KEYS[1]]
        error = self.refused(ops, "publication_refused", checks)
        self.assertIn(KEYS[1], str(error.__cause__))
        self.assertEqual(([], []), (checks.hashes, ops.assign_calls))

    def test_a_failed_check_of_the_job_ends_with_the_job_s_own_error_and_assigns_nothing(self) -> None:
        for failure in (SilverSignalsError("readback_differs: failed"), NessieError("the checks could not read Nessie", status=500)):
            with self.subTest(failure=type(failure).__name__):
                ops = nessie()
                with self.assertRaises(type(failure)) as raised:
                    publish_checked(ops, Checks(error=failure), BRANCH, BASE, KEYS, INPUTS, unchanged_fields)
                self.assertIs(failure, raised.exception)
                self.assertEqual(([], BASE_HEAD), (ops.assign_calls, ops.heads[BASE]))


if __name__ == "__main__":
    unittest.main()
