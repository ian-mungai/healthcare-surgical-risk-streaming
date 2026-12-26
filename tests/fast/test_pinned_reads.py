"""Every query of the checks of the Silver cases job, the Gold dimensions job and the reconciliation reads each table at the snapshot that the checked commit
holds, from the inventory of that commit.

Each job's lake is opened at a commit and runs its own read steps. The Spark session is a stand-in that records every statement. Its rows are zero or empty,
so the tests hold which snapshot each statement asks for, not Spark. The Nessie client and ``NessiePublisher`` are the real ones.

Failure modes covered here:

- A read step that names a table with no snapshot, so it reads what the catalog serves for the name when it runs.
- A read step that asks for another snapshot than the commit holds, or a table with no snapshot that is read as if it held rows.
- A table that the catalog serves and the inventory of the commit does not hold, read with no pin.
- A snapshot ID of a result that does not come from the pin that the read used.
"""

from __future__ import annotations

import re
import unittest
from collections.abc import Callable
from typing import Any
from unittest import mock

from scripts.stack.nessie import NessieError
from spark.gold_dimensions import DIMENSIONS
from spark.jobs.gold_dimensions import GoldLake
from spark.jobs.patient_split import Lake as SplitLake
from spark.jobs.silver_cases import CUTOFF_COLUMNS, MEASURE_COLUMNS, Lake
from spark.jobs.silver_reconcile import ReconcileLake
from spark.reconcile.checks import JOINS, RECONCILIATIONS, SOURCE_TABLES
from spark.silver_cases_sql import count_query
from tests.fast.publication_wire import BRANCH, HEAD, WireNessie, inventory

# A table as a statement names it, with the snapshot that it asks for, if any.
NAMED = re.compile(r"(?<![\w.])lake\.([a-z0-9_]+\.[a-z0-9_]+)(?![\w.])(?: VERSION AS OF (\d+))?")


class Zeros(dict[str, Any]):
    """A result row in which every column that is not set holds zero."""

    def __missing__(self, key: str) -> int:
        return 0

    def get(self, key: str, default: Any = None) -> Any:
        return self[key]

    def asDict(self) -> Zeros:  # noqa: N802 - Spark's name
        return self


class Result:
    def __init__(self, rows: list[Zeros]) -> None:
        self.rows = rows

    def collect(self) -> list[Zeros]:
        return self.rows


class Fields:
    def __init__(self, columns: tuple[tuple[str, str], ...]) -> None:
        self.fields = [
            type("Field", (), {"name": name, "dataType": type("Type", (), {"simpleString": lambda _self, kind=kind: kind})()})() for name, kind in columns
        ]


class Session:
    """A session that records each statement and each table that is read by its name. Every table exists."""

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.catalog = type("Catalog", (), {"tableExists": staticmethod(lambda _name: True)})()

    def table(self, name: str) -> Any:
        columns = {"lake.silver.operation_length_measure": MEASURE_COLUMNS, "lake.silver.score_cutoffs": CUTOFF_COLUMNS}.get(name, ())

        def collect() -> list[Zeros]:
            self.statements.append(f"collect of {name}")
            return []

        return type("Table", (), {"schema": Fields(columns), "collect": staticmethod(collect)})()

    def sql(self, text: str) -> Result:
        if text.startswith("SHOW TBLPROPERTIES"):
            return Result([])
        self.statements.append(text)
        return Result([] if text.startswith("SELECT * FROM") or "length_seconds" in text or "AS STRING) AS `valid_from`" in text else [Zeros()])


def reads(statements: list[str]) -> list[tuple[str, str]]:
    """Each table that a statement names, with the snapshot that it asks for: ``none`` for a read of no row, and ``by name`` for no snapshot."""
    found = []
    for text in statements:
        for name in NAMED.finditer(text):
            empty = text[name.end() :].startswith(" WHERE FALSE)")
            found.append((name[1], "none" if empty else name[2] or "by name"))
    return found


def cases_steps(lake: Lake) -> None:
    lake.split_problems()
    lake.ownership_problems()
    lake.input_facts()
    lake.development_lengths()
    lake.existing_rules()
    lake.output_facts()


def gold_steps(lake: GoldLake) -> None:
    lake.source_facts()
    lake.table_facts()


def reconcile_steps(lake: ReconcileLake) -> None:
    lake.refusals()
    for reconciliation in RECONCILIATIONS:
        lake.key_facts(reconciliation.name)
        lake.held_out_problem(reconciliation.name)
    for join in JOINS:
        lake.join_facts(join.name)


SPLIT_SETTINGS = {"nessie_uri": "http://nessie:19120/api/v2", "warehouse": "file:///warehouse/", "region": ""}
GOLD_TABLES = ("silver.cases", "silver.lab_results", "bronze.tracks", *(item.table for item in DIMENSIONS))
CASES_TABLES = (
    "bronze.clinical_cases",
    "bronze.lab_results",
    "silver.patient_split",
    "silver.cases",
    "silver.lab_results",
    "silver.operation_length_measure",
    "silver.score_cutoffs",
)
JOBS: dict[str, tuple[type[Lake], Callable[[Any], None], tuple[str, ...]]] = {
    "silver_cases": (Lake, cases_steps, CASES_TABLES),
    "gold_dimensions": (GoldLake, gold_steps, GOLD_TABLES),
    "silver_reconcile": (ReconcileLake, reconcile_steps, tuple(SOURCE_TABLES)),
}


def run_steps(name: str, snapshots: dict[str, int]) -> tuple[Lake, list[tuple[str, str]]]:
    kind, steps, _ = JOBS[name]
    session = Session()
    lake = kind(session, WireNessie([], inventory(snapshots)), BRANCH, HEAD)
    try:
        steps(lake)
    except KeyError, TypeError, ValueError:
        raise AssertionError(f"the stand-in rows did not carry the read steps of {name} to their end") from None
    return lake, reads(session.statements)


class PinnedReadsTest(unittest.TestCase):
    def test_every_read_of_every_check_asks_for_the_snapshot_that_the_commit_holds(self) -> None:
        for name, (_, _, tables) in JOBS.items():
            with self.subTest(job=name):
                held = {table: 700 + number for number, table in enumerate(tables)}
                _, found = run_steps(name, held)
                self.assertEqual([], sorted({(table, asked) for table, asked in found if asked != str(held[table])}))
                self.assertEqual(set(tables), {table for table, _ in found})

    def test_the_snapshot_ids_of_a_result_are_the_pins_that_the_reads_used(self) -> None:
        for name, (_, _, tables) in JOBS.items():
            with self.subTest(job=name):
                held = {table: 700 + number for number, table in enumerate(tables)}
                lake, _ = run_steps(name, held)
                snapshot_ids = lake.snapshot_ids()
                self.assertEqual({table: held[table] for table in snapshot_ids}, snapshot_ids)

    def test_a_table_that_the_commit_holds_with_no_snapshot_is_read_as_a_table_with_no_row(self) -> None:
        held = {table: 700 + number for number, table in enumerate(GOLD_TABLES)}
        held["bronze.tracks"] = -1
        _, found = run_steps("gold_dimensions", held)
        self.assertEqual({"none"}, {asked for table, asked in found if table == "bronze.tracks"})

    def test_a_table_that_the_inventory_of_the_commit_does_not_hold_is_never_read(self) -> None:
        nessie = WireNessie([], inventory({"silver.cases": 1}))
        split_session = mock.MagicMock()
        split_lake = SplitLake(split_session, nessie, BRANCH, SPLIT_SETTINGS)
        session = Session()
        lake = Lake(session, nessie, BRANCH, HEAD)
        with self.assertRaises(NessieError):
            lake.count(count_query("lake.silver.not_in_the_commit"))
        with self.assertRaises(NessieError):
            split_lake.pinned_frame(HEAD, "silver.not_in_the_commit")
        self.assertEqual([], session.statements)
        split_session.sql.assert_not_called()


if __name__ == "__main__":
    unittest.main()
