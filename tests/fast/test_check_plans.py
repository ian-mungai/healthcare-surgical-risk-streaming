"""Every column check that a job plans is one that the pinned Great Expectations release accepts and counts.

The release refuses a compound unique check over fewer than two columns when the expectation is made, so a plan that holds one stops the job before any check
runs. The tests without the library read the plans; the tests with it make each planned expectation with the library's own classes and run where the library is
installed (the Spark image).
"""

from __future__ import annotations

import importlib
import unittest
from types import ModuleType
from typing import Any
from unittest import mock

from spark.bronze.checks import ALLOWED_EXPECTATIONS, GUARD_KEY, Check, CheckResult, key_checks, plan
from spark.bronze.quality import RESULT_FORMAT, open_context, read_reply, result_of
from spark.bronze_clinical_lab import TABLES as CLINICAL_LAB_TABLES
from spark.silver.label_checks import TABLES as LABEL_TABLES
from spark.silver.label_checks import column_plan

COMPOUND_UNIQUE = "ExpectCompoundColumnsToBeUnique"
COLUMN_UNIQUE = "ExpectColumnValuesToBeUnique"
CASES = 3


def library() -> ModuleType | None:
    try:
        return importlib.import_module("great_expectations")
    except ModuleNotFoundError as error:
        if error.name == "great_expectations":
            return None
        raise


def every_planned_check() -> list[Check]:
    """The checks of the Bronze signal plan, the key checks of the Bronze clinical and laboratory tables and the column checks of the Silver label tables."""
    clinical_lab = [check for _, table, key in CLINICAL_LAB_TABLES.values() for check in key_checks(table, key)]
    labels = [check for table in LABEL_TABLES for checks in column_plan(table, CASES).values() for check in checks]
    return [*plan(), *clinical_lab, *labels]


def unique_checks() -> list[Check]:
    return [check for check in every_planned_check() if check.expectation in (COMPOUND_UNIQUE, COLUMN_UNIQUE)]


class LibraryTest(unittest.TestCase):
    def test_the_library_tests_skip_only_when_great_expectations_itself_is_not_installed(self) -> None:
        absent = ModuleNotFoundError("No module named 'great_expectations'", name="great_expectations")
        with mock.patch.object(importlib, "import_module", side_effect=absent):
            self.assertIsNone(library())
        broken = ModuleNotFoundError("No module named 'a_dependency'", name="a_dependency")
        with mock.patch.object(importlib, "import_module", side_effect=broken), self.assertRaises(ModuleNotFoundError) as raised:
            library()
        self.assertIs(broken, raised.exception)


class Plans(unittest.TestCase):
    def test_no_plan_holds_a_compound_unique_check_over_fewer_than_two_columns(self) -> None:
        compound = [check for check in every_planned_check() if check.expectation == COMPOUND_UNIQUE]
        self.assertTrue(compound)
        for check in compound:
            with self.subTest(table=check.table, check=check.name):
                self.assertGreaterEqual(len(check.kwargs["column_list"]), 2)

    def test_a_key_of_one_column_is_unique_by_the_column_check_and_a_longer_key_by_the_compound_check(self) -> None:
        found = {(check.table, check.expectation, tuple(check.kwargs.get("column_list") or [check.kwargs["column"]])) for check in unique_checks()}
        self.assertLessEqual(
            {
                ("clinical_cases", COLUMN_UNIQUE, ("caseid",)),
                ("lab_results", COMPOUND_UNIQUE, ("caseid", "dt", "name", "source_occurrence")),
                ("icu_labels", COLUMN_UNIQUE, ("case_id",)),
                ("kidney_injury_labels", COLUMN_UNIQUE, ("case_id",)),
                ("icu_days_measure", COLUMN_UNIQUE, ("statistic",)),
            },
            found,
        )
        for check in unique_checks():
            with self.subTest(table=check.table):
                self.assertEqual(("key unique", GUARD_KEY), (check.name, check.guard))
                self.assertEqual(check.expectation == COLUMN_UNIQUE, "column" in check.kwargs)

    def test_every_planned_expectation_is_one_that_was_read_in_the_pinned_release(self) -> None:
        for check in every_planned_check():
            with self.subTest(table=check.table, check=check.name):
                self.assertIn(check.expectation, ALLOWED_EXPECTATIONS)


class PinnedRelease(unittest.TestCase):
    def setUp(self) -> None:
        found = library()
        if found is None:
            self.skipTest("Great Expectations is installed only in the Spark image")
        self.gx: ModuleType = found

    def batch(self, rows: list[int]) -> Any:
        pandas = importlib.import_module("pandas")
        source = open_context().data_sources.add_pandas(name="keys")
        asset = source.add_dataframe_asset(name="table")
        return asset.add_batch_definition_whole_dataframe("whole").get_batch(batch_parameters={"dataframe": pandas.DataFrame({"caseid": rows})})

    def test_the_pinned_release_makes_every_planned_expectation(self) -> None:
        expectations = self.gx.expectations
        for check in every_planned_check():
            with self.subTest(table=check.table, check=check.name):
                self.assertEqual(check.expectation, type(getattr(expectations, check.expectation)(**check.kwargs)).__name__)

    def test_the_pinned_release_refuses_a_compound_unique_check_over_one_column(self) -> None:
        with self.assertRaisesRegex(ValueError, "at least two columns"):
            self.gx.expectations.ExpectCompoundColumnsToBeUnique(column_list=["caseid"])

    def test_a_repeated_key_of_one_column_fails_its_unique_check_with_the_count_of_its_rows(self) -> None:
        (check,) = [check for check in unique_checks() if check.table == "clinical_cases"]
        expectation = getattr(self.gx.expectations, check.expectation)(**check.kwargs)
        repeated = self.batch([1, 1, 2]).validate(expectation, result_format=RESULT_FORMAT)
        self.assertEqual(CheckResult(check, False, 2), result_of(read_reply(repeated), check))
        distinct = self.batch([1, 2, 3]).validate(expectation, result_format=RESULT_FORMAT)
        self.assertEqual(CheckResult(check, True, 0), result_of(read_reply(distinct), check))


if __name__ == "__main__":
    unittest.main()
