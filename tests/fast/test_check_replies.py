"""How a reply of the expectation library becomes a check result (``spark/bronze/quality.py``).

A count that the module cannot read (missing, a fraction, a negative number, a flag, a text or not a number) and a row count outside the bounds that were asked
for each fail the check, whatever the reply's success flag says: none of them becomes a count of zero or a pass. The library is a synthetic stand-in, so no
Spark and no Great Expectations run here.
"""

from __future__ import annotations

import os
import sys
import unittest
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from unittest import mock

from spark.bronze import quality
from spark.bronze.checks import GUARD_KEY, GUARD_STRUCTURE, Check, CheckResult, holds, verdict
from spark.silver.label_checks import ICU, column_plan
from spark.silver.label_frames import quality_flags

MISSING = object()
UNREADABLE = (MISSING, None, 0.5, 2.0, -1, True, False, float("nan"), "0")
UNIQUE = Check("clinical_cases", GUARD_KEY, "key unique", "ExpectColumnValuesToBeUnique", {"column": "caseid"})
NOT_NULL = Check("clinical_cases", GUARD_KEY, "caseid not null", "ExpectColumnValuesToNotBeNull", {"column": "caseid"})
ROWS_QUERY = Check("waveform_seconds", GUARD_STRUCTURE, "samples hold a sample", "UnexpectedRowsExpectation", {"unexpected_rows_query": "SELECT 1"})
AT_LEAST_ONE = Check("tracks", GUARD_STRUCTURE, "rows at least 1", "ExpectTableRowCountToBeBetween", {"min_value": 1})
EXACTLY_TWO = Check("icu_labels", GUARD_STRUCTURE, "rows equal the cases", "ExpectTableRowCountToBeBetween", {"min_value": 2, "max_value": 2})


def reply(success: bool, key: str, value: object) -> SimpleNamespace:
    return SimpleNamespace(success=success, result={} if value is MISSING else {key: value})


def expectation(name: str) -> Callable[..., SimpleNamespace]:
    return lambda **kwargs: SimpleNamespace(name=name, kwargs=kwargs)


def library(answer: Callable[[str], SimpleNamespace]) -> SimpleNamespace:
    """A stand-in for the expectation library: ``answer`` gives the reply to each expectation by its name."""
    batch = SimpleNamespace(validate=lambda made, *, result_format: answer(made.name))
    context = mock.Mock()
    source = context.data_sources.add_spark.return_value
    source.add_dataframe_asset.return_value.add_batch_definition_whole_dataframe.return_value.get_batch.return_value = batch
    names = (
        "ExpectColumnValuesToNotBeNull",
        "ExpectColumnValuesToBeUnique",
        "ExpectCompoundColumnsToBeUnique",
        "ExpectColumnValuesToBeInSet",
        "ExpectTableRowCountToBeBetween",
        "UnexpectedRowsExpectation",
    )
    return SimpleNamespace(expectations=SimpleNamespace(**{name: expectation(name) for name in names}), get_context=lambda **kwargs: context)


def answered(answer: Callable[[str], SimpleNamespace]) -> Any:
    return mock.patch.dict(sys.modules, {"great_expectations": library(answer)})


def result_of(check: Check, outcome: SimpleNamespace) -> CheckResult:
    with answered(lambda name: outcome), mock.patch.dict(os.environ):
        (result,) = quality.column_checks("frame", [check])
    return result


class CountsTest(unittest.TestCase):
    def test_a_reply_whose_count_cannot_be_read_fails_its_check_whatever_its_flag_says(self) -> None:
        for check, key in ((UNIQUE, "unexpected_count"), (NOT_NULL, "unexpected_count"), (ROWS_QUERY, "observed_value")):
            for value in UNREADABLE:
                for success in (True, False):
                    with self.subTest(check=check.name, value=repr(value), success=success):
                        result = result_of(check, reply(success, key, value))
                        self.assertFalse(holds(result))
                        self.assertFalse(verdict([check], [result]).passed)

    def test_a_whole_count_of_zero_or_more_is_read_as_it_is(self) -> None:
        for check, key in ((UNIQUE, "unexpected_count"), (ROWS_QUERY, "observed_value")):
            with self.subTest(check=check.name):
                self.assertEqual(CheckResult(check, True, 0), result_of(check, reply(True, key, 0)))
                self.assertEqual(CheckResult(check, False, 3), result_of(check, reply(False, key, 3)))


class RowCountsTest(unittest.TestCase):
    def test_a_planned_row_count_holds_only_when_the_reply_passed_and_its_observed_rows_are_within_the_bounds(self) -> None:
        for check, inside, outside in ((AT_LEAST_ONE, (1, 7), (0,)), (EXACTLY_TWO, (2,), (0, 1, 3))):
            for observed in inside:
                with self.subTest(check=check.name, observed=observed):
                    self.assertTrue(holds(result_of(check, reply(True, "observed_value", observed))))
                    self.assertFalse(holds(result_of(check, reply(False, "observed_value", observed))))
            for observed in outside:
                with self.subTest(check=check.name, observed=observed):
                    self.assertFalse(holds(result_of(check, reply(True, "observed_value", observed))))

    def test_a_planned_row_count_whose_observed_rows_cannot_be_read_fails(self) -> None:
        for value in UNREADABLE:
            with self.subTest(value=repr(value)):
                self.assertFalse(holds(result_of(AT_LEAST_ONE, reply(True, "observed_value", value))))

    def ask(self, function: Callable[[Any, int], bool], bound: int, outcome: SimpleNamespace) -> bool:
        with answered(lambda name: outcome), mock.patch.dict(os.environ):
            return function("frame", bound)

    def test_the_row_count_helpers_judge_the_observed_rows_as_well_as_the_flag(self) -> None:
        cases: tuple[tuple[Callable[[Any, int], bool], int, object, bool, bool], ...] = (
            (quality.row_count_is, 1, 1, True, True),
            (quality.row_count_is, 1, 0, True, False),
            (quality.row_count_is, 1, 2, True, False),
            (quality.row_count_is, 1, 1, False, False),
            (quality.row_count_at_least, 1, 4, True, True),
            (quality.row_count_at_least, 1, 0, True, False),
            (quality.row_count_at_least, 1, 4, False, False),
        )
        for function, bound, observed, success, expected in cases:
            with self.subTest(function=function.__name__, observed=observed, success=success):
                self.assertIs(expected, self.ask(function, bound, reply(success, "observed_value", observed)))

    def test_the_row_count_helpers_fail_when_the_observed_rows_cannot_be_read(self) -> None:
        for function in (quality.row_count_is, quality.row_count_at_least):
            for value in UNREADABLE:
                with self.subTest(function=function.__name__, value=repr(value)):
                    self.assertIs(False, self.ask(function, 1, reply(True, "observed_value", value)))

    def test_a_label_table_with_no_row_raises_its_not_every_case_flag_even_when_the_reply_says_it_passed(self) -> None:
        def answer(name: str) -> SimpleNamespace:
            if name == "ExpectTableRowCountToBeBetween":
                return reply(True, "observed_value", 0)
            return reply(True, "unexpected_count", 0)

        self.assertEqual({"min_value": 1, "max_value": 1}, column_plan(ICU, 1)["icu_not_every_case"][0].kwargs)
        with answered(answer), mock.patch.dict(os.environ):
            flags = quality_flags("frame", ICU, 1)
        self.assertEqual({"icu_not_every_case": 1, "icu_duplicate_key": 0, "icu_label_value": 0}, flags)


if __name__ == "__main__":
    unittest.main()
