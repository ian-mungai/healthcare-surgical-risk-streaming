"""The Bronze column-level checks, run in Great Expectations on the Spark tables of one Nessie hash.

``spark/bronze/checks.py`` holds the checks as data and decides the verdict. This module runs each of them as an expectation of the pinned release on the table
as the session's catalog holds it, and returns a result for each (``result_of``). The session is pinned to the hash that is checked, so a branch that moves
cannot change what is read. Great Expectations is imported when a check runs, because the image of the Spark jobs holds it and the tools environment does not.

Nothing leaves the process: the context is in memory, its usage statistics are off, no data documentation is built and no result keeps a value (the result
format asks for no unexpected values, so a result holds counts only). The tables are not persisted, so a check holds no second copy of a table in memory.
"""

from __future__ import annotations

import importlib
import itertools
import numbers
import os
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from spark.bronze.checks import NOT_FOUND, Check, CheckResult, Verdict, plan, verdict
from spark.bronze.tables import TABLES

ANALYTICS_VARIABLE = "GX_ANALYTICS_ENABLED"
RESULT_FORMAT = {"result_format": "BASIC", "partial_unexpected_count": 0}
QUERY_RESULT_KEY = "observed_value"
COUNT_KEY = "unexpected_count"
ROW_COUNT = "ExpectTableRowCountToBeBetween"
SOURCE_NUMBERS = itertools.count()


def open_context() -> Any:
    """An in-memory Great Expectations context that sends nothing anywhere."""
    os.environ[ANALYTICS_VARIABLE] = "false"
    gx = importlib.import_module("great_expectations")
    context = gx.get_context(mode="ephemeral")
    context.enable_analytics(False)
    return context


@dataclass(frozen=True, slots=True)
class Reply:
    """An expectation result as plain, checked fields (``read_reply``): ``passed`` is true only when the result's success flag was exactly ``True``;
    ``unexpected`` (``unexpected_count``) and ``observed`` (``observed_value``) are whole numbers of zero or more, or ``None`` when the result holds none."""

    passed: bool
    unexpected: int | None
    observed: int | None


def whole_count(value: object) -> int | None:
    """``value`` when it is a whole number of zero or more (an integer, never a flag), and else ``None``: a count that is missing, a fraction, negative, a
    flag, a text or not a number is no count."""
    if isinstance(value, bool) or not isinstance(value, numbers.Integral) or value < 0:
        return None
    return int(value)


def read_reply(outcome: object) -> Reply:
    """The one reader of an expectation result: every other function judges the ``Reply`` that it gives, never the result itself.

    The success flag counts only when it is exactly a ``bool``, the result body only when it is a ``dict`` and each count only through ``whole_count``. A
    missing attribute, a body that is missing or not a ``dict`` and a missing or unreadable count give a reply that did not pass or has no count. It raises
    on no shape of the result.
    """
    success = getattr(outcome, "success", None)
    body = getattr(outcome, "result", None)
    fields = body if isinstance(body, dict) else {}
    return Reply(type(success) is bool and success, whole_count(fields.get(COUNT_KEY)), whole_count(fields.get(QUERY_RESULT_KEY)))


def rows_within(reply: Reply, minimum: int | None, maximum: int | None) -> bool:
    """Whether a row-count reply passed and the rows that it observed are within ``minimum`` and ``maximum`` (a bound that is ``None`` is open). A reply with
    no observed rows is within no bounds."""
    rows = reply.observed
    if not reply.passed or rows is None:
        return False
    return (minimum is None or rows >= minimum) and (maximum is None or rows <= maximum)


def result_of(reply: Reply, check: Check) -> CheckResult:
    """The result of ``check`` from its reply (``read_reply``). A row-count check holds only when its observed rows are within its bounds (``rows_within``)
    and its count is a flag (0 or 1), never the rows. Any other check carries the count that it reads (``observed`` for ``UnexpectedRowsExpectation``, else
    ``unexpected``). A reply with no such count fails the check with the count ``NOT_FOUND``, whatever its success flag says."""
    if check.expectation == ROW_COUNT:
        if reply.observed is None:
            return CheckResult(check, False, NOT_FOUND)
        within = rows_within(reply, check.kwargs.get("min_value"), check.kwargs.get("max_value"))
        return CheckResult(check, within, 0 if within else 1)
    count = reply.observed if check.expectation == "UnexpectedRowsExpectation" else reply.unexpected
    if count is None:
        return CheckResult(check, False, NOT_FOUND)
    return CheckResult(check, reply.passed, count)


def column_checks(frame: Any, checks: Sequence[Check], context: Any | None = None) -> list[CheckResult]:
    """Run ``checks`` in Great Expectations on one Spark table ``frame`` and return a result for each, in order.

    A check whose result the module cannot read fails and never passes (``result_of``).
    """
    gx = importlib.import_module("great_expectations")
    context = context if context is not None else open_context()
    source = context.data_sources.add_spark(name=f"bronze_{next(SOURCE_NUMBERS)}", persist=False)
    asset = source.add_dataframe_asset(name="table")
    batch = asset.add_batch_definition_whole_dataframe("whole").get_batch(batch_parameters={"dataframe": frame})
    results: list[CheckResult] = []
    for check in checks:
        expectation = getattr(gx.expectations, check.expectation)(**check.kwargs)
        outcome = batch.validate(expectation, result_format=RESULT_FORMAT)
        results.append(result_of(read_reply(outcome), check))
    return results


def whole_batch(frame: Any, prefix: str, context: Any | None) -> Any:
    """The whole Spark table ``frame`` as one batch of an in-memory context, for an expectation on the table."""
    context = context if context is not None else open_context()
    source = context.data_sources.add_spark(name=f"{prefix}_{next(SOURCE_NUMBERS)}", persist=False)
    asset = source.add_dataframe_asset(name="table")
    return asset.add_batch_definition_whole_dataframe("whole").get_batch(batch_parameters={"dataframe": frame})


def row_count_is(frame: Any, expected: int, context: Any | None = None) -> bool:
    """Whether the Spark table ``frame`` has exactly ``expected`` rows: Great Expectations' row-count expectation passed and the rows that it observed are
    ``expected`` (``rows_within``). It returns no count."""
    gx = importlib.import_module("great_expectations")
    expectation = gx.expectations.ExpectTableRowCountToBeBetween(min_value=expected, max_value=expected)
    return rows_within(read_reply(whole_batch(frame, "rows", context).validate(expectation, result_format=RESULT_FORMAT)), expected, expected)


def row_count_at_least(frame: Any, minimum: int, context: Any | None = None) -> bool:
    """Whether the Spark table ``frame`` has at least ``minimum`` rows: Great Expectations' row-count expectation passed and the rows that it observed are
    at least ``minimum`` (``rows_within``). It returns no count."""
    gx = importlib.import_module("great_expectations")
    expectation = gx.expectations.ExpectTableRowCountToBeBetween(min_value=minimum)
    return rows_within(read_reply(whole_batch(frame, "rows", context).validate(expectation, result_format=RESULT_FORMAT)), minimum, None)


def run_checks(session: Any, checks: list[Check] | None = None) -> Verdict:
    """Run ``checks`` (the whole plan when none are given) on the Bronze tables that the session's catalog reads, and return their verdict.

    A table that the catalog does not hold fails all of its checks (their count is ``-1`` and they have no result), so it is a failed verdict and not an error.
    """
    wanted = plan() if checks is None else checks
    context = open_context()
    results: list[CheckResult] = []
    for table in TABLES:
        mine = [check for check in wanted if check.table == table.name]
        if mine and session.catalog.tableExists(table.full_name):
            results += column_checks(session.table(table.full_name), mine, context)
    return verdict(wanted, results)
