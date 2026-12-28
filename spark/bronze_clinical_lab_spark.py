"""The Spark side of the Bronze clinical and laboratory job: the settings of its session, the rank expression and the adapter that runs its operations.

Nothing here imports Spark. The session, ``pyspark.sql.functions``, ``Window`` and the analysis error class are passed in, so the fast tests call these
production functions with recording doubles and assert the settings, the catalog that each read goes through and the exact expressions that are built.
"""

from __future__ import annotations

import functools
import sys
import time
from collections.abc import Callable, Sequence
from typing import Any

from spark.bronze.checks import Check, CheckResult, holds, key_checks
from spark.bronze_clinical_lab import (
    BRONZE_NAMESPACE,
    GROUP_COLUMNS,
    OCCURRENCE_COLUMN,
    SOURCE_NAMESPACE,
    TABLES,
    BronzeRulesError,
)
from spark.bronze_clinical_lab_run import JOB, Row
from spark.settings import CATALOG, catalog_options

SOURCE_CATALOG = "source"
RUN_CATALOG = CATALOG
GROUP_ROWS = "group_rows"


def job_session_settings(
    *, nessie_uri: str, warehouse: str, region: str, branch: str, default_branch: str, source_hash: str, heap: str, scratch: str, branch_hash: str | None = None
) -> dict[str, str]:
    """The settings of the job's session: the catalog ``lake`` on the run branch and the catalog ``source`` on the default branch pinned to the source hash.

    With ``branch_hash`` the catalog ``lake`` is pinned to that commit of the run branch too, so a read never sees a later commit.
    """
    arguments = {"nessie_uri": nessie_uri, "warehouse": warehouse, "region": region}
    prefix = f"spark.sql.catalog.{RUN_CATALOG}"
    pinned = {f"spark.sql.catalog.{SOURCE_CATALOG}{key.removeprefix(prefix)}": value for key, value in catalog_options(**arguments, ref=default_branch).items()}
    pinned[f"spark.sql.catalog.{SOURCE_CATALOG}.ref.hash"] = source_hash
    return {
        **catalog_options(**arguments, ref=branch, ref_hash=branch_hash),
        **pinned,
        "spark.driver.memory": heap,
        "spark.executor.memory": heap,
        "spark.local.dir": scratch,
        "spark.ui.enabled": "false",
    }


def occurrences(frame: Any, functions: Any, window: Any) -> Any:
    """The laboratory rows with ``source_occurrence``: from 1 within each case, time and test name, ranked by the result as text, a missing result first."""
    ranked = window.partitionBy(*GROUP_COLUMNS).orderBy(functions.col("result").asc_nulls_first())
    return frame.withColumn(OCCURRENCE_COLUMN, functions.row_number().over(ranked))


def timed(method: Callable[..., Any]) -> Callable[..., Any]:
    """Report on stderr the seconds that an operation took, so a slow or stalled job shows where it is."""

    @functools.wraps(method)
    def wrapper(*arguments: Any, **keywords: Any) -> Any:
        started = time.monotonic()
        try:
            return method(*arguments, **keywords)
        finally:
            kind = f" {arguments[1]}" if len(arguments) > 1 and isinstance(arguments[1], str) else ""
            sys.stderr.write(f"{JOB}: {method.__name__}{kind} took {time.monotonic() - started:.1f} seconds\n")
            sys.stderr.flush()

    return wrapper


class SparkAdapter:
    """``SparkOps`` over a session that ``job_session_settings`` configured: ``lake`` is the run branch, ``source`` the default branch at the source hash.

    Every operation that runs a Spark job reports its seconds on stderr.
    """

    def __init__(
        self, session: Any, functions: Any, window: Any, analysis_error: type[Exception], column_checks: Callable[[Any, Sequence[Check]], list[CheckResult]]
    ) -> None:
        self.session = session
        self.column_checks = column_checks
        self.functions = functions
        self.window = window
        self.analysis_error = analysis_error

    def source(self, kind: str) -> Any:
        """The loaded table at the source hash, always through the ``source`` catalog and never through the run branch."""
        source_table = TABLES[kind][0]
        try:
            return self.session.table(f"{SOURCE_CATALOG}.{SOURCE_NAMESPACE}.{source_table}")
        except self.analysis_error as error:
            raise BronzeRulesError(f"the loaded table {SOURCE_NAMESPACE}.{source_table} is not at the source hash", code="source_table_missing") from error

    def expected(self, kind: str, columns: list[str]) -> Any:
        """The loaded table at the source hash as Bronze must hold it."""
        frame = self.source(kind).select(*columns)
        return occurrences(frame, self.functions, self.window) if kind == "lab" else frame

    def bronze(self, kind: str) -> Any:
        return self.session.table(f"{RUN_CATALOG}.{BRONZE_NAMESPACE}.{TABLES[kind][1]}")

    @timed
    def source_columns(self, kind: str) -> list[tuple[str, str]]:
        return [(name, column_type) for name, column_type in self.source(kind).dtypes]

    @timed
    def prepare(self) -> None:
        self.session.sql(f"CREATE NAMESPACE IF NOT EXISTS {RUN_CATALOG}.{BRONZE_NAMESPACE}")

    @timed
    def write(self, kind: str, columns: list[str]) -> None:
        target = f"{RUN_CATALOG}.{BRONZE_NAMESPACE}.{TABLES[kind][1]}"
        self.expected(kind, columns).writeTo(target).tableProperty("format-version", "2").createOrReplace()

    def bronze_columns(self, kind: str, columns: list[str]) -> list[tuple[str, str]] | None:
        return [(name, column_type) for name, column_type in self.bronze(kind).dtypes]

    @timed
    def source_count(self, kind: str, columns: list[str]) -> int:
        return int(self.expected(kind, columns).count())

    @timed
    def bronze_count(self, kind: str) -> int:
        return int(self.bronze(kind).count())

    @timed
    def difference(self, kind: str, columns: list[str]) -> tuple[int, int]:
        expected, bronze = self.expected(kind, columns), self.bronze(kind)
        return int(expected.exceptAll(bronze).count()), int(bronze.exceptAll(expected).count())

    def key_columns_hold(self, frame: Any, table: str, key: Sequence[str]) -> bool:
        """Whether every not-null check of the key columns of ``frame`` holds (``holds``)."""
        return all(holds(result) for result in self.column_checks(frame, key_checks(table, key)[:-1]))

    @timed
    def keys_not_null(self, kind: str, columns: list[str]) -> bool:
        """Whether no key column of the loaded table (``source_occurrence`` is Bronze's own) and no key column of Bronze holds a null. Both tables are
        checked."""
        key = TABLES[kind][2]
        loaded_key = tuple(name for name in key if name != OCCURRENCE_COLUMN)
        loaded = self.key_columns_hold(self.source(kind), TABLES[kind][0], loaded_key)
        return self.key_columns_hold(self.bronze(kind), TABLES[kind][1], key) and loaded

    @timed
    def key_unique(self, kind: str) -> bool:
        """Whether no two rows of Bronze share their key: the unique check over the whole key holds (``holds``)."""
        (unique,) = [check for check in key_checks(TABLES[kind][1], TABLES[kind][2]) if check.name == "key unique"]
        return holds(self.column_checks(self.bronze(kind), [unique])[0])

    @timed
    def occurrence_gaps(self) -> int:
        functions = self.functions
        groups = (
            self.bronze("lab")
            .groupBy(*GROUP_COLUMNS)
            .agg(functions.count(functions.lit(1)).alias("n"), functions.min(OCCURRENCE_COLUMN).alias("low"), functions.max(OCCURRENCE_COLUMN).alias("high"))
        )
        return int(groups.where((functions.col("low") != 1) | (functions.col("high") != functions.col("n"))).count())

    def repeated_frame(self) -> Any:
        """The Bronze laboratory rows of the groups that hold more than one row, each with its group size in ``group_rows``."""
        functions = self.functions
        sized = self.bronze("lab").withColumn(GROUP_ROWS, functions.count(functions.lit(1)).over(self.window.partitionBy(*GROUP_COLUMNS)))
        return sized.where(functions.col(GROUP_ROWS) > 1)

    @timed
    def repeated_row_count(self) -> int:
        return int(self.repeated_frame().count())

    @timed
    def repeated_rows(self, limit: int) -> list[Row]:
        """The rows of the repeated groups, at most ``limit`` and one more, collected to the driver."""
        rows = self.repeated_frame().drop(GROUP_ROWS).limit(limit + 1).collect()
        return [(row["caseid"], row["dt"], row["name"], row["result"], int(row[OCCURRENCE_COLUMN])) for row in rows]

    def close(self) -> None:
        self.session.stop()
