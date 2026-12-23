"""The table checks job: each loaded table is compared with its verified source, and the job prints one line that starts with ``RESULT ``.

``python -m spark.jobs.table_checks --staging <folder>``

The folder holds ``plan.json`` (written by the orchestrator, see ``spark/table_checks.py``) and the staged copies of the verified ``clinical_data.csv`` and
``lab_data.csv``. The job opens the catalog on the plan's branch **as of the plan's hash**, so it reads the tables exactly as the load step left them, and
it writes nothing: the merge is the orchestrator's step after every check passed. For each table it checks the column list, the row count, the key multiset
and the row payload against the staged file, and for the track list the pinned row count and digest. Rows are compared as multisets by Spark
(``exceptAll``), so no table or file is collected into the driver. The result of the clinical and the laboratory table holds one flag for each comparison and no
count, because both tables can reflect an outcome (see ``spark/table_checks.py``). The digest of the track list is built from the sorted rows streamed through
the driver one at a time.

The plan declares at most ``rules.STAGED_FILE_LIMIT_BYTES`` for a staged file. The job hashes a staged file a block at a time and takes its column names from
the first line of the very bytes that it hashed, at most ``HEADER_LIMIT_BYTES`` with its line end, decoded before any table is read. Spark opens the file
again by its path, so a file table has a result only while its path still names the file that was verified: the same device, inode, mode, link count, size,
modification time and change time. This is checked after the table's own checks and again for every verified file just before the one combined result is
written. Otherwise the job prints no result, whatever the checks found and whatever error they raised.

No text of a staged row reaches the job's streams, because a row of either file can hold a held-out patient's outcome:

- Before Spark reads a staged file, the pass that hashes it also reads it as a table (``spark.table_checks.supported_lines``). A file that Spark's reader
  would report a row of, or whose line or record is over ``rules.ROW_LIMIT_CHARS``, ends in the code ``csv_unsupported`` of its staged file's check, and
  Spark never opens it. A file whose header line cannot be read ends the job with exit 2 and no result line before its own table is read, whatever the
  catalog holds; the tables of the files checked before it may already have been looked up.
- Spark reads a staged file in ``PERMISSIVE`` mode with a column of its own for a malformed record (``columnNameOfCorruptRecord``), which the job drops before
  any action. A malformed row raises nothing. Its values become ``MALFORMED_ROW``, which no loaded table holds, so the row comparisons fail with their one flag.
- The job sets the log level ``OFF`` before it reads a staged file. Spark 4.1.4 logs the error of a failed task, and some errors quote the input: univocity's
  ``TextParsingException``, which no read mode catches, comes out of ``UnivocityParser.convertStream``, and ``Executor`` and ``TaskSetManager`` log it.
  ``CSVHeaderChecker`` also warns with the whole first line of a file whose header differs from the schema. ``SparkContext.setLogLevel`` sets the root logger.
  The loggers that Spark's default profile gives a level of their own (Jetty, the shell, Hive and Parquet's corrupt statistics) read no staged file.
- Any other error, one while the session starts included, ends the job with the job's row ``internal_error`` of the result
  table (``scripts/results.py``): no text of an error is shown, because the message of a Java error can quote the input.

Exit code 0: every check passed. 1: a check failed (the result line says which, and one line of the result table on standard error names each failed
check's kind, which is all that the launcher passes of a job that failed; no table, count or value is in it).
2: the plan or the settings cannot be used, a staged file changed while
the job read it, or its header line cannot be read; no result line is printed. 70: any other error; no result line is printed. Settings come from the
environment: ``NESSIE_URI``, ``WAREHOUSE_LOCATION``, ``AWS_REGION`` for an s3 warehouse and ``JOB_DEADLINE_SECONDS``.
"""

from __future__ import annotations

import argparse
import functools
import hashlib
import io
import json
import operator
import os
import re
import sys
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from scripts.held_output import describe, show
from scripts.ingestion.closed import QuietParser
from scripts.sample.candidates import INPUT_FILE_LIMIT_BYTES, open_own_file, read_own_file, read_up_to
from spark import table_checks as rules
from spark.session import build_session, start_deadline
from spark.settings import MAX_DEADLINE_SECONDS, SettingsError, number_setting
from spark.table_checks import Plan, PlanTable, RulesError, TableResult, TableSpec

JOB = "table_checks"
RESULT_PREFIX = "RESULT "
PLAN_FILE = "plan.json"
DEFAULT_JOB_DEADLINE_SECONDS = 900.0
HASH_BLOCK_BYTES = 1024 * 1024
# Far above the header line of either pinned table, and under the longest field that Python's ``csv`` reads.
HEADER_LIMIT_BYTES = 64 * 1024
LINE_END = re.compile(rb"\r\n|\r|\n")
# Names with a control character, which no published column and no published value holds.
MALFORMED_RECORD_COLUMN = "\x01malformed staged record\x01"
MALFORMED_ROW = "\x01malformed staged row\x01"


class StagedFileChanged(RuntimeError):
    """A staged file's path no longer names the file that was verified, so what Spark read may not be that file and the job has no result."""


class StagedHeaderUnreadable(RuntimeError):
    """A staged file that holds the plan's bytes has no first line, within its limit, that is UTF-8 text with column names, so the job has no result."""


@dataclass(frozen=True, slots=True)
class VerifiedStagedFile:
    """A staged file that holds the plan's bytes: its first bytes, one past ``HEADER_LIMIT_BYTES`` at most, kept from the very bytes that were hashed, that
    file's identity, and whether the same bytes read as a table that Spark's reader reports no row of."""

    head: bytes
    identity: tuple[int, ...]
    supported: bool = False


def file_identity(status: os.stat_result) -> tuple[int, ...]:
    """What stays the same while a path names one unchanged file: a write, a rename and a new name each change at least one of these."""
    return (status.st_dev, status.st_ino, status.st_mode, status.st_nlink, status.st_size, status.st_mtime_ns, status.st_ctime_ns)


def parser() -> argparse.ArgumentParser:
    command = QuietParser(prog=f"python -m spark.jobs.{JOB}", description="Check each loaded table against its verified source.")
    command.add_argument("--staging", required=True, help="the folder that holds plan.json and the staged verified files")
    return command


class HashedBlocks(io.RawIOBase):
    """The blocks of an open file as a raw stream. Each block is added to the digest as it passes, and the first bytes are kept."""

    def __init__(self, blocks: Iterator[bytes]) -> None:
        super().__init__()
        self.blocks = blocks
        self.pending = memoryview(b"")
        self.digest = hashlib.sha256()
        self.head = b""

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        if not self.pending:
            block = next(self.blocks, b"")
            self.digest.update(block)
            self.head += block[: HEADER_LIMIT_BYTES + 1 - len(self.head)]
            self.pending = memoryview(block)
        size = min(len(buffer), len(self.pending))
        buffer[:size] = self.pending[:size]
        self.pending = self.pending[size:]
        return size


def verified_staged_file(path: Path, entry: PlanTable) -> VerifiedStagedFile | None:
    """The staged file when it is a text file of its own of the plan's size and holds the plan's bytes, else None. A link, a second name, a pipe, a file of
    another size and a recording are not read. The bytes are hashed a block at a time, at most one byte past the plan's size, so no file waits whole in
    memory. The same pass keeps the first bytes and reads the rows as a table, so the file is read once."""
    try:
        with open_own_file(path, size_bytes=entry.file_size, text=True) as (descriptor, status):
            hashed = HashedBlocks(read_up_to(descriptor, entry.file_size + 1, HASH_BLOCK_BYTES))
            with io.TextIOWrapper(io.BufferedReader(hashed), encoding="utf-8-sig", newline="") as lines:
                supported = rules.supported_lines(lines)
                while hashed.read(HASH_BLOCK_BYTES):
                    pass
    except OSError:
        return None
    if hashed.digest.hexdigest() != entry.file_sha256:
        return None
    return VerifiedStagedFile(hashed.head, file_identity(status), supported)


def staged_columns(verified: VerifiedStagedFile) -> list[str]:
    """The column names of the verified file's first line, from the bytes that were hashed. Raise ``StagedHeaderUnreadable``, which holds no byte of the file,
    for a line over ``HEADER_LIMIT_BYTES`` with its line end, one that is no UTF-8 text and one with no column names or an empty one."""
    ending = LINE_END.search(verified.head)
    line = verified.head if ending is None else verified.head[: ending.end()]
    if len(line) > HEADER_LIMIT_BYTES:
        raise StagedHeaderUnreadable
    try:
        return rules.header_columns(line.decode("utf-8"))
    except UnicodeDecodeError, rules.RulesError:
        raise StagedHeaderUnreadable from None


def require_unchanged(path: Path, verified: VerifiedStagedFile) -> None:
    """Raise ``StagedFileChanged`` unless ``path`` itself, with no link followed, is still the verified file."""
    try:
        found = file_identity(os.stat(path, follow_symlinks=False))
    except OSError:
        raise StagedFileChanged from None
    if found != verified.identity:
        raise StagedFileChanged


def record_ending(verified: VerifiedStagedFile) -> str | None:
    """How the first line of the verified file ends (CRLF, LF or CR), or None for a file of one line with no ending."""
    found = LINE_END.search(verified.head)
    return None if found is None else found.group().decode("ascii")


def source_frame(session: Any, path: Path, columns: Sequence[str], ending: str | None) -> Any:
    """The staged file as string columns, a value never trimmed. A malformed row raises nothing, and each of its values is ``MALFORMED_ROW``: a read that
    fails on a row puts the row in the error that Spark logs.

    Spark reads an unquoted empty field as null whatever null text it is given, and a quoted empty field as the empty string. The file publishes both as the
    one empty value, so each null here is the empty string. When Spark finds the record ending itself, it turns a quoted CRLF into a line feed, so it is given
    ``ending``, the ending of the header line: every quoted line break then stays as the file publishes it, as the record job reads it. A row that ends
    otherwise than the header does then reads as a malformed row or as other values than the loaded table's, so the check refuses it.
    """
    from pyspark.sql import functions as F  # noqa: N812
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType([StructField(name, StringType(), True) for name in [*columns, MALFORMED_RECORD_COLUMN]])
    reader = session.read.format("csv").schema(schema)
    for option, value in {
        "header": "true",
        "mode": "PERMISSIVE",
        "columnNameOfCorruptRecord": MALFORMED_RECORD_COLUMN,
        "encoding": "UTF-8",
        "quote": '"',
        "escape": '"',
        "multiLine": "true",
        "ignoreLeadingWhiteSpace": "false",
        "ignoreTrailingWhiteSpace": "false",
        "emptyValue": "",
        **({} if ending is None else {"lineSep": ending}),
    }.items():
        reader = reader.option(option, value)
    well_formed = F.col(f"`{MALFORMED_RECORD_COLUMN}`").isNull()

    def value(name: str) -> Any:
        return F.when(well_formed, F.coalesce(F.col(f"`{name}`"), F.lit(""))).otherwise(F.lit(MALFORMED_ROW)).alias(name)

    return reader.load(f"file://{path}").select(*[value(name) for name in columns])


def table_frame(frame: Any, columns: Sequence[str], empty_form: str) -> Any:
    """The loaded table's source columns, each value as the file would hold it: the accepted form of the empty value as the empty string."""
    from pyspark.sql import functions as F  # noqa: N812

    def value(name: str) -> Any:
        column = F.col(f"`{name}`")
        other = F.lit(rules.NOT_THE_EMPTY_VALUE)
        if empty_form == "null":
            return F.when(column.isNull(), F.lit("")).when(column == "", other).otherwise(column).alias(name)
        return F.when(column.isNull(), other).otherwise(column).alias(name)

    return frame.select(*[value(name) for name in columns])


def ticked(names: Sequence[str]) -> list[str]:
    return [f"`{name}`" for name in names]


def multiset_check(result: TableResult, name: str, source: Any, table: Any) -> None:
    """Compare the two frames as multisets. The counts of the rows that each frame alone holds stay in this function: the result holds one flag, 1 when both
    counts are zero. No row and no count is shown."""
    result.add(name, rules.detail("table_compared", equal=int(source.exceptAll(table).count() == 0 and table.exceptAll(source).count() == 0)))


def compare_rows(result: TableResult, spec: TableSpec, columns: Sequence[str], source: Any, table: Any) -> None:
    """The three comparisons of a file table, in the order of its required checks: the row count, the key multiset and the row payload.

    The frames need ``select``, ``exceptAll`` and ``count`` only. The key is the spec's key columns, or the whole row when the table has none. The tables of
    the files are the sealed ones: each comparison reports one flag and the row counts are never kept in the result.
    """
    result.add("row count", rules.detail("table_compared", equal=int(source.count() == table.count())))
    keys = ticked(spec.key if spec.key else columns)
    multiset_check(result, "key multiset", source.select(*keys), table.select(*keys))
    multiset_check(result, "row payload", source, table)


def snapshot_of(session: Any, name: str) -> int | None:
    """The current snapshot ID of the table as the catalog's reference holds it, or None when the table has no snapshot."""
    loaded = session._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(session._jsparkSession, f"lake.{rules.NAMESPACE}.{name}")
    snapshot = loaded.currentSnapshot()
    return None if snapshot is None else int(snapshot.snapshotId())


def check_table(session: Any, staging: Path, plan: Plan, entry: PlanTable, verified_files: list[tuple[Path, VerifiedStagedFile]]) -> TableResult:
    """Run the required checks of one table in order and stop at the first that fails.

    Every detail is a code with its numbers: counts for the track list, and for a sealed table one flag for each comparison. A file table's checks after the
    staged file's own end in ``require_unchanged``, so neither a result nor an error of theirs stands over a staged file that changed. Each verified file
    is added to ``verified_files``, which ``main`` checks again before it writes the combined result.
    """
    spec = rules.SPEC_BY_NAME[entry.name]
    result = TableResult(entry.name, entry.snapshot_id)
    if spec.source != "file":
        return loaded_table_checks(session, plan, entry, result, None)
    path = staging / entry.file
    verified = verified_staged_file(path, entry)
    if verified is None:
        result.add("staged file", rules.detail("bytes_differ"))
        return result
    verified_files.append((path, verified))
    try:
        # A header line that cannot be read ends the job here, with no result, before the catalog is asked about the table.
        staged_columns(verified)
        if not result.add("staged file", rules.detail("ok" if verified.supported else "csv_unsupported")):
            return result
        return loaded_table_checks(session, plan, entry, result, (path, verified))
    finally:
        require_unchanged(path, verified)


def loaded_table_checks(session: Any, plan: Plan, entry: PlanTable, result: TableResult, staged: tuple[Path, VerifiedStagedFile] | None) -> TableResult:
    """The checks of the loaded table against its verified staged file, or against its pin when ``staged`` is None."""
    from pyspark.errors import AnalysisException
    from pyspark.sql import functions as F  # noqa: N812

    spec = rules.SPEC_BY_NAME[entry.name]
    try:
        current = snapshot_of(session, entry.name)
        frame = session.table(f"lake.{rules.NAMESPACE}.{entry.name}")
    except AnalysisException:
        result.add("snapshot", rules.detail("table_missing"))
        return result
    if not result.add("snapshot", rules.detail("ok" if current == entry.snapshot_id else "snapshot_differs")):
        return result
    expected = list(spec.pinned_columns) if staged is None else staged_columns(staged[1])
    found = [(field.name, field.dataType.simpleString()) for field in frame.schema.fields]
    result.columns_source = len(expected)
    result.columns_table = sum(name not in rules.CONNECTOR_COLUMNS for name, _ in found)
    if not result.add("columns", rules.column_detail(expected, found)):
        return result
    table = table_frame(frame, expected, plan.empty_form)
    if staged is not None:
        compare_rows(result, spec, expected, source_frame(session, staged[0], expected, record_ending(staged[1])), table)
        return result
    result.rows_source, result.rows_table = entry.rows, table.count()
    result.add("row count", rules.detail("row_count", source=entry.rows, table=result.rows_table))
    ambiguous = table.filter(functools.reduce(operator.or_, [F.col(f"`{name}`").rlike(rules.SEPARATOR_PATTERN) for name in expected])).count()
    if ambiguous:
        result.add("rows digest", rules.detail("separator_in_field", rows=ambiguous))
        return result
    lines = table.select(F.concat_ws("\t", *[F.col(f"`{name}`") for name in expected]).alias("line")).orderBy("line")
    result.add("rows digest", rules.digest_detail((row.line for row in lines.toLocalIterator()), entry.rows_sha256))
    return result


def main(argv: Sequence[str] | None = None) -> int:
    arguments = parser().parse_args(argv)
    staging = Path(arguments.staging)
    try:
        start_deadline(number_setting("JOB_DEADLINE_SECONDS", DEFAULT_JOB_DEADLINE_SECONDS, MAX_DEADLINE_SECONDS), JOB)
        plan = rules.parse_plan(read_own_file(staging / PLAN_FILE, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True).decode("utf-8"))
    except OSError, UnicodeDecodeError:
        return show(f"{JOB}_plan_unreadable")
    except RulesError as error:
        row = describe(error)
        return show(row if row == "table_checks_plan_table_count" else f"{JOB}_settings")
    except SettingsError:
        return show(f"{JOB}_settings")
    verified_files: list[tuple[Path, VerifiedStagedFile]] = []
    try:
        session = build_session(JOB, plan.branch, plan.branch_hash)
        try:
            # Spark 4.1.4 logs a failed task's error and warns of a header that differs, and both can quote a staged row (see the module's docstring).
            session.sparkContext.setLogLevel("OFF")
            results = [check_table(session, staging, plan, entry, verified_files) for entry in plan.tables]
        finally:
            session.stop()
        output = RESULT_PREFIX + json.dumps(rules.job_document(plan, results), sort_keys=True) + "\n"
        failed = [] if rules.job_passed(results) else rules.failed_codes(results)
        exit_code = 1 if failed else 0
        for path, verified in verified_files:
            require_unchanged(path, verified)
    except SettingsError:
        return show(f"{JOB}_settings")
    except StagedFileChanged:
        return show("table_checks_a_staged_file_changed")
    except StagedHeaderUnreadable:
        return show("table_checks_a_staged_file_s")
    except Exception:  # noqa: BLE001 - no text of the error is shown: the job's row of the table
        return show(f"{JOB}_internal_error")
    sys.stdout.write(output)
    for kind in failed:
        show(kind)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
