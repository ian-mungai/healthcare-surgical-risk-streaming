"""The rules of the record job that need no Spark: its plan and its result, the verified sources, their CSV text and the order of the job.

The controller (``scripts/ingestion/record_load.py``) writes the plan: the run, the scratch branch of its attempt, the hash that the branch was made at, the
bucket and the exact object version, size and SHA-256 of each of the two CSV copies. The Spark job (``spark/jobs/record_load.py``) loads ``clinical_data``,
``lab_data`` and ``track_list`` onto that branch with ``load_tables``, in this order, each step only when the one before it passed:

1. Each copy is read by its exact version ID and must have the planned size and SHA-256.
2. The track list is read from the publisher's address and must be the pinned size and SHA-256 of the tracked release pin.
3. Each file is read as CSV text with one field for each column of its header. Every value stays the published string: an empty field is the empty
   string, and nothing is trimmed, cast or read as null. The byte order mark of a file is not part of its first column name. Python's ``csv`` module reads
   the files here and Spark's reader reads them again in the table checks, so a mistake of one reader shows as a difference.
4. The planned branch must be a branch at the planned hash, before the session opens and again right before the first write. Iceberg refuses a write through a
   catalog pinned to a hash ("You can only mutate tables/views when using a branch without a hash or timestamp."), so the catalog opens on the branch's name
   and the controller requires every commit above the planned hash to carry this job's application ID.
5. The namespace is made when the branch lacks it, and each table is made or replaced, so a run never adds rows to a table that holds rows.

The job writes only to its scratch branch, never to the load branch or ``main``, and never merges. A refusal holds fixed words, a table's name and no value,
count or column of the data: both CSV tables can reflect an outcome of a held-out patient.
"""

from __future__ import annotations

import csv
import hashlib
import http.client
import io
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from scripts.ingestion.record_definitions import BUCKET_NAME, CSV_TABLES, TABLES, DefinitionError, is_scratch_branch, read_key
from scripts.ingestion.store import NULL_VERSION_IDS, ObjectStore, ObjectVersion, StoreError
from scripts.sample.publisher import TRACK_LIST_COLUMNS
from spark import table_checks

PLAN_FORMAT = "record_load_plan_1"
RESULT_FORMAT = "record_load_result_1"
RESULT_PREFIX = "RESULT "
TABLE_NAMES = tuple(table.name for table in TABLES)
TRACK_LIST = TABLE_NAMES[-1]
# The largest of the three published files is about 31 million bytes. A plan or a download above this limit is not one of them.
SOURCE_LIMIT_BYTES = 256 * 1024 * 1024
EXIT_REFUSED = 2
EXIT_SOURCE = 3
EXIT_BRANCH = 4
EXIT_INTERNAL = 70
EXIT_DEADLINE = 124
HASH = re.compile(r"[0-9a-f]{64}")
VERSION_ID = re.compile(r"[!-~]+")
WRITER = re.compile(r"[A-Za-z0-9._-]{1,128}")
PLAN_FIELDS: Mapping[str, type] = {"format": str, "run_id": str, "branch": str, "base_hash": str, "bucket": str, "copies": list}
COPY_FIELDS: Mapping[str, type] = {"table": str, "key": str, "version_id": str, "sha256": str, "size": int}
RESULT_FIELDS: Mapping[str, type] = {"format": str, "run_id": str, "branch": str, "base_hash": str, "writer": str}


class RecordRulesError(ValueError):
    """A plan or a result is not of its form. The message names the part and never holds a value."""


class SourceDiffers(RecordRulesError):
    """A source cannot be read, is not the verified bytes or is not a CSV table. The message names the table and never holds a value of it."""


class BranchNotAtBase(RecordRulesError):
    """The load branch is not a branch at the hash that the plan names, so nothing is written."""


@dataclass(frozen=True, slots=True)
class PlanCopy:
    table: str
    key: str
    version_id: str
    sha256: str
    size: int


@dataclass(frozen=True, slots=True)
class LoadPlan:
    run_id: str
    branch: str
    base_hash: str
    bucket: str
    copies: tuple[PlanCopy, ...]


class CopiedVersion(Protocol):
    """The facts of a copy that the plan names, which ``record_copy.Copied`` holds."""

    @property
    def table(self) -> str: ...

    @property
    def key(self) -> str: ...

    @property
    def version_id(self) -> str: ...

    @property
    def sha256(self) -> str: ...

    @property
    def size(self) -> int: ...


class LakeWriter(Protocol):
    """A session on the planned branch. ``application_id`` is the ID that each of its commits carries."""

    @property
    def application_id(self) -> str: ...

    def prepare(self) -> None:
        """Make the namespace of the loaded tables when the branch lacks it."""
        ...

    def write(self, table: str, data: Any) -> None:
        """Make the table, or replace it, with exactly the rows of ``data``."""
        ...

    def close(self) -> None: ...


def plan_text(run_id: str, branch: str, base_hash: str, bucket: str, copies: Sequence[CopiedVersion]) -> str:
    """The plan of the job as the one argument that the job takes."""
    entries = [{name: getattr(copy, name) for name in COPY_FIELDS} for copy in copies]
    document = {"format": PLAN_FORMAT, "run_id": run_id, "branch": branch, "base_hash": base_hash, "bucket": bucket, "copies": entries}
    return json.dumps(document, separators=(",", ":"), sort_keys=True)


def closed_object(text: str, what: str) -> Any:
    try:
        return json.loads(text, object_pairs_hook=table_checks.reject_repeats)
    except ValueError:
        raise RecordRulesError(f"{what} is not JSON, or names a field twice") from None


def closed(value: Any, fields: Mapping[str, type], what: str) -> dict[str, Any]:
    try:
        return table_checks.closed(value, fields, what)
    except table_checks.RulesError as error:
        raise RecordRulesError(str(error)) from None


def parse_copy(entry: Any, run_id: str, position: int) -> PlanCopy:
    table = CSV_TABLES[position]
    fields = closed(entry, COPY_FIELDS, f"the plan's copy of {table.name}")
    if fields["table"] != table.name or HASH.fullmatch(fields["sha256"]) is None or not 0 < fields["size"] <= SOURCE_LIMIT_BYTES:
        raise RecordRulesError(f"the plan's copy of {table.name} is out of place, or its hash or size cannot be one of a copy")
    if VERSION_ID.fullmatch(fields["version_id"]) is None or fields["version_id"] in NULL_VERSION_IDS:
        raise RecordRulesError(f"the plan's copy of {table.name} has no version ID")
    if fields["key"] != read_key(run_id, table, fields["sha256"]):
        raise RecordRulesError(f"the plan's copy of {table.name} is not at the read key of this run, table and hash")
    return PlanCopy(**fields)


def parse_plan(text: str) -> LoadPlan:
    """The plan from the job's argument: exactly its fields, a scratch branch of the run and the two CSV copies in order, each at the read key of the run."""
    fields = closed(closed_object(text, "the plan"), PLAN_FIELDS, "the plan")
    try:
        scratch = is_scratch_branch(fields["run_id"], fields["branch"])
    except DefinitionError:
        raise RecordRulesError("the plan's run ID is not a plain name") from None
    if fields["format"] != PLAN_FORMAT or not scratch:
        raise RecordRulesError("the plan has another format or a branch that is not a scratch branch of the run")
    if HASH.fullmatch(fields["base_hash"]) is None or BUCKET_NAME.fullmatch(fields["bucket"]) is None:
        raise RecordRulesError("the plan's base hash is not 64 hex digits, or its bucket is not a bucket name")
    if len(fields["copies"]) != len(CSV_TABLES):
        raise RecordRulesError("the plan must name exactly the copies of the CSV tables")
    copies = tuple(parse_copy(entry, fields["run_id"], position) for position, entry in enumerate(fields["copies"]))
    return LoadPlan(fields["run_id"], fields["branch"], fields["base_hash"], fields["bucket"], copies)


def result_line(plan: LoadPlan, writer: str) -> str:
    """The one line that a successful job prints: the plan it ran and the application ID that its commits carry. It holds nothing of the data."""
    document = {"format": RESULT_FORMAT, "run_id": plan.run_id, "branch": plan.branch, "base_hash": plan.base_hash, "writer": writer}
    return RESULT_PREFIX + json.dumps(document, sort_keys=True)


def parse_result(stdout: str, plan: LoadPlan) -> str:
    """The writer's application ID from the one result line of ``stdout``, held to the plan. Raise ``RecordRulesError`` for any difference."""
    lines = [line for line in stdout.splitlines() if line.startswith(RESULT_PREFIX)]
    if len(lines) != 1:
        raise RecordRulesError("the job did not print exactly one result line")
    fields = closed(closed_object(lines[0].removeprefix(RESULT_PREFIX), "the result"), RESULT_FIELDS, "the result")
    named = (fields["format"], fields["run_id"], fields["branch"], fields["base_hash"])
    if named != (RESULT_FORMAT, plan.run_id, plan.branch, plan.base_hash) or WRITER.fullmatch(fields["writer"]) is None:
        raise RecordRulesError("the result is not for the plan it was run for, or names no writer")
    return str(fields["writer"])


def verified(table: str, data: bytes, size: int, sha256: str) -> bytes:
    if len(data) != size or hashlib.sha256(data).hexdigest() != sha256:
        raise SourceDiffers(f"the bytes read for {table} are not the verified file")
    return data


def copy_bytes(store: ObjectStore, copy: PlanCopy) -> bytes:
    """The bytes of exactly the planned version of the copy, proven to be the manifest's by size and SHA-256."""
    version = ObjectVersion(copy.key, copy.version_id, copy.size, "", True, False)
    try:
        data = store.get_version_bytes(version, copy.size)
    except StoreError:
        raise SourceDiffers(f"the planned version of the copy of {copy.table} cannot be read") from None
    return verified(copy.table, data, copy.size, copy.sha256)


def track_list_bytes(fetch: Callable[[], bytes], size: int, sha256: str) -> bytes:
    """The track list as ``fetch`` reads it, proven to be the pinned size and SHA-256."""
    try:
        data = fetch()
    except OSError, ValueError, http.client.HTTPException:
        raise SourceDiffers(f"the {TRACK_LIST} source cannot be read") from None
    return verified(TRACK_LIST, data, size, sha256)


def parse_table(table: str, data: bytes) -> tuple[list[str], list[list[str]]]:
    """The column names of a CSV file and the values of each column, every one the published string. A blank line is no row, as Spark's reader reads it."""
    problem = SourceDiffers(f"the {table} source is not CSV text with one field for each column of its header")
    try:
        reader = csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
        header = next(reader, [])
        if not header or not all(header) or len(set(header)) != len(header):
            raise problem
        columns: list[list[str]] = [[] for _ in header]
        for row in reader:
            if not row:
                continue
            if len(row) != len(header):
                raise problem
            for column, value in zip(columns, row, strict=True):
                column.append(value)
    except UnicodeDecodeError, csv.Error:
        raise problem from None
    return header, columns


def require_base(found: tuple[str, str] | None, plan: LoadPlan) -> None:
    """``found`` is the kind and hash of the reference of the branch's name, or None when there is none."""
    if found != ("BRANCH", plan.base_hash):
        raise BranchNotAtBase("the load branch is not a branch at the recorded head")


def load_tables[Table](
    plan: LoadPlan,
    *,
    store: ObjectStore,
    fetch_track_list: Callable[[], bytes],
    track_size: int,
    track_sha256: str,
    prepare_table: Callable[[list[str], list[list[str]]], Table],
    reference: Callable[[str], tuple[str, str] | None],
    open_writer: Callable[[str], LakeWriter],
) -> str:
    """Run the job's order of the module text and return the application ID that its commits carry.

    ``prepare_table`` turns the columns of a file into the form that the writer takes, one file at a time, so that the job does not hold the Python values of
    every file at once. ``reference`` reads the kind and hash of a reference, or None. ``open_writer`` opens a session on the branch of the plan.
    """
    tables: dict[str, Table] = {}
    for copy in plan.copies:
        tables[copy.table] = prepare_table(*parse_table(copy.table, copy_bytes(store, copy)))
    header, columns = parse_table(TRACK_LIST, track_list_bytes(fetch_track_list, track_size, track_sha256))
    if tuple(header) != TRACK_LIST_COLUMNS:
        raise SourceDiffers(f"the {TRACK_LIST} source does not have the columns of the track list")
    tables[TRACK_LIST] = prepare_table(header, columns)
    del columns
    require_base(reference(plan.branch), plan)
    writer = open_writer(plan.branch)
    try:
        require_base(reference(plan.branch), plan)
        writer.prepare()
        for table in TABLE_NAMES:
            writer.write(table, tables.pop(table))
        return writer.application_id
    finally:
        writer.close()
