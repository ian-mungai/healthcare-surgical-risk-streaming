"""The record tables as data: what the record load copies, where the copies are, which branch it writes and where the warehouse may be.

The load writes three tables into Iceberg on the Nessie catalog, in the namespace ``raw_records``: ``clinical_data`` and ``lab_data`` from the publisher's two
CSV tables, and ``track_list`` from the publisher's track list. The project's Spark job writes them onto the run's load branch ``load_<run ID>``, never onto
``main``, with every column a string (``spark/record_load.py``). The two CSV tables are read from the run's own read prefix of the project's bucket,
``records_input/<run ID>/``, where the Dagster step copied exactly the object versions that the passed manifest binds. The track list is read from the
publisher's address and proven by its pinned size and SHA-256.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from scripts.ingestion.landing import LANDING_PREFIX
from scripts.ingestion.notice import FixedTextError
from scripts.ingestion.selection import pinned_release

RUN_ID = re.compile(r"[a-z0-9][a-z0-9_]{0,63}")
SHA256 = re.compile(r"[0-9a-f]{64}")
BUCKET_NAME = re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]")
WAREHOUSE_PATH = re.compile(r"[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*")
NAMESPACE = "raw_records"
READ_PREFIX = "records_input/"
MAIN_BRANCH = "main"


class DefinitionError(FixedTextError, ValueError):
    """An argument of a definition is not valid: a run ID, a hash, a bucket or a path."""


@dataclass(frozen=True, slots=True)
class Table:
    """A table and where its rows come from: the source key of a CSV table in the release, or none for the track list, which has its own address."""

    name: str
    source_key: str | None


def table_key(file_name: str) -> str:
    return f"{pinned_release().source_prefix}{file_name}"


CSV_TABLES = (Table("clinical_data", table_key("clinical_data.csv")), Table("lab_data", table_key("lab_data.csv")))
TRACK_LIST = Table("track_list", None)
TABLES = (*CSV_TABLES, TRACK_LIST)
RECORD_SOURCE_KEYS = tuple(table.source_key for table in CSV_TABLES if table.source_key)


def check_run(run_id: str) -> str:
    if RUN_ID.fullmatch(run_id) is None:
        raise DefinitionError("the run ID must be lower-case letters, digits and underscores, from 1 to 64 characters")
    return run_id


def read_prefix(run_id: str) -> str:
    return f"{READ_PREFIX}{check_run(run_id)}/"


def check_sha256(sha256: str) -> str:
    if SHA256.fullmatch(sha256) is None:
        raise DefinitionError("the content hash of a read key is 64 lower case hexadecimal digits")
    return sha256


def read_key(run_id: str, table: Table, sha256: str) -> str:
    """The key of the run's copy of a CSV table, which is where the record job reads it: the run, the verified content hash and the file name.

    The hash in the key makes the key unique to its content as well as to its run, so a version at this key that is not the verified one is never a version that
    the run meant to read.
    """
    return f"{read_prefix(run_id)}{check_sha256(sha256)}/{table.name}.csv"


def branch_name(run_id: str) -> str:
    return f"load_{check_run(run_id)}"


def scratch_branch_name(run_id: str, token: str) -> str:
    """The branch that one attempt's record job writes: ``scratch_<run ID>_<8 hex>``, a name of its own for each attempt."""
    name = f"scratch_{check_run(run_id)}_{token}"
    if not is_scratch_branch(run_id, name):
        raise DefinitionError("the token of a scratch branch is 8 lower case hexadecimal digits")
    return name


def is_scratch_branch(run_id: str, name: str) -> bool:
    return re.fullmatch(rf"scratch_{re.escape(check_run(run_id))}_[0-9a-f]{{8}}", name) is not None


def check_warehouse(bucket: str, path: str) -> None:
    """The bucket is a bucket of the project, never the publisher's, and the warehouse path is relative, with no dot segment, outside the prefixes that hold
    the landed files and the read copies."""
    if BUCKET_NAME.fullmatch(bucket) is None or bucket == pinned_release().source_bucket:
        raise DefinitionError("the bucket is not a valid bucket name of the project, or it is the publisher's bucket")
    parts = path.split("/")
    if WAREHOUSE_PATH.fullmatch(path) is None or {".", ".."} & set(parts) or parts[0] in (LANDING_PREFIX.strip("/"), READ_PREFIX.strip("/")):
        raise DefinitionError("the warehouse path must be a relative path with no dot segment, outside the landing and read prefixes")
