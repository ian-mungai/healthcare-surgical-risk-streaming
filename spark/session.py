"""The Spark session of a job: one local JVM whose memory comes from the container's limit and whose catalog is Nessie's, on one branch.

Everything that differs between hosts comes from the environment, which the Compose service sets: ``NESSIE_URI``, ``WAREHOUSE_LOCATION`` and,
for an s3 warehouse, ``AWS_REGION`` and ``AWS_ENDPOINT_URL_S3``. A job never types an address, a bucket or a memory figure.
"""

from __future__ import annotations

import importlib
import os
import threading
from collections.abc import Mapping
from typing import Any

from scripts.held_output import show_now
from spark.catalog import environment_catalog_options
from spark.result_file import release_reserved
from spark.settings import driver_memory_mib, read_memory_limit_mib

SCRATCH_FOLDER = "/scratch"
DEADLINE_EXIT_CODE = 124


def start_deadline(seconds: float, job: str) -> threading.Timer:
    """Kill the whole process when the job runs past ``seconds``. The JVM child ends with it, and so does the container. The job's row ``<job>_timeout`` of
    the result table, which holds no duration, goes at once to the real standard error (``held_output.show_now``). A part file that the job reserved for its
    result (``spark/result_file.py``) is removed first."""

    def expire() -> None:
        show_now(f"{job}_timeout")
        release_reserved()
        os._exit(DEADLINE_EXIT_CODE)

    timer = threading.Timer(seconds, expire)
    timer.daemon = True
    timer.start()
    return timer


def pinned_relation(table: str, snapshot: int | None) -> str:
    """The relation that a query reads for ``table`` at ``snapshot``. A table with no snapshot holds no row, so its read is of no row."""
    parts = ("(SELECT * FROM", table, "WHERE FALSE)") if snapshot is None else (table, "VERSION AS OF", str(snapshot))
    return " ".join(parts)


def select_all(relation: str) -> str:
    """The query of every row of ``relation``, which is a table name or a pinned relation."""
    return " ".join(("SELECT * FROM", relation))


def schema_field_ids(session: Any, table: str, snapshot: int) -> tuple[dict[str, int], dict[str, int] | None]:
    """The field ID of each column of ``table`` by its name (a nested one by its dotted path), in the current schema, which an ordinary read takes, and in the
    schema that the snapshot ``snapshot`` names, which ``VERSION AS OF`` takes, or ``None`` where it names none. ``table`` is a name that the session's catalogs
    resolve. Read from the Iceberg table that Spark's catalog loads."""
    loaded = session._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(session._jsparkSession, table)
    index = session._jvm.org.apache.iceberg.types.TypeUtil.indexByName
    named = loaded.snapshot(snapshot).schemaId()
    pinned = None if named is None else dict(index(loaded.schemas().get(named).asStruct()))
    return dict(index(loaded.schema().asStruct())), pinned


def build_session(name: str, ref: str, ref_hash: str | None = None, extra: Mapping[str, str] | None = None) -> Any:
    """A local Spark session on the Nessie reference ``ref`` (as of ``ref_hash`` when given) with the memory that the container's limit allows.

    ``extra`` adds Spark options for one job, after the catalog's and the memory's, so a job can set what only it needs (the streaming job's state store).
    PySpark is installed in the job image only, so it is imported by name here and the rest of the sources are checked without it.
    """
    SparkSession = importlib.import_module("pyspark.sql").SparkSession

    heap = f"{driver_memory_mib(read_memory_limit_mib())}m"
    options = environment_catalog_options(ref, ref_hash=ref_hash)
    builder = SparkSession.builder.appName(name).master("local[*]")
    for key, value in {
        **options,
        "spark.driver.memory": heap,
        "spark.executor.memory": heap,
        "spark.local.dir": SCRATCH_FOLDER,
        "spark.ui.enabled": "false",
        **(extra or {}),
    }.items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session
