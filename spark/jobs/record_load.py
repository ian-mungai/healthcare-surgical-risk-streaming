"""The record job: the two verified CSV copies and the track list as the three tables of ``raw_records`` on the load branch, every column a string.

``python -m spark.jobs.record_load --plan <JSON> [--landed-folder <folder>] [--track-list-file <file>]``

The controller (``scripts/ingestion/record_load.py``) starts it with the plan of ``spark/record_load.py``, which holds the order and the rules: each copy by
its exact version ID and the track list from the publisher's address, each proven by size and SHA-256 before anything is written, then one table after another
on the load branch, which must be at the recorded head. The job never writes ``main`` and never merges: the table checks read the branch, and only they merge.

The copies are read with boto3 from the plan's bucket, with the short-lived access of the records workload. For a run without a bucket, ``--landed-folder``
names a folder that holds the object versions (``casefile/folder_store.py``). ``--track-list-file`` reads the track list from a file in place of the address;
the file must be the pinned size and SHA-256 all the same.

On success it prints one line that starts with ``RESULT `` and holds the plan's run, branch and base head and this session's application ID, which Iceberg
writes on each of its commits as ``app-id``. It holds no row count, value or digest of the data: both CSV tables can reflect an outcome of a held-out patient.
A refusal writes one fixed code to standard error and nothing of the error. Exit code 0: the three tables are written. 2 (``plan_refused``,
``settings_refused``): the plan or the settings cannot be used. 3 (``source_differs``): a source cannot be read, is not the verified bytes or is not a CSV
table; nothing was written. 4 (``branch_not_at_base``): the load branch is not at the recorded head; nothing was written. 70 (``internal_error``): anything
else, with a diagnostic line that names classes and project functions only. 124 (``timeout``): the deadline. Settings come from the environment:
``NESSIE_URI``, ``WAREHOUSE_LOCATION``, ``AWS_REGION`` for an s3 warehouse and the bucket's reads, ``NESSIE_TIMEOUT_SECONDS`` and ``JOB_DEADLINE_SECONDS``.
"""

from __future__ import annotations

import argparse
import functools
import http.client
import importlib
import sys
import zlib
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from casefile.folder_store import FolderStore
from scripts.held_output import show
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.record_definitions import NAMESPACE
from scripts.ingestion.store import ObjectStore
from scripts.ingestion.track_list import TrackListPinError, pinned_track_list
from scripts.stack.nessie import REFERENCE_NOT_FOUND, NessieClient, NessieError, absent
from spark import record_load as rules
from spark.catalog import required_environment
from spark.session import build_session, start_deadline
from spark.settings import CATALOG, MAX_DEADLINE_SECONDS, MAX_NESSIE_TIMEOUT_SECONDS, SettingsError, number_setting

JOB = "record_load"
DEFAULT_NESSIE_TIMEOUT_SECONDS = 30.0
DEFAULT_JOB_DEADLINE_SECONDS = 1800.0
SOCKET_TIMEOUT_SECONDS = 60.0
# The bounds that the HTTP library sets on the lines after a reply's last chunk.
MAX_TRAILER_LINES = 100
MAX_LINE_BYTES = 65536
GZIP_WINDOW = 16 + zlib.MAX_WBITS


def parser() -> argparse.ArgumentParser:
    command = QuietParser(prog=f"python -m spark.jobs.{JOB}", description="Load the verified record sources onto the load branch.")
    command.add_argument("--plan", required=True, help="the plan of the load as JSON")
    command.add_argument("--landed-folder", help="read the copies from this folder of object versions in place of the bucket")
    command.add_argument("--track-list-file", help="read the track list from this file in place of the publisher's address")
    return command


def one_gzip_stream(body: bytes, limit: int) -> bytes:
    """The decoded bytes of a body that is exactly one whole gzip stream: its checksum and length are read and match, and nothing follows it. A stream that is
    cut off, holds more than ``limit`` and one more byte, or is followed by anything, a second member included, is an ``OSError``."""
    stream = zlib.decompressobj(GZIP_WINDOW)
    try:
        data = stream.decompress(body, limit + 1)
    except zlib.error:
        raise OSError("the reply is not the compressed file it says it is") from None
    if not stream.eof or stream.unused_data or stream.unconsumed_tail:
        raise OSError("the reply is not exactly one whole gzip stream")
    return data


class WholeChunkedResponse(http.client.HTTPResponse):
    """A reply whose end in chunks must arrive whole. The library takes the end of the connection for the empty line that ends such a reply, so a reply cut
    after the size of its last chunk passes there. Here the empty line, CR LF, must arrive, within the library's bounds on the lines before it."""

    def _read_and_discard_trailer(self) -> None:
        for _ in range(MAX_TRAILER_LINES + 1):
            line = self.fp.readline(MAX_LINE_BYTES + 1)
            if line == b"\r\n":
                return
            if len(line) > MAX_LINE_BYTES:
                break
        raise http.client.IncompleteRead(b"")


def read_url(address: str, limit: int) -> bytes:
    """What the https address holds: a plain body of at most ``limit`` and one more byte, or the decoded bytes of one whole gzip stream
    (``one_gzip_stream``). A reply that does not end within ``limit`` and one more byte, one that is not 200, a redirect included, and one in another encoding
    are an ``OSError``. So is a reply that does not arrive whole by its own framing: it must give a ``Content-Length`` and arrive to that length, or come in
    chunks up to the empty line after the last one (``WholeChunkedResponse``; a reply that is cut off before it is the HTTP library's ``HTTPException``). The
    caller holds the bytes to the pinned size and SHA-256.
    The job's own deadline bounds the whole read, and each wait on the socket has its own."""
    parts = urlsplit(address)
    if parts.scheme != "https" or not parts.hostname:
        raise OSError("the address is not an https address")
    connection = http.client.HTTPSConnection(parts.hostname, parts.port, timeout=SOCKET_TIMEOUT_SECONDS)
    connection.response_class = WholeChunkedResponse
    try:
        connection.request("GET", parts.path or "/", headers={"Accept-Encoding": "identity", "User-Agent": "record-load"})
        response = connection.getresponse()
        if response.status != http.client.OK:
            raise OSError("the address did not answer with the file")
        body = response.read(limit + 1)
        if response.read(1):
            raise OSError("the reply does not end within the length of the file asked for")
        # The library returns a body that stops short of its length without an error. ``length`` is what is still missing, and None for a reply that gives no
        # usable length, which ends where the connection closes: cut off, it looks the same as whole.
        if not response.chunked and response.length != 0:
            raise OSError("the reply did not arrive to a length that it gives")
        encoding = response.getheader("Content-Encoding", "identity").strip().lower()
        if encoding == "identity":
            return body
        if encoding != "gzip":
            raise OSError("the reply is in an encoding that was not asked for")
        return one_gzip_stream(body, limit)
    finally:
        connection.close()


def read_file(path: Path, limit: int) -> bytes:
    with path.open("rb") as handle:
        return handle.read(limit + 1)


def open_store(landed_folder: str | None, bucket: str) -> ObjectStore:
    if landed_folder:
        return FolderStore(Path(landed_folder), bucket)
    from casefile.s3_store import S3ReadStore  # boto3 is needed only when the copies are in a bucket

    return S3ReadStore(bucket, required_environment("AWS_REGION"))


def arrow_table(header: list[str], columns: list[list[str]]) -> Any:
    """The columns as an Arrow table of strings, which Spark takes as it is: it holds the file far more compactly than Python's values."""
    pyarrow = importlib.import_module("pyarrow")
    return pyarrow.table({name: pyarrow.array(column, pyarrow.string()) for name, column in zip(header, columns, strict=True)})


class SparkWriter:
    """``rules.LakeWriter`` over a session whose catalog ``lake`` is open on the load branch."""

    def __init__(self, session: Any) -> None:
        self.session = session
        self.application_id = str(session.sparkContext.applicationId)

    def prepare(self) -> None:
        self.session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}")

    def write(self, table: str, data: Any) -> None:
        self.session.createDataFrame(data).writeTo(f"{CATALOG}.{NAMESPACE}.{table}").tableProperty("format-version", "2").createOrReplace()

    def close(self) -> None:
        self.session.stop()


def open_writer(branch: str) -> SparkWriter:
    return SparkWriter(build_session(JOB, branch))


def branch_reference(client: NessieClient, name: str) -> tuple[str, str] | None:
    """The kind and hash of the reference ``name``, or None when Nessie holds none."""
    try:
        found = client.reference(name)
    except NessieError as error:
        if absent(error, REFERENCE_NOT_FOUND):
            return None
        raise
    return found.kind, found.hash


def run(arguments: argparse.Namespace, plan: rules.LoadPlan) -> str:
    start_deadline(number_setting("JOB_DEADLINE_SECONDS", DEFAULT_JOB_DEADLINE_SECONDS, MAX_DEADLINE_SECONDS), JOB)
    pin = pinned_track_list()
    client = NessieClient(
        required_environment("NESSIE_URI"), number_setting("NESSIE_TIMEOUT_SECONDS", DEFAULT_NESSIE_TIMEOUT_SECONDS, MAX_NESSIE_TIMEOUT_SECONDS)
    )
    local = arguments.track_list_file
    fetch = functools.partial(read_file, Path(local), pin.size_bytes) if local else functools.partial(read_url, pin.url, pin.size_bytes)
    return rules.load_tables(
        plan,
        store=open_store(arguments.landed_folder, plan.bucket),
        fetch_track_list=fetch,
        track_size=pin.size_bytes,
        track_sha256=pin.sha256,
        prepare_table=arrow_table,
        reference=functools.partial(branch_reference, client),
        open_writer=open_writer,
    )


def main(argv: Sequence[str] | None = None) -> int:
    arguments = parser().parse_args(argv)
    try:
        plan = rules.parse_plan(arguments.plan)
        writer = run(arguments, plan)
    except rules.SourceDiffers:
        return show(f"{JOB}_source_differs")
    except rules.BranchNotAtBase:
        return show(f"{JOB}_branch_not_at_base")
    except rules.RecordRulesError:
        return show(f"{JOB}_plan_refused")
    except SettingsError, TrackListPinError:
        return show(f"{JOB}_settings_refused")
    except Exception:  # noqa: BLE001 - no text of the error is shown: a message of Spark or of a library can hold a value of a held-out patient's rows
        return show(f"{JOB}_internal_error")
    sys.stdout.write(rules.result_line(plan, writer) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
