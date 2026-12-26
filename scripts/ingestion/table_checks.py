"""The table checks step: the order that makes a load trustworthy, the Spark job in the middle, and the merge only after every check passed.

``run_table_checks`` takes the record the load step left (its branch, the branch's hash, the manifest it loaded from and each table's snapshot ID) and does, in
this order, each step only when the one before it passed:

1. the gate (``verify_before_read``) confirms that the manifest's versions of ``clinical_data.csv`` and ``lab_data.csv`` are the current ones, before any
   payload is read;
2. the Nessie branch is still at the recorded hash and holds each table at the recorded snapshot, so the load is exactly what the record says;
3. the two verified versions are streamed into the staging folder and each is proven to be the manifest's bytes (SHA-256 and size), so the job compares with
   the verified file;
4. the Spark job (``spark/jobs/table_checks.py``, started by ``runner``) checks every table and prints its result;
5. the result is read and held to the plan: the same branch, hash, tables and snapshots, every check's verdict derived from its counts, and an exit code that
   agrees with it;
6. only when every check passed, and the branch is still at the checked hash, the default branch must be at the base head that the load record names (the head
   that the branch was made from), so a head that moved, even one that came back with the same contents, is refused and the load is rerun; then the contents
   of that head and of the branch are compared in full, each key by its name parts: every key that differs must be one of this load's tables, or a namespace
   that holds them and the default branch lacks (``output_problem``), so another changed table, or an edited or removed namespace, is never merged with the
   load, and a listing that leaves a content out is an error;
7. then a pending record is written and the branch is merged into the default branch with one request.

The catalog's history is the one source of the merge. The receipt (``table_checks.json``, saved in the run folder against the manifest's reference) takes its
merge commit and that commit's parent from the commit in the history whose last three lines are this load's, never from what was sent or answered.

A merge request is sent at most once for a load, by this step or any later run of it. A duplicate request to Nessie 0.110.1 is a no-op that its client reports
as an error, but a request that timed out can still be applied later, so the design never relies on that. Before the request a pending record is written in the
fixed state directory (``STATE_DIRECTORY``, in the volume ``dagster_data``, so it survives a restart). While it exists and the history does not hold the load,
every run ends as ``merge_outcome_open`` and sends nothing. The operator checks the history of main: if the commit is there, a run writes the receipt; if it
is not and no request can still be in flight, the operator removes the pending file by hand and the next run sends one new request. A pending record is
removed only by the load that wrote it (its branch and source hash are the load's own), and a pending record of another load of the same manifest makes
every run of this load end as ``merge_outcome_open``. The pending record also names the attempt (the run ID of its plan) whose checks justified the request:
a receipt rebuilt from the history cites the checks of its run folder only if they are that attempt's, and otherwise cites none and says so.

The one request is sent after the search of the history before it ended. If the history pages are slow, it can therefore be sent after the search's budget:
a reviewer saw 90 seconds against a budget of 70. This is an accepted limit; the request is still one request.

A run in which a check fails merges nothing and leaves the load branch for inspection. A run in which the merge request fails or times out may still have
merged, and ends as ``merge_outcome_open`` or ``merge_not_found``: the history of main is then the only record of whether it did. A rerun after a merge runs
nothing and merges nothing more. A rerun after a failed check checks again and replaces the result. Messages name no data value.

The job's own output is never kept: a refused or failed run keeps only the code of each problem kind in ``job_output.txt``. The reply of the job holds its
exit code, its standard output and the codes of the kinds of its failed checks, and the controller credits it only when the job's standard error holds
exactly one terminal row of the table whose status is the exit code, and no other line, no failed check beside a success row and a result line with its
line break (rule E9, ``scripts.reply_reader.process_reply``): any other reply is no result, and nothing is merged. A ``job_output.txt`` of any other form
(one that an earlier controller wrote from the job's output) is removed under the lock once the run folder holds this load's receipt or none, before the
run goes on, whatever it ends as; a folder refused as another load's is left untouched. A saved receipt's checks that are not a result of the current form (an
earlier format, or a count of a clinical table) are removed when the receipt is returned or rebuilt, and the receipt says so.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import math
import os
import re
import stat
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from scripts.ingestion.folder import list_files
from scripts.ingestion.gate import verify_before_read
from scripts.ingestion.manifest import ManifestRef
from scripts.ingestion.notice import FixedTextError, Refusal, RefusalCoded, describe_error
from scripts.ingestion.output_file import replace_owned_file
from scripts.ingestion.selection import pinned_release
from scripts.ingestion.store import ObjectStore
from scripts.process import TimeoutExpired
from scripts.reply_reader import Invalid, Pass, process_reply
from scripts.sample.candidates import INPUT_FILE_LIMIT_BYTES, RELEASE_FILE, read_own_file
from scripts.stack.groups import Settings, compose_arguments, rendered_environment, running_services
from scripts.stack.job_workloads import job_command, profile_of_job
from scripts.stack.limits import load_limits
from scripts.stack.nessie import CONTENT_NOT_FOUND, TOO_MANY_PAGES, NessieClient, NessieError, OtherAnswer, PageRefused, Reference, absent, log_entries
from scripts.stack.spark_slot import Running, SlotError, run_in_slot
from scripts.stack.tags import EntryRefused, entries, pinned
from spark import table_checks as rules

LOAD_RECORD_FORMAT = "load_record_2"
LEGACY_LOAD_RECORD_FORMAT = "load_record_1"
RUN_FORMAT = "table_checks_run_1"
RESULT_FILE = "table_checks.json"
PLAN_FILE = "plan.json"
RESULT_PREFIX = "RESULT "
JOB_OUTPUT_FILE = "job_output.txt"
# The codes that ``JOB_OUTPUT_FILE`` can hold (owner, Dec 8 2026): one for each way the job's reply is refused and one for each check kind that failed,
# never a number or the job's text, which can hold counts and values of a held-out patient's rows.
JOB_CODES = (Refusal.JOB_NO_RESULT, Refusal.JOB_SEVERAL_RESULTS, Refusal.JOB_RESULT_REFUSED, Refusal.JOB_EXIT_DISAGREES)
CHECK_KINDS = (*rules.FAILED_CHECK_CODES.values(), Refusal.CHECK_FAILED_MISSING)
KEPT_CODES = tuple(sorted(code.value for code in (*JOB_CODES, *CHECK_KINDS)))
# One byte past the longest file of the form, so a file that is not of the form is never read past this many bytes.
KEPT_OUTPUT_LIMIT = sum(len(code) + 1 for code in KEPT_CODES) + 1
SAVED_CHECKS_REMOVED_NOTE = (
    "the saved checks of this receipt were removed: they were not a result of the current form, which holds no count of a clinical table"
)
REBUILT_NOTE = "the checks of the run that merged this load are not in this receipt: it was rebuilt from the log of the default branch"
# One fixed directory for the lock and the pending merge record of every load: a folder of ``dagster_data``, the named volume that the code location already
# mounts at ``/opt/dagster/data``, so a pending record survives a restart of the code location. (``/run/dagster`` is a tmpfs and does not.)
STATE_DIRECTORY = Path("/opt/dagster/data/table_checks")
# The job runs as the Spark user of the Spark image, with the launcher's own group as its primary group. The staged folder is 0750 and each staged file 0640
# in that group, set by the launcher, so the job reads them and no other user does.
JOB = "table_checks"
SPARK_UID = 10100
STAGING_GID = 10001
STAGING_FOLDER_MODE = 0o750
STAGING_FILE_MODE = 0o640
BRANCH_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]*")
STAGING_DIRECTORY = "/opt/dagster/staging"
STAGING_VOLUME = "table_check_staging"
PENDING_FORMAT = "merge_pending_2"
HISTORY_PAGE_SIZE = 100
HISTORY_PAGE_LIMIT = 50
# Fixed text of a log of main that is not the log of the hash that was asked for: it names no hash of the reply.
LOG_NOT_CHAINED = "Nessie's answer for the log of the default branch is not one chain of parents from the hash that was asked for"
LOG_NOT_WHOLE = "Nessie's answer for the log of the default branch is not in the expected form: a page, an entry or a token for the next page"
TRACKED_RELEASE_FILE = RELEASE_FILE
MANIFEST_LINE_PREFIX = "records-manifest: "
SOURCE_LINE_PREFIX = "records-source: "
BRANCH_LINE_PREFIX = "records-branch: "
MANIFEST_FIELDS: Mapping[str, type] = {"bucket": str, "key": str, "version_id": str, "sha256": str}
LOAD_RECORD_FIELDS: Mapping[str, type] = {"format": str, "branch": str, "branch_hash": str, "base_hash": str, "manifest": dict, "tables": dict}
FILE_TABLES = tuple(spec.name for spec in rules.TABLES if spec.source == "file")


class TableChecksError(RefusalCoded, RuntimeError):
    """A step of the table checks cannot go on. The message names the step and never holds a value of the data, but it can name a key of the catalog, so
    a command shows only its type name and its closed code."""


class FixedTableChecksError(TableChecksError, FixedTextError):
    """A refusal of the table checks whose whole text is fixed advice: constants, the names of the fixed table list (a load record names exactly those), a
    job's exit code, a type name and the text that ``describe_error`` shows for an error. A command shows it."""


class MergeOutcomeOpen(FixedTableChecksError):
    """``merge_outcome_open``: a merge request may still be applied and is not in the history yet. Nothing is sent again, by this run or any later one. The
    text is fixed recovery advice that names the lines and the file by what they are, never by a branch, a hash or a path."""


MERGE_OPEN_ADVICE = (
    "merge_outcome_open: a merge request of this load was sent and the history of main does not hold its merge commit; this step never sends it again. "
    "Check the history of main for a commit whose last three lines name the load branch, its source hash and the manifest's SHA-256 (the load record names "
    "all three). If it is there, run the step again and it writes the receipt. If it is not there and you are sure that no request is still in flight, "
    "remove the pending merge record <manifest SHA-256>.pending.json in the state folder of the table checks: the next run then sends one new request"
)
MERGE_NOT_FOUND_ADVICE = (
    "merge_not_found: Nessie answered that the merge succeeded and the history of main holds no merge of this load; no receipt was written and the pending "
    "merge record stays. Check the history of main for a commit whose last three lines name the load branch, its source hash and the manifest's SHA-256 "
    "(the load record names all three). If it is there, run the step again and it writes the receipt; if it is not, the next run ends as "
    "merge_outcome_open and shows what to do"
)
MERGE_OPEN_OTHER_ADVICE = (
    "merge_outcome_open: the pending merge record of another load of this manifest is in the state folder of the table checks; this run leaves it as it is "
    "and sends nothing"
)


class MergeNotFound(FixedTableChecksError):
    """``merge_not_found``: Nessie answered that the merge succeeded and the history holds no commit of this load. No receipt is written."""


class SearchTimeout(TableChecksError):
    """The search of the history of the default branch ran past its deadline."""


@dataclass(frozen=True, slots=True)
class Timing:
    """The clocks and the waits of the merge step, so that a test can run them without waiting.

    Every deadline and wait uses ``clock``, which is monotonic. ``wall`` only dates the pending record, for the operator to read, and no logic depends on it.
    """

    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    wall: Callable[[], float] = time.time
    wait_seconds: float = 10.0
    poll_seconds: float = 2.0


@dataclass(frozen=True, slots=True)
class Pending:
    """A pending merge record of this load: when it was written (for the operator to read) and the run ID of the attempt whose checks justified the request."""

    started: float
    run_id: str


@dataclass(frozen=True, slots=True)
class MergeCommit:
    """The merge commit of a load as the history holds it, and its parent: the two hashes of the receipt."""

    hash: str
    parent: str


@dataclass(frozen=True, slots=True)
class LoadRecord:
    """What the load step recorded: the branch it wrote, that branch's head hash, the manifest it loaded from, each table's snapshot ID and the hash of the
    default branch that the load branch was made from, which is the only head the branch may be merged onto."""

    branch: str
    branch_hash: str
    manifest: ManifestRef
    tables: dict[str, int]
    base_hash: str

    @property
    def document(self) -> dict[str, Any]:
        return {"branch": self.branch, "branch_hash": self.branch_hash, "tables": dict(self.tables)}


@dataclass(frozen=True, slots=True)
class RunnerReply:
    """What the Spark job's process ended with: its exit code, its product (the standard output of a reply that passed) and the kinds of the checks that
    failed. The launcher drops the output of a job that failed, so a failed check is named on standard error by the line of the table of its kind. Only those
    lines are read from it, and only from a reply that ``scripts.reply_reader.process_reply`` passes or refuses (rule E9): any other reply holds the exit code
    alone, no output and no kind, so no result of it is read."""

    exit_code: int
    product: str
    failed_checks: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Outcome:
    """The result of the step: whether every check passed, whether the branch was merged, and the saved document."""

    passed: bool
    merged: bool
    document: dict[str, Any]


Runner = Callable[[Path], RunnerReply]


def reply_of(returncode: int, stdout: bytes | str, stderr: bytes | str) -> RunnerReply:
    """The reply of the job's process: every runner of the job, the controller's own and the test runners that start it through the launcher, takes it from
    here. A reply that ``process_reply`` does not pass or refuse, or a product whose last line is cut, holds the exit code alone (rule E9)."""
    verdict = process_reply(stdout, stderr, returncode)
    if isinstance(verdict, Invalid) or (isinstance(verdict, Pass) and verdict.whole_lines() is None):
        return RunnerReply(returncode, "")
    kinds = {kind.value for kind in CHECK_KINDS}
    product = verdict.product if isinstance(verdict, Pass) else ""
    return RunnerReply(returncode, product, tuple(code for code in verdict.warnings if code in kinds))


def compose_runner(
    settings: Settings,
    *,
    volume: str,
    directory: str,
    deadline_seconds: float,
    running: Running | None = None,
) -> Runner:
    """A runner that starts the job as a one-off of the Bronze service that ``scripts/stack/job_workloads.py`` names, in that service's own profile and with no
    service it depends on started. The job reads the loaded tables with the Bronze credentials, which cannot write them.

    The staging folders are subfolders of ``directory``, which this process sees and which is the Docker volume ``volume``; the job sees that volume,
    read-only, at ``/staging``. The job runs as ``SPARK_UID`` with ``STAGING_GID`` as its group, the group of the staged files. The environment of the command
    is the one the group commands use: the memory limits that ``scripts.stack.limits`` renders from the limits file, then the process's own variables. A job
    that passes its deadline is stopped by the launcher and its reply carries the exit code 124.

    The container is named ``spark_slot.SLOT_NAME``, which Docker allows once at a time on the engine, so the job holds the one Spark slot
    (``scripts/stack/spark_slot.py``) as long as its container exists: it does not start while a Spark container of any launcher is alive, and no other Spark
    job starts before this container is gone, even if this process is killed or the code location restarts. This process removes the container when the job
    ends (``run_owned``), also after a deadline or a failure; after a kill or a restart the exited container stays and is removed by hand.
    ``running`` reads the live services within the seconds it is given and defaults to the stack's own.
    """
    root = Path(directory)
    read_running = running or (lambda timeout: running_services(settings, load_limits(settings.limits_file), timeout))

    def start(staging: Path) -> RunnerReply:
        if staging.parent != root:
            raise FixedTableChecksError("the staging folder is not a folder of the staging volume, which the job could not see")

        def arguments(options: Sequence[str]) -> list[str]:
            return compose_arguments(
                settings,
                profile_of_job(JOB),
                *["run", "--no-TTY", "--no-deps", *options, "--user", f"{SPARK_UID}:{STAGING_GID}", "--volume", f"{volume}:/staging:ro"],
                *job_command(JOB, "--staging", f"/staging/{staging.name}"),
            )

        environment = rendered_environment(settings, load_limits(settings.limits_file))
        try:
            result = run_in_slot(arguments, running=read_running, deadline_seconds=deadline_seconds, env=environment)
        except SlotError as error:
            raise TableChecksError(f"the table checks do not start: {error}").coded(Refusal.TABLE_CHECKS_NOT_STARTED) from None
        except TimeoutExpired:
            return RunnerReply(124, "")
        return reply_of(result.returncode, result.stdout, result.stderr)

    return start


def closed(value: Any, fields: Mapping[str, type], what: str) -> dict[str, Any]:
    try:
        return rules.closed(value, fields, what)
    except rules.RulesError as error:
        raise FixedTableChecksError(describe_error(error)) from None


def parse_load_record(text: str) -> LoadRecord:
    """The load record from the text of the ``<run ID>.load_record.json`` file, which holds exactly its six fields.

    Refuse an unknown, missing or mistyped field, a hash that is not 64 hex digits and any table list but ours.
    """
    try:
        document = json.loads(text, object_pairs_hook=rules.reject_repeats)
    except rules.RulesError as error:
        raise FixedTableChecksError(describe_error(error)) from None
    except ValueError:
        raise FixedTableChecksError("the load record is not JSON") from None
    if isinstance(document, dict) and document.get("format") == LEGACY_LOAD_RECORD_FORMAT:
        raise FixedTableChecksError("the load record is of version 1 and names no base head: the load step makes it again from its run record")
    fields = closed(document, LOAD_RECORD_FIELDS, "the load record")
    manifest = closed(fields["manifest"], MANIFEST_FIELDS, "the load record's manifest")
    tables = fields["tables"]
    names = [spec.name for spec in rules.TABLES]
    if fields["format"] != LOAD_RECORD_FORMAT or not BRANCH_NAME.fullmatch(fields["branch"]) or fields["branch"] == "main":
        raise FixedTableChecksError("the load record has another format or names no load branch")
    if not all(rules.HASH.fullmatch(fields[name]) for name in ("branch_hash", "base_hash")) or not rules.HASH.fullmatch(manifest["sha256"]):
        raise FixedTableChecksError("the load record holds a hash that is not 64 lower-case hex digits")
    if sorted(tables) != sorted(names) or any(type(snapshot) is not int for snapshot in tables.values()):
        raise FixedTableChecksError(f"the load record must give an integer snapshot ID for exactly the tables {', '.join(names)}")
    return LoadRecord(fields["branch"], fields["branch_hash"], ManifestRef(**manifest), {name: tables[name] for name in names}, fields["base_hash"])


def manifest_line(sha256: str) -> str:
    """The last line of a merge commit's message: it names the manifest the merged load read. The load step reads it to skip a manifest main holds."""
    if rules.HASH.fullmatch(sha256) is None:
        raise FixedTableChecksError("a manifest SHA-256 is 64 lower-case hex digits")
    return f"{MANIFEST_LINE_PREFIX}{sha256}"


def source_line(sha256: str) -> str:
    """The line of a merge commit's message that names the hash of the load branch that was checked and merged."""
    if rules.HASH.fullmatch(sha256) is None:
        raise FixedTableChecksError("a source hash is 64 lower-case hex digits")
    return f"{SOURCE_LINE_PREFIX}{sha256}"


def branch_line(branch: str) -> str:
    """The line of a merge commit's message that names the load branch that was checked and merged."""
    if BRANCH_NAME.fullmatch(branch) is None:
        raise FixedTableChecksError("a load branch name is letters, digits, dots, underscores, dashes and slashes")
    return f"{BRANCH_LINE_PREFIX}{branch}"


def read_track_pin(path: Path = TRACKED_RELEASE_FILE) -> rules.TrackPin:
    """The track list's pinned row count and digest from the tracked release file, whose path is fixed in code. The default is the only caller's path."""
    try:
        return rules.track_pin(json.loads(read_own_file(path, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True).decode("utf-8")))
    except (OSError, ValueError) as error:
        raise FixedTableChecksError(f"the release file cannot be used for the track list's pin: {type(error).__name__}") from None


def table_snapshot(nessie: NessieClient, branch: str, branch_hash: str, table: str) -> int | None:
    """The snapshot ID that Nessie holds for the table on the branch at exactly that hash, or None when Nessie says the table is not there: its own whole
    refusal of status 404 that names ``CONTENT_NOT_FOUND`` (``absent``). A 404 of another code or of a body that is not whole JSON is an error.

    Any other answer must name the branch at that hash (the client's ``content``) and hold ``content.snapshotId`` as a whole number: an answer of another
    form is an error and never a missing table.
    """
    try:
        content = nessie.content(Reference("BRANCH", branch, branch_hash), f"{rules.NAMESPACE}.{table}")
    except NessieError as error:
        if absent(error, CONTENT_NOT_FOUND):
            return None
        raise
    snapshot = content.get("snapshotId")
    if type(snapshot) is not int:
        raise FixedTableChecksError("Nessie's answer for a table is not in the expected form")
    return snapshot


def confirm_load(nessie: NessieClient, record: LoadRecord) -> None:
    """The branch is at the recorded hash and holds each table at the recorded snapshot. Raise ``TableChecksError`` otherwise."""
    head = nessie.reference(record.branch)
    if head.kind != "BRANCH" or head.hash != record.branch_hash:
        raise FixedTableChecksError("the load branch has moved since the load step recorded its hash")
    for table, snapshot in record.tables.items():
        found = table_snapshot(nessie, record.branch, record.branch_hash, table)
        if found is None:
            raise FixedTableChecksError(f"the table {table} is not on the load branch at the recorded hash")
        if found != snapshot:
            raise FixedTableChecksError("the snapshot of a table at the recorded hash is not the recorded one")


@dataclass(frozen=True, slots=True)
class Staged:
    table: str
    file: str
    sha256: str
    size: int


def secure(path: Path, mode: int, gid: int) -> None:
    """Give a staged file or folder exactly ``mode`` and the group ``gid``, whatever the umask. A group the launcher cannot set stops the run."""
    os.chmod(path, mode)
    if path.stat().st_gid != gid:
        try:
            os.chown(path, -1, gid)
        except OSError:
            raise FixedTableChecksError("the staged files could not be given the group that the job reads them through") from None


def stage_verified_files(store: ObjectStore, reference: ManifestRef, staging: Path, gid: int = STAGING_GID) -> list[Staged]:
    """Stream the manifest's version of each file table into ``staging`` and prove its bytes. If anything fails, raise and leave no staged file.

    The folder is ``STAGING_FOLDER_MODE`` and each file ``STAGING_FILE_MODE`` in the group ``gid``, set here and not by the umask.
    """
    import hashlib

    source_prefix = pinned_release().source_prefix
    keys = [f"{source_prefix}{name}.csv" for name in FILE_TABLES]
    entries = verify_before_read(store, reference, keys)
    versions = {(version.key, version.version_id): version for version in store.list_versions("landing/")}
    staging.mkdir(parents=True, exist_ok=True)
    staged: list[Staged] = []
    try:
        secure(staging, STAGING_FOLDER_MODE, gid)
        for name, entry in zip(FILE_TABLES, entries, strict=True):
            version = versions.get((entry.key, entry.version_id))
            if version is None:
                raise FixedTableChecksError(f"the manifest's version of the file for {name} is no longer listed")
            digest, blocks = hashlib.sha256(), []
            for block in store.iter_version(version):
                digest.update(block)
                blocks.append(block)
            data = b"".join(blocks)
            if digest.hexdigest() != entry.sha256 or len(data) != entry.size:
                raise FixedTableChecksError(f"the bytes read for {name} are not the verified file of the manifest")
            path = staging / f"{name}.csv"
            replace_owned_file(path, data, state_root=staging, mode=STAGING_FILE_MODE)
            secure(path, STAGING_FILE_MODE, gid)
            size = len(data)
            staged.append(Staged(name, f"{name}.csv", entry.sha256, size))
    except BaseException:
        remove_staged(staging)
        raise
    return staged


def write_plan(staging: Path, document: Mapping[str, Any], gid: int) -> None:
    """Write the plan into the staging folder with the same mode and group as the staged files."""
    path = staging / PLAN_FILE
    replace_owned_file(path, json.dumps(document, indent=1) + "\n", state_root=staging, mode=STAGING_FILE_MODE)
    secure(path, STAGING_FILE_MODE, gid)


def remove_staged(staging: Path) -> None:
    """Remove what this step puts in the staging folder: the staged files, the plan and any partial file."""
    if not staging.is_dir():
        return
    for name in (*(f"{table}.csv" for table in FILE_TABLES), PLAN_FILE):
        (staging / name).unlink(missing_ok=True)
    for partial in list_files(staging, ".*"):
        partial.unlink()
    with contextlib.suppress(OSError):
        staging.rmdir()


def build_plan(record: LoadRecord, staged: list[Staged], pin: rules.TrackPin, empty_form: str, run_id: str) -> dict[str, Any]:
    by_table = {item.table: item for item in staged}
    tables: list[dict[str, Any]] = []
    for spec in rules.TABLES:
        if spec.source == "file":
            item = by_table[spec.name]
            tables.append({"name": spec.name, "snapshot_id": record.tables[spec.name], "file": item.file, "file_sha256": item.sha256, "file_size": item.size})
        else:
            tables.append({"name": spec.name, "snapshot_id": record.tables[spec.name], "rows": pin.rows, "rows_sha256": pin.sha256})
    return {
        "format": rules.PLAN_FORMAT,
        "run_id": run_id,
        "branch": record.branch,
        "branch_hash": record.branch_hash,
        "empty_form": empty_form,
        "tables": tables,
    }


def keep_output(run_folder: Path, codes: Sequence[str]) -> None:
    """Keep ``codes``, each of ``KEPT_CODES``, once each and in one order, in a private file of the run folder.

    The job's standard output and error are never kept: they can hold a count or a value of a held-out patient's rows, and the clinical tables seal both
    (the owner's decision D). No exit code and no number of lines is kept (owner, Dec 8 2026).
    """
    if not codes or any(code not in KEPT_CODES for code in codes):
        raise FixedTableChecksError("the job output file takes only the codes of its problem kinds")
    run_folder.mkdir(parents=True, exist_ok=True)
    replace_owned_file(run_folder / JOB_OUTPUT_FILE, output_text(codes), state_root=run_folder, mode=0o600)


def output_text(codes: Sequence[str]) -> str:
    """The text of ``JOB_OUTPUT_FILE`` that ``keep_output`` writes for these codes."""
    return "".join(f"{code}\n" for code in sorted(set(codes)))


def written_by_keep_output(content: bytes) -> bool:
    """True only for the exact bytes that ``keep_output`` writes for some codes of ``KEPT_CODES``: each once, in order, each ended by its line break."""
    try:
        codes = content.decode("ascii").split("\n")[:-1]
    except UnicodeDecodeError:
        return False
    return bool(codes) and all(code in KEPT_CODES for code in codes) and output_text(codes).encode() == content


def drop_unfixed_output(run_folder: Path) -> None:
    """Remove a ``job_output.txt`` that is not of the fixed form that ``keep_output`` writes, whoever wrote it: an earlier controller kept the job's own output.

    Call it under the load's lock. A file of the form stays as it is. Any other file, a link or any other kind of file but a folder is removed (a link is
    removed and never followed). A folder of that name stops the run: it is not removed.
    """
    path = run_folder / JOB_OUTPUT_FILE
    try:
        status = path.lstat()
    except FileNotFoundError:
        return
    if stat.S_ISDIR(status.st_mode):
        raise FixedTableChecksError(f"{JOB_OUTPUT_FILE} in the run folder is a folder, so this run did nothing; remove it and run again")
    if stat.S_ISREG(status.st_mode):
        with path.open("rb") as handle:
            if written_by_keep_output(handle.read(KEPT_OUTPUT_LIMIT)):
                return
    path.unlink(missing_ok=True)


def read_result(reply: RunnerReply, plan: rules.Plan, run_folder: Path) -> tuple[rules.JobResult, dict[str, Any]]:
    """The job's one result held to the plan it was run for, with pass or fail derived from its checks, and an exit code that agrees with it.

    The output must hold exactly one ``RESULT`` line. The document kept is the validated one (``JobResult.document``), never the job's own text. Every message
    here is fixed text. A refused or failed run keeps ``JOB_OUTPUT_FILE`` in the run folder: the code of each problem kind, never the output. A job that
    exited 1 with no result and named its failed checks, as the launcher gives it, is a failed check: those kinds are kept and no result is saved.
    """
    lines = [line for line in reply.product.splitlines() if line.startswith(RESULT_PREFIX)]
    if not lines and reply.exit_code == 1 and reply.failed_checks:
        keep_output(run_folder, reply.failed_checks)
        raise FixedTableChecksError(
            f"a table check failed and nothing was merged; the kinds of the checks that failed are in {JOB_OUTPUT_FILE} of the run folder"
        )
    if len(lines) != 1:
        keep_output(run_folder, [(Refusal.JOB_SEVERAL_RESULTS if lines else Refusal.JOB_NO_RESULT).value])
        what = "printed no result" if not lines else "printed more than one result"
        raise FixedTableChecksError(f"the table checks job {what}; its refusal code is in {JOB_OUTPUT_FILE} of the run folder")
    try:
        result = rules.parse_result(lines[0].removeprefix(RESULT_PREFIX), plan)
    except rules.RulesError:
        keep_output(run_folder, [Refusal.JOB_RESULT_REFUSED.value])
        raise FixedTableChecksError(
            f"the table checks job's result is not a result for this plan; its refusal code is in {JOB_OUTPUT_FILE} of the run folder"
        ) from None
    if reply.exit_code != (0 if result.passed else 1):
        keep_output(run_folder, [Refusal.JOB_EXIT_DISAGREES.value])
        raise FixedTableChecksError(
            f"the exit code of the table checks job does not agree with its result; its refusal code is in {JOB_OUTPUT_FILE} of the run folder"
        )
    if not result.passed:
        keep_output(run_folder, rules.failed_codes(result.tables))
    return result, result.document()


def lock_path(manifest_sha256: str, directory: Path = STATE_DIRECTORY) -> Path:
    """The lock file of a load: in the fixed state directory, named by the manifest's SHA-256 only, so it does not depend on where the results are kept."""
    return directory / f"{manifest_sha256}.lock"


def pending_path(manifest_sha256: str, directory: Path = STATE_DIRECTORY) -> Path:
    """The pending merge record of a load: beside its lock, named the same way."""
    return directory / f"{manifest_sha256}.pending.json"


@contextlib.contextmanager
def load_lock(manifest_sha256: str, directory: Path = STATE_DIRECTORY) -> Iterator[None]:
    """Hold the one lock of a load: a second run of the same load fails at once with a clear message. The lock ends with the process, so a crash leaves none."""
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    handle = lock_path(manifest_sha256, directory).open("w", encoding="utf-8")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise FixedTableChecksError("another run of this load holds its lock, so this run did nothing") from None
    try:
        yield
    finally:
        handle.close()


def default_branch(nessie: NessieClient) -> str:
    name = nessie.config().get("defaultBranch")
    if type(name) is not str or not name:
        raise FixedTableChecksError("Nessie names no default branch to merge into")
    return name


def has_message(entry: dict[str, Any]) -> bool:
    """Whether a log entry's ``commitMeta`` holds a text ``message``, which the merge search reads."""
    meta = entry.get("commitMeta")
    return isinstance(meta, dict) and type(meta.get("message")) is str


def merged_commit(nessie: NessieClient, record: LoadRecord, at: str, until: tuple[Callable[[], float], float] | None = None) -> MergeCommit | None:
    """The merge commit of this load in the log of the default branch, read from exactly the commit ``at``, with its parent, or None when none merged it.

    Only the final three lines of a commit's message identify a load, compared as one ordered unit: this load's ``records-branch`` line, ``records-source``
    line and ``records-manifest`` line. A commit whose last line is this load's manifest line and whose three lines are anything else is the merge of another
    load of this manifest, or one written in an older form: it is refused. The log is read newest first by the client's ``log_entries``, which checks each
    page whole, its token included, before any entry of it counts, and a log too long to read within ``HISTORY_PAGE_LIMIT`` pages is refused, never taken
    for a log with no merge. Every page must continue one chain of parents from ``at``: a log whose first commit is not ``at``, whose chain breaks on a page or
    across pages, or that is empty for a commit is refused, so a log of another head never proves or denies a merge. A call that fails stays a
    ``NessieError``. With ``until`` (a clock and a deadline on it) the whole search ends by ``SearchTimeout`` at the deadline: the clock is read before each
    entry is taken, so before each page is asked for.
    """
    wanted = [branch_line(record.branch), source_line(record.branch_hash), manifest_line(record.manifest.sha256)]
    entries = log_entries(nessie, default_branch(nessie), at, page_size=HISTORY_PAGE_SIZE, max_pages=HISTORY_PAGE_LIMIT, form=has_message)
    try:
        while True:
            if until is not None and until[0]() >= until[1]:
                raise SearchTimeout("the search of the history of main ran past its deadline")
            entry = next(entries, None)
            if entry is None:
                return None
            lines = entry["commitMeta"]["message"].split("\n")
            if lines[-1] != wanted[-1]:
                continue
            if lines[-3:] != wanted:
                raise FixedTableChecksError(
                    "main already holds a merge of another load of this manifest: another branch or source hash, or an older merge message"
                )
            return MergeCommit(entry["commitMeta"]["hash"], entry["parentCommitHash"])
    except OtherAnswer:
        raise FixedTableChecksError(LOG_NOT_CHAINED) from None
    except PageRefused as refused:
        if str(refused) == TOO_MANY_PAGES:
            raise FixedTableChecksError("the log of the default branch is too long to search for an earlier merge of this load") from None
        raise FixedTableChecksError(LOG_NOT_WHOLE) from None


def read_pending(state_directory: Path, record: LoadRecord) -> Pending | None:
    """The pending merge record of this load, or None when there is none.

    A record of another form or with a time that is not a finite number is refused. A record of another load (its branch or source hash is not this
    load's) ends this run as ``merge_outcome_open`` and is never changed by it.
    """
    path = pending_path(record.manifest.sha256, state_directory)
    if not path.is_file():
        return None
    try:
        pending = closed(
            json.loads(path.read_text(encoding="utf-8")),
            {"format": str, "manifest": str, "branch": str, "source": str, "started": float, "run_id": str},
            "the pending merge record",
        )
    except ValueError:
        raise FixedTableChecksError("the pending merge record is not JSON") from None
    if pending["format"] != PENDING_FORMAT or not math.isfinite(pending["started"]) or not rules.RUN_ID.fullmatch(pending["run_id"]):
        raise FixedTableChecksError("the pending merge record has another format, a time that is not a finite number or a run ID that is not one")
    if (pending["manifest"], pending["branch"], pending["source"]) != (record.manifest.sha256, record.branch, record.branch_hash):
        raise MergeOutcomeOpen(MERGE_OPEN_OTHER_ADVICE)
    return Pending(float(pending["started"]), pending["run_id"])


def clear_pending(state_directory: Path, record: LoadRecord) -> None:
    """Remove the pending merge record only after it is shown to be this load's. Any other record, or one that cannot be read, stays and ends the run."""
    if read_pending(state_directory, record) is not None:
        pending_path(record.manifest.sha256, state_directory).unlink(missing_ok=True)


def write_pending(state_directory: Path, record: LoadRecord, started: float, run_id: str) -> None:
    """Write the pending merge record in one step, before the merge request is sent."""
    document = {
        "format": PENDING_FORMAT,
        "manifest": record.manifest.sha256,
        "branch": record.branch,
        "source": record.branch_hash,
        "started": started,
        "run_id": run_id,
    }
    replace_owned_file(pending_path(record.manifest.sha256, state_directory), json.dumps(document, indent=2, sort_keys=True) + "\n", state_root=state_directory)


def write_result(run_folder: Path, document: Mapping[str, Any]) -> None:
    """Save the result in the run folder in one step, so a reader never sees half of it."""
    run_folder.mkdir(parents=True, exist_ok=True)
    existing = run_folder / RESULT_FILE
    if existing.is_file() and document.get("merged") is not True:
        try:
            was_merged = json.loads(existing.read_text(encoding="utf-8")).get("merged") is True
        except ValueError, AttributeError:
            was_merged = False
        if was_merged:
            raise FixedTableChecksError("the receipt of this load says merged, and a receipt that says merged is never replaced by one that says it is not")
    replace_owned_file(run_folder / RESULT_FILE, json.dumps(document, indent=2, sort_keys=True) + "\n", state_root=run_folder, mode=0o644)


def saved_result(run_folder: Path, record: LoadRecord) -> dict[str, Any] | None:
    """The result already saved for this load, or None. A result of another load in the folder is never replaced."""
    path = run_folder / RESULT_FILE
    if not path.is_file():
        return None
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
        same = document["manifest"] == asdict(record.manifest) and document["load"] == record.document
    except ValueError, KeyError, TypeError:
        same = False
    if not same:
        raise FixedTableChecksError("the run folder already holds table check results of another load")
    held: dict[str, Any] = document
    return held


def confirm_main(nessie: NessieClient, record: LoadRecord, default: str, merged: str) -> None:
    """The default branch at the merge commit holds each table at the recorded snapshot."""
    for table, snapshot in record.tables.items():
        if table_snapshot(nessie, default, merged, table) != snapshot:
            raise FixedTableChecksError(f"the default branch at the merge commit does not hold {table} at the recorded snapshot")


def main_head(nessie: NessieClient, default: str) -> str:
    """The hash of the default branch now, as a commit hash."""
    head = nessie.reference(default)
    if rules.HASH.fullmatch(head.hash) is None:
        raise FixedTableChecksError("Nessie's hash for the default branch is not a commit hash")
    return head.hash


def deadline_for(nessie: NessieClient, timing: Timing) -> tuple[Callable[[], float], float]:
    """One deadline on the monotonic clock for a search of the history: the client's own request deadline and a short wait from now."""
    return timing.clock, timing.clock() + nessie.timeout_seconds + timing.wait_seconds


def wait_for_merge(nessie: NessieClient, record: LoadRecord, default: str, timing: Timing) -> MergeCommit | None:
    """Search the history of the default branch, again and again, until one deadline has passed. Return the merge commit or None."""
    until = deadline_for(nessie, timing)
    try:
        while True:
            found = merged_commit(nessie, record, main_head(nessie, default), until)
            if found is not None or timing.clock() >= until[1]:
                return found
            timing.sleep(timing.poll_seconds)
    except SearchTimeout:
        return None


Key = tuple[str, ...]


def reference_contents(nessie: NessieClient, reference: str) -> dict[Key, str]:
    """Every content of ``reference`` (``name@hash`` of a branch) by the name parts that Nessie gave, each as its type and whole content in canonical JSON.

    The listing is the checked one of ``scripts.stack.tags.entries``: every page names that branch at that hash, or the call is a ``NessieError``. An entry
    with no name parts of text, no content type that its content agrees with or no content object is an error and never an empty content: two listings that
    both leave the content out would otherwise look equal.
    """
    name, at = pinned(reference)
    try:
        listed = entries(nessie, name, at)
    except EntryRefused as error:
        raise FixedTableChecksError("Nessie's answer for the contents is not in the expected form") from error
    return {item.key: json.dumps({"type": item.kind, "content": item.content}, sort_keys=True) for item in listed}


def parent_namespaces(keys: Iterable[Key]) -> set[Key]:
    """The namespaces that hold the tables ``keys``: every proper prefix of a table's name parts."""
    return {key[:length] for key in keys for length in range(1, len(key))}


def shown(key: Key) -> str:
    return ".".join(key)


def output_problem(base: Mapping[Key, str], branch: Mapping[Key, str], written: Iterable[Key]) -> str | None:
    """Why the change from the default branch to the load branch is not exactly the output of this load, or ``None``.

    The keys whose content differs, or that only one side holds, must be the tables that the load wrote and the namespaces that hold them and the default
    branch lacks. An edit or a removal of an existing namespace is a change like any other. A table of the load that the default branch already holds as the
    branch has it was not written by this load. The rule is the one of ``spark.publication.output_problem``, over contents given as text.
    """
    expected = set(written)
    changed = {key for key in base.keys() | branch.keys() if base.get(key) != branch.get(key)}
    created = {key for key in parent_namespaces(expected) if key not in base and key in branch}
    other = sorted(key for key in changed if key not in expected and key not in created)
    if other:
        names = ", ".join(shown(key) for key in other[:5])
        return f"the load branch changes {names} against the default branch, which this load did not write: nothing was merged"
    unchanged = sorted(key for key in expected if key not in changed)
    if unchanged:
        return f"the table {shown(unchanged[0])} is on the default branch as the load branch holds it, so this load did not write it: nothing was merged"
    return None


class StaleBaseError(FixedTableChecksError):
    """The default branch is not at the head that the load branch was made from. Nothing is saved for the load, so a fresh load can use the folder."""


def require_base(head: str, record: LoadRecord) -> None:
    """Raise ``StaleBaseError`` unless ``head``, the default branch's head, is the recorded base head of the load."""
    if head != record.base_hash:
        raise StaleBaseError(
            "the default branch is not at the recorded base head that the load branch was made from, so a merge could carry another change: rerun the load"
        )


def merge_branch(nessie: NessieClient, record: LoadRecord, state_directory: Path, timing: Timing, run_id: str) -> MergeCommit:
    """Merge the branch at the checked hash into the default branch and return the merge commit as the history holds it. A request is never sent twice.

    The request carries the recorded hash, the one Spark read, so what is merged is what was checked, and the checked base hash of the load (the head that
    ``require_base`` just confirmed) as its expected target hash: ``NessieClient.merge`` puts it in the request path ``/trees/<target>@<hash>/history/merge``
    (``scripts/stack/nessie.py``, ``merge``), so a target that moved is refused on the server. Nessie 0.110.1 can also accept an older expected hash after a
    compatible commit on the target, so that hash is a guard and not a guarantee. A branch that has moved since the checks is refused here. The pending record,
    with the run ID of the checks, is written before the request. The request is sent once: after a failure of it, whatever the failure, the history is searched
    until one deadline has passed, and a merge not found by then ends as ``merge_outcome_open`` with the pending record kept. After a success answer the merge
    commit must be in the history (``merge_not_found`` otherwise). The caller builds the receipt from the commit and its parent, never from what was sent or
    answered.

    A second request for the same source is a no-op in Nessie 0.110.1: it answers that nothing was applied, which ``NessieClient.merge`` raises as an error.
    The design does not rely on it, because a request that timed out can still be applied later: only the history says what happened.
    """
    if nessie.reference(record.branch).hash != record.branch_hash:
        raise FixedTableChecksError("the load branch moved after the checks, so what was checked is not what would be merged")
    default = default_branch(nessie)
    head = main_head(nessie, default)
    earlier = merged_commit(nessie, record, head, deadline_for(nessie, timing))
    if earlier is not None:
        confirm_main(nessie, record, default, earlier.hash)
        return earlier
    require_base(head, record)
    problem = output_problem(
        reference_contents(nessie, f"{default}@{head}"),
        reference_contents(nessie, f"{record.branch}@{record.branch_hash}"),
        ((rules.NAMESPACE, table) for table in record.tables),
    )
    if problem is not None:
        raise TableChecksError(problem).coded(Refusal.TABLE_CHECKS_OUTPUT_DIFFERS)
    message = "\n".join(
        [f"merge {record.branch}: table checks passed", "", branch_line(record.branch), source_line(record.branch_hash), manifest_line(record.manifest.sha256)]
    )
    write_pending(state_directory, record, timing.wall(), run_id)
    try:
        nessie.merge(record.branch, default, record.base_hash, message, source_hash=record.branch_hash)
    except NessieError:
        found = wait_for_merge(nessie, record, default, timing)
        if found is None:
            raise MergeOutcomeOpen(MERGE_OPEN_ADVICE) from None
        confirm_main(nessie, record, default, found.hash)
        return found
    found = merged_commit(nessie, record, main_head(nessie, default), deadline_for(nessie, timing))
    if found is None:
        raise MergeNotFound(MERGE_NOT_FOUND_ADVICE)
    confirm_main(nessie, record, default, found.hash)
    return found


def check_pin(pin: rules.TrackPin) -> None:
    """The pin is a positive row count and a SHA-256, checked before anything is staged."""
    if type(pin.rows) is not int or pin.rows <= 0 or type(pin.sha256) is not str or rules.HASH.fullmatch(pin.sha256) is None:
        raise FixedTableChecksError("the track list's pin is not a positive row count and a SHA-256")


def run_table_checks(
    *,
    store: ObjectStore,
    nessie: NessieClient,
    record: LoadRecord,
    track_pin: rules.TrackPin,
    staging: Path,
    run_folder: Path,
    runner: Runner,
    empty_form: str = rules.EMPTY_FORM,
    staging_gid: int = STAGING_GID,
    state_directory: Path = STATE_DIRECTORY,
    timing: Timing = Timing(),
) -> Outcome:
    """Run the table checks for one load in the order of the module's description. Raise ``TableChecksError`` for a step that cannot go on."""
    if empty_form not in rules.EMPTY_FORMS:
        raise FixedTableChecksError(f"the empty form must be one of {', '.join(rules.EMPTY_FORMS)}")
    check_pin(track_pin)
    with load_lock(record.manifest.sha256, state_directory):
        return run_locked(store, nessie, record, track_pin, staging, run_folder, runner, empty_form, staging_gid, state_directory, timing)


def receipt(record: LoadRecord, empty_form: str, checked: dict[str, Any] | None, *, passed: bool) -> dict[str, Any]:
    return {
        "format": RUN_FORMAT,
        "manifest": asdict(record.manifest),
        "load": record.document,
        "empty_form": empty_form,
        "passed": passed,
        "merged": False,
        "merged_into": "",
        "main_hash_before": "",
        "merged_hash": "",
        "notes": [rules.LAB_DATA_NOTE],
        "checked": checked,
    }


def record_merge(run_folder: Path, state_directory: Path, record: LoadRecord, document: dict[str, Any], default: str, commit: MergeCommit) -> Outcome:
    """Write the receipt of a merge from the commit that the history holds and its parent, then remove the pending record if it is this load's."""
    document.update(passed=True, merged=True, merged_into=default, main_hash_before=commit.parent, merged_hash=commit.hash)
    write_result(run_folder, document)
    clear_pending(state_directory, record)
    return Outcome(True, True, document)


def usable_checks(record: LoadRecord, track_pin: rules.TrackPin, held: dict[str, Any] | None) -> dict[str, Any] | None:
    """The ``checked`` of a saved receipt when it is a result of the current form for this load, read again by the rules that read the job's result, else None.

    A result of the earlier format, one with a count of a sealed table or any other form that ``parse_saved_result`` refuses gives None, so it is never
    returned again or written into a new receipt. The run ID and the empty form are the saved result's own: the attempt is matched to its pending record apart.
    """
    checked = held.get("checked") if held is not None else None
    if type(checked) is not dict:
        return None
    run_id, empty_form = checked.get("run_id"), checked.get("empty_form")
    if type(run_id) is not str or rules.RUN_ID.fullmatch(run_id) is None or empty_form not in rules.EMPTY_FORMS:
        return None
    tables = tuple(
        rules.PlanTable(
            spec.name,
            record.tables[spec.name],
            rows=track_pin.rows if spec.source == "pin" else 0,
            rows_sha256=track_pin.sha256 if spec.source == "pin" else "",
        )
        for spec in rules.TABLES
    )
    try:
        return rules.parse_saved_result(checked, rules.Plan(run_id, record.branch, record.branch_hash, empty_form, tables)).document()
    except rules.RulesError:
        return None


def attempt_evidence(record: LoadRecord, track_pin: rules.TrackPin, held: dict[str, Any] | None, pending: Pending | None) -> bool:
    """Whether the saved receipt holds passed checks of the current form and of the attempt that the pending record names: only then do they stand for the
    merge that was found."""
    checked = usable_checks(record, track_pin, held) if held is not None and held["passed"] is True else None
    return checked is not None and pending is not None and checked["run_id"] == pending.run_id


def without_old_checks(run_folder: Path, record: LoadRecord, track_pin: rules.TrackPin, held: dict[str, Any]) -> dict[str, Any]:
    """A completed receipt as it is returned: its saved checks stay when they are of the current form. Any other ``checked`` is removed, with a note, from the
    returned receipt and from the file, so a count of a sealed table of an earlier run is neither returned nor kept."""
    if held.get("checked") is None or usable_checks(record, track_pin, held) is not None:
        return held
    notes = held.get("notes")
    document = {**held, "checked": None, "notes": [*(notes if isinstance(notes, list) else []), SAVED_CHECKS_REMOVED_NOTE]}
    write_result(run_folder, document)
    return document


def run_locked(
    store: ObjectStore,
    nessie: NessieClient,
    record: LoadRecord,
    track_pin: rules.TrackPin,
    staging: Path,
    run_folder: Path,
    runner: Runner,
    empty_form: str,
    staging_gid: int,
    state_directory: Path,
    timing: Timing,
) -> Outcome:
    """Under the load's lock: the history decides.

    A receipt that says merged ends the run (and removes a pending record left over). If the history holds this load's merge commit, the receipt is written
    from it and nothing is sent. If a pending record of this load exists and the history does not hold the commit, the run ends as ``merge_outcome_open``,
    every time, until the operator removes the record. Otherwise the checks run, and a load that passed is merged by ``merge_branch``. Once the receipt is
    known to be this load's (or absent), a job output file of another form than the fixed one is removed, so no other way out of this function leaves one. A
    folder refused as another load's is left exactly as it is.
    """
    held = saved_result(run_folder, record)
    drop_unfixed_output(run_folder)
    if held is not None and held["merged"] is True:
        clear_pending(state_directory, record)
        return Outcome(True, True, without_old_checks(run_folder, record, track_pin, held))
    default = default_branch(nessie)
    pending = read_pending(state_directory, record)
    found = merged_commit(nessie, record, main_head(nessie, default), deadline_for(nessie, timing))
    if found is not None:
        confirm_main(nessie, record, default, found.hash)
        evidence = held if attempt_evidence(record, track_pin, held, pending) else None
        document = evidence if evidence is not None else receipt(record, empty_form, None, passed=True)
        if evidence is None:
            document["notes"].append(REBUILT_NOTE)
        return record_merge(run_folder, state_directory, record, document, default, found)
    if pending is not None:
        raise MergeOutcomeOpen(MERGE_OPEN_ADVICE)
    confirm_load(nessie, record)
    require_base(main_head(nessie, default), record)
    try:
        staged = stage_verified_files(store, record.manifest, staging, staging_gid)
        plan_document = build_plan(record, staged, track_pin, empty_form, uuid.uuid4().hex)
        try:
            plan = rules.parse_plan(json.dumps(plan_document))
        except rules.RulesError:
            raise FixedTableChecksError("the plan cannot be built from the inputs of this run") from None
        write_plan(staging, plan_document, staging_gid)
        reply = runner(staging)
    finally:
        remove_staged(staging)
    result, checked = read_result(reply, plan, run_folder)
    document = receipt(record, empty_form, checked, passed=result.passed)
    require_base(main_head(nessie, default), record)
    write_result(run_folder, document)
    if not result.passed:
        return Outcome(False, False, document)
    try:
        commit = merge_branch(nessie, record, state_directory, timing, result.run_id)
    except StaleBaseError:
        (run_folder / RESULT_FILE).unlink(missing_ok=True)
        raise
    return record_merge(run_folder, state_directory, record, document, default, commit)
