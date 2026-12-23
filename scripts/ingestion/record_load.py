"""The record load: the project's Spark job writes the three record tables onto one Nessie load branch, in a fixed order, and the record of what it loaded.

The order is the contract, and each step stops the load before the next one starts. From the first read of the run's state to the end of its cleanup, one
kernel lock of the run (``run_lock``) is held, so the command line and Dagster cannot run one run at once:

1. The gate (``verify_before_read``) confirms the manifest and that each CSV table's current landed version is the bound one. A failed or missing check (no
   manifest), a missing version and a substituted version are refused here, before anything is copied, started or branched.
2. A run that has its record is finished: its load branch must still be at the recorded head with the recorded snapshots. A scratch branch and the copy
   versions that its state file still names are removed, and the call returns the record and changes nothing else. A run ID that was loaded from another
   manifest is refused. A record of the Airbyte release, which also names a sync job of each table and the connectors, is read in the same way.
3. A run with a state file of the Airbyte release and no record is an unfinished load of that release. It is refused with the fixed message
   ``UNFINISHED_AIRBYTE_LOAD``, which names the README section that says how to retire it, before the catalog is asked anything and before any change.
4. The same manifest on another run: when any commit on the default branch carries the line ``records-manifest: <SHA-256>`` (the convention below) for this
   manifest, the earlier run's record is returned and nothing is copied, started or branched. A history that is longer than the scan and does not hold the
   line cannot prove that the manifest is new, so the load is refused (``cannot establish absence``).
5. Everything that the run would touch and may not own is found first, before any copy or branch change, and nothing is deleted: a reference of the load
   branch's name, or of a recorded scratch branch's name, is refused unless it is a branch (its kind is read, so a tag is refused), the state file names it and
   its history holds the hash that it was made at; and the one Spark slot must be free, so no Spark job of this host runs. A version at a read key that the
   state file does not name is refused by the copy's first look, before any copy.
6. The exact-version copy of the two CSV tables (``record_copy``) to ``records_input/<run ID>/<SHA-256>/<table>.csv``. A copy whose hash differs fails here.
7. The leftovers of an unfinished try that the first look found are deleted, each at exactly the head that was read then (Nessie refuses a branch that moved),
   and their state entries are cleared. The load branch ``load_<run ID>`` is made at the head of main, and then a scratch branch of this attempt,
   ``scratch_<run ID>_<8 hex>``, at the same hash. Each new record (the name and the hash it is made at; the kind is always a branch) is written to the state
   file before its branch is made, so a stop at any point leaves either nothing to own or a branch that is recorded.
8. The copies are confirmed again and the Spark job (``spark/jobs/record_load.py``) is started in the one Spark slot with a plan that names the scratch branch,
   the hash it was made at and each copy by its exact version, size and SHA-256. The job reads and proves every source before it writes, refuses a branch that
   is not at that hash, and writes ``clinical_data``, ``lab_data`` and ``track_list``, each made or replaced, so a retry adds no row. A job that ends in any
   way but success (a refusal, an error, its deadline), that cannot start, or that prints no result for this plan fails the load: nothing is recorded as
   finished, the load branch stays at its base and the scratch branch stays recorded, for the next try to delete.
9. After the job every read key must hold exactly the one version that the run wrote, current or not (``copy_changed`` otherwise).
10. The scratch branch's head must have moved, and every commit above the hash that it was made at must carry the application ID of this job, which Iceberg
    writes on each of its commits: a commit of another writer, before, between or after the job's, or a branch that no longer reaches that hash, is refused.
    This stands for pinning the job to the hash, which Iceberg refuses for a write.
11. Every table must have a new snapshot on the scratch branch (the snapshot -1 is none), and the head must not move while it and the snapshots are read.
12. The load branch is assigned to exactly that checked head of the scratch branch, on the condition that the load branch is still at the hash it was made at.
    A load branch that moved is not assigned. A commit that reaches the scratch branch after the check is not part of the assigned hash. A job of an earlier
    attempt writes to that attempt's own scratch branch, so it reaches neither this attempt's branch nor the load branch.
13. The record (``<run ID>.json``) is written once and whole: the load branch, its head before and after, each table's snapshot, the manifest and the copies.
    Then the scratch branch is deleted, and the versions that the state file names are deleted by key and version ID. A load that fails keeps its copies for
    inspection. A removal that fails leaves the record, and a second call removes what is left.

The load never merges. The table checks run on the branch, and the merge follows only when they pass.

The convention that the merge step follows: the message of the merge commit on the default branch holds one line ``records-manifest: <SHA-256 of the manifest
that the load read>``, 64 lower case hex digits, as the load's record names it (``manifest_sha256``).
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import re
import secrets
from collections.abc import Iterator, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Protocol

from scripts.ingestion.check import CheckedFile
from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.folder import list_files
from scripts.ingestion.gate import verify_before_read
from scripts.ingestion.manifest import ManifestRef
from scripts.ingestion.notice import Code, FixedTextError, RefusalCoded, describe_error
from scripts.ingestion.output_file import replace_owned_file, write_new_file
from scripts.ingestion.record_copy import (
    Copied,
    CopyError,
    CopyingStore,
    confirm_copies,
    copy_bound_versions,
    remove_copies,
    verify_read_keys,
)
from scripts.ingestion.record_definitions import MAIN_BRANCH, RECORD_SOURCE_KEYS, TABLES, branch_name, read_prefix, scratch_branch_name
from scripts.ingestion.record_state import OtherStoreError, RunState
from scripts.ingestion.store import StoreError
from spark import record_load as job_rules

LOAD_RECORD_FORMAT = "load_record_2"
LEGACY_LOAD_RECORD_FORMAT = "load_record_1"
LOAD_RECORD_FILE = "{run_id}.load_record.json"
OWN_FIELDS = ("run_id", "manifest_sha256", "base_hash", "head_hash", "snapshots", "copies")
LOAD_RECORD_FIELDS = ("format", "branch", "branch_hash", "base_hash", "manifest", "tables")
RECORD_FIELDS = (*OWN_FIELDS, *(name for name in LOAD_RECORD_FIELDS if name not in OWN_FIELDS))
AIRBYTE_RECORD_FIELDS = ("jobs", "connectors")
UNFINISHED_AIRBYTE_LOAD = (
    "this run is an unfinished record load of the earlier Airbyte release, which this release does not continue: retire it as the README section"
    " 'Retire an unfinished Airbyte record load' says, then load with a new run ID"
)
COPY_FIELDS = ("table", "source_key", "key", "version_id", "sha256", "size")
SHA256_TEXT = re.compile(r"[0-9a-f]{64}")
MANIFEST_LINE = re.compile(r"^records-manifest: ([0-9a-f]{64})$", re.MULTILINE)
# What each exit code of the job means (``spark/jobs/record_load.py``). Any other code gets fixed text that names no number.
JOB_ENDS = {
    job_rules.EXIT_REFUSED: "refused its plan or its settings",
    job_rules.EXIT_SOURCE: "found that a source is not the verified bytes",
    job_rules.EXIT_BRANCH: "found the load branch not at the recorded head",
    job_rules.EXIT_INTERNAL: "failed with an internal error",
    job_rules.EXIT_DEADLINE: "did not end within its deadline",
}


class LoadError(RefusalCoded, RuntimeError):
    """The load cannot go on or did not give the tables it should. A command shows only its type name and the closed code that a raise gives it."""


class FixedLoadError(LoadError, FixedTextError):
    """A load refusal whose whole text is fixed advice: it says which branch by its role, never by its name, and names a table of the fixed list, a known
    end of the job or the text that ``describe_error`` shows for an error that it wraps. A command shows it."""


class BranchExists(FixedLoadError):
    """The branch could not be made because the name is taken."""


class BranchMoved(FixedLoadError):
    """The branch is no longer at the head that the caller read, so it was not deleted."""


BRANCH_KIND = "BRANCH"


@dataclass(frozen=True, slots=True)
class RefState:
    """What the catalog says a reference is: its kind (``BRANCH``, ``TAG``) and the hash it points to."""

    kind: str
    hash: str


class Catalog(Protocol):
    def head(self, branch: str) -> str: ...

    def reference(self, name: str) -> RefState | None:
        """The kind and hash of the reference of this name, or None when there is none."""
        ...

    def has_recorded_manifest(self, sha256: str) -> bool:
        """Whether any commit of the default branch's history carries the ``records-manifest`` line for this manifest. Raise ``LoadError`` when the history is
        longer than the scan and the line was not found: absence cannot then be established."""
        ...

    def descends_from(self, branch: str, ancestor: str) -> bool:
        """Whether the commit ``ancestor`` is the head of the branch or in its history. Raise ``LoadError`` when that cannot be established."""
        ...

    def create_branch(self, branch: str, at: str) -> str:
        """Create the branch at exactly the hash ``at`` of main and return that hash. Raise ``BranchExists`` when the name is taken."""
        ...

    def delete_branch(self, branch: str, head: str) -> None:
        """Delete the branch when it is still at ``head``. Raise ``BranchMoved`` when it is at another hash. A branch that is gone is not an error."""
        ...

    def assign_branch(self, branch: str, expected_head: str, source: str, source_head: str) -> None:
        """Point the branch at exactly the commit ``source_head`` of the branch ``source`` while it is still at ``expected_head``. Raise ``BranchMoved`` when
        it is at another hash, and nothing is changed then."""
        ...

    def written_only_by(self, branch: str, head: str, base: str, writer: str) -> bool:
        """Whether the branch's history starts at ``head``, reaches ``base`` and each commit above ``base`` carries the application ID ``writer``. Raise
        ``LoadError`` when that cannot be established."""
        ...

    def snapshot_ids(self, branch: str) -> dict[str, int]:
        """The snapshot of each table of the raw namespace on the branch, by table name. A table with no snapshot is not listed."""
        ...


@dataclass(frozen=True, slots=True)
class JobReply:
    """What the record job's process ended with: its exit code and its product, which is empty unless ``scripts.reply_reader.process_reply`` passed its reply
    (rule E9)."""

    exit_code: int
    product: str


class RecordJob(Protocol):
    def require_idle(self) -> None:
        """Raise ``LoadError`` while a Spark job could run: the one Spark slot is held or a Spark service is alive."""
        ...

    def run(self, plan: str) -> JobReply:
        """Run the record job with the plan, within its deadline. Raise ``LoadError`` when it cannot start or its container cannot be ended."""
        ...


@dataclass(frozen=True, slots=True)
class LoadResult:
    run_id: str
    manifest: ManifestRef
    branch: str
    base_hash: str
    head_hash: str
    snapshots: dict[str, int]
    copies: tuple[Copied, ...]
    jobs: dict[str, int] | None = None
    connectors: tuple[str, ...] | None = None

    @property
    def manifest_sha256(self) -> str:
        return self.manifest.sha256

    def load_record(self) -> dict[str, Any]:
        """The six fields that the table checks read as ``load_record_2``: format, branch, branch head, base head, manifest, snapshots."""
        return {
            "format": LOAD_RECORD_FORMAT,
            "branch": self.branch,
            "branch_hash": self.head_hash,
            "base_hash": self.base_hash,
            "manifest": asdict(self.manifest),
            "tables": dict(self.snapshots),
        }

    def to_json(self) -> str:
        """The run record: this tool's own fields beside the five of ``load_record``."""
        document = {
            "run_id": self.run_id,
            "manifest_sha256": self.manifest.sha256,
            "base_hash": self.base_hash,
            "head_hash": self.head_hash,
            "snapshots": dict(self.snapshots),
            "copies": [asdict(copy) for copy in self.copies],
            **({} if self.jobs is None or self.connectors is None else {"jobs": dict(self.jobs), "connectors": list(self.connectors)}),
            **self.load_record(),
        }
        return json.dumps(document, indent=2, sort_keys=True) + "\n"

    def load_record_json(self) -> str:
        """Exactly the six fields and no other, because the table checks' parser refuses a record with any other field."""
        return json.dumps(self.load_record(), indent=2, sort_keys=True) + "\n"

    @classmethod
    def from_json(cls, text: str) -> LoadResult:
        try:
            document = json.loads(text)
            if isinstance(document, dict) and document.get("format") == LEGACY_LOAD_RECORD_FORMAT:
                document = {**document, "format": LOAD_RECORD_FORMAT}
            if not isinstance(document, dict) or set(document) not in (set(RECORD_FIELDS), {*RECORD_FIELDS, *AIRBYTE_RECORD_FIELDS}):
                raise ValueError
            jobs, connectors = airbyte_facts(document) if "jobs" in document else (None, None)
            copies = tuple(Copied(**entry) for entry in document["copies"] if set(entry) == set(COPY_FIELDS))
            snapshots = document["snapshots"]
            if len(copies) != len(document["copies"]) or not all(isinstance(value, int) for value in snapshots.values()):
                raise ValueError
            result = cls(
                str(document["run_id"]),
                ManifestRef(**document["manifest"]),
                str(document["branch"]),
                str(document["base_hash"]),
                str(document["head_hash"]),
                dict(snapshots),
                copies,
                jobs,
                connectors,
            )
            if json.loads(result.to_json()) != document:
                raise ValueError
            return result
        except ValueError, TypeError, AttributeError:
            raise FixedLoadError("the record of this run is not a record of this form") from None


def airbyte_facts(document: dict[str, Any]) -> tuple[dict[str, int], tuple[str, ...]]:
    """The jobs and the connectors of a record of the Airbyte release, which a finished load holds for exactly the three tables. Raise ``ValueError``."""
    jobs, connectors = document["jobs"], document["connectors"]
    if type(jobs) is not dict or set(jobs) != {table.name for table in TABLES} or not all(type(job) is int for job in jobs.values()):
        raise ValueError
    if type(connectors) is not list or not connectors or not all(type(image) is str and image for image in connectors):
        raise ValueError
    return dict(jobs), tuple(connectors)


def manifest_line(sha256: str) -> str:
    """The line that a merge commit's message holds to say which manifest the merged load read. Raise ``ValueError`` unless it is 64 lower case hex digits."""
    if SHA256_TEXT.fullmatch(sha256) is None:
        raise ValueError("a manifest SHA-256 is 64 lower case hexadecimal digits")
    return f"records-manifest: {sha256}"


def recorded_manifest(message: str) -> str | None:
    """The manifest SHA-256 that a commit message records, or None when it has no well-formed line."""
    found = MANIFEST_LINE.search(message)
    return found.group(1) if found else None


def record_path(record_dir: Path, run_id: str) -> Path:
    return record_dir / f"{run_id}.json"


def read_record(record_dir: Path, run_id: str) -> LoadResult | None:
    path = record_path(record_dir, run_id)
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except OSError, UnicodeDecodeError:
        raise FixedLoadError("the record of this run cannot be read") from None
    return LoadResult.from_json(text)


def write_load_record(record_dir: Path, result: LoadResult) -> Path:
    """Write the file for the table checks whole under its final name. It belongs to its run, so a retry after a stop replaces it through
    ``replace_owned_file``; a link, a folder or any other entry in its place is refused."""
    final = record_dir / LOAD_RECORD_FILE.format(run_id=result.run_id)
    try:
        replace_owned_file(final, result.load_record_json(), state_root=record_dir, mode=0o644)
    except ClosedInputError:
        raise FixedLoadError("the file for the table checks cannot be written: its place is not a regular file of this folder") from None
    return final


def keep_load_record(record_dir: Path, result: LoadResult) -> Path:
    """The file for the table checks of a finished run: made when it is missing, left alone when it agrees with the record, refused when it does not."""
    final = record_dir / LOAD_RECORD_FILE.format(run_id=result.run_id)
    if not final.is_symlink() and not final.exists():
        return write_load_record(record_dir, result)
    if not final.is_file() or final.is_symlink() or current_load_record_text(final) != result.load_record_json():
        raise FixedLoadError("the file for the table checks does not agree with the record of this finished run")
    return final


def legacy_fields_agree(document: dict[str, Any], full: LoadResult) -> bool:
    """Whether a file of version 1 holds exactly its five fields and each equals the field of the full run record."""
    expected = {
        "format": LEGACY_LOAD_RECORD_FORMAT,
        "branch": full.branch,
        "branch_hash": full.head_hash,
        "manifest": asdict(full.manifest),
        "tables": dict(full.snapshots),
    }
    return document == expected


def current_load_record_text(path: Path) -> str:
    """The text of the file for the table checks at ``path`` in the current format. It only reads: nothing is written, replaced or touched.

    Version 1 wrote five fields and no base head, which its full run record beside it holds. The five fields are checked against that record, a mismatch is
    refused, and the current text is made in memory from the record. A file of the current format is returned as it is, and the table checks' parser judges it.
    """
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        raise FixedLoadError("the file for the table checks does not agree with a text file of the load") from None
    try:
        document = json.loads(text)
    except ValueError:
        return text
    if not isinstance(document, dict) or document.get("format") != LEGACY_LOAD_RECORD_FORMAT:
        return text
    run_id = path.name.removesuffix(LOAD_RECORD_FILE.format(run_id=""))
    if not run_id or path.name != LOAD_RECORD_FILE.format(run_id=run_id):
        raise FixedLoadError("the load record is of version 1 and its name does not give a run ID")
    full = read_record(path.parent, run_id)
    if full is None:
        raise FixedLoadError("the load record is of version 1 and the full record that it is made again from is missing")
    if not legacy_fields_agree(document, full):
        raise FixedLoadError("the load record is of version 1 and does not agree with the full record beside it")
    return full.load_record_json()


@contextlib.contextmanager
def run_lock(record_dir: Path, run_id: str) -> Iterator[None]:
    """Hold the one kernel lock of a run, in its record folder: a second call of the same run, from the command line or from Dagster, fails at once. The lock
    ends with the process, so a crash leaves none; its empty file stays."""
    record_dir.mkdir(parents=True, exist_ok=True)
    with (record_dir / f"{run_id}.lock").open("a", encoding="utf-8") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise FixedLoadError("another call of this run holds its lock, so this call did nothing") from None
        yield


def write_record(record_dir: Path, result: LoadResult) -> Path:
    """Write the file for the table checks, then the run record whole under its final name, or not at all. A run record that exists is not replaced.

    The run record is the mark of a finished load, so it is written last: a stop between the two files leaves a run that a retry loads again.
    """
    record_dir.mkdir(parents=True, exist_ok=True)
    write_load_record(record_dir, result)
    final = record_path(record_dir, result.run_id)
    try:
        write_new_file(final, result.to_json(), mode=0o644)
    except ClosedInputError as error:
        if any(notice.code is Code.OUTPUT_EXISTS for notice in error.notices):
            raise FixedLoadError("the record of this run exists and is not replaced") from None
        raise
    return final


def earlier_record(record_dir: Path, sha256: str) -> LoadResult | None:
    """The record of the newest file in ``record_dir`` whose manifest is ``sha256``, or None. A file that is not a record is not one."""
    found: list[tuple[float, str, LoadResult]] = []
    for path in list_files(record_dir, "*.json"):
        try:
            record = LoadResult.from_json(path.read_text(encoding="utf-8"))
        except LoadError, UnicodeDecodeError:
            continue
        modified = path.stat().st_mtime
        if record.manifest_sha256 == sha256:
            found.append((modified, path.name, record))
    return max(found, key=lambda item: item[:2])[2] if found else None


def confirm_finished(record: LoadResult, reference: ManifestRef, catalog: Catalog) -> LoadResult:
    """The record of a finished run, once its manifest, its branch head and its snapshots are as they were recorded."""
    if record.manifest_sha256 != reference.sha256:
        raise FixedLoadError("this run ID was loaded from another manifest")
    found = catalog.reference(record.branch)
    if found is None or found.kind != BRANCH_KIND or found.hash != record.head_hash:
        raise FixedLoadError("the load branch is not at the head that the load recorded")
    now = catalog.snapshot_ids(record.branch)
    if {table: now.get(table) for table in record.snapshots} != record.snapshots:
        raise FixedLoadError("the tables on the load branch are not the snapshots that the load recorded")
    return record


def result_tags(result: LoadResult, prefix: str) -> dict[str, str]:
    """The facts of a load as run tags under ``prefix``: the branch, its two heads and each table's snapshot. A value is short. No tag repeats the
    manifest's SHA-256: the run configuration names the manifest, and its checksum may stay there under the owner's provenance exception (Dec 5 2026)."""
    tags = {
        f"{prefix}/load_branch": result.branch,
        f"{prefix}/base_hash": result.base_hash,
        f"{prefix}/head_hash": result.head_hash,
    }
    tags.update({f"{prefix}/snapshot_{table}": str(snapshot) for table, snapshot in sorted(result.snapshots.items())})
    return tags


def clean_up(catalog: Catalog, store: CopyingStore, run_id: str, state: RunState) -> None:
    """What a recorded load leaves to remove: the scratch branches that the state file names, then the read copies."""
    try:
        delete_scratch(catalog, state, owned_scratch(catalog, state))
    except LoadError as error:
        raise FixedLoadError(
            f"the load is recorded but a scratch branch of it could not be deleted ({describe_error(error)}); call again to delete it"
        ) from None
    remove_all(store, run_id, state)


def remove_all(store: CopyingStore, run_id: str, state: RunState) -> None:
    try:
        remove_copies(store, run_id, state)
    except CopyError, StoreError:
        raise FixedLoadError("the load is recorded but its copies in the read prefix could not be removed; call again to remove them") from None


def owned_head(catalog: Catalog, branch: str, created_from: str | None) -> str | None:
    """The head of the leftover branch of an unfinished try that this run owns, or None when there is no reference of the name.

    A reference of the name is owned only when it is a branch (the kind is read, so a tag of the name is refused), the state file records the name
    (``created_from`` is then the hash that the run made it at), and the branch's history holds that hash: the triple of kind, name and creation hash.
    Anything else is refused, and nothing is deleted. The hash that is returned is the one that the deletion is sent with, and the deletion names the kind too.
    """
    found = catalog.reference(branch)
    if found is None:
        return None
    if found.kind != BRANCH_KIND:
        raise FixedLoadError("a reference of the name of a branch of this run exists and is not a branch: it is refused and not deleted")
    if created_from is None:
        raise FixedLoadError(
            "a branch of the name of a branch of this run exists and this host has no record that this run created it: it is refused and not deleted"
        )
    if not catalog.descends_from(branch, created_from):
        raise FixedLoadError("a branch of the name of a branch of this run is not the branch that this run created: it is refused and not deleted")
    return found.hash


def owned_leftover(catalog: Catalog, state: RunState, branch: str) -> str | None:
    """``owned_head`` of the run's load branch, with the hash that the state file records for that name."""
    return owned_head(catalog, branch, state.branch[1] if state.branch is not None and state.branch[0] == branch else None)


def owned_scratch(catalog: Catalog, state: RunState) -> dict[str, str | None]:
    """Each recorded scratch branch with the head that its deletion is sent with, or None when it is gone. Every one is checked before any is deleted."""
    return {name: owned_head(catalog, name, created_from) for name, created_from in sorted(state.scratch.items())}


def delete_branch_read_back(catalog: Catalog, name: str, head: str) -> None:
    """Delete the branch at the head that was read, then read the reference again: a delete that the catalog acknowledged counts only when the name is gone,
    so the state keeps the entry of a branch that is still there."""
    catalog.delete_branch(name, head)
    if catalog.reference(name) is not None:
        raise FixedLoadError("the delete of a branch of this run was acknowledged but the branch is still there: its entry stays in the state file; call again")


def delete_scratch(catalog: Catalog, state: RunState, found: dict[str, str | None]) -> None:
    """Delete each owned scratch branch at the head that was read, and clear its entry only after a read shows it gone."""
    for name, head in found.items():
        if head is not None:
            delete_branch_read_back(catalog, name, head)
        state.forget_scratch(name)


def make_branch(catalog: Catalog, state: RunState, branch: str, leftover: str | None) -> str:
    """Delete the owned leftover, clear its entry, record the new pair and then make the branch. Return the hash that it was made at.

    The order is the safety: the entry that authorised the deletion is cleared before a new branch can exist, and the new pair is written before the branch
    is made, so a stop between any two of these steps leaves no branch that the state file does not name, and a retry finds either nothing to own or a branch
    it can prove it made. A name that is taken when the branch is made is not owned, so its pair is forgotten. The ownership check refuses before any write, but
    the read of ``main`` comes after the deletion: a ``main`` hash that is refused there leaves the leftover deleted and its entry cleared, and a retry owns
    nothing and makes the branch again.
    """
    if leftover is not None:
        delete_branch_read_back(catalog, branch, leftover)
    if state.branch is not None:
        state.forget_branch()
    at = catalog.head(MAIN_BRANCH)
    state.record_branch(branch, at)
    try:
        made = catalog.create_branch(branch, at)
    except BranchExists:
        state.forget_branch()
        raise
    if made != at:
        raise FixedLoadError("the branch was not made at the hash that was asked for")
    return made


def make_scratch(catalog: Catalog, state: RunState, run_id: str, at: str) -> str:
    """A new scratch branch of this attempt at the hash ``at`` of main, recorded before it is made. A name that is taken is not owned and is forgotten."""
    name = scratch_branch_name(run_id, secrets.token_hex(4))
    if name in state.scratch:
        raise FixedLoadError("the new scratch branch is recorded already: call again")
    state.record_scratch(name, at)
    try:
        made = catalog.create_branch(name, at)
    except BranchExists:
        state.forget_scratch(name)
        raise
    if made != at:
        raise FixedLoadError("the branch was not made at the hash that was asked for")
    return name


def publish(catalog: Catalog, branch: str, base_hash: str, scratch: str, head_hash: str) -> None:
    """Assign the load branch to the checked head of the scratch branch, on the condition that the load branch is still at the hash it was made at."""
    try:
        catalog.assign_branch(branch, base_hash, scratch, head_hash)
    except BranchMoved:
        raise FixedLoadError(
            "the load branch moved while the job ran: it is not assigned, and the job's tables stay on the scratch branch of this run"
        ) from None
    if catalog.head(branch) != head_hash:
        raise FixedLoadError("the load branch is not at the head that it was assigned to: it is left unmerged")


def run_job(job: RecordJob, branch: str, plan: str) -> str:
    """Run the job and return the application ID that its commits carry. Raise ``LoadError`` for any end but a success with a result for this plan."""
    reply = job.run(plan)
    if reply.exit_code != 0:
        ended = JOB_ENDS.get(reply.exit_code, "ended with an exit code that names no known end")
        raise FixedLoadError(f"the record job {ended}: the load branch is left unmerged and nothing is recorded")
    try:
        return job_rules.parse_result(reply.product, job_rules.parse_plan(plan))
    except job_rules.RecordRulesError:
        raise FixedLoadError("the record job ended as a success and printed no result for this plan: the load branch is left unmerged") from None


def written_snapshots(catalog: Catalog, branch: str, base_hash: str, writer: str, before: dict[str, int]) -> tuple[str, dict[str, int]]:
    """The head of the branch and each table's snapshot, once the head has moved, only the job wrote above the base, the head did not move while they were
    read and every table has a new snapshot."""
    head_hash = catalog.head(branch)
    if head_hash == base_hash:
        raise FixedLoadError("the head of the load branch did not move: the record job wrote nothing")
    if not catalog.written_only_by(branch, head_hash, base_hash, writer):
        raise FixedLoadError("another writer committed on the load branch, or the branch no longer reaches the hash it was made at: it is left unmerged")
    snapshots = catalog.snapshot_ids(branch)
    if catalog.head(branch) != head_hash:
        raise FixedLoadError("the load branch moved while its head and snapshots were read: it is left unmerged")
    unchanged = [table.name for table in TABLES if snapshots.get(table.name) is None or snapshots.get(table.name) == before.get(table.name)]
    if unchanged:
        raise FixedLoadError(f"no new snapshot of {', '.join(unchanged)} on the load branch")
    return head_hash, {table.name: snapshots[table.name] for table in TABLES}


def load_records(
    *,
    store: CopyingStore,
    reference: ManifestRef,
    run_id: str,
    catalog: Catalog,
    job: RecordJob,
    record_dir: Path,
) -> LoadResult:
    """Run the load of the module text and return its record. Raise ``GateRefused``, ``CopyError`` or ``LoadError``, and ``ValueError`` for a run ID."""
    branch = branch_name(run_id)
    entries = verify_before_read(store, reference, RECORD_SOURCE_KEYS)
    with run_lock(record_dir, run_id):
        return locked_load(store, reference, run_id, branch, entries, catalog, job, record_dir)


OTHER_STORE = (
    "the state file of this run names copy versions in another object store or bucket than this load's (the earlier release wrote them to AWS S3), so "
    "nothing was changed: remove them through the store and bucket that hold them, then run again"
)


def open_state(record_dir: Path, run_id: str, store: CopyingStore) -> RunState:
    """The run's state, bound to the store and the bucket that this load reaches before anything is read for a change. A state whose copies are in another
    store or bucket is refused here, so no copy, branch or state file is changed for it."""
    state = RunState(record_dir, run_id)
    try:
        state.bind_store(store.store_name, store.bucket)
    except OtherStoreError:
        raise FixedLoadError(OTHER_STORE) from None
    return state


def retire_airbyte_load(*, store: CopyingStore, catalog: Catalog, record_dir: Path, run_id: str) -> None:
    """Retire an unfinished run of the Airbyte release, under the run's lock. The whole saved state must prove its ownership before anything is deleted: each
    copy key is a read key of this run and the branch is this run's load branch, which must be absent or proven the one the run made. Then the copy versions
    that the state names are deleted (``remove_copies``, each read back by its version ID), the branch is deleted at the head that was read and read back
    gone, and only then is the state kept as ``<run ID>.retired``."""
    branch = branch_name(run_id)
    with run_lock(record_dir, run_id):
        state = open_state(record_dir, run_id, store)
        if state.airbyte_jobs is None or record_path(record_dir, run_id).exists():
            raise FixedLoadError("the retirement is refused: this is not an unfinished run of the Airbyte release, and nothing was changed")
        prefix = read_prefix(run_id)
        if any(not key.startswith(prefix) for key in state.copies) or (state.branch is not None and state.branch[0] != branch):
            raise FixedLoadError("the retirement is refused: the state file names a copy or a branch that is not this run's own, and nothing was changed")
        head = owned_leftover(catalog, state, branch)
        try:
            remove_copies(store, run_id, state)
        except CopyError, StoreError:
            raise FixedLoadError("the retirement stopped: a copy version could not be deleted; run it again") from None
        if head is not None:
            delete_branch_read_back(catalog, branch, head)
        if state.branch is not None:
            state.forget_branch()
        state.path.rename(record_dir / f"{run_id}.retired")


def locked_load(
    store: CopyingStore,
    reference: ManifestRef,
    run_id: str,
    branch: str,
    entries: Sequence[CheckedFile],
    catalog: Catalog,
    job: RecordJob,
    record_dir: Path,
) -> LoadResult:
    """The steps of the module text from the first read of the run's state, with the run's lock held."""
    state = open_state(record_dir, run_id, store)
    finished = read_record(record_dir, run_id)
    if finished is not None:
        result = confirm_finished(finished, reference, catalog)
        keep_load_record(record_dir, result)
        clean_up(catalog, store, run_id, state)
        return result
    if state.airbyte_jobs is not None:
        raise FixedLoadError(UNFINISHED_AIRBYTE_LOAD)
    if catalog.has_recorded_manifest(reference.sha256):
        earlier = earlier_record(record_dir, reference.sha256)
        if earlier is None:
            raise FixedLoadError("the default branch records this manifest but this host keeps no record of its load")
        return earlier
    leftover = owned_leftover(catalog, state, branch)
    scratch_leftovers = owned_scratch(catalog, state)
    job.require_idle()
    copies = copy_bound_versions(store, reference, run_id, state, entries)
    confirm_copies(store, run_id, copies)
    delete_scratch(catalog, state, scratch_leftovers)
    base_hash = make_branch(catalog, state, branch, leftover)
    scratch = make_scratch(catalog, state, run_id, base_hash)
    before = catalog.snapshot_ids(scratch)
    confirm_copies(store, run_id, copies)
    writer = run_job(job, scratch, job_rules.plan_text(run_id, scratch, base_hash, store.bucket, copies))
    verify_read_keys(store, copies)
    head_hash, loaded = written_snapshots(catalog, scratch, base_hash, writer, before)
    publish(catalog, branch, base_hash, scratch, head_hash)
    result = LoadResult(run_id, reference, branch, base_hash, head_hash, loaded, copies)
    write_record(record_dir, result)
    clean_up(catalog, store, run_id, state)
    return result
