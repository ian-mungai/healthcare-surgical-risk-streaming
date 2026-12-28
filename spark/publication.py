"""Publication of the private branch of a Bronze, Silver or Gold job: the checks run at one hash of the branch, and only the output of the job that passed
them at that hash is published.

The base reference is assigned to the checked commit itself.

The order, with nothing written to the base before the last step:

1. the branch must be a branch, the base must be another name, and the head of the branch must hold every table that the job wrote, at the snapshot it wrote
   (when the caller knows it). The inventory of that commit is read once, and every later step takes it from that one answer;
2. the checks run at exactly that hash (``run_checks`` reads a catalog pinned to it);
3. the head is read again. A branch that moved while it was checked is not published: the checks judged another hash;
4. a base whose head is the checked hash is already published: the run ends as ``unchanged``;
5. the base head is read and must be a commit in the log of the checked hash: the branch was made on the base as it is now, so the checked commit is a fast
   forward of the base. A base that is not an ancestor blocks the publication (``base_moved``) and the job is rerun on a fresh branch;
6. the entries of the base head and of the checked hash are compared by their whole content, each under the name parts of its Nessie key (two keys whose
   parts join into one dotted name, such as ``["silver", "cases"]`` and ``["silver.cases"]``, make the inventory refused), and every page of both inventories
   must name the hash that was asked for as its effective reference. The keys that differ must be exactly the tables that the job wrote, plus the namespaces
   that hold them if they are missing from the base. Any other change, any edit or removal of an existing namespace, and a table of the job that the base
   already holds as the branch has it, are refused. A Silver or Gold job leaves a table that already holds its rows as it is, and some of its tables are
   frozen, so for it a declared table may be the same on both sides (``every_table_changes=False``): the checks judged it at the checked hash;
7. the base is assigned to the checked commit, expecting the head that was read (Nessie 0.110.1, API v2, ``PUT /trees/{name}@{hash}``:
   ``NessieClient.assign_branch``). Nessie applies it at once or refuses with a conflict, because the base is no longer at the expected hash: that is
   ``base_moved``, and the base keeps the head that it has. The published commit is the checked commit itself, so what readers see is what was checked.

An assignment that failed or timed out may still have been applied, so the base head is read once: the checked hash means published, the head that was read
means nothing happened, and any other head means the base moved. The request is never sent twice by one run, and a rerun that finds the checked hash on the
base is ``unchanged``. No marker, no history search and no merge commit are needed, because the assignment is atomic and repeating it changes nothing.

``publish_checked`` is the step that every Silver and Gold job takes in its ``publish`` mode: the job's ``verify`` at one hash is its check. The snapshot of
each table at that hash is taken from the one inventory of the commit, before the checks (``table_snapshots``), and given to them. A job's checks read every
table through its pin (``VERSION AS OF`` that snapshot, ``spark/session.py``) and report the pins that their reads used: the job's inputs and its own tables,
each of which must be the snapshot that the inventory holds (``read_differs``). The inventory is not read again. A table that the job reads and the commit holds
with no snapshot is refused as ``read_differs`` before the checks run. ``VERSION AS OF`` reads with the schema that the snapshot names, and an ordinary read
takes the current schema of the table. So after the checks, each table of the job must have the same column names and field IDs in both (``field_ids``,
``spark/session.py``), else it is refused as ``read_differs``: a column that was dropped and added again keeps its name and type, gets a new field ID and reads
as null in an ordinary read. A snapshot ID says which data was read and not which metadata file, so two commits that differ only in a table's properties look
the same here. Every refusal is a fixed code and the flag
(``PublicationRefused``), a refused or failed call of Nessie by the step included. An error of the job's own checks, a ``NessieError`` of theirs included,
ends as the job's own. The functions need only the operations of ``PublishOps``, so the sequence runs on fakes in the fast tests. ``NessiePublisher`` is
those operations over Nessie's HTTP API.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from scripts.stack.nessie import NessieClient, NessieConflict, NessieError, Reference
from scripts.stack.tags import entries, pinned, reaches
from spark.bronze.checks import Verdict
from spark.bronze_clinical_lab_run import NessieAdapter
from spark.result_file import FLAG, SealedError

GUARD_BRANCH_MOVED = "branch_moved"
GUARD_BASE_MOVED = "base_moved"
READ_DIFFERS = "read_differs"
PUBLICATION_REFUSED = "publication_refused"
PUBLISHED, UNCHANGED, BLOCKED = "published", "unchanged", "blocked"
TABLE_KIND = "ICEBERG_TABLE"
NO_SNAPSHOT = -1
# The name parts of a Nessie content key.
Key = tuple[str, ...]
# The field ID of each column by its name (a nested one by its dotted path): of a table's current schema and of the schema that one of its snapshots names, or
# ``None`` where the snapshot names none.
SchemaFields = tuple[Mapping[str, int], Mapping[str, int] | None]


def key_of(name: str) -> Key:
    """The key of a table that this project names, written ``namespace.table``: no part of such a name holds a dot."""
    return tuple(name.split("."))


def shown(key: Key) -> str:
    return ".".join(key)


class PublicationError(RuntimeError):
    """The branch was not published and the base is as it was, or the answer of Nessie is not the one that was asked for. The message never holds a data
    value."""


class PublicationRefused(SealedError):
    """The shared step did not publish the branch of a Silver or Gold job, or cannot say that it did. ``problems`` holds one fixed code and the flag."""


@dataclass(frozen=True, slots=True)
class Entry:
    """One content of a Nessie reference: its kind, its whole content as canonical JSON and, for a table, the location of its metadata file and its snapshot."""

    kind: str
    location: str | None = None
    snapshot_id: int | None = None
    content: str = ""


class PublishOps(Protocol):
    """What publication needs from Nessie. ``reference`` arguments are ``name@hash``."""

    def is_branch(self, name: str) -> bool: ...

    def head(self, branch: str) -> str: ...

    def entries(self, reference: str) -> dict[Key, Entry]: ...

    def descends(self, branch: str, branch_hash: str, base_hash: str) -> bool: ...

    def assign(self, base: str, expected_base_hash: str, branch: str, branch_hash: str) -> str: ...


@dataclass(slots=True)
class Publication:
    """The outcome: ``published`` (this run assigned the base), ``unchanged`` (the base already was the checked commit) or ``blocked`` (a guard stopped it)."""

    status: str
    branch: str
    base: str
    branch_hash: str
    base_hash_before: str | None = None
    published_hash: str | None = None
    snapshots: dict[str, int] = field(default_factory=dict)
    blocked_by: list[str] = field(default_factory=list)
    verdict: Verdict | None = None


def verify(ops: PublishOps, run_checks: Callable[[str], Verdict], branch: str) -> tuple[str, Verdict]:
    """The head of the branch and the verdict of the checks at it. The branch must still have that head when the checks end."""
    if not ops.is_branch(branch):
        raise PublicationError(f"{branch} is not a branch")
    checked = ops.head(branch)
    return checked, run_checks(checked)


def written_problem(entries: Mapping[Key, Entry], expected: Mapping[Key, int | None], reference: str) -> str | None:
    """Why ``reference`` does not hold the tables ``expected`` at their snapshots, or ``None``. A snapshot that is ``None`` is not compared."""
    for key, snapshot in expected.items():
        found = entries.get(key)
        if found is None or found.kind != TABLE_KIND:
            return f"{reference} does not hold the table {shown(key)}"
        if snapshot is not None and found.snapshot_id != snapshot:
            return f"{reference} holds another snapshot of {shown(key)} than the job wrote or read"
    return None


def read_problem(entries: Mapping[Key, Entry], reads: Mapping[Key, int | None], tables: Collection[Key], reference: str) -> str | None:
    """Why the snapshots that a job's checks read are not those of ``reference``, or ``None``. ``reads`` must hold a snapshot ID for each of ``tables`` and
    for no other table."""
    if set(reads) != set(tables) or any(type(snapshot) is not int for snapshot in reads.values()):
        return "the checks did not report a snapshot ID for each table that the job reads and for no other table"
    return written_problem(entries, reads, reference)


def table_snapshots(entries: Mapping[Key, Entry]) -> dict[Key, int | None]:
    """The snapshot of each table of an inventory, or ``None`` for a table with no snapshot."""
    return {key: entry.snapshot_id for key, entry in entries.items() if entry.kind == TABLE_KIND}


def parent_namespaces(keys: Iterable[Key]) -> set[Key]:
    """The namespaces that hold the tables ``keys``: every proper prefix of a table's name parts."""
    return {key[:length] for key in keys for length in range(1, len(key))}


def output_problem(
    base_entries: Mapping[Key, Entry], branch_entries: Mapping[Key, Entry], expected: Mapping[Key, int | None], *, every_table_changes: bool = True
) -> str | None:
    """Why the change from the base to the branch is not exactly the output of the job, or ``None``.

    The keys whose entry differs, or that only one side holds, must be the job's tables and the namespaces that hold them and are missing from the base. An
    edit or a removal of an existing namespace is a change like any other. With ``every_table_changes``, a table of the job that the base already holds as it
    is, was not written by this job.
    """
    changed = {key for key in base_entries.keys() | branch_entries.keys() if base_entries.get(key) != branch_entries.get(key)}
    created = {key for key in parent_namespaces(expected) if key not in base_entries and key in branch_entries}
    other = sorted(key for key in changed if key not in expected and key not in created)
    unchanged = sorted(key for key in expected if key not in changed) if every_table_changes else []
    if other:
        return f"the branch changes {', '.join(map(shown, other[:5]))}, which the job did not write: nothing was published"
    if unchanged:
        return f"the table {shown(unchanged[0])} is on the base as the branch holds it, so this job did not write it: nothing was published"
    return None


def snapshots_of(entries: Mapping[Key, Entry], expected: Mapping[Key, int | None]) -> dict[str, int]:
    return {shown(key): snapshot for key in expected if (snapshot := entries[key].snapshot_id) is not None}


def assigned(ops: PublishOps, base: str, expected_base: str, branch: str, checked: str) -> bool:
    """Send the assignment once. ``True`` when the base is now the checked commit, ``False`` when the base moved (it keeps the head that it has).

    A conflict is a base that is not at the expected hash. A failure with no answer is settled by reading the base head once: the checked hash is a
    publication, another head is a base that moved, and the head that was read is an unknown outcome: the request may still be applied after the read.
    """
    try:
        answered = ops.assign(base, expected_base, branch, checked)
    except NessieConflict:
        return False
    except NessieError as error:
        found = ops.head(base)
        if found == checked:
            return True
        if found == expected_base:
            raise PublicationError(
                f"the assignment of {base} to the checked commit did not finish ({type(error).__name__}) and its outcome is unknown: "
                f"read the head of {base} before a rerun"
            ) from None
        return False
    if answered != checked:
        raise PublicationError(f"Nessie answered the assignment of {base} with another commit than the checked one: read the history of {base}")
    return True


def publish(
    ops: PublishOps, run_checks: Callable[[str], Verdict], branch: str, base: str, expected: Mapping[Key, int | None], *, every_table_changes: bool = True
) -> Publication:
    """``publish_inventory_checked`` for checks that take the hash alone."""
    return publish_inventory_checked(ops, lambda at, _entries: run_checks(at), branch, base, expected, every_table_changes=every_table_changes)


def publish_inventory_checked(
    ops: PublishOps,
    run_checks: Callable[[str, Mapping[Key, Entry]], Verdict],
    branch: str,
    base: str,
    expected: Mapping[Key, int | None],
    *,
    every_table_changes: bool = True,
) -> Publication:
    """Check the branch and, only when every check passed at its head, assign ``base`` to that head.

    ``run_checks`` is given the head and its inventory, the one that the base is compared with. ``expected`` maps the Nessie content key of each table that the
    job wrote to the snapshot it wrote, or to ``None`` where the caller does not know it. ``every_table_changes`` is ``output_problem``'s.
    """
    if branch == base:
        raise PublicationError("the base of a publication cannot be the branch that is published")
    if not ops.is_branch(base):
        raise PublicationError(f"{base} is not a branch")
    if not ops.is_branch(branch):
        raise PublicationError(f"{branch} is not a branch")
    checked = ops.head(branch)
    branch_entries = ops.entries(f"{branch}@{checked}")
    problem = written_problem(branch_entries, expected, branch)
    if problem:
        raise PublicationError(problem)
    result = run_checks(checked, branch_entries)
    outcome = Publication(BLOCKED, branch, base, checked, verdict=result)
    if not result.passed:
        outcome.blocked_by = [guard for guard, passed in result.guards.items() if not passed]
        return outcome
    if ops.head(branch) != checked:
        outcome.blocked_by = [GUARD_BRANCH_MOVED]
        return outcome
    expected_base = ops.head(base)
    outcome.base_hash_before = expected_base
    if expected_base == checked:
        outcome.status, outcome.published_hash, outcome.snapshots = UNCHANGED, checked, snapshots_of(branch_entries, expected)
        return outcome
    if not ops.descends(branch, checked, expected_base):
        outcome.blocked_by = [GUARD_BASE_MOVED]
        return outcome
    problem = output_problem(ops.entries(f"{base}@{expected_base}"), branch_entries, expected, every_table_changes=every_table_changes)
    if problem:
        raise PublicationError(problem)
    if not assigned(ops, base, expected_base, branch, checked):
        outcome.blocked_by = [GUARD_BASE_MOVED]
        return outcome
    outcome.status, outcome.published_hash, outcome.snapshots = PUBLISHED, checked, snapshots_of(branch_entries, expected)
    return outcome


class Verified(Protocol):
    """The outcome of a job's verify."""

    def facts(self) -> dict[str, Any]: ...


class SnapshotRead(Protocol):
    """A table as a verify read it."""

    @property
    def snapshot_id(self) -> int | None: ...


def table_reads(inputs: Sequence[str], snapshots: Sequence[int | None], namespace: str, tables: Mapping[str, SnapshotRead]) -> dict[str, int | None]:
    """The snapshot of each table that a verify read, by its name: its ``inputs``, whose snapshots are in the same order, and the ``tables`` of ``namespace``
    that it read, by their short names."""
    return {**dict(zip(inputs, snapshots, strict=True)), **{f"{namespace}.{name}": read.snapshot_id for name, read in tables.items()}}


def report_of[Outcome: Verified](outcome: Outcome, reads: Callable[[Outcome], dict[str, int | None]]) -> tuple[dict[str, int | None], dict[str, Any]]:
    """What ``publish_checked`` takes from an outcome: the snapshot of each table that its checks read (``reads``) and what the job reports."""
    return reads(outcome), outcome.facts()


def publish_checked[Checked](
    ops: PublishOps,
    check_at: Callable[[str, Mapping[Key, int | None]], tuple[Mapping[str, int | None], Checked]],
    branch: str,
    base: str,
    tables: Sequence[str],
    inputs: Sequence[str],
    field_ids: Callable[[str, str, int], SchemaFields],
) -> tuple[Checked, dict[str, Any]]:
    """Run a Silver or Gold job's checks at the head of ``branch`` and publish that commit to ``base`` only when the change from the base is in ``tables``.

    ``check_at`` is given the hash to publish and the snapshot of each table that the commit holds, runs the job's checks with every read at that hash and
    through those pins, and raises the job's own error for a failed check. It gives the pin that those reads used for each table, by its name, with what the job
    reports. They must be exactly the job's ``tables`` and ``inputs``, each at the snapshot that the commit holds. Such a table that the commit holds with no
    snapshot is refused before ``check_at`` runs. ``field_ids`` is then asked, for each of ``tables``, with the hash, the table's name and its snapshot at the
    commit: the table's current column names and field IDs must be those of the snapshot's schema. Returns that report and the publication: the base, the base
    hash before it and the published hash.
    A second run on a published branch assigns nothing and names the same commit as the base hash before and the published hash. Neither says whether a table
    was written. Every refusal of the step is a ``PublicationRefused`` of one fixed code, with its cause chained to it for a debugger and never printed.
    """
    declared = [key_of(name) for name in tables]
    read_keys = {*declared, *(key_of(name) for name in inputs)}
    reports: list[Checked] = []
    errors_of_checks: list[NessieError] = []

    def run_checks(at: str, entries: Mapping[Key, Entry]) -> Verdict:
        pins = table_snapshots(entries)
        if any(key in pins and pins[key] is None for key in read_keys):
            raise PublicationRefused(f"{READ_DIFFERS}: {FLAG}") from PublicationError(f"{branch} holds a table that the job reads with no snapshot")
        try:
            reads, report = check_at(at, pins)
        except NessieError as error:
            errors_of_checks.append(error)
            raise
        found = {key_of(name): snapshot for name, snapshot in reads.items()}
        problem = read_problem(entries, found, read_keys, branch)
        if problem:
            raise PublicationRefused(f"{READ_DIFFERS}: {FLAG}") from PublicationError(problem)
        for name, snapshot in snapshots_of(entries, dict.fromkeys(declared)).items():
            current, pinned = field_ids(at, name, snapshot)
            if current != pinned:
                moved = f"{branch} holds {name} with other columns or field IDs than the schema of its snapshot"
                raise PublicationRefused(f"{READ_DIFFERS}: {FLAG}") from PublicationError(moved)
        reports.append(report)
        return Verdict((), (), {})

    try:
        outcome = publish_inventory_checked(ops, run_checks, branch, base, dict.fromkeys(declared), every_table_changes=False)
    except (PublicationError, NessieError) as error:
        if error in errors_of_checks:
            raise
        raise PublicationRefused(f"{PUBLICATION_REFUSED}: {FLAG}") from error
    if outcome.status == BLOCKED:
        raise PublicationRefused(*(f"{guard}: {FLAG}" for guard in outcome.blocked_by))
    return reports[-1], {"base": base, "base_hash_before": outcome.base_hash_before, "published_hash": outcome.published_hash}


class NessiePublisher(NessieAdapter):
    """``PublishOps`` over Nessie's HTTP API. ``is_branch`` and the head of a branch are the Bronze jobs' own (``NessieAdapter``)."""

    def __init__(self, client: NessieClient) -> None:
        super().__init__(client)

    def entries(self, reference: str) -> dict[Key, Entry]:
        """The contents of ``reference`` (``name@hash`` of a branch) by the name parts of each key, each with its whole content, from the checked listing
        (``scripts.stack.tags.entries``): every page names that branch at that hash, and every entry has a content type that its content agrees with, a key
        listed once and, for a table, a location and a snapshot ID."""
        name, at = pinned(reference)
        return {
            item.key: Entry(item.kind, item.location, item.snapshot_id, json.dumps(item.content, sort_keys=True)) for item in entries(self.client, name, at)
        }

    def descends(self, branch: str, branch_hash: str, base_hash: str) -> bool:
        """Whether ``base_hash`` is a commit in the log of the branch from ``branch_hash``, the head that the publication read and checked: the branch was made
        on the base as it was then. The log is one checked chain of parents from that head (``scripts.stack.tags.reaches``), or a ``NessieError``."""
        return reaches(self.client, branch, branch_hash, base_hash)

    def assign(self, base: str, expected_base_hash: str, branch: str, branch_hash: str) -> str:
        """Assign ``base`` to ``branch_hash``, expecting the head ``expected_base_hash`` (``NessieClient.assign_branch``). Returns the hash that Nessie says."""
        return self.client.assign_branch(base, expected_base_hash, Reference("BRANCH", branch, branch_hash)).hash


def commit_snapshots(client: NessieClient, branch: str, at: str) -> dict[Key, int | None]:
    """The snapshot of each table that the commit ``at`` of ``branch`` holds, from its inventory (``table_snapshots``): the pins of a job's reads at ``at``."""
    return table_snapshots(NessiePublisher(client).entries(f"{branch}@{at}"))
