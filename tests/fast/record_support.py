"""Shared set-up for the fast tests of the record load: a release with the two CSV tables landed and a manifest of its check, in a stand-in store that also
copies an exact object version, and the stand-ins of the catalog and of the Spark record job that the load talks to.

Each stand-in keeps a log of its calls, so a test proves which calls were made and in which order, and each has switches that plant one fault. The real
services are proven by the acceptance test in local Docker: these stand-ins hold only what the code under test depends on.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

from scripts.ingestion.manifest import ManifestRef, publish_manifest
from scripts.ingestion.notice import Code, Notice
from scripts.ingestion.record_load import BranchExists, BranchMoved, JobReply, LoadError, RefState
from scripts.ingestion.record_state import RunState
from scripts.ingestion.store import ObjectVersion, StoreError
from spark import record_load as job_rules
from tests.fast.ingestion_support import SOURCE_PREFIX, Landed, list_text_for, selection_for
from tests.fast.memory_store import MemoryStore

CLINICAL = b"caseid,subjectid,age\n0001,00042,60\n0002,00042,71\n"
LAB = b"caseid,dt,name,result\n0001,10,cr,0.9\n0002,20,cr,1.1\n"
RELEASE_FILES = {"clinical_data.csv": CLINICAL, "lab_data.csv": LAB, "vital_files/0001.vital": b"recording one, with enough bytes to need several blocks"}
RUN = "run_20261122_ab12cd34"
BASE_HASH = "a" * 64


class CopyingMemoryStore(MemoryStore):
    """The stand-in store with the copy of one exact version. ``corrupt`` names source keys whose copy gets other bytes. It stands for AIStor."""

    store_name = "aistor"

    def __init__(self, bucket: str = "example-bucket", *, versioned: bool = True) -> None:
        super().__init__(bucket, versioned=versioned)
        self.copies: list[tuple[str, str, str]] = []
        self.corrupt: set[str] = set()
        self.deletes: list[tuple[str, str]] = []
        self.fail_deletes = False
        self.corrupt_same_length: set[str] = set()
        # Versions whose delete the store acknowledges and does not apply, as a store that answers before it writes does.
        self.unapplied_deletes: set[str] = set()

    def copy_version(self, version: ObjectVersion, key: str) -> ObjectVersion:
        self.copies.append((version.key, version.version_id, key))
        data = self.find(version).data
        if version.key in self.corrupt:
            data += b"!"
        if version.key in self.corrupt_same_length:
            data = data[:-1] + bytes([data[-1] ^ 1])
        return self.put_object(key, data)

    def delete_version(self, key: str, version_id: str) -> None:
        """Delete exactly this version, as the real store does: a version that is not there is not an error, and a failing store raises."""
        if self.fail_deletes:
            raise StoreError(Notice(Code.VERSION_MISSING))
        self.deletes.append((key, version_id))
        if key in self.history and version_id not in self.unapplied_deletes:
            self.remove_version(key, version_id)

    def version_exists(self, key: str, version_id: str) -> bool:
        """Whether exactly this version is at the key, read by its version ID as the store's head of one version does, never from a listing."""
        return any(stored.version.version_id == version_id for stored in self.history.get(key, []))


@dataclass
class RecordLanded(Landed):
    """A landed set whose store also copies an exact version."""

    store: CopyingMemoryStore


class MemoryLedger:
    """The run's record of the object versions it wrote, in memory: what ``RunState`` keeps in a file."""

    def __init__(self) -> None:
        self.recorded: dict[str, set[str]] = {}

    def versions(self, key: str) -> frozenset[str]:
        return frozenset(self.recorded.get(key, set()))

    def keys(self) -> frozenset[str]:
        return frozenset(key for key, versions in self.recorded.items() if versions)

    def add(self, key: str, version_id: str) -> None:
        self.recorded.setdefault(key, set()).add(version_id)

    def discard(self, key: str, version_id: str) -> None:
        self.recorded.get(key, set()).discard(version_id)


def landed_records(source: Mapping[str, bytes] = RELEASE_FILES, store: CopyingMemoryStore | None = None) -> tuple[RecordLanded, ManifestRef]:
    """Every file of ``source`` landed, one version each, the check passed and the manifest published. The store is a ``CopyingMemoryStore``, or ``store``."""
    list_bytes = list_text_for(source).encode()
    store = CopyingMemoryStore() if store is None else store
    landed = RecordLanded(store, selection_for(list(source), list_bytes), list_bytes, {}, {}, {})
    for path, data in source.items():
        landed.land(path, data)
    return landed, publish_manifest(store, landed.selection, landed.check())


def source_key(name: str) -> str:
    return SOURCE_PREFIX + name


class Stopped(RuntimeError):
    """A stop of the process between two steps of the load, planted by a test."""


class Interrupts:
    """Names of the calls after which, or before which, the process stops: ``stop_after`` raises ``Stopped`` once the call has had its effect."""

    def __init__(self) -> None:
        self.stop_before: set[str] = set()
        self.stop_after: set[str] = set()

    def before(self, name: str) -> None:
        if name in self.stop_before:
            self.stop_before.discard(name)
            raise Stopped(name)

    def after(self, name: str) -> None:
        if name in self.stop_after:
            self.stop_after.discard(name)
            raise Stopped(name)


def recorded_pair(state_dir: Path, branch: str) -> tuple[str, str] | None:
    """What the state file records of the branch ``branch``: its name and the hash it was made at, or the load branch's pair when it names another."""
    state = RunState(state_dir, RUN)
    made = getattr(state, "scratch", {}).get(branch)
    return state.branch if made is None else (branch, made)


class FakeCatalog(Interrupts):
    """The catalog calls of the load: the branches with their chains of commits (oldest first) and the snapshot of each table on each branch.

    ``created_at`` is the hash each branch was made at, which a test compares with what the run's state file said at the time of a deletion: ``violations``
    lists each deletion of a branch that the state file did not name at that hash.
    """

    def __init__(self) -> None:
        super().__init__()
        self.calls: list[str] = []
        self.chains: dict[str, list[str]] = {"main": [BASE_HASH]}
        self.tables: dict[str, dict[str, int]] = {"main": {}}
        self.counter = 0
        self.recorded: set[str] = set()
        self.cannot_establish_absence = False
        self.created_at: dict[str, str] = {}
        self.state_dir: Path | None = None
        self.violations: list[str] = []
        self.deleted: list[str] = []
        self.kinds: dict[str, str] = {}
        self.typed_misses: list[str] = []
        self.writers: dict[str, str] = {}
        self.on_snapshot_ids: Callable[[str], None] | None = None
        self.assignments: list[tuple[str, str, str, str]] = []
        self.snapshots_at: dict[str, dict[str, int]] = {}
        # Branches whose delete the catalog acknowledges and does not apply.
        self.unapplied_deletes: set[str] = set()

    @property
    def heads(self) -> _Heads:
        return _Heads(self)

    def advance_main(self) -> str:
        """Another commit on main, as a merge of another load makes one."""
        self.counter += 1
        self.chains["main"].append(f"{self.counter + 5000:064x}")
        return self.chains["main"][-1]

    def has_recorded_manifest(self, sha256: str) -> bool:
        self.calls.append("has_recorded_manifest")
        if sha256 in self.recorded:
            return True
        if self.cannot_establish_absence:
            raise LoadError("cannot establish absence: the history is longer than the scan")
        return False

    def head(self, branch: str) -> str:
        self.calls.append(f"head {branch}")
        return self.chains[branch][-1]

    def reference(self, name: str) -> RefState | None:
        self.calls.append(f"reference {name}")
        return RefState(self.kinds.get(name, "BRANCH"), self.chains[name][-1]) if name in self.chains else None

    def descends_from(self, branch: str, ancestor: str) -> bool:
        self.calls.append(f"descends_from {branch}")
        return ancestor in self.chains[branch]

    def create_branch(self, branch: str, at: str) -> str:
        self.calls.append(f"create_branch {branch}")
        self.before("create_branch")
        if branch in self.chains:
            raise BranchExists(branch)
        self.chains[branch] = self.chains["main"][: self.chains["main"].index(at) + 1]
        self.tables[branch] = dict(self.tables["main"])
        self.created_at[branch] = at
        self.after("create_branch")
        return at

    def make_branch(self, branch: str, *, root: str | None = None) -> None:
        """A branch that another writer made: from main's head, or, with ``root``, from a history that main does not hold."""
        self.chains[branch] = [root] if root else list(self.chains["main"])
        self.tables[branch] = dict(self.tables["main"])
        self.created_at[branch] = self.chains[branch][-1]

    def make_tag(self, name: str, *, at: str) -> None:
        """A tag of another writer, at the hash ``at`` of main: a reference that is not a branch, whatever its name."""
        self.chains[name] = self.chains["main"][: self.chains["main"].index(at) + 1]
        self.tables[name] = dict(self.tables["main"])
        self.created_at[name] = at
        self.kinds[name] = "TAG"

    def delete_branch(self, branch: str, head: str) -> None:
        self.calls.append(f"delete_branch {branch}")
        if self.kinds.get(branch, "BRANCH") != "BRANCH":
            self.typed_misses.append(branch)
            return
        self.before("delete_branch")
        recorded = recorded_pair(self.state_dir, branch) if self.state_dir is not None else None
        if recorded != (branch, self.created_at.get(branch)):
            self.violations.append(f"{branch} was deleted while the state file named {recorded} and the branch was made at {self.created_at.get(branch)}")
        if self.chains[branch][-1] != head:
            raise BranchMoved(branch)
        if branch in self.unapplied_deletes:
            return
        del self.chains[branch], self.tables[branch]
        self.deleted.append(branch)
        self.after("delete_branch")

    def assign_branch(self, branch: str, expected_head: str, source: str, source_head: str) -> None:
        """Nessie's assignment: the branch takes exactly ``source_head``, a commit of ``source``, only while it is still at ``expected_head``."""
        self.calls.append(f"assign_branch {branch}")
        self.before("assign_branch")
        self.assignments.append((branch, expected_head, source, source_head))
        if self.chains[branch][-1] != expected_head:
            raise BranchMoved(branch)
        chain = self.chains[source]
        self.chains[branch] = chain[: chain.index(source_head) + 1]
        self.tables[branch] = dict(self.snapshots_at.get(source_head, self.tables[source]))
        self.after("assign_branch")

    def written_only_by(self, branch: str, head: str, base: str, writer: str) -> bool:
        self.calls.append(f"written_only_by {branch}")
        chain = self.chains[branch]
        if chain[-1] != head:
            return False
        for commit in reversed(chain):
            if commit == base:
                return True
            if self.writers.get(commit) != writer:
                return False
        return False

    def snapshot_ids(self, branch: str) -> dict[str, int]:
        self.calls.append(f"snapshot_ids {branch}")
        if self.on_snapshot_ids is not None:
            self.on_snapshot_ids(branch)
        return {name.removeprefix("raw_records."): snapshot for name, snapshot in self.tables[branch].items() if name.startswith("raw_records.")}

    def commit_table(self, branch: str, table: str, writer: str = "another-writer") -> None:
        """What a write does to its branch: the table has a new snapshot and the branch a new head, whose commit names the application that wrote it."""
        self.counter += 1
        self.tables[branch][f"raw_records.{table}"] = 1000 + self.counter
        self.chains[branch].append(f"{self.counter:064x}")
        self.writers[f"{self.counter:064x}"] = writer
        self.snapshots_at[f"{self.counter:064x}"] = dict(self.tables[branch])


class _Heads:
    """The heads of the branches as a mapping, for the tests that read or set one."""

    def __init__(self, catalog: FakeCatalog) -> None:
        self.catalog = catalog

    def __getitem__(self, branch: str) -> str:
        return self.catalog.chains[branch][-1]

    def __setitem__(self, branch: str, value: str) -> None:
        self.catalog.chains[branch].append(value)

    def __delitem__(self, branch: str) -> None:
        del self.catalog.chains[branch]

    def __contains__(self, branch: object) -> bool:
        return branch in self.catalog.chains

    def get(self, branch: str) -> str | None:
        return self.catalog.chains[branch][-1] if branch in self.catalog.chains else None


class FakeRecordJob(Interrupts):
    """The Spark record job as the load starts it. It reads the plan with the job's own parser and commits each table to the plan's branch under the
    application ID of its run, as the real job's commits carry it.

    ``during`` runs a hook just before a table is written, ``fail_before`` ends the job there with ``exit_code`` (the internal error by default),
    ``skip_tables`` and ``commits`` leave tables unwritten, ``reply`` replaces the standard output of a successful run, ``exit_code`` ends a run after its
    writes, and ``busy`` is a live Spark container.
    """

    def __init__(self, catalog: FakeCatalog) -> None:
        super().__init__()
        self.catalog = catalog
        self.calls: list[str] = []
        self.plans: list[job_rules.LoadPlan] = []
        self.busy = False
        self.runs = 0
        self.exit_code = 0
        self.fail_before = ""
        self.skip_tables: set[str] = set()
        self.commits = True
        self.during: dict[str, Callable[[str], None]] = {}
        self.reply: Callable[[job_rules.LoadPlan, str], str] | None = None
        self.on_require_idle: Callable[[], None] | None = None
        self.on_run: Callable[[], None] | None = None

    @property
    def writer(self) -> str:
        return f"local-{self.runs}"

    def require_idle(self) -> None:
        self.calls.append("require_idle")
        if self.busy:
            raise LoadError("the one Spark slot is held by spark_bronze: one Spark job runs at a time")
        if self.on_require_idle is not None:
            self.on_require_idle()

    def run(self, plan: str) -> JobReply:
        self.calls.append("run")
        self.before("run")
        self.runs += 1
        parsed = job_rules.parse_plan(plan)
        self.plans.append(parsed)
        if self.on_run is not None:
            self.on_run()
        for table in job_rules.TABLE_NAMES:
            if table in self.during:
                self.during[table](parsed.branch)
            if self.fail_before == table:
                return JobReply(self.exit_code or job_rules.EXIT_INTERNAL, "")
            if self.commits and table not in self.skip_tables:
                self.catalog.commit_table(parsed.branch, table, self.writer)
        self.after("run")
        if self.exit_code:
            return JobReply(self.exit_code, "")
        text = job_rules.result_line(parsed, self.writer) + "\n" if self.reply is None else self.reply(parsed, self.writer)
        return JobReply(0, text)


class FakeClock:
    """A clock that moves only when the code sleeps, so a deadline passes in a test without waiting."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
