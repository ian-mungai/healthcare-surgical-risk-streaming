"""The phase 4 host runner walks its cases in order, and each of its assertions fails for the fault it names.

Failure modes covered here, each against a stand-in of the host, of Airbyte, of Dagster, of Nessie and of S3 (the real ones are the lead's host run):

- The runner starts without ``INGESTION_HOST=1``, on an environment other than ``dev``, on a host that is not the run's instance or deployed commit, or goes on
  when the raw connection selects another set of files than the fixed sample or writes another bucket or prefix than the project's landing prefix.
- A sync that is not interrupted passes for the interrupted copy without saying so. The one exception is the owner-approved timing limit (Nov 26 2026): every
  payload had landed by the confirmed end of the first sync, cancelled or succeeded, and nothing was written after it; that run does not fail and is labelled
  as the limit. An unconfirmed end, another status, a part landed by a sync that succeeded, or a late write fails, and no failed case is labelled
  interrupted. A first sync that succeeded is not taken as the copy (its syncs are misnamed, so the pairings refuse them), or the sync after it passes
  though it copied or changed a version. A sync that copied nothing is named as one that copied.
  A sync that writes after that confirmation passes, whether the write shows between two listings or only in its stamp, or the quiet interval counts from the
  first listing instead of the confirmation. The cancel waits longer than it must after the first payload. The landed check of the resumed set excuses more
  than the object versions that the stopped sync left. The pairings are not told which syncs succeeded, or are told of one that did not. A failed check of
  the complete set leaves no word of why in the record, or a file name with it. The staging sampler exits dirty, does not cover a sync, or a disk reading is
  unreadable, and the measurement still passes.
- A third sync that copies bytes, repeats an earlier job or changes a version of landing/ or of the warehouse prefix passes for the idempotent copy.
- A second load of the same manifest makes a branch of its own or writes to the warehouse, and the idempotence assertion still passes.
- A planted file, load record, results folder or staging folder that the run did not create is deleted by its cleanup, or one that it did create stays, or an
  absence is read from a failed readback.
- The planted Spark case writes to the lake: the runner starts a Spark job other than the table checks job (which writes nothing), starts it with a writable
  staging volume, or deletes or puts an object under the warehouse prefix.
- The planted staging folder is not the one the controller's own code builds: it skips the gate (a substituted object version is staged), another file than the
  laboratory copy differs from the verified bytes, the plan is of another form, or a refused staging leaves a staged file behind.
- The runner's launch differs from the controller's own one-off by more than the slot, or the job's container outlives the case (a deadline, a lost reply), or
  a container of another launch is removed.
- A planted-file case that passes without the exact failed-check refusal and finding, or with a changed manifest inventory.
- The host script of the table checks job stops only the job's own process at its deadline, so a process that the job started is left; a job that ends leaves
  the processes that it started; a stop that did not prove every process of the job gone reads as a deadline or a judgment.
- A Dagster run or an Airbyte job that the run started is still running after a failure, or a success that arrives after the deadline passes.
- A Dagster launch whose reply is lost, or whose run ID is another run's, is taken as clean: each attempt is kept before it is sent and tagged with a token
  of its own, and any reply that is not whole and accepted makes the command not clean (clean slate), so it sends nothing more, keeps the attempt's entry
  open and ends with the fixed notice. A step of the cleanup that raises stops no other step.
- A host script that refuses a run folder, a receipt or a lookup shows content, or a lookup error (a permission error) reads as an absence.
- The planted Spark case's results or staging folder is not made by this run (exclusively) and is removed anyway, or stays; its check list holds fewer checks
  than the required ones for a table that is not the laboratory table.
- The job's output (its result holds the checks of two sealed tables, and its standard error can hold row text) leaves the host, or an unexpected word of a host
  script is taken for a judged result.
- A sampler that is started and fails to be ready is left running.
- The stop of a sampler kills it before it can write its end line, waits for one that ignores the signal without a limit, or calls it stopped while a process
  that it started (its SSH client) still runs; one sampler whose stop is not confirmed keeps the cleanup from stopping the next one.
- A sampler whose start was interrupted after its process was made counts as never started, so an unconfirmed stop of it is never tried again; a refused or
  interrupted signal skips the shared stop of that sampler and the stop of the ones after it; the signal goes to a process whose start time was not checked.
- An entry of the run folders that ends in the run's ID and is no folder of the run (a cut record, an empty folder, a file, bytes that are no text, another
  run's record) is counted before it is read, so the run's one good folder is refused, or two good folders are not.
- The held-out rule: a table check's counts or values reach the host's answer or the saved record (only check names and flags may). A receipt with a
  duplicated or a missing check passes, or a run folder with a secret-shaped text, another run's ID or another commit is copied into ``runs/``.

- Listed on Nov 27 2026, before the code, after a review of the cleanup: it stops workloads that wanted a replica before the run, so a start that the admission
  check refused, before anything was scaled, ends with a running Airbyte scaled to zero, and a run that was admitted scales down a worker that it inherited
  with none ready; the workloads cannot be read before the start and the run starts or stops the group all the same.

- Listed on Nov 27 2026, before the code, after the next review: a lost or failed SSH call to the group start or to the cancel of the run's own jobs, or any
  other call to the host, leaves what the command or SSH wrote in the log, the record or the console; a reply of the raw copy that is not one whole object of
  that command's fixed form (a stray line, another key, another type, a status of no list, an exit status that disagrees) is believed or kept; a launch or a
  termination keeps the web server's own error text.
- Listed with them, before the code: a reply or a host file that names a key twice is read by its second value, so a list of inherited workloads can drop one,
  which the cleanup then scales to zero while it reports success.

- Listed on Dec 1 2026, before the code, for the move onto the minimal record and the run registry: a record, its log or an attachment holds a reply value, a
  case number, a case file key or a fixture count; a folder or a planted version that the run did not make is removed, or one that it made is left and read back
  as gone; a command whose process never started counts as sent, so the cleanup stops or removes what the run never asked for; a failed or partial read passes,
  or sends a probe to another container, or takes a default for a value that was not read; the data of a web server reply that holds errors is used; a refusal
  that is read from both streams together passes with a stray line beside it; a Compose selector of the environment chooses the project.
- Listed on Dec 1 2026, before the code, after the first review: the cleanup's cancel of the raw copy takes every job of the shared ledger, so a job of an
  earlier run that blocked this run's start is cancelled and the cleanup passes; the fix names the run on each start and each cancel.

The runner is untracked (``tests/e2e/ingestion_host.py``), so these tests run only where it is on disk. The walk of the happy path is also the proof that every
name, attribute and call of the runner's flow fits together, which no other test reaches before the host run.
"""

from __future__ import annotations

import ast
import base64
import contextlib
import hashlib
import io
import json
import os
import re
import runpy
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from collections.abc import Callable, Sequence
from dataclasses import replace
from functools import partial
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from orchestration.surgical_risk.run_folder import error_code
from scripts import cleanup_engine, operator_output, results
from scripts import deadline as deadline_module
from scripts.deadline import Deadline
from scripts.held_output import describe
from scripts.ingestion import raw_copy
from scripts.ingestion import table_checks as checks
from scripts.ingestion.connection import fixed_sample_selection
from scripts.ingestion.landing import LANDING_PREFIX
from scripts.ingestion.manifest import MANIFEST_PREFIX, ManifestRef, publish_manifest
from scripts.ingestion.raw_copy import JobLedger
from scripts.ingestion.record_load import RefState
from scripts.ingestion.store import ObjectVersion
from scripts.process import CompletedProcess, run_command
from scripts.stack import spark_slot
from scripts.stack.groups import Settings
from scripts.stack.groups import main as group_command
from scripts.stack.groups_k3s import HttpsTransport, KubernetesConfig, KubernetesControl
from scripts.stack.job_workloads import job_command, profile_of_job, service_of
from scripts.stack.limits import load_limits
from scripts.stack.nessie import CONTENT_NOT_FOUND, NessieError, Reference
from scripts.stack.spark_slot import OWNER_LABEL, SLOT_NAME
from spark import table_checks as rules
from tests.fast import host_target, own_process, run_minimal, run_registry, run_save, test_raw_copy
from tests.fast.ingestion_support import Landed, digest, landed_set, list_text_for, synthetic_pin
from tests.fast.job_pod_support import SCRIPT, kubectl_over, load_script
from tests.fast.memory_store import MemoryStore
from tests.fast.record_support import FakeClock
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.fast.test_groups_k3s import Cluster, control

ROOT = Path(__file__).resolve().parents[2]
RUNNER = ROOT / "tests" / "e2e" / "ingestion_host.py"
SAMPLE = sorted(fixed_sample_selection().source_keys)
SOURCE_PREFIX = "vitaldb/1.0.0/"
HASH_BEFORE, HASH_AFTER, BRANCH_HEAD = "a" * 64, "b" * 64, "c" * 64
PLANTED_SNAPSHOT = 99
SNAPSHOTS = {"clinical_data": 11, "lab_data": 12, "track_list": 13}
REQUIRED = {
    "clinical_data": ("staged file", "snapshot", "columns", "row count", "key multiset", "row payload"),
    "lab_data": ("staged file", "snapshot", "columns", "row count", "key multiset", "row payload"),
    "track_list": ("snapshot", "columns", "row count", "rows digest"),
}
LAB_FAULT = ("row count", "key multiset", "row payload")
COMMIT = "1" * 40
INSTANCE = "i-0123456789abcdef0"
TOKEN = "abcd1234"  # noqa: S105 - the run token of a stand-in, no secret
# The last line of a raw copy command that finished (``scripts.held_output``), and the rows of a wait whose sync failed and of a cleanup that left jobs.
FINISHED = results.line("exited_0")
SYNC_FAILED = "raw_copy_the_sync_ended_without"
RUN_ID = "run_20261125_abcd1234"
PLANT_PREFIX = f"{LANDING_PREFIX}p4_host_{TOKEN}/"
LOAD_RECORD = f"/opt/dagster/runs/record_loads/{RUN_ID}.load_record.json"
# A load record of the controller's form (scripts/ingestion/table_checks.py), synthetic.
LOAD_RECORD_DOCUMENT: dict[str, Any] = {
    "format": "load_record_2",
    "branch": f"load_{RUN_ID}",
    "branch_hash": "c" * 64,
    "base_hash": "a" * 64,
    "manifest": {"bucket": "example-bucket", "key": "manifests/x.json", "version_id": "v1", "sha256": "d" * 64},
    "tables": {"clinical_data": 11, "lab_data": 12, "track_list": 13},
}
STAGING = f"/opt/dagster/staging/p4_host_{TOKEN}_fault"


def running(pid: int, seconds: float = 2.0) -> bool:
    """Whether the process ``pid`` is still there after ``seconds``: a process that a stop just killed can take a moment to be reaped by its new parent."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        if time.monotonic() >= deadline:
            return True
        time.sleep(0.05)


def with_job(command: str, job: str = "3") -> tuple[str, ...]:
    """The arguments of a command of the raw copy as the runner sends them: the job that a command about one job names, and the run's token for every command
    that the raw copy requires it of."""
    named = (command, "--job", job) if command in ("wait", "cancel", "record") else (command,)
    return (*named, "--run", TOKEN) if command in ("start", "wait", "cancel", "record") else named


def gate_of(module: ModuleType, context: Any) -> Any:
    """The stand-in context's gate. The capability structure (owner, Dec 4 2026 11:33 PST): the gate alone holds the host, so a stand-in context that names
    its host (``host=``) gets a new clean gate that holds it, and the context keeps no host of its own."""
    host = vars(context).pop("host", None) if isinstance(context, SimpleNamespace) else None
    if getattr(context, "evidence", None) is None:
        # A stand-in with no host gets an empty one: any send through its handle then fails.
        context.evidence = module.CommandGate(host=SimpleNamespace() if host is None else host)
    return context.evidence


def in_step(gate: Any, action: Callable[[], Any]) -> Any:
    """Run ``action`` inside a gated step of ``gate``, as the runner runs every step, and give its own result (the gate's judgment of it is not the
    test's): its code reaches the host only through the gate's step handle."""
    result: list[Any] = []

    def step() -> bool:
        result.append(action())
        return True

    gate.run_step(gate.gated(step))
    return result[0]


def in_gated_step(module: ModuleType, step: Callable[..., Any], context: Any, *args: Any) -> Any:
    """A step of the runner run as the runner runs a step that can start, stop or delete: inside a gated step of the context's gate (lead rule C2), a new
    clean gate that holds the stand-in's host when the context has none (``gate_of``). Gives the step's own result, or raises its exception; the gate's
    judgment of it is not the test's."""
    gate = gate_of(module, context)
    result: list[Any] = []

    def action() -> bool:
        result.append(step(context, *args))
        return True

    gate.run_step(gate.gated(action))
    return result[0]


def dagster_step(test: unittest.TestCase, module: ModuleType, context: Any) -> bool:
    """The Dagster step of the teardown as a gated step of the command's gate. The capability structure: a gated step of a command that is not clean never
    runs (``NotClean``), so it sends nothing and checks nothing; that counts as a failed cleanup."""
    if context.evidence.clean:
        ended: bool = in_gated_step(module, module.end_dagster_runs, context)
        return ended
    with test.assertRaises(module.NotClean):
        in_gated_step(module, module.end_dagster_runs, context)
    return False


def prove(module: ModuleType, gate: Any, attempt: Any, run: str) -> None:
    """Prove ``run`` for ``attempt`` as the gate's launch does after a whole launch reply in time: a whole read of the run's own record, then the credit of
    the run, through the gate's one judge. The test sets the gate's attempt and credit by their private names: only a launch does that in the runner."""
    gate._attempts[attempt.token] = attempt
    in_step(gate, lambda: gate.record(attempt, run, Deadline(60)))
    gate._accept(True, None, module.Credit(proven=(run, attempt)))


def minimal() -> run_minimal.MinimalRecord:
    """A minimal record of the runner for a test that calls one of its steps alone."""
    return run_minimal.MinimalRecord(feature="fast test", slug="ingestion_host", rerun="none", sources=(RUNNER, Path(__file__)))


def refused_nothing() -> Callable[[], None]:
    """A mark of a command that a stand-in sends: nothing to keep and nothing to take back."""
    return lambda: None


def run_owner() -> str:
    """The owner value that the runners' launch helper puts on this process's Spark containers."""
    return str(import_runner("spark_launch").RUN_OWNER)


def owner_of(job: list[str]) -> str:
    return job[job.index("--label") + 1].removeprefix(f"{OWNER_LABEL}=")


def job_words(module: Any, folder: str) -> list[str]:
    """The words of the one launch of the planted job, as the runner's launch gives them to the host."""
    seen: list[list[str]] = []

    def run(args: list[str], timeout: float) -> tuple[int, str, str]:
        if args[:2] == ["docker", "compose"]:
            seen.append(list(args))
            return 0, "judged", ""
        return 0, "", ""

    module.launch_table_check_job(run, ["docker", "compose"], "surgical_risk", folder)
    (job,) = seen
    return job


def good_tables(*, failed: tuple[tuple[str, str], ...] = ()) -> list[dict[str, Any]]:
    return [{"table": table, "checks": [{"name": name, "passed": (table, name) not in failed} for name in names]} for table, names in REQUIRED.items()]


def full_id(name: str) -> str:
    """A full container ID of 64 hexadecimal characters for a stand-in container's name."""
    return hashlib.sha256(name.encode()).hexdigest()


class World:
    """The host as the runner sees it: one bucket, Airbyte's syncs, Dagster's runs, Nessie and the host's files, with a switch for each fault."""

    def __init__(self) -> None:
        self.store = MemoryStore("example-bucket")
        self.syncs = 0
        self.started_jobs: list[int] = []
        self.main = HASH_BEFORE
        self.merged = False
        self.branch = ""
        self.selection_ok = True
        self.destination_ok = True
        self.interruptible = True
        self.second_load_branches = False
        self.planted_merges = False
        self.delete_fails = False
        self.faults: set[str] = set()
        self.table_check_runs = 0
        self.expected: dict[str, bytes] = {}
        self.runs: dict[str, tuple[str, dict[str, Any]]] = {}
        self.final: set[str] = set()
        self.terminated: list[str] = []
        self.open_jobs: set[int] = set()
        self.cluster = Cluster()
        # The ingestion group as the deploy leaves it: stopped, so Airbyte answers nothing until the group command starts it.
        self.ingestion_up = False
        # The workloads that want a replica before the run starts the group, as the code location lists them.
        self.wanted_before: list[str] = []
        self.group_commands: list[list[str]] = []
        # What had happened when each group command was sent: the job pod commands, the syncs and the cancel of the run's own jobs.
        self.at_group_commands: list[tuple[int, int, bool]] = []
        self.job_pod_commands: list[tuple[list[str], str | None, float]] = []
        # What the run had started when each job pod command was sent: its syncs and its Dagster runs.
        self.started_at_job_pods: list[tuple[int, int]] = []
        # The job pods that the run's first sync makes, and the failures of the cluster that start with it.
        self.pods_made_by_sync: dict[str, str] = {}
        self.sent: dict[int, int] = {}
        self.checks: dict[str, bool] = {}
        self.calls: list[str] = []
        self.sha = hashlib.sha256(b"manifest").hexdigest()
        self.files: dict[str, str] = {}
        self.receipts: dict[str, dict[str, Any]] = {}
        self.removed: list[str] = []
        self.deleted: list[tuple[str, str]] = []
        self.puts: list[tuple[str, str]] = []
        self.staged: dict[str, str] = {}
        self.containers: dict[str, str] = {}
        self.spark_jobs: list[list[str]] = []
        self.compose_runs: list[list[str]] = []
        self.catalog_writes: list[str] = []
        self.disk_reads = 0
        self.paired: dict[str, str] = {}
        self.stopped_payloads: set[tuple[str, str]] = set()
        self.left_over_seen: list[frozenset[tuple[str, str]]] = []
        self.write_in_settle = False
        self.sleeps: list[float] = []
        self.cancelled = False
        self.settled = False
        self.clock_offset = 0.0
        self.stalled = False
        self.slow_listing = 0.0
        self.polls_before_a_payload = 0
        self.sleeps_before_the_cancel: list[float] = []
        self.settle_sleeps: list[float] = []
        self.pairings_named: list[list[str]] = []
        self.recorded: set[str] = set()
        listed = self.store.list_versions

        def list_versions(prefix: str) -> Any:
            if prefix == LANDING_PREFIX and self.slow_listing:
                self.clock_offset, self.slow_listing = self.clock_offset + self.slow_listing, 0.0
            return listed(prefix)

        self.store.list_versions = list_versions  # type: ignore[method-assign]
        self.launch_seen: list[bool] = []
        self.run_tokens: dict[str, str] = {}
        self.finished_ids: list[str] = []
        self.outcomes: dict[str, dict[str, Any] | None] = {}
        self.read_runs: set[str] = set()
        self.raw_copy_inputs: list[str] = []
        self.folders: set[str] = set()
        # The identity (``"<device>:<inode>"``) of each folder at its path, and each removal as the path and the identity that it was asked for.
        self.identities: dict[str, str] = {}
        self.removals: list[tuple[str, str]] = []
        self.sampler_stops = 0
        self.record_jobs: list[int] = []
        self.raw_copy_runs: list[tuple[str, str]] = []
        self.node_listing: tuple[int, str] | None = None
        self.foreign_versions: list[tuple[str, str]] = []
        self.sampler_starts = 0
        self.sampler_readies = 0
        self.instance, self.pinned = INSTANCE, False
        self.commit = COMMIT

    def landed_key(self, sync: int, source_key: str) -> str:
        """Each sync lands its files under a folder of its own, as the pinned destination does."""
        return f"{LANDING_PREFIX}sync_{sync}/{source_key}"

    def land(self, sync: int, count: int, *, completed: bool) -> None:
        """Land the first ``count`` payloads of one sync. Only a sync that completes writes the metadata that pairs them."""
        for number, key in enumerate(SAMPLE[:count]):
            landed = self.landed_key(sync, key)
            if not any(item.key == landed for item in self.store.list_versions(landed)):
                data = f"payload {number}".encode()
                self.store.put_object(landed, data)
                self.expected[key] = data
        if completed:
            self.recorded.add(str(sync))
            self.store.put_object(f"{LANDING_PREFIX}sync_{sync}/meta.jsonl", b"{}")
            self.paired = {key: self.landed_key(sync, key) for key in SAMPLE[:count]}
        if count and "plant_prefix_taken" in self.faults and not self.store.list_versions(f"{PLANT_PREFIX}foreign"):
            self.store.put_object(f"{PLANT_PREFIX}foreign.jsonl", b"not the run's")


class FakeAws:
    def __init__(self, world: World) -> None:
        self.world = world

    def call(self, *arguments: str, **options: Any) -> Any:
        if arguments[1] == "put-object":
            key = arguments[arguments.index("--key") + 1]
            version = self.world.store.put_object(key, Path(arguments[arguments.index("--body") + 1]).read_bytes())
            self.world.puts.append((key, version.version_id))
            if "manifest_added_during_the_planting" in self.world.faults and not self.world.store.list_versions(f"{MANIFEST_PREFIX}another/"):
                self.world.store.put_object(f"{MANIFEST_PREFIX}another/another.json", b"a manifest that the run did not make")
            if "landing_changed_during_the_planting" in self.world.faults and not self.world.store.list_versions(f"{LANDING_PREFIX}another_sync/"):
                self.world.store.put_object(f"{LANDING_PREFIX}another_sync/another.jsonl", b"a payload that the run did not make")
            if "another_version_of_a_planted_key" in self.world.faults and not self.world.foreign_versions:
                self.world.foreign_versions.append((key, self.world.store.put_object(key, b"not the run's").version_id))
            if "foreign_in_plant_prefix" in self.world.faults and not self.world.store.list_versions(f"{PLANT_PREFIX}foreign"):
                self.world.store.put_object(f"{PLANT_PREFIX}foreign.jsonl", b"not the run's")
            return {"VersionId": version.version_id}
        if arguments[1] == "delete-object":
            key, version_id = arguments[arguments.index("--key") + 1], arguments[arguments.index("--version-id") + 1]
            self.world.deleted.append((key, version_id))
            if not self.world.delete_fails:
                self.world.store.remove_version(key, version_id)
        return {}


class FakeClient:
    """The catalog client's calls that write: no case of the runner may make one, so each is kept."""

    def __init__(self, world: World) -> None:
        self.world = world

    def request(self, method: str, path: str, body: Any = None, query: Any = None) -> Any:
        return {"content": {"type": "ICEBERG_TABLE", "id": "id_1", "snapshotId": PLANTED_SNAPSHOT}}

    def create_reference(self, kind: str, name: str, source: Reference) -> Reference:
        self.world.catalog_writes.append(f"create_reference {name}")
        return Reference(kind, name, source.hash)

    def delete_reference(self, name: str, hash_value: str, kind: str | None = None) -> None:
        self.world.catalog_writes.append(f"delete_reference {name}")


class FakeNessie:
    def __init__(self, world: World) -> None:
        self.world = world
        self.client = FakeClient(world)

    def head(self, name: str) -> str:
        return self.world.main if name == "main" else BRANCH_HEAD

    def reference(self, name: str) -> RefState | None:
        if name == self.world.branch and "spark_moves_load_branch" in self.world.faults and self.world.spark_jobs:
            return RefState("BRANCH", "8" * 64)
        hidden = "second_load_hidden_branch" in self.world.faults and name.startswith("load_run_") and name != f"load_{RUN_ID}"
        if name == self.world.branch or hidden or (self.world.second_load_branches and name.startswith("load_run_") and name != f"load_{RUN_ID}"):
            return RefState("BRANCH", BRANCH_HEAD)
        return None

    def snapshot_ids(self, name: str) -> dict[str, int]:
        if name == "main" and self.world.merged and "wrong_snapshots" in self.world.faults:
            return {**SNAPSHOTS, "clinical_data": 999}
        return dict(SNAPSHOTS) if name == self.world.branch or (name == "main" and self.world.merged) else {}

    def table_keys(self, name: str) -> list[str]:
        early = "raw_on_main_early" in self.world.faults and bool(self.world.branch)
        return [f"raw_records.{table}" for table in SNAPSHOTS] if name == "main" and (self.world.merged or early) else []

    def has_recorded_manifest(self, sha256: str) -> bool:
        return self.world.merged and sha256 == self.world.sha


def group_action(module: ModuleType, args: list[str]) -> str:
    """What a command in the code location asks of the ingestion group: the read of the wanted workloads, its start or its stop. Empty for any other."""
    if args[:3] == ["python", "-m", "scripts.stack.groups"]:
        return args[3]
    scripts = {getattr(module, "WANTED_WORKLOADS_SCRIPT", None): "wanted", getattr(module, "STOP_KEEPING_SCRIPT", None): "down"}
    return scripts.get(args[2], "") if args[:2] == ["python", "-c"] else ""


def build(module: ModuleType, world: World) -> type:
    class FakeHost(module.Host):  # type: ignore[name-defined,misc]
        context: Any

        def __init__(self) -> None:
            self.world = world
            self.port = 3000
            self.compose = ["docker", "compose"]
            self.bucket = "example-bucket"
            self.project = "surgical_risk"
            self.instance, self.pinned = INSTANCE, False

        def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None) -> tuple[int, str, str]:
            # The stand-in sends every command that it is given, so the command's mark is made.
            if mark is not None:
                mark()
            if args[:2] == ["docker", "compose"] and "run" in args:
                world.compose_runs.append(list(args))
            if args[:2] == ["python3", "-c"] and len(args) == 7:
                return self.planted_job(args)
            if args[:3] == ["docker", "container", "ls"]:
                if "spark_slot_held" in world.faults:
                    world.containers.setdefault("another_launch", "another_owner")
                if "spark_listing_fails" in world.faults and world.spark_jobs:
                    return 1, "", ""
                # The slot listing gives each container's full ID (``--no-trunc``); this stand-in derives it from the container's name.
                return 0, "".join(f"{full_id(name)}|exited|{held}\n" for name, held in world.containers.items()), ""
            if args[:4] == ["docker", "container", "rm", "--force"]:
                name = next((name for name in world.containers if full_id(name) == args[-1]), args[-1])
                world.calls.append(f"container_rm {name}")
                if "spark_container_stays" not in world.faults:
                    world.containers.pop(name, None)
                return 0, "", ""
            if "--quiet" in args:
                return 0, f"{full_id('service')}\n", ""
            if "inspect" in args:
                return 0, "healthy\n", ""
            if "port" in args:
                return 0, "127.0.0.1:3000\n", ""
            if args[:3] in (["python3", "-I", "-"], ["k3s", "kubectl", "delete"]) or args[:4] == ["k3s", "kubectl", "get", "pods"]:
                return self.job_pod_command(args, stdin, timeout)
            if args[:3] == ["k3s", "kubectl", "get"]:
                code, listing = world.node_listing or (0, "node/node-1\nnode/node-2\n" if "two_nodes" in world.faults else "node/node-1\n")
                return code, listing, ""
            if args[0] == "cat" and args[1].endswith("instance-id"):
                return 0, f"{world.instance}\n", ""
            if args[0] == "df":
                world.disk_reads += 1
                if "disk_unreadable_between" in world.faults and world.disk_reads == 2:
                    return 1, "", ""
                return 0, "    Avail   1B-blocks\n      123       456\n", ""
            return 0, "", ""

        def job_pod_command(self, args: list[str], stdin: str | None, timeout: float) -> tuple[int, str, str]:
            """Airbyte's job pods on the host. The script that a caller sends to the host's interpreter runs here as it was sent, with a ``kubectl`` over
            the stand-in cluster. A ``kubectl`` command that selects does what ``kubectl`` does: it lists the pods that match and then deletes each by its name,
            with no precondition, so a test sees what such a command takes."""
            world.job_pod_commands.append((list(args), stdin, timeout))
            world.started_at_job_pods.append((world.syncs, len(world.runs)))
            plain = kubectl_over(world.cluster, world.faults)

            def kubectl(arguments: list[str], body: str | None, seconds: float) -> tuple[int | None, str]:
                answer = plain(arguments, body, seconds)
                if "job_pod_ends_late" in world.faults and arguments[0] == "get":
                    for name in [name for name, phase in world.cluster.pods.items() if phase == "Running"]:
                        world.cluster.change(name, "Succeeded")
                return answer

            if args[0] == "python3":
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    code = load_script(stdin)["main"](args[3:], kubectl=kubectl, clock=module.time.monotonic, sleep=module.time.sleep)
                return code, output.getvalue(), ""
            listing = "/api/v1/namespaces/airbyte/pods?labelSelector=airbyte%3Djob-pod"
            status, answer = world.cluster.request("GET", listing)
            found = {item["metadata"]["name"]: item["status"]["phase"] for item in answer["items"]} if status == 200 else {}
            if args[2] == "get":
                return 0 if status == 200 else 1, "".join(f"{name}={phase}\n" for name, phase in found.items()), ""
            wanted = args[args.index("--field-selector") + 1].removeprefix("status.phase=")
            codes = [world.cluster.request("DELETE", f"/api/v1/namespaces/airbyte/pods/{name}")[0] for name, phase in found.items() if phase == wanted]
            return int(status != 200 or any(code != 200 for code in codes)), "", ""

        def planted_job(self, args: list[str]) -> tuple[int, str, str]:
            """The host script that runs the table checks job and hands its reply to the judge in the code location: the stand-in plays both."""
            job, judge = json.loads(args[5]), json.loads(args[6])
            world.spark_jobs.append(job)
            world.compose_runs.append(job)
            owner = owner_of(job)
            staging, run_folder = judge[-2], judge[-1]
            if "spark_slot_busy" in world.faults:
                world.containers["another_launch"] = "another_owner"
                return 1, "slot_busy", ""
            if "spark_job_deadline" in world.faults:
                world.containers["this_launch"] = owner
                return 1, "job_deadline", ""
            if "spark_container_stays" in world.faults or "spark_listing_fails" in world.faults:
                world.containers["this_launch"] = owner
            if "spark_unknown_word" in world.faults:
                return 0, "judged and 12 rows", ""
            if "spark_moves_main" in world.faults:
                world.main = "e" * 64
            if "spark_refused_before_spark" in world.faults or staging not in world.staged or job[-1] != f"/staging/{staging.rsplit('/', 1)[-1]}":
                return 1, "result_refused", ""
            passed = "spark_passes" in world.faults
            if passed:
                world.receipts[f"{run_folder}/table_checks.json"] = {
                    "passed": True,
                    "merged": False,
                    "merged_hash": "",
                    "main_hash_before": "",
                    "tables": good_tables(),
                }
                world.files[f"{run_folder}/table_checks.json"] = "{}"
                return 0, "judged", ""
            kept = ["check_failed_key_multiset", "check_failed_row_count", "check_failed_row_payload"]
            if "spark_clinical_fails" in world.faults:
                kept.append("check_failed_rows_digest")
            world.files[f"{run_folder}/job_output.txt"] = "".join(f"{code}\n" for code in kept)
            return 1, "result_refused", ""

        def in_code(self, args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None) -> tuple[int, str, str]:
            world.calls.append(" ".join(args[:3]))
            if mark is not None:
                mark()
            if args[:2] == ["python", "-c"] and args[-1] == "RECORD_LOAD_DIR":
                return 0, "unset\n", ""
            if args[:3] == ["python", "-m", "scripts.stack.groups"] or (args[:2] == ["python", "-c"] and group_action(module, args)):
                return self.group_command(list(args), timeout)
            if args[:2] == ["python", "-c"] and args[2] == getattr(module, "STAGE_PLANTED_LAB_SCRIPT", None):
                if "stage_refused" in world.faults:
                    return 1, "refused", ""
                if args[4] not in world.folders or args[3] not in world.files:
                    return 1, "refused", ""
                world.staged[args[4]] = args[3]
                world.files[f"{args[4]}/plan.json"] = "{}"
                return 0, "staged", ""
            if args[:2] == ["printenv", "PLATFORM_COMMIT"]:
                return 0, f"{world.commit}\n", ""
            return 0, "", ""

        def group_command(self, args: list[str], timeout: float) -> tuple[int, str, str]:
            """The group commands in the code location: the read of the workloads that want a replica, and the answers and exit statuses of the start and the
            stop of ``scripts.stack.groups``."""
            world.group_commands.append(args)
            world.at_group_commands.append((len(world.job_pod_commands), world.syncs, not world.open_jobs))
            action = group_action(module, args)
            if action == "wanted":
                if "wanted_fails" in world.faults:
                    return 1, '{"status": "failed"}\n', ""
                reply = json.dumps({"status": "ok", "workloads": world.wanted_before}) + "\n"
                return 0, "a stray line before the reply\n" + reply if "wanted_garbled" in world.faults else reply, ""
            if action == "up":
                if "group_up_waits" in world.faults:
                    return 75, "", "groups: waits: group ingestion waits\n"
                if "group_up_fails" in world.faults:
                    return 1, "", "groups: refused: GroupError\n"
                said = "nothing to start" if world.ingestion_up else "started airbyte_server, airbyte_workload_launcher"
                world.ingestion_up = True
                return 0, f"groups: admission: group ingestion admitted\ngroups: group ingestion is up: {said}\n", ""
            if "group_down_fails" in world.faults:
                return 1, '{"status": "failed"}\n', ""
            world.ingestion_up = False
            return 0, '{"status": "ok", "stopped": 2}\n', ""

        def plant_load_record(self, source: str, target: str, budget: float = 0) -> bool:
            if source not in world.files or target in world.files or ("write_refused" in world.faults and target.endswith("_planted.load_record.json")):
                return False
            world.files[target] = "the changed copy"
            return True

        def taken(self, path: str) -> bool:
            return path in world.files or path in world.folders or any(name.startswith(path + "/") for name in world.files)

        def folder_held(self, path: str, budget: float = 0) -> bool | None:
            if "folder_held_unreadable" in world.faults or path in world.files:
                return None
            return self.taken(path)

        def entries(self, path: str, budget: float = 0) -> int | None:
            if "entries_unreadable" in world.faults:
                return None
            return sum(1 for name in world.files if name.startswith(path + "/"))

        def make_folder(self, path: str, budget: float = 0) -> tuple[int, str | None]:
            if "mkdir_lost" in world.faults:
                world.folders.add(path)
                return 255, None
            if self.taken(path):
                return 1, None
            world.folders.add(path)
            world.identities[path] = f"2049:{7000 + len(world.identities)}"
            if "mkdir_no_identity" in world.faults:
                return 0, None
            identity = world.identities[path]
            if "folder_replaced" in world.faults:
                # Another directory takes the path after the run's create read its identity: same path, another inode.
                world.identities[path] = f"2049:{9000 + len(world.identities)}"
            return 0, identity

        def delete_folder(self, path: str, identity: str, budget: float = 0) -> bool:
            world.calls.append(f"remove {path}")
            world.removals.append((path, identity))
            if self.taken(path) and world.identities.get(path) != identity:
                return False
            if "planted_record_stays" in world.faults and path.endswith("_record"):
                return True
            if "results_dir_stays" in world.faults and "table_checks_planted_" in path:
                return True
            if "staging_stays" in world.faults and path.startswith("/opt/dagster/staging/"):
                return True
            world.removed.append(path)
            world.folders.discard(path)
            for name in [name for name in world.files if name.startswith(path + "/")]:
                del world.files[name]
            return True

        def kept_output_is(self, path: str, codes: Sequence[str], budget: float = 0) -> bool:
            return world.files.get(path) == "".join(f"{code}\n" for code in codes)

        def receipt_flags(self, path: str, budget: float = 0) -> dict[str, Any] | None:
            return world.receipts.get(path)

        def ssh_prefix(self) -> list[str]:
            return ["ubuntu@stand-in"]

        def _raw_copy_call(self, arguments: tuple[str, ...], *, stdin: str | None, timeout: float, mark: Any) -> tuple[int, dict[str, Any], str]:
            """The runner's transport of the raw copy (``Host._raw_copy_call``) with the raw copy stood in: the gate gives the secret before and judges the
            reply after (``CommandGate.raw_copy``), as on the host."""
            world.raw_copy_inputs.append(stdin or "")
            return self.raw_copy_reply(*arguments, mark=mark)

        def raw_copy_reply(self, *arguments: str, mark: Any = None) -> tuple[int, dict[str, Any], str]:
            if mark is not None:
                mark()
            world.calls.append(f"raw_copy {arguments[0]}")
            if arguments[0] in ("start", "wait", "cancel"):
                world.raw_copy_runs.append((arguments[0], arguments[arguments.index("--run") + 1] if "--run" in arguments else ""))
            if not world.ingestion_up:
                return 1, {}, "Airbyte did not answer"
            if arguments[0] == "status":
                found = {
                    "selection_is_fixed_sample": world.selection_ok,
                    "destination_is_project_landing": world.destination_ok,
                    "files": 12,
                    "active_jobs": 0,
                }
                return 0, found, "ok"
            if arguments[0] == "start":
                world.syncs += 1
                job = world.syncs
                if job == 1:
                    for name, phase in world.pods_made_by_sync.items():
                        world.cluster.job_pod(name, phase)
                    if "job_pod_delete_fails" in world.faults:
                        world.cluster.fail["pods/"] = 403
                    if "job_pod_listing_fails" in world.faults:
                        world.cluster.fail["/pods?"] = 500
                    if "garbled_from_the_sync" in world.faults:
                        world.faults.add("job_pod_listing_garbled")
                if job == 3 and "resync_same_job" in world.faults:
                    job = 2
                world.open_jobs.add(job)
                world.started_jobs.append(job)
                world.sent[job] = (700 if "resync_copies_bytes" in world.faults else 0) if world.syncs == 3 else 5000
                first_is_whole = not world.interruptible or "stopped_sync_saved_its_checkpoint" in world.faults
                if world.syncs == 2 and ((first_is_whole and "next_sync_copies_again" not in world.faults) or "next_sync_counts_no_byte" in world.faults):
                    world.sent[job] = 0
                if world.syncs == 1 and "first_payload_appears_late" in world.faults:
                    world.polls_before_a_payload = 2
                elif world.syncs == 1:
                    whole = first_is_whole or "all_landed_when_asked" in world.faults
                    world.land(1, 12 if whole else 3, completed=first_is_whole)
                elif world.syncs == 2 and (not first_is_whole or "next_sync_copies_again" in world.faults):
                    world.land(2, 12, completed=True)
                if world.syncs == 2 and "next_sync_adds_a_version" in world.faults:
                    world.store.put_object(world.landed_key(2, "an_added_payload"), b"added by a sync that should copy nothing")
                if world.syncs == 3 and "resync_adds_version" in world.faults:
                    world.store.put_object(world.landed_key(2, SAMPLE[0]), b"again")
                if world.syncs == 3 and "warehouse_changes_on_resync" in world.faults:
                    world.store.put_object("warehouse/raw_records/clinical_data/data_2.parquet", b"more")
                if "start_lost_reply" in world.faults and world.syncs == 3:
                    return 255, {}, "unreadable_reply"
                return 0, {"job": job}, "ok"
            job = int(arguments[arguments.index("--job") + 1]) if "--job" in arguments else 0
            if arguments[0] == "cancel":
                world.open_jobs.discard(job)
                world.sleeps_before_the_cancel = list(world.sleeps)
                for fault, count in (("rest_lands_during_the_cancel", 12), ("more_lands_during_the_cancel", 9)):
                    if fault in world.faults:
                        world.land(1, count, completed=False)
                if "stamped_after_the_confirmation" in world.faults:
                    world.land(1, 4, completed=False)
                    stored = world.store.history[world.landed_key(1, SAMPLE[3])]
                    stored[-1].version = replace(stored[-1].version, last_modified="2100-01-01T00:00:00Z")
                world.write_in_settle = "writes_after_the_confirmed_end" in world.faults
                world.slow_listing = 20.0 if "slow_first_listing" in world.faults else 0.0
                world.stopped_payloads = {(item.key, item.version_id) for item in world.store.list_versions(f"{LANDING_PREFIX}sync_1/")}
                world.cancelled = True
                if "cancel_unconfirmed" in world.faults:
                    return 1, {}, "raw_copy refused: job_still_active"
                ended = "cancelled" if world.interruptible else "succeeded"
                for fault, status in (("first_sync_ended_failed", "failed"), ("first_sync_succeeded_with_a_part", "succeeded")):
                    if fault in world.faults:
                        ended = status
                return 0, {"job": job, "status": ended}, "ok"
            if arguments[0] == "wait":
                if "retry_wait_fails" in world.faults and job == 2:
                    return 1, {"job": job, "status": "failed"}, "ok"
                world.open_jobs.discard(job)
                return 0, {"job": job, "status": "succeeded"}, "ok"
            world.record_jobs.append(job)
            return 0, {"jobId": job, "status": "succeeded", "rowsSynced": 11, "bytesSynced": world.sent.get(job, 5000)}, "ok"

        def _launch_reply(self, job: str, config: dict[str, Any], token: str, mark: Any, budget: float = 0) -> tuple[str, Any]:
            mark()
            world.launch_seen.append(token in self.context.evidence.attempts)
            run = f"dagster_run_{len(world.runs) + 1}"
            world.runs[run] = (job, config)
            world.run_tokens[run] = token
            if "launch_reply_lost" in world.faults and job == "record_load_job":
                return "", None
            named = "foreign_run_1" if "launch_returns_foreign_run" in world.faults and job == "record_load_job" else run
            return "200", {"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": named}}}}

        def finished(self, run_id: str) -> dict[str, Any] | None:
            """What the run did once it ran, once: its final facts, or None for a run that never ends."""
            world.finished_ids.append(run_id)
            job, config = world.runs[run_id]
            if job == "record_load_job" and "load_never_ends" in world.faults and not world.branch:
                return None
            world.final.add(run_id)
            if job == "table_checks_job":
                path = config["ops"]["table_checks_step"]["config"]["load_record"]
                planted = "_planted" in path
                if planted and not world.planted_merges:
                    if "planted_moves_main" in world.faults:
                        world.main = "e" * 64
                    return {"status": "FAILURE", "tags": []}
                world.table_check_runs += 1
                if world.table_check_runs == 2 and "second_checks_move_main" in world.faults:
                    world.main = "f" * 64
                else:
                    world.merged, world.main = True, HASH_AFTER
                    tables = good_tables(failed=(("clinical_data", "row count"),) if "failed_flag" in world.faults else ())
                    if "duplicate_check" in world.faults:
                        tables[0]["checks"].append(dict(tables[0]["checks"][0]))
                    if "missing_table" in world.faults:
                        tables = tables[:2]
                    world.receipts[f"{module.RESULTS_ROOT}/{world.sha}/table_checks.json"] = {
                        "passed": "failed_flag" not in world.faults,
                        "merged": True,
                        "merged_hash": HASH_AFTER,
                        "main_hash_before": HASH_BEFORE,
                        "tables": tables,
                    }
                if world.table_check_runs == 2 and "second_checks_write_warehouse" in world.faults:
                    world.store.put_object("warehouse/raw_records/clinical_data/data_3.parquet", b"more")
                return {"status": "SUCCESS", "tags": []}
            given = config["ops"]["load_record_tables"]["config"]["run_id"]
            first = not world.branch
            world.branch = world.branch or f"load_{given}"
            if first:
                world.store.put_object("warehouse/raw_records/clinical_data/data_1.parquet", b"rows")
                world.files[f"{module.DEFAULT_RECORD_DIRECTORY}/{given}.load_record.json"] = json.dumps(
                    {
                        "format": "load_record_2",
                        "branch": world.branch,
                        "branch_hash": BRANCH_HEAD,
                        "base_hash": HASH_BEFORE,
                        "manifest": {"bucket": "example-bucket", "key": "manifests/x.json", "version_id": "v1", "sha256": world.sha},
                        "tables": SNAPSHOTS,
                    }
                )
            elif "second_load_writes_warehouse" in world.faults:
                world.store.put_object("warehouse/raw_records/clinical_data/data_4.parquet", b"again")
            if first and "load_moves_main" in world.faults:
                world.main = "d" * 64
            if first and "copies_left" in world.faults:
                world.store.put_object(f"records_input/{given}/clinical_data.csv", b"copy")
            tags = {
                "surgical_risk/records/load_branch": world.branch,
                "surgical_risk/records/head_hash": BRANCH_HEAD,
                "surgical_risk/records/base_hash": "9" * 64 if "base_wrong" in world.faults else HASH_BEFORE,
                **{f"surgical_risk/records/snapshot_{table}": str(snapshot) for table, snapshot in SNAPSHOTS.items()},
            }
            if first is False and world.second_load_branches:
                tags["surgical_risk/records/load_branch"] = f"load_{given}"
            return {"status": "SUCCESS", "tags": [{"key": key, "value": value} for key, value in tags.items()]}

        def _terminate_reply(self, run_id: str, budget: float = 0) -> tuple[str, Any]:
            world.terminated.append(run_id)
            if "terminate_fails" not in world.faults:
                world.final.add(run_id)
            return "200", {"data": {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": run_id}}}}

        def record_of(self, run_id: str) -> dict[str, Any]:
            """The run's record as the web server keeps it: its launch tag beside the tags that its run wrote, once its first read is past."""
            if run_id not in world.runs:
                return {"__typename": "Run", "runId": run_id, "status": "STARTED", "jobName": "somebody_elses_job", "tags": []}
            outcome = world.outcomes.get(run_id) or {}
            status = outcome.get("status") or ("CANCELED" if run_id in world.final else "STARTED")
            tags = [{"key": module.LAUNCH_TAG, "value": world.run_tokens[run_id]}, *outcome.get("tags", [])]
            return {"__typename": "Run", "runId": run_id, "status": status, "jobName": world.runs[run_id][0], "tags": tags}

        def _run_reply(self, run_id: str, budget: float = 0) -> tuple[str, Any]:
            # The first read of a run is the launch's own read of its record; the run does its work before the next one. A run that never ends answers
            # each read in time, and its wait reaches its deadline in the pause after the read (``stalled``): no read of it comes back late.
            if run_id in world.runs and run_id in world.read_runs and run_id not in world.outcomes:
                world.outcomes[run_id] = self.finished(run_id)
            if run_id in world.runs and run_id in world.read_runs and world.outcomes.get(run_id, {}) is None and run_id not in world.final:
                world.stalled = True
            world.read_runs.add(run_id)
            return "200", {"data": {"runOrError": self.record_of(run_id)}}

        def checked_folder(self, run_id: str, job: str, commit: str, budget: float = 0) -> dict[str, Any]:
            problems = []
            if "folder_missing_field" in world.faults:
                problems.append("fields_missing")
            if "folder_other_run" in world.faults:
                problems.append("run_id_differs")
            if "folder_other_commit" in world.faults:
                problems.append("commit_differs")
            if "folder_secret" in world.faults:
                problems.append("secret_shaped_text")
            planted = job == "table_checks_job" and "_planted" in world.runs[run_id][1]["ops"]["table_checks_step"]["config"]["load_record"]
            wrong = "planted_wrong_error" in world.faults
            claims = "folder_claims_row_when_failed" in world.faults
            error = "table_checks_check_failed" if wrong else module.SNAPSHOT_REFUSAL_CODE
            return {"ok": not problems, "problems": problems, "error": error if (planted and not problems) or (bool(problems) and claims) else ""}

    class FakeContext(module.Context):  # type: ignore[name-defined,misc]
        def __init__(self, run: Any, scratch: Path) -> None:
            self.configuration = {
                "AWS_ACCOUNT_ID": "example_account",
                "S3_BUCKET": "example-bucket",
                "AWS_PROFILE": "p",
                "AWS_REGION": "us-west-2",
                "ENVIRONMENT": "dev",
            }
            self.bucket = "example-bucket"
            self.aws = FakeAws(world)
            self.store = world.store
            # The gate alone holds the host (the capability structure); Nessie's client is the stand-in of every step handle (``WalkTest``).
            host = FakeHost()
            host.context = self
            self.init_state(run, scratch, host)
            self.run_id = RUN_ID

        def cli(self, module_name: str, *arguments: str, timeout: float = 0) -> tuple[int, str, str]:
            """The two streams as the real commands use them: a refusal goes to standard error, anything else to standard output."""
            code, text = self.ran(module_name, *arguments)
            if code == 0:
                return code, text, ""
            if "refusal_on_stdout" in world.faults or ("check_refusal_on_stdout" in world.faults and arguments[0] == "check"):
                return code, text, ""
            for fault, command in (("check_newline_beside_a_refusal", "check"), ("publish_newline_beside_a_refusal", "publish")):
                if fault in world.faults and arguments[0] == command:
                    return code, "\n", text
            return code, "a stray line" if "stray_line_beside_a_refusal" in world.faults else "", text

        def ran(self, module_name: str, *arguments: str) -> tuple[int, str]:
            options = {name: arguments[position + 1] for position, name in enumerate(arguments) if name.startswith("--") and position + 1 < len(arguments)}
            world.calls.append(f"cli {arguments[0] if arguments else module_name}")
            if module_name.endswith("fetch_list"):
                Path(options["--output"]).write_text("list")
                return 0, ""
            if module_name.endswith("staging_peak"):
                Path(options["--output"]).write_text(
                    json.dumps({"samples": 4, "peak_pod_bytes_total": 9, "peak_increase_bytes": 5, "min_node_free_bytes": 7, "node_capacity_bytes": 99})
                )
                return 0, ""
            command = arguments[0]
            if command == "pairings":
                named = [arguments[position + 1] for position, name in enumerate(arguments) if name == "--succeeded-sync"]
                world.pairings_named.append(named)
                if named and not world.recorded & set(named):
                    return 1, "no metadata record is of a sync that --succeeded-sync names, so nothing was written"
                if len(world.paired) < 12:
                    return 1, "no metadata"
                prefix = SOURCE_PREFIX if "pairings_name_no_selected_file" in world.faults else ""
                records = [
                    {"source_key": prefix + source, "landed_key": landed, "size": world.store.list_versions(landed)[-1].size}
                    for source, landed in world.paired.items()
                ]
                if "pairings_one_more" in world.faults:
                    records.append({"source_key": "an_unselected_file", "landed_key": "landing/another", "size": 1})
                Path(options["--pairings"]).write_text(json.dumps(records))
                return 0, ""
            if command == "check":
                selection = json.loads(Path(options["--selection"]).read_text())
                pairs = {entry["source_key"]: entry for entry in json.loads(Path(options["--pairings"]).read_text())}
                lines = []
                for name in selection["files"]:
                    key = SOURCE_PREFIX + name
                    entry = pairs.get(key)
                    current = [v for v in world.store.list_versions(entry["landed_key"]) if v.key == entry["landed_key"] and v.is_latest] if entry else []
                    if not current:
                        lines.append(f"{key}: missing")
                    elif world.store.find(current[0]).data != world.expected.get(key, world.store.find(current[0]).data):
                        lines.append(f"{key}: checksum_differs")
                world.checks[options["--result"]] = not lines
                # A failed check's real result file: one code for each kind of fault and nothing else.
                kinds = sorted({"ingestion_check_" + line.rsplit(": ", 1)[1] for line in lines})
                kept = json.dumps({"format": "check_failed_1", "problems": kinds}, indent=1, sort_keys=True) + "\n" if kinds else "{}"
                result_text = "not a result" if "check_result_unreadable" in world.faults else kept
                Path(options["--result"]).write_text(result_text)
                total = len(selection["files"])
                if not lines:
                    return 0, f"checked {total} of {total} files\ncheck passed: {total} of {total} selected files verified; result x"
                # The real check ends with the check-failed row alone; its findings are in the result file (``scripts.ingestion.cli``).
                extra = "checked 1 of 1 files\n" if "check_extra_line" in world.faults else ""
                return 1, extra + results.line("notice_check_failed")
            if command == "publish":
                if not world.checks.get(options["--result"]):
                    if "planted_publish_writes" in world.faults:
                        world.store.put_object(f"{MANIFEST_PREFIX}p4_host_changed/{world.sha}.json", b"a manifest of a planted set")
                    if "publish_extra_text" in world.faults:
                        return 1, results.line("notice_not_passed") + "and a detail that should not be here"
                    return 1, results.line("exited_1") if "publish_other_refusal" in world.faults else results.line("notice_not_passed")
                name = json.loads(Path(options["--selection"]).read_text())["name"]
                key = f"{MANIFEST_PREFIX}{name}/{world.sha}.json"
                if world.store.list_versions(key) and "manifest_repeats" in world.faults:
                    world.store.put_object(key, b"manifest again")
                version = world.store.create_object(key, b"manifest") if not world.store.list_versions(key) else world.store.list_versions(key)[0]
                Path(options["--reference"]).write_text(ManifestRef("example-bucket", key, version.version_id, world.sha).to_json())
                return 0, ""
            return 0, ""

    return FakeContext


def covering_samples(path: Path, *, covers: bool = True) -> None:
    after = 2**62 if covers else 1
    rows = [
        {"kind": "header", "schema": 1},
        {"kind": "sample", "seq": 0, "missing": [], "summary": {"wall_ns_before": 0, "wall_ns_after": 1}},
        {"kind": "sample", "seq": 1, "missing": [], "summary": {"wall_ns_before": 2, "wall_ns_after": after}},
        {"kind": "end", "reason": "stop_flag", "samples": 2},
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))


@unittest.skipUnless(RUNNER.is_file(), "the runner is untracked and not on this computer")
class WalkTest(unittest.TestCase):
    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.world = World()
        self.patches: list[Any] = [
            mock.patch.object(self.module.time, "sleep", self.sleep),
            mock.patch.object(self.module.time, "monotonic", lambda real=time.monotonic: real() + self.world.clock_offset),
            mock.patch.object(self.module.Sampler, "start", lambda sampler: self.sampler_start(sampler)),
            mock.patch.object(self.module.Sampler, "ready", lambda sampler, seconds=0: self.sampler_ready()),
            mock.patch.object(self.module.Sampler, "stop", lambda sampler: self.sampler_stop(sampler)),
            mock.patch.object(self.module, "verify_landed", self.verify_landed),
            mock.patch.object(self.module, "tracked_pins", lambda: None),
            mock.patch.object(self.module, "read_sample", self.read_sample),
            mock.patch.object(self.module, "GONE_DEADLINE_SECONDS", 0.2),
            mock.patch.object(self.module, "NessieCatalog", lambda _client: FakeNessie(self.world)),
        ]
        for patch in self.patches:
            patch.start()
            self.addCleanup(patch.stop)

    def sleep(self, seconds: float) -> None:
        """No test waits. The first sleep after the cancel is the quiet interval: it moves the clock by its length, and the planted late write lands in it."""
        world = self.world
        world.sleeps.append(seconds)
        if world.stalled:
            world.stalled = False
            world.clock_offset += self.module.JOB_DEADLINE_SECONDS
        if "stop_sampler_sleep_raises" in world.faults and seconds == self.module.SAMPLER_INTERVAL_SECONDS * 2 and not world.sampler_stops:
            raise OSError("the wait before the last reading was cut short")
        if world.polls_before_a_payload:
            world.polls_before_a_payload -= 1
            if not world.polls_before_a_payload:
                world.land(1, 3, completed=False)
        if world.cancelled and not world.settled:
            world.settled = True
            world.settle_sleeps.append(seconds)
            world.clock_offset += seconds
            if world.write_in_settle:
                world.store.put_object(world.landed_key(1, "a_late_payload"), b"written after the end was confirmed")

    def verify_landed(self, store: Any, reference: Any, selection: Any, pins: Any, left_over: Any = ()) -> tuple[int, ...]:
        self.world.left_over_seen.append(frozenset(left_over))
        return tuple(range(12))

    def sampler_ready(self) -> bool:
        self.world.sampler_readies += 1
        if "sampler_ready_raises" in self.world.faults or ("second_sampler_ready_raises" in self.world.faults and self.world.sampler_readies == 2):
            raise OSError("the sampler's file could not be read")
        return "sampler_not_ready" not in self.world.faults

    def sampler_start(self, sampler: Any) -> None:
        self.world.sampler_starts += 1
        if "sampler_start_raises" in self.world.faults or ("second_sampler_start_raises" in self.world.faults and self.world.sampler_starts == 2):
            raise OSError("the sampler could not be started")
        covering_samples(sampler.samples, covers="sampler_not_covering" not in self.world.faults)

    def sampler_stop(self, sampler: Any) -> int:
        self.world.sampler_stops += 1
        return 1 if "sampler_dirty_exit" in self.world.faults else 0

    def read_sample(self, scratch: Path) -> tuple[dict[str, bytes], dict[str, bytes]]:
        names = [key.removeprefix(SOURCE_PREFIX) for key in SAMPLE if key.endswith(".vital")][:3]
        files = {name: f"planted {name}".encode() for name in names}
        self.world.expected.update({SOURCE_PREFIX + name: data for name, data in files.items()})
        if "changed_names_other_key" in self.world.faults:
            self.world.expected[SOURCE_PREFIX + names[0]] = b"other bytes"
        return {names[0]: files[names[0]], names[1]: files[names[1]]}, {names[2]: files[names[2]]}

    def walk(self, *, may_manage_group: bool = True) -> tuple[run_minimal.MinimalRecord, list[str], Path]:
        """One whole run of the runner against the stand-in world, through the real end of a minimal run: its cases, its teardown, its read-back and its saved
        record. Gives the record and its run folder."""
        folder = Path(tempfile.mkdtemp(prefix="ingestion_host_test_"))
        self.addCleanup(lambda: shutil.rmtree(folder, ignore_errors=True))
        record = self.module.new_record(self.module.RERUN_WITH_GROUP)
        record.revision = COMMIT
        run = self.module.new_run(record, folder, token=TOKEN)
        factory = build(self.module, self.world)

        def open_context(opened: Any, scratch: Path) -> Any:
            self.context = factory(opened, scratch)
            return self.context

        self.last_record, self.run_state = record, run
        err = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
            self.code = self.module.execute(run, open_context, may_manage_group=may_manage_group)
        self.stderr = err.getvalue()
        return record, [], run.folder

    def assert_not_clean(self, record: run_minimal.MinimalRecord, *, group_up: bool = True) -> None:
        """The walk ended not clean: the fixed notice alone after the token line, a code other than 0, and no group stop, job pod deletion, Dagster
        cleanup or Airbyte cleanup in the teardown."""
        notice = self.module.not_clean_notice(TOKEN, self.context.owned_jobs, self.context.evidence.named_runs)
        self.assertEqual(self.module.token_line(TOKEN) + notice, self.stderr)
        self.assertNotEqual(0, self.code)
        steps = {self.module.RUNS_STEP, self.module.JOBS_STEP, self.module.GROUP_STEP, self.module.PODS_STEP}
        self.assertEqual(set(), steps & {item.case for item in record.observations})
        self.assertIs(group_up, self.world.ingestion_up)

    def failed(self, record: run_minimal.MinimalRecord) -> list[str]:
        return [f"{item.case} ({item.step})" for item in record.observations if not item.passed]

    def walk_to_the_end(self, *faults: str) -> tuple[run_minimal.MinimalRecord, None]:
        """A walk with the faults. A step that raised is a failing observation of the record, as the run keeps it."""
        self.world = World()
        self.world.faults = set(faults)
        record, _, _ = self.walk()
        return record, None

    def with_faults(self, *faults: str) -> list[str]:
        self.world = World()
        self.world.faults = set(faults)
        record, _, _ = self.walk()
        return self.failed(record)

    def test_without_the_group_flag_the_run_starts_stops_and_deletes_nothing_in_airbyte_and_does_not_pass(self) -> None:
        record, _, _ = self.walk(may_manage_group=False)
        self.assertEqual(([], []), (self.world.group_commands, self.world.job_pod_commands))
        self.assertEqual(0, self.world.syncs)
        self.assertEqual(["ingestion group (owner's authorization)"], self.failed(record))

    def test_the_command_takes_only_the_flag_that_names_the_ingestion_group(self) -> None:
        for arguments, wanted in ((None, None), ([], False), (["--start-and-stop-group", "ingestion"], True)):
            with self.subTest(arguments=arguments):
                if arguments is not None:
                    self.assertEqual(([], wanted), self.module.group_flag(arguments))
        for arguments in (["--start-and-stop-group"], ["--start-and-stop-group", "monitoring"], ["--start-and-stop-group", "ingestion"] * 2):
            with self.subTest(arguments=arguments):
                self.assertIsNone(self.module.group_flag(arguments))
        self.assertEqual((["k3s_access"], True), self.module.group_flag(["k3s_access", "--start-and-stop-group", "ingestion"]))

    def test_the_happy_path_passes_every_assertion_in_every_case_in_order(self) -> None:
        record, _, _ = self.walk()
        self.assertEqual((0, []), (self.code, self.failed(record)))
        cases = list(dict.fromkeys(item.case for item in record.observations if item.step != "teardown"))
        self.assertEqual(
            [
                "preflight",
                "reconcile",
                "ingestion group",
                "copy interrupted once",
                "copy resumed",
                "retry",
                "complete verified set",
                "copy idempotence",
                "record load",
                "planted failed table check",
                "planted failing spark check",
                "table checks",
                "load idempotence",
                "run folders",
                "planted files",
                "planted changed file",
                "planted missing file",
                "cleanup",
                "planted files removed",
            ],
            [case for case in cases if case != "copy"],
        )
        module = self.module
        self.assertEqual(
            [
                module.RUNS_STEP,
                module.JOBS_STEP,
                module.CONTAINER_STEP,
                module.PLANTED_STEP,
                module.LANDED_STEP,
                module.GROUP_STEP,
                module.PODS_STEP,
                run_minimal.READ_BACK,
            ],
            [item.case for item in record.observations if item.step == "teardown"],
        )
        self.assertEqual([], [item.key for item in self.world.store.list_versions(f"{LANDING_PREFIX}p4_host_") if item.key.startswith(PLANT_PREFIX)])
        manifests = {item.key.split("/")[1] for item in self.world.store.list_versions(MANIFEST_PREFIX)}
        self.assertEqual({"fixed_sample"}, manifests)
        self.assertEqual(1, len([item for item in self.world.store.list_versions(MANIFEST_PREFIX)]))
        self.assertEqual(3, len([call for call in self.world.calls if call == "raw_copy start"]))
        self.assertEqual([], self.world.catalog_writes)
        self.assertEqual({}, self.world.containers)
        self.assertEqual([], [name for name in self.world.files if "_planted" in name or "table_checks_planted" in name or name.startswith(STAGING)])
        self.assertEqual(set(), self.world.folders)
        self.assertEqual(1, len(self.world.spark_jobs))

    def saved_texts(self, record: run_minimal.MinimalRecord) -> list[str]:
        """Every text that the run saved of what it saw and what it says: each observation, limit and fact, the feature, the rerun command, the cleanup text and
        the saved log. The revision is the checkout's own."""
        folder = self.run_state.folder
        retention = (folder / "retention.json").read_text()
        saved = json.loads((folder / "record.json").read_text())
        self.assertNotIn(COMMIT, json.dumps({name: value for name, value in saved.items() if name != "revision"}))
        texts = [text for item in record.observations for text in (item.case, item.step, item.expected, item.observed)]
        texts += [*record.limits, *record.environment, *record.environment.values(), record.feature, record.rerun, record.cleanup]
        return [*texts, (folder / "log.txt").read_text(), retention]

    def test_the_run_saves_a_minimal_record_its_log_and_its_registry_and_no_other_evidence(self) -> None:
        record, _, folder = self.walk()
        self.assertEqual(0, self.code)
        names = sorted(path.name for path in folder.iterdir())
        self.assertEqual(
            ["journal.jsonl", "log.txt", "record.json", "registry.jsonl", "retention.json"], [name for name in names if not name.endswith(".label")]
        )
        self.assertEqual("pass", json.loads((folder / "record.json").read_text())["outcome"])
        self.assertEqual([folder], list(folder.parent.iterdir()), "no other folder of evidence")
        self.assertFalse(run_minimal.form_problem(record))

    def test_no_reply_value_case_number_case_file_key_or_fixture_count_reaches_a_saved_text(self) -> None:
        keys = sorted(fixed_sample_selection().source_keys)
        names = [Path(key).name for key in keys]
        numbers = [found.group(0) for name in names for found in [re.match(r"[0-9]{3,}", name)] if found]
        self.assertTrue(numbers, "the sample names case files")
        replied = [RUN_ID, TOKEN, "dagster_run_", BRANCH_HEAD, HASH_BEFORE, HASH_AFTER, INSTANCE, "example-bucket", "example_account", "airbyte-", "load_run"]
        replied += [self.world.sha, LOAD_RECORD, "p4_host_", ".vital", *keys, *names, *numbers]
        count = re.compile(r"\b(?:ten|eleven|twelve|1[0-2] (?:files|payloads|cases|development)|1[0-2] of 1[0-2])\b|\(1[0-2] files\)")
        for faults in ((), ("pairings_name_no_selected_file",), ("rest_lands_during_the_cancel",), ("planted_wrong_error", "spark_clinical_fails")):
            with self.subTest(faults=faults):
                self.world = World()
                self.world.faults = set(faults)
                record, _, _ = self.walk()
                texts = self.saved_texts(record)
                self.assertEqual([], sorted({value for value in replied for text in texts if value in text}))
                self.assertEqual([], [found.group(0) for text in texts for found in count.finditer(text)])

    def test_no_copy_of_the_script_is_attached_because_its_text_names_the_number_of_files_of_the_sample(self) -> None:
        _, _, folder = self.walk()
        self.assertEqual([], sorted(path.name for path in folder.glob("*.py.txt")))

    def test_a_refusal_that_is_not_alone_on_standard_error_is_not_the_exact_refusal(self) -> None:
        for fault in ("refusal_on_stdout", "stray_line_beside_a_refusal"):
            with self.subTest(fault=fault):
                failed = self.with_faults(fault)
                self.assertIn("planted changed file (fault)", failed)
                self.assertIn("planted missing file (fault)", failed)

    def test_a_version_of_a_planted_key_that_the_run_did_not_write_is_never_deleted_and_the_run_does_not_pass(self) -> None:
        record = self.walk_with("another_version_of_a_planted_key")
        ((key, version_id),) = self.world.foreign_versions
        self.assertIn((key, version_id), [(item.key, item.version_id) for item in self.world.store.list_versions(key)])
        self.assertNotIn((key, version_id), self.world.deleted)
        self.assertEqual(sorted(self.world.puts), sorted(deleted for deleted in self.world.deleted if deleted[0].startswith(PLANT_PREFIX)))
        self.assertIn("planted files (cleanup)", self.failed(record))
        self.assertIn(f"{run_minimal.READ_BACK} (teardown)", self.failed(record))

    def test_a_planted_write_that_changes_landing_or_the_manifests_fails_the_cleanup(self) -> None:
        for fault in ("manifest_added_during_the_planting", "landing_changed_during_the_planting"):
            with self.subTest(fault=fault):
                self.assertIn("planted files (cleanup)", self.with_faults(fault))

    def test_a_refusal_of_the_check_on_standard_output_alone_is_not_the_exact_refusal(self) -> None:
        failed = self.with_faults("check_refusal_on_stdout")
        self.assertIn("planted changed file (fault)", failed)
        self.assertIn("planted missing file (fault)", failed)

    def test_a_newline_on_standard_output_beside_an_exact_refusal_is_not_the_exact_refusal(self) -> None:
        for fault in ("check_newline_beside_a_refusal", "publish_newline_beside_a_refusal"):
            with self.subTest(fault=fault):
                failed = self.with_faults(fault)
                self.assertIn("planted changed file (fault)", failed)
                self.assertIn("planted missing file (fault)", failed)

    def test_pairings_that_name_a_file_more_than_the_selection_hold_stop_the_run_though_the_check_passes(self) -> None:
        self.assertIn("complete verified set (pairings, check, manifest)", self.with_faults("pairings_one_more"))

    def test_a_sampler_whose_case_was_cut_short_before_it_stopped_it_is_stopped_by_the_teardown(self) -> None:
        record, _ = self.walk_to_the_end("stop_sampler_sleep_raises")
        self.assertIn(f"{run_minimal.STEPS_CASE} (setup)", self.failed(record))
        self.assertEqual(1, self.world.sampler_stops)
        self.assertIn(self.module.SAMPLERS_STEP, [item.case for item in record.observations])

    def test_every_start_wait_cancel_and_the_cancel_of_the_cleanup_name_the_run_that_sends_them(self) -> None:
        self.walk()
        sent = self.world.raw_copy_runs
        self.assertEqual({("start", TOKEN), ("wait", TOKEN), ("cancel", TOKEN)}, set(sent))
        self.assertEqual(3, [name for name, _ in sent].count("start"))

    def test_a_node_listing_in_another_form_starts_no_sync_whatever_it_prints(self) -> None:
        for code, out in (
            (0, "node/a..b\n"),
            (0, "node/A\n"),
            (1, "node/node-1\n"),
            (255, "node/node-1\n"),
            (0, "node/node-1"),
            (0, "node/" + "a" * 254 + "\n"),
        ):
            with self.subTest(code=code, out=out[:20]):
                self.world = World()
                self.world.node_listing = (code, out)
                record = self.walk()[0]
                self.assertIn("copy (setup)", self.failed(record))
                self.assertEqual((0, 0), (self.world.syncs, self.world.sampler_starts))

    def test_a_node_listing_that_does_not_name_exactly_one_node_starts_no_sync(self) -> None:
        record = self.walk_with("two_nodes")
        self.assertIn("copy (setup)", self.failed(record))
        self.assertEqual((0, 0), (self.world.syncs, self.world.sampler_starts))

    def test_each_folder_and_planted_version_is_registered_with_the_run_s_token_and_all_are_removed_and_read_back(self) -> None:
        record, _, folder = self.walk()
        self.assertEqual((0, []), (self.code, self.failed(record)))
        registry = run_registry.Registry.load(folder / run_registry.REGISTRY_FILE)
        folders = [entry.name for entry in registry.entries(run_registry.HOST_FOLDER)]
        self.assertEqual(sorted([self.module.planted_record_folder(TOKEN), STAGING, self.module.planted_results_root(TOKEN)]), sorted(folders))
        objects = registry.entries(run_registry.OBJECT)
        self.assertEqual(sorted(key for key, _ in self.world.puts), sorted(entry.name for entry in objects))
        self.assertEqual(sorted(version for _, version in self.world.puts), sorted(str(registry.version_of(entry)) for entry in objects))
        self.assertTrue(all(entry.name.startswith(PLANT_PREFIX) for entry in objects))
        self.assertEqual([], registry.unresolved())
        launches = registry.entries(run_registry.DAGSTER_LAUNCH)
        self.assertTrue(all(registry.owns(entry) for entry in registry.entries() if entry not in launches))
        self.assertEqual((True, True), (bool(launches), all(registry.ended(entry) for entry in launches)), "each launch is in the registry and resolved")
        scratch = [Path(entry.name) for entry in registry.entries("folder")]
        self.assertEqual(
            [f"{self.module.SLUG}_{TOKEN}", f"{run_registry.STAGING}{TOKEN}"], [path.name for path in scratch], "the scratch folder and its staging folder"
        )
        self.assertEqual([False, False], [path.exists() for path in scratch])

    def test_each_host_folder_is_proved_with_the_identity_that_its_create_read_and_its_removal_asks_for_that_identity(self) -> None:
        made = dict(self.world.identities)
        record, _, folder = self.walk()
        self.assertEqual((0, []), (self.code, self.failed(record)))
        self.assertEqual({}, made, "control: no folder before the run")
        registry = run_registry.Registry.load(folder / run_registry.REGISTRY_FILE)
        entries = registry.entries(run_registry.HOST_FOLDER)
        self.assertEqual(3, len(entries))
        proved = {entry.name: registry.identity_of(entry) for entry in entries}
        self.assertEqual({name: self.world.identities[name] for name in proved}, proved)
        self.assertEqual(sorted(proved.items()), sorted(self.world.removals))

    def test_a_directory_that_took_the_place_of_a_run_folder_is_never_removed_and_the_run_is_not_clean(self) -> None:
        record = self.walk_with("folder_replaced")
        self.assertIn(f"{run_minimal.READ_BACK} (teardown)", self.failed(record))
        self.assertEqual(1, self.code)
        self.assertTrue(self.world.removals, "the removal was asked for")
        for path, identity in self.world.removals:
            self.assertNotEqual(self.world.identities[path], identity)
            self.assertIn(path, self.world.folders, "the replacement stays")
        self.assertEqual([], self.world.removed)

    def test_a_folder_create_whose_reply_holds_no_identity_proves_nothing_and_the_folder_is_never_removed(self) -> None:
        record = self.walk_with("mkdir_no_identity")
        failed = self.failed(record)
        self.assertIn("planted failed table check (setup)", failed)
        self.assertIn(f"{run_minimal.READ_BACK} (teardown)", failed)
        self.assertEqual([], self.world.removals)
        self.assertIn(self.module.planted_record_folder(TOKEN), self.world.folders)
        self.assertEqual(1, self.code)

    def test_a_folder_create_that_lost_its_reply_leaves_it_unresolved_and_it_is_never_removed(self) -> None:
        record = self.walk_with("mkdir_lost")
        self.assertIn("planted failed table check (setup)", self.failed(record))
        self.assertIn(f"{run_minimal.UNRESOLVED['hostfolder']} (teardown)", self.failed(record))
        self.assertIn(f"{run_minimal.READ_BACK} (teardown)", self.failed(record))
        self.assertEqual([], [call for call in self.world.calls if call.startswith("remove ")])
        self.assertEqual(1, self.code)

    def test_a_step_that_raises_fails_the_run_and_the_teardown_sends_nothing_more_to_airbyte(self) -> None:
        # Clean slate: an exception in the command makes it not clean, so the teardown stops no group and deletes no job pod; the notice names the jobs.
        record, _ = self.walk_to_the_end("sampler_start_raises")
        self.assertIn(f"{run_minimal.STEPS_CASE} (setup)", self.failed(record))
        self.assert_not_clean(record)

    def test_without_the_host_flag_the_run_refuses_with_exit_2_and_writes_nothing(self) -> None:
        err = io.StringIO()
        with mock.patch.dict("os.environ", {}, clear=False), contextlib.redirect_stderr(err):
            import os

            os.environ.pop("INGESTION_HOST", None)
            code = self.module.main()
        self.assertEqual(2, code)
        self.assertIn("INGESTION_HOST=1", err.getvalue())

    def test_an_environment_other_than_dev_is_refused_before_the_host_is_looked_up(self) -> None:
        with self.assertRaises(self.module.ConfigurationError):
            self.module.require_dev({"ENVIRONMENT": "prod"})
        self.module.require_dev({"ENVIRONMENT": "dev"})
        with (
            mock.patch.object(self.module, "load_configuration", lambda: {"ENVIRONMENT": "prod", "S3_BUCKET": "b"}),
            mock.patch.object(host_target, "host_peer") as peer,
            self.assertRaises(self.module.ConfigurationError),
        ):
            self.module.Context(SimpleNamespace(record=minimal(), registry=None, token=TOKEN), Path("."), host_target.HostTarget(live=True))
        peer.assert_not_called()

    def test_a_connection_that_does_not_select_the_fixed_sample_stops_before_any_sync(self) -> None:
        self.world.selection_ok = False
        record, _, _ = self.walk()
        self.assertEqual(["preflight (setup)"], self.failed(record))
        self.assertNotIn("raw_copy start", self.world.calls)

    def test_a_destination_that_is_not_the_project_landing_prefix_stops_before_any_sync(self) -> None:
        self.world.destination_ok = False
        record, _, _ = self.walk()
        self.assertEqual(["preflight (setup)"], self.failed(record))
        self.assertNotIn("raw_copy start", self.world.calls)

    def test_a_host_of_another_instance_or_commit_stops_before_any_sync(self) -> None:
        for fault, name in (("wrong_instance", "instance"), ("wrong_commit", "commit")):
            with self.subTest(fault=fault):
                self.world = World()
                setattr(self.world, name, "i-0000000000000000f" if name == "instance" else "2" * 40)
                self.world.cluster.job_pod("source-check-2", "Failed")
                record, _, _ = self.walk()
                self.assertEqual(["preflight (setup)"], self.failed(record))
                self.assertNotIn("raw_copy start", self.world.calls)
                self.assertEqual(([], []), (self.world.job_pod_commands, self.world.group_commands))
                self.assertEqual(([], {"source-check-2": "Failed"}), (self.world.cluster.deleted(), self.world.cluster.pods))

    def observed(self, record: run_minimal.MinimalRecord, case: str, step: str) -> str:
        return next(item.observed for item in record.observations if (item.case, item.step) == (case, step))

    def fault_text(self, record: run_minimal.MinimalRecord) -> str:
        return self.observed(record, "copy interrupted once", "fault")

    def walk_with(self, *faults: str, interruptible: bool = True) -> run_minimal.MinimalRecord:
        self.world = World()
        self.world.faults, self.world.interruptible = set(faults), interruptible
        record, _, _ = self.walk()
        return record

    def timing_limits(self, record: run_minimal.MinimalRecord) -> int:
        return record.limits.count(self.module.TIMING_LIMIT_NOTE)

    def test_every_payload_landed_by_a_confirmed_cancel_with_no_later_write_is_the_timing_limit_and_does_not_fail_the_run(self) -> None:
        for fault in ("rest_lands_during_the_cancel", "all_landed_when_asked"):
            with self.subTest(fault=fault):
                record = self.walk_with(fault)
                self.assertEqual((0, []), (self.code, self.failed(record)))
                self.assertIn("every payload had landed by the confirmed end: True", self.fault_text(record))
                self.assertIn("the copy was interrupted: False, the timing limit: True", self.fault_text(record))
                self.assertEqual(1, self.timing_limits(record))

    def test_a_sync_that_lands_more_during_the_cancel_but_not_every_payload_is_interrupted_and_records_no_timing_limit(self) -> None:
        record = self.walk_with("more_lands_during_the_cancel")
        self.assertEqual([], self.failed(record))
        self.assertIn("every payload had landed by the confirmed end: False", self.fault_text(record))
        self.assertIn("the copy was interrupted: True, the timing limit: False", self.fault_text(record))
        self.assertEqual(0, self.timing_limits(record))

    def test_with_every_payload_landed_an_unconfirmed_end_another_status_or_a_late_write_still_fails(self) -> None:
        for fault in ("first_sync_ended_failed", "writes_after_the_confirmed_end", "stamped_after_the_confirmation"):
            with self.subTest(fault=fault):
                record = self.walk_with("rest_lands_during_the_cancel", fault)
                self.assertIn("copy interrupted once (fault)", self.failed(record))
                self.assertIn("the copy was interrupted: False, the timing limit: False", self.fault_text(record))
                self.assertEqual(0, self.timing_limits(record))

    def test_a_part_that_is_not_interrupted_in_full_is_never_labelled_interrupted_and_keeps_the_late_write_detail(self) -> None:
        cases = {
            "writes_after_the_confirmed_end": "landing/ is unchanged after the confirmation: False",
            "stamped_after_the_confirmation": "no version is stamped after the confirmation: False",
            "first_sync_ended_failed": "the job ended as cancelled: False, the job ended as succeeded: False",
            "first_sync_succeeded_with_a_part": "the job ended as succeeded: True",
        }
        for fault, detail in cases.items():
            with self.subTest(fault=fault):
                record = self.walk_with(fault)
                self.assertIn("copy interrupted once (fault)", self.failed(record))
                self.assertIn("the copy was interrupted: False", self.fault_text(record))
                self.assertIn(detail, self.fault_text(record))

    def test_a_cancel_that_the_raw_copy_refused_makes_the_command_not_clean_and_it_sends_nothing_more(self) -> None:
        for faults in (("cancel_unconfirmed",), ("rest_lands_during_the_cancel", "cancel_unconfirmed")):
            with self.subTest(faults=faults):
                record = self.walk_with(*faults)
                self.assertEqual(["commands (clean)"], self.failed(record))
                self.assertEqual("raw_copy cancel", [call for call in self.world.calls if call.startswith("raw_copy")][-1])
                self.assert_not_clean(record)

    def test_a_first_sync_that_succeeded_before_the_cancel_is_the_copy_and_the_next_sync_is_idempotent(self) -> None:
        record = self.walk_with(interruptible=False)
        self.assertEqual([], self.failed(record))
        self.assertIn("the job ended as succeeded: True", self.fault_text(record))
        self.assertIn("the copy was interrupted: False, the timing limit: True", self.fault_text(record))
        self.assertEqual([["1"], ["1"]], self.world.pairings_named[:2])
        self.assertEqual({frozenset()}, set(self.world.left_over_seen))
        self.assertIn("the sync copied bytes: False, landing/ is unchanged: True", self.observed(record, "copy resumed", "job record"))
        self.assertEqual(1, self.world.record_jobs[1], "the job record that is read once more is the copy's")

    def test_a_sync_after_a_succeeded_first_sync_that_copies_or_changes_a_version_fails(self) -> None:
        for fault in ("next_sync_copies_again", "next_sync_adds_a_version"):
            with self.subTest(fault=fault):
                self.assertIn("copy resumed (job record)", self.failed(self.walk_with(fault, interruptible=False)))

    def test_a_stopped_sync_that_saved_its_checkpoint_for_every_file_leaves_no_sync_to_name_and_the_next_one_copies_nothing(self) -> None:
        record = self.walk_with("stopped_sync_saved_its_checkpoint")
        self.assertEqual([], self.failed(record))
        self.assertEqual([[], []], self.world.pairings_named[:2])
        self.assertEqual(2, self.world.record_jobs[1])
        self.assertIn("copy resumed (job record)", self.failed(self.walk_with("stopped_sync_saved_its_checkpoint", "next_sync_adds_a_version")))

    def test_the_sync_after_an_interrupted_one_must_copy_bytes(self) -> None:
        self.assertIn("copy resumed (job record)", self.failed(self.walk_with("next_sync_counts_no_byte")))

    def test_the_quiet_interval_counts_from_the_cancels_confirmation_and_not_from_the_first_listing(self) -> None:
        self.world.faults = {"slow_first_listing"}
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        (waited,) = self.world.settle_sleeps
        self.assertTrue(39 <= waited <= 40, waited)
        self.assertIn("first listing after the confirmation seconds: 20.0, last listing after the confirmation seconds: 60.0", self.fault_text(record))

    def test_a_version_stamped_after_the_confirmation_fails_the_interruption_even_when_both_listings_hold_it(self) -> None:
        self.world.faults = {"stamped_after_the_confirmation"}
        record, _, _ = self.walk()
        self.assertIn("copy interrupted once (fault)", self.failed(record))
        self.assertIn("landing/ is unchanged after the confirmation: True, no version is stamped after the confirmation: False", self.fault_text(record))

    def test_the_landing_is_listed_again_after_half_a_second_while_no_payload_has_landed(self) -> None:
        self.world.faults = {"first_payload_appears_late"}
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        self.assertEqual([0.5, 0.5], self.world.sleeps_before_the_cancel)

    def test_the_pairings_are_told_the_syncs_that_succeeded_and_copied_and_no_other(self) -> None:
        self.walk()
        self.assertEqual([["2"], ["2"]], self.world.pairings_named[:2])
        self.walk_with("resync_copies_bytes")
        self.assertEqual([["2"], ["2", "3"]], self.world.pairings_named[:2])
        self.world = World()
        self.world.faults = {"retry_wait_fails"}
        self.walk()
        self.assertEqual([], self.world.pairings_named[0])

    def test_a_sync_that_writes_after_airbyte_confirmed_its_end_fails_the_interruption(self) -> None:
        self.assertIn("copy interrupted once (fault)", self.with_faults("writes_after_the_confirmed_end"))

    def test_every_landed_check_is_given_exactly_the_object_versions_that_the_stopped_sync_left(self) -> None:
        for faults in (set(), {"more_lands_during_the_cancel"}):
            with self.subTest(faults=sorted(faults)):
                self.world = World()
                self.world.faults = faults
                self.walk()
                self.assertEqual(9 if faults else 3, len(self.world.stopped_payloads))
                self.assertGreater(len(self.world.left_over_seen), 1)
                self.assertEqual({frozenset(self.world.stopped_payloads)}, set(self.world.left_over_seen))

    def test_a_failed_check_of_the_complete_set_records_each_kind_of_fault_and_no_count_or_file(self) -> None:
        self.world.faults = {"pairings_name_no_selected_file"}
        record, _, _ = self.walk()
        text = self.observed(record, "complete verified set", "pairings, check, manifest")
        self.assertIn("the result of a failed check is read: True, a fault is a missing file: True, a fault is another checksum: False", text)
        self.assertNotIn("vital", text)
        self.assertNotIn("clinical", text)

    def test_a_result_that_cannot_be_read_is_recorded_as_unread_and_the_case_still_fails(self) -> None:
        self.world.faults = {"pairings_name_no_selected_file", "check_result_unreadable"}
        record, _, _ = self.walk()
        self.assertIn("complete verified set (pairings, check, manifest)", self.failed(record))
        self.assertIn("the result of a failed check is read: False", self.observed(record, "complete verified set", "pairings, check, manifest"))

    def test_a_second_load_that_makes_a_branch_of_its_own_fails_the_load_idempotence(self) -> None:
        self.world.second_load_branches = True
        record, _, _ = self.walk()
        self.assertIn("load idempotence (second load)", self.failed(record))

    def test_a_planted_load_record_that_is_merged_fails_the_failed_check_case(self) -> None:
        self.world.planted_merges = True
        record, _, _ = self.walk()
        self.assertIn("planted failed table check (fault)", self.failed(record))

    def test_a_planted_object_that_stays_fails_the_cleanup_and_the_landed_check_still_runs(self) -> None:
        self.world.delete_fails = True
        with mock.patch.object(self.module, "GONE_DEADLINE_SECONDS", 0.2):
            record, _, _ = self.walk()
        self.assertIn("planted files (cleanup)", self.failed(record))
        self.assertIn("planted files removed (landed)", [f"{item.case} ({item.step})" for item in record.observations])

    def test_each_fault_of_the_stand_in_world_fails_the_assertion_that_names_it(self) -> None:
        cases = {
            "resync_adds_version": "copy idempotence (second run copies nothing)",
            "resync_copies_bytes": "copy idempotence (second run copies nothing)",
            "resync_same_job": "copy idempotence (second run copies nothing)",
            "warehouse_changes_on_resync": "copy idempotence (second run copies nothing)",
            "manifest_repeats": "copy idempotence (second run checks and publishes nothing new)",
            "load_moves_main": "record load (load branch)",
            "base_wrong": "record load (load branch)",
            "second_load_hidden_branch": "load idempotence (second load)",
            "second_load_writes_warehouse": "load idempotence (second load)",
            "second_checks_write_warehouse": "load idempotence (second table checks)",
            "raw_on_main_early": "record load (snapshots)",
            "copies_left": "record load (copies removed)",
            "planted_wrong_error": "planted failed table check (fault)",
            "planted_moves_main": "planted failed table check (fault)",
            "planted_record_stays": f"{run_minimal.READ_BACK} (teardown)",
            "failed_flag": "table checks (run)",
            "duplicate_check": "table checks (run)",
            "missing_table": "table checks (run)",
            "wrong_snapshots": "table checks (merge)",
            "second_checks_move_main": "load idempotence (second table checks)",
            "folder_missing_field": "run folders (validated)",
            "folder_other_run": "run folders (validated)",
            "folder_other_commit": "run folders (validated)",
            "folder_secret": "run folders (validated)",
            # The result file names no key, so a second changed file shows when the check still fails with the planted one restored.
            "changed_names_other_key": "planted changed file (control)",
            "check_extra_line": "planted changed file (fault)",
            "planted_publish_writes": "planted changed file (fault)",
            "publish_other_refusal": "planted changed file (fault)",
            "sampler_not_ready": "copy (setup)",
            "sampler_dirty_exit": "copy (measure)",
            "sampler_not_covering": "copy (measure)",
            "disk_unreadable_between": "copy resumed (measure)",
            "spark_passes": "planted failing spark check (fault)",
            "spark_refused_before_spark": "planted failing spark check (fault)",
            "spark_clinical_fails": "planted failing spark check (fault)",
            "retry_wait_fails": "copy resumed (sync)",
            "stage_refused": "planted failing spark check (setup)",
            "staging_stays": f"{run_minimal.READ_BACK} (teardown)",
            "spark_job_deadline": "planted failing spark check (fault)",
            "spark_slot_busy": "planted failing spark check (fault)",
            "spark_slot_held": "planted failing spark check (fault)",
            "spark_unknown_word": "planted failing spark check (fault)",
            "spark_moves_main": "planted failing spark check (fault)",
            "spark_moves_load_branch": "planted failing spark check (fault)",
            "spark_container_stays": f"{self.module.CONTAINER_STEP} (teardown)",
            "spark_listing_fails": f"{self.module.CONTAINER_STEP} (teardown)",
            "publish_extra_text": "planted changed file (fault)",
        }
        for fault, assertion in cases.items():
            with self.subTest(fault=fault):
                self.assertIn(assertion, self.with_faults(fault))

    def test_a_planted_prefix_that_is_not_empty_is_refused_and_the_foreign_object_is_never_deleted(self) -> None:
        failed = self.with_faults("plant_prefix_taken")
        self.assertIn("planted files (reserve)", failed)
        self.assertEqual([], self.world.puts)
        self.assertEqual([], [deleted for deleted in self.world.deleted if deleted[0].startswith(PLANT_PREFIX)])
        self.assertEqual(1, len(self.world.store.list_versions(f"{PLANT_PREFIX}foreign")))

    def test_a_foreign_version_that_appears_in_the_planted_prefix_is_left_and_only_the_runs_own_versions_are_deleted(self) -> None:
        failed = self.with_faults("foreign_in_plant_prefix")
        self.assertIn("planted files (cleanup)", failed)
        self.assertEqual(sorted(self.world.puts), sorted(deleted for deleted in self.world.deleted if deleted[0].startswith(PLANT_PREFIX)))
        self.assertEqual(1, len(self.world.store.list_versions(f"{PLANT_PREFIX}foreign")))

    def test_a_planted_load_record_that_could_not_be_written_fails_the_case_and_its_own_folder_is_removed(self) -> None:
        record = self.walk_with("write_refused")
        self.assertIn("planted failed table check (setup)", self.failed(record))
        self.assertEqual([], [config for job, config in self.world.runs.values() if "_planted" in json.dumps(config)])
        self.assertIn(f"remove {self.module.planted_record_folder(TOKEN)}", self.world.calls)
        self.assertEqual(set(), self.world.folders)

    def test_the_run_makes_its_folders_exclusively_and_removes_them_and_reads_them_gone(self) -> None:
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        for folder in (self.module.planted_record_folder(TOKEN), self.module.planted_results_root(TOKEN), STAGING):
            self.assertIn(f"remove {folder}", self.world.calls)
            self.assertNotIn(folder, self.world.folders)
            self.assertEqual([], [name for name in self.world.files if name.startswith(folder)])

    def test_a_folder_of_the_run_that_exists_already_is_refused_and_never_removed_even_when_it_is_empty(self) -> None:
        cases = {
            self.module.planted_record_folder(TOKEN): "planted failed table check (setup)",
            self.module.planted_results_root(TOKEN): "planted failing spark check (setup)",
            STAGING: "planted failing spark check (setup)",
        }
        for folder, assertion in cases.items():
            for existing in ("folder_with_a_file", "empty_folder"):
                with self.subTest(folder=folder, existing=existing):
                    self.world = World()
                    if existing == "folder_with_a_file":
                        self.world.files[f"{folder}/old/table_checks.json"] = "someone's"
                    else:
                        self.world.folders.add(folder)
                    record, _, _ = self.walk()
                    failed = self.failed(record)
                    self.assertIn(assertion, failed)
                    self.assertIn(f"{run_minimal.READ_BACK} (teardown)", failed, "something is at a registered path, so the cleanup is not clean")
                    self.assertNotIn(f"remove {folder}", self.world.calls)
                    self.assertTrue(folder in self.world.folders or f"{folder}/old/table_checks.json" in self.world.files)
                    if folder != self.module.planted_record_folder(TOKEN):
                        self.assertEqual([], self.world.spark_jobs)

    def test_a_results_folder_that_stays_after_its_removal_is_a_failed_cleanup_read_back_from_the_host(self) -> None:
        self.assertIn(f"{run_minimal.READ_BACK} (teardown)", self.with_faults("results_dir_stays"))

    def test_an_absence_is_never_taken_from_a_failed_readback(self) -> None:
        failed = self.with_faults("folder_held_unreadable")
        self.assertIn(f"{run_minimal.READ_BACK} (teardown)", failed)
        self.assertEqual([], [call for call in self.world.calls if call.startswith("remove ")])
        self.assertIn("planted failed table check (fault)", self.with_faults("entries_unreadable"))

    def test_a_run_that_never_ends_in_its_wait_spoils_the_command_and_is_left_for_the_operator(self) -> None:
        # Lead rule C1 (round 24, High 1): a wait whose deadline passes is no accepted result, so the command is not clean where it happens; no terminate,
        # cancel, group stop or job pod deletion is sent after it, and the notice names the run for the operator. (Round 23's terminate of such a run, and
        # its failed-termination case, are gone: the cleanup's own expired wait is CleanOnlyByProofTest's.)
        record, _ = self.walk_to_the_end("load_never_ends")
        self.assertIn("commands (clean)", self.failed(record))
        self.assertEqual([], self.world.terminated)
        self.assert_not_clean(record)
        self.assertIn("dagster_runs=dagster_run_1", self.stderr)

    def test_a_start_whose_reply_was_lost_makes_the_command_not_clean_and_it_sends_nothing_more(self) -> None:
        record, _ = self.walk_to_the_end("start_lost_reply")
        self.assertEqual(["commands (clean)"], self.failed(record))
        self.assertEqual("raw_copy start", [call for call in self.world.calls if call.startswith("raw_copy")][-1])
        self.assert_not_clean(record)

    def test_a_job_whose_wait_failed_is_credited_ended_by_its_accepted_reply_and_the_cleanup_cancels_nothing(self) -> None:
        record, _ = self.walk_to_the_end("retry_wait_fails")
        self.assertEqual(["copy resumed (sync)"], self.failed(record))
        self.assertEqual(1, self.world.calls.count("raw_copy cancel"), "the interruption's cancel alone")
        # Every reply was accepted, but a check failed, so the exit code is not 0 and the command ends with the notice, not the clean line (round 24, Low 3).
        notice = self.module.not_clean_notice(TOKEN, self.context.owned_jobs, self.context.evidence.named_runs)
        self.assertEqual((self.module.token_line(TOKEN) + notice, True), (self.stderr, self.context.evidence.clean))

    def test_a_landing_that_is_not_empty_stops_the_run_in_the_preflight(self) -> None:
        self.world.land(0, 2, completed=False)
        self.world.cluster.job_pod("source-check-2", "Failed")
        record, _, _ = self.walk()
        self.assertEqual(["preflight (setup)"], self.failed(record))
        # The instance and the commit were verified before this check failed, so the cleanup still deletes the ended job pods.
        self.assertEqual({}, self.world.cluster.pods)

    def test_a_passing_planted_set_is_never_published(self) -> None:
        self.walk()
        names = {item.key.split("/")[1] for item in self.world.store.list_versions(MANIFEST_PREFIX)}
        self.assertEqual({"fixed_sample"}, names)

    def test_each_launch_attempt_is_kept_before_it_is_sent_and_carries_a_token_of_its_own(self) -> None:
        self.walk()
        self.assertGreaterEqual(len(self.world.launch_seen), 5)
        self.assertTrue(all(self.world.launch_seen))
        tokens = list(self.world.run_tokens.values())
        self.assertEqual(len(tokens), len(set(tokens)))
        self.assertTrue(all(token.startswith(f"{TOKEN}-") for token in tokens))

    def test_a_launch_whose_reply_was_lost_makes_the_command_not_clean_and_it_sends_nothing_more(self) -> None:
        # Clean slate: a launch reply with no byte is not accepted, so no lookup, later launch, wait or termination is sent, and the launch's entry stays
        # open, so the read-back fails.
        record, _ = self.walk_to_the_end("launch_reply_lost")
        failed = self.failed(record)
        self.assertIn("commands (clean)", failed)
        self.assertIn(f"{run_minimal.UNRESOLVED['dagsterlaunch']} (teardown)", failed)
        self.assertEqual((1, [], []), (len(self.world.launch_seen), self.world.finished_ids, self.world.terminated))
        self.assert_not_clean(record)

    def test_a_run_id_that_is_not_the_launched_run_is_never_waited_for_or_terminated_and_the_run_fails(self) -> None:
        record, _ = self.walk_to_the_end("launch_returns_foreign_run")
        self.assertCountEqual(
            ["commands (clean)", f"{run_minimal.UNRESOLVED['dagsterlaunch']} (teardown)", f"{run_minimal.READ_BACK} (teardown)"], self.failed(record)
        )
        self.assert_not_clean(record)
        # The launch's reply named another run than the launch made, so the launch's own run is not proven either: nothing of it is waited for or ended.
        self.assertEqual([], [run for run in self.world.finished_ids + self.world.terminated if run in ("foreign_run_1", "dagster_run_1")])

    def test_a_dagster_cleanup_that_raises_makes_the_command_not_clean_so_the_rest_of_the_teardown_sends_nothing_to_airbyte(self) -> None:
        with mock.patch.object(self.module, "end_dagster_runs", side_effect=OSError("ssh broke")):
            record, _ = self.walk_to_the_end()
        self.assertIn(f"{self.module.RUNS_STEP} (teardown)", self.failed(record))
        steps = {self.module.JOBS_STEP, self.module.GROUP_STEP, self.module.PODS_STEP}
        self.assertEqual(set(), steps & {item.case for item in record.observations})
        self.assertEqual(
            self.module.token_line(TOKEN) + self.module.not_clean_notice(TOKEN, self.context.owned_jobs, self.context.evidence.named_runs), self.stderr
        )
        self.assertNotEqual(0, self.code)

    # The cleanup deletes Airbyte's job pods that ended, whose specifications hold values as plain text. The failures listed before the code was written: a
    # finished or failed job pod stays; a pod that ends a moment after the job's end is missed; a running or waiting pod is deleted; a pod that is still
    # running passes; a failed deletion, a failed listing or a listing that is not understood passes; the wait has no end; and the deletion is skipped when an
    # earlier part of the cleanup stops.
    JOB_PODS = "cleanup (airbyte job pods)"

    def job_pod_failures(self) -> list[str]:
        return [self.JOB_PODS, f"{self.module.PODS_STEP} (teardown)"]

    def walk_with_job_pods(self, pods: dict[str, str], *faults: str) -> run_minimal.MinimalRecord:
        """A walk whose first sync makes the job pods, so the cleanup at the end meets them."""
        self.world = World()
        # A garbled listing also starts with the sync, so that the reconcile at the start reads a good one.
        self.world.faults = {"garbled_from_the_sync" if fault == "job_pod_listing_garbled" else fault for fault in faults}
        self.world.pods_made_by_sync = dict(pods)
        with mock.patch.object(self.module, "JOB_POD_SECONDS", 0.2):
            record, _, _ = self.walk()
        return record

    # The reconcile at the start of every run (owner, Nov 27 2026: "A"). The failures listed before the code was written: the run starts a sync or a job while
    # a pod that an earlier run left is still there; and a reconcile that fails lets the run go on.
    def group_actions(self) -> list[str]:
        return [group_action(self.module, command) for command in self.world.group_commands]

    def test_the_run_starts_the_ingestion_group_that_the_deploy_left_stopped_after_the_reconcile_and_before_any_call_to_airbyte(self) -> None:
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        up = ["python", "-m", "scripts.stack.groups", "up", "ingestion", "--deadline-seconds", "900"]
        self.assertEqual(["wanted", "up"], self.group_actions()[:2], "the workloads that want a replica are read before the start")
        self.assertEqual(up, self.world.group_commands[1])
        job_pod_commands, syncs, _ = self.world.at_group_commands[0]
        self.assertEqual((1, 0), (job_pod_commands, syncs), "after the reconcile's one job pod command and before any sync")
        self.assertLess(self.world.calls.index("python -m scripts.stack.groups"), self.world.calls.index("raw_copy status"))

    def test_the_run_stops_the_group_it_started_after_it_cancelled_its_jobs_and_before_the_last_job_pod_deletion(self) -> None:
        record, _, _ = self.walk()
        self.assertEqual(["wanted", "up", "down"], self.group_actions())
        self.assertEqual([], self.world.group_commands[2][3:], "nothing wanted a replica before the run, so the stop keeps nothing")
        job_pod_commands, _, cancelled = self.world.at_group_commands[2]
        self.assertEqual((1, True), (job_pod_commands, cancelled), "the cleanup's job pod deletion comes after the stop, and every job ended before it")
        self.assertEqual(2, len(self.world.job_pod_commands))
        self.assertFalse(self.world.ingestion_up)

    def test_a_start_that_says_nothing_was_to_start_is_followed_by_the_stop_that_keeps_what_wanted_a_replica(self) -> None:
        self.world.ingestion_up = True
        self.world.wanted_before = ["airbyte_cron", "airbyte_server"]
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        self.assertEqual(["wanted", "up", "down"], self.group_actions())
        self.assertEqual(["airbyte_cron", "airbyte_server"], self.world.group_commands[-1][3:])

    def test_the_stop_of_the_cleanup_keeps_the_workloads_that_wanted_a_replica_before_the_run(self) -> None:
        self.world.wanted_before = ["airbyte_cron", "airbyte_worker"]
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        self.assertEqual(["airbyte_cron", "airbyte_worker"], self.world.group_commands[-1][3:])

    # Lead rule C1 (round 24) and lead answer A: a group start whose result is not accepted spoils the gate, so the cleanup sends no group stop and no job
    # pod deletion after it, and the notice tells the operator to stop the group by hand.
    def test_when_the_workloads_that_want_a_replica_cannot_be_read_nothing_is_started_stopped_or_deleted_after_it(self) -> None:
        for fault in ("wanted_fails", "wanted_garbled"):
            with self.subTest(fault=fault):
                self.world = World()
                record = self.walk_with_the_world(fault)
                self.assertEqual(["ingestion group (inherited workloads)", "commands (clean)"], self.failed(record))
                self.assertEqual((["wanted"], []), (self.group_actions(), [call for call in self.world.calls if call.startswith("raw_copy")]))
                self.assertEqual(1, len(self.world.job_pod_commands), "only the reconcile's job pod deletion, before the start")
                self.assertIn("stop the ingestion group by hand", self.stderr)

    def test_a_group_that_does_not_start_stops_the_run_before_it_calls_airbyte_and_sends_no_stop(self) -> None:
        for fault in ("group_up_waits", "group_up_fails"):
            with self.subTest(fault=fault):
                self.world = World()
                record = self.walk_with_the_world(fault)
                self.assertEqual(["ingestion group (airbyte ingestion group)", "commands (clean)"], self.failed(record))
                self.assertEqual([], [call for call in self.world.calls if call.startswith("raw_copy")])
                self.assertEqual({}, self.world.runs)
                self.assertEqual(["wanted", "up"], self.group_actions())
                self.assertEqual(1, len(self.world.job_pod_commands), "only the reconcile's job pod deletion, before the start")
                self.assertIn("stop the ingestion group by hand", self.stderr)

    def test_a_group_stop_that_fails_in_the_cleanup_fails_the_run_and_deletes_no_job_pods_after_it(self) -> None:
        record = self.walk_with_the_world("group_down_fails")
        self.assertEqual(["cleanup (airbyte ingestion group)", f"{self.module.GROUP_STEP} (teardown)"], self.failed(record))
        self.assertEqual(1, len(self.world.job_pod_commands), "only the reconcile's job pod deletion")
        self.assertEqual(1, self.stderr.count("NOT CLEAN"))

    def walk_with_the_world(self, *faults: str) -> run_minimal.MinimalRecord:
        self.world.faults = set(faults)
        record, _, _ = self.walk()
        return record

    def test_a_job_pod_that_an_earlier_run_left_is_deleted_after_the_target_is_verified_and_before_the_run_starts_anything(self) -> None:
        self.world = World()
        self.world.cluster.job_pod("source-check-2", "Failed")
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        self.assertEqual((0, 0), self.world.started_at_job_pods[0], "the first job pod command comes before any sync or Dagster run")
        self.assertEqual({}, self.world.cluster.pods)
        cases = [f"{item.case} ({item.step})" for item in record.observations]
        self.assertLess(cases.index("preflight (setup)"), cases.index("reconcile (airbyte job pods)"))

    def test_a_reconcile_that_cannot_clear_the_job_pods_stops_the_run_before_it_starts_anything(self) -> None:
        for pods, faults in (({"replication-job-1-attempt-0": "Running"}, set()), ({"source-check-2": "Failed"}, {"job_pod_delete_fails_now"})):
            with self.subTest(pods=pods):
                self.world = World()
                for name, phase in pods.items():
                    self.world.cluster.job_pod(name, phase)
                if faults:
                    self.world.cluster.fail["pods/"] = 403
                with mock.patch.object(self.module, "JOB_POD_SECONDS", 0.2):
                    record, _, _ = self.walk()
                self.assertIn("reconcile (airbyte job pods)", self.failed(record))
                self.assertEqual((0, {}), (self.world.syncs, self.world.runs))
                self.assertNotIn("raw_copy start", self.world.calls)

    def test_the_cleanup_sends_the_deploys_script_and_it_reads_back_that_no_job_pod_is_left(self) -> None:
        record = self.walk_with_job_pods({"replication-job-1-attempt-0": "Succeeded", "source-check-2": "Failed"})
        self.assertEqual([], self.failed(record))
        self.assertEqual({}, self.world.cluster.pods)
        for command, sent, _ in self.world.job_pod_commands:
            self.assertEqual(["python3", "-I", "-", "--namespace", "airbyte", "--seconds", "0.2"], command)
            self.assertEqual(SCRIPT.read_text(), sent)
        self.assertEqual(2, len(self.world.job_pod_commands), "one at the start and one in the cleanup")
        self.assertEqual(
            "the script reported in its fixed form: True, it reported no job pod left: True, script exit code: 0",
            self.observed(record, "cleanup", "airbyte job pods"),
        )

    def test_a_cleanup_with_no_job_pod_passes(self) -> None:
        self.assertEqual([], self.failed(self.walk_with_job_pods({})))

    def test_a_job_pod_that_ends_a_moment_later_is_waited_for_and_deleted(self) -> None:
        record = self.walk_with_job_pods({"replication-job-1-attempt-0": "Running"}, "job_pod_ends_late")
        self.assertEqual([], self.failed(record))
        self.assertEqual({}, self.world.cluster.pods)

    def test_a_job_pod_that_still_runs_or_waits_at_the_deadline_is_kept_and_fails_the_cleanup(self) -> None:
        for phase in ("Running", "Pending", "Unknown"):
            with self.subTest(phase=phase):
                record = self.walk_with_job_pods({"replication-job-1-attempt-0": phase, "source-check-2": "Failed"})
                self.assertEqual(self.job_pod_failures(), self.failed(record))
                self.assertEqual({"replication-job-1-attempt-0": phase}, self.world.cluster.pods)

    def test_a_failed_deletion_or_a_listing_that_fails_or_is_not_understood_is_a_failed_cleanup(self) -> None:
        for fault in ("job_pod_delete_fails", "job_pod_listing_fails", "job_pod_listing_garbled"):
            with self.subTest(fault=fault):
                record = self.walk_with_job_pods({"source-check-2": "Failed"}, fault)
                self.assertEqual(self.job_pod_failures(), self.failed(record))

    def test_a_pod_that_took_a_listed_name_and_waits_or_runs_is_not_deleted_by_the_cleanup(self) -> None:
        for phase, labels in (("Pending", {"airbyte": "job-pod"}), ("Running", {"app": "other"})):
            with self.subTest(phase=phase):
                self.world = World()
                self.world.pods_made_by_sync = {"source-check-2": "Failed"}
                self.world.cluster.before_delete["source-check-2"] = partial(self.world.cluster.put, "source-check-2", phase, labels)
                with mock.patch.object(self.module, "JOB_POD_SECONDS", 0.2):
                    self.walk()
                self.assertEqual({"source-check-2": phase}, self.world.cluster.pods)

    def test_every_command_for_the_job_pods_gets_no_more_than_the_one_deadline_of_the_cleanup(self) -> None:
        self.walk_with_job_pods({"replication-job-1-attempt-0": "Running", "source-check-2": "Failed"})
        longest = 0.2 + self.module.HOST_MARGIN_SECONDS
        self.assertEqual([], [timeout for _, _, timeout in self.world.job_pod_commands if timeout > longest])
        self.assertEqual(2, len(self.world.job_pod_commands))

    def test_the_job_pods_are_deleted_after_a_failed_check_while_the_command_is_clean_and_never_after_it_is_not(self) -> None:
        for fault, pods in (("retry_wait_fails", {}), ("start_lost_reply", {"source-check-2": "Failed"})):
            with self.subTest(fault=fault):
                self.world = World()
                self.world.faults = {fault}
                self.world.pods_made_by_sync = {"source-check-2": "Failed"}
                self.walk()
                self.assertEqual((1, pods), (self.code, self.world.cluster.pods))

    def test_a_run_folder_counts_only_on_a_passing_host_verdict(self) -> None:
        self.world.faults = {"folder_other_commit"}
        record, _, _ = self.walk()
        self.assertIn("run folders (validated)", self.failed(record))
        self.assertIn("the host validated the folder of each run: False", self.observed(record, "run folders", "validated"))

    def test_the_error_of_a_run_is_read_only_from_a_run_folder_that_the_host_passed(self) -> None:
        self.world.faults = {"folder_other_run", "folder_claims_row_when_failed"}
        record, _, _ = self.walk()
        self.assertIn("planted failed table check (fault)", self.failed(record))

    def test_a_sampler_that_fails_to_start_or_to_be_ready_is_stopped(self) -> None:
        for fault, stops in (("sampler_start_raises", 1), ("sampler_ready_raises", 1), ("second_sampler_start_raises", 2), ("second_sampler_ready_raises", 2)):
            with self.subTest(fault=fault):
                record, _ = self.walk_to_the_end(fault)
                self.assertIn(f"{run_minimal.STEPS_CASE} (setup)", self.failed(record))
                self.assertEqual(stops, self.world.sampler_stops)

    def test_the_planted_job_stages_the_real_load_record_and_starts_the_table_checks_job_once_on_that_folder(self) -> None:
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        self.assertEqual({STAGING: LOAD_RECORD}, self.world.staged)
        (job,) = self.world.spark_jobs
        self.assertEqual(run_owner(), owner_of(job))
        self.assertRegex(owner_of(job), r"[0-9a-f]{32}")
        self.assertEqual(job_words(self.module, f"p4_host_{TOKEN}_fault"), job)

    def test_a_container_that_holds_the_slot_before_the_start_refuses_the_planted_job_and_is_left_alone(self) -> None:
        failed = self.with_faults("spark_slot_held")
        self.assertIn("planted failing spark check (fault)", failed)
        self.assertEqual([], self.world.spark_jobs)
        self.assertEqual({"another_launch": "another_owner"}, self.world.containers)
        self.assertEqual([], [call for call in self.world.calls if call.startswith("container_rm")])

    def test_a_refused_staging_starts_no_job_and_the_cleanup_removes_both_folders(self) -> None:
        failed = self.with_faults("stage_refused")
        self.assertIn("planted failing spark check (setup)", failed)
        self.assertNotIn(f"{run_minimal.READ_BACK} (teardown)", failed)
        self.assertEqual([], self.world.spark_jobs)
        self.assertEqual(set(), self.world.folders)

    def test_a_job_that_passes_its_deadline_has_its_own_container_removed_and_read_back(self) -> None:
        failed = self.with_faults("spark_job_deadline")
        self.assertNotIn(f"{self.module.CONTAINER_STEP} (teardown)", failed)
        self.assertEqual(["container_rm this_launch"], [call for call in self.world.calls if call.startswith("container_rm")])
        self.assertEqual({}, self.world.containers)

    def test_a_container_of_another_launch_that_holds_the_slot_is_never_removed(self) -> None:
        failed = self.with_faults("spark_slot_busy")
        self.assertIn("planted failing spark check (fault)", failed)
        self.assertEqual({"another_launch": "another_owner"}, self.world.containers)
        self.assertEqual([], [call for call in self.world.calls if call.startswith("container_rm")])

    def test_the_only_compose_run_of_the_runner_is_the_table_checks_job_with_a_read_only_staging_volume_and_no_inline_script(self) -> None:
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        self.assertEqual(1, len(self.world.compose_runs), self.world.compose_runs)
        (job,) = self.world.compose_runs
        self.assertEqual(["-m", "spark.launcher", "table_checks", "--staging", f"/staging/p4_host_{TOKEN}_fault"], job[-5:])
        self.assertNotIn("-c", job)
        self.assertEqual(["surgical_risk_table_check_staging:/staging:ro"], [job[i + 1] for i, word in enumerate(job) if word == "--volume"])

    def test_the_run_writes_no_catalog_reference_and_deletes_and_puts_nothing_under_the_warehouse_prefix(self) -> None:
        self.world.store.put_object("warehouse/raw_records/lab_data/data_kept.parquet", b"the load's own")
        record, _, _ = self.walk()
        self.assertEqual([], self.failed(record))
        self.assertEqual([], self.world.catalog_writes)
        self.assertEqual([], [key for key, _ in [*self.world.puts, *self.world.deleted] if not key.startswith(LANDING_PREFIX)])


@unittest.skipUnless(RUNNER.is_file(), "the runner is untracked and not on this computer")
class HostCallsTest(unittest.TestCase):
    """The calls of the runner's ``Host`` and of its Nessie client, with the SSH command replaced by a recorder."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.host = self.module.Host.__new__(self.module.Host)
        self.host.port, self.host.compose, self.host.bucket = 3000, ["docker", "compose"], "example-bucket"
        self.sent: list[tuple[list[str], str | None, float]] = []

    def answer(self, code: int, out: str) -> Any:
        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None) -> tuple[int, str, str]:
            self.sent.append((args, stdin, timeout))
            return code, out, ""

        return mock.patch.object(self.host, "run", run)

    def raw(self, *arguments: str) -> tuple[int, dict[str, Any], str]:
        """The real transport of the raw copy (``Host._raw_copy_call``) with the per-run secret on standard input for a command about the run, as the gate
        sends it (``CommandGate.raw_copy``), so the test reads the parsing of the reply alone."""
        stdin = "0" * 64 + "\n" if "--run" in arguments else None
        found: tuple[int, dict[str, Any], str] = self.host._raw_copy_call(arguments, stdin=stdin, timeout=self.module.COMMAND_SECONDS, mark=None)
        return found

    def test_a_health_reply_of_another_form_fails_the_preflight_and_none_of_it_is_kept(self) -> None:
        marker = "synthetic-marker-in-a-health-reply-0123456789"

        def run(args: list[str], **_options: Any) -> tuple[int, str, str]:
            return 0, marker if "inspect" in args else "0.0.0.0:3000\n" if "port" in args else f"{full_id('service')}\n", ""

        record = minimal()
        host = SimpleNamespace(run=run, compose=["docker", "compose"], port=0, _use_web_port=lambda _port: True)
        with self.assertRaises(self.module.Batch):
            in_gated_step(self.module, self.module.preflight, SimpleNamespace(record=record, host=host))
        self.assertEqual([False], [item.passed for item in record.observations])
        self.assertNotIn(marker, json.dumps([item.observed for item in record.observations]))

    def test_no_branch_or_table_name_that_dagster_or_nessie_replies_reaches_the_record(self) -> None:
        marker = "synthetic_marker_table_0123456789"
        prefix = self.module.TAG_PREFIX
        values = {"load_branch": f"load_{marker}", "head_hash": "a" * 64, "base_hash": "b" * 64}
        values |= {f"snapshot_{table}": "7" for table in self.module.TABLES}
        info = {"status": "SUCCESS", "tags": [{"key": f"{prefix}/{key}", "value": value} for key, value in values.items()]}
        nessie = SimpleNamespace(
            reference=lambda _name: SimpleNamespace(kind=marker, hash="a" * 64),
            head=lambda _name: "b" * 64,
            snapshot_ids=lambda _name: {marker: 7},
            table_keys=lambda _name: [marker],
        )
        record = minimal()
        context = SimpleNamespace(record=record, store=SimpleNamespace(list_versions=lambda _prefix: []), main_before="b" * 64, run_id="run")
        with (
            mock.patch.object(self.module, "run_record_load", return_value=("dagster-run", info)),
            mock.patch.object(self.module, "NessieCatalog", lambda _client: nessie),
        ):
            in_gated_step(self.module, self.module.record_load, context, SimpleNamespace())
        self.assertEqual([True, False, False, True], [item.passed for item in record.observations])
        self.assertNotIn(marker, json.dumps([item.observed for item in record.observations]))

    def test_no_text_that_the_job_pod_commands_write_reaches_the_run_log_or_the_record(self) -> None:
        marker = "synthetic-marker-in-a-stream-0123456789"
        for code in (0, 1, 4):
            with self.subTest(code=code):
                record = minimal()
                self.host.machine = host_target.Machine("100.64.0.9", "run")
                reply = SimpleNamespace(returncode=code, stdout=f"{marker}\n", stderr=f"{marker}\n")
                with (
                    mock.patch.object(self.module, "run_command", return_value=reply),
                    mock.patch.object(host_target, "ssh_arguments", return_value=[]),
                    mock.patch.object(self.module, "JOB_POD_SECONDS", 0.2),
                    mock.patch.object(self.module.time, "sleep", lambda _seconds: None),
                ):
                    in_gated_step(self.module, self.module.remove_job_pods, SimpleNamespace(record=record, host=self.host))
                self.assertNotIn(marker, self.kept(record))
                self.assertEqual([False], [item.passed for item in record.observations])
                self.assertIn(f"script exit code: {code}", record.observations[0].observed)

    def helper(self, name: str, code: int, out: str, err: str = "") -> tuple[Any, str, Any]:
        """The snapshot or the stop through the real ``Host.run`` with a replaced SSH reply. Returns the result, all that is kept and the context."""
        record = minimal()
        self.host.machine = host_target.Machine("100.64.0.9", "run")
        context = SimpleNamespace(record=record, host=self.host, kept_workloads=[])
        reply = SimpleNamespace(returncode=code, stdout=out, stderr=err)
        with mock.patch.object(self.module, "run_command", return_value=reply), mock.patch.object(host_target, "ssh_arguments", return_value=[]):
            result = in_gated_step(self.module, getattr(self.module, name), context)
        return result, self.kept(record), context

    def test_no_text_that_the_snapshot_or_the_stop_helper_writes_reaches_the_record(self) -> None:
        marker = "synthetic-marker-in-a-traceback-0123456789"
        noise = f'Traceback (most recent call last):\n  File "/{marker}/token", line 1\n'
        for name in ("wanted_before", "stop_ingestion_group"):
            for code, out in ((1, noise), (0, noise + '{"status": "ok", "workloads": [], "stopped": 0}'), (255, noise)):
                with self.subTest(helper=name, code=code):
                    result, kept, context = self.helper(name, code, out, noise)
                    self.assertNotIn(marker, kept)
                    self.assertFalse(result)
                    self.assertEqual([False] * len(context.record.observations), [item.passed for item in context.record.observations])

    def test_a_snapshot_counts_only_when_the_whole_reply_is_one_document_of_the_fixed_form(self) -> None:
        good = '{"status": "ok", "workloads": ["airbyte_cron"]}'
        self.assertEqual(["airbyte_cron"], self.helper("wanted_before", 0, good + "\n")[0])
        refused = {
            "a stray line before it": (0, "a warning\n" + good),
            "a stray line after it": (0, good + "\na warning\n"),
            "two documents": (0, good + "\n" + good),
            "a bare list": (0, '["airbyte_cron"]'),
            "another key": (0, '{"status": "ok", "workloads": [], "note": "x"}'),
            "a name of another form": (0, '{"status": "ok", "workloads": ["Not A Name"]}'),
            "no list": (0, '{"status": "ok", "workloads": "airbyte_cron"}'),
            "success with a failed exit": (1, good),
            "a failure with exit 0": (0, '{"status": "failed"}'),
            "an unknown status": (1, '{"status": "synthetic_other_word"}'),
            "nothing": (0, ""),
            "the list named twice, the second without an inherited worker": (
                0,
                '{"status": "ok", "workloads": ["airbyte_cron", "airbyte_worker"], "workloads": ["airbyte_cron"]}',
            ),
            "the status named twice": (0, '{"status": "failed", "status": "ok", "workloads": []}'),
        }
        for name, (code, out) in refused.items():
            with self.subTest(reply=name):
                result, kept, _ = self.helper("wanted_before", code, out)
                self.assertIsNone(result)
                self.assertEqual(("unreadable_reply", None), self.module.wanted_reply(code, out))
                self.assertNotIn("synthetic_other_word", kept)
        for status in ("no_k3s_control", "failed"):
            with self.subTest(status=status):
                self.assertIsNone(self.helper("wanted_before", 1, json.dumps({"status": status}))[0])
                self.assertEqual((status, None), self.module.wanted_reply(1, json.dumps({"status": status})))

    def test_a_stop_passes_only_on_a_whole_reply_with_a_count_inside_its_bounds(self) -> None:
        replies = {
            "stopped one": (0, '{"status": "ok", "stopped": 1}', True),
            "stopped none": (0, '{"status": "ok", "stopped": 0}', True),
            "a stray line before it": (0, 'stopped: x\n{"status": "ok", "stopped": 1}', False),
            "a count below zero": (0, '{"status": "ok", "stopped": -1}', False),
            "more than the group holds": (0, '{"status": "ok", "stopped": 4096}', False),
            "a flag for a count": (0, '{"status": "ok", "stopped": true}', False),
            "text for a count": (0, '{"status": "ok", "stopped": "synthetic_other_word"}', False),
            "no reply": (0, "", False),
            "a failure": (1, '{"status": "failed"}', False),
            "the count named twice": (0, '{"status": "ok", "stopped": 4096, "stopped": 1}', False),
            "the status named twice": (0, '{"status": "failed", "status": "ok", "stopped": 1}', False),
        }
        for name, (code, out, passed) in replies.items():
            with self.subTest(reply=name):
                _, kept, context = self.helper("stop_ingestion_group", code, out)
                self.assertEqual([passed], [item.passed for item in context.record.observations])
                self.assertNotIn("synthetic_other_word", kept)

    def through_ssh(self, *replies: tuple[int, str, str]) -> tuple[run_minimal.MinimalRecord, Any]:
        """The real ``Host.run`` with the SSH command replaced: one reply for each call, in turn. Returns the run record and the patches to enter."""
        record = minimal()
        self.host.machine = host_target.Machine("100.64.0.9", "run")
        answers = [SimpleNamespace(returncode=code, stdout=out, stderr=err) for code, out, err in replies]
        patches = contextlib.ExitStack()
        patches.enter_context(mock.patch.object(self.module, "run_command", side_effect=answers))
        patches.enter_context(mock.patch.object(host_target, "ssh_arguments", return_value=[]))
        return record, patches

    def kept(self, record: run_minimal.MinimalRecord) -> str:
        return json.dumps([[item.case, item.step, item.expected, item.observed] for item in record.observations])

    def test_the_cleanup_cancels_only_the_commands_own_jobs_that_no_accepted_reply_showed_ended_with_the_secret_on_standard_input(self) -> None:
        sent: list[tuple[list[str], str | None]] = []

        def in_code(args: list[str], *, stdin: str | None = None, **_options: Any) -> tuple[int, str, str]:
            sent.append((args, stdin))
            return 0, json.dumps({"job": int(args[args.index("--job") + 1]), "status": "cancelled"}) + "\n", FINISHED

        gate = self.module.CommandGate(secret="5" * 64, host=self.host)
        # An accepted reply showed job 7 ended: the test credits it through the gate's one judge, as an accepted wait does.
        gate._accept(True, None, self.module.Credit(ended_job=7))
        context = SimpleNamespace(record=minimal(), token=TOKEN, owned_jobs=[7, 8], evidence=gate)
        with mock.patch.object(self.host, "in_code", in_code):
            self.assertTrue(in_gated_step(self.module, self.module.end_airbyte_jobs, context))
        self.assertEqual([(["python", "-m", "scripts.ingestion.raw_copy", "cancel", "--job", "8", "--run", TOKEN], "5" * 64 + "\n")], sent)
        self.assertNotIn("5" * 64, json.dumps([item.observed for item in context.record.observations]))
        sent.clear()
        gate.spoil()
        context = SimpleNamespace(record=minimal(), token=TOKEN, owned_jobs=[9], evidence=gate)
        # The capability structure: a gated step of a command that is not clean never runs, so the cleanup's cancel is never reached.
        with mock.patch.object(self.host, "in_code", in_code), self.assertRaises(self.module.NotClean):
            in_gated_step(self.module, self.module.end_airbyte_jobs, context)
        self.assertEqual([], sent, "a command that is not clean cancels nothing")

    def test_a_reply_of_the_raw_copy_counts_only_as_its_one_whole_line_with_its_newline(self) -> None:
        for command, code, reply in (
            ("start", 0, {"job": 3}),
            ("wait", 0, {"job": 3, "status": "succeeded"}),
            ("cancel", 0, {"job": 3, "status": "cancelled"}),
        ):
            for out, wanted in ((json.dumps(reply) + "\n", reply), (json.dumps(reply), {}), (json.dumps(reply) + "\n\n", {}), (json.dumps(reply) + " \n", {})):
                with self.subTest(command=command, out=out):
                    _, patches = self.through_ssh((code, out, FINISHED))
                    with patches:
                        self.assertEqual(wanted, self.raw(*with_job(command))[1])

    def test_a_reply_about_a_job_names_a_status_that_its_command_can_end_with(self) -> None:
        for command, code, status in (
            ("cancel", 0, "running"),
            ("cancel", 0, "pending"),
            ("cancel", 0, "queued"),
            ("wait", 1, "running"),
            ("wait", 1, "queued"),
        ):
            with self.subTest(command=command, status=status):
                _, patches = self.through_ssh((code, json.dumps({"job": 3, "status": status}) + "\n", ""))
                with patches:
                    self.assertEqual((code, {}, "unreadable_reply"), self.raw(*with_job(command)))

    def record_reply(self, run: str = "abc", tag: str = "t-abc", job: str = "table_checks_job", status: str = "STARTED") -> dict[str, Any]:
        tags = [{"key": self.module.LAUNCH_TAG, "value": tag}]
        return {"data": {"runOrError": {"__typename": "Run", "runId": run, "status": status, "jobName": job, "tags": tags}}}

    def proven(self, *runs: str) -> Any:
        """The gate with each run proven for a launch of its own (token ``t-<run>``), over this host."""
        gate = self.module.CommandGate(host=self.host)
        for run in runs or ("abc",):
            attempt = self.module.LaunchAttempt("table_checks_job", f"t-{run}")
            with self.answer(0, "200\n" + json.dumps(self.record_reply(run, attempt.token))):
                prove(self.module, gate, attempt, run)
        self.sent.clear()
        return gate

    def terminates(self, code: int, out: str) -> bool:
        """Whether the gate's termination of a proven run counts; a reply that is not whole and accepted makes the command not clean."""
        gate = self.proven()
        with self.answer(code, out):
            try:
                return bool(in_step(gate, partial(gate.terminate, "abc", Deadline(60))))
            except self.module.NotClean:
                self.assertFalse(gate.clean)
                return False

    def launches(self, code: int, out: str, run: str = "abc") -> str:
        """The run that the gate proves for a launch whose reply is ``out`` and whose record read answers the clean record of ``run``; an empty string when
        the command became not clean."""
        gate = self.module.CommandGate(host=self.host)
        attempt = self.module.LaunchAttempt("table_checks_job", "abcd1234-7")

        def run_call(args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None) -> tuple[int, str, str]:
            self.sent.append((args, stdin, timeout))
            if mark is not None:
                mark()
            query = json.loads(stdin or "{}")["query"]
            if query == self.module.LAUNCH:
                return code, out, ""
            return 0, "200\n" + json.dumps(self.record_reply(run, attempt.token)), ""

        with mock.patch.object(self.host, "run", run_call):
            try:
                return str(in_step(gate, partial(gate.launch, attempt, "table_checks_job", {"ops": {"x": 1}}, Deadline(60))))
            except self.module.NotClean:
                self.assertFalse(gate.clean)
                return ""

    def test_a_termination_reply_of_another_shape_is_no_termination_and_makes_the_command_not_clean(self) -> None:
        for answer in (["synthetic"], "synthetic", 7, [{"__typename": "TerminateRunSuccess", "run": {"runId": "abc"}}]):
            with self.subTest(answer=answer):
                self.assertIs(False, self.terminates(0, "200\n" + json.dumps({"data": {"terminateRun": answer}})))
        for data in (["synthetic"], "synthetic"):
            with self.subTest(data=data):
                self.assertIs(False, self.terminates(0, "200\n" + json.dumps({"data": data})))

    def test_a_termination_that_fails_for_one_run_fails_the_cleanup_and_reaches_the_other_run_only_when_no_reply_named_a_run(self) -> None:
        # Clean slate: a termination reply that is not whole and accepted makes the command not clean, so the other run is not terminated.
        for name, failed, wanted in (
            (
                "a refusal that names the run",
                (0, "200\n" + json.dumps({"data": {"terminateRun": {"__typename": "TerminateRunFailure", "run": {"runId": "run_a"}}}}), ""),
                ["run_a"],
            ),
            ("a reply that was lost", (255, "", ""), ["run_a"]),
        ):
            with self.subTest(name):
                asked: list[str] = []
                gate = self.proven("run_a", "run_b")

                def run(
                    args: list[str],
                    *,
                    stdin: str | None = None,
                    timeout: float = 0,
                    mark: Any = None,
                    failed: tuple[int, str, str] = failed,
                    asked: list[str] = asked,
                ) -> tuple[int, str, str]:
                    query = json.loads(stdin or "{}")
                    run_id = query["variables"]["id"]
                    if query["query"] == self.module.TERMINATE:
                        asked.append(run_id)
                        if run_id == "run_a":
                            return failed
                        return 0, "200\n" + json.dumps({"data": {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": run_id}}}}), ""
                    return 0, "200\n" + json.dumps(self.record_reply(run_id, f"t-{run_id}", status="CANCELED")), ""

                context = SimpleNamespace(record=minimal(), evidence=gate, registry=SimpleNamespace(end_creation=lambda *_: None))
                with mock.patch.object(self.host, "run", run), contextlib.redirect_stderr(io.StringIO()):
                    self.assertFalse(in_gated_step(self.module, self.module.end_dagster_runs, context))
                self.assertEqual(wanted, asked)

    def test_a_reply_about_another_job_than_the_one_asked_is_no_reply(self) -> None:
        record = {"jobId": 99, "status": "succeeded", "rowsSynced": 11, "bytesSynced": 0}
        for command, code, reply in (
            ("wait", 0, {"job": 99, "status": "succeeded"}),
            ("cancel", 0, {"job": 99, "status": "cancelled"}),
            ("record", 0, record),
        ):
            with self.subTest(command=command, code=code):
                _, patches = self.through_ssh((code, json.dumps(reply) + "\n", FINISHED))
                with patches:
                    self.assertEqual((code, {}, "unreadable_reply"), self.raw(*with_job(command, "3")))
                same = {**reply, ("jobId" if command == "record" else "job"): 3}
                _, patches = self.through_ssh((code, json.dumps(same) + "\n", FINISHED))
                with patches:
                    self.assertEqual((code, same, "ok"), self.raw(*with_job(command, "3")))
        own_record = {**record, "jobId": 3}
        for command, reply in (("wait", {"job": 3, "status": "succeeded"}), ("cancel", {"job": 3, "status": "cancelled"}), ("record", own_record)):
            with self.subTest(without_job=command):
                _, patches = self.through_ssh((0, json.dumps(reply) + "\n", FINISHED))
                with patches:
                    self.assertEqual("unreadable_reply", self.raw(command, "--run", TOKEN)[2])

    def test_the_job_pods_pass_only_with_the_scripts_whole_line_that_says_done_and_nothing_left(self) -> None:
        line = "job pods: result=done deleted=1 left=none kubectl=none"
        for out, wanted in (
            (line + "\n", True),
            (line.replace("left=none", "left=Running:1") + "\n", False),
            (line.replace("left=none", "left=unknown") + "\n", False),
            (line.replace("left=none", "left=Pending:1,Running:2") + "\n", False),
            (line.replace("kubectl=none", "kubectl=timeout") + "\n", False),
            (line.replace("kubectl=none", "kubectl=1") + "\n", False),
            (line, False),
            (" " + line + "\n", False),
            (line + " \n", False),
            (line + "\n\n", False),
        ):
            with self.subTest(out=out):
                record = minimal()
                host = SimpleNamespace(run=lambda *_, out=out, **__: (0, out, ""))
                self.assertIs(wanted, in_gated_step(self.module, self.module.remove_job_pods, SimpleNamespace(record=record, host=host)))

    def test_the_count_of_a_folder_is_taken_only_unpadded(self) -> None:
        cases = (("0", 0), ("3", 3), ("12", 12), ("absent", 0), ("notfolder", None), ("0 ", None), (" 0", None), ("0\n", None), ("01", None))
        for out, wanted in (*cases, ("absent ", None), ("absent\n", None), ("", None), ("-1", None), ("+1", None), ("1_0", None), ("\u0663", None)):
            with self.subTest(out=out), mock.patch.object(self.host, "in_code", return_value=(0, out, "")):
                self.assertEqual(wanted, self.host.entries("/folder"))
        with mock.patch.object(self.host, "in_code", return_value=(1, "0", "")):
            self.assertIsNone(self.host.entries("/folder"))

    def test_the_staging_counts_only_with_its_word_unpadded(self) -> None:
        for code, out, wanted in (
            (0, "staged", True),
            (0, "staged\n", False),
            (0, " staged", False),
            (0, "staged ", False),
            (1, "staged", False),
            (0, "refused", False),
        ):
            with self.subTest(code=code, out=out), mock.patch.object(self.host, "in_code", return_value=(code, out, "")):
                self.assertIs(wanted, self.host.stage_planted_lab("/record", "/staging"))

    def test_a_refusal_whose_line_is_padded_or_cut_is_no_refusal_word(self) -> None:
        for err in (
            " raw_copy refused: job_still_active\n",
            "raw_copy refused: job_still_active \n",
            "raw_copy refused: job_still_active",
            "raw_copy refused: job_still_active\n\n",
        ):
            with self.subTest(err=err):
                _, patches = self.through_ssh((1, "", err))
                with patches:
                    self.assertEqual((1, {}, "unreadable_reply"), self.raw(*with_job("start")))

    def test_a_termination_counts_only_for_the_run_that_was_asked(self) -> None:
        for answer, wanted in (
            ({"__typename": "TerminateRunSuccess", "run": {"runId": "abc"}}, True),
            ({"__typename": "TerminateRunSuccess", "run": {"runId": "other"}}, False),
            ({"__typename": "TerminateRunSuccess"}, False),
            ({"__typename": "TerminateRunSuccess", "run": None}, False),
        ):
            with self.subTest(answer=answer):
                self.assertIs(wanted, self.terminates(0, "200\n" + json.dumps({"data": {"terminateRun": answer}})))

    def test_a_refusal_of_the_raw_copy_is_kept_only_as_a_word_of_its_own_list(self) -> None:
        for err, status in (
            ("raw_copy refused: job_still_active\n", "job_still_active"),
            ("raw_copy refused: synthetic_other_word\n", "unreadable_reply"),
            ("raw_copy refused: job_still_active\nssh: synthetic_other_word\n", "unreadable_reply"),
        ):
            with self.subTest(err=err):
                _, patches = self.through_ssh((1, "", err))
                with patches:
                    self.assertEqual((1, {}, status), self.raw(*with_job("start")))
        _, patches = self.through_ssh((255, "", "raw_copy refused: job_still_active\n"))
        with patches:
            self.assertEqual((255, {}, "unreadable_reply"), self.raw(*with_job("start")), "a refusal word counts only with the refusal's own exit status")
        raw = (ROOT / "scripts" / "ingestion" / "raw_copy.py").read_text()
        self.assertEqual(set(re.findall(r'RawCopyError\("([a-z_]+)"\)', raw)), set(self.module.RAW_COPY_REFUSALS))

    def test_each_command_of_the_raw_copy_is_read_only_in_its_own_fixed_form(self) -> None:
        state = {"selection_is_fixed_sample": True, "destination_is_project_landing": True, "files": 11, "active_jobs": 0}
        record = {"jobId": 3, "status": "succeeded", "rowsSynced": 11, "bytesSynced": 5000}
        accepted = [
            ("status", 0, state),
            ("start", 0, {"job": 3}),
            ("wait", 0, {"job": 3, "status": "succeeded"}),
            ("cancel", 0, {"job": 3, "status": "cancelled"}),
            ("record", 0, record),
            *(("record", 0, {**record, "duration": whole}) for whole in ("PT2M30.5S", "PT0S", "PT45S", "P1D", "P1DT2H3M4S")),
        ]
        for command, code, reply in accepted:
            with self.subTest(accepted=command, reply=reply):
                _, patches = self.through_ssh((code, json.dumps(reply) + "\n", FINISHED))
                with patches:
                    self.assertEqual((code, reply, "ok"), self.raw(*with_job(command)))
        # A failed wait ends with its row alone: the held reply is dropped, and the runner keeps the row's code.
        with self.subTest(failed="wait"):
            _, patches = self.through_ssh((1, "", results.line(SYNC_FAILED)))
            with patches:
                self.assertEqual((1, {}, SYNC_FAILED), self.raw(*with_job("wait")))
        # A reply without the finished row after it, or after the finished row of a failed exit, is no reply.
        for code, err in ((0, ""), (0, results.line(SYNC_FAILED)), (1, FINISHED)):
            with self.subTest(code=code, err=err):
                _, patches = self.through_ssh((code, json.dumps({"job": 3}) + "\n", err))
                with patches:
                    self.assertEqual((code, {}, "unreadable_reply"), self.raw("start"))
        word = "synthetic_other_word"
        refused = [
            ("status", 0, {**state, "files": word}),
            ("status", 1, state),
            ("start", 0, {"job": word}),
            ("start", 0, {"job": 3, "note": word}),
            ("wait", 0, {"job": 3, "status": word}),
            ("wait", 0, {"job": 3, "status": "failed"}),
            ("wait", 1, {"job": 3, "status": "succeeded"}),
            ("cancel", 1, {"job": 3, "status": "cancelled"}),
            ("cancel", 0, {"job": 3, "status": word}),
            ("wait", 1, {"job": 3, "status": word}),
            ("record", 0, {**record, "status": word}),
            ("record", 0, {**record, "bytesSynced": word}),
            ("record", 0, {**record, "duration": word}),
            *(("record", 0, {**record, "duration": malformed}) for malformed in ("PT", "P", "P1DT", "PTS", "PT1M2H", "P1D2H", "PT1.S")),
            ("record", 0, {**record, "note": word}),
            ("record", 0, [record]),
        ]
        for command, code, reply in refused:
            with self.subTest(refused=command, reply=reply):
                _, patches = self.through_ssh((code, json.dumps(reply), FINISHED if code == 0 else ""))
                with patches:
                    self.assertEqual((code, {}, "unreadable_reply"), self.raw(*with_job(command)))
        _, patches = self.through_ssh((0, '{"job": 4, "job": 3}', FINISHED))
        with patches:
            self.assertEqual((0, {}, "unreadable_reply"), self.raw(*with_job("start")))

    def test_a_refusal_of_the_raw_copy_on_standard_error_fails_a_clean_reply_beside_it(self) -> None:
        clean = '{"job": 3, "status": "cancelled"}\n'
        for err in ("raw_copy refused: job_still_active\n", "warning\nraw_copy refused: job_still_active\n", "raw_copy refused: job_still_active"):
            with self.subTest(err=err):
                _, patches = self.through_ssh((0, clean, err))
                with patches:
                    code, reply, status = self.raw(*with_job("cancel"))
                self.assertEqual((0, {}), (code, reply))
                self.assertNotEqual("ok", status)
        _, patches = self.through_ssh((0, clean, FINISHED))
        with patches:
            self.assertEqual("ok", self.raw(*with_job("cancel"))[2])

    def test_a_run_read_of_any_reply_shape_gives_no_run_and_the_cleanup_reads_every_owned_run(self) -> None:
        for data in ({"runOrError": [{"__typename": "Run", "runId": "abc", "status": "SUCCESS"}]}, {"runOrError": "Run"}, ["abc"], "abc", 5):
            with self.subTest(data=data):
                gate = self.proven()
                with self.answer(0, "200\n" + json.dumps({"data": data})), self.assertRaises(self.module.NotClean):
                    in_step(gate, partial(gate.wait_final, "abc", Deadline(0.5)))
                self.assertFalse(gate.clean)
        # Clean slate: a record read that is not whole and accepted makes the command not clean, so the other run is not read.
        for name, failed, read_b, final in (
            (
                "a record of another shape that names the run",
                (0, "200\n" + json.dumps({"data": {"runOrError": [{"__typename": "Run", "runId": "run_a", "status": "CANCELED"}]}}), ""),
                False,
                set[str](),
            ),
            (
                "a whole reply that the run is not found",
                (0, "200\n" + json.dumps({"data": {"runOrError": {"__typename": "RunNotFoundError", "message": "m"}}}), ""),
                False,
                set(),
            ),
        ):
            with self.subTest(name):
                asked: list[str] = []
                gate = self.proven("run_a", "run_b")

                def run(
                    args: list[str],
                    *,
                    stdin: str | None = None,
                    timeout: float = 0,
                    mark: Any = None,
                    failed: tuple[int, str, str] = failed,
                    asked: list[str] = asked,
                ) -> tuple[int, str, str]:
                    query = json.loads(stdin or "{}")
                    run_id = query["variables"]["id"]
                    asked.append(f"{'terminate' if query['query'] == self.module.TERMINATE else 'read'} {run_id}")
                    if query["query"] == self.module.TERMINATE:
                        return 0, "200\n" + json.dumps({"data": {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": run_id}}}}), ""
                    if run_id == "run_a":
                        return failed
                    return 0, "200\n" + json.dumps(self.record_reply(run_id, f"t-{run_id}", status="CANCELED")), ""

                context = SimpleNamespace(record=minimal(), evidence=gate, registry=SimpleNamespace(end_creation=lambda *_: None))
                with (
                    mock.patch.object(self.host, "run", run),
                    mock.patch.object(self.module, "CLEANUP_RUN_SECONDS", 0.01),
                    mock.patch.object(self.module.time, "sleep", lambda _seconds: None),
                    contextlib.redirect_stderr(io.StringIO()),
                ):
                    self.assertFalse(in_gated_step(self.module, self.module.end_dagster_runs, context))
                self.assertEqual((read_b, final), ("read run_b" in asked, gate.final))

    def test_the_host_call_gives_the_two_streams_apart_to_its_caller(self) -> None:
        _, patches = self.through_ssh((1, "to standard output", "to standard error"))
        with patches:
            self.assertEqual((1, "to standard output", "to standard error"), self.host.run(["true"]))

    def test_a_launch_and_a_termination_give_only_a_run_id_or_an_accepted_word_of_the_web_servers_answer(self) -> None:
        marker = "synthetic-marker-in-a-server-error-0123456789"
        for typename in ("PythonError", marker):
            with self.subTest(typename=typename):
                failed = {"__typename": typename, "message": marker}
                out = "200\n" + json.dumps({"data": {"launchRun": failed, "terminateRun": failed}})
                self.assertEqual("", self.launches(0, out))
                self.assertFalse(self.terminates(0, out))
        success = {"__typename": "LaunchRunSuccess", "run": {"runId": "abc"}}
        self.assertEqual("abc", self.launches(0, "200\n" + json.dumps({"data": {"launchRun": success}})))
        self.assertEqual(
            "", self.launches(0, "200\n" + json.dumps({"data": {"launchRun": {**success, "message": marker}}})), "a field of another form is no whole answer"
        )

    def test_a_reply_of_the_web_server_or_a_host_file_that_names_a_key_twice_is_not_read(self) -> None:
        twice = '{"data": {"runOrError": {"__typename": "Run", "runId": "other", "runId": "abc", "status": "SUCCESS"}}}'
        gate = self.proven()
        with self.answer(0, f"200\n{twice}"), self.assertRaises(self.module.NotClean):
            in_step(gate, partial(gate.wait_final, "abc", Deadline(0.5)))
        with mock.patch.object(self.host, "in_code", return_value=(0, '{"passed": false, "passed": true, "merged": true}', "")):
            self.assertIsNone(self.host.receipt_flags("/receipt"))
        verdict = '{"ok": false, "ok": true, "problems": [], "error": ""}'
        with mock.patch.object(self.host, "in_code", return_value=(0, verdict, "")), mock.patch.object(self.module.time, "sleep", lambda _seconds: None):
            self.assertEqual({"ok": False, "problems": ["unreadable"], "error": ""}, self.host.checked_folder("abc", "job", COMMIT, budget=0.01))

    def test_no_run_folder_read_is_sent_without_time_left_and_a_verdict_that_arrives_after_the_deadline_is_no_verdict(self) -> None:
        unreadable = {"ok": False, "problems": ["unreadable"], "error": ""}
        passed = '{"ok": true, "problems": [], "error": ""}'
        clock = Clock()
        with mock.patch.object(self.module.time, "monotonic", clock.monotonic), mock.patch.object(self.module.time, "sleep", clock.sleep):
            with mock.patch.object(self.host, "in_code", return_value=(0, passed, "")) as sent:
                self.assertEqual(unreadable, self.host.checked_folder("abc", "job", COMMIT, budget=0))
            self.assertEqual(0, sent.call_count, "no read is sent when no time is left")

            def late(*_args: Any, **_options: Any) -> tuple[int, str, str]:
                clock.now += 10.001
                return 0, passed, ""

            with mock.patch.object(self.host, "in_code", side_effect=late):
                self.assertEqual(unreadable, self.host.checked_folder("abc", "job", COMMIT, budget=10.0))

    def test_control_a_verdict_that_arrives_inside_the_deadline_is_the_verdict(self) -> None:
        passed = '{"ok": true, "problems": [], "error": ""}'
        clock = Clock()
        with mock.patch.object(self.module.time, "monotonic", clock.monotonic), mock.patch.object(self.host, "in_code", return_value=(0, passed, "")):
            self.assertEqual({"ok": True, "problems": [], "error": ""}, self.host.checked_folder("abc", "job", COMMIT, budget=10.0))

    def test_a_run_folder_verdict_that_disagrees_with_its_problems_or_holds_another_key_is_no_verdict(self) -> None:
        for name, reply in (
            ("the older shape, a verdict with an empty record", '{"ok": true, "problems": [], "record": {}}'),
            ("a record beside the flags", '{"ok": true, "problems": [], "error": "", "record": {"outputs": {"error": "a nested value"}}}'),
            ("passed with a problem", '{"ok": true, "problems": ["commit_differs"], "error": ""}'),
            ("failed with no problem", '{"ok": false, "problems": [], "error": ""}'),
            ("a word for the verdict", '{"ok": "true", "problems": [], "error": ""}'),
            ("a text that is no code of the table", '{"ok": true, "problems": [], "error": "synthetic text of an error"}'),
            ("a code with its line break", '{"ok": true, "problems": [], "error": "table_checks_error\\n"}'),
            ("a number for the error", '{"ok": true, "problems": [], "error": 7}'),
            ("a list for the error", '{"ok": true, "problems": [], "error": ["table_checks_error"]}'),
            ("the older flag", '{"ok": true, "problems": [], "refused": true}'),
            ("a row of a folder that failed", '{"ok": false, "problems": ["commit_differs"], "error": "table_checks_error"}'),
            ("a problem that is no word of the list", '{"ok": false, "problems": ["synthetic_other_word"], "error": ""}'),
            ("a problem that is no text", '{"ok": false, "problems": [{"error": "nested"}], "error": ""}'),
            ("another key", '{"ok": true, "problems": [], "error": "", "note": 1}'),
            ("a missing key", '{"ok": true, "problems": []}'),
        ):
            with (
                self.subTest(reply=name),
                mock.patch.object(self.host, "in_code", return_value=(0, reply, "")),
                mock.patch.object(self.module.time, "sleep", lambda _seconds: None),
            ):
                self.assertEqual({"ok": False, "problems": ["unreadable"], "error": ""}, self.host.checked_folder("abc", "job", COMMIT, budget=0.01))

    def test_a_receipt_reply_is_taken_only_with_its_exact_fields_and_types(self) -> None:
        good: dict[str, Any] = {
            "passed": False,
            "merged": False,
            "tables": [{"table": "lab_data", "checks": [{"name": "row count", "passed": False}, {"name": "columns", "passed": True}]}],
            "merged_hash": "",
            "main_hash_before": "a" * 64,
        }
        with mock.patch.object(self.host, "in_code", return_value=(0, json.dumps(good), "")):
            self.assertEqual(good, self.host.receipt_flags("/receipt"))

        def changed(**fields: Any) -> dict[str, Any]:
            return {**good, **fields}

        def check(passed: Any) -> dict[str, Any]:
            return changed(tables=[{"table": "lab_data", "checks": [{"name": "row count", "passed": passed}]}])

        bad = {
            "a number for a check's failure": check(0),
            "a number for a check's pass": check(1),
            "a text for a check's flag": check("false"),
            "a null for a check's flag": check(None),
            "a number for passed": changed(passed=0),
            "a number for merged": changed(merged=0),
            "a check with another key": changed(tables=[{"table": "lab_data", "checks": [{"name": "row count", "passed": False, "rows": 7}]}]),
            "a check whose name is no text": changed(tables=[{"table": "lab_data", "checks": [{"name": 7, "passed": False}]}]),
            "a table with another key": changed(tables=[{"table": "lab_data", "checks": [], "rows": 7}]),
            "tables that are no list": changed(tables={"lab_data": []}),
            "a hash of another form": changed(merged_hash="abc"),
            "a key more": changed(note=1),
            "a key missing": {name: value for name, value in good.items() if name != "merged"},
            "a check name that the required checks do not hold": changed(tables=[{"table": "lab_data", "checks": [{"name": "rows digest", "passed": False}]}]),
            "a check name of no table": changed(tables=[{"table": "lab_data", "checks": [{"name": "synthetic other check", "passed": False}]}]),
            "a table that the required checks do not hold": changed(tables=[{"table": "other_table", "checks": [{"name": "columns", "passed": False}]}]),
        }
        for name, reply in bad.items():
            with self.subTest(name), mock.patch.object(self.host, "in_code", return_value=(0, json.dumps(reply), "")):
                self.assertIsNone(self.host.receipt_flags("/receipt"))

    def test_a_run_folder_verdict_of_the_fixed_flags_is_taken_as_it_is(self) -> None:
        for reply, wanted in (
            ('{"ok": true, "problems": [], "error": ""}', {"ok": True, "problems": [], "error": ""}),
            ('{"ok": true, "problems": [], "error": "table_checks_error"}', {"ok": True, "problems": [], "error": "table_checks_error"}),
            (
                '{"ok": false, "problems": ["commit_differs", "job_differs"], "error": ""}',
                {"ok": False, "problems": ["commit_differs", "job_differs"], "error": ""},
            ),
        ):
            with self.subTest(reply=reply), mock.patch.object(self.host, "in_code", return_value=(0, reply, "")):
                self.assertEqual(wanted, self.host.checked_folder("abc", "job", COMMIT, budget=0.01))

    def test_a_job_is_launched_with_its_own_name_its_configuration_and_the_run_id_of_the_answer_is_returned(self) -> None:
        body = json.dumps({"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "abc"}}}})
        self.assertEqual("abc", self.launches(0, f"200\n{body}"))
        variables = json.loads(self.sent[0][1] or "{}")["variables"]["params"]
        self.assertEqual({"tags": [{"key": "p4_host_token", "value": "abcd1234-7"}]}, variables["executionMetadata"])
        self.assertEqual({"repositoryLocationName": "surgical_risk", "repositoryName": "__repository__", "jobName": "table_checks_job"}, variables["selector"])
        self.assertEqual({"ops": {"x": 1}}, variables["runConfigData"])
        self.assertIn("3000", self.sent[0][0])

    def test_a_refused_launch_gives_no_run_id(self) -> None:
        self.assertEqual("", self.launches(0, '200\n{"data": {"launchRun": {"__typename": "RunConfigValidationInvalid"}}}'))

    def test_an_answer_that_is_not_json_or_not_200_is_an_error_and_never_a_run(self) -> None:
        success = json.dumps({"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "abc"}}}})
        for code, out in ((0, "200\nnot json"), (0, "500\n{}"), (0, f"206\n{success}"), (255, "")):
            with self.subTest(out=out[:20]):
                self.assertEqual("", self.launches(code, out))

    def test_a_command_of_the_container_that_prints_no_json_gives_an_empty_answer_and_a_status_and_each_command_has_its_own_arguments(self) -> None:
        def in_code(args: list[str], **options: Any) -> tuple[int, str, str]:
            self.sent.append((args, None, 0))
            return 1, "", "raw_copy refused: selection_differs\n"

        def product_beside_failure(args: list[str], **options: Any) -> tuple[int, str, str]:
            return 1, "not json", "raw_copy refused: selection_differs\n"

        with mock.patch.object(self.host, "in_code", product_beside_failure):
            self.assertEqual((1, {}, "unreadable_reply"), self.raw("start", "--run", TOKEN), "a product beside a failure is no reply")
        with mock.patch.object(self.host, "in_code", in_code):
            self.assertEqual((1, {}, "selection_differs"), self.raw("start", "--run", TOKEN))
            self.raw("status")
            self.raw("cancel", "--job", "3", "--run", TOKEN)
        self.assertEqual(["python", "-m", "scripts.ingestion.raw_copy", "start", "--run", TOKEN, "--bucket", "example-bucket"], self.sent[0][0])
        self.assertEqual(["python", "-m", "scripts.ingestion.raw_copy", "status", "--bucket", "example-bucket"], self.sent[1][0])
        self.assertEqual(["python", "-m", "scripts.ingestion.raw_copy", "cancel", "--job", "3", "--run", TOKEN], self.sent[2][0])

    def run_finished(self, answers: list[tuple[float, str]], deadline: float) -> tuple[dict[str, Any] | None, list[float]]:
        """The gate's wait for a proven run with a clock: each read takes the seconds of its answer and says its status. Returns the facts (None when none
        is credited, as when a read came back late) and the timeout of each read."""
        clock = FakeClock()
        timeouts: list[float] = []
        queue = list(answers)
        gate = self.proven()

        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None) -> tuple[int, str, str]:
            timeouts.append(timeout)
            took, status = queue.pop(0) if len(queue) > 1 else queue[0]
            clock.now += took
            return 0, "200\n" + json.dumps(self.record_reply(status=status)), ""

        with (
            mock.patch.object(self.host, "run", run),
            mock.patch.object(self.module.time, "monotonic", clock.time),
            mock.patch.object(self.module.time, "sleep", clock.sleep),
        ):
            try:
                return in_step(gate, partial(gate.wait_final, "abc", Deadline(deadline))) or None, timeouts
            except self.module.NotClean:
                # A read whose reply came after the deadline is not accepted, so the command is not clean.
                self.assertFalse(gate.clean)
                return None, timeouts

    def test_a_run_that_ends_in_time_gives_its_facts_and_every_read_gets_only_the_time_that_is_left(self) -> None:
        found, timeouts = self.run_finished([(1, "STARTED"), (1, "STARTED"), (1, "SUCCESS")], deadline=100)
        self.assertEqual("SUCCESS", (found or {}).get("status"))
        self.assertTrue(all(0 < timeout <= 100 for timeout in timeouts), timeouts)
        found, timeouts = self.run_finished([(50, "STARTED")] * 3, deadline=60)
        self.assertIsNone(found)
        self.assertTrue(all(timeout <= 60 for timeout in timeouts), timeouts)
        self.assertLessEqual(timeouts[-1], 10)

    def test_a_success_that_is_read_after_the_deadline_is_not_a_success(self) -> None:
        found, _ = self.run_finished([(90, "SUCCESS")], deadline=60)
        self.assertIsNone(found)

    def test_a_run_is_terminated_with_its_own_id_and_only_an_accepted_termination_counts(self) -> None:
        body = json.dumps({"data": {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": "abc"}}}})
        self.assertTrue(self.terminates(0, f"200\n{body}"))
        self.assertEqual({"id": "abc"}, json.loads(self.sent[0][1] or "{}")["variables"])
        self.assertIn("terminateRun", json.loads(self.sent[0][1] or "{}")["query"])
        refused = json.dumps({"data": {"terminateRun": {"__typename": "TerminateRunFailure", "message": "x"}}})
        self.assertFalse(self.terminates(0, f"200\n{refused}"))
        self.assertFalse(self.terminates(255, ""))


@unittest.skipUnless(RUNNER.is_file(), "the runner is untracked and not on this computer")
class SamplerStop(unittest.TestCase):
    """The stop of the staging sampler with real processes of this computer: the sampler gets time to write its end line, and then the shared stop
    (``cleanup_engine``) confirms that no process of its session is left."""

    # A sampler that ends when it is signalled, as the real one does, and one that ignores the signal. Each says that it is ready.
    ENDS = "import signal, sys, time\nsignal.signal(signal.SIGTERM, lambda *_: sys.exit(7))\nprint(flush=True)\ntime.sleep(60)"
    IGNORES = "import signal, time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\nprint(flush=True)\ntime.sleep(60)"
    # One that ends when it is signalled and leaves the process that it started, whose ID it says. That process ends by itself after a few seconds.
    LEAVES = (
        "import signal, subprocess, sys, time\nsignal.signal(signal.SIGTERM, lambda *_: sys.exit(0))\n"
        "print(subprocess.Popen(['/bin/sleep', '4'], stdout=subprocess.DEVNULL).pid, flush=True)\ntime.sleep(60)"
    )

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name).resolve()
        self.commands: list[list[str]] = []

    def started(self, name: str, script: str, *, interrupted: bool = False) -> Any:
        """A sampler that runs ``script`` in the place of its own command, started and ready. With ``interrupted`` its start is interrupted once it is ready,
        before the launcher gives its process, and the launcher's own stop of it is not confirmed."""
        sampler = self.module.Sampler(["synthetic-host"], "synthetic-node", self.folder, name)
        start, record, said = cleanup_engine.start, cleanup_engine.record, self.folder / f"{name}_said.txt"

        def said_so() -> bool:
            ends = time.monotonic() + 20
            while not said.read_text() and time.monotonic() < ends:
                time.sleep(0.02)
            return bool(said.read_text())

        def interrupt(child: Any) -> None:
            record(child)
            self.assertTrue(said_so(), "control: the stand-in runs")
            raise KeyboardInterrupt

        def in_its_place(command: list[str], **options: Any) -> Any:
            self.commands.append(command)
            # A stop that waits for a process that is left gives up in one second.
            return start([sys.executable, "-c", script], **options | {"stdout": says, "stop_seconds": 1})

        self.addCleanup(self.end, sampler)
        with said.open("wb") as says, mock.patch.object(self.module.cleanup_engine, "start", in_its_place):
            if interrupted:
                with mock.patch.object(cleanup_engine, "record", interrupt), self.assertRaises(cleanup_engine.ProcessGroupSurvived):
                    sampler.start()
            else:
                sampler.start()
        self.assertTrue(said_so(), "control: the stand-in runs")
        return sampler

    def left_by(self, name: str) -> None:
        """Wait until the process that the sampler left has ended by itself."""
        left = int((self.folder / f"{name}_said.txt").read_text())
        ends = time.monotonic() + 30
        while time.monotonic() < ends:
            try:
                os.kill(left, 0)
            except ProcessLookupError:
                return
            time.sleep(0.05)
        self.fail("control: the process that was left ends by itself")

    def refuse(self, sampler: Any, error: BaseException, *refused: int) -> list[int]:
        """Let the signals ``refused`` to the sampler's process raise ``error``. Gives the list of the signals that were asked for."""
        child, asked = sampler.program.child, []
        send = child.send_signal

        def send_signal(number: int) -> None:
            asked.append(number)
            if number in refused:
                raise error
            send(number)

        child.send_signal = send_signal
        return asked

    @staticmethod
    def end(sampler: Any) -> None:
        """No test leaves its sampler running, whatever failed in it."""
        child = sampler.program.child if sampler.program is not None else None
        if child is not None and child.poll() is None:
            vars(child).pop("send_signal", None)
            child.kill()
            child.wait(timeout=10)

    def test_the_sampler_ends_itself_and_its_exit_code_is_given(self) -> None:
        sampler = self.started("ends", self.ENDS)
        self.assertEqual(7, sampler.stop(), "the exit code that the signalled sampler chose, and no kill")
        self.assertEqual(["-m", "scripts.ingestion.staging_peak", "sample"], self.commands[0][1:4])
        self.assertEqual(7, sampler.stop(), "a second stop gives the same answer")

    def test_a_sampler_that_ignores_the_signal_is_killed_after_its_time(self) -> None:
        sampler = self.started("ignores", self.IGNORES)
        with mock.patch.object(self.module, "SAMPLER_STOP_SECONDS", 0.2):
            self.assertEqual(-9, sampler.stop())
        self.assertIsNotNone(sampler.program.child.poll(), "it was killed and reaped")

    def test_a_process_that_the_sampler_left_makes_its_stop_unconfirmed_until_it_is_gone(self) -> None:
        sampler = self.started("leaves", self.LEAVES)
        for _ in range(2):
            with self.assertRaises(cleanup_engine.ProcessGroupSurvived):
                sampler.stop()
        self.left_by("leaves")
        self.assertEqual(0, sampler.stop(), "control: the same stop is confirmed once the process ended")

    def test_a_sampler_whose_start_was_interrupted_is_held_until_its_stop_is_confirmed(self) -> None:
        sampler = self.started("cut", self.LEAVES, interrupted=True)
        context = SimpleNamespace(running_samplers=[sampler])
        self.assertIs(False, self.module.stop_samplers(context), "a process of the interrupted start still runs")
        self.assertEqual([sampler], context.running_samplers, "it is still kept as running, for the next attempt")
        self.left_by("cut")
        self.assertIs(True, self.module.stop_samplers(context), "control: the next attempt confirms it once the process ended")
        self.assertEqual([], context.running_samplers)

    def test_a_signal_that_is_refused_or_interrupted_leaves_the_shared_stop_and_the_next_sampler_to_run(self) -> None:
        for name, error in (("refused", PermissionError(1, "synthetic")), ("interrupted", KeyboardInterrupt())):
            with self.subTest(case=name):
                first, second = self.started(name, self.ENDS), self.started(f"after_{name}", self.ENDS)
                asked = self.refuse(first, error, signal.SIGTERM)
                context = SimpleNamespace(running_samplers=[first, second])
                if isinstance(error, KeyboardInterrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        self.module.stop_samplers(context)
                    self.assertEqual([first], context.running_samplers, "the interrupted stop gave no answer, so its sampler is kept")
                    self.assertIs(True, self.module.stop_samplers(context), "the next attempt confirms it")
                else:
                    self.assertIs(True, self.module.stop_samplers(context), "the shared stop confirmed each one")
                self.assertEqual([signal.SIGTERM, signal.SIGKILL], asked, "the shared stop ran after the signal that failed")
                self.assertEqual((-signal.SIGKILL, 7), (first.program.child.poll(), second.program.child.poll()))
                self.assertEqual([], context.running_samplers)

    def test_a_sampler_that_no_signal_reaches_is_kept_and_the_next_one_is_stopped(self) -> None:
        first, second = self.started("unreached", self.ENDS), self.started("next", self.ENDS)
        self.refuse(first, PermissionError(1, "synthetic"), signal.SIGTERM, signal.SIGKILL)
        context = SimpleNamespace(running_samplers=[first, second])
        self.assertIs(False, self.module.stop_samplers(context))
        self.assertEqual([first], context.running_samplers)
        self.assertEqual(7, second.program.child.poll(), "the next one ended itself")

    def test_no_signal_goes_to_a_process_whose_start_time_is_not_the_recorded_one(self) -> None:
        sampler = self.started("other", self.ENDS)
        child = sampler.program.child
        recorded = cleanup_engine.recorded_of(child)
        row = None if recorded is None else recorded.row
        if row is None:
            self.fail("control: the start time was recorded")
        asked = self.refuse(sampler, AssertionError("control: no signal is refused"))
        for case, other in (
            ("another start time", cleanup_engine.Recorded(cleanup_engine.Row(child.pid, row.start + 1))),
            ("a start time that was not read", cleanup_engine.Recorded(None, "synthetic")),
        ):
            with self.subTest(case=case):
                vars(child)[cleanup_engine.RECORD] = other
                with self.assertRaises(cleanup_engine.ProcessGroupSurvived):
                    sampler.stop()
                self.assertEqual([], asked)
                self.assertIsNone(child.poll(), "the process still runs")
        vars(child)[cleanup_engine.RECORD] = recorded
        self.assertEqual(7, sampler.stop(), "control: with the recorded start time the same sampler is asked to end and ends itself")
        self.assertEqual([signal.SIGTERM], asked)

    def test_a_sampler_that_never_started_has_nothing_to_stop(self) -> None:
        self.assertEqual(-1, self.module.Sampler(["synthetic-host"], "synthetic-node", self.folder, "never").stop())

    def test_the_cleanup_stops_every_sampler_and_fails_for_the_one_that_is_not_confirmed(self) -> None:
        leaves, ends = self.started("leaves", self.LEAVES), self.started("ends", self.ENDS)
        context = SimpleNamespace(running_samplers=[leaves, ends])
        self.assertIs(False, self.module.stop_samplers(context))
        self.assertIsNotNone(ends.program.child.poll(), "the sampler after the unconfirmed one was stopped too")
        self.assertEqual([leaves], context.running_samplers, "only the unconfirmed one is still kept as running")
        context = SimpleNamespace(running_samplers=[self.started("again", self.ENDS)])
        self.assertIs(True, self.module.stop_samplers(context), "control: a confirmed stop")
        self.assertEqual([], context.running_samplers)


@unittest.skipUnless(RUNNER.is_file(), "the runner is untracked and not on this computer")
class HostScriptsTest(unittest.TestCase):
    """The scripts that run on the host (the code location container), executed here against files: they decide what leaves the host."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.host = self.module.Host.__new__(self.module.Host)
        self.host.port, self.host.compose, self.host.bucket = 3000, ["docker", "compose"], "example-bucket"
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

        def in_code(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
            # The scripts of the code location import the project's code, as there: no user site and no environment, but the checkout on the path.
            # The package of the code location (``orchestration/surgical_risk``) lies beside the project's code there (orchestration/Dockerfile).
            path = f"import sys\nsys.path.append({str(ROOT / 'orchestration')!r})\n"
            command = [sys.executable, "-E", "-s", *(path + word if args[index] == "-c" else word for index, word in enumerate(args[1:]))]
            command = command if args[0] == "python" else args
            result = subprocess.run(command, input=stdin, capture_output=True, text=True, timeout=300, check=False, cwd=ROOT)  # noqa: S603
            return result.returncode, result.stdout, result.stderr

        patcher = mock.patch.object(self.host, "in_code", in_code)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_a_receipt_leaves_the_host_as_check_names_and_pass_flags_and_two_hashes_only(self) -> None:
        receipt = {
            "format": "x",
            "manifest": {"bucket": "b", "key": "k", "version_id": "v", "sha256": "d" * 64},
            "passed": True,
            "merged": True,
            "merged_hash": "e" * 64,
            "main_hash_before": "f" * 64,
            "notes": ["a note with 6090 rows"],
            "checked": {
                "tables": [
                    {"table": "track_list", "rows": 6090, "checks": [{"name": "row count", "passed": True, "detail": "row_count 6090 6090", "rows": 6090}]},
                    {"table": "clinical_data", "checks": [{"name": "columns", "passed": False, "detail": "marker_secret_value"}]},
                ]
            },
        }
        path = self.folder / "table_checks.json"
        path.write_text(json.dumps(receipt))
        flags = self.host.receipt_flags(str(path))
        self.assertEqual(
            {
                "passed": True,
                "merged": True,
                "merged_hash": "e" * 64,
                "main_hash_before": "f" * 64,
                "tables": [
                    {"table": "track_list", "checks": [{"name": "row count", "passed": True}]},
                    {"table": "clinical_data", "checks": [{"name": "columns", "passed": False}]},
                ],
            },
            flags,
        )
        self.assertNotIn("6090", json.dumps(flags))
        self.assertNotIn("marker_secret_value", json.dumps(flags))

    def test_a_receipt_of_another_shape_is_refused_and_prints_no_text_of_the_file(self) -> None:
        for text in (
            "not json",
            json.dumps({"passed": True}),
            json.dumps({"passed": True, "merged": True, "checked": {"tables": [{"table": "x" * 90, "checks": []}]}}),
            '{"passed": false, "passed": true, "merged": true}',
        ):
            with self.subTest(text=text[:20]):
                path = self.folder / "bad.json"
                path.write_text(text)
                self.assertIsNone(self.host.receipt_flags(str(path)))
        self.assertIsNone(self.host.receipt_flags(str(self.folder / "missing.json")))

    def make_folder(self, folder_run: str, **changes: Any) -> None:
        folder = self.folder / f"20261125T000000Z_{folder_run}"
        folder.mkdir()
        document: dict[str, Any] = {name: "x" for name in self.module.REQUIRED_FIELDS} | {"run_id": folder_run, "job_name": "record_load_job", "commit": COMMIT}
        document |= {"tags": {"secret": "extra field"}, "recorded_utc": "x"}
        document |= changes
        (folder / "record.json").write_text(json.dumps(document))

    RUN = "11111111-2222-3333-4444-555555555555"

    def folder_verdict(self, **overrides: Any) -> dict[str, Any]:
        arguments = {"run_id": self.RUN, "job": "record_load_job", "commit": COMMIT} | overrides
        clock = Clock()

        def to_the_deadline(_seconds: float) -> None:
            clock.now += self.module.FOLDER_SECONDS

        # One read inside the budget: the test's clock stands still while the script runs and reaches the deadline at the first wait. Only the runner and its
        # deadline read this clock. The real process of the script keeps the shared ``time`` module, whose ``sleep`` the wait for a process also calls.
        controlled = SimpleNamespace(monotonic=clock.monotonic, sleep=to_the_deadline)
        with (
            mock.patch.object(self.module, "RUNS_ON_HOST", str(self.folder)),
            mock.patch.object(self.module, "time", controlled),
            mock.patch.object(deadline_module, "time", controlled),
        ):
            verdict: dict[str, Any] = self.host.checked_folder(arguments["run_id"], arguments["job"], arguments["commit"], budget=self.module.FOLDER_SECONDS)
        return verdict

    def test_a_run_folder_of_the_launched_run_and_the_deployed_commit_leaves_the_host_as_fixed_flags_alone(self) -> None:
        self.make_folder(self.RUN)
        self.assertEqual({"ok": True, "problems": [], "error": ""}, self.folder_verdict())

    def test_the_host_sends_the_row_of_a_passed_folder_s_error_and_never_another_text_of_it(self) -> None:
        refusal = "the snapshot of clinical_data at the recorded hash is not the recorded one"
        for outputs, wanted in (
            ({"error": "table_checks_error"}, "table_checks_error"),
            ({"error": "table_checks_check_failed"}, "table_checks_check_failed"),
            ({"error": refusal}, ""),
            ({"error": "the table checks could not run: " + refusal}, ""),
            ({"error": "refused: table checks error"}, ""),
            ({"error": "table_checks_error\n"}, ""),
            ({"error": " table_checks_error"}, ""),
            ({"error": ""}, ""),
            ({"error": 7}, ""),
            ({"error": ["table_checks_error"]}, ""),
            ({"error": {"text": refusal}}, ""),
            ({}, ""),
        ):
            with self.subTest(outputs=outputs):
                for entry in self.folder.iterdir():
                    shutil.rmtree(entry)
                self.make_folder(self.RUN, outputs=outputs)
                self.assertEqual({"ok": True, "problems": [], "error": wanted}, self.folder_verdict())
        for entry in self.folder.iterdir():
            shutil.rmtree(entry)
        self.make_folder(self.RUN, outputs={"error": "table_checks_error"}, commit="2" * 40)
        self.assertEqual({"ok": False, "problems": ["commit_differs"], "error": ""}, self.folder_verdict())

    def test_a_run_folder_whose_file_goes_on_past_the_read_limit_is_not_passed(self) -> None:
        self.make_folder(self.RUN)
        path = next(self.folder.glob("*/record.json"))
        text = path.read_text()
        path.write_text(text + " " * (4_000_000 - len(text)) + "not JSON after the limit")
        self.assertEqual({"ok": False, "problems": ["too_long"], "error": ""}, self.folder_verdict())
        path.write_text(text + " " * (4_000_000 - len(text)))
        self.assertEqual({"ok": True, "problems": [], "error": ""}, self.folder_verdict())

    def test_the_row_that_the_case_reads_is_the_one_that_a_run_folder_keeps_for_the_planted_copy_s_snapshot(self) -> None:
        nessie = mock.Mock()
        nessie.reference.return_value = SimpleNamespace(kind="BRANCH", hash=BRANCH_HEAD)
        record: Any = SimpleNamespace(branch="load", branch_hash=BRANCH_HEAD, tables={"clinical_data": 11})
        with mock.patch.object(checks, "table_snapshot", return_value=12), self.assertRaises(checks.TableChecksError) as raised:
            checks.confirm_load(nessie, record)
        shown = results.TABLE[describe(raised.exception)].advice
        self.assertEqual(self.module.SNAPSHOT_REFUSAL_CODE, error_code(f"dagster._core.definitions.events.Failure: {shown}"))
        self.assertIn('["clinical_data"] += 1', self.module.PLANT_LOAD_RECORD_SCRIPT)

    def planted_case_verdict(self, refusal: checks.FixedTableChecksError) -> bool:
        """Whether the planted failed-check case credits a run whose error is the one that the controller raises for ``refusal``: the row of the run's
        error goes through the real run folder code and the real host script, as in a run."""
        dagster_code = describe(refusal)
        recorded = error_code(f"dagster.Failure: {results.TABLE[dagster_code].advice}")
        run_id, commit = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "1" * 40
        self.make_folder(run_id, job_name="table_checks_job", commit=commit, outputs={"error": recorded})
        verdict = self.folder_verdict(run_id=run_id, job="table_checks_job", commit=commit)
        context = mock.Mock(token=run_id.replace("-", ""), run_id=run_id, commit=commit, record_directory="/synthetic/records")
        context.evidence.handle.return_value = context.evidence.reader.return_value = context.host
        context.host.nessie = context.nessie
        context.host.checked_folder.return_value = verdict
        context.host.plant_load_record.return_value = True
        context.host.entries.return_value = 0
        context.nessie.head.return_value = "a" * 64
        context.nessie.reference.return_value = SimpleNamespace(hash="b" * 64)
        with (
            mock.patch.object(self.module, "registered_folder", return_value=True),
            mock.patch.object(self.module, "run_table_checks", return_value=(run_id, {"status": "FAILURE"})),
        ):
            self.module.planted_table_check(context, {"branch": "synthetic_branch", "head": "b" * 64})
        return bool(context.record.check.call_args.args[3])

    def refusal_of(self, snapshot: object) -> checks.FixedTableChecksError:
        """The error that ``confirm_load`` raises for a table that Nessie holds at ``snapshot`` (None: the table is not on the branch)."""
        nessie = mock.Mock()
        nessie.reference.return_value = SimpleNamespace(kind="BRANCH", hash=BRANCH_HEAD)
        if snapshot is None:
            nessie.content.side_effect = NessieError("synthetic missing table", status=404, error_code=CONTENT_NOT_FOUND)
        else:
            nessie.content.return_value = {"snapshotId": snapshot}
        record: Any = SimpleNamespace(branch="load", branch_hash=BRANCH_HEAD, tables={"clinical_data": 7})
        with self.assertRaises(checks.FixedTableChecksError) as raised:
            checks.confirm_load(nessie, record)
        return raised.exception

    def test_the_planted_snapshot_case_credits_the_snapshot_refusal_and_no_other_refusal_of_the_table_checks(self) -> None:
        self.assertTrue(self.planted_case_verdict(self.refusal_of(9)))
        for entry in self.folder.iterdir():
            shutil.rmtree(entry)
        self.assertFalse(self.planted_case_verdict(self.refusal_of(None)), "a missing table was credited as the planted snapshot")
        self.assertNotEqual(describe(self.refusal_of(9)), describe(self.refusal_of(None)))

    def test_a_run_folder_whose_required_field_is_not_there_or_is_null_is_not_passed(self) -> None:
        for entry in self.folder.iterdir():
            shutil.rmtree(entry)
        self.make_folder(self.RUN)
        path = next(self.folder.glob("*/record.json"))
        document = json.loads(path.read_text())
        document["status"] = None
        path.write_text(json.dumps(document))
        self.assertEqual({"ok": False, "problems": ["fields_missing"], "error": ""}, self.folder_verdict())

    def test_each_fault_of_a_run_folder_is_named(self) -> None:
        cases = {
            "run_id_differs": ({"run_id": "99999999-2222-3333-4444-555555555555"}, "record_load_job"),
            "commit_differs": ({"commit": "2" * 40}, "record_load_job"),
            "job_differs": ({}, "table_checks_job"),
        }
        for problem, (changes, job) in cases.items():
            with self.subTest(problem=problem):
                for entry in self.folder.iterdir():
                    shutil.rmtree(entry)
                self.make_folder(self.RUN, **changes)
                verdict = self.folder_verdict(job=job)
                self.assertFalse(verdict["ok"])
                self.assertIn(problem, verdict["problems"])
        for entry in self.folder.iterdir():
            shutil.rmtree(entry)
        self.make_folder(self.RUN)
        document = json.loads(next(self.folder.glob("*/record.json")).read_text())
        document.pop("outputs")
        next(self.folder.glob("*/record.json")).write_text(json.dumps(document))
        self.assertIn("fields_missing", self.folder_verdict()["problems"])
        path = next(self.folder.glob("*/record.json"))
        path.write_text('{"commit": "' + "2" * 40 + '", ' + json.dumps(document)[1:])
        self.assertEqual(["not_json"], self.folder_verdict()["problems"])

    def test_a_secret_shaped_text_fails_the_folder_and_none_of_its_text_leaves(self) -> None:
        self.make_folder(self.RUN, outputs={"error": "client_secret=abc"})
        verdict = self.folder_verdict()
        self.assertEqual({"ok": False, "problems": ["secret_shaped_text"], "error": ""}, verdict)
        self.assertNotIn("abc", json.dumps(verdict))

    def test_no_folder_or_two_folders_of_one_run_are_a_problem(self) -> None:
        self.assertIn("no_folder", self.folder_verdict()["problems"])
        self.make_folder(self.RUN)
        (first,) = self.folder.iterdir()
        shutil.copytree(first, self.folder / f"20261126T000000Z_{self.RUN}")
        self.assertEqual({"ok": False, "problems": ["no_folder"], "error": ""}, self.folder_verdict())

    def test_each_candidate_is_read_before_the_folders_of_a_run_are_counted(self) -> None:
        """An entry that ends in the run's ID is the run's folder only by its content, the product's own rule (``run_folder.recorded_folders``): the entry
        beside the good folder was counted unread, so the check refused a run whose one folder is whole."""
        self.make_folder(self.RUN)
        (good,) = self.folder.iterdir()
        text = (good / "record.json").read_text()
        other_run = json.dumps(json.loads(text) | {"run_id": "99999999-2222-3333-4444-555555555555"})
        other_job = json.dumps(json.loads(text) | {"job_name": "another_job"})
        beside: dict[str, bytes | None] = {
            "a cut record": text[:-9].encode(),
            "an empty folder": None,
            "bytes that are no text": b"\xff\xfe",
            "an empty object": b"{}",
            "the record of another run": other_run.encode(),
            "the record of another job": other_job.encode(),
        }
        for stamp in ("20261124T235959Z", "20261126T000000Z"):
            entry = self.folder / f"{stamp}_{self.RUN}"
            for label, content in beside.items():
                with self.subTest(label, stamp=stamp):
                    shutil.rmtree(entry, ignore_errors=True)
                    entry.mkdir()
                    if content is not None:
                        (entry / "record.json").write_bytes(content)
                    self.assertEqual({"ok": True, "problems": [], "error": ""}, self.folder_verdict())
                    self.assertEqual(["commit_differs"], self.folder_verdict(commit="2" * 40)["problems"], "the good folder is the one that is judged")
            shutil.rmtree(entry)
            entry.write_text(text)
            with self.subTest("a file in the place of a folder", stamp=stamp):
                self.assertEqual({"ok": True, "problems": [], "error": ""}, self.folder_verdict())
            entry.unlink()

    def test_entries_of_which_none_holds_the_run_are_no_folder_unless_one_alone_holds_a_record(self) -> None:
        empty, cut = self.folder / f"20261124T000000Z_{self.RUN}", self.folder / f"20261126T000000Z_{self.RUN}"
        empty.mkdir()
        self.assertEqual(["no_folder"], self.folder_verdict()["problems"], "an empty folder")
        cut.mkdir()
        (cut / "record.json").write_text('{"run_id": ')
        self.assertEqual(["not_json"], self.folder_verdict()["problems"], "the one record is named by its own problem")
        self.make_folder(self.RUN, run_id="99999999-2222-3333-4444-555555555555")
        self.assertEqual(["no_folder"], self.folder_verdict()["problems"], "two records, none of them the run's")

    def test_a_refused_run_folder_shows_only_fixed_problem_words_and_none_of_its_content(self) -> None:
        marker = "marker_outputs_text_9f2c"
        for changes, job in (
            ({"run_id": "99999999-2222-3333-4444-555555555555"}, "record_load_job"),
            ({"commit": "2" * 40}, "record_load_job"),
            ({}, "table_checks_job"),
        ):
            with self.subTest(changes=changes, job=job):
                for entry in self.folder.iterdir():
                    shutil.rmtree(entry)
                self.make_folder(self.RUN, outputs={"error": marker}, **changes)
                with mock.patch.object(self.module, "RUNS_ON_HOST", str(self.folder)):
                    code, out, _ = self.host.in_code(
                        ["python", "-c", self.module.FOLDER_SCRIPT, str(self.folder), self.RUN, job, COMMIT, ",".join(sorted(self.module.REQUIRED_FIELDS))]
                    )
                self.assertEqual(0, code)
                answer = json.loads(out)
                self.assertEqual({"ok", "problems", "error"}, set(answer))
                self.assertEqual((False, ""), (answer["ok"], answer["error"]))
                self.assertNotIn(marker, out)
                self.assertTrue(all(re.fullmatch(r"[a-z_]+", word) for word in answer["problems"]))
        for entry in self.folder.iterdir():
            shutil.rmtree(entry)
        document = {name: "x" for name in self.module.REQUIRED_FIELDS} | {
            "run_id": self.RUN,
            "job_name": "record_load_job",
            "commit": COMMIT,
            "outputs": {"error": marker},
        }
        document.pop("limits")
        self.make_folder(self.RUN, outputs={"error": marker})
        next(self.folder.glob("*/record.json")).write_text(json.dumps(document))
        verdict = self.folder_verdict()
        self.assertEqual({"ok": False, "problems": ["fields_missing"], "error": ""}, verdict)
        self.assertNotIn(marker, json.dumps(verdict))

    def test_a_receipt_whose_flags_are_not_booleans_is_refused_and_never_read_as_a_failure(self) -> None:
        def receipt(**changes: Any) -> str:
            checks = [{"name": "rows digest", "passed": changes.pop("check", False)}]
            return json.dumps({"passed": False, "merged": False, "checked": {"tables": [{"table": "track_list", "checks": checks}]}} | changes)

        path = self.folder / "flags.json"
        for name, text in (
            ("a text for a check's flag", receipt(check="no")),
            ("a number for a check's flag", receipt(check=0)),
            ("a null for a check's flag", receipt(check=None)),
            ("a text for passed", receipt(passed="no")),
            ("a number for merged", receipt(merged=0)),
        ):
            with self.subTest(name):
                path.write_text(text)
                self.assertIsNone(self.host.receipt_flags(str(path)))
        path.write_text(receipt(check=True))
        self.assertEqual([{"name": "rows digest", "passed": True}], self.host.receipt_flags(str(path))["tables"][0]["checks"])

    def test_a_receipt_with_a_table_or_a_check_name_that_the_required_checks_do_not_hold_is_refused_on_the_host(self) -> None:
        def receipt(table: str, check: str) -> str:
            return json.dumps({"passed": True, "merged": True, "checked": {"tables": [{"table": table, "checks": [{"name": check, "passed": True}]}]}})

        for table, check in (
            ("clinical_data", "six thousand ninety"),
            ("clinical_data", "rows digest"),
            ("another_table", "columns"),
            ("track list", "columns"),
        ):
            with self.subTest(table=table, check=check):
                path = self.folder / "unknown.json"
                path.write_text(receipt(table, check))
                self.assertIsNone(self.host.receipt_flags(str(path)))
        path = self.folder / "known.json"
        path.write_text(receipt("track_list", "rows digest"))
        self.assertEqual("rows digest", self.host.receipt_flags(str(path))["tables"][0]["checks"][0]["name"])

    @unittest.skipIf(os.geteuid() == 0, "root reads every folder")
    def test_a_permission_error_or_a_path_under_a_file_is_unreadable_and_never_absent(self) -> None:
        (self.folder / "locked").mkdir()
        (self.folder / "locked" / "child").write_text("x")
        (self.folder / "locked" / "folder").mkdir()
        (self.folder / "file").write_text("x")
        (self.folder / "locked").chmod(0)
        self.addCleanup((self.folder / "locked").chmod, 0o700)
        for path in (self.folder / "locked" / "child", self.folder / "locked" / "folder", self.folder / "file" / "child"):
            with self.subTest(path=path.name):
                self.assertIsNone(self.host.folder_held(str(path)))
                self.assertIsNone(self.host.entries(str(path)))
                self.assertFalse(self.host.delete_folder(str(path), "1:1"))
        self.assertIs(False, self.host.folder_held(str(self.folder / "missing")))
        self.assertEqual(0, self.host.entries(str(self.folder / "missing")))

    def test_a_folder_is_made_exclusively_and_one_that_exists_in_any_form_is_refused(self) -> None:
        path = self.folder / "made"
        code, identity = self.host.make_folder(str(path))
        self.assertEqual((0, run_registry.folder_identity(path)), (code, identity))
        self.assertTrue(path.is_dir())
        (path / "mine").write_text("x")
        self.assertEqual((1, None), self.host.make_folder(str(path)))
        self.assertEqual("x", (path / "mine").read_text())
        (self.folder / "file").write_text("x")
        (self.folder / "link").symlink_to(self.folder / "nowhere")
        for taken in (self.folder / "file", self.folder / "link", self.folder / "no" / "parent"):
            with self.subTest(taken=taken.name):
                self.assertEqual((1, None), self.host.make_folder(str(taken)))

    def test_a_create_reply_gives_an_identity_only_in_its_exact_form_with_exit_0(self) -> None:
        path = str(self.folder / "made")
        for reply, expected in (
            ((0, "2049:7001"), (0, "2049:7001")),
            ((0, "2049:7001\n"), (0, None)),
            ((0, "2049:"), (0, None)),
            ((0, ""), (0, None)),
            ((0, "folder"), (0, None)),
            ((1, "2049:7001"), (1, None)),
            ((255, ""), (255, None)),
        ):
            with self.subTest(reply=reply), mock.patch.object(self.host, "in_code", lambda *_, reply=reply, **__: (*reply, "")):
                self.assertEqual(expected, self.host.make_folder(path))

    def test_a_tree_removal_refuses_what_is_not_a_folder_and_reads_a_missing_one_as_done(self) -> None:
        (self.folder / "file").write_text("x")
        (self.folder / "target").mkdir()
        (self.folder / "link").symlink_to(self.folder / "target")
        identity = str(run_registry.folder_identity(self.folder / "target"))
        for path in (self.folder / "file", self.folder / "link"):
            self.assertFalse(self.host.delete_folder(str(path), identity))
        self.assertTrue((self.folder / "file").exists())
        self.assertTrue((self.folder / "target").is_dir())
        self.assertTrue(self.host.delete_folder(str(self.folder / "missing"), identity))
        (self.folder / "target" / "child").write_text("1")
        self.assertTrue(self.host.delete_folder(str(self.folder / "target"), identity))
        self.assertFalse((self.folder / "target").exists())
        self.assertEqual(["file", "link"], sorted(path.name for path in self.folder.iterdir()), "no staged name is left")

    def test_a_tree_removal_removes_only_the_directory_of_the_identity_that_it_was_asked_for(self) -> None:
        path = self.folder / "made"
        _, identity = self.host.make_folder(str(path))
        (path / "mine").write_text("x")
        other = self.folder / "other"
        other.mkdir()
        self.assertFalse(self.host.delete_folder(str(path), str(run_registry.folder_identity(other))), "another folder's identity")
        self.assertEqual("x", (path / "mine").read_text())
        path.rename(self.folder / "moved_away")
        path.mkdir()
        (path / "theirs").write_text("y")
        self.assertFalse(self.host.delete_folder(str(path), str(identity)), "a directory that took the place of the run's own")
        self.assertEqual("y", (path / "theirs").read_text())
        self.assertEqual(["made", "moved_away", "other"], sorted(name.name for name in self.folder.iterdir()), "the replacement is put back")

    def test_a_directory_that_takes_the_place_between_the_check_and_the_move_is_put_back_and_never_removed(self) -> None:
        path = self.folder / "made"
        _, identity = self.host.make_folder(str(path))
        aside = self.folder / "the_runs_own"
        calls: list[tuple[bytes, bytes]] = []

        def rename(*args: Any) -> int:
            old, new = (args[1], args[3]) if len(args) == 5 else (args[0], args[1])
            calls.append((old, new))
            if len(calls) == 1:
                # Another actor swaps the folder right after the script read it and before the move.
                os.rename(old, aside)
                os.mkdir(old)
            if os.path.lexists(new):
                return -1
            os.rename(old, new)
            return 0

        library = SimpleNamespace(renamex_np=rename, renameat2=rename)
        with (
            mock.patch("ctypes.CDLL", lambda *_, **__: library),
            mock.patch.object(sys, "argv", ["-c", str(path), str(identity)]),
            self.assertRaises(SystemExit) as stopped,
        ):
            exec(self.module.REMOVE_TREE_SCRIPT, {"__name__": "__main__"})  # noqa: S102 - the host's own script, run here as on the host
        self.assertEqual(1, stopped.exception.code)
        self.assertEqual(2, len(calls), "the move and the move back")
        self.assertTrue(path.is_dir(), "the replacement is put back at its name")
        self.assertEqual(str(identity), run_registry.folder_identity(aside), "the run's own folder was never removed either")
        self.assertFalse(Path(f"{path}{self.module.REMOVING_SUFFIX}").exists())

    def test_a_directory_of_another_identity_is_never_moved_at_all(self) -> None:
        path = self.folder / "made"
        path.mkdir()
        calls: list[tuple[Any, ...]] = []

        def rename(*args: Any) -> int:
            calls.append(args)
            return 0

        library = SimpleNamespace(renamex_np=rename, renameat2=rename)
        with (
            mock.patch("ctypes.CDLL", lambda *_, **__: library),
            mock.patch.object(sys, "argv", ["-c", str(path), "2049:1"]),
            self.assertRaises(SystemExit) as stopped,
        ):
            exec(self.module.REMOVE_TREE_SCRIPT, {"__name__": "__main__"})  # noqa: S102 - the host's own script, run here as on the host
        self.assertEqual((1, []), (stopped.exception.code, calls))
        self.assertTrue(path.is_dir())

    def test_with_no_rename_that_refuses_an_existing_name_the_folder_is_not_moved_or_removed(self) -> None:
        path = self.folder / "made"
        _, identity = self.host.make_folder(str(path))
        (path / "inside.txt").write_text("x")
        for platform in ("linux", "darwin", "other"):
            with (
                self.subTest(platform=platform),
                mock.patch("ctypes.CDLL", lambda *_, **__: SimpleNamespace()),
                mock.patch.object(sys, "platform", platform),
                mock.patch.object(sys, "argv", ["-c", str(path), str(identity)]),
                self.assertRaises(SystemExit) as stopped,
            ):
                exec(self.module.REMOVE_TREE_SCRIPT, {"__name__": "__main__"})  # noqa: S102 - the host's own script, run here as on the host
            self.assertEqual(1, stopped.exception.code)
            self.assertEqual("x", (path / "inside.txt").read_text())
            self.assertFalse(Path(f"{path}{self.module.REMOVING_SUFFIX}").exists())

    def test_a_staged_name_beside_a_folder_blocks_its_removal_and_its_read(self) -> None:
        path = self.folder / "made"
        _, identity = self.host.make_folder(str(path))
        staged = self.folder / f"made{self.module.REMOVING_SUFFIX}"
        staged.mkdir()
        self.assertIsNone(self.host.folder_held(str(path)), "a removal of an earlier step may be half done")
        self.assertFalse(self.host.delete_folder(str(path), str(identity)))
        self.assertTrue(path.is_dir())
        path.rmdir()
        self.assertIsNone(self.host.folder_held(str(path)), "nothing at the path but the staged name is still there")

    def test_the_read_of_a_folder_answers_only_for_a_real_folder_or_for_nothing_and_gives_no_answer_for_a_link_or_a_file(self) -> None:
        (self.folder / "real").mkdir()
        (self.folder / "file").write_text("x")
        (self.folder / "link_to_a_folder").symlink_to(self.folder / "real")
        (self.folder / "link_to_nothing").symlink_to(self.folder / "nowhere")
        self.assertIs(True, self.host.folder_held(str(self.folder / "real")))
        self.assertIs(False, self.host.folder_held(str(self.folder / "missing")))
        for name in ("file", "link_to_a_folder", "link_to_nothing"):
            with self.subTest(name=name):
                self.assertIsNone(self.host.folder_held(str(self.folder / name)))
        for reply in ((1, "folder"), (255, "absent"), (0, "folder\n"), (0, "a folder"), (0, "")):
            with self.subTest(reply=reply), mock.patch.object(self.host, "in_code", lambda *_, reply=reply, **__: (*reply, "")):
                self.assertIsNone(self.host.folder_held(str(self.folder / "real")))

    def test_entries_counts_a_folder_and_reads_a_missing_one_as_empty_and_a_file_as_unknown(self) -> None:
        (self.folder / "x").mkdir()
        (self.folder / "x" / "one").write_text("1")
        self.assertEqual(1, self.host.entries(str(self.folder / "x")))
        self.assertEqual(0, self.host.entries(str(self.folder / "missing")))
        (self.folder / "file").write_text("1")
        self.assertIsNone(self.host.entries(str(self.folder / "file")))

    def record_of_the_load(self, text: str | None = None) -> Path:
        path = self.folder / "load.json"
        path.write_text(text if text is not None else json.dumps(LOAD_RECORD_DOCUMENT))
        return path

    def test_the_planted_copy_of_the_load_record_is_made_on_the_host_and_none_of_the_record_comes_back(self) -> None:
        source, target = self.record_of_the_load(), self.folder / "planted.json"
        with mock.patch.object(self.host, "in_code", wraps=self.host.in_code) as sent:
            self.assertTrue(self.host.plant_load_record(str(source), str(target)))
        self.assertEqual({**LOAD_RECORD_DOCUMENT, "tables": {"clinical_data": 12, "lab_data": 12, "track_list": 13}}, json.loads(target.read_text()))
        code, out, _ = self.host.in_code(["python", "-c", self.module.PLANT_LOAD_RECORD_SCRIPT, str(source), str(self.folder / "again.json")])
        self.assertEqual((0, "planted"), (code, out))
        self.assertEqual(2, sent.call_count + 1)

    def test_a_planted_copy_that_cannot_be_made_exactly_is_refused_and_leaves_nothing_and_no_text_of_the_record(self) -> None:
        marker = "synthetic_marker_in_a_load_record"
        target = self.folder / "planted.json"
        for name, text in (
            ("a key twice", '{"tables": {"clinical_data": 1}, "tables": {"clinical_data": 2}, "note": ' + json.dumps(marker) + "}"),
            ("no tables", json.dumps({"note": marker})),
            ("a text for the snapshot", json.dumps({"tables": {"clinical_data": marker}})),
            ("a flag for the snapshot", '{"tables": {"clinical_data": true}}'),
            ("a text for another table's snapshot", json.dumps({**LOAD_RECORD_DOCUMENT, "tables": {"clinical_data": 11, "lab_data": "12", "track_list": 13}})),
            ("a table more", json.dumps({**LOAD_RECORD_DOCUMENT, "tables": {**LOAD_RECORD_DOCUMENT["tables"], "other": 1}})),
            ("another format", json.dumps({**LOAD_RECORD_DOCUMENT, "format": "load_record_9"})),
            ("a field more", json.dumps({**LOAD_RECORD_DOCUMENT, "note": marker})),
            ("a hash of another form", json.dumps({**LOAD_RECORD_DOCUMENT, "branch_hash": marker})),
            ("not JSON", marker),
        ):
            with self.subTest(name):
                source = self.record_of_the_load(text)
                code, out, err = self.host.in_code(["python", "-c", self.module.PLANT_LOAD_RECORD_SCRIPT, str(source), str(target)])
                self.assertEqual((1, "", ""), (code, out, err))
                self.assertFalse(target.exists())
                self.assertFalse(self.host.plant_load_record(str(source), str(target)))
        self.assertFalse(self.host.plant_load_record(str(self.folder / "missing.json"), str(target)))

    def test_an_existing_file_at_the_target_is_never_replaced_by_the_planted_copy(self) -> None:
        source, target = self.record_of_the_load(), self.folder / "planted.json"
        target.write_text("someone's")
        self.assertFalse(self.host.plant_load_record(str(source), str(target)))
        self.assertEqual("someone's", target.read_text())

    def test_the_kept_job_output_counts_only_as_its_whole_document_of_the_code_compared_on_the_host_and_never_sent(self) -> None:
        path = self.folder / "job_output.txt"
        codes = self.module.LAB_FAULT_CODES
        whole = "".join(f"{code}\n" for code in codes)
        for text, wanted in (
            (whole, True),
            (codes[0], False),
            (f"{codes[0]}\n", False),
            (whole[:-1], False),
            (whole + "more\n", False),
            (whole.replace("check_failed_row_count", "check_failed_snapshot"), False),
            (whole + f"{codes[0]}\n", False),
            ("job_no_result\n", False),
            ("synthetic_marker_output\n" + whole, False),
        ):
            with self.subTest(text=text):
                path.write_text(text)
                self.assertIs(wanted, self.host.kept_output_is(str(path), codes))
                code, out, _ = self.host.in_code(["python", "-c", self.module.KEPT_OUTPUT_SCRIPT, str(path), *codes])
                self.assertEqual((0, True), (code, out in ("yes", "no")))
                self.assertNotIn("synthetic_marker_output", out)
        self.assertFalse(self.host.kept_output_is(str(self.folder / "missing.txt"), codes))
        path.write_text(whole)
        for reply in ((1, "yes"), (0, "yes\n"), (0, "")):
            with mock.patch.object(self.host, "in_code", lambda *_, reply=reply, **__: (*reply, "")):
                self.assertFalse(self.host.kept_output_is(str(path), codes))


class PodCountTest(unittest.TestCase):
    def setUp(self) -> None:
        if not RUNNER.is_file():
            self.skipTest("the runner is untracked and not on this computer")
        self.module = import_runner("ingestion_host")

    def test_the_pod_line_takes_a_count_only_in_canonical_digits(self) -> None:
        line = "job pods: result=done deleted={} left=none kubectl=none"
        for count, wanted in (("0", True), ("12", True), ("00", False), ("012", False)):
            with self.subTest(count=count):
                self.assertIs(wanted, self.module.JOB_POD_REPORT.fullmatch(line.format(count)) is not None)
        self.assertIsNone(self.module.JOB_POD_REPORT.fullmatch("job pods: result=still_there deleted=1 left=Running:01 kubectl=none"))


class PureTest(unittest.TestCase):
    def test_a_run_is_the_launch_of_this_token_only_with_its_one_tag_and_no_conflicting_tag(self) -> None:
        tag = self.module.LAUNCH_TAG
        own = {"key": tag, "value": TOKEN}
        for tags, wanted in (
            ([own], True),
            ([own, {"key": "dagster/run", "value": "x"}], True),
            ([{"key": tag, "value": "f" * 32}, own], False),
            ([own, {"key": tag, "value": "f" * 32}], False),
            ([own, own], False),
            ([own, {"key": "other", "value": "x"}, {"key": "other", "value": "y"}], False),
            ([own, {"key": tag}], False),
            ([own, "synthetic"], False),
            ([{**own, "extra": 1}], False),
            ([{"key": tag, "value": 7}], False),
            ("synthetic", False),
            ([], False),
        ):
            with self.subTest(tags=tags):
                self.assertIs(wanted, self.module.launched_by({"tags": tags, "jobName": "record_load_job"}, TOKEN, "record_load_job"))
        self.assertIs(False, self.module.launched_by({"tags": [own], "jobName": "other_job"}, TOKEN, "record_load_job"))

    def setUp(self) -> None:
        if not RUNNER.is_file():
            self.skipTest("the runner is untracked and not on this computer")
        self.module = import_runner("ingestion_host")

    def test_a_disk_reading_is_valid_only_as_two_whole_numbers_with_free_space_inside_a_positive_size(self) -> None:
        self.assertEqual((123, 456), self.module.parse_disk("123 456"))
        for text in ("unreadable", "", "1 2 3", "x 5", "500 100", "-1 5", "5 0"):
            with self.subTest(text=text):
                self.assertIsNone(self.module.parse_disk(text))

    def test_a_disk_reading_is_taken_only_from_dfs_exact_header_and_one_row_of_two_numbers(self) -> None:
        for out, wanted in (
            ("    Avail   1B-blocks\n123 456\n", "123 456"),
            ("Avail 1B-blocks\n  123   456\n", "123 456"),
            ("Used Size\n123 456\n", "unreadable"),
            ("Avail 1B-blocks\n123 456", "unreadable"),
            ("Avail 1B-blocks\n123 456\n789 999\n", "unreadable"),
            ("123 456\n", "unreadable"),
            ("Avail 1B-blocks Used\n123 456\n", "unreadable"),
            ("Avail 1B-blocks\n123 456 7\n", "unreadable"),
        ):
            with self.subTest(out=out):
                context = SimpleNamespace(host=SimpleNamespace(run=lambda *_, out=out, **__: (0, out, "")))
                self.assertEqual(wanted, in_gated_step(self.module, self.module.disk_of_host, context))
        failed = SimpleNamespace(host=SimpleNamespace(run=lambda *_, **__: (1, "Avail 1B-blocks\n123 456\n", "")))
        self.assertEqual("unreadable", in_gated_step(self.module, self.module.disk_of_host, failed))

    def test_samples_cover_a_sync_only_in_increasing_well_formed_intervals(self) -> None:
        second = 1_000_000_000
        good = [(0, second), (5 * second, 6 * second), (10 * second, 11 * second)]
        self.assertTrue(self.module.covers(self.window(good), 2 * second, 10 * second, 5))
        for name, rows in (
            ("a sample that ends before it starts", [(0, second), (6 * second, 5 * second), (10 * second, 11 * second)]),
            ("a sample that starts before the last ended", [(0, second), (5 * second, 6 * second), (4 * second, 11 * second)]),
            ("a sample that starts before the last started", [(0, 12 * second), (5 * second, 6 * second), (10 * second, 11 * second)]),
        ):
            with self.subTest(name):
                self.assertFalse(self.module.covers(self.window(rows), 2 * second, 10 * second, 5))

    def test_samples_cover_a_sync_only_as_whole_lines_that_name_no_key_twice(self) -> None:
        second = 1_000_000_000
        good = self.window([(0, second), (5 * second, 6 * second), (10 * second, 11 * second)])
        self.assertTrue(self.module.covers(good, 2 * second, 10 * second, 5))
        hidden = good.replace('"wall_ns_after": 6000000000', '"wall_ns_after": 4000000000, "wall_ns_after": 6000000000', 1)
        self.assertNotEqual(good, hidden)
        for name, text in (("a time named twice", hidden), ("a cut final newline", good[:-1]), ("a blank line", good.replace("\n", "\n\n", 1))):
            with self.subTest(name):
                self.assertFalse(self.module.covers(text, 2 * second, 10 * second, 5))

    def window(self, rows: list[tuple[int, int]], *, end: bool = True, kinds: tuple[str, ...] = ()) -> str:
        lines = [{"kind": "header", "schema": 1}]
        lines += [{"kind": "sample", "seq": n, "missing": [], "summary": {"wall_ns_before": a, "wall_ns_after": b}} for n, (a, b) in enumerate(rows)]
        if end:
            lines.append({"kind": "end", "reason": "stop_flag", "samples": len(rows)})
        return "".join(json.dumps(line) + "\n" for line in lines)

    def test_samples_cover_a_sync_only_from_before_its_start_to_after_its_end_with_no_gap_longer_than_the_allowed(self) -> None:
        second = 1_000_000_000
        rows = [(0, second), (5 * second, 6 * second), (10 * second, 11 * second)]
        self.assertTrue(self.module.covers(self.window(rows), 2 * second, 10 * second, 5))
        self.assertFalse(self.module.covers(self.window(rows), -1, 10 * second, 5), "the first sample starts after the sync began")
        self.assertFalse(self.module.covers(self.window(rows), 2 * second, 12 * second, 5), "the last sample ended before the sync did")
        gappy = [(0, second), (60 * second, 61 * second)]
        self.assertFalse(self.module.covers(self.window(gappy), second, 60 * second, 5), "a gap longer than three intervals")
        self.assertFalse(self.module.covers(self.window(rows, end=False), 2 * second, 10 * second, 5), "a file with no end line was cut off")
        self.assertFalse(self.module.covers("not json\n", 0, 1, 5))
        self.assertFalse(self.module.covers(self.window([]), 0, 1, 5))

    def test_the_check_set_is_exact_only_for_every_table_in_order_with_its_required_checks_once_each_and_all_passed(self) -> None:
        ok, problems = self.module.exact_check_set(good_tables())
        self.assertEqual((True, []), (ok, problems))
        duplicated = good_tables()
        duplicated[0]["checks"].append(dict(duplicated[0]["checks"][0]))
        self.assertFalse(self.module.exact_check_set(duplicated)[0])
        self.assertFalse(self.module.exact_check_set(good_tables()[:2])[0])
        self.assertFalse(self.module.exact_check_set(good_tables(failed=(("lab_data", "columns"),)))[0])
        self.assertFalse(self.module.exact_check_set([])[0])
        renamed = good_tables()
        renamed[2]["checks"][0]["name"] = "snapshots"
        self.assertFalse(self.module.exact_check_set(renamed)[0])


LAB = b"caseid,dt,name,result\r\n7,5,alb,2.9\r\n8,6,cr,1.1\r\n"
LAB_ONE_ROW_MORE = LAB + b"7,5,alb,2.9\r\n"
CLINICAL = b"caseid,age\r\n7,60\r\n8,\r\n"


def host_script(script: str, arguments: list[str], stdin: str = "") -> tuple[int, str]:
    """Run a script that the runner sends to the code location, in this process (so that the project's store can be a stand-in): its exit code and output."""
    out = io.StringIO()
    code = 0
    with mock.patch.object(sys, "argv", ["-c", *arguments]), mock.patch.object(sys, "stdin", io.StringIO(stdin)), contextlib.redirect_stdout(out):
        try:
            exec(compile(script, "<host script>", "exec"), {"__name__": "__main__"})  # noqa: S102 - the runner's own script text
        except SystemExit as stopped:
            code = int(stopped.code or 0)
    return code, out.getvalue()


class Planted:
    """A published manifest of the two tables in a stand-in store, the load record of a load of it, and an empty staging folder that the test made."""

    def __init__(self, test: unittest.TestCase, *, lab: bytes = LAB) -> None:
        source = {"vital_files/0001.vital": b"a recording", "clinical_data.csv": CLINICAL, "lab_data.csv": lab}
        test.enterContext(synthetic_pin(list_text_for(source).encode()))
        folder = tempfile.TemporaryDirectory(prefix="ingestion_host_planted_")
        test.addCleanup(folder.cleanup)
        root = Path(folder.name)
        self.staging = root / "staging"
        self.staging.mkdir(mode=0o700)
        self.results = root / "results"
        self.landed: Landed = landed_set(source)
        self.reference = publish_manifest(self.landed.store, self.landed.selection, self.landed.check())
        self.record = checks.LoadRecord("load_run_one", "c" * 64, self.reference, dict(SNAPSHOTS), "a" * 64)
        self.record_path = root / "run_one.load_record.json"
        document = {
            "format": checks.LOAD_RECORD_FORMAT,
            "branch": self.record.branch,
            "branch_hash": self.record.branch_hash,
            "base_hash": self.record.base_hash,
            "manifest": json.loads(self.reference.to_json()),
            "tables": SNAPSHOTS,
        }
        self.record_path.write_text(json.dumps(document))
        real_secure = checks.secure
        # This computer's user is in no group 10001, so the staged files take the test's own group; their mode is the controller's.
        test.enterContext(mock.patch.object(checks, "secure", lambda path, mode, gid: real_secure(path, mode, os.getgid())))
        test.enterContext(mock.patch("scripts.ingestion.record_run.project_store", lambda environment: self.landed.store))

    def stage(self, module: ModuleType) -> tuple[int, str]:
        return host_script(module.STAGE_PLANTED_LAB_SCRIPT, [str(self.record_path), str(self.staging)])

    def staged_files(self) -> list[str]:
        return sorted(path.name for path in self.staging.iterdir()) if self.staging.is_dir() else []


@unittest.skipUnless(RUNNER.is_file(), "the runner is untracked and not on this computer")
class PlantedStagingTest(unittest.TestCase):
    """The staging script of the planted case, run for real: the controller's own functions build the folder, and only the laboratory copy is changed."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")

    def test_the_folder_is_the_controllers_own_with_one_laboratory_row_duplicated_and_a_plan_that_binds_the_changed_copy(self) -> None:
        planted = Planted(self)
        with (
            mock.patch.object(checks, "stage_verified_files", wraps=checks.stage_verified_files) as staged,
            mock.patch.object(checks, "build_plan", wraps=checks.build_plan) as built,
            mock.patch.object(checks, "write_plan", wraps=checks.write_plan) as written,
        ):
            code, out = planted.stage(self.module)
        self.assertEqual((0, "staged"), (code, out))
        self.assertEqual((1, 1, 1), (staged.call_count, built.call_count, written.call_count), "the folder is built by the controller's own functions")
        self.assertEqual(["clinical_data.csv", "lab_data.csv", "plan.json"], planted.staged_files())
        self.assertEqual(CLINICAL, (planted.staging / "clinical_data.csv").read_bytes())
        self.assertEqual(LAB_ONE_ROW_MORE, (planted.staging / "lab_data.csv").read_bytes())
        self.assertEqual({0o640}, {path.stat().st_mode & 0o777 for path in planted.staging.iterdir()})
        self.assertEqual(0o750, planted.staging.stat().st_mode & 0o777)
        plan = rules.parse_plan((planted.staging / "plan.json").read_text())
        files = [
            checks.Staged("clinical_data", "clinical_data.csv", digest(CLINICAL), len(CLINICAL)),
            checks.Staged("lab_data", "lab_data.csv", digest(LAB_ONE_ROW_MORE), len(LAB_ONE_ROW_MORE)),
        ]
        expected = checks.build_plan(planted.record, files, checks.read_track_pin(), rules.EMPTY_FORM, plan.run_id)
        self.assertEqual(expected, json.loads((planted.staging / "plan.json").read_text()))

    def test_a_substituted_object_version_is_refused_by_the_gate_and_nothing_stays_staged(self) -> None:
        planted = Planted(self)
        planted.landed.store.put_object(planted.landed.keys["lab_data.csv"], LAB)
        code, out = planted.stage(self.module)
        self.assertEqual((1, "refused"), (code, out))
        self.assertEqual([], planted.staged_files())

    def test_a_laboratory_file_without_a_whole_first_row_is_refused_and_nothing_stays_staged(self) -> None:
        for name, lab in (
            ("no row", b"caseid,dt,name,result\r\n"),
            ("blank first row", b"caseid,dt,name,result\r\n\r\n7,5,alb,2.9\r\n"),
            ("an open quoted field", b'caseid,dt,name,result\r\n7,5,"al\r\nb",2.9\r\n'),
        ):
            with self.subTest(name):
                planted = Planted(self, lab=lab)
                self.assertEqual((1, "refused"), planted.stage(self.module))
                self.assertEqual([], planted.staged_files())

    def test_a_last_row_without_a_line_end_is_closed_before_the_copy_is_added(self) -> None:
        planted = Planted(self, lab=b"caseid,dt,name,result\n7,5,alb,2.9")
        self.assertEqual((0, "staged"), planted.stage(self.module))
        self.assertEqual(b"caseid,dt,name,result\n7,5,alb,2.9\n7,5,alb,2.9\n", (planted.staging / "lab_data.csv").read_bytes())


SUCCESS_ROW = results.line("exited_0")


def passing_results(plan: rules.Plan) -> list[rules.TableResult]:
    """The results of a job whose every check passed: the laboratory table of the same schema and rows."""
    return producer_results(plan, lab="same")


def producer_results(plan: rules.Plan, *, lab: str) -> list[rules.TableResult]:
    """The results that ``spark.jobs.table_checks.check_table`` makes, built with the same ``rules`` calls and in its order. ``lab`` is ``rows`` for a lab
    table of the same schema whose rows differ (all six checks run and the three row checks fail) or ``columns`` for another schema (the job stops at the
    failed columns check, so the checks are a prefix)."""
    results = []
    for entry in plan.tables:
        spec = rules.SPEC_BY_NAME[entry.name]
        result = rules.TableResult(entry.name, entry.snapshot_id)
        names = ["a", "b"] if spec.source == "file" else list(spec.pinned_columns)
        same = [(name, "string") for name in names]
        if spec.source == "file":
            result.columns_source = result.columns_table = len(names)
            result.add("staged file", rules.detail("ok"))
            result.add("snapshot", rules.detail("ok"))
            if entry.name == "lab_data" and lab == "columns":
                result.columns_table = 2
                result.add("columns", rules.column_detail(names, [("x", "string"), ("y", "string")]))
                results.append(result)
                continue
            result.add("columns", rules.column_detail(names, same))
            equal = int(not (entry.name == "lab_data" and lab == "rows"))
            for check in ("row count", "key multiset", "row payload"):
                result.add(check, rules.detail("table_compared", equal=equal))
        else:
            result.columns_source = result.columns_table = len(names)
            result.rows_source = result.rows_table = entry.rows
            result.add("snapshot", rules.detail("ok"))
            result.add("columns", rules.column_detail(names, same))
            result.add("row count", rules.detail("row_count", source=entry.rows, table=entry.rows))
            result.add("rows digest", rules.detail("digest_compared", equal=1))
        results.append(result)
    return results


@unittest.skipUnless(RUNNER.is_file(), "the runner is untracked and not on this computer")
class ProducerReceiptTest(unittest.TestCase):
    """The planted case from the staged folder to the kept codes: the runner's staging script, the launcher's reply of the job (rule E9), the runner's judge
    script (the controller's ``reply_of``, refusal record and receipt), the runner's host script that selects the flags."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.planted = Planted(self)
        self.assertEqual((0, "staged"), self.planted.stage(self.module))
        self.plan = rules.parse_plan((self.planted.staging / "plan.json").read_text())
        self.run_folder = self.planted.results / self.planted.reference.sha256
        self.host = self.module.Host.__new__(self.module.Host)
        self.host.port, self.host.compose, self.host.bucket = 3000, ["docker", "compose"], "example-bucket"

        def in_code(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
            result = subprocess.run([sys.executable, "-I", *args[1:]], input=stdin, capture_output=True, text=True, timeout=30, check=False)  # noqa: S603
            return result.returncode, result.stdout, result.stderr

        self.enterContext(mock.patch.object(self.host, "in_code", in_code))

    def judge(self, stdout: str, stderr: str, exit_code: int) -> tuple[int, str]:
        arguments = [str(self.planted.record_path), str(self.planted.staging), str(self.run_folder)]
        # The host script hands the judge the two streams as the bytes that the job wrote, in base64 (rule E9.5).
        streams = {name: base64.b64encode(text.encode()).decode("ascii") for name, text in (("stdout", stdout), ("stderr", stderr))}
        return host_script(self.module.JUDGE_TABLE_CHECK_SCRIPT, arguments, json.dumps({"exit_code": exit_code, **streams}))

    def printed(self, lab: str) -> str:
        return "RESULT " + json.dumps(rules.job_document(self.plan, producer_results(self.plan, lab=lab))) + "\n"

    def kinds(self, *codes: str) -> str:
        return "".join(results.line(code) for code in codes) + results.line("exited_1")

    def test_a_laboratory_table_of_the_same_schema_with_other_rows_is_kept_as_the_codes_of_its_three_failed_checks_and_leaves_no_receipt(self) -> None:
        reply = self.kinds(*self.module.LAB_FAULT_CODES)
        self.assertEqual((1, "result_refused"), self.judge("", reply, 1))
        self.assertEqual(list(self.module.LAB_FAULT_CODES), (self.run_folder / checks.JOB_OUTPUT_FILE).read_text().splitlines())
        self.assertIsNone(self.host.receipt_flags(str(self.run_folder / checks.RESULT_FILE)))

    def test_a_job_that_passed_is_judged_and_leaves_a_receipt_that_says_passed(self) -> None:
        passing = "RESULT " + json.dumps(rules.job_document(self.plan, passing_results(self.plan))) + "\n"
        self.assertEqual((0, "judged"), self.judge(passing, results.line("exited_0"), 0))
        found = self.host.receipt_flags(str(self.run_folder / checks.RESULT_FILE))
        self.assertIsNotNone(found)
        self.assertEqual((True, False), ((found or {})["passed"], (found or {})["merged"]))

    def test_a_reply_that_the_controller_refuses_leaves_no_receipt_and_says_only_that_it_was_refused(self) -> None:
        for name, stdout, stderr, exit_code in (
            ("no row and no result line", "Spark stopped, 4719238 rows\n", "", 1),
            ("an exit code that disagrees", self.printed("rows"), results.line("exited_0"), 1),
            ("a result that is not of the plan", 'RESULT {"rows": 4719238}\n', results.line("exited_0"), 0),
            ("a failed check beside a success row", self.printed("rows"), results.line("check_failed_row_count") + SUCCESS_ROW, 0),
            ("a progress line before the row", self.printed("rows"), "synthetic progress\n" + SUCCESS_ROW, 0),
        ):
            with self.subTest(name):
                self.assertEqual((1, "result_refused"), self.judge(stdout, stderr, exit_code))
                self.assertFalse((self.run_folder / checks.RESULT_FILE).exists())
                self.assertNotIn("4719238", (self.run_folder / checks.JOB_OUTPUT_FILE).read_text())

    def test_an_input_that_cannot_be_read_says_only_that_the_judge_failed(self) -> None:
        arguments = [str(self.planted.record_path), str(self.planted.staging / "missing"), str(self.run_folder)]
        self.assertEqual((1, "judge_failed"), host_script(self.module.JUDGE_TABLE_CHECK_SCRIPT, arguments, '{"exit_code": 1, "stdout": "", "stderr": ""}'))


@unittest.skipUnless(RUNNER.is_file(), "the runner is untracked and not on this computer")
class PlantedJobTest(unittest.TestCase):
    """The launch of the planted job: its arguments against the controller's own, the host script that keeps the job's output on the host (real processes) and
    the removal of the job's container."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")

    def test_the_launch_names_the_bronze_service_and_profile_the_slot_this_runs_owner_the_user_and_a_read_only_staging_volume(self) -> None:
        self.assertEqual(
            [
                "docker",
                "compose",
                "--profile",
                "batch_bronze",
                "run",
                "--no-TTY",
                "--no-deps",
                "--name",
                SLOT_NAME,
                "--label",
                f"{OWNER_LABEL}={run_owner()}",
                "--user",
                "10100:10001",
                "--volume",
                "surgical_risk_table_check_staging:/staging:ro",
                "--entrypoint",
                "python",
                "spark_bronze",
                "-m",
                "spark.launcher",
                "table_checks",
                "--staging",
                "/staging/folder_1",
            ],
            job_words(self.module, "folder_1"),
        )

    def test_apart_from_the_owner_and_the_entry_point_the_launch_is_the_controllers_own_one_off(self) -> None:
        seen: list[list[str]] = []

        def docker(program: str, arguments: list[str], **options: Any) -> CompletedProcess[str]:
            if "run" in arguments and "compose" in arguments:
                seen.append(list(arguments))
            return CompletedProcess(list(arguments), 0, "", "")

        runner = checks.compose_runner(
            Settings(ROOT / "compose", "surgical_risk"),
            volume="surgical_risk_table_check_staging",
            directory="/opt/dagster/staging",
            deadline_seconds=5,
            running=lambda _: [],
        )
        with mock.patch.object(spark_slot, "run_command", docker):
            runner(Path("/opt/dagster/staging/folder_1"))
        controller = seen[0][seen[0].index("--profile") :]
        mine = job_words(self.module, "folder_1")[2:]
        user = mine.index("--user")
        service = user + 4
        self.assertEqual(profile_of_job("table_checks"), mine[1])
        self.assertEqual(controller[: controller.index("--name") + 1], mine[: mine.index("--name") + 1])
        self.assertEqual(controller[controller.index("--user") : controller.index("--user") + 4], mine[user:service])
        self.assertEqual(job_command("table_checks", "--staging", "/staging/folder_1"), controller[controller.index("--user") + 4 :])
        self.assertEqual(["--entrypoint", "python", service_of("table_checks"), "-m", "spark.launcher", "table_checks"], mine[service : service + 6])
        self.assertEqual(["--staging", "/staging/folder_1"], mine[service + 6 :])

    def host_run(self, job: str, judge: str, *, job_seconds: int = 30) -> tuple[int, str]:
        command = [sys.executable, "-I", "-c", self.module.RUN_TABLE_CHECK_JOB_SCRIPT, str(job_seconds), "30"]
        command += [json.dumps([sys.executable, "-I", "-c", job]), json.dumps([sys.executable, "-I", "-c", judge])]
        done = subprocess.run(command, capture_output=True, text=True, timeout=60, check=False)  # noqa: S603
        self.assertEqual("", done.stderr)
        return done.returncode, done.stdout

    def test_the_jobs_output_goes_only_to_the_judge_with_its_exit_code_and_only_a_fixed_word_comes_back(self) -> None:
        job = "import sys; print('RESULT 4719238'); sys.stderr.write('ROW_TEXT'); sys.exit(1)"
        wanted = {"exit_code": 1, "stdout": base64.b64encode(b"RESULT 4719238\n").decode(), "stderr": base64.b64encode(b"ROW_TEXT").decode()}
        reads = f"import json,sys; r=json.load(sys.stdin); ok = r == {wanted!r}; "
        self.assertEqual((0, "judged"), self.host_run(job, reads + "sys.stdout.write('judged' if ok else 'result_refused')"))
        for printed, word in (("result_refused", "result_refused"), ("judged 4719238", "judge_failed"), ("Traceback ROW_TEXT", "judge_failed")):
            with self.subTest(printed=printed):
                status = 1 if printed == "result_refused" else 0
                self.assertEqual((1, word), self.host_run(job, f"import sys; sys.stdout.write({printed!r}); sys.exit({status})"))

    def test_a_job_past_its_deadline_is_a_fixed_word_and_the_judge_never_runs(self) -> None:
        self.assertEqual((1, "job_deadline"), self.host_run("import time; time.sleep(20)", "print('judged')", job_seconds=1))

    def started_child(self) -> tuple[str, Callable[[], int]]:
        """A job that starts a child in its own process group, which keeps none of the job's streams open and waits for the test's release file, and writes
        its own ID (its session) and the child's ID to a file; and the reader of the child's ID. The job's tail waits for the release file too (``hold``).
        Nothing is signalled: the case releases both at its end and waits until the job's session holds no process."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="table_check_job_")))
        written = folder / "child"
        self.leftovers = own_process.Leftovers(folder)
        self.hold = own_process.wait_for_release_python(self.leftovers.release)
        self.addCleanup(self.release_job, written)
        waiting = own_process.wait_for_release_python(self.leftovers.release)
        job = (
            "import os, pathlib, subprocess, sys, time; "
            f"child = subprocess.Popen([sys.executable, '-I', '-c', {waiting!r}], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); "
            f"part = pathlib.Path({str(written) + '.part'!r}); part.write_text(f'{{os.getpid()}} {{child.pid}}'); part.rename({str(written)!r}); "
        )

        def child() -> int:
            return int(written.read_text().split()[1])

        return job, child

    def release_job(self, written: Path) -> None:
        """Release the job and its child and wait until the job's session holds no process: the first number of the file is the job's own ID, its session."""
        if written.exists():
            self.leftovers.expect(int(written.read_text().split()[0]))
        self.assertTrue(self.leftovers.end(), "the job or its child did not end after its release")

    def test_a_job_past_its_deadline_that_left_a_child_is_the_word_process_left_and_the_child_is_not_signalled(self) -> None:
        job, child = self.started_child()
        self.assertEqual((1, "process_left"), self.host_run(job + self.hold, "print('judged')", job_seconds=2))
        self.assertTrue(running(child()), "the engine signals only the job it started, never the job's child")

    def test_a_job_that_ends_and_left_a_child_is_the_word_process_left_and_its_output_is_not_judged(self) -> None:
        job, child = self.started_child()
        self.assertEqual((1, "process_left"), self.host_run(job + "print('x')", "import sys; sys.stdout.write('judged')"))
        self.assertTrue(running(child()), "the engine signals only the job it started, never the job's child")

    def test_a_stop_of_the_job_that_did_not_prove_its_processes_gone_is_a_fixed_failure_word(self) -> None:
        """The stop's signals do not reach the job (they are dropped here): the script says so, in place of the deadline's word."""
        job, child = self.started_child()
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="table_check_script_")))
        script = folder / "host_table_check.py"
        script.write_text(self.module.RUN_TABLE_CHECK_JOB_SCRIPT)
        job_words = json.dumps([sys.executable, "-I", "-c", job + self.hold])
        signals = os.kill
        out = io.StringIO()
        with (
            mock.patch.object(sys, "argv", [str(script), "2", "30", job_words, json.dumps([sys.executable, "-c", "print('judged')"])]),
            mock.patch.object(os, "kill", lambda pid, number: signals(pid, number) if number == 0 else None),
            contextlib.redirect_stdout(out),
            self.assertRaises(SystemExit) as ended,
        ):
            runpy.run_path(str(script), run_name="__main__")
        self.assertEqual((1, "process_left"), (ended.exception.code, out.getvalue()))
        self.assertTrue(running(child()))
        self.assertIn("process_left", self.module.JOB_WORDS)

    def test_a_judge_whose_exit_status_disagrees_with_its_word_is_a_failed_judge(self) -> None:
        for word, status in (("judged", 1), ("judged", 7), ("result_refused", 0), ("result_refused", 2)):
            with self.subTest(word=word, status=status):
                judge = f"import sys; sys.stdout.write({word!r}); sys.exit({status})"
                self.assertEqual((1, "judge_failed"), self.host_run("print('x')", judge))
        self.assertEqual((0, "judged"), self.host_run("print('x')", "import sys; sys.stdout.write('judged')"))
        self.assertEqual((1, "result_refused"), self.host_run("print('x')", "import sys; sys.stdout.write('result_refused'); sys.exit(1)"))

    def test_a_judge_whose_word_is_padded_is_a_failed_judge(self) -> None:
        for word, status in ((" judged", 0), ("judged\n", 0), ("judged ", 0), ("\tjudged", 0), ("result_refused\n", 1), (" result_refused", 1)):
            with self.subTest(word=word):
                judge = f"import sys; sys.stdout.write({word!r}); sys.exit({status})"
                self.assertEqual((1, "judge_failed"), self.host_run("print('x')", judge))

    def test_a_job_that_cannot_take_the_slots_name_is_reported_as_the_slot_being_busy_and_the_judge_never_runs(self) -> None:
        conflict = (
            'Error response from daemon: Conflict. The container name "/surgical-risk-spark-slot" is already in use by container "' + "a" * 64 + '". '
            "You have to remove (or rename) that container to be able to reuse that name.\n"
        )
        job = f"import sys; sys.stderr.write({conflict!r}); sys.exit(1)"
        self.assertEqual((1, "slot_busy"), self.host_run(job, "print('judged')"))
        for name, text in (
            ("a file-open error that quotes the words", "could not open a file: the name is already in use\n"),
            ("another container's name", conflict.replace("surgical-risk-spark-slot", "synthetic-other")),
            ("a short container ID", conflict.replace("a" * 64, "a" * 12)),
            ("an unrelated error that quotes the whole refusal in its line", "unrelated failure: " + conflict),
            ("an unrelated error after the whole refusal", conflict + "unrelated failure\n"),
        ):
            with self.subTest(name):
                job = f"import sys; sys.stderr.write({text!r}); sys.exit(1)"
                self.assertNotEqual("slot_busy", self.host_run(job, "print('judged')")[1])

    def test_the_host_scripts_parse_as_the_hosts_older_python(self) -> None:
        ast.parse(self.module.RUN_TABLE_CHECK_JOB_SCRIPT, feature_version=(3, 12))

    def removal(self, replies: list[tuple[int, str]]) -> tuple[bool, list[list[str]]]:
        host = self.module.Host.__new__(self.module.Host)
        commands: list[list[str]] = []

        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
            commands.append(list(args))
            code, out = replies.pop(0)
            return code, out, ""

        with mock.patch.object(host, "run", run, create=True):
            return host.remove_job_container(), commands

    def test_only_the_container_with_this_runs_owner_is_removed_and_its_end_is_read_back(self) -> None:
        mine = f"{'a' * 64}|exited|{run_owner()}\n"
        removed, commands = self.removal([(0, ""), (0, "")])
        self.assertEqual((True, ["ls"]), (removed, sorted({command[2] for command in commands})))
        removed, commands = self.removal([(0, f"{'b' * 64}|running|another_owner\n")])
        self.assertEqual((True, ["ls"]), (removed, [command[2] for command in commands]))
        removed, commands = self.removal([(0, mine), (0, ""), (0, "")])
        self.assertEqual((True, ["ls", "rm", "ls"]), (removed, [command[2] for command in commands]))
        self.assertEqual("a" * 64, commands[1][-1])

    def test_a_listing_that_fails_or_a_container_that_stays_is_not_removed(self) -> None:
        mine = f"{'a' * 64}|exited|{run_owner()}\n"
        self.assertFalse(self.removal([(1, ""), (1, "")])[0])
        self.assertFalse(self.removal([(0, mine), (1, ""), (0, mine)])[0])
        self.assertFalse(self.removal([(0, mine), (0, ""), (255, "")])[0])


FORBIDDEN_IN_CODE = ("warehouse/", "writeTo", "saveAsTable", "build_session", "INSERT INTO", ".append()")


@unittest.skipUnless(RUNNER.is_file(), "the runner is untracked and not on this computer")
class RunnerSourceTest(unittest.TestCase):
    """The contract is the text: the runner holds no Spark code of its own and names the warehouse prefix only where it lists it."""

    def setUp(self) -> None:
        self.tree = ast.parse(RUNNER.read_text())

    def code_strings(self) -> list[str]:
        """Every string of the runner's code, the host scripts among them, but no docstring."""
        documented = [node for node in ast.walk(self.tree) if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))]
        docstrings = {id(node.body[0].value) for node in documented if node.body and isinstance(node.body[0], ast.Expr)}
        return [n.value for n in ast.walk(self.tree) if isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in docstrings]

    def test_the_runner_holds_no_spark_write_and_the_only_spark_job_it_names_is_the_table_checks_job(self) -> None:
        strings = self.code_strings()
        self.assertEqual([], [(word, text[:80]) for text in strings for word in FORBIDDEN_IN_CODE if word in text])
        self.assertEqual(
            set(), {found for text in strings for found in re.findall(r"spark\.jobs\.\w+", text)}, "no job module is named: the launcher runs the job"
        )
        self.assertIn("spark.launcher", strings)
        self.assertEqual([], [text[:80] for text in strings if "from spark.session" in text or "import pyspark" in text])

    def test_the_warehouse_prefix_is_used_only_by_the_listing_of_the_inventories(self) -> None:
        holders = {
            function.name
            for function in ast.walk(self.tree)
            if isinstance(function, ast.FunctionDef)
            for node in ast.walk(function)
            if isinstance(node, ast.Name) and node.id == "WAREHOUSE_PREFIX"
        }
        self.assertEqual({"inventories"}, holders)
        loads = [node for node in ast.walk(self.tree) if isinstance(node, ast.Name) and node.id == "WAREHOUSE_PREFIX"]
        self.assertEqual(1, len(loads))
        inventories = next(node for node in ast.walk(self.tree) if isinstance(node, ast.FunctionDef) and node.name == "inventories")
        called = {node.attr for node in ast.walk(inventories) if isinstance(node, ast.Attribute)}
        self.assertEqual({"store", "list_versions"}, called)


class Clock:
    """A clock of the test: the time moves only by ``sleep`` and by the lookups that take time."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def always(rows: list[dict[str, Any]]) -> Callable[[float], list[dict[str, Any]] | None]:
    """A lookup of the reconcile that gives the same rows at every time."""
    return lambda _at: rows


@unittest.skipUnless(present("ingestion_host"), ABSENT)
class LateResultTest(unittest.TestCase):
    """A result of the cleanup counts only when its read returned inside the deadline: a final status or an empty listing read after it fails the check."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.clock = Clock()
        for patch in (mock.patch.object(self.module.time, "monotonic", self.clock.monotonic), mock.patch.object(self.module.time, "sleep", self.clock.sleep)):
            patch.start()
            self.addCleanup(patch.stop)

    def end_runs(self, reads: list[tuple[float, str]]) -> tuple[bool, list[float]]:
        """``end_dagster_runs`` for one proven run whose record reads take and give ``reads`` in turn. Returns its verdict and the start of each read."""
        started = self.clock.now
        asked: list[float] = []
        attempt = self.module.LaunchAttempt("record_load_job", "t")

        def record(status: str) -> tuple[str, Any]:
            found = {"__typename": "Run", "runId": "run_a", "status": status, "jobName": "record_load_job"}
            return "200", {"data": {"runOrError": {**found, "tags": [{"key": self.module.LAUNCH_TAG, "value": "t"}]}}}

        # The gate alone holds the host; the test changes the stand-in's replies between the proof and the cleanup.
        host = SimpleNamespace(_run_reply=lambda run, budget=0: record("STARTED"))
        gate = self.module.CommandGate(host=host)
        prove(self.module, gate, attempt, "run_a")

        def run_reply(run: str, budget: float = 0) -> tuple[str, Any]:
            asked.append(self.clock.now - started)
            takes, status = reads.pop(0) if len(reads) > 1 else reads[0]
            self.clock.now += takes
            return record(status)

        accepted = ("200", {"data": {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": "run_a"}}}})
        host._terminate_reply, host._run_reply = (lambda run, budget=0: accepted), run_reply
        context = SimpleNamespace(record=minimal(), evidence=gate, registry=SimpleNamespace(end_creation=lambda *_: None))
        return in_gated_step(self.module, self.module.end_dagster_runs, context), asked

    def test_a_late_read_of_a_launch_proven_run_makes_the_command_not_clean_so_no_termination_is_sent_and_the_cleanup_fails(self) -> None:
        # I25 and clean slate: a reply after its deadline is not accepted, also for a run that its own launch proved. The command then sends nothing more:
        # the cleanup fails, and the command's notice names the run for the operator to end by hand.
        attempt = self.module.LaunchAttempt("record_load_job", "t")
        found = {"__typename": "Run", "runId": "run_a", "jobName": "record_load_job", "tags": [{"key": self.module.LAUNCH_TAG, "value": "t"}]}
        terminated: list[str] = []

        def record(status: str) -> tuple[str, Any]:
            return "200", {"data": {"runOrError": {**found, "status": status}}}

        host = SimpleNamespace(_run_reply=lambda run, budget=0: record("STARTED"))
        gate = self.module.CommandGate(host=host)
        prove(self.module, gate, attempt, "run_a")

        def late_success(run: str, budget: float = 0) -> tuple[str, Any]:
            self.clock.now += 6
            return record("SUCCESS")

        host._run_reply = late_success
        with self.assertRaises(self.module.NotClean):
            in_step(gate, partial(gate.record, attempt, "run_a", Deadline(5)))
        self.assertFalse(gate.may_act("run_a"))

        def terminate_reply(run: str, budget: float = 0) -> tuple[str, Any]:
            terminated.append(run)
            return "200", {"data": {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": run}}}}

        host._terminate_reply, host._run_reply = terminate_reply, (lambda run, budget=0: record("STARTED"))
        context = SimpleNamespace(record=minimal(), evidence=gate, registry=SimpleNamespace(end_creation=lambda *_: None))
        # The capability structure: a gated step of a command that is not clean never runs, so no termination is sent.
        with self.assertRaises(self.module.NotClean):
            in_gated_step(self.module, self.module.end_dagster_runs, context)
        self.assertEqual([], terminated)

    def test_a_final_status_whose_first_read_returns_after_the_deadline_fails_the_check(self) -> None:
        passed, _ = self.end_runs([(self.module.CLEANUP_RUN_SECONDS + 1, "CANCELED")])
        self.assertFalse(passed)

    def test_a_final_status_read_by_a_read_that_starts_after_the_deadline_fails_the_check(self) -> None:
        horizon = self.module.CLEANUP_RUN_SECONDS
        passed, asked = self.end_runs([(horizon - 1, "STARTED"), (0.0, "CANCELED")])
        self.assertFalse(passed)
        self.assertTrue(all(at <= horizon for at in asked), "no read is sent after the deadline")

    def test_control_a_final_status_read_inside_the_deadline_passes(self) -> None:
        passed, _ = self.end_runs([(10.0, "STARTED"), (10.0, "CANCELED")])
        self.assertTrue(passed)

    def gone(self, listing_takes: float) -> bool:
        version = ObjectVersion("planted/k", "v1", 1, "t", True, False)

        class Store:
            def list_versions(store_self, prefix: str) -> list[ObjectVersion]:  # noqa: N805
                self.clock.now += listing_takes
                return []

        entry = SimpleNamespace(name="planted/k")
        registry = SimpleNamespace(entries=lambda kind: [entry], version_of=lambda found: version.version_id)
        planted = SimpleNamespace(prefix="planted/", landing_before=frozenset(), manifests_before=frozenset())
        context = SimpleNamespace(planted=planted, registry=registry, store=Store(), record=minimal())
        return bool(self.module.planted_files_gone(context))

    def test_an_empty_listing_that_returns_after_the_removal_deadline_fails_the_check(self) -> None:
        self.assertFalse(self.gone(self.module.GONE_DEADLINE_SECONDS + 0.001))

    def test_control_an_empty_listing_inside_the_removal_deadline_passes(self) -> None:
        self.assertTrue(self.gone(1.0))

    def gone_after(self, reads: dict[str, list[tuple[float, list[ObjectVersion]]]]) -> bool:
        """``planted_files_gone`` where each listing of a prefix takes and gives the next of ``reads[prefix]`` (the last one again once they run out), and a
        prefix that is not in ``reads`` is listed empty at once."""
        version = ObjectVersion("planted/k", "v1", 1, "t", True, False)

        class Store:
            def list_versions(store_self, prefix: str) -> list[ObjectVersion]:  # noqa: N805
                queue = reads.get(prefix, [(0.0, [])])
                takes, found = queue.pop(0) if len(queue) > 1 else queue[0]
                self.clock.now += takes
                return found

        entry = SimpleNamespace(name="planted/k")
        registry = SimpleNamespace(entries=lambda kind: [entry], version_of=lambda found: version.version_id)
        planted = SimpleNamespace(prefix="planted/", landing_before=frozenset(), manifests_before=frozenset())
        context = SimpleNamespace(planted=planted, registry=registry, store=Store(), record=minimal())
        return bool(self.module.planted_files_gone(context))

    def test_an_object_seen_under_the_prefix_and_an_empty_read_after_the_deadline_fails_the_check(self) -> None:
        other = ObjectVersion("planted/other", "v9", 1, "t", True, False)
        self.assertFalse(self.gone_after({"planted/": [(59.0, [other]), (1.001, [])]}))

    def test_a_landing_read_that_returns_after_the_deadline_fails_the_check(self) -> None:
        self.assertFalse(self.gone_after({"planted/": [(30.0, [])], self.module.LANDING_PREFIX: [(30.001, [])]}))

    def test_control_an_object_seen_and_then_an_empty_read_inside_the_deadline_passes(self) -> None:
        other = ObjectVersion("planted/other", "v9", 1, "t", True, False)
        self.assertTrue(self.gone_after({"planted/": [(10.0, [other]), (1.0, [])]}))

    def test_a_dagster_call_whose_request_is_serialized_past_the_end_is_never_sent(self) -> None:
        # Medium 10: the end is checked at dispatch, after serialization. The reviewer's probe made json.dumps take 31 s of a 30 s read.
        attempt = self.module.LaunchAttempt("record_load_job", "t")
        host = self.module.Host.__new__(self.module.Host)
        host.port = 1
        gate = self.module.CommandGate(host=host)
        gate._attempts["t"] = attempt
        sent: list[str] = []

        def run(args: list[str], **_options: Any) -> tuple[int, str, str]:
            sent.append(args[0])
            return 1, "refused\n[]", ""

        host.run = run
        real = json.dumps

        def slow(document: Any, *arguments: Any, **options: Any) -> str:
            self.clock.now += 31
            return real(document, *arguments, **options)

        with mock.patch.object(self.module.json, "dumps", slow), self.assertRaises(self.module.NotClean):
            in_step(gate, partial(gate.record, attempt, "run_a", Deadline(30)))
        self.assertEqual(([], False), (sent, gate.clean))


@unittest.skipUnless(present("ingestion_host"), ABSENT)
@unittest.skipUnless(present("ingestion_host"), ABSENT)
class InheritedWorkloadsTest(unittest.TestCase):
    """The runner's start and cleanup with its commands in the code location run by the tracked group code, against a stand-in cluster."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")

    def run_start_and_cleanup(self, cluster: Cluster, available: int, **changes: Any) -> tuple[bool, list[list[str]]]:
        kubernetes = changes.get("kubernetes", control(cluster)[0])
        self.sent: list[list[str]] = []
        self.replies: list[tuple[int, str, str]] = []
        self.scales: list[int] = []
        request = cluster.request

        def recorded(method: str, path: str, body: Any = None, **options: Any) -> Any:
            if method == "PATCH":
                self.scales.append(body["spec"]["replicas"])
            return request(method, path, body, **options)

        cluster.request = recorded  # type: ignore[method-assign]
        supporting = sorted(name for name, entry in load_limits().services.items() if entry.group == "supporting" and entry.runtime == "compose")
        states = {name: SimpleNamespace(state="running") for name in supporting}
        swept: list[list[str]] = []
        kept = tempfile.TemporaryDirectory(prefix="ingestion_host_local_")
        self.addCleanup(kept.cleanup)
        local = Path(kept.name)

        def in_code(command: list[str], *, mark: Any = None, **_options: Any) -> tuple[int, str, str]:
            if mark is not None:
                mark()
            out, err = io.StringIO(), io.StringIO()
            patches = (
                mock.patch("scripts.stack.groups_k3s.control_from_environment", return_value=kubernetes),
                mock.patch("scripts.stack.groups.read_states", return_value=states),
                contextlib.redirect_stdout(out),
                contextlib.redirect_stderr(err),
                # A wait keeps its decision in a local folder of the test, never in the repository's runs/local.
                mock.patch.object(operator_output, "LOCAL_FOLDER", local),
            )
            with patches[0], patches[1], patches[2], patches[3], patches[4]:
                if command[:3] == ["python", "-m", "scripts.stack.groups"]:
                    code = group_command([*command[3:], "--compose-directory", str(ROOT / "compose"), "--available-mib", str(available)])
                else:
                    self.assertEqual(["python", "-c"], command[:2])
                    code = 0
                    try:
                        with mock.patch.object(sys, "argv", ["-c", *command[3:]]):
                            exec(compile(command[2], "code_location", "exec"), {"__name__": "code_location"})  # noqa: S102 - the runner's own script
                    except SystemExit as stop:
                        code = stop.code if isinstance(stop.code, int) else 1
            self.sent.append(command)
            self.replies.append((code, out.getvalue(), err.getvalue()))
            return self.replies[-1]

        def host_run(command: list[str], **_options: Any) -> tuple[int, str, str]:
            swept.append(list(command))
            return 0, "job pods: result=done deleted=0 left=none kubectl=none\n", ""

        context = SimpleNamespace(
            host=SimpleNamespace(in_code=in_code, run=host_run),
            record=minimal(),
            stop_ingestion=False,
            kept_workloads=[],
            may_manage_group=True,
        )
        started = in_gated_step(self.module, self.module.start_ingestion_group, context)
        # The two steps of the teardown that concern the group, in its order.
        if context.stop_ingestion:
            in_gated_step(self.module, self.module.stop_ingestion_group, context)
        in_gated_step(self.module, self.module.remove_job_pods, context)
        self.context = context
        return started, swept

    def wanted(self, cluster: Cluster) -> dict[str, int]:
        return {name: found["desired"] for (_, name), found in cluster.objects.items()}

    def test_after_a_start_that_the_admission_check_refused_nothing_is_scaled_and_the_job_pods_are_swept_all_the_same(self) -> None:
        cluster = Cluster()
        before = self.wanted(cluster)
        started, swept = self.run_start_and_cleanup(cluster, available=1024)
        self.assertFalse(started)
        self.assertEqual(before, self.wanted(cluster))
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])
        self.assertEqual(1, len(swept))

    def test_the_cleanup_of_an_admitted_run_stops_what_it_started_and_leaves_the_worker_that_wanted_a_replica_with_none_ready(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-worker")].update(desired=1, ready=0)
        started, swept = self.run_start_and_cleanup(cluster, available=60000)
        self.assertTrue(started)
        self.assertEqual({"airbyte-worker"}, {name for name, desired in self.wanted(cluster).items() if desired})
        self.assertEqual(1, len(swept))

    def test_a_worker_with_a_stale_ready_count_that_the_start_scaled_up_is_stopped_and_the_others_keep_running(self) -> None:
        cluster = Cluster()
        cluster.objects[("deployments", "airbyte-worker")].update(desired=0, ready=1)
        before = self.wanted(cluster)
        started, _ = self.run_start_and_cleanup(cluster, available=60000)
        self.assertTrue(started)
        self.assertIn("is up: nothing to start", self.replies[1][1])
        self.assertEqual(before, self.wanted(cluster))
        self.assertEqual(["airbyte-worker"], [path.split("/")[-2] for (method, path), body in self.patches(cluster) if method == "PATCH" and body == 0])

    def test_a_group_whose_workloads_all_wanted_a_replica_is_left_as_it_was(self) -> None:
        cluster = Cluster()
        before = self.wanted(cluster)
        started, _ = self.run_start_and_cleanup(cluster, available=60000)
        self.assertTrue(started)
        self.assertEqual(before, self.wanted(cluster))
        self.assertEqual([], [path for (_, path), body in self.patches(cluster) if body == 0])

    def test_a_list_of_wanted_workloads_with_a_name_that_the_chart_does_not_scale_or_a_name_twice_starts_nothing(self) -> None:
        """Such a list is of another form than the code location writes, so it is no answer: a misspelled name would not keep the worker that it stands for."""
        for label, names in (("a name that the chart does not scale", ["airbyte_workr"]), ("a name twice", ["airbyte_worker", "airbyte_worker"])):
            with self.subTest(label=label):
                reply = json.dumps({"status": "ok", "workloads": names}) + "\n"
                self.assertEqual(("unreadable_reply", None), self.module.wanted_reply(0, reply))
        good = json.dumps({"status": "ok", "workloads": ["airbyte_worker", "airbyte_server"]}) + "\n"
        self.assertEqual(("ok", ["airbyte_worker", "airbyte_server"]), self.module.wanted_reply(0, good))

    def patches(self, cluster: Cluster) -> list[tuple[tuple[str, str], int]]:
        """Each scale that was sent, with the number of replicas that it asked for."""
        return [(call, self.scales[number]) for number, call in enumerate(call for call in cluster.calls if call[0] == "PATCH")]

    def test_without_a_k3s_control_the_snapshot_fails_by_its_status_and_no_start_is_sent(self) -> None:
        cluster = Cluster()
        before = self.wanted(cluster)
        started, _ = self.run_start_and_cleanup(cluster, available=60000, kubernetes=None)
        self.assertFalse(started)
        self.assertEqual([(1, '{"status": "no_k3s_control"}\n', "")], self.replies)
        self.assertEqual((before, 1), (self.wanted(cluster), len(self.sent)))
        self.assertEqual(("no_k3s_control", None), self.module.wanted_reply(*self.replies[0][:2]))

    def test_a_helper_that_cannot_read_its_token_file_replies_with_a_fixed_status_alone(self) -> None:
        marker = "synthetic-marker-in-a-token-path"
        config = KubernetesConfig("https://k3s_api:6443", "airbyte", "airbyte", Path(f"/nonexistent/{marker}/{marker}"), Path(f"/nonexistent/{marker}"))
        unreadable = KubernetesControl(config, HttpsTransport(config))
        started, _ = self.run_start_and_cleanup(Cluster(), available=60000, kubernetes=unreadable)
        self.assertFalse(started)
        self.assertEqual([(1, '{"status": "failed"}\n', "")], self.replies)
        self.assertNotIn(marker, json.dumps([item.observed for item in self.context.record.observations]))
        out = io.StringIO()
        with (
            mock.patch("scripts.stack.groups_k3s.control_from_environment", return_value=unreadable),
            mock.patch("scripts.stack.groups.read_states", return_value={}),
            mock.patch.object(sys, "argv", ["-c"]),
            contextlib.redirect_stdout(out),
            self.assertRaises(SystemExit) as stop,
        ):
            exec(compile(self.module.STOP_KEEPING_SCRIPT, "code_location", "exec"), {"__name__": "code_location"})  # noqa: S102 - the runner's own script
        self.assertEqual((1, '{"status": "failed"}\n'), (stop.exception.code, out.getvalue()))


@unittest.skipUnless(present("ingestion_host"), ABSENT)
class BoundaryTest(unittest.TestCase):
    """What a read or a launch of the runner may prove: a failed or partial read passes no check and reaches no other container, a reply that holds errors gives
    no data, and a command counts as sent only once its process was admitted to start."""

    def setUp(self) -> None:
        self.module: Any = import_runner("ingestion_host")
        previous = signal.signal(signal.SIGTERM, signal.SIG_IGN)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)

    def preflight_over(self, replies: dict[str, tuple[int, str]], pinned: bool = False) -> tuple[list[list[str]], Any]:
        """The preflight against a host that answers each read as ``replies`` says, by the word that names the read, and healthily else. Gives the commands that
        were sent and the context."""
        sent: list[list[str]] = []
        answers = {"ps": (0, f"{full_id('service')}\n"), "inspect": (0, "healthy\n"), "port": (0, "127.0.0.1:3000\n")}
        answers |= {"cat": (0, f"{INSTANCE}\n"), "PLATFORM_COMMIT": (0, f"{COMMIT}\n"), "RECORD_LOAD_DIR": (0, "unset\n")}
        answers |= replies

        def answer(args: list[str]) -> tuple[int, str, str]:
            sent.append(args)
            name = next((word for word in answers if word in args), "")
            code, out = answers.get(name, (0, ""))
            return code, out, ""

        def raw_copy(arguments: tuple[str, ...], **_options: Any) -> tuple[int, dict[str, Any], str]:
            sent.append(["raw_copy", *arguments])
            return 1, {}, "unreadable_reply"

        def _use_web_port(port: int) -> bool:
            host.port = port
            return True

        host = SimpleNamespace(
            run=lambda args, **_options: answer(args),
            in_code=lambda args, **_options: answer(args),
            _raw_copy_call=raw_copy,
            compose=["docker", "compose"],
            port=0,
            instance="" if pinned else INSTANCE,
            pinned=pinned,
            _use_web_port=_use_web_port,
        )
        self.preflight_host = host
        record = minimal()
        record.revision = COMMIT
        context = SimpleNamespace(
            record=record,
            host=host,
            configuration={"ENVIRONMENT": "dev"},
            may_manage_group=True,
            record_directory=self.module.DEFAULT_RECORD_DIRECTORY,
            commit="",
            target_verified=False,
        )
        with (
            mock.patch.object(self.module, "remove_job_pods", lambda *_: True),
            mock.patch.object(self.module, "start_ingestion_group", lambda *_: True),
            self.assertRaises(self.module.Batch),
        ):
            in_gated_step(self.module, self.module.preflight, context)
        return sent, context

    def test_preflight_finds_the_web_port_and_the_gate_keeps_it_for_its_requests(self) -> None:
        # Round 27 (review of aec183d6, Low 1): the port is set through the gate now, and preflight still finds it.
        _, context = self.preflight_over({})
        self.assertEqual(3000, self.preflight_host.port)
        self.assertEqual(
            ("the three Dagster services are healthy and the web port is found", True),
            (context.record.observations[0].expected, context.record.observations[0].passed),
        )

    def test_the_host_answers_as_its_instance_and_commit_only_with_exactly_one_line_of_each(self) -> None:
        def setup_passed(replies: dict[str, tuple[int, str]]) -> bool:
            _, context = self.preflight_over(replies)
            return bool(next(item.passed for item in context.record.observations if "own instance" in item.expected))

        self.assertTrue(setup_passed({}))
        for name, replies in (
            ("a padded instance", {"cat": (0, f" {INSTANCE}\n")}),
            ("an instance without its newline", {"cat": (0, INSTANCE)}),
            ("an instance and another line", {"cat": (0, f"{INSTANCE}\nsynthetic\n")}),
            ("an instance with a blank line", {"cat": (0, f"{INSTANCE}\n\n")}),
            ("a padded commit", {"PLATFORM_COMMIT": (0, f"{COMMIT} \n")}),
            ("a commit without its newline", {"PLATFORM_COMMIT": (0, COMMIT)}),
            ("a commit and another line", {"PLATFORM_COMMIT": (0, f"{COMMIT}\n{COMMIT}\n")}),
        ):
            with self.subTest(name):
                self.assertFalse(setup_passed(replies))

    def test_an_existing_machine_has_no_instance_and_still_must_run_the_commit_under_test(self) -> None:
        no_instance: dict[str, tuple[int, str]] = {"cat": (1, "")}
        for name, pinned, replies, passed in (
            ("the machine with its pinned key", True, no_instance, True),
            ("the machine with another commit", True, no_instance | {"PLATFORM_COMMIT": (0, "f" * 40 + "\n")}, False),
            ("the EC2 host without its instance", False, no_instance, False),
        ):
            with self.subTest(name):
                _, context = self.preflight_over(replies, pinned=pinned)
                self.assertEqual([passed], [item.passed for item in context.record.observations if "own instance" in item.expected])

    def test_a_service_lookup_that_does_not_give_one_full_id_inspects_no_container(self) -> None:
        one, other = full_id("one"), full_id("other")
        unusable = {
            "a failed lookup": (1, ""),
            "a failed lookup that printed an ID": (1, f"{one}\n"),
            "no container": (0, ""),
            "a short ID": (0, "a1b2c3d4e5f6\n"),
            "two containers": (0, f"{one}\n{other}\n"),
            "an ID with no newline": (0, one),
            "a warning before the ID": (0, f"WARN a warning\n{one}\n"),
        }
        for name, reply in unusable.items():
            with self.subTest(lookup=name):
                sent, context = self.preflight_over({"ps": reply})
                self.assertEqual([], [args for args in sent if "inspect" in args])
                self.assertEqual([False], [item.passed for item in context.record.observations])

    def test_a_health_read_that_failed_or_a_port_in_another_form_fails_the_preflight(self) -> None:
        for name, replies in (
            ("a failed health read that printed healthy", {"inspect": (1, "healthy\n")}),
            ("a port read that failed", {"port": (1, "127.0.0.1:3000\n")}),
            ("two port lines", {"port": (0, "127.0.0.1:3000\n127.0.0.1:3001\n")}),
            ("a word before the port", {"port": (0, "port 127.0.0.1:3000\n")}),
            ("no address", {"port": (0, ".:3000\n")}),
            ("a dot for the address", {"port": (0, "...:3000\n")}),
            ("every address", {"port": (0, "0.0.0.0:3000\n")}),
            ("another address of this host", {"port": (0, "10.0.0.1:3000\n")}),
            ("the address of another form", {"port": (0, "[::1]:3000\n")}),
            ("port 0", {"port": (0, "127.0.0.1:0\n")}),
            ("a port with a leading zero", {"port": (0, "127.0.0.1:03000\n")}),
            ("a port above the range", {"port": (0, "127.0.0.1:65536\n")}),
            ("a port of six digits", {"port": (0, "127.0.0.1:999999\n")}),
            ("no port", {"port": (0, "127.0.0.1:\n")}),
            ("no newline", {"port": (0, "127.0.0.1:3000")}),
        ):
            with self.subTest(read=name):
                _, context = self.preflight_over(replies)
                self.assertEqual([False], [item.passed for item in context.record.observations])

    def test_the_port_of_the_deployed_web_server_is_taken_on_the_local_address_inside_the_range_alone(self) -> None:
        for out, wanted in (
            ("127.0.0.1:3000\n", 3000),
            ("127.0.0.1:1\n", 1),
            ("127.0.0.1:65535\n", 65535),
            ("127.0.0.1:65536\n", 0),
            ("127.0.0.1:0\n", 0),
            (".:3000\n", 0),
        ):
            with self.subTest(out=out):
                self.assertEqual(wanted, self.module.web_port(0, out))
        self.assertEqual(0, self.module.web_port(1, "127.0.0.1:3000\n"))

    def test_a_node_name_is_taken_only_as_a_dns_1123_name_of_the_one_node_and_only_from_a_successful_listing(self) -> None:
        long_name = "a" * 253
        good = ("node-1", "a", "a.b", "a-b.c-d.e", "node-1.example.com", "0a", long_name)
        for name in good:
            with self.subTest(good=name):
                self.assertEqual(name, self.module.node_name(0, f"node/{name}\n"))
        bad = ("a..b", ".a", "a.", "-a", "a-", "A", "a_b", "a b", "a/b", "", "a" * 254, "a.-b", "a-.b", "node/node-1")
        for name in bad:
            with self.subTest(bad=name):
                self.assertIsNone(self.module.node_name(0, f"node/{name}\n"))
        for code, out in (
            (1, "node/node-1\n"),
            (255, "node/node-1\n"),
            (0, "node/node-1"),
            (0, "node/node-1\nnode/node-2\n"),
            (0, ""),
            (0, "\n"),
            (0, "node-1\n"),
        ):
            with self.subTest(code=code, out=out):
                self.assertIsNone(self.module.node_name(code, out))

    def test_the_record_directory_is_read_by_a_script_that_says_unset_or_gives_the_path_and_the_script_does_so(self) -> None:
        script = self.module.RECORD_DIRECTORY_SCRIPT
        cases: tuple[tuple[dict[str, str], str], ...] = (
            ({}, "unset\n"),
            ({"RECORD_LOAD_DIR": "/opt/dagster/other"}, "value:/opt/dagster/other\n"),
            ({"RECORD_LOAD_DIR": ""}, "value:\n"),
            ({"RECORD_LOAD_DIR": "unset"}, "value:unset\n"),
        )
        for environment, wanted in cases:
            with self.subTest(environment=environment):
                done = run_command(sys.executable, ["-I", "-c", script, "RECORD_LOAD_DIR"], env=environment, timeout=30)
                self.assertEqual((0, wanted, ""), (done.returncode, done.stdout, done.stderr))
        self.assertEqual(self.module.DEFAULT_RECORD_DIRECTORY, self.module.record_directory_of(0, "unset\n"))
        self.assertEqual("/opt/dagster/other", self.module.record_directory_of(0, "value:/opt/dagster/other\n"))
        for code, out in (
            (1, ""),
            (1, "unset\n"),
            (255, ""),
            (0, ""),
            (0, "\n"),
            (0, "unset"),
            (0, "Unset\n"),
            (0, "value:unset\n"),
            (0, "value:\n"),
            (0, "/opt/dagster/other\n"),
            (1, "value:/opt/dagster/other\n"),
            (0, "value: /opt/dagster/other\n"),
        ):
            with self.subTest(code=code, out=out):
                self.assertIsNone(self.module.record_directory_of(code, out))

    def test_a_record_directory_variable_that_holds_the_word_unset_takes_no_default(self) -> None:
        done = run_command(sys.executable, ["-I", "-c", self.module.RECORD_DIRECTORY_SCRIPT, "RECORD_LOAD_DIR"], env={"RECORD_LOAD_DIR": "unset"}, timeout=30)
        self.assertIsNone(self.module.record_directory_of(done.returncode, done.stdout))

    def test_a_record_directory_that_could_not_be_read_stops_the_run_and_takes_no_default(self) -> None:
        for name, reply in (
            ("a failed read with nothing printed", (1, "")),
            ("a failed read that said unset", (1, "unset\n")),
            ("a nothing printed at exit 0", (0, "")),
            ("a lost connection", (255, "")),
            ("a failed read that printed a path", (1, "/somewhere/else\n")),
            ("a reply that is no absolute path", (0, "records\n")),
            ("two lines", (0, "/one\n/two\n")),
            ("a variable that holds the word unset", (0, "value:unset\n")),
            ("a path in the older form of the reply", (0, "/opt/dagster/other\n")),
        ):
            with self.subTest(read=name):
                sent, context = self.preflight_over({"RECORD_LOAD_DIR": reply})
                self.assertEqual([], [args for args in sent if args[0] == "raw_copy"])
                self.assertEqual([True, True, False], [item.passed for item in context.record.observations])

    def test_control_an_unset_record_directory_is_the_default_and_a_set_one_is_taken(self) -> None:
        for reply, wanted in (((0, "unset\n"), self.module.DEFAULT_RECORD_DIRECTORY), ((0, "value:/opt/dagster/other\n"), "/opt/dagster/other")):
            with self.subTest(reply=reply):
                sent, context = self.preflight_over({"RECORD_LOAD_DIR": reply})
                self.assertEqual(wanted, context.record_directory)
                self.assertEqual([["raw_copy", "status"]], [args for args in sent if args[0] == "raw_copy"])

    def test_a_web_server_reply_that_also_holds_errors_proves_nothing_and_the_command_sends_nothing_more(self) -> None:
        host = self.module.Host.__new__(self.module.Host)
        host.port = 3000
        run = {
            "__typename": "Run",
            "runId": "abc",
            "status": "SUCCESS",
            "jobName": "table_checks_job",
            "tags": [{"key": self.module.LAUNCH_TAG, "value": "t-1"}],
        }
        body = {
            "data": {
                "runOrError": run,
                "launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "abc"}},
                "terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": "abc"}},
                "runsOrError": {"__typename": "Runs", "results": [run]},
            },
            "errors": [{"message": "a part of the query failed"}],
        }
        gate = self.module.CommandGate(host=host)
        attempt = self.module.LaunchAttempt("table_checks_job", "t-1")
        gate._attempts["t-1"] = attempt
        sent: list[str] = []

        def answer(*_args: Any, **_options: Any) -> tuple[int, str, str]:
            sent.append("call")
            return 0, "200\n" + json.dumps(body), ""

        with mock.patch.object(host, "run", answer):
            # The launch's reply names the run beside errors, so it is not accepted: the command is not clean, and nothing reads, ends or credits the run.
            with self.assertRaises(self.module.NotClean):
                in_step(gate, partial(gate.launch, attempt, "table_checks_job", {}, Deadline(60)))
            # Lead rule C1: a wait or a terminate of a run that was not proven sends nothing and is no accepted result, so it raises.
            with self.assertRaises(self.module.NotClean):
                in_step(gate, partial(gate.wait_final, "abc", Deadline(60)))
            with self.assertRaises(self.module.NotClean):
                in_step(gate, partial(gate.terminate, "abc", Deadline(60)))
            with self.assertRaises(self.module.NotClean):
                in_step(gate, partial(gate.launch, attempt, "table_checks_job", {}, Deadline(60)))
        self.assertEqual((False, {}, ["call"]), (gate.clean, gate.proven, sent))

    def real_host(self, *, ssh: str | None = "exit 0") -> Any:
        """The runner's ``Host`` over a stand-in ``ssh`` program of this computer, the only one on the path, or with none there."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ingestion_ssh_")))
        if ssh is not None:
            program = folder / "ssh"
            program.write_text(f"#!/bin/sh\n{ssh}\n")
            program.chmod(0o700)
        self.enterContext(mock.patch.dict("os.environ", {"PATH": str(folder)}))
        self.enterContext(mock.patch.object(host_target, "ssh_arguments", return_value=[]))
        host = self.module.Host.__new__(self.module.Host)
        host.port, host.compose, host.bucket, host.project = 3000, ["docker", "compose"], "example-bucket", "surgical_risk"
        host.machine = host_target.Machine("100.64.0.9", "run")
        return host

    def start_context(self, host: Any) -> Any:
        return SimpleNamespace(record=minimal(), host=host, kept_workloads=[], stop_ingestion=False, may_manage_group=True)

    def test_a_group_start_that_the_stop_rule_refused_is_not_counted_as_sent(self) -> None:
        context = self.start_context(self.real_host())
        with mock.patch.object(self.module, "wanted_before", lambda _context: []), run_save.stop_rule() as controller:
            controller.arrive(signal.SIGTERM)
            with self.assertRaises(run_save.Stopped):
                in_gated_step(self.module, self.module.start_ingestion_group, context)
        self.assertFalse(context.stop_ingestion)

    def test_a_group_start_whose_program_never_started_is_not_counted_as_sent(self) -> None:
        context = self.start_context(self.real_host(ssh=None))
        with mock.patch.object(self.module, "wanted_before", lambda _context: []), self.assertRaises(OSError):
            in_gated_step(self.module, self.module.start_ingestion_group, context)
        self.assertFalse(context.stop_ingestion)

    def test_control_a_group_start_that_ran_and_lost_its_reply_is_counted_as_sent(self) -> None:
        context = self.start_context(self.real_host(ssh="exit 255"))
        with mock.patch.object(self.module, "wanted_before", lambda _context: []), run_save.stop_rule():
            self.assertFalse(in_gated_step(self.module, self.module.start_ingestion_group, context))
        self.assertTrue(context.stop_ingestion)

    def test_a_run_whose_start_was_refused_sends_nothing_more_and_cancels_no_job_of_an_earlier_run_through_the_real_raw_copy(self) -> None:
        ledger_folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ingestion_ledger_")))
        test_raw_copy.keep(JobLedger(ledger_folder), 7, test_raw_copy.CONNECTION, "9f8e7d6c")
        api = test_raw_copy.StandIn(active=(7,))
        api.statuses[7] = ["running"]
        host = self.real_host()

        def in_code(args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None) -> tuple[int, str, str]:
            if mark is not None:
                mark()
            out, err = io.StringIO(), io.StringIO()
            with (
                mock.patch("sys.stdin", io.StringIO(stdin or "")),
                mock.patch.object(raw_copy, "open_api", lambda: api),
                mock.patch.object(raw_copy, "open_ledger", lambda: JobLedger(ledger_folder)),
                contextlib.redirect_stdout(out),
                contextlib.redirect_stderr(err),
            ):
                code = raw_copy.main(args[3:])
            return code, out.getvalue(), err.getvalue()

        context = SimpleNamespace(token=TOKEN, owned_jobs=[], record=minimal(), evidence=self.module.CommandGate(secret="3" * 64, host=host))
        with mock.patch.object(host, "in_code", in_code), contextlib.redirect_stderr(io.StringIO()):
            # Clean slate: a refused command of the raw copy makes the command not clean, so its cleanup sends nothing: its gated step never runs.
            with self.assertRaises(self.module.NotClean):
                in_step(context.evidence, partial(self.module.Context.start_sync, context))
            with self.assertRaises(self.module.NotClean):
                in_gated_step(self.module, self.module.end_airbyte_jobs, context)
        self.assertEqual(([], False), (context.owned_jobs, context.evidence.clean))
        self.assertNotIn("cancel_job 7", api.log)
        self.assertEqual(0, api.started)

    def test_a_word_of_the_planted_job_counts_only_with_the_exit_status_that_its_script_gives_it(self) -> None:
        host = self.module.Host.__new__(self.module.Host)
        host.compose, host.project = ["docker", "compose"], "surgical_risk"
        cases = (
            ("judged", 0, "judged"),
            ("result_refused", 1, "result_refused"),
            ("judged", 255, "unreadable"),
            ("judged", 1, "unreadable"),
            ("result_refused", 0, "unreadable"),
            ("job_deadline", 255, "unreadable"),
            ("job_deadline", 1, "job_deadline"),
            (" judged", 0, "unreadable"),
            ("judged\n", 0, "unreadable"),
            ("judged ", 0, "unreadable"),
            ("result_refused\n", 1, "unreadable"),
        )
        for word, code, wanted in cases:
            with self.subTest(word=word, code=code):

                def run(
                    args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None, code: int = code, word: str = word
                ) -> tuple[int, str, str]:
                    return (code, word, "") if args[0] == "python3" else (0, "", "")

                with mock.patch.object(host, "run", run):
                    self.assertEqual(wanted, host.run_table_check_job("folder_1", "/record", "/staging", "/results", refused_nothing))

    def test_a_launch_of_a_dagster_job_whose_program_never_started_keeps_no_attempt(self) -> None:
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="launch_registry_"))), TOKEN)
        context = SimpleNamespace(
            token=TOKEN, attempts=iter(range(1, 9)), evidence=self.module.CommandGate(registry, host=self.real_host(ssh=None)), registry=registry
        )
        with self.assertRaises(OSError):
            in_step(context.evidence, partial(self.module.Context.launch, context, "record_load_job", {}))
        self.assertEqual({}, context.evidence.attempts)

    def test_control_a_launch_that_ran_and_lost_its_reply_keeps_its_attempt(self) -> None:
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="launch_registry_"))), TOKEN)
        context = SimpleNamespace(
            token=TOKEN, attempts=iter(range(1, 9)), evidence=self.module.CommandGate(registry, host=self.real_host(ssh="exit 255")), registry=registry
        )
        with self.assertRaises(self.module.NotClean):
            in_step(context.evidence, partial(self.module.Context.launch, context, "record_load_job", {}))
        self.assertEqual(([f"{TOKEN}-1"], False), (list(context.evidence.attempts), context.evidence.clean))
        self.assertEqual(1, sum(1 for entry in run_registry.Registry.load(registry.path).unresolved() if entry.kind == run_registry.DAGSTER_LAUNCH))

    def test_a_start_of_a_sync_that_never_started_or_lost_its_reply_keeps_no_job_and_makes_the_command_not_clean(self) -> None:
        for ssh, raised in ((None, OSError), ("exit 255", self.module.NotClean)):
            with self.subTest(ssh=ssh):
                context = SimpleNamespace(owned_jobs=[], token=TOKEN, evidence=self.module.CommandGate(secret="3" * 64, host=self.real_host(ssh=ssh)))
                with self.assertRaises(raised):
                    in_step(context.evidence, partial(self.module.Context.start_sync, context))
                self.assertEqual(([], False), (context.owned_jobs, context.evidence.clean))

    def test_a_start_of_a_sync_that_the_stop_rule_refused_keeps_no_job(self) -> None:
        context = SimpleNamespace(owned_jobs=[], token=TOKEN, evidence=self.module.CommandGate(secret="3" * 64, host=self.real_host()))
        with run_save.stop_rule() as controller:
            controller.arrive(signal.SIGTERM)
            with self.assertRaises(run_save.Stopped):
                in_step(context.evidence, partial(self.module.Context.start_sync, context))
        self.assertEqual([], context.owned_jobs)

    def test_only_the_planted_jobs_own_command_is_marked_and_not_the_reads_of_the_slot(self) -> None:
        host = self.module.Host.__new__(self.module.Host)
        host.compose, host.project = ["docker", "compose"], "surgical_risk"
        sent: list[tuple[str, bool]] = []

        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None) -> tuple[int, str, str]:
            sent.append((args[0], mark is not None))
            return 0, "judged" if args[0] == "python3" else "", ""

        with mock.patch.object(host, "run", run):
            self.assertEqual("judged", host.run_table_check_job("folder_1", "/record", "/staging", "/results", refused_nothing))
        self.assertEqual([True], [marked for program, marked in sent if program == "python3"])
        self.assertTrue(any(program == "docker" for program, _ in sent))
        self.assertEqual([], [program for program, marked in sent if marked and program != "python3"])

    def test_an_inherited_compose_or_make_selector_never_chooses_the_project(self) -> None:
        selectors = {"COMPOSE_PROJECT_NAME": "another", "COMPOSE_FILE": "/another/compose.yml", "COMPOSE_PROFILES": "all", "MAKEFLAGS": "PROJECT=another"}
        with (
            mock.patch.dict("os.environ", selectors),
            mock.patch.object(host_target, "load_configuration", return_value={"ENVIRONMENT": "dev"}),
            mock.patch.object(host_target, "load_run", return_value=SimpleNamespace(run_id="run")),
            mock.patch.object(self.module, "load_run", return_value=SimpleNamespace(run_id="run")),
            mock.patch.object(host_target, "host_peer", return_value=SimpleNamespace(address="100.64.0.9")),
            mock.patch.object(self.module, "state_json", return_value={}),
            mock.patch.object(self.module, "instance_id", return_value=INSTANCE),
        ):
            host = self.module.Host({"ENVIRONMENT": "dev", "S3_BUCKET": "example-bucket"}, host_target.HostTarget(live=True))
        self.assertEqual("surgical_risk", host.project)
        self.assertEqual("surgical_risk", host.compose[host.compose.index("--project-name") + 1])
        self.assertEqual("/opt/platform/compose/compose.yml", host.compose[host.compose.index("--file") + 1])
        self.assertNotIn("another", " ".join(host.compose))


@unittest.skipUnless(present("ingestion_host"), ABSENT)
class EvidenceGateTest(unittest.TestCase):
    """Every reply of the web server passes through one gate, so no call site can judge its own reply (clean slate): a reply that names a run beside
    errors, names a run of no readable form, was lost, answers another run or carries another launch's tag is not accepted, and from then on the command
    sends nothing more: no launch, wait or termination; its runs are never credited, and the cleanup's flags say so from the gate. Each case speaks GraphQL
    to the runner's own host calls over a stand-in transport."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.clock = Clock()
        for patch in (mock.patch.object(self.module.time, "monotonic", self.clock.monotonic), mock.patch.object(self.module.time, "sleep", self.clock.sleep)):
            patch.start()
            self.addCleanup(patch.stop)
        self.status: dict[str, str] = {}
        self.sent: list[tuple[str, str]] = []

    def run_document(self, run: str, token: str, *, status: str | None = None, job: str = "record_load_job", tags: tuple[tuple[str, str], ...] = ()) -> Any:
        labels = [{"key": self.module.LAUNCH_TAG, "value": token}, *({"key": key, "value": value} for key, value in tags)]
        found = {"__typename": "Run", "runId": run, "status": status or self.status.get(run, "STARTED"), "jobName": job, "tags": labels}
        return {"data": {"runOrError": found}}

    def launched(self, run: str, **extra: Any) -> Any:
        return {"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": run}}}, **extra}

    def context(self, script: dict[str, Callable[[str], Any]]) -> Any:
        """A runner context over the runner's own host calls, whose transport answers each GraphQL call with ``script[kind](subject)``: the kind is launch,
        run or terminate and the subject the launch's token or the asked run ID. Each call takes one second. A termination that ``script`` leaves
        out is accepted and ends the run."""
        host = self.module.Host.__new__(self.module.Host)
        host.port, host.compose = 3000, ["docker", "compose"]
        kinds = {self.module.LAUNCH: "launch", self.module.RUN_QUERY: "run", self.module.TERMINATE: "terminate"}

        def terminate(run: str) -> Any:
            self.status[run] = "CANCELED"
            return {"data": {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": run}}}}

        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None) -> tuple[int, str, str]:
            if mark is not None:
                mark()
            body = json.loads(stdin or "{}")
            kind, variables = kinds[body["query"]], body["variables"]
            subject = variables["params"]["executionMetadata"]["tags"][0]["value"] if kind == "launch" else variables["id"]
            self.sent.append((kind, subject))
            self.clock.now += 1.0
            reply = {"terminate": terminate, **script}[kind](subject)
            return 0, "200\n" + json.dumps(reply), ""

        host.run = run
        state = SimpleNamespace(
            record=minimal(), registry=run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_registry_"))), TOKEN), token=TOKEN
        )
        context = self.module.Context.__new__(self.module.Context)
        context.init_state(state, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_scratch_"))), host)
        return context

    def cleanup(self, context: Any) -> tuple[bool, list[str], str]:
        """The Dagster step of the teardown: the run check, the terminations sent and what it wrote to standard error."""
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            ended = dagster_step(self, self.module, context)
        return ended, [subject for kind, subject in self.sent if kind == "terminate"], stderr.getvalue()

    def unresolved_launches(self, context: Any) -> int:
        return sum(1 for entry in run_registry.Registry.load(context.registry.path).unresolved() if entry.kind == run_registry.DAGSTER_LAUNCH)

    def flags(self, context: Any, step: str) -> dict[str, bool]:
        return dict(next(item for item in context.record.observations if item.step == step).values["flags"])

    def not_clean_after(self, context: Any, sent: int) -> None:
        """The command is not clean, and neither a later launch nor the cleanup sends anything after the first ``sent`` calls."""
        self.assertFalse(context.evidence.clean)
        with self.assertRaises(self.module.NotClean):
            in_step(context.evidence, partial(context.launch, "record_load_job", {}))
        ended, terminated, notice = self.cleanup(context)
        self.assertEqual((False, [], ""), (ended, terminated, notice))
        self.assertEqual(sent, len(self.sent), self.sent)
        self.assertEqual([], [item for item in context.record.observations if item.step == "dagster runs"], "no Dagster step ran")
        self.assertEqual(1, self.unresolved_launches(context))

    def test_a_launch_reply_with_errors_beside_its_run_id_is_not_accepted_and_the_command_sends_nothing_more(self) -> None:
        first = f"{TOKEN}-1"
        context = self.context(
            {"launch": lambda token: self.launched("r1", errors=[{"message": "a part failed"}]), "run": lambda run: self.run_document(run, first)}
        )
        with self.assertRaises(self.module.NotClean):
            in_step(context.evidence, partial(context.launch, "record_load_job", {}))
        self.not_clean_after(context, 1)

    def test_a_launch_reply_that_names_a_run_of_no_readable_form_is_not_accepted_and_the_command_sends_nothing_more(self) -> None:
        # A reply whose run IDs could not all be read (UNNAMED_RUN: a cut ID, an ID of another form) is never accepted.
        first = f"{TOKEN}-1"
        self.assertFalse(self.module.CommandGate()._observe(self.module.RefusedReply(frozenset({self.module.UNNAMED_RUN})), first))
        launched = {"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": 7}}}}
        context = self.context({"launch": lambda token: launched, "run": lambda run: self.run_document(run, first)})
        with self.assertRaises(self.module.NotClean):
            in_step(context.evidence, partial(context.launch, "record_load_job", {}))
        self.not_clean_after(context, 1)

    def test_a_launch_whose_reply_was_lost_is_never_looked_up_and_the_command_sends_nothing_more(self) -> None:
        first = f"{TOKEN}-1"
        context = self.context({"launch": lambda token: {}, "run": lambda run: self.run_document(run, first)})
        with self.assertRaises(self.module.NotClean):
            in_step(context.evidence, partial(context.launch, "record_load_job", {}))
        self.not_clean_after(context, 1)

    def test_a_read_of_one_run_that_answers_another_is_not_accepted_and_the_command_sends_nothing_more(self) -> None:
        first, second = f"{TOKEN}-1", f"{TOKEN}-2"
        context = self.context(
            {
                "launch": lambda token: self.launched("r1" if token == first else "r2"),
                "run": lambda run: self.run_document("r2", first if run == "r1" else second),
            }
        )
        with self.assertRaises(self.module.NotClean):
            in_step(context.evidence, partial(context.launch, "record_load_job", {}))
        self.not_clean_after(context, 2)

    def test_a_final_status_whose_record_carries_a_conflicting_launch_tag_is_no_end_and_keeps_its_launch_open(self) -> None:
        first = f"{TOKEN}-1"
        reads: list[Any] = [self.run_document("r1", first)]
        context = self.context(
            {
                "launch": lambda token: self.launched("r1"),
                "run": lambda run: reads.pop(0) if reads else self.run_document(run, first, status="SUCCESS", tags=((self.module.LAUNCH_TAG, "other"),)),
            }
        )
        self.assertEqual("r1", in_step(context.evidence, partial(context.launch, "record_load_job", {})))
        with self.assertRaises(self.module.NotClean):
            in_step(context.evidence, partial(context.finish, "r1", 30))
        self.assertNotIn("r1", context.evidence.final)
        self.not_clean_after(context, 3)

    def test_a_later_reply_that_is_not_whole_fails_the_run_check_after_a_run_ended_and_its_flag_says_so(self) -> None:
        first = f"{TOKEN}-1"
        context = self.context({"launch": lambda token: self.launched("r1"), "run": lambda run: self.run_document(run, first, status="SUCCESS")})
        self.assertEqual("r1", in_step(context.evidence, partial(context.launch, "record_load_job", {})))
        self.assertEqual("SUCCESS", in_step(context.evidence, partial(context.finish, "r1", 30)).get("status"))
        # The second launch's reply names a run that the command already proved, so it is not accepted.
        with self.assertRaises(self.module.NotClean):
            in_step(context.evidence, partial(context.launch, "record_load_job", {}))
        ended, terminated, _ = self.cleanup(context)
        self.assertEqual((False, []), (ended, terminated))
        self.assertEqual(4, len(self.sent), "the launch, two reads of its run and the second launch, and nothing after it")
        self.assertEqual([], [item for item in context.record.observations if item.step == "dagster runs"], "no Dagster step ran")
        self.assertEqual(frozenset({"r1"}), context.evidence.final)
        self.assertEqual(1, self.unresolved_launches(context))

    def test_control_a_clean_launch_that_ends_passes_the_check_and_closes_its_launch(self) -> None:
        first = f"{TOKEN}-1"
        context = self.context({"launch": lambda token: self.launched("r1"), "run": lambda run: self.run_document(run, first, status="SUCCESS")})
        self.assertEqual("r1", in_step(context.evidence, partial(context.launch, "record_load_job", {})))
        self.assertEqual("SUCCESS", in_step(context.evidence, partial(context.finish, "r1", 30)).get("status"))
        ended, terminated, _ = self.cleanup(context)
        self.assertEqual((True, []), (ended, terminated))
        self.assertEqual(0, self.unresolved_launches(context))

    def test_control_a_clean_launch_that_still_runs_is_terminated_and_read_back_and_passes(self) -> None:
        first = f"{TOKEN}-1"
        context = self.context({"launch": lambda token: self.launched("r1"), "run": lambda run: self.run_document(run, first)})
        self.assertEqual("r1", in_step(context.evidence, partial(context.launch, "record_load_job", {})))
        ended, terminated, _ = self.cleanup(context)
        self.assertEqual((["r1"], True), (terminated, ended))
        self.assertEqual(0, self.unresolved_launches(context))


class DagsterReaderTest(unittest.TestCase):
    """One reader for every reply of the web server (I20): a reply that names a key twice, comes with a command that failed or is cut short is not
    accepted, and the command sends nothing more (clean slate); a termination reply that names another run credits nothing; and no launch entry of the
    registry closes before its runs are credited final. Each case speaks to the runner's own host calls, whose transport answers with raw text and an exit
    code."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.clock = Clock()
        for patch in (mock.patch.object(self.module.time, "monotonic", self.clock.monotonic), mock.patch.object(self.module.time, "sleep", self.clock.sleep)):
            patch.start()
            self.addCleanup(patch.stop)
        self.sent: list[tuple[str, str]] = []
        self.launches = 0

    def recorded(self, run: str, token: str, status: str = "STARTED") -> dict[str, Any]:
        found = {"__typename": "Run", "runId": run, "status": status, "jobName": "record_load_job", "tags": [{"key": self.module.LAUNCH_TAG, "value": token}]}
        return {"data": {"runOrError": found}}

    @staticmethod
    def launched(run: str, **extra: Any) -> dict[str, Any]:
        return {"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": run}}}, **extra}

    @staticmethod
    def terminated(run: str) -> dict[str, Any]:
        return {"data": {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": run}}}}

    def context(self, answer: Callable[[str, str], Any]) -> Any:
        """A runner context whose transport answers each call with ``answer(kind, subject)``: a document (sent as status 200 with exit 0), or an exit code and
        the raw text of standard output. Each call takes one second."""
        host = self.module.Host.__new__(self.module.Host)
        host.port, host.compose = 3000, ["docker", "compose"]
        kinds = {self.module.LAUNCH: "launch", self.module.RUN_QUERY: "run", self.module.TERMINATE: "terminate"}

        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0, mark: Any = None) -> tuple[int, str, str]:
            if mark is not None:
                mark()
            body = json.loads(stdin or "{}")
            kind, variables = kinds[body["query"]], body["variables"]
            if kind == "launch":
                self.launches += 1
                subject = variables["params"]["executionMetadata"]["tags"][0]["value"]
            else:
                subject = variables["id"]
            self.sent.append((kind, subject))
            self.clock.now += 1.0
            reply = answer(kind, subject)
            return reply if isinstance(reply, tuple) else (0, "200\n" + json.dumps(reply), "")

        host.run = run
        state = SimpleNamespace(
            record=minimal(),
            registry=run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reader_registry_"))), TOKEN),
            token=TOKEN,
        )
        context = self.module.Context.__new__(self.module.Context)
        context.init_state(state, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reader_scratch_"))), host)
        return context

    def cleanup(self, context: Any) -> tuple[bool, list[str], int]:
        """The run check, the terminations sent and the launch entries that the registry on disk still holds open."""
        with contextlib.redirect_stderr(io.StringIO()):
            ended = dagster_step(self, self.module, context)
        opened = sum(1 for entry in run_registry.Registry.load(context.registry.path).unresolved() if entry.kind == run_registry.DAGSTER_LAUNCH)
        return ended, [subject for kind, subject in self.sent if kind == "terminate"], opened

    def test_a_launch_reply_that_names_a_key_twice_or_comes_with_a_failed_command_is_not_accepted_and_nothing_more_is_sent(self) -> None:
        for name, reply in (
            ("a key named twice", (0, '200\n{"data":{"launchRun":{"__typename":"LaunchRunSuccess","run":{"runId":"r1","runId":"r2"}}}}', "")),
            ("a failed command", (1, "200\n" + json.dumps(self.launched("r1")), "")),
            ("a body cut short", (1, "short\n" + json.dumps(self.launched("r1"))[:-3], "")),
        ):
            with self.subTest(name):
                self.sent = []

                def answer(kind: str, subject: str, reply: tuple[int, str, str] = reply) -> Any:
                    return reply if kind == "launch" else self.recorded(subject, f"{TOKEN}-1")

                context = self.context(answer)
                with self.assertRaises(self.module.NotClean):
                    in_step(context.evidence, partial(context.launch, "record_load_job", {}))
                self.assertEqual((False, [], 1), self.cleanup(context))
                self.assertEqual([("launch", f"{TOKEN}-1")], self.sent)

    def test_a_termination_reply_that_names_another_run_credits_no_final_status_of_the_asked_run_and_nothing_more_is_sent(self) -> None:
        ended_runs: set[str] = set()

        def answer(kind: str, subject: str) -> Any:
            if kind == "launch":
                return self.launched("r1")
            if kind == "terminate":
                ended_runs.add(subject)
                return self.terminated("r2")
            return self.recorded(subject, f"{TOKEN}-1", "CANCELED" if subject in ended_runs else "STARTED")

        context = self.context(answer)
        self.assertEqual("r1", in_step(context.evidence, partial(context.launch, "record_load_job", {})))
        self.assertEqual((False, ["r1"], 1), self.cleanup(context))
        self.assertNotIn("r1", context.evidence.final)
        self.assertEqual("terminate", self.sent[-1][0], "no read is sent after the termination reply that was not accepted")

    def test_a_run_credited_final_closes_its_entry_and_a_later_reply_that_is_not_accepted_keeps_the_other_launch_open(self) -> None:
        def answer(kind: str, subject: str) -> Any:
            if kind == "launch":
                return self.launched("r1" if subject == f"{TOKEN}-1" else "r2")
            if kind == "terminate":
                return self.terminated("r1")
            return self.recorded(subject, f"{TOKEN}-1" if subject == "r1" else f"{TOKEN}-2", "SUCCESS" if subject == "r1" else "STARTED")

        context = self.context(answer)
        self.assertEqual("r1", in_step(context.evidence, partial(context.launch, "record_load_job", {})))
        self.assertEqual("SUCCESS", in_step(context.evidence, partial(context.finish, "r1")).get("status"))
        self.assertEqual("r2", in_step(context.evidence, partial(context.launch, "record_load_job", {})))
        ended, terminated, opened = self.cleanup(context)
        self.assertEqual((False, ["r2"], 1), (ended, terminated, opened))

    def test_control_a_clean_launch_ended_by_the_cleanup_closes_its_entry_and_passes(self) -> None:
        ended_runs: set[str] = set()

        def answer(kind: str, subject: str) -> Any:
            if kind == "launch":
                return self.launched("r1")
            if kind == "terminate":
                ended_runs.add(subject)
                return self.terminated(subject)
            return self.recorded(subject, f"{TOKEN}-1", "CANCELED" if subject in ended_runs else "STARTED")

        context = self.context(answer)
        self.assertEqual("r1", in_step(context.evidence, partial(context.launch, "record_load_job", {})))
        self.assertEqual((True, ["r1"], 0), self.cleanup(context))


if __name__ == "__main__":
    unittest.main()
