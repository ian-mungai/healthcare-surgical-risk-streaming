"""The live host's cases of the group runner and of the Dagster runner expect what the deployed stack and the tracked code do.

Both runners stay untracked, so each test skips when its runner is not on this machine. No SSH, Docker, Kubernetes or Dagster runs here.

Failure modes covered here:

- A case before, or an operator, leaves the ingestion group up and a job leaves a group that was up before it running, so a case that expects the job to start
  and stop the group launches it on a group that is already up and fails on correct behaviour.
- The first of the two ``group-up`` commands finds the group up, so the case passes without a start.
- A stop that fails on the pod of a sync passes the case while the run's tags say nothing is left running.
- A job, schedule or sensor joins the code location and the Dagster runner's list stays as it was.
- The access case still expects the deletion of a pod to be refused, so it fails on the correct role, or passes while the account may delete a collection of
  pods or a pod of another namespace.
- The case of the ended job pods passes while a finished or failed job pod stays after ``group-down``, while a pod without the job label went too, or while
  its probe pods never ended, so there was nothing to delete.
- Listed after the first review: a probe pod that its teardown could not delete, or that is still there after it, passes; or a case that stops part way leaves
  its probe pods.
- Listed on Nov 27 2026, before the code, after the third review: a stop of the ingestion group that fails at the start is recorded and the run goes on to
  start a Dagster job, a probe pod or a case; the run starts its cases before it has stopped the group; or a case goes on after its own stop failed.
- Listed with it: the policy case passes while the account can delete a running pod that carries the job label, or an ended pod without it.
- The case of the admission policy passes while the account's deletion of a running pod without the job label goes through, or is refused by its Role and not
  by the policy; while the account cannot delete an ended job pod; while the policy is not in the cluster; or while a probe pod stays.
- Listed on Dec 2 2026 for round 6, before the code (G8 and G9): a rotated file removed while the read ran or after it, a current file replaced during it,
  the token in a record's attributes, a record time that is no time of the calendar, a token read beside a diagnostic that the read was cut, an empty or
  partial list of the services ended by its marker and a service healthy only through a one-off container all pass; a failed read of the log driver is
  recorded with exit code 0.
- Listed on Dec 1 2026, before the code, after the pod lane's review: a failed listing of a service's container falls back to another container that is
  named like a word of the command, and its health passes; a failed read of the StatefulSets passes the check that Airbyte is deployed when the Deployments
  hold its server; a listing that holds only some of the workloads shows every one at zero.
- Listed on Dec 1 2026 for round 5, before the code: a read of the pod endpoint takes an empty DeploymentList as no pods; a list that kubectl rewrote hides
  a shard marker; and a diagnostic on standard error beside an empty list is dropped.
- Listed on Dec 1 2026 for round 4, before the code (one class: a read certifies nothing unless its reply is proven whole at its source): the container
  inventory misses a deployed service, hides a diagnostic or lacks its last line break; a log cut after a whole line, a bare blank line and a one-off
  container's log pass the log scan; an environment reply passes with a partial configuration and no end marker of its own; a StatefulSet without the counters
  that the API always writes, a list header that is null or a shard, pod names twice and a stop from a partial state pass.
- Listed on Dec 1 2026 for round 3, item 1, before the code: the token scan passes on an environment reply cut before the token (mid-line, or at a line end
  with the configured variables missing), on a log reply whose last line is cut, and when Compose says on standard error that a service's logs were
  unreadable while the other services return clean lines.
- Listed with it: an empty final pod list with a continue field that is a list, a remainingItemCount of false and two pods of
  one name with different UIDs are taken as a whole listing.
- Listed with it: the stop is certified with status.terminatingReplicas at 1, with no status object on a controller, and with
  a replica field that the controller's kind does not have.
- Listed with it: the scan of the code location's environment or of the stack's logs passes when its read exited 0 with
  no output or with a warning alone, so it searched nothing.
- Listed with it: every spec.replicas is zero after the stop while a Deployment's status still shows a running replica, or a
  pod of a workload or a sync is live, and the run saves pass and clean.
- Listed with it: the Deployments' names are taken as StatefulSets of another namespace, and a list that carries a
  continuation token is taken as whole, for the replica read and the pod read.
- Listed with it: after the first write of a case's removal to the journal fails, the second sync pod and the Dagster job
  start, and the final teardown skips its removals and its last stop.
- Listed with it: a synthetic SSH warning that the token read appends to the token hides the credential from the scan of the environment and of the logs.
- Listed with it: the last stop of the ingestion group, which no case checks, fails or leaves a replica,
  and the run saves pass and clean.
- Listed with it: the policy probe's deletion, sent by name, deletes a pod that took a probe's name, and
  the case passes; or the access probe deletes or changes an object that the run did not make, when a permission that must be refused is granted.
- Listed after the next review, before the code: the access case or the policy case reads only the last line of its probe's reply, so a diagnostic line before
  it passes; a reply that names a key twice, holds another name or key, or a value of another type is believed; the API's own text about a denied request, or
  anything else that a probe or its command wrote, is saved in the record or the log; the policy flag is set for a message that does not name both the
  admission policy's kind and this policy; or the web server's answer to a job case is read by the second value of a key that it names twice.

The probe cases drive the runner's own view of the host (``HostGroups`` over its ``Stack``) with only the SSH target replaced. The probe scripts that the runner
sends run here as they were sent, with the Kubernetes API replaced.
"""

from __future__ import annotations

import ast
import contextlib
import hashlib
import io
import json
import re
import shlex
import sys
import tempfile
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import yaml

from scripts import results
from scripts.ingestion.notice import Refusal
from scripts.project_config import ROOT
from scripts.stack import host_starter, start_requests
from scripts.stack.admission import decide, describe
from scripts.stack.groups import LAKE_PROFILE, STARTER_MARGIN_SECONDS, Settings
from scripts.stack.groups import main as group_command
from scripts.stack.groups_k3s import SCALED
from scripts.stack.limits import load_limits
from tests.e2e import run_record
from tests.fast import host_target, inherited_workloads, run_minimal, run_registry, run_save
from tests.fast.dagster_state_support import launches_bytes
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.inherited_support import rows_reply
from tests.fast.run_folders_stand_in import Entries, RunFolders, states
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.fast.test_groups_k3s import Cluster, control

CODE_FOLDER = ROOT / "orchestration" / "surgical_risk"
WORKLOADS = ("airbyte-server", "airbyte-worker", "airbyte-minio")
KEY = "surgical_risk/group/ingestion"
# The stop step's fixed failure text when a workload of the group still ran at the deadline, and the memory that the stand-in host has available.
STOP_FAILED_LINE = results.TABLE[Refusal.K3S_STILL_RUNNING.value].advice
# The start's fixed failure text when a workload of the group was not ready at the deadline.
NOT_READY_LINE = "refused: k3s not ready"
# What the step of a job logs once it saw its group ready.
GROUP_HEALTHY_LINE = "the group's services are running and healthy while the step runs"
# The start that Dagster gives for each run of the stand-in host, and the name of the run's folder.
RUN_START, RUN_FOLDER_NAME = 5.75, "19700101T000005Z_group_probe_job_run"
UP_AVAILABLE_MIB = 16000
RUN_HEX = "0a1b2c3d"
# The fixed suffix of each launch-unique name in these tests (``run_registry.launch_name``, design M4).
SUFFIX = "feedcbfb"


def setUpModule() -> None:
    """Each launch-unique name of these runs ends in the fixed suffix, so a case can name the probe pod that the run made (``probe_name``)."""
    patcher = mock.patch.object(run_registry, "launch_name", lambda run, stem: f"{stem}-{run if isinstance(run, str) else run.run}-{SUFFIX}")
    patcher.start()
    unittest.addModuleCleanup(patcher.stop)


def probe_name(base: str) -> str:
    """The launch-unique name of the probe pod ``base`` of a run of these tests."""
    return f"{base}-{RUN_HEX}-{SUFFIX}"


def group_record() -> run_minimal.MinimalRecord:
    runner = import_runner("stack_groups")
    sources = (Path(str(runner.__file__)), Path(str(import_runner("ingestion_host").__file__)), Path(__file__))
    return run_minimal.MinimalRecord(feature="fast test", slug="stack_groups", rerun="none", sources=sources)


# The runner's own view of the host, taken before a test replaces it: the stand-in host keeps its ledger with the runner's own methods.
RUNNER_VIEW: Any = import_runner("stack_groups").HostGroups if present("stack_groups") else None


def verb_of(arguments: tuple[str, ...]) -> str:
    """The verb of a group command that the runner sent (the words after it name the group and its options)."""
    return next(word for word in arguments if word in ("up", "down"))


def ingestion_members() -> frozenset[str]:
    """The workloads of the ingestion group that a start scales, from the limits file: what a run that started the group has in its ledger."""
    return frozenset(name for name, entry in load_limits().services.items() if entry.group == "ingestion" and name in SCALED)


def run_of(folder: str) -> run_minimal.MinimalRun:
    """A run of the runner's own that has started in ``folder``: its minimal record, its registry and its teardown journal."""
    run = run_minimal.MinimalRun(group_record(), Path(folder), token=RUN_HEX)
    run.start()
    return run


def listing(items: list[dict[str, Any]]) -> str:
    return json.dumps({"apiVersion": "v1", "kind": "List", "items": items, "metadata": {}})


class Host:
    """The runner's view of the live host with Airbyte up, as a case before can leave it. A job stops only what it started, so it leaves the scale as it
    found it."""

    # What the step of a job that is asked to fail logs: the planted failure.
    failure_line = "group_probe was asked to fail"

    def __init__(self, *, left_running: str = "unknown", first_up_starts: bool = True, down_fails: bool = False) -> None:
        self.down_fails = down_fails
        self.commands: list[str] = []
        self.scale = dict.fromkeys(WORKLOADS, "1")
        self.left_running = left_running
        # The workloads that the tag of each job names as stopped.
        self.stopped = ",".join(sorted(ingestion_members()))
        self.first_up_starts = first_up_starts
        self.at_launch: list[set[str]] = []
        self.ledger = inherited_workloads.StartLedger()
        self.outstanding: dict[str, Any] = {}
        # The case before (or the run) started every workload of the group, and its confirmed report is in the ledger: the stop of them is owed.
        self.settle(self.ledger.begin(ingestion_members()), inherited_workloads.Owed(ingestion_members(), frozenset()))
        self.submitted: list[tuple[str, bool, dict[str, Any]]] = []
        # What happens in the cluster as the n-th listing of its pods is read: n counts each listing, whichever form of the command asks for it.
        self.listings = 0
        self.at_listing: dict[int, Any] = {}
        folder = tempfile.TemporaryDirectory(prefix="group_host_")
        self.folder = folder
        made = run_of(folder.name)
        self.record: run_minimal.MinimalRecord = made.record
        self.registry: run_registry.Registry = made.registry
        self.case_steps = run_minimal.Teardown(made)
        self.pod_entries: dict[str, Any] = {}
        self.pod_names: dict[str, str] = {}
        self.created: dict[str, dict[str, Any]] = {}
        self.sync_pod = ""
        self.cleaner = run_registry.Cleaner(self.registry, lambda _words: (1, ""), cluster=lambda words, stdin=None: self.kubectl_out(*words))
        self.stack = SimpleNamespace(
            target=SimpleNamespace(streams=self.target_streams),
            compose_run=self.compose_run,
            wait_for=lambda _seconds, probe: probe(),
        )
        # The folder of the run folders in the code location, which holds the folder of the last run, and the status with which that run ended.
        self.folders = RunFolders(Path(self.enter_folder("group_host_runs_")))
        self.ended = ""

    def enter_folder(self, prefix: str) -> str:
        """A temporary folder that lives as long as this host."""
        folder = tempfile.TemporaryDirectory(prefix=prefix)
        self.kept_folders = [*getattr(self, "kept_folders", []), folder]
        return folder.name

    def compose_run(self, *words: str, **_: Any) -> tuple[int, str]:
        """A Python script in the code location, which reads the run folders there."""
        if words[:6] != ("exec", "-T", "dagster_code_location", "python", "-c", words[5]):
            raise AssertionError("the stand-in host runs Python scripts in the code location only")
        return self.folders.python(words[5], *words[6:])

    def record_text(self, status: str) -> str:
        """The record that the deployed sensor writes for the run that ended with ``status``."""
        outcome = {"SUCCESS": "pass", "FAILURE": "fail"}[status]
        return json.dumps({"run_id": "run", "job_name": "group_probe_job", "started_utc": "1970-01-01T00:00:05Z", "outcome": outcome})

    def entries(self, status: str) -> Entries:
        """What the run folders hold for the run once it ended."""
        return {RUN_FOLDER_NAME: self.record_text(status)}

    def run_facts(self, run_id: str) -> dict[str, Any]:
        return {"status": self.ended, "startTime": RUN_START, "tags": []}

    def folder_of(self, run_id: str) -> dict[str, Any] | None:
        self.folders.hold(self.entries(self.ended))
        found: dict[str, Any] | None = RUNNER_VIEW.folder_of(self, run_id)
        return found

    def target_streams(self, args: list[str], **kwargs: Any) -> tuple[int, str, str]:
        """The host's own shell, which runs a ``kubectl`` command of the run's cleaner: its standard output and an empty standard error."""
        words = shlex.split(args[2]) if args[:2] == ["sh", "-c"] else args
        if words[:2] != ["k3s", "kubectl"]:
            raise AssertionError("the stand-in host runs kubectl commands only")
        code, out = self.kubectl_out(*words[2:])
        return code, out, ""

    def cluster_apart(self, words: list[str]) -> tuple[int, str, str]:
        """The two reads of the free check of a probe pod's name (``run_registry.pod_free``), with standard error apart: a get of the name answers
        Kubernetes' exact NotFound form while the host holds no pod of it, and the exact-name listing is the raw list of the pods that the host holds."""
        if words[:2] == ["get", "pod"]:
            if words[2] in self.pods_held():
                return 0, json.dumps(self.created.get(words[2], {})), ""
            return 1, "", f'Error from server (NotFound): pods "{words[2]}" not found\n'
        code, out = self.kubectl_out(*words)
        return code, out, ""

    # The run's own record of what it started: the ledger names every workload of the group, because the case before this one (or the run itself) started it,
    # and the methods of the runner's view of the host that keep it (``HostGroups``) are the runner's own.
    def read_before(self) -> bool:
        return True

    def started(self, group: str) -> list[str]:
        return RUNNER_VIEW.started(self, group)  # type: ignore[no-any-return]

    @property
    def stop_owed(self) -> bool:
        return bool(RUNNER_VIEW.stop_owed.fget(self))

    def down_ingestion(self) -> tuple[int, str]:
        return RUNNER_VIEW.down_ingestion(self)  # type: ignore[no-any-return]

    def settle(self, key: int, owed: Any) -> None:
        RUNNER_VIEW.settle(self, key, owed)

    def settle_start(self, key: int, code: int, output: str) -> None:
        RUNNER_VIEW.settle_start(self, key, code, output)

    def settle_launch(self, key: int, run_id: str) -> None:
        RUNNER_VIEW.settle_launch(self, key, run_id)

    def settle_job(self, key: int, reply: tuple[str, str, dict[str, str], str]) -> None:
        RUNNER_VIEW.settle_job(self, key, reply)

    def unconfirmed(self) -> list[str]:
        return RUNNER_VIEW.unconfirmed(self)  # type: ignore[no-any-return]

    def at_zero(self, leave: Any = ()) -> bool:
        found = self.scale_of_each_workload()
        return found is not None and set(found.values()) == {"0"}

    def kubectl_out(self, *words: str, **kwargs: Any) -> tuple[int, str]:
        """``kubectl`` for the commands that answer in the cluster's own form: a create of a probe pod, a read of one pod, a listing by label and a
        deletion, which answers the pod that it deleted."""
        if words[0] == "run":
            code, _ = self.kubectl(*words)
            if code != 0:
                return code, ""
            labels = dict(item.split("=", 1) for item in words[words.index("--labels") + 1].split(","))
            metadata = {"name": words[1], "namespace": "airbyte", "uid": str(uuid.uuid4()), "labels": labels}
            self.created[words[1]] = {"apiVersion": "v1", "kind": "Pod", "metadata": metadata}
            self.sync_pod = words[1]
            return 0, json.dumps(self.created[words[1]])
        if words[0] == "delete":
            if words[1] != "--raw":
                raise AssertionError("a deletion carries the UID precondition, which only a raw deletion can")
            name = words[2].rsplit("/", 1)[-1]
            held = self.created.get(name)
            code, out = self.kubectl("delete", "pod", name)
            if code == 0 and name not in self.pods_held():
                self.created.pop(name, None)
            # The API answers a deletion with the object that it deleted.
            return code, json.dumps(held) if code == 0 and held is not None else out
        if words[0] == "wait":
            return int(words[2].removeprefix("pod/") in self.pods_held()), ""
        if words[:2] == ("get", "--raw") and "pods" not in words[2].partition("?")[0].rsplit("/", 1)[1]:
            # The cleaner's read-back lists every kind: the stand-in holds pods only.
            plural = words[2].partition("?")[0].rsplit("/", 1)[1]
            kind = next(kind for kind, (_, collection) in run_registry.CLUSTER_COLLECTIONS.items() if collection == plural)
            list_kind, version = f"{run_registry.CLUSTER_TYPES[kind][0]}List", run_registry.CLUSTER_TYPES[kind][1]
            return 0, json.dumps({"apiVersion": version, "kind": list_kind, "metadata": {"resourceVersion": "1"}, "items": []})
        if words[:2] == ("get", "--raw"):
            asked = {key: values[0] for key, values in parse_qs(words[2].partition("?")[2]).items()}
            live = [item for name, item in self.created.items() if name in self.pods_held()]
            if "fieldSelector" in asked:
                live = [item for item in live if f"metadata.name={item['metadata']['name']}" == asked["fieldSelector"]]
            if "labelSelector" in asked:
                key, _, value = asked["labelSelector"].partition("=")
                live = [item for item in live if item["metadata"]["labels"].get(key) == value]
            items = [{key: value for key, value in item.items() if key not in ("kind", "apiVersion")} for item in live]
            return 0, json.dumps({"apiVersion": "v1", "kind": "PodList", "metadata": {"resourceVersion": "1"}, "items": items})
        if "--field-selector" in words:
            name = words[words.index("--field-selector") + 1].removeprefix("metadata.name=")
            return 0, listing([self.created[name]] if name in self.pods_held() else [])
        kind = words[1]
        if kind == "pods":
            self.listed()
        return 0, listing([item for name, item in self.created.items() if kind in ("pod", "pods") and name in self.pods_held()])

    def pods_held(self) -> set[str]:
        return set(getattr(self, "pods", {}))

    def kubectl_raw(self, path: str, **kwargs: Any) -> tuple[int, str, str]:
        """A raw read of the API: the pods of the namespace, as a PodList."""
        if not path.endswith("/pods"):
            raise AssertionError("the probe cases read the pods of the namespace only")
        self.listed()
        items = [item for name, item in self.created.items() if name in self.pods_held()]
        return 0, json.dumps({"apiVersion": "v1", "kind": "PodList", "metadata": {"resourceVersion": "1"}, "items": items}), ""

    def listed(self) -> None:
        self.listings += 1
        if self.listings in self.at_listing:
            self.at_listing[self.listings]()

    def marks(self, services: tuple[str, ...]) -> dict[str, str]:
        return dict.fromkeys(services, "id running start")

    def scale_of_each_workload(self) -> dict[str, str] | None:
        return None if getattr(self, "unreadable", False) else dict(self.scale)

    def kubectl(self, *arguments: str, **kwargs: Any) -> tuple[int, str]:
        return 0, ""

    def run_job(self, group: str, *, fail: bool = False, resource: dict[str, Any] | None = None) -> tuple[str, str, dict[str, str], str]:
        self.at_launch.append(set(self.scale.values()))
        self.submitted.append((group, fail, dict(resource or {})))
        never_ready = (resource or {}).get("start_deadline_seconds") == import_runner("stack_groups").NEVER_READY_SECONDS
        self.ended = "FAILURE" if fail or never_ready else "SUCCESS"
        if never_ready:
            return (
                "run",
                "FAILURE",
                {f"{KEY}/stopped": self.stopped, f"{KEY}/left_running": "none", f"{KEY}/not_confirmed": "none"},
                logs_answer(NOT_READY_LINE),
            )
        if (resource or {}).get("stop_deadline_seconds") == 30:
            # The stop step's one fixed failure text, logged at error level as its op logs it: the event that the runner compares whole.
            return "run", "FAILURE", {f"{KEY}/left_running": self.left_running, f"{KEY}/not_confirmed": "none"}, logs_answer(STOP_FAILED_LINE)
        logged = self.failure_line if fail else GROUP_HEALTHY_LINE
        tags = {f"{KEY}/stopped": self.stopped, f"{KEY}/left_running": "none", f"{KEY}/not_confirmed": "none"}
        return "run", "FAILURE" if fail else "SUCCESS", tags, logs_answer(logged)

    def in_container(self, *arguments: str, available: int | None = None, **kwargs: Any) -> tuple[int, Any]:
        if arguments[:2] == ("python", "-c"):
            # The create of the wait's folder answers its identity, as the host's own script does.
            return 0, streams("64:1001" if arguments[2] == import_runner("ingestion_host").MAKE_FOLDER_SCRIPT else "")
        if available is not None or arguments[0] == "cat":
            return (75 if available is not None else 0), streams("")
        was_up = set(self.scale.values()) == {"1"}
        self.commands.append(verb_of(arguments))
        if verb_of(arguments) == "down" and self.down_fails:
            return 1, streams("", results.line("group_error"))
        if verb_of(arguments) == "down":
            self.scale = dict.fromkeys(WORKLOADS, "0")
            return 0, streams("", results.line("groups_down_stopped" if was_up else "groups_down_nothing_running"))
        starts = not was_up and self.first_up_starts
        self.scale = dict.fromkeys(WORKLOADS, "1")
        return 0, up_reply(was_up=was_up, starts=starts)


def logs_answer(*messages: str) -> str:
    """A ``logsForRun`` answer of the run that holds one log event for each message, in the form of the runner's events query."""
    events: list[dict[str, Any]] = [{"__typename": "EngineEvent", "runId": "run", "message": "Executing steps in process (pid: 1)", "error": None}]
    events += [{"__typename": "LogMessageEvent", "runId": "run", "message": message} for message in messages]
    return json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": events}}})


def streams(out: str, err: str = "") -> Any:
    """The two streams of a command of the group runner as it keeps them (``Streams``): the product, then the rows."""
    return import_runner("stack_groups").Streams(out, err)


def up_reply(*, was_up: bool, starts: bool) -> Any:
    """The reply of ``group-up`` of the ingestion group on the host, in the real command's words: the admission decision of the real check, with every
    supporting service running and the group's own services running only when it was up, then the workloads that it started or nothing to start."""
    limits = load_limits()
    supporting = {name for name, entry in limits.services.items() if entry.group == "supporting"}
    group = {name for name, entry in limits.services.items() if entry.group == "ingestion"}
    decision = describe(decide(limits, "ingestion", supporting | (group if was_up else set()), UP_AVAILABLE_MIB))
    return streams(
        f"groups: admission: {decision}\n",
        rows_reply("groups_up_started" if starts else "groups_up_nothing_to_start", scaled=ingestion_members() if starts else ())[2],
    )


def observed(host: Host, case: str) -> bool:
    found = [observation.passed for observation in host.record.observations if observation.case == case]
    if len(found) != 1:
        raise AssertionError(f"one observation of {case!r} expected, found {len(found)}")
    return found[0]


@unittest.skipUnless(present("stack_groups"), ABSENT)
class GroupRunnerOnTheHost(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def test_the_jobs_that_expect_to_start_the_group_are_launched_with_every_workload_at_zero(self) -> None:
        host = Host()
        self.runner.k3s_group(host)
        self.assertEqual([{"0"}, {"0"}, {"0"}], host.at_launch)
        jobs = ((False, 900), (True, 900), (False, self.runner.NEVER_READY_SECONDS))
        self.assertEqual([("ingestion", fail, {"start_deadline_seconds": start, "stop_deadline_seconds": 300}) for fail, start in jobs], host.submitted)
        self.assertTrue(observed(host, "ingestion group stopped before the jobs"))

    def test_the_start_that_must_run_out_of_time_has_time_for_its_scales_and_none_for_airbyte(self) -> None:
        """The live run of Dec 28 2026: a start through the host starter gains the starter's margin, so a deadline of 1 second gave Airbyte 61, and it was
        ready in time. The whole start took 34 seconds or more on the host."""
        given = self.runner.NEVER_READY_SECONDS + STARTER_MARGIN_SECONDS
        self.assertTrue(10 <= given <= 20, given)

    FOLDER_FLAGS = (
        ("job that needs the ingestion group", "its run folder names the run, its job and the outcome pass"),
        ("job that fails after starting the ingestion group", "its run folder names the run, its job and the outcome fail"),
    )

    def folder_flags(self, host: Host) -> list[bool]:
        """What the two cases say of the run's folder, after ``k3s_group`` on ``host``."""
        self.runner.k3s_group(host)
        found = {item.case: cast(run_minimal.MinimalObservation, item).values["flags"] for item in host.record.observations}
        return [found[case][flag] for case, flag in self.FOLDER_FLAGS]

    def test_the_run_folder_of_each_group_job_counts_by_the_one_rule_of_a_run_s_folder(self) -> None:
        for state, (_, counts) in states(RUN_FOLDER_NAME, Host().record_text("SUCCESS")).items():
            host = Host()

            def entries(status: str, *, host: Host = host, state: str = state) -> Entries:
                return states(RUN_FOLDER_NAME, host.record_text(status))[state][0]

            with self.subTest(state=state), mock.patch.object(host, "entries", entries):
                self.assertEqual([counts, counts], self.folder_flags(host))

    def test_the_run_folder_of_a_group_job_counts_only_with_the_outcome_of_its_run(self) -> None:
        for given, expected in (("SUCCESS", [True, False]), ("FAILURE", [False, True])):
            host = Host()
            text = host.record_text(given)
            with self.subTest(given=given), mock.patch.object(host, "record_text", lambda _, text=text: text):
                self.assertEqual(expected, self.folder_flags(host))

    NEVER_READY = "ingestion group that is not ready within its start deadline"

    def test_a_tag_names_the_stopped_workload_only_by_its_whole_name(self) -> None:
        cases = ("job that needs the ingestion group", "job that fails after starting the ingestion group")
        whole = Host().stopped
        for stopped, named in (
            (whole, True),
            ("airbyte_server", True),
            ("airbyte_worker,airbyte_server", True),
            ("airbyte_server_two", False),
            ("old_airbyte_server", False),
            ("airbyte_server,airbyte_wor", False),
            ("airbyte_server,airbyte_server", False),
            ("airbyte_worker", False),
            ("none", False),
        ):
            host = Host()
            host.stopped = stopped
            with self.subTest(stopped):
                self.runner.k3s_group(host)
                self.assertEqual(dict.fromkeys(cases, named), {case: observed(host, case) for case in cases})
                # The start that runs out of time must have scaled every workload: one that ended between two scales names a part of them.
                self.assertEqual(stopped == whole, observed(host, self.NEVER_READY))

    def test_the_job_whose_group_is_not_ready_in_time_passes_only_when_it_failed_of_that_and_stopped_what_it_started(self) -> None:
        whole = {f"{KEY}/stopped": Host().stopped, f"{KEY}/left_running": "none", f"{KEY}/not_confirmed": "none"}
        cases: tuple[tuple[str, tuple[str, dict[str, str], str], str, bool], ...] = (
            ("the row of a group that is not ready", ("FAILURE", whole, logs_answer(NOT_READY_LINE)), "0", True),
            ("a run that succeeded", ("SUCCESS", whole, logs_answer(NOT_READY_LINE)), "0", False),
            ("another failure", ("FAILURE", whole, logs_answer(STOP_FAILED_LINE)), "0", False),
            (
                "tags of a start that scaled only the server",
                ("FAILURE", {**whole, f"{KEY}/stopped": "airbyte_server"}, logs_answer(NOT_READY_LINE)),
                "0",
                False,
            ),
            ("tags that name nothing as stopped", ("FAILURE", {**whole, f"{KEY}/stopped": "none"}, logs_answer(NOT_READY_LINE)), "0", False),
            (
                "tags that name a workload left running",
                ("FAILURE", {**whole, f"{KEY}/left_running": "airbyte_server"}, logs_answer(NOT_READY_LINE)),
                "0",
                False,
            ),
            ("tags that do not know what is left", ("FAILURE", {**whole, f"{KEY}/left_running": "unknown"}, logs_answer(NOT_READY_LINE)), "0", False),
            (
                "tags that name a workload not confirmed",
                ("FAILURE", {**whole, f"{KEY}/not_confirmed": "airbyte_worker"}, logs_answer(NOT_READY_LINE)),
                "0",
                False,
            ),
            ("a workload that still wants a replica", ("FAILURE", whole, logs_answer(NOT_READY_LINE)), "1", False),
        )
        for label, (status, tags, events), left, passes in cases:
            host = Host()
            real = host.run_job

            def ended(
                group: str,
                *,
                host: Host = host,
                real: Any = real,
                reply: tuple[str, str, dict[str, str], str] = ("run", status, tags, events),
                left: str = left,
                **options: Any,
            ) -> tuple[str, str, dict[str, str], str]:
                found: tuple[str, str, dict[str, str], str] = real(group, **options)
                if options["resource"]["start_deadline_seconds"] != self.runner.NEVER_READY_SECONDS:
                    return found
                host.scale = dict.fromkeys(WORKLOADS, left)
                return reply

            with self.subTest(label), mock.patch.object(host, "run_job", ended):
                self.runner.k3s_group(host)
                self.assertEqual(passes, observed(host, self.NEVER_READY))

    def test_a_job_whose_launch_names_an_earlier_run_is_no_launch_and_leaves_every_workload_named_as_not_confirmed(self) -> None:
        """The run that the launch may have started is not known, so the job gives no end: the ledger, written before the launch, keeps every workload of the
        group as unconfirmed, the run stops none of them and its cleanup is inconclusive for each. The earlier run's own complete tags settle nothing."""
        whole = {f"{KEY}/stopped": "airbyte_server", f"{KEY}/left_running": "none", f"{KEY}/not_confirmed": "none"}
        for own in (True, False):
            host, sent = self.runner.HostGroups.__new__(self.runner.HostGroups), list[dict[str, str]]()

            def http(_port: int, _path: str, body: str, own: bool = own, sent: list[dict[str, str]] = sent) -> tuple[int, str]:
                request = json.loads(body)
                if "launchRun" in request["query"]:
                    sent.extend(request["variables"]["p"].get("executionMetadata", {}).get("tags", []))
                    return 200, json.dumps({"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "run"}}}})
                if "logsForRun" in request["query"]:
                    return 200, logs_answer("synthetic")
                tags = [*({"key": key, "value": value} for key, value in whole.items()), *(sent if own else [])]
                run = {"__typename": "Run", "runId": "run", "status": "SUCCESS", "startTime": 5.75, "endTime": 6.75, "tags": tags}
                return 200, json.dumps({"data": {"runOrError": run}})

            host.launched, host.outstanding, host.ledger = set(), {}, inherited_workloads.StartLedger()
            host.case_steps = SimpleNamespace(journal_failed=False)
            host.stack = SimpleNamespace(port=3000, target=SimpleNamespace(http=http), wait_for=lambda _seconds, probe: probe())
            with self.subTest(own=own):
                run_id, status, _, _ = self.runner.start_job(host)
                self.assertEqual(("run", "SUCCESS") if own else ("", "no end"), (run_id, status))
                self.assertEqual([] if own else sorted(ingestion_members()), host.unconfirmed())
                self.assertEqual([], host.started("ingestion"), "the run claims a workload that it did not confirm")

    def test_a_job_that_failed_of_anything_but_the_planted_failure_does_not_pass_as_it(self) -> None:
        for line, passes in (("group_probe was asked to fail", True), (STOP_FAILED_LINE, False), ("another line", False)):
            with self.subTest(line=line):
                host = Host()
                host.failure_line = line
                self.runner.k3s_group(host)
                self.assertEqual(passes, observed(host, "job that fails after starting the ingestion group"))

    def test_each_job_of_the_sync_pod_cases_is_launched_with_every_workload_at_zero(self) -> None:
        host = Host()
        self.runner.k3s_job_pod(host)
        self.assertEqual([{"0"}, {"0"}], host.at_launch)
        self.assertEqual([("ingestion", False, {"start_deadline_seconds": 900, "stop_deadline_seconds": seconds}) for seconds in (300, 30)], host.submitted)

    def test_the_two_group_up_commands_pass_only_when_the_first_one_starts_the_group(self) -> None:
        for starts in (True, False):
            host = Host(first_up_starts=starts)
            self.runner.k3s_group(host)
            with self.subTest(first_up_starts=starts):
                self.assertEqual(starts, observed(host, "group-up of the ingestion group twice"))

    def test_the_planned_timeout_of_the_sync_pod_case_passes_only_when_the_jobs_tag_says_unknown_and_never_settles_what_it_left_unknown(self) -> None:
        """Round 7, finding 2: the case passes by what the run verifies itself (the run ended FAILURE with the row of a workload still running, the probe pod's
        removal held, and every controller reads at zero after it) and by the job's own tag, which says ``unknown`` for a stop that failed. A tag that says
        that nothing was left contradicts the failed stop, so the case fails. A job that said ``unknown`` with nothing named leaves every workload unconfirmed
        and named: no read of zeros settles it."""
        for left_running, unconfirmed in (("unknown", sorted(ingestion_members())), ("none", []), ("", sorted(ingestion_members())), ("airbyte_server", [])):
            host = Host(left_running=left_running)
            self.runner.k3s_job_pod(host)
            with self.subTest(left_running=left_running):
                self.assertEqual(left_running == "unknown", observed(host, "pod of a sync that runs 900 seconds, stop deadline 30"))
                self.assertEqual(unconfirmed, host.unconfirmed())

    def test_the_planned_timeout_of_the_sync_pod_case_records_what_its_reads_showed_and_fails_when_a_later_read_does_not_show_zero(self) -> None:
        """Round 7, finding 5: the case recorded that every workload was at zero from one read, and a settle by other reads decided the ledger. A host whose
        second read after the cleanup shows a workload again fails the case, and the flag is the reads' own."""
        host = HostWhoseReadsFlapAfterTheLongSync()
        self.runner.k3s_job_pod(host)
        case = "pod of a sync that runs 900 seconds, stop deadline 30"
        self.assertFalse(observed(host, case))
        (found,) = [item for item in host.record.observations if item.case == case]
        self.assertFalse(cast(run_minimal.MinimalObservation, found).values["flags"]["every workload is at zero"])
        steady = Host()
        self.runner.k3s_job_pod(steady)
        (shown,) = [item for item in steady.record.observations if item.case == case]
        self.assertTrue(cast(run_minimal.MinimalObservation, shown).values["flags"]["every workload is at zero"])

    def test_the_planned_timeout_of_the_sync_pod_case_fails_while_a_workload_still_wants_a_replica_after_the_cleanup(self) -> None:
        host = HostWhoseLongSyncLeavesTheGroupUp()
        self.runner.k3s_job_pod(host)
        self.assertFalse(observed(host, "pod of a sync that runs 900 seconds, stop deadline 30"))
        self.assertEqual(sorted(ingestion_members()), host.unconfirmed(), "nothing verified that the workloads are down, so every one stays named")

    def test_the_planned_timeout_of_the_sync_pod_case_fails_when_the_probe_pod_is_not_removed(self) -> None:
        host = JobPodHost(delete_keeps=True)
        self.runner.k3s_job_pod(host)
        self.assertFalse(observed(host, "pod of a sync that runs 900 seconds, stop deadline 30"))
        self.assertEqual(sorted(ingestion_members()), host.unconfirmed())

    def test_each_sync_pod_case_passes_only_when_its_run_ends_as_the_case_expects(self) -> None:
        """The run of each case ends the other way, while its pod, its events and its tags stay right: exactly that case fails."""
        cases = {300: "pod of a sync that runs 25 seconds, stop deadline 300", 30: "pod of a sync that runs 900 seconds, stop deadline 30"}
        for wrong, status in ((None, ""), (300, "FAILURE"), (30, "SUCCESS")):
            host = Host()
            real = host.run_job

            def ended(group: str, *, real: Any = real, wrong: int | None = wrong, status: str = status, **options: Any) -> tuple[str, str, dict[str, str], str]:
                run, found, tags, events = real(group, **options)
                return run, status if options["resource"]["stop_deadline_seconds"] == wrong else found, tags, events

            with self.subTest(wrong=wrong), mock.patch.object(host, "run_job", ended):
                self.runner.k3s_job_pod(host)
                self.assertEqual({case: seconds != wrong for seconds, case in cases.items()}, {case: observed(host, case) for case in cases.values()})

    def test_the_sync_pod_cases_remove_both_of_their_pods(self) -> None:
        host = JobPodHost(deletes=False)
        self.runner.k3s_job_pod(host)
        self.assertEqual([probe_name(f"replication-job-probe-{length}") + "-attempt-0" for length in ("short", "long")], host.made)
        self.assertEqual({}, host.pods)


@unittest.skipUnless(present("stack_groups"), ABSENT)
class StopThatFailsAtTheStart(unittest.TestCase):
    CASES = ("k3s_access", "starter_unit", "k3s_group", "k3s_waiting_job", "k3s_job_pod", "k3s_job_pod_cleanup", "k3s_job_pod_policy")

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def run_host(self, host: Host, only: frozenset[str] = frozenset(), *, may_manage_group: bool = True) -> list[str]:
        """The host mode's own entry point with a stand-in host, and each case replaced by one that keeps its name and what was sent before it."""
        host.commands = []
        host.stack = SimpleNamespace(compose_run=lambda *_args, **_kwargs: (0, "127.0.0.1:3000\n"), health=lambda _service: "healthy", port=0)
        ran: list[str] = []

        def stand_in(name: str) -> Any:
            return lambda _groups: ran.append(f"{name} after {host.commands}")

        with contextlib.ExitStack() as stack:
            for name in self.CASES:
                stack.enter_context(mock.patch.object(self.runner, name, stand_in(name)))
            self.runner.run_host(SimpleNamespace(record=host.record), host, only, may_manage_group=may_manage_group)
        return ran

    def test_the_run_stops_the_group_after_the_preflight_and_before_its_first_case_also_when_only_one_case_is_chosen(self) -> None:
        for only in (frozenset(), frozenset({"k3s_job_pod_policy"})):
            with self.subTest(only=sorted(only)):
                ran = self.run_host(Host(), only)
                expected = sorted(only) or list(self.CASES)
                self.assertEqual([f"{name} after ['down']" for name in expected], ran)

    def test_without_the_group_flag_no_case_that_starts_or_stops_the_group_runs_no_stop_is_sent_and_the_run_does_not_pass(self) -> None:
        host = Host()
        ran = self.run_host(host, may_manage_group=False)
        self.assertEqual(["k3s_access after []", "starter_unit after []", "k3s_job_pod_policy after []"], ran)
        self.assertEqual([], host.commands)
        for case in ("k3s_group", "k3s_waiting_job", "k3s_job_pod", "k3s_job_pod_cleanup"):
            self.assertFalse(observed(host, case), case)

    def test_a_running_job_pod_with_every_workload_at_zero_stops_the_run_before_any_case(self) -> None:
        """The runner's stop is the group command itself, against a stand-in cluster in which nothing is left to scale."""
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.job_pod("source-check-2", "Running")
        kubernetes, _ = control(cluster)
        test = self

        class Real(Host):
            def scale_of_each_workload(self) -> dict[str, str]:
                return {name: str(found["desired"]) for (_, name), found in cluster.objects.items()}

            def in_container(self, *arguments: str, available: int | None = None, **kwargs: Any) -> tuple[int, Any]:
                test.assertEqual(("down", "ingestion"), arguments[arguments.index("down") :][:2])
                test.assertIn("--only", arguments, "the stop names what the run started")
                self.commands.append("down")
                compose = [
                    "down",
                    "ingestion",
                    "--compose-directory",
                    str(ROOT / "compose"),
                    "--project",
                    "stack_project",
                    *arguments[arguments.index("--only") :],
                ]
                with (
                    mock.patch("scripts.stack.groups.docker", return_value=""),
                    mock.patch("scripts.stack.groups.read_states", return_value={}),
                    mock.patch("scripts.stack.groups_k3s.control_from_environment", return_value=kubernetes),
                    contextlib.redirect_stdout(io.StringIO()) as out,
                    contextlib.redirect_stderr(io.StringIO()),
                ):
                    code = group_command(compose)
                return code, streams(out.getvalue())

        host = Real()
        self.assertEqual([], self.run_host(host))
        self.assertFalse(observed(host, "ingestion group stopped before the cases"))
        self.assertEqual({"source-check-2": "Running"}, cluster.pods)

    def test_a_stop_that_fails_after_the_preflight_runs_no_case(self) -> None:
        host = Host(down_fails=True)
        self.assertEqual([], self.run_host(host))
        self.assertFalse(observed(host, "ingestion group stopped before the cases"))

    def test_a_case_whose_own_stop_fails_launches_no_job_and_starts_no_probe(self) -> None:
        for case in ("k3s_group", "k3s_job_pod"):
            with self.subTest(case=case):
                host = Host(down_fails=True)
                started: list[str] = []

                def kubectl(*arguments: str, started: list[str] = started, **_kwargs: Any) -> tuple[int, str]:
                    started.extend(arguments[1:2] if arguments[0] == "run" else [])
                    return 0, ""

                host.kubectl = kubectl  # type: ignore[method-assign]
                getattr(self.runner, case)(host)
                self.assertEqual(([], [], []), (host.at_launch, started, [command for command in host.commands if command == "up"]))


class JobPodHost(Host):
    """The host with the probe pods of the case of the ended job pods. ``group-down`` deletes the ended pods that carry the job label."""

    def __init__(
        self, *, deletes: bool = True, takes_others: bool = False, ends: bool = True, delete_code: int = 0, delete_keeps: bool = False, breaks: bool = False
    ) -> None:
        super().__init__()
        self.deletes, self.takes_others, self.ends = deletes, takes_others, ends
        self.delete_code, self.delete_keeps, self.breaks = delete_code, delete_keeps, breaks
        self.pods: dict[str, bool] = {}
        self.made: list[str] = []
        self.downs = 0

    def kubectl(self, *arguments: str, **kwargs: Any) -> tuple[int, str]:
        if arguments[0] == "run":
            self.made.append(arguments[1])
            self.pods[arguments[1]] = "airbyte=job-pod" in arguments[arguments.index("--labels") + 1].split(",")
        if arguments[0] == "delete":
            if not self.delete_keeps and not self.delete_code:
                self.pods.pop(arguments[2], None)
            return self.delete_code, ""
        if arguments[0] == "wait":
            return (0 if self.ends else 1), ""
        if arguments[:2] == ("get", "--raw"):
            code, out, _ = self.kubectl_raw(arguments[2])
            return code, out
        if arguments[:2] == ("get", "pods"):
            self.listed()
            return 0, " ".join(self.pods)
        return 0, ""

    def in_container(self, *arguments: str, available: int | None = None, **kwargs: Any) -> tuple[int, Any]:
        if verb_of(arguments) == "down" and self.breaks:
            raise TimeoutError("ssh broke")
        if verb_of(arguments) == "down":
            self.downs += 1
            self.pods = {name: labelled for name, labelled in self.pods.items() if not ((labelled and self.deletes) or (not labelled and self.takes_others))}
        return super().in_container(*arguments, available=available, **kwargs)


class RefusedCreates(JobPodHost):
    """Each create of a probe pod is refused. It keeps every deletion that was sent."""

    def __init__(self) -> None:
        super().__init__()
        self.deleted: list[str] = []

    def kubectl(self, *arguments: str, **kwargs: Any) -> tuple[int, str]:
        if arguments[0] == "run":
            return 1, ""
        if arguments[0] == "delete":
            self.deleted.append(arguments[2])
        return super().kubectl(*arguments, **kwargs)


class HostWhoseLongSyncLeavesTheGroupUp(JobPodHost):
    """The host where the job of the long sync pod ends in failure with tags that name nothing, and leaves Airbyte up."""

    def run_job(self, group: str, *, fail: bool = False, resource: dict[str, Any] | None = None) -> tuple[str, str, dict[str, str], str]:
        reply = super().run_job(group, fail=fail, resource=resource)
        if (resource or {}).get("stop_deadline_seconds") == 30:
            self.scale = dict.fromkeys(WORKLOADS, "1")
        return reply


class HostWhoseReadsFlapAfterTheLongSync(JobPodHost):
    """The host whose first read of the scale after the long sync's job shows every workload at zero and each later read shows one wanting a replica."""

    def __init__(self) -> None:
        super().__init__()
        self.reads_after_the_long_sync: int | None = None

    def run_job(self, group: str, *, fail: bool = False, resource: dict[str, Any] | None = None) -> tuple[str, str, dict[str, str], str]:
        reply = super().run_job(group, fail=fail, resource=resource)
        if (resource or {}).get("stop_deadline_seconds") == 30:
            self.reads_after_the_long_sync = 0
        return reply

    def at_zero(self, leave: Any = ()) -> bool:
        if self.reads_after_the_long_sync is None:
            return super().at_zero(leave)
        self.reads_after_the_long_sync += 1
        return self.reads_after_the_long_sync == 1


@unittest.skipUnless(present("stack_groups"), ABSENT)
class ProbePodsThatTheRunDidNotCreate(unittest.TestCase):
    """A run never deletes what it did not create: a probe pod is deleted only when this run's create of it answered with its UID."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def test_no_case_deletes_a_pod_of_a_probe_name_that_its_own_create_did_not_make(self) -> None:
        for case in ("k3s_job_pod_cleanup", "k3s_job_pod_policy", "k3s_job_pod"):
            with self.subTest(case=case):
                host = RefusedCreates()
                host.scale = dict.fromkeys(WORKLOADS, "0")
                getattr(self.runner, case)(host)
                self.assertEqual([], host.deleted)
                self.assertTrue(any(not item.passed for item in host.record.observations))


@unittest.skipUnless(present("stack_groups"), ABSENT)
class JobPodCasesOfTheGroupRunner(unittest.TestCase):
    CASE = "ended job pods after group-down"
    OWN_START_CASE = "ended job pods: a stop of the run's own start"

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def stopped_host(self, **options: Any) -> JobPodHost:
        """The host as the case before leaves it: every workload at zero."""
        host = JobPodHost(**options)
        host.scale = dict.fromkeys(WORKLOADS, "0")
        return host

    def test_the_case_passes_when_only_the_ended_job_pods_are_deleted_and_it_removes_its_other_probe_pod(self) -> None:
        host = self.stopped_host()
        self.runner.k3s_job_pod_cleanup(host)
        self.assertFalse(run_minimal.form_problem(host.record))
        self.assertEqual([], [item.case for item in host.record.observations if not item.passed])
        self.assertTrue(observed(host, self.CASE))
        self.assertEqual({}, host.pods)
        self.assertEqual(2, host.downs)

    def test_the_case_starts_the_group_itself_before_its_first_probe_and_stops_it_twice(self) -> None:
        host = self.stopped_host()
        host.ledger = inherited_workloads.StartLedger()
        sent = host.in_container
        made_at_start: list[list[str]] = []

        def in_container(*arguments: str, **options: Any) -> tuple[int, Any]:
            if "up" in arguments:
                made_at_start.append(list(host.made))
                self.assertIn("--runner", arguments, "the start refuses while a workload of the group runs")
            return sent(*arguments, **options)

        with mock.patch.object(host, "in_container", in_container):
            self.runner.k3s_job_pod_cleanup(host)
        self.assertEqual(([[]], ["up", "down", "down"]), (made_at_start, host.commands))
        self.assertEqual(([], []), (self.failed(host), host.unconfirmed()))

    def test_the_case_whose_own_start_confirmed_nothing_is_a_named_setup_check_that_makes_no_probe_and_sends_no_stop(self) -> None:
        """Round 4, finding 2: with an empty ledger the group-down of the case raised ``NothingStarted``, which nothing catches."""
        host = JobPodHost()
        host.ledger = inherited_workloads.StartLedger()
        self.runner.k3s_job_pod_cleanup(host)
        self.assertEqual((0, []), (host.downs, host.made), "no probe is made and no stop is built: the run started nothing")
        self.assertEqual([self.OWN_START_CASE], self.failed(host))
        (case,) = [item for item in host.record.observations if item.case == self.OWN_START_CASE]
        self.assertEqual("setup", case.step)

    def test_no_start_is_sent_while_no_read_shows_the_end_of_a_job_that_the_run_launched(self) -> None:
        host = self.stopped_host()
        host.outstanding["synthetic"] = self.runner.LaunchedJob("synthetic", host.ledger.serial, "other", "queued_run")
        self.runner.k3s_job_pod_cleanup(host)
        self.assertEqual(([], []), (host.commands, host.made))
        self.assertEqual([self.OWN_START_CASE], self.failed(host))

    def test_the_case_fails_when_a_workload_still_wants_a_replica_after_the_second_stop(self) -> None:
        """The read counts only after the second stop: what the first one left at zero can want a replica again."""
        host = self.stopped_host()
        with mock.patch.object(host, "at_zero", lambda _leave=(): host.downs < 2):
            self.runner.k3s_job_pod_cleanup(host)
        self.assertEqual((2, [self.CASE]), (host.downs, self.failed(host)))

    def test_the_case_fails_when_a_job_pod_stays_another_pod_goes_or_the_probes_never_ended(self) -> None:
        for options in ({"deletes": False}, {"takes_others": True}, {"ends": False}):
            host = self.stopped_host(**options)
            self.runner.k3s_job_pod_cleanup(host)
            with self.subTest(**options):
                self.assertTrue([item.case for item in host.record.observations if not item.passed])

    def failed(self, host: JobPodHost) -> list[str]:
        return [item.case for item in host.record.observations if not item.passed]

    def test_a_teardown_whose_deletion_fails_or_leaves_a_probe_pod_fails_the_case(self) -> None:
        for options in ({"delete_code": 1}, {"delete_keeps": True}):
            host = self.stopped_host(**options)
            self.runner.k3s_job_pod_cleanup(host)
            with self.subTest(**options):
                self.assertTrue(self.failed(host))

    def test_a_case_that_stops_part_way_still_removes_its_probe_pods_and_reads_that_they_are_gone(self) -> None:
        host = self.stopped_host(breaks=True)
        with self.assertRaises(TimeoutError):
            self.runner.k3s_job_pod_cleanup(host)
        self.assertEqual({}, host.pods)
        self.assertTrue(observed(host, "ended job pod probes removed"))

    def test_the_access_case_expects_a_single_pod_deletion_to_be_allowed_and_a_collection_and_another_namespace_to_be_refused(self) -> None:
        self.assertEqual(set(ACCESS_REQUESTS.values()), set(re.findall(r'^    "([a-z ]+)": \(', self.runner.API_PROBE, re.MULTILINE)))
        for changed, passes in (
            ({}, True),
            ({"delete a pod": 403}, False),
            ({"delete the pods as a collection": 200}, False),
            ({"delete a pod of another namespace": 404}, False),
        ):
            target = AccessTarget(CORRECT_ACCESS | changed)
            groups = real_groups(self.runner, target)
            self.runner.k3s_access(groups)
            with self.subTest(changed=changed):
                self.assertEqual(passes, observed(groups, "service account reach"))

    def test_a_404_of_the_pod_deletion_counts_only_as_the_apis_not_found_status_that_names_that_pod(self) -> None:
        found = Cluster.not_found("pods", "airbyte-server-none")
        for label, answer, passes in (
            ("the API's NotFound of the pod", None, True),
            ("a bare 404", {"message": "synthetic text of the API"}, False),
            ("a 404 with an empty body", {}, False),
            ("a NotFound of another pod", {**found, "details": {**found["details"], "name": "airbyte-server-other"}}, False),
            ("a NotFound of the pod's name in another API group", {**found, "details": {**found["details"], "group": "apps"}}, False),
            ("a NotFound of another kind", {**found, "details": {**found["details"], "kind": "deployments"}}, False),
        ):
            target = AccessTarget(dict(CORRECT_ACCESS), answer)
            groups = real_groups(self.runner, target)
            self.runner.k3s_access(groups)
            with self.subTest(answer=label):
                self.assertEqual(passes, observed(groups, "service account reach"))


@unittest.skipUnless(present("stack_groups"), ABSENT)
class AccessProbeRequests(unittest.TestCase):
    def test_every_request_of_the_access_probe_that_could_change_something_is_a_server_side_dry_run(self) -> None:
        """A permission that must be refused can be granted by a fault: the dry run is then answered as allowed, and nothing is deleted or changed."""
        runner: Any = import_runner("stack_groups")
        target = AccessTarget(dict(CORRECT_ACCESS))
        runner.k3s_access(real_groups(runner, target))
        changing = [(method, path) for method, path in target.sent if method != "GET"]
        self.assertEqual({"DELETE", "PATCH"}, {method for method, _ in changing})
        self.assertEqual(4, len(changing))
        self.assertEqual([], [(method, path) for method, path in changing if parse_qs(urlsplit(path).query).get("dryRun") != ["All"]])


CORRECT_ACCESS = {
    "list deployments": 200,
    "list pods": 200,
    "delete a pod": 404,
    "delete the pods as a collection": 403,
    "delete a pod of another namespace": 403,
    "read secrets": 403,
    "pods of another namespace": 403,
    "change a deployment other than its scale": 403,
}
ACCESS_REQUESTS = {
    ("GET", "/apis/apps/v1/namespaces/airbyte/deployments"): "list deployments",
    ("GET", "/api/v1/namespaces/airbyte/pods"): "list pods",
    ("GET", "/api/v1/namespaces/airbyte/secrets"): "read secrets",
    ("GET", "/api/v1/namespaces/kube-system/pods"): "pods of another namespace",
    ("DELETE", "/api/v1/namespaces/airbyte/pods/airbyte-server-none"): "delete a pod",
    ("DELETE", "/api/v1/namespaces/airbyte/pods?labelSelector=probe%3Dnone"): "delete the pods as a collection",
    ("DELETE", "/api/v1/namespaces/kube-system/pods/probe-none"): "delete a pod of another namespace",
    ("PATCH", "/apis/apps/v1/namespaces/airbyte/deployments/airbyte-server"): "change a deployment other than its scale",
}


class ProbeTarget:
    """The SSH target of the runner's view of the host: it answers each command with its two streams as one text, as the real one does. A probe script that is
    sent to the code location runs here as it was sent, with the Kubernetes API of ``request``. ``diagnostic`` is a line that a stream wrote before the probe's
    output, and ``reply`` replaces the whole of that output."""

    compose_directory = "/opt/platform/compose"
    secrets_directory = "/opt/platform/secrets"
    project = ""

    def __init__(self) -> None:
        self.diagnostic = ""
        self.reply: str | None = None
        self.exit_code = 0

    def request(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        raise NotImplementedError

    def read_text(self, path: str) -> str:
        return "token-text\n"

    def output(self, args: list[str], **options: Any) -> tuple[int, str]:
        """The standard output alone of a command of the host: the one read of the token file (its mode and owner, then its content), or what the command's
        stand-in answers."""
        return (0, "400 10001\ntoken-text\n") if reads_token_file(args) else self.run(args, **options)

    def streams(self, args: list[str], **options: Any) -> tuple[int, str, str]:
        """The exit code and the two standard streams of a command of the host, the second one empty here."""
        code, out = self.output(args, **options)
        return code, out, ""

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if args[:2] != ["docker", "compose"] or "-c" not in args:
            return 0, ""
        at = args.index("-c")
        request = self.request

        class Transport:
            def __init__(self, config: object) -> None:
                self.config = config

            def request(self, method: str, path: str, body: Any = None, **options: Any) -> tuple[int, Any]:
                return request(method, path, body)

        output = io.StringIO()
        config = SimpleNamespace(namespace="airbyte", release="airbyte")
        with (
            mock.patch("scripts.stack.groups_k3s.HttpsTransport", Transport),
            mock.patch("scripts.stack.groups_k3s.config_from_environment", return_value=config),
            mock.patch.object(sys, "argv", ["-c", *args[at + 2 :]]),
            contextlib.redirect_stdout(output),
        ):
            exec(compile(args[at + 1], "probe", "exec"), {"__name__": "probe"})  # noqa: S102 - the runner's own probe
        return self.exit_code, self.diagnostic + (output.getvalue() if self.reply is None else self.reply)


class AccessTarget(ProbeTarget):
    def __init__(self, statuses: dict[str, int], bare: Any = None) -> None:
        super().__init__()
        self.statuses, self.bare = statuses, bare
        self.sent: list[tuple[str, str]] = []
        self.refused_as: dict[str, tuple[str, str | None]] = {}

    def request(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        """A dry run answers as the request would: a list as the whole list of its kind, a 404 of a pod with the API's NotFound Status that names it,
        unless ``bare`` gives its 404 another body, and a refusal as the Status of reason Forbidden."""
        self.sent.append((method, path))
        status = self.statuses[ACCESS_REQUESTS[(method, re.sub(r"[?&]dryRun=All$", "", path))]]
        name = urlsplit(path).path.rsplit("/", 1)[-1]
        if status == 404 and method == "DELETE":
            return status, self.bare if self.bare is not None else Cluster.not_found("pods", name)
        if status == 200 and name in ("deployments", "pods"):
            kind, version = ("DeploymentList", "apps/v1") if name == "deployments" else ("PodList", "v1")
            return status, json.loads(raw_list(kind, version, []))
        if status == 403:
            return status, Cluster.failure(403, "Forbidden", *self.refused_object(method, path))
        return status, {"message": "synthetic text of the API"}

    def refused_object(self, method: str, path: str) -> tuple[str, str | None]:
        """The collection and the name (none for a collection) that the API's Forbidden Status of a request names: those of its path, unless ``refused_as``
        gives others for the request of that name."""
        parts = urlsplit(path).path.split("/")
        at = parts.index("namespaces") + 2
        found = (parts[at], parts[at + 1] if len(parts) > at + 1 else None)
        return self.refused_as.get(ACCESS_REQUESTS[(method, re.sub(r"[?&]dryRun=All$", "", path))], found)


def real_groups(runner: Any, target: Any, stack_class: str = "QuietStack") -> Any:
    """The runner's own view of the host over ``target``, with a run of its own."""
    folder = tempfile.TemporaryDirectory(prefix="group_real_")
    run = run_of(folder.name)
    stack = getattr(runner, stack_class)(target, run.record, run.log)
    found: list[Any] = []
    cleaner = runner.host_cleaner(run.registry, lambda: found[0])
    found.append(runner.HostGroups(stack, Path(target.compose_directory), Path(target.secrets_directory), run, cleaner))
    found[0].kept_folder, found[0].kept_run = folder, run
    return found[0]


def saved(groups: Any) -> str:
    """Everything that the run saves of what it read: the log, the observations and the command list."""
    return "\n".join(groups.log) + json.dumps([item.observed for item in groups.record.observations]) + "\n".join(groups.record.commands)


MARKER = "synthetic-marker-in-a-probe-reply-0123456789"
# The environment of the code location as its tracked definition sets it.
CODE_LOCATION_VARIABLES = tuple(
    yaml.safe_load((CODE_FOLDER.parents[1] / "compose" / "services" / "dagster_code_location.yml").read_text())["services"]["dagster_code_location"][
        "environment"
    ]
)
GOOD_ENVIRONMENT = "PATH=/usr/bin\n" + "".join(f"{name}=synthetic\n" for name in CODE_LOCATION_VARIABLES)


def always_on_services() -> tuple[str, ...]:
    """The services of the tracked Compose project that the deployed project's ``config --services`` lists on a host whose bucket check passed: those that
    no profile holds and those of the lake profile, which the deploy's profiles file turns on, but AIStor, which needs a licence."""
    compose = CODE_FOLDER.parents[1] / "compose"
    found: dict[str, Any] = {}
    for entry in yaml.safe_load((compose / "compose.yml").read_text())["include"]:
        found.update(yaml.safe_load((compose / entry).read_text())["services"])
    return tuple(sorted(name for name, definition in found.items() if list(definition.get("profiles") or []) in ([], [LAKE_PROFILE]) and name != "aistor"))


# The services of the deployed project, as a listing of its containers names them.
GROUP_SERVICES = always_on_services()


WHOLE_ID = "a" * 64
Reply = tuple[int, str, str]
# Headers of a list that the helpers write as the API never does.
NULL_HEADER, NO_HEADER = "a header that is null", "no header"


LOG_TIME = "2026-01-01T00:00:00.000000000Z"
# The log options that the deploy gives the Docker daemon (ansible/group_vars/all.yml), as a container's log configuration shows them.
LOG_CONFIG = {"max-file": "5", "max-size": "50m"}


def record(text: str, stream: str = "stdout", **fields: Any) -> str:
    """One record of a json-file log, as the Docker driver writes it; ``fields`` replace or add fields."""
    return json.dumps({"log": text, "stream": stream, "time": LOG_TIME, **fields}) + "\n"


class FakeContainer:
    """One container of the deployed project: the records of its current log file, what a read of the first ``size`` bytes of the file returns (``served``,
    which is shorter than the file when a read is cut), the files that the driver rotated (``rotated``, the newest first) and the log driver and its options.
    ``replaced`` is a file of the same size that the driver put in the current file's place after a rotation: a read through one open file sees the rotated
    file under its next name. ``gap`` is the number of a rotated file's name that a read found absent while the driver renamed the files: the read sees the
    files after it under their next names. A read during a rotation never sees the oldest file, which the driver removed. ``vanishes`` is the number of a
    rotated file that the driver removed after the read opened the file before it, as Docker's rotation begins, and ``grows`` the bytes that the driver adds
    to the current file while the read runs. ``removed_after`` is the number of a rotated file that the read read whole and that the driver removed before the
    read recorded the files again, as a rotation that began after the reads. A read that records the files before and after it (``STAT`` lines) sees each of
    these changes."""

    def __init__(
        self,
        service: str,
        *,
        one_off: bool = False,
        lines: tuple[str, ...] = ("a line of the logs\n",),
        file: str | None = None,
        served: str | None = None,
        size: int | None = None,
        driver: str = "json-file",
        log_path: str | None = None,
        rotated: tuple[str, ...] = (),
        replaced: str | None = None,
        log_config: dict[str, Any] | None = None,
        gap: int | None = None,
        vanishes: int | None = None,
        grows: int = 0,
        removed_after: int | None = None,
    ) -> None:
        self.service, self.one_off, self.driver = service, one_off, driver
        self.rotated, self.replaced, self.gap, self.vanishes, self.grows = rotated, replaced, gap, vanishes, grows
        self.removed_after = removed_after
        self.log_config = log_config if log_config is not None else LOG_CONFIG
        self.id = hashlib.sha256(f"{service}/{one_off}".encode()).hexdigest()
        self.file = file if file is not None else "".join(record(line) for line in lines)
        self.served = served if served is not None else self.file
        self.size = size if size is not None else len(self.file.encode())
        self.log_path = log_path or f"/var/lib/docker/containers/{self.id}/{self.id}-json.log"

    def retained(self) -> list[tuple[str, int, str]]:
        """The files that the driver keeps, in its order (the current one first), each as its device and inode, its size and what a read of it gives."""
        base = int(self.id[:6], 16)
        files = [
            (f"2049:{base}", self.size, self.served),
            *((f"2049:{base + number}", len(item.encode()), item) for number, item in enumerate(self.rotated, 1)),
        ]
        if self.replaced is not None:
            files.insert(1, files[0])
        return files

    def recorded(self, paths: list[str], *, after: bool) -> str:
        """The record of each of ``paths`` that the read writes before or after it: the identity and size of each file that is there, else absent."""
        base = int(self.id[:6], 16)
        found: list[tuple[str, int] | None] = [
            (f"2049:{base}", self.size),
            *((f"2049:{base + number}", len(item.encode())) for number, item in enumerate(self.rotated, 1)),
        ]
        if after and self.replaced is not None:
            found = [(f"2049:{base + 99}", len(self.replaced.encode())), *found]
        elif after and (self.vanishes is not None or self.gap is not None or self.removed_after is not None):
            found[next(number for number in (self.vanishes, self.gap, self.removed_after) if number is not None)] = None
        elif after and found[0] is not None:
            found[0] = (found[0][0], found[0][1] + self.grows)
        lines = []
        for number, path in enumerate(paths):
            entry = found[number] if number < len(found) else None
            lines.append(f"STAT {path} absent\n" if entry is None else f"STAT {path} {entry[0]} {entry[1]}\n")
        return "".join(lines)


class HostSimulator:
    """The deployed host as the group runner's reads see it, for the commands of this runner and of its earlier forms. Each tool answers with its exit code,
    standard output and standard error; ``diagnostics`` gives a standard error text by tool: ``config``, ``ps``, ``exec``, ``inspect`` and ``logs`` (the read of
    the log files). A read that the host's shell ends with a marker gets it when the command exited 0, but for the tools in ``unmarked``, whose reply was cut
    before it."""

    def __init__(
        self,
        *,
        containers: list[FakeContainer] | None = None,
        config_services: tuple[int, tuple[str, ...]] = (0, GROUP_SERVICES),
        inventory: Reply | None = None,
        config_reply: Reply | None = None,
        environment: Reply | None = None,
        configured: list[str] | None = None,
        sentinel_present: bool = True,
        in_environment: str = "",
        extra_environment: str = "",
        diagnostics: dict[str, str] | None = None,
        unmarked: frozenset[str] = frozenset(),
        driver_code: int = 0,
    ) -> None:
        self.unmarked, self.driver_code = unmarked, driver_code
        self.containers = containers if containers is not None else [FakeContainer(service) for service in GROUP_SERVICES]
        self.config_services, self.inventory, self.config_reply = config_services, inventory, config_reply
        self.environment, self.sentinel_present = environment, sentinel_present
        self.environment_text = GOOD_ENVIRONMENT + in_environment + extra_environment
        self.configured = configured if configured is not None else self.environment_text.split("\n")[:-1]
        self.diagnostics = diagnostics or {}

    def by_id(self, identifier: str) -> FakeContainer | None:
        return next((container for container in self.containers if container.id == identifier), None)

    def log_files(self, script: str) -> Reply:
        """The reply of the runner's read of the log files: for each named file that exists, its header and its bytes, and then the read's marker."""
        paths = re.findall(r"exec 3<(\S+) \|\| exit 3", script)
        found = next((container for container in self.containers if paths and container.log_path == paths[0]), None)
        files = found.retained() if found else []
        names = [name for number, name in enumerate(paths) if found is None or number not in (found.gap, found.vanishes)]
        out = "".join(f"FILE {name} {identity} {size}\n{body}" for name, (identity, size, body) in zip(names, files, strict=False))
        if found is not None and "STAT " in script:
            out = found.recorded(paths, after=False) + out + found.recorded(paths, after=True)
        marker = script.rsplit("echo ", 1)[1]
        return 0, out + f"{marker}\n", self.diagnostics.get("logs", "")

    def answer(self, words: list[str]) -> Reply | None:
        diagnostics = self.diagnostics
        if words[:2] == ["sh", "-c"] and "exec 3<" in words[2]:
            return self.log_files(words[2])
        if words[:2] == ["sh", "-c"] and " && echo " in words[2]:
            inner, _, marker = words[2].rpartition(" && echo ")
            tool = "config" if inner.endswith("config --services") else "ps"
            code, out, error = self.answer(shlex.split(inner)) or (127, "", "")
            return code, out + (f"{marker}\n" if code == 0 and tool not in self.unmarked else ""), error
        if words[:2] == ["docker", "compose"] and words[-2:] == ["config", "--services"]:
            return self.config_reply or (self.config_services[0], "".join(f"{name}\n" for name in self.config_services[1]), diagnostics.get("config", ""))
        if words[:2] == ["docker", "ps"] and "--format" in words and ".ID" in words[-1]:
            listing = "".join(f"{container.id} {container.service} {container.one_off}\n" for container in self.containers)
            return self.inventory or (0, listing, diagnostics.get("ps", ""))
        if words[:2] == ["docker", "ps"] and "--format" in words:
            return 0, "".join(f"{name}\n" for name in sorted({container.service for container in self.containers})), ""
        if words[:2] == ["docker", "ps"]:
            return 0, WHOLE_ID + "\n", ""
        if words[:2] == ["docker", "exec"]:
            code, out, error = self.environment or (0, self.environment_text, "")
            marker = words[-1].rsplit(" ", 1)[1] + "\n" if self.sentinel_present else ""
            return code, out + marker, error or diagnostics.get("exec", "")
        if words[:2] == ["docker", "inspect"]:
            inspected = self.by_id(words[-1])
            if "Config.Env" in words[3]:
                return 0, json.dumps(self.configured) + "\n", diagnostics.get("inspect", "")
            if inspected is None:
                return 0, "json-file\n", ""
            if self.driver_code and "LogPath" in words[3]:
                return self.driver_code, "", "Error: synthetic failure of the read"
            meta = f"{inspected.driver} {inspected.log_path}" if "LogPath" in words[3] else inspected.driver
            meta += f" {json.dumps(inspected.log_config)}" if "LogConfig.Config" in words[3] else ""
            return 0, meta + "\n", diagnostics.get("inspect", "")
        return None


class NoisyHost(AccessTarget):
    """A live host whose Compose commands and ``stat`` write a line that no record may keep: the code location's environment and logs hold such text."""

    def __init__(self, statuses: dict[str, int], *, noise_after_stat: str = "") -> None:
        super().__init__(statuses)
        self.noise_after_stat = noise_after_stat
        marker_log = tuple(f"DAGSTER_VARIABLE={MARKER}\n" for _ in range(1))
        containers = [FakeContainer(service, lines=marker_log) for service in GROUP_SERVICES]
        self.host = HostSimulator(containers=containers, extra_environment=f"DAGSTER_VARIABLE={MARKER}\n")

    def streams(self, args: list[str], **options: Any) -> tuple[int, str, str]:
        if reads_token_file(args):
            return 0, "400 10001\n" + self.noise_after_stat + "token-text\n", ""
        reply = self.host.answer(args)
        return reply if reply is not None else (0, "", "")

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        reply = self.host.answer(args)
        if reply is not None:
            return reply[0], reply[1] + reply[2]
        return super().run(args, **options)


@unittest.skipUnless(present("stack_groups"), ABSENT)
class HostOutputOfTheGroupRunner(unittest.TestCase):
    """No raw output of the live host reaches the run's log, its record or its command list."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def host(self, target: NoisyHost) -> Any:
        return real_groups(self.runner, target, "QuietStack")

    def test_no_output_of_the_access_case_or_of_a_group_command_is_kept(self) -> None:
        groups = self.host(NoisyHost(dict(CORRECT_ACCESS)))
        self.runner.k3s_access(groups)
        groups.in_container("python", "-m", "scripts.stack.groups", "down", "ingestion")
        self.assertTrue(MARKER not in saved(groups), "the saved text holds what it must not")
        self.assertTrue(observed(groups, "token file and token text"))

    def test_a_line_that_stat_or_ssh_writes_fails_the_token_case_and_is_not_kept(self) -> None:
        groups = self.host(NoisyHost(dict(CORRECT_ACCESS), noise_after_stat=f"ssh: {MARKER}\n"))
        self.runner.k3s_access(groups)
        self.assertFalse(observed(groups, "token file and token text"))
        self.assertTrue(MARKER not in saved(groups), "the saved text holds what it must not")

    def test_the_record_of_a_run_that_stopped_keeps_nothing_of_its_error(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_stopped_"))).resolve()
        remote = SimpleNamespace(compose_directory="/c", secrets_directory="/s", project="")
        with (
            mock.patch.object(self.runner, "ROOT", folder),
            mock.patch.object(self.runner, "recorded_state", lambda _root: ("no commit", "")),
            mock.patch.object(run_record, "ROOT", folder),
            mock.patch.object(host_target.HostTarget, "machine", return_value=None),
            mock.patch.object(self.runner, "GroupRemote", lambda _machine: remote),
            mock.patch.object(self.runner, "run_host", side_effect=RuntimeError(f"cannot read {MARKER}")),
            mock.patch.object(sys, "argv", ["stack_groups", "host"]),
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            self.assertEqual(1, self.runner.main())
        saved_files = [path for path in (folder / "runs").rglob("*") if path.is_file()]
        self.assertIn("record.json", [path.name for path in saved_files])
        for text in [path.read_text() for path in saved_files] + [out.getvalue(), err.getvalue()]:
            self.assertTrue(MARKER not in text, "the saved text holds what it must not")


class FailedRead(NoisyHost):
    """A live host where the read of the code location's environment (``env``) or of a log (``logs``) exits 1 and writes nothing."""

    def __init__(self, statuses: dict[str, int], word: str) -> None:
        super().__init__(statuses)
        self.word = word

    def failing(self, args: list[str]) -> bool:
        reads_logs = args[:2] == ["sh", "-c"] and "exec 3<" in args[2]
        return (self.word == "env" and args[:2] == ["docker", "exec"]) or (self.word == "logs" and reads_logs)

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        return (1, "") if self.failing(args) else super().run(args, **options)

    def streams(self, args: list[str], **options: Any) -> tuple[int, str, str]:
        return (1, "", "") if self.failing(args) else super().streams(args, **options)


@unittest.skipUnless(present("stack_groups"), ABSENT)
class FailedReadsOfTheGroupRunner(unittest.TestCase):
    """A read whose command did not exit 0 shows nothing, so a check that something is absent from it never passes."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def test_the_token_case_fails_when_the_environment_or_the_logs_cannot_be_read(self) -> None:
        for word in ("env", "logs"):
            with self.subTest(read=word):
                groups = real_groups(self.runner, FailedRead(dict(CORRECT_ACCESS), word), "QuietStack")
                self.runner.k3s_access(groups)
                self.assertFalse(observed(groups, "token file and token text"))

    def test_the_profiles_case_counts_a_list_of_services_only_when_it_exited_0_with_nothing_on_standard_error_and_names_the_always_on_stand_in(self) -> None:
        whole = WHOLE_PLAIN_LIST
        for label, plain, passes in (
            ("the whole list", (0, whole, ""), True),
            ("an empty list", (0, "", ""), False),
            ("the whole list cut before its last line break", (0, whole.removesuffix("\n"), ""), False),
            ("a list with a diagnostic", (0, whole, "error while reading the configuration: the list was cut\n"), False),
            ("an empty list with a diagnostic", (0, "", "the list was cut\n"), False),
            ("a list without the always-on stand-in", (0, "postgres\n", ""), False),
        ):
            with self.subTest(label):

                def streams(*arguments: str, plain: tuple[int, str, str] = plain) -> tuple[int, str, str]:
                    if arguments == self.runner.PLAIN_LIST:
                        return plain
                    if arguments[:1] == ("--profile",):
                        return 0, whole + "probe_worker\n", ""
                    return 0, "", ""

                def compose_run(*arguments: str, streams: Any = streams, **_options: Any) -> tuple[int, str]:
                    code, out, error = streams(*arguments)
                    return code, out + error

                groups: Any = SimpleNamespace(
                    stack=SimpleNamespace(compose_run=compose_run, compose_streams=streams),
                    record=group_record(),
                    compose_up=lambda _services, wait, *named, run=compose_run: run("up", "--detach", "--wait", "--wait-timeout", wait, *named),
                    status=lambda service: "running" if service == self.runner.SHARED else "absent",
                    service_lists=None,
                )
                self.runner.profiles(groups)
                self.assertEqual([passes], [item.passed for item in groups.record.observations])

    def test_the_profiles_case_fails_when_the_plain_list_of_services_cannot_be_read(self) -> None:
        for plain_code in (0, 1):
            with self.subTest(exit=plain_code):

                def compose_run(*arguments: str, plain_code: int = plain_code, **options: Any) -> tuple[int, str]:
                    if arguments == self.runner.PLAIN_LIST:
                        return plain_code, "" if plain_code else WHOLE_PLAIN_LIST
                    if arguments[:1] == ("--profile",):
                        return 0, WHOLE_PLAIN_LIST + "probe_worker\n"
                    return 0, ""

                groups: Any = SimpleNamespace(
                    stack=SimpleNamespace(compose_run=compose_run, compose_streams=lambda *arguments, compose_run=compose_run: (*compose_run(*arguments), "")),
                    record=group_record(),
                    compose_up=lambda _services, wait, *named, run=compose_run: run("up", "--detach", "--wait", "--wait-timeout", wait, *named),
                    status=lambda service: "running" if service == self.runner.SHARED else "absent",
                    service_lists=None,
                )
                self.runner.profiles(groups)
                self.assertEqual([plain_code == 0], [item.passed for item in groups.record.observations])


# The complete list of the services of the local run's project without a profile.
WHOLE_PLAIN_LIST = "".join(f"{name}\n" for name in ("postgres", "dagster_code_location", "dagster_daemon", "dagster_webserver", "probe_shared"))


@unittest.skipUnless(present("stack_groups"), ABSENT)
class AccessProbeReply(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def judged(self, **changes: Any) -> tuple[bool, str]:
        target = AccessTarget(dict(CORRECT_ACCESS))
        for name, value in changes.items():
            setattr(target, name, value)
        groups = real_groups(self.runner, target)
        self.runner.k3s_access(groups)
        return observed(groups, "service account reach"), saved(groups)

    def test_a_line_before_the_reply_fails_the_access_case_and_none_of_it_is_saved(self) -> None:
        self.assertEqual(True, self.judged()[0])
        passed, kept = self.judged(diagnostic=f"warning: {MARKER}\n")
        self.assertFalse(passed)
        self.assertTrue(MARKER not in kept, "the saved text holds what it must not")
        self.assertTrue("the reply was read: False" in kept, "the saved text does not hold the wanted observation")

    def test_a_whole_reply_of_a_probe_that_failed_is_not_believed(self) -> None:
        passed, kept = self.judged(exit_code=1)
        self.assertFalse(passed)
        self.assertTrue("the reply was read: False" in kept, "the saved text does not hold the wanted observation")
        self.assertTrue("probe exit code: 1" in kept, "the saved text does not hold the wanted observation")

    def test_a_reply_that_is_not_one_object_of_the_fixed_form_is_not_believed_or_saved(self) -> None:
        good = json.dumps(CORRECT_ACCESS)
        self.assertTrue(self.judged(reply=good + "\n")[0])
        replies = {
            "a name twice, first with a grant that must be refused": '{"read secrets": 200, ' + good[1:],
            "another name": json.dumps(CORRECT_ACCESS | {MARKER: 200}),
            "a name missing": json.dumps({name: status for name, status in CORRECT_ACCESS.items() if name != "read secrets"}),
            "text for a status": json.dumps(CORRECT_ACCESS | {"read secrets": MARKER}),
            "a line after it": good + f"\n{MARKER}",
            "two documents": good + good,
        }
        for name, reply in replies.items():
            with self.subTest(reply=name):
                passed, kept = self.judged(reply=reply)
                self.assertFalse(passed)
                self.assertTrue(MARKER not in kept, "the saved text holds what it must not")
                self.assertTrue("the reply was read: False" in kept, "the saved text does not hold the wanted observation")


@unittest.skipUnless(present("stack_groups"), ABSENT)
class GraphqlReplyOfTheGroupRunner(unittest.TestCase):
    def test_an_answer_of_the_web_server_that_names_a_key_twice_is_not_read(self) -> None:
        runner: Any = import_runner("stack_groups")
        answer = '{"data": {"runOrError": {"__typename": "Run", "runId": "run", "status": "FAILURE", "status": "SUCCESS", "startTime": 5.75, '
        answer += '"endTime": 6.75, "tags": []}}}'
        groups = real_groups(runner, SimpleNamespace(compose_directory="/c", secrets_directory="/s", project="", http=lambda *_arguments: (200, answer)))
        self.assertEqual({}, groups.run_facts("run"))
        self.assertIsNone(groups.finished("run"))


class StarterTarget(ProbeTarget):
    """The live host with the deployed host starter: a script in the code location gets the client of that starter, whose requests the starter's own code
    answers by the tracked limits file. Nothing of a group runs, and a start or a stop of a container is an error."""

    def __init__(self, folder: Path) -> None:
        super().__init__()
        self.requests, self.results = folder / "requests", folder / "results"
        (self.requests / start_requests.READY_FOLDER).mkdir(parents=True)
        self.results.mkdir()
        self.codes: list[str] = []
        self.has_client = True

    def serve(self, _seconds: float) -> None:
        settings = Settings(compose_directory=ROOT / "compose", project="synthetic")
        steps = host_starter.host_steps(lambda _line: None, self.requests.parent / "guard.lock")
        with (
            mock.patch("scripts.stack.groups.read_states", return_value={}),
            mock.patch("scripts.stack.groups.docker", side_effect=AssertionError("a container is stopped")),
            mock.patch.object(host_starter, "guarded_start", side_effect=AssertionError("a container is started")),
        ):
            self.codes += host_starter.run_once(self.requests, self.results, settings, steps)

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        client = start_requests.StarterClient(self.requests, self.results, pause=self.serve) if self.has_client else None
        with mock.patch.object(start_requests, "client_from_environment", lambda _environment: client):
            return super().run(args, **options)


@unittest.skipUnless(present("stack_groups"), ABSENT)
class StarterUnitCaseOfTheGroupRunner(unittest.TestCase):
    CASE = "deployed host starter"

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def judged(self, *, marks: Any = None, scale: Any = None, batch: Any = None, **changes: Any) -> tuple[bool, StarterTarget]:
        """The verdict of the case, where ``marks``, ``scale`` and ``batch`` answer the reads of the always-on containers, of the workloads and of the batch
        service before and after the requests."""
        target = StarterTarget(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="starter_unit_"))))
        for name, value in changes.items():
            setattr(target, name, value)
        groups = real_groups(self.runner, target)
        always_on, workloads, service = iter(marks or ("id running start",) * 2), iter(scale or ({"airbyte-server": "0"},) * 2), iter(batch or ("absent",) * 2)
        groups.marks = lambda services: dict.fromkeys(services, next(always_on))
        groups.scale_of_each_workload = lambda: next(workloads)
        groups.mark = lambda name: {"spark_records": next(service)}[name]
        self.runner.starter_unit(groups)
        self.assertEqual([self.CASE], [item.case for item in groups.record.observations])
        self.assertFalse(run_minimal.form_problem(groups.record))
        return observed(groups, self.CASE), target

    def test_the_code_location_s_own_client_gets_both_answers_of_the_starter_which_starts_and_stops_nothing(self) -> None:
        passed, target = self.judged()
        self.assertEqual((True, ["done", "spark_group"]), (passed, target.codes))

    def test_any_other_answer_or_state_fails_the_case(self) -> None:
        stop, start = self.runner.STARTER_ANSWERS
        good = {stop: "done", start: "spark_group"}
        up, other = "id running start", "id2 running start"
        cases: tuple[tuple[str, dict[str, Any]], ...] = (
            ("a stop that was not done", {"reply": json.dumps({**good, stop: "stop"})}),
            ("a start that was done", {"reply": json.dumps({**good, start: "done"})}),
            ("a start that failed for another cause", {"reply": json.dumps({**good, start: "failed"})}),
            ("an answer that is missing", {"reply": json.dumps({stop: "done"})}),
            ("a client that got no answer", {"exit_code": 1}),
            ("a code location with no starter", {"has_client": False}),
            ("an always-on container that is another one", {"marks": (up, other)}),
            ("always-on containers that are not read", {"marks": ("unreadable", "unreadable")}),
            ("a workload that was scaled", {"scale": ({"airbyte-server": "0"}, {"airbyte-server": "1"})}),
            ("workloads that are not read", {"scale": (None, None)}),
            ("a batch service that was started", {"batch": ("absent", up)}),
            ("a batch service that is not read", {"batch": ("unreadable", "unreadable")}),
        )
        for label, changes in cases:
            with self.subTest(label):
                self.assertFalse(self.judged(**changes)[0])


POLICY = "dagster-groups-ended-job-pods-only"
REFUSAL = f"pods \"x\" is forbidden: ValidatingAdmissionPolicy '{POLICY}' with binding '{POLICY}' denied request: only ended job pods"


class PolicyHost(JobPodHost):
    """The host with the probes of the admission policy case. The group account's deletions answer as the switches say, by what each probe is: with or without
    the job label, and still running or ended. Only the ended probe with the label may go."""

    def __init__(
        self,
        *,
        running: tuple[int, str] = (403, REFUSAL),
        running_job: tuple[int, str] = (403, REFUSAL),
        ended_other: tuple[int, str] = (403, REFUSAL),
        ended: int = 200,
        present: bool = True,
        **options: Any,
    ) -> None:
        super().__init__(**options)
        # By (has the job label, still runs).
        self.answers = {(False, True): running, (True, True): running_job, (False, False): ended_other, (True, False): (ended, "")}
        self.present = present
        self.asked: list[str] = []
        # What happens in the cluster right before the probe runs.
        self.before_probe: Any = lambda: None
        self.kinds: dict[str, tuple[bool, bool]] = {}

    def kubectl(self, *arguments: str, **kwargs: Any) -> tuple[int, str]:
        if arguments[0] == "get" and arguments[1].startswith("validatingadmissionpolicy"):
            return (0, "found\n") if self.present else (1, "")
        if arguments[0] == "run":
            self.kinds[arguments[1]] = ("airbyte=job-pod" in arguments[arguments.index("--labels") + 1].split(","), "sleep" in arguments)
        return super().kubectl(*arguments, **kwargs)


class PolicyTarget(ProbeTarget):
    """The SSH target of the policy case: ``kubectl`` is the stand-in host's, and a deletion that the probe sends answers as the host's switches say."""

    def __init__(self, host: PolicyHost) -> None:
        super().__init__()
        self.host = host
        # What the API answers to an allowed deletion in place of the deleted pod.
        self.deleted_answer: dict[str, Any] | None = None

    def streams(self, args: list[str], **options: Any) -> tuple[int, str, str]:
        """A read of the free check of a probe pod's name goes to the stand-in host's reads (``Host.cluster_apart``)."""
        if args[:4] == ["k3s", "kubectl", "get", "pod"] or (args[:4] == ["k3s", "kubectl", "get", "--raw"] and "fieldSelector=" in args[4]):
            return self.host.cluster_apart(args[2:])
        return super().streams(args, **options)

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if args[:2] == ["docker", "compose"] and "-c" in args:
            self.host.before_probe()
        if args[:2] == ["k3s", "kubectl"]:
            return self.host.kubectl(*args[2:])
        if args[:2] == ["sh", "-c"]:
            # The proof of a create reads kubectl's standard output alone, and the cleaner reads its two streams apart.
            words = shlex.split(args[2].removesuffix(" 2>/dev/null"))
            if words[:2] != ["k3s", "kubectl"]:
                raise AssertionError("the stand-in host runs kubectl commands only")
            if words[2:3] == ["run"] and not args[2].endswith(" 2>/dev/null"):
                raise AssertionError("a reply that a proof reads is kubectl's standard output alone")
            return self.host.kubectl_out(*words[2:])
        return super().run(args, **options)

    def request(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        name = path.rsplit("/", 1)[-1]
        if method != "DELETE" or path != f"/api/v1/namespaces/airbyte/pods/{name}":
            raise AssertionError("the probe sends one deletion of a named pod of Airbyte's namespace")
        self.host.asked.append(name)
        # The API server checks the UID precondition before the admission policy.
        wanted = ((body or {}).get("preconditions") or {}).get("uid")
        if name not in self.host.pods:
            return 404, Cluster.not_found("pods", name)
        if wanted is not None and wanted != self.host.created[name]["metadata"]["uid"]:
            return 409, Cluster.failure(409, "Conflict", "pods", name)
        status, message = self.host.answers[self.host.kinds[name]]
        if status in (200, 202):
            self.host.pods.pop(name, None)
            return status, self.deleted_answer or {"kind": "Pod", "apiVersion": "v1", "metadata": {"name": name, "namespace": "airbyte", "uid": wanted}}
        return status, Cluster.failure(status, "Forbidden", "pods", name) | {"message": message}


@unittest.skipUnless(present("stack_groups"), ABSENT)
class JobPodPolicyCaseOfTheGroupRunner(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def run_case(self, host: PolicyHost, **changes: Any) -> list[str]:
        target = PolicyTarget(host)
        for name, value in changes.items():
            setattr(target, name, value)
        self.groups = real_groups(self.runner, target)
        self.runner.k3s_job_pod_policy(self.groups)
        return [item.case for item in self.groups.record.observations if not item.passed]

    def test_the_case_passes_when_only_the_ended_job_pod_may_go_and_each_of_the_four_probes_is_asked_about_and_removed(self) -> None:
        host = PolicyHost()
        self.assertEqual([], self.run_case(host))
        self.assertEqual({}, host.pods)
        self.assertEqual({(False, True), (True, True), (False, False), (True, False)}, {host.kinds[name] for name in host.asked})
        self.assertEqual(4, len(set(host.asked)))
        self.assertEqual(4, len(host.asked))
        self.assertEqual(POLICY, self.runner.POLICY_NAME)

    def test_a_pod_that_took_a_probes_name_before_the_policy_probe_stays_and_the_case_fails(self) -> None:
        for base in (self.runner.ENDED_PROBE, self.runner.RUNNING_PROBE):
            with self.subTest(replaced=base):
                host = PolicyHost()
                name = probe_name(base)
                other = str(uuid.uuid4())

                def replace(host: PolicyHost = host, name: str = name, other: str = other) -> None:
                    host.created[name] = {**host.created[name], "metadata": {**host.created[name]["metadata"], "uid": other}}

                host.before_probe = replace
                failed = self.run_case(host)
                self.assertIn(name, host.pods, "the pod that took the name is still there")
                self.assertEqual(other, host.created[name]["metadata"]["uid"])
                own = "job pod policy allows an ended job pod" if base == self.runner.ENDED_PROBE else self.runner.REFUSED_PROBES[0][1]
                self.assertIn(own, failed)

    def test_a_probe_pod_that_another_pod_replaced_after_the_probe_does_not_count_as_staying(self) -> None:
        host = PolicyHost()
        name = probe_name(self.runner.RUNNING_PROBE)

        def replace() -> None:
            host.created[name] = {**host.created[name], "metadata": {**host.created[name]["metadata"], "uid": str(uuid.uuid4())}}

        # The listings are, in order: the one that shows the probes ready, the one after the probe and the one that follows the teardown.
        host.at_listing = {2: replace}
        self.assertIn(self.runner.REFUSED_PROBES[0][1], self.run_case(host))

    def test_the_case_fails_for_a_refusal_that_is_not_the_policys_a_running_pod_deleted_an_ended_pod_refused_or_no_policy(self) -> None:
        faults: dict[str, dict[str, Any]] = {
            "refused by the role": {"running": (403, 'pods "x" is forbidden: User cannot delete resource "pods"')},
            "running pod deleted": {"running": (200, "")},
            "running pod gone without refusal": {"running": (404, "")},
            "ended pod refused": {"ended": 403},
            "running job pod deleted": {"running_job": (200, "")},
            "running job pod refused by the role": {"running_job": (403, 'pods "x" is forbidden: User cannot delete resource "pods"')},
            "ended pod without the label deleted": {"ended_other": (200, "")},
            "ended pod without the label refused by the role": {"ended_other": (403, 'pods "x" is forbidden: User cannot delete resource "pods"')},
            "refused by another admission policy": {"running": (403, "ValidatingAdmissionPolicy 'another-policy' denied request")},
            "refused by a policy whose name only starts with the policy's name": {"running": (403, REFUSAL.replace(f"'{POLICY}'", f"'{POLICY}-shadow'"))},
            "refused with the policy's name and no admission policy": {"running": (403, f"webhook denied the request: {POLICY}")},
            "no policy": {"present": False},
            "teardown fails": {"delete_code": 1},
        }
        for name, options in faults.items():
            with self.subTest(fault=name):
                self.assertTrue(self.run_case(PolicyHost(**options)))

    def test_each_deletion_of_a_cases_own_removal_of_its_probe_pods_is_a_line_of_the_teardown_journal(self) -> None:
        step = run_minimal.REMOVAL_STEPS["pod"]
        runs: tuple[tuple[dict[str, Any], list[bool]], ...] = (({}, [True, True, True, True]), ({"delete_code": 1}, [False, False, False, True]))
        for options, held in runs:
            with self.subTest(**options):
                self.run_case(PolicyHost(**options))
                lines = [(ok, check) for name, ok, check in self.groups.kept_run.journal.read() if name == step]
                # The probe's own allowed deletion took the ended job pod: nothing of its name is left, which holds.
                self.assertEqual(held, sorted(ok for ok, _ in lines))
                self.assertEqual({False}, {check for _, check in lines})

    def test_the_text_of_a_denial_is_never_saved(self) -> None:
        message = f"{REFUSAL}: {MARKER}"
        for status in (403, 500):
            with self.subTest(status=status):
                failed = self.run_case(PolicyHost(running=(status, message)))
                self.assertEqual(status != 403, bool(failed))
                self.assertTrue(MARKER not in saved(self.groups), "the saved text holds what it must not")
                self.assertTrue("only ended job pods" not in saved(self.groups), "the saved text holds what it must not")
                self.assertTrue(
                    f"the answer is 403: {status == 403}, the refusal names the policy: True" in saved(self.groups),
                    "the saved text does not hold the wanted observation",
                )

    def test_a_line_before_the_reply_fails_the_policy_case_and_none_of_it_is_saved(self) -> None:
        failed = self.run_case(PolicyHost(), diagnostic=f"warning: {MARKER}\n")
        self.assertEqual({*(case for _, case, _ in self.runner.REFUSED_PROBES), "job pod policy allows an ended job pod"}, set(failed))
        self.assertTrue(MARKER not in saved(self.groups), "the saved text holds what it must not")
        self.assertTrue("the reply was read: False" in saved(self.groups), "the saved text does not hold the wanted observation")

    def policy_reply(self) -> dict[str, Any]:
        """The reply of a correct cluster in the probe's fixed form."""
        refused = {probe_name(probe): {"status": 403, "policy": True} for probe, _, _ in self.runner.REFUSED_PROBES}
        return refused | {probe_name(self.runner.ENDED_PROBE): {"status": 200, "policy": False}}

    def test_a_policy_reply_that_is_not_one_object_of_the_fixed_form_is_not_believed(self) -> None:
        correct = self.policy_reply()
        good = json.dumps(correct)
        running = probe_name(self.runner.RUNNING_PROBE)

        class Replaced(PolicyTarget):
            """The probe's output is replaced, and the ended job pod is gone afterwards, as after its allowed deletion."""

            def run(self, args: list[str], **options: Any) -> tuple[int, str]:
                if args[:2] == ["docker", "compose"]:
                    self.host.pods.pop(probe_name("probe-policy-ended"), None)
                    return 0, self.reply or ""
                return super().run(args, **options)

        def judge(reply: str) -> list[str]:
            target = Replaced(PolicyHost())
            target.reply = reply
            self.groups = real_groups(self.runner, target)
            self.runner.k3s_job_pod_policy(self.groups)
            return [item.case for item in self.groups.record.observations if not item.passed]

        self.assertEqual([], judge(good + "\n"))
        replies = {
            "a probe named twice": "{" + f'"{running}": ' + json.dumps({"status": 200, "policy": False}) + ", " + good[1:],
            "a flag named twice": good.replace('"policy": true', '"policy": false, "policy": true', 1),
            "another probe": json.dumps(correct | {MARKER: {"status": 403, "policy": True}}),
            "a probe missing": json.dumps({name: value for name, value in correct.items() if name != running}),
            "another key": json.dumps(correct | {running: {"status": 403, "policy": True, "message": MARKER}}),
            "text for a status": json.dumps(correct | {running: {"status": MARKER, "policy": True}}),
            "a status of no HTTP form": json.dumps(correct | {running: {"status": 10**9, "policy": True}}),
            "text for the flag": json.dumps(correct | {running: {"status": 403, "policy": MARKER}}),
            "text for an answer": json.dumps(correct | {running: MARKER}),
            "two documents": good + good,
        }
        for name, reply in replies.items():
            with self.subTest(reply=name):
                self.assertEqual(4, len(judge(reply)), "every refusal and the allowed deletion fail on an unread reply")
                self.assertTrue(MARKER not in saved(self.groups), "the saved text holds what it must not")

    def test_the_probe_deletes_each_pod_as_the_group_account_and_reports_the_status_and_a_flag_and_no_text(self) -> None:
        sent: list[str] = []
        bodies: list[Any] = []
        answers = {
            "one": (403, Cluster.failure(403, "Forbidden", "pods", "one") | {"message": REFUSAL}),
            "two": (200, {"kind": "Pod", "apiVersion": "v1", "metadata": {"name": "two", "namespace": "airbyte", "uid": "uid-of-two"}}),
            "three": (403, Cluster.failure(403, "Forbidden", "pods", "three") | {"message": f"ValidatingAdmissionPolicy 'another' denied: {MARKER}"}),
            "four": (403, Cluster.failure(403, "Forbidden", "pods", "four") | {"message": f"denied: {POLICY}"}),
        }

        class Target(ProbeTarget):
            def request(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
                sent.append(f"{method} {path}")
                bodies.append(body)
                return answers[path.rsplit("/", 1)[-1]]

        words = [f"{name}=uid-of-{name}" for name in answers]
        _, output = Target().run(["docker", "compose", "exec", "-T", "code", "python", "-c", self.runner.POLICY_PROBE, *words])
        self.assertEqual([f"DELETE /api/v1/namespaces/airbyte/pods/{name}" for name in answers], sent)
        self.assertEqual([{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": f"uid-of-{name}"}} for name in answers], bodies)
        self.assertEqual(
            {"one": {"status": 403, "policy": True}, "two": {"status": 200, "policy": False}}
            | {name: {"status": 403, "policy": False} for name in ("three", "four")},
            json.loads(output),
        )


class HostOfAWholeRun(JobPodHost):
    """The stand-in host that ``main`` builds its view of the live host from: it takes the run's own record, registry, journal and cleaner."""

    def __init__(self, run: run_minimal.MinimalRun, cleaner: run_registry.Cleaner, **options: Any) -> None:
        super().__init__(**options)
        self.record, self.registry, self.cleaner = run.record, run.registry, cleaner
        self.case_steps = run_minimal.Teardown(run)
        self.stack = SimpleNamespace(
            target=self.stack.target,
            compose_run=lambda *words, **_: (0, "127.0.0.1:3000\n") if words[0] == "port" else self.compose_run(*words),
            wait_for=self.stack.wait_for,
            health=lambda _service: "healthy",
            port=0,
        )


def main_on_the_host(test: unittest.TestCase, runner: Any, make: Any, *arguments: str) -> tuple[int, dict[str, Any], Any]:
    """``main`` of the host mode, with ``make`` in the place of the runner's view of the host. Give the exit code, the saved record and that view."""
    folder = Path(test.enterContext(tempfile.TemporaryDirectory(prefix="group_main_"))).resolve()
    remote = SimpleNamespace(compose_directory="/c", secrets_directory="/s", project="")
    views: list[Any] = []

    def view(_stack: Any, _compose: Path, _secrets: Path, run: run_minimal.MinimalRun, cleaner: run_registry.Cleaner) -> Any:
        views.append(make(run, cleaner))
        return views[-1]

    with (
        mock.patch.object(runner, "ROOT", folder),
        mock.patch.object(runner, "recorded_state", lambda _root: ("no commit", "")),
        mock.patch.object(run_record, "ROOT", folder),
        mock.patch.object(host_target.HostTarget, "machine", return_value=None),
        mock.patch.object(runner, "GroupRemote", lambda _machine: remote),
        mock.patch.object(runner, "HostGroups", view),
        mock.patch.object(sys, "argv", ["stack_groups", "host", *arguments]),
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(io.StringIO()),
    ):
        code = runner.main()
    (path,) = (folder / "runs").glob("*/record.json")
    return code, json.loads(path.read_text()), views[0]


FLAGGED = ("--start-and-stop-group", "ingestion")


class HostWhoseJobsLeaveTheGroupUp(HostOfAWholeRun):
    """A host where each job leaves Airbyte up, as a job that fails or whose pod keeps running does. The stop that follows the last job exits ``final_code``
    and, with ``stays``, scales nothing down; with ``unreadable`` the workloads cannot be read after it. With ``confirms`` each job's own tag names every
    workload of the group as left running, whatever else it ended in; without it a job that ends in failure says that what it left is unknown, and the run
    stops nothing after it."""

    def __init__(
        self,
        run: run_minimal.MinimalRun,
        cleaner: run_registry.Cleaner,
        *,
        final_code: int = 0,
        stays: bool = False,
        unreadable: bool = False,
        confirms: bool = False,
    ):
        super().__init__(run, cleaner)
        self.confirms = confirms
        self.final_code, self.stays, self.jobs, self.pod_creates = final_code, stays, 0, 0
        self.unreadable = False
        self.unreadable_after = unreadable

    def run_job(self, group: str, *, fail: bool = False, resource: dict[str, Any] | None = None) -> tuple[str, str, dict[str, str], str]:
        self.jobs += 1
        run_id, status, tags, events = super().run_job(group, fail=fail, resource=resource)
        self.scale = dict.fromkeys(WORKLOADS, "1")
        # The job's own tag says what it left running: every workload of the group, unless the job's tag already says that what it left is unknown.
        said = tags.get(f"{KEY}/left_running", "unknown")
        left = ",".join(sorted(ingestion_members())) if self.confirms or said == "none" else said
        return run_id, status, {**tags, f"{KEY}/left_running": left}, events

    def kubectl(self, *arguments: str, **kwargs: Any) -> tuple[int, str]:
        self.pod_creates += arguments[:1] == ("run",)
        return super().kubectl(*arguments, **kwargs)

    def in_container(self, *arguments: str, available: int | None = None, **kwargs: Any) -> tuple[int, Any]:
        if verb_of(arguments) == "down" and self.jobs >= 2:
            self.commands.append("down")
            self.unreadable = self.unreadable_after
            # The stop's reply as the result table ends it: the row of a stop, or the row of the status that it was given.
            row = results.line("groups_down_stopped" if self.final_code == 0 else results.BY_STATUS.get(self.final_code, results.UNLISTED))
            if self.stays:
                return self.final_code, streams("", row)
            self.scale = dict.fromkeys(WORKLOADS, "0")
            return self.final_code, streams("", row)
        return super().in_container(*arguments, available=available, **kwargs)


class HostWhoseOwnStartIsAnswered(HostOfAWholeRun):
    """A host that the run finds with every workload at zero and nothing in its ledger. ``answer`` is the whole reply of the group start that the run sends
    itself, None for the reply of a start that did what it was asked. With ``leaves_up`` the job of the long sync pod leaves Airbyte up. ``stops`` holds the
    names of each stop that the run sent."""

    def __init__(self, run: run_minimal.MinimalRun, cleaner: run_registry.Cleaner, *, answer: tuple[int, str] | None = None, leaves_up: bool = False) -> None:
        super().__init__(run, cleaner)
        self.ledger = inherited_workloads.StartLedger()
        self.scale = dict.fromkeys(WORKLOADS, "0")
        self.answer, self.leaves_up = answer, leaves_up
        self.stops: list[list[str]] = []

    def run_job(self, group: str, *, fail: bool = False, resource: dict[str, Any] | None = None) -> tuple[str, str, dict[str, str], str]:
        reply = super().run_job(group, fail=fail, resource=resource)
        if self.leaves_up and (resource or {}).get("stop_deadline_seconds") == 30:
            self.scale = dict.fromkeys(WORKLOADS, "1")
        return reply

    def in_container(self, *arguments: str, available: int | None = None, **kwargs: Any) -> tuple[int, Any]:
        if "down" in arguments:
            self.stops.append([name for word, name in zip(arguments, arguments[1:], strict=False) if word == "--only"])
        code, reply = super().in_container(*arguments, available=available, **kwargs)
        return (self.answer[0], streams("", self.answer[1])) if "up" in arguments and self.answer is not None else (code, reply)


class HostWhoseLaunchBreaksOff(HostOfAWholeRun):
    """A host where the answer of the first launch names a job that waits in the queue, and an error ends the cases right after it. With ``ends`` a cancel ends
    the job, else it is accepted and the job never ends."""

    def __init__(self, run: run_minimal.MinimalRun, cleaner: run_registry.Cleaner, *, ends: bool) -> None:
        super().__init__(run, cleaner)
        self.ends, self.queued = ends, "QUEUED"

    def run_job(self, group: str, *, fail: bool = False, resource: dict[str, Any] | None = None) -> tuple[str, str, dict[str, str], str]:
        self.outstanding["synthetic"] = import_runner("stack_groups").LaunchedJob("synthetic", self.ledger.serial, "other", "queued_run")
        raise OSError("synthetic")

    def run_facts(self, run_id: str) -> dict[str, Any]:
        tags = [{"key": import_runner("stack_groups").LAUNCH_TAG, "value": "synthetic"}]
        # The start and the end that Dagster answers for a run that was canceled in its queue: the time of the cancel.
        ended = 5.75 if self.queued == "CANCELED" else None
        return {"status": self.queued, "startTime": ended, "endTime": ended, "tags": tags}

    def never_started(self, run_id: str) -> bool:
        return self.queued == "CANCELED"

    def finished(self, run_id: str) -> str | None:
        found: str | None = RUNNER_VIEW.finished(self, run_id)
        return found

    def terminate(self, run_id: str) -> bool:
        self.commands.append(f"cancel {run_id}")
        self.queued = "CANCELED" if self.ends else "CANCELING"
        return True


@unittest.skipUnless(present("stack_groups"), ABSENT)
class WholeHostRunsOfTheGroupRunner(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def test_a_job_that_an_error_leaves_in_the_queue_is_canceled_by_the_teardown_and_named_when_no_read_shows_its_end(self) -> None:
        step, append = self.runner.JOB_ENDED["other"], run_registry.Journal.append

        def full(self_: Any, name: str, ok: bool, check: bool = False) -> None:
            if run_save.STOPS[0].finalizing:
                raise OSError("the disk is full")
            append(self_, name, ok, check=check)

        for ends, journal in ((True, append), (False, append), (True, full), (False, full)):
            with self.subTest(ends=ends, journal_taken=journal is append), mock.patch.object(run_registry.Journal, "append", journal):
                code, record, host = main_on_the_host(
                    self, self.runner, lambda run, cleaner, ends=ends: HostWhoseLaunchBreaksOff(run, cleaner, ends=ends), "k3s_group", *FLAGGED
                )
                self.assertEqual(("fail", 1), (record["outcome"], code))
                self.assertEqual("cancel queued_run", host.commands[-1])
                self.assertEqual(1, host.commands.count("cancel queued_run"))
                self.assertEqual([ends] if journal is append or not ends else [], [item["passed"] for item in record["observations"] if item["case"] == step])
                # A job that ended before it ever started owes nothing, so no workload is named for it.
                self.assertEqual([] if ends else sorted(ingestion_members()), host.unconfirmed())

    def test_the_last_stop_of_the_ingestion_group_that_a_confirmed_job_owes_must_exit_0_and_a_read_must_show_every_workload_at_zero(self) -> None:
        """The stop is owed only for what a job's complete tags name. The sync pod cases end the run in failure of their own in this host (a job that
        names the group as left running is not one that left it unknown), so the verdict is the one step of the stop."""
        runs: tuple[tuple[dict[str, Any], bool], ...] = (
            ({}, True),
            ({"final_code": 125, "stays": True}, False),
            ({"final_code": 125}, False),
            ({"stays": True}, False),
            ({"unreadable": True}, False),
        )
        for options, holds in runs:
            with self.subTest(**options):
                code, record, host = main_on_the_host(
                    self, self.runner, lambda run, cleaner, o=options: HostWhoseJobsLeaveTheGroupUp(run, cleaner, confirms=True, **o), "k3s_job_pod", *FLAGGED
                )
                failed = [item["case"] for item in record["observations"] if not item["passed"]]
                self.assertEqual(("fail", 1, "down"), (record["outcome"], code, host.commands[-1]), failed)
                self.assertEqual(not holds, getattr(self.runner, "FINAL_STOP", None) in failed)
                self.assertEqual([], host.unconfirmed())

    def test_the_planned_timeout_of_a_sync_pod_passes_its_case_and_ends_the_whole_run_inconclusive_with_every_workload_named(self) -> None:
        """Round 7, finding 2 (round 6, finding 4 reversed): the job's tags said ``unknown`` with nothing named, and every controller was at zero after the
        cleanup. The case passes its own checks, but the run saves no clean pass: the eight workloads are named as steps of the teardown that never hold."""
        code, record, host = main_on_the_host(self, self.runner, lambda run, cleaner: HostOfAWholeRun(run, cleaner), "k3s_job_pod", *FLAGGED)
        failed = [item["case"] for item in record["observations"] if not item["passed"]]
        # The case itself passes: what fails is the teardown, one step for each workload that is named and the read-back that the cleanup is clean.
        self.assertEqual(sorted([*(self.runner.UNCONFIRMED_STEPS[name] for name in ingestion_members()), run_minimal.READ_BACK]), sorted(failed))
        self.assertEqual((("fail", 1), sorted(ingestion_members())), ((record["outcome"], code), host.unconfirmed()))
        self.assertEqual({"0"}, set(host.scale.values()))

    def test_a_whole_run_passes_after_the_planned_timeout_only_when_the_next_cases_own_start_confirms_every_workload_from_zero(self) -> None:
        """The live run of Dec 28 2026: no confirmed start followed the job of the long sync pod, so its eight unknown names failed every whole run, and the
        case of the ended job pods had no start of the run to stop. What clears the names is a start's own report. A start that refuses, that is lost or that
        could not confirm a workload leaves it named and never stopped."""
        everything = sorted(ingestion_members())
        others = [name for name in everything if name != "airbyte_cron"]
        refused = rows_reply("groups_start_refused_live")
        partly = rows_reply("groups_up_started", scaled=others, unconfirmed=("airbyte_cron",))
        late = rows_reply("k3s_not_ready", scaled=everything)
        # The names of each stop that the run sends, and the workloads that are left named.
        runs: tuple[tuple[str, dict[str, Any], list[list[str]], list[str]], ...] = (
            ("the start confirms every workload", {}, [everything, everything], []),
            ("a workload is still up and the start refuses", {"answer": (refused[0], refused[2]), "leaves_up": True}, [], everything),
            ("one scale is not confirmed", {"answer": (partly[0], partly[2])}, [others], ["airbyte_cron"]),
            ("the reply of the start is lost", {"answer": (255, "")}, [], everything),
            ("the start fails after it scaled every workload", {"answer": (late[0], late[2])}, [everything], []),
        )
        for label, options, stops, named in runs:
            with self.subTest(start=label):
                code, record, host = main_on_the_host(
                    self,
                    self.runner,
                    lambda run, cleaner, o=options: HostWhoseOwnStartIsAnswered(run, cleaner, **o),
                    "k3s_job_pod,k3s_job_pod_cleanup",
                    *FLAGGED,
                )
                failed = [item["case"] for item in record["observations"] if not item["passed"]]
                self.assertEqual((("fail", 1) if options else ("pass", 0)), (record["outcome"], code), failed)
                self.assertEqual((stops, named), (host.stops, host.unconfirmed()))
                self.assertEqual(bool(options), JobPodCasesOfTheGroupRunner.OWN_START_CASE in failed)
                self.assertEqual(
                    sorted(self.runner.UNCONFIRMED_STEPS[name] for name in named), sorted(set(failed) & set(self.runner.UNCONFIRMED_STEPS.values()))
                )
                if options.get("leaves_up"):
                    self.assertEqual({"1"}, set(host.scale.values()), "what the run did not start is left running")

    def test_a_job_that_ends_in_an_unknown_result_is_followed_by_no_stop_and_leaves_every_workload_of_the_group_named(self) -> None:
        """Round 5, finding 6: after a job whose tags say that what it left is unknown, the run stops nothing. The workloads are left as the job left them and
        the cleanup is inconclusive with each named, and no step of the stop is owed."""
        code, record, host = main_on_the_host(self, self.runner, lambda run, cleaner: HostWhoseJobsLeaveTheGroupUp(run, cleaner), "k3s_job_pod", *FLAGGED)
        failed = [item["case"] for item in record["observations"] if not item["passed"]]
        self.assertEqual(
            (("fail", 1), "down", {"1"}), ((record["outcome"], code), host.commands[-1], set(host.scale.values())), "nothing is stopped after the job"
        )
        self.assertEqual(sorted(ingestion_members()), host.unconfirmed())
        self.assertEqual(
            sorted(self.runner.UNCONFIRMED_STEPS[name] for name in ingestion_members()),
            sorted(item for item in failed if item in self.runner.UNCONFIRMED_STEPS.values()),
        )
        self.assertNotIn(self.runner.FINAL_STOP, failed)

    def test_the_names_of_the_unconfirmed_workloads_are_in_the_final_record_when_the_teardown_journal_cannot_take_a_line(self) -> None:
        """Round 6, finding 6: the names of the workloads left running were written as lines of the teardown journal, and the final record took them from
        there, so a journal that could not take a line left the record without a name. The record itself holds the names that the journal does not."""
        append = run_registry.Journal.append

        def journal(self_: Any, name: str, ok: bool, check: bool = False) -> None:
            if run_save.STOPS[0].finalizing:
                raise OSError("the disk is full")
            append(self_, name, ok, check=check)

        with mock.patch.object(run_registry.Journal, "append", journal):
            code, record, host = main_on_the_host(self, self.runner, lambda run, cleaner: HostWhoseJobsLeaveTheGroupUp(run, cleaner), "k3s_job_pod", *FLAGGED)
        failed = [item["case"] for item in record["observations"] if not item["passed"]]
        self.assertEqual(sorted(ingestion_members()), host.unconfirmed())
        self.assertEqual(
            sorted(self.runner.UNCONFIRMED_STEPS[name] for name in ingestion_members()),
            sorted(item for item in failed if item in self.runner.UNCONFIRMED_STEPS.values()),
            "each workload that is left running unconfirmed is named once in the record",
        )
        self.assertIn(run_minimal.JOURNAL_STEP, failed)
        self.assertEqual((("fail", 1)), (record["outcome"], code))

    def test_a_run_whose_journal_failed_in_a_case_admits_no_further_pod_or_job_and_still_removes_what_it_made_and_stops_the_group(self) -> None:
        step, append = run_minimal.REMOVAL_STEPS["pod"], run_registry.Journal.append
        written: list[str] = []

        def journal(self_: Any, name: str, ok: bool, check: bool = False) -> None:
            if name == step and not written and not run_save.STOPS[0].finalizing:
                written.append(name)
                raise OSError("the disk is full")
            append(self_, name, ok, check=check)

        with mock.patch.object(run_registry.Journal, "append", journal):
            code, record, host = main_on_the_host(self, self.runner, lambda run, cleaner: HostWhoseJobsLeaveTheGroupUp(run, cleaner), "k3s_job_pod", *FLAGGED)
        self.assertEqual([step], written, "the first write of a case's removal failed")
        self.assertEqual((1, 1), (host.jobs, host.pod_creates), "the second sync pod and its job are never started")
        self.assertEqual({}, host.pods, "the pod that the run made is removed all the same")
        self.assertEqual((("fail", 1), "down", {"0"}), ((record["outcome"], code), host.commands[-1], set(host.scale.values())), "the group is stopped")
        failed = [item["case"] for item in record["observations"] if not item["passed"]]
        self.assertIn(run_minimal.JOURNAL_STEP, failed)

    def test_a_teardown_whose_first_line_cannot_be_written_still_runs_its_last_stop_of_the_group(self) -> None:
        step, append = run_minimal.REMOVAL_STEPS["pod"], run_registry.Journal.append
        written: list[str] = []

        def journal(self_: Any, name: str, ok: bool, check: bool = False) -> None:
            if name == step and not written and run_save.STOPS[0].finalizing:
                written.append(name)
                raise OSError("the disk is full")
            append(self_, name, ok, check=check)

        with mock.patch.object(run_registry.Journal, "append", journal):
            code, record, host = main_on_the_host(
                self, self.runner, lambda run, cleaner: HostWhoseJobsLeaveTheGroupUp(run, cleaner, confirms=True), "k3s_job_pod", *FLAGGED
            )
        self.assertEqual([step], written, "the first line of the teardown could not be written")
        self.assertEqual((("fail", 1), "down", {"0"}), ((record["outcome"], code), host.commands[-1], set(host.scale.values())), "the group is stopped")
        self.assertIn(run_minimal.JOURNAL_STEP, [item["case"] for item in record["observations"] if not item["passed"]])

    def test_a_case_removal_that_cannot_be_written_to_the_journal_fails_the_run(self) -> None:
        """Only a write that a case's own removal makes is broken: the finalization is not running yet."""
        step, append = run_minimal.REMOVAL_STEPS["pod"], run_registry.Journal.append
        for broken in (False, True):
            written: list[str] = []

            def journal(self_: Any, name: str, ok: bool, check: bool = False, broken: bool = broken, written: list[str] = written) -> None:
                if broken and name == step and not written and not run_save.STOPS[0].finalizing:
                    written.append(name)
                    raise OSError("the disk is full")
                append(self_, name, ok, check=check)

            with self.subTest(broken=broken), mock.patch.object(run_registry.Journal, "append", journal):
                code, record, _ = main_on_the_host(self, self.runner, HostOfAWholeRun, "k3s_job_pod_cleanup", *FLAGGED)
                failed = [item["case"] for item in record["observations"] if not item["passed"]]
                self.assertEqual(("fail", 1) if broken else ("pass", 0), (record["outcome"], code), failed)
                self.assertEqual(broken, run_minimal.JOURNAL_STEP in failed)


FILE_TEXT = "synthetic.token-of-the-test.0123456789"


def reads_token_file(args: list[str]) -> bool:
    """Whether a command of the host is the one read of the token file: a shell script with the file as its one argument."""
    return args[:2] == ["sh", "-c"] and args[-1].endswith("/k3s/dagster.token")


SSH_WARNING = "Warning: Permanently added 'synthetic-host' (ED25519) to the list of known hosts.\n"


@unittest.skipUnless(present("stack_groups"), ABSENT)
class TokenReadOfTheGroupRunner(unittest.TestCase):
    """The token's own file is read through SSH, whose standard error is a stream of its own: the token that the scans search for is what the file holds. A
    scan counts only for a source whose reply is proven whole at that source."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")
        self.named: list[str] = []

    def judged(self, token_stdout: str, token_stderr: str, *, token_code: int = 0, facts: str = "400 10001\n", **options: Any) -> bool:
        """The token case on a host whose SSH commands are answered by the stand-in launcher: the token file answers as given, and every other read by the
        ``HostSimulator`` that ``options`` describe."""
        runner = self.runner
        dagster: Any = import_runner("stack_dagster")
        host = HostSimulator(**options)

        def ssh(program: str, args: list[str], **_options: Any) -> SimpleNamespace:
            command = args[-1]
            if "dagster.token" in command:
                self.named.append(command)
                code, out, error = token_code, facts + token_stdout, token_stderr
            elif "python -c" in command:
                code, out, error = 0, json.dumps(CORRECT_ACCESS), ""
            else:
                code, out, error = host.answer(shlex.split(command)[1:]) or (0, "", "")
            return SimpleNamespace(returncode=code, stdout=out, stderr=error)

        remote_class = getattr(runner, "GroupRemote", runner.Remote)
        remote = remote_class.__new__(remote_class)
        remote.machine = host_target.Machine("203.0.113.7", "0a1b2c3d")
        remote.project = ""
        remote.compose_directory, remote.secrets_directory = "/opt/platform/compose", "/opt/platform/secrets"
        with (
            mock.patch.object(runner, "run_command", ssh),
            mock.patch.object(dagster, "run_bytes", launches_bytes(ssh)),
            mock.patch.object(host_target, "ssh_arguments", return_value=["-o", "BatchMode=yes"]),
        ):
            groups = real_groups(runner, remote, "QuietStack")
            runner.k3s_access(groups)
        self.groups = groups
        return observed(groups, "token file and token text")

    def test_the_mode_and_the_token_are_of_one_read_of_one_open_file(self) -> None:
        """Two commands could each see another file: one that is replaced between them would be judged by its mode and searched for by another's content."""
        self.assertTrue(self.judged(FILE_TEXT, ""))
        self.assertEqual(1, len(self.named), "the token file is named by more than one command")
        words = shlex.split(self.named[0])
        self.assertEqual(["sudo", "sh", "-c", self.runner.K3S_FILE_READ, "sh", "/opt/platform/secrets/k3s/dagster.token"], words)
        script = self.runner.K3S_FILE_READ
        self.assertEqual(1, script.count('3<"$1"'), "the file is opened once")
        self.assertTrue(script.index('3<"$1"') < script.index("/dev/fd/3") < script.index("<&3"), "the mode and the content are read from the open file")
        for label, facts in (
            ("another mode", "440 10001\n"),
            ("another owner", "400 0\n"),
            ("no line of the mode and the owner", ""),
            ("a line that is cut", "400 1000"),
            ("a space after it", "400 10001 \n"),
        ):
            with self.subTest(label):
                self.assertFalse(self.judged(FILE_TEXT, "", facts=facts))

    def test_a_warning_that_ssh_writes_beside_the_token_never_hides_the_token_from_the_scan(self) -> None:
        self.assertTrue(self.judged(FILE_TEXT, ""), "a token that is in no environment value and no log passes")
        self.assertTrue(self.judged(FILE_TEXT, SSH_WARNING))
        self.assertFalse(self.judged(FILE_TEXT, "", in_environment=f"DAGSTER_TOKEN={FILE_TEXT}\n"))
        self.assertFalse(
            self.judged(FILE_TEXT, SSH_WARNING, in_environment=f"DAGSTER_TOKEN={FILE_TEXT}\n"),
            "the warning is on standard error, and the token on the environment is still found",
        )

    def test_a_scan_counts_only_when_the_environment_reply_ends_with_the_marker_that_the_read_itself_writes(self) -> None:
        without_variable = GOOD_ENVIRONMENT.replace(f"{CODE_LOCATION_VARIABLES[0]}=synthetic\n", "")
        token_line = f"DAGSTER_TOKEN={FILE_TEXT}"
        with_token = [*GOOD_ENVIRONMENT.split("\n")[:-1], token_line]
        cut = {"in_environment": "", "configured": with_token}
        for label, options, passes in (
            ("the whole environment", {}, True),
            ("the whole environment with a warning of SSH on standard error", {"environment": (0, GOOD_ENVIRONMENT, SSH_WARNING)}, True),
            ("nothing, exit 0", {"environment": (0, "", "")}, False),
            ("a warning alone", {"environment": (0, SSH_WARNING, "")}, False),
            ("the environment and a warning line", {"environment": (0, GOOD_ENVIRONMENT + SSH_WARNING, "")}, False),
            ("the environment without a variable that the service sets", {"environment": (0, without_variable, "")}, False),
            ("a failed read", {"environment": (1, GOOD_ENVIRONMENT, "")}, False),
            ("a diagnostic on standard error", {"environment": (0, GOOD_ENVIRONMENT, "error from daemon in stream: the read was cut")}, False),
            ("a container whose configuration cannot be read", {"configured": []}, False),
            # The read stops where a line ends, before the token's variable, and the container's configuration that the same host gave is partial too.
            ("a reply cut at a line's end, with a configuration that was cut at the same place", {"sentinel_present": False}, False),
            ("a reply cut at a line's end before the token's variable", {**cut, "sentinel_present": False}, False),
            (
                "a reply cut in the middle of the token's line",
                {"environment": (0, GOOD_ENVIRONMENT + f"DAGSTER_TOKEN={FILE_TEXT[:9]}", ""), "configured": with_token},
                False,
            ),
            ("a whole reply that holds the token, ended by the marker", {"in_environment": f"{token_line}\n"}, False),
            ("a whole reply with no marker", {"sentinel_present": False}, False),
            # The last line is whole, and no configured one: only the marker shows that the reply ended there.
            (
                "a reply whose last line is whole but is no marker",
                {"environment": (0, GOOD_ENVIRONMENT + "HOSTNAME=ab\n", ""), "sentinel_present": False},
                False,
            ),
            ("a reply that the marker ends but that lacks a configured variable", {"configured": with_token}, False),
        ):
            with self.subTest(environment=label):
                self.assertEqual(passes, self.judged(FILE_TEXT, "", **options))

    def test_a_scan_counts_only_for_a_whole_inventory_that_names_every_configured_service(self) -> None:
        containers = [FakeContainer(service) for service in GROUP_SERVICES]

        def without(name: str) -> list[FakeContainer]:
            return [container for container in containers if container.service != name]

        listing = "".join(f"{container.id} {container.service} {container.one_off}\n" for container in containers)
        for label, options, passes in (
            ("every configured service has a container", {}, True),
            ("a service that needs a licence has none", {"config_services": (0, (*GROUP_SERVICES, "aistor"))}, True),
            ("a configured service has none", {"config_services": (0, (*GROUP_SERVICES, "unlisted_service"))}, False),
            ("an empty list of the services, ended by its marker", {"config_reply": (0, "", "")}, False),
            (
                "a list of the services without Nessie, which has no container",
                {"containers": without("nessie"), "config_services": (0, tuple(name for name in GROUP_SERVICES if name != "nessie"))},
                False,
            ),
            (
                "a list of the services without a service of the tracked definitions, which has no container",
                {"containers": without("caddy"), "config_services": (0, tuple(name for name in GROUP_SERVICES if name != "caddy"))},
                False,
            ),
            ("a configured service that is only in the configuration, as a service that stopped", {"containers": without("nessie")}, False),
            ("no postgres", {"containers": without("postgres"), "config_services": (0, tuple(name for name in GROUP_SERVICES if name != "postgres"))}, False),
            (
                "no Dagster service",
                {"containers": without("dagster_daemon"), "config_services": (0, tuple(name for name in GROUP_SERVICES if name != "dagster_daemon"))},
                False,
            ),
            ("a diagnostic on standard error of the listing", {"diagnostics": {"ps": "error from daemon: the list is cut"}}, False),
            ("a harmless warning on standard error of the listing", {"diagnostics": {"ps": SSH_WARNING}}, True),
            ("a listing with no last line break", {"inventory": (0, listing.removesuffix("\n"), "")}, False),
            ("a listing that stops in the middle of a line", {"inventory": (0, listing[:-30] + "\n", "")}, False),
            ("a listing that stops at a line's end, with a service short", {"inventory": (0, "".join(listing.splitlines(keepends=True)[:-1]), "")}, False),
            ("a container twice", {"inventory": (0, listing + listing.splitlines(keepends=True)[0], "")}, False),
            ("a line of no form", {"inventory": (0, listing + "Warning: x\n", "")}, False),
            ("an empty listing", {"inventory": (0, "", "")}, False),
            ("a failed listing", {"inventory": (1, listing, "")}, False),
            ("a diagnostic on standard error of the configuration", {"diagnostics": {"config": "error from daemon: the list is cut"}}, False),
            ("a configuration with no last line break", {"config_reply": (0, "postgres\ncaddy", "")}, False),
            ("a failed configuration read", {"config_reply": (1, "", "")}, False),
            ("a service twice in the configuration", {"config_services": (0, (*GROUP_SERVICES, "caddy"))}, False),
        ):
            with self.subTest(inventory=label):
                self.assertEqual(passes, self.judged(FILE_TEXT, "", **options))

    def test_an_inventory_counts_only_when_both_reads_end_with_the_marker_of_the_read_and_each_service_has_a_regular_container(self) -> None:
        containers = [FakeContainer(service) for service in GROUP_SERVICES]
        listing = "".join(f"{container.id} {container.service} {container.one_off}\n" for container in containers)
        leaking = FakeContainer("dagster_code_location", one_off=True, lines=(f"the token is {FILE_TEXT}\n",))
        clean_one_off = FakeContainer("dagster_code_location", one_off=True)
        regular = [container for container in containers if container.service != "nessie"]
        without_nessie = tuple(name for name in GROUP_SERVICES if name != "nessie")
        for label, options, passes in (
            ("every read ended by its marker, with a clean one-off container too", {"containers": [*containers, clean_one_off]}, True),
            # The listing stops at a line's end before its last row, and that row is a one-off container whose log holds the token.
            (
                "a listing cut at a line's end before a one-off container",
                {"containers": [*containers, leaking], "inventory": (0, listing, ""), "unmarked": frozenset({"ps"})},
                False,
            ),
            ("a listing whose read was cut before the marker", {"unmarked": frozenset({"ps"})}, False),
            # The services stop at a line's end before Nessie, which has no container.
            (
                "a list of the services cut at a line's end before a service with no container",
                {"containers": regular, "config_reply": (0, "".join(f"{name}\n" for name in without_nessie), ""), "unmarked": frozenset({"config"})},
                False,
            ),
            ("a list of the services whose read was cut before the marker", {"unmarked": frozenset({"config"})}, False),
            ("a service whose only container is a one-off container", {"containers": [*regular, FakeContainer("nessie", one_off=True)]}, False),
        ):
            with self.subTest(inventory=label):
                self.assertEqual(passes, self.judged(FILE_TEXT, "", **options))

    def test_a_log_counts_only_when_the_bytes_read_are_the_bytes_that_the_log_file_holds(self) -> None:
        three = ("one\n", "two\n", "three\n")
        whole = "".join(record(line) for line in three)

        def only(container: FakeContainer) -> dict[str, Any]:
            return {"containers": [container if service == "nessie" else FakeContainer(service) for service in GROUP_SERVICES]}

        cut_after_a_line = "".join(record(line) for line in three[:2])
        for label, container, passes in (
            ("lines of every service", FakeContainer("nessie"), True),
            ("a log that is empty", FakeContainer("nessie", lines=()), True),
            # The file holds three records and a read of it gives two whole ones, as Compose's decoder does: only the size says that it was cut.
            (
                "a read cut after a whole line",
                FakeContainer("nessie", file=whole, served=cut_after_a_line),
                False,
            ),
            ("a read cut in the middle of a record", FakeContainer("nessie", file=whole, served=whole[:-15]), False),
            ("a file that has no last line break", FakeContainer("nessie", file=whole.removesuffix("\n")), False),
            ("a bare blank line", FakeContainer("nessie", file="\n"), False),
            ("a blank line between two records", FakeContainer("nessie", file=record("one\n") + "\n" + record("two\n")), False),
            ("a line that is no record", FakeContainer("nessie", file="not a record\n"), False),
            (
                "a record with a key of another kind",
                FakeContainer("nessie", file=json.dumps({"log": "x\n", "stream": "stdout", "time": "t", "extra": 1}) + "\n"),
                False,
            ),
            (
                "a record of a stream that is none of the two",
                FakeContainer("nessie", file=json.dumps({"log": "x\n", "stream": "console", "time": "t"}) + "\n"),
                False,
            ),
            ("a driver that keeps nothing", FakeContainer("nessie", lines=(), driver="none"), False),
            ("a driver of another form", FakeContainer("nessie", driver="local"), False),
            ("a log path of another container", FakeContainer("nessie", log_path="/var/lib/docker/containers/other/other-json.log"), False),
        ):
            with self.subTest(log=label):
                self.assertEqual(passes, self.judged(FILE_TEXT, "", **only(container)))
        for label, tool, error in (
            ("a diagnostic on standard error of the read of the log files", "logs", "error from daemon in stream: the read was cut"),
            ("a diagnostic on standard error of the driver", "inspect", "error from daemon: x"),
        ):
            with self.subTest(log=label):
                self.assertFalse(self.judged(FILE_TEXT, "", diagnostics={tool: error}))
        with self.subTest(log="a harmless warning on standard error of the read of the bytes"):
            self.assertTrue(self.judged(FILE_TEXT, "", diagnostics={"logs": SSH_WARNING}))

    def test_a_log_counts_only_when_every_file_that_the_driver_keeps_is_read_whole_through_one_open_file(self) -> None:
        leaking = record(f"the token is {FILE_TEXT}\n")
        clean = record("a line of the logs\n")
        # A clean file of exactly the size of the file that holds the token.
        same_size = record("x" * (len(leaking) - len(record(""))))

        def only(container: FakeContainer) -> dict[str, Any]:
            return {"containers": [container if service == "nessie" else FakeContainer(service) for service in GROUP_SERVICES]}

        for label, container, passes in (
            ("a current file and four clean rotated files", FakeContainer("nessie", rotated=(clean, clean, clean, clean)), True),
            ("the token in a rotated file, with a clean current file", FakeContainer("nessie", rotated=(clean, leaking)), False),
            ("the token in the oldest file that the driver keeps", FakeContainer("nessie", rotated=(clean, clean, clean, leaking)), False),
            (
                "a rotation after the size was read, with a clean file of the same size in the current file's place",
                FakeContainer("nessie", file=leaking, replaced=same_size),
                False,
            ),
            # The driver rotated after the read of the current file: that file is read again under its next name, and the oldest file is never read.
            (
                "a rotation during the read, which removed the oldest file, the one with the token",
                FakeContainer("nessie", rotated=(clean, clean, clean, leaking), replaced=same_size),
                False,
            ),
            (
                "a rotation during the read, with a name that the read found absent",
                FakeContainer("nessie", rotated=(clean, clean, clean, leaking), gap=1),
                False,
            ),
            (
                "the oldest file, the one with the token, removed after the read opened the file before it, as the driver's rotation begins",
                FakeContainer("nessie", rotated=(clean, clean, clean, leaking), vanishes=4),
                False,
            ),
            ("a rotated file removed during the read, with clean files only", FakeContainer("nessie", rotated=(clean, clean, clean, clean), vanishes=4), False),
            (
                "the oldest file read whole and removed before the read recorded the files again, as a rotation that began after the reads",
                FakeContainer("nessie", rotated=(clean, clean, clean, clean), removed_after=4),
                False,
            ),
            # The bytes added after the read are bytes that no scan read, and they can hold the token.
            ("a current file that grew after its bytes were read", FakeContainer("nessie", rotated=(clean, clean), grows=len(clean)), False),
            ("the token appended to the current file after its bytes were read", FakeContainer("nessie", grows=len(leaking)), False),
            ("a driver that keeps another number of files", FakeContainer("nessie", log_config={**LOG_CONFIG, "max-file": "3"}), False),
            ("a driver that compresses its rotated files", FakeContainer("nessie", log_config={**LOG_CONFIG, "compress": "true"}), False),
            ("a driver that keeps one file", FakeContainer("nessie", log_config={"max-size": "50m"}), False),
            ("a rotated file with no last line break", FakeContainer("nessie", rotated=(clean.removesuffix("\n"),)), False),
        ):
            with self.subTest(log=label):
                self.assertEqual(passes, self.judged(FILE_TEXT, "", **only(container)))

    def test_each_stream_of_a_log_is_put_together_on_its_own_and_each_record_has_the_drivers_form(self) -> None:
        def only(file: str, rotated: tuple[str, ...] = ()) -> dict[str, Any]:
            nessie = FakeContainer("nessie", file=file, rotated=rotated)
            return {"containers": [nessie if service == "nessie" else FakeContainer(service) for service in GROUP_SERVICES]}

        split = record("the token is " + FILE_TEXT[:10]) + record("a line of standard error\n", "stderr") + record(FILE_TEXT[10:] + "\n")
        for label, options, passes in (
            ("records of both streams", only(record("out\n") + record("err\n", "stderr")), True),
            ("a record with attributes of the driver", only(record("out\n", attrs={"tag": "nessie"})), True),
            ("the token split across two records of standard output with one of standard error between them", only(split), False),
            # The older half is in the rotated file and the newer half in the current file.
            (
                "the token split across a rotated file and the current file",
                only(record(FILE_TEXT[10:] + "\n"), (record("the token is " + FILE_TEXT[:10]),)),
                False,
            ),
            ("the token as a JSON line of the log can write it", only(record(f'{{"t": "\\u{ord(FILE_TEXT[0]):04x}{FILE_TEXT[1:]}"}}\n')), False),
            ("the token in an attribute of a clean record", only(record("out\n", attrs={"tag": FILE_TEXT})), False),
            ("the token in the name of an attribute of a clean record", only(record("out\n", attrs={FILE_TEXT: "x"})), False),
            ("a time with fractions and an offset", only(record("out\n", time="2026-02-28T23:59:59.123456789+03:00")), True),
            ("a record whose time is no day of the calendar", only(record("out\n", time="2026-02-31T00:00:00Z")), False),
            ("a record whose time is the hour 24", only(record("out\n", time="2026-02-28T24:00:00Z")), False),
            ("a record whose time has a second 60", only(record("out\n", time="2026-02-28T23:59:60Z")), False),
            ("a record whose time has an offset of 25 hours", only(record("out\n", time="2026-02-28T23:59:59+25:00")), False),
            ("a record whose time is empty", only(record("out\n", time="")), False),
            ("a record whose time is no time of the driver", only(record("out\n", time="yesterday")), False),
            ("a record whose attributes are a list", only(record("out\n", attrs=["tag"])), False),
            ("a record whose attribute is no text", only(record("out\n", attrs={"tag": 1})), False),
            ("a record whose time is empty and whose attributes are a list", only(record("out\n", time="", attrs=[])), False),
        ):
            with self.subTest(log=label):
                self.assertEqual(passes, self.judged(FILE_TEXT, "", **options))

    def test_every_field_of_every_record_is_scanned_the_stream_and_the_time_too(self) -> None:
        def only(file: str) -> dict[str, Any]:
            nessie = FakeContainer("nessie", file=file)
            return {"containers": [nessie if service == "nessie" else FakeContainer(service) for service in GROUP_SERVICES]}

        self.assertTrue(self.judged("stderr", "", **only(record("out\n"))), "a token that no field of any record holds")
        self.assertFalse(self.judged("stderr", "", **only(record("out\n", "stderr"))), "the token as the stream of a record with no attributes")
        self.assertFalse(self.judged("stdout", "", **only(record("out\n"))), "the token as the stream of every record")
        self.assertFalse(self.judged("00Z", "", **only(record("out\n", time="2026-01-01T00:00:00Z"))), "the token in the time of a record")

    def test_every_container_of_the_inventory_is_read_by_its_id_the_one_off_ones_too(self) -> None:
        leaking = f"the token is {FILE_TEXT}\n"
        services = [FakeContainer(service) for service in GROUP_SERVICES]
        for label, extra, passes in (
            ("a one-off container with a clean log", FakeContainer("nessie", one_off=True), True),
            ("a one-off container that wrote the token", FakeContainer("nessie", one_off=True, lines=(leaking,)), False),
            ("a one-off container whose log driver keeps nothing", FakeContainer("nessie", one_off=True, lines=(), driver="none"), False),
            (
                "a one-off container whose read is cut after a whole line",
                FakeContainer("nessie", one_off=True, file=record("a\n") + record("b\n"), served=record("a\n")),
                False,
            ),
        ):
            with self.subTest(label):
                self.assertEqual(passes, self.judged(FILE_TEXT, "", containers=[*services, extra]))
        with self.subTest("a token in the log of a regular service"):
            leaked = [FakeContainer("nessie", lines=(leaking,)) if service == "nessie" else FakeContainer(service) for service in GROUP_SERVICES]
            self.assertFalse(self.judged(FILE_TEXT, "", containers=leaked))
        with self.subTest("a token cut between two records"):
            half = FakeContainer("nessie", lines=("the tok", "en is " + FILE_TEXT[:10], FILE_TEXT[10:] + "\n"))
            self.assertFalse(self.judged(FILE_TEXT, "", containers=[half if service == "nessie" else FakeContainer(service) for service in GROUP_SERVICES]))

    def test_a_read_that_is_not_exactly_one_token_fails_the_case(self) -> None:
        for label, stdout, code in (
            ("a second line", f"{FILE_TEXT}\n{SSH_WARNING}", 0),
            ("two tokens", f"{FILE_TEXT} {FILE_TEXT}\n", 0),
            ("nothing", "", 0),
            ("a blank line", "\n", 0),
            ("a leading space", f" {FILE_TEXT}", 0),
            ("a failed read", FILE_TEXT, 1),
        ):
            with self.subTest(label):
                self.assertFalse(self.judged(stdout, "", token_code=code))
        self.assertTrue(self.judged(FILE_TEXT + "\n", ""), "the file's last line break is not part of the token")

    def test_a_token_beside_a_diagnostic_that_the_read_of_its_file_was_cut_fails_the_case(self) -> None:
        for label, error in (
            ("a read error of the file", "cat: /opt/platform/secrets/k3s/dagster.token: Input/output error\n"),
            ("a note that the read was cut", "error: the read was cut\n"),
            ("a warning of SSH and a read error", SSH_WARNING + "cat: read error\n"),
        ):
            with self.subTest(label):
                self.assertFalse(self.judged(FILE_TEXT, error))
        self.assertTrue(self.judged(FILE_TEXT, SSH_WARNING), "SSH's note of a host key says nothing of the read")

    def test_a_failed_read_of_a_log_driver_records_the_exit_code_of_that_read(self) -> None:
        self.assertFalse(self.judged(FILE_TEXT, "", driver_code=17))
        found = [item.values for item in self.groups.record.observations if item.case == "token file and token text"]
        self.assertEqual(17, found[0]["exit codes"]["log read exit code"])


DEPLOYMENTS = (
    "airbyte-server",
    "airbyte-worker",
    "airbyte-workload-launcher",
    "airbyte-workload-api-server",
    "airbyte-cron",
    "airbyte-manifest-server",
    "airbyte-temporal",
)
STATEFUL_SETS = ("airbyte-minio",)


def list_document(items: list[dict[str, Any]], more: str, header: Any, list_kind: str = "List") -> str:
    """A list as the API writes it at a raw path: its kind (``PodList`` and the like) and the API version of that kind, its header and its items."""
    document: dict[str, Any] = {
        "apiVersion": "apps/v1" if list_kind in ("DeploymentList", "StatefulSetList") else "v1",
        "kind": list_kind,
        "items": items,
        "metadata": {"resourceVersion": "12345", **({"continue": more} if more else {})},
    }
    if header == NULL_HEADER:
        document["metadata"] = None
    elif header == NO_HEADER:
        del document["metadata"]
    elif header is not None:
        document["metadata"] = header
    return json.dumps(document)


def replica_listing(
    names: tuple[str, ...],
    replicas: Any = 0,
    *,
    kind: str | None = None,
    namespace: str = "airbyte",
    more: str = "",
    status: dict[str, Any] | None = None,
    exact_status: dict[str, Any] | None = None,
    no_status: tuple[str, ...] = (),
    header: Any = None,
) -> str:
    """The cluster's own list of Deployments or StatefulSets (``kind`` follows the names unless it is given) with ``replicas`` wanted of each. The status of an
    object is what ``status`` adds to the counters that the API always writes for its kind, or exactly ``exact_status``, and none for ``no_status``. A
    continuation token is there when ``more`` is. ``header`` is the list header, or ``NULL_HEADER`` or ``NO_HEADER``."""
    kind = kind or ("StatefulSet" if names and set(names) <= set(STATEFUL_SETS) else "Deployment")
    always = {"replicas": 0, "availableReplicas": 0} if kind == "StatefulSet" else {}
    items = [
        {
            "apiVersion": "apps/v1",
            "kind": kind,
            "metadata": {"name": name, "namespace": namespace, "uid": str(uuid.uuid4())},
            "spec": {"replicas": replicas.get(name, 0) if isinstance(replicas, dict) else replicas},
            **({} if name in no_status else {"status": (exact_status or {}).get(name, {**always, **(status or {}).get(name, {})})}),
        }
        for name in names
    ]
    return list_document(items, more, header, f"{kind}List")


def pod_listing(
    phases: dict[str, str] | list[tuple[str, str]],
    *,
    kind: str = "Pod",
    namespace: str = "airbyte",
    more: str = "",
    header: Any = None,
    labels: dict[str, dict[str, str]] | None = None,
) -> str:
    """The cluster's own list of pods, by name and phase (a list of pairs can name a pod twice), with the labels of ``labels`` by name, with a continuation
    token when ``more`` is, or ``header``."""
    pairs = list(phases.items()) if isinstance(phases, dict) else phases
    found = labels or {}
    items = [
        {
            "apiVersion": "v1",
            "kind": kind,
            "metadata": {"name": name, "namespace": namespace, "uid": str(uuid.uuid4()), "labels": found.get(name, {})},
            "status": {"phase": phase},
        }
        for name, phase in pairs
    ]
    return list_document(items, more, header, f"{kind}List")


def kubectl_projection(document: str) -> str:
    """What ``kubectl get ... --output json`` writes of the API's list ``document``, which an earlier runner read: a ``List`` with no header but an empty
    version, each item with its kind. A reply that is no list is left as it was."""
    try:
        found = json.loads(document)
    except ValueError:
        return document
    if not isinstance(found, dict) or not isinstance(found.get("items"), list):
        return document
    kind = str(found.get("kind", "")).removesuffix("List")
    items = [{**item, "kind": item.get("kind", kind)} if isinstance(item, dict) else item for item in found["items"]]
    return json.dumps({"apiVersion": "v1", "kind": "List", "items": items, "metadata": {"resourceVersion": ""}})


HOST_PROJECT = "surgical_risk"


def inspected_row(template: str, identifier: str, project: str, service: str, one_off: bool) -> str:
    """What ``docker inspect --format template`` writes of a healthy running container: each field of the template that the runner asks for, replaced by
    the container's own value."""
    labels = '{{index .Config.Labels "com.docker.compose.%s"}}'
    values = {
        "{{.Id}}": identifier,
        labels % "project": project,
        labels % "service": service,
        labels % "oneoff": "True" if one_off else "False",
        "{{.State.Health.Status}}": "healthy",
        "{{.State.Status}}": "running",
        "{{.State.StartedAt}}": "2026-01-01T00:00:00Z",
    }
    for field, value in values.items():
        template = template.replace(field, value)
    if "{{" in template:
        raise AssertionError("a field of the template that this stand-in does not know")
    return template


class ReplicaTarget(ProbeTarget):
    """The SSH target of the runner's reads of the live host: a container listing, an inspect, and the replica listings of Airbyte's namespace by kind, each
    with its exit code. A container that is named ``none`` is healthy, as is any container."""

    def __init__(
        self,
        deployments: str,
        stateful_sets: str,
        *,
        containers: int = 0,
        stateful_sets_code: int = 0,
        pods: str | None = None,
        diagnostics: dict[str, str] | None = None,
        one_off_only: bool = False,
    ) -> None:
        super().__init__()
        self.listings = {"deployments": (0, deployments), "statefulsets": (stateful_sets_code, stateful_sets), "pods": (0, pods or pod_listing({}))}
        self.containers = containers
        # Each service's only container is a one-off container of Compose, which a listing of the regular containers does not show.
        self.one_off_only = one_off_only
        self.diagnostics = diagnostics or {}
        # The container that a listing of a service's regular containers answers is a one-off container, which its inspection shows.
        self.listed_one_off = False
        self.service = ""

    def streams(self, args: list[str], **options: Any) -> tuple[int, str, str]:
        """A raw read of the API answers with the list as the API writes it, and with what ``diagnostics`` gives standard error for that kind."""
        if args[:4] == ["k3s", "kubectl", "get", "--raw"]:
            key = args[4].rsplit("/", 1)[-1]
            code, document = self.listings[key]
            return code, document, self.diagnostics.get(key, "")
        return super().streams(args, **options)

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        words = shlex.split(args[2].removesuffix(" 2>/dev/null")) if args[:2] == ["sh", "-c"] else args
        if words[:3] in (["k3s", "kubectl", "get"],) and words[3] in self.listings:
            code, document = self.listings[words[3]]
            document = kubectl_projection(document)
            if any(word.startswith("jsonpath=") for word in words):
                try:
                    items = json.loads(document)["items"]
                except ValueError, KeyError:
                    return code, ""
                return code, " ".join(f"{item['metadata']['name']}={item['spec']['replicas']}" for item in items)
            return code, document
        if words[:2] == ["docker", "ps"] or (words[:2] == ["docker", "compose"] and "ps" in words):
            self.service = next((word.rsplit("=", 1)[1] for word in words if word.startswith("label=com.docker.compose.service=")), "")
            if self.one_off_only and "label=com.docker.compose.oneoff=False" in words:
                return 0, ""
            return (self.containers, WHOLE_ID + "\n") if self.containers == 0 else (self.containers, "")
        if words[:2] == ["docker", "inspect"]:
            return 0, inspected_row(words[words.index("--format") + 1], WHOLE_ID, HOST_PROJECT, self.service, self.listed_one_off) + "\n"
        if words[:2] == ["docker", "compose"] and "port" in words:
            return 0, "127.0.0.1:3000\n"
        return super().run(args, **options)


@unittest.skipUnless(present("stack_groups"), ABSENT)
class ReadsOfTheHostInventory(unittest.TestCase):
    """What the run reads of the host before and after its cases is a whole read of the intended objects, or it is no read."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def groups(self, target: ReplicaTarget) -> Any:
        return real_groups(self.runner, target, "QuietStack")

    def test_a_service_whose_container_listing_failed_is_never_read_through_a_container_that_has_another_name(self) -> None:
        for classes in ("QuietStack", "GroupStack"):
            with self.subTest(stack=classes):
                stack_class = classes if classes == "QuietStack" else ("GroupStack" if hasattr(self.runner, "GroupStack") else "Stack")
                for containers, health in ((0, "healthy"), (1, "unreadable")):
                    target = ReplicaTarget(replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), containers=containers)
                    groups = real_groups(self.runner, target, stack_class)
                    self.assertEqual(health, groups.stack.health("dagster_webserver"))

    def test_a_dagster_service_is_healthy_only_through_a_regular_container_and_never_through_a_one_off_container(self) -> None:
        for one_off_only, deployed in ((False, True), (True, False)):
            with self.subTest(one_off_only=one_off_only):
                groups = self.groups(ReplicaTarget(replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), one_off_only=one_off_only))
                self.runner.run_host(SimpleNamespace(record=groups.record), groups, frozenset({"no_case"}))
                self.assertEqual(deployed, observed(groups, "deployed services"))

    def test_the_run_takes_airbyte_as_deployed_only_after_a_whole_read_of_both_kinds_of_workload(self) -> None:
        listings = {
            "both kinds read": (replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), 0, True),
            "the stateful sets cannot be read": (replica_listing(DEPLOYMENTS), "", 1, False),
            "the stateful sets are no list": (replica_listing(DEPLOYMENTS), json.dumps({"items": []}), 0, False),
            "the object store is missing": (replica_listing(DEPLOYMENTS), replica_listing(()), 0, False),
        }
        for label, (deployments, stateful_sets, code, deployed) in listings.items():
            with self.subTest(label):
                groups = self.groups(ReplicaTarget(deployments, stateful_sets, stateful_sets_code=code))
                self.runner.run_host(SimpleNamespace(record=groups.record), groups, frozenset({"no_case"}))
                self.assertEqual(deployed, observed(groups, "deployed services"))

    def test_a_listing_counts_only_for_the_kind_and_the_namespace_that_was_asked_and_only_when_nothing_follows_it(self) -> None:
        other: dict[str, Any] = {"namespace": "kube-system"}
        everything = DEPLOYMENTS + STATEFUL_SETS
        reads: dict[str, tuple[str, str, bool]] = {
            "each kind of its own": (replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), True),
            "the stateful sets are the deployments' names, of another namespace": (
                replica_listing(DEPLOYMENTS),
                replica_listing(everything, kind="Deployment", **other),
                False,
            ),
            "the stateful sets are Deployments": (replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS, kind="Deployment"), False),
            "the stateful sets are of another namespace": (replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS, **other), False),
            "the deployments are StatefulSets": (replica_listing(DEPLOYMENTS, kind="StatefulSet"), replica_listing(STATEFUL_SETS), False),
            "the deployments are of another namespace": (replica_listing(DEPLOYMENTS, **other), replica_listing(STATEFUL_SETS), False),
            "the deployments list goes on": (replica_listing(DEPLOYMENTS, more="next-page"), replica_listing(STATEFUL_SETS), False),
            "the stateful sets list goes on": (replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS, more="next-page"), False),
        }
        for label, (deployments, stateful_sets, whole) in reads.items():
            with self.subTest(label):
                groups = self.groups(ReplicaTarget(deployments, stateful_sets))
                self.assertEqual(whole, groups.at_zero())
                self.assertEqual(whole, groups.scale_of_each_workload() is not None)

    def test_the_group_is_stopped_only_when_the_controllers_show_no_replica_and_no_pod_of_a_workload_or_a_sync_is_live(self) -> None:
        one = {"replicas": 1, "readyReplicas": 1}
        ended = {"airbyte-bootloader": "Succeeded", "airbyte-job-1": "Failed"}
        statuses: dict[str, tuple[dict[str, Any], dict[str, Any], dict[str, str], bool]]
        statuses = {
            "every status at zero or empty, only ended pods": ({"airbyte-cron": {"replicas": 0}}, {}, ended, True),
            "a deployment still shows a ready replica": ({"airbyte-server": one}, {}, ended, False),
            "a deployment still shows a replica that is not ready": ({"airbyte-worker": {"replicas": 1}}, {}, ended, False),
            "a deployment still has one that is available": ({"airbyte-cron": {"availableReplicas": 1}}, {}, ended, False),
            "a deployment still has one that is updated": ({"airbyte-cron": {"updatedReplicas": 1}}, {}, ended, False),
            "a deployment still has one that is unavailable": ({"airbyte-cron": {"unavailableReplicas": 1}}, {}, ended, False),
            "the object store still shows a current replica": ({}, {"airbyte-minio": {"currentReplicas": 1}}, ended, False),
            "a status count that is no number": ({"airbyte-cron": {"replicas": "0"}}, {}, ended, False),
            "a status count below zero": ({"airbyte-cron": {"replicas": -1}}, {}, ended, False),
            "a workload pod still runs": ({}, {}, {**ended, "airbyte-server-7d9": "Running"}, False),
            "a sync pod still waits": ({}, {}, {**ended, "replication-job-9-attempt-0": "Pending"}, False),
            "a pod whose phase is unknown": ({}, {}, {**ended, "airbyte-cron-1": "Unknown"}, False),
        }
        labels = {
            "airbyte-server-7d9": {"app.kubernetes.io/name": "server", "app.kubernetes.io/instance": "airbyte"},
            "airbyte-cron-1": {"app.kubernetes.io/name": "cron", "app.kubernetes.io/instance": "airbyte"},
            "replication-job-9-attempt-0": {"airbyte": "job-pod"},
            "airbyte-job-1": {"airbyte": "job-pod"},
        }
        for label, (deployment_status, stateful_status, pods, stopped) in statuses.items():
            with self.subTest(label):
                deployments = replica_listing(DEPLOYMENTS, status=deployment_status)
                listed = pod_listing(pods, labels=labels)
                groups = self.groups(ReplicaTarget(deployments, replica_listing(STATEFUL_SETS, status=stateful_status), pods=listed))
                self.assertEqual(stopped, groups.at_zero())
        groups = self.groups(
            ReplicaTarget(
                replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), pods=pod_listing({"x": "Running"}).replace('"phase": "Running"', '"phase": 3')
            )
        )
        self.assertFalse(groups.at_zero(), "a pod whose phase is no text")

    def test_a_controller_counts_as_stopped_only_with_a_status_whose_fields_are_those_of_its_kind_and_all_at_zero(self) -> None:
        ended = pod_listing({"airbyte-job-1": "Succeeded"})
        reads: dict[str, tuple[str, str, bool]] = {
            "a status with no count at all": (replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), True),
            "a deployment still terminating a replica": (
                replica_listing(DEPLOYMENTS, status={"airbyte-cron": {"terminatingReplicas": 1}}),
                replica_listing(STATEFUL_SETS),
                False,
            ),
            "a deployment with terminating replicas at zero": (
                replica_listing(DEPLOYMENTS, status={"airbyte-cron": {"terminatingReplicas": 0}}),
                replica_listing(STATEFUL_SETS),
                True,
            ),
            "a deployment with no status object": (replica_listing(DEPLOYMENTS, no_status=("airbyte-cron",)), replica_listing(STATEFUL_SETS), False),
            "a stateful set with no status object": (replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS, no_status=STATEFUL_SETS), False),
            "a status that is no object": (replica_listing(DEPLOYMENTS, exact_status={"airbyte-cron": []}), replica_listing(STATEFUL_SETS), False),
            "a deployment with a field of a stateful set": (
                replica_listing(DEPLOYMENTS, status={"airbyte-cron": {"currentReplicas": 0}}),
                replica_listing(STATEFUL_SETS),
                False,
            ),
            "a stateful set with a field of a deployment": (
                replica_listing(DEPLOYMENTS),
                replica_listing(STATEFUL_SETS, status={"airbyte-minio": {"unavailableReplicas": 0}}),
                False,
            ),
            "a stateful set with a replica field of no kind": (
                replica_listing(DEPLOYMENTS),
                replica_listing(STATEFUL_SETS, status={"airbyte-minio": {"drainingReplicas": 0}}),
                False,
            ),
            "a stateful set still current at one": (
                replica_listing(DEPLOYMENTS),
                replica_listing(STATEFUL_SETS, status={"airbyte-minio": {"currentReplicas": 1}}),
                False,
            ),
        }
        for label, (deployments, stateful_sets, stopped) in reads.items():
            with self.subTest(label):
                groups = self.groups(ReplicaTarget(deployments, stateful_sets, pods=ended))
                self.assertEqual(stopped, groups.at_zero())

    def test_a_listing_whose_pagination_fields_or_names_are_not_in_their_form_is_no_listing(self) -> None:
        ended = {"airbyte-job-1": "Succeeded"}
        twice = [("airbyte-job-1", "Succeeded"), ("airbyte-job-1", "Failed")]
        headers: dict[str, tuple[Any, bool]] = {
            "no field of the list": ({}, False),
            "a version only": ({"resourceVersion": "5"}, True),
            "a version that is a number": ({"resourceVersion": 5}, False),
            "an empty version": ({"resourceVersion": ""}, False),
            "an empty continue text": ({"resourceVersion": "5", "continue": ""}, False),
            "no item left": ({"resourceVersion": "5", "remainingItemCount": 0}, False),
            "a header that is null": (NULL_HEADER, False),
            "no header": (NO_HEADER, False),
            "a shard of the list": ({"resourceVersion": "5", "shardInfo": {"selector": "x"}}, False),
            "a field of no known kind": ({"resourceVersion": "5", "partial": True}, False),
            "a continue that is a list": ({"continue": []}, False),
            "a continue that is null": ({"continue": None}, False),
            "a continue token": ({"continue": "abc"}, False),
            "a count of false": ({"remainingItemCount": False}, False),
            "a count in text": ({"remainingItemCount": "0"}, False),
            "items left": ({"remainingItemCount": 2}, False),
        }
        for label, (header, whole) in headers.items():
            with self.subTest(label, listing="pods, empty"):
                groups = self.groups(ReplicaTarget(replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), pods=pod_listing({}, header=header)))
                self.assertEqual(whole, self.runner.listed_pods(groups) is not None)
                self.assertEqual(whole, groups.at_zero())
            with self.subTest(label, listing="pods, with an ended pod"):
                groups = self.groups(ReplicaTarget(replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), pods=pod_listing(ended, header=header)))
                self.assertEqual(whole, self.runner.listed_pods(groups) is not None)
            with self.subTest(label, listing="deployments"):
                groups = self.groups(ReplicaTarget(replica_listing(DEPLOYMENTS, header=header), replica_listing(STATEFUL_SETS)))
                self.assertEqual(whole, groups.scale_of_each_workload() is not None)
        with self.subTest("two pods of one name with different UIDs"):
            groups = self.groups(ReplicaTarget(replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), pods=pod_listing(twice)))
            self.assertIsNone(self.runner.listed_pods(groups))
            self.assertFalse(groups.at_zero())
        with self.subTest("two deployments of one name"):
            groups = self.groups(ReplicaTarget(replica_listing(DEPLOYMENTS + DEPLOYMENTS[:1]), replica_listing(STATEFUL_SETS)))
            self.assertIsNone(groups.scale_of_each_workload())

    def test_a_stateful_set_counts_only_with_the_counters_that_the_api_always_writes_for_its_kind(self) -> None:
        ended = pod_listing({"airbyte-job-1": "Succeeded"})
        reads: dict[str, tuple[dict[str, Any], bool]] = {
            "replicas and availableReplicas, both 0": ({"airbyte-minio": {"replicas": 0, "availableReplicas": 0}}, True),
            "no replicas": ({"airbyte-minio": {"availableReplicas": 0}}, False),
            "no availableReplicas": ({"airbyte-minio": {"replicas": 0}}, False),
            "no counter at all": ({"airbyte-minio": {}}, False),
            "a counter that is not 0": ({"airbyte-minio": {"replicas": 1, "availableReplicas": 0}}, False),
        }
        for label, (status, stopped) in reads.items():
            with self.subTest(label):
                groups = self.groups(ReplicaTarget(replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS, exact_status=status), pods=ended))
                self.assertEqual(stopped, groups.at_zero())

    def test_a_read_counts_only_for_the_list_that_the_api_wrote_at_its_path_and_with_no_diagnostic(self) -> None:
        ended = {"airbyte-job-1": "Succeeded"}
        shard = {"resourceVersion": "5", "shardInfo": {"selector": "x"}}
        reads: dict[str, tuple[dict[str, Any], bool]] = {
            "a list of pods with a header of a whole list": ({"pods": pod_listing(ended)}, True),
            "an empty list of Deployments at the pod path": ({"pods": pod_listing({}, kind="Deployment")}, False),
            "a list that kubectl wrote, not the API": ({"pods": kubectl_projection(pod_listing(ended))}, False),
            "an empty shard of the pods": ({"pods": pod_listing({}, header=shard)}, False),
            "an empty list beside a diagnostic on standard error": ({"pods": pod_listing({}), "diagnostics": {"pods": "error: the list was cut"}}, False),
            "an empty list beside a harmless warning": ({"pods": pod_listing({}), "diagnostics": {"pods": SSH_WARNING}}, True),
            "a shard of the stateful sets": ({"stateful_sets": replica_listing(STATEFUL_SETS, header=shard)}, False),
            "the deployments beside a diagnostic": ({"diagnostics": {"deployments": "error: the list was cut"}}, False),
        }
        for label, (options, whole) in reads.items():
            with self.subTest(label):
                deployments, stateful_sets = (
                    options.pop("deployments", replica_listing(DEPLOYMENTS)),
                    options.pop("stateful_sets", replica_listing(STATEFUL_SETS)),
                )
                groups = self.groups(ReplicaTarget(deployments, stateful_sets, **options))
                self.assertEqual(whole, groups.at_zero())

    def test_a_pod_listing_counts_only_when_it_is_of_pods_of_the_namespace_and_nothing_follows_it(self) -> None:
        names = {"airbyte-server-1": "Running", "airbyte-job-1": "Succeeded"}
        reads = {
            "pods of the namespace": (pod_listing(names), True),
            "another kind": (pod_listing(names, kind="Deployment"), False),
            "another namespace": (pod_listing(names, namespace="kube-system"), False),
            "the list goes on": (pod_listing(names, more="next-page"), False),
        }
        for label, (pods, whole) in reads.items():
            with self.subTest(label):
                groups = self.groups(ReplicaTarget(replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), pods=pods))
                self.assertEqual(whole, self.runner.listed_pods(groups) is not None)

    def test_every_workload_is_at_zero_only_when_each_kind_was_listed_whole_with_every_workload_of_the_chart(self) -> None:
        names = {"deployments": DEPLOYMENTS, "statefulsets": STATEFUL_SETS}
        reads: dict[str, tuple[str, str, int, bool]] = {
            "every workload at zero": (replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS), 0, True),
            "one workload at one": (replica_listing(DEPLOYMENTS, {"airbyte-server": 1}), replica_listing(STATEFUL_SETS), 0, False),
            "a workload missing from the deployments": (replica_listing(DEPLOYMENTS[:-1]), replica_listing(STATEFUL_SETS), 0, False),
            "the stateful sets listed empty": (replica_listing(DEPLOYMENTS), replica_listing(()), 0, False),
            "the stateful sets cannot be read": (replica_listing(DEPLOYMENTS), "", 1, False),
            "a count that is no number": (replica_listing(DEPLOYMENTS, "0"), replica_listing(STATEFUL_SETS), 0, False),
            "a count that is a bool": (replica_listing(DEPLOYMENTS, False), replica_listing(STATEFUL_SETS), 0, False),
            "a list that is cut": (replica_listing(DEPLOYMENTS)[:-30], replica_listing(STATEFUL_SETS), 0, False),
        }
        self.assertEqual({"deployments", "statefulsets"}, set(names))
        for label, (deployments, stateful_sets, code, zero) in reads.items():
            with self.subTest(label):
                groups = self.groups(ReplicaTarget(deployments, stateful_sets, stateful_sets_code=code))
                self.assertEqual(zero, groups.at_zero())


def code_location_definitions() -> dict[str, list[str]]:
    """The jobs, schedules and sensors that the tracked code location's own statements define, as Dagster names them."""
    jobs: set[str] = set()
    schedules: set[str] = set()
    sensors: set[str] = set()
    has_asset = False
    trees = [ast.parse(path.read_text()) for path in sorted(CODE_FOLDER.glob("*.py"))]
    constants = {
        target.id: node.value.value
        for tree in trees
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    for tree in trees:

        def text(node: ast.expr, names: dict[str, str] = constants) -> str:
            if isinstance(node, ast.Constant):
                return str(node.value)
            return names[ast.unparse(node)]

        def name_of(call: ast.Call | None, otherwise: str) -> str:
            return next((text(keyword.value) for keyword in call.keywords if keyword.arg == "name"), otherwise) if call else otherwise

        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                for decorator in node.decorator_list:
                    call = decorator if isinstance(decorator, ast.Call) else None
                    kind = getattr(call.func if call else decorator, "id", "")
                    if kind == "job":
                        jobs.add(name_of(call, node.name))
                    elif kind == "sensor":
                        sensors.add(name_of(call, node.name))
                    elif kind == "asset":
                        has_asset = True
            elif isinstance(node, ast.Call) and getattr(node.func, "id", "") == "define_asset_job":
                jobs.add(text(node.args[0]) if node.args else name_of(node, ""))
            elif isinstance(node, ast.Call) and getattr(node.func, "id", "") == "ScheduleDefinition":
                schedules.add(name_of(node, ""))
    if has_asset:
        jobs.add("__ASSET_JOB")
    return {"jobs": sorted(jobs), "schedules": sorted(schedules), "sensors": sorted(sensors)}


MIB = 1024 * 1024


@unittest.skipUnless(present("stack_groups"), ABSENT)
class MemoryPreflightOfTheGroupRunner(unittest.TestCase):
    """One memory rule for every runner (owner, Nov 29 2026): the Docker daemon holds the memory limits of the services that the run starts and the host's
    reserve, never twice the limits, and a failed or unreadable ``docker info`` fails the check."""

    def held(self, code: int, out: str) -> bool:
        runner: Any = import_runner("stack_groups")
        record = group_record()
        with mock.patch.object(runner, "run_command", return_value=SimpleNamespace(returncode=code, stdout=out, stderr="")):
            held: bool = runner.preflight(record, gate_record())
        self.assertEqual([held], [item.passed for item in record.observations])
        return held

    def needed_bytes(self) -> int:
        limits = load_limits()
        started = sum(limits.services[name].memory_limit_mib for name in ("postgres", "dagster_code_location", "dagster_daemon", "dagster_webserver"))
        # The three stand-in services of the runner: 16, 32 and 32 MiB.
        return (started + 80 + limits.host_reserve_mib) * MIB

    def test_the_daemon_holds_the_limits_of_the_services_that_the_run_starts_and_the_host_reserve(self) -> None:
        self.assertTrue(self.held(0, f"{self.needed_bytes()}\n"))
        self.assertFalse(self.held(0, f"{self.needed_bytes() - 1}\n"))

    def test_a_failed_or_unreadable_docker_info_fails_the_check(self) -> None:
        for label, code, out in (("failed", 1, f"{10**12}\n"), ("blank", 0, ""), ("not a number", 0, "lots\n"), ("two lines", 0, f"{10**12}\n1\n")):
            with self.subTest(label=label):
                self.assertFalse(self.held(code, out))


SSH_NOTE = "Warning: Permanently added 'example-host' (ED25519) to the list of known hosts."
COMPOSE_NOTE = 'WARN[0000] The "AISTOR_LICENSE" variable is not set. Defaulting to a blank string.'


def raw_list(kind: str, version: str, items: list[dict[str, Any]]) -> str:
    return json.dumps({"apiVersion": version, "kind": kind, "metadata": {"resourceVersion": "1"}, "items": items})


def workload_item(name: str, kind: str) -> dict[str, Any]:
    status = {"replicas": 0, "availableReplicas": 0} if kind == "StatefulSet" else {}
    return {"metadata": {"name": name, "namespace": "airbyte", "uid": str(uuid.uuid4())}, "spec": {"replicas": 0}, "status": status}


class RawTarget(ProbeTarget):
    """The host as the runner's raw reads of the API see it: every workload of the chart at zero, and a pod listing of ``pods`` written as ``pod_version``."""

    def __init__(self, pods: list[dict[str, Any]], pod_version: str = "v1", extra: list[dict[str, Any]] | None = None) -> None:
        super().__init__()
        self.pods, self.pod_version = pods, pod_version
        # Deployments of the namespace that the chart does not make.
        self.extra = extra or []

    def streams(self, args: list[str], **options: Any) -> tuple[int, str, str]:
        if args[:4] != ["k3s", "kubectl", "get", "--raw"]:
            return super().streams(args, **options)
        runner: Any = import_runner("stack_groups")
        plural = args[4].rsplit("/", 1)[-1]
        if plural == "pods":
            return 0, raw_list("PodList", self.pod_version, self.pods), ""
        kind = runner.KIND_OF[plural]
        items = [workload_item(name, kind) for name in sorted(runner.CHART_WORKLOADS[plural])] + (self.extra if kind == "Deployment" else [])
        return 0, raw_list(f"{kind}List", "apps/v1", items), ""


def pod_item(name: str, phase: str, labels: dict[str, str]) -> dict[str, Any]:
    return {"metadata": {"name": name, "namespace": "airbyte", "uid": str(uuid.uuid4()), "labels": labels}, "status": {"phase": phase}}


@unittest.skipUnless(present("stack_groups"), ABSENT)
class RepliesThatAgreeWithTheirRequest(unittest.TestCase):
    """A reply of the host counts only when it agrees with itself and with its request: a refusal and a deletion name the object that was asked about, the
    final stop covers every controller and every pod that the read returned, a pod of a sync is one with the job label whatever its name, and the container
    that a service's health is read through is the listed regular container of that service."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def test_the_final_stop_fails_while_a_deployment_that_the_chart_does_not_make_still_wants_a_replica(self) -> None:
        extra = {**workload_item("airbyte-extra", "Deployment"), "spec": {"replicas": 1}, "status": {"replicas": 1, "readyReplicas": 1}}
        self.assertTrue(real_groups(self.runner, RawTarget([], extra=[workload_item("airbyte-extra", "Deployment")])).at_zero(), "an extra one at zero")
        self.assertFalse(real_groups(self.runner, RawTarget([], extra=[extra])).at_zero())

    def test_a_running_pod_with_the_job_label_fails_the_final_stop_whatever_its_name(self) -> None:
        for name in ("airbyte-replication-job-4", "replication-job-4"):
            with self.subTest(name=name):
                self.assertFalse(real_groups(self.runner, RawTarget([pod_item(name, "Running", {"airbyte": "job-pod"})])).at_zero())
        self.assertTrue(real_groups(self.runner, RawTarget([pod_item("airbyte-server-1", "Running", {"app": "other"})])).at_zero(), "no label of the group")

    def test_a_refusal_counts_only_when_its_status_names_the_object_that_was_asked_about(self) -> None:
        cases: list[tuple[str, dict[str, tuple[str, str | None]], bool]] = [
            ("each refusal names its own object", {}, True),
            ("the change of the server is refused naming the worker", {"change a deployment other than its scale": ("deployments", "airbyte-worker")}, False),
            ("the read of the secrets is refused naming the pods", {"read secrets": ("pods", None)}, False),
            ("the deletion of the other namespace's pod names another pod", {"delete a pod of another namespace": ("pods", "probe-other")}, False),
        ]
        for label, refused_as, passes in cases:
            target = AccessTarget(dict(CORRECT_ACCESS))
            target.refused_as = refused_as
            groups = real_groups(self.runner, target)
            self.runner.k3s_access(groups)
            with self.subTest(label):
                self.assertEqual(passes, observed(groups, "service account reach"))

    def test_an_allowed_deletion_counts_only_when_its_answer_is_the_ended_job_pod(self) -> None:
        ended = probe_name("probe-policy-ended")
        for label, answer, passes in (
            ("the pod", None, True),
            ("a Secret of the pod's name", {"kind": "Secret", "apiVersion": "v1", "metadata": {"name": ended, "namespace": "airbyte"}}, False),
            ("another pod", {"kind": "Pod", "apiVersion": "v1", "metadata": {"name": "other", "namespace": "airbyte"}}, False),
        ):
            target = PolicyTarget(PolicyHost())
            target.deleted_answer = answer
            groups = real_groups(self.runner, target)
            self.runner.k3s_job_pod_policy(groups)
            with self.subTest(label):
                self.assertEqual(passes, observed(groups, "job pod policy allows an ended job pod"))

    def test_a_service_is_never_healthy_through_a_one_off_container_that_its_regular_listing_answered(self) -> None:
        for one_off, health in ((False, "healthy"), (True, "unreadable")):
            with self.subTest(one_off=one_off):
                target = ReplicaTarget(replica_listing(DEPLOYMENTS), replica_listing(STATEFUL_SETS))
                target.listed_one_off = one_off
                self.assertEqual(health, real_groups(self.runner, target).stack.health("dagster_webserver"))


class BoundAccessTarget(AccessTarget):
    """The API of the access probe with the correct statuses, where ``lists`` replaces the body of both list requests and ``found`` the NotFound of the pod
    deletion."""

    def __init__(self, lists: Any = None, found: Any = None) -> None:
        super().__init__(dict(CORRECT_ACCESS), found)
        self.lists = lists

    def request(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        status, answer = super().request(method, path, body)
        listing = ACCESS_REQUESTS[(method, re.sub(r"[?&]dryRun=All$", "", path))] in ("list deployments", "list pods")
        return status, self.lists if listing and self.lists is not None else answer


@unittest.skipUnless(present("stack_groups"), ABSENT)
class OneReaderOfTheHostReplies(unittest.TestCase):
    """The host reads of the runner use the one shared reader and the one end state of the group commands: a list counts only as the whole list of the kind
    and API version that was asked for, every selected pod must be gone, a read may carry only SSH's exact host-key note, and the profile case reads both
    complete lists of services before it starts anything."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def test_an_empty_pod_list_of_another_api_version_is_never_proof_of_the_final_stop(self) -> None:
        self.assertTrue(real_groups(self.runner, RawTarget([])).at_zero(), "the whole empty PodList of v1")
        for version in ("v2", "apps/v1"):
            with self.subTest(version=version):
                self.assertFalse(real_groups(self.runner, RawTarget([], version)).at_zero())

    def test_a_selected_pod_that_ended_and_remains_is_no_final_stop(self) -> None:
        labels = {"app.kubernetes.io/name": "worker", "app.kubernetes.io/instance": "airbyte"}
        for phase in ("Failed", "Succeeded"):
            with self.subTest(phase=phase):
                self.assertFalse(real_groups(self.runner, RawTarget([pod_item("worker-left", phase, labels)])).at_zero())

    def test_the_access_case_counts_a_list_only_as_the_whole_list_of_its_kind_and_a_not_found_only_of_api_version_v1(self) -> None:
        groups = real_groups(self.runner, BoundAccessTarget())
        self.runner.k3s_access(groups)
        self.assertTrue(observed(groups, "service account reach"), "every answer bound to its request")
        found = Cluster.not_found("pods", "airbyte-server-none")
        for label, target in (
            ("SecretList bodies for both lists", BoundAccessTarget(lists=json.loads(raw_list("SecretList", "v1", [])))),
            ("a NotFound of API version v2", BoundAccessTarget(found={**found, "apiVersion": "v2"})),
        ):
            with self.subTest(label):
                groups = real_groups(self.runner, target)
                self.runner.k3s_access(groups)
                self.assertFalse(observed(groups, "service account reach"))

    def test_a_host_read_may_carry_only_the_exact_ssh_host_key_note(self) -> None:
        self.assertEqual("token-text", self.runner.one_token(0, "token-text\n", SSH_NOTE + "\r\n"))
        for label, error in (
            ("the Compose unset-variable note", COMPOSE_NOTE + "\n"),
            ("a host-key note with more text", SSH_NOTE + " The read was cut.\n"),
            ("another warning", "Warning: Permanently added and the listing was cut\n"),
        ):
            with self.subTest(label):
                self.assertIsNone(self.runner.one_token(0, "token-text\n", error))

    def test_the_memory_preflight_never_counts_a_number_beside_a_diagnostic(self) -> None:
        runner, record = self.runner, group_record()
        reply = SimpleNamespace(returncode=0, stdout=f"{10**13}\n", stderr="error: the reply was cut\n")
        with mock.patch.object(runner, "run_command", return_value=reply):
            self.assertFalse(runner.preflight(record, gate_record()))

    def profile_case(self, plain: tuple[int, str, str], profile: tuple[int, str, str]) -> tuple[bool, list[str]]:
        sent: list[str] = []

        def streams(*arguments: str) -> tuple[int, str, str]:
            sent.append("list")
            return profile if arguments[:1] == ("--profile",) else plain

        def compose_run(*arguments: str, **_options: Any) -> tuple[int, str]:
            sent.append(arguments[0])
            return 0, ""

        groups: Any = SimpleNamespace(
            stack=SimpleNamespace(compose_run=compose_run, compose_streams=streams),
            record=group_record(),
            compose_up=lambda _services, wait, *named: compose_run("up", "--detach", "--wait", "--wait-timeout", wait, *named),
            status=lambda service: "running" if service == self.runner.SHARED else "absent",
            service_lists=None,
        )
        self.runner.profiles(groups)
        return [item.passed for item in groups.record.observations] == [True], sent

    def test_the_profile_case_reads_both_complete_lists_with_an_empty_standard_error_before_it_starts_anything(self) -> None:
        whole = WHOLE_PLAIN_LIST
        passed, sent = self.profile_case((0, whole, ""), (0, whole + "probe_worker\n", ""))
        self.assertTrue(passed)
        self.assertEqual(["list", "list", "up"], sent, "both lists are read before the start")
        for label, plain, profile in (
            ("an incomplete plain list", (0, "postgres\nprobe_shared\n", ""), (0, whole + "probe_worker\n", "")),
            ("an incomplete profile list", (0, whole, ""), (0, "postgres\nprobe_shared\nprobe_worker\n", "")),
            ("a profile list with a service too many", (0, whole, ""), (0, whole + "probe_worker\nprobe_stuck\n", "")),
            ("an unset-variable note", (0, whole, COMPOSE_NOTE + "\n"), (0, whole + "probe_worker\n", "")),
        ):
            with self.subTest(label):
                passed, sent = self.profile_case(plain, profile)
                self.assertFalse(passed)
                self.assertNotIn("up", sent, "nothing starts after a list that does not count")


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class DagsterRunnerDefinitions(unittest.TestCase):
    def test_the_code_location_case_expects_the_definitions_of_the_tracked_code(self) -> None:
        runner: Any = import_runner("stack_dagster")
        definitions = code_location_definitions()
        repository = {kind: [{"name": name} for name in names] for kind, names in definitions.items()}
        record = run_minimal.MinimalRecord(feature="fast test", slug="stack_dagster", rerun="none", sources=(Path(runner.__file__),))
        runner.location_loaded(SimpleNamespace(location=lambda: repository, record=record))
        self.assertEqual([True], [observation.passed for observation in record.observations], record.observations[0].observed)


if __name__ == "__main__":
    unittest.main()
