"""The control of Airbyte's workloads through the Kubernetes API, held to its failure modes without a cluster.

Isolation is necessary here: k3s runs on the host only, so these cases use an in-memory stand-in for the API and the real client logic. The real cases are
in ``tests/e2e/stack_groups.py host``. The failures listed before the code was written: the API does not answer, the token is refused (401 or 403), a workload
does not exist (404), the answer is malformed, a workload never becomes ready, a stopped workload leaves a pod, one workload of several fails to scale, and a
token or an answer's text reaching a message.

Airbyte 2.5.0 writes its storage key pair and its database password as plain environment values into the specs of its job pods (owner, Nov 26 2026: "A"), so the
pods that ended are deleted. The failures listed before the code was written: a running or waiting job pod is deleted; a finished pod that is no job pod is
deleted, also when the API answers with more than it was asked for; a namespace with no finished job pod fails, or a second deletion does; a refused deletion,
a failed or malformed listing or a pod that stays after its deletion passes; one refused deletion leaves the others undone; a pod that is already gone fails;
and a pod's specification, which holds the values, or a text that is no pod name reaches a message.

Listed after the first review, before the second code: a pod is deleted by name after it was listed, so a waiting pod or a running pod without the job
label that took the name since is deleted; a pod that changed since the listing is deleted as it was, or is left although it still is an ended job pod;
conflicts that never end have no end; a deletion's body is sent as a merge patch; and the deadline holds only the waits between listings, so that slow
requests, one pod after another, or a last sleep run past it.

Listed after the second review, before the third code: a listing that shows nothing left but comes after the deadline passes; and an answer whose ``items`` is
no list, or is missing, is read as no pod, so a deletion or a stop passes while pods may remain.

Listed on Nov 27 2026, before the code, after a review of the stop: a workload that wants a replica but has none ready is never scaled, and the stop passes
while it can still start; a stop passes while a workload still wants a replica; with nothing to scale, a running pod of a sync is not looked for; a stop that
keeps the launcher fails on a pod of its sync; a check that comes after the deadline passes; and a request of the stop can wait past it.

Listed on Nov 27 2026, before the code, after the next review: a Deployment or a StatefulSet that is gone leaves its pods alive, as a background deletion of
Kubernetes does for a while, and the stop passes because it looks for the pods of the controllers that exist only; or it finds a workload's pods by their
names, so a pod that carries the workload's labels under another name is not seen.

Listed on Dec 2 2026, before the code (one assumption: a reply that parses is the answer to the request): a read of the worker answered with another
Deployment's zero counters, or of another kind or namespace, is taken as the worker's, so a run's snapshot misses an inherited worker and its stop scales it
to zero; a bare 404, or one whose Status names another object, is taken as a workload that does not exist; a pod listing that answers with a pod of another
namespace passes a stop; and a list header with a version that is a number or empty, or with the fields of a first page, is taken as a whole list.

Listed on Dec 2 2026, before the code of the next round (three assumptions: a reply that parses answers its request, a missing object or an empty list means
nothing is there, and a step that returned success did what was asked): a NotFound that names the workload under another API group is taken as its absence;
a scale answered 200 with no Scale of that workload, or a workload that a read then shows absent, counts as started; a waiting pod that the listing by its
workload's selector shows without those labels lets a stop pass; and an ended job pod that the job-label listing shows without the label is skipped, so the
deletion passes and sends nothing.

Listed on Dec 2 2026, before the code of round 9 (one assumption: a reply binds its request when its identity fields do): a 404 whose Status says 403 is
taken as the workload's absence; a deletion answered 200 with another object, or a 409 or 404 whose Status names another pod or another code, counts; a
running pod with the job label whose name starts with the release is no pod of a sync, and a pod is a workload's by its name; a listed row with a UID, labels
or a namespace of another type raises a type error that skips the later steps; and the preparation of a request (its certificates) is not counted against the
deadline, so a request is sent after it.
"""

from __future__ import annotations

import email
import http.client
import tempfile
import time
import unittest
from collections.abc import Callable, Mapping
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, urlsplit

from scripts import results
from scripts.stack import groups_k3s
from scripts.stack.group_errors import StartRefused
from scripts.stack.groups import GroupError
from scripts.stack.groups_k3s import (
    ONE_OFF,
    SCALED,
    HttpsTransport,
    KubernetesConfig,
    KubernetesControl,
    config_from_environment,
    object_name,
)
from scripts.stack.limits import parse_limits
from tests.fast.header_secret_support import raised_text, unsafe_values

NAMESPACE = "airbyte_ns"
PLANTED_VALUE = "value-that-must-never-appear"
BODY_TEXT = "body-text-that-must-never-appear"
LIMITS_OF_THE_PLATFORM = """\
host_reserve_mib: 4096
services:
  airbyte_server: {runtime: k3s, group: ingestion, memory_limit_mib: 1024}
  airbyte_worker: {runtime: k3s, group: ingestion, memory_limit_mib: 1024}
  airbyte_workload_launcher: {runtime: k3s, group: ingestion, memory_limit_mib: 512}
  airbyte_workload_api_server: {runtime: k3s, group: ingestion, memory_limit_mib: 512}
  airbyte_cron: {runtime: k3s, group: ingestion, memory_limit_mib: 512}
  airbyte_manifest_server: {runtime: k3s, group: ingestion, memory_limit_mib: 512}
  airbyte_bootloader: {runtime: k3s, group: ingestion, memory_limit_mib: 512}
  airbyte_temporal: {runtime: k3s, group: ingestion, memory_limit_mib: 1024}
  airbyte_temporal_admin: {runtime: k3s, group: ingestion, memory_limit_mib: 256}
  airbyte_minio: {runtime: k3s, group: ingestion, memory_limit_mib: 1024}
  airbyte_minio_create_bucket: {runtime: k3s, group: ingestion, memory_limit_mib: 128}
  airbyte_job_connector: {runtime: k3s, group: ingestion, memory_limit_mib: 1024}
  airbyte_job_check: {runtime: k3s, group: ingestion, memory_limit_mib: 512}
  airbyte_job_discover: {runtime: k3s, group: ingestion, memory_limit_mib: 512}
  airbyte_job_replication: {runtime: k3s, group: ingestion, memory_limit_mib: 1024}
  airbyte_job_sidecar: {runtime: k3s, group: ingestion, memory_limit_mib: 256}
"""


# The fixed text of a stop that no write of its own confirmed: the workloads leave through ``refused`` and never in the text.
UNCONFIRMED_STOP = "^the scale to zero of a k3s workload of the group was not confirmed$"


class Cluster:
    """A stand-in for the Kubernetes API: workloads with a desired and a ready count, pods with a phase, and planted failures by path."""

    def __init__(self, release: str = "airbyte", workloads: Mapping[str, str] | None = None, namespace: str = NAMESPACE) -> None:
        self.namespace = namespace
        kinds = workloads if workloads is not None else {f"{release}-{name.removeprefix('airbyte_').replace('_', '-')}": kind for name, kind in SCALED.items()}
        self.objects: dict[tuple[str, str], dict[str, Any]] = {(kind, name): {"desired": 1, "ready": 1, "rv": 100} for name, kind in kinds.items()}
        # The scales that were sent (path and body) and a hook by object name that runs just before a scale is judged, as a change of the object by another
        # client does: it bumps the object's resource version, so that a scale on the version that was read is stale (a 409).
        self.patches: list[tuple[str, Mapping[str, Any]]] = []
        self.before_scale: dict[str, Callable[[], None]] = {}
        self.pods: dict[str, str] = {}
        self.labels: dict[str, dict[str, str]] = {}
        self.ignores_selector = False
        self.pods_end_after_delete = True
        self.identities: dict[str, tuple[str, str]] = {}
        self.serial = 1
        self.before_delete: dict[str, Callable[[], None]] = {}
        self.bodies: list[Mapping[str, Any] | None] = []
        self.timeouts: list[float | None] = []
        self.time: Clock | None = None
        self.seconds_per_request = 0.0
        self.fail: dict[str, int] = {}
        # A planted whole reply (status and body) to a request whose path holds the part, as ``fail`` plants a bare status.
        self.answers: dict[str, tuple[int, Any]] = {}
        self.ready_after_scale = True
        self.pods_end_after_scale = True
        self.calls: list[tuple[str, str]] = []
        # A read of an object by name answered with another object's reply, by name: ``{"airbyte-worker": "airbyte-server"}``.
        self.answered_by: dict[str, str] = {}
        # Pods of another namespace that a listing of the namespace also holds, by name and phase.
        self.foreign_pods: dict[str, str] = {}
        # Pods that a listing selects by their labels and then shows without them, as a reply that leaves fields out does.
        self.strips_labels: set[str] = set()
        # The next reads of an object by name that a stale cache answers, in order: each is the state that it shows (the object's counts, and its ``rv`` when
        # the reply is of a version other than the first, which no live object has), or None for a well-formed NotFound of an object that is there. A read
        # after them is answered from the object itself.
        self.stale: dict[str, list[dict[str, Any] | None]] = {}

    def job_pod(self, name: str, phase: str) -> None:
        """A pod that Airbyte's launcher started for a job: it carries the label ``airbyte=job-pod``. A name that is used again is a new object."""
        self.put(name, phase, {"airbyte": "job-pod"})

    def put(self, name: str, phase: str, labels: Mapping[str, str]) -> None:
        self.serial += 1
        self.pods[name] = phase
        self.labels[name] = dict(labels)
        self.identities[name] = (f"uid-{self.serial}", str(self.serial))

    def change(self, name: str, phase: str) -> None:
        """The same object in a new version, as after any change of it."""
        self.serial += 1
        self.pods[name] = phase
        self.identities[name] = (self.identity(name)[0], str(self.serial))

    def identity(self, name: str) -> tuple[str, str]:
        return self.identities.get(name, (f"uid-of-{name}", "1"))

    def pod(self, name: str, namespace: str | None = None, phase: str | None = None) -> dict[str, Any]:
        """A pod as the API answers it, in the cluster's namespace unless ``namespace`` names another, with a specification that holds a value as plain
        text."""
        namespace = namespace or self.namespace
        identity = {"uid": self.identity(name)[0], "resourceVersion": self.identity(name)[1]}
        labels = {} if name in self.strips_labels else self.labels.get(name, {})
        return {
            "metadata": {"name": name, "namespace": namespace, **identity, "labels": labels},
            "status": {"phase": phase or self.pods[name]},
            "spec": {"containers": [{"env": [{"name": "STORAGE_KEY", "value": BODY_TEXT}]}]},
        }

    @staticmethod
    def not_found(kind: str, name: str) -> dict[str, Any]:
        """The API's answer to a read of an object that does not exist: a Status of reason NotFound that names the kind and the name that were asked for."""
        return Cluster.failure(404, "NotFound", kind, name)

    @staticmethod
    def failure(code: int, reason: str, kind: str, name: str | None) -> dict[str, Any]:
        """The API's Status of a request that failed: its code and the reason of that code, and details that name the collection, its API group and, for a
        request of one object, its name."""
        details = {"group": "apps" if kind in ("deployments", "statefulsets") else "", "kind": kind} | ({} if name is None else {"name": name})
        return {
            "kind": "Status",
            "apiVersion": "v1",
            "metadata": {},
            "status": "Failure",
            "message": BODY_TEXT,
            "reason": reason,
            "details": details,
            "code": code,
        }

    def deleted(self) -> list[str]:
        return [path.rsplit("/", 1)[-1] for method, path in self.calls if method == "DELETE"]

    def request(self, method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
        self.calls.append((method, path))
        self.timeouts.append(timeout)
        if self.time is not None and self.seconds_per_request:
            if timeout is not None and timeout < self.seconds_per_request:
                self.time.sleep(max(timeout, 0))
                raise GroupError("the Kubernetes API did not answer: TimeoutError")
            self.time.sleep(self.seconds_per_request)
        for part, status in self.fail.items():
            if part in path:
                return status, {"message": BODY_TEXT}
        for part, planted in self.answers.items():
            if part in path:
                return planted
        address = urlsplit(path)
        parts = address.path.split("/")
        if method == "GET" and parts[-1] == "pods":
            wanted = [pair.split("=", 1) for item in parse_qs(address.query).get("labelSelector", []) for pair in item.split(",")]
            if self.ignores_selector:
                wanted = []
            listed = [self.pod(name) for name in sorted(self.pods) if all(self.labels.get(name, {}).get(key) == value for key, value in wanted)]
            listed += [self.pod(name, "default", phase) for name, phase in sorted(self.foreign_pods.items())]
            return 200, {"kind": "PodList", "apiVersion": "v1", "metadata": {"resourceVersion": "1"}, "items": listed}
        if method == "DELETE" and parts[-2] == "pods":
            self.bodies.append(body)
            if hook := self.before_delete.pop(parts[-1], None):
                hook()
            if parts[-1] not in self.pods:
                return 404, self.not_found("pods", parts[-1])
            gone = self.pod(parts[-1])
            # As the real API: a precondition that does not hold is a conflict, and a deletion without one removes whatever holds the name.
            wanted_identity = (body or {}).get("preconditions", {})
            if any(gone["metadata"].get(key) != value for key, value in wanted_identity.items()):
                return 409, self.failure(409, "Conflict", "pods", parts[-1])
            if self.pods_end_after_delete:
                del self.pods[parts[-1]]
            return 200, {"kind": "Pod", "apiVersion": "v1", **gone}
        kind, name = parts[6], parts[7]
        if method == "GET" and name in self.answered_by:
            name = self.answered_by[name]
        found = self.objects.get((kind, name))
        if found is not None:
            found.setdefault("rv", 100)
        shown = found
        if method == "GET" and self.stale.get(name):
            shown = self.stale[name].pop(0)
        if shown is None:
            return 404, self.not_found(kind, name)
        if method == "PATCH":
            if body is None or parts[-1] != "scale" or found is None:
                raise ValueError("a patch must carry a body and address the scale")
            self.patches.append((path, body))
            if hook := self.before_scale.pop(name, None):
                hook()
            # As the API: a scale on a resource version other than the object's now is a conflict, and the object is left as it is.
            wanted_version = (body.get("metadata") or {}).get("resourceVersion")
            if wanted_version is not None and wanted_version != str(found["rv"]):
                return 409, self.failure(409, "Conflict", kind, name)
            # As the API's Scale: its status shows the replicas that the controller shows when the scale comes, not those that the scale will make.
            observed = found.get("observed", found["ready"])
            if found["desired"] != body["spec"]["replicas"]:
                found["rv"] += 1
            found["desired"] = body["spec"]["replicas"]
            if self.ready_after_scale:
                found["ready"] = found["desired"]
            # A scale that the controller has acted on leaves no replica of the earlier scale terminating.
            if self.pods_end_after_scale:
                found.pop("terminating", None)
            if found["desired"] == 0 and self.pods_end_after_scale:
                self.pods = {pod: phase for pod, phase in self.pods.items() if not pod.startswith(f"{name}-")}
            # The API leaves a zero out of the specification of a Scale (its type marks the field omitempty), and always writes the status.
            return 200, {
                "kind": "Scale",
                "apiVersion": "autoscaling/v1",
                "metadata": {"name": name, "namespace": parts[5], "resourceVersion": str(found["rv"])},
                "spec": {"replicas": found["desired"]} if found["desired"] else {},
                "status": {"replicas": observed},
            }
        found = shown
        report: dict[str, Any] = {"replicas": found["desired"]}
        if found["ready"]:
            report["readyReplicas"] = found["ready"]
        if kind == "statefulsets":
            report["availableReplicas"] = found["ready"]
        if "terminating" in found:
            report["terminatingReplicas"] = found["terminating"]
        header = {
            "kind": "StatefulSet" if kind == "statefulsets" else "Deployment",
            "apiVersion": "apps/v1",
            "metadata": {"name": name, "namespace": parts[5], "resourceVersion": str(found.get("rv", 0))},
        }
        if "report" in found:
            return 200, header | {"spec": {"replicas": found["desired"]}} | ({} if found["report"] is None else {"status": found["report"]})
        return 200, header | {"spec": {"replicas": found["desired"]}, "status": report}


class SpecifiedScaleCluster(Cluster):
    """A cluster whose Scale answer for one workload holds ``specification`` in the place of its own."""

    def __init__(self, workload: str, specification: Mapping[str, Any]) -> None:
        super().__init__()
        self.workload, self.specification = workload, specification

    def request(self, method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
        status, answer = super().request(method, path, body, timeout=timeout)
        if method == "PATCH" and f"/{self.workload}/" in path:
            return status, {key: value for key, value in answer.items() if key != "spec"} | dict(self.specification)
        return status, answer


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def control(cluster: Cluster, release: str = "airbyte") -> tuple[KubernetesControl, Clock]:
    clock = Clock()
    config = KubernetesConfig("https://k3s_api:6443", NAMESPACE, release, Path("/run/secrets/k3s_token"), Path("/run/secrets/k3s_ca"))
    return KubernetesControl(config, cluster, clock=clock, sleep=clock.sleep), clock


GROUP = tuple(sorted(parse_limits(LIMITS_OF_THE_PLATFORM).services))
SCALED_ENTRIES = tuple(name for name in GROUP if name in SCALED)


class MappingTest(unittest.TestCase):
    def test_every_k3s_entry_of_the_platform_is_scaled_or_left_alone_and_never_both(self) -> None:
        self.assertEqual(set(GROUP), set(SCALED) | ONE_OFF)
        self.assertEqual(set(), set(SCALED) & ONE_OFF)

    def test_an_object_is_named_by_the_release_and_the_entry_with_dashes(self) -> None:
        self.assertEqual("airbyte-workload-api-server", object_name("airbyte", "airbyte_workload_api_server"))
        self.assertEqual("stage-server", object_name("stage", "airbyte_server"))

    def test_the_object_store_is_a_stateful_set_and_the_other_scaled_workloads_are_deployments(self) -> None:
        self.assertEqual("statefulsets", SCALED["airbyte_minio"])
        self.assertEqual({"deployments"}, {kind for name, kind in SCALED.items() if name != "airbyte_minio"})


class ReportRowsTest(unittest.TestCase):
    """Every end of the group command names the workloads of its start and its stop as rows of the result table, built from ``results.GROUP_WORKLOADS``."""

    def test_each_scaled_workload_has_its_warning_row_in_each_family_of_the_report(self) -> None:
        """A ninth workload with no row would raise at the end of a start that failed after its scales, and the report would be lost."""
        self.assertEqual(tuple(sorted(SCALED)), results.GROUP_WORKLOADS)
        for start in results.GROUP_REPORTS:
            for name in SCALED:
                with self.subTest(start=start, name=name):
                    self.assertIn(f"{start}{name}", results.WARNINGS)
                    self.assertEqual(0, results.TABLE[f"{start}{name}"].status)


class ConfigTest(unittest.TestCase):
    def test_no_namespace_means_no_control(self) -> None:
        self.assertIsNone(config_from_environment({}))

    def test_the_defaults_are_the_release_airbyte_and_the_secret_files_of_the_container(self) -> None:
        config = config_from_environment({"STACK_K3S_NAMESPACE": "airbyte"})
        if config is None:
            self.fail("the namespace is named, so there must be a configuration")
        self.assertEqual(("https://k3s_api:6443", "airbyte", "airbyte"), (config.api, config.namespace, config.release))
        self.assertEqual((Path("/run/secrets/k3s_token"), Path("/run/secrets/k3s_ca")), (config.token_file, config.ca_file))

    def test_a_value_that_is_not_a_name_or_an_https_address_is_refused(self) -> None:
        for key, value in (
            ("STACK_K3S_NAMESPACE", "a/b"),
            ("STACK_K3S_NAMESPACE", "A"),
            ("STACK_K3S_RELEASE", "a b"),
            ("STACK_K3S_API", "http://k3s_api:6443"),
        ):
            with self.subTest(key=key, value=value), self.assertRaisesRegex(GroupError, key):
                config_from_environment({"STACK_K3S_NAMESPACE": "airbyte", key: value})


class StartTest(unittest.TestCase):
    def test_start_scales_each_scaled_workload_to_one_and_leaves_the_one_off_entries_alone(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        kubernetes, _ = control(cluster)
        kubernetes.start(GROUP, 60)
        self.assertEqual({1}, {found["desired"] for found in cluster.objects.values()})
        patched = [path for method, path in cluster.calls if method == "PATCH"]
        self.assertEqual(len(SCALED), len(patched))
        self.assertTrue(all(path.endswith("/scale") for path in patched))

    def test_a_start_refuses_a_workload_that_wants_more_than_one_replica_and_scales_nothing(self) -> None:
        """Round 2, item 3: two replicas of the server ran before the run, and the start scaled them to one (and the run passed its setup). A start that would
        scale a workload down is refused before it scales any."""
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-server")].update(desired=2, ready=2)
        kubernetes, _ = control(cluster)
        with self.assertRaises(StartRefused) as caught:
            kubernetes.start(GROUP, 60)
        self.assertEqual(groups_k3s.START_SCALES_DOWN, str(caught.exception), "one fixed line, which says that nothing was scaled")
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"], "not one workload was scaled")
        self.assertEqual({"desired": 2, "ready": 2, "rv": 100}, cluster.objects[("deployments", "airbyte-server")])

    def test_a_start_refuses_a_stateful_workload_that_wants_more_than_one_replica_too(self) -> None:
        cluster = Cluster()
        cluster.objects[("statefulsets", "airbyte-minio")].update(desired=3, ready=3)
        kubernetes, _ = control(cluster)
        with self.assertRaises(StartRefused) as caught:
            kubernetes.start(GROUP, 60)
        self.assertEqual(groups_k3s.START_SCALES_DOWN, str(caught.exception))
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_a_workload_that_wants_one_replica_already_is_left_at_one(self) -> None:
        cluster = Cluster()
        kubernetes, _ = control(cluster)
        kubernetes.start(GROUP, 60)
        self.assertEqual({1}, {found["desired"] for found in cluster.objects.values()})

    def test_a_read_of_the_replicas_that_fails_refuses_the_start_before_a_scale(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.answered_by["airbyte-worker"] = "airbyte-server"
        kubernetes, _ = control(cluster)
        with self.assertRaises(GroupError):
            kubernetes.start(GROUP, 60)
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_a_workload_that_does_not_exist_refuses_the_start_with_the_fixed_line_and_scales_nothing(self) -> None:
        """Round 3 (rule b): a 404 for a workload that the group defines is no whole answer, whether the workload is absent or the reply is a stale one, so the
        start is refused before it scales any workload."""
        cluster = Cluster()
        del cluster.objects[("statefulsets", "airbyte-minio")]
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        kubernetes, _ = control(cluster)
        with self.assertRaises(StartRefused) as caught:
            kubernetes.start(GROUP, 60)
        self.assertEqual(groups_k3s.START_UNREAD, str(caught.exception))
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_a_group_with_none_of_its_workloads_in_the_cluster_is_refused_with_the_fixed_line(self) -> None:
        cluster = Cluster(workloads={})
        kubernetes, _ = control(cluster)
        with self.assertRaises(StartRefused) as caught:
            kubernetes.start(GROUP, 60)
        self.assertEqual(groups_k3s.START_UNREAD, str(caught.exception))
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_one_stale_well_formed_404_for_a_server_with_two_replicas_refuses_the_start_and_scales_nothing(self) -> None:
        """Round 3, finding 2: with two replicas of the server that ran before the run, one stale NotFound on the read before the start made the read skip the
        server, and the start scaled it to one."""
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-server")].update(desired=2, ready=2)
        cluster.stale["airbyte-server"] = [None]
        kubernetes, _ = control(cluster)
        with self.assertRaises(StartRefused) as caught:
            kubernetes.start(GROUP, 60)
        self.assertEqual(groups_k3s.START_UNREAD, str(caught.exception))
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])
        self.assertEqual({"desired": 2, "ready": 2, "rv": 100}, cluster.objects[("deployments", "airbyte-server")])

    def test_one_stale_reply_of_one_replica_for_a_server_with_two_replicas_refuses_the_start_and_scales_nothing(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-server")].update(desired=2, ready=2)
        cluster.stale["airbyte-server"] = [{"desired": 1, "ready": 1}]
        kubernetes, _ = control(cluster)
        with self.assertRaises(StartRefused) as caught:
            kubernetes.start(GROUP, 60)
        self.assertEqual(groups_k3s.START_UNREAD, str(caught.exception))
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_a_stale_reply_in_the_second_read_refuses_the_start_too(self) -> None:
        """The two reads are each of every workload of the group: a stale answer in either one makes them differ."""
        for position in range(2):
            cluster = Cluster()
            for found in cluster.objects.values():
                found.update(desired=0, ready=0)
            cluster.objects[("deployments", "airbyte-server")].update(desired=2, ready=2)
            replies: list[dict[str, Any] | None] = [*([{"desired": 2, "ready": 2}] * position), {"desired": 0, "ready": 0}]
            cluster.stale["airbyte-server"] = replies
            kubernetes, _ = control(cluster)
            with self.subTest(position=position), self.assertRaises(GroupError):
                kubernetes.start(GROUP, 60)
            self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_a_workload_that_changes_between_the_two_reads_refuses_the_start(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.stale["airbyte-worker"] = [{"desired": 0, "ready": 0}]
        cluster.objects[("deployments", "airbyte-worker")].update(desired=1, ready=1)
        kubernetes, _ = control(cluster)
        with self.assertRaises(StartRefused) as caught:
            kubernetes.start(GROUP, 60)
        self.assertEqual(groups_k3s.START_UNREAD, str(caught.exception))
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_every_workload_of_the_group_is_read_twice_before_a_scale_and_two_whole_agreeing_reads_start_the_group(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        kubernetes, _ = control(cluster)
        kubernetes.start(GROUP, 60)
        first_scale = next(number for number, (method, _) in enumerate(cluster.calls) if method == "PATCH")
        reads = [path for method, path in cluster.calls[:first_scale] if method == "GET"]
        self.assertEqual(len(SCALED) * 2, len(reads))
        self.assertEqual({2}, {reads.count(path) for path in reads})
        self.assertEqual({1}, {found["desired"] for found in cluster.objects.values()})

    def test_a_read_that_fails_in_the_preflight_refuses_the_start_naming_the_status_and_no_text_of_the_answer(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.fail["deployments/airbyte-server"] = 500
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "airbyte-server: HTTP 500") as caught:
            kubernetes.start(GROUP, 60)
        self.assertNotIn(BODY_TEXT, str(caught.exception))
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_a_workload_that_never_becomes_ready_fails_at_the_deadline_naming_it(self) -> None:
        cluster = Cluster()
        cluster.ready_after_scale = False
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        kubernetes, clock = control(cluster)
        with self.assertRaisesRegex(GroupError, r"airbyte-cron: ready 0 of 1") as caught:
            kubernetes.start(GROUP, 30)
        self.assertGreaterEqual(clock.now, 30)
        self.assertIn("after 30 seconds", str(caught.exception))

    def test_a_refused_token_fails_naming_the_workload_and_the_status_and_no_text_of_the_answer(self) -> None:
        for status in (401, 403, 500):
            cluster = Cluster()
            cluster.fail["airbyte-worker/scale"] = status
            kubernetes, _ = control(cluster)
            with self.subTest(status=status), self.assertRaises(GroupError) as caught:
                kubernetes.start(GROUP, 60)
            self.assertIn(f"airbyte-worker: HTTP {status}", str(caught.exception))
            self.assertNotIn(BODY_TEXT, str(caught.exception))


class RunnerStartTest(unittest.TestCase):
    """Round 4: a runner's start owns only what it scaled up from zero itself. The control returns exactly those workloads, from its own two whole, agreeing
    reads, and in the runner's mode it refuses (before any scale) when any workload of the group already wants or shows a replica in either read."""

    @staticmethod
    def at_zero() -> Cluster:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        return cluster

    def test_a_start_returns_the_workloads_that_it_scaled_up_from_zero(self) -> None:
        cluster = self.at_zero()
        kubernetes, _ = control(cluster)
        self.assertEqual(sorted(SCALED), kubernetes.start(GROUP, 60))

    def test_a_start_that_scales_two_of_three_workloads_from_zero_returns_those_two_and_not_the_one_that_wanted_a_replica(self) -> None:
        cluster = self.at_zero()
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
        kubernetes, _ = control(cluster)
        scaled = kubernetes.start(["airbyte_server", "airbyte_worker", "airbyte_cron"], 60)
        self.assertEqual(["airbyte_cron", "airbyte_worker"], scaled)

    def test_a_workload_that_wants_none_and_only_has_a_replica_that_terminates_is_one_that_the_start_scaled_up_from_zero(self) -> None:
        """A replica that only terminates (a stop that is winding down) runs nothing: the start that brings the workload up scaled it up from zero, as the
        Scale answer confirms with no replica shown. The runner's mode refuses it all the same (``test_the_runners_mode_refuses...``)."""
        cluster = self.at_zero()
        cluster.objects[("deployments", "airbyte-server")].update(terminating=1)
        kubernetes, _ = control(cluster)
        scaled = kubernetes.start(["airbyte_server", "airbyte_worker"], 60)
        self.assertEqual(["airbyte_server", "airbyte_worker"], scaled)

    def test_a_workload_that_wants_none_and_has_none_ready_but_whose_scale_answer_shows_a_replica_is_not_scaled_up_from_zero(self) -> None:
        cluster = self.at_zero()
        cluster.objects[("deployments", "airbyte-server")].update(observed=1)
        kubernetes, _ = control(cluster)
        unconfirmed: list[str] = []
        scaled = kubernetes.start(["airbyte_server", "airbyte_worker"], 60, unconfirmed=unconfirmed)
        self.assertEqual(["airbyte_worker"], scaled)
        self.assertEqual(["airbyte_server"], unconfirmed)

    def test_the_runners_mode_refuses_a_group_in_which_any_workload_wants_or_shows_a_replica_and_scales_nothing(self) -> None:
        """Round 4, finding 1: a stale all-zero preflight, then the start's own two whole reads show the server at one: the start refused for it and the run
        owned a workload that it did not start."""
        for name, state in (
            ("wants one, ready", {"desired": 1, "ready": 1}),
            ("wants one, not ready", {"desired": 1, "ready": 0}),
            ("wants none, one ready", {"desired": 0, "ready": 1}),
            ("wants none, one terminating", {"desired": 0, "ready": 0, "terminating": 1}),
        ):
            with self.subTest(state=name):
                cluster = self.at_zero()
                cluster.objects[("deployments", "airbyte-server")].update(state)
                kubernetes, _ = control(cluster)
                scaled: list[str] = []
                with self.assertRaises(StartRefused) as caught:
                    kubernetes.start(GROUP, 60, refuse_live=True, scaled=scaled)
                self.assertEqual(groups_k3s.START_LIVE, str(caught.exception))
                self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"], "not one workload was scaled")
                self.assertEqual([], scaled)

    def test_the_runners_mode_starts_a_group_that_reads_at_zero_twice_and_returns_every_workload(self) -> None:
        cluster = self.at_zero()
        kubernetes, _ = control(cluster)
        scaled: list[str] = []
        self.assertEqual(sorted(SCALED), kubernetes.start(GROUP, 60, refuse_live=True, scaled=scaled))
        self.assertEqual(sorted(SCALED), sorted(scaled))
        self.assertEqual({1}, {found["desired"] for found in cluster.objects.values()})

    def test_the_mode_that_is_not_the_runners_still_leaves_a_workload_at_one_and_does_not_return_it(self) -> None:
        cluster = self.at_zero()
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
        kubernetes, _ = control(cluster)
        self.assertNotIn("airbyte_server", kubernetes.start(GROUP, 60))

    def test_a_start_that_fails_after_its_scales_went_out_tells_which_it_sent(self) -> None:
        """A failure part way is not a refusal: the caller needs the workloads whose scale went out, and none that were refused or never asked."""
        cluster = self.at_zero()
        cluster.ready_after_scale = False
        kubernetes, _ = control(cluster)
        scaled: list[str] = []
        with self.assertRaises(GroupError):
            kubernetes.start(GROUP, 30, scaled=scaled)
        self.assertEqual(sorted(SCALED), sorted(scaled), "every workload was scaled and none became ready")

    def test_a_refusal_that_names_another_workload_leaves_the_scale_unconfirmed_and_never_drops_it(self) -> None:
        """Round 5, finding 4: a 403 whose Status names another workload is no answer about this one. The scale may have landed, so it is neither reported as
        scaled nor dropped: it is on the list of the scales that the start could not confirm."""
        cluster = self.at_zero()
        cluster.answers["airbyte-worker/scale"] = (403, Cluster.failure(403, "Forbidden", "deployments", "airbyte-server"))
        kubernetes, _ = control(cluster)
        scaled: list[str] = []
        unconfirmed: list[str] = []
        with self.assertRaises(GroupError):
            kubernetes.start(GROUP, 60, scaled=scaled, unconfirmed=unconfirmed)
        self.assertNotIn("airbyte_worker", scaled)
        self.assertEqual(["airbyte_worker"], unconfirmed)

    def test_a_refusal_that_names_the_workload_is_neither_scaled_nor_unconfirmed(self) -> None:
        cluster = self.at_zero()
        cluster.answers["airbyte-worker/scale"] = (403, Cluster.failure(403, "Forbidden", "deployments", "airbyte-worker"))
        kubernetes, _ = control(cluster)
        scaled: list[str] = []
        unconfirmed: list[str] = []
        with self.assertRaises(GroupError):
            kubernetes.start(GROUP, 60, scaled=scaled, unconfirmed=unconfirmed)
        self.assertEqual(sorted(set(SCALED) - {"airbyte_worker"}), sorted(scaled))
        self.assertEqual([], unconfirmed)

    def test_a_scale_whose_reply_was_cut_or_is_no_answer_of_the_api_is_unconfirmed_never_scaled(self) -> None:
        for name, planted in (
            ("a bare 403", (403, {"message": BODY_TEXT})),
            ("a 500", (500, {"message": BODY_TEXT})),
            ("a 400 with a Status of the right workload but no reason", (400, Cluster.failure(400, "BadRequest", "deployments", "airbyte-worker"))),
            ("a 200 that is no Scale", (200, {"kind": "Status"})),
        ):
            with self.subTest(reply=name):
                cluster = self.at_zero()
                cluster.answers["airbyte-worker/scale"] = planted
                kubernetes, _ = control(cluster)
                scaled: list[str] = []
                unconfirmed: list[str] = []
                with self.assertRaises(GroupError):
                    kubernetes.start(GROUP, 60, scaled=scaled, unconfirmed=unconfirmed)
                self.assertNotIn("airbyte_worker", scaled)
                self.assertEqual(["airbyte_worker"], unconfirmed)

    def test_a_scale_whose_request_raised_is_unconfirmed_never_scaled(self) -> None:
        cluster = self.at_zero()
        kubernetes, _ = control(cluster)
        request = cluster.request

        def cut(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if method == "PATCH" and "airbyte-worker" in path:
                request(method, path, body, timeout=timeout)
                raise GroupError("the Kubernetes API did not answer: TimeoutError")
            return request(method, path, body, timeout=timeout)

        kubernetes.transport = mock.Mock(request=cut)
        scaled: list[str] = []
        unconfirmed: list[str] = []
        with self.assertRaises(GroupError):
            kubernetes.start(GROUP, 60, scaled=scaled, unconfirmed=unconfirmed)
        self.assertEqual(1, cluster.objects[("deployments", "airbyte-worker")]["desired"], "the scale landed although its reply was cut")
        self.assertNotIn("airbyte_worker", scaled)
        self.assertEqual(["airbyte_worker"], unconfirmed)

    def test_a_scale_whose_answer_shows_a_replica_is_no_scale_from_zero_when_both_reads_were_stale_zeros(self) -> None:
        """Round 5, finding 6: both reads of the start showed the inherited server at zero (stale replies), so it counted as scaled from zero and the run's
        stop took it to zero. The Scale answer shows the replicas that the controller showed when the scale came: one is no workload brought up from zero."""
        cluster = self.at_zero()
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
        cluster.stale["airbyte-server"] = [{"desired": 0, "ready": 0}, {"desired": 0, "ready": 0}]
        kubernetes, _ = control(cluster)
        scaled: list[str] = []
        unconfirmed: list[str] = []
        with self.assertRaisesRegex(GroupError, "airbyte-server: HTTP 409"):
            kubernetes.start(GROUP, 60, refuse_live=True, scaled=scaled, unconfirmed=unconfirmed)
        self.assertNotIn("airbyte_server", scaled)
        self.assertEqual(["airbyte_server"], unconfirmed)
        self.assertEqual(sorted(set(SCALED) - {"airbyte_server"}), sorted(scaled))

    def test_every_scale_that_the_api_answered_whole_with_no_replica_shown_is_scaled_and_none_is_unconfirmed(self) -> None:
        cluster = self.at_zero()
        kubernetes, _ = control(cluster)
        scaled: list[str] = []
        unconfirmed: list[str] = []
        self.assertEqual(sorted(SCALED), kubernetes.start(GROUP, 60, refuse_live=True, scaled=scaled, unconfirmed=unconfirmed))
        self.assertEqual(sorted(SCALED), sorted(scaled))
        self.assertEqual([], unconfirmed)

    def test_every_refusal_of_a_start_is_one_fixed_line_that_holds_no_namespace_no_name_and_no_count(self) -> None:
        """Round 4: the line of a refused start is fixed text, so a caller (and the error table that takes it) needs no value."""
        cases: dict[str, Callable[[Cluster], object]] = {
            "two replicas": lambda cluster: cluster.objects[("deployments", "airbyte-server")].update(desired=2, ready=2),
            "a workload that is absent": lambda cluster: cluster.objects.pop(("deployments", "airbyte-server")),
        }
        for name, prepare in cases.items():
            with self.subTest(refusal=name):
                cluster = self.at_zero()
                prepare(cluster)
                kubernetes, _ = control(cluster)
                with self.assertRaises(StartRefused) as caught:
                    kubernetes.start(GROUP, 60)
                text = str(caught.exception)
                self.assertIn(text, (groups_k3s.START_SCALES_DOWN, groups_k3s.START_UNREAD))
                for value in (NAMESPACE, "airbyte-server", "airbyte_server", "2"):
                    self.assertNotIn(value, text)

    def test_a_workload_that_wants_no_replica_but_shows_one_in_its_status_is_observed_as_running(self) -> None:
        """Round 4, finding 3: ``observe`` ignored the status counter that ``stop`` counts."""
        cluster = self.at_zero()
        cluster.objects[("deployments", "airbyte-server")].update(terminating=1)
        kubernetes, _ = control(cluster)
        live, unconfirmed = kubernetes.observe(["airbyte_server", "airbyte_worker"])
        self.assertEqual((frozenset({"airbyte_server"}), frozenset()), (live, unconfirmed))


class ConditionalWriteTest(unittest.TestCase):
    """Round 6, finding 1: every scale request is a write on the resource version of the read that allowed it, so a stale read cannot let a start claim a
    workload that already wanted a replica: the API refuses a stale write (409 Conflict) and the start claims nothing for it."""

    @staticmethod
    def at_zero() -> Cluster:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        return cluster

    def test_every_scale_of_a_start_and_of_a_stop_names_the_resource_version_of_the_read_that_allowed_it(self) -> None:
        cluster = self.at_zero()
        for number, found in enumerate(cluster.objects.values()):
            found["rv"] = 200 + number
        versions = {name: str(found["rv"]) for (_, name), found in cluster.objects.items()}
        kubernetes, _ = control(cluster)
        kubernetes.start(GROUP, 60)
        self.assertEqual(len(SCALED), len(cluster.patches))
        for path, body in cluster.patches:
            self.assertEqual({"metadata": {"resourceVersion": versions[path.split("/")[-2]]}, "spec": {"replicas": 1}}, body)
        cluster.patches.clear()
        read = {name: str(found["rv"]) for (_, name), found in cluster.objects.items()}
        kubernetes.stop(GROUP, 60)
        self.assertEqual(len(SCALED), len(cluster.patches))
        for path, body in cluster.patches:
            self.assertEqual({"metadata": {"resourceVersion": read[path.split("/")[-2]]}, "spec": {"replicas": 0}}, body)

    def test_stale_zero_reads_of_a_server_that_wants_a_replica_and_shows_none_let_the_start_claim_nothing_for_it(self) -> None:
        """Both preflight reads were stale and showed the server at zero; it wanted one replica, with none observed yet, so the Scale answer showed none too.
        The write on the stale version is refused: the start claims nothing for the server and the server keeps its replica."""
        cluster = self.at_zero()
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=0, observed=0)
        cluster.stale["airbyte-server"] = [{"desired": 0, "ready": 0}, {"desired": 0, "ready": 0}]
        kubernetes, _ = control(cluster)
        scaled: list[str] = []
        unconfirmed: list[str] = []
        with self.assertRaises(GroupError):
            kubernetes.start(GROUP, 60, refuse_live=True, scaled=scaled, unconfirmed=unconfirmed)
        self.assertNotIn("airbyte_server", scaled)
        self.assertEqual(["airbyte_server"], unconfirmed)
        self.assertEqual(sorted(set(SCALED) - {"airbyte_server"}), sorted(scaled))
        self.assertEqual(1, cluster.objects[("deployments", "airbyte-server")]["desired"])
        (sent,) = [body for path, body in cluster.patches if "airbyte-server/" in path]
        self.assertEqual("0", sent["metadata"]["resourceVersion"], "the scale was a write on the version that the stale read showed")

    def test_a_workload_that_changed_between_the_read_and_the_scale_is_not_claimed_and_is_named(self) -> None:
        cluster = self.at_zero()
        found = cluster.objects[("deployments", "airbyte-worker")]
        cluster.before_scale["airbyte-worker"] = lambda: found.update(desired=1, ready=1, rv=found["rv"] + 1)
        kubernetes, _ = control(cluster)
        scaled: list[str] = []
        unconfirmed: list[str] = []
        with self.assertRaisesRegex(GroupError, "airbyte-worker: HTTP 409"):
            kubernetes.start(GROUP, 60, scaled=scaled, unconfirmed=unconfirmed)
        self.assertNotIn("airbyte_worker", scaled)
        self.assertEqual(["airbyte_worker"], unconfirmed)

    def test_a_reply_that_is_not_the_conditional_writes_own_success_claims_nothing(self) -> None:
        """A 200 whose Scale shows the version that was sent is no write of this request (the object was not changed by it)."""
        cluster = self.at_zero()
        request = cluster.request

        def same_version(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            status, answer = request(method, path, body, timeout=timeout)
            if method == "PATCH" and "airbyte-worker/" in path:
                answer["metadata"]["resourceVersion"] = body["metadata"]["resourceVersion"] if body else ""
            return status, answer

        kubernetes, _ = control(cluster)
        kubernetes.transport = mock.Mock(request=same_version)
        scaled: list[str] = []
        unconfirmed: list[str] = []
        kubernetes.start(GROUP, 60, scaled=scaled, unconfirmed=unconfirmed)
        self.assertNotIn("airbyte_worker", scaled)
        self.assertEqual(["airbyte_worker"], unconfirmed)

    def test_a_stop_whose_scale_is_refused_as_stale_reads_the_workload_again_and_scales_it_on_the_version_that_it_then_shows(self) -> None:
        cluster = Cluster()
        found = cluster.objects[("deployments", "airbyte-worker")]
        cluster.before_scale["airbyte-worker"] = lambda: found.update(rv=found["rv"] + 1)
        kubernetes, _ = control(cluster)
        stopped = kubernetes.stop(GROUP, 60)
        self.assertIn("airbyte_worker", stopped)
        self.assertEqual({0}, {item["desired"] for item in cluster.objects.values()})
        worker = [body for path, body in cluster.patches if "airbyte-worker/" in path]
        self.assertEqual(2, len(worker), "the first scale was stale, the second is on the version that the new read showed")
        self.assertNotEqual(worker[0]["metadata"]["resourceVersion"], worker[1]["metadata"]["resourceVersion"])

    def test_a_stop_whose_scales_are_always_stale_ends_at_its_deadline_naming_the_workload(self) -> None:
        cluster = Cluster()
        found = cluster.objects[("deployments", "airbyte-worker")]
        request = cluster.request

        def changing(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if method == "PATCH" and "airbyte-worker/" in path:
                found["rv"] += 1
            return request(method, path, body, timeout=timeout)

        kubernetes, clock = control(cluster)
        kubernetes.transport = mock.Mock(request=changing)
        with self.assertRaisesRegex(GroupError, "airbyte-worker: wants 1"):
            kubernetes.stop(GROUP, 30)
        self.assertGreaterEqual(clock.now, 30)

    def test_a_refused_scale_of_a_stop_is_named_whatever_a_later_read_shows(self) -> None:
        """Round 6, finding 3: ``refused`` holds each workload whose scale to zero the API refused, for the caller that names it."""
        cluster = Cluster()
        cluster.answers["airbyte-worker/scale"] = (403, Cluster.failure(403, "Forbidden", "deployments", "airbyte-worker"))
        kubernetes, _ = control(cluster)
        refused: list[str] = []
        with self.assertRaisesRegex(GroupError, "airbyte-worker: HTTP 403"):
            kubernetes.stop(GROUP, 30, refused=refused)
        self.assertEqual(["airbyte_worker"], refused)


class StopCreditTest(unittest.TestCase):
    """Round 7, findings 1 and 3: a stop credits a workload only when its conditional write succeeded with a new resource version; every other outcome of a
    workload that wanted a replica is refused and named, and the stop does not return while any is."""

    @staticmethod
    def worker(cluster: Cluster) -> dict[str, Any]:
        return cluster.objects[("deployments", "airbyte-worker")]

    @staticmethod
    def reply_to_the_workers_scale(cluster: Cluster, kubernetes: KubernetesControl, reply: Callable[[int, Any, Mapping[str, Any]], tuple[int, Any]]) -> None:
        request = cluster.request

        def changed(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            status, answer = request(method, path, body, timeout=timeout)
            if method == "PATCH" and "airbyte-worker/" in path and body is not None:
                return reply(status, answer, body)
            return status, answer

        kubernetes.transport = mock.Mock(request=changed)

    def test_a_conflict_followed_by_a_read_at_zero_credits_nothing_and_names_the_workload(self) -> None:
        """Another client (or a stale cache) shows the workload at zero after the 409: this stop did not write it, so it is refused and the stop fails."""
        cluster = Cluster()
        found = self.worker(cluster)
        cluster.before_scale["airbyte-worker"] = lambda: found.update(desired=0, ready=0, rv=found["rv"] + 1)
        kubernetes, _ = control(cluster)
        refused: list[str] = []
        with self.assertRaisesRegex(GroupError, UNCONFIRMED_STOP):
            kubernetes.stop(GROUP, 60, refused=refused)
        self.assertEqual(["airbyte_worker"], refused)

    def test_a_scale_answered_404_credits_nothing_and_names_the_workload(self) -> None:
        cluster = Cluster()
        kubernetes, _ = control(cluster)

        def gone(status: int, answer: Any, body: Mapping[str, Any]) -> tuple[int, Any]:
            self.worker(cluster).update(desired=0, ready=0, rv=500)
            return 404, Cluster.not_found("deployments", "airbyte-worker")

        self.reply_to_the_workers_scale(cluster, kubernetes, gone)
        refused: list[str] = []
        with self.assertRaisesRegex(GroupError, UNCONFIRMED_STOP):
            kubernetes.stop(GROUP, 60, refused=refused)
        self.assertEqual(["airbyte_worker"], refused)

    def test_a_scale_answered_200_at_zero_with_the_version_that_was_sent_credits_nothing_and_names_the_workload(self) -> None:
        cluster = Cluster()
        kubernetes, _ = control(cluster)

        def unchanged(status: int, answer: Any, body: Mapping[str, Any]) -> tuple[int, Any]:
            answer["metadata"]["resourceVersion"] = body["metadata"]["resourceVersion"]
            return status, answer

        self.reply_to_the_workers_scale(cluster, kubernetes, unchanged)
        refused: list[str] = []
        with self.assertRaisesRegex(GroupError, UNCONFIRMED_STOP):
            kubernetes.stop(GROUP, 60, refused=refused)
        self.assertEqual(["airbyte_worker"], refused)

    def test_a_stop_that_succeeds_for_every_workload_returns_those_that_it_wrote_and_refuses_none(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        self.worker(cluster).update(desired=1, ready=1)
        kubernetes, _ = control(cluster)
        refused: list[str] = []
        self.assertEqual(["airbyte_worker"], kubernetes.stop(GROUP, 60, refused=refused))
        self.assertEqual([], refused)

    def test_a_conflict_whose_new_read_is_a_stale_zero_is_retried_on_the_version_of_the_read_that_shows_the_replica(self) -> None:
        cluster = Cluster()
        found = self.worker(cluster)
        cluster.before_scale["airbyte-worker"] = lambda: found.update(rv=found["rv"] + 1)
        # The first view is the live one; the read after the conflict is a stale zero; the read-back shows the replica again.
        cluster.stale["airbyte-worker"] = [{"desired": 1, "ready": 1, "rv": 100}, {"desired": 0, "ready": 0}]
        kubernetes, clock = control(cluster)
        refused: list[str] = []
        stopped = kubernetes.stop(GROUP, 60, refused=refused)
        self.assertIn("airbyte_worker", stopped)
        self.assertEqual([], refused)
        self.assertEqual({0}, {item["desired"] for item in cluster.objects.values()})
        self.assertLess(clock.now, 60, "the retry did not wait for the deadline")
        self.assertEqual(["100", "101"], [body["metadata"]["resourceVersion"] for path, body in cluster.patches if "airbyte-worker/" in path])

    def test_a_conflict_whose_new_read_shows_the_replica_is_retried_on_its_version_although_the_read_back_is_a_stale_zero(self) -> None:
        cluster = Cluster()
        found = self.worker(cluster)
        cluster.before_scale["airbyte-worker"] = lambda: found.update(rv=found["rv"] + 1)
        # The first view and the read after the conflict are live; the read-back that follows is a stale zero.
        cluster.stale["airbyte-worker"] = [{"desired": 1, "ready": 1, "rv": 100}, {"desired": 1, "ready": 1, "rv": 101}, {"desired": 0, "ready": 0}]
        kubernetes, clock = control(cluster)
        refused: list[str] = []
        self.assertIn("airbyte_worker", kubernetes.stop(GROUP, 60, refused=refused))
        self.assertEqual([], refused)
        self.assertLess(clock.now, 60)
        self.assertEqual(["100", "101"], [body["metadata"]["resourceVersion"] for path, body in cluster.patches if "airbyte-worker/" in path])

    def test_a_first_view_that_is_a_stale_zero_of_a_workload_that_wants_a_replica_is_scaled_on_the_version_of_a_later_read(self) -> None:
        cluster = Cluster()
        cluster.stale["airbyte-worker"] = [{"desired": 0, "ready": 0}]
        kubernetes, clock = control(cluster)
        refused: list[str] = []
        stopped = kubernetes.stop(GROUP, 60, refused=refused)
        self.assertIn("airbyte_worker", stopped)
        self.assertEqual([], refused)
        self.assertEqual(0, self.worker(cluster)["desired"])
        self.assertLess(clock.now, 60)

    def test_a_workload_whose_writes_are_refused_as_stale_until_the_deadline_is_refused_and_named(self) -> None:
        cluster = Cluster()
        found = self.worker(cluster)
        request = cluster.request

        def changing(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if method == "PATCH" and "airbyte-worker/" in path:
                found["rv"] += 1
            return request(method, path, body, timeout=timeout)

        kubernetes, _ = control(cluster)
        kubernetes.transport = mock.Mock(request=changing)
        refused: list[str] = []
        with self.assertRaisesRegex(GroupError, "airbyte-worker: wants 1"):
            kubernetes.stop(GROUP, 30, refused=refused)
        self.assertEqual(["airbyte_worker"], refused)

    def test_a_workload_that_was_scaled_but_still_shows_a_pod_at_the_deadline_is_refused_and_named(self) -> None:
        cluster = Cluster()
        cluster.put("airbyte-worker-abc", "Running", deployment_labels("worker"))
        cluster.pods_end_after_scale = False
        kubernetes, _ = control(cluster)
        refused: list[str] = []
        with self.assertRaisesRegex(GroupError, r"airbyte-worker-abc \(Running\)"):
            kubernetes.stop(GROUP, 30, refused=refused)
        self.assertEqual(["airbyte_worker"], refused)


class StopTest(unittest.TestCase):
    def test_stop_scales_to_zero_and_waits_until_the_pods_are_gone(self) -> None:
        cluster = Cluster()
        cluster.put("airbyte-worker-abc", "Running", deployment_labels("worker"))
        cluster.put("airbyte-server-def", "Running", deployment_labels("server"))
        kubernetes, _ = control(cluster)
        kubernetes.stop(GROUP, 60)
        self.assertEqual({0}, {found["desired"] for found in cluster.objects.values()})
        self.assertEqual({}, cluster.pods)

    def test_a_pod_that_does_not_end_fails_at_the_deadline_naming_the_pod_and_its_phase(self) -> None:
        cluster = Cluster()
        cluster.put("airbyte-worker-abc", "Running", deployment_labels("worker"))
        cluster.pods_end_after_scale = False
        kubernetes, clock = control(cluster)
        with self.assertRaisesRegex(GroupError, r"airbyte-worker-abc \(Running\)"):
            kubernetes.stop(GROUP, 30)
        self.assertGreaterEqual(clock.now, 30)

    def test_a_job_pod_of_a_sync_is_waited_for_and_a_finished_pod_is_not(self) -> None:
        cluster = Cluster()
        cluster.job_pod("replication-job-1-attempt-0", "Running")
        cluster.put("airbyte-bootloader", "Succeeded", {})
        cluster.job_pod("replication-job-0-attempt-0", "Failed")
        cluster.pods_end_after_scale = False
        kubernetes, _ = control(cluster)
        with self.assertRaises(GroupError) as caught:
            kubernetes.stop(GROUP, 30)
        self.assertIn("replication-job-1-attempt-0 (Running)", str(caught.exception))
        self.assertNotIn("bootloader", str(caught.exception))
        self.assertNotIn("replication-job-0", str(caught.exception))

    def test_a_scale_that_fails_for_one_workload_still_scales_the_others_and_then_fails(self) -> None:
        cluster = Cluster()
        cluster.fail["airbyte-cron/scale"] = 403
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "airbyte-cron: HTTP 403"):
            kubernetes.stop(GROUP, 60)
        stopped = sorted(name for (_, name), found in cluster.objects.items() if found["desired"] == 0)
        self.assertEqual(len(SCALED) - 1, len(stopped))


class ReplyOfTheRequestTest(unittest.TestCase):
    """A reply answers only its own request: a read of a workload names the kind, the namespace and the name that were asked for, a 404 is the absence of
    that workload only with the API's NotFound Status that names it, and each pod of a listing is of the namespace that was listed. Anything else is no reply.
    """

    def worker_read(self, status: int, answer: Any) -> KubernetesControl:
        """The control of a cluster where the worker wants and has one replica, and the read of the worker by name answers ``status`` and ``answer``."""
        cluster = Cluster()
        kubernetes, _ = control(cluster)
        request = cluster.request

        def answered(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if method == "GET" and path.endswith("/deployments/airbyte-worker"):
                cluster.calls.append((method, path))
                return status, answer
            return request(method, path, body, timeout=timeout)

        kubernetes.transport.request = answered  # type: ignore[method-assign]
        self.cluster = cluster
        return kubernetes

    def test_a_read_of_the_worker_answered_with_another_deployments_zero_counters_is_an_error_and_scales_nothing(self) -> None:
        cluster = Cluster()
        cluster.objects[("deployments", "airbyte-server")].update(desired=0, ready=0)
        cluster.answered_by = {"airbyte-worker": "airbyte-server"}
        kubernetes, _ = control(cluster)
        for name, read in (("wanted", kubernetes.wanted), ("running", kubernetes.running)):
            with self.subTest(read=name), self.assertRaisesRegex(GroupError, "airbyte-worker: the answer is not of the requested object"):
                read(["airbyte_worker"])
        with self.assertRaisesRegex(GroupError, "airbyte-worker: the answer is not of the requested object"):
            kubernetes.stop(["airbyte_worker"], 60)
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])
        self.assertEqual(1, cluster.objects[("deployments", "airbyte-worker")]["desired"])

    def test_a_read_of_a_workload_counts_only_for_the_kind_the_namespace_and_the_name_that_were_asked_for(self) -> None:
        base = {"spec": {"replicas": 0}, "status": {"replicas": 0}}
        own = {"name": "airbyte-worker", "namespace": NAMESPACE}
        for label, answer in (
            ("another name", {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {**own, "name": "airbyte-server"}, **base}),
            ("another namespace", {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {**own, "namespace": "default"}, **base}),
            ("another kind", {"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": own, **base}),
            ("another API group", {"apiVersion": "extensions/v1beta1", "kind": "Deployment", "metadata": own, **base}),
            ("no API version", {"kind": "Deployment", "metadata": own, **base}),
            ("no kind", {"metadata": own, **base}),
            ("no metadata", {"apiVersion": "apps/v1", "kind": "Deployment", **base}),
            ("metadata that is no object", {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": [], **base}),
            ("no name", {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"namespace": NAMESPACE}, **base}),
        ):
            kubernetes = self.worker_read(200, answer)
            with self.subTest(answer=label), self.assertRaisesRegex(GroupError, "airbyte-worker: the answer is not of the requested object"):
                kubernetes.wanted(["airbyte_worker"])
        kubernetes = self.worker_read(200, {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": own, **base})
        self.assertEqual(frozenset(), kubernetes.wanted(["airbyte_worker"]))

    def test_a_404_is_the_absence_of_the_workload_only_with_the_apis_not_found_status_that_names_it(self) -> None:
        found = Cluster.not_found("deployments", "airbyte-worker")
        for label, answer in (
            ("a bare 404", None),
            ("a 404 with a message only", {"message": BODY_TEXT}),
            ("a Status of another reason", {**found, "reason": "Forbidden"}),
            ("a Status that names another workload", {**found, "details": {**found["details"], "name": "airbyte-server"}}),
            ("a Status that names another kind", {**found, "details": {**found["details"], "kind": "statefulsets"}}),
            ("a Status with no details", {key: value for key, value in found.items() if key != "details"}),
            ("an object of another kind", {**found, "kind": "Deployment"}),
        ):
            with self.subTest(answer=label):
                kubernetes = self.worker_read(404, answer)
                with self.assertRaisesRegex(GroupError, "airbyte-worker: HTTP 404") as caught:
                    kubernetes.stop(["airbyte_worker"], 60)
                self.assertNotIn(BODY_TEXT, str(caught.exception))
                self.assertEqual(1, self.cluster.objects[("deployments", "airbyte-worker")]["desired"])
        kubernetes = self.worker_read(404, found)
        self.assertEqual([], kubernetes.stop(["airbyte_worker"], 60), "the API's own NotFound is a workload that does not exist")

    def test_a_not_found_status_that_names_the_workload_under_another_api_group_is_no_absence(self) -> None:
        found = Cluster.not_found("deployments", "airbyte-worker")
        for group in ("", "extensions", "apps.example"):
            other = {**found, "details": {**found["details"], "group": group}}
            with self.subTest(group=group):
                reads: dict[str, Callable[[KubernetesControl], object]] = {
                    "wanted": lambda kubernetes: kubernetes.wanted(["airbyte_worker"]),
                    "stop": lambda kubernetes: kubernetes.stop(["airbyte_worker"], 60),
                }
                for name, read in reads.items():
                    kubernetes = self.worker_read(404, other)
                    with self.subTest(read=name), self.assertRaisesRegex(GroupError, "airbyte-worker: HTTP 404"):
                        read(kubernetes)
                    self.assertEqual(1, self.cluster.objects[("deployments", "airbyte-worker")]["desired"])
                    self.assertEqual([], [path for method, path in self.cluster.calls if method == "PATCH"])
        kubernetes = self.worker_read(404, Cluster.not_found("deployments", "airbyte-worker"))
        self.assertEqual(frozenset(), kubernetes.wanted(["airbyte_worker"]), "the NotFound of the apps group names the workload")

    def test_a_scale_counts_only_when_its_answer_is_the_scale_of_the_workload_that_was_asked_for(self) -> None:
        good: dict[str, Any] = {
            "kind": "Scale",
            "apiVersion": "autoscaling/v1",
            "metadata": {"name": "airbyte-worker", "namespace": NAMESPACE},
            "spec": {"replicas": 1},
        }
        for label, answer in (
            ("no body", None),
            ("an empty object", {}),
            ("the scale of another workload", {**good, "metadata": {**good["metadata"], "name": "airbyte-server"}}),
            ("the scale of another namespace", {**good, "metadata": {**good["metadata"], "namespace": "default"}}),
            ("the scale of another version", {**good, "apiVersion": "autoscaling/v2"}),
            ("an object of another kind", {**good, "kind": "Deployment"}),
            ("another number of replicas", {**good, "spec": {"replicas": 0}}),
            ("no number of replicas, which is a zero", {**good, "spec": {}}),
        ):
            cluster = Cluster()
            all_down(cluster)
            request = cluster.request

            def answered(
                method: str,
                path: str,
                body: Mapping[str, Any] | None = None,
                *,
                timeout: float | None = None,
                answer: Any = answer,
                request: Callable[..., tuple[int, Any]] = request,
            ) -> tuple[int, Any]:
                if method == "PATCH" and "/airbyte-worker/" in path:
                    request(method, path, body, timeout=timeout)
                    return 200, answer
                return request(method, path, body, timeout=timeout)

            kubernetes, _ = control(cluster)
            kubernetes.transport.request = answered  # type: ignore[method-assign]
            with self.subTest(answer=label), self.assertRaisesRegex(GroupError, "airbyte-worker: the answer is not of the requested scale"):
                kubernetes.start(["airbyte_worker"], 60)

    def test_a_scale_to_zero_counts_only_when_its_answer_leaves_the_zero_out_or_writes_it(self) -> None:
        for label, spec, whole in (
            ("the zero left out, as the API answers", {"spec": {}}, True),
            ("the zero written", {"spec": {"replicas": 0}}, True),
            ("no specification", {}, False),
            ("a specification that is no object", {"spec": None}, False),
            ("no value", {"spec": {"replicas": None}}, False),
            ("a text", {"spec": {"replicas": "0"}}, False),
            ("a truth value", {"spec": {"replicas": False}}, False),
            ("a replica that is still wanted", {"spec": {"replicas": 1}}, False),
        ):
            cluster = SpecifiedScaleCluster("airbyte-worker", spec)
            kubernetes, _ = control(cluster)
            with self.subTest(answer=label):
                if whole:
                    self.assertEqual(["airbyte_worker"], kubernetes.stop(["airbyte_worker"], 60))
                    continue
                with self.assertRaisesRegex(GroupError, "airbyte-worker: the answer is not of the requested scale"):
                    kubernetes.stop(["airbyte_worker"], 60)

    def test_a_workload_whose_scale_answered_and_that_a_read_then_shows_absent_is_never_started(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        request = cluster.request

        def removed_after_scale(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            reply = request(method, path, body, timeout=timeout)
            if method == "PATCH" and "/airbyte-worker/" in path:
                del cluster.objects[("deployments", "airbyte-worker")]
            return reply

        kubernetes, clock = control(cluster)
        kubernetes.transport.request = removed_after_scale  # type: ignore[method-assign]
        with self.assertRaisesRegex(GroupError, "airbyte-worker: absent"):
            kubernetes.start(["airbyte_worker"], 30)

    def test_a_scale_answered_404_skips_the_workload_only_with_the_apis_not_found_status_that_names_it(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        request = cluster.request

        def bare(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if method == "PATCH" and "airbyte-cron" in path:
                return 404, {"message": BODY_TEXT}
            return request(method, path, body, timeout=timeout)

        kubernetes, _ = control(cluster)
        kubernetes.transport.request = bare  # type: ignore[method-assign]
        with self.assertRaisesRegex(GroupError, "airbyte-cron: HTTP 404"):
            kubernetes.start(GROUP, 60)

    def test_a_pod_listing_that_holds_a_pod_of_another_namespace_is_no_whole_list(self) -> None:
        # The listing answers with a completed pod of the default namespace in place of the namespace's own pending pod.
        cluster = Cluster()
        cluster.foreign_pods = {"airbyte-worker-abc": "Succeeded"}
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "is not the whole list"):
            kubernetes.stop(["airbyte_worker"], 60)
        with self.assertRaisesRegex(GroupError, "is not the whole list"):
            groups_k3s.pods_left("airbyte", ["airbyte_worker"], kubernetes.pods_of(["airbyte_worker"]), syncs=True)
        only_foreign = Cluster()
        only_foreign.foreign_pods = {"replication-job-1-attempt-0": "Succeeded"}
        only_foreign.job_pod("replication-job-2-attempt-0", "Failed")
        kubernetes, _ = control(only_foreign)
        with self.assertRaisesRegex(GroupError, "is not the whole list"):
            kubernetes.remove_finished_job_pods(GROUP, 60)


def all_down(cluster: Cluster) -> None:
    for found in cluster.objects.values():
        found.update(desired=0, ready=0)


class StopOfEveryWantedWorkloadTest(unittest.TestCase):
    def test_a_workload_that_wants_a_replica_with_none_ready_is_scaled_to_zero_and_named_as_stopped(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        cluster.objects[("deployments", "airbyte-worker")].update(desired=1, ready=0)
        cluster.put("airbyte-worker-abc", "Pending", deployment_labels("worker"))
        kubernetes, _ = control(cluster)
        self.assertEqual(["airbyte_worker"], kubernetes.stop(GROUP, 60))
        self.assertEqual({0}, {found["desired"] for found in cluster.objects.values()})
        self.assertEqual(["airbyte-worker/scale"], [path.split("/", 7)[-1] for method, path in cluster.calls if method == "PATCH"])

    def test_a_stop_fails_while_a_workload_still_wants_a_replica_although_none_is_ready(self) -> None:
        cluster = Cluster()
        found = cluster.objects[("deployments", "airbyte-worker")]
        found.update(desired=1, ready=0)
        request = cluster.request

        def kept(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            """The scale is accepted and something sets the worker's replica again."""
            answer = request(method, path, body, timeout=timeout)
            if method == "PATCH" and "airbyte-worker/" in path:
                found.update(desired=1, ready=0)
            return answer

        cluster.request = kept  # type: ignore[method-assign]
        kubernetes, clock = control(cluster)
        with self.assertRaisesRegex(GroupError, "airbyte-worker: wants 1"):
            kubernetes.stop(GROUP, 30)
        self.assertGreaterEqual(clock.now, 30)

    def test_a_stop_fails_while_a_workload_still_has_a_terminating_replica_and_never_when_the_count_is_malformed_or_zero(self) -> None:
        for terminating, outcome in ((0, "stopped"), (1, "terminating"), ("1", "malformed"), (True, "malformed"), (-1, "malformed"), (None, "malformed")):
            cluster = Cluster()
            all_down(cluster)
            cluster.objects[("deployments", "airbyte-worker")]["terminating"] = terminating
            kubernetes, clock = control(cluster)
            with self.subTest(terminating=terminating):
                if outcome == "stopped":
                    kubernetes.stop(GROUP, 30)
                elif outcome == "terminating":
                    with self.assertRaisesRegex(GroupError, "airbyte-worker: wants 0, ready 0, replicas in its status 1"):
                        kubernetes.stop(GROUP, 30)
                    self.assertGreaterEqual(clock.now, 30)
                else:
                    with self.assertRaisesRegex(GroupError, "airbyte-worker: the answer is malformed"):
                        kubernetes.stop(GROUP, 30)

    def test_a_stop_succeeds_only_on_a_controller_status_with_the_counters_of_its_kind_all_at_zero(self) -> None:
        """The same validation as the runner's: the status object is there, a StatefulSet has the counters that the API always writes, no counter of another
        kind is there, and every counter is 0. A StatefulSet that still has a replica, ready or not, is not stopped."""
        reports: dict[str, tuple[str, Any, str]] = {
            "a stateful set at zero": ("statefulsets", {"replicas": 0, "availableReplicas": 0}, "stopped"),
            "a stateful set with no status": ("statefulsets", None, "malformed"),
            "a stateful set with no replicas": ("statefulsets", {"availableReplicas": 0}, "malformed"),
            "a stateful set with no availableReplicas": ("statefulsets", {"replicas": 0}, "malformed"),
            "a stateful set with a field of a deployment": ("statefulsets", {"replicas": 0, "availableReplicas": 0, "terminatingReplicas": 0}, "malformed"),
            "a stateful set with a replica that is not ready": ("statefulsets", {"replicas": 1, "availableReplicas": 0}, "running"),
            "a stateful set still current at one": ("statefulsets", {"replicas": 0, "availableReplicas": 0, "currentReplicas": 1}, "running"),
            "a deployment with no status": ("deployments", None, "malformed"),
            "a deployment with a field of a stateful set": ("deployments", {"currentReplicas": 0}, "malformed"),
            "a deployment still updated at one": ("deployments", {"updatedReplicas": 1}, "running"),
        }
        names = {"statefulsets": "airbyte-minio", "deployments": "airbyte-worker"}
        for label, (kind, report, outcome) in reports.items():
            cluster = Cluster()
            all_down(cluster)
            cluster.objects[(kind, names[kind])]["report"] = report
            kubernetes, clock = control(cluster)
            with self.subTest(label):
                if outcome == "stopped":
                    kubernetes.stop(GROUP, 30)
                elif outcome == "running":
                    with self.assertRaisesRegex(GroupError, f"{names[kind]}: wants 0, ready 0, replicas in its status 1"):
                        kubernetes.stop(GROUP, 30)
                    self.assertGreaterEqual(clock.now, 30)
                else:
                    with self.assertRaisesRegex(GroupError, f"{names[kind]}: the answer is malformed"):
                        kubernetes.stop(GROUP, 30)

    def test_a_pod_of_the_group_that_is_still_there_keeps_the_stop_from_succeeding_whatever_its_phase(self) -> None:
        for phase, shown in (
            ("Succeeded", "Succeeded"),
            ("Failed", "Failed"),
            ("Unknown", "Unknown"),
            ("Runing", "a phase of no known kind"),
            ("Pending", "Pending"),
        ):
            cluster = Cluster()
            all_down(cluster)
            cluster.put("airbyte-worker-abc", phase, deployment_labels("worker"))
            kubernetes, _ = control(cluster)
            with self.subTest(phase=phase), self.assertRaisesRegex(GroupError, rf"airbyte-worker-abc \({shown}\)"):
                kubernetes.stop(GROUP, 30)
        cluster = Cluster()
        all_down(cluster)
        kubernetes, _ = control(cluster)
        self.assertEqual([], kubernetes.stop(GROUP, 30), "every pod of the group is gone")

    def test_a_ready_count_that_is_no_whole_number_is_an_error_and_not_a_workload_with_none_ready(self) -> None:
        for ready in (True, "1", 1.0, -1):
            cluster = Cluster()
            all_down(cluster)
            cluster.objects[("deployments", "airbyte-worker")]["ready"] = ready
            kubernetes, _ = control(cluster)
            with self.subTest(ready=ready), self.assertRaisesRegex(GroupError, "airbyte-worker: the answer is malformed"):
                kubernetes.stop(GROUP, 30)

    def test_with_nothing_to_scale_a_running_job_pod_still_fails_the_stop_at_the_deadline(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        cluster.job_pod("source-check-2", "Running")
        kubernetes, clock = control(cluster)
        with self.assertRaisesRegex(GroupError, r"source-check-2 \(Running\)"):
            kubernetes.stop(GROUP, 30)
        self.assertGreaterEqual(clock.now, 30)
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_with_nothing_to_scale_and_no_pod_the_stop_succeeds_and_names_nothing(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        kubernetes, clock = control(cluster)
        self.assertEqual([], kubernetes.stop(GROUP, 30))
        self.assertEqual(0, clock.now)

    def test_a_stop_without_the_launcher_leaves_the_pod_of_its_sync_alone_and_still_waits_for_its_own_pods(self) -> None:
        others = [entry for entry in GROUP if entry != "airbyte_workload_launcher"]
        cluster = Cluster()
        cluster.job_pod("replication-job-1-attempt-0", "Running")
        cluster.pods_end_after_scale = False
        kubernetes, _ = control(cluster)
        kubernetes.stop(others, 30)
        cluster.put("airbyte-worker-abc", "Running", deployment_labels("worker"))
        with self.assertRaisesRegex(GroupError, r"airbyte-worker-abc \(Running\)") as caught:
            kubernetes.stop(others, 30)
        self.assertNotIn("replication-job-1", str(caught.exception))

    def test_a_listing_that_shows_the_group_stopped_but_comes_after_the_deadline_fails_the_stop(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        kubernetes, clock = control(cluster)
        request = cluster.request

        def late(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if path.endswith("/pods"):
                clock.sleep(100)
            return request(method, path, body, timeout=timeout)

        cluster.request = late  # type: ignore[method-assign]
        with self.assertRaisesRegex(GroupError, "^no check within the deadline of the stop showed the group stopped$"):
            kubernetes.stop(GROUP, 9)

    def test_every_request_of_the_stop_may_wait_only_the_time_that_its_one_deadline_has_left(self) -> None:
        cluster = Cluster()
        kubernetes, clock = control(cluster)
        cluster.time, cluster.seconds_per_request = clock, 0.25
        kubernetes.stop(GROUP, 30)
        limits = [limit for limit in cluster.timeouts if limit is not None]
        self.assertEqual(len(cluster.calls), len(limits), "every request has a limit of its own")
        self.assertEqual(sorted(limits, reverse=True), limits, "each limit is what the one deadline has left")
        self.assertTrue(0 < limits[-1] < limits[0] <= 30, limits)


# The labels that the pinned chart 2.5.0 puts on the pods of a Deployment and of its object store, and selects them by (templates/_helpers.tpl:
# airbyte.selectorLabels and airbyte.minioSelectorLabels).
def deployment_labels(component: str) -> dict[str, str]:
    return {"airbyte": component, "app.kubernetes.io/name": component, "app.kubernetes.io/instance": "airbyte"}


OBJECT_STORE_LABELS = {"app.kubernetes.io/name": "airbyte-minio", "app.kubernetes.io/instance": "airbyte"}


class StopWithoutItsControllerTest(unittest.TestCase):
    def test_a_live_pod_of_a_deployment_that_is_gone_fails_the_stop_at_the_deadline_naming_it(self) -> None:
        cluster = Cluster()
        del cluster.objects[("deployments", "airbyte-worker")]
        cluster.put("airbyte-worker-66fb49b685-zdgqp", "Running", deployment_labels("worker"))
        kubernetes, clock = control(cluster)
        with self.assertRaisesRegex(GroupError, r"airbyte-worker-66fb49b685-zdgqp \(Running\)"):
            kubernetes.stop(GROUP, 30)
        self.assertGreaterEqual(clock.now, 30)

    def test_a_pod_is_found_by_its_workloads_labels_whatever_its_name_and_only_when_that_workload_is_selected(self) -> None:
        cluster = Cluster()
        del cluster.objects[("deployments", "airbyte-worker")]
        cluster.put("left-behind-pod", "Pending", deployment_labels("worker"))
        kubernetes, _ = control(cluster)
        kubernetes.stop([entry for entry in GROUP if entry not in ("airbyte_worker", "airbyte_workload_launcher")], 30)
        with self.assertRaisesRegex(GroupError, r"left-behind-pod \(Pending\)"):
            kubernetes.stop(["airbyte_worker"], 30)

    def test_a_waiting_pod_that_a_listing_by_its_workloads_selector_shows_without_those_labels_keeps_the_shared_stop_from_succeeding(self) -> None:
        for gone in (False, True):
            cluster = Cluster()
            if gone:
                del cluster.objects[("deployments", "airbyte-worker")]
            cluster.put("left-behind-pod", "Pending", deployment_labels("worker"))
            cluster.strips_labels = {"left-behind-pod"}
            kubernetes, _ = control(cluster)
            with self.subTest(deployment_gone=gone), self.assertRaisesRegex(GroupError, "the answer is not of the requested selector"):
                kubernetes.stop([entry for entry in GROUP if entry != "airbyte_workload_launcher"], 30)
            self.assertIn("left-behind-pod", cluster.pods)

    def test_the_pods_of_each_workload_are_asked_for_by_its_selector(self) -> None:
        cluster = Cluster()
        kubernetes, _ = control(cluster)
        groups_k3s.pods_left("airbyte", ["airbyte_worker", "airbyte_minio"], kubernetes.pods_of(["airbyte_worker", "airbyte_minio"]), syncs=True)
        asked = sorted(parse_qs(urlsplit(path).query).get("labelSelector", [""])[0] for method, path in cluster.calls if method == "GET" and "/pods" in path)
        self.assertEqual(
            ["", "app.kubernetes.io/name=airbyte-minio,app.kubernetes.io/instance=airbyte", "app.kubernetes.io/name=worker,app.kubernetes.io/instance=airbyte"],
            asked,
        )

    def test_a_live_pod_of_an_object_store_whose_stateful_set_is_gone_fails_the_stop(self) -> None:
        cluster = Cluster()
        del cluster.objects[("statefulsets", "airbyte-minio")]
        cluster.put("store-pod-0", "Running", OBJECT_STORE_LABELS)
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, r"store-pod-0 \(Running\)"):
            kubernetes.stop(["airbyte_minio"], 30)


class FinishedJobPodTest(unittest.TestCase):
    def cluster(self) -> Cluster:
        cluster = Cluster()
        for name, phase in (("replication-job-1-attempt-0", "Succeeded"), ("source-check-2", "Failed"), ("replication-job-3-attempt-0", "Running")):
            cluster.job_pod(name, phase)
        cluster.job_pod("source-discover-4", "Pending")
        cluster.job_pod("source-spec-5", "Unknown")
        cluster.pods |= {"airbyte-airbyte-bootloader": "Succeeded", "airbyte-server-def": "Failed", "airbyte-minio-0": "Running"}
        return cluster

    def left(self, cluster: Cluster) -> set[str]:
        return set(cluster.pods)

    def test_only_the_succeeded_and_failed_job_pods_are_deleted(self) -> None:
        cluster = self.cluster()
        before = self.left(cluster)
        kubernetes, _ = control(cluster)
        removed = kubernetes.remove_finished_job_pods(GROUP, 60)
        self.assertEqual(["replication-job-1-attempt-0", "source-check-2"], removed)
        self.assertEqual(before - set(removed), self.left(cluster))
        self.assertEqual(sorted(removed), sorted(cluster.deleted()))

    def test_the_listing_asks_for_the_job_label_in_the_namespace(self) -> None:
        cluster = Cluster()
        kubernetes, _ = control(cluster)
        kubernetes.remove_finished_job_pods(GROUP, 60)
        self.assertEqual([("GET", f"/api/v1/namespaces/{NAMESPACE}/pods?labelSelector=airbyte%3Djob-pod")], cluster.calls)

    def test_a_listing_that_holds_a_pod_without_the_job_label_is_no_answer_and_nothing_is_deleted(self) -> None:
        cluster = self.cluster()
        cluster.ignores_selector = True
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "the answer is not of the requested selector"):
            kubernetes.remove_finished_job_pods(GROUP, 60)
        self.assertEqual([], cluster.deleted())
        self.assertLessEqual({"airbyte-airbyte-bootloader", "airbyte-server-def", "airbyte-minio-0"}, self.left(cluster))

    def test_an_ended_job_pod_listed_without_its_job_label_is_no_answer_and_never_a_clean_namespace(self) -> None:
        cluster = Cluster()
        cluster.job_pod("replication-job-1-attempt-0", "Succeeded")
        cluster.strips_labels = {"replication-job-1-attempt-0"}
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "the answer is not of the requested selector"):
            kubernetes.remove_finished_job_pods(GROUP, 60)
        self.assertEqual([], cluster.deleted())
        self.assertIn("replication-job-1-attempt-0", cluster.pods)

    def test_no_finished_job_pod_is_a_success_and_so_is_a_second_deletion(self) -> None:
        cluster = self.cluster()
        kubernetes, _ = control(cluster)
        kubernetes.remove_finished_job_pods(GROUP, 60)
        self.assertEqual([], kubernetes.remove_finished_job_pods(GROUP, 60))
        self.assertEqual(2, len(cluster.deleted()))

    def test_a_pod_that_is_already_gone_is_a_success(self) -> None:
        cluster = self.cluster()
        listed = cluster.request

        def request(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if method == "DELETE" and path.endswith("source-check-2"):
                cluster.pods.pop("source-check-2")
            return listed(method, path, body, timeout=timeout)

        cluster.request = request  # type: ignore[method-assign]
        kubernetes, _ = control(cluster)
        self.assertEqual(["replication-job-1-attempt-0"], kubernetes.remove_finished_job_pods(GROUP, 60))

    def test_a_refused_deletion_fails_naming_the_pod_and_the_status_after_the_others_were_tried(self) -> None:
        for status in (401, 403, 500):
            cluster = self.cluster()
            cluster.fail["pods/replication-job-1-attempt-0"] = status
            kubernetes, _ = control(cluster)
            with self.subTest(status=status), self.assertRaises(GroupError) as caught:
                kubernetes.remove_finished_job_pods(GROUP, 60)
            self.assertIn(f"replication-job-1-attempt-0: HTTP {status}", str(caught.exception))
            self.assertNotIn("source-check-2", self.left(cluster))
            self.assertNotIn(BODY_TEXT, str(caught.exception))

    def test_a_listing_that_fails_or_is_malformed_is_an_error_and_not_an_empty_list(self) -> None:
        cluster = self.cluster()
        cluster.fail["/pods"] = 500
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "listing the pods of the namespace airbyte_ns: HTTP 500"):
            kubernetes.remove_finished_job_pods(GROUP, 60)
        malformed: tuple[Any, ...] = (
            None,
            [],
            {},
            {"items": None},
            {"kind": "PodList", "apiVersion": "v1", "metadata": {"resourceVersion": "1"}, "items": [{"status": {"phase": "Failed"}}]},
            {"kind": "PodList", "apiVersion": "v1", "metadata": {"resourceVersion": "1"}, "items": ["x"]},
        )
        for answer in malformed:
            kubernetes, _ = control(self.cluster())
            kubernetes.transport.request = lambda *_args, answer=answer, **_options: (200, answer)  # type: ignore[method-assign]
            with self.subTest(answer=answer), self.assertRaisesRegex(GroupError, "the answer is (malformed|not of the requested selector)"):
                kubernetes.remove_finished_job_pods(GROUP, 60)

    def test_a_pod_listing_that_goes_on_or_has_a_header_of_another_form_is_an_error_and_not_a_short_or_empty_list(self) -> None:
        """An empty first page with a continuation token shows nothing of the pods that follow, so it is no list. A header of another form is none either."""
        headers: dict[str, tuple[Any, bool]] = {
            "a header with no field": ({}, False),
            "a header that is null": (None, False),
            "a shard of the list": ({"resourceVersion": "5", "shardInfo": {"selector": "x"}}, False),
            "a field of no known kind": ({"resourceVersion": "5", "partial": True}, False),
            "a version only": ({"resourceVersion": "5"}, True),
            "a version and a self link": ({"resourceVersion": "5", "selfLink": "/api/v1/pods"}, True),
            "a version that is a number": ({"resourceVersion": 5}, False),
            "an empty version": ({"resourceVersion": ""}, False),
            "a version that is null": ({"resourceVersion": None}, False),
            "a self link that is no text": ({"resourceVersion": "5", "selfLink": 1}, False),
            "an empty continue text": ({"resourceVersion": "5", "continue": ""}, False),
            "no item left": ({"resourceVersion": "5", "remainingItemCount": 0}, False),
            "a continue token": ({"continue": "abc"}, False),
            "a continue that is a list": ({"continue": []}, False),
            "a continue that is null": ({"continue": None}, False),
            "a count of false": ({"remainingItemCount": False}, False),
            "a count in text": ({"remainingItemCount": "0"}, False),
            "items left": ({"remainingItemCount": 2}, False),
            "a header that is no object": ([], False),
        }
        reads: dict[str, Callable[[KubernetesControl], object]] = {
            "the finished job pods": lambda kubernetes: kubernetes.remove_finished_job_pods(GROUP, 60),
            "the live pods of a stop": lambda kubernetes: groups_k3s.pods_left(
                "airbyte", ["airbyte_worker"], kubernetes.pods_of(["airbyte_worker"]), syncs=True
            ),
        }
        for label, (header, whole) in headers.items():
            for name, read in reads.items():
                answer = {"kind": "PodList", "apiVersion": "v1", "items": [], "metadata": header}
                kubernetes, _ = control(self.cluster())
                kubernetes.transport.request = lambda *_args, answer=answer, **_options: (200, answer)  # type: ignore[method-assign]
                with self.subTest(header=label, read=name):
                    if whole:
                        read(kubernetes)
                    else:
                        with self.assertRaisesRegex(GroupError, "is not the whole list"):
                            read(kubernetes)

    def test_a_pod_listing_with_no_header_or_with_a_pod_name_twice_is_no_whole_list(self) -> None:
        """The API always writes the header of a list, so a list without one is not proven whole, and one pod name twice has two UIDs that the stop could take
        one of for the other."""
        first, second = Cluster(), Cluster()
        for cluster in (first, second):
            cluster.job_pod("replication-job-1-attempt-0", "Succeeded")
        pod = first.pod("replication-job-1-attempt-0")
        other = {**pod, "metadata": {**pod["metadata"], "uid": "uid-of-another"}}
        answers = {
            "no header": {"kind": "PodList", "items": [pod]},
            "a name twice with two UIDs": {"kind": "PodList", "apiVersion": "v1", "metadata": {"resourceVersion": "1"}, "items": [pod, other]},
            "an empty list of Deployments": {"kind": "DeploymentList", "metadata": {"resourceVersion": "1"}, "items": []},
            "a list that names no kind": {"metadata": {"resourceVersion": "1"}, "items": []},
            "a list that kubectl wrote, not the API": {"kind": "List", "metadata": {"resourceVersion": ""}, "items": []},
            "a pod of another kind in the list": {
                "kind": "PodList",
                "apiVersion": "v1",
                "metadata": {"resourceVersion": "1"},
                "items": [{**pod, "kind": "Deployment"}],
            },
        }
        reads: dict[str, Callable[[KubernetesControl], object]] = {
            "the finished job pods": lambda kubernetes: kubernetes.remove_finished_job_pods(GROUP, 60),
            "the live pods of a stop": lambda kubernetes: groups_k3s.pods_left(
                "airbyte", ["airbyte_worker"], kubernetes.pods_of(["airbyte_worker"]), syncs=True
            ),
        }
        for label, answer in answers.items():
            for name, read in reads.items():
                kubernetes, _ = control(self.cluster())
                kubernetes.transport.request = lambda *_args, answer=answer, **_options: (200, answer)  # type: ignore[method-assign]
                with self.subTest(answer=label, read=name), self.assertRaisesRegex(GroupError, "is not the whole list"):
                    read(kubernetes)

    def test_a_pod_that_a_read_selects_and_that_has_no_phase_is_an_error_and_not_a_pod_that_has_ended(self) -> None:
        cluster = Cluster()
        cluster.job_pod("replication-job-1-attempt-0", "Failed")
        answer = cluster.request("GET", f"/api/v1/namespaces/{NAMESPACE}/pods")[1]
        for label, status in (("no status", None), ("no phase", {}), ("a phase that is no text", {"phase": 3}), ("an empty phase", {"phase": ""})):
            pod = {key: value for key, value in answer["items"][0].items() if key != "status"}
            # The labels of the job and of the worker, so the pod is of the selector of each read and only its phase is wrong.
            pod["metadata"] = {**pod["metadata"], "labels": {**pod["metadata"]["labels"], **groups_k3s.pod_selector("airbyte", "airbyte_worker")}}
            if status is not None:
                pod["status"] = status
            reads: dict[str, Callable[[KubernetesControl], object]] = {
                "the finished job pods": lambda kubernetes: kubernetes.remove_finished_job_pods(GROUP, 60),
                "the live pods of a stop": lambda kubernetes: groups_k3s.pods_left(
                    "airbyte", ["airbyte_worker"], kubernetes.pods_of(["airbyte_worker"]), syncs=True
                ),
            }
            for name, read in reads.items():
                kubernetes, _ = control(Cluster())
                listed = {"kind": "PodList", "apiVersion": "v1", "metadata": {"resourceVersion": "1"}, "items": [pod]}
                kubernetes.transport.request = lambda *_args, listed=listed, **_options: (200, listed)  # type: ignore[method-assign]
                with self.subTest(pod=label, read=name), self.assertRaisesRegex(GroupError, "the answer is malformed"):
                    read(kubernetes)

    def test_a_name_that_is_no_pod_name_is_refused_without_being_repeated_or_sent(self) -> None:
        for name in (f"../secrets/{PLANTED_VALUE}", f"{PLANTED_VALUE}\nx", ""):
            cluster = Cluster()
            cluster.job_pod(name, "Failed")
            kubernetes, _ = control(cluster)
            with self.subTest(name=name), self.assertRaisesRegex(GroupError, "the answer is malformed") as caught:
                kubernetes.remove_finished_job_pods(GROUP, 60)
            self.assertNotIn(PLANTED_VALUE, str(caught.exception))
            self.assertEqual([], cluster.deleted())

    def test_a_pod_that_stays_after_its_deletion_fails_at_the_deadline_naming_it_and_no_text_of_its_specification(self) -> None:
        cluster = self.cluster()
        cluster.pods_end_after_delete = False
        kubernetes, clock = control(cluster)
        with self.assertRaisesRegex(GroupError, r"not deleted after 30 seconds: .*source-check-2 \(Failed\)") as caught:
            kubernetes.remove_finished_job_pods(GROUP, 30)
        self.assertGreaterEqual(clock.now, 30)
        self.assertLess(clock.now, 40)
        self.assertNotIn(BODY_TEXT, str(caught.exception))

    def test_nothing_is_listed_or_deleted_while_the_launcher_is_not_among_the_workloads(self) -> None:
        cluster = self.cluster()
        kubernetes, _ = control(cluster)
        self.assertEqual([], kubernetes.remove_finished_job_pods([name for name in GROUP if name != "airbyte_workload_launcher"], 60))
        self.assertEqual([], cluster.calls)


class DeletionPreconditionTest(unittest.TestCase):
    def ended(self, name: str = "source-check-2") -> Cluster:
        cluster = Cluster()
        cluster.job_pod(name, "Failed")
        return cluster

    def remove(self, cluster: Cluster, deadline_seconds: float = 60) -> list[str]:
        kubernetes, _ = control(cluster)
        return kubernetes.remove_finished_job_pods(GROUP, deadline_seconds)

    def test_a_waiting_pod_that_took_the_name_after_the_listing_is_not_deleted(self) -> None:
        cluster = self.ended()
        cluster.before_delete["source-check-2"] = lambda: cluster.job_pod("source-check-2", "Pending")
        removed = self.remove(cluster)
        self.assertEqual({"source-check-2": "Pending"}, cluster.pods)
        self.assertEqual([], removed)

    def test_a_running_pod_without_the_job_label_that_took_the_name_after_the_listing_is_not_deleted(self) -> None:
        cluster = self.ended()
        cluster.before_delete["source-check-2"] = lambda: cluster.put("source-check-2", "Running", {"app": "other"})
        removed = self.remove(cluster)
        self.assertEqual({"source-check-2": "Running"}, cluster.pods)
        self.assertEqual([], removed)

    def test_each_deletion_is_conditional_on_the_uid_and_the_resource_version_that_were_listed(self) -> None:
        cluster = self.ended()
        uid, version = cluster.identity("source-check-2")
        self.remove(cluster)
        self.assertEqual([{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": uid, "resourceVersion": version}}], cluster.bodies)

    def test_a_pod_that_changed_and_still_ended_is_listed_again_and_deleted_as_it_is_then(self) -> None:
        cluster = self.ended()
        cluster.before_delete["source-check-2"] = lambda: cluster.change("source-check-2", "Failed")
        self.assertEqual(["source-check-2"], self.remove(cluster))
        self.assertEqual({}, cluster.pods)
        self.assertEqual(2, len(cluster.deleted()))
        self.assertNotEqual(cluster.bodies[0], cluster.bodies[1])

    def test_conflicts_that_never_end_stop_at_the_one_deadline(self) -> None:
        cluster = self.ended()

        def again() -> None:
            cluster.change("source-check-2", "Failed")
            cluster.before_delete["source-check-2"] = again

        cluster.before_delete["source-check-2"] = again
        kubernetes, clock = control(cluster)
        with self.assertRaisesRegex(GroupError, r"not deleted after 10 seconds: source-check-2 \(Failed\)"):
            kubernetes.remove_finished_job_pods(GROUP, 10)
        self.assertEqual(10, clock.now)

    def test_a_listed_job_pod_without_a_uid_or_a_resource_version_is_not_deleted(self) -> None:
        for missing in ("uid", "resourceVersion"):
            cluster = self.ended()
            whole = cluster.pod

            def pod(name: str, namespace: str | None = None, phase: str | None = None, missing: str = missing, whole: Any = whole) -> dict[str, Any]:
                found = whole(name, namespace, phase)
                del found["metadata"][missing]
                return dict(found)

            cluster.pod = pod  # type: ignore[method-assign]
            with self.subTest(missing=missing), self.assertRaisesRegex(GroupError, "the answer is malformed"):
                self.remove(cluster)
            self.assertEqual([], cluster.deleted())


class DeletionDeadlineTest(unittest.TestCase):
    def slow(self, pods: int, seconds_per_request: float) -> tuple[Cluster, KubernetesControl, Clock]:
        cluster = Cluster()
        for number in range(pods):
            cluster.job_pod(f"source-check-{number}", "Failed")
        kubernetes, clock = control(cluster)
        cluster.time, cluster.seconds_per_request = clock, seconds_per_request
        return cluster, kubernetes, clock

    def test_slow_requests_end_at_the_one_deadline_and_each_gets_no_more_than_the_time_that_is_left(self) -> None:
        cluster, kubernetes, clock = self.slow(10, 7)
        started: list[float] = []
        asked = cluster.request

        def request(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            started.append(clock.now)
            return asked(method, path, body, timeout=timeout)

        cluster.request = request  # type: ignore[method-assign]
        with self.assertRaises(GroupError):
            kubernetes.remove_finished_job_pods(GROUP, 20)
        self.assertLessEqual(clock.now, 20)
        self.assertEqual([], [(at, timeout) for at, timeout in zip(started, cluster.timeouts, strict=True) if timeout is None or timeout > 20 - at])

    def test_the_last_wait_ends_at_the_deadline(self) -> None:
        cluster = Cluster()
        cluster.job_pod("source-check-2", "Failed")
        cluster.pods_end_after_delete = False
        kubernetes, clock = control(cluster)
        with self.assertRaisesRegex(GroupError, "not deleted after 1 seconds"):
            kubernetes.remove_finished_job_pods(GROUP, 1)
        self.assertEqual(1, clock.now)


class LateAndShapelessListingTest(unittest.TestCase):
    def test_a_final_listing_that_shows_nothing_left_but_comes_after_the_deadline_fails(self) -> None:
        for pods in ((), ("source-check-2",)):
            cluster = Cluster()
            for name in pods:
                cluster.job_pod(name, "Failed")
            kubernetes, clock = control(cluster)
            asked = cluster.request

            def request(
                method: str,
                path: str,
                body: Mapping[str, Any] | None = None,
                *,
                timeout: float | None = None,
                asked: Callable[..., tuple[int, Any]] = asked,
                clock: Clock = clock,
            ) -> tuple[int, Any]:
                answer = asked(method, path, body, timeout=timeout)
                if method == "GET" and not answer[1]["items"]:
                    clock.sleep(11)
                return answer

            cluster.request = request  # type: ignore[method-assign]
            with (
                self.subTest(pods=len(pods)),
                self.assertRaisesRegex(GroupError, "^no listing within the deadline showed that none is left of the finished job pods$"),
            ):
                kubernetes.remove_finished_job_pods(GROUP, 10)

    def test_a_listing_whose_items_are_no_list_or_are_missing_is_malformed_for_the_deletion(self) -> None:
        shapeless: tuple[Any, ...] = ({"items": {}}, {"items": ""}, {"items": "x"}, {"items": 0}, {"kind": "PodList"})
        for answer in shapeless:
            kubernetes, _ = control(Cluster())
            kubernetes.transport.request = lambda *_args, answer=answer, **_options: (200, answer)  # type: ignore[method-assign]
            with self.subTest(answer=answer), self.assertRaisesRegex(GroupError, "the answer is malformed"):
                kubernetes.remove_finished_job_pods(GROUP, 60)

    def test_a_stop_whose_pod_listing_has_no_list_of_items_fails_and_never_counts_as_no_pod_left(self) -> None:
        shapeless: tuple[Any, ...] = (
            {"items": {}},
            {"items": ""},
            {"kind": "PodList"},
            {"kind": "PodList", "apiVersion": "v1", "metadata": {"resourceVersion": "1"}, "items": [{"status": {"phase": "Running"}}]},
        )
        for answer in shapeless:
            cluster = Cluster()
            asked = cluster.request

            def request(
                method: str,
                path: str,
                body: Mapping[str, Any] | None = None,
                *,
                timeout: float | None = None,
                answer: Any = answer,
                asked: Callable[..., tuple[int, Any]] = asked,
            ) -> tuple[int, Any]:
                if method == "GET" and path.endswith("/pods"):
                    return 200, answer
                return asked(method, path, body, timeout=timeout)

            cluster.request = request  # type: ignore[method-assign]
            kubernetes, _ = control(cluster)
            with self.subTest(answer=answer), self.assertRaisesRegex(GroupError, "the answer is malformed"):
                kubernetes.stop(GROUP, 30)


def answer_with(connection: Any, raw: bytes) -> None:
    """Make the faked connection's reply a whole one with an exact frame: status 200, one Content-Length header and the body ``raw``."""
    reply = connection.return_value.getresponse.return_value
    reply.__enter__.return_value = reply
    reply.status = 200
    reply.headers = email.message_from_bytes(b"Content-Length: %d\r\n\r\n" % len(raw), _class=http.client.HTTPMessage)
    reply.chunked = False
    reply.length = 0
    reply.read.return_value = raw


class TransportDeletionTest(unittest.TestCase):
    def sent(self, method: str, body: Mapping[str, Any], **options: Any) -> tuple[dict[str, str], float]:
        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch.object(groups_k3s, "PinnedConnection") as connection,
            mock.patch.object(HttpsTransport, "context", return_value=None),
        ):
            (Path(folder) / "token").write_text("abc")
            answer_with(connection, b"{}")
            config = KubernetesConfig("https://k3s_api:6443", NAMESPACE, "airbyte", Path(folder) / "token", Path(folder) / "ca.crt")
            HttpsTransport(config).request(method, "/api/v1/namespaces/airbyte/pods/x", body, **options)
            headers = connection.return_value.request.call_args.args[3]
            return headers, connection.call_args.kwargs["timeout"]

    def test_the_body_of_a_deletion_is_sent_as_json_and_a_patch_stays_a_merge_patch(self) -> None:
        self.assertEqual("application/json", self.sent("DELETE", {"kind": "DeleteOptions"})[0]["Content-Type"])
        self.assertEqual("application/merge-patch+json", self.sent("PATCH", {"spec": {}})[0]["Content-Type"])

    def test_a_request_waits_no_longer_than_its_own_limit_or_the_time_that_its_caller_has_left(self) -> None:
        self.assertAlmostEqual(groups_k3s.REQUEST_SECONDS, self.sent("DELETE", {})[1], delta=1)
        self.assertAlmostEqual(2.5, self.sent("DELETE", {}, timeout=2.5)[1], delta=1)
        self.assertLessEqual(self.sent("DELETE", {}, timeout=2.5)[1], 2.5)
        self.assertAlmostEqual(groups_k3s.REQUEST_SECONDS, self.sent("DELETE", {}, timeout=500)[1], delta=1)


class TransportReplyTest(unittest.TestCase):
    def test_a_reply_that_names_a_field_twice_is_no_answer_so_no_workload_is_read_from_it(self) -> None:
        """The last of two ``replicas`` fields would silently replace the first, so a workload that wants one replica would read as wanting none, and a later
        stop that keeps what wanted a replica would stop it."""
        raw = b'{"spec": {"replicas": 1, "replicas": 0}, "status": {}}'
        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch.object(groups_k3s, "PinnedConnection") as connection,
            mock.patch.object(HttpsTransport, "context", return_value=None),
        ):
            (Path(folder) / "token").write_text("abc")
            answer_with(connection, raw)
            config = KubernetesConfig("https://k3s_api:6443", NAMESPACE, "airbyte", Path(folder) / "token", Path(folder) / "ca.crt")
            transport = HttpsTransport(config)
            self.assertEqual((200, None), transport.request("GET", "/x"))
            with self.assertRaisesRegex(GroupError, "airbyte-worker: the answer is not of the requested object"):
                KubernetesControl(config, transport).wanted(["airbyte_worker"])


class RunningTest(unittest.TestCase):
    def test_a_workload_runs_when_it_has_a_ready_replica_and_the_one_off_entries_never_run(self) -> None:
        cluster = Cluster()
        cluster.objects[("deployments", "airbyte-cron")].update(desired=0, ready=0)
        del cluster.objects[("statefulsets", "airbyte-minio")]
        kubernetes, _ = control(cluster)
        found = kubernetes.running(GROUP)
        self.assertNotIn("airbyte_cron", found)
        self.assertNotIn("airbyte_minio", found)
        self.assertEqual(set(SCALED) - {"airbyte_cron", "airbyte_minio"}, set(found))

    def test_an_answer_that_fails_is_an_error_and_not_an_empty_set(self) -> None:
        cluster = Cluster()
        cluster.fail["airbyte-server"] = 500
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "airbyte-server: HTTP 500") as caught:
            kubernetes.running(GROUP)
        self.assertNotIn(BODY_TEXT, str(caught.exception))

    def test_an_answer_with_a_wrong_type_is_an_error(self) -> None:
        cluster = Cluster()
        cluster.objects[("deployments", "airbyte-server")]["ready"] = "1"
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "airbyte-server: the answer is malformed"):
            kubernetes.running(GROUP)


def answering(cluster: Cluster, answer: Callable[[str, str, Any], tuple[int, Any] | None]) -> None:
    """Let ``answer`` reply to a request in place of the cluster: it gives a reply, or None to let the cluster answer as it would."""
    asked = cluster.request

    def chained(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
        given = asked(method, path, body, timeout=timeout)
        reply = answer(method, path, given)
        return given if reply is None else reply

    cluster.request = chained  # type: ignore[method-assign]


class OneReaderOfEveryReplyTest(unittest.TestCase):
    """Every reply of the API counts only when it is bound to its request by the one shared reader: the NotFound Status of the API version v1, each listed
    row of the list's own kind and version, no UID twice, and a start, a stop and a deletion judged only by a read-back within the one deadline."""

    def test_a_not_found_status_of_another_api_version_is_no_absence_so_the_worker_is_never_scaled_to_zero(self) -> None:
        found = Cluster.not_found("deployments", "airbyte-worker")
        for label, answer in (
            ("API version v2", {**found, "apiVersion": "v2"}),
            ("API version apps/v1", {**found, "apiVersion": "apps/v1"}),
            ("no API version", {key: value for key, value in found.items() if key != "apiVersion"}),
        ):
            cluster = Cluster()

            def worker_404(method: str, path: str, given: tuple[int, Any], answer: Any = answer) -> tuple[int, Any] | None:
                return (404, answer) if method == "GET" and path.endswith("/deployments/airbyte-worker") else None

            answering(cluster, worker_404)
            kubernetes, _ = control(cluster)
            with self.subTest(answer=label):
                with self.assertRaisesRegex(GroupError, "airbyte-worker: HTTP 404"):
                    kubernetes.wanted(["airbyte_worker"])
                with self.assertRaisesRegex(GroupError, "airbyte-worker: HTTP 404"):
                    kubernetes.stop(["airbyte_worker"], 30)
                self.assertEqual(1, cluster.objects[("deployments", "airbyte-worker")]["desired"])
                self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_a_listed_job_pod_row_of_another_api_version_or_kind_makes_the_list_unreadable_and_nothing_is_deleted(self) -> None:
        for label, header in (("API version v2", {"apiVersion": "v2", "kind": "Pod"}), ("kind Secret", {"apiVersion": "v1", "kind": "Secret"})):
            cluster = Cluster()
            cluster.job_pod("source-check-2", "Failed")

            def rows(method: str, path: str, given: tuple[int, Any], header: Mapping[str, str] = header) -> tuple[int, Any] | None:
                if method != "GET" or not urlsplit(path).path.endswith("/pods"):
                    return None
                status, answer = given
                return status, {**answer, "items": [{**header, **item} for item in answer["items"]]}

            answering(cluster, rows)
            kubernetes, _ = control(cluster)
            with self.subTest(row=label), self.assertRaisesRegex(GroupError, "the answer is not the whole list"):
                kubernetes.remove_finished_job_pods(GROUP, 30)
            self.assertEqual([], cluster.deleted())
            self.assertIn("source-check-2", cluster.pods)

    def test_a_listing_with_one_uid_twice_is_unreadable_and_never_a_list_of_fewer_pods(self) -> None:
        cluster = Cluster()
        cluster.job_pod("source-check-2", "Failed")
        cluster.job_pod("source-check-3", "Failed")
        cluster.identities["source-check-3"] = cluster.identities["source-check-2"]
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "the answer is not the whole list"):
            kubernetes.remove_finished_job_pods(GROUP, 30)
        self.assertEqual([], cluster.deleted())

    def test_a_start_whose_ready_read_arrives_after_the_deadline_fails(self) -> None:
        cluster = Cluster()
        cluster.objects[("deployments", "airbyte-worker")].update(desired=0, ready=0)
        kubernetes, clock = control(cluster)
        cluster.time, cluster.seconds_per_request = clock, 0.75
        with self.assertRaisesRegex(GroupError, "did not answer|deadline|after 1 seconds"):
            kubernetes.start(["airbyte_worker"], 1)

    def test_a_start_succeeds_only_when_the_read_back_shows_the_requested_replicas_wanted_and_ready(self) -> None:
        cluster = Cluster()
        found = cluster.objects[("deployments", "airbyte-worker")]
        found.update(desired=0, ready=0)

        def wants_none(method: str, path: str, given: tuple[int, Any]) -> tuple[int, Any] | None:
            if method == "PATCH":
                found.update(desired=0, ready=1)
            return None

        answering(cluster, wants_none)
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "airbyte-worker: ready 1 of 1, wants 0"):
            kubernetes.start(["airbyte_worker"], 10)

    def test_a_first_read_of_not_found_never_skips_the_final_read_back_of_the_controller(self) -> None:
        cluster = Cluster()
        reads = [0]

        def first_not_found(method: str, path: str, given: tuple[int, Any]) -> tuple[int, Any] | None:
            if method == "GET" and path.endswith("/deployments/airbyte-worker"):
                reads[0] += 1
                if reads[0] == 1:
                    return 404, Cluster.not_found("deployments", "airbyte-worker")
            return None

        answering(cluster, first_not_found)
        kubernetes, _ = control(cluster)
        refused: list[str] = []
        # Round 7, finding 3: the read-back shows the worker wanting a replica, so the stop scales it on that read's version and is done only when a later
        # read-back shows it stopped: a first NotFound neither ends the stop nor leaves the worker running.
        self.assertEqual(["airbyte_worker"], kubernetes.stop(["airbyte_worker"], 30, refused=refused))
        self.assertEqual([], refused)
        self.assertGreaterEqual(reads[0], 3)
        self.assertEqual(0, cluster.objects[("deployments", "airbyte-worker")]["desired"])

    def test_a_selected_pod_that_ended_and_remains_keeps_the_stop_from_succeeding(self) -> None:
        for phase in ("Failed", "Succeeded"):
            cluster = Cluster()
            cluster.put("worker-left", phase, deployment_labels("worker"))
            kubernetes, _ = control(cluster)
            with self.subTest(phase=phase), self.assertRaisesRegex(GroupError, rf"worker-left \({phase}\)"):
                kubernetes.stop(["airbyte_worker"], 30)

    def test_every_request_gets_the_budget_that_remains_when_it_is_sent(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        kubernetes, clock = control(cluster)
        sent: list[tuple[float, float | None]] = []
        asked = cluster.request

        def timed(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            sent.append((clock.now, timeout))
            clock.sleep(0.6)
            return asked(method, path, body, timeout=timeout)

        cluster.request = timed  # type: ignore[method-assign]
        kubernetes.stop(["airbyte_worker", "airbyte_server"], 30)
        self.assertGreater(len(sent), 3)
        self.assertEqual([round(30 - at, 6) for at, _ in sent], [None if limit is None else round(limit, 6) for _, limit in sent])

    def test_no_request_is_sent_once_the_budget_has_run_out(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        kubernetes, clock = control(cluster)
        asked = cluster.request
        sent: list[float] = []

        def slow(method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
            sent.append(clock.now)
            clock.sleep(0.6)
            return asked(method, path, body, timeout=timeout)

        cluster.request = slow  # type: ignore[method-assign]
        with self.assertRaises(GroupError):
            kubernetes.stop(["airbyte_worker", "airbyte_server"], 1)
        self.assertTrue(all(at < 1 for at in sent), sent)


def job_pod_deletion(answer: Callable[[str], Any], status: int = 200) -> Cluster:
    """A cluster with one ended job pod whose deletion the API answers with ``status`` and ``answer(name)`` in place of its own reply. The pod is gone."""
    cluster = Cluster()
    cluster.job_pod("source-check-2", "Failed")

    def replaced(method: str, path: str, given: tuple[int, Any]) -> tuple[int, Any] | None:
        return (status, answer(path.rsplit("/", 1)[-1])) if method == "DELETE" else None

    answering(cluster, replaced)
    return cluster


class ReplyAgreesWithItselfTest(unittest.TestCase):
    """A reply counts only when everything in it agrees with itself and with the request: the transport status and the Status code, the body's kind, API
    version and details, a deletion's answer and the pod it asked for. A listing counts only with every field that is read of its type, membership of a
    workload or a sync goes by labels alone, and one deadline bounds every step of an operation, the transport's own preparation too."""

    def test_a_404_whose_status_says_403_is_no_absence_so_the_worker_is_never_scaled_to_zero(self) -> None:
        forbidden = {**Cluster.not_found("deployments", "airbyte-worker"), "code": 403}
        cluster = Cluster()
        answering(cluster, lambda method, path, given: (404, forbidden) if method == "GET" and path.endswith("/deployments/airbyte-worker") else None)
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, "airbyte-worker: HTTP 404"):
            kubernetes.wanted(["airbyte_worker"])
        with self.assertRaisesRegex(GroupError, "airbyte-worker: HTTP 404"):
            kubernetes.stop(["airbyte_worker"], 30)
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_a_deletion_counts_only_when_its_answer_is_the_requested_pod_or_a_status_about_it(self) -> None:
        def secret(name: str) -> dict[str, Any]:
            return {"kind": "Secret", "apiVersion": "v1", "metadata": {"name": name, "namespace": NAMESPACE}}

        def pod(name: str, **metadata: str) -> dict[str, Any]:
            uid = metadata.pop("uid", "uid-2")
            return {"kind": "Pod", "apiVersion": "v1", "metadata": {"name": name, "namespace": NAMESPACE, "uid": uid} | metadata}

        def success(name: str, **details: str) -> dict[str, Any]:
            found = {"name": name, "kind": "pods", "uid": "uid-2"} | details
            return {"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Success", "details": found, "code": 200}

        for label, answer in (
            ("a Secret", secret),
            ("another pod", lambda name: pod("source-check-9")),
            ("the pod of another UID", lambda name: pod(name, uid="uid-9")),
            ("a pod of another namespace", lambda name: pod(name, namespace="default")),
            ("a success Status of another pod", lambda name: success("source-check-9")),
            ("a success Status of another collection", lambda name: success(name, kind="secrets")),
            ("a success Status whose code is not the transport's", lambda name: success(name) | {"code": 202}),
        ):
            cluster = job_pod_deletion(answer)
            kubernetes, _ = control(cluster)
            with self.subTest(answer=label), self.assertRaisesRegex(GroupError, "source-check-2: the answer is not of the requested pod"):
                kubernetes.remove_finished_job_pods(GROUP, 30)
        for label, answer in (("the pod", pod), ("a success Status of the pod", success)):
            kubernetes, _ = control(job_pod_deletion(answer))
            with self.subTest(answer=label):
                self.assertEqual(["source-check-2"], kubernetes.remove_finished_job_pods(GROUP, 30))

    def test_a_refusal_or_a_conflict_of_a_deletion_counts_only_when_its_status_names_the_requested_pod_with_its_own_code(self) -> None:
        for label, status, answer in (
            ("a conflict of another pod", 409, lambda name: Cluster.failure(409, "Conflict", "pods", "source-check-9")),
            ("a conflict whose code says 404", 409, lambda name: Cluster.failure(404, "Conflict", "pods", name)),
            ("a conflict with the reason of a refusal", 409, lambda name: Cluster.failure(409, "Forbidden", "pods", name)),
            ("a NotFound whose code says 409", 404, lambda name: Cluster.failure(409, "NotFound", "pods", name)),
        ):
            cluster = job_pod_deletion(answer, status)
            cluster.pods_end_after_delete = False
            kubernetes, clock = control(cluster)
            with self.subTest(answer=label):
                with self.assertRaisesRegex(GroupError, f"source-check-2: HTTP {status}"):
                    kubernetes.remove_finished_job_pods(GROUP, 30)
                self.assertEqual(0, clock.now, "the reply fails at once and is never waited on")

    def test_a_running_pod_with_the_job_label_is_a_pod_of_a_sync_whatever_its_name(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        cluster.job_pod("airbyte-replication-job-4", "Running")
        kubernetes, _ = control(cluster)
        with self.assertRaisesRegex(GroupError, r"still running after .*airbyte-replication-job-4 \(Running\)"):
            kubernetes.stop(GROUP, 30)

    def test_a_pod_is_never_a_workloads_by_its_name_alone(self) -> None:
        cluster = Cluster()
        all_down(cluster)
        cluster.put("airbyte-worker-7f9c", "Running", {"app.kubernetes.io/name": "unrelated"})
        kubernetes, _ = control(cluster)
        self.assertEqual([], kubernetes.stop(["airbyte_worker"], 30))

    def test_a_listed_row_whose_fields_are_not_of_their_type_is_a_refusal_and_never_a_type_error(self) -> None:
        for label, change in (
            ("a UID that is a list", {"uid": []}),
            ("a UID that is a number", {"uid": 7}),
            ("labels that are a list", {"labels": ["app"]}),
            ("a label value that is a number", {"labels": {"app": 1}}),
        ):
            cluster = Cluster()
            all_down(cluster)
            cluster.put("worker-left", "Succeeded", {"app": "other"})

            def typed(method: str, path: str, given: tuple[int, Any], change: Mapping[str, Any] = change) -> tuple[int, Any] | None:
                if method != "GET" or not urlsplit(path).path.endswith("/pods"):
                    return None
                status, answer = given
                items = [{**item, "metadata": {**item["metadata"], **change}} for item in answer["items"]]
                return status, {**answer, "items": items}

            answering(cluster, typed)
            kubernetes, _ = control(cluster)
            with self.subTest(row=label), self.assertRaisesRegex(GroupError, "listing the pods.*the answer is malformed"):
                kubernetes.stop(["airbyte_worker"], 30)

    def test_the_preparation_of_a_request_counts_against_the_one_deadline_and_nothing_is_sent_after_it(self) -> None:
        def slow_context(_transport: HttpsTransport) -> None:
            time.sleep(0.3)

        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch.object(groups_k3s, "exchange", return_value=(200, b"{}")) as exchange,
            mock.patch.object(HttpsTransport, "context", slow_context),
            mock.patch.object(groups_k3s, "PinnedConnection"),
        ):
            (Path(folder) / "token").write_text("abc")
            config = KubernetesConfig("https://k3s_api:6443", NAMESPACE, "airbyte", Path(folder) / "token", Path(folder) / "ca.crt")
            with self.assertRaisesRegex(GroupError, "not ready after 0.2 seconds|did not answer"):
                KubernetesControl(config, HttpsTransport(config)).start(["airbyte_worker"], 0.2)
        self.assertEqual(0, exchange.call_count, "no request is sent once the deadline has passed")


class TokenTest(unittest.TestCase):
    def test_the_token_file_is_read_into_the_bearer_header_and_no_message_holds_it(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            token_file = Path(folder) / "token"
            token_file.write_text(f"{PLANTED_VALUE}\n")
            config = KubernetesConfig("https://k3s_api:6443", NAMESPACE, "airbyte", token_file, Path(folder) / "ca.crt")
            self.assertEqual(f"Bearer {PLANTED_VALUE}", HttpsTransport(config).authorization())
            token_file.write_text("")
            with self.assertRaises(GroupError) as empty:
                HttpsTransport(config).authorization()
            self.assertNotIn(PLANTED_VALUE, str(empty.exception))
            with self.assertRaises(GroupError) as missing:
                HttpsTransport(KubernetesConfig(config.api, NAMESPACE, "airbyte", Path(folder) / "none", config.ca_file)).authorization()
            self.assertIn("none", str(missing.exception))

    def write_token(self, folder: str, content: bytes) -> HttpsTransport:
        token_file = Path(folder) / "token"
        token_file.write_bytes(content)
        return HttpsTransport(KubernetesConfig("https://k3s_api:6443", NAMESPACE, "airbyte", token_file, Path(folder) / "ca.crt"))

    def test_a_token_that_is_a_header_safe_token_is_used_as_it_is(self) -> None:
        for token in ("eyJhbGciOiJSUzI1NiJ9.eyJpc3MiOiJrOHMifQ.c2ln-_x~y+z/w", "abc==", "a"):
            with self.subTest(token=token), tempfile.TemporaryDirectory() as folder:
                self.assertEqual(f"Bearer {token}", self.write_token(folder, f"{token}\r\n".encode()).authorization())

    def test_a_token_a_header_cannot_hold_is_refused_with_the_fixed_message_and_no_error_holds_it(self) -> None:
        values = {name: value.encode() for name, value in unsafe_values(PLANTED_VALUE).items()}
        values["invalid UTF-8"] = PLANTED_VALUE.encode() + b"\xff\xfe"
        values["a break inside"] = f"{PLANTED_VALUE}\n{PLANTED_VALUE}".encode()
        for name, content in values.items():
            with self.subTest(character=name), tempfile.TemporaryDirectory() as folder:
                error, text = raised_text(self.write_token(folder, content).authorization, GroupError, "authorization")
                self.assertEqual("the token file token does not hold a valid token", str(error))
                self.assertNotIn(PLANTED_VALUE, text)

    def test_a_refused_token_stops_the_request_before_any_connection_is_made(self) -> None:
        for name, value in unsafe_values(PLANTED_VALUE).items():
            with self.subTest(character=name), tempfile.TemporaryDirectory() as folder, mock.patch.object(groups_k3s, "PinnedConnection") as connection:
                transport = self.write_token(folder, value.encode())
                error, text = raised_text(partial(transport.request, "GET", "/api/v1/namespaces"), GroupError, "authorization")
                self.assertEqual("the token file token does not hold a valid token", str(error))
                self.assertNotIn(PLANTED_VALUE, text)
                connection.assert_not_called()


if __name__ == "__main__":
    unittest.main()
