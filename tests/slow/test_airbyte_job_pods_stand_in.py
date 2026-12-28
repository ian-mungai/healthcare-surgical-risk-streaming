"""The deploy's job pod deletion and the group account's access check, through the real ``ansible-playbook`` and the real ``kubectl`` against a stand-in
Kubernetes API on this computer. A stand-in ``k3s`` on PATH runs ``k3s kubectl`` as the local ``kubectl`` with no kubeconfig and the stand-in's address, so no
cluster can be reached. The API answers an access review from the rendered Role and holds a deletion to its preconditions as the real one does: a UID or a
resource version that does not match the object is a conflict, and a deletion with no precondition removes whatever holds the name.

Failure modes covered here:

- The deploy's access check asks an answer that the rendered Role does not give, so every deploy stops.
- A pod is deleted by name after it was listed, so a waiting pod or a running pod without the job label that took the name since is deleted.
- Text that ``kubectl`` writes to a stream, which can repeat what the server sent, reaches the playbook's output.
- A pod that ends after the deletion's first listing stays, or a pod that cannot be removed keeps the deploy waiting or passes it.
- The connection step, whose source discovery starts a job pod, leaves it behind: nothing deletes after it, nothing deletes when it fails, or the deletion
  passes while a job pod still runs.
- The admission policy that holds the group commands' account is not applied, not as it is tracked, only after a deletion, or is missing and pods are deleted
  all the same. The stand-in stores the two objects that ``kubectl apply`` sends and evaluates no CEL: that the cluster enforces them is for the host.

Isolation: k3s runs on the host only. What this cannot show (k3s, its own ``kubectl``, a real pod's life cycle) is for the host runs.
"""

from __future__ import annotations

import getpass
import grp
import json
import os
import re
import shutil
import tempfile
import threading
import time
import unittest
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import jinja2
import yaml

from scripts.stack.yaml_text import load_yaml
from tests.fast.test_k3s_group_access import ACCOUNT, NAMESPACE, allowed, render
from tests.slow.ansible_support import PLAYBOOK_SECONDS, ROLES, ansible_command, environment, staged_ansible
from tests.slow.test_airbyte_connection_role import VARIABLES as CONNECTION_VARIABLES
from tests.slow.test_airbyte_group_command import MARKER as STREAM_MARKER
from tests.slow.test_airbyte_group_command import STOPPED_LINE, DockerStandIn
from tests.slow.test_airbyte_role import values as connection_values

ROOT = Path(__file__).resolve().parents[2]
TASKS = ROLES / "airbyte" / "tasks"
KUBECTL = shutil.which("kubectl")
MARKER = "synthetic-marker-in-a-server-message-0123456789"
ADMISSION = "admissionregistration.k8s.io"
ADMISSION_KINDS = {"validatingadmissionpolicies": "ValidatingAdmissionPolicy", "validatingadmissionpolicybindings": "ValidatingAdmissionPolicyBinding"}
Pod = dict[str, Any]


class Api:
    """The pods of Airbyte's namespace and what the stand-in was asked. ``before_delete`` runs once before the first deletion of a name is judged, and
    ``after_delete`` once after it."""

    def __init__(self) -> None:
        self.pods: dict[str, Pod] = {}
        self.serial = 0
        self.refuse = 0
        self.stuck: set[str] = set()
        self.before_delete: dict[str, Callable[[], None]] = {}
        self.after_delete: dict[str, Callable[[], None]] = {}
        self.deletions: list[tuple[str, dict[str, Any]]] = []
        self.listings = 0
        self.ends_after_listings: dict[str, int] = {}
        # The cluster-wide objects that were applied, by kind and name; the kinds that the cluster takes and does not keep; and the order of the changes.
        self.objects: dict[tuple[str, str], dict[str, Any]] = {}
        self.dropped: set[str] = set()
        self.changes: list[str] = []

    def put(self, name: str, phase: str, labels: dict[str, str] | None = None) -> None:
        self.serial += 1
        self.pods[name] = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": name,
                "namespace": NAMESPACE,
                "uid": f"uid-{self.serial}",
                "resourceVersion": str(self.serial),
                "labels": {"airbyte": "job-pod"} if labels is None else labels,
            },
            "spec": {"containers": [{"name": "c", "image": "x", "env": [{"name": "SETTING", "value": MARKER}]}]},
            "status": {"phase": phase},
        }

    def listed(self) -> None:
        """After a listing of the pods: each pod that is to end ends once the listing's count reaches its number."""
        self.listings += 1
        for name, count in list(self.ends_after_listings.items()):
            if self.listings >= count and name in self.pods:
                del self.ends_after_listings[name]
                self.serial += 1
                self.pods[name]["status"]["phase"] = "Succeeded"
                self.pods[name]["metadata"]["resourceVersion"] = str(self.serial)

    def phases(self) -> dict[str, str]:
        return {name: pod["status"]["phase"] for name, pod in sorted(self.pods.items())}

    def matching(self, query: dict[str, list[str]]) -> list[Pod]:
        found = []
        for name, pod in sorted(self.pods.items()):
            labels = [part.split("=", 1) for part in ",".join(query.get("labelSelector", [])).split(",") if part]
            fields = [part.split("=", 1) for part in ",".join(query.get("fieldSelector", [])).split(",") if part]
            held = {"status.phase": pod["status"]["phase"], "metadata.name": name}
            if all(pod["metadata"]["labels"].get(key) == value for key, value in labels) and all(held.get(key) == value for key, value in fields):
                found.append(pod)
        return found

    def delete(self, name: str, options: dict[str, Any]) -> tuple[int, str]:
        self.deletions.append((name, options))
        self.changes.append("pod deletion")
        if hook := self.before_delete.pop(name, None):
            hook()
        if self.refuse:
            return self.refuse, f"pods is forbidden: {MARKER}"
        if name not in self.pods:
            return 404, f"pod not found {MARKER}"
        metadata = self.pods[name]["metadata"]
        if any(metadata.get(key) != value for key, value in (options.get("preconditions") or {}).items()):
            return 409, f"the precondition does not hold {MARKER}"
        if name not in self.stuck:
            del self.pods[name]
        if hook := self.after_delete.pop(name, None):
            hook()
        return 200, ""


def protobuf_fields(data: bytes) -> dict[int, bytes]:
    """The length-delimited fields of one protobuf message, by field number. Numbers are skipped."""
    found: dict[int, bytes] = {}
    position = 0

    def number() -> int:
        nonlocal position
        value = shift = 0
        while True:
            byte = data[position]
            position += 1
            value |= (byte & 0x7F) << shift
            shift += 7
            if byte < 0x80:
                return value

    while position < len(data):
        key = number()
        if key & 7 == 2:
            length = number()
            found[key >> 3] = data[position : position + length]
            position += length
        elif key & 7 == 0:
            number()
        else:
            raise ValueError("a protobuf field of another wire type")
    return found


def asked_of(body: bytes, content_type: str) -> dict[str, str]:
    """The resource attributes of an access review. ``kubectl`` sends it as protobuf (``k8s\0``, then ``Unknown``, whose field 2 is the review; the review's
    field 2 is its spec and the spec's field 1 the attributes) and reads a JSON answer."""
    if "protobuf" not in content_type:
        return dict(json.loads(body).get("spec", {}).get("resourceAttributes", {}))
    attributes = protobuf_fields(protobuf_fields(protobuf_fields(protobuf_fields(body[4:])[2])[2])[1])
    return {name: attributes.get(number, b"").decode() for number, name in ((1, "namespace"), (2, "verb"), (3, "group"), (5, "resource"), (6, "subresource"))}


def resources(kind: str, names: list[tuple[str, str]], *, namespaced: bool = True) -> dict[str, Any]:
    verbs = ["get", "list", "watch", "create", "patch", "update", "delete", "deletecollection"]
    return {
        "kind": "APIResourceList",
        "groupVersion": kind,
        "resources": [{"name": name, "singularName": "", "namespaced": namespaced, "kind": title, "verbs": verbs} for name, title in names],
    }


DISCOVERY: dict[str, Any] = {
    "/api": {"kind": "APIVersions", "versions": ["v1"], "serverAddressByClientCIDRs": []},
    # What ``kubectl apply`` reads before it creates an object: an OpenAPI index with no schema and no custom resource.
    "/openapi/v3": {"paths": {}},
    "/apis/apiextensions.k8s.io/v1/customresourcedefinitions": {"kind": "CustomResourceDefinitionList", "apiVersion": "apiextensions.k8s.io/v1", "items": []},
    "/apis": {
        "kind": "APIGroupList",
        "apiVersion": "v1",
        "groups": [
            {
                "name": group,
                "versions": [{"groupVersion": f"{group}/v1", "version": "v1"}],
                "preferredVersion": {"groupVersion": f"{group}/v1", "version": "v1"},
            }
            for group in ("apps", "authorization.k8s.io", ADMISSION)
        ],
    },
    "/api/v1": resources("v1", [("pods", "Pod"), ("secrets", "Secret")]),
    "/apis/apps/v1": resources("apps/v1", [("deployments", "Deployment"), ("statefulsets", "StatefulSet")]),
    "/apis/authorization.k8s.io/v1": resources("authorization.k8s.io/v1", [("selfsubjectaccessreviews", "SelfSubjectAccessReview")]),
    f"/apis/{ADMISSION}/v1": resources(f"{ADMISSION}/v1", [(plural, kind) for plural, kind in ADMISSION_KINDS.items()], namespaced=False),
}


def handler(api: Api) -> type[BaseHTTPRequestHandler]:
    role = next(document for document in render() if document["kind"] == "Role")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - the name of the base class
            pass

        def reply(self, status: int, document: dict[str, Any]) -> None:
            body = json.dumps(document).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def failure(self, status: int, message: str) -> None:
            reason = {403: "Forbidden", 404: "NotFound", 409: "Conflict", 500: "InternalError"}[status]
            self.reply(status, {"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": reason, "code": status, "message": message})

        def raw_body(self) -> bytes:
            """The whole body, also when it comes in chunks: ``kubectl delete --raw`` sends a body from standard input so, with no content type. The real
            API server reads it whole, takes JSON when no type is named and refuses a body that it cannot decode (kubernetes v1.37.2,
            ``apiserver/pkg/endpoints/handlers/delete.go`` and ``negotiation/negotiate.go``)."""
            if "chunked" not in self.headers.get("Transfer-Encoding", ""):
                return self.rfile.read(int(self.headers.get("Content-Length") or 0))
            parts = []
            while size := int(self.rfile.readline().strip() or b"0", 16):
                parts.append(self.rfile.read(size))
                self.rfile.readline()
            self.rfile.readline()
            return b"".join(parts)

        def body(self) -> dict[str, Any]:
            raw = self.raw_body()
            return json.loads(raw) if raw else {}

        def do_GET(self) -> None:
            address = urlsplit(self.path)
            query = parse_qs(address.query)
            parts = address.path.split("/")
            if address.path == "/openapi/v2":
                # An empty document in the form that kubectl asks for.
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", "0")
                self.end_headers()
            elif address.path.startswith(f"/apis/{ADMISSION}/v1/") and len(parts) == 6:
                found = api.objects.get((ADMISSION_KINDS.get(parts[4], ""), parts[5]))
                if found is None:
                    self.failure(404, "not found")
                else:
                    self.reply(200, found)
            elif address.path in DISCOVERY:
                self.reply(200, DISCOVERY[address.path])
            elif address.path == f"/api/v1/namespaces/{NAMESPACE}/pods":
                if query.get("watch") == ["true"]:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    time.sleep(1)
                else:
                    found = {"kind": "PodList", "apiVersion": "v1", "metadata": {"resourceVersion": str(api.serial)}, "items": api.matching(query)}
                    self.reply(200, found)
                    api.listed()
            elif (name := address.path.rsplit("/", 1)[-1]) in api.pods:
                self.reply(200, api.pods[name])
            else:
                self.failure(404, "not found")

        def do_DELETE(self) -> None:
            options = self.body()
            name = urlsplit(self.path).path.rsplit("/", 1)[-1]
            held = api.pods.get(name, {})
            status, message = api.delete(name, options)
            if status == 200:
                self.reply(200, api.pods.get(name, held))
            else:
                self.failure(status, message)

        def do_POST(self) -> None:
            if self.path.startswith(f"/apis/{ADMISSION}/v1/"):
                created = self.body()
                api.changes.append(f"create {created['kind']}")
                if created["kind"] not in api.dropped:
                    api.objects[(created["kind"], created["metadata"]["name"])] = created
                self.reply(201, created)
                return
            asked = asked_of(self.raw_body(), self.headers.get("Content-Type", ""))
            subject = self.headers.get("Impersonate-User") == f"system:serviceaccount:{NAMESPACE}:{ACCOUNT}"
            granted = (
                subject
                and asked.get("namespace") == NAMESPACE
                and allowed(role["rules"], asked.get("verb", ""), asked.get("group", ""), asked.get("resource", ""), asked.get("subresource", ""))
            )
            self.reply(201, {"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "spec": {}, "status": {"allowed": bool(granted)}})

    return Handler


@unittest.skipUnless(KUBECTL, "kubectl is not on this computer")
class StandIn(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="job_pod_stand_in_")
        self.addCleanup(folder.cleanup)
        self.work = Path(folder.name)
        self.api = Api()
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler(self.api))
        server.daemon_threads = True
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        (self.work / "bin").mkdir()
        (self.work / "airbyte").mkdir()
        k3s = self.work / "bin" / "k3s"
        k3s.write_text(
            '#!/bin/sh\n[ "$1" = kubectl ] || exit 64\nshift\n'
            f'exec "{KUBECTL}" --kubeconfig=/dev/null --server=http://127.0.0.1:{server.server_port} --cache-dir="{self.work}/cache" "$@"\n'
        )
        k3s.chmod(0o755)

    def play(self, tasks: list[dict[str, Any]], **variables: object) -> tuple[int, str]:
        """Run the tasks on this computer with ``-v``, so that every result that is not censored is in the output."""
        playbook = self.work / "play.yml"
        playbook.write_text(yaml.safe_dump([{"hosts": "localhost", "connection": "local", "gather_facts": False, "tasks": tasks}], sort_keys=False))
        values = {
            "airbyte_namespace": NAMESPACE,
            "airbyte_directory": str(self.work / "airbyte"),
            "airbyte_owner": getpass.getuser(),
            "airbyte_group": grp.getgrgid(os.getgid()).gr_name,
        } | variables
        env = environment(self.work)
        env |= {"PATH": f"{self.work / 'bin'}:{ROOT / '.venv' / 'bin'}:/usr/bin:/bin", "HOME": str(self.work)}
        result = ansible_command(
            "ansible-playbook",
            ["-v", "-i", "localhost,", "--extra-vars", json.dumps(values), str(playbook)],
            cwd=self.work,
            env=env,
            timeout=PLAYBOOK_SECONDS,
            executes=True,
        )
        return result.returncode, result.stdout + result.stderr

    def deploy_step(self, **variables: object) -> tuple[int, str]:
        """The deploy's step as the role's own tasks, so that its files are found as in the deploy."""
        return self.play([{"ansible.builtin.include_role": {"name": str(staged_ansible() / "roles" / "airbyte"), "tasks_from": "job_pods.yml"}}], **variables)

    def recap(self, output: str) -> tuple[int, int]:
        found = re.search(r"changed=(\d+)\s+unreachable=\d+\s+failed=(\d+)", output)
        if found is None:
            self.fail(f"no recap in the output:\n{output[-3000:]}")
        return int(found.group(1)), int(found.group(2))


class DeployStepTest(StandIn):
    def mixed(self) -> None:
        for name, phase in (("replication-job-1-attempt-0", "Succeeded"), ("source-check-2", "Failed")):
            self.api.put(name, phase)
        self.api.put("airbyte-airbyte-bootloader", "Succeeded", labels={"app": "airbyte"})
        self.api.put("airbyte-airbyte-server", "Running", labels={"app": "airbyte"})

    def test_only_the_ended_job_pods_are_deleted_each_with_the_preconditions_it_was_listed_with_and_a_second_run_changes_nothing(self) -> None:
        self.mixed()
        listed = {name: {key: pod["metadata"][key] for key in ("uid", "resourceVersion")} for name, pod in self.api.pods.items()}
        code, output = self.deploy_step()
        self.assertEqual(0, code, output)
        self.assertEqual((1, 0), tuple(min(item, 1) for item in self.recap(output)), output)
        self.assertEqual({"airbyte-airbyte-bootloader": "Succeeded", "airbyte-airbyte-server": "Running"}, self.api.phases())
        self.assertEqual(
            {name: listed[name] for name in ("replication-job-1-attempt-0", "source-check-2")},
            {name: options.get("preconditions") for name, options in self.api.deletions},
        )
        code, output = self.deploy_step()
        self.assertEqual((0, (0, 0)), (code, self.recap(output)), output)

    def test_a_waiting_pod_that_took_the_name_after_the_listing_is_not_deleted(self) -> None:
        self.api.put("source-check-2", "Failed")
        self.api.before_delete["source-check-2"] = lambda: self.api.put("source-check-2", "Pending")
        code, output = self.deploy_step(airbyte_job_pods_seconds=8)
        self.assertEqual({"source-check-2": "Pending"}, self.api.phases(), output)
        self.assertNotEqual(0, code, output)
        self.assertIn("exit status 5", output)

    def test_a_job_pod_that_still_runs_at_the_deadline_fails_the_deploy_also_when_it_is_the_only_pod_and_is_never_deleted(self) -> None:
        self.api.put("source-discover-7", "Running")
        code, output = self.deploy_step(airbyte_job_pods_seconds=8)
        self.assertEqual(({"source-discover-7": "Running"}, []), (self.api.phases(), self.api.deletions), output)
        self.assertNotEqual(0, code, output)
        self.assertIn("exit status 5", output)
        self.assertIn("left=Running:1", output)
        self.assertIn(
            "If Airbyte is stopped, start the ingestion group through its group command. Let the job finish or cancel it in Airbyte, then retry.",
            " ".join(output.replace("\\n", " ").split()),
        )

    def test_a_running_pod_without_the_job_label_that_took_the_name_after_the_listing_is_not_deleted(self) -> None:
        self.api.put("source-check-2", "Failed")
        self.api.before_delete["source-check-2"] = lambda: self.api.put("source-check-2", "Running", labels={"app": "other"})
        code, output = self.deploy_step()
        self.assertEqual({"source-check-2": "Running"}, self.api.phases(), output)
        self.assertEqual(0, code, output)

    def test_no_text_of_a_kubectl_stream_reaches_the_output_and_the_failure_states_the_exit_status(self) -> None:
        for status in (403, 500):
            with self.subTest(status=status):
                self.api.put("source-check-2", "Failed")
                self.api.refuse = status
                code, output = self.deploy_step()
                self.assertNotEqual(0, code, output)
                self.assertNotIn(MARKER, output)
                self.assertIn("exit status 4", output)
                self.assertIn("left=Failed:1", output)

    def test_a_pod_that_ends_after_the_first_deletion_is_found_by_a_later_listing_and_deleted(self) -> None:
        self.api.put("source-check-2", "Failed")
        self.api.put("replication-job-3-attempt-0", "Running")
        self.api.after_delete["source-check-2"] = lambda: self.api.put("replication-job-3-attempt-0", "Succeeded")
        code, output = self.deploy_step()
        self.assertEqual({}, self.api.phases(), output)
        self.assertEqual(0, code, output)

    def test_a_pod_that_stays_fails_the_deploy_at_the_deadline_with_its_phase(self) -> None:
        self.api.put("source-check-2", "Failed")
        self.api.stuck.add("source-check-2")
        started = time.monotonic()
        code, output = self.deploy_step(airbyte_job_pods_seconds=8)
        self.assertNotEqual(0, code, output)
        self.assertLess(time.monotonic() - started, 45, output)
        self.assertNotIn(MARKER, output)
        self.assertIn("exit status 5", output)
        self.assertIn("left=Failed:1", output)


def tracked_policy() -> list[dict[str, Any]]:
    """The policy and its binding as the tracked template renders them for the account of the role."""
    template = (ROLES / "airbyte" / "templates" / "job_pod_policy.yaml.j2").read_text()
    text = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=True).from_string(template)
    rendered = text.render(airbyte_namespace=NAMESPACE, airbyte_group_account=ACCOUNT, airbyte_job_pod_policy=f"{ACCOUNT}-ended-job-pods-only")
    return [document for document in yaml.safe_load_all(rendered) if document]


class JobPodPolicyStepTest(StandIn):
    def applied(self) -> list[dict[str, Any]]:
        """The two stored objects without what ``kubectl apply`` adds to them."""
        found = []
        for kind in ("ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"):
            item = self.api.objects.get((kind, f"{ACCOUNT}-ended-job-pods-only"), {})
            found.append(item | {"metadata": {"name": item.get("metadata", {}).get("name")}} if item else {})
        return found

    def test_the_deploy_step_applies_the_tracked_policy_and_its_binding_before_it_deletes_and_a_second_run_changes_neither(self) -> None:
        self.api.put("source-check-2", "Failed")
        code, output = self.deploy_step()
        self.assertEqual(0, code, output)
        self.assertEqual(tracked_policy(), self.applied(), output)
        self.assertEqual(["create ValidatingAdmissionPolicy", "create ValidatingAdmissionPolicyBinding", "pod deletion"], self.api.changes, output)
        code, output = self.deploy_step()
        self.assertEqual((0, (0, 0)), (code, self.recap(output)), output)

    def test_a_policy_or_a_binding_that_is_not_in_the_cluster_after_the_apply_stops_the_step_with_no_deletion(self) -> None:
        for missing in ("ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"):
            with self.subTest(missing=missing):
                self.api.objects.clear()
                self.api.dropped = {missing}
                self.api.put("source-check-2", "Failed")
                code, output = self.deploy_step()
                self.assertEqual(({"source-check-2": "Failed"}, []), (self.api.phases(), self.api.deletions), output)
                self.assertNotEqual(0, code, output)
                self.assertIn("or its binding is not in the cluster", output)


class StartSweepTest(StandIn):
    """The deploy's first deletion, which the k3s role runs once k3s is confirmed usable, on a host where nothing of Airbyte's role has run yet."""

    def test_the_k3s_roles_start_sweep_deletes_a_leftover_pod_on_a_host_without_airbytes_folder(self) -> None:
        document: Any = load_yaml((ROLES / "k3s" / "tasks" / "main.yml").read_text())
        sweeps = [task for task in document if task.get("ansible.builtin.include_role") == {"name": "airbyte", "tasks_from": "job_pods.yml"}]
        self.assertEqual(1, len(sweeps), "the k3s role deletes no job pod of an earlier run")
        sweep = dict(sweeps[0]) | {"ansible.builtin.include_role": {"name": str(staged_ansible() / "roles" / "airbyte"), "tasks_from": "job_pods.yml"}}
        self.api.put("source-check-2", "Failed")
        folder = self.work / "fresh" / "platform" / "airbyte"
        (self.work / "fresh" / "platform").mkdir(parents=True)
        code, output = self.play([sweep], airbyte_directory=str(folder))
        self.assertEqual(0, code, output)
        self.assertEqual({}, self.api.phases(), output)
        self.assertTrue((folder / "delete_ended_job_pods.py").is_file(), output)

    def test_the_deletion_step_makes_airbytes_folder_when_the_host_does_not_have_it_yet(self) -> None:
        self.api.put("source-check-2", "Failed")
        code, output = self.deploy_step(airbyte_directory=str(self.work / "not_yet"))
        self.assertEqual(0, code, output)
        self.assertEqual({}, self.api.phases(), output)


K3S_TASKS = ROLES / "k3s" / "tasks"
# What the k3s role's later checks read, with a fault planted in one of them: encryption at rest off, or a leftover of the bundled ingress controller.
LATER_CHECKS = {
    "encryption": ("Encryption Status: Disabled", "pod/coredns", "secret encryption"),
    "ingress": ("Encryption Status: Enabled\nCurrent Rotation Stage: start\nServer Encryption Hashes: All hashes match", "pod/traefik-legacy", "ingress"),
}
BRIDGE_STEP = {"name": "pod_guard", "tasks_from": "bridge.yml"}
BRIDGE_STAND_IN = "the pod guard's bridge step ran here"
DELETION = "Wait for Airbyte's job pods to end and delete them]"


class LaterK3sCheckTest(StandIn):
    """The k3s role from its first readiness check on, through the real ``ansible-playbook``, with a fault planted in one of its later checks: the start
    deletion has run by then, and the pod guard's bridge step after it. ``k3s kubectl`` calls of the deletion and its policy reach the stand-in API as in
    the other cases. The bridge step loads nftables rules, so here it is a task of the same name that prints a fixed line; ``test_pod_guard`` tests it."""

    def role_from_the_first_readiness_check(self, fault: str) -> tuple[int, str]:
        encryption, objects, _ = LATER_CHECKS[fault]
        (self.work / "encryption").write_text(encryption.replace("\\n", "\n") + "\n")
        (self.work / "objects").write_text(objects + "\n")
        real = (self.work / "bin" / "k3s").read_text().split("\n")
        forward = next(line for line in real if line.startswith("exec "))
        node = '["--disable", "traefik", "--disable", "servicelb"]'
        (self.work / "bin" / "k3s").write_text(
            "#!/bin/sh\n"
            f'[ "$1" = secrets-encrypt ] && {{ cat "{self.work}/encryption"; exit 0; }}\n'
            '[ "$1" = kubectl ] || exit 64\nshift\n'
            'case "$1 $2 $3" in\n'
            '"wait --for=condition=Ready "*) echo "node/stand-in condition met"; exit 0 ;;\n'
            f"\"get node --output\") echo '{node}'; exit 0 ;;\n"
            f'"get pods,daemonsets,services --all-namespaces") cat "{self.work}/objects"; exit 0 ;;\n'
            "esac\n"
            f"{forward}\n"
        )
        document: Any = load_yaml((K3S_TASKS / "main.yml").read_text())
        first = next(index for index, task in enumerate(document) if task.get("ansible.builtin.include_tasks") == "wait_ready.yml")
        tasks: list[dict[str, Any]] = []
        for task in document[first:]:
            task = dict(task)
            if "ansible.builtin.include_tasks" in task:
                # As the role's own tasks, so the role's module and its dependency on the shared module_utils load.
                task["ansible.builtin.include_role"] = {
                    "name": str(staged_ansible() / "roles" / "k3s"),
                    "tasks_from": task.pop("ansible.builtin.include_tasks"),
                }
            if task.get("ansible.builtin.include_role") == BRIDGE_STEP:
                task = {"name": task["name"], "ansible.builtin.debug": {"msg": BRIDGE_STAND_IN}}
            elif task.get("ansible.builtin.include_role", {}).get("name") in ("airbyte", "pod_guard"):
                role = task["ansible.builtin.include_role"]
                task["ansible.builtin.include_role"] = role | {"name": str(staged_ansible() / "roles" / role["name"])}
            tasks.append(task)
        return self.play(tasks, k3s_ready_deadline_seconds=25)

    def test_a_later_k3s_check_that_fails_comes_after_the_ended_job_pod_is_deleted_with_one_delete_and_after_the_bridge_step(self) -> None:
        for fault in LATER_CHECKS:
            with self.subTest(fault=fault):
                self.api.deletions.clear()
                self.api.put("source-check-2", "Failed")
                code, output = self.role_from_the_first_readiness_check(fault)
                self.assertNotEqual(0, code, output)
                self.assertEqual(({}, ["source-check-2"]), (self.api.phases(), [name for name, _ in self.api.deletions]), output)
                self.assertIn(DELETION, output)
                self.assertIn(BRIDGE_STAND_IN, output)
                deleted, bridge = output.index(DELETION), output.index(BRIDGE_STAND_IN)
                self.assertLess(deleted, bridge, "the ended job pods are deleted before the pod guard's bridge step")
                self.assertIn(LATER_CHECKS[fault][2], output[bridge:], "the later check runs after the bridge step")


class GrantStepTest(StandIn):
    """The role's grant of the pod deletion (``group_access.yml``), as ``stack.yml`` runs it on a host where no deletion step has run: the admission policy
    comes first. A stand-in ``k3s`` keeps each command; the steps after the grant need the cluster and a root user, and are not followed here."""

    def grant(self, *, found: str, read: str = 'echo "c3RhbmQtaW4="; exit 0', deadline: int = 2) -> tuple[int, str, list[str]]:
        calls = self.work / "k3s_calls"
        calls.write_text("")
        (self.work / "found").write_text(found)
        (self.work / "bin" / "k3s").write_text(
            f'#!/bin/sh\necho "$*" >> "{calls}"\n'
            'case "$*" in\n'
            f'"kubectl get validatingadmissionpolicy"*) cat "{self.work}/found"; exit 0 ;;\n'
            '"kubectl apply "*) echo "object created"; exit 0 ;;\n'
            f'"kubectl get secret "*) {read} ;;\n'
            "esac\nexit 1\n"
        )
        include = {"ansible.builtin.include_role": {"name": str(staged_ansible() / "roles" / "airbyte"), "tasks_from": "group_access.yml"}}
        code, output = self.play([include], airbyte_secrets_directory=str(self.work / "secrets"), airbyte_group_access_deadline_seconds=deadline)
        return code, output, calls.read_text().splitlines()

    def applied(self, calls: list[str]) -> list[str]:
        return [call.rsplit("/", 1)[-1] for call in calls if call.startswith("kubectl apply ")]

    def test_the_policy_is_applied_and_both_objects_are_read_back_before_the_role_is_applied(self) -> None:
        _, output, calls = self.grant(found="validatingadmissionpolicy/x\nvalidatingadmissionpolicybinding/x\n")
        self.assertEqual(["job_pod_policy.yaml", "group_access.yaml"], self.applied(calls), output)
        read = next((index for index, call in enumerate(calls) if call.startswith("kubectl get validatingadmissionpolicy")), -1)
        grant = next(index for index, call in enumerate(calls) if call.endswith("group_access.yaml"))
        self.assertTrue(0 <= read < grant, calls)

    def test_a_token_that_never_comes_stops_the_step_at_the_deadline_however_slow_each_read_is(self) -> None:
        """Each read takes 4 seconds, so a wait that counts the 10 seconds in reads of 2 seconds asks six times, for more than half a minute."""
        objects = "validatingadmissionpolicy/x\nvalidatingadmissionpolicybinding/x\n"
        for name, read, most in (("a slow refusal", "sleep 4; exit 1", 2), ("an empty token", "exit 0", 6)):
            with self.subTest(name):
                code, output, calls = self.grant(found=objects, read=read, deadline=10)
                reads = [call for call in calls if call.startswith("kubectl get secret ")]
                self.assertNotEqual(0, code, output)
                self.assertTrue(1 < len(reads) <= most, reads)
                self.assertEqual([], [call for call in reads if ".data.token" not in call], "the step stops at the token and reads nothing after it")

    def test_a_policy_or_a_binding_that_is_not_in_the_cluster_stops_the_step_before_the_role_is_applied(self) -> None:
        code, output, calls = self.grant(found="validatingadmissionpolicy/x\n")
        self.assertNotEqual(0, code, output)
        self.assertEqual(["job_pod_policy.yaml"], self.applied(calls), output)
        self.assertIn("or its binding is not in the cluster", output)


STOP_TASK = "Run the group command in a temporary container of the code location service"
CONNECTION_TASK = "Create what the raw connection lacks in Airbyte, and stop with no write when an object that is there differs"
CONNECTION_FAILED = rf"TASK \[[^\]]*{re.escape(CONNECTION_TASK)}\][^\n]*\n(\[ERROR\]|fatal)"


def aistor_started(work: Path, variables: dict[str, object]) -> dict[str, object]:
    """The host after an AIStor step that started AIStor: its state file, the pod guard's saved bridge record and the names of the lake that the role's
    destination check reads, so the connection work goes on through the role's own render to the connection module."""
    state, guard = work / "aistor_state" / "state", work / "pod_guard" / "bridge"
    for file, text in (
        (state, "started\n"),
        (guard, f"{variables['airbyte_bridge_address']} 5432 {variables['airbyte_aistor_port']} {variables['airbyte_publisher_proxy_port']}\n"),
    ):
        file.parent.mkdir(exist_ok=True)
        file.write_text(text)
    return {
        "compose_stack_aistor_container_state_file": str(state),
        "pod_guard_directory": str(guard.parent),
        "aistor_bucket": variables["airbyte_landing_bucket"],
        "compose_stack_aistor_airbyte_prefix": "landing",
    }


class GroupStopStepTest(StandIn):
    """The connection tasks' last step, the stop of Airbyte's ingestion group, with the stand-in ``docker`` of ``tests/slow/test_airbyte_group_command.py``.
    The stop's own cases are there too."""

    def setUp(self) -> None:
        super().setUp()
        self.docker = DockerStandIn(self.work)
        self.docker.behave(line=STOPPED_LINE)

    def connection(self, **chosen: object) -> tuple[int, str]:
        """The role's connection tasks with a connection module that cannot reach an Airbyte, so the connection work fails."""
        (self.work / "secrets").mkdir(exist_ok=True)
        variables: dict[str, object] = connection_values(self.work) | dict(CONNECTION_VARIABLES) | self.docker.variables()
        variables |= {
            "airbyte_secrets_directory": str(self.work / "secrets"),
            "airbyte_directory": str(self.work / "airbyte"),
            "airbyte_owner": getpass.getuser(),
            "airbyte_group": grp.getgrgid(os.getgid()).gr_name,
            "airbyte_connection_deadline_seconds": 3,
            "airbyte_connection_run_seconds": 5,
            "airbyte_job_pods_seconds": 8,
        } | chosen
        variables |= aistor_started(self.work, variables)
        return self.play([{"ansible.builtin.include_role": {"name": str(staged_ansible() / "roles" / "airbyte"), "tasks_from": "connection.yml"}}], **variables)

    def position(self, output: str, task: str) -> int:
        found = re.search(rf"TASK \[[^\]]*{re.escape(task)}\]", output)
        return found.start() if found else -1

    def test_when_the_connection_work_fails_the_job_pod_that_ends_after_it_is_deleted_and_then_the_group_is_stopped_and_the_step_still_fails(self) -> None:
        """A new source's discovery starts a job pod: here it still runs when the connection work fails, and ends two listings later."""
        self.api.put("source-discover-7", "Running")
        self.api.ends_after_listings["source-discover-7"] = 2
        code, output = self.connection(airbyte_job_pods_seconds=40)
        self.assertNotEqual(0, code, output)
        self.assertRegex(output, CONNECTION_FAILED)
        self.assertEqual(({}, ["source-discover-7"]), (self.api.phases(), [name for name, _ in self.api.deletions]), output)
        self.assertEqual(1, len(self.docker.runs()), output)
        deletion = self.position(output, "Wait for Airbyte's job pods to end and delete them")
        self.assertTrue(0 <= deletion < self.position(output, STOP_TASK), output)

    def test_when_the_job_pod_deletion_fails_the_group_is_stopped_all_the_same_and_the_step_fails(self) -> None:
        self.api.put("source-discover-7", "Running")
        code, output = self.connection()
        self.assertNotEqual(0, code, output)
        self.assertIn("exit status 5", output)
        self.assertEqual(1, len(self.docker.runs()), output)

    def test_a_stop_that_fails_after_a_failed_connection_step_fails_with_both_messages_and_no_text_of_a_stream(self) -> None:
        self.docker.behave(status=1)
        code, output = self.connection()
        self.assertNotEqual(0, code, output)
        self.assertRegex(output, CONNECTION_FAILED)
        self.assertIn("ingestion group could not be stopped", output)
        self.assertNotIn(MARKER, output)
        self.assertNotIn(STREAM_MARKER, output)


class AccessCheckTest(StandIn):
    def test_the_deploys_access_check_passes_against_the_rendered_role(self) -> None:
        document: Any = load_yaml((TASKS / "group_access.yml").read_text())
        check = next(task for task in document[0]["block"] if task.get("name") == "Check what the account may do and may not do")
        code, output = self.play([check], airbyte_group_account=ACCOUNT)
        self.assertEqual(0, code, output)


if __name__ == "__main__":
    unittest.main()
