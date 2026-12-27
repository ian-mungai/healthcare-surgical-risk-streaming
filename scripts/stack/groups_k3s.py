"""Scale Airbyte's workloads in k3s for a service group, through the Kubernetes API with a narrow service account.

The Docker socket does not reach k3s, so the group commands call the API on the host with the token of one service account. That account may read the
deployments, stateful sets and pods of Airbyte's namespace, change the scale of the first two and delete single pods, and nothing else
(``ansible/roles/airbyte/templates/group_access.yaml.j2`` holds the role and a fast test holds the role to that list). The token is read from a file for each
call, sent only in the authorization header and never written to a message. A message names the workload or pod and a status, phase or ready count, never the
text of an answer.

Airbyte 2.5.0's workload launcher writes its storage key pair and its database password into the specs of its job pods as plain environment values, so a stop
of the launcher is followed by the deletion of the job pods that ended (owner, Nov 26 2026: "A"; a running job pod holds the values while it runs). Airbyte's
own pod sweeper runs only while the launcher runs. The deploy and the ingestion host runner delete the same pods as root on the host, with
``ansible/roles/airbyte/files/delete_ended_job_pods.py``. Every pod that the launcher starts for a job carries the label ``airbyte=job-pod``
(airbyte-platform at d5a0048, ``airbyte-workload-launcher``: ``PodLabeler.getSharedLabels`` adds it for each launch of ``KubePodClient``, and the sweeper's
``KubernetesClientWrapper.listJobPods`` selects it); no other pod of the chart carries it. A role cannot be held to a label or a phase, so this module holds
its deletions to both: each one is conditional on the UID and the resource version of the object that was listed as an ended job pod, so the API deletes that
version of that object only and answers a conflict for a replacement of the same name or an object that changed since. The condition binds the deletions that
this code sends. For every other deletion that the account's token sends, the role allows any single pod of the namespace, and the admission policy that the
Airbyte role applies (``tasks/job_pod_policy.yml``) refuses each one but an ended job pod's.

``SCALED`` lists the limits-file entries that are Deployments or StatefulSets of the chart and the kind of each. ``ONE_OFF`` lists the entries that are jobs
and pods that Airbyte starts for itself (the bootloader, the bucket hook, the admin tools and the pods of a sync). A fast test holds the two lists to the
k3s entries of the limits file. An object is named by the release and the entry without its ``airbyte_`` prefix, with dashes.

This module holds the one reader of the API's replies for the whole project: ``bound_object``, ``bound_status``, ``bound_not_found``, ``bound_deletion``
and ``list_problem`` bind a reply to the request (``Asked``: its kind, exact API version, namespace and name) and to the transport status, and ``end_state``
is the one rule of a stopped group. The group commands, the run
registry's cleaner (``tests/fast/run_registry.py``) and the host runner (``tests/e2e/stack_groups.py``) read through them, and the Dagster image carries this
file (``orchestration/Dockerfile``).
"""

from __future__ import annotations

import contextlib
import http.client
import json
import queue
import re
import socket
import ssl
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, NamedTuple, Protocol
from urllib.parse import urlencode, urlsplit

from scripts.exact_framing import WholeResponse, whole_reply
from scripts.ingestion.closed import reject_repeats
from scripts.ingestion.notice import Refusal
from scripts.stack.group_errors import FixedGroupError, GroupError, StartRefused

SCALED = {
    "airbyte_server": "deployments",
    "airbyte_worker": "deployments",
    "airbyte_workload_launcher": "deployments",
    "airbyte_workload_api_server": "deployments",
    "airbyte_cron": "deployments",
    "airbyte_manifest_server": "deployments",
    "airbyte_temporal": "deployments",
    "airbyte_minio": "statefulsets",
}
ONE_OFF = frozenset(
    {
        "airbyte_bootloader",
        "airbyte_temporal_admin",
        "airbyte_minio_create_bucket",
        "airbyte_job_connector",
        "airbyte_job_check",
        "airbyte_job_discover",
        "airbyte_job_replication",
        "airbyte_job_sidecar",
    }
)
LAUNCHER = "airbyte_workload_launcher"
JOB_POD_LABEL = ("airbyte", "job-pod")
JOB_POD_SELECTOR = "=".join(JOB_POD_LABEL)
# The phases of a pod that ended. ``kubectl get pods`` shows a succeeded pod as Completed.
FINISHED_PHASES = ("Succeeded", "Failed")
NAMESPACE_VARIABLE = "STACK_K3S_NAMESPACE"
RELEASE_VARIABLE = "STACK_K3S_RELEASE"
API_VARIABLE = "STACK_K3S_API"
ACCESS_FILE_VARIABLE = "STACK_K3S_TOKEN_FILE"
CA_FILE_VARIABLE = "STACK_K3S_CA_FILE"
DEFAULT_API = "https://k3s_api:6443"
DEFAULT_TOKEN_FILE = Path("/run/secrets/k3s_token")
DEFAULT_CA_FILE = Path("/run/secrets/k3s_ca")
TLS_NAME = "kubernetes"
NAME = re.compile(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?")
POD_NAME = re.compile(r"[a-z0-9]([-a-z0-9.]*[a-z0-9])?")
# The form of a bearer token (RFC 6750, b64token), as bytes so that no decoding step can fail with the file's content. A service account token is a JSON Web
# Token, which fits. A control character such as a line break makes the HTTP library's header error carry the token's text.
TOKEN_FORM = re.compile(rb"[A-Za-z0-9\-._~+/]+=*")
# The fields that the header of a whole list has: its version, always, and the self link that older servers write. A first page also has a ``continue`` and a
# ``remainingItemCount`` and a shard a ``shardInfo``, which the API leaves out of a whole list.
LIST_HEADER_FIELDS = frozenset({"resourceVersion", "selfLink"})
API_ADDRESS = re.compile(r"https://[A-Za-z0-9._-]+(:[0-9]{1,5})?")
REQUEST_SECONDS = 30
POLL_SECONDS = 3
# Every phase that the pinned API gives a pod. A pod of the group ends only in Succeeded or Failed; any other phase, or one of no known kind, is live.
KNOWN_PHASES = ("Pending", "Running", "Succeeded", "Failed", "Unknown")
# The counters of a controller's status by its kind, and those that the pinned API (Kubernetes 1.37, apps/v1 types.go) always writes, with no omitempty tag.
STATUS_COUNTS = {
    "Deployment": ("replicas", "readyReplicas", "availableReplicas", "updatedReplicas", "unavailableReplicas", "terminatingReplicas"),
    "StatefulSet": ("replicas", "readyReplicas", "availableReplicas", "updatedReplicas", "currentReplicas"),
}
REQUIRED_STATUS = {"Deployment": (), "StatefulSet": ("replicas", "availableReplicas")}
KIND_OF_SCALED = {"deployments": "Deployment", "statefulsets": "StatefulSet"}
APPS = "/apis/apps/v1/namespaces"
# The API group and version of each answer that this module reads: the workloads, their scale, and the pods of the core group (whose name is empty).
APPS_VERSION, SCALE_VERSION, CORE_VERSION = "apps/v1", "autoscaling/v1", "v1"
# The reason that the API's Status gives each failure code that this module reads. A Status of a code that is not here binds nothing.
REASONS = {403: "Forbidden", 404: "NotFound", 409: "Conflict"}
DELETED_STATUSES = (200, 202)
Clock = Callable[[], float]
Sleep = Callable[[float], None]


# The start of a refusal that was made before any workload was scaled (``StartRefused``, which the command ends with its own exit status for), and the one
# fixed line of each such refusal. A line holds no namespace, no workload name and no replica count: a caller that takes it needs no value.
START_UNREAD = "the start was refused and nothing was scaled: the workloads of the group were not all read whole and the same twice"
START_SCALES_DOWN = "the start was refused and nothing was scaled: a workload of the group wants more than one replica, which a start would scale down"
START_LIVE = "the start was refused and nothing was scaled: a workload of the group already wants or shows a replica, which a runner's start never takes over"
# The answers of the API to a scale that say that it did not change the workload: the request was refused (a status of 4xx). Any other answer, or none, leaves
# it open that the scale landed.
REFUSED_STATUSES = range(400, 500)


class Transport(Protocol):
    def request(self, method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]: ...


class Observed(NamedTuple):
    """One whole read of a workload's controller: its replica counts (``replica_counts``) and the resource version of the object that showed them, which is
    the condition of every scale that the read allows (None when the object names no version, which allows no scale)."""

    counts: tuple[int, int, int]
    version: str | None


class JobPod(NamedTuple):
    """An ended job pod as it was listed. Its UID and resource version are the condition of its deletion."""

    name: str
    phase: str
    uid: str
    resource_version: str


@dataclass(frozen=True)
class KubernetesConfig:
    api: str
    namespace: str
    release: str
    token_file: Path
    ca_file: Path


def object_name(release: str, entry: str) -> str:
    """The name of the chart's object for a limits-file entry."""
    return f"{release}-{entry.removeprefix('airbyte_').replace('_', '-')}"


def pod_selector(release: str, entry: str) -> dict[str, str]:
    """The labels by which the chart's Deployment or StatefulSet of a scaled workload selects its pods, which the pods keep when it is gone. Chart 2.5.0 names
    a Deployment's pods by its component and the object store's StatefulSet's by its object name (``templates/_helpers.tpl``: ``airbyte.selectorLabels`` and
    ``airbyte.minioSelectorLabels``)."""
    name = object_name(release, entry) if SCALED[entry] == "statefulsets" else entry.removeprefix("airbyte_").replace("_", "-")
    return {"app.kubernetes.io/name": name, "app.kubernetes.io/instance": release}


def replica_counts(item: Any, kind: str) -> tuple[int, int, int] | None:
    """The replicas of a controller of ``kind`` (``Deployment`` or ``StatefulSet``): those that it wants (``spec.replicas``), those that are ready and the most
    that its status shows of any counter of its kind, or None when the object has no whole number of wanted replicas, no status object, a counter that the
    API always writes left out (``REQUIRED_STATUS``), a replica counter of another kind or a count that is not a whole number of at least 0. A counter that
    the API leaves out, in a status object that is there, is 0. The runner's read of the workloads uses this same check."""
    spec = item.get("spec") if isinstance(item, dict) else None
    status = item.get("status") if isinstance(item, dict) else None
    wanted = spec.get("replicas") if isinstance(spec, dict) else None
    if not isinstance(status, dict) or type(wanted) is not int or wanted < 0:
        return None
    known = STATUS_COUNTS[kind]
    if any(field.lower().endswith("replicas") and field not in known for field in status) or any(field not in status for field in REQUIRED_STATUS[kind]):
        return None
    shown = [status.get(field, 0) for field in known]
    if any(type(count) is not int or count < 0 for count in shown):
        return None
    return wanted, status.get("readyReplicas", 0), max(shown)


class Asked(NamedTuple):
    """One request to the API, as the one shared reader binds its reply to it: the kind and the exact API version (group/version) of the object that it reads,
    writes or lists, the collection that a NotFound Status of it names (``deployments`` and the like), and its namespace and name where it names them. A list
    request that names a name asks for that object by a field selector."""

    kind: str
    api_version: str
    resource: str
    namespace: str | None = None
    name: str | None = None

    @property
    def group(self) -> str:
        """The API group, empty for the core group, as a NotFound Status names it."""
        return self.api_version.rpartition("/")[0]


def bound_object(answer: Any, asked: Asked) -> bool:
    """Whether ``answer``, the object of a read, a write or a creation, is the object that ``asked`` names: its kind and exact API version, and the namespace
    (empty for an object of no namespace) and the name where ``asked`` names them."""
    metadata = answer.get("metadata") if isinstance(answer, dict) else None
    return (
        isinstance(answer, dict)
        and (answer.get("kind"), answer.get("apiVersion")) == (asked.kind, asked.api_version)
        and isinstance(metadata, dict)
        and (asked.namespace is None or metadata.get("namespace", "") == asked.namespace)
        and (asked.name is None or metadata.get("name") == asked.name)
    )


def bound_status(status: int, answer: Any, asked: Asked, uid: str | None = None) -> bool:
    """Whether ``answer`` is the API's own Status about the request ``asked`` that agrees with itself and with ``status``, the transport's status: a Status
    of API version v1 whose code is ``status``, whose outcome is Success for a code of 2xx with no reason and Failure for a code of ``REASONS`` with the reason
    of that code, and whose details name the collection, the API group and the name that ``asked`` names (no name for a request of a collection) and, with
    ``uid``, that UID. Any disagreement makes the reply unreadable."""
    details = answer.get("details") if isinstance(answer, dict) else None
    if not isinstance(answer, dict) or not isinstance(details, dict) or type(answer.get("code")) is not int or answer["code"] != status:
        return False
    outcome = ("Success", "") if 200 <= status < 300 else ("Failure", REASONS.get(status))
    named = (details.get("kind"), details.get("group", ""), details.get("name") or None)
    return (
        None not in outcome
        and (answer.get("kind"), answer.get("apiVersion"), answer.get("status"), answer.get("reason", "")) == ("Status", CORE_VERSION, *outcome)
        and named == (asked.resource, asked.group, asked.name)
        and (uid is None or details.get("uid") == uid)
    )


def bound_not_found(status: int, answer: Any, asked: Asked) -> bool:
    """Whether the reply of ``status`` and ``answer`` is the API's own answer that the object of ``asked`` does not exist: a 404 whose Status agrees with it
    and names the collection, the API group and the name that were asked for (``bound_status``). Any other answer of a 404 says nothing of the object."""
    return status == 404 and bound_status(status, answer, asked)


def bound_deletion(status: int | None, answer: Any, asked: Asked, uid: str) -> bool:
    """Whether the reply of a deletion is the deletion of the object that ``asked`` names and that has the UID ``uid``: a ``DELETED_STATUSES`` reply whose
    body is that object (``bound_object``) of that UID, or the API's Status of success about it (``bound_status``) that names that UID. ``status`` None is a
    client that gives no transport status but exits 0 only for a success (``kubectl``), whose Status may then carry any code of ``DELETED_STATUSES``. An
    acknowledgement of anything else is no deletion of the object, whatever a later read shows."""
    if status is not None and status not in DELETED_STATUSES:
        return False
    if bound_object(answer, asked):
        return bool(answer["metadata"].get("uid") == uid)
    return any(bound_status(code, answer, asked, uid) for code in ((status,) if status is not None else DELETED_STATUSES))


def list_problem(answer: Any, asked: Asked, selector: Mapping[str, str] | None = None) -> str | None:
    """Why ``answer`` is not the whole list that ``asked`` asked for, or None when it is: ``malformed`` for an answer that is no object, whose ``items`` is
    missing or no list or that holds a row without metadata and a name or with a field that is read of another type (``row_typed``: a namespace, a UID and
    a resource version that are text, and labels that map text to text); ``not the whole list`` for a list of another kind or API version, a header that is
    not an object of the fields of a whole list (``LIST_HEADER_FIELDS``: a version that is a text that is not empty, and no field of a first page or a shard),
    a row that names another kind or API version, a row of another namespace than the one asked for, or one name or one UID twice; and ``not of the requested
    selector`` for a row without each label of ``selector`` with its value or, when ``asked`` names a name, a row of another name. Nothing is inferred from a
    clean first page. Every reader of the API in the project uses this one check."""
    items = answer.get("items") if isinstance(answer, dict) else None
    if not isinstance(items, list):
        return "malformed"
    found = [item.get("metadata") if isinstance(item, dict) else None for item in items]
    rows: list[dict[str, Any]] = [row for row in found if isinstance(row, dict) and row_typed(row)]
    if len(rows) != len(items):
        return "malformed"
    header = answer.get("metadata")
    if (answer.get("kind"), answer.get("apiVersion")) != (f"{asked.kind}List", asked.api_version) or not isinstance(header, dict):
        return "not the whole list"
    version, link = header.get("resourceVersion"), header.get("selfLink", "")
    if not set(header) <= LIST_HEADER_FIELDS or not isinstance(version, str) or not version or not isinstance(link, str):
        return "not the whole list"
    if any(item.get(field, wanted) != wanted for item in items for field, wanted in (("kind", asked.kind), ("apiVersion", asked.api_version))):
        return "not the whole list"
    if asked.namespace is not None and any(row.get("namespace") != asked.namespace for row in rows):
        return "not the whole list"
    names = [(row.get("namespace", ""), row["name"]) for row in rows]
    uids = [row["uid"] for row in rows if "uid" in row]
    if len(names) != len(set(names)) or len(uids) != len(set(uids)):
        return "not the whole list"
    labels = [row.get("labels", {}) for row in rows]
    if selector and not all(isinstance(found, dict) and all(found.get(key) == value for key, value in selector.items()) for found in labels):
        return "not of the requested selector"
    if asked.name is not None and any(row["name"] != asked.name for row in rows):
        return "not of the requested selector"
    return None


def row_typed(metadata: Mapping[str, Any]) -> bool:
    """Whether the metadata of a listed row has each field that a reader reads in its type: a name that is text, a namespace, a UID and a resource version
    that are text where they are given, and labels that map text to text."""
    labels = metadata.get("labels", {})
    return (
        isinstance(metadata.get("name"), str)
        and all(isinstance(metadata.get(field, ""), str) for field in ("namespace", "uid", "resourceVersion"))
        and isinstance(labels, dict)
        and all(isinstance(key, str) and isinstance(value, str) for key, value in labels.items())
    )


def listed_items(answer: Any, what: str, asked: Asked, selector: Mapping[str, str] | None = None) -> list[Any]:
    """The items of ``answer``, the whole list that ``asked`` asked for (``list_problem``), or an error that says why it is not."""
    problem = list_problem(answer, asked, selector)
    if problem is not None:
        raise GroupError(f"{what}: the answer is {problem}").coded(Refusal.K3S_REPLY_REFUSED)
    items: list[Any] = answer["items"]
    return items


def selector_text(selector: Mapping[str, str]) -> str:
    return ",".join(f"{key}={value}" for key, value in selector.items())


def pods_left(release: str, entries: Sequence[str], pods: Sequence[Any], *, syncs: bool) -> list[str]:
    """The pods of ``pods`` that keep a stop of ``entries`` from holding, as ``name (phase)``: each pod of a selected workload, whatever its phase, and with
    ``syncs`` each pod of a sync that has not ended. Membership goes by labels alone, never by a name: a pod is a workload's when it carries the labels of its
    selector, whether its Deployment or StatefulSet still exists, and a pod of a sync is one with the job label (``JOB_POD_LABEL``). A pod that is one of
    them and has no phase is an error, as is any pod whose phase is given and is no text: a listing counts only when every field is of its type."""
    selectors = [pod_selector(release, entry).items() for entry in entries]
    job_label = dict([JOB_POD_LABEL]).items()
    found: dict[str, str] = {}
    try:
        for item in pods:
            name, phase = item["metadata"]["name"], item.get("status", {}).get("phase")
            labels = item["metadata"].get("labels", {}).items()
            selected = any(selector <= labels for selector in selectors)
            sync = syncs and job_label <= labels
            if (phase is not None or selected or sync) and (not isinstance(phase, str) or not phase):
                raise FixedGroupError("listing the pods: the answer is malformed")
            if selected or (sync and phase not in FINISHED_PHASES):
                found[name] = f"{name} ({phase if phase in KNOWN_PHASES else 'a phase of no known kind'})"
    except KeyError, TypeError, AttributeError:
        raise FixedGroupError("listing the pods: the answer is malformed") from None
    return [found[name] for name in sorted(found)]


def end_state(release: str, entries: Sequence[str], controllers: Mapping[str, tuple[int, int, int] | None], pods: Sequence[Any], *, syncs: bool) -> list[str]:
    """What keeps a stop of ``entries`` from holding, by the one rule of the group commands, the host runner and the README: each controller of
    ``controllers`` (every one that the read returned, by its name) that wants a replica, has one ready or shows one in its status (None is a controller that
    the API's NotFound shows gone), and every pod of ``pods_left``. An empty list is a stopped group."""
    left = [
        f"{name}: wants {state[0]}, ready {state[1]}, replicas in its status {state[2]}"
        for name, state in sorted(controllers.items())
        if state is not None and any(state)
    ]
    return left + pods_left(release, entries, pods, syncs=syncs)


def version_of(answer: Mapping[str, Any]) -> str | None:
    """The resource version in the metadata of an object that was read or written, or None when it names no version that is text and not empty."""
    metadata = answer.get("metadata")
    version = metadata.get("resourceVersion") if isinstance(metadata, dict) else None
    return version if isinstance(version, str) and version else None


def scale_replicas(answer: Mapping[str, Any]) -> int | None:
    """The replicas that a Scale answer asks for, or None when it shows no whole number. The API leaves a zero out of the specification of a Scale, so a
    specification that is there and names no replicas is a zero; one that is missing says nothing."""
    spec = answer.get("spec")
    replicas = spec.get("replicas", 0) if isinstance(spec, dict) else None
    return replicas if type(replicas) is int else None


def scale_shown(answer: Mapping[str, Any]) -> int | None:
    """The replicas that the status of a Scale answer shows, which are those of the controller when the scale came, or None when it shows no whole number."""
    status = answer.get("status")
    shown = status.get("replicas") if isinstance(status, dict) else None
    return shown if type(shown) is int and shown >= 0 else None


def exchange(connection: PinnedConnection, method: str, path: str, payload: str | None, headers: Mapping[str, str], limit: float) -> tuple[int, bytes]:
    """One request and its whole reply within ``limit`` seconds, from the name lookup to the last byte. The connection's own steps (lookup, connect and TLS
    handshake) get only the time left. A socket's timeout bounds one wait only, so a reply that comes in pieces could take any time: at the limit a timer shuts
    the socket, which ends a pending send or read, and whatever came by then is refused with ``TimeoutError``. The connection is made first, so no request is
    sent once the limit has passed."""
    started = time.monotonic()
    connection.ends = started + limit
    expired = threading.Event()
    # Kept once the connect is made: with ``Connection: close`` the library drops its reference before the body is read, and the timer has to reach it.
    kept: list[Any] = [None]

    def shut() -> None:
        expired.set()
        with contextlib.suppress(OSError, AttributeError):
            (kept[0] or connection.sock).shutdown(socket.SHUT_RDWR)

    def late() -> bool:
        return expired.is_set() or time.monotonic() - started >= limit

    connection.response_class = WholeResponse.within(limit)
    timer = threading.Timer(limit, shut)
    timer.daemon = True
    timer.start()
    try:
        connection.connect()
        kept[0] = connection.sock
        if late():
            raise TimeoutError
        connection.request(method, path, payload, dict(headers))
        with connection.getresponse() as response:
            status, raw = whole_reply(response)
    except OSError, http.client.HTTPException:
        if late():
            raise TimeoutError from None
        raise
    finally:
        timer.cancel()
    # A reply that ends with the close of the connection reads as complete when the timer shut the socket, so the time is judged after the read as well.
    if late():
        raise TimeoutError
    return status, raw


def config_from_environment(environment: Mapping[str, str]) -> KubernetesConfig | None:
    """The configuration from the environment, or None when no namespace is named, which means the k3s workloads are not managed here."""
    namespace = environment.get(NAMESPACE_VARIABLE)
    if not namespace:
        return None
    release = environment.get(RELEASE_VARIABLE, "airbyte")
    api = environment.get(API_VARIABLE, DEFAULT_API)
    for key, value, pattern in ((NAMESPACE_VARIABLE, namespace, NAME), (RELEASE_VARIABLE, release, NAME), (API_VARIABLE, api, API_ADDRESS)):
        if not pattern.fullmatch(value):
            raise FixedGroupError(f"{key} is not valid: a name of lower case letters, digits and dashes, or an https address")
    access_file = Path(environment.get(ACCESS_FILE_VARIABLE, str(DEFAULT_TOKEN_FILE)))
    return KubernetesConfig(api, namespace, release, access_file, Path(environment.get(CA_FILE_VARIABLE, str(DEFAULT_CA_FILE))))


def look_up(host: str, port: int, seconds: float) -> list[Any]:
    """The addresses of ``host``, waited for at most ``seconds``. A name lookup cannot be interrupted, so it runs on a thread of its own: a lookup that has not
    answered in time ends the wait with ``TimeoutError``, and its late answer is dropped."""
    answered: queue.Queue[list[Any] | OSError] = queue.Queue(maxsize=1)

    def ask() -> None:
        try:
            answered.put(socket.getaddrinfo(host, port, type=socket.SOCK_STREAM))
        except OSError as error:
            answered.put(error)

    threading.Thread(target=ask, daemon=True).start()
    try:
        found = answered.get(timeout=seconds)
    except queue.Empty:
        raise TimeoutError from None
    if isinstance(found, OSError):
        raise found
    return found


class PinnedConnection(http.client.HTTPSConnection):
    """An HTTPS connection to an address that checks the server's certificate against a fixed name, as ``--tls-server-name`` does. Its name lookup, each connect
    and the TLS handshake get only the time left until ``ends``, a time of ``time.monotonic`` (``timeout`` from the start of the connect when none is set), so
    all of them together end there."""

    def __init__(self, host: str, port: int, *, context: ssl.SSLContext, tls_name: str, timeout: float) -> None:
        super().__init__(host, port, timeout=timeout)
        self.pinned_context = context
        self.tls_name = tls_name
        self.limit = timeout
        self.ends: float | None = None

    def remaining(self) -> float:
        left = (self.ends or 0) - time.monotonic()
        if left <= 0:
            raise TimeoutError
        return left

    def connect(self) -> None:
        if self.ends is None:
            self.ends = time.monotonic() + self.limit
        failure: OSError = OSError("the name has no address")
        for family, kind, protocol, _, address in look_up(self.host, self.port, self.remaining()):
            raw = socket.socket(family, kind, protocol)
            try:
                raw.settimeout(self.remaining())
                raw.connect(address)
                # The handshake takes the socket's timeout as the limit of all of its reads and writes together.
                raw.settimeout(self.remaining())
                self.sock = self.pinned_context.wrap_socket(raw, server_hostname=self.tls_name)
                return
            except OSError as error:
                raw.close()
                failure = error
        raise failure


class HttpsTransport:
    """The Kubernetes API over HTTPS, trusting the cluster's own certificate authority and sending the service account's token."""

    def __init__(self, config: KubernetesConfig) -> None:
        self.config = config

    def authorization(self) -> str:
        try:
            token = self.config.token_file.read_bytes().strip()
        except OSError as error:
            raise GroupError(f"cannot read the token file {self.config.token_file.name}: {type(error).__name__}").coded(Refusal.K3S_ACCESS_FILE) from error
        if not token:
            raise GroupError(f"the token file {self.config.token_file.name} is empty").coded(Refusal.K3S_ACCESS_FILE)
        if TOKEN_FORM.fullmatch(token) is None:
            raise GroupError(f"the token file {self.config.token_file.name} does not hold a valid token").coded(Refusal.K3S_ACCESS_FILE)
        return f"Bearer {token.decode('ascii')}"

    def context(self) -> ssl.SSLContext:
        try:
            return ssl.create_default_context(cafile=str(self.config.ca_file))
        except (OSError, ssl.SSLError) as error:
            raise GroupError(f"cannot read the certificate authority file {self.config.ca_file.name}: {type(error).__name__}").coded(
                Refusal.K3S_ACCESS_FILE
            ) from error

    def request(self, method: str, path: str, body: Mapping[str, Any] | None = None, *, timeout: float | None = None) -> tuple[int, Any]:
        """One request, which takes at most ``REQUEST_SECONDS``, or ``timeout`` when that is less, from this call to the last byte of the reply: the reading
        of the token and of the certificates counts too, and no request is sent once that time has passed."""
        ends = time.monotonic() + (REQUEST_SECONDS if timeout is None else min(timeout, REQUEST_SECONDS))
        address = urlsplit(self.config.api)
        headers = {"Authorization": self.authorization(), "Accept": "application/json"}
        payload = None
        if body is not None:
            payload = json.dumps(body)
            headers["Content-Type"] = "application/merge-patch+json" if method == "PATCH" else "application/json"
        context = self.context()
        limit = ends - time.monotonic()
        if limit <= 0:
            raise FixedGroupError("the Kubernetes API did not answer: TimeoutError")
        connection = PinnedConnection(address.hostname or "", address.port or 443, context=context, tls_name=TLS_NAME, timeout=limit)
        try:
            status, raw = exchange(connection, method, path, payload, headers, limit)
        except (OSError, ssl.SSLError, http.client.HTTPException) as error:
            raise GroupError(f"the Kubernetes API did not answer: {type(error).__name__}").coded(Refusal.K3S_NO_ANSWER) from error
        finally:
            connection.close()
        # A reply that is not JSON, or that names a field twice, is no body: the last of two fields would silently replace the first.
        try:
            return status, json.loads(raw, object_pairs_hook=reject_repeats)
        except ValueError:
            return status, None


class KubernetesControl:
    """The scale of a group's workloads in one namespace: ``running``, ``start`` and ``stop`` for the entries of the limits file."""

    def __init__(self, config: KubernetesConfig, transport: Transport, *, clock: Clock = time.monotonic, sleep: Sleep = time.sleep) -> None:
        self.config = config
        self.transport = transport
        self.clock = clock
        self.sleep = sleep

    def object_path(self, entry: str, suffix: str = "") -> str:
        return f"{APPS}/{self.config.namespace}/{SCALED[entry]}/{object_name(self.config.release, entry)}{suffix}"

    def scaled(self, workloads: Sequence[str]) -> list[str]:
        return [entry for entry in workloads if entry in SCALED]

    def asked(self, entry: str) -> Asked:
        """The read of a workload's controller."""
        kind = KIND_OF_SCALED[SCALED[entry]]
        return Asked(kind, APPS_VERSION, SCALED[entry], self.config.namespace, object_name(self.config.release, entry))

    def pods_asked(self) -> Asked:
        return Asked("Pod", CORE_VERSION, "pods", self.config.namespace)

    def view(self, entry: str, remaining: Callable[[], float] | None = None) -> Observed | None:
        """The counts of a workload's controller with the resource version of the object that showed them, or None when the API's NotFound Status names the
        object (``bound_not_found``). A reply that is not the object of that kind, API version, namespace and name, a 404 of any other form and a status that
        fails ``replica_counts`` are errors. ``remaining`` gives the time that is left just before the request is sent."""
        asked = self.asked(entry)
        status, answer = self.transport.request("GET", self.object_path(entry), timeout=None if remaining is None else remaining())
        if bound_not_found(status, answer, asked):
            return None
        if status != 200:
            raise GroupError(f"{asked.name}: HTTP {status}").coded(Refusal.K3S_REPLY_REFUSED)
        if not bound_object(answer, asked):
            raise GroupError(f"{asked.name}: the answer is not of the requested object").coded(Refusal.K3S_REPLY_REFUSED)
        counts = replica_counts(answer, asked.kind)
        if counts is None:
            raise GroupError(f"{asked.name}: the answer is malformed").coded(Refusal.K3S_REPLY_REFUSED)
        return Observed(counts, version_of(answer))

    def state(self, entry: str, remaining: Callable[[], float] | None = None) -> tuple[int, int, int] | None:
        """The desired and the ready replicas of a workload and the most that its controller's status shows of any counter, in that order, or None when the
        API's NotFound Status names the object (``view`` has the errors)."""
        seen = self.view(entry, remaining)
        return None if seen is None else seen.counts

    def running(self, workloads: Sequence[str]) -> frozenset[str]:
        """The workloads with a ready replica. A replica that only terminates makes no workload a running one, so a run does not take it as one that ran
        before it; the stop still waits until no replica terminates."""
        found = {entry: self.state(entry) for entry in self.scaled(workloads)}
        return frozenset(entry for entry, state in found.items() if state is not None and state[1] > 0)

    def wanted(self, workloads: Sequence[str]) -> frozenset[str]:
        """The workloads that want a replica, ready or not."""
        found = {entry: self.state(entry) for entry in self.scaled(workloads)}
        return frozenset(entry for entry, state in found.items() if state is not None and state[0] > 0)

    def observe(self, workloads: Sequence[str]) -> tuple[frozenset[str], frozenset[str]]:
        """The workloads that want or show a replica, and those whose state this read could not confirm: a read that fails, and the API's NotFound (which can be
        a stale reply of a workload that is there), confirm nothing, so the workload is in neither the first set nor a claim that it is stopped."""
        live: set[str] = set()
        unconfirmed: set[str] = set()
        for entry in self.scaled(workloads):
            try:
                state = self.state(entry)
            except GroupError:
                state = None
            if state is None:
                unconfirmed.add(entry)
            elif any(state):
                live.add(entry)
        return frozenset(live), frozenset(unconfirmed)

    def scale(
        self,
        entries: Sequence[str],
        replicas: int,
        remaining: Callable[[], float] | None = None,
        sent: list[str] | None = None,
        answered: dict[str, int | None] | None = None,
        *,
        versions: Mapping[str, str],
        conflicts: list[str] | None = None,
        failed: list[str] | None = None,
        written: list[str] | None = None,
    ) -> list[str]:
        """Set the scale of each workload and return the entries that exist. Every scale is a conditional write: its body names the resource version in
        ``versions`` (that of the read that allowed the scale), so the API refuses it with a 409 Conflict when the workload is not at that version any more, as
        it is after another client changed it or when the read was a stale one. A scale is set only by an answer that is the Scale of that workload with the
        replicas asked for, and a workload does not exist only by the API's NotFound Status that names it. A failure for one workload does not stop the others,
        and is raised at the end. ``sent``, when given, holds each entry whose scale went out and that the API did not show unchanged: it is filled as the
        scales go, so a request that raises (a cut reply) leaves its entry in it, as one that may have landed. A scale is shown unchanged only by the API's own
        Status of a refusal (a 4xx of ``REASONS`` with its reason, but for the 409 of a stale write) that names that workload (``bound_status``): a refusal that
        names another workload, or no Status at all, says nothing of this one, and the 409 stays in ``sent`` because a workload that changed since the read is
        not known to be what the read showed. ``answered``, when given, holds for each entry whose answer was the Scale of the replicas asked for, written by
        this request (its version is another than the one sent), the replicas that its status showed when the scale came (None when it shows no whole number
        or when the answer is of the version that was sent, which no write of this request made). With ``conflicts``, a 409 that names the workload is no
        failure: the entry is added to it, for a caller that reads the workload again and scales it on the version that it then shows. With ``failed``, each
        entry whose scale did not succeed (an error, a refusal, a request that raised) is added to it, whatever a later read shows. With ``written``, each
        entry whose answer was the Scale of the replicas asked for, with a resource version other than the one sent, is added to it: the one answer that shows
        that this request changed the workload."""
        existing: list[str] = []
        errors: list[str] = []
        for entry in entries:
            asked = self.asked(entry)
            limit = None if remaining is None else remaining()
            if sent is not None:
                sent.append(entry)
            body = {"metadata": {"resourceVersion": versions[entry]}, "spec": {"replicas": replicas}}
            try:
                status, answer = self.transport.request("PATCH", self.object_path(entry, "/scale"), body, timeout=limit)
            except GroupError:
                if failed is not None:
                    failed.append(entry)
                raise
            stale = status == 409 and bound_status(status, answer, asked)
            if sent is not None and status in REFUSED_STATUSES and bound_status(status, answer, asked) and not stale:
                sent.remove(entry)
            if status == 200 and bound_object(answer, asked._replace(kind="Scale", api_version=SCALE_VERSION)) and scale_replicas(answer) == replicas:
                existing.append(entry)
                new_version = version_of(answer) not in (None, versions[entry])
                if answered is not None:
                    answered[entry] = scale_shown(answer) if new_version else None
                if written is not None and new_version:
                    written.append(entry)
                continue
            if stale and conflicts is not None:
                conflicts.append(entry)
                continue
            if failed is not None and not bound_not_found(status, answer, asked):
                failed.append(entry)
            if status == 200:
                errors.append(f"{asked.name}: the answer is not of the requested scale")
            elif not bound_not_found(status, answer, asked):
                errors.append(f"{asked.name}: HTTP {status}")
        if errors:
            raise GroupError(f"scaling in the namespace {self.config.namespace} failed: {'; '.join(errors)}").coded(Refusal.K3S_SCALE_FAILED)
        return existing

    def wait_ready(self, entries: Sequence[str], replicas: int, remaining: Callable[[], float], pending: list[str]) -> None:
        """Wait until a read-back of each workload shows ``replicas`` wanted and as many ready, keeping in ``pending`` what the last read-back showed not to
        be. A workload that a read shows absent is never ready, so it fails the wait at once. Each read gets the time that is left, and a read-back that shows
        them ready after the deadline fails."""
        while True:
            found: list[str] = []
            for entry in entries:
                state = self.state(entry, remaining)
                name = object_name(self.config.release, entry)
                if state is None:
                    raise GroupError(f"{name}: absent from the namespace {self.config.namespace}").coded(Refusal.K3S_WORKLOAD_ABSENT)
                if state[:2] != (replicas, replicas):
                    found.append(f"{name}: ready {state[1]} of {replicas}, wants {state[0]}")
            pending[:] = found
            remaining()
            if not pending:
                return
            self.sleep(min(POLL_SECONDS, remaining()))

    def pods_of(self, entries: Sequence[str], remaining: Callable[[], float] | None = None) -> list[Any]:
        """The pods of the namespace as whole lists bound to their requests: the pods of each workload asked for by its selector, each row of which must carry
        the selector's labels, and then every pod of the namespace."""
        what = f"listing the pods of the namespace {self.config.namespace}"
        path = f"/api/v1/namespaces/{self.config.namespace}/pods"
        items: list[Any] = []
        for entry in entries:
            selector = pod_selector(self.config.release, entry)
            query = urlencode({"labelSelector": selector_text(selector)})
            status, answer = self.transport.request("GET", f"{path}?{query}", timeout=None if remaining is None else remaining())
            if status != 200:
                raise GroupError(f"{what}: HTTP {status}").coded(Refusal.K3S_REPLY_REFUSED)
            items += listed_items(answer, what, self.pods_asked(), selector)
        status, answer = self.transport.request("GET", path, timeout=None if remaining is None else remaining())
        if status != 200:
            raise GroupError(f"{what}: HTTP {status}").coded(Refusal.K3S_REPLY_REFUSED)
        return items + listed_items(answer, what, self.pods_asked())

    def finished_job_pods(self, remaining: Callable[[], float] | None = None) -> list[JobPod]:
        """Each job pod that ended. The API is asked for the job label, and a pod of its answer without that label makes the whole answer unreadable
        (``list_problem``); a pod in another phase is left. The answer holds the pods' specifications, so no part of it leaves this method but a checked
        name, an ended phase, a UID and a resource version."""
        what = f"listing the pods of the namespace {self.config.namespace}"
        query = urlencode({"labelSelector": JOB_POD_SELECTOR})
        status, answer = self.transport.request(
            "GET", f"/api/v1/namespaces/{self.config.namespace}/pods?{query}", timeout=None if remaining is None else remaining()
        )
        if status != 200:
            raise GroupError(f"{what}: HTTP {status}").coded(Refusal.K3S_REPLY_REFUSED)
        found: list[JobPod] = []
        try:
            for item in listed_items(answer, what, self.pods_asked(), dict([JOB_POD_LABEL])):
                metadata = item["metadata"]
                phase = item.get("status", {}).get("phase")
                if not isinstance(phase, str) or not phase:
                    raise GroupError(f"{what}: the answer is malformed").coded(Refusal.K3S_REPLY_REFUSED)
                if phase not in FINISHED_PHASES:
                    continue
                pod = JobPod(metadata["name"], phase, metadata["uid"], metadata["resourceVersion"])
                if not (
                    POD_NAME.fullmatch(pod.name) and isinstance(pod.uid, str) and pod.uid and isinstance(pod.resource_version, str) and pod.resource_version
                ):
                    raise GroupError(f"{what}: the answer is malformed").coded(Refusal.K3S_REPLY_REFUSED)
                found.append(pod)
        except KeyError, TypeError, AttributeError:
            raise GroupError(f"{what}: the answer is malformed").coded(Refusal.K3S_REPLY_REFUSED) from None
        return sorted(found)

    def remove_finished_job_pods(self, workloads: Sequence[str], deadline_seconds: float) -> list[str]:
        """Delete the job pods that ended, when the launcher is among ``workloads``, and return their names once a listing shows no ended job pod. Each
        deletion is conditional on the listed UID and resource version: a conflict (a replacement or a changed pod) and a pod that the API's NotFound shows
        already gone are no failure, and the next listing judges what holds the name then. A refused deletion does not stop the others, and is raised after
        them. One deadline of ``deadline_seconds`` bounds every request and every wait, and the listing that shows nothing left has to come within it."""
        if LAUNCHER not in workloads:
            return []
        ends = self.clock() + deadline_seconds
        removed: set[str] = set()
        left: list[JobPod] = []

        def remaining() -> float:
            seconds = ends - self.clock()
            if seconds > 0:
                return seconds
            if not left:
                raise FixedGroupError("no listing within the deadline showed that none is left of the finished job pods")
            named = ", ".join(f"{pod.name} ({pod.phase})" for pod in left)
            raise GroupError(f"in the namespace {self.config.namespace} finished job pods not deleted after {deadline_seconds:g} seconds: {named}").coded(
                Refusal.K3S_PODS_NOT_DELETED
            )

        left = self.finished_job_pods(remaining)
        while left:
            errors: list[str] = []
            for pod in left:
                options = {"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": pod.uid, "resourceVersion": pod.resource_version}}
                path = f"/api/v1/namespaces/{self.config.namespace}/pods/{pod.name}"
                status, answer = self.transport.request("DELETE", path, options, timeout=remaining())
                asked = self.pods_asked()._replace(name=pod.name)
                if status in DELETED_STATUSES and bound_deletion(status, answer, asked, pod.uid):
                    removed.add(pod.name)
                elif status in DELETED_STATUSES:
                    errors.append(f"{pod.name}: the answer is not of the requested pod")
                elif not (bound_not_found(status, answer, asked) or (status == 409 and bound_status(status, answer, asked))):
                    errors.append(f"{pod.name}: HTTP {status}")
            if errors:
                raise GroupError(f"deleting finished job pods in the namespace {self.config.namespace} failed: {'; '.join(errors)}").coded(
                    Refusal.K3S_PODS_NOT_DELETED
                )
            left = self.finished_job_pods(remaining)
            if left:
                self.sleep(min(POLL_SECONDS, remaining()))
        # Raises when the listing that shows nothing left came after the deadline.
        remaining()
        return sorted(removed)

    def read_whole(self, entries: Sequence[str], remaining: Callable[[], float]) -> dict[str, Observed]:
        """The read of every workload of ``entries``, once each, or ``START_UNREAD`` for a workload that the API's NotFound shows (it is absent, or the reply is
        a stale one) and for an object that names no resource version, on which no scale could be written. A read that fails raises its own error, which names
        the workload and the status."""
        found: dict[str, Observed] = {}
        for entry in entries:
            seen = self.view(entry, remaining)
            if seen is None or seen.version is None:
                raise StartRefused(START_UNREAD)
            found[entry] = seen
        return found

    def start(
        self,
        workloads: Sequence[str],
        deadline_seconds: float,
        *,
        refuse_live: bool = False,
        scaled: list[str] | None = None,
        unconfirmed: list[str] | None = None,
    ) -> list[str]:
        """Scale each of ``workloads`` to one replica and return, in name order, the workloads that it scaled up from zero (each wanted no replica and had none
        ready in both of its own reads, and whose scale the API answered as the Scale of the workload with one replica and with none shown in its status),
        once a read-back within ``deadline_seconds`` shows each wanting one and one ready. A workload that already wants more than one replica refuses the
        start, before any is scaled: a start never scales a workload down. So does any read of the group that is not whole and the same twice
        (``read_whole``). With ``refuse_live`` (a runner's start, which owns only what it starts itself) so does a workload that wants or shows a replica in
        either read: nothing is scaled and no workload that ran before is taken over. One deadline bounds every request and every wait.

        ``scaled``, when given, is filled when the scales have gone out, also when they fail, with the workloads that the start confirmed that it scaled up
        from zero. ``unconfirmed``, when given, is filled with the workloads that wanted and had no replica ready in both reads and whose scale went out
        without that proof: a request that raised (a cut reply), an answer that is none of the API's (a status of 5xx, a refusal that does not name the
        workload, a Scale that is not whole) and an answer that shows a replica, as a stale read of a workload that ran before shows it. Such a scale may have
        landed and may not be the start's, so the workload is the caller's to name and never its to stop."""
        entries = self.scaled(workloads)
        if not entries:
            return []
        ends = self.clock() + deadline_seconds
        pending: list[str] = []

        def remaining() -> float:
            seconds = ends - self.clock()
            if seconds > 0:
                return seconds
            detail = f": {'; '.join(pending)}" if pending else ""
            raise GroupError(f"in the namespace {self.config.namespace} not ready after {deadline_seconds:g} seconds{detail}").coded(Refusal.K3S_NOT_READY)

        # A start never scales a workload down, and a read that is not a whole, agreeing answer for every workload of the group never lets it scale any: each
        # workload is read twice, and a NotFound (a workload that is absent, or a stale reply that says so), a read that fails and two reads that differ refuse
        # the start with one fixed line, before any workload is scaled. A runner's start refuses by its own two reads too, whatever any earlier read of the
        # runner showed.
        first, second = self.read_whole(entries, remaining), self.read_whole(entries, remaining)
        counts = {entry: seen.counts for entry, seen in second.items()}
        if {entry: seen.counts for entry, seen in first.items()} != counts:
            raise StartRefused(START_UNREAD)
        if any(state[0] > 1 for state in counts.values()):
            raise StartRefused(START_SCALES_DOWN)
        if refuse_live and any(any(state) for state in counts.values()):
            raise StartRefused(START_LIVE)
        # The workloads that wanted no replica and had none ready in both reads: only these can be the caller's after the start, never one that already wanted
        # or had a replica ready. A replica that only terminates (a stop that is winding down) is no replica that runs: the Scale answer shows whether any does.
        from_zero = sorted(entry for entry, state in counts.items() if state[0] == 0 and state[1] == 0)
        # Each scale is a write on the version of the second read, which the checks above allowed: a read that was stale shows a version that the workload is
        # not at, and the API refuses the write, so no workload that already wanted a replica is claimed.
        versions = {entry: version for entry, seen in second.items() if (version := seen.version) is not None}
        sent: list[str] = []
        answered: dict[str, int | None] = {}

        def confirmed() -> list[str]:
            return [entry for entry in from_zero if entry in sent and answered.get(entry) == 0]

        try:
            existing = self.scale(entries, 1, remaining, sent, answered, versions=versions)
        finally:
            if scaled is not None:
                scaled[:] = confirmed()
            if unconfirmed is not None:
                unconfirmed[:] = [entry for entry in from_zero if entry in sent and entry not in confirmed()]
        if not existing:
            raise GroupError(f"none of the workloads of the group exist in the namespace {self.config.namespace}: {', '.join(entries)}").coded(
                Refusal.K3S_WORKLOAD_ABSENT
            )
        absent = [object_name(self.config.release, entry) for entry in entries if entry not in existing]
        if absent:
            raise GroupError("; ".join(f"{name}: absent from the namespace {self.config.namespace}" for name in absent)).coded(Refusal.K3S_WORKLOAD_ABSENT)
        self.wait_ready(existing, 1, remaining, pending)
        return confirmed()

    def stop(self, workloads: Sequence[str], deadline_seconds: float, *, refused: list[str] | None = None) -> list[str]:
        """Scale each of ``workloads`` that wants a replica to zero, ready or not, and return those that this stop wrote, once a final read-back of every
        selected controller and of the namespace's pods shows the group stopped by the one rule of ``end_state``: each controller wants no replica and shows
        none (or the API's NotFound shows it gone), and every pod of a selected workload is gone, whatever its phase. With the launcher among them a pod of a
        sync that has not ended counts too, because the launcher starts them; without it they are left to it. The read-back is made whatever the first reads
        returned, also when nothing wanted a replica.

        A workload is returned only when its scale to zero, a write on the resource version of a read that showed it wanting a replica, was answered as the
        Scale with no replica and with another version than the one sent: a zero that a later read shows (another client's, or a stale one), a 404 and a
        reply of the version that was sent credit nothing. Every read of the stop that shows a workload wanting a replica, the read after a refusal as stale
        (a 409) and the read-back too, gives the version of its next scale, so a stale zero read never ends the retries. The stop raises, after its
        read-back, when a workload that wanted a replica was not credited. One deadline of ``deadline_seconds`` bounds every request and every wait, and the
        read-back that succeeds has to end within it. ``refused``, when given, is filled with each workload whose scale to zero did not succeed (a refusal,
        an error, a request that raised), whatever a later read shows, and, when the stop ends, with each workload that it did not confirm as stopped: one
        that wanted a replica and was not credited, and, when the stop fails, one that a read of its controller or of its pods shows still there."""
        entries = self.scaled(workloads)
        if not entries:
            return []
        ends = self.clock() + deadline_seconds
        left: list[str] = []

        def remaining() -> float:
            seconds = ends - self.clock()
            if seconds > 0:
                return seconds
            if left:
                raise GroupError(f"in the namespace {self.config.namespace} still running after {deadline_seconds:g} seconds: {', '.join(left)}").coded(
                    Refusal.K3S_STILL_RUNNING
                )
            raise FixedGroupError("no check within the deadline of the stop showed the group stopped")

        named = refused if refused is not None else []
        wanted: set[str] = set()
        credited: set[str] = set()
        shown: set[str] = set()
        views = {entry: self.view(entry, remaining) for entry in entries}
        versions = self.wanting_versions(views)
        wanted.update(versions)
        try:
            while True:
                conflicts: list[str] = []
                written: list[str] = []
                try:
                    if versions:
                        self.scale(sorted(versions), 0, remaining, versions=versions, conflicts=conflicts, failed=named, written=written)
                finally:
                    credited.update(written)
                # The read after a refusal as stale and the read-back are two reads: either one that shows a workload wanting a replica gives the version of the
                # next scale, the later one when both do.
                again = {entry: self.view(entry, remaining) for entry in conflicts}
                views = {entry: self.view(entry, remaining) for entry in entries}
                versions = self.wanting_versions(again) | self.wanting_versions(views)
                wanted.update(versions)
                shown = {entry for entry, seen in views.items() if seen is not None and any(seen.counts)}
                controllers = {object_name(self.config.release, entry): None if seen is None else seen.counts for entry, seen in views.items()}
                pods = self.pods_of(entries, remaining)
                left = end_state(self.config.release, entries, controllers, pods, syncs=LAUNCHER in entries)
                if not left and not versions:
                    break
                shown |= self.entries_with_pods(entries, pods)
                self.sleep(min(POLL_SECONDS, remaining()))
        except GroupError:
            # The stop ends without a read-back that shows the group stopped: what it did not credit and what the last reads still show is not confirmed.
            for entry in sorted((wanted - credited) | shown):
                if entry not in named:
                    named.append(entry)
            raise
        unconfirmed = sorted(wanted - credited)
        for entry in unconfirmed:
            if entry not in named:
                named.append(entry)
        # Raises when the read-back that shows the group stopped ended after the deadline.
        remaining()
        if unconfirmed:
            # The names leave through ``refused``, which the command shows as its warning rows.
            raise FixedGroupError("the scale to zero of a k3s workload of the group was not confirmed")
        return sorted(credited)

    def wanting_versions(self, views: Mapping[str, Observed | None]) -> dict[str, str]:
        """The resource version of each read of ``views`` that shows its workload wanting a replica, the version of the next scale, or an error when that read
        names none."""
        return {entry: self.write_version(entry, seen) for entry, seen in views.items() if seen is not None and seen.counts[0] > 0}

    def entries_with_pods(self, entries: Sequence[str], pods: Sequence[Any]) -> set[str]:
        """The entries whose selector (``pod_selector``) a pod of ``pods`` carries."""
        found: set[str] = set()
        for pod in pods:
            labels = pod.get("metadata", {}).get("labels", {}) if isinstance(pod, dict) else {}
            if isinstance(labels, dict):
                found |= {entry for entry in entries if pod_selector(self.config.release, entry).items() <= labels.items()}
        return found

    def write_version(self, entry: str, seen: Observed | None) -> str:
        """The resource version that a scale of ``entry`` is a write on: that of the read ``seen``, or an error when the read names none."""
        if seen is None or seen.version is None:
            raise GroupError(f"{object_name(self.config.release, entry)}: the answer is malformed").coded(Refusal.K3S_REPLY_REFUSED)
        return seen.version


def control_from_environment(environment: Mapping[str, str]) -> KubernetesControl | None:
    config = config_from_environment(environment)
    return None if config is None else KubernetesControl(config, HttpsTransport(config))
