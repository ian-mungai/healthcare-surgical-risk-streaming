"""The one gate of every merge, tag, removal, settlement and gated check in the file-owner runners of ``tests/e2e`` (rule S9).

Only this module issues a proof, and only after its own check of the evidence: one read of Nessie for a branch's head or a tag, a merge that the target
confirms, the exit of an engine command that it runs itself, the owner that a one-off of its own reads on a volume or the engine's state of a container
that it restarted. A proof is one of ``Proven`` (an owned branch or tag), ``Confirmed`` (a merge, with its source and target), ``Kept`` (a branch that one
read found at its head after a merge that was not confirmed: it passes no check), ``Engine`` (a Docker command's exit, with its words), ``Owner`` (a
volume's owner read back) or ``Restarted`` (a container restarted, read before and after). Building one anywhere else
raises ``GateRefused``, and each entry point takes a proof only when ``genuine`` finds it issued here, unchanged since and for the same run's registry: a
copy, a proof changed after it was issued or one of another run is refused. Every function that issues a proof is private to this module and reached only
through an entry point that reads the evidence first.

Each proof proves one step (``step_of``): a branch or a tag by its name, a merge by its source and target, an engine command by its words and an owner
read by its volume and owner. A gated check of a record (``run_minimal.MinimalRecord.proved``) names the step that each place of it takes, from the
runner's own plan, so a proof of another step or kind, or one proof in two places, passes nothing.

A runner may build the results that prove nothing: ``Proven`` with the state ``PENDING``, ``REFUSED``, ``UNPROVED`` or ``CLAIMED``. A claim is the
runner's own reading of a reply (a job's closed receipt, with or without the head that it names): ``held`` owns it only at the head that its one read finds.

A merge (rule S10) takes only an owned branch of the run as its source and answers ``Confirmed`` or ``Pending``. Only ``Confirmed`` has a head, and the
merge's success callback runs only after it; a pending merge runs only the failure callback. A pending merge holds a ``Kept`` only when one read right after
it finds its source branch at the head that was merged. The tag command runs only at a confirmed merge's head.

A gated run's registry (``run_registry.Registry(gated=True)``, or one bound to a record with gated checks) takes a settlement only while this module
makes it (``_settle``), in the thread that makes it, after its own check of the evidence: a runner, a helper module, a thread or a callback that calls the
registry gets ``GateRefused``. Nothing leaves this module that settles a registry, and no public name of this module or of ``run_registry`` gives it. The
warehouse volume's owner counts only from ``volume_owner``, a second one-off that reads it.

Round 18 rules. G1, one launcher: ``launch`` is the only code that starts a command of the file-owner runners' targets, of the shared cleaner's Docker
(``run_registry.local_docker``) and of the tag command, here or over SSH, and it reads both streams as the process wrote them, with no text or newline
conversion. G2, the effect is read back: a step counts only from the gate's own read of its effect after it, never from what the action reported. A
one-off (``one_off``) is created, started attached, read by its whole ID and removed by the gate, and it counts only when the engine shows that container,
under the entry's name and label, exited 0; a probe write (``settle_object``) counts only at the one version that the gate's listing after it shows as new,
with the written content's hash; a recreate (``recreate``) only with a new container whose environment holds the requested setting; a restart
(``restart``) only with the same container running with a later start. G3, one validator: ``_one_off_words`` checks every one-off's command, and
``engine`` runs none.

The tag command of ``scripts/stack/tags.py`` and each engine step run here, from the arguments that the runner gives, so no runner hands in an exit code
that it read itself. The gate copies a command once, runs that copy and names it in its proof. A tag is proved only after the tag command's exit 0. What
the gate cannot check: the reading of a reply that a runner turns into a claim, an engine or S3 reply crafted in its documented form, a version that
another writer adds between two listings, a container's configuration beyond its ID, start time and environment, and which checks a runner declares
gated.
"""

from __future__ import annotations

import contextvars
import copy
import os
import re
import shlex
import threading
import weakref
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, fields
from enum import Enum
from pathlib import Path
from subprocess import TimeoutExpired
from typing import Any, Protocol

from scripts.process import run_command
from scripts.stack.nessie import NessieError, Reference
from tests.e2e.run_record import strict_document, whole_line
from tests.fast import admitted_launch, docker_gate, run_registry
from tests.fast.run_registry import GateRefused as GateRefused

HEAD = re.compile(r"[0-9a-f]{64}")
REFUSED_TEXT = "the gate refused the step: its read did not prove it"
ROOT = Path(__file__).resolve().parents[2]
PYTHON = str(ROOT / ".venv" / "bin" / "python")
TAG_SECONDS = 120
# The exit of an SSH command whose connection failed: no answer of the host's command.
SSH_LOST = 255
# The engine's state of a one-off, read by its ID after it ended (``one_off``): what proves it the run's container and gives its exit.
ONE_OFF_FORMAT = (
    '{"Id":{{json .Id}},"Name":{{json .Name}},"Status":{{json .State.Status}},"Running":{{json .State.Running}},"ExitCode":{{json .State.ExitCode}},'
    '"Labels":{{json .Config.Labels}}}'
)
# The engine's state of a container before and after a restart (``restart``), and its environment after a recreate (``recreate``), each with the labels
# that tie it to its Compose project and service (rule G4).
STATE_FORMAT = '{"Id":{{json .Id}},"StartedAt":{{json .State.StartedAt}},"Running":{{json .State.Running}},"Labels":{{json .Config.Labels}}}'
ENVIRONMENT_FORMAT = '{"Id":{{json .Id}},"Env":{{json .Config.Env}},"Labels":{{json .Config.Labels}}}'
# The labels of a Compose container's project and service.
PROJECT_LABEL = run_registry.COMPOSE_LABEL
SERVICE_LABEL = "com.docker.compose.service"
STARTED_AT = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z")
# The token that only this module holds: a proof is made only with it.
_ISSUER = object()
# The thread whose settlement the gate is making right now: a gated run's registry takes a settlement only inside it (``Registry.gated``). Nothing outside
# this module holds it, and no public name gives it.
_SETTLING: contextvars.ContextVar[int | None] = contextvars.ContextVar("gate_settling", default=None)
# The types of reference that an owned proof is of, and the kinds of proof that a gated check declares (``MinimalRecord(gated=...)``).
REFERENCE_TYPES = frozenset({"BRANCH", "TAG"})
KINDS = frozenset({"branch", "tag", "merge", "engine", "owner", "restart"})
# Each issued proof, by identity, with the registry of its run and its fields as issued.
_ISSUED: weakref.WeakKeyDictionary[object, tuple[weakref.ref[run_registry.Registry], tuple[Any, ...]]] = weakref.WeakKeyDictionary()


class State(Enum):
    OWNED = "owned"
    CLAIMED = "claimed"
    PENDING = "pending"
    REFUSED = "refused"
    UNPROVED = "unproved"


def _settle(action: Callable[[], None]) -> None:
    """Make one settlement of a registry (``action``) as the gate: only in this thread and only while it runs. Each caller has read its evidence first."""
    mark = _SETTLING.set(threading.get_ident())
    try:
        action()
    finally:
        _SETTLING.reset(mark)


def _settling() -> bool:
    """Whether the gate is making a settlement in this thread now: what a gated registry asks (``run_registry.Registry``)."""
    return _SETTLING.get() == threading.get_ident()


def _check_issuer(issuer: object) -> None:
    if issuer is not _ISSUER:
        raise GateRefused(REFUSED_TEXT)


@dataclass(frozen=True, eq=False, slots=True, weakref_slot=True)
class Proven:
    """What one read proved. ``name`` is the reference or resource that it is about, ``head`` the hash that it proved for it (or, for a claim, the hash
    that the runner read in a reply), ``document`` the closed reply and ``closing`` the one line that closed the output. An owned result is made by the gate
    only."""

    state: State
    name: str = ""
    head: str | None = None
    document: Mapping[str, Any] = field(default_factory=dict)
    closing: str = ""
    # The type of the reference that an owned result proves: a branch or a tag.
    kind: str = ""
    issuer: object = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if self.state is State.OWNED:
            _check_issuer(self.issuer)
            if self.kind not in REFERENCE_TYPES:
                raise GateRefused(REFUSED_TEXT)

    @property
    def owned(self) -> bool:
        return self.state is State.OWNED

    @property
    def passed(self) -> bool:
        return self.state is State.OWNED


@dataclass(frozen=True, eq=False, slots=True, weakref_slot=True)
class Confirmed:
    """A merge of the run's branch ``source`` that the run confirmed: ``target`` moved from ``before``, the head that one read gave right before the merge,
    to ``head``, the hash that the merge answered, and one read right after it found ``target`` a branch at ``head``. The only merge result with a head."""

    source: str
    target: str
    before: str
    head: str
    issuer: object = field(default=None, repr=False)

    def __post_init__(self) -> None:
        _check_issuer(self.issuer)
        if HEAD.fullmatch(self.head) is None or HEAD.fullmatch(self.before) is None or self.head == self.before:
            raise GateRefused(REFUSED_TEXT)

    passed = True


@dataclass(frozen=True, eq=False, slots=True, weakref_slot=True)
class Kept:
    """The run's branch ``name`` that one read right after a merge that was not confirmed found at ``head``, the head that the merge took. It is what the
    teardown may keep (``kept``), and it passes no check: it is issued only when the merge failed."""

    name: str
    head: str
    issuer: object = field(default=None, repr=False)

    def __post_init__(self) -> None:
        _check_issuer(self.issuer)

    passed = False


@dataclass(frozen=True, eq=False, slots=True, weakref_slot=True)
class Engine:
    """An engine command that the gate ran: its exit code, both streams and ``words``, the exact command after ``docker``. It credits its step only with
    exit 0."""

    code: int
    out: str
    err: str
    words: tuple[str, ...] = ()
    issuer: object = field(default=None, repr=False)

    def __post_init__(self) -> None:
        _check_issuer(self.issuer)

    @property
    def passed(self) -> bool:
        return self.code == 0


@dataclass(frozen=True, eq=False, slots=True, weakref_slot=True)
class Owner:
    """The owner ``owner`` (``uid:gid``) that a one-off of the gate read on the root of the volume ``volume`` (``volume_owner``)."""

    volume: str
    owner: str
    issuer: object = field(default=None, repr=False)

    def __post_init__(self) -> None:
        _check_issuer(self.issuer)

    passed = True


@dataclass(frozen=True)
class Pending:
    """A merge that the run did not confirm. It has no head, hash or pass: the merge has already recorded it as a failed observation. ``kept`` is the
    gate's proof that the source branch is still at the head that the merge took, or None."""

    target: str
    kept: Kept | None = None


@dataclass(frozen=True, eq=False, slots=True, weakref_slot=True)
class Restarted:
    """A restart of the container ``container`` (its whole ID) that the gate sent: ``code`` is the restart command's exit and ``effect`` whether the gate's
    reads of the engine's state, right before and right after it, show the same container running with a later start. It passes only with both. ``sent`` is
    False when the gate sent no restart, because its read before it showed no such state."""

    container: str
    code: int
    effect: bool
    issuer: object = field(default=None, repr=False)
    sent: bool = True

    def __post_init__(self) -> None:
        _check_issuer(self.issuer)

    @property
    def passed(self) -> bool:
        return self.code == 0 and self.effect


# What ``merge`` answers. A caller narrows it with ``isinstance(result, gate.Confirmed)`` and stops on anything else.
Merged = Confirmed | Pending
Proof = Proven | Confirmed | Kept | Engine | Owner | Restarted


@dataclass(frozen=True)
class Step:
    """The step that a gated check names for one of its proofs: the kind of proof and the exact operation (``step_of``). A runner makes one with
    ``branch_step``, ``tag_step``, ``merge_step``, ``engine_step``, ``owner_step`` or ``restart_step``; it proves nothing by itself."""

    kind: str
    operation: tuple[str, ...]


def branch_step(name: str) -> Step:
    return Step("branch", (name,))


def tag_step(name: str) -> Step:
    return Step("tag", (name,))


def merge_step(source: str, target: str) -> Step:
    return Step("merge", (source, target))


def engine_step(words: Sequence[str]) -> Step:
    return Step("engine", tuple(words))


def owner_step(volume: str, owner: str) -> Step:
    return Step("owner", (volume, owner))


def restart_step(container: str) -> Step:
    return Step("restart", (container,))


def step_of(proof: object) -> Step | None:
    """The step that a proof proves, from its own fields: an owned branch or tag by its name, a confirmed merge by its source and target, an engine command
    by its words, an owner read by its volume and owner and a restart by its container. A kept branch, or anything else, proves no step."""
    if isinstance(proof, Proven) and proof.owned:
        return branch_step(proof.name) if proof.kind == "BRANCH" else tag_step(proof.name)
    if isinstance(proof, Confirmed):
        return merge_step(proof.source, proof.target)
    if isinstance(proof, Engine):
        return engine_step(proof.words)
    if isinstance(proof, Owner):
        return owner_step(proof.volume, proof.owner)
    if isinstance(proof, Restarted):
        return restart_step(proof.container)
    return None


@dataclass(frozen=True)
class TagRun:
    """The tag command's exit code and both streams, which the caller judges once, and ``tag``: owned only when one read after it found the run's tag at
    the confirmed head."""

    code: int
    out: str
    err: str
    tag: Proven


class Nessie(Protocol):
    def merge(self, source: str, target: str, expected: str, message: str, *, source_hash: str) -> str: ...

    def create_tag(self, name: str, hash_value: str, from_name: str = "main") -> Reference: ...

    def create_branch(self, name: str, from_name: str = "main") -> Reference: ...

    def create_reference(self, kind: str, name: str, source: Reference) -> Reference: ...

    def commit(self, branch: str, expected_hash: str, message: str, operations: Sequence[dict[str, Any]]) -> Reference: ...

    def reference(self, name: str) -> Reference: ...


def _fields(proof: Proof) -> tuple[Any, ...]:
    return copy.deepcopy(tuple(getattr(proof, item.name) for item in fields(proof) if item.name != "issuer"))


def _issue[T: (Proven, Confirmed, Kept, Engine, Owner, Restarted)](registry: run_registry.Registry, proof: T) -> T:
    _ISSUED[proof] = (weakref.ref(registry), _fields(proof))
    return proof


def genuine(proof: object, registry: run_registry.Registry) -> bool:
    """Whether ``proof`` is a proof that this gate issued for the run of ``registry``, unchanged since: never a copy, a changed one or another run's."""
    try:
        issued = _ISSUED.get(proof)
    except TypeError:
        return False
    return issued is not None and isinstance(proof, Proof) and issued[0]() is registry and issued[1] == _fields(proof)


def _owned_proof(registry: run_registry.Registry, name: str, head: str, kind: str, document: Mapping[str, Any] | None = None, closing: str = "") -> Proven:
    """An owned result of ``kind`` for the run. Only the entry points that read its evidence first call it."""
    return _issue(registry, Proven(State.OWNED, name, head, dict(document or {}), closing, kind, _ISSUER))


def headed(proof: object, registry: run_registry.Registry) -> str:
    """The head that a genuine owned result or confirmed merge of the run proved, else ``GateRefused`` (a pending merge has none)."""
    if not genuine(proof, registry):
        raise GateRefused(REFUSED_TEXT)
    if isinstance(proof, Confirmed):
        return proof.head
    if not isinstance(proof, Proven) or not proof.owned or proof.head is None or HEAD.fullmatch(proof.head) is None:
        raise GateRefused(REFUSED_TEXT)
    return proof.head


def _read(nessie: Nessie, name: str) -> Reference | None:
    try:
        return nessie.reference(name)
    except NessieError, OSError, TimeoutExpired:
        return None


def held(nessie: Nessie, registry: run_registry.Registry, claim: Proven) -> Proven:
    """The run's branch of a claim, owned at the head that one read of Nessie gives: only when the read names that branch as a branch at a whole hash, and
    that hash is the claim's own when it names one. A claim that fails is pending with its closing line; any other result is given back unchanged."""
    if claim.state is not State.CLAIMED:
        return claim
    found = _read(nessie, claim.name)
    whole = found is not None and found.kind == "BRANCH" and found.name == claim.name and HEAD.fullmatch(found.hash) is not None
    if found is None or not whole or (claim.head is not None and claim.head != found.hash):
        return Proven(State.PENDING, claim.name, closing=claim.closing)
    return _owned_proof(registry, claim.name, found.hash, "BRANCH", claim.document, claim.closing)


def _answered(registry: run_registry.Registry, reference: Reference, name: str, kind: str = "BRANCH") -> Proven:
    """The answer of Nessie to the run's own call on the reference ``name`` (a creation, a commit): owned at its hash when it names that reference of
    ``kind`` at a whole hash, else unproved."""
    if reference.kind != kind or reference.name != name or HEAD.fullmatch(reference.hash) is None:
        return Proven(State.UNPROVED, name)
    return _owned_proof(registry, name, reference.hash, kind)


def own(registry: run_registry.Registry, entry: run_registry.Entry, proof: object) -> bool:
    """Record the head that a genuine owned result or confirmed merge of the run proved for the registry entry of that same reference (the cleanup deletes
    it at that head only). Anything else records nothing, so the entry stays pending: the cleanup keeps it and fails. Returns whether it was recorded."""
    if not genuine(proof, registry):
        return False
    if isinstance(proof, Confirmed) and proof.target == entry.name and entry.kind == "branch":
        _settle(lambda: registry.confirm(entry, proof.head))
        return True
    if not isinstance(proof, Proven) or not proof.owned or proof.name != entry.name or proof.head is None or HEAD.fullmatch(proof.head) is None:
        return False
    if run_registry.REFERENCE_KINDS.get(entry.kind) != proof.kind:
        return False
    head = proof.head
    _settle(lambda: registry.confirm(entry, head))
    return True


def create_branch(
    nessie: Nessie, registry: run_registry.Registry, name: str, from_name: str = "main", entry: run_registry.Entry | None = None
) -> tuple[Proven, Reference]:
    """Make the branch ``name`` from ``from_name``: Nessie's answer (``_answered``) and the reference. With ``entry``, its head is recorded as the run's."""
    made = nessie.create_branch(name, from_name)
    proven = _answered(registry, made, name)
    if entry is not None:
        own(registry, entry, proven)
    return proven, made


def create_reference(nessie: Nessie, registry: run_registry.Registry, entry: run_registry.Entry, kind: str, source: Reference) -> tuple[Proven, Reference]:
    """Make the reference of ``entry`` from ``source``: Nessie's answer (``_answered``), its head recorded as the run's when it names that reference, and
    the reference."""
    made = nessie.create_reference(kind, entry.name, source)
    proven = _answered(registry, made, entry.name, kind)
    own(registry, entry, proven)
    return proven, made


def commit(
    nessie: Nessie,
    registry: run_registry.Registry,
    branch: str,
    expected: str,
    message: str,
    operations: Sequence[dict[str, Any]],
    entry: run_registry.Entry | None = None,
) -> tuple[Proven, Reference]:
    """Commit ``operations`` to the run's ``branch`` at ``expected``: Nessie's answer (``_answered``) and the reference. With ``entry``, the new head is
    recorded as the run's."""
    made = nessie.commit(branch, expected, message, operations)
    proven = _answered(registry, made, branch)
    if entry is not None:
        own(registry, entry, proven)
    return proven, made


def settle_creation(
    nessie: Nessie, registry: run_registry.Registry, entry: run_registry.Entry, answer: Proven, code: int, *, lost: int | None = None
) -> Proven:
    """Settle the registry entry of a branch that a program was asked to create, and give back what it proved: a claim is owned only at the head that one
    read finds (``held``) and that head is recorded; a refusal records that the run made nothing (the read-back judges the name by its listing); any
    other result records nothing."""
    if answer.state is State.REFUSED:
        _settle(lambda: registry.end_creation(entry, code, lost=lost))
        return answer
    proven = held(nessie, registry, answer) if answer.name == entry.name else Proven(State.UNPROVED, entry.name)
    own(registry, entry, proven)
    return proven


def identified(found: object, fields: Mapping[str, object], labels: Mapping[str, str] | None = None, *, holding: Mapping[str, str] | None = None) -> bool:
    """The one identity check of every read-back that credits a gated step (rule G4): whether ``found``, the engine's or the store's own reply, is an object
    that holds each of ``fields`` with exactly the value that the gate asked for, each of ``labels`` with exactly its value in its ``Labels`` object, and
    for each of ``holding`` a list in that field that holds the value (an image's tags). A missing field, a missing ``Labels`` object or any other value
    is no identity, so the read credits nothing."""
    if not isinstance(found, dict):
        return False
    for name, value in fields.items():
        if name not in found or found[name] != value or type(found[name]) is not type(value):
            return False
    for name, value in (holding or {}).items():
        listed = found.get(name)
        if not isinstance(listed, list) or value not in listed:
            return False
    if labels is not None:
        shown = found.get("Labels")
        if not isinstance(shown, dict) or any(shown.get(key) != value for key, value in labels.items()):
            return False
    return True


def service_labels(project: str, service: str) -> dict[str, str]:
    """The labels that tie a container to the Compose ``project`` and its ``service``: neither may be empty."""
    if not project or not service:
        raise GateRefused(REFUSED_TEXT)
    return {PROJECT_LABEL: project, SERVICE_LABEL: service}


def version_listing(bucket: str, key: str) -> tuple[str, ...]:
    """The AWS CLI words of the listing of every version under ``key`` in ``bucket``: one whole page of S3's own answer, which names the bucket and the
    prefix that it lists. ``settle_object`` takes a listing only from a one-off whose command ends with exactly these words."""
    return ("s3api", "list-object-versions", "--bucket", bucket, "--prefix", key, "--no-paginate", "--output", "json")


def version_digest(bucket: str, key: str, version: str) -> str:
    """The shell script that reads the version ``version`` of ``key`` in ``bucket`` and prints only the SHA-256 of its content, as ``<digest>  -``.
    ``settle_object`` takes a digest only from a one-off whose command ends with ``-c`` and exactly this script."""
    target = f"--bucket {shlex.quote(bucket)} --key {shlex.quote(key)} --version-id {shlex.quote(version)}"
    return f'f=$(mktemp) && aws s3api get-object {target} "$f" > /dev/null && sha256sum < "$f"'


def _ends_with(proof: Engine, words: Sequence[str]) -> bool:
    return len(proof.words) >= len(words) and tuple(proof.words[len(proof.words) - len(words) :]) == tuple(words)


def settle_object(
    registry: run_registry.Registry,
    entry: run_registry.Entry,
    *,
    bucket: str,
    before: object,
    after: object,
    read: Callable[[str], object],
    digest: str,
    code: int,
    refused: bool,
    lost: int | None = None,
) -> bool:
    """Settle the entry of a probe object that a write was asked to make, from the gate's own reads of the bucket and never from the version that the write
    printed (rule G2). ``before`` and ``after`` are the gate's one-offs that listed the versions of the object's exact key in ``bucket`` right before and
    right after the write (``version_listing``, one whole page); ``read(version)`` runs the gate's one-off that prints the SHA-256 of that version's
    content as ``<digest>  -`` (``version_digest``). Each read counts only when its one-off's command is exactly the gate's words for that bucket, key and
    version, and a listing only when S3's own reply names that bucket and that exact key as its prefix (rule G4). The write made the run's version only
    when the read after it lists exactly one version that the read before it did not and that version's content hashes to ``digest``: that version is
    recorded as the run's. When the read after it lists no new version and the bucket refused the write (``refused``, with the write's non-zero exit
    ``code``), the run made nothing. Any other end records nothing. Returns whether a version was recorded."""
    prior = _versions(registry, before, bucket, entry.name)
    now = _versions(registry, after, bucket, entry.name)
    if prior is None or now is None:
        return False
    new = now - prior
    if not new:
        if refused and code != 0:
            _settle(lambda: registry.end_creation(entry, code, lost=lost))
        return False
    if len(new) != 1:
        return False
    version = next(iter(new))
    content = read(version)
    if not isinstance(content, Engine) or not genuine(content, registry) or not content.passed or content.out != f"{digest}  -\n":
        return False
    if not _ends_with(content, ("-c", version_digest(bucket, entry.name, version))):
        return False
    _settle(lambda: registry.created(entry, version))
    return True


def _versions(registry: run_registry.Registry, proof: object, bucket: str, key: str) -> frozenset[str] | None:
    """The version IDs of exactly ``key`` in the gate's genuine listing ``proof`` of ``bucket``: a one-off whose command ends with the gate's own words for
    that bucket and key (``version_listing``), whose reply is one whole JSON page, not truncated, that names that bucket and that exact key as its prefix
    (rule G4), each listed version with its key and a version ID. Anything else is no listing."""
    if not isinstance(proof, Engine) or not genuine(proof, registry) or not proof.passed or not proof.out.endswith("\n") or "\r" in proof.out:
        return None
    if not _ends_with(proof, version_listing(bucket, key)):
        return None
    document = strict_document(proof.out)
    if not identified(document, {"Name": bucket, "Prefix": key, "IsTruncated": False}) or not isinstance(document, dict):
        return None
    listed = document.get("Versions", [])
    if not isinstance(listed, list):
        return None
    found: set[str] = set()
    for item in listed:
        if not isinstance(item, dict) or not isinstance(item.get("Key"), str):
            return None
        version = item.get("VersionId")
        if item["Key"] == key:
            if not isinstance(version, str) or not run_registry.names_a_version(version):
                return None
            found.add(version)
    return frozenset(found)


def launch(
    argv: Sequence[str],
    *,
    timeout: float,
    stdin: str | None = None,
    via: Sequence[str] = (),
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[int, str, str]:
    """The one launcher of the file-owner runners and of the gate (rule G1): start ``argv`` on this computer, or with ``via`` (the words of an SSH command)
    as ``sudo <argv>`` on the live host, and give back its exit code and both streams exactly as the process wrote them: no text conversion, no newline
    conversion. A timeout raises ``TimeoutExpired``. A runner's target reads every reply through here, so no reply is converted before a check validates
    it."""
    words = [str(word) for word in argv]
    program, arguments = (via[0], [*via[1:], f"sudo {shlex.join(words)}"]) if via else (words[0], words[1:])
    options: dict[str, Any] = {} if cwd is None else {"cwd": cwd}
    if env is not None:
        options["env"] = dict(env)
    result = run_command(program, arguments, input_text=stdin, timeout=timeout, keep_newlines=True, **options)
    return result.returncode, result.stdout, result.stderr


def engine(
    registry: run_registry.Registry, words: Sequence[str], *, timeout: float, stdin: str | None = None, made: run_registry.Entry | None = None
) -> Engine:
    """Run the local Docker command ``docker <words>`` and give back its exit and both streams, exactly as the process wrote them (``_ran``). Exit 0 records
    the creation of ``made``. A one-off is never run here: only ``one_off`` runs one. A timeout raises ``TimeoutExpired`` and records nothing."""
    argv = tuple(words)
    code, out, err = _ran(registry, argv, stdin, timeout)
    ran = _issue(registry, Engine(code, out, err, argv, _ISSUER))
    if made is not None and ran.passed:
        _settle(lambda: registry.created(made))
    return ran


def _stepped(registry: run_registry.Registry | None, via: Sequence[str]) -> run_registry.Registry | None:
    """The registry of a run on the Docker step gate (``docker_gate``), whose every command on this computer that gate starts; None for a command on a host and
    for a runner that is not on it yet."""
    return registry if registry is not None and registry.step_gated and not via else None


def _ran(registry: run_registry.Registry | None, argv: tuple[str, ...], stdin: str | None, timeout: float, via: Sequence[str] = ()) -> tuple[int, str, str]:
    """Run ``docker`` with the gate's own copy of the command, ``argv``, which its proof then names: the caller's list is read once, before the run. Both
    streams are the bytes that the process wrote (``launch``). A command on this computer runs on the run's one Docker target: through the Docker step gate for
    a runner on it (``_stepped``), else with ``run_registry.docker_env``. A command on a host is the SSH command of ``via``, which that gate starts for a
    runner on it (``docker_gate.other``)."""
    stepped = _stepped(registry, via)
    if stepped is not None:
        done = docker_gate.gate(stepped, __name__).docker(*argv, timeout=timeout, input_text=stdin)
        return done.returncode, done.stdout, done.stderr
    if registry is not None and registry.step_gated:
        words = [*via[1:], f"sudo {shlex.join(('docker', *argv))}"]
        done = docker_gate.other(__name__, via[0], words, registry=registry, input_text=stdin, timeout=timeout)
        return done.returncode, done.stdout, done.stderr
    return launch(("docker", *argv), stdin=stdin, timeout=timeout, via=via, env=None if via else run_registry.docker_env())


def _reply(registry: run_registry.Registry | None, words: Sequence[str], timeout: float, via: Sequence[str]) -> str:
    """The one whole line that ``docker <words>`` answered: only exit 0 with an empty standard error and one whole line gives it, so a line beside a
    diagnostic is no answer. Anything else, a lost answer too, gives an empty text."""
    try:
        code, out, err = _ran(registry, tuple(words), None, timeout, via)
    except run_registry.NO_ANSWER:
        return ""
    return whole_line(out) if code == 0 and not err else ""


def _docker(registry: run_registry.Registry, timeout: float, via: Sequence[str]) -> run_registry.Docker:
    """The shared cleaner's Docker of the one-off's engine, through the gate's launcher: this computer's (the Docker step gate's for a runner on it, else
    ``run_registry.local_docker``, which starts each command with ``launch``) or the live host's over ``via``."""
    stepped = _stepped(registry, via)
    if stepped is not None:
        return docker_gate.gate(stepped, __name__).apart(timeout)
    if not via:
        return run_registry.local_docker(timeout)

    return run_registry.TwoStreams(lambda words, *_: _ran(registry, tuple(words), None, timeout, via))


def _one_off_words(argv: tuple[str, ...], entry: run_registry.Entry, interactive: bool) -> tuple[str, ...] | None:
    """The one validator of every one-off (rule G3): the ``create`` words of a one-off whose command is a ``run --rm`` under exactly the entry's name and
    the entry's label, else None. A command that names a container again (``--name``), reads labels from a file (``--label-file``) or carries the
    ownership label's key again (``--label``, ``-l``, joined or not), with any value, is no one-off of the entry."""
    head = ("run", "--rm", "--name", entry.name, "--label", entry.label)
    if argv[: len(head)] != head:
        return None
    rest = argv[len(head) :]
    key = run_registry.labels_of(entry)[0]
    for index, word in enumerate(rest):
        if word in ("--name", "--label-file") or word.startswith(("--name=", "--label-file=")):
            return None
        if word in ("--label", "-l"):
            value = rest[index + 1] if index + 1 < len(rest) else ""
        elif word.startswith("--label="):
            value = word.removeprefix("--label=")
        elif word.startswith("-l") and not word.startswith("--"):
            value = word[2:].removeprefix("=")
        else:
            continue
        if value.partition("=")[0] == key:
            return None
    return ("create", "--name", entry.name, "--label", entry.label, *(("--interactive",) if interactive else ()), *rest)


def _engine_answered(code: int, via: Sequence[str]) -> bool:
    """Whether ``code`` is the engine's own answer: neither a lost answer nor the exit of a failed SSH connection."""
    return code != run_registry.LOST_EXIT and not (via and code == SSH_LOST)


def _exit_shown(registry: run_registry.Registry, container: str, entry: run_registry.Entry, timeout: float, via: Sequence[str]) -> int | None:
    """The exit that the engine shows for the one-off ``container``, read by its ID as one whole line: only a state of exactly that container, under the
    entry's name and label, that has exited gives one."""
    found = strict_document(_reply(registry, ("inspect", "--format", ONE_OFF_FORMAT, container), timeout, via))
    key, value = run_registry.labels_of(entry)
    if not identified(found, {"Id": container, "Name": f"/{entry.name}", "Status": "exited", "Running": False}, {key: value}) or not isinstance(found, dict):
        return None
    shown = found.get("ExitCode")
    return shown if type(shown) is int else None


def _created(registry: run_registry.Registry, entry: run_registry.Entry, words: tuple[str, ...], timeout: float, via: Sequence[str]) -> tuple[int, str, str]:
    """The ``create`` of the one-off of ``entry``: the Docker step gate of a runner on it keeps the ID that it answered (``docker_gate.Gate.create``)."""
    stepped = _stepped(registry, via)
    if stepped is None:
        return _ran(registry, words, None, timeout, via)
    done = docker_gate.gate(stepped, __name__).create(entry, words, timeout=timeout)
    return done.returncode, done.stdout, done.stderr


def _attached(
    registry: run_registry.Registry, entry: run_registry.Entry, container: str, stdin: str | None, timeout: float, via: Sequence[str]
) -> tuple[int, str, str]:
    """The attached start of the one-off ``container``, by its ID."""
    stepped = _stepped(registry, via)
    if stepped is None:
        return _ran(registry, ("start", "--attach", *(("--interactive",) if stdin is not None else ()), container), stdin, timeout, via)
    done = docker_gate.gate(stepped, __name__).attach(entry, container, input_text=stdin, timeout=timeout)
    return done.returncode, done.stdout, done.stderr


def _removed(registry: run_registry.Registry, entry: run_registry.Entry, container: str, timeout: float, via: Sequence[str]) -> bool:
    """Whether the removal of the one-off ``container``, by its ID, answered that ID. A runner on the Docker step gate retires the name first (rule G2)."""
    stepped = _stepped(registry, via)
    if stepped is None:
        return _reply(registry, ("rm", "--volumes", container), timeout, via) == container
    try:
        registry.retire(entry)
        done = docker_gate.gate(stepped, __name__).destroy(entry, "remove", timeout=timeout, identity=container)
    except (*run_registry.NO_ANSWER, run_registry.RegistryWriteError):
        return False
    return done.returncode == 0 and not done.stderr and whole_line(done.stdout) == container


def one_off(
    registry: run_registry.Registry, entry: run_registry.Entry, words: Sequence[str], *, timeout: float, stdin: str | None = None, via: Sequence[str] = ()
) -> Engine:
    """Run the one-off container of ``entry`` (``docker <words>``, a ``run --rm`` under the entry's name and label), here or with ``via`` on the live host,
    and settle its entry only from the engine's own state of that container (rule G2). A command that the one validator refuses (``_one_off_words``,
    rule G3) raises ``GateRefused`` before anything is listed, marked or run.

    The volumes before the run's first local one-off are listed (a listing that fails launches nothing). The create goes through the one shared launch
    (``admitted_launch.launched_one_off``): only under a name that a read showed free (else ``NameTaken``, with nothing sent), marked once its process is
    admitted to start. The gate creates the container (its whole ID, one line, is the engine's answer), starts it attached (its output is the one-off's), reads
    its state by that ID and removes it. The one-off counts only when that state shows exactly that container, under the entry's name and label, exited with
    exit 0: then the entry is the run's. Exited otherwise and removed, the run made nothing that remains. After no answer, a container with the exact name and
    label is proved the run's (``Cleaner.prove``), so its teardown removes it. Gives back the command's result, with the exit that the engine showed;
    ``LOST_EXIT`` when no state was read, ``NOT_LAUNCHED`` when the volumes could not be listed."""
    registry.require(entry)
    if entry.kind != "container":
        raise ValueError("only a container is launched as a one-off")
    argv = tuple(words)
    created = _one_off_words(argv, entry, stdin is not None)
    if created is None:
        raise GateRefused(REFUSED_TEXT)
    docker = _docker(registry, timeout, via)
    if not via and not admitted_launch.volumes_listed(registry, docker):
        _settle(lambda: registry.end_creation(entry, run_registry.NOT_LAUNCHED))
        return _issue(registry, Engine(run_registry.NOT_LAUNCHED, "", "", argv, _ISSUER))
    cleaner = run_registry.Cleaner(registry, docker)
    try:
        code, out, _ = admitted_launch.launched_one_off(
            registry, entry, run_registry.replies_apart(docker), lambda: _created(registry, entry, created, timeout, via)
        )
    except run_registry.NO_ANSWER:
        code, out = run_registry.LOST_EXIT, ""
    container = whole_line(out) if code == 0 else ""
    if HEAD.fullmatch(container) is None:
        held = _labelled(cleaner, entry)
        if held is True:
            cleaner.prove(entry)
        elif held is None and code != 0 and _engine_answered(code, via):
            _settle(lambda: registry.end_creation(entry, code))
        return _issue(registry, Engine(code if code != 0 and _engine_answered(code, via) else run_registry.LOST_EXIT, "", "", argv, _ISSUER))
    try:
        _, out, err = _attached(registry, entry, container, stdin, timeout, via)
    except run_registry.NO_ANSWER:
        out, err = "", ""
    shown = _exit_shown(registry, container, entry, timeout, via)
    if shown is None:
        cleaner.prove(entry)
        return _issue(registry, Engine(run_registry.LOST_EXIT, out, err, argv, _ISSUER))
    removed = _removed(registry, entry, container, timeout, via)
    if shown == 0:
        _settle(lambda: registry.created(entry))
    elif removed:
        _settle(lambda: registry.end_creation(entry, shown))
    else:
        cleaner.prove(entry)
    return _issue(registry, Engine(shown, out, err, argv, _ISSUER))


def _labelled(cleaner: run_registry.Cleaner, entry: run_registry.Entry) -> bool | None:
    try:
        return cleaner.labelled(entry)
    except run_registry.NO_ANSWER:
        return False


def _listed_container(listing: Sequence[str], timeout: float, via: Sequence[str]) -> str | None:
    """The one whole container ID that the listing ``docker <listing>`` gives as its one whole line, else None."""
    found = _reply(None, listing, timeout, via)
    return found if HEAD.fullmatch(found) else None


def recreate(words: Sequence[str], listing: Sequence[str], setting: str, *, project: str, service: str, timeout: float, via: Sequence[str] = ()) -> str | None:
    """Run the recreate ``docker <words>`` of the Compose ``service`` of ``project`` and give back the ID of the container that it made, only when the gate's
    reads show its effect (rule G2): the listing ``docker <listing>`` gives one whole container ID right before and right after it, the two differ, the
    recreate exited 0 and the engine's environment of the new container, read by its ID, names that ID, the project and the service (rule G4) and holds
    ``setting`` (``NAME=value``) once and no other value of that name. Else None."""
    labels = service_labels(project, service)
    before = _listed_container(listing, timeout, via)
    if before is None:
        return None
    try:
        code, _, _ = _ran(None, tuple(words), None, timeout, via)
    except run_registry.NO_ANSWER:
        return None
    after = _listed_container(listing, timeout, via)
    if code != 0 or after is None or after == before:
        return None
    found = strict_document(_reply(None, ("inspect", "--format", ENVIRONMENT_FORMAT, after), timeout, via))
    if not identified(found, {"Id": after}, labels) or not isinstance(found, dict) or not isinstance(found.get("Env"), list):
        return None
    name = setting.partition("=")[0] + "="
    named = [item for item in found["Env"] if isinstance(item, str) and item.startswith(name)]
    return after if named == [setting] else None


def _started(
    registry: run_registry.Registry, container: str, labels: Mapping[str, str], timeout: float, via: Sequence[str]
) -> tuple[tuple[str, str], bool] | None:
    """The start time (to the nanosecond, comparable) and whether it runs, of exactly ``container`` with ``labels`` (its Compose project and service, rule
    G4), from one whole line of the engine's state."""
    found = strict_document(_reply(registry, ("inspect", "--format", STATE_FORMAT, container), timeout, via))
    if not identified(found, {"Id": container}, labels) or not isinstance(found, dict) or not isinstance(found.get("Running"), bool):
        return None
    started = STARTED_AT.fullmatch(found.get("StartedAt") or "") if isinstance(found.get("StartedAt"), str) else None
    if started is None:
        return None
    return (started.group(1), (started.group(2) or "").ljust(9, "0")), found["Running"]


def restart(registry: run_registry.Registry, container: str, *, project: str, service: str, timeout: float, via: Sequence[str] = ()) -> Restarted:
    """Restart the container ``container`` (its whole ID; ``GateRefused`` else) of the Compose ``service`` of ``project``, here or with ``via`` on the live
    host, and give back the gate's proof of it (rule G2): it passes only when the restart exits 0 and the gate's reads of the engine's state of that ID,
    right before and right after it, name that ID, the project and the service (rule G4) and show it running after with a later start. A run on the Docker
    step gate sends the restart of its own container through it (``docker_gate.Gate.restart``). When the read
    before it does not, nothing is sent and the proof says so (``sent``)."""
    if HEAD.fullmatch(container) is None:
        raise GateRefused(REFUSED_TEXT)
    labels = service_labels(project, service)
    before = _started(registry, container, labels, timeout, via)
    if before is None:
        return _issue(registry, Restarted(container, run_registry.NOT_LAUNCHED, False, _ISSUER, sent=False))
    try:
        stepped = _stepped(registry, via)
        if stepped is not None:
            code = docker_gate.gate(stepped, __name__).restart(project, service, container, timeout=timeout).returncode
        else:
            code, _, _ = _ran(registry, ("restart", container), None, timeout, via)
    except run_registry.NO_ANSWER:
        code = run_registry.LOST_EXIT
    after = _started(registry, container, labels, timeout, via)
    effect = after is not None and after[1] and after[0] > before[0]
    return _issue(registry, Restarted(container, code, bool(effect), _ISSUER))


VOLUME_MOUNT = "/w"


def volume_owner(registry: run_registry.Registry, entry: run_registry.Entry, volume: str, image: str, owner: str, *, timeout: float) -> Owner | None:
    """Read the owner of the root of the run's volume ``volume`` with a one-off of ``image`` (``stat`` as root, the container of ``entry``) and give it as
    ``Owner`` only when the one-off exits 0 and its standard output, as the process wrote it, is exactly the one line ``owner`` (``uid:gid``) and its
    newline: a carriage return, a missing newline or another line gives None, as does anything else."""
    words: tuple[str, ...] = ("run", "--rm", "--name", entry.name, "--label", entry.label, "--user", "0:0", "--entrypoint", "stat")
    words += ("--volume", f"{volume}:{VOLUME_MOUNT}", image, "-c", "%u:%g", VOLUME_MOUNT)
    read = one_off(registry, entry, words, timeout=timeout)
    if read.code != 0 or read.out != f"{owner}\n":
        return None
    return _issue(registry, Owner(volume, owner, _ISSUER))


def merge(
    nessie: Nessie,
    registry: run_registry.Registry,
    proven: object,
    target: str,
    message: str,
    *,
    failed: Callable[[], object],
    confirmed: Callable[[Confirmed], object] | None = None,
    expected: str | None = None,
) -> Merged:
    """Merge the run's own branch at the head that the genuine ``proven`` holds into ``target``, asking Nessie for ``expected`` as the target's hash (by
    default the head that the read before the merge gives). Returns ``Confirmed`` after ``confirmed`` ran with it, or ``Pending`` after ``failed`` ran.

    One read right before the merge gives the target's actual head (rule S8, read once): a target that is not a branch of that name at a whole hash, or a
    failed read, makes no merge. The merge counts only when Nessie answers a whole hash other than that actual head, and one read right after it finds the
    target a branch of that name at exactly the answered hash. A source that is not genuine and owned with a whole head sends no merge. On a pending merge,
    one read of the source gives ``Pending.kept`` when it is still a branch at the merged head."""
    # Its source is an owned branch of the run, never a merge or a tag.
    if not isinstance(proven, Proven) or proven.kind != "BRANCH":
        failed()
        return Pending(target)
    try:
        source_hash = headed(proven, registry)
    except GateRefused:
        failed()
        return Pending(target)
    name = proven.name
    try:
        current = nessie.reference(target)
        if current.kind != "BRANCH" or current.name != target or HEAD.fullmatch(current.hash) is None:
            raise GateRefused(REFUSED_TEXT)
        merged = nessie.merge(name, target, expected or current.hash, message, source_hash=source_hash)
        after = nessie.reference(target)
    except GateRefused, NessieError, OSError, TimeoutExpired:
        return _pending(nessie, registry, target, name, source_hash, failed)
    moved = HEAD.fullmatch(merged) is not None and merged != current.hash
    if not moved or after.kind != "BRANCH" or after.name != target or after.hash != merged:
        return _pending(nessie, registry, target, name, source_hash, failed)
    result = _issue(registry, Confirmed(name, target, current.hash, merged, _ISSUER))
    if confirmed is not None:
        confirmed(result)
    return result


def _pending(nessie: Nessie, registry: run_registry.Registry, target: str, source: str, head: str, failed: Callable[[], object]) -> Pending:
    failed()
    found = _read(nessie, source)
    if found is None or found.kind != "BRANCH" or found.name != source or found.hash != head:
        return Pending(target)
    return Pending(target, _issue(registry, Kept(source, head, _ISSUER)))


def kept(registry: run_registry.Registry, results: Iterable[object]) -> list[Kept]:
    """The genuine kept branches of the run among pending merges: what the teardown may credit as kept."""
    return [item.kept for item in results if isinstance(item, Pending) and item.kept is not None and genuine(item.kept, registry)]


def refused_merge(nessie: Nessie, source: str, target: str, expected: str, message: str, source_hash: str) -> NessieError | None:
    """A merge that a planted case expects Nessie to refuse. Returns Nessie's error, or None when the merge was made. It proves nothing."""
    try:
        nessie.merge(source, target, expected, message, source_hash=source_hash)
    except NessieError as error:
        return error
    return None


def tag(nessie: Nessie, registry: run_registry.Registry, proof: object, name: str, from_name: str, entry: run_registry.Entry | None = None) -> Proven:
    """Make the tag ``name`` at the head that the genuine ``proof`` holds (``GateRefused`` else). Returns the tag owned at its head only when Nessie's answer
    is a tag of that name at exactly that head, else unproved. With ``entry``, an owned tag's head is recorded as the run's."""
    at = headed(proof, registry)
    made = nessie.create_tag(name, at, from_name)
    proven = _owned_proof(registry, name, at, "TAG") if made.kind == "TAG" and made.name == name and made.hash == at else Proven(State.UNPROVED, name)
    if entry is not None:
        own(registry, entry, proven)
    return proven


def _tag_command(run_id: str, value: str, folder: Path, trunk: str | None, nessie_uri: str) -> tuple[int, str, str]:
    arguments = ["-m", "scripts.stack.tags", "tag", "--run-id", run_id, "--hash", value, "--run-folder", str(folder), *(["--trunk", trunk] if trunk else [])]
    return launch([PYTHON, *arguments], cwd=ROOT, env={**os.environ, "NESSIE_URI": nessie_uri}, timeout=TAG_SECONDS)


def tag_run(nessie: Nessie, registry: run_registry.Registry, proof: object, run_id: str, folder: Path, trunk: str | None = None, *, nessie_uri: str) -> TagRun:
    """Run the tag command of ``scripts/stack/tags.py`` for ``run_id`` at the head of the genuine confirmed merge ``proof``, against the Nessie at
    ``nessie_uri``. ``GateRefused`` for anything else, an owned branch that was never merged too: the command does not run. ``TagRun.tag`` is owned only
    when the command exits 0 and one read after it finds the run's tag at the merged head: a failed command proves no tag, even one already there."""
    if not isinstance(proof, Confirmed):
        raise GateRefused(REFUSED_TEXT)
    at = headed(proof, registry)
    code, out, err = _tag_command(run_id, at, folder, trunk, nessie_uri)
    name = f"run-{run_id}"
    found = _read(nessie, name)
    exact = code == 0 and found is not None and found.kind == "TAG" and found.name == name and found.hash == at
    return TagRun(code, out, err, _owned_proof(registry, name, at, "TAG") if exact else Proven(State.UNPROVED, name))


def refused_tag_run(run_id: str, value: str, folder: Path, trunk: str | None = None, *, nessie_uri: str) -> tuple[int, str, str]:
    """A run of the tag command that a planted case expects the command to refuse (another run's hash, an unknown or unmerged hash, a trunk that is not the
    default branch). Returns its exit code and both streams; the case passes only on the specific refusal. It proves nothing."""
    return _tag_command(run_id, value, folder, trunk, nessie_uri)


def remove(cleaner: run_registry.Cleaner, registry: run_registry.Registry, entry: run_registry.Entry) -> bool:
    """Remove a resource of the run through the shared cleaner, only when the registry holds the run's proof of it: a head that ``own`` recorded or a
    creation that the run proved. Returns whether it was removed."""
    if not registry.owns(entry):
        return False
    return cleaner.remove(entry)
