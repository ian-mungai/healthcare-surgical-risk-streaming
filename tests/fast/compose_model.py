"""The one-off of a Compose service as typed values, the command that the shared helper builds from them, and Compose's own resolved model of the files that
the command passes (rule M4.3, lead, Dec 8 2026).

Failure modes (written before the code), each with the rule that closes it.

1. Admission re-implements how Compose reads a free-form command, so the command that was checked and the command that is sent drift apart (an
   ``--env-file`` with ``COMPOSE_FILE`` makes Compose read another file; ``-vname:/x`` is a mount that no check sees). Closed: a runner passes no Compose
   or Docker word to a launch. It passes ``ComposeTarget``, ``OneOff`` and ``Mount`` values, each checked as it is made (no option, path or option value
   can stand where a name belongs), and ``one_off_words`` builds the command from them in one fixed order with every option before the service.
2. The model that admission reads is not the model that the send reads (other files, another environment). Closed: the model read (``model_words``) and the
   send (``one_off_words``) both start from ``compose_words``, one function of one ``ComposeTarget``, so they pass the same project folder, files, settings
   files, profiles and project name.
3. Admission covers a part of what Compose makes (a volume of a service that the command does not start, a ``--no-deps`` after the service). Closed: the
   model is what ``docker compose config <service>`` prints, which is the project that Compose loads for that service and the services that it waits for,
   with the networks and volumes that they use and no other (Compose v5.8.0 drops the rest unless ``--all-resources``). The command always holds
   ``--no-deps`` before the service.
4. A network or volume that exists with another configuration is recreated by Compose. Closed: ``config_hash`` is the hash that Compose v5.8.0 compares
   with the ``com.docker.compose.config-hash`` label of the live resource (``internal/confighash/hash.go``, ``pkg/compose/reconcile.go``), so a resource
   with a recorded hash that differs is refused before dispatch. A resource with no recorded hash is left as it is by Compose, and so by the admission.
5. A reply that is cut or has a number that JSON lacks, a key twice or text beside it is credited. Closed: ``parse_model`` takes one whole strict document.

Rule M4.4 (owner, Dec 9 2026, "B"), the sixth rejection of the free-form guard:

6. The send is checked by matching the words of a free-form command, so a wrapper, an option before ``compose``, ``docker-compose`` or a spacing variant gets
   past the match. Closed: the helper returns one frozen ``Built`` for each launch, the program and every word, and the guard accepts only a process equal to
   it (``Built.matches``). Nothing wraps it, prefixes it or adds a word, and no variant is matched.
7. Admission and send read different inputs: an inherited ``COMPOSE_PROFILES`` or ``COMPOSE_ENV_FILES``, another ``DOCKER_*`` variable, a ``.env`` file or an
   ``env_file`` that nobody named change what Compose loads. Closed: ``RunContext`` is the only source of a launch's environment (``PATH``, ``HOME``, the run's
   Docker target and the variables that the run declares), every ``Built`` of one target carries it, ``execute`` starts a ``Built`` with exactly it, and a
   project ``.env`` file or an ``env_file`` that ``ComposeTarget`` did not name is refused (``undeclared_inputs``).
"""

from __future__ import annotations

import hashlib
import json
import re
import shutil
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from dataclasses import field as default_field
from pathlib import Path
from typing import Any

from scripts.process import run_command
from scripts.stack.spark_slot import slot_options
from tests.fast import docker_gate, run_registry
from tests.fast.closed_reply import strict_document

# The launcher that the Docker step gate starts this module's commands with (``docker_gate.launcher_of``), named here so that its import is used.
__all__ = ["run_command"]

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,254}")
PROFILE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,254}|\*")
ENTRYPOINT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]{0,254}")
VARIABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,254}")
OWNER = re.compile(r"[0-9a-f]{32}")
FOLDER = re.compile(r"/[^\x00-\x1f]{1,1023}")
TARGET = re.compile(r"/[^\x00-\x1f:]{0,1023}")
KINDS = ("volume", "bind")
HASH_LABEL = "com.docker.compose.config-hash"
# The seconds that one read of the helper may take.
READ_SECONDS = 60.0


def checked(pattern: re.Pattern[str], value: str, what: str) -> str:
    if not isinstance(value, str) or pattern.fullmatch(value) is None:
        raise ValueError(f"{what} is not a plain value of its kind")
    return value


# Rule M4.4: the only source of a launch's environment, which is the run's one context (rule M4.2).
RunContext = run_registry.RunContext


@dataclass(frozen=True)
class ComposeTarget:
    """The Compose project that a launch reads and sends to: its project name, the folder of its files, the files and the settings files in that folder, the
    profiles and the run context that gives the environment. Nothing else selects what Compose reads, so the model read and the send agree."""

    project: str
    directory: str
    files: tuple[str, ...] = ("compose.yml",)
    env_files: tuple[str, ...] = ()
    profiles: tuple[str, ...] = ()
    context: RunContext = default_field(default_factory=lambda: run_registry.CONTEXT)

    def __post_init__(self) -> None:
        checked(NAME, self.project, "a project name")
        checked(FOLDER, self.directory, "the Compose folder")
        if not self.files:
            raise ValueError("a Compose project has a file")
        for name in (*self.files, *self.env_files):
            checked(NAME, name, "a file name of the Compose folder")
        for profile in self.profiles:
            checked(PROFILE, profile, "a profile")


@dataclass(frozen=True)
class Mount:
    """One mount of a one-off: a ``volume`` that the run registered (by its engine name) or a ``bind`` of a folder that the run made, at an absolute target."""

    kind: str
    source: str
    target: str
    read_only: bool = False

    def __post_init__(self) -> None:
        if self.kind not in KINDS:
            raise ValueError("a mount is a volume of the run or a folder of the run")
        checked(NAME if self.kind == "volume" else FOLDER, self.source, "a mount source")
        checked(TARGET, self.target, "a mount target")
        if not self.target:
            raise ValueError("a mount has a target")


@dataclass(frozen=True)
class OneOff:
    """A one-off of one Compose service in the one Spark slot: the service, the owner label of the launch, an entry point, environment values, whether the
    image is never pulled, the mounts, and the job's own words, which stand after the service where Compose reads them as the job's arguments."""

    service: str
    owner: str
    entrypoint: str | None = None
    environment: tuple[tuple[str, str], ...] = ()
    pull_never: bool = False
    mounts: tuple[Mount, ...] = ()
    arguments: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        checked(NAME, self.service, "a service")
        checked(OWNER, self.owner, "the owner label of a launch")
        if self.entrypoint is not None:
            checked(ENTRYPOINT, self.entrypoint, "an entry point")
        for name, value in self.environment:
            checked(VARIABLE, name, "an environment name")
            if not isinstance(value, str) or "\0" in value:
                raise ValueError("an environment value is text with no null")
        if any(not isinstance(word, str) or "\0" in word for word in self.arguments):
            raise ValueError("a job's words are text with no null")


@dataclass(frozen=True)
class Built:
    """One launch's command as the helper built it, frozen: the program and every word, the variables that the run declares and the closed environment, which
    holds them. The send executes exactly it, and the guard accepts a process only when it is equal to it (rule M4.4)."""

    words: tuple[str, ...]
    declared: tuple[tuple[str, str], ...]
    environment: tuple[tuple[str, str], ...]

    def matches(self, argv: object, env: object) -> bool:
        """Whether a process with the words ``argv`` and the environment ``env`` is this command as the Docker step gate starts it: the program, then
        ``--host`` with the environment's own ``DOCKER_HOST`` (``docker_gate.Gate.built``), then the same words (the program word may be the program that the
        built path resolves it to), and an environment of exactly the same variables and values. No variant of any word is equal."""
        if not isinstance(argv, (list, tuple)) or not argv or any(type(word) is not str for word in argv):
            return False
        if not isinstance(env, dict) or env != dict(self.environment):
            return False
        if tuple(argv[1:]) != ("--host", str(env.get("DOCKER_HOST")), *self.words[1:]):
            return False
        return bool(argv[0] == self.words[0] or argv[0] == shutil.which(self.words[0], path=env.get("PATH")))


def execute(built: Built, timeout: float = READ_SECONDS) -> tuple[int, str, str]:
    """Start ``built`` through the Docker step gate of the launch that this thread admits (``docker_gate.start_built``) and give its exit code, standard
    output and standard error: its words after the gate's ``--host`` of the run record, with exactly its environment and nothing inherited. Outside a launch
    there is no run record to start it from, and it is refused."""
    return docker_gate.start_built(built, timeout, __name__)


def compose_words(target: ComposeTarget) -> list[str]:
    """The words of ``docker`` that select the project's files, settings, profiles and name, in one fixed order, for every read and the send alike."""
    words = ["compose", "--project-directory", target.directory]
    for name in target.files:
        words += ["--file", f"{target.directory}/{name}"]
    for name in target.env_files:
        words += ["--env-file", f"{target.directory}/{name}"]
    for profile in target.profiles:
        words += ["--profile", profile]
    return [*words, "--project-name", target.project]


def built(target: ComposeTarget, *words: str) -> Built:
    """``docker`` and ``words``, frozen, with the closed environment of the target's run context."""
    return Built(("docker", *words), target.context.declared, target.context.environment())


def model_words(target: ComposeTarget, *services: str) -> Built:
    """The read of Compose's resolved model for ``services``: the project that Compose loads to run or start them, as JSON, with the service env files left
    as they are named (``--no-env-resolution``) so that admission sees each one."""
    if not services:
        raise ValueError("a model is read for at least one service")
    names = [checked(NAME, service, "a service") for service in services]
    return built(target, *compose_words(target), "config", "--format", "json", "--no-env-resolution", *names)


def services_words(target: ComposeTarget) -> Built:
    """The read of every service that the project declares, whatever its profile."""
    every = ComposeTarget(target.project, target.directory, target.files, target.env_files, ("*",), target.context)
    return built(target, *compose_words(every), "config", "--services")


# The columns of the listing of a project's containers: the service label that Compose gives each one.
SERVICE_FORMAT = '{{.Label "com.docker.compose.service"}}'


def containers_words(project: str) -> list[str]:
    """The listing of the services of every container of the project, in any state."""
    return ["ps", "--all", "--filter", f"label=com.docker.compose.project={checked(NAME, project, 'a project name')}", "--format", SERVICE_FORMAT]


def one_off_words(target: ComposeTarget, one_off: OneOff) -> Built:
    """The command of one one-off, built from typed values: every option before the service, in one fixed order, none that a value could choose."""
    words = [*compose_words(target), "run", "--no-TTY", "--no-deps"]
    if one_off.pull_never:
        words += ["--pull", "never"]
    for name, value in sorted(one_off.environment):
        words += ["--env", f"{name}={value}"]
    if one_off.entrypoint is not None:
        words += ["--entrypoint", one_off.entrypoint]
    words += slot_options(one_off.owner)
    for mount in one_off.mounts:
        words += ["--volume", f"{mount.source}:{mount.target}{':ro' if mount.read_only else ''}"]
    return built(target, *words, one_off.service, *one_off.arguments)


def up_words(target: ComposeTarget, services: Collection[str]) -> Built:
    """The command of one ``up`` of ``services`` (and the services that they wait for), detached, built from typed values."""
    if not services:
        raise ValueError("an up starts at least one service")
    return built(target, *compose_words(target), "up", "--detach", *(checked(NAME, service, "a service") for service in sorted(services)))


def undeclared_inputs(target: ComposeTarget, model: Mapping[str, Any]) -> str | None:
    """What Compose would read that the target did not name: a ``.env`` file in the project folder, or an ``env_file`` of a service of the model that is none of
    the target's settings files. ``None`` when there is none."""
    dot_env = Path(target.directory) / ".env"
    if dot_env.exists() or dot_env.is_symlink():
        return "a .env file of the project folder that the launch did not name"
    named = {f"{target.directory}/{name}" for name in target.env_files}
    for service in (model.get("services") or {}).values():
        declared = service.get("env_file") if isinstance(service, dict) else None
        if declared is None:
            continue
        if not isinstance(declared, list):
            return "an env_file of a service that is no list"
        for item in declared:
            path = item.get("path") if isinstance(item, dict) else item
            if not isinstance(path, str) or path not in named:
                return "an env_file of a service that the launch did not name"
    return None


@dataclass(frozen=True)
class Resource:
    """A network or volume of the model: its kind, its key, the name that Compose gives it, whether it is external and its declaration."""

    kind: str
    key: str
    name: str
    external: bool
    spec: Mapping[str, Any]


@dataclass(frozen=True)
class Model:
    """What Compose loaded for one service: the project's name, its services and its networks and volumes."""

    project: str
    services: frozenset[str]
    resources: tuple[Resource, ...]
    # What Compose would read that the target did not name (``undeclared_inputs``), or None.
    inputs: str | None = None
    # The effective name of each service's container, by service (``run_registry.effective_container``).
    containers: tuple[tuple[str, str], ...] = ()

    def managed(self) -> tuple[Resource, ...]:
        """The networks and volumes that Compose creates, checks or recreates: each that is not external."""
        return tuple(resource for resource in self.resources if not resource.external)


def resources_of(document: Mapping[str, Any], kind: str, section: str) -> list[Resource]:
    declared = document.get(section, {})
    if declared is None:
        declared = {}
    if not isinstance(declared, dict):
        raise ValueError("the model's networks and volumes are objects")
    found = []
    for key, spec in declared.items():
        if not isinstance(spec, dict) or not isinstance(spec.get("name"), str) or not spec["name"]:
            raise ValueError("each network and volume of the model has a name")
        external = spec.get("external", False)
        if not isinstance(external, bool):
            raise ValueError("a network or volume is external or it is not")
        found.append(Resource(kind, key, spec["name"], external, spec))
    return found


def parse_model(out: str, *, project: str, services: Collection[str], target: ComposeTarget | None = None) -> Model:
    """The model in one whole reply: it is one strict JSON object (no key twice, no number that JSON lacks, no text beside it), which a cut reply never is
    (Compose writes no line break after it, so none is asked for), it is the project ``project`` and it holds ``services``. Anything else is a
    ``ValueError``. With ``target``, ``Model.inputs`` says what Compose would read that the target did not name (``undeclared_inputs``)."""
    document = strict_document(out)
    if not isinstance(document, dict) or document.get("name") != project:
        raise ValueError("the model is not one whole document of the project")
    held = document.get("services")
    if not isinstance(held, dict) or not set(services) <= set(held):
        raise ValueError("the model does not hold the services")
    found = [*resources_of(document, "network", "networks"), *resources_of(document, "volume", "volumes")]
    containers = tuple(sorted((service, run_registry.effective_container(project, service, definition)) for service, definition in held.items()))
    return Model(project, frozenset(held), tuple(found), None if target is None else undeclared_inputs(target, document), containers)


# The fields that Compose hashes, in the order of its Go structs (compose-go v2.17.0 ``types.NetworkConfig``, ``IPAMConfig``, ``IPAMPool``, ``VolumeConfig``).
NETWORK_FIELDS = ("name", "driver", "driver_opts", "ipam", "external", "internal", "attachable", "labels", "enable_ipv4", "enable_ipv6")
VOLUME_FIELDS = ("name", "driver", "driver_opts", "external", "labels")
IPAM_FIELDS = ("driver", "config", "options")
POOL_FIELDS = ("subnet", "gateway", "ip_range", "aux_addresses")
# The fields whose Go type is a map (its keys are written in sorted order) and the pointer fields (kept when set, also when false).
MAPS = frozenset({"driver_opts", "labels", "options", "aux_addresses"})
POINTERS = frozenset({"enable_ipv4", "enable_ipv6"})


def ordered(spec: Mapping[str, Any], fields: Sequence[str]) -> dict[str, Any]:
    """The fields of ``spec`` that Go's ``encoding/json`` writes for a struct of these fields: in order, each with ``omitempty``."""
    found: dict[str, Any] = {}
    for field in fields:
        value = spec.get(field)
        if field in POINTERS:
            if value is not None:
                found[field] = value
        elif value not in (None, "", [], {}, False):
            found[field] = dict(sorted(value.items())) if field in MAPS else value
    return found


def go_text(value: object) -> str:
    """``encoding/json``'s compact text: no spaces, and ``<``, ``>``, ``&`` and the two line separators written as escapes."""
    text = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    for char, escape in (("<", "\\u003c"), (">", "\\u003e"), ("&", "\\u0026"), (" ", "\\u2028"), (" ", "\\u2029")):
        text = text.replace(char, escape)
    return text


def config_hash(resource: Resource) -> str:
    """The hash that Compose v5.8.0 records on a network or volume it creates and compares on the next command (``confighash.NetworkHash`` and
    ``VolumeHash``): the SHA-256 of the compact JSON of its declaration. A volume with no driver is hashed with the driver ``local``."""
    if resource.kind == "network":
        document = ordered(resource.spec, NETWORK_FIELDS)
        ipam = resource.spec.get("ipam") or {}
        pools = [ordered(pool, POOL_FIELDS) for pool in ipam.get("config") or []]
        document["ipam"] = ordered({**ipam, "config": pools}, IPAM_FIELDS)
        document = {field: document[field] for field in NETWORK_FIELDS if field in document}
    else:
        declared = {**resource.spec, "driver": resource.spec.get("driver") or "local"}
        document = ordered(declared, VOLUME_FIELDS)
    return hashlib.sha256(go_text(document).encode()).hexdigest()
