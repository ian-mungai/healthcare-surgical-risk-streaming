"""Start and stop a service group: Compose services by profile and Airbyte's workloads through k3s, behind the admission check.

The limits file (``compose/limits.yml``) is the one place that gives a service its group. A Compose service file carries the profile of its group, and a
fast test holds the two together. The always-on group (``supporting``) has no profile, so a plain ``docker compose up`` starts it and nothing else.

``up`` asks the admission check (``check_group`` of ``scripts.stack.admission``) with the services that run now, Compose and k3s together. A group that does
not fit waits and is admitted when memory frees, or fails at its deadline with one row, no figure. It then starts the group's services that do not run
through the guard of every Compose start (``scripts/stack/guard/compose_guard.py``, the deploy's own checks: Compose creates the containers without starting
them, and only containers whose mounts, environment and labels match the deploy's settings and files start), with ``--no-recreate`` so that a shared service is
never replaced, and waits until each reports healthy or its deadline passes. ``down`` stops the group's
services and leaves every other service running. In k3s it scales every workload of the group that wants a replica to zero, ready or not, and succeeds only
once a check within its deadline shows that each wants none and that none of their pods, or with the launcher no pod of a sync, runs or waits
(``scripts.stack.groups_k3s``). Both are safe to repeat: a group that is up is not started again, and a group that is down is not stopped again. A stop
that leaves Airbyte's workload launcher down then deletes Airbyte's finished and failed job pods, whose specifications hold values as plain text
(``scripts.stack.groups_k3s``); it does so also when the launcher was already down or the stop failed part way, and a refused or late deletion fails the
stop. A message holds the service's name and a closed list of fields of its state (state, health, exit code, out-of-memory flag, restarts), never a
container's own text, so no secret can reach it. A read of Docker counts only when it exited 0 with nothing on standard error, and a start waits for the
regular container of each service: a one-off container of Compose never stands for its service.

Where the request folders are set (``STACK_START_REQUESTS`` and ``STACK_START_RESULTS``, which the code location sets), the command starts and stops no
Compose service itself: it asks the host starter (``scripts/stack/start_requests.py``, ``scripts/stack/host_starter.py``) to run the guarded start or the
stop on the host, and waits for its result within the deadline, which is then ``STARTER_MARGIN_SECONDS`` longer (owner decision of Dec 5 2026: guarded
starts run on the host, not inside Dagster). The admission check, the wait for health, the read that confirms a stop and the k3s workloads stay here.

``up`` leaves AIStor out of its group unless the AIStor step recorded that it started the server (``aistor.state`` in the compose folder), because the
server needs its licence, which the deploy places only when the owner holds one. The admission check still counts AIStor's memory.
It also leaves out every service that uses the lake (``GATED_SERVICES``): only the connection playbook starts them, on its own check of the bucket. Those
services carry the Compose profile ``lake`` (``LAKE_PROFILE``), which only the deploy's profiles file turns on, after that playbook's check, so a plain
``docker compose up`` never selects them before it.
The command ``up`` refuses a group that holds AIStor or a service that uses the lake, and starts nothing, unless the compose folder holds the records of the
deploy: the AIStor step's ``aistor.state`` and, when that state records a start, the bucket check's ``aistor.bucket``. A state that records no start (AIStor
skipped without its licence) needs no bucket record: the group starts without AIStor and the services that use the lake. It makes no check of the bucket
itself, so the records are no permission to start a lake service; their absence means the deploy has not run its checks on this host.

``up`` refuses a Spark group (``batch_<workload>``) before Compose starts a container: the service starts no job by itself, and a stopped container of an older
version would restart its old job under ``--no-recreate``. A Spark job starts with ``scripts/stack/spark_run.py``, which holds the one Spark slot.

``down <group> --only <service>`` (repeatable) stops the named services of the group and no other: a caller names exactly the services that its own record
says that it started, so a read of what runs never adds a service to a stop (it may only refuse one). A name that is no service of the group is refused before
anything stops. The reply names the services that it stopped, the running ones of the group that it left alone (``left running``: a Compose container that is
running, paused or restarting, a k3s workload that wants or shows a replica) and those whose state it could not confirm (``state not confirmed``): it says that
nothing was running only when every service that it left alone was read and stopped.

``up <group> --runner`` is the start of a runner's run, which owns only what it starts itself: the start refuses (exit 3, nothing scaled) when any k3s
workload of the group already wants or shows a replica in either of its own two reads, whatever an earlier read of the caller showed. Every ``up`` reports on
standard error, before its last row, one warning row for each workload that it confirmed that it scaled up from zero (``groups_scaled_from_zero_*`` of
``scripts.results``) and one for each whose scale went out and could not be confirmed (``groups_scale_not_confirmed_*``), also when it ends in a refusal or a
failure, so a runner stops exactly the first and no other workload of the group, and names the second. A start's scale is confirmed only by the API's answer
that is the Scale of the workload with one replica and no replica shown in its status. A run whose reply is cut or lost has no last row, and a runner then
stops nothing of the start and names every workload of it. A ``down`` names in the same way each workload whose scale to zero it could not confirm
(``groups_stop_not_confirmed_*``).

``.venv/bin/python -m scripts.stack.groups up|down <group>`` runs from the repository or inside the Dagster image. The compose folder is
``--compose-directory``, ``STACK_COMPOSE_DIRECTORY`` or the repository's ``compose`` folder. Exit status: 0 done, 1 refused or failed, 3 a start refused
before it scaled any workload (it scaled nothing), 75 the group waits and the wait ended, 2 wrong usage. ``STACK_TEST_AVAILABLE_MIB`` and
``--available-mib`` are test inputs that replace the reading of the host's available memory, as ``scripts.stack.admission`` documents for its own test inputs.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import sys
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Protocol

from scripts.ingestion.closed import QuietParser
from scripts.ingestion.notice import FixedTextError, Refusal
from scripts.operator_output import keep_codes, operator_command, show, show_error
from scripts.process import TimeoutExpired, run_command, timeout_text
from scripts.project_config import ROOT
from scripts.stack.admission import (
    PROJECT_GROUPS,
    PROJECT_VARIABLE,
    SLOT_WAIT_ADVICE,
    SUPPORTING_GROUP,
    WAIT_FILE,
    AdmissionError,
    Decision,
    check_group,
    describe,
)
from scripts.stack.group_errors import FixedGroupError as FixedGroupError
from scripts.stack.group_errors import GroupError as GroupError
from scripts.stack.group_errors import StartRefused
from scripts.stack.guard.compose_guard import Refusal as GuardRefusal
from scripts.stack.guard.compose_guard import Request, refusal, start
from scripts.stack.job_workloads import SPARK_GROUPS
from scripts.stack.limits import SERVICE_NAME, Limits, LimitsError, load_limits, render_environment
from scripts.stack.start_requests import StarterClient, StarterError, client_from_environment, refused_text
from scripts.stack.yaml_text import YamlError, load_yaml

SPARK_REFUSAL = (
    "group-up never starts a Spark group, because its service starts no job and a stopped container of an older version would restart its old job. "
    "Start a job with python -m scripts.stack.spark_run <job> in the code location container"
)
ALWAYS_ON_GROUPS = frozenset({SUPPORTING_GROUP})
# The services that need AIStor's licence, and the record of the AIStor step in the compose folder (compose_stack_storage_services and
# compose_stack_aistor_state_file of ansible/group_vars/all.yml). A fast test holds both names to the group variables.
LICENSED_SERVICES = ("aistor",)
AISTOR_STATE_NAME = "aistor.state"
AISTOR_STARTED = "started"
# The services that use the lake: Trino, the replay, the orchestration services and the streaming job (ansible/group_vars/all.yml). Each starts only from the
# connection playbook, on a check of the bucket that the same run made. Group-up makes no such check, so it never starts them, whatever an earlier check left.
GATED_SERVICES = ("dagster_code_location", "dagster_daemon", "dagster_webserver", "replay", "spark_stream", "trino")
# The Compose profile of those services (compose_stack_lake_profile of ansible/group_vars/all.yml) and the record of the last bucket check
# (compose_stack_aistor_bucket_marker).
LAKE_PROFILE = "lake"
BUCKET_MARKER_NAME = "aistor.bucket"
# The exit status of a start that the scaler refused before it scaled any workload: its own word that nothing changed (a stale or cut read of the cluster
# cannot say it, and any other failure of a start may have scaled part of the group).
EXIT_START_REFUSED = 3
COMPOSE_DIRECTORY_VARIABLE = "STACK_COMPOSE_DIRECTORY"
AVAILABLE_VARIABLE = "STACK_TEST_AVAILABLE_MIB"
COMPOSE_LABEL = "com.docker.compose"
HOST_SETTINGS_FILE = "host.env"
# The digest settings of the project's three images (the five services that use them). They come from the rendered host settings file and from nothing else.
PROJECT_IMAGE_SETTINGS = frozenset({"IMAGE_DAGSTER", "IMAGE_REPLAY", "IMAGE_SPARK"})
COMPOSE_FILE = "compose.yml"
DOCKER_PROGRAM = "docker"
# The daemon that a group's start reaches when DOCKER_HOST names none: Docker's own default socket.
LOCAL_DAEMON = "unix:///var/run/docker.sock"
LIMITS_FILE_NAME = "limits.yml"
COMMAND_SECONDS = 60
STOP_SECONDS = 30
START_DEADLINE_SECONDS = 300
STOP_DEADLINE_SECONDS = 120
# The time that a request to the host starter may take beyond its step's own deadline: the starter's start and its pass over the ready folder.
STARTER_MARGIN_SECONDS = 60
POLL_SECONDS = 3
ADMISSION_POLL_SECONDS = 15
STATES = frozenset({"created", "running", "paused", "restarting", "removing", "exited", "dead"})
HEALTH = frozenset({"healthy", "unhealthy", "starting", "none"})
ALIVE_STATES = frozenset({"running", "restarting", "paused"})
INSPECT_FORMAT = (
    f'{{{{index .Config.Labels "{COMPOSE_LABEL}.service"}}}}|{{{{.State.Status}}}}'
    "|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}|{{.State.ExitCode}}|{{.State.OOMKilled}}|{{.RestartCount}}"
)
# The inspection of a listing: each row names the container's ID, project and one-off label before its state, so a row is bound to the ID that was listed and
# to the project and the kind of container that the listing asked for.
BOUND_INSPECT_FORMAT = (
    f'{{{{.Id}}}}|{{{{index .Config.Labels "{COMPOSE_LABEL}.project"}}}}|{{{{index .Config.Labels "{COMPOSE_LABEL}.oneoff"}}}}|{INSPECT_FORMAT}'
)
SMALL_NUMBER = re.compile(r"[0-9]{1,6}")
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")
Log = Callable[[str], None]


class SparkGroupRefused(GroupError):
    """``group-up`` was asked to start a Spark group, which it never does."""


class GuardRefused(GroupError, FixedTextError):
    """The start guard refused the group's start. The message is the guard's fixed text of the refusal (``REFUSALS`` of
    scripts/stack/guard/compose_guard.py), a row of the result table that names no path, setting, service or Compose's own output."""


class GroupWaits(GroupError, FixedTextError):
    """The group does not fit in the available memory, or waits for the one Spark slot, and the wait ended. Its text is ``GROUP_WAITS_ADVICE``, or
    ``SLOT_WAIT_ADVICE`` for the slot: the admission check's decision, with the group and its figures, is ``decision``; only the wait's code goes to a
    local file (lead rule E3), and nothing of the decision goes into the text that a command or Dagster shows."""

    def __init__(self, decision: Decision) -> None:
        super().__init__(SLOT_WAIT_ADVICE if decision.slot_holders else GROUP_WAITS_ADVICE)
        self.decision = decision


GROUP_WAITS_ADVICE = (
    "the group does not fit in the available memory and the wait for memory ended: stop a group that is not needed, or wait, and start it again"
)


class NoK3sControl(GroupError, FixedTextError):
    """The group holds k3s workloads and no k3s control is configured."""


class ReadinessRecordsMissing(GroupError, FixedTextError):
    """A group that holds AIStor or a service that uses the lake was refused because a record of the deploy is missing. The message names only the fixed
    file names of ``AISTOR_STATE_NAME`` and ``BUCKET_MARKER_NAME`` and the group's name from the limits file."""


class WorkloadControl(Protocol):
    """The control of a group's k3s workloads, which the Docker socket does not reach."""

    def running(self, workloads: Sequence[str]) -> frozenset[str]: ...

    def wanted(self, workloads: Sequence[str]) -> frozenset[str]: ...

    def observe(self, workloads: Sequence[str]) -> tuple[frozenset[str], frozenset[str]]: ...

    def start(
        self,
        workloads: Sequence[str],
        deadline_seconds: float,
        *,
        refuse_live: bool = False,
        scaled: list[str] | None = None,
        unconfirmed: list[str] | None = None,
    ) -> list[str]: ...

    def stop(self, workloads: Sequence[str], deadline_seconds: float, *, refused: list[str] | None = None) -> list[str]: ...

    def remove_finished_job_pods(self, workloads: Sequence[str], deadline_seconds: float) -> list[str]: ...


@dataclass(frozen=True)
class Group:
    name: str
    compose: tuple[str, ...]
    k3s: tuple[str, ...]


@dataclass(frozen=True)
class ServiceState:
    service: str
    state: str
    health: str
    exit_code: int
    oom_killed: bool
    restarts: int

    @property
    def ready(self) -> bool:
        return self.state == "running" and self.health in ("healthy", "none")


@dataclass(frozen=True)
class Settings:
    compose_directory: Path
    project: str
    host_env: Path | None = None
    available_mib: int | None = None
    k3s: WorkloadControl | None = field(default=None, compare=False)
    # The host starter that runs the starts and stops of Compose services, where the request folders are set (the code location).
    starter: StarterClient | None = field(default=None, compare=False)

    @property
    def limits_file(self) -> Path:
        return self.compose_directory / LIMITS_FILE_NAME


@dataclass(frozen=True)
class StartResult:
    group: str
    # The services that run after the start and did not before it, and every k3s workload of ``scaled`` and ``unconfirmed``.
    started: tuple[str, ...]
    decision: Decision
    # The k3s workloads that the start confirmed that it scaled up from zero, by its own reads and the API's answers (``WorkloadControl.start``), in name
    # order, and those whose scale it could not confirm.
    scaled: tuple[str, ...] = ()
    unconfirmed: tuple[str, ...] = ()


def no_log(message: str) -> None:
    del message


def profile_of(group: str) -> str | None:
    """The Compose profile of a group, or None for a group that is always on."""
    return None if group in ALWAYS_ON_GROUPS else group


def groups_of(limits: Limits) -> dict[str, Group]:
    names = sorted({entry.group for entry in limits.services.values()})
    return {
        name: Group(
            name,
            tuple(sorted(service for service, entry in limits.services.items() if entry.group == name and entry.runtime == "compose")),
            tuple(sorted(service for service, entry in limits.services.items() if entry.group == name and entry.runtime == "k3s")),
        )
        for name in names
    }


def find_group(limits: Limits, name: str) -> Group:
    if not SERVICE_NAME.fullmatch(name):
        raise FixedGroupError("the group name is not valid: it must be lower case letters, digits and underscores, starting with a letter")
    found = groups_of(limits)
    if name not in found:
        raise FixedGroupError(f"unknown group: the groups of this project are {', '.join(PROJECT_GROUPS)}")
    return found[name]


def check_stoppable(group: str) -> None:
    if group in ALWAYS_ON_GROUPS:
        raise FixedGroupError(f"a group that is always on is never stopped by a group command; the always-on groups are: {', '.join(sorted(ALWAYS_ON_GROUPS))}")


def compose_arguments(settings: Settings, group: str, *tail: str) -> list[str]:
    """The ``docker`` arguments of a Compose command: the project and its files named, the group's profile enabled when it has one, then ``tail``."""
    directory = settings.compose_directory
    profile = profile_of(group)
    return [
        "compose",
        "--project-directory",
        str(directory),
        "--file",
        str(directory / COMPOSE_FILE),
        "--project-name",
        settings.project,
        *(["--env-file", str(settings.host_env)] if settings.host_env is not None else []),
        *(["--profile", profile] if profile is not None else []),
        *tail,
    ]


def stop_arguments(settings: Settings, group: str, names: Sequence[str]) -> list[str]:
    """The command that stops the named services of a group, with a time for each to stop by itself."""
    return compose_arguments(settings, group, "stop", "--timeout", str(STOP_SECONDS), *names)


def project_name(compose_directory: Path) -> str:
    try:
        document = load_yaml((compose_directory / COMPOSE_FILE).read_text())
    except (OSError, YamlError) as error:
        raise FixedGroupError(f"cannot read the project name from {COMPOSE_FILE} in the compose folder: it is missing, unreadable or not YAML") from error
    name = document.get("name") if isinstance(document, dict) else None
    if not isinstance(name, str) or not SERVICE_NAME.fullmatch(name):
        raise FixedGroupError(f"{COMPOSE_FILE} gives no valid project name")
    return name


def whole_number(text: str) -> int:
    if not re.fullmatch(r"[0-9]+", text):
        raise FixedGroupError("a memory figure must be a whole number")
    return int(text)


def settings_from_environment(
    compose_directory: Path | None = None, project: str | None = None, available_mib: int | None = None, k3s: WorkloadControl | None = None
) -> Settings:
    """The settings from the arguments, then the environment, then the repository's compose folder."""
    directory = compose_directory or Path(os.environ.get(COMPOSE_DIRECTORY_VARIABLE) or ROOT / "compose")
    host_env = directory / HOST_SETTINGS_FILE
    stated = os.environ.get(AVAILABLE_VARIABLE)
    try:
        starter = client_from_environment(os.environ)
    except ValueError as error:
        raise FixedGroupError(str(error)) from None
    return Settings(
        compose_directory=directory,
        project=project or os.environ.get(PROJECT_VARIABLE) or project_name(directory),
        host_env=host_env if host_env.is_file() else None,
        available_mib=available_mib if available_mib is not None else (whole_number(stated) if stated else None),
        k3s=k3s,
        starter=starter,
    )


def rendered_environment(settings: Settings, limits: Limits) -> dict[str, str]:
    """The environment of a Compose command: the memory limits from the limits file, then the process's own variables, which win. The digest settings of the
    project's images are the exception where the settings have a host settings file: a shell variable of one of those names would win over the rendered file,
    so none is passed. With no such file nothing is there to win over, and they pass: the code location's container has no file, because its environment is
    the host settings file (``env_file`` in compose/services/dagster_code_location.yml), and a job there starts a group with the pins of that environment."""
    kept_out = PROJECT_IMAGE_SETTINGS if settings.host_env is not None else frozenset[str]()
    limits_text = dict(line.split("=", 1) for line in render_environment(limits).splitlines())
    return limits_text | {name: value for name, value in os.environ.items() if name not in kept_out}


def docker(arguments: Sequence[str], *, timeout: float, label: str, env: Mapping[str, str] | None = None, read: bool = False) -> str:
    """The output of a docker command. A failure names the label and the exit status, never the command's arguments or its output. A ``read`` counts only
    when docker wrote nothing to standard error: a diagnostic there can say that the reply was cut, so it is an error that holds none of its text. With no
    time left (``timeout`` of 0 or less) nothing is run."""
    if timeout <= 0:
        raise FixedGroupError(f"{label}: {timeout_text('docker', 0)}: no time was left before the deadline")
    try:
        result = run_command("docker", arguments, timeout=timeout, env=env)
    except FileNotFoundError as error:
        raise FixedGroupError(f"{label}: docker is not installed or not on the path") from error
    except TimeoutExpired as error:
        raise GroupError(f"{label}: {timeout_text('docker', timeout)}").coded(Refusal.DOCKER_TIMED_OUT) from error
    if result.returncode != 0:
        raise GroupError(f"{label}: docker exited {result.returncode}").coded(Refusal.DOCKER_FAILED)
    if read and result.stderr.strip():
        raise FixedGroupError(f"{label}: docker wrote a diagnostic, so the reply is unreadable")
    return result.stdout


def parse_inspect(text: str) -> dict[str, ServiceState]:
    """The states in the output of ``docker inspect`` with ``INSPECT_FORMAT``, by service name. A row that is not whole (another number of fields, a blank row
    or a value outside its list or form) makes the whole read an error that names no value, so no service is ever left out of what a read shows.

    Several containers can carry one service name (the one-offs of ``docker compose run`` and the stopped containers of earlier runs). A container that is alive
    is never replaced by a stopped one, so a live job holds its service whatever order Docker lists them in."""
    found: dict[str, ServiceState] = {}
    for line in text.splitlines():
        parts = line.split("|")
        if len(parts) != 6:
            raise FixedGroupError("reading the containers: a row is not whole")
        service, state, health, exit_code, oom, restarts = parts
        if not SERVICE_NAME.fullmatch(service) or state not in STATES or health not in HEALTH or oom not in ("true", "false"):
            raise FixedGroupError("reading the containers: a row is not whole")
        if not SMALL_NUMBER.fullmatch(exit_code) or not SMALL_NUMBER.fullmatch(restarts):
            raise FixedGroupError("reading the containers: a row is not whole")
        if service in found and found[service].state in ALIVE_STATES and state not in ALIVE_STATES:
            continue
        found[service] = ServiceState(service, state, health, int(exit_code), oom == "true", int(restarts))
    return found


def describe_states(states: Iterable[ServiceState], missing: Sequence[str] = ()) -> str:
    """One line for the services: the name and the five fields of each state, and the names with no container."""
    parts = {
        state.service: (
            f"{state.service}: state {state.state}, health {state.health}, exit code {state.exit_code}, "
            f"out of memory {str(state.oom_killed).lower()}, restarts {state.restarts}"
        )
        for state in states
    }
    parts |= {name: f"{name}: no container" for name in missing}
    return "; ".join(parts[name] for name in sorted(parts))


def bound_rows(inspected: str, identifiers: Sequence[str], project: str, *, regular: bool) -> str:
    """The rows of state of an inspection of ``identifiers`` (``BOUND_INSPECT_FORMAT``), each bound to its request: it ends in a line break, holds one row
    for each listed ID in the order listed, and each row names that ID, the project ``project`` and, with ``regular``, the regular label of Compose (a
    one-off container answered to a request for regular ones is no answer). Anything else is an error that names no value."""
    lines = inspected.removesuffix("\n").split("\n")
    if not inspected.endswith("\n") or len(lines) != len(identifiers):
        raise FixedGroupError("reading the containers: the reply is not whole")
    rows: list[str] = []
    for line, identifier in zip(lines, identifiers, strict=True):
        parts = line.split("|", 3)
        if len(parts) != 4 or parts[0] != identifier:
            raise FixedGroupError("reading the containers: the reply is not whole")
        if parts[1] != project or parts[2] not in ("True", "False") or (regular and parts[2] != "False"):
            raise FixedGroupError("reading the containers: the reply is not of the request")
        rows.append(parts[3])
    return "".join(f"{row}\n" for row in rows)


def listed_ids(listed: str) -> list[str]:
    """The IDs of a ``docker ps --quiet --no-trunc`` listing, which counts only when it is whole: empty, or lines that each hold one whole ID, the last one
    ended by its line break (a reply cut after a whole ID has none), and no ID twice. Anything else is an error that names no value."""
    identifiers = listed.removesuffix("\n").split("\n") if listed else []
    if listed and not listed.endswith("\n") or not all(CONTAINER_ID.fullmatch(item) for item in identifiers) or len(set(identifiers)) != len(identifiers):
        raise FixedGroupError("listing the containers: the reply is not whole")
    return identifiers


def time_left(ends: float, label: str) -> float:
    """The seconds left until ``ends``, a time of ``time.monotonic``, or an error that names ``label`` once none is left, so no step starts after it."""
    left = ends - time.monotonic()
    if left <= 0:
        raise FixedGroupError(f"{label}: no time was left of the deadline")
    return left


def read_states(settings: Settings, timeout: float = COMMAND_SECONDS, *, regular: bool = False) -> dict[str, ServiceState]:
    """The state of every container of the project, by service name, or with ``regular`` of its regular containers only (a one-off container of Compose
    never stands for its service). Both reads together take at most ``timeout`` seconds. Each read must exit 0 with nothing on standard error (``docker``),
    the listing must be whole (``listed_ids``), and the inspection must hold one whole row for each listed container bound to it (``bound_rows``,
    ``parse_inspect``), or the read is an error: a state that is left out would make a service that runs look stopped."""
    started = time.monotonic()
    one_off = ["--filter", f"label={COMPOSE_LABEL}.oneoff=False"] if regular else []
    listed = docker(
        ["ps", "--all", "--quiet", "--no-trunc", "--filter", f"label={COMPOSE_LABEL}.project={settings.project}", *one_off],
        timeout=timeout,
        label="listing the containers",
        read=True,
    )
    identifiers = listed_ids(listed)
    if not identifiers:
        return {}
    left = timeout - (time.monotonic() - started)
    if left <= 0:
        raise GroupError(f"reading the containers: {timeout_text('docker', timeout)}").coded(Refusal.DOCKER_TIMED_OUT)
    inspected = docker(["inspect", "--format", BOUND_INSPECT_FORMAT, *identifiers], timeout=left, label="reading the containers", read=True)
    return parse_inspect(bound_rows(inspected, identifiers, settings.project, regular=regular))


def running_services(settings: Settings, limits: Limits, timeout: float = COMMAND_SECONDS) -> frozenset[str]:
    """The names of the services that are alive now: Compose services whose container runs, is paused or restarts (each holds its memory), and k3s workloads
    from the k3s control. The reads of the containers take at most ``timeout`` seconds."""
    names = {name for name, state in read_states(settings, timeout).items() if state.state in ALIVE_STATES}
    k3s = sorted(name for name, entry in limits.services.items() if entry.runtime == "k3s")
    if k3s and settings.k3s is not None:
        names |= settings.k3s.running(k3s)
    return frozenset(names)


def wanted_workloads(settings: Settings, limits: Limits) -> frozenset[str]:
    """The k3s workloads that want a replica now, ready or not."""
    k3s = sorted(name for name, entry in limits.services.items() if entry.runtime == "k3s")
    return settings.k3s.wanted(k3s) if k3s and settings.k3s is not None else frozenset()


def require_control(settings: Settings, group: Group) -> None:
    if group.k3s and settings.k3s is None:
        raise NoK3sControl("the group holds k3s workloads and no k3s control is configured")


def wanted_snapshot(settings: Settings, limits: Limits, group_name: str) -> frozenset[str]:
    """The list of ``wanted_workloads`` that a later stop of the group keeps. With no k3s control a group with k3s workloads gets ``NoK3sControl`` and no list,
    because an empty one would say that nothing wants a replica."""
    require_control(settings, find_group(limits, group_name))
    return wanted_workloads(settings, limits)


def wait_ready(settings: Settings, group: Group, deadline_seconds: float, log: Log, *, started: float | None = None) -> None:
    """Wait until the regular container of every Compose service of the group is running and healthy. At the deadline, or when a service has stopped, name
    each service that is not. The deadline runs from ``started``, a time of ``time.monotonic`` (the start of the operation that waits), or from now. Each
    read and each sleep gets the time that the deadline has left, none is sent once it has passed, and a read that shows them ready after it fails. A read
    that the deadline ends after a whole one is the end of the wait, not a failure of Docker."""
    started = time.monotonic() if started is None else started
    report: str | None = None
    while True:
        left = deadline_seconds - (time.monotonic() - started)
        if left <= 0:
            shown = report or "no read of the containers within it"
            raise GroupError(f"group {group.name}: not healthy after {deadline_seconds:g} seconds: {shown}").coded(Refusal.GROUP_NOT_HEALTHY)
        try:
            states = read_states(settings, min(left, COMMAND_SECONDS), regular=True)
        except GroupError as error:
            # This read had only the time that the wait had left, so its time-out is the end of the wait, which the last whole read explains.
            if left >= COMMAND_SECONDS or report is None or error.refusal_codes != (Refusal.DOCKER_TIMED_OUT,):
                raise
            raise GroupError(f"group {group.name}: not healthy after {deadline_seconds:g} seconds: {report}").coded(Refusal.GROUP_NOT_HEALTHY) from error
        waiting = [name for name in group.compose if name not in states or not states[name].ready]
        if not waiting:
            if time.monotonic() - started >= deadline_seconds:
                raise FixedGroupError("the group was ready only after its deadline")
            return
        stopped = [name for name in waiting if name in states and states[name].state in ("exited", "dead")]
        report = describe_states([states[name] for name in waiting if name in states], [name for name in waiting if name not in states])
        if stopped:
            raise GroupError(f"group {group.name}: a service stopped: {report}").coded(Refusal.GROUP_SERVICE_STOPPED)
        if time.monotonic() - started >= deadline_seconds:
            raise GroupError(f"group {group.name}: not healthy after {deadline_seconds:g} seconds: {report}").coded(Refusal.GROUP_NOT_HEALTHY)
        log(f"group {group.name}: waiting for {', '.join(waiting)}")
        pause = deadline_seconds - (time.monotonic() - started)
        if pause <= 0:
            raise GroupError(f"group {group.name}: not healthy after {deadline_seconds:g} seconds: {report}").coded(Refusal.GROUP_NOT_HEALTHY)
        time.sleep(min(POLL_SECONDS, pause))


def guarded_compose(arguments: list[str], data: str | None, seconds: float) -> tuple[int, str, str]:
    """Run a Docker or Compose command of the guard with an empty environment: the guard names the program by its path and the daemon by --host."""
    try:
        result = run_command(arguments[0], arguments[1:], timeout=seconds, env={}, input_text=data)
    except FileNotFoundError, TimeoutExpired:
        return 1, "", "the command did not run"
    return result.returncode, result.stdout, result.stderr


def start_request(settings: Settings, limits: Limits, group: Group, deadline_seconds: float) -> Request:
    """The guard's request for a group: its services and every dependency that Compose starts, none replaced, with the deploy's settings files."""
    return Request(
        step="group",
        compose_directory=settings.compose_directory,
        project=settings.project,
        docker=shutil.which(DOCKER_PROGRAM) or "",
        docker_host=os.environ.get("DOCKER_HOST") or LOCAL_DAEMON,
        limits_text=render_environment(limits),
        services=group.compose,
        start_seconds=deadline_seconds,
    )


def guarded_start(settings: Settings, limits: Limits, group: Group, deadline_seconds: float) -> None:
    """Start the group's Compose services on this machine through the guard, the same checks and start as the deploy's, unless every one already runs. A
    refusal of the guard raises its ``Refusal``. The host starter runs this for the code location. One deadline of ``deadline_seconds`` bounds the read and
    the guard's creates and start."""
    ends = time.monotonic() + deadline_seconds
    label = "starting the group"
    states = read_states(settings, min(time_left(ends, label), COMMAND_SECONDS), regular=True)
    if not all(name in states and states[name].state == "running" for name in group.compose):
        start(guarded_compose, start_request(settings, limits, group, time_left(ends, label)))


def starter_margin(settings: Settings) -> float:
    """What the deadline of a start or a stop gains where the host starter runs it: the starter's own start and its pass over the ready folder."""
    return STARTER_MARGIN_SECONDS if settings.starter is not None else 0


def ask_starter(starter: StarterClient, action: str, group: Group, services: Sequence[str], wait_seconds: float) -> None:
    """Have the host starter start ``services`` of the group, or stop the group but ``services``, wait at most ``wait_seconds`` for its result, and raise a
    fixed ``GroupError`` for each result but ``done``. A stop that the starter sent and could not confirm ends as one of this machine does."""
    try:
        code = starter.ask(action, group.name, services, wait_seconds)
    except StarterError as error:
        raise FixedGroupError(str(error)) from None
    if code == "done":
        return
    if code.startswith("guard_"):
        raise GuardRefused(str(refusal(code.removeprefix("guard_"))))
    if code == "spark_group":
        raise SparkGroupRefused(f"the group {group.name} is a Spark group: {SPARK_REFUSAL}")
    if code == "stop_not_confirmed":
        raise GroupError(f"group {group.name}: the host starter sent the stop and could not confirm it").coded(Refusal.GROUP_SERVICE_NOT_STOPPED)
    raise FixedGroupError(refused_text(code))


def start_compose(settings: Settings, limits: Limits, group: Group, deadline_seconds: float, log: Log) -> None:
    """Start the group's Compose services that do not run through the guard, here or through the host starter, and wait until each is ready. One deadline of
    ``deadline_seconds`` (and ``starter_margin``), fixed here, bounds the first read, the start and every readiness read: each gets only the time left."""
    if not group.compose:
        return
    started = time.monotonic()
    seconds = deadline_seconds + starter_margin(settings)
    if settings.starter is not None:
        ask_starter(settings.starter, "up", group, group.compose, time_left(started + seconds, "starting the group"))
    else:
        try:
            guarded_start(settings, limits, group, seconds)
        except GuardRefusal as error:
            raise GuardRefused(str(error)) from None
    wait_ready(settings, group, seconds, log, started=started)


def stop_compose(
    settings: Settings,
    limits: Limits,
    group: Group,
    keep: Collection[str],
    log: Log,
    *,
    deadline_seconds: float = STOP_DEADLINE_SECONDS,
    ends: float | None = None,
) -> tuple[str, ...]:
    """Stop the group's Compose services that are alive and not in ``keep``, here or through the host starter, and return their names. Nothing alive means
    nothing to do. One deadline, ``ends`` (a time of ``time.monotonic``, the end of the stop that calls this) or ``deadline_seconds`` (and
    ``starter_margin``) from now, bounds the read, the stop and the read-back: each gets only the time left. The read-back here confirms the stop also
    after the starter's own."""
    ends = time.monotonic() + deadline_seconds + starter_margin(settings) if ends is None else ends
    label = "stopping the group"
    states = read_states(settings, min(time_left(ends, label), COMMAND_SECONDS))
    alive = tuple(name for name in group.compose if name not in keep and name in states and states[name].state in ALIVE_STATES)
    if not alive:
        return ()
    if settings.starter is not None:
        ask_starter(settings.starter, "down", group, tuple(name for name in group.compose if name in keep), time_left(ends, label))
    else:
        docker(stop_arguments(settings, group.name, alive), timeout=time_left(ends, label), label=label, env=rendered_environment(settings, limits))
    after = read_states(settings, min(time_left(ends, label), COMMAND_SECONDS))
    left = [after[name] for name in alive if name in after and after[name].state in ALIVE_STATES]
    if left:
        raise GroupError(f"group {group.name}: a service did not stop: {describe_states(left)}").coded(Refusal.GROUP_SERVICE_NOT_STOPPED)
    log(f"group {group.name}: stopped {', '.join(alive)}")
    return alive


def admit(settings: Settings, limits: Limits, group: Group, wait_seconds: float, log: Log) -> Decision:
    """The decision of the admission check. A group that does not fit is asked again until it fits or ``wait_seconds`` have passed; no sleep runs past them."""
    started = time.monotonic()
    while True:
        decision = check_group(group.name, limits_path=settings.limits_file, available_mib=settings.available_mib, running=running_services(settings, limits))
        if decision.admitted:
            return decision
        if time.monotonic() - started >= wait_seconds:
            raise GroupWaits(decision)
        log("admission: the group waits for memory")
        pause = wait_seconds - (time.monotonic() - started)
        if pause <= 0:
            raise GroupWaits(decision)
        time.sleep(min(ADMISSION_POLL_SECONDS, pause))


def refuse_spark_group(group: Group) -> None:
    """Refuse a Spark group before Compose starts a container. A stopped container of an older version keeps its old entry point under ``up --no-recreate``
    and would start its old job, and the service starts no job by itself. A job starts with ``scripts/stack/spark_run.py``, which takes the slot."""
    if group.name in SPARK_GROUPS:
        raise SparkGroupRefused(f"the group {group.name} is a Spark group: {SPARK_REFUSAL}")


def aistor_started(settings: Settings) -> bool:
    """Whether the AIStor step recorded a start of the server. It records ``skipped`` when the host has no licence and removes the record when it fails."""
    try:
        return (settings.compose_directory / AISTOR_STATE_NAME).read_text().strip() == AISTOR_STARTED
    except OSError, UnicodeError:
        return False


def licensed_group(settings: Settings, group: Group, log: Log) -> Group:
    """The group without the services that need AIStor's licence, unless the AIStor step recorded a start. The same gate as the deploy's."""
    gated = [name for name in group.compose if name in LICENSED_SERVICES]
    if not gated or aistor_started(settings):
        return group
    log(f"group {group.name}: {', '.join(gated)} is left out, because {AISTOR_STATE_NAME} records no start: the deploy starts it with its licence")
    return replace(group, compose=tuple(name for name in group.compose if name not in gated))


def require_readiness_records(settings: Settings, group: Group) -> None:
    """Refuse a group that holds AIStor or a service that uses the lake unless the compose folder holds the records of the deploy, naming each missing one:
    ``aistor.state`` always, and ``aistor.bucket`` too when that state records a start. A state that records no start (``skipped`` without the licence)
    needs no bucket record: ``start_group`` then leaves AIStor and the services that use the lake out and starts the rest.

    Only ``group-up`` (``main``) asks this: the Dagster group resource starts groups from the compose folder of its image, which holds no record of the deploy,
    and ``start_group`` there leaves AIStor and the services that use the lake out as before."""
    if not any(name in GATED_SERVICES or name in LICENSED_SERVICES for name in group.compose):
        return
    folder = settings.compose_directory
    needed = (AISTOR_STATE_NAME, BUCKET_MARKER_NAME) if aistor_started(settings) or not (folder / AISTOR_STATE_NAME).is_file() else (AISTOR_STATE_NAME,)
    missing = [name for name in needed if not (folder / name).is_file()]
    if missing:
        raise ReadinessRecordsMissing(
            f"{' and '.join(missing)} {'is' if len(missing) == 1 else 'are'} missing from the compose folder, so the deploy has not "
            "checked AIStor and the bucket on this host: nothing was started. Run make host-up"
        )


def bucket_gated_group(group: Group, log: Log) -> Group:
    """The group without the services that use the lake. Only the connection playbook starts them, after its own check of the bucket."""
    gated = [name for name in group.compose if name in GATED_SERVICES]
    if not gated:
        return group
    log(f"group {group.name}: {', '.join(gated)} is left out, because group-up makes no check of the bucket: make host-up starts them after its check")
    return replace(group, compose=tuple(name for name in group.compose if name not in gated))


def start_group(
    settings: Settings,
    group_name: str,
    *,
    wait_seconds: float = 0,
    deadline_seconds: float = START_DEADLINE_SECONDS,
    log: Log = no_log,
    runner: bool = False,
    scaled: list[str] | None = None,
    unconfirmed: list[str] | None = None,
) -> StartResult:
    """Admit and start a group, and return the services that this call started and the k3s workloads that it confirmed that it scaled up from zero. A group
    that is up is not started again. With ``runner`` the start refuses (``StartRefused``) when a k3s workload of the group already wants or shows a replica.
    ``scaled`` and ``unconfirmed``, when given, are filled with the workloads that the start confirmed that it scaled and with those whose scale it could not
    confirm, also when it fails after its scale."""
    limits = load_limits(settings.limits_file)
    group = find_group(limits, group_name)
    refuse_spark_group(group)
    require_control(settings, group)
    group = bucket_gated_group(licensed_group(settings, group, log), log)
    before = running_services(settings, limits)
    decision = admit(settings, limits, group, wait_seconds, log)
    log(f"admission: {describe(decision)}")
    ends = time.monotonic() + deadline_seconds + starter_margin(settings)
    start_compose(settings, limits, group, deadline_seconds, log)
    brought_up: list[str] = scaled if scaled is not None else []
    unsure: list[str] = unconfirmed if unconfirmed is not None else []
    if group.k3s and settings.k3s is not None:
        settings.k3s.start(group.k3s, time_left(ends, "starting the group"), refuse_live=runner, scaled=brought_up, unconfirmed=unsure)
    # A read of the k3s workloads can be stale, before the start and after it, so no difference of two reads says what the start did to them: only its own
    # scales do, those that it confirmed and those that it could not confirm. The difference stands for the group's own Compose services alone.
    started = ((running_services(settings, limits) - before) & set(group.compose)) | set(brought_up) | set(unsure)
    return StartResult(group.name, tuple(sorted(started)), decision, tuple(sorted(brought_up)), tuple(sorted(unsure)))


def stop_group(
    settings: Settings,
    group_name: str,
    *,
    keep: Collection[str] = (),
    deadline_seconds: float = STOP_DEADLINE_SECONDS,
    log: Log = no_log,
    refused: list[str] | None = None,
) -> tuple[str, ...]:
    """Stop a group's services that are not in ``keep`` and return the names stopped. Every other service keeps running. One deadline of
    ``deadline_seconds``, fixed here, bounds the stop of Compose and of k3s: each step gets only the time left. The sweep of the ended job pods after it is an
    operation of its own (``stop_workloads``). ``refused``, when given, is filled with each k3s workload whose scale to zero did not succeed."""
    check_stoppable(group_name)
    limits = load_limits(settings.limits_file)
    group = find_group(limits, group_name)
    require_control(settings, group)
    ends = time.monotonic() + deadline_seconds + (starter_margin(settings) if group.compose else 0)
    stopped = list(stop_compose(settings, limits, group, keep, log, deadline_seconds=deadline_seconds, ends=ends))
    if group.k3s and settings.k3s is not None:
        workloads = tuple(name for name in group.k3s if name not in keep)
        stopped.extend(stop_workloads(settings.k3s, group.name, workloads, deadline_seconds, log, stop_seconds=ends - time.monotonic(), refused=refused))
    return tuple(stopped)


def left_running(settings: Settings, group: Group, left_alone: Collection[str]) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """The services of ``group`` among ``left_alone`` (those that a stop did not name) that run, as a read after the stop shows them, and those whose state
    the read could not confirm, each in name order: a Compose service is running while its container runs, is paused or restarts, a k3s workload while it
    wants or shows a replica. A read that fails, or a workload that the API's NotFound shows (it may be a stale reply), confirms nothing: the name is in
    the second list and never in neither."""
    compose = tuple(name for name in group.compose if name in left_alone)
    running: list[str] = []
    unconfirmed: list[str] = []
    if compose:
        try:
            states = read_states(settings)
        except GroupError:
            unconfirmed.extend(compose)
        else:
            running.extend(name for name in compose if name in states and states[name].state in ALIVE_STATES)
    k3s = tuple(name for name in group.k3s if name in left_alone)
    if k3s and settings.k3s is not None:
        live, unread = settings.k3s.observe(k3s)
        running.extend(live)
        unconfirmed.extend(unread)
    return tuple(sorted(running)), tuple(sorted(unconfirmed))


def stop_workloads(
    control: WorkloadControl,
    group: str,
    workloads: tuple[str, ...],
    deadline_seconds: float,
    log: Log,
    *,
    stop_seconds: float | None = None,
    refused: list[str] | None = None,
) -> list[str]:
    """Stop the workloads within ``stop_seconds`` (the time that the caller's stop has left, ``deadline_seconds`` when not given), then delete the job pods that
    ended within ``deadline_seconds`` of their own, and return the workloads that were scaled down (those that wanted a replica, ready or not). The control
    returns only once a check shows them stopped, also when none wanted a replica. A stop that fails part way, or that has no time left, is followed by the
    deletion all the same, and its failure is raised after it; a failure of the deletion then joins its message. ``refused`` is filled by the control
    with each workload whose scale to zero did not succeed."""
    stopped: list[str] = []
    failure: GroupError | None = None
    seconds = deadline_seconds if stop_seconds is None else stop_seconds
    try:
        if seconds <= 0:
            raise FixedGroupError("no time was left of the deadline of the stop for the group's k3s workloads")
        stopped = control.stop(workloads, seconds) if refused is None else control.stop(workloads, seconds, refused=refused)
        if refused:
            # A control that returns with a workload refused did not stop the group: the command that calls this never succeeds while one is.
            raise FixedGroupError("the scale to zero of a k3s workload of the group was not confirmed")
    except GroupError as error:
        failure = error
    try:
        removed = control.remove_finished_job_pods(workloads, deadline_seconds)
    except GroupError as error:
        if failure is None:
            raise
        raise GroupError(f"{failure}; then the deletion of the finished job pods failed: {error}").coded(Refusal.K3S_STOP_THEN_SWEEP_FAILED) from failure
    if removed:
        log(f"group {group}: deleted {len(removed)} finished job pods")
    if failure is not None:
        raise failure
    return stopped


def parser() -> argparse.ArgumentParser:
    command = QuietParser(prog="python -m scripts.stack.groups", description=__doc__.split("\n\n")[0] if __doc__ else None)
    command.add_argument("action", choices=("up", "down"))
    command.add_argument("group")
    command.add_argument("--compose-directory", type=Path, help="the compose folder, in place of STACK_COMPOSE_DIRECTORY or the repository's compose folder")
    command.add_argument("--project", help="the Compose project name, in place of COMPOSE_PROJECT_NAME or the name in compose.yml")
    command.add_argument("--available-mib", type=int, help="test input: the host's available memory in MiB, in place of the reading of /proc/meminfo")
    command.add_argument("--wait-seconds", type=float, default=0, help="how long a group that does not fit waits for memory (default 0: report and stop)")
    command.add_argument("--deadline-seconds", type=float, default=START_DEADLINE_SECONDS, help="how long the group's services have to become healthy")
    command.add_argument(
        "--runner",
        action="store_true",
        help="up only: a runner's start, which owns only what it starts itself: it refuses (exit 3, nothing scaled) when a k3s workload of the group already "
        "wants or shows a replica",
    )
    command.add_argument(
        "--only",
        action="append",
        default=None,
        metavar="SERVICE",
        help="down only, repeatable: a service of the group that this command stops, and no other (the services that the caller's own record says it started)",
    )
    return command


def checked_only(group: Group, names: Sequence[str]) -> frozenset[str]:
    """The services that a stop names, each a service of ``group``. A name that is none (a typo, a service of another group, or text that is no name) is
    refused and nothing is stopped: a list that dropped it would stop less than the caller meant, and one that took it would stop what it did not name. The
    refusal does not repeat the name."""
    members = set(group.compose) | set(group.k3s)
    if not all(name in members for name in names):
        raise FixedGroupError("a name given to --only is not a service of the group")
    return frozenset(names)


def say(message: str) -> None:
    sys.stdout.write(f"groups: {message}\n")


@operator_command
def main(argv: Sequence[str] | None = None) -> int:
    from scripts.stack.groups_k3s import control_from_environment  # the k3s control raises the shared GroupError, which this command catches

    command = parser()
    arguments = command.parse_args(argv)
    if arguments.only is not None and arguments.action != "down":
        command.error("--only goes with down only")
    if arguments.runner and arguments.action != "up":
        command.error("--runner goes with up only")
    scaled: list[str] = []
    not_confirmed: list[str] = []
    refused: list[str] = []
    # The lines of a start or a stop name the group, its services and the admission figures: ``operator_command`` holds them and shows them only after the
    # start or the stop succeeded, so a failure shows only its fixed advice (lead rules E3 and E7).
    try:
        settings = settings_from_environment(arguments.compose_directory, arguments.project, arguments.available_mib, control_from_environment(os.environ))
        if arguments.action == "up":
            require_readiness_records(settings, find_group(load_limits(settings.limits_file), arguments.group))
            result = start_group(
                settings,
                arguments.group,
                wait_seconds=arguments.wait_seconds,
                deadline_seconds=arguments.deadline_seconds,
                log=say,
                runner=arguments.runner,
                scaled=scaled,
                unconfirmed=not_confirmed,
            )
            say(f"group {result.group} is up" + (f": started {', '.join(result.started)}" if result.started else ": nothing to start"))
            return show("groups_up_started" if result.started else "groups_up_nothing_to_start")
        else:
            group = find_group(load_limits(settings.limits_file), arguments.group)
            only = checked_only(group, arguments.only) if arguments.only is not None else None
            members = frozenset(group.compose) | frozenset(group.k3s)
            left_alone = members - only if only is not None else frozenset()
            stopped = stop_group(settings, arguments.group, keep=left_alone, log=say, refused=refused)
            left, unconfirmed = left_running(settings, group, left_alone) if left_alone else ((), ())
            say(
                f"group {arguments.group} is down"
                + (f": stopped {', '.join(stopped)}" if stopped else ": nothing was stopped" if left or unconfirmed else ": nothing was running")
                + (f"; left running: {', '.join(left)}" if left else "")
                + (f"; state not confirmed: {', '.join(unconfirmed)}" if unconfirmed else "")
            )
            if left or unconfirmed:
                return show("groups_down_others_left")
            return show("groups_down_stopped" if stopped else "groups_down_nothing_running")
    except GroupWaits as error:
        row = "groups_waits_slot" if error.decision.slot_holders else "groups_waits_memory"
        keep_codes(WAIT_FILE, [row])
        return show(row)
    except SparkGroupRefused:
        return show("groups_refused_group_up_never_starts")
    except StartRefused as error:
        # The row of the refusal has its own status: the start scaled nothing.
        return show_error(error)
    except (GroupError, AdmissionError, LimitsError) as error:
        show_error(error)
        return 1
    finally:
        # Every end of the command, also a refusal, a failure and an error that leaves it: the workloads that the start confirmed that it scaled up from
        # zero, those whose scale it could not confirm and those that the stop could not confirm at zero, each as its warning row.
        for name in sorted(scaled):
            show(f"groups_scaled_from_zero_{name}")
        for name in sorted(not_confirmed):
            show(f"groups_scale_not_confirmed_{name}")
        for name in sorted(refused):
            show(f"groups_stop_not_confirmed_{name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
