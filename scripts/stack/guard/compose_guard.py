"""The one guard of every Compose start. The deploy's start module (``ansible/roles/compose_stack/library/compose_start.py``, which Ansible hands this
file as ``ansible.module_utils.compose_guard``) and the group command (``scripts/stack/groups.py``, run on the host by ``make group-up`` and by the host
starter, ``scripts/stack/host_starter.py``, for the code location's requests) start services only through ``start``. It always runs on the host, so it
reads the host's own files.

The guard checks what Docker created, not the Compose inputs (owner decision of Dec 5 2026). ``start`` does every step in one call:

1. Hold the request to known values: an absolute docker program, a ``unix://`` daemon address and plain project and service names (none starts with ``-``).
2. Read the settings sources: host.env is a regular file (no link) of ``NAME=value`` lines in printable ASCII with no space, quote, ``$``, backslash or
   ``#``, split by line feeds alone; limits.env is exactly the render of the limits file; caddy/host.env and heavy.env, when they exist, are held to the
   same form. Their lines are the settings pairs that a container's environment may hold.
3. Compose renders the model with an empty environment (the program by its absolute path, the daemon by ``--host``, the project by
   ``--project-directory``, ``--file``, ``--env-file`` and ``--project-name``) and reads its own selection of the request from those bytes: the named
   services and every dependency that Compose would start.
4. Trial project (owner decision of Dec 5 2026 13:43 PST: a refused deploy never removes a running service's container). Compose creates the selected
   services WITHOUT starting them in the trial project ``<project>-guardtrial`` (``TRIAL_SUFFIX``) from the same model, in which only the names of the
   project's own networks and volumes become ``<trial>_<key>`` (external ones keep their names) and every volume mount gets ``nocopy`` so that the create
   copies no image data into a volume (``trial_model``). Container names are Compose's own per project and no service sets one; ports are bound only at
   start, so the created containers take none. The trial containers get the checks of step 6; then the containers, networks and volumes that this call
   created in the trial project are removed by their IDs and names, also on a refusal or any error (``check_trial``, ``clean_trial``). The trial's
   create replaces nothing (``--no-recreate``): leftovers of an earlier call are kept, and one of a selected service refuses (``create``), because its
   container would not be the one that this call's model gives. Any problem refuses before the real project is touched, so its running containers stay
   as they are.
5. Compose creates the selected services' containers from the same bytes WITHOUT starting them (``up --no-start``, with ``--`` before the service names).
   The project's container IDs are listed before and after: the new ones are the containers this call created.
6. Every container of the selected services is read with one ``docker inspect`` (the whole reply: exit 0, empty standard error, one object per ID), and
   their images and volumes with one ``docker image inspect`` and one ``docker volume inspect`` each. A container passes only when:
   a. every mount has a source that exists on the host with its expected kind: a bind source is no link and lies under an allowed root (``ROOTS``,
      named by host.env settings, the Compose folder for config files, or one of the host paths of ``Request.host_paths``) with that root's kind, or is
      the one folder of the secrets folder that a service mounts whole (``RECORD_FOLDER``); a
      secret file is a regular file with mode 0400 of the service's user; a volume is a local volume of this project, plain or binding exactly the folder
      of one ``ACCESS_SETTINGS`` setting; ``volumes_from`` and every other mount type refuse;
   b. its environment holds only pairs of the settings sources, of the image's own ``Config.Env`` (read by the image's exact ID) and of the service's own
      ``environment`` in the one file (the root Compose file or a file directly in ``services``) that defines the service, with its ``${NAME}`` forms
      filled from host.env and limits.env alone (``expected_environment``);
   c. its labels name this project, the service and no one-off, and every other label is Compose's own (``com.docker.compose.``) or the image's.
   The checks of one container run in this order (labels, volumes, bind mounts, environment) and the refusal names the first problem in that order
   (``CHECK_ORDER``) among all the containers. The facts of the host's files (kind, permission bits and owner) come from ``lstat`` on this machine
   (``local_facts``), one read for each path.
   A reply that leaves out a field that these checks read, or that does not hold each container this call created under a selected service, refuses
   (``read``): a missing field would skip its check.
7. Only when every container passes are those services started (``start``, with ``--`` before the names). On any refusal or other error from the create on,
   a client that raised and a stop signal too, the containers that this call created are removed by their IDs, and only those, in both projects. Stop
   signals are held until a removal ends; one that cannot be done is the ``removal`` refusal.

The ``job`` step is a one-off job's start (owner decision of Dec 8 2026, Q9; ``scripts/stack/host_starter.py``). It names one service, created with no
service it depends on. A container of that service that the real project holds already, in any state, refuses the start (``exists``): a job never replaces
or removes a container that it did not create. The real create keeps whatever exists (``--no-recreate --no-deps``) and must make exactly one container
(``create``). After the check, ``before_start`` gets its ID (it claims the Spark slot and writes the job's input; an error from it removes it), and then
exactly that ID is started with ``docker start``, which starts no other container and waits for none. The caller removes the container when the job ends.

A ``start`` that names no service and leaves services out refuses when none is left (``nothing_left``): Compose starts every service for an ``up`` that
names none. ``Request.start_seconds`` is one deadline for the creates and the start together: each gets only the time left, and none is sent after it.

Every refusal is a fixed message with a code (``Refusal.code``) that names no path, value, setting or service, and never Compose's or Docker's own
output. The guard reads the status of mounted files, never their content. It uses the standard library and PyYAML
only, so it runs on the host's Python, in the code location's image and on the controller.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import signal
import stat
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

try:
    import yaml

    HAS_YAML = True
except ImportError:
    HAS_YAML = False

# The files that the deploy writes in the Compose folder and whose lines a container's environment may hold: the host settings and the memory limits
# (render_environment.yml), Caddy's settings (caddy_host.yml) and the heavy-job figure (render_environment.yml). The first two must exist.
ENV_FILES = ("host.env", "limits.env", "caddy/host.env", "heavy.env")
REQUIRED_ENV_FILES = ("host.env", "limits.env")
ROOT_FILE = "compose.yml"
SERVICES_FOLDER = "services"
# The owner of the secret files of each service whose Compose file names no user and whose image runs as another user than root; the deploy hands the same
# table from compose_stack_secret_users (tests/fast/test_start_guard.py holds the two equal). Every other service's files are root's.
SECRET_USERS = {"grafana": "472:0"}
ROOT_OWNER = "0:0"
STEPS = ("start", "recreate", "group", "job")
READ_SECONDS = 60
COMPOSE_LABEL = "com.docker.compose."
# The allowed roots of bind sources, each named once by the host.env setting that holds it, with the kind of what it holds: ``secret`` (a regular file
# of mode 0400 of the service's user), ``file`` (a regular file); a ``/`` after the kind means the files under the folder the setting names, none means
# the setting names the file itself. The Compose folder holds the config files (``file/``).
ROOTS = {
    "SECRETS_DIR": "secret/",
    "OPENBAO_UNLOCK_KEY_FILE": "secret",
    "AISTOR_LICENCE_FILE": "secret",
    "AWS_CLIENT_CONFIG_FILE": "file",
}
# The folder of the secrets folder that the code location mounts whole: the AIStor step's record (compose_stack_aistor_container_state_file), which holds no
# secret. The folder is mounted, not its file, so a record that the step replaces is read as it is now.
RECORD_FOLDER = "aistor_state"
# The host.env settings that name the folders that the local bind volumes of the workloads bind (render_environment.yml).
ACCESS_SETTINGS = tuple(
    f"{name}_ACCESS_DIR"
    for name in ("RECORDS", "BRONZE", "SILVER", "GOLD", "MAINTENANCE", "STREAM", "ORCHESTRATOR", "TRINO", "REPLAY", "START_REQUESTS", "START_RESULTS")
)
# The host's own paths that tracked services bind, with their kinds: the two runtime sockets (alloy, dagster_code_location) and Tailscale's folder (caddy).
HOST_PATHS = {"/var/run/docker.sock": "socket", "/run/containerd/containerd.sock": "socket", "/var/run/tailscale": "folder"}
# The variable that Compose itself sets to the project's name while it interpolates.
COMPOSE_PROJECT_VARIABLE = "COMPOSE_PROJECT_NAME"

# One settings line: a plain name, then a value of printable ASCII other than space, quote, $, backslash and #.
SETTING = re.compile(rb"[A-Za-z_][A-Za-z0-9_]*=[!%&(-\[\]-_a-~]*")
PLAIN_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")
PROJECT_NAME = re.compile(r"[a-z0-9][a-z0-9_-]*")
DAEMON = re.compile(r"unix:///[A-Za-z0-9_./-]+")
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")
# A name or ID of a network or volume in a listing.
RESOURCE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
# The trial project of each start (owner decision of Dec 5 2026 13:43 PST): ``<project>-guardtrial``.
TRIAL_SUFFIX = "-guardtrial"
IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}")
# One reference of a Compose value: ``$$``, ``$NAME``, or ``${NAME}`` with an optional ``-``, ``:-``, ``?`` or ``:?`` and a text with no brace or $.
REFERENCE = re.compile(r"\$\$|\$([A-Za-z_][A-Za-z0-9_]*)|\$\{([A-Za-z_][A-Za-z0-9_]*)(?:(:?[-?])([^${}]*))?\}")


class Refusal(RuntimeError):
    """A fixed message of the guard, with its code."""

    def __init__(self, code: str, text: str) -> None:
        super().__init__(f"{text} (refusal {code})")
        self.code = code


def refusal(code: str) -> Refusal:
    return Refusal(code, MESSAGES[code])


MESSAGES = {
    "request": "The docker program is not an executable file named by an absolute path, the daemon is not a unix socket, or a name is not plain, so no"
    " service starts.",
    "settings": "A settings file that Compose or a container reads (host.env, limits.env, caddy/host.env or heavy.env) is missing, is a link, is not a"
    " regular file, holds a line that is not a plain NAME=value or differs from its render, so no service starts.",
    "no_yaml": "The host's Python has no YAML reader (PyYAML), so the start cannot read a service's own environment, and no service starts.",
    "render": "Compose refused to render the project or its reply is not the model it renders, so no service starts.",
    "interpolated": "The rendered model holds a $ that Compose would read as a setting, so no service starts.",
    "unknown": "A service to start is not in the Compose files, so no service starts.",
    "nothing_left": "Every service is left out of this start, and Compose starts every service for an up that names none, those left out too, so no"
    " service starts. Read the answer of the Compose command config --services on the host.",
    "create": "Compose did not create the containers, so no service starts.",
    "exists": "A container of the job's service exists already and this start did not create it, so no job starts; remove it by hand.",
    "read": "Docker's reply to a read of the containers, their images or their volumes is not whole, so no service starts.",
    "mount": "A created container mounts a source that is missing, is a link, lies outside the project's allowed roots, is not of its expected kind or is"
    " a secret file that is not for the service's user alone with mode 0400, so no service starts.",
    "volume": "A created container mounts a volume of another driver, of another project, with other options than a bind of a workload folder, or takes"
    " the mounts of another container, so no service starts.",
    "environment": "A created container holds an environment entry that is not a line of the deploy's settings files, of its image or of its service's"
    " own Compose file with values from host.env and limits.env, so no service starts.",
    "labels": "A created container is labelled for another project, service or one-off, or holds a label that is neither Compose's nor its image's, so"
    " no service starts.",
    "write": "The rendered Compose file could not be written or given its owner, so no service starts.",
    "docker": "The docker program or the program that clears its environment was not found, so no service starts.",
    "removal": "A created container that failed the check could not be removed; remove the project's created containers by hand. No service started.",
    "late": "The checks of the created containers took all of the start's time, so the containers of this start were removed and no service starts.",
    "start": "Compose exited with an error while it started the checked containers; its output is not shown, because it can hold a path.",
}

# The text of each refusal, as ``Refusal`` gives it: each is a row of the closed result table (scripts/results.py).
REFUSALS = {code: f"{text} (refusal {code})" for code, text in MESSAGES.items()}

# A fact of a host path is ``(kind, permission bits, uid, gid)`` from ``lstat``; a missing path has none. A path longer than ``MAX_LENGTH`` is not plain.
MAX_LENGTH = 4096
Fact = tuple[str, int, int, int]

# The codes of the created-container check in the order a refusal names them: of several containers' problems, the first of this order is named.
CHECK_ORDER = ("labels", "volume", "mount", "environment")

# Runs a Docker command (the program and its arguments) with an empty environment, the text on its standard input and a deadline in seconds, and
# returns its exit status, its standard output and its standard error.
Runner = Callable[[list[str], str | None, float], tuple[int, str, str]]


@dataclass(frozen=True)
class Request:
    """One start: ``step`` is ``start`` (the named services and their dependencies, or with none named every service of no profile but those of
    ``leave_out``), ``recreate`` (the named services alone, replaced), ``group`` (the named services and their dependencies, none replaced) or ``job``
    (the one named service alone, replaced, for a one-off job)."""

    step: str
    compose_directory: Path
    project: str
    docker: str
    docker_host: str
    limits_text: str
    services: tuple[str, ...] = ()
    leave_out: tuple[str, ...] = ()
    health_deadline_seconds: int = 60
    start_seconds: float = 900
    secret_users: Mapping[str, str] = field(default_factory=lambda: dict(SECRET_USERS))
    root_owner: str = ROOT_OWNER
    host_paths: Mapping[str, str] = field(default_factory=lambda: dict(HOST_PATHS))


@dataclass(frozen=True)
class Sources:
    """What a created container may hold: the settings pairs, host.env's settings and the settings that Compose's interpolation reads."""

    pairs: frozenset[str]
    host: Mapping[str, str]
    interpolation: Mapping[str, str]


def regular(path: Path) -> os.stat_result | None:
    """The status of ``path`` when it is a regular file and no link, else None."""
    try:
        status = path.lstat()
    except OSError:
        return None
    return status if stat.S_ISREG(status.st_mode) else None


def status_of(path: Path) -> os.stat_result | None:
    try:
        return path.lstat()
    except OSError:
        return None


def settings_file(path: Path) -> list[str]:
    """The lines of a settings file: every line is empty or a plain ``NAME=value`` and lines end with a line feed alone."""
    if regular(path) is None:
        raise refusal("settings")
    try:
        data = path.read_bytes()
    except OSError:
        raise refusal("settings") from None
    lines = data.split(b"\n")
    if not all(line == b"" or SETTING.fullmatch(line) for line in lines):
        raise refusal("settings")
    return [line.decode("ascii") for line in lines if line]


def host_settings(path: Path) -> dict[str, str]:
    """The settings of host.env. The last line of a name wins, as in Compose."""
    return dict(line.split("=", 1) for line in settings_file(path))


def check_request(request: Request) -> None:
    if not HAS_YAML:
        raise refusal("no_yaml")
    if request.step not in STEPS or not PROJECT_NAME.fullmatch(request.project):
        raise refusal("request")
    if request.step == "job" and len(request.services) != 1:
        raise refusal("request")
    if [name for name in (*request.services, *request.leave_out) if not PLAIN_NAME.fullmatch(name)]:
        raise refusal("request")
    program = Path(request.docker)
    if not program.is_absolute() or regular(program) is None or not os.access(program, os.X_OK) or not DAEMON.fullmatch(request.docker_host):
        raise refusal("request")


def read_sources(request: Request) -> Sources:
    """Step 2: the settings files, held to their form, and limits.env to its render."""
    directory = request.compose_directory
    pairs: set[str] = set()
    for name in ENV_FILES:
        path = directory / name
        if name not in REQUIRED_ENV_FILES and not os.path.lexists(path):
            continue
        pairs |= set(settings_file(path))
    try:
        same = (directory / "limits.env").read_bytes() == request.limits_text.encode()
    except OSError:
        same = False
    if not same:
        raise refusal("settings")
    host = host_settings(directory / "host.env")
    limits = dict(line.split("=", 1) for line in settings_file(directory / "limits.env"))
    return Sources(frozenset(pairs), host, {**limits, **host, COMPOSE_PROJECT_VARIABLE: request.project})


def compose_call(request: Request, *, resolved: bool) -> list[str]:
    """The start of a Compose command: the project's own files and settings, or with ``resolved`` the rendered model on standard input and no settings."""
    directory = request.compose_directory
    files = ["--file", "-", "--env-file", "/dev/null"] if resolved else ["--file", str(directory / ROOT_FILE)]
    settings = [] if resolved else ["--env-file", str(directory / "limits.env"), "--env-file", str(directory / "host.env")]
    return [
        request.docker,
        "--host",
        request.docker_host,
        "compose",
        "--project-directory",
        str(directory),
        *files,
        *settings,
        "--project-name",
        request.project,
    ]


def docker_call(request: Request, *words: str) -> list[str]:
    return [request.docker, "--host", request.docker_host, *words]


def answer(run: Runner, arguments: list[str], data: str | None, code: str, seconds: float = READ_SECONDS) -> str:
    """The standard output of a call that exits 0 with an empty standard error, else the refusal ``code``."""
    status, output, errors = run(arguments, data, seconds)
    if status != 0 or errors:
        raise refusal(code)
    return output


def parsed(text: str) -> dict[str, Any]:
    try:
        model = json.loads(text)
    except ValueError:
        raise refusal("render") from None
    if not isinstance(model, dict) or not isinstance(model.get("services"), dict):
        raise refusal("render")
    return model


def render(run: Runner, request: Request) -> tuple[str, dict[str, Any]]:
    """Step 3: Compose's render of every profile, with the settings files and an empty environment."""
    status, text, _ = run([*compose_call(request, resolved=False), "--profile", "*", "config", "--format", "json", "--no-env-resolution"], None, READ_SECONDS)
    if status != 0:
        raise refusal("render")
    model = parsed(text)
    if "$" in text.replace("$$", ""):
        raise refusal("interpolated")
    if [name for name in model["services"] if not PLAIN_NAME.fullmatch(str(name))]:
        raise refusal("request")
    return text, model


def selection(run: Runner, request: Request, text: str, names: Sequence[str]) -> list[str]:
    """The services that Compose itself selects from the rendered model for ``names`` (every service of no profile when none is named)."""
    tail = ["--", *names] if names else []
    status, output, _ = run([*compose_call(request, resolved=True), "config", "--format", "json", "--no-env-resolution", *tail], text, READ_SECONDS)
    if status != 0:
        raise refusal("render")
    return sorted(parsed(output)["services"])


def container_ids(run: Runner, request: Request, service: str | None = None) -> list[str]:
    """The full IDs of the project's service containers (no one-off), in any state, of ``service`` alone when it is named."""
    output = answer(
        run,
        docker_call(
            request,
            "ps",
            "--all",
            "--no-trunc",
            "--quiet",
            "--filter",
            f"label={COMPOSE_LABEL}project={request.project}",
            "--filter",
            f"label={COMPOSE_LABEL}oneoff=False",
            *(["--filter", f"label={COMPOSE_LABEL}service={service}"] if service is not None else []),
        ),
        None,
        "read",
    )
    identifiers = output.split()
    if [identifier for identifier in identifiers if not CONTAINER_ID.fullmatch(identifier)]:
        raise refusal("read")
    return identifiers


def inspect(run: Runner, request: Request, kind: Sequence[str], names: Sequence[str], key: str) -> dict[str, dict[str, Any]]:
    """One whole ``inspect`` reply of ``names``: one object per name, by the name in ``key``."""
    if not names:
        return {}
    output = answer(run, docker_call(request, *kind, "--", *names), None, "read")
    try:
        reply = json.loads(output)
    except ValueError:
        raise refusal("read") from None
    if not isinstance(reply, list) or len(reply) != len(names) or not all(isinstance(item, dict) for item in reply):
        raise refusal("read")
    found = {str(item.get(key)): item for item in reply}
    if sorted(found) != sorted(names):
        raise refusal("read")
    return found


def owner_ids(owner: str) -> tuple[int, int | None]:
    parts = owner.split(":")
    try:
        return int(parts[0]), int(parts[1]) if len(parts) > 1 else None
    except ValueError:
        return -1, -1


def under(path: str, root: str) -> bool:
    return path != root and os.path.normpath(path).startswith(os.path.normpath(root).rstrip("/") + "/")


def bind_kind(source: str, request: Request, sources: Sources) -> str | None:
    """The kind that a bind source must have, by the allowed root that holds it, or None when no root holds it."""
    if source in request.host_paths:
        return request.host_paths[source]
    if under(source, str(request.compose_directory)):
        return "file"
    for setting, kind in ROOTS.items():
        root = sources.host.get(setting)
        if not root:
            continue
        if setting == "SECRETS_DIR" and source == os.path.join(root, RECORD_FOLDER):
            return "folder"
        if kind.endswith("/") and under(source, root):
            return kind[:-1]
        if not kind.endswith("/") and os.path.normpath(source) == os.path.normpath(root):
            return kind
    return None


def plain_path(path: str) -> bool:
    """Whether ``path`` is a plain absolute path: normalized, with no control character."""
    return (
        1 < len(path) <= MAX_LENGTH
        and path.startswith("/")
        and os.path.normpath(path) == path
        and not path.startswith("//")
        and all(" " <= character != "\x7f" for character in path)
    )


def local_facts(paths: Sequence[str]) -> dict[str, Fact | None]:
    """The facts of each path on this machine, by ``lstat`` alone: no content is read and no link is followed."""
    found: dict[str, Fact | None] = {}
    for path in paths:
        status = status_of(Path(path))
        if status is None:
            found[path] = None
            continue
        mode = status.st_mode
        kind = next((name for name, test in KIND_TESTS if test(mode)), "other")
        found[path] = (kind, stat.S_IMODE(mode), status.st_uid, status.st_gid)
    return found


KIND_TESTS: tuple[tuple[str, Callable[[int], bool]], ...] = (
    ("link", stat.S_ISLNK),
    ("file", stat.S_ISREG),
    ("folder", stat.S_ISDIR),
    ("socket", stat.S_ISSOCK),
)


def bind_problem(source: str, owner: str, request: Request, sources: Sources, facts: Mapping[str, Fact | None]) -> bool:
    if not plain_path(source):
        return True
    kind = bind_kind(source, request, sources)
    fact = facts.get(source)
    if kind is None or fact is None:
        return True
    found, mode, uid, gid = fact
    if kind in ("socket", "folder"):
        return found != kind
    if found != "file":
        return True
    if kind == "secret":
        owner_uid, owner_gid = owner_ids(owner)
        return mode != 0o400 or uid != owner_uid or (owner_gid is not None and gid != owner_gid)
    return False


def volume_problem(volume: dict[str, Any], request: Request, sources: Sources, facts: Mapping[str, Fact | None]) -> bool:
    """Whether a volume is not a local volume of this project, plain or binding exactly the folder of an ``ACCESS_SETTINGS`` setting."""
    if volume.get("Driver") != "local" or (volume.get("Labels") or {}).get(f"{COMPOSE_LABEL}project") != request.project:
        return True
    options = volume.get("Options") or {}
    if not options:
        return False
    device = options.get("device")
    if set(options) != {"type", "o", "device"} or options.get("type") != "none" or options.get("o") != "bind" or not isinstance(device, str):
        return True
    folders = {os.path.normpath(sources.host[name]) for name in ACCESS_SETTINGS if sources.host.get(name)}
    fact = facts.get(device)
    return device not in folders or fact is None or fact[0] != "folder"


def filled(text: str, settings: Mapping[str, str]) -> str:
    """A Compose value with each reference filled from ``settings`` alone, as Compose fills it. A form outside ``REFERENCE`` raises ``Refusal``."""
    parts: list[str] = []
    end = 0
    for match in REFERENCE.finditer(text):
        parts.append(text[end : match.start()])
        end = match.end()
        if match.group(0) == "$$":
            parts.append("$")
            continue
        name = match.group(1) or match.group(2)
        operator, default = match.group(3), match.group(4) or ""
        value = settings.get(name)
        if operator in (":-", ":?") and not value or operator in ("-", "?") and value is None:
            if operator and operator.endswith("?"):
                raise refusal("environment")
            value = default
        parts.append(value or "")
    rest = text[end:]
    if "$" in rest or any("$" in part for part in parts[::2] if part):
        raise refusal("environment")
    return "".join(parts) + rest


def service_documents(directory: Path) -> list[dict[str, Any]]:
    """The documents of the root Compose file and of each ``.yml`` file directly in the ``services`` folder, read with PyYAML's safe loader. A file
    that is a link, is not a regular file or does not load refuses. No include, ``extends`` or other reference is followed."""
    if not HAS_YAML:
        raise refusal("no_yaml")
    folder = directory / SERVICES_FOLDER
    # An unreadable folder raises here instead of listing as empty; a missing folder holds no service file, and a link or a file in its place refuses.
    try:
        names = sorted(os.listdir(folder)) if os.path.lexists(folder) and stat.S_ISDIR(os.lstat(folder).st_mode) else None
    except OSError:
        raise refusal("environment") from None
    if names is None and os.path.lexists(folder):
        raise refusal("environment")
    paths = [directory / ROOT_FILE, *(folder / name for name in names or [] if name.endswith(".yml"))]
    documents: list[dict[str, Any]] = []
    for path in paths:
        if regular(path) is None:
            raise refusal("environment")
        try:
            document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        except (OSError, UnicodeDecodeError, yaml.YAMLError):
            raise refusal("environment") from None
        documents.append(document if isinstance(document, dict) else {})
    return documents


def expected_environment(documents: Sequence[dict[str, Any]], service: str, sources: Sources) -> set[str]:
    """The ``NAME=value`` pairs of the service's own ``environment`` in the one file of ``documents`` that defines it, filled from host.env and
    limits.env alone. A service that no file or more than one file defines refuses."""
    defining = [document for document in documents if isinstance(document.get("services"), dict) and service in document["services"]]
    if len(defining) != 1:
        raise refusal("environment")
    document = defining[0]
    definition = (document.get("services") or {}).get(service) if isinstance(document, dict) else None
    environment = (definition or {}).get("environment") if isinstance(definition, dict) else None
    if environment is None:
        return set()
    if isinstance(environment, list):
        if not all(isinstance(item, str) and "=" in item for item in environment):
            raise refusal("environment")
        environment = dict(item.split("=", 1) for item in environment)
    if not isinstance(environment, dict) or any(value is None or isinstance(value, (dict, list)) for value in environment.values()):
        raise refusal("environment")
    return {f"{name}={filled(scalar(value), sources.interpolation)}" for name, value in environment.items()}


def scalar(value: Any) -> str:
    """A YAML scalar as Compose writes it into a container's environment."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def labels_problem(container: dict[str, Any], image: dict[str, Any], model: dict[str, Any], request: Request) -> bool:
    """Whether a container is not labelled for this project, a service of the model and no one-off, or holds a label that is neither Compose's nor
    its image's."""
    labels = (container.get("Config") or {}).get("Labels") or {}
    image_labels = (image.get("Config") or {}).get("Labels") or {}
    service = str(labels.get(f"{COMPOSE_LABEL}service"))
    if labels.get(f"{COMPOSE_LABEL}project") != request.project or labels.get(f"{COMPOSE_LABEL}oneoff") != "False" or service not in model["services"]:
        return True
    return bool([key for key, value in labels.items() if not key.startswith(COMPOSE_LABEL) and image_labels.get(key) != value])


def environment_problem(container: dict[str, Any], image: dict[str, Any], documents: Sequence[dict[str, Any]], sources: Sources) -> bool:
    """Whether a container's environment holds an entry that is not a settings pair, an entry of its image or of its service's own environment."""
    config = container.get("Config") or {}
    service = str((config.get("Labels") or {}).get(f"{COMPOSE_LABEL}service"))
    allowed = sources.pairs | set((image.get("Config") or {}).get("Env") or []) | expected_environment(documents, service, sources)
    return bool([entry for entry in config.get("Env") or [] if entry not in allowed])


def container_code(
    container: dict[str, Any],
    image: dict[str, Any],
    volumes: Mapping[str, dict[str, Any]],
    documents: Sequence[dict[str, Any]],
    model: dict[str, Any],
    request: Request,
    sources: Sources,
    facts: Mapping[str, Fact | None],
) -> str | None:
    """The refusal code of one created container, or None when it matches its sources."""
    config = container.get("Config") or {}
    service = str((config.get("Labels") or {}).get(f"{COMPOSE_LABEL}service"))
    if labels_problem(container, image, model, request):
        return "labels"
    if (container.get("HostConfig") or {}).get("VolumesFrom"):
        return "volume"
    owner = str(model["services"][service].get("user") or request.secret_users.get(service) or request.root_owner)
    found = container.get("Mounts") or []
    if [mount for mount in found if mount.get("Type") not in ("bind", "volume", "tmpfs")]:
        return "volume"
    for mount in (mount for mount in found if mount.get("Type") == "volume"):
        if str(mount.get("Name")) not in volumes or volume_problem(volumes[str(mount.get("Name"))], request, sources, facts):
            return "volume"
    for mount in (mount for mount in found if mount.get("Type") == "bind"):
        if bind_problem(str(mount.get("Source", "")), owner, request, sources, facts):
            return "mount"
    if environment_problem(container, image, documents, sources):
        return "environment"
    return None


def needed_paths(containers: Sequence[dict[str, Any]], volumes: Mapping[str, dict[str, Any]]) -> list[str]:
    """The plain paths whose facts the check reads: every bind source of the containers and the device folder of every volume they mount."""
    found = {str(mount.get("Source", "")) for container in containers for mount in container.get("Mounts") or [] if mount.get("Type") == "bind"}
    found |= {str((volume.get("Options") or {}).get("device")) for volume in volumes.values() if (volume.get("Options") or {}).get("device")}
    return sorted(path for path in found if plain_path(path))


def whole_container(container: dict[str, Any]) -> bool:
    """Whether a container's reply holds every field that the check reads."""
    config, host, mounts = container.get("Config"), container.get("HostConfig"), container.get("Mounts")
    if not isinstance(config, dict) or "Env" not in config or not isinstance(config.get("Labels"), dict):
        return False
    if not config["Labels"].get(f"{COMPOSE_LABEL}service") or not isinstance(host, dict) or "VolumesFrom" not in host:
        return False
    return isinstance(mounts, list) and all(
        isinstance(mount, dict) and isinstance(mount.get("Type"), str) and isinstance(mount.get("Destination"), str) for mount in mounts
    )


def check_created(
    run: Runner,
    request: Request,
    model: dict[str, Any],
    selected: Sequence[str],
    sources: Sources,
    created: Sequence[str],
    *,
    all_new: bool = False,
) -> list[str]:
    """Step 5: read every container of the selected services and return the refusal codes of those that do not match. An incomplete reply, or one that
    does not hold each of ``created`` under a selected service, raises the ``read`` refusal. With ``all_new``, a container of a selected service that is
    not in ``created`` raises the ``create`` refusal."""
    identifiers = container_ids(run, request)
    containers = inspect(run, request, ("inspect", "--type", "container"), identifiers, "Id")
    if not all(whole_container(value) for value in containers.values()):
        raise refusal("read")
    chosen = {key: value for key, value in containers.items() if value["Config"]["Labels"][f"{COMPOSE_LABEL}service"] in selected}
    if not set(created) <= set(chosen):
        raise refusal("read")
    if all_new and set(chosen) != set(created):
        raise refusal("create")
    images = sorted({str(value.get("Image")) for value in chosen.values()})
    if [image for image in images if not IMAGE_ID.fullmatch(image)]:
        raise refusal("read")
    image_replies = inspect(run, request, ("image", "inspect"), images, "Id")
    volume_names = sorted({str(mount.get("Name")) for value in chosen.values() for mount in value.get("Mounts") or [] if mount.get("Type") == "volume"})
    volumes = inspect(run, request, ("volume", "inspect"), volume_names, "Name")
    if not all("Options" in volume for volume in volumes.values()):
        raise refusal("read")
    documents = service_documents(request.compose_directory)
    paths = needed_paths(list(chosen.values()), volumes)
    facts = local_facts(paths)
    codes = [container_code(value, image_replies[str(value.get("Image"))], volumes, documents, model, request, sources, facts) for value in chosen.values()]
    return [code for code in codes if code is not None]


def remove(run: Runner, request: Request, created: Sequence[str]) -> None:
    """Remove exactly the containers that this call created, by their IDs."""
    if not created:
        return
    status, _, _ = run(docker_call(request, "rm", "--force", "--volumes", "--", *created), None, READ_SECONDS)
    if status != 0:
        raise refusal("removal")


@contextlib.contextmanager
def signals_held() -> Iterator[None]:
    """Hold SIGTERM and SIGINT until the block ends, so that a stop that arrives during a removal does not cut it short; it is delivered after."""
    previous = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM, signal.SIGINT})
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, previous)


def remove_new(run: Runner, request: Request, before: set[str], service: str | None = None) -> None:
    """Remove the containers that are there now and were not before this call's create, with stop signals held. A listing or removal that cannot be done
    raises the ``removal`` refusal."""
    with signals_held():
        try:
            remove(run, request, [identifier for identifier in container_ids(run, request, service) if identifier not in before])
        except (OSError, RuntimeError, ValueError):
            raise refusal("removal") from None


def listed(run: Runner, request: Request, kind: str) -> list[str]:
    """The networks (IDs) or volumes (names) of the request's project, from one listing: one name on each line, each line ended by a line feed."""
    output = answer(run, docker_call(request, kind, "ls", "--quiet", "--filter", f"label={COMPOSE_LABEL}project={request.project}"), None, "read")
    names = output.split("\n")
    if names.pop() != "":
        raise refusal("read")
    if [name for name in names if not RESOURCE_NAME.fullmatch(name)]:
        raise refusal("read")
    return names


def trial_model(model: dict[str, Any], trial: str) -> dict[str, Any]:
    """The render for the trial project: the same model, with every network and volume that is not external named for the trial (Compose's render
    pins their names to the real project, so the trial's create would otherwise create or use the real ones) and ``nocopy`` on every volume mount, so
    the trial's create copies no image data into a volume (Docker copies it when it creates a container). Nothing else changes."""
    copied: dict[str, Any] = json.loads(json.dumps(model))
    for kind in ("networks", "volumes"):
        for key in list(copied.get(kind) or {}):
            definition = copied[kind][key] if isinstance(copied[kind][key], dict) else {}
            if not definition.get("external"):
                copied[kind][key] = {**definition, "name": f"{trial}_{key}"}
    for service in copied["services"].values():
        for mount in service.get("volumes") or []:
            if isinstance(mount, dict) and mount.get("type") == "volume":
                mount["volume"] = {**(mount.get("volume") or {}), "nocopy": True}
    return copied


def clean_trial(run: Runner, request: Request, containers: set[str], networks: set[str], volumes: set[str]) -> None:
    """Remove what the trial's create made: the containers, then the networks and volumes of the trial project that were not there before it."""
    remove_new(run, request, containers)
    for kind, before in (("network", networks), ("volume", volumes)):
        made = [name for name in listed(run, request, kind) if name not in before]
        if made:
            status, _, _ = run(docker_call(request, kind, "rm", "--", *made), None, READ_SECONDS)
            if status != 0:
                raise refusal("removal")


def time_left(ends: float, code: str) -> float:
    """The seconds left until ``ends``, a time of ``time.monotonic``, or the refusal ``code`` once none is left."""
    left = ends - time.monotonic()
    if left <= 0:
        raise refusal(code)
    return left


def check_trial(run: Runner, request: Request, model: dict[str, Any], named: Sequence[str], selected: Sequence[str], sources: Sources, ends: float) -> None:
    """Step 4a: Compose creates the selected services from the same render in the trial project (every container new: one that an earlier call left there
    refuses and stays), the guard checks them like the real ones and removes everything the trial's create made, also on a refusal or any error. A refusal
    here leaves the real project untouched."""
    trial = replace(request, project=f"{request.project}{TRIAL_SUFFIX}")
    trial_render = trial_model(model, trial.project)
    text = json.dumps(trial_render)
    networks, volumes = set(listed(run, trial, "network")), set(listed(run, trial, "volume"))
    before = set(container_ids(run, trial))
    flags = ["--no-recreate", *(["--no-deps"] if request.step in ("recreate", "job") else [])]
    try:
        status, _, _ = run([*compose_call(trial, resolved=True), "up", "--no-start", *flags, "--", *named], text, time_left(ends, "create"))
        try:
            created = [identifier for identifier in container_ids(run, trial) if identifier not in before]
        except Refusal:
            raise refusal("create") from None
        if status != 0:
            raise refusal("create")
        codes = check_created(run, trial, trial_render, selected, sources, created, all_new=True)
        if codes:
            raise refusal(min(codes, key=CHECK_ORDER.index))
    finally:
        with signals_held():
            clean_trial(run, trial, before, networks, volumes)


def start(run: Runner, request: Request, save: Callable[[str], None] | None = None, before_start: Callable[[Sequence[str]], None] | None = None) -> list[str]:
    """Check and start ``request`` through ``run``; return the services named to Compose (none when nothing is to start). ``save`` receives the rendered
    model's text before the create and ``before_start`` the IDs of the created containers after the check. A failed check raises ``Refusal`` before any
    service starts; it, and any other error from the create to the start, removes the containers this call created. One deadline of
    ``request.start_seconds`` bounds the creates and the start."""
    check_request(request)
    ends = time.monotonic() + request.start_seconds
    sources = read_sources(request)
    text, model = render(run, request)
    if [name for name in request.services if name not in model["services"]]:
        raise refusal("unknown")
    default = selection(run, request, text, ()) if request.step == "start" and not request.services else []
    named = list(request.services) or [name for name in default if name not in request.leave_out]
    if request.leave_out and not named:
        raise refusal("nothing_left")
    if save is not None:
        save(text)
    if not named:
        return []
    selected = named if request.step == "job" else selection(run, request, text, named)
    check_trial(run, request, model, named, selected, sources, ends)
    flags = {"start": [], "recreate": ["--force-recreate", "--no-deps"], "group": ["--no-recreate"], "job": ["--no-recreate", "--no-deps"]}[request.step]
    job = named[0] if request.step == "job" else None
    before = set(container_ids(run, request, job))
    if job is not None and before:
        raise refusal("exists")
    try:
        status, _, _ = run([*compose_call(request, resolved=True), "up", "--no-start", *flags, "--", *named], text, time_left(ends, "create"))
        try:
            created = [identifier for identifier in container_ids(run, request, job) if identifier not in before]
        except Refusal:
            raise refusal("create") from None
        if status != 0 or (job is not None and len(created) != 1):
            raise refusal("create")
        codes = check_created(run, request, model, selected, sources, created)
        if codes:
            raise refusal(min(codes, key=CHECK_ORDER.index))
        if before_start is not None:
            before_start(created)
        start_seconds = time_left(ends, "late")
    except BaseException:
        remove_new(run, request, before, job)
        raise
    if request.step == "job":
        status, _, _ = run(docker_call(request, "start", "--", *created), None, start_seconds)
    else:
        wait = ["--wait", "--wait-timeout", str(request.health_deadline_seconds)] if request.step != "group" else []
        status, _, _ = run([*compose_call(request, resolved=True), "start", *wait, "--", *selected], text, start_seconds)
    if status != 0:
        raise refusal("start")
    return named
