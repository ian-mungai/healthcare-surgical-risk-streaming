"""The Docker step gate: the one place that starts a Docker process of a run, every command and its whole environment derived from the run record.

Rule M4.2 (lead, at the third rejection of the design, Dec 16 2026; owner A, Dec 16 2026): "a Docker action happens, or is reported, without going through one
gate that derives everything from the verified run record". Round 9 (Dec 22 2026) closes the class of the reviews before it: the gate never recognises a bad
word. It builds each word itself, or finds it in a closed table at a fixed place, and refuses what no table holds. Round 10 (Dec 22 2026) gives each fact one
source: what a verb reaches (``Gate.touched``), the environment (``RunContext.environment``), the first word (``leading_problem``) and the words of an act.

Failure modes, each with the invariant that closes it.

1. A refusal is lost, or stops another run, because the gate's state is kept by module, made late or made twice. Invariant 1: one ``run_registry.GateState``
   for each run, made with the run and before its folder, its registry and its first refusal; every registry that the run reads joins it
   (``Registry.join``), and ``running`` holds it for a refusal that no registry holds. Nothing else of a run is kept in the process.
2. A read or a write of the run record, or of a Compose override that it names, fails and a later command still goes out, or a volume is removed. Invariant 2:
   the record is read and written in one place each (``Registry._matches_file``, ``Registry._write``), and every failure there fails the state for good
   (``GateState.fail``), whatever the file holds later.
3. A run passes although the gate refused something. Invariant 3: a refusal or a failed state fails the run, and ``report`` gives the saved record and log
   each refusal's fixed text and each Docker name possibly left behind (rule G4).
4. A stop, kill or removal reaches something of another kind, of another owner or before its retirement is on disk. Invariant 4: only
   ``run_registry.act_words`` writes those words, from a registered entry and the closed table of what its kind can do (``run_registry.ACTS``), after the
   checks of ``Gate.act_words``, or from a container that the owner confirmed for this run (``Gate.confirmed``). A Compose verb that changes something, and
   a group action, is sent only when everything that a whole listing of the project shows, of each kind of its row (``EFFECTS``), is registered and proved
   the run's own (``Gate.touched``), and a removal first retires exactly what that function returned.
5. A form, a verb, an option or a variable that nobody listed goes through. Invariant 5: a plain command's first words are a form of ``FORMS``; a Compose
   command has only options of ``COMPOSE_VALUED`` before a verb of ``EFFECTS``, and after a verb that starts, stops or removes only options of that verb's
   table and recorded services; a caller's variable is in ``DECLARED``; another program is in ``PROGRAMS`` with its words; an option before the subcommand
   (``leading_problem``) and a daemon option anywhere (``daemon_word``) are refused. Every refusal is one fixed text that holds no word of the caller.
6. A program that starts Docker itself gets a word that changes what it does. Invariant 6: the typed starts (``group``, ``playbook``, ``admission``,
   ``sampler``, ``starter``) build every word; a caller gives only plain names, whole numbers and absolute paths.

What starts: ``docker --host <endpoint> <words>`` (under sudo ``sudo -n docker --host <endpoint> <words>``) with the endpoint of the run record, read back at
each command (``Registry.require_record``), and with the child's whole environment, that of the run context with the declared variables, nothing inherited. A
``--force-recreate`` is sent only inside ``recreating``, which ``admitted_launch.launch_recreate`` opens once the replacement's override and its line read back.
``launch_scan.gate_bypasses`` flags every process start of a gate runner that is not this module's (rule G5).

Limits, stated in ``README.md`` too: the gate does not read the task text of a playbook, the text that ``ssh`` runs on a host, what a command inside a
container (``exec``, ``run``) does, the values of role variables other than the ones of ``COMMAND_VARIABLES`` (beyond a word that starts Docker) or what a
program that ``other`` starts does. A runner that is not on the gate (``launch_scan.OFF_GATE``) keeps the guard of round 6. Words that no runner writes are
refused by the tables and are no further promise.

The process itself is started by the launcher of the module that made the gate (``scripts.process.run_command`` as that module imported it), looked up at each
call, so a test's stand-in of that module reaches the gate's commands too. The launcher runs exactly the words and the environment that the gate built.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shlex
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

from scripts.process import CompletedProcess, TimeoutExpired
from tests.fast import run_registry

ROOT = Path(__file__).resolve().parents[2]
# The seconds of a command of the gate's reader when its caller gives none.
DEFAULT_SECONDS = 60

# The closed tables of the words that the gate sends (round 9). Each holds exactly what the runners on the gate write, which ``test_docker_gate_closed`` reads
# from their sources; a word that a table lacks, at a place that the table decides, is refused. A new form is added here with its call site.
#
# The first word of each plain Docker command, or the first two of a management command. No global option (``--host``, ``--config``), wrapper or program path
# is one, and none starts, stops or removes a container that is there already: those words are ``run_registry.act_words``'s alone.
FORMS = frozenset(
    {
        ("build",),
        ("exec",),
        ("create",),
        ("info",),
        ("inspect",),
        ("logs",),
        ("ps",),
        ("run",),
        ("stats",),
        ("wait",),
        ("container", "inspect"),
        ("container", "ls"),
        ("image", "inspect"),
        ("image", "ls"),
        ("network", "create"),
        ("network", "inspect"),
        ("network", "ls"),
        ("volume", "create"),
        ("volume", "inspect"),
        ("volume", "ls"),
    }
)
# Each Compose verb with its effect: what it does (``read``, ``start``, ``stop``, ``remove``) and the kinds of the project's resources that it does it to, by
# Docker's reference with the options of the tables below: a ``down`` without ``--volumes`` and ``--rmi`` removes containers and networks, and ``up`` and
# ``run`` make a missing network and make a changed one again. ``Gate.touched`` proves what the engine holds of each kind of the row.
CONTAINERS, WITH_NETWORKS = ("container",), ("container", "network")
EFFECTS: dict[str, tuple[str, tuple[str, ...]]] = {
    "config": ("read", ()),
    "exec": ("read", ()),
    "logs": ("read", ()),
    "port": ("read", ()),
    "ps": ("read", ()),
    "run": ("start", WITH_NETWORKS),
    "start": ("start", CONTAINERS),
    "up": ("start", WITH_NETWORKS),
    "kill": ("stop", CONTAINERS),
    "restart": ("stop", CONTAINERS),
    "stop": ("stop", CONTAINERS),
    "down": ("remove", WITH_NETWORKS),
    "rm": ("remove", CONTAINERS),
}
# Each group action with the verb whose effect it has: a group ``down`` is a Compose ``stop`` of the group's services (``scripts.stack.groups``), and a later
# ``up`` starts the same containers again, so it removes and retires nothing.
GROUP_ACTIONS = {"up": "up", "down": "stop"}
# The only words before a verb: options that take one value.
PROJECT_OPTIONS = frozenset({"--project-name", "-p"})
COMPOSE_VALUED = PROJECT_OPTIONS | {"--file", "-f", "--project-directory", "--profile", "--env-file", "--progress"}
# The options after a verb, each with whether it takes a value: of ``up`` and ``start``, of a stop or a removal, and of ``run`` before its service.
UP_OPTIONS = {"--detach": False, "--wait": False, "--wait-timeout": True, "--no-deps": False, "--force-recreate": False}
DOWN_OPTIONS = {"--timeout": True, "--stop": False, "--force": False}
RUN_OPTIONS = {
    "--detach": False,
    "--no-TTY": False,
    "--no-deps": False,
    "--rm": False,
    "-T": False,
    "--entrypoint": True,
    "--env": True,
    "--label": True,
    "--name": True,
    "--pull": True,
    "--volume": True,
    "-d": False,
    "-e": True,
}
OPTIONS = {"run": RUN_OPTIONS, "up": UP_OPTIONS, "start": UP_OPTIONS}
# The variables that a caller may declare to a Docker command: the settings that the runners' own Compose files read. No variable of Docker, Compose, BuildKit,
# the loader or the path is one.
DECLARED = frozenset(
    {
        "COMPAT_REGISTRY_IMAGE",
        "FEATURES_DIR",
        "LANDED_DIR",
        "NESSIE_PORT",
        "PLATFORM_NETWORK",
        "PROBE_DIR",
        "REGISTRY_PORT",
        "REPLAY_IMAGE",
        "RUN_DIR",
        "RUN_RECORD",
        "SECRETS_DIR",
        "SPARK_IMAGE",
        "STREAM_BRANCH",
        "STREAM_CASE",
        "STREAM_INPUT_TOPIC",
        "STREAM_MAX_OFFSETS_PER_TRIGGER",
        "STREAM_MAX_SECONDS",
        "STREAM_OUTPUT_TOPIC",
        "STREAM_TEST_EXIT_AFTER_SINK",
    }
)
# The variables of a group command and of a deploy. The first table holds the one Compose variable that a caller names: a project that the run record holds.
PROJECT_VARIABLE = "COMPOSE_PROJECT_NAME"
# ``OPERATOR_LOCAL_FOLDER`` is the run's own folder for what an operator command keeps, so no run writes the repository's ``runs/local``.
LOCAL_FOLDER = "OPERATOR_LOCAL_FOLDER"
GROUP_VARIABLES = frozenset({PROJECT_VARIABLE, LOCAL_FOLDER, "STACK_COMPOSE_DIRECTORY", "STACK_TEST_AVAILABLE_MIB"})
ADMISSION_VARIABLES = frozenset({LOCAL_FOLDER})
PLAYBOOK_VARIABLES = frozenset(
    {"ANSIBLE_HOME", "ANSIBLE_LOCAL_TEMP", "ANSIBLE_NOCOLOR", "ANSIBLE_PYTHON_INTERPRETER", "ANSIBLE_REMOTE_TMP", "ANSIBLE_ROLES_PATH"}
)
# The options that choose a daemon, a build's too (rule G1, F5 of round 7): refused anywhere in a caller's words, after the subcommand too, alone or with
# their value joined. ``daemon_word`` is the one rule for them, of the gate and of the scan (``launch_scan``).
HOST_OPTIONS = ("--host", "-H")
DAEMON_WORDS = frozenset({*HOST_OPTIONS, "--builder", "--context"})
DAEMON_PREFIXES = ("--builder=", "--host=", "--context=", "-H")
# The Ansible variables that make the deploys' Docker command. No runner's file names one (``command_problems``): the deploy keeps its own, which start with
# the bare word ``docker``, and the gate gives the daemon (``last_values``). Any other variable is flagged when it starts a program of ``DOCKER_NAMES`` or a
# wrapper.
COMMAND_VARIABLES = frozenset(
    {
        "compose_stack_clean_environment",
        "compose_stack_command",
        "compose_stack_docker",
        "compose_stack_docker_command",
        "compose_stack_docker_host",
    }
)
# The Ansible variable that names the Compose project of a deploy, and the folder of the start guard's code, which the deploy's start module imports.
DEPLOY_PROJECT = "compose_stack_project"
GUARD_FOLDER = ROOT / "scripts" / "stack" / "guard"
DOCKER_NAMES = frozenset({"docker", "docker-compose"})
WRAPPERS = frozenset({"env", "sudo", "sh", "bash", "dash", "zsh", "su", "doas", "nsenter", "xargs"})

# The fixed texts of the gate's refusals (rule G4): the saved record and log hold these and nothing else of a refusal.
WORDS_REFUSED = (
    "docker gate: a command was refused before it started: its form, a verb or an option is not in the gate's closed tables, or it names a daemon"
    " (a new form is added to the tables of tests/fast/docker_gate.py; a stop or removal goes through the gate's stop, kill or cleaner)"
)
VARIABLES_REFUSED = "docker gate: a caller's variables were refused: one is not in the gate's closed table of variables, or its value is not plain"
RECORD_REFUSED = run_registry.RECORD_REFUSED
DESTRUCTIVE_REFUSED = "docker gate: a stop, kill or removal was refused: the kind of the name has no such act"
RETIREMENT_REFUSED = "docker gate: a removal was refused: the name's retirement is not written and read back"
PROJECT_REFUSED = "docker gate: a command that can start, stop or remove containers of a project was refused: it names no project that the run record holds"
RECREATE_REFUSED = "docker gate: a recreate was refused: the replacement's override and registry line were not read back first"
PROGRAM_REFUSED = "docker gate: a program was refused: it, or its first words, are not in the gate's closed table of programs"
OWNERSHIP_REFUSED = "docker gate: a command was refused: a name that it can start, stop or remove is refused or not proved the run's own by its exact name"
CONFIRMATION_REFUSED = "docker gate: a stop or start was refused: the owner confirmed no such container for this run, or the engine does not show exactly it"
REFUSALS = (
    WORDS_REFUSED,
    VARIABLES_REFUSED,
    RECORD_REFUSED,
    DESTRUCTIVE_REFUSED,
    RETIREMENT_REFUSED,
    PROJECT_REFUSED,
    RECREATE_REFUSED,
    PROGRAM_REFUSED,
    OWNERSHIP_REFUSED,
    CONFIRMATION_REFUSED,
)
LEFT_PREFIX = "possibly left behind: "


class GateRefused(run_registry.RecordRefused):
    """A Docker command that the gate did not start. It is a ``RuntimeError`` (``run_registry.RecordRefused``), so for the cleanup it is no answer: the name
    stays and is reported as possibly left behind."""


# The state of the one run of this process (``running``), and nothing else: empty before and after it.
RUNNING: list[run_registry.GateState] = []


@contextlib.contextmanager
def running(state: run_registry.GateState) -> Iterator[None]:
    """Hold ``state`` as the state of the run of this process while it runs, preflight and finalization too (``run_minimal.minimal_run``). A refusal that no
    registry of a run holds goes to it. A second run inside the first is refused."""
    if RUNNING:
        raise RuntimeError("one process runs one run at a time")
    RUNNING.append(state)
    try:
        yield
    finally:
        RUNNING.clear()


def refuse(registry: run_registry.Registry | None, reason: str, *entries: run_registry.Entry, sticky: bool = False) -> GateRefused:
    """Keep ``reason`` and ``entries`` in the state of the run of ``registry``, or of the run of this process when there is none, and give the error to raise.
    ``sticky`` makes the gate refuse every later Docker command of the run (rule G3)."""
    if reason not in REFUSALS:
        raise ValueError("a refusal of the gate is one of its fixed texts")
    state = registry.state if registry is not None else next(iter(RUNNING), None)
    if state is not None:
        state.refuse(reason, *entries, sticky=sticky)
    return GateRefused(reason)


STARTING = threading.local()


def gate_starting() -> bool:
    """Whether the process that this thread starts now is one that the gate started (``launcher_of``): a launch refuses any other inside it
    (``admitted_launch.start_child``)."""
    return getattr(STARTING, "depth", 0) > 0


def launcher_of(module: str) -> Callable[..., CompletedProcess[str]]:
    """The launcher of the module ``module``: its ``run_command``, looked up at each call, which runs marked as the gate's own start (``gate_starting``). It
    gives back both streams exactly as the process wrote them (``keep_newlines``), so no reply is converted before a check reads it."""
    found = getattr(sys.modules[module], "run_command", None)
    if found is None:
        raise RuntimeError("the module that made the gate has no launcher")

    def start(*arguments: Any, **options: Any) -> CompletedProcess[str]:
        STARTING.depth = getattr(STARTING, "depth", 0) + 1
        try:
            return cast("CompletedProcess[str]", found(*arguments, **options, keep_newlines=True))
        finally:
            STARTING.depth -= 1

    return start


def checked_variables(registry: run_registry.Registry, declared: Mapping[str, str] | None, table: frozenset[str] | None = None) -> dict[str, str]:
    """The variables that a caller declares, refused when one is not in ``table`` (``DECLARED`` when none is given; rule G1). A project that one names must be
    one that the run record holds."""
    found = dict(declared or {})
    for name, value in found.items():
        if name not in (DECLARED if table is None else table) or not isinstance(value, str) or "\0" in value:
            raise refuse(registry, VARIABLES_REFUSED)
        if name == PROJECT_VARIABLE and not recorded_project(registry, value):
            raise refuse(registry, PROJECT_REFUSED)
    return found


def last_values(endpoint: str) -> dict[str, str]:
    """The value that the gate gives every deploy last (F6 of round 7): the daemon of the run record. The start module gives Docker its daemon as an option,
    because the start guard runs Compose with an empty environment, so the gate's own ``DOCKER_HOST`` does not reach it."""
    return {"compose_stack_docker_host": endpoint}


def recorded_project(registry: run_registry.Registry, project: str) -> bool:
    """Whether the run record holds the Compose project ``project``: an entry with its label."""
    return bool(project_entries(registry, project))


def project_entries(registry: run_registry.Registry, project: str) -> list[run_registry.Entry]:
    """The registered Docker entries of the Compose project ``project``, by its label."""
    label = f"{run_registry.COMPOSE_LABEL}={project}"
    return [entry for entry in registry.entries(*run_registry.DOCKER_KINDS) if entry.label == label]


def daemon_word(word: str) -> bool:
    """Whether ``word`` is an option that chooses a daemon (``DAEMON_WORDS``), alone or with its value joined to it."""
    return word in DAEMON_WORDS or word.startswith(DAEMON_PREFIXES)


def leading_problem(words: Sequence[str | None], *, endpoint: bool = False) -> bool:
    """Whether the words of a Docker command do not start with a subcommand: any option there could choose a daemon or a configuration, so it is refused by its
    place and not by its name, and so is a word that its source does not write (None). ``endpoint``: the second word is known to be the recorded endpoint, so
    the exact pair ``--host`` and it may come first. The gate and the scan (``launch_scan``) both ask here."""
    rest = words[2:] if endpoint and words and words[0] == HOST_OPTIONS[0] else words
    return not rest or rest[0] is None or rest[0].startswith("-")


def texts_of(value: object) -> list[str]:
    """Each text in ``value``, a value of an Ansible variables file, at any depth, and each name of a mapping in it as the assignment that it is when the
    mapping is an environment (``<name>=``)."""
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [*(f"{name}=" for name in value), *(text for held in value.values() for text in texts_of(held))]
    return [text for held in value for text in texts_of(held)] if isinstance(value, list) else []


def command_problems(variables: Mapping[str, Any]) -> list[str]:
    """The names of the Ansible variables of ``variables`` that can change how the deploy starts Docker: a command variable (``COMMAND_VARIABLES``), whatever
    its value, and any other with a word that is a Docker program or an assignment of a Docker variable, or with a wrapper as its first word."""
    found = []
    for name, value in variables.items():
        words = [word.strip("'\"") for text in texts_of(value) for word in text.split()]
        first = os.path.basename(words[0]) if words else ""
        starts = first in WRAPPERS or any(os.path.basename(word) in DOCKER_NAMES or word.startswith(("DOCKER_", "COMPOSE_")) for word in words)
        if name in COMMAND_VARIABLES or starts:
            found.append(str(name))
    return sorted(found)


def compose_parts(words: Sequence[str]) -> tuple[str | None, str, list[str]] | None:
    """The project that a Compose command names, its verb and the words after it, or None when a word before the verb is no option of ``COMPOSE_VALUED`` with a
    value of its own, the project is named twice or the verb is not in ``EFFECTS``."""
    project: str | None = None
    index = 1
    while index < len(words) and words[index].startswith("-"):
        name, equals, value = words[index].partition("=")
        if name not in COMPOSE_VALUED or (equals and not name.startswith("--")):
            return None
        if not equals:
            index += 1
            value = words[index] if index < len(words) else ""
        if not value or value.startswith("-") or (name in PROJECT_OPTIONS and project is not None):
            return None
        if name in PROJECT_OPTIONS:
            project = value
        index += 1
    if index >= len(words) or words[index] not in EFFECTS:
        return None
    return project, words[index], list(words[index + 1 :])


def option_parts(words: Sequence[str], table: Mapping[str, bool], *, first_name_ends: bool = False) -> tuple[set[str], list[str]] | None:
    """The options and the names of ``words``, or None when an option is not in ``table`` exactly as it is written there, or lacks the value that it takes.
    ``first_name_ends``: the words from the first name on are not read (a ``run`` gives them to its one container)."""
    options: set[str] = set()
    names: list[str] = []
    index = 0
    while index < len(words):
        word = words[index]
        index += 1
        if not word.startswith("-"):
            names.append(word)
            if first_name_ends:
                break
            continue
        if word not in table:
            return None
        options.add(word)
        if table[word]:
            if index >= len(words) or words[index].startswith("-"):
                return None
            index += 1
    return options, names


RECREATING = threading.local()


@contextlib.contextmanager
def recreating(registry: run_registry.Registry, project: str) -> Iterator[None]:
    """Allow a ``--force-recreate`` of ``project`` in this thread, for the send of one recreate whose replacement's override and registry line read back
    (``admitted_launch.launch_recreate``). The gate reads the record back again before the command."""
    held = getattr(RECREATING, "held", [])
    RECREATING.held = [*held, (registry, project)]
    try:
        yield
    finally:
        RECREATING.held = held


def recreate_allowed(registry: run_registry.Registry, project: str | None) -> bool:
    return any(held is registry and project == name for held, name in getattr(RECREATING, "held", []))


class Gate:
    """The Docker step gate of one run: its registry, which is the run record, and the module whose launcher starts what the gate builds."""

    def __init__(self, registry: run_registry.Registry | None, module: str, *, holds_launches: bool = True) -> None:
        if not isinstance(registry, run_registry.Registry) or module not in sys.modules:
            raise ValueError("a gate is made for a run's registry by the module that starts its commands")
        self.registry = registry
        self.module = module
        # One run, one state (rules G3 and G4): a gate that the run of this process makes for another registry shares the run's.
        for state in RUNNING:
            registry.join(state)
        # A runner on the gate: every later process inside a launch of the run is the gate's (``admitted_launch.check_gated``). The gate of one typed
        # command of a runner that is not on the gate yet (``start_built``) leaves its other launches to the round 6 check.
        if holds_launches:
            registry.step_gated = True

    def endpoint(self) -> str:
        """The endpoint of the run record, read back now (``Registry.require_record``). A record that refuses, now or at any earlier command of the run, refuses
        this command and every later one (rule G3)."""
        if self.registry.state.failed:
            raise GateRefused(self.registry.state.failed)
        try:
            return self.registry.require_record()
        except (run_registry.RegistryWriteError, run_registry.DaemonUnresolved, run_registry.DaemonChanged) as error:
            raise refuse(self.registry, RECORD_REFUSED, sticky=True) from error

    def environment(self, endpoint: str, declared: Mapping[str, str] | None = None, table: frozenset[str] | None = None) -> dict[str, str]:
        """The child's whole environment: the run context's (``RunContext.environment``) with the caller's declared variables. A context that gives none, or
        one on another daemon than the record's ``endpoint``, refuses this command and every later one."""
        context = self.registry.context().declaring(checked_variables(self.registry, declared, table))
        try:
            found = dict(context.environment())
        except run_registry.DaemonUnresolved as error:
            raise refuse(self.registry, RECORD_REFUSED, sticky=True) from error
        if found.get("DOCKER_HOST") != endpoint:
            raise refuse(self.registry, RECORD_REFUSED, sticky=True)
        return found

    def checked_words(self, words: Sequence[str], sudo: bool = False) -> list[str]:
        """``words`` when they are a form of ``FORMS``, or a Compose command that ``check_compose`` takes, and name no daemon (rule G1), else a refusal."""
        found = list(words)
        plain = all(isinstance(word, str) and "\0" not in word for word in found)
        if not plain or leading_problem(found) or any(daemon_word(word) for word in found):
            raise refuse(self.registry, WORDS_REFUSED)
        if found[0] == "compose":
            self.check_compose(found, sudo)
        elif tuple(found[:1]) not in FORMS and tuple(found[:2]) not in FORMS:
            raise refuse(self.registry, WORDS_REFUSED)
        return found

    def check_compose(self, words: Sequence[str], sudo: bool) -> None:
        """Refuse a Compose command that the closed tables do not hold, or that can make again, stop or remove what is not the run's own (rule G2).

        Every verb but a read names a project of the run record; its options are those of its table and its services recorded ones, and all that it can reach
        is proved the run's own (``touched``). A ``--force-recreate`` is sent only inside ``recreating``. A removal first retires exactly what ``touched``
        returned, each written and read back: an approved redeploy takes those names again (``Registry.again``)."""
        parts = compose_parts(words)
        if parts is None:
            raise refuse(self.registry, WORDS_REFUSED)
        project, verb, rest = parts
        act, _ = EFFECTS[verb]
        if act == "read":
            return
        given = option_parts(rest, OPTIONS.get(verb, DOWN_OPTIONS), first_name_ends=verb == "run")
        if given is None:
            raise refuse(self.registry, WORDS_REFUSED)
        options, named = given
        # The one service of a ``run`` gets a container of its own, whose name its launch registered.
        services = [] if verb == "run" else named
        if project is None or not recorded_project(self.registry, project):
            raise refuse(self.registry, PROJECT_REFUSED)
        recorded = {entry.name for entry in project_entries(self.registry, project) if entry.kind == "container"}
        if not all(service_containers(self.registry, project, service) & recorded for service in services):
            raise refuse(self.registry, WORDS_REFUSED)
        if "--force-recreate" in options and not recreate_allowed(self.registry, project):
            raise refuse(self.registry, RECREATE_REFUSED)
        held = self.touched(project, verb, services, sudo=sudo)
        if act == "remove":
            try:
                for entry in held:
                    self.registry.retire(entry, removed=True)
            except run_registry.RegistryWriteError as error:
                raise refuse(self.registry, RETIREMENT_REFUSED, *held, sticky=True) from error

    def touched(self, project: str, verb: str, services: Sequence[str], *, sudo: bool = False) -> list[run_registry.Entry]:
        """The registered entries of ``project`` that the Compose verb ``verb`` of ``services`` can reach, of the kinds of its row (``EFFECTS``): the
        containers of the named services, or with none named every container and, when the row has them, the networks.

        Refused (``OWNERSHIP_REFUSED``) when a name of the project was refused at a launch, and unless every name of those kinds that a whole, clean listing of
        the project shows is a registered one that ``owned`` proves. A registered name that the listing does not show is not there, so it needs no proof."""
        held = project_entries(self.registry, project)
        if any(self.registry.refused(entry) for entry in held):
            raise refuse(self.registry, OWNERSHIP_REFUSED)
        _, kinds = EFFECTS[verb]
        for kind in kinds:
            known = {entry.name: entry for entry in self.registry.entries(kind)}
            proved: set[str] = set()
            # A one-off of another thread can be gone before its owner is read: a registered name that a second listing no longer shows is not there. Each other
            # name of that listing needs its proof, as in the first.
            for _ in range(2):
                left = self.listed(kind, project, sudo) - proved
                if not left <= known.keys():
                    raise refuse(self.registry, OWNERSHIP_REFUSED)
                proved |= {name for name in left if self.owned(known[name], sudo=sudo)}
                if left <= proved:
                    break
            else:
                raise refuse(self.registry, OWNERSHIP_REFUSED)
        names = set().union(*(service_containers(self.registry, project, service) for service in services))
        return [entry for entry in held if entry.kind in kinds and (not services or entry.name in names)]

    def listed(self, kind: str, project: str, sudo: bool) -> set[str]:
        """The names of ``kind`` that a whole, clean listing of ``project`` shows now, by the project's label; any other answer refuses the command."""
        words, form = run_registry.LISTINGS[kind]
        label = f"label={run_registry.COMPOSE_LABEL}={project}"
        done = self._send([*words, "--no-trunc", "--filter", label, "--format", form], timeout=DEFAULT_SECONDS, sudo=sudo)
        names = None if done.stderr else run_registry.listed_names(kind, done.returncode, done.stdout)
        if names is None:
            raise refuse(self.registry, OWNERSHIP_REFUSED)
        return set(names)

    def owned(self, entry: run_registry.Entry, *, sudo: bool = False) -> bool:
        """Whether ``entry`` is the run's own by its record and by the engine now (F1 of round 7): the record holds its proof of creation and no refusal, and
        an inspect of its exact name shows the run's label (``run_registry.owner_shown``), read with ``sudo`` as the stack's own commands are. A read that the
        gate refuses raises."""
        self.registry.require(entry)
        if entry.kind not in run_registry.REMOVED_DOCKER_KINDS or not self.registry.owns(entry) or self.registry.refused(entry):
            return False
        done = self._send(run_registry.owner_words(entry.kind, entry.name), timeout=DEFAULT_SECONDS, sudo=sudo)
        return run_registry.owner_shown(entry, done.returncode, done.stdout, done.stderr)

    def act_words(self, verb: str, entry: run_registry.Entry, seconds: int = run_registry.STOP_SECONDS, identity: str | None = None) -> list[str]:
        """The words of ``verb`` for the registered ``entry`` (``run_registry.act_words``), refused before anything is read when its kind has no such act, when
        the record holds no proof that the run owns it, or for a removal whose retirement is not written and read back (rule G2). ``identity`` is the full ID
        that the run recorded of the entry, which the words then name; the ID that a ``create`` of the gate answered for the entry proves its owner too."""
        self.registry.require(entry)
        if entry.kind not in run_registry.ACTS.get(verb, ()):
            raise refuse(self.registry, DESTRUCTIVE_REFUSED, entry)
        made = identity is not None and self.registry.state.made.get(identity) == entry
        if not (made or self.registry.owns(entry)) or self.registry.refused(entry):
            raise refuse(self.registry, OWNERSHIP_REFUSED)
        if verb == "remove" and not self.registry.retirement_recorded(entry):
            raise refuse(self.registry, RETIREMENT_REFUSED, entry)
        return run_registry.act_words(verb, entry, seconds=seconds, identity=identity)

    def create(self, entry: run_registry.Entry, words: Sequence[str], *, timeout: float) -> CompletedProcess[str]:
        """Make, and do not start, the one-off container of ``entry``: ``words`` are ``create`` with the entry's name and label first. The full ID that a whole
        reply answers is kept as the entry's (``GateState.made``): the gate starts and removes the one-off only by it (``attach``, ``destroy``)."""
        self.registry.require(entry)
        head = ["create", "--name", entry.name, "--label", entry.label]
        if entry.kind != "container" or list(words[: len(head)]) != head:
            raise refuse(self.registry, WORDS_REFUSED)
        done = self.docker(*words, timeout=timeout)
        identity = done.stdout.removesuffix("\n")
        if done.returncode == 0 and done.stdout == f"{identity}\n" and run_registry.HASH.fullmatch(identity) is not None:
            self.registry.state.made[identity] = entry
        return done

    def attach(self, entry: run_registry.Entry, identity: str, *, input_text: str | None = None, timeout: float) -> CompletedProcess[str]:
        """Start the one-off container that ``create`` made for ``entry``, by the ID that it answered, attached, with ``input_text`` as its standard input."""
        if self.registry.state.made.get(identity) != entry:
            raise refuse(self.registry, OWNERSHIP_REFUSED)
        verb, named = self.act_words("start", entry, identity=identity)
        return self._send([verb, "--attach", *([] if input_text is None else ["--interactive"]), named], timeout=timeout, input_text=input_text)

    def act(
        self,
        verb: str,
        entry: run_registry.Entry,
        *,
        timeout: float,
        sudo: bool = False,
        seconds: int = run_registry.STOP_SECONDS,
        identity: str | None = None,
    ) -> CompletedProcess[str]:
        """A planned ``verb`` of the run's own registered ``entry``, sent only when ``owned`` proves it the run's on the engine too (F1 of round 7). With
        ``identity``, its full ID, the words name that ID, and only when the engine shows exactly it under the entry's name right before."""
        words = self.act_words(verb, entry, seconds, identity)
        if identity is not None:
            shown = self._send(["inspect", "--format", "{{.Id}}", entry.name], timeout=min(timeout, DEFAULT_SECONDS), sudo=sudo)
            if (shown.returncode, shown.stdout, shown.stderr) != (0, f"{identity}\n", ""):
                raise refuse(self.registry, OWNERSHIP_REFUSED)
        if not self.owned(entry, sudo=sudo):
            raise refuse(self.registry, OWNERSHIP_REFUSED)
        return self._send(words, timeout=timeout, sudo=sudo)

    def stop(self, entry: run_registry.Entry, seconds: int, *, timeout: float, sudo: bool = False) -> CompletedProcess[str]:
        """A planned ``docker stop`` of the run's own registered container ``entry`` with a grace period of ``seconds`` (F3 of round 7); its removal stays the
        cleaner's."""
        return self.act("stop", entry, timeout=timeout, sudo=sudo, seconds=seconds)

    def kill(self, entry: run_registry.Entry, *, timeout: float, sudo: bool = False) -> CompletedProcess[str]:
        """A planned ``docker kill`` of the run's own registered container ``entry``."""
        return self.act("kill", entry, timeout=timeout, sudo=sudo)

    def restart(self, project: str, service: str, identity: str, *, timeout: float) -> CompletedProcess[str]:
        """A planned ``docker restart`` of the run's own container of ``service`` of ``project``, by its full ID ``identity`` (``act``):
        the container of the name that the run last gave the service."""
        entry = self.registry.overridden(project, service)
        if entry is None:
            name = self.registry.declared_container(project, service)
            entry = next((entry for entry in project_entries(self.registry, project) if (entry.kind, entry.name) == ("container", name)), None)
        if entry is None:
            raise refuse(self.registry, OWNERSHIP_REFUSED)
        return self.act("restart", entry, timeout=timeout, identity=identity)

    def confirmed(self, verb: str, target: run_registry.Confirmed, *, timeout: float, sudo: bool = False) -> CompletedProcess[str]:
        """A planned stop or start (``run_registry.CONFIRMED_ACTS``) of a container that the run did not make: only one that the owner confirmed for this run
        (``GateState.confirm``), and only when the engine shows exactly its ID right before. Both commands share ``timeout``."""
        deadline = time.monotonic() + timeout
        if verb not in run_registry.CONFIRMED_ACTS or target not in self.registry.state.confirmed:
            raise refuse(self.registry, CONFIRMATION_REFUSED)
        shown = self._send(["inspect", "--format", "{{.Id}}", target.identity], timeout=min(timeout, DEFAULT_SECONDS), sudo=sudo)
        left = deadline - time.monotonic()
        if (shown.returncode, shown.stdout, shown.stderr) != (0, f"{target.identity}\n", "") or left <= 0:
            raise refuse(self.registry, CONFIRMATION_REFUSED)
        return self._send(run_registry.act_words(verb, target), timeout=left, sudo=sudo)

    def docker(
        self,
        *words: str,
        timeout: float,
        declared: Mapping[str, str] | None = None,
        input_text: str | None = None,
        cwd: Path | None = None,
        check: bool = False,
        sudo: bool = False,
    ) -> CompletedProcess[str]:
        """Run ``docker --host <endpoint> <words>`` with the gate's environment (``sudo``: under ``sudo -n``, which resets the environment, so the endpoint is
        Docker's own option). A stop or removal is no form of ``FORMS``: it goes through ``act`` or ``destroy``. Both streams are the bytes that the process
        wrote, as of every process that the gate starts (``launcher_of``)."""
        found = self.checked_words(words, sudo)
        return self._send(found, timeout=timeout, declared=declared, input_text=input_text, cwd=cwd, check=check, sudo=sudo)

    def _send(self, words: list[str], *, timeout: float, sudo: bool = False, **options: Any) -> CompletedProcess[str]:
        declared = options.pop("declared", None)
        endpoint = self.endpoint()
        environment = self.environment(endpoint, declared)
        command = ["--host", endpoint, *words]
        start = launcher_of(self.module)
        given = {name: value for name, value in options.items() if value not in (None, False)}
        program, arguments = ("sudo", ["-n", "docker", *command]) if sudo else ("docker", command)
        done = start(program, arguments, env=environment, timeout=timeout, **given)
        # A runner scans what its cleanup's commands wrote to standard error, and no answer of the cleaner carries it.
        self.registry.state.errors.append(done.stderr)
        return done

    def destroy(self, entry: run_registry.Entry, verb: str, *, timeout: float, sudo: bool = False, identity: str | None = None) -> CompletedProcess[str]:
        """The cleaner's stop or removal of the Docker resource of ``entry`` (rule G2), after the checks of ``act_words``; the cleaner has read the name itself.
        ``identity`` names the resource by the full ID that the run recorded when it made it (``owned_removal.remove_proven``), so no later one of its name.
        When the record then refuses, nothing is sent and the name is reported as possibly left behind."""
        if verb not in ("stop", "remove"):
            raise refuse(self.registry, DESTRUCTIVE_REFUSED, entry)
        words = self.act_words(verb, entry, identity=identity)
        try:
            return self._send(words, timeout=timeout, sudo=sudo)
        except GateRefused:
            self.registry.state.left.add(entry)
            raise

    def built(self, built: Any, *, timeout: float) -> tuple[int, str, str]:
        """Start one command that ``compose_model`` built for a typed launch, as ``docker --host <endpoint>`` and its words: it must be ``docker`` and a
        Docker subcommand with its arguments, and its frozen environment must be exactly the gate's for the record's endpoint with the target's declared
        variables, else it is refused."""
        words = list(built.words)
        endpoint = self.endpoint()
        if words[:1] != ["docker"]:
            raise refuse(self.registry, WORDS_REFUSED)
        found = self.checked_words(words[1:])
        # The whole environment is the run record's (F5 of round 7). A typed command that holds any other value is refused, and the process gets the gate's own.
        expected = self.environment(endpoint, dict(built.declared))
        if dict(built.environment) != expected:
            raise refuse(self.registry, VARIABLES_REFUSED)
        done = launcher_of(self.module)("docker", ["--host", endpoint, *found], env=expected, timeout=timeout)
        return done.returncode, done.stdout, done.stderr

    def _started(
        self,
        program: str,
        words: Sequence[str],
        environment: Mapping[str, str],
        *,
        timeout: float,
        cwd: Path | None = None,
        sudo: bool = False,
    ) -> CompletedProcess[str]:
        """Start the program ``program`` of ``STARTERS``, which starts Docker itself, with the words and the environment that a typed start built. Under
        ``sudo`` the endpoint is sudo's own assignment, no ``env`` wrapper."""
        path = STARTERS[program]
        given: dict[str, Any] = {} if cwd is None else {"cwd": cwd}
        if sudo:
            assigned = [f"{name}={value}" for name, value in sorted(environment.items()) if name not in ("PATH", "HOME")]
            return launcher_of(self.module)("sudo", ["-n", *assigned, path, *words], env=environment, timeout=timeout, **given)
        return launcher_of(self.module)(path, list(words), env=environment, timeout=timeout, **given)

    def guarded(self, project: object) -> None:
        """Refuse a start of ``project`` through the start guard unless the run record holds the project and its trial project (``guarded_projects``): the
        guard creates in both, and the cleanup and its read-back cover only what is registered."""
        projects = run_registry.guarded_projects(project) if isinstance(project, str) else ()
        if not projects or not all(recorded_project(self.registry, one) for one in projects):
            raise refuse(self.registry, PROJECT_REFUSED)

    def project_environment(self, declared: Mapping[str, str]) -> tuple[str, dict[str, str]]:
        """The project that a group command or the host starter works on and the command's whole environment, from the caller's variables of
        ``GROUP_VARIABLES``. The project is the one Compose variable of a command, so it is the gate's own: a run declares none (``RunContext``)."""
        variables = checked_variables(self.registry, declared, GROUP_VARIABLES)
        project = variables.pop(PROJECT_VARIABLE, None)
        if project is None:
            raise refuse(self.registry, PROJECT_REFUSED)
        return project, {**self.environment(self.endpoint(), variables, GROUP_VARIABLES), PROJECT_VARIABLE: project}

    def group(
        self, action: str, group: str, *, make: bool, declared: Mapping[str, str], timeout: float, only: Sequence[str] | None = None
    ) -> CompletedProcess[str]:
        """The group command of the run's own project, by ``make group-<action>`` or by its module. Every word is the gate's own but the group's plain name
        and, for a ``down``, the plain names of ``only``: the services that the run's ledger recorded that it started, at least one. It is started only when
        all of the project that it can reach is proved the run's own (``touched``), and an ``up`` only when the run record holds its trial project too."""
        named = list(only or ())
        plain = isinstance(group, str) and all(isinstance(name, str) and GROUP.fullmatch(name) is not None for name in (group, *named))
        if action not in GROUP_ACTIONS or not plain or (action == "down") is not bool(named):
            raise refuse(self.registry, WORDS_REFUSED)
        project, environment = self.project_environment(declared)
        if any("$" in value for value in declared.values()):
            # ``make`` expands a variable of its environment.
            raise refuse(self.registry, VARIABLES_REFUSED)
        if action == "up":
            self.guarded(project)
        self.touched(project, GROUP_ACTIONS[action], ())
        if make:
            # ``ONLY`` is always on the command line of a stop: there it wins over any variable of an environment.
            chosen = [f"ONLY={' '.join(named)}"] if action == "down" else []
            return self._started("make", ["--no-print-directory", "-C", str(ROOT), f"group-{action}", f"GROUP={group}", *chosen], environment, timeout=timeout)
        chosen = [word for name in named for word in ("--only", name)]
        return self._started("python", ["-m", GROUPS, action, group, *chosen], environment, timeout=timeout, cwd=ROOT)

    def starter(self, *, declared: Mapping[str, str], timeout: float) -> CompletedProcess[str]:
        """One call of the host starter, which runs each waiting request of the code location and ends, as the host's one-shot unit does. No word is the
        caller's: the folders of the requests and of the results are those of ``host.env`` in the declared Compose folder, where the last line of a name
        holds. It can start and stop, so it is started only when all of the project that it can reach is proved the run's own (``touched``) and the run
        record holds the trial project too (``guarded``). Those reads take part of ``timeout``: the call gets what is left, and none is made with nothing
        left."""
        deadline = time.monotonic() + timeout
        project, environment = self.project_environment(declared)
        self.guarded(project)
        try:
            lines = (Path(environment.get("STACK_COMPOSE_DIRECTORY", "")) / "host.env").read_text().splitlines()
        except (OSError, ValueError) as error:
            raise refuse(self.registry, WORDS_REFUSED) from error
        settings = dict(line.split("=", 1) for line in lines if "=" in line)
        folders = [settings.get(name, "") for name in STARTER_FOLDERS]
        if not all(Path(folder).is_absolute() for folder in folders):
            raise refuse(self.registry, WORDS_REFUSED)
        for action in GROUP_ACTIONS.values():
            self.touched(project, action, ())
        words = ["-m", HOST_STARTER, "--requests", folders[0], "--results", folders[1]]
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutExpired("python", timeout)
        return self._started("python", words, environment, timeout=left, cwd=ROOT)

    def playbook(
        self,
        playbook: Path,
        variables: Path,
        *,
        diff: bool = False,
        cwd: Path,
        declared: Mapping[str, str],
        path_first: Path | None = None,
        timeout: float,
    ) -> CompletedProcess[str]:
        """A deploy of ``playbook`` on this computer with the extra variables of the JSON file ``variables`` and the gate's own value last (``last_values``).
        A file that can change the deploy's Docker command is refused (``command_problems``), and so is one that names a project that the run record does not
        hold with its trial project (``guarded``). ``path_first`` is a folder of the run's stand-ins of host tools that the path searches first: it holds
        nothing but the names of ``STAND_INS``. The folder of the start guard's code is the gate's own value: it holds what checks a start."""
        endpoint = self.endpoint()
        environment = {**self.environment(endpoint, declared, PLAYBOOK_VARIABLES), "ANSIBLE_MODULE_UTILS": str(GUARD_FOLDER)}
        if not playbook.is_absolute() or not variables.is_absolute():
            raise refuse(self.registry, WORDS_REFUSED)
        try:
            given = json.loads(variables.read_text())
            held = set() if path_first is None else set(os.listdir(path_first))
        except (OSError, ValueError) as error:
            raise refuse(self.registry, PROGRAM_REFUSED) from error
        if not isinstance(given, dict) or command_problems(given) or not held <= STAND_INS:
            raise refuse(self.registry, PROGRAM_REFUSED)
        if DEPLOY_PROJECT in given:
            self.guarded(given[DEPLOY_PROJECT])
        if path_first is not None:
            if not path_first.is_absolute() or ":" in str(path_first):
                raise refuse(self.registry, PROGRAM_REFUSED)
            environment["PATH"] = f"{path_first}:{environment['PATH']}"
        last = json.dumps(last_values(endpoint), sort_keys=True)
        words = ["-v", *(["--diff"] if diff else []), "-i", "localhost,", "--extra-vars", f"@{variables}", str(playbook), "--extra-vars", last]
        return self._started("ansible-playbook", words, environment, timeout=timeout, cwd=cwd)

    def admission(
        self,
        group: str,
        limits: Path,
        *,
        local: Path,
        available_mib: int | None = None,
        running: str | None = None,
        sudo: bool = False,
        timeout: float,
    ) -> CompletedProcess[str]:
        """The admission command on ``group`` with the limits file ``limits``, which reads Docker itself. ``available_mib`` and ``running`` (names with commas
        between them, or empty) state the host in place of a read. ``local`` is the run's own folder for the decision that it keeps (``LOCAL_FOLDER``)."""
        names = "" if running is None else running
        plain = (
            isinstance(group, str) and GROUP.fullmatch(group) and isinstance(names, str) and all(GROUP.fullmatch(name) for name in names.split(",") if names)
        )
        if not plain or not limits.is_absolute() or not local.is_absolute() or not (available_mib is None or whole_number(available_mib)):
            raise refuse(self.registry, WORDS_REFUSED)
        words = [*(["-B"] if sudo else []), "-m", ADMISSION, group, "--limits", str(limits)]
        words += [] if available_mib is None else ["--available-mib", str(available_mib)]
        words += [] if running is None else ["--running", running]
        environment = self.environment(self.endpoint(), {LOCAL_FOLDER: str(local)}, ADMISSION_VARIABLES)
        return self._started("python", words, environment, timeout=timeout, cwd=ROOT, sudo=sudo)

    def sampler(
        self,
        output: Path,
        *,
        max_seconds: int,
        interval_seconds: int | None = None,
        interrupted_in: Path | None = None,
        sudo: bool = False,
        timeout: float,
    ) -> CompletedProcess[str]:
        """The capacity sampler, which reads Docker itself, with its samples in ``output``. With ``interrupted_in`` a shell of the gate's own text keeps its
        output in that folder (``out.txt``, ``err.txt``), interrupts it once the file holds 5 lines and prints its exit code, one number. The count's braces
        keep away the shell's own error for a file that is not there yet: a shell opens ``< file`` before it applies a ``2>`` that stands after it. Under
        ``sudo`` that shell and the sampler are root's, and so is each file that they make."""
        numbers = [max_seconds] if interval_seconds is None else [max_seconds, interval_seconds]
        folder = output if interrupted_in is None else interrupted_in
        if not all(whole_number(number) for number in numbers) or not output.is_absolute() or not folder.is_absolute():
            raise refuse(self.registry, WORDS_REFUSED)
        environment = self.environment(self.endpoint())
        words = ["-B", "-m", SAMPLER, "--output", str(output)]
        words += [] if interval_seconds is None else ["--interval-seconds", str(interval_seconds)]
        words += ["--max-seconds", str(max_seconds)]
        if interrupted_in is None:
            return self._started("python", words, environment, timeout=timeout, cwd=ROOT, sudo=sudo)
        kept = [shlex.quote(str(interrupted_in / name)) for name in ("out.txt", "err.txt")]
        text = (
            f"{shlex.join([STARTERS['python'], *words])} > {kept[0]} 2> {kept[1]} & pid=$!; "
            f'i=0; until [ "$({{ wc -l < {shlex.quote(str(output))}; }} 2>/dev/null || echo 0)" -ge 5 ] || [ $i -ge 600 ]; do i=$((i+1)); sleep 0.2; done; '
            "kill -INT $pid; wait $pid; echo $?"
        )
        return self._started("sh", ["-c", text], environment, timeout=timeout, cwd=ROOT, sudo=sudo)

    def command(
        self,
        args: Sequence[str],
        *,
        timeout: float,
        input_text: str | None = None,
        declared: Mapping[str, str] | None = None,
        cwd: Path | None = None,
    ) -> CompletedProcess[str]:
        """A runner target's command as its whole words: ``docker`` and its words go to ``docker``; any other program goes to ``other``, which starts
        only one of its closed table, with the run context's closed environment and the caller's declared variables, and no daemon."""
        found = list(args)
        if found[:1] == ["docker"]:
            return self.docker(*found[1:], timeout=timeout, input_text=input_text, declared=declared, cwd=cwd)
        if not found:
            raise refuse(self.registry, PROGRAM_REFUSED)
        # The run context without its daemon: a program of ``other`` gets no variable of Docker's.
        context = replace(self.registry.context(), docker=(), unresolved="").declaring(checked_variables(self.registry, declared))
        environment = dict(context.environment())
        given = {name: value for name, value in (("input_text", input_text), ("cwd", cwd)) if value}
        return other(self.module, found[0], found[1:], timeout=timeout, env=environment, registry=self.registry, **given)

    def host_read(self, program: str, *words: str, timeout: float) -> CompletedProcess[str]:
        """Read a file of the host under ``sudo -n`` with one program of ``HOST_READERS`` (its key there, never a path of the caller's): the deployed files
        that only the privileged user reads. It starts no Docker, but it is a sudo helper, so it is the gate's too, with the gate's closed environment."""
        if program not in HOST_READERS or any(not isinstance(word, str) or word.startswith("-") for word in words):
            raise refuse(self.registry, PROGRAM_REFUSED)
        environment = self.environment(self.endpoint())
        return launcher_of(self.module)("sudo", ["-n", HOST_READERS[program], *words], env=environment, timeout=timeout)

    def apart(self, timeout: float, *, sudo: bool = False) -> GateDocker:
        """The gate as the runners' Docker adapter (``run_registry.TwoStreams``) under ``timeout``: a cleaner's reads and its stops and removals."""
        return GateDocker(self, timeout, sudo=sudo)

    def reader(self, timeout: float, *, sudo: bool = False) -> GateReader:
        """The gate as a reader that gives standard error apart (``run_registry.Reader``)."""
        return GateReader(self, timeout, sudo=sudo)


# The programs that start Docker themselves, each by its fixed path: this project's Python (the admission dispatcher, the group commands, the host starter,
# the capacity sampler), make (the group targets), the shell of the sampler's interrupted run and a deploy's playbook. Only the gate's typed starts use them.
STARTERS = {
    "python": str(ROOT / ".venv" / "bin" / "python"),
    "make": "make",
    "sh": "/bin/sh",
    "ansible-playbook": str(ROOT / ".venv" / "bin" / "ansible-playbook"),
}
ADMISSION, SAMPLER, GROUPS = "scripts.stack.admission", "scripts.stack.capacity_sampler", "scripts.stack.groups"
HOST_STARTER = "scripts.stack.host_starter"
STARTING_MODULES = (ADMISSION, SAMPLER, GROUPS, HOST_STARTER)
# The settings of ``host.env`` that name the folders of the host starter's requests and results.
STARTER_FOLDERS = ("START_REQUESTS_ACCESS_DIR", "START_RESULTS_ACCESS_DIR")
GROUP = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,62}")
# What the folder of a deploy's stand-ins of host tools holds: the stand-in of ``tailscale`` and the status that it prints.
STAND_INS = frozenset({"tailscale", "status.json"})


def whole_number(value: object) -> bool:
    return type(value) is int and value >= 0


# The programs that read a host's deployed files under sudo (``Gate.host_read``), each by its fixed path.
HOST_READERS = {"cat": "/usr/bin/cat", "sha256sum": "/usr/bin/sha256sum"}


def service_containers(registry: run_registry.Registry, project: str, service: str) -> set[str]:
    """The container names that ``service`` of ``project`` has or had: the name that the project's files give it, the generated one, its last recreate's and
    each earlier recreate's (a launch name of the service)."""
    names = {registry.declared_container(project, service), run_registry.generated_container(project, service)}
    overridden = registry.overridden(project, service)
    if overridden is not None:
        names.add(overridden.name)
    fresh = re.compile(rf"{re.escape(service)}-{re.escape(registry.run)}-[0-9a-f]{{8}}")
    return names | {entry.name for entry in registry.entries("container") if fresh.fullmatch(entry.name)}


class GateReader:
    """A reader of the gate (``run_registry.Reader``): the exit code, standard output and standard error of each command."""

    def __init__(self, gate: Gate, timeout: float, *, sudo: bool = False) -> None:
        self.gate = gate
        self.timeout = timeout
        self.sudo = sudo

    def __call__(self, words: list[str], *seconds: float) -> tuple[int, str, str]:
        done = self.gate.docker(*words, timeout=seconds[0] if seconds else self.timeout, sudo=self.sudo)
        return done.returncode, done.stdout, done.stderr


class GateDocker(run_registry.Gated):
    """The gate as the shared cleaner's Docker (``run_registry.Gated``): reads through ``docker``, a stop or removal of an entry through ``destroy``."""

    def __init__(self, gate: Gate, timeout: float, *, sudo: bool = False) -> None:
        super().__init__(GateReader(gate, timeout, sudo=sudo))
        self.gate = gate
        self.timeout = timeout
        self.sudo = sudo

    def destroy(self, entry: run_registry.Entry, verb: str, identity: str | None = None) -> tuple[int, str]:
        done = self.gate.destroy(entry, verb, timeout=self.timeout, sudo=self.sudo, identity=identity)
        return (done.returncode or 1, "") if done.stderr else (done.returncode, done.stdout)


# The other programs that the runners start (``other``), each by the exact word that its call site writes, with the words that it may have: exactly these, or
# these and then any (``MORE``) or one or more paths (``PATHS``). None starts Docker. This project's Python runs only the shared Nessie helper's text and the
# listed modules; ``tests.e2e.stack_caddy reach`` only connects to ports.
MORE = "..."
PATHS = "<paths>"
# The text of the shared Nessie helper (``tests.fast.nessie_host``). ``words_listed`` reads it from that module when the run's runner has imported it: an
# import here would make the helper a file of every runner on a host (their ``RUNNER_FILES``).
NESSIE_HELPER = "tests.fast.nessie_host"
SCRIPTS: tuple[tuple[str, ...], ...] = (
    ("-c", NESSIE_HELPER, MORE),
    ("-m", "scripts.sample.candidates", MORE),
    ("-m", "scripts.stack.caddy", "render", MORE),
    ("-m", "scripts.stack.limits", "render"),
    ("-m", "tests.e2e.stack_caddy", "reach", MORE),
)
PROGRAMS: dict[str, tuple[tuple[str, ...], ...]] = {
    "aws": (("--version",), ("s3", "cp", MORE)),
    "cat": (("/proc/net/fib_trie",), ("/proc/net/if_inet6",)),
    "curl": (("--version",),),
    "ifconfig": ((),),
    "ip": (("-o", "-4", "addr", "show"), ("-o", "addr", "show")),
    "netstat": (("-in", "-f", "inet"),),
    "ssh": ((MORE,),),
    "stat": (("-f", "%Lp %u", PATHS), ("-c", "%a %u", PATHS)),
    ".venv/bin/python": SCRIPTS,
    STARTERS["python"]: SCRIPTS,
    sys.executable: SCRIPTS,
}
# The settings that ``ssh`` may have before its host (``scripts.infra.host.ssh_arguments``): none starts a program here.
SSH_SETTINGS = frozenset({"BatchMode", "ConnectTimeout", "LogLevel", "StrictHostKeyChecking", "UserKnownHostsFile"})
# The further settings of a connection that trusts one approved host key (``scripts.infra.host.ssh_arguments`` with a connection), each at its one value: none
# of them starts a program or reads a file that holds a setting. Such a connection reads no settings file (``-F /dev/null``, before every setting).
PINNED_SETTINGS = {
    "NoHostAuthenticationForLocalhost": "no",
    "GlobalKnownHostsFile": "/dev/null",
    "HostKeyAlgorithms": "ssh-ed25519",
    "UpdateHostKeys": "no",
    "VerifyHostKeyDNS": "no",
    "KnownHostsCommand": "none",
    "CheckHostIP": "no",
    "ControlMaster": "no",
    "ControlPath": "none",
}
NO_SETTINGS_FILE = ("-F", "/dev/null")


def ssh_words(words: Sequence[str]) -> bool:
    """Whether ``words`` are settings of ``SSH_SETTINGS`` or ``PINNED_SETTINGS``, each as ``-o <name>=<value>``, after ``NO_SETTINGS_FILE`` or nothing, then the
    host and then the command that runs on it. OpenSSH reads an option after the host as its own too, so the first word there is none."""
    index = len(NO_SETTINGS_FILE) if tuple(words[: len(NO_SETTINGS_FILE)]) == NO_SETTINGS_FILE else 0
    while index + 1 < len(words) and words[index] == "-o":
        name, equals, value = words[index + 1].partition("=")
        if not equals or (name not in SSH_SETTINGS and PINNED_SETTINGS.get(name) != value):
            return False
        index += 2
    return index < len(words) and not any(word.startswith("-") for word in words[index : index + 2])


def words_listed(words: Sequence[str], listed: Sequence[Sequence[str]]) -> bool:
    """Whether ``words`` are one of ``listed``: exactly its words, or its words before ``MORE`` and then any, or its words before ``PATHS`` and then at least
    one, none of them an option. ``NESSIE_HELPER`` stands for that helper's text."""
    helper = getattr(sys.modules.get(NESSIE_HELPER), "NESSIE_SCRIPT", None)
    for form in (tuple(helper if word == NESSIE_HELPER else word for word in listing) for listing in listed):
        if form[-1:] not in {(MORE,), (PATHS,)}:
            if tuple(words) == form:
                return True
            continue
        rest = words[len(form) - 1 :]
        if tuple(words[: len(form) - 1]) == form[:-1] and (form[-1] == MORE or (rest and not any(word.startswith("-") for word in rest))):
            return True
    return False


def other(module: str, program: str, words: Sequence[str], *, registry: run_registry.Registry | None = None, **options: Any) -> CompletedProcess[str]:
    """Run a program that is no Docker command (ssh, this project's renderers) with the launcher of ``module``: only one of ``PROGRAMS``, by the exact word that
    its call site writes, so no wrapper, link or program of Docker's starts here. An environment that names a daemon is refused too. A refusal goes to the
    state of the run of ``registry``, or of the run of this process (``running``), so it is in that run's report also before the run has a registry."""
    found = [str(word) for word in words]
    listed = PROGRAMS.get(program) if isinstance(program, str) else None
    if listed is None or not words_listed(found, listed) or options.get("shell") or (program == "ssh" and not ssh_words(found)):
        raise refuse(registry, PROGRAM_REFUSED)
    environment = options.get("env")
    if environment is not None and any(str(name).startswith("DOCKER_") for name in environment):
        raise refuse(registry, VARIABLES_REFUSED)
    return launcher_of(module)(program, found, **options)


def gate(registry: run_registry.Registry | None, module: str) -> Gate:
    """The gate of ``registry`` for the module ``module`` (its ``__name__``)."""
    return Gate(registry, module)


ADMITTED = threading.local()


@contextlib.contextmanager
def admitted(registry: run_registry.Registry) -> Iterator[None]:
    """Hold ``registry`` as the run record of the launch that this thread admits (``admitted_launch.admitting``), for ``start_built``."""
    held = getattr(ADMITTED, "registries", [])
    ADMITTED.registries = [*held, registry]
    try:
        yield
    finally:
        ADMITTED.registries = held


def start_built(built: Any, timeout: float, module: str) -> tuple[int, str, str]:
    """Start a typed launch's command (``compose_model.execute``) through the gate of the launch that this thread admits, with the launcher of ``module``.
    Outside such a launch no run record holds the command, so it is refused."""
    held = getattr(ADMITTED, "registries", [])
    if not held:
        raise refuse(None, RECORD_REFUSED)
    return Gate(held[-1], module, holds_launches=False).built(built, timeout=timeout)


def report(state: run_registry.GateState) -> list[str]:
    """The gate's report of a run (rule G4), from its state: each refusal once, by its fixed text, then each Docker name possibly left behind: the names that
    the cleanup left (``Cleaner.left``), each unresolved Docker entry of every registry of the run, and once the gate refused a command for good, each launched
    name that no read proved absent."""
    left = set(state.left)
    for registry in state.registries:
        left |= {entry for entry in registry.unresolved() if entry.kind in run_registry.DOCKER_KINDS}
        if state.failed:
            left |= {
                entry
                for entry in registry.entries(*run_registry.DOCKER_KINDS)
                if entry not in state.gone and not registry.refused(entry) and (registry.cleared(entry) or registry.sent(entry) or registry.owns(entry))
            }
    names = sorted({f"{entry.kind} {entry.name}" for entry in left})
    return [*dict.fromkeys(state.refusals), *(f"{LEFT_PREFIX}{name}" for name in names)]
