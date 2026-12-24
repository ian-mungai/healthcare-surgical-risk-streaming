"""The order of a clean deploy: the steps that a service needs run before the task that starts it, and only the named step starts it.

The order is Ansible's own: its loader (``tests/fast/ansible_load.py``, through ``loads`` after the boundary gate) loads each playbook of the snapshot as
Ansible runs it, each role's dependencies first, each static import and each dynamic include with the variables that its tasks run with; a task file's
load is one event, at its first task. The playbooks run in this order: ``ansible/host.yml``, then the launcher's step that gives the host's OpenBao the
external secrets (the intake), the tasks of ``ansible/stack.yml``, the launcher's step that places AIStor's licence, the tasks of ``ansible/storage.yml``,
and the tasks of ``ansible/connection.yml`` (the launcher runs the steps between the playbooks in ``host_up``, which ``test_host_commands`` holds). A
service starts at the first ``start.yml`` that names it, or that names none and so starts every service that is not left out
(``compose_stack_start_except``); every start counts, since only a run decides a condition. Whether a service's secret files and the settings that their
paths read are in place is not modelled here: the one start module checks them in the call that starts the services
(``compose_stack/library/compose_start.py``), ``tests/fast/test_start_guard.py`` proves that nothing else starts a service and
``tests/slow/test_start_guard.py`` runs it. On a redeploy a replaced file
starts the service again, which ``stale_services`` holds for configs and for file secrets and ``test_compose_stack_start`` holds as the Compose command.
"""

from __future__ import annotations

import configparser
import itertools
import json
import re
import tempfile
import traceback
import unittest
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from replay.service.run_record import parse_run_record
from scripts.stack.groups import GATED_SERVICES
from scripts.stack.yaml_text import load_yaml
from tests.fast.git_fixture import ScanRefusal
from tests.fast.snapshot_gate import ABSOLUTE
from tests.fast.test_vm_target_switches import host_groups, loads, scratch_ansible, snapshot, track
from tests.fast.tool_answers import DEFAULT_HOST, compose_model, host_variables

PLANTED = "plantedsecretvalue"


def roles() -> Path:
    """The roles of the extracted snapshot of the index (``snapshot``): every file that this order reads is the staged one, never the work tree's."""
    return snapshot() / "ansible" / "roles"


# The launcher's intake writes the external secrets into the host's OpenBao after the host playbook made OpenBao and its policies, and before the stack playbook
# pulls the images with the Docker Hub token that the intake stored.
INTAKE_STEP = ("launcher", "place_external_secrets")
# AIStor's licence is placed by the launcher too, between the stack playbook and the AIStor step: it reads the licence in the owner's OpenBao and pipes it on.
LICENCE_STEP = ("launcher", "place_aistor_licence")
# The connection step reads AIStor's key for Airbyte from two files that the stack playbook made, after the AIStor step made the account.
CONNECTION_STEP = ("airbyte", "connection.yml")
STORAGE_NAME = "compose_stack_storage_services"
# The root file of Compose's model, which a failed check of the model names.
MODEL = "compose/compose.yml"
STREAM_NAME = "compose_stack_stream_services"
LAKE_NAME = "compose_stack_lake_services"
DEFERRED = "{{ compose_stack_orchestration_services + " + STORAGE_NAME + " + " + STREAM_NAME + " + " + LAKE_NAME + " }}"
LAKE = "lake"
LAKE_PROFILE_NAME = "compose_stack_lake_profile"
GATED_LISTS = "compose_stack_lake_services + compose_stack_orchestration_services + compose_stack_stream_services"
BUCKET_READY = "(compose_stack_aistor_bucket_check | default({})).bucket_ready | default(false) is sameas true"
DEFERRED_NAMES = ("compose_stack_orchestration_services", STORAGE_NAME, STREAM_NAME, LAKE_NAME)


@dataclass
class Event:
    role: str
    file: str
    vars: dict[str, Any] = field(default_factory=dict)
    at: int = field(default=0, compare=False)
    tasks: list[tuple[int, dict[str, Any]]] = field(default_factory=list, compare=False)


def order_records() -> dict[str, list[dict[str, Any]]]:
    """The tasks that Ansible's own loader loads for each playbook of the snapshot (``loads``: static imports, dynamic includes, roles and their
    dependencies, each in the order that Ansible runs them, after the boundary gate), without the handlers, by the playbook that Ansible runs: the plays
    of a playbook that it imports (``import_playbook``) are its own."""
    found: dict[str, list[dict[str, Any]]] = {}
    for record in loads():
        if record["kind"] == "play":
            found.setdefault(record["playbook"], [])
        elif record["kind"] == "task" and not record["handler"]:
            found[record["playbook"]].append(record)
    return found


def place(file: str) -> tuple[str, str]:
    """``(role, task file)`` of a file relative to ``ansible/``: ``("", playbook)`` for a playbook's own tasks."""
    parts = Path(file).parts
    return (parts[1], Path(*parts[3:]).as_posix()) if len(parts) > 3 and parts[0] == "roles" and parts[2] == "tasks" else ("", file)


def play_events(name: str, counter: Iterator[int] | None = None) -> list[Event]:
    """Each load of a task file in the playbook ``name``, in Ansible's order, with the variables that its first task runs with: the file of an import or
    include takes the import's or include's variables, so a start names its services wherever it is loaded from. Each task of a load is kept with its
    place in the run (``counter``, one number for each task in Ansible's order), and the load with the place of its first task."""
    counter = counter if counter is not None else itertools.count()
    events: list[Event] = []
    loaded: dict[tuple[str, int], Event] = {}
    for record in order_records().get(name, []):
        at = next(counter)
        key = (record["file"], record["load"])
        if key not in loaded:
            loaded[key] = Event(*place(record["file"]), dict(record["vars"]), at)
            events.append(loaded[key])
        loaded[key].tasks.append((at, record))
    return events


def file_tasks(relative: str) -> list[dict[str, Any]]:
    """The tasks of the file ``relative`` (to ``ansible/``) at its first load, as Ansible's loader gives them: each one's own keys."""
    records = [record for each in order_records().values() for record in each if record["file"] == relative]
    first = [record for record in records if record["load"] == records[0]["load"]] if records else []
    return [record["own"] | {"when": record["when"]} if record["when"] else record["own"] for record in first]


def playbook_events() -> list[Event]:
    """Every playbook with the launcher's steps between them: host, intake, stack, licence, AIStor and connection, in the order ``host_up`` runs them."""
    counter = itertools.count()
    events: list[Event] = []
    for step in ("host.yml", INTAKE_STEP, "stack.yml", LICENCE_STEP, "storage.yml", "connection.yml"):
        events += [Event(*step, at=next(counter))] if isinstance(step, tuple) else play_events(step, counter)
    return events


def written_tasks(relative: str) -> list[dict[str, Any]]:
    """The tasks of the file ``relative`` (to ``ansible/``) of the snapshot as it writes them, of a playbook those of its first play: the blocks and rescues
    stay whole, which Ansible's loader gives task by task."""
    document: Any = load_yaml((snapshot() / "ansible" / relative).read_text())
    written = document[0].get("tasks", document)
    return [task for task in written if isinstance(task, dict)]


def service_names() -> set[str]:
    """Each service of Compose's full model of the snapshot (``compose_model``, resolved with the host's synthetic settings)."""
    return set(compose_model(snapshot())["services"])


def variable(name: str) -> Any:
    """The variable ``name`` as Ansible gives it to the host of the default inventory (``DEFAULT_HOST``) of the snapshot (``host_variables``)."""
    return host_variables(snapshot(), *DEFAULT_HOST)[name]


def composed(relative: str) -> yaml.Node | None:
    """The node tree of the snapshot's YAML file ``relative`` (to the repository), or None when the snapshot does not hold it."""
    path = snapshot() / relative
    return yaml.compose(path.read_text(), Loader=yaml.CSafeLoader) if path.is_file() else None


def entry(node: yaml.Node | None, name: str) -> tuple[yaml.Node, yaml.Node] | None:
    """The last key and value of ``name`` in the mapping ``node``, as the strict reader keeps the last of a repeated key; None when it holds none."""
    pairs = [(key, value) for key, value in node.value if isinstance(key, yaml.ScalarNode) and key.value == name] if isinstance(node, yaml.MappingNode) else []
    return pairs[-1] if pairs else None


# Ansible's default ``yaml_valid_extensions``, the suffixes of a variables file in their order.
VARIABLE_SUFFIXES = (".yml", ".yaml", ".json")


def variable_suffixes() -> tuple[str, ...]:
    """The suffixes of a variables file in the order that Ansible tries them: none, then each of ``yaml_valid_extensions`` of the snapshot's
    ``ansible/ansible.cfg`` (``VARIABLE_SUFFIXES`` when it sets none)."""
    settings = configparser.ConfigParser(interpolation=None)
    config = snapshot() / "ansible" / "ansible.cfg"
    settings.read_string(config.read_text() if config.is_file() else "")
    written = settings.get("defaults", "yaml_valid_extensions", fallback="")
    return ("", *([part.strip() for part in written.split(",") if part.strip()] or VARIABLE_SUFFIXES))


def variable_files(folder: str, name: str) -> list[str]:
    """The files of ``ansible/<folder>`` that Ansible loads for the group or host ``name``, the strongest first: as its loader's ``find_vars_files``
    finds them, only the first that exists of ``name`` (a folder or a file), ``name.yml``, ``name.yaml`` and ``name.json`` (in the order of
    ``variable_suffixes``), and of a folder each file at any depth with no suffix or one of those (``folder_files``), a later name winning."""
    base = snapshot() / "ansible" / folder
    first = next((base / f"{name}{suffix}" for suffix in variable_suffixes() if (base / f"{name}{suffix}").exists()), None)
    found = [] if first is None else folder_files(first) if first.is_dir() else [first]
    return [str(path.relative_to(snapshot())) for path in reversed(found)]


def folder_files(folder: Path) -> list[Path]:
    """The files of a variables folder in Ansible's order: sorted by name, never a hidden file or a backup (``~``), a folder with no suffix read in
    turn, a file only with no suffix or one of ``variable_suffixes``."""
    found: list[Path] = []
    for path in sorted(folder.iterdir()):
        if path.name.startswith(".") or path.name.endswith("~"):
            continue
        if path.is_dir() and not path.suffix:
            found += folder_files(path)
        elif path.is_file() and path.suffix in variable_suffixes():
            found.append(path)
    return found


def inventory_entries(node: yaml.Node | None, name: str, depth: int = 0) -> list[yaml.Node]:
    """The mapping of each entry of the group ``name`` in the inventory tree ``node`` (the inventory's mapping of top-level groups, or a group's
    ``children``), at any depth, in the order the file writes them."""
    found: list[yaml.Node] = []
    for key, value in node.value if isinstance(node, yaml.MappingNode) and depth < 16 else []:
        found += [value] if isinstance(key, yaml.ScalarNode) and key.value == name else []
        children = entry(value, "children")
        found += inventory_entries(children[1], name, depth + 1) if children else []
    return found


def variable_place(name: str) -> str:
    """``file:line`` of the declaration of the variable ``name`` that Ansible uses for the host of the default inventory (``DEFAULT_HOST``): the first that
    declares it in the order of Ansible's variable manager (``VARIABLE_PRECEDENCE``), which ``ansible-inventory --host`` answers with, the strongest
    first: the host's ``host_vars`` files, the host's entry in the inventory, the ``group_vars`` files of each other group that holds the host,
    ``group_vars/all``, then each group's ``vars`` in the inventory (``all`` last), of a group that the inventory declares more than once the last
    declaration, which Ansible's inventory reads last; the host's groups in the order that Ansible's own variable manager
    merges them (``host_groups``: by depth, ``ansible_group_priority`` and name), the strongest first, and of each, only the files that
    Ansible loads (``variable_files``). Line 0 of ``ansible/group_vars/all.yml`` when none does. A failed check of a variable names this place and a
    fixed reason, never the names that the staged value holds."""
    inventory, host = f"ansible/{DEFAULT_HOST[0]}", DEFAULT_HOST[1]
    groups = host_groups(*DEFAULT_HOST)
    tree = composed(inventory)
    nodes = {group: inventory_entries(tree, group) for group in groups}
    others = [group for group in groups if group != "all"]
    group_files = [*(file for group in others for file in variable_files("group_vars", group)), *variable_files("group_vars", "all")]
    candidates = [(file, composed(file)) for file in variable_files("host_vars", host)]
    candidates += [
        (inventory, found[1]) for group in groups for node in reversed(nodes[group]) if (hosts := entry(node, "hosts")) and (found := entry(hosts[1], host))
    ]
    candidates += [(file, composed(file)) for file in group_files]
    candidates += [(inventory, found[1]) for group in groups for node in reversed(nodes[group]) if (found := entry(node, "vars"))]
    for file, node in candidates:
        if declared := entry(node, name):
            return f"{file}:{declared[0].start_mark.line + 1}"
    return "ansible/group_vars/all.yml:0"


def held(condition: bool, place: str, reason: str) -> None:
    """Fail by ``place`` and the fixed ``reason`` when ``condition`` is false: a failure never shows a staged value or member."""
    if not condition:
        raise AssertionError(f"{place}: {reason}")


def task_place(relative: str, index: int) -> str:
    """``file:line`` of the task at ``index`` of the task file ``relative`` (to ``ansible/``) of the snapshot; line 0 when the file is not a list of
    that many tasks."""
    node = composed(f"ansible/{relative}")
    tasks = node.value if isinstance(node, yaml.SequenceNode) else []
    return f"ansible/{relative}:{tasks[index].start_mark.line + 1 if 0 <= index < len(tasks) else 0}"


def named_services(event: Event) -> list[str] | None:
    """The services that a start names: a list, or one of the variables of the services that start apart, or None when it names none."""
    named = event.vars.get("compose_stack_start_services")
    for name in DEFERRED_NAMES:
        if named == "{{ " + name + " }}":
            named = list(variable(name))
    if named is not None and not isinstance(named, list):
        raise AssertionError("a start must name its services as a list or by one of the four variables, or leave them out")
    return named


def start_positions(events: list[Event]) -> dict[str, int]:
    """The position of the first ``start.yml`` that starts each service; every start counts, since only a run decides a condition."""
    services = service_names()
    left_out_name = "compose_stack_orchestration_services"
    first: dict[str, int] = {}
    for position, event in enumerate(events):
        if event.file != "start.yml":
            continue
        named = named_services(event)
        excluded = event.vars.get("compose_stack_start_except")
        left_out: set[str] = set()
        if excluded == "{{ " + left_out_name + " }}":
            left_out = set(variable(left_out_name))
        elif excluded == DEFERRED:
            left_out = {service for name in DEFERRED_NAMES for service in variable(name)}
        if excluded not in (None, "{{ " + left_out_name + " }}", DEFERRED):
            raise AssertionError("a start leaves services out only through the orchestration variable or the orchestration, storage, stream and lake variables")
        started = set(named) if named else services - left_out
        for service in started:
            first.setdefault(service, position)
    return first


class DeployOrderTest(unittest.TestCase):
    def test_the_intake_runs_after_openbao_has_its_policies_and_the_intake_script_and_before_the_images_are_pulled_with_the_stored_token(self) -> None:
        events = playbook_events()
        position = {
            key: events.index(next(event for event in events if (event.role, event.file) == key))
            for key in (
                ("openbao", "prepare.yml"),
                ("openbao", "bootstrap.yml"),
                ("openbao", "intake_script.yml"),
                INTAKE_STEP,
                ("compose_stack", "pull_images.yml"),
            )
        }
        openbao_start = next(
            index for index, event in enumerate(events) if event.file == "start.yml" and "openbao" in (event.vars.get("compose_stack_start_services") or [])
        )
        self.assertLess(position[("openbao", "prepare.yml")], openbao_start, "OpenBao reads its admin secret ID file at its first start")
        self.assertLess(openbao_start, position[("openbao", "bootstrap.yml")], "the policies and roles are made on a running server")
        self.assertLess(position[("openbao", "bootstrap.yml")], position[INTAKE_STEP])
        self.assertLess(position[("openbao", "intake_script.yml")], position[INTAKE_STEP])
        self.assertLess(position[INTAKE_STEP], position[("compose_stack", "pull_images.yml")])

    def test_the_grafana_password_is_made_from_the_running_openbao_before_grafana_starts(self) -> None:
        events = playbook_events()
        grafana = next(index for index, event in enumerate(events) if (event.role, event.file) == ("compose_stack", "grafana_password.yml"))
        bootstrap = next(index for index, event in enumerate(events) if (event.role, event.file) == ("openbao", "bootstrap.yml"))
        self.assertGreater(grafana, bootstrap)
        self.assertLess(grafana, start_positions(events)["grafana"])

    def test_the_storage_service_starts_alone_after_the_licence_is_placed_and_checked_and_after_its_credential_files_and_no_other_start_names_it(self) -> None:
        events = playbook_events()
        starts = start_positions(events)
        positions = {(event.role, event.file): index for index, event in reversed(list(enumerate(events)))}
        held(variable(STORAGE_NAME) == ["aistor"], variable_place(STORAGE_NAME), "the storage variable names other services than AIStor")
        for service in variable(STORAGE_NAME):
            with self.subTest(service):
                self.assertGreater(starts[service], positions[LICENCE_STEP], "the launcher places the licence before the AIStor step starts the server")
                self.assertGreater(starts[service], positions[("compose_stack", "aistor_licence.yml")])
                self.assertGreater(starts[service], positions[("compose_stack", "aistor_credentials.yml")])
                self.assertGreater(
                    starts[service], positions[("compose_stack", "aistor_licence_script.yml")], "the script that places the licence is installed first"
                )
                named = [index for index, event in enumerate(events) if event.file == "start.yml" and service in (named_services(event) or [])]
                self.assertEqual([starts[service]], named, "only the storage step names the service")
        general = [event for event in events if event.file == "start.yml" and not named_services(event)]
        self.assertTrue([event.vars.get("compose_stack_start_except") for event in general] == [DEFERRED], "the general start leaves out another list")

    def test_the_code_location_and_its_dependants_start_after_the_airbyte_role_made_its_files_and_the_connection_step_ran(self) -> None:
        events = playbook_events()
        starts = start_positions(events)
        made = max(index for index, event in enumerate(events) if (event.role, event.file) == ("airbyte", "record_client_files.yml"))
        key = min(index for index, event in enumerate(events) if (event.role, event.file) == CONNECTION_STEP)
        self.assertLess(made, key, "the Airbyte role, which makes the route and the policies the connection needs, runs first")
        for service in variable("compose_stack_orchestration_services"):
            with self.subTest(service):
                self.assertGreater(starts[service], key)
        later = {service for name in DEFERRED_NAMES for service in variable(name)}
        for service in service_names() - later:
            with self.subTest(service):
                self.assertLess(starts[service], made, "everything else starts first, so the Airbyte role finds its database and the stack")
        for service in variable(STORAGE_NAME):
            with self.subTest(service):
                self.assertGreater(starts[service], made, "AIStor starts in its own step after the host playbook, and the Airbyte role needs nothing of it")
                self.assertLess(starts[service], key)

    def test_the_aistor_step_is_a_playbook_of_its_own_between_the_host_playbook_and_the_connection_step(self) -> None:
        host_files = {(event.role, event.file) for event in play_events("host.yml")}
        storage_files = {(event.role, event.file) for event in play_events("storage.yml")}
        for name in ("storage.yml", "aistor_licence.yml", "aistor_project_user.yml"):
            held(("compose_stack", name) in storage_files, "ansible/storage.yml:0", f"compose_stack/{name} is not a task file of the storage playbook")
            held(("compose_stack", name) not in host_files, "ansible/host.yml:0", f"compose_stack/{name} is a task file of the host playbook")
        held(("compose_stack", "aistor_licence_script.yml") in host_files, "ansible/host.yml:0", "the licence script is not installed by the host playbook")
        events = playbook_events()
        connection = min(index for index, event in enumerate(events) if (event.role, event.file) == CONNECTION_STEP)
        self.assertLess(events.index(Event(*LICENCE_STEP)), connection)
        self.assertLess(max(index for index, event in enumerate(events) if event.file == "aistor_project_user.yml"), connection)
        self.assertLess(
            max(index for index, event in enumerate(events) if event.file == "aistor_airbyte_key.yml"),
            min(index for index, event in enumerate(events) if event.file == "aistor_project_user.yml"),
            "the key's files exist before the AIStor step makes the account that they name",
        )

    def test_every_always_on_service_that_reads_the_lake_starts_only_in_the_start_that_the_bucket_marker_gates(self) -> None:
        """A service with the AIStor address and no profile (always on) reads the lake. Each one starts first in start_orchestration.yml, which the connection
        playbook includes only on its own check of a ready bucket, and in no earlier start; a new such service must join a gated list."""
        readers = {
            name
            for name, service in compose_model(snapshot(), interpolate=False)["services"].items()
            if "AWS_ENDPOINT_URL_S3" in (service.get("environment") or {}) and list(service.get("profiles") or []) in ([], [LAKE])
        }
        gated = {service for name in ("compose_stack_orchestration_services", STREAM_NAME, LAKE_NAME) for service in variable(name)}
        self.assertEqual({"trino", "replay"}, set(variable(LAKE_NAME)))
        self.assertLessEqual(readers, gated, "every always-on reader of the lake is in a list that only the gated start names")
        events = playbook_events()
        starts = start_positions(events)
        marker = max(index for index, event in enumerate(events) if (event.role, event.file) == ("compose_stack", "aistor_bucket_ready.yml"))
        gate = events.index(Event("compose_stack", "start_orchestration.yml"))
        self.assertLess(marker, gate)
        for service in sorted(readers):
            with self.subTest(service):
                self.assertGreater(starts[service], gate)
        (include,) = [
            task for task in written_tasks("connection.yml") if (task.get("ansible.builtin.include_role") or {}).get("tasks_from") == "start_orchestration.yml"
        ]
        self.assertEqual("(compose_stack_aistor_bucket_check | default({})).bucket_ready | default(false) is sameas true", include["when"])

    def test_the_orchestration_start_is_a_task_of_the_connection_playbook_and_not_of_the_host_playbook(self) -> None:
        host_files = {(event.role, event.file) for event in play_events("host.yml")}
        connection_files = {(event.role, event.file) for event in play_events("connection.yml")}
        held(("compose_stack", "start_orchestration.yml") in connection_files, "ansible/connection.yml:0", "the orchestration start is not one of its tasks")
        held(("compose_stack", "start_orchestration.yml") not in host_files, "ansible/host.yml:0", "the orchestration start is one of its tasks")

    def test_the_orchestration_services_are_the_code_location_and_every_service_that_waits_for_it(self) -> None:
        model = compose_model(snapshot(), interpolate=False)["services"]
        held("dagster_code_location" in model, f"{MODEL}:0", "Compose's model holds no code location service")
        dependants = {name for name, service in model.items() if "dagster_code_location" in (service.get("depends_on") or {})}
        orchestration = set(variable("compose_stack_orchestration_services"))
        place = variable_place("compose_stack_orchestration_services")
        if {"dagster_code_location", *dependants} != orchestration:
            raise AssertionError(f"{place}: the orchestration variable is not the code location and every service that waits for it")
        if any(set(service.get("depends_on") or {}) & orchestration for name, service in model.items() if name not in orchestration):
            raise AssertionError(f"{place}: a service outside the orchestration variable waits for one inside it")

    def test_the_streaming_job_starts_last_after_its_topics_the_registry_rules_nessie_s_first_commit_and_the_message_formats_exist(self) -> None:
        """The job subscribes to its topic, branches from Nessie's main and refuses to start when the registry lacks a message format; the topics and rules
        are made by the stack playbook, the first commit only after the code location runs and the formats only after the replay runs, so a start with the rest
        of the stack would fail the deploy's wait for health."""
        if variable(STREAM_NAME) != ["spark_stream"]:
            raise AssertionError(f"{variable_place(STREAM_NAME)}: the stream variable names other services than the streaming job")
        events = playbook_events()
        starts = start_positions(events)
        positions = {(event.role, event.file): index for index, event in reversed(list(enumerate(events)))}
        for task in ("kafka.yml", "registry.yml", "nessie.yml", "formats.yml"):
            with self.subTest(task):
                self.assertGreater(starts["spark_stream"], positions[("compose_stack", task)])
        named = [index for index, event in enumerate(events) if event.file == "start.yml" and "spark_stream" in (named_services(event) or [])]
        self.assertEqual([starts["spark_stream"]], named)

    def test_the_replay_registers_the_message_formats_after_its_start_and_after_the_registry_rules(self) -> None:
        """Nothing else in a deploy registers them. The replay image holds them, and its command refuses a registry without the global rule."""
        events = playbook_events()
        positions = {(event.role, event.file): index for index, event in reversed(list(enumerate(events)))}
        held(("compose_stack", "formats.yml") in positions, "ansible/connection.yml:0", "no task of the deploy registers the message formats")
        self.assertGreater(positions[("compose_stack", "formats.yml")], positions[("compose_stack", "registry.yml")])
        self.assertGreater(positions[("compose_stack", "formats.yml")], start_positions(events)["replay"])
        place = task_place("roles/compose_stack/tasks/formats.yml", 0)
        (task,) = file_tasks("roles/compose_stack/tasks/formats.yml")
        held(task["action"] == "ansible.builtin.command", place, "the registration is not a command task")
        command = ["python", "-m", "replay.service", "formats", "--run-record", "/dev/stdin"]
        held(task["vars"]["compose_stack_formats_command"] == command, place, "the registration runs another command")
        argv = "{{ compose_stack_docker + ['exec', '-T', 'replay'] + compose_stack_formats_command }}"
        held(task["args"]["argv"] == argv, place, "the registration does not run its command in the replay container")
        held(task["args"]["stdin"] == "{{ compose_stack_formats_record | to_json }}", place, "the registration gets another run record")
        held(not {"ignore_errors", "failed_when", "when"} & set(task), place, "a refused registration would not stop the deploy")
        record = parse_run_record(json.dumps(task["vars"]["compose_stack_formats_record"]))
        reader = compose_model(snapshot(), interpolate=False)["services"]["spark_stream"]["environment"]
        held(record.registry_url == reader["REGISTRY_URL"], place, "the formats go to another registry than the one that the streaming job reads")

    def test_the_stream_s_start_comes_right_after_the_admission_check_of_the_always_on_group_with_the_limits_that_the_code_location_mounts(self) -> None:
        tasks = file_tasks("roles/compose_stack/tasks/start_orchestration.yml")
        checks = [index for index, task in enumerate(tasks) if "scripts.stack.admission" in str(task.get("vars"))]
        stream = next(index for index, task in enumerate(tasks) if (task.get("vars") or {}).get("compose_stack_start_services") == "{{ " + STREAM_NAME + " }}")
        self.assertEqual([stream - 1], checks, "one admission check, directly before the start of the streaming job")
        check, place = tasks[stream - 1], task_place("roles/compose_stack/tasks/start_orchestration.yml", stream - 1)
        mounted = compose_model(snapshot(), interpolate=False)["services"]["dagster_code_location"]["configs"]
        limits = [entry["target"] for entry in mounted if entry["source"] == "dagster_limits"]
        held(len(limits) == 1, f"{MODEL}:0", "the code location mounts no limits file, or more than one")
        starting = "{{ " + STREAM_NAME + " | join(',') }}"
        command = ["python", "-m", "scripts.stack.admission", "supporting", "--limits", limits[0], "--starting", starting]
        held(check["vars"]["compose_stack_admission_command"] == command, place, "the admission check runs another command")
        held(check["action"] == "ansible.builtin.command", place, "the admission check is not a command task")
        argv = "{{ compose_stack_docker + ['exec', '-T', 'dagster_code_location'] + compose_stack_admission_command }}"
        held(check["args"]["argv"] == argv, place, "the admission check does not run its command in the code location")
        held(not {"ignore_errors", "failed_when", "when"} & set(check), place, "a refusal of the admission check would not stop the deploy")

    def test_a_replaced_file_that_the_code_location_mounts_is_found_by_the_stale_check_of_the_start_and_no_task_of_the_airbyte_role_decides_it(self) -> None:
        tasks = file_tasks("roles/compose_stack/tasks/start_orchestration.yml")
        included = [task["args"]["_raw_params"] for task in tasks if task.get("action") == "ansible.builtin.include_tasks"]
        orchestration = "ansible/roles/compose_stack/tasks/start_orchestration.yml:0"
        held(
            included == ["start.yml", "start.yml", "nessie.yml", "formats.yml", "start.yml"], orchestration, "the orchestration start includes other task files"
        )
        held("--force-recreate" not in (roles() / "compose_stack" / "tasks" / "start_orchestration.yml").read_text(), orchestration, "it forces a recreate")
        start = (roles() / "compose_stack" / "tasks" / "start.yml").read_text()
        held("stale_services" in start, "ansible/roles/compose_stack/tasks/start.yml:0", "the start runs no stale check")
        stale = (roles() / "compose_stack" / "library" / "stale_services.py").read_text()
        held('"secrets"' in stale, "ansible/roles/compose_stack/library/stale_services.py:0", "the stale check does not read the secrets")
        record = (roles() / "airbyte" / "tasks" / "record_client_files.yml").read_text()
        held("airbyte_record_files_changed" not in record, "ansible/roles/airbyte/tasks/record_client_files.yml:0", "the Airbyte role decides a restart")


class StagedReadTest(unittest.TestCase):
    """The order reads the staged snapshot through Compose and Ansible, so a staged change fails it when the work tree's copy is right."""

    def test_a_staged_dependant_of_the_code_location_or_a_staged_shorter_service_list_fails_the_orchestration_check(self) -> None:
        name = "test_the_orchestration_services_are_the_code_location_and_every_service_that_waits_for_it"
        for relative, old, new in (
            ("compose/services/loki.yml", "  loki:\n", "  loki:\n    depends_on:\n      dagster_code_location:\n        condition: service_started\n"),
            ("ansible/group_vars/all.yml", "[dagster_code_location, dagster_daemon, dagster_webserver]", "[dagster_code_location, dagster_daemon]"),
        ):
            with self.subTest(file=relative), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                path = ansible.parent / relative
                original = path.read_text()
                self.assertIn(old, original)
                track(path, original.replace(old, new, 1))
                path.write_text(original)
                with self.assertRaises(AssertionError):
                    getattr(DeployOrderTest(name), name)()

    def test_an_absolute_include_in_a_role_task_file_is_refused_by_the_gate_before_the_order_reads_it(self) -> None:
        """The task file outside the snapshot cannot be read (no permission), so a read of it would stop with another error than the gate's refusal."""
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
            external = Path(outside) / "planted.yml"
            external.write_text(f"- name: {PLANTED}\n  ansible.builtin.debug:\n    msg: planted\n")
            external.chmod(0)
            try:
                with scratch_ansible(Path(scratch)) as ansible:
                    path = ansible / "roles" / "compose_stack" / "tasks" / "deploy.yml"
                    original = path.read_text()
                    text = f"{original}\n- ansible.builtin.include_tasks: {external}\n"
                    track(path, text)
                    path.write_text(original)
                    with self.assertRaises(ScanRefusal) as refused:
                        playbook_events()
            finally:
                external.chmod(0o600)
        line = text[: text.index("include_tasks: /")].count("\n") + 1
        self.assertEqual(f"ansible/roles/compose_stack/tasks/deploy.yml:{line}: {ABSOLUTE}", str(refused.exception))

    def test_a_malformed_staged_task_file_is_refused_by_its_file_and_line_and_never_shows_its_text(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            path = ansible / "roles" / "compose_stack" / "tasks" / "deploy.yml"
            original = path.read_text()
            text = f"{original}\n- name: {PLANTED}: parse\n"
            track(path, text)
            path.write_text(original)
            try:
                playbook_events()
            except ScanRefusal as error:
                shown = "".join(traceback.format_exception(error))
            except Exception as error:
                self.fail(f"a refusal of another kind: {type(error).__name__}")
            else:
                self.fail("the malformed task file was read")
        self.assertNotIn(PLANTED, shown)
        self.assertIn(f"ansible/roles/compose_stack/tasks/deploy.yml:{text.count(chr(10))}: not YAML that the scan reads", shown)

    def test_a_start_in_a_playbook_that_the_stack_playbook_imports_is_a_start_in_the_stack_s_order(self) -> None:
        """An ``import_playbook`` at the end of ``stack.yml`` whose play starts the code location: Ansible runs it with the stack playbook, before the
        connection step."""
        name = "test_the_code_location_and_its_dependants_start_after_the_airbyte_role_made_its_files_and_the_connection_step_ran"
        early = (
            "- name: Planted early play\n  hosts: platform\n  gather_facts: false\n  tasks:\n    - name: Planted early start\n"
            "      ansible.builtin.include_role:\n        name: compose_stack\n        tasks_from: start.yml\n"
            "      vars:\n        compose_stack_start_services: [dagster_code_location]\n"
        )
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            play = ansible / "stack.yml"
            original = play.read_text()
            track(play, original + "\n- ansible.builtin.import_playbook: planted_early.yml\n")
            play.write_text(original)
            track(ansible / "planted_early.yml", early)
            planted = Event("compose_stack", "start.yml", {"compose_stack_start_services": ["dagster_code_location"]})
            self.assertTrue(planted in play_events("stack.yml"), "the planted start is not a start in the stack playbook's order")
            with self.assertRaises(AssertionError):
                getattr(DeployOrderTest(name), name)()

    def test_a_stream_variable_that_names_another_service_fails_by_a_fixed_reason_with_its_place_and_never_names_a_member(self) -> None:
        name = "test_the_streaming_job_starts_last_after_its_topics_the_registry_rules_nessie_s_first_commit_and_the_message_formats_exist"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            settings = ansible / "group_vars" / "all.yml"
            original = settings.read_text()
            self.assertIn(f"{STREAM_NAME}: [spark_stream]\n", original)
            track(settings, original.replace(f"{STREAM_NAME}: [spark_stream]\n", f"{STREAM_NAME}: [spark_stream, {PLANTED}]\n", 1))
            settings.write_text(original)
            with self.assertRaises(AssertionError) as failed:
                getattr(DeployOrderTest(name), name)()
        shown = "".join(traceback.format_exception(failed.exception))
        line = original[: original.index(f"{STREAM_NAME}:")].count("\n") + 1
        self.assertIn(f"ansible/group_vars/all.yml:{line}: the stream variable names other services than the streaming job", shown)
        self.assertNotIn(PLANTED, shown)

    def test_a_storage_variable_that_names_another_service_fails_by_a_fixed_reason_with_its_place_and_never_names_a_member(self) -> None:
        name = "test_the_storage_service_starts_alone_after_the_licence_is_placed_and_checked_and_after_its_credential_files_and_no_other_start_names_it"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            settings = ansible / "group_vars" / "all.yml"
            original = settings.read_text()
            self.assertIn(f"{STORAGE_NAME}: [aistor]\n", original)
            track(settings, original.replace(f"{STORAGE_NAME}: [aistor]\n", f"{STORAGE_NAME}: [aistor, {PLANTED}]\n", 1))
            settings.write_text(original)
            with self.assertRaises(AssertionError) as failed:
                getattr(DeployOrderTest(name), name)()
        shown = "".join(traceback.format_exception(failed.exception))
        line = original[: original.index(f"{STORAGE_NAME}:")].count("\n") + 1
        self.assertIn(f"ansible/group_vars/all.yml:{line}: the storage variable names other services than AIStor", shown)
        self.assertNotIn(PLANTED, shown)

    def test_a_model_without_the_code_location_fails_by_a_fixed_reason_with_its_place_and_never_names_a_member(self) -> None:
        """Every Compose service file renames the code location (its file name stays): the model is whole, holds no service of that name and the
        failure names none of its services."""
        name = "test_the_orchestration_services_are_the_code_location_and_every_service_that_waits_for_it"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            for file in [ansible.parent / "compose" / "compose.yml", *sorted((ansible.parent / "compose" / "services").glob("*.yml"))]:
                original = file.read_text()
                if "dagster_code_location" in original:
                    track(file, re.sub(r"dagster_code_location(?!\.yml)", f"{PLANTED}_location", original))
                    file.write_text(original)
            with self.assertRaises(AssertionError) as failed:
                getattr(DeployOrderTest(name), name)()
        shown = "".join(traceback.format_exception(failed.exception))
        self.assertIn("compose/compose.yml:0: Compose's model holds no code location service", shown)
        self.assertNotIn(PLANTED, shown)
        self.assertNotIn("dagster_daemon", shown)

    def test_a_stream_variable_that_the_inventory_declares_for_the_host_is_named_by_the_inventory_s_line(self) -> None:
        """The inventory's host variables outrank ``group_vars/all.yml``, so the failure names the declaration that Ansible used."""
        name = "test_the_streaming_job_starts_last_after_its_topics_the_registry_rules_nessie_s_first_commit_and_the_message_formats_exist"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            inventory = ansible / "inventory.yml"
            original = inventory.read_text()
            self.assertIn("      ansible_user: ubuntu\n", original)
            staged = original.replace("      ansible_user: ubuntu\n", f"      ansible_user: ubuntu\n      {STREAM_NAME}: [spark_stream, {PLANTED}]\n", 1)
            track(inventory, staged)
            inventory.write_text(original)
            with self.assertRaises(AssertionError) as failed:
                getattr(DeployOrderTest(name), name)()
        shown = "".join(traceback.format_exception(failed.exception))
        line = staged[: staged.index(f"      {STREAM_NAME}:")].count("\n") + 1
        self.assertIn(f"ansible/inventory.yml:{line}: the stream variable names other services than the streaming job", shown)
        self.assertNotIn(PLANTED, shown)

    def test_a_stream_variable_is_named_by_the_group_file_that_ansible_loads_by_priority_name_and_the_first_suffix_found(self) -> None:
        """Two groups of one depth: Ansible merges them by ``ansible_group_priority`` and then by name, so the file of the higher priority or else of
        the later name is the one it uses; and of ``<name>``, ``<name>.yml``, ``<name>.yaml`` and ``<name>.json`` it loads only the first that exists.
        The failure names the declaration that ``ansible-inventory`` used."""
        name = "test_the_streaming_job_starts_last_after_its_topics_the_registry_rules_nessie_s_first_commit_and_the_message_formats_exist"
        planted = f"{STREAM_NAME}: [spark_stream, {PLANTED}]\n"
        clean = f"{STREAM_NAME}: [spark_stream]\n"
        configured = "yaml_valid_extensions = .yaml, .yml, .json\n"
        for case, priority, files, cited, setting in (
            ("by name", "1", {"aa_planted.yml": clean, "zz_planted.yml": planted}, "ansible/group_vars/zz_planted.yml:1", ""),
            ("by priority", "2", {"aa_planted.yml": planted, "zz_planted.yml": clean}, "ansible/group_vars/aa_planted.yml:1", ""),
            ("by a priority with a sign", "+2", {"aa_planted.yml": planted, "zz_planted.yml": clean}, "ansible/group_vars/aa_planted.yml:1", ""),
            ("by a hexadecimal priority", "0x10", {"aa_planted.yml": planted, "zz_planted.yml": clean}, "ansible/group_vars/aa_planted.yml:1", ""),
            ("by an octal priority", "020", {"aa_planted.yml": planted, "zz_planted.yml": clean}, "ansible/group_vars/aa_planted.yml:1", ""),
            ("by a fractional priority", "2.5", {"aa_planted.yml": planted, "zz_planted.yml": clean}, "ansible/group_vars/aa_planted.yml:1", ""),
            ("by a priority that Ansible cannot read", "high", {"aa_planted.yml": clean, "zz_planted.yml": planted}, "ansible/group_vars/zz_planted.yml:1", ""),
            ("by a quoted priority", '"+3"', {"aa_planted.yml": planted, "zz_planted.yml": clean}, "ansible/group_vars/aa_planted.yml:1", ""),
            ("by suffix", "1", {"zz_planted": planted, "zz_planted.yml": clean}, "ansible/group_vars/zz_planted:1", ""),
            ("by default suffix order", "1", {"zz_planted.yml": planted, "zz_planted.yaml": clean}, "ansible/group_vars/zz_planted.yml:1", ""),
            ("by configured suffix order", "1", {"zz_planted.yml": clean, "zz_planted.yaml": planted}, "ansible/group_vars/zz_planted.yaml:1", configured),
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                if setting:
                    config = ansible / "ansible.cfg"
                    original = config.read_text()
                    track(config, original.replace("[defaults]\n", f"[defaults]\n{setting}", 1))
                    config.write_text(original)
                inventory = ansible / "inventory.yml"
                original = inventory.read_text()
                rank = f"      vars:\n        ansible_group_priority: {priority}\n"
                groups = f"    aa_planted:\n      hosts:\n        platform: {{}}\n{rank}    zz_planted:\n      hosts:\n        platform: {{}}\n"
                track(inventory, original + "  children:\n" + groups)
                inventory.write_text(original)
                for file, text in files.items():
                    track(ansible / "group_vars" / file, text)
                    (ansible / "group_vars" / file).unlink()
                with self.assertRaises(AssertionError) as failed:
                    getattr(DeployOrderTest(name), name)()
                shown = "".join(traceback.format_exception(failed.exception))
                self.assertIn(f"{cited}: the stream variable names other services than the streaming job", shown)
                self.assertNotIn(PLANTED, shown)

    def test_a_staged_admission_task_that_differs_fails_by_its_place_and_a_fixed_reason_and_never_shows_the_file(self) -> None:
        cases = (
            (
                "test_the_stream_s_start_comes_right_after_the_admission_check_of_the_always_on_group_with_the_limits_that_the_code_location_mounts",
                "roles/compose_stack/tasks/start_orchestration.yml",
                "scripts.stack.admission, supporting",
                f"scripts.stack.admission, {PLANTED}",
                "ansible/roles/compose_stack/tasks/start_orchestration.yml:",
            ),
        )
        for name, relative, old, new, expected in cases:
            with self.subTest(name), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                path = ansible / relative
                original = path.read_text()
                self.assertIn(old, original)
                track(path, original.replace(old, new))
                path.write_text(original)
                with self.assertRaises(AssertionError) as failed:
                    getattr(DeployOrderTest(name), name)()
                shown = "".join(traceback.format_exception(failed.exception))
                self.assertIn(expected, shown)
                self.assertNotIn(PLANTED, shown)

    def test_a_static_import_of_a_start_that_names_services_is_a_start_in_the_order(self) -> None:
        """An ``import_tasks`` of ``start.yml`` that names the code location, staged in the stack's deploy tasks, starts it before the connection step."""
        name = "test_the_code_location_and_its_dependants_start_after_the_airbyte_role_made_its_files_and_the_connection_step_ran"
        planted = (
            "\n- name: Planted early start\n  ansible.builtin.import_tasks: start.yml\n  vars:\n    compose_stack_start_services: [dagster_code_location]\n"
        )
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            path = ansible / "roles" / "compose_stack" / "tasks" / "deploy.yml"
            original = path.read_text()
            track(path, original + planted)
            path.write_text(original)
            with self.assertRaises(AssertionError):
                getattr(DeployOrderTest(name), name)()


def staged(path: Path, old: str, new: str) -> str:
    """Stage ``path`` with ``old`` replaced once by ``new``, keep the work file as it was, and return the staged text."""
    before = path.read_text()
    if before.count(old) != 1:
        raise AssertionError(f"{path.name}: the fixture text is not in the staged file once")
    after = before.replace(old, new, 1)
    track(path, after)
    path.write_text(before)
    return after


class VariablePlaceTest(unittest.TestCase):
    """A failed check of a variable names the declaration that Ansible uses for the host."""

    def test_a_variable_that_a_top_level_group_of_the_inventory_declares_is_named_by_that_group_s_file(self) -> None:
        name = "test_the_streaming_job_starts_last_after_its_topics_the_registry_rules_nessie_s_first_commit_and_the_message_formats_exist"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            inventory = ansible / "inventory.yml"
            staged(inventory, inventory.read_text(), inventory.read_text() + "\nplanted_group:\n  hosts:\n    platform:\n")
            track(ansible / "group_vars" / "planted_group.yml", f"{STREAM_NAME}: [spark_stream, {PLANTED}]\n")
            (ansible / "group_vars" / "planted_group.yml").unlink()
            with self.assertRaises(AssertionError) as failed:
                getattr(DeployOrderTest(name), name)()
        shown = "".join(traceback.format_exception(failed.exception))
        self.assertIn("ansible/group_vars/planted_group.yml:1: the stream variable names other services than the streaming job", shown)
        self.assertNotIn(PLANTED, shown.replace("planted_group", ""))

    def test_a_group_that_the_inventory_declares_twice_is_named_by_the_declaration_that_ansible_takes(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            inventory = ansible / "inventory.yml"
            text = inventory.read_text().replace(
                "all:\n",
                f"all:\n  children:\n    planted_group:\n      hosts:\n        platform:\n      vars:\n        {STREAM_NAME}: [spark_stream, one]\n",
                1,
            )
            text += f"\nplanted_group:\n  vars:\n    {STREAM_NAME}: [spark_stream, two]\n"
            staged(inventory, inventory.read_text(), text)
            group_vars = ansible / "group_vars" / "all.yml"
            line = next(each for each in group_vars.read_text().splitlines(keepends=True) if each.startswith(STREAM_NAME + ":"))
            staged(group_vars, line, "")
            later = text[: text.index(": [spark_stream, two]")].count("\n") + 1
            self.assertEqual(["spark_stream", "two"], variable(STREAM_NAME))
            self.assertEqual(f"ansible/inventory.yml:{later}", variable_place(STREAM_NAME))


class GatedServicesTest(unittest.TestCase):
    """The six services that use the lake are outside Compose's default selection, and on every run of the connection playbook, whatever its bucket check
    finds, their containers are set to restart "no"; a check that does not find the bucket ready stops them."""

    def gated(self) -> set[str]:
        return {service for name in (LAKE_NAME, "compose_stack_orchestration_services", STREAM_NAME) for service in variable(name)}

    def connection(self) -> list[dict[str, Any]]:
        """The tasks of the connection playbook in the order they run when nothing fails: a block's tasks in place of the block."""
        return [inner for task in written_tasks("connection.yml") for inner in task.get("block", [task])]

    def guarded(self) -> dict[str, Any]:
        """The block that holds the bucket check."""
        tasks: list[dict[str, Any]] = written_tasks("connection.yml")
        (block,) = [
            task
            for task in tasks
            if any((inner.get("ansible.builtin.include_role") or {}).get("tasks_from") == "aistor_bucket_ready.yml" for inner in task.get("block") or [])
        ]
        return block

    @staticmethod
    def argv(task: dict[str, Any]) -> str:
        return str((task.get("ansible.builtin.command") or {}).get("argv", ""))

    def bucket_check(self, tasks: list[dict[str, Any]]) -> int:
        (index,) = [n for n, task in enumerate(tasks) if (task.get("ansible.builtin.include_role") or {}).get("tasks_from") == "aistor_bucket_ready.yml"]
        return index

    def test_each_service_that_uses_the_lake_is_only_in_the_lake_profile_and_no_other_service_is(self) -> None:
        gated = self.gated()
        self.assertEqual(set(GATED_SERVICES), gated)
        for name, service in compose_model(snapshot(), interpolate=False)["services"].items():
            with self.subTest(service=name):
                profiles = list(service.get("profiles") or [])
                self.assertEqual([LAKE] if name in gated else profiles, profiles)
                if name not in gated:
                    self.assertNotIn(LAKE, profiles)
        self.assertEqual(LAKE, variable(LAKE_PROFILE_NAME))

    def test_their_restart_policy_is_set_to_no_before_the_bucket_check_and_whatever_it_finds(self) -> None:
        tasks = self.connection()
        check = self.bucket_check(tasks)
        (read,) = [n for n, task in enumerate(tasks) if "'ps', '--all', '--quiet'" in self.argv(task)]
        (update,) = [n for n, task in enumerate(tasks) if "'update', '--restart', 'no'" in self.argv(task)]
        self.assertLess(read, update)
        self.assertLess(update, check)
        self.assertIn(GATED_LISTS, self.argv(tasks[read]))
        self.assertNotIn("--profile", self.argv(tasks[read]))
        self.assertNotIn("when", tasks[read])
        self.assertIn(f"{tasks[read]['register']}.stdout_lines", self.argv(tasks[update]))
        self.assertEqual(f"{tasks[read]['register']}.stdout_lines | length > 0", tasks[update]["when"])

    def test_a_bucket_check_that_does_not_find_the_bucket_ready_stops_them(self) -> None:
        tasks = self.connection()
        (stop,) = [n for n, task in enumerate(tasks) if "'stop'" in self.argv(task)]
        self.assertGreater(stop, self.bucket_check(tasks))
        self.assertIn(GATED_LISTS, self.argv(tasks[stop]))
        self.assertNotIn("--profile", self.argv(tasks[stop]))
        self.assertEqual(f"not ({BUCKET_READY})", tasks[stop]["when"])
        self.assertIn(tasks[stop], self.guarded()["block"], "a stop that fails runs the rescue's stop")

    def test_any_failure_in_the_bucket_check_removes_the_lake_setting_and_stops_the_services_before_the_run_fails(self) -> None:
        block = self.guarded()
        inner = [(task.get("ansible.builtin.include_role") or {}).get("tasks_from") for task in block["block"]]
        self.assertIn("aistor_bucket_ready.yml", inner)
        self.assertTrue(any("ansible.builtin.slurp" in task for task in block["block"]), "the read of aistor.state is inside the block too")
        self.assertNotIn("start_orchestration.yml", inner, "a failed start is not a failed check: a running streaming job stays as it is")
        rescue = block["rescue"]
        self.assertEqual(3, len(rescue))
        removal, stop, failure = rescue
        self.assertEqual("{{ compose_stack_profiles_file }}", removal["ansible.builtin.copy"]["dest"])
        self.assertNotIn("COMPOSE_PROFILES", removal["ansible.builtin.copy"]["content"])
        self.assertIn("'stop'", self.argv(stop))
        self.assertIn(GATED_LISTS, self.argv(stop))
        self.assertTrue(self.argv(stop).startswith("{{ compose_stack_docker + "))
        self.assertEqual(set(), {"when", "ignore_errors"} & set(stop))
        self.assertIn("ansible.builtin.fail", failure)

    def test_the_lake_setting_is_written_only_after_this_runs_check_finds_the_bucket_ready_and_before_the_gated_start(self) -> None:
        tasks = self.connection()
        writes = [n for n, task in enumerate(tasks) if (task.get("ansible.builtin.copy") or {}).get("dest") == "{{ compose_stack_profiles_file }}"]
        (write,) = writes
        content = tasks[write]["ansible.builtin.copy"]["content"]
        self.assertEqual(f"{{{{ 'COMPOSE_PROFILES=' ~ compose_stack_lake_profile ~ '\n' if {BUCKET_READY} else '' }}}}", content)
        (start,) = [n for n, task in enumerate(tasks) if (task.get("ansible.builtin.include_role") or {}).get("tasks_from") == "start_orchestration.yml"]
        (stop,) = [n for n, task in enumerate(tasks) if "'stop'" in self.argv(task)]
        self.assertLess(self.bucket_check(tasks), write)
        self.assertLess(write, stop)
        self.assertLess(write, start)
        self.assertIn(tasks[write], self.guarded()["block"])

    def test_one_shared_setting_selects_the_lake_profile_and_no_compose_command_names_it(self) -> None:
        command = variable("compose_stack_command")
        self.assertEqual("{{ compose_stack_profiles_file }}", command[command.index("{{ compose_stack_profiles_file }}")])
        self.assertEqual("--env-file", command[command.index("{{ compose_stack_profiles_file }}") - 1])
        cleared = variable("compose_stack_clean_environment")
        self.assertTrue(cleared[2].startswith("exec env -i "), "a caller's COMPOSE_PROFILES would win over the file")
        self.assertNotIn("COMPOSE_PROFILES", cleared[2])
        self.assertEqual("{{ compose_stack_compose_directory }}/profiles.env", variable("compose_stack_profiles_file"))
        rendered = [
            task
            for task in written_tasks("roles/compose_stack/tasks/render_environment.yml")
            if (task.get("ansible.builtin.copy") or {}).get("dest") == "{{ compose_stack_profiles_file }}"
        ]
        (made,) = rendered
        self.assertIs(
            False,
            made["ansible.builtin.copy"].get("force", True),
            "the stack playbook makes the file only when it is missing and never changes it, so a repeat deploy reports no change there",
        )
        self.assertEqual("", made["ansible.builtin.copy"]["content"])
        for path in sorted((snapshot() / "ansible").rglob("*.yml")):
            text = path.read_text()
            with self.subTest(path=str(path.relative_to(snapshot()))):
                self.assertNotIn("'--profile', compose_stack_lake_profile", text)
                self.assertNotIn("--profile lake", text)
                self.assertNotIn("compose_stack_gated_docker", text)
        users = [path.relative_to(snapshot()) for path in sorted((snapshot() / "ansible").rglob("*.yml")) if "compose_stack_lake_profile" in path.read_text()]
        self.assertEqual([Path("ansible/connection.yml"), Path("ansible/group_vars/all.yml")], users)

    def test_the_pull_lists_and_pulls_the_services_of_every_profile_with_one_selection(self) -> None:
        text = (roles() / "compose_stack" / "tasks" / "pull_images.yml").read_text()
        self.assertIn("{{ compose_stack_docker + ['--profile', '*', 'config', '--services'] }}", text)
        self.assertIn("{{ compose_stack_docker | map('quote') | join(' ') }} --profile '*' pull --quiet", text)
        self.assertNotIn("--profile', 'batch_", text)
        self.assertNotIn("--profile batch_", text)

    def test_the_gated_start_uses_the_one_compose_command_that_reads_the_shared_setting(self) -> None:
        tasks = written_tasks("roles/compose_stack/tasks/start_orchestration.yml")
        self.assertEqual([], [task for task in tasks if "ansible.builtin.set_fact" in task])
        includes = [task for task in tasks if "ansible.builtin.include_tasks" in task]
        self.assertEqual(5, len(includes))
        for task in includes:
            with self.subTest(task=task["name"]):
                self.assertNotIn("compose_stack_docker", task.get("vars") or {})
        (admission,) = [task for task in tasks if "admission" in self.argv(task) or "compose_stack_admission_command" in self.argv(task)]
        self.assertTrue(self.argv(admission).startswith("{{ compose_stack_docker + "))


if __name__ == "__main__":
    unittest.main()
