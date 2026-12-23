"""The order of a clean deploy: every file that a Compose secret of a service names exists before the task that starts that service.

The order is read from the real playbooks, not described: the roles and post tasks of ``ansible/host.yml`` are expanded in the order Ansible runs them, each
role's dependencies first, each task file with the files it includes right after it; then the launcher's step that gives the host's OpenBao the external secrets
(the intake), the tasks of ``ansible/stack.yml``, the launcher's step that places AIStor's licence, the tasks of ``ansible/storage.yml``, the launcher's step
that places the project profile's key and the tasks of ``ansible/connection.yml`` (the launcher runs the steps between the playbooks in ``host_up``, which
``test_host_commands`` holds). A service starts at the first
``start.yml`` that names it, or that names none and so starts every service that is not left out (``compose_stack_start_except``). A secret file is made by the
task file that the tables below name for it or for its folder. On a redeploy a file can be new (a host deployed before the file existed) or replaced:
the stale check reads only the files of the services that a start names, so a file made later in the order cannot stop an earlier start; a named service
whose file is missing is refused by name; a replaced file starts the service again, which ``stale_services`` holds for configs and for file secrets and
``test_compose_stack_start`` holds as the Compose command.
"""

from __future__ import annotations

import unittest
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from scripts.stack.groups import GATED_SERVICES
from scripts.stack.yaml_text import load_yaml

ROOT = Path(__file__).resolve().parents[2]
ROLES = ROOT / "ansible" / "roles"
HOST = ROOT / "ansible" / "host.yml"
STACK = ROOT / "ansible" / "stack.yml"
COMPOSE = ROOT / "compose"
VARIABLES = ROOT / "ansible" / "group_vars" / "all.yml"
PRODUCERS = {
    "postgres": ("compose_stack", "passwords.yml"),
    "grafana": ("compose_stack", "grafana_password.yml"),
    "aistor": ("compose_stack", "aistor_credentials.yml"),
    "k3s": ("airbyte", "group_access.yml"),
    "airbyte_api": ("airbyte", "record_client_files.yml"),
    "openbao": ("openbao", "prepare.yml"),
    "aistor_state": ("compose_stack", "storage.yml"),
}
# The launcher's intake writes the external secrets into the host's OpenBao after the host playbook made OpenBao and its policies, and before the stack playbook
# pulls the images with the Docker Hub token that the intake stored.
INTAKE_STEP = ("launcher", "place_external_secrets")
# AIStor's licence is placed by the launcher too, between the stack playbook and the AIStor step: it reads the licence in the owner's OpenBao and pipes it on.
LICENCE_STEP = ("launcher", "place_aistor_licence")
# The connection step reads AIStor's key for Airbyte from two files that the stack playbook made, after the AIStor step made the account.
CONNECTION_STEP = ("airbyte", "connection.yml")
FILE_PRODUCERS = {"aistor/licence": LICENCE_STEP}
CONNECTION = ROOT / "ansible" / "connection.yml"
STORAGE = ROOT / "ansible" / "storage.yml"
STORAGE_NAME = "compose_stack_storage_services"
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


def mapping(document: object) -> dict[str, Any]:
    if not isinstance(document, dict):
        raise TypeError("expected a mapping")
    return document


def task_list(path: Path) -> list[dict[str, Any]]:
    document = load_yaml(path.read_text())
    return [task for task in document if isinstance(task, dict)] if isinstance(document, list) else []


def expand_file(role: str, file: str, variables: dict[str, Any]) -> list[Event]:
    """The file as an event, then, in the order of its tasks, the files it includes."""
    events = [Event(role, file, variables)]
    for task in task_list(ROLES / role / "tasks" / file):
        events += expand_task(role, task)
    return events


def expand_task(role: str, task: dict[str, Any]) -> list[Event]:
    if "block" in task:
        return [event for inner in task["block"] for event in expand_task(role, inner)]
    variables = dict(task.get("vars") or {})
    if "ansible.builtin.include_tasks" in task:
        return expand_file(role, task["ansible.builtin.include_tasks"], variables)
    if "ansible.builtin.include_role" in task:
        included = task["ansible.builtin.include_role"]
        tasks_from = str(included.get("tasks_from", "main"))
        return expand_file(included["name"], tasks_from if tasks_from.endswith(".yml") else f"{tasks_from}.yml", variables)
    return []


def expand_role(role: str) -> list[Event]:
    events: list[Event] = []
    meta = ROLES / role / "meta" / "main.yml"
    if meta.is_file():
        for dependency in mapping(load_yaml(meta.read_text())).get("dependencies") or []:
            events += expand_role(dependency["role"])
    return events + (expand_file(role, "main.yml", {}) if (ROLES / role / "tasks" / "main.yml").is_file() else [])


def play_events(path: Path) -> list[Event]:
    play = task_list(path)[0]
    events: list[Event] = []
    for task in play.get("pre_tasks") or []:
        events += expand_task("", task)
    for role in play.get("roles") or []:
        events += expand_role(role if isinstance(role, str) else role["role"])
    for task in play.get("tasks") or []:
        events += expand_task("", task)
    for task in play.get("post_tasks") or []:
        events += expand_task("", task)
    return events


def playbook_events() -> list[Event]:
    """Every playbook with the launcher's steps between them: host, intake, stack, licence, AIStor and connection, in the order ``host_up`` runs them."""
    first = [*play_events(HOST), Event(*INTAKE_STEP), *play_events(STACK)]
    return [*first, Event(*LICENCE_STEP), *play_events(STORAGE), *play_events(CONNECTION)]


def all_services() -> dict[str, dict[str, str]]:
    """Each service of the Compose project with the secret files it mounts, as ``folder/name`` of the secrets folder."""
    services: dict[str, dict[str, str]] = {}
    for include in mapping(load_yaml((COMPOSE / "compose.yml").read_text()))["include"]:
        document = mapping(load_yaml((COMPOSE / include).read_text()))
        declared = document.get("secrets") or {}
        for name, service in document["services"].items():
            services[name] = {
                secret: declared[secret]["file"].split("}/", 1)[1]
                for secret in service.get("secrets") or []
                if str(declared[secret]["file"]).startswith("${SECRETS_DIR")
            }
    return services


def variable(name: str) -> Any:
    return mapping(load_yaml(VARIABLES.read_text()))[name]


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
    """The position of the first ``start.yml`` that starts each service."""
    services = set(all_services())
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
    def test_every_secret_file_of_every_service_is_made_before_the_task_that_starts_the_service(self) -> None:
        events = playbook_events()
        starts = start_positions(events)
        positions = {(event.role, event.file): index for index, event in reversed(list(enumerate(events)))}
        problems = []
        for service, secrets in all_services().items():
            for secret_file in secrets.values():
                folder = secret_file.split("/")[0]
                producer = FILE_PRODUCERS.get(secret_file, PRODUCERS.get(folder))
                if producer is None:
                    problems.append(f"{service}: no task is named for the folder {folder}")
                elif producer not in positions:
                    problems.append(f"{service}: {producer[1]} never runs")
                elif service not in starts:
                    problems.append(f"{service}: nothing starts it")
                elif positions[producer] >= starts[service]:
                    problems.append(f"{service}: {secret_file} is made by {producer[1]} after the service starts")
        self.assertEqual([], problems)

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
        self.assertEqual(["aistor"], variable(STORAGE_NAME))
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
        self.assertEqual([DEFERRED], [event.vars.get("compose_stack_start_except") for event in general])

    def test_the_producers_in_the_table_are_the_files_that_write_those_folders(self) -> None:
        for folder, (role, file) in PRODUCERS.items():
            with self.subTest(folder):
                text = (ROLES / role / "tasks" / file).read_text()
                self.assertIn(folder, text)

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
        for service in set(all_services()) - later:
            with self.subTest(service):
                self.assertLess(starts[service], made, "everything else starts first, so the Airbyte role finds its database and the stack")
        for service in variable(STORAGE_NAME):
            with self.subTest(service):
                self.assertGreater(starts[service], made, "AIStor starts in its own step after the host playbook, and the Airbyte role needs nothing of it")
                self.assertLess(starts[service], key)

    def test_the_aistor_step_is_a_playbook_of_its_own_between_the_host_playbook_and_the_connection_step(self) -> None:
        host_files = {(event.role, event.file) for event in play_events(HOST)}
        storage_files = {(event.role, event.file) for event in play_events(STORAGE)}
        for name in ("storage.yml", "aistor_licence.yml", "aistor_project_user.yml"):
            self.assertIn(("compose_stack", name), storage_files)
            self.assertNotIn(("compose_stack", name), host_files)
        self.assertIn(("compose_stack", "aistor_licence_script.yml"), host_files)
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
            for path in sorted((COMPOSE / "services").glob("*.yml"))
            for name, service in mapping(load_yaml(path.read_text()))["services"].items()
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
        connection = task_list(CONNECTION)[0]["tasks"]
        (include,) = [task for task in connection if (task.get("ansible.builtin.include_role") or {}).get("tasks_from") == "start_orchestration.yml"]
        self.assertEqual("(compose_stack_aistor_bucket_check | default({})).bucket_ready | default(false) is sameas true", include["when"])

    def test_the_orchestration_start_is_a_task_of_the_connection_playbook_and_not_of_the_host_playbook(self) -> None:
        host_files = {(event.role, event.file) for event in play_events(HOST)}
        connection_files = {(event.role, event.file) for event in play_events(CONNECTION)}
        self.assertIn(("compose_stack", "start_orchestration.yml"), connection_files)
        self.assertNotIn(("compose_stack", "start_orchestration.yml"), host_files)

    def test_the_orchestration_services_are_the_code_location_and_every_service_that_waits_for_it(self) -> None:
        services = mapping(load_yaml((COMPOSE / "services" / "dagster_code_location.yml").read_text()))
        self.assertIn("dagster_code_location", services["services"])
        dependants = set()
        for path in sorted((COMPOSE / "services").glob("*.yml")):
            for name, service in mapping(load_yaml(path.read_text()))["services"].items():
                if "dagster_code_location" in (service.get("depends_on") or {}):
                    dependants.add(name)
        self.assertEqual({"dagster_code_location", *dependants}, set(variable("compose_stack_orchestration_services")))
        for path in sorted((COMPOSE / "services").glob("*.yml")):
            for name, service in mapping(load_yaml(path.read_text()))["services"].items():
                if name not in variable("compose_stack_orchestration_services"):
                    self.assertEqual(set(), set(service.get("depends_on") or {}) & set(variable("compose_stack_orchestration_services")), name)

    def test_the_streaming_job_starts_last_after_its_topics_the_registry_rules_and_nessie_s_first_commit_exist(self) -> None:
        """The job subscribes to its topic and branches from Nessie's main when it starts; the topics and rules are made by the stack playbook and the first
        commit only after the code location runs, so a start with the rest of the stack would fail the deploy's wait for health."""
        self.assertEqual(["spark_stream"], variable(STREAM_NAME))
        events = playbook_events()
        starts = start_positions(events)
        positions = {(event.role, event.file): index for index, event in reversed(list(enumerate(events)))}
        for task in ("kafka.yml", "registry.yml", "nessie.yml"):
            with self.subTest(task):
                self.assertGreater(starts["spark_stream"], positions[("compose_stack", task)])
        named = [index for index, event in enumerate(events) if event.file == "start.yml" and "spark_stream" in (named_services(event) or [])]
        self.assertEqual([starts["spark_stream"]], named)

    def test_the_stream_s_start_comes_right_after_the_admission_check_of_the_always_on_group_with_the_limits_that_the_code_location_mounts(self) -> None:
        tasks = task_list(ROLES / "compose_stack" / "tasks" / "start_orchestration.yml")
        checks = [index for index, task in enumerate(tasks) if "scripts.stack.admission" in str(task.get("vars"))]
        stream = next(index for index, task in enumerate(tasks) if (task.get("vars") or {}).get("compose_stack_start_services") == "{{ " + STREAM_NAME + " }}")
        self.assertEqual([stream - 1], checks, "one admission check, directly before the start of the streaming job")
        check = tasks[stream - 1]
        mounted = mapping(load_yaml((COMPOSE / "services" / "dagster_code_location.yml").read_text()))["services"]["dagster_code_location"]["configs"]
        (limits,) = [entry["target"] for entry in mounted if entry["source"] == "dagster_limits"]
        starting = "{{ " + STREAM_NAME + " | join(',') }}"
        self.assertEqual(
            ["python", "-m", "scripts.stack.admission", "supporting", "--limits", limits, "--starting", starting],
            check["vars"]["compose_stack_admission_command"],
        )
        self.assertEqual(
            "{{ compose_stack_docker + ['exec', '-T', 'dagster_code_location'] + compose_stack_admission_command }}",
            check["ansible.builtin.command"]["argv"],
        )
        self.assertEqual(set(), {"ignore_errors", "failed_when", "when"} & set(check), "a refusal must stop the deploy")

    def test_a_replaced_file_that_the_code_location_mounts_is_found_by_the_stale_check_of_the_start_and_no_task_of_the_airbyte_role_decides_it(self) -> None:
        tasks = task_list(ROLES / "compose_stack" / "tasks" / "start_orchestration.yml")
        included = [task["ansible.builtin.include_tasks"] for task in tasks if "ansible.builtin.include_tasks" in task]
        self.assertEqual(["start.yml", "start.yml", "nessie.yml", "start.yml"], included)
        self.assertNotIn("--force-recreate", (ROLES / "compose_stack" / "tasks" / "start_orchestration.yml").read_text())
        self.assertIn("stale_services", (ROLES / "compose_stack" / "tasks" / "start.yml").read_text())
        self.assertIn('"secrets"', (ROLES / "compose_stack" / "library" / "stale_services.py").read_text())
        self.assertNotIn("airbyte_record_files_changed", (ROLES / "airbyte" / "tasks" / "record_client_files.yml").read_text())


class GatedServicesTest(unittest.TestCase):
    """The six services that use the lake are outside Compose's default selection, and on every run of the connection playbook, whatever its bucket check
    finds, their containers are set to restart "no"; a check that does not find the bucket ready stops them."""

    def gated(self) -> set[str]:
        return {service for name in (LAKE_NAME, "compose_stack_orchestration_services", STREAM_NAME) for service in variable(name)}

    def connection(self) -> list[dict[str, Any]]:
        """The tasks of the connection playbook in the order they run when nothing fails: a block's tasks in place of the block."""
        return [inner for task in task_list(CONNECTION)[0]["tasks"] for inner in task.get("block", [task])]

    def guarded(self) -> dict[str, Any]:
        """The block that holds the bucket check."""
        tasks: list[dict[str, Any]] = task_list(CONNECTION)[0]["tasks"]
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
        for path in sorted((COMPOSE / "services").glob("*.yml")):
            for name, service in mapping(load_yaml(path.read_text()))["services"].items():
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
        unset = variable("compose_stack_environment_unset")
        self.assertEqual("-u", unset[unset.index("COMPOSE_PROFILES") - 1], "a caller's COMPOSE_PROFILES would win over the file")
        self.assertEqual("{{ compose_stack_compose_directory }}/profiles.env", variable("compose_stack_profiles_file"))
        rendered = [
            task
            for task in task_list(ROLES / "compose_stack" / "tasks" / "render_environment.yml")
            if (task.get("ansible.builtin.copy") or {}).get("dest") == "{{ compose_stack_profiles_file }}"
        ]
        (made,) = rendered
        self.assertIs(
            False,
            made["ansible.builtin.copy"].get("force", True),
            "the stack playbook makes the file only when it is missing and never changes it, so a repeat deploy reports no change there",
        )
        self.assertEqual("", made["ansible.builtin.copy"]["content"])
        for path in sorted((ROOT / "ansible").rglob("*.yml")):
            text = path.read_text()
            with self.subTest(path=str(path.relative_to(ROOT))):
                self.assertNotIn("'--profile', compose_stack_lake_profile", text)
                self.assertNotIn("--profile lake", text)
                self.assertNotIn("compose_stack_gated_docker", text)
        users = [path.relative_to(ROOT) for path in sorted((ROOT / "ansible").rglob("*.yml")) if "compose_stack_lake_profile" in path.read_text()]
        self.assertEqual([Path("ansible/connection.yml"), Path("ansible/group_vars/all.yml")], users)

    def test_the_pull_lists_and_pulls_the_services_of_every_profile_with_one_selection(self) -> None:
        text = (ROLES / "compose_stack" / "tasks" / "pull_images.yml").read_text()
        self.assertIn("{{ compose_stack_docker + ['--profile', '*', 'config', '--services'] }}", text)
        self.assertIn("{{ compose_stack_docker | map('quote') | join(' ') }} --profile '*' pull --quiet", text)
        self.assertNotIn("--profile', 'batch_", text)
        self.assertNotIn("--profile batch_", text)

    def test_the_gated_start_uses_the_one_compose_command_that_reads_the_shared_setting(self) -> None:
        tasks = task_list(ROLES / "compose_stack" / "tasks" / "start_orchestration.yml")
        self.assertEqual([], [task for task in tasks if "ansible.builtin.set_fact" in task])
        includes = [task for task in tasks if "ansible.builtin.include_tasks" in task]
        self.assertEqual(4, len(includes))
        for task in includes:
            with self.subTest(task=task["name"]):
                self.assertNotIn("compose_stack_docker", task.get("vars") or {})
        (admission,) = [task for task in tasks if "admission" in self.argv(task) or "compose_stack_admission_command" in self.argv(task)]
        self.assertTrue(self.argv(admission).startswith("{{ compose_stack_docker + "))


if __name__ == "__main__":
    unittest.main()
