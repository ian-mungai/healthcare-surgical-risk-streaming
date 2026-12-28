"""The role's step that applies the raw connection: its pins, its place in the deployment and the document it renders from the pinned release.

Applying the document to a running Airbyte needs the cluster and is proven in the host's live batch. These cases run the rendering step through the real
``ansible-playbook`` and read the task files for the rules that every task of the role keeps.
"""

from __future__ import annotations

import contextlib
import http.server
import json
import re
import shutil
import socket
import stat
import tempfile
import threading
import time
import unittest
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from scripts.project_config import ROOT
from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import group_variables
from tests.slow.ansible_support import PLAYBOOK_SECONDS, ansible_command, environment, run_playbook, staged_ansible
from tests.slow.test_airbyte_role import GROUP, OWNER, ROLE, flatten, role_tasks, run_tasks
from tests.slow.test_publisher_proxy import load_module

BUCKET = "imungai-example-project"
FULL_VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+")
VARIABLES: dict[str, object] = {
    "airbyte_landing_bucket": BUCKET,
    "airbyte_landing_region": "us-west-2",
    "airbyte_source_s3_version": "4.16.4",
    "airbyte_destination_s3_version": "1.9.11",
    "airbyte_web_port": 8000,
    "airbyte_namespace": "airbyte",
    "airbyte_connection_deadline_seconds": 600,
    "airbyte_connection_run_seconds": 1800,
    "airbyte_connection_scope": "full_release",
    "airbyte_bridge_address": "10.42.0.1",
    "airbyte_aistor_port": 9000,
    "airbyte_publisher_proxy_port": 9100,
}


def render(variables: dict[str, object]) -> tuple[int, str]:
    return run_tasks(["connection_document.yml"], variables)


class PinsTest(unittest.TestCase):
    def test_both_connectors_are_pinned_by_a_full_version_in_the_group_variables(self) -> None:
        variables = group_variables()
        for name in ("airbyte_source_s3_version", "airbyte_destination_s3_version"):
            with self.subTest(name=name):
                self.assertRegex(str(variables[name]), FULL_VERSION.pattern)

    def test_the_staging_size_has_one_explicit_value_that_the_host_settings_take(self) -> None:
        self.assertIn("airbyte_staging_size", group_variables())
        template = (ROLE / "templates" / "host.values.yaml.j2").read_text()
        self.assertEqual(2, template.count("{{ airbyte_staging_size | to_json }}"))

    def test_the_route_to_aistor_has_its_port_and_unit_and_the_retirement_its_folders(self) -> None:
        variables = group_variables()
        self.assertEqual("/opt/platform/bin", variables["airbyte_bin_directory"])
        self.assertEqual("/etc/sudoers.d", variables["airbyte_sudoers_directory"])
        self.assertEqual(9000, variables["airbyte_aistor_port"])
        self.assertEqual("airbyte-aistor-route", variables["airbyte_aistor_route_unit"])

    def test_the_landing_bucket_has_no_default_so_a_deployment_without_one_is_refused(self) -> None:
        self.assertEqual("", group_variables().get("airbyte_landing_bucket", ""))


class PlacementTest(unittest.TestCase):
    def test_the_stack_playbook_makes_the_route_to_aistor_and_retires_the_profiles_key_and_leaves_the_connection_to_its_own_playbook(self) -> None:
        tasks = load_yaml((ROLE / "tasks" / "main.yml").read_text())
        if not isinstance(tasks, list):
            self.fail("the task list must be a list")
        names = [str(task.get("ansible.builtin.include_tasks")) for task in tasks if isinstance(task, dict)]
        self.assertIn("retire_project_key.yml", names)
        self.assertIn("aistor_route.yml", names)
        self.assertLess(names.index("postgres_route.yml"), names.index("aistor_route.yml"), "the route is up before the release, like PostgreSQL's")
        self.assertLess(names.index("aistor_route.yml"), names.index("release.yml"))
        self.assertNotIn("connection.yml", names)
        self.assertNotIn("aws_key.yml", names)

    def test_the_connection_playbook_runs_the_connection_tasks_of_the_role_as_root_on_the_host_and_has_a_valid_syntax(self) -> None:
        playbook = load_yaml((staged_ansible() / "connection.yml").read_text())
        if not isinstance(playbook, list):
            self.fail("the playbook must be a list")
        (play,) = playbook
        self.assertEqual(("platform", True), (play["hosts"], play["become"]))
        task, verify, containers, restart, gate, start = play["tasks"]
        self.assertEqual({"name": "airbyte", "tasks_from": "connection.yml"}, task["ansible.builtin.include_role"])
        self.assertEqual({"name": "airbyte", "tasks_from": "verify_main_head.yml"}, verify["ansible.builtin.include_role"])
        self.assertIn("['ps', '--all', '--quiet']", containers["ansible.builtin.command"]["argv"])
        self.assertIn("'update', '--restart', 'no'", restart["ansible.builtin.command"]["argv"], "Docker never starts what uses the lake on its own")
        self.assertNotIn("bucket_ready", str(restart.get("when")), "the restart policy is set whatever the bucket check finds")
        read_state, check, clear, profile, notice, stop = gate["block"]
        self.assertTrue(gate["rescue"], "a failed check turns the lake profile off and stops what uses the lake")
        self.assertEqual("{{ compose_stack_aistor_state_file }}", read_state["ansible.builtin.slurp"]["src"])
        self.assertEqual({"name": "compose_stack", "tasks_from": "aistor_bucket_ready.yml"}, check["ansible.builtin.include_role"], "the check runs again here")
        self.assertEqual("{{ compose_stack_aistor_bucket_marker }}", clear["ansible.builtin.file"]["path"])
        ready = "(compose_stack_aistor_bucket_check | default({})).bucket_ready | default(false) is sameas true"
        self.assertEqual(f"not ({ready})", notice["when"], "the notice follows the check of this run")
        self.assertEqual("{{ compose_stack_profiles_file }}", profile["ansible.builtin.copy"]["dest"], "the lake profile is turned on in one place")
        self.assertEqual(f"not ({ready})", stop["when"], "what uses the lake stops when this run's check does not find the bucket ready")
        self.assertEqual(
            {"name": "compose_stack", "tasks_from": "start_orchestration.yml"}, start["ansible.builtin.include_role"], "the code location starts last"
        )
        self.assertEqual(ready, start["when"], "nothing that uses the lake starts without the bucket check of this run")
        with tempfile.TemporaryDirectory(prefix="connection_syntax_") as scratch:
            result = ansible_command(
                "ansible-playbook",
                ["--syntax-check", "connection.yml"],
                cwd=staged_ansible(),
                env=environment(Path(scratch)) | {"ANSIBLE_CONFIG": "ansible.cfg"},
                timeout=PLAYBOOK_SECONDS,
                places=(Path(scratch),),
            )
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_the_connection_tasks_place_no_key_and_read_the_saved_bridge_before_they_render_the_document(self) -> None:
        names = [str(task.get("ansible.builtin.include_tasks")) for task in role_tasks()["connection.yml"]]
        # The other includes are the saved route, the deletion of the job pods that the connection work started and the stop of the ingestion group; none
        # places a key.
        self.assertEqual(["saved_bridge.yml", "connection_document.yml", "job_pods.yml", "group_stop.yml"], [name for name in names if name != "None"])

    def test_the_module_gets_the_document_the_local_address_the_namespace_and_a_deadline(self) -> None:
        module = next(task for task in role_tasks()["connection.yml"] if "document" in task.get("airbyte_connection", {}))
        arguments = module["airbyte_connection"]
        self.assertEqual("{{ airbyte_connection_document }}", arguments["document"])
        self.assertIn("127.0.0.1:{{ airbyte_web_port }}", arguments["base_url"])
        self.assertEqual("{{ airbyte_namespace }}", arguments["namespace"])
        self.assertEqual("{{ airbyte_secrets_directory }}", arguments["secrets_directory"])
        self.assertEqual({"document", "base_url", "namespace", "timeout_seconds", "run_seconds", "secrets_directory"}, set(arguments), "no record file")
        self.assertEqual("{{ airbyte_connection_deadline_seconds }}", arguments["timeout_seconds"])
        self.assertEqual("{{ airbyte_connection_run_seconds }}", arguments["run_seconds"])
        self.assertEqual('"{{ airbyte_connection_run_seconds | int + 60 }}"', f'"{module["timeout"]}"')

    def test_every_command_of_the_new_files_has_a_deadline_and_runs_on_this_computer_for_the_repository(self) -> None:
        for task in role_tasks()["connection_document.yml"]:
            if "ansible.builtin.command" in task:
                self.assertIn("timeout", task)
                self.assertEqual("localhost", task["delegate_to"])
                self.assertIs(False, task["become"])


class DocumentTest(unittest.TestCase):
    def document(self, variables: dict[str, object]) -> dict[str, Any]:
        code, output = render(variables)
        self.assertEqual(0, code, output)
        marker = '"airbyte_connection_document": '
        if marker not in output:
            self.fail("the rendering step shows no document")
        parsed: dict[str, Any] = json.JSONDecoder().raw_decode(output, output.index(marker) + len(marker))[0]
        return parsed

    def test_the_destination_names_the_route_to_aistor_on_the_bridge_address_and_the_source_takes_no_key(self) -> None:
        document = self.document(VARIABLES)
        self.assertEqual("http://10.42.0.1:9000", document["destination"]["configuration"]["s3_endpoint"])
        self.assertEqual({"auth_type": "iam_user"}, document["source"]["configuration"]["credentials"])
        self.assertEqual("http://10.42.0.1:9100", document["source"]["configuration"]["endpoint"])
        moved = self.document(VARIABLES | {"airbyte_bridge_address": "10.42.9.1", "airbyte_aistor_port": 9100})
        self.assertEqual("http://10.42.9.1:9100", moved["destination"]["configuration"]["s3_endpoint"])

    def test_a_deployment_without_the_bridge_address_or_with_an_endpoint_that_is_not_a_private_address_is_refused(self) -> None:
        for change in (
            {"airbyte_bridge_address": ""},
            {"airbyte_bridge_address": "8.8.8.8"},
            {"airbyte_aistor_port": 0},
            {"airbyte_aistor_port": 70000},
            {"airbyte_publisher_proxy_port": 0},
            {"airbyte_publisher_proxy_port": 70000},
        ):
            with self.subTest(change=change):
                code, output = render(VARIABLES | change)
                self.assertNotEqual(0, code, output)

    def test_the_rendered_document_names_the_bucket_the_region_and_both_pinned_versions(self) -> None:
        document = self.document(VARIABLES)
        self.assertEqual(BUCKET, document["destination"]["configuration"]["s3_bucket_name"])
        self.assertEqual("us-west-2", document["destination"]["configuration"]["s3_bucket_region"])
        self.assertEqual("4.16.4", document["source"]["definition"]["dockerImageTag"])
        self.assertEqual("1.9.11", document["destination"]["definition"]["dockerImageTag"])
        self.assertEqual(6390, len(document["source"]["configuration"]["streams"][0]["globs"]))

    def test_the_scope_full_release_selects_the_pins_6390_files_and_fixed_sample_the_12_of_the_sample(self) -> None:
        self.assertEqual(6390, len(self.document(VARIABLES | {"airbyte_connection_scope": "full_release"})["source"]["configuration"]["streams"][0]["globs"]))
        self.assertEqual(12, len(self.document(VARIABLES | {"airbyte_connection_scope": "fixed_sample"})["source"]["configuration"]["streams"][0]["globs"]))

    def test_another_scope_is_refused_and_the_scope_defaults_to_the_full_release(self) -> None:
        code, output = render(VARIABLES | {"airbyte_connection_scope": "everything"})
        self.assertNotEqual(0, code)
        self.assertIn("airbyte_connection_scope", output)
        self.assertEqual("full_release", group_variables()["airbyte_connection_scope"])

    def test_a_deployment_without_a_bucket_or_a_region_is_refused_and_says_which(self) -> None:
        for name in ("airbyte_landing_bucket", "airbyte_landing_region"):
            with self.subTest(name=name):
                code, output = render(VARIABLES | {name: ""})
                self.assertNotEqual(0, code)
                self.assertIn(name, output)

    def test_a_bucket_that_is_not_a_bucket_name_is_refused_by_the_renderer(self) -> None:
        code, output = render(VARIABLES | {"airbyte_landing_bucket": "Not A Bucket"})
        self.assertNotEqual(0, code)
        self.assertIn("the bucket is not a valid bucket name", output)


class AistorStateTest(unittest.TestCase):
    """The connection needs the account of the AIStor step, which exists only when AIStor started. The step's state file says which."""

    def run_with(self, state: str | None, *, check: bool = False) -> tuple[int, str]:
        """The connection tasks with the state file as given. ``check`` runs Ansible in check mode, where a module with no check mode is skipped by name, on a
        copy of the role whose two clean-up files (the job pods' deletion and the stop of the ingestion group), which need the cluster, only say their name."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            state_file = folder / "aistor_state" / "state"
            state_file.parent.mkdir()
            if state is not None:
                state_file.write_text(state)
            # The host's copy says started whatever the authority says: the connection step reads the authority only.
            (folder / "aistor.state").write_text("started\n")
            variables = VARIABLES | {
                "compose_stack_aistor_container_state_file": str(state_file),
                "compose_stack_aistor_state_file": str(folder / "aistor.state"),
                "pod_guard_directory": str(folder / "pod_guard"),
            }
            if not check:
                return run_tasks(["connection.yml"], variables)
            role = folder / "airbyte"
            shutil.copytree(ROLE, role)
            for name in ("job_pods.yml", "group_stop.yml"):
                (role / "tasks" / name).write_text(f"- name: Clean up by {name}\n  ansible.builtin.debug:\n    msg: ran {name}\n")
            playbook = folder / "check.yml"
            include = f"    - ansible.builtin.include_role:\n        name: {role}\n        tasks_from: connection.yml\n"
            playbook.write_text(f"- hosts: localhost\n  connection: local\n  gather_facts: false\n  tasks:\n{include}")
            result = run_playbook(folder, playbook, ["--check", "-v", "-i", "localhost,", "--extra-vars", json.dumps(variables)])
            return result.returncode, result.stdout + result.stderr

    def test_a_deploy_whose_aistor_step_was_skipped_for_want_of_a_licence_skips_the_connection_with_a_notice_and_goes_on(self) -> None:
        code, output = self.run_with("skipped: no AIStor licence file was on the host at the last deploy; place the licence and deploy again\n", check=True)
        self.assertEqual(0, code, output)
        self.assertIn("the raw connection is skipped", output)
        self.assertNotIn("Pause the raw connection", output, "the deploy changes no connection that is there")
        for name in (
            "Create what the raw connection lacks in Airbyte, and stop with no write when an object that is there differs",
            "Render the document of the raw connection",
        ):
            header = output.index(f"{name}] ")
            self.assertIn("skipping", output[header : header + 400], f"{name} was skipped")
        for name in ("job_pods.yml", "group_stop.yml"):
            self.assertIn(f"ran {name}", output, "the clean-up after the connection work runs also when the connection is skipped")

    def test_the_connection_step_reads_the_authoritative_record_and_no_task_of_it_writes_an_object_that_is_there(self) -> None:
        tasks = role_tasks()["connection.yml"]
        (read,) = [task for task in tasks if "ansible.builtin.slurp" in task]
        self.assertEqual("{{ compose_stack_aistor_container_state_file }}", read["ansible.builtin.slurp"]["src"])
        modules = [task["airbyte_connection"] for task in tasks if "airbyte_connection" in task]
        self.assertEqual(["apply"], [module.get("operation", "apply") for module in modules], "no pause and no other operation")

    def test_a_started_aistor_lets_the_connection_go_on_to_the_saved_bridge_record(self) -> None:
        code, output = self.run_with("started\n")
        self.assertNotEqual(0, code, "no pod guard record is there, so the run stops at it")
        self.assertIn("The pod guard's saved bridge record", output)

    def test_no_state_or_a_state_that_is_not_known_stops_the_deploy_and_names_the_step(self) -> None:
        for label, state in (("missing", None), ("empty", ""), ("another word", "starting\n"), ("started and more", "started\nskipped: x\n")):
            with self.subTest(label):
                code, output = self.run_with(state)
                self.assertNotEqual(0, code, output)
                self.assertIn("AIStor step", output)
                self.assertNotIn("the raw connection is skipped", output)


class AistorRouteTest(unittest.TestCase):
    """Airbyte's pods reach AIStor through a socket on the bridge address that forwards to AIStor's published port, in the form of PostgreSQL's route."""

    def test_the_route_is_the_generic_route_of_the_role_with_the_unit_and_the_port_of_aistor_and_no_second_form(self) -> None:
        (task,) = [task for task in role_tasks()["aistor_route.yml"] if "ansible.builtin.include_tasks" in task]
        self.assertEqual("record_route.yml", task["ansible.builtin.include_tasks"])
        self.assertEqual(
            {
                "airbyte_route_unit": "{{ airbyte_aistor_route_unit }}",
                "airbyte_route_listen_port": "{{ airbyte_aistor_port }}",
                "airbyte_route_target_port": "{{ airbyte_aistor_target_port }}",
            },
            task["vars"],
        )

    def test_a_saved_route_port_other_than_the_default_listens_there_and_still_forwards_to_the_port_that_compose_publishes(self) -> None:
        """The saved bridge record sets the port that the pods dial; AIStor's container publishes where Compose says, whatever that record holds."""
        (task,) = [task for task in role_tasks()["aistor_route.yml"] if "ansible.builtin.include_tasks" in task]
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "units").mkdir()
            # The units of the route with the variables that the role's include passes, as Ansible renders them from the group variables.
            variables: dict[str, object] = group_variables() | {
                "airbyte_owner": OWNER,
                "airbyte_group": GROUP,
                "airbyte_bridge_address": "10.42.9.1",
                "airbyte_postgres_unit_directory": str(folder / "units"),
                "airbyte_aistor_port": 9200,
            }
            code, output = run_tasks(["record_route_units.yml"], variables | task["vars"])
            socket = (folder / "units" / "airbyte-aistor-route.socket").read_text()
            service = (folder / "units" / "airbyte-aistor-route.service").read_text()
        self.assertEqual(0, code, output)
        self.assertIn("ListenStream=10.42.9.1:9200\n", socket)
        self.assertIn("ExecStart=/usr/lib/systemd/systemd-socket-proxyd 127.0.0.1:9000\n", service)

    def test_the_units_it_makes_listen_on_the_bridge_address_and_forward_to_the_local_address_of_aistor(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "units").mkdir()
            variables: dict[str, object] = {
                "airbyte_owner": OWNER,
                "airbyte_group": GROUP,
                "airbyte_bridge_address": "10.42.9.1",
                "airbyte_postgres_unit_directory": str(folder / "units"),
                "airbyte_route_unit": "airbyte-aistor-route",
                "airbyte_route_listen_port": 9000,
                "airbyte_route_target_port": 9000,
            }
            code, output = run_tasks(["record_route_units.yml"], variables)
            socket = (folder / "units" / "airbyte-aistor-route.socket").read_text()
            service = (folder / "units" / "airbyte-aistor-route.service").read_text()
        self.assertEqual(0, code, output)
        self.assertIn("ListenStream=10.42.9.1:9000\n", socket)
        self.assertIn("ExecStart=/usr/lib/systemd/systemd-socket-proxyd 127.0.0.1:9000\n", service)

    def test_the_target_is_the_port_that_the_aistor_service_publishes_on_the_local_address_and_no_deploy_file_moves_it(self) -> None:
        document: Any = load_yaml((staged_ansible().parent / "compose" / "services" / "aistor.yml").read_text())
        published = document["services"]["aistor"]["ports"]
        self.assertEqual([f"127.0.0.1:${{AISTOR_HOST_PORT:-{group_variables()['airbyte_aistor_target_port']}}}:9000"], published)
        texts = [
            path
            for path in (staged_ansible().parent / "ansible").rglob("*")
            if path.is_file() and path.suffix in (".yml", ".yaml", ".j2", ".py", ".cfg", ".sh")
        ]
        setters = [str(path.relative_to(staged_ansible().parent)) for path in texts if "AISTOR_HOST_PORT" in path.read_text()]
        self.assertEqual([], setters, "the published port is Compose's default, so the route's target is that default")


class PublisherRouteTest(unittest.TestCase):
    """The source reads the publisher's bucket through the keyless proxy on the bridge address, which systemd starts on the first connection."""

    def units(self, folder: Path, extra: dict[str, object] | None = None) -> tuple[int, str]:
        variables: dict[str, object] = {
            "airbyte_owner": OWNER,
            "airbyte_group": GROUP,
            "airbyte_directory": str(folder / "airbyte"),
            "airbyte_bridge_address": "10.42.9.1",
            "airbyte_postgres_unit_directory": str(folder / "units"),
            "airbyte_publisher_proxy_script": str(folder / "sbin" / "publisher_proxy"),
            "airbyte_publisher_proxy_unit": "airbyte-publisher-route",
            "airbyte_publisher_proxy_port": 9100,
        }
        return run_tasks(["publisher_route_units.yml"], variables | (extra or {}))

    @staticmethod
    def make_folders(folder: Path) -> None:
        for name in ("units", "sbin", "airbyte"):
            (folder / name).mkdir()

    def test_the_route_is_made_before_the_release_and_after_the_bridge_address_is_known(self) -> None:
        tasks = load_yaml((ROLE / "tasks" / "main.yml").read_text())
        if not isinstance(tasks, list):
            self.fail("the task list must be a list")
        names = [str(task.get("ansible.builtin.include_tasks")) for task in tasks if isinstance(task, dict)]
        self.assertIn("publisher_route.yml", names)
        self.assertLess(names.index("saved_bridge.yml"), names.index("publisher_route.yml"))
        self.assertLess(names.index("publisher_route.yml"), names.index("release.yml"))

    def test_the_port_and_the_unit_have_their_own_values_and_the_port_differs_from_the_other_two(self) -> None:
        variables = group_variables()
        self.assertEqual(("airbyte-publisher-route", 9100), (variables["airbyte_publisher_proxy_unit"], variables["airbyte_publisher_proxy_port"]))
        self.assertEqual(3, len({variables["airbyte_aistor_port"], variables["airbyte_publisher_proxy_port"], variables["airbyte_database_port"]}))

    def test_the_units_listen_on_the_bridge_address_start_the_script_by_socket_activation_and_the_script_is_placed_as_it_is(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            self.make_folders(folder)
            code, output = self.units(folder)
            listener = (folder / "units" / "airbyte-publisher-route.socket").read_text()
            service = (folder / "units" / "airbyte-publisher-route.service").read_text()
            placed = (folder / "sbin" / "publisher_proxy").read_bytes()
            mode = stat.S_IMODE((folder / "sbin" / "publisher_proxy").stat().st_mode)
        self.assertEqual(0, code, output)
        self.assertEqual((ROLE / "files" / "publisher_proxy.py").read_bytes(), placed)
        self.assertEqual(0o755, mode, "the service's throwaway user reads the script as one of the others")
        self.assertIn("ListenStream=10.42.9.1:9100\n", listener)
        self.assertIn("FreeBind=true\n", listener)
        self.assertRegex(service, rf"ExecStart=/usr/bin/python3 -I {re.escape(str(folder))}/sbin/publisher_proxy\n")
        for line in ("DynamicUser=yes", "NoNewPrivileges=yes", "ProtectSystem=strict", "ProtectHome=yes", "PrivateTmp=yes"):
            self.assertIn(line + "\n", service)
        self.assertNotIn("socket-proxyd", service)

    def test_the_script_has_the_place_and_the_owner_of_the_hosts_other_helpers(self) -> None:
        variables = group_variables()
        self.assertEqual("/usr/local/sbin/publisher_proxy", variables.get("airbyte_publisher_proxy_script"))
        self.assertEqual(("root", "root"), (variables["airbyte_owner"], variables["airbyte_group"]))

    def test_the_copy_of_an_earlier_deploy_is_removed_and_the_folder_and_its_other_files_stay(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            self.make_folders(folder)
            for name in ("publisher_proxy.py", "values.yaml"):
                (folder / "airbyte" / name).write_text("kept\n")
            code, output = self.units(folder)
            self.assertEqual(0, code, output)
            self.assertEqual(["values.yaml"], [path.name for path in (folder / "airbyte").iterdir()])
            code, output = self.units(folder)
        self.assertEqual(0, code, output)
        self.assertRegex(output, r"changed=0\s")

    def test_a_second_run_changes_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            self.make_folders(folder)
            self.units(folder)
            code, output = self.units(folder)
        self.assertEqual(0, code, output)
        self.assertRegex(output, r"changed=0\s")

    def test_a_port_or_a_unit_name_that_is_not_valid_stops_the_run_before_any_unit_is_written(self) -> None:
        changes: tuple[dict[str, object], ...] = (
            {"airbyte_publisher_proxy_port": 0},
            {"airbyte_publisher_proxy_port": 70000},
            {"airbyte_publisher_proxy_unit": "Bad Name"},
        )
        for change in changes:
            with self.subTest(change=change), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                self.make_folders(folder)
                code, output = self.units(folder, change)
                self.assertNotEqual(0, code, output)
                self.assertIn("the publisher route's unit name", output)
                self.assertEqual([], list((folder / "units").iterdir()))


class PublisherRouteAnswerTest(unittest.TestCase):
    """systemd starts the proxy at the first connection, so a started socket does not show that the script runs: the deploy sends one request through it. The
    request is one that the proxy refuses by itself (its 403 and its own header), so the check asks nothing of the publisher. The real script answers here, on a
    local socket. Failure modes: no answer, another status, a 403 of another server, a redirect to the proxy, a first start that takes longer than one request
    waits, a request that reaches the host late, an answer that arrives piece by piece, one that never comes, a proxy or a curl settings
    file of the login that takes part, and a check run, which must ask nothing because it started nothing."""

    def verify(self, port: int, seconds: int = 1, **more: object) -> tuple[int, str]:
        variables: dict[str, object] = {"airbyte_bridge_address": "127.0.0.1", "airbyte_publisher_proxy_port": port}
        return run_tasks(["verify_publisher_route.yml"], variables | {"airbyte_publisher_deadline_seconds": seconds} | more)

    @staticmethod
    def proxy_server(listener: socket.socket) -> http.server.ThreadingHTTPServer:
        proxy = load_module()
        made: http.server.ThreadingHTTPServer = proxy.make_server(listener, proxy.Upstream(host="127.0.0.1", port=9, secure=False, timeout=5.0))
        return made

    @staticmethod
    @contextlib.contextmanager
    def serving(server: http.server.HTTPServer) -> Iterator[int]:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield int(server.server_address[1])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=10)

    def test_the_check_runs_after_the_readiness_check_when_the_pods_and_so_the_bridge_are_up(self) -> None:
        tasks = load_yaml((ROLE / "tasks" / "main.yml").read_text())
        if not isinstance(tasks, list):
            self.fail("the task list must be a list")
        names = [str(task.get("ansible.builtin.include_tasks")) for task in tasks if isinstance(task, dict)]
        self.assertEqual("verify_publisher_route.yml", names[names.index("verify.yml") + 1])

    def test_the_proxys_own_refusal_passes_changes_nothing_and_asks_the_publisher_nothing(self) -> None:
        proxy = load_module()
        listener = socket.create_server(("127.0.0.1", 0))
        with socket.create_server(("127.0.0.1", 0)) as publisher:
            publisher.setblocking(False)
            upstream = proxy.Upstream(host="127.0.0.1", port=publisher.getsockname()[1], secure=False, timeout=5.0)
            with self.serving(proxy.make_server(listener, upstream)) as port:
                code, output = self.verify(port)
            with self.assertRaises(BlockingIOError):
                publisher.accept()
        self.assertEqual(0, code, output)
        self.assertIn('"stdout": "403 refused"', output)
        self.assertRegex(output, r"changed=0\s+unreachable=0\s+failed=0\s")

    def test_a_script_that_does_not_start_and_an_answer_that_is_not_the_proxys_stop_the_deploy(self) -> None:
        class Closed(http.server.BaseHTTPRequestHandler):
            """What a client sees when the service ends before it answers: a connection that closes with no reply."""

            def handle(self) -> None:
                return

        with self.subTest(answer="none"), self.serving(http.server.HTTPServer(("127.0.0.1", 0), Closed)) as port:
            code, output = self.verify(port)
            self.assertNotEqual(0, code, output)
            self.assertIn("Ask the publisher's proxy", output)
            self.assertRegex(output, r"failed=1\s")
        with self.subTest(answer="another status"), self.serving(http.server.HTTPServer(("127.0.0.1", 0), http.server.BaseHTTPRequestHandler)) as port:
            code, output = self.verify(port)
            self.assertNotEqual(0, code, output)
            self.assertIn('"stdout": "501 "', output)

    def test_a_refusal_of_another_server_and_a_redirect_to_the_proxy_stop_the_deploy(self) -> None:
        class Refusing(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                self.send_error(403)

        with self.serving(http.server.HTTPServer(("127.0.0.1", 0), Refusing)) as port:
            code, output = self.verify(port)
        self.assertNotEqual(0, code, output)
        self.assertRegex(output, r"failed=1\s")

        class Cut(http.server.BaseHTTPRequestHandler):
            """The status and the header of the proxy with a body that ends before its length."""

            def do_GET(self) -> None:
                self.send_response(403)
                self.send_header("X-Publisher-Proxy", "refused")
                self.send_header("Content-Length", "1")
                self.end_headers()

        with self.serving(http.server.HTTPServer(("127.0.0.1", 0), Cut)) as port:
            code, output = self.verify(port)
        self.assertNotEqual(0, code, output)
        with self.serving(self.proxy_server(socket.create_server(("127.0.0.1", 0)))) as target:

            class Redirecting(http.server.BaseHTTPRequestHandler):
                def do_GET(self) -> None:
                    self.send_response(302)
                    self.send_header("Location", f"http://127.0.0.1:{target}/")
                    self.end_headers()

            with self.serving(http.server.HTTPServer(("127.0.0.1", 0), Redirecting)) as port:
                code, output = self.verify(port)
            self.assertNotEqual(0, code, output)
            self.assertIn('"stdout": "302 "', output)
            self.assertEqual(0, self.verify(target)[0], "the control: the target of the redirect is the proxy")

    def test_a_first_start_that_is_slower_than_one_request_passes_within_the_deadline(self) -> None:
        """The socket takes the connections at once, as systemd's does, and the script answers them only after the first request gave up."""
        listener = socket.create_server(("127.0.0.1", 0))
        port = int(listener.getsockname()[1])
        started: list[http.server.HTTPServer] = []

        def start() -> None:
            started.append(self.proxy_server(listener))
            started[0].serve_forever()

        timer = threading.Timer(25, start)
        timer.start()
        try:
            code, output = self.verify(port, seconds=60)
        finally:
            timer.join(timeout=0.1)
            for server in started:
                server.shutdown()
            timer.cancel()
            timer.join(timeout=10)
            listener.close()
        self.assertEqual(0, code, output)
        self.assertIn("FAILED - RETRYING", output)

    def test_a_request_that_reaches_the_host_late_passes_when_the_proxy_answers(self) -> None:
        """The way to the host takes 10 seconds, as over a slow or lossy connection: the Python that runs the module starts later. The proxy is quick."""
        with tempfile.TemporaryDirectory() as scratch, self.serving(self.proxy_server(socket.create_server(("127.0.0.1", 0)))) as port:
            slow = Path(scratch).resolve() / "slow_python"
            slow.write_text(f'#!/bin/sh\nsleep 10\nexec "{ROOT}/.venv/bin/python" "$@"\n')
            slow.chmod(0o700)
            code, output = self.verify(port, seconds=60, ansible_python_interpreter=str(slow))
        self.assertEqual(0, code, output)

    def test_an_answer_that_arrives_piece_by_piece_is_ended_and_the_proxy_is_asked_again(self) -> None:
        """Another server sends one header line each second and never ends its answer; the proxy takes the connections after it."""
        listener = socket.create_server(("127.0.0.1", 0))
        port = int(listener.getsockname()[1])
        stop = threading.Event()
        started: list[http.server.HTTPServer] = []

        def drip() -> None:
            connection, _ = listener.accept()
            with connection, contextlib.suppress(OSError):
                connection.sendall(b"HTTP/1.1 403 Forbidden\r\nX-Publisher-Proxy: refused\r\n")
                while not stop.wait(1):
                    connection.sendall(b"X-Piece: 1\r\n")
            if not stop.is_set():
                started.append(self.proxy_server(listener))
                started[0].serve_forever()

        thread = threading.Thread(target=drip, daemon=True)
        thread.start()
        try:
            code, output = self.verify(port, seconds=60)
        finally:
            stop.set()
            for server in started:
                server.shutdown()
            thread.join(timeout=10)
            listener.close()
        self.assertEqual(0, code, output)
        self.assertIn("FAILED - RETRYING", output)

    def test_a_script_that_never_answers_stops_the_deploy_at_the_deadline(self) -> None:
        with socket.create_server(("127.0.0.1", 0)) as listener:
            began = time.monotonic()
            code, output = self.verify(int(listener.getsockname()[1]), seconds=5)
        self.assertNotEqual(0, code, output)
        self.assertLess(time.monotonic() - began, 45, "one request after the deadline is not started")
        self.assertRegex(output, r"failed=1\s")
        self.assertEqual(60, group_variables()["airbyte_publisher_deadline_seconds"])

    def test_no_proxy_and_no_settings_file_of_the_login_takes_part_in_the_request(self) -> None:
        other = http.server.HTTPServer(("127.0.0.1", 0), http.server.BaseHTTPRequestHandler)
        with (
            tempfile.TemporaryDirectory() as scratch,
            self.serving(self.proxy_server(socket.create_server(("127.0.0.1", 0)))) as port,
            self.serving(other) as wrong,
        ):
            folder = Path(scratch).resolve()
            (folder / ".curlrc").write_text(f'url = "http://127.0.0.1:{wrong}/from_the_settings"\n')
            tasks = staged_ansible() / "roles" / "airbyte" / "tasks" / "verify_publisher_route.yml"
            login = {"HOME": str(folder), "http_proxy": f"http://127.0.0.1:{wrong}"}
            play = {"hosts": "localhost", "connection": "local", "gather_facts": False, "environment": login}
            playbook = folder / "check.yml"
            playbook.write_text(json.dumps([play | {"tasks": [{"ansible.builtin.include_tasks": str(tasks)}]}]))
            variables = {"airbyte_bridge_address": "127.0.0.1", "airbyte_publisher_proxy_port": port, "airbyte_publisher_deadline_seconds": 1}
            result = run_playbook(folder, playbook, ["-i", "localhost,", "--extra-vars", json.dumps(variables)])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_a_check_run_asks_nothing(self) -> None:
        with socket.create_server(("127.0.0.1", 0)) as listener, tempfile.TemporaryDirectory() as scratch:
            listener.setblocking(False)
            folder = Path(scratch).resolve()
            playbook = folder / "check.yml"
            tasks = staged_ansible() / "roles" / "airbyte" / "tasks" / "verify_publisher_route.yml"
            playbook.write_text(f"- hosts: localhost\n  connection: local\n  gather_facts: false\n  tasks:\n    - ansible.builtin.include_tasks: {tasks}\n")
            variables = {
                "airbyte_bridge_address": "127.0.0.1",
                "airbyte_publisher_proxy_port": listener.getsockname()[1],
                "airbyte_publisher_deadline_seconds": 1,
            }
            result = run_playbook(folder, playbook, ["--check", "-i", "localhost,", "--extra-vars", json.dumps(variables)])
            with self.assertRaises(BlockingIOError):
                listener.accept()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)


class RetireProjectKeyTest(unittest.TestCase):
    """The project profile's key, which an earlier deploy placed for Airbyte, is removed from the host with the script and the sudo drop-in that placed it."""

    def play(self, folder: Path) -> tuple[int, str]:
        variables: dict[str, object] = {
            "airbyte_bin_directory": str(folder / "bin"),
            "airbyte_secrets_directory": str(folder / "secrets"),
            "airbyte_sudoers_directory": str(folder / "sudoers.d"),
        }
        return run_tasks(["retire_project_key.yml"], variables)

    def plant(self, folder: Path) -> list[Path]:
        for name in ("bin", "secrets/airbyte", "sudoers.d"):
            (folder / name).mkdir(parents=True, exist_ok=True)
        old = [
            folder / "bin" / "airbyte_key_install",
            folder / "sudoers.d" / "airbyte_key_install",
            folder / "secrets" / "airbyte" / "aws_access_key_id",
            folder / "secrets" / "airbyte" / "aws_secret_access_key",
        ]
        for path in old:
            path.write_text("planted\n")
        return old

    def test_the_script_the_drop_in_and_the_two_old_key_files_are_removed_and_nothing_else_is(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            old = self.plant(folder)
            kept = [folder / "bin" / "secret_files.py", folder / "secrets" / "airbyte" / "access_key_id", folder / "secrets" / "airbyte" / "secret_access_key"]
            for path in kept:
                path.write_text("kept\n")
            code, output = self.play(folder)
            self.assertEqual(0, code, output)
            self.assertEqual([False] * 4, [path.exists() for path in old])
            self.assertEqual([True] * 3, [path.exists() for path in kept])
            self.assertNotIn("planted", output)

    def test_a_second_run_changes_nothing_and_a_host_that_never_had_them_passes(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            self.plant(folder)
            self.play(folder)
            code, output = self.play(folder)
            self.assertEqual(0, code, output)
            self.assertRegex(output, r"changed=0\s")
        with tempfile.TemporaryDirectory() as scratch:
            code, output = self.play(Path(scratch))
            self.assertEqual(0, code, output)


class FlattenTest(unittest.TestCase):
    def test_every_task_of_the_new_files_is_named(self) -> None:
        for name in (
            "connection.yml",
            "connection_document.yml",
            "aistor_route.yml",
            "publisher_route.yml",
            "publisher_route_units.yml",
            "verify_publisher_route.yml",
            "retire_project_key.yml",
        ):
            for task in flatten(role_tasks()[name]):
                with self.subTest(file=name):
                    self.assertIn("name", task)


if __name__ == "__main__":
    unittest.main()
