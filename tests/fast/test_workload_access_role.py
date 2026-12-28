"""The deploy gives each workload its own AIStor session and no AWS access: the role that places the credential helper, the AIStor step that makes each
workload's user before the first session, and the OpenBao role that lets only the helper read the keys.

The cases read the tracked playbook files. The helper's own calls are in ``tests/slow/test_workload_credentials.py`` and the module that makes the users is in
``tests/fast/test_aistor_workload_users.py``. ``StoppedStepTest`` runs the step of the workload users through the real ``ansible-playbook`` with the real
module, a made-up ``docker`` and a made-up OpenBao. A live deploy of the real roles is the host run's job.
"""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import jinja2

from scripts.stack.yaml_text import load_yaml
from tests.fast import test_aistor_workload_users as workload
from tests.fast.test_openbao_client import login_reply, secret_reply
from tests.slow import ansible_support

ROOT = Path(__file__).resolve().parents[2]
ROLES = ROOT / "ansible" / "roles"
ACCESS = ROLES / "workload_access"
STACK = ROLES / "compose_stack" / "tasks"
HELPER = ACCESS / "files" / "workload_credentials.py"
FORBIDDEN = ("amazonaws.com", "169.254.169.254", "role_arn", "security-credentials", "AssumeRole\\b.*RoleArn")


def tasks(path: Path) -> list[dict[str, Any]]:
    document: Any = load_yaml(path.read_text())
    found: list[dict[str, Any]] = document
    return found


def flat(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every task of a list, with the tasks of its blocks in place of the block."""
    found: list[dict[str, Any]] = []
    for entry in entries:
        found.extend(flat(entry["block"]) if "block" in entry else [entry])
    return found


def position(entries: list[dict[str, Any]], needle: str) -> int:
    for index, entry in enumerate(flat(entries)):
        if needle in str(entry):
            return index
    raise AssertionError(f"no task of the step mentions {needle}")


class RoleTest(unittest.TestCase):
    def test_no_file_of_the_role_or_the_helper_names_an_aws_address_a_role_or_the_instance_metadata(self) -> None:
        for path in (*sorted((ACCESS / "tasks").glob("*.yml")), ACCESS / "defaults" / "main.yml", HELPER):
            text = path.read_text()
            for word in FORBIDDEN:
                with self.subTest(file=path.name, word=word):
                    self.assertIsNone(re.search(word, text), f"{path.name} names {word}")

    def test_the_shared_session_check_is_installed_beside_the_helper_before_the_helper_and_only_root_reads_it(self) -> None:
        steps = flat(tasks(ACCESS / "tasks" / "main.yml"))
        copies = [(index, task["ansible.builtin.copy"]) for index, task in enumerate(steps) if "ansible.builtin.copy" in task]
        (helper_index, helper_copy), *_ = [(index, copy) for index, copy in copies if copy.get("src") == "workload_credentials.py"]
        (shared_index, shared_copy), *_ = [(index, copy) for index, copy in copies if str(copy.get("src", "")).endswith("sts_session.py")]
        self.assertEqual("{{ role_path }}/../secret_files/module_utils/sts_session.py", shared_copy["src"])
        self.assertEqual(str(Path(helper_copy["dest"]).parent / "sts_session.py"), shared_copy["dest"])
        self.assertEqual(("root", "root", "0600"), (shared_copy["owner"], shared_copy["group"], shared_copy["mode"]))
        self.assertLess(shared_index, helper_index)

    def test_the_helper_is_given_the_address_the_region_the_openbao_sign_in_and_the_workloads_and_reads_nothing_else(self) -> None:
        defaults: Any = load_yaml((ACCESS / "defaults" / "main.yml").read_text())
        configuration = set(defaults["workload_access_configuration"])
        read = set(re.findall(r'configuration\["(\w+)"\]', HELPER.read_text())) | set(re.findall(r"configuration\.get\(\"(\w+)\"", HELPER.read_text()))
        self.assertEqual({"endpoint", "region", "openbao_address", "openbao_role", "secret_id_file", "workloads"}, configuration)
        self.assertLessEqual(read, configuration)

    def test_the_helper_reaches_aistor_on_the_loopback_address_and_its_openbao_role_is_its_own(self) -> None:
        defaults: Any = load_yaml((ACCESS / "defaults" / "main.yml").read_text())
        self.assertEqual("127.0.0.1:9000", defaults["workload_access_endpoint"])
        self.assertEqual("workload_access", defaults["workload_access_openbao_role"])
        self.assertIn("{{ workload_access_openbao_role }}.secret_id", defaults["workload_access_configuration"]["secret_id_file"])

    def test_the_folder_of_each_workload_is_made_for_its_group_before_the_stack_starts(self) -> None:
        folder = next(
            task
            for task in tasks(ACCESS / "tasks" / "main.yml")
            if "ansible.builtin.file" in task and "{{ item.name }}" in str(task["ansible.builtin.file"].get("path"))
        )
        self.assertEqual(
            {"path": "/run/workload_access/{{ item.name }}", "state": "directory", "owner": "root", "group": "workload_{{ item.name }}", "mode": "0750"},
            folder["ansible.builtin.file"],
        )
        self.assertEqual("{{ workload_access_workloads }}", folder["loop"])

    def test_the_first_sessions_are_made_after_the_users_not_by_the_host_playbook(self) -> None:
        main = str(tasks(ACCESS / "tasks" / "main.yml"))
        self.assertNotIn("systemctl start workload-credentials.service", main)
        renew = tasks(ACCESS / "tasks" / "renew.yml")
        self.assertIn("systemctl start workload-credentials.service", str(renew[0]))
        statted = next(task for task in renew if "ansible.builtin.stat" in task)["ansible.builtin.stat"]
        self.assertEqual((False, False), (statted["get_checksum"], statted["get_mime"]))
        checked = next(task for task in renew if "ansible.builtin.assert" in task)["ansible.builtin.assert"]["that"]
        self.assertIn("item.stat.mode == '0640'", checked)
        self.assertIn("item.stat.gid == item.item.gid", checked)

    def test_the_timer_renews_every_ten_minutes_and_the_service_waits_for_docker(self) -> None:
        text = (ACCESS / "tasks" / "main.yml").read_text()
        self.assertIn("OnUnitActiveSec=10min", text)
        self.assertIn("After=network-online.target docker.service", text)


class StorageStepTest(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = tasks(STACK / "storage.yml")

    def test_the_users_are_made_after_the_project_user_and_the_first_sessions_after_the_users(self) -> None:
        text = (STACK / "storage.yml").read_text()
        self.assertLess(text.index("aistor_project_user.yml"), text.index("aistor_workload_users.yml"))
        self.assertLess(text.index("aistor_workload_users.yml"), text.index("tasks_from: renew.yml"))

    def test_each_of_the_three_steps_waits_for_the_licence_like_the_project_user(self) -> None:
        for entry in flat(self.storage):
            if any(word in str(entry) for word in ("aistor_workload_users.yml", "renew.yml", "aistor_project_user.yml")):
                self.assertEqual("compose_stack_aistor_licence_present", entry["when"], entry["name"])

    def test_a_deploy_without_the_licence_reports_the_skipped_workload_users_and_falls_back_to_nothing_on_aws(self) -> None:
        text = (STACK / "storage.yml").read_text()
        skipped = next(entry for entry in flat(self.storage) if "Say that AIStor is skipped" in entry["name"])
        message = " ".join(str(skipped["ansible.builtin.debug"]["msg"]).split())
        self.assertIn("no workload user, session or data path is made", message)
        self.assertEqual("not compose_stack_aistor_licence_present", skipped["when"])
        for word in ("amazonaws", "aws_", "AWS_PROFILE", "sts.", "s3api"):
            self.assertNotIn(word, text)
            self.assertNotIn(word, (STACK / "aistor_workload_users.yml").read_text())

    def test_whether_the_host_was_new_is_read_from_the_projects_marker_before_the_project_step_writes_it(self) -> None:
        self.assertLess(position(self.storage, "compose_stack_aistor_bootstrap_marker"), position(self.storage, "aistor_project_user.yml"))
        statted = next(entry for entry in flat(self.storage) if "ansible.builtin.stat" in entry)["ansible.builtin.stat"]
        self.assertEqual((False, False), (statted["get_checksum"], statted["get_mime"]))
        self.assertEqual("{{ compose_stack_aistor_bootstrap_marker }}", statted["path"])

    def test_the_module_is_told_the_marker_of_its_own_the_record_of_a_first_bootstrap_and_the_repair_of_the_one_run_and_logs_nothing(self) -> None:
        users = flat(tasks(STACK / "aistor_workload_users.yml"))
        call = next(task for task in users if "aistor_workload_users" in task)
        arguments = call["aistor_workload_users"]
        self.assertTrue(call["no_log"])
        self.assertEqual("{{ aistor_workload_repair_once | default(false) | bool }}", arguments["repair"])
        self.assertEqual("{{ compose_stack_aistor_workloads_first_bootstrap_record }}", arguments["first_bootstrap_record_file"])
        self.assertEqual("{{ compose_stack_aistor_workloads_legacy_pending_marker }}", arguments["legacy_pending_marker_file"])
        self.assertNotIn("first_bootstrap", arguments)
        self.assertEqual("{{ compose_stack_aistor_workloads_marker }}", arguments["marker_file"])
        self.assertEqual("{{ compose_stack_compose_directory }}/workload_grants.json", arguments["grants_file"])
        defaults: Any = load_yaml((ROOT / "ansible" / "group_vars" / "all.yml").read_text())
        self.assertNotEqual(defaults["compose_stack_aistor_bootstrap_marker"], "{{ compose_stack_compose_directory }}/aistor.workloads")
        self.assertEqual("{{ compose_stack_compose_directory }}/aistor.workloads", defaults["compose_stack_aistor_workloads_marker"])
        self.assertEqual(
            "{{ compose_stack_compose_directory }}/aistor.workloads.first_bootstrap", defaults["compose_stack_aistor_workloads_first_bootstrap_record"]
        )
        self.assertEqual("{{ compose_stack_compose_directory }}/aistor.workloads.pending", defaults["compose_stack_aistor_workloads_legacy_pending_marker"])
        self.assertEqual("secret/data/services/workload_access", defaults["compose_stack_aistor_workload_openbao_path"])

    def test_a_password_file_of_each_workload_is_made_for_root_and_checked_with_the_others(self) -> None:
        made = next(task for task in tasks(STACK / "aistor_workload_users.yml") if "secret_file" in task)
        self.assertEqual("{{ compose_stack_secrets_directory }}/aistor/workload_{{ item.name }}_password", made["secret_file"]["path"])
        self.assertEqual("{{ workload_access_workloads }}", made["loop"])
        self.assertTrue(made["no_log"])
        verify = str(tasks(STACK / "verify_aistor_credentials.yml"))
        self.assertIn("workload_{{ item.name }}_password", verify + str(tasks(STACK / "aistor_workload_users.yml")))

    def test_the_hidden_step_shows_its_fixed_notice_and_one_fixed_line_for_every_other_failure(self) -> None:
        (block,) = [task for task in tasks(STACK / "aistor_workload_users.yml") if "block" in task]
        (module,) = block["block"]
        self.assertIn("aistor_workload_users", module)
        self.assertIs(True, module["no_log"])
        result = module["register"]
        notice, other = block["rescue"]
        self.assertEqual(f"{{{{ {result}.notice }}}}", notice["ansible.builtin.fail"]["msg"])
        self.assertEqual(f"{result}.notice is defined", notice["when"])
        self.assertNotIn("{{", other["ansible.builtin.fail"]["msg"], "any other failure shows fixed text only")
        self.assertNotIn("when", other)
        for shown in (notice, other):
            self.assertNotIn("no_log", shown)
        project = next(task for task in tasks(STACK / "aistor_project_user.yml") if "block" in task)
        self.assertEqual([sorted(task) for task in project["rescue"]], [sorted(task) for task in block["rescue"]], "as the step of the project user does it")
        self.assertNotEqual(project["block"][0]["register"], result)


PLANTED_FILE_VALUE = "planted-password-file-value-0123456789"
PLANTED_ANSWER = "planted_answer_policy_0123456789"
PLANTED_AUDIT = "planted-audit-password-0123456789abcdef"
AUDIT_PATH = "secret/data/services/aistor/audit"
# The made-up ``docker`` of the run: it answers the module's two reads of the first account and holds no state. The policy does not exist; the user is
# there, enabled, and holds a policy that is not its own, whose name is the planted text of an answer.
DOCKER = """import json, sys
words = sys.argv[sys.argv.index("mc") + 1 :]
if words[:3] == ["admin", "policy", "info"]:
    sys.stdout.write(json.dumps({"status": "error", "error": {"cause": {"error": {"Code": "XMinioAdminNoSuchPolicy"}}}}))
    sys.exit(1)
if words[:3] == ["admin", "user", "info"]:
    answer = {"status": "success", "accessKey": words[4], "userStatus": "enabled", "policyName": "PLANTED", "updatedAt": "2026-11-25T00:00:00Z"}
    sys.stdout.write(json.dumps(answer))
    sys.exit(0)
sys.stdout.write("PLANTED")
sys.exit(1)
"""


class OpenBao:
    """A made-up OpenBao on a loopback port for the module's client: the login of the bootstrap role and the read of the audit identity's sign-in, each
    in OpenBao's whole form; any other path holds nothing."""

    def __enter__(self) -> int:
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_: object) -> None:
                return

            def reply(self, status: int, document: dict[str, Any]) -> None:
                body = json.dumps(document).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self) -> None:
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                self.reply(200, login_reply())

            def do_GET(self) -> None:
                if self.path == f"/v1/{AUDIT_PATH}":
                    self.reply(200, secret_reply({"user": workload.AUDIT_USER, "password": PLANTED_AUDIT}))
                else:
                    self.reply(404, {"errors": []})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()
        return int(self.server.server_address[1])

    def __exit__(self, *_: object) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class StoppedStepTest(unittest.TestCase):
    """The step of the workload users, run by the real ``ansible-playbook`` from the staged snapshot with the real module, when the module fails: the
    owner sees the module's fixed notice, or the step's one fixed line, and nothing else of the hidden task.

    Failure modes: a hidden task that stops shows no reason and no advice; the rescue shows the module's own message, which can hold a part of an answer;
    a value of a password file or of an answer reaches the output."""

    def run_step(self, port: int) -> str:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="workload_step_"))).resolve()
        secrets = folder / "secrets"
        for name in ("aistor", "openbao"):
            (secrets / name).mkdir(parents=True)
        (folder / "workload_grants.json").write_text(workload.GRANTS.read_text())
        (folder / "docker.py").write_text(DOCKER.replace("PLANTED", PLANTED_ANSWER))
        for path in (secrets / "openbao" / "bootstrap.secret_id", *(secrets / "aistor" / f"workload_{name}_password" for name in workload.NAMES)):
            path.write_text(PLANTED_FILE_VALUE + "\n")
            path.chmod(0o400)
        variables: dict[str, object] = {
            "workload_access_workloads": [{"name": name} for name in workload.NAMES],
            "compose_stack_docker": [sys.executable, "-I", str(folder / "docker.py")],
            "compose_stack_aistor_service": "aistor",
            "compose_stack_compose_directory": str(folder),
            "compose_stack_secrets_directory": str(secrets),
            "openbao_port": port,
            "aistor_bucket": workload.BUCKET,
            "compose_stack_aistor_audit_user": workload.AUDIT_USER,
            "compose_stack_aistor_audit_openbao_path": AUDIT_PATH,
            "compose_stack_aistor_workload_openbao_path": "secret/data/services/workload_access",
            "compose_stack_aistor_workloads_marker": str(folder / "aistor.workloads"),
            "compose_stack_aistor_workloads_first_bootstrap_record": str(folder / "aistor.workloads.first_bootstrap"),
            "compose_stack_aistor_workloads_legacy_pending_marker": str(folder / "aistor.workloads.pending"),
            "secret_files_root_owner": f"{os.getuid()}:{os.getgid()}",
            "aistor_workload_repair_once": True,
        }
        result = ansible_support.run_role_tasks("compose_stack", ["aistor_workload_users.yml"], variables, verbose=True)
        self.assertEqual(2, result.returncode, "the play stops at the step")
        shown = result.stdout + result.stderr
        for value in (PLANTED_FILE_VALUE, PLANTED_ANSWER, PLANTED_AUDIT):
            self.assertNotIn(value, shown, "a value of a password file or of an answer is in the output")
        hidden, failed = (json.loads(found) for found in ansible_support.FAILED_TASK.findall(shown))
        self.assertEqual({"censored", "changed"}, set(hidden), "the module's task shows nothing of its result")
        self.assertEqual({"changed", "msg"}, set(failed), "one task of the rescue stops the play with its message alone")
        message: str = failed["msg"]
        return message

    def test_a_module_that_stops_with_a_notice_shows_it_and_no_value_of_a_password_file_or_an_answer(self) -> None:
        with OpenBao() as port:
            message = self.run_step(port)
        self.assertEqual(workload.users.FOREIGN.format(name=workload.NAMES[0]), message)

    def test_a_module_that_fails_in_any_other_way_shows_the_one_fixed_line(self) -> None:
        with OpenBao() as port:
            pass
        (block,) = [task for task in tasks(STACK / "aistor_workload_users.yml") if "block" in task]
        self.assertEqual(block["rescue"][1]["ansible.builtin.fail"]["msg"], self.run_step(port), "OpenBao does not answer, so the module has no notice")


READY = "(compose_stack_aistor_bucket_check | default({})).bucket_ready | default(false) is sameas true"


class ReadinessGateTest(unittest.TestCase):
    """Nothing that uses the lake starts before the project's bucket is verified: the AIStor step checks it and keeps a marker of the last check, and the
    connection playbook checks it again and starts only on that answer."""

    def storage(self) -> list[dict[str, Any]]:
        return flat(tasks(STACK / "storage.yml"))

    def connection(self) -> list[dict[str, Any]]:
        document: Any = load_yaml((ROOT / "ansible" / "connection.yml").read_text())
        found: list[dict[str, Any]] = flat(document[0]["tasks"])
        return found

    def test_the_aistor_step_verifies_the_bucket_after_the_workload_sessions_and_only_with_a_licence(self) -> None:
        text = (STACK / "storage.yml").read_text()
        self.assertLess(text.index("tasks_from: renew.yml"), text.index("aistor_bucket_ready.yml"))
        entry = next(task for task in self.storage() if "aistor_bucket_ready.yml" in str(task))
        self.assertEqual("compose_stack_aistor_licence_present", entry["when"])

    def test_the_bucket_check_names_the_project_user_the_bucket_and_a_marker_of_its_own(self) -> None:
        call = next(task for task in tasks(STACK / "aistor_bucket_ready.yml") if "aistor_bucket_ready" in task)
        arguments = call["aistor_bucket_ready"]
        self.assertTrue(call["no_log"])
        self.assertEqual("{{ compose_stack_aistor_project_user }}", arguments["user"])
        self.assertEqual("{{ aistor_bucket }}", arguments["bucket"])
        self.assertEqual("{{ compose_stack_aistor_bucket_marker }}", arguments["marker_file"])
        self.assertEqual("{{ compose_stack_aistor_openbao_path }}", arguments["openbao_path"])
        variables: Any = load_yaml((ROOT / "ansible" / "group_vars" / "all.yml").read_text())
        self.assertEqual("{{ compose_stack_compose_directory }}/aistor.bucket", variables["compose_stack_aistor_bucket_marker"])

    def test_a_deploy_without_the_licence_removes_the_marker_so_an_earlier_bucket_cannot_start_anything(self) -> None:
        removal = next(task for task in self.storage() if "ansible.builtin.file" in task and "aistor_bucket_marker" in str(task))
        self.assertEqual("absent", removal["ansible.builtin.file"]["state"])
        self.assertEqual("not compose_stack_aistor_licence_present", removal["when"])

    def test_the_connection_playbook_checks_the_bucket_again_before_it_starts_the_orchestration_and_the_stream(self) -> None:
        steps = self.connection()
        names = [step["name"] for step in steps]
        check = next(step for step in steps if "aistor_bucket_ready.yml" in str(step))
        start = next(step for step in steps if "start_orchestration.yml" in str(step))
        self.assertLess(names.index(check["name"]), names.index(start["name"]))
        self.assertEqual([], [step["name"] for step in steps if "ansible.builtin.stat" in step], "no start reads the marker file")
        self.assertEqual(READY, str(start["when"]))

    def test_without_a_ready_bucket_the_deploy_says_what_was_not_started_and_what_to_run(self) -> None:
        notice = next(step for step in self.connection() if "ansible.builtin.debug" in step)
        message = " ".join(str(notice["ansible.builtin.debug"]["msg"]).split())
        for words in ("not started", "orchestration", "streaming job", "make storage-up", "make host-up"):
            self.assertIn(words, message)
        self.assertEqual(f"not ({READY})", str(notice["when"]))


class CutoverCheckTest(unittest.TestCase):
    """The readers of the lake use the project's bucket on AIStor, so a deploy whose Airbyte lands anywhere else (AWS S3, another port of AIStor, another
    bucket or another prefix) is a half cutover, and it fails before any service starts. The check reads the values that decide where Airbyte writes, never a
    label alone."""

    # The joined slices' values (4b's destination http://<bridge>:9000, the shared bucket and the prefix landing), with a synthetic bucket name.
    JOINED: dict[str, Any] = {
        "workload_access_store": "aistor",
        "airbyte_landing_store": "aistor",
        "airbyte_aistor_port": 9000,
        "airbyte_landing_bucket": "example-project-bucket",
        "aistor_bucket": "example-project-bucket",
        "compose_stack_warehouse_location": "s3://example-project-bucket/warehouse",
        "compose_stack_aistor_airbyte_prefix": "landing",
    }

    def host_play(self) -> list[dict[str, Any]]:
        document: Any = load_yaml((ROOT / "ansible" / "host.yml").read_text())
        pre: list[dict[str, Any]] = document[0]["pre_tasks"]
        return pre

    def check(self) -> dict[str, Any]:
        return next(task for task in self.host_play() if "ansible.builtin.assert" in task and "workload_access_store" in str(task))

    def holds(self, **facts: Any) -> bool:
        """Whether every condition of the check holds for the joined values with ``facts`` replacing them; a fact given as None is not defined. The conditions
        are read in order up to the first that fails, as the assert module reads them, and a variable that is not defined raises, as in Ansible, so a check
        that would stop with a template error instead of its message fails the case."""
        values = {name: value for name, value in (self.JOINED | facts).items() if value is not None}
        environment = jinja2.Environment(autoescape=True, undefined=jinja2.StrictUndefined)
        conditions = self.check()["ansible.builtin.assert"]["that"]
        return all(bool(environment.compile_expression(str(condition), undefined_to_none=False)(**values)) for condition in conditions)

    def test_the_check_is_the_first_task_of_the_host_playbook_after_the_platform_check_so_nothing_starts_before_it(self) -> None:
        names = [task["name"] for task in self.host_play()]
        # The two marker tasks of an existing machine come first; they only read and refuse.
        first = ["Read the ownership marker of an existing machine", "Refuse an existing machine that this deploy does not own"]
        self.assertEqual([*first, "Refuse a host that is not x86-64 Ubuntu 24.04", self.check()["name"]], names[:4])
        document: Any = load_yaml((ROOT / "ansible" / "host.yml").read_text())
        self.assertIn("roles", document[0])

    def test_the_joined_destination_holds_with_the_port_as_a_number_or_as_text(self) -> None:
        self.assertTrue(self.holds())
        self.assertTrue(self.holds(airbyte_aistor_port="9000"))

    def test_every_other_destination_or_warehouse_is_refused(self) -> None:
        refused: dict[str, dict[str, Any]] = {
            "standalone 4a with the label overridden": {"airbyte_aistor_port": None, "compose_stack_aistor_airbyte_prefix": None},
            "standalone 4a with the label and the prefix overridden": {"airbyte_aistor_port": None},
            "AIStor's console port": {"airbyte_aistor_port": 9001},
            "another port": {"airbyte_aistor_port": "19000"},
            "Airbyte on AWS S3": {"airbyte_landing_store": "aws_s3"},
            "the readers on AWS S3": {"workload_access_store": "aws_s3", "airbyte_landing_store": "aws_s3"},
            "another landing bucket": {"airbyte_landing_bucket": "example-other-bucket"},
            "no landing bucket": {"airbyte_landing_bucket": ""},
            "no bucket anywhere": {"airbyte_landing_bucket": "", "aistor_bucket": "", "compose_stack_warehouse_location": "s3:///warehouse"},
            "another bucket of the project user": {"aistor_bucket": "example-other-bucket"},
            "no bucket of the project user": {"aistor_bucket": None},
            "a warehouse in another bucket": {"compose_stack_warehouse_location": "s3://example-other-bucket/warehouse"},
            "a warehouse in a bucket that only starts with the name": {"compose_stack_warehouse_location": "s3://example-project-bucket-2/warehouse"},
            "no warehouse": {"compose_stack_warehouse_location": None},
            "another prefix": {"compose_stack_aistor_airbyte_prefix": "landing/other"},
            "a prefix with its slash": {"compose_stack_aistor_airbyte_prefix": "landing/"},
            "the bucket's root": {"compose_stack_aistor_airbyte_prefix": ""},
        }
        for case, facts in refused.items():
            with self.subTest(case=case):
                self.assertFalse(self.holds(**facts))

    def test_the_prefix_of_the_check_is_the_one_that_the_landed_files_are_read_under(self) -> None:
        from scripts.ingestion.landing import LANDING_PREFIX

        self.assertEqual("landing/", LANDING_PREFIX)
        self.assertIn(f"compose_stack_aistor_airbyte_prefix | default('') == '{LANDING_PREFIX.rstrip('/')}'", self.check()["ansible.builtin.assert"]["that"])

    def test_the_port_of_the_check_is_the_one_where_aistor_publishes_its_s3_service_on_the_host(self) -> None:
        service: Any = load_yaml((ROOT / "compose" / "services" / "aistor.yml").read_text())
        self.assertEqual(["127.0.0.1:${AISTOR_HOST_PORT:-9000}:9000"], service["services"]["aistor"]["ports"])
        self.assertIn("airbyte_aistor_port | string == '9000'", self.check()["ansible.builtin.assert"]["that"])

    def test_the_message_names_the_variables_that_decide_where_airbyte_writes(self) -> None:
        message = str(self.check()["ansible.builtin.assert"]["fail_msg"])
        for name in (
            "airbyte_aistor_port",
            "airbyte_landing_bucket",
            "aistor_bucket",
            "compose_stack_warehouse_location",
            "compose_stack_aistor_airbyte_prefix",
        ):
            with self.subTest(name=name):
                self.assertIn(name, message)

    STORES = ("workload_access_store", "airbyte_landing_store", "airbyte_landing_region")

    @staticmethod
    def resolved(**extra: Any) -> dict[str, Any]:
        """The two store variables of ``all.yml`` with the extra variables given (None takes a variable away), each rendered until it no longer changes."""
        raw: Any = load_yaml((ROOT / "ansible" / "group_vars" / "all.yml").read_text())
        values: dict[str, Any] = {name: value for name, value in {**raw, **extra}.items() if value is not None}
        environment = jinja2.Environment(autoescape=True)
        for _ in range(4):
            for name in ("airbyte_landing_store", "airbyte_landing_region"):
                values[name] = environment.from_string(str(values[name])).render(**values)
        return values

    def test_the_readers_store_is_aistor_and_airbyte_lands_in_aws_s3_until_its_destination_is_in_aistor(self) -> None:
        """The group variables define the port of AIStor for Airbyte, so its destination is in AIStor now; without the port it would be AWS S3."""
        found = self.resolved(workload_access_region="us-east-1", airbyte_aws_region="us-west-2")
        self.assertEqual(("aistor", "aistor", "us-east-1"), tuple(found[name] for name in self.STORES))
        found = self.resolved(workload_access_region="us-east-1", airbyte_aws_region="us-west-2", airbyte_aistor_port=None)
        self.assertEqual(("aistor", "aws_s3", "us-west-2"), tuple(found[name] for name in self.STORES))

    def test_the_slice_that_moves_airbyte_to_aistor_needs_to_set_only_the_port_it_already_defines(self) -> None:
        """Its destination is AIStor when ``airbyte_aistor_port`` (the port of AIStor that Airbyte's connectors reach) is defined, with no switch to set."""
        found = self.resolved(workload_access_region="us-east-1", airbyte_aws_region="us-west-2", airbyte_aistor_port=9000)
        self.assertEqual("aistor", found["airbyte_landing_store"])
        self.assertEqual("us-east-1", found["airbyte_landing_region"])
        self.assertEqual(found["airbyte_landing_store"], found["workload_access_store"])

    def test_airbyte_keeps_its_own_region_and_never_the_storage_service_s(self) -> None:
        text = (ROLES / "airbyte" / "tasks" / "connection_document.yml").read_text()
        self.assertIn("airbyte_landing_region", text)
        self.assertNotIn("workload_access_region", text)


class RenderedDestinationCheckTest(unittest.TestCase):
    """The host playbook's check reads the variables; this check reads what the renderer made of them, the destination document that Airbyte is given, so a
    renderer that still writes to AWS S3's default address is refused before Airbyte is called, whatever the variables say."""

    BRIDGE = "192.0.2.10"
    FACTS: dict[str, Any] = {"airbyte_bridge_address": BRIDGE, "aistor_bucket": "example-project-bucket", "compose_stack_aistor_airbyte_prefix": "landing"}
    # The destination of the joined slices, as 4b's renderer writes it, with a synthetic bucket name.
    JOINED: dict[str, Any] = {
        "s3_endpoint": f"http://{BRIDGE}:9000",
        "s3_bucket_name": "example-project-bucket",
        "s3_bucket_path": "landing",
        "s3_bucket_region": "us-east-1",
    }

    def steps(self) -> list[dict[str, Any]]:
        return flat(tasks(ACCESS.parent / "airbyte" / "tasks" / "connection.yml"))

    def check(self) -> dict[str, Any]:
        return next(task for task in self.steps() if "ansible.builtin.assert" in task and "airbyte_connection_document" in str(task))

    def holds(self, configuration: Any, **facts: Any) -> bool:
        """Whether every condition holds, read in order as the assert module reads them, with the task's own variables rendered first. A fact given as None is
        not defined."""
        environment = jinja2.Environment(autoescape=True, undefined=jinja2.StrictUndefined)
        document = {"destination": {"configuration": configuration}} if configuration is not None else {"destination": {}}
        values = {name: value for name, value in (self.FACTS | facts | {"airbyte_connection_document": document}).items() if value is not None}
        task = self.check()
        for name, expression in task.get("vars", {}).items():
            values[name] = environment.compile_expression(str(expression).removeprefix("{{").removesuffix("}}").strip(), undefined_to_none=False)(**values)
        conditions = task["ansible.builtin.assert"]["that"]
        return all(bool(environment.compile_expression(str(condition), undefined_to_none=False)(**values)) for condition in conditions)

    def test_the_check_runs_after_the_render_and_before_the_module_that_gives_airbyte_the_document(self) -> None:
        names = [task.get("name") for task in self.steps()]
        render = next(task for task in self.steps() if task.get("ansible.builtin.include_tasks") == "connection_document.yml")
        module = next(task for task in self.steps() if "airbyte_connection" in task and "document" in task["airbyte_connection"])
        self.assertLess(names.index(render["name"]), names.index(self.check()["name"]))
        self.assertLess(names.index(self.check()["name"]), names.index(module["name"]))

    def test_the_joined_destination_holds(self) -> None:
        self.assertTrue(self.holds(self.JOINED))

    def test_every_other_rendered_destination_is_refused(self) -> None:
        refused: dict[str, tuple[Any, dict[str, Any]]] = {
            "the renderer of 4a alone, with AWS S3's default address": ({key: value for key, value in self.JOINED.items() if key != "s3_endpoint"}, {}),
            "an empty address": (self.JOINED | {"s3_endpoint": ""}, {}),
            "AWS S3's address": (self.JOINED | {"s3_endpoint": "https://s3.us-east-1.amazonaws.com"}, {}),
            "AIStor's console port": (self.JOINED | {"s3_endpoint": f"http://{self.BRIDGE}:9001"}, {}),
            "another host": (self.JOINED | {"s3_endpoint": "http://192.0.2.99:9000"}, {}),
            "https": (self.JOINED | {"s3_endpoint": f"https://{self.BRIDGE}:9000"}, {}),
            "a path after the port": (self.JOINED | {"s3_endpoint": f"http://{self.BRIDGE}:9000/x"}, {}),
            "no bridge address": (self.JOINED, {"airbyte_bridge_address": None}),
            "an empty bridge address": (self.JOINED | {"s3_endpoint": "http://:9000"}, {"airbyte_bridge_address": ""}),
            "another bucket": (self.JOINED | {"s3_bucket_name": "example-other-bucket"}, {}),
            "no bucket of the project user": (self.JOINED | {"s3_bucket_name": ""}, {"aistor_bucket": ""}),
            "another prefix": (self.JOINED | {"s3_bucket_path": "landing/other"}, {}),
            "the bucket's root": (self.JOINED | {"s3_bucket_path": ""}, {"compose_stack_aistor_airbyte_prefix": ""}),
            "a prefix variable that is not landing": (self.JOINED | {"s3_bucket_path": "raw"}, {"compose_stack_aistor_airbyte_prefix": "raw"}),
            "no destination configuration": (None, {}),
            "a configuration that is not a mapping": ("s3", {}),
        }
        for case, (configuration, facts) in refused.items():
            with self.subTest(case=case):
                self.assertFalse(self.holds(configuration, **facts))


class OpenBaoTest(unittest.TestCase):
    def test_the_helper_has_an_approle_of_its_own_with_a_root_owned_secret_id_file(self) -> None:
        lines = [line.split() for line in (ROOT / "compose" / "openbao_services.txt").read_text().splitlines() if line.strip() and not line.startswith("#")]
        self.assertIn(["workload_access"], lines)

    def test_the_policy_of_that_role_reads_only_its_own_path(self) -> None:
        text = (ROLES / "openbao" / "library" / "openbao_bootstrap.py").read_text()
        self.assertIn("secret/data/services/{service}/*", text)


if __name__ == "__main__":
    unittest.main()
