"""The deploy stops Airbyte's ingestion group once the connection step and its job pod deletion are done, and starts it again before its readiness check when a
deployment before left it stopped (owner, Nov 27 2026: "A"; the lead chose the group command's start).

Both are the group command that Dagster's group operations call (``scripts.stack.groups``): the stop with its job pod deletion, the start behind the admission
check. Each runs in a temporary container of the code location service. Jobs that need Airbyte start the group through Dagster's group operations. These tests
read the role's tasks and the Compose service that runs the command. ``tests/slow/test_airbyte_group_command.py`` and
``tests/slow/test_airbyte_job_pods_stand_in.py`` run the tasks through the real ``ansible-playbook`` with a stand-in ``docker``. A run on a cluster is for the
host.

The failure modes listed before the code was written, for the stop: it runs before the connection work or before the job pod deletion, so the work meets a
stopped Airbyte or the deletion misses a pod; a failed connection step or a failed deletion skips it and leaves Airbyte up; a failed stop passes the
deployment; a successful stop hides the failure before it; the command names another group or another action.

For the start: a second deployment whose release did not change finds every workload at zero and fails at its readiness check; the start comes after that check
or before the release; it runs while every workload wants a replica, or does not run while one wants none; it skips the admission check; an admission refusal
is reported as any other failure.

For both temporary containers: the command has no deadline of its own inside the container, so a container whose client is gone runs on; the client's deadline
is shorter than the container's; a container that a killed deployment left blocks the next run; a container stays after a success, a failure or a deadline, and
nothing says so; the failure shows a stream of the command; the container needs a running code location, starts its dependencies or pulls an image; or it lacks
the Docker socket, the cluster's address or the group account's token.
"""

from __future__ import annotations

import unittest
from typing import Any

import jinja2

from scripts.project_config import ROOT
from scripts.stack.groups_k3s import LAUNCHER
from scripts.stack.limits import load_limits
from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import group_variables
from tests.fast.test_host_budget import playbook_occurrences

TASKS = ROOT / "ansible" / "roles" / "airbyte" / "tasks"
GROUP = "ingestion"
KILL_AFTER_SECONDS = 30


def tasks(name: str) -> list[dict[str, Any]]:
    path = TASKS / name
    document: Any = load_yaml(path.read_text()) if path.is_file() else []
    return [task for task in document if isinstance(task, dict)]


def flat(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for task in items:
        found.append(task)
        for section in ("block", "rescue", "always"):
            found.extend(flat(task.get(section, [])))
    return found


def one(items: list[dict[str, Any]], what: str) -> dict[str, Any]:
    if len(items) != 1:
        raise AssertionError(f"one {what} was expected, found {len(items)}")
    return items[0]


def evaluate(expression: str, variables: dict[str, Any]) -> Any:
    """A whole Jinja expression of a task or a group variable, as Ansible would read it."""
    environment = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False)  # noqa: S701 - a command line, not markup
    return environment.compile_expression(" ".join(expression.split()).removeprefix("{{").removesuffix("}}"), undefined_to_none=False)(**variables)


def compose_command() -> list[str]:
    variables = group_variables()
    folder = {"compose_stack_compose_directory": "/opt/platform/compose"}
    folder["compose_stack_profiles_file"] = jinja2.Environment(autoescape=True).from_string(str(variables["compose_stack_profiles_file"])).render(folder)
    command = [jinja2.Environment(autoescape=True).from_string(str(word)).render(folder) for word in variables["compose_stack_command"]]
    values = {"compose_stack_clean_environment": variables["compose_stack_clean_environment"], "compose_stack_command": command, "compose_stack_project": ""}
    return list(evaluate(str(variables["compose_stack_docker"]), values))


def caller_variables(name: str) -> dict[str, Any]:
    """The variables with which ``group_start.yml`` or ``group_stop.yml`` runs the group command."""
    includes = [task for task in flat(tasks(name)) if task.get("ansible.builtin.include_tasks") == "group_command.yml"]
    return dict(one(includes, f"include of group_command.yml in {name}")["vars"])


def run_task() -> dict[str, Any]:
    return one([task for task in flat(tasks("group_command.yml")) if task.get("register") == "airbyte_group_command"], "run of the group command")


class GroupCommandTest(unittest.TestCase):
    def argv(self, caller: str) -> list[str]:
        values = caller_variables(caller) | {"compose_stack_docker": ["docker", "compose"]}
        return list(evaluate(run_task()["ansible.builtin.command"]["argv"], values))

    def expected(self, caller: str, action: str, *arguments: str) -> list[str]:
        variables = caller_variables(caller)
        one_off = ["docker", "compose", "run", "--rm", "--no-deps", "--pull", "never", "-T", "--name", variables["airbyte_group_container"]]
        bound = ["dagster_code_location", "timeout", f"--kill-after={KILL_AFTER_SECONDS}", str(variables["airbyte_group_command_seconds"])]
        return [*one_off, *bound, "python", "-m", "scripts.stack.groups", action, GROUP, *arguments]

    def test_the_stop_is_the_group_command_down_in_a_named_removed_one_off_with_a_deadline_inside_it_and_no_dependency_or_pull(self) -> None:
        self.assertEqual(self.expected("group_stop.yml", "down"), self.argv("group_stop.yml"))
        clean = [str(word) for word in group_variables()["compose_stack_clean_environment"]]
        self.assertLessEqual({"env", "-i"}, set(" ".join(clean).split()))
        self.assertEqual(clean, compose_command()[: len(clean)])
        self.assertIn("/opt/platform/compose/host.env", compose_command())

    def test_the_start_is_the_group_command_up_which_asks_the_admission_check_with_a_wait_for_readiness_that_ends_inside_the_containers_deadline(self) -> None:
        words = self.argv("group_start.yml")
        self.assertEqual(self.expected("group_start.yml", "up", "--deadline-seconds", words[-1]), words)
        self.assertLess(int(words[-1]), int(caller_variables("group_start.yml")["airbyte_group_command_seconds"]))

    def test_the_two_containers_have_names_of_their_own(self) -> None:
        names = [caller_variables(caller)["airbyte_group_container"] for caller in ("group_start.yml", "group_stop.yml")]
        self.assertEqual(2, len(set(names)), names)

    def test_the_group_that_the_commands_name_is_the_limits_files_group_of_airbytes_workload_launcher(self) -> None:
        self.assertEqual(GROUP, load_limits().services[LAUNCHER].group)

    def test_the_service_that_runs_them_has_the_docker_socket_the_cluster_address_the_group_accounts_files_and_the_host_settings(self) -> None:
        document: Any = load_yaml((ROOT / "compose" / "services" / "dagster_code_location.yml").read_text())
        service = document["services"]["dagster_code_location"]
        self.assertIn("/var/run/docker.sock:/var/run/docker.sock", service["volumes"])
        self.assertIn("k3s_api:host-gateway", service["extra_hosts"])
        self.assertLessEqual({"k3s_token", "k3s_ca"}, set(service["secrets"]))
        self.assertIn("../host.env", [item["path"] for item in service["env_file"]])

    def test_the_result_is_never_shown_and_the_clients_deadline_ends_after_the_containers(self) -> None:
        command = run_task()
        self.assertEqual((True, False), (command.get("no_log"), command.get("failed_when")))
        self.assertGreater(int(evaluate(str(command["timeout"]), {"airbyte_group_command_seconds": 100})), 100 + KILL_AFTER_SECONDS)

    def test_the_container_is_removed_before_the_run_and_after_it_on_every_path_and_then_a_listing_must_show_that_it_is_gone(self) -> None:
        document = tasks("group_command.yml")
        self.assertTrue(document, "group_command.yml has no task")
        removal = ["{{ compose_stack_docker_command }}", "rm", "--force", "{{ airbyte_group_container }}"]
        self.assertEqual(removal, document[0]["ansible.builtin.command"]["argv"], "a leftover of a killed deployment goes first")
        work = one([task for task in document if "block" in task], "block")
        self.assertEqual({"name", "block", "rescue", "always"}, set(work))
        self.assertEqual([run_task()], work["block"])
        removed, listed, stop = work["always"]
        self.assertEqual(removal, removed["ansible.builtin.command"]["argv"])
        self.assertEqual(
            ["{{ compose_stack_docker_command }}", "container", "ls", "--all", "--quiet", "--filter", "name=^/{{ airbyte_group_container }}$"],
            listed["ansible.builtin.command"]["argv"],
        )
        for task in (document[0], removed, listed):
            with self.subTest(task=task["name"]):
                self.assertEqual((False, True), (task.get("failed_when"), "timeout" in task))
        self.assertIn(f"{listed['register']}.rc", stop["when"])
        self.assertIn("confirmed gone", stop["ansible.builtin.fail"]["msg"])

    def fixed_failure(self, tasks_of_a_section: list[dict[str, Any]], *words: str) -> None:
        report = one([task for task in tasks_of_a_section if "ansible.builtin.fail" in task], "fixed failure")
        text = report["ansible.builtin.fail"]["msg"]
        self.assertNotRegex(text, r"stdout|stderr|\.msg\b|\.cmd\b|ansible_failed_result")
        for word in words:
            self.assertIn(word, text)

    def test_a_task_that_ends_at_its_own_deadline_is_reported_in_fixed_words(self) -> None:
        work = one([task for task in tasks("group_command.yml") if "block" in task], "block")
        self.fixed_failure(work.get("rescue", []), "did not return within the deadline of its task", "ingestion group")

    def test_the_replica_read_shows_no_stream_and_each_of_its_failures_is_reported_in_fixed_words(self) -> None:
        document = tasks("group_start.yml")
        read = one([task for task in flat(document) if task.get("register") == "airbyte_group_replicas"], "replica read")
        self.assertEqual((True, False), (read.get("no_log"), read.get("failed_when")))
        guard = one([task for task in document if "rescue" in task], "read with a rescue")
        self.assertEqual([read], guard["block"])
        self.fixed_failure(guard["rescue"], "did not answer", "ingestion group")
        report = document[document.index(guard) + 1]
        self.assertEqual("airbyte_group_replicas.rc | default(1) != 0", report["when"])
        self.fixed_failure([report], "could not be read", "exit status")

    def message(self, caller: str, status: int) -> str:
        reports = [task for task in flat(tasks(caller)) if "ansible.builtin.fail" in task and task.get("when") == "airbyte_group_command.rc | default(1) != 0"]
        report = one(reports, f"report of the group command's failure in {caller}")
        text = report["ansible.builtin.fail"]["msg"]
        self.assertNotRegex(text, r"stdout|stderr|\.msg\b|\.cmd\b")
        template = jinja2.Environment(autoescape=False).from_string(text)  # noqa: S701 - a failure message, not markup
        return template.render(airbyte_group_command={"rc": status}, airbyte_namespace="airbyte")

    def test_a_failed_stop_is_reported_in_fixed_words_with_the_exit_status(self) -> None:
        for status in (1, 124):
            with self.subTest(status=status):
                message = self.message("group_stop.yml", status)
                self.assertIn("ingestion group could not be stopped", message)
                self.assertIn(f"exit status {status}", message)

    def test_an_admission_refusal_of_the_start_is_named_as_such_and_every_other_failure_is_not(self) -> None:
        refused = self.message("group_start.yml", 75)
        self.assertIn("the admission check refused it", refused)
        self.assertIn("does not fit the host's available memory", refused)
        for status in (1, 124):
            with self.subTest(status=status):
                other = self.message("group_start.yml", status)
                self.assertIn("ingestion group could not be started", other)
                self.assertIn(f"exit status {status}", other)
                self.assertNotIn("admission check refused", other)

    def test_a_start_that_the_scaler_refused_before_any_scale_says_that_nothing_was_scaled_and_every_other_failure_does_not(self) -> None:
        """Round 3: exit status 3 is the command's own word that no workload was scaled (a workload of the group was not read whole and the same twice, or
        one wants more than a replica, which a start would scale down)."""
        refused = self.message("group_start.yml", 3)
        self.assertIn("exit status 3", refused)
        self.assertIn("nothing was scaled", refused)
        for status in (1, 2, 75, 124):
            with self.subTest(status=status):
                self.assertNotIn("nothing was scaled", self.message("group_start.yml", status))

    def test_the_start_runs_only_when_a_deployment_or_stateful_set_of_airbytes_namespace_wants_no_replica(self) -> None:
        document = tasks("group_start.yml")
        self.assertTrue(document, "group_start.yml has no task")
        read = one([task for task in flat(document) if task.get("register") == "airbyte_group_replicas"], "replica read")
        argv = read["ansible.builtin.command"]["argv"]
        self.assertEqual(["k3s", "kubectl", "get", "deployments,statefulsets", "--namespace", "{{ airbyte_namespace }}"], argv[:6])
        self.assertEqual((False, False, True), (read["changed_when"], read["check_mode"], "timeout" in read))
        start = one([task for task in document if "block" in task and "rescue" not in task], "block of the start")
        self.assertEqual(f"{read['register']}.stdout_lines | select('search', '=0$') | list | length > 0", start["when"])


class DeployOrderTest(unittest.TestCase):
    def steps(self, playbook: str) -> list[tuple[str, dict[str, Any]]]:
        return [(occurrence.file, occurrence.task) for occurrence in playbook_occurrences(playbook)]

    def first(self, steps: list[tuple[str, dict[str, Any]]], file: str, key: str = "") -> int:
        return next((index for index, (name, task) in enumerate(steps) if name == file and (not key or key in task)), -1)

    def test_the_stack_playbook_starts_the_group_after_the_release_and_right_before_the_readiness_check(self) -> None:
        names = [task.get("ansible.builtin.include_tasks") for task in tasks("main.yml")]
        self.assertEqual("group_start.yml", names[names.index("verify.yml") - 1])
        steps = self.steps("stack.yml")
        release = self.first(steps, "release.yml")
        start = self.first(steps, "group_command.yml", "ansible.builtin.command")
        verify = self.first(steps, "verify.yml")
        self.assertTrue(0 <= release < start < verify, (release, start, verify))

    def test_the_stop_comes_after_the_job_pod_deletion_which_comes_after_the_connection_work_also_when_either_of_them_fails(self) -> None:
        work = one(tasks("connection.yml"), "task of connection.yml")
        after = one(work["always"], "task of its always")
        self.assertEqual({"name", "block", "always"}, set(after), "the stop is the always of the deletion, so a failed deletion does not skip it")
        self.assertEqual(["job_pods.yml"], [task.get("ansible.builtin.include_tasks") for task in after["block"]])
        self.assertEqual(["group_stop.yml"], [task.get("ansible.builtin.include_tasks") for task in after["always"]])

    def test_the_connection_playbook_runs_the_work_the_deletion_and_the_stop_before_it_starts_the_orchestration_services(self) -> None:
        steps = self.steps("connection.yml")
        work = self.first(steps, "connection.yml", "airbyte_connection")
        deletion = self.first(steps, "job_pods.yml", "ansible.builtin.command")
        stop = self.first(steps, "group_command.yml", "ansible.builtin.command")
        orchestration = self.first(steps, "start_orchestration.yml")
        self.assertTrue(0 <= work < deletion < stop < orchestration, (work, deletion, stop, orchestration))


if __name__ == "__main__":
    unittest.main()
