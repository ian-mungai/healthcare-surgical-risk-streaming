"""The role's start and stop of Airbyte's ingestion group through the real ``ansible-playbook``, with a stand-in ``docker`` that keeps its containers.

No Docker, k3s or host runs here. The group command itself runs against a stand-in API in ``tests/slow/test_groups_api_stand_in.py``. The stand-in ``docker``
answers the three calls of the role: the Compose run, whose container it keeps while the run lasts (or after it, when the test says so), the forced removal and
the listing by name. The failure modes are listed in ``tests/fast/test_airbyte_ingestion_group.py``. A real container's deadline, its removal by a real Docker
and the admission check's refusal on a real host are for the host.
"""

from __future__ import annotations

import contextlib
import getpass
import grp
import json
import os
import re
import signal
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any

import yaml

from scripts.project_config import ROOT
from tests.fast.ansible_paths import group_variables
from tests.slow.ansible_support import PLAYBOOK_SECONDS, ansible_command, environment, staged_ansible

MARKER = "synthetic-marker-in-a-stream-of-the-group-command-0123456789"
STARTED_LINE = "groups: group ingestion is up: started airbyte_server, airbyte_workload_launcher"
STOPPED_LINE = "groups: group ingestion is down: stopped airbyte_server, airbyte_workload_launcher"
IDLE_LINE = "groups: group ingestion is down: nothing was running"
UP_NAME = "airbyte_ingestion_group_up"
DOWN_NAME = "airbyte_ingestion_group_down"
ALL_UP = "airbyte-server=1\nairbyte-workload-launcher=1\nairbyte-minio=1\n"
ONE_DOWN = "airbyte-server=1\nairbyte-workload-launcher=0\nairbyte-minio=1\n"
DOCKER = """#!{python}
import json, os, sys, time
from pathlib import Path

work = Path({work!r})
arguments = sys.argv[1:]
with (work / "docker_calls").open("a") as calls:
    calls.write(" ".join(arguments) + "\\n")
mode = json.loads((work / "docker_mode.json").read_text())
containers = work / "containers"
if arguments[0] == "compose" and "run" in arguments:
    container = containers / arguments[arguments.index("--name") + 1]
    if container.exists():
        sys.stderr.write("Conflict. The container name is already in use\\n")
        sys.exit(125)
    container.touch()
    if mode.get("hang"):
        (work / "hanging_part").write_text(str(os.getpid()))
        (work / "hanging_part").rename(work / "hanging_process")
        time.sleep(300)
    if not mode.get("keep"):
        container.unlink()
    status = mode.get("status", 0)
    if status:
        sys.stderr.write({marker!r} + "\\n")
    print({marker!r} if status else mode.get("line", ""))
    sys.exit(status)
if arguments[:2] == ["rm", "--force"]:
    if not mode.get("stuck"):
        (containers / arguments[2]).unlink(missing_ok=True)
    sys.exit(0)
if arguments[:2] == ["container", "ls"]:
    if mode.get("listing_fails"):
        sys.exit(1)
    if (containers / arguments[-1].removeprefix("name=^/").removesuffix("$")).exists():
        print("0123456789ab")
    sys.exit(0)
sys.exit(64)
"""


class DockerStandIn:
    """The stand-in ``docker`` in ``work/bin``, and the variables of the group variables with which the role calls it."""

    def __init__(self, work: Path) -> None:
        self.work = work
        (work / "bin").mkdir(exist_ok=True)
        (work / "containers").mkdir(exist_ok=True)
        self.behave()
        program = work / "bin" / "docker"
        program.write_text(DOCKER.format(python=ROOT / ".venv" / "bin" / "python", work=str(work), marker=MARKER))
        program.chmod(0o755)

    def behave(self, **mode: object) -> None:
        (self.work / "docker_mode.json").write_text(json.dumps(mode))

    def calls(self) -> list[str]:
        path = self.work / "docker_calls"
        return path.read_text().splitlines() if path.is_file() else []

    def runs(self) -> list[str]:
        return [call for call in self.calls() if call.startswith("compose ") and " run " in call]

    def containers(self) -> list[str]:
        return sorted(path.name for path in (self.work / "containers").iterdir())

    def variables(self) -> dict[str, object]:
        names = (
            "compose_stack_clean_environment",
            "compose_stack_command",
            "compose_stack_docker",
            "compose_stack_docker_command",
            "compose_stack_profiles_file",
        )
        return {name: group_variables()[name] for name in names} | {"compose_stack_compose_directory": str(self.work), "compose_stack_project": ""}


class Play(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="group_command_stand_in_")
        self.addCleanup(folder.cleanup)
        self.work = Path(folder.name)
        self.docker = DockerStandIn(self.work)
        self.workloads(ALL_UP)
        k3s = self.work / "bin" / "k3s"
        read = '[ "$1 $2 $3" = "kubectl get deployments,statefulsets" ] || exit 64'
        k3s.write_text(f'#!/bin/sh\n{read}\ncat "{self.work}/replicas"\nexit "$(cat "{self.work}/k3s_status")"\n')
        k3s.chmod(0o755)

    def workloads(self, replicas: str, status: int = 0) -> None:
        (self.work / "replicas").write_text(replicas)
        (self.work / "k3s_status").write_text(str(status))

    def play(self, tasks_from: str, **chosen: object) -> tuple[int, str]:
        include = {"ansible.builtin.include_role": {"name": str(staged_ansible() / "roles" / "airbyte"), "tasks_from": tasks_from}}
        playbook = self.work / "play.yml"
        playbook.write_text(yaml.safe_dump([{"hosts": "localhost", "connection": "local", "gather_facts": False, "tasks": [include]}], sort_keys=False))
        values: dict[str, Any] = {"airbyte_namespace": "airbyte", "airbyte_owner": getpass.getuser(), "airbyte_group": grp.getgrgid(os.getgid()).gr_name}
        values |= self.docker.variables() | chosen
        env = environment(self.work)
        env |= {"PATH": f"{self.work / 'bin'}:{ROOT / '.venv' / 'bin'}:/usr/bin:/bin", "HOME": str(self.work)}
        result = ansible_command(
            "ansible-playbook",
            ["-v", "-i", "localhost,", "--extra-vars", json.dumps(values), str(playbook)],
            cwd=self.work,
            env=env,
            timeout=PLAYBOOK_SECONDS,
            executes=True,
        )
        return result.returncode, result.stdout + result.stderr

    def recap(self, output: str) -> tuple[int, int]:
        found = re.search(r"changed=(\d+)\s+unreachable=\d+\s+failed=(\d+)", output)
        if found is None:
            self.fail(f"no recap in the output:\n{output[-3000:]}")
        return int(found.group(1)), int(found.group(2))

    def assert_removed_and_confirmed_gone_after_the_run(self, name: str) -> None:
        """The calls after the run's own are the forced removal of its container and then the listing that has to show it gone."""
        calls = self.docker.calls()
        self.assertTrue(self.docker.runs(), calls)
        later = calls[calls.index(self.docker.runs()[-1]) + 1 :]
        self.assertEqual([f"rm --force {name}", f"container ls --all --quiet --filter name=^/{name}$"], later, calls)


class StartTest(Play):
    def test_a_deployment_whose_workloads_all_want_a_replica_runs_no_container_and_changes_nothing(self) -> None:
        code, output = self.play("group_start.yml")
        self.assertEqual((0, (0, 0), []), (code, self.recap(output), self.docker.calls()), output)

    def test_a_workload_that_wants_no_replica_starts_the_group_in_one_bounded_container_that_is_gone_afterwards(self) -> None:
        self.workloads(ONE_DOWN)
        self.docker.behave(line=STARTED_LINE)
        code, output = self.play("group_start.yml")
        self.assertEqual((0, (1, 0)), (code, self.recap(output)), output)
        suffix = (
            f"run --rm --no-deps --pull never -T --name {UP_NAME} dagster_code_location timeout --kill-after=30 900 python -m scripts.stack.groups up "
            "ingestion --deadline-seconds 600"
        )
        self.assertEqual([True], [run.endswith(suffix) for run in self.docker.runs()], self.docker.calls())
        self.assert_removed_and_confirmed_gone_after_the_run(UP_NAME)
        self.assertEqual([], self.docker.containers())

    def test_an_admission_refusal_fails_the_deployment_with_fixed_words_that_name_it(self) -> None:
        self.workloads(ONE_DOWN)
        self.docker.behave(status=75)
        code, output = self.play("group_start.yml")
        self.assertNotEqual(0, code, output)
        self.assertIn("the admission check refused it", output)
        self.assertNotIn(MARKER, output)
        self.assert_removed_and_confirmed_gone_after_the_run(UP_NAME)

    def test_any_other_failed_start_fails_with_the_exit_status_and_no_text_of_a_stream(self) -> None:
        for status in (1, 124):
            with self.subTest(status=status):
                self.workloads(ONE_DOWN)
                self.docker.behave(status=status)
                code, output = self.play("group_start.yml")
                self.assertNotEqual(0, code, output)
                self.assertIn("ingestion group could not be started", output)
                self.assertIn(f"exit status {status}", output)
                self.assertNotIn(MARKER, output)

    def test_a_replica_read_that_fails_stops_the_deployment_without_a_start(self) -> None:
        self.workloads("", status=1)
        code, output = self.play("group_start.yml")
        self.assertNotEqual(0, code, output)
        self.assertIn("could not be read (exit status 1)", output)
        self.assertEqual([], self.docker.calls())

    def test_no_stream_of_a_failed_replica_read_reaches_the_output(self) -> None:
        k3s = self.work / "bin" / "k3s"
        k3s.write_text(f"#!/bin/sh\necho {MARKER}\necho {MARKER} >&2\nexit 1\n")
        code, output = self.play("group_start.yml")
        self.assertNotEqual(0, code, output)
        self.assertNotIn(MARKER, output)
        self.assertEqual([], self.docker.calls())


class StopTest(Play):
    def test_a_stop_that_stops_the_group_passes_as_a_change_and_one_that_finds_nothing_running_changes_nothing(self) -> None:
        for line, changed in ((STOPPED_LINE, 1), (IDLE_LINE, 0)):
            with self.subTest(line=line):
                self.docker.behave(line=line)
                code, output = self.play("group_stop.yml")
                self.assertEqual((0, (changed, 0)), (code, self.recap(output)), output)
        suffix = f"--name {DOWN_NAME} dagster_code_location timeout --kill-after=30 600 python -m scripts.stack.groups down ingestion"
        runs = self.docker.runs()
        self.assertEqual([True, True], [run.startswith("compose --project-directory ") and run.endswith(suffix) for run in runs], self.docker.calls())

    def test_a_stop_that_fails_fails_the_step_with_a_fixed_text_and_the_exit_status_and_no_text_of_a_stream(self) -> None:
        for status in (1, 125):
            with self.subTest(status=status):
                self.docker.behave(status=status)
                code, output = self.play("group_stop.yml")
                self.assertNotEqual(0, code, output)
                self.assertIn("ingestion group could not be stopped", output)
                self.assertIn(f"exit status {status}", output)
                self.assertNotIn(MARKER, output)


class ContainerTest(Play):
    """The temporary container, here the stop's: both commands run through the same tasks."""

    def test_a_container_that_a_killed_deployment_left_is_removed_before_the_run(self) -> None:
        (self.work / "containers" / DOWN_NAME).touch()
        self.docker.behave(line=STOPPED_LINE)
        code, output = self.play("group_stop.yml")
        self.assertEqual(0, code, output)
        self.assertEqual([f"rm --force {DOWN_NAME}", *self.docker.runs()], self.docker.calls()[:2])

    def test_a_container_that_stays_after_a_failed_run_is_removed_and_confirmed_gone(self) -> None:
        self.docker.behave(status=1, keep=True)
        code, output = self.play("group_stop.yml")
        self.assertNotEqual(0, code, output)
        self.assert_removed_and_confirmed_gone_after_the_run(DOWN_NAME)
        self.assertEqual([], self.docker.containers(), output)
        self.assertIn("ingestion group could not be stopped", output)

    def test_a_container_that_cannot_be_removed_or_a_listing_that_fails_stops_the_deployment_also_after_a_command_that_succeeded(self) -> None:
        for mode in ({"keep": True, "stuck": True}, {"listing_fails": True}):
            with self.subTest(mode=mode):
                for left in (self.work / "containers").iterdir():
                    left.unlink()
                self.docker.behave(line=STOPPED_LINE, **mode)
                code, output = self.play("group_stop.yml")
                self.assertNotEqual(0, code, output)
                self.assertIn("could not be confirmed gone", output)
                self.assertIn(DOWN_NAME, output)

    def test_a_run_that_passes_the_clients_deadline_fails_the_deployment_and_its_container_is_removed_and_confirmed_gone(self) -> None:
        """The real wait: the container's deadline is set to one second and the stand-in ignores it, so the task's own deadline ends the client."""
        self.docker.behave(hang=True)
        started = time.monotonic()
        try:
            code, output = self.play("group_stop.yml", airbyte_group_command_seconds=1)
        finally:
            hanging = self.work / "hanging_process"
            if hanging.is_file():
                with contextlib.suppress(ProcessLookupError):
                    os.kill(int(hanging.read_text()), signal.SIGKILL)
        self.assertNotEqual(0, code, output)
        self.assertLess(time.monotonic() - started, 200, output)
        self.assert_removed_and_confirmed_gone_after_the_run(DOWN_NAME)
        self.assertEqual([], self.docker.containers(), output)
        self.assertNotIn(MARKER, output)
        self.assertIn("did not return within the deadline of its task", output)


if __name__ == "__main__":
    unittest.main()
