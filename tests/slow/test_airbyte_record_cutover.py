"""The deploy's removal of what the earlier release's record load left on the host, through the real ``ansible-playbook``, and the order of the cutover.

That release forwarded Airbyte's pods to Nessie over the k3s bridge, admitted them by a network policy, and gave the code location the Nessie address and a
copy of the project profile's access key. ``systemctl`` and ``k3s`` stand in on the PATH of the run: each logs its words and whether the unit files were
still there. Stopping real units and deleting a real policy are proven on the host. The deploy changes no Airbyte object of the earlier load: it checks,
with no write, that none is left (``tests/slow/test_airbyte_connection_module.py``, ``CheckTest``), and the owner removes one by hand (README.md).

Failure modes covered here, each with a passing control:

- The forwarder keeps running, or comes back after a restart, or its policy stays, because only the files were removed or only the code that made them.
- Airbyte is restarted by the release while the forwarder is still there, so a resumed sync reaches Nessie.
- A host that never had the route fails the deploy, or a failure to stop or delete is passed over.
- A key copy or the Nessie address stays in the code location's secret folder.
- The raw connection is made, or the raw copy's key is placed, before the check that no legacy object is left.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import group_variables
from tests.slow.ansible_support import PLAYBOOK_SECONDS, ansible_command, environment
from tests.slow.test_airbyte_role import CHANGED_NONE, ROLE, flatten, values

ROLE_TASKS = ROLE / "tasks"
REMOVAL = "remove_record_route.yml"
FORWARDER = "remove_record_forwarder.yml"
UNITS = ("airbyte-nessie-route.socket", "airbyte-nessie-route.service")
LEFT_COPIES = ("nessie_url", "aws_access_key_id", "aws_secret_access_key")
KEPT_COPIES = ("api_url", "client_id", "client_secret")
RAW_KEY_FILES = ("aws_access_key_id", "aws_secret_access_key")
COMMAND = """#!/bin/sh
present=$(ls "{units}" | tr '\\n' ' ')
printf '%s|%s|%s\\n' "{name}" "$*" "$present" >> "{log}"
[ -e "{folder}/fail_{name}" ] && exit 1
if [ "{name}" = k3s ] && [ -e "{folder}/policy" ]; then rm "{folder}/policy"; echo "networkpolicy.networking.k8s.io/nessie-bridge deleted"; fi
exit 0
"""


class Host:
    """A scratch host with stand-ins for ``systemctl`` and ``k3s``."""

    def __init__(self, folder: Path, *, legacy: bool) -> None:
        self.folder = folder
        self.log = folder / "commands.log"
        self.units = folder / "units"
        self.copies = folder / "secrets" / "airbyte_api"
        self.policy_file = folder / "airbyte" / "record_route_policy.yaml"
        for made in (self.units, self.copies, self.policy_file.parent, folder / "bin", folder / "secrets" / "airbyte"):
            made.mkdir(parents=True, exist_ok=True)
        for name in ("systemctl", "k3s"):
            stand_in = folder / "bin" / name
            stand_in.write_text(COMMAND.format(units=self.units, name=name, log=self.log, folder=folder))
            stand_in.chmod(0o755)
        for name in KEPT_COPIES:
            (self.copies / name).write_text("kept\n")
        for name in RAW_KEY_FILES:
            (folder / "secrets" / "airbyte" / name).write_text("kept\n")
        (self.units / "airbyte-api-route.socket").write_text("kept\n")
        if legacy:
            for name in UNITS:
                (self.units / name).write_text("[Unit]\n")
            for name in LEFT_COPIES:
                (self.copies / name).write_text("left\n")
            self.policy_file.write_text("kind: NetworkPolicy\n")
            (folder / "policy").write_text("applied\n")

    def run(self) -> tuple[int, str]:
        playbook = self.folder / "check.yml"
        playbook.write_text(
            "- hosts: localhost\n  connection: local\n  gather_facts: false\n  tasks:\n"
            f"    - ansible.builtin.include_role:\n        name: {ROLE}\n        tasks_from: {REMOVAL}\n"
        )
        variables = values(self.folder) | {"airbyte_secrets_directory": str(self.folder / "secrets")}
        env = environment(self.folder)
        env["PATH"] = f"{self.folder / 'bin'}:{env['PATH']}"
        result = ansible_command(
            "ansible-playbook",
            ["-v", "-i", "localhost,", "--extra-vars", json.dumps(variables), str(playbook)],
            cwd=self.folder,
            env=env,
            timeout=PLAYBOOK_SECONDS,
            places=(self.folder,),
            executes=True,
        )
        return result.returncode, result.stdout + result.stderr

    def commands(self) -> list[tuple[str, str, list[str]]]:
        lines = self.log.read_text().splitlines() if self.log.exists() else []
        return [(name, words, present.split()) for name, words, present in (line.split("|") for line in lines)]


class RemovalTest(unittest.TestCase):
    def host(self, *, legacy: bool) -> Host:
        return Host(Path(self.enterContext(tempfile.TemporaryDirectory())), legacy=legacy)

    def test_control_the_units_are_disabled_and_stopped_before_their_files_go_the_policy_is_deleted_and_the_copies_go(self) -> None:
        host = self.host(legacy=True)
        code, output = host.run()
        self.assertEqual(0, code, output)
        commands = host.commands()
        stops = [(words, present) for name, words, present in commands if name == "systemctl" and words != "daemon-reload"]
        self.assertEqual([f"disable --now {UNITS[0]}", f"stop {UNITS[1]}"], [words for words, _ in stops], "the socket first, so it starts the service no more")
        for words, present in stops:
            self.assertIn(words.split()[-1], present, "the unit was stopped while its file was there")
        self.assertEqual(["airbyte-api-route.socket"], sorted(path.name for path in host.units.iterdir()))
        reload = next(present for name, words, present in commands if name == "systemctl" and words == "daemon-reload")
        self.assertEqual(["airbyte-api-route.socket"], reload)
        deletions = [words for name, words, _ in commands if name == "k3s"]
        self.assertEqual(["kubectl delete networkpolicy nessie-bridge --namespace airbyte --ignore-not-found"], deletions)
        self.assertFalse((host.folder / "policy").exists())
        self.assertFalse(host.policy_file.exists())
        self.assertEqual(sorted(KEPT_COPIES), sorted(path.name for path in host.copies.iterdir()))
        self.assertEqual(sorted(RAW_KEY_FILES), sorted(path.name for path in (host.folder / "secrets" / "airbyte").iterdir()), "the raw connection's keys stay")

    def test_a_host_that_never_had_the_route_passes_and_changes_nothing(self) -> None:
        host = self.host(legacy=False)
        code, output = host.run()
        self.assertEqual(0, code, output)
        self.assertRegex(output, CHANGED_NONE)
        self.assertEqual(
            [("systemctl", "daemon-reload"), ("k3s", "kubectl delete networkpolicy nessie-bridge --namespace airbyte --ignore-not-found")],
            [(n, w) for n, w, _ in host.commands()],
            "a reload, which changes nothing, and no stop of a unit",
        )

    def test_a_second_run_on_a_host_that_had_it_changes_nothing(self) -> None:
        host = self.host(legacy=True)
        self.assertEqual(0, host.run()[0])
        code, output = host.run()
        self.assertEqual(0, code, output)
        self.assertRegex(output, CHANGED_NONE)

    def test_a_unit_that_cannot_be_stopped_or_a_policy_that_cannot_be_deleted_fails_the_deploy(self) -> None:
        for name in ("systemctl", "k3s"):
            with self.subTest(failing=name):
                host = self.host(legacy=True)
                (host.folder / f"fail_{name}").write_text("")
                code, output = host.run()
                self.assertNotEqual(0, code, output)
                self.assertIn(name, [command for command, _, _ in host.commands()], "the step was tried")
                if name == "systemctl":
                    self.assertEqual(sorted(UNITS), sorted(path.name for path in host.units.iterdir() if path.name in UNITS), "kept for the next try")


class CutoverOrderTest(unittest.TestCase):
    def includes(self, name: str) -> list[str]:
        tasks = flatten(load_yaml((ROLE_TASKS / name).read_text()))
        return [str(task["ansible.builtin.include_tasks"]) for task in tasks if "ansible.builtin.include_tasks" in task]

    def test_the_old_route_is_removed_before_the_release_restarts_airbyte_and_the_legacy_objects_are_checked_before_the_profiles_key_is_removed(self) -> None:
        main = self.includes("main.yml")
        self.assertLess(main.index("cluster.yml"), main.index(REMOVAL), "the namespace is there")
        self.assertLess(main.index(REMOVAL), main.index("release.yml"))
        self.assertLess(main.index("verify.yml"), main.index("check_earlier_objects.yml"), "Airbyte answers")
        self.assertLess(main.index("check_earlier_objects.yml"), main.index("retire_project_key.yml"), "the raw connection is made after this role")

    def test_the_host_playbook_removes_the_forwarder_before_it_starts_anything(self) -> None:
        document: Any = load_yaml((ROLE.parents[1] / "host.yml").read_text())
        (play,) = document
        first = [task["ansible.builtin.include_role"] for task in play["pre_tasks"] if "ansible.builtin.include_role" in task]
        self.assertEqual({"name": "airbyte", "tasks_from": FORWARDER}, first[0])
        self.assertIn(FORWARDER, (ROLE_TASKS / REMOVAL).read_text(), "the role's removal runs the same steps again before the release")

    def test_the_role_makes_no_route_policy_or_file_for_nessie_any_more(self) -> None:
        for path in sorted(ROLE.rglob("*")):
            if path.is_file() and path.suffix in (".yml", ".j2") and path.name not in (REMOVAL, FORWARDER):
                with self.subTest(file=path.name):
                    text = path.read_text()
                    for left in ("nessie-route", "nessie-bridge", "nessie_url", "airbyte_nessie_route_port"):
                        self.assertNotIn(left, text)
        self.assertFalse((ROLE / "templates" / "record_route_policy.yaml.j2").exists())

    def test_the_check_runs_the_connection_module_s_read_only_check_under_a_deadline(self) -> None:
        tasks = [task for task in flatten(load_yaml((ROLE_TASKS / "check_earlier_objects.yml").read_text())) if "airbyte_connection" in task]
        self.assertEqual(1, len(tasks))
        self.assertEqual("check", tasks[0]["airbyte_connection"]["operation"])
        self.assertNotIn("jobs_file", tasks[0]["airbyte_connection"])
        self.assertEqual("{{ airbyte_earlier_check_seconds }}", tasks[0]["airbyte_connection"]["run_seconds"])
        self.assertEqual("{{ airbyte_earlier_check_seconds | int + 60 }}", tasks[0]["timeout"])
        group = group_variables()
        self.assertLess(
            int(group["airbyte_earlier_check_seconds"]), int(group["airbyte_connection_run_seconds"]), "the read-only check has its own short deadline"
        )
        self.assertNotIn("failed_when", tasks[0])
        self.assertNotIn("ignore_errors", tasks[0])


if __name__ == "__main__":
    unittest.main()
