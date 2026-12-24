"""The settings and files of a runner's own in its scratch Compose folder: they stand after the deploy role's render and before a start, they win over the
role's lines, and a deploy that finds them there reports no change. The steps run through the real ``ansible-playbook`` on this computer, without Docker."""

from __future__ import annotations

import json
import tempfile
import types
import unittest
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.process import CompletedProcess
from scripts.stack.guard.compose_guard import host_settings
from tests.fast import local_secrets, run_settings
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.slow.ansible_support import run_playbook

ROOT = Path(__file__).resolve().parents[2]
CHANGED_NONE = r"changed=0 +unreachable=0 +failed=0"
CHANGED_ONE = r"changed=1 +unreachable=0 +failed=0"


def render(text: str) -> str:
    """A stand-in for the role's render of host.env: one copy task that reports a change when the file holds anything else."""
    return (
        '    - ansible.builtin.copy:\n        dest: "{{ compose_stack_compose_directory }}/host.env"\n'
        f'        content: {json.dumps(text)}\n        mode: "0644"\n'
    )


def owner_differences(given: Mapping[str, str], services: Sequence[str], values: Mapping[str, Any]) -> dict[str, tuple[str | None, str]]:
    """The secret files that ``services`` mount whose given owner is not the one that the start guard wants with the deploy variables ``values``: the
    service's Compose user, else its entry of ``compose_stack_secret_users``, else the start's root owner (compose_guard.py, ``container_code``)."""
    defined, _ = local_secrets.compose_services(ROOT / "compose")
    root = values.get("compose_stack_start_root_owner", values["secret_files_root_owner"])
    users = values.get("compose_stack_secret_users", {"grafana": values["grafana_user"]})
    found: dict[str, tuple[str | None, str]] = {}
    for service in services:
        wanted = str(defined[service].get("user") or users.get(service) or root)
        for name in local_secrets.mounted_files(ROOT / "compose", (service,), {"OPENBAO_UNLOCK_KEY_FILE": "openbao/unlock.env"}):
            if name != "aistor_state" and given.get(name) != wanted:
                found[name] = (given.get(name), wanted)
    return found


class RunSettings(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="run_settings_"))).resolve()
        self.compose = self.folder / "compose"
        self.compose.mkdir()

    def play(self, *steps: str) -> str:
        playbook = self.folder / "check.yml"
        playbook.write_text("- hosts: localhost\n  connection: local\n  gather_facts: false\n  tasks:\n" + "".join(steps))
        values = json.dumps({"compose_stack_compose_directory": str(self.compose)})
        result = run_playbook(self.folder, playbook, ["-v", "-i", "localhost,", "--extra-vars", values])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        return str(result.stdout)

    def test_the_run_s_lines_stand_last_win_and_change_no_later_deploy(self) -> None:
        step = run_settings.with_settings(render("SECRETS_DIR=/role\nOTHER=1\n"), {"SECRETS_DIR": "/run/mounted", "PORT": "16200"})
        self.assertRegex(self.play(step), CHANGED_ONE)
        self.assertEqual("SECRETS_DIR=/role\nOTHER=1\nSECRETS_DIR=/run/mounted\nPORT=16200\n", (self.compose / "host.env").read_text())
        self.assertEqual({"SECRETS_DIR": "/run/mounted", "OTHER": "1", "PORT": "16200"}, host_settings(self.compose / "host.env"))
        self.assertRegex(self.play(step), CHANGED_NONE)
        self.assertEqual({"SECRETS_DIR": "/run/mounted", "OTHER": "1", "PORT": "16200"}, host_settings(self.compose / "host.env"))

    def test_a_later_render_that_differs_is_a_change_and_the_run_s_lines_still_stand_last(self) -> None:
        settings = {"SECRETS_DIR": "/run/mounted"}
        self.play(run_settings.with_settings(render("SECRETS_DIR=/role\n"), settings))
        self.assertRegex(self.play(run_settings.with_settings(render("SECRETS_DIR=/other\n"), settings)), CHANGED_ONE)
        self.assertEqual("SECRETS_DIR=/other\nSECRETS_DIR=/run/mounted\n", (self.compose / "host.env").read_text())

    def test_a_setting_that_the_guard_would_refuse_is_refused_before_any_step(self) -> None:
        for name, value in (("A", "two words"), ("A", "x\nB=y"), ("A", "$HOME"), ("A-B", "x"), ("A", "x#y")):
            with self.subTest(name=name, value=value), self.assertRaises(ValueError):
                run_settings.with_settings(render("A=1\n"), {name: value})

    def test_the_run_s_own_files_stand_after_the_placement_and_change_no_later_deploy(self) -> None:
        own, tracked = self.folder / "own", self.folder / "tracked"
        for folder, files in ((tracked, {"services/web.yml": "tracked\n"}), (own, {"services/web.yml": "run's\n", "caddy/Caddyfile.test": "new\n"})):
            for name, text in files.items():
                (folder / name).parent.mkdir(parents=True, exist_ok=True)
                (folder / name).write_text(text)
        place = f'    - ansible.builtin.copy:\n        src: "{tracked}/"\n        dest: "{{{{ compose_stack_compose_directory }}}}/"\n        mode: "0644"\n'
        (self.compose / "caddy").mkdir()
        step = run_settings.with_files(place, tracked, own, ("services/web.yml", "caddy/Caddyfile.test"))
        self.assertRegex(self.play(step), CHANGED_ONE)
        for _ in range(2):
            self.assertEqual("run's\n", (self.compose / "services" / "web.yml").read_text())
            self.assertEqual("new\n", (self.compose / "caddy" / "Caddyfile.test").read_text())
            self.assertRegex(self.play(step), CHANGED_NONE)

    @unittest.skipUnless(present("stack_postgres"), ABSENT)
    def test_the_postgres_runner_gives_its_deploy_no_name_that_a_compose_file_reads(self) -> None:
        runner: Any = import_runner("stack_postgres")
        given: list[dict[str, str]] = []

        def playbook(*_: object, declared: dict[str, str], **__: object) -> CompletedProcess[str]:
            given.append(declared)
            return CompletedProcess([], 2, "", "")

        gate = types.SimpleNamespace(playbook=playbook)
        with mock.patch.object(runner.docker_gate, "gate", lambda *_: gate):
            runner.run_role(None, self.folder, "first", {})
        self.assertEqual([set()], [declared.keys() & run_settings.compose_names(ROOT / "compose") for declared in given])

    def test_the_names_that_the_compose_files_read_are_all_found(self) -> None:
        names = run_settings.compose_names(ROOT / "compose")
        self.assertLessEqual({"SECRETS_DIR", "OPENBAO_UNLOCK_KEY_FILE", "TRINO_LAKE_PROPERTIES", "GRAFANA_HOST_PORT", "REPLAY_ACCESS_DIR"}, names)
        self.assertNotIn("PATH", names)


if __name__ == "__main__":
    unittest.main()
