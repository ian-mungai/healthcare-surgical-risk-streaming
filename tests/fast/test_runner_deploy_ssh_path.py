"""The check of the deployment's SSH path to a host outside AWS (the Git-ignored runner ``tests/e2e/deploy_ssh_path.py``).

The runner runs through its own ``main`` with a stand-in ``tailscale`` and ``ssh`` first on PATH, which run as real processes, and the real Ansible of this
checkout, which renders the tracked inventory without a connection. No case reaches a network, a machine or a cloud service.

Failure modes (written before the code), each of which a case here refuses:

1. A wrong host passes: no online peer has the given name and the host tag (none, untagged, offline), two have it, or the one that has it is another device.
   Each is refused before any SSH.
2. The planted wrong host passes, or counts as refused only because the check could not run at all.
3. The rendered deployment inventory names another host than the one asked for. Refused before any SSH.
4. SSH is not the protected runner's: it uses a key, a password or the operator's SSH configuration, none of which the check's job holds, or another login.
5. SSH fails, or answers as another login, and the run passes.
6. The Terraform configuration of the run provisions a host or does not keep a local state file.
7. The record holds a value that the network or the machine answered, or the saved host key (which names the host) stays in the run folder.
8. A missing or malformed argument (an empty device ID would let any device pass) is taken.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import stat
import tempfile
import unittest
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infra import host
from scripts.project_config import ConfigurationError
from tests.fast import run_minimal
from tests.fast.runner_import import ABSENT, E2E, import_runner, present

ROOT = Path(__file__).resolve().parents[2]
RUNNER = "deploy_ssh_path"
NAME = "platform-dev"
WRONG = "synthetic-other"
ADDRESS = "platform-dev.synthetic.ts.net"
DEVICE = "nSYNTHETIC1CNTRL"
OTHER_DEVICE = "nSYNTHETIC2CNTRL"
LOGIN = "synthetic_login"
PRIVATE = (ADDRESS, "synthetic.ts.net", DEVICE, OTHER_DEVICE, LOGIN, WRONG)

TERRAFORM = "the Terraform configuration of the run"
SELECTION = "the given host in the Tailscale network"
INVENTORY = "the rendered deployment inventory"
SSH = "SSH over Tailscale with no key"
PLANTED = "the planted wrong host"

STATUS_TOOL = """#!/bin/sh
cat "$FAKE_STATUS"
exit "$FAKE_STATUS_EXIT"
"""
# It logs one line of arguments per start, saves a host key where it is told to, as ssh does on a first contact, and answers with a login name.
SSH_TOOL = """#!/bin/sh
printf '%s\\n' "$*" >> "$FAKE_SSH_LOG"
for word in "$@"; do
  case "$word" in UserKnownHostsFile=*) printf '%s\\n' "$FAKE_ADDRESS ssh-ed25519 AAAAsynthetic" > "${word#UserKnownHostsFile=}" ;; esac
done
printf '%s\\n' "$FAKE_ANSWER"
exit "$FAKE_SSH_EXIT"
"""


def peer(name: str, device: str, *, online: bool = True, tags: tuple[str, ...] = ("tag:surgical-host",)) -> dict[str, object]:
    return {"HostName": name, "DNSName": f"{name}.synthetic.ts.net.", "Online": online, "Tags": list(tags), "ID": device}


GIVEN = peer(NAME, DEVICE)
UNTAGGED_OTHER = peer(WRONG, OTHER_DEVICE, tags=())


@unittest.skipUnless(present(RUNNER), ABSENT)
class SshPathCase(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner(RUNNER)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ssh_path_"))).resolve()
        for tool, text in (("tailscale", STATUS_TOOL), ("ssh", SSH_TOOL)):
            (self.folder / tool).write_text(text)
            (self.folder / tool).chmod(stat.S_IRWXU)
        shutil.copyfile(ROOT / ".env.example", self.folder / "settings.env")
        self.enterContext(mock.patch.object(self.runner, "RUNS", self.folder / "runs"))
        self.enterContext(mock.patch.object(host, "ROOT", self.folder))

    def run_check(
        self,
        peers: Sequence[Mapping[str, object]] = (GIVEN, UNTAGGED_OTHER),
        *,
        login: str | None = LOGIN,
        answer: str | None = None,
        ssh_exit: int = 0,
        status_exit: int = 0,
        backend: str = "Running",
        wrong: str = WRONG,
    ) -> int:
        status = {"BackendState": backend, "Peer": {str(index): entry for index, entry in enumerate(peers)}}
        (self.folder / "status.json").write_text(json.dumps(status))
        environment = {
            "PATH": f"{self.folder}{os.pathsep}{os.environ['PATH']}",
            "FAKE_STATUS": str(self.folder / "status.json"),
            "FAKE_STATUS_EXIT": str(status_exit),
            "FAKE_SSH_LOG": str(self.folder / "ssh.log"),
            "FAKE_SSH_EXIT": str(ssh_exit),
            "FAKE_ADDRESS": ADDRESS,
            "FAKE_ANSWER": answer if answer is not None else (login or "ubuntu"),
        }
        arguments = ["--host-name", NAME, "--device-id", DEVICE, "--wrong-host-name", wrong, "--env-file", str(self.folder / "settings.env")]
        arguments += ["--user", login] if login else []
        with mock.patch.dict(os.environ, environment):
            return int(self.runner.main(arguments))

    def ssh_starts(self) -> list[str]:
        log = self.folder / "ssh.log"
        return log.read_text().splitlines() if log.is_file() else []

    def record(self) -> dict[str, Any]:
        (path,) = (self.folder / "runs").glob("*/record.json")
        found: dict[str, Any] = json.loads(path.read_text())
        return found

    def held(self) -> dict[str, bool]:
        """Each case of the record that the runner itself observed, with whether it held."""
        cases = (TERRAFORM, SELECTION, INVENTORY, SSH, PLANTED)
        return {item["case"]: item["passed"] for item in self.record()["observations"] if item["case"] in cases}

    def observed(self, case: str) -> str:
        (item,) = (item for item in self.record()["observations"] if item["case"] == case)
        return str(item["observed"])


class GivenHost(SshPathCase):
    def test_the_given_host_is_reached_with_the_rendered_configuration_and_no_key_and_the_wrong_host_is_refused(self) -> None:
        self.assertEqual(0, self.run_check())
        self.assertEqual({TERRAFORM: True, SELECTION: True, INVENTORY: True, SSH: True, PLANTED: True}, self.held())
        self.assertEqual("pass", self.record()["outcome"])
        self.assertRegex(self.record()["revision"], r"^[0-9a-f]{40}( with uncommitted changes)?$")
        (started,) = self.ssh_starts()
        self.assertTrue(started.startswith("-F /dev/null "), started)
        self.assertTrue(started.endswith(f" {LOGIN}@{ADDRESS} id -un"), started)
        for option in ("BatchMode=yes", "PubkeyAuthentication=no", "PasswordAuthentication=no", "KbdInteractiveAuthentication=no"):
            self.assertIn(f"-o {option} ", started)
        for option in ("GSSAPIAuthentication=no", "ControlMaster=no", "ControlPath=none", "GlobalKnownHostsFile=/dev/null"):
            self.assertIn(f"-o {option} ", started)

    def test_without_a_login_the_tracked_inventory_s_own_login_is_used(self) -> None:
        self.assertEqual(0, self.run_check(login=None))
        (started,) = self.ssh_starts()
        self.assertTrue(started.endswith(f" ubuntu@{ADDRESS} id -un"), started)

    def test_the_record_holds_no_answered_or_given_value_and_the_saved_host_key_is_removed(self) -> None:
        self.assertEqual(0, self.run_check())
        files = [path for path in (self.folder / "runs").rglob("*") if path.is_file()]
        self.assertTrue(files)
        self.assertEqual([], [path.name for path in files if path.name == "known_hosts"])
        for path in files:
            for value in PRIVATE:
                self.assertNotIn(value, path.read_text(), f"{path.name} holds a value of the run")

    def test_a_host_that_is_not_the_given_one_is_refused_before_any_ssh(self) -> None:
        cases: dict[str, Sequence[Mapping[str, object]]] = {
            "no peer has the name": (UNTAGGED_OTHER,),
            "the peer lacks the host tag": (peer(NAME, DEVICE, tags=("tag:synthetic",)), UNTAGGED_OTHER),
            "the peer is offline": (peer(NAME, DEVICE, online=False), UNTAGGED_OTHER),
            "two peers have the name and the tag": (GIVEN, peer(NAME, OTHER_DEVICE), UNTAGGED_OTHER),
            "another device holds the name": (peer(NAME, OTHER_DEVICE), UNTAGGED_OTHER),
        }
        for label, peers in cases.items():
            with self.subTest(label=label):
                shutil.rmtree(self.folder / "runs", ignore_errors=True)
                self.assertEqual(1, self.run_check(peers))
                self.assertEqual([], self.ssh_starts())
                self.assertEqual({TERRAFORM: True, SELECTION: False, PLANTED: True}, self.held())
                self.assertEqual("fail", self.record()["outcome"])

    def test_a_status_that_cannot_be_read_or_is_not_connected_refuses_and_does_not_count_as_a_refusal_of_the_wrong_host(self) -> None:
        cases: dict[str, dict[str, Any]] = {"tailscale fails": {"status_exit": 3}, "the client is not connected": {"backend": "Stopped"}}
        for label, options in cases.items():
            with self.subTest(label=label):
                shutil.rmtree(self.folder / "runs", ignore_errors=True)
                self.assertEqual(1, self.run_check(**options))
                self.assertEqual([], self.ssh_starts())
                self.assertEqual({TERRAFORM: True, SELECTION: False, PLANTED: False}, self.held())

    def test_a_rendered_inventory_that_names_another_host_or_login_is_refused_before_any_ssh(self) -> None:
        asked = "\"{{ lookup('ansible.builtin.env', 'PLATFORM_HOST') }}\""
        cases: dict[str, tuple[str, str, str | None]] = {
            "another host": ("synthetic-planted-host", "ubuntu", LOGIN),
            "another login than the inventory's usual one": (asked, "synthetic_planted_login", None),
        }
        ansible = self.folder / "ansible"
        ansible.mkdir()
        shutil.copyfile(ROOT / "ansible" / "ansible.cfg", ansible / "ansible.cfg")
        for label, (address, user, login) in cases.items():
            with self.subTest(label=label), mock.patch.object(self.runner, "ANSIBLE", ansible):
                shutil.rmtree(self.folder / "runs", ignore_errors=True)
                text = f"all:\n  hosts:\n    platform:\n      ansible_host: {address}\n      ansible_user: {user}\n"
                (ansible / "inventory.yml").write_text(text)
                self.assertEqual(1, self.run_check(login=login))
                self.assertEqual([], self.ssh_starts())
                self.assertEqual({TERRAFORM: True, SELECTION: True, INVENTORY: False, PLANTED: True}, self.held())

    def test_terraform_settings_that_would_provision_a_host_or_keep_no_state_file_of_the_run_stop_before_any_ssh(self) -> None:
        cases = {
            "a host is provisioned": ("run_variables", {"provision_host": "true"}),
            "another state file": ("backend_arguments", ["-backend-config=path=/x"]),
        }
        for label, (function, answer) in cases.items():
            with self.subTest(label=label), mock.patch.object(self.runner, function, return_value=answer):
                shutil.rmtree(self.folder / "runs", ignore_errors=True)
                self.assertEqual(1, self.run_check())
                self.assertEqual([], self.ssh_starts())
                self.assertEqual({TERRAFORM: False}, self.held())

    def test_unreadable_settings_block_the_run_before_any_ssh(self) -> None:
        with mock.patch.object(self.runner, "load_configuration", side_effect=ConfigurationError("synthetic")):
            self.assertEqual(1, self.run_check())
        self.assertEqual([], self.ssh_starts())
        self.assertTrue(self.record()["outcome"].startswith("blocked: "))

    def test_an_ssh_that_fails_or_answers_as_another_login_is_no_pass(self) -> None:
        cases: dict[str, dict[str, Any]] = {"ssh fails": {"ssh_exit": 255}, "another login answers": {"answer": "synthetic_other_login"}}
        for label, options in cases.items():
            with self.subTest(label=label):
                shutil.rmtree(self.folder / "runs", ignore_errors=True)
                (self.folder / "ssh.log").unlink(missing_ok=True)
                self.assertEqual(1, self.run_check(**options))
                self.assertEqual(1, len(self.ssh_starts()))
                self.assertEqual({TERRAFORM: True, SELECTION: True, INVENTORY: True, SSH: False, PLANTED: True}, self.held())
                self.assertIn(f"ssh: {options.get('ssh_exit', 0)},", self.observed(SSH))


class PlantedWrongHost(SshPathCase):
    def test_the_record_says_whether_the_wrong_host_is_a_device_that_is_there(self) -> None:
        cases: dict[str, tuple[Mapping[str, object] | None, bool]] = {
            "an online device without the tag": (UNTAGGED_OTHER, True),
            "a device that is offline": (peer(WRONG, OTHER_DEVICE, online=False), False),
            "no device of that name": (None, False),
        }
        for label, (other, there) in cases.items():
            with self.subTest(label=label):
                shutil.rmtree(self.folder / "runs", ignore_errors=True)
                self.assertEqual(0, self.run_check((GIVEN,) if other is None else (GIVEN, other)))
                self.assertIn(f"an online device has its name: {there},", self.observed(PLANTED))

    def test_a_device_whose_name_has_capitals_can_be_the_wrong_host(self) -> None:
        self.assertEqual(0, self.run_check((GIVEN, peer("Synthetic-Mac", OTHER_DEVICE, tags=())), wrong="Synthetic-Mac"))
        self.assertIn("an online device has its name: True,", self.observed(PLANTED))

    def test_a_wrong_host_that_the_check_accepts_fails_the_run(self) -> None:
        self.assertEqual(1, self.run_check((GIVEN, peer(WRONG, DEVICE))))
        self.assertEqual(False, self.held()[PLANTED])
        self.assertEqual("fail", self.record()["outcome"])

    def test_another_tagged_host_as_the_wrong_host_is_refused_before_any_ssh(self) -> None:
        self.assertEqual(0, self.run_check((GIVEN, peer(WRONG, OTHER_DEVICE))))
        self.assertEqual(True, self.held()[PLANTED])
        self.assertEqual(1, len(self.ssh_starts()))


@unittest.skipUnless(present(RUNNER), ABSENT)
class Arguments(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner(RUNNER)
        self.runs = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ssh_path_args_"))) / "runs"
        self.enterContext(mock.patch.object(self.runner, "RUNS", self.runs))

    def test_a_missing_or_malformed_argument_is_refused_before_anything_runs_and_is_not_printed(self) -> None:
        good = {"--host-name": NAME, "--device-id": DEVICE, "--wrong-host-name": WRONG}
        cases: dict[str, dict[str, str | None]] = {
            "no device ID": {"--device-id": None},
            "an empty device ID": {"--device-id": ""},
            "a device ID with a space": {"--device-id": "planted value"},
            "no host name": {"--host-name": None},
            "a host name with an option": {"--host-name": "-oPlanted=value"},
            "no wrong host": {"--wrong-host-name": None},
            "the wrong host is the given host": {"--wrong-host-name": NAME},
            "a login with an option": {"--user": "-oPlanted=value"},
            "a login with an at sign": {"--user": "planted@value"},
        }
        for label, change in cases.items():
            with self.subTest(label=label):
                words = [word for name, value in {**good, **change}.items() if value is not None for word in (f"{name}={value}",)]
                errors = io.StringIO()
                with contextlib.redirect_stderr(errors), self.assertRaises(SystemExit) as caught:
                    self.runner.main(words)
                self.assertEqual(2, caught.exception.code)
                self.assertNotIn("lanted", errors.getvalue())
                self.assertFalse(self.runs.exists())


@unittest.skipUnless(present(RUNNER), ABSENT)
class Source(unittest.TestCase):
    def test_no_record_or_console_line_of_the_runner_can_hold_a_value(self) -> None:
        self.assertEqual([], run_minimal.source_problems((E2E / f"{RUNNER}.py").read_text()))


if __name__ == "__main__":
    unittest.main()
