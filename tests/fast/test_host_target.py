"""The target of a live check: the EC2 host by default, the existing machine only when its operator names it as the VM deploy does.

Failure modes covered here:

- After a VM deploy a live check finds the EC2 host by the Terraform binding and checks another machine than the one that was deployed.
- A part of the words that name the existing machine is given and the check falls back to the EC2 host without a word.
- Both targets are named at once, by the words or by the variables that Ansible reads, and one of them wins in silence.
- The connection to the existing machine trusts another host key than the approved one, or keeps its pin file after the run.
- A name, an address or a login gets into a refusal or a record.
- The place of a word decides whether a command is live, so an option before the mode takes a live command past the refusals and to the EC2 host.
- A runner takes the machine of a command that it did not settle as live.

Every value is synthetic. No network, SSH, Tailscale or cloud call runs here.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import io
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.infra import host, vm_deploy
from scripts.infra.host import HostError
from tests.fast import docker_gate, host_target

NAME = "synthetic-machine"
ADDRESS = "synthetic-machine.example.invalid"
LOGIN = "synthetic_login"
BLOB = base64.b64encode(b"\x00\x00\x00\x0bssh-ed25519" + b"k" * 36).decode()
FINGERPRINT = "SHA256:" + base64.b64encode(hashlib.sha256(base64.b64decode(BLOB)).digest()).decode().rstrip("=")
MACHINE_WORDS = ["--address", NAME, "--user", LOGIN, "--host-key-fingerprint", FINGERPRINT]
PRIVATE = (NAME, ADDRESS, LOGIN, FINGERPRINT)


def peer_status(name: str = NAME) -> dict[str, Any]:
    return {"BackendState": "Running", "Peer": {"k": {"HostName": name, "Online": True, "DNSName": f"{ADDRESS}.", "ID": "synthetic"}}}


class TargetCase(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(mock.patch.dict("os.environ"))
        for name in host_target.MACHINE_VARIABLES:
            os.environ.pop(name, None)

    def settled(self, words: list[str], *, live: bool = True) -> tuple[host_target.HostTarget | None, str]:
        errors = io.StringIO()
        with contextlib.redirect_stderr(errors):
            found = host_target.asked(words).target(live=live)
        return found, errors.getvalue()

    def target(self, words: list[str]) -> host_target.HostTarget:
        for placed in (["host", *words], [*words, "host"]):
            self.assertEqual(["host"], host_target.asked(placed).rest)
        found, text = self.settled(["host", *words])
        if found is None:
            raise AssertionError(text)
        return found

    def refused(self, words: list[str], text: str, *, live: bool = True) -> None:
        found, written = self.settled(words, live=live)
        self.assertIsNone(found)
        self.assertEqual(text, written)
        for value in PRIVATE:
            self.assertNotIn(value, written)


class WordsTest(TargetCase):
    def test_no_word_and_the_word_of_the_ec2_host_name_the_ec2_host(self) -> None:
        for words in ([], ["--ec2"]):
            with self.subTest(words=words):
                self.assertEqual(host_target.EC2_HOST, self.target(words).kind)

    def test_the_three_words_of_the_vm_deploy_name_the_existing_machine_in_any_order(self) -> None:
        forms = [MACHINE_WORDS, [*MACHINE_WORDS[4:], *MACHINE_WORDS[:4]], [f"{a}={b}" for a, b in zip(MACHINE_WORDS[::2], MACHINE_WORDS[1::2], strict=True)]]
        for words in forms:
            with self.subTest(words=len(words)):
                self.assertEqual(host_target.EXISTING_MACHINE, self.target(words).kind)

    def test_the_other_words_come_back_in_their_order(self) -> None:
        self.assertEqual(["--start-and-stop-group", "ingestion"], host_target.asked([*MACHINE_WORDS, "--start-and-stop-group", "ingestion"]).rest)

    def test_a_word_that_a_mode_takes_for_itself_names_no_machine(self) -> None:
        asked = host_target.asked(["reach", "--address", "192.0.2.1"])
        self.assertEqual("192.0.2.1", asked.take("--address"))
        self.assertIsNotNone(asked.target(live=False))

    def test_a_word_that_a_mode_takes_for_itself_is_given_once_and_with_its_value(self) -> None:
        for words in (
            [],
            ["--address"],
            ["--address="],
            ["--address", "--expect", "refused"],
            ["--address", "192.0.2.1", "--address", "192.0.2.2"],
            ["--address", "192.0.2.1", "--address=192.0.2.1"],
            ["--address", "-oProxyCommand=x"],
        ):
            with self.subTest(words=words):
                asked = host_target.asked(["reach", *words])
                asked.take("--address")
                written = io.StringIO()
                with contextlib.redirect_stderr(written):
                    self.assertIsNone(asked.target(live=False))
                self.assertEqual(host_target.WORD_OF_THE_MODE, written.getvalue())
        self.assertEqual(["reach", "--expect", "refused"], host_target.asked(["reach", "--address", "--expect", "refused"]).rest)

    def test_a_part_of_the_machines_words_is_refused(self) -> None:
        for start in range(3):
            left = [*MACHINE_WORDS[: 2 * start], *MACHINE_WORDS[2 * start + 2 :]]
            for words in (left, MACHINE_WORDS[2 * start : 2 * start + 2]):
                with self.subTest(words=len(words), start=start):
                    self.refused(["host", *words], host_target.PARTLY_NAMED)

    def test_a_word_without_its_value_twice_or_in_another_form_is_refused(self) -> None:
        for words in (
            MACHINE_WORDS[:-1],
            [*MACHINE_WORDS, "--user", LOGIN],
            ["--address", "--user", LOGIN, *MACHINE_WORDS[4:]],
            ["--address", "-oProxyCommand=x", *MACHINE_WORDS[2:]],
            ["--address", "", *MACHINE_WORDS[2:]],
            [*MACHINE_WORDS[:2], "--user", "Not A Login", *MACHINE_WORDS[4:]],
            [*MACHINE_WORDS[:5], "SHA256:short"],
        ):
            with self.subTest(words=len(words)):
                self.refused(["host", *words], host_target.PARTLY_NAMED)

    def test_both_targets_at_once_are_refused(self) -> None:
        self.refused(["host", "--ec2", *MACHINE_WORDS], host_target.BOTH_NAMED)

    def test_a_machine_that_the_variables_of_ansible_name_is_refused_with_and_without_the_words(self) -> None:
        for name in host_target.MACHINE_VARIABLES:
            for words in ([], ["--ec2"], MACHINE_WORDS):
                with self.subTest(name=name, words=len(words)), mock.patch.dict("os.environ", {name: NAME}):
                    self.refused(["host", *words], host_target.NAMED_BY_VARIABLE)

    def test_a_local_mode_takes_no_target_and_reads_no_variable(self) -> None:
        for words in (["local", *MACHINE_WORDS], MACHINE_WORDS, ["local", "--ec2"]):
            with self.subTest(words=len(words)):
                self.refused(words, host_target.NO_LIVE_MODE, live=False)
        with mock.patch.dict("os.environ", {"PLATFORM_HOST": NAME}):
            self.assertIsNotNone(self.settled(["local"], live=False)[0])

    def test_a_target_that_was_not_settled_as_live_gives_no_machine(self) -> None:
        unread = mock.Mock(side_effect=AssertionError("a machine was looked up"))
        with mock.patch.object(host_target, "load_configuration", unread), mock.patch.object(host_target, "host_peer", unread):
            for target in (self.settled(["local"], live=False)[0], host_target.HostTarget()):
                with self.assertRaises(ValueError):
                    (target or host_target.HostTarget()).machine()

    def test_the_kinds_name_no_machine(self) -> None:
        self.assertNotEqual(host_target.EC2_HOST, host_target.EXISTING_MACHINE)
        self.assertEqual(host_target.EXISTING_MACHINE, self.target(MACHINE_WORDS).kind)


class MachineTest(TargetCase):
    def test_the_ec2_host_is_found_by_the_binding_and_the_environment(self) -> None:
        peer = mock.Mock(return_value=SimpleNamespace(address="platform-dev.example.invalid"))
        with (
            mock.patch.object(host_target, "load_configuration", return_value={"ENVIRONMENT": "dev"}),
            mock.patch.object(host_target, "load_run", return_value=SimpleNamespace(run_id="synthetic_run")),
            mock.patch.object(host_target, "host_peer", peer),
            mock.patch.object(host_target, "ssh_arguments", return_value=["-o", "BatchMode=yes"]) as arguments,
        ):
            machine = self.target([]).machine()
            words = machine.ssh_words()
        peer.assert_called_once_with("platform-dev")
        arguments.assert_called_once_with("synthetic_run", None)
        self.assertEqual(["-o", "BatchMode=yes", "ubuntu@platform-dev.example.invalid"], words)

    def existing(self, blob: str = BLOB) -> tuple[Any, ...]:
        scanned = SimpleNamespace(stdout=f"{ADDRESS} ssh-ed25519 {blob}\n", stderr="", returncode=0)
        unread = mock.Mock(side_effect=ValueError("the EC2 host was asked for"))
        return (
            mock.patch.object(vm_deploy, "ROOT", self.root),
            mock.patch.object(host, "tailscale_status", return_value=peer_status()),
            mock.patch.object(vm_deploy, "run_command", return_value=scanned),
            *(mock.patch.object(host_target, name, unread) for name in ("load_configuration", "load_run", "host_peer")),
        )

    def test_the_existing_machine_is_reached_with_the_pinned_key_and_login_and_never_through_the_binding(self) -> None:
        with contextlib.ExitStack() as patches:
            for patch in self.existing():
                patches.enter_context(patch)
            with self.target(MACHINE_WORDS) as target:
                machine = target.machine()
                words = machine.ssh_words()
                self.assertIs(machine, target.machine())
                pins = list((self.root / "runs" / vm_deploy.VM_RUN_ID).iterdir())
                self.assertEqual([f"{ADDRESS} ssh-ed25519 {BLOB}\n"], [pin.read_text() for pin in pins])
                self.assertEqual((vm_deploy.VM_RUN_ID, ADDRESS), (machine.run_id, machine.address))
                self.assertEqual(["-F", "/dev/null"], words[:2])
                self.assertIn("StrictHostKeyChecking=yes", words)
                self.assertIn(f"UserKnownHostsFile={pins[0]}", words)
                self.assertEqual(f"{LOGIN}@{ADDRESS}", words[-1])
                self.assertTrue(docker_gate.ssh_words([*words, "sudo true"]))
            self.assertEqual([], list((self.root / "runs" / vm_deploy.VM_RUN_ID).iterdir()))

    def test_the_pin_goes_also_when_the_run_fails(self) -> None:
        with contextlib.ExitStack() as patches:
            for patch in self.existing():
                patches.enter_context(patch)
            with self.assertRaises(RuntimeError), self.target(MACHINE_WORDS) as target:
                target.machine()
                raise RuntimeError
        self.assertEqual([], list((self.root / "runs" / vm_deploy.VM_RUN_ID).iterdir()))

    def test_another_host_key_is_refused_and_named_only_by_its_fixed_text(self) -> None:
        other = base64.b64encode(b"\x00\x00\x00\x0bssh-ed25519" + b"z" * 36).decode()
        errors = io.StringIO()
        with contextlib.ExitStack() as patches:
            for patch in self.existing(other):
                patches.enter_context(patch)
            with contextlib.redirect_stderr(errors), self.target(MACHINE_WORDS) as target, self.assertRaises(HostError):
                target.machine()
        self.assertIn("another SSH host key", errors.getvalue())
        for value in PRIVATE:
            self.assertNotIn(value, errors.getvalue())

    def test_each_lookup_starts_through_the_callers_own_start(self) -> None:
        started: list[str] = []

        def start(function: Any, *arguments: Any) -> Any:
            started.append(getattr(function, "__name__", "host_peer"))
            return function(*arguments)

        with contextlib.ExitStack() as patches:
            for patch in self.existing():
                patches.enter_context(patch)
            with self.target(MACHINE_WORDS) as target:
                target.machine(start)
        self.assertEqual(["peer", "pin_host_key"], started)


class GateWordsTest(unittest.TestCase):
    """The ssh gate takes the pinned connection of the VM deploy, each setting at its one value, and no other file of settings."""

    PINNED = (
        "NoHostAuthenticationForLocalhost=no",
        "GlobalKnownHostsFile=/dev/null",
        "HostKeyAlgorithms=ssh-ed25519",
        "UpdateHostKeys=no",
        "VerifyHostKeyDNS=no",
        "KnownHostsCommand=none",
        "CheckHostIP=no",
        "ControlMaster=no",
        "ControlPath=none",
    )

    def test_each_pinned_setting_passes_at_its_one_value_only(self) -> None:
        for setting in self.PINNED:
            with self.subTest(setting=setting):
                self.assertTrue(docker_gate.ssh_words(["-F", "/dev/null", "-o", setting, "host", "true"]))
                self.assertFalse(docker_gate.ssh_words(["-o", setting.partition("=")[0] + "=/synthetic", "host", "true"]))

    def test_only_the_empty_settings_file_passes_and_only_as_the_first_word(self) -> None:
        self.assertFalse(docker_gate.ssh_words(["-F", "/synthetic", "host", "true"]))
        self.assertFalse(docker_gate.ssh_words(["-o", "BatchMode=yes", "-F", "/dev/null", "host", "true"]))
        self.assertFalse(docker_gate.ssh_words(["-F", "/dev/null"]))


if __name__ == "__main__":
    unittest.main()
