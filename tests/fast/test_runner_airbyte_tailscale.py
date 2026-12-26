"""The Airbyte host runner's case of the block on the host's Tailscale address, with its real SSH helpers over a stand-in of ``ssh``.

The runner stays untracked, so each test skips when it is not on this machine. No SSH or Kubernetes runs here. Owner decision "A" (Dec 5 2026 16:05 PST):
the case's two pod checks move to M4 Part B with the other probe objects, so the case keeps the host's own connection to the gateway's Nessie port and
names the two pod checks in the record as not run.

Failure modes covered here, each with a passing control:

- The case passes although the gateway does not listen on that port.
- The host connects without its one Tailscale address, or to another address or port than the stated ones.
- The case starts a pod, or leaves a pod check out of the record or records it as run.
- The record or the log keeps the address, or anything else that a command printed in this case, in place of fixed flags.
- The deployment lookup before the case, or an error of the steps before it, puts what a command or a lookup printed into the saved record or log.
- The case does not run first in a full run, or cannot run alone before the batch's raw copy.
"""

from __future__ import annotations

import json
import shlex
import unittest
from dataclasses import asdict
from typing import Any
from unittest import mock

from scripts.infra.host import HostError
from scripts.process import CompletedProcess
from tests.e2e.run_record import Record
from tests.fast import host_target
from tests.fast.runner_import import ABSENT, import_runner, present

ADDRESS = "100.101.0.7"
NOISE = "printed-by-a-command"
GATEWAY = "tailscale: the gateway's Nessie port"
OUTSIDE = "tailscale: a pod outside Airbyte"
AIRBYTE = "tailscale: a pod of Airbyte"
NOT_RUN = [f"{check} was not run: probes move to M4 Part B" for check in (OUTSIDE, AIRBYTE)]


class Ssh:
    """What the host answers. It keeps every kubectl command that it was sent, so a test can show that the case starts no pod."""

    def __init__(self, **answers: str) -> None:
        self.answers = {"address": f"{ADDRESS}\n", "gateway": "connected\n"} | answers
        self.host_scripts: list[str] = []
        self.kubectl: list[list[str]] = []

    def __call__(self, program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
        words = shlex.split(args[-1])
        if (program, words[0]) != ("ssh", "sudo"):
            raise AssertionError("the case sends its commands to the host over SSH with sudo")
        command = words[1:]
        if command[:3] == ["tailscale", "ip", "-4"]:
            return self.reply(command, self.answers["address"], int(self.answers.get("address_exit", "0")))
        if command[:2] == ["bash", "-c"]:
            self.host_scripts.append(command[2])
            return self.reply(command, self.answers["gateway"])
        self.kubectl.append(command[2:])
        if command[2:4] == ["get", "deployment"]:
            return self.reply(command, self.answers.get("deployment", "deployment.apps/airbyte-server\n"), int(self.answers.get("deployment_exit", "0")))
        return self.reply(command, f"{NOISE}\n")

    @staticmethod
    def reply(command: list[str], output: str, code: int = 0) -> CompletedProcess[str]:
        return CompletedProcess(command, code, output, "")


@unittest.skipUnless(present("stack_airbyte"), ABSENT)
class TailscaleBlockCase(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_airbyte")

    def run_case(self, ssh: Ssh) -> Any:
        host = object.__new__(self.runner.Host)
        host.machine = host_target.Machine("platform-dev.example.ts.net", "20260101t0000-abcdef")
        host.record = Record(feature="fast test", slug="fast_test", rerun="none")
        host.evidence = self.runner.Evidence(self.runner.LABELS)
        host.log, host.outputs, host.unverified, host.quiet = ["an earlier case's log"], ["an earlier case's output"], [], 0
        with mock.patch.object(self.runner, "run_command", ssh), mock.patch.object(host_target, "ssh_arguments", return_value=[]):
            self.runner.case_tailscale_block(host)
        return host

    def verdicts(self, ssh: Ssh) -> dict[str, bool]:
        return {observation.case: observation.passed for observation in self.run_case(ssh).record.observations}

    def test_control_the_host_connects_to_the_gateway_and_the_pod_checks_are_named_as_not_run(self) -> None:
        ssh = Ssh()
        host = self.run_case(ssh)
        self.assertEqual({GATEWAY: True}, {observation.case: observation.passed for observation in host.record.observations})
        self.assertEqual(NOT_RUN, host.record.limits)
        self.assertEqual(1, len(ssh.host_scripts))
        self.assertIn(f"/dev/tcp/{ADDRESS}/9445'", ssh.host_scripts[0])
        self.assertEqual([], ssh.kubectl, "the case starts no pod and sends no kubectl command")

    def test_a_gateway_that_does_not_listen_fails_the_observation(self) -> None:
        for label, answer in (("refused", "refused\n"), ("another answer", "failed 125\n"), ("nothing", "")):
            with self.subTest(label):
                self.assertEqual({GATEWAY: False}, self.verdicts(Ssh(gateway=answer)))

    def test_without_the_hosts_one_tailscale_address_nothing_is_connected_and_the_observation_fails(self) -> None:
        for label, address, code in (
            ("no address", "", "0"),
            ("two addresses", f"{ADDRESS}\n100.101.0.8\n", "0"),
            ("a private address", "10.0.0.1\n", "0"),
            ("a message in place of an address", "tailscale is stopped\n", "0"),
            ("shell words after an address", f"{ADDRESS}; id\n", "0"),
            ("an address from a command that failed", f"{ADDRESS}\n", "1"),
        ):
            with self.subTest(label):
                ssh = Ssh(address=address, address_exit=code)
                self.assertEqual({GATEWAY: False}, self.verdicts(ssh))
                self.assertEqual(([], []), (ssh.host_scripts, ssh.kubectl))

    def test_the_record_and_the_log_hold_fixed_flags_and_nothing_that_a_command_of_the_case_printed(self) -> None:
        for ssh in (Ssh(), Ssh(gateway=f"{NOISE} {ADDRESS}\n")):
            host = self.run_case(ssh)
            kept = json.dumps(asdict(host.record)) + "".join(host.log) + "".join(host.outputs)
            self.assertNotIn(ADDRESS, kept)
            self.assertNotIn(NOISE, kept)
            self.assertEqual((["an earlier case's log"], ["an earlier case's output"]), (host.log, host.outputs), "the earlier cases keep theirs")
            for observation in host.record.observations:
                self.assertRegex(observation.observed, r"^[a-z0-9_]+=(True|False)( [a-z0-9_]+=(True|False))*$")

    def selected(self, only: bool) -> list[str]:
        ran: list[str] = []
        record = Record(feature="fast test", slug="fast_test", rerun="none")
        host = mock.Mock(record=record, log=[], outputs=[], quiet=0)
        host.kubectl.return_value = (0, True)
        host.run.return_value = (0, "")
        names = [name for name in dir(self.runner) if name.startswith("case_")]
        patches = [mock.patch.object(self.runner, name, side_effect=lambda *_, name=name: ran.append(name)) for name in names]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        with mock.patch.object(self.runner, "Host", return_value=host):
            self.runner.run_cases(record, [], mock.Mock(), only_tailscale_block=only)
        for patch in patches:
            patch.stop()
        return ran

    def test_the_case_runs_first_in_a_full_run_and_can_run_alone(self) -> None:
        full = self.selected(only=False)
        self.assertEqual("case_tailscale_block", full[0])
        self.assertIn("case_route", full)
        self.assertEqual(["case_tailscale_block"], self.selected(only=True))

    def test_the_command_line_takes_the_one_case_name_or_nothing_and_refuses_anything_else(self) -> None:
        for arguments, only, mode in (([], False, "full"), (["tailscale_block"], True, "iteration")):
            with (
                self.subTest(arguments=arguments),
                mock.patch.object(self.runner, "run_cases") as ran,
                mock.patch.object(Record, "close", autospec=True) as close,
            ):
                close.return_value = 0
                self.assertEqual(0, self.runner.main(arguments))
                self.assertEqual(only, ran.call_args.kwargs["only_tailscale_block"])
                record = close.call_args.args[0]
                self.assertEqual(mode, record.mode)
                self.assertEqual(".venv/bin/python -m tests.e2e.stack_airbyte" + (" tailscale_block" if only else ""), record.rerun)
        for arguments in (["route"], ["tailscale_block", "route"], ["--help"]):
            with self.subTest(arguments=arguments), mock.patch.object(self.runner, "run_cases") as ran:
                self.assertEqual(2, self.runner.main(arguments))
                ran.assert_not_called()

    def standalone(self, ssh: Ssh, peer: Any = None) -> tuple[Any, str]:
        """The standalone command from ``main``, with the runner's own host lookup and helpers: the record that it closes and everything that it would save."""

        def run(program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
            return CompletedProcess([program], 0, "", "") if program == "git" else ssh(program, args, **options)

        with (
            mock.patch.object(self.runner, "run_command", run),
            mock.patch.object(host_target, "ssh_arguments", return_value=[]),
            mock.patch.object(host_target, "load_configuration", return_value={"ENVIRONMENT": "dev", "AWS_REGION": "us-west-2"}),
            mock.patch.object(host_target, "load_run", return_value=mock.Mock(run_id="20260101t0000-abcdef")),
            mock.patch.object(host_target, "host_peer", peer or mock.Mock(return_value=mock.Mock(address="platform-dev.example.ts.net"))),
            mock.patch.object(Record, "close", autospec=True, return_value=0) as close,
        ):
            self.runner.main(["tailscale_block"])
        record, log = close.call_args.args
        return record, json.dumps(asdict(record)) + "".join(log)

    def test_the_deployment_lookup_before_the_standalone_case_saves_only_its_fixed_status(self) -> None:
        for label, answers, passed, code in (
            ("a failed lookup that prints an address", {"deployment": f"{NOISE} {ADDRESS}\n", "deployment_exit": "1"}, False, 1),
            ("a lookup that exits 0 and prints an address in place of the deployment", {"deployment": f"{NOISE} {ADDRESS}\n"}, False, 0),
            ("control: a lookup that names the deployment", {}, True, 0),
        ):
            with self.subTest(label):
                record, saved = self.standalone(Ssh(**answers))
                self.assertNotIn(ADDRESS, saved)
                self.assertNotIn(NOISE, saved)
                (lookup,) = [item for item in record.observations if item.case == "deployed release"]
                self.assertEqual((passed, f"exit {code}"), (lookup.passed, lookup.observed))
                self.assertEqual(passed, any(item.case == GATEWAY for item in record.observations), "the case runs only after a lookup that passed")

    def test_an_error_of_the_steps_before_the_case_saves_only_its_class(self) -> None:
        record, saved = self.standalone(Ssh(), peer=mock.Mock(side_effect=HostError(f"{NOISE} {ADDRESS}")))
        self.assertNotIn(ADDRESS, saved)
        self.assertNotIn(NOISE, saved)
        self.assertEqual([("run", "stopped by HostError", False)], [(item.case, item.observed, item.passed) for item in record.observations])


if __name__ == "__main__":
    unittest.main()
