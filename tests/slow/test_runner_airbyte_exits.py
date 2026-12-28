"""The Airbyte host runner takes no result from a command that failed, with its real cases and SSH helpers over a stand-in of ``ssh``.

The runner stays untracked, so each test skips when it is not on this machine. No SSH, Kubernetes or Docker runs here.

Failure modes covered here, each with a passing control:

- A listing or a connection that failed passes the observation that depends on it, an absence or a refusal included.
- A connection's time limit tool fails, as with its exit 125, and the failure is read as the port's refusal.
- A web check passes on a request that got an HTTP 200 and then ran out of time (curl's exit 28), or asks for an address that was never read.
- A web check takes a status from anywhere in curl's output (the body of an HTTP 503 holds ``status=200``) or from its error output.
- A refusal case fails on a real curl refusal (``status=000`` on standard output and a diagnostic on standard error), or passes on curl's exit 28 with
  ``status=000``, although curl can have connected and then waited for headers.
- A full run saves the host's Tailscale address in an observation, a limit or the log.
- A lookup's value is read with the error output joined to it or in another form: a secret that holds SSH's warning is never found in the output, a
  listing of replicas that holds no value reads as all at zero, and the first of two bridge addresses is used.
- A reply of a command that exited 0 reaches the log, or an observation keeps a name, an address, a number or a line that a command printed.
- The record is not of the minimal form (``tests.fast.run_minimal``): a saved text that is no constant of the runner's source, a label of a command or a count
  in it, or a run that an interrupt or an error ends leaves no record, or one that says more than fixed text.
- A command's output that the run read is left out of the search for the secret values, a reply that a deadline cut included.
- A run starts, scales, restarts or stops a workload of Airbyte, sends the group command, or deploys (``make host-up``), while slice 4b's split moves that
  to the runner redesign; the record leaves out a part that the split did not run, or its fixed reason; the secrets case fetches or scans the pod listing.
- Owner decision "A" (Dec 5 2026 16:05 PST), probes move to M4 Part B: a full run or the runner's source sends a kubectl create, run, apply or delete,
  or a database create; a check that needed a probe object is left out of the record or passes or fails as if it ran; the run writes a journal; the
  clean-up or a limit of the record says that a probe object was made.
- A check credits a reply that is not of its exact form: a listing of cluster role bindings with no items field.
- Lead rule C9 (c): a binding list with no binding, a binding with no subjects or a subject with no kind, name or namespace passes; a user or group that
  names Airbyte's accounts is no grant; owner rows that contradict each other pass; a replicas read that lists some workloads passes as all stopped; the
  route case keeps an address of the host in the record.
"""

from __future__ import annotations

import ast
import contextlib
import io
import json
import shlex
import tempfile
import unittest
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import results
from scripts.infra.host import HostError
from scripts.process import CompletedProcess, TimeoutExpired, run_command
from scripts.stack.yaml_text import load_yaml
from tests.e2e import run_record
from tests.fast import host_target, run_minimal
from tests.fast.runner_import import ABSENT, import_runner, present

ROOT = Path(__file__).resolve().parents[2]
ADDRESS = "100.101.0.7"
BRIDGE = "10.42.0.1"
PRIMARY = "10.0.0.5"
SSH_FAILED = 255
ADDRESSES = f"1: lo inet 127.0.0.1/8\n2: eth0 inet {PRIMARY}/24\n5: cni0 inet {BRIDGE}/24\n"
OWNERS = "airbyte|airbyte\nairbyte_temporal|airbyte\nairbyte_temporal_visibility|airbyte\nnessie|nessie\n"
# A healthy cluster's whole list of cluster role bindings: one binding of the administrators' group, which every cluster has.
BINDINGS: dict[str, Any] = {
    "apiVersion": "v1",
    "kind": "List",
    "items": [
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "ClusterRoleBinding",
            "metadata": {"name": "cluster-admin"},
            "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "cluster-admin"},
            "subjects": [{"apiGroup": "rbac.authorization.k8s.io", "kind": "Group", "name": "system:masters"}],
        }
    ],
}

# The one binding of that list.
BINDINGS_ITEM: dict[str, Any] = BINDINGS["items"][0]


def option(words: list[str], name: str) -> str | None:
    """The value of a kubectl option, given as ``--name value`` or ``--name=value``."""
    for index, word in enumerate(words):
        if word == name and index + 1 < len(words):
            return words[index + 1]
        if word.startswith(f"{name}="):
            return word.split("=", 1)[1]
    return None


class Cluster:
    """A host whose every command succeeds as a healthy one does. ``faults`` gives a command, named by a part of its text, another exit status, with the same
    output. ``nth`` fails only one of the commands so named, counted from 1. It keeps every command that it was sent, so a test can show that a run sends
    no write (``ProbesMovedTest``): a kubectl verb that it does not know answers ``done``."""

    def __init__(
        self,
        runner: Any,
        faults: dict[str, int] | None = None,
        nth: tuple[str, int] = ("", 0),
        replies: dict[str, tuple[int, str]] | None = None,
        errors: dict[str, str] | None = None,
    ) -> None:
        self.runner, self.faults, self.nth = runner, faults or {}, nth
        # ``replies`` gives a command, named by a part of its text, another exit status and output.
        self.replies = replies or {}
        # ``errors`` gives such a command a text on its standard error.
        self.errors = errors or {}
        self.commands: list[str] = []
        limits = runner.load_limits().services
        self.job_data = {variable: f"{limits[name].memory_limit_mib}Mi" for name, variable in runner.JOB_VARIABLES.items()}
        ready = {"phase": "Running", "containerStatuses": [{"ready": True}]}
        self.pods: list[dict[str, Any]] = [
            {"metadata": {"name": name}, "spec": {"containers": [{"name": "main", "resources": {"limits": {"memory": figure}}}]}, "status": ready}
            for name, figure in (("airbyte-server-abc", f"{limits['airbyte_server'].memory_limit_mib}Mi"), ("other", "64Mi"))
        ]

    def __call__(self, program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
        command = shlex.split(args[-1])[1:]
        text = " ".join(command)
        self.commands.append(text)
        code = next((status for part, status in self.faults.items() if part in text), 0)
        part, number = self.nth
        if part and part in text and sum(part in earlier for earlier in self.commands) == number:
            code = 1
        for part_of_command, (status, reply) in self.replies.items():
            if part_of_command in text:
                return CompletedProcess(command, status, reply, self.error_of(text))
        if "scripts.stack.groups" in command:
            # The group command's reply as the result table ends it: the row of its start or its stop, or the row of the status that it was given.
            action = command[command.index("scripts.stack.groups") + 1]
            row = ("groups_up_started" if action == "up" else "groups_down_stopped") if code == 0 else results.BY_STATUS.get(code, results.UNLISTED)
            return CompletedProcess(command, code, "", results.line(row))
        if command[:2] == ["k3s", "kubectl"]:
            code, output = self.kubectl(command[2:], code)
        else:
            own, output = self.host(command, text, code)
            code = code or own
        return CompletedProcess(command, code, output, self.error_of(text))

    def error_of(self, text: str) -> str:
        return "".join(error for part, error in self.errors.items() if part in text)

    def kubectl(self, words: list[str], code: int) -> tuple[int, str]:
        verb = words[0]
        if verb == "auth":
            return code, "yes\n"
        if verb == "get":
            if words[1] == "deployment":
                return code, f"deployment.apps/{words[2]}\n"
            if words[1] == "pods" and "--selector" in words:
                # No job pod is listed: jsonpath prints nothing.
                return code, ""
            if words[1] == "deployments,statefulsets":
                # The deploy leaves every workload of Airbyte at zero replicas.
                return code, replicas()
            documents = {"pods": {"items": self.pods}, "configmap": {"data": self.job_data}, "clusterrolebindings": BINDINGS}
            return code, json.dumps(documents.get(words[1], {}))
        return code, "done\n"

    def host(self, command: list[str], text: str, code: int) -> tuple[int, str]:
        program = command[0]
        if program == "cat":
            return 0, f"FLANNEL_SUBNET={BRIDGE}/24\n" if command[1] == self.runner.FLANNEL_SUBNET_FILE else "a-stand-in-password\n"
        if program == "ip":
            return 0, f"5: cni0 inet {BRIDGE}/24\n" if "cni0" in command else ADDRESSES
        if program == "ss":
            port = command[-1].lstrip(":")
            binds = [f"127.0.0.1:{port}"] if port == "8000" else [f"{BRIDGE}:{port}", f"127.0.0.1:{port}"]
            return 0, "".join(f"LISTEN 0 4096 {bind} 0.0.0.0:*\n" for bind in binds)
        if program == "tailscale":
            return 0, f"{ADDRESS}\n"
        if program == "curl":
            url = command[-1]
            if url.startswith("http://127.0.0.1:"):
                return 0, '{"available":true}\n200'
            return (0, "\n200") if url.startswith(f"https://{ADDRESS}:") else (7, "\n000")
        if program == "bash":
            return 0, "connected\n" if f"/dev/tcp/{ADDRESS}/" in command[2] or f"/dev/tcp/{BRIDGE}/5432'" in command[2] else "refused\n"
        if program == "docker":
            return 0, OWNERS if "pg_database" in text else "3\n"
        if program == "k3s":
            return 0, "Encryption Status: Enabled\nCurrent Rotation Stage: reencrypt_finished\nServer Encryption Hashes: All hashes match\n"
        if program == "python3" and "/registry/secrets/" in text:
            return 0, "found=True encrypted=True plain=False base64=False\n"
        raise AssertionError(f"the stand-in knows no command {program}")


@unittest.skipUnless(present("stack_airbyte"), ABSENT)
class Commands(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_airbyte")

    def record(self) -> Any:
        """A record of the runner's own feature and command, so that ``run_minimal.form_problem`` judges the texts that a case adds."""
        rerun = ".venv/bin/python -m tests.e2e.stack_airbyte"
        return run_minimal.MinimalRecord("Airbyte on k3s (host)", "stack_airbyte", rerun, sources=(Path(self.runner.__file__), Path(host_target.__file__)))

    def host(self) -> Any:
        with (
            mock.patch.object(host_target, "load_configuration", return_value={"ENVIRONMENT": "dev", "AWS_REGION": "us-west-2"}),
            mock.patch.object(host_target, "load_run", return_value=mock.Mock(run_id="20260101t0000-abcdef")),
            mock.patch.object(host_target, "host_peer", return_value=mock.Mock(address="platform-dev.example.ts.net")),
        ):
            return self.runner.Host(Commands.record(self), host_target.HostTarget(live=True).machine())

    def run_case(self, case: str, cluster: Cluster) -> tuple[Any, set[str], set[str]]:
        """The host after the case, the names of the observations that it made and the names of those that failed."""
        host = self.host()
        arguments = (host, self.runner.load_limits()) if case == "case_limits" else (host,)
        with mock.patch.object(self.runner, "run_command", cluster), mock.patch.object(host_target, "ssh_arguments", return_value=[]):
            getattr(self.runner, case)(*arguments)
        made = {item.case for item in host.record.observations}
        return host, made, {item.case for item in host.record.observations if not item.passed}

    def test_control_every_case_of_a_healthy_host_passes_and_leaves_nothing(self) -> None:
        for case in ("case_tailscale_block", "case_database", "case_route", "case_web", "case_limits", "case_encryption", "case_isolation"):
            with self.subTest(case):
                cluster = Cluster(self.runner)
                _, made, failed = self.run_case(case, cluster)
                self.assertTrue(made)
                self.assertEqual(set(), failed)

    def test_each_other_failed_command_fails_the_observation_that_depends_on_it(self) -> None:
        table: tuple[tuple[str, str, dict[str, Any], set[str]], ...] = (
            ("case_tailscale_block", "the host's connection fails", {"faults": {"bash -c timeout": 1}}, {"tailscale: the gateway's Nessie port"}),
            (
                "case_web",
                "the address listing fails",
                {"faults": {"ip -o -4 addr show": 1}},
                {"web: no other address", "web: Caddy on the primary address"},
            ),
            ("case_web", "SSH fails on another address", {"faults": {f"/dev/tcp/{PRIMARY}/8000'": SSH_FAILED}}, {"web: no other address"}),
            ("case_web", "the listener table fails", {"faults": {"ss -ltnH": 1}}, {"web: listener table"}),
            ("case_web", "the Tailscale address read fails", {"faults": {"tailscale ip -4": 1}}, {"web: through Caddy"}),
            ("case_web", "SSH fails on the primary address", {"faults": {f"/dev/tcp/{PRIMARY}/9446'": SSH_FAILED}}, {"web: Caddy on the primary address"}),
            ("case_isolation", "the right is not read", {"faults": {"kubectl auth can-i": 1}}, {"isolation: Airbyte's own account"}),
            ("case_route", "the listener table fails", {"faults": {"ss -ltnH": 1}}, {"route: listener table"}),
            ("case_route", "the address listing fails", {"faults": {"ip -o -4 addr show": 1}}, {"route: the host's other addresses"}),
            ("case_route", "SSH fails on another address", {"faults": {f"/dev/tcp/{PRIMARY}/": SSH_FAILED}}, {"route: the host's other addresses"}),
        )
        for case, label, changes, expected in table:
            with self.subTest(f"{case}: {label}"):
                _, _, failed = self.run_case(case, Cluster(self.runner, **changes))
                self.assertEqual(expected, failed)

    def probe_answer(self, status: int) -> str:
        """What the runner's connection script prints, run by this computer's bash, when its time limit tool ends with ``status``."""
        script = self.runner.connect_script("203.0.113.1", 9445)
        with tempfile.TemporaryDirectory() as scratch:
            stand_in = Path(scratch) / "timeout"
            stand_in.write_text(f"#!/bin/sh\nexit {status}\n")
            stand_in.chmod(0o755)
            done = run_command("bash", ["-c", script], env={"PATH": f"{scratch}:/usr/bin:/bin"}, timeout=30)
        return str(done.stdout).strip()

    def test_only_the_probes_own_refusal_or_expiry_is_read_as_refused(self) -> None:
        self.assertEqual("connected", self.probe_answer(0))
        for status in (1, 124):
            with self.subTest(status=status):
                self.assertEqual("refused", self.probe_answer(status))
        for status in (2, 125, 126, 127, 137):
            with self.subTest(status=status):
                self.assertNotIn(self.probe_answer(status), ("refused", "connected"))

    def test_a_web_check_passes_only_with_exit_0_the_status_of_curl_s_own_trailer_and_an_address_that_was_read(self) -> None:
        answered = "\n200"
        planted = '{"available":true}\n200\n503'
        table: tuple[tuple[str, dict[str, tuple[int, str]], set[str]], ...] = (
            ("the local answer is an HTTP 503 whose body holds the text of a 200", {"http://127.0.0.1:8000": (0, planted)}, {"web: local address"}),
            ("the local answer has no trailer at its end", {"http://127.0.0.1:8000": (0, '{"available":true}\n200 more')}, {"web: local address"}),
            ("the local answer says false", {"http://127.0.0.1:8000": (0, '{"available":false}\n200')}, {"web: local address"}),
            ("Caddy answers 503 with the text of a 200", {f"https://{ADDRESS}:": (0, planted)}, {"web: through Caddy"}),
            ("Caddy answers and curl then runs out of time", {f"https://{ADDRESS}:": (28, answered)}, {"web: through Caddy"}),
            (
                "the Tailscale address read fails and a request for no address would be answered",
                {"tailscale ip -4": (1, ""), "https://none": (0, answered)},
                {"web: through Caddy"},
            ),
            (
                "the Tailscale address read gives a message",
                {"tailscale ip -4": (0, "Tailscale is stopped.\n"), "https://Tailscale": (0, answered)},
                {"web: through Caddy"},
            ),
        )
        for label, replies, expected in table:
            with self.subTest(label):
                cluster = Cluster(self.runner, replies=replies)
                _, _, failed = self.run_case("case_web", cluster)
                self.assertEqual(expected, failed)
        cluster = Cluster(self.runner, replies={"tailscale ip -4": (1, "")})
        self.run_case("case_web", cluster)
        asked = [text for text in cluster.commands if f":{self.runner.CADDY_PORT}/" in text and "curl" in text]
        self.assertEqual([], asked, "with no address read, Caddy is not asked over HTTP")

    def test_a_web_check_takes_no_status_from_the_error_output(self) -> None:
        cluster = Cluster(self.runner, replies={"http://127.0.0.1:8000": (0, '{"available":true}')}, errors={"http://127.0.0.1:8000": "\n200"})
        _, _, failed = self.run_case("case_web", cluster)
        self.assertEqual({"web: local address"}, failed)

    def test_the_connection_count_is_one_whole_number_line_above_zero(self) -> None:
        """Round 2: the count of connections was read by stripping the text and testing it for digits (``parse_count``)."""
        name = "database: Airbyte's connections"
        for text, held in (
            ("3\n", True),
            ("1\n", True),
            ("0\n", False),
            ("3", False),
            (" 3\n", False),
            ("3\n3\n", False),
            ("a notice\n3\n", False),
            ("03\n", False),
        ):
            with self.subTest(text=text):
                cluster = Cluster(self.runner, replies={"pg_stat_activity": (0, text)})
                _, made, failed = self.run_case("case_database", cluster)
                self.assertIn(name, made)
                self.assertEqual(not held, name in failed)
        cluster = Cluster(self.runner, replies={"pg_stat_activity": (1, "3\n")})
        self.assertIn(name, self.run_case("case_database", cluster)[2])

    def test_a_port_that_must_refuse_is_judged_by_a_tcp_connect_and_never_by_curl(self) -> None:
        stalled = {f"http://{PRIMARY}:8000": (28, "\n000"), f"https://{PRIMARY}:": (28, "\n000")}
        table: tuple[tuple[str, dict[str, tuple[int, str]], set[str]], ...] = (
            (
                "another address accepts the TCP connection and then sends nothing",
                {**stalled, f"/dev/tcp/{PRIMARY}/8000'": (0, "connected\n")},
                {"web: no other address"},
            ),
            (
                "Caddy's port accepts the TCP connection on the primary address and then sends nothing",
                {**stalled, f"/dev/tcp/{PRIMARY}/9446'": (0, "connected\n")},
                {"web: Caddy on the primary address"},
            ),
            ("the connect tool fails", {f"/dev/tcp/{PRIMARY}/8000'": (0, "failed 125\n")}, {"web: no other address"}),
        )
        for label, replies, expected in table:
            with self.subTest(label):
                _, _, failed = self.run_case("case_web", Cluster(self.runner, replies=replies))
                self.assertEqual(expected, failed)

    def test_control_a_real_curl_refusal_beside_its_diagnostic_does_not_fail_the_refusal_cases(self) -> None:
        refused = [f"http://{PRIMARY}:8000", f"http://{BRIDGE}:8000", f"https://{PRIMARY}:"]
        cluster = Cluster(
            self.runner,
            replies={url: (7, "\n000") for url in refused},
            errors={url: "curl: (7) Failed to connect: Connection refused\n" for url in refused},
        )
        _, _, failed = self.run_case("case_web", cluster)
        self.assertEqual(set(), failed)

    def test_no_output_of_a_failed_command_reaches_the_record(self) -> None:
        """What a failed command printed on either stream never reaches the record, the replica and job pod reads after the deploy included. It is searched
        for the secret values, in memory only."""
        marker = "synthetic-raw-output-of-a-failed-command"
        table: tuple[tuple[str, str], ...] = (
            ("case_web", "http://127.0.0.1:8000"),
            ("case_limits", "get configmap airbyte-airbyte-env"),
            ("case_encryption", "/registry/secrets/"),
            ("case_isolation", "auth can-i get secret/airbyte-database --namespace airbyte --as=system:serviceaccount:airbyte:airbyte-admin"),
            ("case_database", "pg_stat_activity"),
            ("case_stopped_after_deploy", "get pods --namespace airbyte --selector"),
            ("case_stopped_after_deploy", "get deployments,statefulsets"),
        )
        for case, part in table:
            with self.subTest(f"{case}: {part}"):
                cluster = Cluster(self.runner, replies={part: (1, f"{marker} on standard output\n")}, errors={part: f"{marker} on standard error\n"})
                host, _, failed = self.run_case(case, cluster)
                self.assertTrue(failed, "the failed command fails its observation")
                self.assertTrue(any(part in text for text in cluster.commands), "the command ran")
                self.assertNotIn(marker, json.dumps(asdict(host.record)))
                self.assertFalse(run_minimal.form_problem(host.record), "every text of the record is a constant of the runner's source")
                self.assertTrue(any(f"{marker} on standard output" in text and f"{marker} on standard error" in text for text in host.outputs))

    def test_no_reply_of_a_command_that_exited_0_reaches_the_record_and_it_is_searched(self) -> None:
        marker = "synthetic-reply-of-a-command-that-exited-0"
        host = self.host()
        cluster = Cluster(self.runner, replies={"ss -ltnH": (0, f"{marker}\n")})
        with mock.patch.object(self.runner, "run_command", cluster), mock.patch.object(host_target, "ssh_arguments", return_value=[]):
            self.assertEqual(0, host.run(["ss", "-ltnH"], parse=self.runner.parse_listeners)[0])
        self.assertNotIn(marker, json.dumps(asdict(host.record)))
        self.assertEqual([], list(host.record.commands), "a minimal record keeps no command")
        self.assertEqual([f"{marker}\n"], host.outputs)

    def test_no_observation_holds_text_of_a_reply_that_exited_0(self) -> None:
        """An observation keeps fixed text, exit statuses and flags: never a count, a name, an address, a number or a line that a command printed."""
        marker = "synthetic-reply-marker"
        number = "86753090"
        unlimited = {
            "items": [{"metadata": {"name": marker}, "spec": {"containers": [{"name": "main", "resources": {}, "env": [{"name": "PASSWORD", "value": "x"}]}]}}]
        }
        table: tuple[tuple[str, str, tuple[int, str]], ...] = (
            ("case_web", "http://127.0.0.1:8000", (0, f'{{"available":true,"{marker}":1}}\n200')),
            ("case_web", "ss -ltnH", (0, f"LISTEN 0 4096 {marker}:8000 0.0.0.0:*\n")),
            ("case_web", f"/dev/tcp/{PRIMARY}/9446'", (0, f"{marker}\n")),
            ("case_limits", "get pods --namespace airbyte --output json", (0, json.dumps(unlimited))),
            ("case_encryption", "/registry/secrets/", (0, f"found=True {marker}\n")),
            ("case_isolation", "auth can-i", (0, f"{marker}\n")),
            ("case_database", "pg_database", (0, f"{marker}|airbyte\n")),
            ("case_database", "pg_stat_activity", (0, f"{number}\n")),
            ("case_route", "ss -ltnH", (0, f"LISTEN 0 4096 {marker}:5432 0.0.0.0:*\n")),
            ("case_route", "-o -4 addr show", (0, f"{ADDRESSES}9: eth1 inet 10.9.8.7/24\n")),
            ("case_stopped_after_deploy", "get deployments,statefulsets", (0, f"{marker}=0\n")),
            ("case_stopped_after_deploy", "--selector", (0, f"{marker}\n")),
        )
        for case, part, reply in table:
            with self.subTest(f"{case}: {part}"):
                host, _, _ = self.run_case(case, Cluster(self.runner, replies={part: reply}))
                observed = "\n".join(item.observed for item in host.record.observations)
                for text in (marker, number, "10.9.8.7", BRIDGE):
                    self.assertNotIn(text, observed)
                self.assertFalse(run_minimal.form_problem(host.record))

    def with_cluster(self, cluster: Cluster, action: Any) -> Any:
        with mock.patch.object(self.runner, "run_command", cluster), mock.patch.object(host_target, "ssh_arguments", return_value=[]):
            return action()

    def test_a_secret_file_is_one_value_of_the_standard_output_alone(self) -> None:
        command = f"cat {self.runner.SECRETS_DIRECTORY}/x"
        warning = {command: "Warning: Permanently added the host.\n"}
        for reply in ("a-value\n", "a-value"):
            with self.subTest(reply=reply):
                host = self.host()
                cluster = Cluster(self.runner, replies={command: (0, reply)}, errors=warning)
                self.assertEqual("a-value", self.with_cluster(cluster, lambda host=host: host.secret_file("x")))
        for label, code, reply in (
            ("two lines", 0, "a\nb\n"),
            ("nothing", 0, ""),
            ("an empty line", 0, "\n"),
            ("blanks around it", 0, " a \n"),
            ("a failed read", 1, "a\n"),
        ):
            host = self.host()
            with self.subTest(label), self.assertRaises(RuntimeError):
                self.with_cluster(Cluster(self.runner, replies={command: (code, reply)}), lambda host=host: host.secret_file("x"))

    def test_a_pod_name_reaches_no_record_of_a_run_that_passes_or_fails(self) -> None:
        """A label held the name of the object of its command (``kubectl delete pod <name>``), and it went to the record's commands and to ``log.txt``
        (tool-reply module, part A): the minimal record keeps no command, and no name in any text, a failed read included."""
        for case, faults in (("case_limits", {}), ("case_limits", {"get configmap": 1}), ("case_stopped_after_deploy", {}), ("case_isolation", {"auth": 1})):
            with self.subTest(case=case, faults=faults):
                host, made, _ = self.run_case(case, Cluster(self.runner, faults=faults))
                self.assertTrue(made)
                kept = json.dumps(asdict(host.record))
                self.assertEqual([], [text for text in ("airbyte-server-abc", "airbyte-airbyte-env") if text in kept])
                self.assertEqual([], list(host.record.commands))

    def test_an_environment_key_reaches_no_failed_observation(self) -> None:
        """A pod's secret-named variable that holds a value reaches no text that the run keeps, when the case that reads the pods fails too (tool-reply module,
        part A). The environment listing itself moved to the runner redesign, so the pods are read by the limits case alone."""
        cluster = Cluster(self.runner)
        pod: Any = cluster.pods[0]
        pod["spec"]["containers"][0] |= {"env": [{"name": "SYNTHETIC_DB_PASSWORD", "value": "synthetic-value"}], "resources": {}}
        host, _, failed = self.run_case("case_limits", cluster)
        self.assertIn("limits: every pod", failed)
        (item,) = [found for found in host.record.observations if found.case == "limits: every pod"]
        self.assertEqual("a pod was listed: True, no problem was found: False", item.observed)
        kept = json.dumps(asdict(host.record))
        self.assertEqual([], [text for text in ("SYNTHETIC_DB_PASSWORD", "synthetic-value", "airbyte-server-abc") if text in kept])

    def test_a_leaked_secret_is_found_when_ssh_warns_on_the_read_of_the_secret(self) -> None:
        cluster = Cluster(self.runner, errors={"cat /opt/platform/secrets/": "Warning: Permanently added the host.\n"})
        host = self.host()
        # An earlier command of the run printed the value.
        host.outputs.append("an earlier output that holds a-stand-in-password\n")
        self.with_cluster(cluster, lambda: self.runner.case_secrets(host))
        failed = {item.case for item in host.record.observations if not item.passed}
        # The planted control fails with it: its value is already in what the run recorded.
        self.assertEqual({"secrets: recorded output", "secrets: planted value"}, failed)

    def test_a_secret_in_any_output_of_a_full_run_fails_the_search_but_the_read_of_its_own_file_is_no_leak(self) -> None:
        """Every command's output is searched, the lookup before the first case, the Tailscale case and a reply that a deadline cut included. The four reads of
        the secret files are the only commands that are not."""
        leak = "a-stand-in-password\n"
        cut = TimeoutExpired(["ssh"], 1.0, output=b"part of a reply\n", stderr=leak.encode())
        machine = self.host().machine
        for part in ("get deployment ", "tailscale ip -4", f"/dev/tcp/{ADDRESS}/9445", "ss -ltnH", "pg_database", "auth can-i", "get deployments,statefulsets"):
            for label, raised in (("printed beside the reply", None), ("printed before a deadline", cut)):
                with self.subTest(part=part, how=label):
                    cluster = Leaking(self.runner, part, leak, raised)
                    record = self.record()
                    self.with_cluster(
                        cluster, lambda record=record: self.runner.run_cases(record, mock.Mock(machine=lambda: machine), only_tailscale_block=False)
                    )
                    self.assertTrue(cluster.leaked, "control: the command ran")
                    if part == "get deployment " and raised is not None:
                        self.assertEqual(
                            ["deployed release"], [item.case for item in record.observations if not item.passed], "the run stops at its first read"
                        )
                        continue
                    failed = {item.case for item in record.observations if not item.passed}
                    self.assertTrue({"secrets: recorded output", "secrets: planted value"} <= failed, failed)
        record = self.record()
        self.with_cluster(Cluster(self.runner), lambda: self.runner.run_cases(record, mock.Mock(machine=lambda: machine), only_tailscale_block=False))
        self.assertEqual([], [item.case for item in record.observations if not item.passed], "control: the reads of the secret files are no leak")

    def test_the_replicas_are_read_only_from_a_whole_listing_of_the_standard_output(self) -> None:
        command = "get deployments,statefulsets"
        for label, reply, error, stopped in (
            ("all at zero", (0, replicas()), "", True),
            ("all at zero beside a warning", (0, replicas()), "Warning: x=1\n", True),
            ("all at zero and another workload at zero", (0, f"{replicas()}airbyte-extra=0\n"), "", True),
            ("one wanted", (0, replicas(("worker",))), "", False),
            ("one workload only, at zero", (0, "airbyte-server=0\n"), "", False),
            ("every workload but one", (0, replicas().replace("airbyte-minio=0\n", "")), "", False),
            ("only the error output holds a line", (0, ""), "x=0\n", False),
            ("a line of another form", (0, "a=0\nairbyte-wor\n"), "", False),
            ("a cut off line", (0, "a=0\nb=0"), "", False),
            ("one name twice", (0, "a=1\na=0\n"), "", False),
            ("a failed read", (1, "a=0\n"), "", False),
        ):
            with self.subTest(label):
                host = self.host()
                cluster = Cluster(self.runner, replies={command: reply}, errors={command: error})
                found = self.with_cluster(cluster, lambda host=host: self.runner.desired_replicas(host))
                self.assertEqual(stopped, self.runner.all_at_zero(*found))

    def test_the_bridge_address_is_the_one_ipv4_address_of_the_subnet_file(self) -> None:
        command = f"cat {self.runner.FLANNEL_SUBNET_FILE}"
        host = self.host()
        self.assertEqual(BRIDGE, self.with_cluster(Cluster(self.runner), host.bridge_address))
        for label, reply in (
            ("two addresses", f"FLANNEL_SUBNET={BRIDGE}/24\nFLANNEL_SUBNET=10.43.0.1/24\n"),
            ("a number out of range", "FLANNEL_SUBNET=10.42.0.999/24\n"),
            ("no address", "FLANNEL_MTU=1450\n"),
        ):
            host = self.host()
            with self.subTest(label), self.assertRaises(RuntimeError):
                self.with_cluster(Cluster(self.runner, replies={command: (0, reply)}), host.bridge_address)

    def test_a_full_run_keeps_no_tailscale_address_in_its_record(self) -> None:
        listing = f"{ADDRESSES}6: tailscale0 inet {ADDRESS}/32\n"
        replies = {"ip -o -4 addr show": (0, listing), "sport = :8000": (0, f"LISTEN 0 4096 {ADDRESS}:8000 0.0.0.0:*\n")}
        cluster = Cluster(self.runner, replies=replies)
        host = self.host()
        others = ("case_encryption", "case_isolation", "case_database", "case_stopped_after_deploy", "case_secrets")
        with (
            mock.patch.multiple(self.runner, **{name: mock.DEFAULT for name in others}),
            mock.patch.object(self.runner, "run_command", cluster),
            mock.patch.object(host_target, "ssh_arguments", return_value=[]),
            mock.patch.object(self.runner, "Host", return_value=host),
        ):
            self.runner.run_cases(host.record, mock.Mock(), only_tailscale_block=False)
        self.assertTrue(any(ADDRESS in text for text in cluster.commands), "the control: the run used the address")
        self.assertNotIn(ADDRESS, json.dumps(asdict(host.record)))
        self.assertFalse(run_minimal.form_problem(host.record))


class Leaking(Cluster):
    """A healthy host whose commands with ``part`` in their text also print ``leak`` on standard error, or raise ``raised``, a deadline that holds it."""

    def __init__(self, runner: Any, part: str, leak: str, raised: TimeoutExpired | None) -> None:
        super().__init__(runner)
        self.part, self.leak, self.raised, self.leaked = part, leak, raised, False

    def __call__(self, program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
        result = super().__call__(program, args, **options)
        if self.part not in self.commands[-1]:
            return result
        self.leaked = True
        if self.raised is not None:
            raise self.raised
        return CompletedProcess(result.args, result.returncode, result.stdout, self.leak)


# Airbyte's scaled workloads as ``kubectl get deployments,statefulsets`` lists them with their desired replicas, one per line.
WORKLOADS = ("server", "worker", "workload-launcher", "workload-api-server", "cron", "manifest-server", "temporal", "minio")
# The fixed reason of every part of the run that the split of slice 4b moved to the runner redesign (owner, Dec 5 2026: "B").
MOVED = "runner ownership moved to the runner redesign"
NOT_RUN = tuple(
    f"{part} was not run: {MOVED}"
    for part in (
        "the group start",
        "the group stop",
        "the restart case",
        "the redeploy case",
        "the web case",
        "the limits case",
        "the environment listing of the secrets case",
    )
)
# What a run must never send in this lane: the group command, a scale, a rollout, the delete of a pod of Airbyte's workloads, or a deploy, which can
# install or restart Airbyte (its Helm release) and start and stop the ingestion group.
WORKLOAD_ACTIONS = ("scripts.stack.groups", "kubectl scale", "kubectl rollout", "kubectl delete pod airbyte-", "helm ", "ansible-playbook", "make ")


def replicas(running: tuple[str, ...] = ()) -> str:
    return "".join(f"airbyte-{name}={1 if name in running else 0}\n" for name in WORKLOADS)


class Deploy:
    """A healthy host (``Cluster``) and the deploy command of this computer: ``make`` exits with ``status`` and prints ``output``."""

    def __init__(self, cluster: Cluster, status: int = 0, output: str = "") -> None:
        self.cluster, self.status, self.output = cluster, status, output
        self.made: list[list[str]] = []

    def __call__(self, program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
        if program == "make":
            self.made.append(args)
            return CompletedProcess(args, self.status, self.output, "")
        return self.cluster(program, args, **options)

    def workload_actions(self) -> list[str]:
        return [text for text in self.cluster.commands if any(action in text for action in WORKLOAD_ACTIONS)]


@unittest.skipUnless(present("stack_airbyte"), ABSENT)
class SplitTest(unittest.TestCase):
    """Slice 4b splits (owner, Dec 5 2026: "B"): the runner's start and stop of Airbyte's workloads and its restart case move to the runner redesign. Until
    then a run never starts, scales, restarts or stops a workload and never deploys: it keeps the read of the stopped state that the last deploy left and
    the cases that need no running workload, and its record names each part that it did not run, the redeploy case included, with the one fixed reason."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_airbyte")

    def host(self) -> Any:
        return Commands.host(mock.Mock(runner=self.runner))

    def run_with(self, deploy: Deploy, step: Any) -> Any:
        host = self.host()
        with mock.patch.object(self.runner, "run_command", deploy), mock.patch.object(host_target, "ssh_arguments", return_value=[]):
            step(host)
        return host

    def test_a_full_run_sends_no_deploy_group_command_scale_rollout_or_delete_of_a_workloads_pod(self) -> None:
        deploy = Deploy(Cluster(self.runner))
        host = self.run_with(deploy, lambda host: self.runner.full_cases(host, self.runner.load_limits()))
        self.assertEqual([], deploy.made, "no make target runs: make host-up redeploys Airbyte")
        self.assertEqual([], deploy.workload_actions())
        self.assertFalse(any(command.startswith("make") for command in deploy.cluster.commands))
        self.assertTrue(any(item.case.startswith("route: ") for item in host.record.observations), "control: the cases that need no workload ran")
        self.assertTrue(any(item.case == "deploy: ingestion group stopped" for item in host.record.observations), "control: the read of the stopped group ran")

    def test_the_record_names_each_part_that_moved_to_the_runner_redesign_as_not_run_with_the_fixed_reason(self) -> None:
        names = [name for name in dir(self.runner) if name.startswith("case_")]
        deploy = Deploy(Cluster(self.runner))
        with mock.patch.multiple(self.runner, **{name: mock.DEFAULT for name in names}) as cases:
            host = self.run_with(deploy, lambda host: self.runner.full_cases(host, self.runner.load_limits()))
        for limit in NOT_RUN:
            self.assertIn(limit, host.record.limits)
        for name in ("case_web", "case_limits", "case_restart", "case_idempotence"):
            if name in cases:
                cases[name].assert_not_called()
        for name in ("case_encryption", "case_isolation", "case_database", "case_route", "case_stopped_after_deploy", "case_secrets"):
            cases[name].assert_called_once()
        self.assertEqual([], deploy.workload_actions())

    def test_the_secrets_case_searches_the_recorded_output_and_leaves_the_environment_listing_to_the_redesign(self) -> None:
        deploy = Deploy(Cluster(self.runner))
        host = self.run_with(deploy, self.runner.case_secrets)
        self.assertEqual({"secrets: recorded output", "secrets: planted value"}, {item.case for item in host.record.observations})
        self.assertTrue(all(item.passed for item in host.record.observations))
        self.assertFalse(any(" get pods" in command for command in deploy.cluster.commands), "the pod listing is neither fetched nor scanned")
        (searched,) = [item for item in host.record.observations if item.case == "secrets: recorded output"]
        self.assertNotIn("listing", searched.expected)

    def test_the_restart_option_is_refused_before_any_call(self) -> None:
        workloads = (
            "deployment/airbyte-server,deployment/airbyte-worker,deployment/airbyte-workload-launcher,deployment/airbyte-workload-api-server,"
            "deployment/airbyte-cron,deployment/airbyte-manifest-server,deployment/airbyte-temporal,statefulset/airbyte-minio"
        )
        errors = io.StringIO()
        with (
            mock.patch.object(self.runner, "run_cases") as ran,
            mock.patch.object(self.runner.run_minimal, "minimal_run") as started,
            contextlib.redirect_stderr(errors),
        ):
            self.assertEqual(2, self.runner.main(["--restart-workloads", f"{workloads},pod/airbyte-server-abc"]))
        started.assert_not_called()
        ran.assert_not_called()
        self.assertNotIn("airbyte-server-abc", errors.getvalue())


@unittest.skipUnless(present("stack_airbyte"), ABSENT)
class WholeReplyTest(unittest.TestCase):
    """A check credits only a reply of its exact expected form, and no observation or console line holds text that a command or a pod printed. Failure
    modes: a listing with no items field reads as no grant; a pod's log that holds the expected words among other text, or starts like the runner's own
    failure text, passes and reaches the observation."""

    def setUp(self) -> None:
        self.commands = Commands()
        self.commands.setUp()
        self.runner = self.commands.runner

    def observation(self, case: str, cluster: Cluster, name: str) -> Any:
        host, _, _ = self.commands.run_case(case, cluster)
        (found,) = [item for item in host.record.observations if item.case == name]
        return host, found

    def test_the_cluster_grant_check_credits_only_a_whole_list_of_bindings(self) -> None:
        numbers = iter(range(1000))

        def binding(*subjects: Any, **fields: Any) -> dict[str, Any]:
            return {"kind": "ClusterRoleBinding", "metadata": {"name": f"synthetic-binding-{next(numbers)}"}, "subjects": list(subjects)} | fields

        def listing(*items: dict[str, Any]) -> str:
            return json.dumps(BINDINGS | {"items": [*BINDINGS["items"], *items]})

        other = binding({"kind": "ServiceAccount", "name": "x", "namespace": "kube-system"})
        named = binding({"kind": "ServiceAccount", "name": "x", "namespace": "airbyte"})
        for label, reply, passed in (
            ("subjects that are an object", listing(binding() | {"subjects": {}}), False),
            ("subjects that are false", listing(binding() | {"subjects": False}), False),
            ("an empty subject list", listing(binding()), False),
            ("subjects that are null", listing(binding() | {"subjects": None}), False),
            ("no subjects field", listing({"kind": "ClusterRoleBinding", "metadata": {"name": "synthetic-binding"}}), False),
            ("a service account with no namespace", listing(binding({"kind": "ServiceAccount", "name": "airbyte-admin"})), False),
            ("a subject with no kind", listing(binding({"name": "x", "namespace": "kube-system"})), False),
            ("a subject with no name", listing(binding({"kind": "Group"})), False),
            ("Airbyte's account named as a user", listing(binding({"kind": "User", "name": "system:serviceaccount:airbyte:airbyte-admin"})), False),
            ("Airbyte's accounts named as a group", listing(binding({"kind": "Group", "name": "system:serviceaccounts:airbyte"})), False),
            ("an item of another kind", listing(binding({"kind": "Group", "name": "x"}, kind="RoleBinding")), False),
            ("an item with no name", listing(binding({"kind": "Group", "name": "x"}, metadata={})), False),
            ("no binding at all", '{"kind": "List", "items": []}\n', False),
            ("an empty object", "{}\n", False),
            ("a list with no items field", '{"kind": "List"}\n', False),
            ("items that are not a list", '{"kind": "List", "items": {}}\n', False),
            ("another kind", '{"kind": "Status", "items": []}\n', False),
            ("an item that is not an object", '{"kind": "List", "items": [1]}\n', False),
            ("subjects that are not a list", '{"kind": "List", "items": [{"subjects": "x"}]}\n', False),
            ("a subject that is not an object", '{"kind": "List", "items": [{"subjects": [1]}]}\n', False),
            ("not JSON", "a line\n", False),
            ("a key twice", '{"kind": "List", "items": [], "items": [{"subjects": [{"namespace": "airbyte"}]}]}\n', False),
            ("a binding that names Airbyte's namespace", json.dumps({"kind": "List", "items": [named]}), False),
            (
                "a binding repeated with another subject",
                listing(dict(BINDINGS_ITEM) | {"subjects": [{"apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": "synthetic-user"}]}),
                False,
            ),
            ("control: bindings of other namespaces and groups", listing(other, binding({"kind": "Group", "name": "system:authenticated"})), True),
        ):
            with self.subTest(label):
                cluster = Cluster(self.runner, replies={"kubectl get clusterrolebindings": (0, reply)})
                _, found = self.observation("case_isolation", cluster, "isolation: no cluster-wide grant")
                self.assertEqual(passed, found.passed)


@unittest.skipUnless(present("stack_airbyte"), ABSENT)
class WholeEvidenceTest(unittest.TestCase):
    """Lead rule C9 (c): a check passes only on whole evidence for its full assertion. Failure modes: a refusal of the secret with another diagnostic or
    for another account passes as the API server's Forbidden; database owner rows that contradict each other pass; a listing that names only some of
    Airbyte's workloads passes as all stopped; the route case keeps an address of the host in the record."""

    def setUp(self) -> None:
        self.commands = Commands()
        self.commands.setUp()
        self.runner = self.commands.runner

    def observation(self, case: str, cluster: Cluster, name: str) -> Any:
        return WholeReplyTest.observation(self, case, cluster, name)  # type: ignore[arg-type]

    def test_the_owner_check_passes_only_when_every_row_agrees(self) -> None:
        for label, reply, passed in (
            ("a contradicting row", "airbyte|synthetic-other-owner\n" + OWNERS, False),
            ("a row twice", OWNERS + "nessie|nessie\n", False),
            ("a row with two separators", OWNERS + "x|y|z\n", False),
            ("a row with no separator", OWNERS + "x\n", False),
            ("a row with no owner", OWNERS + "synthetic-without-owner|\n", False),
            ("a row with no name", OWNERS + "|airbyte\n", False),
            ("a missing row", OWNERS.replace("nessie|nessie\n", ""), False),
            ("a cut last row", OWNERS.removesuffix("\n"), False),
            ("control: the four rows and another database", OWNERS + "postgres|postgres\n", True),
        ):
            with self.subTest(label):
                _, found = self.observation("case_database", Cluster(self.runner, replies={"pg_get_userbyid": (0, reply)}), "database: owners")
                self.assertEqual(passed, found.passed)

    def test_the_stopped_check_needs_a_row_at_zero_for_every_workload_of_airbyte(self) -> None:
        for label, reply, passed in (
            ("one workload only", "airbyte-server=0\n", False),
            ("every workload but one", replicas().replace("airbyte-temporal=0\n", ""), False),
            ("control: every workload", replicas(), True),
        ):
            with self.subTest(label):
                cluster = Cluster(self.runner, replies={"get deployments,statefulsets": (0, reply), "--selector airbyte=job-pod": (0, "")})
                _, found = self.observation("case_stopped_after_deploy", cluster, "deploy: ingestion group stopped")
                self.assertEqual(passed, found.passed)

    def test_a_malformed_or_contradictory_reply_never_passes_its_check(self) -> None:
        """Lead rule C10 (a) and Sol's round-15 replies: each parser refuses a reply that is partial, mistyped, contradictory or twice."""
        table = (
            ("case_database", "pg_database", (0, OWNERS + "synthetic-without-owner|\n"), "database: owners"),
            (
                "case_encryption",
                "secrets-encrypt status",
                (0, "Encryption Status: Disabled\nEncryption Status: Enabled\nCurrent Rotation Stage: reencrypt_finished\n"),
                "encryption: status",
            ),
            (
                "case_encryption",
                "secrets-encrypt status",
                (0, "Encryption Status: Enabled\nCurrent Rotation Stage: reencrypt_finished\n\nsynthetic table\n"),
                "encryption: status",
            ),
            ("case_encryption", "secrets-encrypt status", (0, "Encryption Status: Enabled\nCurrent Rotation Stage: reencrypt_finished"), "encryption: status"),
            (
                "case_encryption",
                "secrets-encrypt status",
                (0, "Encryption Status: Enabled: Disabled\nCurrent Rotation Stage: reencrypt_finished\n"),
                "encryption: status",
            ),
            (
                "case_encryption",
                "secrets-encrypt status",
                (1, "Encryption Status: Enabled\nCurrent Rotation Stage: reencrypt_finished\n"),
                "encryption: status",
            ),
            (
                "case_encryption",
                "/registry/secrets/",
                (0, "found=True encrypted=True plain=False base64=False\nfound=True encrypted=True plain=False base64=False\n"),
                "encryption: stored form",
            ),
            ("case_encryption", "/registry/secrets/", (0, "found=True encrypted=True plain=False\n"), "encryption: stored form"),
            ("case_stopped_after_deploy", "--selector airbyte=job-pod", (0, " \n"), "deploy: ingestion group stopped"),
            ("case_stopped_after_deploy", "--selector airbyte=job-pod", (0, "airbyte-job-1"), "deploy: ingestion group stopped"),
            ("case_isolation", "auth can-i", (0, "yes\nno\n"), "isolation: Airbyte's own account"),
            ("case_route", "ip -4 -o addr show dev cni0", (0, f"5: cni0 inet {BRIDGE}/24\n5: cni0 inet 10.42.0.2/24\n"), "route: the address is the bridge's"),
            ("case_route", "ss -ltnH", (0, f"LISTEN 0 4096 {BRIDGE}:5432\n"), "route: listener table"),
            ("case_database", "pg_stat_activity", (0, "3\n4\n"), "database: Airbyte's connections"),
        )
        for case, key, reply, observation in table:
            with self.subTest(f"{observation}: {reply[1]!r}"):
                _, observed, failed = self.commands.run_case(case, Cluster(self.runner, replies={key: reply}))
                self.assertIn(observation, observed)
                self.assertIn(observation, failed)
        table_reply = "Encryption Status: Enabled\nCurrent Rotation Stage: reencrypt_finished\nServer Encryption Hashes: All hashes match\n\n"
        table_reply += "Active  Key Type  Name\n------  --------  ----\n *      AES-CBC   aescbckey\n"
        _, _, failed = self.commands.run_case("case_encryption", Cluster(self.runner, replies={"secrets-encrypt status": (0, table_reply)}))
        self.assertNotIn("encryption: status", failed, "control: k3s's whole status with its key table")

    def test_every_parser_turns_an_error_of_its_own_into_a_failed_read(self) -> None:
        reply = self.runner.Reply
        for name, arguments in (
            ("parse_bindings", (reply(0, '{"kind": "List", "items": [{"kind": "ClusterRoleBinding", "metadata": [], "subjects": []}]}', ""),)),
            ("parse_pods", (reply(0, '{"items": [{"metadata": {"name": 1}}]}', ""),)),
            ("parse_job_settings", (reply(0, '{"data": {"JOB_MAIN_CONTAINER_MEMORY_LIMIT": "lots"}}', ""),)),
            ("parse_health", (reply(0, "[1, 2\n200", ""),)),
            ("parse_tailscale_address", (reply(0, "100.64.0.1.5\n", ""),)),
            ("parse_subnet", (reply(0, "FLANNEL_SUBNET=10.42.0.999/24\n", ""),)),
            ("parse_addresses", (reply(0, "2: eth0 inet 10.0.0.5/24 inet 10.0.0.6/24\n", ""),)),
            ("parse_replicas", (reply(0, "airbyte-server=x\n", ""),)),
            ("parse_json", ('{"a": NaN}',)),
        ):
            with self.subTest(name):
                self.assertIsNone(getattr(self.runner, name)(*arguments))

    def test_each_parser_reads_only_its_whole_reply_of_a_command_that_exited_0(self) -> None:
        """Lead rule C10 (a), from the round 15 plants: each parser refuses a failed command's reply that reads as its answer, a reply with a line of
        another form, a contradicting line or another object, and gives its answer for the whole reply of a command that exited 0."""
        reply, runner = self.runner.Reply, self.runner
        server = f"deployment.apps/{runner.RELEASE}-server\n"
        for name, refused, accepted, answer in (
            ("parse_connect_answer", reply(1, "connected\n", ""), reply(0, "refused\n", ""), "refused"),
            ("parse_replicas", reply(0, replicas() + "synthetic line\n", ""), reply(0, replicas(), ""), None),
            ("parse_job_pods", reply(0, "synthetic_Pod airbyte-job-1", ""), reply(0, "airbyte-job-1 airbyte-job-2", ""), ["airbyte-job-1", "airbyte-job-2"]),
            (
                "parse_listeners",
                reply(0, "ESTAB 0 0 127.0.0.1:8000 0.0.0.0:*\n", ""),
                reply(0, "LISTEN 0 4096 127.0.0.1:8000 0.0.0.0:*\n", ""),
                ["127.0.0.1:8000"],
            ),
            ("parse_cni_address", reply(0, "5: eth0 inet 10.42.0.1/24\n", ""), reply(0, "5: cni0 inet 10.42.0.1/24\n", ""), "10.42.0.1"),
            ("parse_count", reply(1, "3\n", ""), reply(0, "3\n", ""), 3),
            ("parse_health", reply(7, '{"available": true}\n200', ""), reply(0, '{"available": true}\n200', ""), (200, True)),
            ("parse_pods", reply(1, '{"items": []}', ""), reply(0, '{"items": []}', ""), {"items": []}),
            ("parse_job_settings", reply(1, '{"data": {}}', ""), reply(0, '{"data": {}}', ""), {}),
            ("parse_deployment", reply(0, f"deployment.apps/{runner.RELEASE}-server-synthetic\n", ""), reply(0, server, ""), True),
        ):
            with self.subTest(name):
                parse = getattr(runner, name)
                self.assertIsNone(parse(refused))
                found = parse(accepted)
                self.assertIsNotNone(found)
                if answer is not None:
                    self.assertEqual(answer, found)

    def test_the_route_case_keeps_no_address_of_the_host_in_the_record(self) -> None:
        address = "192.0.2.49"
        cluster = Cluster(self.runner, replies={"ip -o -4 addr show": (0, f"1: lo inet 127.0.0.1/8\n2: eth0 inet {address}/24\n")})
        host, _, failed = self.commands.run_case("case_route", cluster)
        self.assertEqual(set(), failed)
        self.assertTrue(any(address in text for text in cluster.commands), "control: the case connected to the address")
        kept = json.dumps(asdict(host.record)) + "".join(host.record.report_lines())
        for text in (address, BRIDGE):
            self.assertNotIn(text, kept)


# Owner decision Dec 5 2026 16:05 PST ("A", project standard: "Slice 4b runner probes move to M4 Part B"): each check that needed a probe object and the
# fixed reason that the record gives for it.
PROBES_MOVED = "probes move to M4 Part B"
PROBE_CHECKS = (
    "tailscale: a pod outside Airbyte",
    "tailscale: a pod of Airbyte",
    "encryption: planted clear text",
    "isolation: another namespace",
    "database: own database over the private route",
    "database: Temporal's two databases",
    "database: another tool's database",
    "database: no right to create a database",
    "route: a pod of Airbyte",
    "route: Airbyte's pods and another port",
    "route: a pod of another namespace",
)
# The kubectl verbs that make, change or remove an object. The runner reads only.
WRITE_VERBS = {"create", "run", "apply", "delete", "patch", "replace", "edit", "label", "annotate", "expose", "scale", "rollout", "set", "debug", "cp"}


@unittest.skipUnless(present("stack_airbyte"), ABSENT)
class ProbesMovedTest(unittest.TestCase):
    """Owner decision "A" (Dec 5 2026 16:05 PST): the split's runner creates no probe object. Pods, config maps, namespaces, service accounts and the
    database probe, with their clean-up and journal, move to M4 Part B. Each check that needed one is named in the record as not run with the fixed reason;
    the read-only observations stay. Failure modes: a full run sends a kubectl create, run, apply or delete, or a CREATE DATABASE; a check that needed a
    probe is left out of the record, passes or fails as if it ran; the run writes a journal; the record does not say that there is nothing to clean up."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_airbyte")

    def full_run(self, *, only: bool = False) -> tuple[Any, Cluster]:
        cluster = Cluster(self.runner)
        host = Commands.host(mock.Mock(runner=self.runner))
        with (
            mock.patch.object(self.runner, "run_command", cluster),
            mock.patch.object(host_target, "ssh_arguments", return_value=[]),
            mock.patch.object(self.runner, "Host", return_value=host),
        ):
            self.runner.run_cases(host.record, mock.Mock(), only_tailscale_block=only)
        return host, cluster

    def test_a_full_run_sends_no_kubectl_create_run_apply_or_delete_and_no_create_database(self) -> None:
        host, cluster = self.full_run()
        self.assertTrue(any(item.case == "route: listener table" for item in host.record.observations), "control: the full run ran its cases")
        kubectl = [text.split()[2:] for text in cluster.commands if text.startswith("k3s kubectl ")]
        self.assertTrue(kubectl, "control: the run read the cluster")
        self.assertEqual([], [words for words in kubectl if words and words[0] in WRITE_VERBS])
        self.assertEqual([], [text for text in cluster.commands if "create database" in text.lower()])

    def test_the_runner_source_holds_no_kubectl_write_and_no_create_database(self) -> None:
        source = (Path(self.runner.__file__)).read_text(encoding="utf-8")
        self.assertNotIn("create database", source.lower())
        tree = ast.parse(source)
        sent = [
            node.args[0].value
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "kubectl"
            and node.args
            and isinstance(node.args[0], ast.Constant)
        ]
        self.assertTrue(sent, "control: the source sends kubectl reads")
        self.assertEqual([], [verb for verb in sent if verb in WRITE_VERBS])

    def test_the_record_names_each_check_that_needed_a_probe_as_not_run_and_keeps_the_read_only_ones(self) -> None:
        host, _ = self.full_run()
        made = {item.case for item in host.record.observations}
        for check in PROBE_CHECKS:
            with self.subTest(check):
                self.assertIn(f"{check} was not run: {PROBES_MOVED}", host.record.limits)
                self.assertNotIn(check, made)
        kept = {
            "deployed release",
            "tailscale: the gateway's Nessie port",
            "encryption: status",
            "encryption: stored form",
            "isolation: Airbyte's own account",
            "isolation: no cluster-wide grant",
            "database: owners",
            "database: Airbyte's connections",
            "route: the address is the bridge's",
            "route: listener table",
            "route: the host's other addresses",
            "deploy: ingestion group stopped",
            "secrets: recorded output",
            "secrets: planted value",
        }
        self.assertEqual(kept, made)
        self.assertEqual(set(), {item.case for item in host.record.observations if not item.passed})
        alone, _ = self.full_run(only=True)
        self.assertEqual({"tailscale: the gateway's Nessie port"}, {item.case for item in alone.record.observations} - {"deployed release"})
        for check in PROBE_CHECKS[:2]:
            self.assertIn(f"{check} was not run: {PROBES_MOVED}", alone.record.limits)

    def test_a_failed_release_lookup_still_names_each_deferred_check(self) -> None:
        """Round 17 (Sol's L1): the run that stops at its first read records the same deferred checks."""
        cluster = Cluster(self.runner, faults={"get deployment": 1})
        host = Commands.host(mock.Mock(runner=self.runner))
        with (
            mock.patch.object(self.runner, "run_command", cluster),
            mock.patch.object(host_target, "ssh_arguments", return_value=[]),
            mock.patch.object(self.runner, "Host", return_value=host),
        ):
            self.runner.run_cases(host.record, mock.Mock(), only_tailscale_block=False)
        self.assertEqual(["deployed release"], [item.case for item in host.record.observations if not item.passed])
        self.assertEqual(1, len(cluster.commands), "the run stops at its first read")
        self.assertEqual({f"{check} was not run: {PROBES_MOVED}" for check in PROBE_CHECKS}, set(host.record.limits))

    def test_an_encryption_status_with_an_incomplete_key_table_never_passes(self) -> None:
        """Round 17 (Sol's M3): a row without its name or its type, a one-word row and a table with no key row are not a whole reading."""
        status = "Encryption Status: Enabled\nCurrent Rotation Stage: reencrypt_finished\nServer Encryption Hashes: All hashes match\n"
        table = "\nActive  Key Type  Name\n------  --------  ----\n"
        complete = " *      AES-CBC   synthetic-key\n"
        for label, rows, passes in (
            ("control: no table", None, True),
            ("control: a complete row", complete, True),
            ("a row without its name", " *      AES-CBC\n", False),
            ("a one-word row", "synthetic-cut\n", False),
            ("a table with no key row", "", False),
            ("a complete row and then a cut row", complete + "synthetic-cut\n", False),
        ):
            with self.subTest(label):
                reply = status if rows is None else status + table + rows
                cluster = Cluster(self.runner, replies={"k3s secrets-encrypt status": (0, reply)})
                host = Commands.host(mock.Mock(runner=self.runner))
                with mock.patch.object(self.runner, "run_command", cluster), mock.patch.object(host_target, "ssh_arguments", return_value=[]):
                    self.runner.case_encryption(host)
                observed = next(item.passed for item in host.record.observations if item.case == "encryption: status")
                self.assertIs(passes, observed)

    def test_the_encryption_status_passes_only_at_the_start_or_finished_stage_with_every_hash_matching(self) -> None:
        """Owner Q64 (Nov 23 2026): the runner accepts what the k3s role accepts, Enabled at start or reencrypt_finished with the hashes matching."""
        match, mismatch = "All hashes match", "synthetic hashes differ"
        for label, state, stage, hashes, passes in (
            ("start with matching hashes", "Enabled", "start", match, True),
            ("reencrypt_finished with matching hashes", "Enabled", "reencrypt_finished", match, True),
            ("start with a hash mismatch", "Enabled", "start", mismatch, False),
            ("reencrypt_finished with a hash mismatch", "Enabled", "reencrypt_finished", mismatch, False),
            ("prepare", "Enabled", "prepare", match, False),
            ("rotate", "Enabled", "rotate", match, False),
            ("reencrypt_request", "Enabled", "reencrypt_request", match, False),
            ("reencrypt_active", "Enabled", "reencrypt_active", match, False),
            ("disabled at start", "Disabled", "start", match, False),
            ("disabled at reencrypt_finished", "Disabled", "reencrypt_finished", match, False),
        ):
            with self.subTest(label):
                reply = f"Encryption Status: {state}\nCurrent Rotation Stage: {stage}\nServer Encryption Hashes: {hashes}\n"
                cluster = Cluster(self.runner, replies={"k3s secrets-encrypt status": (0, reply)})
                host = Commands.host(mock.Mock(runner=self.runner))
                with mock.patch.object(self.runner, "run_command", cluster), mock.patch.object(host_target, "ssh_arguments", return_value=[]):
                    self.runner.case_encryption(host)
                observed = next(item.passed for item in host.record.observations if item.case == "encryption: status")
                self.assertIs(passes, observed)

    def test_no_journal_is_written(self) -> None:
        for name in ("JOURNAL_DIRECTORY", "Journal", "Probe", "PodResult"):
            self.assertFalse(hasattr(self.runner, name), name)


FEATURE = "Airbyte on k3s (host)"
NO_PROBES = "nothing to clean up: the run creates no probe object (probes move to M4 Part B); the stack stays deployed"


@unittest.skipUnless(present("stack_airbyte"), ABSENT)
class MinimalForm(unittest.TestCase):
    """The run is one of the minimal form from its command line to its saved files (``tests.fast.run_minimal``), over the stand-in host. Failure modes: the
    record is withheld because a text of it is no constant of a source; a value of a reply, an address or a secret is in a saved file or on the console; an
    error or an interrupt leaves no record or a passing exit code; the single-case run is saved as a full run; the record's fixed versions are not the
    deployed ones; the run says that it left something."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_airbyte")

    def ran(self, cluster: Callable[..., Any], *words: str, peer: Any = None) -> tuple[int, dict[str, Any], str]:
        """The exit code of ``main``, its saved record, and the text of every saved file but the source copy, with the console."""
        console = io.StringIO()
        with (
            tempfile.TemporaryDirectory(prefix="airbyte_minimal_") as folder,
            mock.patch.object(self.runner, "ROOT", Path(folder).resolve()),
            mock.patch.object(run_record, "ROOT", Path(folder).resolve()),
            mock.patch.object(self.runner, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(self.runner, "run_command", cluster),
            mock.patch.object(host_target, "ssh_arguments", return_value=[]),
            mock.patch.object(host_target, "load_configuration", return_value={"ENVIRONMENT": "dev", "AWS_REGION": "us-west-2"}),
            mock.patch.object(host_target, "load_run", return_value=mock.Mock(run_id="20260101t0000-abcdef")),
            mock.patch.object(host_target, "host_peer", peer or mock.Mock(return_value=mock.Mock(address="platform-dev.example.ts.net"))),
            contextlib.redirect_stdout(console),
            contextlib.redirect_stderr(console),
        ):
            code = self.runner.main(list(words))
            texts = {path.name: path.read_text() for path in Path(folder).glob("runs/*/*") if not path.name.endswith(".py.txt")}
        return code, json.loads(texts["record.json"]), "\n".join([*texts.values(), console.getvalue()])

    def test_a_healthy_host_passes_and_the_saved_record_is_whole(self) -> None:
        for words, mode, rerun in (((), "full", ""), (("tailscale_block",), "iteration", " tailscale_block")):
            with self.subTest(words=words):
                code, record, texts = self.ran(Cluster(self.runner), *words)
                self.assertEqual((0, "pass"), (code, record["outcome"]), [item for item in record["observations"] if not item["passed"]])
                self.assertEqual((FEATURE, mode, f".venv/bin/python -m tests.e2e.stack_airbyte{rerun}"), (record["feature"], record["mode"], record["rerun"]))
                self.assertEqual(run_minimal.CLEAN, record["cleanup"])
                self.assertIn(NO_PROBES, record["limits"])
                self.assertEqual([], record["commands"])
                for value in (ADDRESS, BRIDGE, PRIMARY, "platform-dev.example.ts.net", "a-stand-in-password", "airbyte-server-abc", "== "):
                    self.assertNotIn(value, texts)

    def test_the_fixed_versions_of_the_record_are_the_ones_that_the_deploy_installs(self) -> None:
        """A minimal record holds only constants of the source, so the versions that the runner read from the group variables are written there."""
        document: Any = load_yaml((ROOT / "ansible" / "group_vars" / "all.yml").read_text())
        _, record, _ = self.ran(Cluster(self.runner), "tailscale_block")
        environment = {"target": host_target.EC2_HOST, "chart": str(document["airbyte_chart_version"]), "helm": str(document["helm_version"])}
        self.assertEqual(environment, record["environment"])
        self.assertEqual(self.runner.POSTGRES_PORT, int(str(document["compose_stack_postgres_port"])), "the port that the route case's texts name")

    def test_a_failed_check_fails_the_run_and_no_reply_value_is_saved(self) -> None:
        marker = "synthetic-reply-marker"
        code, record, texts = self.ran(Cluster(self.runner, replies={"pg_database": (0, f"{marker}|airbyte\n")}, errors={"auth can-i": f"{marker}\n"}))
        self.assertEqual((1, "fail"), (code, record["outcome"]))
        self.assertEqual(["database: owners"], [item["case"] for item in record["observations"] if not item["passed"]])
        self.assertNotIn(marker, texts)

    def test_an_error_of_a_step_is_one_fixed_failed_check(self) -> None:
        text = "synthetic-text-of-an-error"
        unread = Cluster(self.runner, replies={"cat /opt/platform/secrets/postgres/airbyte.password": (1, "")})
        for label, cluster, peer in (
            ("a secret file cannot be read", unread, None),
            ("the host is not found", Cluster(self.runner), mock.Mock(side_effect=HostError(text))),
        ):
            with self.subTest(label):
                code, record, texts = self.ran(cluster, peer=peer)
                self.assertEqual((1, "fail"), (code, record["outcome"]))
                (stopped,) = [item for item in record["observations"] if not item["passed"]]
                self.assertEqual((run_minimal.STEPS_CASE, run_minimal.STEPS_EXPECTED), (stopped["case"], stopped["expected"]))
                self.assertNotIn(text, texts)

    def test_an_interrupted_run_is_saved_as_blocked_with_nothing_left(self) -> None:
        healthy = Cluster(self.runner)

        def interrupted(program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
            if "pg_database" in args[-1]:
                raise KeyboardInterrupt
            return healthy(program, args, **options)

        code, record, _ = self.ran(interrupted)
        self.assertNotEqual(0, code)
        self.assertEqual("blocked: interrupted", record["outcome"])
        self.assertEqual(run_minimal.CLEAN, record["cleanup"])
        self.assertIn("encryption: status", [item["case"] for item in record["observations"]], "control: the cases before the interrupt are kept")


MARKER = "synthetic configured value"


class MarkedCluster(Cluster):
    """A host that adds one line of ``MARKER`` to the standard output or the standard error (``stream``) of every command: a reply that no whole read
    takes."""

    def __init__(self, runner: Any, stream: str) -> None:
        super().__init__(runner)
        self.stream = stream

    def __call__(self, program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
        result = super().__call__(program, args, **options)
        out, err = (result.stdout + f"{MARKER}\n", result.stderr) if self.stream == "stdout" else (result.stdout, result.stderr + f"{MARKER}\n")
        return CompletedProcess(result.args, result.returncode, out, err)


@unittest.skipUnless(present("stack_airbyte"), ABSENT)
class RejectedRepliesAreNeverSaved(unittest.TestCase):
    """A rejected workload listing wrote its configured value to log.txt, and observations kept reply text (delta recheck of the error table, N3): the record
    keeps no command, and an observation holds only fixed words, exit statuses and flags, never a reply's text."""

    CASES = (
        "case_tailscale_block",
        "case_web",
        "case_limits",
        "case_encryption",
        "case_isolation",
        "case_database",
        "case_route",
        "case_stopped_after_deploy",
        "case_secrets",
    )

    def test_no_text_of_any_reply_reaches_the_record(self) -> None:
        runner: Any = import_runner("stack_airbyte")
        for case in self.CASES:
            for stream in ("stdout", "stderr"):
                with self.subTest(case=case, stream=stream):
                    host = Commands.host(mock.Mock(runner=runner))
                    arguments = (host, runner.load_limits()) if case == "case_limits" else (host,)
                    cluster = MarkedCluster(runner, stream)
                    with (
                        mock.patch.object(runner, "run_command", cluster),
                        mock.patch.object(host_target, "ssh_arguments", return_value=[]),
                        # The run's end turns such an error into its one fixed check (``run_minimal``).
                        contextlib.suppress(RuntimeError, ValueError, KeyError, IndexError),
                    ):
                        getattr(runner, case)(*arguments)
                    self.assertTrue(cluster.commands)
                    self.assertNotIn(MARKER, json.dumps(asdict(host.record)))
                    # Every text of the record is a constant of the runner's source, so none is a name of an object.
                    self.assertFalse(run_minimal.form_problem(host.record))
                    self.assertEqual([], list(host.record.commands))

    def test_a_whole_listing_that_is_refused_keeps_no_workload_name(self) -> None:
        """A listing that is whole and is refused (a workload wants a replica) is a reply too: its names stay out of the record (self-review of the delta
        recheck's fix round, N3)."""
        runner: Any = import_runner("stack_airbyte")
        names = sorted(runner.WORKLOADS)
        listing = "".join(f"{name}={int(index == 0)}\n" for index, name in enumerate(names))
        host = Commands.host(mock.Mock(runner=runner))
        cluster = Cluster(runner, replies={"get deployments,statefulsets": (0, listing)})
        with mock.patch.object(runner, "run_command", cluster), mock.patch.object(host_target, "ssh_arguments", return_value=[]):
            runner.case_stopped_after_deploy(host)
        kept = json.dumps(asdict(host.record))
        self.assertFalse(host.record.observations[0].passed)
        self.assertEqual([], [name for name in names if name in kept])


if __name__ == "__main__":
    unittest.main()
