"""The host modes of the secret sink runner read a container's processes from the host, and read the host's public address without the instance metadata.

The runner stays untracked, so each test skips when it is not on this machine. The host and AWS are stand-ins. The script that reads the processes on the
host is the runner's own and runs in a real ``sh`` against a fake process folder. No SSH, Docker, AWS or host runs here.

Failure modes covered here:

- A container whose image holds no shell (loki) cannot be entered, so the sweep execs ``sh``, gets exit 127 and never reads its command lines or its
  environment. The host reads them from its own ``/proc`` for the processes that ``docker top`` names, and enters no container.
- A secret in the command line or the environment of such a container is not found, or the unlock key is allowed in another read than OpenBao's environment.
- ``docker top`` fails, names no process or answers with something that is no process number, and the empty or partial read passes. A text that is no
  number reaches the host's shell.
- A container passes with no one whole read of it that read every process of both its listings: one that is gone, one that is there and cannot be read, or
  one that only the second listing names and that is never read, so a secret in it is not searched. A process that no read reported is not read again.
  The reads of two attempts are added together.
- A short-lived process, such as a health check, ends between a listing and its read and fails the whole sweep, because the container is not read again.
  The attempts have no bound or no pause between them, the output of a failed attempt is not searched, the record does not say how many attempts each read
  took or which processes stayed unread, or a read with no successful attempt leaves no failed command.
- A paused container, whose processes cannot answer, counts as the running consumer of its service, or its processes are no longer searched.
- A command whose process group survived the launcher's clean-up is read again, the next read succeeds and the sweep passes with no failed command. A
  call that declares an expected failure takes the survived group for that failure.
- A later attempt succeeds and the record no longer says that a read needed another attempt. The record of the minimal form names no process and counts
  no attempt: it says only whether a read needed another attempt, whether a process stayed unread and whether a process group survived.
- Two containers of one Compose service (a one-off beside a retained one) are taken for one, so only one of them is inspected and its processes read. A
  retained stopped container, which has no process, fails the sweep or hides a service that has no running container. A line of the container listing that
  is not understood is dropped and the sweep passes.
- The public address is asked of the instance metadata, which the host's metadata guard drops, so the access test cannot read it. EC2 is asked with the
  project profile for the instance that the host names as itself.
- The instance ID or the answer of EC2 cannot be read or is not one IPv4 address, and the access test passes with nothing probed.

The accepted limit of the running job pods (owner, Nov 26 2026: "A"): Airbyte 2.5.0 writes its storage key pair and its database password as plain values into
the specs of its job pods. The ended job pods are deleted; a running one holds the values while it runs. Failure modes, written before the code:

- A finished, failed, waiting or unknown job pod holds one of the three values and the sweep passes.
- A value in a running pod without the job label, in a labelled pod of another namespace, or in a ConfigMap or an event is excused.
- Another secret than those three, in a running job pod, is excused.
- A value that a running job pod holds is also elsewhere, in another object of the same listing, in another sink or on the standard error of the pods read,
  and the sweep passes.
- A listing that is not understood (not JSON, cut short, no list of objects) or a failed read excuses anything.
- A value learned after the read is judged by another rule in the second search: excused wherever it is, or failed in a running job pod.
- A job pod that ended stays, with no value that the sweep knows, and the sweep passes; or a listing that is not understood counts as no job pod left.
- A run that passes only by the limit does not say so in fixed words, or its record or log holds a value.

Listed after the first review, before the second code:

- A whole Running job pod is excused, so one of the three values in an annotation, a label, a command, another environment value, the field of another of the
  three values, a part of a longer value or a field that is no container's environment passes. The exact value is excused only where the launcher writes it
  (airbyte-platform at d5a0048: ``StorageEnvironmentVariableProvider`` sets ``AWS_ACCESS_KEY_ID`` and ``AWS_SECRET_ACCESS_KEY`` for MinIO storage, and
  ``EnvVarConfigBeanFactory.databaseEnvMap`` sets ``DATABASE_PASSWORD``), in the environment of a container or an init container.
- A job pod that waits or is in an unknown phase is left over and the sweep passes.

Listed after the second review, before the third code: the search matches the raw text, so a value that JSON writes with escapes (``&`` as ``\\u0026``, as
Go writes it, or any character as ``\\uXXXX``) passes, in a listing's value, key or a JSON text held in a string, or in another JSON stream such as a log
line; and a known value inside the excused field's own value, or any other string that holds one, passes because the whole field is cut from the search.

Listed after the third review, before the fourth code: another known value that only the raw writing of the excused field holds, with its escapes, passes; a
listing item that is null, no object, or lacks its kind, its metadata or (for a pod) its status passes as a listing with no job pod; and a search that could not
finish passes, or stops the run with no record of it.

Listed on Nov 27 2026, before the code, when the deploy began to stop the ingestion group at its end (owner: "A"): the sweep reads a cluster whose Airbyte
pods are gone, so it passes with their specifications, environments and logs never searched; the case of a pod's reach of the instance metadata finds no pod
of Airbyte's server; the runner starts the group after it read the sinks; a start that fails passes, or ends the run before anything is searched; the runner
stops the group, whose stop deletes the ended job pods that the sweep is there to report; or it leaves the group running and the record does not say so.
Listed after the review of Nov 27 2026, before the code: the start brings up Airbyte's own pod sweeper, which deletes an ended job pod before the sweep's
first listing, so the pod and what it held are never seen; the listing before the start is not judged, not searched, or its failure passes.
Listed after the next review, before the code: the listing before the start fails or cannot be read, and the sweep starts Airbyte all the same, whose sweeper
then removes the evidence that the sweep did not get.
Listed after the next review, before the code: the sweep reads "nothing to start" as "Airbyte was up", although the group command says it whenever no workload
became ready, also after it scaled up a workload that wanted no replica and still had one ready, so the record says that the stack is unchanged; a workload
that already wanted its replica and only became ready is read as a change; the list of the workloads that want a replica cannot be read, or is no whole reply
of its fixed form, and the sweep starts the group all the same; and a cluster listing that names a key twice is judged by the second value, so an ended job
pod reads as a running one.
Listed after the next review, before the code: a list that is not whole (a continue token, a count of remaining items, no metadata object, another kind) is
read as all the pods, so an empty first page passes the leftover check and the sweep starts Airbyte.
Listed on Dec 23 2026, before the code: the run's binding names a local state file and the sweep asks S3 for an object of that path, so every sweep
fails; a state file that is missing, cut or no JSON object, a file that is not the one of the project's rule, a binding that names no state or a backend
that the sweep does not know passes as read or as nothing to read; a secret in the state file is not found; or the size and the failure name another place
than the one that was read.
"""

from __future__ import annotations

import contextlib
import errno
import hashlib
import io
import json
import os
import re
import shlex
import shutil
import socket
import tempfile
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, ClassVar, cast
from unittest import mock

from scripts import results
from scripts.infra.state_bootstrap import RunBinding
from scripts.process import ProcessGroupSurvived, run_command
from scripts.project_config import ROOT
from scripts.stack.groups_k3s import SCALED
from scripts.stack.limits import load_limits
from tests.fast import run_minimal
from tests.fast.ansible_paths import shared_module
from tests.fast.inherited_support import rows_reply
from tests.fast.runner_import import import_runner
from tests.fast.secret_inputs import INPUTS, Marker, listed_names, make_marker
from tests.fast.test_openbao_bootstrap import bootstrap
from tests.fast.test_secret_inputs import nested
from tests.slow.test_airbyte_secrets import secrets as airbyte_secrets

SHELL_LESS = "loki"
TOP_FORM = ["docker", "top"]
INSTANCE = "i-0123456789abcdef0"
PUBLIC = "203.0.113.7"
PEER = "100.64.0.9"


def cid(name: str) -> str:
    """A full container ID (64 hexadecimal digits) for the container of the stand-in that goes by ``name``."""
    return hashlib.sha256(name.encode()).hexdigest()


def sinks_record(module: Any) -> run_minimal.MinimalRecord:
    """A record of the runner's minimal form. Its own texts are those of the runner and of this file."""
    return run_minimal.MinimalRecord(feature="x", slug="secret_sinks", rerun="x", sources=(Path(str(module.__file__)), Path(__file__)))


def in_form(record: run_minimal.MinimalRecord) -> bool:
    """Whether the record would be saved as it is: every text written in a source file, and every other value true or false, an exit code or a duration."""
    revision, record.revision = record.revision, "no commit"
    try:
        return not run_minimal.form_problem(record)
    finally:
        record.revision = revision


def flags_of(item: Any) -> dict[str, bool]:
    return dict(item.values.get("flags", {}))


def is_docker_listing(args: list[str]) -> bool:
    return args[:1] == ["docker"] and (args[1:2] == ["ps"] or args[2:3] == ["ls"])


def is_snapshot(args: list[str]) -> bool:
    """Whether a command is the read, in the code location, of the workloads that want a replica."""
    return "exec" in args and any("wanted_snapshot" in word for word in args)


def wanted_reply(workloads: list[str]) -> str:
    return json.dumps({"status": "ok", "workloads": workloads}) + "\n"


class FakeHost:
    """The live host: it answers each command of the sweep, keeps what was sent and runs the process read script against a fake process folder."""

    name = "live host"
    compose_directory = "/opt/platform/compose"
    secrets_directory = "/opt/platform/secrets"
    project = "surgical_risk"
    ports: dict[str, int] = {}
    stack: Any

    def __init__(self, tree: Path, containers: dict[str, list[str]]) -> None:
        self.tree = tree
        self.containers = containers
        self.rows = [(service, cid(service), "running") for service in containers]
        self.pids = {cid(service): list(numbers) for service, numbers in containers.items()}
        self.health_by_id: dict[str, str] = {}
        self.listing_extra = ""
        self.defined: dict[str, str] | None = {"image": "x"}
        self.sent: list[list[str]] = []
        self.process_reads: list[list[str]] = []
        self.top_reply: Callable[[str, int], tuple[int, str]] | None = None
        self.tops: dict[str, int] = {}
        self.silent: set[str] = set()
        # The ingestion group as the deploy leaves it, stopped: no workload wants a replica, and what the group command answers to a start.
        self.wanted_reply = (0, wanted_reply([]), "")
        # What the host's Docker answers to a read of an image by its ID.
        self.image_reply = (0, "sha256:" + "e" * 64 + "\n", "")
        self.group_reply = rows_reply("groups_up_started", scaled=["airbyte_server"], product="groups: group ingestion is up: started airbyte_server\n")

    def service_of(self, identifier: str) -> str:
        return next(service for service, container, _ in self.rows if container == identifier)

    def group_commands(self) -> list[list[str]]:
        return [args for args in self.sent if "scripts.stack.groups" in args]

    def snapshot_reads(self) -> list[int]:
        """The places, among the commands sent, of the reads of the workloads that want a replica."""
        return [index for index, args in enumerate(self.sent) if is_snapshot(args)]

    def add(self, service: str, container: str, numbers: list[str], state: str = "running") -> None:
        self.rows.append((service, container, state))
        self.pids[container] = numbers

    def process(self, number: str, command_line: str | None = "server", environment: str | None = "PATH=/usr/bin") -> None:
        """A process of the fake folder. A file given as None is a folder, so the process is there and that file cannot be read."""
        folder = self.tree / number
        folder.mkdir()
        for name, text, end in (("cmdline", command_line, "\0"), ("environ", environment, "\0")):
            if text is None:
                (folder / name).mkdir()
            else:
                (folder / name).write_text(text + end)

    def capture(
        self, args: list[str], *, stdin: str | None = None, timeout: float = 60, cwd: Path | None = None, env: dict[str, str] | None = None
    ) -> tuple[int, str, str]:
        self.sent.append(list(args))
        if is_docker_listing(args):
            return 0, "", ""
        if args[:2] == ["docker", "compose"]:
            if "ps" in args:
                return 0, "".join(f"{service} {container} {state}\n" for service, container, state in self.rows) + self.listing_extra, ""
            if "scripts.stack.groups" in args:
                # The group command is a process of the launcher, as on the host, so its admission marks the group as left running.
                run_command("true", [], timeout=30, keep_newlines=True)
                return self.group_reply
            if is_snapshot(args):
                return self.wanted_reply
            if "exec" in args:
                service = next(word for word in args[args.index("exec") :] if word in self.containers)
                if service == SHELL_LESS:
                    return 127, 'OCI runtime exec failed: exec failed: unable to start container process: exec: "sh": executable file not found in $PATH', ""
                return 0, "", ""
            return (
                0,
                json.dumps({"services": {service: self.defined for service in self.containers}}) + "\n" if "config" in args else "text of the project\n",
                "",
            )
        if args[:3] == ["docker", "image", "inspect"]:
            return self.image_reply
        if args[:2] == ["docker", "inspect"] and "--format" not in args:
            return 0, json.dumps([{"Id": identifier, "Config": {"Env": ["A=1"]}} for identifier in args[2:]]) + "\n", ""
        if args[:4] == ["docker", "inspect", "--format", "{{.State.Health.Status}}"]:
            return 0, f"{self.health_by_id.get(args[4], 'healthy')}\n", ""
        if args[:2] == TOP_FORM:
            container = args[2]
            call = self.tops[container] = self.tops.get(container, 0) + 1
            if self.top_reply is not None:
                code, listed = self.top_reply(self.service_of(container), call)
                return code, listed, ""
            if next(state for _, known, state in self.rows if known == container) not in ("running", "paused", "restarting"):
                return 1, "", "Error response from daemon: container is not running"
            return 0, "".join(f"{line}\n" for line in ["PID", *self.pids[container]]), ""
        if args[:2] == ["sh", "-c"] and len(args) > 5 and ('"$p/environ"' in args[2] or '"$p/cmdline"' in args[2]):
            self.process_reads.append(list(args))
            result = run_command("sh", ["-c", args[2], args[3], str(self.tree), *args[5:]], timeout=30, keep_newlines=True)
            errors = "".join(line for line in result.stderr.splitlines(keepends=True) if line.strip().strip("<>") not in self.silent)
            self.silent.clear()
            return result.returncode, result.stdout, errors
        if args == PODS_READ:
            return 0, cluster_listing(), ""
        return 0, "a line of a sink\n" + ("\nthe search ended\n" if "the search ended" in " ".join(args) else ""), ""

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 60, marker_source: bool = False) -> tuple[int, str]:
        code, out = self.stack.execute("live host: command", args, stdin=stdin, timeout=timeout, marker_source=marker_source)
        return int(code), str(out)

    def entered(self) -> list[list[str]]:
        """The commands that entered a container, apart from the group command in the code location, which reads nothing."""
        return [
            args for args in self.sent if args[:2] == ["docker", "compose"] and "exec" in args and "scripts.stack.groups" not in args and not is_snapshot(args)
        ]


def nth_command(number: int) -> Callable[[list[str]], bool]:
    """A choice that picks the ``number``th command that it is asked about, counted from one."""
    seen: list[list[str]] = []

    def picked(args: list[str]) -> bool:
        seen.append(args)
        return len(seen) == number

    return picked


class HostCase(unittest.TestCase):
    def setUp(self) -> None:
        self.module: ModuleType = import_runner("secret_sinks")
        self.tree = Path(tempfile.mkdtemp(prefix="secret_sinks_fake_proc_"))
        self.addCleanup(shutil.rmtree, self.tree)
        self.pauses: list[float] = []
        clock = mock.patch.object(self.module, "time", SimpleNamespace(sleep=self.pauses.append, monotonic=time.monotonic))
        clock.start()
        self.addCleanup(clock.stop)

    def reset(self) -> None:
        for entry in self.tree.iterdir():
            shutil.rmtree(entry)
        self.pauses.clear()

    def deployed(self, **kwargs: Any) -> tuple[FakeHost, Any]:
        host, stack = self.host()
        host.process("101", "/usr/bin/loki -config.file=/etc/loki/config.yml", kwargs.get("loki_environment", "PATH=/usr/bin"))
        host.process("201", kwargs.get("openbao_line", "bao server"), kwargs.get("openbao_environment", "HOME=/openbao"))
        host.process("202")
        return host, stack

    def host(self, **containers: list[str]) -> tuple[FakeHost, Any]:
        host = FakeHost(self.tree, containers or {SHELL_LESS: ["101"], "openbao": ["201", "202"]})
        stack = self.module.Stack(cast("Any", host), sinks_record(self.module), [])
        return host, stack


class ContainerProcesses(HostCase):
    def test_every_container_is_read_with_no_failure_and_none_is_entered(self) -> None:
        host, stack = self.deployed()
        sizes, failed = self.module.collect_host(stack)
        self.assertEqual(failed, [])
        self.assertEqual(stack.failures, [])
        for service in (SHELL_LESS, "openbao"):
            self.assertGreater(sizes[f"command lines of {service}"], 0, service)
            self.assertGreater(sizes[f"environment of {service}"], 0, service)
        self.assertEqual(host.entered(), [])
        self.assertEqual(set(host.tops), {cid(SHELL_LESS), cid("openbao")})

    def test_a_sink_whose_text_was_cut_is_a_failed_read(self) -> None:
        for fragment, label in (
            ("docker inspect", "docker inspect"),
            (" config ", "compose config"),
            (" logs --no-color", "compose logs"),
            ("journalctl", "journal"),
            ("sudo-io", "sudo input and output logs"),
            ("auth.log", "authentication log"),
            ("find /opt/platform", "rendered files"),
            ("kubectl logs", "pod logs"),
            ("cmdline", f"command lines of {SHELL_LESS}"),
        ):
            with self.subTest(sink=label):
                self.reset()
                host, stack = self.deployed()
                whole = host.capture

                def cut(args: list[str], fragment: str = fragment, whole: Any = whole, **options: Any) -> tuple[int, str, str]:
                    code, out, err = whole(args, **options)
                    return code, out[:-2] if fragment in " ".join(args) else out, err

                with mock.patch.object(host, "capture", cut):
                    self.assertIn(label, self.module.collect_host(stack)[1])

    def test_a_model_without_a_whole_definition_of_each_listed_service_is_a_failed_read(self) -> None:
        nothing: dict[str, str] = {}
        for defined in (nothing, None):
            with self.subTest(defined=defined):
                self.reset()
                host, stack = self.deployed()
                host.defined = defined
                self.assertEqual(["compose config"], self.module.collect_host(stack)[1])

    def test_a_secret_in_the_environment_or_the_command_line_of_the_shell_less_container_is_found(self) -> None:
        for keyword, read in (("loki_environment", "environment"), ("line", "command lines")):
            with self.subTest(read=read):
                marker = Marker("canary", make_marker("urlsafe").value)
                for entry in self.tree.iterdir():
                    shutil.rmtree(entry)
                host, stack = self.host()
                host.process("101", f"loki --password={marker.value}" if keyword == "line" else "loki", f"A={marker.value}" if keyword != "line" else "A=1")
                host.process("201")
                host.process("202")
                stack.markers.append(marker)
                self.module.collect_host(stack)
                self.assertTrue(any("canary" in leak for leak in stack.leaks))

    def test_the_unlock_key_is_allowed_in_the_environment_of_openbao_only(self) -> None:
        key = Marker("openbao unlock key", make_marker("hex64").value)
        for where, leaked in (("openbao_environment", False), ("openbao_line", True), ("loki_environment", True)):
            with self.subTest(where=where):
                for entry in self.tree.iterdir():
                    shutil.rmtree(entry)
                _, stack = self.deployed(**{where: f"KEY={key.value}"})
                stack.markers.append(key)
                self.module.collect_host(stack)
                self.assertEqual(bool(stack.leaks), leaked)
                self.assertEqual(stack.unlock_seen, not leaked)

    def read(self, stack: Any, service: str = SHELL_LESS) -> tuple[int, str]:
        code, out = self.module.read_host_processes(stack, cid(service), self.module.HOST_ENVIRONMENT_READ, label=service)
        return int(code), str(out)

    def test_a_listing_that_fails_or_is_no_list_of_process_numbers_fails_the_read_and_nothing_is_read(self) -> None:
        for reply in ((1, ""), (1, "PID\n101\n"), (0, ""), (0, "PID\n"), (0, "101\n"), (0, "PID\n101; id\n"), (0, "PID CMD\n101 loki\n")):
            with self.subTest(reply=reply):
                host, stack = self.host(loki=["101"])
                host.top_reply = lambda service, call, reply=reply: reply
                code, out = self.read(stack)
                self.assertNotEqual(code, 0)
                self.assertEqual((out, host.process_reads), ("", []))

    def test_a_second_listing_that_fails_fails_the_read(self) -> None:
        host, stack = self.host(loki=["101"])
        host.process("101")
        host.top_reply = lambda service, call: (0, "PID\n101\n") if call == 1 else (1, "")
        self.assertNotEqual(self.read(stack)[0], 0)

    def test_a_process_that_no_attempt_can_read_fails_after_three_attempts_with_a_pause_between_them_and_is_named(self) -> None:
        for second in ("PID\n101\n102\n", "PID\n101\n"):
            with self.subTest(second=second):
                self.reset()
                host, stack = self.host(loki=["101", "102"])
                host.process("101", environment="KEPT=one")
                host.top_reply = lambda service, call, second=second: (0, "PID\n101\n102\n" if call % 2 else second)
                code, out = self.read(stack)
                self.assertNotEqual(code, 0)
                self.assertIn("KEPT=one", out)
                self.assertEqual((stack.attempts, stack.unread), ({"loki": 3}, {"loki": ["102"]}))
                self.assertEqual((len(self.pauses), len(set(self.pauses)), self.pauses[0] > 0), (2, 1, True))
                self.assertEqual(len(stack.failures), 1)

    def test_a_short_lived_process_that_ends_before_its_read_is_covered_by_a_second_whole_attempt(self) -> None:
        host, stack = self.host(loki=["101", "102"])
        host.process("101", environment="KEPT=one")
        host.top_reply = lambda service, call: (0, "PID\n101\n102\n" if call <= 2 else "PID\n101\n")
        code, out = self.read(stack)
        self.assertEqual((code, out.count("KEPT=one")), (0, 1))
        self.assertEqual((stack.attempts, stack.unread, stack.failures, len(self.pauses)), ({"loki": 2}, {}, [], 1))

    def test_each_failed_attempt_keeps_its_unread_processes_and_its_fixed_reasons_after_a_success(self) -> None:
        host, stack = self.host(loki=["101", "102"])
        host.process("101")
        host.top_reply = lambda service, call: (1, "") if call == 1 else (0, "PID\n101\n102\n" if call <= 3 else "PID\n101\n")
        self.assertEqual(self.read(stack)[0], 0)
        self.assertEqual(
            stack.failed_attempts,
            {
                "loki": [
                    {"attempt": 1, "unread": ["no usable listing"], "reasons": ["first listing not usable (code 1)"]},
                    {"attempt": 2, "unread": ["102"], "reasons": ["processes unread"]},
                ]
            },
        )
        self.assertEqual((stack.attempts, stack.unread, stack.failures), ({"loki": 3}, {}, []))

    def test_a_read_or_a_second_listing_that_fails_gives_its_code_as_the_reason(self) -> None:
        host, stack = self.host(loki=["101"])
        host.process("101", environment=None)
        host.top_reply = lambda service, call: (1, "") if call == 2 else (0, "PID\n101\n")
        self.assertNotEqual(self.read(stack)[0], 0)
        reasons = [entry["reasons"] for entry in stack.failed_attempts["loki"]]
        self.assertEqual(reasons[0], ["read failed (code 1)", "second listing not usable (code 1)", "processes unread"])
        self.assertEqual(reasons[1], ["read failed (code 1)", "read failed (code 1)", "processes unread"])

    def survive(self, host: FakeHost, when: Callable[[list[str]], bool]) -> list[list[str]]:
        """The first command that ``when`` picks leaves a process group that survives the clean-up. Every later command runs as before. Return the commands
        that were sent after that one."""
        original = host.capture
        later: list[list[str]] = []
        survived: list[bool] = []

        def capture(args: list[str], **options: Any) -> tuple[int, str, str]:
            if survived:
                later.append(list(args))
            elif when(args):
                survived.append(True)
                raise ProcessGroupSurvived("process group 4242 still had a process")
            return original(args, **options)

        host.capture = capture  # type: ignore[method-assign]
        return later

    def test_a_survived_process_group_ends_the_read_at_once_with_its_fixed_reason(self) -> None:
        for name, nth in (("the first listing", 1), ("the first read", 2), ("the second listing", 3)):
            with self.subTest(command=name):
                self.reset()
                host, stack = self.host(loki=["101"])
                host.process("101")
                later = self.survive(host, nth_command(nth))
                code, _ = self.read(stack)
                self.assertNotEqual(code, 0)
                self.assertEqual((later, stack.attempts, self.pauses), ([], {"loki": 1}, []))
                self.assertEqual(stack.failed_attempts["loki"][-1]["reasons"][-1], "ProcessGroupSurvived")
                self.assertIn("loki", stack.unread)
                self.assertTrue(stack.failures)

    def test_a_survived_process_group_is_a_failed_command_even_where_a_failure_was_expected(self) -> None:
        host, stack = self.host(loki=["101"])
        self.survive(host, lambda args: True)
        stack.docker("inspect", cid("loki"), expected_failure=True)
        self.assertEqual(len(stack.failures), 1)

    def test_a_read_that_succeeds_at_once_takes_one_attempt_and_no_pause(self) -> None:
        host, stack = self.host(loki=["101"])
        host.process("101")
        self.assertEqual(self.read(stack)[0], 0)
        self.assertEqual((stack.attempts, stack.unread, self.pauses), ({"loki": 1}, {}, []))
        self.assertEqual(stack.failed_attempts, {})

    def test_the_reads_of_two_attempts_are_never_added_together(self) -> None:
        host, stack = self.host(loki=["101", "102"])
        host.process("101")
        host.process("102")
        reads = 0
        original = host.capture

        def one_unreported(args: list[str], **options: Any) -> tuple[int, str, str]:
            nonlocal reads
            if args[:2] == ["sh", "-c"]:
                host.silent = {"101" if (reads // 2) % 2 else "102"}
                reads += 1
            return original(args, **options)

        host.capture = one_unreported  # type: ignore[method-assign]
        self.assertNotEqual(self.read(stack)[0], 0)
        self.assertEqual(stack.attempts, {"loki": 3})

    def test_a_secret_that_only_a_failed_attempt_read_is_found(self) -> None:
        marker = Marker("canary", make_marker("urlsafe").value)
        host, stack = self.host(loki=["101"])
        host.process("101")
        host.process("103", environment=f"ONCE={marker.value}")
        host.top_reply = lambda service, call: (0, "PID\n101\n102\n103\n" if call <= 2 else "PID\n101\n")
        stack.markers.append(marker)
        code, out = self.read(stack)
        self.assertEqual((code, "ONCE=" in out, stack.attempts), (0, False, {"loki": 2}))
        self.assertTrue(any("canary" in leak for leak in stack.leaks))
        stack.rescan()
        self.assertTrue(any("canary" in leak for leak in stack.leaks))

    def test_a_listing_or_a_read_that_fails_once_is_covered_by_the_next_attempt_and_leaves_no_failed_command(self) -> None:
        host, stack = self.host(loki=["101"])
        host.process("101")
        host.top_reply = lambda service, call: (1, "") if call == 1 else (0, "PID\n101\n")
        self.assertEqual(self.read(stack)[0], 0)
        self.assertEqual((stack.attempts, stack.failures), ({"loki": 2}, []))

    def test_a_listing_that_never_works_names_no_process_and_leaves_a_failed_command(self) -> None:
        host, stack = self.host(loki=["101"])
        host.top_reply = lambda service, call: (1, "")
        self.assertNotEqual(self.read(stack)[0], 0)
        self.assertEqual((stack.attempts, stack.unread, len(stack.failures)), ({"loki": 3}, {"loki": ["no usable listing"]}, 1))

    def test_the_sweep_counts_the_attempts_of_every_read_by_its_container(self) -> None:
        _, stack = self.deployed()
        self.module.collect_host(stack)
        labels = {f"{read} of {service}" for read in ("command lines", "environment") for service in (SHELL_LESS, "openbao")}
        self.assertEqual(stack.attempts, dict.fromkeys(labels, 1))

    def sweep(self, host: FakeHost, archive: Path | None = None) -> dict[str, Any]:
        """The record's cases of a whole host sweep against the stand-in, with ten values to search for and the saved files of the folder ``archive``."""
        texts = self.module.archive_text
        host.configuration = {"AWS_PROFILE": "p", "AWS_REGION": "r", "ENVIRONMENT": "dev"}  # type: ignore[attr-defined]
        record = sinks_record(self.module)
        binding = SimpleNamespace(run_id="run")
        held = {f"/opt/platform/secrets/{number}": make_marker("urlsafe").value for number in range(10)}
        with (
            mock.patch.object(self.module, "Remote", lambda: host),
            mock.patch.object(self.module, "inventory_case"),
            mock.patch.object(self.module, "HostValues", return_value=SimpleNamespace(secret_files=lambda: held)),
            mock.patch.object(self.module, "learn_project_key"),
            mock.patch.object(self.module, "load_run", return_value=binding),
            mock.patch.object(self.module, "archive_text", lambda _folder: [] if archive is None else texts(archive)),
            mock.patch.object(self.module, "read_state", return_value=("Terraform state", 5, True)),
        ):
            self.module.run_host_sweep(record, [], may_manage_group=True)
        self.assertTrue(in_form(record), record.observations)
        return {item.case: item for item in record.observations}

    def test_a_sweep_that_passes_says_that_a_read_needed_another_attempt_and_that_no_process_stayed_unread(self) -> None:
        host, _ = self.host(loki=["101"])
        host.process("101")
        host.top_reply = lambda service, call: (0, "PID\n101\n102\n" if call <= 2 else "PID\n101\n")
        cases = self.sweep(host)
        self.assertTrue(cases["host sinks"].passed, cases["host sinks"].observed)
        self.assertTrue(cases["no command failed and no marker found"].passed)
        found = flags_of(cases["host sinks"])
        self.assertEqual(
            (False, True, True),
            (found["every process read succeeded at its first attempt"], found["no process stayed unread"], found["no process group survived"]),
        )

    def test_a_saved_file_or_folder_that_cannot_be_read_fails_the_sweep_and_is_never_left_out(self) -> None:
        """The saved plans are searched for each secret value: a folder that is not listed holds what nobody searched."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch).resolve()
            closed, plan = folder / "plans" / "closed", folder / "plan.txt"
            closed.mkdir(parents=True)
            (closed / "late.txt").write_text("synthetic plan")
            named = folder / "plans" / "named"
            named.mkdir()
            (named / "late.tfplan").write_text("synthetic plan")
            plan.write_text("synthetic plan")
            (folder / "export").mkdir()
            for label, broken, left in (
                ("readable", None, 0),
                ("a folder", closed, 0),
                ("a folder that gives its names alone", closed, 0o400),
                ("a folder that gives the name of a file of another kind alone", named, 0o400),
                ("a file", plan, 0),
                ("the export's folder", folder / "export", 0),
                ("a cut export", None, 0),
            ):
                with self.subTest(label):
                    self.reset()
                    if label == "a cut export":
                        (folder / "export" / "evidence.tar.gz").write_bytes(b"\x1f\x8b synthetic")
                    if broken is not None:
                        mode = broken.stat().st_mode
                        broken.chmod(left)
                    try:
                        host, _ = self.host(loki=["101"])
                        host.process("101")
                        sinks = self.sweep(host, archive=folder)["host sinks"]
                    finally:
                        if broken is not None:
                            broken.chmod(mode)
                    self.assertEqual((label == "readable",) * 2, (sinks.passed, flags_of(sinks)["every read succeeded"]))

    def test_a_survived_process_group_fails_the_whole_sweep_even_when_a_later_read_would_succeed(self) -> None:
        host, _ = self.host(loki=["101"])
        host.process("101")
        self.survive(host, lambda args: args[:2] == ["sh", "-c"] and '"$p/environ"' in args[2])
        cases = self.sweep(host)
        self.assertFalse(cases["host sinks"].passed)
        self.assertFalse(cases["no command failed and no marker found"].passed)
        self.assertFalse(flags_of(cases["host sinks"])["no process group survived"])

    def test_the_record_of_the_sweep_says_that_a_process_stayed_unread_and_names_none(self) -> None:
        host, _ = self.host(loki=["101"])
        host.process("101")
        host.top_reply = lambda service, call: (0, "PID\n101\n102\n")
        sinks = self.sweep(host)["host sinks"]
        self.assertFalse(sinks.passed)
        self.assertEqual((False, False), (flags_of(sinks)["every process read succeeded at its first attempt"], flags_of(sinks)["no process stayed unread"]))
        self.assertNotIn("102", json.dumps(sinks.values) + sinks.observed)

    def test_a_process_that_only_the_second_listing_names_is_read_and_its_secret_is_found(self) -> None:
        marker = Marker("canary", make_marker("urlsafe").value)
        host, stack = self.host(loki=["101"])
        host.process("101")
        host.process("102", environment=f"LATE={marker.value}")
        host.top_reply = lambda service, call: (0, "PID\n101\n" if call == 1 else "PID\n101\n102\n")
        stack.markers.append(marker)
        code, out = self.read(stack)
        self.assertEqual((code, "LATE=" in out), (0, True))
        self.assertTrue(any("canary" in leak for leak in stack.leaks))
        self.assertEqual([args[5:] for args in host.process_reads], [["101"], ["102"]])

    def test_a_process_that_only_the_second_listing_names_and_that_is_gone_fails_the_read(self) -> None:
        host, stack = self.host(loki=["101"])
        host.process("101")
        host.top_reply = lambda service, call: (0, "PID\n101\n" if call == 1 else "PID\n101\n102\n")
        self.assertNotEqual(self.read(stack)[0], 0)

    def test_a_process_that_cannot_be_read_fails(self) -> None:
        host, stack = self.host(loki=["101", "102"])
        host.process("101", environment="KEPT=one")
        host.process("102", environment=None)
        code, out = self.read(stack)
        self.assertNotEqual(code, 0)
        self.assertIn("KEPT=one", out)

    def test_a_process_that_no_second_read_reports_fails_beside_one_that_was_read(self) -> None:
        host, stack = self.host(loki=["101", "102"])
        host.process("101")
        host.process("102")
        original = host.capture

        def unreported(args: list[str], **options: Any) -> tuple[int, str, str]:
            host.silent = {"102"}
            return original(args, **options)

        host.capture = unreported  # type: ignore[method-assign]
        self.assertNotEqual(self.read(stack)[0], 0)

    def test_a_read_that_reaches_no_process_fails(self) -> None:
        _, stack = self.host(loki=["101", "102"])
        self.assertNotEqual(self.read(stack)[0], 0)

    def test_a_process_that_no_read_reported_is_read_again(self) -> None:
        host, stack = self.host(loki=["101", "102"])
        host.process("101", environment="FIRST=one")
        host.process("102", environment="SECOND=two")
        host.silent = {"102"}
        code, out = self.read(stack)
        self.assertEqual(code, 0)
        self.assertEqual([args[5:] for args in host.process_reads], [["101", "102"], ["102"]])
        self.assertEqual(out.count("SECOND=two"), 2)

    def test_a_process_that_two_reads_do_not_report_fails(self) -> None:
        host, stack = self.host(loki=["101"])
        host.process("101")
        original = host.capture

        def unreported(args: list[str], **options: Any) -> tuple[int, str, str]:
            host.silent = {"101"}
            return original(args, **options)

        host.capture = unreported  # type: ignore[method-assign]
        self.assertNotEqual(self.read(stack)[0], 0)


class ContainersByID(HostCase):
    def twins(self, state: str = "running", first_environment: str = "PATH=/usr/bin") -> tuple[FakeHost, Any]:
        """Two containers of one service: the one listed first holds process 301, the one listed later holds process 302."""
        host, stack = self.host(spark_bronze=["301"])
        host.add("spark_bronze", cid("later"), ["302"] if state == "running" else [], state)
        host.process("301", environment=first_environment)
        host.process("302")
        return host, stack

    def inspected(self, host: FakeHost) -> list[str]:
        return next(args[2:] for args in host.sent if args[:2] == ["docker", "inspect"])

    def test_both_containers_of_one_service_are_inspected_and_their_processes_read(self) -> None:
        host, stack = self.twins()
        sizes, failed = self.module.collect_host(stack)
        self.assertEqual(failed, [])
        self.assertEqual(self.inspected(host), [cid("spark_bronze"), cid("later")])
        self.assertEqual(set(host.tops), {cid("spark_bronze"), cid("later")})
        self.assertEqual(sizes["container list"], 2)
        for number in (1, 2):
            self.assertGreater(sizes[f"command lines of spark_bronze (container {number})"], 0)
            self.assertGreater(sizes[f"environment of spark_bronze (container {number})"], 0)

    def test_a_secret_in_the_environment_of_the_container_listed_first_is_found(self) -> None:
        marker = Marker("canary", make_marker("urlsafe").value)
        _, stack = self.twins(first_environment=f"A={marker.value}")
        stack.markers.append(marker)
        self.module.collect_host(stack)
        self.assertTrue(any("canary" in leak for leak in stack.leaks))

    def test_a_retained_stopped_container_is_inspected_and_named_and_has_no_process_to_read(self) -> None:
        for state in ("exited", "created", "dead"):
            with self.subTest(state=state):
                for entry in self.tree.iterdir():
                    shutil.rmtree(entry)
                host, stack = self.twins(state)
                _, failed = self.module.collect_host(stack)
                self.assertEqual((failed, stack.failures), ([], []))
                self.assertEqual(self.inspected(host), [cid("spark_bronze"), cid("later")])
                self.assertEqual(set(host.tops), {cid("spark_bronze")})
                self.assertEqual(stack.stopped, ["spark_bronze (container 2)"])

    def test_a_container_in_a_state_that_is_not_stopped_is_read_and_a_failed_read_of_it_fails(self) -> None:
        for state in ("removing", "unheard_of"):
            with self.subTest(state=state):
                for entry in self.tree.iterdir():
                    shutil.rmtree(entry)
                host, stack = self.twins(state)
                _, failed = self.module.collect_host(stack)
                if state == "unheard_of":
                    # A state that Docker does not give makes the whole listing no answer, so no container of it is read.
                    self.assertIn("container list", failed)
                    self.assertEqual([], host.entered())
                    continue
                self.assertIn("command lines of spark_bronze (container 2)", failed)

    def test_a_line_of_the_listing_that_is_not_understood_fails_the_listing(self) -> None:
        for line in ("grafana id_grafana\n", "grafana id_grafana running extra\n"):
            with self.subTest(line=line):
                for entry in self.tree.iterdir():
                    shutil.rmtree(entry)
                host, stack = self.twins()
                host.listing_extra = line
                self.assertIn("container list", self.module.collect_host(stack)[1])

    def unhealthy(self, stack: Any) -> list[str]:
        return list(self.module.unhealthy_consumers(stack, stack.container_list()[1]))

    def test_a_healthy_consumer_beside_a_retained_stopped_container_is_up(self) -> None:
        host, stack = self.twins("exited")
        host.health_by_id = {cid("later"): "unhealthy"}
        self.assertEqual(self.unhealthy(stack), [])

    def test_every_running_container_of_a_service_must_be_healthy(self) -> None:
        for sick, label in ((cid("spark_bronze"), "spark_bronze (container 1)"), (cid("later"), "spark_bronze (container 2)")):
            with self.subTest(sick=sick):
                for entry in self.tree.iterdir():
                    shutil.rmtree(entry)
                host, stack = self.twins()
                host.health_by_id = {sick: "unhealthy"}
                self.assertEqual(self.unhealthy(stack), [label])

    def test_a_paused_or_restarting_container_is_not_ready_even_when_docker_still_calls_it_healthy(self) -> None:
        for state in ("paused", "restarting"):
            with self.subTest(state=state):
                self.reset()
                host, stack = self.host(grafana=["301"])
                host.rows = [("grafana", cid("grafana"), state)]
                self.assertEqual(self.unhealthy(stack), ["grafana", "grafana: no running container"])

    def test_a_paused_container_beside_a_healthy_running_one_is_still_not_ready(self) -> None:
        host, stack = self.twins()
        host.rows[1] = ("spark_bronze", cid("later"), "paused")
        self.assertEqual(self.unhealthy(stack), ["spark_bronze (container 2)"])

    def test_the_processes_of_a_paused_container_are_still_read_and_searched(self) -> None:
        marker = Marker("canary", make_marker("urlsafe").value)
        host, stack = self.host(grafana=["301"])
        host.process("301", environment=f"A={marker.value}")
        host.rows = [("grafana", cid("grafana"), "paused")]
        stack.markers.append(marker)
        _, failed = self.module.collect_host(stack)
        self.assertEqual((failed, stack.stopped), ([], []))
        self.assertTrue(any("canary" in leak for leak in stack.leaks))

    def test_a_service_with_no_running_container_is_not_up(self) -> None:
        host, stack = self.host(grafana=["301"])
        host.rows = [("grafana", cid("grafana"), "exited")]
        self.assertEqual(self.unhealthy(stack), ["grafana: no running container"])


STORAGE_ID = "value of secrets/airbyte/storage_access_key_id"
STORAGE_SECRET = "value of secrets/airbyte/storage_secret_access_key"  # noqa: S105 - the label of a value, no secret
DATABASE = "value of secrets/postgres/airbyte.password"
LIMITED = (STORAGE_ID, STORAGE_SECRET, DATABASE)
LAUNCHER_FIELDS = {STORAGE_ID: "AWS_ACCESS_KEY_ID", STORAGE_SECRET: "AWS_SECRET_ACCESS_KEY", DATABASE: "DATABASE_PASSWORD"}
PODS_READ = ["sh", "-c", "k3s kubectl get pods,configmaps,events --all-namespaces -o json"]
JOB_LABELS = {"airbyte": "job-pod"}


def listed_object(
    value: str = "none",
    *,
    field: str = "AWS_SECRET_ACCESS_KEY",
    containers: str = "containers",
    phase: str = "Running",
    namespace: str = "airbyte",
    labels: dict[str, str] | None = None,
    kind: str = "Pod",
) -> dict[str, Any]:
    """One object of the cluster listing. The value is a plain environment value of a pod's container, under ``field``, or the data of another object."""
    metadata = {"name": "replication-job-1-attempt-0", "namespace": namespace, "labels": JOB_LABELS if labels is None else labels}
    if kind != "Pod":
        return {"apiVersion": "v1", "kind": kind, "metadata": metadata, "data": {"value": value}, "status": {"phase": phase}}
    spec: dict[str, Any] = {"containers": [{"name": "orchestrator", "env": []}]}
    spec[containers] = [{"name": "orchestrator", "env": [{"name": "OTHER_SETTING", "value": "plain"}, {"name": field, "value": value}]}]
    return {"apiVersion": "v1", "kind": kind, "metadata": metadata, "spec": spec, "status": {"phase": phase}}


def cluster_listing(*items: dict[str, Any]) -> str:
    return json.dumps({"apiVersion": "v1", "items": list(items), "kind": "List", "metadata": {"resourceVersion": ""}}, indent=4) + "\n"


def fixed(listing: str) -> Callable[[dict[str, str]], str]:
    """A cluster listing that holds none of the sweep's values."""
    return lambda _values: listing


class PodHost(FakeHost):
    """The live host with a cluster listing and a journal of the test's choosing."""

    configuration = {"AWS_PROFILE": "no-such-profile"}

    def __init__(self, tree: Path, containers: dict[str, list[str]]) -> None:
        super().__init__(tree, containers)
        self.listing = cluster_listing()
        # What the cluster lists once the ingestion group was started: None keeps the listing, as when Airbyte's own sweeper deletes nothing.
        self.listing_after_start: str | None = None
        self.listing_code = 0
        self.listing_error = ""
        self.journal = "a line of a sink\n"

    def capture(
        self, args: list[str], *, stdin: str | None = None, timeout: float = 60, cwd: Path | None = None, env: dict[str, str] | None = None
    ) -> tuple[int, str, str]:
        if args == PODS_READ:
            self.sent.append(list(args))
            return self.listing_code, self.listing, self.listing_error
        if "scripts.stack.groups" in args and self.listing_after_start is not None:
            self.listing = self.listing_after_start
        if args[0] == "journalctl":
            return 0, self.journal, ""
        return super().capture(args, stdin=stdin, timeout=timeout, cwd=cwd, env=env)


class SweptCase(HostCase):
    """The stand-in host with a cluster listing of the test's choosing, swept, and the values that the sweep knows."""

    def swept(self) -> tuple[PodHost, Any]:
        for entry in self.tree.iterdir():
            shutil.rmtree(entry)
        host = PodHost(self.tree, {SHELL_LESS: ["101"], "openbao": ["201", "202"]})
        for number in ("101", "201", "202"):
            host.process(number)
        stack = self.module.Stack(cast("Any", host), sinks_record(self.module), [])
        return host, stack

    def known(self, stack: Any, label: str, value: str = "") -> str:
        value = value or make_marker("urlsafe").value
        stack.remember(label, value)
        return value

    def leaked(self, stack: Any, label: str) -> bool:
        return any(label in leak for leak in stack.leaks)

    def sweep(
        self,
        listing: Callable[[dict[str, str]], str],
        group_reply: tuple[int, str, str] | None = None,
        after_start: Callable[[dict[str, str]], str] | None = None,
        listing_code: int = 0,
        wanted: tuple[int, str, str] | None = None,
        may_manage_group: bool = True,
        state_read: bool = True,
    ) -> tuple[run_minimal.MinimalRecord, list[str], dict[str, str]]:
        """The host sweep's own entry point on the stand-in host, with the values of its secret files, the cluster listing made from them, and stand-ins
        for the reads of this computer and of AWS."""
        host, _ = self.swept()
        self.last_host = host
        if group_reply is not None:
            host.group_reply = group_reply
        if wanted is not None:
            host.wanted_reply = wanted
        labels = [*LIMITED, *(f"value of secrets/other/{number}" for number in range(9))]
        values = {label: make_marker("urlsafe").value for label in labels}
        host.listing = listing(values)
        host.listing_after_start = None if after_start is None else after_start(values)
        host.listing_code = listing_code
        record = sinks_record(self.module)
        log: list[str] = []
        files = {f"/opt/platform/{label.removeprefix('value of ')}": value for label, value in values.items()}
        binding = SimpleNamespace(run_id="run")
        stand_ins: dict[str, Any] = {
            "Remote": lambda: host,
            "load_run": lambda _binding: binding,
            "inventory_case": lambda _stack, _where: None,
            "learn_project_key": lambda _stack, _profile: {},
            "archive_text": lambda _folder: [],
            "read_state": lambda *_arguments: ("Terraform state", 5, state_read),
        }
        with mock.patch.object(self.module.HostValues, "secret_files", lambda _self: files):
            patches = [mock.patch.object(self.module, name, stand_in) for name, stand_in in stand_ins.items()]
            for patch in patches:
                patch.start()
                self.addCleanup(patch.stop)
            self.module.run_host_sweep(record, log, may_manage_group=may_manage_group)
            for patch in patches:
                patch.stop()
        self.assertTrue(in_form(record), record.observations)
        return record, log, values

    def passed(self, record: run_minimal.MinimalRecord) -> dict[str, bool]:
        return {item.case: item.passed for item in record.observations}


class StateOfTheRun(SweptCase):
    """The sweep reads the Terraform state where the run's binding names it."""

    content: str | None = '{"serial": 1, "resources": []}'
    CONFIGURATION: ClassVar[dict[str, str]] = {"AWS_PROFILE": "no-such-profile", "ENVIRONMENT": "dev"}

    def setUp(self) -> None:
        super().setUp()
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.file = self.folder / "terraform.tfstate"
        self.asked: list[list[str]] = []
        self.object_reply = (0, '{"serial": 1}', "")
        patch = mock.patch.object(self.module, "state_file", lambda environment: self.file if environment == "dev" else self.folder / "other")
        patch.start()
        self.addCleanup(patch.stop)

    def binding(self, backend: str, keys: list[str]) -> RunBinding:
        return RunBinding("20261223t1200-abcdef", "0" * 40, backend, "us-west-2", "example-bucket", "default", keys, "verified")

    def read(self, backend: str, keys: list[str]) -> tuple[Any, tuple[str, int, bool]]:
        """The stack and the answer of one read. The file is read by the real program; a call of AWS gets ``object_reply``."""
        _, stack = self.swept()
        self.file.unlink(missing_ok=True)
        if self.content is not None:
            self.file.write_text(self.content)
        here = stack.local_capture

        def capture(words: list[str], **options: Any) -> tuple[int, str, str]:
            self.asked.append(words)
            return self.object_reply if words[0] == "aws" else here(words, **options)

        stack.local_capture = capture
        self.known(stack, "canary", "canary-value-of-the-state")
        return stack, self.module.read_state(stack, self.binding(backend, keys), self.CONFIGURATION)

    def test_the_environments_state_is_read_from_its_file_and_no_call_goes_to_s3(self) -> None:
        stack, (place, size, read) = self.read("environment", [str(self.file)])
        self.assertEqual((self.module.STATE_FILES["environment"], len(cast("str", self.content)), True), (place, size, read))
        self.assertEqual([], [words for words in self.asked if words[0] == "aws"])
        self.assertEqual(([], []), (stack.failures, stack.leaks))
        self.assertNotIn("S3", place)

    def test_a_secret_in_the_state_file_is_found_and_is_in_no_log(self) -> None:
        self.content = '{"serial": 1, "value": "canary-value-of-the-state"}'
        stack, (_, _, read) = self.read("environment", [str(self.file)])
        self.assertTrue(read)
        self.assertTrue(self.leaked(stack, "canary"))
        self.assertNotIn("canary-value-of-the-state", "\n".join(stack.log))
        self.assertNotIn(str(self.file), "\n".join(stack.log))

    def test_a_state_file_that_is_missing_cut_or_no_json_object_is_a_failed_read_that_names_the_file(self) -> None:
        for content in (None, "", '{"serial": 1', "[]", "{}", '{"serial": 1} {"serial": 2}', '{"serial": 1, "serial": 2}'):
            with self.subTest(content=content):
                self.content = content
                _, (place, _, read) = self.read("environment", [str(self.file)])
                self.assertEqual((self.module.STATE_FILES["environment"], False), (place, read))

    def test_a_binding_that_does_not_name_the_environments_own_file_is_a_failed_read_and_nothing_is_read(self) -> None:
        for keys in ([], ["state/dev/terraform.tfstate"], [str(self.folder / "other")], [str(self.file), str(self.folder / "other")]):
            with self.subTest(keys=len(keys)):
                self.asked.clear()
                _, (place, size, read) = self.read("environment", keys)
                self.assertEqual((self.module.STATE_FILES["environment"], 0, False, []), (place, size, read, self.asked))

    def test_the_state_of_a_run_of_its_own_is_read_from_the_runs_folder(self) -> None:
        with mock.patch.object(self.module, "RUNS", self.folder):
            _, stack = self.swept()
            folder = self.folder / "20261223t1200-abcdef"
            folder.mkdir()
            file = folder / "terraform.tfstate"
            file.write_text('{"serial": 1}')
            answer = self.module.read_state(stack, self.binding("local", [str(file)]), self.CONFIGURATION)
            other = self.module.read_state(stack, self.binding("local", [str(self.file)]), self.CONFIGURATION)
        self.assertEqual(((self.module.STATE_FILES["local"], 13, True), (self.module.STATE_FILES["local"], 0, False)), (answer, other))

    def test_the_objects_of_an_s3_binding_are_read_as_before_without_the_lock_and_named_as_s3(self) -> None:
        keys = ["state/dev/terraform.tfstate", "state/dev/terraform.tfstate.tflock"]
        _, answer = self.read("s3", keys)
        self.assertEqual((self.module.STATE_IN_S3, 13, True), answer)
        self.assertEqual([["aws", "s3", "cp", "s3://example-bucket/state/dev/terraform.tfstate", "-"]], [words[:5] for words in self.asked])
        for reply in ((1, "", "refused"), (0, '{"serial": 1', "")):
            with self.subTest(reply=reply):
                self.object_reply = reply
                self.assertEqual((self.module.STATE_IN_S3, False), self.read("s3", keys)[1][::2])
        self.assertEqual((self.module.STATE_IN_S3, 0, False), self.read("s3", keys[1:])[1])

    def test_an_unknown_backend_is_a_failed_read_and_nothing_is_read(self) -> None:
        for backend in ("", "azurerm", "Environment"):
            with self.subTest(backend=backend):
                self.assertEqual((self.module.STATE_PLACE_UNKNOWN, 0, False), self.read(backend, [str(self.file)])[1])
                self.assertEqual([], self.asked)

    def test_a_state_that_was_not_read_fails_the_sweep(self) -> None:
        for state_read in (True, False):
            with self.subTest(state_read=state_read):
                record, _, _ = self.sweep(fixed(cluster_listing()), state_read=state_read)
                self.assertEqual(state_read, self.passed(record)["host sinks"])


class ConsumerListing(SweptCase):
    def test_the_consumers_case_fails_when_the_listing_of_the_containers_is_not_whole(self) -> None:
        for extra, expected in (("", True), ("a line of another form that no listing writes\n", False)):
            with self.subTest(listing_extra=bool(extra)):
                swept = self.swept

                def listed(extra: str = extra, swept: Callable[[], tuple[PodHost, Any]] = swept) -> tuple[PodHost, Any]:
                    host, stack = swept()
                    host.listing_extra = extra
                    return host, stack

                with mock.patch.object(self, "swept", listed):
                    record, _, _ = self.sweep(lambda values: cluster_listing())
                self.assertEqual(expected, self.passed(record)["consumers up"])


class RunningJobPodLimit(SweptCase):
    def test_each_of_the_three_values_in_a_running_job_pod_alone_is_reported_under_the_limit_and_is_no_leak(self) -> None:
        for label, containers in ((label, containers) for label in LIMITED for containers in ("containers", "initContainers")):
            with self.subTest(label=label, containers=containers):
                host, stack = self.swept()
                value = self.known(stack, label)
                own = listed_object(value, field=LAUNCHER_FIELDS[label], containers=containers)
                host.listing = cluster_listing(own, listed_object("other", phase="Succeeded", labels={}))
                _, failed = self.module.collect_host(stack)
                stack.rescan()
                self.assertEqual(([], []), (failed, stack.leaks))
                self.assertEqual(1, len(stack.accepted))
                self.assertIn(label, stack.accepted[0])
                self.assertIn(LAUNCHER_FIELDS[label], stack.accepted[0])
                self.assertNotIn(value, "\n".join([*stack.log, *stack.accepted]))

    def test_a_value_anywhere_but_a_running_job_pod_fails(self) -> None:
        cases: dict[str, dict[str, Any]] = {
            "succeeded job pod": {"phase": "Succeeded"},
            "failed job pod": {"phase": "Failed"},
            "waiting job pod": {"phase": "Pending"},
            "unknown job pod": {"phase": "Unknown"},
            "running pod with no label": {"labels": {}},
            "running pod with another label": {"labels": {"airbyte": "server"}},
            "labelled pod of another namespace": {"namespace": "default"},
            "labelled config map": {"kind": "ConfigMap"},
            "labelled event": {"kind": "Event"},
        }
        for name, options in cases.items():
            with self.subTest(case=name):
                host, stack = self.swept()
                value = self.known(stack, STORAGE_SECRET)
                host.listing = cluster_listing(listed_object(value, **options))
                self.module.collect_host(stack)
                stack.rescan()
                self.assertTrue(self.leaked(stack, STORAGE_SECRET))
                self.assertEqual([], stack.accepted)

    def test_only_the_exact_value_in_the_launchers_own_field_is_excused_and_every_other_place_of_the_pod_is_searched(self) -> None:
        def container(pod: dict[str, Any]) -> dict[str, Any]:
            return cast("dict[str, Any]", pod["spec"]["containers"][0])

        places: dict[str, Callable[[dict[str, Any], str], None]] = {
            "an annotation": lambda pod, value: pod["metadata"].update(annotations={"note": value}),
            "a label": lambda pod, value: pod["metadata"]["labels"].update(note=value),
            "the command": lambda pod, value: container(pod).update(command=["run", value]),
            "the arguments": lambda pod, value: container(pod).update(args=[f"--password={value}"]),
            "another environment value": lambda pod, value: container(pod)["env"].append({"name": "JAVA_OPTS", "value": value}),
            "the field of another of the values": lambda pod, value: container(pod)["env"].append({"name": "DATABASE_PASSWORD", "value": value}),
            "a part of a longer value": lambda pod, value: container(pod)["env"].append({"name": "AWS_SECRET_ACCESS_KEY", "value": f"url?key={value}"}),
            "the name of a field": lambda pod, value: container(pod)["env"].append({"name": value, "value": "x"}),
            "an ephemeral container": lambda pod, value: pod["spec"].update(
                ephemeralContainers=[{"name": "debug", "env": [{"name": "AWS_SECRET_ACCESS_KEY", "value": value}]}]
            ),
            "the status": lambda pod, value: pod["status"].update(message=value),
            "a field beside the environment": lambda pod, value: container(pod).update(workingDir=value),
        }
        for place, put in places.items():
            for held in (True, False):
                with self.subTest(place=place, also_in_its_own_field=held):
                    host, stack = self.swept()
                    value = self.known(stack, STORAGE_SECRET)
                    pod = listed_object(value if held else "none")
                    put(pod, value)
                    host.listing = cluster_listing(pod)
                    self.module.collect_host(stack)
                    stack.rescan()
                    self.assertTrue(self.leaked(stack, STORAGE_SECRET))
                    self.assertEqual(1 if held else 0, len(stack.accepted))

    def test_a_sweep_fails_while_a_job_pod_waits_or_is_in_an_unknown_phase_although_it_holds_no_value(self) -> None:
        for phase in ("Pending", "Unknown", ""):
            with self.subTest(phase=phase):
                record, _, _ = self.sweep(fixed(cluster_listing(listed_object(phase=phase))))
                self.assertIn(False, self.passed(record).values())

    def test_another_secret_in_a_running_job_pod_fails(self) -> None:
        for label in ("project key secret", "value of secrets/airbyte/admin.password", "value of .env"):
            with self.subTest(label=label):
                host, stack = self.swept()
                host.listing = cluster_listing(listed_object(self.known(stack, label)))
                self.module.collect_host(stack)
                self.assertTrue(self.leaked(stack, label))
                self.assertEqual([], stack.accepted)

    def test_a_value_that_a_running_job_pod_holds_and_that_is_also_elsewhere_fails(self) -> None:
        for where in ("another object", "journal", "standard error", "outside the objects"):
            with self.subTest(where=where):
                host, stack = self.swept()
                value = self.known(stack, DATABASE)
                others = [listed_object(value, kind="Event")] if where == "another object" else []
                host.listing = cluster_listing(listed_object(value, field=LAUNCHER_FIELDS[DATABASE]), *others)
                if where == "journal":
                    host.journal = f"k3s: {value}\n"
                if where == "standard error":
                    host.listing_error = f"Warning: {value}\n"
                if where == "outside the objects":
                    host.listing = host.listing.replace('"resourceVersion": ""', f'"resourceVersion": "{value}"')
                self.module.collect_host(stack)
                stack.rescan()
                self.assertTrue(self.leaked(stack, DATABASE))

    def test_a_listing_that_is_not_understood_or_a_failed_read_excuses_nothing(self) -> None:
        for name in ("not JSON", "cut short", "no list", "items no list", "text after it", "failed read"):
            with self.subTest(case=name):
                host, stack = self.swept()
                value = self.known(stack, STORAGE_ID)
                whole = cluster_listing(listed_object(value, field=LAUNCHER_FIELDS[STORAGE_ID]))
                host.listing = {
                    "not JSON": f"a line with {value}\n",
                    "cut short": whole[: whole.rindex("]")],
                    "no list": json.dumps(listed_object(value)),
                    "items no list": json.dumps({"items": {"a": listed_object(value)}}),
                    "text after it": whole + "more\n",
                    "failed read": whole,
                }[name]
                host.listing_code = 1 if name == "failed read" else 0
                _, failed = self.module.collect_host(stack)
                self.assertTrue(self.leaked(stack, STORAGE_ID))
                self.assertEqual([], stack.accepted)
                if name != "failed read":
                    self.assertIsNone(stack.leftover_job_pods)

    def test_a_value_learned_after_the_read_is_judged_by_the_same_rule(self) -> None:
        for phase, fails in (("Running", False), ("Failed", True)):
            with self.subTest(phase=phase):
                host, stack = self.swept()
                value = make_marker("urlsafe").value
                host.listing = cluster_listing(listed_object(value, phase=phase))
                self.module.collect_host(stack)
                self.assertEqual([], stack.leaks)
                stack.remember(STORAGE_SECRET, value)
                stack.rescan()
                stack.rescan()
                self.assertEqual(fails, self.leaked(stack, STORAGE_SECRET))
                self.assertEqual(0 if fails else 1, len(stack.accepted))

    def test_every_job_pod_that_does_not_run_is_counted_as_left_over_and_no_other_object(self) -> None:
        host, stack = self.swept()
        host.listing = cluster_listing(
            listed_object(phase="Succeeded"),
            listed_object(phase="Failed"),
            listed_object(phase="Running"),
            listed_object(phase="Pending"),
            listed_object(phase="Unknown"),
            listed_object(phase="Succeeded", labels={}),
            listed_object(phase="Failed", namespace="default"),
            listed_object(phase="Pending", kind="ConfigMap"),
        )
        self.module.collect_host(stack)
        self.assertEqual(4, stack.leftover_job_pods)

    def test_a_sweep_whose_only_hits_are_in_a_running_job_pod_passes_and_says_so_in_fixed_words(self) -> None:
        record, log, values = self.sweep(lambda values: cluster_listing(*(listed_object(values[label], field=LAUNCHER_FIELDS[label]) for label in LIMITED)))
        self.assertEqual({True}, set(self.passed(record).values()), record.observations)
        self.assertIn("no leftover job pod", self.passed(record))
        self.assertIn(self.module.RUNNING_POD_LIMIT, record.limits)
        self.assertIn("a Running Airbyte job pod", self.module.RUNNING_POD_LIMIT)
        sinks = flags_of(next(item for item in record.observations if item.case == "host sinks"))
        self.assertEqual([True, True, True], [held for name, held in sinks.items() if "stood under the limit" in name], sinks)
        written = json.dumps([str(item) for item in record.observations]) + json.dumps(record.limits) + "\n".join(log + record.commands)
        self.assertEqual([], [label for label, value in values.items() if value in written or label in written])

    def test_a_sweep_with_no_hit_in_a_job_pod_does_not_claim_the_limit(self) -> None:
        record, _, _ = self.sweep(lambda _values: cluster_listing(listed_object()))
        self.assertEqual({True}, set(self.passed(record).values()), record.observations)
        self.assertNotIn(self.module.RUNNING_POD_LIMIT, record.limits)

    def test_a_sweep_fails_on_an_ended_job_pod_that_holds_a_value_or_that_is_only_left_over(self) -> None:
        record, _, _ = self.sweep(lambda values: cluster_listing(listed_object(values[DATABASE], field=LAUNCHER_FIELDS[DATABASE], phase="Succeeded")))
        self.assertEqual((False, False), (self.passed(record)["host sinks"], self.passed(record)["no leftover job pod"]))
        record, _, _ = self.sweep(lambda _values: cluster_listing(listed_object(phase="Failed")))
        self.assertEqual((True, False), (self.passed(record)["host sinks"], self.passed(record)["no leftover job pod"]))
        record, _, _ = self.sweep(lambda _values: "no listing\n")
        self.assertFalse(self.passed(record)["no leftover job pod"])

    def test_the_runner_still_keeps_its_own_structural_rules(self) -> None:
        self.assertEqual([], self.module.guard_problems(Path(str(self.module.__file__)).read_text()))


def escaped(text: str, value: str) -> str:
    """``text`` with every ``value`` written as JSON may write it: each ``&`` as Go writes it, and the value's first character as its ``\\uXXXX`` code."""
    written = value.replace("&", "\\u0026")
    return text.replace(value, f"\\u{ord(written[0]):04x}{written[1:]}")


class DecodedStringsAreSearched(SweptCase):
    def judged(self, host: PodHost, stack: Any) -> None:
        self.module.collect_host(stack)
        stack.rescan()

    def test_a_value_that_json_writes_with_escapes_is_found_in_a_value_a_key_or_a_json_text_held_in_a_string(self) -> None:
        def annotation(value: str) -> str:
            pod = listed_object("none")
            pod["metadata"]["annotations"] = {"note": value}
            return escaped(cluster_listing(pod), value)

        def key(value: str) -> str:
            pod = listed_object("none")
            pod["metadata"]["annotations"] = {value: "x"}
            return escaped(cluster_listing(pod), value)

        def held_json(value: str) -> str:
            pod = listed_object("none")
            pod["metadata"]["annotations"] = {"applied": escaped(json.dumps({"password": value}), value)}
            return cluster_listing(pod)

        def event(value: str) -> str:
            return escaped(cluster_listing(listed_object(value, kind="Event")), value)

        for value in ("synthetic-marker-with-&-in-value", make_marker("urlsafe").value):
            for place, listing in (("annotation", annotation), ("key", key), ("JSON in a string", held_json), ("event", event)):
                with self.subTest(place=place, ampersand="&" in value):
                    host, stack = self.swept()
                    self.known(stack, "value of secrets/airbyte/admin.password", value)
                    host.listing = listing(value)
                    self.assertNotIn(value, host.listing)
                    self.judged(host, stack)
                    self.assertTrue(self.leaked(stack, "admin.password"))

    def test_the_excused_field_is_accepted_when_escaped_and_the_same_value_escaped_elsewhere_still_fails(self) -> None:
        host, stack = self.swept()
        value = self.known(stack, DATABASE, "synthetic-database-&-password")
        pod = listed_object(value, field=LAUNCHER_FIELDS[DATABASE])
        host.listing = escaped(cluster_listing(pod), value)
        self.judged(host, stack)
        self.assertEqual(([], 1), (stack.leaks, len(stack.accepted)))
        pod["metadata"]["annotations"] = {"note": value}
        host, stack = self.swept()
        stack.remember(DATABASE, value)
        host.listing = escaped(cluster_listing(pod), value)
        self.judged(host, stack)
        self.assertTrue(self.leaked(stack, DATABASE))

    def test_another_known_value_inside_the_excused_fields_own_value_fails(self) -> None:
        for inner_label in ("value of secrets/airbyte/admin.password", DATABASE, "project key secret"):
            with self.subTest(inner=inner_label):
                host, stack = self.swept()
                inner = make_marker("urlsafe").value
                outer = f"prefix-{inner}-suffix"
                stack.remember(STORAGE_SECRET, outer)
                stack.remember(inner_label, inner)
                host.listing = cluster_listing(listed_object(outer, field=LAUNCHER_FIELDS[STORAGE_SECRET]))
                self.judged(host, stack)
                self.assertTrue(self.leaked(stack, inner_label), stack.leaks)
                self.assertEqual(1, len(stack.accepted))

    def test_a_value_written_with_escapes_in_a_json_line_of_another_stream_is_found(self) -> None:
        for prefix in ("", "k3s-1  | ", "Nov 26 22:00:00 host k3s[1]: "):
            with self.subTest(prefix=prefix):
                host, stack = self.swept()
                value = self.known(stack, "value of secrets/airbyte/admin.password", "synthetic-marker-with-&-in-value")
                line = escaped(json.dumps({"level": "error", "message": f"refused {value} here"}), value)
                host.journal = f"a plain line\n{prefix}{line}\n"
                self.assertNotIn(value, host.journal)
                self.judged(host, stack)
                self.assertTrue(self.leaked(stack, "admin.password"))


class UnreadableAndUnfinished(SweptCase):
    def test_another_known_value_that_only_the_raw_writing_of_the_excused_field_holds_is_found(self) -> None:
        host, stack = self.swept()
        value = "synthetic-database-&-password"
        written = value.replace("&", "\\u0026")
        stack.remember(DATABASE, value)
        stack.remember("value of secrets/airbyte/admin.password", written[10:])
        listing = cluster_listing(listed_object(value, field=LAUNCHER_FIELDS[DATABASE]))
        host.listing = listing.replace(value, written)
        self.module.collect_host(stack)
        stack.rescan()
        self.assertTrue(self.leaked(stack, "admin.password"), stack.leaks)
        self.assertEqual(1, len(stack.accepted))

    def test_a_listing_with_an_item_that_is_no_whole_object_is_unreadable_and_fails_the_sweep(self) -> None:
        config_map = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "settings", "namespace": "airbyte"}, "data": {}}
        event = {"apiVersion": "v1", "kind": "Event", "metadata": {"name": "started", "namespace": "airbyte"}, "reason": "Started"}
        # Control: ConfigMaps and Events have no status, and a listing that holds them is read.
        record, _, _ = self.sweep(fixed(cluster_listing(listed_object(), config_map, event)))
        self.assertEqual({True}, set(self.passed(record).values()), record.observations)
        without = {key: {name: value for name, value in listed_object().items() if name != key} for key in ("kind", "metadata", "status")}
        broken: dict[str, Any] = {
            "null": None,
            "text": "a pod",
            "list": [],
            "no kind": without["kind"],
            "no metadata": without["metadata"],
            "pod with no status": without["status"],
            "metadata no object": listed_object() | {"metadata": "x"},
            "kind no text": listed_object() | {"kind": 7},
        }
        for name, item in broken.items():
            with self.subTest(item=name):
                record, _, _ = self.sweep(fixed(cluster_listing(listed_object(), cast("dict[str, Any]", item))))
                self.assertIn(False, self.passed(record).values())
                host, stack = self.swept()
                host.listing = cluster_listing(cast("dict[str, Any]", item))
                _, failed = self.module.collect_host(stack)
                self.assertIn("pods", failed)
                self.assertIsNone(stack.leftover_job_pods)

    def test_a_list_that_is_not_whole_is_unreadable_and_neither_passes_the_leftover_check_nor_starts_the_group(self) -> None:
        def listing(**changes: Any) -> Callable[[dict[str, str]], str]:
            document = {"apiVersion": "v1", "items": [], "kind": "List", "metadata": {"resourceVersion": ""}} | changes
            return fixed(json.dumps(document, indent=4) + "\n")

        partial = {
            "a continue token and items to come": listing(metadata={"continue": "eyJ2IjoibmV4dCJ9", "remainingItemCount": 3}),
            "a continue token only": listing(metadata={"continue": "eyJ2IjoibmV4dCJ9"}),
            "items to come only": listing(metadata={"remainingItemCount": 3}),
            "no metadata": fixed(json.dumps({"apiVersion": "v1", "items": [], "kind": "List"})),
            "metadata that is no object": listing(metadata=[]),
            "another kind": listing(kind="PodList"),
            "no kind": fixed(json.dumps({"apiVersion": "v1", "items": [], "metadata": {}})),
        }
        record, _, _ = self.sweep(listing())
        self.assertEqual({True}, set(self.passed(record).values()), "control: a whole empty list")
        for name, made in partial.items():
            with self.subTest(listing=name):
                record, _, _ = self.sweep(made)
                self.assertFalse(self.passed(record)["no leftover job pod"])
                self.assertFalse(self.passed(record)["ingestion group"])
                self.assertEqual([], self.last_host.group_commands(), "the group is not started on a listing that is not whole")
                host, stack = self.swept()
                host.listing = made({})
                _, failed = self.module.collect_host(stack)
                self.assertIn("pods", failed)
                self.assertIsNone(stack.leftover_job_pods)

    def test_a_search_that_cannot_finish_fails_the_sweep_with_its_record(self) -> None:
        record, _, _ = self.sweep(fixed(cluster_listing(listed_object(nested(30), kind="ConfigMap"))))
        self.assertFalse(self.passed(record)["host sinks"], record.observations)
        sinks = flags_of(next(item for item in record.observations if item.case == "host sinks"))
        self.assertFalse(sinks["no value was found"])


START = ["exec", "-T", "dagster_code_location", "python", "-m", "scripts.stack.groups", "up", "ingestion", "--deadline-seconds", "900"]


class IngestionGroupForTheSearch(SweptCase):
    def started_run(self) -> run_minimal.MinimalRun:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()
        run = run_minimal.MinimalRun(sinks_record(self.module), folder / "runs")
        run.start()
        return run

    def test_the_sweep_lists_the_pods_then_starts_the_group_before_its_other_reads_and_never_stops_it_or_deletes_anything(self) -> None:
        record, _, _ = self.sweep(lambda _values: cluster_listing())
        sent = self.last_host.sent
        (command,) = self.last_host.group_commands()
        self.assertEqual(START, command[-len(START) :])
        listings = [index for index, args in enumerate(sent) if args == PODS_READ]
        other_sink = next(index for index, args in enumerate(sent) if "logs" in args or args[:2] == TOP_FORM)
        self.assertEqual(2, len(listings), "the inventory before the start, and the sweep's own listing")
        (snapshot,) = self.last_host.snapshot_reads()
        self.assertTrue(listings[0] < snapshot < sent.index(command) < min(other_sink, listings[1]), (listings, snapshot, sent.index(command), other_sink))
        self.assertEqual([], [args for args in sent if {"down", "delete", "stop", "scale"} & set(args)])
        self.assertTrue(self.passed(record)["ingestion group"])

    def test_an_ended_job_pod_that_the_start_of_airbyte_removes_still_fails_the_check_from_the_inventory_before_it(self) -> None:
        for phase in ("Failed", "Succeeded"):
            with self.subTest(phase=phase):
                before = fixed(cluster_listing(listed_object("an-unused-value", phase=phase)))
                record, _, _ = self.sweep(before, after_start=fixed(cluster_listing()))
                self.assertFalse(self.passed(record)["no leftover job pod"])

    def test_the_inventory_before_the_start_is_searched_as_the_sweeps_own_listing_is(self) -> None:
        def holding(values: dict[str, str]) -> str:
            return cluster_listing(listed_object(values[LIMITED[0]], phase="Failed"))

        record, _, _ = self.sweep(holding, after_start=fixed(cluster_listing()))
        self.assertFalse(self.passed(record)["host sinks"])
        self.assertFalse(self.passed(record)["no command failed and no marker found"])

    def test_an_inventory_before_the_start_that_cannot_be_read_fails_the_sweep_although_the_later_listing_reads(self) -> None:
        record, _, _ = self.sweep(fixed("not a listing"), after_start=fixed(cluster_listing()))
        self.assertFalse(self.passed(record)["host sinks"])
        self.assertFalse(self.passed(record)["no leftover job pod"])

    def test_without_a_usable_inventory_airbyte_is_not_started_and_the_ended_pod_stays_for_the_next_look(self) -> None:
        held = cluster_listing(listed_object("an-unused-value", phase="Failed"))
        faults: dict[str, dict[str, Any]] = {
            "the read fails": {"listing_code": 1},
            "the listing is not understood": {"listing": "not a listing"},
        }
        for label, fault in faults.items():
            with self.subTest(label=label):
                record, _, _ = self.sweep(fixed(fault.get("listing", held)), after_start=fixed(cluster_listing()), listing_code=fault.get("listing_code", 0))
                self.assertEqual(([], []), (self.last_host.group_commands(), self.last_host.snapshot_reads()))
                self.assertEqual(fault.get("listing", held), self.last_host.listing)
                self.assertFalse(self.passed(record)["ingestion group"])
                self.assertFalse(self.passed(record)["no leftover job pod"])
                self.assertIn("host sinks", self.passed(record))
                self.assertNotIn(self.module.GROUP_LEFT_LIMIT, record.limits)

    def test_a_group_that_the_sweep_started_is_named_as_left_running_and_one_that_was_up_is_not(self) -> None:
        started, _, _ = self.sweep(lambda _values: cluster_listing())
        self.assertEqual(1, started.limits.count(self.module.GROUP_LEFT_LIMIT))
        every = (0, wanted_reply(sorted(SCALED)), "")
        nothing = (0, "groups: group ingestion is up: nothing to start\n", results.line("groups_up_nothing_to_start"))
        up, _, _ = self.sweep(lambda _values: cluster_listing(), nothing, wanted=every)
        self.assertNotIn(self.module.GROUP_LEFT_LIMIT, up.limits)
        self.assertTrue(self.passed(up)["ingestion group"])

    def test_the_starts_own_whole_reply_says_what_it_scaled_and_the_snapshot_before_it_only_when_there_is_no_whole_reply(self) -> None:
        """A snapshot from before the start can be stale: one that showed every workload running hid the warning although the start confirmed that it scaled
        one up from zero. The reply of the start decides, and the snapshot counts only for a reply that is not whole."""
        without_the_worker, everything = sorted(set(SCALED) - {"airbyte_worker"}), sorted(SCALED)
        lost = (255, "", "")
        for name, before, reply, left in (
            ("every workload wanted one, the start scaled the server", everything, rows_reply("groups_up_started", scaled=["airbyte_server"]), True),
            ("every workload wanted one, a scale was not confirmed", everything, rows_reply("group_error", unconfirmed=["airbyte_server"]), True),
            ("every workload wanted one, some not ready yet", everything, rows_reply("groups_up_started"), False),
            ("the worker wanted none, the start scaled nothing", without_the_worker, rows_reply("groups_up_nothing_to_start"), False),
            ("the worker wanted none, the start scaled it", without_the_worker, rows_reply("groups_up_started", scaled=["airbyte_worker"]), True),
            ("the worker wanted none, the reply was lost", without_the_worker, lost, True),
            ("every workload wanted one, the reply was lost", everything, lost, False),
        ):
            with self.subTest(before=name):
                record, _, _ = self.sweep(lambda _values: cluster_listing(), reply, wanted=(0, wanted_reply(before), ""))
                self.assertEqual(left, self.module.GROUP_LEFT_LIMIT in record.limits, record.limits)

    def test_a_start_that_the_admission_check_refused_is_recorded_as_not_started_and_never_as_left_running(self) -> None:
        record, _, _ = self.sweep(lambda _values: cluster_listing(), (75, "", results.line("groups_waits_memory")))
        self.assertFalse(self.passed(record)["ingestion group"])
        self.assertNotIn(self.module.GROUP_LEFT_LIMIT, record.limits)

    def test_a_start_that_the_command_refused_before_a_scale_is_recorded_as_a_refusal_and_never_as_left_running(self) -> None:
        """Round 3, finding 6: two replicas of the server ran before the sweep; the command refused the start and scaled nothing, and the record said that the
        group that the sweep started was left running. The command's own row for a refusal before any scale says that nothing was scaled."""
        for name, row in (
            ("two replicas", "groups_start_refused_scales_down"),
            ("reads that were not whole", "groups_start_refused_unread"),
            ("a workload that wants a replica", "groups_start_refused_live"),
        ):
            with self.subTest(refusal=name):
                record, _, _ = self.sweep(lambda _values: cluster_listing(), rows_reply(row), wanted=(0, wanted_reply(["airbyte_server"]), ""))
                self.assertFalse(self.passed(record)["ingestion group"])
                self.assertNotIn(self.module.GROUP_LEFT_LIMIT, record.limits)
                (case,) = [cast(Any, item) for item in record.observations if item.case == "ingestion group"]
                self.assertTrue(case.values["flags"]["the start was refused before it scaled anything"], case.observed)

    def test_a_start_that_failed_in_other_words_or_whose_end_was_lost_is_still_named_as_left_running(self) -> None:
        for name, reply in (
            ("a failure part way", rows_reply("group_error", scaled=["airbyte_server"])),
            ("a refusal in the old words", (3, "", "groups: refused: a workload of the group wants a replica\n")),
            ("a lost reply", (255, "", "")),
            ("a deadline", (124, "", "")),
        ):
            with self.subTest(end=name):
                record, _, _ = self.sweep(lambda _values: cluster_listing(), reply)
                self.assertFalse(self.passed(record)["ingestion group"])
                self.assertIn(self.module.GROUP_LEFT_LIMIT, record.limits)
                (case,) = [cast(Any, item) for item in record.observations if item.case == "ingestion group"]
                self.assertFalse(case.values["flags"]["the start was refused before it scaled anything"])

    def test_a_start_whose_report_contradicts_itself_is_no_start_and_is_named_as_left_running(self) -> None:
        code, out, err = rows_reply("groups_up_started", scaled=["airbyte_server"])
        for name, reply in (
            ("a workload that was scaled and not confirmed", rows_reply("groups_up_started", scaled=["airbyte_server"], unconfirmed=["airbyte_server"])),
            ("a workload that is named twice", (code, out, results.line("groups_scaled_from_zero_airbyte_server") + err)),
            ("a scaled workload beside nothing to start", rows_reply("groups_up_nothing_to_start", scaled=["airbyte_server"])),
        ):
            with self.subTest(reply=name):
                record, _, _ = self.sweep(lambda _values: cluster_listing(), reply)
                self.assertFalse(self.passed(record)["ingestion group"])
                self.assertIn(self.module.GROUP_LEFT_LIMIT, record.limits)

    def test_without_the_group_flag_neither_host_mode_starts_the_group_and_each_fails_for_it(self) -> None:
        record, _, _ = self.sweep(lambda _values: cluster_listing(), may_manage_group=False)
        self.assertEqual(([], []), (self.last_host.group_commands(), self.last_host.snapshot_reads()))
        self.assertFalse(self.passed(record)["ingestion group"])
        self.assertIn("host sinks", self.passed(record))
        self.assertNotIn(self.module.GROUP_LEFT_LIMIT, record.limits)
        host, _ = self.swept()
        host.configuration = {"AWS_PROFILE": "no-such-profile", "ENVIRONMENT": "dev", "S3_BUCKET": "example-bucket"}
        workload = self.started_run()
        with (
            mock.patch.object(self.module, "Remote", lambda: host),
            mock.patch.object(self.module, "workload_storage_cases"),
            mock.patch.object(self.module, "workload_openbao_cases"),
            mock.patch.object(self.module, "workload_grants", dict),
            mock.patch.object(self.module, "metadata_cases"),
        ):
            self.module.run_host_workload(workload, [], may_manage_group=False)
        self.assertEqual([], host.group_commands())
        self.assertFalse(self.passed(workload.record)["ingestion group"])

    def test_the_workload_mode_starts_nothing_and_names_the_pinned_image_when_the_host_does_not_hold_it(self) -> None:
        host, _ = self.swept()
        host.configuration = {"AWS_PROFILE": "no-such-profile", "ENVIRONMENT": "dev", "S3_BUCKET": "example-bucket"}
        host.image_reply = (1, "", "Error response from daemon: No such image\n")
        run, printed = self.started_run(), io.StringIO()
        with (
            mock.patch.object(self.module, "Remote", lambda: host),
            mock.patch.object(self.module, "committed_reference", lambda _name: "example.invalid/pinned@sha256:" + "a" * 64),
            contextlib.redirect_stderr(printed),
        ):
            self.module.run_host_workload(run, [], may_manage_group=True)
        self.assertEqual({run_minimal.IMAGES_CASE: False}, self.passed(run.record))
        self.assertIn("docker pull example.invalid/pinned@sha256:", printed.getvalue())
        self.assertEqual([["docker", "image", "inspect"]], [args[:3] for args in host.sent])

    def test_without_a_whole_list_of_the_wanted_workloads_the_group_is_not_started(self) -> None:
        marker = "synthetic_other_word"
        twice = '{"status": "ok", "workloads": [], "workloads": ["airbyte_server"]}'
        for name, reply in (
            ("the read fails", (1, '{"status": "failed"}\n', marker)),
            ("no k3s control", (1, '{"status": "no_k3s_control"}\n', "")),
            ("a stray line before the reply", (0, f"{marker}\n" + wanted_reply([]), "")),
            ("the list named twice", (0, twice, "")),
            ("a name of another form", (0, wanted_reply(["Not A Name"]), "")),
            ("a name that the chart does not scale", (0, wanted_reply(["airbyte_workr"]), "")),
            ("a name twice", (0, wanted_reply(["airbyte_worker", "airbyte_worker"]), "")),
            ("a lost call", (255, "", marker)),
        ):
            with self.subTest(fault=name):
                record, log, _ = self.sweep(lambda _values: cluster_listing(), wanted=reply)
                self.assertEqual([], self.last_host.group_commands())
                self.assertFalse(self.passed(record)["ingestion group"])
                self.assertIn("host sinks", self.passed(record))
                self.assertNotIn(self.module.GROUP_LEFT_LIMIT, record.limits)
                self.assertNotIn(marker, "\n".join(log) + json.dumps([item.observed for item in record.observations]))

    def test_a_reply_of_the_host_that_names_a_key_twice_is_read_as_no_reply(self) -> None:
        self.assertEqual({"workloads": []}, self.module.parse_json('{"workloads": []}'))
        self.assertEqual({}, self.module.parse_json('{"workloads": [{"name": "bronze"}, {"name": "silver"}], "workloads": [{"name": "bronze"}]}'))

    def test_a_cluster_listing_that_names_a_key_twice_is_not_judged(self) -> None:
        ended = cluster_listing(listed_object("an-unused-value", phase="Failed"))
        twice = ended.replace('"phase": "Failed"', '"phase": "Failed",\n                "phase": "Running"')
        self.assertNotEqual(ended, twice)
        self.assertIsNone(self.module.leftover_job_pods(twice))
        record, _, _ = self.sweep(fixed(twice), after_start=fixed(cluster_listing()))
        self.assertFalse(self.passed(record)["no leftover job pod"])
        self.assertEqual([], self.last_host.group_commands())

    def test_a_group_that_does_not_start_fails_the_sweep_and_the_sinks_are_searched_all_the_same(self) -> None:
        for code in (1, 75):
            with self.subTest(code=code):
                record, _, _ = self.sweep(lambda _values: cluster_listing(), (code, "", "groups: refused: GroupError\n"))
                self.assertFalse(self.passed(record)["ingestion group"])
                self.assertIn("host sinks", self.passed(record))
                self.assertIn(PODS_READ, self.last_host.sent)

    def test_the_workload_mode_starts_the_group_before_the_case_that_enters_a_pod_of_airbytes_server_and_leaves_it_running(self) -> None:
        host, _ = self.swept()
        host.configuration = {"AWS_PROFILE": "no-such-profile", "ENVIRONMENT": "dev", "S3_BUCKET": "example-bucket"}
        seen: list[int] = []
        run = self.started_run()
        with (
            mock.patch.object(self.module, "Remote", lambda: host),
            mock.patch.object(self.module, "workload_storage_cases"),
            mock.patch.object(self.module, "workload_openbao_cases"),
            mock.patch.object(self.module, "workload_grants", dict),
            mock.patch.object(self.module, "metadata_cases", lambda *_arguments: seen.append(len(host.group_commands()))),
        ):
            self.module.run_host_workload(run, [], may_manage_group=True)
        self.assertEqual([1], seen)
        (snapshot,) = host.snapshot_reads()
        (command,) = host.group_commands()
        self.assertLess(snapshot, host.sent.index(command))
        self.assertEqual(START, command[-len(START) :])
        self.assertIn(self.module.GROUP_LEFT_LIMIT, run.record.limits)


class MemoryPreflightOfTheLocalRun(unittest.TestCase):
    """One memory rule for every runner (owner, Nov 29 2026): the Docker daemon holds the memory limits of the services that the run starts and the host's
    reserve, never twice the limits, and a failed or unreadable ``docker info`` fails the check."""

    def held(self, code: int, out: str) -> bool:
        runner: Any = import_runner("secret_sinks")
        record = sinks_record(runner)
        stack = SimpleNamespace(record=record, execute_streams=lambda *_arguments, **_options: (code, out, ""))
        held: bool = runner.memory_check(stack, record)
        self.assertEqual([held], [item.passed for item in record.observations])
        return held

    def needed_bytes(self) -> int:
        limits = load_limits()
        started = sum(limits.services[name].memory_limit_mib for name in ("postgres", "openbao", "grafana", "nessie"))
        return (started + limits.host_reserve_mib) * 1024 * 1024

    def test_the_daemon_holds_the_limits_of_the_four_services_and_the_host_reserve(self) -> None:
        self.assertTrue(self.held(0, f"{self.needed_bytes()}\n"))
        self.assertFalse(self.held(0, f"{self.needed_bytes() - 1}\n"))

    def test_a_failed_or_unreadable_docker_info_fails_the_check(self) -> None:
        for label, code, out in (("failed", 1, f"{10**12}\n"), ("blank", 0, ""), ("not a number", 0, "lots\n"), ("two lines", 0, f"{10**12}\n1\n")):
            with self.subTest(label=label):
                self.assertFalse(self.held(code, out))


class PlacedBeforeTheFirstDeploy(unittest.TestCase):
    """What ``run_host_place`` leaves on a new host is what the first deploy takes: the placement's own command runs in a real shell on a folder of this
    computer, and the deploy's own code reads each file."""

    UNLOCK_LINE = re.compile(r"OPENBAO_UNLOCK_KEY=[0-9a-f]{64}\n")

    def setUp(self) -> None:
        self.module: Any = import_runner("secret_sinks")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()
        names = {"name": "live host", "project": "surgical_risk", "compose_directory": "/opt/platform/compose", "secrets_directory": "/opt/platform/secrets"}
        host = SimpleNamespace(**names, ports={}, run=self.on_this_computer)
        record = sinks_record(self.module)
        with mock.patch.object(self.module, "Remote", lambda: host), mock.patch.object(self.module, "finish"):
            self.module.run_host_place(record, [])
        self.assertTrue(all(item.passed for item in record.observations))
        self.root = self.folder / "opt" / "platform"
        self.placed = {str(path.relative_to(self.root)) for path in self.root.rglob("*") if path.is_file()}

    def on_this_computer(self, args: list[str], *, stdin: str | None = None, **_options: Any) -> tuple[int, str]:
        words = [word.replace("/opt/platform", str(self.folder / "opt" / "platform")) for word in args]
        done = run_command("sh", ["-c", 'exec "$@"', "sh", *words], input_text=stdin, timeout=30)
        return done.returncode, done.stdout

    def test_the_licence_is_left_to_its_own_intake(self) -> None:
        """The deploy takes a licence only as ``place_aistor_licence`` leaves it (root, mode 0400, a real licence), and a new host has none yet."""
        self.assertIn("aistor/licence", next(entry for entry in INPUTS if entry.name == "aistor_licence").patterns)
        self.assertNotIn("secrets/aistor/licence", self.placed)

    def test_every_placed_file_is_one_that_the_deploy_keeps_and_gives_its_owner_and_mode(self) -> None:
        store = shared_module("secret_files")
        owner = (os.getuid(), os.getgid())
        secrets_folder = self.root / "secrets"
        postgres = {f"postgres/{name}.password" for name in ("postgres", *listed_names(ROOT / "compose" / "postgres_tools.txt"))}
        airbyte = {f"airbyte/{name}" for name in airbyte_secrets.GENERATED}
        alone = {"aistor/root_user", "aistor/root_password", "airbyte/secret_access_key", "grafana/admin.password"}
        expected = {".env", *(f"secrets/{name}" for name in {"openbao/bootstrap.secret_id", *postgres, *airbyte, *alone})}
        self.assertEqual(expected, self.placed)
        before = {name: (self.root / name).read_text() for name in self.placed}
        self.assertRegex(before[".env"], self.UNLOCK_LINE)
        self.assertEqual([], [name for name, text in before.items() if name != ".env" and text != text.strip()], "a reader trims what stands around a value")
        self.assertTrue(bootstrap.prepare(secrets_folder, self.root / ".env", owner, check_only=False))
        passwords = store.PasswordStore.in_secrets(secrets_folder)
        for name in sorted(postgres):
            passwords.protect(Path(name).name.removesuffix(".password"), owner)
        self.assertEqual([], airbyte_secrets.SecretFiles(secrets_folder).ensure_generated(owner)[0])
        for name in sorted(alone):
            store.read_file(secrets_folder / name, name)
            store.set_access(secrets_folder / name, owner)
        self.assertEqual(before, {name: (self.root / name).read_text() for name in self.placed}, "the deploy keeps every marker")
        self.assertEqual([], [name for name in self.placed - {".env"} if store.access_differs(self.root / name, owner)])


class PublicAddress(HostCase):
    def access(
        self, *, instance: tuple[int, str] = (0, f"{INSTANCE}\n"), answer: tuple[int, str] = (0, json.dumps([PUBLIC])), open_ports: tuple[int, ...] = ()
    ) -> Any:
        sent: list[list[str]] = []
        local: list[list[str]] = []
        probed: list[tuple[str, int]] = []

        class Target(FakeHost):
            address = PEER
            configuration = {"AWS_PROFILE": "project-profile", "AWS_REGION": "us-west-2", "ENVIRONMENT": "dev"}

            def capture(self, args: list[str], **options: Any) -> tuple[int, str, str]:
                sent.append(list(args))
                if args == ["cat", "/var/lib/cloud/data/instance-id"]:
                    return instance[0], instance[1], ""
                return 28, "", ""

        def here(args: list[str], **options: Any) -> tuple[int, str, str]:
            local.append(list(args))
            return answer[0], answer[1], ""

        def probe(address: str, port: int) -> bool:
            probed.append((address, port))
            return (address == PEER and port in (22, 9440)) or (address == PUBLIC and port in open_ports)

        target = Target(self.tree, {})
        record = sinks_record(self.module)
        original = self.module.Stack

        def stack(chosen: Any, kept: run_minimal.MinimalRecord, log: list[str]) -> Any:
            made = original(chosen, kept, log)
            made.local_capture = here
            return made

        with (
            mock.patch.object(self.module, "Remote", lambda: target),
            mock.patch.object(self.module, "probe_port", probe),
            mock.patch.object(self.module, "Stack", stack),
        ):
            self.module.run_host_access(record, [])
        cases = {item.case: item for item in record.observations}
        return cases, sent, local, probed

    def test_ec2_is_asked_with_the_project_profile_for_the_instance_that_the_host_names_and_its_ports_are_probed(self) -> None:
        cases, sent, local, probed = self.access()
        self.assertTrue(cases["public address"].passed, cases["public address"].observed)
        self.assertTrue(cases["no command failed and no marker found"].passed)
        self.assertEqual(
            local,
            [
                [
                    "aws",
                    "ec2",
                    "describe-instances",
                    "--instance-ids",
                    INSTANCE,
                    "--query",
                    "Reservations[].Instances[].PublicIpAddress",
                    "--output",
                    "json",
                    "--profile",
                    "project-profile",
                    "--region",
                    "us-west-2",
                ]
            ],
        )
        self.assertFalse(any("169.254.169.254" in word for args in sent for word in args))
        self.assertTrue({(PUBLIC, 22), (PUBLIC, 5432), (PUBLIC, 9459)} <= set(probed))

    def test_a_port_that_answers_on_the_public_address_fails(self) -> None:
        cases = self.access(open_ports=(9440,))[0]
        self.assertFalse(cases["public address"].passed)
        self.assertEqual(
            (True, False), (flags_of(cases["public address"])["the public address was read"], flags_of(cases["public address"])["no port answers on it"])
        )

    def test_an_instance_id_that_cannot_be_read_fails_and_ec2_is_not_asked(self) -> None:
        for instance in ((1, f"{INSTANCE}\n"), (0, ""), (0, "i-xyz\n"), (0, f"{INSTANCE} --profile other\n")):
            with self.subTest(instance=instance):
                cases, _, local, probed = self.access(instance=instance)
                self.assertFalse(cases["public address"].passed)
                self.assertFalse(flags_of(cases["public address"])["the public address was read"])
                self.assertEqual(local, [])
                self.assertEqual({address for address, _ in probed}, {PEER})

    def test_an_answer_that_is_not_one_ipv4_address_fails(self) -> None:
        answers = ((255, ""), (255, json.dumps([PUBLIC])), (0, ""), (0, "[]"), (0, "[null]"), (0, json.dumps([PUBLIC, "203.0.113.8"])),
                   (0, json.dumps(PUBLIC)), (0, json.dumps(["host.example"])), (0, json.dumps(["2001:db8::1"])), (0, json.dumps([3])))  # fmt: skip
        for answer in answers:
            with self.subTest(answer=answer):
                cases, _, _, probed = self.access(answer=answer)
                self.assertFalse(cases["public address"].passed)
                self.assertEqual({address for address, _ in probed}, {PEER})

    def test_a_failed_aws_call_is_a_failed_command_of_the_run(self) -> None:
        cases = self.access(answer=(255, ""))[0]
        self.assertFalse(cases["no command failed and no marker found"].passed)


# A program of each name as the probes' shell finds it: ``timeout`` runs the command that follows its seconds, as the computer of the tests has none.
TIMEOUT_STAND_IN = '#!/bin/sh\nshift\nexec "$@"\n'
TIMEOUT_RUNS_OUT = "#!/bin/sh\nexit 124\n"


class ReachOfTheInstanceMetadata(unittest.TestCase):
    """The probes of the instance metadata run here, by the real shell, against a port of this computer. Only a connect that failed is no reach: a program
    that is missing and a connection that was made and gave nothing are failures of the check."""

    def setUp(self) -> None:
        self.module: Any = import_runner("secret_sinks")
        self.programs = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="metadata_")))
        self.enterContext(mock.patch.object(self.module, "committed_reference", return_value="stand-in"))

    def program(self, name: str, text: str | None = None) -> None:
        """Put the program ``name`` where the probe finds it: the computer's own, or one that holds ``text``."""
        path = self.programs / name
        if text is None:
            path.symlink_to(str(shutil.which(name)))
        else:
            path.write_text(text)
            path.chmod(0o755)

    def ended(self, port: int) -> dict[str, bool]:
        """Whether each metadata case passes with a probe that asks ``port`` of this computer."""

        def here(words: list[str], **_: Any) -> tuple[int, str]:
            script = shlex.split(words[-1])[-1] if "kubectl" in words[-1] else words[-1]
            for given, taken in (("http://169.254.169.254/", f"http://127.0.0.1:{port}/"), ("169.254.169.254/80", f"127.0.0.1/{port}")):
                script = script.replace(given, taken)
            self.assertNotIn("169.254", script)
            done = run_command("/bin/sh", ["-c", script], timeout=30, env={"PATH": str(self.programs)})
            return done.returncode, done.stdout + done.stderr

        record = sinks_record(self.module)
        target = SimpleNamespace(run=here, ask=lambda *_arguments, asks, **_: (1, "", [True for _ in asks]))
        with mock.patch.object(self.module, "one_off", lambda _run, _target, words, send: send(words(SimpleNamespace(name="stand-in", label="a=b")))):
            self.module.metadata_cases(SimpleNamespace(record=record), target)
        self.assertTrue(in_form(record))
        names = {"metadata from the host network": "network", "metadata from an Airbyte pod": "pod"}
        return {names[item.case]: item.passed for item in record.observations if item.case in names}

    def closed_port(self) -> int:
        with socket.socket() as held:
            held.bind(("127.0.0.1", 0))
            return int(held.getsockname()[1])

    def test_a_refused_connect_is_no_reach(self) -> None:
        for name in ("curl", "bash"):
            self.program(name)
        self.program("timeout", TIMEOUT_STAND_IN)
        self.assertEqual({"network": True, "pod": True}, self.ended(self.closed_port()))

    def test_a_missing_program_is_no_refusal(self) -> None:
        self.program("curl")
        self.program("bash")
        self.assertEqual({"network": False, "pod": False}, self.ended(self.closed_port()), "no timeout")
        (self.programs / "curl").unlink()
        self.program("timeout", TIMEOUT_STAND_IN)
        self.assertEqual({"network": False, "pod": True}, self.ended(self.closed_port()), "no curl")

    def test_a_connection_that_was_made_is_a_reach_whatever_it_gave(self) -> None:
        for name in ("curl", "bash"):
            self.program(name)
        self.program("timeout", TIMEOUT_STAND_IN)
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()

            def closing() -> None:
                for _ in range(2):
                    listener.accept()[0].close()

            answering = threading.Thread(target=closing, daemon=True)
            answering.start()
            found = self.ended(listener.getsockname()[1])
            answering.join(10)
        self.assertEqual({"network": False, "pod": False}, found)

    def test_a_connect_that_did_not_end_in_its_time_is_no_reach_for_the_pod(self) -> None:
        for name in ("curl", "bash"):
            self.program(name)
        self.program("timeout", TIMEOUT_RUNS_OUT)
        self.assertTrue(self.ended(self.closed_port())["pod"])

    def test_a_port_is_closed_only_when_its_connect_was_refused_dropped_or_found_no_way(self) -> None:
        for code, closed in ((errno.ECONNREFUSED, True), (errno.EAGAIN, True), (errno.EHOSTUNREACH, True), (errno.EMFILE, False), (errno.EPERM, False)):
            with self.subTest(errno.errorcode[code]):
                probe = mock.MagicMock()
                probe.__enter__.return_value.connect_ex.return_value = code
                with mock.patch.object(self.module.socket, "socket", return_value=probe):
                    if closed:
                        self.assertFalse(self.module.probe_port("192.0.2.1", 22))
                    else:
                        self.assertRaises(OSError, self.module.probe_port, "192.0.2.1", 22)


if __name__ == "__main__":
    unittest.main()
