"""The five host runners treat a read that failed as a failure and never as an answer (fix round 3, recheck 2 of d3cdebe).

The runners stay untracked, so each test skips when its runner is not on this machine. Docker, SSH, Ansible and the host are stand-ins: no cloud, Docker or
Spark runs here.

Failure modes covered here:

- Two failed reads of a start time compare equal, so "the container was not started again" passes when Docker answered neither read (Caddy, Nessie, monitoring).
- Tailscale's status is parsed from a read that exited 255, so a failed read that printed valid JSON gives the host's name and address.
- A failed listing reads as "none left" (``remove_project``), and a cleanup that left something is only text in the record (Caddy), so the run passes with a
  leftover.
- A diagnostic read that failed reads as "the password is absent from it" (Nessie).
- The guard line of the Caddy service is matched in the merged output of Compose, which also holds Compose's own warnings that name the variable, and the
  Ansible recap is read from the merged output, so a warning on standard error forges it (Caddy, OpenBao).
- Secret ID files that read as empty twice are "kept" (OpenBao).
"""

from __future__ import annotations

import ipaddress
import json
import re
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.project_config import ROOT
from tests.e2e.run_record import Observation, Record
from tests.fast import docker_gate, local_secrets, run_minimal, run_registry
from tests.fast.test_runner_stdout_alone import WARNING, Noisy, own_stack, runner

E2E = Path(__file__).resolve().parents[1] / "e2e"
# The stack runners that still take this file's old record; all four moved to the minimal record (Caddy with the record load lane, the others with D2).
RUNNERS: tuple[str, ...] = ()


def record_in(folder: Path) -> run_registry.Registry:
    """A run record in ``folder``: a deploy of the run goes through the Docker step gate, which takes it (rule G1)."""
    return run_registry.Registry(folder, "0a1b2c3d")


def record(name: str = "") -> Record:
    """A record of a run that has made one passing observation: a cleanup of a run that saw nothing adds a failing one first. ``name`` is the runner of the
    minimal form that checks into it; with none, it is the record of a runner that is not in that form."""
    run: Record = (
        run_minimal.MinimalRecord(
            feature="x", slug=name, rerun="x", sources=(Path(str(runner(name).__file__)),), gated=getattr(runner(name), "GATED_CHECKS", None)
        )
        if name
        else Record(feature="x", slug="x", rerun="x")
    )
    run.expect("the run saw its resources", "run", "it did", "it did", True)
    return run


def added(run: Record) -> list[Observation]:
    """The observations that came after the fixture's own."""
    return run.observations[1:]


def failed(run: Record) -> list[str]:
    return [item.case for item in run.observations if not item.passed]


def only(run: Record, case: str) -> Any:
    return next(item for item in run.observations if item.case == case)


class DockerOfThisComputer:
    """The Docker of this computer, called through ``run_command``. ``items`` holds each kind's names. ``fails`` lists the calls that fail with exit 1."""

    def __init__(self, items: dict[str, list[str]] | None = None, *, fails: tuple[str, ...] = (), after: int = 0, stubborn: bool = False) -> None:
        self.items = {"containers": [], "volumes": [], "networks": []} if items is None else items
        self.fails = fails
        self.after = after
        self.stubborn = stubborn
        self.listings = 0
        self.calls: list[list[str]] = []

    def __call__(self, program: str, arguments: list[str], **_: object) -> SimpleNamespace:
        self.calls.append(arguments)
        kind = {"ps": "containers", "volume": "volumes", "network": "networks"}.get(arguments[0])
        if "--filter" in arguments and kind is not None:
            self.listings += 1
            if kind in self.fails and self.listings > self.after:
                return SimpleNamespace(returncode=1, stdout="", stderr="Cannot connect to the Docker daemon")
            return SimpleNamespace(returncode=0, stdout="".join(f"{name}\n" for name in self.items[kind]), stderr="")
        if arguments[0] == "rm":
            kind = "containers"
        elif arguments[:2] == ["volume", "rm"]:
            kind = "volumes"
        elif arguments[:2] == ["network", "rm"]:
            kind = "networks"
        else:
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if not self.stubborn:
            self.items[kind] = []
        return SimpleNamespace(returncode=1 if self.stubborn else 0, stdout="", stderr="")


def call_remove_project(module: ModuleType, docker: DockerOfThisComputer) -> bool:
    arguments = ["p2_x", []]
    with mock.patch.object(module, "run_command", docker):
        found: bool = module.remove_project(*arguments)
    return found


class RemovedProject(unittest.TestCase):
    def test_a_project_with_nothing_left_reads_as_removed(self) -> None:
        for name in RUNNERS:
            module = runner(name)
            with self.subTest(runner=name):
                self.assertTrue(call_remove_project(module, DockerOfThisComputer()))

    def test_a_project_with_resources_is_removed_and_reads_as_removed(self) -> None:
        for name in RUNNERS:
            module = runner(name)
            with self.subTest(runner=name):
                docker = DockerOfThisComputer({"containers": ["c1"], "volumes": ["v1"], "networks": ["n1"]})
                self.assertTrue(call_remove_project(module, docker))
                self.assertTrue(any(call[0] == "rm" for call in docker.calls))

    def test_a_resource_that_is_refused_reads_as_left(self) -> None:
        for name in RUNNERS:
            module = runner(name)
            with self.subTest(runner=name):
                docker = DockerOfThisComputer({"containers": ["c1"], "volumes": ["v1"], "networks": ["n1"]}, stubborn=True)
                self.assertFalse(call_remove_project(module, docker))

    def test_a_listing_that_fails_does_not_read_as_none_left(self) -> None:
        for name in RUNNERS:
            module = runner(name)
            for kind in ("containers", "volumes"):
                with self.subTest(runner=name, kind=kind):
                    self.assertFalse(call_remove_project(module, DockerOfThisComputer(fails=(kind,))))

    def test_a_listing_that_fails_only_in_the_check_after_the_removal_does_not_read_as_none_left(self) -> None:
        for name in RUNNERS:
            module = runner(name)
            first_pass = 3
            with self.subTest(runner=name):
                docker = DockerOfThisComputer({"containers": ["c1"], "volumes": [], "networks": []}, fails=("containers",), after=first_pass)
                self.assertFalse(call_remove_project(module, docker))


def inspect_answers(before: tuple[int, str], after: tuple[int, str], *, id_text: str = "cd" * 32) -> Callable[[list[str]], tuple[int, str]]:
    """A target whose ``docker inspect`` gives ``before`` until the stack is started again (``compose up``) and ``after`` from then on."""
    state = {"started_again": False}

    def answer(args: list[str]) -> tuple[int, str]:
        if "compose" in args and "ps" in args:
            return 0, f"{id_text}\n"
        if "compose" in args and "up" in args:
            state["started_again"] = True
            return 0, ""
        if "inspect" in args:
            return after if state["started_again"] else before
        return 0, ""

    return answer


GOOD = (0, "2026-11-25T00:00:00Z\n")
OTHER = (0, "2026-11-25T00:00:09Z\n")
ID = "0123456789abcdef" * 4


def shaped(name: str, answer: tuple[int, str], identifier: str = ID) -> tuple[int, str]:
    """The answer of ``docker inspect`` in the form that the runner's format asks for: the monitoring runner asks for the ID and the start time."""
    code, text = answer
    return (code, f"{identifier} {text}") if name == "stack_monitoring" and text.strip() else answer


UNREAD_CASES = {
    "exit 1, no text": (1, ""),
    "exit 255, a timestamp": (255, "2026-11-25T00:00:00Z\n"),
    "exit 0, no text": (0, ""),
    "exit 0, blank": (0, "\n"),
}


class StartTimes(unittest.TestCase):
    """Two reads of a start time compare only when both succeeded and printed something."""

    def caddy_local(self, module: Any) -> Any:
        """A local run of the Caddy runner with its own registry: a later start launches under the names that the run marked (design M4)."""
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_local_"))), "0a1b2c3d")
        local = module.LocalRun(SimpleNamespace(token=registry.run, registry=registry))
        local.register_project()
        for entry in local.compose_entries:
            registry.clear(entry)
        return local

    def second_start(self, name: str, first: tuple[int, str], second: tuple[int, str]) -> Record:
        module = runner(name)
        run = record("" if name == "stack_caddy" else name)
        listed = {"id_text": ID} if name == "stack_caddy" else {}
        target = Noisy(inspect_answers(shaped(name, first), shaped(name, second), **listed))
        if name == "stack_caddy":
            stack = module.Stack(target, run, ["docker", "compose"])
            module.second_start_case(stack, self.caddy_local(module), stack.container())
        elif name == "stack_nessie":
            with own_stack(module):
                module.idempotence(module.Stack(target, run))
        else:
            with own_stack(module):
                module.idempotence_case(module.Stack(target, run, "0a1b2c3d"))
        return run

    def case_name(self, name: str) -> str:
        return "second start of the stack" if name != "stack_caddy" else "second start"

    def test_a_start_time_that_is_read_twice_and_is_the_same_passes(self) -> None:
        for name in ("stack_caddy", "stack_nessie", "stack_monitoring"):
            with self.subTest(runner=name):
                self.assertEqual(failed(self.second_start(name, GOOD, GOOD)), [])

    def test_a_start_time_that_changed_fails(self) -> None:
        for name in ("stack_caddy", "stack_nessie", "stack_monitoring"):
            with self.subTest(runner=name):
                self.assertEqual(failed(self.second_start(name, GOOD, OTHER)), [self.case_name(name)])

    def test_two_reads_that_both_failed_do_not_pass_as_unchanged(self) -> None:
        for name in ("stack_caddy", "stack_nessie", "stack_monitoring"):
            for label, answer in UNREAD_CASES.items():
                with self.subTest(runner=name, answer=label):
                    self.assertEqual(failed(self.second_start(name, answer, answer)), [self.case_name(name)])

    def test_one_read_that_failed_does_not_pass_whatever_the_other_gave(self) -> None:
        for name in ("stack_caddy", "stack_nessie", "stack_monitoring"):
            for label, answer in UNREAD_CASES.items():
                with self.subTest(runner=name, answer=label, side="first"):
                    self.assertEqual(failed(self.second_start(name, answer, GOOD)), [self.case_name(name)])
                with self.subTest(runner=name, answer=label, side="second"):
                    self.assertEqual(failed(self.second_start(name, GOOD, answer)), [self.case_name(name)])

    def test_the_observation_names_no_timestamp(self) -> None:
        for name in ("stack_caddy", "stack_nessie", "stack_monitoring"):
            with self.subTest(runner=name):
                run = self.second_start(name, GOOD, GOOD)
                self.assertNotIn("2026-11-25", only(run, self.case_name(name)).observed)

    def test_a_container_that_cannot_be_listed_does_not_pass_in_the_caddy_runner_although_both_start_reads_agree(self) -> None:
        module = runner("stack_caddy")
        run = record()
        inspected = inspect_answers(GOOD, GOOD)
        stack = module.Stack(Noisy(lambda args: (0, "") if "compose" in args and "ps" in args else inspected(args)), run, ["docker", "compose"])
        module.second_start_case(stack, self.caddy_local(module), stack.container())
        self.assertEqual(failed(run), ["second start"])

    def test_a_service_with_no_container_does_not_pass_in_the_monitoring_runner(self) -> None:
        module = runner("stack_monitoring")
        run = record("stack_monitoring")
        with own_stack(module):
            module.idempotence_case(module.Stack(Noisy(lambda args: (0, "") if "compose" in args and "ps" in args else (1, "")), run, "0a1b2c3d"))
        self.assertEqual(failed(run), ["second start of the stack"])


class CaddyRestart(unittest.TestCase):
    def restart(self, answer: Callable[[list[str]], tuple[int, str]]) -> Record:
        module = runner("stack_caddy")
        run = record()
        stack = module.Stack(Noisy(answer), run, ["docker", "compose"])
        with (
            mock.patch.object(module.Stack, "wait_healthy", return_value=1.0),
            mock.patch.object(module, "start_standins"),
            mock.patch.object(module, "authority", return_value="root"),
        ):
            module.restart_cases(stack, [], {}, SimpleNamespace(name="down"), "root")
        return run

    def test_the_same_container_after_the_restart_passes(self) -> None:
        self.assertEqual(failed(self.restart(lambda args: (0, f"{ID}\n") if "ps" in args else (0, ""))), [])

    def test_a_container_that_cannot_be_listed_is_not_the_same_container(self) -> None:
        self.assertEqual(failed(self.restart(lambda args: (0, ""))), ["restart"])
        self.assertEqual(failed(self.restart(lambda args: (1, "") if "ps" in args else (0, ""))), ["restart"])


def tailscale(code: int, text: str) -> tuple[ModuleType, Any]:
    module = runner("stack_caddy")
    target = Noisy(lambda args: (code, text), warning="")
    return module, target


STATUS = json.dumps({"Self": {"DNSName": "h.ts.net.", "TailscaleIPs": ["100.1.1.1", "fd7a::1"]}}) + "\n"


class TailscaleFacts(unittest.TestCase):
    def facts(self, code: int, text: str) -> tuple[Any, Record]:
        module, target = tailscale(code, text)
        run = record()
        return module.host_facts(target, run), run

    def test_a_status_from_a_read_that_exited_0_gives_the_name_and_the_address(self) -> None:
        found, run = self.facts(0, STATUS)
        self.assertEqual(found, ("h.ts.net", "100.1.1.1"))
        self.assertEqual(failed(run), [])

    def test_a_status_from_a_read_that_failed_gives_nothing_although_it_is_valid_json(self) -> None:
        for code in (1, 255):
            with self.subTest(code=code):
                found, run = self.facts(code, STATUS)
                self.assertIsNone(found)
                self.assertEqual(failed(run), ["host's Tailscale facts"])

    def test_an_empty_or_unparseable_or_incomplete_status_gives_nothing(self) -> None:
        for text in (
            "",
            "\n",
            "not json",
            "{}",
            '{"Self": {"DNSName": "h.ts.net."}}',
            '{"Self": {"DNSName": "h.ts.net.", "TailscaleIPs": ["fd7a::1"]}}',
            "[]",
            "null",
        ):
            with self.subTest(text=text):
                found, run = self.facts(0, text)
                self.assertIsNone(found)
                self.assertEqual(failed(run), ["host's Tailscale facts"])


class TargetWithSplit:
    """A target whose ``split`` gives the exit code, the standard output and the standard error that ``respond`` makes from the command."""

    name = "local Docker"

    def __init__(self, respond: Callable[[list[str]], tuple[int, str, str]]) -> None:
        self.respond = respond
        self.calls: list[list[str]] = []

    def split(self, args: list[str], *, timeout: float = 0) -> tuple[int, str, str]:
        self.calls.append(args)
        return self.respond(args)

    def run(self, args: list[str], *, timeout: float = 0) -> tuple[int, str]:
        code, out, err = self.split(args, timeout=timeout)
        return code, out + err

    def read(self, args: list[str], *, timeout: float = 0) -> tuple[int, str]:
        code, out, _ = self.split(args, timeout=timeout)
        return code, out


WILDCARD = str(ipaddress.ip_address(0))
ADDRESS_LINE = "caddy: TS_ADDRESS must be the host's Tailscale address"
IPV4_LINE = "caddy: TS_ADDRESS is not an IPv4 address"
NAME_LINE = "caddy: TS_HOST_NAME is not a lower case host name"
NAME_PATTERN = re.compile(r"[a-z0-9]([a-z0-9.-]*[a-z0-9])?")
ADDRESS_PATTERN = re.compile(r"[0-9]{1,3}(\.[0-9]{1,3}){3}")


def guard(command: list[str]) -> tuple[str, str]:
    """What the service's command does with the two settings: the guard line it prints on stderr, or the line of Caddy's start."""
    values = {item.split("=", 1)[0]: item.split("=", 1)[1] for item in command if re.fullmatch(r"TS_[A-Z_]+=.*", item)}
    address, name = values.get("TS_ADDRESS", "100.64.0.1"), values.get("TS_HOST_NAME", "host.ts.net")
    if address in ("", WILDCARD) or address.startswith("127."):
        return "guard", ADDRESS_LINE
    if not ADDRESS_PATTERN.fullmatch(address):
        return "guard", IPV4_LINE
    if not NAME_PATTERN.fullmatch(name):
        return "guard", NAME_LINE
    return "start", "serving initial configuration"


def one_offs() -> SimpleNamespace:
    """The local run of the Caddy runner as its refusal cases use it: each one-off has a name, and its command is run as given."""
    return SimpleNamespace(
        project="p2_caddy_x",
        compose_entries=[],
        registry=SimpleNamespace(owns=lambda entry: True),
        one_off=lambda label=None: SimpleNamespace(name="p2_caddy_x-oneoff"),
        launched=lambda command, *entries: command(),
    )


class GuardLines(unittest.TestCase):
    """The refusal cases match the fixed guard line, as a whole line of standard error, for the setting that was made unusable."""

    def run_cases(self, respond: Callable[[list[str], str, str], tuple[int, str, str]]) -> Record:
        module = runner("stack_caddy")
        run = record()

        def answer(args: list[str]) -> tuple[int, str, str]:
            kind, line = guard(args)
            return respond(args, kind, line)

        stack = module.Stack(TargetWithSplit(answer), run, ["docker", "compose"])
        module.refusal_cases(stack, one_offs())
        return run

    def service(self, args: list[str], kind: str, line: str) -> tuple[int, str, str]:
        return (1, "", line + "\n") if kind == "guard" else (0, "", line + "\n")

    def test_the_service_file_prints_the_three_fixed_lines(self) -> None:
        text = (ROOT / "compose" / "services" / "caddy.yml").read_text()
        for line in (ADDRESS_LINE, IPV4_LINE, NAME_LINE):
            self.assertIn(f'echo "{line}" >&2', text)

    def test_the_service_that_prints_its_line_on_stderr_passes_every_case(self) -> None:
        run = self.run_cases(self.service)
        self.assertEqual(failed(run), [])
        self.assertEqual(len(added(run)), 10)

    def test_a_warning_of_compose_beside_the_guard_line_is_no_refusal_of_the_guard(self) -> None:
        """The one-off runs with ``--progress quiet``, so its whole reply is the guard's row alone (rule E9.9 b): a line of Compose beside the row is no whole
        reply and passes no case, and the same row alone passes every one."""
        run = self.run_cases(lambda args, kind, line: (1, "", f'time="x" level=warning msg="The \\"TS_ADDRESS\\" variable is not set"\n{line}\n'))
        self.assertEqual(len(failed(run)), 10)
        self.assertEqual(failed(self.run_cases(self.service)), [])

    def test_a_compose_warning_that_names_the_variable_is_not_the_guard_line(self) -> None:
        run = self.run_cases(lambda args, kind, line: (1, "", 'level=warning msg="The \\"TS_ADDRESS\\" variable is not set. TS_HOST_NAME too"\n'))
        self.assertEqual(len(failed(run)), 10)

    def test_the_guard_line_on_standard_output_does_not_pass(self) -> None:
        run = self.run_cases(lambda args, kind, line: (1, line + "\n", ""))
        self.assertEqual(len(failed(run)), 10)

    def test_a_line_that_only_contains_the_guard_line_does_not_pass(self) -> None:
        run = self.run_cases(lambda args, kind, line: (1, "", f"error: {line}\n"))
        self.assertEqual(len(failed(run)), 10)

    def test_the_line_of_another_guard_does_not_pass(self) -> None:
        run = self.run_cases(lambda args, kind, line: (1, "", f"{NAME_LINE if line != NAME_LINE else IPV4_LINE}\n"))
        self.assertEqual(len(failed(run)), 10)

    def test_a_start_of_caddy_or_a_repeated_value_or_another_exit_code_does_not_pass(self) -> None:
        run = self.run_cases(lambda args, kind, line: (0, "", line + "\n"))
        self.assertEqual(len(failed(run)), 10)
        run = self.run_cases(lambda args, kind, line: (1, "", line + "\nserving initial configuration\n"))
        self.assertEqual(len(failed(run)), 10)
        run = self.run_cases(lambda args, kind, line: (2, "", line + "\n"))
        self.assertEqual(len(failed(run)), 10)
        run = self.run_cases(lambda args, kind, line: (1, "", f"{line}\nvalue was {next(item for item in args if item.startswith('TS_')).split('=', 1)[1]}\n"))
        self.assertEqual(len(failed(run)), 10)


class AnsibleRecap(unittest.TestCase):
    """The recap of an Ansible run is read from its standard output, and the messages of a failed run from both streams."""

    RECAP = "localhost : ok=3 changed=0 unreachable=0 failed=0 skipped=0 rescued=0 ignored=0\n"

    def test_the_recap_is_the_one_on_the_standard_output(self) -> None:
        for name in ("stack_caddy", "stack_openbao"):
            module = runner(name)
            with self.subTest(runner=name):
                self.assertEqual(module.ansible_recap("TASK [x]\nlocalhost : ok=3 changed=2 unreachable=0 failed=1 skipped=0 rescued=0 ignored=0\n"), (2, 0, 1))
                # A line with fewer counts than Ansible's seven is no recap (``tests.fast.tool_reply``).
                self.assertEqual(module.ansible_recap("TASK [x]\nlocalhost : ok=3 changed=2 unreachable=0 failed=1 skipped=0\n"), (-1, -1, -1))

    def test_no_recap_is_a_recap_that_equals_no_expectation(self) -> None:
        for name in ("stack_caddy", "stack_openbao"):
            module = runner(name)
            with self.subTest(runner=name):
                found = module.ansible_recap("TASK [x]\n")
                self.assertEqual(found, (-1, -1, -1))
                self.assertNotEqual(found, (0, 0, 0))

    def test_a_recap_on_standard_error_is_not_read_in_the_openbao_runner(self) -> None:
        module = runner("stack_openbao")
        with tempfile.TemporaryDirectory() as folder:
            scratch = Path(folder)
            result = SimpleNamespace(returncode=0, stdout="TASK [x]\n", stderr=self.RECAP)
            with mock.patch.object(module, "run_command", lambda *a, **k: result):
                code, output, recap = module.run_role(record_in(scratch), scratch, "x", {}, "bootstrap.yml")
        self.assertEqual((code, recap), (0, (-1, -1, -1)))
        self.assertIn("changed=0", output)

    def test_a_recap_on_standard_error_does_not_pass_the_second_run_of_the_caddy_settings_task(self) -> None:
        module = runner("stack_caddy")
        run = record()
        result = SimpleNamespace(returncode=0, stdout="TASK [x]\n", stderr=self.RECAP)
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(module, "run_command", lambda *a, **k: result):
            module.host_settings_cases(run, Path(folder), docker_gate.gate(record_in(Path(folder)), module.__name__))
        self.assertIn("second run of the host settings task", failed(run))

    def test_a_recap_on_standard_output_does_pass_the_second_run_of_the_caddy_settings_task(self) -> None:
        module = runner("stack_caddy")
        run = record()
        result = SimpleNamespace(returncode=0, stdout="TASK [x]\n" + self.RECAP, stderr="")
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(module, "run_command", lambda *a, **k: result):
            module.host_settings_cases(run, Path(folder), docker_gate.gate(record_in(Path(folder)), module.__name__))
        self.assertNotIn("second run of the host settings task", failed(run))


class MonitoringAbsence(unittest.TestCase):
    """A query that failed does not read as "no series" or "no lines", and a grafana password file that read as empty twice is not "kept"."""

    def stack(self, status: int, text: str) -> Any:
        module = runner("stack_monitoring")
        target = SimpleNamespace(
            http=lambda port, method, path, **keywords: (status, text),
            ports={"prometheus": 9090, "loki": 3100},
            project="p",
            compose_directory="/c",
            secrets_directory="/s",
            env_files=(),
        )
        return module.Stack(target, record("stack_monitoring"), "0a1b2c3d")

    PROMETHEUS_EMPTY = json.dumps({"status": "success", "data": {"resultType": "vector", "result": []}})
    PROMETHEUS_ONE = json.dumps({"status": "success", "data": {"resultType": "vector", "result": [{"metric": {}, "value": [1, "1"]}]}})
    LOKI_EMPTY = json.dumps({"status": "success", "data": {"resultType": "streams", "result": []}})
    LOKI_ONE = json.dumps({"status": "success", "data": {"resultType": "streams", "result": [{"stream": {"a": "b"}, "values": [["1", "line"]]}]}})

    def test_a_query_with_no_series_is_absent_and_one_with_a_series_is_not(self) -> None:
        self.assertTrue(self.stack(200, self.PROMETHEUS_EMPTY).no_series("x"))
        self.assertFalse(self.stack(200, self.PROMETHEUS_ONE).no_series("x"))

    def test_a_query_that_failed_is_not_absent(self) -> None:
        for status, text in ((0, "no answer (curl exit 7)"), (503, ""), (500, self.PROMETHEUS_EMPTY), (200, ""), (200, "not json"), (200, "{}")):
            with self.subTest(status=status, text=text):
                self.assertFalse(self.stack(status, text).no_series("x"))

    def test_a_loki_query_with_no_lines_is_absent_and_one_with_a_line_is_not(self) -> None:
        self.assertTrue(self.stack(200, self.LOKI_EMPTY).no_lines('{a="b"}', 1, 2))
        self.assertFalse(self.stack(200, self.LOKI_ONE).no_lines('{a="b"}', 1, 2))

    def test_a_loki_query_that_failed_is_not_absent(self) -> None:
        for status, text in ((0, "no answer (curl exit 7)"), (503, ""), (500, self.LOKI_EMPTY), (200, ""), (200, "not json"), (200, "{}")):
            with self.subTest(status=status, text=text):
                self.assertFalse(self.stack(status, text).no_lines('{a="b"}', 1, 2))

    def test_the_positive_reads_still_give_an_empty_list_when_the_query_failed(self) -> None:
        stack = self.stack(503, "")
        self.assertEqual(stack.prometheus("x"), [])
        self.assertEqual(stack.prometheus_range("x", 1.0, 2.0), [])
        self.assertEqual(stack.loki_lines('{a="b"}', 1, 2), [])
        stack = self.stack(200, self.LOKI_ONE)
        self.assertEqual(stack.loki_lines('{a="b"}', 1, 2), [(1, {"a": "b"}, "line")])

    def test_every_conclusion_of_absence_in_the_runner_goes_through_the_two_checks(self) -> None:
        runner("stack_monitoring")
        text = (E2E / "stack_monitoring.py").read_text()
        self.assertEqual(text.count(".no_series("), 2)
        self.assertEqual(text.count(".no_lines("), 1)
        self.assertNotIn("not stray", text)
        self.assertNotIn("not unknown", text)
        self.assertNotIn("not absent", text)


# The rendered Compose model and the service table of the Nessie run's own project (``Noisy.project``): both of its services, in the form that
# ``docker compose config`` and ``docker compose ps --all`` print, the table's columns aligned under its header.
NESSIE_CONFIG = "name: surgical_risk\nservices:\n  postgres:\n    image: synthetic-postgres\n  nessie:\n    image: synthetic-nessie\n"
NESSIE_ROWS = (
    ("NAME", "IMAGE", "COMMAND", "SERVICE", "CREATED", "STATUS", "PORTS"),
    ("surgical_risk-nessie-1", "synthetic-nessie", '"/usr/local/s2i/run"', "nessie", "2 minutes ago", "Up 2 minutes (healthy)", "127.0.0.1:19120->19120/tcp"),
    ("surgical_risk-postgres-1", "synthetic-postgres", '"docker-entrypoint.s…"', "postgres", "2 minutes ago", "Up 2 minutes (healthy)", "5432/tcp"),
)
NESSIE_WIDTHS = (27, 21, 25, 11, 16, 25, 0)


def nessie_table(rows: tuple[tuple[str, ...], ...] = NESSIE_ROWS) -> str:
    return "\n".join("".join(cell.ljust(width) for cell, width in zip(row, NESSIE_WIDTHS, strict=True)).rstrip() for row in rows)


NESSIE_TABLE = nessie_table()


def nessie_answers(
    *, failing: tuple[str, ...] = (), leak: str = "", logs: str = "ready", config: str = NESSIE_CONFIG, table: str = NESSIE_TABLE
) -> Callable[[list[str]], tuple[int, str]]:
    """A host whose diagnostics hold ``logs``, its Compose model ``config``, its service table ``table`` and ``leak``, and whose commands named in ``failing``
    (``inspect``, ``logs``, ``config``, ``ps``) fail."""

    def answer(args: list[str]) -> tuple[int, str]:
        if args[:1] == ["cat"]:
            return 0, f"pw-{args[1].rsplit('/', 1)[1].removesuffix('.password')}\n"
        if "compose" in args and "ps" in args and "--quiet" in args:
            return 0, "ab" * 32 + "\n"
        if "{{.State.Health.Status}}" in args:
            return 0, "unhealthy\n"
        if "inspect" in args:
            described = json.dumps([{"Id": "ab" * 32, "Config": {"Env": [f"VALUE={leak}"]}}])
            return (1, "") if "inspect" in failing else (0, described + "\n")
        for command, text in (("logs", logs), ("config", config), ("ps", table)):
            if command in args:
                return (1, "") if command in failing else (0, text + leak + "\n")
        return 0, ""

    return answer


class NessieDiagnostics(unittest.TestCase):
    def stack(self, **keywords: Any) -> tuple[ModuleType, Any]:
        module = runner("stack_nessie")
        return module, module.Stack(Noisy(nessie_answers(**keywords)), record("stack_nessie"))

    def test_diagnostics_that_all_succeeded_and_hold_no_password_pass(self) -> None:
        module, stack = self.stack()
        module.no_password_outside_its_file(stack, [])
        self.assertEqual(failed(stack.record), [])

    def test_a_password_in_a_diagnostic_fails(self) -> None:
        for leak in ("pw-nessie", "pw-postgres"):
            with self.subTest(leak=leak):
                module, stack = self.stack(leak=leak)
                module.no_password_outside_its_file(stack, [])
                self.assertEqual(failed(stack.record), ["no password outside its file"])

    def test_a_diagnostic_that_failed_does_not_read_as_no_password(self) -> None:
        for command in ("inspect", "logs", "config", "ps"):
            with self.subTest(command=command):
                module, stack = self.stack(failing=(command,))
                module.no_password_outside_its_file(stack, [])
                self.assertEqual(failed(stack.record), ["no password outside its file"])
                self.assertIn("every diagnostic read succeeded: False", only(stack.record, "no password outside its file").observed)

    def test_a_diagnostic_that_does_not_cover_every_service_of_the_run_does_not_read_as_no_password(self) -> None:
        """Fix round 6 item 5 and rule S5: a rendered model or a service table without Nessie was scanned as if it were the whole of the run's."""
        for label, keywords in (
            ("a model without Nessie", {"config": "name: p\nservices:\n  postgres:\n    image: synthetic-postgres\n"}),
            ("a model that is no mapping of services", {"config": "name: p\nservices: []\n"}),
            ("a table without Nessie", {"table": NESSIE_TABLE.rsplit("\n", 2)[0] + "\n" + NESSIE_TABLE.rsplit("\n", 1)[1]}),
            ("a table with no header", {"table": NESSIE_TABLE.split("\n", 1)[1]}),
            ("a model whose services have no definition", {"config": "name: surgical_risk\nservices:\n  postgres:\n  nessie:\n"}),
            ("a model whose Nessie has an empty definition", {"config": NESSIE_CONFIG.replace("  nessie:\n    image: synthetic-nessie\n", "  nessie: {}\n")}),
            ("a model whose Nessie image is no text", {"config": NESSIE_CONFIG.replace("image: synthetic-nessie", "image: [synthetic-nessie]")}),
            ("a model with a service of another stack", {"config": NESSIE_CONFIG + "  trino:\n    image: synthetic-trino\n"}),
            ("a model with the services key twice", {"config": NESSIE_CONFIG + "services:\n  nessie:\n    image: synthetic-nessie\n"}),
            ("a table of the service column alone", {"table": "SERVICE\nnessie\npostgres"}),
            ("a table whose rows hold the service alone", {"table": NESSIE_TABLE.split("\n", 1)[0] + "\n" + " " * 73 + "nessie\n" + " " * 73 + "postgres"}),
            ("a row of another project", {"table": NESSIE_TABLE.replace("surgical_risk-nessie-1", "other_project-nessie-1")}),
            ("a service's row twice", {"table": NESSIE_TABLE + "\n" + NESSIE_TABLE.split("\n")[1]}),
            ("a row of another service", {"table": nessie_table((*NESSIE_ROWS, ("surgical_risk-trino-1", "t", '"x"', "trino", "now", "Up", "")))}),
        ):
            with self.subTest(diagnostic=label):
                module, stack = self.stack(**keywords)
                module.no_password_outside_its_file(stack, [])
                self.assertEqual(failed(stack.record), ["no password outside its file"])

    def test_a_service_table_whose_status_is_not_a_whole_status_of_docker_is_no_table(self) -> None:
        """Fix round 9 item 4 and rule S8: a status cut inside a word on a row that still ends with its newline was read as whole."""
        module = runner("stack_nessie")
        cut = NESSIE_TABLE[: NESSIE_TABLE.rindex("(healthy)") + len("(hea")] + "\n"
        for label, text in (("cut in the health word", cut), ("cut after Up", NESSIE_TABLE.replace("Up 2 minutes (healthy)", "Up 2 min", 1) + "\n")):
            with self.subTest(table=label):
                self.assertIsNone(module.tabled_services(text, "surgical_risk"))
        for status in ("Up 2 minutes (healthy)", "Up About a minute", "Up 1 second", "Exited (0) 3 seconds ago", "Created"):
            with self.subTest(status=status):
                rows = (NESSIE_ROWS[0], tuple(status if index == 5 else cell for index, cell in enumerate(NESSIE_ROWS[1])), NESSIE_ROWS[2])
                self.assertEqual(["nessie", "postgres"], module.tabled_services(nessie_table(rows) + "\n", "surgical_risk"))

    def test_a_recreated_service_is_read_only_under_the_name_that_its_last_recreate_got(self) -> None:
        """Rule M4.1(c): the container of a recreated service carries its fresh launch-unique name, so the project's first name is no longer its row."""
        module = runner("stack_nessie")
        fresh = {"nessie": "nessie-fresh-0a1b2c3d"}
        renamed = NESSIE_TABLE.replace("surgical_risk-nessie-1", "nessie-fresh-0a1b2c3d ") + "\n"
        self.assertEqual(["nessie", "postgres"], module.tabled_services(renamed, "surgical_risk", fresh))
        self.assertIsNone(module.tabled_services(renamed, "surgical_risk"))
        self.assertIsNone(module.tabled_services(NESSIE_TABLE + "\n", "surgical_risk", fresh))

    def test_a_service_table_without_its_final_newline_is_no_table(self) -> None:
        """Fix round 8 item 2 and rule S7: a listing cut inside its last row, its status still a value, was read as whole."""
        module = runner("stack_nessie")
        self.assertEqual(["nessie", "postgres"], module.tabled_services(NESSIE_TABLE + "\n", "surgical_risk"))
        cut = NESSIE_TABLE[: NESSIE_TABLE.rindex("(healthy)") + len("(hea")]
        for label, text in (("the whole table without its newline", NESSIE_TABLE), ("a last row cut in its status", cut)):
            with self.subTest(table=label):
                self.assertIsNone(module.tabled_services(text, "surgical_risk"))
        with self.subTest(table="through the diagnostic"):
            module, stack = self.stack()
            stack.target.answer = lambda args, answer=stack.target.answer: (0, cut) if "ps" in args and "--quiet" not in args else answer(args)
            module.no_password_outside_its_file(stack, [])
            self.assertEqual(failed(stack.record), ["no password outside its file"])

    def test_a_diagnostic_is_parsed_from_its_standard_output_alone_whatever_its_standard_error_holds(self) -> None:
        """Fix round 7 item 2 and rule S7: the model and the table were parsed from the command's standard output and standard error joined, so a warning
        of the command broke the parse of a whole reply. Standard error is still scanned for a password."""
        for warning in (WARNING, "WARN[0000] synthetic: the attribute `version` is obsolete, it will be ignored\n", "time=0 level=warning msg=synthetic\n"):
            with self.subTest(warning=warning):
                module = runner("stack_nessie")
                stack = module.Stack(Noisy(nessie_answers(), warning=warning), record("stack_nessie"))
                module.no_password_outside_its_file(stack, [])
                self.assertEqual(failed(stack.record), [])

    def wrong_password(self, standard_error: str = "", given: tuple[int, list[str]] = (0, []), **keywords: Any) -> Record:
        module, stack = self.stack(**keywords)
        stack.target.errors.append(standard_error)
        client = SimpleNamespace()
        # The one-off that gives the wrong file its owner answers ``given``: the stand-in has no engine and no root.
        give = mock.patch.object(local_secrets.LocalSecrets, "give", lambda *_, **__: given)
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(module.Stack, "wait_healthy", return_value=None), own_stack(module), give:
            stack.registry = run_registry.Registry(Path(folder), "0a1b2c3d", gated=True)
            stack.record.bind(stack.registry)
            module.wrong_password(stack, Path(folder), {}, client, [])
        run: Record = stack.record
        return run

    def test_the_wrong_password_case_fails_when_the_wrong_file_did_not_get_the_host_s_owner(self) -> None:
        # Nessie that cannot read its file also stays unhealthy: only a file with the host's owner proves that PostgreSQL refused the password.
        logs = "FATAL: password authentication failed for user nessie"
        for given in ((1, []), (0, ["nessie"]), (-1, [])):
            with self.subTest(given=given):
                self.assertIn("Nessie with a wrong database password", failed(self.wrong_password(logs=logs, given=given)))

    def test_the_wrong_password_case_passes_with_diagnostics_that_name_the_refusal_and_hold_no_password(self) -> None:
        run = self.wrong_password(logs="FATAL: password authentication failed for user nessie")
        self.assertNotIn("Nessie with a wrong database password", failed(run))

    def test_the_wrong_password_case_fails_when_a_command_printed_a_password_on_standard_error(self) -> None:
        case = "Nessie with a wrong database password"
        logs = "password authentication failed"
        self.assertNotIn(case, failed(self.wrong_password(logs=logs, standard_error="WARN another value")))
        self.assertIn(case, failed(self.wrong_password(logs=logs, standard_error="WARN pw-nessie")))

    def test_the_wrong_password_case_fails_when_a_diagnostic_failed(self) -> None:
        for command in ("inspect", "config", "ps"):
            with self.subTest(command=command):
                run = self.wrong_password(failing=(command,), logs="FATAL: password authentication failed for user nessie")
                self.assertIn("Nessie with a wrong database password", failed(run))

    def test_the_wrong_password_case_fails_when_the_log_read_failed_although_it_is_not_known_to_hold_a_password(self) -> None:
        run = self.wrong_password(failing=("logs",))
        self.assertIn("Nessie with a wrong database password", failed(run))


class OpenbaoSecretIds(unittest.TestCase):
    """The second bootstrap and the second preparation keep the secret IDs only when each read succeeded and printed an ID."""

    def run_idempotence(self, read_text: Callable[[str], str]) -> Record:
        module = runner("stack_openbao")
        run = record("stack_openbao")
        stack = SimpleNamespace(
            record=run,
            outputs=[],
            tools=["nessie"],
            services=["nessie"],
            target=SimpleNamespace(secrets_directory="/s", read_text=read_text),
            secret_id=lambda name: read_text(f"/s/openbao/{name}.secret_id").strip(),
            login=lambda role, secret: (200, "token", {}),
            api=lambda *a, **k: (404, {}),
        )
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(module, "run_role", lambda *a, **k: (0, module.EMPTY_ACTIONS, (0, 0, 0))):
            module.idempotence(stack, Path(folder), {})
        return run

    def test_ids_that_are_read_twice_and_are_the_same_pass(self) -> None:
        run = self.run_idempotence(lambda path: "id-" + path.rsplit("/", 1)[1] + "\n")
        self.assertEqual(set(failed(run)) & {"second bootstrap", "second preparation"}, set())

    def test_ids_that_changed_fail(self) -> None:
        reads = iter(range(1000))
        run = self.run_idempotence(lambda path: f"id-{next(reads)}\n")
        self.assertIn("second bootstrap", failed(run))

    def test_files_that_read_as_empty_twice_do_not_pass_as_kept(self) -> None:
        run = self.run_idempotence(lambda path: "")
        self.assertEqual(set(failed(run)) & {"second bootstrap", "second preparation"}, {"second bootstrap", "second preparation"})


if __name__ == "__main__":
    unittest.main()
