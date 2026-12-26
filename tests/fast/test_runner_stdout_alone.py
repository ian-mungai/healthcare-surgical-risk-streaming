"""The four stack runners parse the standard output of a command and never its standard error, so a warning that SSH prints is not taken as the answer.

The runners stay untracked, so each test skips when they are not on this machine. ``Noisy`` is a target whose ``run`` ends every answer with an SSH warning, as
the live host's did (``run`` is the call whose output is for logs and messages) and whose ``read`` gives the standard output alone. A ``Remote`` is built
without its configuration and its ``run_command`` answers with the answer on stdout and the warning on stderr. No Docker, SSH or host runs here.

Failure modes covered here:

- A container ID, a health word, a secret file, a stat answer, a JSON document or a status line is read from the merged output, so the warning is part of it:
  the ID names a container that does not exist, a secret is stored with the warning in it, and a scan for the secret in the logs then misses it.
- A listing of services is split into words from the merged output, so a word of the warning that names a service reads as a running service.
- The answer of a command that fails is the warning alone and reads as an answer.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import shutil
import tempfile
import unittest
import weakref
from collections.abc import Callable, Iterator
from pathlib import Path
from subprocess import CompletedProcess
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from tests.e2e.run_record import Record
from tests.fast import docker_gate, host_target, run_minimal, run_registry
from tests.fast import proven_gate as gate
from tests.fast.framing_wire import curl_printed
from tests.fast.runner_import import import_runner

E2E = Path(__file__).resolve().parents[1] / "e2e"
# A full container ID, as ``docker compose ps --quiet`` prints it.
FULL_ID = "ab" * 32
WARNING = "Warning: Permanently added '100.64.0.9' (ED25519) to the list of known hosts.\n"


def runner(name: str) -> ModuleType:
    return import_runner(name)


class Noisy:
    """A target that holds nothing but answers. ``answer`` maps the command to its exit code and its standard output."""

    name = "live host"
    python = "python3"
    compose_directory = "/opt/platform/compose"
    secrets_directory = "/opt/platform/secrets"
    env_files = ("/opt/platform/compose/limits.env",)
    ports: dict[str, int] = {}
    project = "surgical_risk"

    def __init__(self, answer: Callable[[list[str]], tuple[int, str]], warning: str = WARNING) -> None:
        self.answer = answer
        self.warning = warning
        self.calls: list[list[str]] = []
        self.errors: list[str] = []

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
        self.calls.append(args)
        code, output = self.answer(args)
        return code, output + self.warning

    def read(self, args: list[str], *, stdin: str | None = None, timeout: float = 0, exact: bool = False) -> tuple[int, str]:
        self.calls.append(args)
        return self.answer(args)

    def read_text(self, path: str) -> str:
        return self.answer(["cat", path])[1]


def docker_answers(args: list[str], memory: int = 1073741824, ports: dict[str, Any] | None = None) -> tuple[int, str]:
    words = " ".join(args)
    if "compose" in args and "ps" in args:
        return 0, FULL_ID + "\n"
    if "State.Health.Status" in words and "State.Status" in words:
        return 0, "running/healthy\n"
    if "State.Health.Status" in words:
        return 0, "healthy\n"
    if "HostConfig.Memory" in words:
        return 0, f"{memory}\n"
    if "NetworkSettings.Ports" in words:
        return 0, json.dumps(ports or {}) + "\n"
    if "ps" in args and any(item.startswith("name=") for item in args):
        return 0, FULL_ID + "\n"
    return 1, "unsupported\n"


FULL_ID = "0123456789abcdef" * 4


def caddy_answers(args: list[str]) -> tuple[int, str]:
    """``docker_answers`` with the full container ID that ``compose ps --quiet`` prints, which the Caddy runner requires."""
    return (0, f"{FULL_ID}\n") if "compose" in args and "ps" in args else docker_answers(args)


@contextlib.contextmanager
def patched(module: ModuleType, stdout: str, code: int = 0) -> Iterator[None]:
    """Every command of the runner's remote target answers ``stdout``, with ssh's warning on the error output. Round 18 (rule G1): a target that starts
    its commands through the gate's one launcher (``proven_gate.launch``) gets the answer there."""
    answer = SimpleNamespace(returncode=code, stdout=stdout, stderr=WARNING)
    with (
        mock.patch.object(host_target, "ssh_arguments", return_value=[]),
        mock.patch.object(module, "run_command", lambda *a, **k: answer),
        mock.patch.object(gate, "run_command", lambda *a, **k: answer),
    ):
        yield


def new_remote(module: ModuleType) -> Any:
    remote = module.Remote.__new__(module.Remote)
    remote.machine = host_target.Machine("host", "run")
    remote.port, remote.errors = 8200, []
    return remote


def minimal(module: ModuleType, slug: str) -> run_minimal.MinimalRecord:
    """The runner's minimal record, with the runner's gated checks when it has them."""
    return run_minimal.MinimalRecord(feature="x", slug=slug, rerun="x", sources=(Path(str(module.__file__)),), gated=getattr(module, "GATED_CHECKS", None))


# The run token of the gated registry that a stand-in stack makes.
STAND_IN_RUN = "0a1b2c3d"


def gated_registry(stack: Any) -> run_registry.Registry:
    """The stack's registry, or else a new gated registry of a run in a folder of its own, bound to the stack's record and removed with the registry."""
    if stack.registry is None:
        folder = Path(tempfile.mkdtemp(prefix="gated_stand_in_"))
        stack.registry = run_registry.Registry(folder, STAND_IN_RUN, gated=True)
        weakref.finalize(stack.registry, shutil.rmtree, folder, True)
        stack.record.bind(stack.registry)
    held: run_registry.Registry = stack.registry
    return held


def issued(registry: run_registry.Registry, words: list[str], code: int, output: str) -> gate.Engine:
    """The gate's own proof of the engine command ``words`` that answered ``code`` and ``output``: the gate runs it, and only its command is a stand-in. The
    stand-in target has the deployed project's name, which holds no run token and which no run record takes, so the check of a Compose command against the
    record (``docker_gate.Gate.check_compose``, proved in ``test_docker_gate``) is left out here."""
    answered = CompletedProcess(["docker", *words], code, output, "")
    with mock.patch.object(gate, "run_command", return_value=answered), mock.patch.object(docker_gate.Gate, "check_compose", lambda *_: None):
        return gate.engine(registry, words, timeout=1)


def own_stack(module: ModuleType) -> Any:
    """The stand-in target taken for the run's own local stack. A stack whose commands the gate runs (``Stack.gated``) has each answered by the stand-in
    target and issued by the gate for the stack's registry (``gated_registry``); an older stack's ``up`` is sent as it is, with no registry of a run."""

    def up(self: Any, *services: Any, **_: Any) -> tuple[int, str]:
        answered: tuple[int, str] = self.compose_run("up", "--detach")
        return answered

    if not hasattr(module.Stack, "up_words"):
        return mock.patch.multiple(module.Stack, require_own=lambda _: None, up=up)

    def gated(self: Any, words: list[str], *, stdin: str | None = None, timeout: float = 0) -> gate.Engine:
        code, output = self.target.run(["docker", *words], stdin=stdin)
        return issued(gated_registry(self), words, code, output)

    def gated_up(self: Any, services: tuple[str, ...], *options: str, **_: Any) -> gate.Engine:
        ran: gate.Engine = self.gated(self.up_words(services, *options))
        return ran

    def gated_recreate(self: Any, service: str, **_: Any) -> gate.Engine:
        ran: gate.Engine = self.gated(self.recreate_words(service))
        return ran

    patched: dict[str, Any] = {"require_own": lambda _: None, "up": gated_up, "gated": gated}
    # A runner that recreates a service of its own project under a fresh name (rule M4.1(c)): Nessie's wrong password case.
    if hasattr(module.Stack, "recreate"):
        patched["recreate"] = gated_recreate
    return mock.patch.multiple(module.Stack, **patched)


class RemoteReadsStandardOutput(unittest.TestCase):
    def test_a_secret_file_is_read_without_the_warning_of_ssh(self) -> None:
        for name in ("stack_monitoring", "stack_openbao", "stack_nessie"):
            module = runner(name)
            with self.subTest(runner=name), patched(module, "s3cr3t\n"):
                self.assertEqual(new_remote(module).read_text("/opt/platform/secrets/x"), "s3cr3t\n")

    def test_the_read_call_gives_the_standard_output_and_the_run_call_gives_both(self) -> None:
        for name in ("stack_monitoring", "stack_caddy"):
            module = runner(name)
            with self.subTest(runner=name), patched(module, "out\n"):
                remote = new_remote(module)
                self.assertEqual(remote.read(["docker", "ps"]), (0, "out\n"))
                self.assertEqual(remote.run(["docker", "ps"]), (0, "out\n" + WARNING))

    def test_a_command_that_fails_reads_as_nothing(self) -> None:
        for name in ("stack_monitoring", "stack_caddy"):
            module = runner(name)
            with self.subTest(runner=name), patched(module, "", code=1):
                self.assertEqual(new_remote(module).read(["docker", "ps"]), (1, ""))

    def test_a_timeout_reads_as_exit_255_with_no_text_as_data(self) -> None:
        for name in ("stack_monitoring", "stack_caddy"):
            module = runner(name)

            def late(*arguments: Any, error: Any = module.TimeoutExpired, **keywords: Any) -> Any:
                raise error("ssh", 1)

            with (
                self.subTest(runner=name),
                mock.patch.object(host_target, "ssh_arguments", return_value=[]),
                mock.patch.object(module, "run_command", late),
            ):
                code, output = new_remote(module).read(["docker", "ps"])
                self.assertEqual((code, output), (255, ""))

    def test_the_status_line_of_a_request_is_read_from_the_standard_output(self) -> None:
        module = runner("stack_monitoring")
        with patched(module, curl_printed(200, '{"a": 1}')):
            self.assertEqual(new_remote(module).http(9090, "GET", "/x"), (200, '{"a": 1}'))

    def test_the_mode_of_a_file_is_read_from_the_standard_output(self) -> None:
        module = runner("stack_openbao")
        with patched(module, "400 100:1000\n"):
            self.assertEqual(new_remote(module).mode("/opt/platform/secrets/x"), "400 100:1000")


class MonitoringStack(unittest.TestCase):
    def stack(self, answer: Callable[[list[str]], tuple[int, str]] = docker_answers) -> tuple[ModuleType, Any]:
        module = runner("stack_monitoring")
        return module, module.Stack(Noisy(answer), Record(feature="x", slug="x", rerun="x"), "0a1b2c3d")

    def test_the_container_and_its_health_are_read_without_the_warning(self) -> None:
        _, stack = self.stack()
        self.assertEqual(stack.container("postgres"), FULL_ID)
        self.assertEqual(stack.health("postgres"), "running/healthy")

    def test_a_service_with_no_container_reads_as_absent_and_not_as_the_warning(self) -> None:
        _, stack = self.stack(lambda args: (0, ""))
        self.assertEqual(stack.container("postgres"), "")
        self.assertEqual(stack.health("postgres"), "absent")

    def test_the_standard_output_of_a_docker_command_is_read_alone(self) -> None:
        _, stack = self.stack(lambda args: (0, "42\n"))
        self.assertEqual(stack.docker_out("inspect", "x"), (0, "42\n"))
        self.assertEqual(stack.docker("inspect", "x"), (0, "42\n" + WARNING))


class AlloyAccount(unittest.TestCase):
    def created(self, code: int, output: str) -> bool:
        module = runner("stack_monitoring")
        stack = module.Stack(Noisy(lambda args: (code, output), warning=""), Record(feature="x", slug="x", rerun="x"), "0a1b2c3d")
        stack.passwords = {"postgres/postgres": "p", "postgres/alloy": "a"}
        return bool(module.create_alloy_account(stack))

    def test_the_account_that_exists_already_reads_as_made(self) -> None:
        self.assertTrue(self.created(3, 'psql:<stdin>:1: ERROR:  role "alloy" already exists\n'))
        self.assertTrue(self.created(3, 'psql:<stdin>:2: ERROR:  database "alloy" already exists\n'))

    def test_a_made_account_reads_as_made(self) -> None:
        self.assertTrue(self.created(0, ""))

    def test_another_error_that_mentions_an_account_that_exists_does_not_pass(self) -> None:
        self.assertFalse(self.created(3, 'psql: ERROR:  permission denied: role "alloy" already exists is not the cause\n'))
        self.assertFalse(self.created(3, 'ERROR:  role "other" already exists\n'))

    def test_a_failure_with_no_error_line_does_not_pass(self) -> None:
        self.assertFalse(self.created(255, "already exists\n"))
        self.assertFalse(self.created(255, ""))

    def test_a_second_error_line_that_is_not_the_known_one_does_not_pass(self) -> None:
        self.assertFalse(self.created(3, 'ERROR:  role "alloy" already exists\nERROR:  connection to server failed\n'))


class CaddyStack(unittest.TestCase):
    def stack(self, answer: Callable[[list[str]], tuple[int, str]], warning: str = WARNING) -> tuple[ModuleType, Any]:
        module = runner("stack_caddy")
        target = Noisy(answer, warning)
        return module, module.Stack(target, Record(feature="x", slug="x", rerun="x"), ["docker", "compose"])

    def test_the_container_and_its_health_are_read_without_the_warning(self) -> None:
        _, stack = self.stack(caddy_answers)
        self.assertEqual(stack.container(), FULL_ID)
        self.assertEqual(stack.health(), "healthy")
        self.assertEqual(stack.memory_limit(), (0, "1073741824\n"))

    def test_the_services_that_run_are_the_lines_of_the_standard_output_only(self) -> None:
        module, _ = self.stack(docker_answers)
        routes = module.load_routes()

        def service(route: Any) -> str:
            return str(module.ROUTE_SERVICE.get(route.name, route.name))

        noise = f"{service(routes[1])}\n"
        _, stack = self.stack(lambda args: (0, f"{service(routes[0])}\n"), warning=noise)
        found = module.running_interfaces(stack, routes, set())
        self.assertEqual(found, {routes[0].name})

    def test_a_service_with_no_container_reads_as_none_and_not_as_the_warning(self) -> None:
        _, stack = self.stack(lambda args: (0, ""))
        self.assertEqual(stack.container(), "")

    def test_a_listing_that_fails_is_a_discovery_error_whatever_it_prints(self) -> None:
        module, _ = self.stack(docker_answers)
        _, stack = self.stack(lambda args: (1, "grafana\n"))
        with self.assertRaises(module.DiscoveryError):
            module.running_interfaces(stack, module.load_routes(), set())

    def test_the_facts_of_the_host_are_read_from_the_standard_output(self) -> None:
        module, stack = self.stack(lambda args: (0, json.dumps({"Self": {"DNSName": "h.ts.net.", "TailscaleIPs": ["100.1.1.1", "fd7a::1"]}}) + "\n"))
        run = Record(feature="x", slug="x", rerun="x")
        self.assertEqual(module.host_facts(stack.target, run), ("h.ts.net", "100.1.1.1"))
        self.assertEqual([item.case for item in run.observations], [])

    def test_the_root_certificate_is_hashed_without_the_warning(self) -> None:
        certificate = (0, "-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----\n")
        module, stack = self.stack(lambda args: (0, f"{FULL_ID}\n") if "compose" in args else certificate)
        self.assertEqual(module.authority(stack), hashlib.sha256(b"-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----\n").hexdigest())


class OpenbaoStack(unittest.TestCase):
    def stack(self) -> tuple[ModuleType, Any]:
        module = runner("stack_openbao")
        limit = module.load_limits().services["openbao"].memory_limit_mib * 1024 * 1024
        published = {"8200/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8200"}]}
        target = Noisy(lambda args: docker_answers(args, limit, published))
        return module, module.Stack(target, minimal(module, "stack_openbao"), [], [], {})

    def test_the_container_and_its_health_are_read_without_the_warning(self) -> None:
        _, stack = self.stack()
        self.assertEqual(stack.container(), FULL_ID)
        self.assertEqual(stack.health(), "healthy")

    def test_a_service_with_no_container_reads_as_none_and_not_as_the_warning(self) -> None:
        _, stack = self.stack()
        stack.target.answer = lambda args: (0, "")
        self.assertEqual(stack.container(), "")

    def test_the_memory_limit_and_the_published_port_are_read_from_the_standard_output(self) -> None:
        module, stack = self.stack()
        module.published_port(stack)
        module.memory(stack)
        self.assertEqual([item.case for item in stack.record.observations if not item.passed], [])
        self.assertEqual([item.case for item in stack.record.observations], ["published port binding", "memory limit"])


class NessieStack(unittest.TestCase):
    def stack(self) -> tuple[ModuleType, Any]:
        module = runner("stack_nessie")
        limit = module.load_limits().services["nessie"].memory_limit_mib * 1024 * 1024
        published = {f"{module.API_PORT_IN_CONTAINER}/tcp": [{"HostIp": "127.0.0.1", "HostPort": "19120"}]}
        target = Noisy(lambda args: docker_answers(args, limit, published))
        return module, module.Stack(target, minimal(module, "stack_nessie"))

    def test_the_container_and_its_health_are_read_without_the_warning(self) -> None:
        _, stack = self.stack()
        self.assertEqual(stack.container("nessie"), FULL_ID)
        self.assertEqual(stack.health("nessie"), "healthy")

    def test_the_memory_limit_and_the_published_port_are_read_from_the_standard_output(self) -> None:
        module, stack = self.stack()
        module.memory(stack)
        module.ports(stack, None)
        self.assertEqual([item.case for item in stack.record.observations if not item.passed], [])

    def test_a_service_with_no_container_reads_as_none_and_not_as_the_warning(self) -> None:
        _, stack = self.stack()
        stack.target.answer = lambda args: (0, "")
        self.assertEqual(stack.container("nessie"), "")

    def test_the_answer_of_the_host_helper_is_read_from_the_standard_output(self) -> None:
        module, stack = self.stack()
        stack.target.answer = lambda args: (0, '200\njson\n{"a": 1}')
        self.assertEqual(module.ExecClient(stack).send("GET", "/api/v2/config", None), (200, b'{"a": 1}'))

    def test_the_start_time_is_read_from_the_standard_output(self) -> None:
        module, stack = self.stack()
        stack.target.answer = lambda args: (0, FULL_ID + "\n") if "compose" in args else (0, "2026-11-25T00:00:00Z\n")
        with own_stack(module):
            module.idempotence(stack)
        self.assertEqual([item.case for item in stack.record.observations if not item.passed], [])


class CatalogStack(unittest.TestCase):
    def test_the_published_ports_are_read_only_from_a_whole_reply_with_nothing_on_standard_error(self) -> None:
        # Lead answer Q2 to rule E9.9 (c): Docker's inspection is credited only in its whole form; a warning on standard error is no such reply.
        module = runner("catalog_proof")
        for error, passed in (("", True), (WARNING, False)):

            def run(args: list[str], *, stdin: str | None = None, timeout: float = 0, error: str = error) -> tuple[int, str, str]:
                if "ps" in args and "compose" in args:
                    return 0, "abc123\n", WARNING
                return 0, json.dumps({"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8080"}]}) + "\n", error

            with self.subTest(error=error):
                target = SimpleNamespace(compose_directory="/c", secrets_directory="/s", project="p", run=run)
                run_record = run_minimal.MinimalRecord(feature="x", slug="catalog_proof", rerun="x", sources=(Path(str(module.__file__)),))
                with mock.patch.object(module, "local_addresses", return_value=["192.0.2.10"]), mock.patch.object(module, "tcp_state", lambda *_: "refused"):
                    module.ports_case(module.Stack(target, run_record), run_record, 8080)
                self.assertEqual([(item.case, item.passed) for item in run_record.observations], [("web interface address", passed)])

    def test_the_standard_output_of_a_docker_command_is_read_alone(self) -> None:
        module = runner("catalog_proof")
        target = SimpleNamespace(run=lambda args, **_: (0, "42\n", WARNING))
        stack = module.Stack(target, Record(feature="x", slug="x", rerun="x"))
        self.assertEqual(stack.docker_out("inspect", "x"), (0, "42\n"))
        self.assertEqual(stack.docker("inspect", "x"), (0, "42\n" + WARNING))
        self.assertEqual(stack.docker_split("inspect", "x"), (0, "42\n", WARNING))


if __name__ == "__main__":
    unittest.main()
