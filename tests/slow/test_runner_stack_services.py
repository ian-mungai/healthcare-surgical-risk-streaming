"""The stack service runners: Kafka with the registry, monitoring, Nessie, OpenBao and PostgreSQL. The runners are Git-ignored, so each case skips a runner
that is not here. Docker and the live host are stand-ins: nothing runs.

Failure modes covered here:

- A scan of the containers' logs dropped the exit status of the read, so a failed read gave an empty text that held no password and was inside every size
  limit, and both checks passed.
- A memory preflight asked the Docker daemon for twice the memory limits and not for the limits of the services that the run starts plus the host reserve, or
  passed on a ``docker info`` that failed or printed no number.
- A runner put a reply value, a name or an error text into its record or on the console, or removed a resource by a name and not through the run registry.
- A host run stopped, restarted, recreated or ran ``up`` for a deployed service that the run did not make.
- A local run made a container, a volume or a network that its registry did not hold, or left one after its cleanup.
- The retention case took a throwaway Loki or volume of its name that the run did not make: it started, stopped or restarted it, wrote into it or
  mounted a volume whose creation failed or kept other labels.
- A listing of the deployed broker's topics or of Nessie's references that lacked a registered one, or held a row of another form, read as clean, or a
  probe went on after a refused topic creation.
- A missing-topic diagnostic in any form, a tag named ``main`` or a schema registry's 404 of another form read as proof that a resource is gone.
- A password that a command printed on standard error escaped a password scan because the reply was read from standard output alone, an ``inspect`` that
  printed nothing or described no container of the run passed a scan, or a failed container listing sent the reads to a container named ``none``.
- A listing of entries whose page named another reference, as another tag at another hash, met a check.
- A reply of a command that failed, or text of another form, passed a check: a topic description, a consumed record, a container listing, an inspect in
  the password scan, a health status, an SSH answer of OpenBao or the log of a failed read.
- A reply of another type, form or reference met a check (a commit receipt of another reference, an object as a mount list, a matrix as an instant
  vector, an entries answer that is not one, a data source that gave no answer), or a reply that came after its deadline counted.
- A memory preflight left out a second PostgreSQL or a throwaway Loki that the run starts, or the throwaway Loki had no memory limit or started on a
  host without room for it.
- The test format that a host run keeps in the deployed registry had no registry entry, so nothing showed that the run made it or that it is still
  there.
- A creation of the test format that was refused or lost, or whose receipt named another artifact, group or version, proved the format or let the
  runner post a version to that name.
- An ``up`` was marked before the stop controller admitted its process, so a stop while the program was found left it marked, the PostgreSQL
  deploy was marked although its playbook ended before any task, or a started ``up`` that lost its reply lost its mark.
- An ``up`` was marked as sent before its process was submitted, or stayed marked when the process never started, so a sweep could claim, and the
  cleanup remove, a container of the same name and label that the launch did not make.
"""

from __future__ import annotations

import contextlib
import functools
import io
import json
import re
import tempfile
import unittest
from collections.abc import Callable, Collection, Sequence
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast
from unittest import mock
from urllib.parse import parse_qs

import yaml

from scripts.stack.limits import load_limits
from scripts.stack.nessie import NessieError, Reference
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import (
    admitted_launch,
    data_cache,
    docker_gate,
    gate_issued,
    host_target,
    inherited_workloads,
    local_secrets,
    proven_gate,
    run_data,
    run_minimal,
    run_registry,
    run_save,
)
from tests.fast.engine_one_off import OneOffEngine
from tests.fast.framing_wire import curl_printed
from tests.fast.gate_stand_in import bare_words, on_engine
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.inherited_support import asks_for_running, nothing_ran
from tests.fast.launch_stand_in import launched
from tests.fast.memory_nessie import MemoryNessie
from tests.fast.runner_import import import_runner, present
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_pilot_runners import old_removals
from tests.fast.test_run_registry import Engine
from tests.fast.test_runner_stdout_alone import own_stack
from tests.fast.test_tool_reply_runners import socket_tables
from tests.fast.test_vm_target_switches import scratch_ansible, snapshot, track
from tests.fast.tool_answers import staged_limits

SKIPPED = "the runners are Git-ignored and not in this checkout"
STAND_IN_SECRET = "".join(("stand", "-in-", "password-value"))
RUN = "0a1b2c3d"


def minimal(module: Any, slug: str) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug=slug, rerun="none", sources=(Path(module.__file__),), gated=getattr(module, "GATED_CHECKS", None))


def held(record: Any, case: str) -> list[bool]:
    return [item.passed for item in record.observations if item.case == case]


class LogTarget:
    """A stack target whose ``docker logs`` prints a whole log and exits ``logs_code``. Every other command works."""

    secrets_directory = "/secrets"
    compose_directory = "/compose"
    project = "stand_in"

    def __init__(self, logs_code: int) -> None:
        self.logs_code = logs_code
        self.errors: list[str] = []

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
        if args[:2] == ["docker", "logs"]:
            return self.logs_code, "a log line\n"
        if "ps" in args:
            return 0, "c" * 64 + "\n"
        return 0, json.dumps({"Id": "c" * 64, "Config": {"Env": ["PATH=/usr/bin"]}}) if "{{json .}}" in args else "{}"

    def read(self, args: list[str], *, stdin: str | None = None, timeout: float = 0, exact: bool = False) -> tuple[int, str]:
        return self.run(args, stdin=stdin, timeout=timeout)

    def read_apart(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
        return *self.run(args, stdin=stdin, timeout=timeout), ""

    def read_text(self, path: str) -> str:
        return STAND_IN_SECRET


@unittest.skipUnless(present("stack_kafka"), SKIPPED)
class KafkaLogReads(unittest.TestCase):
    def scan(self, logs_code: int) -> list[bool]:
        module = import_runner("stack_kafka")
        record = minimal(module, "stack_kafka")
        stack = module.Stack(LogTarget(logs_code), record, [])
        module.no_password_outside_its_file(stack, ["apicurio", "postgres"])
        return held(record, "no password outside its file")

    def test_the_password_scan_holds_when_every_log_read_works(self) -> None:
        self.assertEqual([True], self.scan(0))

    def test_the_password_scan_fails_when_a_log_read_fails(self) -> None:
        self.assertEqual([False], self.scan(1))

    def sizes(self, logs_code: int) -> list[bool]:
        module = import_runner("stack_kafka")
        record = minimal(module, "stack_kafka")
        stack = module.Stack(LogTarget(logs_code), record, [])
        module.log_use(stack, [])
        return held(record, "container log use")

    def test_the_log_size_check_holds_when_every_log_read_works(self) -> None:
        self.assertEqual([True], self.sizes(0))

    def test_the_log_size_check_fails_when_a_log_read_fails(self) -> None:
        self.assertEqual([False], self.sizes(1))


# The services that each runner starts in a local run, written here from the services of its cases and not read from the runner: PostgreSQL's deadline case
# starts a second server while the first is up, and the monitoring retention case a throwaway Loki beside the deployed one.
STARTED = {
    "stack_kafka": ("postgres", "kafka", "apicurio"),
    "stack_monitoring": ("postgres", "prometheus", "grafana", "loki", "alloy", "loki"),
    "stack_nessie": ("postgres", "nessie"),
    "stack_openbao": ("openbao",),
    "stack_postgres": ("postgres", "postgres"),
}


class MemoryPreflight(unittest.TestCase):
    """The memory preflight of each runner: the memory limits of the services that it starts plus the host reserve."""

    def passes(self, name: str, stdout: str, code: int = 0) -> bool:
        module = import_runner(name)
        answer = SimpleNamespace(returncode=code, stdout=stdout, stderr="")
        record = minimal(module, name)
        with mock.patch.object(module, "run_command", lambda *_, **__: answer):
            held_now = module.preflight(record, gate_record())
        self.assertEqual([held_now], [item.passed for item in record.observations])
        return bool(held_now)

    def needed(self, name: str) -> int:
        limits = load_limits()
        return (sum(limits.services[service].memory_limit_mib for service in STARTED[name]) + limits.host_reserve_mib) * 1024 * 1024

    def runners(self) -> list[str]:
        return [name for name in STARTED if present(name)]

    def test_a_daemon_that_holds_exactly_the_limits_plus_the_reserve_passes(self) -> None:
        for name in self.runners():
            with self.subTest(runner=name):
                self.assertTrue(self.passes(name, f"{self.needed(name)}\n"))

    def test_a_daemon_that_holds_one_byte_less_fails(self) -> None:
        for name in self.runners():
            with self.subTest(runner=name):
                self.assertFalse(self.passes(name, f"{self.needed(name) - 1}\n"))

    def test_a_failed_docker_info_fails(self) -> None:
        for name in self.runners():
            with self.subTest(runner=name):
                self.assertFalse(self.passes(name, f"{10**12}\n", 1))

    def test_an_unreadable_docker_info_fails(self) -> None:
        for name in self.runners():
            for stdout in ("", "not a number\n", "-1\n"):
                with self.subTest(runner=name, stdout=stdout):
                    self.assertFalse(self.passes(name, stdout))


MIGRATED = tuple(STARTED)
# The cases of each runner that stop, start, restart, recreate or run ``up`` for a service: no host run may run one.
CHANGING_CASES = {
    "stack_postgres": ("restart", "recreate", "idempotence", "guard_removed", "deadline"),
    "stack_kafka": ("restart", "registry_restarts"),
    "stack_nessie": ("restarts", "wrong_password", "idempotence"),
    "stack_openbao": ("restart", "wrong_key", "idempotence", "widened_policy", "renewal"),
    "stack_monitoring": ("down_case", "restart_case", "idempotence_case", "datasource_stopped"),
}
# The cases that each host run keeps.
HOST_CASES = {
    "stack_postgres": ("accounts", "memory", "bindings_case", "no_password_outside_its_file"),
    "stack_kafka": ("listeners", "topics", "ordering", "storage_bound", "bounds", "no_password_outside_its_file"),
    "stack_nessie": ("api_cases", "container_user", "memory", "ports", "no_password_outside_its_file"),
    "stack_openbao": ("policy_cases", "private_files", "container_user", "memory", "published_port", "no_secret_outside_its_file"),
    "stack_monitoring": (
        "metrics_case",
        "logs_case",
        "deployed_configuration",
        "memory_case",
        "grafana_case",
        "secrets_case",
        "retention_case",
    ),
}


def classified() -> Any:
    """The output class that each of these runners needs in ``run_data.CLASSES`` and ``NO_CASE_TABLES``."""
    table = dict(run_data.CLASSES) | {name: run_data.Policy(run_data.DEVELOPMENT, scanned=False) for name in MIGRATED}
    return mock.patch.multiple(run_data, CLASSES=MappingProxyType(table), NO_CASE_TABLES=run_data.NO_CASE_TABLES | set(MIGRATED))


def ported(*names: str) -> list[str]:
    return [name for name in names if present(name)]


class MinimalSources(unittest.TestCase):
    def test_no_runner_can_put_a_value_into_its_record_or_on_the_console(self) -> None:
        for name in ported(*CHANGING_CASES):
            with self.subTest(runner=name):
                self.assertEqual([], run_minimal.source_problems(Path(str(import_runner(name).__file__)).read_text()))

    def test_no_runner_removes_anything_but_through_the_shared_cleaner(self) -> None:
        for name in ported(*CHANGING_CASES):
            with self.subTest(runner=name):
                self.assertEqual([], old_removals(Path(str(import_runner(name).__file__)).read_text()))


# The rendered Compose model and the service table of a stack that runs PostgreSQL and Nessie, which a password scan reads whole (``stack_nessie``).
COMPOSE_MODEL = "name: surgical_risk\nservices:\n  postgres:\n    image: stand-in\n  nessie:\n    image: stand-in\n"


def service_table(project: str) -> str:
    """The whole service table of ``project``, its name column as wide as its longest container name, as Compose prints it."""
    rows = (
        ("NAME", "IMAGE", "SERVICE", "STATUS"),
        *((f"{project}-{service}-1", "stand-in", service, "Up 2 minutes (healthy)") for service in ("nessie", "postgres")),
    )
    width = max(len(row[0]) for row in rows) + 3
    return "".join(f"{name:<{width}}{image:<11}{service:<11}{status}\n" for name, image, service, status in rows)


def compose_reads(words: list[str]) -> str | None:
    """What a stack that runs PostgreSQL and Nessie prints for its rendered model and its whole service table, or None for any other command."""
    if "compose" not in words:
        return None
    if "config" in words and "--services" not in words and "--format" not in words:
        return COMPOSE_MODEL
    if "config" in words and "--format" in words:
        return json.dumps({"name": "surgical_risk", "services": {"openbao": {"image": "stand-in"}}}) + "\n"
    if "ps" in words and "--all" in words and "--quiet" not in words:
        return service_table(words[words.index("--project-name") + 1])
    return None


class Healthy:
    """A deployed stack that says that its services are healthy. It records each command that it is sent."""

    name = "live host"
    compose_directory = "/opt/platform/compose"
    secrets_directory = "/opt/platform/secrets"
    project = "surgical_risk"
    port = 8200
    env_files: list[str] = []
    ports: dict[str, int] = {}

    def __init__(self) -> None:
        self.sent: list[list[str]] = []
        self.errors: list[str] = []

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
        self.sent.append(list(args))
        composed = compose_reads(args)
        if composed is not None:
            return 0, composed
        if "inspect" in args and ("{{json .}}" in args or "--format" not in args):
            document = {"Id": "c" * 64, "Config": {"Env": ["PATH=/usr/bin"]}}
            return 0, json.dumps(document if "--format" in args else [document])
        if "ps" in args:
            return 0, "c" * 64 + "\n"
        if "{{.State.Health.Status}}" in args:
            return 0, "healthy\n"
        if "{{.State.Status}}/{{if .State.Health}}{{.State.Health.Status}}{{end}}" in args:
            return 0, "running/healthy"
        if "{{json .NetworkSettings.Ports}}" in args:
            return 0, '{"5432/tcp": [{"HostIp": "127.0.0.1"}]}'
        return 0, ""

    def read(self, args: list[str], *, stdin: str | None = None, timeout: float = 0, exact: bool = False) -> tuple[int, str]:
        return self.run(args, stdin=stdin, timeout=timeout)

    def read_apart(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
        # A read whose reader judges both streams, and a one-off's own command: this host writes nothing to standard error.
        code, out = self.read(args, stdin=stdin, timeout=timeout)
        return code, out, ""

    def read_text(self, path: str) -> str:
        return STAND_IN_SECRET

    def http(self, *_: Any, **__: Any) -> tuple[int, dict[str, Any]]:
        """An OpenBao that is unsealed, signs in any role and renews its token."""
        return 200, {"sealed": False, "initialized": True, "type": "static", "auth": {"client_token": "stand-in", "renewable": True}}


class EmptyCatalog:
    """The deployed Nessie of a host run whose cases are stood in: it makes a branch, and lists and deletes what it holds."""

    def __init__(self, *_: Any, **__: Any) -> None:
        self.held: dict[str, Reference] = EmptyCatalog.made

    made: dict[str, Reference] = {}

    def create_branch(self, name: str, from_name: str) -> Reference:
        self.held[name] = Reference("BRANCH", name, "a" * 64)
        return self.held[name]

    def reference(self, name: str) -> Reference:
        if name not in self.held:
            raise NessieError("not found", status=404, error_code="REFERENCE_NOT_FOUND")
        return self.held[name]

    def delete_reference(self, name: str, hash_value: str, kind: str | None = None) -> None:
        del self.held[name]

    def request(self, method: str, path: str, body: Any = None, query: Any = None) -> Any:
        references = [{"type": "BRANCH", "name": "main", "hash": "a" * 64}]
        references += [{"type": item.kind, "name": item.name, "hash": item.hash} for item in self.held.values()]
        return {"references": references, "hasMore": False}


def run_main(case: unittest.TestCase, name: str, argv: list[str], patches: list[Any]) -> tuple[int, Path]:
    """``main`` of the runner ``name`` in a folder of its own, with no command that reaches the real launcher."""
    private_tempdir(case)
    module = import_runner(name)
    root = Path(case.enterContext(tempfile.TemporaryDirectory(prefix=f"services_{name}_")))
    (root / "compose").symlink_to(ROOT / "compose")
    (root / "ansible").symlink_to(ROOT / "ansible")
    everything = [
        classified(),
        mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
        mock.patch.object(run_record, "ROOT", root),
        mock.patch.object(module, "ROOT", root),
        mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64), create=True),
        # The gate's table names the Python of the checkout; here the runner's checkout is this folder.
        mock.patch.dict(docker_gate.PROGRAMS, {str(root / ".venv" / "bin" / "python"): docker_gate.SCRIPTS}),
        mock.patch("scripts.process.subprocess.Popen", side_effect=AssertionError("a command reached the real launcher")),
        mock.patch("sys.argv", [name, *argv]),
        mock.patch.object(host_target.HostTarget, "machine", return_value=None),
        *patches,
    ]
    with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        for patch in everything:
            stack.enter_context(patch)
        code = module.main()
    return code, root


class HostRuns(unittest.TestCase):
    """A host run of each runner runs none of the cases that change a deployed service, and its other cases."""

    def host(self, name: str, extra: Callable[[Any], list[Any]] = lambda _: []) -> list[str]:
        module = import_runner(name)
        ran: list[str] = []

        def stub(case_name: str) -> Callable[..., Any]:
            def called(*_: Any, **__: Any) -> Any:
                ran.append(case_name)
                return []

            return called

        cases = [*CHANGING_CASES[name], *HOST_CASES[name]]
        patches = [mock.patch.object(module, case_name, stub(case_name), create=True) for case_name in cases]
        patches.append(mock.patch.object(module, "Remote", lambda _machine: Healthy()))
        patches.append(mock.patch.object(module, "run_command", lambda *_, **__: SimpleNamespace(returncode=0, stdout="", stderr=""), create=True))
        run_main(self, name, ["host"], [*patches, *extra(module)])
        return ran

    def test_no_host_run_runs_a_case_that_changes_a_deployed_service(self) -> None:
        for name in ported(*CHANGING_CASES):
            with self.subTest(runner=name):
                ran = self.host(name, HOST_PATCHES.get(name, lambda _: []))
                self.assertEqual([], [case_name for case_name in ran if case_name in CHANGING_CASES[name]])
                self.assertEqual(sorted(HOST_CASES[name]), sorted(set(ran) & set(HOST_CASES[name])))


HOST_PATCHES: dict[str, Callable[[Any], list[Any]]] = {
    "stack_kafka": lambda module: [mock.patch.object(module, "registry_case", lambda *_: None, create=True)],
    "stack_nessie": lambda module: [mock.patch.object(module, "ExecClient", EmptyCatalog)],
}


def names_given(command: list[str]) -> list[str]:
    """Each name that a Docker command gives what it creates: the --name of a run and the volume of a volume create."""
    names = [command[command.index("--name") + 1]] if "--name" in command else []
    return names + ([command[-1]] if command[1:3] == ["volume", "create"] else [])


def registered_names(runs: Path) -> set[str]:
    """The names that the registry file of the one run under ``runs`` holds now."""
    (path,) = runs.glob(f"*/{run_registry.REGISTRY_FILE}")
    return {str(line["name"]) for line in run_registry.read_lines(path) if line["event"] == "add"}


def made_early(project: str, services: Collection[str], runs: Path) -> list[str]:
    """What an ``up`` of ``services`` can make that the run's registry does not hold at the moment of the ``up``."""
    expected = {f"{project}_default", *(f"{project}-{service}-1" for service in services), *(f"{project}_{service}_data" for service in services)}
    return sorted(expected - registered_names(runs))


def compose_made(engine: Engine, project: str, services: Collection[str]) -> None:
    """What an ``up`` of ``services`` leaves on ``engine``, written here from compose/services/*.yml: the container and the data volume of each service and
    the project's network, each with the project's label."""
    label = f"{run_registry.COMPOSE_LABEL}={project}"
    engine.add("network", f"{project}_default", label)
    for service in services:
        engine.add("container", f"{project}-{service}-1", label)
        engine.add("volume", f"{project}_{service}_data", label)


def present_images(engine: Engine) -> Callable[[list[str]], tuple[int, str]]:
    """``engine`` on a machine that holds every image: a read of an image's ID answers with one ID, and every other command goes to ``engine``."""

    def docker(words: list[str]) -> tuple[int, str]:
        return (0, "sha256:" + "e" * 64 + "\n") if words[:4] == ["image", "inspect", "--format", "{{.Id}}"] else engine(words)

    return docker


def entry_gone(index: int, entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A listing without its entry at ``index``."""
    return entries[:index] + entries[index + 1 :]


def entry_twice(index: int, entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A listing that holds its entry at ``index`` a second time."""
    return [*entries, entries[index]]


def docker_stand_in(engine: Engine, module: Any, early: list[str]) -> Callable[..., Any]:
    """The launcher of a local run: ``docker info`` answers, each ``up`` of the run's project makes its services and fails, and every other command works."""

    def command(program: str, given: list[str], **_: Any) -> SimpleNamespace:
        # The words after the Docker step gate's own daemon option (rule G1).
        arguments = bare_words(program, given)
        if program == "docker" and asks_for_running(arguments):
            # The reads of what ran before the run (``inherited_workloads``): nothing did in this stand-in.
            code, out, err = nothing_ran(arguments)
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)
        if program == "docker" and arguments[:1] == ["info"]:
            return SimpleNamespace(returncode=0, stdout=f"{10**12}\n", stderr="")
        if program == "docker" and arguments[:4] == ["image", "inspect", "--format", "{{.Id}}"]:
            # This machine holds every image of the run's one-offs.
            return SimpleNamespace(returncode=0, stdout="sha256:" + "e" * 64 + "\n", stderr="")
        if program == "docker" and ("inspect" in arguments[:2] or arguments[1:2] == ["ls"] or arguments[:1] == ["ps"]):
            # A read of a name, as the one launch path reads each name free before its launch (design M4): the engine answers it.
            code, out, err = engine.apart(list(arguments))
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)
        if program == "docker" and "up" in arguments:
            launched()
            project = arguments[arguments.index("--project-name") + 1]
            services = [word for word in arguments if word in SERVICE_NAMES]
            early.extend(made_early(project, services, module.ROOT / "runs"))
            compose_made(engine, project, services)
            return SimpleNamespace(returncode=1, stdout="", stderr="")
        if program == "docker" and (arguments[:1] in (["rm"], ["stop"]) or arguments[:2] in (["volume", "rm"], ["network", "rm"], ["image", "rm"])):
            # A stop or a removal of the shared cleaner, which goes through the gate to the runner's launcher: the engine answers it.
            code, out, err = engine.apart(list(arguments))
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    return command


SERVICE_NAMES = frozenset(service for services in STARTED.values() for service in services)


CODE_LOCATION_INPUTS = ["heavy.env", "AWS_CLIENT_CONFIG_FILE", "ORCHESTRATOR_ACCESS_DIR", "START_REQUESTS_ACCESS_DIR", "START_RESULTS_ACCESS_DIR"]


def code_location_inputs(host_env: Path) -> list[str]:
    """Which of ``CODE_LOCATION_INPUTS`` the settings file ``host_env`` and its folder give the Dagster code location, each readable by the container's user:
    Compose refuses to start the service without the first, and without a line for the others it takes a path of the deployed host, which no computer of a
    local run has."""
    settings = dict(line.split("=", 1) for line in host_env.read_text().splitlines() if "=" in line)
    heavy = host_env.with_name("heavy.env")
    client, access, requests, results = (Path(settings.get(name, "/no_such_path")) for name in CODE_LOCATION_INPUTS[1:])
    # The folders of the host starter's requests, which the deploy makes: the code location writes in them and makes none.
    written = [requests, *(requests / name for name in ("ready", "jobs", "inputs"))]
    held = (
        heavy.is_file() and re.fullmatch(r"HEAVY_MEMORY_MIB=[1-9][0-9]*\n", heavy.read_text()) is not None,
        client.is_file() and client.stat().st_mode & 0o004 != 0,
        access.is_dir() and access.stat().st_mode & 0o005 == 0o005,
        all(folder.is_dir() and folder.stat().st_mode & 0o007 == 0o007 for folder in written),
        results.is_dir() and results.stat().st_mode & 0o005 == 0o005,
    )
    return [name for name, there in zip(CODE_LOCATION_INPUTS, held, strict=True) if there]


class GivenFiles:
    """The launcher ``command`` of a local run, which also notes what gave the secret files their owners and the first ``up`` of the project: in ``steps`` the
    one-off's lines (``uid:gid mode path``) and ``up``, and in ``mounted`` for that ``up`` whether the settings file of the project names the folder that the
    one-off got as its secrets folder. ``texts`` holds the text of each given file and ``settings`` the last settings. After the one-off this computer's user
    can read no given file, as on Linux, where another user owns it. ``stand_ins`` holds the k3s and Airbyte stand-ins that any user can read, and ``inputs``
    what the run itself gives the Dagster code location of its other inputs (``code_location_inputs``)."""

    def __init__(self, command: Callable[..., Any]) -> None:
        self.command = command
        self.steps: list[Any] = []
        self.folder = Path("/no_folder_was_given")
        self.mounted: list[bool] = []
        self.texts: dict[str, str] = {}
        self.settings = ""
        self.stand_ins: list[str] = []
        self.inputs: list[str] = []

    def __call__(self, program: str, given: list[str], **options: Any) -> Any:
        # The words after the Docker step gate's own daemon option (rule G1).
        arguments = bare_words(program, given)
        if arguments[:1] == ["run"] and "--name" in arguments and arguments[arguments.index("--name") + 1].endswith("-secrets"):
            self.steps.append(sorted(str(options.get("input_text")).splitlines()))
            self.folder = Path(arguments[arguments.index("--volume") + 1].removesuffix(f":{local_secrets.MOUNT}"))
            for relative in [line.split()[2] for line in self.steps[-1]]:
                self.texts[relative] = (self.folder / relative).read_text()
                (self.folder / relative).chmod(0)
        elif "up" in arguments and "--project-name" in arguments:
            self.steps.append("up")
            files = [Path(arguments[index + 1]) for index, word in enumerate(arguments) if word == "--env-file"]
            self.settings = "".join(path.read_text() for path in files if path.name == "host.env")
            self.mounted.append(f"SECRETS_DIR={self.folder}\n" in self.settings)
            placed = [self.folder / relative for relative in local_secrets.CODE_LOCATION_STAND_INS]
            self.stand_ins = [path.relative_to(self.folder).as_posix() for path in placed if path.is_file() and path.stat().st_mode & 0o004]
            self.inputs = [name for path in files if path.name == "host.env" for name in code_location_inputs(path)]
        return self.command(program, arguments, **options)

    def patches(self, module: Any) -> list[Any]:
        return [mock.patch.object(module, "run_command", self), *owners_given()]


def owners_given(*differing: str) -> list[Any]:
    """The stand-in engine changes no owner and reads no image's volumes: test_local_secrets proves both reads. ``differing``: the accounts whose file still
    has another owner after the one-off."""
    return [
        mock.patch.object(local_secrets.LocalSecrets, "differing", lambda _: list(differing)),
        mock.patch.object(local_secrets, "image_volumes", lambda *_: []),
    ]


# The lines of the one-off of a run of the Dagster services: PostgreSQL's administrator and the account of Dagster, whose container runs as user 10001.
DAGSTER_LINES = ["0:0 0400 postgres/postgres.password", "10001:10001 0400 postgres/dagster.password"]


def kafka_passwords(
    _registry: run_registry.Registry, scratch: Path, name: str, tasks_from: str, variables: dict[str, Any]
) -> tuple[int, str, tuple[int, int, int]]:
    """The deploy role's task files of the Kafka runner: the passwords task makes its two files as this computer's user, and each task passes."""
    folder = Path(variables["compose_stack_secrets_directory"]) / "postgres"
    if name == "passwords":
        folder.mkdir(parents=True)
        for account in ("postgres", "apicurio"):
            (folder / f"{account}.password").write_text(STAND_IN_SECRET)
    return 0, "", (1, 0, 0)


def openbao_admin(
    _registry: run_registry.Registry, scratch: Path, name: str, variables: dict[str, Any], tasks_from: str
) -> tuple[int, str, tuple[int, int, int]]:
    """The OpenBao role's preparation: it makes the admin secret ID as this computer's user."""
    made = Path(variables["openbao_secrets_directory"]) / "openbao"
    made.mkdir(parents=True)
    (made / "bootstrap.secret_id").write_text(STAND_IN_SECRET)
    return 0, "", (1, 0, 0)


ROLE_STEPS = {"run_task": kafka_passwords, "run_role": openbao_admin}


class LocalRuns(unittest.TestCase):
    """A local run whose first start fails: what that start made is registered before it, proved and removed by the shared cleaner, and nothing is left."""

    def local(self, name: str, patches: Callable[[Any, Engine], list[Any]]) -> tuple[dict[str, Any], run_registry.Registry, Engine]:
        module = import_runner(name)
        engine = Engine()
        shared = [
            # The image of the one-off that gives the secret files declares no volume: test_local_secrets proves the read of an image's volumes.
            mock.patch.object(local_secrets, "image_volumes", lambda *_: []),
            mock.patch.object(module, "free_port", lambda *_: 15400, create=True),
            mock.patch.object(module, "free_ports", lambda count: [16000 + number for number in range(count)], create=True),
        ]
        self.early: list[str] = []
        code, root = run_main(self, name, [], [*shared, *patches(module, engine)])
        self.assertEqual(1, code)
        (folder,) = (root / "runs").iterdir()
        record = json.loads((folder / "record.json").read_text())
        # Each resource that an ``up`` or a playbook could make was in the registry at the moment of its launch.
        self.assertEqual([], self.early)
        return record, run_registry.Registry.load(folder / "registry.jsonl"), engine

    def assert_cleared(self, record: dict[str, Any], entries: run_registry.Registry, engine: Engine, *failed_cases: str) -> None:
        self.assertEqual(("fail", run_minimal.CLEAN), (record["outcome"], record["cleanup"]), record)
        self.assertEqual(list(failed_cases), [item["case"] for item in record["observations"] if not item["passed"]])
        self.assertEqual({}, engine.held)
        self.assertTrue(entries.entries("container"))
        self.assertTrue(all(entries.run in entry.name for entry in entries.entries()))
        self.assertEqual([], [entry.name for entry in entries.entries("folder") if Path(entry.name).exists()])
        self.assertNotIn(STAND_IN_SECRET, json.dumps(record))

    def assert_given_first(self, given: GivenFiles, *lines: str) -> None:
        """One root one-off gave each file of ``lines`` to its owner before the first ``up``, whose settings name the same folder."""
        self.assertEqual([sorted(lines), "up"], given.steps[:2])
        self.assertTrue(given.mounted[0], "the services mount another folder than the one whose files have their owners")

    def assert_left(self, record: dict[str, Any], entries: run_registry.Registry, engine: Engine, first_case: str) -> None:
        """What the run's ``up`` made is removed; what it never asked to make is unresolved, so the cleanup is not clean and the record names its kind."""
        failures = [item["case"] for item in record["observations"] if not item["passed"]]
        kinds = {entry.kind for entry in entries.unresolved()}
        self.assertEqual([first_case], [case for case in failures if case not in (*run_minimal.UNRESOLVED.values(), run_minimal.READ_BACK)])
        self.assertEqual({run_minimal.UNRESOLVED[kind] for kind in kinds}, set(failures) & set(run_minimal.UNRESOLVED.values()))
        self.assertEqual(("fail", run_minimal.LEFT), (record["outcome"], record["cleanup"]))
        self.assertEqual({}, engine.held)
        self.assertTrue(entries.entries("container"))
        self.assertTrue(all(entries.run in entry.name for entry in entries.entries()))
        self.assertEqual([], [entry.name for entry in entries.entries("folder") if Path(entry.name).exists()])

    @unittest.skipUnless(present("stack_postgres"), SKIPPED)
    def test_the_local_postgres_run(self) -> None:
        def patches(module: Any, engine: Engine) -> list[Any]:
            def role(
                _registry: Any, scratch: Path, name: str, variables: dict[str, Any], tasks_from: str | None = None
            ) -> tuple[int, str, tuple[int, int, int]]:
                self.early.extend(made_early(variables["compose_stack_project"], ["postgres"], module.ROOT / "runs"))
                compose_made(engine, variables["compose_stack_project"], ["postgres"])
                return 1, "", (0, 0, 1)

            return [mock.patch.object(module, "run_role", role), mock.patch.object(module, "run_command", docker_stand_in(engine, module, self.early))]

        record, entries, engine = self.local("stack_postgres", patches)
        self.assert_cleared(record, entries, engine, "first deploy")
        # Design M4: the project is launch-unique, and each name that the first deploy can make was read free before it.
        docker = entries.entries(*run_registry.DOCKER_KINDS)
        self.assertEqual([], [entry.name for entry in docker if not re.match(rf"stack_postgres-{RUN}-[0-9a-f]{{8}}[-_]", entry.name)])
        self.assertEqual([], [entry.name for entry in docker if not entries.cleared(entry)])

    @unittest.skipUnless(present("stack_postgres"), SKIPPED)
    def test_a_taken_name_of_the_postgres_project_launches_nothing_and_is_never_removed(self) -> None:
        taken = f"stack_postgres-{RUN}-89abcdef-postgres-1"
        played: list[str] = []

        def patches(module: Any, engine: Engine) -> list[Any]:
            engine.add("container", taken, "synthetic.owner=another")

            def role(scratch: Path, name: str, variables: dict[str, Any], tasks_from: str | None = None) -> tuple[int, str, tuple[int, int, int]]:
                played.append(name)
                return 0, "", (1, 0, 0)

            return [
                mock.patch.object(run_registry, "launch_name", lambda registry, stem: f"{stem}-{registry.run}-89abcdef"),
                mock.patch.object(module, "run_role", role),
                mock.patch.object(module, "run_command", docker_stand_in(engine, module, self.early)),
            ]

        record, _, engine = self.local("stack_postgres", patches)
        self.assertEqual([], played)
        self.assertIn('"refused, not launched": true', json.dumps(record))
        self.assertEqual({("container", taken): {"synthetic.owner": "another"}}, engine.held)
        self.assertEqual(run_minimal.CLEAN, record["cleanup"])

    @unittest.skipUnless(present("stack_kafka"), SKIPPED)
    def test_the_local_kafka_run(self) -> None:
        given: list[GivenFiles] = []

        def patches(module: Any, engine: Engine) -> list[Any]:
            given.append(GivenFiles(docker_stand_in(engine, module, self.early)))
            return [
                mock.patch.object(module, "run_task", kafka_passwords),
                mock.patch.object(module.Stack, "wait_healthy", lambda *_: None),
                *given[0].patches(module),
            ]

        record, entries, engine = self.local("stack_kafka", patches)
        self.assert_cleared(record, entries, engine, "deploy", "measured use read")
        self.assert_given_first(given[0], "0:0 0400 postgres/postgres.password", "10002:10002 0400 postgres/apicurio.password")
        self.assertEqual({STAND_IN_SECRET}, set(given[0].texts.values()), "the services get another password than the role's task made")
        # Design M4: the project is launch-unique, and each name that the first ``up`` can make was read free before it.
        docker = entries.entries(*run_registry.DOCKER_KINDS)
        self.assertEqual([], [entry.name for entry in docker if not re.match(rf"p8_kafka-{RUN}-[0-9a-f]{{8}}[-_]", entry.name)])
        self.assertEqual([], [entry.name for entry in docker if not entries.cleared(entry) and "postgres" in entry.name])

    @unittest.skipUnless(present("stack_kafka"), SKIPPED)
    def test_a_kafka_run_whose_passwords_task_failed_starts_nothing(self) -> None:
        given: list[GivenFiles] = []

        def patches(module: Any, engine: Engine) -> list[Any]:
            given.append(GivenFiles(docker_stand_in(engine, module, self.early)))
            return [mock.patch.object(module, "run_task", lambda *_: (2, "", (0, 0, 1))), *given[0].patches(module)]

        record, _, _ = self.local("stack_kafka", patches)
        self.assertEqual(["password files", "measured use read"], [item["case"] for item in record["observations"] if not item["passed"]])
        self.assertEqual([], given[0].steps)

    def test_a_secret_file_that_keeps_another_owner_starts_no_service(self) -> None:
        for name, account in (("stack_kafka", "apicurio"), ("stack_openbao", "openbao_unlock_key"), ("stack_monitoring", "grafana")):
            with self.subTest(runner=name):
                if not present(name):
                    self.skipTest(SKIPPED)
                given: list[GivenFiles] = []

                def patches(module: Any, engine: Engine, given: list[GivenFiles] = given, account: str = account) -> list[Any]:
                    given.append(GivenFiles(docker_stand_in(engine, module, self.early)))
                    steps = [mock.patch.object(module, step, stand_in) for step, stand_in in ROLE_STEPS.items() if hasattr(module, step)]
                    return [mock.patch.object(module, "run_command", given[0]), *steps, *owners_given(account)]

                record, _, engine = self.local(name, patches)
                self.assertIn("secret files", [item["case"] for item in record["observations"] if not item["passed"]])
                self.assertEqual([1, 0], [len(given[0].steps), given[0].steps.count("up")])
                self.assertEqual({}, engine.held)

    @unittest.skipUnless(present("stack_kafka"), SKIPPED)
    def test_a_taken_name_of_the_kafka_project_launches_nothing_and_is_never_removed(self) -> None:
        taken = f"p8_kafka-{RUN}-89abcdef-postgres-1"
        sent: list[list[str]] = []

        def patches(module: Any, engine: Engine) -> list[Any]:
            engine.add("container", taken, "synthetic.owner=another")
            stand_in = docker_stand_in(engine, module, self.early)

            def command(program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
                sent.append([program, *arguments])
                return cast(SimpleNamespace, stand_in(program, arguments, **options))

            return [
                mock.patch.object(run_registry, "launch_name", lambda registry, stem: f"{stem}-{registry.run}-89abcdef"),
                mock.patch.object(module, "run_task", kafka_passwords),
                mock.patch.object(module.Stack, "wait_healthy", lambda *_: None),
                mock.patch.object(module, "run_command", command),
                mock.patch.object(local_secrets.LocalSecrets, "differing", lambda _: []),
            ]

        record, entries, engine = self.local("stack_kafka", patches)
        self.assertEqual([], [words for words in sent if "up" in words])
        self.assertIn('"refused, not launched": true', json.dumps(record))
        self.assertEqual({("container", taken): {"synthetic.owner": "another"}}, engine.held)
        self.assertEqual(run_minimal.CLEAN, record["cleanup"])

    @unittest.skipUnless(present("stack_nessie"), SKIPPED)
    def test_the_local_nessie_run(self) -> None:
        def patches(module: Any, engine: Engine) -> list[Any]:
            standing_in = docker_stand_in(engine, module, self.early)
            # The gate runs the run's own engine steps and one-offs (``proven_gate.engine``, ``proven_gate.one_off``). Round 18: it creates each one-off,
            # starts it, reads its state and removes it; the stand-in engine gives the one-off's command to the stand-in as a ``run --rm``.
            return [
                mock.patch.object(module, "run_command", standing_in),
                mock.patch.object(proven_gate, "run_command", OneOffEngine.wrapping(standing_in)),
                # The stand-in engine changes no owner: the host's read of the owners is proved in test_local_secrets.
                mock.patch.object(module.local_secrets.LocalSecrets, "differing", lambda _: []),
            ]

        record, entries, engine = self.local("stack_nessie", patches)
        # The first ``up`` fails, so Nessie is never asked for: its container and volume stay registered and unresolved.
        self.assert_left(record, entries, engine, "first start")
        unresolved = [entry.name for entry in entries.unresolved()]
        self.assertEqual(1, len(unresolved))
        self.assertRegex(unresolved[0], rf"^stack_nessie-{RUN}-[0-9a-f]{{8}}-nessie-1$")

    @unittest.skipUnless(present("stack_nessie"), SKIPPED)
    def test_a_local_nessie_run_that_is_interrupted_while_the_secret_files_are_given_removes_the_one_off_before_its_folder(self) -> None:
        # Ctrl-C reaches the run while the one-off that gives the secret files runs: its client ends with no answer and the container stays, running with the
        # run's name and label and mounting the run's secrets folder. The teardown removes it by that name and label, and only then the scratch folder.
        def patches(module: Any, engine: Engine) -> list[Any]:
            standing_in = docker_stand_in(engine, module, self.early)

            def command(program: str, given: list[str], **options: Any) -> Any:
                arguments = bare_words(program, given)
                if program == "docker" and arguments[:1] == ["run"] and arguments[arguments.index("--name") + 1].endswith("-secrets"):
                    engine.add("container", arguments[arguments.index("--name") + 1], arguments[arguments.index("--label") + 1], running=True)
                    raise KeyboardInterrupt
                return standing_in(program, arguments, **options)

            return [
                mock.patch.object(module, "run_command", command),
                mock.patch.object(proven_gate, "run_command", OneOffEngine.wrapping(command)),
                mock.patch.object(module.local_secrets.LocalSecrets, "differing", lambda _: []),
            ]

        record, entries, engine = self.local("stack_nessie", patches)
        self.assertEqual({}, engine.held, "the one-off that the interrupt left is still there")
        self.assertEqual([], [entry.name for entry in entries.entries("folder") if Path(entry.name).exists()])
        self.assertEqual((run_minimal.CLEAN, "blocked"), (record["cleanup"], record["outcome"].split(":")[0]))

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_the_local_openbao_run(self) -> None:
        given: list[GivenFiles] = []

        def patches(module: Any, engine: Engine) -> list[Any]:
            given.append(GivenFiles(docker_stand_in(engine, module, self.early)))
            return [mock.patch.object(module, "run_role", openbao_admin), *given[0].patches(module)]

        record, entries, engine = self.local("stack_openbao", patches)
        self.assert_cleared(record, entries, engine, "first start")
        self.assert_given_first(given[0], "100:1000 0400 openbao/bootstrap.secret_id", "100:1000 0400 openbao/unlock.env")
        self.assertEqual(STAND_IN_SECRET, given[0].texts["openbao/bootstrap.secret_id"], "OpenBao gets another admin secret ID than the role's")
        self.assertRegex(given[0].texts["openbao/unlock.env"], r"\AOPENBAO_UNLOCK_KEY=[0-9a-f]{64}\n\Z")
        self.assertIn(f"OPENBAO_UNLOCK_KEY_FILE={given[0].folder}/openbao/unlock.env\n", given[0].settings)
        docker = entries.entries(*run_registry.DOCKER_KINDS)
        self.assertEqual([], [entry.name for entry in docker if not re.match(rf"p2_openbao-{RUN}-[0-9a-f]{{8}}[-_]", entry.name)])

    @unittest.skipUnless(present("stack_monitoring"), SKIPPED)
    def test_the_local_monitoring_run(self) -> None:
        given: list[GivenFiles] = []

        def patches(module: Any, engine: Engine) -> list[Any]:
            given.append(GivenFiles(docker_stand_in(engine, module, self.early)))
            return given[0].patches(module)

        record, entries, engine = self.local("stack_monitoring", patches)
        # Design M4: the first ``up`` fails, so the other services are never asked for: their containers stay registered and unresolved, and what the ``up``
        # read free is removed by its name.
        self.assert_left(record, entries, engine, "first start of PostgreSQL")
        lines = ("0:0 0400 postgres/postgres.password", "0:0 0400 postgres/alloy.password", "472:0 0400 grafana/admin.password")
        self.assert_given_first(given[0], *lines)
        docker = entries.entries(*run_registry.DOCKER_KINDS)
        self.assertEqual([], [entry.name for entry in docker if not re.match(rf"p2_monitoring-{RUN}-[0-9a-f]{{8}}[-_]", entry.name)])


def stack_marker_name(labelled: bool) -> str:
    return "stand-in-marker" if labelled else "stand-in-outside"


@unittest.skipUnless(present("stack_monitoring"), SKIPPED)
class MonitoringOwnStack(unittest.TestCase):
    """The monitoring runner's own containers on a host are registered under the run's name and label, and no Compose command that changes a service is sent
    to a stack that is not the run's own."""

    def stack(self) -> tuple[Any, run_registry.Registry, Healthy]:
        module = import_runner("stack_monitoring")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="monitoring_own_"))), RUN)
        target = HostDockerEngine()
        return module.Stack(target, minimal(module, "stack_monitoring"), RUN, registry), registry, target

    def test_no_changing_compose_command_reaches_a_deployed_stack(self) -> None:
        stack, _, target = self.stack()
        for verb in ("up", "restart", "stop", "start", "kill", "rm", "down"):
            with self.subTest(verb=verb), self.assertRaises(RuntimeError):
                stack.compose_run(verb, "loki")
        self.assertEqual([], target.sent)

    def test_the_log_of_a_container_outside_the_stack_is_missing_only_when_that_container_wrote_its_lines(self) -> None:
        for name, reply, passed in (
            ("it wrote", lambda token: (0, f"SEQ {token}-out 0\nSEQ {token}-out 1\n", ""), True),
            ("it wrote nothing", lambda _token: (0, "", ""), False),
            ("its log was not read", lambda token: (1, f"SEQ {token}-out 0\n", "unexpected EOF\n"), False),
            ("another container's lines", lambda token: (0, f"SEQ {token}-in 0\n", ""), False),
        ):
            with self.subTest(name):
                stack, _, _ = self.stack()
                module = import_runner("stack_monitoring")
                inside = {"project": stack.target.project, "service": "marker", "container": stack_marker_name(True)}
                stack.loki_lines = lambda *_, inside=inside, token=stack.token, **_k: [(1, inside, f"SEQ {token}-in 0")]
                stack.no_lines = lambda *_: True
                stack.target.read_apart = lambda _args, reply=reply, token=stack.token, **_: reply(token)
                with (
                    mock.patch.object(module, "start_marker", lambda _stack, labelled: stack_marker_name(labelled)),
                    mock.patch.object(module, "time", SimpleNamespace(sleep=lambda _seconds: None, time_ns=lambda: 10**18)),
                    mock.patch.object(module, "wait_for", lambda _what, _seconds, probe: probe()),
                ):
                    module.logs_case(stack)
                found = {item.case: item.passed for item in stack.record.observations}
                self.assertEqual({"log of a container of the stack": True, "log of a container outside the stack": passed}, found)

    def test_a_host_removal_is_sent_to_the_hosts_docker_and_not_to_this_computers(self) -> None:
        stack, registry, target = self.stack()
        stack.volume(f"p2m_retention_{RUN}")
        (entry,) = registry.entries()
        target.sent.clear()
        # This computer's Docker is reached only through the run's Docker step gate, whose launcher is the runner's own (round 7).
        with mock.patch.object(import_runner("stack_monitoring"), "run_command", side_effect=AssertionError("this computer's Docker")):
            stack.cleaner().remove(entry)
        # Design M4: the volume was read free before its create, so the one cleanup removes it by its exact name.
        self.assertEqual(["docker", "volume", "rm"], target.sent[0][:3])
        self.assertEqual(entry.name, target.sent[0][-1])

    def test_each_container_and_volume_of_a_case_is_registered_with_the_runs_label_before_it_is_made(self) -> None:
        stack, registry, target = self.stack()
        answered = target.run
        early: list[str] = []

        def launch(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
            # At the launch itself, each name that the command gives is registered already.
            early.extend(name for name in names_given(args) if name not in {entry.name for entry in registry.entries()})
            return answered(args, stdin=stdin, timeout=timeout)

        target.run = launch  # type: ignore[method-assign]
        stack.detached(f"p2m_marker_{RUN}", "alpine:3.20")
        stack.one_off("wal", ["alpine:3.20", "true"])
        stack.volume(f"p2m_retention_{RUN}")
        entries = registry.entries()
        self.assertEqual(["container", "container", "volume"], [entry.kind for entry in entries])
        self.assertTrue(all(RUN in entry.name and entry.label == f"{run_registry.RUN_LABEL}={RUN}" for entry in entries))
        self.assertTrue(all(registry.owns(entry) for entry in entries))
        named = [sent for sent in target.sent if "run" in sent or "create" in sent]
        self.assertEqual(3, len(named))
        self.assertTrue(all(entry.label in sent for entry, sent in zip(entries, named, strict=True)))
        self.assertEqual([], early)


@unittest.skipUnless(present("stack_kafka"), SKIPPED)
class KafkaHostTopics(unittest.TestCase):
    """The topics that a host run makes on the deployed broker are the run's only after the broker's own exit 0, and only those are deleted."""

    def stack(self, create_code: int) -> tuple[Any, run_registry.Registry, Healthy]:
        module = import_runner("stack_kafka")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="kafka_topics_"))), RUN)
        target = Healthy()
        answers = target.run

        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
            code, output = answers(args, stdin=stdin, timeout=timeout)
            return (create_code, output) if "--create" in args else (code, output)

        target.run = run  # type: ignore[method-assign]
        return module.Stack(target, minimal(module, "stack_kafka"), RUN, registry), registry, target

    def test_a_stack_that_holds_the_runs_registry_still_asks_the_schema_registry(self) -> None:
        stack, _, target = self.stack(0)
        target.run = lambda *_, **__: (0, curl_printed(200, '{"config": "BACKWARD"}'))  # type: ignore[method-assign]
        self.assertEqual((200, {"config": "BACKWARD"}), stack.registry("GET", "/apis/registry/v3/admin/rules/COMPATIBILITY"))

    def test_a_topic_is_registered_by_the_runs_token_before_it_is_made_with_no_option_that_takes_an_existing_one(self) -> None:
        stack, registry, target = self.stack(0)
        answered = target.run
        registered: list[bool] = []

        def launch(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
            if "--create" in args:
                registered.append(args[args.index("--topic") + 1] in {entry.name for entry in registry.entries("topic")})
            return answered(args, stdin=stdin, timeout=timeout)

        target.run = launch  # type: ignore[method-assign]
        self.assertEqual(0, stack.create_topic(stack.order_topic, "--partitions", "10"))
        (entry,) = registry.entries("topic")
        self.assertIn(RUN, entry.name)
        self.assertTrue(registry.owns(entry))
        self.assertNotIn("--if-not-exists", [word for sent in target.sent for word in sent])
        self.assertEqual([True], registered)

    def test_a_topic_whose_creation_failed_is_never_the_runs(self) -> None:
        stack, registry, _ = self.stack(1)
        stack.create_topic(stack.order_topic)
        (entry,) = registry.entries("topic")
        self.assertFalse(registry.owns(entry))

    def test_a_listing_that_lacks_a_deployed_topic_is_no_answer(self) -> None:
        module = import_runner("stack_kafka")
        stack, registry, target = self.stack(0)
        listed = sorted(module.deployed_topics())
        for names, whole in ((listed, True), (listed[1:], False), ([], False)):
            with self.subTest(names=len(names)):
                target.run = lambda *_, names=names, **__: (0, "".join(f"{name}\n" for name in names))  # type: ignore[method-assign]
                found = module.BrokerTopics(stack, RUN, registry).names()
                self.assertEqual(whole, found is not None)

    def test_only_a_topic_that_holds_the_runs_token_is_deleted(self) -> None:
        module = import_runner("stack_kafka")
        stack, registry, target = self.stack(0)
        self.assertFalse(module.BrokerTopics(stack, RUN, registry).delete("replay_events"))
        self.assertEqual([], target.sent)


class HostDockerEngine(Healthy):
    """A host whose Docker holds containers and volumes by name with their labels, as the engine does: ``run -d`` refuses a taken name, and ``volume create``
    of a name that exists exits 0 and keeps that volume's labels. Every service answers its readiness address and takes a pushed line."""

    ports = {"loki": 3100}

    def __init__(self, *, volume_create_code: int = 0) -> None:
        super().__init__()
        self.engine = Engine()
        self.volume_create_code = volume_create_code
        self.on_push: Callable[[], None] = lambda: None

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
        self.sent.append(list(args))
        if args[:2] == ["cat", "/proc/meminfo"]:
            return 0, "MemTotal:       32000000 kB\nMemAvailable:   20000000 kB\n"
        words = args[1:]
        if words[:1] == ["info"]:
            return 0, f"{32 * 1024**3}\n"
        if words[:2] == ["run", "-d"]:
            name, label = words[words.index("--name") + 1], words[words.index("--label") + 1]
            if ("container", name) in self.engine.held:
                return 125, ""
            self.engine.add("container", name, label)
            return 0, "c" * 64 + "\n"
        if words[:2] == ["volume", "create"]:
            if self.volume_create_code:
                return self.volume_create_code, ""
            if ("volume", words[-1]) not in self.engine.held:
                self.engine.add("volume", words[-1], words[words.index("--label") + 1])
            return 0, f"{words[-1]}\n"
        if words[:1] in (["start"], ["restart"], ["stop"]):
            return 0, ""
        if words[:1] == ["run"]:
            return 0, "1\n"
        return self.engine(words)

    def read(self, args: list[str], *, stdin: str | None = None, timeout: float = 0, exact: bool = False) -> tuple[int, str]:
        return self.run(args, stdin=stdin, timeout=timeout)

    def http(self, port: int, method: str, path: str, **_: Any) -> tuple[int, Any]:
        if path.endswith("/push"):
            self.on_push()
            return 204, ""
        if "query_range" in path:
            return 200, json.dumps({"status": "success", "data": {"resultType": "streams", "result": []}})
        return 200, ""

    def touched(self, name: str) -> list[str]:
        """Each command that would change the container or write into the volume ``name``."""
        found = []
        for sent in self.sent:
            words = sent[1:]
            if words[:1] in (["start"], ["restart"], ["stop"]) and words[-1] == name:
                found.append(words[0])
            if words[:1] == ["run"] and any(word.startswith(f"{name}:") for word in words):
                found.append("mount")
        return found


class Ticking:
    """A clock that moves a few seconds at each read, so that every bounded wait ends."""

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        self.now += 7
        return self.now

    def time(self) -> float:
        return self.monotonic()

    def time_ns(self) -> int:
        return int(self.monotonic() * 1e9)

    def sleep(self, seconds: float) -> None:
        self.now += seconds


@unittest.skipUnless(present("stack_monitoring"), SKIPPED)
class RetentionOwnership(unittest.TestCase):
    """The throwaway Loki of the retention case is the run's own at each step that starts, stops or restarts it or writes into its volume."""

    # The launch-unique name of the case's container and volume (design M4), with the random suffix fixed so that a test can hold it before the run.
    NAME = f"p2m_retention-{RUN}-89abcdef"

    def retention(self, target: HostDockerEngine) -> tuple[Any, Any]:
        module = import_runner("stack_monitoring")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="retention_"))), RUN)
        stack = module.Stack(target, minimal(module, "stack_monitoring"), RUN, registry)
        fixed = mock.patch.object(run_registry, "launch_name", lambda registry, stem: f"{stem}-{registry.run}-89abcdef")
        with fixed, mock.patch.object(module, "time", Ticking()), contextlib.suppress(RuntimeError):
            module.retention_case(stack)
        return stack, registry

    def label(self) -> str:
        return f"{run_registry.RUN_LABEL}={RUN}"

    def test_a_container_of_the_name_from_an_earlier_run_is_never_started_stopped_or_mounted(self) -> None:
        for kind in ("container", "volume"):
            with self.subTest(there=kind):
                target = HostDockerEngine()
                target.engine.add(kind, self.NAME, self.label())
                stack, _ = self.retention(target)
                self.assertEqual([], target.touched(self.NAME))
                self.assertIn((kind, self.NAME), target.engine.held)
                self.assertIn(False, [item.passed for item in stack.record.observations])

    def test_a_volume_that_was_not_made_is_never_mounted(self) -> None:
        target = HostDockerEngine(volume_create_code=1)
        self.retention(target)
        self.assertEqual([], target.touched(self.NAME))

    def test_a_volume_that_create_left_with_other_labels_is_not_mounted(self) -> None:
        target = HostDockerEngine()
        made = target.run

        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
            if args[1:3] == ["volume", "create"]:
                target.engine.add("volume", self.NAME, "owner=someone-else")
            return made(args, stdin=stdin, timeout=timeout)

        target.run = run  # type: ignore[method-assign]
        self.retention(target)
        self.assertEqual([], target.touched(self.NAME))

    def test_a_container_that_lost_the_runs_label_is_not_stopped_and_its_volume_not_written(self) -> None:
        target = HostDockerEngine()
        before: list[str] = []

        def replaced() -> None:
            before[:] = target.touched(self.NAME)
            target.engine.add("container", self.NAME, "owner=someone-else")

        target.on_push = replaced
        self.retention(target)
        self.assertEqual(before, target.touched(self.NAME))


# The whole description of a topic, with one row for each of its partitions, as ``kafka-topics --describe`` of Kafka 4.4 prints it.
SOCKETS = socket_tables(["0100007F:2385 00000000:0000 0A"])
DESCRIBED = "Topic: {name}\tTopicId: AAAAAAAAAAAAAAAAAAAAAA\tPartitionCount: 10\tReplicationFactor: 1\tConfigs: cleanup.policy=delete\n" + "".join(
    f"\tTopic: {{name}}\tPartition: {number}\tLeader: 1\tReplicas: 1\tIsr: 1\tElr: \tLastKnownElr: \n" for number in range(10)
)
# What kafka-topics prints for a missing topic when it is asked without ``--if-exists``: the runner asks with it, and reads this as no answer.
ABSENT_TOPIC = "Error while executing topic command : Topic '{name}' does not exist as expected\n"
# The one entry that kafka-topics of Kafka 4.4.0 logs to standard error with that line.
ABSENT_ENTRY = (
    "[2026-12-22 10:00:00,123] ERROR java.lang.IllegalArgumentException: Topic '{name}' does not exist as expected\n"
    "\tat org.apache.kafka.tools.TopicCommand.ensureTopicExists(TopicCommand.java:218)\n (org.apache.kafka.tools.TopicCommand)\n"
)


class Broker(Healthy):
    """A deployed broker: ``topics`` are those it holds. ``listed`` is what ``--list`` prints (its topics, unless a case sets it), ``described`` replaces
    its answer to ``--describe``, and ``create_code`` is the exit of ``--create``. It records every command."""

    def __init__(self, topics: Collection[str], *, create_code: int = 0) -> None:
        super().__init__()
        self.topics = set(topics)
        self.listed: str | None = None
        self.described: tuple[int, str] | None = None
        self.create_code = create_code

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
        self.sent.append(list(args))
        topic = args[args.index("--topic") + 1] if "--topic" in args else ""
        if "--list" in args:
            return 0, self.listed if self.listed is not None else "".join(f"{name}\n" for name in sorted(self.topics))
        if "--describe" in args:
            if self.described is not None:
                return self.described
            if topic in self.topics:
                return 0, DESCRIBED.format(name=topic)
            return (0, "") if "--if-exists" in args else (1, ABSENT_TOPIC.format(name=topic))
        if "--create" in args:
            if self.create_code == 0:
                self.topics.add(topic)
            return self.create_code, "" if self.create_code == 0 else f"Topic '{topic}' already exists.\n"
        if "--delete" in args:
            self.topics.discard(topic)
            return 0, ""
        if "{{.State.Health.Status}}" in args:
            return 0, "healthy\n"
        return 0, "c" * 64 + "\n" if "ps" in args else ""

    def read_apart(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
        """A description that failed has the broker's log entry about the asked topic on standard error, so a refused reply is refused for its output."""
        code, out = self.read(args, stdin=stdin, timeout=timeout)
        return code, out, ABSENT_ENTRY.format(name=args[args.index("--topic") + 1]) if "--describe" in args and code != 0 else ""

    def sends(self, flag: str) -> list[str]:
        return [sent[sent.index("--topic") + 1] for sent in self.sent if flag in sent]


def broker_stack(module: Any, broker: Broker) -> Any:
    return module.Stack(broker, minimal(module, "stack_kafka"), RUN)


@unittest.skipUnless(present("stack_kafka"), SKIPPED)
class KafkaListings(unittest.TestCase):
    """The deployed broker's topic listing counts only in its own form, and a registered topic that it lacks counts as gone only when the broker says of that
    exact topic that it does not exist."""

    def made(self) -> tuple[Any, Any, Broker, run_registry.Cleaner, str]:
        module = import_runner("stack_kafka")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="kafka_listing_"))), RUN)
        broker = Broker(module.deployed_topics())
        stack = module.Stack(broker, minimal(module, "stack_kafka"), RUN, registry)
        self.assertEqual(0, stack.create_topic(stack.order_topic))
        cleaner = run_registry.Cleaner(registry, lambda _: (0, ""), topics=module.BrokerTopics(stack, RUN, registry))
        return module, stack, broker, cleaner, stack.order_topic

    def deployed_only(self, module: Any) -> str:
        return "".join(f"{name}\n" for name in sorted(module.deployed_topics()))

    def test_a_registered_topic_that_the_listing_lacks_but_the_broker_still_holds_is_deleted_and_never_read_as_gone(self) -> None:
        module, _, broker, cleaner, topic = self.made()
        broker.listed = self.deployed_only(module)
        self.assertFalse(cleaner.read_back())
        (entry,) = cleaner.registry.entries("topic")
        cleaner.remove(entry)
        self.assertEqual([topic], broker.sends("--delete"))

    def test_a_registered_topic_that_the_broker_says_does_not_exist_reads_as_gone(self) -> None:
        _, _, broker, cleaner, topic = self.made()
        broker.topics.discard(topic)
        self.assertTrue(cleaner.read_back())

    def test_an_absence_that_the_broker_does_not_affirm_is_no_answer(self) -> None:
        module, _, broker, cleaner, topic = self.made()
        broker.listed = self.deployed_only(module)
        whole = ABSENT_TOPIC.format(name=topic)
        other = ABSENT_TOPIC.format(name="another_topic")
        for answer in ((0, "\n"), (0, whole), (1, ""), (1, "Error: connection refused\n"), (1, whole), (1, other), (255, ""), (255, whole), (2, whole)):
            with self.subTest(answer=answer):
                broker.described = answer
                self.assertFalse(cleaner.read_back())
                (entry,) = cleaner.registry.entries("topic")
                self.assertFalse(cleaner.remove(entry))
        self.assertEqual([], broker.sends("--delete"))

    def test_a_missing_topic_diagnostic_in_any_form_is_no_affirmed_absence(self) -> None:
        module, _, broker, cleaner, topic = self.made()
        broker.listed = self.deployed_only(module)
        whole = ABSENT_TOPIC.format(name=topic)
        for label, output in (
            ("whole", whole),
            ("cut after not exist as", whole[: whole.index(" expected")]),
            ("cut after not exist", whole[: whole.index(" as expected")]),
            ("cut before the line end", whole.rstrip("\n")),
            ("another ending", whole.replace("as expected", "as expected by the quorum")),
            ("a line before it", "Error while executing topic command : timed out\n" + whole),
            ("a line after it", whole + "Error while executing topic command : timed out\n"),
            ("without the command's words", f"Topic '{topic}' does not exist as expected\n"),
        ):
            with self.subTest(reply=label):
                broker.described = (1, output)
                self.assertIsNone(module.BrokerTopics(broker_stack(module, broker), RUN, cleaner.registry).holds(topic))
                self.assertFalse(cleaner.read_back())
        self.assertEqual([], broker.sends("--delete"))

    def test_a_diagnostic_on_standard_error_is_no_affirmed_absence(self) -> None:
        module = import_runner("stack_kafka")
        topic = f"e2e_order_{RUN}"
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="kafka_stderr_"))), RUN)
        target = module.Local(Path("/compose"), Path("/secrets"), "stand-in", registry)
        stack = module.Stack(target, minimal(module, "stack_kafka"), RUN, registry)
        absent, entry = ABSENT_TOPIC.format(name=topic), ABSENT_ENTRY.format(name=topic)
        for out, err in (
            ("", absent),
            ("", entry),
            (absent, "[a log line] ERROR a stack trace\n"),
            (absent, ""),
            (absent, entry),
            (absent, entry + "another diagnostic\n"),
        ):
            for code in (0, 1):
                answer = SimpleNamespace(returncode=code, stdout=out, stderr=err)
                with self.subTest(out=out, err=err, code=code), mock.patch.object(module, "run_command", lambda *_, answer=answer, **__: answer):
                    self.assertIsNone(module.BrokerTopics(stack, RUN, registry).holds(topic))
        answer = SimpleNamespace(returncode=0, stdout="", stderr="")
        with mock.patch.object(module, "run_command", lambda *_, **__: answer):
            self.assertIs(False, module.BrokerTopics(stack, RUN, registry).holds(topic))

    def test_a_listing_with_a_row_that_is_no_topic_name_is_no_answer(self) -> None:
        module, stack, broker, cleaner, _ = self.made()
        for row in ("Error while executing topic command", "a topic", "__ok\ttrailing text"):
            with self.subTest(row=row):
                broker.listed = self.deployed_only(module) + row + "\n"
                self.assertIsNone(module.BrokerTopics(stack, RUN, cleaner.registry).names())

    def test_a_refused_topic_creation_stops_the_probe_before_anything_is_produced(self) -> None:
        module = import_runner("stack_kafka")
        for case_name, probe in (("keyed by room", module.ordering), ("storage limit", lambda stack: module.storage_bound(stack, []))):
            with self.subTest(case=case_name):
                broker = Broker(module.deployed_topics(), create_code=1)
                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="kafka_refused_"))), RUN)
                record = minimal(module, "stack_kafka")
                stack = module.Stack(broker, record, RUN, registry)
                with mock.patch.object(module, "time", Ticking()):
                    probe(stack)
                self.assertEqual([False], held(record, case_name))
                self.assertEqual([], [sent for sent in broker.sent if any("producer" in word or "consumer" in word for word in sent)])


class Pages:
    """A Nessie that answers each page of its listing of references from ``pages`` in turn and holds ``held``, the references that it answers for by name."""

    def __init__(self, pages: list[dict[str, Any]], held: dict[str, Reference], error: NessieError | None = None) -> None:
        self.pages, self.held, self.error = pages, held, error
        self.at = 0

    def request(self, method: str, path: str, body: Any = None, query: Any = None) -> Any:
        self.at += 1
        return self.pages[(self.at - 1) % len(self.pages)]

    def reference(self, name: str) -> Reference:
        if self.error is not None:
            raise self.error
        if name not in self.held:
            raise NessieError("not found", status=404, error_code="REFERENCE_NOT_FOUND")
        return self.held[name]


@unittest.skipUnless(present("stack_nessie"), SKIPPED)
class NessieOrder(unittest.TestCase):
    """Each branch and tag of a run is in its registry at the moment Nessie is asked to make it."""

    def test_a_reference_is_registered_before_nessie_is_asked_for_it(self) -> None:
        module = import_runner("stack_nessie")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="nessie_order_"))), RUN)
        registered: list[bool] = []

        def make(name: str, *_: Any) -> Reference:
            registered.append(name in {entry.name for entry in registry.entries("branch", "tag")})
            return Reference("BRANCH", name, "a" * 64)

        references = module.References(SimpleNamespace(create_branch=make, create_tag=make), registry)
        references.branch(references("run"), "main")
        # A head that the gate owns for this run: only such a proof is tagged.
        references.tag(references("run_tag"), gate_issued.owned_branch(registry, f"source_{RUN}"), "main")
        self.assertEqual([True, True], registered)


@unittest.skipUnless(present("stack_nessie"), SKIPPED)
class NessieCatalogVolume(unittest.TestCase):
    """A local run's references go with the catalog volume of its own launch-unique project (design M4), and only that one."""

    def test_the_local_cleaner_finds_the_catalog_volume_of_the_run_s_launch_unique_project(self) -> None:
        module = import_runner("stack_nessie")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="nessie_catalog_"))), RUN)
        project = module.project_of(registry)
        self.assertRegex(project, rf"^stack_nessie-{RUN}-[0-9a-f]{{8}}$")
        run_registry.register_project(registry, ROOT / "compose", project, module.SERVICES)
        registry.add("volume", f"stack_nessie_{RUN}_{module.CATALOG_VOLUME}")
        module.local_cleaner(registry)
        self.assertEqual(f"{project}_{module.CATALOG_VOLUME}", cast(run_registry.Entry, registry._catalog).name)


@unittest.skipUnless(present("stack_nessie"), SKIPPED)
class NessieListings(unittest.TestCase):
    """The deployed Nessie's listing of references counts only when each page is in its form and the whole listing holds ``main``, and a registered branch or
    tag that it lacks counts as gone only when Nessie says of that exact name that it holds no reference."""

    MAIN = {"type": "BRANCH", "name": "main", "hash": "a" * 64}
    BRANCH = f"stack_nessie_trunk_{RUN}"

    def read_back(self, pages: list[dict[str, Any]], held_references: dict[str, Reference], error: NessieError | None = None) -> bool:
        module = import_runner("stack_nessie")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="nessie_listing_"))), RUN)
        registry.confirm(registry.add("branch", self.BRANCH), "b" * 64)
        client = module.WholeReferences(Pages(pages, held_references, error), registry)
        return run_registry.Cleaner(registry, lambda _: (0, ""), nessie=client).read_back()

    def page(self, *references: dict[str, Any], more: bool = False) -> dict[str, Any]:
        return {"references": list(references), "hasMore": more, **({"token": "t"} if more else {})}

    def test_a_listing_that_holds_main_and_lacks_a_branch_that_nessie_says_is_gone_is_clean(self) -> None:
        self.assertTrue(self.read_back([self.page(self.MAIN)], {}))

    def test_a_listing_without_main_is_no_answer(self) -> None:
        self.assertFalse(self.read_back([self.page()], {}))

    def test_a_listing_whose_main_is_not_a_branch_is_no_answer(self) -> None:
        tag = self.MAIN | {"type": "TAG"}
        for label, pages in (("one page", [self.page(tag)]), ("two pages", [self.page(tag, more=True), self.page()])):
            with self.subTest(listing=label):
                self.assertFalse(self.read_back(pages, {}))

    def test_a_main_of_an_earlier_listing_does_not_anchor_the_next_one(self) -> None:
        module = import_runner("stack_nessie")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="nessie_again_"))), RUN)
        client = module.WholeReferences(Pages([self.page(self.MAIN), self.page()], {}), registry)
        client.request("GET", "/trees")
        with self.assertRaises(NessieError):
            client.request("GET", "/trees")

    def test_a_branch_named_main_on_an_earlier_page_anchors_the_listing(self) -> None:
        self.assertTrue(self.read_back([self.page(self.MAIN, more=True), self.page()], {}))

    def test_a_branch_that_the_listing_lacks_and_nessie_still_holds_is_not_clean(self) -> None:
        held_references = {self.BRANCH: Reference("BRANCH", self.BRANCH, "b" * 64)}
        self.assertFalse(self.read_back([self.page(self.MAIN)], held_references))

    def test_an_absence_that_nessie_does_not_affirm_is_no_answer(self) -> None:
        for error in (NessieError("refused", status=500), NessieError("not found", status=404, error_code="OTHER"), NessieError("no answer")):
            with self.subTest(status=error.status):
                self.assertFalse(self.read_back([self.page(self.MAIN)], {}, error))

    def test_a_page_of_another_form_is_no_answer(self) -> None:
        for page in (
            self.page(self.MAIN, {"name": "x"}),
            self.page(self.MAIN, {"type": "OTHER", "name": "x", "hash": "a" * 64}),
            self.page(self.MAIN, {"type": "BRANCH", "name": "x", "hash": "short"}),
            {"references": [self.MAIN], "hasMore": "false"},
            {"references": [self.MAIN]},
        ):
            with self.subTest(page=json.dumps(page)[:80]):
                self.assertFalse(self.read_back([page], {}))


class Answers(Healthy):
    """A target that answers each command whose words hold every word of a rule with that rule's exit code and output, and any other command as a healthy
    stack does. ``read`` gives the same standard output."""

    def __init__(self, *rules: tuple[tuple[str, ...], int, str]) -> None:
        super().__init__()
        self.rules = rules

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
        answered = super().run(args, stdin=stdin, timeout=timeout)
        for words, code, output in self.rules:
            if all(word in args for word in words):
                return code, output
        return answered


CONTAINER = "c" * 64 + "\n"


class FailedReads(unittest.TestCase):
    """A reply counts only with exit 0 and in its form: a failed read, or text of another form, is never an answer and never passes a check."""

    def stack(self, name: str, target: Any) -> tuple[Any, Any]:
        module = import_runner(name)
        record = minimal(module, name)
        if name == "stack_postgres":
            return module, module.Stack(target, record, ["nessie", "apicurio"])
        if name == "stack_openbao":
            return module, module.Stack(target, record, [], ["nessie"], {})
        if name == "stack_nessie":
            return module, module.Stack(target, record)
        return module, module.Stack(target, record, RUN)

    @unittest.skipUnless(present("stack_kafka"), SKIPPED)
    def test_a_kafka_read_that_failed_gives_nothing_whatever_it_printed(self) -> None:
        described = DESCRIBED.format(name="replay_events")
        reads: list[tuple[str, tuple[str, ...], str, Callable[[Any, Any], Any], Any]] = [
            ("describe", ("--describe",), described, lambda _, stack: stack.describe("replay_events"), (0, {})),
            ("consume", ("--from-beginning",), "Partition:0\tOffset:0\troom_01\troom_01-000\n", lambda _, stack: stack.dump("t", 1), []),
            ("offsets", ("--time",), "t:0:5\n", lambda _, stack: stack.offsets("t", -1), {}),
            ("sockets", ("cat /proc/net/tcp /proc/net/tcp6",), SOCKETS, lambda m, stack: m.listening(stack, "kafka"), {}),
            ("ports", ("{{json .NetworkSettings.Ports}}",), '{"9094/tcp": [{"HostIp": "127.0.0.1"}]}', lambda m, stack: m.published(stack, "kafka"), {}),
            ("inspect", ("{{.State.Health.Status}}",), "healthy", lambda _, stack: stack.inspect("kafka", "{{.State.Health.Status}}"), None),
            ("container", ("ps",), CONTAINER, lambda _, stack: stack.container("kafka"), ""),
        ]
        for label, words, output, read, nothing in reads:
            with self.subTest(read=label):
                module, stack = self.stack("stack_kafka", Answers((words, 1, output)))
                self.assertEqual(nothing, read(module, stack))
        for output in ("c" * 64 + "\n" + "d" * 64 + "\n", "not-an-id\n", "Warning: x\n" + CONTAINER):
            with self.subTest(container=output[:12]):
                _, stack = self.stack("stack_kafka", Answers((("ps",), 0, output)))
                self.assertEqual("", stack.container("kafka"))
        _, stack = self.stack("stack_kafka", Answers((("--from-beginning",), 0, "Partition:0\tOffset:0\troom_01\troom_01-000\nERROR a line\n")))
        self.assertEqual([], stack.dump("t", 1))

    @unittest.skipUnless(present("stack_kafka"), SKIPPED)
    def test_the_kafka_password_scan_fails_when_an_inspect_fails(self) -> None:
        module, stack = self.stack("stack_kafka", Answers((("{{json .}}",), 1, "")))
        module.no_password_outside_its_file(stack, ["apicurio", "postgres"])
        self.assertEqual([False], held(stack.record, "no password outside its file"))

    @unittest.skipUnless(present("stack_postgres"), SKIPPED)
    def test_a_recreated_postgres_counts_as_gone_only_after_a_listing_that_works_and_shows_nothing(self) -> None:
        for label, code, listing, removed, gone in (
            ("an empty listing that works", 0, "", True, True),
            ("a listing that fails", 1, "", True, False),
            ("a listing that still holds it", 0, CONTAINER, True, False),
            ("text that is no ID", 0, "Cannot connect\n", True, False),
            ("the removal by the recorded IDs refused", 0, "", False, False),
        ):
            with self.subTest(listing=label):
                module, stack = self.stack("stack_postgres", Answers((("ps",), code, listing)))
                stack.inherited = inherited_workloads.Inherited(stack.target.project, frozenset())
                # The removal by the IDs recorded at the deploy is tested in test_proven_removal; here it gives ``removed`` and its arguments are kept.
                proof = RemovalStandIn(removed)
                with (
                    mock.patch.object(module.Stack, "require_own", lambda _: None),
                    mock.patch.object(module.Stack, "psql", lambda *_, **__: (0, "written before the restart\n")),
                    mock.patch.object(module.Stack, "wait_healthy", lambda *_: 1.0),
                    mock.patch.object(module, "deploy", lambda *_, **__: (0, "", (1, 0, 0))),
                    mock.patch.object(module, "local_cleaner", proof.cleaner),
                    mock.patch.object(module, "removed_by_down", proof.entries_of),
                    mock.patch.object(module.owned_removal, "remove_proven", proof.remove_proven),
                ):
                    module.recreate(SimpleNamespace(registry=proof.registry), stack, Path("/nowhere"), {})
                self.assertEqual([gone], held(stack.record, "recreate"))
                self.assertEqual([(proof.cleaner_made, module.CREATED_IDS, proof.entries)], proof.calls)
                asked = [sent for sent in stack.target.sent if "ps" in sent]
                self.assertIn("--all", asked[0])

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_an_openbao_answer_over_a_failed_ssh_is_no_answer(self) -> None:
        module = import_runner("stack_openbao")
        remote = module.Remote.__new__(module.Remote)
        remote.machine = host_target.Machine("host", "run")
        remote.port, remote.errors = 8200, []
        for code, status in ((0, 200), (255, 0), (7, 0)):
            with self.subTest(exit=code):
                reply = SimpleNamespace(returncode=code, stdout=curl_printed(200, '{"sealed": false}'), stderr="")
                with (
                    mock.patch.object(module, "run_command", lambda *_, reply=reply, **__: reply),
                    mock.patch.object(host_target, "ssh_arguments", return_value=[]),
                ):
                    self.assertEqual(status, remote.http("GET", "sys/seal-status", None, None)[0])

    def wrong_key(
        self, *rules: tuple[tuple[str, ...], int, str], given: tuple[int, list[str]] = (0, []), seals: Sequence[tuple[int, object]] = ()
    ) -> tuple[list[bool], list[tuple[str, ...]]]:
        """What the check of the wrong key holds, and the extra words of each recreate. ``given`` is the end of the one-off that gives the wrong key file.
        ``seals`` are the first answers of the seal status; each later one is a sealed OpenBao."""
        sealed = '{"sealed": true, "initialized": true, "type": "static"}'
        first = iter(seals)
        logged = "failed to decrypt keys from storage: message authentication failed\n"
        healthy_not = (("{{.State.Health.Status}}",), 0, "unhealthy\n")
        module, stack = self.stack("stack_openbao", Answers(*rules, (("logs",), 0, logged), healthy_not))
        stack.target.http = lambda *_: next(first, (200, json.loads(sealed)))
        stack.target.project = "p2_openbao_test"
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="wrong_key_")))
        registry = gate_record()
        recreated: list[tuple[str, ...]] = []
        plans: list[list[tuple[tuple[int, int], str]]] = []

        def give(files: Any, registry: Any, *, project: str, **_: Any) -> tuple[int, list[str]]:
            self.assertEqual("p2_openbao_test-wrong", project, "the one-off of the first files has the name without this ending")
            plans.append([(item.owner, item.relative) for item in files.plan])
            return given

        def recreate(_stack: Any, *words: str, **_: Any) -> tuple[int, str]:
            recreated.append(words)
            return 0, ""

        with (
            mock.patch.object(module, "time", Ticking()),
            mock.patch.object(module.Stack, "require_own", lambda _: None),
            mock.patch.object(module.Stack, "own_registry", lambda _: registry),
            mock.patch.object(module.Stack, "recreate", recreate),
            mock.patch.object(module.Stack, "wait_unsealed", lambda *_: None),
            mock.patch.object(module.Stack, "secret_id", lambda *_: "id"),
            mock.patch.object(module.Stack, "login", lambda *_: (200, "token", {})),
            mock.patch.object(module.Stack, "read_password", lambda *_: (200, "")),
            mock.patch.object(module, "matches", lambda *_: False),
            mock.patch.object(local_secrets.LocalSecrets, "give", give),
        ):
            module.wrong_key(stack, scratch)
        self.assertEqual([[((100, 1000), "openbao/unlock.env")]], plans)
        settings = Path(recreated[0][2]).read_text() if recreated and len(recreated[0]) == 3 else ""
        self.assertIn(settings, ("", f"OPENBAO_UNLOCK_KEY_FILE={scratch / 'wrong_secrets' / 'openbao' / 'unlock.env'}\n"))
        return held(stack.record, "wrong unlock key"), [words[:2] for words in recreated]

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_the_wrong_key_case_needs_the_log_and_the_health_to_be_read(self) -> None:
        self.assertEqual([True], self.wrong_key()[0])
        self.assertEqual([False], self.wrong_key((("logs",), 1, "failed to decrypt keys from storage: message authentication failed\n"))[0])
        self.assertEqual([False], self.wrong_key((("{{.State.Health.Status}}",), 1, "unhealthy\n"))[0])
        self.assertEqual([False], self.wrong_key((("{{.State.Health.Status}}",), 0, "no such object\n"))[0])

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_the_wrong_key_case_needs_every_seal_state_after_the_first_answer_to_be_read(self) -> None:
        """A state that was not read says nothing: OpenBao may have been unsealed at that moment. Before its first answer the server is still starting."""
        sealed, unsealed = ({"sealed": value, "initialized": True, "type": "static"} for value in (True, False))
        for label, seals, held_to in (
            ("the server is starting", [(0, {}), (200, sealed)], True),
            ("unsealed for a moment", [(200, sealed), (200, unsealed)], False),
            ("unsealed with another type for a moment", [(200, sealed), (200, unsealed | {"type": "shamir"})], False),
            ("not initialized for a moment", [(200, sealed), (200, sealed | {"initialized": False})], False),
            ("another seal for a moment", [(200, sealed), (200, sealed | {"type": "shamir"})], False),
            ("no answer in the whole time", [(0, {})] * 10_000, False),
            ("a sample that was not read", [(200, sealed), (0, {})], False),
            ("an answer cut in its middle", [(200, sealed), (200, {"sealed": False})], False),
        ):
            with self.subTest(label):
                self.assertEqual([held_to], self.wrong_key(seals=seals)[0])

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_the_wrong_key_is_a_second_file_with_openbao_s_owner_and_the_right_one_is_never_written(self) -> None:
        # On Linux the key file belongs to OpenBao's user: the runner can change neither its mode nor its text.
        self.assertEqual(([True], [("openbao", "--env-file"), ("openbao",)]), self.wrong_key())
        for given in ((1, []), (0, ["openbao_unlock_key"]), (run_registry.LOST_EXIT, [])):
            with self.subTest(given=given):
                self.assertEqual(([False], [("openbao",)]), self.wrong_key(given=given))

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_a_seal_state_of_another_form_is_no_answer_on_the_loopback_address(self) -> None:
        for body in ({}, {"sealed": "false", "initialized": True, "type": "static"}, {"sealed": False, "initialized": True}):
            with self.subTest(body=json.dumps(body)):
                module, stack = self.stack("stack_openbao", Answers())
                stack.target.http = lambda *_, body=body: (200, body)
                with mock.patch.object(module, "local_addresses", return_value=["192.0.2.1"]), mock.patch.object(module, "tcp_state", lambda *_: "refused"):
                    module.other_addresses(stack, 8200)
                self.assertEqual([False], held(stack.record, "port on the loopback address"))

    @unittest.skipUnless(present("stack_nessie"), SKIPPED)
    def test_a_nessie_with_a_wrong_password_counts_as_not_healthy_only_when_its_health_is_read(self) -> None:
        for code, status, passes in ((0, "unhealthy\n", True), (1, "unhealthy\n", False), (0, "something else\n", False)):
            with self.subTest(exit=code, status=status.strip()):
                module, stack = self.stack(
                    "stack_nessie",
                    Answers((("{{.State.Health.Status}}",), code, status), (("logs",), 0, "password authentication failed for user nessie\n")),
                )
                stack.passwords = {"nessie": "n-secret", "postgres": "p-secret"}
                stack.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="wrong_pw_registry_"))), RUN, gated=True)
                stack.record.bind(stack.registry)
                # Each recreation runs through the gate, answered by the stand-in target (``own_stack``).
                with (
                    own_stack(module),
                    mock.patch.object(module.Stack, "wait_healthy", lambda *_: None),
                    mock.patch.object(module, "state_after", lambda *_: {}),
                    mock.patch.object(local_secrets.LocalSecrets, "give", lambda *_, **__: (0, [])),
                ):
                    module.wrong_password(stack, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="wrong_pw_"))), {}, SimpleNamespace(), [])
                self.assertEqual([passes], held(stack.record, "Nessie with a wrong database password"))

    def test_a_container_listing_of_another_form_names_no_container(self) -> None:
        calls: tuple[tuple[str, Callable[[Any], str]], ...] = (
            ("stack_postgres", lambda stack: stack.container()),
            ("stack_openbao", lambda stack: stack.container()),
            ("stack_nessie", lambda stack: stack.container("nessie")),
            ("stack_monitoring", lambda stack: stack.container("loki")),
        )
        for name, call in calls:
            if not present(name):
                continue
            for code, output, found in ((0, CONTAINER, "c" * 64), (1, CONTAINER, ""), (0, "Cannot connect\n", ""), (0, CONTAINER + CONTAINER, "")):
                with self.subTest(runner=name, exit=code, output=output[:10]):
                    _, stack = self.stack(name, Answers((("ps",), code, output)))
                    self.assertEqual(found, call(stack))


def found(program: str) -> Callable[[run_save.StopController], str]:
    """A resolution of the launcher that gives ``program``."""
    return lambda _: program


class RemovalStandIn:
    """The run's registry, its cleaner and the entries of its own container and network, as the PostgreSQL recreate hands them to the proven removal, which
    answers ``removed`` and keeps each call's arguments."""

    def __init__(self, removed: bool) -> None:
        self.removed = removed
        self.registry, self.cleaner_made, self.entries = object(), object(), [object()]
        self.calls: list[tuple[Any, ...]] = []

    def cleaner(self, registry: object) -> object:
        return self.cleaner_made if registry is self.registry else None

    def entries_of(self, registry: object, _project: str) -> list[object]:
        return self.entries if registry is self.registry else []

    def remove_proven(self, *given: Any) -> bool:
        self.calls.append(given)
        return self.removed


class FreshRecreates(unittest.TestCase):
    """Rule M4.1(c) in the runners that recreate a service of their own local project (``up --force-recreate``): each recreate starts the service's new
    container under a fresh launch-unique name, read free before it and named in the project's override file, never the name of an earlier container."""

    def recreates(self, name: str, service: str) -> tuple[list[str], run_registry.Registry, list[list[str]]]:
        module = import_runner(name)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="recreate_")))
        registry = run_registry.Registry(folder, RUN)
        project = run_registry.launch_name(registry, name)
        run_registry.register_compose(registry, project, [service], [f"{service}_data"])
        # Written through the save layer as the runners write it (``data_cache.write_text``), so the run's later rewrite of its own file is admitted.
        data_cache.write_text(folder / "recreate.yml", admitted_launch.EMPTY_OVERRIDE)
        engine = Engine()
        # The service's first container is the run's own: its ``up`` went through the one launch path, so a recreate may replace it.
        admitted_launch.launch(registry, engine.apart, registry.entries(), lambda: compose_made(engine, project, [service]))
        sent: list[list[str]] = []

        def command(program: str, given: list[str], **_: Any) -> SimpleNamespace:
            arguments = bare_words(program, given)
            if "--force-recreate" in arguments:
                sent.append(list(arguments))
                named = yaml.safe_load((folder / "recreate.yml").read_text())["services"][service]["container_name"]
                engine.add("container", named, f"{run_registry.COMPOSE_LABEL}={project}")
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            code, out, err = engine.apart(list(arguments))
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        record = minimal(module, name)
        target = module.Local(folder, folder, project, 15500, registry) if name == "stack_openbao" else module.Local(folder, folder, project, registry)
        stack = module.Stack(target, record, [], [], {}) if name == "stack_openbao" else module.Stack(target, record)
        stack.registry = registry
        # Nessie's stack recreates through the gate (``proven_gate.engine``), which gives a proof of the engine's exit; OpenBao's gives the exit itself.
        with mock.patch.object(module, "run_command", command), mock.patch.object(proven_gate, "run_command", command):
            answers = [stack.recreate(service), stack.recreate(service)]
        codes = [answer.code if isinstance(answer, proven_gate.Engine) else answer[0] for answer in answers]
        self.assertEqual([], registry.state.refusals, "the gate refused no command of the recreates")
        self.assertEqual([0, 0], codes)
        names = [str(yaml.safe_load((folder / "recreate.yml").read_text())["services"][service]["container_name"])]
        return names, registry, sent

    def test_each_recreate_of_nessie_and_openbao_takes_a_fresh_name_read_free(self) -> None:
        for name, service in (("stack_nessie", "nessie"), ("stack_openbao", "openbao")):
            if not present(name):
                continue
            with self.subTest(runner=name):
                last, registry, sent = self.recreates(name, service)
                fresh = [entry for entry in registry.entries("container") if re.fullmatch(rf"{service}-{RUN}-[0-9a-f]{{8}}", entry.name)]
                self.assertEqual(2, len(fresh))
                self.assertEqual(2, len({entry.name for entry in fresh}))
                self.assertEqual(last, [fresh[-1].name])
                self.assertTrue(all(registry.cleared(entry) for entry in fresh))
                self.assertEqual(2, len(sent))
                # Every command of the project reads the override, so no later command starts the service under an earlier name.
                self.assertTrue(all(str(Path(words[words.index("--project-directory") + 1]) / "recreate.yml") in words for words in sent))


class NessieTakenName(unittest.TestCase):
    """Design M4 through the gate: ``up`` of the run's own Nessie project reads each name free first; a name that is not free launches nothing."""

    @unittest.skipUnless(present("stack_nessie"), SKIPPED)
    def test_a_taken_name_of_the_nessie_project_launches_nothing_and_gives_no_proof(self) -> None:
        module = import_runner("stack_nessie")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="nessie_taken_")))
        registry = run_registry.Registry(folder, RUN)
        project = run_registry.launch_name(registry, "stack_nessie")
        run_registry.register_compose(registry, project, ["postgres"], ["postgres_data"])
        data_cache.write_text(folder / "recreate.yml", admitted_launch.EMPTY_OVERRIDE)
        engine = Engine()
        engine.add("container", f"{project}-postgres-1", "synthetic.owner=another")
        sent: list[list[str]] = []

        def command(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            sent.append(list(arguments))
            code, out, err = engine.apart(list(arguments))
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        stack = module.Stack(module.Local(folder, folder, project, registry), minimal(module, "stack_nessie"))
        stack.registry = registry
        with mock.patch.object(module, "run_command", command), mock.patch.object(proven_gate, "run_command", command):
            self.assertIsNone(stack.up(("postgres",)))
        self.assertEqual([], [words for words in sent if "up" in words])
        (refused,) = [item for item in stack.record.observations if item.case == "a name of the run's project"]
        self.assertEqual((False, {"refused, not launched": True}), (refused.passed, refused.values["flags"]))
        self.assertEqual({("container", f"{project}-postgres-1"): {"synthetic.owner": "another"}}, engine.held)


class PostgresDeployAgain(unittest.TestCase):
    """Rule M4.1(c) with its listed exception (lead answer Q1 b by analogy): the deploy role names the PostgreSQL container and network, so the deploy after
    the run removed its own two (``owned_removal.remove_proven``) makes them again under the same names, each read free again first by a fresh read; a name
    that is not free then launches nothing and stays the run's."""

    def deployed(self) -> tuple[Any, SimpleNamespace, str, Engine, list[str]]:
        module = import_runner("stack_postgres")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="deploy_again_"))), RUN)
        project = module.project_of(registry)
        run_registry.register_project(registry, ROOT / "compose", project, module.SERVICES)
        engine = Engine()
        played: list[str] = []

        def role(_: run_registry.Registry, scratch: Path, name: str, *__: object) -> tuple[int, str, tuple[int, int, int]]:
            played.append(name)
            compose_made(engine, project, ["postgres"])
            return 0, "", (1, 0, 0)

        # The deploy's reads go through the Docker step gate to the runner's launcher (rule G1): the engine answers them.
        self.enterContext(mock.patch.object(module, "run_command", on_engine(engine)))
        self.enterContext(mock.patch.object(module, "run_role", role))
        run = SimpleNamespace(registry=registry, token=RUN, record=minimal(module, "stack_postgres"))
        self.assertEqual(0, module.deploy(run, Path("/nowhere"), project, "first", {})[0])
        # The run removed its own container and network (``owned_removal.remove_proven``); the named volume stays.
        engine.held.pop(("container", f"{project}-postgres-1"))
        engine.held.pop(("network", f"{project}_default"))
        return module, run, project, engine, played

    @unittest.skipUnless(present("stack_postgres"), SKIPPED)
    def test_the_deploy_after_the_run_s_own_removal_reads_each_removed_name_free_again(self) -> None:
        module, run, project, engine, played = self.deployed()
        before = len(engine.commands)
        self.assertEqual(0, module.deploy(run, Path("/nowhere"), project, "recreate", {}, again=True)[0])
        asked = engine.commands[before:]
        self.assertEqual(["first", "recreate"], played)
        for name in (f"{project}-postgres-1", f"{project}_default"):
            self.assertTrue(any(name in " ".join(words) for words in asked), name)

    @unittest.skipUnless(present("stack_postgres"), SKIPPED)
    def test_a_removed_name_that_is_taken_again_launches_nothing_and_is_never_removed(self) -> None:
        module, run, project, engine, played = self.deployed()
        engine.add("container", f"{project}-postgres-1", "synthetic.owner=another")
        code, _, _ = module.deploy(run, Path("/nowhere"), project, "recreate", {}, again=True)
        self.assertEqual((1, ["first"]), (code, played))
        (refused,) = [item for item in run.record.observations if item.case == "a name of the run's project"]
        self.assertEqual((False, {"refused, not launched": True}), (refused.passed, refused.values["flags"]))
        entry = next(entry for entry in run.registry.entries("container") if entry.name == f"{project}-postgres-1")
        self.assertFalse(run.registry.refused(entry))


class Slow:
    """A clock that only the stand-in's probes move, so that a probe can answer after its deadline."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class RepliesOfAnotherForm(unittest.TestCase):
    """A reply of another type, form or reference than the one asked for meets no check, and no reply counts after its deadline."""

    @unittest.skipUnless(present("stack_nessie"), SKIPPED)
    def test_a_commit_reply_that_names_another_reference_records_no_hash(self) -> None:
        module = import_runner("stack_nessie")
        branch = f"stack_nessie_trunk_{RUN}"
        reply: dict[str, Any]
        for kind, name in (("TAG", branch), ("BRANCH", "main"), ("TAG", "another")):
            with self.subTest(kind=kind, name=name):
                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="receipt_"))), RUN)
                reply = {"targetBranch": {"type": kind, "name": name, "hash": "b" * 64}, "addedContents": []}
                references = module.References(SimpleNamespace(request=lambda *_, reply=reply, **__: reply), registry)
                references.claim("branch", branch)
                with self.assertRaises(NessieError):
                    references.commit_table(branch, "a" * 64, "table", 1)
                (entry,) = registry.entries("branch")
                self.assertFalse(registry.owns(entry))

    @unittest.skipUnless(present("stack_nessie"), SKIPPED)
    def test_an_entries_reply_of_another_form_is_no_listing(self) -> None:
        module = import_runner("stack_nessie")
        head = {"type": "BRANCH", "name": "main", "hash": "a" * 64}
        asked = Reference("BRANCH", "main", "a" * 64)
        entry = {"type": "NAMESPACE", "name": {"elements": ["probe"]}}
        refused: tuple[dict[str, Any] | None, ...] = (
            None,
            {},
            {"entries": []},
            {"effectiveReference": head},
            {"entries": [{"name": "probe"}], "effectiveReference": head},
        )
        for reply in refused:
            with self.subTest(reply=json.dumps(reply)[:60]), self.assertRaises(NessieError):
                module.entries_of(SimpleNamespace(request=lambda *_, reply=reply, **__: reply), asked)
        listed = {"entries": [entry], "effectiveReference": head, "hasMore": False}
        # A long listing comes in pages, as Nessie gives it: every page is read.
        second = {"type": "NAMESPACE", "name": {"elements": ["probe", "later"]}}
        pages = iter([{**listed, "hasMore": True, "token": "2"}, {**listed, "entries": [second]}])
        self.assertEqual(["probe", "probe.later"], module.entries_of(SimpleNamespace(request=lambda *_, **__: next(pages)), asked))
        self.assertEqual(["probe"], module.entries_of(SimpleNamespace(request=lambda *_, **__: listed), asked))
        with self.assertRaises(NessieError):
            module.entries_of(SimpleNamespace(request=lambda *_, **__: {**listed, "hasMore": True}), asked)

    def monitoring(self, target: Any) -> tuple[Any, Any]:
        module = import_runner("stack_monitoring")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="monitoring_replies_"))), RUN)
        return module, module.Stack(target, minimal(module, "stack_monitoring"), RUN, registry)

    @unittest.skipUnless(present("stack_monitoring"), SKIPPED)
    def test_a_query_answer_of_another_result_type_is_no_answer(self) -> None:
        module = import_runner("stack_monitoring")
        for field, kind in (("value", "matrix"), ("value", None), ("values", "vector"), ("values", None)):
            with self.subTest(asked=field, answered=kind), self.assertRaises(ValueError):
                data: dict[str, Any] = {"result": [], **({"resultType": kind} if kind else {})}
                module.prometheus_series(json.dumps({"status": "success", "data": data}), field)
        for kind in ("vector", None):
            with self.subTest(loki=kind), self.assertRaises(ValueError):
                data = {"result": [], **({"resultType": kind} if kind else {})}
                module.loki_lines_of(json.dumps({"status": "success", "data": data}))

    @unittest.skipUnless(present("stack_monitoring"), SKIPPED)
    def test_a_mount_reply_that_is_no_list_of_mounts_passes_no_check(self) -> None:
        good = json.dumps([{"Source": "/secrets/postgres/alloy.password", "Destination": "/run/secret"}])
        for label, reply, passes in (
            ("an object", "{}", False),
            ("a list of other things", '["x"]', False),
            ("a mount without a source", '[{"Destination": "/x"}]', False),
            ("the list of mounts", good, True),
        ):
            with self.subTest(reply=label):
                target = Answers((("{{json .Mounts}}",), 0, reply))
                target.secrets_directory = "/secrets"
                module, stack = self.monitoring(target)
                stack.passwords = {"postgres/postgres": "a", "postgres/alloy": "b", "grafana/admin": "c"}
                with mock.patch.object(module.Stack, "detached", lambda *_: 0), mock.patch.object(module, "wait_for", lambda *_, **__: True):
                    stack.every_line = lambda *_: []
                    module.secrets_case(stack, 0)
                self.assertEqual([passes], held(stack.record, "secret folder mounts of the collector"))

    @unittest.skipUnless(present("stack_monitoring"), SKIPPED)
    def test_a_data_source_that_gives_no_answer_is_not_one_that_reports_an_error(self) -> None:
        for label, loki, passes in (
            ("no answer from Grafana", (0, "no answer (curl exit 7)"), False),
            ("a body that is no JSON", (500, "<html>"), False),
            ("Grafana's error answer", (400, '{"status": "ERROR", "message": "failed"}'), True),
        ):
            with self.subTest(answer=label):
                module, stack = self.monitoring(Healthy())
                calls = {"loki": 0}

                def grafana(method: str, path: str, *, loki: tuple[int, str] = loki, calls: dict[str, int] = calls, **_: Any) -> tuple[int, str]:
                    if "loki" not in path:
                        return 200, '{"status": "OK"}'
                    calls["loki"] += 1
                    return loki if calls["loki"] <= 3 else (200, '{"status": "OK"}')

                stack.grafana = grafana
                with (
                    mock.patch.object(module, "time", Ticking()),
                    mock.patch.object(module.Stack, "require_own", lambda _: None),
                    mock.patch.object(module.Stack, "compose_run", lambda *_, **__: (0, "")),
                    mock.patch.object(module.Stack, "stop", lambda *_, **__: (0, "")),
                    mock.patch.object(module.Stack, "wait_ready", lambda *_: 1.0),
                    contextlib.suppress(RuntimeError),
                ):
                    module.datasource_stopped(stack)
                self.assertEqual(passes, held(stack.record, "Grafana data source with Loki stopped") == [True])

    @unittest.skipUnless(present("stack_monitoring"), SKIPPED)
    def test_a_monitoring_wait_takes_no_reply_that_comes_after_its_deadline(self) -> None:
        module = import_runner("stack_monitoring")
        for took, accepted in ((9.0, True), (11.0, False)):
            with self.subTest(seconds=took):
                clock = Slow()

                def probe(clock: Slow = clock, took: float = took) -> bool:
                    clock.sleep(took)
                    return True

                with mock.patch.object(module, "time", clock):
                    if accepted:
                        self.assertTrue(module.wait_for("a reply", 10, probe))
                    else:
                        with self.assertRaises(module.WaitError):
                            module.wait_for("a reply", 10, probe)

    def test_a_health_wait_takes_no_reply_that_comes_after_its_deadline(self) -> None:
        waits: tuple[tuple[str, str, Any, Callable[[Any], float | None]], ...] = (
            ("stack_postgres", "health", "healthy", lambda stack: stack.wait_healthy(10)),
            ("stack_nessie", "health", "healthy", lambda stack: stack.wait_healthy("nessie", 10)),
            ("stack_kafka", "inspect", "healthy", lambda stack: stack.wait_healthy("kafka", 10)),
            ("stack_openbao", "health", "healthy", lambda stack: stack.wait_unsealed(10)),
        )
        for name, method, reply, wait in waits:
            if not present(name):
                continue
            for took, accepted in ((9.0, True), (11.0, False)):
                with self.subTest(runner=name, seconds=took):
                    module, stack = FailedReads(methodName="stack").stack(name, Healthy())
                    clock = Slow()

                    def probe(*_: Any, clock: Slow = clock, took: float = took, reply: Any = reply) -> Any:
                        clock.sleep(took)
                        return reply

                    sealed = {"stack_openbao": lambda _: "sealed=false initialized=true type=static"}.get(name)
                    with (
                        mock.patch.object(module, "time", clock),
                        mock.patch.object(module.Stack, method, probe),
                        mock.patch.object(module.Stack, "seal_state", sealed, create=True) if sealed else contextlib.nullcontext(),
                    ):
                        self.assertEqual(accepted, wait(stack) is not None)

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_a_seal_state_read_after_the_watched_time_is_not_counted(self) -> None:
        module = import_runner("stack_openbao")
        _, stack = FailedReads(methodName="stack").stack("stack_openbao", Healthy())
        clock = Slow()
        states = iter(["sealed=true initialized=true type=static"])

        def late(_: Any) -> str:
            clock.sleep(module.WRONG_KEY_WATCH_SECONDS + 1)
            return next(states)

        with mock.patch.object(module, "time", clock), mock.patch.object(module.Stack, "seal_state", late):
            self.assertEqual([], module.watched_states(stack, module.WRONG_KEY_WATCH_SECONDS))


@unittest.skipUnless(present("stack_monitoring"), SKIPPED)
class ThrowawayLokiMemory(unittest.TestCase):
    """The throwaway Loki has the Loki limit of compose/limits.yml, and on a host it is started only when the daemon holds that limit plus the host reserve and
    that much memory is free now."""

    def retention(self, *rules: tuple[tuple[str, ...], int, str]) -> tuple[list[list[str]], list[bool]]:
        target = HostDockerEngine()
        answered = target.run

        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
            for words, code, output in rules:
                if all(word in args for word in words):
                    target.sent.append(list(args))
                    return code, output
            return answered(args, stdin=stdin, timeout=timeout)

        target.run = run  # type: ignore[method-assign]
        stack, _ = RetentionOwnership(methodName="retention").retention(target)
        started = [sent for sent in target.sent if sent[1] == "run" and "-d" in sent]
        return started, [item.passed for item in stack.record.observations if item.case == "room for the throwaway Loki"]

    def needed_mib(self) -> int:
        limits = staged_limits(snapshot())
        return limits.services["loki"].memory_limit_mib + limits.host_reserve_mib

    def test_the_throwaway_loki_is_started_with_the_loki_limit(self) -> None:
        started, room = self.retention()
        self.assertEqual([True], room)
        words = started[0]
        self.assertEqual("never", words[words.index("--pull") + 1], "the launch never pulls an image (shared launch rule)")
        self.assertEqual(f"{staged_limits(snapshot()).services['loki'].memory_limit_mib}m", words[words.index("--memory") + 1])

    def test_the_runner_reads_the_limits_that_the_staged_snapshot_holds(self) -> None:
        """The runner reads the limits file of the checkout it runs in (``load_limits``) when it runs; these checks hold the staged snapshot's limits
        (``staged_limits``), so the two readers must agree for the staged snapshot."""
        self.assertEqual(staged_limits(snapshot()), load_limits())

    def test_a_staged_loki_limit_that_the_work_tree_does_not_hold_fails_the_loki_limit_test(self) -> None:
        name = "test_the_throwaway_loki_is_started_with_the_loki_limit"
        base = staged_limits(snapshot()).services["loki"].memory_limit_mib
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            limits = ansible.parent / "compose" / "limits.yml"
            original = limits.read_text()
            old = f"  loki:\n    runtime: compose\n    group: supporting\n    memory_limit_mib: {base}\n"
            self.assertIn(old, original)
            track(limits, original.replace(old, old.replace(str(base), str(base + 256)), 1))
            limits.write_text(original)
            for test in (name, "test_the_runner_reads_the_limits_that_the_staged_snapshot_holds"):
                with self.subTest(test=test), self.assertRaises(AssertionError):
                    getattr(ThrowawayLokiMemory(test), test)()

    def test_a_host_without_the_room_starts_no_throwaway_loki(self) -> None:
        needed = self.needed_mib()
        free = "MemTotal:       32000000 kB\nMemAvailable:   {} kB\n"
        for label, rules in (
            ("one MiB short of free memory", ((("/proc/meminfo",), 0, free.format((needed - 1) * 1024)),)),
            ("a meminfo read that failed", ((("/proc/meminfo",), 1, free.format(needed * 1024)),)),
            ("a meminfo of another form", ((("/proc/meminfo",), 0, "MemAvailable: many\n"),)),
            ("a daemon one byte short", ((("info",), 0, f"{needed * 1024**2 - 1}\n"),)),
            ("a docker info that failed", ((("info",), 1, f"{10**12}\n"),)),
        ):
            with self.subTest(host=label):
                self.assertEqual(([], [False]), self.retention(*rules))
        exact = ((("/proc/meminfo",), 0, free.format(needed * 1024)), (("info",), 0, f"{needed * 1024**2}\n"))
        self.assertEqual([True], self.retention(*exact)[1])


class SchemaRegistry:
    """A schema registry of a host run: it answers the format cases, keeps what is posted and answers a lookup of one artifact. ``created`` is the status of
    the first POST, ``receipt`` and ``version_receipt`` change the body that answers it or a version POST, and ``lookup`` replaces the answer to a lookup."""

    def __init__(self, module: Any, entries: run_registry.Registry, *, created: int = 200) -> None:
        self.module, self.entries, self.created = module, entries, created
        self.lookup: tuple[int, Any] | None = None
        self.held: set[str] = set()
        self.registered_at_post: list[list[str]] = []
        self.posts: list[str] = []
        self.receipt: Callable[[dict[str, Any]], Any] = lambda body: body
        self.version_receipt: Callable[[dict[str, Any]], Any] = lambda body: body

    def version(self, artifact: str, number: str, content_id: int) -> dict[str, Any]:
        return {"groupId": self.module.GROUP, "artifactId": artifact, "version": number, "contentId": content_id}

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        artifacts = f"{self.module.API}/groups/{self.module.GROUP}/artifacts"
        if method == "POST":
            self.posts.append(path)
        if method == "POST" and path == artifacts:
            self.registered_at_post.append([entry.name for entry in self.entries.entries("object")])
            if self.created != 200:
                return self.created, {}
            name = str(body and body["artifactId"])
            self.held.add(name)
            return 200, self.receipt({"artifact": {"groupId": self.module.GROUP, "artifactId": name}, "version": self.version(name, "1", 7)})
        if method == "POST":
            if body is not None and body["content"]["content"] == self.module.SCHEMA_BREAKING:
                return 400, {"name": "RuleViolationException"}
            return 200, self.version_receipt(self.version(path.rsplit("/", 2)[1], str(body and body["version"]), 8))
        if path.startswith(f"{artifacts}/"):
            if self.lookup is not None:
                return self.lookup
            name = path.rsplit("/", 1)[1]
            return (200, {"groupId": self.module.GROUP, "artifactId": name}) if name in self.held else (404, {"name": "ArtifactNotFoundException"})
        return 200, json.loads(self.module.SCHEMA_ONE)


@unittest.skipUnless(present("stack_kafka"), SKIPPED)
class KeptFormat(unittest.TestCase):
    """A host run's test format stays in the deployed registry. It is registered before it is posted, as an entry that the run keeps, and the run's cleanup is
    clean only when the registry still answers it under its name, which holds the run's token."""

    def run_case(self, *, created: int = 200, receipt: Any = None, version_receipt: Any = None) -> tuple[Any, Any, SchemaRegistry, run_registry.Registry]:
        module = import_runner("stack_kafka")
        entries = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="kept_format_"))), RUN)
        stack = module.Stack(Broker(module.deployed_topics()), minimal(module, "stack_kafka"), RUN, entries)
        registry = SchemaRegistry(module, entries, created=created)
        registry.receipt = receipt or registry.receipt
        registry.version_receipt = version_receipt or registry.version_receipt
        stack.registry = registry
        with mock.patch.object(module.Stack, "psql", lambda *_: (0, "7\n")):
            module.registry_case(stack, None, {}, None)
        return module, stack, registry, entries

    def test_the_format_is_registered_before_it_is_posted_and_proved_by_its_content_id(self) -> None:
        _, _, registry, entries = self.run_case()
        (entry,) = entries.entries("object")
        self.assertIn(RUN, entry.name)
        self.assertEqual([[entry.name]], registry.registered_at_post)
        self.assertEqual("7", entries.version_of(entry))

    def test_the_cleanup_is_clean_only_when_the_kept_format_is_there_under_its_name(self) -> None:
        module, stack, registry, entries = self.run_case()
        (entry,) = entries.entries("object")
        name = entry.name.rsplit("/", 1)[1]
        self.assertTrue(module.kept_formats_there(stack, entries))
        for label, answer in (
            ("gone", (404, {})),
            ("another artifact", (200, {"groupId": module.GROUP, "artifactId": "another"})),
            ("another group", (200, {"groupId": "another", "artifactId": name})),
            ("no answer", (0, "")),
            ("a body of another form", (200, "text")),
        ):
            with self.subTest(lookup=label):
                registry.lookup = answer
                self.assertFalse(module.kept_formats_there(stack, entries))

    def test_a_post_without_an_answer_stays_unresolved_and_a_refused_one_is_never_the_runs(self) -> None:
        for created, pending in ((0, True), (409, False)):
            with self.subTest(status=created):
                _, _, _, entries = self.run_case(created=created)
                (entry,) = entries.entries("object")
                self.assertFalse(entries.owns(entry))
                self.assertEqual(pending, entry in entries.unresolved())

    def test_a_first_post_that_is_refused_or_lost_sends_no_version_post(self) -> None:
        for created in (409, 0, 500):
            with self.subTest(status=created):
                _, stack, registry, _ = self.run_case(created=created)
                self.assertEqual(1, len(registry.posts), registry.posts)
                self.assertEqual([False], held(stack.record, "format by content ID"))
                self.assertEqual([], held(stack.record, "backward rule"))

    def test_a_creation_receipt_of_another_group_artifact_or_content_id_proves_nothing_and_ends_the_posts(self) -> None:
        def changed(part: str, field: str, value: Any) -> Callable[[dict[str, Any]], Any]:
            return lambda body: body | {part: body[part] | {field: value}}

        receipts: list[tuple[str, Callable[[dict[str, Any]], Any]]] = [
            ("another artifact", lambda body: {name: value | {"artifactId": "another"} for name, value in body.items()}),
            ("another artifact in the metadata", changed("artifact", "artifactId", "another")),
            ("another group in the metadata", changed("artifact", "groupId", "another")),
            ("another artifact in the version", changed("version", "artifactId", "another")),
            ("another group in the version", changed("version", "groupId", "another")),
            ("another version", changed("version", "version", "2")),
            ("no content ID", changed("version", "contentId", None)),
            ("a content ID of zero", changed("version", "contentId", 0)),
            ("a content ID below zero", changed("version", "contentId", -1)),
            ("a content ID as text", changed("version", "contentId", "7")),
            ("a content ID as true", changed("version", "contentId", True)),
            ("no artifact metadata", lambda body: {"version": body["version"]}),
            ("no version metadata", lambda body: {"artifact": body["artifact"]}),
            ("a body that is no object", lambda _: "created"),
        ]
        for label, receipt in receipts:
            with self.subTest(receipt=label):
                _, stack, registry, entries = self.run_case(receipt=receipt)
                (entry,) = entries.entries("object")
                self.assertFalse(entries.owns(entry))
                self.assertIn(entry, entries.unresolved())
                self.assertEqual(1, len(registry.posts), registry.posts)
                self.assertEqual([False], held(stack.record, "format by content ID"))

    def test_a_version_receipt_of_another_form_meets_no_rule_check_and_sends_nothing_more(self) -> None:
        for label, receipt in (
            ("an empty object", lambda _: {}),
            ("another artifact", lambda body: body | {"artifactId": "another"}),
            ("another group", lambda body: body | {"groupId": "another"}),
            ("another version", lambda body: body | {"version": "1"}),
            ("no content ID", lambda body: body | {"contentId": 0}),
        ):
            with self.subTest(receipt=label):
                _, stack, registry, _ = self.run_case(version_receipt=receipt)
                self.assertEqual([False], held(stack.record, "backward rule"))
                self.assertEqual(2, len(registry.posts), registry.posts)

    def test_a_receipt_that_names_the_request_proves_the_format_and_sends_both_versions(self) -> None:
        _, stack, registry, _ = self.run_case()
        self.assertEqual(3, len(registry.posts), registry.posts)
        self.assertEqual([True], held(stack.record, "format by content ID"))
        self.assertEqual([True], held(stack.record, "backward rule"))

    def test_only_the_registrys_missing_artifact_error_reads_as_a_format_that_is_gone(self) -> None:
        module, stack, registry, entries = self.run_case()
        (entry,) = entries.entries("object")
        held_format = module.KeptFormats(stack).held
        for label, answer, expected in (
            ("the missing artifact error", (404, {"name": "ArtifactNotFoundException", "status": 404}), False),
            ("an empty body", (404, ""), None),
            ("an empty object", (404, {}), None),
            ("a page of a proxy", (404, "<html>not found</html>"), None),
            ("another error", (404, {"name": "NotFoundException"}), None),
            ("a body cut short", (404, '{"name":"ArtifactNotFoundExc'), None),
        ):
            with self.subTest(answer=label):
                registry.lookup = answer
                self.assertIs(expected, held_format(entry.name))

    def test_a_host_run_reads_back_its_kept_format_and_removes_it_never(self) -> None:
        module = import_runner("stack_kafka")
        sent: list[tuple[str, str]] = []

        def kept(stack: Any, *_: Any) -> None:
            registry = SchemaRegistry(module, stack.resources)

            def asked(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
                sent.append((method, path))
                return registry(method, path, body)

            stack.registry = asked
            with mock.patch.object(module.Stack, "psql", lambda *_: (0, "7\n")):
                real(stack, None, {}, None)

        real = module.registry_case
        stubs: list[Any] = [
            mock.patch.object(module, name, lambda *_: [])
            for name in ("listeners", "topics", "ordering", "storage_bound", "bounds", "no_password_outside_its_file")
        ]
        broker = Broker(module.deployed_topics())
        patches = [*stubs, mock.patch.object(module, "registry_case", kept), mock.patch.object(module, "Remote", lambda _machine: broker)]
        patches.append(mock.patch.object(module, "run_command", lambda *_, **__: SimpleNamespace(returncode=0, stdout="", stderr=""), create=True))
        _, root = run_main(self, "stack_kafka", ["host"], patches)
        (folder,) = (root / "runs").iterdir()
        record = json.loads((folder / "record.json").read_text())
        self.assertEqual(run_minimal.CLEAN, record["cleanup"], [item["case"] for item in record["observations"] if not item["passed"]])
        self.assertEqual([], [method for method, _ in sent if method == "DELETE"])
        self.assertTrue(any(method == "GET" and "/artifacts/event_" in path for method, path in sent))


IDENTIFIER = "c" * 64
SCANNING = ("stack_kafka", "stack_nessie", "stack_openbao", "stack_postgres")


def scanned_stack(name: str, target: Any) -> tuple[Any, Any]:
    """A stack of ``name`` over ``target`` that holds the stand-in secret as each of its passwords."""
    module = import_runner(name)
    record = minimal(module, name)
    if name == "stack_postgres":
        stack = module.Stack(target, record, ["nessie", "apicurio"])
        stack.passwords = {account: f"{STAND_IN_SECRET}" for account in ("postgres", "nessie", "apicurio")}
    elif name == "stack_openbao":
        stack = module.Stack(target, record, [], ["nessie"], {})
        stack.secret_values = {f"value {number}": STAND_IN_SECRET for number in range(6)}
    elif name == "stack_nessie":
        stack = module.Stack(target, record)
    else:
        stack = module.Stack(target, record, RUN)
    return module, stack


def scan(name: str, module: Any, stack: Any) -> list[bool]:
    """Run the password scan of ``name`` and return its verdicts."""
    if name == "stack_openbao":
        module.no_secret_outside_its_file(stack, [], None, None)
        return held(stack.record, "no secret outside its file")
    if name == "stack_postgres":
        module.no_password_outside_its_file(stack)
    elif name == "stack_nessie":
        module.no_password_outside_its_file(stack, [])
    else:
        module.no_password_outside_its_file(stack, ["apicurio", "postgres"])
    return held(stack.record, "no password outside its file")


# One read of each runner whose reply a check parses from standard output.
PARSED_READ: dict[str, Callable[[Any], Any]] = {
    "stack_kafka": lambda stack: stack.describe("replay_events"),
    "stack_nessie": lambda stack: stack.health("nessie"),
    "stack_openbao": lambda stack: stack.health(),
    "stack_postgres": lambda stack: stack.health(),
}


def command_stand_in(noisy: str) -> Callable[..., SimpleNamespace]:
    """A command runner of this computer or of ssh: every command exits 0, and one whose words hold ``noisy`` also prints the secret on standard error."""

    def run(program: str, given: list[str], **_: Any) -> SimpleNamespace:
        words = " ".join([program, *bare_words(program, given)])
        composed = compose_reads(words.split())
        if composed is not None:
            output = composed
        elif " ps " in words or words.endswith(" ps"):
            output = IDENTIFIER + "\n"
        elif "inspect" in words:
            plain = "--format" not in words
            document = {"Id": IDENTIFIER, "Config": {"Env": ["PATH=/usr/bin"]}}
            output = "healthy\n" if "Health" in words else json.dumps([document] if plain else document) + "\n"
        elif " logs " in words:
            output = "a log line\n"
        else:
            output = ""
        return SimpleNamespace(returncode=0, stdout=output, stderr=f"WARN {STAND_IN_SECRET}\n" if noisy and noisy in words else "")

    return run


class StandardErrorInScans(unittest.TestCase):
    """Each password scan searches both streams of the run's commands, also of a read whose reply is parsed from standard output alone."""

    def verdicts(self, name: str, target: Any, noisy: str, dropped: list[str] | None = None) -> list[bool]:
        module, stack = scanned_stack(name, target)
        # Round 18 (rule G1): a target that starts its commands through the gate's one launcher (``proven_gate.launch``) gets the stand-in there.
        patches: list[Any] = [
            mock.patch.object(module, "run_command", command_stand_in(noisy)),
            mock.patch.object(proven_gate, "run_command", command_stand_in(noisy)),
        ]
        patches.append(mock.patch.object(type(target), "read_text", lambda *_: STAND_IN_SECRET))
        patches.append(mock.patch.object(host_target, "ssh_arguments", return_value=[]))
        with contextlib.ExitStack() as entered:
            for patch in patches:
                entered.enter_context(patch)
            PARSED_READ[name](stack)
            if dropped is not None:
                stack.target.run(dropped)
            return scan(name, module, stack)

    def local(self, name: str) -> Any:
        module = import_runner(name)
        paths = (Path("/compose"), Path("/secrets"), "stand-in")
        return module.Local(*paths, 8200, gate_record()) if name == "stack_openbao" else module.Local(*paths, gate_record())

    def remote(self, name: str) -> Any:
        module = import_runner(name)
        patches: list[Any] = []
        if hasattr(module, "compose_project_name"):
            patches.append(mock.patch.object(module, "compose_project_name", lambda: "surgical_risk"))
        with contextlib.ExitStack() as entered:
            for patch in patches:
                entered.enter_context(patch)
            return module.Remote(host_target.Machine("192.0.2.1", "stand-in"))

    def test_a_scan_with_no_password_on_either_stream_passes(self) -> None:
        for name in SCANNING:
            for where, target in (("this computer", self.local), ("the host", self.remote)):
                if present(name):
                    with self.subTest(runner=name, target=where):
                        self.assertEqual([True], self.verdicts(name, target(name), ""))

    def test_a_password_on_standard_error_of_a_parsed_read_fails_the_scan(self) -> None:
        noisy = {"stack_kafka": "--describe", "stack_nessie": "Health", "stack_openbao": "Health", "stack_postgres": "Health"}
        for name in SCANNING:
            for where, target in (("this computer", self.local), ("the host", self.remote)):
                if present(name):
                    with self.subTest(runner=name, target=where):
                        self.assertEqual([False], self.verdicts(name, target(name), noisy[name]))

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_a_password_on_standard_error_of_the_hosts_api_call_fails_the_scan(self) -> None:
        target = self.remote("stack_openbao")
        module, stack = scanned_stack("stack_openbao", target)
        with mock.patch.object(host_target, "ssh_arguments", return_value=[]):
            with mock.patch.object(module, "run_command", command_stand_in("ssh")):
                stack.api("GET", "sys/seal-status")
            with mock.patch.object(module, "run_command", command_stand_in("")), mock.patch.object(type(target), "read_text", lambda *_: STAND_IN_SECRET):
                self.assertEqual([False], scan("stack_openbao", module, stack))

    def test_a_password_on_standard_error_of_a_command_whose_output_the_caller_drops_fails_the_scan(self) -> None:
        for name in SCANNING:
            for where, target in (("this computer", self.local), ("the host", self.remote)):
                if present(name):
                    with self.subTest(runner=name, target=where):
                        self.assertEqual([False], self.verdicts(name, target(name), "a-dropped-command", ["docker", "exec", "a-dropped-command"]))

    def test_a_password_on_standard_error_of_a_container_listing_fails_the_scan(self) -> None:
        for name in SCANNING:
            for where, target in (("this computer", self.local), ("the host", self.remote)):
                if present(name):
                    with self.subTest(runner=name, target=where):
                        self.assertEqual([False], self.verdicts(name, target(name), " ps "))


# A password that JSON and YAML each write in another way than it is.
ESCAPED_SECRET = f"stand-\"in\"-'{STAND_IN_SECRET}'"


class ScansOfWholeDecodedText(unittest.TestCase):
    """Each password scan reads its sources whole and searches what they mean: a log or a model that is empty or cut with exit 0 is a failed read, and a
    password that a JSON or YAML text writes with an escape is found."""

    def verdict(self, name: str, *rules: tuple[tuple[str, ...], int, str], environment: tuple[str, ...] = ("PATH=/usr/bin",), printed: str = "") -> bool:
        document = {"Id": IDENTIFIER, "Config": {"Env": list(environment)}}
        whole = json.dumps(document if name == "stack_kafka" else [document]) + "\n"
        target = Configured(whole, *rules, (("logs",), 0, "a log line\n"))
        with mock.patch.object(Configured, "read_text", lambda *_: ESCAPED_SECRET):
            module, stack = scanned_stack(name, target)
            if name == "stack_postgres":
                stack.passwords = dict.fromkeys(stack.passwords, ESCAPED_SECRET)
            if name == "stack_openbao":
                stack.secret_values = dict.fromkeys(stack.secret_values, ESCAPED_SECRET)
            if printed:
                stack.outputs.append(printed)
            (held_now,) = scan(name, module, stack)
        return held_now

    def runners(self) -> list[str]:
        return [name for name in SCANNING if present(name)]

    def test_control_a_whole_read_of_each_source_without_the_password_passes(self) -> None:
        for name in self.runners():
            with self.subTest(runner=name):
                self.assertTrue(self.verdict(name))

    def test_a_password_that_a_json_text_writes_with_an_escape_fails_the_scan(self) -> None:
        self.assertNotIn(ESCAPED_SECRET, json.dumps(ESCAPED_SECRET))
        for name in self.runners():
            with self.subTest(runner=name, place="the container's configuration"):
                self.assertFalse(self.verdict(name, environment=("PATH=/usr/bin", f"PGPASSWORD={ESCAPED_SECRET}")))
            with self.subTest(runner=name, place="the output of a command"):
                self.assertFalse(self.verdict(name, printed=json.dumps({"password": ESCAPED_SECRET})))

    def test_a_log_that_is_empty_or_cut_is_a_failed_read(self) -> None:
        for name in self.runners():
            for text in ("", "\n", "a log line\na log li"):
                with self.subTest(runner=name, characters=len(text)):
                    self.assertFalse(self.verdict(name, (("logs",), 0, text)) if name != "stack_kafka" else self.kafka_logs(text))

    def test_a_warning_on_standard_error_is_no_log_and_both_streams_of_a_log_are_searched(self) -> None:
        """Compose writes its own warnings on standard error: merged with an empty log they passed as the log (review 3, C3)."""
        for name in self.runners():
            document = {"Id": IDENTIFIER, "Config": {"Env": ["PATH=/usr/bin"]}}
            whole = json.dumps(document if name == "stack_kafka" else [document]) + "\n"
            for label, out, err, passes in (
                ("a log beside a warning", "a log line\n", WARNING, True),
                ("a warning alone", "", WARNING, False),
                ("a cut log and a warning", "a log li", WARNING, False),
                ("the password on standard error", "a log line\n", f"{STAND_IN_SECRET}\n", False),
                ("the password in the log", f"{STAND_IN_SECRET}\n", "", False),
            ):
                with self.subTest(runner=name, what=label):
                    module, stack = scanned_stack(name, LogsApart(whole, out, err))
                    self.assertEqual([passes], scan(name, module, stack))

    @unittest.skipUnless(present("stack_kafka"), SKIPPED)
    def test_the_use_of_a_log_counts_the_bytes_of_both_streams_and_needs_the_log(self) -> None:
        for out, err, passes in (("a log line\n", WARNING, True), ("", WARNING, False)):
            with self.subTest(characters=len(out)):
                module, stack = scanned_stack("stack_kafka", LogsApart("", out, err))
                measured: list[str] = []
                module.log_use(stack, measured)
                self.assertEqual([passes], held(stack.record, "container log use"))
                self.assertEqual(passes, any(f"'kafka': {len(out + err)}" in line for line in measured))

    def kafka_logs(self, text: str) -> bool:
        module, stack = scanned_stack("stack_kafka", Answers((("logs",), 0, text)))
        module.log_use(stack, [])
        return bool(scan("stack_kafka", module, stack) != [False] or held(stack.record, "container log use") != [False])

    @unittest.skipUnless(present("stack_nessie"), SKIPPED)
    def test_a_password_that_the_yaml_model_writes_with_doubled_quotes_fails_the_scan(self) -> None:
        text = "'" + ESCAPED_SECRET.replace("'", "''") + "'"
        model = COMPOSE_MODEL + f"    environment:\n      SYNTHETIC: {text}\n"
        self.assertEqual(ESCAPED_SECRET, yaml.safe_load(model)["services"]["nessie"]["environment"]["SYNTHETIC"])
        self.assertFalse(self.verdict("stack_nessie", (("config",), 0, model)))

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_a_rendered_model_that_does_not_hold_openbao_is_a_failed_read(self) -> None:
        for text in (
            "",
            "{",
            '{"services": {}}',
            '{"services": {"postgres": {"image": "x"}}}',
            '{"services": {"openbao": null}}',
            '{"services": {"openbao": {}}}',
        ):
            with self.subTest(characters=len(text)):
                self.assertFalse(self.verdict("stack_openbao", (("config",), 0, text)))

    @unittest.skipUnless(present("stack_postgres"), SKIPPED)
    def test_the_check_after_the_cleanup_finds_a_password_that_a_json_text_writes_with_an_escape(self) -> None:
        """In a kept output, and in the standard error of a command that the Docker gate sent for the cleanup."""
        for name, printed, error, passes in (
            ("control", "a clean line\n", "a clean line\n", True),
            ("a kept output", json.dumps([ESCAPED_SECRET]), "", False),
            ("the standard error of a cleanup command", "a clean line\n", json.dumps([ESCAPED_SECRET]), False),
        ):
            with self.subTest(name):
                module, stack = scanned_stack("stack_postgres", Healthy())
                stack.passwords = {"postgres": ESCAPED_SECRET}
                stack.outputs.append(printed)
                module.no_password_after_cleanup(stack, [error])
                self.assertEqual([passes], held(stack.record, "no password outside its file after the cleanup"))

    @unittest.skipUnless(present("stack_monitoring"), SKIPPED)
    def test_the_scan_of_loki_reads_every_line_and_what_each_means(self) -> None:
        module = import_runner("stack_monitoring")
        lines = ["a log line of a service"] * 5000
        for label, stored, answers, passes in (
            ("control", lines, True, True),
            ("a password that a JSON line writes with an escape", [*lines, json.dumps({"password": ESCAPED_SECRET})], True, False),
            ("a password after the first page", [*lines, ESCAPED_SECRET], True, False),
            ("a page that is no answer", lines, False, False),
        ):
            with self.subTest(what=label):
                target = Healthy()
                target.ports = {"loki": 3100}
                printed: list[str] = []

                def http(
                    port: int, method: str, path: str, stored: list[str] = stored, answers: bool = answers, printed: list[str] = printed, **_: Any
                ) -> tuple[int, str]:
                    asked = {key: value[0] for key, value in parse_qs(path.split("?", 1)[1]).items()}
                    rows = [[str(number), line] for number, line in enumerate([*stored, *printed], start=1) if number >= int(asked["start"])][
                        : int(asked["limit"])
                    ]
                    whole = answers or int(asked["start"]) == 0
                    return 200 if whole else 502, json.dumps(
                        {"status": "success", "data": {"resultType": "streams", "result": [{"stream": {}, "values": rows}]}}
                    )

                stack = module.Stack(target, minimal(module, "stack_monitoring"), RUN, SimpleNamespace())
                stack.passwords = dict.fromkeys(("postgres", "alloy", "grafana"), ESCAPED_SECRET)
                stack.target.http = http
                with (
                    mock.patch.object(module.Stack, "detached", lambda _self, *words, printed=printed: printed.append(words[-1]) or 0),
                    mock.patch.object(module.Stack, "fresh", lambda _self, name: name),
                    mock.patch.object(module, "wait_for", lambda *_, **__: True),
                ):
                    module.secrets_case(stack, 0)
                self.assertEqual(([passes], [answers]), (held(stack.record, "no secret in Loki"), held(stack.record, "scan finds a planted value")))


class RefusalsAreThePlantedOnes(unittest.TestCase):
    """A role that had to fail is credited only when its run came to its end: the recap shows one failed task and a host that was reached."""

    RECAPS = (((0, 0, 1), True), ((-1, -1, -1), False), ((0, 1, 0), False), ((0, 0, 0), False))

    @unittest.skipUnless(present("stack_openbao"), SKIPPED)
    def test_the_two_openbao_refusals_need_the_recap_of_one_failed_task(self) -> None:
        module = import_runner("stack_openbao")
        said = "did not become ready within 2 seconds at 127.0.0.1\nPostgreSQL tool 'nessie' has no entry in the service list\n"
        for recap, passes in self.RECAPS:
            with (
                self.subTest(recap=recap),
                tempfile.TemporaryDirectory() as folder,
                mock.patch.object(module, "run_role", lambda *_, recap=recap: (2, said, recap)),
            ):
                stack = scanned_stack("stack_openbao", Healthy())[1]
                module.deadline(stack, Path(folder), {})
                module.tool_without_service(stack, Path(folder), {}, ["nessie", "trino"], ["nessie"])
                self.assertEqual(
                    ([passes], [passes]), (held(stack.record, "bootstrap that cannot reach OpenBao"), held(stack.record, "tool without a service line"))
                )

    @unittest.skipUnless(present("stack_postgres"), SKIPPED)
    def test_the_postgres_deadline_needs_the_recap_and_an_output_that_holds_no_password_in_any_form(self) -> None:
        module = import_runner("stack_postgres")
        said = "postgres did not become healthy within 1 seconds\n"
        cases = (*((recap, said, passes) for recap, passes in self.RECAPS), ((0, 0, 1), said + json.dumps({"msg": ESCAPED_SECRET}) + "\n", False))
        for recap, output, passes in cases:
            with self.subTest(recap=recap, characters=len(output)):
                scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="deadline_")))

                def deploy(
                    *_: Any, scratch: Path = scratch, output: str = output, recap: tuple[int, int, int] = recap, **__: Any
                ) -> tuple[int, str, tuple[int, int, int]]:
                    files = scratch / "deadline" / "secrets" / "postgres"
                    files.mkdir(parents=True)
                    (files / "postgres.password").write_text(ESCAPED_SECRET + "\n")
                    return 2, output, recap

                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="deadline_registry_"))), RUN)
                record = minimal(module, "stack_postgres")
                with mock.patch.object(module, "deploy", deploy):
                    module.deadline(SimpleNamespace(registry=registry, record=record), {}, scratch)
                self.assertEqual([passes], held(record, "start that cannot become healthy"))

    @unittest.skipUnless(present("stack_postgres"), SKIPPED)
    def test_a_recreate_shows_no_new_account_only_with_the_recap_of_its_deploy(self) -> None:
        for recap, passes in (((1, 0, 0), True), ((-1, -1, -1), False)):
            with self.subTest(recap=recap):
                module, stack = scanned_stack("stack_postgres", Answers((("ps",), 0, "")))
                stack.inherited = inherited_workloads.Inherited(stack.target.project, frozenset())
                proof = RemovalStandIn(True)
                with (
                    mock.patch.object(module.Stack, "require_own", lambda _: None),
                    mock.patch.object(module.Stack, "psql", lambda *_, **__: (0, "written before the restart\n")),
                    mock.patch.object(module.Stack, "wait_healthy", lambda *_: 1.0),
                    mock.patch.object(module, "deploy", lambda *_, recap=recap, **__: (0, "", recap)),
                    mock.patch.object(module, "local_cleaner", proof.cleaner),
                    mock.patch.object(module, "removed_by_down", proof.entries_of),
                    mock.patch.object(module.owned_removal, "remove_proven", proof.remove_proven),
                ):
                    module.recreate(SimpleNamespace(registry=proof.registry), stack, Path("/nowhere"), {})
                self.assertEqual([passes], held(stack.record, "recreate"))


class Configured(Answers):
    """A healthy stack whose ``inspect`` of a container's whole configuration answers ``reply``."""

    def __init__(self, reply: str, *rules: tuple[tuple[str, ...], int, str]) -> None:
        super().__init__(*rules, (("logs",), 0, "a log line\n"))
        self.reply = reply

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
        answered = super().run(args, stdin=stdin, timeout=timeout)
        whole = "inspect" in args and ("--format" not in args or "{{json .}}" in args)
        return (answered[0], self.reply) if whole else answered


WARNING = 'time="1970-01-01T00:00:00Z" level=warning msg="synthetic warning"\n'


class LogsApart(Configured):
    """A stack whose read of a log gives ``out`` on standard output and ``err`` on standard error, as the real targets give and keep them."""

    def __init__(self, reply: str, out: str, err: str) -> None:
        super().__init__(reply)
        self.out, self.err = out, err

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str]:
        code, output = super().run(args, stdin=stdin, timeout=timeout)
        if "logs" not in args:
            return code, output
        self.errors.append(self.err)
        return 0, self.out + self.err

    def read(self, args: list[str], *, stdin: str | None = None, timeout: float = 0, exact: bool = False) -> tuple[int, str]:
        code, output = self.run(args, stdin=stdin, timeout=timeout)
        return code, self.out if "logs" in args else output

    def read_apart(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
        code, output = self.read(args, stdin=stdin, timeout=timeout)
        return code, output, self.err if "logs" in args else ""


@unittest.skipUnless(present("stack_nessie"), SKIPPED)
class NessiePortsStrict(unittest.TestCase):
    """Fix round 7, rule S7: Nessie's published ports are one document with each key once; ``json.loads`` kept the last of two equal keys."""

    def binding(self, text: str) -> list[bool]:
        module = import_runner("stack_nessie")
        stack = module.Stack(Answers((("{{json .NetworkSettings.Ports}}",), 0, text)), minimal(module, "stack_nessie"))
        with mock.patch.object(module, "default_host_port", lambda *_: 19120):
            module.ports(stack, None)
        return held(stack.record, "published port binding")

    def test_the_one_binding_passes_and_a_document_with_a_key_twice_fails(self) -> None:
        loopback = json.dumps([{"HostIp": "127.0.0.1", "HostPort": "19120"}])
        exposed = json.dumps([{"HostIp": "192.0.2.10", "HostPort": "19120"}])
        self.assertEqual([True], self.binding(f'{{"19120/tcp": {loopback}}}\n'))
        for label, text in (
            ("the port twice, the last on the loopback address", f'{{"19120/tcp": {exposed}, "19120/tcp": {loopback}}}\n'),
            ("the address twice, the last the loopback address", '{"19120/tcp": [{"HostIp": "192.0.2.10", "HostIp": "127.0.0.1", "HostPort": "19120"}]}\n'),
        ):
            with self.subTest(ports=label):
                self.assertEqual([False], self.binding(text))


class ScanNeedsTheContainer(unittest.TestCase):
    """A password scan passes only after it named the run's container and read its configuration, and no read goes to a container that it cannot name."""

    def test_an_inspect_reply_that_does_not_describe_the_container_fails_the_scan(self) -> None:
        other = json.dumps({"Id": "d" * 64})
        for name in SCANNING:
            if not present(name):
                continue
            for label, reply in (
                ("nothing", ""),
                ("blank lines", "\n\n"),
                ("an empty list", "[]\n"),
                ("an empty object", "{}\n"),
                ("text", "Error response from daemon\n"),
                ("another container", other + "\n"),
                ("the container and another one", json.dumps([{"Id": IDENTIFIER}, {"Id": "d" * 64}]) + "\n"),
                ("a document cut short", json.dumps({"Id": IDENTIFIER})[:-2]),
                ("the container with no configuration", json.dumps({"Id": IDENTIFIER}) + "\n"),
                ("the container with no environment", json.dumps({"Id": IDENTIFIER, "Config": {}}) + "\n"),
                ("an environment that is not a list", json.dumps({"Id": IDENTIFIER, "Config": {"Env": "A=1"}}) + "\n"),
            ):
                with self.subTest(runner=name, reply=label):
                    module, stack = scanned_stack(name, Configured(reply))
                    self.assertEqual([False], scan(name, module, stack))

    def test_a_configuration_that_describes_the_container_lets_the_scan_pass(self) -> None:
        for name in SCANNING:
            if not present(name):
                continue
            with self.subTest(runner=name):
                document = {"Id": IDENTIFIER, "Config": {"Env": ["PATH=/usr/bin"]}}
                module, stack = scanned_stack(name, Configured(json.dumps(document if name == "stack_kafka" else [document]) + "\n"))
                stack.target.read_text = lambda _: "another-" + "value"
                self.assertEqual([True], scan(name, module, stack))

    def unnamed(self) -> Configured:
        ports = json.dumps({f"{number}/tcp": [{"HostIp": "127.0.0.1"}] for number in (5432, 8200, 19120)})
        return Configured(
            json.dumps([{"Id": IDENTIFIER, "Config": {"Env": ["PATH=/usr/bin"]}}]), (("ps",), 1, ""), (("{{json .NetworkSettings.Ports}}",), 0, ports)
        )

    def test_a_failed_container_listing_fails_the_scan_and_sends_no_read_to_a_container_named_none(self) -> None:
        for name in SCANNING:
            if not present(name):
                continue
            with self.subTest(runner=name):
                target = self.unnamed()
                module, stack = scanned_stack(name, target)
                self.assertEqual([False], scan(name, module, stack))
                self.assertEqual([], [sent for sent in target.sent if "none" in sent])

    def test_every_other_read_of_a_container_that_cannot_be_named_sends_nothing_to_one_named_none(self) -> None:
        def quiet(call: Callable[[], Any]) -> None:
            call()

        reads: dict[str, list[tuple[str, Callable[[Any, Any], Any]]]] = {
            "stack_kafka": [
                ("inspect", lambda _, stack: stack.inspect("kafka", "{{.State.Health.Status}}")),
                ("ports", lambda module, stack: module.published(stack, "kafka")),
                ("log use", lambda module, stack: module.log_use(stack, [])),
            ],
            "stack_postgres": [
                ("health", lambda _, stack: stack.health()),
                ("memory", lambda module, stack: module.memory(stack)),
                ("ports", lambda module, stack: module.bindings_case(stack)),
            ],
            "stack_nessie": [
                ("health", lambda _, stack: stack.health("nessie")),
                ("memory", lambda module, stack: module.memory(stack)),
                ("ports", lambda module, stack: module.ports(stack, None)),
                ("diagnostics", lambda module, stack: module.diagnostics(stack)),
                ("second start", lambda module, stack: module.idempotence(stack)),
            ],
            "stack_openbao": [
                ("health", lambda _, stack: stack.health()),
                ("user", lambda module, stack: module.container_user(stack)),
                ("memory", lambda module, stack: module.memory(stack)),
                ("ports", lambda module, stack: module.published_port(stack)),
            ],
            "stack_monitoring": [
                ("health", lambda _, stack: stack.health("loki")),
                ("memory", lambda module, stack: module.memory_case(stack)),
                ("second start", lambda module, stack: module.idempotence_case(stack)),
            ],
        }
        for name, calls in reads.items():
            if not present(name):
                continue
            for label, call in calls:
                with self.subTest(runner=name, read=label):
                    target = self.unnamed()
                    module = import_runner(name)
                    stack = module.Stack(target, minimal(module, name), RUN) if name == "stack_monitoring" else scanned_stack(name, target)[1]
                    # A stack whose ``up`` runs through the gate gives an answer of the gate's form that proves nothing; an older stack's gives its exit.
                    gated = hasattr(module.Stack, "up_words")
                    stack.up = (lambda *_, **__: SimpleNamespace(code=0, out="", err="", passed=False)) if gated else (lambda *_, **__: (0, ""))
                    stack.require_own = lambda: None
                    if name == "stack_monitoring":
                        stack.prometheus = lambda *_, **__: []
                    call(module, stack)
                    self.assertEqual([], [sent for sent in target.sent if "none" in sent or "" in sent])
                    self.assertEqual([], [item.case for item in stack.record.observations if item.passed])

    def test_a_log_size_that_was_not_read_meets_no_limit(self) -> None:
        if not present("stack_kafka"):
            self.skipTest(SKIPPED)
        module, stack = scanned_stack("stack_kafka", self.unnamed())
        measurements: list[str] = []
        module.log_use(stack, measurements)
        self.assertEqual([False], held(stack.record, "container log use"))
        self.assertEqual([], measurements)


class PlantedListing(MemoryNessie):
    """Nessie in memory whose listings of entries of the run's tag (``run_tag``) or of the trunk at the merge (``merged``: the listing asked at the hash of
    the trunk's first merge) are changed by ``plant``. ``planted_size`` is the number of entries of the last listing planted."""

    def __init__(self, listing: str, plant: Callable[[list[dict[str, Any]]], list[dict[str, Any]]]) -> None:
        super().__init__()
        self.listing_kind, self.plant, self.planted_size = listing, plant, 0

    def merge_into(self, target: str, expected: str, source: str, message: str = "") -> dict[str, Any]:
        reply: dict[str, Any] = super().merge_into(target, expected, source, message)
        self.merged = getattr(self, "merged", None) or reply["resultantTargetHash"]
        return reply

    def listing(self, asked: str, name: str, value: str, first: int, content: bool = False) -> dict[str, Any]:
        reply: dict[str, Any] = super().listing(asked, name, value, first, content)
        planted = name.startswith("run_tag") if self.listing_kind == "run_tag" else value == getattr(self, "merged", None) and not name.startswith("run_tag")
        if planted:
            self.planted_size = len(reply["entries"])
            reply = {**reply, "entries": self.plant(reply["entries"])}
        return reply


@unittest.skipUnless(present("stack_nessie"), SKIPPED)
class NessiePinnedEntries(unittest.TestCase):
    """Each listing of entries is asked at the name and hash that the case expects, and each of its pages must name that same reference: type, name and
    hash."""

    def cases(self, nessie: MemoryNessie, *, private: bool = False) -> Any:
        """The API cases of the runner against ``nessie``. A reply that the runner refuses ends them with a ``NessieError``."""
        module = import_runner("stack_nessie")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="nessie_cases_"))), RUN)
        record = minimal(module, "stack_nessie")
        # A gated check passes only on proofs of the run's registry (``MinimalRun.start`` binds it in a run).
        record.bind(registry)
        references = module.References(nessie, registry)
        with contextlib.suppress(NessieError):
            trunk = "main"
            if private:
                trunk = references("trunk")
                references.branch(trunk, "main")
            module.api_cases(references, record, trunk, private)
        return record

    def test_the_api_cases_pass_and_ask_every_listing_of_entries_at_a_name_and_hash(self) -> None:
        for private, page_size in ((False, 100), (True, 100), (False, 1), (True, 1)):
            with self.subTest(private_trunk=private, page_size=page_size):
                nessie = MemoryNessie(page_size=page_size)
                record = self.cases(nessie, private=private)
                self.assertEqual([], [item.case for item in record.observations if not item.passed])
                self.assertEqual([True], held(record, "merge with a stale hash for a key that did not change"))
                self.assertEqual([], [asked for asked in nessie.asked if "@" not in asked])

    def test_the_helper_s_calls_are_compared_and_what_they_made_is_left_to_the_teardown_of_the_project(self) -> None:
        """Rule M4.1(d): no reference of the run is deleted while a container of the run may be there, so the case cannot delete its branch."""
        module = import_runner("stack_nessie")

        class Refusing(MemoryNessie):
            def delete(self, name: str, value: str, kind: str | None) -> dict[str, Any]:
                raise AssertionError("the case deletes nothing")

        class Other(Refusing):
            def config(self) -> dict[str, Any]:
                return {"defaultBranch": "another"}

        for label, answers, passes in (("the same answers", {}, True), ("another answer", {"writer": "x"}, False), ("no refusal", {"missing": True}, False)):
            with self.subTest(label):
                nessie = Refusing()
                through = Other() if "writer" in answers else Refusing()
                through.references, through.commits = nessie.references, nessie.commits
                if "missing" in answers:
                    through.references = {**nessie.references, "no_such_reference": ["BRANCH", "0" * 64]}
                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="nessie_exec_"))), RUN)
                record = minimal(module, "stack_nessie")
                record.bind(registry)
                references = module.References(nessie, registry)
                with mock.patch.object(module, "ExecClient", lambda _stack, port, through=through: through):
                    module.exec_transport(SimpleNamespace(record=record), references, "main", 1)
                found: Any = record.observations[-1]
                self.assertEqual((1, passes), (len(record.observations), found.passed))
                self.assertEqual({"same answers", "the same refusal"}, set(found.values["flags"]))
                self.assertIn("goes with the run's own project", found.expected)

    def test_a_tag_or_merge_listing_that_is_not_exactly_the_entries_at_the_merge_fails(self) -> None:
        """Fix round 7 item 6 and rule S6: the tag's listing was judged by two memberships, so a listing that kept the table and left out the namespace that
        the trunk held passed. One plant for each entry of the listing (gone, twice), and an entry that the merge did not hold."""
        for listing in ("run_tag", "merged"):
            control = PlantedListing(listing, lambda entries: entries)
            self.assertEqual([], [item.case for item in self.cases(control).observations if not item.passed])
            plants: list[tuple[str, Callable[[list[dict[str, Any]]], list[dict[str, Any]]]]] = []
            for index in range(control.planted_size):
                plants += [
                    (f"entry {index} gone", functools.partial(entry_gone, index)),
                    (f"entry {index} twice", functools.partial(entry_twice, index)),
                ]
            plants.append(("another entry", lambda entries: [*entries, {"type": "NAMESPACE", "name": {"elements": ["unrelated_namespace"]}}]))
            case = "tag on the merged hash" if listing == "run_tag" else "merge"
            for label, plant in plants:
                with self.subTest(listing=listing, plant=label):
                    self.assertEqual([False], held(self.cases(PlantedListing(listing, plant)), case))

    def test_a_tag_listing_that_names_another_reference_does_not_pass_the_tag_case(self) -> None:
        changes: list[tuple[str, Callable[[dict[str, Any]], dict[str, Any]], int]] = [
            ("another tag at another hash", lambda true: {"type": "TAG", "name": "another_tag", "hash": "b" * 64}, 0),
            ("another tag at the same hash", lambda true: true | {"name": "another_tag"}, 0),
            ("the same tag at another hash", lambda true: true | {"hash": "b" * 64}, 0),
            ("a branch of the tag's name", lambda true: true | {"type": "BRANCH"}, 0),
            ("no effective reference", lambda true: {}, 0),
            ("another tag on the second page only", lambda true: true | {"name": "another_tag"}, 1),
        ]
        for label, change, page in changes:
            with self.subTest(page=label):

                def named(name: str, number: int, true: dict[str, Any], change: Any = change, page: int = page) -> dict[str, Any]:
                    changed: dict[str, Any] = change(true) if name.startswith("run_tag") and number == page else true
                    return changed

                record = self.cases(MemoryNessie(page_size=1, named=named))
                self.assertEqual([True], held(record, "merge"))
                self.assertNotIn(True, held(record, "tag on the merged hash"))


if __name__ == "__main__":
    unittest.main()
