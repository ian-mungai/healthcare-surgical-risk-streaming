"""The Caddy runner in the minimal form: its local run removes only what its run registry proves it made, and its host mode only reads.

The runner stays untracked, so each test skips when it is not on this machine. Docker and the live host are stand-ins: nothing runs.

Failure modes covered here, each with a passing control:

- The local run removes whatever carries a fixed project label, also what an earlier run or another operator made under it.
- A container, volume or network is made before the registry holds it, or its name lacks the run's token.
- A command whose program never started is taken as sent, so that a container of the same name from elsewhere is claimed and removed.
- A command that the stop controller refused before its start keeps the mark of a sent command.
- A one-off container has no name of the run, so no registry entry holds it.
- The host mode restarts the deployed Caddy, which the run did not make.
- A name, an address or a reply of the host reaches the record.
- The planted-bind case passes although Compose did not start the planted configuration or the socket read failed, on what a partial reply still holds.
- The restart passes on a healthy reply that came after its deadline, or a health read waits past it.
- A check probes a container that the Compose lookup did not name: after a failed or odd lookup a container of another name answers the probe.
- A host's name, address, running services or the test network's subnet is taken from a read that failed or did not give one value in its form.
- The local run starts without the pinned image on this computer, or a Docker or Compose command can pull an image that no label or registry entry holds.
- The redaction case judges the child run's copy of its own source, which holds the planted values and the counting text, in place of its record.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import signal
import sys
import tempfile
import unittest
from pathlib import Path
from subprocess import CompletedProcess
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast
from unittest import mock

import yaml

from scripts import results
from scripts.process import run_command
from scripts.stack.caddy import load_routes
from scripts.stack.limits import load_limits
from tests.e2e.run_record import Record
from tests.fast import admitted_launch, data_cache, docker_gate, host_target, run_data, run_minimal, run_registry, run_save
from tests.fast.docker_host_stand_in import DockerHost
from tests.fast.gate_stand_in import bare
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import ABSENT, E2E, import_runner, present
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_pilot_runners import old_removals
from tests.fast.test_run_registry import Engine
from tests.fast.test_runner_host_state import host_at

RUN = "0a1b2c3d"
FULL = "a1" * 32
OTHER_FULL = "b2" * 32
IMAGE_ID = "sha256:" + "c3" * 32
ROOT = Path(__file__).resolve().parents[2]


class SetupReached(Exception):
    """The run went past its preflight."""


ROUTES = load_routes()
FOREIGN = "com.docker.compose.project=p2_caddy"


def classes() -> Any:
    """The line of the output class that the runner needs in ``run_data``; a line that the table holds already wins."""
    table = {"stack_caddy": run_data.Policy(run_data.DEVELOPMENT, scanned=False)} | dict(run_data.CLASSES)
    return mock.patch.multiple(run_data, CLASSES=MappingProxyType(table), NO_CASE_TABLES=run_data.NO_CASE_TABLES | {"stack_caddy"})


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class Sources(unittest.TestCase):
    def test_no_record_can_hold_a_value_and_nothing_is_removed_but_through_the_shared_cleaner(self) -> None:
        source = (E2E / "stack_caddy.py").read_text()
        self.assertEqual([], run_minimal.source_problems(source))
        self.assertEqual([], old_removals(source))


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class LocalRunOwnership(unittest.TestCase):
    """``run_local`` up to the first start, which fails, and then the run's end."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_runner_"))).resolve()
        # The run reads the pinned image of the service file before its setup.
        (self.root / "compose" / "services").mkdir(parents=True)
        (self.root / "compose" / "services" / "caddy.yml").write_text((ROOT / "compose" / "services" / "caddy.yml").read_text())
        self.engine = Engine()
        self.sent: list[list[str]] = []
        self.unregistered: list[str] = []
        self.up_missing = False
        self.subnet = (0, "172.30.0.0/24\n")

    def registered(self) -> set[str]:
        found = list((self.root / "runs").glob("*/registry.jsonl"))
        if not found:
            return set()
        (path,) = found
        return {line["name"] for line in run_registry.read_lines(path) if line["event"] == "add"}

    def command(self, program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
        words = list(arguments)
        if program != "docker":
            return CompletedProcess([program, *words], 0, "", "")
        self.sent.append(words)
        if words[:2] == ["image", "inspect"]:
            return CompletedProcess(words, 0, f"{IMAGE_ID}\n", "")
        if words[:1] == ["info"]:
            return CompletedProcess(words, 0, f"{10**12}\n", "")
        if words[:2] == ["network", "create"]:
            if words[-1] not in self.registered():
                self.unregistered.append(words[-1])
            self.engine.add("network", words[-1], f"{run_registry.RUN_LABEL}={RUN}")
            return CompletedProcess(words, 0, "", "")
        if words[:2] == ["network", "inspect"] and "--format" in words and "IPAM" in words[words.index("--format") + 1]:
            return CompletedProcess(words, *self.subnet, "")
        if words[:1] == ["compose"] and "up" in words:
            project = words[words.index("--project-name") + 1]
            label = f"{run_registry.COMPOSE_LABEL}={project}"
            for kind, name in (("container", f"{project}-caddy-1"), ("volume", f"{project}_caddy_data")):
                if name not in self.registered():
                    self.unregistered.append(name)
                self.engine.add(kind, name, label)
            if self.up_missing:
                raise FileNotFoundError("docker")
            launched()
            return CompletedProcess(words, 1, "", "")
        code, out = self.engine(words)
        return CompletedProcess(words, code, out, "")

    def run_main(self) -> tuple[int, str]:
        private_tempdir(self)

        def prepare(scratch: Path, *_: object) -> tuple[Path, Path]:
            folder = scratch / "compose"
            (folder / "caddy").mkdir(parents=True)
            return folder, folder / "caddy" / "Caddyfile"

        nothing = mock.Mock()
        with (
            classes(),
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
            mock.patch("tests.e2e.run_record.ROOT", self.root),
            # The run's scratch folder is made under this case's own folder, so that a run that leaves it cannot reach another case.
            mock.patch.object(data_cache, "temporary_root", lambda: self.root),
            mock.patch.multiple(
                self.runner,
                ROOT=self.root,
                # Every Docker command of the run, the cleaner's reads and removals too, goes through the Docker step gate to the runner's launcher.
                run_command=bare(self.command),
                recorded_state=lambda _: ("a" * 40, "b" * 64),
                prepare_scratch=prepare,
                render_list_cases=nothing,
                host_settings_cases=nothing,
                redaction_case=nothing,
                validation_cases=nothing,
                refusal_cases=nothing,
                CADDYFILE=SimpleNamespace(read_text=lambda: ""),
                create=True,
            ),
            mock.patch.object(self.runner.Stack, "health", return_value="unreadable"),
            mock.patch("sys.argv", ["stack_caddy", "local"]),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            code = self.runner.main()
        (path,) = (self.root / "runs").glob("*/record.json")
        return code, path.read_text()

    def test_what_carries_the_fixed_project_label_and_was_not_made_by_the_run_is_never_removed(self) -> None:
        self.engine.add("container", "p2_caddy-caddy-1", FOREIGN)
        self.engine.add("volume", "p2_caddy_caddy_data", FOREIGN)
        self.run_main()
        self.assertIn(("container", "p2_caddy-caddy-1"), self.engine.held)
        self.assertIn(("volume", "p2_caddy_caddy_data"), self.engine.held)
        self.assertTrue(all(RUN in name for name in self.engine.removed()), self.engine.removed())

    def test_control_each_resource_is_registered_with_the_token_before_it_is_made_and_is_removed(self) -> None:
        code, record = self.run_main()
        self.assertEqual(1, code, "the first start fails")
        self.assertEqual([], self.unregistered)
        self.assertEqual({}, self.engine.held)
        self.assertEqual(3, len(self.engine.removed()), "the container, its volume and the network")
        self.assertTrue(run_minimal.CLEAN in record, "the saved record does not say that the cleanup was clean")

    def test_a_launch_name_that_is_taken_makes_nothing_and_removes_nothing(self) -> None:
        """Design M4: the test network's name is read free before its launch; a taken one refuses it, and the cleanup never names it."""
        taken = f"p2_caddy_net-{RUN}-0badc0de"
        self.engine.add("network", taken, "other=owner")
        names = iter([f"p2_caddy-{RUN}-0badc0de", taken])
        with mock.patch.object(run_registry, "launch_name", lambda *_: next(names)):
            code, _ = self.run_main()
        self.assertEqual(1, code)
        self.assertEqual([], [words for words in self.sent if words[:2] == ["network", "create"] or "up" in words])
        self.assertEqual(([], True), (self.engine.removed(), ("network", taken) in self.engine.held))

    def test_a_subnet_that_was_not_read_as_one_value_starts_no_compose_command(self) -> None:
        for label, reply in (
            ("a failed read that printed a subnet", (1, "172.30.0.0/24\n")),
            ("nothing", (0, "")),
            ("two subnets", (0, "172.30.0.0/24\n172.31.0.0/24\n")),
            ("no subnet", (0, "<no value>\n")),
        ):
            with self.subTest(label):
                self.setUp()
                self.subnet = reply
                code, _ = self.run_main()
                self.assertEqual((1, []), (code, [words for words in self.sent if words[:1] == ["compose"]]))
                self.assertEqual({}, self.engine.held)

    def test_a_start_that_ended_in_an_error_has_the_names_that_it_read_free_removed_by_name(self) -> None:
        """Design M4: the names were read free and marked before the start; whatever the start did, the cleanup removes them by name."""
        self.up_missing = True
        _, record = self.run_main()
        containers = [name for name in self.engine.removed() if name.endswith("-caddy-1")]
        self.assertEqual(1, len(containers))
        self.assertEqual({}, self.engine.held)
        self.assertTrue(run_minimal.CLEAN in record, "the saved record does not say that the cleanup was clean")

    def test_each_one_off_runs_under_a_registered_name_of_the_run(self) -> None:
        folder = self.root / "registry"
        folder.mkdir()
        registry = run_registry.Registry(folder, RUN)
        local = self.runner.LocalRun(SimpleNamespace(token=RUN, registry=registry))
        local.reader = lambda: Engine().apart
        local.register_project()
        stack = SimpleNamespace(record=Record(feature="x", slug="x", rerun="x"))
        seen: list[tuple[str, bool]] = []

        def note(words: tuple[str, ...]) -> None:
            name = words[words.index("--name") + 1]
            seen.append((name, name in [entry.name for entry in registry.entries("container")]))

        def run_one_off(*words: str, **_: Any) -> tuple[int, str]:
            note(words)
            return 0, ""

        def split_one_off(*words: str, **_: Any) -> tuple[int, str, str]:
            note(words)
            return 1, "", ""

        stack.docker, stack.compose_split = run_one_off, split_one_off
        compose = self.root / "image"
        (compose / "services").mkdir(parents=True)
        (compose / "services" / "caddy.yml").write_text("services:\n  caddy:\n    image: caddy:test\n")
        with mock.patch.object(self.runner, "run_command", bare(self.command)):
            self.runner.validation_cases(stack, local, compose, "10.0.0.10", self.root)
            self.runner.refusal_cases(stack, local)
        self.assertGreater(len(seen), 3)
        self.assertTrue(all(RUN in name and known for name, known in seen), seen)
        self.assertEqual(len(seen), len({name for name, _ in seen}))
        self.assertEqual([], [entry.name for entry in registry.unresolved() if "oneoff" in entry.name and "refusal" in entry.name])


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class RefusedRouteLists(unittest.TestCase):
    """The renderer shows fixed advice or a closed code for each refusal, and never a value of the route list."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")

    def cases(self) -> list[tuple[str, bool]]:
        record = Record(feature="x", slug="x", rerun="x")
        with tempfile.TemporaryDirectory(prefix="route_lists_") as folder:
            self.runner.render_list_cases(record, Path(folder))
        return [(item.case, item.passed) for item in record.observations]

    def test_the_real_renderer_s_refusals_pass_every_case(self) -> None:
        found = self.cases()
        self.assertEqual(6, len(found), "the control and five planted lists")
        self.assertEqual([], [case for case, passed in found if not passed])

    def test_a_refusal_that_shows_more_than_the_case_s_row_or_exits_otherwise_does_not_pass(self) -> None:
        row = results.line("route_port_range")
        for label, code, error, out in (
            ("a value beside the row", 1, f"{row.rstrip()} 9460\n", ""),
            ("the row twice", 1, row + row, ""),
            ("a row of no case", 1, results.line("route_fields"), ""),
            ("a message in place of the row", 1, "caddy: line 9: port 9460 is used twice\n", ""),
            ("another row", 1, results.line("value_error"), ""),
            ("a second line", 1, row + "9460\n", ""),
            ("another exit code", 2, row, ""),
            ("a printed configuration", 1, row, "reverse_proxy"),
        ):
            with self.subTest(label), mock.patch.object(self.runner, "run_command", return_value=CompletedProcess([], code, out, error)):
                self.assertEqual([False] * 5, [passed for case, passed in self.cases() if case.startswith("route list with ")])


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class HostModeOnlyReads(unittest.TestCase):
    def test_the_host_mode_restarts_stops_and_recreates_nothing(self) -> None:
        runner: Any = import_runner("stack_caddy")
        record = Record(feature="x", slug="x", rerun="x")
        host = DockerHost({"caddy": "healthy", "grafana": "healthy"})
        arguments = argparse.Namespace(answering="grafana", public_address="192.0.2.7")
        with (
            host_at(runner, host),
            mock.patch.object(runner, "host_facts", return_value=("host-a.ts.net", "100.64.0.1")),
            mock.patch.object(runner.Stack, "health", return_value="healthy"),
            mock.patch.object(runner.Stack, "wait_healthy", return_value=1.0),
            mock.patch.multiple(runner, reach_checks=mock.Mock(return_value={"one"}), public_address_cases=mock.Mock(), memory_case=mock.Mock()),
        ):
            runner.run_host(record, arguments, host_target.Machine("192.0.2.1", "synthetic"))
        self.assertTrue(any("ss -H" in command for command in host.commands), "the control: the run read the host")
        self.assertEqual([], [command for command in host.commands if any(word in command.split() for word in ("restart", "stop", "rm", "up", "down"))])


class Clock:
    """A clock that only the stand-ins move."""

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class PlantedBind(unittest.TestCase):
    """The planted case counts only a socket that was read after Compose started the planted configuration."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")
        self.routes = self.runner.load_routes()
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_bind_")))
        self.configuration = folder / "Caddyfile"
        data_cache.write_text(self.configuration, "unchanged\n")

    def passes(self, up_exit: int, netstat_exit: int) -> bool:
        row = f"tcp        0      0 :::{self.routes[0].port}                 :::*                    LISTEN\n"
        record = Record(feature="x", slug="x", rerun="x")
        stack = SimpleNamespace(record=record, container=lambda: "c" * 64, docker_out=lambda *words, **options: (netstat_exit, row))
        with mock.patch.object(self.runner, "recreate", return_value=(up_exit, "")):
            self.runner.bind_removed_case(stack, SimpleNamespace(), self.routes, "10.0.0.10", self.configuration, set())
        self.assertTrue(self.configuration.read_text() == "unchanged\n", "the configuration was changed")
        (observation,) = [item for item in record.observations if item.case == "a site whose bind was removed"]
        return bool(observation.passed)

    def test_control_a_start_and_a_read_that_exit_0_and_name_the_unbound_socket_pass(self) -> None:
        self.assertTrue(self.passes(0, 0))

    def test_a_failed_start_or_a_failed_socket_read_passes_nothing_whatever_the_reply_holds(self) -> None:
        for up_exit, netstat_exit in ((1, 1), (1, 0), (0, 1)):
            with self.subTest(up=up_exit, netstat=netstat_exit):
                self.assertFalse(self.passes(up_exit, netstat_exit))


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class HealthDeadline(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")
        self.clock = Clock()
        self.asked: list[tuple[float, float]] = []

    def waited(self, takes: float, deadline: float, *, expires: bool = False) -> Any:
        """``wait_healthy`` over a host whose health read takes ``takes`` seconds, or ends at its own deadline with ``expires``."""

        def read(args: list[str], *, timeout: float = 180) -> tuple[int, str]:
            started = self.clock.now
            self.asked.append((started - 1000.0, timeout))
            if "inspect" in args:
                if expires and takes > timeout:
                    self.clock.now += timeout
                    raise self.runner.TimeoutExpired("docker", timeout)
                self.clock.now += takes
                return 0, "healthy\n"
            return 0, "c" * 64 + "\n"

        stack = self.runner.Stack(SimpleNamespace(read=read), Record(feature="x", slug="x", rerun="x"), ["docker", "compose"])
        with mock.patch.object(self.runner, "time", self.clock):
            return stack.wait_healthy(deadline)

    def test_control_a_healthy_reply_inside_the_deadline_gives_its_seconds(self) -> None:
        self.assertEqual(10.0, self.waited(10.0, 90))

    def test_a_healthy_reply_after_the_deadline_is_not_accepted(self) -> None:
        self.assertIsNone(self.waited(95.0, 90))

    def test_no_read_gets_more_time_than_is_left(self) -> None:
        self.waited(95.0, 90)
        self.assertTrue(self.asked)
        self.assertEqual([], [(at, timeout) for at, timeout in self.asked if timeout > 90 - at])

    def test_a_read_that_ends_at_its_own_deadline_is_no_health(self) -> None:
        self.assertIsNone(self.waited(95.0, 90, expires=True))


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class RedactionProbe(unittest.TestCase):
    """``redaction_case`` with the runner's own connection mode as its child, run here and not as a program. Its connections are stand-ins."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_redaction_"))).resolve()

    def judged(self, answered: frozenset[int] = frozenset(), planted: str = "") -> tuple[bool, list[str]]:
        """Whether the case passes, and the files that the child's run folder holds. A port of ``answered`` gives a wanted answer; ``planted`` is written into
        the child's log after its run."""
        folders: list[Path] = []

        def child(program: str, arguments: list[str], **options: Any) -> CompletedProcess[str]:
            printed = io.StringIO()
            with mock.patch("sys.argv", ["stack_caddy", *arguments[2:]]), contextlib.redirect_stdout(printed):
                code = self.runner.main()
            (folder,) = (self.root / "runs").iterdir()
            folders.append(folder)
            if planted:
                with (folder / "log.txt").open("a") as log:
                    log.write(planted)
            return CompletedProcess([program, *arguments], code, printed.getvalue(), "")

        def answer(address: str, port: int, *words: Any, **options: Any) -> Any:
            return self.runner.Answer(200, "gateway ok", "certificate", True) if port in answered else "no answer"

        record = Record(feature="x", slug="x", rerun="x")
        with (
            classes(),
            mock.patch("tests.e2e.run_record.ROOT", self.root),
            mock.patch.multiple(self.runner, ROOT=self.root, run_command=child, recorded_state=lambda _: ("a" * 40, "b" * 64), try_get=answer),
            mock.patch.object(self.runner, "load_routes", return_value=self.routes),
            # The runner's folder is a synthetic one here, so its interpreter is that folder's too.
            mock.patch.dict(docker_gate.PROGRAMS, {str(self.root / ".venv" / "bin" / "python"): docker_gate.SCRIPTS}),
        ):
            self.runner.redaction_case(record)
        (observation,) = record.observations
        return bool(observation.passed), sorted(path.name for path in folders[0].iterdir())

    @property
    def routes(self) -> Any:
        return ROUTES

    def test_control_a_child_that_cannot_connect_and_keeps_no_value_passes(self) -> None:
        passed, files = self.judged()
        self.assertTrue(passed, files)
        self.assertEqual([], [name for name in files if name.startswith("stack_caddy")], "the probe attaches no copy of the source")

    def test_a_value_of_the_host_in_the_child_s_log_fails(self) -> None:
        for value in (self.runner.SENTINEL_NAME, self.runner.SENTINEL_PUBLIC):
            with self.subTest(value):
                self.setUp()
                self.assertFalse(self.judged(planted=f"{value}\n")[0])

    def test_a_port_that_answered_leaves_one_failing_case_too_few(self) -> None:
        self.assertFalse(self.judged(answered=frozenset({self.runner.GATEWAY_PORT}))[0])

    def test_the_counting_text_in_the_log_is_no_observation(self) -> None:
        self.assertTrue(self.judged(planted='"passed": false\n')[0])


class Resets(yaml.SafeLoader):
    """Compose's ``!reset`` and ``!override`` tags, read as the value that follows them."""


Resets.add_constructor("!reset", lambda loader, node: None)
Resets.add_constructor("!override", lambda loader, node: loader.construct_sequence(cast(yaml.SequenceNode, node), deep=True))


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class PinnedImageOnly(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")
        self.pinned = yaml.safe_load((ROOT / "compose" / "services" / "caddy.yml").read_text())["services"]["caddy"]["image"]

    def preflight(self, inspect_exit: int, printed: str = f"{IMAGE_ID}\n") -> tuple[list[bool], bool, list[list[str]]]:
        """Whether the run's observations passed, whether it went on to its setup and the Docker commands that it ran, with ``docker image inspect`` as
        given."""
        asked: list[list[str]] = []

        def docker(program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
            asked.append(list(arguments))
            if arguments[0] == "info":
                return CompletedProcess(arguments, 0, f"{10**12}\n", "")
            return CompletedProcess(arguments, inspect_exit, printed, "")

        record = Record(feature="x", slug="x", rerun="x")
        reached = False

        def scratch(*_: object, **__: object) -> None:
            raise SetupReached

        with (
            mock.patch.object(self.runner, "run_command", bare(docker)),
            mock.patch.object(self.runner.run_registry, "scratch_folder", scratch),
        ):
            try:
                # The preflight's reads go through the Docker step gate, which takes the run record (rule G1).
                folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_preflight_")))
                self.runner.run_local(SimpleNamespace(record=record, token=RUN, registry=run_registry.Registry(folder, RUN)))
            except SetupReached:
                reached = True
        return [item.passed for item in record.observations], reached, asked

    def test_control_a_computer_that_holds_the_pinned_image_goes_on_to_the_setup(self) -> None:
        passed, reached, asked = self.preflight(0)
        self.assertTrue(reached and all(passed))
        self.assertIn(["image", "inspect", self.pinned], [words[:3] for words in asked])

    def test_a_computer_without_the_pinned_image_makes_nothing(self) -> None:
        passed, reached, _ = self.preflight(1, "")
        self.assertEqual((False, False), (reached, all(passed)))

    def test_a_lookup_that_does_not_print_exactly_one_image_id_makes_nothing(self) -> None:
        for label, code, printed in (
            ("blank output", 0, ""),
            ("an empty line", 0, "\n"),
            ("a short ID", 0, "sha256:c3c3\n"),
            ("two IDs", 0, f"{IMAGE_ID}\n{IMAGE_ID}\n"),
            ("an ID with no newline", 0, IMAGE_ID),
            ("another text", 0, "[]\n"),
            ("a failed lookup that printed an ID", 1, f"{IMAGE_ID}\n"),
        ):
            with self.subTest(label):
                passed, reached, _ = self.preflight(code, printed)
                self.assertEqual((False, False), (reached, all(passed)))

    def test_the_override_of_every_compose_command_never_pulls(self) -> None:
        document = yaml.load(self.runner.override_text("10.0.0.10", "p2_caddy_net", {9440: 15600}), Loader=Resets)  # noqa: S506 (a safe loader)
        self.assertEqual("never", document["services"]["caddy"].get("pull_policy"))

    def test_each_direct_docker_run_never_pulls(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_pull_")))
        (folder / "services").mkdir()
        (folder / "services" / "caddy.yml").write_text((ROOT / "compose" / "services" / "caddy.yml").read_text())
        registry = run_registry.Registry(folder, RUN)
        local = self.runner.LocalRun(SimpleNamespace(token=RUN, registry=registry))
        local.reader = lambda: Engine().apart
        runs: list[tuple[str, ...]] = []

        def docker(*words: str, **_: Any) -> tuple[int, str]:
            runs.append(words)
            return 0, ""

        stack = SimpleNamespace(record=Record(feature="x", slug="x", rerun="x"), docker=docker)
        self.runner.validation_cases(stack, local, folder, "10.0.0.10", folder)
        self.assertEqual(3, len(runs))
        for words in runs:
            self.assertEqual("never", words[words.index("--pull") + 1] if "--pull" in words else "", words)
            self.assertLess(words.index("--pull"), words.index(self.pinned), "the flag is an option of docker run")


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class RefusedLaunch(unittest.TestCase):
    """``LocalRun.launched``, the runner's one launch path (design M4), under the real stop controller. Its command is a real program of this computer that
    does nothing; the engine is a stand-in."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_refused_")))
        self.registry = run_registry.Registry(folder, RUN)
        self.engine = Engine()
        self.local = self.runner.LocalRun(SimpleNamespace(token=RUN, registry=self.registry))
        self.local.reader = lambda: self.engine.apart
        self.local.register_project()
        previous = signal.signal(signal.SIGTERM, signal.SIG_IGN)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)

    def marks(self) -> list[bool]:
        return [self.registry.cleared(entry) for entry in self.local.compose_entries]

    def program(self) -> Any:
        return run_command(sys.executable, ["-c", "pass"], timeout=60)

    def test_control_a_command_that_ran_ran_under_names_read_free(self) -> None:
        with run_save.stop_rule():
            self.local.launched(self.program, *self.local.compose_entries)
        self.assertEqual([True, True], self.marks())

    def test_a_launch_refused_by_a_stop_sends_nothing_and_its_names_read_back_absent(self) -> None:
        with run_save.stop_rule() as controller:
            controller.arrive(signal.SIGTERM)
            with self.assertRaises(run_save.Stopped):
                self.local.launched(self.program, *self.local.compose_entries)
        cleaner = run_registry.Cleaner(self.registry, run_registry.TwoStreams(lambda words, *_: self.engine.apart(words)))
        self.assertTrue(cleaner.read_back())

    def test_a_taken_name_of_the_project_refuses_the_launch_before_anything_is_sent(self) -> None:
        sent: list[bool] = []
        self.engine.add("volume", self.local.compose_entries[1].name, "someone=else")
        with self.assertRaises(admitted_launch.NameTaken):
            self.local.launched(lambda: sent.append(True), *self.local.compose_entries)
        self.assertEqual(([], [False, False]), (sent, self.marks()))


UNUSABLE_LOOKUPS = {
    "a failed lookup": (1, ""),
    "a failed lookup that printed an ID": (1, f"{FULL}\n"),
    "no container": (0, ""),
    "a short ID": (0, "a1b2c3d4e5f6\n"),
    "two containers": (0, f"{FULL}\n{OTHER_FULL}\n"),
    "an ID with no newline": (0, FULL),
    "a warning before the ID": (0, f"WARN[0000] a warning\n{FULL}\n"),
    "a blank line before the ID": (0, f"\n{FULL}\n"),
}


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class ContainerLookups(unittest.TestCase):
    """No probe of the container runs, and no check on it passes, unless the Compose lookup exited 0 and printed one full container ID. The stand-in answers
    every probe as a healthy Caddy would, for any name, as an unrelated container with the name ``none`` could."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")
        self.routes = self.runner.load_routes()
        self.probes: list[list[str]] = []
        self.local_nc = 1

    def stack(self, *lookups: tuple[int, str]) -> Any:
        """A stack whose lookups answer in turn, the last one again and again."""
        replies = list(lookups)
        runner, test = self.runner, self
        limit = load_limits().services["caddy"].memory_limit_mib * 2**20

        class Host(runner.Target):  # type: ignore[misc, name-defined]
            def split(self, args: list[str], *, timeout: float) -> tuple[int, str, str]:
                if "ps" in args:
                    code, out = replies.pop(0) if len(replies) > 1 else replies[0]
                    return code, out, ""
                if "compose" in args:
                    return 0, "", ""
                test.probes.append(args)
                if "netstat" in args:
                    return 0, f"tcp        0      0 :::{test.routes[0].port}                 :::*                    LISTEN\n", ""
                if "nc" in args:
                    return (test.local_nc if "127.0.0.1" in args else 0), "", ""
                if "cat" in args:
                    return 0, "-----BEGIN CERTIFICATE-----\n", ""
                asked = args[args.index("--format") + 1]
                if "Memory" in asked:
                    return 0, f"{limit}\n", ""
                return 0, "2026-11-25T00:00:00.123456789Z\n" if "StartedAt" in asked else "healthy\n", ""

        return runner.Stack(Host(), Record(feature="x", slug="x", rerun="x"), ["docker", "compose"])

    def outcomes(self, *lookups: tuple[int, str]) -> dict[str, bool]:
        """What each check and read of the container gives."""
        found: dict[str, bool] = {}
        with mock.patch.object(self.runner, "POLL_SECONDS", 0.001):
            found["health"] = self.stack(*lookups).health() == "healthy"
            found["health wait"] = self.stack(*lookups).wait_healthy(0.05) is not None
            found["certificate"] = self.runner.authority(self.stack(*lookups)) != ""
            memory = self.stack(*lookups)
            self.runner.memory_case(memory)
            found["memory limit"] = memory.record.observations[-1].passed
            second = self.stack(*lookups)
            folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_local_")))
            local = self.runner.LocalRun(SimpleNamespace(token=RUN, registry=run_registry.Registry(folder, RUN)))
            local.register_project()
            for entry in local.compose_entries:
                local.registry.clear(entry)
            self.runner.second_start_case(second, local, second.container())
            found["second start"] = second.record.observations[-1].passed
            bind = self.stack(*lookups)
            configuration = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_lookup_"))) / "Caddyfile"
            data_cache.write_text(configuration, "unchanged\n")
            with mock.patch.object(self.runner, "recreate", return_value=(0, "")):
                self.runner.bind_removed_case(bind, SimpleNamespace(), self.routes, "10.0.0.10", configuration, set())
            found["planted bind"] = bind.record.observations[-1].passed
        return found

    def test_control_one_full_container_id_is_probed_by_that_id(self) -> None:
        found = self.outcomes((0, f"{FULL}\n"))
        self.assertEqual([], [name for name, passed in found.items() if not passed])
        self.assertTrue(self.probes)
        self.assertEqual([], [words for words in self.probes if FULL not in words])

    def test_an_unusable_lookup_sends_no_probe_and_passes_nothing(self) -> None:
        for label, lookup in UNUSABLE_LOOKUPS.items():
            with self.subTest(label):
                self.probes.clear()
                found = self.outcomes(lookup)
                self.assertEqual([], [name for name, passed in found.items() if passed])
                self.assertEqual([], self.probes)

    def listeners(self, *lookups: tuple[int, str]) -> dict[str, bool]:
        stack = self.stack(*lookups)
        route = self.routes[0]
        with mock.patch.object(self.runner, "GATEWAY_PORT", route.port):
            self.runner.listener_cases(stack, [], "::", set())
        return {item.case: item.passed for item in stack.record.observations}

    def test_control_the_bind_address_and_a_refusal_on_the_local_address_pass(self) -> None:
        stack = self.stack((0, f"{FULL}\n"))
        self.runner.listener_cases(stack, [self.routes[0]], "::", set())
        self.assertTrue(stack.record.observations[-1].passed)

    def test_a_listener_probe_without_a_usable_lookup_passes_nothing_also_when_a_later_lookup_works(self) -> None:
        stack = self.stack((1, ""), (1, ""), (0, f"{FULL}\n"))
        self.runner.listener_cases(stack, [self.routes[0]], "::", set())
        self.assertEqual([False, False], [item.passed for item in stack.record.observations])
        self.assertEqual([], self.probes)

    def test_a_command_that_failed_on_the_local_address_is_no_refusal(self) -> None:
        for code in (125, 126, 127, 137):
            with self.subTest(code=code):
                self.local_nc = code
                stack = self.stack((0, f"{FULL}\n"))
                self.runner.listener_cases(stack, [self.routes[0]], "::", set())
                self.assertFalse(stack.record.observations[-1].passed)


class Answers:
    """A target that answers every read with one reply."""

    def __init__(self, code: int, out: str) -> None:
        self.reply = (code, out)

    def read(self, args: list[str], *, timeout: float = 180) -> tuple[int, str]:
        return self.reply


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class HostLookups(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")

    def facts(self, name: str, addresses: list[str]) -> Any:
        record = Record(feature="x", slug="x", rerun="x")
        status = json.dumps({"Self": {"DNSName": name, "TailscaleIPs": addresses}}) + "\n"
        found = self.runner.host_facts(Answers(0, status), record)
        self.assertEqual(found is None, [item.passed for item in record.observations] == [False])
        return found

    def test_control_one_name_and_one_ipv4_address_are_the_host_s_facts(self) -> None:
        self.assertEqual(("host-a.tail0000.ts.net", "100.101.0.7"), self.facts("host-a.tail0000.ts.net.", ["100.101.0.7", "fd7a:115c::1"]))

    def test_a_status_without_one_name_and_one_ipv4_address_in_their_forms_gives_nothing(self) -> None:
        good = ["100.101.0.7"]
        for label, name, addresses in (
            ("no name", "", good),
            ("a name with a space", "host a.ts.net.", good),
            ("two IPv4 addresses", "host-a.ts.net.", [*good, "100.101.0.8"]),
            ("no IPv4 address", "host-a.ts.net.", ["fd7a:115c::1"]),
            ("a number out of range", "host-a.ts.net.", ["100.101.0.999"]),
            ("an address with a port", "host-a.ts.net.", ["100.101.0.7:80"]),
        ):
            with self.subTest(label):
                self.assertIsNone(self.facts(name, addresses))

    def running(self, out: str) -> Any:
        stack = SimpleNamespace(target=Answers(0, out))
        return self.runner.running_interfaces(stack, self.runner.load_routes(), set())

    def test_control_a_listing_of_service_names_gives_the_routes_that_run(self) -> None:
        self.assertEqual({"grafana", "dagster"}, self.running("grafana\ndagster_webserver\ncaddy\n"))
        self.assertEqual(set(), self.running(""))

    def test_a_listing_with_a_line_of_another_form_is_no_listing(self) -> None:
        for label, out in (
            ("a message", "grafana\nCannot connect to the daemon\n"),
            ("a cut off line", "grafana\ndagster_webser"),
            ("a blank line", "\ngrafana\n"),
        ):
            with self.subTest(label), self.assertRaises(self.runner.DiscoveryError):
                self.running(out)


if __name__ == "__main__":
    unittest.main()
