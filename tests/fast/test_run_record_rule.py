"""The run record (review of round 5 of rule M4.2): one record, the run's registry file, holds the daemon endpoint, the effective name of every container that a
launch can start and every retirement and Compose override that a launch depends on. It is written and read back before Docker is called, and a failure to
resolve, write or read it back calls no Docker.

Each case is offline: Docker is a stand-in engine or a stub, so no case needs Docker, a host or AWS. Every value is synthetic.
"""

from __future__ import annotations

import json
import os
import secrets
import tempfile
import unittest
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import yaml

from scripts.process import run_command
from tests.fast import admitted_launch, compose_model, data_cache, launch_scan, run_registry, test_launch_names
from tests.fast.runner_import import import_runner, present
from tests.fast.test_run_context import Computer, context_record
from tests.fast.test_run_registry import Engine
from tests.fast.test_typed_one_off import OWNER, SERVICE, World, model_of

RUN = "a1b2c3"
HOST = "unix:///synthetic/run.sock"
OTHER = "unix:///synthetic/other.sock"
PROJECT = f"synthetic-project-{RUN}-0a1b2c3d"
LABEL = f"{run_registry.COMPOSE_LABEL}={PROJECT}"
WEB = f"{PROJECT}-web-1"
GENERATED = f"{PROJECT}-store-1"
# The name that the dependency's own declaration gives its container.
NAMED = f"synthetic-store-{RUN}"


def context_on(endpoint: str, path: str = "/usr/bin:/bin", home: str = "/synthetic/home") -> run_registry.RunContext:
    return run_registry.RunContext(path=path, home=home, docker=(("DOCKER_HOST", endpoint),))


class Run(unittest.TestCase):
    """A run on the synthetic daemon ``HOST``, with a registry, a stand-in engine and a Compose folder whose ``web`` waits for ``store``."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m42_record_")))
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", context_on(HOST)))
        self.registry = run_registry.Registry(self.root, RUN)
        self.engine = Engine()
        self.sent: list[Any] = []
        self.compose = self.root / "compose"
        self.compose.mkdir()
        self.declare(store="    image: synthetic\n")

    def declare(self, *, web: str = "    image: synthetic\n    depends_on: [store]\n", store: str) -> None:
        (self.compose / "compose.yml").write_text(f"services:\n  web:\n{web}  store:\n{store}")

    def read(self, words: list[str]) -> tuple[int, str, str]:
        return (*self.engine(words), "")

    def register(self, *services: str, guarded: bool = False) -> list[run_registry.Entry]:
        return run_registry.register_project(self.registry, self.compose, PROJECT, services or ("web",), guarded=guarded)

    def containers(self) -> set[str]:
        return {entry.name for entry in self.registry.entries("container")}

    def up(self, *started: str, services: tuple[str, ...] = ("web",)) -> None:
        def send() -> None:
            self.sent.append("up")
            for name in started:
                self.engine.add("container", name, LABEL, running=True)

        admitted_launch.launch_up(self.registry, self.read, PROJECT, list(services), send)

    def asked(self) -> list[list[str]]:
        """The stops and removals that the engine was sent."""
        return [words for words in self.engine.commands if words[0] in ("stop", "rm") or words[1:2] == ["rm"]]


# Finding 1: the effective container name, for the whole closure.


class EffectiveNames(Run):
    def setUp(self) -> None:
        super().setUp()
        self.declare(store=f"    image: synthetic\n    container_name: {NAMED}\n")

    def test_a_dependency_that_names_its_container_is_registered_under_that_name(self) -> None:
        self.register()
        self.assertEqual({WEB, NAMED}, self.containers())

    def test_the_name_is_read_free_before_the_up_is_sent(self) -> None:
        self.register()
        self.engine.add("container", NAMED, "owner=someone-else")
        with self.assertRaises(admitted_launch.NameTaken):
            self.up()
        self.assertEqual([], self.sent)
        self.assertIn(("container", NAMED), self.engine.held)

    def test_the_run_folder_stays_while_the_named_container_of_a_dependency_still_mounts_it(self) -> None:
        folder = run_registry.scratch_folder(self.registry, "synthetic-data", within=self.root)
        self.register()
        self.up(WEB, NAMED)
        engine = self.engine

        def docker(words: list[str]) -> tuple[int, str]:
            return (1, "") if words[0] == "rm" and words[-1] == NAMED else engine(words)

        cleaner = run_registry.Cleaner(self.registry, docker)
        for entry in self.registry.entries("container", "network"):
            cleaner.remove(entry)
        removed = cleaner.remove(self.registry.entries("folder")[0])
        self.assertIn(NAMED, self.engine.running, "the dependency's container still runs")
        self.assertTrue(folder.is_dir(), "the folder that the running container mounts was deleted")
        self.assertFalse(removed)
        self.assertFalse(cleaner.read_back(), "a container of the run runs and the read-back says clean")

    def test_a_dependency_of_a_dependency_has_its_effective_name(self) -> None:
        (self.compose / "compose.yml").write_text(
            f"services:\n  web:\n    depends_on: [store]\n  store:\n    depends_on: [disk]\n  disk:\n    container_name: synthetic-disk-{RUN}\n"
        )
        self.register()
        self.assertEqual({WEB, GENERATED, f"synthetic-disk-{RUN}"}, self.containers())

    def test_a_later_file_gives_the_name(self) -> None:
        (self.compose / "more.yml").write_text(f"services:\n  store:\n    container_name: synthetic-later-{RUN}\n")
        run_registry.register_project(self.registry, self.compose, PROJECT, ("web",), files=("compose.yml", "more.yml"))
        self.assertEqual({WEB, f"synthetic-later-{RUN}"}, self.containers())

    def test_an_included_file_gives_the_name(self) -> None:
        (self.compose / "store.yml").write_text(f"services:\n  store:\n    container_name: {NAMED}\n")
        (self.compose / "compose.yml").write_text("include: [store.yml]\nservices:\n  web:\n    depends_on: [store]\n")
        self.register()
        self.assertEqual({WEB, NAMED}, self.containers())

    def test_a_name_that_the_files_do_not_decide_is_refused_and_nothing_is_registered(self) -> None:
        undecided = {
            "a setting": "    container_name: ${SYNTHETIC_NAME}\n",
            "a setting inside the name": f"    container_name: store-{RUN}-$SYNTHETIC\n",
            "a name that is no text": "    container_name: 7\n",
            "an empty name": '    container_name: ""\n',
            "a name without the run's token": "    container_name: host-wide\n",
            "more than one container by scale": "    scale: 2\n",
            "more than one container by replicas": "    deploy:\n      replicas: 2\n",
            "a number of containers that a setting gives": "    deploy:\n      replicas: ${SYNTHETIC_COUNT}\n",
        }
        for case, lines in undecided.items():
            with self.subTest(case=case):
                self.declare(store=f"    image: synthetic\n{lines}")
                with self.assertRaises(ValueError):
                    self.register()
                self.assertEqual([], self.registry.entries())

    def test_two_services_of_one_name_are_refused_and_nothing_is_registered(self) -> None:
        self.declare(web=f"    depends_on: [store]\n    container_name: {NAMED}\n", store=f"    container_name: {NAMED}\n")
        with self.assertRaises(ValueError):
            self.register()
        self.assertEqual([], self.registry.entries())

    def test_the_record_holds_the_effective_names_of_the_closure(self) -> None:
        self.register()
        loaded = run_registry.Registry.load(self.registry.path)
        with mock.patch.object(run_registry, "CONTEXT", context_on(HOST)):
            self.assertEqual(NAMED, admitted_launch.container_of(loaded, PROJECT, "store"))
            self.assertEqual(["web", "store"], admitted_launch.started_with(loaded, PROJECT, ["web"]))

    def test_the_marks_of_a_runner_that_does_not_launch_yet_hold_the_effective_name(self) -> None:
        definitions = {"web": {"depends_on": ["store"]}, "store": {"container_name": NAMED}}
        entry = self.registry.add("container", NAMED, LABEL)
        run_registry.sending_services(self.registry, definitions, PROJECT, ["web"])
        self.assertTrue(self.registry.sent(entry))

    def test_a_list_of_services_that_a_runner_registers_takes_the_declared_names(self) -> None:
        run_registry.register_compose(self.registry, PROJECT, ["web"], [], files=(self.compose / "compose.yml",))
        self.assertEqual({WEB, NAMED}, self.containers())

    def test_the_services_of_a_folder_are_refused_when_one_extends_another(self) -> None:
        (self.compose / "services").mkdir()
        (self.compose / "services" / "a.yml").write_text(
            "services:\n  web:\n    extends:\n      service: base\n  base:\n    depends_on: [store]\n  store: {}\n"
        )
        with self.assertRaises(ValueError):
            run_registry.service_definitions(self.compose)

    def test_a_recreate_proves_the_named_container_absent_first_and_retires_it(self) -> None:
        self.register()
        self.up(WEB, NAMED)
        override = self.root / "recreate.yml"
        present_at_send: list[str] = []

        def send() -> None:
            named = str(yaml.safe_load(override.read_text())["services"]["store"]["container_name"])
            present_at_send.extend(sorted(self.engine.running))
            self.engine.add("container", named, LABEL, running=True)

        admitted_launch.launch_recreate(self.registry, self.read, override, PROJECT, "store", send)
        self.assertNotIn(NAMED, present_at_send, "the recreate was sent while the declared container still ran")
        entry = next(entry for entry in self.registry.entries("container") if entry.name == NAMED)
        self.assertTrue(run_registry.Registry.load(self.registry.path).retired(entry))


class TypedUpNames(Run):
    """The typed up reads Compose's own model, so a name that the model gives a service is the name that the launch starts."""

    def test_an_up_whose_model_names_a_container_that_the_record_does_not_hold_sends_nothing(self) -> None:
        for kind, name in (("container", f"{PROJECT}-{SERVICE}-1"), ("network", f"{PROJECT}_default"), ("volume", f"{PROJECT}_scratch")):
            self.registry.add(kind, name, LABEL)
        model = model_of(PROJECT)
        model["services"][SERVICE]["container_name"] = NAMED
        world = World(PROJECT, model)
        world.all_services = [SERVICE]
        target = compose_model.ComposeTarget(PROJECT, "/synthetic/compose", context=context_on(HOST))
        sent: list[Any] = []
        with self.assertRaises((admitted_launch.NameTaken, ValueError)):
            admitted_launch.launch_up(
                self.registry, world.answer, PROJECT, [SERVICE], sent.append, target=target, execute=lambda built: world.answer(list(built.words[1:]))
            )
        self.assertEqual([], sent)


@unittest.skipUnless(present("stack_groups"), "the runner is not on this computer")
class GroupsRunnerNames(Run):
    def groups(self, services: str) -> Any:
        runner = import_runner("stack_groups")
        (self.compose / "services").mkdir()
        (self.compose / "services" / "probe.yml").write_text(f"services:\n{services}")
        groups = runner.Groups.__new__(runner.Groups)
        groups.compose = self.compose
        groups.stack = SimpleNamespace(project=PROJECT)
        groups.project = PROJECT
        groups.registry = self.registry
        return groups

    def test_a_service_that_extends_another_is_refused_and_nothing_is_registered(self) -> None:
        groups = self.groups("  web:\n    extends:\n      service: base\n  base:\n    depends_on: [store]\n  store:\n    image: synthetic\n")
        with self.assertRaises(ValueError):
            groups.register(["web"])
        self.assertEqual([], self.registry.entries())

    def test_a_dependency_that_names_its_container_is_registered_under_that_name(self) -> None:
        groups = self.groups(f"  web:\n    depends_on: [store]\n  store:\n    container_name: {NAMED}\n")
        entries = groups.register(["web"])
        trial_web = f"{run_registry.guarded_projects(PROJECT)[1]}-web-1"
        self.assertEqual({WEB, NAMED, trial_web}, {entry.name for entry in entries if entry.kind == "container"})


@unittest.skipUnless(test_launch_names.E2E.is_dir(), "no runners in this checkout")
class NoNameByHand(unittest.TestCase):
    def test_no_runner_on_the_one_launch_path_composes_a_service_s_container_name_itself(self) -> None:
        found: dict[str, list[int]] = {}
        for path in sorted(test_launch_names.E2E.glob("*.py")):
            if path.stem in test_launch_names.NOT_MIGRATED:
                continue
            lines = launch_scan.composed_container_names(path.read_text())
            if lines:
                found[path.stem] = lines
        self.assertEqual({}, found, "a container name of a Compose service written by hand: run_registry gives the effective name")

    def test_each_form_of_a_name_written_by_hand_is_flagged(self) -> None:
        forms = {
            "a service by its word": 'name = f"{project}-kafka-1"\n',
            "a service by a variable": 'name = f"{groups.project}-{SHARED}-1"\n',
            "inside a comprehension": 'names = {f"{project}-{service}-1" for service in SERVICES}\n',
        }
        for case, source in forms.items():
            with self.subTest(case=case):
                self.assertTrue(launch_scan.composed_container_names(source))
        for source in ('name = f"{project}_default"\n', 'name = f"{project}-{kind}-{count}"\n', 'name = "latin-1"\n'):
            self.assertEqual([], launch_scan.composed_container_names(source))


# Finding 2: a configuration that cannot be read.


class UnreadableConfiguration(Computer):
    def refused(self) -> None:
        self.start()
        with self.assertRaises(run_registry.DaemonUnresolved):
            run_registry.CONTEXT.endpoint()
        registry = run_registry.Registry(self.root, RUN)
        with self.assertRaises(RuntimeError):
            registry.add("container", run_registry.launch_name(registry, "synthetic"))
        self.assertEqual(([], []), (registry.entries(), self.daemons.routed))

    @contextmanager
    def denied(self, function: str, path: Path) -> Iterator[None]:
        real = getattr(os, function)

        def call(asked: Any, *args: Any, **kwargs: Any) -> Any:
            if isinstance(asked, (str, os.PathLike)) and os.fspath(asked) == str(path):
                raise PermissionError(13, "synthetic denial")
            return real(asked, *args, **kwargs)

        with mock.patch.object(os, function, call):
            yield

    def test_a_configuration_whose_status_cannot_be_read_stops_the_run(self) -> None:
        self.select("synthetic-desktop", OTHER)
        with self.denied("lstat", self.config / "config.json"), self.denied("stat", self.config / "config.json"):
            self.refused()

    @unittest.skipIf(os.geteuid() == 0, "the superuser reads every folder")
    def test_a_configuration_folder_that_cannot_be_entered_stops_the_run(self) -> None:
        self.select("synthetic-desktop", OTHER)
        self.config.chmod(0)
        self.addCleanup(self.config.chmod, 0o755)
        self.refused()

    @unittest.skipIf(os.geteuid() == 0, "the superuser reads every file")
    def test_a_configuration_file_that_cannot_be_opened_stops_the_run(self) -> None:
        self.select("synthetic-desktop", OTHER)
        (self.config / "config.json").chmod(0)
        self.addCleanup((self.config / "config.json").chmod, 0o644)
        self.refused()

    def test_a_configuration_folder_that_is_a_file_stops_the_run(self) -> None:
        self.config.rmdir()
        self.config.write_text("synthetic")
        self.refused()

    def test_a_selection_that_is_no_text_stops_the_run(self) -> None:
        for value in ("0", "false", "[]", "{}"):
            with self.subTest(value=value):
                (self.config / "config.json").write_text(f'{{"currentContext": {value}}}')
                self.start()
                with self.assertRaises(run_registry.DaemonUnresolved):
                    run_registry.CONTEXT.endpoint()

    def test_a_null_selection_is_the_default_context(self) -> None:
        (self.config / "config.json").write_text('{"currentContext": null}')
        self.start()
        self.assertEqual(run_registry.DEFAULT_ENDPOINT, run_registry.CONTEXT.endpoint())

    def test_a_process_with_no_home_folder_has_no_configuration_to_read_and_stops(self) -> None:
        context = run_registry.RunContext.resolve({"PATH": "/synthetic/bin"})
        with self.assertRaises(run_registry.DaemonUnresolved):
            context.endpoint()
        self.assertEqual(run_registry.DEFAULT_ENDPOINT, run_registry.RunContext.resolve({"PATH": "/synthetic/bin", "DOCKER_CONTEXT": "default"}).endpoint())

    def test_a_record_of_the_selected_context_that_cannot_be_read_stops_the_run(self) -> None:
        self.select("synthetic-desktop", OTHER)
        meta = next((self.config / "contexts" / "meta").iterdir()) / "meta.json"
        with mock.patch.object(Path, "read_text", self.reading_fails_at(meta)):
            self.refused()

    def reading_fails_at(self, path: Path) -> Callable[..., str]:
        real = Path.read_text

        def read_text(asked: Path, *args: Any, **kwargs: Any) -> str:
            if asked == path:
                raise PermissionError(13, "synthetic denial")
            return real(asked, *args, **kwargs)

        return read_text


# Finding 3: a local Unix socket with no TLS, and nothing else.


class LocalSocketOnly(Computer):
    def unresolved(self, **variables: str) -> None:
        self.start(**variables)
        with self.assertRaises(run_registry.DaemonUnresolved):
            run_registry.CONTEXT.endpoint()
        with self.assertRaises(run_registry.DaemonUnresolved):
            run_registry.docker_env()
        with self.assertRaises(run_registry.DaemonUnresolved):
            run_registry.docker_env({"PATH": "/synthetic/deploy/bin"})
        registry = run_registry.Registry(Path(tempfile.mkdtemp(dir=self.root)), RUN)
        with self.assertRaises(RuntimeError):
            registry.add("container", run_registry.launch_name(registry, "synthetic"))
        self.assertEqual(([], []), (registry.entries(), self.daemons.routed))

    def test_an_endpoint_that_is_no_unix_socket_is_refused_at_run_start(self) -> None:
        for endpoint in ("tcp://127.0.0.1:2375", "tcp://synthetic:2376", "ssh://synthetic@host", "npipe:////./pipe/docker_engine", "fd://3", "unix://relative"):
            with self.subTest(endpoint=endpoint):
                self.unresolved(DOCKER_HOST=endpoint)

    def test_tls_settings_are_refused_at_run_start_also_with_a_unix_socket(self) -> None:
        settings = (
            {"DOCKER_TLS_VERIFY": "1"},
            {"DOCKER_CERT_PATH": "/synthetic/certs"},
            {"DOCKER_TLS": "1"},
            {"DOCKER_HOST": HOST, "DOCKER_TLS_VERIFY": "1"},
            {"DOCKER_HOST": HOST, "DOCKER_CERT_PATH": "/synthetic/certs"},
            {"DOCKER_HOST": HOST, "DOCKER_TLS": "1"},
            {"DOCKER_HOST": HOST, "DOCKER_TLS_VERIFY": "1", "DOCKER_CERT_PATH": "/synthetic/certs"},
        )
        for variables in settings:
            with self.subTest(variables=variables):
                self.unresolved(**variables)

    def test_tls_settings_are_refused_with_a_context_that_names_a_unix_socket(self) -> None:
        self.select("synthetic-desktop", OTHER)
        self.unresolved(DOCKER_TLS_VERIFY="1")
        self.unresolved(DOCKER_CONTEXT="synthetic-desktop", DOCKER_CERT_PATH="/synthetic/certs")

    def test_the_resolver_itself_refuses_tls_settings_before_it_reads_a_configuration(self) -> None:
        for name in ("DOCKER_TLS", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH"):
            with self.subTest(name=name), mock.patch.object(run_registry, "configured_context") as read:
                with self.assertRaises(run_registry.DaemonUnresolved):
                    run_registry.resolved_target({name: "1"}, "", "/synthetic/home")
                read.assert_not_called()

    def test_the_resolver_itself_refuses_a_host_that_is_no_unix_socket(self) -> None:
        for endpoint in ("tcp://127.0.0.1:2375", "ssh://synthetic@host", "unix://relative"):
            with self.subTest(endpoint=endpoint), self.assertRaises(run_registry.DaemonUnresolved):
                run_registry.resolved_target({"DOCKER_HOST": endpoint}, "", "/synthetic/home")

    def test_a_context_whose_endpoint_is_no_unix_socket_is_refused(self) -> None:
        for name, endpoint in (("synthetic-tcp", "tcp://synthetic:2375"), ("synthetic-ssh", "ssh://synthetic@host")):
            with self.subTest(endpoint=endpoint):
                context_record(self.config, name, endpoint)
                self.unresolved(DOCKER_CONTEXT=name)

    def test_a_context_whose_tls_files_cannot_be_looked_for_is_refused(self) -> None:
        self.select("synthetic-desktop", OTHER)
        real = os.lstat

        def lstat(asked: Any, *args: Any, **kwargs: Any) -> Any:
            if isinstance(asked, (str, os.PathLike)) and "/contexts/tls/" in os.fspath(asked):
                raise PermissionError(13, "synthetic denial")
            return real(asked, *args, **kwargs)

        with mock.patch.object(os, "lstat", lstat):
            self.unresolved()

    def test_a_context_made_with_such_an_endpoint_gives_no_environment(self) -> None:
        contexts = {
            "tcp": context_on("tcp://synthetic:2375"),
            "TLS": run_registry.RunContext(path="/bin", home="/synthetic", docker=(("DOCKER_HOST", HOST), ("DOCKER_TLS_VERIFY", "1"))),
            "certificates": run_registry.RunContext(path="/bin", home="/synthetic", docker=(("DOCKER_CERT_PATH", "/synthetic"), ("DOCKER_HOST", HOST))),
        }
        for case, context in contexts.items():
            with self.subTest(case=case):
                with self.assertRaises(run_registry.DaemonUnresolved):
                    context.environment()
                with self.assertRaises(run_registry.DaemonUnresolved):
                    context.endpoint()

    def test_a_deploy_keeps_no_tls_variable_of_the_environment_that_it_built(self) -> None:
        self.start()
        base = {"PATH": "/synthetic/deploy/bin", "DOCKER_TLS": "1", "DOCKER_TLS_VERIFY": "1", "DOCKER_CERT_PATH": "/synthetic"}
        self.assertEqual({"PATH": "/synthetic/deploy/bin", "DOCKER_HOST": run_registry.DEFAULT_ENDPOINT}, run_registry.docker_env(base))


class AKeptRegistryOfAnotherKindOfEndpoint(Computer):
    def kept(self, endpoint: str) -> Path:
        folder = self.root / "runs" / "20261216T000000Z_synthetic_full_kept"
        folder.mkdir(parents=True, exist_ok=True)
        data = folder / f"scratch_{RUN}"
        data.mkdir(exist_ok=True)
        lines = [
            {"event": "run", "token": RUN},
            {"event": "daemon", "endpoint": endpoint},
            {"event": "add", "number": 1, "kind": "volume", "name": f"synthetic-{RUN}", "label": f"surgical-risk.run={RUN}"},
            {"event": "free", "number": 1},
            {"event": "add", "number": 2, "kind": "folder", "name": str(data), "label": f"surgical-risk.run={RUN}"},
            {"event": "created", "number": 2},
        ]
        (folder / run_registry.REGISTRY_FILE).write_text("".join(json.dumps(line) + "\n" for line in lines))
        return folder / run_registry.REGISTRY_FILE

    def test_a_teardown_is_refused_and_nothing_is_removed(self) -> None:
        for endpoint in ("tcp://synthetic:2376", "ssh://synthetic@host", "npipe:////./pipe/docker_engine"):
            with self.subTest(endpoint=endpoint):
                path = self.kept(endpoint)
                before = path.read_bytes()
                self.start()
                with self.assertRaises(LookupError):
                    run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
                self.assertEqual((before, []), (path.read_bytes(), self.daemons.routed))
                self.assertTrue((path.parent / f"scratch_{RUN}").is_dir())

    def test_a_loaded_registry_of_such_an_endpoint_sends_no_docker_command_whatever_the_process_resolved(self) -> None:
        path = self.kept("tcp://synthetic:2376")
        with mock.patch.object(run_registry, "CONTEXT", context_on("tcp://synthetic:2376")):
            registry = run_registry.Registry.load(path)
            cleaner = run_registry.Cleaner(registry, run_registry.TwoStreams(self.answered))
            self.assertFalse(cleaner.remove(registry.entries("volume")[0]))
            self.assertFalse(cleaner.read_back())
        self.assertEqual([], self.daemons.routed)

    def answered(self, words: list[str], *_: float) -> tuple[int, str, str]:
        self.daemons.routed.append(words[0])
        return 0, "", ""

    def test_control_the_same_file_with_a_unix_socket_is_taken(self) -> None:
        self.kept(OTHER)
        self.start()
        registry = run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
        self.assertEqual(OTHER, registry.daemon())


# Finding 4: the record is written and read back before Docker is called.


@contextmanager
def failing_appends(event: str, *, silently: bool = False) -> Iterator[None]:
    """A registry file that does not take a line of ``event``: the write raises, or with ``silently`` returns with nothing written."""
    real = run_registry.append_line

    def append(path: Path, document: dict[str, object]) -> None:
        if document.get("event") != event:
            real(path, document)
        elif not silently:
            raise OSError("synthetic full disk")

    with mock.patch.object(run_registry, "append_line", append):
        yield


class RetirementOnDisk(Run):
    def setUp(self) -> None:
        super().setUp()
        self.register()
        self.up(WEB, GENERATED)
        self.engine.commands.clear()
        self.sent.clear()
        self.override = self.root / "recreate.yml"
        data_cache.write_text(self.override, admitted_launch.EMPTY_OVERRIDE)
        self.store = next(entry for entry in self.registry.entries("container") if entry.name == GENERATED)

    def recreate(self) -> None:
        def send() -> None:
            self.sent.append("recreate")
            named = str(yaml.safe_load(self.override.read_text())["services"]["store"]["container_name"])
            self.engine.add("container", named, LABEL, running=True)

        admitted_launch.launch_recreate(self.registry, self.read, self.override, PROJECT, "store", send)

    def test_a_retry_of_a_recreate_whose_retirement_could_not_be_written_calls_no_docker(self) -> None:
        with failing_appends("retired"), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        with self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.assertEqual(([], []), (self.engine.commands, self.sent))
        self.assertIn(GENERATED, self.engine.running)

    def test_a_retirement_that_is_not_there_when_read_back_calls_no_docker(self) -> None:
        with failing_appends("retired", silently=True), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.assertEqual(([], []), (self.engine.commands, self.sent))

    def test_the_cleanup_sends_no_stop_or_removal_while_the_retirement_cannot_be_written(self) -> None:
        cleaner = run_registry.Cleaner(self.registry, self.engine)
        with failing_appends("retired"):
            self.assertFalse(cleaner.remove(self.store))
        self.assertFalse(cleaner.remove(self.store), "the retry")
        self.assertEqual([], self.asked())
        self.assertIn(GENERATED, self.engine.running)
        self.assertIn(self.store, cleaner.left)
        self.assertFalse(cleaner.read_back())

    def test_the_cleanup_does_not_come_to_the_removal_of_a_name_that_it_could_not_retire(self) -> None:
        cleaner = run_registry.Cleaner(self.registry, self.engine)
        with failing_appends("retired"), mock.patch.object(cleaner, "remove_named") as removal:
            self.assertFalse(cleaner.remove(self.store))
            self.assertFalse(cleaner.remove(self.store), "the retry")
        removal.assert_not_called()

    def test_the_cleanup_sends_no_removal_when_the_retirement_is_not_there_when_read_back(self) -> None:
        with failing_appends("retired", silently=True):
            self.assertFalse(run_registry.Cleaner(self.registry, self.engine).remove(self.store))
        self.assertEqual([], self.asked())

    def test_a_stop_of_the_cleanup_is_sent_only_from_a_record_that_reads_back(self) -> None:
        self.registry.path.write_text("synthetic garbled\n")
        self.assertFalse(run_registry.Cleaner(self.registry, self.engine).stop(self.store))
        self.assertEqual([], self.engine.commands)

    def test_a_name_that_could_not_be_retired_is_not_launched_again_in_the_process(self) -> None:
        with failing_appends("retired"), self.assertRaises(run_registry.RegistryWriteError):
            self.registry.retire(self.store)
        self.assertTrue(self.registry.retired(self.store))


class ARecordThatDoesNotReadBack(Run):
    """Every way in to Docker reads the record back first."""

    def setUp(self) -> None:
        super().setUp()
        self.register()
        self.held = self.registry.path.read_text()

    def damage(self) -> Iterator[str]:
        path = self.registry.path
        lines = self.held.splitlines(keepends=True)
        path.write_text(self.held + '{"event": "free"')
        yield "a line that is not whole"
        path.write_text("".join(lines[:-1]))
        yield "an entry that is gone from the file"
        path.write_text("".join(line for line in lines if '"daemon"' not in line))
        yield "no endpoint"
        path.write_text(self.held.replace(HOST, OTHER))
        yield "another endpoint"
        path.unlink()
        yield "no file"

    def test_no_launch_reads_or_sends(self) -> None:
        for case in self.damage():
            with self.subTest(case=case):
                with self.assertRaises(run_registry.RegistryWriteError):
                    self.up()
                self.assertEqual(([], []), (self.engine.commands, self.sent))

    def test_no_read_back_is_clean_or_reads(self) -> None:
        for case in self.damage():
            with self.subTest(case=case):
                self.assertFalse(run_registry.Cleaner(self.registry, self.engine).read_back())
                self.assertEqual([], self.engine.commands)

    def test_no_removal_is_sent(self) -> None:
        for case in self.damage():
            with self.subTest(case=case):
                self.assertFalse(run_registry.Cleaner(self.registry, self.engine).remove(self.registry.entries("container")[0]))
                self.assertEqual([], self.engine.commands)

    def test_no_one_off_of_a_name_reads_or_sends(self) -> None:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-one-off"))
        self.registry.path.write_text(self.held)
        with self.assertRaises(run_registry.RegistryWriteError):
            admitted_launch.launched_one_off(self.registry, entry, self.read, lambda: self.sent.append("one-off"))
        self.assertEqual(([], []), (self.engine.commands, self.sent))

    def test_no_typed_launch_reads_the_model(self) -> None:
        self.registry.path.write_text(self.held + '{"event": "free"')
        world = World(PROJECT, model_of(PROJECT))
        target = compose_model.ComposeTarget(PROJECT, "/synthetic/compose", context=context_on(HOST))
        with self.assertRaises(run_registry.RegistryWriteError):
            admitted_launch.launch_up(
                self.registry, world.answer, PROJECT, [SERVICE], lambda built: None, target=target, execute=lambda built: world.answer(list(built.words[1:]))
            )
        self.assertEqual([], world.commands)

    def test_a_free_mark_that_is_not_there_when_read_back_sends_nothing(self) -> None:
        with failing_appends("free", silently=True), self.assertRaises(run_registry.RegistryWriteError):
            self.up()
        self.assertEqual([], self.sent)

    def test_a_launch_line_that_is_not_there_when_read_back_sends_nothing(self) -> None:
        with failing_appends("launch", silently=True), self.assertRaises(run_registry.RegistryWriteError):
            self.up()
        self.assertEqual([], self.sent)

    def test_a_name_that_is_not_there_when_read_back_is_not_recorded(self) -> None:
        with failing_appends("add", silently=True), self.assertRaises(run_registry.RegistryWriteError):
            self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
        self.assertEqual(2, len(self.registry.entries("container")))


class OverrideOnDisk(Run):
    def setUp(self) -> None:
        super().setUp()
        self.register()
        self.up(WEB, GENERATED)
        self.engine.commands.clear()
        self.sent.clear()
        self.override = self.root / "recreate.yml"
        data_cache.write_text(self.override, admitted_launch.EMPTY_OVERRIDE)

    def recreate(self) -> None:
        def send() -> None:
            self.sent.append("recreate")
            named = str(yaml.safe_load(self.override.read_text())["services"]["store"]["container_name"])
            self.engine.add("container", named, LABEL, running=True)

        admitted_launch.launch_recreate(self.registry, self.read, self.override, PROJECT, "store", send)

    @contextmanager
    def override_that(self, *, raises: bool) -> Iterator[None]:
        """An override file that does not take a new text: the write raises, or returns with nothing written."""
        write_text, replace = Path.write_text, os.replace

        def patched_write(asked: Path, *args: Any, **kwargs: Any) -> int:
            if asked == self.override:
                if raises:
                    raise OSError("synthetic full disk")
                return 0
            return write_text(asked, *args, **kwargs)

        def patched_replace(source: Any, target: Any, *args: Any, **kwargs: Any) -> None:
            if Path(target) == self.override:
                if raises:
                    raise OSError("synthetic full disk")
                os.unlink(source)
                return
            replace(source, target, *args, **kwargs)

        with mock.patch.object(Path, "write_text", patched_write), mock.patch.object(os, "replace", patched_replace):
            yield

    def later_up_is_refused(self) -> None:
        self.engine.commands.clear()
        with self.assertRaises(Exception) as raised:
            self.up()
        self.assertIsInstance(raised.exception, (admitted_launch.NameSpent, run_registry.RegistryWriteError))
        self.assertEqual(([], []), (self.engine.commands, self.sent), "a later up read or sent")

    def test_a_recreate_whose_override_cannot_be_written_sends_nothing(self) -> None:
        with self.override_that(raises=True), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.assertEqual([], self.sent)

    def test_a_later_up_after_a_failed_override_write_neither_reads_nor_sends(self) -> None:
        with self.override_that(raises=True), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.later_up_is_refused()

    def test_a_recreate_whose_override_is_not_there_when_read_back_sends_nothing(self) -> None:
        with self.override_that(raises=False), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.assertEqual([], self.sent)
        self.later_up_is_refused()

    def test_a_recreate_whose_override_line_cannot_be_recorded_sends_nothing(self) -> None:
        with failing_appends("override"), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.assertEqual([], self.sent)

    def test_the_override_is_in_the_record_and_in_its_file_when_the_recreate_is_sent(self) -> None:
        seen: list[tuple[str, str]] = []

        def send() -> None:
            loaded = run_registry.Registry.load(self.registry.path)
            named = str(yaml.safe_load(self.override.read_text())["services"]["store"]["container_name"])
            seen.append((named, admitted_launch.container_of(loaded, PROJECT, "store")))

        admitted_launch.launch_recreate(self.registry, self.read, self.override, PROJECT, "store", send)
        ((named, recorded),) = seen
        self.assertNotEqual(GENERATED, named)
        self.assertEqual(named, recorded)

    def test_an_override_that_no_longer_names_the_recorded_container_stops_a_later_up(self) -> None:
        self.recreate()
        self.sent.clear()
        for case, text in (("emptied", admitted_launch.EMPTY_OVERRIDE), ("the replaced name", f"services:\n  store:\n    container_name: {GENERATED}\n")):
            with self.subTest(case=case):
                self.override.write_text(text)
                self.later_up_is_refused()

    def test_an_override_that_is_gone_stops_a_later_up(self) -> None:
        self.recreate()
        self.sent.clear()
        self.override.unlink()
        self.later_up_is_refused()

    def test_an_override_that_is_gone_stops_a_runner_s_own_launch_of_the_project(self) -> None:
        self.recreate()
        self.sent.clear()
        self.override.unlink()
        self.engine.commands.clear()
        entries = [entry for entry in self.registry.entries("container") if not self.registry.retired(entry)]
        with self.assertRaises(run_registry.RegistryWriteError):
            admitted_launch.launch(self.registry, self.read, entries, lambda: self.sent.append("own"))
        self.assertEqual(([], []), (self.engine.commands, self.sent))

    def test_control_a_later_up_after_a_recreate_starts_the_new_container(self) -> None:
        self.recreate()
        self.sent.clear()
        self.up()
        self.assertEqual(["up"], self.sent)


class OneNameOneEntry(Run):
    def test_a_name_that_an_entry_holds_is_refused(self) -> None:
        for kind in ("container", "volume", "network"):
            with self.subTest(kind=kind):
                name = run_registry.launch_name(self.registry, "synthetic")
                self.registry.add(kind, name)
                with self.assertRaises(ValueError):
                    self.registry.add(kind, name)
                self.assertEqual(1, len(self.registry.entries(kind)))

    def test_a_name_that_an_entry_of_another_label_holds_is_refused(self) -> None:
        self.registry.add("container", WEB, LABEL)
        with self.assertRaises(ValueError):
            self.registry.add("container", WEB)

    def test_a_repeated_suffix_does_not_launch_one_name_twice(self) -> None:
        with mock.patch.object(secrets, "token_hex", return_value="89abcdef"):
            first = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
            admitted_launch.launch(self.registry, self.read, [first], lambda: self.sent.append("first"))
            self.engine.commands.clear()
            with self.assertRaises(ValueError):
                second = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
                admitted_launch.launch(self.registry, self.read, [second], lambda: self.sent.append("second"))
        self.assertEqual((["first"], []), (self.sent, self.engine.commands))

    def test_a_recreate_that_draws_a_suffix_again_sends_nothing(self) -> None:
        self.register()
        self.up(WEB, GENERATED)
        self.sent.clear()
        override = self.root / "recreate.yml"

        def send() -> None:
            self.sent.append("recreate")

        with mock.patch.object(secrets, "token_hex", return_value="89abcdef"):
            admitted_launch.launch_recreate(self.registry, self.read, override, PROJECT, "store", send)
            with self.assertRaises(ValueError):
                admitted_launch.launch_recreate(self.registry, self.read, override, PROJECT, "store", send)
        self.assertEqual(["recreate"], self.sent)

    def test_a_file_that_holds_one_name_twice_is_refused(self) -> None:
        line = {"event": "add", "number": 1, "kind": "container", "name": WEB, "label": LABEL}
        path = self.root / "twice.jsonl"
        path.write_text("".join(json.dumps(item) + "\n" for item in ({"event": "run", "token": RUN}, line, {**line, "number": 2})))
        with self.assertRaises(ValueError):
            run_registry.Registry.load(path)


# Finding 6: the daemon that a launch targets is the record's.


class TargetDaemon(Run):
    def setUp(self) -> None:
        super().setUp()
        for kind, name in (("container", f"{PROJECT}-{SERVICE}-1"), ("network", f"{PROJECT}_default"), ("volume", f"{PROJECT}_scratch")):
            self.registry.add(kind, name, LABEL)
        self.world = World(PROJECT, model_of(PROJECT))
        self.executed: list[compose_model.Built] = []
        self.reads: list[list[str]] = []

    def execute(self, built: compose_model.Built) -> tuple[int, str, str]:
        self.executed.append(built)
        return self.world.answer(list(built.words[1:]))

    def reader(self, words: list[str]) -> tuple[int, str, str]:
        self.reads.append(list(words))
        return self.world.answer(words)

    def targets(self) -> Iterator[tuple[str, compose_model.ComposeTarget]]:
        yield "another socket", compose_model.ComposeTarget(PROJECT, "/synthetic/compose", context=context_on(OTHER))
        yield (
            "no daemon named",
            compose_model.ComposeTarget(PROJECT, "/synthetic/compose", context=run_registry.RunContext(path="/usr/bin:/bin", home="/synthetic")),
        )
        yield "a tcp address", compose_model.ComposeTarget(PROJECT, "/synthetic/compose", context=context_on("tcp://synthetic:2375"))

    def untouched(self) -> None:
        self.assertEqual(([], [], [], []), (self.executed, self.reads, self.sent, self.world.commands))
        self.assertFalse(any(self.registry.cleared(entry) for entry in self.registry.entries()))

    def test_a_typed_up_for_another_daemon_is_refused_before_admission(self) -> None:
        for case, target in self.targets():
            with self.subTest(case=case):
                with self.assertRaises(run_registry.DaemonChanged):
                    admitted_launch.launch_up(self.registry, self.reader, PROJECT, [SERVICE], self.sent.append, target=target, execute=self.execute)
                self.untouched()

    def test_a_typed_one_off_for_another_daemon_is_refused_before_admission(self) -> None:
        for case, target in self.targets():
            with self.subTest(case=case):
                with self.assertRaises(run_registry.DaemonChanged):
                    admitted_launch.launch_one_off(
                        self.registry, self.reader, target, compose_model.OneOff(SERVICE, OWNER), self.sent.append, execute=self.execute
                    )
                self.untouched()

    def test_a_deployed_one_off_for_another_daemon_is_refused_before_admission(self) -> None:
        for kind, name in (("network", f"{PROJECT}_default"), ("volume", f"{PROJECT}_scratch")):
            self.world.hold(kind, name)
        for case, target in self.targets():
            with self.subTest(case=case):
                with self.assertRaises(run_registry.DaemonChanged):
                    admitted_launch.launch_deployed_one_off(
                        self.registry,
                        self.reader,
                        target,
                        compose_model.OneOff(SERVICE, OWNER),
                        self.sent.append,
                        execute=self.execute,
                    )
                self.untouched()

    def test_control_a_typed_up_on_the_record_s_daemon_is_sent(self) -> None:
        target = compose_model.ComposeTarget(PROJECT, "/synthetic/compose", context=context_on(HOST))
        admitted_launch.launch_up(self.registry, self.reader, PROJECT, [SERVICE], self.sent.append, target=target, execute=self.execute)
        self.assertEqual(1, len(self.sent))


class SendDaemon(Run):
    """A launch whose send a runner writes itself: the Docker process that it starts names the record's daemon or does not start."""

    def setUp(self) -> None:
        super().setUp()
        self.ran = self.root / "ran"
        stubs = self.root / "bin"
        stubs.mkdir()
        for name in ("docker", "sudo"):
            stub = stubs / name
            stub.write_text(f'#!/bin/sh\necho "$@" >> {self.ran}\n')
            stub.chmod(0o755)
        self.path = f"{stubs}:/usr/bin:/bin"
        self.stubs = stubs
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", context_on(HOST, path=self.path, home=str(self.root))))
        self.enterContext(mock.patch.dict(os.environ, {"PATH": self.path}))
        self.entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))

    def launch(self, program: str, words: list[str], env: dict[str, str]) -> None:
        admitted_launch.launch(self.registry, self.read, [self.entry], lambda: run_command(program, words, env=env, timeout=30))

    def refused(self, program: str, words: list[str], env: dict[str, str]) -> None:
        with self.assertRaises(run_registry.DaemonChanged):
            self.launch(program, words, env)
        self.assertFalse(self.ran.exists(), "the command was started")

    def test_an_environment_of_another_daemon(self) -> None:
        self.refused("docker", ["run", "synthetic"], {"PATH": self.path, "DOCKER_HOST": OTHER})

    def test_an_environment_that_names_no_daemon(self) -> None:
        self.refused("docker", ["run", "synthetic"], {"PATH": self.path})

    def test_an_environment_with_tls_settings(self) -> None:
        self.refused("docker", ["run", "synthetic"], {"PATH": self.path, "DOCKER_HOST": HOST, "DOCKER_TLS_VERIFY": "1"})

    def test_a_host_option_of_another_daemon(self) -> None:
        for words in (["--host", OTHER, "run", "synthetic"], [f"--host={OTHER}", "run", "synthetic"], ["-H", OTHER, "run"], ["--context", "synthetic", "run"]):
            with self.subTest(words=words):
                self.entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
                self.refused("docker", words, {"PATH": self.path, "DOCKER_HOST": HOST})

    def test_an_absolute_docker_of_another_daemon(self) -> None:
        self.refused(str(self.stubs / "docker"), ["run", "synthetic"], {"PATH": self.path, "DOCKER_HOST": OTHER})

    def test_docker_under_sudo_that_names_another_daemon_or_none(self) -> None:
        for words in (["-n", "docker", "--host", OTHER, "run"], ["-n", "docker", "run"], ["-n", "env", f"DOCKER_HOST={OTHER}", "docker", "run"]):
            with self.subTest(words=words):
                self.entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
                self.refused("sudo", words, {"PATH": self.path, "DOCKER_HOST": HOST})

    def test_control_the_run_s_own_command_starts(self) -> None:
        self.launch("docker", ["run", "synthetic"], run_registry.docker_env())
        self.assertEqual("run synthetic\n", self.ran.read_text())

    def test_control_docker_under_sudo_on_the_run_s_daemon_starts(self) -> None:
        self.launch("sudo", ["-n", "docker", "--host", run_registry.CONTEXT.endpoint(), "run", "synthetic"], run_registry.docker_env())
        self.assertIn(HOST, self.ran.read_text())


# Finding 5: the source scan.


def flagged(source: str) -> list[int]:
    return launch_scan.own_environments(source)


class Scan(unittest.TestCase):
    def test_every_form_of_the_docker_executable_without_the_run_s_environment_is_flagged(self) -> None:
        forms = {
            "an absolute path": "def look():\n    run_command('/usr/local/bin/docker', ['ps'], timeout=5)\n",
            "a relative path": "def look():\n    run_command('bin/docker', ['ps'], timeout=5)\n",
            "a path that the source builds": "def look():\n    run_command(str(BIN / 'docker'), ['ps'], timeout=5)\n",
            "the program that the path search gives": "def look():\n    run_command(shutil.which('docker'), ['ps'], timeout=5)\n",
            "a name that holds the path": "def look():\n    program = '/opt/homebrew/bin/docker'\n    run_command(program, ['ps'], env=own)\n",
            "a name of the module that holds it": "DOCKER = Path('/usr/bin') / 'docker'\ndef look():\n    run_command(str(DOCKER), ['ps'])\n",
            "env before it": "def look():\n    run_command('env', ['docker', 'ps'], timeout=5)\n",
            "env by its path before it": "def look():\n    run_command('/usr/bin/env', ['-i', '/usr/bin/docker', 'ps'])\n",
            "the standalone Compose": "def look():\n    run_command('docker-compose', ['ps'], timeout=5)\n",
            "sudo before an absolute path": "def look():\n    run_command('sudo', ['-n', '/usr/bin/docker', 'ps'], env=run_registry.docker_env())\n",
            "sudo by its path": "def look():\n    run_command('/usr/bin/sudo', ['-n', 'docker', 'ps'], env=run_registry.docker_env())\n",
            "a subprocess by path": "def look():\n    subprocess.run(['/usr/bin/docker', 'ps'])\n",
        }
        for case, source in forms.items():
            with self.subTest(case=case):
                self.assertTrue(flagged(source))

    def test_the_same_forms_with_the_run_s_environment_are_not_flagged(self) -> None:
        forms = {
            "an absolute path": "def look():\n    run_command('/usr/local/bin/docker', ['ps'], env=run_registry.docker_env())\n",
            "env before it": "def look():\n    run_command('env', ['docker', 'ps'], env=run_registry.docker_env())\n",
            "another program of a built path": "def look():\n    run_command(str(BIN / 'python'), ['-V'], timeout=5)\n",
            "another program after env": "def look():\n    run_command('env', ['true'], timeout=5)\n",
        }
        for case, source in forms.items():
            with self.subTest(case=case):
                self.assertEqual([], flagged(source))

    def test_a_daemon_option_that_is_not_the_run_record_s_endpoint_is_flagged(self) -> None:
        options = {
            "another socket": "['--host', 'unix:///synthetic/other.sock', 'ps']",
            "a value of the caller": "['--host', address, 'ps']",
            "the short option": "['-H', address, 'ps']",
            "an attached value": "['--host=unix:///synthetic/other.sock', 'ps']",
            "an attached value that the source builds": "[f'--host={address}', 'ps']",
            "a context": "['--context', 'other', 'ps']",
            "the short context": "['-c', 'other', 'ps']",
            "after another option": "['--log-level', 'error', '--host', address, 'ps']",
            "TLS": "['--tls', 'ps']",
            "TLS verification": "['--tlsverify', 'ps']",
        }
        for case, words in options.items():
            with self.subTest(case=case):
                self.assertTrue(flagged(f"def look(address):\n    run_command('docker', {words}, env=run_registry.docker_env())\n"))
        bound = "def look(address):\n    words = ['--host', address, 'ps']\n    run_command('docker', words, env=run_registry.docker_env())\n"
        self.assertTrue(flagged(bound), "words that a name holds")

    def test_the_run_record_s_endpoint_as_the_option_and_an_option_of_a_subcommand_are_not_flagged(self) -> None:
        options = {
            "the run's endpoint": "['--host', run_registry.CONTEXT.endpoint(), 'ps']",
            "no option": "['ps', '--all']",
            "an option of a subcommand": "['exec', 'synthetic', 'sh', '-c', 'true']",
            "an option of run": "['run', '--rm', '-h', 'synthetic', 'synthetic']",
        }
        for case, words in options.items():
            with self.subTest(case=case):
                self.assertEqual([], flagged(f"def look():\n    run_command('docker', {words}, env=run_registry.docker_env())\n"))

    def test_a_program_that_is_bound_to_sudo_is_flagged(self) -> None:
        start = "    run_command(program, words, env=run_registry.docker_env())\n"
        branch = "def look(python, host):\n    words = ['-m', 'scripts.stack.admission']\n    program = '.venv/bin/python'\n    if host:\n"
        unbound = {
            "a pair": "def look(python):\n    program, words = 'sudo', ['-n', python, '-m', 'scripts.stack.admission']\n" + start,
            "a pair in a branch": branch + "        program, words = 'sudo', ['-n', python, *words]\n" + start,
            "two assignments": "def look(python):\n    program = 'sudo'\n    words = ['-n', python]\n" + start,
            "words that are written in place": "def look(python):\n    program = 'sudo'\n" + start.replace("words", "['-n', python]"),
        }
        for case, source in unbound.items():
            with self.subTest(case=case):
                self.assertTrue(flagged(source))


if __name__ == "__main__":
    unittest.main()
