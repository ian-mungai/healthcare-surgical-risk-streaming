"""Rule M4.2, the run context (the shared part of finding H2): one run resolves its Docker daemon and the closed environment of rule M4.4 once, and every
launch, every cleanup path and every read-back gets exactly that. No cleanup or read-back path resolves an environment or a daemon of its own.

Each case is offline: the launcher is a stub that keeps the environment it was given, so no case needs Docker, a host or AWS. Every value is synthetic.
"""

from __future__ import annotations

import functools
import hashlib
import json
import os
import tempfile
import unittest
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.process import CompletedProcess
from tests.fast import (
    admitted_launch,
    compose_model,
    docker_gate,
    launch_scan,
    proven_gate,
    run_minimal,
    run_registry,
    run_save,
    test_launch_names,
    test_launch_rules,
)
from tests.fast.gate_stand_in import bare, bare_words
from tests.fast.runner_import import import_runner, present
from tests.fast.test_run_registry import Engine
from tests.fast.test_start_guard import ansible_basic

RUN = "a1b2c3"
HOST = "unix:///synthetic/selected.sock"
# The endpoint of Docker's default context on a computer with no daemon variable, and two endpoints of named contexts.
DEFAULT = "unix:///var/run/docker.sock"
DESKTOP = "unix:///synthetic/desktop.sock"
OTHER = "unix:///synthetic/other.sock"


def context_record(folder: Path, name: str, endpoint: str) -> Path:
    """The record of the Docker context ``name`` in the configuration folder ``folder``, as ``docker context create`` writes it."""
    meta = folder / "contexts" / "meta" / hashlib.sha256(name.encode()).hexdigest()
    meta.mkdir(parents=True)
    (meta / "meta.json").write_text(json.dumps({"Name": name, "Endpoints": {"docker": {"Host": endpoint, "SkipTLSVerify": False}}}))
    return meta


CLOSED = {"PATH": "/synthetic/bin", "HOME": "/synthetic/home", "DOCKER_HOST": HOST}
# What a later step, or the shell, can leave in this process's environment after the run resolved its context.
CHANGED = {
    "PATH": "/synthetic/changed/bin",
    "HOME": "/synthetic/changed/home",
    "DOCKER_HOST": "unix:///synthetic/changed.sock",
    "DOCKER_CONTEXT": "synthetic-other",
    "COMPOSE_PROJECT_NAME": "synthetic-other-project",
    "COMPOSE_FILE": "/synthetic/other/compose.yml",
    "SYNTHETIC_AMBIENT": "1",
}


@contextmanager
def resolved() -> Iterator[None]:
    """A run that resolved ``CLOSED`` as its context, and a process environment that changed after it."""
    with ExitStack() as held:
        held.enter_context(mock.patch.dict(os.environ, CLOSED, clear=True))
        context = run_registry.RunContext.resolve()
        held.enter_context(mock.patch.object(run_registry, "CONTEXT", context))
        os.environ.update(CHANGED)
        yield


class Commands:
    """A stub of the project's launcher on a stand-in engine, which keeps the environment of every command."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.sent: list[tuple[list[str], dict[str, str] | None]] = []

    def __call__(self, program: str, words: list[str], *, env: dict[str, str] | None = None, **_: Any) -> CompletedProcess[str]:
        self.sent.append(([program, *words], env))
        return CompletedProcess(words, *self.engine(bare_words(program, words)), "")

    def environments(self) -> list[dict[str, str] | None]:
        return [env for _, env in self.sent]


class Base(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m42_context_")))
        self.enterContext(resolved())
        self.registry = run_registry.Registry(self.root, RUN)
        self.engine = Engine()
        self.commands = Commands(self.engine)

    def launched(self, kind: str, stem: str) -> run_registry.Entry:
        entry = self.registry.add(kind, run_registry.launch_name(self.registry, stem))
        admitted_launch.launch(self.registry, lambda words: (*self.engine(words), ""), [entry], lambda: self.engine.add(kind, entry.name, entry.label))
        return entry


class OneContext(Base):
    def test_the_environment_of_a_docker_command_is_the_resolved_one_and_nothing_of_the_process(self) -> None:
        with resolved():
            self.assertEqual(CLOSED, run_registry.docker_env())

    def test_a_run_adds_only_the_variables_that_it_declares(self) -> None:
        with resolved():
            self.assertEqual({**CLOSED, "SECRETS_DIR": "/synthetic/secrets"}, run_registry.docker_env(declared={"SECRETS_DIR": "/synthetic/secrets"}))
            for name in ("PATH", "HOME", "DOCKER_HOST", "DOCKER_CONTEXT", "COMPOSE_FILE"):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    run_registry.docker_env(declared={name: "synthetic"})

    def test_a_deploys_own_environment_gets_the_resolved_daemon_and_no_other(self) -> None:
        with resolved():
            deploy = run_registry.docker_env({"PATH": "/synthetic/deploy/bin", "DOCKER_CONTEXT": "synthetic-stale", "ANSIBLE_NOCOLOR": "1"})
        self.assertEqual({"PATH": "/synthetic/deploy/bin", "ANSIBLE_NOCOLOR": "1", "DOCKER_HOST": HOST}, deploy)

    def test_the_target_of_a_typed_launch_carries_the_resolved_context(self) -> None:
        with resolved():
            target = compose_model.ComposeTarget(f"synthetic-{RUN}", "/synthetic/compose")
            self.assertEqual(CLOSED, dict(compose_model.up_words(target, ["synthetic"]).environment))
            self.assertEqual(CLOSED, dict(compose_model.model_words(target, "synthetic").environment))
            self.assertEqual(CLOSED, dict(compose_model.services_words(target).environment))

    def test_the_reads_before_a_launch_get_the_resolved_environment(self) -> None:
        with resolved(), mock.patch.object(proven_gate, "run_command", self.commands):
            entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
            admitted_launch.launch(self.registry, run_registry.local_reader(5), [entry], lambda: None)
        self.assertTrue(self.commands.sent)
        self.assertEqual([CLOSED] * len(self.commands.sent), self.commands.environments())

    def test_a_runners_own_reader_gets_the_resolved_environment(self) -> None:
        with resolved():
            run_registry.command_reader(self.commands, 5)(["ps"])
        self.assertEqual([CLOSED], self.commands.environments())

    def test_every_removal_of_the_cleanup_and_every_read_of_it_gets_the_resolved_environment(self) -> None:
        for kind in run_registry.REMOVED_DOCKER_KINDS:
            self.launched(kind, "synthetic")
        with resolved(), mock.patch.object(proven_gate, "run_command", self.commands):
            cleaner = run_registry.Cleaner(self.registry, run_registry.local_docker(5))
            for entry in self.registry.entries():
                cleaner.remove(entry)
        self.assertTrue(any("rm" in words for words, _ in self.commands.sent))
        self.assertEqual([CLOSED] * len(self.commands.sent), self.commands.environments())

    def test_every_read_of_the_read_back_gets_the_resolved_environment(self) -> None:
        self.launched("container", "synthetic")
        self.registry.add("volume", run_registry.launch_name(self.registry, "synthetic-unmigrated"))
        with resolved(), mock.patch.object(proven_gate, "run_command", self.commands):
            run_registry.Cleaner(self.registry, run_registry.local_docker(5)).read_back()
        self.assertTrue(self.commands.sent)
        self.assertEqual([CLOSED] * len(self.commands.sent), self.commands.environments())

    def test_the_finalization_of_a_run_whose_steps_changed_the_environment_cleans_and_reads_back_on_the_resolved_context(self) -> None:
        record = run_minimal.MinimalRecord(feature="synthetic", slug="synthetic", rerun="none", sources=())
        state = run_minimal.MinimalRun(record, self.root / "runs", token=RUN)
        state.start()
        entry = state.registry.add("container", run_registry.launch_name(state.registry, "synthetic"))
        admitted_launch.launch(state.registry, lambda words: (*self.engine(words), ""), [entry], lambda: self.engine.add("container", entry.name, entry.label))

        def cleaner() -> run_registry.Cleaner:
            return run_registry.Cleaner(state.registry, run_registry.local_docker(5))

        with (
            resolved(),
            mock.patch.object(proven_gate, "run_command", self.commands),
            run_save.stop_rule() as controller,
            mock.patch.object(run_minimal, "save", return_value=1),
        ):
            run_minimal.finalize(
                controller, state, lambda steps: run_minimal.remove_registered(steps, cleaner(), ("container",)), lambda: cleaner().read_back(), lambda: False
            )
        self.assertEqual(run_minimal.CLEAN, record.cleanup)
        self.assertTrue(self.commands.sent)
        self.assertEqual([CLOSED] * len(self.commands.sent), self.commands.environments())


class OneDaemonResolved(unittest.TestCase):
    """The daemon is resolved once. With no daemon variable set, the Docker CLI would choose it from its configuration file at every command, and ``docker
    context use`` in another shell would move a run's cleanup to another daemon."""

    def setUp(self) -> None:
        self.home = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m42_home_")))
        (self.home / ".docker").mkdir()
        self.config = self.home / ".docker" / "config.json"

        context_record(self.home / ".docker", "synthetic-desktop", DESKTOP)

    def resolve(self, **variables: str) -> dict[str, str]:
        context = run_registry.RunContext.resolve({"PATH": "/synthetic/bin", "HOME": str(self.home), **variables})
        return dict(context.docker)

    def test_the_current_context_of_the_configuration_is_pinned(self) -> None:
        self.config.write_text(json.dumps({"currentContext": "synthetic-desktop"}))
        self.assertEqual({"DOCKER_HOST": DESKTOP}, self.resolve())

    def test_a_later_change_of_the_configuration_reaches_no_command(self) -> None:
        self.config.write_text(json.dumps({"currentContext": "synthetic-desktop"}))
        context = run_registry.RunContext.resolve({"PATH": "/synthetic/bin", "HOME": str(self.home)})
        context_record(self.home / ".docker", "synthetic-later", OTHER)
        self.config.write_text(json.dumps({"currentContext": "synthetic-later"}))
        with mock.patch.object(run_registry, "CONTEXT", context):
            self.assertEqual(DESKTOP, run_registry.docker_env()["DOCKER_HOST"])

    def test_the_configuration_folder_of_the_run_is_the_one_that_is_read(self) -> None:
        other = self.home / "synthetic-config"
        other.mkdir()
        (other / "config.json").write_text(json.dumps({"currentContext": "synthetic-other"}))
        context_record(other, "synthetic-other", OTHER)
        self.config.write_text(json.dumps({"currentContext": "synthetic-desktop"}))
        self.assertEqual({"DOCKER_CONFIG": str(other), "DOCKER_HOST": OTHER}, self.resolve(DOCKER_CONFIG=str(other)))

    def test_a_daemon_that_a_variable_names_is_taken_as_it_is(self) -> None:
        self.config.write_text(json.dumps({"currentContext": "synthetic-desktop"}))
        self.assertEqual({"DOCKER_HOST": HOST}, self.resolve(DOCKER_HOST=HOST))
        context_record(self.home / ".docker", "synthetic-named", OTHER)
        self.assertEqual({"DOCKER_HOST": OTHER}, self.resolve(DOCKER_CONTEXT="synthetic-named"))

    def test_no_configuration_and_a_configuration_that_selects_no_context_pin_the_default_endpoint(self) -> None:
        self.assertEqual({"DOCKER_HOST": DEFAULT}, self.resolve())
        for text in ("{}", '{"currentContext": ""}', '{"currentContext": "default"}'):
            with self.subTest(text=text):
                self.config.write_text(text)
                self.assertEqual({"DOCKER_HOST": DEFAULT}, self.resolve())


class Daemons:
    """A stub of the project's launcher over one stand-in engine for each endpoint. It picks the daemon of a command as the Docker CLI does: ``--host``, then
    ``DOCKER_HOST``, then ``DOCKER_CONTEXT``, then the context that the configuration selects now, then the default context."""

    def __init__(self, home: Path) -> None:
        self.home = home
        self.engines: dict[str, Engine] = {}
        self.routed: list[str] = []

    def engine(self, endpoint: str) -> Engine:
        return self.engines.setdefault(endpoint, Engine())

    def endpoint(self, env: dict[str, str]) -> str:
        if env.get("DOCKER_HOST"):
            return env["DOCKER_HOST"]
        folder = Path(env.get("DOCKER_CONFIG") or f"{env['HOME']}/.docker")
        config = folder / "config.json"
        name = env.get("DOCKER_CONTEXT") or (json.loads(config.read_text()).get("currentContext") if config.exists() else None)
        if not name or name == "default":
            return DEFAULT
        meta = folder / "contexts" / "meta" / hashlib.sha256(name.encode()).hexdigest() / "meta.json"
        return str(json.loads(meta.read_text())["Endpoints"]["docker"]["Host"])

    def __call__(self, program: str, words: list[str], *, env: dict[str, str] | None = None, **_: Any) -> CompletedProcess[str]:
        named = words[:1] == ["--host"]
        endpoint = words[1] if named else self.endpoint(dict(os.environ) if env is None else env)
        words = words[2:] if named else words
        self.routed.append(endpoint)
        return CompletedProcess(words, *self.engine(endpoint)(list(words)), "")


class Computer(unittest.TestCase):
    """A computer with a home folder of its own, whose Docker configuration a case writes, and one stand-in engine for each endpoint."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m42_daemon_")))
        self.home = self.root / "home"
        self.config = self.home / ".docker"
        self.config.mkdir(parents=True)
        self.daemons = Daemons(self.home)
        self.enterContext(mock.patch.object(proven_gate, "run_command", self.daemons))
        self.start()

    def start(self, **variables: str) -> None:
        """A runner's process starts now, with ``variables`` beside its path and home folder: its context is resolved as the module's import resolves it."""
        environment = {"PATH": "/synthetic/bin", "HOME": str(self.home), **variables}
        with mock.patch.dict(os.environ, environment, clear=True):
            context = run_registry.RunContext.resolve()
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", context))

    def select(self, name: str, endpoint: str) -> None:
        """``docker context use``: the configuration selects the context ``name`` from here on."""
        context_record(self.config, name, endpoint)
        (self.config / "config.json").write_text(json.dumps({"currentContext": name}))

    def launch(self, registry: run_registry.Registry, entry: run_registry.Entry, endpoint: str) -> None:
        engine = self.daemons.engine(endpoint)
        admitted_launch.launch(registry, run_registry.local_reader(5), [entry], lambda: engine.add(entry.kind, entry.name, entry.label))


class TheEndpointOfARun(Computer):
    """Review of round 4, High 1: the daemon of a run is one concrete endpoint, on the default context too, and a run that cannot resolve one launches
    nothing."""

    def test_a_run_on_the_default_context_with_no_configured_context_names_its_endpoint(self) -> None:
        self.assertEqual(DEFAULT, run_registry.docker_env().get("DOCKER_HOST"))

    def test_a_run_on_a_configured_context_names_the_endpoint_of_that_context_and_no_context(self) -> None:
        self.select("synthetic-desktop", DESKTOP)
        self.start()
        self.assertEqual({"PATH": "/synthetic/bin", "HOME": str(self.home), "DOCKER_HOST": DESKTOP}, run_registry.docker_env())

    def test_a_context_that_a_variable_names_is_resolved_to_its_endpoint(self) -> None:
        context_record(self.config, "synthetic-named", OTHER)
        self.start(DOCKER_CONTEXT="synthetic-named")
        self.assertEqual({"PATH": "/synthetic/bin", "HOME": str(self.home), "DOCKER_HOST": OTHER}, run_registry.docker_env())

    def test_the_default_context_by_its_name_is_the_default_endpoint(self) -> None:
        self.start(DOCKER_CONTEXT="default")
        self.assertEqual(DEFAULT, run_registry.docker_env().get("DOCKER_HOST"))

    def test_the_endpoint_is_in_the_registry_before_the_first_docker_name(self) -> None:
        registry = run_registry.Registry(self.root, RUN)
        registry.add("folder", f"/synthetic/scratch_{RUN}")
        registry.add("volume", run_registry.launch_name(registry, "synthetic"))
        registry.add("network", run_registry.launch_name(registry, "synthetic"))
        events = [(line["event"], line.get("kind", line.get("endpoint"))) for line in run_registry.read_lines(registry.path)]
        self.assertEqual([("run", None), ("add", "folder"), ("daemon", DEFAULT), ("add", "volume"), ("add", "network")], events)
        self.assertTrue(registry.whole())

    def unresolvable(self) -> Iterator[str]:
        """Each configuration from which no endpoint can be resolved, set up on the computer in turn."""
        config = self.config / "config.json"
        config.write_text(json.dumps({"currentContext": "synthetic-missing"}))
        yield "the selected context has no record"
        config.write_text("synthetic garbled")
        yield "the configuration cannot be read"
        config.write_text("[]")
        yield "the configuration is no object"
        config.write_text('{"currentContext": 7}')
        yield "the selected context is no name"
        config.write_text('{"currentContext": "--synthetic"}')
        yield "the selected context has the form of an option"
        meta = context_record(self.config, "synthetic-garbled", OTHER)
        config.write_text(json.dumps({"currentContext": "synthetic-garbled"}))
        for text in ("synthetic garbled", "[]", "{}", '{"Endpoints": {"docker": {"Host": ""}}}', '{"Endpoints": {"docker": {"Host": "no scheme"}}}'):
            (meta / "meta.json").write_text(text)
            yield f"the context's record is {text}"
        context_record(self.config, "synthetic-tls", "tcp://synthetic:2376")
        secrets = self.config / "contexts" / "tls" / hashlib.sha256(b"synthetic-tls").hexdigest() / "docker"
        secrets.mkdir(parents=True)
        (secrets / "key.pem").write_text("synthetic")
        config.write_text(json.dumps({"currentContext": "synthetic-tls"}))
        yield "the context's endpoint needs the TLS files of the context"

    def test_an_endpoint_that_cannot_be_resolved_stops_the_run_before_any_launch(self) -> None:
        for number, case in enumerate(self.unresolvable()):
            with self.subTest(case=case):
                self.start()
                folder = self.root / f"run{number}"
                folder.mkdir()
                registry = run_registry.Registry(folder, RUN)
                sent: list[str] = []
                with self.assertRaises(RuntimeError):
                    entry = registry.add("container", run_registry.launch_name(registry, "synthetic"))
                    admitted_launch.launch(registry, run_registry.local_reader(5), [entry], functools.partial(sent.append, "launch"))
                self.assertEqual(([], [], []), (sent, registry.entries(), self.daemons.routed))

    def test_an_endpoint_that_cannot_be_resolved_gives_no_environment_for_a_docker_command_or_a_deploy(self) -> None:
        (self.config / "config.json").write_text(json.dumps({"currentContext": "synthetic-missing"}))
        self.start()
        with self.assertRaises(RuntimeError):
            run_registry.docker_env()
        with self.assertRaises(RuntimeError):
            run_registry.docker_env({"PATH": "/synthetic/deploy/bin"})

    def test_a_run_that_registers_no_docker_name_needs_no_endpoint(self) -> None:
        (self.config / "config.json").write_text(json.dumps({"currentContext": "synthetic-missing"}))
        self.start()
        registry = run_registry.Registry(self.root, RUN)
        registry.add("folder", f"/synthetic/scratch_{RUN}")
        self.assertEqual(["folder"], [entry.kind for entry in registry.entries()])


class TheRecordedDaemon(Computer):
    """Review of round 4, High 1: the cleanup, the read-back and a later teardown act on the daemon that the run recorded, whatever context is selected by
    then."""

    def kept(self) -> run_registry.Entry:
        """A finished run's registry under ``runs`` with one volume that the run launched on the default context's daemon and kept."""
        folder = self.root / "runs" / "20261216T000000Z_synthetic_full_kept"
        folder.mkdir(parents=True)
        registry = run_registry.Registry(folder, RUN)
        entry = registry.add("volume", run_registry.launch_name(registry, "synthetic-kept"))
        self.launch(registry, entry, DEFAULT)
        self.assertIn(("volume", entry.name), self.daemons.engine(DEFAULT).held)
        self.daemons.routed.clear()
        return entry

    def test_the_cleanup_of_a_run_on_the_default_context_stays_on_its_daemon_after_the_context_changes(self) -> None:
        registry = run_registry.Registry(self.root, RUN)
        entry = registry.add("container", run_registry.launch_name(registry, "synthetic"))
        self.launch(registry, entry, DEFAULT)
        self.select("synthetic-other", OTHER)
        cleaner = run_registry.Cleaner(registry, run_registry.local_docker(5))
        removed = cleaner.remove(entry)
        self.assertEqual({}, self.daemons.engine(DEFAULT).held, "the container still runs on the daemon that launched it")
        self.assertTrue(removed)
        self.assertTrue(cleaner.read_back())
        self.assertEqual({DEFAULT}, set(self.daemons.routed))

    def test_a_read_back_after_the_context_changed_is_not_clean_while_the_container_runs(self) -> None:
        registry = run_registry.Registry(self.root, RUN)
        entry = registry.add("container", run_registry.launch_name(registry, "synthetic"))
        self.launch(registry, entry, DEFAULT)
        self.select("synthetic-other", OTHER)
        self.assertFalse(run_registry.Cleaner(registry, run_registry.local_docker(5)).read_back())

    def gated_cleaner(self, registry: run_registry.Registry) -> run_registry.Cleaner:
        """The cleaner of a later teardown, whose Docker is the gate's, as the runners' is: the gate alone goes to a daemon that another run recorded."""
        return run_registry.Cleaner(registry, docker_gate.gate(registry, proven_gate.__name__).apart(5))

    def test_a_later_teardown_after_the_context_changed_removes_from_the_recorded_daemon(self) -> None:
        self.kept()
        self.select("synthetic-other", OTHER)
        self.start()
        registry = run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
        cleaner = self.gated_cleaner(registry)
        cleaner.remove(registry.entries("volume")[0])
        self.assertEqual({}, self.daemons.engine(DEFAULT).held, "the kept volume stays on the daemon that holds it")
        self.assertTrue(cleaner.read_back())
        self.assertEqual({DEFAULT}, set(self.daemons.routed))

    def test_a_later_teardown_with_another_daemon_variable_removes_from_the_recorded_daemon(self) -> None:
        self.kept()
        self.start(DOCKER_HOST=OTHER, DOCKER_TLS_VERIFY="1", DOCKER_CERT_PATH="/synthetic/other/certs")
        registry = run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
        self.assertEqual({"PATH": "/synthetic/bin", "HOME": str(self.home), "DOCKER_HOST": DEFAULT}, dict(registry.context().environment()))
        self.gated_cleaner(registry).remove(registry.entries("volume")[0])
        self.assertEqual({}, self.daemons.engine(DEFAULT).held)
        self.assertEqual({DEFAULT}, set(self.daemons.routed))

    def test_a_later_teardown_needs_no_endpoint_of_its_own(self) -> None:
        self.kept()
        (self.config / "config.json").write_text(json.dumps({"currentContext": "synthetic-missing"}))
        self.start()
        registry = run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
        self.gated_cleaner(registry).remove(registry.entries("volume")[0])
        self.assertEqual({}, self.daemons.engine(DEFAULT).held)

    def test_a_later_teardown_by_an_adapter_that_is_not_the_gate_s_sends_nothing_to_another_daemon(self) -> None:
        entry = self.kept()
        self.start(DOCKER_HOST=OTHER)
        registry = run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
        cleaner = run_registry.Cleaner(registry, run_registry.local_docker(5))
        self.assertFalse(cleaner.remove(registry.entries("volume")[0]))
        self.assertFalse(cleaner.read_back())
        self.assertEqual([], self.daemons.routed)
        self.assertIn(("volume", entry.name), self.daemons.engine(DEFAULT).held)

    def test_a_loaded_registry_is_not_cleaned_or_read_back_on_another_daemon(self) -> None:
        entry = self.kept()
        self.start(DOCKER_HOST=OTHER)
        registry = run_registry.Registry.load(self.root / "runs" / "20261216T000000Z_synthetic_full_kept" / run_registry.REGISTRY_FILE)
        cleaner = run_registry.Cleaner(registry, run_registry.local_docker(5))
        self.assertFalse(cleaner.remove(registry.entries("volume")[0]))
        self.assertFalse(cleaner.read_back())
        self.assertFalse(cleaner.absent(registry.entries("volume")[0]))
        self.assertEqual([], self.daemons.routed)
        self.assertIn(("volume", entry.name), self.daemons.engine(DEFAULT).held)

    def test_a_launch_on_another_daemon_than_the_recorded_one_is_not_sent(self) -> None:
        folder = self.root / "runs" / "20261216T000000Z_synthetic_full_kept"
        folder.mkdir(parents=True)
        run_registry.Registry(folder, RUN).add("volume", f"synthetic-{RUN}-unlaunched")
        self.start(DOCKER_HOST=OTHER)
        registry = run_registry.Registry.load(folder / run_registry.REGISTRY_FILE)
        sent: list[str] = []
        with self.assertRaises(RuntimeError):
            admitted_launch.launch(registry, run_registry.local_reader(5), registry.entries("volume"), lambda: sent.append("launch"))
        self.assertEqual(([], []), (sent, self.daemons.routed))

    def test_a_later_teardown_of_docker_names_with_no_recorded_endpoint_is_refused(self) -> None:
        folder = self.root / "runs" / "20261216T000000Z_synthetic_full_old"
        folder.mkdir(parents=True)
        lines = [
            {"event": "run", "token": RUN},
            {"event": "add", "number": 1, "kind": "volume", "name": f"synthetic-{RUN}", "label": f"surgical-risk.run={RUN}"},
        ]
        (folder / run_registry.REGISTRY_FILE).write_text("".join(json.dumps(line) + "\n" for line in lines))
        with self.assertRaises(LookupError):
            run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
        self.start(DOCKER_HOST=OTHER)
        kept = run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
        self.assertEqual((1, OTHER), (len(kept.entries()), kept.context().endpoint()))

    def test_a_later_teardown_with_no_recorded_endpoint_is_taken_on_the_default_socket_only_when_daemon_variable_names_it(self) -> None:
        folder = self.root / "runs" / "20261216T000000Z_synthetic_full_old"
        folder.mkdir(parents=True)
        lines = [
            {"event": "run", "token": RUN},
            {"event": "add", "number": 1, "kind": "volume", "name": f"synthetic-{RUN}", "label": f"surgical-risk.run={RUN}"},
        ]
        (folder / run_registry.REGISTRY_FILE).write_text("".join(json.dumps(line) + "\n" for line in lines))
        self.start()
        with self.assertRaises(run_registry.DaemonUnknown):
            run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
        self.start(DOCKER_HOST=DEFAULT)
        kept = run_registry.kept_registry(self.root / "runs", "synthetic", RUN)
        self.assertEqual((1, DEFAULT), (len(kept.entries()), kept.context().endpoint()))

    def test_a_later_teardown_of_no_docker_name_needs_no_recorded_endpoint(self) -> None:
        folder = self.root / "runs" / "20261216T000000Z_synthetic_full_cloud"
        folder.mkdir(parents=True)
        run_registry.Registry(folder, RUN).add("folder", f"/synthetic/scratch_{RUN}")
        self.assertEqual(1, len(run_registry.kept_registry(self.root / "runs", "synthetic", RUN).entries()))

    def test_an_endpoint_line_of_another_form_or_a_second_one_refuses_the_file(self) -> None:
        run = {"event": "run", "token": RUN}
        daemon = {"event": "daemon", "endpoint": DEFAULT}
        cases: dict[str, list[Any]] = {
            "no scheme": [run, {"event": "daemon", "endpoint": "synthetic"}],
            "no text": [run, {"event": "daemon", "endpoint": 7}],
            "an option": [run, {"event": "daemon", "endpoint": "--host=unix:///synthetic"}],
            "twice": [run, daemon, {"event": "daemon", "endpoint": OTHER}],
        }
        for case, lines in cases.items():
            with self.subTest(case=case):
                path = self.root / f"{case}.jsonl"
                path.write_text("".join(json.dumps(line) + "\n" for line in lines))
                with self.assertRaises(ValueError):
                    run_registry.Registry.load(path)
        path = self.root / "one.jsonl"
        path.write_text("".join(json.dumps(line) + "\n" for line in (run, daemon)))
        self.assertEqual(run, run_registry.read_lines(path)[0])
        run_registry.Registry.load(path)


@unittest.skipUnless(present("stream_features") and present("stack_replay"), "the untracked runners are not on this machine")
class TheStreamingTeardownAfterAContextChange(Computer):
    """Review of round 4, High 1, as the review found it: ``stream_features --teardown`` in a later process, after the selected context changed."""

    def test_the_kept_volumes_are_removed_from_the_daemon_that_holds_them(self) -> None:
        runner = import_runner("stream_features")
        project = f"p8-stream-{RUN}-0a1b2c3d"
        label = f"{run_registry.COMPOSE_LABEL}={project}"
        folder = self.root / "runs" / "20261216T000000Z_stream_features_full_kept"
        folder.mkdir(parents=True)
        registry = run_registry.Registry(folder, RUN)
        for volume in runner.SNAPSHOT_VOLUMES:
            self.launch(registry, registry.add("volume", f"{project}_{volume}", label), DEFAULT)
        self.select("synthetic-other", OTHER)
        self.start()
        with (
            mock.patch.object(runner, "EVIDENCE_RUNS", self.root / "runs"),
            mock.patch.object(run_minimal, "save", return_value=0) as saved,
            # The runner's commands go through the run's Docker step gate (round 7), whose launcher is the runner's own: the same stand-in daemons.
            mock.patch.object(runner, "run_command", bare(self.daemons)),
        ):
            runner.teardown_kept(project)
        self.assertTrue(saved.called)
        self.assertEqual({}, self.daemons.engine(DEFAULT).held, "the kept volumes stay on the daemon that holds them")
        self.assertNotIn(OTHER, self.daemons.routed)


def outside(source: str) -> list[int]:
    return launch_scan.own_environments(source)


class EnvironmentScan(unittest.TestCase):
    """The source scan: a cleanup or a read-back that builds an environment or resolves a daemon of its own is flagged, wherever in its module the building
    stands."""

    def test_each_form_of_an_environment_of_a_cleanups_own_is_flagged(self) -> None:
        found = {
            "a teardown that copies the process's environment": "def teardown(run):\n    env = dict(os.environ)\n",
            "a read-back that reads one variable": "def read_back():\n    home = os.environ.get('HOME')\n",
            "a read-back that asks getenv": "def read_back():\n    home = os.getenv('HOME')\n",
            "an imported environ": "from os import environ\ndef teardown(run):\n    env = {**environ}\n",
            "a context resolved again": "def teardown(run):\n    context = run_registry.RunContext.resolve()\n",
            "a context made by hand": "def teardown(run):\n    context = compose_model.RunContext(path='/bin', home='/')\n",
            "a daemon named in place": "def teardown(run):\n    words = {'DOCKER_HOST': address}\n",
            "a base of its own for the run's daemon": "def teardown(run):\n    env = run_registry.docker_env(base)\n",
            "the host mode's environment": "def teardown(run):\n    env = host_mode.docker_environment(found)\n",
            "a docker command that inherits": "def remove_it(name):\n    run_command('docker', ['rm', name], timeout=5)\n",
            "a docker command under sudo that inherits": "def remove_it(name):\n    run_command('sudo', ['-n', 'docker', 'rm', name], timeout=5)\n",
            "a docker command under sudo with unpacked words": "def remove_it(*words):\n    run_command('sudo', ['-n', 'docker', *words], timeout=5)\n",
            "a command line that inherits": "def remove_it(args):\n    run_command(args[0], args[1:], timeout=5)\n",
            "a command with an environment that it was handed": "def remove_it(name):\n    run_command('docker', ['rm', name], env=self.env, timeout=5)\n",
            "a command through the stop rule's start": "def remove_it(name):\n    admitted_start(run_command, 'docker', ['rm', name], timeout=5)\n",
            "a subprocess": "def remove_it(name):\n    subprocess.run(['docker', 'rm', name])\n",
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertTrue(outside(source))

    def test_what_a_cleanup_reaches_is_scanned_too(self) -> None:
        found = {
            "a helper that the teardown calls": "def helper():\n    return dict(os.environ)\ndef teardown(run):\n    helper()\n",
            "a method that the teardown calls on another object": (
                "class Target:\n    def send(self, args):\n        run_command(args[0], args[1:], env=self.env)\n"
                "def teardown(stack):\n    stack.send(['docker', 'ps'])\n"
            ),
            "the teardown of a minimal run by another name": (
                "def ending(steps):\n    return os.environ['HOME']\ndef main():\n    return run_minimal.minimal_run(run, steps, ending, check)\n"
            ),
            "the read-back of a minimal run by another name": (
                "def checked():\n    return os.environ['HOME']\ndef main():\n    return minimal_run(run, steps, ending, read_back=checked)\n"
            ),
            "the adapter of a cleaner": (
                "def adapter(words):\n    return run_command('docker', words)\ndef make(registry):\n    return Cleaner(registry, adapter)\n"
            ),
            "an object that a cleaner reaches": (
                "class Marks:\n    def held(self, name):\n        return os.environ.get(name)\n"
                "def make(registry, docker):\n    return run_registry.Cleaner(registry, docker, objects=Marks())\n"
            ),
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertTrue(outside(source))

    def test_a_docker_command_of_an_adapter_is_flagged_wherever_it_stands(self) -> None:
        found = {
            "an adapter that a factory gives back": (
                "def local_docker(timeout):\n    def call(words):\n        return run_command('docker', words, timeout=timeout)\n    return TwoStreams(call)\n"
            ),
            "a method that a runner's steps call": "class Stack:\n    def look(self):\n        return run_command('docker', ['ps'], env=self.env)\n",
            "a command of the module itself": "run_command('docker', ['ps'])\n",
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertTrue(outside(source))

    def test_each_command_that_starts_a_program_that_starts_docker_is_flagged(self) -> None:
        found = {
            "a group target of make": (
                "class Groups:\n    def make(self, action, group):\n        return run_command('make', ['-C', ROOT, f'group-{action}', group], timeout=5)\n"
            ),
            "a group target of make by name": "def stop():\n    run_command('make', ['group-down'], env=os.environ)\n",
            "the group commands of this Python": (
                "def cli(action):\n    words = ['-m', 'scripts.stack.groups', action]\n    return run_command('.venv/bin/python', words, cwd=ROOT)\n"
            ),
            "the admission command": "def judge():\n    return run_command(str(PYTHON), ['-m', 'scripts.stack.admission', 'batch'], cwd=ROOT)\n",
            "the capacity sampler": "def sample():\n    return run_command(str(PYTHON), ['-B', '-m', 'scripts.stack.capacity_sampler'], cwd=ROOT)\n",
            "a shell": "def sample(command):\n    return run_command('/bin/sh', ['-c', command], cwd=ROOT)\n",
            "a playbook": "def deploy(book):\n    return run_command('ansible-playbook', [book], cwd=ROOT)\n",
            "a playbook by its path in a subprocess": "def deploy(book):\n    return subprocess.run(['.venv/bin/ansible-playbook', book])\n",
            "a playbook by a path that the source builds": "def deploy(book):\n    return run_command(str(ROOT / 'bin' / 'ansible-playbook'), [book])\n",
            "an environment that only extends one of the runner's own": (
                "class Groups:\n    def environment(self):\n        return {**self.base, 'A': 'b'}\n"
                "    def make(self):\n        return run_command('make', ['group-up'], env=self.environment())\n"
            ),
            "the run's environment with another daemon after it": (
                "def stop():\n    run_command('make', ['group-down'], env={**run_registry.docker_env(), 'DOCKER_HOST': address})\n"
            ),
            "a name that one of its assignments gives another environment": (
                "def stop(own):\n    env = run_registry.docker_env()\n    if own:\n        env = own\n    run_command('make', ['group-down'], env=env)\n"
            ),
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertTrue(outside(source))

    def test_a_docker_command_under_sudo_that_does_not_name_the_daemon_to_docker_is_flagged(self) -> None:
        found = {
            "the run's environment, which sudo drops": "def look():\n    run_command('sudo', ['-n', 'docker', 'ps'], env=run_registry.docker_env())\n",
            "unpacked words": "def look(*w):\n    run_command('sudo', ['-n', 'docker', *w], env=run_registry.docker_env())\n",
            "a daemon of its own": "def look(a):\n    run_command('sudo', ['-n', 'docker', '--host', a, 'ps'], env=run_registry.docker_env())\n",
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertTrue(outside(source))

    def test_a_command_on_the_runs_daemon_and_a_command_that_starts_no_docker_are_not_flagged(self) -> None:
        passed = {
            "a group target with the run's environment from a method": (
                "class Groups:\n    def environment(self, more):\n        return {**run_registry.docker_env(declared=more), 'COMPOSE_PROJECT_NAME': self.p}\n"
                "    def make(self):\n        return run_command('make', ['group-down'], env=self.environment({}))\n"
            ),
            "a shell with the run's environment": "def sample(c):\n    return run_command('/bin/sh', ['-c', c], env=run_registry.docker_env())\n",
            "a name that holds the run's environment": "def go(c):\n    env = run_registry.docker_env()\n    return run_command('sh', ['-c', c], env=env)\n",
            "another target of make": "def lint():\n    return run_command('make', ['lint'], cwd=ROOT)\n",
            "another module of this Python": "def check():\n    return run_command('.venv/bin/python', ['-m', 'unittest'], cwd=ROOT)\n",
        }
        for case, source in passed.items():
            with self.subTest(case=case):
                self.assertEqual([], outside(source))

    def test_the_shared_cleaners_adapter_without_its_environment_is_flagged(self) -> None:
        source = Path(run_registry.__file__).read_text()
        held = 'proven_gate.launch(["docker", *words], timeout=timeout, env=docker_env())'
        self.assertEqual(1, source.count(held))
        self.assertEqual([], outside(source))
        edited = source.replace(held, 'proven_gate.launch(["docker", *words], timeout=timeout)')
        self.assertEqual([edited[: edited.index('proven_gate.launch(["docker", *words], timeout=timeout)')].count("\n") + 1], outside(edited))

    def test_the_run_context_and_what_no_cleanup_reaches_are_not_flagged(self) -> None:
        passed = {
            "the run's environment": "def remove_it(name):\n    run_command('docker', ['rm', name], env=run_registry.docker_env(), timeout=5)\n",
            "the run's environment with declared variables": (
                "def remove_it(args, env):\n    run_command(args[0], args[1:], env=run_registry.docker_env(declared=env))\n"
            ),
            "a command through the stop rule's start": (
                "def remove_it(n):\n    admitted_start(run_command, 'docker', ['rm', n], env=run_registry.docker_env())\n"
            ),
            "another program": "def remove_it(line):\n    run_command('ssh', [line], timeout=5)\n",
            "a built command of the helper": "def remove_it(built):\n    run_command(built.words[0], built.words[1:], env=dict(built.environment))\n",
            "a deploy that no cleanup reaches": (
                "def deploy(base):\n    return run_registry.docker_env({**os.environ, **base})\ndef teardown(run):\n    return True\n"
            ),
            "a type that a cleanup only names": "def deploy():\n    return os.environ['HOME']\ndef teardown(run: deploy) -> deploy:\n    return True\n",
        }
        for case, source in passed.items():
            with self.subTest(case=case):
                self.assertEqual([], outside(source))


class SourceGate(unittest.TestCase):
    def test_no_cleanup_or_read_back_of_the_shared_modules_builds_its_own_environment(self) -> None:
        folder = Path(run_registry.__file__).parent
        found = {}
        for name in ("admitted_launch", "local_secrets", "run_minimal", "run_registry", "slot_teardown"):
            lines = launch_scan.own_environments((folder / f"{name}.py").read_text())
            if lines:
                found[name] = lines
        self.assertEqual({}, found)

    def test_no_cleanup_or_read_back_of_a_runner_on_the_one_launch_path_builds_its_own_environment(self) -> None:
        found = {}
        for path in sorted(test_launch_names.E2E.glob("*.py")):
            # A runner on the Docker step gate has the one scan of rule G5 (``test_docker_gate.G5Sources``), which replaces this one for it.
            if path.stem in test_launch_names.NOT_MIGRATED or path.stem in test_launch_rules.NO_RUN or path.stem in launch_scan.GATE_RUNNERS:
                continue
            text = path.read_text()
            lines = [
                line
                for line in launch_scan.own_environments(text)
                if (path.stem, test_launch_names.flagged_text(text.splitlines(), line)) not in test_launch_names.OWN_ENVIRONMENTS
            ]
            if lines:
                found[path.stem] = lines
        self.assertEqual({}, found, "a cleanup or a read-back that builds an environment or resolves a daemon of its own")

    def test_each_listed_environment_of_a_present_runner_is_still_flagged(self) -> None:
        flagged = set()
        for path in sorted(test_launch_names.E2E.glob("*.py")):
            text = path.read_text()
            flagged |= {(path.stem, test_launch_names.flagged_text(text.splitlines(), line)) for line in launch_scan.own_environments(text)}
        present = {path.stem for path in test_launch_names.E2E.glob("*.py")}
        self.assertEqual(
            [], [key for key in test_launch_names.OWN_ENVIRONMENTS if key[0] in present and key not in flagged], "a listed line is no longer flagged"
        )
        self.assertEqual([], [key for key in test_launch_names.OWN_ENVIRONMENTS if key[0] in launch_scan.GATE_RUNNERS], "a runner on the gate is listed")


class PlatformRunners(Base):
    """The phase 2 runners whose commands built an environment of their own take the run context."""

    def test_every_command_of_the_replay_stack_gets_the_resolved_environment_and_its_own_declared_variables(self) -> None:
        replay = import_runner("stack_replay")
        with resolved(), mock.patch.object(replay, "run_command", self.commands):
            record = run_minimal.MinimalRecord(feature="synthetic", slug="synthetic", rerun="none", sources=())
            stack = replay.Stack(record, self.registry, "synthetic-image", self.root / "landed", self.root / "work" / "run")
            stack.docker("ps")
            stack.engine_apart(["ps"])
        declared = {
            "REGISTRY_PORT": str(replay.REGISTRY_PORT),
            "REPLAY_IMAGE": "synthetic-image",
            "RUN_DIR": str(self.root / "work" / "run"),
            "LANDED_DIR": str(self.root / "landed"),
        }
        self.assertEqual([{**CLOSED, **declared}] * 2, self.commands.environments())

    def test_a_command_of_the_dagster_runs_local_target_gets_the_resolved_environment_and_its_declared_variables_only(self) -> None:
        dagster = import_runner("stack_dagster")
        local = dagster.Local(self.root / "compose", self.root / "secrets", f"synthetic-{RUN}", self.registry)
        with resolved(), run_save.stop_rule(), mock.patch.object(dagster, "run_command", self.commands):
            local.run(["docker", "ps"], timeout=5)
            local.run(["docker", "ps"], timeout=5, env={"SECRETS_DIR": "/synthetic/wrong"})
        self.assertEqual([CLOSED, {**CLOSED, "SECRETS_DIR": "/synthetic/wrong"}], self.commands.environments())

    def test_the_host_streaming_runs_cleanup_and_stack_commands_get_the_resolved_environment(self) -> None:
        host = import_runner("stream_host")
        # The listing loads the deploy's own module, and with it Ansible, which makes its folder under the home of its first import.
        ansible_basic()
        stack = host.HostStack.__new__(host.HostStack)
        stack.registry = self.registry
        with resolved(), mock.patch.object(host, "run_command", self.commands), mock.patch.object(host, "broker_command", lambda *words: list(words)):
            host.host_docker(self.registry, 5)(["ps"])
            stack.docker("ps")
            host.broker_topics(self.registry)
            host.BrokerTopics(self.registry).delete(f"replay_events_{host.TOPIC_TAG}_{RUN}_synthetic")
        self.assertTrue(self.commands.sent)
        self.assertEqual([CLOSED] * len(self.commands.sent), self.commands.environments())


# The daemon that Docker takes from the privileged user's own configuration, which is not the run's.
PRIVILEGED = "unix:///synthetic/privileged.sock"


class Sudo:
    """A stand-in of the launcher with sudo's default environment reset: what sudo starts gets none of the caller's variables, only those that sudo's own
    assignments or an ``env`` command name after it, and Docker with no ``--host`` and no daemon variable takes the privileged user's daemon. It keeps the
    daemon of every command."""

    def __init__(self) -> None:
        self.daemons: list[str] = []

    def __call__(self, program: str, words: Any, *, env: dict[str, str] | None = None, **_: Any) -> CompletedProcess[str]:
        rest = list(words)
        reached = dict(env or {})
        if program == "sudo":
            reached = {}
            if rest.pop(0) != "-n":
                raise AssertionError("a command under sudo can ask for a password")
            if rest[0] == "env":
                rest.pop(0)
            while "=" in rest[0]:
                name, _, value = rest.pop(0).partition("=")
                reached[name] = value
            program = rest.pop(0)
        named = rest[1] if program == "docker" and rest[:1] == ["--host"] else reached.get("DOCKER_HOST", PRIVILEGED)
        self.daemons.append(named)
        return CompletedProcess(rest, 0, "", "")


class TheDaemonUnderSudo(Base):
    """Review of round 4, Medium 5: sudo resets the environment, so a command under it names the run's daemon in its own words."""

    def setUp(self) -> None:
        super().setUp()
        self.sudo = Sudo()
        self.enterContext(resolved())

    @unittest.skipUnless(present("stream_host"), "the runner is not on this computer")
    def test_every_docker_command_of_the_host_streaming_run_reaches_the_runs_daemon(self) -> None:
        host = import_runner("stream_host")
        ansible_basic()
        stack = host.HostStack.__new__(host.HostStack)
        stack.registry = self.registry
        sampler = host.Sampler(lambda: {}, lambda: {}, {"kafka": "a" * 64}, stack.docker)
        paths = {
            "the cleaner's Docker": lambda: host.host_docker(self.registry, 5)(["ps"]),
            "a command of the stack": lambda: stack.docker("ps"),
            "the listing of the broker's topics": lambda: host.broker_topics(self.registry),
            "the deletion of a topic of the run": lambda: host.BrokerTopics(self.registry).delete(f"replay_events_{host.TOPIC_TAG}_{RUN}_synthetic"),
            "the sampler's read of usage": sampler.usage,
        }
        with mock.patch.object(host, "run_command", self.sudo), mock.patch.object(host, "broker_command", lambda *words: list(words)):
            for case, path in paths.items():
                with self.subTest(path=case):
                    self.sudo.daemons.clear()
                    path()
                    self.assertEqual([HOST], self.sudo.daemons)

    @unittest.skipUnless(present("deployed_faults"), "the runner is not on this computer")
    def test_the_identity_read_of_the_broker_fault_reaches_the_resolved_daemon_and_leaves_the_report_of_the_later_run_alone(self) -> None:
        """The preview and the confirmation read the deployed broker before any run exists, so that read has a run record of its own."""
        faults = import_runner("deployed_faults")
        with mock.patch.object(faults, "run_command", self.sudo):
            self.assertEqual((True, None), faults.read_identity(faults.KAFKA))
        self.assertEqual([HOST], self.sudo.daemons)
        self.assertEqual([], docker_gate.RUNNING, "the read is no run of this process, so no later run's report holds anything of it")

    @unittest.skipUnless(present("stream_host"), "the runner is not on this computer")
    def test_a_later_change_of_the_process_environment_moves_no_command_under_sudo(self) -> None:
        host = import_runner("stream_host")
        with mock.patch.object(host, "run_command", self.sudo):
            os.environ["DOCKER_HOST"] = OTHER
            host.host_docker(self.registry, 5)(["ps"])
        self.assertEqual([HOST], self.sudo.daemons)

    @unittest.skipUnless(present("stack_admission"), "the runner is not on this computer")
    def test_the_admission_command_of_the_host_run_reads_the_runs_daemon(self) -> None:
        runner = import_runner("stack_admission")
        run = runner.Run(mock.MagicMock(), self.root, self.registry, host=True)
        with mock.patch.object(runner, "run_command", self.sudo):
            run.command("synthetic", self.root / "limits.yml")
        self.assertEqual([HOST], self.sudo.daemons)


if __name__ == "__main__":
    unittest.main()
