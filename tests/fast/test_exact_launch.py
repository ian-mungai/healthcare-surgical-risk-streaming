"""Rule M4.4 (owner, Dec 9 2026, "B"): the shared helper builds one frozen command (the program and every word) and one closed environment for each launch; the
guard accepts a send only when its program, words and environment equal them; admission reads Compose's model with the same environment; and the model is read
only inside the counted launch, after the seal check.

Each case is offline: Docker is a stub program on a path of the case, a Compose read is a stand-in, and every value is synthetic. The cases that start a process
start it for real, so the guard is tested at the process start itself. The wrapper words, the variable names and the file names below are written here by hand,
not read from the code under test.
"""

from __future__ import annotations

import os
import stat
import subprocess
import tempfile
import unittest
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from tests.fast import admitted_launch, compose_model, docker_gate, launch_scan, run_registry
from tests.fast.test_typed_one_off import RUN, SERVICE, Case, World, declared_services, model_of

PROJECT = "synthetic_deployed"
STUB = '#!/bin/sh\n{ echo "ARGS $*"; env | sort; } >> "$STUB_LOG"\nexit 0\n'


class Exact(Case):
    """A launch in a folder of the case, on a stub ``docker`` that records its words and its whole environment."""

    def setUp(self) -> None:
        super().setUp()
        self.folder = self.root / "compose"
        self.folder.mkdir()
        self.stubs = self.root / "bin"
        self.stubs.mkdir()
        self.log = self.root / "stub.log"
        stub = self.stubs / "docker"
        stub.write_text(STUB)
        stub.chmod(stub.stat().st_mode | stat.S_IXUSR)
        self.context = compose_model.RunContext(
            path=f"{self.stubs}:/usr/bin:/bin",
            home=str(self.root),
            docker=(("DOCKER_HOST", "unix:///synthetic/run.sock"),),
            declared=(("STUB_LOG", str(self.log)), ("SYNTHETIC_LIMIT", "1g")),
        )
        # The run's one context, which the target takes: the gate starts a typed command only with the run record's own environment (F5 of round 7).
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", self.context))
        # The two synthetic variables of the stub are in no runner's table (``docker_gate.DECLARED``), so the cases add them.
        self.enterContext(mock.patch.object(docker_gate, "DECLARED", docker_gate.DECLARED | {"STUB_LOG", "SYNTHETIC_LIMIT"}))
        self.world = World(PROJECT, model_of(PROJECT))
        for kind, name in (("network", f"{PROJECT}_default"), ("volume", f"{PROJECT}_scratch")):
            self.world.hold(kind, name)

    def target(self, project: str = PROJECT, **changes: Any) -> compose_model.ComposeTarget:
        base = compose_model.ComposeTarget(project, str(self.folder), env_files=("host.env", "limits.env"), profiles=("batch_synthetic",), context=self.context)
        return replace(base, **changes)

    def deployed(self, send: Callable[[compose_model.Built], Any], *, target: compose_model.ComposeTarget | None = None) -> Any:
        return admitted_launch.launch_deployed_one_off(
            self.registry, self.reader(self.world), target or self.target(), self.job(), send, execute=self.execute()
        )

    def owned(self, send: Callable[[compose_model.Built], Any]) -> tuple[compose_model.Built, Any]:
        """A one-off of a project of the run, as the helper built it, and the reply of ``send``: the gate starts no command of a project that the run record
        does not hold."""
        project = run_registry.launch_name(self.registry, "synthetic-owned")
        run_registry.register_compose(self.registry, project, (), ["scratch"])
        world, target = World(project, model_of(project)), self.target(project)
        reply = admitted_launch.launch_one_off(self.registry, self.reader(world), target, self.job(), send, execute=self.execute(world))
        return compose_model.one_off_words(target, self.job()), reply

    def stub_ran(self) -> str:
        return self.log.read_text() if self.log.exists() else ""

    def start(self, argv: list[str], env: dict[str, str] | None) -> int:
        """Start ``argv`` as a real process with ``env`` and wait for it (the stub writes to ``STUB_LOG`` from its own environment)."""
        return subprocess.run(argv, env=env, check=False, timeout=30).returncode  # noqa: S603


class Building(Exact):
    def test_the_environment_holds_only_the_run_context_s_variables(self) -> None:
        built = compose_model.one_off_words(self.target(), self.job())
        self.assertEqual(
            (
                ("DOCKER_HOST", "unix:///synthetic/run.sock"),
                ("HOME", str(self.root)),
                ("PATH", f"{self.stubs}:/usr/bin:/bin"),
                ("STUB_LOG", str(self.log)),
                ("SYNTHETIC_LIMIT", "1g"),
            ),
            built.environment,
        )
        self.assertIsInstance(built.words, tuple)
        with self.assertRaises(AttributeError):
            built.words = ()  # type: ignore[misc]

    def test_inherited_compose_and_docker_variables_never_reach_the_context(self) -> None:
        """Plants: an inherited COMPOSE_PROFILES, an inherited COMPOSE_ENV_FILES, and the other Compose and Docker variables of the process."""
        inherited = {
            "COMPOSE_PROFILES": "extra",
            "COMPOSE_ENV_FILES": "/synthetic/other.env",
            "COMPOSE_FILE": "/synthetic/other.yml",
            "COMPOSE_REMOVE_ORPHANS": "true",
            "COMPOSE_PROJECT_NAME": "synthetic_other",
            "DOCKER_CONTEXT": "synthetic_other",
            "DOCKER_CLI_HINTS": "false",
            "SYNTHETIC_STRAY": "1",
        }
        resolved = run_registry.RunContext.resolve({"PATH": "/synthetic/bin", "HOME": "/synthetic/home"})
        with mock.patch.object(run_registry, "CONTEXT", resolved), mock.patch.dict(os.environ, inherited):
            current = compose_model.ComposeTarget("synthetic", "/synthetic/compose").context
        # The daemon is the endpoint that the run resolved, here the default one, and nothing of the process.
        environment = dict(current.environment())
        self.assertEqual({"PATH": "/synthetic/bin", "HOME": "/synthetic/home", "DOCKER_HOST": "unix:///var/run/docker.sock"}, environment)
        self.assertFalse(set(environment) & set(inherited))

    def test_a_declared_variable_is_no_compose_docker_or_path_variable(self) -> None:
        for name in ("COMPOSE_PROFILES", "DOCKER_HOST", "PATH", "HOME", "--x", "A=b", "lower case"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                compose_model.RunContext(path="/bin", home="/var/empty", declared=((name, "1"),))
        with self.assertRaises(ValueError):
            compose_model.RunContext(path="/bin", home="/var/empty", declared=(("A", "1"), ("A", "2")))

    def test_the_model_read_and_the_send_pass_one_argument_list_head_and_one_environment(self) -> None:
        target = self.target()
        send = compose_model.one_off_words(target, self.job())
        model = compose_model.model_words(target, SERVICE)
        head = compose_model.compose_words(target)
        self.assertEqual(("docker", *head), send.words[: len(head) + 1])
        self.assertEqual(("docker", *head), model.words[: len(head) + 1])
        self.assertEqual(send.environment, model.environment)
        self.assertEqual(send.environment, compose_model.services_words(target).environment)
        self.assertEqual(send.environment, compose_model.up_words(target, (SERVICE,)).environment)

    def test_an_up_is_built_from_typed_values_too(self) -> None:
        built = compose_model.up_words(self.target(), ("b", "a"))
        head = compose_model.compose_words(self.target())
        self.assertEqual(("docker", *head, "up", "--detach", "a", "b"), built.words)
        with self.assertRaises(ValueError):
            compose_model.up_words(self.target(), ("--remove-orphans",))
        with self.assertRaises(ValueError):
            compose_model.up_words(self.target(), ())


class Executing(Exact):
    def test_the_helper_starts_exactly_the_built_command_with_exactly_the_built_environment(self) -> None:
        """Plants: an inherited COMPOSE_PROFILES and an inherited COMPOSE_ENV_FILES in the process that sends."""
        with mock.patch.dict(os.environ, {"COMPOSE_PROFILES": "extra", "COMPOSE_ENV_FILES": "/synthetic/other.env"}):
            built, reply = self.owned(lambda built: compose_model.execute(built, 30))
        self.assertEqual((0, "", ""), reply)
        text = self.stub_ran()
        # The daemon option is the Docker step gate's own (rule G1, ``docker_gate.Gate.built``): the record's endpoint before the built words.
        self.assertIn(f"ARGS --host unix:///synthetic/run.sock {' '.join(built.words[1:])}\n", text)
        self.assertNotIn("COMPOSE_", text)
        self.assertIn("DOCKER_HOST=unix:///synthetic/run.sock\n", text)
        self.assertIn("SYNTHETIC_LIMIT=1g\n", text)


class Guard(Exact):
    """The guard at the process start: only the helper's own commands start inside a launch that holds them."""

    def setUp(self) -> None:
        super().setUp()
        self.env_of_run = dict(self.context.environment())

    def refused(self, make: Callable[[compose_model.Built], tuple[list[str], dict[str, str] | None]]) -> None:
        def send(built: compose_model.Built) -> Any:
            argv, env = make(built)
            return self.start(argv, env)

        with self.assertRaises(admitted_launch.CommandChanged):
            self.deployed(send)
        self.assertEqual("", self.stub_ran())

    def test_the_exact_command_with_the_exact_environment_starts(self) -> None:
        self.assertEqual((0, "", ""), self.owned(lambda built: compose_model.execute(built, 30))[1])
        self.assertIn("ARGS --host unix:///synthetic/run.sock compose --project-directory", self.stub_ran())

    def test_the_gate_starts_no_one_off_of_a_project_that_the_run_record_does_not_hold(self) -> None:
        with self.assertRaises(docker_gate.GateRefused) as raised:
            self.deployed(lambda built: compose_model.execute(built, 30))
        self.assertEqual(docker_gate.PROJECT_REFUSED, str(raised.exception))
        self.assertEqual("", self.stub_ran())

    def test_an_environment_with_one_more_variable_is_not_the_built_environment(self) -> None:
        self.refused(lambda built: ([str(self.stubs / "docker"), *built.words[1:]], {**dict(built.environment), "SYNTHETIC_EXTRA": "1"}))

    def test_a_wrapper_word_in_front_is_refused(self) -> None:
        for wrapper in ("env", "sh -c", "sudo", "timeout 5", "nice", "nohup", "command", "exec", "/usr/bin/env"):
            with self.subTest(wrapper=wrapper):
                self.refused(lambda built, wrapper=wrapper: ([*wrapper.split(), "docker", *built.words[1:]], dict(built.environment)))  # type: ignore[misc]

    def test_a_shell_text_that_holds_the_built_words_is_refused(self) -> None:
        self.refused(lambda built: (["sh", "-c", " ".join(built.words) + " && true"], dict(built.environment)))
        self.refused(lambda built: (["ssh", "synthetic-host", "COMPOSE_FILE=/evil.yml " + " ".join(built.words)], dict(built.environment)))

    def test_an_extra_compose_word_is_refused(self) -> None:
        self.refused(lambda built: ([*built.words, "--remove-orphans"], dict(built.environment)))
        self.refused(lambda built: ([built.words[0], "--debug", *built.words[1:]], dict(built.environment)))
        self.refused(lambda built: ([built.words[0], "--context", "synthetic_other", *built.words[1:]], dict(built.environment)))
        self.refused(lambda built: ([*built.words[:-1], "--extra", built.words[-1]], dict(built.environment)))

    def test_a_send_that_differs_from_the_built_list_by_one_word_is_refused(self) -> None:
        for index in range(1, len(compose_model.one_off_words(self.target(), self.job()).words)):

            def make(built: compose_model.Built, index: int = index) -> tuple[list[str], dict[str, str]]:
                words = list(built.words)
                words[index] = words[index] + "x"
                return words, dict(built.environment)

            with self.subTest(word=index):
                self.refused(make)

    def test_docker_compose_and_whitespace_and_case_variants_are_refused(self) -> None:
        for program in ("docker-compose", "docker ", " docker", "docker\t", "Docker", "DOCKER"):
            with self.subTest(program=program):
                self.refused(lambda built, program=program: ([program, *built.words[1:]], dict(built.environment)))  # type: ignore[misc]
        self.refused(lambda built: (["docker-compose", *[word for word in built.words[2:]]], dict(built.environment)))
        self.refused(lambda built: (["docker", "compose" + " ", *built.words[2:]], dict(built.environment)))
        self.refused(lambda built: (["docker", "Compose", *built.words[2:]], dict(built.environment)))
        self.refused(lambda built: (["docker", "compose\t--debug", *built.words[2:]], dict(built.environment)))

    def test_another_environment_is_refused(self) -> None:
        self.refused(lambda built: (list(built.words), {**dict(built.environment), "COMPOSE_PROFILES": "extra"}))
        self.refused(lambda built: (list(built.words), {**dict(built.environment), "COMPOSE_ENV_FILES": "/evil.env"}))
        self.refused(lambda built: (list(built.words), {**dict(built.environment), "COMPOSE_FILE": "/evil.yml"}))
        self.refused(lambda built: (list(built.words), {**dict(built.environment), "DOCKER_HOST": "unix:///other.sock"}))
        self.refused(lambda built: (list(built.words), {k: v for k, v in dict(built.environment).items() if k != "SYNTHETIC_LIMIT"}))
        self.refused(lambda built: (list(built.words), None))

    def test_a_process_with_a_shell_or_another_program_than_its_first_word_is_refused(self) -> None:
        def send(built: compose_model.Built) -> Any:
            return subprocess.run(list(built.words), env=dict(built.environment), shell=False, executable="/bin/sh", check=False).returncode  # noqa: S603

        with self.assertRaises(admitted_launch.CommandChanged):
            self.deployed(send)
        self.assertEqual("", self.stub_ran())

    def test_the_guard_holds_for_an_up_and_a_one_off_of_the_own_project(self) -> None:
        project = run_registry.launch_name(self.registry, "synthetic-owned")
        run_registry.register_compose(self.registry, project, (), ["scratch"])
        world = World(project, model_of(project))

        def send(built: compose_model.Built) -> Any:
            return self.start([*built.words, "--remove-orphans"], dict(built.environment))

        with self.assertRaises(admitted_launch.CommandChanged):
            admitted_launch.launch_one_off(self.registry, self.reader(world), self.target(project), self.job(), send, execute=self.execute(world))
        registry = run_registry.Registry(Path(tempfile.mkdtemp(dir=self.root)), RUN)
        up_project = run_registry.launch_name(registry, "synthetic-up")
        run_registry.register_compose(registry, up_project, ("main",), ["scratch"], files=declared_services(self.root, "main"))
        up_world = World(up_project, model_of(up_project))
        up_world.model["services"] = {"main": {}}
        up_world.all_services = ["main"]
        with self.assertRaises(admitted_launch.CommandChanged):
            admitted_launch.launch_up(
                registry, self.reader(up_world), up_project, ("main",), send, target=self.target(up_project), execute=self.execute(up_world)
            )
        self.assertEqual("", self.stub_ran())

    def test_the_reads_of_the_launch_are_not_blocked_and_a_compose_command_that_is_no_read_of_the_helper_is_refused(self) -> None:
        """A plain Docker read (the Spark slot's listing) starts through the Docker step gate; the same read started by the caller itself does not (rule G1:
        moved from a start of the caller's own to the gate's), and a model read that the helper did not build does not."""

        def through_stub(program: str, arguments: list[str], *, env: dict[str, str], timeout: float, **_: Any) -> Any:
            self.assertEqual("docker", program)
            return subprocess.CompletedProcess(arguments, self.start([str(self.stubs / "docker"), *arguments], env), "", "")

        def send(built: compose_model.Built) -> Any:
            # A run that has its Docker step gate starts no Docker process of its own (``Launch.gated``): the gate comes first.
            gate = docker_gate.gate(self.registry, compose_model.__name__)
            with self.assertRaises(admitted_launch.NotGated):
                self.start([str(self.stubs / "docker"), "container", "ls", "--all", "--no-trunc"], dict(self.env_of_run))
            with mock.patch.object(compose_model, "run_command", through_stub):
                listing = gate.docker("container", "ls", "--all", "--no-trunc", timeout=30, declared={"STUB_LOG": str(self.log)})
            other = compose_model.model_words(self.target(files=("other.yml",)), SERVICE)
            with self.assertRaises(admitted_launch.CommandChanged):
                self.start([str(self.stubs / "docker"), *other.words[1:]], dict(other.environment))
            return listing.returncode

        self.assertEqual(0, self.deployed(send))
        self.assertEqual(1, self.stub_ran().count("ARGS "))
        self.assertIn("ARGS --host unix:///synthetic/run.sock container ls --all --no-trunc", self.stub_ran())
        self.assertNotIn("other.yml", self.stub_ran())


class Inputs(Exact):
    """A project ``.env`` file or an ``env_file`` that the helper did not name is refused: it would make Compose read what admission did not see."""

    def test_an_undeclared_dot_env_file_refuses_the_launch(self) -> None:
        (self.folder / ".env").write_text("SYNTHETIC=1\n")
        with self.assertRaises(admitted_launch.ModelRefused):
            self.deployed(self.sent.append)
        with self.assertRaises(admitted_launch.ModelRefused):
            self.deployed(self.sent.append, target=self.target(env_files=()))
        self.assertEqual([], self.sent)
        (self.folder / ".env").unlink()
        self.deployed(self.sent.append)
        self.assertEqual(1, len(self.sent))

    def test_a_service_env_file_that_the_helper_did_not_name_refuses_the_launch(self) -> None:
        for case, declared in {
            "another file": [{"path": f"{self.folder}/other.env", "required": True}],
            "a text path": [f"{self.folder}/other.env"],
            "a path in another folder": [{"path": "/synthetic/host.env", "required": True}],
            "a form of another kind": [7],
            "not a list": "host.env",
        }.items():
            self.world.model["services"][SERVICE]["env_file"] = declared
            with self.subTest(case=case), self.assertRaises(admitted_launch.ModelRefused):
                self.deployed(self.sent.append)
        self.assertEqual([], self.sent)
        for named in ([{"path": f"{self.folder}/host.env", "required": True}], [f"{self.folder}/limits.env"], []):
            self.world.model["services"][SERVICE]["env_file"] = named
            self.deployed(self.sent.append)
        self.assertEqual(3, len(self.sent))

    def test_the_model_is_read_without_resolving_service_env_files(self) -> None:
        self.deployed(self.sent.append)
        self.assertIn("--no-env-resolution", self.executed[0].words)
        self.assertEqual(self.executed[0].environment, compose_model.one_off_words(self.target(), self.job()).environment)


class Admission(Exact):
    """Admission and send see the same inputs."""

    def test_the_model_and_the_orphan_reads_are_the_helper_s_commands_with_the_sends_environment(self) -> None:
        self.deployed(self.sent.append)
        built = compose_model.one_off_words(self.target(), self.job())
        self.assertEqual({built.environment}, {item.environment for item in self.executed})
        model = next(item for item in self.executed if "json" in item.words)
        head = ("docker", *compose_model.compose_words(self.target()))
        self.assertEqual(head, model.words[: len(head)])
        self.assertEqual(head, built.words[: len(head)])
        self.assertTrue(any("--services" in item.words for item in self.executed))


class Inside(Exact):
    """Rule M4.4 item 4: the model is read inside the counted launch and after the seal check, never outside."""

    def own(self) -> tuple[World, str]:
        project = run_registry.launch_name(self.registry, "synthetic-owned")
        run_registry.register_compose(self.registry, project, (), ["scratch"])
        return World(project, model_of(project)), project

    def up_world(self) -> tuple[World, str]:
        project = run_registry.launch_name(self.registry, "synthetic-up")
        world = World(project, model_of(project))
        world.model["services"] = {"main": {}}
        world.all_services = ["main"]
        run_registry.register_compose(self.registry, project, ("main",), ["scratch"], files=declared_services(self.root, "main"))
        return world, project

    def one_off(self, world: World, project: str, registry: run_registry.Registry | None = None) -> Any:
        return admitted_launch.launch_one_off(
            registry or self.registry, self.reader(world), self.target(project), self.job(), self.sent.append, execute=self.execute(world)
        )

    def up(self, world: World, project: str) -> Any:
        return admitted_launch.launch_up(
            self.registry, self.reader(world), project, ("main",), self.sent.append, target=self.target(project), execute=self.execute(world)
        )

    def test_nothing_of_the_model_is_read_before_the_seal_check(self) -> None:
        """Plant: a model read before the seal."""
        world, project = self.own()
        up_world, up_project = self.up_world()
        self.registry.seal()
        with self.assertRaises(run_registry.RegistrySealed):
            self.one_off(world, project)
        with self.assertRaises(run_registry.RegistrySealed):
            self.up(up_world, up_project)
        with self.assertRaises(run_registry.RegistrySealed):
            self.deployed(self.sent.append)
        self.assertEqual(([], [], []), (self.executed, self.reads, self.sent))

    def test_a_read_outside_the_counted_launch_is_refused(self) -> None:
        target = self.target()
        reads: dict[str, Callable[[], object]] = {
            "the model": lambda: admitted_launch.read_model(self.execute(), target, SERVICE),
            "the orphan check": lambda: admitted_launch.check_orphans(self.reader(self.world), self.execute(), target),
            "a resource": lambda: admitted_launch.check_present(
                self.reader(self.world), compose_model.Resource("volume", "s", f"{PROJECT}_scratch", False, {})
            ),
        }
        for case, read in reads.items():
            with self.subTest(case=case), self.assertRaises(admitted_launch.ModelRefused):
                read()
        self.assertEqual([], self.executed)

    def test_the_model_is_read_while_the_launch_is_counted(self) -> None:
        world, project = self.own()
        seen: list[bool] = []
        inner = self.execute(world)

        def watching(built: compose_model.Built, timeout: float = 60.0) -> tuple[int, str, str]:
            seen.append(admitted_launch.settled(0))
            return inner(built, timeout)

        admitted_launch.launch_one_off(self.registry, self.reader(world), self.target(project), self.job(), self.sent.append, execute=watching)
        up_world, up_project = self.up_world()
        up_inner = self.execute(up_world)

        def up_watching(built: compose_model.Built, timeout: float = 60.0) -> tuple[int, str, str]:
            seen.append(admitted_launch.settled(0))
            return up_inner(built, timeout)

        admitted_launch.launch_up(
            self.registry, self.reader(up_world), up_project, ("main",), self.sent.append, target=self.target(up_project), execute=up_watching
        )
        self.assertEqual(2, len(self.sent))
        self.assertTrue(seen)
        self.assertEqual({False}, set(seen))
        self.assertTrue(admitted_launch.settled(0))

    def test_a_seal_that_comes_during_the_model_read_sends_nothing(self) -> None:
        world, project = self.own()
        inner = self.execute(world)
        registry = self.registry

        def sealing(built: compose_model.Built, timeout: float = 60.0) -> tuple[int, str, str]:
            registry.seal()
            return inner(built, timeout)

        with self.assertRaises(run_registry.RegistrySealed):
            admitted_launch.launch_one_off(registry, self.reader(world), self.target(project), self.job(), self.sent.append, execute=sealing)
        self.assertEqual([], self.sent)
        self.assertTrue(admitted_launch.settled(0))

    def test_an_up_with_a_target_builds_its_command_and_sends_exactly_it(self) -> None:
        world, project = self.up_world()
        self.up(world, project)
        self.assertEqual([compose_model.up_words(self.target(project), ("main",))], self.sent)

    def test_the_launch_that_failed_to_admit_leaves_nothing_counted(self) -> None:
        world, project = self.own()
        world.config_reply = (1, "", "")
        with self.assertRaises(admitted_launch.ModelRefused):
            self.one_off(world, project)
        self.assertTrue(admitted_launch.settled(0))


class Scan(unittest.TestCase):
    """The source scan's gaps of round 6: an attached option and a bare list of Compose words."""

    def test_a_compose_one_off_written_as_words_is_found_in_each_form(self) -> None:
        cases = {
            "an attached option": 'command = ["--file=evil.yml", "run", "spark_synthetic"]\n',
            "a bare list that a helper takes": 'command = ["run", "--no-deps", "spark_synthetic"]\nstack.compose_run(*command)\n',
            "an attached project directory": 'command = ["--project-directory=/x", "run", "spark_synthetic"]\n',
            "a bare tuple with a Compose-only option": 'command = ("run", "--no-TTY", "spark_synthetic")\n',
        }
        for case, source in cases.items():
            with self.subTest(case=case):
                self.assertNotEqual([], launch_scan.free_form_runs(source))

    def test_words_that_are_no_compose_one_off_are_not_flagged(self) -> None:
        for source in (
            'expect("run", "protected execution")\n',
            'ok = ["run", "the checks"]\n',
            'name = ["rerun", "--x"]\n',
            'plain = ["run", "--rm", "image"]\n',
        ):
            with self.subTest(source=source):
                self.assertEqual([], launch_scan.free_form_runs(source))


if __name__ == "__main__":
    unittest.main()
