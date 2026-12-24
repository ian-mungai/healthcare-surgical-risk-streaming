"""The Docker step gate, fix round 8 (``tests.fast.docker_gate``, rule M4.2): the classes of Sol's review of round 7, each closed for the class and not only for
the named case.

F1 and F3 (rule G2): every stop, removal or ``down`` reaches only containers that the run owns, proved on the engine by their exact names, and a refused or
unproved name gets no destructive command; a removal retires exactly what it removes, an approved redeploy takes its own retired names again, and a planned
stop or kill of the run's own registered container is sent. F2 (rule G2): a recreate stops nothing before the replacement's pending launch line reads back.
F4 (rule G3): a failed read or write of the run record or of a recreate's override anywhere on the launch path refuses every later Docker command. F5 (rule
G1): no daemon option anywhere in a caller's words, and a typed command's environment is the run record's alone. F6 (rules G1 and G5): the scan covers
aliased process starts, the dispatchers that the gate starts and the Ansible variables of the deploys, and the gate takes the wrapper out of the deploys'
Compose command. F7 (rule G4): every refusal reaches the saved report, also of a teardown that cleans an earlier run's registry. F8: the launcher import of
each module on the gate needs no suppression.

Each case is offline: the launcher is a stand-in that answers from a stand-in engine. Every value is synthetic.
"""

from __future__ import annotations

import ast
import contextlib
import io
import json
import os
import sys
import tempfile
import types
import unittest
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from tests.e2e import run_record
from tests.fast import admitted_launch, compose_model, data_cache, docker_gate, launch_scan, run_minimal, run_registry
from tests.fast.runner_import import E2E, import_runner, present
from tests.fast.test_docker_gate import MODULE, OWN_LAUNCHER, GateRun, Launcher, full_disk
from tests.fast.test_run_minimal import MinimalCase, read_run
from tests.fast.test_run_record_rule import GENERATED, HOST, LABEL, OTHER, PROJECT, RUN, WEB, Run, context_on, failing_appends
from tests.fast.test_run_registry import Engine

ROOT = Path(__file__).resolve().parents[2]
WORKER = f"{PROJECT}-worker-1"
STRANGER = f"{PROJECT}-stranger-1"


def destructive(started: list[tuple[str, list[str], dict[str, str]]]) -> list[list[str]]:
    """The started commands that stop or remove something: a group's ``down``, a Compose stop, removal or ``down``, a plain stop, kill or removal."""
    found = []
    for program, words, _ in started:
        rest = words[2:] if words[:1] == ["--host"] else words
        group_stop = program != "docker" and ("group-down" in words or "down" in words)
        docker_stop = rest[:1] in (["stop"], ["kill"], ["rm"]) or (rest[:1] == ["compose"] and any(word in ("stop", "kill", "rm", "down") for word in rest))
        if group_stop or docker_stop:
            found.append(words)
    return found


class OwnProject(GateRun):
    """A run whose own project ``PROJECT`` runs ``web`` and ``store``, both launched by the run under names that it read free."""

    def setUp(self) -> None:
        super().setUp()
        self.register(guarded=True)
        self.up(WEB, GENERATED)
        self.launcher.started.clear()
        self.engine.commands.clear()

    def entry(self, name: str) -> run_registry.Entry:
        return next(entry for entry in self.registry.entries() if entry.name == name)

    def project_entries(self, *kinds: str) -> list[run_registry.Entry]:
        return [entry for entry in self.registry.entries(*kinds) if entry.label == LABEL]

    def group_down(self) -> None:
        self.gate.group("down", "synthetic", make=True, declared={docker_gate.PROJECT_VARIABLE: PROJECT}, only=["web"], timeout=5)

    def compose_command(self, *words: str) -> None:
        self.gate.docker("compose", "--project-name", PROJECT, *words, timeout=5)


# F1: a refused or unproved name gets no destructive command.


class F1NoStopReachesARefusedOrUnprovedName(OwnProject):
    def refused_worker(self) -> None:
        """The run's launch of ``worker`` was refused: its name did not read free, because something else holds it under the project's label."""
        worker = self.registry.add("container", WORKER, LABEL)
        self.registry.refuse(worker)
        self.engine.add("container", WORKER, LABEL, running=True)

    def test_a_refused_worker_gets_zero_stops(self) -> None:
        self.refused_worker()
        attempts: dict[str, Callable[[], object]] = {
            "make group-down": self.group_down,
            "the group command's down": lambda: self.gate.group(
                "down", "synthetic", make=False, declared={docker_gate.PROJECT_VARIABLE: PROJECT}, only=["web"], timeout=5
            ),
            "compose stop": lambda: self.compose_command("stop"),
            "compose kill": lambda: self.compose_command("kill", "worker"),
            "compose rm": lambda: self.compose_command("rm", "--stop", "--force", "worker"),
            "compose down": lambda: self.compose_command("down"),
        }
        for case, attempt in attempts.items():
            with self.subTest(case=case), self.assertRaises(docker_gate.GateRefused):
                attempt()
        self.assertEqual([], destructive(self.launcher.started), "a stop reached the project")
        self.assertIn(WORKER, self.engine.running)
        self.assertIn(docker_gate.OWNERSHIP_REFUSED, docker_gate.report(self.registry.state))

    def test_a_container_of_the_project_that_the_run_did_not_launch_gets_no_stop(self) -> None:
        self.engine.add("container", STRANGER, LABEL, running=True)
        attempts: dict[str, Callable[[], object]] = {
            "make group-down": self.group_down,
            "compose stop": lambda: self.compose_command("stop"),
            "compose down": lambda: self.compose_command("down"),
        }
        for case, attempt in attempts.items():
            with self.subTest(case=case), self.assertRaises(docker_gate.GateRefused):
                attempt()
        self.assertEqual([], destructive(self.launcher.started))
        self.assertIn(STRANGER, self.engine.running)

    def test_a_container_whose_label_does_not_read_back_as_the_run_s_gets_no_stop(self) -> None:
        self.engine.held[("container", GENERATED)] = {"com.docker.compose.project": "another-project"}
        self.engine.held[("container", "another-container")] = {"com.docker.compose.project": PROJECT}
        with self.assertRaises(docker_gate.GateRefused):
            self.group_down()
        self.assertEqual([], destructive(self.launcher.started))

    def test_a_group_down_that_names_no_project_or_another_one_is_refused(self) -> None:
        for declared in ({}, {docker_gate.PROJECT_VARIABLE: f"another-project-{RUN}"}):
            with self.subTest(declared=declared), self.assertRaises(docker_gate.GateRefused):
                self.gate.group("down", "synthetic", make=True, declared=declared, only=["web"], timeout=5)
        self.assertEqual([], destructive(self.launcher.started))

    def test_control_a_group_down_of_the_run_s_own_proved_containers_is_sent(self) -> None:
        self.group_down()
        self.compose_command("stop")
        self.assertEqual(2, len(destructive(self.launcher.started)))

    def test_the_runner_sends_no_group_down_after_its_group_up_was_refused(self) -> None:
        runner: Any = import_runner("stack_groups")
        groups = runner.Groups.__new__(runner.Groups)
        groups.registry, groups.stack, groups.compose, groups.project = self.registry, types.SimpleNamespace(project=PROJECT), self.root, PROJECT
        self.enterContext(mock.patch.object(groups, "members", lambda group: frozenset({"web", "worker"})))
        self.refused_worker()
        with mock.patch.object(runner, "run_command", self.launcher):
            code, _ = groups.make("down", "synthetic")
        self.assertNotEqual(0, code)
        self.assertEqual([], destructive(self.launcher.started))


# F2: a recreate stops nothing before the replacement's pending launch line reads back.


class F2RecreateWithAFailedLaunchLine(Run):
    def setUp(self) -> None:
        super().setUp()
        self.register()
        self.up(WEB, GENERATED)
        self.engine.commands.clear()
        self.sent.clear()
        self.override = self.root / "recreate.yml"
        data_cache.write_text(self.override, admitted_launch.EMPTY_OVERRIDE)

    def test_a_full_disk_on_the_replacement_s_pending_launch_line_stops_and_removes_nothing(self) -> None:
        with failing_appends("launch"), self.assertRaises(run_registry.RegistryWriteError):
            admitted_launch.launch_recreate(self.registry, self.read, self.override, PROJECT, "store", lambda: self.sent.append("recreate"))
        self.assertEqual([], self.sent, "the recreate was sent")
        self.assertEqual([], self.asked(), "the old container was stopped or removed")
        self.assertIn(GENERATED, self.engine.running)


# F3: a removal retires exactly what it removes; an approved redeploy takes its own retired names again; a planned stop or kill of the run's own container.


class F3ScopedRemovalsAndApprovedRedeploys(OwnProject):
    def removed_from_the_engine(self, *names: str) -> None:
        for name in names:
            for kind in ("container", "network"):
                self.engine.held.pop((kind, name), None)
            self.engine.running.discard(name)

    def test_a_down_retires_the_containers_and_the_network_but_no_volume_and_the_approved_redeploy_takes_them_again(self) -> None:
        """PostgreSQL's recreate case: a ``down`` that keeps the named volume, then the deploy under the same names (``launch_again``)."""
        volume = self.registry.add("volume", f"{PROJECT}_data", LABEL)
        self.registry.clear(volume)
        self.engine.add("volume", volume.name, LABEL)
        self.compose_command("down", "--timeout", "30")
        removed = self.project_entries("container", "network")
        self.assertTrue(all(self.registry.retirement_recorded(entry) for entry in removed))
        self.assertFalse(self.registry.retired(volume), "a down without --volumes removes no volume, so it retires none")
        self.removed_from_the_engine(*(entry.name for entry in removed))
        sent: list[str] = []
        admitted_launch.launch_again(self.registry, self.read, removed, lambda: sent.append("deploy"))
        self.assertEqual(["deploy"], sent)
        loaded = run_registry.Registry.load(self.registry.path)
        self.assertFalse(any(loaded.retired(entry) for entry in loaded.entries("container", "network")), "the record reads back with the names in use again")

    def test_a_removal_of_one_service_retires_that_service_alone_and_its_recreate_is_sent(self) -> None:
        """Kafka's registry case: the removal of Apicurio alone, then its ``up`` again, while PostgreSQL runs on."""
        self.compose_command("rm", "--stop", "--force", "store")
        self.assertTrue(self.registry.retirement_recorded(self.entry(GENERATED)))
        self.assertFalse(self.registry.retired(self.entry(WEB)), "the removal of one service retired another one")
        self.removed_from_the_engine(GENERATED)
        sent: list[str] = []
        admitted_launch.launch_up_again(self.registry, self.read, PROJECT, ["store"], lambda: sent.append("up"))
        self.assertEqual(["up"], sent)

    def test_a_redeploy_takes_no_name_that_does_not_read_free_again_or_that_another_command_retired(self) -> None:
        self.compose_command("rm", "--stop", "--force", "store")
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch_up_again(self.registry, self.read, PROJECT, ["store"], lambda: self.fail("sent"))

    def test_a_planned_stop_and_a_kill_of_the_run_s_own_registered_container_are_sent(self) -> None:
        """Replay's stop cases: ``docker stop`` with the service's grace period, and ``docker kill``, of its own registered container."""
        store = self.entry(GENERATED)
        self.gate.stop(store, 10, timeout=5)
        self.gate.kill(store, timeout=5)
        sent = [words[2:] for program, words, _ in self.launcher.started if program == "docker" and words[2:3] in (["stop"], ["kill"])]
        self.assertEqual([["stop", "--time", "10", GENERATED], ["kill", GENERATED]], sent)
        self.assertEqual([], self.registry.state.refusals)

    def test_a_planned_stop_or_kill_of_a_name_that_the_run_does_not_own_is_refused(self) -> None:
        stranger = self.registry.add("container", STRANGER, LABEL)
        self.engine.add("container", STRANGER, LABEL, running=True)
        attempts: tuple[Callable[[], object], ...] = (lambda: self.gate.stop(stranger, 10, timeout=5), lambda: self.gate.kill(stranger, timeout=5))
        for attempt in attempts:
            with self.assertRaises(docker_gate.GateRefused):
                attempt()
        self.assertEqual([], destructive(self.launcher.started))

    def test_a_planned_stop_and_a_kill_under_sudo_read_the_owner_and_send_under_sudo(self) -> None:
        """A host stack's Docker commands run under ``sudo -n``: the owner read and the stop or kill of a planned stop are no exception."""
        store = self.entry(GENERATED)
        self.gate.stop(store, 10, timeout=5, sudo=True)
        self.gate.kill(store, timeout=5, sudo=True)
        self.assertEqual(["sudo"] * 4, [program for program, _, _ in self.launcher.started])
        self.assertEqual([], self.registry.state.refusals)

    def test_each_stack_s_planned_stops_go_by_its_own_module_and_its_own_sudo(self) -> None:
        """Round 8: a stack class that extends the replay's stack makes the gate of its planned stops for its own module, whose launcher a run of that runner
        starts with, and with the ``sudo`` of its other Docker commands (the host stack's)."""
        expected = {("stack_replay", "Stack"): False, ("stream_features", "StreamStack"): False, ("stream_host", "HostStack"): True}
        for (name, cls_name), sudo in expected.items():
            with self.subTest(name):
                if not present(name):
                    self.skipTest("the temporary runners are not in this checkout")
                module = import_runner(name)
                cls = getattr(module, cls_name)
                stack = object.__new__(cls)
                stack.registry = self.registry
                self.assertEqual(module.__name__, stack.gate().module)
                self.assertIs(sudo, cls.DOCKER_SUDO)

    def test_each_runner_that_removes_a_subset_or_redeploys_does_so_through_the_scoped_forms(self) -> None:
        """The class search of F3: each runner on the gate that removes some services of its project or redeploys under the same names, by its own text."""
        users = {}
        for name in launch_scan.GATE_RUNNERS:
            if not present(name):
                continue
            text = (E2E / f"{name}.py").read_text()
            forms = {form for form in SUBSET_FORMS if form in text}
            if forms:
                users[name] = forms
        for name, forms in users.items():
            with self.subTest(runner=name):
                self.assertIn(name, SUBSET_OR_REDEPLOY, f"{name} removes a subset or redeploys ({sorted(forms)}) and is not listed")
        self.assertEqual([], sorted(name for name in SUBSET_OR_REDEPLOY if present(name) and name not in users), "a listed runner no longer does so")


# The runners on the gate that remove some services of their project, stop or kill one container of their own, or redeploy under the same names (F3's
# class search), each with what it does.
SUBSET_OR_REDEPLOY = {
    "deployed_faults": "the stop and the start of the deployed broker, by the ID that the owner confirmed (Gate.confirmed)",
    "stack_postgres": "a down of its own project, which retires its containers and network and no volume, then the deploy under the same names (launch_again)",
    "stack_kafka": "the removal of Apicurio alone, which retires it alone, then its up under the same name (launch_up_again); a Compose kill of its broker",
    "stack_replay": "the planned stop and the kill of its service's own container (Gate.stop, Gate.kill); a Compose kill of its replay",
    "stream_features": "the planned stop of its own broker (Gate.stop)",
    "stack_groups": "make group-down of its own project; the host case's group down runs in the code location over SSH, not on the run's engine",
    "stack_dagster": "a Compose stop of its code location (compose_change)",
    "stack_monitoring": "Compose stops of its own services",
    "stream_host": "none sent: a down, and a managing verb that names no service of the batch, are refused before they are sent (compose_target)",
}
# The forms of the class search: a Compose down or removal, a re-creation under the same names, a planned stop or kill.
SUBSET_FORMS = ('"down"', '"rm", "--stop"', "launch_again(", "launch_up_again", ".gate().stop(", ".gate().kill(", '"stop"', '"kill"')


# F4: a failed read or write of the record or of an override anywhere on the launch path refuses every later Docker command.


class F4FailuresOutsideTheGatesOwnRead(GateRun):
    def setUp(self) -> None:
        super().setUp()
        self.register()

    def later_commands_are_refused(self) -> None:
        self.launcher.started.clear()
        for words in (["ps"], ["network", "inspect", "synthetic"]):
            with self.subTest(words=words), self.assertRaises(docker_gate.GateRefused):
                self.gate.docker(*words, timeout=5)
        self.nothing_started()
        self.assertIn(docker_gate.RECORD_REFUSED, docker_gate.report(self.registry.state))

    def test_a_transient_read_error_of_the_record_during_launch_admission(self) -> None:
        with (
            mock.patch.object(run_registry.Registry, "load", side_effect=OSError("synthetic transient read error")),
            self.assertRaises(run_registry.RegistryWriteError),
        ):
            admitted_launch.launch_up(self.registry, self.read, PROJECT, ["web"], lambda: self.fail("sent"))
        self.later_commands_are_refused()

    def test_a_daemon_that_is_not_known_for_one_read_of_the_record(self) -> None:
        for error in (run_registry.DaemonUnresolved("synthetic"), run_registry.DaemonChanged("synthetic")):
            registry = run_registry.Registry(Path(tempfile.mkdtemp(dir=self.root)), RUN)
            with self.subTest(error=type(error).__name__):
                with mock.patch.object(run_registry.RunContext, "endpoint", side_effect=error), self.assertRaises(type(error)):
                    registry.require_record()
                self.assertEqual(run_registry.RECORD_REFUSED, registry.state.failed)

    def test_a_write_of_the_record_that_a_stop_cuts(self) -> None:
        with mock.patch.object(run_registry, "append_line", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            self.registry.add("volume", f"{PROJECT}_synthetic", LABEL)
        self.assertEqual(run_registry.RECORD_REFUSED, self.registry.state.failed, "the run is failed as the write is cut, before any later read")
        self.later_commands_are_refused()

    def test_a_failed_override_write_of_a_recreate(self) -> None:
        self.up(WEB, GENERATED)
        override = self.root / "recreate.yml"
        data_cache.write_text(override, admitted_launch.EMPTY_OVERRIDE)
        with full_disk(override), self.assertRaises(run_registry.RegistryWriteError):
            admitted_launch.launch_recreate(self.registry, self.read, override, PROJECT, "store", lambda: self.fail("sent"))
        self.later_commands_are_refused()

    def test_an_override_that_no_longer_reads_back(self) -> None:
        self.up(WEB, GENERATED)
        override = self.root / "recreate.yml"
        data_cache.write_text(override, admitted_launch.EMPTY_OVERRIDE)
        admitted_launch.launch_recreate(self.registry, self.read, override, PROJECT, "store", lambda: None)
        data_cache.write_text(override, admitted_launch.EMPTY_OVERRIDE)
        with self.assertRaises(run_registry.RegistryWriteError):
            admitted_launch.launch_up(self.registry, self.read, PROJECT, ["web"], lambda: self.fail("sent"))
        self.later_commands_are_refused()


# F5: no daemon option anywhere in a caller's words; a typed command's environment is the run record's alone.


class F5DaemonOptionsAndTypedEnvironments(GateRun):
    def test_a_daemon_option_after_the_subcommand_is_refused(self) -> None:
        for words in (
            ["ps", "--host", OTHER],
            ["ps", f"--host={OTHER}"],
            ["ps", "-H", OTHER],
            ["ps", f"-H{OTHER}"],
            ["ps", "--context", "synthetic"],
            ["ps", "--context=synthetic"],
            ["compose", "--project-name", PROJECT, "ps", "--host", OTHER],
            ["inspect", "synthetic", "--context", "synthetic"],
        ):
            with self.subTest(words=words), self.assertRaises(docker_gate.GateRefused):
                self.gate.docker(*words, timeout=5)
        self.nothing_started()

    def typed(self, **changed: str) -> compose_model.Built:
        environment = {**self.gate.environment(HOST), **changed}
        return compose_model.Built(("docker", "ps"), (), tuple(sorted(environment.items())))

    def test_a_typed_command_with_another_path_or_home_is_refused(self) -> None:
        for changed in ({"PATH": "/synthetic/elsewhere:/usr/bin"}, {"HOME": "/synthetic/another-home"}):
            with self.subTest(changed=changed), self.assertRaises(docker_gate.GateRefused):
                self.gate.built(self.typed(**changed), timeout=5)
        self.nothing_started()

    def test_control_a_typed_command_with_the_record_s_environment_starts_with_exactly_it(self) -> None:
        self.gate.built(self.typed(), timeout=5)
        ((program, words, environment),) = self.launcher.started
        self.assertEqual(("docker", ["--host", HOST, "ps"]), (program, words))
        self.assertEqual(self.gate.environment(HOST), environment)

    def test_one_function_makes_the_environment(self) -> None:
        """The run context with the client's configuration folder (``DOCKER_CONFIG``), which the context keeps: every command of the gate and every typed launch
        gets exactly the environment that the context gives, and nothing in the gate names one of its variables again."""
        context = replace(run_registry.CONTEXT, docker=(("DOCKER_CONFIG", "/synthetic/client"), ("DOCKER_HOST", HOST)))
        declared = {"STREAM_CASE": "1"}
        expected = dict(context.declaring(declared).environment())
        self.assertEqual("/synthetic/client", expected["DOCKER_CONFIG"])
        with mock.patch.object(run_registry, "CONTEXT", context):
            target = compose_model.ComposeTarget(PROJECT, "/synthetic/compose", context=context.declaring(declared))
            self.gate.built(compose_model.built(target, "ps"), timeout=5)
            self.gate.docker("ps", timeout=5, declared=declared)
            self.assertEqual([expected, expected], [environment for _, _, environment in self.launcher.started])
            for name, value in (("DOCKER_CONFIG", "/synthetic/elsewhere"), ("DOCKER_CONFIG", None), ("STREAM_CASE", "2"), ("STREAM_CASE", None)):
                built = compose_model.built(target, "ps")
                changed = {key: held for key, held in {**dict(built.environment), name: value}.items() if held is not None}
                with self.subTest(name=name, value=value), self.assertRaises(docker_gate.GateRefused):
                    self.gate.built(replace(built, environment=tuple(sorted(changed.items()))), timeout=5)
        tree = ast.parse((ROOT / "tests" / "fast" / "docker_gate.py").read_text())
        named = {key.value for node in ast.walk(tree) if isinstance(node, ast.Dict) for key in node.keys if isinstance(key, ast.Constant)}
        self.assertEqual(set(), named & {"PATH", "HOME", "DOCKER_HOST", "DOCKER_CONFIG"})
        self.assertEqual([], [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Constant) and node.value == "DOCKER_CONFIG"])

    def test_a_context_on_another_daemon_than_the_record_s_gives_no_environment(self) -> None:
        with self.assertRaises(docker_gate.GateRefused) as raised:
            self.gate.environment(OTHER)
        self.assertEqual(docker_gate.RECORD_REFUSED, str(raised.exception))


# F6: the dispatchers, the deploys' Ansible variables and aliased process starts.


class F6ScanForms(unittest.TestCase):
    def test_an_aliased_start_of_os_or_subprocess_is_flagged(self) -> None:
        forms = {
            "posix_spawn by an alias of os": "import os as o\n\n\ndef go():\n    o.posix_spawn('/bin/true', ['true'], {})\n",
            "posix_spawnp by an alias of os": "import os as o\n\n\ndef go():\n    o.posix_spawnp('true', ['true'], {})\n",
            "exec by an alias of os": "import os as system_calls\n\n\ndef go():\n    system_calls.execv('/bin/true', ['true'])\n",
            "a start by getattr of os": "import os\n\n\ndef go():\n    getattr(os, 'posix_spawn')('/bin/true', ['true'], {})\n",
            "a start by getattr of an alias": "import os as o\n\n\ndef go():\n    getattr(o, 'system')('true')\n",
            "a start by the module's dictionary": "import os\n\n\ndef go():\n    vars(os)['posix_spawn']('/bin/true', ['true'], {})\n",
            "a start by an alias of subprocess's function": "from subprocess import run as go\n",
            "a start by an alias of os's function": "from os import posix_spawn as go\n",
        }
        for case, source in forms.items():
            with self.subTest(case=case):
                flagged = launch_scan.gate_bypasses(source)
                self.assertTrue(flagged)
                last = len(source.rstrip("\n").splitlines())
                self.assertIn(last, flagged, "the line of the start itself is flagged")

    def test_control_an_alias_of_os_for_its_paths_is_not_a_start(self) -> None:
        self.assertEqual([], launch_scan.gate_bypasses("import os as o\n\n\ndef go():\n    return o.path.join('a', 'b')\n"))

    def test_each_docker_start_of_a_dispatcher_that_the_gate_starts_is_of_the_bound_form(self) -> None:
        for module in docker_gate.STARTING_MODULES:
            with self.subTest(module=module):
                source = (ROOT / Path(*module.split("."))).with_suffix(".py").read_text()
                flagged = launch_scan.dispatcher_bypasses(source)
                lines = source.splitlines()
                if module in launch_scan.GUARD_CALLERS:
                    self.assertEqual(1, len(flagged))
                    self.assertIn(lines[flagged[0] - 1].strip(), [f"result = {call}" for call in launch_scan.GUARD_CALLS])
                    continue
                if module not in launch_scan.PASSED_LAUNCHERS:
                    self.assertEqual([], flagged)
                    continue
                # A listed dispatcher passes its launcher on as a value and nothing else is flagged; its Docker program is docker on the gate's path.
                self.assertTrue(flagged)
                self.assertEqual([], [line for line in flagged if not lines[line - 1].rstrip().endswith("= run_command,")])
                self.assertIn('shutil.which("docker")', source)

    def test_each_other_docker_start_of_a_dispatcher_is_flagged(self) -> None:
        forms = {
            "env without the daemon": "def go():\n    run_command('env', ['-u', 'DOCKER_HOST', 'docker', 'ps'], timeout=5)\n",
            "env with nothing inherited": "def go():\n    run_command('env', ['-i', 'docker', 'ps'], timeout=5)\n",
            "sudo": "def go():\n    run_command('sudo', ['docker', 'ps'], timeout=5)\n",
            "a shell": "def go():\n    run_command('sh', ['-c', 'docker ps'], timeout=5)\n",
            "a daemon option": "def go():\n    run_command('docker', ['ps', '--host', 'unix:///synthetic'], timeout=5)\n",
            "a global daemon option": "def go():\n    run_command('docker', ['-H', 'unix:///synthetic', 'ps'], timeout=5)\n",
            "an environment that names a daemon": "def go():\n    run_command('docker', ['ps'], timeout=5, env={'DOCKER_HOST': 'unix:///synthetic'})\n",
            "an environment of the caller's own": "import os\n\n\ndef go():\n    run_command('docker', ['ps'], timeout=5, env=dict(os.environ, A=''))\n",
            "a program of a variable": "def go(program):\n    run_command(program, ['ps'], timeout=5)\n",
            "a docker by its path": "def go():\n    run_command('/usr/bin/docker', ['ps'], timeout=5)\n",
            "subprocess": "import subprocess\n\n\ndef go():\n    subprocess.run(['docker', 'ps'])\n",
            "an aliased spawn": "import os as o\n\n\ndef go():\n    o.posix_spawn('/usr/bin/docker', ['docker', 'ps'], {})\n",
        }
        for case, source in forms.items():
            with self.subTest(case=case):
                self.assertTrue(launch_scan.dispatcher_bypasses(source))

    def test_control_the_bound_form_of_a_dispatcher_is_not_flagged(self) -> None:
        source = (
            "def go(arguments, timeout, env):\n    run_command('docker', arguments, timeout=timeout, env=env)\n    run_command('docker', ['ps'], timeout=5)\n"
        )
        self.assertEqual([], launch_scan.dispatcher_bypasses(source))

    def test_each_docker_command_of_the_deploys_ansible_variables_with_a_wrapper_is_one_that_the_gate_takes_out(self) -> None:
        planted = {
            "synthetic_sudo": ["sudo", "docker", "ps"],
            "synthetic_env": ["env", "-u", "DOCKER_HOST"],
            "synthetic_host": "docker --host tcp://synthetic:2375 ps",
            "synthetic_context": ["docker", "compose", "--context", "synthetic"],
            "synthetic_shell": "sh -c 'docker ps'",
        }
        self.assertEqual(sorted(planted), docker_gate.command_problems(planted))


class F6TheGatesDeploy(GateRun):
    def deploy(self, variables: dict[str, Any]) -> None:
        values = self.root / "values.json"
        values.write_text(json.dumps(variables))
        self.gate.playbook(self.root / "play.yml", values, cwd=self.root, declared={}, timeout=5)

    def test_the_gate_gives_the_command_variables(self) -> None:
        """No runner's file names a command variable, with any value: the deploy has its own, and the gate's last word gives the run record's daemon."""
        named: tuple[dict[str, Any], ...] = (
            {"compose_stack_command": ["docker", "-c", "x", "compose"]},
            {"compose_stack_command": ["docker", "compose"]},
            {"compose_stack_docker_command": "docker"},
            {"compose_stack_docker_command": "/usr/bin/docker"},
            {"compose_stack_clean_environment": []},
            {"compose_stack_clean_environment": ["env", "-u", "X"]},
            {"compose_stack_docker": ["synthetic"]},
            {"compose_stack_docker_host": "synthetic"},
            {"compose_stack_command": None},
        )
        for given in named:
            with self.subTest(given=given), self.assertRaises(docker_gate.GateRefused) as raised:
                self.deploy(given)
            self.assertEqual(docker_gate.PROGRAM_REFUSED, str(raised.exception))
        self.nothing_started()
        self.deploy({"synthetic": "value"})
        ((_, words, _),) = self.launcher.started
        self.assertEqual(["--extra-vars", json.dumps({"compose_stack_docker_host": HOST})], words[-2:])


# F7: every refusal reaches the saved report; a teardown reports from the registry that its cleanup reads.


class F7ARejectedProgramIsInTheSavedReport(MinimalCase):
    def test_a_program_that_the_gate_rejects_is_in_the_saved_record_and_log(self) -> None:
        launcher = Launcher(Engine())

        def steps(run: run_minimal.MinimalRun) -> None:
            run.record.check("the case", "control", "it holds", True, flags={"held": True})
            docker_gate.gate(run.registry, MODULE)
            with contextlib.suppress(docker_gate.GateRefused):
                docker_gate.other(MODULE, "sudo", ["-n", "true"], timeout=5)

        with mock.patch.object(run_registry, "CONTEXT", context_on(HOST)), mock.patch.object(sys.modules[MODULE], "run_command", launcher):
            ran = self.run_it(steps)
        self.assertEqual([], launcher.started)
        self.assertIn(docker_gate.PROGRAM_REFUSED, ran.saved["gate_report"])
        self.assertIn(docker_gate.PROGRAM_REFUSED, (ran.folder / "log.txt").read_text())
        self.assertNotEqual("pass", ran.saved["outcome"])

    def test_a_program_rejected_before_the_module_s_gate_was_made_reaches_the_record_of_its_run(self) -> None:
        module: Any = types.ModuleType("synthetic_unbound_runner")
        module.run_command = Launcher(Engine())

        def steps(run: run_minimal.MinimalRun) -> None:
            run.record.check("the case", "control", "it holds", True, flags={"held": True})
            with contextlib.suppress(docker_gate.GateRefused):
                docker_gate.other(module.__name__, "env", ["-i", "docker", "ps"], timeout=5)
            docker_gate.gate(run.registry, module.__name__)

        with mock.patch.dict(sys.modules, {module.__name__: module}), mock.patch.object(run_registry, "CONTEXT", context_on(HOST)):
            ran = self.run_it(steps)
        self.assertIn(docker_gate.PROGRAM_REFUSED, ran.saved["gate_report"])


class F7TheTeardownOfAKeptRun(MinimalCase):
    def test_a_failed_retirement_of_a_kept_volume_is_in_the_teardown_s_record_and_log(self) -> None:
        runner: Any = import_runner("stream_features")
        run = "a1b2c3d4"
        project = f"p8-stream-{run}-0a1b2c3d"
        label = f"{run_registry.COMPOSE_LABEL}={project}"
        # The kept run's folder is among this process's temporary files: the save layer admits a write there outside a run, and none in ``runs``.
        self.runs = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="kept_runs_")))
        kept_folder = self.runs / f"20261216T000000Z_stream_features_{run}"
        kept_folder.mkdir()
        engine = Engine()
        launcher = Launcher(engine)
        console = io.StringIO()
        with (
            mock.patch.object(run_registry, "CONTEXT", context_on(HOST)),
            mock.patch.object(runner, "EVIDENCE_RUNS", self.runs),
            mock.patch.object(runner, "run_command", launcher),
            mock.patch.object(run_record, "ROOT", self.runs),
            contextlib.redirect_stdout(console),
            contextlib.redirect_stderr(console),
        ):
            kept = run_registry.Registry(kept_folder, run)
            kept.require_record()
            volume = kept.add("volume", f"{project}_synthetic", label)
            kept.clear(volume)
            engine.add("volume", volume.name, label)
            with failing_appends("retired"):
                code = runner.teardown_kept(project)
        self.assertNotEqual(0, code)
        self.assertEqual([], [words for words in engine.commands if "rm" in words[:2]], "the volume was removed with no retirement on disk")
        (folder,) = [path for path in self.runs.iterdir() if "stream_features_teardown" in path.name and (path / "record.json").exists()]
        saved = read_run(folder)
        log = (folder / "log.txt").read_text()
        line = f"{docker_gate.LEFT_PREFIX}volume {volume.name}"
        for text in (json.dumps(saved["gate_report"]), log):
            with self.subTest(text=text[:40]):
                self.assertIn(line, text)
                self.assertIn(docker_gate.RECORD_REFUSED, text)

    def test_each_teardown_that_cleans_another_registry_reports_from_it(self) -> None:
        """The class search of F7: each runner whose cleanup reads a registry other than its run's (``kept_registry``) makes its run report from it."""
        for name in launch_scan.GATE_RUNNERS:
            if not present(name):
                continue
            text = (E2E / f"{name}.py").read_text()
            with self.subTest(runner=name):
                self.assertEqual(text.count("kept_registry("), text.count(".report_on("), "a cleanup of another registry whose run does not report from it")


# F8: the launcher import of each module on the gate needs no suppression.


class F8LauncherImports(unittest.TestCase):
    def test_each_module_on_the_gate_names_its_launcher_without_a_suppression(self) -> None:
        """Each module that makes a gate, or starts another program through it, is one whose launcher the gate looks up. A module of the folder that names no
        gate has none."""
        runners = [E2E / f"{name}.py" for name in launch_scan.GATE_RUNNERS if present(name)]
        paths = [path for path in runners if "docker_gate" in path.read_text()] + [ROOT / "tests" / "fast" / "compose_model.py"]
        for path in paths:
            with self.subTest(module=path.name):
                text = path.read_text()
                self.assertNotIn("noqa: F401", text)
                tree = ast.parse(text)
                imported = any(
                    isinstance(node, ast.ImportFrom)
                    and node.module == "scripts.process"
                    and any(alias.name == "run_command" and alias.asname is None for alias in node.names)
                    for node in tree.body
                )
                # A runner of ``OWN_LAUNCHER`` defines its launcher, which ``test_docker_gate.G5Sources`` holds to its lines.
                defined = path.stem in OWN_LAUNCHER and any(isinstance(node, ast.FunctionDef) and node.name == "run_command" for node in tree.body)
                self.assertNotEqual(imported, defined, "the module imports its launcher, or defines the listed one")
                if defined:
                    continue
                named = [
                    node.value
                    for node in tree.body
                    if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets)
                ]
                self.assertEqual(1, len(named), "the module names its launcher in __all__")
                self.assertIn("run_command", ast.literal_eval(named[0]))


# The groups runner's parent-environment wrapper, removed: the gate gives the group commands the whole environment, whatever the process holds.


class TheGroupCommandsEnvironment(GateRun):
    def test_no_inherited_compose_or_make_setting_reaches_a_group_command(self) -> None:
        inherited = {
            "COMPOSE_PROJECT_NAME": "another-project",
            "COMPOSE_PROFILES": "synthetic",
            "COMPOSE_FILE": "/elsewhere/compose.yml",
            "MAKEFLAGS": " -- COMPOSE_PROJECT_NAME=another-project",
            "MAKEOVERRIDES": "COMPOSE_PROJECT_NAME=another-project",
            "MFLAGS": "-e",
            "GNUMAKEFLAGS": "-e",
            "MAKEFILES": "/elsewhere/Makefile",
        }
        self.register(guarded=True)
        with mock.patch.dict(os.environ, inherited):
            self.gate.group("up", "synthetic", make=True, declared={docker_gate.PROJECT_VARIABLE: PROJECT}, timeout=5)
            self.gate.group("up", "synthetic", make=False, declared={docker_gate.PROJECT_VARIABLE: PROJECT}, timeout=5)
        context = run_registry.CONTEXT
        own = {"PATH": context.path, "HOME": context.home, docker_gate.PROJECT_VARIABLE: PROJECT, "DOCKER_HOST": HOST}
        self.assertEqual([own, own], [environment for program, _, environment in self.launcher.started if program != "docker"])


# The dispatchers that the gate starts keep the daemon that the gate gave them.


class TheDispatchersEnvironment(unittest.TestCase):
    def test_the_group_command_s_compose_environment_keeps_the_gate_s_daemon_and_adds_none(self) -> None:
        from scripts.stack import groups
        from scripts.stack.limits import load_limits

        with mock.patch.dict(os.environ, {"DOCKER_HOST": HOST}):
            rendered = groups.rendered_environment(groups.Settings(ROOT / "compose", PROJECT), load_limits())
        self.assertEqual(HOST, rendered["DOCKER_HOST"])
        self.assertEqual(["DOCKER_HOST"], sorted(name for name in rendered if name.startswith("DOCKER_")))
