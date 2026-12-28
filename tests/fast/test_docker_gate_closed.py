"""The Docker step gate, fix round 9 (``tests.fast.docker_gate``, rule M4.2): the gate builds the words that it sends or finds them in a closed table at a fixed
place, and it never recognises a bad one. What no table holds is refused.

``GoldenWords`` pins what each call of the gate's typed starts, stops and removals sends, through the runner that makes it, so a change of the gate's own form
changes no command of a run. The other classes hold the six invariants of the module's text (``docker_gate``): the acts of each kind, the one read of the run
record, the one state of a run, the typed starts, the closed tables, and each table against every call that the runners' sources make (``gate_sites``).

Each case is offline: the launcher is a stand-in that answers from a stand-in engine. Every value is synthetic.
"""

from __future__ import annotations

import ast
import contextlib
import copy
import inspect
import json
import re
import shlex
import sys
import tempfile
import tokenize
import types
import unittest
from collections.abc import Callable
from functools import partial
from pathlib import Path
from subprocess import CompletedProcess, TimeoutExpired
from typing import Any, cast
from unittest import mock

import yaml

from tests.e2e.run_record import LINUX_INVENTORIES, MACOS_INVENTORIES
from tests.fast import admitted_launch, data_cache, docker_gate, gate_sites, launch_scan, nessie_host, run_minimal, run_registry
from tests.fast.gate_sites import Open, Words
from tests.fast.runner_import import E2E, import_runner, present
from tests.fast.test_docker_gate import MODULE, GateRun, Launcher
from tests.fast.test_docker_gate_steps import WORKER, OwnProject, destructive
from tests.fast.test_run_minimal import MinimalCase
from tests.fast.test_run_record_rule import HOST, LABEL, OTHER, PROJECT, RUN, WEB, context_on
from tests.fast.test_run_registry import Engine

ROOT = Path(__file__).resolve().parents[2]
PYTHON = str(ROOT / ".venv" / "bin" / "python")
PLAYBOOK = str(ROOT / ".venv" / "bin" / "ansible-playbook")
LAST_VALUES = ["--extra-vars", json.dumps({"compose_stack_docker_host": HOST})]


class GoldenWords(OwnProject):
    """The words of each typed start, stop and removal, as the runners of round 8 sent them."""

    def started(self) -> list[tuple[str, list[str]]]:
        return [(program, words) for program, words, _ in self.launcher.started]

    def deploy_environment(self, scratch: Path) -> dict[str, str]:
        context = run_registry.CONTEXT
        return {
            "PATH": context.path,
            "HOME": context.home,
            "DOCKER_HOST": HOST,
            "ANSIBLE_HOME": str(scratch / "ansible_home"),
            "ANSIBLE_LOCAL_TEMP": str(scratch / "ansible_tmp"),
            "ANSIBLE_REMOTE_TMP": str(scratch / "ansible_remote_tmp"),
            "ANSIBLE_ROLES_PATH": str(ROOT / "ansible" / "roles"),
            # The gate's own: the name chooses the code that checks a start, so no runner gives it.
            "ANSIBLE_MODULE_UTILS": str(ROOT / "scripts" / "stack" / "guard"),
            "ANSIBLE_PYTHON_INTERPRETER": sys.executable,
            "ANSIBLE_NOCOLOR": "1",
        }

    def test_the_words_and_the_environment_of_each_deploy(self) -> None:
        deploys: dict[str, Callable[[Any], object]] = {
            "stack_postgres": lambda runner: runner.run_role(self.registry, self.root, "synthetic", {}, "place_files.yml"),
            "stack_openbao": lambda runner: runner.run_role(self.registry, self.root, "synthetic", {}, "synthetic.yml"),
            "stack_kafka": lambda runner: runner.run_task(self.registry, self.root, "synthetic", "synthetic.yml", {}),
        }
        words = ["-v", "-i", "localhost,", "--extra-vars", f"@{self.root}/synthetic.json", f"{self.root}/synthetic.yml", *LAST_VALUES]
        for name, deploy in deploys.items():
            with self.subTest(runner=name):
                runner: Any = import_runner(name)
                self.launcher.started.clear()
                with mock.patch.object(runner, "run_command", self.launcher):
                    deploy(runner)
                self.assertEqual([(PLAYBOOK, words, self.deploy_environment(self.root))], self.launcher.started)

    def test_the_words_of_the_caddy_deploy_with_its_stand_in_of_the_host_s_tool(self) -> None:
        runner: Any = import_runner("stack_caddy")
        folder = self.root / "host_settings"
        gate = docker_gate.gate(self.registry, runner.__name__)
        with mock.patch.object(runner, "run_command", self.launcher), contextlib.suppress(Exception):
            runner.host_settings_cases(mock.MagicMock(), self.root, gate)
        program, words, environment = self.launcher.started[0]
        self.assertEqual(PLAYBOOK, program)
        self.assertEqual(["-v", "--diff", "-i", "localhost,", "--extra-vars", f"@{folder}/first.json", f"{folder}/first.yml", *LAST_VALUES], words)
        expected = self.deploy_environment(folder)
        self.assertEqual({**expected, "PATH": f"{folder}/bin:{expected['PATH']}"}, environment)

    def test_the_words_of_the_admission_command_here_and_on_the_host(self) -> None:
        runner: Any = import_runner("stack_admission")
        limits = self.root / "limits.yml"
        module = ["-m", "scripts.stack.admission", "probe", "--limits", str(limits)]
        with mock.patch.object(runner, "run_command", self.launcher):
            for host in (False, True):
                run = runner.Run(mock.MagicMock(), self.root, self.registry, host=host)
                local = f"{docker_gate.LOCAL_FOLDER}={run.local}"
                self.admit(run, "probe", limits)
                self.admit(run, "probe", limits, available_mib=5, running="")
        sudo = ["-n", f"DOCKER_HOST={HOST}", local, PYTHON, "-B"]
        stated = ["--available-mib", "5", "--running", ""]
        expected = [(PYTHON, module), (PYTHON, [*module, *stated]), ("sudo", [*sudo, *module]), ("sudo", [*sudo, *module, *stated])]
        self.assertEqual(expected, self.started())
        self.assertEqual({str(run.local)}, {environment[docker_gate.LOCAL_FOLDER] for _, _, environment in self.launcher.started})

    def admit(self, run: Any, group: str, limits: Path, **stated: Any) -> None:
        run.command(group, limits, **stated)

    def test_the_words_of_the_group_commands(self) -> None:
        runner: Any = import_runner("stack_groups")
        groups = runner.Groups.__new__(runner.Groups)
        groups.registry, groups.stack, groups.compose, groups.project = self.registry, types.SimpleNamespace(project=PROJECT), self.root, PROJECT
        with (
            mock.patch.object(runner, "run_command", self.launcher),
            mock.patch.object(groups, "members", lambda group: frozenset({"store", "web", "never-started"})),
        ):
            for action in ("up", "down"):
                groups.make(action, "synthetic")
                groups.cli(action, "synthetic", available=7)
        # A stop names each service of the group that the run's ledger recorded that it started, and no other.
        named = {"up": ([], []), "down": (["ONLY=store web"], ["--only", "store", "--only", "web"])}
        expected = [
            entry
            for action, (by_make, by_module) in named.items()
            for entry in (
                ("make", ["--no-print-directory", "-C", str(ROOT), f"group-{action}", "GROUP=synthetic", *by_make]),
                (PYTHON, ["-m", "scripts.stack.groups", action, "synthetic", *by_module]),
            )
        ]
        self.assertEqual(expected, [entry for entry in self.started() if entry[0] != "docker"])
        context = run_registry.CONTEXT
        declared = {"STACK_COMPOSE_DIRECTORY": str(self.root), "STACK_TEST_AVAILABLE_MIB": "7", "COMPOSE_PROJECT_NAME": PROJECT}
        declared[docker_gate.LOCAL_FOLDER] = str(groups.local)
        environments = [environment for program, _, environment in self.launcher.started if program == PYTHON]
        self.assertEqual([{"PATH": context.path, "HOME": context.home, "DOCKER_HOST": HOST, **declared}] * 2, environments)

    def test_the_words_of_the_host_starter_with_the_folders_of_the_run_s_own_settings(self) -> None:
        """The two folders are the last lines of the settings file of the run's Compose folder, never a word of the caller."""
        requests, results = self.root / "start_requests", self.root / "start_results"
        written = f"START_REQUESTS_ACCESS_DIR=/earlier\nSTART_RESULTS_ACCESS_DIR={results}\nSTART_REQUESTS_ACCESS_DIR={requests}\n"
        (self.root / "host.env").write_text(written)
        declared = {"STACK_COMPOSE_DIRECTORY": str(self.root), docker_gate.PROJECT_VARIABLE: PROJECT, docker_gate.LOCAL_FOLDER: str(self.root / "local")}
        self.gate.starter(declared=declared, timeout=5)
        context = run_registry.CONTEXT
        words = ["-m", "scripts.stack.host_starter", "--requests", str(requests), "--results", str(results)]
        environment = {"PATH": context.path, "HOME": context.home, "DOCKER_HOST": HOST, **declared}
        self.assertEqual([(PYTHON, words, environment)], [entry for entry in self.launcher.started if entry[0] != "docker"])

    def test_the_ownership_reads_of_the_host_starter_count_against_its_limit(self) -> None:
        """The reads before the start take part of the caller's time: the starter gets what is left, and it does not start when nothing is left."""
        folders = "START_REQUESTS_ACCESS_DIR=/synthetic/requests\nSTART_RESULTS_ACCESS_DIR=/synthetic/results\n"
        (self.root / "host.env").write_text(folders)
        declared = {"STACK_COMPOSE_DIRECTORY": str(self.root), docker_gate.PROJECT_VARIABLE: PROJECT, docker_gate.LOCAL_FOLDER: str(self.root / "local")}
        clock, given = [100.0], []

        def read(_gate: object, project: str, verb: str, services: object) -> list[run_registry.Entry]:
            clock[0] += 0.75
            return []

        def started(_gate: object, _program: str, _words: object, _environment: object, *, timeout: float, cwd: Path) -> CompletedProcess[str]:
            given.append(timeout)
            return CompletedProcess([], 0, "", "")

        with (
            mock.patch("time.monotonic", lambda: clock[0]),
            mock.patch.object(docker_gate.Gate, "touched", read),
            mock.patch.object(docker_gate.Gate, "_started", started),
        ):
            self.gate.starter(declared=declared, timeout=5)
            self.assertEqual([3.5], given)
            with self.assertRaises(TimeoutExpired):
                self.gate.starter(declared=declared, timeout=1)
            self.assertEqual([3.5], given)

    def test_the_words_of_the_capacity_sampler_s_two_starts(self) -> None:
        runner: Any = import_runner("capacity_probe")
        output = self.root / "samples.jsonl"

        def launch(program: str, words: Any, **options: Any) -> CompletedProcess[str]:
            self.launcher(program, words, **options)
            for name in ("out.txt", "err.txt"):
                (self.root / name).write_text("")
            output.write_text(json.dumps({"kind": "header"}) + "\n" + json.dumps({"kind": "end"}) + "\n")
            return CompletedProcess(words, 0, "0\n", "")

        run = types.SimpleNamespace(record=mock.MagicMock(), registry=self.registry)
        with mock.patch.object(runner, "run_command", launch), mock.patch.object(runner, "start_target", return_value=("synthetic", True)):
            runner.run_cases(run, self.root)
        (shell, shell_words), again = self.started()
        self.assertEqual(("/bin/sh", ["-c"]), (shell, shell_words[:1]))
        written = (
            f"{PYTHON} -B -m scripts.stack.capacity_sampler --output {output} --interval-seconds 5 --max-seconds 300 "
            f"> {self.root}/out.txt 2> {self.root}/err.txt & pid=$!; "
            f'i=0; until [ "$({{ wc -l < {output}; }} 2>/dev/null || echo 0)" -ge 5 ] || [ $i -ge 600 ]; do i=$((i+1)); sleep 0.2; done; '
            "kill -INT $pid; wait $pid; echo $?"
        )
        # The runner of round 8 wrote its own interpreter's path (``sys.executable``), which is the same program by another path of the project's environment.
        first, *rest = shlex.split(shell_words[1])
        self.assertIn(first, (PYTHON, sys.executable))
        self.assertEqual(shlex.split(written)[1:], rest)
        self.assertEqual((PYTHON, ["-B", "-m", "scripts.stack.capacity_sampler", "--output", str(output), "--max-seconds", "1"]), again)

    def test_the_words_of_a_stop_a_kill_and_each_removal(self) -> None:
        entry = self.launched_container()
        self.gate.stop(entry, 7, timeout=5)
        self.gate.kill(entry, timeout=5)
        cleaner = run_registry.Cleaner(self.registry, self.gate.apart(5))
        self.engine.held[("container", entry.name)] = {run_registry.RUN_LABEL: RUN}
        self.assertTrue(cleaner.stop(entry))
        self.assertTrue(cleaner.remove(entry))
        names = {"container": entry.name}
        for held in self.registry.entries("container"):
            if held is not entry:
                cleaner.remove(held)
        for kind in ("network", "volume"):
            made = self.registry.add(kind, run_registry.launch_name(self.registry, f"synthetic-{kind}"))
            self.registry.clear(made)
            self.engine.add(kind, made.name, made.label)
            self.assertTrue(cleaner.remove(made))
            names[kind] = made.name
        acts = [words for words in self.launcher.docker_words() if words[0] in ("stop", "kill", "rm") or words[1:2] == ["rm"]]
        expected = [
            ["stop", "--time", "7", names["container"]],
            ["kill", names["container"]],
            ["stop", "--time", "30", names["container"]],
            ["rm", "--force", "--volumes", names["container"]],
            ["network", "rm", names["network"]],
            ["volume", "rm", names["volume"]],
        ]
        self.assertEqual(expected, [words for words in acts if words[-1] in names.values()])
        # An image tag has no removal in a run: the operator's prune command removes it (``tests.fast.image_tag``).
        with self.assertRaises(ValueError):
            cleaner.remove(self.registry.add("image", run_registry.launch_name(self.registry, "synthetic-image")))

    def test_the_words_of_each_compose_command_that_stops_or_removes(self) -> None:
        """The last command of each is the caller's own words after the gate's daemon, whatever the gate read before it."""
        project = ["compose", "--project-name", PROJECT]
        for words in (["stop", "web"], ["kill", "store"], ["restart", "web"], ["rm", "--stop", "--force", "store"], ["down", "--timeout", "30"]):
            with self.subTest(words=words):
                self.launcher.started.clear()
                self.compose_command(*words)
                self.assertEqual([*project, *words], self.launcher.docker_words()[-1])

    def test_the_words_of_the_restart_of_the_run_s_own_broker(self) -> None:
        runner: Any = import_runner("stream_features")
        stack = object.__new__(runner.StreamStack)
        stack.registry, stack.project, stack.containers, stack.env = self.registry, PROJECT, {}, {}
        broker = stack.container_entry(f"{PROJECT}-kafka-1")
        self.registry.clear(broker)
        self.engine.add("container", broker.name, LABEL, running=True)
        identity = "a" * 64

        def launch(program: str, words: Any, **options: Any) -> CompletedProcess[str]:
            running = str(broker.name in self.engine.running).lower()
            states = {runner.BROKER_STATE_FORMAT: f"{identity} {running}\n", runner.BROKER_HEALTH_FORMAT: f"{identity} true healthy\n"}
            state = next((states[word] for word in words if word in states), None)
            return self.launcher(program, words, **options) if state is None else CompletedProcess(words, 0, state, "")

        # The stack's own commands start through the launcher of the module that it extends.
        with mock.patch.object(runner, "run_command", launch), mock.patch.object(import_runner("stack_replay"), "run_command", launch):
            stack.stop_broker(60)
            stack.start_broker(60)
        sent = [words for words in self.launcher.docker_words() if words[0] in ("stop", "start")]
        self.assertEqual([["stop", "--time", str(runner.BROKER_STOP_SECONDS), broker.name], ["start", broker.name]], sent)


# What R2 rests on: the networks that a project's commands can make are of the run's record before its first command.


@unittest.skipUnless(present("stack_groups"), "the runners are not on this computer")
class TheNetworksOfEachProject(GateRun):
    # The services of each runner's own project, with the name of the runner's tuple that holds them.
    TRACKED = {
        "stack_dagster": "SCRATCH_SERVICES",
        "stack_jobs_records": "SCRATCH_SERVICES",
        "stack_kafka": "SERVICES",
        "stack_monitoring": "SERVICES",
        "stack_nessie": "SERVICES",
        "stack_openbao": "SERVICES",
        "stack_postgres": "SERVICES",
    }
    STACKS = {"stack_replay": "Stack", "stream_features": "StreamStack", "stream_host": "HostStack"}

    @staticmethod
    def made(project: str, files: list[Path], services: Any) -> set[str]:
        """The networks that Compose makes for ``services``, read here from the files apart from the code under test: each one that a service joins, the default
        one for a service that names none, and none that is external."""
        documents = [yaml.safe_load(path.read_text()) for path in files]
        networks = {name: spec or {} for document in documents for name, spec in (document.get("networks") or {}).items()}
        definitions = {name: spec for document in documents for name, spec in (document.get("services") or {}).items()}
        joined = {name for service in services for name in (definitions[service].get("networks") or ["default"])}
        return {f"{project}_{name}" for name in joined if not networks.get(name, {}).get("external")}

    def registered(self, project: str) -> set[str]:
        return {entry.name for entry in docker_gate.project_entries(self.registry, project) if entry.kind == "network"}

    def test_a_runner_of_the_tracked_files_registers_each_network_of_its_project(self) -> None:
        files = [ROOT / "compose" / "compose.yml", *sorted((ROOT / "compose" / "services").glob("*.yml"))]
        for name, held in self.TRACKED.items():
            with self.subTest(runner=name):
                runner: Any = import_runner(name)
                project = run_registry.launch_name(self.registry, name)
                services = getattr(runner, held)
                run_registry.register_project(self.registry, ROOT / "compose", project, services)
                self.assertEqual({f"{project}_default"}, self.made(project, files, services))
                self.assertEqual(self.made(project, files, services), self.registered(project))

    def test_a_stack_of_its_own_file_registers_each_network_of_its_project(self) -> None:
        for name, cls_name in self.STACKS.items():
            with self.subTest(runner=name):
                cls: Any = getattr(import_runner(name), cls_name)
                stack = object.__new__(cls)
                stack.registry, stack.project, stack.containers = self.registry, run_registry.launch_name(self.registry, name), {}
                stack.register_project()
                services = [*stack.STARTED, *stack.ONE_OFFS] if name != "stream_host" else import_runner(name).BATCH_SERVICES
                self.assertEqual(self.made(stack.project, [stack.compose_file], services), self.registered(stack.project))

    def test_the_groups_and_the_gateway_register_each_network_of_their_project(self) -> None:
        groups_runner: Any = import_runner("stack_groups")
        groups = object.__new__(groups_runner.Groups)
        groups.registry, groups.project, groups.compose = self.registry, run_registry.launch_name(self.registry, "stack_groups"), ROOT / "compose"
        groups.register(["postgres"])
        self.assertEqual({f"{groups.project}_default"}, self.registered(groups.project))
        caddy_runner: Any = import_runner("stack_caddy")
        text = caddy_runner.override_text("192.0.2.1", "synthetic", {})
        networks = yaml.safe_load(text.rpartition("\nnetworks:\n")[2])
        self.assertEqual({True}, {spec.get("external") for spec in networks.values()}, "the gateway's project makes no network of its own")

    def test_each_one_off_without_dependencies_names_a_project_of_the_record(self) -> None:
        """Every ``run --no-deps`` of the runners: the stacks' one path for one-offs (``one_off``) and the gateway's refusal cases."""
        callers = {
            path.stem
            for path in E2E.glob("*.py")
            if path.stem in launch_scan.GATE_RUNNERS and '"--no-deps", "-T"' in path.read_text().replace('"-T", "--no-deps"', '"--no-deps", "-T"')
        }
        self.assertEqual({"stack_caddy", "stack_replay", "stream_features", "stream_host"}, callers)
        for name, cls_name in self.STACKS.items():
            with self.subTest(runner=name):
                runner: Any = import_runner(name)
                stack = object.__new__(getattr(runner, cls_name))
                stack.registry, stack.containers, stack.env, stack.one_offs = self.registry, {}, {}, 0
                stack.project = run_registry.launch_name(self.registry, name.replace("_", "-"))
                stack.compose_words = lambda *_, project=stack.project, **__: ["compose", "--project-name", project]
                stack.check_plant = lambda *_: None
                stack.register_project()
                self.launcher.started.clear()
                replay: Any = import_runner("stack_replay")
                with mock.patch.object(runner, "run_command", self.launcher), mock.patch.object(replay, "run_command", self.launcher):
                    stack.one_off("--rm", "--no-deps", "-T", "replay", "synthetic")
                sent = [word for word in self.launcher.started[-1][1] if word in ("--no-deps", stack.project)]
                self.assertEqual([stack.project, "--no-deps"], sent)
                self.assertTrue(docker_gate.recorded_project(self.registry, stack.project))
        source = (E2E / "stack_caddy.py").read_text()
        self.assertTrue(
            'entry = local.one_off(f"{run_registry.COMPOSE_LABEL}={local.project}")\n' in source, "the runner's one-off entry is not written as listed"
        )
        self.assertTrue(
            'words = ("--progress", "quiet", "run", "--rm", "--no-deps", "-T", "--name", entry.name' in source,
            "the runner's one-off words are not written as listed",
        )


# Invariant 4: what each kind can do.


class TheActsOfEachKind(GateRun):
    def test_a_verb_that_its_kind_does_not_have_starts_nothing(self) -> None:
        for kind in ("volume", "network", "image"):
            name = f"synthetic-{RUN}-{kind}"
            entry = self.registry.add(kind, name)
            self.registry.clear(entry)
            self.engine.add(kind, name, entry.label)
            self.engine.add("container", name, entry.label, running=True)
            attempts: dict[str, Callable[[], object]] = {
                "stop": partial(self.gate.stop, entry, 5, timeout=5),
                "kill": partial(self.gate.kill, entry, timeout=5),
                "cleaner's stop": partial(self.gate.destroy, entry, "stop", timeout=5),
                "cleaner's kill": partial(self.gate.destroy, entry, "kill", timeout=5),
                "pause": partial(self.gate.destroy, entry, "pause", timeout=5),
            }
            for act, attempt in attempts.items():
                with self.subTest(kind=kind, act=act), self.assertRaises(docker_gate.GateRefused):
                    attempt()
            self.assertIn(name, self.engine.running, "a container that only shares the name was stopped")
        self.nothing_started()

    def test_a_resource_that_is_no_docker_resource_has_no_act(self) -> None:
        for kind in ("tag", "pod", "branch"):
            with self.subTest(kind=kind):
                self.assertFalse(any(kind in kinds for kinds in run_registry.ACTS.values()))

    def test_only_act_words_writes_an_act(self) -> None:
        """The first words of a stop, a kill, a start and a removal are literals of ``run_registry.act_words`` and of the removals that it reads, and nowhere
        else: no list of the shared modules or of a runner on the gate starts with one, and no form of the table is one. What a runner's call of the gate
        starts with, the table test reads (``TheTablesAgainstTheSources``)."""
        self.assertEqual(set(), {form for form in docker_gate.FORMS if {"stop", "kill", "rm", "start"} & set(form)})
        shared = [ROOT / "tests" / "fast" / f"{name}.py" for name in ("docker_gate", "run_registry", "admitted_launch", "run_minimal")]
        for path in [*shared, *(E2E / f"{name}.py" for name in launch_scan.GATE_RUNNERS if present(name))]:
            tree = ast.parse(path.read_text())
            allowed = {
                node
                for part in tree.body
                if (isinstance(part, ast.FunctionDef) and part.name == "act_words")
                or (isinstance(part, ast.Assign | ast.AnnAssign) and "REMOVALS" in ast.unparse(part)[:12])
                for node in ast.walk(part)
            }
            found = [
                node.lineno
                for node in ast.walk(tree)
                if isinstance(node, ast.List)
                and node not in allowed
                and [one.value for one in node.elts if isinstance(one, ast.Constant)][:2] != []
                and (first := [one.value if isinstance(one, ast.Constant) else None for one in node.elts])
                and (first[0] in ("stop", "kill", "rm", "start") or (first[0] in run_registry.DOCKER_KINDS and first[1:2] == ["rm"]))
                # ``rm`` of the host over SSH: no Docker word.
                and first[:2] != ["rm", "-rf"]
            ]
            with self.subTest(module=path.stem):
                self.assertEqual([], found)


class TheConfirmedContainer(GateRun):
    """A container that the run did not make is stopped and started only as the exact container that the owner confirmed for this run."""

    IDENTITY = "c" * 64

    def setUp(self) -> None:
        super().setUp()
        self.shown = CompletedProcess(["docker"], 0, f"{self.IDENTITY}\n", "")
        self.sent: list[list[str]] = []

        def launch(program: str, words: Any, **_: Any) -> CompletedProcess[str]:
            self.assertEqual(("sudo", ["-n", "docker", "--host", HOST]), (program, words[:4]))
            self.sent.append(list(words[4:]))
            return self.shown if words[4] == "inspect" else CompletedProcess(words, 0, "", "")

        self.enterContext(mock.patch.object(sys.modules[MODULE], "run_command", launch))

    def acts(self) -> list[list[str]]:
        return [words for words in self.sent if words[0] != "inspect"]

    def refused(self, verb: str, target: run_registry.Confirmed) -> None:
        with self.assertRaises(docker_gate.GateRefused) as raised:
            self.gate.confirmed(verb, target, timeout=5, sudo=True)
        self.assertEqual(docker_gate.CONFIRMATION_REFUSED, str(raised.exception))
        self.assertIn(docker_gate.CONFIRMATION_REFUSED, docker_gate.report(self.registry.state))
        self.assertEqual([], self.acts())

    def test_only_a_confirmed_identity_and_only_a_stop_and_a_start(self) -> None:
        target = run_registry.Confirmed(self.IDENTITY)
        self.refused("stop", target)
        self.refused("start", target)
        self.assertEqual(target, self.registry.state.confirm(self.IDENTITY))
        self.refused("stop", run_registry.Confirmed("d" * 64))
        for verb in ("kill", "remove", "rm", "restart"):
            self.refused(verb, target)
        self.assertEqual([], self.sent)
        self.gate.confirmed("stop", target, timeout=5, sudo=True)
        self.gate.confirmed("start", target, timeout=5, sudo=True)
        read = ["inspect", "--format", "{{.Id}}", self.IDENTITY]
        self.assertEqual([read, ["stop", self.IDENTITY], read, ["start", self.IDENTITY]], self.sent)

    def test_an_engine_that_does_not_show_exactly_the_identity_refuses(self) -> None:
        target = self.registry.state.confirm(self.IDENTITY)
        for code, out, err in ((1, "", ""), (0, "", ""), (0, f"{'d' * 64}\n", ""), (0, f"{self.IDENTITY}\n", "warning"), (0, f"{self.IDENTITY}\nx\n", "")):
            with self.subTest(code=code, out=out, err=err):
                self.shown = CompletedProcess(["docker"], code, out, err)
                self.refused("stop", target)

    def test_a_confirmed_container_is_named_by_its_full_id(self) -> None:
        for identity in ("", "kafka", "c" * 12, "C" * 64, "c" * 65, f"{'c' * 64}\n"):
            with self.subTest(identity=identity), self.assertRaises(ValueError):
                self.registry.state.confirm(identity)

    def test_a_confirmation_goes_with_the_state_of_the_run(self) -> None:
        target = self.registry.state.confirm(self.IDENTITY)
        self.registry.join(run_registry.GateState())
        self.assertIn(target, self.registry.state.confirmed)

    def test_the_broker_restart_sends_the_confirmed_identity(self) -> None:
        if not present("deployed_faults"):
            self.skipTest("the runners are not on this computer")
        for path in E2E.glob("*.py"):
            calls = [node for node in ast.walk(ast.parse(path.read_text())) if isinstance(node, ast.Attribute) and node.attr == "confirm"]
            expected = 1 if path.stem == "deployed_faults" else 0
            self.assertEqual(expected, len([node for node in calls if ast.unparse(node.value).endswith("state")]), path.stem)


class TheRecordedIdentity(GateRun):
    """An act by the full ID that the run recorded reaches exactly that container: never a later one that took its name."""

    IDENTITY = "c" * 64

    def setUp(self) -> None:
        super().setUp()
        self.entry = self.launched_container()
        self.shown = CompletedProcess(["docker"], 0, f"{self.IDENTITY}\n", "")
        self.sent: list[list[str]] = []

        def launch(program: str, words: Any, **options: Any) -> CompletedProcess[str]:
            bare = list(words[2:])
            self.sent.append(bare)
            if "{{.Id}}" in bare or bare[0] in ("create", "start", "restart", "stop", "rm"):
                return self.shown if bare[0] in ("inspect", "create") else CompletedProcess(bare, 0, "", "")
            return self.launcher(program, words, **options)

        self.enterContext(mock.patch.object(sys.modules[MODULE], "run_command", launch))

    def acts(self) -> list[list[str]]:
        return [words for words in self.sent if words[0] in ("start", "restart", "stop", "rm")]

    def test_a_restart_names_the_recorded_id_only_when_the_engine_shows_exactly_it(self) -> None:
        self.gate.act("restart", self.entry, timeout=5, identity=self.IDENTITY)
        self.assertEqual([self.IDENTITY], [words[-1] for words in self.acts()])
        self.sent.clear()
        for code, out, err in ((1, "", ""), (0, f"{'d' * 64}\n", ""), (0, f"{self.IDENTITY}\n", "warning"), (0, self.IDENTITY, "")):
            with self.subTest(code=code, out=out, err=err), self.assertRaises(docker_gate.GateRefused):
                self.shown = CompletedProcess(["docker"], code, out, err)
                self.gate.act("restart", self.entry, timeout=5, identity=self.IDENTITY)
        self.assertEqual([], self.acts())

    def test_the_cleaner_s_stop_and_removal_name_the_recorded_id(self) -> None:
        self.registry.retire(self.entry, removed=True)
        for verb in ("stop", "remove"):
            self.gate.destroy(self.entry, verb, timeout=5, identity=self.IDENTITY)
        self.assertEqual([self.IDENTITY] * 2, [words[-1] for words in self.acts()])

    def test_a_one_off_starts_only_by_the_id_that_its_create_answered(self) -> None:
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.attach(self.entry, self.IDENTITY, timeout=5)
        self.gate.create(self.entry, ["create", "--name", self.entry.name, "--label", self.entry.label, "synthetic"], timeout=5)
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.attach(self.entry, "d" * 64, timeout=5)
        self.assertEqual([], self.acts())
        self.gate.attach(self.entry, self.IDENTITY, timeout=5)
        self.assertEqual([["start", "--attach", self.IDENTITY]], self.acts())


# Rule R2: one function returns what a Compose verb or a group action touches, each name proved; the refusal and the retirement read that value.


class WhatACommandTouches(OwnProject):
    """What the engine lists of the project is the run's own by its record and its owner, for each kind that the command's row names, else nothing is sent. What
    the record holds and the engine does not list is not there: it refuses nothing, and a removal retires it with the rest."""

    COMMANDS = {
        "down": ["down", "--timeout", "30"],
        "kill": ["kill", "web"],
        "restart": ["restart", "web"],
        "rm": ["rm", "--stop", "--force", "web"],
        "run": ["run", "--rm", "--no-deps", "web"],
        "start": ["start", "web"],
        "stop": ["stop"],
        "up": ["up", "--detach"],
    }

    def group(self, action: str, *, make: bool = True) -> None:
        only = ["web"] if action == "down" else None
        self.gate.group(action, "synthetic", make=make, declared={docker_gate.PROJECT_VARIABLE: PROJECT}, only=only, timeout=5)

    def rows(self) -> dict[str, tuple[tuple[str, ...], Callable[[], None]]]:
        """Each row that can change something, by its verb or its group action: the kinds of the row and a command of it."""
        compose = {verb: (kinds, partial(self.compose_command, *self.COMMANDS[verb])) for verb, (act, kinds) in docker_gate.EFFECTS.items() if act != "read"}
        groups = {f"group {action}": (docker_gate.EFFECTS[verb][1], partial(self.group, action)) for action, verb in docker_gate.GROUP_ACTIONS.items()}
        return {**compose, **groups}

    def changing(self) -> list[list[str]]:
        """What was sent but the gate's own reads."""
        read = [["ps", "--all"], ["network", "ls"], ["container", "inspect"], ["network", "inspect"]]
        return [words for _, words, _ in self.launcher.started if words[2:4] not in read]

    def test_the_rows_are_docker_s_effects_of_each_verb(self) -> None:
        both, containers = ("container", "network"), ("container",)
        expected = {
            **dict.fromkeys(("config", "exec", "logs", "port", "ps"), ("read", ())),
            **dict.fromkeys(("run", "up"), ("start", both)),
            "start": ("start", containers),
            **dict.fromkeys(("kill", "restart", "stop"), ("stop", containers)),
            "rm": ("remove", containers),
            "down": ("remove", both),
        }
        self.assertEqual(expected, docker_gate.EFFECTS)
        self.assertEqual(set(self.COMMANDS), {verb for verb, (act, _) in docker_gate.EFFECTS.items() if act != "read"})
        # ``make group-down`` stops the services of the group (``scripts.stack.groups.stop_arguments``) and removes nothing: its row is that of a stop.
        self.assertEqual({"up": "up", "down": "stop"}, docker_gate.GROUP_ACTIONS)
        stops = (ROOT / "scripts" / "stack" / "groups.py").read_text()
        self.assertIn('compose_arguments(settings, group, "stop", "--timeout"', stops)
        # The other places of the word are the command line's rule that only a ``down`` takes ``--only`` and the action of a request to the host starter, whose
        # own stop is that of a group command.
        for other in ('("up", "down")', 'arguments.action != "down"', 'ask_starter(settings.starter, "down"'):
            stops = stops.replace(other, "")
        self.assertNotIn('"down"', stops)
        self.assertIn("stop_compose(settings, limits, group, keep, log)", (ROOT / "scripts" / "stack" / "host_starter.py").read_text())

    def test_each_effect_row_is_proved_for_each_kind(self) -> None:
        for name, (kinds, attempt) in self.rows().items():
            for kind in kinds:
                registered = f"{PROJECT}-{name.replace(' ', '-')}-{kind}"
                self.registry.add(kind, registered, LABEL)
                for case, found in (("a registered name that the run does not own", registered), ("a name that the run did not register", f"other-{kind}")):
                    self.engine.add(kind, found, LABEL)
                    self.launcher.started.clear()
                    with self.subTest(row=name, kind=kind, case=case):
                        with self.assertRaises(docker_gate.GateRefused) as raised:
                            attempt()
                        self.assertEqual(docker_gate.OWNERSHIP_REFUSED, str(raised.exception))
                        self.assertEqual([], self.changing())
                        self.assertEqual([], [entry for entry in self.registry.entries() if self.registry.retired(entry)])
                    del self.engine.held[(kind, found)]

    def test_a_registered_name_that_the_engine_does_not_list_refuses_nothing(self) -> None:
        self.registry.add("container", f"{PROJECT}-not-there", LABEL)
        for name, (_, attempt) in self.rows().items():
            if name not in ("rm", "down"):
                with self.subTest(row=name):
                    self.launcher.started.clear()
                    attempt()
                    self.assertEqual(1, len(self.changing()))

    def test_a_listing_that_is_no_whole_answer_refuses(self) -> None:
        self.engine.broken_listing = True
        for name, (_, attempt) in self.rows().items():
            with self.subTest(row=name), self.assertRaises(docker_gate.GateRefused):
                attempt()
        self.assertEqual([], self.changing())

    def test_a_one_off_that_goes_between_the_listing_and_its_owner_s_read_refuses_nothing(self) -> None:
        """Two one-offs of one project run at once (replay's race case), and Docker removes each as it exits (``--rm``)."""
        entry = self.registry.add("container", f"{PROJECT}-one-off", LABEL)
        self.registry.clear(entry)
        self.engine.add("container", entry.name, LABEL)
        plain = self.engine.apart

        def apart(words: list[str]) -> tuple[int, str, str]:
            if words[:2] == ["container", "inspect"] and words[-1] == entry.name:
                self.engine.held.pop(("container", entry.name), None)
            return plain(words)

        with mock.patch.object(self.engine, "apart", apart):
            self.compose_command(*self.COMMANDS["run"])
        self.assertEqual(1, len(self.changing()))
        self.assertEqual([], self.registry.state.refusals)

    def second_listing(self, name: str) -> list[list[str]]:
        """What a ``down`` sends when a registered one-off ends after the first listing and the second one shows ``name`` in its place."""
        entry = self.registry.add("container", f"{PROJECT}-one-off", LABEL)
        self.registry.clear(entry)
        listed, plain = iter([f"{entry.name}\n", f"{name}\n"]), self.engine.apart

        def apart(words: list[str]) -> tuple[int, str, str]:
            return (0, next(listed), "") if words[:2] == ["ps", "--all"] else plain(words)

        with mock.patch.object(self.engine, "apart", apart), self.assertRaises(docker_gate.GateRefused) as raised:
            self.compose_command(*self.COMMANDS["down"])
        self.assertEqual(docker_gate.OWNERSHIP_REFUSED, str(raised.exception))
        self.assertEqual([], [each for each in self.registry.entries("container") if self.registry.retired(each)])
        return self.changing()

    def test_a_name_that_only_the_second_listing_shows_refuses_when_the_run_did_not_register_it(self) -> None:
        self.assertEqual([], self.second_listing("synthetic-other"))

    def test_a_registered_name_that_only_the_second_listing_shows_refuses_without_its_proof(self) -> None:
        entry = self.registry.add("container", f"{PROJECT}-second", LABEL)
        self.registry.clear(entry)
        self.assertEqual([], self.second_listing(entry.name))

    def test_a_name_that_the_run_did_not_register_refuses_also_when_it_goes_right_after(self) -> None:
        listed = iter(["synthetic-other\n", ""])
        plain = self.engine.apart

        def apart(words: list[str]) -> tuple[int, str, str]:
            return (0, next(listed), "") if words[:2] == ["ps", "--all"] else plain(words)

        with mock.patch.object(self.engine, "apart", apart), self.assertRaises(docker_gate.GateRefused) as raised:
            self.compose_command(*self.COMMANDS["run"])
        self.assertEqual(docker_gate.OWNERSHIP_REFUSED, str(raised.exception))
        self.assertEqual([], self.changing())

    def test_a_down_retires_exactly_what_touched_returned(self) -> None:
        returned: list[list[run_registry.Entry]] = []
        plain = self.gate.touched

        def touched(*given: Any, **options: Any) -> list[run_registry.Entry]:
            returned.append(plain(*given, **options))
            return returned[-1]

        with mock.patch.object(self.gate, "touched", touched):
            self.compose_command("down")
        retired = {entry for entry in self.registry.entries() if self.registry.retired(entry)}
        self.assertEqual([retired], [set(entries) for entries in returned])
        self.assertEqual({(entry.kind, entry.name) for entry in self.project_entries("container", "network")}, {(entry.kind, entry.name) for entry in retired})
        self.assertEqual(3, len(retired))

    def test_a_removal_retires_what_touched_returned_and_computes_nothing_again(self) -> None:
        web = self.entry(WEB)
        for verb in ("down", "rm"):
            with self.subTest(verb=verb), mock.patch.object(self.gate, "touched", return_value=[web]):
                self.compose_command(verb)
                self.assertEqual([web], [entry for entry in self.registry.entries() if self.registry.retired(entry)])

    def test_a_group_down_retires_nothing_since_it_removes_nothing(self) -> None:
        self.group("down")
        self.group("down", make=False)
        self.assertEqual([], [entry for entry in self.registry.entries() if self.registry.retired(entry)])

    def test_the_ownership_reads_of_a_compose_command_use_its_sudo(self) -> None:
        for sudo in (True, False):
            for verb in ("up", "stop", "down"):
                with self.subTest(sudo=sudo, verb=verb):
                    self.launcher.started.clear()
                    self.gate.docker("compose", "--project-name", PROJECT, *self.COMMANDS[verb], timeout=5, sudo=sudo)
                    self.assertGreater(len(self.launcher.started), 3)
                    self.assertEqual({"sudo" if sudo else "docker"}, {program for program, _, _ in self.launcher.started})

    def test_only_touched_and_act_prove_and_only_the_one_loop_retires(self) -> None:
        tree = ast.parse((ROOT / "tests" / "fast" / "docker_gate.py").read_text())
        callers: dict[str, list[str]] = {"owned": [], "retire": []}
        for function in ast.walk(tree):
            if isinstance(function, ast.FunctionDef):
                for node in ast.walk(function):
                    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in callers:
                        callers[node.func.attr].append(function.name)
        self.assertEqual({"owned": ["touched", "act"], "retire": ["check_compose"]}, callers)


# Invariant 2: the run record is read and written in one place each, and a failure of either fails the run for the gate.


class TheRunRecord(OwnProject):
    def refused_from_here(self) -> None:
        self.assertEqual(docker_gate.RECORD_REFUSED, self.registry.state.failed)
        self.launcher.started.clear()
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("ps", timeout=5)
        self.nothing_started()

    def test_any_failed_read_of_the_record_fails_the_gate(self) -> None:
        real = run_registry.Registry.load
        with mock.patch.object(run_registry.Registry, "load", side_effect=[OSError("synthetic transient read error"), real(self.registry.path)]):
            self.assertFalse(self.registry.whole())
        self.assertTrue(self.registry.whole(), "the file reads again")
        self.refused_from_here()

    def test_a_first_line_that_cannot_be_written_fails_the_gate(self) -> None:
        folder = self.root / "later"
        folder.mkdir()
        registry = run_registry.Registry(folder, RUN, create=False)
        with mock.patch.object(run_registry, "create_file", side_effect=OSError("synthetic full disk")), self.assertRaises(run_registry.RegistryWriteError):
            registry.begin()
        self.assertTrue(registry.state.failed)

    def test_the_record_s_file_is_opened_in_one_function_for_its_read_and_one_for_its_writes(self) -> None:
        tree = ast.parse((ROOT / "tests" / "fast" / "run_registry.py").read_text())
        (registry,) = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "Registry"]
        using = {
            part.name
            for part in registry.body
            if isinstance(part, ast.FunctionDef) and any(isinstance(node, ast.Attribute) and ast.unparse(node) == "self.path" for node in ast.walk(part))
        }
        self.assertEqual({"__init__", "begin", "_matches_file", "_write"}, using)
        loads = {
            part.name
            for part in ast.walk(tree)
            if isinstance(part, ast.FunctionDef)
            and any(isinstance(node, ast.Call) and ast.unparse(node.func).endswith(("Registry.load", "cls.load")) for node in ast.walk(part))
        }
        self.assertEqual({"_matches_file", "kept_registry"}, loads, "an earlier run's record is read once, before its registry is the run's")
        # The operator's prune command is no run: it reads the records of finished runs. The two others name the file that a removal of the run folder keeps.
        listed = {
            "image_prune.py": "registry = run_registry.Registry.load(path)",
            "run_minimal.py": "if data_cache.remove_created(folder, keep={folder, folder / run_registry.REGISTRY_FILE, folder / run_registry.JOURNAL_FILE}):",
            "run_save.py": "return {folder, folder / run_registry.REGISTRY_FILE, folder / run_registry.JOURNAL_FILE}",
        }
        for path in [*(ROOT / "tests" / "fast").glob("*.py"), *E2E.glob("*.py")]:
            if not path.name.startswith("test_") and path.name != "run_registry.py":
                with self.subTest(path=path.name):
                    text = path.read_text()
                    if path.name in listed:
                        self.assertEqual(1, text.count(listed[path.name]), "a listed line is no longer there")
                        text = text.replace(listed[path.name], "")
                    self.assertTrue(
                        re.search(r"Registry\.load\(|registry\.path\b|REGISTRY_FILE", text) is None,
                        "a form that belongs to the shared module alone is in this file",
                    )

    def test_an_override_that_does_not_name_the_recorded_container_fails_the_gate(self) -> None:
        override = self.root / "recreate.yml"
        data_cache.write_text(override, admitted_launch.EMPTY_OVERRIDE)
        admitted_launch.launch_recreate(self.registry, self.read, override, PROJECT, "store", lambda: None)
        data_cache.write_text(override, admitted_launch.EMPTY_OVERRIDE)
        with self.assertRaises(run_registry.RecordUnread):
            admitted_launch.recreated(self.registry, override, "store")
        self.refused_from_here()

    def test_a_record_failure_cannot_be_made_without_a_state(self) -> None:
        """Rule R3: the error of a failed read or write of the record fails the run as it is made, so no raise site can forget it."""
        for family in (run_registry.RegistryWriteError, run_registry.RecordUnread):
            with self.subTest(family=family.__name__):
                with self.assertRaises(TypeError):
                    cast(Any, family)("synthetic")
                state = run_registry.GateState()
                self.assertEqual("synthetic", str(family(state, "synthetic")))
                self.assertEqual((run_registry.RECORD_REFUSED, [run_registry.RECORD_REFUSED]), (state.failed, state.refusals))
        below: dict[str, bool] = {}
        for path in [*(ROOT / "tests" / "fast").glob("*.py"), *E2E.glob("*.py")]:
            for node in ast.walk(ast.parse(path.read_text())):
                if isinstance(node, ast.ClassDef) and any(ast.unparse(base).endswith(("RegistryWriteError", "RecordUnread")) for base in node.bases):
                    below[node.name] = any(isinstance(part, ast.FunctionDef) and part.name in ("__init__", "__new__") for part in node.body)
                for block in (getattr(node, name, None) for name in ("body", "orelse", "finalbody")):
                    for before, after in zip(block, block[1:], strict=False) if isinstance(block, list) else ():
                        by_hand = ast.unparse(before).endswith(".fail()") and isinstance(after, ast.Raise) and after.exc is not None
                        self.assertFalse(by_hand, f"{path.name}:{before.lineno} fails the run by hand before its raise")
        self.assertEqual({"RecordUnread": False}, below, "a class of the family has a constructor of its own")

    def test_an_override_that_does_not_read_back_stops_the_run(self) -> None:
        override = self.root / "recreate.yml"
        data_cache.write_text(override, admitted_launch.EMPTY_OVERRIDE)
        real = run_registry.Registry.name_in_override
        sent: list[str] = []

        def changed(registry: run_registry.Registry, entry: run_registry.Entry, project: str, service: str, file: Path) -> None:
            real(registry, entry, project, service, file)
            file.write_text(yaml.safe_dump({"services": {service: {"container_name": f"{PROJECT}-another"}}}))

        with mock.patch.object(run_registry.Registry, "name_in_override", changed), self.assertRaises(run_registry.RecordUnread):
            admitted_launch.launch_recreate(self.registry, self.read, override, PROJECT, "store", lambda: sent.append("recreate"))
        self.assertEqual([], sent)
        self.refused_from_here()

    def test_a_launch_that_the_seal_refuses_leaves_the_gate_to_the_cleanup(self) -> None:
        """The settlement wait can seal the registry while a launch still runs: that launch's refusal is no failure of the record, so the teardown still
        removes what the run made."""
        self.registry.seal()
        for refused in (lambda: self.registry.add("container", f"{PROJECT}-late", LABEL), lambda: admitted_launch.require_unsealed(self.registry)):
            with self.assertRaises(run_registry.RegistrySealed) as raised:
                refused()
            self.assertNotIsInstance(raised.exception, run_registry.RegistryWriteError | OSError | RuntimeError)
        self.assertEqual(("", []), (self.registry.state.failed, self.registry.state.refusals))
        self.gate.docker("ps", timeout=5)
        self.assertEqual(1, len(self.launcher.started))


# Invariants 1 and 3: one state for each run, which every registry of the run shares, and a refusal fails the run.


class OneStateForEachRun(MinimalCase):
    def setUp(self) -> None:
        super().setUp()
        self.launcher = Launcher(Engine())
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", context_on(HOST)))
        self.enterContext(mock.patch.object(sys.modules[MODULE], "run_command", self.launcher))

    def held(self, run: run_minimal.MinimalRun) -> None:
        run.record.check("the case", "control", "it holds", True, flags={"held": True})

    def another_registry(self, name: str) -> Path:
        """The folder ``name`` of a registry beside the run's own, among this process's temporary files: the save layer admits a write there outside the run,
        and none in another run's folder of ``runs``."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="another_registry_"))) / name
        folder.mkdir()
        return folder

    def test_a_teardown_whose_record_read_failed_removes_nothing_and_does_not_pass(self) -> None:
        names = []

        def steps(run: run_minimal.MinimalRun) -> None:
            self.held(run)
            volume = run.registry.add("volume", run_registry.launch_name(run.registry, "synthetic"))
            run.registry.clear(volume)
            self.launcher.engine.add("volume", volume.name, volume.label)
            names.append(volume.name)

        def teardown(run: run_minimal.MinimalRun, _done: run_minimal.Teardown) -> None:
            real = run_registry.Registry.load
            with mock.patch.object(run_registry.Registry, "load", side_effect=[OSError("synthetic transient read error"), real(run.registry.path)]):
                self.assertFalse(run_minimal.passing_so_far(run))
            cleaner = run_registry.Cleaner(run.registry, docker_gate.gate(run.registry, MODULE).apart(5))
            for entry in run.registry.entries("volume"):
                cleaner.remove(entry)

        ran = self.run_it(steps, teardown)
        self.assertIn(("volume", names[0]), self.launcher.engine.held, "the volume is kept")
        self.assertEqual([], destructive(self.launcher.started))
        self.assertNotEqual((0, "pass"), (ran.code, ran.saved["outcome"]))
        self.assertNotEqual("pass", ran.saved["outcome"])
        self.assertEqual([docker_gate.RECORD_REFUSED, f"{docker_gate.LEFT_PREFIX}volume {names[0]}"], ran.saved["gate_report"])

    def test_two_runs_of_one_module_each_report_their_own_refusal(self) -> None:
        def preflight() -> int | None:
            with contextlib.suppress(docker_gate.GateRefused):
                docker_gate.other(MODULE, "synthetic-program", [], timeout=5)
            return None

        for number in (1, 2):
            with self.subTest(run=number):
                ran = self.run_it(self.held, preflight=preflight)
                self.assertEqual([docker_gate.PROGRAM_REFUSED], ran.saved["gate_report"])
                self.assertNotEqual("pass", ran.saved["outcome"])
                self.assertNotEqual(0, ran.code)
        clean = self.run_it(self.held)
        self.assertEqual([], clean.saved["gate_report"], "a refusal of an earlier run is in the report of a later one")
        self.assertEqual("pass", clean.saved["outcome"])

    def process_state(self) -> dict[str, object]:
        """Every list, set and mapping that the gate's module and the registry's hold, and the run context."""
        modules = (docker_gate, run_registry)
        found: dict[str, object] = {
            f"{module.__name__}.{name}": copy.copy(value)
            for module in modules
            for name, value in vars(module).items()
            if isinstance(value, list | set | dict) and not name.startswith("__")
        }
        return {**found, "context": run_registry.CONTEXT, **{name: vars(getattr(docker_gate, name)) for name in ("STARTING", "RECREATING", "ADMITTED")}}

    def test_no_state_of_a_run_is_left_in_the_process(self) -> None:
        def refuse() -> None:
            with contextlib.suppress(docker_gate.GateRefused):
                docker_gate.other(MODULE, "synthetic-program", [], timeout=5)

        def normal(run: run_minimal.MinimalRun) -> None:
            self.held(run)
            docker_gate.gate(run.registry, MODULE).docker("ps", timeout=5)
            refuse()

        def failing(run: run_minimal.MinimalRun) -> None:
            normal(run)
            raise RuntimeError("synthetic")

        def leaving(run: run_minimal.MinimalRun) -> None:
            normal(run)
            raise SystemExit(3)

        with contextlib.suppress(docker_gate.GateRefused):
            # The first use of each thread's own mark.
            docker_gate.gate(run_registry.Registry(self.another_registry("first_use"), RUN), MODULE).docker("ps", timeout=5)
        before = self.process_state()
        for case, steps in {"normal": normal, "an error": failing, "an exit": leaving}.items():
            with self.subTest(case=case):
                with contextlib.suppress(SystemExit):
                    self.run_it(steps)
                self.assertEqual(before, self.process_state())
        self.assertEqual([], docker_gate.RUNNING)

    def test_a_second_run_inside_a_run_is_refused(self) -> None:
        def nested(run: run_minimal.MinimalRun) -> None:
            self.held(run)
            with self.assertRaises(RuntimeError), docker_gate.running(run_registry.GateState()):
                self.fail("a second run began")
            self.assertEqual([run.state], docker_gate.RUNNING)

        self.assertEqual("pass", self.run_it(nested).saved["outcome"])

    def test_a_teardown_registry_shares_the_run_s_state(self) -> None:
        for failing in ("the run's", "the kept run's"):
            with self.subTest(registry=failing):
                folder = self.another_registry(f"20261222T000000Z_synthetic_kept_{len(failing)}")
                kept = run_registry.Registry(folder, "a1b2c3")

                def steps(run: run_minimal.MinimalRun, kept: run_registry.Registry = kept, failing: str = failing) -> None:
                    self.held(run)
                    run.report_on(kept)
                    gates = [docker_gate.gate(registry, MODULE) for registry in (run.registry, kept)]
                    for gate in gates:
                        gate.docker("ps", timeout=5)
                    broken = run.registry if failing == "the run's" else kept
                    with mock.patch.object(run_registry.Registry, "load", side_effect=OSError("synthetic")):
                        self.assertFalse(broken.whole())
                    self.launcher.started.clear()
                    for gate in gates:
                        with self.assertRaises(docker_gate.GateRefused):
                            gate.docker("ps", timeout=5)
                    self.assertEqual([], self.launcher.started)

                ran = self.run_it(steps)
                self.assertEqual([docker_gate.RECORD_REFUSED], ran.saved["gate_report"])
                self.assertNotEqual("pass", ran.saved["outcome"])

    def test_a_registry_that_the_teardown_reads_with_no_gate_shares_the_run_s_state(self) -> None:
        folder = self.another_registry("20261222T000000Z_synthetic_kept")
        kept = run_registry.Registry(folder, "a1b2c3")

        def steps(run: run_minimal.MinimalRun) -> None:
            self.held(run)
            run.report_on(kept)
            self.assertIs(run.state, kept.state)
            with mock.patch.object(run_registry.Registry, "load", side_effect=OSError("synthetic")):
                self.assertFalse(kept.whole())

        ran = self.run_it(steps)
        self.assertEqual([docker_gate.RECORD_REFUSED], ran.saved["gate_report"])
        self.assertNotEqual("pass", ran.saved["outcome"])

    def test_a_gate_that_a_helper_makes_for_its_own_registry_reports_to_the_run(self) -> None:
        folder = self.another_registry("synthetic_helper")

        def steps(run: run_minimal.MinimalRun) -> None:
            self.held(run)
            gate = docker_gate.gate(run_registry.Registry(folder, "a1b2c3"), MODULE)
            with contextlib.suppress(docker_gate.GateRefused):
                gate.docker("synthetic-form", timeout=5)

        ran = self.run_it(steps)
        self.assertEqual([docker_gate.WORDS_REFUSED], ran.saved["gate_report"])
        self.assertNotEqual("pass", ran.saved["outcome"])


# Invariant 6: a program that starts Docker itself gets no word of the caller but plain names, whole numbers and absolute paths.


class TheTypedStarts(OwnProject):
    declared = {docker_gate.PROJECT_VARIABLE: PROJECT}

    def refused(self, attempts: dict[str, Callable[[], object]]) -> None:
        for case, attempt in attempts.items():
            with self.subTest(case=case), self.assertRaises(docker_gate.GateRefused):
                attempt()
        self.assertEqual([], [words for program, words, _ in self.launcher.started if program != "docker"], "a program that starts Docker was started")

    def test_a_group_start_takes_no_caller_word(self) -> None:
        groups = ("--available-mib", "-f", "synthetic=1", "GROUP=x", "synthetic other", "synthetic;true", "$(synthetic)", "../synthetic", "synthetic\n", "")
        attempts: dict[str, Callable[[], object]] = {
            f"{action} {group!r} by {'make' if make else 'module'}": partial(
                self.gate.group, action, group, make=make, declared=self.declared, only=["web"] if action == "down" else None, timeout=5
            )
            for action in ("up", "down")
            for group in groups
            for make in (True, False)
        }
        for only in (None, [], ["--timeout"], ["web", "x=1"], ["web store"], ["$(synthetic)"], ["../web"], ["web\n"], [""]):
            for make in (True, False):
                attempts[f"a down of only {only!r} by {'make' if make else 'module'}"] = partial(
                    self.gate.group, "down", "synthetic", make=make, declared=self.declared, only=only, timeout=5
                )
        attempts["an up of only one"] = partial(self.gate.group, "up", "synthetic", make=True, declared=self.declared, only=["web"], timeout=5)
        for action in ("restart", "--help", "down up", ""):
            attempts[f"action {action!r}"] = partial(self.gate.group, action, "synthetic", make=True, declared=self.declared, timeout=5)
        for name in ("MAKEFLAGS", "GROUP", "MAKEFILES", "DOCKER_HOST", "LD_PRELOAD", "COMPOSE_FILE"):
            attempts[f"variable {name}"] = partial(self.gate.group, "up", "synthetic", make=True, declared={**self.declared, name: "synthetic"}, timeout=5)
        attempts["a value that make expands"] = lambda: self.gate.group(
            "up", "synthetic", make=True, declared={**self.declared, "STACK_COMPOSE_DIRECTORY": "/synthetic$(shell true)"}, timeout=5
        )
        self.refused(attempts)

    def test_a_guarded_start_needs_the_trial_project_in_the_run_record_too(self) -> None:
        """The start guard creates the services in a trial project first, so what it can leave there is the run's to remove and to read back."""
        alone = run_registry.launch_name(self.registry, "synthetic-alone")
        self.registry.add("container", f"{alone}-web-1", f"{run_registry.COMPOSE_LABEL}={alone}")
        play, values = self.root / "play.yml", self.root / "values.json"

        def deploy(project: object) -> object:
            values.write_text(json.dumps({"compose_stack_project": project}))
            return self.gate.playbook(play, values, cwd=self.root, declared={}, timeout=5)

        attempts: dict[str, Callable[[], object]] = {
            f"up by {'make' if make else 'module'}": partial(
                self.gate.group, "up", "synthetic", make=make, declared={docker_gate.PROJECT_VARIABLE: alone}, timeout=5
            )
            for make in (True, False)
        }
        attempts |= {f"a deploy of {project!r}": partial(deploy, project) for project in (alone, "another-project", None, [PROJECT])}
        self.refused(attempts)
        self.assertEqual({docker_gate.PROJECT_REFUSED}, set(self.registry.state.refusals))
        deploy(PROJECT)
        self.gate.group("up", "synthetic", make=True, declared=self.declared, timeout=5)
        self.assertEqual([PLAYBOOK, "make"], [program for program, _, _ in self.launcher.started if program != "docker"])

    def test_a_host_starter_starts_only_for_the_run_s_own_projects_and_with_the_folders_of_its_settings(self) -> None:
        alone = run_registry.launch_name(self.registry, "synthetic-alone")
        self.registry.add("container", f"{alone}-web-1", f"{run_registry.COMPOSE_LABEL}={alone}")
        whole = "START_REQUESTS_ACCESS_DIR=/synthetic/requests\nSTART_RESULTS_ACCESS_DIR=/synthetic/results\n"
        own = {**self.declared, "STACK_COMPOSE_DIRECTORY": str(self.root)}

        def starter(text: str, declared: dict[str, str]) -> Callable[[], object]:
            def call() -> object:
                (self.root / "host.env").write_text(text)
                return self.gate.starter(declared=declared, timeout=5)

            return call

        attempts = {
            "a project without its trial project": starter(whole, {**own, docker_gate.PROJECT_VARIABLE: alone}),
            "no project": starter(whole, {"STACK_COMPOSE_DIRECTORY": str(self.root)}),
            "no Compose folder": starter(whole, self.declared),
            "a Compose folder without settings": starter(whole, {**own, "STACK_COMPOSE_DIRECTORY": str(self.root / "elsewhere")}),
            "no result folder": starter(whole.splitlines()[0], own),
            "a folder that is no whole path": starter(whole.replace("/synthetic/results", "results"), own),
            "a folder that is an option": starter(whole.replace("/synthetic/results", "--one-offs"), own),
            "another variable": starter(whole, {**own, "STACK_START_REQUESTS": "/synthetic"}),
        }
        self.refused(attempts)
        worker = self.registry.add("container", WORKER, LABEL)
        self.registry.refuse(worker)
        self.refused({"a project with a refused name": starter(whole, own)})

    def test_no_typed_start_takes_words_that_it_does_not_name(self) -> None:
        for name in ("group", "starter", "playbook", "admission", "sampler", "stop", "kill", "destroy", "restart", "create", "attach"):
            kinds = {one.kind for one in inspect.signature(getattr(docker_gate.Gate, name)).parameters.values()}
            with self.subTest(start=name):
                self.assertEqual(set(), kinds & {inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD})

    def test_a_group_down_with_a_refused_worker_starts_nothing_by_make_or_module(self) -> None:
        worker = self.registry.add("container", WORKER, LABEL)
        self.registry.refuse(worker)
        self.engine.add("container", WORKER, LABEL, running=True)
        self.refused(
            {str(make): partial(self.gate.group, "down", "synthetic", make=make, declared=self.declared, only=["web"], timeout=5) for make in (True, False)}
        )
        self.assertEqual([], destructive(self.launcher.started))
        self.assertIn(WORKER, self.engine.running)

    def test_the_admission_command_and_the_sampler_take_no_word_of_another_form(self) -> None:
        limits, output, local = self.root / "limits.yml", self.root / "samples.jsonl", self.root / "local"
        self.refused(
            {
                "group option": lambda: self.gate.admission("--limits", limits, local=local, timeout=5),
                "relative limits": lambda: self.gate.admission("probe", Path("limits.yml"), local=local, timeout=5),
                "relative local folder": lambda: self.gate.admission("probe", limits, local=Path("local"), timeout=5),
                "running option": lambda: self.gate.admission("probe", limits, local=local, running="--x", timeout=5),
                "negative memory": lambda: self.gate.admission("probe", limits, local=local, available_mib=-1, timeout=5),
                "memory as a truth value": lambda: self.gate.admission("probe", limits, local=local, available_mib=True, timeout=5),
                "relative output": lambda: self.gate.sampler(Path("samples"), max_seconds=1, timeout=5),
                "seconds": lambda: self.gate.sampler(output, max_seconds=-1, timeout=5),
                "relative folder": lambda: self.gate.sampler(output, max_seconds=1, interrupted_in=Path("x"), timeout=5),
            }
        )

    def test_a_path_of_the_sampler_s_shell_is_one_word(self) -> None:
        folder = self.root / "a folder; true $(true)"
        folder.mkdir()
        self.gate.sampler(folder / "samples", max_seconds=1, interrupted_in=folder, timeout=5)
        ((program, words, _),) = self.launcher.started
        self.assertEqual("/bin/sh", program)
        self.assertNotIn(
            str(folder),
            words[1].replace(shlex.quote(f"{folder}/samples"), "").replace(shlex.quote(f"{folder}/out.txt"), "").replace(shlex.quote(f"{folder}/err.txt"), ""),
        )

    def test_a_deploy_takes_no_file_that_gives_it_another_docker_command_or_program(self) -> None:
        values, tools = self.root / "values.json", self.root / "bin"
        tools.mkdir()
        play = self.root / "play.yml"

        def deploy(text: str, **changed: Any) -> Callable[[], object]:
            def call() -> object:
                values.write_text(text)
                options: dict[str, Any] = {"cwd": self.root, "declared": {}, "timeout": 5, **changed}
                return self.gate.playbook(play, values, **options)

            return call

        def with_tool(name: str) -> Callable[[], object]:
            def call() -> object:
                (tools / name).write_text("")
                try:
                    return deploy("{}", path_first=tools)()
                finally:
                    (tools / name).unlink()

            return call

        attempts = {
            "a Docker command by its path": deploy('{"compose_stack_docker_command": "/usr/bin/docker"}'),
            "a wrapped Docker command": deploy('{"compose_stack_command": ["nice", "docker", "compose"]}'),
            "a daemon": deploy('{"compose_stack_command": ["docker", "-Hunix:///synthetic", "compose"]}'),
            "no JSON": deploy("compose_stack_command: x"),
            "no object": deploy("[]"),
            "a variable": deploy("{}", declared={"ANSIBLE_CONFIG": "/synthetic"}),
            **{f"a tool named {name}": with_tool(name) for name in ("docker", "python3", "env", "sh")},
        }
        self.refused(attempts)

    def test_no_caller_reaches_the_gate_s_own_starts(self) -> None:
        """The methods that send words with no check of their own are the gate's alone."""
        for path in [*(ROOT / "tests" / "fast").glob("*.py"), *E2E.glob("*.py")]:
            # A runner that names no step gate can call another object ``gate``; ``proven_gate`` is the gate of the proofs, not this one.
            other = path.stem in launch_scan.OFF_GATE and "docker_gate" not in path.read_text()
            if path.name not in ("docker_gate.py", "gate_stand_in.py") and not path.name.startswith("test_") and not other:
                with self.subTest(path=path.name):
                    self.assertTrue(
                        re.search(r"(?<!proven_)gate\._|\)\._(send|started)\(|docker_gate\.launcher_of\(|docker_gate\.STARTING\b", path.read_text()) is None,
                        "a form that belongs to the shared module alone is in this file",
                    )


# Invariant 5: a word that a closed table decides is in that table, or nothing starts.


class TheClosedTables(OwnProject):
    def refused(self, *forms: list[str], reason: str = "") -> None:
        for words in forms:
            with self.subTest(words=words):
                with self.assertRaises(docker_gate.GateRefused) as raised:
                    self.gate.docker(*words, timeout=5)
                self.assertEqual(reason or docker_gate.WORDS_REFUSED, str(raised.exception))
        self.nothing_started()

    def test_an_unknown_compose_option_or_verb_is_refused(self) -> None:
        project = ["compose", "--project-name", PROJECT]
        self.refused(
            ["compose", "--newopt", "value", "--project-name", PROJECT, "down"],
            ["compose", f"-p{PROJECT}", "down"],
            ["compose", "-f=synthetic", "down"],
            ["compose", "--ansi", "never", "--project-name", PROJECT, "down"],
            ["compose", "--compatibility", "--project-name", PROJECT, "down"],
            ["compose", "--project-name", PROJECT, "-p", "another", "down"],
            ["compose", "--project-name"],
            ["compose", "--file", "-", "--project-name", PROJECT, "down"],
            ["compose"],
            ["compose", "--", "down"],
            [*project, "up", "--scale", "web=0"],
            [*project, "up", "--remove-orphans"],
            [*project, "up", "--force-recreate=true"],
            [*project, "up", "-dV"],
            [*project, "up", "--detach", "--", "web"],
            [*project, "up", "--wait-timeout", "--detach"],
            [*project, "start", "--newopt"],
            [*project, "run", "--remove-orphans", "web"],
            [*project, "run", "--use-aliases", "web"],
            [*project, "down", "--volumes"],
            [*project, "down", "-v"],
            [*project, "down", "--rmi", "all"],
            [*project, "down", "synthetic-unknown-service"],
            [*project, "stop", "synthetic-unknown-service"],
            [*project, "kill", "--signal", "KILL"],
            *([*project, verb] for verb in ("pause", "create", "watch", "rmi", "wait", "cp", "alpha", "publish", "scale", "build", "pull")),
        )

    def test_a_docker_form_outside_the_table_is_refused(self) -> None:
        self.refused(
            ["container", "pause", "synthetic"],
            ["container", "rename", "synthetic", "other"],
            ["container", "--help", "rm", "synthetic"],
            ["container", "rm", "synthetic"],
            ["container", "stop", "synthetic"],
            ["network", "disconnect", "synthetic", "other"],
            ["network", "prune"],
            ["system", "prune"],
            ["volume", "rm", "synthetic"],
            ["image", "prune"],
            ["buildx", "prune"],
            ["stop", "synthetic"],
            ["restart", "synthetic"],
            ["update", "synthetic"],
            ["cp", "synthetic:/x", "/x"],
            ["swarm", "leave"],
            ["stack", "rm", "synthetic"],
            ["service", "rm", "synthetic"],
            ["context", "use", "synthetic"],
            ["plugin", "install", "synthetic"],
            ["container"],
        )

    def test_a_builder_is_a_daemon_that_no_caller_chooses(self) -> None:
        self.refused(["build", "--builder", "synthetic", "."], ["build", "--builder=synthetic", "."])

    def test_a_plain_start_takes_only_the_run_s_own_containers(self) -> None:
        entry = self.launched_container()
        taken = self.registry.add("container", f"synthetic-{RUN}-taken")
        self.registry.refuse(taken)
        self.refused(["start"], ["start", "someone-else"], ["start", entry.name])
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.act("start", taken, timeout=5)
        self.nothing_started()
        self.gate.act("start", entry, timeout=5)
        self.assertEqual(["start", entry.name], self.launcher.started[-1][1][2:])

    def test_a_refusal_s_text_names_the_table_and_no_word_of_the_caller(self) -> None:
        with self.assertRaises(docker_gate.GateRefused) as raised:
            self.gate.docker("synthetic-word", "other-word", timeout=5)
        self.assertIn("closed tables", str(raised.exception))
        self.assertNotIn("word ", str(raised.exception).replace("words", ""))
        self.assertNotIn("synthetic-word", json.dumps(docker_gate.report(self.registry.state)))

    def test_a_start_needs_a_project_of_the_record_with_no_refused_name(self) -> None:
        self.refused(
            ["compose", "--project-name", "synthetic-other", "up", "--detach"],
            ["compose", "up", "--detach"],
            ["compose", "--project-name", "synthetic-other", "start"],
            ["compose", "--project-name", "synthetic-other", "run", "--rm", "web"],
            reason=docker_gate.PROJECT_REFUSED,
        )
        self.registry.refuse(self.registry.add("container", WORKER, LABEL))
        self.refused(["compose", "--project-name", PROJECT, "up", "--detach"], reason=docker_gate.OWNERSHIP_REFUSED)

    def test_a_variable_outside_the_table_is_refused(self) -> None:
        for name in (
            "BUILDX_BUILDER",
            "BUILDKIT_HOST",
            "LD_PRELOAD",
            "DYLD_INSERT_LIBRARIES",
            "HOME",
            "PATH",
            "COMPOSE_PROJECT_NAME",
            "HTTPS_PROXY",
            "SYNTHETIC",
        ):
            with self.subTest(name=name), self.assertRaises(docker_gate.GateRefused):
                self.gate.docker("ps", declared={name: "synthetic"}, timeout=5)
        self.nothing_started()

    def test_another_program_starts_only_with_the_words_of_its_table(self) -> None:
        python = str(ROOT / ".venv" / "bin" / "python")
        refused: list[tuple[str, list[str]]] = [
            ("docker", ["ps"]),
            ("/usr/local/bin/docker", ["ps"]),
            ("docker-compose", ["down"]),
            ("env", ["docker", "ps"]),
            ("nice", ["docker", "ps"]),
            ("timeout", ["5", "docker", "ps"]),
            ("sh", ["-c", "docker ps"]),
            ("make", ["group-down"]),
            ("ssh", ["-o", "ProxyCommand=docker ps", "host"]),
            ("ssh", ["-oProxyCommand=docker ps", "host"]),
            ("ssh", ["-F", "/synthetic", "host"]),
            ("ssh", ["host", "-oProxyCommand=docker ps"]),
            ("ssh", ["-o", "BatchMode=yes", "host", "-F", "/synthetic", "true"]),
            ("curl", ["--unix-socket", "/var/run/docker.sock", "http://synthetic/containers/x/stop"]),
            ("ifconfig", ["en0", "down"]),
            ("aws", ["s3", "rm", "s3://synthetic"]),
            ("./aws", ["--version"]),
            ("stat", ["-c", "%a", "/synthetic"]),
            *(("stat", [*form, *rest]) for form in (["-c", "%a %u"], ["-f", "%Lp %u"]) for rest in ([], ["--version"], ["/synthetic", "-L"])),
            (python, ["-c", "import subprocess"]),
            (python, ["-m", "scripts.stack.groups", "down", "synthetic"]),
            (python, ["-m", "scripts.stack.admission", "synthetic"]),
            (python, ["synthetic.py"]),
            (python, []),
        ]
        for program, words in refused:
            with self.subTest(program=program, words=words), self.assertRaises(docker_gate.GateRefused):
                docker_gate.other(MODULE, program, words, registry=self.registry, timeout=5)
            if program != "docker":
                with self.subTest(program=program, words=words, by="command"), self.assertRaises(docker_gate.GateRefused):
                    self.gate.command([program, *words], timeout=5)
        for words in (["-c", "%a %u", "/synthetic"], ["-f", "%Lp %u", "/synthetic", "/synthetic/second"]):
            self.assertTrue(docker_gate.words_listed(words, docker_gate.PROGRAMS["stat"]), words)
        with self.assertRaises(docker_gate.GateRefused):
            docker_gate.other(MODULE, "aws", ["--version"], registry=self.registry, env={"DOCKER_HOST": OTHER}, timeout=5)
        with self.assertRaises(docker_gate.GateRefused):
            docker_gate.other(MODULE, "aws", ["--version"], registry=self.registry, timeout=5, **dict.fromkeys(("shell",), True))
        self.nothing_started()

    def test_the_shared_nessie_helper_is_taken_by_its_exact_text_alone(self) -> None:
        start = [str(ROOT / ".venv" / "bin" / "python"), "-c"]
        for text in (docker_gate.NESSIE_HELPER, nessie_host.NESSIE_SCRIPT + "\n", nessie_host.NESSIE_SCRIPT[1:]):
            with self.subTest(length=len(text)), self.assertRaises(docker_gate.GateRefused):
                self.gate.command([*start, text, "8080"], timeout=5)
        with mock.patch.dict(sys.modules), self.assertRaises(docker_gate.GateRefused):
            del sys.modules[nessie_host.__name__]
            self.gate.command([*start, nessie_host.NESSIE_SCRIPT, "8080"], timeout=5)
        self.nothing_started()
        self.gate.command([*start, nessie_host.NESSIE_SCRIPT, "8080"], timeout=5)
        self.assertEqual([(start[0], ["-c", nessie_host.NESSIE_SCRIPT, "8080"])], [found[:2] for found in self.launcher.started])


# The closed tables against every call of the gate in the runners' sources.

# The words that a source gives a call of the gate only for a stack on the deployed host, where the runner's own SSH sends them (the README's limit): the gate
# of a local run is never asked for them, and refuses them if it is. The words of ``stack_caddy`` are those after the program.
HOST_ONLY: dict[str, set[tuple[str, ...]]] = {
    "stack_caddy": {(), ("-H", "-tulnp"), ("status", "--json")},
    "stack_dagster": {("ip",), ("k3s",), ("python3",), ("sh",)},
    "stack_groups": {("k3s",), ("sh",)},
    "stack_kafka": {("cat",)},
    "stack_monitoring": {("cat",), ("docker", "stop", "--time", "30"), ("docker", "start")},
    "stack_nessie": {("cat",), ("stat", "-c")},
    "stack_openbao": {("cat",), ("stat", "-c")},
    "stack_postgres": {("cat",)},
}
# The functions of the runners that hand on words which no runner writes: each is given to the shared launch path or cleaner as its reader, whose words
# ``run_registry`` builds (``test_the_words_that_the_registry_builds_are_forms``), to the shared read of the running workloads (``inherited_workloads``) or to
# the shared Nessie helper, or has no caller.
HANDED_ON = {
    "stack_dagster.engine_apart.words",
    "stack_groups.docker.words",
    "stack_groups.docker_apart.words",
    "stack_groups.reader.words",
    "stack_kafka.docker.words",
    "stack_kafka.engine_apart.words",
    "stack_nessie.docker.arguments",
    "stack_nessie.engine_apart.words",
    "stack_nessie.lambda.args",
    "stack_openbao.docker.arguments",
    "stack_openbao.engine_apart.words",
    "stack_postgres.docker.arguments",
    "stack_replay.lambda.command",
}
# The programs of ``PROGRAMS`` that a source names by an expression.
# The run's Compose folder (``Groups.compose``) and the host's (``HostGroups``), which the reading also takes for the words of a stack's ``compose`` because
# the attributes have one name: in ``stack_groups`` and at the local target of ``stack_dagster``, which its stack uses.
SAME_NAME = {
    (module, folder) for module in ("stack_dagster", "stack_groups") for folder in ("scratch / 'platform' / 'compose'", "Path(remote.compose_directory)")
}
# The verbs of ``EFFECTS`` that no runner writes since a removal in mid-run goes by the recorded ID (``owned_removal.remove_proven``). Their rows stay, so a
# Compose removal that a runner writes again is proved and retired.
VERBS_WITHOUT_A_SITE = {"down", "rm"}
# The options of that ``rm``.
OPTIONS_WITHOUT_A_SITE = {"--stop", "--force"}
# The function that hands on each command of the shared address inventories (``run_record.address_inventory``), by module and the expression of the program.
INVENTORY_PROGRAM = ("stack_nessie", "words[0]")
PROGRAM_EXPRESSIONS = {"str(ROOT / '.venv' / 'bin' / 'python')": PYTHON, "sys.executable": sys.executable}


def form_problem(words: Words) -> str | None:
    """Why the gate would refuse the Docker words ``words`` of a source, or cannot be known to take them: a word that a table decides and that is not
    there, or that the source does not write."""
    if not words or not isinstance(words[0], str):
        return "its first word is not written"
    if words[0] != "compose":
        return None if words[:1] in docker_gate.FORMS or words[:2] in docker_gate.FORMS else "its form is not in FORMS"
    index = 1
    while index < len(words) and (not isinstance(words[index], str) or str(words[index]).startswith("-")):
        option, value = words[index], words[index + 1 : index + 2]
        if option not in docker_gate.COMPOSE_VALUED or not value or (isinstance(value[0], Open) and value[0].many):
            return f"{option} before the verb"
        index += 2
    verb = words[index] if index < len(words) else None
    if not isinstance(verb, str) or verb not in docker_gate.EFFECTS:
        return f"the verb {verb}"
    if docker_gate.EFFECTS[verb][0] == "read":
        return None
    table, rest = docker_gate.OPTIONS.get(verb, docker_gate.DOWN_OPTIONS), list(words[index + 1 :])
    while rest:
        word = rest.pop(0)
        if isinstance(word, Open) and word.many:
            return f"words after {verb} that are not written"
        if isinstance(word, Open) or not word.startswith("-"):
            if verb == "run":
                return None
            continue
        if word not in table:
            return f"{word} after {verb}"
        if table[word]:
            rest = rest[1:]
    return None


@unittest.skipUnless(present("stack_groups"), "the runners are not on this computer")
class TheTablesAgainstTheSources(unittest.TestCase):
    reading: gate_sites.Reading
    sites: list[gate_sites.Site]

    @classmethod
    def setUpClass(cls) -> None:
        cls.reading = gate_sites.Reading(launch_scan.GATE_RUNNERS)
        cls.sites = cls.reading.sites()

    def of(self, site: gate_sites.Site, *, other: bool) -> list[Words]:
        """The words of ``site`` when it is a call of ``docker_gate.other``, or when it is one of the gate's own (``other`` false)."""
        return list(site.words) if (site.method == "other") == other else []

    def test_every_form_that_a_gate_runner_writes_is_in_the_table(self) -> None:
        problems: set[str] = set()
        handed: set[str] = set()
        same: set[tuple[str, str]] = set()
        host: set[tuple[str, tuple[str, ...]]] = set()
        for site in self.sites:
            module = site.place.split(":")[0]
            for words in self.of(site, other=False):
                opened = words[1] if words[:1] == ("docker",) and len(words) > 1 else words[0] if words else ""
                if isinstance(opened, Open) and opened.text in HANDED_ON:
                    handed.add(opened.text)
                    continue
                if isinstance(opened, Open) and (module, opened.text) in SAME_NAME:
                    same.add((module, opened.text))
                    continue
                only = next((form for form in HOST_ONLY.get(module, ()) if form == words[: len(form)] and (form or not words)), None)
                if only is not None:
                    host.add((module, only))
                    continue
                if site.method == "command" and words[:1] != ("docker",):
                    if not docker_gate.words_listed([str(word) for word in words[1:]], docker_gate.PROGRAMS.get(str(words[0]), ())):
                        problems.add(f"{site.place}: the program {words[:3]}")
                    continue
                problem = form_problem(words[1:] if site.method == "command" else words)
                if problem is not None:
                    problems.add(f"{site.place}: {problem}")
        self.assertEqual(set(), problems, "the gate would refuse a command of its runners, or the source does not write a word that a table decides")
        self.assertEqual(HANDED_ON, handed, "a function that hands words on is no longer there")
        self.assertEqual(SAME_NAME, same, "an attribute of the same name is no longer there")
        self.assertEqual({(module, form) for module, forms in HOST_ONLY.items() for form in forms}, host, "a form of the host alone is no longer there")

    def test_every_other_program_that_a_gate_runner_starts_is_in_the_table(self) -> None:
        used = set()
        for site in self.sites:
            for words in self.of(site, other=True):
                first = words[0]
                if isinstance(first, Open) and (site.place.split(":")[0], first.text) == INVENTORY_PROGRAM:
                    for listing in (one for inventories in (LINUX_INVENTORIES, MACOS_INVENTORIES) for inventory in inventories for one in inventory):
                        with self.subTest(place=site.place, listing=listing):
                            self.assertTrue(docker_gate.words_listed(listing[1:], docker_gate.PROGRAMS.get(listing[0], ())))
                        used.add(listing[0])
                    continue
                program = first if isinstance(first, str) else PROGRAM_EXPRESSIONS.get(first.text, first.text)
                with self.subTest(place=site.place, program=program):
                    self.assertIn(program, docker_gate.PROGRAMS)
                    self.assertTrue(docker_gate.words_listed([str(word) for word in words[1:]], docker_gate.PROGRAMS[program]), words)
                used.add(program)
        # This interpreter's own path is another name of the project's Python; ``stat`` is a target's command.
        self.assertEqual(set(docker_gate.PROGRAMS), used | {PYTHON, sys.executable, "stat"}, "a program of the table has no call site")

    def test_each_entry_of_the_closed_tables_has_a_call_site(self) -> None:
        """A table that holds more than its call sites write is not closed."""
        forms, verbs, options, valued = set(), set(), set(), set()
        for site in self.sites:
            for words in self.of(site, other=False):
                found = [str(word) if isinstance(word, str) else "" for word in (words[1:] if site.method == "command" else words)]
                if found[:1] != ["compose"]:
                    forms |= {tuple(found[:1]), tuple(found[:2])} & docker_gate.FORMS
                    continue
                index = 1
                while index < len(found) and found[index].startswith("-"):
                    valued.add(found[index])
                    index += 2
                verb = found[index] if index < len(found) else ""
                verbs.add(verb)
                rest = found[index + 1 :]
                options |= {(verb, word) for word in rest if word.startswith("-")}
        for kind in run_registry.LISTINGS:
            for built in (run_registry.inspect_words(kind, "synthetic"), run_registry.listing_words(kind, "synthetic")):
                forms |= {tuple(built[:1]), tuple(built[:2])} & docker_gate.FORMS
        self.assertEqual(set(), docker_gate.FORMS - forms - {("container", "ls"), ("create",)}, "a form with no call site")
        # The one-off of the proven gate, whose words ``Gate.create`` takes only with the entry's name and label first.
        self.assertTrue(
            "docker_gate.gate(stepped, __name__).create(entry, words, timeout=timeout)" in (ROOT / "tests" / "fast" / "proven_gate.py").read_text(),
            "the listed call site is not there",
        )
        self.assertTrue(
            '"container", "ls"'
            in "".join(path.read_text() for path in [*(ROOT / "tests" / "fast").glob("*.py"), *E2E.glob("*.py")] if not path.name.startswith("test_")),
            "the listed call site is not there",
        )
        self.assertEqual(VERBS_WITHOUT_A_SITE, set(docker_gate.EFFECTS) - verbs, "a verb with no call site")
        self.assertEqual(set(), docker_gate.COMPOSE_VALUED - valued, "an option before the verb with no call site")
        for table, taken in (
            (docker_gate.UP_OPTIONS, {"up", "start"}),
            (docker_gate.DOWN_OPTIONS, {"stop", "kill", "restart", "down", "rm"}),
            (docker_gate.RUN_OPTIONS, {"run"}),
        ):
            missing = {name for name in table if not any((verb, name) in options for verb in taken)}
            self.assertEqual(OPTIONS_WITHOUT_A_SITE if table is docker_gate.DOWN_OPTIONS else set(), missing, "an option with no call site")

    def test_the_words_that_the_registry_builds_are_forms(self) -> None:
        for kind in run_registry.LISTINGS:
            for words in (run_registry.inspect_words(kind, "synthetic"), run_registry.listing_words(kind, "synthetic")):
                with self.subTest(words=words):
                    self.assertIsNone(form_problem(tuple(words)))

    def test_every_variable_that_a_gate_runner_declares_is_in_the_table(self) -> None:
        """The names of the settings that the runners give their Compose commands: the keys of each value of an ``env`` attribute or argument, and the settings
        that a stack's methods take by keyword."""
        found: set[str] = set()
        for tree in self.reading.trees.values():
            for node in ast.walk(tree):
                values: list[ast.expr] = []
                if isinstance(node, ast.Assign | ast.AugAssign | ast.AnnAssign) and node.value is not None:
                    for target in node.targets if isinstance(node, ast.Assign) else [node.target]:
                        if isinstance(target, ast.Attribute) and target.attr == "env":
                            values.append(node.value)
                        if isinstance(target, ast.Subscript) and isinstance(target.value, ast.Attribute) and target.value.attr == "env":
                            self.assertIsInstance(target.slice, ast.Constant, "a variable's name is not written")
                            found.add(str(ast.literal_eval(target.slice)))
                if isinstance(node, ast.Call):
                    values += [keyword.value for keyword in node.keywords if keyword.arg == "env" and isinstance(keyword.value, ast.Dict)]
                    found |= {keyword.arg for keyword in node.keywords if keyword.arg and re.fullmatch(r"[A-Z][A-Z0-9_]+", keyword.arg)}
                for value in values:
                    for held in ast.walk(value):
                        if isinstance(held, ast.Dict):
                            self.assertTrue(all(isinstance(key, ast.Constant) or key is None for key in held.keys), "a variable's name is not written")
                            found |= {str(key.value) for key in held.keys if isinstance(key, ast.Constant)}
        self.assertEqual(set(docker_gate.DECLARED), found)


# The deploys' variables, the one rule of a daemon option and the lane's own files.


class TheSources(unittest.TestCase):
    def test_the_deploys_own_command_variables_start_docker_by_its_bare_word(self) -> None:
        """The deploy keeps its own command variables, which start the bare word ``docker`` in an environment that they clear themselves, and no file of a
        runner may name one (``command_problems``). The one value that the gate gives is the daemon of the guarded start, which reads no environment."""
        deploys = yaml.safe_load((ROOT / "ansible" / "group_vars" / "all.yml").read_text())
        own = {"command", "docker_command", "clean_environment", "docker", "docker_host"}
        self.assertEqual({f"compose_stack_{name}" for name in own}, docker_gate.COMMAND_VARIABLES)
        self.assertLessEqual(docker_gate.COMMAND_VARIABLES, set(deploys), "a command variable that the deploys no longer have")
        self.assertEqual("docker", deploys["compose_stack_docker_command"])
        self.assertEqual(["docker", "compose"], deploys["compose_stack_command"][:2])
        self.assertFalse(any(docker_gate.daemon_word(word) for word in deploys["compose_stack_command"]))
        self.assertIn("exec env -i ", deploys["compose_stack_clean_environment"][2], "the deploys' Compose command clears its environment itself")
        self.assertEqual({"compose_stack_docker_host": HOST}, docker_gate.last_values(HOST))
        # The plays' own endpoint is where the deploy's daemon comes from: a file that names it is refused by its value.
        expected = sorted({*docker_gate.COMMAND_VARIABLES, "docker_endpoint_environment"})
        self.assertEqual(expected, docker_gate.command_problems(deploys), "another variable of the deploys starts Docker")
        for name in launch_scan.GATE_RUNNERS:
            if present(name):
                text = (E2E / f"{name}.py").read_text()
                self.assertEqual([], [variable for variable in docker_gate.COMMAND_VARIABLES if re.search(rf"\b{variable}\b", text)], name)

    def test_another_variable_that_starts_docker_is_a_problem(self) -> None:
        others: tuple[object, ...] = (
            "/usr/bin/env synthetic",
            ["DOCKER_HOST=x"],
            {"deep": [{"er": "/usr/bin/docker"}]},
            "nohup docker ps",
            ["xargs", "synthetic"],
            {"DOCKER_HOST": "unix:///synthetic"},
            {"deep": [{"COMPOSE_PROJECT_NAME": "synthetic"}]},
        )
        for other in others:
            with self.subTest(value=other):
                self.assertEqual(["synthetic"], docker_gate.command_problems({"synthetic": other}))
        self.assertEqual([], docker_gate.command_problems({"synthetic": "plain text", "number": 5}))

    def test_one_function_judges_the_first_word(self) -> None:
        """A Docker command starts with a subcommand: any option there is refused by its place, whatever its name, but the one pair that names the recorded
        endpoint. The gate and both rules of the scan ask the one function."""
        endpoint = "CONTEXT.endpoint()"
        flagged = ["'-c', 'x', 'ps'", "'-cx', 'ps'", "'--config', '/x', 'ps'", "'--tlsverify', 'ps'", "'--tls', 'ps'", "'-D', 'ps'", "'-l', 'debug', 'ps'"]
        flagged += ("'--host', 'unix:///x', 'ps'", f"'--host', {endpoint}", f"'--host', {endpoint}, '-D', 'ps'", f"'-H', {endpoint}, 'ps'")
        flagged += (f"f'--host={{{endpoint}}}', 'ps'", "word, 'ps'", "*words", "*['-D'], 'ps'", "f'{word}', 'ps'", "")
        for words in flagged:
            with self.subTest(words=words):
                items = cast("ast.List", ast.parse(f"[{words}]", mode="eval").body)
                self.assertTrue(launch_scan.selects_a_daemon(items.elts))
                self.assertTrue(launch_scan.dispatcher_bypasses(f"def go(word, words):\n    run_command('docker', [{words}], timeout=5)\n"))
        for words in ("'ps'", "'compose', *words", "*['run', '--rm'], *words", f"'--host', {endpoint}, 'ps'"):
            with self.subTest(words=words):
                items = cast("ast.List", ast.parse(f"[{words}]", mode="eval").body)
                self.assertFalse(launch_scan.selects_a_daemon(items.elts))
        self.assertFalse(docker_gate.leading_problem(["ps"]))
        self.assertFalse(docker_gate.leading_problem(["--host", "x", "ps"], endpoint=True))
        self.assertTrue(docker_gate.leading_problem(["--host", "x", "ps"]))
        callers = {
            (name, function.name)
            for name in ("docker_gate", "launch_scan")
            for function in ast.walk(ast.parse((ROOT / "tests" / "fast" / f"{name}.py").read_text()))
            if isinstance(function, ast.FunctionDef)
            for node in ast.walk(function)
            if isinstance(node, ast.Call) and ast.unparse(node.func).endswith("leading_problem")
        }
        self.assertEqual({("docker_gate", "checked_words"), ("launch_scan", "selects_a_daemon"), ("launch_scan", "bound_docker_start")}, callers)
        scan = ast.parse((ROOT / "tests" / "fast" / "launch_scan.py").read_text())
        written = {node.value for node in ast.walk(scan) if isinstance(node, ast.Constant) and isinstance(node.value, str)}
        self.assertEqual([], sorted(word for word in written if word.startswith(("-c", "--config", "--tls", "--host", "-H"))))

    def test_one_function_names_a_daemon_option(self) -> None:
        text = (ROOT / "tests" / "fast" / "launch_scan.py").read_text()
        literals = {
            node.value for node in ast.walk(ast.parse(text)) if isinstance(node, ast.Constant) and isinstance(node.value, str) and "\n" not in node.value
        }
        self.assertEqual(set(), literals & {"--host", "-H", "--context", "--host=", "--context="})
        self.assertIn("docker_gate.daemon_word(", text)
        self.assertEqual(1, len([node for node in ast.parse(text).body if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "WRAPPERS"]))
        for word in ("--host", "-H", "--context", "--host=x", "-Hx", "--context=x"):
            self.assertTrue(docker_gate.daemon_word(word))
        for word in ("--hostname", "-h", "host", "--contexts"):
            self.assertFalse(docker_gate.daemon_word(word))

    def test_the_gate_s_own_files_hold_no_suppression(self) -> None:
        marks = re.compile(r"#\s*(noqa|type:\s*ignore|pragma:|nosec|mypy:|ruff:)")
        for name in (
            "docker_gate",
            "gate_sites",
            "gate_stand_in",
            "test_docker_gate",
            "test_docker_gate_closed",
            "test_docker_gate_steps",
            "test_run_context",
            "test_run_record_rule",
        ):
            with self.subTest(name=name):
                with (ROOT / "tests" / "fast" / f"{name}.py").open("rb") as source:
                    comments = [token.string for token in tokenize.tokenize(source.readline) if token.type == tokenize.COMMENT]
                self.assertEqual([], [text for text in comments if marks.search(text)])


if __name__ == "__main__":
    unittest.main()
