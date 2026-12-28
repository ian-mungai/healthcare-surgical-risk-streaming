"""The Docker step gate (``tests.fast.docker_gate``, rule M4.2 round 7): every Docker process of a run is started by the one gate, which derives the command and
the child's whole environment from the verified run record.

Each case is offline: the launcher of this module is a stand-in that answers from a stand-in engine, or a local stub program; no case needs Docker, a host or
AWS. Every value is synthetic.
"""

from __future__ import annotations

import ast
import contextlib
import errno
import functools
import json
import os
import shutil
import sys
import tempfile
import unittest
from collections.abc import Collection, Iterator
from contextlib import contextmanager
from pathlib import Path
from subprocess import CompletedProcess
from typing import Any
from unittest import mock

import yaml

from scripts.process import run_command as start
from tests.fast import admitted_launch, data_cache, docker_gate, gate_sites, launch_scan, run_minimal, run_registry
from tests.fast.runner_import import import_runner, present
from tests.fast.test_run_minimal import MinimalCase
from tests.fast.test_run_record_rule import GENERATED, HOST, LABEL, OTHER, PROJECT, RUN, WEB, Run, context_on, failing_appends
from tests.fast.test_run_registry import Engine
from tests.fast.tool_reply import probe_number

MODULE = __name__


def run_command(*_: Any, **__: Any) -> Any:
    """This module's launcher, which the gate of its cases starts through: each case puts a stand-in in its place, so no process starts."""
    raise AssertionError("no process starts in these cases")


class Launcher:
    """A stand-in of a module's launcher: it keeps each program, its words and its environment, and answers Docker's words from ``engine``."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.started: list[tuple[str, list[str], dict[str, str]]] = []

    def __call__(self, program: str, words: Any, *, env: dict[str, str] | None = None, timeout: float, **_: Any) -> CompletedProcess[str]:
        self.started.append((program, list(words), dict(env or {})))
        rest = list(words)
        if program == "sudo":
            rest = rest[1:]
            while rest and "=" in rest[0]:
                rest.pop(0)
            program = rest.pop(0)
        if program == "docker" and rest[:1] == ["--host"]:
            rest = rest[2:]
        if program != "docker":
            return CompletedProcess(rest, 0, "", "")
        code, out, err = self.engine.apart(rest)
        return CompletedProcess(rest, code, out, err)

    def docker_words(self) -> list[list[str]]:
        return [words[2:] if words[:1] == ["--host"] else words for program, words, _ in self.started if program == "docker"]


class GateRun(Run):
    """A run on the synthetic daemon ``HOST`` whose gate starts through this module's launcher, a stand-in of ``Launcher``."""

    def setUp(self) -> None:
        super().setUp()
        self.launcher = Launcher(self.engine)
        self.enterContext(mock.patch.object(sys.modules[MODULE], "run_command", self.launcher))
        self.gate = docker_gate.gate(self.registry, MODULE)

    def nothing_started(self) -> None:
        self.assertEqual([], self.launcher.started, "a process was started")

    def launched_container(self, *, running: bool = True) -> run_registry.Entry:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
        admitted_launch.launch(self.registry, self.gate.reader(5), [entry], lambda: self.engine.add("container", entry.name, entry.label, running=running))
        self.launcher.started.clear()
        return entry


# Rule G1: the command and the child's whole environment come from the run record.


class G1CommandAndEnvironment(GateRun):
    def test_a_caller_s_daemon_option_wrapper_or_program_path_is_refused_and_nothing_starts(self) -> None:
        refused: tuple[list[str], ...] = (
            ["--host", OTHER, "ps"],
            [f"--host={OTHER}", "ps"],
            ["-H", OTHER, "ps"],
            ["--context", "synthetic", "ps"],
            ["-c", "synthetic", "ps"],
            ["--tlsverify", "ps"],
            ["--config", "/synthetic", "ps"],
            ["env", "-u", "DOCKER_HOST", "docker", "ps"],
            ["env", "-i", "docker", "ps"],
            ["env", "docker", "--host", OTHER, "ps"],
            ["/usr/bin/docker", "ps"],
            ["docker", "ps"],
            ["sudo", "-n", "docker", "ps"],
            [],
        )
        for words in refused:
            with self.subTest(words=words), self.assertRaises(docker_gate.GateRefused):
                self.gate.docker(*words, timeout=5)
        self.nothing_started()

    def test_a_caller_s_docker_compose_path_or_tls_variable_is_refused(self) -> None:
        for declared in ({"DOCKER_HOST": OTHER}, {"DOCKER_TLS_VERIFY": "1"}, {"DOCKER_CONTEXT": "synthetic"}, {"COMPOSE_PROFILES": "x"}, {"PATH": "/x"}):
            with self.subTest(declared=declared), self.assertRaises(docker_gate.GateRefused):
                self.gate.docker("ps", timeout=5, declared=declared)
        self.nothing_started()

    def test_the_command_and_the_whole_environment_are_the_record_s_whatever_the_process_holds(self) -> None:
        inherited = {"DOCKER_HOST": OTHER, "DOCKER_TLS_VERIFY": "1", "DOCKER_CONTEXT": "synthetic", "COMPOSE_PROFILES": "synthetic"}
        with mock.patch.dict(os.environ, inherited):
            self.gate.docker("ps", "--all", timeout=5, declared={"STREAM_CASE": "1"})
        context = run_registry.CONTEXT
        self.assertEqual(
            [("docker", ["--host", HOST, "ps", "--all"], {"PATH": context.path, "HOME": context.home, "STREAM_CASE": "1", "DOCKER_HOST": HOST})],
            self.launcher.started,
        )

    def test_under_sudo_the_endpoint_is_docker_s_own_option(self) -> None:
        self.gate.docker("ps", timeout=5, sudo=True)
        ((program, words, _),) = self.launcher.started
        self.assertEqual(("sudo", ["-n", "docker", "--host", HOST, "ps"]), (program, words))

    def test_both_starts_of_the_sampler_under_sudo_run_whole_as_root(self) -> None:
        """The shell that keeps the sampler's streams and interrupts it is root's too: a shell of the SSH user cannot signal a process of root."""
        output = self.root / "samples.jsonl"
        for sudo in (False, True):
            self.gate.sampler(output, max_seconds=9, interval_seconds=1, interrupted_in=self.root, timeout=5, sudo=sudo)
            self.gate.sampler(output, max_seconds=1, timeout=5, sudo=sudo)
        (shell, shell_words, _), (again, again_words, _), *under_sudo = self.launcher.started
        self.assertEqual(("/bin/sh", docker_gate.STARTERS["python"]), (shell, again))
        assigned = ["-n", f"DOCKER_HOST={HOST}"]
        self.assertEqual(
            [("sudo", [*assigned, shell, *shell_words]), ("sudo", [*assigned, again, *again_words])], [(name, words) for name, words, _ in under_sudo]
        )

    def test_the_sampler_s_shell_prints_one_number_and_no_error_while_the_output_is_not_there_yet(self) -> None:
        """The real shells run the gate's own text. The program in the sampler's place makes its output only after a while, as the real one does: a shell opens
        the input of a command before it applies the redirection after it, so its own error for a missing file got through."""
        slow = self.root / "slow_sampler"
        slow.write_text(
            f"#!{sys.executable}\nimport signal, sys, time\nsignal.signal(signal.SIGINT, lambda *_: sys.exit(0))\ntime.sleep(1)\n"
            "with open(sys.argv[sys.argv.index('--output') + 1], 'w') as output:\n    output.write('line\\n' * 5)\ntime.sleep(60)\n"
        )
        slow.chmod(0o700)
        output = self.root / "samples.jsonl"
        with mock.patch.dict(docker_gate.STARTERS, {"python": str(slow)}):
            self.gate.sampler(output, max_seconds=9, interval_seconds=1, interrupted_in=self.root, timeout=5)
        ((_, words, _),) = self.launcher.started
        for shell in filter(None, ("/bin/sh", shutil.which("dash"))):
            with self.subTest(shell=shell):
                output.unlink(missing_ok=True)
                done = start(shell, words, timeout=60)
                self.assertEqual((0, "0\n", ""), (done.returncode, done.stdout, done.stderr))
                self.assertEqual(0, probe_number(done.returncode, done.stdout, done.stderr))

    def test_a_starter_under_sudo_gets_the_endpoint_by_sudo_s_own_assignment_and_no_env_wrapper(self) -> None:
        limits = self.root / "limits.yml"
        self.gate.admission("batch", limits, local=self.root / "local", timeout=5, sudo=True)
        ((program, words, environment),) = self.launcher.started
        assigned = [f"DOCKER_HOST={HOST}", f"{docker_gate.LOCAL_FOLDER}={self.root / 'local'}"]
        self.assertEqual(
            ("sudo", ["-n", *assigned, docker_gate.STARTERS["python"], "-B", "-m", docker_gate.ADMISSION, "batch", "--limits", str(limits)]),
            (program, words),
        )
        self.assertNotIn("env", words)
        self.assertEqual(HOST, environment["DOCKER_HOST"])

    def test_another_program_that_reaches_docker_is_refused(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_link_")))
        link = folder / "synthetic-tool"
        link.symlink_to("/usr/local/bin/docker")
        refused = {
            "env without the daemon": ("env", ["-u", "DOCKER_HOST", "docker", "ps"]),
            "env with nothing inherited": ("/usr/bin/env", ["-i", "docker", "ps"]),
            "docker by its path": ("/opt/homebrew/bin/docker", ["ps"]),
            "a link to docker": (str(link), ["ps"]),
            "the standalone Compose": ("docker-compose", ["ps"]),
            "sudo": ("sudo", ["-n", "true"]),
            "a shell": ("/bin/sh", ["-c", "true"]),
            "the admission dispatcher": (sys.executable, ["-m", "scripts.stack.admission"]),
            "a group target": ("make", ["group-up"]),
        }
        for case, (program, words) in refused.items():
            with self.subTest(case=case), self.assertRaises(docker_gate.GateRefused):
                docker_gate.other(MODULE, program, words, timeout=5)
        with self.assertRaises(docker_gate.GateRefused):
            docker_gate.other(MODULE, "ssh", ["synthetic"], timeout=5, env={"DOCKER_HOST": OTHER})
        self.nothing_started()

    def test_control_another_program_starts(self) -> None:
        docker_gate.other(MODULE, "ssh", ["synthetic"], timeout=5)
        self.assertEqual([("ssh", ["synthetic"], {})], self.launcher.started)


# Rule G2: a destructive step only after the record lines that it depends on read back.


class G2DestructiveSteps(GateRun):
    def test_a_stop_or_removal_by_the_plain_command_is_refused(self) -> None:
        entry = self.launched_container()
        for words in (["rm", "--force", entry.name], ["stop", entry.name], ["container", "rm", entry.name], ["volume", "rm", "x"], ["kill", entry.name]):
            with self.subTest(words=words), self.assertRaises(docker_gate.GateRefused):
                self.gate.docker(*words, timeout=5)
        self.nothing_started()

    def test_a_removal_is_sent_only_after_its_retirement_reads_back(self) -> None:
        entry = self.launched_container()
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.destroy(entry, "remove", timeout=5)
        self.nothing_started()
        self.registry.retire(entry)
        self.gate.destroy(entry, "remove", timeout=5)
        self.assertEqual([["rm", "--force", "--volumes", entry.name]], self.launcher.docker_words())

    def test_words_of_the_caller_are_refused_for_a_destructive_step(self) -> None:
        entry = self.launched_container()
        self.registry.retire(entry)
        for verb in ("rm", "pause", "restart", "", f"stop {entry.name}"):
            with self.subTest(verb=verb), self.assertRaises(docker_gate.GateRefused):
                self.gate.destroy(entry, verb, timeout=5)
        self.nothing_started()

    def test_a_removal_whose_retirement_cannot_be_written_is_not_sent(self) -> None:
        entry = self.launched_container()
        cleaner = run_registry.Cleaner(self.registry, self.gate.apart(5))
        with failing_appends("retired"):
            self.assertFalse(cleaner.remove(entry))
        self.assertEqual([], [words for words in self.launcher.docker_words() if words[0] in ("rm", "stop")])
        self.assertIn(entry.name, engine_names(self.engine))
        self.assertIn(f"{docker_gate.LEFT_PREFIX}container {entry.name}", docker_gate.report(self.registry.state))

    def test_a_compose_stop_or_removal_of_a_project_that_the_record_does_not_hold_is_refused(self) -> None:
        for subcommand in ("down", "rm", "stop", "kill", "restart"):
            with self.subTest(subcommand=subcommand), self.assertRaises(docker_gate.GateRefused):
                self.gate.docker("compose", "--project-name", f"synthetic-other-{RUN}", subcommand, timeout=5)
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("compose", "down", timeout=5)
        self.nothing_started()

    def test_a_compose_down_retires_every_name_of_the_project_before_it_is_sent(self) -> None:
        self.register()
        seen: list[list[str]] = []
        real = self.launcher.__call__

        def launch(program: str, words: Any, **options: Any) -> Any:
            if "compose" in words:
                seen.append([line for line in self.registry.path.read_text().splitlines() if '"retired"' in line])
            return real(program, words, **options)

        with mock.patch.object(sys.modules[MODULE], "run_command", launch):
            self.gate.docker("compose", "--project-name", PROJECT, "down", timeout=5)
        # Round 8 (F3): the down retires exactly what it removes, its containers and its network (this project has no volume), before the down itself; the
        # reads of the ownership check (F1) come first, so the lines are taken at the down's own start.
        held = [entry for entry in self.registry.entries("container", "network") if entry.label == LABEL]
        self.assertEqual(len(held), len(seen[0]))

    def test_a_compose_down_whose_retirement_cannot_be_written_sends_nothing(self) -> None:
        self.register()
        with failing_appends("retired"), self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("compose", "--project-name", PROJECT, "down", timeout=5)
        # Round 8 (F1): the reads of the ownership check run before the retirement; the down itself is never started.
        self.assertEqual([], [words for _, words, _ in self.launcher.started if "compose" in words], "the down was started")
        self.assertTrue(any(line.endswith(WEB) for line in docker_gate.report(self.registry.state)))

    def test_a_force_recreate_outside_a_verified_recreate_is_refused(self) -> None:
        self.register()
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("compose", "--project-name", PROJECT, "up", "--detach", "--force-recreate", "store", timeout=5)
        self.nothing_started()


def engine_names(engine: Engine) -> set[str]:
    return {name for _, name in engine.held}


# Rule G3: after a failed record write or read, no later Docker command of the run.


class G3NoCommandAfterARecordFailure(GateRun):
    def test_after_a_failed_outcome_line_no_later_command_of_the_run_is_sent(self) -> None:
        entry = self.registry.add("network", run_registry.launch_name(self.registry, "synthetic"))
        with failing_appends("outcome"):
            admitted_launch.launch(self.registry, self.gate.reader(5), [entry], lambda: self.gate.docker("network", "create", entry.name, timeout=5))
        self.launcher.started.clear()
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("network", "inspect", entry.name, timeout=5)
        self.nothing_started()

    def test_after_a_record_that_did_not_read_back_no_later_command_is_sent_also_once_the_file_is_whole_again(self) -> None:
        held = self.registry.path.read_text()
        self.registry.path.write_text(held + '{"event": "free"')
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("ps", timeout=5)
        self.registry.path.write_text(held)
        for words in (["ps"], ["info"]):
            with self.subTest(words=words), self.assertRaises(docker_gate.GateRefused):
                docker_gate.gate(self.registry, MODULE).docker(*words, timeout=5)
        self.nothing_started()

    def test_control_a_whole_record_sends(self) -> None:
        self.gate.docker("ps", timeout=5)
        self.assertEqual([["ps"]], self.launcher.docker_words())


class G3TheCaddyNetworkInspect(GateRun):
    """The pre-existing stack_caddy case: the network inspect after a failed outcome line of the network's create."""

    @unittest.skipUnless(present("stack_caddy"), "the runner is not on this computer")
    def test_the_caddy_run_sends_no_inspect_after_the_create_s_outcome_line_failed(self) -> None:
        runner = import_runner("stack_caddy")
        run = mock.MagicMock(record=run_minimal.MinimalRecord(feature="x", slug="stack_caddy", rerun="x", sources=()), token=RUN, registry=self.registry)

        def docker(program: str, words: Any, **options: Any) -> Any:
            words = list(words)
            rest = words[2:] if words[:1] == ["--host"] else words
            if rest[:1] == ["info"]:
                self.launcher.started.append((program, words, dict(options.get("env") or {})))
                return CompletedProcess(words, 0, f"{10**12}\n", "")
            if rest[:2] == ["image", "inspect"]:
                return CompletedProcess(words, 0, "sha256:" + "c3" * 32 + "\n", "")
            if rest[:2] == ["network", "create"]:
                self.engine.add("network", rest[-1], f"{run_registry.RUN_LABEL}={RUN}")
            return self.launcher(program, words, **options)

        def scratch(registry: run_registry.Registry, prefix: str) -> Path:
            folder = self.root / f"{prefix}_{RUN}"
            folder.mkdir()
            return folder

        with (
            mock.patch.object(runner, "run_command", docker),
            mock.patch.object(run_registry, "scratch_folder", scratch),
            mock.patch.object(runner, "prepare_scratch", lambda folder: (folder, folder / "Caddyfile")),
            failing_appends("outcome"),
            contextlib.suppress(Exception),
        ):
            runner.run_local(run)
        after = [words for _, words, _ in self.launcher.started if "{{(index .IPAM.Config 0).Subnet}}" in words]
        self.assertEqual([], after, "the network inspect was sent after the outcome line failed")


# Rule G4 and Sol's third finding: every refusal and every name left behind reaches the saved record and log.


class G4Report(GateRun):
    def test_each_refusal_once_and_each_name_left_behind_are_reported(self) -> None:
        entry = self.launched_container()
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("rm", entry.name, timeout=5)
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("--host", OTHER, "ps", timeout=5)
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("--host", OTHER, "ps", timeout=5)
        cleaner = run_registry.Cleaner(self.registry, self.gate.apart(5))
        with failing_appends("retired"):
            cleaner.remove(entry)
        found = docker_gate.report(self.registry.state)
        # Round 8 (F4, F7): the retirement line that failed also fails the run for the gate, so the record's refusal is in the report.
        self.assertEqual(
            [docker_gate.WORDS_REFUSED, docker_gate.RECORD_REFUSED, f"{docker_gate.LEFT_PREFIX}container {entry.name}"],
            found,
        )

    def test_once_the_gate_refused_for_good_every_launched_name_not_proved_absent_is_reported(self) -> None:
        first, second = self.launched_container(), self.launched_container()
        self.registry.path.write_text(self.registry.path.read_text() + '{"event": "free"')
        with self.assertRaises(docker_gate.GateRefused):
            self.gate.docker("ps", timeout=5)
        found = docker_gate.report(self.registry.state)
        self.assertIn(docker_gate.RECORD_REFUSED, found)
        self.assertTrue({f"{docker_gate.LEFT_PREFIX}container {first.name}", f"{docker_gate.LEFT_PREFIX}container {second.name}"} <= set(found))


class Sol3TwoRunningContainersAndAFailedRetirement(MinimalCase):
    """Sol, round 6, finding 3: two running containers and a failed retirement write: zero removals, and both names in the saved report and log."""

    def test_nothing_is_removed_and_both_names_are_in_the_saved_record_and_log(self) -> None:
        engine = Engine()
        names: list[str] = []

        def steps(run: run_minimal.MinimalRun) -> None:
            run.record.check("the case", "control", "it holds", True, flags={"held": True})
            for stem in ("synthetic-first", "synthetic-second"):
                entry = run.registry.add("container", run_registry.launch_name(run.registry, stem))
                run.registry.clear(entry)
                engine.add("container", entry.name, entry.label, running=True)
                names.append(entry.name)

        def teardown(run: run_minimal.MinimalRun, done: run_minimal.Teardown) -> None:
            with failing_appends("retired"):
                run_minimal.remove_registered(done, run_registry.Cleaner(run.registry, engine), ("container",))

        with mock.patch.object(run_registry, "CONTEXT", context_on(HOST)):
            ran = self.run_it(steps, teardown)
        self.assertEqual([], [words for words in engine.commands if words[0] in ("rm", "stop")], "a removal was sent")
        self.assertEqual(2, len(names))
        saved = json.dumps(ran.saved)
        log = (ran.folder / "log.txt").read_text()
        for name in names:
            with self.subTest(name=name):
                self.assertTrue(f"{docker_gate.LEFT_PREFIX}container {name}" in saved, "the container is not named in the saved record")
                self.assertTrue(f"{docker_gate.LEFT_PREFIX}container {name}" in log, "the container is not named in the log")
        self.assertNotEqual("pass", ran.saved["outcome"])


class Sol3TheCleanersOwnStepAfterAFailedRetirement(GateRun):
    """The cleaner's own step of Sol's third finding, apart from the record's refusal of every later command (rule G3) and the gate's own check (rule G2),
    which each also keep the removal from being sent: a retirement line that is not written leaves the name behind and sends nothing. The cleaner's check of
    the record comes before its retirement, so it still passes here."""

    def test_a_retirement_that_is_not_written_sends_no_stop_or_removal_and_leaves_the_name(self) -> None:
        entry = self.launched_container()
        self.engine.commands.clear()
        cleaner = run_registry.Cleaner(self.registry, self.engine)

        def unwritten(registry: run_registry.Registry, *_: object, **__: object) -> None:
            self.assertEqual("", registry.state.failed, "the record refused before the retirement was tried")
            raise run_registry.RegistryWriteError(registry.state, "synthetic")

        with mock.patch.object(run_registry.Registry, "retire", unwritten):
            removed = cleaner.remove(entry)
        self.assertFalse(removed)
        self.assertEqual([], [words for words in self.engine.commands if words[0] in ("rm", "stop")], "a stop or removal was sent")
        self.assertIn(entry, self.registry.state.left)


# Sol's first finding: a recreate with a full disk on the override or on the registry leaves the old container running and sends nothing.


@contextmanager
def full_disk(path: Path) -> Iterator[None]:
    """The file ``path`` cannot take a new text: the write fails with ENOSPC."""
    replace = os.replace

    def patched(source: Any, target: Any, *args: Any, **kwargs: Any) -> None:
        if Path(target) == path:
            raise OSError(errno.ENOSPC, "synthetic full disk")
        replace(source, target, *args, **kwargs)

    with mock.patch.object(os, "replace", patched):
        yield


class Sol1RecreateOnAFullDisk(Run):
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

    def old_container_stays(self) -> None:
        self.assertEqual([], self.sent, "the recreate was sent")
        self.assertEqual([], [words for words in self.engine.commands if words[0] in ("stop", "rm")], "the old container was stopped or removed")
        self.assertIn(GENERATED, self.engine.running)

    def test_a_full_disk_on_the_override_file(self) -> None:
        with full_disk(self.override), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.old_container_stays()

    def test_a_full_disk_on_the_override_s_registry_line(self) -> None:
        with failing_appends("override"), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.old_container_stays()

    def test_a_full_disk_on_the_replacement_s_registry_line(self) -> None:
        with failing_appends("add"), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.old_container_stays()

    def test_control_a_recreate_on_a_whole_disk_replaces_the_old_container(self) -> None:
        self.recreate()
        self.assertEqual(["recreate"], self.sent)
        self.assertNotIn(GENERATED, self.engine.running)


# Sol's second finding: an env-wrapped command inside a launch is refused, and the scan flags it.


class Sol2EnvWrappers(Run):
    def setUp(self) -> None:
        super().setUp()
        self.ran = self.root / "ran"
        stubs = self.root / "bin"
        stubs.mkdir()
        for name in ("docker", "env"):
            stub = stubs / name
            stub.write_text(f'#!/bin/sh\necho "$@" >> {self.ran}\n')
            stub.chmod(0o755)
        self.path = f"{stubs}:/usr/bin:/bin"
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", context_on(HOST, path=self.path, home=str(self.root))))
        self.enterContext(mock.patch.dict(os.environ, {"PATH": self.path}))

    WRAPPED: tuple[list[str], ...] = (
        ["-u", "DOCKER_HOST", "docker", "run", "synthetic"],
        ["-i", "docker", "run", "synthetic"],
        ["docker", "--host", OTHER, "run"],
    )

    def test_an_env_wrapped_command_inside_a_launch_does_not_start(self) -> None:
        """Inside a launch of a run on the gate (``NotGated``) and of a run not on it yet (the round 6 check, ``check_daemon``, closed for env's options)."""
        from scripts.process import run_command as start

        environment = {"PATH": self.path, "HOME": str(self.root), "DOCKER_HOST": HOST}
        for gated in (False, True):
            self.registry.step_gated = gated
            for words in self.WRAPPED:
                with self.subTest(gated=gated, words=words):
                    entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
                    with self.assertRaises((run_registry.DaemonChanged, docker_gate.GateRefused)):
                        admitted_launch.launch(self.registry, self.read, [entry], functools.partial(start, "env", words, env=environment, timeout=30))
                    self.assertFalse(self.ran.exists(), "the command was started")

    def test_the_gate_refuses_each_env_wrapped_command(self) -> None:
        gate = docker_gate.gate(self.registry, MODULE)
        for words in self.WRAPPED:
            with self.subTest(words=words):
                with self.assertRaises(docker_gate.GateRefused):
                    docker_gate.other(MODULE, "env", words, timeout=30)
                with self.assertRaises(docker_gate.GateRefused):
                    gate.docker("env", *words, timeout=30)
                with self.assertRaises(docker_gate.GateRefused):
                    gate.command(["env", *words], timeout=30)
        self.assertFalse(self.ran.exists(), "a command was started")

    def test_the_scan_flags_each_env_wrapped_command(self) -> None:
        forms = {
            "env without the daemon": "def look():\n    run_command('env', ['-u', 'DOCKER_HOST', 'docker', 'ps'], env=run_registry.docker_env())\n",
            "env with nothing inherited": "def look():\n    run_command('env', ['-i', 'docker', 'ps'], env=run_registry.docker_env())\n",
            "env with another host": "def look(a):\n    run_command('env', ['docker', '--host', a, 'ps'], env=run_registry.docker_env())\n",
        }
        for case, source in forms.items():
            with self.subTest(case=case):
                self.assertTrue(launch_scan.gate_bypasses(source))


# Rule G5: the one rule of the source scan.


class G5Scan(unittest.TestCase):
    def test_each_process_start_but_the_gate_is_flagged(self) -> None:
        forms = {
            "the launcher": "def look():\n    run_command('docker', ['ps'], env=run_registry.docker_env())\n",
            "the launcher for another program": "def look():\n    run_command('ssh', ['synthetic'], timeout=5)\n",
            "the launcher by its module": "def look():\n    process.run_command('docker', ['ps'], timeout=5)\n",
            "the launcher under another name": "go = run_command\ndef look():\n    go('docker', ['ps'])\n",
            "the launcher imported under another name": "from scripts.process import run_command as go\n",
            "subprocess": "import subprocess\n",
            "subprocess under another name": "import subprocess as sp\n",
            "a start of subprocess": "from subprocess import Popen\n",
            "Popen": "def look():\n    Popen(['docker', 'ps'])\n",
            "an exec": "def look():\n    os.execvp('docker', ['docker', 'ps'])\n",
            "a spawn": "def look():\n    os.spawnlp(os.P_WAIT, 'docker', 'docker', 'ps')\n",
            "os.system": "def look():\n    os.system('docker ps')\n",
            "os.popen": "def look():\n    os.popen('docker ps')\n",
            "posix_spawn": "def look():\n    os.posix_spawnp('docker', ['docker'], {})\n",
            "pty": "import pty\n",
            "asyncio": "async def look():\n    await asyncio.create_subprocess_exec('docker', 'ps')\n",
            "a shell": "def look():\n    start('docker ps', shell=True)\n",
            "the old environment": "def look():\n    return run_registry.docker_env()\n",
            "the old adapter": "def look():\n    return run_registry.local_docker(5)\n",
            "the old reader": "def look():\n    return run_registry.command_reader(start, 5)\n",
            "the old local reader": "def look():\n    return run_registry.local_reader(5)\n",
            "a gate for another module": "def look(registry):\n    return docker_gate.gate(registry, 'tests.fast.other')\n",
            "a gate made by its class": "def look(registry):\n    return docker_gate.Gate(registry, __name__)\n",
            "a launcher bound again": "run_command = print\n",
        }
        for case, source in forms.items():
            with self.subTest(case=case):
                self.assertTrue(launch_scan.gate_bypasses(source))

    def test_the_gate_s_own_forms_are_not_flagged(self) -> None:
        forms = {
            "the one import": "from scripts.process import TimeoutExpired, run_command\n",
            "a Docker command": "def look(registry):\n    return docker_gate.gate(registry, __name__).docker('ps', timeout=5)\n",
            "a typed start": "def look(registry):\n    return docker_gate.gate(registry, __name__).group('up', 'g', make=True, declared={}, timeout=5)\n",
            "another program": "def look():\n    return docker_gate.other(__name__, 'ssh', ['synthetic'], timeout=5)\n",
        }
        for case, source in forms.items():
            with self.subTest(case=case):
                self.assertEqual([], launch_scan.gate_bypasses(source))


E2E = Path(__file__).resolve().parents[1] / "e2e"
FAST = Path(__file__).resolve().parent
# The phase 2 runners on the Docker step gate (rule G5): ``launch_scan.GATE_RUNNERS``.
GATE_RUNNERS = launch_scan.GATE_RUNNERS
# The shared helpers of the runners (rule G5), and each statement of theirs that the scan flags and that stays, by module and its whole text, with its reason.
GATE_HELPERS = ("admitted_launch", "compose_model", "local_secrets", "owned_removal", "proven_gate", "run_minimal", "run_registry", "slot_teardown")
HELPER_LINES = {
    ("admitted_launch", "import subprocess"): "the hook of the process start (start_child), which refuses a start and starts nothing itself",
    ("admitted_launch", "BASE: Any = subprocess.Popen"): "the hook of the process start (start_child), which refuses a start and starts nothing itself",
    ("proven_gate", "result = run_command(program, arguments, input_text=stdin, timeout=timeout, keep_newlines=True, **options)"): (
        "launch, the one launcher of the file-owner runners of OFF_GATE: a runner of GATE_RUNNERS that calls it is flagged (launch_scan.PROVEN_STARTS)"
    ),
    ("proven_gate", 'return launch(("docker", *argv), stdin=stdin, timeout=timeout, via=via, env=None if via else run_registry.docker_env())'): (
        "the Docker command of a file-owner runner of OFF_GATE: a run on the step gate sends it through that gate before this line (_stepped)"
    ),
    ("proven_gate", "return run_registry.local_docker(timeout)"): "the reader of the file-owner runners of OFF_GATE, on this computer",
    ("run_registry", 'code, out, err = proven_gate.launch(["docker", *words], timeout=timeout, env=docker_env())'): (
        "local_docker, the round 6 adapter that the runners of OFF_GATE still take: no runner of GATE_RUNNERS reaches it, which the scan of each proves"
    ),
    ("local_secrets", 'done = run_command("docker", words, input_text=stdin, timeout=timeout, env=run_registry.docker_env())'): (
        "the one-off of the paused Bronze and Silver runners (OFF_GATE), which alone take this module"
    ),
}
# The launcher that a runner on the gate defines itself (``docker_gate.launcher_of`` takes its ``run_command``), by runner, with each of its flagged statements.
OWN_LAUNCHER = {
    "stack_dagster": (
        "from scripts.process import CompletedProcess, TimeoutExpired, run_bytes",
        "raw = run_bytes(program, args, timeout=timeout, env=env, input_bytes=None if input_text is None else input_text.encode())",
        (
            "def run_command( program: str, args: Sequence[str], *, timeout: float, input_text: str | None = None, env: dict[str, str] | None = None, "
            "keep_newlines: bool = True, ) -> CompletedProcess[str]:"
        ),
    ),
}
OFF_GATE = launch_scan.OFF_GATE


def flagged(path: Path) -> list[str]:
    lines = path.read_text().split("\n")
    return [launch_scan.flagged_text(lines, number) for number in launch_scan.gate_bypasses("\n".join(lines))]


def unlisted(path: Path, listed: Collection[str]) -> list[str]:
    """The place of each flagged statement that ``listed`` does not hold, as the module and the line: a failure shows no source text."""
    lines = path.read_text().split("\n")
    return [f"{path.stem}:{number}" for number in launch_scan.gate_bypasses("\n".join(lines)) if launch_scan.flagged_text(lines, number) not in listed]


class G5Sources(unittest.TestCase):
    """The scan of rule G5 over the sources: the phase 2 runners on the gate and the shared helpers start nothing but through the gate, and every other runner
    that starts a process is listed with its reason."""

    def test_no_runner_on_the_gate_starts_a_process_but_through_the_gate(self) -> None:
        found: list[str] = []
        for name in GATE_RUNNERS:
            path, own = E2E / f"{name}.py", OWN_LAUNCHER.get(name, ())
            if path.is_file() and tuple(flagged(path)) != own:
                found += unlisted(path, own) or [f"{name}: the statements of its own launcher are not each there once, in their order"]
        self.assertEqual([], found, "a runner on the gate starts a process past it")

    def test_the_launcher_that_a_runner_defines_is_reached_only_by_the_gate(self) -> None:
        """The Dagster runner decodes each reply once, strictly, so its launcher wraps ``run_bytes``: ``run_command`` alone calls ``run_texts``, which alone
        calls ``run_bytes``, and nothing of the module calls ``run_command``: the gate looks it up (``docker_gate.launcher_of``)."""
        for name in OWN_LAUNCHER:
            path = E2E / f"{name}.py"
            if not path.is_file():
                continue
            callers: dict[str, list[str]] = {"run_bytes": [], "run_texts": [], "run_command": []}
            tree = ast.parse(path.read_text())
            for top in tree.body:
                for node in ast.walk(top):
                    if isinstance(node, ast.Name | ast.Attribute) and (called := node.id if isinstance(node, ast.Name) else node.attr) in callers:
                        callers[called].append(getattr(top, "name", ""))
            self.assertEqual({"run_bytes": ["run_texts"], "run_texts": ["run_command"], "run_command": []}, callers)

    def test_the_scan_flags_a_start_through_the_file_owner_gate(self) -> None:
        for case, source in (
            ("by its module", "from tests.fast import proven_gate\ndef look():\n    proven_gate.launch(['docker', 'ps'], timeout=5)\n"),
            ("under another name", "from tests.fast import proven_gate as gate\ndef look(registry):\n    gate.launch(['docker', 'ps'], timeout=5)\n"),
            ("by its own name", "from tests.fast.proven_gate import launch\n"),
        ):
            with self.subTest(case=case):
                self.assertTrue(launch_scan.gate_bypasses(source))

    def test_a_word_on_any_line_of_a_flagged_statement_is_part_of_what_the_lists_compare(self) -> None:
        source = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="flagged_"))) / "synthetic.py"
        listed = "result = run_command(\n    'docker',\n    ['ps'],\n    timeout=5,\n)\n"
        source.write_text(listed)
        self.assertTrue(flagged(source) == ["result = run_command( 'docker', ['ps'], timeout=5, )"], "the statement is not read as its whole text")
        for changed, word, other in (("program", "'docker'", "'sudo'"), ("words", "['ps']", "['rm', 'x']"), ("options", "timeout=5", "timeout=5, env={}")):
            with self.subTest(changed=changed):
                source.write_text(listed.replace(word, other))
                wanted = ["result = run_command( 'docker', ['ps'], timeout=5, )".replace(word, other)]
                self.assertTrue(flagged(source) == wanted, "a changed word is not in the text that the lists compare")

    def test_no_shared_helper_starts_a_process_but_through_the_gate_or_a_listed_line(self) -> None:
        found = [place for name in GATE_HELPERS for place in unlisted(FAST / f"{name}.py", {line for module, line in HELPER_LINES if module == name})]
        self.assertEqual([], found, "a shared helper starts a process past the gate, in a line that is not listed")
        listed = {(name, line) for name in GATE_HELPERS for line in flagged(FAST / f"{name}.py")}
        gone = [f"{key[0]}: entry {number} of HELPER_LINES" for number, key in enumerate(HELPER_LINES, 1) if key not in listed]
        self.assertEqual([], gone, "a listed line is no longer flagged")

    def test_each_recreate_of_a_runner_on_the_gate_reads_and_replaces_through_the_gates_own_reader(self) -> None:
        """Rule G2: a recreate stops and removes each earlier container through the gate's ``destroy`` only when its reader is the gate's own
        (``admitted_launch.cleaner_of``). Any other reader sends the stop through ``Gate.docker``, which refuses it, so the recreate never runs: each
        ``launch_recreate`` of a runner on the gate takes a ``reader(...)`` call of its gate as its reader."""
        found: list[str] = []
        for name in GATE_RUNNERS:
            path = E2E / f"{name}.py"
            if not path.is_file():
                continue
            for node in ast.walk(ast.parse(path.read_text())):
                if not isinstance(node, ast.Call):
                    continue
                called = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
                if called != "launch_recreate":
                    continue
                reader = node.args[1] if len(node.args) > 1 else None
                if not (isinstance(reader, ast.Call) and isinstance(reader.func, ast.Attribute) and reader.func.attr == "reader"):
                    found.append(f"{name}:{node.lineno}")
        self.assertEqual([], found, "a recreate whose reader is not the gate's own")

    def test_a_listed_module_that_the_scan_does_not_flag_leaves_the_list(self) -> None:
        listed = {name for name in OFF_GATE if (E2E / f"{name}.py").is_file()}
        self.assertEqual([], sorted(name for name in listed if not flagged(E2E / f"{name}.py")), "a listed runner that starts no process off the gate")
        self.assertTrue(all(OFF_GATE.values()), "a listed runner has a reason")

    def test_the_runners_on_the_gate_are_computed(self) -> None:
        """Rule R1: a module that nobody listed is on the gate, and the reading of the call sites takes it, also when it reaches the gate only through a class
        of another module (finding 2 of round 9)."""
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="gate_runners_"))
        base, below = Path(folder) / "synthetic_base.py", Path(folder) / "synthetic_below.py"
        base.write_text(
            "from tests.fast import docker_gate\n\n\nclass Stack:\n    def docker(self, *args, timeout=5):\n"
            "        return docker_gate.gate(self.registry, __name__).docker(*args, timeout=timeout)\n"
        )
        below.write_text(
            "import synthetic_base\n\n\nclass Below(synthetic_base.Stack):\n    def docker(self, *args, timeout=5):\n"
            "        return super().docker(*args, timeout=timeout)\n\n    def halt(self, x):\n        self.docker('stop', x)\n"
        )
        (Path(folder) / "commit_guards.py").write_text("")
        self.assertEqual(("synthetic_base", "synthetic_below"), launch_scan.gate_runners(Path(folder)))
        with mock.patch.object(gate_sites, "E2E", Path(folder)):
            reading = gate_sites.Reading(launch_scan.gate_runners(Path(folder)))
        words = {words[:1] for site in reading.sites() for words in site.words if site.place.startswith("synthetic_base")}
        self.assertIn(("stop",), words)

    def test_each_module_of_the_folder_is_on_the_gate_or_listed(self) -> None:
        modules = {path.stem for path in E2E.glob("*.py")}
        self.assertEqual(launch_scan.gate_runners(), GATE_RUNNERS)
        self.assertEqual(modules, set(GATE_RUNNERS) | (set(OFF_GATE) & modules))
        if "stack_groups" in modules:
            # The Git-ignored runners are here: a folder that lost most of them would prove little.
            self.assertGreaterEqual(len(GATE_RUNNERS), 26)
        sys.stderr.write(f"runners on the gate: {len(GATE_RUNNERS)} of {len(modules)} modules\n")


if __name__ == "__main__":
    unittest.main()
