"""The local mode of the Dagster runner makes only resources of its own token that the registry holds first, removes only those, keeps its image tags
(owner decision B, Dec 15 2026) and saves no output.

The runner stays untracked, so each test skips when it is not on this machine. Docker is a stand-in engine (``tests.fast.test_run_registry.Engine``): no
command reaches the real launcher, and no Dagster runs here.

Failure modes covered here:

- A resource is made before the registry holds it, or without the run's token in its name, or the run leaves behind a container, volume or network that it
  made, or removes an image tag that it built.
- The tampered build's client is lost after pip printed its refusal, and the fault check counts the refusal and the run saves a pass.
- A name of the run is there before its setup, and the run changes or removes something.
- The output of a build, a one-off container or a Compose command of the local setup is saved or printed.
- A command that the stop rule refused, or whose process never started, leaves its resources marked as made by it, also when the stop came while its
  program was being found; or a started command that lost its reply loses its mark.
- A record or a console line can hold a value, or a removal does not go through the shared cleaner.
"""

from __future__ import annotations

import ast
import contextlib
import dataclasses
import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import yaml

from scripts.process import CompletedProcess
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import admitted_launch, data_cache, host_target, local_secrets, run_minimal, run_registry, run_save
from tests.fast.dagster_state_support import launches_bytes
from tests.fast.gate_stand_in import bare, with_images
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_pilot_runners import old_removals
from tests.fast.test_run_registry import Engine
from tests.slow.test_runner_jobs_records import (
    OUTPUT,
    SERVICES,
    Docker,
    context_arguments,
    deploy_contexts,
    dockerfile_contexts,
    named_volumes,
)
from tests.slow.test_runner_stack_services import CODE_LOCATION_INPUTS, DAGSTER_LINES, GivenFiles, owners_given

NAME = "stack_dagster"
RUN = "0a1b2c3d"
# The fixed suffix of every launch-unique name in these tests (``run_registry.launch_name``, design M4).
SUFFIX = "feedcbfb"
PROJECT = f"p3_dagster-{RUN}-{SUFFIX}"
IMAGE = f"surgical-risk-dagster:1.13.31-{RUN}-{SUFFIX}"


# The line that pip prints for a file whose hash differs from the lock file's, as BuildKit's plain output shows it: after the step's number and time.
PIP_REFUSAL = (
    "ERROR: THESE PACKAGES DO NOT MATCH THE HASHES FROM THE REQUIREMENTS FILE. If you have updated the package versions, please update the hashes. "
    "Otherwise, examine the package contents carefully; someone may have tampered with them."
)
REFUSED_BUILD = f"#9 [5/12] RUN pip install --require-hashes --requirement requirements.txt\n#9 3.204 {PIP_REFUSAL}\n#9 3.204     alembic==1.20.1\n"
# Another failure of the same step, whose output repeats the expected words: in a line of the Dockerfile that BuildKit shows around the failed one and in
# the command that it echoes.
OTHER_FAILED_BUILD = (
    f"#9 [5/12] RUN echo '{PIP_REFUSAL}' && pip install --require-hashes\n"
    "#9 0.712 ERROR: Could not find a version that satisfies the requirement alembic==1.20.1\n"
    "  61 |     # the build stops when files do not match the hashes\n"
    f"  61 |     # pip then prints: 3.204 {PIP_REFUSAL}\n"
    "  62 | >>> RUN pip install --require-hashes --requirement /opt/dagster/requirements.txt\n"
)


class DagsterDocker(Docker):
    """The stand-in engine of a local Dagster run: its one-off containers answer, and the build of the tampered context fails with ``refused_build``, by
    default at the hash check."""

    refused_build = (1, REFUSED_BUILD)

    def answer(self, program: str, words: list[str]) -> tuple[int, str]:
        if program == "docker" and words[0] == "run":
            self.commands.append(words)
            name = words[words.index("--name") + 1]
            if name not in self.registered():
                self.unregistered.append(name)
            return 0, "999\n" if "alpine:3.20" in words else "(3, 14) 1.13.31\n"
        if program == "docker" and words[0] == "build" and words[words.index("--tag") + 1].endswith("-tampered"):
            self.commands.append(words)
            code, output = self.refused_build
            return code, f"{OUTPUT}\n{output}"
        return super().answer(program, words)


def engine_reads(engine: Engine, answer: Callable[..., Any]) -> Callable[..., Any]:
    """The launcher of the runner: the stand-in engine answers the reads of a launch's free check (design M4) with the error text apart, and ``answer`` each
    command that makes something."""

    def run_command(program: str, words: list[str], **options: Any) -> Any:
        if admitted_launch.plain_read([program, *words]):
            return CompletedProcess(words, *engine.apart(list(words)))
        return answer(program, words, **options)

    return run_command


def launch_stack(case: unittest.TestCase, answer: Callable[..., Any], engine: Engine) -> tuple[Any, Any, run_registry.Registry, Path]:
    """The runner and its real stack of a local run in a folder of ``case``: ``answer`` gives the reply of each command that makes something, as text, and
    ``engine`` answers the reads of the free check."""
    runner: Any = import_runner(NAME)
    folder = Path(case.enterContext(tempfile.TemporaryDirectory(prefix="dagster_launch_")))
    registry = run_registry.Registry(folder, RUN)
    data_cache.write_text(folder / runner.RECREATE_FILE, admitted_launch.EMPTY_OVERRIDE)
    record = run_minimal.MinimalRecord(feature="fast test", slug=NAME, rerun="none", sources=(Path(runner.__file__),))
    stack = runner.Stack(runner.Local(folder, folder / "secrets", PROJECT, registry), record, [])
    stack.registry = registry
    case.enterContext(mock.patch.object(runner, "run_bytes", launches_bytes(bare(engine_reads(engine, answer)))))
    return runner, stack, registry, folder


def docker_that_runs(case: unittest.TestCase, script: str) -> None:
    """A program ``docker`` that runs the Python ``script``, on the path of the run's context: the Docker step gate starts it for real."""
    folder = Path(case.enterContext(tempfile.TemporaryDirectory(prefix="docker_bytes_")))
    program = folder / "docker"
    program.write_text(f"#!{sys.executable} -I\n{script}\n")
    program.chmod(0o755)
    context = dataclasses.replace(run_registry.CONTEXT, path=f"{folder}{os.pathsep}{os.environ['PATH']}")
    case.enterContext(mock.patch.object(run_registry, "CONTEXT", context))


@unittest.skipUnless(present(NAME), ABSENT)
class DagsterLocalRun(unittest.TestCase):
    def drive(
        self,
        refused: Any = None,
        there: dict[tuple[str, str], str] | None = None,
        refused_build: tuple[int, str] = (1, REFUSED_BUILD),
        differing: tuple[str, ...] = (),
    ) -> SimpleNamespace:
        """``main`` of the local mode with the run's token ``RUN``, Docker stood in and one passing case in the place of the cases of the stack. ``there`` are
        resources, by kind and name with their label, that the engine holds before the run."""
        private_tempdir(self)
        runner: Any = import_runner(NAME)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="dagster_local_run_")))
        for tracked in ("compose", "orchestration"):
            (root / tracked).symlink_to(ROOT / tracked)
        docker = DagsterDocker(root, refused or (lambda words: False))
        docker.refused_build = refused_build
        given = GivenFiles(docker)
        for (kind, name), label in (there or {}).items():
            docker.engine.add(kind, name, label)
        reached: list[str] = []

        def cases(stack: Any, scratch: Path, *, local: bool) -> None:
            reached.append(stack.target.project)
            # Texts that the runner's source writes: the record keeps no other.
            runner.record_of(stack).check("preflight", "setup", "preflight", True)

        printed, errors = io.StringIO(), io.StringIO()
        patches: list[contextlib.AbstractContextManager[Any]] = [
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
            mock.patch.object(run_registry, "launch_name", lambda registry, stem: f"{stem}-{registry.run}-{SUFFIX}"),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(runner, "ROOT", root),
            mock.patch.object(runner, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            # Every Docker command of the run, the cleaner's too, goes through the Docker step gate to the runner's launcher (rule G1).
            mock.patch.object(runner, "run_bytes", launches_bytes(bare(with_images(given)))),
            *owners_given(*differing),
            mock.patch.object(runner, "free_port", lambda taken: 15700 + len(taken)),
            mock.patch.object(runner, "cases", cases),
            mock.patch("scripts.process.subprocess.Popen", side_effect=AssertionError("a command reached the real launcher")),
            mock.patch.object(runner.sys, "argv", ["stack_dagster"]),
            contextlib.redirect_stdout(printed),
            contextlib.redirect_stderr(errors),
        ]
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            code = runner.main()
        (folder,) = (root / "runs").iterdir()
        record = json.loads((folder / "record.json").read_text())
        saved = [json.dumps(record), printed.getvalue(), errors.getvalue(), *(path.read_text() for path in [folder / "log.txt"] if path.is_file())]
        failed = [(item["case"], item["observed"]) for item in record["observations"] if not item["passed"]]
        return SimpleNamespace(
            code=code, record=record, saved="\n".join(saved), docker=docker, folder=folder, failed=failed, reached=reached, root=root, given=given
        )

    def test_each_secret_file_belongs_to_the_user_of_its_container_before_the_first_start(self) -> None:
        given = self.drive().given
        self.assertEqual([DAGSTER_LINES, "up"], given.steps[:2])
        self.assertEqual({True}, set(given.mounted))
        self.assertEqual(list(local_secrets.CODE_LOCATION_STAND_INS), given.stand_ins)
        self.assertEqual(CODE_LOCATION_INPUTS, given.inputs)

    def test_a_secret_file_that_keeps_another_owner_starts_no_service(self) -> None:
        result = self.drive(differing=("dagster",))
        self.assertEqual((1, [], [DAGSTER_LINES]), (result.code, result.reached, result.given.steps))
        self.assertIn("secret files", [case for case, _ in result.failed])

    def assert_left(self, result: SimpleNamespace, expected: set[tuple[str, str]]) -> None:
        """The engine holds ``expected`` and nothing else after the run, so every other resource of the run is removed, and no command removed or untagged an
        image."""
        self.assertEqual(expected, set(result.docker.engine.held))
        self.assertEqual([], [words for words in result.docker.commands if words[:2] == ["image", "rm"] or "rmi" in words], "a command removed an image tag")

    def test_a_local_run_makes_only_registered_resources_of_its_token_saves_no_output_and_keeps_only_its_image_tag(self) -> None:
        result = self.drive()
        self.assertEqual((0, "pass", run_minimal.CLEAN), (result.code, result.record["outcome"], result.record["cleanup"]), result.failed)
        self.assertEqual(([PROJECT], []), (result.reached, result.docker.unregistered))
        # The image's build left its tag, and the refused build of the tampered copy left none.
        self.assert_left(result, {("image", IMAGE)})
        entries = run_registry.Registry.load(result.folder / "registry.jsonl")
        self.assertTrue(all(RUN in entry.name for entry in entries.entries()))
        self.assertEqual({f"{PROJECT}_{volume}" for volume in named_volumes(SERVICES)}, {entry.name for entry in entries.entries("volume")})
        self.assertEqual({IMAGE, f"{IMAGE}-tampered"}, {entry.name for entry in entries.entries("image")})
        tags = [words[words.index("--tag") + 1] for words in result.docker.commands if words[0] == "build"]
        self.assertEqual([IMAGE, f"{IMAGE}-tampered"], tags)
        self.assertNotIn(OUTPUT, result.saved)

    def test_each_image_build_names_every_context_that_the_deploys_list_gives_for_the_dagster_image(self) -> None:
        result = self.drive()
        builds = [words for words in result.docker.commands if words[0] == "build"]
        self.assertEqual(2, len(builds))
        for words in builds:
            self.assertEqual(deploy_contexts(result.root), context_arguments(words))
            self.assertEqual(dockerfile_contexts(), set(context_arguments(words)))

    def test_the_tampered_build_passes_only_on_pips_own_refusal_line_from_a_build_that_failed(self) -> None:
        summary = f"------\n > [5/12] RUN pip install --require-hashes:\n3.204 {PIP_REFUSAL}\n------\n"
        self.assertEqual((0, "pass"), (lambda found: (found.code, found.record["outcome"]))(self.drive(refused_build=(1, summary))))
        builds: tuple[tuple[str, tuple[int, str]], ...] = (
            ("another failure that repeats the words", (1, OTHER_FAILED_BUILD)),
            ("a text of its own that holds the words", (1, "these packages do not match the hashes\n")),
            ("the refusal with more on its line", (1, f"#9 3.204 {PIP_REFUSAL} and another thing\n")),
            ("the refusal from a build that did not fail", (0, REFUSED_BUILD)),
        )
        for what, build in builds:
            with self.subTest(what):
                result = self.drive(refused_build=build)
                self.assertEqual((1, "fail"), (result.code, result.record["outcome"]))
                self.assertIn("image build with a changed hash", [case for case, _ in result.failed])
                self.assertNotIn(OUTPUT, result.saved)

    def test_a_tampered_build_whose_client_a_signal_ended_fails_the_run_though_pip_printed_its_refusal(self) -> None:
        """A lost reply is no evidence of the expected refusal. The launch is lost, its tag is kept by design and the cleanup is clean, so the check itself has
        to fail."""
        for number in (signal.SIGTERM, signal.SIGKILL):
            with self.subTest(signal=number.name):
                result = self.drive(refused_build=(-number, REFUSED_BUILD))
                self.assertEqual((1, "fail", run_minimal.CLEAN), (result.code, result.record["outcome"], result.record["cleanup"]))
                self.assertEqual(["image build with a changed hash"], [case for case, _ in result.failed])
                self.assertNotIn(OUTPUT, result.saved)

    def test_a_first_start_that_fails_removes_what_its_up_made_and_runs_no_case(self) -> None:
        result = self.drive(refused=lambda words: "up" in words)
        self.assertEqual((1, "fail", []), (result.code, result.record["outcome"], result.reached))
        self.assertEqual([], result.docker.unregistered)
        self.assert_left(result, {("image", IMAGE)})
        self.assertIn("first start", [case for case, _ in result.failed])
        self.assertNotIn(OUTPUT, result.saved)

    def test_a_name_of_the_run_that_is_there_before_its_launch_launches_nothing_of_it_and_stays(self) -> None:
        # Design M4: each launch reads its names free first; a taken one launches nothing, stays as it was, and the record says so.
        for kind, name in (("volume", f"{PROJECT}_dagster_storage"), ("image", IMAGE), ("container", f"{PROJECT}-postgres-1")):
            with self.subTest(kind=kind):
                there = {(kind, name): "com.docker.compose.project=another"}
                result = self.drive(there=there)
                self.assertEqual((1, []), (result.code, result.reached))
                # The image is built before the other launches, so its tag stays unless the taken name is that tag.
                self.assert_left(result, {*there, ("image", IMAGE)})
                self.assertEqual([], [words for words in result.docker.commands if "up" in words or (words[0] == "build" and name in words)])
                self.assertIn('"refused, not launched": true', json.dumps(result.record))

    def test_a_command_that_never_starts_or_that_a_stop_refused_leaves_nothing_marked(self) -> None:
        # ``dispatched`` moved with its one user, stack_jobs_records, which is not on the one launch path yet; the stop rule's NotSent is this runner's.
        if not present("stack_jobs_records"):
            self.skipTest("stack_jobs_records is not on this machine")
        runner: Any = import_runner("stack_jobs_records")
        runner.NotSent = import_runner(NAME).NotSent
        with tempfile.TemporaryDirectory() as folder:
            registry = run_registry.Registry(Path(folder), RUN)
            entry = registry.add("volume", f"p_{RUN}_data")

            def never_starts() -> None:
                raise FileNotFoundError("no docker on the path")

            with self.assertRaises(FileNotFoundError):
                runner.dispatched(lambda: registry.sending(entry), never_starts)
            self.assertFalse(registry.sent(entry))

            def refused() -> None:
                raise runner.NotSent

            with self.assertRaises(runner.NotSent):
                runner.dispatched(lambda: registry.sending(entry), refused)
            self.assertFalse(registry.sent(entry))
            submitted: list[str] = []
            with run_save.stop_rule():
                with contextlib.suppress(run_save.Stopped):
                    signal.raise_signal(signal.SIGTERM)
                with contextlib.suppress(run_save.Stopped):
                    runner.dispatched(lambda: registry.sending(entry), lambda: submitted.append("after the stop"))
            self.assertEqual(([], False), (submitted, registry.sent(entry)))


@unittest.skipUnless(present(NAME), ABSENT)
class DagsterOneLaunchPath(unittest.TestCase):
    """Design M4 in the local mode: each Compose ``up``, image build and one-off container reads its names free before its launch, and a taken name launches
    nothing; each recreate of the daemon takes a fresh launch-unique name, read free and named in the project's override file (rule M4.1(c))."""

    def stack(self) -> tuple[Any, Any, run_registry.Registry, Engine, list[list[str]], Path]:
        engine = Engine()
        sent: list[list[str]] = []

        def command(program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
            sent.append(list(arguments))
            if "--force-recreate" in arguments:
                named = yaml.safe_load((folder / runner.RECREATE_FILE).read_text())["services"][runner.DAEMON_SERVICE]["container_name"]
                engine.add("container", named, f"{run_registry.COMPOSE_LABEL}={PROJECT}")
            if arguments[0] in ("stop", "rm"):
                # The gate stops and removes the container of an earlier recreate.
                return CompletedProcess(arguments, *engine.apart(list(arguments)))
            return CompletedProcess(arguments, 0, "", "")

        runner, stack, registry, folder = launch_stack(self, command, engine)
        return runner, stack, registry, engine, sent, folder

    def refused(self, stack: Any, runner: Any) -> list[bool]:
        return [item.values.get("flags", {}).get("refused, not launched", False) for item in stack.record.observations if item.case == runner.REFUSED_CASE]

    def test_an_up_reads_each_name_of_the_project_free_first_and_a_taken_one_launches_nothing(self) -> None:
        for taken in (False, True):
            with self.subTest(taken=taken):
                runner, stack, registry, engine, sent, _ = self.stack()
                run_registry.register_project(registry, ROOT / "compose", PROJECT, runner.SCRATCH_SERVICES)
                if taken:
                    engine.add("volume", f"{PROJECT}_dagster_storage", "com.docker.compose.project=another")
                code, _ = stack.up("start of the local PostgreSQL", ("postgres",), "--wait")
                ups = [words for words in sent if "up" in words]
                if taken:
                    self.assertEqual((1, [], [True]), (code, ups, self.refused(stack, runner)))
                else:
                    self.assertEqual((0, 1, []), (code, len(ups), self.refused(stack, runner)))
                cleared = [entry.name for entry in registry.entries() if registry.cleared(entry)]
                self.assertEqual([] if taken else [f"{PROJECT}-postgres-1"], [name for name in cleared if name.endswith("-1")])

    def test_a_build_and_a_one_off_read_their_names_free_first_and_a_taken_one_launches_nothing(self) -> None:
        runner, stack, registry, engine, sent, folder = self.stack()
        image, container = registry.add("image", IMAGE), registry.add("container", f"{PROJECT}_versions", f"{run_registry.COMPOSE_LABEL}={PROJECT}")
        engine.add("image", IMAGE, "synthetic.owner=another")
        engine.add("container", f"{PROJECT}_versions", "synthetic.owner=another")
        self.assertIsNone(stack.build("build of the image", image, str(folder)), "a refused build has no exit code")
        self.assertEqual(1, stack.one_off("run of the versions container", container, ["alpine:3.20", "true"], 30).returncode)
        self.assertEqual(([], [True, True]), (sent, self.refused(stack, runner)))
        self.assertEqual([False, False], [registry.cleared(entry) for entry in (image, container)])

    def test_each_recreate_of_the_daemon_takes_a_fresh_name_read_free_and_named_in_the_override(self) -> None:
        runner, stack, registry, _, sent, folder = self.stack()
        run_registry.register_project(registry, ROOT / "compose", PROJECT, runner.SCRATCH_SERVICES)
        for name in ("recreate of the daemon with a wrong password", "recreate of the daemon with the right password"):
            self.assertEqual(0, stack.recreate(name, runner.DAEMON_SERVICE)[0])
        fresh = [entry for entry in registry.entries("container") if entry.name.startswith(f"{runner.DAEMON_SERVICE}-{RUN}-")]
        named = yaml.safe_load((folder / runner.RECREATE_FILE).read_text())["services"][runner.DAEMON_SERVICE]["container_name"]
        self.assertEqual((2, 2, fresh[-1].name), (len(fresh), len({entry.name for entry in fresh}), named))
        self.assertTrue(all(registry.cleared(entry) for entry in fresh))
        # Every command of the project reads the override, so no later command starts the daemon under an earlier name.
        projects = [words for words in sent if words[0] == "compose"]
        self.assertEqual(2, len(projects))
        self.assertTrue(all(str(folder / runner.RECREATE_FILE) in words for words in projects))
        # The one other thing sent is the stop and the removal of the first recreate's container, before the second one starts.
        self.assertEqual(["compose", "stop", "rm", "compose"], [words[0] for words in sent])


@unittest.skipUnless(present(NAME), ABSENT)
class DagsterSource(unittest.TestCase):
    def test_no_record_of_the_runner_can_hold_a_value(self) -> None:
        self.assertEqual([], run_minimal.source_problems((ROOT / "tests" / "e2e" / f"{NAME}.py").read_text()))

    def test_the_runner_removes_nothing_but_through_the_shared_cleaner(self) -> None:
        source = (ROOT / "tests" / "e2e" / f"{NAME}.py").read_text()
        # ``Markers.delete`` is the shared cleaner's reach to a registered marker; its ``rm`` runs only from the cleaner.
        [adapter] = [node for node in ast.parse(source).body if isinstance(node, ast.ClassDef) and node.name == "Markers"]
        inside = range(adapter.lineno, (adapter.end_lineno or adapter.lineno) + 1)
        self.assertEqual([], [found for found in old_removals(source) if found[1] not in inside])
        # No removal by the project's label is left: the one cleanup removes each name of the run by that exact name (design M4).
        self.assertEqual(0, source.count("remove_project("))


@unittest.skipUnless(present(NAME), ABSENT)
class SocketGroupProbe(unittest.TestCase):
    """The probe of the Docker socket's group reads its number through ``tests.fast.tool_reply.probe_number`` and starts from the image on this computer."""

    def probe(self, code: int, out: str, err: str) -> tuple[str, list[str]]:
        sent: list[str] = []

        def answer(_program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
            sent.extend(arguments)
            return CompletedProcess(arguments, code, out, err)

        runner, stack, _, _ = launch_stack(self, answer, Engine())
        return runner.socket_group(stack, SimpleNamespace(project=PROJECT)), sent

    def test_control_exit_0_one_whole_number_line_and_no_standard_error_give_the_group(self) -> None:
        self.assertEqual("177", self.probe(0, "177\n", "")[0])

    def test_any_other_reply_is_no_group(self) -> None:
        """Round 1 took 177 for the group of the socket in each of these (it stripped the text and read exit code and standard error nowhere)."""
        for label, reply in (
            ("a failed probe", (1, "177\n", "")),
            ("a signal", (-9, "177\n", "")),
            ("no line break", (0, "177", "")),
            ("a warning on standard error", (0, "177\n", "WARNING: a notice\n")),
            ("a space before the number", (0, " 177\n", "")),
            ("a carriage return", (0, "177\r\n", "")),
            ("two lines", (0, "177\n177\n", "")),
            ("a number of another script", (0, "\u0661\u0667\u0667\n", "")),
            ("a leading zero", (0, "0177\n", "")),
            ("no output", (0, "", "")),
        ):
            with self.subTest(label):
                self.assertNotEqual("177", self.probe(*reply)[0])
                self.assertEqual("invalid", self.probe(*reply)[0])

    def test_the_one_off_never_pulls_its_image(self) -> None:
        _, sent = self.probe(0, "177\n", "")
        self.assertEqual(["run", "--pull", "never"], sent[:3])
        self.assertEqual(1, sum(word.startswith("--pull") for word in sent))
        self.assertLess(sent.index("--pull"), sent.index("alpine:3.20"))


@unittest.skipUnless(present(NAME), ABSENT)
class PublishedWebPort(unittest.TestCase):
    """The host run reads the web server's published port through ``tests.fast.tool_reply.published_port``: one whole line of an IPv4 address and a port on
    the standard output, an empty standard error, and the two streams as the command wrote them, apart."""

    def port(self, code: int, out: str, err: str = "") -> int:
        runner: Any = import_runner(NAME)
        stack = SimpleNamespace(compose_apart=lambda *_arguments: (code, out, err))
        return int(runner.published_web_port(stack))

    def test_control_one_whole_line_gives_the_port(self) -> None:
        self.assertEqual(3001, self.port(0, "127.0.0.1:3001\n"))

    def test_any_other_reply_gives_no_port(self) -> None:
        for label, code, out, err in (
            ("a failed command", 1, "127.0.0.1:3001\n", ""),
            ("a cut line", 0, "127.0.0.1:3001", ""),
            ("a warning before the line", 0, "a notice\n127.0.0.1:3001\n", ""),
            ("two published addresses", 0, "127.0.0.1:3001\n[::]:3001\n", ""),
            ("a port of 4,500 digits", 0, "127.0.0.1:" + "9" * 4500 + "\n", ""),
            ("port 0", 0, "127.0.0.1:0\n", ""),
            ("a name", 0, "localhost:3001\n", ""),
            ("the address on the error output alone", 0, "", "127.0.0.1:3001\n"),
            ("a notice on the error output", 0, "127.0.0.1:3001\n", "a notice\n"),
            ("an address with every octet past 255", 0, "999.999.999.999:3001\n", ""),
        ):
            with self.subTest(label):
                self.assertEqual(0, self.port(code, out, err))


@unittest.skipUnless(present(NAME), ABSENT)
class PublishedWebPortOnTheRealTargets(unittest.TestCase):
    """Round 3: the port was read from the two streams in one text and from output whose bare carriage return became a line feed, so the address on the
    error output alone, and ``127.0.0.1:3001`` and a bare carriage return, were a port. Both targets give the streams apart and as the command wrote them."""

    REPLIES = (
        ("the address on the standard output", "127.0.0.1:3001\n", "", 3001),
        ("the address on the error output alone", "", "127.0.0.1:3001\n", 0),
        ("a bare carriage return for the line break", "127.0.0.1:3001\r", "", 0),
        ("a bare carriage return and a line break on the error output", "127.0.0.1:3001", "\n", 0),
        ("an address with every octet past 255", "999.999.999.999:3001\n", "", 0),
        ("a notice on the error output", "127.0.0.1:3001\n", "a notice\n", 0),
    )

    def setUp(self) -> None:
        self.runner: Any = import_runner(NAME)

    def local(self, out: str, err: str) -> Any:
        stack = self.runner.Stack(self.runner.Local(Path("."), Path("."), "offline", gate_record()), SimpleNamespace(commands=[]), [])
        docker_that_runs(self, f"import sys; sys.stdout.write({out!r}); sys.stderr.write({err!r})")
        return stack

    def host(self) -> Any:
        remote = object.__new__(self.runner.Remote)
        remote.machine = host_target.Machine("192.0.2.1", "synthetic")
        remote.compose_directory, remote.secrets_directory, remote.project = "/opt/platform/compose", "/opt/platform/secrets", ""
        return self.runner.Stack(remote, SimpleNamespace(commands=[]), [])

    @staticmethod
    def ssh_that_answers(out: str, err: str) -> Any:
        """The SSH call, answering with the bytes of ``out`` and ``err`` as ``run_bytes`` gives them: the runner decodes them once and keeps every newline."""

        def command(_program: str, _arguments: list[str], **_: object) -> SimpleNamespace:
            return SimpleNamespace(args="ssh", returncode=0, stdout=out.encode(), stderr=err.encode())

        return command

    def test_the_local_target_reads_the_port_only_from_a_whole_standard_output(self) -> None:
        for label, out, err, port in self.REPLIES:
            with self.subTest(label):
                self.assertEqual(port, self.runner.published_web_port(self.local(out, err)))

    def test_the_host_target_reads_the_port_only_from_a_whole_standard_output(self) -> None:
        for label, out, err, port in self.REPLIES:
            with (
                self.subTest(label),
                mock.patch.object(host_target, "ssh_arguments", lambda *_: []),
                mock.patch.object(self.runner, "run_bytes", self.ssh_that_answers(out, err)),
            ):
                self.assertEqual(port, self.runner.published_web_port(self.host()))

    def test_the_streams_stay_apart_in_what_the_password_search_reads(self) -> None:
        stack = self.local("127.0.0.1:3001\n", "a notice\n")
        self.runner.published_web_port(stack)
        self.assertEqual(["127.0.0.1:3001\na notice\n"], stack.outputs)


@unittest.skipUnless(present(NAME), ABSENT)
class EveryReplyIsDecodedOnceFromItsBytes(unittest.TestCase):
    """Round 4: ``Local.run`` kept the newlines by decoding with ``os.fsdecode``, which turns a byte that is no UTF-8 into a lone surrogate, and an exit-0
    ``docker inspect`` reply with the byte 0xff inside an environment string passed the password check as valid JSON. Every reply of both targets becomes
    text in one place, from the bytes that the command wrote, as strict UTF-8 that keeps every newline as it came: a reply with a byte that is no UTF-8
    is no valid read (it raises; the bytes are kept as they are for the password search)."""

    INVALID = (
        ("a byte 0xff inside a string", b'{"Env": ["A=\xff"]}\n', b""),
        ("a byte 0xff on the error output", b"{}\n", b"warning \xff\n"),
        ("a multibyte character that is cut", b'{"Env": ["A=\xc3"]}\n', b""),
        ("an encoded surrogate", b'{"Env": ["A=\xed\xa0\x80"]}\n', b""),
        ("an overlong form", b'{"Env": ["A=\xc0\xaf"]}\n', b""),
    )
    VALID = (
        ("ASCII", b"{}\n", b"", "{}\n", ""),
        ("a character of two bytes", '{"Env": ["A=é"]}\n'.encode(), b"", '{"Env": ["A=é"]}\n', ""),
        ("a bare carriage return and a carriage return with a line feed", b"a\rb\r\nc\n", b"x\ry\r\n", "a\rb\r\nc\n", "x\ry\r\n"),
        ("nothing", b"", b"", "", ""),
    )

    def setUp(self) -> None:
        self.runner: Any = import_runner(NAME)

    def local(self) -> Any:
        return self.runner.Stack(self.runner.Local(Path("."), Path("."), "offline", gate_record()), SimpleNamespace(commands=[]), [])

    def host(self) -> Any:
        remote = object.__new__(self.runner.Remote)
        remote.machine = host_target.Machine("192.0.2.1", "synthetic")
        remote.compose_directory, remote.secrets_directory, remote.project = "/opt/platform/compose", "/opt/platform/secrets", ""
        return self.runner.Stack(remote, SimpleNamespace(commands=[]), [])

    @staticmethod
    def ssh_that_answers(out: bytes, err: bytes) -> Any:
        """The SSH call, answering with the bytes ``out`` and ``err`` as ``run_bytes`` gives them, so that no test of this class can reach a real SSH."""

        def run_bytes(_program: str, _arguments: list[str], **_: object) -> SimpleNamespace:
            return SimpleNamespace(args="ssh", returncode=0, stdout=out, stderr=err)

        return run_bytes

    def read(self, target: str, how: str, out: bytes, err: bytes) -> Any:
        """The reply of one command of ``target`` read by ``how`` (``run`` or ``run_apart`` of the stack), and the stack."""
        script = f"import sys; sys.stdout.buffer.write({out!r}); sys.stderr.buffer.write({err!r})"
        if target == "local":
            docker_that_runs(self, script)
        stack = self.local() if target == "local" else self.host()
        reader = getattr(stack, how)
        if target == "local":
            return stack, lambda: reader(["docker", "inspect", "synthetic"])
        patches: tuple[Any, ...] = (
            mock.patch.object(host_target, "ssh_arguments", lambda *_: []),
            mock.patch.object(self.runner, "run_bytes", self.ssh_that_answers(out, err)),
        )

        def call() -> Any:
            with contextlib.ExitStack() as patched:
                for patch in patches:
                    patched.enter_context(patch)
                return reader(["docker", "inspect", "synthetic"])

        return stack, call

    def test_a_reply_with_a_byte_that_is_no_utf_8_is_no_valid_read_on_either_target(self) -> None:
        for target in ("local", "host"):
            for how in ("run", "run_apart"):
                for label, out, err in self.INVALID:
                    with self.subTest(target=target, how=how, label=label):
                        stack, call = self.read(target, how, out, err)
                        with self.assertRaises(ValueError) as caught:
                            call()
                        self.assertEqual("UndecodableReply", type(caught.exception).__name__)
                        # Every byte stays for the password search (what is UTF-8 is read, ``tool_reply.kept_text``) and the error names no byte.
                        self.assertEqual([out + err], [kept.encode("utf-8", "surrogateescape") for kept in stack.outputs])
                        self.assertNotIn("xff", str(caught.exception).lower())

    def test_a_reply_that_is_utf_8_is_read_with_every_newline_as_it_came(self) -> None:
        for target in ("local", "host"):
            for label, out, err, text, error_text in self.VALID:
                with self.subTest(target=target, label=label):
                    stack, call = self.read(target, "run_apart", out, err)
                    self.assertEqual((0, text, error_text), call())
                    stack, call = self.read(target, "run", out, err)
                    self.assertEqual((0, text + error_text), call())

    def test_what_a_command_wrote_before_its_deadline_is_kept_for_the_password_search_on_every_reader(self) -> None:
        """``Local.run_apart`` let a deadline's error out with nothing kept, while the address listing and the host's reader kept what the command wrote
        before it (tool-reply module, part A, round 4 review): the one place where a reply becomes text keeps the partial reply of a deadline too."""
        script = "import sys, time; sys.stdout.write('partial-out'); sys.stdout.flush(); sys.stderr.write('partial-err'); sys.stderr.flush(); time.sleep(30)"
        docker_that_runs(self, script)
        for how in ("run", "run_apart"):
            with self.subTest(how=how):
                stack = self.local()
                with self.assertRaises(subprocess.TimeoutExpired):
                    getattr(stack, how)(["docker", "inspect", "synthetic"], timeout=2)
                self.assertEqual(["partial-outpartial-err"], stack.outputs)

    def test_the_password_check_does_not_pass_on_a_configuration_with_a_byte_that_is_no_utf_8(self) -> None:
        """The probe of round 4, from the reply to the check: the exit-0 reply of ``docker inspect`` of a container, whose environment holds the byte 0xff."""
        reply = b'{"Env": ["PASSWORD_FILE=/run/secrets/x", "NOTE=\xff"], "User": "dagster"}\n'
        stack, call = self.read("local", "run", reply, b"")
        with self.assertRaises(ValueError):
            code, text = call()
            environment = (self.runner.parse_object(text) or {}).get("Env")
            self.assertFalse(code == 0 and isinstance(environment, list) and all(isinstance(entry, str) for entry in environment), "a valid read")


@unittest.skipUnless(present(NAME), ABSENT)
class ImageVersionsProbe(unittest.TestCase):
    """The image case passed when the versions container printed the versions with no line break, wrote a warning on standard error and exited 1: it took
    the standard output stripped and read neither the exit status nor the error output. Round 3: the exit 0, the one whole line and an empty error output."""

    def built(self, code: int, out: str, err: str) -> bool:
        def answer(_program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
            return CompletedProcess(arguments, *((0, "", "") if arguments[0] == "build" else (code, out, err)))

        runner, stack, _, _ = launch_stack(self, answer, Engine())
        runner.image_cases(stack, SimpleNamespace(project=PROJECT, image=IMAGE, tampered=f"{IMAGE}-tampered"), Path("."), tamper=False)
        [checked] = [item for item in stack.record.observations if item.case == "image build"]
        return bool(checked.passed)

    def test_control_exit_0_the_one_whole_line_and_no_standard_error_pass(self) -> None:
        self.assertTrue(self.built(0, "(3, 14) 1.13.31\n", ""))

    def test_any_other_reply_does_not_pass(self) -> None:
        for label, reply in (
            ("no line break, a warning and exit 1", (1, "(3, 14) 1.13.31", "WARNING: a notice\n")),
            ("no line break", (0, "(3, 14) 1.13.31", "")),
            ("a failed exit", (1, "(3, 14) 1.13.31\n", "")),
            ("a warning on standard error", (0, "(3, 14) 1.13.31\n", "WARNING: a notice\n")),
            ("a space before the line", (0, " (3, 14) 1.13.31\n", "")),
            ("a space after the line", (0, "(3, 14) 1.13.31 \n", "")),
            ("a carriage return", (0, "(3, 14) 1.13.31\r\n", "")),
            ("a bare carriage return for the line break", (0, "(3, 14) 1.13.31\r", "")),
            ("two lines", (0, "(3, 14) 1.13.31\n(3, 14) 1.13.31\n", "")),
            ("a line before it", (0, "a notice\n(3, 14) 1.13.31\n", "")),
            ("other versions", (0, "(3, 13) 1.13.31\n", "")),
            ("no output", (0, "", "")),
        ):
            with self.subTest(label):
                self.assertFalse(self.built(*reply))


if __name__ == "__main__":
    unittest.main()
