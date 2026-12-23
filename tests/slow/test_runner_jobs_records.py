"""The Dagster jobs and run folders runner keeps no argument or output, removes only what its own run made and registered, and sends nothing after a stop.

The runner stays untracked, so each test skips when it is not on this machine. Docker is a stand-in engine (``tests.fast.test_run_registry.Engine``): no
command reaches the real launcher, and no Dagster runs here.

Failure modes covered here:

- The run's log, record or console holds an argument or an output of a command, or a reply of Dagster.
- The run removes, before it starts, whatever carries a fixed project name, such as what an earlier or another run left, or names its project or image with no
  token of its own.
- A resource is made before the registry holds it, or the run leaves behind what it made, or its cleanup answer is not the read-back.
- After a stop signal, a request of this computer to the web server connects or is sent.
- A command that was refused at its start, or whose process never started, leaves its resources marked as made by it, also when the stop came while its
  program was being found; or a started command that lost its reply loses its mark.
- The registry misses a named volume that the run's services declare.
- A text that the record keeps can be filled with a value, or a removal does not go through the shared cleaner.
- A container lookup that fails, or names no one container, leaves the health read to inspect a container of a stand-in name, which may answer healthy.
- A lookup of a pruned run that fails counts as its removal, or the second prune, with no successful run or no run folder, counts as removing nothing, or the
  job's first run folder counts as there from a listing taken before that second prune.
- A run folder counts as there from a part of another folder's name, such as the folder of a run whose ID goes on from this one's, from a listing that
  failed, or from a search that did not run (an exit status that only starts like the one for no match).
- A reply of Dagster that holds an error beside its data confirms something, such as the removal of a run.
- A case that expects one error passes on a part of a failure's text: another failure whose text only holds the expected words, such as an import error
  whose traceback repeats the line of the script that names the unknown group.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import signal
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import yaml

from scripts.process import TimeoutExpired, run_command
from scripts.stack.limits import load_limits
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import image_tag, local_secrets, run_minimal, run_registry, run_save
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_pilot_runners import old_removals
from tests.fast.test_run_registry import Engine
from tests.slow.test_runner_stack_services import CODE_LOCATION_INPUTS, DAGSTER_LINES, GivenFiles, owners_given, present_images

NAME = "stack_jobs_records"
RUN = "0a1b2c3d"
FIXED_PROJECT = "p3_jobs_records"
ARGUMENT = "planted-argument-text"
OUTPUT = "planted-output-text"
LABEL = "com.docker.compose.project"
SERVICES = ("postgres", "dagster_code_location", "dagster_daemon", "dagster_webserver")
CONTAINER_ID = "0" * 64
BUILT_TAG = f"surgical-risk-dagster:p3jobs-{RUN}"


def declared_services() -> dict[str, Any]:
    found: dict[str, Any] = {}
    for service in SERVICES:
        found[service] = yaml.safe_load((ROOT / "compose" / "services" / f"{service}.yml").read_text())["services"][service]
    return found


def named_volumes(services: tuple[str, ...]) -> set[str]:
    mounted = [str(mount).split(":")[0] for service in services for mount in declared_services()[service].get("volumes") or []]
    return {source for source in mounted if not source.startswith(("/", ".", "$", "~"))}


def waited_for(wanted: list[str]) -> set[str]:
    found: set[str] = set()
    pending = list(wanted)
    while pending:
        service = pending.pop()
        if service not in found:
            found.add(service)
            pending.extend(declared_services()[service].get("depends_on") or {})
    return found


def deploy_contexts(root: Path) -> dict[str, str]:
    """The named build contexts of the Dagster image in the deploy's one list of built images, each under ``root``."""
    images = yaml.safe_load((ROOT / "ansible" / "group_vars" / "all.yml").read_text())["compose_stack_built_images"]
    [dagster] = [image for image in images if image["name"] == "dagster"]
    return {name: str(root / folder) for name, folder in dagster["build_contexts"].items()}


def dockerfile_contexts() -> set[str]:
    """The named build contexts that the Dagster Dockerfile copies from (its other ``--from`` names are build stages and images)."""
    return set(re.findall(r"^COPY --from=(stack_\w+)", (ROOT / "orchestration" / "Dockerfile").read_text(), re.MULTILINE))


def context_arguments(words: list[str]) -> dict[str, str]:
    """The ``--build-context name=path`` pairs of a build command."""
    return dict(words[at + 1].split("=", 1) for at, word in enumerate(words) if word == "--build-context")


class Docker:
    """``run_command`` of a local run: ``docker`` answers from the stand-in engine, a build and an ``up`` make there what Docker would make, and each name that
    a create command gives must be in the run's registry by then. ``refused`` says which commands fail."""

    def __init__(self, root: Path, refused: Callable[[list[str]], bool]) -> None:
        self.root, self.refused = root, refused
        self.engine = Engine()
        self.commands: list[list[str]] = []
        self.unregistered: list[str] = []

    def registered(self) -> dict[str, dict[str, str]]:
        (path,) = (self.root / "runs").glob("*/registry.jsonl")
        return {line["name"]: line for line in run_registry.read_lines(path) if line["event"] == "add"}

    def make(self, kind: str, name: str) -> None:
        lines = self.registered()
        if name not in lines:
            self.unregistered.append(name)
            return
        self.engine.add(kind, name, lines[name]["label"])

    def __call__(self, program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
        if program == "docker" and (arguments[0] in ("build", "run") or "up" in arguments):
            launched()
        code, out = self.answer(program, list(arguments))
        # A build and a Compose command that starts or runs something also print on the error output.
        loud = arguments[:1] == ["build"] or {"up", "exec"} & set(arguments)
        return SimpleNamespace(returncode=code, stdout=out, stderr=OUTPUT if loud else "")

    def answer(self, program: str, words: list[str]) -> tuple[int, str]:
        if program != "docker":
            return 0, "c" * 40
        self.commands.append(words)
        if words[0] == "run":
            # The one-off that gives the secret files: like each other name, its name is in the registry before it.
            name = words[words.index("--name") + 1]
            self.unregistered += [name] if name not in self.registered() else []
            return 0, ""
        failing = self.refused(words)
        if words[0] == "info":
            return 0, f"{10**12}\n"
        if words[0] == "stats":
            return 0, ""
        if words[0] == "build":
            if not failing:
                self.make("image", words[words.index("--tag") + 1])
            return int(failing), OUTPUT
        if words[0] == "inspect":
            return 0, "healthy\n"
        if words[0] == "compose":
            return self.compose(words, failing)
        return self.engine(words)

    def compose(self, words: list[str], failing: bool) -> tuple[int, str]:
        project = words[words.index("--project-name") + 1]
        if "up" in words:
            wanted = [word for word in words[words.index("up") + 1 :] if word in SERVICES]
            started = waited_for(wanted)
            made = [("network", f"{project}_default"), *(("container", f"{project}-{service}-1") for service in sorted(started))]
            made += [("volume", f"{project}_{volume}") for volume in sorted(named_volumes(tuple(sorted(started))))]
            for kind, name in made:
                if not failing:
                    self.make(kind, name)
            return int(failing), OUTPUT
        if "--quiet" in words and "ps" in words:
            return 0, f"{CONTAINER_ID}\n"
        return int(failing), f"{OUTPUT}\n"


@unittest.skipUnless(present(NAME), ABSENT)
class JobsRecordsLocalRun(unittest.TestCase):
    def drive(
        self,
        cases: tuple[tuple[str, Callable[[Any], None]], ...] = (),
        refused: Callable[[list[str]], bool] = lambda words: False,
        there: dict[tuple[str, str], str] | None = None,
        taken: bool = False,
        differing: tuple[str, ...] = (),
    ) -> SimpleNamespace:
        """``main`` of the runner with the run's token ``RUN``, Docker stood in and ``cases`` in the place of its own. ``there`` are resources, by kind and name
        with their label, that the engine holds before the run and must still hold after it. ``taken``: the run's image tag is there by the time the run builds
        it, after the check that no name holds the run's token."""
        private_tempdir(self)
        module = import_runner(NAME)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="jobs_records_run_")))
        (root / "compose").symlink_to(ROOT / "compose")
        docker = Docker(root, refused)
        given = GivenFiles(docker)
        for (kind, name), label in (there or {}).items():
            docker.engine.add(kind, name, label)
        printed, errors = io.StringIO(), io.StringIO()

        def preflight_with_the_tag_taken(_record: object) -> bool:
            docker.engine.add("image", BUILT_TAG, "synthetic.owner=another")
            return True

        patches: list[contextlib.AbstractContextManager[Any]] = [
            *([mock.patch.object(module, "preflight", preflight_with_the_tag_taken)] if taken else []),
            mock.patch.object(run_registry, "local_reader", lambda _: docker.engine.apart),
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64), create=True),
            mock.patch.object(module, "run_command", given),
            mock.patch.object(run_registry, "local_docker", lambda _: present_images(docker.engine)),
            *owners_given(*differing),
            mock.patch.object(module, "free_port", lambda taken: 15950 + len(taken)),
            mock.patch.object(module, "CASES", cases),
            mock.patch("scripts.process.subprocess.Popen", side_effect=AssertionError("a command reached the real launcher")),
            mock.patch("sys.argv", ["stack_jobs_records"]),
            contextlib.redirect_stdout(printed),
            contextlib.redirect_stderr(errors),
        ]
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            code = module.main()
        (folder,) = (root / "runs").iterdir()
        record = json.loads((folder / "record.json").read_text())
        saved = [json.dumps(record), printed.getvalue(), errors.getvalue(), *(path.read_text() for path in [folder / "log.txt"] if path.is_file())]
        listed = folder / "registry.jsonl"
        return SimpleNamespace(code=code, record=record, saved="\n".join(saved), docker=docker, folder=folder, registry=listed, root=root, given=given)

    def test_each_secret_file_belongs_to_the_user_of_its_container_before_the_first_start(self) -> None:
        given = self.drive((("one_case", lambda stack: None),)).given
        self.assertEqual([DAGSTER_LINES, "up"], given.steps[:2])
        self.assertEqual({True}, set(given.mounted))
        self.assertEqual(list(local_secrets.CODE_LOCATION_STAND_INS), given.stand_ins)
        self.assertEqual(CODE_LOCATION_INPUTS, given.inputs)

    def test_a_secret_file_that_keeps_another_owner_starts_no_service(self) -> None:
        result = self.drive((("one_case", lambda stack: None),), differing=("dagster",))
        self.assertEqual((1, [DAGSTER_LINES]), (result.code, result.given.steps))
        self.assertEqual(["secret files"], [item["case"] for item in result.record["observations"] if not item["passed"]][:1])

    def test_a_run_whose_cases_hold_passes_makes_only_registered_resources_and_leaves_none(self) -> None:
        seen: list[bool] = []

        def one_case(stack: Any) -> None:
            # Texts that the runner's source writes: the record keeps no other.
            seen.append(stack.record.check("preflight", "setup", "preflight", True))

        result = self.drive((("one_case", one_case),))
        failed = [(item["case"], item["observed"]) for item in result.record["observations"] if not item["passed"]]
        self.assertEqual((0, "pass", run_minimal.CLEAN), (result.code, result.record["outcome"], result.record["cleanup"]), failed)
        # The run removed its containers, network and volumes, and keeps the image tag that it built (owner decision B).
        self.assertEqual(([True], [], {("image", BUILT_TAG)}), (seen, result.docker.unregistered, set(result.docker.engine.held)))
        entries = run_registry.Registry.load(result.registry)
        self.assertTrue(all(RUN in entry.name for entry in entries.entries()))
        self.assertEqual({f"{FIXED_PROJECT}_{RUN}_{volume}" for volume in named_volumes(SERVICES)}, {entry.name for entry in entries.entries("volume")})

    def test_the_image_build_names_every_context_that_the_deploys_list_gives_for_the_dagster_image(self) -> None:
        result = self.drive((("one_case", lambda stack: None),))
        [words] = [words for words in result.docker.commands if words[0] == "build"]
        self.assertEqual(deploy_contexts(result.root), context_arguments(words))
        self.assertEqual(dockerfile_contexts(), set(context_arguments(words)))

    def test_a_taken_image_tag_sends_no_build_and_its_record_holds_the_refusal_alone(self) -> None:
        result = self.drive(taken=True)
        self.assertEqual([], [words for words in result.docker.commands if words[0] == "build"])
        cases = [item["case"] for item in result.record["observations"]]
        self.assertIn(image_tag.REFUSED_CASE, cases)
        self.assertNotIn("image", cases, "a check of the build was recorded beside the refusal")
        self.assertNotIn("build exit code", json.dumps(result.record))
        self.assertIn(("image", BUILT_TAG), result.docker.engine.held)

    def test_nothing_under_the_fixed_project_name_that_the_run_did_not_make_is_removed(self) -> None:
        label = f"{LABEL}={FIXED_PROJECT}"
        there = {
            ("container", f"{FIXED_PROJECT}-dagster_daemon-1"): label,
            ("volume", f"{FIXED_PROJECT}_dagster_storage"): label,
            ("network", f"{FIXED_PROJECT}_default"): label,
        }
        result = self.drive(refused=lambda words: "up" in words, there=there)
        self.assertEqual({*there, ("image", BUILT_TAG)}, set(result.docker.engine.held))
        removed = [words for words in result.docker.commands if words[0] in ("rm", "stop") or words[1:2] == ["rm"]]
        self.assertEqual([], [words for words in removed if words[-1] in {name for _, name in there}])
        projects = {words[words.index("--project-name") + 1] for words in result.docker.commands if "--project-name" in words}
        self.assertEqual({f"{FIXED_PROJECT}_{RUN}"}, projects)
        tags = {words[words.index("--tag") + 1] for words in result.docker.commands if "--tag" in words}
        self.assertEqual({f"surgical-risk-dagster:p3jobs-{RUN}"}, tags)

    def test_no_argument_and_no_output_of_a_command_is_saved_or_printed(self) -> None:
        def a_case_that_reads(stack: Any) -> None:
            stack.compose_run("exec", "-T", "dagster_code_location", "sh", "-c", f"echo {ARGUMENT}")
            stack.in_code_location(f"cat /{ARGUMENT}")

        result = self.drive((("a_case", a_case_that_reads),))
        for value in (ARGUMENT, OUTPUT, CONTAINER_ID):
            with self.subTest(value=value):
                self.assertNotIn(value, result.saved)
        self.assertEqual([], result.docker.unregistered)

    def test_after_a_stop_no_request_to_the_web_server_connects_or_is_sent(self) -> None:
        module = import_runner(NAME)
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(module.http.client, "HTTPConnection") as made:
            registry = run_registry.Registry(Path(folder), RUN)
            stack = module.Stack(Path(folder), run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=()), registry)
            with run_save.stop_rule():
                with contextlib.suppress(run_save.Stopped):
                    signal.raise_signal(signal.SIGTERM)
                with contextlib.suppress(run_save.Stopped):
                    stack.document("{ assetNodes { id } }")
            self.assertEqual((0, 0), (made.return_value.connect.call_count, made.return_value.request.call_count))

    def test_a_command_that_never_starts_leaves_nothing_marked(self) -> None:
        module = import_runner(NAME)
        with tempfile.TemporaryDirectory() as folder:
            registry = run_registry.Registry(Path(folder), RUN)
            entry = registry.add("volume", f"p_{RUN}_data")

            def never_starts() -> None:
                raise FileNotFoundError("no docker on the path")

            with self.assertRaises(FileNotFoundError):
                module.dispatched(lambda: registry.sending(entry), never_starts)
            self.assertFalse(registry.sent(entry))
            marked: list[str] = []
            with run_save.stop_rule():
                with contextlib.suppress(run_save.Stopped):
                    signal.raise_signal(signal.SIGTERM)
                with contextlib.suppress(run_save.Stopped):
                    module.dispatched(lambda: registry.sending(entry), lambda: marked.append("submitted"))
            self.assertEqual(([], False), (marked, registry.sent(entry)))

            def started() -> None:
                launched()
                marked.append("submitted")

            module.dispatched(lambda: registry.sending(entry), started)
            self.assertEqual((["submitted"], True), (marked, registry.sent(entry)))


def program(case: unittest.TestCase, text: str) -> str:
    """A script of ``case`` that stands in for Docker."""
    script = Path(case.enterContext(tempfile.TemporaryDirectory(prefix="launch_"))) / "docker"
    script.write_text(f"#!/bin/sh\n{text}\n")
    script.chmod(0o700)
    return str(script)


Launch = Callable[[unittest.TestCase, run_registry.Registry, float | None], object]


def launched_marks(
    case: unittest.TestCase, launch: Launch, resolve: Callable[[run_save.StopController], str], error: type[BaseException] | None, deadline: float | None = None
) -> list[str]:
    """The registered resources that the run counts as sent after ``launch`` runs a command through the project's launcher under the stop rule, with
    ``resolve`` finding its program."""
    registry = run_registry.Registry(Path(case.enterContext(tempfile.TemporaryDirectory(prefix="launch_registry_"))), RUN)
    with (
        mock.patch.object(run_registry, "local_docker", lambda _: Engine()),
        run_save.stop_rule() as controller,
        mock.patch("scripts.process.resolve", lambda *_: resolve(controller)),
    ):
        if error is None:
            launch(case, registry, deadline)
        else:
            with case.assertRaises(error):
                launch(case, registry, deadline)
    return [entry.name for entry in registry.entries() if registry.sent(entry)]


def check_launch_boundary(case: unittest.TestCase, launch: Launch) -> None:
    """A stop while the program is found and a program that cannot start mark nothing; a started program keeps its mark when it fails and when its reply is
    lost."""
    found = program(case, "exit 0")

    def stopped(controller: run_save.StopController) -> str:
        controller.arrive(signal.SIGTERM)
        return found

    with case.subTest("a stop while the program is found"):
        case.assertEqual([], launched_marks(case, launch, stopped, run_save.Stopped))
    with case.subTest("a program that cannot start"):
        case.assertEqual([], launched_marks(case, launch, lambda _: "/nonexistent/docker", FileNotFoundError))
    with case.subTest("a started program that fails"):
        failing = program(case, "exit 1")
        case.assertNotEqual([], launched_marks(case, launch, lambda _: failing, None))
    with case.subTest("a started program whose reply is lost"):
        slow = program(case, "exec /bin/sleep 5")
        case.assertNotEqual([], launched_marks(case, launch, lambda _: slow, TimeoutExpired, 0.5))


@unittest.skipUnless(present(NAME), ABSENT)
class JobsRecordsLaunchBoundary(unittest.TestCase):
    def stack(self, case: unittest.TestCase, registry: run_registry.Registry) -> tuple[Any, Any]:
        module = import_runner(NAME)
        scratch = Path(case.enterContext(tempfile.TemporaryDirectory(prefix="jobs_launch_")))
        (scratch / "platform").mkdir()
        (scratch / "platform" / "compose").symlink_to(ROOT / "compose")
        record = run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=())
        return module, module.Stack(scratch, record, registry)

    def test_the_compose_up_marks_only_a_started_process(self) -> None:
        def up(case: unittest.TestCase, registry: run_registry.Registry, deadline: float | None) -> object:
            module, stack = self.stack(case, registry)
            run_registry.register_compose(registry, stack.project, SERVICES, module.VOLUMES)
            return stack.up(("postgres",)) if deadline is None else stack.up(("postgres",), timeout=deadline)

        check_launch_boundary(self, up)

    def built(self, resolve: Callable[[run_save.StopController], str], error: type[BaseException] | None, deadline: float | None = None) -> list[str]:
        """The states of the launch ledger after the runner's image build ran through the project's launcher under the stop rule, with ``resolve`` finding its
        program. The free check of the tag is answered by a stand-in that holds nothing."""
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="launch_registry_"))), RUN)
        module, stack = self.stack(self, registry)
        engine = Engine()
        with (
            mock.patch.object(run_registry, "local_reader", lambda _: engine.apart),
            mock.patch.object(module, "BUILD_SECONDS", deadline or module.BUILD_SECONDS),
            run_save.stop_rule() as controller,
            mock.patch("scripts.process.resolve", lambda *_: resolve(controller)),
            contextlib.nullcontext() if error is None else self.assertRaises(error),
        ):
            module.build_image(stack, module.image_name(registry.run))
        loaded = run_registry.Registry.load(registry.path)
        [entry] = loaded.entries("image")
        self.assertTrue(loaded.owns(entry), "the tag has no free mark, which the operator's prune command requires")
        return [line["state"] for line in run_registry.read_lines(registry.path) if line["event"] == "outcome"]

    def test_the_image_build_is_one_launch_of_the_ledger_with_its_outcome(self) -> None:
        found = program(self, "exit 0")

        def stopped(controller: run_save.StopController) -> str:
            controller.arrive(signal.SIGTERM)
            return found

        with self.subTest("a stop while the program is found"):
            self.assertEqual([run_registry.UNSTARTED], self.built(stopped, run_save.Stopped))
        with self.subTest("a program that cannot start"):
            self.assertEqual([run_registry.UNSTARTED], self.built(lambda _: "/nonexistent/docker", FileNotFoundError))
        with self.subTest("a build that exits 0"):
            self.assertEqual([run_registry.RETURNED], self.built(lambda _: found, None))
        with self.subTest("a build that exits 1"):
            failing = program(self, "exit 1")
            self.assertEqual([run_registry.RETURNED], self.built(lambda _: failing, None))
        with self.subTest("a build whose client a signal ended"):
            killed = program(self, "kill -KILL $$")
            self.assertEqual([run_registry.LOST], self.built(lambda _: killed, None))
        with self.subTest("a build whose reply is lost"):
            slow = program(self, "exec /bin/sleep 5")
            self.assertEqual([run_registry.LOST], self.built(lambda _: slow, TimeoutExpired, 0.5))

    def test_a_build_that_exits_1_keeps_its_result_and_its_tag_is_one_that_prune_removes(self) -> None:
        """Round 11, finding 3: the runner gave the image entry to ``Cleaner.prove``, which raised over the build's own result."""
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="launch_registry_"))), RUN)
        module, stack = self.stack(self, registry)
        engine = Engine()

        def build(_program: str, arguments: list[str], **_keywords: Any) -> SimpleNamespace:
            launched()
            key, _, value = arguments[arguments.index("--label") + 1].partition("=")
            engine.held[("image", arguments[arguments.index("--tag") + 1])] = {key: value}
            return SimpleNamespace(returncode=1, stdout="", stderr="")

        with (
            mock.patch.object(run_registry, "local_reader", lambda _: engine.apart),
            mock.patch.object(module, "run_command", build),
            mock.patch.object(run_registry.Cleaner, "prove", side_effect=AssertionError("an image entry was given to Cleaner.prove")),
        ):
            self.assertEqual(1, module.build_image(stack, BUILT_TAG))
        loaded = run_registry.Registry.load(registry.path)
        [entry] = loaded.entries("image")
        self.assertTrue(loaded.returned(entry))
        # What the operator's prune command takes as a tag of the run: its name with the run's token, a free mark, no refusal and no pending launch.
        self.assertEqual((BUILT_TAG, True, False, False), (entry.name, loaded.owns(entry), loaded.refused(entry), loaded.awaiting(entry)))
        self.assertIn(loaded.run, entry.name)


@unittest.skipUnless(present(NAME), ABSENT)
class HealthLookups(unittest.TestCase):
    def health(self, lookup: tuple[int, str, str]) -> tuple[str, list[str]]:
        """What the health read of the code location answers when the lookup of its container ends as ``lookup`` (exit code, output, error output), and what
        was inspected. A container of any name answers healthy."""
        module = import_runner(NAME)
        inspected: list[str] = []

        def docker(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            if arguments[0] == "inspect":
                inspected.append(arguments[-1])
                return SimpleNamespace(returncode=0, stdout="healthy\n", stderr="")
            return SimpleNamespace(returncode=lookup[0], stdout=lookup[1], stderr=lookup[2])

        with tempfile.TemporaryDirectory() as folder, mock.patch.object(module, "run_command", docker):
            registry = run_registry.Registry(Path(folder), RUN)
            stack = module.Stack(Path(folder), run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=()), registry)
            return stack.health("dagster_code_location"), inspected

    def test_a_lookup_that_names_one_container_is_inspected(self) -> None:
        self.assertEqual(("healthy", [CONTAINER_ID]), self.health((0, f"{CONTAINER_ID}\n", "")))
        self.assertEqual(("healthy", [CONTAINER_ID]), self.health((0, f"{CONTAINER_ID}\n", "a warning of Compose\n")))

    def test_any_other_end_of_the_lookup_inspects_nothing_and_reads_no_health(self) -> None:
        cases = (
            ("a failed lookup", (1, "", "cannot reach the daemon\n")),
            ("a failed lookup that printed an ID", (1, f"{CONTAINER_ID}\n", "")),
            ("no container", (0, "", "")),
            ("two containers", (0, f"{CONTAINER_ID}\n{'1' * 64}\n", "")),
            ("a short ID", (0, "abc123\n", "")),
            ("another text", (0, "none\n", "")),
        )
        for what, lookup in cases:
            with self.subTest(what):
                self.assertEqual(("unreadable", []), self.health(lookup))


class Pruned:
    """The runs of the retention case as Dagster and the code location answer for them, on a ``Stack`` of the runner. The runs are launched in the order of
    the case: the old, the recent, a light and a heavy run that run, a queued one, the prune and the second prune. A test changes one answer."""

    OLD, RECENT, RUNNING, HOLDER, QUEUED, PRUNE, SECOND = (f"run{number}" for number in range(1, 8))

    def __init__(self, module: Any, folder: Path) -> None:
        self.module = module
        self.ids = [self.OLD, self.RECENT, self.RUNNING, self.HOLDER, self.QUEUED, self.PRUNE, self.SECOND]
        self.launched: list[str] = []
        self.pruned = False
        self.old_lookup: dict[str, Any] = {"data": {"runOrError": {"__typename": "RunNotFoundError"}}}
        self.second_status = "SUCCESS"
        self.second_folder: dict[str, Any] | None = {"run_id": self.SECOND, "removed_runs": []}
        self.listed_before = [self.OLD, self.RECENT, self.PRUNE]
        self.listed_after_second = [self.OLD, self.RECENT, self.PRUNE, self.SECOND]
        self.jobs = {self.OLD: "ping_job", self.RECENT: "record_probe", self.PRUNE: "prune_old_runs_job", self.SECOND: "prune_old_runs_job"}
        self.listing_code = 0
        self.logs_read = 0
        registry = run_registry.Registry(folder, RUN)
        record = run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=())
        stack = module.Stack(folder, record, registry)
        stack.launch, stack.finished, stack.folder = self.launch, self.finished, self.folder_of
        stack.document, stack.in_code_location = self.document, self.in_code_location
        self.stack = stack

    def launch(self, job: str, config: Any = None) -> str:
        self.launched.append(self.ids[len(self.launched)])
        self.pruned = self.pruned or self.launched[-1] == self.PRUNE
        return self.launched[-1]

    def finished(self, run_ids: list[str], deadline_seconds: float = 0) -> dict[str, Any] | None:
        found = {run: {"status": self.second_status if run == self.SECOND else "SUCCESS", "startTime": 0, "endTime": 100} for run in run_ids}
        return None if self.SECOND in run_ids and self.second_status == "" else found

    def folder_of(self, run_id: str, deadline_seconds: float = 0) -> dict[str, Any] | None:
        if run_id == self.PRUNE:
            return {"run_id": run_id, "removed_runs": [{"run_id": self.OLD, "ended_utc": "1970-01-01T00:01:40Z"}]}
        return self.second_folder if run_id == self.SECOND else {"run_id": run_id}

    def document(self, query: str, variables: Any = None) -> str:
        """The text of the web server's answer: a whole one, or the reply that a test planted for the old run."""
        if "scheduleOrError" in query:
            return json.dumps({"data": {"scheduleOrError": {"__typename": "Schedule", "scheduleState": {"status": "RUNNING"}}}})
        run = variables["id"]
        if run == self.OLD and self.pruned:
            return json.dumps(self.old_lookup)
        state = "QUEUED" if run == self.QUEUED else "STARTED" if run in (self.RUNNING, self.HOLDER) else "SUCCESS"
        found = {"__typename": "Run", "status": state, "startTime": 0.0, "endTime": 1.0, "runConfigYaml": "", "tags": []}
        return json.dumps({"data": {"runOrError": found}})

    def in_code_location(self, script: str) -> tuple[int, str]:
        if "find /opt/dagster/instance/storage" in script:
            self.logs_read += 1
            old = f"*{self.OLD}*" in script
            return 0, "0\n" if old and self.pruned else "2\n"
        listed = self.listed_after_second if self.SECOND in self.launched else self.listed_before
        code = self.listing_code if self.SECOND in self.launched else 0
        # A name that goes on from a run's ID by one 0 is the folder of a sibling run of the same job.
        return code, "".join(f"19700101T000000Z_{self.jobs[run if run in self.jobs else run.removesuffix('0')]}_{run}\n" for run in listed)

    def run(self) -> dict[str, bool]:
        with mock.patch("time.sleep"):
            self.module.retention(self.stack)
        return {item.case: item.passed for item in self.stack.record.observations}


@unittest.skipUnless(present(NAME), ABSENT)
class RetentionConfirmations(unittest.TestCase):
    def world(self) -> Pruned:
        return Pruned(import_runner(NAME), Path(self.enterContext(tempfile.TemporaryDirectory(prefix="retention_"))))

    def test_a_prune_whose_every_lookup_answers_passes_every_case(self) -> None:
        found = self.world().run()
        self.assertEqual([], [case for case, passed in found.items() if not passed])
        self.assertEqual(7, len(found))

    def test_a_lookup_of_the_old_run_that_gives_no_not_found_answer_is_no_removal(self) -> None:
        replies: tuple[dict[str, Any], ...] = (
            {"errors": ["TimeoutError"]},
            {"errors": ["HTTP 503"]},
            {"data": {"runOrError": {"__typename": "PythonError"}}},
            {"data": {}},
            {"data": {"runOrError": {"__typename": "Run", "status": "SUCCESS"}}},
        )
        for reply in replies:
            with self.subTest(reply=reply):
                world = self.world()
                world.old_lookup = reply
                self.assertFalse(world.run()["old run removed"])

    def test_a_second_prune_with_no_successful_run_or_no_explicit_empty_removal_list_removes_nothing_unproven(self) -> None:
        second = Pruned.SECOND
        cases: tuple[tuple[str, str, dict[str, Any] | None], ...] = (
            ("no result and no folder", "", None),
            ("a failed run", "FAILURE", {"run_id": second, "removed_runs": []}),
            ("no folder", "SUCCESS", None),
            ("a folder with no removal list", "SUCCESS", {"run_id": second}),
            ("a folder with a null removal list", "SUCCESS", {"run_id": second, "removed_runs": None}),
            ("the folder of another run", "SUCCESS", {"run_id": Pruned.PRUNE, "removed_runs": []}),
            ("a removal", "SUCCESS", {"run_id": second, "removed_runs": [{"run_id": Pruned.RECENT}]}),
        )
        for what, status, folder in cases:
            with self.subTest(what):
                world = self.world()
                world.second_status, world.second_folder = status, folder
                self.assertFalse(world.run()["second pass"])

    def test_the_jobs_first_folder_is_read_again_after_the_second_prune(self) -> None:
        for code, listed in ((0, [Pruned.OLD, Pruned.RECENT, Pruned.SECOND]), (1, [Pruned.PRUNE])):
            with self.subTest(code=code):
                world = self.world()
                world.listing_code, world.listed_after_second = code, listed
                self.assertFalse(world.run()["second pass"])


@unittest.skipUnless(present(NAME), ABSENT)
class OnlyTheExactReplyConfirms(unittest.TestCase):
    def world(self) -> Pruned:
        return Pruned(import_runner(NAME), Path(self.enterContext(tempfile.TemporaryDirectory(prefix="confirm_"))))

    def test_a_sibling_folder_whose_name_goes_on_from_a_runs_id_does_not_show_that_the_runs_folder_stays(self) -> None:
        for what, before, after, case in (
            ("the job's first folder", None, [Pruned.OLD, Pruned.RECENT, f"{Pruned.PRUNE}0", Pruned.SECOND], "second pass"),
            ("the removed run's folder", [f"{Pruned.OLD}0", Pruned.RECENT, Pruned.PRUNE], None, "run folders stay"),
            ("the recent run's folder", [Pruned.OLD, f"{Pruned.RECENT}0", Pruned.PRUNE], None, "run folders stay"),
        ):
            with self.subTest(what):
                world = self.world()
                world.listed_before = before or world.listed_before
                world.listed_after_second = after or world.listed_after_second
                self.assertFalse(world.run()[case])

    def test_a_folder_of_the_runs_id_under_another_job_is_not_its_folder(self) -> None:
        world = self.world()
        world.jobs[Pruned.PRUNE] = "ping_job"
        self.assertFalse(world.run()["second pass"])

    def folder_name_case(self, listing: tuple[int, str]) -> bool:
        world = self.world()
        world.stack.launch = lambda job, config=None: "run1"
        world.stack.finished = lambda ids, deadline_seconds=0: {"run1": {"status": "SUCCESS", "startTime": 0, "endTime": 1}}
        world.stack.folder = lambda run_id, deadline_seconds=0: {}
        world.stack.in_code_location = lambda script: (0, "1\n") if "grep -c" in script else listing
        import_runner(NAME).passing_folder(world.stack)
        [found] = [item.passed for item in world.stack.record.observations if item.case == "folder name"]
        return bool(found)

    def test_the_folder_name_case_takes_only_the_exact_name_from_a_listing_that_answered(self) -> None:
        exact, sibling = "19700101T000000Z_ping_job_run1\n", "19700101T000000Z_ping_job_run10\n"
        self.assertTrue(self.folder_name_case((0, exact)))
        self.assertFalse(self.folder_name_case((0, sibling)))
        self.assertFalse(self.folder_name_case((1, exact)))

    def test_a_search_of_the_run_folders_that_did_not_run_does_not_show_that_no_file_holds_the_marker(self) -> None:
        private_tempdir(self)
        module = import_runner(NAME)
        marker = "marker-" + "0" * 16
        kept, end = json.dumps({"run_id": "run1", "outputs": {"error": "unexpected_error"}}) + "\n", "\nthe search ended\n"
        for label, code, output, passes in (
            ("every file read to its end", 0, kept + end, True),
            ("a read that ended early with exit 0", 0, kept, False),
            ("no file at all, not even the run's own", 0, end, False),
            ("only files of other runs", 0, kept.replace("run1", "run2") + end, False),
            ("the tool was not found", 127, "sh: 1: find: not found\n", False),
            ("a file that could not be read", 1, kept + "cat: record.json: Permission denied\n", False),
            ("the marker", 0, kept + marker + "\n" + end, False),
            ("the marker as JSON can write it", 0, kept + json.dumps({"x": marker}).replace("m", "\\u006d", 1) + "\n" + end, False),
        ):
            with self.subTest(label):
                world = self.world()
                config = {"seconds": 1, "fail": True, "api_token": "[redacted]", "leak_in_error": True}
                held = {"configuration": {"ops": {"span": {"config": config}}}, "outputs": {"error": "unexpected_error"}}
                world.stack.launch = lambda job, config=None: "run1"
                world.stack.finished = lambda ids, deadline_seconds=0: {"run1": {"status": "FAILURE"}}
                world.stack.folder = lambda run_id, deadline_seconds=0, held=held: held
                world.stack.run_info = lambda run_id, marker=marker: {"runConfigYaml": marker}
                world.stack.in_code_location = lambda script, code=code, output=output: (code, output)
                with mock.patch.object(module.secrets, "token_hex", lambda _: "0" * 16):
                    module.secret_folder(world.stack)
                [found] = [item.passed for item in world.stack.record.observations if item.case == "secret in the run folders"]
                self.assertEqual(passes, found)

    def lookup(self, reply: dict[str, Any]) -> str:
        """What the runner's own request reads of ``reply``, from the web server's connection on."""
        module = import_runner(NAME)
        stack = module.Stack(
            Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reply_"))),
            run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=()),
            run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reply_registry_"))), RUN),
        )
        connection = mock.MagicMock()
        connection.getresponse.return_value = SimpleNamespace(status=200, read=lambda: json.dumps(reply).encode())
        with mock.patch.object(module.http.client, "HTTPConnection", return_value=connection):
            return str(stack.presence("run1"))

    def test_a_reply_that_holds_an_error_beside_a_not_found_answer_confirms_no_removal(self) -> None:
        gone = {"data": {"runOrError": {"__typename": "RunNotFoundError"}}}
        self.assertEqual("gone", self.lookup(gone))
        for errors in ([{"message": "the storage did not answer"}], [], None):
            with self.subTest(errors=errors):
                self.assertEqual("unknown", self.lookup({**gone, "errors": errors}))


def as_printed(code: int, output: str) -> tuple[int, str]:
    return code, output


@unittest.skipUnless(present(NAME), ABSENT)
class OnlyTheExpectedError(unittest.TestCase):
    def world(self) -> Pruned:
        return Pruned(import_runner(NAME), Path(self.enterContext(tempfile.TemporaryDirectory(prefix="refusal_"))))

    def unknown_group(self, packages: Path = ROOT / "orchestration", change: Callable[[int, str], tuple[int, str]] = as_printed) -> tuple[bool, str]:
        """Whether the "unknown group" case passes, and what it read: what this interpreter prints for the runner's own script with the ``surgical_risk``
        package of ``packages`` and the tracked limits file, as ``change`` makes it."""
        module = import_runner(NAME)
        world = self.world()
        read: list[str] = []

        def compose_run(*arguments: str, **options: Any) -> tuple[int, str]:
            script = arguments[-1]
            if "no_such_group" not in script:
                return 1, ""
            environment = {"PATH": os.environ["PATH"], "PYTHONPATH": f"{packages}:{ROOT}", "LIMITS_FILE": str(ROOT / "compose" / "limits.yml")}
            done = run_command(sys.executable, ["-c", script], cwd=ROOT, timeout=60, env=environment)
            code, output = change(done.returncode, done.stdout + done.stderr)
            read.append(output)
            return code, output

        world.stack.compose_run = compose_run
        module.limits_mount(world.stack)
        [found] = [item.passed for item in world.stack.record.observations if item.case == "unknown group"]
        return bool(found), "".join(read)

    def test_the_refusal_of_the_unknown_group_as_python_prints_it_passes(self) -> None:
        passed, output = self.unknown_group()
        self.assertTrue(passed, output)

    def test_an_import_error_of_the_probe_is_no_refusal(self) -> None:
        packages = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="broken_package_")))
        (packages / "surgical_risk").mkdir()
        for name in ("__init__.py", "concurrency.py"):
            (packages / "surgical_risk" / name).write_text("")
        passed, output = self.unknown_group(packages)
        self.assertIn("ImportError", output)
        self.assertFalse(passed)

    def test_any_other_end_than_the_refusal_as_the_last_line_is_no_refusal(self) -> None:
        changes: tuple[tuple[str, Callable[[int, str], tuple[int, str]]], ...] = (
            ("exit 0", lambda code, output: (0, output)),
            ("another error after it", lambda code, output: (code, f"{output}OSError: the container stopped\n")),
            ("another refusal", lambda code, output: (code, output.replace("holds no service of the group of a job", "holds no services mapping"))),
            ("another error class", lambda code, output: (code, output.replace("surgical_risk.concurrency.ConcurrencyError", "KeyError"))),
            ("text on the line", lambda code, output: (code, output.replace("of the group of a job\n", "of the group of a job: no_such_group\n"))),
        )
        for what, change in changes:
            with self.subTest(what):
                self.assertFalse(self.unknown_group(change=change)[0])

    def test_the_refusal_passes_only_as_its_whole_one_line_reply(self) -> None:
        """Lead rule E5: an extra, missing, repeated or re-indented line fails the case, a traceback included."""
        frame = 'Traceback (most recent call last):\n  File "<string>", line 1, in <module>\n    heavy_job_tags("no_such_group")\n'
        changes: tuple[tuple[str, Callable[[int, str], tuple[int, str]]], ...] = (
            ("a traceback before it", lambda code, output: (code, frame + output)),
            ("an indented extra line", lambda code, output: (code, "    a synthetic diagnostic\n" + output)),
            ("the line twice", lambda code, output: (code, output * 2)),
            ("the line indented", lambda code, output: (code, "  " + output)),
            ("no line", lambda code, output: (code, "")),
            ("another exit", lambda code, output: (1, output)),
        )
        for what, change in changes:
            with self.subTest(what):
                self.assertFalse(self.unknown_group(change=change)[0])

    def test_the_supporting_group_s_reply_passes_only_whole(self) -> None:
        module = import_runner(NAME)
        expected = sum(entry.memory_limit_mib for entry in load_limits().services.values() if entry.group == "supporting")
        tags = {module.HEAVY_TAG_KEY: module.HEAVY_TAG_VALUE} if expected > module.HEAVY_MEMORY_MIB else {}
        whole = f"{expected} {tags}\n"
        for what, reply, passes in (
            ("the whole reply", whole, True),
            ("an indented extra line", whole + "    a synthetic diagnostic\n", False),
            ("a warning before it", "a synthetic warning\n" + whole, False),
            ("another figure", whole.replace(f"{expected} ", f"{expected + 1} ", 1), False),
        ):
            with self.subTest(what):
                world = self.world()
                world.stack.compose_run = lambda *arguments, reply=reply, **options: (0, reply) if "no_such_group" not in arguments[-1] else (1, "")
                module.limits_mount(world.stack)
                [found] = [item.passed for item in world.stack.record.observations if item.case == "limits file in the code location"]
                self.assertEqual(passes, found)

    def failed_run(self, case: str, error: str) -> bool:
        """Whether the run folder case ``case`` passes on a failed run whose folder holds ``error``."""
        private_tempdir(self)
        module = import_runner(NAME)
        world = self.world()
        marker = "marker-" + "0" * 16
        config = {"seconds": 1, "fail": True, "api_token": "[redacted]", "leak_in_error": True}
        held = {
            "configuration": {"ops": {"span": {"config": config}}},
            "outcome": "fail",
            "assertions": [{"name": "step", "passed": False}],
            "outputs": {"error": error},
        }
        world.stack.launch = lambda job, config=None: "run1"
        world.stack.finished = lambda ids, deadline_seconds=0: {"run1": {"status": "FAILURE"}}
        world.stack.folder = lambda run_id, deadline_seconds=0: held
        world.stack.run_info = lambda run_id: {"runConfigYaml": marker}
        world.stack.in_code_location = lambda script: (0, '{"run_id": "run1"}\n\nthe search ended\n')
        run = module.failing_folder if case == "run folder of a planted failure" else module.secret_folder
        with mock.patch.object(module.secrets, "token_hex", lambda _: "0" * 16):
            run(world.stack)
        [found] = [item.passed for item in world.stack.record.observations if item.case == case]
        return bool(found)

    def test_a_run_folder_case_takes_only_the_exact_error_of_the_planted_failure(self) -> None:
        for case, expected, words in (
            ("run folder of a planted failure", "ping_planted", "ping was asked to fail"),
            ("secret in the run folders", "unexpected_error", "probe failed with [redacted]"),
        ):
            with self.subTest(case=case, error="expected"):
                self.assertTrue(self.failed_run(case, expected))
            for error in (f"RuntimeError: {words}", f"{expected}\nos_error", words, "op_failed", ""):
                with self.subTest(case=case, error=error):
                    self.assertFalse(self.failed_run(case, error))


@unittest.skipUnless(present(NAME), ABSENT)
class LeftRunningOfAFailedRun(unittest.TestCase):
    def test_the_folder_counts_only_when_the_run_that_was_asked_to_fail_failed(self) -> None:
        folders = {
            "named": {"left_running": ["spark_worker", "spark_master"], "left_running_reported": True, "cleanup": "left running: spark_worker, spark_master"},
            "none": {"left_running": [], "left_running_reported": True, "cleanup": "nothing was left running"},
        }
        for status, passed in (("FAILURE", True), ("SUCCESS", False), (None, False)):
            with self.subTest(status=status):
                found: dict[str, bool] = {}
                ids = iter(("named", "none"))
                done = None if status is None else {"named": {"status": status}, "none": {"status": "SUCCESS"}}
                stack = SimpleNamespace(
                    launch=lambda *_arguments, ids=ids: next(ids),
                    finished=lambda _run_ids, done=done: done,
                    folder=folders.get,
                    record=SimpleNamespace(check=lambda case, _kind, _expected, held, found=found, **_: found.update({case: held})),
                )
                import_runner(NAME).left_running_folder(stack)
                self.assertEqual({"failed run that left services running": passed, "run that reported nothing left": True}, found)


OLD_TICK = {"id": "tick-1", "status": "SKIPPED", "error": None}
FAILED_TICK = {"id": "tick-2", "status": "FAILURE", "error": {"message": "x"}}


def sensor_state(*ticks: dict[str, Any]) -> dict[str, Any]:
    return {"sensorState": {"ticks": list(ticks)}}


def ticks_answer(*ticks: dict[str, Any]) -> dict[str, Any]:
    """The data of a whole answer about the run folder sensor that lists ``ticks``."""
    return {"sensorOrError": sensor_state(*ticks)}


@unittest.skipUnless(present(NAME), ABSENT)
class LogFileCount(unittest.TestCase):
    """The count of a run's log files is read through ``tests.fast.tool_reply.whole_number`` and is -1 for any reply that is not one whole number line."""

    def counted(self, code: int, out: str) -> int:
        module: Any = import_runner(NAME)
        stack = SimpleNamespace(in_code_location=lambda script: (code, out))
        return int(module.log_files(stack, "run"))

    def in_a_shell_whose(self, silent: str, script: str) -> tuple[int, str]:
        """``script`` run by a real shell in which the tool ``silent`` fails without a word and ``wc`` counts nothing, as it prints it on Linux."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="silent_tool_")))
        for name, text in ((silent, "exit 1"), ("wc", "cat > /dev/null; echo 0")):
            (folder / name).write_text(f"#!/bin/sh\n{text}\n")
            (folder / name).chmod(0o755)
        done = run_command("/bin/sh", ["-c", script], timeout=30, env={"PATH": f"{folder}:/usr/bin:/bin"})
        return done.returncode, done.stdout + done.stderr

    def test_a_listing_that_failed_without_a_word_is_no_count_of_nothing(self) -> None:
        module: Any = import_runner(NAME)
        self.assertEqual(-1, module.log_files(SimpleNamespace(in_code_location=lambda script: self.in_a_shell_whose("find", script)), "run"))

    def test_a_run_without_a_folder_needs_the_listing_of_the_run_folders(self) -> None:
        module: Any = import_runner(NAME)
        case = "run folder that cannot be written"
        for label, listed, passes in (
            ("the listing holds other runs", (1, "0\n"), True),
            ("the listing holds the run", (0, "1\n"), False),
            ("the listing failed without a word", None, False),
            ("the listing failed and said so", (1, "ls: cannot open directory\n0\n"), False),
        ):
            with self.subTest(label):
                world = Pruned(module, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="unwritable_"))))
                stack = world.stack
                stack.answer = lambda *_, world=world, **__: ticks_answer(FAILED_TICK if world.launched else OLD_TICK)
                stack.in_code_location = lambda script, listed=listed: (
                    (0, f"{script.split()[1]}\n") if script.startswith("chmod") else self.in_a_shell_whose("ls", script) if listed is None else listed
                )
                with mock.patch("time.sleep"):
                    module.unwritable_folder(stack)
                self.assertEqual([passes], [item.passed for item in stack.record.observations if item.case == case])

    def unwritable(
        self,
        *,
        planted: tuple[int, str] = (0, "555\n"),
        restored: tuple[int, str] = (0, "755\n"),
        before: dict[str, Any] | None = None,
        after: dict[str, Any] | None = None,
    ) -> tuple[bool, bool]:
        """The verdicts of the two cases of the read-only run folders, where the two changes of the mode reply ``planted`` and ``restored`` and the sensor's
        ticks are ``before`` until the launch and ``after`` from it on."""
        module: Any = import_runner(NAME)
        world = Pruned(module, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="unwritable_"))))
        stack = world.stack
        first = ticks_answer(OLD_TICK) if before is None else before
        later = ticks_answer(FAILED_TICK, OLD_TICK) if after is None else after
        stack.answer = lambda *_, **__: later if world.launched else first
        replies = {"chmod 555": planted, "chmod 755": restored}
        stack.in_code_location = lambda script: replies.get(script[:9], (1, "0\n"))
        with mock.patch("time.sleep"):
            module.unwritable_folder(stack)
        found = {item.case: item.passed for item in stack.record.observations}
        return found["run folder that cannot be written"], found["run folder after the folder is writable again"]

    def test_only_a_tick_that_failed_and_began_after_the_folder_was_read_only_counts(self) -> None:
        """A failed tick of an earlier run was credited to the planted fault (review 3, C6)."""
        self.assertEqual((True, True), self.unwritable())
        self.assertEqual((True, True), self.unwritable(before=ticks_answer()), "a sensor with no tick yet")
        old_failure = {"id": "tick-1", "status": "FAILURE", "error": {"message": "x"}}
        running = {"id": "tick-1", "status": "STARTED", "error": None}
        for label, before, after in (
            ("a failed tick from before", ticks_answer(old_failure), ticks_answer(old_failure)),
            ("a tick that ran before and failed after", ticks_answer(running), ticks_answer(old_failure)),
            ("a later tick that did not fail", ticks_answer(old_failure), ticks_answer(FAILED_TICK | {"status": "SKIPPED", "error": None}, old_failure)),
            ("the ticks before were not read", {}, None),
            ("the ticks after were not read", None, {}),
        ):
            with self.subTest(label):
                self.assertFalse(self.unwritable(before=before, after=after)[0])

    def test_the_folder_is_read_only_before_the_launch_and_writable_after_it_only_when_its_mode_says_so(self) -> None:
        for label, reply in (("the change failed", (1, "")), ("another mode", (0, "775\n")), ("no mode", (0, "")), ("a cut mode", (0, "5"))):
            with self.subTest(label):
                self.assertFalse(self.unwritable(planted=reply)[0])
                self.assertFalse(self.unwritable(restored=reply)[1])

    def test_the_mode_is_changed_and_read_back_by_the_real_shell(self) -> None:
        module: Any = import_runner(NAME)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="mode_"))).resolve()
        (folder / "stat").write_text('#!/bin/sh\nexec /usr/bin/stat -f %Lp "$3"\n' if sys.platform == "darwin" else '#!/bin/sh\nexec /usr/bin/stat "$@"\n')
        (folder / "stat").chmod(0o755)
        runs = folder / "runs"
        runs.mkdir()

        def shell(script: str) -> tuple[int, str]:
            environment = {"PATH": f"{folder}:/usr/bin:/bin"}
            done = run_command("/bin/sh", ["-c", script.replace(module.RUNS_IN_CONTAINER, str(runs))], timeout=30, env=environment, keep_newlines=True)
            return done.returncode, done.stdout + done.stderr

        stack = SimpleNamespace(in_code_location=shell)
        for mode in ("555", "755"):
            self.assertTrue(module.runs_mode_set(stack, mode))
            self.assertEqual(int(mode, 8), runs.stat().st_mode & 0o777)
        runs.rmdir()
        self.assertFalse(module.runs_mode_set(stack, "555"))

    def test_the_query_of_the_ticks_asks_for_the_id_that_its_answer_must_hold(self) -> None:
        module: Any = import_runner(NAME)
        world = Pruned(module, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ticks_"))))
        for tick, whole in ((FAILED_TICK, True), ({key: value for key, value in FAILED_TICK.items() if key != "id"}, False)):
            world.stack.document = lambda *_, tick=tick, **__: json.dumps({"data": {"sensorOrError": {"__typename": "Sensor", **sensor_state(tick)}}})
            self.assertEqual([tick] if whole else None, module.folder_ticks(world.stack))
        self.assertRegex(module.TICKS_QUERY, r"ticks\(limit: 10\) \{ id ")

    def test_a_listing_of_the_kept_records_that_ends_early_holds_no_record(self) -> None:
        module: Any = import_runner(NAME)
        row, end = f"{'a' * 64}  19700101T000000Z_ping_job_run1/record.json\n", "\nthe search ended\n"
        for label, code, out, found in (
            ("whole", 0, row + end, {"19700101T000000Z_ping_job_run1": "a" * 64}),
            ("cut after a whole line with exit 0", 0, row, {}),
            ("failed", 1, row, {}),
        ):
            with self.subTest(label):
                world = Pruned(module, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="listing_"))))
                world.stack.in_code_location = lambda script, code=code, out=out: (code, out)
                self.assertEqual(found, world.stack.folder_listing())

    def test_control_one_whole_number_line_is_the_count(self) -> None:
        self.assertEqual((3, 0), (self.counted(0, "3\n"), self.counted(0, "0\n")))

    def test_any_other_reply_is_no_count(self) -> None:
        for label, code, out in (
            ("a failed command", 1, "3\n"),
            ("a cut number", 0, "3"),
            ("padding", 0, "  3\n"),
            ("a notice and the number", 0, "a notice\n3\n"),
            ("two lines", 0, "3\n3\n"),
            ("a leading zero", 0, "03\n"),
            ("4,500 digits", 0, "9" * 4500 + "\n"),
        ):
            with self.subTest(label):
                self.assertEqual(-1, self.counted(code, out))


@unittest.skipUnless(present(NAME), ABSENT)
class JobsRecordsSource(unittest.TestCase):
    def test_no_record_of_the_runner_can_hold_a_value(self) -> None:
        self.assertEqual([], run_minimal.source_problems((ROOT / "tests" / "e2e" / f"{NAME}.py").read_text()))

    def test_the_runner_removes_nothing_but_through_the_shared_cleaner(self) -> None:
        self.assertEqual([], old_removals((ROOT / "tests" / "e2e" / f"{NAME}.py").read_text()))


if __name__ == "__main__":
    unittest.main()
