"""The Dagster jobs and run folders runner keeps no argument or output, removes only what its own run made and registered, and sends nothing after a stop.

The runner stays untracked, so each test skips when it is not on this machine. Docker is a stand-in engine (``tests.fast.test_run_registry.Engine``): no
command reaches the real launcher, and no Dagster runs here.

Failure modes covered here:

- The run's log, record or console holds an argument or an output of a command, or a reply of Dagster.
- The run removes, before it starts, whatever carries a fixed project name, such as what an earlier or another run left, or names its project or image with no
  token of its own.
- A resource is made before the registry holds it, or the run leaves behind what it made, or its cleanup answer is not the read-back.
- After a stop signal, a request of this computer to the web server connects or is sent.
- A name that is there before its launch is taken over: an ``up``, a build or a recreate is sent all the same.
- A recreate of the code location takes the name of the container that it replaces.
- The registry misses a named volume that the run's services declare.
- A prune that keeps an old run for a tag that was written late, or removes a run that ended after its limit, passes.
- A text that the record keeps can be filled with a value, or a removal does not go through the shared cleaner.
- A container lookup that fails, or names no one container, leaves the health read to inspect a container of a stand-in name, which may answer healthy.
- A lookup of a pruned run that fails counts as its removal, or the second prune, with no successful run or no run folder, counts as removing nothing, or the
  job's first run folder counts as there from a listing taken before that second prune.
- A removed run whose late tag was written is missing in the job's removal lines or has no run folder any more, and the retention case passes.
- A run folder counts as there by its name while its record is missing, unreadable or that of another run or job.
- A run folder counts as there from a part of another folder's name, such as the folder of a run whose ID goes on from this one's, from a read that
  failed, or from a search that did not run (an exit status that only starts like the one for no match).
- A run folder counts as there under a time that is not the run's own start, and a run that the removal list names twice or with two end times counts by the
  last line alone.
- A run folder counts with an assertion list that is not that of the launched job: one more, one less, one twice, or the failure of another step.
- A reply of Dagster that holds an error beside its data confirms something, such as the removal of a run.
- A case that expects one error passes on a part of a failure's text: another failure whose text only holds the expected words, such as an import error
  whose traceback repeats the line of the script that names the unknown group.
"""

from __future__ import annotations

import contextlib
import io
import itertools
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

from scripts.process import CompletedProcess, run_command
from scripts.reply_reader import Answer, graphql_reply
from scripts.stack.limits import load_limits
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import admitted_launch, data_cache, local_secrets, run_folder_rule, run_minimal, run_registry, run_save
from tests.fast.dagster_state_support import launches_bytes
from tests.fast.gate_stand_in import bare, with_images
from tests.fast.launch_stand_in import launched
from tests.fast.run_folders_stand_in import Entries, RunFolders, states
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_pilot_runners import old_removals
from tests.fast.test_run_registry import Engine
from tests.slow.test_runner_stack_services import CODE_LOCATION_INPUTS, DAGSTER_LINES, GivenFiles, owners_given

NAME = "stack_jobs_records"
RUN = "0a1b2c3d"
FIXED_PROJECT = "p3_jobs_records"
ARGUMENT = "planted-argument-text"
OUTPUT = "planted-output-text"
LABEL = "com.docker.compose.project"
SERVICES = ("postgres", "dagster_code_location", "dagster_daemon", "dagster_webserver")
CONTAINER_ID = "0" * 64
# The fixed suffix of every launch-unique name in these tests (``run_registry.launch_name``, design M4).
SUFFIX = "feedcbfb"
PROJECT = f"{FIXED_PROJECT}-{RUN}-{SUFFIX}"
BUILT_TAG = f"surgical-risk-dagster:jobs-{RUN}-{SUFFIX}"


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

        def preflight_with_the_tag_taken(*_: object) -> bool:
            docker.engine.add("image", BUILT_TAG, "synthetic.owner=another")
            return True

        patches: list[contextlib.AbstractContextManager[Any]] = [
            *([mock.patch.object(module, "preflight", preflight_with_the_tag_taken)] if taken else []),
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
            mock.patch.object(run_registry, "launch_name", lambda registry, stem: f"{stem}-{registry.run}-{SUFFIX}"),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64), create=True),
            # Every Docker command of the run, the cleaner's too, goes through the Docker step gate of its target to that module's launcher (rule G1).
            mock.patch.object(import_runner("stack_dagster"), "run_bytes", launches_bytes(bare(with_images(given)))),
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
        self.assertEqual({f"{PROJECT}_{volume}" for volume in named_volumes(SERVICES)}, {entry.name for entry in entries.entries("volume")})

    def test_the_image_build_names_every_context_that_the_deploys_list_gives_for_the_dagster_image(self) -> None:
        result = self.drive((("one_case", lambda stack: None),))
        [words] = [words for words in result.docker.commands if words[0] == "build"]
        self.assertEqual(deploy_contexts(result.root), context_arguments(words))
        self.assertEqual(dockerfile_contexts(), set(context_arguments(words)))

    def test_a_taken_image_tag_sends_no_build_and_its_record_holds_the_refusal_alone(self) -> None:
        result = self.drive(taken=True)
        self.assertEqual([], [words for words in result.docker.commands if words[0] == "build"])
        cases = [item["case"] for item in result.record["observations"]]
        self.assertIn(import_runner(NAME).REFUSED_CASE, cases)
        self.assertNotIn("image", cases, "a check of the build was recorded beside the refusal")
        self.assertNotIn("build exit code", json.dumps(result.record))
        self.assertIn(("image", BUILT_TAG), result.docker.engine.held)

    def test_a_taken_name_of_the_project_starts_nothing_and_the_saved_record_says_so(self) -> None:
        there = {("volume", f"{PROJECT}_dagster_storage"): f"{LABEL}=another"}
        result = self.drive(there=there)
        self.assertEqual((1, []), (result.code, [words for words in result.docker.commands if "up" in words]))
        self.assertIn(import_runner(NAME).REFUSED_CASE, [item["case"] for item in result.record["observations"]])
        self.assertIn(("volume", f"{PROJECT}_dagster_storage"), result.docker.engine.held)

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
        self.assertEqual({PROJECT}, projects)
        tags = {words[words.index("--tag") + 1] for words in result.docker.commands if "--tag" in words}
        self.assertEqual({BUILT_TAG}, tags)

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
        with tempfile.TemporaryDirectory() as folder, mock.patch("http.client.HTTPConnection") as made:
            registry = run_registry.Registry(Path(folder), RUN)
            stack = module.LocalStack(Path(folder), run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=()), registry)
            with run_save.stop_rule():
                with contextlib.suppress(run_save.Stopped):
                    signal.raise_signal(signal.SIGTERM)
                with contextlib.suppress(run_save.Stopped):
                    stack.document("{ assetNodes { id } }")
            self.assertEqual((0, 0), (made.return_value.connect.call_count, made.return_value.request.call_count))


def launch_stack(case: unittest.TestCase, answer: Callable[..., Any], engine: Engine) -> tuple[Any, Any, run_registry.Registry]:
    """The runner and its real stack of a local run in a folder of ``case``: ``answer`` gives the reply of each command that makes something and ``engine``
    those of the reads before a launch."""
    module: Any = import_runner(NAME)
    scratch = Path(case.enterContext(tempfile.TemporaryDirectory(prefix="jobs_launch_")))
    registry = run_registry.Registry(Path(case.enterContext(tempfile.TemporaryDirectory(prefix="launch_registry_"))), RUN)

    def run(program: str, words: list[str], **options: Any) -> Any:
        if admitted_launch.plain_read([program, *words]):
            return CompletedProcess(words, *engine.apart(list(words)))
        return answer(program, words, **options)

    stack = module.LocalStack(scratch, run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=(Path(module.__file__),)), registry)
    stack.compose_folder.mkdir(parents=True)
    data_cache.write_text(stack.target.recreate_file, admitted_launch.EMPTY_OVERRIDE)
    case.enterContext(mock.patch.object(import_runner("stack_dagster"), "run_bytes", launches_bytes(bare(run))))
    return module, stack, registry


@unittest.skipUnless(present(NAME), ABSENT)
class JobsRecordsOneLaunchPath(unittest.TestCase):
    """Design M4: each ``up``, image build and recreate reads its names free before its launch, and a taken name launches nothing."""

    def stack(self) -> tuple[Any, Any, run_registry.Registry, Engine, list[list[str]]]:
        engine = Engine()
        sent: list[list[str]] = []

        def command(_program: str, words: list[str], **_: Any) -> CompletedProcess[str]:
            sent.append(list(words))
            if "--force-recreate" in words:
                named = yaml.safe_load((stack.compose_folder / module.RECREATE_FILE).read_text())["services"][module.CODE]["container_name"]
                engine.add("container", named, f"{LABEL}={stack.project}")
            if words[0] in ("stop", "rm"):
                return CompletedProcess(words, *engine.apart(list(words)))
            return CompletedProcess(words, 0, "", "")

        module, stack, registry = launch_stack(self, command, engine)
        run_registry.register_project(registry, ROOT / "compose", stack.project, SERVICES)
        return module, stack, registry, engine, sent

    def refused(self, stack: Any) -> int:
        return sum(item.values.get("flags", {}).get("refused, not launched", False) for item in stack.record.observations)

    def test_an_up_launches_only_when_each_name_of_the_project_reads_free(self) -> None:
        for taken in (False, True):
            with self.subTest(taken=taken):
                _, stack, _, engine, sent = self.stack()
                if taken:
                    engine.add("volume", f"{stack.project}_dagster_storage", "com.docker.compose.project=another")
                code, _ = stack.up(("postgres",), "--wait")
                self.assertEqual((int(taken), int(not taken), int(taken)), (code, len([words for words in sent if "up" in words]), self.refused(stack)))

    def test_each_recreate_of_the_code_location_takes_a_fresh_name_and_a_later_command_reads_it(self) -> None:
        module, stack, registry, _, sent = self.stack()
        for _ in range(2):
            self.assertEqual(0, stack.recreate(module.CODE)[0])
        fresh = [entry.name for entry in registry.entries("container") if entry.name.startswith(f"{module.CODE}-{RUN}-")]
        named = yaml.safe_load((stack.compose_folder / module.RECREATE_FILE).read_text())["services"][module.CODE]["container_name"]
        self.assertEqual((2, 2, fresh[-1]), (len(fresh), len(set(fresh)), named))
        # The first recreate's container is stopped and removed before the second one starts.
        self.assertEqual(["compose", "stop", "rm", "compose"], [words[0] for words in sent])
        self.assertTrue(all(str(stack.compose_folder / module.RECREATE_FILE) in words for words in sent if words[0] == "compose"))

    def built(self, code: int) -> tuple[int | None, run_registry.Registry, str]:
        engine = Engine()

        def build(_program: str, words: list[str], **_: Any) -> CompletedProcess[str]:
            key, _sign, value = words[words.index("--label") + 1].partition("=")
            engine.held[("image", words[words.index("--tag") + 1])] = {key: value}
            return CompletedProcess(words, code, "", "")

        module, stack, registry = launch_stack(self, build, engine)
        with mock.patch.object(run_registry.Cleaner, "prove", side_effect=AssertionError("an image entry was given to Cleaner.prove")):
            found = module.build_image(stack)
        return found, run_registry.Registry.load(registry.path), stack.image

    def test_the_image_build_is_one_launch_of_the_ledger_with_its_outcome(self) -> None:
        """Round 11, finding 3: a build that fails keeps its own result, and its tag is one that the operator's prune command takes."""
        for code, state in ((0, run_registry.RETURNED), (1, run_registry.RETURNED), (-9, run_registry.LOST)):
            with self.subTest(code=code):
                found, loaded, image = self.built(code)
                [entry] = loaded.entries("image")
                self.assertEqual((code, image, True, False), (found, entry.name, loaded.owns(entry), loaded.refused(entry)))
                self.assertEqual([state], [line["state"] for line in run_registry.read_lines(loaded.path) if line["event"] == "outcome"])


@unittest.skipUnless(present(NAME), ABSENT)
class HealthLookups(unittest.TestCase):
    def health(self, lookup: tuple[int, str, str]) -> tuple[str, list[str]]:
        """What the health read of the code location answers when the lookup of its container ends as ``lookup`` (exit code, output, error output), and what
        was inspected. A container of any name answers healthy."""
        module = import_runner(NAME)
        inspected: list[str] = []

        def docker(words: list[str], **_: Any) -> tuple[int, str, str]:
            if words[:2] == ["docker", "inspect"]:
                inspected.append(words[-1])
                return 0, "healthy\n", ""
            return lookup

        with tempfile.TemporaryDirectory() as folder:
            registry = run_registry.Registry(Path(folder), RUN)
            stack = module.LocalStack(Path(folder), run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=()), registry)
            with mock.patch.object(stack.target, "run_apart", docker):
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


def as_asked(query: str, run_id: str, reply: dict[str, Any]) -> dict[str, Any]:
    """``reply`` to a lookup of ``run_id`` with the run ID in it when the query selects it, as Dagster answers, unless the reply names one itself."""
    found = (reply.get("data") or {}).get("runOrError") or {}
    if f"... on {found.get('__typename')} {{ runId " not in query:
        return reply
    return {**reply, "data": {"runOrError": {"runId": run_id, **found}}}


class Pruned:
    """The runs of the retention case as Dagster and the code location answer for them, on a ``Stack`` of the runner. The runs are launched in the order of
    the case: the old, the old one that gets a late tag, the recent, a light and a heavy run that run, a queued one, the prune and the second prune. A test
    changes one answer."""

    OLD, TAGGED, RECENT, RUNNING, HOLDER, QUEUED, PRUNE, SECOND = (f"run{number}" for number in range(1, 9))

    def __init__(self, module: Any, folder: Path) -> None:
        self.module = module
        self.ids = [self.OLD, self.TAGGED, self.RECENT, self.RUNNING, self.HOLDER, self.QUEUED, self.PRUNE, self.SECOND]
        self.launched: list[str] = []
        self.pruned = False
        self.old_lookup: dict[str, Any] = {"data": {"runOrError": {"__typename": "RunNotFoundError"}}}
        self.tagged_lookup = self.old_lookup
        # What each script of the runner answers in the code location, by the script's text, and in which order they ran beside the launches.
        self.script_replies: dict[str, tuple[int, str]] = {}
        self.steps: list[str] = []
        self.clocks: list[float] = []
        self.second_status = "SUCCESS"
        self.second_folder: dict[str, Any] | None = {"run_id": self.SECOND, "removed_runs": []}
        self.listed_before = [self.OLD, self.TAGGED, self.RECENT, self.PRUNE]
        self.listed_after_second = [*self.listed_before, self.SECOND]
        # The job in the name of a run's folder, when it is not the run's own.
        self.folder_jobs: dict[str, str] = {}
        # The job of each launch, which the run's record names, and what a test changes in a run's record or puts in its place once the prune was launched.
        self.launched_jobs: dict[str, str] = {}
        self.changed: dict[str, dict[str, Any] | str] = {}
        self.changed_after_second: dict[str, dict[str, Any] | str] = {}
        # What the run folders hold for a run instead of its one folder: a state of ``states``, until the launch of the second prune or from it on.
        self.states: dict[str, str] = {}
        self.states_after_second: dict[str, str] = {}
        self.reader_code = 0
        self.removed = [(self.OLD, "1970-01-01T00:01:40Z"), (self.TAGGED, "1970-01-01T00:01:40Z")]
        self.logs_read = 0
        self.folders = RunFolders(folder)
        registry = run_registry.Registry(folder, RUN)
        record = run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=())
        stack = module.LocalStack(folder, record, registry)
        stack.finished = self.finished
        stack.document, stack.in_code_location = self.document, self.in_code_location
        stack.code_location_reply = self.reply
        self.stack = stack

    def reply(self, script: str, *words: str, timeout: float = 0) -> tuple[int, str]:
        named = {"ADD_RUNS": "", "END_RUNS": "", "TAG_SCRIPT": "", "RUNS_HAVE_FOLDERS": "whole\n", "RUNS_ARE_STORED": "whole\n"}
        name = next((name for name in named if getattr(self.module, name) == script), "")
        if script == run_folder_rule.RUN_FOLDER:
            self.folders.hold(self.entries())
            code, output = self.folders.python(script, *words)
            return (self.reader_code if self.SECOND in self.launched else 0) or code, output
        if not name:
            return tuple(self.module.Stack.code_location_reply(self.stack, script, *words))
        self.steps.append(" ".join((name, *(word for word in words if word in self.ids))))
        return self.script_replies.get(name, (0, named[name]))

    def launch(self, job: str, config: Any) -> str:
        self.launched.append(self.ids[len(self.launched)])
        self.launched_jobs[self.launched[-1]] = job
        self.steps.append(self.launched[-1])
        if job == "prune_old_runs_job":
            self.clocks.append(config["ops"]["prune_old_runs"]["config"]["now"])
        self.pruned = self.pruned or self.launched[-1] == self.PRUNE
        return self.launched[-1]

    def finished(self, run_ids: list[str], deadline_seconds: float = 0) -> dict[str, Any] | None:
        found = {run: {"status": self.second_status if run == self.SECOND else "SUCCESS", "startTime": 0, "endTime": 100} for run in run_ids}
        return None if self.SECOND in run_ids and self.second_status == "" else found

    def record_text(self, run_id: str) -> str | None:
        """The record in the run's folder, with what a test changed in it, or None for a run with no folder."""
        record: dict[str, Any] | None = {"run_id": run_id}
        if run_id == self.PRUNE:
            record = {"run_id": run_id, "removed_runs": [{"run_id": run, "ended_utc": ended} for run, ended in self.removed]}
        if run_id == self.SECOND:
            record = self.second_folder
        change = (self.changed_after_second if self.SECOND in self.launched else self.changed if self.pruned else {}).get(run_id, {})
        if isinstance(change, str):
            return change
        times = {"started_utc": "1970-01-01T00:00:00Z", "recorded_utc": "1970-01-01T00:01:40Z"}
        return None if record is None else json.dumps({"job_name": self.launched_jobs[run_id], **times, **record, **change})

    def entries(self) -> Entries:
        """The entries of the run folders: those of each listed run that was launched. A name that goes on from a run's ID by one 0 is a sibling of the same
        job."""
        after = self.SECOND in self.launched
        found: Entries = {}
        for listed in self.listed_after_second if after else self.listed_before:
            run = listed if listed in self.ids else listed.removesuffix("0")
            text = self.record_text(run) if run in self.launched else None
            if text is None:
                continue
            name = f"19700101T000000Z_{self.folder_jobs.get(run, self.launched_jobs[run])}_{listed}"
            state = (self.states_after_second if after else self.states).get(run)
            found |= {name: text.replace(f'"{run}"', f'"{listed}"')} if state is None else states(name, text)[state][0]
        return found

    def document(self, query: str, variables: Any = None) -> str:
        """The text of the web server's answer: a whole one, or the reply that a test planted for the old run."""
        if "scheduleOrError" in query:
            return json.dumps({"data": {"scheduleOrError": {"__typename": "Schedule", "name": "prune_old_runs_daily", "scheduleState": {"status": "RUNNING"}}}})
        if "launchRun" in query:
            run = self.launch(variables["params"]["selector"]["jobName"], variables["params"]["runConfigData"])
            return json.dumps({"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": run}}}})
        run = variables["id"]
        if run in (self.OLD, self.TAGGED) and self.pruned:
            return json.dumps(as_asked(query, run, self.old_lookup if run == self.OLD else self.tagged_lookup))
        state = "QUEUED" if run == self.QUEUED else "STARTED" if run in (self.RUNNING, self.HOLDER) else "SUCCESS"
        found = {"__typename": "Run", "status": state, "startTime": 0.0, "endTime": 1.0, "runConfigYaml": "", "tags": []}
        return json.dumps(as_asked(query, run, {"data": {"runOrError": found}}))

    def in_code_location(self, script: str) -> tuple[int, str]:
        if "find /opt/dagster/instance/storage" in script:
            self.logs_read += 1
            old = f"*{self.OLD}*" in script
            return 0, "0\n" if old and self.pruned else "2\n"
        raise AssertionError("a command that the retention case never sends")

    def run(self) -> dict[str, bool]:
        # Each reading of the clock is 50 seconds after the one before, so a wait for a record that never comes ends at its deadline.
        with mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0.0, 50.0)):
            self.module.retention(self.stack)
        return {item.case: item.passed for item in self.stack.record.observations}


@unittest.skipUnless(present(NAME), ABSENT)
class RetentionConfirmations(unittest.TestCase):
    def world(self) -> Pruned:
        return Pruned(import_runner(NAME), Path(self.enterContext(tempfile.TemporaryDirectory(prefix="retention_"))))

    def test_a_prune_whose_every_lookup_answers_passes_every_case(self) -> None:
        found = self.world().run()
        self.assertEqual([], [case for case, passed in found.items() if not passed])
        self.assertEqual(8, len(found))

    def test_the_late_tag_and_the_page_of_runs_that_are_not_due_are_there_before_the_prune(self) -> None:
        """The page is stored before the old runs and ends after the clock's limit, and the tag is written after that limit, or the case proves nothing."""
        world = self.world()
        world.run()
        self.assertEqual(["ADD_RUNS", Pruned.OLD, Pruned.TAGGED], world.steps[:3])
        before = world.steps[: world.steps.index(Pruned.PRUNE)]
        self.assertLess(before.index(Pruned.TAGGED), before.index("END_RUNS"))
        self.assertIn(f"TAG_SCRIPT {Pruned.TAGGED}", before)
        # The runs of the stand-in end at 100: the clock's limit is after them and before the wait of the case ends.
        self.assertEqual({100 + 30 * 86400 + self.margin()}, set(world.clocks))
        self.assertLess(self.margin(), import_runner(NAME).LATE_SECONDS)

    def margin(self) -> int:
        return int(import_runner(NAME).CLOCK_MARGIN_SECONDS)

    def test_the_removal_lines_name_both_removed_runs_with_the_time_at_which_each_ended(self) -> None:
        case, ended, late = "removals in the job's run folder", "1970-01-01T00:01:40Z", "1970-01-01T00:02:10Z"
        world = self.world()
        world.removed.append(("run70", late))
        self.assertTrue(world.run()[case], "an old run of an earlier case goes too")
        for what, removed in (
            ("no line of the old run", [(Pruned.TAGGED, ended)]),
            ("no line of the run with the late tag", [(Pruned.OLD, ended)]),
            ("the time of the late tag", [(Pruned.OLD, ended), (Pruned.TAGGED, late)]),
            ("a line of the recent run too", [(Pruned.OLD, ended), (Pruned.TAGGED, ended), (Pruned.RECENT, ended)]),
            ("a line twice", [(Pruned.OLD, ended), (Pruned.OLD, ended), (Pruned.TAGGED, ended)]),
            ("two end times of one run", [(Pruned.OLD, late), (Pruned.OLD, ended), (Pruned.TAGGED, ended)]),
            ("another run twice", [("run70", ended), ("run70", ended), (Pruned.OLD, ended), (Pruned.TAGGED, ended)]),
            ("a line with no run ID", [("", ended), (Pruned.OLD, ended), (Pruned.TAGGED, ended)]),
        ):
            with self.subTest(what):
                world = self.world()
                world.removed = removed
                self.assertFalse(world.run()[case])

    def test_the_folder_of_each_removed_run_stays_with_a_record_that_names_the_run(self) -> None:
        case = "run folders stay"
        for run in (Pruned.OLD, Pruned.TAGGED, Pruned.RECENT):
            with self.subTest("no folder", run=run):
                world = self.world()
                world.listed_before = [name for name in world.listed_before if name != run]
                self.assertFalse(world.run()[case])
            changes: tuple[dict[str, Any] | str, ...] = ({"run_id": "run77"}, {"job_name": "another_job"}, "", "{", "[]")
            for change in changes:
                with self.subTest("a folder without the run's record", run=run, change=change):
                    world = self.world()
                    world.changed[run] = change
                    self.assertFalse(world.run()[case])

    def test_each_folder_of_the_retention_counts_by_the_one_rule_of_a_run_s_folder(self) -> None:
        """Dagster gives no run any more for the two old ones when their folders are read again: their start is the one that it gave before."""
        stay = "run folders stay"
        for run, case, after in (
            (Pruned.OLD, stay, False),
            (Pruned.TAGGED, stay, False),
            (Pruned.RECENT, stay, False),
            (Pruned.PRUNE, "removals in the job's run folder", False),
            (Pruned.PRUNE, "second pass", True),
            (Pruned.SECOND, "second pass", True),
        ):
            for state, (_, counts) in states("19700101T000000Z_job_run", '{"run_id": "run"}').items():
                with self.subTest(run=run, case=case, state=state):
                    world = self.world()
                    (world.states_after_second if after else world.states)[run] = state
                    self.assertIs(counts, world.run()[case])

    def test_the_jobs_first_record_is_the_same_after_the_second_prune(self) -> None:
        changes: tuple[dict[str, Any] | str, ...] = ({"run_id": "run77"}, {"removed_runs": []}, "")
        for change in changes:
            with self.subTest(change=change):
                world = self.world()
                world.changed_after_second[Pruned.PRUNE] = change
                self.assertFalse(world.run()["second pass"])

    def test_a_run_that_a_late_tag_keeps_fails_its_case_alone(self) -> None:
        world = self.world()
        world.tagged_lookup = {
            "data": {"runOrError": {"__typename": "Run", "status": "SUCCESS", "startTime": 0, "endTime": 1, "runConfigYaml": "", "tags": []}}
        }
        found = world.run()
        self.assertEqual({"old run with a late tag removed"}, {case for case, passed in found.items() if not passed})

    def test_a_tag_that_was_not_written_or_a_page_that_was_not_stored_or_ended_proves_nothing(self) -> None:
        for name, case in (
            ("TAG_SCRIPT", "old run with a late tag removed"),
            ("ADD_RUNS", "more than a page of runs that are not due"),
            ("END_RUNS", "more than a page of runs that are not due"),
        ):
            with self.subTest(name):
                world = self.world()
                world.script_replies[name] = (1, "")
                self.assertFalse(world.run()[case])

    def test_a_prune_that_removes_a_run_that_is_not_due_fails(self) -> None:
        world = self.world()
        world.script_replies["RUNS_ARE_STORED"] = (0, "part\n")
        self.assertFalse(world.run()["more than a page of runs that are not due"])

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

    def many_runs(self, **replies: tuple[int, str]) -> bool:
        world = self.world()
        world.script_replies.update(replies)
        with mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=(float(100 * number) for number in range(100))):
            self.module().many_runs(world.stack)
        [found] = [item.passed for item in world.stack.record.observations]
        return bool(found)

    def module(self) -> Any:
        return import_runner(NAME)

    def test_more_ended_runs_than_a_page_pass_only_when_each_has_its_folder(self) -> None:
        self.assertTrue(self.many_runs())
        for what, name, reply in (
            ("one has no folder", "RUNS_HAVE_FOLDERS", (0, "part\n")),
            ("the folders were not read", "RUNS_HAVE_FOLDERS", (1, "whole\n")),
            ("the runs were not stored", "ADD_RUNS", (1, "")),
            ("the runs did not end", "END_RUNS", (1, "")),
        ):
            with self.subTest(what):
                self.assertFalse(self.many_runs(**{name: reply}))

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
        for code, listed in ((0, [Pruned.OLD, Pruned.TAGGED, Pruned.RECENT, Pruned.SECOND]), (1, [Pruned.PRUNE])):
            with self.subTest(code=code):
                world = self.world()
                world.reader_code, world.listed_after_second = code, listed
                self.assertFalse(world.run()["second pass"])


@unittest.skipUnless(present(NAME), ABSENT)
class OnlyTheExactReplyConfirms(unittest.TestCase):
    def world(self) -> Pruned:
        return Pruned(import_runner(NAME), Path(self.enterContext(tempfile.TemporaryDirectory(prefix="confirm_"))))

    def test_a_sibling_folder_whose_name_goes_on_from_a_runs_id_does_not_show_that_the_runs_folder_stays(self) -> None:
        for what, before, after, case in (
            ("the job's first folder", None, [Pruned.OLD, Pruned.RECENT, f"{Pruned.PRUNE}0", Pruned.SECOND], "second pass"),
            ("the removed run's folder", [f"{Pruned.OLD}0", Pruned.TAGGED, Pruned.RECENT, Pruned.PRUNE], None, "run folders stay"),
            ("the folder of the run with the late tag", [Pruned.OLD, f"{Pruned.TAGGED}0", Pruned.RECENT, Pruned.PRUNE], None, "run folders stay"),
            ("the recent run's folder", [Pruned.OLD, Pruned.TAGGED, f"{Pruned.RECENT}0", Pruned.PRUNE], None, "run folders stay"),
        ):
            with self.subTest(what):
                world = self.world()
                world.listed_before = before or world.listed_before
                world.listed_after_second = after or world.listed_after_second
                self.assertFalse(world.run()[case])

    def test_the_script_of_the_reader_runs_in_a_python_of_its_own_with_the_packages_of_the_image(self) -> None:
        """The other tests run it in this process. Here ``python -c`` finds the package as the image does, beside ``scripts``."""
        folders = RunFolders(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reader_"))))
        name, text = "19700101T000000Z_ping_job_run1", json.dumps({"run_id": "run1", "job_name": "ping_job", "started_utc": "1970-01-01T00:00:00Z"})
        folders.hold({name: text, "19700101T000001Z_ping_job_run1": text[:-1], "19700101T000000Z_ping_job_run10": text})
        environment = {"PATH": os.environ["PATH"], "PYTHONPATH": f"{ROOT / 'orchestration'}:{ROOT}"}
        words = ["-c", run_folder_rule.RUN_FOLDER, str(folders.runs), "run1", "ping_job"]
        done = run_command(sys.executable, words, cwd=ROOT, timeout=60, env=environment)
        self.assertEqual((0, {name: text}, ""), (done.returncode, json.loads(done.stdout or "{}"), done.stderr))

    def test_a_folder_of_the_runs_id_under_another_job_is_not_its_folder(self) -> None:
        world = self.world()
        world.folder_jobs[Pruned.PRUNE] = "ping_job"
        self.assertFalse(world.run()["second pass"])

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
            ("only the file of a run whose ID goes on from this one's", 0, kept.replace("run1", "run10") + end, False),
            ("the tool was not found", 127, "sh: 1: find: not found\n", False),
            ("a file that could not be read", 1, kept + "cat: record.json: Permission denied\n", False),
            ("the marker", 0, kept + marker + "\n" + end, False),
            ("the marker as JSON can write it", 0, kept + json.dumps({"x": marker}).replace("m", "\\u006d", 1) + "\n" + end, False),
        ):
            with self.subTest(label):
                world = self.world()
                config = {"seconds": 1, "fail": True, "api_token": "[redacted]", "leak_in_error": True}
                held = {
                    "status": "FAILURE",
                    "assertions": [{"name": "step span", "passed": False}],
                    "configuration": {"ops": {"span": {"config": config}}},
                    "outputs": {"error": "unexpected_error"},
                }
                world.stack.launch = lambda job, config=None, tags=None: "run1"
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
        stack = module.LocalStack(
            Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reply_"))),
            run_minimal.MinimalRecord(feature="test", slug=NAME, rerun="none", sources=()),
            run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reply_registry_"))), RUN),
        )
        with mock.patch.object(stack.target, "http", lambda _port, _path, body, **__: (200, json.dumps(as_asked(json.loads(body)["query"], "run1", reply)))):
            return str(stack.presence("run1"))

    def test_an_answer_about_another_run_confirms_no_removal(self) -> None:
        for kind in ("RunNotFoundError", "Run"):
            found: dict[str, Any] = {"__typename": kind, "runId": "run77"}
            if kind == "Run":
                found |= {"status": "SUCCESS", "startTime": 0, "endTime": 1, "runConfigYaml": "", "tags": []}
            with self.subTest(kind):
                self.assertEqual("unknown", self.lookup({"data": {"runOrError": found}}))

    def test_a_request_that_failed_or_a_status_other_than_200_confirms_no_removal(self) -> None:
        module = import_runner(NAME)
        gone = json.dumps({"data": {"runOrError": {"__typename": "RunNotFoundError"}}})
        stack = self.world().stack
        for name in ("document",):
            vars(stack).pop(name)
        for what, reply in (
            ("status 500", (500, gone)),
            ("no status", (0, gone)),
            ("a refused connection", ConnectionRefusedError()),
            ("a passed deadline", TimeoutError()),
            ("a reply that is no HTTP", module.HTTPException()),
        ):
            with self.subTest(what), mock.patch.object(stack.target, "http", side_effect=[reply]):
                self.assertEqual("unknown", stack.presence("run1"))

    def test_a_reply_that_holds_an_error_beside_a_not_found_answer_confirms_no_removal(self) -> None:
        gone = {"data": {"runOrError": {"__typename": "RunNotFoundError"}}}
        self.assertEqual("gone", self.lookup(gone))
        for errors in ([{"message": "the storage did not answer"}], [], None):
            with self.subTest(errors=errors):
                self.assertEqual("unknown", self.lookup({**gone, "errors": errors}))


# What the record of a run that fails in its one step never holds: another step's failure, a failure beside others, none, or another status.
FAILED_STEPS: tuple[dict[str, Any], ...] = tuple({"name": name, "passed": False} for name in ("step ping", "step span"))
WRONG_FAILURES: tuple[dict[str, Any], ...] = (
    {"assertions": [{"name": "step another", "passed": False}]},
    {"assertions": [*FAILED_STEPS]},
    {"assertions": [FAILED_STEPS[0]] * 2},
    {"assertions": [FAILED_STEPS[1]] * 2},
    {"assertions": [{"name": "step another", "passed": True}, *FAILED_STEPS]},
    {"assertions": []},
    {"status": "CANCELED"},
)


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

    def failed_run(self, case: str, error: str, **changes: Any) -> bool:
        """Whether the run folder case ``case`` passes on a failed run whose folder holds ``error`` and the fields ``changes``."""
        private_tempdir(self)
        module = import_runner(NAME)
        world = self.world()
        marker = "marker-" + "0" * 16
        config = {"seconds": 1, "fail": True, "api_token": "[redacted]", "leak_in_error": True}
        held = {
            "configuration": {"ops": {"span": {"config": config}}},
            "status": "FAILURE",
            "outcome": "fail",
            "assertions": [{"name": "step ping" if case == "run folder of a planted failure" else "step span", "passed": False}],
            "outputs": {"error": error},
            **changes,
        }
        world.stack.launch = lambda job, config=None, tags=None: "run1"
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
            for changes in WRONG_FAILURES:
                with self.subTest(case=case, changes=changes):
                    self.assertFalse(self.failed_run(case, expected, **changes))


@unittest.skipUnless(present(NAME), ABSENT)
class LeftRunningOfAFailedRun(unittest.TestCase):
    FAILED, NOTHING_LEFT = "failed run that left services running", "run that reported nothing left"

    def verdicts(self, status: str | None = "FAILURE", *, named: dict[str, Any] | None = None, none: dict[str, Any] | None = None) -> dict[str, bool]:
        """The verdicts of the case when Dagster gives the run that was asked to fail as ``status`` and the two records hold ``named`` and ``none``."""
        folders = {
            "named": {
                "status": "FAILURE",
                "assertions": [{"name": "step span", "passed": False}],
                "left_running": ["spark_worker", "spark_master"],
                "left_running_reported": True,
                "cleanup": "left running after the run: spark_worker, spark_master",
                **(named or {}),
            },
            "none": {
                "status": "SUCCESS",
                "assertions": [{"name": "step span", "passed": True}],
                "left_running": [],
                "left_running_reported": True,
                "cleanup": "the job reported that nothing was left running",
                **(none or {}),
            },
        }
        found: dict[str, bool] = {}
        ids = iter(("named", "none"))
        done = None if status is None else {"named": {"status": status}, "none": {"status": "SUCCESS"}}
        stack = SimpleNamespace(
            launch=lambda *_arguments: next(ids),
            finished=lambda _run_ids: done,
            folder=folders.get,
            record=SimpleNamespace(check=lambda case, _kind, _expected, held, **_: found.update({case: held})),
        )
        import_runner(NAME).left_running_folder(stack)
        return found

    def test_the_folder_counts_only_when_the_run_that_was_asked_to_fail_failed(self) -> None:
        for status, passed in (("FAILURE", True), ("SUCCESS", False), (None, False)):
            with self.subTest(status=status):
                self.assertEqual({self.FAILED: passed, self.NOTHING_LEFT: True}, self.verdicts(status))

    def test_each_folder_counts_only_with_the_assertions_of_its_own_run_and_every_name_in_the_cleanup(self) -> None:
        texts = ("left running after the run: spark_worker", "left running after the run: spark_worker_2, spark_master")
        for changes in (*WRONG_FAILURES, *({"cleanup": text} for text in texts)):
            with self.subTest(named=changes):
                self.assertEqual({self.FAILED: False, self.NOTHING_LEFT: True}, self.verdicts(named=changes))
        unsaid = {"cleanup": "the job did not report that nothing was left running"}
        for changes in (*WRONG_FAILURES, {"assertions": [{"name": "step span", "passed": False}]}, unsaid):
            with self.subTest(none=changes):
                self.assertEqual({self.FAILED: True, self.NOTHING_LEFT: False}, self.verdicts(none=changes))


OLD_TICK = {"id": "tick-1", "status": "SKIPPED", "error": None}
FAILED_TICK = {"id": "tick-2", "status": "FAILURE", "error": {"message": "x"}}


def sensor_state(*ticks: dict[str, Any]) -> dict[str, Any]:
    return {"sensorState": {"ticks": list(ticks)}}


def ticks_answer(*ticks: dict[str, Any]) -> dict[str, Any]:
    """The data of a whole answer about the run folder sensor that lists ``ticks``."""
    return {"sensorOrError": {"name": "run_folders", **sensor_state(*ticks)}}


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
                self.ticks_of(world, ticks_answer(OLD_TICK), ticks_answer(FAILED_TICK))
                stack.in_code_location = lambda script, listed=listed: (
                    (0, f"{script.split()[1]}\n") if script.startswith("chmod") else self.in_a_shell_whose("ls", script) if listed is None else listed
                )
                with mock.patch("time.sleep"):
                    module.unwritable_folder(stack)
                self.assertEqual([passes], [item.passed for item in stack.record.observations if item.case == case])

    def ticks_of(self, world: Pruned, before: dict[str, Any], after: dict[str, Any]) -> None:
        """Let the sensor's ticks be ``before`` until the first launch of ``world`` and ``after`` from it on."""
        real = world.stack.answer

        def answer(query: str, *rest: Any, **more: Any) -> Any:
            if "sensorOrError" in query:
                return after if world.launched else before
            return real(query, *rest, **more)

        world.stack.answer = answer

    def unwritable(
        self,
        *,
        planted: tuple[int, str] = (0, "555\n"),
        restored: tuple[int, str] = (0, "755\n"),
        before: dict[str, Any] | None = None,
        after: dict[str, Any] | None = None,
        state: str | None = None,
    ) -> tuple[bool, bool]:
        """The verdicts of the two cases of the read-only run folders, where the two changes of the mode reply ``planted`` and ``restored``, the sensor's
        ticks are ``before`` until the launch and ``after`` from it on, and the run folders hold ``state`` for the run when one is given."""
        module: Any = import_runner(NAME)
        world = Pruned(module, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="unwritable_"))))
        stack = world.stack
        first = ticks_answer(OLD_TICK) if before is None else before
        later = ticks_answer(FAILED_TICK, OLD_TICK) if after is None else after
        self.ticks_of(world, first, later)
        replies = {"chmod 555": planted, "chmod 755": restored}
        stack.in_code_location = lambda script: replies.get(script[:9], (1, "0\n"))
        if state is not None:
            world.states[Pruned.OLD] = state
        with mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0.0, 50.0)):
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
            ("a failed tick with no ID", ticks_answer(OLD_TICK), ticks_answer(FAILED_TICK | {"id": ""}, OLD_TICK)),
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

    def test_the_folder_that_is_written_later_counts_by_the_one_rule_of_a_run_s_folder(self) -> None:
        for state, (_, counts) in states("19700101T000000Z_job_run", '{"run_id": "run"}').items():
            with self.subTest(state=state):
                self.assertEqual((True, counts), self.unwritable(state=state))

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
            for name in ("run_folders", "another_sensor"):
                sensor = {"__typename": "Sensor", "name": name, **sensor_state(tick)}
                world.stack.document = lambda *_, sensor=sensor, **__: json.dumps({"data": {"sensorOrError": sensor}})
                self.assertEqual([tick] if whole and name == "run_folders" else None, module.folder_ticks(world.stack))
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


@unittest.skipUnless(present(NAME), ABSENT)
class EventLog(unittest.TestCase):
    def test_the_log_of_the_sample_job_is_whole_only_when_no_more_events_follow(self) -> None:
        """Dagster answers at most its own limit of events in one reply, so an evaluation or a failure could be on a later page."""
        runner: Any = import_runner("stack_jobs_records")
        self.assertIn("EventConnection { hasMore events {", runner.EVENTS_QUERY)
        log = {"__typename": "EventConnection", "hasMore": False, "events": []}
        for more, whole in (({}, True), ({"hasMore": True}, False), ({"hasMore": None}, False)):
            with self.subTest(more=more):
                answer = graphql_reply(json.dumps({"data": {"logsForRun": {**log, **more}}}), runner.EVENTS_SHAPE)
                self.assertIs(whole, isinstance(answer, Answer))


if __name__ == "__main__":
    unittest.main()
