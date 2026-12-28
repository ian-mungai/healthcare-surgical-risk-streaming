"""The replay stack runner writes each observation to its own file, a run that stops before or at its image build removes only what it registered, and a read
that failed is never taken as "nothing there".

Failure modes covered here:

- The control run observes the topics before and after the replay and writes both to one file, which the replay's ``observe`` command refuses the second time.
- The in-image comparison reads the file of the first observation.
- A run that stops before the image build (low memory) removes an image that was never built, or a build that failed or passed its deadline leaves a tag that
  the run does not remove.
- A read of a volume file that failed reads as "no such file", so "no state saved", "no schedule saved" and "no result" pass.
- A listing of the inbox that failed, or that could not read a folder in it, reads as "the inbox is empty".
- A log of a service that cannot be read is searched as if it were whole, and a read log of the gate that is not there reads as "no payload read".
- A command that failed certified a check by what it printed: the wait for the restarted replay, the inspection of a planned stop, the readiness log, the
  running state, or the read of the state of the running replay, which was taken as "no state yet".
- A write of the encoding fixture or a freeze of a schedule that failed was not seen, and the checks after it ran.
- A Compose command that failed exited 1, which is the health command's own answer for an unhealthy stamp, so the stamp check passed.

The runner is untracked, so the tests run only where it is on disk. A stand-in ``Stack`` answers the commands; nothing starts.
"""

from __future__ import annotations

import ast
import concurrent.futures
import contextlib
import functools
import io
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.process import CompletedProcess, TimeoutExpired, run_command
from tests.e2e import run_record
from tests.fast import run_data, run_minimal, run_registry, run_save
from tests.fast.gate_stand_in import bare, through_the_gate
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_run_registry import inspect_reply

ROOT = Path(__file__).resolve().parents[2]
RUNNER = ROOT / "tests" / "e2e" / "stack_replay.py"
HOST_OUT = "/opt/replay/run/"
# The run of the creation-proof cases.
CREATOR = "0123abcd"


def done(code: int = 0, text: str = "") -> CompletedProcess[str]:
    return CompletedProcess(["docker"], code, text, "")


class StandInStack:
    """Answers ``replay`` the way the image does: ``observe --out`` refuses a file that is already there."""

    def __init__(self, run_dir: Path) -> None:
        self.run_dir = run_dir
        self.calls: list[tuple[str, ...]] = []

    def read_run_file(self, name: str) -> str:
        return (self.run_dir / name).read_text()

    def replay(self, command: str, record_name: str, *extra: str, timeout: float) -> CompletedProcess[str]:
        self.calls.append((command, *extra))
        if command == "observe":
            target = self.run_dir / Path(extra[extra.index("--out") + 1]).name
            if target.exists():
                return CompletedProcess(["replay"], 1, "", "refused: the output file exists")
            target.write_text(json.dumps({"messages": len(self.calls)}))
        return done()


def absent_engine(_program: str, words: list[str], **_options: Any) -> CompletedProcess[str]:
    """A Docker engine that holds nothing: an inspect reads the name absent, any other command answers 0 and prints nothing. The cleaner's own reads go to it,
    through the run's Docker step gate, so no case reaches a Docker engine of this computer."""
    return done(1) if words[1:2] == ["inspect"] else done(0)


@unittest.skipUnless(RUNNER.is_file(), "the temporary acceptance runner is not in this checkout")
class ObservationFiles(unittest.TestCase):
    def setUp(self) -> None:
        self.module: ModuleType = import_runner("stack_replay")
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.stack = StandInStack(Path(scratch.name))
        self.case = self.module.Case(self.stack, "control", {"run_id": "run_x"})

    def test_the_two_observations_of_one_case_are_both_written(self) -> None:
        before = self.case.observe("before")
        after = self.case.observe()
        self.assertNotEqual(before, after)

    def test_a_stage_that_is_observed_twice_is_blocked_before_the_command_runs(self) -> None:
        self.case.observe("before")
        calls = len(self.stack.calls)
        with self.assertRaises(self.module.Blocked):
            self.case.observe("before")
        self.assertEqual(calls, len(self.stack.calls))

    def test_a_later_step_reuses_the_text_that_the_one_read_returned(self) -> None:
        self.case.observe("before")
        text = self.case.observe()
        calls = len(self.stack.calls)
        self.assertEqual(text, self.case.observation())
        self.assertNotEqual(text, self.case.observation("before"))
        self.assertEqual(calls, len(self.stack.calls))

    def test_a_stage_that_was_never_read_has_no_text_to_reuse(self) -> None:
        with self.assertRaises(self.module.Blocked):
            self.case.observation()

    def test_the_comparison_in_the_image_reads_the_observation_after_the_replay(self) -> None:
        self.case.observe("before")
        self.case.observe()
        self.case.in_image_compare()
        arguments = self.stack.calls[-1]
        self.assertEqual("compare", arguments[0])
        self.assertEqual(f"{HOST_OUT}control_observed_after.json", arguments[arguments.index("--observed") + 1])

    def test_the_control_run_observes_before_and_after_and_names_each_once(self) -> None:
        tree = ast.parse(RUNNER.read_text())
        control = next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == "control_run")
        stages = [
            (call.args[0].value if call.args and isinstance(call.args[0], ast.Constant) else "after")
            for call in ast.walk(control)
            if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr == "observe" and isinstance(call.func.value, ast.Name)
        ]
        self.assertEqual(["after", "before"], sorted(stages))


@unittest.skipUnless(RUNNER.is_file(), "the temporary acceptance runner is not in this checkout")
class RunsThatStopBeforeTheBuild(unittest.TestCase):
    """``main`` against stand-ins that stop it before or at the image build: no Docker, Spark or network."""

    def run_main(
        self,
        *,
        free: int,
        build_code: int = 0,
        build_raises: BaseException | None = None,
        fetch_raises: BaseException | None = None,
        build_leaves: bool = False,
    ) -> tuple[dict[str, Any], list[list[str]], list[str], list[str]]:
        """The saved record, the commands, the image tags of the registry and the names that the cleaner asked the engine about."""
        module = import_runner("stack_replay")
        commands: list[list[str]] = []
        asked: list[str] = []

        # The image tags that the stand-in engine holds, each with the label of its build, and the removals that it took.
        held: dict[str, str] = {}
        self.held = held
        self.removed: list[list[str]] = []

        def command(name: str, arguments: list[str], **options: Any) -> CompletedProcess[str]:
            commands.append([name, *arguments])
            if arguments[:1] == ["info"]:
                return done(0, f"{free}\n")
            if arguments[:1] == ["build"]:
                launched()
                if build_leaves:
                    held[arguments[arguments.index("--tag") + 1]] = arguments[arguments.index("--label") + 1]
                if build_raises is not None:
                    raise build_raises
                return done(build_code)
            code, text = engine(arguments)
            return done(code, text)

        def engine(words: list[str]) -> tuple[int, str]:
            asked.append(words[-1])
            if words[1:2] == ["inspect"]:
                key, _, value = held.get(words[-1], "=").partition("=")
                return (0, inspect_reply(words, {key: value})) if words[-1] in held else (1, "")
            if words[:2] == ["image", "rm"]:
                self.removed.append(list(words))
                held.pop(words[-1], None)
            if words[:2] == ["image", "ls"]:
                return 0, "".join(f"{tag}\n" for tag in held if all(tag in word or "reference" not in word for word in words))
            return 0, ""

        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="replay_build_"))).resolve()
        reference = root / "reference.json"
        reference.write_text("{}")

        def fetch(*args: Any, **options: Any) -> dict[str, Path]:
            if fetch_raises is not None:
                raise fetch_raises
            return {"clinical_data.csv": reference}

        # The development data check admits the plan's cases: the stand-in table holds every case number as a development case.
        every_case = frozenset(range(1, 6389))
        self.reference = reference
        self.checked: list[Path] = []

        def pinned(table: Path) -> tuple[frozenset[int], frozenset[int]]:
            self.checked.append(table)
            return every_case, every_case

        with (
            mock.patch.object(run_data, "pinned_cases", pinned),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            # The run's Docker commands, its cleanup's reads and removals too, go through the run's Docker step gate (round 7) to this stand-in.
            mock.patch.object(module, "run_command", bare(command)),
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(module, "fill_landed_cache", fetch),
            mock.patch.object(module, "build_landed_copy", lambda *args, **options: (None, reference)),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            module.main(["--iteration"])
        (folder,) = (root / "runs").iterdir()
        images = [entry.name for entry in run_registry.Registry.load(folder / "registry.jsonl").entries("image")]
        return json.loads((folder / "record.json").read_text()), commands, images, asked

    def assert_clean(self, record: dict[str, Any], outcome: str) -> None:
        self.assertEqual((outcome, run_minimal.CLEAN), (record["outcome"], record["cleanup"]), record["observations"])

    def test_the_development_data_check_reads_a_copy_in_the_run_s_own_folder_never_the_cache(self) -> None:
        self.run_main(free=0)
        self.assertEqual([False], [table == self.reference for table in self.checked])

    def test_a_low_memory_stop_registers_and_removes_no_image(self) -> None:
        record, commands, images, _ = self.run_main(free=0)
        self.assert_clean(record, "blocked: a required step could not run")
        self.assertEqual(([], []), (images, [command for command in commands if "build" in command]))

    def test_a_build_that_passed_its_deadline_keeps_the_tag_that_it_may_have_left(self) -> None:
        """Owner decision B: the run removes no image tag, so the tag that a build past its deadline left stays and the cleanup is clean."""
        record, commands, images, asked = self.run_main(free=10**12, build_raises=TimeoutExpired("docker", 1200), build_leaves=True)
        self.assert_clean(record, "blocked: a required step could not run")
        self.assertEqual(1, len(images))
        self.assertEqual([], [command for command in self.removed if command[:2] == ["image", "rm"]])
        self.assertEqual(images, list(self.held))

    def test_a_build_past_its_deadline_that_left_no_tag_is_a_lost_launch_that_the_run_keeps_by_design(self) -> None:
        """Design M4: the tag was read free before the build. Owner decision B: no read of the tag settles a lost build, because the run keeps its tags, so the
        cleanup is clean and the registry names the tag."""
        record, _, images, asked = self.run_main(free=10**12, build_raises=TimeoutExpired("docker", 1200))
        self.assertEqual(("blocked: a required step could not run", 1), (record["outcome"], len(images)))
        self.assertEqual(run_minimal.CLEAN, record["cleanup"])
        self.assertNotIn(run_minimal.UNSETTLED_LAUNCH, [item["case"] for item in record["observations"]])
        self.assertIn(run_minimal.IMAGE_TAGS_KEPT_BY_DESIGN, [item["case"] for item in record["observations"]])
        self.assertIn(images[0], asked)

    def test_a_download_that_passed_its_deadline_before_the_build_registers_no_image(self) -> None:
        record, commands, images, _ = self.run_main(free=10**12, fetch_raises=TimeoutExpired("curl", 60))
        self.assert_clean(record, "blocked: a required step could not run")
        self.assertEqual(([], []), (images, [command for command in commands if "build" in command]))

    def test_an_unexpected_error_before_the_build_fails_and_registers_no_image(self) -> None:
        record, commands, images, _ = self.run_main(free=10**12, fetch_raises=RuntimeError("stand-in"))
        self.assert_clean(record, "fail")
        self.assertNotIn("stand-in", json.dumps(record["observations"]))
        self.assertEqual(([], []), (images, [command for command in commands if "build" in command]))

    def test_a_build_that_failed_registers_its_tag_and_is_followed_by_no_removal(self) -> None:
        record, commands, images, asked = self.run_main(free=10**12, build_code=1)
        self.assert_clean(record, "blocked: a required step could not run")
        self.assertEqual(1, len([command for command in commands if "build" in command]))
        self.assertEqual(1, len(images))
        self.assertIn(images[0], asked)

    def test_a_failed_build_that_left_its_tag_is_followed_by_no_removal(self) -> None:
        record, _, images, _ = self.run_main(free=10**12, build_code=1, build_leaves=True)
        self.assert_clean(record, "blocked: a required step could not run")
        self.assertNotIn(["image", "rm", images[0]], self.removed)
        self.assertIn(images[0], self.held)

    def test_the_build_tags_its_image_under_the_one_registered_name_and_the_run_keeps_it(self) -> None:
        """Design M4: the registry names the one tag that the build made, so the operator's prune command finds it; the run removes none."""
        _, commands, images, _ = self.run_main(free=10**12, build_code=1, build_leaves=True)
        (build,) = [command for command in commands if "build" in command]
        self.assertEqual((images, images), ([build[build.index("--tag") + 1]], list(self.held)))


@unittest.skipUnless(RUNNER.is_file(), "the temporary acceptance runner is not in this checkout")
class CreationProof(unittest.TestCase):
    """A container is stopped or removed only with a proof that the run made it: a listing right before its creation that showed no container of its name, and
    the cleaner's own read that it is there now. A case that stops its container does so only after the command that creates it answered with exit 0."""

    def setUp(self) -> None:
        private_tempdir(self)
        self.module: ModuleType = import_runner("stack_replay")
        # The stack writes its profiles file beside the run folder: that is a folder of the test's own, never the shared temporary root.
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="creation_"))) / "run"
        self.folder.mkdir()
        self.sent: list[tuple[str, ...]] = []
        self.listed = ""
        self.listing_code = 0
        self.failing: tuple[str, ...] = ()
        self.raising: BaseException | None = None
        self.failed_answer = done(1)
        # The cleaner's own reads go to a stand-in too, which holds nothing, so no case reaches a Docker engine of this computer.
        self.enterContext(mock.patch.object(self.module, "run_command", bare(absent_engine)))

    def docker(self, *words: str, **_: Any) -> CompletedProcess[str]:
        self.sent.append(words)
        # The launch reads each exact name by the shared rule (``run_registry.name_free``): Docker's missing-name answer, then the listing.
        if words[1:2] == ("inspect",):
            return CompletedProcess(["docker"], 1, "", "Error: No such object: synthetic\n")
        if words[0] == "ps" or words[1:2] == ("ls",):
            return done(self.listing_code, self.listed)
        launched()
        if self.failing and set(self.failing) <= set(words):
            if self.raising is not None:
                raise self.raising
            return self.failed_answer
        return done()

    def stack(self) -> Any:
        record = run_minimal.MinimalRecord(feature="stand-in", slug="stack_replay", rerun="none", sources=(RUNNER,))
        registry = run_registry.Registry(self.folder, CREATOR)
        stack = self.module.Stack(record, registry, "replay:test", self.folder, self.folder)
        # The stand-in takes the place of the stack's call of its Docker step gate (round 7), so its process start is the gate's.
        stack.docker = through_the_gate(self.docker)
        self.current = stack
        return stack

    def gate_engine(self, program: str, words: list[str], **options: Any) -> CompletedProcess[str]:
        """Round 8 (F3c): the engine that the gate's own planned stop and kill reach by the module's launcher. The owner read of a container of the stack
        shows the run's label; the stop or kill itself goes to ``docker``; anything else to the engine that holds nothing."""
        held = {entry.name: entry for entry in self.current.containers.values()}
        if words[:2] == ["container", "inspect"] and words[-1] in held:
            key, value = run_registry.labels_of(held[words[-1]])
            return done(0, inspect_reply(words, {key: value}))
        if words[:1] in (["stop"], ["kill"]):
            return self.docker(*words)
        return absent_engine(program, words, **options)

    def verbs(self) -> list[str]:
        """The verb of each command that was sent: the word after the Compose options, or the first word."""
        found = []
        for words in self.sent:
            found.append(words[words.index("-p") + 2] if words[0] == "compose" else words[0])
        return found

    def test_a_service_whose_container_could_not_be_created_is_never_stopped_or_killed(self) -> None:
        self.failing = ("-d", "serve")
        service = self.module.Service(self.stack(), {}, "stop")
        with self.assertRaises(self.module.Blocked) as raised:
            service.start()
        self.assertEqual(1, raised.exception.exit_code)
        self.assertEqual([], [verb for verb in self.verbs() if verb in ("stop", "kill")])

    def test_a_replay_that_could_not_be_started_is_never_killed(self) -> None:
        self.failing = ("up", "replay")

        def nothing(_: Any) -> None:
            return None

        def no_topics(_: Any) -> str:
            raise self.module.Blocked("the stand-in has no topics")

        stood = {"__init__": lambda *_: None, "record_name": "restart.json", "state_dir": "/s", "observe": no_topics}
        case = type("Stood", (), {**stood, "freeze": lambda _: done(), "build_manifest": nothing, "state": nothing})
        self.enterContext(mock.patch.object(self.module, "Case", case))
        self.enterContext(mock.patch.object(self.module, "KILL_DEADLINE_SECONDS", 0))
        with self.assertRaises(self.module.Blocked):
            stack = self.stack()
            self.module.restart_run(stack, stack.record, self.module.ITERATION)
        self.assertEqual([], [verb for verb in self.verbs() if verb in ("stop", "kill")])

    def test_a_name_that_is_there_before_its_creation_or_a_listing_that_fails_sends_no_creation(self) -> None:
        """Design M4 and lead answer (d): a one-off whose name a read does not show free is refused, not launched; the registry says so."""
        for case, code in (("there before", 0), ("listing fails", 1)):
            with self.subTest(case):
                self.setUp()
                stack = self.stack()
                self.listed, self.listing_code = (f"{stack.project}-run-1\n" if code == 0 else ""), code
                with self.assertRaises(self.module.Blocked):
                    stack.one_off("--rm", "-T", "replay", "health")
                self.assertEqual(["container", "ps"], self.verbs())
                (entry,) = stack.registry.entries("container")
                self.assertEqual((False, True), (stack.registry.cleared(entry), stack.registry.refused(entry)))

    def test_the_project_and_each_one_off_have_launch_unique_names_that_a_read_showed_free(self) -> None:
        """Reviewer case (design M4): the project name holds the run's token and a fresh suffix, and each one-off is launched only through the one launch
        path, after the reads of its exact name."""
        stack = self.stack()
        self.assertRegex(stack.project, rf"^int-fix7-replay-{CREATOR}-[0-9a-f]{{8}}$")
        stack.one_off("--rm", "-T", "replay", "health")
        (entry,) = stack.registry.entries("container")
        self.assertTrue(stack.registry.cleared(entry))
        self.assertEqual(["container", "ps", "run"], self.verbs())
        self.assertEqual(entry.name, self.sent[-1][self.sent[-1].index("--name") + 1])

    def test_a_one_off_that_a_stop_cuts_short_is_removed_by_its_exact_name(self) -> None:
        """Design M4: the name was read free before the launch, so whatever stands under it after a stop is the run's; the cleanup removes it by that name and
        counts it only when a later read shows it absent. Rule M4.2 (the launch ledger): the cut launch stays unsettled, and its name unresolved, because no
        read showed the name there after the stop."""
        self.failing, self.raising = ("run",), run_save.Stopped()
        stack = self.stack()
        with self.assertRaises(run_save.Stopped):
            stack.one_off("--rm", "-T", "replay", "run")
        (entry,) = stack.registry.entries("container")
        self.assertEqual((True, [entry]), (stack.registry.cleared(entry), stack.registry.unresolved()))
        self.assertEqual("run", self.verbs()[-1], "a command was sent after the stop")
        removed: list[list[str]] = []

        def engine(words: list[str], *_: float) -> tuple[int, str, str]:
            removed.extend([words] if words[0] == "rm" else [])
            return (1, "", "Error: No such container\n") if words[1:2] == ["inspect"] else (0, "", "")

        with mock.patch.object(self.module, "run_command", bare(lambda _program, words, **_options: CompletedProcess(["docker"], *engine(words)))):
            self.assertTrue(stack.cleaner().remove(entry))
        self.assertEqual([["rm", "--force", "--volumes", entry.name]], removed)
        self.assertEqual([entry], stack.registry.unresolved())

    def test_a_launch_verb_never_goes_through_the_plain_compose_command(self) -> None:
        stack = self.stack()
        for verb in ("up", "run", "create"):
            with self.subTest(verb), self.assertRaises(ValueError):
                stack.compose(verb, "replay")
        self.assertEqual([], self.sent)

    def test_two_one_offs_named_at_once_from_two_threads_get_two_names(self) -> None:
        """The case of two records under one run ID sends two submits on two threads through one stack."""
        together = threading.Barrier(2)

        def held(stack: Any, value: int) -> None:
            stack.count = value
            # Each thread is let past its count at once, when nothing keeps the second out; the wait of a lone thread ends by itself.
            with contextlib.suppress(threading.BrokenBarrierError):
                together.wait(timeout=1)

        stack = self.stack()
        counting = type("Counting", (type(stack),), {"one_offs": property(lambda found: found.count, held)})
        stack.count, stack.__class__ = 0, counting
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            names = sorted(pool.map(lambda _: stack.one_off_name("run"), range(2)))
        self.assertEqual([f"{stack.project}-run-1", f"{stack.project}-run-2"], names)

    def test_every_service_of_up_is_listed_before_the_command_that_creates_it(self) -> None:
        stack = self.stack()
        stack.register_project()
        stack.up("--detach", "--wait", "--wait-timeout", "400", "kafka", "registry")
        # Design M4: each registered name of the project (both containers, both volumes and the network) is read free before the ``up``, and nothing after it.
        self.assertEqual(["container", "ps"] * 2 + ["volume", "volume"] * 2 + ["network", "network", "up"], self.verbs())
        self.assertTrue(all(stack.registry.cleared(entry) for entry in stack.registry.entries()))

    def test_a_start_whose_up_did_not_exit_0_sends_no_topic_command_and_runs_no_case(self) -> None:
        self.failing = ("up",)
        stack = self.stack()
        ruled: list[str] = []
        registry = mock.patch.object(self.module, "RegistryClient", lambda *_: SimpleNamespace(set_global_rule=ruled.append))
        with registry, self.assertRaises(self.module.Blocked) as raised:
            stack.start()
        self.assertEqual(1, raised.exception.exit_code)
        after = self.verbs()[self.verbs().index("up") + 1 :]
        self.assertEqual([], [verb for verb in after if verb not in ("container", "volume", "network", "ps")], "a command followed the failed up")
        self.assertEqual([], ruled)

    def test_a_command_of_a_case_that_did_not_exit_0_blocks_the_run_before_the_case_goes_on(self) -> None:
        """A write, a removal, a stop or a kill that failed leaves the stack other than the case says, so what the case reads next proves nothing."""
        health = "rm -f /opt/replay/state/health.json"
        cases: dict[str, tuple[tuple[str, ...], Any]] = {
            "a file written to a volume": (("sh",), lambda stack, _: stack.write_volume_file("/opt/replay/state/a/b.json", "{}")),
            "the removal of a queued request": (("sh",), lambda _, service: service.discard_queued("replay_0123abcd")),
            "the removal of the old health file": ((health,), lambda _, service: service.start()),
            "a planned stop": (("stop",), lambda _, service: service.planned_stop()),
            "the log of a planned stop": (("logs",), lambda _, service: service.planned_stop()),
            "the inspection of a planned stop": (("{{.State.ExitCode}}",), lambda _, service: service.planned_stop()),
            "a kill of a service": (("kill",), lambda _, service: service.kill()),
        }
        for case, (failing, act) in cases.items():
            with self.subTest(case):
                self.setUp()
                self.failing = failing
                stack = self.stack()
                self.enterContext(mock.patch.object(self.module, "run_command", bare(self.gate_engine)))
                service = self.module.Service(stack, {}, "stop")
                # A started service's launch-unique name (rule M4.1(c)): each start takes a fresh one.
                service.name = run_registry.launch_name(stack.registry, "replay_serve_stop")
                # Round 8 (F3c): the name is read free as its launch reads it, so the gate's planned stop and kill take it as the run's own.
                stack.registry.clear(stack.container_entry(service.name))
                with self.assertRaises(self.module.Blocked) as raised:
                    act(stack, service)
                self.assertEqual(1, raised.exception.exit_code)
                self.assertTrue(set(failing) <= set(self.sent[-1]), "nothing is sent after the command that failed")

    def test_a_service_whose_kill_did_not_exit_0_is_not_counted_as_killed(self) -> None:
        """A service that was not killed still holds its start count at 1, which is what the case expects of a killed one."""
        (self.folder / "manifest_reference.json").write_text("{}")
        self.failing = ("kill",)
        self.enterContext(mock.patch.object(self.module, "SERVICE_DEADLINE_SECONDS", 0))
        stack = self.stack()
        self.enterContext(mock.patch.object(self.module, "run_command", bare(self.gate_engine)))
        service = self.module.Service(stack, {}, "stop")
        with self.assertRaises(self.module.Blocked) as raised:
            self.module.killed_service_case(stack, stack.record, service, "replay_0123abcd")
        self.assertEqual((1, "kill"), (raised.exception.exit_code, self.verbs()[-1]))
        self.assertEqual([], stack.record.observations)

    def test_a_replay_whose_kill_did_not_exit_0_is_no_restart_case(self) -> None:
        self.failing = ("kill",)

        def nothing(_: Any) -> None:
            return None

        def past_the_kill(*_: Any) -> None:
            raise self.module.Blocked("the stand-in case went on past the kill")

        stood = {"__init__": lambda *_: None, "record_name": "restart.json", "state_dir": "/s", "observe": past_the_kill}
        case = type("Stood", (), {**stood, "freeze": lambda _: done(), "build_manifest": nothing, "state": nothing})
        self.enterContext(mock.patch.object(self.module, "Case", case))
        self.enterContext(mock.patch.object(self.module, "KILL_DEADLINE_SECONDS", 0))
        stack = self.stack()
        with self.assertRaises(self.module.Blocked) as raised:
            self.module.restart_run(stack, stack.record, self.module.ITERATION)
        self.assertEqual((1, "kill"), (raised.exception.exit_code, self.verbs()[-1]))
        self.assertEqual([], [item for item in stack.record.observations if item.case == "killed in the middle of a case"])

    def replay_that_ended(self) -> type:
        """A stand-in case of a restart whose state is finished and whose comparison holds."""
        state = SimpleNamespace(finished=True, positions={})
        report = SimpleNamespace(ok=True, duplicate_count=1, conflicting_duplicates=())
        stood = {
            "__init__": lambda *_: None,
            "record_name": "restart.json",
            "state_dir": "/s",
            "freeze": lambda _: done(),
            "build_manifest": lambda _: None,
            "observe": lambda _: "",
            "state": lambda _: state,
            "report": lambda *_: report,
        }
        return type("Ended", (), stood)

    def test_a_wait_for_the_restarted_replay_that_did_not_exit_0_certifies_nothing_after_the_restart(self) -> None:
        self.failing, self.failed_answer = ("wait",), done(125, "0\n")
        self.enterContext(mock.patch.object(self.module, "Case", self.replay_that_ended()))
        self.enterContext(mock.patch.object(self.module, "KILL_DEADLINE_SECONDS", 0))
        stack = self.stack()
        with self.assertRaises(self.module.Blocked) as raised:
            self.module.restart_run(stack, stack.record, self.module.ITERATION)
        self.assertEqual((125, "wait"), (raised.exception.exit_code, self.verbs()[-1]))
        self.assertEqual(["killed in the middle of a case"], [item.step for item in stack.record.observations])

    def test_a_read_of_a_service_that_did_not_exit_0_is_no_answer_whatever_it_printed(self) -> None:
        marker = '"event": "replay_start"'
        cases: dict[str, tuple[tuple[str, ...], Any]] = {
            "the readiness log": (("logs",), lambda service: service.wait_for_log(marker)),
            "the running state": (("inspect", "{{.State.Running}}"), lambda service: service.running()),
        }
        for case, (failing, act) in cases.items():
            with self.subTest(case):
                self.setUp()
                self.failing, self.failed_answer = failing, done(125, f"true\n{marker}\n")
                self.enterContext(mock.patch.object(self.module, "SERVICE_DEADLINE_SECONDS", 1))
                service = self.module.Service(self.stack(), {}, "stop")
                with self.assertRaises(self.module.Blocked) as raised:
                    act(service)
                self.assertEqual(125, raised.exception.exit_code)

    def test_an_encoding_fixture_that_could_not_be_written_stops_the_cases_before_its_check(self) -> None:
        (self.folder / "manifest_reference.json").write_text("{}")
        stack = self.stack()
        stand_in = self.docker

        def docker(*words: str, **options: Any) -> CompletedProcess[str]:
            answered = stand_in(*words, **options)
            return done(1) if any("printf" in word for word in words) else answered

        stack.docker = through_the_gate(docker)
        one_at_a_time = functools.partial(concurrent.futures.ThreadPoolExecutor, 1)
        self.enterContext(mock.patch.object(self.module.concurrent.futures, "ThreadPoolExecutor", lambda **_: one_at_a_time()))
        with self.assertRaises(self.module.Blocked) as raised:
            self.module.service_submit_cases(stack, stack.record, self.module.ITERATION)
        self.assertEqual(1, raised.exception.exit_code)
        self.assertTrue(any("printf" in word for word in self.sent[-1]), "nothing is sent after the write that failed")
        self.assertNotIn("a manifest reference that is not valid UTF-8", [item.step for item in stack.record.observations])

    def serve_cases(self, stamp_answer: Any) -> tuple[Any, list[list[str]]]:
        """The serve cases with every command answered by a stand-in; ``stamp_answer`` answers the health command of the stamp of its name. Gives the stack and
        the whole Docker command of each of those health commands, as the runner sent it."""
        (self.folder / "manifest_reference.json").write_text("{}")
        stack = self.stack()
        stand_in = self.docker
        scripts: list[list[str]] = []

        def docker(*words: str, **options: Any) -> CompletedProcess[str]:
            answered = stand_in(*words, **options)
            sent = " ".join(words)
            found = re.search(r"/stamp_([a-z]+)", sent)
            if found is None or "cat >" in sent:
                return answered
            scripts.append(list(words))
            stamped: CompletedProcess[str] = stamp_answer(found[1])
            return stamped

        stack.docker = through_the_gate(docker)
        self.enterContext(mock.patch.object(self.module, "SERVICE_DEADLINE_SECONDS", 0))
        return stack, scripts

    def test_a_health_command_that_compose_could_not_run_is_no_unhealthy_stamp(self) -> None:
        stack, _ = self.serve_cases(lambda label: done(0, "health_answer=0\n") if label == "fresh" else done(1))
        with self.assertRaises(self.module.Blocked) as raised:
            self.module.service_serve_cases(stack, stack.record, self.module.ITERATION)
        self.assertEqual(1, raised.exception.exit_code)
        self.assertNotIn("future, old and not-a-number stamps", [item.step for item in stack.record.observations])

    def test_the_stamp_check_reads_the_health_commands_own_answer_from_a_command_that_exited_0(self) -> None:
        stack, scripts = self.serve_cases(lambda label: done(0, f"health_answer={0 if label == 'fresh' else 1}\n"))
        self.module.service_serve_cases(stack, stack.record, self.module.ITERATION)
        (found,) = [item for item in stack.record.observations if item.step == "future, old and not-a-number stamps"]
        self.assertTrue(found.passed)

    def test_a_health_command_that_could_not_start_or_crashed_gives_no_answer(self) -> None:
        # The command that the runner sent at the Compose call runs here, in place of the container, with a stand-in replay package: an import that fails
        # or a health command that raises exits 1 as an unhealthy stamp does, so it must print no answer.
        stack, sent = self.serve_cases(lambda label: done(0, f"health_answer={0 if label == 'fresh' else 1}\n"))
        self.module.service_serve_cases(stack, stack.record, self.module.ITERATION)
        words = next(command for command in sent if "/stamp_future" in " ".join(command))
        entrypoint = words[words.index("--entrypoint") + 1]
        arguments = words[words.index("replay", words.index("--entrypoint")) + 1 :]
        found = re.search(r"(/[^\s'\"]*/stamp_future)", " ".join(arguments))
        if found is None:
            self.fail("the health command names no state folder")
        state = found[1]
        stub = self.folder / "stub"
        stub.mkdir()
        (stub / "python").write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
        (stub / "python").chmod(0o755)
        path = f"{stub}:/usr/bin:/bin"
        program = shutil.which(entrypoint, path=path)
        self.assertIsNotNone(program)
        bodies = {
            "raised": ("def main(argv):\n    raise RuntimeError('the health file cannot be read')\n", None),
            "no import": ("raise ImportError('no module')\n", None),
            "answered": (f"def main(argv):\n    assert argv == ['health', '--state', {state!r}]\n    return 1\n", "health_answer=1\n"),
        }
        for case, (body, answer) in bodies.items():
            with self.subTest(case):
                folder = self.folder / case.replace(" ", "_")
                (folder / "replay" / "service").mkdir(parents=True)
                for package in ("replay", "replay/service"):
                    (folder / package / "__init__.py").write_text("")
                (folder / "replay" / "service" / "__main__.py").write_text(body)
                ran = run_command(str(program), arguments, cwd=folder, env={"PATH": path, "PYTHONPATH": str(folder)}, timeout=60)
                if answer is None:
                    self.assertEqual("", ran.stdout.strip())
                else:
                    self.assertEqual((0, answer), (ran.returncode, ran.stdout))

    def test_a_stamp_command_that_printed_no_one_exit_code_blocks_the_run(self) -> None:
        for printed in ("", "health_answer=\n", "health_answer=1\nhealth_answer=1\n", "1\n", "health_exit=1\n"):
            with self.subTest(printed=printed):
                self.setUp()
                stack, _ = self.serve_cases(lambda _, text=printed: done(0, text))
                with self.assertRaises(self.module.Blocked):
                    self.module.service_serve_cases(stack, stack.record, self.module.ITERATION)

    def test_a_schedule_that_could_not_be_frozen_stops_each_case_that_plays_it(self) -> None:
        host = import_runner("stream_host")

        def went_on(*_: Any) -> None:
            raise AssertionError("the case went on past the freeze that failed")

        stood = {"__init__": lambda self, stack, name, document: None, "freeze": lambda _: done(1), "build_manifest": went_on, "document": {}}
        case = type("Unfrozen", (), stood)
        restart = SimpleNamespace(
            document=self.module.run_record("replay_0123abcd", (908,), 60, stagger=0, checkpoint=1),
        )
        stack = self.stack()
        hosted = SimpleNamespace(
            token=CREATOR, ok=stack.ok, record=stack.record, new_input_topic=lambda _: "topic", new_output_topic=lambda _: "ready",
            declare_reference=lambda _: None,
        )  # fmt: skip
        cases: dict[str, tuple[ModuleType, Any]] = {
            "the restart of the replay": (self.module, lambda: self.module.restart_run(stack, stack.record, self.module.ITERATION)),
            "the skipped first occurrence": (self.module, lambda: self.module.skipped_first_occurrence(stack, stack.record, restart, True)),
            "the replay that sends again on the host": (host, lambda: host.replay_resent_host(hosted, stack.record, self.module.ITERATION, {})),
            "ten rooms on the host": (host, lambda: host.ten_rooms(hosted, stack.record, {}, {})),
        }
        for name, (module, act) in cases.items():
            with self.subTest(name), mock.patch.object(module, "Case", case):
                with self.assertRaises(module.Blocked) as raised:
                    act()
                self.assertEqual(1, raised.exception.exit_code)

    def test_the_cleaners_of_the_three_runners_remove_no_container_without_a_proof(self) -> None:
        features, host = import_runner("stream_features"), import_runner("stream_host")
        stack = self.stack()
        entry = stack.container_entry(f"{stack.project}-run-1")
        removals: list[list[str]] = []

        def engine(words: list[str]) -> tuple[int, str]:
            removals.extend([words] if words[0] in ("rm", "stop") else [])
            return 0, inspect_reply(words, {run_registry.COMPOSE_LABEL: stack.project}) if words[1:2] == ["inspect"] else ""

        # Each cleaner reads and removes through the run's Docker step gate (round 7): the local ones by their runner's launcher, the host's by its own.
        local = bare(lambda _program, words, **_options: done(*engine(words)))
        patched = (mock.patch.object(self.module, "run_command", local), mock.patch.object(features, "run_command", local))
        with patched[0], patched[1], mock.patch.object(host, "host_docker", lambda *_: engine):
            cleaners = (stack.cleaner(), features.cleaner_of(stack.registry), host.host_cleaner(stack.registry, None))
            self.assertEqual([False] * 6, [answer for cleaner in cleaners for answer in (cleaner.stop(entry), cleaner.remove(entry))])
        self.assertEqual([], removals)


@unittest.skipUnless(RUNNER.is_file(), "the temporary acceptance runner is not in this checkout")
class FailedReads(unittest.TestCase):
    """The command that the runner sends into the replay container runs here on this computer, against a temporary folder: no Docker."""

    def setUp(self) -> None:
        private_tempdir(self)
        self.module: ModuleType = import_runner("stack_replay")
        self.folder = (Path(self.enterContext(tempfile.TemporaryDirectory(prefix="failed_reads_"))) / "run").resolve()
        self.folder.mkdir()
        self.enterContext(mock.patch.object(self.module, "run_command", bare(absent_engine)))
        record = run_minimal.MinimalRecord(feature="stand-in", slug="stack_replay", rerun="none", sources=(RUNNER,))
        self.stack = self.module.Stack(record, run_registry.Registry(self.folder, CREATOR), "replay:test", self.folder, self.folder)
        # The exit code with which Compose itself fails, before any command runs in a container.
        self.compose_fails: int | None = None
        self.stack.docker = self.docker

    def docker(self, *words: str, **_: Any) -> CompletedProcess[str]:
        if words[:2] == ("container", "inspect"):
            return CompletedProcess(["docker"], 1, "", "Error: No such container: synthetic\n")
        if words[0] == "ps":
            return done()
        if self.compose_fails is not None:
            return done(self.compose_fails, '{"a": 1}\n')
        if "exec" in words:
            program, arguments = words[words.index("exec") + 3], list(words[words.index("exec") + 4 :])
        else:
            start = words.index("--entrypoint")
            program, arguments = words[start + 1], list(words[start + 3 :])
        return run_command(sys.executable if program == "python" else program, arguments, timeout=60)

    def case(self) -> Any:
        case = self.module.Case(self.stack, "gate", {"run_id": "replay_0123abcd"})
        case.state_dir = str(self.folder / "state")
        return case

    def service(self) -> Any:
        service = self.module.Service(self.stack, {}, "stop")
        service.inbox = str(self.folder / "inbox")
        return service

    def deny(self, path: Path) -> None:
        if os.geteuid() == 0:
            self.skipTest("the superuser reads a folder or a file whatever its mode says")
        mode = path.stat().st_mode
        path.chmod(0)
        self.addCleanup(path.chmod, mode)

    def assert_blocked(self, read: Any, exit_code: int) -> None:
        with self.assertRaises(self.module.Blocked) as raised:
            read()
        self.assertEqual(exit_code, raised.exception.exit_code)
        self.assertNotIn(str(self.folder), str(raised.exception))

    def test_a_file_that_is_there_is_read_as_it_is_and_one_that_is_not_there_is_absent(self) -> None:
        (self.folder / "held.json").write_bytes(b'{"a": 1}\n')
        self.assertEqual('{"a": 1}\n', self.stack.volume_file(str(self.folder / "held.json")))
        for missing in (self.folder / "none.json", self.folder / "no_folder" / "none.json"):
            self.assertIsNone(self.stack.volume_file(str(missing)))

    def test_a_read_that_fails_for_another_reason_than_a_missing_file_blocks_the_run(self) -> None:
        (self.folder / "a_folder").mkdir()
        (self.folder / "closed.json").write_text("{}")
        for label, name in (("a folder in the place of the file", "a_folder"), ("a file under a file", "closed.json/under")):
            with self.subTest(label):
                self.assert_blocked(functools.partial(self.stack.volume_file, str(self.folder / name)), 1)
        self.deny(self.folder / "closed.json")
        self.assert_blocked(lambda: self.stack.volume_file(str(self.folder / "closed.json")), 1)

    def test_a_command_that_compose_could_not_run_is_no_answer_of_a_read_or_a_listing(self) -> None:
        (self.folder / "inbox").mkdir()
        for code in (1, 2, 125, 127, 137):
            with self.subTest(code=code):
                self.compose_fails = code
                self.assert_blocked(lambda: self.stack.volume_file(str(self.folder / "none.json")), code)
                self.assert_blocked(self.service().listing, code)

    def test_a_read_of_the_running_replay_is_absent_only_when_the_file_is_not_there(self) -> None:
        (self.folder / "held.json").write_text('{"a": 1}\n')
        self.assertEqual('{"a": 1}\n', self.stack.running_file(str(self.folder / "held.json")))
        self.assertIsNone(self.stack.running_file(str(self.folder / "none.json")))
        (self.folder / "a_folder").mkdir()
        self.assert_blocked(lambda: self.stack.running_file(str(self.folder / "a_folder")), 1)
        for code in (1, 2, 125, 127, 137):
            with self.subTest(code=code):
                self.compose_fails = code
                self.assert_blocked(lambda: self.stack.running_file(str(self.folder / "held.json")), code)

    def test_an_empty_schedule_or_state_file_is_not_an_absent_one(self) -> None:
        (self.folder / "state").mkdir()
        case = self.case()
        self.assertEqual((None, None), (case.schedule(), case.state()))
        for name in ("schedule.json", "state.json"):
            (self.folder / "state" / name).write_text("")
        with self.assertRaises(ValueError):
            case.schedule()
        with self.assertRaisesRegex(self.module.Blocked, "closed form"):
            case.state()

    def test_a_missing_inbox_lists_nothing_and_a_listing_holds_each_regular_file_once(self) -> None:
        self.assertEqual([], self.service().listing())
        inbox = self.folder / "inbox"
        inbox.mkdir()
        self.assertEqual([], self.service().listing())
        (inbox / "done").mkdir()
        (inbox / "empty_folder").mkdir()
        for name in ("b.json", "a.json", ".hidden", "done/c.json"):
            (inbox / name).write_text("{}")
        (inbox / "link.json").symlink_to(inbox / "a.json")
        (inbox / "linked_folder").symlink_to(inbox / "done")
        self.assertEqual(["./.hidden", "./a.json", "./b.json", "./done/c.json"], self.service().listing())

    def test_a_listing_that_cannot_read_the_inbox_or_a_folder_in_it_blocks_the_run(self) -> None:
        inbox = self.folder / "inbox"
        inbox.write_text("a file where the inbox should be")
        self.assert_blocked(self.service().listing, 1)
        inbox.unlink()
        (inbox / "done").mkdir(parents=True)
        (inbox / "a.json").write_text("{}")
        self.deny(inbox / "done")
        self.assert_blocked(self.service().listing, 1)

    def test_a_read_log_that_is_not_there_or_cannot_be_read_is_no_proof_that_nothing_was_read(self) -> None:
        (self.folder / "manifest_only_reads.log").write_text("manifests/run.json v0001\n")
        self.assertEqual([], self.module.landing_reads(self.stack, "manifest_only_reads.log"))
        (self.folder / "a_folder_reads.log").mkdir()
        for name in ("none_reads.log", "a_folder_reads.log"):
            with self.subTest(name), self.assertRaisesRegex(self.module.Blocked, "read log"):
                self.module.landing_reads(self.stack, name)


if __name__ == "__main__":
    unittest.main()
