"""The record load runner in the minimal form: it removes only what its run registry proves it made, and its record holds fixed text, flags and exit codes.

Failure modes covered here:

- A container, network or volume is made before the registry holds it, or its name or label lacks the run's token.
- A launch name that a read did not show free is launched, and the run then takes a resource of another launch for its own (design M4: each name is
  launch-unique, and read free right before its launch).
- The cleanup removes a container, network or volume whose name the run did not register and read free; a create that failed after it made its resource
  leaves it.
- A start that fails after the container was made (the port is taken) leaves the container.
- A removal that fails is read back as clean, or the run passes.
- A stop leaves the run's Spark slot container, or the cleanup removes a slot container of another owner.
- A stalled script runs again while its earlier container is not proven gone.
- A branch of another writer is moved, and the record passes because the assertion only checks that a branch of that name exists.
- A tag of the branch's name at the recorded hash passes the check that the branch was kept (the kind of the reference was not compared).
- A hash or a value that a service replied reaches the record.

The runner is untracked, so the tests run only where it is on disk. Docker and the Spark slot are stand-ins; nothing starts.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import io
import json
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from subprocess import CompletedProcess
from types import MappingProxyType, ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.process import TimeoutExpired
from scripts.stack.spark_slot import OWNER_LABEL, SLOT_NAME
from tests.e2e import run_record
from tests.fast import data_cache, run_data, run_minimal, run_registry
from tests.fast.launch_stand_in import guarded, launched
from tests.fast.runner_import import import_runner
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_pilot_runners import old_removals
from tests.fast.test_run_registry import Engine

ROOT = Path(__file__).resolve().parents[2]
RUNNER = ROOT / "tests" / "e2e" / "record_load.py"
RUN = "0a1b2c3d"
LABEL = f"{run_registry.RUN_LABEL}={RUN}"
SLOT_ID = "ab" * 32
# A value that stands for a hash that a service replied, built while the test runs so that no constant of a source holds it.
REPLIED = "".join(("ab", "12")) * 16


def classes() -> Any:
    """The line of the output class that the runner needs in ``run_data``; a line that the table holds already wins."""
    table = {"record_load_spark": run_data.Policy(run_data.DEVELOPMENT, scanned=False)} | dict(run_data.CLASSES)
    return mock.patch.multiple(run_data, CLASSES=MappingProxyType(table), NO_CASE_TABLES=run_data.NO_CASE_TABLES | {"record_load_spark"})


def is_create(kind: str, words: list[str]) -> bool:
    return words[:2] == [kind, "create"]


class Slot:
    """The one container of the Spark slot's name, as ``spark_slot`` reads and removes it."""

    def __init__(self) -> None:
        self.owner: str | None = None
        self.commands: list[list[str]] = []

    def __call__(self, arguments: Any, timeout: float) -> CompletedProcess[str]:
        words = list(arguments)
        self.commands.append(words)
        out = ""
        if words[:2] == ["container", "ls"] and self.owner is not None:
            out = f"{SLOT_ID}|created|{self.owner}\n"
        if words[:2] == ["container", "rm"]:
            self.owner = None
        return CompletedProcess(words, 0, out, "")


class MainCase(unittest.TestCase):
    def setUp(self) -> None:
        private_tempdir(self)
        self.module: Any = import_runner("record_load")
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="record_runner_"))).resolve()
        (self.root / "compose").symlink_to(ROOT / "compose")
        self.engine = Engine()
        self.slot = Slot()
        self.created: list[list[str]] = []
        self.unregistered: list[str] = []
        self.failing: Callable[[list[str]], bool] = lambda words: False
        self.made_although_failed = False
        self.cases: Callable[..., None] = self.passing_cases
        for patcher in (
            classes(),
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
            mock.patch.object(run_record, "ROOT", self.root),
            mock.patch.object(data_cache, "temporary_root", lambda: self.root),
            mock.patch.object(self.module, "ROOT", self.root),
            mock.patch.object(self.module, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(self.module, "image", return_value="nessie:test"),
            mock.patch.object(self.module, "wait_until_ready", return_value=None),
            mock.patch.object(self.module, "run_cases", side_effect=lambda *given: self.cases(*given)),
            mock.patch.object(self.module, "run_command", self.command),
            mock.patch.object(run_registry, "local_docker", lambda _: self.engine),
            mock.patch.object(self.module.spark_slot, "local_docker", lambda env=None: self.slot),
            guarded(),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def passing_cases(self, record: Any, resources: Any, folder: Path, scale: str) -> None:
        record.check("rows", "control", "main did not move", True)

    def registered(self) -> set[str]:
        (path,) = (self.root / "runs").glob("*/registry.jsonl")
        return {line["name"] for line in run_registry.read_lines(path) if line["event"] == "add"}

    def engine_read(self, program: str, words: list[str]) -> CompletedProcess[str] | None:
        """A read of the engine (the name read before a one-off), answered from the engine; any other command is None."""
        if words[:1] != ["ps"] and "inspect" not in words[:2]:
            return None
        code, out = self.engine(words)
        return CompletedProcess([program, *words], code, out, "")

    def command(self, program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
        """The runner's own Docker commands: each create is noted, and leaves its resource on the engine unless it fails."""
        launched()
        words = list(arguments)
        if read := self.engine_read(program, words):
            return read
        failed = self.failing(words)
        kind, name = "", ""
        if words[:2] in (["network", "create"], ["volume", "create"]):
            kind, name = words[0], words[-1]
        elif words[:1] == ["run"]:
            kind, name = "container", words[words.index("--name") + 1]
        if kind:
            self.created.append(words)
            if name not in self.registered():
                self.unregistered.append(name)
            if not failed or self.made_although_failed:
                self.engine.add(kind, name, LABEL)
        if words[:1] == ["create"]:
            self.created.append(words)
            self.slot.owner = next(word for word in words if word.startswith(f"{OWNER_LABEL}=")).partition("=")[2]
        return CompletedProcess([program, *words], 1 if failed else 0, "", "")

    def run_main(self) -> tuple[int, dict[str, Any]]:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            code = self.module.main(["--scale", "small"])
        (path,) = (self.root / "runs").glob("*/record.json")
        document: dict[str, Any] = json.loads(path.read_text())
        return code, document

    @staticmethod
    def failed(document: dict[str, Any]) -> list[str]:
        return [item["case"] for item in document["observations"] if not item["passed"]]


@unittest.skipUnless(RUNNER.is_file(), "the temporary acceptance runner is not in this checkout")
class Cleanup(MainCase):
    def test_control_each_resource_is_registered_token_named_and_labelled_before_its_create_and_is_removed(self) -> None:
        code, record = self.run_main()
        self.assertEqual((0, "pass", []), (code, record["outcome"], self.failed(record)))
        self.assertEqual(run_minimal.CLEAN, record["cleanup"])
        self.assertEqual([], self.unregistered)
        names = [words[words.index("--name") + 1] if words[0] == "run" else words[-1] for words in self.created]
        self.assertEqual(5, len(names), "two networks, two volumes and Nessie")
        for words, name in zip(self.created, names, strict=True):
            self.assertIn(RUN, name)
            self.assertIn(LABEL, words)
        self.assertEqual(sorted(names), sorted(self.engine.removed()))
        self.assertEqual({}, self.engine.held)
        self.assertEqual([], list(self.root.glob(f"record_load_spark_{RUN}")), "the scratch folder is gone")

    def test_the_spark_containers_run_on_the_internal_network_only_with_the_run_label(self) -> None:
        resources = self.module.Resources(SimpleNamespace(token=RUN))
        host = self.module.SparkHost(self.root, resources)
        options = host.options()
        self.assertEqual([resources.internal_network], [options[index + 1] for index, word in enumerate(options) if word == "--network"])
        self.assertEqual("never", options[options.index("--pull") + 1])
        self.assertIn(LABEL, options)

    def test_a_launch_name_that_is_taken_refuses_its_launch_and_every_later_one_and_removes_nothing(self) -> None:
        """Design M4: each name is read free right before its launch; a taken one launches nothing under it or after it, and the cleanup never removes it.
        Lead answer (d): the launch is marked refused, the read-back does not count its name as left, and the record says "refused, not launched"."""
        taken = f"{self.module.PROJECT}-host-{RUN}-0badc0de"
        self.engine.add("network", taken, "other=owner")
        with mock.patch.object(run_registry, "launch_name", lambda _run, stem: f"{stem}-{RUN}-0badc0de"):
            code, record = self.run_main()
        self.assertEqual((1, "fail", run_minimal.CLEAN), (code, record["outcome"], record["cleanup"]))
        self.assertEqual(([], []), (self.created, self.engine.removed()))
        self.assertIn(("network", taken), self.engine.held)
        self.assertIn('"refused, not launched": true', json.dumps(record["observations"]))

    def test_a_create_that_fails_after_making_its_resource_has_it_removed_by_its_exact_name_and_nothing_after_it_is_made(self) -> None:
        """Design M4: the name was read free right before the create, so what stands under it afterwards is the run's; the one cleanup removes it by name."""
        for kind in ("network", "volume"):
            with self.subTest(kind):
                self.setUp()
                self.failing = functools.partial(is_create, kind)
                self.made_although_failed = True
                code, record = self.run_main()
                self.assertEqual((1, "fail"), (code, record["outcome"]))
                failed_name = next(words[-1] for words in self.created if words[:2] == [kind, "create"])
                self.assertIn(failed_name, self.engine.removed())
                self.assertEqual([], [words for words in self.created if words[0] == "run"])
                self.assertEqual(({}, run_minimal.CLEAN), (self.engine.held, record["cleanup"]))

    def test_a_start_that_fails_after_the_container_was_made_removes_that_container_by_its_label(self) -> None:
        self.failing = lambda words: words[0] == "run"
        self.made_although_failed = True
        code, record = self.run_main()
        self.assertEqual((1, "fail"), (code, record["outcome"]))
        self.assertEqual({}, self.engine.held)
        self.assertEqual(run_minimal.CLEAN, record["cleanup"])

    def test_a_start_whose_program_never_started_has_its_name_read_back_absent(self) -> None:
        """Design M4: the read-back reads each registered name once; a start that never ran leaves nothing under its name, and the read-back is clean."""
        seen: list[str] = []

        def command(program: str, arguments: list[str], **options: Any) -> CompletedProcess[str]:
            if arguments[0] == "run":
                seen.append(arguments[arguments.index("--name") + 1])
                raise FileNotFoundError("docker")
            return self.command(program, arguments, **options)

        with mock.patch.object(self.module, "run_command", command):
            code, record = self.run_main()
        self.assertEqual((1, "fail", run_minimal.CLEAN), (code, record["outcome"], record["cleanup"]))
        self.assertEqual(({}, 1), (self.engine.held, len(seen)))

    def test_the_record_s_folder_holds_no_copy_of_the_script_whose_text_names_fixture_counts_and_a_case_number(self) -> None:
        self.run_main()
        (folder,) = [path.parent for path in (self.root / "runs").glob("*/record.json")]
        self.assertEqual(["journal.jsonl", "log.txt", "record.json", "registry.jsonl", "retention.json"], sorted(path.name for path in folder.iterdir()))

    def test_a_removal_that_fails_is_not_read_back_as_clean(self) -> None:
        self.engine.removal_code = 1
        code, record = self.run_main()
        self.assertEqual((1, "fail", run_minimal.LEFT), (code, record["outcome"], record["cleanup"]))
        self.assertIn(run_minimal.READ_BACK, [item["case"] for item in record["observations"] if not item["passed"]])

    def test_a_stop_during_a_held_slot_removes_the_slot_container_by_its_owner_and_the_run_is_blocked(self) -> None:
        def stopped(record: Any, resources: Any, folder: Path, scale: str) -> None:
            self.module.hold_slot(resources)
            raise KeyboardInterrupt

        self.cases = stopped
        code, record = self.run_main()
        self.assertEqual((1, "blocked: interrupted"), (code, record["outcome"]))
        self.assertIsNone(self.slot.owner)
        self.assertIn(["container", "rm", "--force", "--volumes", SLOT_ID], self.slot.commands)
        create = next(words for words in self.created if words[0] == "create")
        self.assertEqual(SLOT_NAME, create[create.index("--name") + 1])
        self.assertIn(LABEL, create)

    def test_a_slot_container_of_another_owner_is_never_removed(self) -> None:
        def another(record: Any, resources: Any, folder: Path, scale: str) -> None:
            self.module.hold_slot(resources)
            self.slot.owner = "another-launch"
            record.check("rows", "control", "main did not move", True)

        self.cases = another
        self.run_main()
        self.assertEqual("another-launch", self.slot.owner)
        self.assertEqual([], [words for words in self.slot.commands if words[:2] in (["container", "rm"], ["container", "stop"])])


@unittest.skipUnless(RUNNER.is_file(), "the temporary acceptance runner is not in this checkout")
class StalledScript(MainCase):
    def run_script(self, removal_code: int) -> tuple[list[str], str]:
        """The seed script, whose first try passes its deadline with its container on the engine."""
        starts: list[str] = []
        resources: Any = None

        def command(program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
            launched()
            if read := self.engine_read(program, arguments):
                return read
            name = arguments[arguments.index("--name") + 1]
            starts.append(name)
            if len(starts) == 1:
                self.engine.add("container", name, LABEL)
                raise TimeoutExpired("docker", 420)
            return CompletedProcess([program, *arguments], 0, "done", "")

        folder = self.root / "scripts"
        folder.mkdir()
        registry_folder = self.root / "registry"
        registry_folder.mkdir()
        registry = run_registry.Registry(registry_folder, RUN)
        resources = self.module.Resources(SimpleNamespace(token=RUN, registry=registry))
        self.engine.removal_code = removal_code
        with mock.patch.object(self.module, "run_command", command):
            try:
                self.module.SparkHost(folder, resources).script("seed", "print()")
            except RuntimeError:
                return starts, "refused"
        return starts, "done"

    def test_control_a_stalled_script_runs_again_under_another_name_once_its_container_is_gone(self) -> None:
        starts, outcome = self.run_script(0)
        self.assertEqual(("done", 2), (outcome, len(set(starts))))
        self.assertEqual([starts[0]], self.engine.removed())
        self.assertEqual([], [name for name in starts if not name.startswith(f"{self.module.PROJECT}-seed-{RUN}-")])

    def test_a_stalled_script_whose_container_is_not_proven_gone_never_runs_again(self) -> None:
        starts, outcome = self.run_script(1)
        self.assertEqual(("refused", 1), (outcome, len(starts)))


@unittest.skipUnless(RUNNER.is_file(), "the temporary acceptance runner is not in this checkout")
class RunnerSites(unittest.TestCase):
    """The checks of the real run read their branches through the exact comparison below, and no value can reach the record."""

    def test_each_refused_load_keeps_its_branch_at_the_exact_head_recorded_for_it(self) -> None:
        tree = ast.parse(RUNNER.read_text())
        run_cases = next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == "run_cases")
        sites = [
            ast.unparse(node.args[-1])
            for node in ast.walk(run_cases)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "expect_branch_head"
        ]
        # The loop of the refused sources (once in the source), the moved scratch and its load branch, the other writer's load branch and the stale writer's.
        self.assertEqual(["main_seed", "main_seed", "main_seed", "planted[-1] if planted else ''", "planted[0] if planted else ''"], sorted(sites))

    def test_no_record_of_the_runner_can_hold_a_value(self) -> None:
        self.assertEqual([], run_minimal.source_problems(RUNNER.read_text()))

    def test_the_runner_removes_nothing_but_through_the_shared_cleaner_and_the_slot_code(self) -> None:
        self.assertEqual([], old_removals(RUNNER.read_text()))


class FakeCatalog:
    """``branches`` maps a name to the kind and hash of its reference (None: no such reference)."""

    def __init__(self, branches: dict[str, tuple[str, str]]) -> None:
        self.branches = branches

    def reference(self, name: str) -> SimpleNamespace | None:
        found = self.branches.get(name)
        return None if found is None else SimpleNamespace(kind=found[0], hash=found[1])


@unittest.skipUnless(RUNNER.is_file(), "the temporary acceptance runner is not in this checkout")
class RecordAssertions(unittest.TestCase):
    def setUp(self) -> None:
        self.module: ModuleType = import_runner("record_load")

    def record(self) -> run_minimal.MinimalRecord:
        return run_minimal.MinimalRecord(feature="stand-in", slug="stand_in", rerun="none", sources=(RUNNER,))

    def observed(self, branches: dict[str, tuple[str, str]]) -> Any:
        record = self.record()
        self.module.expect_branch_head(record, "case", FakeCatalog(branches), "other", REPLIED)
        return record.observations[0]

    def test_a_branch_at_its_recorded_head_passes_and_no_hash_is_kept(self) -> None:
        item = self.observed({"other": ("BRANCH", REPLIED)})
        self.assertTrue(item.passed)
        self.assertNotIn(REPLIED[:12], f"{item.case}{item.step}{item.expected}{item.observed}")

    def test_a_tag_at_the_recorded_hash_another_head_or_no_reference_fails(self) -> None:
        for label, branches in (("a tag", {"other": ("TAG", REPLIED)}), ("another head", {"other": ("BRANCH", "b" * 64)}), ("missing", {})):
            with self.subTest(label):
                self.assertFalse(self.observed(branches).passed)

    def test_a_count_or_a_planted_value_in_a_job_s_output_is_found_as_a_whole_word_only(self) -> None:
        for text in ("rows: 928457", "928457\n", "count=928457,", "(928457)"):
            with self.subTest(text):
                self.assertTrue(self.module.shown("928457", text))
        for text in ("a928457b", "19284570", "local-1795928457123", ""):
            with self.subTest(text):
                self.assertFalse(self.module.shown("928457", text))

    def test_exact_compares_the_two_values_and_keeps_neither(self) -> None:
        record = self.record()
        self.assertTrue(self.module.expect_exact(record, "case", "step", {"a": REPLIED}, {"a": REPLIED}))
        self.assertFalse(self.module.expect_exact(record, "case", "step", {"a": REPLIED}, {"a": 2}))
        self.assertEqual([True, False], [item.passed for item in record.observations])
        self.assertNotIn(REPLIED, "".join(item.observed for item in record.observations))


@unittest.skipUnless(RUNNER.is_file(), "the temporary acceptance runner is not in this checkout")
class StallRetry(unittest.TestCase):
    """A stall of the emulated JVM is tried again and recorded; any other end of a load is the run's observation as it is."""

    def run_load(self, ends: list[str]) -> tuple[str, int, list[str]]:
        module = import_runner("record_load")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stall_retry_test_")))
        calls: list[str] = []

        def load_records(**arguments: Any) -> str:
            calls.append(arguments["run_id"])
            end = ends[len(calls) - 1]
            if end:
                raise module.LoadError(end)
            return "loaded"

        host = SimpleNamespace(release=folder / "release.json", resources=SimpleNamespace(stalls=[]))
        job = SimpleNamespace(tracks=folder / "tracks.csv", label="stand-in")
        data = SimpleNamespace(release_text=lambda: "{}", tracks=b"x", pinned=contextlib.nullcontext, reference="a stand-in reference")
        with mock.patch.object(module, "load_records", load_records):
            _, outcome = module.load(host, None, data, None, job, "run_one", folder)
        return outcome, len(calls), host.resources.stalls

    def test_a_job_past_its_deadline_is_tried_again_and_each_stall_is_recorded(self) -> None:
        stall = "the record job did not end within its deadline: left unmerged"
        self.assertEqual(("no error", 2, ["stand-in, try 1"]), self.run_load([stall, ""]))
        outcome, tries, stalls = self.run_load([stall] * 3)
        self.assertEqual((3, 3), (tries, len(stalls)))
        self.assertIn("deadline", outcome)

    def test_any_other_failure_is_not_tried_again(self) -> None:
        outcome, tries, stalls = self.run_load(["the record job failed with an internal error"])
        self.assertEqual((1, []), (tries, stalls))
        self.assertIn("internal error", outcome)


if __name__ == "__main__":
    unittest.main()
