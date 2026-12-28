"""The signal profile runner in the minimal form: what it registers before it makes it, what its teardown removes and what its record holds.

The runner is Git-ignored, so each case skips when it is not here. Docker and Nessie are stand-ins: nothing runs.

Failure modes covered here:

- The runner made a container, a volume, an image tag, a network, a folder or a branch before its registry held it, so a stop between the two left it with no
  trace.
- A resource that was there before the run, under a name that holds the run's token, was claimed and removed.
- A volume that only a Spark one-off makes was left behind, or a passing run was recorded while something of it remained.
- A branch name, the run's token or a hash reached the record of the run.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.stack.nessie import NessieClient
from scripts.stack.spark_slot import SLOT_NAME
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import run_minimal, run_registry
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_run_registry import SlotEngine, made_by
from tests.fast.test_silver_host_minimal import NO_LOG, entry_run, no_log_driver, spark_logging

RUNNER = "signal_profile"
SKIPPED = "the runners are Git-ignored and not in this checkout"
RUN_HEX = "0a1b2c3d"
PROJECT = f"p6-prof-{RUN_HEX}"
LABEL = f"{run_registry.COMPOSE_LABEL}={PROJECT}"
# The volumes that only a one-off of a Spark service mounts: no ``up`` of the runner makes them.
LAZY = ("_spark_silver_scratch", "_workload_access_silver")


@unittest.skipUnless((ROOT / "tests" / "e2e" / f"{RUNNER}.py").is_file(), SKIPPED)
class LocalRun(unittest.TestCase):
    """``main`` with Docker stood in: each resource is in the registry before the command that makes it, and the record's cleanup answer is the read-back."""

    def drive(
        self, refused: Callable[[list[str]], bool], *, there: tuple[str, str] | None = None, lazy: tuple[str, ...] = (), cases: Any = None
    ) -> tuple[int, Path, list[list[str]], list[str], list[list[str]]]:
        private_tempdir(self)
        module = import_runner(RUNNER)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="profile_local_")))
        (root / "compose").symlink_to(ROOT / "compose")
        source = root / "case.vital"
        source.write_bytes(b"stand-in")
        files = {case: {"path": f"/data/vital_files/{case:04d}.vital", "sha256": "a" * 64, "source": str(source)} for case in module.CASES}
        self.runs_root = root / "runs"
        asked: list[list[str]] = []
        unregistered: list[str] = []
        commands: list[list[str]] = []
        self.held = SlotEngine()
        if there is not None:
            self.held.add(*there, LABEL)

        def registered() -> set[str]:
            (path,) = self.runs_root.glob(f"*/{run_registry.REGISTRY_FILE}")
            return {line["name"] for line in map(json.loads, path.read_text().splitlines()) if line["event"] == "add"}

        def answer(words: list[str]) -> int:
            commands.append(words)
            names = [words[words.index(flag) + 1] for flag in ("--name", "--tag") if flag in words and words[words.index(flag) + 1] != SLOT_NAME]
            names += [words[-1]] if words[:2] == ["volume", "create"] else []
            if "--project-name" in words and "up" in words:
                names.append(f"{words[words.index('--project-name') + 1]}-{words[-1]}-1")
            unregistered.extend(name for name in names if name not in registered())
            failing = refused(words)
            launched()
            made_by(self.held, words, self.runs_root, failing, lazy)
            return 1 if failing else 0

        def slot(words: list[str]) -> tuple[int, str]:
            commands.append(words)
            refused(words)
            launched()
            return self.held(words)

        def stack_run(_: Any, args: list[str], timeout: float = 0, stdin: str | None = None) -> tuple[int, str, str]:
            if self.held.slot_command(args[1:]):
                return (*slot(args[1:]), "")
            return answer(args[1:]), "", ""

        def command(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            if self.held.slot_command(arguments):
                code, out = slot(arguments)
                return SimpleNamespace(returncode=code, stdout=out, stderr="")
            code = answer(arguments)
            stdout = f"{module.NESSIE_USER} 400\n" if "stat" in arguments else ""
            return SimpleNamespace(returncode=code, stdout=stdout, stderr="")

        def engine(words: list[str]) -> tuple[int, str]:
            launched()
            asked.append(words)
            return self.held(words)

        patches: list[contextlib.AbstractContextManager[Any]] = [
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN_HEX)),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(module, "sealed_start", lambda: None),
            mock.patch.object(module, "release_pins", lambda: {}),
            mock.patch.object(module, "preflight", lambda *_: files),
            mock.patch.object(module, "free_port", lambda taken: 63001 + len(taken)),
            mock.patch.object(module, "run_command", command),
            mock.patch.object(module.Stack, "run", stack_run),
            mock.patch.object(run_registry, "local_docker", lambda _: engine),
            # The run's scratch folders under the test's own root: a folder that a run keeps (rule M4.1(d)) is no other test's.
            mock.patch.object(tempfile, "tempdir", str(root)),
            mock.patch.object(NessieClient, "initialise", lambda *_: True),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ]
        if cases is not None:
            patches.append(mock.patch.object(module, "cases", cases))
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            code = module.main()
        (folder,) = self.runs_root.iterdir()
        return code, folder, commands, unregistered, asked

    def record_of(self, folder: Path) -> dict[str, Any]:
        found: dict[str, Any] = json.loads((folder / "record.json").read_text())
        return found

    def left(self) -> dict[tuple[str, str], dict[str, str]]:
        """What the stand-in engine holds after the run, but the image tags: a run removes none (owner decision B)."""
        return {key: labels for key, labels in self.held.held.items() if key[0] != "image"}

    def test_every_resource_is_registered_before_its_command_and_what_was_made_is_removed(self) -> None:
        code, folder, _, unregistered, asked = self.drive(lambda words: "up" in words)
        record = self.record_of(folder)
        self.assertEqual([], unregistered)
        self.assertEqual((1, "fail", run_minimal.LEFT), (code, record["outcome"], record["cleanup"]))
        failures = [item["case"] for item in record["observations"] if not item["passed"]]
        self.assertEqual("first start", failures[0])
        entries = run_registry.Registry.load(folder / "registry.jsonl")
        inspected = {words[-1] for words in asked if words[1:2] == ["inspect"]}
        owned = {entry.name for entry in entries.entries(*run_registry.REMOVED_DOCKER_KINDS) if entries.owns(entry)}
        # Rule M4.1(d): beside the owned names, the cleaner reads each other registered container by its exact name before the run's folder goes.
        others = {entry.name for entry in entries.entries("container") if not entries.owns(entry)}
        self.assertEqual((owned, set()), (inspected - others, inspected - owned - others))
        self.assertEqual({}, self.left(), "what the stand-in engine holds after the run")
        self.assertEqual({"image"}, {kind for kind, _ in self.held.held}, "the run's image tag stays: a run removes none")
        self.assertTrue(entries.entries("folder"))
        self.assertEqual([], [entry.name for entry in entries.entries("folder") if Path(entry.name).exists()])
        self.assertIn(f"{run_registry.RUN_LABEL}={entries.run}", [entry.label for entry in entries.entries("image")])

    def test_a_clean_run_passes_its_read_back_and_removes_what_a_spark_one_off_made(self) -> None:
        def cases(run: Any) -> None:
            run.stack.job(["-m", "spark.jobs.signal_profile", "probe"])
            (path,) = self.runs_root.glob(f"*/{run_registry.REGISTRY_FILE}")
            for line in run_registry.read_lines(path):
                if line["event"] == "add" and line["kind"] == "volume" and any(word in line["name"] for word in LAZY):
                    self.held.add("volume", line["name"], line["label"])
            run.record.check("a bad argument", "planted fault", "the job exits 2 with the code usage and nothing else, and does not echo the argument", True)

        code, folder, _, unregistered, _ = self.drive(lambda words: False, lazy=LAZY, cases=cases)
        record = self.record_of(folder)
        self.assertEqual([], unregistered)
        self.assertEqual((0, "pass", run_minimal.CLEAN), (code, record["outcome"], record["cleanup"]), record["observations"])
        self.assertEqual({}, self.left())
        self.assertEqual({"record.json", "retention.json", "log.txt", "signal_profile.py.txt", "registry.jsonl", "journal.jsonl"},
                         {path.name for path in folder.iterdir()})  # fmt: skip
        kept = (folder / "record.json").read_text() + (folder / "log.txt").read_text()
        self.assertNotIn(RUN_HEX, kept)

    def test_a_resource_of_the_run_s_names_that_is_there_before_the_start_refuses_the_run_and_nothing_is_removed(self) -> None:
        nessie = ("container", f"{PROJECT}-nessie-1")
        code, folder, commands, _, asked = self.drive(lambda words: False, there=nessie)
        record = self.record_of(folder)
        self.assertEqual({nessie}, set(self.left()), "a resource that was there before the run was removed")
        self.assertEqual([], [words for words in asked if words[0] in ("rm", "stop") or words[1:2] == ["rm"]])
        self.assertEqual([], [words for words in commands if words[:1] in (["build"], ["run"]) or words[:2] == ["volume", "create"] or "up" in words])
        failures = [item["case"] for item in record["observations"] if not item["passed"]]
        self.assertEqual((1, "fail", [run_minimal.NAMES_CASE]), (code, record["outcome"], failures))

    def test_an_up_whose_program_never_started_claims_no_container_of_its_name(self) -> None:
        name = f"{PROJECT}-postgres-1"

        def never_started(words: list[str]) -> bool:
            if "up" in words and words[-1] == "postgres":
                # An earlier launch's container of the same name and label is there; this command sends nothing.
                self.held.add("container", name, LABEL)
                raise FileNotFoundError("program not found on PATH: docker")
            return False

        code, _, commands, _, asked = self.drive(never_started)
        self.assertEqual(1, code)
        self.assertEqual([], [words for words in [*asked, *commands] if "rm" in words and name in words])

    def test_the_signals_setup_build_discards_both_streams_inside_its_container(self) -> None:
        module = import_runner(RUNNER)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="profile_sealed_")))
        (root / "data").mkdir()
        record = run_minimal.MinimalRecord(feature="test", slug=RUNNER, rerun="none", sources=(Path(str(module.__file__)),))
        stack = module.Stack(root / "compose", PROJECT, root / "data", record)
        asked: list[list[str]] = []

        def launched(_: Any, command: list[str], __: float, **___: Any) -> tuple[int, str, str]:
            asked.append(command)
            return 0, "", ""

        with mock.patch.object(module, "launch_in_slot", launched):
            stack.silver("build", "a-branch")
        (command,) = asked
        self.assertEqual("sh", command[command.index("--entrypoint") + 1])
        entry, given, left = entry_run(command)
        self.assertEqual(("sh", ["-m", "spark.jobs.silver_signals", "build"]), (entry, given[:3]))
        self.assertEqual((3, "", ""), left)

    def test_no_container_of_the_run_keeps_a_log_that_could_hold_a_job_s_output(self) -> None:
        jobs: list[object] = []
        one_offs: list[list[str]] = []

        def seen(words: list[str]) -> bool:
            if words[:1] == ["compose"] and "run" in words:
                jobs.append(spark_logging(words))
            elif words[:1] == ["run"]:
                one_offs.append(words)
            return False

        def cases(run: Any) -> None:
            run.stack.job(["-m", "spark.jobs.signal_profile", "probe"])
            run.record.check("a bad argument", "planted fault", "the job exits 2 with the code usage and nothing else, and does not echo the argument", True)

        self.drive(seen, lazy=LAZY, cases=cases)
        self.assertTrue(jobs and one_offs, "the run started no Spark job or no one-off")
        self.assertEqual([NO_LOG] * len(jobs), jobs)
        self.assertEqual([], [words for words in one_offs if not no_log_driver(words)])

    def test_every_branch_and_tag_is_in_the_registry_before_nessie_is_asked_to_make_it(self) -> None:
        module = import_runner(RUNNER)
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory())), RUN_HEX)
        seen: list[tuple[str, bool]] = []

        def create_branch(name: str, base: str = "main") -> SimpleNamespace:
            seen.append((name, name in [entry.name for entry in registry.entries("branch")]))
            return SimpleNamespace(name=name, hash="c" * 64, kind="BRANCH")

        record = run_minimal.MinimalRecord(feature="test", slug=RUNNER, rerun="none", sources=(Path(str(module.__file__)),))
        run = module.Run(SimpleNamespace(), SimpleNamespace(create_branch=create_branch), record, registry, {}, {})
        run.fork("main", "wrongpin")
        run.fork(run.trunk, "tamper")
        self.assertEqual(2, len(seen))
        self.assertEqual([True, True], [found for _, found in seen])
        self.assertTrue(all(RUN_HEX in name for name, _ in seen))


if __name__ == "__main__":
    unittest.main()
