"""The tool and check runners in the minimal form (``tests.fast.run_minimal``): the capacity sampler run and the table checks run. The runners are Git-ignored,
so each case skips a runner that is not here. Docker, Nessie, Spark and the sampler are stand-ins: nothing runs, except one finite stand-in of the sampler's
shell that stalls, through the real launcher.

Failure modes covered here:

- A run made a container, a volume, a network or a folder with a name that did not hold its token, or before its registry held it, so a stop between the two
  left it with no trace.
- A run removed a container, a volume or a network that it did not make, or one whose listed name only began as its own did.
- A run started while a resource that holds its token was there, and then removed it.
- A reply of the sampler or of a job, such as a line of its output or a row count, reached the record.
- A cleanup that did not prove its resources gone was called clean.
- A sampler that stalled past its deadline left a process of its shell, and the run skipped its timeout check or ran more beside it.
- A signal ended the second sampler, which counted as its refusal; or it replaced the file with another one of the same bytes, which counted as untouched.
- A signal ended the client of a Spark container, which stayed up, and the next container was launched while it was still there.
- A command that never started left its mark of a sent command, so a later proof could claim a container that only the engine's labels name.
- Docker kept the streams of a container that reads test-set rows in the container's log.
- A case number, or a count of the published cases or rows, was in a runner's source, which every record attaches.
- The table checks run started on a daemon that could not hold its Spark job, Nessie and the host reserve, or took a failed or other-form reply of
  ``docker info`` for enough memory.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import io
import json
import os
import shlex
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable, Collection, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import yaml

from scripts import process, results
from scripts.process import TimeoutExpired, run_command
from scripts.stack import capacity_sampler
from spark import table_checks as rules
from spark.split_table import PINNED_COUNTS
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import admitted_launch, own_process, proven_gate, run_data, run_minimal, run_registry
from tests.fast.gate_stand_in import bare, bare_words
from tests.fast.launch_stand_in import guarded, launched
from tests.fast.runner_import import import_runner, present
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_pilot_runners import old_removals
from tests.fast.test_run_registry import Engine

RUN = "0a1b2c3d"
# The launcher's real process start, which ``RunnerCase.drive`` replaces; only the stalled sampler's case puts it back.
REAL_POPEN = subprocess.Popen
SKIPPED = "the runners are Git-ignored and not in this checkout"
# A text that stands for a value that a program printed, built while the test runs so that no constant of a source holds it.
PRINTED = "".join(("763846", "271"))
# The lines of run_data that these runs need (their output classes). A line that the table holds already wins, so a changed class there reaches these cases.
CLASSES = {
    "capacity_sampler": run_data.Policy(run_data.DEVELOPMENT, scanned=False),
    "environment_plan": run_data.Policy(run_data.DEVELOPMENT, scanned=False),
    "state_bootstrap": run_data.Policy(run_data.DEVELOPMENT, scanned=False),
    "teardown_fixtures": run_data.Policy(run_data.DEVELOPMENT, scanned=False),
    "table_checks": run_data.Policy(run_data.SEALED),
}
NO_CASE_TABLES = frozenset({"capacity_sampler", "environment_plan", "state_bootstrap", "teardown_fixtures"})
RUNNERS = ("capacity_probe", "environment_plan", "teardown_fixtures", "table_checks", "state_bootstrap")


@contextlib.contextmanager
def listed_classes() -> Iterator[None]:
    with (
        mock.patch.object(run_data, "CLASSES", {**CLASSES, **run_data.CLASSES}),
        mock.patch.object(run_data, "NO_CASE_TABLES", run_data.NO_CASE_TABLES | NO_CASE_TABLES),
    ):
        yield


class Run:
    """What one stood-in run of a runner left: its exit code, its record, its registry's entries, its journal, the folder's files and the printed lines."""

    def __init__(self, code: int, runs: Path, printed: str) -> None:
        self.code = code
        (folder,) = (path for path in runs.iterdir() if path.is_dir())
        self.text = (folder / "record.json").read_text()
        self.record: dict[str, Any] = json.loads(self.text)
        self.names = {path.name for path in folder.iterdir()}
        self.log = (folder / "log.txt").read_text()
        self.registry = run_registry.Registry.load(folder / run_registry.REGISTRY_FILE)
        self.entries = self.registry.entries()
        self.journal = run_registry.read_lines(folder / run_registry.JOURNAL_FILE)
        self.printed = printed

    def failed(self) -> list[str]:
        return [item["case"] for item in self.record["observations"] if not item["passed"]]

    def observation(self, case: str) -> dict[str, Any]:
        (found,) = (item for item in self.record["observations"] if item["case"] == case)
        item: dict[str, Any] = found
        return item


class RunnerCase(unittest.TestCase):
    """Run ``main`` of one runner under a temporary root with Docker stood in by ``Engine``."""

    name = ""

    def setUp(self) -> None:
        if not present(self.name):
            self.skipTest(SKIPPED)
        self.module = import_runner(self.name)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix=f"tool_checks_{self.name}_")))
        # The run's scratch folder is made in a temporary folder of this case alone: a teardown that cannot confirm a container gone keeps it, and the
        # next case, with the same token, must not find it there.
        self.scratch_parent = Path(self.enterContext(tempfile.TemporaryDirectory(prefix=f"tool_checks_{self.name}_tmp_"))).resolve()
        self.engine = Engine()

    def drive(self, patches: Collection[Any], *arguments: str) -> Run:
        private_tempdir(self)
        out = io.StringIO()
        everything = [
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
            mock.patch.object(run_record, "ROOT", self.root),
            mock.patch.object(self.module, "ROOT", self.root),
            mock.patch.object(self.module, "recorded_state", lambda _: ("no commit", "")),
            mock.patch.object(run_registry, "local_docker", lambda _: self.engine),
            # The run's scratch folders under the test's own folder: a folder that a run keeps (rule M4.1(d)) is no other test's.
            mock.patch.object(tempfile, "tempdir", str(self.scratch_parent)),
            guarded(),
            mock.patch("sys.argv", ["runner", *arguments]),
            *patches,
        ]
        with listed_classes(), contextlib.ExitStack() as stack, contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            for patch in everything:
                stack.enter_context(patch)
            code = self.module.main()
        return Run(code, self.root / "runs", out.getvalue())

    def assert_registered_before_made(self, made: list[tuple[str, str, bool]]) -> None:
        """``made`` holds, for each resource that a create command named, its kind, its name and whether the registry held it by then."""
        self.assertTrue(made, "no create command ran")
        self.assertEqual([], [name for _, name, held in made if not held], "a resource was made before the registry held it")
        self.assertEqual([], [name for _, name, _ in made if RUN not in name], "a resource's name does not hold the run's token")


class Sources(unittest.TestCase):
    def test_no_runner_can_put_a_value_into_its_record_or_remove_by_a_name_of_a_listing(self) -> None:
        for name in RUNNERS:
            if present(name):
                with self.subTest(runner=name):
                    source = Path(str(import_runner(name).__file__)).read_text()
                    self.assertEqual(([], []), (run_minimal.source_problems(source), old_removals(source)))


def case_literals(source: str) -> list[int]:
    """The lines of a source that hold a case or patient number of a row, or a count of the published patients or track rows."""
    release = json.loads((ROOT / "tests" / "fixtures" / "vitaldb" / "release.json").read_text())
    counts = {sum(PINNED_COUNTS.values()), rules.track_pin(release).rows}
    spelled = {text for count in counts for text in (str(count), f"{count:,}")}
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Dict):
            pairs = zip(node.keys, node.values, strict=True)
            found += [
                value.lineno
                for key, value in pairs
                if isinstance(key, ast.Constant) and key.value in ("caseid", "subjectid") and isinstance(value, ast.Constant)
            ]
        if isinstance(node, ast.Constant) and type(node.value) in (int, str):
            if node.value in counts or any(text in str(node.value) for text in spelled):
                found.append(node.lineno)
            if isinstance(node.value, str) and node.value.isdigit() and len(node.value) == 5 and set(node.value) == {"9"}:
                found.append(node.lineno)
    return sorted(set(found))


class AttachedSources(unittest.TestCase):
    def test_no_runner_s_source_which_its_record_attaches_holds_a_case_number_or_a_published_count(self) -> None:
        for name in (*RUNNERS, "fixed_sample"):
            if present(name):
                with self.subTest(runner=name):
                    self.assertEqual([], case_literals(Path(str(import_runner(name).__file__)).read_text()))

    def test_the_scan_finds_each_planted_form(self) -> None:
        planted = (
            'rows = {"caseid": "5"}',
            'value = "99999"',
            f"expected = 'over the {sum(PINNED_COUNTS.values()):,} patients'",
            f"n = {sum(PINNED_COUNTS.values())}",
        )
        for source in planted:
            with self.subTest(source):
                self.assertEqual([1], case_literals(source))
        self.assertEqual([], case_literals('rows = {"caseid": case}\nport = 52010'))


class SamplerWorld:
    """The stand-in commands of the capacity sampler run: the container's start, the sampler under a shell and a second sampler on the same output."""

    def __init__(self, case: RunnerCase, **options: Any) -> None:
        self.case = case
        self.engine = case.engine
        self.made: list[tuple[str, str, bool]] = []
        self.start_code: int = options.get("start_code", 0)
        self.keep_removed: bool = options.get("keep_removed", False)
        self.printed: str = options.get("printed", "")
        self.second_code: int = options.get("second_code", 1)
        self.second_errors: str = options.get("second_errors", results.line("the_output_path_is_held_or"))
        # What the second sampler does to the output that exists, beside its exit code.
        self.second_edit: Callable[[Path], object] = options.get("second_edit", lambda _: None)

    def registered(self) -> set[str]:
        (path,) = (self.case.root / "runs").glob("*/registry.jsonl")
        return {line["name"] for line in map(json.loads, path.read_text().splitlines()) if line["event"] == "add"}

    def samples(self, container: str) -> list[dict[str, Any]]:
        rows = {"rows": [{"name": container, "state": "running", "project": "x"}]}
        memory = {"rows": [{"name": container, "limit_bytes": 64 * 1048576}]}
        missing = [] if Path("/proc/meminfo").is_file() else [{"reading": "host", "cause": "os_error"}]
        host: dict[str, Any] = {"host": {}} if Path("/proc/meminfo").is_file() else {}
        return [{"kind": "sample", "seq": seq, "containers": rows, "memory": memory, "missing": missing, **host} for seq in range(4)]

    def run_command(self, program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
        # The run's Docker commands come through its Docker step gate (round 7): the words after the gate's own daemon option.
        arguments = bare_words(program, arguments)
        if program == "docker" and arguments[:1] != ["run"]:
            if arguments == ["--version"]:
                return SimpleNamespace(returncode=0, stdout=PRINTED, stderr="")
            code, out = self.engine(list(arguments))
            return SimpleNamespace(returncode=code, stdout=out, stderr="")
        if program == "docker":
            launched()
            name = arguments[arguments.index("--name") + 1]
            self.made.append(("container", name, name in self.registered()))
            if self.start_code == 0:
                self.engine.add("container", name, arguments[arguments.index("--label") + 1], running=True)
            return SimpleNamespace(returncode=self.start_code, stdout=PRINTED, stderr="")
        if program == "/bin/sh":
            words = shlex.split(arguments[1])
            output = Path(words[words.index("--output") + 1])
            container = next(name for _, name, _ in self.made)
            lines = [{"kind": "header"}, *self.samples(container), {"kind": "end", "reason": "stop_flag", "samples": 4}]
            # A line of the sampler's file that holds a word of its own, which the record must not keep.
            lines[1]["note"] = f"sampler line {PRINTED} {self.printed}"
            output.write_text("".join(json.dumps(line) + "\n" for line in lines))
            # The sampler's whole reply: nothing on standard output, which it never prints on, and its success row.
            (output.parent / "out.txt").write_text("")
            (output.parent / "err.txt").write_text(results.line("exited_0"))
            return SimpleNamespace(returncode=0, stdout="0\n", stderr="")
        self.second_edit(Path(arguments[arguments.index("--output") + 1]))
        return SimpleNamespace(returncode=self.second_code, stdout="", stderr=self.second_errors)


class CapacitySamplerRun(RunnerCase):
    name = "capacity_probe"

    def run_with(self, world: SamplerWorld) -> Run:
        return self.drive([mock.patch.object(self.module, "run_command", world.run_command)])

    def test_a_passing_run_registers_its_container_and_folder_removes_both_and_reads_them_back(self) -> None:
        world = SamplerWorld(self)
        done = self.run_with(world)
        self.assertEqual((0, "pass", run_minimal.CLEAN), (done.code, done.record["outcome"], done.record["cleanup"]), done.failed())
        self.assert_registered_before_made(world.made)
        self.assertEqual({"container", "folder"}, {entry.kind for entry in done.entries})
        self.assertEqual({}, self.engine.held)
        self.assertEqual(
            [run_minimal.REMOVAL_STEPS["container"], run_minimal.REMOVAL_STEPS["folder"], run_minimal.READ_BACK], [line["step"] for line in done.journal]
        )
        self.assertEqual({"record.json", "retention.json", "log.txt", "capacity_sampler.py.txt", "registry.jsonl", "journal.jsonl"}, done.names)
        self.assertNotIn(PRINTED, done.text + done.log + done.printed)
        self.assertEqual([], [entry.name for entry in done.entries if entry.kind == "folder" and Path(entry.name).exists()])

    def test_a_word_of_judgment_fails_the_run_and_the_record_holds_none_of_the_sampler_s_words(self) -> None:
        done = self.run_with(SamplerWorld(self, printed="within"))
        self.assertEqual((1, "fail"), (done.code, done.record["outcome"]))
        self.assertEqual(["no word of judgment"], done.failed())
        self.assertNotIn(PRINTED, done.text + done.log + done.printed)

    def test_a_second_sampler_that_is_refused_but_changes_the_file_fails_the_case(self) -> None:
        edits: dict[str, Callable[[Path], object]] = {
            "a line more": lambda path: path.write_text(path.read_text() + "{}\n"),
            "only the end of the file left": lambda path: path.write_text(path.read_text().split("\n", 1)[1]),
            "the same length with another byte": lambda path: path.write_bytes(b" " + path.read_bytes()[1:]),
            "the file removed": lambda path: path.unlink(),
        }
        for label, edit in edits.items():
            with self.subTest(label):
                self.setUp()
                done = self.run_with(SamplerWorld(self, second_edit=edit))
                self.assertEqual((1, "fail"), (done.code, done.record["outcome"]), done.failed())
                self.assertEqual(["an output that exists"], done.failed())

    def sampler_refusal(self) -> tuple[int, str]:
        """The exit code and the error stream of the real sampler command for an output that exists; it asks no Docker for that."""
        output = self.root / "held.jsonl"
        output.write_text("held\n")
        errors = io.StringIO()
        with contextlib.redirect_stderr(errors):
            code = capacity_sampler.main(["--output", str(output), "--max-seconds", "1"])
        return code, errors.getvalue()

    def test_the_refusal_as_the_real_sampler_prints_it_passes_the_case(self) -> None:
        code, errors = self.sampler_refusal()
        self.assertEqual((1, "the output path is held or its folder does not exist\n"), (code, errors))
        done = self.run_with(SamplerWorld(self, second_code=code, second_errors=errors))
        self.assertEqual((0, "pass"), (done.code, done.record["outcome"]), done.failed())

    def test_a_second_sampler_without_exit_1_and_its_fixed_refusal_fails_the_case(self) -> None:
        refusal = results.line("the_output_path_is_held_or")
        cases = {
            "a signal, silent": (-15, ""),
            "a signal after the refusal": (-15, refusal),
            "another exit": (2, refusal),
            "an exit of 0": (0, refusal),
            "exit 1, silent": (1, ""),
            "another refusal": (1, "capacity sampler: cannot append to the output file\n"),
            "a line more": (1, refusal + "Traceback\n"),
        }
        for label, (code, errors) in cases.items():
            with self.subTest(label):
                self.setUp()
                done = self.run_with(SamplerWorld(self, second_code=code, second_errors=errors))
                self.assertEqual((1, "fail", ["an output that exists"]), (done.code, done.record["outcome"], done.failed()))

    def test_a_file_replaced_by_another_one_of_the_same_bytes_is_not_untouched(self) -> None:
        def replaced(path: Path) -> None:
            copy = path.with_name("copy")
            copy.write_bytes(path.read_bytes())
            copy.replace(path)

        done = self.run_with(SamplerWorld(self, second_edit=replaced))
        self.assertEqual((1, "fail", ["an output that exists"]), (done.code, done.record["outcome"], done.failed()))

    def test_a_stalled_sampler_whose_stop_is_not_confirmed_fails_the_timeout_check_and_nothing_more_runs_beside_it(self) -> None:
        """The one case that runs a program: a finite stand-in for the sampler's shell, through the real launcher. At the deadline the launcher kills the
        shell only, the shell's child (the stalled sampler) stays in its session, and the stop is not confirmed (``ProcessGroupSurvived``)."""
        leftovers = own_process.Leftovers(self.root)
        shell_id = self.root / "shell.pid"
        world = SamplerWorld(self)
        programs: list[str] = []

        def stalled(program: str, arguments: list[str], **options: Any) -> Any:
            programs.append(program)
            if program != "/bin/sh":
                return world.run_command(program, arguments, **options)
            stand_in = f'echo $$ > "$1.part" && mv "$1.part" "$1"; ({own_process.wait_for_release_shell("RELEASE")}) </dev/null >/dev/null 2>&1 & wait'
            release = {**os.environ, "RELEASE": str(leftovers.release)}
            return run_command(program, ["-c", stand_in, "sh", str(shell_id)], timeout=options["timeout"], env=release)

        try:
            done = self.drive(
                [
                    mock.patch.object(self.module, "run_command", stalled),
                    mock.patch("scripts.process.subprocess.Popen", REAL_POPEN),
                    mock.patch.object(self.module, "COMMAND_SECONDS", 0.5),
                    mock.patch.object(process, "KILL_WAIT_SECONDS", 0.5),
                ]
            )
        finally:
            if shell_id.exists():
                leftovers.expect(int(shell_id.read_text()))
            self.assertTrue(leftovers.end(), "the stand-in sampler did not end after its release")
        self.assertTrue(shell_id.exists(), "the stand-in sampler ran")
        self.assertEqual((1, "fail", ["the sampler beside a real container"]), (done.code, done.record["outcome"], done.failed()))
        flags = done.observation("the sampler beside a real container")["values"]["flags"]
        self.assertEqual({"its deadline passed": True, "the stop of its processes was confirmed": False}, flags)
        self.assertEqual(
            ["/bin/sh"],
            [program for program in programs if program != "docker"],
            "after the stalled sampler only Docker's cleanup ran: no second sampler, whatever path names its program",
        )

    def test_a_removal_that_the_engine_refuses_leaves_the_run_not_clean_and_failed(self) -> None:
        self.engine.removal_code = 1
        done = self.run_with(SamplerWorld(self))
        self.assertEqual((1, "fail", run_minimal.LEFT), (done.code, done.record["outcome"], done.record["cleanup"]))
        self.assertIn(run_minimal.READ_BACK, done.failed())

    def test_a_listing_that_fails_is_not_a_clean_cleanup(self) -> None:
        world = SamplerWorld(self)
        shell = world.run_command

        def break_after_the_run(program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
            if program != "docker" and program != "/bin/sh":
                self.engine.broken_listing = True
            return shell(program, arguments, **options)

        done = self.drive([mock.patch.object(self.module, "run_command", break_after_the_run)])
        self.assertEqual((1, "fail", run_minimal.LEFT), (done.code, done.record["outcome"], done.record["cleanup"]))

    def test_a_launch_name_that_is_taken_refuses_the_start_and_removes_nothing(self) -> None:
        """Design M4: the name is read free before the launch; a taken one refuses it, nothing is launched, and the cleanup never names it. Lead answer (d):
        the record says "refused, not launched" and the read-back does not count the taken name as left."""
        name = f"p2-capacity-sampler-{RUN}-target-{RUN}-0badc0de"
        self.engine.add("container", name, "someone=else")
        world = SamplerWorld(self)
        with mock.patch.object(run_registry, "launch_name", return_value=name):
            done = self.run_with(world)
        self.assertEqual((1, "fail", run_minimal.CLEAN), (done.code, done.record["outcome"], done.record["cleanup"]))
        self.assertIn('"refused, not launched": true', json.dumps(done.record["observations"]))
        self.assertEqual([], [made for made in world.made if made[0] == "container"], "nothing was launched")
        self.assertEqual([("container", name)], list(self.engine.held))
        self.assertEqual([], self.engine.removed())

    def test_a_start_that_failed_after_making_its_container_has_it_removed_by_its_exact_name(self) -> None:
        """Design M4: whatever the start's exit (125 after a visible create, a signal), the name that the run read free is removed by that name."""
        for code in (125, 255, -9):
            with self.subTest(code=code):
                self.setUp()
                world = SamplerWorld(self, start_code=code)
                started = world.run_command

                def made(program: str, arguments: list[str], started: Callable[..., SimpleNamespace] = started, **options: Any) -> SimpleNamespace:
                    if program == "docker" and arguments[:1] == ["run"]:
                        self.engine.add("container", arguments[arguments.index("--name") + 1], "someone=else")
                    return started(program, arguments, **options)

                done = self.drive([mock.patch.object(self.module, "run_command", bare(made))])
                self.assertEqual((1, "fail", run_minimal.CLEAN), (done.code, done.record["outcome"], done.record["cleanup"]))
                self.assertIn("the target container", done.failed())
                (entry,) = [entry for entry in done.entries if entry.kind == "container"]
                self.assertEqual(([entry.name], {}), (self.engine.removed(), self.engine.held))

    def test_the_target_container_starts_from_the_image_on_this_computer_and_never_pulls_one(self) -> None:
        """The start of the run's own container omitted ``--pull never`` (tool-reply module, part A), so a missing image would be fetched from a registry
        during a run that is meant to use the image on this computer: the launch rule puts ``--pull never`` once, before the image."""
        launched: list[list[str]] = []
        world = SamplerWorld(self)

        def taken(program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
            if program == "docker" and arguments[:1] == ["run"]:
                launched.append(list(arguments))
            return world.run_command(program, arguments, **options)

        done = self.drive([mock.patch.object(self.module, "run_command", bare(taken))])
        self.assertEqual((0, "pass"), (done.code, done.record["outcome"]), done.failed())
        (arguments,) = launched
        self.assertEqual(1, arguments.count("--pull"))
        at = arguments.index("--pull")
        self.assertEqual(["--pull", "never"], arguments[at : at + 2])
        self.assertLess(at, arguments.index(self.module.IMAGE))

    def test_a_start_whose_program_never_started_reads_back_absent(self) -> None:
        record = run_minimal.MinimalRecord(feature="test", slug="capacity_sampler", rerun="none", sources=(Path(str(self.module.__file__)),))
        run = run_minimal.MinimalRun(record, self.root / "runs", token=RUN)
        run.start()
        reader = run_registry.TwoStreams(self.engine.apart)

        def docker(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            if arguments[:1] == ["run"]:
                raise FileNotFoundError("docker")
            code, out, err = self.engine.apart(arguments)
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        with mock.patch.object(self.module, "run_command", bare(docker)), self.assertRaises(FileNotFoundError):
            self.module.start_target(run)
        (entry,) = run.registry.entries("container")
        self.assertTrue(run.registry.cleared(entry))
        self.assertTrue(run_registry.Cleaner(run.registry, reader).read_back())


def table_checks_memory() -> tuple[int, int]:
    """The bytes that the table checks run needs, read here from ``compose/limits.yml``: the limits of the Spark service of its job and of Nessie, plus the
    host reserve; and the reserve alone."""
    limits = yaml.safe_load((ROOT / "compose" / "limits.yml").read_text())
    services = limits["services"]["spark_bronze"]["memory_limit_mib"] + limits["services"]["nessie"]["memory_limit_mib"]
    return (services + limits["host_reserve_mib"]) * 1048576, limits["host_reserve_mib"] * 1048576


class TableChecksWorld(SamplerWorld):
    """The stand-in commands of the table checks run: the network and the volumes, the Nessie container and the Spark containers that Docker removes when
    they end. With ``deadline``, a Spark container stays and its command passes its deadline."""

    def __init__(self, case: RunnerCase, **options: Any) -> None:
        super().__init__(case, **options)
        self.deadline: bool = options.get("deadline", False)
        self.survives: bool = options.get("survives", False)
        # The exit of a client that a signal ended, which leaves its container up; and the containers that were there at each launch of one.
        self.signal: int = options.get("signal", 0)
        self.there_at_launch: list[list[str]] = []
        self.spark: list[list[str]] = []
        # What ``docker info`` answers: its output exactly as written, its exit code or an error of the launch.
        self.memory: str = options.get("memory", f"{table_checks_memory()[0]}\n")
        self.memory_code: int = options.get("memory_code", 0)
        self.memory_error: Exception | None = options.get("memory_error")
        self.memory_asked: list[tuple[list[str], object]] = []

    def run_command(self, program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
        if arguments[:1] == ["info"]:
            self.memory_asked.append((arguments, options.get("keep_newlines")))
            if self.memory_error is not None:
                raise self.memory_error
            return SimpleNamespace(returncode=self.memory_code, stdout=self.memory, stderr="")
        if arguments[1:2] == ["create"]:
            launched()
            kind, name = arguments[0], arguments[-1]
            self.made.append((kind, name, name in self.registered()))
            self.engine.add(kind, name, arguments[arguments.index("--label") + 1])
        elif arguments[0] == "run":
            launched()
            name, label = arguments[arguments.index("--name") + 1], arguments[arguments.index("--label") + 1]
            self.made.append(("container", name, name in self.registered()))
            if "-d" in arguments:
                self.engine.add("container", name, label, running=True)
            else:
                self.there_at_launch.append([held for kind, held in self.engine.held if kind == "container" and "-nessie-" not in held])
                self.spark.append(arguments)
                if self.signal and len(self.spark) == 1:
                    self.engine.add("container", name, label, running=True)
                    if self.survives:
                        self.engine.removal_code = 1
                    return SimpleNamespace(returncode=self.signal, stdout="", stderr="")
                if self.deadline:
                    self.engine.add("container", name, label, running=True)
                    if self.survives:
                        self.engine.removal_code = 1
                    raise TimeoutExpired("docker", 1)
                return SimpleNamespace(returncode=0, stdout=f"WROTE {PRINTED}\n", stderr="")
        else:
            code, out = self.engine(list(arguments))
            return SimpleNamespace(returncode=code, stdout=out, stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")


class StandInNessie:
    def __init__(self, *_: Any) -> None:
        pass

    def initialise(self, *_: Any) -> bool:
        return True

    def reference(self, _: str) -> SimpleNamespace:
        return SimpleNamespace(hash="a" * 64)


class TableChecksRun(RunnerCase):
    name = "table_checks"

    def setUp(self) -> None:
        super().setUp()
        # The runner reads the Nessie image that the tracked Compose file names.
        (self.root / "compose").symlink_to(ROOT / "compose")

    def run_with(self, world: TableChecksWorld, *arguments: str, replies: list[int] | None = None) -> Run:
        module = self.module

        def stood_in(acceptance: Any) -> None:
            acceptance.record.check("inputs", "control", "the three real files equal the tracked pins", True)
            acceptance.start()
            written = acceptance.write_tables([{"ref": "base"}], "base")
            acceptance.record.check("base load", "control", "the stand-in load writes the three string tables on the base branch", written)
            reply = acceptance.runner("c1_clean")(self.root)
            if replies is not None:
                replies.append(reply.exit_code)

        patches = [
            mock.patch.object(module, "run_command", world.run_command),
            mock.patch.object(module, "NessieClient", StandInNessie),
            mock.patch.object(module, "wait_nessie", lambda _: None),
            mock.patch.object(module.Acceptance, "run", stood_in),
        ]
        return self.drive(patches, *arguments)

    def run_main(self, world: TableChecksWorld, *arguments: str, replies: list[int] | None = None) -> Run:
        with mock.patch.object(self.module, "main", functools.partial(self.module.main, list(arguments))):
            return self.run_with(world, replies=replies)

    def refused_for_memory(self, **options: Any) -> None:
        """A run whose memory check does not hold: it fails on that check alone and makes nothing."""
        self.setUp()
        world = TableChecksWorld(self, **options)
        done = self.run_main(world)
        self.assertEqual((1, "fail", run_minimal.CLEAN), (done.code, done.record["outcome"], done.record["cleanup"]), done.failed())
        self.assertEqual(["preflight"], done.failed())
        self.assertEqual(([], [], {}), (world.made, world.spark, self.engine.held))
        self.assertEqual([], done.entries)
        self.assertNotIn(PRINTED, done.text + done.log + done.printed)

    def test_a_daemon_that_holds_exactly_the_limits_plus_the_reserve_lets_the_run_start(self) -> None:
        needed, _ = table_checks_memory()
        for reply in (f"{needed}\n", f"{needed}", f"{needed + 1}\n"):
            with self.subTest(reply=reply):
                self.setUp()
                world = TableChecksWorld(self, memory=reply)
                done = self.run_main(world)
                self.assertEqual((0, "pass"), (done.code, done.record["outcome"]), done.failed())
                self.assertEqual([(["info", "--format", "{{.MemTotal}}"], True)], world.memory_asked)
                self.assertTrue(done.observation("preflight")["passed"])

    def test_a_daemon_with_a_byte_less_or_without_room_for_the_reserve_starts_nothing(self) -> None:
        needed, reserve = table_checks_memory()
        for label, value in (("a byte less", needed - 1), ("the two limits without the reserve", needed - reserve)):
            with self.subTest(label):
                self.refused_for_memory(memory=f"{value}\n")

    def test_a_docker_info_that_fails_or_answers_in_another_form_starts_nothing(self) -> None:
        needed, _ = table_checks_memory()
        big = needed * 4
        cases: dict[str, dict[str, Any]] = {
            "a blank before": {"memory": f" {big}\n"},
            "a blank after": {"memory": f"{big} \n"},
            "a carriage return": {"memory": f"{big}\r\n"},
            "a second line": {"memory": f"{big}\n{big}\n"},
            "an empty line after": {"memory": f"{big}\n\n"},
            "a sign": {"memory": f"+{big}\n"},
            "an exponent": {"memory": "1e18\n"},
            "a separator": {"memory": "99_999_999_999\n"},
            "digits of another script": {"memory": "\u0669" * 14 + "\n"},
            "21 digits": {"memory": "9" * 21 + "\n"},
            "nothing": {"memory": ""},
            "words": {"memory": f"error {PRINTED}\n"},
            "a failed exit with a good number": {"memory": f"{big}\n", "memory_code": 1},
            "a deadline": {"memory_error": TimeoutExpired("docker", 1)},
            "no program": {"memory_error": FileNotFoundError("docker")},
        }
        for label, options in cases.items():
            with self.subTest(label):
                self.refused_for_memory(**options)

    def test_every_resource_holds_the_run_token_and_is_registered_before_it_is_made_and_all_are_removed_and_read_back(self) -> None:
        world = TableChecksWorld(self)
        done = self.run_main(world)
        self.assertEqual((0, "pass", run_minimal.CLEAN), (done.code, done.record["outcome"], done.record["cleanup"]), done.failed())
        self.assert_registered_before_made(world.made)
        self.assertEqual({"network", "volume", "container", "folder"}, {entry.kind for entry in done.entries})
        self.assertEqual({}, self.engine.held)
        self.assertEqual([], [entry.name for entry in done.entries if entry.kind == "folder" and Path(entry.name).exists()])
        self.assertEqual({"record.json", "retention.json", "log.txt", "table_checks.py.txt", "registry.jsonl", "journal.jsonl"}, done.names)
        self.assertNotIn(PRINTED, done.text + done.log + done.printed)

    def test_a_resource_of_another_table_checks_run_is_never_removed(self) -> None:
        other = "p4-checks-ffffffff-nessie"
        self.engine.add("container", other, f"{run_registry.RUN_LABEL}=ffffffff")
        self.engine.add("volume", "p4-checks-warehouse", "someone=else")
        done = self.run_main(TableChecksWorld(self))
        self.assertEqual((0, "pass"), (done.code, done.record["outcome"]), done.failed())
        self.assertEqual({("container", other), ("volume", "p4-checks-warehouse")}, set(self.engine.held))
        self.assertEqual([], [name for name in self.engine.removed() if name in (other, "p4-checks-warehouse")])

    def test_a_job_past_its_deadline_stops_the_run_and_the_one_cleanup_removes_its_container(self) -> None:
        """Design M4: no removal in the middle of the run; the run's one cleanup, after the launch settled, removes the container by its exact name."""
        replies: list[int] = []
        world = TableChecksWorld(self, deadline=True)
        done = self.run_main(world, replies=replies)
        self.assertEqual([], replies, "no reply goes on to a later scenario")
        self.assertEqual((1, "fail", run_minimal.CLEAN), (done.code, done.record["outcome"], done.record["cleanup"]))
        self.assertEqual({}, self.engine.held)
        self.assertIn(run_minimal.STEPS_CASE, done.failed())

    def test_a_job_past_its_deadline_whose_container_is_not_proven_gone_stops_the_run_which_fails_and_is_not_clean(self) -> None:
        replies: list[int] = []
        done = self.run_main(TableChecksWorld(self, deadline=True, survives=True), replies=replies)
        self.assertEqual([], replies, "no reply goes on to a later scenario")
        self.assertEqual((1, "fail", run_minimal.LEFT), (done.code, done.record["outcome"], done.record["cleanup"]))
        self.assertIn(run_minimal.STEPS_CASE, done.failed())

    def test_a_client_that_a_signal_ended_stops_the_run_and_the_one_cleanup_removes_its_container(self) -> None:
        for number in (-9, -15, -2):
            with self.subTest(signal=number):
                self.setUp()
                world = TableChecksWorld(self, signal=number)
                done = self.run_main(world)
                self.assertEqual(1, len(world.spark), "no launch follows a launch whose client a signal ended")
                self.assertEqual({}, self.engine.held)
                self.assertEqual((1, "fail", run_minimal.CLEAN), (done.code, done.record["outcome"], done.record["cleanup"]))

    def test_a_signalled_client_s_container_that_is_not_proven_gone_stops_the_run_before_any_other_launch(self) -> None:
        replies: list[int] = []
        world = TableChecksWorld(self, signal=-9, survives=True)
        done = self.run_main(world, replies=replies)
        self.assertEqual((1, [], "fail", run_minimal.LEFT), (len(world.spark), replies, done.record["outcome"], done.record["cleanup"]))
        self.assertIn(run_minimal.STEPS_CASE, done.failed())

    def test_a_network_that_cannot_be_made_stops_the_run_before_any_command_names_it(self) -> None:
        world = TableChecksWorld(self)
        made = world.run_command

        def refused(program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
            if arguments[:2] == ["network", "create"]:
                return SimpleNamespace(returncode=1, stdout=PRINTED, stderr="")
            return made(program, arguments, **options)

        world.run_command = refused  # type: ignore[method-assign]
        done = self.run_main(world)
        self.assertEqual((1, "fail"), (done.code, done.record["outcome"]))
        self.assertEqual([], world.spark)
        self.assertNotIn(PRINTED, done.text + done.log + done.printed)

    def test_an_only_name_that_no_scenario_holds_refuses_the_run_before_anything_is_made(self) -> None:
        out = io.StringIO()
        with (
            listed_classes(),
            mock.patch.object(run_record, "ROOT", self.root),
            mock.patch.object(self.module, "ROOT", self.root),
            mock.patch.object(self.module, "run_command", side_effect=AssertionError("a command ran")),
            mock.patch.object(run_registry, "local_docker", side_effect=AssertionError("Docker was asked")),
            contextlib.redirect_stderr(out),
        ):
            code = self.module.main(["--only", "c1_clean,f99_not_a_scenario"])
        self.assertEqual(2, code)
        self.assertEqual(self.module.UNKNOWN_SCENARIO, out.getvalue())
        self.assertFalse((self.root / "runs").exists())

    def stand_in_scenarios(self) -> tuple[Any, list[Any]]:
        """The scenarios over small stand-in files, whose development cases are 303 and 404."""
        acceptance = object.__new__(self.module.Acceptance)
        files = {
            "clinical_data.csv": "caseid,subjectid,age\n101,1,50\n303,3,78\n404,4,61\n909,9,40\n",
            "lab_data.csv": "caseid,result\n101,2\n101,2\n404,7\n404,7\n",
            "track_list.csv": "caseid,tname,tid\n101,BIS/BIS,a\n303,Solar8000/HR,b\n404,BIS/BIS,c\n",
        }
        acceptance.files, acceptance.columns = {}, {"lab_data": ["caseid", "result"]}
        for name, text in files.items():
            (self.root / name).write_text(text)
            acceptance.files[name] = self.root / name
        with mock.patch.object(run_data, "development_set", lambda _: frozenset({303, 404})):
            return acceptance, acceptance.scenarios()

    def test_the_names_that_only_accepts_are_the_names_of_the_scenarios(self) -> None:
        _, scenarios = self.stand_in_scenarios()
        self.assertEqual(list(self.module.SCENARIO_NAMES), [scenario.name for scenario in scenarios])

    def test_each_planted_row_is_of_a_development_case_chosen_from_the_files_at_run_time(self) -> None:
        _, scenarios = self.stand_in_scenarios()
        wheres = [
            (scenario.name, operation) for scenario in scenarios for operations in scenario.writes.values() for operation in operations if "where" in operation
        ]
        self.assertEqual(
            {
                "f1_key_substitution",
                "f2_non_key_substitution",
                "f8b_dropped_row",
                "f10_lab_value_changed",
                "f11_lab_duplicate_copy_dropped",
                "f12_track_id_changed",
                "f13_track_row_dropped",
                "f14_tab_in_a_track_field",
            },
            {name for name, _ in wheres},
        )
        self.assertEqual([], [name for name, operation in wheres if operation["where"]["caseid"] not in ("303", "404")])
        by_name = dict(wheres)
        self.assertEqual("910", by_name["f1_key_substitution"]["value"], "a case number that the clinical table does not hold")
        self.assertNotEqual(
            "303", by_name["f2_non_key_substitution"]["where"]["caseid"], "its age is already the planted one, so the plant would change nothing"
        )
        self.assertEqual({"caseid": "404", "result": "7"}, by_name["f10_lab_value_changed"]["where"], "the first duplicated row of a development case")
        self.assertEqual({"caseid": "404", "tname": "BIS/BIS"}, by_name["f13_track_row_dropped"]["where"])

    def test_each_spark_container_keeps_no_docker_log_and_only_the_stand_in_discards_its_error_stream_while_the_job_runs_through_the_launcher(self) -> None:
        world = TableChecksWorld(self)
        done = self.run_main(world)
        self.assertEqual(0, done.code, done.failed())
        self.assertEqual(2, len(world.spark), "the load stand-in and the job")
        stand_in, job = world.spark
        for words in world.spark:
            self.assertEqual("none", words[words.index("--log-driver") + 1])
        self.assertEqual("sh", stand_in[stand_in.index("--entrypoint") + 1])
        self.assertIn('exec python "$@" 2>/dev/null', stand_in)
        # Rule E9: the job's reply is read whole, so its error stream is not discarded: the launcher holds everything but the rows of the result table.
        self.assertEqual("python", job[job.index("--entrypoint") + 1])
        self.assertNotIn('exec python "$@" 2>/dev/null', job)
        self.assertEqual(["-m", "spark.launcher", "table_checks"], job[job.index("-m") : job.index("-m") + 3])
        self.assertIn("SPARK_WORKLOAD=bronze", job)

    def test_each_launch_has_a_launch_unique_name_read_free_before_it_and_a_taken_name_launches_nothing(self) -> None:
        """Design M4: each one-off has a fresh name; a name that does not read free refuses the launch, and the run's cleanup never names it."""
        record = run_minimal.MinimalRecord(feature="test", slug="table_checks", rerun="none", sources=(Path(str(self.module.__file__)),))
        run = run_minimal.MinimalRun(record, self.root / "runs", token=RUN)
        run.start()
        acceptance = self.module.Acceptance(run, self.root, set())
        world = TableChecksWorld(self)
        taken: list[str] = []

        def command(program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
            if arguments[:2] == ["container", "inspect"] and taken:
                return SimpleNamespace(returncode=0, stdout=f'{{"{run_registry.RUN_LABEL}":"{RUN}"}}\n', stderr="")
            return world.run_command(program, arguments, **options)

        with mock.patch.object(self.module, "run_command", command), mock.patch.object(proven_gate, "run_command", command):
            first = acceptance.one_off("writer-x", [], ["-m", "x"], 1)
            second = acceptance.one_off("writer-x", [], ["-m", "x"], 1)
            taken.append("yes")
            with self.assertRaises(admitted_launch.NameTaken):
                acceptance.one_off("writer-x", [], ["-m", "x"], 1)
        entries = run.registry.entries("container")
        self.assertEqual((0, 0, 3), (first[0], second[0], len({entry.name for entry in entries})))
        self.assertEqual([True, True, False], [run.registry.cleared(entry) for entry in entries])
        self.assertEqual(2, len(world.spark))

    def test_every_first_party_module_and_the_release_pin_that_the_job_reads_come_from_this_checkout_in_its_launch(self) -> None:
        listing = (
            "import sys\nfrom pathlib import Path\nimport spark.jobs.table_checks\nroot = Path.cwd().resolve()\n"
            "for module in list(sys.modules.values()):\n"
            "    found = getattr(module, '__file__', None)\n"
            "    if found and Path(found).resolve().is_relative_to(root) and '.venv' not in found:\n"
            "        print(Path(found).resolve().relative_to(root).as_posix())\n"
        )
        done = run_command(sys.executable, ["-B", "-c", listing], cwd=ROOT, timeout=120, check=True)
        needed = {*done.stdout.split(), "tests/fixtures/vitaldb/release.json"} - {"tests/__init__.py"}
        self.assertIn("scripts/sample/candidates.py", needed, "the job reads its staged files with the guarded reader")
        acceptance = object.__new__(self.module.Acceptance)
        acceptance.state = SimpleNamespace(token=RUN, registry=SimpleNamespace(run=RUN))
        acceptance.names = {}
        words = acceptance.spark_arguments("job", [])
        mounted = [words[index + 1].split(":") for index, word in enumerate(words) if word == "-v"]
        covered = {path.removeprefix("/opt/jobs/") for source, path, *_ in mounted if source == str(ROOT / path.removeprefix("/opt/jobs/"))}
        missing = sorted(name for name in needed if not any(name == path or name.startswith(f"{path}/") for path in covered))
        self.assertEqual([], missing, "these files would come from the image, which may hold older code")


if __name__ == "__main__":
    unittest.main()
