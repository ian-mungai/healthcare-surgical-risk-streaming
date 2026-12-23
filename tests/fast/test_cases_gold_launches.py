"""What the Silver cases and Gold dimensions runs leave in Docker (no log of a job's output, and no claim of a container that they did not start), and the
Spark image that the Gold dimensions run starts when it is given one.

The runners are Git-ignored, so each test skips when its runner is not on this machine. ``main`` runs with Docker, Nessie, the preflights and the cases stood
in: nothing runs.

Failure modes covered here:

- A Spark service of the run's Compose copy, or a one-off container of the setup, kept a log of Docker, so that what a job or a program wrote stayed in it.
- An ``up`` whose program never started was marked as sent, so the teardown claimed and removed a container of the same name and label that an earlier launch
  had left.
- A check of a given image passed on an exit 0 with no image ID in its answer, the services named the caller's tag, which can move after the check, or a
  Compose that cannot start the verified reference was found only after the first service.
- A job gave back its mode, or the word ``--branch``, in the place of the branch that it was asked for, so the next read of the catalog used that word as the
  reference.
- Gold declared only its own source for its record, so the fixed text of the Silver checks that it calls was unknown to the save, which then withheld the
  whole record of a run whose real preflight had passed.
- The Gold run called the decoder job with no closed form for its reply, so no line of it was read and the step of its tracks could never hold. The form must
  name the branch that the last attempt asked for.
- A step that passed its limit was launched again on the branch that the stalled launch may already have changed: a planted build of Gold ran twice on one
  branch, and a stand-in that changes a table could change it twice.
"""

from __future__ import annotations

import contextlib
import functools
import io
import json
import os
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

import yaml

from scripts import results
from scripts.process import TimeoutExpired
from scripts.sample.candidates import CANDIDATES_FILE, RELEASE_FILE, read_candidates
from spark.bronze.plan import MODES
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import run_data, run_minimal, run_registry
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_run_registry import Engine, SlotEngine, made_by
from tests.fast.test_runner_verified_merges import passed_checks
from tests.fast.test_silver_host_minimal import NO_LOG, no_log_driver, spark_logging

RUN_HEX = "0a1b2c3d"
IMAGE_ID = "sha256:" + "c" * 64
GOLD_SERVICES = ("spark_bronze", "spark_gold", "spark_silver")
GIVEN_TAG = "example.test/spark:moving"
GIVEN_DIGEST = "example.test/spark@sha256:" + "d" * 64
Answer = Callable[[list[str]], tuple[int, str] | None]
Step = Callable[[Any], object]


def given_image(module: ModuleType, reference: str) -> list[contextlib.AbstractContextManager[Any]]:
    """The settings of a run that is given the image ``reference`` and builds none."""
    return [mock.patch.object(module, "GIVEN_IMAGE", reference), mock.patch.object(module, "BUILT_HERE", False)]


def images_named(words: list[str]) -> set[str]:
    """The images that the Gold run's Spark services name in its Compose copy, read when a Compose command of the run is given."""
    copy = Path(words[words.index("--project-directory") + 1])
    return {str(yaml.safe_load((copy / "services" / f"{name}.yml").read_text())["services"][name]["image"]) for name in GOLD_SERVICES}


def starts_no_job(words: list[str]) -> bool:
    """The one-off that only asks Compose to start the verified image."""
    return words[:1] == ["compose"] and "run" in words and words[-2:] == ["-c", "pass"]


SKIPPED = "the runners are Git-ignored and not in this checkout"
PROJECTS = {"silver_cases": f"p6-cases-{RUN_HEX}", "gold_dimensions": f"p7-dim-{RUN_HEX}"}
PRESENT = all((ROOT / "tests" / "e2e" / f"{name}.py").is_file() for name in PROJECTS)


def stand_ins(name: str, module: ModuleType, root: Path) -> list[contextlib.AbstractContextManager[Any]]:
    """What ``main`` reads before its first Docker command, stood in: the checkout, the preflights and the pinned files."""
    if name == "silver_cases":
        return [
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(module, "planned_reference_names", lambda _: []),
            mock.patch.object(module, "preflight", lambda *_: True),
            mock.patch.object(module, "free_port", lambda taken: 61001 + len(taken)),
        ]
    pinned = ({case: {"sha256": "a" * 64, "source": str(root)} for case in module.CASES}, {"SHA256SUMS.txt": root})
    return [
        mock.patch.object(module, "checkout_state", lambda *_: ("a" * 40, "b" * 64)),
        mock.patch.object(run_data, "pinned_cases", lambda _: (frozenset(module.CASES), frozenset(module.CASES))),
        mock.patch.object(module.signals, "preflight", lambda *_: pinned),
        mock.patch.object(module.signals, "land_files", lambda *_: 0),
        mock.patch.object(module.base, "tables_match", lambda *_: True),
        mock.patch.object(module, "memory_check", lambda *_: True),
        mock.patch.object(module.base, "free_port", lambda taken: 62001 + len(taken)),
    ]


@unittest.skipUnless(PRESENT, SKIPPED)
class Launches(unittest.TestCase):
    def drive(self, name: str, seen: Callable[[list[str], Engine], object]) -> tuple[int, list[list[str]], dict[str, Any]]:
        code, commands, record, _ = self.drive_with_folder(name, seen)
        return code, commands, record

    def drive_with_folder(
        self,
        name: str,
        seen: Callable[[list[str], Engine], object],
        *,
        answer: Answer | None = None,
        settings: Callable[[ModuleType], list[contextlib.AbstractContextManager[Any]]] | None = None,
    ) -> tuple[int, list[list[str]], dict[str, Any], Path]:
        """``main`` of the runner ``name``: its exit code, every command that it gave Docker or its stand-in engine, the record and the run folder. ``seen``
        gets each command before it is answered, ``answer`` gives the exit code and output of a command that it knows (else None) and ``settings`` the
        settings of the runner's module for the run."""
        module = import_runner(name)
        base = module if name == "silver_cases" else module.base
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="launches_")))
        private_tempdir(self)
        (root / "compose").symlink_to(ROOT / "compose")
        held = SlotEngine()
        commands: list[list[str]] = []

        def command(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            words = list(arguments)
            commands.append(words)
            seen(words, held)
            launched()
            if words[:1] in (["ps"], ["container"]):
                if held.slot_command(words):
                    code, out = held(words)
                    return SimpleNamespace(returncode=code, stdout=out, stderr="")
                listed = answer(words) if answer is not None and words[:1] == ["container"] else None
                return SimpleNamespace(returncode=listed[0] if listed else 0, stdout=listed[1] if listed else "", stderr="")
            given = answer(words) if answer is not None else None
            code, out = given if given is not None else (0, "10000:10001 400\n" if "stat" in words else "")
            made_by(held, words, root / "runs", code != 0)
            return SimpleNamespace(returncode=code, stdout=out, stderr="")

        def engine(words: list[str]) -> tuple[int, str]:
            launched()
            commands.append(words)
            return held(words)

        def cases(run: Any) -> None:
            """The cases stood in: one one-off of a Spark service."""
            run.stack.write_spec({})
            run.stack.stand_in("unmark", "a-branch")

        patches: list[contextlib.AbstractContextManager[Any]] = [
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN_HEX)),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(base, "run_command", command),
            mock.patch.object(run_registry, "local_docker", lambda _: engine),
            # The run's scratch folders under the test's own root: a folder that a run keeps (rule M4.1(d)) is no other test's.
            mock.patch.object(tempfile, "tempdir", str(root)),
            mock.patch.object(module, "cases", cases),
            mock.patch.object(base.NessieClient, "initialise", lambda *_: True),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
            *stand_ins(name, module, root),
            *(settings(module) if settings is not None else []),
        ]
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            code = module.main()
        (folder,) = (root / "runs").iterdir()
        return code, commands, dict(json.loads((folder / "record.json").read_text())), folder

    def test_no_spark_service_and_no_one_off_of_the_setup_keeps_a_log(self) -> None:
        for name in PROJECTS:
            with self.subTest(runner=name):
                jobs: list[object] = []
                one_offs: list[list[str]] = []

                def seen(words: list[str], _: Engine, jobs: list[object] = jobs, one_offs: list[list[str]] = one_offs) -> None:
                    if words[:1] == ["compose"] and "run" in words:
                        jobs.append(spark_logging(words))
                    elif words[:1] == ["run"]:
                        one_offs.append(words)

                _, _, record = self.drive(name, seen)
                self.assertTrue(jobs and one_offs, record["observations"])
                self.assertEqual([NO_LOG] * len(jobs), jobs)
                self.assertEqual([], [words for words in one_offs if not no_log_driver(words)])

    def test_an_up_whose_program_never_started_claims_no_container_of_its_name(self) -> None:
        for name, project in PROJECTS.items():
            with self.subTest(runner=name):
                left = f"{project}-postgres-1"

                def seen(words: list[str], held: Engine, left: str = left, project: str = project) -> None:
                    if "up" in words and words[-1] == "postgres":
                        # An earlier launch's container of the same name and label is there; this command sends nothing.
                        held.add("container", left, f"{run_registry.COMPOSE_LABEL}={project}")
                        raise FileNotFoundError("program not found on PATH: docker")

                code, commands, record = self.drive(name, seen)
                self.assertEqual(1, code, record["observations"])
                self.assertTrue([words for words in commands if "up" in words and words[-1] == "postgres"], record["observations"])
                self.assertEqual([], [words for words in commands if "rm" in words and left in words])


@unittest.skipUnless(PRESENT, SKIPPED)
class GoldGivenImage(unittest.TestCase):
    def given(self, reference: str, inspected: str = f"{IMAGE_ID}\n", start_code: int = 0) -> tuple[int, list[list[str]], set[str], dict[str, Any]]:
        """The Gold run given ``reference``: its exit code, its commands, the images that its Compose copy's Spark services named at each Compose command
        and its record. ``inspected`` answers ``docker image inspect`` and ``start_code`` is the exit of the one-off that only starts the image."""
        named: set[str] = set()

        def seen(words: list[str], _: Engine) -> None:
            if words[:1] == ["compose"]:
                named.update(images_named(words))

        def answer(words: list[str]) -> tuple[int, str] | None:
            if words[:2] == ["image", "inspect"] and "{{.Id}}" in words:
                return 0, inspected
            return (start_code, "") if starts_no_job(words) else None

        launches = Launches(methodName="drive")
        self.addCleanup(launches.doCleanups)
        code, commands, record, _ = launches.drive_with_folder("gold_dimensions", seen, answer=answer, settings=lambda module: given_image(module, reference))
        return code, commands, named, record

    def test_an_image_check_whose_answer_is_not_one_full_sha256_id_starts_no_container(self) -> None:
        for label, inspected in (
            ("blank", ""),
            ("a line end only", "\n"),
            ("a short ID", "sha256:abc\n"),
            ("two IDs", f"{IMAGE_ID}\n{IMAGE_ID}\n"),
            ("another text", "<no value>\n"),
        ):
            with self.subTest(answer=label):
                code, commands, _, record = self.given(GIVEN_TAG, inspected=inspected)
                self.assertEqual(1, code, record["observations"])
                self.assertEqual([], [words for words in commands if words[:1] in (["compose"], ["run"]) or words[:2] == ["volume", "create"]])

    def test_the_services_and_the_one_offs_name_the_inspected_id_and_never_the_caller_s_tag(self) -> None:
        _, commands, named, record = self.given(GIVEN_TAG)
        one_offs = [words for words in commands if words[:1] == ["run"]]
        self.assertTrue(one_offs and named, record["observations"])
        self.assertEqual({IMAGE_ID}, named)
        self.assertEqual([], [words for words in one_offs if IMAGE_ID not in words])
        self.assertEqual([["image", "inspect", "--format", "{{.Id}}", GIVEN_TAG]], [words for words in commands if GIVEN_TAG in words])

    def test_a_digest_reference_is_named_by_its_digest(self) -> None:
        _, commands, named, record = self.given(GIVEN_DIGEST)
        one_offs = [words for words in commands if words[:1] == ["run"]]
        self.assertTrue(one_offs and named, record["observations"])
        self.assertEqual({GIVEN_DIGEST}, named)
        self.assertEqual([], [words for words in one_offs if GIVEN_DIGEST not in words])

    def test_a_compose_that_cannot_start_the_verified_image_fails_the_run_before_its_first_service(self) -> None:
        code, commands, _, record = self.given(GIVEN_TAG, start_code=125)
        starts = [words for words in commands if starts_no_job(words)]
        self.assertEqual(1, code, record["observations"])
        self.assertEqual([True], [{"--no-deps", "never"} <= set(words) for words in starts])
        self.assertEqual([], [words for words in commands if words[:1] == ["compose"] and "up" in words])

    def test_a_given_image_that_starts_goes_on_to_the_first_service(self) -> None:
        _, commands, _, record = self.given(GIVEN_TAG)
        order = ["start" if starts_no_job(words) else "up" for words in commands if starts_no_job(words) or (words[:1] == ["compose"] and "up" in words)]
        self.assertEqual(["start", "up"], order[:2], record["observations"])


def job_stack(case: unittest.TestCase, name: str) -> tuple[ModuleType, Any]:
    """The stack of the runner ``name`` over a temporary folder, with no registry: its job launches mark nothing."""
    module = import_runner(name)
    folder = Path(case.enterContext(tempfile.TemporaryDirectory(prefix="job_steps_")))
    (folder / "data").mkdir()
    record = run_minimal.MinimalRecord(feature="test", slug=name, rerun="none", sources=(Path(str(module.__file__)),))
    kind = module.GoldStack if name == "gold_dimensions" else module.Stack
    return module, kind(folder / "compose", PROJECTS[name], folder / "data", record)


def launches_of(case: unittest.TestCase, name: str, *, stalls: int = 0) -> tuple[Any, list[list[str]]]:
    """The stack of ``job_stack`` with the one Spark slot stood in, and the list of the commands that it launched. The first ``stalls`` launches pass their
    limit; every later one exits 0."""
    module, stack = job_stack(case, name)
    base = module if name == "silver_cases" else module.base
    launched_commands: list[list[str]] = []

    def launch(_: object, command: list[str], timeout: float, **__: object) -> tuple[int, str, str]:
        launched_commands.append(command)
        if len(launched_commands) <= stalls:
            raise TimeoutExpired("docker", timeout)
        return 0, "", ""

    case.enterContext(mock.patch.object(base, "launch_in_slot", launch))
    case.enterContext(mock.patch.object(base, "require_no_job", lambda _: None))
    return stack, launched_commands


@unittest.skipUnless(PRESENT, SKIPPED)
class ReturnedBranch(unittest.TestCase):
    def build(self, stack: Any, retry: Callable[[], tuple[str, str]] | None = None) -> str:
        return str(stack.gold("build", "asked-branch", base_branch="trunk", retry=retry)[2])

    def decode(self, stack: Any, retry: Callable[[], tuple[str, str]] | None = None) -> str:
        arguments = ["-m", "spark.jobs.bronze_decode", "--branch", "asked-branch", "--base", "trunk"]
        return str(stack.job(arguments, retry=retry)[2])

    def test_a_job_gives_back_the_branch_that_it_was_asked_for(self) -> None:
        for label, call in (("a gold build", self.build), ("the decoder job", self.decode)):
            with self.subTest(job=label):
                stack, _ = launches_of(self, "gold_dimensions")
                self.assertEqual("asked-branch", call(stack))

    def test_a_rerun_gives_back_the_new_branch_that_it_was_asked_for(self) -> None:
        for label, call in (("a gold build", self.build), ("the decoder job", self.decode)):
            with self.subTest(job=label):
                stack, commands = launches_of(self, "gold_dimensions", stalls=1)
                self.assertEqual("new-branch", call(stack, retry=lambda: ("asked-branch", "new-branch")))
                self.assertEqual([True, False], ["asked-branch" in command for command in commands])


@unittest.skipUnless(PRESENT, SKIPPED)
class StalledStep(unittest.TestCase):
    def test_a_stalled_step_that_changes_something_and_has_no_new_branch_is_launched_once_and_fails_the_run(self) -> None:
        writes: tuple[tuple[str, str, Step], ...] = (
            ("silver_cases", "a stand-in that changes a property", lambda stack: stack.stand_in("unmark", "a-branch")),
            ("silver_cases", "a stand-in that changes a value", lambda stack: stack.stand_in("set_value", "a-branch")),
            ("silver_cases", "a build with an argument of no known name", lambda stack: stack.job(["-m", "spark.jobs.silver_cases", "build", "--branch", "b"])),
            ("gold_dimensions", "a Gold edit of a source table", lambda stack: stack.stand_in("gold_grow", "a-branch")),
            ("gold_dimensions", "a Gold build with no new branch", lambda stack: stack.gold("build", "a-branch", base_branch="trunk")),
        )
        for runner, label, step in writes:
            with self.subTest(step=label):
                stack, commands = launches_of(self, runner, stalls=1)
                with self.assertRaises(RuntimeError):
                    step(stack)
                self.assertEqual(1, len(commands))

    def test_a_stalled_step_that_only_reads_is_launched_again(self) -> None:
        reads: tuple[tuple[str, str, Step], ...] = (
            ("silver_cases", "the facts of the stand-in tables", lambda stack: stack.stand_in("facts", "a-branch")),
            ("silver_cases", "the dump of the written tables", lambda stack: stack.stand_in("dump", "a-branch")),
            ("gold_dimensions", "the dump of the dimensions", lambda stack: stack.stand_in("gold_dump", "a-branch")),
            ("gold_dimensions", "the digest of the dimensions", lambda stack: stack.stand_in("gold_digest", "a-branch")),
            ("gold_dimensions", "a Gold verify", lambda stack: stack.gold("verify", "a-branch")),
        )
        for runner, label, step in reads:
            with self.subTest(step=label):
                stack, commands = launches_of(self, runner, stalls=1)
                step(stack)
                self.assertEqual(2, len(commands))

    def gold_run(self, stack: Any) -> SimpleNamespace:
        """What the planted builds of the Gold run read of it, with every catalog head alike and each new branch named by its label and its number."""
        module = import_runner("gold_dimensions")
        numbers = iter(range(1, 100))
        run = SimpleNamespace(gold=stack, stack=stack, record=stack.record, trunk="trunk", registry=SimpleNamespace(run=RUN_HEX))
        run.head = lambda _: "h"
        run.name = lambda label: f"{label}-{next(numbers)}"
        run.retried = functools.partial(module.base.Run.retried, run)
        return run

    def branches(self, commands: list[list[str]]) -> list[str]:
        return [command[command.index("--branch") + 1] for command in commands if "--branch" in command]

    def test_a_stalled_planted_build_of_gold_runs_again_on_a_new_branch(self) -> None:
        module = import_runner("gold_dimensions")
        builds: tuple[tuple[str, Callable[[Any], object]], ...] = (
            ("a refused build", lambda run: module.GoldRun.refused_from(run, "a planted fault", "planted-1", "source", ["a_code"])),
            ("a missing base branch", lambda run: module.GoldRun.bounded(run)),
        )
        for label, call in builds:
            with self.subTest(build=label):
                stack, commands = launches_of(self, "gold_dimensions", stalls=1)
                stack.spark_containers = lambda: []
                call(self.gold_run(stack))
                first, second = self.branches(commands)[:2]
                self.assertNotEqual(first, second)


@unittest.skipUnless(PRESENT, SKIPPED)
class GoldSilverEvidence(unittest.TestCase):
    def pinned_files(self, folder: Path) -> tuple[dict[str, str], dict[str, str]]:
        """A folder with a file of each name that the real Silver checks of Gold read, each table of its pinned size, as the settings that name it; and the
        pinned SHA-256 of each file by its name, which the hashing stand-in gives."""
        release = json.loads(RELEASE_FILE.read_text())
        tables = {item["key"].rsplit("/", 1)[-1]: item for item in release["tables"]}
        digests = {name: item["sha256"] for name, item in tables.items()} | {"SHA256SUMS.txt": release["checksum_list"]["sha256"]}
        digests |= {f"{item.case:04d}.vital": item.sha256 for item in read_candidates(CANDIDATES_FILE) if item.case in import_runner("silver_signals").CASES}
        (folder / "vital_files").mkdir()
        for name in digests:
            (folder / "vital_files" / name if name.endswith(".vital") else folder / name).touch()
        for name, item in tables.items():
            os.truncate(folder / name, item["size_bytes"])
        clinical, lab = (str(folder / name) for name in tables)
        return {"LANDED_CACHE": str(folder), "CLINICAL_CSV": clinical, "LAB_CSV": lab}, digests

    def test_a_run_whose_real_silver_checks_pass_saves_its_record_with_them(self) -> None:
        given, digests = self.pinned_files(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gold_pins_"))))

        def hashed(path: Path) -> str:
            return str(digests.get(path.name, "unknown"))

        def real_checks(module: ModuleType) -> list[contextlib.AbstractContextManager[Any]]:
            """The runner's own preflight of the case files and its table check, which the drive otherwise stands in, with the hashing stood in."""
            return [
                mock.patch.dict(os.environ, given),
                mock.patch.object(module.signals, "preflight", module.signals.preflight),
                mock.patch.object(module.base, "tables_match", module.base.tables_match),
                mock.patch.object(module.signals, "file_sha256", hashed),
                mock.patch.object(module.base, "file_sha256", hashed),
                # Every file that the real preflight accepted counts as landed; the checksum list is read where it is.
                mock.patch.object(module.signals, "land_files", lambda _, __, paths: len(paths) - 1),
            ]

        def answer(words: list[str]) -> tuple[int, str] | None:
            return (0, f"{10**13}\n") if words[:1] == ["info"] else None

        launches = Launches(methodName="drive")
        self.addCleanup(launches.doCleanups)
        _, _, record, _ = launches.drive_with_folder("gold_dimensions", lambda *_: None, answer=answer, settings=real_checks)
        held = {item["case"] for item in record["observations"] if item["passed"]}
        self.assertNotIn(run_minimal.FORM_CASE, [item["case"] for item in record["observations"]])
        self.assertLessEqual({"the case files", "preflight", "a published table (source)", "first start"}, held, record["observations"])


DECODER_CASE = "Bronze tracks from the decoder job"
A_HASH = "e" * 64


def decoder_document(branch: str, base: str) -> dict[str, object]:
    """A reply of the decoder job for ``branch`` and ``base`` in its closed form, with the tracks written."""
    return {
        "branch": branch,
        "branch_hash": A_HASH,
        "base": base,
        "cases": [],
        "manifest": {"key": "a-key", "version_id": "a-version", "sha256": A_HASH},
        "tables": {"tracks": {"snapshot_id": 1, "rows": 1, "checksum": "1", "duplicate_keys": 0}},
        "parallelism": 1,
        "passes": MODES[0],
        "seconds": {"total": 1.0},
        "memory_limit_mib": 1,
        "container_peak_mib": None,
        "largest_worker_peak_mib": 1,
        "library_reads": {},
        "versions": {"spark": "4.1.4", "python": "3.12.0"},
        "uid": 1,
        "checked_hash": A_HASH,
        "passed": True,
        "checks": passed_checks(),
    }


@unittest.skipUnless(PRESENT, SKIPPED)
class GoldDecoderStep(unittest.TestCase):
    def decoded(self, *, stalls: int = 0, named: Callable[[list[str]], str] = lambda asked: asked[-1]) -> tuple[list[str], list[str], list[bool]]:
        """The setup of the Gold run up to its decoder step, with the steps before it stood in: the branches that the decoder's launches asked for, the
        branches that the run merged after them and whether the step held. The first ``stalls`` launches pass their limit; the next prints the decoder's reply
        for the branch that ``named`` picks of those asked."""
        module, stack = job_stack(self, "gold_dimensions")
        asked: list[str] = []
        merged: list[str] = []

        def launch(_: object, command: list[str], timeout: float, **__: object) -> tuple[int, str, str]:
            asked.append(command[command.index("--branch") + 1])
            if len(asked) <= stalls:
                raise TimeoutExpired("docker", timeout)
            return 0, "RESULT " + json.dumps(decoder_document(named(asked), "trunk")) + "\n", results.line("exited_0")

        def merge(branch: str, *_: object, **__: object) -> str:
            merged.append(branch)
            return A_HASH

        numbers = iter(range(1, 100))
        run = SimpleNamespace(stack=stack, record=stack.record, trunk="trunk", sources=(Path("clinical"), Path("lab")), merge=merge)
        run.nessie = SimpleNamespace(create_branch=lambda *_: None)
        run.head = lambda _: A_HASH
        run.name = lambda label: f"{label}-{next(numbers)}"
        run.retried = functools.partial(module.base.Run.retried, run)
        run.staged = contextlib.nullcontext
        run.build = lambda *_, **__: (1, {}, "silver", 0.0)
        stack.stand_in = lambda _, branch, **__: (0, {}, branch, 0.0)
        stack.split = lambda branch, *_, **__: (0, {"branch_hash": A_HASH}, branch, 0.0)
        with (
            mock.patch.object(module, "lab_rows_of", lambda *_: 1),
            mock.patch.object(module.base, "loader_answered", lambda *_: True),
            mock.patch.object(module.base, "split_answered", lambda *_: True),
            mock.patch.object(module.base, "launch_in_slot", launch),
            mock.patch.object(module.base, "require_no_job", lambda _: None),
        ):
            module.GoldRun.setup(run)
        held = [item.passed for item in stack.record.observations if item.case == DECODER_CASE]
        return asked, [branch for branch in merged if branch in asked], held

    def test_the_reply_of_the_decoder_for_the_asked_branch_is_read_and_that_branch_is_merged(self) -> None:
        for label, stalls in (("the first attempt", 0), ("a rerun on a new branch", 1)):
            with self.subTest(attempt=label):
                asked, merged, held = self.decoded(stalls=stalls)
                self.assertEqual(stalls + 1, len(set(asked)))
                self.assertEqual([True], held)
                self.assertEqual([asked[-1]], merged)

    def test_a_reply_that_names_the_branch_of_the_stalled_attempt_merges_nothing(self) -> None:
        asked, merged, held = self.decoded(stalls=1, named=lambda asked: asked[0])
        self.assertEqual((2, [], [False]), (len(set(asked)), merged, held))


if __name__ == "__main__":
    unittest.main()
