"""The patient split, the reconciliation and the Bronze clinical and laboratory runners take their pinned public inputs only from their own run folder,
copied there from the content-addressed data cache or downloaded there.

The runners are Git-ignored, so each case skips a runner that is not on this machine. Docker, Nessie and the publisher are stand-ins: nothing runs and nothing
is downloaded (``tests/fast/stand_in_data_cache.py``). Each run here goes through the runner's own ``main`` up to the first step after its inputs are staged,
and then through its own teardown and read-back.

Failure modes covered here (written before the code):

- A run reads its inputs from the cache folder, or writes, renames, deletes or cleans anything there: a fill, a download folder, a rename, a cleanup record or
  a read-back of the cache. Each run copies each pinned file that it needs into its own run folder and takes its inputs only from there; the cache folder is
  byte-identical after every run, also a failed or an interrupted one, no write call reaches it, and the run's cleanup removes only its own folder.
- A run judges the cache's state: a name that the fill did not make, a folder that a killed fill left, a link or a case variant makes the run fail or its
  cleanup read as not clean. A run never looks at those names; its cleanup is clean when its own folder is gone.
- An error is read as a pass based on the cache (the last review's findings: an error while the setting is resolved, an error of an open or a read, a
  case-variant folder) or a corrupted cache file is used. Each is a miss, and the run downloads that file into its own folder.
- A failed download goes on to start Docker, or is printed with a value. The run saves a failing observation of fixed text and starts nothing.
- A runner that has the owner's own input (``CLINICAL_CSV``, ``BRONZE_DATA_DIR``, ``LANDED_CACHE``, ``SIGNAL_CASE_CACHE``, ``CLINICAL_FILE``, ``LAB_FILE``)
  stages or looks up the cache for it. The owner's inputs are chosen first and read as before; the run stages only what the owner did not name.
- The cache is configured, staged or filled at import, or a refused setting stops the import or the run. Nothing happens at import, and a refused setting
  means no cache: every file is downloaded into the run folder.
- An explicit input is checked against the first or the last of two pins, or by its SHA-256 alone. Every check takes the one pin that the validators accept
  and compares both the size and the SHA-256.
- A table or a folder of copies is bound into a container whose Spark user cannot read it, or an error while that folder is read (a kind, a listing) reads as
  readable. The reconciliation refuses such a table before it is bound, and the Bronze run refuses a folder that is not readable or cannot be read in full
  before anything starts.
- The reconciliation reads an error as "not inside the repository" or a dangling name of the owner's folder as an absent file and takes another folder's
  copy. Both refuse.
"""

from __future__ import annotations

import ast
import contextlib
import errno
import hashlib
import io
import itertools
import json
import os
import shutil
import stat
import symtable
import sys
import tempfile
import unittest
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.sample import publisher
from scripts.sample.candidates import RELEASE_FILE, Candidate, case_key
from scripts.sample.publisher import CLINICAL_KEY, LAB_KEY
from scripts.sample.split import is_development
from tests.e2e import run_record
from tests.fast import data_cache, proven_gate, reconcile_sample, run_data, run_minimal, run_registry
from tests.fast.runner_import import E2E, import_runner, present, safe_execute
from tests.fast.stand_in_data_cache import StandInCache, body_of, isolated, pin_of
from tests.fast.test_data_cache import entry_kind_failure, failing_lookup, no_write_reaches

SKIPPED = "the untracked runner is not on this machine"
CASE = "pinned inputs"
SETTINGS = ("VITALDB_DATA_CACHE", "CLINICAL_CSV", "BRONZE_DATA_DIR", "LANDED_CACHE", "SIGNAL_CASE_CACHE", "CLINICAL_FILE", "LAB_FILE", "ONLY")
REFUSED = "relative/vitaldb"
RECORDINGS = tuple(data_cache.recording(case) for case in reconcile_sample.CASES)


def minimal(module: Any, slug: str) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug=slug, rerun="none", sources=(Path(module.__file__),))


def texts_are_the_runners_own(module: Any, record: Any) -> bool:
    """Whether the case, the step and the expectation of every observation are string constants of the runner's source (the form that a saved record needs)."""
    literals = run_minimal.literals_of((Path(module.__file__),))
    return all(text in literals for item in record.observations for text in (item.case, item.step, item.expected))


@contextlib.contextmanager
def settings(**given: str) -> Iterator[None]:
    """The environment with none of the owner's input settings, and then the given ones."""
    kept = {key: value for key, value in os.environ.items() if key not in SETTINGS}
    with mock.patch.dict(os.environ, {**kept, **given}, clear=True):
        yield


@contextlib.contextmanager
def fresh(name: str, **given: str) -> Iterator[Any]:
    """The runner executed as a new module under the given settings only, so that its defaults show. The environment stays as given while the block runs."""
    with settings(**given):
        module = safe_execute(E2E / f"{name}.py", f"data_cache_probe_{name}")
        try:
            yield module
        finally:
            sys.modules.pop(f"data_cache_probe_{name}", None)


def write(path: Path, body: bytes, mode: int = 0o644) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    path.chmod(mode)
    return path


@contextlib.contextmanager
def interrupted_reads(paths: set[str]) -> Iterator[None]:
    """Every ``os.read`` of a descriptor that ``os.open`` gave for one of ``paths`` is cut off by an interrupt, as by Ctrl-C."""
    real_open, real_read = os.open, os.read
    opened: set[int] = set()

    def watched(path: Any, *arguments: Any, **options: Any) -> int:
        descriptor = real_open(path, *arguments, **options)
        if not isinstance(path, int) and os.fspath(path) in paths:
            opened.add(descriptor)
        return descriptor

    def interrupted(descriptor: int, size: int) -> bytes:
        if descriptor in opened:
            opened.discard(descriptor)
            raise KeyboardInterrupt
        return real_read(descriptor, size)

    def closed(descriptor: int) -> None:
        opened.discard(descriptor)
        real_close(descriptor)

    real_close = os.close
    with mock.patch.object(os, "open", watched), mock.patch.object(os, "read", interrupted), mock.patch.object(os, "close", closed):
        yield


REAL_RUN_CACHE = data_cache.run_cache
REAL_SYMLINK = os.symlink


def admitted_in(case: unittest.TestCase, held: StandInCache, folder: Path) -> Path:
    """``folder``, admitted as a scratch folder of a run placed with the stand-in cache, so that a runner's staging into it uses that cache."""
    data_cache.admit(folder, data_cache.Placement(held.folder, held.folder, folder.parent, None))
    case.addCleanup(data_cache.ADMITTED.pop, folder, None)
    return folder


def linked_runs(target: Path) -> Callable[[run_minimal.MinimalRun], None]:
    """``MinimalRun.start`` with the run's ``runs`` folder replaced by a link to ``target`` (made beside it, by the real ``os.symlink``, since the test's
    write guard counts a link to the cache as a write in it), before the real start checks it."""
    real = run_minimal.MinimalRun.start

    def start(run: run_minimal.MinimalRun) -> None:
        link = run.runs.with_name("runs_link")
        if not os.path.lexists(link):
            REAL_SYMLINK(target, link)
        run.runs = link
        real(run)

    return start


def real_run_cache(held: StandInCache) -> contextlib.ExitStack:
    """The run's real cache lookup (``data_cache.run_cache`` and the setting) for the stand-in cache's folder, with its stand-in pins and reads; the folder of
    the stand-in lies in the temporary folder, which the lookup otherwise refuses. The run's own temporary folder is a folder beside the cache, since a run
    whose temporary folder holds the cache refuses."""
    run_temporary = held.root / "run_temporary"
    run_temporary.mkdir(exist_ok=True)
    stack = contextlib.ExitStack()
    stack.enter_context(mock.patch.object(data_cache, "temporary_root", lambda: run_temporary))
    stack.enter_context(mock.patch.object(data_cache, "run_cache", REAL_RUN_CACHE))
    stack.enter_context(mock.patch.object(data_cache, "refused_roots", lambda: ()))
    stack.enter_context(mock.patch.object(data_cache, "real_pin", pin_of))
    stack.enter_context(mock.patch.object(data_cache, "fetch_pinned", held.read))
    return stack


class Halt(Exception):
    """The stand-in of the first step after a run's inputs are staged: the run stops there, and its teardown and read-back run."""


@dataclass
class Ran:
    """What one run of a runner's ``main`` left: its exit code, its record (empty when the run made no folder under ``runs/``), the files of its own folders at
    the step after the staging (by their path in the folder), the folders it made, its standard error, and the "pinned inputs" observations."""

    code: int
    record: dict[str, Any]
    staged: dict[str, bytes]
    folders: list[Path]
    error: str = ""

    @property
    def pinned(self) -> list[dict[str, Any]]:
        return [item for item in self.record.get("observations", []) if item["case"] == CASE]


class RunnerCases:
    """The cases that every runner meets. ``run`` runs the runner's ``main`` with the given settings; ``wanted`` are the files that it stages, at their path
    in its own folders."""

    RUNNER = ""
    wanted: dict[str, str] = {}
    assertEqual: Callable[..., None]
    assertTrue: Callable[..., None]
    assertFalse: Callable[..., None]
    assertNotIn: Callable[..., None]
    assertNotEqual: Callable[..., None]
    subTest: Callable[..., Any]
    enterContext: Callable[..., Any]

    def setUp(self) -> None:
        # No fast test reads the publisher: a read that a stand-in does not take fails the test.
        self.enterContext(mock.patch.object(publisher, "run_command", side_effect=AssertionError("a publisher read in a fast test")))

    def run_main(self, **given: str) -> Ran:
        raise NotImplementedError

    def runner_run(self, patches: list[Any], at_stage: Callable[[], None] | None, module: Any = None, **given: str) -> Ran:
        """Run the runner's ``main`` (of ``module``, else the imported runner) under ``patches``, recording the files of every folder of the run when
        ``at_stage`` is reached (it raises ``Halt`` or returns)."""
        module = import_runner(self.RUNNER) if module is None else module
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix=f"{self.RUNNER}_cache_main_"))).resolve()
        folders: list[Path] = []
        staged: dict[str, bytes] = {}
        real = run_registry.scratch_folder

        def scratch(registry: Any, prefix: str, **options: Any) -> Path:
            folders.append(real(registry, prefix, **options))
            return folders[-1]

        def capture() -> None:
            for folder in folders:
                staged.update({path.relative_to(folder).as_posix(): path.read_bytes() for path in sorted(folder.rglob("*")) if path.is_file()})
            if at_stage is not None:
                at_stage()

        error = io.StringIO()
        with contextlib.ExitStack() as stack:
            stack.enter_context(settings(**given))
            stack.enter_context(mock.patch.object(module, "ROOT", root))
            stack.enter_context(mock.patch.object(run_record, "ROOT", root))
            stack.enter_context(mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64)))
            stack.enter_context(mock.patch.object(run_minimal, "new_names", lambda *_: True))
            stack.enter_context(mock.patch.object(run_registry, "scratch_folder", scratch))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            stack.enter_context(contextlib.redirect_stderr(error))
            for patch in patches(module, capture):  # type: ignore[operator]
                stack.enter_context(patch)
            code = module.main()
        saved = sorted((root / "runs").iterdir()) if (root / "runs").is_dir() else []
        record = json.loads((saved[0] / "record.json").read_text()) if saved else {}
        self.assertTrue(len(saved) <= 1)
        return Ran(code, record, staged, folders, error.getvalue())

    def expected(self) -> dict[str, bytes]:
        return {path: body_of(relative) for path, relative in self.wanted.items()}

    def staged_and_clean(self, ran: Ran, held: StandInCache, came_from_cache: bool) -> None:
        """The run staged each wanted file, with its pinned bytes, in its own folder, recorded one passing observation of fixed text, and its own folders are
        gone after its cleanup, which reads clean."""
        given, expected = {path: body for path, body in ran.staged.items() if path in self.wanted}, self.expected()
        self.assertEqual([], sorted(path for path in expected if given.get(path) != expected[path]), "a file is not staged with its pinned bytes")
        self.assertEqual([True], [item["passed"] for item in ran.pinned], "the run did not go as wanted")
        self.assertTrue(str(held.root) not in json.dumps(ran.record), "a path of this computer is in the saved record")
        self.assertTrue(ran.folders and not any(folder.exists() for folder in ran.folders))
        self.assertEqual(run_minimal.CLEAN, ran.record["cleanup"])
        self.assertEqual(sorted(set(self.wanted.values())) if not came_from_cache else [], sorted(held.asked))

    def test_a_filled_cache_gives_the_run_checked_copies_in_its_own_folder_downloads_nothing_and_stays_byte_identical(self) -> None:
        held = isolated(self)  # type: ignore[arg-type]
        held.fill(*set(self.wanted.values()))
        before = held.snapshot()
        with no_write_reaches(held.folder) as calls:
            ran = self.run_main()
        self.staged_and_clean(ran, held, came_from_cache=True)
        self.assertEqual(([], before), (calls, held.snapshot()))

    def test_an_empty_or_missing_cache_is_a_miss_and_the_run_downloads_into_its_own_folder_and_never_makes_the_cache(self) -> None:
        held = isolated(self)  # type: ignore[arg-type]
        ran = self.run_main()
        self.staged_and_clean(ran, held, came_from_cache=False)
        self.assertFalse(held.folder.exists())

    def test_a_refused_setting_is_no_cache_and_every_file_is_downloaded(self) -> None:
        held = StandInCache(self)  # type: ignore[arg-type]
        self.enterContext(mock.patch.object(data_cache, "fetch_pinned", held.read))
        self.enterContext(mock.patch.object(data_cache, "real_pin", pin_of))
        ran = self.run_main(VITALDB_DATA_CACHE=REFUSED)
        self.staged_and_clean(ran, held, came_from_cache=False)

    def test_each_cache_file_that_is_corrupted_or_cannot_be_read_and_each_finding_of_the_last_review_is_a_miss_and_a_download(self) -> None:
        def corrupted(held: StandInCache) -> Any:
            for relative in set(self.wanted.values()):
                held.stored(relative).write_bytes(b"x" + body_of(relative)[1:])
            return contextlib.nullcontext()

        def open_error(held: StandInCache) -> Any:
            real = os.open

            def failing(path: Any, *arguments: Any, **options: Any) -> int:
                if not isinstance(path, int) and held.folder in Path(os.fsdecode(path)).parents:
                    raise OSError(errno.EIO, "Input/output error")
                return real(path, *arguments, **options)

            return mock.patch.object(os, "open", failing)

        def read_error(held: StandInCache) -> Any:
            real_open, real_read = os.open, os.read
            opened: set[int] = set()

            def watched(path: Any, *arguments: Any, **options: Any) -> int:
                descriptor = real_open(path, *arguments, **options)
                if not isinstance(path, int) and held.folder in Path(os.fsdecode(path)).parents:
                    opened.add(descriptor)
                return descriptor

            def failing(descriptor: int, size: int) -> bytes:
                if descriptor in opened:
                    opened.discard(descriptor)
                    raise OSError(errno.EIO, "Input/output error")
                return real_read(descriptor, size)

            def closed(descriptor: int, real_close: Callable[[int], None] = os.close) -> None:
                opened.discard(descriptor)
                real_close(descriptor)

            stack = contextlib.ExitStack()
            stack.enter_context(mock.patch.object(os, "open", watched))
            stack.enter_context(mock.patch.object(os, "read", failing))
            stack.enter_context(mock.patch.object(os, "close", closed))
            return stack

        def case_variant(held: StandInCache) -> Any:
            shutil.rmtree(held.folder / data_cache.SHA_FOLDER)
            for relative in set(self.wanted.values()):
                write(held.folder / data_cache.SHA_FOLDER.upper() / pin_of(relative).sha256, b"other bytes under the pinned digest")
            return contextlib.nullcontext()

        for make in (corrupted, open_error, read_error, case_variant):
            with self.subTest(case=make.__name__), contextlib.ExitStack() as stack:
                held = isolated(self)  # type: ignore[arg-type]
                held.fill(*set(self.wanted.values()))
                failure = make(held)
                before = held.snapshot()
                stack.enter_context(failure)
                ran = self.run_main()
                stack.close()
                self.staged_and_clean(ran, held, came_from_cache=False)
                self.assertEqual(before, held.snapshot())

    def test_the_configured_cache_of_the_real_lookup_gives_the_copies_when_its_setting_resolves(self) -> None:
        held = isolated(self)  # type: ignore[arg-type]
        held.fill(*set(self.wanted.values()))
        before = held.snapshot()
        with real_run_cache(held):
            ran = self.run_main(**{data_cache.ENVIRONMENT_VARIABLE: str(held.folder)})
        self.staged_and_clean(ran, held, came_from_cache=True)
        self.assertEqual(before, held.snapshot())

    def refused_at_start(self, ran: Ran, held: StandInCache, before: Any, calls: list[str]) -> None:
        """The run refused at its placement check: exit 1, one fixed line on standard error, no record and no folder under ``runs/``, no scratch folder, no
        staging, no read, and the cache byte-identical with no write call reaching it."""
        self.assertEqual((1, [], [], [], [], before), (ran.code, ran.folders, sorted(ran.staged), held.asked, calls, held.snapshot()))
        self.assertTrue(ran.record == {}, "the refused run saved a record")
        self.assertTrue(ran.error.splitlines() == [f"{self.RUNNER}: {data_cache.OVERLAP}"], "standard error is not the one fixed line")

    def test_a_run_whose_temporary_folder_or_runs_folder_lies_in_the_cache_refuses_at_its_start_before_any_write(self) -> None:
        for label in ("temporary folder in the cache", "runs folder linked to the cache"):
            with self.subTest(place=label), contextlib.ExitStack() as stack:
                held = isolated(self)  # type: ignore[arg-type]
                held.fill(*set(self.wanted.values()))
                inner = held.folder / "tmp"
                inner.mkdir()
                before = held.snapshot()
                stack.enter_context(real_run_cache(held))
                if label.startswith("temporary"):
                    stack.enter_context(mock.patch.object(data_cache, "temporary_root", lambda inner=inner: inner))
                else:
                    stack.enter_context(mock.patch.object(run_minimal.MinimalRun, "start", linked_runs(held.folder)))
                calls = stack.enter_context(no_write_reaches(held.folder))
                ran = self.run_main(**{data_cache.ENVIRONMENT_VARIABLE: str(held.folder)})
                stack.close()
                self.refused_at_start(ran, held, before, calls)

    def test_a_run_whose_cache_setting_cannot_be_looked_up_refuses_at_its_start_before_any_write(self) -> None:
        for times in (1, None):
            with self.subTest(times=times), contextlib.ExitStack() as stack:
                held = isolated(self)  # type: ignore[arg-type]
                held.fill(*set(self.wanted.values()))
                before = held.snapshot()
                stack.enter_context(real_run_cache(held))
                calls = stack.enter_context(no_write_reaches(held.folder))
                stack.enter_context(failing_lookup(held.folder, times=times))
                ran = self.run_main(**{data_cache.ENVIRONMENT_VARIABLE: str(held.folder)})
                stack.close()
                self.refused_at_start(ran, held, before, calls)

    def test_names_that_the_fill_did_not_make_are_never_judged_and_the_cleanup_is_clean(self) -> None:
        held = isolated(self)  # type: ignore[arg-type]
        held.fill(*set(self.wanted.values()))
        write(held.folder / "notes.txt", b"the owner's notes")
        write(held.folder / f"{data_cache.FILL_PREFIX}killed" / "download", b"part of a download")
        write(held.folder / "vital_files" / "0099.vital", b"a recording of an earlier layout")
        before = held.snapshot()
        ran = self.run_main()
        self.staged_and_clean(ran, held, came_from_cache=True)
        self.assertEqual(before, held.snapshot())

    def test_a_failed_download_is_a_failing_observation_of_fixed_text_starts_nothing_and_leaves_the_cache_byte_identical(self) -> None:
        held = isolated(self, fails=True)  # type: ignore[arg-type]
        (held.folder / data_cache.SHA_FOLDER).mkdir(parents=True)
        before = held.snapshot()
        ran = self.run_main()
        # A Bronze run that stops before its admission saves the withheld form of the record, which holds no observation of its own.
        saved = ([False], []) if self.RUNNER == "bronze_clinical_lab" else ([False],)
        self.assertEqual((1, True), (ran.code, [item["passed"] for item in ran.pinned] in saved), "the run did not go as wanted")
        self.assertNotEqual("pass", ran.record["outcome"])
        self.assertTrue(str(held.root) not in json.dumps(ran.record), "a path of this computer is in the saved record")
        self.assertTrue(self.started_nothing(ran))
        self.assertEqual((run_minimal.CLEAN, False, before), (ran.record["cleanup"], any(folder.exists() for folder in ran.folders), held.snapshot()))

    def test_an_interrupted_copy_or_download_leaves_the_cache_byte_identical_and_the_run_folder_removed(self) -> None:
        def interrupted_fetch(key: str, target: Path) -> None:
            target.write_bytes(b"part")
            raise KeyboardInterrupt

        for label in ("copy", "download"):
            with self.subTest(interrupted=label), contextlib.ExitStack() as stack:
                held = isolated(self)  # type: ignore[arg-type]
                held.fill(*set(self.wanted.values()))
                if label == "download":
                    held.stored(next(iter(self.wanted.values()))).write_bytes(b"other bytes")
                    held.cache.fetch = interrupted_fetch
                else:
                    stack.enter_context(interrupted_reads({os.fspath(held.stored(relative)) for relative in self.wanted.values()}))
                before = held.snapshot()
                ran = self.run_main()
                stack.close()
                self.assertTrue(ran.code != 0 and ran.record["outcome"] != "pass", "the run did not go as wanted")
                self.assertEqual((before, False), (held.snapshot(), any(folder.exists() for folder in ran.folders)))

    def started_nothing(self, ran: Ran) -> bool:
        raise NotImplementedError


@unittest.skipUnless(present("silver_patient_split"), SKIPPED)
class PatientSplit(RunnerCases, unittest.TestCase):
    RUNNER = "silver_patient_split"
    wanted = {"pinned/clinical_data.csv": data_cache.CLINICAL}
    reached: list[str]

    def run_main(self, **given: str) -> Ran:
        self.reached = []

        def halt() -> None:
            self.reached.append("the step after the staging")
            raise Halt

        def patches(module: Any, capture: Callable[[], None]) -> list[Any]:
            return [mock.patch.object(module, "free_port", lambda *_: capture())]

        return self.runner_run(patches, halt, **given)  # type: ignore[arg-type]

    def started_nothing(self, ran: Ran) -> bool:
        return self.reached == []

    def test_the_owners_own_file_is_read_as_it_is_and_nothing_is_staged_or_looked_up(self) -> None:
        held = isolated(self)
        self.enterContext(mock.patch.object(data_cache, "run_cache", side_effect=AssertionError("the cache was looked up")))
        owners = write(held.root / "owners" / "clinical_data.csv", b"the owner's table")
        csv_paths: list[Path] = []
        module = import_runner(self.RUNNER)
        real = module.run_local

        def run_local(run: Any, csv_path: Path | None, *arguments: Any) -> None:
            csv_paths.append(csv_path)  # type: ignore[arg-type]
            real(run, csv_path, *arguments)

        self.enterContext(mock.patch.object(module, "run_local", run_local))
        ran = self.run_main(CLINICAL_CSV=str(owners), VITALDB_DATA_CACHE=REFUSED)
        self.assertTrue(
            ([owners], [], {}, [], b"the owner's table") == (csv_paths, ran.pinned, ran.staged, held.asked, owners.read_bytes()),
            "the owner's table was not used and kept as it was",
        )

    def test_the_observation_texts_are_the_runners_own(self) -> None:
        module = import_runner(self.RUNNER)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="split_texts_"))).resolve()
        for fails in (False, True):
            held = isolated(self, fails=fails)
            record = minimal(module, self.RUNNER)
            self.assertEqual(not fails, module.stage_pinned_inputs(record, admitted_in(self, held, folder / str(fails))) is not None)
            self.assertTrue(texts_are_the_runners_own(module, record))


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class BronzeClinicalLab(RunnerCases, unittest.TestCase):
    RUNNER = "bronze_clinical_lab"
    wanted = {"clinical_data.csv": data_cache.CLINICAL, "lab_data.csv": data_cache.LAB}
    sources: list[Path]

    def run_main(self, **given: str) -> Ran:
        self.sources = []
        # The folder that the run mounts at /data: readable by others, as the run's own copy is (test_local_secrets proves the copy).
        tables = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bronze_tables_"))) / "tables"
        tables.mkdir(mode=0o755)
        tables.chmod(0o755)
        # The two tables that the setup check expects there, each readable by others.
        for name in ("clinical_data.csv", "lab_data.csv"):
            (tables / name).write_text("caseid\r\n")
            (tables / name).chmod(0o644)
        source = SimpleNamespace(verified=True, folder=tables)

        def patches(module: Any, capture: Callable[[], None]) -> list[Any]:
            def make_source(folder: Path, *_: Any) -> Any:
                self.sources.append(folder)
                capture()
                return source

            def admit(record: Any, *_: Any) -> bool:
                run_data.state_of(record).admitted = True
                return True

            return [
                mock.patch.object(module, "Source", make_source),
                mock.patch.object(module, "run_local", lambda *_: None),
                mock.patch.object(run_data, "admit", admit),
                mock.patch.object(run_registry, "local_docker", lambda _: object()),
            ]

        return self.runner_run(patches, None, BRONZE_SCOPE="development", **given)  # type: ignore[arg-type]

    def started_nothing(self, ran: Ran) -> bool:
        return self.sources == []

    def test_the_run_takes_its_tables_from_its_own_folder(self) -> None:
        held = isolated(self)
        held.fill(data_cache.CLINICAL, data_cache.LAB)
        ran = self.run_main()
        (folder,) = self.sources
        self.assertEqual((True, False), (folder in ran.folders, held.folder in (folder, *folder.parents)))

    def test_the_owners_own_folder_is_used_as_it_is_and_nothing_is_staged_or_looked_up(self) -> None:
        held = isolated(self)
        self.enterContext(mock.patch.object(data_cache, "run_cache", side_effect=AssertionError("the cache was looked up")))
        owners = held.root / "owners"
        ran = self.run_main(BRONZE_DATA_DIR=str(owners), VITALDB_DATA_CACHE=REFUSED)
        self.assertEqual(([owners], [], []), (self.sources, ran.pinned, held.asked), "the run did not go as wanted")
        self.assertFalse(owners.exists())

    def test_the_saved_rerun_text_does_not_present_the_override_as_required(self) -> None:
        isolated(self)
        rerun = self.run_main().record["rerun"]
        self.assertTrue("BRONZE_DATA_DIR" not in rerun, "the saved rerun text names BRONZE_DATA_DIR")
        self.assertTrue("tests.e2e.bronze_clinical_lab" in rerun, "the saved rerun text does not name its runner")

    def test_the_observation_texts_are_the_runners_own(self) -> None:
        module = import_runner(self.RUNNER)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bronze_texts_"))).resolve()
        for fails in (False, True):
            held = isolated(self, fails=fails)
            record = minimal(module, self.RUNNER)
            self.assertEqual(not fails, module.stage_pinned_inputs(record, admitted_in(self, held, folder / str(fails))) is not None)
            self.assertTrue(texts_are_the_runners_own(module, record))


@unittest.skipUnless(present("silver_reconcile"), SKIPPED)
class SilverReconcile(RunnerCases, unittest.TestCase):
    RUNNER = "silver_reconcile"
    wanted = {"pinned/clinical_data.csv": data_cache.CLINICAL, "pinned/lab_data.csv": data_cache.LAB, **{f"pinned/{item}": item for item in RECORDINGS}}
    checked: list[tuple[Any, ...]]

    def run_main(self, module: Any = None, **given: str) -> Ran:
        self.checked = []

        def patches(module: Any, capture: Callable[[], None]) -> list[Any]:
            def preflight(record: Any, *arguments: Any) -> None:
                self.checked.append((arguments, {mode: [mount["source"] for mount in mounts] for mode, mounts in module.RESOLVED_MOUNTS.items()}))
                capture()

            module.RESOLVED_MOUNTS.clear()
            return [mock.patch.object(module, "preflight", preflight)]

        return self.runner_run(patches, None, module, **given)  # type: ignore[arg-type]

    def started_nothing(self, ran: Ran) -> bool:
        return self.checked == []

    def test_the_mounted_tables_and_the_case_files_are_the_run_folders_own(self) -> None:
        held = isolated(self)
        held.fill(*set(self.wanted.values()))
        ran = self.run_main()
        ((arguments, mounts),) = self.checked
        (scratch,) = ran.folders
        self.assertEqual(
            ((scratch / "pinned",), {"load_clinical": [str(scratch / "pinned" / data_cache.CLINICAL)], "load_lab": [str(scratch / "pinned" / data_cache.LAB)]}),
            (arguments, mounts),
        )

    def test_the_inputs_that_the_owner_names_are_never_staged_and_the_rest_are(self) -> None:
        cases = list(RECORDINGS)
        for given, wanted in (
            ({}, [data_cache.CLINICAL, data_cache.LAB, *cases]),
            ({"LANDED_CACHE": "/srv/owner/landed"}, []),
            ({"LANDED_CACHE": "/srv/owner/landed", "SIGNAL_CASE_CACHE": "/srv/owner/more"}, []),
            ({"SIGNAL_CASE_CACHE": "/srv/owner/alternate"}, [data_cache.CLINICAL, data_cache.LAB]),
            ({"CLINICAL_FILE": "/srv/owner/clinical_data.csv"}, [data_cache.LAB, *cases]),
            ({"LANDED_CACHE": "/srv/owner/landed", "LAB_FILE": "/srv/owner/lab_data.csv"}, []),
        ):
            with self.subTest(given=sorted(given)), fresh(self.RUNNER, **given) as module:
                self.assertEqual(wanted, module.wanted_inputs())

    def test_a_run_with_every_input_explicit_still_checks_its_placement_with_one_home_lookup_and_stages_nothing(self) -> None:
        held = isolated(self)
        owners = held.root / "owners"
        owners.mkdir()
        for name in (data_cache.CLINICAL, data_cache.LAB):
            (owners / name).write_bytes(body_of(name))
        run_temporary = held.root / "run_temporary"
        run_temporary.mkdir()
        with (
            mock.patch.object(data_cache, "temporary_root", lambda: run_temporary),
            mock.patch.object(data_cache, "place", wraps=data_cache.place) as placed,
            mock.patch.object(Path, "home", return_value=held.root / "home") as home,
            fresh(self.RUNNER, LANDED_CACHE=str(owners), VITALDB_DATA_CACHE="") as module,
        ):
            ran = self.run_main(module, LANDED_CACHE=str(owners), VITALDB_DATA_CACHE="")
        self.assertEqual((1, 1, [], []), (placed.call_count, home.call_count, ran.pinned, held.asked))
        self.assertTrue(self.checked, "the run checked no input")

    def test_with_every_input_explicit_no_cache_or_home_lookup_runs_at_import_or_in_the_staging(self) -> None:
        held = isolated(self)
        owners = held.root / "owners"
        for given in (
            {"LANDED_CACHE": str(owners)},
            {"SIGNAL_CASE_CACHE": str(owners), "CLINICAL_FILE": str(owners / "c.csv"), "LAB_FILE": str(owners / "l.csv")},
        ):
            with (
                self.subTest(given=sorted(given)),
                mock.patch.object(data_cache, "configured_folder", side_effect=AssertionError("a cache lookup ran")),
                mock.patch.object(data_cache, "run_cache", side_effect=AssertionError("a cache lookup ran")),
                mock.patch.object(Path, "home", side_effect=AssertionError("a home lookup ran")),
                fresh(self.RUNNER, **given) as module,
            ):
                record = minimal(module, self.RUNNER)
                self.assertTrue(module.stage_pinned_inputs(record, held.root / "run"))
                self.assertEqual([], record.observations)
        self.assertEqual([], held.asked)

    def test_the_observation_texts_are_the_runners_own(self) -> None:
        module = import_runner(self.RUNNER)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reconcile_texts_"))).resolve()
        for fails in (False, True):
            held = isolated(self, fails=fails)
            record = minimal(module, self.RUNNER)
            self.assertEqual(not fails, module.stage_pinned_inputs(record, admitted_in(self, held, folder / str(fails))))
            self.assertTrue(texts_are_the_runners_own(module, record))


SAVERS = frozenset({"run_record", "run_minimal", "run_save"})
WRITES = frozenset(
    {"mkdtemp", "mkstemp", "mkdir", "makedirs", "open", "write_text", "write_bytes", "touch", "symlink_to", "scratch_folder", "new_folder", "machine_lock"}
    | {"TemporaryDirectory", "NamedTemporaryFile", "copy", "copyfile", "copytree", "close_after", "save_run"}
)
TEMPORARY_AT_IMPORT = frozenset({"gettempdir", "mkdtemp", "mkstemp", "TemporaryDirectory", "NamedTemporaryFile", "temporary_root", "place"})
DEFERRED = (ast.Lambda, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
NAMED = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.ExceptHandler, ast.MatchAs, ast.MatchStar)


# The names that the entry point goes through, each with the module that a runner imports it from.
ENTRY_NAMES = {
    "sealed_exit": "tests.fast.run_save",
    "partial": "functools",
    "started": "tests.fast.data_cache",
    "minimal_run": "tests.fast.run_minimal",
    "data_cache": "tests.fast",
    "run_minimal": "tests.fast",
}
# The calls that start a run, by the names that they need.
STARTS = {"started": "started", "minimal_run": "minimal_run", "data_cache.started": "data_cache", "run_minimal.minimal_run": "run_minimal"}


def entry_names(tree: ast.Module) -> frozenset[str]:
    """Each of ``ENTRY_NAMES`` that the module imports by that name, with an absolute import, from its own module, and binds nowhere else."""
    found = {
        item.name
        for node in tree.body
        if isinstance(node, ast.ImportFrom) and node.level == 0
        for item in node.names
        if item.asname is None and node.module == ENTRY_NAMES.get(item.name, "")
    }
    nodes = list(ast.walk(tree))
    imported = [item.asname or item.name for node in nodes if isinstance(node, ast.Import | ast.ImportFrom) for item in node.names]
    bound = [node.id for node in nodes if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load)]
    bound += [node.name for node in nodes if isinstance(node, NAMED) and node.name is not None]
    bound += [node.arg for node in nodes if isinstance(node, ast.arg)]
    return frozenset(name for name in found if imported.count(name) == 1 and name not in bound)


def plain(node: ast.expr) -> bool:
    """Whether an argument runs nothing when it is made: a name, a dotted name, a constant, a starred name, or a tuple or a list of these."""
    if isinstance(node, ast.Tuple | ast.List):
        return all(plain(item) for item in node.elts)
    if isinstance(node, ast.Starred):
        return isinstance(node.value, ast.Name)
    while isinstance(node, ast.Attribute):
        node = node.value
    return isinstance(node, ast.Name | ast.Constant)


def sealed_function(call: ast.Call, names: frozenset[str]) -> str:
    """The name of the function that ``sealed_exit(<function>)`` or ``sealed_exit(partial(<function>, ...))`` runs, and nothing for any other call: each of the
    two is called by its imported name (``entry_names``), ``sealed_exit`` gets that one argument and its options, and every further argument of both is
    ``plain``."""

    def of(node: ast.expr, name: str) -> bool:
        return isinstance(node, ast.Name) and node.id == name and name in names

    def options_are_plain(node: ast.Call) -> bool:
        return all(keyword.arg is not None and plain(keyword.value) for keyword in node.keywords)

    if not of(call.func, "sealed_exit") or len(call.args) != 1 or not options_are_plain(call):
        return ""
    held = call.args[0]
    if isinstance(held, ast.Call) and of(held.func, "partial") and held.args and all(map(plain, held.args)) and options_are_plain(held):
        held = held.args[0]
    return held.id if isinstance(held, ast.Name) else ""


def calls(nodes: Sequence[ast.AST]) -> list[ast.Call]:
    """The calls that run when ``nodes`` run; the body of a lambda, function or class that they only define runs later and is left out."""
    found: list[ast.Call] = []
    pending = [node for node in nodes if not isinstance(node, DEFERRED)]
    while pending:
        item = pending.pop()
        found += [item] if isinstance(item, ast.Call) else []
        pending.extend(child for child in ast.iter_child_nodes(item) if not isinstance(child, DEFERRED))
    return found


def called(nodes: Sequence[ast.AST]) -> set[str]:
    """The names that ``nodes`` call when they run (the last part of a dotted name)."""
    return {run_minimal.terminal(call.func) for call in calls(nodes)}


def saves(tree: ast.Module) -> bool:
    """Whether a module imports the save of a run (``run_record``, ``run_minimal`` or ``run_save``)."""
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module and (node.module.rsplit(".", 1)[-1] in SAVERS or {item.name for item in node.names} & SAVERS):
            return True
        if isinstance(node, ast.Import) and any(item.name.rsplit(".", 1)[-1] in SAVERS for item in node.names):
            return True
    return False


def local_names(source: str) -> dict[str, set[str]]:
    """The names that each function of the module binds itself: a parameter, an assignment, an inner function, an import, a loop, a ``with`` target."""
    found: dict[str, set[str]] = {}
    for table in symtable.symtable(source, "runner", "exec").get_children():
        if table.get_type() == "function":
            found.setdefault(table.get_name(), set()).update(symbol.get_name() for symbol in table.get_symbols() if symbol.is_local())
    return found


# What the ways through some code do first: write before a start, start, end the function with neither, or go on to the next statement with neither.
WROTE, STARTED, ENDED, GOES_ON = "wrote", "started", "ended", "goes on"
type Results = frozenset[str]
ON: Results = frozenset({GOES_ON})
# The syntax whose parts all run whenever it runs. Every kind that stands neither here, nor in ``FIRST_PARTS``, nor by name in ``entry_problems`` (a definition,
# an ``if`` and a conditional expression) may be skipped in part: a comprehension, an ``await``, a ``yield`` and each kind that a later Python adds.
WHOLE = (
    *(ast.Call, ast.Attribute, ast.keyword, ast.Starred, ast.Tuple, ast.List, ast.Set, ast.Dict, ast.Subscript, ast.Slice, ast.BinOp, ast.UnaryOp),
    *(ast.NamedExpr, ast.JoinedStr, ast.FormattedValue, ast.Name, ast.Constant, ast.operator, ast.unaryop, ast.expr_context),
    *(ast.Expr, ast.Assign, ast.AnnAssign, ast.AugAssign, ast.Return, ast.Raise, ast.Delete),
    *(ast.Import, ast.ImportFrom, ast.alias, ast.Global, ast.Nonlocal, ast.Pass, ast.Break, ast.Continue),
    # An accepted limit: a ``with`` and a ``try`` count as one statement, all of whose parts run, so that a start in the body of one is the start of the runner.
    *(ast.With, ast.AsyncWith, ast.withitem, ast.Try, ast.TryStar, ast.ExceptHandler),
)
# The syntax that always runs its first part alone, with the fields that hold it (of a list, its first item); every other part may be skipped.
FIRST_PARTS: dict[type[ast.AST], tuple[str, ...]] = {
    ast.BoolOp: ("values",),
    ast.Compare: ("left", "comparators"),
    ast.Assert: ("test",),
    ast.For: ("iter",),
    ast.AsyncFor: ("iter",),
    ast.While: ("test",),
    ast.Match: ("subject",),
}


def parts(node: ast.AST) -> tuple[list[ast.AST], list[ast.AST]]:
    """The parts of a node that run whenever it runs, and those that may be skipped. The annotation of a local variable never runs and is in neither."""
    held = [child for child in ast.iter_child_nodes(node) if not (isinstance(node, ast.AnnAssign) and child is node.annotation)]
    if isinstance(node, WHOLE):
        return held, []
    fields = [getattr(node, field) for field in FIRST_PARTS.get(type(node), ())]
    first = [value[0] if isinstance(value, list) else value for value in fields]
    return first, [child for child in held if child not in first]


def in_turn(steps: Iterable[Results]) -> Results:
    """The results of steps that run one after another: each step is judged only for the ways that still go on, and every other result is kept."""
    found = ON
    for step in steps:
        found = (found - ON) | step
        if GOES_ON not in found:
            break
    return found


def beside(steps: Iterable[Results]) -> Results:
    """The results of steps that all run, in an order that is not known: every result counts, and a way goes on only when each step lets it."""
    held = [ON, *steps]
    found = frozenset().union(*held)
    return found if all(GOES_ON in step for step in held) else found - ON


def entry_problems(source: str, name: str) -> list[str]:
    """Why a runner does not start through the one entry point: no way through its ``main`` reaches ``data_cache.started`` or ``minimal_run`` (``STARTS``)
    through the functions of its own module, a way writes before it starts, in ``main`` or in a function that it calls, or the module builds a temporary path
    at import.

    What the rule promises: ``main`` is judged by the set of what all ways through it do first, and nothing folds that set on the way. The statements are
    judged in their order, each only for the ways that still go on, and an ``if`` and a conditional expression way by way, the condition first. A call of a
    function of the module, also through ``sealed_exit``, has the results of that function: its start and its write stay, and a way that comes back without
    either goes on in the caller. So a way that writes before a start is named, also when another way starts.

    Any other syntax may be skipped in part, unless it is known to run whole: the results of a part that may be skipped count, and a way also goes on past it.
    Known to run whole are the kinds of ``WHOLE`` alone. The kinds of ``FIRST_PARTS`` run their first part: the first value of an ``and`` or an ``or``, the
    first two operands of a comparison, the condition of an ``assert`` and of a ``while``, what a ``for`` goes through and the subject of a ``match``. The
    annotation of a local variable never runs. A ``return`` or a ``raise`` in a part that may be skipped ends the function on one way.

    A mixed ``main`` passes: one way starts, and another ends with neither a start nor a write (a refused argument), by a ``return``, by a ``raise`` or at the
    end of the list. The order in which the two stand makes no difference.

    In one statement, a call comes after its own arguments. The order of all other calls in it, also around an ``and`` or an ``or`` and in the body of a
    compound statement, is not judged, but for an ``if`` that stands in the function's own list: a write in any of them counts as one before the start. A name
    that the function binds itself is never the module's function of that name on the way to a start; its writes still count.

    Accepted limits: a ``with`` and a ``try`` count as one statement, all of whose parts run: a start in one counts for every way, and a way also goes on past
    a ``return`` in one. A write inside an inner function that is called before the start is not seen. An inner function, class or ``lambda`` counts as nothing
    where it is defined: a call in its decorators, its defaults or the statements of the class is not seen. A call of a generator function counts as running its
    body, although Python runs that body only when a value is taken. A module function's name that is bound again at module level is not seen."""
    tree = ast.parse(source)
    names, local = entry_names(tree), local_names(source)
    functions = {node.name: node.body for node in tree.body if isinstance(node, ast.FunctionDef)}
    problems = [
        f"{name}: a temporary path at import ({sorted(called([node]) & TEMPORARY_AT_IMPORT)})" for node in tree.body if called([node]) & TEMPORARY_AT_IMPORT
    ]

    def targets(call: ast.Call, way: tuple[str, ...]) -> list[str]:
        """The functions of the module that a call runs, by their names or through ``sealed_exit``, but those of ``way``: the functions from ``main`` to the
        one that holds the call."""
        return sorted({call.func.id if isinstance(call.func, ast.Name) else "", sealed_function(call, names)} & functions.keys() - set(way))

    def reaches(nodes: Sequence[ast.AST], way: tuple[str, ...], wanted: Callable[[ast.Call], bool]) -> bool:
        """Whether a wanted call stands anywhere in ``nodes`` or in the functions that they call."""
        return any(wanted(call) or any(reaches(functions[item], (*way, item), wanted) for item in targets(call, way)) for call in calls(nodes))

    def starts(call: ast.Call) -> bool:
        return STARTS.get(ast.unparse(call.func)) in names

    def writes(call: ast.Call) -> bool:
        return run_minimal.terminal(call.func) in WRITES

    def called_function(item: str, way: tuple[str, ...]) -> Results:
        """The results of a call of the module's function ``item``: a way that ended there or came to its end goes on in the caller."""
        if item in local[way[-1]]:
            return frozenset({WROTE}) if reaches(functions[item], (*way, item), writes) else ON
        found = walked(functions[item], (*way, item))
        return (found - {ENDED}) | ON if ENDED in found else found

    def judged_call(call: ast.Call, way: tuple[str, ...]) -> Results:
        """The results of the call itself, after its arguments."""
        if starts(call):
            return frozenset({STARTED})
        if writes(call):
            return frozenset({WROTE})
        return beside(called_function(item, way) for item in targets(call, way))

    def judged(node: ast.AST, way: tuple[str, ...]) -> Results:
        """The results of an expression, or of a statement inside another one, whose order in it is not judged."""
        if isinstance(node, DEFERRED):
            return ON
        if isinstance(node, ast.IfExp):
            return in_turn([judged(node.test, way), judged(node.body, way) | judged(node.orelse, way)])
        if isinstance(node, ast.If):
            return in_turn([judged(node.test, way), beside(judged(item, way) for item in node.body) | beside(judged(item, way) for item in node.orelse)])
        run, skipped = parts(node)
        found = beside([*(judged(part, way) for part in run), *(judged(part, way) | ON for part in skipped)])
        if isinstance(node, ast.Call):
            return in_turn([found, judged_call(node, way)])
        return found | {ENDED} if isinstance(node, ast.Return | ast.Raise) and GOES_ON in found else found

    def walked(body: Sequence[ast.stmt], way: tuple[str, ...]) -> Results:
        """The results of all ways through a list of statements."""
        return in_turn(stepped(statement, way) for statement in body)

    def stepped(statement: ast.stmt, way: tuple[str, ...]) -> Results:
        if isinstance(statement, ast.If):
            return in_turn([judged(statement.test, way), walked(statement.body, way) | walked(statement.orelse, way)])
        found = judged(statement, way)
        return found - ON if isinstance(statement, ast.Return | ast.Raise) else found

    if "main" not in functions or not saves(tree):
        return problems
    found = walked(functions["main"], ("main",))
    if STARTED in found and WROTE not in found:
        return problems
    wrote = WROTE in found and reaches(functions["main"], ("main",), starts)
    return [*problems, f"{name}: main {'writes before it starts' if wrote else 'does not start'} through data_cache.started"]


# The functions of the made-up sources with branches: one that starts, one that writes, one that starts on one way alone and one that writes on one way alone.
BRANCHES = """
def down():
    return minimal_run(run)

def early():
    Path('x').mkdir()

def maybe():
    if run:
        return minimal_run(run)
    return 2

def branched():
    if run:
        return minimal_run(run)
    early()
    return minimal_run(run)
"""
# Helpers that start a run on one way and give control back on another, each with its last ``else`` written out and without it.
MIXED = {
    "return": ("    if run:\n        return minimal_run(run)\n    else:\n        return 2\n", "    if run:\n        return minimal_run(run)\n    return 2\n"),
    "pass": ("    if run:\n        minimal_run(run)\n    else:\n        pass\n", "    if run:\n        minimal_run(run)\n"),
    "elif": (
        "    if run:\n        return down()\n    elif state:\n        return 2\n    else:\n        return 3\n",
        "    if run:\n        return down()\n    elif state:\n        return 2\n    return 3\n",
    ),
    "nested if": (
        "    if run:\n        if state:\n            return down()\n        else:\n            return 2\n    else:\n        return down()\n",
        "    if run:\n        if state:\n            return down()\n        return 2\n    return down()\n",
    ),
    "two calls deep": (
        "    more()\n\ndef more():\n    if run:\n        return down()\n    else:\n        return 2\n",
        "    more()\n\ndef more():\n    if run:\n        return down()\n    return 2\n",
    ),
    "return of a call": (
        "    return more()\n\ndef more():\n    if run:\n        return down()\n    else:\n        return maybe()\n",
        "    return more()\n\ndef more():\n    if run:\n        return down()\n    return maybe()\n",
    ),
    "condition": (
        "    if maybe():\n        return down()\n    else:\n        return 2\n",
        "    if maybe():\n        return down()\n    return 2\n",
    ),
    "part of an expression": ("    return down() if run else None\n", "    return run and down()\n"),
}
MIXED_CALLS = ("go()", "code = go()", "sealed_exit(go)", "sealed_exit(partial(go, 1))", "if go():\n        return 1", "[go() for run in runs]")
MIXED_HELPERS = [f"\ndef go(state=None):\n{body}" for forms in MIXED.values() for body in forms]

# Statements that start a run in a part that may be skipped, that start it in a part that always runs, that end the function in a part that may be skipped,
# and that write in a part that may be skipped.
SKIPPED_STARTS = (
    "maybe() == 0 == down()",
    "0 < 1 < 2 < down()",
    "0 < 1 < down() < 2",
    "code = 0 if 1 == 2 == down() else 1",
    "assert teardown, down()",
    "for run in runs:\n        down()",
    "for run in runs:\n        return down()",
    "for run in runs:\n        break\n    else:\n        down()",
    "while teardown:\n        down()",
    "while teardown:\n        return down()",
    "match teardown:\n        case 1:\n            down()",
    "match teardown:\n        case 1:\n            return down()",
    "match teardown:\n        case _ if down():\n            pass",
    "with held():\n        if teardown:\n            down()",
    "with held():\n        for run in runs:\n            down()",
    "try:\n        teardown == 0 == down()\n    finally:\n        pass",
)
SURE_STARTS = (
    "down() == 0 == maybe()",
    "0 == down() == teardown",
    "0 == down() == 1 == teardown",
    "0 == down()",
    "assert down(), teardown",
    "for run in down():\n        pass",
    "while down():\n        pass",
    "match down():\n        case 1:\n            pass",
    "with held():\n        if teardown:\n            down()\n        else:\n            down()",
    "with down():\n        pass",
    "try:\n        down()\n    finally:\n        pass",
)
SKIPPED_ENDS = (
    "for run in runs:\n        return 2",
    "while runs:\n        if run:\n            return 2",
    "match runs:\n        case 1:\n            return 2",
)
SKIPPED_WRITES = (
    "teardown == 0 == early()",
    "assert teardown, early()",
    "for run in runs:\n        early()",
    "while teardown:\n        early()",
    "match teardown:\n        case 1:\n            early()",
    "with held():\n        if teardown:\n            early()",
)
# A statement for each kind of syntax whose parts all run, with a place for one of them.
WHOLE_FORMS = (
    *(
        "{}.state",
        "other({})",
        "other(state={})",
        "other(*{})",
        "other(**{})",
        "(1, {})",
        "[{}]",
        "{{{}}}",
        "{{1: {}}}",
        "{{{}: 1}}",
        "state[{}]",
        "state[1:{}]",
    ),
    *("1 + {}", "-{}", "(code := {})", "f'{{{}}}'", "f'{{1:{{{}}}}}'", "code = {}", "code: int = {}", "code += {}", "state[{}] = 1", "del state[{}]"),
)

# How many made-up programs the scan and a plain run of every way are compared on, and how many ways through ``main`` a program may have to be one of them.
MADE, MOST_WAYS = 600, 200
# A made-up statement: its kind, the helper that it calls, and the two branches of an ``if``, or the call of a second operand that may be skipped.
type Made = tuple[str, str, tuple[Made, ...], tuple[Made, ...]]
SIMPLE = {"start": "minimal_run(run)", "write": "makedirs(run)", "return": "return 2", "pass": "pass", "call": "{}()", "return call": "return {}()"}
OPERANDS = {"compare": "{}() == 0 == {}()", "and": "{}() and {}()", "or": "{}() or {}()"}


class Stopped(Exception):
    """A made-up run reached its first write or its start."""


def made_text(body: Sequence[Made], indent: str = "    ") -> str:
    """The source of made-up statements; an ``if`` with no second branch has no written ``else``."""
    lines = []
    for kind, helper, first, second in body:
        if kind in OPERANDS:
            lines.append(f"{indent}{OPERANDS[kind].format(helper, first[0][1])}\n")
            continue
        if kind != "if":
            lines.append(f"{indent}{SIMPLE[kind].format(helper)}\n")
            continue
        lines.append(f"{indent}if {f'{helper}()' if helper else 'state'}:\n{made_text(first, indent + '    ')}")
        lines += [f"{indent}else:\n{made_text(second, indent + '    ')}"] if second else []
    return "".join(lines)


def made_run(functions: dict[str, tuple[Made, ...]], body: Sequence[Made], choices: Iterator[bool]) -> bool:
    """Run made-up statements, each ``if`` by the next choice: whether they return, and ``Stopped`` at the first write or start. A choice also says whether a
    second operand runs, and one more whether it runs first: the scan does not judge the order of two operands."""
    for kind, helper, first, second in body:
        if kind in OPERANDS:
            operands = [functions[helper], *([functions[first[0][1]]] if next(choices) else [])]
            for operand in reversed(operands) if len(operands) == 2 and next(choices) else operands:
                made_run(functions, operand, choices)
            continue
        if kind in ("start", "write"):
            raise Stopped(kind)
        if helper:
            made_run(functions, functions[helper], choices)
        if kind in ("return", "return call") or (kind == "if" and made_run(functions, first if next(choices) else second, choices)):
            return True
    return False


def made_outcomes(functions: dict[str, tuple[Made, ...]]) -> set[str]:
    """What each way through the made-up ``main`` does first, by a run of every list of choices; nothing for a program of more than ``MOST_WAYS`` ways."""
    outcomes: set[str] = set()
    pending: list[tuple[bool, ...]] = [()]
    for _ in range(2 * MOST_WAYS):
        if not pending:
            return outcomes
        choices = pending.pop()
        try:
            made_run(functions, functions["main"], iter(choices))
        except Stopped as stopped:
            outcomes.add(str(stopped))
        except StopIteration:
            pending += [(*choices, True), (*choices, False)]
        else:
            outcomes.add("neither")
    return set()


def made_functions(seed: int) -> dict[str, tuple[Made, ...]]:
    """Three small functions, the same for the same seed: ``low`` calls nothing, ``high`` calls ``low`` and ``main`` calls both."""
    digits = itertools.chain.from_iterable(hashlib.sha256(f"{seed} {block}".encode()).digest() for block in itertools.count())

    def body(helpers: tuple[str, ...], depth: int) -> tuple[Made, ...]:
        return tuple(statement(helpers, depth) for _ in range(1 + next(digits) % 3))

    def statement(helpers: tuple[str, ...], depth: int) -> Made:
        kinds = ("start", "write", "return", "pass", *(("call", "call", "return call", *OPERANDS) if helpers else ()), *(("if",) * 5 if depth else ()))
        kind = kinds[next(digits) % len(kinds)]
        if kind in OPERANDS:
            return kind, helpers[next(digits) % len(helpers)], (("call", helpers[next(digits) % len(helpers)], (), ()),), ()
        if kind == "if":
            condition = ("", "", *helpers)[next(digits) % (2 + len(helpers))]
            return kind, condition, body(helpers, depth - 1), body(helpers, depth - 1) if next(digits) % 2 else ()
        return kind, helpers[next(digits) % len(helpers)] if "call" in kind else "", (), ()

    return {"low": body((), 1), "high": body(("low",), 1), "main": body(("low", "high"), 2)}


class EntryPoint(unittest.TestCase):
    """Every runner under ``tests/e2e`` that saves a run starts through the one entry point (``data_cache.started``, also through ``minimal_run``), which runs
    the placement check before any write; and no runner builds a temporary path at import."""

    def test_every_runner_that_saves_starts_through_the_entry_point_before_any_write(self) -> None:
        found = sorted(E2E.glob("*.py"))
        self.assertIn(E2E / "commit_guards.py", found)
        self.assertEqual([], [problem for path in found for problem in entry_problems(path.read_text(), path.name)])

    def test_the_scan_names_a_runner_that_saves_without_the_entry_point_or_writes_first_or_at_import(self) -> None:
        saving = "from tests.e2e.run_record import Record\nfrom tests.fast.run_save import sealed_exit\nfrom functools import partial\n"
        saving += "from tests.fast.run_minimal import minimal_run\nfrom tests.fast import data_cache, run_minimal\n"
        numbers = itertools.count()
        starting = "\n\ndef whole(state=None):\n    return minimal_run(run)\n"
        for case, source, wanted in (
            ("no start", saving + "def main():\n    return Record().close_after([])\n", "main does not start"),
            ("a write first", saving + "def main():\n    tempfile.mkdtemp()\n    return minimal_run(run)\n", "main writes before it starts"),
            (
                "a write first, in a helper",
                saving + "def main():\n    helper()\n    return minimal_run(run)\n\ndef helper():\n    Path('x').mkdir()\n",
                "main writes before it starts",
            ),
            (
                "a save by a plain import",
                "import tests.fast.run_minimal\ndef main():\n    run = make()\n    return save(run)\n\ndef save(run):\n    return run.close_after([])\n",
                "main does not start",
            ),
            (
                "a sealed function with no start",
                saving + "def main():\n    return sealed_exit(partial(whole, state))\n\ndef whole(state):\n    return Record().close_after([])\n",
                "main does not start",
            ),
            (
                "a sealed function that writes",
                saving + "def main():\n    sealed_exit(partial(early, 1))\n    return minimal_run(run)\n\ndef early(state):\n    Path('x').mkdir()\n",
                "main writes before it starts",
            ),
            (
                "a partial given to another function",
                saving + "def main():\n    return other(partial(whole, state))\n\ndef whole(state):\n    return minimal_run(run)\n",
                "main does not start",
            ),
            *(
                (
                    "an argument that runs something",
                    saving + f"def main():\n    return sealed_exit({given})" + starting + "\ndef early():\n    Path('x').mkdir()\n",
                    "main does not start",
                )
                for given in (
                    "partial(whole, Path('x').mkdir())",
                    "partial(whole, (lambda: Path('x').mkdir())())",
                    "partial(whole, lambda made=Path('x').mkdir(): made)",
                    "partial(whole, state=early())",
                    "partial(whole, [1, early()])",
                    "partial(whole, *early())",
                    "partial(whole, **options)",
                    "partial(whole, early().state)",
                    "partial(whole, f'{early()}')",
                    "partial(whole, state[early()])",
                    "partial(whole, early() or 1)",
                    "partial(partial(whole, 1), 1)",
                    "whole, final=early()",
                    "whole, final=(1, early())",
                )
            ),
            *(
                (
                    "a relative import",
                    saving.replace(f"from {module} ", f"from .{module} ") + "def main():\n    return sealed_exit(partial(whole, 1))" + starting,
                    "main does not start",
                )
                for module in ("functools", "tests.fast.run_save", "tests.fast.run_minimal")
            ),
            *(
                ("a name of another owner", saving + f"def main():\n    return {call}\n\ndef go():\n    return minimal_run(run)\n", "main does not start")
                for call in (
                    "other.started(body, runs)",
                    "other.minimal_run(run)",
                    "started(body, runs)",
                    "record.data_cache.started(body, runs)",
                    "other.go()",
                )
            ),
            (
                "a start of another module",
                saving.replace("fast.run_minimal", "e2e.other") + "def main():\n    return minimal_run(run)\n",
                "main does not start",
            ),
            (
                "a module of another folder",
                saving.replace("fast import", "e2e import") + "def main():\n    return run_minimal.minimal_run(run)\n",
                "main does not start",
            ),
            ("a start defined again", saving + "def main():\n    return minimal_run(run)\n\ndef minimal_run(run):\n    return 0\n", "main does not start"),
            (
                "a start bound by a handler",
                saving + "def main():\n    try:\n        return 1\n    except OSError as minimal_run:\n        return minimal_run(run)\n",
                "main does not start",
            ),
            *(
                (
                    "a write in a called function",
                    saving + f"def main():\n    {call}\n\ndef go():\n{body}\ndef more():\n    early()\n    return minimal_run(run)\n\n"
                    "def early():\n    Path('x').mkdir()\n",
                    "main writes before it starts",
                )
                for call in ("return go()", "return sealed_exit(partial(go, 1))", "with held():\n        return go()")
                for body in (
                    "    Path('x').mkdir()\n    return minimal_run(run)\n",
                    "    early()\n    return data_cache.started(body, runs)\n",
                    "    return more()\n",
                )
            ),
            ("a sealed exit of another owner", saving + "def main():\n    return other.sealed_exit(whole)" + starting, "main does not start"),
            ("a partial of another owner", saving + "def main():\n    return sealed_exit(other.partial(whole, state))" + starting, "main does not start"),
            ("a sealed lambda", saving + "def main():\n    return sealed_exit(lambda: whole())" + starting, "main does not start"),
            ("a sealed exit of two functions", saving + "def main():\n    return sealed_exit(whole, whole)" + starting, "main does not start"),
            (
                "a sealed exit defined again",
                saving + "def main():\n    return sealed_exit(whole)" + starting + "\ndef sealed_exit(run):\n    return 0\n",
                "main does not start",
            ),
            (
                "a partial of another module",
                saving.replace("functools", "other") + "def main():\n    return sealed_exit(partial(whole, 1))" + starting,
                "main does not start",
            ),
            *(
                ("a write on one way", saving + f"def main(teardown=False):\n{body}" + BRANCHES, "main writes before it starts")
                for body in (
                    "    if teardown:\n        return down()\n    Path('x').mkdir()\n    return minimal_run(run)\n",
                    "    if teardown:\n        return minimal_run(run)\n    early()\n    return minimal_run(run)\n",
                    "    if teardown:\n        raise SystemExit(down())\n    early()\n    return minimal_run(run)\n",
                    "    if teardown:\n        return 2\n    early()\n    return minimal_run(run)\n",
                    "    if teardown:\n        down()\n    early()\n    return minimal_run(run)\n",
                    "    if teardown:\n        early()\n        return down()\n    return minimal_run(run)\n",
                    "    if teardown:\n        early()\n        return 2\n    return minimal_run(run)\n",
                    "    if teardown:\n        early()\n    return minimal_run(run)\n",
                    "    if teardown:\n        pass\n    else:\n        early()\n    return minimal_run(run)\n",
                    "    if teardown:\n        return down()\n    elif early():\n        return 2\n    return minimal_run(run)\n",
                    "    if teardown:\n        return down()\n    elif run:\n        early()\n        return down()\n    return minimal_run(run)\n",
                    "    if early():\n        return down()\n    return minimal_run(run)\n",
                    "    if teardown:\n        if teardown is None:\n            early()\n        return down()\n    return minimal_run(run)\n",
                    "    maybe()\n    early()\n    return minimal_run(run)\n",
                    "    return branched()\n",
                    "    return down() or branched()\n",
                )
            ),
            *(
                (
                    "a write after a helper that starts on one way",
                    saving + f"def main():\n    {call}\n    early()\n    return minimal_run(run)\n{helper}{BRANCHES}",
                    "main writes before it starts",
                )
                for helper in MIXED_HELPERS
                for call in MIXED_CALLS
            ),
            *(
                ("a write after a start on one way", saving + f"def main(teardown=False):\n{body}" + BRANCHES, "main writes before it starts")
                for body in (
                    "    down() if teardown else None\n    early()\n    return minimal_run(run)\n",
                    "    teardown and down()\n    early()\n    return minimal_run(run)\n",
                    "    [down() for run in runs]\n    early()\n    return minimal_run(run)\n",
                    "    teardown or teardown is None or down()\n    early()\n    return minimal_run(run)\n",
                    "    return minimal_run(run, early())\n",
                    "    return minimal_run(run, Path('x').mkdir())\n",
                    "    return maybe() or branched()\n",
                    "    return down() or early()\n",
                    "    if teardown and early():\n        return 2\n    return minimal_run(run)\n",
                    "    raise SystemExit(maybe() or early())\n    return minimal_run(run)\n",
                    "    if teardown:\n        maybe()\n    else:\n        down()\n    early()\n",
                    "    with held():\n        maybe()\n    early()\n    return minimal_run(run)\n",
                    "    with held():\n        early()\n        return down()\n",
                )
            ),
            *(
                ("a write after a part that may be skipped", saving + f"def main(teardown=False):\n{body}" + BRANCHES, "main writes before it starts")
                for body in (
                    *(f"    {part}\n    early()\n    return minimal_run(run)\n" for part in SKIPPED_STARTS),
                    "    code: down() = 0\n    early()\n    return minimal_run(run)\n",
                    *(f"    go()\n    early()\n    return minimal_run(run)\n\ndef go():\n    {part}\n    return down()\n" for part in SKIPPED_ENDS),
                    *(f"    {part}\n    return minimal_run(run)\n" for part in SKIPPED_WRITES),
                )
            ),
            *(
                ("an end on every way", saving + f"def main(teardown=False):\n{body}" + BRANCHES, "main does not start")
                for body in (
                    "    if teardown:\n        return 2\n    else:\n        return 3\n    return minimal_run(run)\n",
                    "    raise SystemExit(2)\n    return minimal_run(run)\n",
                )
            ),
            *(
                ("a function's name bound again", saving + f"{main}" + starting, "main does not start")
                for main in (
                    "def main(whole):\n    return whole()",
                    "def main(*whole):\n    return whole()",
                    "def main(*, whole=None):\n    return sealed_exit(whole)",
                    "def main():\n    whole = other\n    return whole()",
                    "def main():\n    whole = other\n    return sealed_exit(partial(whole, 1))",
                    "def main():\n    def whole():\n        return 0\n    return sealed_exit(whole)",
                    "def main():\n    from other import whole\n    return whole()",
                    "def main():\n    import other as whole\n    return whole()",
                    "def main():\n    for whole in others:\n        return whole()",
                    "def main():\n    with other() as whole:\n        return sealed_exit(whole)",
                    "def main():\n    try:\n        return 1\n    except OSError as whole:\n        return whole()",
                    "def main():\n    if (whole := other):\n        return whole()",
                    "def main():\n    return go()\n\ndef go(whole):\n    return whole()",
                )
            ),
            (
                "a parameter that hides a function that writes",
                saving + "def main(early=early):\n    early()\n    return minimal_run(run)\n\ndef early():\n    Path('x').mkdir()\n",
                "main writes before it starts",
            ),
        ):
            with self.subTest(number=next(numbers), case=case, wanted=wanted):
                self.assertEqual([f"runner.py: {wanted} through data_cache.started"], entry_problems(source, "runner.py"))
        at_import = "from tests.e2e import run_record\nfrom tests.fast import data_cache\nLOCK = Path(tempfile.gettempdir())\n"
        at_import += "def main():\n    return data_cache.started(body, runs)\n"
        self.assertEqual(["runner.py: a temporary path at import (['gettempdir'])"], entry_problems(at_import, "runner.py"))
        for case, source in (
            ("a write that a lambda holds", saving + "def main():\n    steps = lambda: Path('x').mkdir()\n    return minimal_run(run, steps)\n"),
            (
                "two calls deep",
                saving
                + "def main():\n    record = make()\n    return go(record)\n\ndef make():\n    return 1\n\ndef go(record):\n    return minimal_run(record)\n",
            ),
            ("a start with a lambda", saving + "def main():\n    return data_cache.started(lambda placement: Record().close_after([]), runs)\n"),
            (
                "a sealed partial with an option",
                saving + "def main():\n    return sealed_exit(partial(whole, state), final=True)\n\ndef whole(state):\n    return minimal_run(run)\n",
            ),
            ("a sealed function", saving + "def main():\n    return sealed_exit(whole)\n\ndef whole():\n    return minimal_run(run)\n"),
            (
                "a sealed partial with plain arguments",
                saving
                + "def main():\n    return sealed_exit(partial(whole, state, run.place, 1, *words, (1, run.state), [state], kept=None), final=run.final)"
                + starting,
            ),
            ("a start by its module", saving + "def main():\n    return run_minimal.minimal_run(run)\n"),
            (
                "a write after the start, in the function that starts",
                saving + "def main():\n    return go()\n\ndef go():\n    def steps():\n        Path('x').mkdir()\n    code = minimal_run(run, steps)\n"
                "    Path('x').mkdir()\n    return code\n",
            ),
            ("a module that saves nothing", "def main():\n    Path('x').mkdir()\n"),
            *(
                ("no write before a start", saving + f"def main(teardown=False):\n{body}" + BRANCHES)
                for body in (
                    "    if teardown:\n        return down()\n    return minimal_run(run)\n",
                    "    if teardown:\n        return 2\n    elif teardown is None:\n        raise SystemExit(2)\n    return minimal_run(run)\n",
                    "    if teardown:\n        code = down()\n    else:\n        code = minimal_run(run)\n    early()\n    return code\n",
                    "    if teardown:\n        code = down()\n        early()\n        return code\n    return minimal_run(run)\n",
                    "    if minimal_run(run):\n        early()\n    return 0\n",
                    "    if teardown:\n        teardown = None\n    return minimal_run(run)\n",
                    "    maybe()\n    return minimal_run(run)\n",
                    "    if teardown:\n        return down()\n    return 2\n",
                    "    if teardown:\n        return down()\n    else:\n        return 2\n",
                    "    if teardown:\n        return down()\n",
                    "    if teardown:\n        return maybe()\n    return down()\n",
                    "    down()\n    early()\n",
                    "    down() if teardown else minimal_run(run)\n    early()\n",
                    "    return Path(down()).mkdir()\n",
                    "    with held():\n        code = down()\n    early()\n    return code\n",
                )
            ),
            *(
                ("a helper that starts on one way", saving + f"def main():\n    {call}\n    return {last}\n{helper}{BRANCHES}")
                for helper in MIXED_HELPERS
                for call in MIXED_CALLS
                for last in ("minimal_run(run)", "2")
            ),
            *(("the return of a helper that starts on one way", saving + f"def main():\n    return go()\n{helper}{BRANCHES}") for helper in MIXED_HELPERS),
            *(
                ("a start in a part that always runs", saving + f"def main(teardown=False):\n    {part}\n    early()\n" + BRANCHES)
                for part in (*SURE_STARTS, *(form.format("down()") for form in WHOLE_FORMS))
            ),
            *(
                ("a part that may be skipped and no write", saving + f"def main(teardown=False):\n    {part}\n    return {last}\n{BRANCHES}")
                for part in SKIPPED_STARTS
                for last in ("minimal_run(run)", "2")
            ),
            ("an annotation that never runs", saving + "def main():\n    code: early() = 0\n    return minimal_run(run)\n" + BRANCHES),
            (
                "a name bound in another function",
                saving + "def main():\n    return go()\n\ndef go():\n    return minimal_run(run)\n\ndef other(go):\n    go = 1\n",
            ),
            ("a name bound in a lambda", saving + "def main():\n    steps = lambda go: go()\n    return go()\n\ndef go():\n    return minimal_run(run)\n"),
        ):
            with self.subTest(number=next(numbers), passes=case):
                self.assertEqual([], entry_problems(source, "runner.py"))

    def test_every_kind_of_syntax_runs_whole_only_by_the_closed_table_and_may_else_be_skipped_in_part(self) -> None:
        """Each expression and statement of this Python, and one that a later Python could add, made with a named part in each field."""
        first = {"BoolOp": {"values 0"}, "Compare": {"left 0", "comparators 0"}, "Assert": {"test 0"}, "While": {"test 0"}, "Match": {"subject 0"}}
        first |= {"For": {"iter 0"}, "AsyncFor": {"iter 0"}}
        later = type("LaterSyntax", (ast.expr,), {"_fields": ("value", "body")})
        by_name, skipped = {kind.__name__ for kind in (*DEFERRED, ast.If, ast.IfExp)}, []
        for kind in (*ast.expr.__subclasses__(), *ast.stmt.__subclasses__()):
            name = kind.__name__
            named = {field: [ast.Name(f"{field} {number}") for number in range(3)] for field in kind._fields}
            node = kind(**{field: items if field in ("values", "comparators") else items[0] for field, items in named.items()})
            given = {item.id for item in ast.iter_child_nodes(node) if isinstance(item, ast.Name)} - ({"annotation 0"} if name == "AnnAssign" else set())
            run, rest = ({item.id for item in found if isinstance(item, ast.Name)} for found in parts(node))
            with self.subTest(kind=name):
                self.assertTrue(run | rest == given and not run & rest, "a part is lost or counted twice")
                self.assertEqual(given if kind in WHOLE else first.get(name, set()), run)
                self.assertEqual(1, (kind in WHOLE) + (name in first) + (name in by_name) + (not run and kind not in WHOLE and name not in by_name))
            skipped += [name] if kind not in WHOLE and name not in first and name not in by_name else []
        wanted = {"ListComp", "SetComp", "DictComp", "GeneratorExp", "Await", "Yield", "YieldFrom", "TypeAlias", later.__name__}
        self.assertEqual(set(), wanted - set(skipped))
        sys.stderr.write(f"syntax that may be skipped in every part: {', '.join(sorted(skipped))}\n")

    def test_the_scan_judges_made_up_functions_as_a_run_of_every_way_through_them_does(self) -> None:
        judged = set()
        small = ((seed, functions, outcomes) for seed in itertools.count() if (outcomes := made_outcomes(functions := made_functions(seed))))
        for seed, functions, outcomes in itertools.islice(small, MADE):
            source = "from tests.fast.run_minimal import minimal_run\n" + "".join(f"\ndef {name}():\n{made_text(body)}" for name, body in functions.items())
            judged.add(frozenset(outcomes))
            with self.subTest(seed=seed, outcomes=sorted(outcomes)):
                self.assertEqual("start" in outcomes and "write" not in outcomes, entry_problems(source, "runner.py") == [])
        self.assertEqual({frozenset(some) for size in (1, 2, 3) for some in itertools.combinations(("neither", "start", "write"), size)}, judged)

    def test_a_write_right_before_the_main_start_of_a_runner_with_an_earlier_way_out_is_named(self) -> None:
        for name, function in (("stream_host", "run_batch"), ("stream_features", "main")):
            if not present(name):
                continue
            source = (E2E / f"{name}.py").read_text()
            body = next(node.body for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name == function)
            (start,) = [node.lineno for node in body if isinstance(node, ast.Return) and "minimal_run(" in ast.unparse(node)]
            lines = source.splitlines(keepends=True)
            planted = "".join([*lines[: start - 1], "    Path('x').mkdir()\n", *lines[start - 1 :]])
            with self.subTest(runner=name):
                self.assertTrue(entry_problems(source, name) == [], "the runner as it is has a problem of its own")
                wanted = [f"{name}: main writes before it starts through data_cache.started"]
                self.assertTrue(entry_problems(planted, name) == wanted, "a folder made right before the start is not named")


class NothingAtImport(unittest.TestCase):
    def test_no_runner_looks_up_stages_or_fills_the_cache_at_import_and_a_refused_setting_does_not_stop_the_import(self) -> None:
        for name in ("silver_patient_split", "bronze_clinical_lab", "silver_reconcile"):
            if not present(name):
                continue
            with (
                self.subTest(runner=name),
                mock.patch.object(data_cache, "configured_cache", side_effect=AssertionError("the cache was made at import")),
                mock.patch.object(data_cache, "run_cache", side_effect=AssertionError("the cache was looked up at import")),
                mock.patch.object(data_cache, "configured_folder", side_effect=AssertionError("the cache was looked up at import")),
                mock.patch.object(data_cache.DataCache, "fill", side_effect=AssertionError("filled at import")),
                mock.patch.object(data_cache.DataCache, "stage", side_effect=AssertionError("staged at import")),
                fresh(name, VITALDB_DATA_CACHE=REFUSED) as module,
            ):
                self.assertTrue(callable(module.main))


DEVELOPMENT_PATIENT = next(patient for patient in range(1, 100000) if is_development(patient))
TEST_PATIENT = next(patient for patient in range(1, 100000) if not is_development(patient))
RECORDING = b"stand-in recording of a development case"


def row(case: int, body: bytes, *, size: int | None = None, patient: int = DEVELOPMENT_PATIENT, slot: str = "short_development") -> Candidate:
    return Candidate(case, patient, case_key(case), len(body) if size is None else size, hashlib.sha256(body).hexdigest(), False, slot)


def release_copy(folder: Path, clinical: bytes, *, second_clinical: bool = False) -> Path:
    """The tracked release pin with the clinical table pinned to ``clinical``, and with a second, different clinical entry after it when asked."""
    release = json.loads(RELEASE_FILE.read_text())
    entry = next(table for table in release["tables"] if table["key"] == CLINICAL_KEY)
    entry.update(size_bytes=len(clinical), sha256=hashlib.sha256(clinical).hexdigest())
    if second_clinical:
        release["tables"].append({**entry, "sha256": hashlib.sha256(b"another table").hexdigest()})
    path = folder / "release.json"
    path.write_text(json.dumps(release))
    return path


@unittest.skipUnless(present("silver_reconcile"), SKIPPED)
class ReconcileExplicitInputs(unittest.TestCase):
    def preflight(self, rows: list[Candidate], staged: Path, alternate: Path | None, hashed: list[Path] | None = None, landed: Path | None = None) -> Any:
        def sha256_of(path: Path) -> str:
            (hashed if hashed is not None else []).append(Path(path))
            return hashlib.sha256(Path(path).read_bytes()).hexdigest()

        given = {**({"SIGNAL_CASE_CACHE": str(alternate)} if alternate is not None else {}), **({"LANDED_CACHE": str(landed)} if landed is not None else {})}
        with (
            mock.patch.object(data_cache, "read_candidates", lambda _: rows),
            fresh("silver_reconcile", **given) as module,
            mock.patch.object(module, "CASES", (7002,)),
            mock.patch.object(module, "read_candidates", lambda _: rows),
            mock.patch.object(module, "file_sha256", sha256_of, create=True),
            mock.patch.object(module, "run_command", lambda *_, **__: SimpleNamespace(returncode=0, stdout=str(10**13))),
        ):
            return module.preflight(minimal(module, "silver_reconcile"), staged)

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reconcile_inputs_"))).resolve()
        self.test_row = row(7003, b"a test case", patient=TEST_PATIENT, slot="short_test")

    def test_the_staged_folder_gives_the_case_files_when_the_owner_names_no_folder(self) -> None:
        staged = write(self.root / "run" / data_cache.recording(7002), RECORDING)
        files = self.preflight([row(7002, RECORDING), self.test_row], self.root / "run", None)
        self.assertEqual(str(staged), files[7002]["source"])

    def test_a_stale_file_of_the_run_folder_never_blocks_a_valid_explicit_copy(self) -> None:
        write(self.root / "run" / data_cache.recording(7002), b"x" * len(RECORDING))
        explicit = write(self.root / "alternate" / data_cache.recording(7002), RECORDING)
        hashed: list[Path] = []
        files = self.preflight([row(7002, RECORDING), self.test_row], self.root / "run", self.root / "alternate", hashed)
        self.assertIsNotNone(files)
        self.assertEqual(str(explicit), files[7002]["source"])
        self.assertEqual([explicit], hashed, "a case file of the run folder was read although the owner named a folder of case files")

    def test_a_case_file_whose_state_cannot_be_read_or_that_is_a_dangling_name_refuses_and_is_never_replaced_by_another_folders_copy(self) -> None:
        rows = [row(7002, RECORDING), self.test_row]
        first = write(self.root / "landed" / data_cache.recording(7002), RECORDING)
        write(self.root / "alternate" / data_cache.recording(7002), RECORDING)
        real = os.stat

        def failing(path: Any, *arguments: Any, **options: Any) -> Any:
            if not isinstance(path, int) and Path(path) == first:
                raise OSError(errno.EIO, "synthetic state error")
            return real(path, *arguments, **options)

        files = self.preflight(rows, self.root / "run", self.root / "alternate", landed=self.root / "landed")
        self.assertEqual(str(first), files[7002]["source"])
        with mock.patch.object(os, "stat", failing):
            self.assertIsNone(self.preflight(rows, self.root / "run", self.root / "alternate", landed=self.root / "landed"))
        first.unlink()
        first.symlink_to(first.with_name("missing-target"))
        self.assertIsNone(self.preflight(rows, self.root / "run", self.root / "alternate", landed=self.root / "landed"))

    def test_each_case_file_needs_exactly_one_valid_pin_and_both_its_size_and_its_sha256(self) -> None:
        write(self.root / "alternate" / data_cache.recording(7002), RECORDING)
        refused = {
            "size": [row(7002, RECORDING, size=len(RECORDING) + 1), self.test_row],
            "two rows, the right one last": [row(7002, b"another pin"), row(7002, RECORDING), self.test_row],
            "two rows, the right one first": [row(7002, RECORDING), row(7002, b"another pin"), self.test_row],
        }
        for label, rows in refused.items():
            with self.subTest(label):
                self.assertIsNone(self.preflight(rows, self.root / "run", self.root / "alternate"))
        self.assertIsNotNone(self.preflight([row(7002, RECORDING), self.test_row], self.root / "run", self.root / "alternate"))

    def test_the_table_pins_of_the_job_need_exactly_one_valid_pin_each(self) -> None:
        release = json.loads(RELEASE_FILE.read_text())
        by_key = {table["key"]: table for table in release["tables"]}
        with fresh("silver_reconcile") as module:
            pins = module.release_pins()
            duplicated = release_copy(self.root, b"a clinical table", second_clinical=True)
            with mock.patch.object(data_cache, "RELEASE_FILE", duplicated), mock.patch.object(module, "RELEASE_FILE", duplicated, create=True):
                self.assertRaises(RuntimeError, module.release_pins)
        self.assertEqual(
            {name: {"sha256": by_key[key]["sha256"], "size": by_key[key]["size_bytes"]} for name, key in (("clinical", CLINICAL_KEY), ("lab", LAB_KEY))}, pins
        )

    def test_a_pinned_table_that_the_spark_user_cannot_read_is_never_bound(self) -> None:
        with fresh("silver_reconcile") as module:
            for mode in (0o600, 0o604, 0o640):
                path = write(self.root / f"table_{mode:o}.csv", b"caseid\n1\n", mode)
                with self.subTest(mode=oct(mode)):
                    with self.assertRaises(RuntimeError) as caught:
                        module.mount_for(str(path), "/pinned/clinical_data.csv")
                    self.assertNotIn(str(self.root), str(caught.exception))
            readable = write(self.root / "table.csv", b"caseid\n1\n", 0o644)
            self.assertEqual(str(readable), module.mount_for(str(readable), "/pinned/clinical_data.csv")["source"])

    def test_a_source_whose_repository_ancestor_cannot_be_compared_is_refused(self) -> None:
        source = write(self.root / "sources" / "clinical_data.csv", b"caseid\n1\n")
        real = os.path.samefile

        def samefile(left: Any, right: Any) -> bool:
            if Path(left) == self.root:
                raise OSError(errno.EIO, "synthetic identity error")
            return real(left, right)

        with fresh("silver_reconcile") as module:
            self.assertEqual(str(source), module.resolve_source(str(source)))
            with mock.patch.object(os.path, "samefile", samefile), self.assertRaises(RuntimeError) as caught:
                module.resolve_source(str(source))
        self.assertNotIn(str(self.root), str(caught.exception))


@unittest.skipUnless(present("silver_patient_split"), SKIPPED)
class PatientSplitPins(unittest.TestCase):
    def test_the_clinical_table_needs_exactly_one_valid_pin(self) -> None:
        module = import_runner("silver_patient_split")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="split_pins_"))).resolve()
        table = write(folder / "clinical_data.csv", b"caseid,subjectid\n1,2\n")
        answers = []
        for second in (False, True):
            release = release_copy(folder, table.read_bytes(), second_clinical=second)
            with (
                mock.patch.object(data_cache, "RELEASE_FILE", release),
                mock.patch.object(module, "RELEASE_FILE", release, create=True),
                mock.patch.object(module, "run_command", lambda *_, **__: SimpleNamespace(returncode=0, stdout=f"{10**13}\n")),
            ):
                answers.append(module.preflight(minimal(module, "silver_patient_split"), table))
        self.assertEqual([True, False], answers)

    def test_the_clinical_table_needs_both_the_size_and_the_sha256_of_its_pin(self) -> None:
        module = import_runner("silver_patient_split")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="split_size_"))).resolve()
        body = b"caseid,subjectid\n1,2\n"
        table = write(folder / "clinical_data.csv", body)
        release = json.loads(release_copy(folder, body).read_text())
        entry = next(item for item in release["tables"] if item["key"] == CLINICAL_KEY)
        answers = []
        for change in ({}, {"size_bytes": len(body) + 1}, {"sha256": hashlib.sha256(b"other").hexdigest()}):
            entry_changed = {**entry, **change}
            (folder / "changed.json").write_text(json.dumps({**release, "tables": [entry_changed if item is entry else item for item in release["tables"]]}))
            with (
                mock.patch.object(data_cache, "RELEASE_FILE", folder / "changed.json"),
                mock.patch.object(module, "RELEASE_FILE", folder / "changed.json", create=True),
                mock.patch.object(module, "run_command", lambda *_, **__: SimpleNamespace(returncode=0, stdout=f"{10**13}\n")),
            ):
                answers.append(module.preflight(minimal(module, "silver_patient_split"), table))
        self.assertEqual([True, False, False], answers)

    def test_a_clinical_table_whose_state_or_bytes_cannot_be_read_fails_the_check_and_raises_nothing(self) -> None:
        module = import_runner("silver_patient_split")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="split_unreadable_"))).resolve()
        table = write(folder / "clinical_data.csv", b"caseid,subjectid\n1,2\n")
        release = release_copy(folder, table.read_bytes())
        real = os.stat

        def failing(path: Any, *arguments: Any, **options: Any) -> Any:
            if not isinstance(path, int) and Path(path) == table:
                raise OSError(errno.EIO, "synthetic state error")
            return real(path, *arguments, **options)

        answers = []
        for failure in (None, mock.patch.object(os, "stat", failing), mock.patch.object(module, "file_sha256", side_effect=OSError(errno.EIO, "synthetic"))):
            with (
                failure or contextlib.nullcontext(),
                mock.patch.object(data_cache, "RELEASE_FILE", release),
                mock.patch.object(module, "RELEASE_FILE", release, create=True),
                mock.patch.object(module, "run_command", lambda *_, **__: SimpleNamespace(returncode=0, stdout=f"{10**13}\n")),
            ):
                answers.append(module.preflight(minimal(module, "silver_patient_split"), table))
        self.assertEqual([True, False, False], answers)


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class BronzeSource(unittest.TestCase):
    def test_a_table_whose_state_or_bytes_cannot_be_read_is_not_verified_and_raises_nothing(self) -> None:
        module = import_runner("bronze_clinical_lab")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bronze_unreadable_"))).resolve()
        bodies = {data_cache.CLINICAL: f"caseid,preop_cr\n{module.CLINICAL_KEY_CASE},0.5\n".encode(), data_cache.LAB: b"caseid,dt,name,result\n1,2,x,3\n"}
        pins = {name: data_cache.Pin(name, len(body), hashlib.sha256(body).hexdigest()) for name, body in bodies.items()}
        clinical = write(folder / data_cache.CLINICAL, bodies[data_cache.CLINICAL])
        write(folder / data_cache.LAB, bodies[data_cache.LAB])
        real = os.stat

        def failing(path: Any, *arguments: Any, **options: Any) -> Any:
            if not isinstance(path, int) and Path(path) == clinical:
                raise OSError(errno.EIO, "synthetic state error")
            return real(path, *arguments, **options)

        answers = []
        for number, failure in enumerate(
            (None, mock.patch.object(os, "stat", failing), mock.patch.object(publisher, "file_sha256", side_effect=OSError(errno.EIO, "synthetic")))
        ):
            with failure or contextlib.nullcontext(), mock.patch.object(data_cache, "real_pin", pins.__getitem__):
                answers.append(module.Source(folder, "development", folder / f"scratch_{number}").verified)
        self.assertEqual([True, False, False], answers)


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class BronzeStage(unittest.TestCase):
    def test_the_stage_is_readable_by_the_spark_user_and_an_unreadable_folder_is_never_bound(self) -> None:
        module = import_runner("bronze_clinical_lab")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bronze_stage_"))).resolve()
        raw = {data_cache.CLINICAL: b"caseid,preop_cr\n908,0.25\n", data_cache.LAB: b"caseid,dt,name,result\n908,0,x,1\n"}
        for name, body in raw.items():
            write(folder / "raw" / name, body)
        pins = {name: data_cache.Pin(f"vitaldb/1.0.0/{name}", len(body), hashlib.sha256(body).hexdigest()) for name, body in raw.items()}
        release = folder / "root" / "tests" / "fixtures" / "vitaldb" / "release.json"
        release.parent.mkdir(parents=True)
        release.write_text(json.dumps({"tables": [{"key": pin.key, "sha256": pin.sha256, "size_bytes": pin.size_bytes} for pin in pins.values()]}))
        stage = folder / "stage"
        stage.mkdir(mode=0o700)
        with mock.patch.object(module, "ROOT", folder / "root"), mock.patch.object(data_cache, "real_pin", lambda name: pins[name]):
            source = module.Source(folder / "raw", "development", stage)
            other = {name: data_cache.Pin(pin.key, pin.size_bytes + 1, pin.sha256) for name, pin in pins.items()}
            with mock.patch.object(data_cache, "real_pin", lambda name: other[name]):
                self.assertFalse(module.Source(folder / "raw", "development", folder / "stage_size").verified)
            write(folder / "raw" / data_cache.LAB, b"caseid,dt,name,result\n908,0,x,2\n")
            self.assertFalse(module.Source(folder / "raw", "development", folder / "stage_bytes").verified)
            write(folder / "raw" / data_cache.LAB, raw[data_cache.LAB])
        self.assertTrue(source.verified)
        # The tables are in a folder of their own in the stage, which the Spark user reads; the stage itself stays the run's own.
        tables = source.folder
        self.assertEqual((stage, 0o700), (tables.parent, stat.S_IMODE(os.stat(stage).st_mode)))
        self.assertTrue(all(data_cache.spark_can_read(os.stat(path)) for path in (tables, *tables.iterdir())))
        (folder / "registry").mkdir()
        registry = run_registry.Registry(folder / "registry", "0a1b2c3d")
        stack = module.Stack(folder, minimal(module, "bronze_clinical_lab"), registry, "p5-clinlab-0a1b2c3d", "stand-in")
        started: list[list[str]] = []

        def run(_program: str, words: list[str], **_: Any) -> SimpleNamespace:
            started.append(words)
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        tables.chmod(0o700)
        with mock.patch.object(proven_gate, "run_command", run), self.assertRaises(RuntimeError):
            stack.start("", ["stand-in"], data=tables, python_helper=True)
        self.assertEqual([], started)


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class BronzeStageErrors(unittest.TestCase):
    def test_a_stage_whose_entry_kind_or_listing_cannot_be_read_is_never_bound_and_no_job_starts(self) -> None:
        module = import_runner("bronze_clinical_lab")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bronze_stage_errors_"))).resolve()
        stage = folder / "stage"
        write(stage / data_cache.CLINICAL, b"caseid\n908\n")
        stage.chmod(0o755)
        (folder / "registry").mkdir()
        registry = run_registry.Registry(folder / "registry", "0a1b2c3d")
        stack = module.Stack(folder, minimal(module, "bronze_clinical_lab"), registry, "p5-clinlab-0a1b2c3d", "stand-in")
        started: list[list[str]] = []

        def run(_program: str, words: list[str], **_: Any) -> SimpleNamespace:
            started.append(words)
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        self.assertTrue(data_cache.spark_can_read_folder(stage))
        with (
            mock.patch.object(proven_gate, "run_command", run),
            entry_kind_failure(stage, data_cache.CLINICAL),
            self.assertRaises(RuntimeError),
        ):
            stack.start("", ["stand-in"], data=stage, python_helper=True)
        self.assertEqual(([], 0, []), (started, stack.jobs, registry.entries()))


if __name__ == "__main__":
    unittest.main()
