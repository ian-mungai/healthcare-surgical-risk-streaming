"""Every write of a run, a fill or a save goes through the places that its one placement check admitted (``tests/fast/data_cache.py``).

Every file, folder and pin below is a stand-in. Docker, Git and the publisher are stand-ins too: nothing runs and nothing is downloaded.

Failure modes covered here (written before the code):

- A runner's shared download writes the published tables into a folder that the owner names and that is the data cache, lies in it or holds it.
- A Ctrl-C at an edge of the fill's download leaves the cleanup open to a second Ctrl-C: the fill's folder stays and nothing says so.
- The save checks the placement again after the work, and a lookup that fails then loses the record.
- A runner writes (a copy of the image pin file) before its placement check, also while it is imported.
- A folder that is not there yet and the cache setting differ only in letter case on a volume that does not tell them apart, so a run writes into the cache.
- A link inside an admitted folder takes a write into the cache.
- A Ctrl-C after the placement check leaves the fill command with a traceback.
- The cache setting is a link and the fill writes into its target.
- A write goes to a place that the placement check did not admit: outside its folders, through ``..``, by a relative path, or through a link.
- A new write or removal of the runner and cache modules does not take its path from the admitted places (a source scan fails on it, also for a call whose
  path it cannot find).
- A run folder that is a link, or is reached through one, is followed before the placement checks it, so a staging writes at the link's target.
- A staging or a fill with no placement, or into a folder that its placement did not admit, makes a placement of its own and writes.
- A run whose cache setting is refused stages into the folder that the setting names.
- A folder that is admitted by a path through a link inside an admitted folder gives the link's target to the run.
- The folders that one run admitted stay admitted for the next run of the same process.
- A save that prints or is made blocked after its run ended can no longer write its record.
- A save, a record or a cleanup removes a file in a folder that no placement admitted.
- A run, its teardown or its save removes a folder that an earlier or interrupted run recorded, or any folder that its own placement did not admit: such
  a folder is left, named in the record of the run for the owner to remove.
- A save, withheld or not, removes a file or a folder that it did not write itself (an earlier run's scratch folder in the folder that the runner gave).
- The names and the count that a record holds for the owner come from more than one place: a runner extends them with a reply, a count discloses a reply's
  rows, an identifier in a folder name passes the scan, a legacy save takes a typed name that no registry holds, a registry that the run found is lost when
  the new registry cannot start or the teardown raises, and a host folder that the host could not remove is checked on the local disk or not named at all.
- A direct save checks the placement again for each write, and a later lookup that fails loses the record.
"""

from __future__ import annotations

import ast
import contextlib
import errno
import functools
import hashlib
import io
import json
import os
import secrets
import shutil
import signal
import sys
import tempfile
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import FrameType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.infra.runner_imports import DiskSource, closure
from scripts.project_config import ROOT
from scripts.sample import publisher
from tests.e2e import deadline, run_record
from tests.fast import data_cache, run_data, run_minimal, run_registry, run_save, test_file_write_scan
from tests.fast.data_cache import DataCacheError, Pin
from tests.fast.runner_import import E2E, import_runner, present, safe_execute
from tests.fast.sealed_record import sealed_observed
from tests.fast.stand_in_data_cache import snapshot

BODY = b"synthetic publisher bytes"
PIN = Pin("stand-in", len(BODY), hashlib.sha256(BODY).hexdigest())
REVISION = "c" * 40
DIGEST = "b" * 64
SPARK_PIN = "synthetic/review@sha256:" + "a" * 64
FIXED_STOP = "the fill was interrupted"
SKIPPED = "the untracked runners are not on this machine"
WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC


# The audit events of Python that write, and the place of the written path among their arguments.
WRITING_EVENTS = {
    "os.mkdir": 0,
    "tempfile.mkdtemp": 0,
    "tempfile.mkstemp": 0,
    "os.rename": 1,
    "os.link": 1,
    "os.symlink": 1,
    "os.chmod": 0,
    "shutil.copyfile": 1,
    "shutil.copytree": 1,
}
RECORDERS: list[list[tuple[str, str]]] = []


def audit(event: str, arguments: tuple[Any, ...]) -> None:
    if not RECORDERS:
        return
    if event == "open":
        path, mode, flags = arguments
        writes = (isinstance(mode, str) and set(mode) & set("wax+")) or (isinstance(flags, int) and flags & WRITE_FLAGS)
        if not writes or isinstance(path, int):
            return
    elif event in WRITING_EVENTS:
        path = arguments[WRITING_EVENTS[event]]
    else:
        return
    text = os.fsdecode(path) if isinstance(path, (str, bytes, os.PathLike)) else str(path)
    if "__pycache__" not in text and text != os.devnull:
        RECORDERS[-1].append((event, text))


sys.addaudithook(audit)


@contextlib.contextmanager
def recorded_writes() -> Iterator[list[tuple[str, str]]]:
    """Every call that writes while the block runs, of any module, as Python's own audit events report it."""
    found: list[tuple[str, str]] = []
    with mock.patch.object(sys, "dont_write_bytecode", True):
        RECORDERS.append(found)
        try:
            yield found
        finally:
            RECORDERS.remove(found)


def captured(call: Callable[[], int]) -> tuple[int | str, str, list[str]]:
    """The exit code of ``call`` (or the name of the exception that left it), its output and its lines on standard error."""
    out, errors = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(errors):
        try:
            code: int | str = call()
        except (DataCacheError, KeyboardInterrupt) as error:
            code = type(error).__name__
    return code, out.getvalue(), errors.getvalue().splitlines()


def case_insensitive_volume(folder: Path) -> bool:
    probe = folder / "case-probe"
    probe.mkdir()
    return probe.with_name("CASE-PROBE").is_dir()


class Places(unittest.TestCase):
    """A checkout, a data cache and a temporary root of the test, apart from each other, as the placement check sees them."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="admission_"))).resolve()
        self.repo = self.root / "checkout"
        self.cache = self.root / "cache"
        self.temporary = self.root / "temporary"
        for folder in (self.repo, self.cache, self.temporary):
            folder.mkdir()
        self.enterContext(mock.patch.object(data_cache, "ROOT", self.repo))
        self.enterContext(mock.patch.object(data_cache, "TEMPORARY_ROOTS", ()))
        self.enterContext(mock.patch.object(run_record, "ROOT", self.repo))
        self.enterContext(mock.patch.object(tempfile, "tempdir", str(self.temporary)))
        self.enterContext(mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(self.cache)}))

    def refused(self, call: Callable[[], object]) -> None:
        """The call refuses with a data cache refusal, and it writes nothing."""
        with recorded_writes() as writes, self.assertRaises(DataCacheError):
            call()
        self.assertEqual([], writes)


class AdmittedPaths(Places):
    def placement(self) -> data_cache.Placement:
        return data_cache.place(self.repo / "runs")

    def test_a_place_in_the_runs_folder_or_the_temporary_root_is_admitted_also_before_it_is_there(self) -> None:
        placed = self.placement()
        for path in (self.repo / "runs", self.repo / "runs" / "one" / "record.json", self.temporary / "scratch" / "file", self.temporary):
            with self.subTest(path=str(path.relative_to(self.root))):
                self.assertEqual(path, placed.write_path(path))

    def test_a_place_outside_the_admitted_folders_a_parent_name_or_a_relative_path_is_refused(self) -> None:
        placed = self.placement()
        for path in (
            self.root / "elsewhere",
            self.repo / "record.json",
            self.cache / "file",
            self.temporary / ".." / "cache" / "file",
            Path("relative/file"),
            self.root,
        ):
            with self.subTest(path=str(path)):
                self.refused(functools.partial(placed.write_path, path))

    def test_a_link_in_an_admitted_folder_is_refused_on_the_way_and_at_the_end_also_when_it_stays_inside(self) -> None:
        placed = self.placement()
        inner = self.temporary / "inner"
        inner.mkdir()
        (self.temporary / "to_cache").symlink_to(self.cache, target_is_directory=True)
        (self.temporary / "to_inner").symlink_to(inner, target_is_directory=True)
        (self.temporary / "dangling").symlink_to(self.cache / "missing")
        for path in (self.temporary / "to_cache" / "file", self.temporary / "to_inner" / "file", self.temporary / "to_inner", self.temporary / "dangling"):
            with self.subTest(path=path.name):
                self.refused(functools.partial(placed.write_path, path))

    def test_a_link_above_an_admitted_folder_names_the_same_place(self) -> None:
        placed = self.placement()
        alias = self.root / "alias"
        alias.symlink_to(self.root, target_is_directory=True)
        self.assertEqual(alias / "temporary" / "file", placed.write_path(alias / "temporary" / "file"))

    def test_a_link_to_an_admitted_folder_itself_or_below_the_alias_is_refused(self) -> None:
        placed = self.placement()
        direct = self.root / "direct"
        direct.symlink_to(self.temporary, target_is_directory=True)
        alias = self.root / "alias"
        alias.symlink_to(self.root, target_is_directory=True)
        (self.temporary / "to_cache").symlink_to(self.cache, target_is_directory=True)
        for path in (direct / "file", direct, alias / "temporary" / "to_cache" / "file"):
            with self.subTest(path=str(path.relative_to(self.root))):
                self.refused(functools.partial(placed.write_path, path))

    def test_a_state_that_cannot_be_read_on_the_way_is_refused(self) -> None:
        placed = self.placement()
        inner = self.temporary / "inner"
        inner.mkdir()
        real = os.lstat

        def failing(path: Any, *arguments: Any, **options: Any) -> os.stat_result:
            if not isinstance(path, int) and Path(path) == inner:
                raise OSError(errno.EIO, "synthetic")
            return real(path, *arguments, **options)

        with mock.patch.object(os, "lstat", failing):
            self.refused(functools.partial(placed.write_path, inner / "file"))

    def test_the_fill_admits_its_cache_folder_and_the_folders_above_it_only(self) -> None:
        named = self.root / "new" / "cache"
        with mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(named)}), mock.patch.object(data_cache, "refused_roots", lambda: ()):
            placed = data_cache.place(self.repo / "runs", fill=True)
        for path in (named, named / "sha256" / "name", named.parent, self.root):
            with self.subTest(admitted=str(path)):
                self.assertEqual(path, placed.write_path(path))
        for path in (self.temporary / "file", self.repo / "runs" / "file", self.root / "other"):
            with self.subTest(refused=str(path)):
                self.refused(functools.partial(placed.write_path, path))

    def test_a_run_folder_scratch_folder_and_registry_are_made_in_the_admitted_folders(self) -> None:
        run = run_minimal.MinimalRun(run_minimal.MinimalRecord("synthetic", "synthetic", "synthetic", sources=()), self.repo / "runs")
        run.start()
        scratch = run_registry.scratch_folder(run.registry, "synthetic")
        folder = run.folder or self.root
        self.assertEqual((self.repo / "runs", self.temporary), (folder.parent, scratch.parent))
        self.assertIs(run.registry.placement, data_cache.admitted(scratch / "file"))
        self.assertIs(run.registry.placement, data_cache.admitted(folder / "record.json"))

    def test_the_scratch_folder_of_the_stop_rule_is_made_in_the_runs_temporary_root_and_never_in_a_default_folder(self) -> None:
        placed = self.placement()
        other = self.root / "other"
        other.mkdir()

        def body(_: data_cache.Placement) -> int:
            with mock.patch.object(tempfile, "tempdir", str(other)):
                self.assertEqual(placed.temporary, run_save.scratch_folder("synthetic_").parent)
            return 0

        self.assertEqual(0, data_cache.started(body, self.repo / "runs"))
        with mock.patch.object(tempfile, "tempdir", str(self.cache)):
            self.refused(functools.partial(run_save.scratch_folder, "synthetic_"))

    def test_a_save_into_a_run_folder_that_holds_a_link_into_the_cache_writes_nothing_there(self) -> None:
        run_folder = self.temporary / "given"
        run_folder.mkdir()
        (run_folder / "log.txt.part").symlink_to(self.cache / "log.txt")
        before = snapshot(self.cache)
        with self.assertRaises(DataCacheError):
            run_save.stage(run_folder / "log.txt", "a line\n", run_save.write_text)
        self.assertEqual(before, snapshot(self.cache))

    def test_staging_refuses_a_subfolder_link_into_the_cache_before_any_write_or_download(self) -> None:
        asked: list[str] = []
        run = run_minimal.MinimalRun(run_minimal.MinimalRecord("synthetic", "synthetic", "synthetic", sources=()), self.repo / "runs")
        run.start()
        folder = run_registry.scratch_folder(run.registry, "synthetic")
        (folder / "vital_files").symlink_to(self.cache, target_is_directory=True)

        def fetch(key: str, target: Path) -> None:
            asked.append(key)
            target.write_bytes(BODY)

        with mock.patch.object(data_cache, "real_pin", lambda _: PIN), mock.patch.object(data_cache, "fetch_pinned", fetch), recorded_writes() as writes:
            result = data_cache.stage_configured(folder, data_cache.CLINICAL, "vital_files/0001.vital")
        self.assertEqual((None, [], [], []), (result, asked, writes, list(self.cache.iterdir())))


class LetterCase(Places):
    def deadline_case(self, record: run_record.Record, _log: list[str], _marker: str) -> None:
        record.expect("synthetic case", "synthetic step", "expected", "observed", True)

    def test_an_absent_runs_folder_and_a_cache_setting_that_differs_only_in_letter_case_refuse_before_any_write(self) -> None:
        if not case_insensitive_volume(self.root):
            self.skipTest("this volume tells letter cases apart")
        for cache in (self.repo / "RUNS", self.repo / "Runs" / "inner", self.root / "CHECKOUT" / "RUNS"):
            with self.subTest(cache=str(cache.relative_to(self.root))), mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(cache)}):
                self.refused(functools.partial(data_cache.place, self.repo / "runs"))
                with (
                    mock.patch.object(deadline, "recorded_state", return_value=(REVISION, DIGEST)),
                    mock.patch.object(deadline, "run_cases", self.deadline_case),
                    mock.patch.object(deadline, "stop_marked", return_value=None),
                    recorded_writes() as writes,
                ):
                    result = captured(lambda: deadline.main([]))
                self.assertEqual(((1, "", [data_cache.OVERLAP]), []), (result, writes))

    def test_names_that_differ_only_in_letter_case_are_one_place_exactly_where_the_volume_does_not_tell_them_apart(self) -> None:
        for insensitive in (True, False):
            with self.subTest(insensitive=insensitive), mock.patch.object(data_cache, "case_insensitive", lambda _, found=insensitive: found):
                self.assertIs(insensitive, data_cache.overlap(self.root / "absent", self.root / "ABSENT" / "inner"))
                self.assertTrue(data_cache.overlap(self.root / "absent", self.root / "absent" / "inner"))
                self.assertFalse(data_cache.overlap(self.root / "absent", self.root / "another"))

    def test_the_volume_is_asked_without_a_write_and_gives_the_answer_that_a_probe_folder_gives(self) -> None:
        expected = case_insensitive_volume(self.root)
        with recorded_writes() as writes:
            self.assertIs(expected, data_cache.case_insensitive(self.repo))
        self.assertEqual([], writes)


class SavedOnce(Places):
    def test_the_legacy_save_reuses_the_placement_of_its_run_and_never_checks_it_again(self) -> None:
        real = data_cache.place
        calls: list[int] = []

        def place(*arguments: Any, **options: Any) -> data_cache.Placement:
            calls.append(1)
            if len(calls) > 1:
                raise DataCacheError(data_cache.OVERLAP)
            return real(*arguments, **options)

        def case(record: run_record.Record, _log: list[str], _marker: str) -> None:
            record.expect("synthetic case", "synthetic step", "expected", "observed", True)

        with (
            mock.patch.object(deadline, "recorded_state", return_value=(REVISION, DIGEST)),
            mock.patch.object(deadline, "run_cases", case),
            mock.patch.object(deadline, "stop_marked", return_value=None),
            mock.patch.object(data_cache, "place", place),
        ):
            code, _, _ = captured(lambda: deadline.main([]))
        self.assertEqual((0, 1, 1), (code, len(calls), len(list((self.repo / "runs").glob("*/record.json")))))

    def direct_record(self) -> run_record.Record:
        record = run_record.Record("synthetic review", "catalog_proof", "synthetic replay")
        run_data.admit_no_case_tables(record)
        record.expect("synthetic case", "control", "synthetic check", "held", True)
        return record

    def test_a_direct_save_into_a_given_folder_checks_the_placement_once(self) -> None:
        given = self.temporary / "evidence"
        given.mkdir()
        with mock.patch.object(data_cache, "place", wraps=data_cache.place) as placed:
            code = run_save.save_run(self.direct_record(), [], {}, folder=given, runs=self.repo / "runs", echo=False)
        self.assertEqual((0, 1, True), (code, placed.call_count, (given / "record.json").is_file()))

    def test_a_direct_save_keeps_its_record_when_a_later_lookup_of_the_places_would_fail(self) -> None:
        given = self.temporary / "evidence"
        given.mkdir()
        real = data_cache.place
        calls: list[int] = []

        def place(*arguments: Any, **options: Any) -> data_cache.Placement:
            calls.append(1)
            if len(calls) > 1:
                raise DataCacheError(data_cache.OVERLAP)
            return real(*arguments, **options)

        with mock.patch.object(data_cache, "place", place):
            code, _, errors = captured(lambda: run_save.save_run(self.direct_record(), [], {}, folder=given, runs=self.repo / "runs", echo=False))
        self.assertEqual((0, [], True), (code, errors, (given / "record.json").is_file()))

    def test_a_direct_save_into_a_new_folder_checks_the_placement_once(self) -> None:
        (self.repo / "runs").mkdir()
        with mock.patch.object(data_cache, "place", wraps=data_cache.place) as placed:
            code = run_save.save_run(self.direct_record(), [], {}, runs=self.repo / "runs", echo=False)
        self.assertEqual((0, 1, 1), (code, placed.call_count, len(list((self.repo / "runs").glob("*/record.json")))))


class Fill(Places):
    """``python -m tests.fast.data_cache fill`` with the stand-in pin and read."""

    NAME = ".fill-" + "1" * 32

    def setUp(self) -> None:
        super().setUp()
        self.fetches: list[Path] = []
        self.enterContext(mock.patch.object(data_cache, "real_pin", return_value=PIN))
        self.enterContext(mock.patch.object(data_cache, "fetch_pinned", self.fetch))
        self.enterContext(mock.patch.object(secrets, "token_hex", return_value="1" * 32))
        self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, signal.default_int_handler))
        self.addCleanup(signal.pthread_sigmask, signal.SIG_SETMASK, signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGINT}))

    def fetch(self, _key: str, target: Path) -> None:
        self.fetches.append(target)
        target.write_bytes(BODY)

    def fill(self) -> tuple[int | str, str, list[str]]:
        return captured(lambda: data_cache.main(["fill"]))

    def test_a_cache_setting_that_is_a_link_refuses_the_fill_before_any_read_or_write(self) -> None:
        alias = self.root / "cache-alias"
        alias.symlink_to(self.cache, target_is_directory=True)
        dangling = self.root / "dangling-alias"
        dangling.symlink_to(self.root / "absent", target_is_directory=True)
        home = self.root / "home"
        default = home.joinpath(*data_cache.DEFAULT_PARTS)
        default.parent.mkdir(parents=True)
        default.symlink_to(self.cache, target_is_directory=True)
        for label, setting in (("a link", str(alias)), ("a dangling link", str(dangling)), ("a link at the default place", "")):
            with (
                self.subTest(setting=label),
                mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: setting}),
                mock.patch.object(Path, "home", return_value=home),
                recorded_writes() as writes,
            ):
                result = self.fill()
                self.assertEqual(((1, "", [data_cache.LINK]), [], []), (result, writes, self.fetches))

    def test_a_link_above_the_cache_folder_is_not_a_linked_cache_folder(self) -> None:
        alias = self.root / "alias"
        alias.symlink_to(self.root, target_is_directory=True)
        with mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(alias / "cache")}):
            self.assertEqual((0, f"{data_cache.FILLED}\n", []), self.fill())

    def test_a_ctrl_c_after_the_placement_check_is_the_fixed_line_and_exit_one(self) -> None:
        started = data_cache.started.__code__
        lines: list[int] = []

        def count(frame: FrameType, activity: str, _detail: object) -> Any:
            if frame.f_code is started and activity == "line":
                lines.append(frame.f_lineno)
            return count

        prior = sys.gettrace()
        sys.settrace(count)
        try:
            self.assertEqual(0, self.fill()[0])
        finally:
            sys.settrace(prior)
        shutil.rmtree(self.cache / "sha256")
        reached = list(dict.fromkeys(lines))
        placing = next(line for line in reached if "place(" in Path(data_cache.__file__).read_text().splitlines()[line - 1])
        for edge in reached[reached.index(placing) + 1 :]:
            fired: list[int] = []

            def stop(frame: FrameType, activity: str, _detail: object, edge: int = edge, fired: list[int] = fired) -> Any:
                if frame.f_code is started and activity == "line" and frame.f_lineno == edge and not fired:
                    fired.append(edge)
                    signal.raise_signal(signal.SIGINT)
                return functools.partial(stop, edge=edge, fired=fired)

            with self.subTest(line=edge):
                sys.settrace(stop)
                try:
                    result = self.fill()
                finally:
                    sys.settrace(prior)
                self.assertEqual(([edge], 1, [FIXED_STOP]), (fired, result[0], result[2]))
                self.assertFalse((self.cache / self.NAME).exists())
                shutil.rmtree(self.cache / "sha256", ignore_errors=True)

    def test_a_ctrl_c_from_a_run_body_is_not_taken_for_a_stop_during_its_placement_check(self) -> None:
        def body(_: data_cache.Placement) -> int:
            raise KeyboardInterrupt

        self.assertEqual(("KeyboardInterrupt", "", []), captured(lambda: data_cache.started(body, self.repo / "runs")))
        self.assertEqual([], data_cache.ACTIVE)

    def opcodes(self, stop_at: int | None) -> tuple[int, tuple[int | str, str, list[str]], list[bool], bool]:
        """A fill with a Ctrl-C at the ``stop_at``-th step (a bytecode instruction) of the data cache code and of ``contextlib`` while the fill's own folder is
        there, and a second Ctrl-C when that folder is removed. Gives the count of the steps, the result, whether SIGINT was blocked at each removal and
        whether the folder was left."""
        files = {data_cache.__file__, contextlib.__file__}
        own = self.cache / self.NAME
        count = 0
        removing: list[bool] = []
        real_remove = shutil.rmtree

        def trace(frame: FrameType, activity: str, _detail: object) -> Any:
            nonlocal count
            if frame.f_code.co_filename not in files:
                return None
            frame.f_trace_opcodes = True
            if activity == "opcode" and own.exists() and not removing:
                count += 1
                if count == stop_at:
                    signal.raise_signal(signal.SIGINT)
            return trace

        def remove(path: Any, *arguments: Any, **options: Any) -> None:
            if Path(path) == own:
                removing.append(signal.SIGINT in signal.pthread_sigmask(signal.SIG_BLOCK, set()))
                signal.raise_signal(signal.SIGINT)
            real_remove(path, *arguments, **options)

        prior = sys.gettrace()
        with mock.patch.object(shutil, "rmtree", remove):
            sys.settrace(trace)
            try:
                result = self.fill()
            finally:
                sys.settrace(prior)
        return count, result, removing, own.exists()

    def test_a_ctrl_c_at_any_step_while_the_fills_folder_is_there_keeps_its_cleanup_held(self) -> None:
        steps = self.opcodes(None)[0]
        self.assertGreater(steps, 100)
        shutil.rmtree(self.cache / "sha256")
        for step in range(1, steps + 1):
            _, result, removing, left = self.opcodes(step)
            mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
            found = (result, removing, left, signal.SIGINT in mask, signal.getsignal(signal.SIGINT) is signal.default_int_handler)
            with self.subTest(step=step):
                self.assertEqual(((1, "", [FIXED_STOP]), [True], False, False, True), found)
            signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGINT})
            signal.signal(signal.SIGINT, signal.default_int_handler)
            shutil.rmtree(self.cache / "sha256", ignore_errors=True)
            shutil.rmtree(self.cache / self.NAME, ignore_errors=True)


class NothingBeforePlacement(Places):
    """The image pin file of a host checkout is read and parsed in memory: no runner writes a copy of it, at import or before its placement check."""

    def host_checkout_files(self) -> Any:
        pins = {
            "ansible/group_vars/all.yml": b"compose_stack_built_images:\n  - name: spark\n",
            "compose/image_pins.yml": f"images:\n  spark:\n    tag: synthetic/review:spark-1.0-{'a' * 12}\n    digest: {SPARK_PIN}\n".encode(),
        }
        files: dict[str, str] = {}
        for name, body in pins.items():
            path = self.repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)
            files[name] = hashlib.sha256(body).hexdigest()
        (self.repo / "runner_manifest.json").write_text(json.dumps({"commit": REVISION, "files": files}))
        checkout = import_runner("host_checkout")
        return checkout, functools.partial(checkout.pinned_reference, root=self.repo)

    def test_the_pinned_references_of_a_checkout_and_of_a_commit_are_read_without_a_write(self) -> None:
        _, resolve = self.host_checkout_files()
        pinned = import_runner("pinned_images")

        def git_text(_root: Path, *arguments: str) -> str:
            if arguments[0] == "rev-parse":
                return f"{REVISION}\n"
            return (self.repo / arguments[1].partition(":")[2]).read_text()

        with recorded_writes() as writes, mock.patch.object(pinned, "git_text", git_text):
            found = (resolve("spark"), pinned.committed_reference("spark", self.repo))
        self.assertEqual(((SPARK_PIN, SPARK_PIN), []), (found, writes))

    def test_a_host_entry_point_with_its_temporary_root_in_the_cache_writes_nothing(self) -> None:
        _, resolve = self.host_checkout_files()
        for name in ("silver_signals", "silver_hypotension"):
            module = import_runner(name)
            settings = {f"{name.upper()}_HOST": "1", "LANDED_CACHE": str(self.repo), "SIGNAL_CASE_CACHE": str(self.repo)}
            with (
                self.subTest(runner=name),
                mock.patch.object(module, "ROOT", self.repo),
                mock.patch.object(module, "HOST", True),
                mock.patch.object(module, "pinned_reference", resolve),
                mock.patch.dict(os.environ, {key: value for key, value in os.environ.items() if key not in {"SPARK_IMAGE", "SPARK_IMAGE_ID"}}, clear=True),
                mock.patch.dict(os.environ, settings),
                mock.patch.object(tempfile, "tempdir", str(self.cache)),
                recorded_writes() as writes,
            ):
                code, _, _ = captured(module.main)
                self.assertEqual((1, []), (code, writes))

    def test_no_runner_writes_while_it_is_imported_also_in_host_mode(self) -> None:
        checkout, resolve = self.host_checkout_files()
        environment = {key: value for key, value in os.environ.items() if key not in {"SPARK_IMAGE", "SPARK_IMAGE_ID"}}
        hosts = {"GOLD_DIMENSIONS_HOST": "1", "SILVER_SIGNALS_HOST": "1", "SILVER_HYPOTENSION_HOST": "1"}
        names = [path for path in sorted(E2E.glob("*.py")) if path.name != "__init__.py" and not path.name.startswith("test_")]
        self.assertIn(E2E / "commit_guards.py", names)
        found: list[str] = []
        for path in names:
            for label, extra in (("local", {}), ("host", hosts)):
                module_name = f"admission_import_{label}_{path.stem}"
                self.addCleanup(sys.modules.pop, module_name, None)
                with (
                    mock.patch.dict(os.environ, {**environment, **extra}, clear=True),
                    mock.patch.object(checkout, "pinned_reference", resolve),
                    # A runner builds paths of the repository from this at import: it keeps the real one.
                    mock.patch.object(run_record, "ROOT", ROOT),
                    mock.patch.object(sys, "path", list(sys.path)),
                    mock.patch.object(tempfile, "tempdir", str(self.cache)),
                    recorded_writes() as writes,
                    contextlib.redirect_stderr(io.StringIO()),
                    contextlib.suppress(SystemExit),
                ):
                    safe_execute(path, module_name)
                found += [f"{path.name} ({label}): {event}" for event, _ in writes]
        self.assertEqual([], found)


@unittest.skipUnless(present("stack_replay"), SKIPPED)
class LandedDownload(Places):
    """``stack_replay.fill_landed_cache``, the one download of the replay, streaming, joined-stack and host streaming runners."""

    CHECKSUMS = b"synthetic checksum list"
    CLINICAL = b"synthetic clinical input"

    def setUp(self) -> None:
        super().setUp()
        self.replay = import_runner("stack_replay")
        self.fetched: list[Path] = []
        release = self.root / "synthetic-release.json"
        release.write_text(
            json.dumps(
                {
                    "tables": [{"key": publisher.CLINICAL_KEY, "sha256": hashlib.sha256(self.CLINICAL).hexdigest()}],
                    "checksum_list": {"sha256": hashlib.sha256(self.CHECKSUMS).hexdigest()},
                }
            )
        )
        self.enterContext(mock.patch.object(self.replay, "RELEASE_FILE", release))
        self.enterContext(mock.patch.object(self.replay, "read_candidates", return_value=[]))
        self.enterContext(mock.patch.object(self.replay, "download_key", self.download))

    def download(self, key: str, target: Path) -> None:
        self.fetched.append(target)
        target.write_bytes(self.CLINICAL if key == publisher.CLINICAL_KEY else self.CHECKSUMS)

    def test_the_runner_keeps_the_real_root_of_the_checkout_for_every_later_test_of_the_process(self) -> None:
        self.assertEqual(ROOT, self.replay.ROOT)

    def test_a_landed_folder_that_is_the_cache_lies_in_it_or_holds_it_is_refused_before_any_download(self) -> None:
        for label, folder in (("the cache", self.cache), ("in the cache", self.cache / "landed"), ("holding the cache", self.root)):
            with self.subTest(landed=label), recorded_writes() as writes:
                with self.assertRaises(self.replay.Blocked) as caught:
                    self.replay.fill_landed_cache(folder, ())
                self.assertEqual(([], []), (self.fetched, writes))
                self.assertNotIn(str(self.root), str(caught.exception))

    def test_a_landed_folder_apart_from_the_cache_is_filled_also_when_it_is_not_there_yet(self) -> None:
        for folder in (self.root / "landed", self.temporary / "scratch" / "landed_cache"):
            paths = self.replay.fill_landed_cache(folder, ())
            self.assertEqual(self.CLINICAL, paths["clinical_data.csv"].read_bytes())
            self.assertEqual(folder, paths["clinical_data.csv"].parent)
        self.assertEqual(4, len(self.fetched))

    def test_a_landed_folder_of_the_run_goes_with_its_removal_and_the_owners_landed_folder_stays(self) -> None:
        # The two forms of the replay's landed cache (``play``): the run's scratch folder p8_replay_landed without --landed-cache, which the run made and
        # journaled, and the owner's folder that --landed-cache names, which no save of a run removes (runs delete only what they placed).
        owner = self.root / "landed"
        left: list[list[Path]] = []

        def body(_: data_cache.Placement) -> int:
            scratch = self.temporary / "p8_replay_landed_synthetic"
            data_cache.make_folder(scratch)
            self.replay.fill_landed_cache(scratch, ())
            left.append(data_cache.remove_created(scratch))
            self.assertFalse(scratch.exists())
            self.replay.fill_landed_cache(owner, ())
            self.assertEqual([], [each for each in data_cache.CREATED if each.path == owner or owner in each.path.parents])
            left.append(data_cache.remove_created(owner))
            return 0

        self.assertEqual(0, data_cache.started(body, self.repo / "runs"))
        self.assertEqual([[], []], left)
        self.assertEqual(self.CLINICAL, (owner / "clinical_data.csv").read_bytes())

    def test_a_landed_folder_reached_through_a_link_in_the_temporary_root_is_refused_before_any_download(self) -> None:
        outside = self.root / "outside"
        outside.mkdir()
        (self.temporary / "link").symlink_to(outside, target_is_directory=True)
        for folder in (self.temporary / "link", self.temporary / "link" / "landed"):
            with self.subTest(landed=folder.name), recorded_writes() as writes:
                with self.assertRaises(self.replay.Blocked):
                    self.replay.fill_landed_cache(folder, ())
                self.assertEqual(([], [], []), (self.fetched, writes, list(outside.iterdir())))

    def test_the_replay_command_with_the_cache_as_its_landed_folder_downloads_nothing(self) -> None:
        plan = SimpleNamespace(control_cases=(), small_cases=(), memory_cases=())
        with (
            mock.patch.object(self.replay, "ROOT", self.repo),
            mock.patch.object(self.replay, "FULL", plan),
            mock.patch.object(self.replay, "recorded_state", return_value=(REVISION, DIGEST)),
            mock.patch.object(self.replay, "plan_problems", return_value=[]),
            mock.patch.object(self.replay, "teardown", return_value=None),
            mock.patch.object(self.replay, "cleaner_of", return_value=SimpleNamespace(read_back=lambda: True)),
            mock.patch.object(run_minimal, "new_names", return_value=True),
            mock.patch.object(run_data, "admit", return_value=False),
        ):
            code, _, _ = captured(lambda: self.replay.main(["--landed-cache", str(self.cache)]))
        self.assertEqual((1, [], []), (code, self.fetched, list(self.cache.iterdir())))


class RunFolderLinks(Places):
    """A staging checks the run folder as it is named, with the one placement of its run, before any link is followed."""

    def setUp(self) -> None:
        super().setUp()
        self.outside = self.root / "outside"
        self.outside.mkdir()
        self.fetched: list[Path] = []
        self.enterContext(mock.patch.object(data_cache, "real_pin", lambda _: PIN))
        self.enterContext(mock.patch.object(data_cache, "fetch_pinned", self.fetch))

    def fetch(self, _key: str, target: Path) -> None:
        self.fetched.append(target)
        target.write_bytes(BODY)

    def in_a_run(self, step: Callable[[Path], object]) -> None:
        """``step`` in the body of a started run, given a scratch folder of that run."""
        ran: list[bool] = []

        def body(_: data_cache.Placement) -> int:
            step(run_save.scratch_folder("synthetic_"))
            ran.append(True)
            return 0

        self.assertEqual((0, [True]), (data_cache.started(body, self.repo / "runs"), ran))

    def linked(self, link: Path, target: Path) -> Path:
        link.symlink_to(target, target_is_directory=True)
        return link

    def test_a_run_folder_that_is_a_link_or_lies_behind_one_is_staged_into_never(self) -> None:
        refused_cache = self.root / "agent_scratchpad" / "cache"
        refused_cache.mkdir(parents=True)

        def inner(scratch: Path) -> Path:
            (scratch / "inner").mkdir()
            return self.linked(scratch / "to_inner", scratch / "inner")

        cases: tuple[tuple[str, str, Callable[[Path], Path], Callable[[Path], Path]], ...] = (
            ("a link out of the run", str(self.cache), lambda scratch: self.linked(scratch / "link", self.outside), lambda _: self.outside),
            ("behind a link out of the run", str(self.cache), lambda scratch: self.linked(scratch / "link", self.outside) / "pinned", lambda _: self.outside),
            ("a link into the refused cache", str(refused_cache), lambda scratch: self.linked(scratch / "link", refused_cache), lambda _: refused_cache),
            ("a link that stays in the run", str(self.cache), inner, lambda scratch: scratch / "inner"),
        )
        for label, setting, folder_of, target_of in cases:

            def step(scratch: Path, folder_of: Callable[[Path], Path] = folder_of, target_of: Callable[[Path], Path] = target_of) -> None:
                folder = folder_of(scratch)
                with recorded_writes() as writes:
                    result = data_cache.stage_configured(folder, data_cache.CLINICAL)
                self.assertEqual((None, [], [], []), (result, writes, self.fetched, list(target_of(scratch).iterdir())))

            with self.subTest(run_folder=label), mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: setting}):
                self.in_a_run(step)

    def test_a_run_folder_of_the_run_is_staged_into_also_when_it_is_not_there_yet(self) -> None:
        def step(scratch: Path) -> None:
            folder = scratch / "pinned"
            self.assertEqual({data_cache.CLINICAL: data_cache.DOWNLOADED}, data_cache.stage_configured(folder, data_cache.CLINICAL))
            self.assertEqual(BODY, (folder / data_cache.CLINICAL).read_bytes())

        self.in_a_run(step)

    def test_a_cache_with_no_placement_or_one_that_did_not_admit_the_folder_writes_nothing(self) -> None:
        loose = self.temporary / "loose"
        loose.mkdir()
        placed = data_cache.place(self.repo / "runs")
        plain = data_cache.DataCache(self.cache, lambda _: PIN, self.fetch)
        elsewhere = data_cache.DataCache(self.cache, lambda _: PIN, self.fetch, placement=placed)
        for label, call in (
            ("a staging with no placement", functools.partial(plain.stage, loose, data_cache.CLINICAL)),
            ("a fill with no placement", functools.partial(plain.fill, data_cache.CLINICAL)),
            ("a staging outside the placement", functools.partial(elsewhere.stage, self.outside, data_cache.CLINICAL)),
            ("a fill by the placement of a run", functools.partial(elsewhere.fill, data_cache.CLINICAL)),
        ):
            with self.subTest(call=label):
                self.refused(call)
                self.assertEqual(([], [], [], []), (self.fetched, list(loose.iterdir()), list(self.outside.iterdir()), list(self.cache.iterdir())))

    def test_a_run_whose_cache_setting_is_refused_never_stages_into_the_folder_that_it_names(self) -> None:
        named = self.root / "agent_scratchpad" / "cache"
        named.mkdir(parents=True)
        placed = data_cache.Placement(named, None, self.root, None)
        for folder in (named, named / "run", named.parent):
            with self.subTest(run_folder=folder.name), recorded_writes() as writes, self.assertRaises(DataCacheError) as caught:
                data_cache.run_cache(placed).stage(folder, data_cache.CLINICAL)
            self.assertEqual((data_cache.OVERLAP, [], []), (caught.exception.reason, writes, self.fetched))

    def test_only_the_placement_check_makes_a_placement(self) -> None:
        makers = []
        for name in scanned_modules():
            path = ROOT / name
            if not path.is_file():
                continue
            tree = ast.parse(path.read_text())
            scopes = test_file_write_scan.enclosing(tree)
            makers += [(name, scopes.get(node, "")) for node in ast.walk(tree) if isinstance(node, ast.Call) and run_minimal.terminal(node.func) == "Placement"]
        self.assertEqual([("tests/fast/data_cache.py", "place")], makers)

    def test_a_folder_is_never_admitted_through_a_link_in_an_admitted_folder(self) -> None:
        link = self.temporary / "link"
        link.symlink_to(self.outside, target_is_directory=True)
        registry_folder = self.temporary / "registry"
        registry_folder.mkdir()

        def step(_: Path) -> None:
            registry = run_registry.Registry(registry_folder, "0" * 8)
            registry.placement = data_cache.current()
            for label, call in (
                ("a folder that the owner names", functools.partial(data_cache.writable_folder, link)),
                ("one below it", functools.partial(data_cache.writable_folder, link / "landed")),
                ("a folder for scratch folders", functools.partial(run_registry.scratch_folder, registry, "synthetic", within=link)),
                ("behind a parent name", functools.partial(data_cache.writable_folder, link / ".." / "landed")),
            ):
                with self.subTest(admitted=label):
                    self.refused(call)
                    self.assertEqual([], list(self.outside.iterdir()))

        self.in_a_run(step)

    def test_a_folder_behind_a_link_above_every_admitted_folder_is_admitted(self) -> None:
        alias = self.root / "alias"
        alias.symlink_to(self.root, target_is_directory=True)

        def step(_: Path) -> None:
            self.assertEqual(self.outside / "landed", data_cache.writable_folder(alias / "outside" / "landed"))
            self.assertEqual(self.temporary / "landed", data_cache.writable_folder(alias / "temporary" / "landed"))

        self.in_a_run(step)

    def test_a_parent_name_is_refused_also_after_a_name_that_is_not_there_so_a_link_behind_it_is_never_followed(self) -> None:
        (self.temporary / "link").symlink_to(self.outside, target_is_directory=True)
        placed: list[data_cache.Placement] = []

        def step(_: Path) -> None:
            placed.append(data_cache.current())
            for label, root in (
                ("a missing name, then a parent name, then a link", self.temporary / "missing" / ".." / "link" / "landed"),
                ("a parent name after a missing name at the end", self.temporary / "missing" / ".."),
                ("a parent name below the temporary root's own link", self.temporary / "link" / ".." / "landed"),
            ):
                for missing in (True, False):
                    with self.subTest(root=label, missing=missing):
                        self.refused(functools.partial(placed[0].admit, root, missing=missing))
                        self.assertEqual([], list(self.outside.iterdir()))
            self.refused(functools.partial(data_cache.writable_folder, self.temporary / "missing" / ".." / "link" / "landed"))

        self.in_a_run(step)


class AdmissionsEndWithTheirRun(Places):
    def test_a_later_run_of_the_process_never_sees_the_folders_of_an_earlier_one(self) -> None:
        shared = self.root / "shared"
        shared.mkdir()
        other = self.root / "other-cache"
        other.mkdir()

        def first(placement: data_cache.Placement) -> int:
            placement.admit(shared)
            return 0

        def stopped(placement: data_cache.Placement) -> int:
            placement.admit(shared)
            raise KeyboardInterrupt

        def refused(placement: data_cache.Placement) -> int:
            placement.admit(shared)
            raise DataCacheError(data_cache.OVERLAP)

        def later(_: data_cache.Placement) -> int:
            self.assertIsNone(data_cache.admitted(shared / "file"))
            self.refused(functools.partial(data_cache.write_path, shared / "file"))
            return 0

        for label, body in (("returned", first), ("stopped", stopped), ("refused", refused)):
            with self.subTest(earlier=label):
                captured(functools.partial(data_cache.started, body, self.repo / "runs"))
                self.assertEqual(({}, []), (data_cache.ADMITTED, data_cache.ACTIVE))
                with mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(other)}):
                    self.assertEqual(0, data_cache.started(later, self.repo / "runs"))

    def test_a_start_inside_a_run_keeps_the_folders_of_that_run(self) -> None:
        shared = self.root / "shared"
        shared.mkdir()

        def outer(placement: data_cache.Placement) -> int:
            placement.admit(shared)
            self.assertEqual(0, data_cache.started(lambda _: 0, self.repo / "runs"))
            self.assertIs(placement, data_cache.admitted(shared / "file"))
            return 0

        self.assertEqual(0, data_cache.started(outer, self.repo / "runs"))
        self.assertEqual({}, data_cache.ADMITTED)

    def saved_inside_a_stop_rule(self, after: Callable[[], None], out: io.StringIO, **options: Any) -> list[str]:
        """A run that saves inside its start while a stop rule holds around that start, as a runner's process does: the verdict is printed, and a late stop
        settled, after the start ended. ``after`` runs between the two. Gives the outcome of each record that is left."""
        record = run_minimal.MinimalRecord("synthetic", "synthetic", "synthetic", sources=())
        record.check("synthetic case", "control", "the step holds", True, flags={"held": True})

        def body(_: data_cache.Placement) -> int:
            return run_save.save_run(record, ["a line"], {}, runs=self.repo / "runs", **options)

        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()), run_save.stop_rule():
            data_cache.started(body, self.repo / "runs")
            after()
        return [json.loads(path.read_text())["outcome"] for path in (self.repo / "runs").glob("*/record.json")]

    def test_a_print_that_fails_after_the_run_ended_still_rewrites_the_record(self) -> None:
        class Broken(io.StringIO):
            def write(self, _: str) -> int:
                raise OSError(errno.EPIPE, "synthetic")

        self.assertEqual(["fail"], self.saved_inside_a_stop_rule(lambda: None, Broken()))

    def test_a_stop_after_the_run_ended_still_makes_the_record_blocked(self) -> None:
        self.addCleanup(signal.signal, signal.SIGTERM, signal.signal(signal.SIGTERM, lambda *_: None))

        def stop() -> None:
            with contextlib.suppress(run_save.Stopped):
                signal.raise_signal(signal.SIGTERM)

        self.assertEqual([f"blocked: {run_save.INTERRUPTED}"], self.saved_inside_a_stop_rule(stop, io.StringIO()))

    def test_a_verdict_line_that_the_scan_refuses_after_the_run_ended_still_leaves_one_withheld_record(self) -> None:
        def scan(texts: Any) -> int:
            return sum("record in" in text for text in texts)

        self.assertEqual(["fail"], self.saved_inside_a_stop_rule(lambda: None, io.StringIO(), scan=scan))


class RemovalsAreAdmitted(Places):
    """A save, a record and a cleanup remove only in the places that a placement admitted, and a removal takes away a link and never its target."""

    NAMES = ("log.txt", "record.json", "retention.json")

    def setUp(self) -> None:
        super().setUp()
        self.outside = self.root / "outside"
        self.outside.mkdir()
        for name in self.NAMES:
            (self.outside / name).write_text(f"earlier {name}")
        self.before = snapshot(self.outside)

    def record(self) -> run_minimal.MinimalRecord:
        record = run_minimal.MinimalRecord("synthetic", "synthetic", "synthetic", sources=())
        record.check("synthetic case", "control", "the step holds", True, flags={"held": True})
        return record

    def save_into(self, folder: Path, **options: Any) -> int:
        def body(_: data_cache.Placement) -> int:
            return run_save.save_run(self.record(), ["a line"], {}, folder=folder, runs=self.repo / "runs", echo=False, **options)

        code, _, _ = captured(lambda: data_cache.started(body, self.repo / "runs"))
        return int(code)

    def test_a_save_into_a_folder_that_is_not_admitted_removes_nothing_there(self) -> None:
        link = self.temporary / "given"
        link.symlink_to(self.outside, target_is_directory=True)
        for label, folder, options in (
            ("outside every admitted folder", self.outside, {}),
            ("a link in the temporary root", link, {}),
            ("outside, and withheld", self.outside, {"scan": lambda _: 1}),
            ("a link, and withheld", link, {"scan": lambda _: 1}),
        ):
            with self.subTest(given=label):
                self.assertEqual((1, self.before), (self.save_into(folder, **options), snapshot(self.outside)))

    def test_a_save_into_an_empty_folder_that_is_not_admitted_ends_with_its_fixed_line_and_writes_nothing(self) -> None:
        empty = self.root / "empty"
        empty.mkdir()
        cases: tuple[tuple[str, dict[str, Any]], ...] = (("a save", {}), ("a withheld save", {"scan": lambda _: 1}))
        for label, options in cases:
            with self.subTest(given=label), recorded_writes() as writes:
                call = functools.partial(run_save.save_run, self.record(), ["a line"], {}, folder=empty, runs=self.repo / "runs", echo=False, **options)
                code, _, errors = captured(call)
                self.assertEqual((1, [f"synthetic: {data_cache.NOT_ADMITTED}"], [], []), (code, errors, writes, os.listdir(empty)))

    def test_a_record_and_a_scratch_removal_outside_the_admitted_folders_remove_nothing(self) -> None:
        record = run_record.Record(feature="synthetic", slug="synthetic", rerun="synthetic")
        record.expect("synthetic case", "synthetic step", "expected", "observed", True)
        with self.assertRaises((OSError, DataCacheError)):
            record.write_record(self.outside)
        self.assertEqual(self.before, snapshot(self.outside))
        self.assertFalse(run_record.remove_scratch(record, self.outside))
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertFalse(record.discard(self.outside))
            self.assertEqual(1, run_save.remove_run(self.outside, record, "synthetic"))
        self.assertEqual(self.before, snapshot(self.outside))

    def test_a_withheld_save_removes_no_link_of_its_folder_and_never_the_links_target(self) -> None:
        given = self.temporary / "given"
        given.mkdir()
        (given / "to_outside").symlink_to(self.outside, target_is_directory=True)
        (given / "to_file").symlink_to(self.outside / "log.txt")
        self.assertEqual(1, self.save_into(given, scan=lambda _: 1))
        self.assertEqual((["record.json", "retention.json", "to_file", "to_outside"], self.before), (sorted(os.listdir(given)), snapshot(self.outside)))

    def withheld_record(self) -> run_record.Record:
        record = run_record.Record("synthetic", "catalog_proof", "synthetic")
        run_data.admit_no_case_tables(record)
        record.expect("synthetic case", "control", "the step holds", "held", True)
        return record

    def withheld_into(self, plant: Callable[[Path], None], *, placed: bool) -> tuple[int, Path]:
        """A withheld save into a folder of the run's evidence: one that the run placed itself (``new_folder``) or a plain one, filled by ``plant``."""
        record = self.withheld_record()
        made: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            if placed:
                folder = run_save.new_folder(record, self.repo / "runs", placement=placement)
            else:
                folder = self.temporary / "evidence"
                folder.mkdir()
            made.append(folder)
            plant(folder)
            return run_save.save_run(record, [], {}, folder=folder, runs=self.repo / "runs", scan=lambda _: 1, echo=False)

        code, _, _ = captured(lambda: data_cache.started(body, self.repo / "runs"))
        return int(code), made[0]

    def plant_earlier_run(self, folder: Path) -> None:
        """The run's own loose files and folders, and a folder that an earlier run's registry recorded, deep in a folder of its own."""
        recorded = folder / "outer" / f"previous_{self.TOKEN}"
        (recorded / "inner").mkdir(parents=True)
        (recorded / "inner" / "sentinel.txt").write_text("an earlier run's data")
        (folder / "outer" / "loose.txt").write_text("a planted file")
        (folder / "other").mkdir()
        (folder / "other" / "planted.txt").write_text("a planted file")
        (folder / "evidence.txt").write_text("the run's own evidence")
        earlier = self.repo / "runs" / "20261201T000000Z_catalog_proof_teardown_x"
        earlier.mkdir(parents=True)
        registry = run_registry.Registry(earlier, self.TOKEN)
        registry.created(registry.add("folder", str(recorded)))

    def test_a_withheld_save_into_a_folder_that_its_run_placed_removes_the_whole_folder_content(self) -> None:
        # Rule D-N4.7: the whole content of a folder that the run made is the run's own, also what a program wrote there. A folder that an earlier run recorded
        # cannot lie in a folder that is new, so the planted one here goes with the rest.
        code, folder = self.withheld_into(self.plant_earlier_run, placed=True)
        self.assertEqual((1, ["record.json", "retention.json"]), (code, sorted(os.listdir(folder))))

    def test_a_withheld_save_into_a_folder_that_its_run_did_not_place_keeps_everything_that_it_did_not_write(self) -> None:
        code, folder = self.withheld_into(self.plant_earlier_run, placed=False)
        self.assertEqual(
            (1, ["evidence.txt", "other", "outer", "record.json", "retention.json"], ["loose.txt", f"previous_{self.TOKEN}"]),
            (code, sorted(os.listdir(folder)), sorted(os.listdir(folder / "outer"))),
        )

    def test_a_withheld_save_removes_the_files_that_it_created_itself(self) -> None:
        given = self.temporary / "evidence"
        given.mkdir()
        calls: list[int] = []

        def scan(_: object) -> int:
            calls.append(1)
            return 1 if len(calls) >= 2 else 0

        def body(_: data_cache.Placement) -> int:
            return run_save.save_run(self.withheld_record(), ["a line"], {}, folder=given, runs=self.repo / "runs", scan=scan, echo=False)

        code, _, _ = captured(lambda: data_cache.started(body, self.repo / "runs"))
        saved = json.loads((given / "record.json").read_text())
        self.assertEqual((1, ["record.json", "retention.json"], "a run whose texts are withheld"), (code, sorted(os.listdir(given)), saved["feature"]))

    TOKEN = "0" * 8

    def in_a_run(self, step: Callable[[run_registry.Registry], object]) -> None:
        """``step`` in the body of a started run, given a registry that holds the run's own placement, as ``MinimalRun.start`` gives it."""
        folder = Path(tempfile.mkdtemp(prefix="registry_", dir=self.temporary))
        ran: list[bool] = []

        def body(placement: data_cache.Placement) -> int:
            registry = run_registry.Registry(folder, self.TOKEN)
            registry.placement = placement
            step(registry)
            ran.append(True)
            return 0

        self.assertEqual((0, [True]), (data_cache.started(body, self.repo / "runs"), ran))

    def recorded(self, registry: run_registry.Registry, path: Path) -> run_registry.Entry:
        """The proof of the folder as the earlier run's own create wrote it: with the identity of the directory when one is there, so that only the placement
        rule keeps the cleaner from removing it."""
        entry = registry.add("folder", str(path))
        registry.created(entry, identity=run_registry.folder_identity(path))
        return entry

    def test_the_cleaner_removes_a_folder_that_its_own_run_placed_and_admitted(self) -> None:
        def step(registry: run_registry.Registry) -> None:
            path = run_registry.scratch_folder(registry, "work")
            (path / "inner").mkdir()
            cleaner = run_registry.Cleaner(registry, lambda _: (1, ""))
            self.assertEqual((True, False), (cleaner.remove(registry.entries("folder")[0]), path.exists()))
            self.assertEqual([], registry.surviving_folders())

        self.in_a_run(step)

    def test_the_cleaner_removes_a_folder_through_the_placement_of_its_own_run_also_after_the_start_of_that_run_ended(self) -> None:
        made: list[tuple[run_registry.Registry, Path]] = []
        self.in_a_run(lambda registry: made.append((registry, run_registry.scratch_folder(registry, "work"))))
        ((registry, path),) = made
        self.assertEqual(([], True), (data_cache.ACTIVE, path.is_dir()))
        cleaner = run_registry.Cleaner(registry, lambda _: (1, ""))
        self.assertEqual((True, False, []), (cleaner.remove(registry.entries("folder")[0]), path.exists(), registry.surviving_folders()))

    def test_the_cleaner_never_removes_a_recorded_folder_of_an_earlier_run_and_lists_it_by_name(self) -> None:
        earlier = self.root / "earlier-temporary" / f"work_{self.TOKEN}"
        (earlier / "inner").mkdir(parents=True)
        folder = Path(tempfile.mkdtemp(prefix="registry_", dir=self.temporary))
        self.recorded(run_registry.Registry(folder, self.TOKEN), earlier)
        loaded = run_registry.Registry.load(folder / run_registry.REGISTRY_FILE)
        for label, own_placement in (("a registry that was loaded", None), ("with a placement that did not make the folder", data_cache.place())):
            with self.subTest(registry=label):
                loaded.placement = own_placement
                cleaner = run_registry.Cleaner(loaded, lambda _: (1, ""))
                (entry,) = loaded.entries("folder")
                self.assertEqual((False, True), (cleaner.remove(entry), (earlier / "inner").is_dir()))
                self.assertEqual([str(earlier)], loaded.surviving_folders())

    def test_a_folder_of_an_earlier_run_that_is_gone_is_nothing_to_remove_and_no_leftover(self) -> None:
        folder = Path(tempfile.mkdtemp(prefix="registry_", dir=self.temporary))
        self.recorded(run_registry.Registry(folder, self.TOKEN), self.root / f"work_{self.TOKEN}")
        loaded = run_registry.Registry.load(folder / run_registry.REGISTRY_FILE)
        cleaner = run_registry.Cleaner(loaded, lambda _: (1, ""))
        (entry,) = loaded.entries("folder")
        self.assertTrue(cleaner.remove(entry))
        self.assertEqual([], loaded.surviving_folders())

    def test_the_cleaner_never_removes_a_recorded_folder_outside_the_folders_that_its_run_admitted(self) -> None:
        important = self.outside / f"important_{self.TOKEN}"
        important.mkdir()
        (important / "keep.txt").write_text("keep")
        earlier_temporary = self.root / "earlier_tmp"
        earlier_temporary.mkdir()
        (earlier_temporary / "link").symlink_to(self.outside, target_is_directory=True)
        behind = self.outside / f"work_{self.TOKEN}"
        behind.mkdir()
        (behind / "data.txt").write_text("keep")
        name = f"work_{self.TOKEN}"
        (self.cache / name).mkdir()
        (self.temporary / "link").symlink_to(self.outside, target_is_directory=True)
        holder = self.root / f"holder_{self.TOKEN}"
        (holder / "cache").mkdir(parents=True)
        for label, setting, path, kept in (
            ("outside every admitted folder", self.cache, important, important / "keep.txt"),
            ("behind a link in another temporary root", self.cache, earlier_temporary / "link" / name, behind / "data.txt"),
            ("behind a link in the temporary root of the run", self.cache, self.temporary / "link" / name, behind / "data.txt"),
            ("in the cache", self.cache, self.cache / name, self.cache / name),
            ("holding the cache", holder / "cache", holder, holder / "cache"),
        ):

            def step(registry: run_registry.Registry, path: Path = path, kept: Path = kept) -> None:
                cleaner = run_registry.Cleaner(registry, lambda _: (1, ""))
                entry = self.recorded(registry, path)
                self.assertEqual((False, True), (cleaner.remove(entry), os.path.lexists(kept)))
                self.assertEqual([str(path)], registry.surviving_folders())

            with self.subTest(recorded=label), mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(setting)}):
                self.in_a_run(step)

    def test_a_folder_that_its_run_placed_is_not_removed_through_a_link_that_took_its_place(self) -> None:
        def step(registry: run_registry.Registry) -> None:
            path = run_registry.scratch_folder(registry, "work")
            moved = path.with_name("moved")
            path.rename(moved)
            path.symlink_to(self.outside, target_is_directory=True)
            (self.outside / "keep.txt").write_text("keep")
            cleaner = run_registry.Cleaner(registry, lambda _: (1, ""))
            self.assertEqual((False, True), (cleaner.remove(registry.entries("folder")[0]), (self.outside / "keep.txt").is_file()))

        self.in_a_run(step)


def leftover(token: str, path: Path) -> str:
    """The one text by which a record names a folder that a run left: the token of the registry and the basename of the folder."""
    return f"{token}/{path.name}"


class LeftForTheOwner(Places):
    """A run names in its record each folder of its registries that is still there after its cleanup, on every way the cleanup can end, and the record holds
    no other text of that kind: the names are built by the run from registry entries, and a withheld record keeps only the names that the scan lets through.

    Failure modes covered here (written before the code):

    - A teardown step that cannot be journaled, a stop between ``mkdir`` and the proof of the creation, an earlier run's pending folder, a teardown that raises
      before the removal and a removal that fails on a folder of the run each leave a folder that no record names.
    - A runner, a withheld record or the legacy save carries a text in ``left_for_owner`` that no check reads: a held-out value reaches ``record.json``.
    """

    SOURCE = Path(__file__)
    STEP = "the step holds"
    # A value that no random folder name of a test holds, which a run holds out.
    HELD_OUT = "91738261"

    def setUp(self) -> None:
        super().setUp()
        self.runs = self.repo / "runs"
        self.outside = self.root / "outside"
        self.outside.mkdir()

    def earlier(self, path: Path, token: str, *, created: bool) -> run_registry.Registry:
        """The registry of an earlier run that recorded the folder ``path``, loaded as a later teardown loads it."""
        folder = Path(tempfile.mkdtemp(prefix="registry_", dir=self.temporary))
        registry = run_registry.Registry(folder, token)
        entry = registry.add("folder", str(path))
        if created:
            registry.created(entry)
        return run_registry.Registry.load(folder / run_registry.REGISTRY_FILE)

    def run_it(
        self,
        steps: Callable[[run_minimal.MinimalRun], object],
        teardown: Callable[[run_minimal.Teardown], object],
        *,
        run_hex: str = "1a2b3c4d",
        slug: str = "catalog_proof",
        hold: tuple[str, ...] = (),
        removals: tuple[str, ...] = (),
        clean: bool = False,
        preflight: Callable[[], int | None] | None = None,
        read_back_of: Callable[[run_minimal.MinimalRun], Callable[[], bool]] | None = None,
    ) -> tuple[int, run_minimal.MinimalRun, dict[str, Any], str]:
        """One minimal run through the entry point; its exit code, the run, its saved record and what it printed."""
        record = run_minimal.MinimalRecord("synthetic", slug, "synthetic", sources=(self.SOURCE,))
        if slug == "catalog_proof":
            run_data.admit_no_case_tables(record)
        run_data.hold_out(record, hold)
        run = run_minimal.MinimalRun(record, self.runs, teardown_steps=tuple(run_minimal.REMOVAL_STEPS[kind] for kind in removals), token=run_hex)

        def body() -> None:
            record.check("synthetic", "control", self.STEP, True, flags={"held": True})
            steps(run)

        read_back = (lambda: clean) if read_back_of is None else read_back_of(run)
        code, out, errors = captured(lambda: run_minimal.minimal_run(run, body, teardown, read_back, preflight=preflight))
        saved: dict[str, Any] = json.loads(((run.folder or self.runs) / "record.json").read_text())
        return int(code), run, saved, out + "\n".join(errors)

    def remove_all(
        self, cleaner_of: Callable[[run_minimal.MinimalRun], run_registry.Cleaner], *, keep: list[run_registry.Entry] | None = None
    ) -> Callable[[run_minimal.Teardown], None]:
        """A teardown that removes the folders of the cleaner, and keeps the entries of ``keep``, as it is when the teardown runs."""

        def teardown(done: run_minimal.Teardown) -> None:
            run_minimal.remove_registered(done, cleaner_of(done.run), ("folder",), keep or ())

        return teardown

    @staticmethod
    def nothing(_: run_minimal.Teardown) -> None:
        return None

    @staticmethod
    def writes_nothing(_: run_minimal.MinimalRun) -> None:
        return None

    @staticmethod
    def writes_text(text: str) -> Callable[[run_minimal.MinimalRun], object]:
        """Steps of a runner that sets ``left_for_owner`` to ``text`` itself."""

        def steps(run: run_minimal.MinimalRun) -> None:
            run.record.left_for_owner = (*run.record.left_for_owner, text)

        return steps

    @staticmethod
    def registers(folders: tuple[Path, ...]) -> Callable[[run_minimal.MinimalRun], object]:
        """Steps that register the folders, which are there, and make nothing."""

        def steps(run: run_minimal.MinimalRun) -> None:
            for path in folders:
                run.registry.add("folder", str(path))

        return steps

    def test_a_folder_of_an_earlier_run_is_named_when_a_teardown_step_before_the_folders_could_not_be_journaled(self) -> None:
        folder = self.outside / "work_0a1b2c3d"
        folder.mkdir()
        loaded = self.earlier(folder, "0a1b2c3d", created=True)
        real = run_registry.append_line

        def fail_the_journal(path: Path, document: dict[str, object]) -> None:
            if path.name == run_registry.JOURNAL_FILE:
                raise OSError(errno.ENOSPC, "no space")
            real(path, document)

        def teardown(done: run_minimal.Teardown) -> None:
            run_minimal.remove_registered(done, run_registry.Cleaner(loaded, lambda _: (0, "")), ("container", "folder"))

        with mock.patch.object(run_registry, "append_line", fail_the_journal):
            code, _, saved, _ = self.run_it(self.writes_nothing, teardown, removals=("container", "folder"))
        self.assertEqual((1, True, [leftover("0a1b2c3d", folder)], "synthetic"), (code, folder.is_dir(), saved["left_for_owner"], saved["feature"]))

    def test_a_folder_that_a_stop_left_between_its_mkdir_and_its_proof_is_named_and_not_removed(self) -> None:
        made: list[Path] = []
        real = run_registry.Registry._record_created

        def stop_before_the_proof(
            registry: run_registry.Registry, entry: run_registry.Entry, version: str | None = None, *, identity: str | None = None
        ) -> None:
            if entry.kind == "folder" and not made:
                made.append(Path(entry.name))
                os.kill(os.getpid(), signal.SIGTERM)
                raise run_save.Stopped
            real(registry, entry, version, identity=identity)

        def steps(run: run_minimal.MinimalRun) -> None:
            with mock.patch.object(run_registry.Registry, "_record_created", stop_before_the_proof):
                run_registry.scratch_folder(run.registry, "work")

        teardown = self.remove_all(lambda run: run_registry.Cleaner(run.registry, lambda _: (0, "")))
        code, _, saved, _ = self.run_it(steps, teardown, removals=("folder",))
        self.assertEqual((1, 1), (code, len(made)))
        self.assertEqual((True, [leftover("1a2b3c4d", made[0])], "synthetic"), (made[0].is_dir(), saved["left_for_owner"], saved["feature"]))

    def test_a_pending_folder_of_an_earlier_run_that_is_there_is_named_and_not_removed(self) -> None:
        folder = self.outside / "work_0a1b2c3d"
        folder.mkdir()
        loaded = self.earlier(folder, "0a1b2c3d", created=False)
        teardown = self.remove_all(lambda _: run_registry.Cleaner(loaded, lambda _: (0, "")))
        code, _, saved, _ = self.run_it(self.writes_nothing, teardown, removals=("folder",))
        self.assertEqual((1, True, [leftover("0a1b2c3d", folder)], "synthetic"), (code, folder.is_dir(), saved["left_for_owner"], saved["feature"]))

    def test_a_folder_of_the_run_is_named_when_its_teardown_raises_before_any_removal(self) -> None:
        made: list[Path] = []

        def teardown(_: run_minimal.Teardown) -> None:
            raise RuntimeError("the teardown fails first")

        code, _, saved, _ = self.run_it(lambda run: made.append(run_registry.scratch_folder(run.registry, "work")), teardown, removals=("folder",))
        self.assertEqual((1, True, [leftover("1a2b3c4d", made[0])]), (code, made[0].is_dir(), saved["left_for_owner"]))

    def test_a_folder_that_the_removal_of_its_own_run_could_not_remove_is_named(self) -> None:
        made: list[Path] = []
        teardown = self.remove_all(lambda run: run_registry.Cleaner(run.registry, lambda _: (0, "")))
        with mock.patch.object(data_cache, "remove_tree", lambda *_: None):
            code, _, saved, _ = self.run_it(lambda run: made.append(run_registry.scratch_folder(run.registry, "work")), teardown, removals=("folder",))
        # The removal moved the folder into the run's staging folder before the removal that failed: both stay, and both are named.
        staging = made[0].parent / f"{run_registry.STAGING}1a2b3c4d"
        self.assertEqual(
            (1, True, [leftover("1a2b3c4d", made[0]), leftover("1a2b3c4d", staging)]),
            (code, (staging / f"{made[0].name}_1").is_dir(), saved["left_for_owner"]),
        )

    def test_a_folder_that_the_run_removed_or_kept_on_purpose_is_not_named(self) -> None:
        made: list[tuple[Path, Path]] = []
        kept: list[run_registry.Entry] = []

        def steps(run: run_minimal.MinimalRun) -> None:
            removed = run_registry.scratch_folder(run.registry, "gone", within=self.outside)
            (removed / "inner").mkdir()
            on_purpose = run_registry.scratch_folder(run.registry, "kept", within=self.outside)
            kept.extend(run.registry.entries("folder")[1:])
            made.append((removed, on_purpose))

        teardown = self.remove_all(lambda run: run_registry.Cleaner(run.registry, lambda _: (0, "")), keep=kept)
        code, _, saved, _ = self.run_it(steps, teardown, removals=("folder",), clean=True)
        ((removed, on_purpose),) = made
        self.assertEqual((0, False, True, []), (code, removed.exists(), on_purpose.is_dir(), saved["left_for_owner"]))

    def test_a_name_that_a_runner_writes_by_hand_never_reaches_the_record_and_is_not_counted(self) -> None:
        for text in ("/an/old/test_91738261_0a1b2c3d", "not even a path: test 91738261", "/an/other/work_1a2b3c4d"):
            with self.subTest(text=text):
                code, _, saved, out = self.run_it(self.writes_text(text), self.nothing, clean=True)
                self.assertEqual((0, [], 0), (code, saved["left_for_owner"], saved["left_dropped"]))
                self.assertNotIn(text, out + json.dumps(saved))

    def test_a_withheld_record_names_a_folder_by_its_basename_and_a_held_out_value_in_a_folder_above_it_never_reaches_it(self) -> None:
        clean = self.outside / "clean" / "work_1a2b3c4d"
        above = self.outside / self.HELD_OUT / "work_1a2b3c4d"
        for path in (clean, above):
            path.mkdir(parents=True)

        for label, folders, count in (("both", (clean, above), 2), ("only the clean one", (clean,), 1)):
            with self.subTest(registered=label):
                code, run, saved, out = self.run_it(self.registers(folders), self.nothing, slug="silver_labels", hold=(self.HELD_OUT,))
                folder = run.folder
                self.assertIsNotNone(folder)
                texts = out + "".join((folder / name).read_text() for name in ("record.json", "log.txt"))  # type: ignore[operator]
                self.assertEqual((1, [leftover("1a2b3c4d", clean)] * count, 0), (code, saved["left_for_owner"], saved["left_dropped"]))
                self.assertNotIn(self.HELD_OUT, texts)

    def test_a_record_with_no_name_that_the_scan_refuses_keeps_its_names_and_is_not_withheld(self) -> None:
        clean = self.outside / "clean" / "work_1a2b3c4d"
        clean.mkdir(parents=True)
        _, _, saved, _ = self.run_it(self.registers((clean,)), self.nothing, slug="silver_labels", hold=(self.HELD_OUT,))
        self.assertEqual(([leftover("1a2b3c4d", clean)], 0, "synthetic"), (saved["left_for_owner"], saved["left_dropped"], saved["feature"]))

    def earlier_in_runs(self, path: Path, token: str, *, slug: str = "catalog_proof") -> run_registry.Registry:
        """The registry of an earlier run of the runner ``slug`` under ``runs/``, which proved the folder ``path``, as a teardown loads it."""
        folder = self.runs / f"20261201T000000Z_{slug}_teardown_{token}"
        folder.mkdir(parents=True)

        def body(placement: data_cache.Placement) -> int:
            registry = run_registry.Registry(folder, token, create=False)
            registry.placement = placement
            registry.begin()
            registry.created(registry.add("folder", str(path)))
            return 0

        self.assertEqual(0, data_cache.started(body, self.runs))
        return run_registry.kept_registry(self.runs, slug, token)

    def test_a_registry_that_the_run_found_stays_in_its_report_when_the_new_registry_cannot_start(self) -> None:
        folder = self.outside / "work_0a1b2c3d"
        folder.mkdir()
        self.earlier_in_runs(folder, "0a1b2c3d")
        real = run_registry.append_line

        def fail_the_new_registry(path: Path, document: dict[str, object]) -> None:
            if document.get("event") == "run" and path.parent.parent == self.runs and not path.parent.name.startswith("20261201"):
                raise OSError(errno.ENOSPC, "no space")
            real(path, document)

        found: list[run_registry.Registry] = []

        def preflight() -> int | None:
            found.append(run_registry.kept_registry(self.runs, "catalog_proof", "0a1b2c3d"))
            return None

        with mock.patch.object(run_registry, "append_line", fail_the_new_registry):
            code, _, saved, _ = self.run_it(self.writes_nothing, self.nothing, preflight=preflight)
        self.assertEqual((1, 1, True, [leftover("0a1b2c3d", folder)]), (code, len(found), folder.is_dir(), saved["left_for_owner"]))

    def test_a_registry_that_the_run_found_is_reported_when_its_teardown_raises(self) -> None:
        folder = self.outside / "work_0a1b2c3d"
        folder.mkdir()
        self.earlier_in_runs(folder, "0a1b2c3d")

        def preflight() -> int | None:
            run_registry.kept_registry(self.runs, "catalog_proof", "0a1b2c3d")
            return None

        def teardown(_: run_minimal.Teardown) -> None:
            raise RuntimeError("the teardown fails first")

        code, _, saved, _ = self.run_it(self.writes_nothing, teardown, preflight=preflight)
        self.assertEqual((1, [leftover("0a1b2c3d", folder)]), (code, saved["left_for_owner"]))

    HOST_RUN = "1a2b3c4d"
    # The device and inode number that the synthetic folder on a host was made with (``Registry.created`` needs one for a folder on a host).
    HOST_IDENTITY = "11:22"

    def host_cleaner(self, run: run_minimal.MinimalRun, host: Any) -> run_registry.Cleaner:
        return run_registry.Cleaner(run.registry, lambda _: (0, ""), host_folders=host)

    def test_a_host_folder_whose_removal_failed_is_named_by_the_host_that_observed_it(self) -> None:
        remote = self.outside / "code-location" / f"standin_{self.HOST_RUN}"
        host = mock.Mock()
        host.held.return_value = True
        host.delete.return_value = False

        def steps(run: run_minimal.MinimalRun) -> None:
            run.registry.created(run.registry.add(run_registry.HOST_FOLDER, str(remote)), identity=self.HOST_IDENTITY)

        def teardown(done: run_minimal.Teardown) -> None:
            run_minimal.remove_registered(done, self.host_cleaner(done.run, host), (run_registry.HOST_FOLDER,))

        code, _, saved, _ = self.run_it(steps, teardown, removals=(run_registry.HOST_FOLDER,), run_hex=self.HOST_RUN)
        host.delete.assert_called_once_with(str(remote), self.HOST_IDENTITY)
        self.assertEqual((1, run_minimal.LEFT, [leftover(self.HOST_RUN, remote)], False), (code, saved["cleanup"], saved["left_for_owner"], remote.exists()))

    def test_a_host_folder_that_the_host_says_is_gone_is_not_named_and_one_that_it_cannot_tell_is(self) -> None:
        remote = self.outside / "code-location" / f"standin_{self.HOST_RUN}"
        for held, deleted, named in ((False, None, False), (True, True, False), (None, None, True), (True, False, True)):
            with self.subTest(held=held, deleted=deleted):
                host = mock.Mock()
                host.held.return_value = held
                host.delete.return_value = deleted

                def steps(run: run_minimal.MinimalRun) -> None:
                    run.registry.created(run.registry.add(run_registry.HOST_FOLDER, str(remote)), identity=self.HOST_IDENTITY)

                def teardown(done: run_minimal.Teardown, host: Any = host) -> None:
                    run_minimal.remove_registered(done, self.host_cleaner(done.run, host), (run_registry.HOST_FOLDER,))

                code, _, saved, _ = self.run_it(steps, teardown, removals=(run_registry.HOST_FOLDER,), run_hex=self.HOST_RUN)
                self.assertEqual([leftover(self.HOST_RUN, remote)] if named else [], saved["left_for_owner"], code)

    def test_a_folder_on_a_host_is_named_by_the_answer_of_the_host_check_and_never_by_the_local_disk(self) -> None:
        class HostCleaner(run_registry.Cleaner):
            """The shared cleaner of a runner whose one folder is on a host: its own check says whether the folder is there."""

            there = True

            def folders_clear(self, keep: Any) -> bool:
                return not self.there

        remote = self.outside / "remote" / f"p5h_{'1a2b3c'}"
        decoy = self.outside / "elsewhere" / f"p5h_{'1a2b3c'}"
        decoy.mkdir(parents=True)
        for there, path, named in ((True, remote, True), (False, decoy, False)):
            with self.subTest(host_says_there=there):

                def steps(run: run_minimal.MinimalRun, path: Path = path) -> None:
                    run.registry.created(run.registry.add("folder", str(path)))

                def teardown(_: run_minimal.Teardown) -> None:
                    return None

                HostCleaner.there = there

                def read_back_of(run: run_minimal.MinimalRun) -> Callable[[], bool]:
                    return lambda: HostCleaner(run.registry, lambda _: (0, "")).read_back()

                code, run, saved, _ = self.run_it(steps, teardown, run_hex="1a2b3c", read_back_of=read_back_of)
                self.assertEqual(([leftover("1a2b3c", path)] if named else []), saved["left_for_owner"], code)
                self.assertEqual((not there, 0 if not there else 1), (code == 0, code))

    def test_a_local_folder_and_a_host_folder_that_stayed_are_named_in_the_one_report(self) -> None:
        remote = self.outside / "code-location" / f"standin_{self.HOST_RUN}"
        host = mock.Mock()
        host.held.return_value = True
        host.delete.return_value = False
        made: list[Path] = []

        def steps(run: run_minimal.MinimalRun) -> None:
            made.append(run_registry.scratch_folder(run.registry, "work"))
            run.registry.created(run.registry.add(run_registry.HOST_FOLDER, str(remote)), identity=self.HOST_IDENTITY)

        def teardown(done: run_minimal.Teardown) -> None:
            run_minimal.remove_registered(done, self.host_cleaner(done.run, host), ("folder", run_registry.HOST_FOLDER))

        with mock.patch.object(data_cache, "remove_tree", lambda *_: None):
            code, _, saved, _ = self.run_it(steps, teardown, removals=("folder", run_registry.HOST_FOLDER), run_hex=self.HOST_RUN)
        staging = made[0].parent / f"{run_registry.STAGING}{self.HOST_RUN}"
        self.assertEqual(
            (1, [leftover(self.HOST_RUN, made[0]), leftover(self.HOST_RUN, remote), leftover(self.HOST_RUN, staging)]), (code, saved["left_for_owner"])
        )

    def test_an_identifier_in_a_registered_folder_name_never_reaches_the_record_the_log_or_the_console(self) -> None:
        for slug in ("silver_labels", "catalog_proof"):
            for tag in (f"standin_{self.HELD_OUT}", f"p{self.HELD_OUT}", f"{self.HELD_OUT}_standin"):
                with self.subTest(slug=slug, tag=tag):

                    def steps(run: run_minimal.MinimalRun, tag: str = tag) -> None:
                        run_registry.scratch_folder(run.registry, tag)

                    code, run, saved, out = self.run_it(steps, self.nothing, slug=slug, hold=(self.HELD_OUT,))
                    folder = run.folder
                    self.assertIsNotNone(folder)
                    texts = out + "".join((folder / name).read_text() for name in ("record.json", "log.txt"))  # type: ignore[operator]
                    self.assertEqual(([], 1), (saved["left_for_owner"], saved["left_dropped"]), code)
                    self.assertNotIn(self.HELD_OUT, texts)

    def test_only_the_names_of_the_registries_are_counted_as_dropped(self) -> None:
        reply = {"rows": ["/synthetic/unregistered-one", "/synthetic/unregistered-two", "/synthetic/unregistered-three"]}

        def steps(run: run_minimal.MinimalRun) -> None:
            run.record.left_for_owner = (*run.record.left_for_owner, *reply["rows"])
            run.record.left_dropped = len(reply["rows"])

        code, _, saved, out = self.run_it(steps, self.nothing, slug="silver_labels", clean=True)
        self.assertEqual((0, [], 0), (code, saved["left_for_owner"], saved["left_dropped"]))
        self.assertNotIn("unregistered", out + json.dumps(saved))

    def test_a_runner_cannot_extend_the_report_in_place(self) -> None:
        rows = ["/synthetic/unregistered-one", "/synthetic/unregistered-two"]

        def steps(run: run_minimal.MinimalRun) -> None:
            run.record.left_for_owner.extend(rows)  # type: ignore[attr-defined]

        code, _, saved, out = self.run_it(steps, self.nothing, slug="silver_labels")
        self.assertEqual((1, [], 0), (code, saved["left_for_owner"], saved["left_dropped"]))
        self.assertNotIn("unregistered", out + json.dumps(saved))

    def test_a_name_of_the_registry_that_a_runner_writes_by_hand_is_the_report_s_own_name(self) -> None:
        folder = self.outside / "work_1a2b3c4d"
        folder.mkdir()

        def steps(run: run_minimal.MinimalRun) -> None:
            run.registry.add("folder", str(folder))
            run.record.left_for_owner = (str(folder),)

        teardown = self.remove_all(lambda run: run_registry.Cleaner(run.registry, lambda _: (0, "")), keep=[])
        code, _, saved, _ = self.run_it(steps, teardown, removals=("folder",))
        self.assertEqual((1, [leftover("1a2b3c4d", folder)], 0), (code, saved["left_for_owner"], saved["left_dropped"]))

    def test_a_legacy_save_withholds_a_name_that_has_no_provenance_even_when_it_is_typed(self) -> None:
        name = run_data.written("/synthetic/unregistered")
        for slug in ("silver_labels", "catalog_proof"):
            with self.subTest(slug=slug):
                written = run_data.written
                record = run_record.Record(written("synthetic review"), slug, written("synthetic replay"), left_for_owner=(name,))
                if slug == "catalog_proof":
                    run_data.admit_no_case_tables(record)
                record.expect(written("synthetic case"), written("control"), written("synthetic check"), sealed_observed({"held": True}), True)
                runs = self.runs / slug
                runs.mkdir(parents=True)
                code, out, errors = captured(functools.partial(run_save.save_run, record, ["line"], {}, runs=runs, echo=False))
                (folder,) = runs.iterdir()
                saved = json.loads((folder / "record.json").read_text())
                self.assertEqual((1, [], 0), (code, saved["left_for_owner"], saved["left_dropped"]))
                self.assertNotIn("unregistered", out + "".join(errors) + (folder / "record.json").read_text())

    def test_the_form_of_a_folder_name_is_a_fixed_prefix_of_the_project_and_the_token_of_its_run(self) -> None:
        run_hex = "5a6b7c8d"
        good = ("work", "p6_split", "p5h", "capacity_sampler_run", "p8_stream_work", "teardown-local", "a")
        for prefix in good:
            with self.subTest(good=prefix):
                self.assertTrue(run_minimal.folder_form(f"/srv/synthetic/{prefix}_{run_hex}", run_hex))
        bad = (
            f"/srv/synthetic/standin_{self.HELD_OUT}_{run_hex}",
            f"/srv/synthetic/p{self.HELD_OUT}_{run_hex}",
            f"/srv/synthetic/{self.HELD_OUT}_{run_hex}",
            f"/srv/synthetic/work_{run_hex}\n",
            f"/srv/synthetic/Work_{run_hex}",
            f"/srv/synthetic/work_{run_hex}_x",
            "/srv/synthetic/work_6b7c8d9e",
            f"/srv/synthetic/_{run_hex}",
            f"/srv/synthetic/work__{run_hex}",
            f"work_{run_hex}",
            f"/srv/synthetic/../y/work_{run_hex}",
            f"/srv/synthetic//work_{run_hex}",
            f"/srv/synthetic/work_{run_hex}/",
            f"/srv/synthetic/work.{run_hex}",
        )
        for name in bad:
            with self.subTest(bad=name):
                self.assertFalse(run_minimal.folder_form(name, run_hex))

    def test_the_legacy_save_holds_no_left_for_owner_text_for_a_sealed_run_or_any_other(self) -> None:
        written = run_data.written
        for slug in ("catalog_proof", "silver_labels"):
            with self.subTest(slug=slug):
                if slug == "silver_labels":
                    record = run_record.Record(feature=written("synthetic"), slug=slug, rerun=written("synthetic"))
                    record.expect(written("a case"), written("control"), written("the step holds"), sealed_observed({"the step holds": True}), True)
                else:
                    record = run_record.Record(feature="synthetic", slug=slug, rerun="synthetic")
                    run_data.admit_no_case_tables(record)
                    record.expect("a case", "control", "the step holds", "it held", True)
                record.left_for_owner = ("a free text that no check reads",)
                runs = self.runs / slug
                runs.mkdir(parents=True)
                code, out, errors = captured(functools.partial(run_save.save_run, record, ["line"], {}, runs=runs))
                (folder,) = runs.iterdir()
                saved = json.loads((folder / "record.json").read_text())
                self.assertEqual((1, [], 0), (code, saved["left_for_owner"], saved["left_dropped"]))
                self.assertNotIn("a free text", out + "".join(errors) + (folder / "record.json").read_text())


# The shared modules of the runners under tests/e2e whose every write takes its path from the admitted places. A Git-ignored one is scanned where it is on the
# machine. Each helper module of tests/fast that a runner imports, at any depth, is scanned too (``scanned_modules``). A runner's own writes are not.
SCANNED_RUNNER_MODULES = (
    "tests/fast/data_cache.py",
    "tests/fast/run_minimal.py",
    "tests/fast/run_registry.py",
    "tests/fast/run_save.py",
    "tests/e2e/commit_guards.py",
    "tests/e2e/deadline.py",
    "tests/e2e/host_checkout.py",
    "tests/e2e/pinned_images.py",
    "tests/e2e/run_record.py",
)


def scanned_modules() -> list[str]:
    """The shared runner modules and every helper of ``tests/fast`` (no test module) that a runner of ``tests/e2e`` imports, found without running any."""
    runners = [path.relative_to(ROOT).as_posix() for path in sorted(E2E.glob("*.py")) if not path.name.startswith("test_")]
    helpers = [name for name in closure(DiskSource(ROOT), runners).files if name.startswith("tests/fast/") and not Path(name).name.startswith("test_")]
    return sorted({*SCANNED_RUNNER_MODULES, *(name for name in helpers if name.endswith(".py"))})


# The one download of a runner into a folder that its owner names, scanned by its function alone.
SCANNED_FUNCTIONS = (("tests/e2e/stack_replay.py", "fill_landed_cache"),)
# One write that the scan cannot take: its reason. A listed call that is gone fails the scan too.
LISTED = {
    ("tests/fast/data_cache.py", "fetch_pinned", "publisher.download_key"): "its target is the caller's, and every call of the read is scanned",
    ("tests/fast/data_cache.py", "fetch_pinned", "publisher.download_case_file"): "its target is the caller's, and every call of the read is scanned",
    ("tests/fast/run_minimal.py", "save", "run_save.write_text"): "the shared write helper, which takes its own path from write_path",
    (
        "tests/fast/data_cache.py",
        "write_text",
        "write_bytes",
    ): "the layer's own call of write_bytes, which opens its path through open_for_write, and so through write_path",
    ("tests/fast/data_cache.py", "copy_file", "shutil.copystat"): "the times of the file that copy_file has just made through open_for_write",
    ("tests/fast/data_cache.py", "copy_file", "shutil.copymode"): "the mode of the file that copy_file has just made through open_for_write",
    (
        "tests/fast/data_cache.py",
        "copy_tree",
        "shutil.copytree",
    ): "the destination is checked with write_path first, and each file is written by copy_file, which takes its path from the placement",
}
ADMITTING = "write_path"
# The functions of ``tests/fast/data_cache.py`` that make or write a file or a folder of a run, each taking its path from the placement and journaling it.
LAYER_WRITERS = frozenset(
    {"write_text", "write_bytes", "open_file", "copy_file", "copy_tree", "replace_file", "create_file", "make_folder", "write_new", "publish"}
)
# A removal may also take its path from this, which admits a removal and never a write.
REMOVING = frozenset({ADMITTING, "removal_path"})
FOLDER_MAKERS = frozenset({"mkdir", "makedirs", "chmod", "lchmod"})
TEMPORARY_MAKERS = frozenset({"mkdtemp", "mkstemp", "TemporaryDirectory", "NamedTemporaryFile", "TemporaryFile", "SpooledTemporaryFile"})
# The downloads and the position of their target.
DOWNLOADS = {"fetch": 1, "download_key": 1, "download_case_file": 1, "download_recording": 2, "download_url": 1}
EXTRACTS = {"extractall": (0, "path"), "extract": (1, "path")}
# The calls of ``os`` and ``shutil`` that write or remove, each with the position and the name of every parameter that names what it writes or removes.
ONE_PATH = ((0, "path"),)
OS_WRITES = {
    **dict.fromkeys(("os.mkdir", "os.chmod", "os.lchmod", "os.chown", "os.lchown", "os.utime", "os.open", "os.truncate", "os.mkfifo", "os.mknod"), ONE_PATH),
    "os.makedirs": ((0, "name"),),
    **dict.fromkeys(("os.replace", "os.rename"), ((0, "src"), (1, "dst"))),
    "os.renames": ((0, "old"), (1, "new")),
    **dict.fromkeys(("os.link", "os.symlink"), ((1, "dst"),)),
    **dict.fromkeys(("shutil.copy", "shutil.copy2", "shutil.copyfile", "shutil.copytree", "shutil.copymode", "shutil.copystat"), ((1, "dst"),)),
    "shutil.copyfileobj": ((1, "fdst"),),
    "shutil.move": ((0, "src"), (1, "dst")),
    "shutil.chown": ONE_PATH,
    "shutil.make_archive": ((0, "base_name"),),
    "shutil.unpack_archive": ((1, "extract_dir"),),
}
OS_REMOVALS = {**dict.fromkeys(("os.unlink", "os.remove", "os.rmdir", "shutil.rmtree"), ONE_PATH), "os.removedirs": ((0, "name"),)}
# Methods that remove, on any object: a path.
PATH_REMOVALS = frozenset({"unlink", "rmdir"})


def called(function: ast.expr, names: dict[str, str]) -> str:
    """The name of what ``function`` calls, with each alias of the file resolved (also ``getattr`` with a literal name), else its own text."""
    if isinstance(function, ast.Call) and test_file_write_scan.dotted(function.func) == "getattr" and len(function.args) >= 2:
        attribute = function.args[1]
        if isinstance(attribute, ast.Constant) and isinstance(attribute.value, str):
            return f"{test_file_write_scan.resolve(function.args[0], names)}.{attribute.value}".replace("posix.", "os.", 1)
    if isinstance(function, (ast.Name, ast.Attribute)):
        return test_file_write_scan.resolve(function, names).replace("posix.", "os.", 1)
    return ast.unparse(function)


def argument(call: ast.Call, position: int, name: str) -> ast.expr | None:
    """The argument of ``call`` for the parameter ``name`` at ``position``, or None when the call does not show it (also with ``*`` or ``**``)."""
    if test_file_write_scan.unpacked(call):
        return None
    given = next((item.value for item in call.keywords if item.arg == name), None)
    if given is not None:
        return given
    return call.args[position] if len(call.args) > position else None


def written_places(call: ast.Call, full: str) -> list[ast.expr | None]:
    """The expressions that name what ``call`` writes or removes, at least one: None stands for a place that the scan cannot find."""
    function = call.func
    leaf = full.rsplit(".", 1)[-1]
    if leaf in TEMPORARY_MAKERS:
        return [next((item.value for item in call.keywords if item.arg == "dir"), None)]
    if leaf in DOWNLOADS:
        return [argument(call, DOWNLOADS[leaf], "target")]
    if parameters := OS_WRITES.get(full) or OS_REMOVALS.get(full):
        return [argument(call, position, name) for position, name in parameters]
    if leaf in EXTRACTS:
        return [argument(call, *EXTRACTS[leaf])]
    if full in {"open", "io.open"}:
        return [argument(call, 0, "file")]
    if not isinstance(function, ast.Attribute) or test_file_write_scan.dotted(function.value) in {"Path", "pathlib.Path", "os", "shutil"}:
        return [None]
    return [function.value, *([argument(call, 0, "target")] if leaf in {"replace", "rename"} else [])]


def admitted_expression(node: ast.expr | None, removal: bool) -> bool:
    """Whether ``node`` is a call that gave an admitted path: ``write_path``, or for a removal also ``removal_path``."""
    return isinstance(node, ast.Call) and run_minimal.terminal(node.func) in (REMOVING if removal else {ADMITTING})


def read_only_names(tree: ast.Module, constants: dict[str, str], names: dict[str, str]) -> set[str]:
    """The names that the module binds once, at its top, to open flags that only read."""
    every = [target.id for node in ast.walk(tree) if isinstance(node, ast.Assign) for target in node.targets if isinstance(target, ast.Name)]
    top = [(node.targets[0], node.value) for node in tree.body if isinstance(node, ast.Assign) and len(node.targets) == 1]
    reading = [target for target, value in top if test_file_write_scan.read_only_flags(value, constants, names)]
    return {target.id for target in reading if isinstance(target, ast.Name) and every.count(target.id) == 1}


def unadmitted_writes(source: str, only: str | None = None) -> list[tuple[int, str, str]]:
    """The calls of ``source`` (of the function ``only`` when given) that write, make, download or remove, and do not take every such place from an admitting
    call, also when the scan cannot find a place; and each writing or removing function that is handed on instead of called, whose place nothing shows."""
    tree = ast.parse(source)
    scopes = test_file_write_scan.enclosing(tree)
    names = test_file_write_scan.aliases(tree)
    constants = test_file_write_scan.imported_constants(tree)
    reading = read_only_names(tree, constants, names)
    inside_only = [node for node in ast.walk(tree) if only is None or scopes.get(node, "").split(".")[0] == only]
    calls = [node for node in inside_only if isinstance(node, ast.Call)]
    # What is called, and what a name is bound to (``move = os.rename``: the scan follows the name).
    used = {id(node.func) for node in calls} | {id(node.value) for node in inside_only if isinstance(node, ast.Assign)}
    found = []
    for node in calls:
        full = called(node.func, names)
        leaf = full.rsplit(".", 1)[-1]
        flags = node.args[1] if len(node.args) > 1 else None
        # A call of the layer takes its path from the placement inside the layer (``write_path`` of ``create_file``, ``open_for_write``, ``make_folder``).
        if full.split(".")[-2:-1] == ["data_cache"] and leaf in LAYER_WRITERS:
            continue
        # A descriptor that ``os.fdopen`` takes was opened by a scanned ``os.open``.
        if full == "os.fdopen" or (full == "os.open" and isinstance(flags, ast.Name) and flags.id in reading):
            continue
        removal = full in OS_REMOVALS or leaf in PATH_REMOVALS | {"rmtree"}
        writes = (
            removal
            or (full in OS_WRITES and full != "os.open")
            or leaf in FOLDER_MAKERS | TEMPORARY_MAKERS | DOWNLOADS.keys()
            or test_file_write_scan.writes_a_file(node, names, constants)
        )
        if writes and not all(admitted_expression(place, removal) for place in written_places(node, full)):
            found.append((node.lineno, scopes.get(node, ""), ast.unparse(node.func)))
    for handed in inside_only:
        if not isinstance(handed, (ast.Name, ast.Attribute)) or id(handed) in used or not isinstance(handed.ctx, ast.Load):
            continue
        full = called(handed, names)
        if full in OS_WRITES or full in OS_REMOVALS or (isinstance(handed, ast.Attribute) and handed.attr in PATH_REMOVALS):
            found.append((handed.lineno, scopes.get(handed, ""), ast.unparse(handed)))
    return sorted(found)


class OneLeftoverReport(unittest.TestCase):
    """The report of what a run leaves for its owner is made in one place: a source scan of every shared module and runner."""

    @staticmethod
    def found(kind: type[ast.AST], match: Callable[[ast.AST], bool]) -> list[tuple[str, str]]:
        hits: list[tuple[str, str]] = []
        for name in scanned_modules():
            path = ROOT / name
            if not path.is_file():
                continue
            tree = ast.parse(path.read_text())
            scopes = test_file_write_scan.enclosing(tree)
            hits += [(name, scopes.get(node, "")) for node in ast.walk(tree) if isinstance(node, kind) and match(node)]
        return sorted(hits)

    def test_the_report_is_made_by_one_function_only(self) -> None:
        made = self.found(ast.Call, lambda node: run_minimal.terminal(node.func) == "LeftReport")  # type: ignore[attr-defined]
        self.assertEqual([("tests/fast/run_minimal.py", "leftover_report")], made)

    def test_the_two_fields_of_the_report_are_set_only_where_the_run_finalizes_or_a_record_is_withheld(self) -> None:
        def sets(node: ast.AST) -> bool:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]  # type: ignore[attr-defined]
            flat = [each for item in targets for each in (item.elts if isinstance(item, ast.Tuple | ast.List) else [item])]
            return any(isinstance(item, ast.Attribute) and item.attr in ("left_for_owner", "left_dropped") for item in flat)

        for kind in (ast.Assign, ast.AugAssign, ast.AnnAssign):
            hits = self.found(kind, sets)
            allowed = [
                ("tests/fast/run_minimal.py", "finalize"),
                ("tests/fast/run_minimal.py", "finalize"),
                ("tests/fast/run_minimal.py", "withhold"),
                ("tests/fast/run_minimal.py", "withhold"),
                ("tests/fast/run_save.py", "Saving.withhold"),
                ("tests/fast/run_save.py", "Saving.withhold"),
            ]
            self.assertEqual([] if kind is not ast.Assign else sorted(allowed), hits, kind.__name__)

    def test_a_runner_source_that_writes_the_report_is_refused(self) -> None:
        for source in (
            'record.left_for_owner.extend(reply["rows"])',
            "record.left_for_owner = list(rows)",
            "record.left_dropped = len(rows)",
            "record.left_dropped += 1",
            "record.left_for_owner += rows",
        ):
            with self.subTest(source=source):
                self.assertEqual(["leftover_written"], [rule for rule, _ in run_minimal.source_problems(source)])


class WriteScan(unittest.TestCase):
    def test_every_write_and_removal_of_the_runner_and_cache_modules_takes_its_path_from_the_admitted_places(self) -> None:
        problems, listed = [], set()
        for name, only in [(name, None) for name in scanned_modules()] + list(SCANNED_FUNCTIONS):
            path = ROOT / name
            if not path.is_file():
                continue
            for line, scope, text in unadmitted_writes(path.read_text(), only):
                if (name, scope, text) in LISTED:
                    listed.add((name, scope, text))
                else:
                    problems.append(f"{name}:{line} {scope or '<module>'}: {text}")
        self.assertEqual([], problems)
        self.assertEqual(set(LISTED), listed)

    def test_the_scan_names_each_kind_of_write_whose_path_is_not_admitted(self) -> None:
        for source in (
            "open(path, 'w')",
            "path.open('a')",
            "os.open(path, os.O_WRONLY | os.O_CREAT)",
            "os.mkdir(path)",
            "path.mkdir(exist_ok=True)",
            "os.makedirs(path)",
            "path.write_text(text)",
            "path.write_bytes(data)",
            "path.touch()",
            "path.chmod(0o644)",
            "os.chmod(path, 0o644)",
            "path.symlink_to(other)",
            "os.symlink(other, path)",
            "os.link(other, path)",
            "os.link(data_cache.write_path(other), path)",
            "os.rename(path, data_cache.write_path(other))",
            "os.replace(data_cache.write_path(path), other)",
            "path.replace(data_cache.write_path(other))",
            "shutil.copy2(other, path)",
            "shutil.copytree(other, path)",
            "tempfile.mkdtemp(prefix='a')",
            "tempfile.mkdtemp(prefix='a', dir=folder)",
            "tempfile.TemporaryDirectory()",
            "self.fetch(key, path)",
            "download_key(key, path)",
            "os.mkdir(resolved(path))",
            "FLAGS = os.O_WRONLY | os.O_CREAT\nos.open(path, FLAGS)",
            "FLAGS = os.O_RDONLY\nFLAGS = os.O_WRONLY\nos.open(path, FLAGS)",
            "os.replace(src=path, dst=other)",
            "os.rename(src=path, dst=other)",
            "os.replace(src=write_path(path), dst=other)",
            "os.replace(path, dst=write_path(other))",
            "os.replace(**names)",
            "os.replace(*names)",
            "os.mkdir()",
            "os.mkdir(*names)",
            "os.link(src=write_path(other), dst=path)",
            "shutil.copy2(other, dst=path)",
            "shutil.move(path, write_path(other))",
            "path.rename(target=write_path(other))",
            "from os import replace as swap\nswap(write_path(path), other)",
            "download_key(write_path(key), target=path)",
            "self.fetch(write_path(key), target=path)",
            "shutil.rmtree(path)",
            "shutil.rmtree(path=path)",
            "shutil.rmtree()",
            "from shutil import rmtree\nrmtree(path)",
            "path.unlink()",
            "path.unlink(missing_ok=True)",
            "path.rmdir()",
            "os.unlink(path)",
            "os.remove(path)",
            "os.rmdir(path)",
            "os.removedirs(path)",
            "Path.unlink(path)",
            "getattr(os, 'unlink')(path)",
            "functools.partial(shutil.rmtree, path)",
            "cleanups.append(path.unlink)",
            "open(remove_path(path), 'w')",
            "open(data_cache.removal_path(path), 'w')",
            "shutil.rmtree(data_cache.current().folder_of_a_registry(path))",
            "shutil.rmtree(placed.folder_of_a_registry(path))",
            "os.mkdir(placed.removal_path(path))",
            "os.rename(placed.removal_path(path), write_path(other))",
            "os.utime(path)",
            "os.chown(path, 0, 0)",
            "archive.extractall(path)",
        ):
            with self.subTest(source=source):
                self.assertEqual(1, len(unadmitted_writes(source)))

    def test_the_scan_takes_each_write_whose_path_is_admitted_and_every_read(self) -> None:
        for source in (
            "open(data_cache.write_path(path), 'w')",
            "os.open(self.writes.write_path(path), os.O_WRONLY)",
            "os.mkdir(placed.write_path(path), 0o700)",
            "data_cache.write_path(path).write_text(text)",
            "write_path(path).mkdir(parents=True)",
            "os.link(placed.write_path(other), placed.write_path(path))",
            "os.replace(write_path(other), write_path(path))",
            "shutil.copy2(other, data_cache.write_path(path))",
            "tempfile.mkdtemp(prefix='a', dir=placed.write_path(folder))",
            "self.fetch(key, writes.write_path(path))",
            "open(path)",
            "open(path, 'rb')",
            "path.read_text()",
            "os.open(path, os.O_RDONLY)",
            "FLAGS = os.O_RDONLY | os.O_NOFOLLOW\nos.open(path, FLAGS)",
            "text.replace('a', 'b')",
            "os.replace(src=write_path(other), dst=write_path(path))",
            "os.mkdir(path=write_path(path))",
            "open(file=write_path(path), mode='w')",
            "shutil.copy2(other, dst=write_path(path))",
            "download_key(key, target=write_path(path))",
            "shutil.rmtree(data_cache.removal_path(path), ignore_errors=True)",
            "shutil.rmtree(path=placed.removal_path(path))",
            "data_cache.removal_path(path).unlink()",
            "os.unlink(writes.removal_path(path))",
            "write_path(path).unlink(missing_ok=True)",
            "items.remove(item)",
            "move = os.rename\nmove(write_path(other), write_path(path))",
        ):
            with self.subTest(source=source):
                self.assertEqual([], unadmitted_writes(source))


if __name__ == "__main__":
    unittest.main()
