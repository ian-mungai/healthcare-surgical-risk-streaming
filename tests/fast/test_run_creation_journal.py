"""Every file and folder that a run makes is journaled when it is made, and a save removes or names only what that journal holds (rule D-N4).

Every file, folder, token and value below is synthetic. Docker, Git and the publisher are stand-ins too: nothing runs and nothing is downloaded.

Failure modes covered here (written before the code):

- A save decides what to delete by inference at save time (a sweep of a folder, a read of other registries that can fail, ``keep()``, a parent path), so an
  inference that fails or is incomplete deletes an earlier run's data, leaves the run's own payload, or names unchecked text. Closed: a creation journal.
- A withheld save removes an entry whose name now holds another thing, or follows a link at a journaled name; or it drops such an entry in silence instead
  of listing it as refused (card "deletions without a creation proof"); or a runner removes a folder that the run made by its path alone, so a folder that
  another actor put at that name goes (``run_record`` scratch removal, ``run_save.scratch_folder``'s cleanup, ``commit_guards.Fixture.remove``).
- A journal that fails after a file is made but before it is journaled leaves a file that no removal can take, or a payload is written before its entry.
- An ordinary or a withheld save replaces a verdict file (``record.json`` and its siblings) that it did not write, or a link at that name.
- A minimal run that is withheld leaves a payload that it wrote in its own run folder, beside a record that says it is withheld.
- The leftover report names a parent path, so a held-out value in a parent folder name reaches the record; or it drops the teardown's live staging name.
- A host folder that is registered is dropped from the report because the host's own answer never came (the teardown journal failed), or because the local
  disk was asked about a path of the host.
- The shared host cleaner deletes a host folder that the registry of an earlier run recorded.
"""

from __future__ import annotations

import contextlib
import errno
import io
import json
import os
import stat
import tempfile
import time
import unittest
from collections.abc import Callable, Iterable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.e2e import run_record
from tests.fast import data_cache, run_data, run_minimal, run_registry, run_save
from tests.fast.runner_import import import_runner

MARKER = "873951362"
RUN_HEX = "9a3b7c2d"
EARLIER = "2b8a4d6c"
BRONZE_HEX = "1a2b3c"
CHECK = "the synthetic condition holds"
SRC = Path(__file__)


def named(token: str, path: Path | str) -> str:
    """The one form in which a report names a folder: the token of its registry and its basename."""
    return f"{token}/{Path(path).name}"


# The device and inode number that a synthetic folder on a host was made with: a folder on a host is proved with one.
HOST_IDENTITY = "11:22"


class Placed(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="synthetic_journal_"))).resolve()
        self.checkout = self.root / "checkout"
        self.runs = self.checkout / "runs"
        self.temp = self.root / "temporary"
        self.remote = self.root / "remote"
        self.runs.mkdir(parents=True)
        self.temp.mkdir()
        self.enterContext(mock.patch.object(tempfile, "tempdir", str(self.temp)))
        self.enterContext(mock.patch.object(data_cache, "ROOT", self.checkout))
        self.enterContext(mock.patch.object(data_cache, "TEMPORARY_ROOTS", ()))
        self.enterContext(mock.patch.object(run_save, "ROOT", self.checkout))
        self.enterContext(mock.patch.object(run_record, "ROOT", self.checkout))
        self.enterContext(mock.patch.object(run_save, "read_candidates", return_value=[]))
        self.enterContext(mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(self.root / "cache")}))
        self.output = self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.errors = self.enterContext(contextlib.redirect_stderr(io.StringIO()))

    def plain(self) -> run_record.Record:
        record = run_record.Record("synthetic review", "catalog_proof", "synthetic replay")
        run_data.admit_no_case_tables(record)
        record.expect("synthetic case", "control", CHECK, "held", True)
        return record

    def minimal(self, *, token: str = RUN_HEX, slug: str = "catalog_proof", teardown_steps: tuple[str, ...] = ()) -> run_minimal.MinimalRun:
        record = run_minimal.MinimalRecord("synthetic review", slug, "synthetic replay", sources=(SRC,))
        if slug == "catalog_proof":
            run_data.admit_no_case_tables(record)
        return run_minimal.MinimalRun(record, self.runs, teardown_steps=teardown_steps, token=token)

    def stored(self, folder: Path | None) -> dict[str, Any]:
        if folder is None:
            raise AssertionError("runner produced no record folder")
        return dict(json.loads((folder / "record.json").read_text()))

    def complete(
        self,
        run: run_minimal.MinimalRun,
        work: Callable[[], object],
        teardown: Callable[[run_minimal.Teardown], object] = lambda _: None,
        read_back: Callable[[], bool] = lambda: False,
        *,
        preflight: Callable[[], int | None] | None = None,
    ) -> int:
        def body() -> None:
            run.record.expect("synthetic case", "control", CHECK, "held", True)
            work()

        return run_minimal.minimal_run(run, body, teardown, read_back, preflight=preflight)

    def previous(self, old_path: Path, *, kind: str = "folder", slug: str = "catalog_proof") -> run_registry.Registry:
        registry_folder = self.runs / f"synthetic_{slug}_full_previous"
        registry_folder.mkdir()
        made: list[run_registry.Registry] = []

        def register(_: data_cache.Placement) -> int:
            registry = run_registry.Registry(registry_folder, EARLIER)
            registry.created(registry.add(kind, str(old_path)), identity=HOST_IDENTITY if kind == run_registry.HOST_FOLDER else None)
            made.append(registry)
            return 0

        self.assertEqual(0, data_cache.started(register, self.runs))
        return made[0]

    def withheld(self, folder: Path, record: run_record.Record | None = None, *, scan: Callable[[object], int] = lambda _: 1) -> int:
        return run_save.save_run(self.plain() if record is None else record, [], {}, folder=folder, runs=self.runs, scan=scan, echo=False)


class Journal(Placed):
    def in_a_run(self, body: Callable[[Path], object]) -> None:
        record = self.plain()

        def start(placement: data_cache.Placement) -> int:
            body(run_save.new_folder(record, self.runs, placement=placement))
            return 0

        self.assertEqual(0, data_cache.started(start, self.runs))

    def test_a_file_is_journaled_before_any_content_is_written(self) -> None:
        seen: list[bool] = []

        def body(folder: Path) -> None:
            def journaled_empty(path: Path, status: os.stat_result) -> None:
                seen.append(Path(path).read_bytes() == b"")
                raise OSError(errno.EIO, "synthetic stop after the journal entry")

            with mock.patch.object(data_cache, "journal", side_effect=journaled_empty), self.assertRaises(OSError):
                data_cache.write_new(folder / "log.txt", "a synthetic line\n")
            self.assertEqual([True], seen)

        self.in_a_run(body)

    def test_a_file_whose_journal_entry_cannot_be_made_is_not_left_with_content(self) -> None:
        def body(folder: Path) -> None:
            with mock.patch.object(data_cache, "journal", side_effect=OSError(errno.EIO, "synthetic journal failure")), self.assertRaises(OSError):
                data_cache.write_new(folder / "log.txt", "a synthetic line\n")
            self.assertFalse(os.path.lexists(folder / "log.txt"))

        self.in_a_run(body)

    def test_a_folder_whose_journal_entry_cannot_be_made_is_not_left_behind(self) -> None:
        def body(folder: Path) -> None:
            with mock.patch.object(data_cache, "journal", side_effect=OSError(errno.EIO, "synthetic journal failure")), self.assertRaises(OSError):
                data_cache.make_folder(folder / "nested")
            self.assertFalse(os.path.lexists(folder / "nested"))

        self.in_a_run(body)

    def test_exclusive_creation_refuses_a_file_and_a_link_and_touches_neither(self) -> None:
        def body(folder: Path) -> None:
            elsewhere = self.temp / "elsewhere.txt"
            elsewhere.write_text("earlier synthetic data")
            (folder / "there.txt").write_text("earlier synthetic file")
            (folder / "link.txt").symlink_to(elsewhere)
            with self.assertRaises(FileExistsError):
                data_cache.write_new(folder / "there.txt", "a synthetic line\n")
            with self.assertRaises(data_cache.DataCacheError):
                data_cache.write_new(folder / "link.txt", "a synthetic line\n")
            self.assertEqual(("earlier synthetic file", "earlier synthetic data"), ((folder / "there.txt").read_text(), elsewhere.read_text()))
            self.assertTrue((folder / "link.txt").is_symlink())

        self.in_a_run(body)

    def test_a_removal_takes_the_whole_folder_that_the_run_made_and_nothing_above_it(self) -> None:
        def body(folder: Path) -> None:
            data_cache.make_folder(folder / "outer")
            data_cache.make_folder(folder / "outer" / "inner")
            data_cache.write_new(folder / "outer" / "inner" / "payload.txt", "synthetic payload")
            (folder / "outer" / "by_a_program.txt").write_text("written by a program that the run started")
            (folder / "above.txt").write_text("a synthetic file above the removed folder")
            self.assertEqual([], data_cache.remove_created(folder / "outer"))
            self.assertEqual(["above.txt"], sorted(path.name for path in folder.iterdir()))

        self.in_a_run(body)

    def test_a_name_that_holds_another_file_now_is_not_removed_and_is_listed(self) -> None:
        """Card "deletions without a creation proof": a deletion whose identity no longer matches is refused and listed, never dropped in silence."""

        def body(folder: Path) -> None:
            data_cache.write_new(folder / "payload.txt", "synthetic payload")
            self.replaced(folder / "payload.txt")
            self.assertEqual([data_cache.canonical(folder / "payload.txt")], data_cache.remove_created(folder / "payload.txt"))
            self.assertEqual("a synthetic file of another actor", (folder / "payload.txt").read_text())

        self.in_a_run(body)

    def test_a_name_that_another_thing_took_inside_a_removed_folder_is_listed_and_the_folder_stays(self) -> None:
        def body(folder: Path) -> None:
            data_cache.make_folder(folder / "outer")
            data_cache.write_new(folder / "outer" / "payload.txt", "synthetic payload")
            (folder / "outer" / "payload.txt").unlink()
            (folder / "outer" / "payload.txt").mkdir()
            left = data_cache.remove_created(folder / "outer" / "payload.txt")
            self.assertEqual([data_cache.canonical(folder / "outer" / "payload.txt")], left)
            self.assertTrue((folder / "outer" / "payload.txt").is_dir())

        self.in_a_run(body)

    def test_review_p3_a_replaced_file_inside_a_made_folder_is_never_swept_by_the_parent_and_the_folder_stays_listed(self) -> None:
        """Sol, Dec 16, P3: the replaced file was listed as left and then deleted by the sweep of its parent folder."""

        def body(folder: Path) -> None:
            data_cache.make_folder(folder / "outer")
            data_cache.write_new(folder / "outer" / "payload.txt", "synthetic payload")
            self.replaced(folder / "outer" / "payload.txt")
            (folder / "outer" / "by_a_program.txt").write_text("written by a program that the run started")
            left = data_cache.remove_created(folder / "outer")
            self.assertEqual({data_cache.canonical(folder / "outer" / "payload.txt"), data_cache.canonical(folder / "outer")}, set(left))
            self.assertEqual("a synthetic file of another actor", (folder / "outer" / "payload.txt").read_text())
            self.assertEqual(["payload.txt"], sorted(path.name for path in (folder / "outer").iterdir()))

        self.in_a_run(body)

    def test_review_p3_a_refusal_stays_in_the_journal_so_a_retry_refuses_again(self) -> None:
        """Sol, Dec 16, P3: the first refusal dropped the journal entry, so a retry of ``remove_own`` deleted the replacement."""

        def body(folder: Path) -> None:
            data_cache.make_folder(folder / "outer")
            data_cache.write_new(folder / "outer" / "payload.txt", "synthetic payload")
            self.replaced(folder / "outer" / "payload.txt")
            replaced = data_cache.canonical(folder / "outer" / "payload.txt")
            self.assertEqual([replaced], data_cache.remove_created(folder / "outer" / "payload.txt"))
            for attempt in range(2):
                with self.subTest(attempt=attempt):
                    self.assertFalse(data_cache.remove_own(folder / "outer" / "payload.txt"))
                    self.assertIn(replaced, data_cache.remove_created(folder / "outer"))
                    self.assertEqual("a synthetic file of another actor", (folder / "outer" / "payload.txt").read_text())

        self.in_a_run(body)

    def test_a_name_whose_look_up_fails_is_kept_by_every_sweep_of_a_folder_above_it(self) -> None:
        """Review of Dec 22 2026, 1: a journaled name whose identity look-up failed was listed, and then the sweep of its parent folder deleted it."""

        def body(folder: Path) -> None:
            data_cache.make_folder(folder / "outer")
            data_cache.make_folder(folder / "outer" / "inner")
            data_cache.write_new(folder / "outer" / "inner" / "payload.txt", "synthetic payload")
            unread = data_cache.canonical(folder / "outer" / "inner" / "payload.txt")
            owns_as = data_cache.owns_as

            def failing(path: Path, token: str) -> bool:
                if path == unread:
                    raise OSError(errno.EIO, "synthetic look-up failure")
                return owns_as(path, token)

            with mock.patch.object(data_cache, "owns_as", side_effect=failing):
                left = data_cache.remove_created(folder / "outer")
            self.assertEqual({unread, unread.parent, unread.parent.parent}, set(left))
            self.assertEqual("synthetic payload", unread.read_text())
            # The entry stays in the journal, so a retry whose look-up answers removes all of it.
            self.assertEqual([], data_cache.remove_created(folder / "outer"))
            self.assertFalse((folder / "outer").exists())

        self.in_a_run(body)

    def test_a_copy_that_takes_the_times_of_its_source_stays_the_runs_own(self) -> None:
        """A copy with the source's times (``copy_file`` with ``all``, ``copy_tree``) is still the run's own afterwards and is written again in place. macOS
        moves a file's birth time back when its time of change is set earlier (the fast suite of Dec 16 2026, round 3: the copied Compose folder of a runner
        refused the runner's rewrite of its own root file)."""

        def body(folder: Path) -> None:
            source = folder / "source"
            data_cache.make_folder(source)
            data_cache.write_new(source / "a.txt", "synthetic copy source")
            data_cache.make_folder(source / "inner")
            data_cache.write_new(source / "inner" / "b.txt", "synthetic copy source")
            for each in (source / "inner" / "b.txt", source / "inner", source / "a.txt", source):
                os.utime(each, (1_000_000_000, 1_000_000_000), follow_symlinks=False)
            data_cache.copy_file(source / "a.txt", folder / "one.txt", metadata="all")
            self.assertTrue(data_cache.owns(folder / "one.txt"))
            data_cache.write_text(folder / "one.txt", "written again")
            data_cache.copy_tree(source, folder / "tree")
            for name in ("tree", "tree/a.txt", "tree/inner", "tree/inner/b.txt"):
                with self.subTest(name):
                    self.assertTrue(data_cache.owns(folder / name))
            data_cache.write_text(folder / "tree" / "a.txt", "written again")

        self.in_a_run(body)

    def test_vm_round_two_a_replacement_that_reuses_the_inode_number_is_not_the_runs(self) -> None:
        """The VM fast suite (Linux ext4, Dec 16): a file that is unlinked and made again at the same name gets the same inode number back at once, so the
        device and inode alone took the replacement for the run's own file. The journal keeps the birth time too; a filesystem that reuses the number is
        simulated here by an ``lstat`` that answers the journaled device and inode for the replacement."""

        def body(folder: Path) -> None:
            data_cache.write_new(folder / "payload.txt", "synthetic payload")
            journaled = os.lstat(folder / "payload.txt")
            (folder / "payload.txt").unlink()
            time.sleep(0.01)
            (folder / "payload.txt").write_text("a synthetic file of another actor")
            real = os.lstat

            def reused(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
                found = real(path, *args, **kwargs)
                if Path(path).name == "payload.txt" and not stat.S_ISLNK(found.st_mode):
                    return journaled
                return found

            with mock.patch("os.lstat", reused):
                self.assertFalse(data_cache.owns(folder / "payload.txt"))
                self.assertEqual([data_cache.canonical(folder / "payload.txt")], data_cache.remove_created(folder / "payload.txt"))
            self.assertEqual("a synthetic file of another actor", (folder / "payload.txt").read_text())

        self.in_a_run(body)

    def test_control_a_journaled_name_that_is_gone_is_not_listed(self) -> None:
        def body(folder: Path) -> None:
            data_cache.write_new(folder / "payload.txt", "synthetic payload")
            (folder / "payload.txt").unlink()
            self.assertEqual([], data_cache.remove_created(folder / "payload.txt"))

        self.in_a_run(body)

    def replaced(self, file: Path) -> None:
        """Put a file of another actor at the name of the run's ``file``. It is written beside it first and then takes the name, so the two are there at once
        and never share an inode number: Linux gives a freed number, with the same birth time, to a file made within one tick of its clock."""
        other = file.with_name(f"{file.name}_other")
        other.write_text("a synthetic file of another actor")
        other.replace(file)

    def swapped(self, folder: Path) -> Path:
        """Put another folder, with a file of another actor, at the name of the empty folder that the run made at ``folder``, as ``replaced`` does."""
        other = folder.with_name(f"{folder.name}_other")
        other.mkdir()
        (other / "other.txt").write_text("a synthetic file of another actor")
        other.replace(folder)
        return folder / "other.txt"

    def test_the_scratch_folder_of_a_record_is_removed_only_with_the_identity_that_the_run_made_it_with(self) -> None:
        def body(folder: Path) -> None:
            data_cache.make_folder(folder / "kept_scratch")
            other = self.swapped(folder / "kept_scratch")
            self.assertFalse(run_record._scratch_gone(folder / "kept_scratch"))
            self.assertTrue(other.is_file())
            data_cache.make_folder(folder / "own_scratch")
            data_cache.write_new(folder / "own_scratch" / "payload.txt", "synthetic payload")
            self.assertTrue(run_record._scratch_gone(folder / "own_scratch"))

        self.in_a_run(body)

    def test_the_cleanup_of_a_scratch_folder_removes_it_only_with_the_identity_that_the_run_made_it_with(self) -> None:
        def body(_: Path) -> None:
            stop = SimpleNamespace(cleanups=[])
            with mock.patch.object(run_save, "STOPS", [stop]):
                scratch = run_save.scratch_folder("synthetic_kept_")
                own = run_save.scratch_folder("synthetic_own_")
            other = self.swapped(scratch)
            for each in stop.cleanups:
                each.action()
            self.assertTrue(other.is_file())
            self.assertFalse(os.path.lexists(own))

        self.in_a_run(body)

    def test_vm_round_two_a_swapped_scratch_folder_that_reuses_the_inode_number_is_not_removed(self) -> None:
        """The VM's fast suite of Dec 16 2026 (round 3): ext4 gave the folder that took the scratch folder's name the freed inode number, so the cleanup took
        it for the run's own. Simulated here by an ``lstat`` that answers the journaled device and inode for the folder now at the name."""

        def body(_: Path) -> None:
            stop = SimpleNamespace(cleanups=[])
            with mock.patch.object(run_save, "STOPS", [stop]):
                scratch = run_save.scratch_folder("synthetic_kept_")
            journaled = os.lstat(scratch)
            time.sleep(0.01)
            other = self.swapped(scratch)
            real = os.lstat

            def reused(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
                found = real(path, *args, **kwargs)
                return journaled if Path(path).name == scratch.name and stat.S_ISDIR(found.st_mode) else found

            with mock.patch("os.lstat", reused):
                for each in stop.cleanups:
                    each.action()
            self.assertTrue(other.is_file())

        self.in_a_run(body)

    def test_a_commit_guards_fixture_home_is_removed_only_with_the_identity_that_the_run_made_it_with(self) -> None:
        guards = import_runner("commit_guards")

        def body(folder: Path) -> None:
            data_cache.make_folder(folder / "kept_home")
            other = self.swapped(folder / "kept_home")
            with self.assertRaises(OSError):
                guards.Fixture.remove(SimpleNamespace(home=folder / "kept_home"))
            self.assertTrue(other.is_file())
            data_cache.make_folder(folder / "own_home")
            data_cache.write_new(folder / "own_home" / "payload.txt", "synthetic payload")
            guards.Fixture.remove(SimpleNamespace(home=folder / "own_home"))
            self.assertFalse(os.path.lexists(folder / "own_home"))

        self.in_a_run(body)

    def test_remove_own_takes_a_journaled_file_and_a_file_that_a_program_wrote_in_a_folder_that_the_run_made(self) -> None:
        def body(folder: Path) -> None:
            data_cache.write_new(folder / "journaled.txt", "synthetic payload")
            (folder / "by_a_program.txt").write_text("written by a program that the run started")
            data_cache.make_folder(folder / "made")
            (folder / "made" / "inner").mkdir()
            (folder / "made" / "inner" / "deep.txt").write_text("synthetic")
            for name in ("journaled.txt", "by_a_program.txt", "made/inner", "never_there.txt"):
                with self.subTest(name=name):
                    self.assertTrue(data_cache.remove_own(folder / name))
                    self.assertFalse(os.path.lexists(folder / name))

        self.in_a_run(body)

    def test_remove_own_refuses_and_keeps_what_the_run_did_not_prove_it_made(self) -> None:
        def body(folder: Path) -> None:
            foreign = self.temp / "foreign.txt"
            foreign.write_text("a synthetic file that the run did not make")
            data_cache.write_new(folder / "swapped.txt", "synthetic payload")
            self.replaced(folder / "swapped.txt")
            data_cache.make_folder(folder / "made")
            (folder / "made" / "link").symlink_to(foreign)
            for place in (foreign, folder / "swapped.txt", folder / "made" / "link"):
                with self.subTest(place=place.name):
                    self.assertFalse(data_cache.remove_own(place))
                    self.assertTrue(os.path.lexists(place))
            self.assertEqual("a synthetic file that the run did not make", foreign.read_text())

        self.in_a_run(body)

    def test_remove_own_refuses_on_a_lookup_error(self) -> None:
        def body(folder: Path) -> None:
            data_cache.write_new(folder / "journaled.txt", "synthetic payload")
            with mock.patch.object(os, "lstat", side_effect=PermissionError(errno.EACCES, "synthetic")):
                self.assertFalse(data_cache.remove_own(folder / "journaled.txt"))
            self.assertTrue((folder / "journaled.txt").is_file())

        self.in_a_run(body)

    def test_a_link_at_a_journaled_name_is_neither_followed_nor_removed(self) -> None:
        def body(folder: Path) -> None:
            target = self.temp / "previous.txt"
            target.write_text("earlier synthetic data")
            data_cache.write_new(folder / "payload.txt", "synthetic payload")
            (folder / "payload.txt").unlink()
            (folder / "payload.txt").symlink_to(target)
            data_cache.remove_created(folder)
            self.assertTrue((folder / "payload.txt").is_symlink())
            self.assertEqual("earlier synthetic data", target.read_text())

        self.in_a_run(body)

    def test_a_link_to_the_journaled_file_itself_is_not_taken_for_the_file(self) -> None:
        def body(folder: Path) -> None:
            data_cache.write_new(folder / "payload.txt", "synthetic payload")
            moved = self.temp / "moved.txt"
            (folder / "payload.txt").rename(moved)
            (folder / "payload.txt").symlink_to(moved)
            data_cache.remove_created(folder)
            self.assertTrue((folder / "payload.txt").is_symlink())
            self.assertEqual("synthetic payload", moved.read_text())

        self.in_a_run(body)

    def test_a_folder_that_became_a_link_is_not_followed(self) -> None:
        def body(folder: Path) -> None:
            outside = self.temp / "outside"
            outside.mkdir()
            kept = outside / "retained.txt"
            kept.write_text("earlier synthetic evidence")
            data_cache.make_folder(folder / "nested")
            data_cache.write_new(folder / "nested" / "payload.txt", "synthetic payload")
            (folder / "nested" / "payload.txt").rename(self.temp / "moved.txt")
            (folder / "nested").rmdir()
            (folder / "nested").symlink_to(outside)
            data_cache.remove_created(folder)
            self.assertTrue(kept.is_file())

        self.in_a_run(body)


class Findings(Placed):
    def test_round_two_earlier_nested_folder_survives_withheld_save(self) -> None:
        earlier_folder = self.runs / "given"
        nested = earlier_folder / f"work_{EARLIER}"
        nested.mkdir(parents=True)
        sentinel = nested / "earlier.txt"
        sentinel.write_text("synthetic retained evidence")
        self.previous(nested)
        self.assertEqual(1, self.withheld(earlier_folder))
        self.assertTrue(sentinel.is_file())

    def test_a_not_yet_placed_folder_is_not_made_owned_by_admitting_it(self) -> None:
        folder = self.temp / "supplied"
        folder.mkdir()
        original = folder / "inventory.txt"
        original.write_text("previous synthetic evidence")

        def body(_: data_cache.Placement) -> int:
            data_cache.keep(folder)
            return self.withheld(folder)

        self.assertEqual(1, data_cache.started(body, self.runs))
        self.assertTrue(original.is_file(), "the save removed a pre-existing file after write admission alone")

    def test_withheld_save_preserves_a_recorded_folder_when_the_earlier_registry_read_fails(self) -> None:
        record = self.plain()
        originals: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            earlier = self.temp / "nested" / f"work_{EARLIER}"
            earlier.mkdir(parents=True)
            payload = earlier / "retained.txt"
            payload.write_text("synthetic earlier evidence")
            old = self.previous(earlier)
            originals.append(payload)
            read_lines = run_registry.read_lines

            def unreadable(path: Path) -> Any:
                if path == old.path:
                    raise OSError(errno.EIO, "synthetic registry read failure")
                return read_lines(path)

            with mock.patch.object(run_registry, "read_lines", unreadable):
                return self.withheld(folder, record)

        self.assertEqual(1, data_cache.started(body, self.runs))
        self.assertTrue(originals[0].is_file(), "an earlier run's registered directory was removed after its registry read failed")

    def test_ordinary_and_withheld_saves_preserve_previous_verdict_in_an_unplaced_folder(self) -> None:
        def scan(texts: Iterable[str]) -> int:
            return int(any(MARKER in text for text in texts))

        for withhold in (False, True):
            with self.subTest(withheld=withhold):
                folder = self.runs / f"prior_{withhold}"
                folder.mkdir()
                record_file = folder / "record.json"
                old_contents = '{"outcome": "a previous synthetic record"}\n'
                record_file.write_text(old_contents)
                errors = io.StringIO()
                record = self.plain()
                record.feature = f"synthetic {MARKER}" if withhold else "synthetic"
                with contextlib.redirect_stderr(errors):
                    code = run_save.save_run(record, [], {}, folder=folder, runs=self.runs, scan=scan, echo=False)
                self.assertEqual(1, code)
                self.assertEqual(old_contents, record_file.read_text(), "the old verdict was removed or replaced")
                self.assertEqual(["record.json"], sorted(path.name for path in folder.iterdir()), "the refused save wrote a file")
                self.assertIn(data_cache.PRESENT, errors.getvalue())
                self.assertIn(folder.name, errors.getvalue())

    def test_a_planted_part_file_or_label_in_a_given_folder_is_refused_too(self) -> None:
        for name in ("retention.json", "record.json.part", "log.txt"):
            with self.subTest(name=name):
                folder = self.runs / f"prior_{name}"
                folder.mkdir()
                (folder / name).write_text("earlier synthetic text")
                self.assertEqual(1, run_save.save_run(self.plain(), [], {}, folder=folder, runs=self.runs, echo=False))
                self.assertEqual(["earlier synthetic text"], [path.read_text() for path in folder.iterdir()])

    def test_withheld_save_keeps_link_at_record_filename(self) -> None:
        record = self.plain()
        target = self.temp / "previous.txt"
        target.write_text("earlier synthetic data")
        links: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            link = folder / "record.json"
            link.symlink_to(target)
            links.append(link)
            return self.withheld(folder, record)

        self.assertEqual(1, data_cache.started(body, self.runs))
        self.assertTrue(links[0].is_symlink(), "the save unlinked an existing link at its verdict name")
        self.assertEqual("earlier synthetic data", target.read_text())

    def test_an_ordinary_save_into_a_placed_folder_refuses_a_link_planted_at_the_record_name(self) -> None:
        record = self.plain()
        target = self.temp / "previous.txt"
        target.write_text("earlier synthetic data")
        links: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            (folder / "record.json").symlink_to(target)
            links.append(folder / "record.json")
            return run_save.save_run(record, [], {}, folder=folder, runs=self.runs, echo=False)

        self.assertEqual(1, data_cache.started(body, self.runs))
        self.assertTrue(links[0].is_symlink())
        self.assertEqual("earlier synthetic data", target.read_text())

    def test_withheld_save_removes_its_own_registered_scratch_payload_and_keeps_another_runs_folder(self) -> None:
        record = self.plain()
        remaining: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            registry = run_registry.Registry(folder, RUN_HEX)
            registry.placement = placement
            ours_folder = run_registry.scratch_folder(registry, "work", within=folder)
            ours = ours_folder / "payload.txt"
            run_save.write_text(ours, MARKER)
            earlier = self.temp / "outer" / f"work_{EARLIER}"
            earlier.mkdir(parents=True)
            kept = earlier / "retained.txt"
            kept.write_text("synthetic earlier evidence")
            self.previous(earlier)
            remaining.extend((ours, kept))
            return self.withheld(folder, record)

        self.assertEqual(1, data_cache.started(body, self.runs))
        ours, kept = remaining
        self.assertTrue(kept.is_file())
        self.assertFalse(ours.is_file(), "the save kept its own registered directory's synthetic payload")

    def test_a_payload_that_a_program_wrote_in_the_run_folder_is_removed_by_a_withheld_save(self) -> None:
        # Rule D-N4.7: the run folder is the run's own, so what a program of the run wrote in it goes too.
        record = self.plain()
        remaining: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            (folder / "elsewhere").mkdir()
            unlisted = folder / "elsewhere" / "payload.txt"
            unlisted.write_text("a synthetic file that no journal holds")
            remaining.append(unlisted)
            return self.withheld(folder, record)

        self.assertEqual(1, data_cache.started(body, self.runs))
        self.assertFalse(remaining[0].exists())

    def test_a_payload_that_no_journal_made_in_a_folder_that_the_runner_gave_is_kept_by_a_withheld_save(self) -> None:
        given = self.runs / "given_folder"
        (given / "elsewhere").mkdir(parents=True)
        unlisted = given / "elsewhere" / "payload.txt"
        unlisted.write_text("a synthetic file that no journal holds")
        self.assertEqual(1, self.withheld(given))
        self.assertTrue(unlisted.is_file())

    def test_a_legacy_withheld_save_leaves_no_file_of_its_own_beside_the_fixed_record(self) -> None:
        folder = self.runs / "given"
        folder.mkdir()
        run_save.save_run(self.plain(), ["a log line"], {"notes.json": lambda: "{}\n"}, folder=folder, runs=self.runs, scan=lambda _: 1, echo=False)
        self.assertEqual(["record.json", "retention.json"], sorted(path.name for path in folder.iterdir()))

    def test_minimal_withholding_removes_nested_payload(self) -> None:
        run = self.minimal(slug="silver_labels")
        survivor: list[Path] = []
        run_data.hold_out(run.record, (MARKER,))

        def work() -> None:
            if run.folder is None:
                raise AssertionError("runner produced no record folder")
            nested = run_registry.scratch_folder(run.registry, "nested", within=run.folder)
            survivor.append(nested / "payload.txt")
            run_save.write_text(survivor[0], MARKER)
            run.record.feature = " ".join(("synthetic held-out marker", MARKER))

        self.assertEqual(1, self.complete(run, work))
        saved = self.stored(run.folder)
        self.assertEqual(run_minimal.WITHHELD_FEATURE, saved["feature"])
        self.assertFalse(survivor[0].is_file(), "the withheld record kept the synthetic payload in its run folder")
        self.assertEqual(([], 0), (saved["left_for_owner"], saved["left_dropped"]), "the folder that the save removed is still named")
        self.assertEqual(
            {"journal.jsonl", "log.txt", "record.json", "registry.jsonl", "retention.json"}, {path.name for path in (run.folder or self.runs).iterdir()}
        )

    def test_minimal_withholding_removes_a_payload_that_a_program_wrote_in_the_run_folder(self) -> None:
        run = self.minimal(slug="silver_labels")
        survivor: list[Path] = []
        run_data.hold_out(run.record, (MARKER,))

        def work() -> None:
            if run.folder is None:
                raise AssertionError("runner produced no record folder")
            nested = run.folder / "nested"
            nested.mkdir()
            survivor.append(nested / "payload.txt")
            survivor[0].write_text("a synthetic file that no journal holds")
            run.record.feature = " ".join(("synthetic held-out marker", MARKER))

        self.assertEqual(1, self.complete(run, work))
        self.assertFalse(survivor[0].exists())


class Report(Placed):
    def test_round_two_only_rejected_registry_names_are_counted(self) -> None:
        run = self.minimal()
        synthetic_reply = ["synthetic reply item"] * 3

        def work() -> None:
            run_registry.scratch_folder(run.registry, "work_12345")
            run.record.left_for_owner = list(synthetic_reply)  # type: ignore[assignment]
            run.record.left_dropped = len(synthetic_reply)

        self.complete(run, work)
        saved = self.stored(run.folder)
        self.assertEqual(([], 1), (saved["left_for_owner"], saved["left_dropped"]))

    def test_round_two_numeric_basename_is_dropped(self) -> None:
        run = self.minimal()
        self.complete(run, lambda: run_registry.scratch_folder(run.registry, f"work_{MARKER}"))
        saved = self.stored(run.folder)
        self.assertEqual(([], 1), (saved["left_for_owner"], saved["left_dropped"]))
        self.assertNotIn(MARKER, json.dumps(saved) + self.output.getvalue() + self.errors.getvalue())

    def test_round_two_earlier_registry_survives_failed_current_header(self) -> None:
        prior = self.temp / f"work_{EARLIER}"
        prior.mkdir()
        old = self.previous(prior)
        run = self.minimal()
        append = run_registry.append_line

        def preflight() -> None:
            run_registry.kept_registry(self.runs, "catalog_proof", EARLIER)
            return None

        def broken_header(path: Path, doc: dict[str, object]) -> None:
            if path != old.path and doc.get("event") == "run":
                raise OSError(errno.ENOSPC, "synthetic registry write failure")
            append(path, doc)

        with mock.patch.object(run_registry, "append_line", broken_header):
            code = self.complete(run, lambda: self.fail("runner started after a failed header"), preflight=preflight)
        saved = self.stored(run.folder)
        self.assertEqual((1, [named(EARLIER, prior)], True), (code, saved["left_for_owner"], prior.is_dir()))

    def test_report_names_a_folder_by_token_and_basename_and_never_by_a_parent_path(self) -> None:
        run = self.minimal()
        folders: list[Path] = []
        self.complete(run, lambda: folders.append(run_registry.scratch_folder(run.registry, "work")))
        saved = self.stored(run.folder)
        self.assertEqual([f"{RUN_HEX}/work_{RUN_HEX}"], saved["left_for_owner"])
        self.assertNotIn(str(self.temp), json.dumps(saved) + self.output.getvalue() + self.errors.getvalue())

    def test_report_rejects_held_out_value_in_an_ordinary_parent_folder_name(self) -> None:
        run = self.minimal(slug="silver_labels")
        run_data.hold_out(run.record, (MARKER,))
        parent = self.temp / f"sample_{MARKER}"
        parent.mkdir()

        def work() -> None:
            run_registry.scratch_folder(run.registry, "p6_labels", within=parent)

        self.complete(run, work)
        saved = self.stored(run.folder)
        self.assertNotIn(MARKER, json.dumps(saved))
        self.assertEqual(([f"{RUN_HEX}/p6_labels_{RUN_HEX}"], 0), (saved["left_for_owner"], saved["left_dropped"]))
        self.assertNotIn(MARKER, self.output.getvalue() + self.errors.getvalue())

    def test_report_names_leftover_live_fixture_staging_folder(self) -> None:
        run = self.minimal(slug="teardown_fixtures")
        live_run = "20261209t0100-1a2b3c"
        folders: list[Path] = []
        self.complete(run, lambda: folders.append(run_registry.scratch_folder(run.registry, f"{live_run}-live", within=self.runs)))
        saved = self.stored(run.folder)
        self.assertEqual(([named(RUN_HEX, folders[0])], 0), (saved["left_for_owner"], saved["left_dropped"]))

    def staging(self, run: run_minimal.MinimalRun, prefix: str) -> Callable[[], object]:
        def work() -> None:
            run_registry.scratch_folder(run.registry, prefix, within=self.runs)

        return work

    def test_a_live_staging_name_of_another_form_is_dropped_and_counted(self) -> None:
        for prefix in (f"{MARKER}-live", "20261209t0100-live", "20261209t0100-1a2b3c-live-extra", "2026120t0100-1a2b3c-live", "20261209t0100-1a2b3c-LIVE"):
            with self.subTest(prefix=prefix):
                run = self.minimal(slug="teardown_fixtures")
                self.complete(run, self.staging(run, prefix))
                saved = self.stored(run.folder)
                self.assertEqual(([], 1), (saved["left_for_owner"], saved["left_dropped"]))

    def test_bronze_and_ingestion_observations_supply_host_names(self) -> None:
        host = import_runner("bronze_host")
        run = self.minimal(token=BRONZE_HEX, slug="bronze_host")
        remote = self.remote / f"p5h_{run.token}"
        observer = mock.Mock(return_value=True)
        stack = SimpleNamespace(registry=None, present=observer)

        def bronze_body() -> None:
            stack.registry = run.registry
            run.registry.created(run.registry.add("folder", str(remote)))

        code = self.complete(run, bronze_body, read_back=lambda: host.HostCleaner(stack, None).read_back())
        self.assertEqual((1, [named(BRONZE_HEX, remote)], False), (code, self.stored(run.folder)["left_for_owner"], remote.exists()))
        observer.assert_called_once_with()

        run = self.minimal(slug="ingestion_host", teardown_steps=(run_minimal.REMOVAL_STEPS[run_registry.HOST_FOLDER],))
        remote = self.remote / f"ingestion_host_{run.token}"
        folders = mock.Mock()
        folders.held.return_value = True
        folders.delete.return_value = False

        def ingestion_body() -> None:
            run.registry.created(run.registry.add(run_registry.HOST_FOLDER, str(remote)), identity=HOST_IDENTITY)

        def cleaner() -> run_registry.Cleaner:
            return run_registry.Cleaner(run.registry, lambda _: (0, ""), host_folders=folders)

        def teardown(done: run_minimal.Teardown) -> None:
            run_minimal.remove_registered(done, cleaner(), (run_registry.HOST_FOLDER,))

        code = self.complete(run, ingestion_body, teardown, lambda: cleaner().read_back())
        folders.delete.assert_called_once_with(str(remote), HOST_IDENTITY)
        self.assertEqual((1, [named(RUN_HEX, remote)], False), (code, self.stored(run.folder)["left_for_owner"], remote.exists()))

    def test_bronze_folder_is_named_even_when_journal_failure_skips_host_read_back(self) -> None:
        host = import_runner("bronze_host")
        run = self.minimal(token=BRONZE_HEX, slug="bronze_host", teardown_steps=("synthetic step",))
        remote = self.remote / f"p5h_{run.token}"
        observer = mock.Mock(return_value=True)
        stack = SimpleNamespace(registry=None, present=observer)
        append = run_registry.append_line

        def work() -> None:
            stack.registry = run.registry
            run.registry.created(run.registry.add("folder", str(remote)))

        def fail_journal(path: Path, doc: dict[str, object]) -> None:
            if path.name == run_registry.JOURNAL_FILE:
                raise OSError(errno.ENOSPC, "synthetic journal write failure")
            append(path, doc)

        with mock.patch.object(run_registry, "append_line", fail_journal):
            code = self.complete(
                run,
                work,
                lambda done: done.check("synthetic step", lambda: True),
                lambda: host.HostCleaner(stack, None).read_back(),
            )
        observer.assert_not_called()
        self.assertEqual((1, [named(BRONZE_HEX, remote)]), (code, self.stored(run.folder)["left_for_owner"]))

    def test_a_host_folder_is_never_asked_of_the_local_disk(self) -> None:
        run = self.minimal(slug="ingestion_host")
        remote = self.remote / f"ingestion_host_{run.token}"
        self.complete(run, lambda: run.registry.created(run.registry.add(run_registry.HOST_FOLDER, str(remote)), identity=HOST_IDENTITY))
        self.assertEqual([named(RUN_HEX, remote)], self.stored(run.folder)["left_for_owner"])


class Cleaner(Placed):
    def test_cleaner_never_deletes_a_hostfolder_loaded_from_an_earlier_registry(self) -> None:
        remote = self.remote / f"ingestion_host_{EARLIER}"
        earlier = self.previous(remote, kind=run_registry.HOST_FOLDER, slug="ingestion_host")
        loaded = run_registry.Registry.load(earlier.path)
        (entry,) = loaded.entries(run_registry.HOST_FOLDER)
        adapter = mock.Mock()
        adapter.held.return_value = True
        adapter.delete.return_value = True
        cleaner = run_registry.Cleaner(loaded, lambda _: (0, ""), host_folders=adapter)
        deleted = cleaner.remove(entry)
        self.assertEqual(
            (False, []),
            (deleted, adapter.delete.call_args_list),
            "the shared cleaner requested deletion using an earlier registry without this run's placement",
        )
        self.assertEqual([str(remote)], loaded.surviving_folders())

    def test_cleaner_still_deletes_the_host_folder_of_the_registry_that_its_own_run_started(self) -> None:
        remote = self.remote / f"ingestion_host_{RUN_HEX}"
        run = self.minimal(slug="ingestion_host")
        adapter = mock.Mock()
        adapter.held.return_value = True
        adapter.delete.return_value = True
        results: list[bool] = []

        def work() -> None:
            entry = run.registry.add(run_registry.HOST_FOLDER, str(remote))
            run.registry.created(entry, identity=HOST_IDENTITY)
            results.append(run_registry.Cleaner(run.registry, lambda _: (0, ""), host_folders=adapter).remove(entry))

        self.complete(run, work)
        self.assertEqual(([True], [mock.call(str(remote), HOST_IDENTITY)]), (results, adapter.delete.call_args_list))


if __name__ == "__main__":
    unittest.main(verbosity=2)
