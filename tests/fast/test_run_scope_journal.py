"""The creation journal belongs to one run, never adopts a file, and a failed removal fails the save closed (rules D-N4.5 to D-N4.8).

Every file, folder, token and value below is synthetic. Docker, Git and the publisher are stand-ins too: nothing runs and nothing is downloaded.

Failure modes covered here (written before the code):

- The journal is process-wide and outlives the run: a later run in the same process takes an earlier run's files for its own and deletes or replaces them.
  Closed: each entry holds the token of the run that made it, ``leave`` takes the run's entries off, and a later run meets those files as foreign (``PRESENT``).
- A write adopts a file that the run did not make (also a file that it cannot open), and ``run_save.stage`` removes a part file that its own put did not make.
  Closed: a file is journaled only after an exclusive create returned; a file is written again only when this run journaled it or it lies in a folder that this
  run made.
- A withheld save writes its record beside a payload that it could not remove: the result of the removal is ignored, a look-up that fails reads as "not
  owned", a folder that is not empty is no failure, or a path that is named through a link is compared in another form. Closed: ``remove_created`` gives the
  entries that it could not remove, every caller refuses, and the journal and the removal use one resolved form of a path.
- A folder that a run made keeps what a started program wrote into it. Closed: a folder that the run made is removed whole, and a link inside stays and fails.
- ``copy_tree`` leaves the folders that it made out of the journal and writes into a destination that holds files of an earlier run. Closed: it journals each
  folder it makes and takes a destination that is new or that this run made.
"""

from __future__ import annotations

import errno
import inspect
import json
import os
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from tests.fast import data_cache, run_data, run_registry, run_save
from tests.fast import test_run_creation_journal as base

MARKER = base.MARKER
RUN_HEX = base.RUN_HEX


def unlock(path: Path) -> None:
    if path.exists():
        path.chmod(0o700)


class Scoped(base.Placed):
    def setUp(self) -> None:
        super().setUp()
        data_cache.CREATED.clear()
        self.addCleanup(data_cache.CREATED.clear)

    def inside(self, body: Any) -> int:
        """Run ``body(placement)`` as one started run of the ``runs/`` folder and give its exit code."""
        return data_cache.started(lambda placement: body(placement) or 0, self.runs)

    def folder_of(self, placement: data_cache.Placement) -> Path:
        return run_save.new_folder(self.plain(), self.runs, placement=placement)


class RunScope(Scoped):
    def test_a_later_save_in_the_same_process_keeps_the_earlier_runs_evidence(self) -> None:
        shared = self.runs / "shared_evidence"
        shared.mkdir()

        def first(_: data_cache.Placement) -> int:
            data_cache.write_text(shared / "evidence.json", '{"kept": true}\n')
            return run_save.save_run(
                self.plain(),
                ["run 1 log"],
                {"run1_note.txt": lambda: "important run 1 note\n"},
                folder=shared,
                evidence={"evidence.json": run_save.same_text('{"kept": true}\n')},
                runs=self.runs,
                echo=False,
            )

        self.assertEqual(0, data_cache.started(first, self.runs))
        before = {each.name: each.read_text() for each in shared.iterdir()}
        self.assertIn("record.json", before)
        code = run_save.save_run(self.plain(), ["run 2 log"], {}, folder=shared, runs=self.runs, echo=False)
        self.assertEqual(1, code)
        self.assertEqual(before, {each.name: each.read_text() for each in shared.iterdir()})

    def test_a_later_save_in_the_same_process_never_replaces_the_earlier_runs_record_and_log(self) -> None:
        shared = self.runs / "shared_overwrite"
        shared.mkdir()
        declared = {"evidence.json": run_save.same_text('{"kept": true}\n')}

        def first(_: data_cache.Placement) -> int:
            data_cache.write_text(shared / "evidence.json", '{"kept": true}\n')
            return run_save.save_run(self.plain(), ["run 1 log"], {}, folder=shared, evidence=declared, runs=self.runs, echo=False)

        self.assertEqual(0, data_cache.started(first, self.runs))
        before = {each.name: each.read_text() for each in shared.iterdir()}
        code = run_save.save_run(self.plain(), ["run 2 log"], {}, folder=shared, evidence=declared, runs=self.runs, echo=False)
        self.assertEqual(1, code)
        self.assertIn(data_cache.PRESENT, self.errors.getvalue())
        self.assertEqual(before, {each.name: each.read_text() for each in shared.iterdir()})

    def test_leave_takes_every_entry_of_the_run_off_the_journal(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement)
            data_cache.write_new(folder / "log.txt", "a synthetic line\n")
            self.assertTrue(data_cache.CREATED)
            return 0

        self.assertEqual(0, data_cache.started(body, self.runs))
        self.assertEqual([], data_cache.CREATED)

    def test_every_entry_holds_the_token_of_the_run_that_made_it(self) -> None:
        tokens: list[set[str]] = []

        def body(placement: data_cache.Placement) -> int:
            data_cache.write_new(self.folder_of(placement) / "log.txt", "a synthetic line\n")
            tokens.append({each.token for each in data_cache.CREATED})
            tokens.append({placement.token})
            return 0

        self.assertEqual(0, data_cache.started(body, self.runs))
        self.assertEqual(tokens[0], tokens[1])
        self.assertEqual(1, len(tokens[0]))

    def test_the_two_runs_of_one_process_have_two_tokens(self) -> None:
        seen: list[str] = []
        for _ in range(2):
            self.assertEqual(0, self.inside(lambda placement: seen.append(placement.token)))
        self.assertEqual(2, len(set(seen)))

    def test_a_later_run_refuses_the_earlier_runs_file_and_removes_nothing_of_it(self) -> None:
        earlier: list[Path] = []

        def first(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement)
            earlier.append(folder / "evidence.txt")
            data_cache.write_new(earlier[0], "synthetic earlier evidence")
            return 0

        self.assertEqual(0, data_cache.started(first, self.runs))

        def second(_: data_cache.Placement) -> int:
            with self.assertRaises(data_cache.DataCacheError) as caught:
                data_cache.write_text(earlier[0], "a replacement")
            self.assertEqual(data_cache.PRESENT, caught.exception.reason)
            self.assertEqual([], data_cache.remove_created(earlier[0].parent))
            return 0

        self.assertEqual(0, data_cache.started(second, self.runs))
        self.assertEqual("synthetic earlier evidence", earlier[0].read_text())

    def test_the_save_of_a_run_after_its_start_ended_still_removes_its_own_files(self) -> None:
        made: list[Any] = []

        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement)
            data_cache.write_new(folder / "log.txt", "a synthetic line\n")
            made.extend([placement, folder])
            return 0

        self.assertEqual(0, data_cache.started(body, self.runs))
        placement, folder = made
        with data_cache.readmitted(folder, placement):
            self.assertEqual([], data_cache.remove_created(folder))
        self.assertFalse(folder.exists())


class NoAdopt(Scoped):
    def test_no_write_function_has_an_adopt_parameter(self) -> None:
        for function in (data_cache.open_for_write, data_cache.write_bytes, data_cache.write_text, data_cache.open_file, data_cache.copy_file):
            with self.subTest(function=function.__name__):
                self.assertNotIn("adopt", inspect.signature(function).parameters)

    def test_a_file_that_the_run_did_not_make_is_refused_and_never_journaled(self) -> None:
        readonly = self.runs / "foreign_readonly.txt"
        readonly.write_text("earlier run readonly evidence")
        readonly.chmod(0o400)
        self.addCleanup(unlock, readonly)
        writable = self.runs / "foreign_writable.txt"
        writable.write_text("earlier run writable evidence")

        def body(_: data_cache.Placement) -> int:
            for path in (readonly, writable):
                with self.assertRaises(data_cache.DataCacheError) as caught:
                    data_cache.write_text(path, "overwrite attempt")
                self.assertEqual(data_cache.PRESENT, caught.exception.reason)
            self.assertEqual([], data_cache.CREATED)
            self.assertEqual([], data_cache.remove_created(self.runs))
            return 0

        self.assertEqual(0, self.inside(body))
        self.assertEqual(("earlier run readonly evidence", "earlier run writable evidence"), (readonly.read_text(), writable.read_text()))

    def test_a_file_that_this_run_made_is_written_again_in_place(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            path = self.folder_of(placement) / "log.txt"
            data_cache.write_new(path, "first")
            data_cache.write_text(path, "second")
            self.assertEqual("second", path.read_text())
            self.assertEqual(1, len([each for each in data_cache.CREATED if each.path == path.resolve()]))
            return 0

        self.assertEqual(0, self.inside(body))

    def test_a_file_in_a_folder_that_this_run_made_is_written_again(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement) / "tool_output"
            data_cache.make_folder(folder)
            program = folder / "report.txt"
            program.write_text("written by a program that the run started")
            data_cache.write_text(program, "written again by the run")
            self.assertEqual("written again by the run", program.read_text())
            return 0

        self.assertEqual(0, self.inside(body))

    def test_a_file_in_a_folder_that_this_run_did_not_make_is_refused(self) -> None:
        foreign = self.runs / "earlier_runs_folder"
        foreign.mkdir()
        (foreign / "report.txt").write_text("earlier run evidence")

        def body(_: data_cache.Placement) -> int:
            with self.assertRaises(data_cache.DataCacheError) as caught:
                data_cache.write_text(foreign / "report.txt", "a replacement")
            self.assertEqual(data_cache.PRESENT, caught.exception.reason)
            return 0

        self.assertEqual(0, self.inside(body))
        self.assertEqual("earlier run evidence", (foreign / "report.txt").read_text())

    def test_stage_neither_claims_nor_removes_a_part_file_that_its_put_did_not_make(self) -> None:
        foreign = self.runs / "record.json.part"
        foreign.write_text("earlier foreign partial record")

        def body(_: data_cache.Placement) -> int:
            with self.assertRaises(FileExistsError):
                run_save.stage(self.runs / "record.json", '{"new": true}', run_save.write_text)
            return 0

        self.assertEqual(0, self.inside(body))
        self.assertEqual("earlier foreign partial record", foreign.read_text())
        self.assertFalse((self.runs / "record.json").exists())

    def test_stage_neither_claims_nor_removes_a_part_file_that_a_hook_put_would_write_over(self) -> None:
        foreign = self.runs / "record.json.part"
        foreign.write_text("earlier foreign partial record")

        def hook(path: Path, text: str) -> None:
            path.write_text(text)

        def body(_: data_cache.Placement) -> int:
            with self.assertRaises(FileExistsError):
                run_save.stage(self.runs / "record.json", '{"new": true}', hook)
            return 0

        self.assertEqual(0, self.inside(body))
        self.assertEqual("earlier foreign partial record", foreign.read_text())

    def test_a_save_of_a_later_run_never_removes_a_foreign_part_file(self) -> None:
        folder = self.runs / "given"
        folder.mkdir()
        foreign = folder / "record.json.part"
        foreign.write_text("earlier foreign partial record")
        code = self.withheld(folder)
        self.assertEqual(1, code)
        self.assertEqual("earlier foreign partial record", foreign.read_text())
        self.assertFalse((folder / "record.json").exists())


class FailClosed(Scoped):
    def test_a_minimal_withheld_save_writes_no_record_beside_a_payload_that_it_could_not_remove(self) -> None:
        run = self.minimal(slug="silver_labels")
        run_data.hold_out(run.record, (MARKER,))
        payloads: list[Path] = []

        def work() -> None:
            nested = run_registry.scratch_folder(run.registry, "nested", within=run.folder or self.runs)
            payloads.append(nested / "payload.txt")
            run_save.write_text(payloads[0], f"secret {MARKER}")
            run.record.feature = f"held {MARKER}"

        real_unlink = Path.unlink

        def fail_payload(path: Path, *args: Any, **kwargs: Any) -> None:
            if path.name == "payload.txt":
                raise OSError(errno.EACCES, "synthetic unlink failure")
            real_unlink(path, *args, **kwargs)

        with mock.patch.object(Path, "unlink", fail_payload):
            code = self.complete(run, work)
        self.assertIsNotNone(run.folder)
        folder = run.folder or self.runs
        self.assertEqual(1, code)
        self.assertFalse((folder / "record.json").exists())
        self.assertTrue(payloads[0].is_file())
        shown = self.errors.getvalue() + self.output.getvalue()
        self.assertIn(data_cache.LEFT_BEHIND, shown)
        self.assertIn(base.named(RUN_HEX, folder), shown)
        self.assertNotIn(str(self.runs), shown)
        self.assertNotIn(MARKER, shown)

    @unittest.skipIf(os.geteuid() == 0, "root ignores chmod 0")
    def test_a_folder_that_cannot_be_looked_up_fails_the_withheld_save_closed(self) -> None:
        record = self.plain()
        found: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            locked = folder / "locked"
            data_cache.make_folder(locked)
            run_save.write_text(locked / "payload.txt", f"secret {MARKER}")
            locked.chmod(0o000)
            self.addCleanup(unlock, locked)
            found.append(locked)
            return run_save.save_run(record, [], {}, folder=folder, runs=self.runs, scan=lambda _: 1, echo=False)

        code = data_cache.started(body, self.runs)
        locked = found[0]
        locked.chmod(0o700)
        self.assertEqual(1, code)
        self.assertFalse((locked.parent / "record.json").exists())
        self.assertTrue((locked / "payload.txt").is_file())
        self.assertIn(data_cache.LEFT_BEHIND, self.errors.getvalue())
        self.assertNotIn(MARKER, self.errors.getvalue())

    def test_a_payload_written_through_a_link_to_the_runs_folder_is_removed(self) -> None:
        alias = self.root / "runs_alias"
        alias.symlink_to(self.runs)
        record = self.plain()
        survivor: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, alias, placement=placement)
            data_cache.write_text(alias / folder.name / "payload.txt", f"secret {MARKER}")
            survivor.append(folder / "payload.txt")
            return run_save.save_run(record, [], {}, folder=folder, runs=alias, scan=lambda _: 1, echo=False)

        code = data_cache.started(body, alias)
        self.assertEqual(1, code)
        self.assertFalse(survivor[0].exists())
        self.assertTrue((survivor[0].parent / "record.json").is_file())

    def test_an_entry_holds_the_resolved_form_of_its_path(self) -> None:
        alias = self.root / "runs_alias"
        alias.symlink_to(self.runs)
        paths: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(self.plain(), alias, placement=placement)
            data_cache.write_new(alias / folder.name / "log.txt", "a synthetic line\n")
            paths.extend(each.path for each in data_cache.CREATED)
            return 0

        self.assertEqual(0, data_cache.started(body, alias))
        self.assertTrue(paths)
        self.assertEqual([], [each for each in paths if each != each.resolve()])

    def test_remove_created_gives_the_entries_that_it_could_not_remove(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement)
            payload = folder / "payload.txt"
            data_cache.write_new(payload, "a synthetic line\n")
            real_unlink = Path.unlink

            def fail(path: Path, *args: Any, **kwargs: Any) -> None:
                if path.name == "payload.txt":
                    raise OSError(errno.EACCES, "synthetic unlink failure")
                real_unlink(path, *args, **kwargs)

            with mock.patch.object(Path, "unlink", fail):
                left = data_cache.remove_created(folder)
            self.assertIn(payload.resolve(), [Path(each).resolve() for each in left])
            self.assertTrue(payload.is_file())
            self.assertEqual([], data_cache.remove_created(folder))
            self.assertFalse(folder.exists())
            return 0

        self.assertEqual(0, self.inside(body))

    @unittest.skipIf(os.geteuid() == 0, "root ignores chmod 0")
    def test_a_look_up_that_fails_is_a_failure_and_never_not_owned(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement)
            locked = folder / "locked"
            data_cache.make_folder(locked)
            data_cache.write_new(locked / "payload.txt", "a synthetic line\n")
            locked.chmod(0o000)
            self.addCleanup(unlock, locked)
            left = data_cache.remove_created(folder)
            locked.chmod(0o700)
            self.assertTrue(left)
            self.assertTrue((locked / "payload.txt").is_file())
            return 0

        self.assertEqual(0, self.inside(body))

    def test_a_folder_that_the_run_made_is_removed_whole_with_what_a_program_wrote_in_it(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement) / "tool_output"
            data_cache.make_folder(folder)
            (folder / "deep" / "deeper").mkdir(parents=True)
            (folder / "deep" / "deeper" / "payload.txt").write_text(f"secret {MARKER}")
            (folder / "top.txt").write_text("written by a program that the run started")
            self.assertEqual([], data_cache.remove_created(folder))
            self.assertFalse(folder.exists())
            return 0

        self.assertEqual(0, self.inside(body))

    def test_a_link_inside_a_folder_that_the_run_made_stays_and_fails_the_removal(self) -> None:
        outside = self.root / "outside.txt"
        outside.write_text("synthetic data of another place")

        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement) / "tool_output"
            data_cache.make_folder(folder)
            (folder / "payload.txt").write_text("written by a program that the run started")
            (folder / "link.txt").symlink_to(outside)
            left = data_cache.remove_created(folder)
            self.assertEqual(["link.txt", "tool_output"], sorted(Path(each).name for each in left))
            self.assertTrue((folder / "link.txt").is_symlink())
            self.assertFalse((folder / "payload.txt").exists())
            return 0

        self.assertEqual(0, self.inside(body))
        self.assertEqual("synthetic data of another place", outside.read_text())

    def test_a_withheld_save_writes_no_record_when_a_link_stays_in_a_folder_of_the_run(self) -> None:
        record = self.plain()
        outside = self.root / "outside.txt"
        outside.write_text("synthetic data of another place")
        folders: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            tool = folder / "tool_output"
            data_cache.make_folder(tool)
            run_save.write_text(tool / "payload.txt", f"secret {MARKER}")
            (tool / "link.txt").symlink_to(outside)
            folders.append(folder)
            return run_save.save_run(record, [], {}, folder=folder, runs=self.runs, scan=lambda _: 1, echo=False)

        self.assertEqual(1, data_cache.started(body, self.runs))
        self.assertFalse((folders[0] / "record.json").exists())
        self.assertIn(data_cache.LEFT_BEHIND, self.errors.getvalue())
        self.assertEqual("synthetic data of another place", outside.read_text())

    def test_a_folder_that_the_runner_gave_keeps_what_the_run_did_not_make(self) -> None:
        given = self.runs / "supplied"
        given.mkdir()
        (given / "inventory.txt").write_text("previous synthetic evidence")
        (given / "earlier").mkdir()
        (given / "earlier" / "kept.txt").write_text("previous synthetic evidence")
        self.assertEqual(1, self.withheld(given))
        self.assertEqual("previous synthetic evidence", (given / "inventory.txt").read_text())
        self.assertEqual("previous synthetic evidence", (given / "earlier" / "kept.txt").read_text())

    def test_the_remove_run_of_a_saved_folder_names_a_folder_that_it_could_not_remove(self) -> None:
        record = self.plain()
        folders: list[Path] = []
        real_unlink = Path.unlink

        def fail(path: Path, *args: Any, **kwargs: Any) -> None:
            if path.name == "payload.txt":
                raise OSError(errno.EACCES, "synthetic unlink failure")
            real_unlink(path, *args, **kwargs)

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            folders.append(folder)
            run_save.write_text(folder / "payload.txt", f"secret {MARKER}")
            with mock.patch.object(Path, "unlink", fail):
                return run_save.remove_run(folder, record, "a synthetic reason")

        self.assertEqual(1, data_cache.started(body, self.runs))
        self.assertTrue((folders[0] / "payload.txt").is_file())
        self.assertIn("cannot be removed", self.errors.getvalue())
        self.assertNotIn("so there is no record", self.errors.getvalue())


class CopyTree(Scoped):
    def source(self) -> Path:
        source = self.root / "source"
        (source / "sub" / "deeper").mkdir(parents=True)
        (source / "sub" / "f.txt").write_text("new")
        (source / "sub" / "deeper" / "g.txt").write_text("new")
        return source

    def test_copy_tree_journals_each_folder_that_it_makes_and_a_withheld_save_removes_the_copy(self) -> None:
        source, record = self.source(), self.plain()
        copies: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            destination = folder / "dst"
            data_cache.copy_tree(source, destination)
            copies.append(destination)
            journaled = {each.path for each in data_cache.CREATED if each.folder}
            self.assertLessEqual({destination.resolve(), (destination / "sub").resolve(), (destination / "sub" / "deeper").resolve()}, journaled)
            return run_save.save_run(record, [], {}, folder=folder, runs=self.runs, scan=lambda _: 1, echo=False)

        self.assertEqual(1, data_cache.started(body, self.runs))
        self.assertFalse(copies[0].exists())

    def test_copy_tree_into_a_destination_that_holds_a_foreign_file_is_refused(self) -> None:
        source = self.source()
        foreign = self.runs / "earlier" / "sub" / "f.txt"
        foreign.parent.mkdir(parents=True)
        foreign.write_text("earlier foreign file")

        def body(_: data_cache.Placement) -> int:
            with self.assertRaises(data_cache.DataCacheError) as caught:
                data_cache.copy_tree(source, self.runs / "earlier", dirs_exist_ok=True)
            self.assertEqual(data_cache.PRESENT, caught.exception.reason)
            return 0

        self.assertEqual(0, self.inside(body))
        self.assertEqual("earlier foreign file", foreign.read_text())
        self.assertEqual([], list((self.runs / "earlier").rglob("g.txt")))

    def test_copy_tree_into_a_destination_that_this_run_made_is_taken(self) -> None:
        source = self.source()

        def body(placement: data_cache.Placement) -> int:
            destination = self.folder_of(placement) / "dst"
            data_cache.make_folder(destination)
            (destination / "sub").mkdir()
            (destination / "sub" / "f.txt").write_text("written by a program that the run started")
            data_cache.copy_tree(source, destination, dirs_exist_ok=True)
            self.assertEqual("new", (destination / "sub" / "f.txt").read_text())
            self.assertEqual([], data_cache.remove_created(destination))
            self.assertFalse(destination.exists())
            return 0

        self.assertEqual(0, self.inside(body))

    def test_copy_tree_makes_and_journals_the_missing_folders_above_a_new_destination(self) -> None:
        source = self.source()

        def body(placement: data_cache.Placement) -> int:
            parent = self.folder_of(placement)
            data_cache.copy_tree(source, parent / "platform" / "compose")
            made = {each.path for each in data_cache.CREATED if each.folder}
            self.assertIn((parent / "platform").resolve(), made)
            self.assertEqual([], data_cache.remove_created(parent / "platform"))
            self.assertFalse((parent / "platform").exists())
            return 0

        self.assertEqual(0, self.inside(body))

    def test_copy_tree_of_a_new_destination_under_a_folder_of_the_run_is_taken(self) -> None:
        source = self.source()

        def body(placement: data_cache.Placement) -> int:
            parent = self.folder_of(placement)
            data_cache.copy_tree(source, parent / "dst")
            self.assertEqual("new", (parent / "dst" / "sub" / "deeper" / "g.txt").read_text())
            return 0

        self.assertEqual(0, self.inside(body))


class Standalone(Scoped):
    """A save that no started run holds (``save_run`` called by itself) ends with nothing of it left in the process-wide admissions or journal."""

    def test_a_save_outside_any_started_run_leaves_no_admission_and_no_journal_entry(self) -> None:
        for label, scan in (("saved", None), ("withheld", lambda _: 1)):
            with self.subTest(save=label):
                before = dict(data_cache.ADMITTED)
                code = run_save.save_run(self.plain(), ["a synthetic line"], {}, runs=self.runs, scan=scan, echo=False)
                self.assertEqual(0 if scan is None else 1, code)
                self.assertEqual([], data_cache.CREATED)
                self.assertEqual(before, data_cache.ADMITTED)

    def test_a_standalone_save_whose_printed_verdict_the_scan_refuses_removes_its_own_files_first(self) -> None:
        # The scan passes every saved text and refuses only the printed verdict line: the save is then withheld after its files were written.
        code = run_save.save_run(
            self.plain(), ["a synthetic line"], {}, runs=self.runs, scan=lambda texts: int(any("record in" in text for text in texts)), echo=True
        )
        self.assertEqual(1, code)
        (folder,) = [each for each in self.runs.iterdir() if each.is_dir()]
        self.assertEqual(sorted([run_save.LABEL, run_save.RECORD]), sorted(each.name for each in folder.iterdir()))
        self.assertEqual(run_save.WITHHELD, json.loads((folder / "record.json").read_text())["rerun"])
        self.assertEqual([], data_cache.CREATED)

    def test_a_later_save_meets_the_folder_of_a_standalone_save_as_foreign(self) -> None:
        run_save.save_run(self.plain(), ["a synthetic line"], {}, runs=self.runs, echo=False)
        (folder,) = [each for each in self.runs.iterdir() if each.is_dir()]
        self.assertTrue(data_cache.foreign(folder / "record.json"))


class MakeFolderParents(Scoped):
    """``make_folder`` with ``parents`` takes a folder that is there as it is, and refuses a link or another kind of name at the path."""

    def test_a_link_or_a_file_at_the_path_is_refused(self) -> None:
        outside = self.root / "outside"
        outside.mkdir()

        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement)
            plants: dict[str, Callable[[Path], object]] = {
                "a link to a folder": lambda path: path.symlink_to(outside, target_is_directory=True),
                "a dangling link": lambda path: path.symlink_to(self.root / "missing"),
                "a file": lambda path: path.write_text("a synthetic file"),
            }
            for label, plant in plants.items():
                with self.subTest(path=label):
                    path = folder / label.replace(" ", "_")
                    plant(path)
                    journal = list(data_cache.CREATED)
                    with self.assertRaises((data_cache.DataCacheError, FileExistsError)):
                        data_cache.make_folder(path, parents=True)
                    self.assertEqual(journal, data_cache.CREATED)
            self.assertEqual([], list(outside.iterdir()))
            return 0

        self.assertEqual(0, self.inside(body))

    def test_a_folder_at_the_path_is_taken_and_not_journaled(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement)
            there = folder / "there"
            there.mkdir()
            journal = list(data_cache.CREATED)
            data_cache.make_folder(there, parents=True)
            self.assertEqual(journal, data_cache.CREATED)
            data_cache.make_folder(folder / "new" / "deeper", parents=True)
            self.assertTrue(data_cache.owns(folder / "new") and data_cache.owns(folder / "new" / "deeper"))
            return 0

        self.assertEqual(0, self.inside(body))


@unittest.skipIf(os.geteuid() == 0, "root ignores chmod 0")
class UnreadableEmpty(Scoped):
    """An empty folder that cannot be listed, and that its removal took away, is no failure of the removal."""

    def test_an_unreadable_empty_folder_that_the_run_made_is_removed_and_not_reported(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement) / "tool_output"
            data_cache.make_folder(folder)
            folder.chmod(0o000)
            self.addCleanup(unlock, folder)
            self.assertEqual([], data_cache.remove_created(folder))
            self.assertFalse(folder.exists())
            return 0

        self.assertEqual(0, self.inside(body))

    def test_an_unreadable_empty_folder_inside_a_folder_that_the_run_made_is_removed_and_not_reported(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement) / "tool_output"
            data_cache.make_folder(folder)
            inner = folder / "deep" / "locked"
            inner.mkdir(parents=True)
            inner.chmod(0o000)
            self.addCleanup(unlock, inner)
            self.assertEqual([], data_cache.remove_created(folder))
            self.assertFalse(folder.exists())
            return 0

        self.assertEqual(0, self.inside(body))

    def test_an_unreadable_folder_that_is_not_empty_still_fails(self) -> None:
        def body(placement: data_cache.Placement) -> int:
            folder = self.folder_of(placement) / "tool_output"
            data_cache.make_folder(folder)
            inner = folder / "locked"
            inner.mkdir()
            (inner / "payload.txt").write_text("written by a program that the run started")
            inner.chmod(0o000)
            self.addCleanup(unlock, inner)
            left = data_cache.remove_created(folder)
            inner.chmod(0o700)
            self.assertEqual(["locked", "tool_output"], sorted(Path(each).name for each in left))
            self.assertTrue((inner / "payload.txt").is_file())
            return 0

        self.assertEqual(0, self.inside(body))


class TemporaryRoot(unittest.TestCase):
    def test_the_refused_places_hold_the_temporary_root(self) -> None:
        with tempfile.TemporaryDirectory(prefix="synthetic_scope_") as made:
            temporary = Path(made).resolve() / "synthetic_temporary"
            with mock.patch.object(tempfile, "tempdir", str(temporary)):
                self.assertIn(temporary, data_cache.refused_roots())
                with self.assertRaises(data_cache.DataCacheError):
                    data_cache.configured_folder({data_cache.ENVIRONMENT_VARIABLE: str(temporary / "vitaldb")}, Path(made))


if __name__ == "__main__":
    unittest.main()
