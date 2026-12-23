"""A runner writes its files through the save layer, so the creation journal holds each one and a withheld save removes it (rule D-N4).

Every file, folder and value below is synthetic.

Failure modes covered here (written before the code):

- A runner writes a file into its run, scratch or evidence folder with a plain call, so no journal holds it and a withheld save leaves it, with a held-out
  value.
- A runner's write replaces a file that the run did not make, follows a link at the name, or goes outside the folders that the placement admitted.
- A copy of a file or a tree reaches the run's folder with no journal entry, or replaces a file that the run did not make.
- A part file that replaces a state file is made without the journal, or replaces a file that the run did not make.
"""

from __future__ import annotations

import contextlib
import io
import os
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from unittest import mock

from tests.e2e import run_record
from tests.fast import data_cache, run_data, run_save

MARKER = "873951362"


class Layer(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="synthetic_layer_"))).resolve()
        self.checkout = self.root / "checkout"
        self.runs = self.checkout / "runs"
        self.temp = self.root / "temporary"
        self.runs.mkdir(parents=True)
        self.temp.mkdir()
        self.enterContext(mock.patch.object(tempfile, "tempdir", str(self.temp)))
        self.enterContext(mock.patch.object(data_cache, "ROOT", self.checkout))
        self.enterContext(mock.patch.object(data_cache, "TEMPORARY_ROOTS", ()))
        self.enterContext(mock.patch.object(run_save, "ROOT", self.checkout))
        self.enterContext(mock.patch.object(run_record, "ROOT", self.checkout))
        self.enterContext(mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(self.root / "cache")}))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.enterContext(contextlib.redirect_stderr(io.StringIO()))

    def in_a_run(self, body: Callable[[Path], object]) -> None:
        record = run_record.Record("synthetic review", "catalog_proof", "synthetic replay")
        run_data.admit_no_case_tables(record)

        def start(placement: data_cache.Placement) -> int:
            body(run_save.new_folder(record, self.runs, placement=placement))
            return 0

        self.assertEqual(0, data_cache.started(start, self.runs))

    def test_a_written_file_is_in_the_journal_and_a_removal_takes_it(self) -> None:
        def body(folder: Path) -> None:
            self.assertEqual(len("synthetic row"), data_cache.write_text(folder / "rows.txt", "synthetic row"))
            data_cache.write_bytes(folder / "rows.bin", b"\x00synthetic")
            self.assertTrue(data_cache.owns(folder / "rows.txt") and data_cache.owns(folder / "rows.bin"))
            self.assertEqual(["rows.bin", "rows.txt"], sorted(path.name for path in folder.iterdir()))
            self.assertEqual([], data_cache.remove_created(folder, keep={folder}))
            self.assertEqual([], list(folder.iterdir()))

        self.in_a_run(body)

    def test_a_file_that_the_run_made_is_written_again_in_place(self) -> None:
        def body(folder: Path) -> None:
            data_cache.write_text(folder / "rows.txt", "a longer synthetic row")
            before = (folder / "rows.txt").stat().st_ino
            data_cache.write_text(folder / "rows.txt", "short")
            self.assertEqual(("short", before), ((folder / "rows.txt").read_text(), (folder / "rows.txt").stat().st_ino))
            self.assertTrue(data_cache.owns(folder / "rows.txt"))

        self.in_a_run(body)

    def test_a_file_that_a_command_wrote_in_a_folder_of_the_run_is_written_again_and_removed_with_it(self) -> None:
        def body(folder: Path) -> None:
            (folder / "made_by_a_command.txt").write_text("synthetic command output")
            data_cache.write_text(folder / "made_by_a_command.txt", "synthetic edit")
            self.assertEqual(("synthetic edit", True), ((folder / "made_by_a_command.txt").read_text(), data_cache.owns(folder / "made_by_a_command.txt")))
            self.assertEqual([], data_cache.remove_created(folder, keep={folder}))
            self.assertFalse((folder / "made_by_a_command.txt").exists())

        self.in_a_run(body)

    def test_a_file_in_a_folder_that_the_run_did_not_make_is_refused_and_never_journaled(self) -> None:
        earlier = self.runs / "earlier_runs_folder"
        earlier.mkdir()
        (earlier / "made_by_an_earlier_run.txt").write_text("synthetic earlier output")

        def body(_: Path) -> None:
            with self.assertRaises(data_cache.DataCacheError) as caught:
                data_cache.write_text(earlier / "made_by_an_earlier_run.txt", "synthetic replacement")
            self.assertEqual(data_cache.PRESENT, caught.exception.reason)
            self.assertFalse(data_cache.owns(earlier / "made_by_an_earlier_run.txt"))

        self.in_a_run(body)
        self.assertEqual("synthetic earlier output", (earlier / "made_by_an_earlier_run.txt").read_text())

    def test_a_link_at_the_name_is_never_followed(self) -> None:
        def body(folder: Path) -> None:
            elsewhere = self.temp / "elsewhere.txt"
            elsewhere.write_text("earlier synthetic data")
            (folder / "link.txt").symlink_to(elsewhere)
            with self.assertRaises(data_cache.DataCacheError):
                data_cache.write_text(folder / "link.txt", "synthetic replacement")
            self.assertEqual("earlier synthetic data", elsewhere.read_text())

        self.in_a_run(body)

    def test_a_place_that_no_placement_admits_is_refused(self) -> None:
        def body(_: Path) -> None:
            outside = self.root / "outside"
            outside.mkdir()
            with self.assertRaises(data_cache.DataCacheError):
                data_cache.write_text(outside / "rows.txt", "synthetic row")
            self.assertEqual([], list(outside.iterdir()))

        self.in_a_run(body)

    def test_a_file_object_makes_a_new_file_or_writes_the_runs_own_again_and_appending_is_not_offered(self) -> None:
        def body(folder: Path) -> None:
            with data_cache.open_file(folder / "rows.csv", "x", newline="") as handle:
                handle.write("a,b\r\n")
            with data_cache.open_file(folder / "rows.bin", "xb") as handle:
                handle.write(b"\x00")
            with self.assertRaises(FileExistsError), data_cache.open_file(folder / "rows.csv", "x"):
                pass
            with data_cache.open_file(folder / "rows.csv", "w") as handle:
                handle.write("c\n")
            self.assertEqual(
                ("c\n", b"\x00", True), ((folder / "rows.csv").read_text(), (folder / "rows.bin").read_bytes(), data_cache.owns(folder / "rows.csv"))
            )
            with self.assertRaises(ValueError):
                data_cache.open_file(folder / "rows.csv", "a")

        self.in_a_run(body)

    def test_a_copy_of_a_file_and_of_a_tree_is_journaled_and_never_replaces_a_file_that_the_run_did_not_make(self) -> None:
        source = self.root / "source"
        (source / "inner").mkdir(parents=True)
        (source / "a.txt").write_text("synthetic a")
        (source / "inner" / "b.txt").write_text("synthetic b")
        (source / "run.sh").write_text("#!/bin/sh\n")
        (source / "run.sh").chmod(0o755)

        def body(folder: Path) -> None:
            data_cache.copy_file(source / "a.txt", folder / "a_copy.txt")
            data_cache.copy_file(str(source / "run.sh"), str(folder / "run.sh"), metadata="mode")
            data_cache.copy_tree(source, folder / "tree")
            made = [folder / "a_copy.txt", folder / "run.sh", folder / "tree" / "a.txt", folder / "tree" / "inner" / "b.txt", folder / "tree" / "run.sh"]
            self.assertEqual([True] * 5, [data_cache.owns(path) for path in made])
            self.assertEqual(0o755, (folder / "run.sh").stat().st_mode & 0o777)
            foreign = self.runs / "earlier_runs_folder"
            foreign.mkdir()
            (foreign / "foreign.txt").write_text("earlier synthetic data")
            with self.assertRaises(data_cache.DataCacheError):
                data_cache.copy_file(source / "a.txt", foreign / "foreign.txt")
            self.assertEqual("earlier synthetic data", (foreign / "foreign.txt").read_text())
            self.assertEqual([], data_cache.remove_created(folder, keep={folder}))
            self.assertEqual([], sorted(path.name for path in folder.iterdir()))

        self.in_a_run(body)

    def test_a_part_file_replaces_the_runs_own_state_file_whole_and_never_one_that_the_run_did_not_make(self) -> None:
        def body(folder: Path) -> None:
            data_cache.write_text(folder / "state.json", "synthetic one")
            data_cache.write_text(folder / "state.json.part", "synthetic two")
            data_cache.replace_file(folder / "state.json.part", folder / "state.json")
            self.assertEqual(
                (["state.json"], "synthetic two", True),
                (sorted(path.name for path in folder.iterdir()), (folder / "state.json").read_text(), data_cache.owns(folder / "state.json")),
            )
            (folder / "other.json").write_text("earlier synthetic data")
            data_cache.write_text(folder / "other.json.part", "synthetic three")
            with self.assertRaises(data_cache.DataCacheError):
                data_cache.replace_file(folder / "other.json.part", folder / "other.json")
            self.assertEqual("earlier synthetic data", (folder / "other.json").read_text())

        self.in_a_run(body)

    def test_a_withheld_save_removes_the_payload_that_a_runner_wrote_through_the_layer(self) -> None:
        record = run_record.Record("synthetic review", "catalog_proof", "synthetic replay")
        run_data.admit_no_case_tables(record)
        record.expect("synthetic case", "control", "the synthetic condition holds", "held", True)
        made: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, self.runs, placement=placement)
            data_cache.make_folder(folder / "scratch")
            data_cache.write_text(folder / "scratch" / "rows.txt", f"row {MARKER}")
            data_cache.copy_file(folder / "scratch" / "rows.txt", folder / "copy.txt")
            made.extend((folder / "scratch" / "rows.txt", folder / "copy.txt"))
            return run_save.save_run(record, [], {}, folder=folder, runs=self.runs, scan=lambda _: 1, echo=False)

        self.assertEqual(1, data_cache.started(body, self.runs))
        self.assertEqual([False, False], [path.exists() for path in made])


if __name__ == "__main__":
    unittest.main()
