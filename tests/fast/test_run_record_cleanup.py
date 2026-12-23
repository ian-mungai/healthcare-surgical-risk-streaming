"""A clean-up step that fails, times out or is interrupted fails the record and never stops the steps after it.

Failure modes covered here:

- A step that times out (a network removal that takes more than its deadline) raises out of the clean-up: the steps after it never run, the scratch folder is
  left and the record's clean-up stays "pending".
- A step that returns False or raises is not named in the record, so the run reads as clean.
- The scratch folder is removed only when every step before it worked, and its removal is not verified.
- An interrupt in a step skips the scratch removal.
- The scratch removal takes a folder that the run did not prove it made (card "deletions without a creation proof"): only a folder that the run journaled
  when it made it, with that identity, is removed, and any other is left and fails the record.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from tests.e2e.run_record import Observation, Record, clean_up, cleanup_step
from tests.fast import data_cache


def record() -> Record:
    """A record of a run that has made one passing observation: a cleanup of a run that saw nothing adds a failing one first."""
    run = Record(feature="x", slug="x", rerun="x")
    run.expect("the run saw its resources", "run", "it did", "it did", True)
    return run


def added(run: Record) -> list[Observation]:
    """The observations that came after the fixture's own."""
    return run.observations[1:]


def scratch_folder(*, journaled: bool = True) -> Path:
    """A scratch folder with a folder inside, journaled when it is made as a runner's scratch folder is (``run_save.scratch_folder``), unless told not."""
    folder = Path(tempfile.mkdtemp(prefix="cleanup_steps_"))
    if journaled:
        data_cache.journal_folder(folder)
    (folder / "inner").mkdir()
    return folder


def timeout() -> bool:
    raise subprocess.TimeoutExpired("docker", 60)


class OneStep(unittest.TestCase):
    def test_a_step_that_works_passes(self) -> None:
        run = record()
        self.assertTrue(cleanup_step(run, "network removed", "Docker removes the network", "removed", lambda: True))
        self.assertEqual([(item.case, item.passed, item.observed) for item in added(run)], [("network removed", True, "removed: True")])

    def test_a_step_that_returns_false_fails_and_names_itself(self) -> None:
        run = record()
        self.assertFalse(cleanup_step(run, "network removed", "Docker removes the network", "removed", lambda: False))
        self.assertEqual([(item.case, item.passed) for item in added(run)], [("network removed", False)])

    def test_a_step_that_times_out_fails_and_names_the_error(self) -> None:
        run = record()
        self.assertFalse(cleanup_step(run, "network removed", "Docker removes the network", "removed", timeout))
        self.assertEqual([(item.case, item.passed) for item in added(run)], [("network removed", False)])
        self.assertIn("TimeoutExpired", added(run)[0].observed)

    def test_an_interrupt_is_not_swallowed(self) -> None:
        def interrupted() -> bool:
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            cleanup_step(record(), "x", "x", "done", interrupted)


class AllSteps(unittest.TestCase):
    def test_every_step_works_and_the_record_says_clean(self) -> None:
        run, folder = record(), scratch_folder()
        text = clean_up(run, [("project removed", "no resource left", "none left", lambda: True)], folder)
        self.assertEqual(run.cleanup, text)
        self.assertNotIn("failed", text)
        self.assertNotEqual(run.cleanup, "pending")
        self.assertFalse(folder.exists())
        self.assertEqual([item.case for item in added(run)], ["project removed", "scratch folder removed"])
        run.settle()
        self.assertEqual(run.outcome, "pass")

    def test_a_timed_out_step_fails_the_record_and_the_steps_after_it_still_run(self) -> None:
        run, folder = record(), scratch_folder()
        ran: list[str] = []

        def later() -> bool:
            ran.append("later")
            return True

        steps = [
            ("network removed", "Docker removes the network", "removed", timeout),
            ("later step", "it still runs", "done", later),
        ]
        text = clean_up(run, steps, folder)
        self.assertEqual(ran, ["later"])
        self.assertFalse(folder.exists())
        self.assertTrue(text.startswith("cleanup failed (network removed)"), text)
        self.assertEqual(run.cleanup, text)
        self.assertEqual(
            [(item.case, item.passed) for item in added(run)], [("network removed", False), ("later step", True), ("scratch folder removed", True)]
        )
        run.settle()
        self.assertEqual(run.outcome, "fail")

    def test_a_step_that_returns_false_fails_the_record(self) -> None:
        run, folder = record(), scratch_folder()
        text = clean_up(run, [("project removed", "no resource left", "none left", lambda: False)], folder)
        self.assertIn("cleanup failed (project removed)", text)
        run.settle()
        self.assertEqual(run.outcome, "fail")

    def test_a_scratch_folder_that_is_left_fails_the_record_and_names_the_step(self) -> None:
        run, folder = record(), scratch_folder()
        with mock.patch.object(data_cache, "remove_created", return_value=[folder]):
            text = clean_up(run, [], folder)
        self.assertIn("cleanup failed (scratch folder removed)", text)
        self.assertEqual([(item.case, item.passed) for item in added(run)], [("scratch folder removed", False)])
        shutil.rmtree(folder)

    def test_a_scratch_folder_with_links_goes_whole_and_what_a_link_names_stays(self) -> None:
        """A program of the run makes links in the run's scratch folder (a provider link of Terraform, a tool folder of a copied tree). The links go with the
        folder and nothing goes through them."""
        run, folder = record(), scratch_folder()
        outside = Path(tempfile.mkdtemp(prefix="cleanup_outside_"))
        self.addCleanup(shutil.rmtree, outside)
        (outside / "kept.txt").write_text("a file that a link names")
        (folder / "inner" / "to_folder").symlink_to(outside, target_is_directory=True)
        (folder / "to_file").symlink_to(outside / "kept.txt")
        (folder / "to_nothing").symlink_to(outside / "missing")
        clean_up(run, [], folder)
        self.assertEqual([("scratch folder removed", True)], [(item.case, item.passed) for item in added(run)])
        self.assertFalse(os.path.lexists(folder))
        self.assertEqual("a file that a link names", (outside / "kept.txt").read_text())

    def test_a_scratch_folder_that_the_run_did_not_prove_it_made_is_left_and_fails_the_record(self) -> None:
        for folder in (scratch_folder(journaled=False), self.swapped(scratch_folder())):
            with self.subTest(journaled=folder.name):
                run = record()
                text = clean_up(run, [], folder)
                self.assertTrue((folder / "inner").is_dir())
                self.assertIn("cleanup failed (scratch folder removed)", text)
                shutil.rmtree(folder)

    def swapped(self, folder: Path) -> Path:
        """The same name with another folder in it: the one that the run made is gone. The other folder is made first, so it cannot get the freed inode number
        and birth time of the run's folder."""
        other = folder.with_name(f"{folder.name}_other")
        (other / "inner").mkdir(parents=True)
        shutil.rmtree(folder)
        other.replace(folder)
        return folder

    def test_an_interrupt_in_a_step_still_removes_the_scratch_folder_and_sets_the_record(self) -> None:
        run, folder = record(), scratch_folder()

        def interrupted() -> bool:
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            clean_up(run, [("network removed", "x", "removed", interrupted)], folder)
        self.assertFalse(folder.exists())
        self.assertNotEqual(run.cleanup, "pending")
        self.assertIn("scratch folder removed", [item.case for item in added(run)])

    def test_a_run_with_no_scratch_folder_has_no_scratch_step(self) -> None:
        run = record()
        clean_up(run, [("references deleted", "all deleted", "deleted", lambda: True)])
        self.assertEqual([item.case for item in added(run)], ["references deleted"])


if __name__ == "__main__":
    unittest.main()
