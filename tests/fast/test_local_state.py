"""The project's own rules for Terraform's local state file: where it lives, the seal that makes a stale or missing file refuse, the lock and the backups.

Every case runs the real functions on real files in a folder of its own. The lock cases use real ``flock`` on two open files, which conflict inside one process.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import stat
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from scripts import results
from scripts.infra import local_state
from scripts.infra.local_state import LocalStateError, StateLock

LINEAGE = "11111111-2222-3333-4444-555555555555"


def state_text(serial: int, lineage: str = LINEAGE, resources: int = 2) -> str:
    return json.dumps(
        {"version": 4, "serial": serial, "lineage": lineage, "resources": [{"type": "aws_instance", "name": f"r{index}"} for index in range(resources)]}
    )


class StateFolderCase(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.folder = Path(self.directory.name) / "dev"

    def write_state(self, serial: int, **keywords: object) -> Path:
        self.folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = self.folder / local_state.STATE_NAME
        path.write_text(state_text(serial, **keywords))  # type: ignore[arg-type]
        return path


class StateFolderTest(StateFolderCase):
    def test_the_folder_is_made_private_and_a_second_call_changes_nothing(self) -> None:
        local_state.ensure_folder(self.folder)
        self.assertEqual(0o700, stat.S_IMODE(self.folder.stat().st_mode))
        local_state.ensure_folder(self.folder)
        self.assertEqual(0o700, stat.S_IMODE(self.folder.stat().st_mode))

    def test_a_folder_that_is_a_link_is_refused(self) -> None:
        self.folder.parent.mkdir(parents=True, exist_ok=True)
        target = self.folder.parent / "elsewhere"
        target.mkdir()
        self.folder.symlink_to(target)
        with self.assertRaisesRegex(LocalStateError, "is a link"):
            local_state.ensure_folder(self.folder)

    def test_the_default_folder_is_outside_the_repository_and_names_the_environment(self) -> None:
        home = Path(self.directory.name)
        folder = local_state.state_folder("dev", home=home)
        self.assertEqual(home / ".local" / "state" / "healthcare-surgical-risk-streaming" / "terraform" / "dev", folder)
        self.assertFalse(folder.is_relative_to(Path(__file__).resolve().parents[2]))

    def test_an_environment_name_that_could_leave_the_folder_is_refused(self) -> None:
        for name in ("", "..", "a/b", "dev prod"):
            with self.subTest(name=name), self.assertRaisesRegex(LocalStateError, "environment name"):
                local_state.state_folder(name, home=Path(self.directory.name))


class SealTest(StateFolderCase):
    def test_a_first_run_with_no_state_and_no_seal_is_refused_until_the_first_use_is_approved(self) -> None:
        self.assertRegex(local_state.state_problem(self.folder) or "", "no state file and no seal")
        local_state.approve_new_state(self.folder)
        self.assertIsNone(local_state.state_problem(self.folder))
        self.assertEqual(0o600, stat.S_IMODE((self.folder / local_state.NEW_STATE_MARKER).stat().st_mode))

    def test_the_approval_is_refused_when_a_state_file_a_seal_a_backup_or_a_recovery_file_exists(self) -> None:
        self.write_state(3)
        with self.assertRaisesRegex(LocalStateError, "already exists"):
            local_state.approve_new_state(self.folder)
        local_state.seal(self.folder)
        local_state.back_up(self.folder)
        (self.folder / local_state.STATE_NAME).unlink()
        with self.assertRaisesRegex(LocalStateError, "already exists"):
            local_state.approve_new_state(self.folder)
        (self.folder / local_state.SEAL_NAME).unlink()
        with self.assertRaisesRegex(LocalStateError, "already exists"):
            local_state.approve_new_state(self.folder)

    def test_the_first_sealed_state_consumes_the_approval_and_a_second_approval_is_then_refused(self) -> None:
        local_state.approve_new_state(self.folder)
        self.write_state(1)
        local_state.seal(self.folder)
        self.assertFalse((self.folder / local_state.NEW_STATE_MARKER).exists())
        with self.assertRaisesRegex(LocalStateError, "already exists"):
            local_state.approve_new_state(self.folder)

    def test_backups_alone_with_an_approval_in_the_folder_are_refused_as_a_lost_state(self) -> None:
        self.write_state(1)
        local_state.back_up(self.folder)
        (self.folder / local_state.STATE_NAME).unlink()
        (self.folder / local_state.NEW_STATE_MARKER).write_text("approved")
        self.assertRegex(local_state.state_problem(self.folder) or "", "backups")

    def test_a_missing_state_file_with_a_seal_is_refused_and_names_the_backups(self) -> None:
        self.write_state(3)
        local_state.seal(self.folder)
        (self.folder / local_state.STATE_NAME).unlink()
        problem = local_state.state_problem(self.folder) or ""
        self.assertRegex(problem, "state file is missing")
        self.assertIn("backups", problem)

    def test_a_state_file_with_no_seal_is_refused_until_it_is_adopted(self) -> None:
        self.write_state(3)
        self.assertRegex(local_state.state_problem(self.folder) or "", "no seal")

    def test_a_sealed_state_file_that_has_not_changed_passes_and_the_seal_records_its_numbers(self) -> None:
        path = self.write_state(7)
        local_state.seal(self.folder)
        self.assertIsNone(local_state.state_problem(self.folder))
        record = json.loads((self.folder / local_state.SEAL_NAME).read_text())
        self.assertEqual({"sha256", "serial", "lineage", "resources"}, set(record) - {"sealed_at"})
        self.assertEqual((7, LINEAGE, 2), (record["serial"], record["lineage"], record["resources"]))
        self.assertEqual(local_state.identity(path).sha256, record["sha256"])

    def test_an_older_serial_is_refused_as_a_stale_restore(self) -> None:
        self.write_state(7)
        local_state.seal(self.folder)
        self.write_state(6)
        self.assertRegex(local_state.state_problem(self.folder) or "", "older than the sealed state")

    def test_another_lineage_is_refused_even_with_a_higher_serial(self) -> None:
        self.write_state(7)
        local_state.seal(self.folder)
        self.write_state(9, lineage="99999999-2222-3333-4444-555555555555")
        self.assertRegex(local_state.state_problem(self.folder) or "", "another lineage")

    def test_the_same_serial_with_other_bytes_is_refused_as_a_hand_edit(self) -> None:
        self.write_state(7, resources=2)
        local_state.seal(self.folder)
        self.write_state(7, resources=3)
        self.assertRegex(local_state.state_problem(self.folder) or "", "changed with the same serial")

    def test_a_newer_serial_with_the_same_lineage_is_refused_until_the_owner_seals_it_again(self) -> None:
        self.write_state(7)
        local_state.seal(self.folder)
        self.write_state(8)
        self.assertRegex(local_state.state_problem(self.folder) or "", "newer than the sealed state")

    def test_a_state_file_that_is_not_state_is_refused_with_a_fixed_message_and_never_its_text(self) -> None:
        self.folder.mkdir(mode=0o700, parents=True)
        (self.folder / local_state.STATE_NAME).write_text("SECRET-TEXT {")
        with self.assertRaises(LocalStateError) as caught:
            local_state.seal(self.folder)
        self.assertNotIn("SECRET-TEXT", str(caught.exception))

    def test_sealing_makes_the_state_file_and_terraforms_own_copy_private_because_terraform_writes_them_readable_by_others(self) -> None:
        path = self.write_state(7)
        backup = self.folder / f"{local_state.STATE_NAME}.backup"
        backup.write_text("older state")
        for item in (path, backup):
            item.chmod(0o644)
        local_state.seal(self.folder)
        self.assertEqual([0o600, 0o600], [stat.S_IMODE(item.stat().st_mode) for item in (path, backup)])

    def test_sealing_again_with_the_same_state_changes_nothing(self) -> None:
        self.write_state(7)
        local_state.seal(self.folder)
        first = (self.folder / local_state.SEAL_NAME).read_bytes()
        local_state.seal(self.folder)
        self.assertEqual(first, (self.folder / local_state.SEAL_NAME).read_bytes())


class AdoptTest(StateFolderCase):
    def test_adopt_seals_a_migrated_state_when_the_owner_resource_count_matches(self) -> None:
        self.write_state(12, resources=5)
        local_state.adopt(self.folder, expected_resources=5)
        self.assertIsNone(local_state.state_problem(self.folder))

    def test_adopt_refuses_a_count_that_differs_and_writes_no_seal(self) -> None:
        self.write_state(12, resources=5)
        with self.assertRaisesRegex(
            LocalStateError, "^the state file does not hold the number of resources that --resources gives; nothing was (sealed|installed)$"
        ):
            local_state.adopt(self.folder, expected_resources=4)
        self.assertFalse((self.folder / local_state.SEAL_NAME).exists())

    def test_adopt_refuses_when_there_is_no_state_file(self) -> None:
        self.folder.mkdir(mode=0o700, parents=True)
        with self.assertRaisesRegex(LocalStateError, "state file is missing"):
            local_state.adopt(self.folder, expected_resources=0)

    def test_adopt_over_a_seal_of_another_lineage_is_refused(self) -> None:
        self.write_state(7)
        local_state.seal(self.folder)
        self.write_state(9, lineage="99999999-2222-3333-4444-555555555555")
        with self.assertRaisesRegex(LocalStateError, "another lineage"):
            local_state.adopt(self.folder, expected_resources=2)

    def test_adopt_over_an_older_serial_is_refused_so_a_stale_restore_cannot_be_adopted(self) -> None:
        self.write_state(7)
        local_state.seal(self.folder)
        self.write_state(6)
        with self.assertRaisesRegex(LocalStateError, "older than the sealed state"):
            local_state.adopt(self.folder, expected_resources=2)


class LockTest(StateFolderCase):
    def test_a_second_holder_waits_until_its_deadline_and_the_error_names_the_holder(self) -> None:
        local_state.ensure_folder(self.folder)
        with StateLock(self.folder, deadline_seconds=1, holder="first command"):
            with self.assertRaises(LocalStateError) as caught, StateLock(self.folder, deadline_seconds=0.2, holder="second command"):
                self.fail("the second holder must not get the lock")
            text = str(caught.exception)
            self.assertIn("0.2 seconds", text)
            self.assertIn("first command", text)
            self.assertIn(f"process {os.getpid()}", text)

    def test_a_lock_that_became_free_after_the_deadline_is_not_taken_and_the_command_refuses(self) -> None:
        local_state.ensure_folder(self.folder)
        clock = [0.0]
        holder = StateLock(self.folder, deadline_seconds=5, holder="first command").__enter__()

        def sleep(seconds: float) -> None:
            clock[0] = 100.0
            holder.__exit__(None, None, None)

        fake = SimpleNamespace(monotonic=lambda: clock[0], sleep=sleep)
        with (
            mock.patch.object(local_state, "time", fake),
            self.assertRaisesRegex(LocalStateError, "not free within 1 seconds"),
            StateLock(self.folder, deadline_seconds=1, holder="late command"),
        ):
            self.fail("the lock was taken after its deadline")

    def test_the_lock_is_free_again_after_its_holder_leaves_even_through_an_error(self) -> None:
        local_state.ensure_folder(self.folder)
        with self.assertRaisesRegex(RuntimeError, "boom"), StateLock(self.folder, deadline_seconds=1, holder="first"):
            raise RuntimeError("boom")
        with StateLock(self.folder, deadline_seconds=0.2, holder="second"):
            pass

    def test_the_lock_file_is_private_and_holds_no_state_value(self) -> None:
        local_state.ensure_folder(self.folder)
        with StateLock(self.folder, deadline_seconds=1, holder="first"):
            path = self.folder / local_state.LOCK_NAME
            self.assertEqual(0o600, stat.S_IMODE(path.stat().st_mode))
            self.assertEqual({"holder", "pid", "since"}, set(json.loads(path.read_text())))

    def test_a_wait_that_is_not_a_positive_number_is_refused(self) -> None:
        for value in (0, -1):
            with self.subTest(value=value), self.assertRaisesRegex(LocalStateError, "deadline"):
                StateLock(self.folder, deadline_seconds=value, holder="x")

    def test_a_command_that_ends_with_an_error_leaves_the_holder_named_in_the_lock_file(self) -> None:
        local_state.ensure_folder(self.folder)
        with contextlib.suppress(RuntimeError), StateLock(self.folder, deadline_seconds=1, holder="first command"):
            raise RuntimeError("a child may still hold the lock")
        self.assertIn("first command", (self.folder / local_state.LOCK_NAME).read_text())


class BackupTest(StateFolderCase):
    NOW = datetime(2026, 12, 1, 20, 30, 0, tzinfo=UTC)

    def test_a_backup_is_a_private_copy_named_by_serial_and_time(self) -> None:
        path = self.write_state(7)
        copy = local_state.back_up(self.folder, now=self.NOW)
        self.assertEqual("terraform.tfstate.000007.20261201T203000Z", copy.name)
        self.assertEqual(path.read_bytes(), copy.read_bytes())
        self.assertEqual(0o600, stat.S_IMODE(copy.stat().st_mode))
        self.assertEqual(0o700, stat.S_IMODE(copy.parent.stat().st_mode))

    def test_the_same_state_is_not_backed_up_twice(self) -> None:
        self.write_state(7)
        first = local_state.back_up(self.folder, now=self.NOW)
        second = local_state.back_up(self.folder, now=datetime(2026, 12, 1, 21, 0, 0, tzinfo=UTC))
        self.assertEqual(first, second)
        self.assertEqual(1, len(list((self.folder / local_state.BACKUP_FOLDER).iterdir())))

    def test_backups_are_pruned_by_the_number_of_the_serial_and_not_by_the_text_of_its_name(self) -> None:
        for serial in range(999_995, 1_000_026):
            self.write_state(serial)
            local_state.back_up(self.folder, now=self.NOW)
        serials = sorted(int(item.name.split(".")[2]) for item in (self.folder / local_state.BACKUP_FOLDER).iterdir())
        self.assertEqual(list(range(999_996, 1_000_026)), serials)

    def test_a_file_that_is_not_a_backup_neither_stops_the_backup_nor_is_removed(self) -> None:
        target = self.folder / local_state.BACKUP_FOLDER
        target.mkdir(mode=0o700, parents=True, exist_ok=True)
        (target / ".DS_Store").write_text("")
        (target / "terraform.tfstate.000001.part").write_text("")
        for serial in range(1, 33):
            self.write_state(serial)
            local_state.back_up(self.folder, now=self.NOW)
        self.assertTrue((target / ".DS_Store").exists())
        self.assertTrue((target / "terraform.tfstate.000001.part").exists())

    def test_only_the_newest_thirty_backups_are_kept(self) -> None:
        for serial in range(1, 36):
            self.write_state(serial)
            local_state.back_up(self.folder, now=self.NOW)
        names = sorted(item.name for item in (self.folder / local_state.BACKUP_FOLDER).iterdir())
        self.assertEqual(30, len(names))
        self.assertEqual("terraform.tfstate.000006.20261201T203000Z", names[0])
        self.assertEqual("terraform.tfstate.000035.20261201T203000Z", names[-1])

    def test_a_missing_state_file_has_no_backup_and_says_so(self) -> None:
        self.folder.mkdir(mode=0o700, parents=True)
        with self.assertRaisesRegex(LocalStateError, "state file is missing"):
            local_state.back_up(self.folder, now=self.NOW)


class ErroredStateTest(StateFolderCase):
    """When Terraform cannot write its state it leaves ``errored.tfstate`` in its working folder. That file holds newer state than the sealed file, so it is
    kept privately in the recovery folder and every command refuses until the owner has dealt with it."""

    def make_work_folder(self, text: str = '{"serial": 9}') -> Path:
        work = Path(self.directory.name) / "work"
        work.mkdir(exist_ok=True)
        (work / local_state.ERRORED_NAME).write_text(text)
        return work

    def test_the_errored_file_moves_to_a_private_recovery_folder_and_leaves_the_work_folder(self) -> None:
        work = self.make_work_folder('{"serial": 9, "marker": "newer"}')
        kept = local_state.keep_errored(work, self.folder)
        if kept is None:
            self.fail("the errored file was not kept")
        self.assertFalse((work / local_state.ERRORED_NAME).exists())
        self.assertEqual('{"serial": 9, "marker": "newer"}', kept.read_text())
        self.assertEqual(0o600, stat.S_IMODE(kept.stat().st_mode))
        self.assertEqual(0o700, stat.S_IMODE(kept.parent.stat().st_mode))
        self.assertEqual(local_state.RECOVERY_FOLDER, kept.parent.name)

    def test_a_work_folder_without_the_file_keeps_nothing(self) -> None:
        self.assertIsNone(local_state.keep_errored(Path(self.directory.name), self.folder))
        self.assertFalse((self.folder / local_state.RECOVERY_FOLDER).exists())

    def test_a_second_errored_file_never_replaces_the_first(self) -> None:
        first = local_state.keep_errored(self.make_work_folder("first"), self.folder, now=datetime(2026, 12, 1, 20, 0, 0, tzinfo=UTC))
        second = local_state.keep_errored(self.make_work_folder("second"), self.folder, now=datetime(2026, 12, 1, 20, 0, 0, tzinfo=UTC))
        if first is None or second is None:
            self.fail("an errored file was not kept")
        self.assertNotEqual(first, second)
        self.assertEqual(["first", "second"], sorted([first.read_text(), second.read_text()]))

    def test_a_kept_errored_file_makes_the_state_refuse_with_the_fixed_recovery_steps_even_when_the_seal_accepts_the_file(self) -> None:
        self.write_state(7)
        local_state.seal(self.folder)
        self.assertIsNone(local_state.state_problem(self.folder))
        local_state.keep_errored(self.make_work_folder(), self.folder)
        problem = local_state.state_problem(self.folder) or ""
        for step in ("recovery", "terraform state list", "make state-adopt", "no command deletes it"):
            self.assertIn(step, problem)
        self.assertEqual(problem, local_state.errored_problem(self.folder))

    def test_a_folder_with_no_errored_file_has_no_errored_problem(self) -> None:
        self.write_state(7)
        self.assertIsNone(local_state.errored_problem(self.folder))


class InstallTest(StateFolderCase):
    """The migration copies the pulled state into the environment's folder by code that never replaces what is there, so a newer destination state survives."""

    def source(self, serial: int = 12, resources: int = 5, lineage: str = LINEAGE) -> Path:
        path = Path(self.directory.name) / "migrated" / local_state.STATE_NAME
        path.parent.mkdir(exist_ok=True)
        path.write_text(state_text(serial, lineage=lineage, resources=resources))
        return path

    def test_install_puts_the_state_in_an_empty_folder_seals_it_and_keeps_one_backup(self) -> None:
        source = self.source()
        local_state.install(source, self.folder, expected_resources=5)
        self.assertEqual(source.read_bytes(), (self.folder / local_state.STATE_NAME).read_bytes())
        self.assertEqual(0o600, stat.S_IMODE((self.folder / local_state.STATE_NAME).stat().st_mode))
        self.assertIsNone(local_state.state_problem(self.folder))
        self.assertEqual(1, len(list((self.folder / local_state.BACKUP_FOLDER).iterdir())))

    def test_install_refuses_a_destination_that_holds_a_newer_state_and_leaves_its_bytes_alone(self) -> None:
        newer = self.write_state(40, resources=7)
        before = newer.read_bytes()
        with self.assertRaisesRegex(LocalStateError, "not empty"):
            local_state.install(self.source(serial=12), self.folder, expected_resources=5)
        self.assertEqual(before, newer.read_bytes())
        self.assertFalse((self.folder / local_state.SEAL_NAME).exists())

    def test_install_refuses_a_folder_that_holds_only_a_seal_a_backup_a_recovery_file_or_an_approval(self) -> None:
        for name in (local_state.SEAL_NAME, local_state.NEW_STATE_MARKER, f"{local_state.BACKUP_FOLDER}/x", f"{local_state.RECOVERY_FOLDER}/errored.x.tfstate"):
            with self.subTest(name):
                held = self.folder / name
                held.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                held.write_text("{}")
                with self.assertRaisesRegex(LocalStateError, "not empty"):
                    local_state.install(self.source(), self.folder, expected_resources=5)
                held.unlink()
                self.assertFalse((self.folder / local_state.STATE_NAME).exists())

    def test_install_with_another_resource_count_or_a_source_that_is_not_state_writes_nothing(self) -> None:
        with self.assertRaisesRegex(
            LocalStateError, "^the state file does not hold the number of resources that --resources gives; nothing was (sealed|installed)$"
        ):
            local_state.install(self.source(), self.folder, expected_resources=4)
        bad = Path(self.directory.name) / "bad.tfstate"
        bad.write_text("not state")
        with self.assertRaises(LocalStateError):
            local_state.install(bad, self.folder, expected_resources=0)
        self.assertEqual([], [item.name for item in self.folder.iterdir()] if self.folder.exists() else [])

    def test_install_twice_is_refused_the_second_time(self) -> None:
        local_state.install(self.source(), self.folder, expected_resources=5)
        with self.assertRaisesRegex(LocalStateError, "not empty"):
            local_state.install(self.source(serial=13), self.folder, expected_resources=5)
        self.assertEqual(12, local_state.identity(self.folder / local_state.STATE_NAME).serial)

    def test_the_install_command_reports_and_the_make_target_names_its_two_inputs(self) -> None:
        source = self.source()
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = local_state.command(["install", "--from", str(source), "--resources", "5"], self.folder)
        self.assertEqual((0, ""), (code, err.getvalue()))
        self.assertIn("installed", out.getvalue())
        text = (Path(__file__).resolve().parents[2] / "Makefile").read_text()
        recipe = text.split("\nstate-install:\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn("$(error", recipe)
        self.assertIn("state-install", text.split(".PHONY:", 1)[1].splitlines()[0])


class CommandTest(StateFolderCase):
    """The commands the owner runs: ``adopt`` seals a migrated or checked state file, ``status`` reports what the seal says and changes nothing."""

    def run_command(self, *arguments: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = local_state.command(list(arguments), self.folder)
        return code, out.getvalue(), err.getvalue()

    def test_adopt_with_the_right_resource_count_seals_the_state_and_says_so(self) -> None:
        self.write_state(12, resources=5)
        code, out, err = self.run_command("adopt", "--resources", "5")
        self.assertEqual((0, ""), (code, err))
        self.assertIn("sealed", out)
        self.assertIsNone(local_state.state_problem(self.folder))
        self.assertEqual(1, len(list((self.folder / local_state.BACKUP_FOLDER).iterdir())), "the adopted state is also the first backup")

    def test_adopt_with_another_count_exits_1_names_the_difference_and_writes_nothing(self) -> None:
        self.write_state(12, resources=5)
        code, out, err = self.run_command("adopt", "--resources", "4")
        self.assertEqual((1, ""), (code, out))
        self.assertEqual("the state file does not hold the number of resources that --resources gives; nothing was sealed\n", err)
        self.assertFalse((self.folder / local_state.SEAL_NAME).exists())
        self.assertFalse((self.folder / local_state.BACKUP_FOLDER).exists())

    def test_adopt_twice_changes_nothing_the_second_time(self) -> None:
        self.write_state(12, resources=5)
        self.run_command("adopt", "--resources", "5")
        seal = (self.folder / local_state.SEAL_NAME).read_bytes()
        self.assertEqual(0, self.run_command("adopt", "--resources", "5")[0])
        self.assertEqual(seal, (self.folder / local_state.SEAL_NAME).read_bytes())
        self.assertEqual(1, len(list((self.folder / local_state.BACKUP_FOLDER).iterdir())))

    def test_status_of_a_sealed_state_exits_0_and_changes_nothing(self) -> None:
        self.write_state(12, resources=5)
        local_state.seal(self.folder)
        before = sorted(item.name for item in self.folder.iterdir() if item.name != local_state.LOCK_NAME)
        code, out, _ = self.run_command("status")
        self.assertEqual(0, code)
        self.assertIn("serial 12", out)
        self.assertIn("5 resources", out)
        self.assertEqual(before, sorted(item.name for item in self.folder.iterdir() if item.name != local_state.LOCK_NAME))

    def test_status_waits_for_the_lock_and_names_its_holder_when_the_deadline_passes(self) -> None:
        self.write_state(12, resources=5)
        local_state.seal(self.folder)
        with (
            mock.patch.object(local_state, "LOCK_DEADLINE_SECONDS", 0.2),
            StateLock(self.folder, deadline_seconds=5, holder="the first command"),
        ):
            code, out, err = self.run_command("status")
        self.assertEqual((1, ""), (code, out))
        self.assertEqual(results.line("local_state_error"), err)

    def test_status_of_a_folder_that_does_not_exist_creates_nothing(self) -> None:
        code, _, err = self.run_command("status")
        self.assertEqual(1, code)
        self.assertIn("no state file and no seal", err)
        self.assertFalse(self.folder.exists())

    def test_status_after_an_approved_first_use_and_before_the_first_apply_has_its_own_row(self) -> None:
        local_state.approve_new_state(self.folder)
        code, out, err = self.run_command("status")
        self.assertEqual((1, "", "the first use of the state folder is approved and nothing is applied yet: there is no state file\n"), (code, out, err))
        self.assertTrue((self.folder / local_state.NEW_STATE_MARKER).exists())

    def test_status_of_a_state_the_seal_refuses_exits_1_and_names_the_cause(self) -> None:
        self.write_state(12)
        local_state.seal(self.folder)
        self.write_state(11)
        code, _, err = self.run_command("status")
        self.assertEqual(1, code)
        self.assertIn("older than the sealed state", err)

    def test_a_refusal_shows_no_value_of_the_state_file(self) -> None:
        self.folder.mkdir(mode=0o700, parents=True)
        (self.folder / local_state.STATE_NAME).write_text("SECRET-VALUE {")
        code, out, err = self.run_command("adopt", "--resources", "1")
        self.assertEqual(1, code)
        self.assertNotIn("SECRET-VALUE", out + err)


class MakefileTest(unittest.TestCase):
    TEXT = (Path(__file__).resolve().parents[2] / "Makefile").read_text()

    def test_the_two_state_commands_are_phony_targets(self) -> None:
        phony = self.TEXT.split(".PHONY:", 1)[1].splitlines()[0].split()
        self.assertIn("state-adopt", phony)
        self.assertIn("state-status", phony)

    def test_the_count_reaches_the_program_raw_in_one_quoted_argument_and_is_required(self) -> None:
        recipe = self.TEXT.split("\nstate-adopt:\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn('--resources="$$STATE_RESOURCES"', recipe)
        self.assertIn("$(error", recipe)
        self.assertIn("unexport RESOURCES", self.TEXT)


if __name__ == "__main__":
    unittest.main()
