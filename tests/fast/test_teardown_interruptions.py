"""Cases a real teardown cannot readily force: a wrong approved entry, a state that moved, an interrupted cleanup and a failed tool call.

Each case drives the real function with a recording stand-in for the AWS command line, because the failure it covers needs a bucket of another
account, a stop between two calls or a tool error with private names in its text.
"""

from __future__ import annotations

import fcntl
import json
import os
import stat
import tempfile
import unittest
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import aws_cli
from scripts.aws_cli import Aws, AwsError
from scripts.infra import local_state, teardown, terraform_wrapper
from scripts.infra.state_bootstrap import RunBinding, adoption_problem, bucket_problem, state_file
from scripts.infra.teardown import (
    TeardownRefused,
    approved_problems,
    other_entry_problems,
    owner_problem,
    read_progress,
    resume_problem,
    write_progress,
)
from scripts.infra.terraform_wrapper import WrapperError
from scripts.ingestion.notice import Problem, Refusal
from scripts.process import CompletedProcess

RUN = RunBinding(
    "20260101t0000-abcdef",
    "c0ffee",
    "local",
    "us-west-2",
    "example-project",
    "default",
    ["/srv/run/terraform.tfstate"],
    "verified",
    bucket_creation="created",
    # The identity of the bucket from its create call's own reply: the teardown removes a created bucket only with it.
    bucket_location="/example-project",
)
SETTINGS = {"S3_BUCKET": "example-project", "ENVIRONMENT": "dev", "AWS_ACCOUNT_ID": "example-account", "AWS_REGION": "us-west-2"}
ACCOUNT = "example-account"


class RecordingAws(Aws):
    """Answers each AWS call from a list of (name prefix, answer) pairs and records the arguments of every call."""

    answers: list[tuple[tuple[str, ...], Any]]
    calls: list[tuple[str, ...]]

    def __init__(self, answers: list[tuple[tuple[str, ...], Any]]) -> None:
        super().__init__("profile", "us-west-2")
        object.__setattr__(self, "answers", answers)
        object.__setattr__(self, "calls", [])

    def call(self, *arguments: str, missing: tuple[str, ...] = (), timeout: float = 0, pass_fds: tuple[int, ...] = ()) -> Any:
        self.calls.append(arguments)
        for prefix, answer in self.answers:
            if arguments[: len(prefix)] == prefix:
                return answer(arguments) if callable(answer) else answer
        return {}

    def named(self, *prefix: str) -> list[tuple[str, ...]]:
        return [call for call in self.calls if call[: len(prefix)] == prefix]


class ApprovedListTest(unittest.TestCase):
    def test_approved_data_under_the_data_prefixes_passes(self) -> None:
        approved = {"application": [["example-project", "landing/a.csv", "v1"], ["example-project", "warehouse/t/x", "v2"]]}
        self.assertEqual([], approved_problems(approved, RUN))

    def test_an_approved_entry_of_the_old_terraform_state_is_refused(self) -> None:
        approved = {"application": [["example-project", "state/prod/terraform.tfstate", "v1"]]}
        self.assertEqual(["the approved inventory lists an entry outside the data prefixes: state/prod/terraform.tfstate"], approved_problems(approved, RUN))

    def test_an_approved_entry_in_another_bucket_is_refused(self) -> None:
        approved = {"application": [["another-bucket", "landing/a.csv", "v1"]]}
        self.assertEqual(["the approved inventory lists an entry in another bucket: landing/a.csv"], approved_problems(approved, RUN))


class StateFileTest(unittest.TestCase):
    """The destroy plan is saved for one local state file. A state file with other bytes, or none, is refused before the host is released."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / local_state.STATE_NAME
        self.path.write_text(json.dumps({"serial": 7, "lineage": "lineage-1", "resources": []}))
        self.approved = local_state.identity(self.path).sha256

    def test_the_state_file_the_plan_was_saved_for_passes(self) -> None:
        self.assertIsNone(teardown.local_state_problem(self.path, self.approved))

    def test_a_state_file_with_other_bytes_is_refused_and_the_advice_names_each_step_the_owner_repeats(self) -> None:
        self.path.write_text(json.dumps({"serial": 8, "lineage": "lineage-1", "resources": []}))
        problem = teardown.local_state_problem(self.path, self.approved) or ""
        for step in ("the local state changed after the destroy plan was saved", "make teardown-plan", "export and verify the evidence", "make host-destroy"):
            self.assertIn(step, problem)

    def test_a_missing_state_file_is_refused(self) -> None:
        self.path.unlink()
        self.assertEqual("the bound local state file does not exist", teardown.local_state_problem(self.path, self.approved))

    def test_the_identity_of_a_missing_or_foreign_file_is_a_refusal_that_shows_no_state_value(self) -> None:
        self.path.write_text("SECRET-VALUE {")
        with self.assertRaises(TeardownRefused) as refused:
            teardown.state_identity(self.path)
        self.assertNotIn("SECRET-VALUE", str(refused.exception))
        self.path.unlink()
        with self.assertRaisesRegex(TeardownRefused, "the run's local state file cannot be used"):
            teardown.state_identity(self.path)


class EnvironmentDestroyTest(unittest.TestCase):
    """The apply of a destroy plan on an environment's state file runs under the project lock and leaves a sealed state and one backup."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.enterContext(mock.patch.dict(os.environ, {"HOME": self.directory.name}))
        self.folder = local_state.state_folder("dev")
        self.state = self.folder / local_state.STATE_NAME
        self.binding = replace(RUN, backend="environment", state_keys=[str(state_file("dev"))])
        local_state.ensure_folder(self.folder)
        self.write(serial=4)
        local_state.seal(self.folder)

    def write(self, serial: int) -> None:
        self.state.write_text(json.dumps({"version": 4, "serial": serial, "lineage": "lineage-1", "resources": []}))

    def lock_is_held(self) -> bool:
        descriptor = os.open(self.folder / local_state.LOCK_NAME, os.O_RDWR)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        finally:
            os.close(descriptor)
        return False

    def test_the_apply_of_the_destroy_plan_seals_the_state_it_left_and_keeps_one_backup(self) -> None:
        held: list[bool] = []

        def apply(run: RunBinding, arguments: list[str], timeout: float) -> str:
            held.append(self.lock_is_held())
            self.write(serial=5)
            return "Apply complete! Resources: 0 added, 0 changed, 2 destroyed."

        finished: list[str] = []
        with (
            mock.patch.object(teardown, "terraform", side_effect=apply),
            mock.patch.object(teardown, "kept_note", return_value="kept"),
            mock.patch("sys.stdout"),
            terraform_wrapper.state_session(self.binding, "destroy"),
        ):
            teardown.apply_destroy(self.binding, Path("approved.tfplan"), finished.append)
        self.assertEqual(["apply"], finished)
        self.assertEqual([True], held)
        self.assertIsNone(local_state.state_problem(self.folder))
        self.assertEqual(5, local_state.identity(self.state).serial)
        self.assertEqual(1, len(list((self.folder / local_state.BACKUP_FOLDER).iterdir())))

    def test_a_failed_apply_seals_the_state_it_left_and_records_no_stage(self) -> None:
        def apply(run: RunBinding, arguments: list[str], timeout: float) -> str:
            self.write(serial=5)
            raise WrapperError("terraform apply failed")

        finished: list[str] = []
        with (
            mock.patch.object(teardown, "terraform", side_effect=apply),
            terraform_wrapper.state_session(self.binding, "destroy"),
            self.assertRaises(WrapperError),
        ):
            teardown.apply_destroy(self.binding, Path("approved.tfplan"), finished.append)
        self.assertEqual([], finished)
        self.assertIsNone(local_state.state_problem(self.folder))
        self.assertEqual(5, local_state.identity(self.state).serial)

    def destroy_folder(self) -> tuple[Path, Path]:
        scratch = Path(self.directory.name) / "repository"
        folder = scratch / "runs" / self.binding.run_id
        (folder / "plans").mkdir(parents=True)
        (folder / "teardown").mkdir()
        (folder / "inventory.json").write_text(json.dumps({"created": []}))
        (folder / "plans" / "destroy_binding.json").write_text(json.dumps({"plan_sha256": "0" * 64}))
        (folder / "plans" / "destroy.tfplan").write_bytes(b"plan")
        (folder / "teardown" / "approved_inventory.json").write_text(json.dumps({"application": [], "state_sha256": "0" * 64}))
        return scratch, folder

    def test_the_guards_and_the_apply_of_the_whole_destroy_command_run_under_the_lock_and_never_on_a_refused_state(self) -> None:
        scratch, _ = self.destroy_folder()
        held: list[bool] = []

        def guards(*arguments: Any) -> list[str]:
            held.append(self.lock_is_held())
            return [Problem(Refusal.RECEIPT_ABSENT, "a guard refused")]

        aws = RecordingAws([(("s3api", "head-bucket"), {})])
        with (
            mock.patch.object(teardown, "ROOT", scratch),
            mock.patch.object(terraform_wrapper, "ROOT", scratch),
            mock.patch.object(teardown, "approved_plan_copy", return_value=scratch / "approved.tfplan"),
            mock.patch.object(teardown, "guard_problems", side_effect=guards),
            mock.patch.object(teardown, "apply_destroy") as applied,
            self.assertRaises(TeardownRefused),
        ):
            teardown.destroy(aws, SETTINGS, self.binding, "code")
        self.assertEqual([True], held)
        applied.assert_not_called()
        self.assertFalse(self.lock_is_held(), "the lock is free again after the refusal")

    def test_a_whole_destroy_command_on_a_state_file_that_the_seal_refuses_reaches_no_guard_and_no_apply(self) -> None:
        scratch, _ = self.destroy_folder()
        self.write(serial=3)
        aws = RecordingAws([(("s3api", "head-bucket"), {})])
        with (
            mock.patch.object(teardown, "ROOT", scratch),
            mock.patch.object(teardown, "approved_plan_copy", return_value=scratch / "approved.tfplan"),
            mock.patch.object(teardown, "guard_problems") as guards,
            mock.patch.object(teardown, "apply_destroy") as applied,
            self.assertRaisesRegex(local_state.LocalStateError, "older than the sealed state"),
        ):
            teardown.destroy(aws, SETTINGS, self.binding, "code")
        guards.assert_not_called()
        applied.assert_not_called()

    def test_a_destroy_of_a_state_file_that_the_seal_refuses_starts_no_terraform_call(self) -> None:
        self.write(serial=3)
        with (
            mock.patch.object(teardown, "terraform") as called,
            self.assertRaisesRegex(local_state.LocalStateError, "older than the sealed state"),
            terraform_wrapper.state_session(self.binding, "destroy"),
        ):
            teardown.apply_destroy(self.binding, Path("approved.tfplan"), lambda stage: None)
        called.assert_not_called()


class ApplyStageTest(unittest.TestCase):
    def test_a_failed_write_of_the_raw_log_after_a_successful_apply_still_records_the_stage(self) -> None:
        finished: list[str] = []
        with (
            mock.patch.object(teardown, "terraform", return_value="Resources: 0 added, 0 changed, 3 destroyed"),
            mock.patch.object(terraform_wrapper, "save_raw", side_effect=OSError("disk full")),
            mock.patch("sys.stdout"),
            mock.patch("sys.stderr"),
        ):
            teardown.apply_destroy(RUN, Path("approved.tfplan"), finished.append)
        self.assertEqual(["apply"], finished)

    def test_a_failed_apply_does_not_record_the_stage(self) -> None:
        finished: list[str] = []
        with mock.patch.object(teardown, "terraform", side_effect=WrapperError("terraform apply failed")), self.assertRaises(WrapperError):
            teardown.apply_destroy(RUN, Path("approved.tfplan"), finished.append)
        self.assertEqual([], finished)


class ApplyRecordTest(unittest.TestCase):
    def test_a_failed_write_of_the_raw_apply_output_still_records_what_the_apply_created(self) -> None:
        with (
            tempfile.TemporaryDirectory() as scratch,
            mock.patch.object(terraform_wrapper, "ROOT", Path(scratch)),
            mock.patch.object(terraform_wrapper, "binding_problems", return_value=[]),
            mock.patch.object(terraform_wrapper, "stale_inputs_problem", return_value=None),
            mock.patch.object(terraform_wrapper, "approved_plan_copy", return_value=Path(scratch) / "approved.tfplan"),
            mock.patch.object(
                terraform_wrapper, "terraform", side_effect=['{"variables": {"aws_region": {"value": "us-west-2"}}}', "Apply complete! Resources: 1 added"]
            ),
            mock.patch.object(terraform_wrapper, "save_raw", side_effect=OSError("disk full")),
            mock.patch.object(terraform_wrapper, "record_created") as recorded,
            mock.patch("sys.stdout") as printed,
        ):
            plans = Path(scratch) / "runs" / RUN.run_id / "plans"
            plans.mkdir(parents=True)
            (plans / "apply.tfplan").write_bytes(b"plan")
            (plans / "apply_binding.json").write_text("{}")
            self.assertEqual(0, terraform_wrapper.apply_plan(RUN, "code", SETTINGS))
        recorded.assert_called_once()
        self.assertIn("its raw output could not be kept", "".join(call.args[0] for call in printed.write.call_args_list))


class OwnerTest(unittest.TestCase):
    def test_every_delete_call_names_the_expected_owner(self) -> None:
        listing = {"Versions": [{"Key": "landing/a.csv", "VersionId": "v1"}]}
        aws = RecordingAws([(("s3api", "list-object-versions"), listing)])
        teardown.purge(aws, "example-project", [("landing/a.csv", "v1")], ACCOUNT)
        deletes = aws.named("s3api", "delete-object")
        self.assertEqual(1, len(deletes))
        self.assertEqual(ACCOUNT, deletes[0][deletes[0].index("--expected-bucket-owner") + 1])

    def test_the_bucket_removal_names_the_expected_owner(self) -> None:
        local = RUN
        heads: Iterator[dict[str, str] | None] = iter([{}, {}, None])
        aws = RecordingAws([(("s3api", "head-bucket"), lambda _: next(heads)), (("s3api", "list-object-versions"), {})])
        teardown.clean_bucket(aws, local, ACCOUNT)
        removal = aws.named("s3api", "delete-bucket")
        self.assertEqual(1, len(removal))
        self.assertEqual(ACCOUNT, removal[0][removal[0].index("--expected-bucket-owner") + 1])

    def test_a_created_bucket_that_another_account_owns_is_refused_before_any_repair(self) -> None:
        self.assertEqual(
            "this run's bucket is not owned by this account any more", adoption_problem("created", exists=True, owned=False, empty=False, short_lived=False)
        )


class OwnerBeforeAnyStageTest(unittest.TestCase):
    def test_a_bucket_this_account_owns_passes(self) -> None:
        self.assertIsNone(owner_problem(RecordingAws([(("s3api", "head-bucket"), {})]), RUN, ACCOUNT))

    def test_an_account_value_that_does_not_own_the_bucket_is_refused(self) -> None:
        answers: Iterator[dict[str, str] | None] = iter([{}, None])
        aws = RecordingAws([(("s3api", "head-bucket"), lambda _: next(answers))])
        self.assertEqual("the bucket is not owned by the account in AWS_ACCOUNT_ID", owner_problem(aws, RUN, "another-account"))
        self.assertIn("another-account", aws.calls[1])

    def test_a_bucket_that_is_already_gone_has_no_owner_to_check(self) -> None:
        self.assertIsNone(owner_problem(RecordingAws([(("s3api", "head-bucket"), None)]), RUN, ACCOUNT))


def entry(key: str) -> dict[str, str]:
    return {"Key": key, "VersionId": "v1"}


class KeptBucketTest(unittest.TestCase):
    KEPT = RunBinding(**{**RUN.__dict__, "bucket_creation": "none"})

    def test_the_old_terraform_state_in_a_kept_bucket_is_left_alone(self) -> None:
        other = [entry("state/prod/terraform.tfstate"), entry("state/dev/terraform.tfstate.tflock"), entry("state/dev/terraform.tfstate")]
        self.assertEqual([], other_entry_problems(other, self.KEPT))

    def test_an_entry_under_an_unknown_prefix_in_a_kept_bucket_is_refused(self) -> None:
        expected = ["bucket: entry outside the data prefixes, kept for the owner to delete: staging/control.txt"]
        self.assertEqual(expected, other_entry_problems([entry("staging/control.txt"), entry("state/prod/terraform.tfstate")], self.KEPT))

    def test_a_key_that_only_looks_like_the_state_prefix_is_refused(self) -> None:
        for key in ("xstate/prod/terraform.tfstate", "terraform_state/dev/terraform.tfstate", "STATE/dev/terraform.tfstate"):
            self.assertEqual([f"bucket: entry outside the data prefixes, kept for the owner to delete: {key}"], other_entry_problems([entry(key)], self.KEPT))

    def test_a_created_bucket_refuses_every_other_entry_and_the_old_state_with_them(self) -> None:
        expected = ["bucket: entry outside the data prefixes, kept for the owner to delete: state/prod/terraform.tfstate"]
        self.assertEqual(expected, other_entry_problems([entry("state/prod/terraform.tfstate")], RUN))

    def test_a_created_bucket_that_still_holds_the_old_state_is_kept_and_nothing_is_deleted(self) -> None:
        aws = RecordingAws(
            [(("s3api", "head-bucket"), {}), (("s3api", "list-object-versions"), {"Versions": [{"Key": "state/dev/terraform.tfstate", "VersionId": "v1"}]})]
        )
        with tempfile.TemporaryDirectory() as scratch:
            with (
                mock.patch.object(terraform_wrapper, "ROOT", Path(scratch)),
                self.assertRaisesRegex(TeardownRefused, "^the environment is gone, and the bucket is kept: .* as bucket_kept.txt$") as refused,
            ):
                teardown.clean_bucket(aws, RUN, ACCOUNT)
            kept = (Path(scratch) / "runs" / RUN.run_id / "raw" / "bucket_kept.txt").read_text()
        self.assertIn("the bucket is kept because:\nbucket: entry outside the data prefixes, kept for the owner to delete", kept)
        self.assertEqual(("entry_outside_data",), refused.exception.refusal_codes)
        self.assertEqual([], aws.named("s3api", "delete-object") + aws.named("s3api", "delete-bucket"))

    def test_a_kept_bucket_with_the_old_state_is_left_untouched(self) -> None:
        aws = RecordingAws(
            [(("s3api", "head-bucket"), {}), (("s3api", "list-object-versions"), {"Versions": [{"Key": "state/dev/terraform.tfstate", "VersionId": "v1"}]})]
        )
        self.assertEqual("the bucket is kept: this run did not create it", teardown.clean_bucket(aws, self.KEPT, ACCOUNT))
        self.assertEqual([], aws.named("s3api", "delete-object") + aws.named("s3api", "delete-bucket"))


BINDING = {"code": "c", "approved_sha256": "a", "plan_sha256": "p", "inventory_sha256": "i", "receipt_sha256": "r"}


class ResumeTest(unittest.TestCase):
    def test_a_new_approval_is_accepted_while_the_apply_stage_is_unfinished(self) -> None:
        self.assertIsNone(resume_problem(BINDING | {"finished": ["release"]}, BINDING | {"code": "new", "plan_sha256": "new"}))
        self.assertIsNone(resume_problem(None, BINDING))

    def test_after_the_apply_stage_a_rerun_must_carry_the_approval_it_started_with(self) -> None:
        expected = "this teardown started with another code: a rerun must use the approval it started with"
        self.assertEqual(expected, resume_problem(BINDING | {"finished": ["release", "apply"]}, BINDING | {"code": "new"}))
        self.assertIsNone(resume_problem(BINDING | {"finished": ["release", "apply"]}, BINDING))


class ProgressFileTest(unittest.TestCase):
    def test_a_write_that_stops_before_it_completes_leaves_the_earlier_progress_readable(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            removal = Path(scratch) / "removal"
            write_progress(removal, BINDING, ["release"])
            with mock.patch("os.replace", side_effect=OSError("stopped")), self.assertRaises(OSError):
                write_progress(removal, BINDING, ["release", "apply"])
            recorded = read_progress(removal)
            self.assertEqual(["release"], recorded["finished"] if recorded else None)
            write_progress(removal, BINDING, ["release", "apply"])
            recorded = read_progress(removal)
            self.assertEqual(["release", "apply"], recorded["finished"] if recorded else None)
            self.assertEqual(["progress.json"], sorted(path.name for path in removal.iterdir()))


class DestroyCommandTest(unittest.TestCase):
    """The whole destroy command on a scratch run folder, with every tool call replaced, for the two orders a pure function cannot show."""

    APPROVED = {"application": [], "state_lineage": "lineage-1", "state_serial": 7, "state_sha256": "0" * 64}

    def folder(self, scratch: str) -> Path:
        folder = Path(scratch) / "runs" / RUN.run_id
        (folder / "plans").mkdir(parents=True)
        (folder / "teardown").mkdir()
        (folder / "inventory.json").write_text(json.dumps({"created": []}))
        (folder / "plans" / "destroy_binding.json").write_text(json.dumps({"plan_sha256": "0" * 64}))
        (folder / "plans" / "destroy.tfplan").write_bytes(b"plan")
        (folder / "teardown" / "approved_inventory.json").write_text(json.dumps(self.APPROVED))
        return folder

    def test_a_mistyped_account_is_refused_before_the_guards_the_host_release_and_the_apply(self) -> None:
        answers: Iterator[dict[str, str] | None] = iter([{}, None])
        aws = RecordingAws([(("s3api", "head-bucket"), lambda _: next(answers))])
        with (
            tempfile.TemporaryDirectory() as scratch,
            mock.patch.object(teardown, "ROOT", Path(scratch)),
            mock.patch.object(teardown, "guard_problems") as guards,
            mock.patch.object(teardown, "approved_plan_copy") as copied,
            mock.patch.object(teardown, "terraform") as called,
            mock.patch("scripts.infra.host.release_tailscale_device") as released,
            self.assertRaises(TeardownRefused) as refused,
        ):
            self.folder(scratch)
            teardown.destroy(aws, SETTINGS | {"AWS_ACCOUNT_ID": "another-account"}, RUN, "code")
        self.assertEqual("refused before any deletion: the bucket is not owned by the account in AWS_ACCOUNT_ID", str(refused.exception))
        for stage in (guards, copied, called, released):
            stage.assert_not_called()
        self.assertEqual([], aws.named("s3api", "delete-object") + aws.named("s3api", "delete-bucket"))

    def test_a_rerun_after_a_lost_apply_reply_runs_every_guard_again_and_deletes_nothing_when_one_refuses(self) -> None:
        aws = RecordingAws([(("s3api", "head-bucket"), {})])
        with (
            tempfile.TemporaryDirectory() as scratch,
            mock.patch.object(teardown, "ROOT", Path(scratch)),
            mock.patch.object(terraform_wrapper, "ROOT", Path(scratch)),
            mock.patch.object(teardown, "approved_plan_copy", return_value=Path(scratch) / "approved.tfplan"),
            mock.patch.object(
                teardown, "guard_problems", return_value=[Problem(Refusal.STATE_CHANGED, "the state changed after the destroy plan was saved")]
            ) as guards,
            mock.patch.object(teardown, "apply_destroy") as applied,
            mock.patch.object(teardown, "purge") as purged,
            mock.patch.object(teardown, "clean_bucket") as cleaned,
        ):
            folder = self.folder(scratch)
            binding = teardown.approval_binding("code", teardown.approval_bytes(folder), b"plan", None)
            write_progress(folder / "removal", binding, ["release"])
            with self.assertRaises(TeardownRefused):
                teardown.destroy(aws, SETTINGS, RUN, "code")
            recorded = read_progress(folder / "removal")
        guards.assert_called_once()
        for stage in (applied, purged, cleaned):
            stage.assert_not_called()
        self.assertEqual(["release"], recorded["finished"] if recorded else None)
        self.assertEqual([], aws.named("s3api", "delete-object") + aws.named("s3api", "delete-bucket"))

    def test_a_new_approval_after_a_lost_apply_reply_passes_the_guards_and_does_not_release_the_host_again(self) -> None:
        aws = RecordingAws([(("s3api", "head-bucket"), {})])
        with (
            tempfile.TemporaryDirectory() as scratch,
            mock.patch.object(teardown, "ROOT", Path(scratch)),
            mock.patch.object(teardown, "approved_plan_copy", return_value=Path(scratch) / "approved.tfplan"),
            mock.patch.object(teardown, "guard_problems", return_value=[]) as guards,
            mock.patch.object(teardown, "terraform", return_value="Apply complete! Resources: 0 added, 0 changed, 0 destroyed.") as called,
            mock.patch.object(teardown, "kept_note", return_value="kept"),
            mock.patch.object(teardown, "purge") as purged,
            mock.patch.object(teardown, "clean_bucket", return_value="none: no resource is retained"),
            mock.patch.object(teardown, "checked_removals", return_value=[]),
            mock.patch("scripts.infra.host.release_tailscale_device") as released,
            mock.patch("sys.stdout"),
        ):
            folder = self.folder(scratch)
            earlier = teardown.approval_binding("code", teardown.approval_bytes(folder), b"plan", None)
            write_progress(folder / "removal", earlier, ["release"])
            (folder / "plans" / "destroy.tfplan").write_bytes(b"new plan")
            self.assertEqual(0, teardown.destroy(aws, SETTINGS, RUN, "new code"))
            recorded = read_progress(folder / "removal")
        guards.assert_called_once()
        called.assert_called_once()
        purged.assert_called_once()
        released.assert_not_called()
        self.assertEqual(["release", "apply", "purge", "state", "checks"], recorded["finished"] if recorded else None)
        self.assertEqual("new code", recorded["code"] if recorded else None)

    def complete(self, scratch: str) -> None:
        folder = self.folder(scratch)
        write_progress(folder / "removal", teardown.approval_binding("code", teardown.approval_bytes(folder), b"plan", None), list(teardown.STAGES))

    def test_a_complete_teardown_with_a_mistyped_account_is_refused(self) -> None:
        answers: Iterator[dict[str, str] | None] = iter([{}, None])
        aws = RecordingAws([(("s3api", "head-bucket"), lambda _: next(answers))])
        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(teardown, "ROOT", Path(scratch)), self.assertRaises(TeardownRefused) as refused:
            self.complete(scratch)
            teardown.destroy(aws, SETTINGS | {"AWS_ACCOUNT_ID": "another-account"}, RUN, "code")
        self.assertEqual("refused: the bucket is not owned by the account in AWS_ACCOUNT_ID", str(refused.exception))

    def test_a_complete_teardown_changes_nothing_when_the_account_owns_the_bucket_or_the_bucket_is_gone(self) -> None:
        answers: tuple[dict[str, str] | None, ...] = ({}, None)
        for answer in answers:
            aws = RecordingAws([(("s3api", "head-bucket"), answer)])
            with tempfile.TemporaryDirectory() as scratch, mock.patch.object(teardown, "ROOT", Path(scratch)), mock.patch("sys.stdout"):
                self.complete(scratch)
                self.assertEqual(0, teardown.destroy(aws, SETTINGS, RUN, "code"))
            self.assertEqual([], [call for call in aws.calls if call[:2] != ("s3api", "head-bucket")])


class BindingTest(unittest.TestCase):
    ENVIRONMENT = RunBinding(**{**RUN.__dict__, "backend": "environment", "state_keys": [str(state_file("dev"))]})

    def test_a_binding_with_another_state_file_than_the_environments_is_refused(self) -> None:
        moved = replace(self.ENVIRONMENT, state_keys=["/srv/other/terraform.tfstate"])
        self.assertEqual("the binding's state file is not this environment's local state file", bucket_problem(moved, SETTINGS))
        self.assertIsNone(bucket_problem(self.ENVIRONMENT, SETTINGS))

    def test_a_binding_for_the_s3_backend_that_an_earlier_release_wrote_is_refused(self) -> None:
        old = RunBinding(**{**RUN.__dict__, "backend": "s3", "state_keys": ["state/dev/terraform.tfstate", "state/dev/terraform.tfstate.tflock"]})
        self.assertEqual("the run is bound to the S3 backend, which this project no longer uses; bind the run again", bucket_problem(old, SETTINGS))

    def test_a_local_binding_keeps_its_own_state_path(self) -> None:
        self.assertIsNone(bucket_problem(RUN, SETTINGS))

    def test_apply_refuses_a_test_binding_that_names_the_permanent_bucket_before_it_reads_a_plan(self) -> None:
        disguised = RunBinding(**{**RUN.__dict__, "bucket_mode": "short_lived"})
        with mock.patch.object(terraform_wrapper, "terraform") as called, self.assertRaises(WrapperError) as refused:
            terraform_wrapper.apply_plan(disguised, "abcdef123456", SETTINGS)
        self.assertEqual("refused before any change: the binding's test bucket is not the short-lived bucket of this run", str(refused.exception))
        called.assert_not_called()


class ErrorTextTest(unittest.TestCase):
    def test_a_failed_aws_call_names_its_error_code_and_keeps_the_private_text_in_an_owner_only_file(self) -> None:
        text = "An error occurred (AccessDenied) when calling the PutObject operation: arn:aws:s3:::example-private-bucket/role/private_role_name"
        with tempfile.TemporaryDirectory() as scratch:
            failed = CompletedProcess(["aws"], 254, "", text)
            with (
                mock.patch.object(aws_cli, "RAW_ERRORS", Path(scratch) / "raw_errors"),
                mock.patch.object(aws_cli, "run_command", return_value=failed),
                self.assertRaises(AwsError) as raised,
            ):
                Aws("profile", "us-west-2", keeps_errors=True).call("s3api", "put-object", "--bucket", "example-private-bucket")
            message = str(raised.exception)
            kept = list((Path(scratch) / "raw_errors").iterdir())
            self.assertEqual(1, len(kept))
            self.assertEqual(text, kept[0].read_text())
            self.assertEqual(0o600, stat.S_IMODE(kept[0].stat().st_mode))
            self.assertEqual(0o700, stat.S_IMODE(kept[0].parent.stat().st_mode))
        self.assertIn("aws s3api put-object failed: AccessDenied", message)
        self.assertNotIn("example-private-bucket", message)
        self.assertNotIn("private_role_name", message)

    def test_a_failed_terraform_call_names_the_file_that_keeps_its_output_and_none_of_the_output(self) -> None:
        failed = CompletedProcess(["terraform"], 1, b"", b"Error: creating IAM Role (private_role_name): bucket example-private-bucket")
        with (
            mock.patch.object(terraform_wrapper, "run_bytes", return_value=failed),
            mock.patch.object(terraform_wrapper, "save_raw") as saved,
            mock.patch.object(terraform_wrapper, "configuration_folder", return_value=Path("configuration")),
            mock.patch.object(terraform_wrapper, "pinned_terraform", return_value=Path("/pinned/terraform")),
            self.assertRaises(WrapperError) as raised,
        ):
            terraform_wrapper.terraform(RUN, ["apply", "-input=false"], 10)
        saved.assert_called_once()
        self.assertEqual("terraform apply failed; its full output is in the run's raw folder as terraform_apply_failure.txt", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
