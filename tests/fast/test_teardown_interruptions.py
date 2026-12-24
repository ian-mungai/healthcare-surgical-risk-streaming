"""Cases a real teardown cannot readily force: a wrong approved entry, a state that moved, an interrupted cleanup and a failed tool call.

Each case drives the real function with a recording stand-in for the AWS command line, because the failure it covers needs a bucket of another
account, a stop between two calls or a tool error with private names in its text.

Added on Dec 23 2026, before the code: a teardown that finished makes every later destroy say "already complete", also after the run has created a host again;
the records of the later round are written over those of the earlier one; the host's new Tailscale device is never logged out, because an earlier attempt
recorded its release; a destroy plan whose JSON names no format version or not every resource of its state shows no delete target and passes every guard.

Added on Dec 23 2026 after the second review, before the code: a check of an earlier round says that its host still exists, a second host is made and
destroyed, and the new round puts the failed check away and reports every removal as confirmed; a round that was stopped after its apply cannot be
finished once the run's folder holds a newer plan or inventory; a role that the run destroyed and another run made again under the same name starts a new
round of the first run; a destroy plan JSON that holds only its format version passes with no delete target.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import stat
import tempfile
import unittest
from collections.abc import Iterator, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import aws_cli
from scripts.aws_cli import Answer, Aws, AwsError
from scripts.infra import local_state, teardown, terraform_wrapper
from scripts.infra.state_bootstrap import RunBinding, adoption_problem, bucket_problem, state_file
from scripts.infra.teardown import (
    TeardownRefused,
    approved_problems,
    other_entry_problems,
    owner_problem,
    read_progress,
    write_progress,
)
from scripts.infra.terraform_wrapper import WrapperError
from scripts.ingestion.notice import Problem, Refusal
from scripts.process import CompletedProcess
from tests.fast.aws_answers import answer_of
from tests.fast.test_apply_intent import in_file
from tests.fast.test_terraform_wrapper import WHOLE_PLAN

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
# The only kind of bucket that a teardown removes: a short-lived one that the run made.
OWN_BUCKET = replace(RUN, bucket_mode="short_lived")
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

    def answer(self, *arguments: str, absent: tuple[str, ...], timeout: float = 0, pass_fds: tuple[int, ...] = ()) -> Answer:
        return answer_of(self.call(*arguments))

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
                terraform_wrapper,
                "terraform",
                side_effect=[json.dumps(WHOLE_PLAN | {"variables": {"aws_region": {"value": "us-west-2"}}}), "Apply complete! Resources: 1 added"],
            ),
            mock.patch.object(terraform_wrapper, "save_raw", side_effect=OSError("disk full")),
            mock.patch.object(terraform_wrapper, "write_intent"),
            mock.patch.object(terraform_wrapper, "settle_record", return_value=({}, [])) as recorded,
            mock.patch("sys.stdout") as printed,
        ):
            plans = Path(scratch) / "runs" / RUN.run_id / "plans"
            plans.mkdir(parents=True)
            (plans / "apply.tfplan").write_bytes(b"plan")
            (plans / "apply_binding.json").write_text("{}")
            self.assertEqual(0, terraform_wrapper.apply_plan(RUN, "code", SETTINGS))
        self.assertEqual(2, recorded.call_count)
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
        heads: Iterator[dict[str, str] | None] = iter([{}, {}, None])
        aws = RecordingAws([(("s3api", "head-bucket"), lambda _: next(heads)), (("s3api", "list-object-versions"), {})])
        teardown.clean_bucket(aws, OWN_BUCKET, ACCOUNT)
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
        self.assertEqual(expected, other_entry_problems([entry("state/prod/terraform.tfstate")], OWN_BUCKET))

    def test_a_created_bucket_that_still_holds_the_old_state_is_kept_and_nothing_is_deleted(self) -> None:
        aws = RecordingAws(
            [(("s3api", "head-bucket"), {}), (("s3api", "list-object-versions"), {"Versions": [{"Key": "state/dev/terraform.tfstate", "VersionId": "v1"}]})]
        )
        with tempfile.TemporaryDirectory() as scratch:
            with (
                mock.patch.object(terraform_wrapper, "ROOT", Path(scratch)),
                self.assertRaisesRegex(TeardownRefused, "^the environment is gone, and the bucket is kept: .* as bucket_kept.txt$") as refused,
            ):
                teardown.clean_bucket(aws, OWN_BUCKET, ACCOUNT)
            kept = (Path(scratch) / "runs" / RUN.run_id / "raw" / "bucket_kept.txt").read_text()
        self.assertIn("the bucket is kept because:\nbucket: entry outside the data prefixes, kept for the owner to delete", kept)
        self.assertEqual(("entry_outside_data",), refused.exception.refusal_codes)
        self.assertEqual([], aws.named("s3api", "delete-object") + aws.named("s3api", "delete-bucket"))

    def test_a_short_lived_bucket_with_no_proof_from_its_create_reply_is_kept_with_the_reason(self) -> None:
        for location in ("", "/other-bucket"):
            aws = RecordingAws([(("s3api", "head-bucket"), {}), (("s3api", "list-object-versions"), {})])
            with self.subTest(location=location):
                kept = teardown.clean_bucket(aws, replace(OWN_BUCKET, bucket_location=location), ACCOUNT)
                self.assertEqual("the bucket is kept: the run's binding holds no proof that this run created it", kept)
                self.assertEqual([], aws.named("s3api", "delete-bucket"))

    def test_a_kept_bucket_with_the_old_state_is_left_untouched(self) -> None:
        aws = RecordingAws(
            [(("s3api", "head-bucket"), {}), (("s3api", "list-object-versions"), {"Versions": [{"Key": "state/dev/terraform.tfstate", "VersionId": "v1"}]})]
        )
        reason = "the bucket is kept: the run's binding holds no proof that this run created it"
        self.assertEqual(reason, teardown.clean_bucket(aws, replace(self.KEPT, bucket_mode="short_lived"), ACCOUNT))
        self.assertEqual([], aws.named("s3api", "delete-object") + aws.named("s3api", "delete-bucket"))

    def test_a_kept_bucket_that_is_gone_is_a_refusal(self) -> None:
        for run in (RUN, self.KEPT, replace(self.KEPT, bucket_mode="short_lived")):
            aws = RecordingAws([(("s3api", "head-bucket"), None)])
            with self.subTest(mode=run.bucket_mode), self.assertRaisesRegex(TeardownRefused, "^the bucket, which this teardown keeps, no longer exists$"):
                teardown.clean_bucket(aws, run, ACCOUNT)


BINDING = {"code": "c", "approved_sha256": "a", "plan_sha256": "p", "inventory_sha256": "i", "receipt_sha256": "r"}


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
            teardown.keep_approval(folder, folder / "removal", teardown.approval_bytes(folder), b"plan")
            write_progress(folder / "removal", earlier, ["release"])
            (folder / "plans" / "destroy.tfplan").write_bytes(b"new plan")
            self.assertEqual(0, teardown.destroy(aws, SETTINGS, RUN, "new code"))
            recorded = read_progress(folder / "removal")
            aside = read_progress(folder / "removal_1")
            self.assertEqual(("code", ["release"]), (aside["code"], aside["finished"]) if aside else None)
            self.assertEqual(b"plan", (folder / "removal_1" / "approval" / "plans" / "destroy.tfplan").read_bytes())
        guards.assert_called_once()
        called.assert_called_once()
        purged.assert_called_once()
        released.assert_not_called()
        self.assertEqual(["release", "apply", "purge", "state", "checks"], recorded["finished"] if recorded else None)
        self.assertEqual("new code", recorded["code"] if recorded else None)

    def test_a_whole_teardown_keeps_the_permanent_bucket_that_the_run_created_and_reports_it(self) -> None:
        listing = {"Versions": [{"Key": "state/dev/terraform.tfstate", "VersionId": "v1"}]}
        aws = RecordingAws([(("s3api", "head-bucket"), {}), (("s3api", "list-object-versions"), listing)])
        with (
            tempfile.TemporaryDirectory() as scratch,
            mock.patch.object(teardown, "ROOT", Path(scratch)),
            mock.patch.object(terraform_wrapper, "ROOT", Path(scratch)),
            mock.patch.object(teardown, "approved_plan_copy", return_value=Path(scratch) / "approved.tfplan"),
            mock.patch.object(teardown, "guard_problems", return_value=[]),
            mock.patch.object(teardown, "terraform", return_value="Apply complete! Resources: 0 added, 0 changed, 3 destroyed."),
            mock.patch("sys.stdout") as printed,
        ):
            folder = self.folder(scratch)
            self.assertEqual(0, teardown.destroy(aws, SETTINGS, RUN, "code"))
            checks = json.loads((folder / "removal" / "checks.json").read_text())
        self.assertEqual("the permanent bucket is kept", checks["retained_cost"])
        self.assertIn("the permanent bucket is kept", "".join(call.args[0] for call in printed.write.call_args_list))
        self.assertEqual([], aws.named("s3api", "delete-object") + aws.named("s3api", "delete-bucket"))

    def complete(self, scratch: str) -> RunBinding:
        """A finished teardown and the empty state file that Terraform leaves after it."""
        folder = self.folder(scratch)
        write_progress(folder / "removal", teardown.approval_binding("code", teardown.approval_bytes(folder), b"plan", None), list(teardown.STAGES))
        state = Path(scratch) / local_state.STATE_NAME
        state.write_text(json.dumps({"version": 4, "serial": 9, "lineage": "line", "resources": []}))
        return replace(RUN, state_keys=[str(state)])

    def test_a_complete_teardown_with_a_mistyped_account_is_refused(self) -> None:
        answers: Iterator[dict[str, str] | None] = iter([{}, None])
        aws = RecordingAws([(("s3api", "head-bucket"), lambda _: next(answers))])
        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(teardown, "ROOT", Path(scratch)), self.assertRaises(TeardownRefused) as refused:
            run = self.complete(scratch)
            teardown.destroy(aws, SETTINGS | {"AWS_ACCOUNT_ID": "another-account"}, run, "code")
        self.assertEqual("refused: the bucket is not owned by the account in AWS_ACCOUNT_ID", str(refused.exception))

    def test_a_complete_teardown_changes_nothing_when_the_account_owns_the_bucket_or_the_bucket_is_gone(self) -> None:
        answers: tuple[dict[str, str] | None, ...] = ({}, None)
        for answer in answers:
            aws = RecordingAws([(("s3api", "head-bucket"), answer)])
            with tempfile.TemporaryDirectory() as scratch, mock.patch.object(teardown, "ROOT", Path(scratch)), mock.patch("sys.stdout"):
                run = self.complete(scratch)
                self.assertEqual(0, teardown.destroy(aws, SETTINGS, run, "code"))
            self.assertEqual([], [call for call in aws.calls if call[:2] != ("s3api", "head-bucket")])


HOST = "module.host[0].aws_instance.host"


class NewRoundTest(unittest.TestCase):
    """A finished teardown counts only while the run holds nothing. Terraform, the services and the guards are stand-ins; the state file and the records of
    the run are real files."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "repository"
        self.enterContext(mock.patch.dict(os.environ, {"HOME": str(self.root.parent)}))
        for module in (teardown, terraform_wrapper):
            self.enterContext(mock.patch.object(module, "ROOT", self.root))
        self.binding = replace(RUN, backend="environment", state_keys=[str(state_file("dev"))])
        self.folder = self.root / "runs" / self.binding.run_id
        self.removal = self.folder / "removal"
        for name in ("plans", "teardown", "export"):
            (self.folder / name).mkdir(parents=True)
        self.state_folder = local_state.state_folder("dev")
        local_state.ensure_folder(self.state_folder)
        self.serial = 0
        self.problems: list[Problem] = []
        self.aws = RecordingAws([(("s3api", "head-bucket"), {})])
        self.guards = self.enterContext(mock.patch.object(teardown, "guard_problems", side_effect=lambda *_: self.problems))
        self.enterContext(mock.patch.object(teardown, "approved_plan_copy", return_value=self.root / "approved.tfplan"))
        self.applied = self.enterContext(mock.patch.object(teardown, "terraform", side_effect=self.terraform))
        self.purged = self.enterContext(mock.patch.object(teardown, "purge"))
        self.enterContext(mock.patch.object(teardown, "clean_bucket", return_value="the permanent bucket is kept"))
        self.remaining: set[str] = set()
        self.enterContext(mock.patch.object(teardown, "checked_removals", side_effect=self.checked))
        self.released = self.enterContext(mock.patch("scripts.infra.host.release_tailscale_device"))
        self.printed = self.enterContext(mock.patch("sys.stdout"))

    def checked(self, aws: Aws, listed: list[dict[str, str]]) -> list[dict[str, str]]:
        """Each removal as its service reports it: gone, unless the case says that it remains."""
        return [entry | {"reported": "still exists" if entry["service_id"] in self.remaining else "gone"} for entry in listed]

    def record(self, created: list[dict[str, str]], intent: dict[str, Any] | None = None) -> None:
        """Write the creation record beside the state as the wrapper leaves it."""
        (self.state_folder / "creation_record.json").write_text(json.dumps({"created": created, "intent": intent}))

    def terraform(self, run: RunBinding, arguments: list[str], timeout: float) -> str:
        self.state()
        return f"Apply complete! Resources: 0 added, 0 changed, 1 destroyed. serial {self.serial}"

    def state(self, *hosts: str | None) -> None:
        """Write the state file as Terraform leaves it, with one host for each service ID."""
        self.serial += 1
        instances = [{"attributes": {"id": found}} for found in hosts]
        held = [{"module": "module.host[0]", "mode": "managed", "type": "aws_instance", "name": "host", "instances": instances}] if hosts else []
        path = self.state_folder / local_state.STATE_NAME
        path.write_text(json.dumps({"version": 4, "serial": self.serial, "lineage": "line", "resources": held}))
        local_state.seal(self.state_folder)

    def host_up(self, name: str) -> None:
        """The run creates a host; the record and the inventory name it, and the owner saves and approves a destroy plan for it."""
        self.state(f"i-{name}")
        created = [{"address": HOST, "type": "aws_instance", "service_id": f"i-{name}"}]
        self.record([found | {"run_id": self.binding.run_id} for found in created])
        device = {"address": "tailscale device", "type": "tailscale_device", "service_id": f"n-{name}", "host_name": "example-host"}
        (self.folder / "inventory.json").write_text(json.dumps({"created": [*created, device]}))
        (self.folder / "plans" / "destroy.tfplan").write_bytes(f"plan {name}".encode())
        (self.folder / "plans" / "destroy_binding.json").write_text(json.dumps({"plan_sha256": name}))
        (self.folder / "teardown" / "approved_inventory.json").write_text(json.dumps({"application": [], "state_sha256": name}))
        for kept in ("manifest.json", "evidence.tar.gz", "receipt.json", "receipt.json.sig"):
            (self.folder / "export" / kept).write_text(f"{kept} of {name}")

    def destroy(self, code: str) -> str:
        """The text of one ``make host-destroy``, which must end with 0."""
        self.printed.reset_mock()
        self.assertEqual(0, teardown.destroy(self.aws, SETTINGS, self.binding, code))
        return "".join(call.args[0] for call in self.printed.write.call_args_list)

    def test_a_host_with_no_record_of_its_device_ends_with_the_name_to_look_for_and_not_with_every_removal_confirmed(self) -> None:
        """The host was deleted by hand and the run lost its device record: nothing can ask Tailscale about a device that no record names."""
        self.host_up("one")
        inventory = json.loads((self.folder / "inventory.json").read_text())
        (self.folder / "inventory.json").write_text(json.dumps({"created": inventory["created"][:1]}))
        printed = self.destroy("one")
        self.assertIn(f"not checked: the host's Tailscale device, which no record of the run names: remove platform-{SETTINGS['ENVIRONMENT']}", printed)
        self.assertNotIn("every removal is confirmed", printed)
        self.released.assert_not_called()

    def kept(self, folder: Path) -> dict[str, bytes]:
        return {str(path.relative_to(folder)): path.read_bytes() for path in sorted(folder.rglob("*")) if path.is_file()}

    def rounds(self) -> list[str]:
        return sorted(path.name for path in self.folder.glob("removal*"))

    def test_the_plain_second_run_after_a_finished_teardown_changes_nothing(self) -> None:
        self.host_up("one")
        self.destroy("one")
        before = self.kept(self.folder)
        self.assertIn("the teardown is already complete; nothing was changed", self.destroy("one"))
        self.assertEqual(before, self.kept(self.folder))
        self.assertEqual(1, self.applied.call_count)

    def test_a_host_that_was_created_after_a_finished_teardown_is_torn_down_in_a_round_of_its_own_beside_the_earlier_records(self) -> None:
        self.host_up("one")
        self.destroy("one")
        first = self.kept(self.removal)
        self.host_up("two")
        self.assertNotIn("already complete", self.destroy("two"))
        self.assertEqual(2, self.guards.call_count)
        self.assertEqual(2, self.applied.call_count)
        self.assertEqual(["n-one", "n-two"], [call.args[2] for call in self.released.call_args_list])
        self.assertEqual(["removal", "removal_1"], self.rounds())
        archived = self.kept(self.folder / "removal_1")
        self.assertEqual(first, {name: content for name, content in archived.items() if name in first})
        second = self.kept(self.removal)
        self.assertEqual("two", json.loads(second["progress.json"])["code"])
        self.assertIn("i-two", second["checks.json"].decode())
        self.assertIn("already complete", self.destroy("two"))
        self.host_up("three")
        self.destroy("three")
        self.assertEqual(["removal", "removal_1", "removal_2"], self.rounds())
        self.assertEqual(archived, self.kept(self.folder / "removal_1"))
        self.assertEqual(second, {name: content for name, content in self.kept(self.folder / "removal_2").items() if name in second})

    def test_each_round_keeps_the_plan_the_approval_the_evidence_and_the_raw_output_that_it_used(self) -> None:
        for name in ("one", "two"):
            self.host_up(name)
            self.destroy(name)
        for folder, name in (("removal_1", "one"), ("removal", "two")):
            approval = self.folder / folder / "approval"
            with self.subTest(folder=folder):
                self.assertEqual(f"plan {name}", (approval / "plans" / "destroy.tfplan").read_text())
                self.assertEqual(name, json.loads((approval / "teardown" / "approved_inventory.json").read_text())["state_sha256"])
                self.assertIn(f"i-{name}", (approval / "inventory.json").read_text())
                self.assertEqual(f"receipt.json of {name}", (approval / "export" / "receipt.json").read_text())
                self.assertEqual(f"evidence.tar.gz of {name}", (approval / "export" / "evidence.tar.gz").read_text())
                self.assertEqual(0o600, stat.S_IMODE((approval / "plans" / "destroy.tfplan").stat().st_mode))
        self.assertIn("serial 2", (self.folder / "removal_1" / "destroy_apply.txt").read_text())
        self.assertIn("serial 4", (self.folder / "raw" / "destroy_apply.txt").read_text())

    def test_a_new_round_that_a_guard_refuses_leaves_the_earlier_records_in_their_place(self) -> None:
        self.host_up("one")
        self.destroy("one")
        first = self.kept(self.removal)
        self.host_up("two")
        self.problems = [Problem(Refusal.RECEIPT_STALE, "a guard refused")]
        with self.assertRaises(TeardownRefused):
            self.destroy("two")
        self.assertEqual(["removal"], self.rounds())
        self.assertEqual(first, self.kept(self.removal))
        self.assertEqual(1, self.applied.call_count)

    def test_a_pending_intent_of_the_run_or_a_resource_with_no_id_is_never_a_complete_teardown(self) -> None:
        self.host_up("one")
        self.destroy("one")
        self.record([], {"run_id": self.binding.run_id, "configuration": "/srv/config", "creates": [HOST], "before": []})
        with self.assertRaisesRegex(TeardownRefused, "stopped before its creation record was complete: run make inventory, then make teardown-plan again"):
            self.destroy("one")
        self.record([])
        self.state(None)
        self.problems = [Problem(Refusal.STATE_CHANGED, "a guard refused")]
        with self.assertRaises(TeardownRefused):
            self.destroy("one")
        self.assertEqual((["removal"], 1), (self.rounds(), self.applied.call_count))

    def test_the_host_of_another_run_on_the_same_state_starts_no_new_round(self) -> None:
        self.host_up("one")
        self.destroy("one")
        self.state("i-of-another-run")
        self.assertIn("already complete", self.destroy("one"))
        self.assertEqual(1, self.applied.call_count)

    def test_a_resource_that_the_run_destroyed_and_another_run_made_again_under_the_same_id_starts_no_new_round(self) -> None:
        """T3. The record names the run that made the resource that the state holds now, so an entry of the first run cannot claim it."""
        self.host_up("one")
        self.destroy("one")
        self.state("i-one")
        self.record([{"address": HOST, "type": "aws_instance", "service_id": "i-one", "run_id": "20260102t0000-fedcba"}])
        self.assertIn("already complete", self.destroy("one"))
        self.assertEqual((["removal"], 1), (self.rounds(), self.applied.call_count))

    def carried(self, folder: Path) -> dict[str, str]:
        return {entry["service_id"]: entry["reported"] for entry in json.loads((folder / "checks.json").read_text())["carried"]}

    def test_a_new_round_also_checks_each_removal_of_an_earlier_round_whose_checks_did_not_pass(self) -> None:
        """T4. The first round's check says that its host still exists. A second host is made and destroyed."""
        self.host_up("one")
        self.remaining = {"i-one"}
        with self.assertRaisesRegex(TeardownRefused, "some removals are not confirmed"):
            self.destroy("one")
        self.host_up("two")
        with self.assertRaisesRegex(TeardownRefused, "some removals are not confirmed"):
            self.destroy("two")
        self.assertEqual(["removal", "removal_1"], self.rounds())
        self.assertEqual({"i-one": "still exists", "n-one": "gone"}, self.carried(self.removal))
        self.assertNotIn("checks", json.loads((self.removal / "progress.json").read_text())["finished"])
        with self.assertRaisesRegex(TeardownRefused, "some removals are not confirmed"):
            self.destroy("two")
        self.remaining = set()
        printed = self.destroy("two")
        self.assertIn(f"gone: {HOST} with the ID i-one, a removal of an earlier round whose checks did not all pass", printed)
        self.assertIn("every removal is confirmed through its service", printed)
        self.assertEqual({"i-one": "gone", "n-one": "gone"}, self.carried(self.removal))
        self.assertEqual(2, self.applied.call_count)
        self.host_up("three")
        self.destroy("three")
        self.assertEqual({}, self.carried(self.removal))

    def test_the_removals_of_every_round_since_the_last_confirmed_one_are_taken_over_also_after_a_stop_while_the_new_round_starts(self) -> None:
        self.host_up("one")
        self.remaining = {"i-one", "i-two"}
        with self.assertRaises(TeardownRefused):
            self.destroy("one")
        self.host_up("two")
        with mock.patch.object(teardown, "write_progress", side_effect=OSError("stopped")), self.assertRaises(OSError):
            self.destroy("two")
        self.assertEqual((["removal", "removal_1"], ["approval"]), (self.rounds(), sorted(path.name for path in self.removal.iterdir())))
        with self.assertRaises(TeardownRefused):
            self.destroy("two")
        self.assertEqual({"i-one": "still exists", "n-one": "gone"}, self.carried(self.removal))
        self.host_up("three")
        with self.assertRaises(TeardownRefused):
            self.destroy("three")
        self.assertEqual({"i-one": "still exists", "n-one": "gone", "i-two": "still exists", "n-two": "gone"}, self.carried(self.removal))

    def test_a_round_whose_apply_stage_could_not_be_recorded_is_set_aside_by_the_next_approval_and_its_removals_are_carried(self) -> None:
        """Review 3. The destroy ran, the disk was full when its stage was recorded, and a second host is made and approved for its own teardown."""
        self.host_up("one")
        record = teardown.write_progress

        def full(removal: Path, binding: dict[str, str], finished: list[str], released: Sequence[str] = ()) -> None:
            if "apply" in finished:
                raise OSError(errno.ENOSPC, "no space left on the device")
            record(removal, binding, finished, released)

        with mock.patch.object(teardown, "write_progress", side_effect=full), self.assertRaises(OSError):
            self.destroy("one")
        self.assertEqual(1, self.applied.call_count)
        first = self.kept(self.removal)
        self.assertEqual(["release"], json.loads(first["progress.json"])["finished"])
        self.host_up("two")
        self.remaining = {"i-one"}
        with self.assertRaisesRegex(TeardownRefused, "some removals are not confirmed"):
            self.destroy("two")
        self.assertEqual(["removal", "removal_1"], self.rounds())
        self.assertEqual(first, self.kept(self.folder / "removal_1"))
        self.assertEqual("plan one", (self.folder / "removal_1" / "approval" / "plans" / "destroy.tfplan").read_text())
        self.assertEqual("plan two", (self.removal / "approval" / "plans" / "destroy.tfplan").read_text())
        self.assertEqual({"i-one": "still exists", "n-one": "gone"}, self.carried(self.removal))
        self.assertEqual(["n-one", "n-two"], [call.args[2] for call in self.released.call_args_list])
        self.remaining = set()
        self.assertIn(f"gone: {HOST} with the ID i-one, a removal of an earlier round whose checks did not all pass", self.destroy("two"))

    def test_a_retry_of_the_same_approval_writes_no_file_of_the_approval_that_is_on_disk_again(self) -> None:
        """Review 4. The apply was interrupted and the disk is full at the retry: the round keeps the approval that it has, and a later approval for a
        second host still finds the removals of the first round."""
        self.host_up("one")
        self.applied.side_effect = WrapperError("terraform apply failed")
        with self.assertRaisesRegex(WrapperError, "^terraform apply failed$"):
            teardown.destroy(self.aws, SETTINGS, self.binding, "one")
        kept = self.kept(self.removal / "approval")
        self.assertIn("plans/destroy.tfplan", kept)
        with (
            mock.patch.object(teardown, "write_private", side_effect=OSError(errno.ENOSPC, "no space left on the device")),
            self.assertRaisesRegex(WrapperError, "^terraform apply failed$"),
        ):
            teardown.destroy(self.aws, SETTINGS, self.binding, "one")
        self.assertEqual(kept, self.kept(self.removal / "approval"))
        self.applied.side_effect = self.terraform
        self.host_up("two")
        self.remaining = {"i-one"}
        with self.assertRaisesRegex(TeardownRefused, "some removals are not confirmed"):
            self.destroy("two")
        self.assertEqual({"i-one": "still exists", "n-one": "gone"}, self.carried(self.removal))

    def test_the_same_code_with_another_export_keeps_the_new_approval(self) -> None:
        self.host_up("one")
        self.applied.side_effect = WrapperError("terraform apply failed")
        with self.assertRaises(WrapperError):
            teardown.destroy(self.aws, SETTINGS, self.binding, "one")
        (self.folder / "export" / "receipt.json").write_text("a second receipt")
        with self.assertRaises(WrapperError):
            teardown.destroy(self.aws, SETTINGS, self.binding, "one")
        self.assertEqual(b"a second receipt", self.kept(self.removal / "approval")["export/receipt.json"])

    def test_the_approval_and_the_record_of_a_round_are_kept_before_its_apply_starts_and_no_record_is_there_without_its_approval(self) -> None:
        self.host_up("one")
        with mock.patch.object(teardown, "keep_approval", side_effect=OSError("stopped")), self.assertRaises(OSError):
            self.destroy("one")
        self.assertIsNone(teardown.read_progress(self.removal))
        with mock.patch.object(teardown, "write_progress", side_effect=OSError("stopped")), self.assertRaises(OSError):
            self.destroy("one")
        self.assertEqual((0, 0), (self.applied.call_count, self.released.call_count))
        seen: list[tuple[str, list[str], str]] = []

        def apply(run: RunBinding, arguments: list[str], timeout: float) -> str:
            kept = json.loads((self.removal / "progress.json").read_text())
            seen.append((kept["code"], kept["finished"], (self.removal / "approval" / "plans" / "destroy.tfplan").read_text()))
            return self.terraform(run, arguments, timeout)

        self.applied.side_effect = apply
        self.destroy("one")
        self.assertEqual([("one", ["release"], "plan one")], seen)

    def test_a_round_that_was_set_aside_and_has_no_record_is_no_confirmed_round(self) -> None:
        """What cannot be read of an earlier round is never read as "its checks passed": its removals are carried from its approval."""
        self.host_up("one")
        self.remaining = {"i-one"}
        with self.assertRaises(TeardownRefused):
            self.destroy("one")
        self.host_up("two")
        with self.assertRaises(TeardownRefused):
            self.destroy("two")
        (self.folder / "removal_1" / "progress.json").unlink()
        with self.assertRaisesRegex(TeardownRefused, "some removals are not confirmed"):
            self.destroy("two")
        self.assertEqual({"i-one": "still exists", "n-one": "gone"}, self.carried(self.removal))

    def test_a_round_that_was_stopped_after_its_apply_is_finished_with_what_it_kept_whatever_the_run_folder_holds_now(self) -> None:
        self.host_up("one")
        self.purged.side_effect = AwsError("a delete failed")
        with self.assertRaises(AwsError):
            self.destroy("one")
        self.purged.side_effect = None
        # The owner runs make teardown-plan again: the state holds nothing now, so the inventory, the plan and the approval in the run's folder are new.
        (self.folder / "inventory.json").write_text(json.dumps({"created": []}))
        (self.folder / "plans" / "destroy.tfplan").write_bytes(b"a later plan")
        (self.folder / "teardown" / "approved_inventory.json").write_text(json.dumps({"application": [["other", "landing/a", "v1"]], "state_sha256": "later"}))
        with self.assertRaisesRegex(TeardownRefused, "finished only with the code that it started with.*progress.json.*run make host-destroy with that code"):
            self.destroy("later")
        self.purged.assert_called_once()
        self.assertIn("every removal is confirmed through its service", self.destroy("one"))
        self.assertEqual([], self.purged.call_args.args[2])
        self.assertIn("i-one", (self.removal / "checks.json").read_text())
        self.assertEqual((["removal"], 1, 1), (self.rounds(), self.applied.call_count, self.guards.call_count))

    def test_a_missing_state_file_is_no_proof_that_the_run_holds_nothing(self) -> None:
        self.host_up("one")
        self.destroy("one")
        (self.state_folder / local_state.STATE_NAME).unlink()
        with self.assertRaisesRegex(TeardownRefused, "the run's local state file cannot be used"):
            self.destroy("one")

    def test_a_host_that_was_created_after_an_unfinished_clean_up_starts_a_new_round_with_its_own_approval(self) -> None:
        self.host_up("one")
        self.purged.side_effect = AwsError("a delete failed")
        with self.assertRaises(AwsError):
            self.destroy("one")
        self.purged.side_effect = None
        self.host_up("two")
        self.destroy("two")
        self.assertEqual(["removal", "removal_1"], self.rounds())
        self.assertEqual(["release", "apply"], json.loads((self.folder / "removal_1" / "progress.json").read_text())["finished"])

    def test_a_device_that_no_earlier_attempt_released_is_logged_out_and_a_released_one_is_not_asked_again(self) -> None:
        self.host_up("one")
        self.applied.side_effect = WrapperError("the reply was lost")
        with self.assertRaises(WrapperError):
            self.destroy("one")
        with self.assertRaises(WrapperError):
            self.destroy("one")
        self.assertEqual(["n-one"], [call.args[2] for call in self.released.call_args_list])
        self.assertEqual((["removal"], 2), (self.rounds(), self.guards.call_count))
        self.host_up("two")
        self.applied.side_effect = self.terraform
        self.destroy("two")
        self.assertEqual(["n-one", "n-two"], [call.args[2] for call in self.released.call_args_list])


class WholeDestroyPlanTest(unittest.TestCase):
    """The guards read every delete target from the JSON of the saved destroy plan, so a partial JSON is refused and never read as "nothing is deleted".
    The plan must delete exactly the managed objects of the state that the command itself reads: a real state file and Terraform's reply for it."""

    TARGET: dict[str, Any] = {"address": HOST, "mode": "managed", "type": "aws_instance", "change": {"actions": ["delete"], "before": {"id": "i-1"}}}
    ITEM: dict[str, Any] = {"address": HOST, "mode": "managed", "type": "aws_instance", "values": {"id": "i-1"}}
    HELD: dict[str, Any] = {"values": {"root_module": {"resources": [ITEM]}}}

    def targets(
        self, plan: dict[str, Any], *held: dict[str, Any], shown: tuple[dict[str, Any], ...] | None = None, gone: Sequence[Sequence[str]] = ()
    ) -> list[tuple[str, str, str]]:
        """The delete targets of the saved ``plan`` on a state file that holds ``held``, each as ``terraform show -json`` prints it. Terraform's reply for
        the state shows ``shown``, which is ``held`` unless the case says otherwise."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        state = folder / local_state.STATE_NAME
        state.write_text(json.dumps({"version": 4, "serial": 1, "lineage": "line", "resources": [in_file(item) for item in held]}))
        listed = held if shown is None else shown
        reply = {"format_version": "1.0"} | ({"values": {"root_module": {"resources": list(listed)}}} if listed else {})
        with (
            mock.patch.object(teardown, "terraform", return_value=json.dumps(plan)),
            mock.patch.object(terraform_wrapper, "terraform", return_value=json.dumps(reply)),
        ):
            return teardown.saved_targets(replace(RUN, state_keys=[str(state)]), Path("approved.tfplan"), gone)

    def whole(self, **members: object) -> dict[str, Any]:
        return WHOLE_PLAN | {"applyable": True, "resource_changes": [self.TARGET], "prior_state": {"format_version": "1.0"} | self.HELD} | members

    def test_a_whole_plan_gives_its_delete_targets(self) -> None:
        self.assertEqual([(HOST, "aws_instance", "i-1")], self.targets(self.whole(), self.ITEM))
        self.assertEqual([], self.targets(WHOLE_PLAN))

    def test_an_object_that_terraform_kept_beside_its_replacement_is_a_target_of_its_own(self) -> None:
        deposed = self.TARGET | {"deposed": "0a1b2c3d", "change": {"actions": ["delete"], "before": {"id": "i-0"}}}
        held = [self.ITEM, self.ITEM | {"deposed_key": "0a1b2c3d", "values": {"id": "i-0"}}]
        prior = {"format_version": "1.0", "values": {"root_module": {"resources": held}}}
        self.assertEqual(
            [(HOST, "aws_instance", "i-1"), (HOST, "aws_instance", "i-0")],
            self.targets(self.whole(resource_changes=[self.TARGET, deposed], prior_state=prior), *held),
        )
        with self.assertRaisesRegex(TeardownRefused, "does not show the whole plan"):
            self.targets(self.whole(prior_state=prior), *held)

    def test_a_resource_that_a_moved_block_renames_is_a_target_at_its_new_address(self) -> None:
        """Terraform 1.16 names the object of a pending move only by its new address in a destroy plan: its type and service ID are those of the state."""
        renamed = "module.host[0].aws_instance.renamed"
        prior = {"format_version": "1.0", "values": {"root_module": {"resources": [self.ITEM | {"address": renamed}]}}}
        plan = self.whole(resource_changes=[self.TARGET | {"address": renamed}], prior_state=prior)
        self.assertEqual([(renamed, "aws_instance", "i-1")], self.targets(plan, self.ITEM))

    def test_a_plan_that_does_not_delete_exactly_the_objects_of_the_state_is_refused(self) -> None:
        """Review 3. What the reply does not show is never read as "the state holds nothing"."""
        other = {"address": "module.host[0].aws_iam_role.host", "mode": "managed", "type": "aws_iam_role", "values": {"id": "example_host"}}
        cases: dict[str, tuple[dict[str, Any], tuple[dict[str, Any], ...]]] = {
            "no prior state and no resource changes on a state that holds a host": (dict(WHOLE_PLAN), (self.ITEM,)),
            "a state that holds one object more": (self.whole(), (self.ITEM, other)),
            "a delete of an object that the state does not hold": (self.whole(), ()),
            "a delete of another object than the state holds": (self.whole(), (self.ITEM | {"values": {"id": "i-2"}},)),
            "an object of the state with another deposed key": (self.whole(), (self.ITEM | {"deposed_key": "0a1b2c3d"},)),
            "a replacement": (
                self.whole(resource_changes=[self.TARGET | {"change": {"actions": ["delete", "create"], "before": {"id": "i-1"}}}]),
                (self.ITEM,),
            ),
            "an object that the plan forgets": (
                self.whole(resource_changes=[self.TARGET | {"change": {"actions": ["forget"], "before": {"id": "i-1"}}}]),
                (self.ITEM,),
            ),
            "an empty action list": (self.whole(resource_changes=[self.TARGET | {"change": {"actions": [], "before": {"id": "i-1"}}}]), (self.ITEM,)),
            "a managed change that is no delete beside the deletes": (
                self.whole(
                    resource_changes=[self.TARGET, self.TARGET | {"address": "aws_iam_role.new", "type": "aws_iam_role", "change": {"actions": ["create"]}}]
                ),
                (self.ITEM,),
            ),
        }
        for label, (plan, held) in cases.items():
            with (
                self.subTest(label),
                self.assertRaisesRegex(TeardownRefused, "^refused before any deletion: .*does not show the whole plan.*run make teardown-plan again$"),
            ):
                self.targets(plan, *held)

    def test_an_object_that_was_deleted_outside_terraform_needs_the_word_that_the_binding_of_the_plan_keeps(self) -> None:
        """Review 4. Terraform 1.16 leaves such an object out of the destroy plan. The teardown plan kept the word of its refresh-only plan for it."""
        role = {"address": "module.host[0].aws_iam_role.host", "mode": "managed", "type": "aws_iam_role", "values": {"id": "example_host"}}
        word = ["aws_iam_role", "example_host", ""]
        self.assertEqual([(HOST, "aws_instance", "i-1")], self.targets(self.whole(), self.ITEM, role, gone=[word]))
        self.assertEqual([], self.targets(WHOLE_PLAN, role, gone=[word]))
        cases: dict[str, tuple[tuple[dict[str, Any], ...], list[Any]]] = {
            "no word": ((self.ITEM, role), []),
            "the word for another object": ((self.ITEM, role), [["aws_iam_role", "example_deploy", ""]]),
            "the word for another deposed key": ((self.ITEM, role), [["aws_iam_role", "example_host", "0a1b2c3d"]]),
            "one word for two objects": ((self.ITEM, role, role | {"address": "module.host[0].aws_iam_role.second"}), [word]),
            "the word for an object that the plan deletes": ((self.ITEM,), [["aws_instance", "i-1", ""]]),
            "a word of another form": ((self.ITEM, role), [word[:2]]),
            "words that are no list": ((self.ITEM, role), [None]),
        }
        for label, (held, gone) in cases.items():
            with (
                self.subTest(label),
                self.assertRaisesRegex(TeardownRefused, "^refused before any deletion: .*does not show the whole plan.*run make teardown-plan again$"),
            ):
                self.targets(self.whole(), *held, gone=gone)

    def test_a_word_for_an_object_outside_the_inventory_is_refused_so_no_missing_object_is_left_unasked(self) -> None:
        """Review 5. The teardown asks a service only about what its inventory names."""
        entry = {"address": "module.host[0].aws_iam_role.host", "type": "aws_iam_role", "service_id": "example_host"}
        cases: dict[str, tuple[list[Any], list[str]]] = {
            "a word that the inventory names": ([["aws_iam_role", "example_host", ""]], []),
            "another service ID": ([["aws_iam_role", "example_deploy", ""]], ["target_outside_inventory"]),
            "another type": ([["aws_iam_instance_profile", "example_host", ""]], ["target_outside_inventory"]),
            "no service ID": ([["aws_iam_role", "", ""]], ["target_outside_inventory"]),
        }
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        state = folder / local_state.STATE_NAME
        state.write_text(json.dumps({"version": 4, "serial": 1, "lineage": "line", "resources": []}))
        run = replace(RUN, state_keys=[str(state)])
        approved = {"application": [], "state_sha256": hashlib.sha256(state.read_bytes()).hexdigest()}
        for label, (gone, expected) in cases.items():
            documents = ({"created": [entry]}, {"plan_sha256": "0" * 64, "gone": gone}, approved)
            files = {name: json.dumps(document).encode() for name, document in zip(teardown.APPROVAL_FILES, documents, strict=True)}
            with (
                self.subTest(label),
                mock.patch.object(teardown, "saved_targets", return_value=[]),
                mock.patch.object(teardown, "binding_problems", return_value=[]),
                mock.patch.object(teardown, "bucket_entries", return_value=[]),
            ):
                problems = teardown.guard_problems(mock.Mock(), run, folder, "code", b"", folder / "plan", files, None)
                self.assertEqual(expected, [problem.code.value for problem in problems if problem.code == Refusal.TARGET_OUTSIDE_INVENTORY])

    def test_a_destroy_plan_that_deletes_what_another_run_created_is_refused(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        state = folder / local_state.STATE_NAME
        state.write_text(json.dumps({"version": 4, "serial": 1, "lineage": "line", "resources": [in_file(self.ITEM)]}))
        created = [{"address": HOST, "type": "aws_instance", "service_id": "i-1", "run_id": "20260102t0000-fedcba"}]
        (folder / "creation_record.json").write_text(json.dumps({"created": created, "intent": None}))
        with (
            mock.patch.object(teardown, "terraform", return_value=json.dumps(self.whole())),
            mock.patch.object(terraform_wrapper, "terraform", return_value=json.dumps({"format_version": "1.0"} | self.HELD)),
            self.assertRaisesRegex(TeardownRefused, "^refused before any deletion: the plan .*another run.*use that run's binding"),
        ):
            teardown.saved_targets(replace(RUN, state_keys=[str(state)]), Path("approved.tfplan"), ())

    def test_a_reply_for_the_state_that_is_not_whole_is_refused(self) -> None:
        with self.assertRaisesRegex(WrapperError, "does not show the whole state"):
            self.targets(self.whole(), self.ITEM, self.ITEM | {"address": "module.host[0].aws_instance.second", "values": {"id": "i-2"}}, shown=(self.ITEM,))

    def test_a_partial_plan_is_refused(self) -> None:
        """T5. A JSON with only its format version, and each other JSON that is not the whole destroy plan of its state."""
        kept = {"address": HOST, "mode": "managed", "type": "aws_instance", "change": {"actions": ["no-op"]}}
        plans: tuple[dict[str, Any], ...] = (
            {},
            {"format_version": "1.2"},
            {"resource_changes": [self.TARGET]},
            {"format_version": "1.2", "resource_changes": [self.TARGET], "prior_state": self.HELD},
            self.whole(format_version=1),
            self.whole(resource_changes=[]),
            self.whole(resource_changes=[kept]),
            self.whole(resource_changes=None),
            self.whole(prior_state=self.HELD),
            self.whole(complete=False),
            self.whole(errored=True),
            {name: value for name, value in self.whole().items() if name != "resource_changes"},
            {name: value for name, value in self.whole().items() if name != "timestamp"},
        )
        for plan in plans:
            with (
                self.subTest(plan=plan),
                self.assertRaisesRegex(TeardownRefused, "^refused before any deletion: .*does not show the whole plan.*run make teardown-plan again$"),
            ):
                self.targets(plan, self.ITEM)

    def test_a_delete_target_with_no_service_id_has_its_own_reason(self) -> None:
        problems = teardown.target_problems([(HOST, "aws_instance", "")], [], replace(RUN, provision_host=False), [])
        self.assertEqual([], [problem for problem in problems if problem.code == Refusal.TARGET_OUTSIDE_INVENTORY])
        problems = teardown.target_problems([("module.host[0].aws_security_group.host", "aws_security_group", "")], [], RUN, [])
        self.assertEqual(["target_unfinished"], [problem.code.value for problem in problems])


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
