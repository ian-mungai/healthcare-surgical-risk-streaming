"""A cloud test runner removes its recovery binding only when it has confirmed that every resource the binding names is gone.

Failure modes covered here:

- A runner whose bucket-create step timed out late (the binding names a bucket that may exist) saves "no bucket was created", deletes the binding and leaves the
  bucket.
- A runner whose binding names a bucket that is not a short-lived test bucket claims that no bucket was created and deletes the binding.
- A runner deletes its binding when its cleanup failed, kept the bucket, or could not confirm that S3 reports the bucket gone.
- The teardown fixture removes its bucket and its binding after a failure during or after the apply, which may have written a role or a state that only
  the binding and the state name.
- The refusal test of a wrong state location alters the genuine binding, and a timeout keeps the altered copy.
- A bucket create that was attempted and whose own AWS call timed out exits non-zero while the bucket may still land: the runner finds it missing (S3 answers
  404 right then) and removes the binding that is the only name of the bucket.
- The teardown fixtures' summary says that each fixture removed its own resources while a fixture kept its binding because resources remain.
- The cleanup reads the binding twice: an I/O error on the second read, after the first read showed that the create was attempted, hides that and lets the
  runner delete the binding that is the only name of the bucket. The cleanup reads the binding once.
- A create that refused an existing bucket of the same name (``bucket_creation`` is ``none``) created nothing, yet the runner sent delete requests for the
  prior fixture's object and bucket. ``none`` means that this run created nothing: no bucket and no object is removed.

The helper is in the tracked ``tests/e2e/run_record.py`` and runs everywhere. The runners of the cloud checks stay untracked; their tests run only where a
runner is on disk, with the cloud replaced by stand-ins, and are skipped elsewhere.
"""

from __future__ import annotations

import contextlib
import functools
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import aws_cli, results
from scripts.aws_cli import AwsError
from scripts.evidence import verify as evidence_verify
from scripts.evidence.manifest import build_manifest
from scripts.infra import local_state, state_bootstrap, teardown, terraform_wrapper
from scripts.ingestion.notice import Problem, Refusal
from scripts.process import TimeoutExpired
from tests.e2e import run_record
from tests.e2e.run_record import CREATE_STEP, StepTimedOut, named_bucket, read_binding, settle_binding, timed_command
from tests.fast import data_cache, run_minimal, run_registry
from tests.fast import test_e2e_step_deadlines as base
from tests.fast.aws_answers import answer_of
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_runner_tool_checks import listed_classes

CONFIGURATION = base.CONFIGURATION
TEST_BUCKET = "example-bucket-test-abcdef"
PROJECT_BUCKET = CONFIGURATION["S3_BUCKET"]
# Run IDs of the form that ``scripts/infra/state_bootstrap.py`` makes: a binding goes only when it holds one (``data_cache.bound_run``).
RUN_ID = "20261129t1200-abcdef"
LIVE_RUN_ID = "20261128t0900-fedcba"
MAY_REMAIN = "may remain"
NONE_CREATED = "no bucket was created"


def done(code: int = 0, text: str = "") -> subprocess.CompletedProcess[str]:
    return base.done(code, text)


# What the binding of a finished create says: the run made the bucket, and the create call's own reply named it. A removal needs both.
CREATED_BINDING = {"bucket": TEST_BUCKET, "bucket_mode": "short_lived", "bucket_creation": "created", "bucket_location": f"/{TEST_BUCKET}"}


def verified_binding() -> dict[str, Any]:
    state = str(state_bootstrap.state_file(CONFIGURATION["ENVIRONMENT"]))
    return {
        "bucket": TEST_BUCKET,
        "run_id": RUN_ID,
        "status": "verified",
        "backend": "environment",
        "workspace": "default",
        "state_keys": [state],
        **CREATED_BINDING,
    }


class ReadBindingTest(unittest.TestCase):
    def setUp(self) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="read_")
        self.addCleanup(scratch.cleanup)
        self.path = Path(scratch.name) / "binding.json"

    def test_no_file_is_none_and_a_file_that_cannot_be_read_as_a_json_object_is_an_empty_dict(self) -> None:
        self.assertIsNone(read_binding(self.path))
        for text in ("{not json", "[]", "7", ""):
            with self.subTest(text=text):
                self.path.write_text(text)
                self.assertEqual({}, read_binding(self.path))

    def test_a_file_that_is_there_but_fails_to_read_is_never_taken_for_an_absent_one(self) -> None:
        self.path.write_text(json.dumps({"bucket": TEST_BUCKET}))
        for error in (PermissionError("denied"), OSError("I/O error")):
            with self.subTest(error=type(error).__name__), mock.patch.object(Path, "read_text", side_effect=error):
                self.assertEqual({}, read_binding(self.path))
        self.path.unlink()
        self.path.mkdir()
        self.assertEqual({}, read_binding(self.path), "a directory where the binding should be is an unreadable binding")

    def test_a_file_is_read_once(self) -> None:
        self.path.write_text(json.dumps({"bucket": TEST_BUCKET}))
        with mock.patch.object(Path, "read_text", autospec=True, side_effect=Path.read_text) as reads:
            self.assertEqual({"bucket": TEST_BUCKET}, read_binding(self.path))
        self.assertEqual(1, reads.call_count)


class NamedBucketTest(unittest.TestCase):
    def test_no_binding_names_no_bucket_and_that_is_not_the_same_as_a_binding_that_names_none(self) -> None:
        self.assertIsNone(named_bucket(None))
        self.assertEqual("", named_bucket({}))

    def test_a_binding_that_cannot_be_read_or_names_no_string_names_no_bucket_but_is_still_a_binding(self) -> None:
        self.assertEqual("", named_bucket({"bucket": 7}))

    def test_a_binding_names_its_bucket(self) -> None:
        self.assertEqual(TEST_BUCKET, named_bucket({"bucket": TEST_BUCKET}))


class SettleBindingTest(unittest.TestCase):
    """What a runner says about its bucket when it closes, and whether its binding file can go."""

    def setUp(self) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="settle_")
        self.addCleanup(scratch.cleanup)
        self.path = Path(scratch.name) / "binding_x.json"
        self.remove = mock.Mock(return_value=("the bucket was deleted", True))

    def settle(self, *, started: bool = True, timed_out: StepTimedOut | None = None) -> tuple[str, bool]:
        return settle_binding(self.path, PROJECT_BUCKET, self.remove, started=started, timed_out=timed_out)

    def step_timeout(self, step: str) -> StepTimedOut:
        failure = StepTimedOut(f"{step} timed out after 5 seconds")
        failure.step = step
        return failure

    def test_a_run_that_stopped_before_its_create_step_created_no_bucket(self) -> None:
        self.assertEqual((NONE_CREATED, True), self.settle(started=False))
        self.remove.assert_not_called()

    def test_a_create_that_finished_and_wrote_no_binding_created_no_bucket_but_one_that_timed_out_may_have(self) -> None:
        text, settled = self.settle()
        self.assertTrue(text.startswith(NONE_CREATED))
        self.assertTrue(settled)
        text, settled = self.settle(timed_out=self.step_timeout(CREATE_STEP))
        self.assertNotIn(NONE_CREATED, text)
        self.assertIn(MAY_REMAIN, text)
        self.assertFalse(settled)
        self.remove.assert_not_called()

    def test_a_binding_that_cannot_be_read_or_names_a_bucket_that_is_no_test_bucket_is_kept_and_nothing_is_removed(self) -> None:
        for text in ("{not json", "{}", json.dumps({"bucket": PROJECT_BUCKET}), json.dumps({"bucket": "another-bucket"}), json.dumps({"bucket": 7})):
            with self.subTest(text=text):
                self.path.write_text(text)
                line, settled = self.settle()
                self.assertFalse(settled)
                self.assertIn(MAY_REMAIN, line)
                self.assertNotIn(NONE_CREATED, line)
                self.assertIn(self.path.name, line)
                self.remove.assert_not_called()

    def test_a_create_that_timed_out_keeps_the_binding_and_tries_no_cleanup_while_a_child_may_still_run(self) -> None:
        self.path.write_text(json.dumps({"bucket": TEST_BUCKET}))
        line, settled = self.settle(timed_out=self.step_timeout(CREATE_STEP))
        self.assertFalse(settled)
        self.assertIn(MAY_REMAIN, line)
        self.assertIn(self.path.name, line)
        self.remove.assert_not_called()

    def test_a_binding_whose_bucket_create_was_attempted_is_kept_and_nothing_is_removed_whichever_step_ended_the_run(self) -> None:
        self.path.write_text(json.dumps({"bucket": TEST_BUCKET, "bucket_creation": "attempted"}))
        for timed_out in (None, self.step_timeout("scripts.ingestion.cli publish")):
            with self.subTest(timed_out=timed_out):
                line, settled = self.settle(timed_out=timed_out)
                self.assertFalse(settled)
                self.assertIn(MAY_REMAIN, line)
                self.assertIn("attempted", line)
                self.assertIn(self.path.name, line)
                self.assertNotIn(NONE_CREATED, line)
        self.remove.assert_not_called()

    def test_a_binding_whose_bucket_create_finished_goes_through_the_removal(self) -> None:
        self.path.write_text(json.dumps(CREATED_BINDING))
        self.assertEqual(("the bucket was deleted", True), self.settle())
        self.remove.assert_called_once_with(TEST_BUCKET)

    def test_a_binding_whose_create_refused_an_existing_bucket_removes_no_bucket_and_no_object_and_goes(self) -> None:
        self.path.write_text(json.dumps({"bucket": TEST_BUCKET, "bucket_creation": "none"}))
        for timed_out in (None, self.step_timeout("scripts.ingestion.cli publish")):
            with self.subTest(timed_out=timed_out):
                line, settled = self.settle(timed_out=timed_out)
                self.assertTrue(settled)
                self.assertTrue(line.startswith(NONE_CREATED), line)
                self.assertNotIn(MAY_REMAIN, line)
        self.remove.assert_not_called()

    def test_a_create_that_timed_out_keeps_even_a_binding_that_says_none_because_a_child_may_still_run(self) -> None:
        self.path.write_text(json.dumps({"bucket": TEST_BUCKET, "bucket_creation": "none"}))
        line, settled = self.settle(timed_out=self.step_timeout(CREATE_STEP))
        self.assertFalse(settled)
        self.assertIn(MAY_REMAIN, line)
        self.remove.assert_not_called()

    def test_a_binding_that_says_none_and_names_no_test_bucket_is_still_kept(self) -> None:
        self.path.write_text(json.dumps({"bucket": PROJECT_BUCKET, "bucket_creation": "none"}))
        line, settled = self.settle()
        self.assertFalse(settled)
        self.assertIn(MAY_REMAIN, line)
        self.remove.assert_not_called()

    def test_the_binding_is_read_once_so_one_answer_gives_the_bucket_and_how_it_was_created(self) -> None:
        self.path.write_text(json.dumps(CREATED_BINDING))
        with mock.patch.object(Path, "read_text", autospec=True, side_effect=Path.read_text) as reads:
            self.settle()
        self.assertEqual(1, reads.call_count)

    def test_a_binding_that_shows_the_create_was_attempted_is_kept_although_every_later_read_of_it_fails(self) -> None:
        self.path.write_text(json.dumps({"bucket": TEST_BUCKET, "bucket_creation": "attempted"}))
        real = Path.read_text
        reads: list[Path] = []

        def read_text(path: Path, *arguments: Any, **options: Any) -> str:
            reads.append(path)
            if len(reads) > 1:
                raise OSError("I/O error")
            return real(path, *arguments, **options)

        with mock.patch.object(Path, "read_text", read_text):
            line, settled = self.settle()
        self.assertFalse(settled)
        self.assertIn("attempted", line)
        self.assertIn(MAY_REMAIN, line)
        self.remove.assert_not_called()

    def test_a_binding_whose_read_fails_for_any_reason_is_kept_with_the_bucket_that_may_remain_and_nothing_is_removed(self) -> None:
        self.path.write_text(json.dumps(CREATED_BINDING))
        for error in (OSError("I/O error"), PermissionError("denied"), UnicodeDecodeError("utf-8", b"", 0, 1, "bad")):
            with self.subTest(error=type(error).__name__), mock.patch.object(Path, "read_text", side_effect=error):
                line, settled = self.settle()
                self.assertFalse(settled)
                self.assertIn(MAY_REMAIN, line)
                self.assertNotIn(NONE_CREATED, line)
                self.assertIn(self.path.name, line)
        self.path.unlink()
        self.path.mkdir()
        line, settled = self.settle()
        self.assertFalse(settled)
        self.assertIn(MAY_REMAIN, line)
        self.remove.assert_not_called()

    def test_the_binding_of_a_test_bucket_goes_only_when_the_removal_confirmed_the_bucket_gone(self) -> None:
        self.path.write_text(json.dumps(CREATED_BINDING))
        self.assertEqual(("the bucket was deleted", True), self.settle())
        self.remove.assert_called_once_with(TEST_BUCKET)
        self.remove.return_value = ("bucket kept with 2 entries", False)
        line, settled = self.settle()
        self.assertFalse(settled)
        self.assertIn("bucket kept with 2 entries", line)
        self.assertIn(MAY_REMAIN, line)
        self.assertIn(self.path.name, line)

    def test_a_later_timeout_still_tries_the_cleanup_and_the_binding_goes_only_on_its_confirmation(self) -> None:
        self.path.write_text(json.dumps(CREATED_BINDING))
        later = self.step_timeout("scripts.ingestion.cli publish")
        self.assertEqual(("the bucket was deleted", True), self.settle(timed_out=later))
        self.remove.return_value = ("delete was sent but S3 still reports the bucket", False)
        self.assertFalse(self.settle(timed_out=later)[1])

    def test_a_timed_command_names_its_step_on_the_timeout_it_raises(self) -> None:
        with mock.patch.object(run_record, "run_command", side_effect=TimeoutExpired("python", 5)), self.assertRaises(StepTimedOut) as caught:
            timed_command("scripts.infra.state_bootstrap create", "python", ["-m", "x"], timeout=5)
        self.assertEqual(CREATE_STEP, caught.exception.step)


class RemovalCase(base.RunnerCase):
    """The answers of ``remove_test_bucket``: the second item is true only when S3 reported the bucket gone."""

    def aws_answers(self, head: list[Any], listing: dict[str, Any] | None = None, *, fails: bool = False) -> None:
        heads = iter(head)

        def answered(*arguments: str, **options: Any) -> Any:
            if fails:
                raise AwsError("a call failed")
            if arguments[1] == "head-bucket":
                return next(heads, {})
            return listing if arguments[1] == "list-object-versions" and listing is not None else {}

        self.aws.call.side_effect = answered

    def removal(self, *arguments: Any) -> tuple[str, bool]:
        with mock.patch.object(self.module, "GONE_DEADLINE_SECONDS", 0.2), mock.patch.object(self.module.time, "sleep", lambda seconds: None):
            result: tuple[str, bool] = self.module.remove_test_bucket(*arguments)
        return result

    def check_removal(self, call: Any) -> None:
        """The same five paths for each runner: gone, never there, kept for other contents, still reported and a failed call."""
        self.aws_answers([{}, None])
        self.assertTrue(call()[1], "S3 reported the bucket gone")
        self.aws_answers([None])
        self.assertTrue(call()[1], "S3 reports no such bucket, which is confirmed gone")
        self.aws_answers([{}], {"Versions": [{"Key": "other/key", "VersionId": "1"}]})
        self.assertFalse(call()[1], "the bucket holds an entry this run did not write")
        self.aws_answers([{}, {}, {}, {}, {}, {}, {}, {}])
        self.assertFalse(call()[1], "S3 still reports the bucket")
        self.aws_answers([], fails=True)
        self.assertFalse(call()[1], "a call failed")


class IngestionRemovalTest(RemovalCase):
    name = "ingestion_check"

    def test_a_removal_is_confirmed_only_when_s3_reports_the_bucket_gone(self) -> None:
        record = run_record.Record(feature="f", slug="s", rerun="r")
        self.check_removal(lambda: self.removal(self.aws, TEST_BUCKET, record))


class StateBootstrapRemovalTest(RemovalCase):
    name = "state_bootstrap"

    def test_a_removal_is_confirmed_only_when_s3_reports_the_bucket_gone(self) -> None:
        record = run_record.Record(feature="f", slug="s", rerun="r")
        entries = {"Versions": [{"Key": "other/key", "VersionId": "1"}]}
        shaped = {"blocks": {}, "versioning": "Enabled", "tags": {}}

        def readback(aws: Any, bucket: str) -> dict[str, Any]:
            listing = aws.call("s3api", "list-object-versions", "--bucket", bucket)
            return shaped | {"entries": len(listing.get("Versions", []))}

        with mock.patch.object(self.module, "readback", readback):
            self.aws_answers([{}, None], {})
            self.assertTrue(self.removal(self.aws, TEST_BUCKET, record)[1])
            self.aws_answers([None])
            self.assertTrue(self.removal(self.aws, TEST_BUCKET, record)[1])
            self.aws_answers([{}], entries)
            self.assertFalse(self.removal(self.aws, TEST_BUCKET, record)[1])
            self.aws_answers([{}] * 9, {})
            self.assertFalse(self.removal(self.aws, TEST_BUCKET, record)[1])
            self.aws_answers([], fails=True)
            self.assertFalse(self.removal(self.aws, TEST_BUCKET, record)[1])


class EnvironmentRemovalTest(RemovalCase):
    name = "environment_plan"

    def test_a_removal_is_confirmed_only_when_s3_reports_the_bucket_gone(self) -> None:
        record = run_record.Record(feature="f", slug="s", rerun="r")
        self.check_removal(lambda: self.removal(self.aws, TEST_BUCKET, Path(self.enterContext(tempfile.TemporaryDirectory())) / "terraform.tfstate", record))


class BindingCase(base.RunnerCase):
    """A runner run whose create step answers as the case says. ``create`` is one of ``timeout`` (the binding names the bucket and the step timed out),
    ``inner_timeout`` (the step itself finished with exit 1 after its own create-bucket call timed out, so the binding says the create was attempted),
    ``refused`` (the step refused a bucket of the same name that already exists: exit 1 and a binding that says this run created none), ``verified`` (the
    binding is whole and the step succeeded), ``project`` (the binding names the project's bucket), ``none`` (no binding is written and the
    step failed), ``unreadable`` (the binding is not JSON and the step failed). Every other command times out."""

    create = "verified"
    binding_glob = ""

    def answer(self, program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        if "scripts.infra.state_bootstrap" in args and "create" in args:
            path = Path(args[args.index("--binding") + 1])
            if self.create == "timeout":
                path.write_text(json.dumps(verified_binding() | {"status": "planned", "bucket_creation": "attempted"}))
                raise TimeoutExpired(program, options["timeout"])
            if self.create == "verified":
                path.write_text(json.dumps(verified_binding()))
            elif self.create == "inner_timeout":
                path.write_text(json.dumps(verified_binding() | {"status": "planned", "bucket_creation": "attempted"}))
                return done(1, "the create-bucket call timed out")
            elif self.create == "refused":
                path.write_text(json.dumps(verified_binding() | {"status": "planned", "bucket_creation": "none"}))
                return done(1, "the bucket already exists and this run did not create it")
            elif self.create == "project":
                path.write_text(json.dumps(verified_binding() | {"bucket": PROJECT_BUCKET}))
            elif self.create == "keyless":
                path.write_text(json.dumps({key: value for key, value in verified_binding().items() if key != "state_keys"}))
            elif self.create == "unreadable":
                path.write_text("{not json")
                return done(1)
            else:
                return done(1)
            return done()
        if "scripts.ingestion.fetch_list" in args:
            return done()
        raise TimeoutExpired(program, options["timeout"])

    def patched_run(self) -> int:
        """Run the runner's ``main`` with the stand-ins that its cases need."""
        return self.run_main()

    def bindings(self) -> list[Path]:
        return sorted((self.root / "runs").glob(self.binding_glob))

    def cleanup_text(self) -> str:
        text: str = self.saved()["cleanup"]
        return text

    def assert_kept_with_resources_that_may_remain(self) -> None:
        self.assertEqual(1, len(self.bindings()), "the binding is kept")
        self.assertIn(MAY_REMAIN, self.cleanup_text())
        self.assertNotIn(NONE_CREATED, self.cleanup_text())
        self.assertIn(self.bindings()[0].name, self.cleanup_text())

    def assert_attempted_create_kept(self) -> None:
        """The run's own create call timed out, and S3 then answers that the bucket does not exist: the real removal would call that gone."""
        self.aws.call.side_effect = lambda *arguments, **options: None
        self.assertEqual(1, self.run_attempt())
        self.assert_kept_with_resources_that_may_remain()
        self.assertIn("attempted", self.cleanup_text())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def run_attempt(self) -> int:
        self.create = "inner_timeout"
        return self.patched_run()

    def prior_object_key(self) -> str:
        """A key under which the runner's own removal would delete an object that it finds in the bucket."""
        return "landing/prior_fixture/object"

    def assert_attempted_create_kept_when_a_late_read_fails(self) -> None:
        """The runner reads the binding once after its create step. Every read after the second fails, so a cleanup that reads the binding twice loses the
        word ``attempted`` and, as S3 then answers that the bucket does not exist, removes the binding."""
        self.aws.call.side_effect = lambda *arguments, **options: None
        real = Path.read_text
        reads: list[Path] = []

        def read_text(path: Path, *arguments: Any, **options: Any) -> str:
            if path.name.startswith("binding_"):
                reads.append(path)
                if len(reads) > 2:
                    raise OSError("I/O error")
            return real(path, *arguments, **options)

        with mock.patch.object(Path, "read_text", read_text):
            self.assertEqual(1, self.run_attempt())
        self.assert_kept_with_resources_that_may_remain()
        self.assertIn("attempted", self.cleanup_text())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def assert_refused_create_removes_nothing(self) -> None:
        """The bucket named by the binding exists and holds an object of the prior fixture, which this run's own removal would delete."""
        listing = {"Versions": [{"Key": self.prior_object_key(), "VersionId": "1"}]}
        self.aws.call.side_effect = lambda *arguments, **options: listing if arguments[1] == "list-object-versions" else {}
        self.create = "refused"
        self.assertEqual(1, self.patched_run())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)], "no object and no bucket is removed")
        self.assertEqual([], self.bindings(), "the run created nothing, so its binding goes")
        self.assertTrue(self.cleanup_text().startswith(NONE_CREATED), self.cleanup_text())
        self.assertNotIn(MAY_REMAIN, self.cleanup_text())

    def assert_nothing_created(self) -> None:
        self.assertEqual([], self.bindings())
        self.assertTrue(self.cleanup_text().startswith(NONE_CREATED), self.cleanup_text())


class CleanupBindingCase(BindingCase):
    """Cases for the runners whose ``remove_test_bucket`` returns its text and whether S3 confirmed the bucket gone."""

    def run_with(self, create: str, removal: Any = None) -> tuple[int, mock.Mock]:
        self.create = create
        cleanup = mock.Mock(**({"side_effect": AssertionError("no cleanup")} if removal is None else {"return_value": removal}))
        with mock.patch.object(self.module, "remove_test_bucket", cleanup):
            return self.patched_run(), cleanup

    def test_a_create_that_timed_out_keeps_its_binding_says_the_bucket_may_remain_and_removes_nothing_while_a_child_may_still_run(self) -> None:
        code, cleanup = self.run_with("timeout")
        self.assertEqual(1, code)
        self.assert_kept_with_resources_that_may_remain()
        cleanup.assert_not_called()
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def test_a_create_whose_own_call_timed_out_keeps_the_binding_although_s3_then_reports_no_such_bucket(self) -> None:
        self.assert_attempted_create_kept()

    def test_a_create_whose_own_call_timed_out_keeps_the_binding_although_s3_then_reports_no_such_bucket_and_a_later_read_of_the_binding_fails(self) -> None:
        self.assert_attempted_create_kept_when_a_late_read_fails()

    def test_a_create_that_refused_a_bucket_that_already_existed_removes_no_object_and_no_bucket_and_drops_its_binding(self) -> None:
        self.assert_refused_create_removes_nothing()

    def test_a_binding_that_names_the_project_s_bucket_is_kept_and_nothing_is_removed(self) -> None:
        code, cleanup = self.run_with("project")
        self.assertEqual(1, code)
        self.assert_kept_with_resources_that_may_remain()
        cleanup.assert_not_called()

    def test_an_unreadable_binding_is_kept(self) -> None:
        code, cleanup = self.run_with("unreadable")
        self.assertEqual(1, code)
        self.assert_kept_with_resources_that_may_remain()
        cleanup.assert_not_called()

    def test_a_create_that_finished_without_writing_a_binding_created_no_bucket(self) -> None:
        code, cleanup = self.run_with("none")
        self.assertEqual(1, code)
        self.assert_nothing_created()
        cleanup.assert_not_called()

    def test_the_binding_goes_only_when_the_cleanup_confirmed_the_bucket_gone(self) -> None:
        for gone in (False, True):
            with self.subTest(gone=gone):
                for path in self.bindings():
                    path.unlink()
                for folder in [path for path in (self.root / "runs").iterdir() if path.is_dir()]:
                    shutil.rmtree(folder)
                self.run_with("verified", ("the cleanup said so", gone))
                self.assertEqual(not gone, bool(self.bindings()))
                self.assertIn("the cleanup said so", self.cleanup_text())
                if not gone:
                    self.assertIn(MAY_REMAIN, self.cleanup_text())
                    self.assertIn(self.bindings()[0].name, self.cleanup_text())


class IngestionBindingTest(CleanupBindingCase):
    """The shared cases for a runner in the minimal form: the record's cleanup answer is the read-back's fixed text, and the flags of the observation that
    settles the binding say whether a bucket was made, whether a create's outcome is unknown and whether the binding is kept."""

    name = "ingestion_check"
    binding_glob = "binding_ingestion_check_*.json"

    def setUp(self) -> None:
        private_tempdir(self)
        super().setUp()
        self.enterContext(mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: "abcd0123")))

    def settle_flags(self) -> str:
        (found,) = (item["observed"] for item in self.saved()["observations"] if item["expected"] == self.module.SETTLE_STEP and item["step"] == "teardown"
                    and "binding" in item["observed"])  # fmt: skip
        return str(found)

    def assert_kept_with_resources_that_may_remain(self) -> None:
        self.assertEqual(1, len(self.bindings()), "the binding is kept")
        self.assertEqual((run_minimal.LEFT, "fail"), (self.saved()["cleanup"], self.saved()["outcome"]))
        self.assertIn("the run made no bucket: False", self.settle_flags())
        self.assertIn("the binding is kept: True", self.settle_flags())

    def assert_attempted_create_kept(self) -> None:
        self.aws.call.side_effect = lambda *arguments, **options: None
        self.assertEqual(1, self.run_attempt())
        self.assert_kept_with_resources_that_may_remain()
        self.assertIn("a create was sent whose outcome is not known: True", self.settle_flags())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def assert_attempted_create_kept_when_a_late_read_fails(self) -> None:
        self.aws.call.side_effect = lambda *arguments, **options: None
        real = Path.read_text
        reads: list[Path] = []

        def read_text(path: Path, *arguments: Any, **options: Any) -> str:
            if path.name.startswith("binding_"):
                reads.append(path)
                if len(reads) > 2:
                    raise OSError("I/O error")
            return real(path, *arguments, **options)

        with mock.patch.object(Path, "read_text", read_text):
            self.assertEqual(1, self.run_attempt())
        self.assert_kept_with_resources_that_may_remain()
        self.assertIn("a create was sent whose outcome is not known: True", self.settle_flags())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def assert_refused_create_removes_nothing(self) -> None:
        listing = {"Versions": [{"Key": self.prior_object_key(), "VersionId": "1"}]}
        self.aws.call.side_effect = lambda *arguments, **options: listing if arguments[1] == "list-object-versions" else {}
        self.create = "refused"
        self.assertEqual(1, self.patched_run())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)], "no object and no bucket is removed")
        self.assert_nothing_created()

    def assert_nothing_created(self) -> None:
        self.assertEqual([], self.bindings(), "the run created nothing, so its binding goes")
        self.assertEqual(run_minimal.CLEAN, self.saved()["cleanup"])
        self.assertIn("the run made no bucket: True", self.settle_flags())

    def test_the_binding_goes_only_when_the_cleanup_confirmed_the_bucket_gone(self) -> None:
        for gone in (False, True):
            with self.subTest(gone=gone):
                for path in self.bindings():
                    path.unlink()
                for folder in [path for path in (self.root / "runs").iterdir() if path.is_dir()]:
                    shutil.rmtree(folder)
                _, cleanup = self.run_with("verified", ("the cleanup said so", gone))
                cleanup.assert_called_once()
                self.assertEqual(not gone, bool(self.bindings()))
                self.assertEqual(run_minimal.CLEAN if gone else run_minimal.LEFT, self.saved()["cleanup"])

    def patched_run(self) -> int:
        version = self.module.ObjectVersion("landing/k", "v1", 1, "2026-01-01T00:00:00Z", True, False)
        with (
            mock.patch.object(self.module, "read_sample", lambda scratch: ({"a/1.vital": b"x", "a/2.vital": b"y"}, {"a/3.vital": b"z"})),
            mock.patch.object(self.module, "put_version", lambda *arguments: version),
            mock.patch.object(self.module, "S3Store", mock.MagicMock()),
        ):
            return self.run_main()

    def test_a_run_that_stopped_before_its_create_step_created_no_bucket_and_has_no_binding(self) -> None:
        with mock.patch.object(self.module, "remove_test_bucket", mock.Mock(side_effect=AssertionError("no cleanup"))):
            self.assertEqual(1, self.run_main())
        self.assert_nothing_created()


class MinimalBinding:
    """The expectations of a runner in the minimal form: its record's cleanup answer and the flags of the observation that settles the run's binding."""

    def setUp(self: Any) -> None:
        private_tempdir(self)
        super().setUp()  # type: ignore[misc]
        self.enterContext(mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: base.RUN_HEX)))
        self.enterContext(listed_classes())

    def settle_flags(self: Any) -> str:
        found = [item["observed"] for item in self.saved()["observations"] if item["expected"] == self.module.SETTLE_STEP]
        return str(found[-1]) if found else ""

    def assert_kept_with_resources_that_may_remain(self: Any) -> None:
        self.assertEqual(1, len(self.bindings()), "the binding is kept")
        self.assertEqual((run_minimal.LEFT, "fail"), (self.saved()["cleanup"], self.saved()["outcome"]))
        self.assertNotIn("the run made no bucket: True", self.settle_flags())

    def assert_attempted_create_kept(self: Any) -> None:
        """The run's own create call timed out, and S3 then answers that the bucket does not exist: the real removal would call that gone."""
        self.aws.call.side_effect = lambda *arguments, **options: None
        self.assertEqual(1, self.run_attempt())
        self.assert_kept_with_resources_that_may_remain()
        self.assertIn("a create was sent whose outcome is not known: True", self.settle_flags())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def assert_attempted_create_kept_when_a_late_read_fails(self: Any) -> None:
        """The runner reads the binding once after its create step. Every read after the second fails, so a cleanup that reads the binding twice loses the
        word ``attempted`` and, as S3 then answers that the bucket does not exist, removes the binding."""
        self.aws.call.side_effect = lambda *arguments, **options: None
        real = Path.read_text
        reads: list[Path] = []

        def read_text(path: Path, *arguments: Any, **options: Any) -> str:
            if path.name.startswith("binding_"):
                reads.append(path)
                if len(reads) > 2:
                    raise OSError("I/O error")
            return real(path, *arguments, **options)

        with mock.patch.object(Path, "read_text", read_text):
            self.assertEqual(1, self.run_attempt())
        self.assert_kept_with_resources_that_may_remain()
        self.assertIn("a create was sent whose outcome is not known: True", self.settle_flags())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def assert_refused_create_removes_nothing(self: Any) -> None:
        """The bucket named by the binding exists and holds an object of the prior fixture, which this run's own removal would delete."""
        listing = {"Versions": [{"Key": self.prior_object_key(), "VersionId": "1"}]}
        self.aws.call.side_effect = lambda *arguments, **options: listing if arguments[1] == "list-object-versions" else {}
        self.create = "refused"
        self.assertEqual(1, self.patched_run())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)], "no object and no bucket is removed")
        self.assert_nothing_created()

    def assert_nothing_created(self: Any) -> None:
        self.assertEqual([], self.bindings(), "the run created nothing, so its binding goes")
        self.assertEqual(run_minimal.CLEAN, self.saved()["cleanup"])
        self.assertIn("the run made no bucket: True", self.settle_flags())

    def test_the_binding_goes_only_when_the_cleanup_confirmed_the_bucket_gone(self: Any) -> None:
        for gone in (False, True):
            with self.subTest(gone=gone):
                for path in self.bindings():
                    path.unlink()
                for folder in [path for path in (self.root / "runs").iterdir() if path.is_dir()]:
                    shutil.rmtree(folder)
                _, cleanup = self.run_with("verified", ("the cleanup said so", gone))
                cleanup.assert_called_once()
                self.assertEqual(not gone, bool(self.bindings()))
                self.assertEqual(run_minimal.CLEAN if gone else run_minimal.LEFT, self.saved()["cleanup"])


class StateBootstrapBindingTest(MinimalBinding, CleanupBindingCase):
    name = "state_bootstrap"

    def patched_run(self) -> int:
        first = {
            "blocks": self.module.BLOCKS,
            "versioning": "Enabled",
            "tags": {"Project": CONFIGURATION["PROJECT_NAME"], "Environment": CONFIGURATION["ENVIRONMENT"]},
            "entries": 0,
        }
        with mock.patch.object(self.module, "readback", lambda aws, bucket: first):
            return self.run_main()

    def bindings(self) -> list[Path]:
        return [path for path in (self.root / "runs").glob("binding_state_bootstrap_*.json") if "second" not in path.name]


class EnvironmentBindingTest(MinimalBinding, BindingCase):
    name = "environment_plan"

    def bindings(self) -> list[Path]:
        return [path for path in (self.root / "runs").glob("binding_environment_plan_*.json") if "refusal" not in path.name]

    def run_with(self, create: str, removal: Any = None) -> tuple[int, mock.Mock]:
        self.create = create
        cleanup = mock.Mock(**({"side_effect": AssertionError("no cleanup")} if removal is None else {"return_value": removal}))
        with mock.patch.object(self.module, "EXPECTED_CREATES", []), mock.patch.object(self.module, "remove_test_bucket", cleanup):
            return self.run_main(), cleanup

    def answer(self, program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        if "scripts.infra.terraform_wrapper" in args and "plan" in args and self.create in ("verified", "keyless"):
            return done(1)
        return super().answer(program, args, **options)

    def test_a_create_that_timed_out_keeps_its_binding_and_says_the_bucket_may_remain(self) -> None:
        code, cleanup = self.run_with("timeout")
        self.assertEqual(1, code)
        self.assert_kept_with_resources_that_may_remain()
        cleanup.assert_not_called()

    def patched_run(self) -> int:
        with mock.patch.object(self.module, "EXPECTED_CREATES", []):
            return self.run_main()

    def test_a_create_whose_own_call_timed_out_keeps_the_binding_although_s3_then_reports_no_such_bucket(self) -> None:
        self.assert_attempted_create_kept()

    def test_a_create_whose_own_call_timed_out_keeps_the_binding_although_s3_then_reports_no_such_bucket_and_a_later_read_of_the_binding_fails(self) -> None:
        self.assert_attempted_create_kept_when_a_late_read_fails()

    def prior_object_key(self) -> str:
        return str(verified_binding()["state_keys"][0])

    def test_a_create_that_refused_a_bucket_that_already_existed_removes_no_object_and_no_bucket_and_drops_its_binding(self) -> None:
        self.assert_refused_create_removes_nothing()

    def test_a_binding_that_names_the_project_s_bucket_is_kept_and_nothing_is_removed(self) -> None:
        code, cleanup = self.run_with("project")
        self.assertEqual(1, code)
        self.assert_kept_with_resources_that_may_remain()
        cleanup.assert_not_called()

    def test_a_create_that_finished_without_writing_a_binding_created_no_bucket(self) -> None:
        code, cleanup = self.run_with("none")
        self.assertEqual(1, code)
        self.assert_nothing_created()
        cleanup.assert_not_called()

    def test_a_binding_without_state_keys_is_kept_and_the_bucket_is_not_touched_because_its_own_entries_cannot_be_told_from_others(self) -> None:
        self.create = "keyless"
        with mock.patch.object(self.module, "EXPECTED_CREATES", []):
            code = self.run_main()
        self.assertEqual(1, code)
        self.assert_kept_with_resources_that_may_remain()
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])


def printed_by(module: Any, error: Exception, command: list[str], seam: str) -> tuple[int, str]:
    """The exit code and the error stream of the project command ``module`` when its step ``seam`` raises ``error``: the command's own ``main`` formats it."""
    errors = io.StringIO()

    def raises(*_: Any, **__: Any) -> Any:
        raise error

    with (
        mock.patch.object(module, "load_configuration", lambda: dict(CONFIGURATION)),
        mock.patch.object(module, "load_run", lambda path: SimpleNamespace(run_id="r")),
        mock.patch.object(module, "bucket_problem", lambda run, configuration: None, create=True),
        mock.patch.object(module, "Aws", lambda *_, **__: None, create=True),
        mock.patch.object(module, seam, raises),
        mock.patch.object(sys, "argv", command),
        mock.patch.object(sys, "stderr", errors),
    ):
        code: int = module.main()
    return code, errors.getvalue()


# The clause that the guard's refusal gives for its file of reasons (``terraform_wrapper.kept_note``), and every closed code, which a stand-in teardown
# keeps so that each case of the runner finds its own; it then shows the row of the first.
REASONS_CLAUSE = "its list of reasons is in the run's raw folder as teardown_refusal.txt"
EVERY_CODE = tuple(sorted(code.value for code in Refusal))


def teardown_refusal(*codes: Refusal) -> tuple[int, str]:
    refused = teardown.FixedTeardownRefused(f"{teardown.GUARD_REFUSAL}; {REASONS_CLAUSE}").coded(*codes)
    return printed_by(teardown, refused, ["teardown", "destroy", "--confirm", "x"], "destroy")


def write_reasons(folder: Path, codes: tuple[str, ...] = ("entry_not_approved", "receipt_stale")) -> None:
    """Write the file of reasons in the run's raw folder, as the guard's refusal does: the code of each reason, one a line."""
    (folder / "raw").mkdir(parents=True, exist_ok=True)
    (folder / "raw" / "teardown_refusal.txt").write_text("".join(f"{code}\n" for code in codes))


# What the wrapper prints for each refused apply of the plan runner: the fixed advice of its one reason and its closed code.
WRONG_CODE_REFUSAL = (1, "refused: plan code differs\n")
OTHER_LOCATION_REFUSAL = (1, "refused: plan other location\n")


def apply_refusal(problem: Problem) -> tuple[int, str]:
    refused = terraform_wrapper.FixedWrapperError(f"refused before any change: {problem}").coded(problem.code)
    return printed_by(terraform_wrapper, refused, ["wrapper", "apply", "--confirm", "x"], "apply_plan")


def state_command(folder: Path, command: str, *, blocks_off: tuple[str, ...] = (), versioning: str = "Enabled", short_lived: bool = True) -> tuple[int, str]:
    """The exit code and the error stream of the real ``verify`` or ``create`` of the state bootstrap, over a stand-in S3 that holds the run's own bucket:
    ``create`` runs on a binding that says that this run created none, or, with ``short_lived=False``, asks for the permanent bucket."""
    run_id = "20261129t1200-abcdef"
    binding = state_bootstrap.RunBinding(
        run_id=run_id,
        commit="a" * 40,
        backend="environment",
        region=CONFIGURATION["AWS_REGION"],
        bucket=state_bootstrap.short_lived_bucket_name(CONFIGURATION["S3_BUCKET"], run_id),
        workspace="default",
        state_keys=[str(state_bootstrap.state_file(CONFIGURATION["ENVIRONMENT"]))],
        status="verified",
        bucket_creation="none" if command == "create" else "created",
        bucket_mode="short_lived",
    )
    path = folder / "binding.json"
    path.write_text(json.dumps(binding.__dict__))
    tags = [{"Key": key, "Value": value} for key, value in state_bootstrap.required_tags(CONFIGURATION).items()]
    replies = {
        "head-bucket": {},
        "get-public-access-block": {"PublicAccessBlockConfiguration": {name: name not in blocks_off for name in state_bootstrap.BLOCK_NAMES}},
        "get-bucket-versioning": {"Status": versioning},
        "get-bucket-tagging": {"TagSet": tags},
    }
    aws = mock.Mock(call=mock.Mock(side_effect=lambda *arguments, **_: replies[arguments[1]]))
    aws.answer.side_effect = lambda *arguments, **options: answer_of(aws.call(*arguments, **options))
    errors = io.StringIO()
    with mock.patch.object(state_bootstrap, "RUNS", folder), mock.patch.object(sys, "stderr", errors), mock.patch.object(sys, "stdout", io.StringIO()):
        if command == "verify":
            code = state_bootstrap.verify(aws, CONFIGURATION, path)
        else:
            code = state_bootstrap.create(aws, CONFIGURATION, path, short_lived=short_lived)
    return code, errors.getvalue()


def verify_of_an_incomplete_export(folder: Path) -> tuple[int, str, str]:
    """The exit code, the error stream and the file of reasons of the real evidence verification of an export whose archive lacks the inventory."""
    run_folder = folder / "runs" / "r"
    (run_folder / "export").mkdir(parents=True)
    (run_folder / "inventory.json").write_text("{}")
    (run_folder / "export" / "manifest.json").write_text(json.dumps(build_manifest(run_folder, "r", "c")))
    with tarfile.open(run_folder / "export" / "evidence.tar.gz", "w:gz"):
        pass
    key = folder / "key"
    key.write_text("key")
    errors = io.StringIO()
    with (
        mock.patch.object(evidence_verify, "ROOT", folder),
        mock.patch.object(evidence_verify, "load_run", lambda path: SimpleNamespace(run_id="r", commit="c")),
        mock.patch.object(evidence_verify, "load_configuration", lambda: {"EVIDENCE_VERIFIER_KEY": str(key)}),
        mock.patch.object(sys, "argv", ["verify"]),
        mock.patch.object(sys, "stderr", errors),
    ):
        code = evidence_verify.main()
    return code, errors.getvalue(), (run_folder / "verify_problems.txt").read_text()


def verified_with(folder: Path, code: int, errors: str, kept: str | None, *_: Any, **__: Any) -> subprocess.CompletedProcess[str]:
    """The evidence verification as a stand-in: it writes ``kept`` as its file of reasons (none when it is None), then answers."""
    if kept is not None:
        (folder / "verify_problems.txt").write_text(kept)
    return subprocess.CompletedProcess(["x"], code, "", errors)


def not_the_refusal(code: int, errors: str) -> list[tuple[str, int, str]]:
    """What is not the refusal that printed ``errors`` with exit ``code``."""
    return [
        ("a signal with the same words", -15, errors),
        ("a signal, silent", -15, ""),
        ("another exit", 2, errors),
        ("an exit of 0", 0, errors),
        ("silent", code, ""),
        ("a line more", code, errors + "Traceback\n"),
    ]


@contextlib.contextmanager
def no_journal(root: Path) -> Iterator[None]:
    """A teardown journal that cannot be written. The run then keeps its temporary folder, so that folder goes under ``root``, the test's own."""
    held = tempfile.mkdtemp(dir=root)
    failing = mock.Mock(side_effect=OSError("the journal cannot be written"))
    with mock.patch.object(tempfile, "tempdir", held), mock.patch.object(run_registry.Journal, "append", failing):
        yield


class OccupiedPaths:
    """A runner whose token repeats an earlier run's finds that run's files at its paths: it dispatches no command, removes nothing and leaves them."""

    # The runner's binding path and the path of its copy, and the arguments of its run.
    paths: tuple[str, str] = ("", "")
    arguments: tuple[str, ...] = ()

    def reaches_its_create(self: Any) -> contextlib.AbstractContextManager[object]:
        """What the run needs, besides free paths, to reach its create over the stand-ins."""
        return contextlib.nullcontext()

    def creates(self: Any) -> list[list[str]]:
        return [args for _, args, _ in self.launched if "create" in args]

    def test_with_both_paths_free_the_same_run_sends_its_create(self: Any) -> None:
        with self.reaches_its_create():
            self.run_main(*self.arguments)
        self.assertTrue(self.creates())

    def occupied_run(self: Any, name: str, *, link: bool = False) -> None:
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        self.launched.clear()
        self.aws.reset_mock()
        # A later removal would find the earlier run's bucket there and empty.
        self.aws.call.side_effect = lambda *arguments, **options: {}
        path = self.root / "runs" / name
        text = json.dumps(verified_binding())
        if link:
            path.symlink_to(self.root / "runs" / "gone")
        else:
            path.write_text(text)
        with self.reaches_its_create():
            self.assertEqual(1, self.run_main(*self.arguments))
        self.assertEqual([], self.launched, "no command of the run is dispatched")
        self.assertEqual([], self.aws.mock_calls, "nothing in S3 is read or deleted")
        self.assertTrue(path.is_symlink() if link else path.is_file() and path.read_text() == text, "the earlier run's file is as it was")
        self.assertEqual((run_minimal.CLEAN, "fail"), (self.saved()["cleanup"], self.saved()["outcome"]))

    def test_an_earlier_run_s_file_at_the_binding_path_or_the_copy_s_path_refuses_the_run_before_any_command(self: Any) -> None:
        for name in self.paths:
            for link in (False, True):
                with self.subTest(path=name, link=link):
                    self.occupied_run(name.format(token=base.RUN_HEX), link=link)


class StateBootstrapRefusalTest(OccupiedPaths, base.MinimalRunnerCase):
    name = "state_bootstrap"
    paths = ("binding_state_bootstrap_{token}.json", "binding_state_bootstrap_second_{token}.json")
    CASES = ("versioning suspended", "one public access block off", "second run names the same test bucket")

    def real(self) -> dict[str, tuple[int, str]]:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="state_real_")))
        return {
            "versioning suspended": state_command(folder, "verify", versioning="Suspended"),
            "one public access block off": state_command(folder, "verify", blocks_off=("BlockPublicPolicy",)),
            "second run names the same test bucket": state_command(folder, "create"),
        }

    def faults(self, replies: dict[str, tuple[int, str]]) -> dict[str, bool]:
        """Whether each fault of a whole stood-in run passes when its command answers as ``replies`` says."""
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        # A verify and a create that hold end with their own success row, as the real commands' whole replies do.
        passed = results.line("exited_0")
        # Each command prints its own product line on standard output (rule E9): the create's and the verify's differ, and the runner credits the own one.
        # The create's changes are those of its starting state (round 3): a fresh bucket, a second create, then the repair of the versioning and of the blocks.
        created_lines = iter(
            f"run {RUN_ID}: {changes}; state in the environment's local state folder; S3 reports all four public access blocks and versioning enabled\n"
            for changes in ("bucket created, versioning set, tags set", "no change", "versioning set", "blocks set")
        )
        verified_line = f"run {RUN_ID}: the bucket has every required setting\n"
        verifies = iter([replies["versioning suspended"], (0, passed), replies["one public access block off"], (0, passed), (0, passed)])
        state = str(state_bootstrap.state_file(CONFIGURATION["ENVIRONMENT"]))
        binding = {
            "bucket": TEST_BUCKET,
            "run_id": RUN_ID,
            "status": "verified",
            "backend": "environment",
            "workspace": "default",
            "state_keys": [state],
            **CREATED_BINDING,
        }

        def answer(program: str, args: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
            path = Path(args[args.index("--binding") + 1])
            if "second" in path.name:
                code, errors = replies["second run names the same test bucket"]
                return subprocess.CompletedProcess(["x"], code, "", errors)
            if "verify" in args:
                code, errors = next(verifies)
                return subprocess.CompletedProcess(["x"], code, verified_line if code == 0 else "", errors)
            path.write_text(json.dumps(binding))
            return subprocess.CompletedProcess(["x"], 0, next(created_lines), passed)

        tags = {"Project": CONFIGURATION["PROJECT_NAME"], "Environment": CONFIGURATION["ENVIRONMENT"]}
        first = {"blocks": self.module.BLOCKS, "versioning": "Enabled", "tags": tags, "entries": 0}
        with (
            mock.patch.object(self, "answer", answer),
            mock.patch.object(self.module, "readback", lambda aws, bucket: first),
            mock.patch.object(self.module, "remove_test_bucket", lambda aws, bucket, record: ("removed", True)),
        ):
            self.run_main()
        found = {item["case"]: item["passed"] for item in self.saved()["observations"] if item["step"] == "fault"}
        self.assertEqual(set(self.CASES), set(found), self.failed())
        return found

    def test_each_refusal_as_the_real_commands_print_it_passes_its_fault(self) -> None:
        real = self.real()
        self.assertEqual([1, 1, 1], [code for code, _ in real.values()])
        self.assertEqual({case: True for case in self.CASES}, self.faults(real))

    def test_a_fault_without_exit_1_and_its_fixed_refusal_does_not_pass(self) -> None:
        real = self.real()
        for case in self.CASES:
            others = [*not_the_refusal(*real[case]), ("the other fault's refusal", *real[self.CASES[(self.CASES.index(case) + 1) % 3]])]
            for label, code, errors in others:
                with self.subTest(case=case, answer=label):
                    self.assertEqual({name: name != case for name in self.CASES}, self.faults({**real, case: (code, errors)}))

    def test_the_second_run_s_binding_copy_stays_once_the_teardown_journal_cannot_be_written(self) -> None:
        self.faults(self.real())
        self.assertEqual([], list((self.root / "runs").glob("binding_state_bootstrap_second_*.json")), "with its journal the teardown removes the copy")
        with no_journal(self.root):
            self.faults(self.real())
        self.assertEqual(1, len(list((self.root / "runs").glob("binding_state_bootstrap_second_*.json"))))


class EnvironmentRefusalTest(OccupiedPaths, base.MinimalRunnerCase):
    name = "environment_plan"
    paths = ("binding_environment_plan_{token}.json", "binding_environment_plan_refusal_{token}.json")

    def reaches_its_create(self) -> contextlib.AbstractContextManager[object]:
        return mock.patch.object(self.module, "EXPECTED_CREATES", [])

    seen: dict[str, Any] = {}

    def answer(self, program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        # The create and the plan answer with their whole replies, as the real commands end them: the product, then the success row (rule E9.9 b).
        passed = results.line("exited_0")
        if "scripts.infra.state_bootstrap" in args:
            Path(args[args.index("--binding") + 1]).write_text(json.dumps(verified_binding()))
            return subprocess.CompletedProcess(["x"], 0, "", passed)
        if "plan" in args:
            plans = self.root / "runs" / RUN_ID / "plans"
            plans.mkdir(parents=True)
            (plans / "apply.json").write_text(json.dumps({"resource_changes": self.changes()}))
            return subprocess.CompletedProcess(["x"], 0, "to apply exactly this plan after review: apply --confirm 0123456789ab\n", passed)
        if "000000000000" in args:
            return subprocess.CompletedProcess(["x"], self.wrong_code[0], "", self.wrong_code[1])
        self.seen = json.loads(Path(args[args.index("--binding") + 1]).read_text())
        if self.other_location is None:
            raise TimeoutExpired(program, options["timeout"])
        return subprocess.CompletedProcess(["x"], self.other_location[0], "", self.other_location[1])

    wrong_code: tuple[int, str] = WRONG_CODE_REFUSAL
    other_location: tuple[int, str] | None = None

    def changes(self) -> list[dict[str, Any]]:
        resources = [f"arn:aws:s3:::{TEST_BUCKET}/{prefix}/*" for prefix in ("landing", "warehouse")]
        storage = {"Statement": [{"Sid": "ReadAndWriteProjectObjects", "Resource": resources}]}
        host = {
            "instance_type": "m6a.2xlarge",
            "ami": "ami-1",
            "tags": {"Name": "n"},
            "user_data": "--client-id= --audience= --advertise-tags='tag:surgical-host'",
            "root_block_device": [{"volume_type": "gp3", "volume_size": 200, "iops": 3000, "throughput": 125, "encrypted": True}],
        }
        shaped = {
            "module.host[0].aws_instance.host": ("aws_instance", host),
            "module.host[0].aws_security_group.host": ("aws_security_group", {"ingress": [], "tags": {"Name": "n"}}),
            "module.host[0].aws_iam_role_policy.host_storage": ("aws_iam_role_policy", {"policy": json.dumps(storage)}),
        }
        return [{"address": address, "type": kind, "change": {"actions": ["no-op"], "after": after}} for address, (kind, after) in shaped.items()]

    def refusal_outcomes(self) -> dict[str, bool]:
        with mock.patch.object(self.module, "EXPECTED_CREATES", []), mock.patch.object(self.module, "remove_test_bucket", mock.Mock()):
            self.run_main()
        return {item["case"]: item["passed"] for item in self.saved()["observations"] if item["case"] in ("wrong confirmation code", "other state location")}

    def run_over_a_bucket(self, listing: dict[str, Any]) -> list[str]:
        """The whole stood-in run over a bucket that holds ``listing`` and is gone once it is deleted. Return the S3 deletions that the run sent."""
        sent: list[str] = []

        def call(*arguments: str, **_: Any) -> Any:
            if arguments[1].startswith("delete"):
                sent.append(" ".join(arguments[1:]))
                return {}
            if arguments[1] == "head-bucket":
                return None if any(item.startswith("delete-bucket") for item in sent) else {}
            return listing if arguments[1] == "list-object-versions" else {}

        self.aws.call.side_effect = call
        with mock.patch.object(self.module, "EXPECTED_CREATES", []), mock.patch.object(self.module.time, "sleep", lambda _: None):
            self.run_main()
        return sent

    def temporary_apart_from(self, home: str) -> Any:
        """The run's temporary root in a folder of its own, since the default data cache folder under a home folder that lies in the temporary folder
        refuses the run (``data_cache.place``)."""
        temporary = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="run_temporary_"))).resolve()
        return mock.patch.object(data_cache, "temporary_root", lambda: temporary)

    def test_an_apply_that_was_not_refused_and_left_a_state_file_or_an_entry_keeps_the_bucket_and_the_binding_as_unresolved(self) -> None:
        with tempfile.TemporaryDirectory(prefix="home_") as home, mock.patch.dict(os.environ, {"HOME": home}), self.temporary_apart_from(home):
            state = Path(verified_binding()["state_keys"][0])
            cases = {"a state file of the run": ({}, True), "an entry in the bucket": ({"Versions": [{"Key": "landing/a", "VersionId": "s1"}]}, False)}
            for label, (listing, written) in cases.items():
                with self.subTest(label):
                    shutil.rmtree(self.root / "runs")
                    (self.root / "runs").mkdir()
                    state.parent.mkdir(parents=True, exist_ok=True)
                    state.unlink(missing_ok=True)
                    if written:
                        state.write_text("{}")
                    self.wrong_code, self.other_location = (0, ""), OTHER_LOCATION_REFUSAL
                    self.assertEqual([], self.run_over_a_bucket(listing), "nothing of the bucket is deleted")
                    record = self.saved()
                    self.assertEqual((run_minimal.LEFT, "fail"), (record["cleanup"], record["outcome"]))
                    (genuine,) = [path for path in (self.root / "runs").glob("binding_environment_plan_*.json") if "refusal" not in path.name]
                    self.assertEqual(verified_binding(), json.loads(genuine.read_text()))
                    (unresolved,) = (item for item in record["observations"] if item["expected"].startswith("unresolved:"))
                    self.assertFalse(unresolved["passed"])
                    self.assertIn(f"a state file is there: {written}", unresolved["observed"])

    def test_a_bucket_that_holds_no_object_is_removed_with_its_binding(self) -> None:
        with tempfile.TemporaryDirectory(prefix="home_") as home, mock.patch.dict(os.environ, {"HOME": home}), self.temporary_apart_from(home):
            self.wrong_code, self.other_location = WRONG_CODE_REFUSAL, OTHER_LOCATION_REFUSAL
            sent = self.run_over_a_bucket({})
        self.assertEqual(["delete-bucket"], [item.split()[0] for item in sent])
        self.assertEqual(run_minimal.CLEAN, self.saved()["cleanup"])
        self.assertEqual([], list((self.root / "runs").glob("binding_environment_plan_*.json")))

    def test_a_run_folder_that_is_there_before_the_plan_stops_the_run_before_it(self) -> None:
        folder = self.root / "runs" / RUN_ID
        folder.mkdir(parents=True)
        (folder / "earlier").write_text("another run's")
        with (
            mock.patch.object(self.module, "EXPECTED_CREATES", []),
            mock.patch.object(self.module, "remove_test_bucket", lambda *_: ("x", True)),
        ):
            self.assertEqual(1, self.run_main())
        self.assertEqual([], [args for _, args, _ in self.launched if "plan" in args])
        self.assertEqual(["earlier"], [path.name for path in folder.iterdir()])

    def test_the_refusal_copy_stays_once_the_teardown_journal_cannot_be_written(self) -> None:
        self.wrong_code, self.other_location = WRONG_CODE_REFUSAL, OTHER_LOCATION_REFUSAL
        pattern = "binding_environment_plan_refusal_*.json"
        self.refusal_outcomes()
        self.assertEqual([], list((self.root / "runs").glob(pattern)), "with its journal the teardown removes the copy")
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        with no_journal(self.root):
            self.refusal_outcomes()
        self.assertEqual(1, len(list((self.root / "runs").glob(pattern))))

    def test_each_apply_refusal_as_the_real_wrapper_prints_it_passes_its_case(self) -> None:
        self.wrong_code = apply_refusal(Problem(Refusal.PLAN_CODE_DIFFERS, "the confirmation code does not equal the reviewed plan"))
        self.other_location = apply_refusal(Problem(Refusal.PLAN_OTHER_LOCATION, "the plan was saved for a different state location than this run's"))
        self.assertEqual([WRONG_CODE_REFUSAL, OTHER_LOCATION_REFUSAL], [self.wrong_code, self.other_location], "what the wrapper prints for a refused apply")
        self.assertEqual({"wrong confirmation code": True, "other state location": True}, self.refusal_outcomes())

    def test_an_apply_refusal_with_another_exit_code_or_another_error_does_not_pass_its_case(self) -> None:
        refused = {"wrong confirmation code": WRONG_CODE_REFUSAL, "other state location": OTHER_LOCATION_REFUSAL}
        for case, (_, printed) in refused.items():
            swapped = OTHER_LOCATION_REFUSAL[1] if case == "wrong confirmation code" else WRONG_CODE_REFUSAL[1]
            others = (
                (0, printed),
                (2, printed),
                (1, "AwsError\n"),
                (1, "WrapperError\n"),
                (1, "FixedWrapperError\n"),
                (1, swapped),
                (1, printed.replace("refused: ", "refused: planted_marker ")),
                (1, printed + "Traceback\n"),
                (1, ""),
            )
            for other in others:
                with self.subTest(other=other, case=case):
                    shutil.rmtree(self.root / "runs")
                    (self.root / "runs").mkdir()
                    self.wrong_code = other if case == "wrong confirmation code" else refused["wrong confirmation code"]
                    self.other_location = other if case == "other state location" else refused["other state location"]
                    self.assertEqual({name: name != case for name in ("wrong confirmation code", "other state location")}, self.refusal_outcomes())

    def test_the_wrong_state_location_refusal_runs_on_a_binding_of_its_own_and_a_timeout_keeps_the_genuine_binding_unaltered(self) -> None:
        with mock.patch.object(self.module, "EXPECTED_CREATES", []), mock.patch.object(self.module, "remove_test_bucket", mock.Mock()):
            code = self.run_main()
        self.assertEqual(1, code)
        (genuine,) = [path for path in (self.root / "runs").glob("binding_environment_plan_*.json") if "refusal" not in path.name]
        self.assertEqual(verified_binding(), json.loads(genuine.read_text()))
        used = [args[args.index("--binding") + 1] for _, args, _ in self.launched if "--binding" in args]
        self.assertEqual(str(genuine), used[0])
        self.assertNotEqual(str(genuine), used[-1], "the refusal's apply names a binding file of its own")
        self.assertEqual(verified_binding() | {"workspace": "other_workspace"}, self.seen, "the refusal's own binding holds the other workspace")
        self.assertIn(f"the apply of another state location: {base.TIMED_OUT}", self.failed())
        self.assertEqual([], list((self.root / "runs").glob("binding_environment_plan_refusal_*.json")), "the altered copy is not kept")


LIVE_HOST = {"type": "aws_instance", "service_id": "i-1", "address": "module.host[0].aws_instance.host"}
LIVE_EVIDENCE = {
    "inventory.json": json.dumps({"run_id": LIVE_RUN_ID, "created": [LIVE_HOST], "not_created_by_this_run": []}),
    "created.json": "[]",
    "plans/destroy_binding.json": json.dumps({"run_id": LIVE_RUN_ID, "plan_sha256": "a" * 64}),
    "teardown/approved_inventory.json": json.dumps({"application": []}),
    "export/receipt.json": "the live run's signed receipt",
    "export/receipt.json.sig": "the live run's signature",
}


class LiveRunWorld:
    """A live run's folder with its signed evidence, and commands that write and delete in the folder of the run that their binding names, as the real ones
    do. The receipt is invalidated by the real verification's own function."""

    def __init__(self, root: Path, *, verify_fails: bool = False, past_the_guards: bool = False) -> None:
        self.root, self.verify_fails, self.past_the_guards = root, verify_fails, past_the_guards
        self.folder = root / "runs" / LIVE_RUN_ID
        self.binding = root / "runs" / "run_binding.json"
        self.binding.write_text(json.dumps({"run_id": LIVE_RUN_ID, "bucket": "example-bucket", "bucket_mode": "permanent"}))
        for name, text in LIVE_EVIDENCE.items():
            (self.folder / name).parent.mkdir(parents=True, exist_ok=True)
            (self.folder / name).write_text(text)
        self.bound: list[str] = []
        self.seen_lists: list[str] = []

    def state(self) -> dict[str, bytes]:
        held = {path.relative_to(self.folder).as_posix(): path.read_bytes() for path in sorted(self.folder.rglob("*")) if path.is_file()}
        return held | {"the binding": self.binding.read_bytes()}

    def answer(self, program: str, args: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        path = Path(args[args.index("--binding") + 1])
        self.bound.append(path.name)
        run_id = json.loads(path.read_text())["run_id"]
        folder = self.root / "runs" / run_id
        module, command = args[1], args[2]
        if module == "scripts.infra.inventory":
            # The creation record beside the state names the live run as the one that created the host, so a copy of its folder under another run ID owns
            # nothing.
            owned, others = ([LIVE_HOST], []) if run_id == LIVE_RUN_ID else ([], [LIVE_HOST])
            (folder / "inventory.json").write_text(json.dumps({"run_id": run_id, "created": owned, "not_created_by_this_run": others}))
        elif module == "scripts.evidence.export":
            (folder / "export").mkdir(exist_ok=True)
            (folder / "export" / "evidence.tar.gz").write_text(run_id)
        elif module == "scripts.evidence.verify":
            evidence_verify.invalidate_receipt(folder)
            if self.verify_fails:
                return subprocess.CompletedProcess(["x"], 1, "", "no receipt was written\n")
            (folder / "export" / "receipt.json").write_text(run_id)
            (folder / "export" / "receipt.json.sig").write_text(run_id)
        elif command == "plan":
            (folder / "teardown").mkdir(exist_ok=True)
            (folder / "teardown" / "approved_inventory.json").write_text(run_id)
            return done(0, "destroy exactly this with: make host-destroy CONFIRM=123456789012\n")
        else:
            listed = folder / "pre_provisioned.json"
            self.seen_lists.append(listed.read_text() if listed.is_file() else "")
            if self.past_the_guards:
                (folder / "removal").mkdir()
                (folder / "removal" / "progress.json").write_text("{}")
                return done(0, "")
            write_reasons(folder, EVERY_CODE)
            return subprocess.CompletedProcess(["x"], 1, "", results.line(EVERY_CODE[0]))
        return done(0, "")


class VersionedBucket:
    """A stand-in versioned bucket that gives each write a version of its own. At each write it reads the run's registry file, as a later teardown would, and
    notes each write whose key no pending entry there holds yet."""

    def __init__(self, runs: Path, *, reply_without_version_for: str = "", numeric_version_for: str = "") -> None:
        self.runs, self.silent, self.numbered = runs, reply_without_version_for, numeric_version_for
        self.versions: list[dict[str, Any]] = []
        if numeric_version_for:
            # An earlier writer's version, whose ID reads as the number that the reply names.
            self.versions.append({"Key": numeric_version_for, "VersionId": "731", "marker": False})
        # The attempts that the command line was limited to at each write that makes a version.
        self.attempts: list[str] = []
        self.written: list[tuple[str, str]] = []
        self.deleted: list[tuple[str, str]] = []
        self.unannounced: list[str] = []
        self.gone = False

    def registry(self) -> run_registry.Registry:
        (path,) = self.runs.glob(f"*/{run_registry.REGISTRY_FILE}")
        return run_registry.Registry.load(path)

    def call(self, *arguments: str, **_: Any) -> Any:
        operation = arguments[1]
        options = {word: arguments[index + 1] for index, word in enumerate(arguments[:-1]) if word.startswith("--")}
        key = options.get("--key", "")
        if operation == "put-object" or (operation == "delete-object" and "--version-id" not in options):
            pending = [entry for entry in self.registry().unresolved() if entry.kind == "object" and entry.name.endswith(f":{key}")]
            if not pending:
                self.unannounced.append(key)
            version = f"version{len(self.written) + 1}"
            self.written.append((key, version))
            self.versions.append({"Key": key, "VersionId": version, "marker": operation == "delete-object"})
            if key == self.numbered:
                return {"VersionId": 731, "ETag": "tag"}
            return {} if key == self.silent else {"VersionId": version, "ETag": "tag"}
        if operation == "delete-object":
            self.deleted.append((key, options["--version-id"]))
            self.versions = [item for item in self.versions if item["VersionId"] != options["--version-id"]]
            return {}
        latest = {item["Key"]: item["VersionId"] for item in self.versions}
        if operation == "list-object-versions":
            found = [item for item in self.versions if item["Key"].startswith(options.get("--prefix", ""))]
            listed = [{**item, "IsLatest": latest[item["Key"]] == item["VersionId"]} for item in found]
            return {"Versions": [item for item in listed if not item["marker"]], "DeleteMarkers": [item for item in listed if item["marker"]]}
        if operation == "head-object":
            return {"ETag": "tag", "VersionId": latest[key]}
        if operation == "get-object":
            Path(arguments[-1]).write_text("the genuine state")
        return None if operation == "head-bucket" and self.gone else {}


def command_line(store: VersionedBucket, lost_reply_for: str) -> Any:
    """A stand-in for the AWS command line over ``store``, for the real client. The reply of the first write at ``lost_reply_for`` is lost after S3 made its
    version: as the real command line does, it then sends the write again unless AWS_MAX_ATTEMPTS limits it to one request."""
    lost: list[str] = []

    def run(program: str, arguments: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        if program != "aws":
            raise AssertionError("the real client runs only the AWS command line")
        words = arguments[: arguments.index("--profile")]
        key = words[words.index("--key") + 1] if "--key" in words else ""
        makes_a_version = words[1] == "put-object" or (words[1] == "delete-object" and "--version-id" not in words)
        attempts = (options.get("env") or {}).get("AWS_MAX_ATTEMPTS", "the default")
        if makes_a_version:
            store.attempts.append(attempts)
        reply = store.call(*words)
        if makes_a_version and key == lost_reply_for and not lost:
            lost.append(key)
            if attempts == "1":
                return subprocess.CompletedProcess(["aws"], 255, "", "Connection was closed before we received a valid response")
            reply = store.call(*words)
        if reply is None:
            return subprocess.CompletedProcess(["aws"], 254, "", "An error occurred (404) when calling the HeadBucket operation: Not Found")
        return subprocess.CompletedProcess(["aws"], 0, json.dumps(reply), "")

    return run


class TeardownBindingTest(OccupiedPaths, base.MinimalRunnerCase):
    name = "teardown_fixtures"
    paths = ("binding_teardown_local_{token}.json", "binding_teardown_local_{token}_refusal.json")
    arguments = ("local",)

    def setUp(self) -> None:
        super().setUp()
        # A binding names the state file under the home folder. This machine's own can hold the project's real state, so the tests use an empty one.
        home = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="teardown_home_")))
        real = local_state.state_folder
        self.enterContext(mock.patch.object(local_state, "state_folder", lambda environment, _home=None: real(environment, home)))
        # The data cache keeps its own place: its default under that home would lie inside the temporary root of the run.
        self.enterContext(mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(data_cache.named_folder()), "HOME": str(home)}))

    def answer(self, program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        raise TimeoutExpired(program, options["timeout"])

    def fixture(self, backend: str = "local") -> Any:
        fixture = self.module.Fixture(backend, backend, self.minimal_run_of("teardown_fixtures"), dict(CONFIGURATION))
        self.addCleanup(shutil.rmtree, fixture.scratch, ignore_errors=True)
        return fixture

    def build_with(self, failing: str, backend: str = "local") -> tuple[Any, mock.Mock, Path]:
        """Build a fixture whose steps answer as stand-ins and whose step ``failing`` (plan, code or apply) fails, then settle it as the teardown does. Return
        it with the stand-in of the empty-bucket cleanup, which the settlement may call, and the binding path."""
        fixture = self.fixture(backend)

        def must(module: str, *arguments: str) -> str:
            if arguments[:1] == ("create",):
                fixture.binding_path.write_text(json.dumps(verified_binding() | {"bucket": TEST_BUCKET, "backend": backend}))
                return ""
            if arguments[:1] == ("plan",):
                if failing == "plan":
                    raise RuntimeError("the plan failed")
                return "" if failing == "code" else "to apply: apply --confirm 123456789012"
            if failing == "apply":
                raise RuntimeError("the apply failed")
            return ""

        def refused_create(module: str, *arguments: str) -> tuple[int, str]:
            fixture.errors = "the run is bound to a short-lived test bucket, and the permanent bucket was asked for\n"
            return 1, fixture.errors

        cleanup = mock.Mock()
        with (
            mock.patch.object(fixture, "must", must),
            mock.patch.object(fixture, "tool", refused_create),
            mock.patch.object(fixture, "plant", mock.Mock()),
            self.assertRaises((RuntimeError, StopIteration)),
        ):
            fixture.build()
        cleanup.assert_not_called()
        with mock.patch.object(fixture, "remove_unused_bucket", cleanup):
            fixture.settle()
        return fixture, cleanup, fixture.binding_path

    def test_a_failure_before_the_apply_starts_may_remove_the_unused_bucket_in_the_teardown(self) -> None:
        for failing in ("plan", "code"):
            with self.subTest(failing=failing):
                fixture, cleanup, _ = self.build_with(failing)
                cleanup.assert_called_once()
                shutil.rmtree(fixture.scratch)
                shutil.rmtree(self.root / "runs")
                (self.root / "runs").mkdir()

    def test_a_failure_of_the_apply_removes_no_bucket_because_a_role_or_a_state_may_exist_that_only_the_binding_names(self) -> None:
        for backend in ("local",):
            with self.subTest(backend=backend):
                fixture, cleanup, binding = self.build_with("apply", backend)
                cleanup.assert_not_called()
                self.assertFalse(fixture.settled)
                self.assertFalse(fixture.clear())
                self.assertTrue(binding.is_file())
                shutil.rmtree(fixture.scratch)
                shutil.rmtree(self.root / "runs")
                (self.root / "runs").mkdir()

    def test_a_fixture_whose_create_did_not_bind_its_own_bucket_removes_nothing_even_when_the_binding_is_there(self) -> None:
        fixture = self.fixture()
        fixture.claimed = True
        fixture.binding_path.write_text(json.dumps(verified_binding() | {"bucket_creation": "attempted"}))
        cleanup = mock.Mock()
        with mock.patch.object(fixture, "remove_unused_bucket", cleanup):
            self.assertFalse(fixture.settle())
        cleanup.assert_not_called()
        self.assertTrue(fixture.binding_path.is_file())

    def test_a_fixture_whose_command_timed_out_is_never_cleaned_or_called_clean(self) -> None:
        for written in (True, False):
            with self.subTest(binding_written=written):
                fixture = self.fixture()
                fixture.claimed, fixture.bound, fixture.timed_out = True, True, True
                if written:
                    fixture.binding_path.write_text(json.dumps(verified_binding()))
                cleanup = mock.Mock()
                with mock.patch.object(fixture, "remove_unused_bucket", cleanup):
                    self.assertFalse(fixture.settle())
                cleanup.assert_not_called()
                self.assertFalse(fixture.clear(), "a child of the command may still make what the binding names")
                self.assertEqual(written, fixture.binding_path.is_file())
                fixture.binding_path.unlink(missing_ok=True)
                shutil.rmtree(fixture.scratch)
                shutil.rmtree(self.root / "runs")
                (self.root / "runs").mkdir()

    def test_a_run_folder_that_is_there_after_the_create_stops_the_fixture_before_its_plan(self) -> None:
        (self.root / "runs" / RUN_ID).mkdir(parents=True)
        fixture = self.fixture()
        steps: list[str] = []

        def must(module: str, *arguments: str) -> str:
            steps.append(arguments[0] if arguments else module)
            if arguments[:1] == ("create",):
                fixture.binding_path.write_text(json.dumps(verified_binding()))
            return ""

        with (
            mock.patch.object(fixture, "must", must),
            mock.patch.object(fixture, "tool", mock.Mock(side_effect=AssertionError)),
            self.assertRaises(RuntimeError),
        ):
            fixture.build()
        self.assertEqual(["create"], steps)

    def copies_after_a_location_case(self) -> list[bool]:
        """Run the local fixture's case of another state location over a state file of its own, with its other cases stood out, and say of each of the two
        copies that the case writes whether it is there after the run."""
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        state = self.root / "runs" / RUN_ID / "terraform.tfstate"

        def build(fixture: Any) -> None:
            fixture.claimed = True
            fixture.binding_path.write_text(json.dumps(verified_binding() | {"state_keys": [str(state)]}))
            state.parent.mkdir(parents=True)
            state.write_text("state")
            fixture.bound = fixture.applying = True

        def passing(fixture: Any) -> None:
            fixture.settled = True

        with (
            mock.patch.object(self.module.Fixture, "build", build),
            mock.patch.object(self.module, "receipt_cases", lambda fixture: None),
            mock.patch.object(self.module, "inventory_cases", self.module.state_location_case),
            mock.patch.object(self.module.Fixture, "refusal", lambda *arguments, **options: None),
            mock.patch.object(self.module.Fixture, "passing_control", passing),
        ):
            self.run_main("local")
        own = self.root / "runs" / f"binding_teardown_local_{base.RUN_HEX}_refusal.json"
        return [own.exists(), Path(f"{state}.moved").exists()]

    def test_the_copies_of_the_other_location_case_go_by_the_teardown_and_stay_once_its_journal_cannot_be_written(self) -> None:
        self.assertEqual([False, False], self.copies_after_a_location_case(), "with its journal the teardown removes both copies")
        with no_journal(self.root):
            self.assertEqual([True, True], self.copies_after_a_location_case())

    OTHER_STATE = "state/other/terraform.tfstate"
    PLANTED_WRITES = 3
    FIXTURE_WRITES = 5

    def run_planting_cases(
        self, *, stopped_at: str = "", error: type[Exception] = RuntimeError, silent: str = "", numbered: str = "", lost: str | None = None
    ) -> VersionedBucket:
        """Run the local fixture's planted writes and every case that plants a version, over a stand-in versioned bucket, with the build and the refusals stood
        out. The refusal of the case ``stopped_at`` raises ``error`` before the case takes its version back. With ``lost`` not None the runner uses the real AWS
        client over a stand-in command line, which loses the reply of the first write at the key ``lost``."""
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        store = VersionedBucket(self.root / "runs", reply_without_version_for=silent, numeric_version_for=numbered)
        client: list[contextlib.AbstractContextManager[object]] = []
        if lost is not None:
            client = [
                mock.patch.object(self.module, "Aws", aws_cli.Aws),
                mock.patch.object(aws_cli, "run_command", command_line(store, lost)),
                mock.patch.object(aws_cli, "RAW_ERRORS", self.root / "runs" / "raw_errors"),
            ]
        folder = self.root / "runs" / RUN_ID

        def build(fixture: Any) -> None:
            fixture.claimed = True
            state = folder / "terraform.tfstate"
            folder.mkdir(parents=True)
            state.write_text("{}")
            fixture.binding_path.write_text(json.dumps(verified_binding() | {"backend": "local", "state_keys": [str(state)]}))
            fixture.bound = fixture.applying = True
            (folder / "teardown").mkdir()
            (folder / "plans").mkdir()
            (folder / "inventory.json").write_text(json.dumps({"created": list(self.INVENTORY)}))
            (folder / "teardown" / "approved_inventory.json").write_text(json.dumps({"application": []}))
            (folder / "plans" / "destroy_binding.json").write_text(json.dumps({"plan_sha256": "a" * 64}))
            fixture.plant()

        def refusal(fixture: Any, case: str, expected: Refusal, code: str = "", path: Path | None = None) -> None:
            if case == stopped_at:
                raise error("stopped before the case took its planted version back")

        def passing(fixture: Any) -> None:
            store.gone = fixture.settled = True
            expected = "exit 0 and, in the report that this destroy wrote, one result that says gone for each exact entry of the inventory"
            fixture.record.check("teardown with the genuine receipt", fixture.control, expected, True)

        self.aws.call.side_effect = store.call
        self.aws.single_attempt.return_value = self.aws
        patches: list[contextlib.AbstractContextManager[object]] = [
            mock.patch.object(self.module.Fixture, "build", build),
            mock.patch.object(self.module.Fixture, "must", lambda *arguments: ""),
            mock.patch.object(self.module.Fixture, "save_teardown_plan", lambda fixture: None),
            mock.patch.object(self.module.Fixture, "reexport", lambda fixture: None),
            mock.patch.object(self.module.Fixture, "refusal", refusal),
            mock.patch.object(self.module.Fixture, "passing_control", passing),
            mock.patch.object(self.module, "receipt_cases", lambda fixture: None),
            *client,
        ]
        with contextlib.ExitStack() as entered:
            for patcher in patches:
                entered.enter_context(patcher)
            self.run_main("local")
        return store

    def recorded(self, store: VersionedBucket) -> dict[tuple[str, str], str | None]:
        """Each object entry of the registry: its key and the version bound to it."""
        registry = store.registry()
        return {(entry.name.split(":", 3)[3], entry.name.split(":", 3)[1]): registry.version_of(entry) for entry in registry.entries("object")}

    def planted(self, store: VersionedBucket) -> list[tuple[str, str]]:
        """The writes that the cases plant and take back: all after the fixture's own first ones."""
        return store.written[self.FIXTURE_WRITES :]

    def test_every_write_of_a_fixture_is_registered_before_it_is_sent_and_bound_to_the_version_that_its_reply_names(self) -> None:
        store = self.run_planting_cases()
        self.assertEqual([], store.unannounced, "each key is in the registry file before its write is sent")
        self.assertEqual(sorted(store.written), sorted((key, str(version)) for (key, _), version in self.recorded(store).items()))
        self.assertEqual(self.FIXTURE_WRITES + self.PLANTED_WRITES, len(store.written), self.failed())

    def test_each_planted_version_is_taken_back_by_its_own_id(self) -> None:
        store = self.run_planting_cases()
        self.assertEqual(self.PLANTED_WRITES, len(self.planted(store)))
        self.assertEqual(sorted(self.planted(store)), sorted(store.deleted))
        record = self.saved()
        self.assertEqual((run_minimal.CLEAN, "pass"), (record["cleanup"], record["outcome"]), self.failed())

    def test_a_case_that_stops_before_it_takes_its_planted_version_back_leaves_that_to_the_teardown_which_deletes_exactly_it(self) -> None:
        cases = {
            "another environment's state in the bucket": self.OTHER_STATE,
            "object outside the approved inventory": "landing/fixture/unapproved.txt",
            "unapproved version with the approved ETag": "warehouse/fixture/table.txt",
        }
        for case, key in cases.items():
            with self.subTest(case):
                store = self.run_planting_cases(stopped_at=case)
                self.assertEqual(key, self.planted(store)[-1][0], "the case stopped right after its own planted version")
                taken_back = [item for item in self.planted(store) if item in store.deleted]
                self.assertEqual(sorted(self.planted(store)), sorted(taken_back), "no planted version stays")
                self.assertEqual(sorted(set(store.deleted)), sorted(store.deleted), "each is deleted once")
                self.assertTrue(set(store.deleted) <= set(store.written), "only versions that the run's own writes made")
                self.assertEqual("fail", self.saved()["outcome"])

    def assert_unresolved_write_at_the_other_state(self, store: VersionedBucket) -> None:
        self.assertEqual([], [item for item in store.deleted if item[0] == self.OTHER_STATE], "nothing at the key is deleted")
        self.assertEqual([self.OTHER_STATE], [entry.name.split(":", 3)[3] for entry in store.registry().unresolved() if entry.kind == "object"])
        self.assertEqual((run_minimal.LEFT, "fail"), (self.saved()["cleanup"], self.saved()["outcome"]))

    def test_a_reply_that_names_the_version_as_a_number_proves_nothing_and_no_earlier_version_of_that_name_is_deleted(self) -> None:
        store = self.run_planting_cases(numbered=self.OTHER_STATE)
        self.assert_unresolved_write_at_the_other_state(store)
        self.assertIn("731", [item["VersionId"] for item in store.versions if item["Key"] == self.OTHER_STATE], "the earlier writer's version stays")

    def test_every_write_that_makes_a_version_is_sent_by_the_real_client_with_one_attempt(self) -> None:
        store = self.run_planting_cases(lost="")
        self.assertEqual(["1"] * (self.FIXTURE_WRITES + self.PLANTED_WRITES), store.attempts, self.failed())
        self.assertEqual((run_minimal.CLEAN, "pass"), (self.saved()["cleanup"], self.saved()["outcome"]), self.failed())

    def test_a_write_whose_reply_is_lost_makes_one_version_and_stays_unresolved(self) -> None:
        store = self.run_planting_cases(lost=self.OTHER_STATE)
        self.assertEqual(1, len([item for item in store.written if item[0] == self.OTHER_STATE]), "one request, so one version")
        self.assert_unresolved_write_at_the_other_state(store)

    def test_after_a_command_passed_its_deadline_no_planted_version_is_deleted(self) -> None:
        store = self.run_planting_cases(stopped_at="another environment's state in the bucket", error=StepTimedOut)
        self.assertNotIn(self.OTHER_STATE, [key for key, _ in store.deleted])
        self.assertEqual((run_minimal.LEFT, "fail"), (self.saved()["cleanup"], self.saved()["outcome"]))

    def test_a_write_whose_reply_names_no_version_stays_unresolved_and_nothing_at_its_key_is_deleted(self) -> None:
        store = self.run_planting_cases(silent=self.OTHER_STATE)
        self.assertNotIn(self.OTHER_STATE, [key for key, _ in store.deleted])
        unresolved = [entry.name.split(":", 3)[3] for entry in store.registry().unresolved() if entry.kind == "object"]
        self.assertEqual([self.OTHER_STATE], unresolved)
        self.assertEqual((run_minimal.LEFT, "fail"), (self.saved()["cleanup"], self.saved()["outcome"]))

    def run_fixtures(self, *names: str, settled: tuple[str, ...] = ()) -> dict[str, Any]:
        """Run the named fixtures with a build that binds a bucket of its own and then stops before its apply ends, and a passing control that settles only
        the fixtures in ``settled``. Return the saved record."""

        def passing(fixture: Any) -> None:
            held = fixture.name in settled
            expected = "exit 0 and, in the report that this destroy wrote, one result that says gone for each exact entry of the inventory"
            fixture.settled = fixture.record.check("teardown with the genuine receipt", fixture.control, expected, held)

        def build(fixture: Any) -> None:
            fixture.claimed = True
            fixture.binding_path.write_text(json.dumps(verified_binding()))
            fixture.bound = fixture.applying = True

        with (
            mock.patch.object(self.module.Fixture, "build", build),
            mock.patch.object(self.module, "receipt_cases", lambda fixture: None),
            mock.patch.object(self.module, "inventory_cases", lambda fixture: None),
            mock.patch.object(self.module.Fixture, "passing_control", passing),
        ):
            self.run_main(*names)
        return self.saved()

    def flags_of(self, record: dict[str, Any], name: str) -> str:
        (found,) = (item["observed"] for item in record["observations"] if item["case"] == "cleanup" and item["expected"] == self.module.SETTLE_STEPS[name])
        return str(found)

    def binding_of(self, name: str) -> Path:
        return self.root / "runs" / f"binding_teardown_{name}_{base.RUN_HEX}.json"

    def test_a_run_is_not_clean_while_a_fixture_did_not_settle_and_keeps_the_binding_of_each_that_did_not(self) -> None:
        record = self.run_fixtures("local", settled=())
        self.assertEqual((run_minimal.LEFT, "fail"), (record["cleanup"], record["outcome"]))
        self.assertTrue(self.binding_of("local").is_file())
        self.assertIn("the binding is kept: resources may remain: True", self.flags_of(record, "local"))

    def test_a_run_whose_fixtures_all_settled_is_clean_passes_and_keeps_no_binding_and_no_scratch_folder(self) -> None:
        record = self.run_fixtures("local", settled=("local",))
        self.assertEqual((run_minimal.CLEAN, "pass"), (record["cleanup"], record["outcome"]), self.failed())
        self.assertEqual([], list((self.root / "runs").glob("binding_*.json")))
        (folder,) = (path for path in (self.root / "runs").iterdir() if path.is_dir())
        entries = run_registry.Registry.load(folder / run_registry.REGISTRY_FILE).entries()
        # The run's one folder and the staging folder that its removal moved it into.
        self.assertEqual(["folder", "folder"], [entry.kind for entry in entries])
        self.assertEqual(1, sum(1 for entry in entries if Path(entry.name).name == f"{run_registry.STAGING}{base.RUN_HEX}"))
        self.assertEqual([], [entry.name for entry in entries if Path(entry.name).exists() or base.RUN_HEX not in entry.name])

    def test_a_fixture_that_wrote_no_binding_says_so_and_claims_no_removal(self) -> None:
        def fails_at_its_create(fixture: Any) -> None:
            fixture.claimed = True
            raise RuntimeError("the create failed")

        with mock.patch.object(self.module.Fixture, "build", fails_at_its_create):
            self.assertEqual(1, self.run_main("local"))
        record = self.saved()
        self.assertIn("no binding was written: True", self.flags_of(record, "local"))
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def run_live_case(self, **options: Any) -> tuple[LiveRunWorld, dict[str, bytes]]:
        shutil.rmtree(self.root / "runs")
        shutil.rmtree(self.root / ".tools" / "terraform", ignore_errors=True)
        (self.root / "runs").mkdir()
        world = LiveRunWorld(self.root, **options)
        self.aws.call.side_effect = lambda *arguments, **keywords: {}
        before = world.state()
        with mock.patch.object(self, "answer", world.answer):
            self.run_main("live", base.LIVE_FLAG)
        return world, before

    def staged(self) -> list[str]:
        """The folders and bindings of the live case's own copy that are there."""
        found = [*(self.root / "runs").glob(f"{LIVE_RUN_ID}-live_*"), *(self.root / "runs").glob("binding_teardown_live_*.json")]
        return sorted(str(path.relative_to(self.root)) for path in [*found, *(self.root / ".tools" / "terraform").glob(f"{LIVE_RUN_ID}-live_*")])

    def test_the_live_case_leaves_the_live_run_s_folder_and_binding_exactly_as_they_were_and_removes_its_copy(self) -> None:
        for verify_fails in (False, True):
            with self.subTest(verify_fails=verify_fails):
                world, before = self.run_live_case(verify_fails=verify_fails)
                self.assertEqual(before, world.state())
                self.assertEqual({f"binding_teardown_live_{base.RUN_HEX}.json"}, set(world.bound), "every command runs on the case's own binding")
                self.assertEqual([] if verify_fails else ['["i-1"]\n'], world.seen_lists, "the destroy of the copy sees the host listed as one that was there")
                record = self.saved()
                passed = [item["passed"] for item in record["observations"] if item["case"] == "host that existed before the run"]
                self.assertEqual([] if verify_fails else [True], passed, self.failed())
                self.assertEqual((run_minimal.CLEAN, "fail" if verify_fails else "pass"), (record["cleanup"], record["outcome"]), self.failed())
                self.assertEqual([], self.staged())
                self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def test_a_live_run_that_holds_a_list_of_hosts_that_existed_before_it_gets_no_command(self) -> None:
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        world = LiveRunWorld(self.root)
        (world.folder / "pre_provisioned.json").write_text('["i-0"]\n')
        before = world.state()
        with mock.patch.object(self, "answer", world.answer):
            self.assertEqual(1, self.run_main("live", base.LIVE_FLAG))
        self.assertEqual(([], []), (self.launched, self.aws.mock_calls))
        self.assertEqual(before, world.state())
        self.assertEqual([], self.staged())
        record = self.saved()
        self.assertEqual((run_minimal.CLEAN, "fail"), (record["cleanup"], record["outcome"]))

    def test_a_live_destroy_that_went_past_its_guards_keeps_the_copy_that_a_recovery_needs_and_the_run_is_not_clean(self) -> None:
        world, before = self.run_live_case(past_the_guards=True)
        self.assertEqual(before, world.state())
        copy = f"{LIVE_RUN_ID}-live_{base.RUN_HEX}"
        self.assertEqual([f".tools/terraform/{copy}", f"runs/{copy}", f"runs/binding_teardown_live_{base.RUN_HEX}.json"], self.staged())
        self.assertTrue((self.root / "runs" / copy / "removal" / "progress.json").is_file())
        record = self.saved()
        self.assertEqual((run_minimal.LEFT, "fail"), (record["cleanup"], record["outcome"]))
        (kept,) = (item for item in record["observations"] if item["expected"] == self.module.SETTLE_STEPS["live"])
        self.assertEqual((False, "the copy is kept for a recovery by hand: True"), (kept["passed"], kept["observed"]))

    def test_the_live_run_s_case_keeps_the_live_binding_and_removes_nothing(self) -> None:
        live = self.root / "runs" / "run_binding.json"
        live.write_text(json.dumps({"run_id": LIVE_RUN_ID}))
        self.assertEqual(1, self.run_main("live", base.LIVE_FLAG))
        self.assertTrue(self.launched, f"with its flag, the live case runs its commands, but it launched none: {self.failed()}")
        self.assertIn("scripts.infra.inventory", self.launched[0][1], "with its flag, the live case runs its commands")
        self.assertTrue(live.is_file())
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def test_the_live_case_without_its_flag_runs_no_command_and_blocks_the_run(self) -> None:
        live = self.root / "runs" / "run_binding.json"
        live.write_text(json.dumps({"run_id": LIVE_RUN_ID}))
        self.assertEqual(1, self.run_main("live"))
        self.assertEqual([], self.launched)
        self.assertEqual([], self.aws.mock_calls)
        self.assertEqual(json.dumps({"run_id": LIVE_RUN_ID}), live.read_text())
        record = self.saved()
        self.assertEqual((f"blocked: {run_minimal.BLOCKED_STEP}", run_minimal.CLEAN), (record["outcome"], record["cleanup"]))
        (refusal,) = (item for item in record["observations"] if item["case"] == "the live case's authorization")
        self.assertEqual((False, "the flag is there: False"), (refusal["passed"], refusal["observed"]))
        (folder,) = (path for path in (self.root / "runs").iterdir() if path.is_dir())
        self.assertEqual([], run_registry.Registry.load(folder / run_registry.REGISTRY_FILE).entries(), "the refused case made nothing")

    def test_a_fixture_beside_a_refused_live_case_runs_and_the_live_case_runs_nothing(self) -> None:
        (self.root / "runs" / "run_binding.json").write_text("{}")
        record = self.run_fixtures("local", "live", settled=("local",))
        self.assertEqual(f"blocked: {run_minimal.BLOCKED_STEP}", record["outcome"])
        self.assertIn("the binding is kept: resources may remain: False", self.flags_of(record, "local"))
        self.assertEqual(
            [], [item for item in record["observations"] if item["step"].startswith("live run") and item["case"] != "the live case's authorization"]
        )
        self.assertEqual([], self.launched)

    def test_the_live_flag_without_the_live_case_refuses_the_run_before_anything_is_made(self) -> None:
        for arguments in ((base.LIVE_FLAG,), ("local", base.LIVE_FLAG)):
            with self.subTest(arguments=arguments):
                errors = io.StringIO()
                with mock.patch.object(sys, "stderr", errors):
                    code = self.run_main(*arguments)
                self.assertEqual((2, self.module.UNKNOWN_FIXTURE), (code, errors.getvalue()))
                self.assertEqual(([], []), (self.launched, list((self.root / "runs").iterdir())))

    def test_a_name_that_is_no_fixture_refuses_the_run_before_anything_is_made(self) -> None:
        errors = io.StringIO()
        with mock.patch.object(sys, "stderr", errors):
            code = self.run_main("local", "s4")
        self.assertEqual((2, self.module.UNKNOWN_FIXTURE), (code, errors.getvalue()))
        self.assertEqual([], self.launched)
        self.assertEqual([], list((self.root / "runs").iterdir()))

    INVENTORY = (
        {"address": "project bucket", "type": "aws_s3_bucket", "service_id": "bucket-1"},
        {"address": "module.deploy.aws_iam_role.deploy", "type": "aws_iam_role", "service_id": "deploy-role"},
        {"address": "module.deploy.aws_iam_role_policy.deploy", "type": "aws_iam_role_policy", "service_id": "deploy-role:policy"},
    )

    def control_passes(self, checks: list[dict[str, str]], *, already_there: bool = False, run_id: str = RUN_ID, line: bool = True) -> bool:
        """Whether the fixture's passing teardown settles it when the destroy exits 0 with its success line and its report holds ``checks``. With
        ``already_there`` the report was in the folder before the destroy, which writes none."""
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        fixture = self.fixture()
        fixture.binding_path.write_text(json.dumps(verified_binding()))
        fixture.folder.mkdir()
        (fixture.folder / "inventory.json").write_text(json.dumps({"created": list(self.INVENTORY)}))
        report = fixture.folder / "removal" / "checks.json"
        text = json.dumps({"run_id": run_id, "checks": checks})

        def destroy(*_: Any, **__: Any) -> tuple[int, str]:
            if not already_there:
                report.parent.mkdir()
                report.write_text(text)
            # What the real ``tool`` keeps of the command's two streams: the reader judges the whole reply (rule E9), not the text of the two together.
            fixture.standard_output = "run r: every removal is confirmed through its service\n" if line else ""
            fixture.errors = results.line("exited_0")
            return 0, fixture.standard_output + fixture.errors

        if already_there:
            report.parent.mkdir()
            report.write_text(text)
        with mock.patch.object(fixture, "tool", destroy):
            fixture.passing_control()
        shutil.rmtree(fixture.scratch)
        self.assertEqual(fixture.settled, fixture.record.observations[-1].passed)
        return bool(fixture.settled)

    def gone(self) -> list[dict[str, str]]:
        return [entry | {"reported": "gone with its parent" if ":" in entry["service_id"] else "gone"} for entry in self.INVENTORY]

    def test_the_passing_teardown_with_one_gone_result_for_each_inventory_entry_settles_the_fixture(self) -> None:
        self.assertTrue(self.control_passes(self.gone()))
        self.assertTrue(self.control_passes(list(reversed(self.gone()))), "the order of the results does not matter")

    def test_the_passing_teardown_without_one_gone_result_for_each_exact_entry_does_not_settle_the_fixture(self) -> None:
        bucket, role, policy = self.gone()
        unverified = bucket | {"reported": "unverified: no check for this type"}
        cases: dict[str, tuple[list[dict[str, str]], dict[str, Any]]] = {
            "the role left out, the bucket twice and unverified": ([unverified, unverified, policy], {}),
            "the role left out and the bucket twice": ([bucket, bucket, policy], {}),
            "one result unverified": ([bucket, role | {"reported": "unverified: its parent was not checked"}, policy], {}),
            "one resource still there": ([bucket, role | {"reported": "still exists: it is listed"}, policy], {}),
            "another resource at the role's address": ([bucket, role | {"service_id": "another-role"}, policy], {}),
            "one result more": ([bucket, role, policy, bucket | {"address": "other", "service_id": "other"}], {}),
            "one result less": ([bucket, role], {}),
            "no result": ([], {}),
            "a report that was there before the destroy": (self.gone(), {"already_there": True}),
            "the report of another run": (self.gone(), {"run_id": "another_run"}),
            "no success line": (self.gone(), {"line": False}),
        }
        for label, (checks, options) in cases.items():
            with self.subTest(label):
                self.assertFalse(self.control_passes(checks, **options))

    def refused_case(self, code: int, errors: str, *, changed: bool = False, written: bool = True) -> bool:
        """Whether the stale receipt's refusal case passes when the teardown command answers with ``code`` and ``errors``, writes its file of reasons or not,
        and the bucket's contents change or not."""
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        fixture = self.fixture()
        fixture.binding_path.write_text(json.dumps(verified_binding()))
        contents = iter([{"bucket": ["a"]}, {"bucket": [] if changed else ["a"]}])

        def answer() -> subprocess.CompletedProcess[str]:
            if written:
                write_reasons(fixture.folder)
            return subprocess.CompletedProcess(["x"], code, "", errors)

        try:
            with (
                mock.patch.object(fixture, "all_entries", lambda: next(contents)),
                mock.patch.object(fixture, "entries", lambda bucket: []),
                mock.patch.object(run_record, "run_command", lambda *_, **__: answer()),
            ):
                fixture.refusal("stale receipt", Refusal.RECEIPT_STALE)
        finally:
            shutil.rmtree(fixture.scratch)
        return bool(fixture.record.observations[-1].passed)

    def permanent_bucket_check(self, code: int, errors: str) -> bool:
        """Whether the fixture's check of a create that asks for the permanent bucket passes when the command answers with ``code`` and ``errors``."""
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        fixture = self.fixture()

        def must(module: str, *arguments: str) -> str:
            if arguments[:1] == ("create",):
                fixture.binding_path.write_text(json.dumps(verified_binding()))
                return ""
            raise RuntimeError("the case ends after the check")

        with (
            mock.patch.object(fixture, "must", must),
            mock.patch.object(run_record, "run_command", lambda *_, **__: subprocess.CompletedProcess(["x"], code, "", errors)),
            self.assertRaises(RuntimeError),
        ):
            fixture.build()
        shutil.rmtree(fixture.scratch)
        (found,) = (item for item in fixture.record.observations if item.case == "permanent bucket asked for on a test binding")
        return bool(found.passed)

    def incomplete_readback_check(self, code: int, errors: str, kept: str | None, left: str | None = None) -> bool:
        """Whether the verification of an incomplete export passes its case when the command answers with ``code`` and ``errors`` and writes ``kept`` as
        its file of reasons. ``left``: a file of reasons that an earlier verification left in the run folder."""
        shutil.rmtree(self.root / "runs")
        (self.root / "runs").mkdir()
        fixture = self.fixture()
        fixture.binding_path.write_text(json.dumps(verified_binding()))
        export = fixture.folder / "export"
        export.mkdir(parents=True)
        if left is not None:
            (fixture.folder / "verify_problems.txt").write_text(left)

        def must(module: str, *arguments: str) -> str:
            (self.root / "inventory.json").write_text("{}")
            with tarfile.open(export / "evidence.tar.gz", "w:gz") as archive:
                archive.add(self.root / "inventory.json", arcname="inventory.json")
                archive.add(self.root / "inventory.json", arcname="created.json")
            return ""

        refusals = [None, RuntimeError("the case ends after the check")]

        def refusal(case: str, *_: Any, **__: Any) -> None:
            if (error := refusals.pop(0)) is not None:
                raise error

        with (
            mock.patch.object(fixture, "must", must),
            mock.patch.object(fixture, "refusal", refusal),
            mock.patch.object(run_record, "run_command", functools.partial(verified_with, fixture.folder, code, errors, kept)),
            self.assertRaises(RuntimeError),
        ):
            self.module.receipt_cases(fixture)
        shutil.rmtree(fixture.scratch)
        (found,) = (item for item in fixture.record.observations if item.case == "incomplete readback")
        return bool(found.passed)

    def test_the_setup_refusals_pass_as_the_real_commands_print_them_and_never_on_another_exit_or_error(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="setup_real_")))
        verify_code, verify_errors, reasons = verify_of_an_incomplete_export(folder)
        checks: dict[str, tuple[Callable[[int, str], bool], tuple[int, str]]] = {
            "permanent bucket": (self.permanent_bucket_check, state_command(folder, "create", short_lived=False)),
            "incomplete readback": (functools.partial(self.incomplete_readback_check, kept=reasons), (verify_code, verify_errors)),
        }
        for name, (check, (code, errors)) in checks.items():
            with self.subTest(name, answer="as the real command prints it"):
                self.assertEqual(1, code)
                self.assertTrue(check(code, errors))
            for label, other_code, other_errors in not_the_refusal(code, errors):
                with self.subTest(name, answer=label):
                    self.assertFalse(check(other_code, other_errors))

    def test_the_incomplete_readback_case_fails_unless_the_command_wrote_its_file_of_reasons_now_with_the_missing_file_alone(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="setup_kept_")))
        code, errors, reasons = verify_of_an_incomplete_export(folder)
        self.assertEqual("archive_file_missing\n", reasons, "the one code that the real verification keeps for the planted gap")
        for label, kept, left in (
            ("no file of reasons", None, None),
            ("another reason", "archive_member_unlisted\n", None),
            ("a second reason", f"archive_member_unlisted\n{reasons}", None),
            ("the reason without its line break", reasons.removesuffix("\n"), None),
            ("a file left by an earlier verification", None, reasons),
        ):
            with self.subTest(label):
                self.assertFalse(self.incomplete_readback_check(code, errors, kept, left))

    def test_a_refusal_as_the_real_teardown_command_prints_it_passes_the_case(self) -> None:
        code, errors = teardown_refusal(Refusal.RECEIPT_STALE, Refusal.ENTRY_NOT_APPROVED)
        self.assertEqual((1, "refused: entry not approved\n"), (code, errors), "what the teardown prints for a refused destroy")
        self.assertTrue(self.refused_case(code, errors))

    def test_a_refusal_case_needs_exit_1_the_fixed_advice_with_its_own_closed_code_the_file_of_reasons_and_unchanged_contents(self) -> None:
        _, own = teardown_refusal(Refusal.RECEIPT_STALE)
        _, other = teardown_refusal(Refusal.RECEIPT_ABSENT)
        cases: dict[str, tuple[int, str, dict[str, bool]]] = {
            "an exit of 0": (0, own, {}),
            "another exit": (2, own, {}),
            "another error": (1, "AwsError\n", {}),
            "the type name alone": (1, "FixedTeardownRefused\n", {}),
            "another case's code": (1, other, {}),
            "a code outside the list": (1, own.replace("receipt_stale", "planted_marker"), {}),
            "a value in the advice": (1, own.replace("teardown_refusal.txt", "planted_marker.txt"), {}),
            "a line more": (1, own + "Traceback\n", {}),
            "no error line": (1, "", {}),
            "no file of reasons": (1, own, {"written": False}),
            "changed contents": (1, own, {"changed": True}),
        }
        for label, (code, errors, options) in cases.items():
            with self.subTest(label):
                self.assertFalse(self.refused_case(code, errors, **options))

    def aws_for_unused_bucket(self, *, gone: bool) -> None:
        heads: Any = iter([{}, *([None] if gone else [])])

        def answered(*arguments: str, **options: Any) -> Any:
            return next(heads, {}) if arguments[1] == "head-bucket" else {}

        self.aws.call.side_effect = answered

    def remove_unused(self, fixture: Any) -> None:
        with mock.patch.object(self.module, "GONE_DEADLINE_SECONDS", 0.2), mock.patch.object(self.module.time, "sleep", lambda seconds: None):
            fixture.remove_unused_bucket()

    def test_an_unused_bucket_of_a_local_state_fixture_is_kept_when_a_local_state_file_exists(self) -> None:
        for written in (True, False):
            with self.subTest(written=written):
                self.aws.reset_mock()
                shutil.rmtree(self.root / "runs")
                (self.root / "runs").mkdir()
                fixture = self.fixture()
                state = "state/dev/terraform.tfstate"
                fixture.binding_path.write_text(json.dumps(verified_binding() | {"backend": "local", "state_keys": [state]}))
                (self.root / "state" / "dev").mkdir(parents=True, exist_ok=True)
                path = self.root / state
                path.unlink(missing_ok=True)
                if written:
                    path.write_text("{}")
                self.aws_for_unused_bucket(gone=True)
                self.remove_unused(fixture)
                self.assertEqual(not written, fixture.settled)
                deleted = [call for call in self.aws.call.mock_calls if "delete-bucket" in str(call)]
                self.assertEqual(0 if written else 1, len(deleted))
                if written:
                    self.assertIn("state file", fixture.record.observations[-1].expected)
                shutil.rmtree(fixture.scratch)

    def test_an_unused_bucket_that_holds_an_object_is_kept_and_nothing_is_deleted(self) -> None:
        fixture = self.fixture()
        fixture.binding_path.write_text(json.dumps(verified_binding()))
        self.aws.call.side_effect = lambda *arguments, **options: (
            {"Versions": [{"Key": "landing/a", "VersionId": "1"}]} if arguments[1] == "list-object-versions" else {}
        )
        self.remove_unused(fixture)
        self.assertFalse(fixture.settled)
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])
        shutil.rmtree(fixture.scratch)

    def test_a_bucket_that_s3_reports_missing_is_settled(self) -> None:
        fixture = self.fixture()
        fixture.binding_path.write_text(json.dumps(verified_binding()))
        self.aws.call.side_effect = lambda *arguments, **options: None if arguments[1] == "head-bucket" else {}
        self.remove_unused(fixture)
        self.assertTrue(fixture.settled, "S3 reports no such bucket, which is confirmed gone")
        shutil.rmtree(fixture.scratch)

    def test_the_outer_deadline_of_a_destroy_counts_the_versions_that_the_bucket_holds(self) -> None:
        fixture = self.fixture()
        fixture.binding_path.write_text(json.dumps(verified_binding()))
        with (
            mock.patch.object(fixture, "entries", lambda bucket: [("key", f"v{number}") for number in range(5)]),
            mock.patch.object(run_record, "run_command", self.launch),
            mock.patch.object(self, "answer", lambda *a, **k: done()),
        ):
            fixture.tool("scripts.infra.teardown", "destroy", "--confirm", "x")
            fixture.tool("scripts.infra.teardown", "plan")
        self.assertEqual(run_record.command_deadline("scripts.infra.teardown", ["destroy"], 1800, versions=5), self.launched[0][2])
        self.assertEqual(run_record.command_deadline("scripts.infra.teardown", ["plan"], 1800), self.launched[1][2])

    def test_the_wrong_state_location_refusal_runs_on_a_binding_of_its_own_and_leaves_the_genuine_binding_unaltered_also_after_a_timeout(self) -> None:
        for backend in ("local",):
            with self.subTest(backend=backend):
                shutil.rmtree(self.root / "runs")
                (self.root / "runs").mkdir()
                fixture = self.fixture(backend)
                state = f"{self.root}/local_state.tfstate"
                genuine = verified_binding() | {"backend": backend, "state_keys": [state]}
                fixture.binding_path.write_text(json.dumps(genuine))
                Path(state).write_text("{}")
                before = fixture.binding_path.read_text()
                with mock.patch.object(run_record, "run_command", self.launch), self.assertRaises(StepTimedOut):
                    self.module.state_location_case(fixture)
                self.assertEqual(before, fixture.binding_path.read_text())
                used = self.launched[-1][1][self.launched[-1][1].index("--binding") + 1]
                self.assertNotEqual(str(fixture.binding_path), used)
                self.assertFalse(fixture.clear(), "the read-back names a copy that is still there")
                self.assertTrue(self.module.remove_copies(fixture), "the teardown's step removes the copies")
                self.assertEqual([], list((self.root / "runs").glob("binding_teardown_*refusal*.json")), "the altered copy is not kept")
                if backend == "local":
                    self.assertEqual([], list(self.root.glob("local_state.tfstate.moved")), "the copy of the state file is not kept")
                self.launched.clear()


if __name__ == "__main__":
    unittest.main()
