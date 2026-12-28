"""A runner deletes a test bucket only when the run's creation record holds the bucket's identity from the create call's own reply.

Failure modes, listed on Dec 16 2026 before the code (card "deletions without a creation proof", round 2, item 3):

- The binding's ``bucket_creation`` field says ``created`` although no create reply was read: an adopted bucket, or a field that an edit or a copy set, and the
  runner deletes the bucket on that field alone.
- The create call's reply is not kept, so nothing ties the binding to the bucket that the create made.
- A reply that names another bucket, or that is not the reply of a create, counts as the identity.
- A binding that holds no such identity still has its bucket deleted by the runner's settle or by the teardown fixture's removal of an unused bucket.
- A clean-up helper of a runner removes the bucket of a binding that is permanent or names no mode (Dec 23 2026).
- Round 3: the product teardown (``make host-destroy``) deletes a bucket whose binding says ``created`` but holds no such identity.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from collections.abc import Iterator
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.aws_cli import Answer, Aws
from scripts.infra import state_bootstrap, teardown
from scripts.infra.state_bootstrap import RunBinding
from tests.e2e import run_record
from tests.fast.aws_answers import answer_of
from tests.fast.runner_import import import_runner, present
from tests.fast.test_runner_minimal_runners import SKIPPED

BUCKET = "example-project-test-0101000abcdef"
LOCATION = f"http://{BUCKET}.s3.amazonaws.com/"
CONFIGURATION = {
    "AWS_REGION": "us-west-2",
    "AWS_PROFILE": "no-such-profile",
    "AWS_ACCOUNT_ID": "1" * 12,
    "ENVIRONMENT": "dev",
    "S3_BUCKET": "example-project",
    "PROJECT_NAME": "project",
}


# What the binding of a finished create of a test's own bucket says. A removal needs each of the four.
PROVEN = {"bucket": BUCKET, "bucket_mode": "short_lived", "bucket_creation": "created", "bucket_location": LOCATION}


class LocationNamesTheBucket(unittest.TestCase):
    def test_control_the_locations_that_a_create_answers_name_its_bucket(self) -> None:
        for location in (LOCATION, f"https://{BUCKET}.s3.amazonaws.com/", f"http://{BUCKET}.s3.us-west-2.amazonaws.com/", f"/{BUCKET}"):
            with self.subTest(location=location):
                self.assertTrue(state_bootstrap.location_names(location, BUCKET))

    def test_any_other_reply_names_no_bucket(self) -> None:
        for location in (
            "",
            None,
            7,
            f"http://{BUCKET}x.s3.amazonaws.com/",
            f"http://x{BUCKET}.s3.amazonaws.com/",
            f"http://{BUCKET}.s3.amazonaws.com.example/",
            f"/{BUCKET}/",
            f"http://{BUCKET}.s3.amazonaws.com/key",
            "/other-bucket",
        ):
            with self.subTest(location=location):
                self.assertFalse(state_bootstrap.location_names(location, BUCKET))


class CreateKeepsItsReply(unittest.TestCase):
    """The state bootstrap's create writes the Location of the create call's own reply into the binding, and nothing when the reply names no bucket."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.root / "runs").mkdir()
        self.enterContext(mock.patch.object(state_bootstrap, "ROOT", self.root))
        self.enterContext(mock.patch.object(state_bootstrap, "RUNS", self.root / "runs"))
        self.enterContext(mock.patch.object(RunBinding.write, "__kwdefaults__", {"state_root": self.root / "runs"}))
        self.path = self.root / "runs" / "run_binding.json"
        self.fresh = RunBinding(
            "20260101t0000-abcdef", "c0ffee", "local", "us-west-2", BUCKET, "default", [str(self.root / "state")], "planned", bucket_mode="short_lived"
        )

    def create(self, reply: Any, *, exists: bool = False) -> dict[str, Any]:
        aws = mock.Mock()
        aws.call.side_effect = lambda *arguments, **_: reply if arguments[1] == "create-bucket" else {}
        with (
            contextlib.redirect_stderr(io.StringIO()),
            contextlib.redirect_stdout(io.StringIO()),
            mock.patch.object(state_bootstrap, "new_binding", side_effect=lambda *_: replace(self.fresh)),
            mock.patch.object(state_bootstrap, "bucket_problem", return_value=None),
            mock.patch.object(state_bootstrap, "bucket_exists", return_value=exists),
            mock.patch.object(state_bootstrap, "owned", return_value=True),
            mock.patch.object(state_bootstrap, "empty", return_value=True),
            mock.patch.object(state_bootstrap, "read_settings", return_value={}),
            mock.patch.object(state_bootstrap, "problems", return_value={}),
        ):
            self.assertEqual(0, state_bootstrap.create(aws, CONFIGURATION, self.path, backend="local", short_lived=True))
        loaded: dict[str, Any] = json.loads(self.path.read_text())
        return loaded

    def test_a_create_keeps_the_location_of_its_own_reply(self) -> None:
        written = self.create({"Location": LOCATION})
        self.assertEqual(("created", LOCATION), (written["bucket_creation"], written["bucket_location"]))

    def test_a_reply_that_names_no_bucket_keeps_no_location(self) -> None:
        replies: tuple[Any, ...] = ({}, {"Location": "/other-bucket"}, {"Location": 7}, [])
        for reply in replies:
            with self.subTest(reply=reply):
                self.path.unlink(missing_ok=True)
                self.assertEqual("", self.create(reply)["bucket_location"])

    def test_a_bucket_that_was_there_keeps_no_location(self) -> None:
        self.fresh.bucket_creation = "attempted"
        written = self.create({"Location": LOCATION}, exists=True)
        self.assertEqual(("created", ""), (written["bucket_creation"], written["bucket_location"]))

    def test_a_binding_without_the_field_is_still_read(self) -> None:
        self.path.write_text(json.dumps({key: value for key, value in asdict(self.fresh).items() if key != "bucket_location"}))
        self.assertEqual("", state_bootstrap.read_binding(self.path).bucket_location)


class SettleNeedsTheReply(unittest.TestCase):
    """``run_record.settle_binding`` removes the bucket only when the binding holds the create reply's identity of it."""

    def settle(self, binding: dict[str, Any]) -> tuple[tuple[str, bool], list[str]]:
        removed: list[str] = []

        def remove(named: str) -> tuple[str, bool]:
            removed.append(named)
            return "gone", True

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "binding_synthetic_0a1b2c3d.json"
            path.write_text(json.dumps(binding))
            result = run_record.settle_binding(path, "example-project", remove, started=True)
        return result, removed

    def test_control_a_binding_with_the_reply_removes_its_bucket(self) -> None:
        (text, settled), removed = self.settle(PROVEN)
        self.assertEqual(([BUCKET], True), (removed, settled))

    def test_a_binding_that_is_permanent_or_names_no_mode_removes_nothing_and_says_that_the_bucket_may_remain(self) -> None:
        for change in ({"bucket_mode": "permanent"}, {"bucket_mode": None}, {"bucket_mode": "other"}, {}):
            binding = {key: value for key, value in PROVEN.items() if key != "bucket_mode"} | change
            with self.subTest(change=change):
                (text, settled), removed = self.settle(binding)
                self.assertEqual(([], False), (removed, settled))
                self.assertIn("the test bucket may remain", text)

    def test_a_binding_that_says_created_without_the_reply_removes_nothing_and_is_kept(self) -> None:
        for binding in (
            {key: value for key, value in PROVEN.items() if key != "bucket_location"},
            PROVEN | {"bucket_location": ""},
            PROVEN | {"bucket_location": "/other-bucket"},
            {key: value for key, value in PROVEN.items() if key != "bucket_creation"},
        ):
            with self.subTest(binding=binding):
                (text, settled), removed = self.settle(binding)
                self.assertEqual(([], False), (removed, settled))
                self.assertIn("kept", text)


class RemovesBucketNeedsEveryProof(unittest.TestCase):
    """``RunBinding.removes_bucket`` is the one rule of what a teardown lists for removal and removes."""

    def test_only_a_short_lived_bucket_that_the_runs_own_create_answered_for_is_removed(self) -> None:
        base = RunBinding("20260101t0000-abcdef", "c0ffee", "local", "us-west-2", BUCKET, "default", [], "verified")
        proven = replace(base, bucket_mode="short_lived", bucket_creation="created", bucket_location=LOCATION)
        self.assertTrue(proven.removes_bucket)
        changes: tuple[dict[str, Any], ...] = (
            {"bucket_mode": "permanent"},
            {"bucket_creation": "attempted"},
            {"bucket_creation": "none"},
            {"bucket_location": ""},
            {"bucket_location": "/other-bucket"},
        )
        for change in changes:
            with self.subTest(change=change):
                self.assertFalse(replace(proven, **change).removes_bucket)


@unittest.skipUnless(present("teardown_fixtures"), SKIPPED)
class FixtureRemovalNeedsTheMode(unittest.TestCase):
    """The teardown fixture's own removal of an unused bucket asks the same rule."""

    def removed(self, binding: dict[str, Any]) -> tuple[list[str], bool, list[str]]:
        found: Any = import_runner("teardown_fixtures")
        heads: Iterator[Answer] = iter([Answer(absent=False, reply={}), Answer(absent=True, reply=None)])
        aws = mock.Mock()
        aws.answer.side_effect = lambda *_arguments, **_options: next(heads)
        fixture = mock.Mock(aws=aws, binding=binding | {"state_keys": ["no-such-state"]}, backend="environment", settled=False)
        fixture.entries.return_value = []
        with mock.patch.object(found.run_minimal, "check") as checked:
            found.Fixture.remove_unused_bucket(fixture)
        return [call.args[1] for call in aws.call.call_args_list], fixture.settled, [str(call.args[3]) for call in checked.call_args_list]

    def test_control_a_proven_test_bucket_is_removed(self) -> None:
        calls, settled, _ = self.removed(PROVEN)
        self.assertEqual((["delete-bucket"], True), (calls, settled))

    def test_a_binding_that_is_permanent_or_names_no_mode_removes_nothing_and_says_that_the_bucket_may_remain(self) -> None:
        for change in ({"bucket_mode": "permanent"}, {"bucket_mode": None}, {}):
            binding = {key: value for key, value in PROVEN.items() if key != "bucket_mode"} | change
            with self.subTest(change=change):
                calls, settled, said = self.removed(binding)
                self.assertEqual(([], False), (calls, settled))
                self.assertIn("the test bucket may remain", " ".join(said))


class TeardownNeedsTheReply(unittest.TestCase):
    """Round 3 (owed from round 2, Q2): the product teardown's own ``delete-bucket`` (``scripts.infra.teardown.clean_bucket``, run by ``make host-destroy``)
    checked only ``bucket_creation``; it now needs the identity from the create call's own reply, as ``settle_binding`` does."""

    def clean(self, **binding: Any) -> tuple[list[tuple[str, ...]], Any]:
        calls: list[tuple[str, ...]] = []
        heads: Iterator[dict[str, str] | None] = iter([{}, {}, None])

        class Answers(Aws):
            def call(self, *arguments: str, **_options: Any) -> Any:
                calls.append(arguments)
                return next(heads) if arguments[:2] == ("s3api", "head-bucket") else {}

            def answer(self, *arguments: str, **_options: Any) -> Answer:
                return answer_of(self.call(*arguments))

        binding = {"bucket_mode": "short_lived"} | binding
        run = RunBinding("20260101t0000-abcdef", "c0ffee", "local", "us-west-2", BUCKET, "default", [], "verified", **binding)
        with mock.patch.object(teardown, "GONE_DEADLINE_SECONDS", 0.2):
            try:
                return calls, teardown.clean_bucket(Answers("no-such-profile", "us-west-2"), run, "000000000000")
            except teardown.TeardownRefused as refused:
                return calls, refused

    def test_control_a_binding_with_the_reply_removes_its_bucket(self) -> None:
        calls, result = self.clean(bucket_creation="created", bucket_location=LOCATION)
        self.assertEqual("none: no resource is retained", result)
        self.assertEqual(1, len([call for call in calls if call[:2] == ("s3api", "delete-bucket")]))

    def test_a_permanent_bucket_is_kept_whoever_made_it_and_with_every_proof(self) -> None:
        calls, result = self.clean(bucket_mode="permanent", bucket_creation="created", bucket_location=LOCATION)
        self.assertEqual("the permanent bucket is kept", result)
        self.assertEqual([], [call for call in calls if call[1].startswith("delete")])

    def test_a_binding_that_says_created_without_the_reply_keeps_the_bucket_and_reports_it(self) -> None:
        for location in ("", "/other-bucket"):
            with self.subTest(location=location):
                calls, result = self.clean(bucket_creation="created", bucket_location=location)
                self.assertEqual("the bucket is kept: the run's binding holds no proof that this run created it", result)
                self.assertEqual([], [call for call in calls if call[:2] == ("s3api", "delete-bucket")])


if __name__ == "__main__":
    unittest.main()
