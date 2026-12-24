"""Only a service's own answer that a thing is absent counts as its removal, never an empty or a null reply.

Failure modes, listed on Dec 23 2026 before the code:

- AWS answers a read successfully with ``null`` and the removal check, the wait for the bucket or a runner's clean-up calls the resource gone.
- A successful reply of another form (an empty list, another resource, a state that is no EC2 state) is called gone, or still there.
- A read that fails hides behind "gone", or stops the checks of the other resources.
- A null answer for the owner check skips it and lets the teardown go on.

Each case drives the real AWS module with a stand-in for the program that it starts, so the exit status and the bytes of a reply decide.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import aws_cli
from scripts.aws_cli import Aws, AwsError
from scripts.infra import state_bootstrap, teardown
from scripts.process import CompletedProcess, TimeoutExpired
from tests.fast.runner_import import import_runner, present
from tests.fast.test_runner_minimal_runners import SKIPPED

Reply = tuple[int, str, str]
NULL: Reply = (0, "null\n", "")
BUCKET = "example-project-test-0101000abcdef"
IDENTIFIER = "thing-1"
ABSENT = {
    "aws_s3_bucket": ("404", "HeadBucket"),
    "aws_security_group": ("InvalidGroup.NotFound", "DescribeSecurityGroups"),
    "aws_iam_role": ("NoSuchEntity", "GetRole"),
    "aws_iam_instance_profile": ("NoSuchEntity", "GetInstanceProfile"),
    "aws_ebs_volume": ("InvalidVolume.NotFound", "DescribeVolumes"),
    "aws_network_interface": ("InvalidNetworkInterfaceID.NotFound", "DescribeNetworkInterfaces"),
    "aws_instance": ("InvalidInstanceID.NotFound", "DescribeInstances"),
}
PRESENT: dict[str, Any] = {
    "aws_s3_bucket": {"BucketRegion": "us-west-2"},
    "aws_security_group": {"SecurityGroups": [{"GroupId": IDENTIFIER}]},
    "aws_iam_role": {"Role": {"RoleName": IDENTIFIER}},
    "aws_iam_instance_profile": {"InstanceProfile": {"InstanceProfileName": IDENTIFIER}},
    "aws_ebs_volume": {"Volumes": [{"VolumeId": IDENTIFIER}]},
    "aws_network_interface": {"NetworkInterfaces": [{"NetworkInterfaceId": IDENTIFIER}]},
    "aws_instance": [[IDENTIFIER, "running"]],
}


def refusal(code: str, operation: str) -> Reply:
    return 254, "", f"\nAn error occurred ({code}) when calling the {operation} operation: Not Found\n"


def shown(reply: object) -> Reply:
    return 0, json.dumps(reply), ""


def always(reply: Reply) -> Callable[[str], Reply]:
    return lambda _operation: reply


GONE_BUCKET = refusal("404", "HeadBucket")


class AwsProgramCase(unittest.TestCase):
    def setUp(self) -> None:
        self.aws = Aws("no-such-profile", "us-west-2")
        self.commands: list[str] = []
        self.answers: Callable[[str], Reply] = always(NULL)
        self.enterContext(mock.patch.object(aws_cli, "run_command", side_effect=self.program))

    def program(self, _program: str, arguments: list[str], **_options: Any) -> CompletedProcess[str]:
        self.commands.append(arguments[1])
        code, out, err = self.answers(arguments[1])
        return CompletedProcess(["aws"], code, out, err)


class RemovalCheckTest(AwsProgramCase):
    def reported(self, kind: str) -> str:
        with mock.patch.object(teardown, "GONE_DEADLINE_SECONDS", 0.01), mock.patch.object(teardown, "GONE_POLL_SECONDS", 0.01):
            (found,) = teardown.checked_removals(self.aws, [{"address": "a", "type": kind, "service_id": IDENTIFIER}])
        return found["reported"]

    def test_the_service_s_own_absence_code_is_gone(self) -> None:
        for kind, (code, operation) in ABSENT.items():
            self.answers = always(refusal(code, operation))
            with self.subTest(kind=kind):
                self.assertEqual("gone", self.reported(kind))

    def test_a_reply_that_shows_the_resource_is_still_exists(self) -> None:
        for kind, reply in PRESENT.items():
            self.answers = always(shown(reply))
            with self.subTest(kind=kind):
                self.assertTrue(self.reported(kind).startswith("still exists"))

    def test_a_null_reply_and_a_reply_of_another_form_are_unverified(self) -> None:
        for kind in PRESENT:
            others: tuple[object, ...] = (None, "text", 7, {}, []) if kind != "aws_s3_bucket" else (None, "text", 7, [])
            for reply in others:
                self.answers = always(shown(reply))
                with self.subTest(kind=kind, reply=reply):
                    self.assertEqual("unverified: its service gave no answer that this check reads", self.reported(kind))

    def test_a_reply_that_names_another_resource_is_unverified(self) -> None:
        for kind, reply in PRESENT.items():
            if kind == "aws_s3_bucket":
                continue
            self.answers = always((0, json.dumps(reply).replace(IDENTIFIER, "thing-2"), ""))
            with self.subTest(kind=kind):
                self.assertTrue(self.reported(kind).startswith("unverified"))

    def test_only_the_state_terminated_is_a_gone_instance(self) -> None:
        unread = "unverified: its service gave no answer that this check reads"
        replies: tuple[tuple[object, str], ...] = (
            ([[IDENTIFIER, "terminated"]], "gone"),
            ([[IDENTIFIER, "shutting-down"]], "still exists: shutting-down"),
            ([[IDENTIFIER, "stopped"]], "still exists: stopped"),
            ([[IDENTIFIER, "terminated"], [IDENTIFIER, "running"]], unread),
            ([[IDENTIFIER, "gone"]], unread),
            ([["thing-2", "terminated"]], unread),
            ([[None, "terminated"]], unread),
            ([["terminated"]], unread),
            (["terminated"], unread),
        )
        for reply, expected in replies:
            self.answers = always(shown(reply))
            with self.subTest(reply=reply):
                self.assertEqual(expected, self.reported("aws_instance"))

    def test_a_read_that_fails_is_unverified_and_the_other_checks_go_on(self) -> None:
        self.answers = lambda operation: refusal("AccessDenied", "GetRole") if operation == "get-role" else refusal("InvalidVolume.NotFound", "DescribeVolumes")
        entries = [{"address": kind, "type": kind, "service_id": IDENTIFIER} for kind in ("aws_iam_role", "aws_ebs_volume")]
        found = {entry["type"]: entry["reported"] for entry in teardown.checked_removals(self.aws, entries)}
        self.assertEqual({"aws_iam_role": "unverified: its service could not be read", "aws_ebs_volume": "gone"}, found)

    def test_a_read_that_passes_its_deadline_is_asked_again(self) -> None:
        with mock.patch.object(aws_cli, "run_command", side_effect=TimeoutExpired("aws", 1)):
            self.assertEqual("still exists: its service did not answer in time", self.reported("aws_iam_role"))


class BucketReadTest(AwsProgramCase):
    def test_a_null_reply_is_neither_an_absent_bucket_nor_another_owner(self) -> None:
        with self.assertRaisesRegex(AwsError, "gave a reply of another form"):
            state_bootstrap.bucket_exists(self.aws, BUCKET)
        with self.assertRaisesRegex(AwsError, "gave a reply of another form"):
            state_bootstrap.owned(self.aws, BUCKET, "account")

    def test_the_owner_check_is_not_skipped_on_a_null_reply(self) -> None:
        run = mock.Mock(bucket=BUCKET)
        with self.assertRaises(AwsError):
            teardown.owner_problem(self.aws, run, "account")

    def test_the_absence_code_and_the_reply_of_a_bucket_are_read_as_before(self) -> None:
        self.answers = always(GONE_BUCKET)
        self.assertFalse(state_bootstrap.bucket_exists(self.aws, BUCKET))
        self.answers = always(shown({"BucketRegion": "us-west-2"}))
        self.assertTrue(state_bootstrap.bucket_exists(self.aws, BUCKET))
        self.assertTrue(state_bootstrap.owned(self.aws, BUCKET, "account"))
        self.answers = always(refusal("403", "HeadBucket"))
        self.assertFalse(state_bootstrap.owned(self.aws, BUCKET, "account"))

    def test_the_wait_for_a_deleted_bucket_needs_the_absence_code(self) -> None:
        with mock.patch.object(teardown, "GONE_DEADLINE_SECONDS", 0.05), mock.patch.object(teardown, "GONE_POLL_SECONDS", 0.01), self.assertRaises(AwsError):
            teardown.wait_gone(self.aws, BUCKET)


class RunnerCleanupTest(AwsProgramCase):
    """The runners' own removal of a test bucket: only the absence code lets a run drop the binding that names the bucket."""

    def setUp(self) -> None:
        super().setUp()
        self.answers = lambda operation: NULL if operation == "head-bucket" else (0, "{}", "")

    def runner(self, name: str) -> Any:
        found: Any = import_runner(name)
        self.enterContext(mock.patch.multiple(found, GONE_DEADLINE_SECONDS=0.05, GONE_POLL_SECONDS=0.01))
        self.enterContext(mock.patch.object(found.run_minimal, "check"))
        return found

    @unittest.skipUnless(present("state_bootstrap"), SKIPPED)
    def test_the_state_bootstrap_runner(self) -> None:
        found = self.runner("state_bootstrap")
        self.enterContext(mock.patch.object(found, "readback", return_value={"entries": 0}))
        self.assertFalse(found.remove_test_bucket(self.aws, BUCKET, mock.Mock())[1])

    @unittest.skipUnless(present("ingestion_check"), SKIPPED)
    def test_the_ingestion_runner(self) -> None:
        self.assertFalse(self.runner("ingestion_check").remove_test_bucket(self.aws, BUCKET, mock.Mock())[1])

    @unittest.skipUnless(present("environment_plan"), SKIPPED)
    def test_the_plan_runner(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            self.assertFalse(self.runner("environment_plan").remove_test_bucket(self.aws, BUCKET, Path(folder) / "terraform.tfstate", mock.Mock())[1])

    @unittest.skipUnless(present("teardown_fixtures"), SKIPPED)
    def test_the_teardown_fixtures(self) -> None:
        found = self.runner("teardown_fixtures")
        objects = found.WrittenObjects(mock.Mock(), self.aws)
        with mock.patch.object(found.WrittenObjects, "version", return_value=None):
            self.assertIsNone(objects.held(f"token:1:{BUCKET}:landing/a.txt"))
        binding = {
            "bucket": BUCKET,
            "bucket_mode": "short_lived",
            "bucket_creation": "created",
            "bucket_location": f"/{BUCKET}",
            "state_keys": ["no-such-state"],
        }
        fixture = mock.Mock(aws=self.aws, binding=binding, backend="environment", settled=False)
        fixture.entries.return_value = []
        found.Fixture.remove_unused_bucket(fixture)
        self.assertFalse(fixture.settled)


if __name__ == "__main__":
    unittest.main()
