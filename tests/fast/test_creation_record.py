"""What a run created: the record beside the state, completed after each apply, the inventory built from it and the use of the project's one bucket.

The apply and the bucket calls are proven in the live batch and the isolated fixtures. These cases cover the decisions
those runs cannot readily force: a resource that was in the state before the apply, a bucket that already exists for
a new binding, a retry after an interrupted creation and the name of a test's own short-lived bucket.
"""

from __future__ import annotations

import inspect
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from typing import Any

from scripts.infra import state_bootstrap
from scripts.infra.created import Record, device_entries, intent_of, run_inventory, settled
from scripts.infra.state_bootstrap import RunBinding, adoption_problem, bucket_problem, short_lived_bucket_name, state_file
from scripts.ingestion.closed import ClosedInputError
from scripts.project_config import ConfigurationError

KEYS = [str(state_file("dev"))]
RUN = RunBinding("20260101t0000-abcdef", "c0ffee", "environment", "us-west-2", "example-project", "default", KEYS, "verified", bucket_creation="created")

# The only kind of bucket that a teardown removes: short-lived, made by the run and named by its create call's own reply.
OWN_BUCKET = replace(RUN, bucket_mode="short_lived", bucket_location="/example-project")


def resource(address: str, kind: str, identifier: str, **values: object) -> dict[str, object]:
    return {"address": address, "mode": "managed", "type": kind, "values": {"id": identifier, **values}}


HOST = resource(
    "module.host[0].aws_instance.host", "aws_instance", "i-0aaa", root_block_device=[{"volume_id": "vol-0aaa"}], primary_network_interface_id="eni-0aaa"
)
LANDING = resource('module.storage.aws_s3_bucket.this["landing"]', "aws_s3_bucket", "example-landing")
EARLIER = resource("module.deploy.aws_iam_role.deploy", "aws_iam_role", "example_deploy")
DATA = {"address": "module.host[0].data.aws_vpc.default", "mode": "data", "type": "aws_vpc", "values": {"id": "vpc-0aaa"}}
STATE = {"values": {"root_module": {"child_modules": [{"resources": [HOST, DATA]}, {"resources": [LANDING, EARLIER]}]}}}
PLAN = {
    "resource_changes": [
        {"address": HOST["address"], "change": {"actions": ["create"]}},
        {"address": LANDING["address"], "change": {"actions": ["delete", "create"]}},
        {"address": EARLIER["address"], "change": {"actions": ["no-op"]}},
    ]
}
HOST_ENTRIES = [
    {"address": "module.host[0].aws_instance.host", "type": "aws_instance", "service_id": "i-0aaa"},
    {"address": "module.host[0].aws_instance.host network interface", "type": "aws_network_interface", "service_id": "eni-0aaa"},
    {"address": "module.host[0].aws_instance.host root volume", "type": "aws_ebs_volume", "service_id": "vol-0aaa"},
]
LANDING_ENTRY = {"address": 'module.storage.aws_s3_bucket.this["landing"]', "type": "aws_s3_bucket", "service_id": "example-landing"}
EARLIER_ENTRY = {"address": "module.deploy.aws_iam_role.deploy", "type": "aws_iam_role", "service_id": "example_deploy"}


class BindingWriteTest(unittest.TestCase):
    """The run binding is replaced only as a regular file directly inside the runs folder, or inside the state folder that a caller names itself."""

    def test_a_binding_path_outside_the_runs_folder_is_refused_and_nothing_is_written(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "run_binding.json"
            other = Path(scratch) / "other.json"
            other.write_text("kept\n")
            for target in (path, other):
                with self.subTest(target=target.name), self.assertRaises(ClosedInputError):
                    RUN.write(target)
            self.assertFalse(path.exists())
            self.assertEqual("kept\n", other.read_text())
            self.assertEqual(["other.json"], [entry.name for entry in Path(scratch).iterdir()])

    def test_a_binding_is_replaced_in_the_folder_that_is_named_as_its_state_folder(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "run_binding.json"
            RUN.write(path, state_root=Path(scratch))
            RUN.write(path, state_root=Path(scratch))
            self.assertEqual(RUN.run_id, json.loads(path.read_text())["run_id"])
            self.assertEqual(["run_binding.json"], [entry.name for entry in Path(scratch).iterdir()])

    def test_the_default_state_folder_is_the_runs_folder_of_the_default_binding(self) -> None:
        self.assertEqual(state_bootstrap.RUNS, state_bootstrap.DEFAULT_BINDING.parent)
        self.assertEqual(state_bootstrap.RUNS, inspect.signature(RunBinding.write).parameters["state_root"].default)


def of_run(found: dict[str, str], run_id: str = RUN.run_id) -> dict[str, str]:
    """The entry of the record for a resource that the run created."""
    return found | {"run_id": run_id}


RECORDED = [of_run(HOST_ENTRIES[0]), of_run(LANDING_ENTRY)]


class CreatedRecordTest(unittest.TestCase):
    def test_only_resources_the_applied_plan_created_are_recorded_under_the_run_that_applied_and_the_intent_is_gone(self) -> None:
        pending = Record([], intent_of("run", Path("/srv/config"), PLAN, {}))
        self.assertEqual(Record([of_run(HOST_ENTRIES[0], "run"), of_run(LANDING_ENTRY, "run")]), settled(pending, STATE))

    def test_a_later_apply_of_another_run_adds_its_own_entries_and_takes_none_of_the_first_run(self) -> None:
        before = {"values": {"root_module": {"resources": [HOST]}}}
        pending = Record([of_run(HOST_ENTRIES[0], "first")], intent_of("second", Path("/srv/config"), PLAN, before))
        self.assertEqual(Record([of_run(HOST_ENTRIES[0], "first"), of_run(LANDING_ENTRY, "second")]), settled(pending, STATE))

    def test_an_entry_leaves_the_record_when_the_state_holds_its_address_with_another_id_or_not_at_all(self) -> None:
        replaced = of_run(HOST_ENTRIES[0]) | {"service_id": "i-0bbb"}
        gone = of_run({"address": "module.old.aws_s3_bucket.gone", "type": "aws_s3_bucket", "service_id": "example-gone"})
        self.assertEqual(Record([of_run(LANDING_ENTRY)]), settled(Record([replaced, gone, of_run(LANDING_ENTRY)]), STATE))

    def test_an_entry_whose_resource_moved_keeps_its_run_and_takes_the_new_address(self) -> None:
        """Review 5. A second run applies a ``moved`` block that renames what the first run created."""
        before = of_run(EARLIER_ENTRY | {"address": "module.old.aws_iam_role.deploy"}, "first")
        moves = {"resource_changes": [{"address": EARLIER["address"], "change": {"actions": ["no-op"]}}]}
        for label, intent in (("in the apply", intent_of("second", Path("/srv/config"), moves, STATE)), ("with no intent", None)):
            with self.subTest(label):
                self.assertEqual(Record([of_run(EARLIER_ENTRY, "first")]), settled(Record([before], intent), STATE))

    def test_an_entry_takes_no_address_that_can_be_another_resource_or_another_entrys(self) -> None:
        before = of_run(EARLIER_ENTRY | {"address": "module.old.aws_iam_role.deploy"}, "first")
        creates = {"resource_changes": [{"address": EARLIER["address"], "change": {"actions": ["create"]}}]}
        twice = {"values": {"root_module": {"resources": [EARLIER, EARLIER | {"address": "module.new.aws_iam_role.deploy"}]}}}
        other_type = {"values": {"root_module": {"resources": [EARLIER | {"type": "aws_iam_instance_profile"}]}}}
        third = of_run(EARLIER_ENTRY | {"address": "module.older.aws_iam_role.deploy"}, "third")
        named = of_run(EARLIER_ENTRY, "second")
        cases: dict[str, tuple[Record, dict[str, Any], list[dict[str, str]]]] = {
            "a creation of the apply under the same name": (Record([before], intent_of("second", Path("/srv/config"), creates, {})), STATE, [named]),
            "two objects with the ID": (Record([before]), twice, []),
            "an object of another type with the ID": (Record([before]), other_type, []),
            "an object that another entry names": (Record([before, named]), STATE, [named]),
            "an object that two lost entries could name": (Record([before, third]), STATE, []),
        }
        for label, (record, state, expected) in cases.items():
            with self.subTest(label):
                self.assertEqual(Record(expected), settled(record, state))

    def test_inventory_separates_what_the_run_did_not_create(self) -> None:
        created, not_created, _ = run_inventory(RECORDED, STATE, OWN_BUCKET)
        self.assertEqual([*HOST_ENTRIES, LANDING_ENTRY, {"address": "project bucket", "type": "aws_s3_bucket", "service_id": "example-project"}], created)
        self.assertEqual([{"address": "module.deploy.aws_iam_role.deploy", "type": "aws_iam_role", "service_id": "example_deploy"}], not_created)

    def test_what_another_run_created_is_not_in_the_inventory_of_this_run(self) -> None:
        created, not_created, _ = run_inventory([of_run(HOST_ENTRIES[0], "another"), of_run(LANDING_ENTRY)], STATE, RUN)
        self.assertEqual([LANDING_ENTRY], created)
        self.assertEqual(["module.deploy.aws_iam_role.deploy", HOST_ENTRIES[0]["address"]], [found["address"] for found in not_created])

    def test_a_bucket_the_run_did_not_create_is_not_in_its_inventory(self) -> None:
        adopted = RunBinding(**{**RUN.__dict__, "bucket_mode": "short_lived", "bucket_creation": "none"})
        created, _, _ = run_inventory([of_run(LANDING_ENTRY)], STATE, adopted)
        self.assertEqual([LANDING_ENTRY], created)

    def test_a_permanent_bucket_is_never_listed_for_removal_whoever_made_it(self) -> None:
        for creation in ("none", "attempted", "created"):
            with self.subTest(creation=creation):
                permanent = RunBinding(**{**RUN.__dict__, "bucket_mode": "permanent", "bucket_creation": creation})
                created, _, _ = run_inventory([of_run(LANDING_ENTRY)], STATE, permanent)
                self.assertEqual([LANDING_ENTRY], created)

    def test_a_bucket_with_no_proof_from_its_create_reply_is_not_listed_for_removal(self) -> None:
        for location in ("", "/other-bucket"):
            with self.subTest(location=location):
                created, _, _ = run_inventory([of_run(LANDING_ENTRY)], STATE, replace(OWN_BUCKET, bucket_location=location))
                self.assertEqual([LANDING_ENTRY], created)

    def test_a_recorded_resource_that_left_the_state_is_dropped(self) -> None:
        gone = {"address": "module.old.aws_s3_bucket.gone", "type": "aws_s3_bucket", "service_id": "example-gone"}
        created, _, _ = run_inventory([of_run(gone), of_run(LANDING_ENTRY)], STATE, RUN)
        self.assertNotIn(gone, created)


class DeviceEntryTest(unittest.TestCase):
    DEVICE = {"host_name": "platform-dev", "device_id": "nNEWCNTRL"}

    def test_the_hosts_tailscale_device_is_listed_with_a_host_this_run_created(self) -> None:
        expected = [{"address": "tailscale device", "type": "tailscale_device", "service_id": "nNEWCNTRL", "host_name": "platform-dev"}]
        self.assertEqual(expected, device_entries(HOST_ENTRIES, self.DEVICE))

    def test_no_device_is_listed_without_a_record_or_without_a_host_this_run_created(self) -> None:
        self.assertEqual([], device_entries(HOST_ENTRIES, None))
        self.assertEqual([], device_entries([LANDING_ENTRY], self.DEVICE))


class AdoptionTest(unittest.TestCase):
    def test_new_run_with_no_bucket_creates_it(self) -> None:
        self.assertIsNone(adoption_problem("none", exists=False, owned=False, empty=False, short_lived=False))
        self.assertIsNone(adoption_problem("none", exists=False, owned=False, empty=False, short_lived=True))

    def test_the_projects_bucket_that_already_exists_is_used_when_this_account_owns_it(self) -> None:
        self.assertIsNone(adoption_problem("none", exists=True, owned=True, empty=False, short_lived=False))
        self.assertEqual(
            "the project's bucket name belongs to a bucket this account does not own",
            adoption_problem("none", exists=True, owned=False, empty=False, short_lived=False),
        )

    def test_an_existing_bucket_is_never_adopted_as_a_tests_own_bucket(self) -> None:
        self.assertEqual(
            "a bucket with this test's bucket name already exists and this run did not create it",
            adoption_problem("none", exists=True, owned=True, empty=True, short_lived=True),
        )

    def test_retry_after_an_interrupted_creation_adopts_only_an_owned_empty_bucket(self) -> None:
        self.assertIsNone(adoption_problem("attempted", exists=True, owned=True, empty=True, short_lived=False))
        expected = "the bucket from this run's interrupted creation is not an empty bucket of this account"
        self.assertEqual(expected, adoption_problem("attempted", exists=True, owned=True, empty=False, short_lived=False))
        self.assertEqual(expected, adoption_problem("attempted", exists=True, owned=False, empty=True, short_lived=True))

    def test_created_bucket_that_is_gone_is_refused(self) -> None:
        self.assertEqual("this run's bucket no longer exists", adoption_problem("created", exists=False, owned=False, empty=False, short_lived=False))
        self.assertIsNone(adoption_problem("created", exists=True, owned=True, empty=False, short_lived=False))


SETTINGS = {"S3_BUCKET": "example-project", "ENVIRONMENT": "dev"}
TEST_RUN = RunBinding(**{**RUN.__dict__, "bucket": "example-project-test-01010000abcdef", "bucket_mode": "short_lived"})


class BucketModeTest(unittest.TestCase):
    def test_a_permanent_run_uses_the_bucket_in_the_settings_and_a_test_run_its_own_derived_bucket(self) -> None:
        self.assertIsNone(bucket_problem(RUN, SETTINGS))
        self.assertIsNone(bucket_problem(TEST_RUN, SETTINGS))
        self.assertIsNone(bucket_problem(RUN, SETTINGS, short_lived=False))
        self.assertIsNone(bucket_problem(TEST_RUN, SETTINGS, short_lived=True))

    def test_a_test_is_refused_on_a_permanent_binding_and_a_permanent_run_on_a_test_binding(self) -> None:
        self.assertEqual(
            "the run is bound to the permanent bucket, and a short-lived test bucket was asked for", bucket_problem(RUN, SETTINGS, short_lived=True)
        )
        self.assertEqual(
            "the run is bound to a short-lived test bucket, and the permanent bucket was asked for", bucket_problem(TEST_RUN, SETTINGS, short_lived=False)
        )

    def test_a_binding_whose_bucket_does_not_fit_its_mode_is_refused(self) -> None:
        moved = RunBinding(**{**RUN.__dict__, "bucket": "example-other"})
        self.assertEqual("the binding's permanent bucket is not the bucket named by S3_BUCKET", bucket_problem(moved, SETTINGS))
        disguised = RunBinding(**{**TEST_RUN.__dict__, "bucket": "example-project"})
        self.assertEqual("the binding's test bucket is not the short-lived bucket of this run", bucket_problem(disguised, SETTINGS))
        other_run = RunBinding(**{**TEST_RUN.__dict__, "bucket": "example-project-test-02020000abcdef"})
        self.assertEqual("the binding's test bucket is not the short-lived bucket of this run", bucket_problem(other_run, SETTINGS))
        unknown = RunBinding(**{**RUN.__dict__, "bucket_mode": "other"})
        self.assertEqual("the binding's bucket mode is neither permanent nor short_lived", bucket_problem(unknown, SETTINGS))


class BucketLayoutTest(unittest.TestCase):
    def test_the_state_file_of_an_environment_is_in_its_own_folder_outside_the_repository(self) -> None:
        path = state_file("dev")
        self.assertEqual(("dev", "terraform.tfstate"), path.parts[-2:])
        self.assertEqual([str(path)], KEYS)
        self.assertNotIn(str(Path(__file__).resolve().parents[2]), str(path))

    def test_a_tests_bucket_carries_the_test_suffix_and_the_run(self) -> None:
        self.assertEqual("example-project-test-01010000abcdef", short_lived_bucket_name("example-project", RUN.run_id))

    def test_a_tests_bucket_name_over_the_s3_limit_is_refused(self) -> None:
        with self.assertRaisesRegex(ConfigurationError, "longer than 63 characters"):
            short_lived_bucket_name("e" * 44, RUN.run_id)
        self.assertEqual(63, len(short_lived_bucket_name("e" * 43, RUN.run_id)))


if __name__ == "__main__":
    unittest.main()
