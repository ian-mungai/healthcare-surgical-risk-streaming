"""The one file of workload grants, ``compose/workload_grants.json``, and the AIStor policy that each workload's own user gets from it.

Each workload that takes short-lived AIStor keys has one AIStor user and one policy, made only from this file. The file holds what the design declares for
each workload (the same least privilege that ``tests/fast/test_workload_grants.py`` holds for the Terraform map, which names no workload now), and the renderer
turns each entry into the statements of the policy: the reads list and get under the read prefixes, the writes put under the write prefixes, a delete
removes under the delete prefixes, and the read copies under ``records_input`` are put and deleted by exact version. The cases hold what a grant can get
wrong: a mode the design does not give, a prefix outside the bucket's data prefixes, a write to a layer by a workload that does not own it, a wildcard
action or resource, a statement for the whole bucket, and a file that disagrees with the Terraform map on who writes a prefix.
"""

from __future__ import annotations

import copy
import importlib.util
import json
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any

from tests.fast.test_workload_grants import DECLARED, TFVARS, read_workloads

ROOT = Path(__file__).resolve().parents[2]
GRANTS = ROOT / "compose" / "workload_grants.json"
MODULE = ROOT / "ansible" / "roles" / "compose_stack" / "module_utils" / "aistor_workload_grants.py"
BUCKET = "example-project"
MOVED = sorted(name for name in DECLARED if name != "airbyte")


def load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("aistor_workload_grants", MODULE)
    if spec is None or spec.loader is None:
        raise ImportError(str(MODULE))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


grants = load_module()


def file_access() -> dict[str, dict[str, list[str]]]:
    document = json.loads(GRANTS.read_text())
    return {name: entry["access"] for name, entry in document["workloads"].items()}


class FileTest(unittest.TestCase):
    def test_the_file_holds_each_moved_workload_with_exactly_the_declared_grants(self) -> None:
        found = {name: {prefix: set(modes) for prefix, modes in access.items()} for name, access in file_access().items()}
        declared = {name: {prefix: set(modes) for prefix, modes in DECLARED[name]["access"].items()} for name in MOVED}
        self.assertEqual(declared, found)

    def test_airbyte_is_not_in_the_file(self) -> None:
        """Airbyte keeps its own static AIStor key (slice 4b): a workload user for it would be a second identity."""
        self.assertNotIn("airbyte", file_access())

    def test_no_workload_in_the_file_reads_the_publisher_dataset(self) -> None:
        for name, entry in json.loads(GRANTS.read_text())["workloads"].items():
            with self.subTest(name=name):
                self.assertEqual({"access"}, set(entry))

    def test_the_file_passes_the_rules_of_the_terraform_module(self) -> None:
        self.assertEqual([], grants.problems(file_access()))


class AgreementWithTheTerraformMapTest(unittest.TestCase):
    """A prefix that both the file and the tfvars map name has one writer across the two, as the Terraform module requires inside one map. The map is empty
    now, so the control plants a writer in each."""

    def writers(self, access: dict[str, dict[str, Any]]) -> dict[str, set[str]]:
        found: dict[str, set[str]] = {}
        for name, entry in access.items():
            for prefix, modes in entry.items():
                if "write" in modes or "delete" in modes:
                    found.setdefault(prefix, set()).add(name)
        return found

    def terraform_access(self, text: str | None = None) -> dict[str, dict[str, Any]]:
        return {name: entry["access"] for name, entry in read_workloads(TFVARS.read_text() if text is None else text).items()}

    def test_the_two_do_not_share_a_prefix_that_both_write(self) -> None:
        mine, theirs = self.writers(file_access()), self.writers(self.terraform_access())
        self.assertEqual({}, {prefix: mine[prefix] | theirs[prefix] for prefix in mine.keys() & theirs.keys()})

    def test_the_check_names_a_second_writer_of_the_prefix_that_airbyte_writes(self) -> None:
        text = TFVARS.read_text()
        self.assertEqual(1, text.count("workloads = {}\n"))
        mapped = text.replace("workloads = {}\n", 'workloads = {\n  airbyte = {\n    access = { landing = ["read", "write"] }\n  }\n}\n')
        planted = copy.deepcopy(file_access())
        planted["bronze"]["landing"] = ["read", "write"]
        mine, theirs = self.writers(planted), self.writers(self.terraform_access(mapped))
        self.assertEqual({"landing"}, mine.keys() & theirs.keys())

    def test_both_use_only_prefixes_the_renderer_knows(self) -> None:
        known = set(grants.PREFIXES)
        for access in (file_access(), self.terraform_access()):
            for name, entry in access.items():
                with self.subTest(name=name):
                    self.assertLessEqual(set(entry), known)


class RulesTest(unittest.TestCase):
    """Each rule is one planted change that ``problems`` must name, and it is named for that cause."""

    def planted(self, change: dict[str, dict[str, list[str]]]) -> list[str]:
        access = copy.deepcopy(file_access())
        for name, entry in change.items():
            access.setdefault(name, {}).update(entry)
        found: list[str] = grants.problems(access)
        return found

    def test_a_reader_that_gains_a_write_to_a_layer_it_does_not_own_is_refused(self) -> None:
        self.assertTrue(any("warehouse/silver" in line for line in self.planted({"gold": {"warehouse/silver": ["read", "write"]}})))

    def test_a_delete_in_the_whole_warehouse_is_refused(self) -> None:
        self.assertTrue(any("delete" in line for line in self.planted({"bronze": {"warehouse": ["read", "delete"]}})))

    def test_a_write_to_the_whole_warehouse_is_refused(self) -> None:
        self.assertTrue(any("warehouse" in line for line in self.planted({"silver": {"warehouse": ["write"]}})))

    def test_the_maintenance_workload_may_not_delete(self) -> None:
        self.assertTrue(any("maintenance" in line for line in self.planted({"maintenance": {"warehouse/bronze": ["write", "delete"]}})))

    def test_the_maintenance_workload_may_not_delete_even_in_the_layer_it_owns(self) -> None:
        planted = self.planted({"maintenance": {"warehouse/catalog_proof": ["write", "delete"]}})
        self.assertTrue(any("deletes nothing" in line for line in planted))

    def test_only_the_records_workload_writes_raw_records(self) -> None:
        self.assertTrue(any("raw_records" in line for line in self.planted({"bronze": {"warehouse/raw_records": ["read", "write"]}})))

    def test_no_workload_deletes_in_raw_records(self) -> None:
        self.assertTrue(any("raw_records" in line for line in self.planted({"records": {"warehouse/raw_records": ["read", "write", "delete"]}})))

    def test_only_the_orchestrator_deletes_the_read_copies(self) -> None:
        self.assertTrue(any("records_input" in line for line in self.planted({"records": {"records_input": ["read", "write", "delete"]}})))

    def test_only_the_check_writes_the_manifests(self) -> None:
        self.assertTrue(any("manifests" in line for line in self.planted({"bronze": {"manifests": ["read", "write"]}})))

    def test_a_prefix_outside_the_data_prefixes_is_refused(self) -> None:
        for prefix in ("state", "airbyte", "", "*", "warehouse/../state", "warehouse/bronze/"):
            with self.subTest(prefix=prefix):
                self.assertTrue(self.planted({"trino": {prefix: ["read"]}}))

    def test_a_mode_that_is_not_read_write_or_delete_is_refused(self) -> None:
        for modes in ([], ["admin"], ["read", "*"], ["READ"]):
            with self.subTest(modes=modes):
                self.assertTrue(self.planted({"trino": {"warehouse": modes}}))

    def test_a_workload_name_that_is_not_a_user_name_is_refused(self) -> None:
        for name in ("a", "Bad Name", "x" * 70, "root", "minioadmin"):
            with self.subTest(name=name):
                self.assertTrue(self.planted({name: {"warehouse": ["read"]}}))


class PolicyTest(unittest.TestCase):
    def statements(self, name: str) -> dict[str, dict[str, Any]]:
        document = grants.policy_document(BUCKET, file_access()[name])
        self.assertEqual("2012-10-17", document["Version"])
        return {statement["Sid"]: statement for statement in document["Statement"]}

    def test_a_reader_gets_a_list_under_its_prefixes_and_a_get_of_their_objects_only(self) -> None:
        found = self.statements("trino")
        self.assertEqual({"ListPrefixes", "ReadObjects"}, set(found))
        self.assertEqual(["s3:ListBucket", "s3:ListBucketVersions"], found["ListPrefixes"]["Action"])
        self.assertEqual(f"arn:aws:s3:::{BUCKET}", found["ListPrefixes"]["Resource"])
        self.assertEqual({"StringLike": {"s3:prefix": ["warehouse/*"]}}, found["ListPrefixes"]["Condition"])
        self.assertEqual(["s3:GetObject", "s3:GetObjectVersion"], found["ReadObjects"]["Action"])
        self.assertEqual([f"arn:aws:s3:::{BUCKET}/warehouse/*"], found["ReadObjects"]["Resource"])

    def test_a_layer_workload_writes_and_deletes_only_its_own_layer(self) -> None:
        found = self.statements("bronze")
        self.assertEqual(["s3:AbortMultipartUpload", "s3:PutObject"], found["WriteObjects"]["Action"])
        self.assertEqual([f"arn:aws:s3:::{BUCKET}/warehouse/bronze/*"], found["WriteObjects"]["Resource"])
        self.assertEqual(["s3:DeleteObject"], found["DeleteObjects"]["Action"])
        self.assertEqual([f"arn:aws:s3:::{BUCKET}/warehouse/bronze/*"], found["DeleteObjects"]["Resource"])
        self.assertEqual(
            [f"arn:aws:s3:::{BUCKET}/{prefix}/*" for prefix in ("landing", "manifests", "warehouse/bronze", "warehouse/raw_records")],
            found["ReadObjects"]["Resource"],
        )

    def test_the_manifests_are_written_with_a_put_only_and_never_by_multipart(self) -> None:
        found = self.statements("ingestion_check")
        self.assertEqual(["s3:PutObject"], found["WriteManifests"]["Action"])
        self.assertEqual([f"arn:aws:s3:::{BUCKET}/manifests/*"], found["WriteManifests"]["Resource"])
        self.assertNotIn("WriteObjects", found)

    def test_the_read_copies_are_put_and_deleted_by_exact_version_and_nothing_wider(self) -> None:
        found = self.statements("orchestrator")
        self.assertEqual(["s3:PutObject"], found["WriteRecordCopies"]["Action"])
        self.assertEqual(["s3:DeleteObjectVersion"], found["DeleteRecordCopyVersions"]["Action"])
        self.assertNotIn("WriteObjects", found)
        self.assertNotIn("DeleteObjects", found)

    def test_the_maintenance_workload_writes_every_layer_and_deletes_nothing(self) -> None:
        found = self.statements("maintenance")
        self.assertNotIn("DeleteObjects", found)
        self.assertNotIn("DeleteRecordCopyVersions", found)
        self.assertEqual(
            [f"arn:aws:s3:::{BUCKET}/warehouse/{layer}/*" for layer in ("bronze", "catalog_proof", "feature", "gold", "silver", "stream")],
            found["WriteObjects"]["Resource"],
        )

    def test_no_policy_has_a_wildcard_action_a_whole_bucket_object_resource_or_an_account_action(self) -> None:
        for name in MOVED:
            with self.subTest(name=name):
                for statement in grants.policy_document(BUCKET, file_access()[name])["Statement"]:
                    self.assertEqual("Allow", statement["Effect"])
                    actions = statement["Action"] if isinstance(statement["Action"], list) else [statement["Action"]]
                    for action in actions:
                        self.assertRegex(action, r"^s3:[A-Z][A-Za-z]+$")
                        self.assertNotIn("ListAllMyBuckets", action)
                        self.assertNotIn("Bucket" + "Policy", action)
                    resources = statement["Resource"] if isinstance(statement["Resource"], list) else [statement["Resource"]]
                    for resource in resources:
                        self.assertNotIn(resource, (f"arn:aws:s3:::{BUCKET}/*", "*"))
                        self.assertTrue(resource == f"arn:aws:s3:::{BUCKET}" or resource.startswith(f"arn:aws:s3:::{BUCKET}/"))

    def test_no_policy_names_a_state_or_airbyte_prefix_or_the_publisher_bucket(self) -> None:
        for name in MOVED:
            with self.subTest(name=name):
                text = json.dumps(grants.policy_document(BUCKET, file_access()[name]))
                for forbidden in ("/state", "/airbyte", "physionet", "vitaldb"):
                    self.assertNotIn(forbidden, text)

    def test_a_policy_is_the_same_text_for_the_same_grants_in_any_order(self) -> None:
        access = file_access()["maintenance"]
        shuffled = dict(reversed(list(access.items())))
        self.assertEqual(grants.policy_document(BUCKET, access), grants.policy_document(BUCKET, shuffled))

    def test_a_bucket_name_that_is_not_a_bucket_name_is_refused(self) -> None:
        for bucket in ("", "A", "has space", "-bad", "bad-", "a/b"):
            with self.subTest(bucket=bucket), self.assertRaises(grants.GrantsError):
                grants.policy_document(bucket, file_access()["trino"])

    def test_an_entry_that_the_rules_refuse_makes_no_policy(self) -> None:
        with self.assertRaises(grants.GrantsError):
            grants.policy_document(BUCKET, {"state": ["read", "write"]})

    def test_the_user_and_the_policy_of_a_workload_are_named_for_it(self) -> None:
        self.assertEqual("workload_bronze", grants.user_name("bronze"))
        self.assertEqual("workload_bronze", grants.policy_name("bronze"))


class LoadTest(unittest.TestCase):
    def test_a_file_with_an_extra_field_or_a_wrong_type_is_refused(self) -> None:
        good = json.loads(GRANTS.read_text())
        planted = [
            {**good, "extra": 1},
            {"workloads": []},
            {"workloads": {"trino": {"access": {"warehouse": "read"}}}},
            {"workloads": {"trino": {"access": {"warehouse": ["read"]}, "publisher_read": True}}},
            {"workloads": {"trino": ["warehouse"]}},
        ]
        for document in planted:
            with self.subTest(document=document), self.assertRaises(grants.GrantsError):
                grants.load_grants(json.dumps(document))

    def test_the_tracked_file_loads_to_the_access_maps(self) -> None:
        self.assertEqual(file_access(), grants.load_grants(GRANTS.read_text()))


if __name__ == "__main__":
    unittest.main()
