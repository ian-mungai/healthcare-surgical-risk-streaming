"""What each workload's AIStor user can do to a given object key, judged from the policy that ``compose/workload_grants.json`` gives it: an action is allowed
only when a statement of the policy allows it on that key.

The policy is made by ``aistor_workload_grants.policy_document``: read gives ``GetObject`` and ``GetObjectVersion``, write gives ``PutObject`` and
``AbortMultipartUpload``, delete gives ``DeleteObject``, each on ``<bucket>/<prefix>/*``, and the read copies are put and deleted by exact version only. The
tests probe object keys, not policy strings, so a grant written as a wider pattern is caught as well as an exact one: ``warehouse/*`` covers
``warehouse/raw_records/...``, which only the record load writes (as the records identity) and no workload may delete. AIStor has no permissions boundary:
the policy is the whole grant.
"""

from __future__ import annotations

import fnmatch
import json
import unittest
from pathlib import Path
from typing import Any

from spark.maintenance import COMPACTED_NAMESPACES
from tests.fast.test_aistor_workload_grants import BUCKET, file_access, grants

WRITE_ACTIONS = ("s3:PutObject", "s3:AbortMultipartUpload", "s3:DeleteObject", "s3:DeleteObjectVersion")
RAW_KEY = "warehouse/raw_records/lab_data_1234/data/00000-0-file.parquet"
# Nessie keeps a table at warehouse/<namespace>/<table>/..., so the key of a file of a table of a namespace is this.


def key_of(namespace: str) -> str:
    return f"warehouse/{namespace}/some_table_1234/data/00000-0-file.parquet"


def policy_pairs(access: dict[str, list[str]]) -> list[tuple[str, str]]:
    """The allowed (action, resource pattern) pairs of the policy that the grants make."""
    found: list[tuple[str, str]] = []
    for statement in grants.policy_document(BUCKET, access)["Statement"]:
        actions = statement["Action"] if isinstance(statement["Action"], list) else [statement["Action"]]
        resources = statement["Resource"] if isinstance(statement["Resource"], list) else [statement["Resource"]]
        found += [(action, resource) for action in actions for resource in resources]
    return found


def effective(access: dict[str, list[str]], action: str, key: str) -> bool:
    """The policy allows ``action`` on ``key``."""
    arn = f"arn:aws:s3:::{BUCKET}/{key}"
    return any(granted == action and fnmatch.fnmatchcase(arn, pattern) for granted, pattern in policy_pairs(access))


def raw_records_writers(accesses: dict[str, dict[str, list[str]]]) -> list[str]:
    """Each workload and write or delete action that is allowed on a ``raw_records`` key."""
    return [f"{name}: {action}" for name, access in sorted(accesses.items()) for action in WRITE_ACTIONS if effective(access, action, RAW_KEY)]


# The one writer of the loaded tables: the record load, which runs as the records identity, replaces tables and deletes nothing there.
RECORD_LOAD_WRITES = ["records: s3:AbortMultipartUpload", "records: s3:PutObject"]


class RealFileTest(unittest.TestCase):
    def setUp(self) -> None:
        self.access: dict[str, Any] = file_access()

    def test_only_the_record_load_s_workload_can_write_a_raw_records_key_and_no_workload_can_delete_one(self) -> None:
        self.assertEqual(RECORD_LOAD_WRITES, sorted(raw_records_writers(self.access)))

    def test_the_workloads_that_check_tags_and_read_raw_records_still_read_it(self) -> None:
        for name in ("records", "bronze", "silver", "maintenance"):
            with self.subTest(name):
                self.assertTrue(effective(self.access[name], "s3:GetObject", RAW_KEY))

    def test_the_records_identity_reads_and_puts_a_read_copy_and_can_never_delete_one_and_bronze_reaches_none(self) -> None:
        copy = "records_input/record_example/clinical.csv"
        for action in ("s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"):
            with self.subTest(action=action):
                self.assertTrue(effective(self.access["records"], action, copy))
        for action in ("s3:DeleteObject", "s3:DeleteObjectVersion"):
            with self.subTest(action=action):
                self.assertFalse(effective(self.access["records"], action, copy))
        self.assertTrue(effective(self.access["orchestrator"], "s3:DeleteObjectVersion", copy), "the controller removes its copies")
        self.assertFalse(effective(self.access["orchestrator"], "s3:DeleteObject", copy), "a copy is removed by exact version, never as a whole object")
        for action in ("s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"):
            with self.subTest(bronze=action):
                self.assertFalse(effective(self.access["bronze"], action, copy))

    def test_maintenance_writes_every_namespace_it_compacts_and_no_other(self) -> None:
        maintenance = self.access["maintenance"]
        for namespace in COMPACTED_NAMESPACES:
            with self.subTest(namespace):
                self.assertTrue(effective(maintenance, "s3:PutObject", key_of(namespace)))
        self.assertFalse(effective(maintenance, "s3:PutObject", key_of("raw_records")))
        self.assertFalse(effective(maintenance, "s3:PutObject", key_of("another_namespace")))
        self.assertFalse(effective(maintenance, "s3:PutObject", "warehouse/loose_file.parquet"))

    def test_maintenance_deletes_nothing_anywhere(self) -> None:
        maintenance = self.access["maintenance"]
        for action in ("s3:DeleteObject", "s3:DeleteObjectVersion"):
            for namespace in (*COMPACTED_NAMESPACES, "raw_records"):
                with self.subTest(action=action, namespace=namespace):
                    self.assertFalse(effective(maintenance, action, key_of(namespace)))

    def test_the_compacted_namespaces_are_exactly_the_ones_maintenance_may_write(self) -> None:
        written = sorted(
            prefix.removeprefix("warehouse/") for prefix, modes in self.access["maintenance"].items() if "write" in modes and prefix != "warehouse"
        )
        self.assertEqual(sorted(COMPACTED_NAMESPACES), written)
        self.assertNotIn("warehouse", [prefix for prefix, modes in self.access["maintenance"].items() if "write" in modes])

    def test_no_workload_reaches_a_state_or_airbyte_key_or_any_key_outside_the_data_prefixes(self) -> None:
        for name, access in self.access.items():
            for key in ("state/terraform.tfstate", "airbyte/logs/x", "other/key", "warehouse_extra/x"):
                for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject"):
                    with self.subTest(name=name, key=key, action=action):
                        self.assertFalse(effective(access, action, key))


ROOT = Path(__file__).resolve().parents[2]
BOUNDARY = ROOT / "infra" / "iam" / "boundary" / "healthcare_surgical_risk_streaming_role_boundary.json"
# The policy of each workload's AWS role in the last release that gave the workloads AWS roles, frozen: it does not follow compose/workload_grants.json, so a
# grant widened in that file or in the AIStor policy's renderer is compared with what the workload had, not with itself.
FROZEN_AWS = ROOT / "tests" / "fixtures" / "aws_grants" / "workload_role_policies.json"
LISTING_ACTIONS = ("s3:ListBucket", "s3:ListBucketVersions")
BUCKET_ARN = f"arn:aws:s3:::{BUCKET}"


def as_list(value: Any) -> list[str]:
    return list(value) if isinstance(value, list) else [value]


def grants_of(document: dict[str, Any]) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    """The listing grants, as (action, ``s3:prefix`` pattern), and the object grants, as (action, full key pattern below the bucket), of a policy on the
    project's bucket. A statement of any other form fails: a listing with no prefix condition, a listing of another resource, an object grant outside the
    bucket, a condition on an object grant or anything but Allow."""
    listing: set[tuple[str, str]] = set()
    objects: set[tuple[str, str]] = set()
    for statement in document["Statement"]:
        actions, resources = as_list(statement["Action"]), as_list(statement["Resource"])
        if statement["Effect"] != "Allow" or set(statement) - {"Sid", "Effect", "Action", "Resource", "Condition"}:
            raise AssertionError(f"statement {statement.get('Sid')} is not a plain Allow")
        if set(actions) & set(LISTING_ACTIONS):
            condition = statement.get("Condition")
            if set(actions) - set(LISTING_ACTIONS) or resources != [BUCKET_ARN] or not isinstance(condition, dict) or list(condition) != ["StringLike"]:
                raise AssertionError(f"statement {statement.get('Sid')} lists the bucket without one prefix condition")
            if list(condition["StringLike"]) != ["s3:prefix"]:
                raise AssertionError(f"statement {statement.get('Sid')} lists the bucket without one prefix condition")
            listing |= {(action, pattern) for action in actions for pattern in as_list(condition["StringLike"]["s3:prefix"])}
            continue
        if "Condition" in statement or any(not resource.startswith(f"{BUCKET_ARN}/") for resource in resources):
            raise AssertionError(f"statement {statement.get('Sid')} grants objects outside the bucket or under a condition")
        objects |= {(action, resource.removeprefix(f"{BUCKET_ARN}/")) for action in actions for resource in resources}
    return listing, objects


def frozen_aws_grants() -> dict[str, tuple[set[tuple[str, str]], set[tuple[str, str]]]]:
    policies: dict[str, Any] = json.loads(FROZEN_AWS.read_text().replace("${S3_BUCKET}", BUCKET))["policies"]
    return {name: grants_of(policy) for name, policy in policies.items()}


def boundary_statements() -> list[dict[str, Any]]:
    document: dict[str, Any] = json.loads(BOUNDARY.read_text().replace("${S3_BUCKET}", BUCKET))
    return [statement for statement in document["Statement"] if statement["Effect"] == "Allow"]


def boundary_lists(action: str, pattern: str) -> bool:
    """Whether the AWS permissions boundary allows ``action`` on the bucket for every prefix that the ``s3:prefix`` pattern ``pattern`` matches."""
    return any(
        action in as_list(statement["Action"])
        and BUCKET_ARN in as_list(statement["Resource"])
        and any(fnmatch.fnmatchcase(pattern, allowed) for allowed in as_list(statement.get("Condition", {}).get("StringLike", {}).get("s3:prefix", [])))
        for statement in boundary_statements()
    )


def boundary_allows(action: str, pattern: str) -> bool:
    """Whether the AWS permissions boundary allows ``action`` on every key that the key pattern ``pattern`` (below the bucket) matches."""
    return any(
        action in as_list(statement["Action"]) and any(fnmatch.fnmatchcase(f"{BUCKET_ARN}/{pattern}", resource) for resource in as_list(statement["Resource"]))
        for statement in boundary_statements()
    )


def wider_than_aws(name: str, document: dict[str, Any]) -> list[str]:
    """Each grant of ``document`` that the frozen AWS role of the workload ``name`` did not have or the boundary did not allow, with the full prefix."""
    listing, objects = grants_of(document)
    frozen_listing, frozen_objects = frozen_aws_grants()[name]
    found = [
        f"list {action} {pattern}" for action, pattern in sorted(listing) if (action, pattern) not in frozen_listing or not boundary_lists(action, pattern)
    ]
    return found + [
        f"object {action} {pattern}" for action, pattern in sorted(objects) if (action, pattern) not in frozen_objects or not boundary_allows(action, pattern)
    ]


class NotWiderThanAwsTest(unittest.TestCase):
    """The AIStor policy of a workload gives no listing condition and no object grant, compared by its full prefix, that the workload's frozen AWS role did not
    have and the permissions boundary did not allow: the move to AIStor widens nothing."""

    def test_the_workloads_with_an_aistor_policy_are_the_ones_that_had_an_aws_role(self) -> None:
        self.assertEqual(sorted(frozen_aws_grants()), sorted(file_access()))

    def test_no_workload_gets_a_listing_condition_or_an_object_grant_that_its_aws_role_and_the_boundary_did_not_both_allow(self) -> None:
        for name, access in file_access().items():
            with self.subTest(name=name):
                self.assertEqual([], wider_than_aws(name, grants.policy_document(BUCKET, access)))

    def test_every_listing_condition_and_object_grant_of_the_frozen_roles_is_compared_by_its_full_prefix(self) -> None:
        listing, objects = frozen_aws_grants()["silver"]
        self.assertIn(("s3:ListBucket", "warehouse/silver/*"), listing)
        self.assertIn(("s3:PutObject", "warehouse/silver/*"), objects)
        self.assertNotIn(("s3:PutObject", "warehouse/*"), objects)

    def test_the_checksum_check_writes_a_manifest_with_a_put_and_nothing_else(self) -> None:
        _, objects = grants_of(grants.policy_document(BUCKET, file_access()["ingestion_check"]))
        self.assertIn(("s3:PutObject", "manifests/*"), objects)
        self.assertNotIn(("s3:AbortMultipartUpload", "manifests/*"), objects)
        self.assertNotIn(("s3:DeleteObject", "manifests/*"), objects)


class PlantedWideningTest(unittest.TestCase):
    """The comparison names a widened grant of each kind, so a test that passes is not one that cannot fail."""

    def silver(self) -> dict[str, Any]:
        document: dict[str, Any] = grants.policy_document(BUCKET, file_access()["silver"])
        return document

    def test_silver_s_listing_widened_to_landing_is_named(self) -> None:
        document = self.silver()
        next(statement for statement in document["Statement"] if statement["Sid"] == "ListPrefixes")["Condition"]["StringLike"]["s3:prefix"].append("landing/*")
        self.assertEqual(["list s3:ListBucket landing/*", "list s3:ListBucketVersions landing/*"], wider_than_aws("silver", document))

    def test_silver_with_read_on_landing_in_the_grants_is_named_for_its_listing_and_its_objects(self) -> None:
        access = file_access()["silver"] | {"landing": ["read"]}
        self.assertEqual(
            [
                "list s3:ListBucket landing/*",
                "list s3:ListBucketVersions landing/*",
                "object s3:GetObject landing/*",
                "object s3:GetObjectVersion landing/*",
            ],
            wider_than_aws("silver", grants.policy_document(BUCKET, access)),
        )

    def test_a_write_widened_from_its_own_table_prefix_to_the_whole_warehouse_is_named_though_both_start_with_warehouse(self) -> None:
        access = {prefix: modes for prefix, modes in file_access()["silver"].items() if prefix != "warehouse/silver"} | {"warehouse": ["read", "write"]}
        self.assertIn("object s3:PutObject warehouse/*", wider_than_aws("silver", grants.policy_document(BUCKET, access)))

    def test_a_listing_with_no_prefix_condition_fails_the_comparison(self) -> None:
        document = self.silver()
        del next(statement for statement in document["Statement"] if statement["Sid"] == "ListPrefixes")["Condition"]
        with self.assertRaises(AssertionError):
            wider_than_aws("silver", document)

    def test_a_listing_pattern_that_the_boundary_does_not_cover_is_named_even_where_the_frozen_role_had_it(self) -> None:
        self.assertFalse(boundary_lists("s3:ListBucket", "state/*"))
        self.assertTrue(boundary_lists("s3:ListBucket", "warehouse/silver/*"))
        self.assertFalse(boundary_allows("s3:PutObject", "state/*"))


class PlantedGrantTest(unittest.TestCase):
    """The effective check names a grant that reaches ``raw_records`` however it is written."""

    def setUp(self) -> None:
        self.access: dict[str, Any] = file_access()

    def test_maintenance_with_write_on_the_whole_warehouse_is_named(self) -> None:
        self.access["maintenance"]["warehouse"] = ["read", "write"]
        self.assertEqual(["maintenance: s3:AbortMultipartUpload", "maintenance: s3:PutObject", *RECORD_LOAD_WRITES], sorted(raw_records_writers(self.access)))

    def test_a_layer_workload_with_write_and_delete_on_raw_records_is_named(self) -> None:
        self.access["bronze"]["warehouse/raw_records"] = ["read", "write", "delete"]
        self.assertEqual(
            ["bronze: s3:AbortMultipartUpload", "bronze: s3:DeleteObject", "bronze: s3:PutObject", *RECORD_LOAD_WRITES],
            sorted(raw_records_writers(self.access)),
        )

    def test_a_workload_with_write_on_the_whole_warehouse_is_named_by_the_wide_pattern_not_by_an_exact_arn(self) -> None:
        self.access["trino"]["warehouse"] = ["read", "write"]
        self.assertEqual([*RECORD_LOAD_WRITES, "trino: s3:AbortMultipartUpload", "trino: s3:PutObject"], sorted(raw_records_writers(self.access)))


if __name__ == "__main__":
    unittest.main()
