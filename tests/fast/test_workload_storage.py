"""How the end-to-end runners reach AIStor as a workload of the deploy (``tests/fast/workload_storage.py``): the grants come from the deploy's own file and
reader, a command that could reach another store than AIStor or that holds more than the workload's own access never starts, a refusal is AIStor's own whole
answer to that operation, and the calls that prove whose session a workload holds are chosen from the grants and judged against the real policies."""

from __future__ import annotations

import base64
import hashlib
import json
import unittest
from typing import Any

import yaml

from tests.fast import workload_storage as storage
from tests.fast.test_aistor_workload_grants import BUCKET, ROOT, file_access, grants
from tests.fast.test_workload_effective_access import effective

PROJECT = "surgical_risk"
IMAGE = "example.invalid/image@sha256:" + "a" * 64
LISTING = ["s3api", "list-objects-v2", "--bucket", BUCKET, "--prefix", "landing/"]
# What the AWS command line writes for AIStor's refusal: an empty line, then the code, the operation and AIStor's message. The releases since 2.43 put their
# name and level first; the release of the images (2.42.1) does not. With a limit of attempts it also says how many retries it made.
DENIED = "\naws: [ERROR]: An error occurred (AccessDenied) when calling the {} operation: Access Denied.\n"
MARK, RETRIES = "aws: [ERROR]: ", " (reached max retries: 0)"
SERVICES = {"bronze": "spark_bronze", "gold": "spark_gold", "maintenance": "spark_maintenance", "trino": "trino", "replay": "replay"}


def command(program: list[str] | None = None, *, entry: str = "aws", workload: str = "bronze") -> list[str]:
    access = storage.access_words(PROJECT, workload)
    return ["docker", "run", "--rm", "--name", "one", "--label", "run=1", *access, "--entrypoint", entry, IMAGE, *(LISTING if program is None else program)]


def without(words: list[str], value: str) -> list[str]:
    """The command without the option whose value is ``value``."""
    at = words.index(value)
    return [*words[: at - 1], *words[at + 1 :]]


class Grants(unittest.TestCase):
    def test_the_grants_are_the_ones_of_the_deploys_file_as_its_own_reader_gives_them(self) -> None:
        self.assertEqual(file_access(), storage.workload_grants())


class AccessOfTheDeploy(unittest.TestCase):
    """The words give a one-off what the deploy gives the workload's own service, and nothing else."""

    def test_the_endpoint_the_configuration_and_the_metadata_setting_are_the_services_own(self) -> None:
        for workload, name in SERVICES.items():
            with self.subTest(workload=workload):
                service = yaml.safe_load((ROOT / "compose" / "services" / f"{name}.yml").read_text())["services"]
                environment = next(item["environment"] for item in service.values() if "AWS_ENDPOINT_URL_S3" in item.get("environment", {}))
                words = storage.access_words(PROJECT, workload)
                given = dict(value.split("=", 1) for option, value in zip(words, words[1:], strict=False) if option == "--env")
                self.assertEqual({key: str(environment[key]) for key in given}, given)
                self.assertIn("AWS_ENDPOINT_URL_S3", given)

    def test_the_network_is_the_compose_projects_default_one_and_no_service_names_another(self) -> None:
        words = storage.access_words(PROJECT, "bronze")
        self.assertEqual("surgical_risk_default", words[words.index("--network") + 1])
        for name in ("aistor", *SERVICES.values()):
            document = yaml.safe_load((ROOT / "compose" / "services" / f"{name}.yml").read_text())
            self.assertNotIn("networks", document)
            self.assertEqual([], [service for service in document["services"].values() if "networks" in service])

    def test_only_the_workloads_own_folder_and_the_client_configuration_are_mounted_and_read_only(self) -> None:
        words = storage.access_words(PROJECT, "trino")
        mounts = [value for option, value in zip(words, words[1:], strict=False) if option == "--volume"]
        self.assertEqual(
            ["/run/workload_access/trino:/run/workload_access:ro", "/etc/workload_access/client_config:/etc/workload_access/client_config:ro"], mounts
        )


class NoCallOutsideAistor(unittest.TestCase):
    """The AWS command line sends a call with no endpoint to AWS. The guard reads the finished command, so no runner can start one."""

    def refused(self, words: list[str]) -> None:
        with self.assertRaises(storage.StorageRefused):
            storage.require_aistor(words, PROJECT, "bronze", IMAGE)

    def test_the_whole_command_passes_for_the_command_line_and_for_a_script(self) -> None:
        storage.require_aistor(command(), PROJECT, "bronze", IMAGE)
        storage.require_aistor(command(["-c", 'f=$(mktemp) && aws s3api put-object --body "$f"'], entry="sh"), PROJECT, "bronze", IMAGE)

    def test_a_command_without_the_endpoint_setting_is_refused(self) -> None:
        self.refused(without(command(), "AWS_ENDPOINT_URL_S3=http://aistor:9000"))

    def test_a_command_with_any_other_access_or_network_is_refused(self) -> None:
        whole = command()
        at = whole.index("--network")
        for label, words in (
            ("another endpoint", [word.replace("http://aistor:9000", "https://s3.us-west-2.amazonaws.com") for word in whole]),
            ("the endpoint set again", [*whole[:at], "--env", "AWS_ENDPOINT_URL_S3=", *whole[at:]]),
            ("a joined setting", [*whole[:at], "--env=AWS_ENDPOINT_URL_S3=", *whole[at:]]),
            ("a short setting", [*whole[:at], "-e", "AWS_ENDPOINT_URL_S3=", *whole[at:]]),
            ("a file of settings", [*whole[:at], "--env-file", "x", *whole[at:]]),
            ("a static key", [*whole[:at], "--env", "AWS_ACCESS_KEY_ID=x", *whole[at:]]),
            ("no network", without(whole, "surgical_risk_default")),
            ("the host's network", [word.replace("surgical_risk_default", "host") for word in whole]),
            ("no credential file", without(whole, "/run/workload_access/bronze:/run/workload_access:ro")),
            ("another workload's file", [word.replace("/bronze:", "/gold:") for word in whole]),
            ("one more folder", [*whole[:at], "--volume", "/run/workload_access:/other:ro", *whole[at:]]),
            ("one more folder in the short form", [*whole[:at], "-v", "/run/workload_access:/other:ro", *whole[at:]]),
            ("one more mount", [*whole[:at], "--mount", "type=bind,src=/root,dst=/root", *whole[at:]]),
            ("the instance metadata", without(whole, "AWS_EC2_METADATA_DISABLED=true")),
            ("another image", [word.replace(IMAGE, "other") for word in whole]),
        ):
            with self.subTest(label):
                self.assertNotEqual(whole, words)
                self.refused(words)

    def test_a_service_that_the_endpoint_setting_does_not_cover_and_an_option_that_overrides_it_are_refused(self) -> None:
        for label, program, entry in (
            ("the token service", ["sts", "get-caller-identity"], "aws"),
            ("the identity service in a script", ["-c", "aws iam get-user"], "sh"),
            ("one good and one other call in a script", ["-c", "aws s3api list-buckets && aws sts get-caller-identity"], "sh"),
            ("a script with no call", ["-c", "true"], "sh"),
            ("another endpoint", [*LISTING, "--endpoint-url", "https://s3.amazonaws.com"], "aws"),
            ("another endpoint, joined", [*LISTING, "--endpoint-url=https://s3.amazonaws.com"], "aws"),
            ("another endpoint in a script", ["-c", "aws s3api list-buckets --endpoint-url https://s3.amazonaws.com"], "sh"),
            ("another profile", [*LISTING, "--profile", "x"], "aws"),
            ("no signature", [*LISTING, "--no-sign-request"], "aws"),
            ("a setting inside a script", ["-c", "AWS_ENDPOINT_URL_S3= aws s3api list-buckets"], "sh"),
            ("the endpoint removed inside a script", ["-c", "unset AWS_ENDPOINT_URL_S3; aws s3api list-buckets"], "sh"),
            ("an empty environment inside a script", ["-c", "env -i aws s3api list-buckets"], "sh"),
            ("another service by the program's path", ["-c", "aws s3api list-buckets; /usr/local/bin/aws sts get-caller-identity"], "sh"),
            ("another program", LISTING, "python"),
        ):
            with self.subTest(label):
                self.refused(command(program, entry=entry))


class RefusalOfAistor(unittest.TestCase):
    def test_the_answer_that_the_pinned_command_line_writes_is_a_refusal_of_that_operation(self) -> None:
        for operation in ("ListObjectsV2", "PutObject", "DeleteObject"):
            with self.subTest(operation):
                self.assertTrue(storage.refused(254, DENIED.format(operation), operation))
                self.assertTrue(storage.refused(254, DENIED.format(operation).replace(MARK, ""), operation))

    def test_a_refusal_at_the_limit_of_attempts_is_the_same_refusal_with_and_without_the_mark(self) -> None:
        for operation in ("ListObjectsV2", "PutObject", "DeleteObject"):
            for text in (DENIED, DENIED.replace(MARK, "")):
                with self.subTest(operation, text=text[:20]):
                    self.assertTrue(storage.refused(254, text.replace(" operation:", f" operation{RETRIES}:").format(operation), operation))

    def test_anything_else_is_no_refusal(self) -> None:
        whole = DENIED.format("PutObject")
        for label, code, error in (
            ("another operation", 254, DENIED.format("ListObjectsV2")),
            ("a missing bucket", 254, whole.replace("AccessDenied", "NoSuchBucket")),
            ("an unknown key", 254, whole.replace("AccessDenied", "InvalidAccessKeyId")),
            ("no connection", 255, '\naws: [ERROR]: Could not connect to the endpoint URL: "http://aistor:9000/b"\n'),
            ("a bad command", 252, whole),
            ("a success", 0, whole),
            ("a cut line", 254, whole.removesuffix("\n")),
            ("two errors", 254, whole + whole),
            ("two errors on one line", 254, whole.replace("Access Denied.", "An error occurred (NoSuchBucket) when calling the PutObject operation: x")),
            ("another note after the operation", 254, whole.replace(" operation:", " operation (synthetic note):")),
            ("a retry note with no count", 254, whole.replace(" operation:", " operation (reached max retries: ):")),
            ("a text inside another line", 254, "note: " + whole.strip() + "\n"),
            ("the code alone", 254, "AccessDenied\n"),
            ("nothing", 254, ""),
        ):
            with self.subTest(label):
                self.assertFalse(storage.refused(code, error, "PutObject"))


def listing(**changes: Any) -> str:
    page = {"IsTruncated": False, "Name": BUCKET, "Prefix": "landing/", "MaxKeys": 1, "KeyCount": 0, **changes}
    return json.dumps({name: value for name, value in page.items() if value is not None}) + "\n"


class ListingPage(unittest.TestCase):
    def test_a_whole_page_of_the_asked_bucket_and_prefix_gives_its_keys_and_its_next_token(self) -> None:
        self.assertEqual(([], None), storage.listing_page(0, listing(), BUCKET, "landing/", None))
        page = listing(KeyCount=1, Contents=[{"Key": "landing/a"}], IsTruncated=True, NextContinuationToken="more")
        self.assertEqual((["landing/a"], "more"), storage.listing_page(0, page, BUCKET, "landing/", None))

    def test_a_page_of_another_bucket_prefix_or_form_is_none(self) -> None:
        for label, code, text in (
            ("a failure", 254, listing()),
            ("another bucket", 0, listing(Name="other")),
            ("another prefix", 0, listing(Prefix="")),
            ("no count", 0, listing(KeyCount=None)),
            ("a cut document", 0, listing()[:-1]),
        ):
            with self.subTest(label):
                self.assertIsNone(storage.listing_page(code, text, BUCKET, "landing/", None))


OPERATIONS = {"list-objects-v2": "ListObjectsV2", "list-object-versions": "ListObjectVersions", "put-object": "PutObject", "delete-object": "DeleteObject"}


def lists(access: dict[str, list[str]], action: str, asked: str) -> bool:
    """Whether AIStor's policy for ``access`` allows the listing ``action`` of the prefix ``asked``."""
    statements = [item for item in grants.policy_document(BUCKET, access)["Statement"] if action in item["Action"]]
    patterns = [pattern for item in statements for pattern in item["Condition"]["StringLike"]["s3:prefix"]]
    return any(asked.startswith(pattern.removesuffix("*")) for pattern in patterns)


def lets_through(access: dict[str, list[str]], program: list[str]) -> bool:
    """Whether AIStor's policy for ``access`` allows the call ``program``, by the action that the call's own words ask for: a delete that names a version
    needs ``s3:DeleteObjectVersion`` and a delete of a key alone ``s3:DeleteObject``, which are two grants of the deploy's policies."""
    given = dict(zip(program, program[1:], strict=False))
    if program[1].startswith("list-"):
        return lists(access, "s3:ListBucket" if program[1] == "list-objects-v2" else "s3:ListBucketVersions", given["--prefix"])
    action = "s3:PutObject" if program[1] == "put-object" else "s3:DeleteObjectVersion" if "--version-id" in given else "s3:DeleteObject"
    return effective(access, action, given["--key"])


def allowed(access: dict[str, list[str]], mode: str, prefix: str) -> bool:
    """Whether AIStor's policy for ``access`` lets the runner's call of ``mode`` on ``prefix`` through."""
    return lets_through(access, storage.call_of(mode, BUCKET, prefix, "abcd1234")[1])


def aistor_answer(program: list[str], bucket: str, access: dict[str, list[str]] | None, markers: dict[str, list[str]] | None = None) -> tuple[int, str, str]:
    """What the AWS command line gives for one storage call of the runner on a versioned bucket of AIStor under a session with the grants ``access``: the
    whole page of an empty prefix, the refusal that AIStor's policy of those grants makes, or the store's own answer to a call that a grant lets through.
    ``markers`` holds the delete markers of each key: a delete of a key alone adds one, and a delete of that version removes it."""
    given = dict(zip(program, program[1:], strict=False))
    held = {} if markers is None else markers
    if access is None or not lets_through(access, program):
        return 254, "", DENIED.format(OPERATIONS[program[1]])
    if program[1] == "list-objects-v2":
        return 0, listing(Name=bucket, Prefix=given["--prefix"]), ""
    if program[1] == "list-object-versions":
        listed = [{"Key": given["--prefix"], "VersionId": version, "IsLatest": True} for version in held.get(given["--prefix"], [])]
        return 0, json.dumps({"IsTruncated": False, "Name": bucket, "Prefix": given["--prefix"], **({"DeleteMarkers": listed} if listed else {})}) + "\n", ""
    if program[1] == "put-object":
        return 254, "", DENIED.format("PutObject").replace("AccessDenied", "BadDigest")
    of_key = held.setdefault(given["--key"], [])
    if "--version-id" in given:
        of_key[:] = [version for version in of_key if version != given["--version-id"]]
    else:
        of_key.append(f"syntheticMarker{len(of_key)}")
    return 0, '{"DeleteMarker": true}\n', ""


class CallsThatProveTheSession(unittest.TestCase):
    def setUp(self) -> None:
        self.grants = file_access()

    def passes(self, plan: storage.Plan, session: dict[str, list[str]]) -> bool:
        """Whether a session with the grants ``session`` gives every answer that the plan expects."""
        return all(allowed(session, "read", prefix) for prefix in plan.permitted) and not any(allowed(session, *call) for call in plan.refused)

    def test_each_workloads_own_session_gives_every_expected_answer(self) -> None:
        for name, access in self.grants.items():
            with self.subTest(name):
                self.assertTrue(self.passes(storage.proof_plan(name, self.grants), access))

    def test_each_workload_has_a_permitted_call_and_a_refused_call_of_every_mode_that_another_workload_holds(self) -> None:
        for name in self.grants:
            with self.subTest(name):
                plan = storage.proof_plan(name, self.grants)
                self.assertTrue(plan.permitted)
                self.assertEqual({"read", "write", "delete"}, {mode for mode, _ in plan.refused})
                for mode, prefix in plan.refused:
                    self.assertTrue(any(allowed(other, mode, prefix) for other in self.grants.values()), (mode, prefix))

    def test_another_workloads_session_fails_a_call_unless_the_plan_names_it_as_not_told_apart(self) -> None:
        for name in self.grants:
            plan = storage.proof_plan(name, self.grants)
            for other, access in self.grants.items():
                if other != name:
                    with self.subTest(name, session=other):
                        self.assertEqual(other in plan.alike, self.passes(plan, access))

    def test_the_sessions_that_no_call_tells_apart_are_the_two_that_the_records_name(self) -> None:
        """A session that holds less than the workload's grants and lists the same prefixes differs only in a write or delete that the runner never makes."""
        found = {name: storage.proof_plan(name, self.grants).alike for name in self.grants}
        self.assertEqual({"ingestion_check": ("replay",), "maintenance": ("trino",)}, {name: alike for name, alike in found.items() if alike})

    def test_the_calls_are_few(self) -> None:
        plans = [storage.proof_plan(name, self.grants) for name in self.grants]
        self.assertLessEqual(max(len(plan.permitted) + len(plan.refused) for plan in plans), 8)


class CallsWithoutEffect(unittest.TestCase):
    """A call that a wrong grant lets through must not change the live lake."""

    def option(self, words: list[str], name: str) -> str:
        return words[words.index(name) + 1]

    def test_a_write_names_the_digest_of_another_content_so_an_accepted_one_stores_nothing(self) -> None:
        operation, words = storage.call_of("write", BUCKET, "warehouse/gold", "abcd1234")
        self.assertEqual(("PutObject", ["s3api", "put-object"]), (operation, words[:2]))
        self.assertEqual("warehouse/gold/workload_probe_abcd1234", self.option(words, "--key"))
        digest = base64.b64decode(self.option(words, "--content-md5"), validate=True)
        self.assertEqual(16, len(digest))
        self.assertNotEqual(hashlib.md5(b"", usedforsecurity=False).digest(), digest)
        self.assertNotIn("--body", words)

    def test_a_delete_of_a_read_copy_names_one_version_that_does_not_exist(self) -> None:
        operation, words = storage.call_of("delete", BUCKET, "records_input", "abcd1234")
        self.assertEqual("DeleteObject", operation)
        self.assertEqual("00000000-0000-4000-8000-000000000000", self.option(words, "--version-id"))

    def test_each_refused_delete_asks_for_the_grant_that_another_workload_holds_and_this_one_does_not(self) -> None:
        """The grants of a version and of a key are two actions: a delete that names a version in a warehouse folder is refused to every workload, the folder's
        own too, so its refusal would say nothing about the session."""
        real = file_access()
        for name, access in real.items():
            for mode, prefix in storage.proof_plan(name, real).refused:
                with self.subTest(name, mode=mode, prefix=prefix):
                    words = storage.call_of(mode, BUCKET, prefix, "abcd1234")[1]
                    self.assertFalse(lets_through(access, words))
                    self.assertTrue(any(lets_through(other, words) for other in real.values()))

    def test_only_the_orchestrators_delete_names_a_key_alone_and_the_plan_says_that_it_can_leave_a_marker(self) -> None:
        real = file_access()
        found = {name for name in real for mode, prefix in storage.proof_plan(name, real).refused if storage.leaves_a_marker(mode, prefix)}
        self.assertEqual({"orchestrator"}, found)
        for mode, prefix in (("delete", "records_input"), ("write", "warehouse/bronze"), ("read", "warehouse/bronze")):
            self.assertFalse(storage.leaves_a_marker(mode, prefix))

    def test_a_delete_elsewhere_names_the_runs_own_key_and_no_version(self) -> None:
        _, words = storage.call_of("delete", BUCKET, "warehouse/bronze", "abcd1234")
        self.assertEqual("warehouse/bronze/workload_probe_abcd1234", self.option(words, "--key"))
        self.assertNotIn("--version-id", words)

    def test_a_list_asks_for_one_whole_page(self) -> None:
        operation, words = storage.call_of("read", BUCKET, "landing", "abcd1234")
        self.assertEqual("ListObjectsV2", operation)
        self.assertEqual("landing/", self.option(words, "--prefix"))
        self.assertIn("--no-paginate", words)

    def test_every_call_passes_the_guard(self) -> None:
        for mode in ("read", "write", "delete"):
            with self.subTest(mode):
                storage.require_aistor(command(storage.call_of(mode, BUCKET, "landing", "abcd1234")[1]), PROJECT, "bronze", IMAGE)


class VersionPage(unittest.TestCase):
    """The versions of one key, from S3's own whole page: a version that is a delete marker is told from one that holds an object."""

    KEY = "warehouse/bronze/workload_probe_abcd1234"

    def page(self, **changes: Any) -> str:
        document = {"IsTruncated": False, "Name": BUCKET, "Prefix": self.KEY, **changes}
        return json.dumps({name: value for name, value in document.items() if value is not None}) + "\n"

    def test_a_whole_page_gives_each_version_of_the_exact_key(self) -> None:
        self.assertEqual({}, storage.version_page(0, self.page(), BUCKET, self.KEY))
        text = self.page(
            Versions=[{"Key": self.KEY, "VersionId": "one"}, {"Key": f"{self.KEY}_other", "VersionId": "two"}],
            DeleteMarkers=[{"Key": self.KEY, "VersionId": "three"}],
        )
        self.assertEqual({"one": False, "three": True}, storage.version_page(0, text, BUCKET, self.KEY))

    def test_two_keys_may_have_a_version_of_one_id(self) -> None:
        text = self.page(Versions=[{"Key": self.KEY, "VersionId": "one"}], DeleteMarkers=[{"Key": f"{self.KEY}_other", "VersionId": "one"}])
        self.assertEqual({"one": False}, storage.version_page(0, text, BUCKET, self.KEY))

    def test_anything_else_is_no_page(self) -> None:
        one, other = {"Key": self.KEY, "VersionId": "one"}, {"Key": f"{self.KEY}_other", "VersionId": "one"}
        for label, code, text in (
            ("a failure", 254, self.page()),
            ("nothing", 0, ""),
            ("a cut document", 0, self.page()[:-1]),
            ("another bucket", 0, self.page(Name="other")),
            ("another prefix", 0, self.page(Prefix="warehouse/")),
            ("more pages", 0, self.page(IsTruncated=True)),
            ("no word on more pages", 0, self.page(IsTruncated=None)),
            ("markers of another form", 0, self.page(DeleteMarkers={})),
            ("a marker with no version", 0, self.page(DeleteMarkers=[{"Key": self.KEY}])),
            ("a marker with no key", 0, self.page(DeleteMarkers=[{"VersionId": "one"}])),
            ("one version as an object and as a marker", 0, self.page(Versions=[one], DeleteMarkers=[one])),
            ("one object twice", 0, self.page(Versions=[one, one])),
            ("one marker twice", 0, self.page(DeleteMarkers=[one, one])),
            ("one version of another key twice", 0, self.page(Versions=[other], DeleteMarkers=[other])),
        ):
            with self.subTest(label):
                self.assertIsNone(storage.version_page(code, text, BUCKET, self.KEY))


class RefusalThatProves(unittest.TestCase):
    """A refused call proves a session only where the tracked grants hold it for another workload and not for this one."""

    def test_it_follows_the_grants(self) -> None:
        real = file_access()
        self.assertTrue(storage.held_only_by_others("trino", "read", "landing", real))
        self.assertTrue(storage.held_only_by_others("orchestrator", "delete", "warehouse/bronze", real))
        self.assertFalse(storage.held_only_by_others("bronze", "read", "landing", real), "its own grants hold the call")
        self.assertFalse(storage.held_only_by_others("trino", "delete", "landing", real), "no workload's grants hold the call")
        self.assertFalse(storage.held_only_by_others("stranger", "read", "landing", real), "the file does not name the workload")


if __name__ == "__main__":
    unittest.main()
