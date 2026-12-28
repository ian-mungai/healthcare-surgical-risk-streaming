"""The services that touch the lake reach AIStor and no AWS address: its address in each service's environment, no cloud or metadata address anywhere in their
configuration, no new host port, and the object store of the replay and the Bronze job built on that address or not at all.

The S3 client libraries read their settings from the variables that they name (``AWS_CONFIG_FILE``, ``AWS_EC2_METADATA_DISABLED``, ``AWS_ENDPOINT_URL_S3``), so
those names stay. A service of the moved workloads sets the address of the AIStor service on the Compose network, and the Trino catalogs and the Spark options
read it from there. The first cases read the tracked Compose files and Trino properties. The last cases build the shared object store with stand-ins for
``boto3`` and ``botocore``, which the development environment does not have, and show that a missing, cloud or metadata address is refused before a client
is made.
"""

from __future__ import annotations

import importlib
import sys
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from scripts.aws_cli import Aws
from scripts.ingestion import closed
from scripts.ingestion.record_run import SettingsError as RecordSettingsError
from scripts.ingestion.record_run import project_store, settings_from_environment
from scripts.stack.yaml_text import load_yaml
from spark.settings import SettingsError, catalog_options

ROOT = Path(__file__).resolve().parents[2]
SERVICES = ROOT / "compose" / "services"
TRINO = ROOT / "compose" / "trino"
ENDPOINT = "http://aistor:9000"
MOVED = (
    "spark_bronze",
    "spark_silver",
    "spark_gold",
    "spark_stream",
    "spark_maintenance",
    "spark_records",
    "trino",
    "replay",
    "dagster_code_location",
)
CLOUD_WORDS = ("amazonaws.com", "169.254.169.254", "ec2.internal")


def services_of(name: str) -> dict[str, Any]:
    document: Any = load_yaml((SERVICES / f"{name}.yml").read_text())
    found: dict[str, Any] = document["services"]
    return found


def service(name: str) -> dict[str, Any]:
    found: dict[str, Any] = services_of(name)[name]
    return found


class ComposeTest(unittest.TestCase):
    def test_each_moved_service_sets_the_address_of_the_aistor_service_and_still_refuses_the_instance_metadata(self) -> None:
        for name in MOVED:
            with self.subTest(service=name):
                environment = service(name)["environment"]
                self.assertEqual(ENDPOINT, environment["AWS_ENDPOINT_URL_S3"])
                if name != "dagster_code_location":
                    self.assertIn("AWS_REGION", environment)
                self.assertEqual("true", environment["AWS_EC2_METADATA_DISABLED"])
                self.assertEqual("/etc/workload_access/client_config", environment["AWS_CONFIG_FILE"])

    def test_the_address_is_the_service_on_the_compose_network_and_the_aistor_service_has_that_name_and_port(self) -> None:
        aistor = service("aistor")
        self.assertEqual(["127.0.0.1:${AISTOR_HOST_PORT:-9000}:9000"], aistor["ports"])
        self.assertTrue(ENDPOINT.endswith("aistor:9000"))

    def test_no_moved_service_names_a_cloud_address_a_metadata_address_or_a_cloud_endpoint_in_any_of_its_files(self) -> None:
        for name in MOVED:
            with self.subTest(service=name):
                text = (SERVICES / f"{name}.yml").read_text().lower()
                for word in CLOUD_WORDS:
                    self.assertNotIn(word, text)
        for path in TRINO.glob("*.properties"):
            with self.subTest(file=path.name):
                for word in CLOUD_WORDS:
                    self.assertNotIn(word, path.read_text().lower())

    def test_no_moved_service_publishes_a_port_but_trino_on_the_loopback_address_it_already_had(self) -> None:
        for name in MOVED:
            with self.subTest(service=name):
                ports = service(name).get("ports", [])
                self.assertEqual(["127.0.0.1:${TRINO_HOST_PORT:-8080}:8080"] if name == "trino" else [], ports)

    def test_no_moved_service_depends_on_aistor_so_a_deploy_without_the_licence_still_starts_the_rest(self) -> None:
        for name in MOVED:
            with self.subTest(service=name):
                self.assertNotIn("aistor", service(name).get("depends_on", {}))


class TrinoTest(unittest.TestCase):
    def properties(self, name: str) -> dict[str, str]:
        found = {}
        for line in (TRINO / name).read_text().splitlines():
            if line.strip() and not line.startswith("#"):
                key, _, value = line.partition("=")
                found[key.strip()] = value.strip()
        return found

    def test_both_catalogs_read_the_storage_address_the_region_and_path_style_from_the_service(self) -> None:
        for name in ("lake.properties", "lake_pinned.properties"):
            with self.subTest(catalog=name):
                found = self.properties(name)
                self.assertEqual("${ENV:AWS_ENDPOINT_URL_S3}", found["s3.endpoint"])
                self.assertEqual("${ENV:AWS_REGION}", found["s3.region"])
                self.assertEqual("true", found["s3.path-style-access"])


NOT_THE_ADDRESS = (
    "http://aistor:9000/",
    "http://aistor:9001",
    "http://aistor:900",
    "http://aistor",
    "https://aistor:9000",
    "http://minio:9000",
    "http://AISTOR:9000",
    "http://127.0.0.1:9000",
    "http://aistor:9000 ",
    " http://aistor:9000",
    "http://aistor:9000/x",
    "http://user@aistor:9000",
    "http://s3.us-west-2.amazonaws.com:80",
    "http://169.254.169.254:80",
    "",
)


class ApprovedAddressTest(unittest.TestCase):
    """One closed check serves every reader of the lake: the address is exactly the approved one of the AIStor service, and a reader with none is refused."""

    def test_the_shared_check_accepts_exactly_the_approved_address_and_nothing_else(self) -> None:
        self.assertEqual("http://aistor:9000", closed.APPROVED_STORAGE_ENDPOINT)
        self.assertTrue(closed.is_approved_storage_endpoint("http://aistor:9000"))
        for value in (*NOT_THE_ADDRESS, None, 9000, b"http://aistor:9000", ["http://aistor:9000"]):
            with self.subTest(value=value):
                self.assertFalse(closed.is_approved_storage_endpoint(value))

    def test_the_approved_address_is_the_one_that_the_compose_services_set(self) -> None:
        for name in MOVED:
            with self.subTest(service=name):
                self.assertEqual(closed.APPROVED_STORAGE_ENDPOINT, service(name)["environment"]["AWS_ENDPOINT_URL_S3"])

    def test_the_spark_settings_refuse_every_other_address(self) -> None:
        good = {"nessie_uri": "http://nessie:19120/api/v2", "warehouse": "s3://example-bucket/warehouse/", "ref": "r", "region": "us-east-1"}
        self.assertEqual("http://aistor:9000", catalog_options(**good, endpoint="http://aistor:9000")["spark.sql.catalog.lake.s3.endpoint"])
        for value in NOT_THE_ADDRESS:
            with self.subTest(value=value), self.assertRaises(SettingsError) as caught:
                catalog_options(**good, endpoint=value)
            self.assertIn("AWS_ENDPOINT_URL_S3", str(caught.exception))
            self.assertNotIn("aistor:9001", str(caught.exception))

    def test_the_shared_object_store_refuses_every_other_address_and_a_missing_one(self) -> None:
        modules = fake_modules()
        with mock.patch.dict(sys.modules, modules):
            sys.modules.pop("casefile.s3_store", None)
            module = importlib.import_module("casefile.s3_store")
            for value in (*NOT_THE_ADDRESS, None):
                environment = {} if value is None else {"AWS_ENDPOINT_URL_S3": value}
                with self.subTest(value=value), mock.patch.dict("os.environ", environment, clear=True), self.assertRaises(module.StoreError):
                    module.S3ReadStore("example-project", "us-east-1")
            with mock.patch.dict("os.environ", {"AWS_ENDPOINT_URL_S3": "http://aistor:9000"}, clear=True):
                module.S3ReadStore("example-project", "us-east-1")
        sys.modules.pop("casefile.s3_store", None)
        self.assertEqual(1, len(modules["boto3"].made))

    def test_no_reader_keeps_a_check_of_its_own(self) -> None:
        for path in ("spark/settings.py", "casefile/s3_store.py", "scripts/ingestion/record_run.py"):
            with self.subTest(path=path):
                text = (ROOT / path).read_text()
                self.assertIn("is_approved_storage_endpoint", text)
                for word in ("amazonaws", "169.254", "CLOUD_ADDRESS_SUFFIXES"):
                    self.assertNotIn(word, text)


class RecordRunAddressTest(unittest.TestCase):
    environment = {
        "WAREHOUSE_LOCATION": "s3://example-bucket/warehouse",
        "AWS_REGION": "us-east-1",
        "NESSIE_URI": "http://nessie:19120/api/v2",
        "AWS_ENDPOINT_URL_S3": "http://aistor:9000",
    }

    def test_the_record_settings_carry_the_validated_address_and_refuse_a_missing_or_other_one(self) -> None:
        self.assertEqual("http://aistor:9000", settings_from_environment(self.environment).endpoint)
        for value in (*NOT_THE_ADDRESS, None):
            environment = {key: item for key, item in self.environment.items() if key != "AWS_ENDPOINT_URL_S3"} | (
                {} if value is None else {"AWS_ENDPOINT_URL_S3": value}
            )
            with self.subTest(value=value), self.assertRaises(RecordSettingsError) as caught:
                settings_from_environment(environment)
            self.assertIn("AWS_ENDPOINT_URL_S3", str(caught.exception))

    def test_the_project_store_and_the_copy_store_reach_the_aws_command_only_through_the_validated_address(self) -> None:
        store = project_store(self.environment)
        self.assertEqual("http://aistor:9000", getattr(store.aws, "endpoint", None))
        for value in (*NOT_THE_ADDRESS, None):
            environment = {key: item for key, item in self.environment.items() if key != "AWS_ENDPOINT_URL_S3"} | (
                {} if value is None else {"AWS_ENDPOINT_URL_S3": value}
            )
            with self.subTest(value=value), self.assertRaises(RecordSettingsError):
                project_store(environment)

    def test_every_call_of_the_aws_command_names_the_address_when_it_has_one_and_no_other_does(self) -> None:
        seen: list[list[str]] = []

        def run(program: str, arguments: list[str], **options: Any) -> Any:
            seen.append(arguments)
            return mock.Mock(returncode=0, stdout="{}", stderr="")

        with mock.patch("scripts.aws_cli.run_command", side_effect=run):
            Aws("default", "us-east-1", endpoint="http://aistor:9000").call("s3api", "list-object-versions")
            Aws("default", "us-east-1").call("s3api", "list-object-versions")
            Aws("default", "us-east-1", endpoint="http://aistor:9000").single_attempt().call("s3api", "head-object")
        self.assertEqual(["--endpoint-url", "http://aistor:9000"], seen[0][seen[0].index("--endpoint-url") : seen[0].index("--endpoint-url") + 2])
        self.assertNotIn("--endpoint-url", seen[1])
        self.assertIn("--endpoint-url", seen[2])


def fake_modules() -> dict[str, ModuleType]:
    """Stand-ins for the libraries that the replay and Bronze images hold: a client that records how it was made, and the two error classes."""
    boto3, botocore, exceptions, config = (ModuleType(name) for name in ("boto3", "botocore", "botocore.exceptions", "botocore.config"))
    made: list[dict[str, Any]] = []

    def client(service_name: str, **arguments: Any) -> object:
        made.append({"service": service_name, **arguments})
        return object()

    boto3.client = client  # type: ignore[attr-defined]
    boto3.made = made  # type: ignore[attr-defined]
    exceptions.BotoCoreError = type("BotoCoreError", (Exception,), {})  # type: ignore[attr-defined]
    exceptions.ClientError = type("ClientError", (Exception,), {})  # type: ignore[attr-defined]
    config.Config = lambda **options: options  # type: ignore[attr-defined]
    botocore.exceptions, botocore.config = exceptions, config  # type: ignore[attr-defined]
    return {"boto3": boto3, "botocore": botocore, "botocore.exceptions": exceptions, "botocore.config": config}


class StoreTest(unittest.TestCase):
    def store_module(self) -> tuple[ModuleType, list[dict[str, Any]]]:
        modules = fake_modules()
        patcher = mock.patch.dict(sys.modules, modules)
        patcher.start()
        self.addCleanup(patcher.stop)
        sys.modules.pop("casefile.s3_store", None)
        self.addCleanup(sys.modules.pop, "casefile.s3_store", None)
        module = importlib.import_module("casefile.s3_store")
        made: list[dict[str, Any]] = modules["boto3"].made
        return module, made

    def test_the_client_is_made_on_the_storage_address_in_path_style_and_never_without_one(self) -> None:
        module, made = self.store_module()
        with mock.patch.dict("os.environ", {"AWS_ENDPOINT_URL_S3": ENDPOINT}, clear=True):
            module.S3ReadStore("example-project", "us-east-1")
        (arguments,) = made
        self.assertEqual(
            {"service": "s3", "region_name": "us-east-1", "endpoint_url": ENDPOINT}, {key: arguments[key] for key in ("service", "region_name", "endpoint_url")}
        )
        self.assertEqual({"addressing_style": "path"}, arguments["config"]["s3"])

    def test_a_missing_cloud_or_metadata_address_is_refused_before_any_client_is_made(self) -> None:
        module, made = self.store_module()
        for value in (None, "", "https://aistor:9000", "http://s3.us-west-2.amazonaws.com:80", "http://169.254.169.254:80", "aistor:9000", "http://aistor"):
            with self.subTest(value=value):
                environment = {} if value is None else {"AWS_ENDPOINT_URL_S3": value}
                with mock.patch.dict("os.environ", environment, clear=True), self.assertRaises(module.StoreError):
                    module.S3ReadStore("example-project", "us-east-1")
        self.assertEqual([], made)

    def test_a_client_that_the_caller_gives_needs_no_address(self) -> None:
        module, made = self.store_module()
        sentinel = object()
        with mock.patch.dict("os.environ", {}, clear=True):
            self.assertIs(sentinel, module.S3ReadStore("example-project", "us-east-1", client=sentinel).client)
        self.assertEqual([], made)


if __name__ == "__main__":
    unittest.main()
