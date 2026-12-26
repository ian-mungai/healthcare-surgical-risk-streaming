"""The Spark jobs take their memory from the container's limit and their catalog from the warehouse location, and refuse what they cannot run safely.

A heap that adds up to more than the container's limit is killed by the kernel in the middle of a write, and a catalog opened with the wrong file
system or the wrong API version fails late. These checks hold the arithmetic and the refusals. The real runs are in ``tests/e2e/catalog_proof.py``.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from spark.catalog import add_catalog
from spark.settings import OVERHEAD_FLOOR_MIB, SettingsError, catalog_options, driver_memory_mib, read_memory_limit_mib

GOOD = {
    "nessie_uri": "http://nessie:19120/api/v2",
    "warehouse": "s3://example-bucket/warehouse/",
    "ref": "proof_ab12cd34",
    "region": "us-east-1",
    "endpoint": "http://aistor:9000",
}


def refused(**changes: Any) -> str:
    try:
        catalog_options(**{**GOOD, **changes})
    except SettingsError as error:
        return str(error)
    raise AssertionError("the settings accepted a value that they must refuse")


class MemoryTest(unittest.TestCase):
    def test_the_heap_and_its_overhead_always_fit_the_container_limit(self) -> None:
        for limit in range(900, 33000, 37):
            with self.subTest(limit=limit):
                heap = driver_memory_mib(limit)
                overhead = max(OVERHEAD_FLOOR_MIB, -(-heap * 4 // 10))
                self.assertLessEqual(heap + overhead, limit)

    def test_a_bigger_limit_never_gives_a_smaller_heap(self) -> None:
        heaps = [driver_memory_mib(limit) for limit in range(900, 33000, 10)]
        self.assertEqual(sorted(heaps), heaps)

    def test_known_limits_give_the_stated_heap(self) -> None:
        self.assertEqual(2925, driver_memory_mib(4096))
        self.assertEqual(640, driver_memory_mib(1024))
        self.assertEqual(512, driver_memory_mib(896))

    def test_a_limit_too_small_for_any_job_is_refused_with_its_figure(self) -> None:
        with self.assertRaisesRegex(SettingsError, "895 MiB"):
            driver_memory_mib(895)

    def test_the_limit_is_read_from_the_cgroup_file_in_whole_mebibytes(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "memory.max"
            path.write_text(f"{4096 * 1024 * 1024}\n")
            self.assertEqual(4096, read_memory_limit_mib(path))

    def test_a_container_with_no_limit_is_refused_so_a_job_never_runs_unbounded(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            for text in ("max\n", f"{2**63 - 4096}\n", "", "lots\n"):
                path = Path(folder) / "memory.max"
                path.write_text(text)
                with self.subTest(text=text), self.assertRaisesRegex(SettingsError, "memory limit"):
                    read_memory_limit_mib(path)

    def test_a_missing_cgroup_file_is_refused_by_name(self) -> None:
        with self.assertRaisesRegex(SettingsError, "does_not_exist"):
            read_memory_limit_mib(Path("/nonexistent/does_not_exist"))


class FakeSession:
    def __init__(self) -> None:
        self.settings: dict[str, str] = {}
        self.conf = self

    def set(self, key: str, value: str) -> None:
        self.settings[key] = value


class AddedCatalogTest(unittest.TestCase):
    def test_a_catalog_added_beside_the_branch_reads_each_table_from_storage_every_time_and_not_from_the_session_cache(self) -> None:
        session = FakeSession()
        with mock.patch.dict("os.environ", {"NESSIE_URI": "http://nessie:19120/api/v2", "WAREHOUSE_LOCATION": "file:///warehouse/"}, clear=True):
            add_catalog(session, "pin0", "run-a")
        self.assertEqual("run-a", session.settings["spark.sql.catalog.pin0.ref"])
        self.assertEqual("false", session.settings["spark.sql.catalog.pin0.cache-enabled"])
        self.assertFalse([key for key in session.settings if key.startswith("spark.sql.catalog.lake")])


class CatalogTest(unittest.TestCase):
    def test_an_s3_warehouse_opens_the_native_nessie_catalog_on_the_s3_file_io_with_no_credential(self) -> None:
        options = catalog_options(**GOOD)
        prefix = "spark.sql.catalog.lake"
        self.assertEqual("org.apache.iceberg.spark.SparkCatalog", options[prefix])
        self.assertEqual("org.apache.iceberg.nessie.NessieCatalog", options[f"{prefix}.catalog-impl"])
        self.assertEqual("http://nessie:19120/api/v2", options[f"{prefix}.uri"])
        self.assertEqual("2", options[f"{prefix}.client-api-version"])
        self.assertEqual("proof_ab12cd34", options[f"{prefix}.ref"])
        self.assertEqual("s3://example-bucket/warehouse/", options[f"{prefix}.warehouse"])
        self.assertEqual("org.apache.iceberg.aws.s3.S3FileIO", options[f"{prefix}.io-impl"])
        self.assertEqual("us-east-1", options[f"{prefix}.client.region"])
        self.assertEqual("http://aistor:9000", options[f"{prefix}.s3.endpoint"])
        self.assertEqual("true", options[f"{prefix}.s3.path-style-access"])
        self.assertFalse([key for key in options if "access-key" in key or "secret" in key or "token" in key])

    def test_a_file_warehouse_differs_only_in_its_location_and_its_file_io(self) -> None:
        s3 = catalog_options(**GOOD)
        local = catalog_options(**{**GOOD, "warehouse": "file:///warehouse/"})
        differing = sorted(key for key in set(s3) | set(local) if s3.get(key) != local.get(key))
        self.assertEqual(
            [
                "spark.sql.catalog.lake.client.region",
                "spark.sql.catalog.lake.io-impl",
                "spark.sql.catalog.lake.s3.endpoint",
                "spark.sql.catalog.lake.s3.path-style-access",
                "spark.sql.catalog.lake.warehouse",
            ],
            differing,
        )
        self.assertEqual("org.apache.iceberg.hadoop.HadoopFileIO", local["spark.sql.catalog.lake.io-impl"])

    def test_a_second_catalog_of_another_name_on_a_tag_has_every_option_under_its_own_name_and_none_under_lake(self) -> None:
        options = catalog_options(**{**GOOD, "ref": "run-20261122t0925-4f2a9c", "catalog": "pin0"})
        self.assertEqual(catalog_options(**GOOD).keys(), {key.replace("catalog.pin0", "catalog.lake") for key in options})
        self.assertFalse([key for key in options if key.startswith("spark.sql.catalog.lake")])
        self.assertEqual("run-20261122t0925-4f2a9c", options["spark.sql.catalog.pin0.ref"])

    def test_an_address_without_the_version_2_path_is_refused_because_the_client_would_speak_version_1(self) -> None:
        for uri in ("http://nessie:19120", "http://nessie:19120/api/v1", "http://nessie:19120/api/v2/extra", "https://nessie:19120/api/v2", ""):
            with self.subTest(uri=uri):
                self.assertIn("api/v2", refused(nessie_uri=uri))

    def test_an_address_or_a_warehouse_that_urlsplit_refuses_is_a_settings_error_that_shows_no_value(self) -> None:
        marker = "marker_value_x9"
        for name, value in (
            ("nessie_uri", f"http://[{marker}:19120/api/v2"),
            ("nessie_uri", "http://[::1:19120/api/v2"),
            ("nessie_uri", f"http://nes\u2100{marker}:19120/api/v2"),
            ("warehouse", f"s3://[{marker}/warehouse/"),
            ("warehouse", f"s3://buck\u2100{marker}/warehouse/"),
        ):
            with self.subTest(name=name, value=value), self.assertRaises(SettingsError) as caught:
                catalog_options(**{**GOOD, name: value})
            self.assertNotIn(marker, str(caught.exception))
            self.assertNotIn("NFKC", str(caught.exception))
            self.assertIsNone(caught.exception.__cause__)

    def test_a_warehouse_outside_the_two_known_file_systems_is_refused(self) -> None:
        for warehouse in ("gs://bucket/warehouse/", "http://host/warehouse/", "/warehouse/", "s3://", ""):
            with self.subTest(warehouse=warehouse):
                self.assertIn("warehouse", refused(warehouse=warehouse))

    def test_an_empty_reference_is_refused_so_a_job_never_writes_to_the_default_branch_by_accident(self) -> None:
        self.assertIn("reference", refused(ref=""))

    def test_an_s3_warehouse_without_a_region_is_refused_and_a_file_warehouse_needs_none(self) -> None:
        self.assertIn("region", refused(region=""))
        self.assertNotIn("spark.sql.catalog.lake.client.region", catalog_options(**{**GOOD, "warehouse": "file:///warehouse/", "region": ""}))

    def test_an_s3_warehouse_without_the_storage_address_is_refused_and_never_falls_back_to_a_cloud_address(self) -> None:
        with mock.patch.dict("os.environ", {}, clear=True):
            self.assertIn("AWS_ENDPOINT_URL_S3", refused(endpoint=None))
            self.assertIn("AWS_ENDPOINT_URL_S3", refused(endpoint=""))
        self.assertNotIn("spark.sql.catalog.lake.s3.endpoint", catalog_options(**{**GOOD, "warehouse": "file:///warehouse/", "endpoint": ""}))

    def test_the_storage_address_comes_from_the_environment_when_the_caller_gives_none(self) -> None:
        arguments = {key: value for key, value in GOOD.items() if key != "endpoint"}
        with mock.patch.dict("os.environ", {"AWS_ENDPOINT_URL_S3": "http://aistor:9000"}, clear=True):
            self.assertEqual("http://aistor:9000", catalog_options(**arguments)["spark.sql.catalog.lake.s3.endpoint"])

    def test_an_address_that_is_not_a_plain_http_address_of_the_storage_service_is_refused(self) -> None:
        for endpoint in (
            "https://aistor:9000",
            "http://aistor",
            "http://s3.us-west-2.amazonaws.com:80",
            "http://bucket.s3.amazonaws.com:80",
            "http://169.254.169.254:80",
            "http://user@aistor:9000",
            "http://aistor:9000/path",
            "http://aistor:9000?x=1",
            "aistor:9000",
            "http://[aistor:9000",
        ):
            with self.subTest(endpoint=endpoint):
                self.assertIn("AWS_ENDPOINT_URL_S3", refused(endpoint=endpoint))

    def test_a_reference_hash_pins_the_catalog_to_that_commit_and_nothing_else_changes(self) -> None:
        plain = catalog_options(**GOOD)
        pinned = catalog_options(**GOOD, ref_hash="ab" * 32)
        self.assertEqual({"spark.sql.catalog.lake.ref.hash": "ab" * 32}, {key: value for key, value in pinned.items() if plain.get(key) != value})
        self.assertNotIn("spark.sql.catalog.lake.ref.hash", plain)

    def test_a_reference_hash_that_is_not_64_lower_case_hex_digits_is_refused(self) -> None:
        for value in ("abc", "AB" * 32, "ab" * 33, "gg" * 32, " "):
            with self.subTest(value=value), self.assertRaisesRegex(SettingsError, "hash"):
                catalog_options(**GOOD, ref_hash=value)


if __name__ == "__main__":
    unittest.main()
