"""The settings of a record load: what the code location container must set.

A missing or blank setting stops the load before any call and names the setting, and no message holds a value of a setting or of Nessie's answer.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts.aws_cli import Aws, AwsError, AwsTimeout
from scripts.ingestion import record_run
from scripts.ingestion.record_copy import S3CopyStore
from scripts.ingestion.record_run import SettingsError, main, project_store, settings_from_environment
from tests.fast.ingestion_support import list_text_for, pin_the_synthetic_list
from tests.fast.record_support import RELEASE_FILES, FakeCatalog, FakeRecordJob, landed_records
from tests.fast.test_record_catalog import Client, Server

MARKER = "marker_command_8c3e71_never_in_an_output"


def setUpModule() -> None:
    pin_the_synthetic_list(list_text_for(RELEASE_FILES).encode())


class EnvironmentCase(unittest.TestCase):
    """A container environment, and a folder for what a command writes."""

    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="record_settings_test_")))
        self.environment = {
            "WAREHOUSE_LOCATION": "s3://example-bucket/warehouse",
            "AWS_REGION": "us-west-2",
            "NESSIE_URI": "http://nessie:19120/api/v2",
            "AWS_ENDPOINT_URL_S3": "http://aistor:9000",
        }


class SettingsTest(EnvironmentCase):
    def test_control_the_settings_are_read_with_their_defaults_and_no_secret_file_or_address_of_airbyte_is_needed(self) -> None:
        settings = settings_from_environment(self.environment)
        self.assertEqual(("example-bucket", "us-west-2", "warehouse"), (settings.bucket, settings.region, settings.warehouse_path))
        self.assertEqual("http://nessie:19120/api/v2", settings.nessie_uri)
        self.assertEqual(
            ("default", Path("/opt/dagster/runs/record_loads"), 2400.0), (settings.aws_profile, settings.record_dir, settings.job_deadline_seconds)
        )

    def test_a_missing_or_blank_setting_is_named(self) -> None:
        for name in ("WAREHOUSE_LOCATION", "AWS_REGION", "NESSIE_URI", "AWS_ENDPOINT_URL_S3"):
            for value in (None, "", "  "):
                with self.subTest(name=name, value=value), self.assertRaises(SettingsError) as raised:
                    settings_from_environment({key: item for key, item in self.environment.items() if key != name} | ({} if value is None else {name: value}))
                self.assertIn(name, str(raised.exception))

    def test_the_job_s_deadline_is_a_setting_with_a_positive_number(self) -> None:
        self.assertEqual(45.0, settings_from_environment({**self.environment, "RECORD_JOB_DEADLINE_SECONDS": "45"}).job_deadline_seconds)
        for value in ("0", "-5", "soon", "nan", "inf"):
            with self.subTest(value), self.assertRaises(SettingsError) as raised:
                settings_from_environment({**self.environment, "RECORD_JOB_DEADLINE_SECONDS": value})
            self.assertIn("RECORD_JOB_DEADLINE_SECONDS", str(raised.exception))

    def test_a_catalog_address_that_urlsplit_refuses_is_a_settings_error_that_names_the_variable_and_shows_no_value(self) -> None:
        for text in ("http://[marker_value_x9:19120/api/v2", "http://nes\u2100marker_value_x9:19120/api/v2"):
            with self.subTest(text), self.assertRaises(SettingsError) as raised:
                settings_from_environment({**self.environment, "NESSIE_URI": text})
            self.assertIn("NESSIE_URI", str(raised.exception))
            self.assertNotIn("marker_value_x9", str(raised.exception))
            self.assertIsNone(raised.exception.__cause__)

    def test_the_catalog_address_must_be_a_plain_http_url(self) -> None:
        for text in ("https://elsewhere.example", "nessie:19120", "http://"):
            with self.subTest(text), self.assertRaises(SettingsError) as raised:
                settings_from_environment({**self.environment, "NESSIE_URI": text})
            self.assertIn("NESSIE_URI", str(raised.exception))

    def test_the_bucket_and_the_warehouse_path_come_from_the_warehouse_location_that_the_deploy_already_sets(self) -> None:
        settings = settings_from_environment({**self.environment, "WAREHOUSE_LOCATION": "s3://other-bucket/lake/warehouse"})
        self.assertEqual(("other-bucket", "lake/warehouse"), (settings.bucket, settings.warehouse_path))

    def test_a_warehouse_location_that_is_not_an_s3_location_of_the_project_is_refused(self) -> None:
        for text in (
            "",
            "s3://",
            "s3://example-bucket",
            "s3://example-bucket/",
            "http://example-bucket/warehouse",
            "s3://Example/x",
            "s3://example-bucket/landing/x",
            "s3://example-bucket/records_input",
            "s3://physionet-open/vitaldb",
            "s3://example-bucket/a b",
            "s3://example-bucket/../x",
        ):
            with self.subTest(text):
                with self.assertRaises(SettingsError) as raised:
                    settings_from_environment({**self.environment, "WAREHOUSE_LOCATION": text})
                self.assertIn("WAREHOUSE_LOCATION", str(raised.exception))


class ProjectStoreTest(EnvironmentCase):
    """The bucket of the project as the code location reaches it, for a job that only reads the bucket (the table checks)."""

    def test_the_bucket_comes_from_the_warehouse_location_the_region_from_aws_region_and_the_profile_is_the_workload_profile(self) -> None:
        for name in ("AWS_PROFILE", "S3_BUCKET"):
            self.assertNotIn(name, self.environment)
        store = project_store(self.environment)
        self.assertEqual("example-bucket", store.bucket)
        self.assertEqual(Aws("default", "us-west-2", endpoint="http://aistor:9000"), store.aws)

    def test_the_profile_is_the_one_record_aws_profile_names_when_it_is_set(self) -> None:
        self.assertEqual(Aws("another", "us-west-2", endpoint="http://aistor:9000"), project_store({**self.environment, "RECORD_AWS_PROFILE": "another"}).aws)

    def test_the_copy_store_of_the_load_names_aistor_only_for_the_approved_address_and_aws_s3_otherwise(self) -> None:
        self.assertEqual("aistor", S3CopyStore(Aws("default", "us-east-1", endpoint="http://aistor:9000"), "example-bucket").store_name)
        for endpoint in (None, "http://aistor:9001", "https://s3.example"):
            with self.subTest(endpoint=endpoint):
                self.assertEqual("aws_s3", S3CopyStore(Aws("default", "us-east-1", endpoint=endpoint), "example-bucket").store_name)

    def test_a_missing_region_or_warehouse_location_is_named(self) -> None:
        for name in ("AWS_REGION", "WAREHOUSE_LOCATION"):
            with self.subTest(name=name), self.assertRaises(SettingsError) as raised:
                project_store({key: value for key, value in self.environment.items() if key != name})
            self.assertIn(name, str(raised.exception))


class CommandOutputTest(EnvironmentCase):
    """What the command prints when Nessie fails: a fixed code and an exit status, and no word of what Nessie, a proxy or a caller put in its answer."""

    def aws_recorder(self, *arguments: object, **options: object) -> None:
        self.aws_made.append(options)

    def setUp(self) -> None:
        super().setUp()
        self.aws_made: list[dict[str, object]] = []

    def run_command(self, server: Server) -> tuple[int, str, str]:
        landed, reference = landed_records()
        (self.folder / "reference.json").write_text(reference.to_json())
        errors, output = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(record_run, "S3CopyStore", lambda *arguments: landed.store),
            mock.patch.object(record_run, "Aws", self.aws_recorder),
            mock.patch.object(record_run, "compose_job", lambda deadline: FakeRecordJob(FakeCatalog())),
            mock.patch.object(record_run, "NessieClient", lambda uri: Client(server)),
            mock.patch.dict("os.environ", {"RECORD_LOAD_DIR": str(self.folder / "loads")}),
            contextlib.redirect_stderr(errors),
            contextlib.redirect_stdout(output),
        ):
            code = main(
                ["load", "--run-id", "run_20261122_ab12cd34", "--reference", str(self.folder / "reference.json")],
                {**self.environment, "RECORD_LOAD_DIR": str(self.folder / "loads")},
            )
        return code, output.getvalue(), errors.getvalue()

    def test_the_load_gives_the_job_its_deadline_and_the_manifest_s_bucket(self) -> None:
        landed, reference = landed_records()
        catalog = FakeCatalog()
        job = FakeRecordJob(catalog)
        deadlines: list[float] = []

        def made(deadline: float) -> FakeRecordJob:
            deadlines.append(deadline)
            return job

        settings = settings_from_environment({**self.environment, "RECORD_LOAD_DIR": str(self.folder / "loads"), "RECORD_JOB_DEADLINE_SECONDS": "90"})
        with (
            mock.patch.object(record_run, "S3CopyStore", lambda *arguments: landed.store),
            mock.patch.object(record_run, "Aws", self.aws_recorder),
            mock.patch.object(record_run, "compose_job", made),
            mock.patch.object(record_run, "NessieCatalog", lambda client: catalog),
        ):
            result = record_run.run_load(settings, "run_20261122_ab12cd34", reference)
        self.assertEqual(([90.0], landed.store.bucket), (deadlines, job.plans[0].bucket))
        self.assertEqual("load_run_20261122_ab12cd34", result.branch)
        self.assertEqual(
            [{"endpoint": "http://aistor:9000"}], self.aws_made, "the copy store of a load reaches the AWS command through the approved address only"
        )

    def test_the_retirement_reaches_the_aws_command_through_the_approved_address_only(self) -> None:
        landed, _ = landed_records()
        with (
            mock.patch.object(record_run, "S3CopyStore", lambda *arguments: landed.store),
            mock.patch.object(record_run, "Aws", self.aws_recorder),
            mock.patch.object(record_run, "NessieCatalog", lambda client: FakeCatalog()),
            mock.patch.object(record_run, "NessieClient", lambda uri: None),
            mock.patch.object(record_run, "retire_airbyte_load", lambda **options: None),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            code = main(["retire-airbyte", "--run-id", "run_20261122_ab12cd34"], {**self.environment, "RECORD_LOAD_DIR": str(self.folder / "loads")})
        self.assertEqual((0, [{"endpoint": "http://aistor:9000"}]), (code, self.aws_made))

    def test_a_failed_call_of_the_aws_command_ends_the_command_with_a_fixed_text_and_no_code_of_the_service(self) -> None:
        for error in (AwsError("aws s3api get-object failed: AccessDenied; its full error text is in runs/raw_errors/x.txt"), AwsTimeout("aws s3api", 5.0)):
            with self.subTest(error=type(error).__name__):
                errors = io.StringIO()

                def failed(*, raised: BaseException = error, **_options: object) -> None:
                    raise raised

                with (
                    mock.patch.object(record_run, "S3CopyStore", lambda *arguments: None),
                    mock.patch.object(record_run, "Aws", self.aws_recorder),
                    mock.patch.object(record_run, "NessieCatalog", lambda client: FakeCatalog()),
                    mock.patch.object(record_run, "NessieClient", lambda uri: None),
                    mock.patch.object(record_run, "retire_airbyte_load", failed),
                    contextlib.redirect_stdout(io.StringIO()),
                    contextlib.redirect_stderr(errors),
                ):
                    code = main(["retire-airbyte", "--run-id", "run_20261122_ab12cd34"], {**self.environment, "RECORD_LOAD_DIR": str(self.folder / "loads")})
                self.assertEqual((1, "refused: aws error\n"), (code, errors.getvalue()))

    def failing(self, path: str, status: int = 500) -> Server:
        server = Server()
        server.fail = (path, status)
        server.fail_body = json.dumps({"errorCode": "X", "message": MARKER}).encode()
        return server

    def test_a_failing_history_call_prints_the_fixed_code_and_no_word_of_the_answer(self) -> None:
        for status in (500, 400, 403):
            with self.subTest(status):
                code, output, errors = self.run_command(self.failing("/trees/main/history", status))
                self.assertEqual(1, code)
                self.assertEqual("refused: catalog error\n", errors)
                self.assertNotIn(MARKER, errors + output)

    def test_a_failing_reference_call_of_the_branch_check_prints_the_fixed_code_and_no_word_of_the_answer(self) -> None:
        code, output, errors = self.run_command(self.failing("/trees/load_run_20261122_ab12cd34"))
        self.assertEqual(1, code)
        self.assertEqual("refused: catalog error\n", errors)
        self.assertNotIn(MARKER, errors + output)
        self.assertNotIn("Traceback", errors)


if __name__ == "__main__":
    unittest.main()
