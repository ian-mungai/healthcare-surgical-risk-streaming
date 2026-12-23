"""The record load is wired into the tracked deployment: the Dagster definitions merge its job, the job is declared with the Spark group of its one job, and
takes the heavy and Spark tags from it, and the code location's Compose service carries the settings that the load reads. The service mounts only the five
files that the raw copy reads to reach Airbyte and to know its two endpoints: no copy of the project profile's access key and no Nessie address of Airbyte.

Dagster is not installed in the tools environment, so the Python files are read as source. The load itself runs in the code location image.
"""

from __future__ import annotations

import ast
import re
import unittest
from pathlib import Path
from typing import Any

from orchestration.surgical_risk.concurrency import JOB_GROUPS
from scripts.stack.job_workloads import profile_of_job
from scripts.stack.yaml_text import load_yaml

ROOT = Path(__file__).resolve().parents[2]
DEFINITIONS = ROOT / "orchestration" / "surgical_risk" / "definitions.py"
RECORD_LOAD = ROOT / "orchestration" / "surgical_risk" / "record_load.py"
SERVICE = ROOT / "compose" / "services" / "dagster_code_location.yml"
SECRETS_FOLDER = "${SECRETS_DIR:?render the host settings first}/airbyte_api/"
SECRET_NAMES = {
    "airbyte_api_url": "api_url",
    "airbyte_client_id": "client_id",
    "airbyte_client_secret": "client_secret",
    "airbyte_aistor_endpoint": "aistor_endpoint",
    "airbyte_publisher_endpoint": "publisher_endpoint",
}
ENVIRONMENT_FILES = {
    "AIRBYTE_API_URL_FILE": "airbyte_api_url",
    "AIRBYTE_CLIENT_ID_FILE": "airbyte_client_id",
    "AIRBYTE_CLIENT_SECRET_FILE": "airbyte_client_secret",
    "AIRBYTE_AISTOR_ENDPOINT_FILE": "airbyte_aistor_endpoint",
    "AIRBYTE_PUBLISHER_ENDPOINT_FILE": "airbyte_publisher_endpoint",
}


def mapping(document: object) -> dict[str, Any]:
    if not isinstance(document, dict):
        raise TypeError("expected a mapping")
    return document


class DagsterWiringTest(unittest.TestCase):
    def test_the_definitions_import_the_record_load_module_and_merge_its_definitions(self) -> None:
        text = DEFINITIONS.read_text()
        tree = ast.parse(text)
        imported = {alias.name for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.level == 1 for alias in node.names}
        self.assertIn("record_load", imported)
        self.assertIn("record_load.defs", text.replace(" ", ""))

    def test_the_job_is_declared_with_the_bronze_spark_group_and_takes_its_tags_from_that_declaration(self) -> None:
        """The job starts one Spark container itself, in the one slot, as the table checks job does, so it holds no service group of Airbyte."""
        self.assertEqual(profile_of_job("record_load"), JOB_GROUPS["record_load_job"])
        tree = ast.parse(RECORD_LOAD.read_text())
        jobs = [node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == "record_load_job"]
        self.assertEqual(1, len(jobs))
        decorator = jobs[0].decorator_list[0]
        if not isinstance(decorator, ast.Call):
            self.fail("the job's decorator is not a call")
        keywords = {keyword.arg: ast.unparse(keyword.value) for keyword in decorator.keywords}
        self.assertEqual({"tags": "job_tags('record_load_job')", "executor_def": "in_process_executor"}, keywords)
        self.assertNotIn("GroupResource", RECORD_LOAD.read_text())


class ComposeServiceTest(unittest.TestCase):
    def document(self) -> dict[str, Any]:
        return mapping(load_yaml(SERVICE.read_text()))

    def test_the_code_location_mounts_only_the_raw_copy_s_five_files_as_compose_secrets_from_the_airbyte_api_folder(self) -> None:
        document = self.document()
        service = document["services"]["dagster_code_location"]
        self.assertEqual(set(SECRET_NAMES), {name for name in service["secrets"] if name.startswith("airbyte_")})
        self.assertEqual(set(SECRET_NAMES), {name for name in document["secrets"] if name.startswith("airbyte_")})
        for name, file in SECRET_NAMES.items():
            self.assertEqual({"file": f"{SECRETS_FOLDER}{file}"}, document["secrets"][name], name)

    def test_the_code_location_reads_the_aistor_step_s_current_record_from_the_folder_that_the_step_writes(self) -> None:
        """A folder, not a file, is mounted: a file mount keeps showing the record it held when the container started after the step replaces it."""
        document = mapping(load_yaml(SERVICE.read_text()))
        service = mapping(mapping(document["services"])["dagster_code_location"])
        self.assertEqual("/run/secrets/aistor_state/state", mapping(service["environment"])["AIRBYTE_AISTOR_STATE_FILE"])
        self.assertIn("aistor_state", list(service["secrets"]))
        self.assertEqual("${SECRETS_DIR:?render the host settings first}/aistor_state", mapping(mapping(document["secrets"])["aistor_state"])["file"])
        variables = mapping(load_yaml((ROOT / "ansible" / "group_vars" / "all.yml").read_text()))
        self.assertEqual("{{ compose_stack_secrets_directory }}/aistor_state/state", variables["compose_stack_aistor_container_state_file"])

    def test_each_file_setting_names_the_mount_of_its_secret_and_no_secret_is_a_value_in_the_environment(self) -> None:
        environment = self.document()["services"]["dagster_code_location"]["environment"]
        for setting, secret in ENVIRONMENT_FILES.items():
            self.assertEqual(f"/run/secrets/{secret}", environment[setting], setting)
        for name, value in environment.items():
            if re.search("CLIENT|AWS|SECRET|KEY|TOKEN|PASSWORD", name) and name.startswith(("AIRBYTE_", "RECORD_")):
                self.assertTrue(name.endswith("_FILE") and str(value).startswith("/run/secrets/"), name)

    def test_the_code_location_has_no_static_access_key_and_no_nessie_address_of_airbyte(self) -> None:
        service = self.document()["services"]["dagster_code_location"]
        text = SERVICE.read_text()
        for left in ("airbyte_aws", "AIRBYTE_AWS", "airbyte_nessie", "AIRBYTE_NESSIE", "aws_access_key_id", "aws_secret_access_key", "nessie_url"):
            with self.subTest(left=left):
                self.assertNotIn(left, text)
        self.assertFalse([name for name in service["environment"] if name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")])

    def test_the_bucket_the_region_and_nessie_come_from_settings_that_already_exist(self) -> None:
        service = self.document()["services"]["dagster_code_location"]
        self.assertIn("NESSIE_URI", service["environment"])
        self.assertEqual(
            {"path": "../host.env", "required": False}, service["env_file"][0], "WAREHOUSE_LOCATION and AWS_REGION come from the host settings file"
        )
        for name in ("WAREHOUSE_LOCATION", "AWS_REGION"):
            self.assertNotIn(name, service["environment"], "the load takes them from the existing settings and does not set them again")


if __name__ == "__main__":
    unittest.main()
