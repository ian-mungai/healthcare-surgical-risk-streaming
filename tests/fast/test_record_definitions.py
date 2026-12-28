"""The record tables as data: the three tables, where the two CSV tables are copied to and read from, the load branch and the warehouse that the load writes.

The planted cases change one fact.
"""

from __future__ import annotations

import json
import unittest

from scripts.ingestion import record_definitions as definitions
from scripts.ingestion.record_definitions import CSV_TABLES, TABLES, TRACK_LIST
from scripts.ingestion.selection import pinned_release
from scripts.sample.candidates import RELEASE_FILE
from spark import record_load as job_rules
from spark import table_checks as check_rules

RUN = "run_20261122_ab12cd34"
SHA = "ab" * 32


def pinned_table_keys() -> list[str]:
    return sorted(table["key"] for table in json.loads(RELEASE_FILE.read_text())["tables"])


class TableTest(unittest.TestCase):
    def test_the_csv_tables_are_the_two_tables_of_the_release_pin_and_the_track_list_has_no_key(self) -> None:
        self.assertEqual(pinned_table_keys(), sorted(table.source_key for table in CSV_TABLES))
        self.assertEqual(["clinical_data", "lab_data", "track_list"], [table.name for table in TABLES])
        self.assertIsNone(TRACK_LIST.source_key)

    def test_the_job_writes_the_namespace_and_the_tables_that_the_table_checks_check(self) -> None:
        self.assertEqual(check_rules.NAMESPACE, definitions.NAMESPACE)
        self.assertEqual([spec.name for spec in check_rules.TABLES], [table.name for table in TABLES])
        self.assertEqual(tuple(table.name for table in TABLES), job_rules.TABLE_NAMES)

    def test_the_csv_tables_come_from_the_release_path_of_the_pin(self) -> None:
        for table in CSV_TABLES:
            self.assertTrue(table.source_key and table.source_key.startswith(pinned_release().source_prefix))


class ReadKeyTest(unittest.TestCase):
    def test_the_read_key_holds_the_run_the_verified_hash_and_the_file_name(self) -> None:
        for table in CSV_TABLES:
            self.assertEqual(f"records_input/{RUN}/{SHA}/{table.name}.csv", definitions.read_key(RUN, table, SHA))

    def test_a_value_that_is_not_a_hash_is_refused(self) -> None:
        for sha in ("", "ab", "AB" * 32, "../" + "a" * 61, "g" * 64, "a" * 63 + "/"):
            with self.subTest(sha=sha), self.assertRaises(definitions.DefinitionError):
                definitions.read_key(RUN, CSV_TABLES[0], sha)

    def test_a_run_ID_that_is_not_a_plain_name_is_refused_before_it_reaches_a_key(self) -> None:
        for run in ("", "Run1", "../x", "a/b", "a b", "x" * 65, "run*"):
            with self.subTest(run), self.assertRaises(definitions.DefinitionError):
                definitions.read_key(run, CSV_TABLES[0], SHA)

    def test_two_contents_or_two_runs_never_share_a_read_key(self) -> None:
        keys = {definitions.read_key(run, CSV_TABLES[0], sha) for run in (RUN, "run_other") for sha in ("a" * 64, "b" * 64)}
        self.assertEqual(4, len(keys))


class WarehouseTest(unittest.TestCase):
    def test_control_a_bucket_of_the_project_and_a_plain_warehouse_path_are_accepted(self) -> None:
        for path in ("warehouse", "lake/warehouse"):
            definitions.check_warehouse("example-bucket", path)

    def test_a_warehouse_path_with_a_dot_segment_or_in_a_prefix_of_the_load_is_refused(self) -> None:
        for path in ("a/../b", "..", "a/./b", ".", "landing", "landing/x", "records_input", "records_input/x", "a b", "", "/a"):
            with self.subTest(path), self.assertRaises(definitions.DefinitionError):
                definitions.check_warehouse("example-bucket", path)

    def test_the_publisher_s_bucket_and_a_name_that_is_not_a_bucket_are_refused(self) -> None:
        for bucket in (pinned_release().source_bucket, "Bad_Bucket", "a", ""):
            with self.subTest(bucket), self.assertRaises(definitions.DefinitionError):
                definitions.check_warehouse(bucket, "warehouse")


class BranchTest(unittest.TestCase):
    def test_the_load_branch_is_named_for_the_run(self) -> None:
        self.assertEqual(f"load_{RUN}", definitions.branch_name(RUN))
        with self.assertRaises(definitions.DefinitionError):
            definitions.branch_name("a/b")


if __name__ == "__main__":
    unittest.main()
