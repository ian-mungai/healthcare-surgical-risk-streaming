"""The snapshot retention runner's planted damage deletes a metadata file only when the run's own write made the snapshot that the file holds.

The runner stays untracked, so each test skips when it is not on this machine. Nothing runs: the job, Trino and the run folders are stand-ins.

Failure modes, listed on Dec 16 2026 before the code (round 3, Sol, card scope): the damaging case takes the metadata path from a run folder's record,
which a later step wrote from a reply, and passes it to the planted deletion script with no proof that the run made the file. A record whose snapshot is
not the one that the run's own write returned, or a path outside the run's warehouse or with a ``..``, sends the deletion all the same.
"""

from __future__ import annotations

import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from tests.fast import run_minimal
from tests.fast.runner_import import import_runner

SNAPSHOT = 4_000_000_000_000_000_001
LOCATION = "file:/warehouse/catalog_proof/numbers_0a1b/metadata/00002-0a1b2c3d.metadata.json"


class DamageNeedsTheRunsOwnWrite(unittest.TestCase):
    def setUp(self) -> None:
        self.module: Any = import_runner("snapshot_retention")

    def damaged(self, snapshot: int = SNAPSHOT, location: str = LOCATION) -> tuple[Any, mock.MagicMock]:
        retention = object.__new__(self.module.Retention)
        retention.record = run_minimal.MinimalRecord("fast test", "snapshot_retention", "none", sources=(Path(__file__),))
        retention.folders = {"a": Path("a"), "b": Path("b")}
        retention.snapshots = {self.module.ROW_COUNTS[0]: SNAPSHOT, self.module.ROW_COUNTS[1]: SNAPSHOT + 1}
        retention.run_a, retention.run_b = "20260101t0000-abcdef", "20260101t0001-abcdef"
        records = {"a": {"tables": [{"metadata_location": location, "snapshot_id": snapshot}]}, "b": {"tables": [{"snapshot_id": SNAPSHOT + 1}]}}
        retention.folder_record = lambda folder: records[str(folder)]
        maintenance = mock.MagicMock(return_value=(1, {}, ("", "")))
        retention.maintenance = maintenance
        retention.trino_refuses = lambda _reference: True
        retention.trino_at = lambda _reference: ([], None, True)
        # A whole listing of the warehouse after the job that lacks the metadata file.
        retention.file_set = lambda: {"/w/other"}
        retention.damaging_case()
        return retention, maintenance

    def test_control_the_metadata_of_the_runs_own_snapshot_in_its_warehouse_is_deleted(self) -> None:
        _retention, maintenance = self.damaged()
        maintenance.assert_called_once()
        self.assertEqual("/" + LOCATION.removeprefix("file:").lstrip("/"), maintenance.call_args.kwargs["path"])

    def test_a_path_without_the_proof_that_the_runs_write_made_it_is_not_deleted_and_the_case_fails(self) -> None:
        for label, snapshot, location in (
            ("a snapshot that the run's write did not return", SNAPSHOT + 7, LOCATION),
            ("a path outside the warehouse", SNAPSHOT, "file:/etc/synthetic.metadata.json"),
            ("a path that climbs out", SNAPSHOT, "file:/warehouse/../etc/synthetic.metadata.json"),
            ("not a metadata file", SNAPSHOT, "file:/warehouse/catalog_proof/numbers_0a1b/data/synthetic.parquet"),
            ("another scheme", SNAPSHOT, "s3://synthetic/warehouse/x.metadata.json"),
        ):
            with self.subTest(label):
                retention, maintenance = self.damaged(snapshot, location)
                maintenance.assert_not_called()
                self.assertTrue(any(not item.passed for item in retention.record.observations))


if __name__ == "__main__":
    unittest.main()
