"""The storage root keeps its state in a file of its own run. A state that Terraform could not save is kept, never deleted by the copy refresh."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts.infra import local_state, storage, terraform_wrapper
from scripts.infra.state_bootstrap import RunBinding


class StorageErroredStateTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(mock.patch.object(storage, "ROOT", self.root))
        self.enterContext(mock.patch.object(terraform_wrapper, "ROOT", self.root))
        self.enterContext(mock.patch.object(storage, "require_provider_hashes"))
        source = self.root / "infra" / "storage"
        source.mkdir(parents=True)
        for name in ("main.tf", ".terraform.lock.hcl"):
            (source / name).write_text(f"# {name}\n")
        self.run_binding = RunBinding("20260101t0000-abcdef", "c0ffee", "local", "us-west-2", "example-project", "default", ["unused"], "verified")
        self.work = storage.configuration_folder(self.run_binding)

    def test_an_errored_file_in_the_copy_is_kept_in_the_recovery_folder_of_the_state_file_and_the_command_refuses(self) -> None:
        self.work.mkdir(parents=True)
        (self.work / "errored.tfstate").write_text("newer state")
        with self.assertRaises(storage.StorageError) as caught:
            storage.prepare_configuration(self.run_binding)
        self.assertTrue(str(caught.exception).endswith("its recovery advice is in the run's raw folder as storage_errored_state.txt"))
        advice = (self.root / "runs" / self.run_binding.run_id / "raw" / "storage_errored_state.txt").read_text()
        self.assertNotIn("state-adopt", advice)
        self.assertIn(f"runs/{self.run_binding.run_id}/storage/terraform.tfstate", advice)
        recovery = storage.state_file(self.run_binding).parent / local_state.RECOVERY_FOLDER
        self.assertEqual(["newer state"], [item.read_text() for item in recovery.glob("errored.*")])
        self.assertFalse((self.work / "errored.tfstate").exists())

    def test_the_command_keeps_refusing_while_the_kept_file_is_there_and_deletes_nothing(self) -> None:
        self.work.mkdir(parents=True)
        (self.work / "errored.tfstate").write_text("newer state")
        for _ in range(2):
            with self.assertRaises(storage.StorageError):
                storage.prepare_configuration(self.run_binding)
        recovery = storage.state_file(self.run_binding).parent / local_state.RECOVERY_FOLDER
        self.assertEqual(1, len(list(recovery.glob("errored.*"))))

    def test_an_apply_that_fails_moves_the_errored_file_to_the_recovery_folder_at_once(self) -> None:
        plans = storage.plans_folder(self.run_binding)
        plans.mkdir(parents=True)
        (plans / "apply.tfplan").write_bytes(b"plan")
        (plans / "apply_binding.json").write_text("{}")
        self.work.mkdir(parents=True)

        def failed_apply(*_args: object) -> str:
            (self.work / "errored.tfstate").write_text("newer state")
            raise storage.StorageError("the apply failed")

        with (
            mock.patch.object(storage, "binding_problems", return_value=[]),
            mock.patch.object(storage, "initialise"),
            mock.patch.object(storage, "terraform", failed_apply),
            self.assertRaises(storage.StorageError),
        ):
            storage.apply_plan(self.run_binding, "code", {}, "address", mock.Mock())
        recovery = storage.state_file(self.run_binding).parent / local_state.RECOVERY_FOLDER
        self.assertEqual(["newer state"], [item.read_text() for item in recovery.glob("errored.*")])
        self.assertFalse((self.work / "errored.tfstate").exists())

    def test_a_copy_without_an_errored_file_is_prepared_as_before(self) -> None:
        folder = storage.prepare_configuration(self.run_binding)
        self.assertEqual({"main.tf", ".terraform.lock.hcl"}, {item.name for item in folder.iterdir()})


if __name__ == "__main__":
    unittest.main()
