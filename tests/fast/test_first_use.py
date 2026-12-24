"""The approval of a new environment is single use, belongs to the state folder and never reaches a folder that was used before.

It is made by ``host up --new-state`` (``state_bootstrap.create``), whatever binding the run has, and the first apply that Terraform seals consumes it. A state
folder that holds a state file, a seal, a backup or a recovery file was used, so it is never a new environment, with or without the approval.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import stat
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infra import local_state, state_bootstrap, terraform_wrapper
from scripts.infra.state_bootstrap import RunBinding, state_file

CONFIGURATION = {
    "S3_BUCKET": "example-project",
    "AWS_REGION": "us-west-2",
    "AWS_PROFILE": "profile_name",
    "AWS_ACCOUNT_ID": "account_id",
    "ENVIRONMENT": "dev",
    "PROJECT_NAME": "project",
}


class FirstUseTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(mock.patch.dict(os.environ, {"HOME": str(self.root / "home")}))
        (self.root / "home").mkdir()
        (self.root / "runs").mkdir()
        self.enterContext(mock.patch.object(state_bootstrap, "ROOT", self.root))
        self.enterContext(mock.patch.object(state_bootstrap, "RUNS", self.root / "runs"))
        # The binding's write names the real runs folder as its default state folder, fixed when the class was defined.
        self.enterContext(mock.patch.object(RunBinding.write, "__kwdefaults__", {"state_root": self.root / "runs"}))
        self.folder = local_state.state_folder("dev")
        self.binding_file = self.root / "runs" / "run_binding.json"
        self.fresh = RunBinding(
            "20260101t0000-abcdef",
            "c0ffee",
            "environment",
            "us-west-2",
            "example-project",
            "default",
            [str(state_file("dev"))],
            "planned",
            bucket_creation="created",
            **self.first_use_field(),
        )
        self.fresh.write(self.binding_file, state_root=self.root / "runs")

    @staticmethod
    def first_use_field() -> dict[str, Any]:
        """The binding of a first run, in the form of the code that wrote it: a release that kept the flag in the binding marks it, this one has no field."""
        return {"new_state": True} if "new_state" in RunBinding.__dataclass_fields__ else {}

    def create(self, *, new_state: bool = False) -> tuple[int, str]:
        error = io.StringIO()
        with (
            contextlib.redirect_stderr(error),
            contextlib.redirect_stdout(io.StringIO()),
            mock.patch.object(state_bootstrap, "new_binding", side_effect=lambda *_: self.fresh),
            mock.patch.object(state_bootstrap, "bucket_exists", return_value=True),
            mock.patch.object(state_bootstrap, "owned", return_value=True),
            mock.patch.object(state_bootstrap, "read_settings", return_value={}),
            mock.patch.object(state_bootstrap, "problems", return_value={}),
        ):
            code = state_bootstrap.create(mock.Mock(), CONFIGURATION, self.binding_file, new_state=new_state)
        return code, error.getvalue()

    def verified_binding(self) -> RunBinding:
        return RunBinding(**json.loads(self.binding_file.read_text()))

    def seal_a_first_state(self, resources: int = 0) -> None:
        local_state.ensure_folder(self.folder)
        held: list[dict[str, Any]] = [
            {"mode": "managed", "type": "aws_iam_role", "name": f"role_{number}", "instances": [{"attributes": {"id": f"example_{number}"}}]}
            for number in range(resources)
        ]
        (self.folder / local_state.STATE_NAME).write_text(json.dumps({"version": 4, "serial": 1, "lineage": "line", "resources": held}))
        local_state.seal(self.folder)
        local_state.back_up(self.folder)

    def test_a_plain_host_up_accepts_a_valid_sealed_state_after_the_first_use_was_approved_and_applied(self) -> None:
        self.assertEqual((0, ""), self.create(new_state=True))
        self.seal_a_first_state()
        terraform_wrapper.seal_applied_state(self.verified_binding())
        self.assertEqual((0, ""), self.create())
        with terraform_wrapper.state_session(self.verified_binding(), "state read"):
            pass

    def test_the_approval_is_consumed_by_the_first_sealed_apply(self) -> None:
        self.assertEqual((0, ""), self.create(new_state=True))
        self.seal_a_first_state()
        terraform_wrapper.seal_applied_state(self.verified_binding())
        (self.folder / local_state.STATE_NAME).unlink()
        (self.folder / local_state.SEAL_NAME).unlink()
        shutil_backups = self.folder / local_state.BACKUP_FOLDER
        for item in shutil_backups.iterdir():
            item.unlink()
        with self.assertRaisesRegex(local_state.LocalStateError, "no state file and no seal"), terraform_wrapper.state_session(self.verified_binding(), "x"):
            pass

    def test_a_new_state_flag_reaches_a_binding_that_an_earlier_normal_run_wrote(self) -> None:
        self.binding_file.write_text(json.dumps({key: value for key, value in asdict(self.fresh).items() if key != "new_state"}))
        self.assertEqual((0, ""), self.create())
        with self.assertRaisesRegex(local_state.LocalStateError, "no state file and no seal"), terraform_wrapper.state_session(self.verified_binding(), "x"):
            pass
        self.assertEqual((0, ""), self.create(new_state=True))
        with terraform_wrapper.state_session(self.verified_binding(), "x"):
            pass
        self.assertEqual(0o600, stat.S_IMODE((self.folder / "new_state.approved").stat().st_mode))

    def test_backups_alone_prove_prior_use_and_the_binding_never_reaches_terraform_as_a_new_environment(self) -> None:
        self.assertEqual((0, ""), self.create())
        self.seal_a_first_state()
        (self.folder / local_state.STATE_NAME).unlink()
        (self.folder / local_state.SEAL_NAME).unlink()
        code, error = self.create(new_state=True)
        self.assertEqual(1, code)
        self.assertIn("already exists", error)
        (self.folder / "new_state.approved").write_text("approved")
        with self.assertRaisesRegex(local_state.LocalStateError, "backups"), terraform_wrapper.state_session(self.verified_binding(), "x"):
            pass

    def test_an_approval_over_a_state_file_or_a_seal_or_a_recovery_file_is_refused(self) -> None:
        self.assertEqual((0, ""), self.create())
        for label in ("a state file", "a recovery file"):
            with self.subTest(label):
                local_state.ensure_folder(self.folder)
                if label == "a state file":
                    (self.folder / local_state.STATE_NAME).write_text("{}")
                else:
                    (self.folder / local_state.RECOVERY_FOLDER).mkdir(mode=0o700)
                    (self.folder / local_state.RECOVERY_FOLDER / "errored.x.tfstate").write_text("{}")
                code, error = self.create(new_state=True)
                self.assertEqual(1, code)
                self.assertIn("already exists", error)
                for item in self.folder.rglob("*"):
                    if item.is_file():
                        item.unlink()

    def old_binding(self, **changes: object) -> dict[str, object]:
        """The binding of the release that kept Terraform's state in the bucket: two state keys and the S3 backend, with the run's own ownership records."""
        old = asdict(self.fresh) | {"backend": "s3", "state_keys": ["state/dev/terraform.tfstate", "state/dev/terraform.tfstate.tflock"], "status": "verified"}
        old.pop("new_state", None)
        return old | changes

    def migrate(self) -> tuple[int, str]:
        error = io.StringIO()
        with contextlib.redirect_stderr(error), contextlib.redirect_stdout(io.StringIO()):
            code = state_bootstrap.migrate_binding(self.binding_file, CONFIGURATION)
        return code, error.getvalue()

    def test_the_binding_of_the_s3_release_is_moved_to_the_local_state_with_its_run_identity_and_ownership_records(self) -> None:
        old = self.old_binding(bucket_creation="created", bucket_mode="permanent")
        self.binding_file.write_text(json.dumps(old))
        self.seal_a_first_state()
        self.assertEqual((0, ""), self.migrate())
        moved = json.loads(self.binding_file.read_text())
        self.assertEqual("environment", moved["backend"])
        self.assertEqual([str(state_file("dev"))], moved["state_keys"])
        for name in ("run_id", "commit", "region", "bucket", "workspace", "status", "provision_host", "bucket_creation", "bucket_mode"):
            self.assertEqual(old[name], moved[name], name)
        self.assertEqual((0, ""), self.create())

    def test_the_migration_of_a_binding_is_refused_until_the_local_state_is_sealed_and_for_a_binding_that_is_not_the_s3_one(self) -> None:
        self.binding_file.write_text(json.dumps(self.old_binding()))
        code, error = self.migrate()
        self.assertEqual(1, code)
        self.assertIn("no state file and no seal", error)
        self.assertEqual("s3", json.loads(self.binding_file.read_text())["backend"])
        self.seal_a_first_state()
        self.binding_file.write_text(json.dumps(asdict(self.fresh)))
        code, error = self.migrate()
        self.assertEqual(1, code)
        self.assertIn("is not bound to the S3 backend", error)

    def test_the_migration_is_refused_while_the_state_holds_resources_and_the_run_has_no_creation_record(self) -> None:
        self.binding_file.write_text(json.dumps(self.old_binding()))
        self.seal_a_first_state(resources=2)
        expected = (
            "the state holds resources and the run's creation record created.json is not in this checkout, so nothing would count as created by the run: copy "
            "the run's files from the checkout that made it, as step 5 of the README's state migration lists them; a run that never applied has none, so bind "
            "the run again\n"
        )
        self.assertEqual((1, expected), self.migrate())
        self.assertEqual("s3", json.loads(self.binding_file.read_text())["backend"])
        record = self.root / "runs" / self.fresh.run_id / "created.json"
        record.parent.mkdir()
        record.write_text("[]")
        self.assertEqual((0, ""), self.migrate())
        self.assertEqual("environment", json.loads(self.binding_file.read_text())["backend"])

    def older_record(self, content: str) -> None:
        """The creation record of the S3 release, which lay in the run's folder and named no run."""
        record = self.root / "runs" / self.fresh.run_id / "created.json"
        record.parent.mkdir(exist_ok=True)
        record.write_text(content)

    def test_the_migration_brings_the_entries_of_the_older_record_that_the_state_holds_into_the_record_beside_the_state(self) -> None:
        self.binding_file.write_text(json.dumps(self.old_binding()))
        self.seal_a_first_state(resources=2)
        entries = [
            {"address": "aws_iam_role.role_0", "type": "aws_iam_role", "service_id": "example_0"},
            {"address": "aws_iam_role.role_0 root volume", "type": "aws_ebs_volume", "service_id": "vol-0aaa"},
            {"address": "aws_iam_role.role_1", "type": "aws_iam_role", "service_id": "another_name"},
        ]
        self.older_record(json.dumps(entries))
        self.assertEqual((0, ""), self.migrate())
        record = self.folder / "creation_record.json"
        self.assertEqual({"created": [entries[0] | {"run_id": self.fresh.run_id}], "intent": None}, json.loads(record.read_text()))
        self.assertEqual(0o600, stat.S_IMODE(record.stat().st_mode))
        self.assertEqual("environment", json.loads(self.binding_file.read_text())["backend"])

    def test_an_older_record_or_a_record_of_another_form_stops_the_migration_and_nothing_is_written(self) -> None:
        self.seal_a_first_state(resources=1)
        expected = (
            "the run's older creation record created.json or the creation record beside the state is not strict UTF-8 JSON of its expected form, so the "
            "binding was not moved: restore the file from your own backup\n"
        )
        entry = {"address": "aws_iam_role.role_0", "type": "aws_iam_role", "service_id": "example_0"}
        for older, beside in (("{}", None), ("not json", None), (json.dumps([entry | {"type": 7}]), None), (json.dumps([["a"]]), None), ("[]", "[]")):
            with self.subTest(older=older, beside=beside):
                self.binding_file.write_text(json.dumps(self.old_binding()))
                self.older_record(older)
                if beside is not None:
                    (self.folder / "creation_record.json").write_text(beside)
                self.assertEqual((1, expected), self.migrate())
                self.assertEqual("s3", json.loads(self.binding_file.read_text())["backend"])
                self.assertEqual(beside is not None, (self.folder / "creation_record.json").exists())

    def test_the_migration_is_refused_when_the_folder_holds_only_the_first_use_approval(self) -> None:
        self.binding_file.write_text(json.dumps(self.old_binding()))
        self.folder.mkdir(parents=True, exist_ok=True)
        (self.folder / local_state.NEW_STATE_MARKER).write_text("")
        code, error = self.migrate()
        self.assertEqual(1, code)
        self.assertNotEqual("", error)
        self.assertEqual("s3", json.loads(self.binding_file.read_text())["backend"])

    def test_a_seal_that_cannot_be_read_ends_the_migration_command_with_one_line_and_exit_1(self) -> None:
        self.binding_file.write_text(json.dumps(self.old_binding()))
        self.folder.mkdir(parents=True, exist_ok=True)
        (self.folder / local_state.SEAL_NAME).write_text("{not json")
        error = io.StringIO()
        with (
            mock.patch("sys.argv", ["state_bootstrap", "migrate-binding", "--binding", str(self.binding_file)]),
            mock.patch.object(state_bootstrap, "load_configuration", return_value=CONFIGURATION),
            mock.patch.object(state_bootstrap, "Aws"),
            contextlib.redirect_stderr(error),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            code = state_bootstrap.main()
        self.assertEqual(1, code)
        self.assertEqual(1, len(error.getvalue().splitlines()), error.getvalue())
        self.assertEqual("s3", json.loads(self.binding_file.read_text())["backend"])

    def test_the_s3_binding_is_still_refused_by_create_so_only_the_migration_changes_it(self) -> None:
        self.binding_file.write_text(json.dumps(self.old_binding()))
        code, error = self.create()
        self.assertEqual(1, code)
        self.assertEqual("the run is bound to another backend than environment\n", error)

    def test_the_binding_file_holds_no_first_use_flag(self) -> None:
        self.assertEqual((0, ""), self.create(new_state=True))
        self.assertNotIn("new_state", asdict(self.verified_binding()))


if __name__ == "__main__":
    unittest.main()
