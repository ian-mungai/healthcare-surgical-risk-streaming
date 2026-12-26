"""The wrapper keeps Terraform's state in the environment's local state folder, with the seal, the lock and the backups of ``scripts.infra.local_state``.

Each case runs the real ``save_plan``, ``apply_plan`` and ``state_json`` against a stand-in ``terraform`` program that only does what a local backend does:
``init`` records the backend path it was given, ``plan`` writes a plan file, ``show`` prints the state or a plan that names each resource of the state, and
``apply`` writes the next state file.
The stand-in also records every call, and whether the project lock was held at that moment. It substitutes for Terraform, so these cases prove the wrapper's
own rules and never what real Terraform does with a state file.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import stat
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import process
from scripts.infra import local_state, state_bootstrap, terraform_wrapper
from scripts.infra.local_state import LocalStateError
from scripts.infra.state_bootstrap import RunBinding
from scripts.infra.terraform_wrapper import WrapperError, apply_plan, save_plan, state_json
from tests.fast.test_terraform_wrapper import WHOLE_PLAN

STANDIN = """#!PYTHON_PATH
import fcntl, json, os, sys, time
from pathlib import Path

home = Path(os.environ["STANDIN_DIR"])
arguments = [item for item in sys.argv[1:] if not item.startswith("-chdir=")]
folder = Path(next(item for item in sys.argv[1:] if item.startswith("-chdir="))[7:])
setup = json.loads((home / "setup.json").read_text())
lock = Path(setup["lock"])
held = False
if lock.exists():
    descriptor = os.open(lock, os.O_RDWR)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        held = True
    finally:
        os.close(descriptor)
with (home / "calls.jsonl").open("a") as log:
    log.write(json.dumps({"arguments": arguments, "lock_held": held}) + "\\n")
command = arguments[0]
state_path = None
record = folder / ".terraform" / "terraform.tfstate"
if record.exists():
    state_path = Path(json.loads(record.read_text())["backend"]["config"]["path"])
if command == "init":
    path = next(item[len("-backend-config=path="):] for item in arguments if item.startswith("-backend-config=path="))
    record.parent.mkdir(exist_ok=True)
    record.write_text(json.dumps({"backend": {"type": "local", "config": {"path": path}}}))
elif command == "workspace":
    print("default")
elif command == "plan":
    Path(next(item for item in arguments if item.startswith("-out="))[5:]).write_bytes(b"plan")
elif command == "show" and "-json" in arguments and len(arguments) == 3:
    held = json.loads(state_path.read_text())["resources"] if state_path and state_path.exists() else []
    kept = [{"address": f"{item['type']}.{item['name']}", "mode": item["mode"], "type": item["type"]} for item in held]
    changes = [named | {"change": {"actions": ["no-op"], "before": item["instances"][0]["attributes"]}} for named, item in zip(kept, held)]
    plan = json.loads((home / "plan.json").read_text())
    print(json.dumps(plan | {"resource_changes": changes, "planned_values": {"root_module": {"resources": kept}}}))
elif command == "show" and "-json" in arguments:
    held = json.loads(state_path.read_text()) if state_path and state_path.exists() else {"resources": []}
    shown = [{"address": f"{item['type']}.{item['name']}", "mode": item["mode"], "type": item["type"], "values": item["instances"][0]["attributes"]}
             for item in held["resources"]]
    print(json.dumps({"format_version": "1.0"} | ({"values": {"root_module": {"resources": shown}}} if shown else {})))
elif command == "show":
    print("plan text")
elif command == "apply" and setup.get("errored") == "after_a_partial_write":
    state_path.write_text(json.dumps({"version": 4, "serial": 5, "lineage": setup["lineage"], "resources": []}))
    (folder / "errored.tfstate").write_text(json.dumps({"version": 4, "serial": 99, "lineage": setup["lineage"], "resources": []}))
    sys.exit(1)
elif command == "apply" and setup.get("errored"):
    (folder / "errored.tfstate").write_text(json.dumps({"version": 4, "serial": 99, "lineage": setup["lineage"], "resources": []}))
    print("could not save the state", file=sys.stderr)
    sys.exit(1)
elif command == "apply":
    time.sleep(setup.get("slow_apply", 0))
    serial = json.loads(state_path.read_text())["serial"] + 1 if state_path.exists() else 1
    resources = [{"mode": "managed", "type": "aws_instance", "name": "host", "instances": [{"attributes": {"id": "i-0aaa"}}]}]
    state_path.write_text(json.dumps({"version": 4, "serial": serial, "lineage": setup["lineage"], "resources": resources}))
    if setup.get("fail_apply"):
        print("apply failed", file=sys.stderr)
        sys.exit(1)
    print("Apply complete! Resources: 1 added, 0 changed, 0 destroyed.")
"""
LIMITS = """\
host_reserve_mib: 4096
services:
  postgres:
    runtime: compose
    group: supporting
    memory_limit_mib: 1024
  nessie:
    runtime: compose
    group: supporting
    memory_limit_mib: 2048
  spark_bronze:
    runtime: compose
    group: batch_bronze
    memory_limit_mib: 4096
  spark_silver:
    runtime: compose
    group: batch_silver
    memory_limit_mib: 4096
  spark_gold:
    runtime: compose
    group: batch_gold
    memory_limit_mib: 4096
  spark_maintenance:
    runtime: compose
    group: batch_maintenance
    memory_limit_mib: 4096
  spark_records:
    runtime: compose
    group: batch_records
    memory_limit_mib: 4096
"""
HEAVY_INPUTS = {"host_reserve_mib": 4096, "always_on_limits_mib": 3072, "spark_limit_mib": 4096}


CONFIGURATION = {
    "AWS_PROFILE": "example_project_dev",
    "AWS_REGION": "us-west-2",
    "ENVIRONMENT": "dev",
    "S3_BUCKET": "example-project",
    "PROJECT_NAME": "example",
    "TAILSCALE_CLIENT_ID": "example-id",
    "TAILSCALE_AUDIENCE": "example-audience",
}
# One resource as Terraform's state file holds it.
HELD = {"mode": "managed", "type": "aws_instance", "name": "host", "instances": [{"attributes": {"id": "i-0aaa"}}]}
LINEAGE = "11111111-2222-3333-4444-555555555555"


class StateWrapperCase(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.home = self.root / "home"
        self.home.mkdir()
        self.enterContext(mock.patch.dict(os.environ, {"HOME": str(self.home), "STANDIN_DIR": str(self.root / "standin")}))
        self.enterContext(mock.patch.object(terraform_wrapper, "ROOT", self.root))
        self.enterContext(mock.patch.object(state_bootstrap, "ROOT", self.root))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        (self.root / "standin").mkdir()
        (self.root / "compose").mkdir()
        (self.root / "compose" / "limits.yml").write_text(LIMITS)
        for folder in ("modules", "environments"):
            (self.root / "infra" / folder).mkdir(parents=True)
        (self.root / "infra" / ".terraform.lock.hcl").write_text("")
        (self.root / "infra" / "ubuntu_build.json").write_text("{}")
        (self.root / "infra" / "environments" / "dev.tfvars").write_text("")
        program = self.root / ".tools" / "bin" / "terraform"
        program.parent.mkdir(parents=True)
        program.write_text(STANDIN.replace("PYTHON_PATH", sys.executable))
        program.chmod(0o700)
        self.folder = local_state.state_folder("dev")
        self.state = self.folder / local_state.STATE_NAME
        self.setup_standin()
        variables = {name: {"value": value} for name, value in HEAVY_INPUTS.items()} | {"aws_region": {"value": "us-west-2"}}
        plan = WHOLE_PLAN | {"variables": variables}
        (self.root / "standin" / "plan.json").write_text(json.dumps(plan))

    def setup_standin(self, **changes: object) -> None:
        setup = {"lock": str(self.folder / local_state.LOCK_NAME), "lineage": LINEAGE} | changes
        (self.root / "standin" / "setup.json").write_text(json.dumps(setup))

    def run_binding(self) -> RunBinding:
        return RunBinding(
            "20260101t0000-abcdef",
            "c0ffee",
            "environment",
            "us-west-2",
            "example-project",
            "default",
            [str(self.state)],
            "verified",
        )

    def calls(self) -> list[dict[str, object]]:
        log = self.root / "standin" / "calls.jsonl"
        return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []

    def commands(self) -> list[object]:
        arguments = [call["arguments"] for call in self.calls()]
        return [item[0] for item in arguments if isinstance(item, list)]

    def plan_and_apply(self, run: RunBinding) -> None:
        save_plan(run, CONFIGURATION, "apply")
        code = json.loads((self.root / "runs" / run.run_id / "plans" / "apply_binding.json").read_text())["plan_sha256"][:12]
        apply_plan(run, code, CONFIGURATION)

    def sealed_state(self, serial: int = 4, lineage: str = LINEAGE) -> None:
        self.folder.mkdir(parents=True, exist_ok=True)
        self.folder.chmod(0o700)
        self.state.write_text(json.dumps({"version": 4, "serial": serial, "lineage": lineage, "resources": [HELD]}))
        local_state.seal(self.folder)


class InitTest(StateWrapperCase):
    def test_terraform_is_initialised_on_the_environments_state_file_and_given_no_bucket_or_profile_argument(self) -> None:
        self.sealed_state()
        state_json(self.run_binding(), CONFIGURATION)
        init = next(call["arguments"] for call in self.calls() if call["arguments"][0] == "init")  # type: ignore[index]
        self.assertEqual(["init", "-input=false", "-reconfigure", f"-backend-config=path={self.state}"], init)

    def test_the_infra_root_names_the_local_backend_and_no_other(self) -> None:
        text = (Path(__file__).resolve().parents[2] / "infra" / "versions.tf").read_text()
        self.assertIn('backend "local" {}', text)
        self.assertNotIn('backend "s3"', text)

    def test_an_initialised_backend_at_another_path_is_refused(self) -> None:
        self.sealed_state()
        other = self.root / "elsewhere" / local_state.STATE_NAME
        with (
            mock.patch.object(terraform_wrapper, "backend_arguments", return_value=[f"-backend-config=path={other}"]),
            self.assertRaisesRegex(
                WrapperError, "^refused before any plan or change: Terraform's backend or workspace is not this run's binding; .* terraform_location.txt$"
            ),
        ):
            state_json(self.run_binding(), CONFIGURATION)
        kept = (self.root / "runs" / self.run_binding().run_id / "raw" / "terraform_location.txt").read_text()
        self.assertIn("backend path differs from this run's binding", kept)


class RefusalTest(StateWrapperCase):
    def refused_before_terraform(self, run: RunBinding, pattern: str) -> None:
        for call in (lambda: state_json(run, CONFIGURATION), lambda: save_plan(run, CONFIGURATION, "apply"), lambda: apply_plan(run, "0" * 12, CONFIGURATION)):
            with self.assertRaisesRegex(LocalStateError, pattern):
                call()
        self.assertEqual([], self.calls())

    def test_no_state_and_no_seal_refuses_every_command_before_terraform_starts(self) -> None:
        self.refused_before_terraform(self.run_binding(), "no state file and no seal")

    def test_a_missing_state_file_with_a_seal_refuses_before_terraform_starts(self) -> None:
        self.sealed_state()
        self.state.unlink()
        self.refused_before_terraform(self.run_binding(), "state file is missing")

    def test_a_stale_older_state_file_refuses_before_terraform_starts(self) -> None:
        self.sealed_state(serial=9)
        self.sealed_state_file_with(serial=7)
        self.refused_before_terraform(self.run_binding(), "older than the sealed state")

    def test_a_state_file_of_another_lineage_refuses_before_terraform_starts(self) -> None:
        self.sealed_state()
        self.sealed_state_file_with(serial=9, lineage="99999999-2222-3333-4444-555555555555")
        self.refused_before_terraform(self.run_binding(), "another lineage")

    def sealed_state_file_with(self, serial: int, lineage: str = LINEAGE) -> None:
        self.state.write_text(json.dumps({"version": 4, "serial": serial, "lineage": lineage, "resources": [HELD]}))

    def test_an_approved_first_use_is_accepted_once_and_the_first_sealed_apply_consumes_it(self) -> None:
        run = self.run_binding()
        local_state.approve_new_state(self.folder)
        save_plan(run, CONFIGURATION, "apply")
        self.assertIn("plan", self.commands())
        self.plan_and_apply(run)
        self.assertTrue((self.folder / local_state.SEAL_NAME).is_file())
        self.assertFalse((self.folder / local_state.NEW_STATE_MARKER).exists())
        self.state.unlink()
        with self.assertRaisesRegex(LocalStateError, "state file is missing"):
            state_json(run, CONFIGURATION)

    def test_an_old_binding_for_the_s3_backend_is_refused_with_a_fixed_message(self) -> None:
        old = RunBinding("20260101t0000-abcdef", "c0ffee", "s3", "us-west-2", "example-project", "default", ["a", "b"], "verified")
        for call in (lambda: state_json(old, CONFIGURATION), lambda: save_plan(old, CONFIGURATION, "apply")):
            with self.assertRaisesRegex(WrapperError, "bound to the S3 backend, which this project no longer uses"):
                call()
        self.assertEqual([], self.calls())


class ApplyTest(StateWrapperCase):
    def test_an_apply_seals_the_state_it_left_and_keeps_one_private_backup(self) -> None:
        self.sealed_state(serial=4)
        self.plan_and_apply(self.run_binding())
        self.assertIsNone(local_state.state_problem(self.folder))
        self.assertEqual(5, local_state.identity(self.state).serial)
        backups = sorted((self.folder / local_state.BACKUP_FOLDER).iterdir())
        self.assertEqual(1, len(backups))
        self.assertEqual(0o600, stat.S_IMODE(backups[0].stat().st_mode))
        self.assertEqual(self.state.read_bytes(), backups[0].read_bytes())

    def test_the_state_file_an_apply_left_is_private_to_its_owner(self) -> None:
        self.sealed_state(serial=4)
        self.plan_and_apply(self.run_binding())
        self.assertEqual(0o600, stat.S_IMODE(self.state.stat().st_mode))

    def test_a_failed_apply_still_seals_and_backs_up_the_state_terraform_wrote(self) -> None:
        self.sealed_state(serial=4)
        self.setup_standin(fail_apply=True)
        with self.assertRaises(WrapperError):
            self.plan_and_apply(self.run_binding())
        self.assertEqual(5, local_state.identity(self.state).serial)
        self.assertIsNone(local_state.state_problem(self.folder))
        self.assertEqual(1, len(list((self.folder / local_state.BACKUP_FOLDER).iterdir())))

    def test_a_plan_alone_changes_neither_the_seal_nor_the_backups(self) -> None:
        self.sealed_state(serial=4)
        before = (self.folder / local_state.SEAL_NAME).read_bytes()
        save_plan(self.run_binding(), CONFIGURATION, "apply")
        self.assertEqual(before, (self.folder / local_state.SEAL_NAME).read_bytes())
        self.assertFalse((self.folder / local_state.BACKUP_FOLDER).exists())

    def test_a_plan_saved_before_the_state_moved_is_refused_before_any_apply(self) -> None:
        self.sealed_state(serial=4)
        run = self.run_binding()
        save_plan(run, CONFIGURATION, "apply")
        code = json.loads((self.root / "runs" / run.run_id / "plans" / "apply_binding.json").read_text())["plan_sha256"][:12]
        self.sealed_state(serial=5)
        with self.assertRaisesRegex(WrapperError, "state changed after this plan was saved"):
            apply_plan(run, code, CONFIGURATION)
        self.assertNotIn("apply", self.commands())

    def test_a_second_apply_of_the_same_plan_is_refused_because_the_state_moved(self) -> None:
        self.sealed_state(serial=4)
        run = self.run_binding()
        save_plan(run, CONFIGURATION, "apply")
        code = json.loads((self.root / "runs" / run.run_id / "plans" / "apply_binding.json").read_text())["plan_sha256"][:12]
        apply_plan(run, code, CONFIGURATION)
        with self.assertRaisesRegex(WrapperError, "state changed after this plan was saved"):
            apply_plan(run, code, CONFIGURATION)
        self.assertEqual(1, self.commands().count("apply"))


class ErroredStateTest(StateWrapperCase):
    def configuration_folder(self) -> Path:
        return self.root / ".tools" / "terraform" / "20260101t0000-abcdef" / "config"

    def recovery_files(self) -> list[Path]:
        return sorted((self.folder / local_state.RECOVERY_FOLDER).glob("errored.*"))

    def test_an_apply_that_leaves_errored_state_keeps_it_privately_and_every_further_command_refuses_with_the_steps(self) -> None:
        self.sealed_state(serial=4)
        self.setup_standin(errored=True)
        with self.assertRaises(WrapperError):
            self.plan_and_apply(self.run_binding())
        (kept,) = self.recovery_files()
        self.assertEqual(99, json.loads(kept.read_text())["serial"])
        self.assertEqual(0o600, stat.S_IMODE(kept.stat().st_mode))
        self.assertFalse((self.configuration_folder() / "errored.tfstate").exists())
        self.assertEqual(4, local_state.identity(self.state).serial, "the older sealed file is not sealed again as if it were current")
        before = len(self.calls())
        for call in (lambda: state_json(self.run_binding(), CONFIGURATION), lambda: save_plan(self.run_binding(), CONFIGURATION, "apply")):
            with self.assertRaisesRegex(LocalStateError, "make state-adopt"):
                call()
        self.assertEqual(before, len(self.calls()), "no Terraform command ran after the errored state")
        self.assertEqual([kept], self.recovery_files())

    def test_a_partial_write_beside_an_errored_file_is_not_sealed_and_no_backup_is_made(self) -> None:
        self.sealed_state(serial=4)
        self.setup_standin(errored="after_a_partial_write")
        with self.assertRaises(WrapperError):
            self.plan_and_apply(self.run_binding())
        self.assertEqual(4, json.loads((self.folder / local_state.SEAL_NAME).read_text())["serial"])
        self.assertFalse((self.folder / local_state.BACKUP_FOLDER).exists())
        self.assertEqual(1, len(self.recovery_files()))

    def test_an_errored_file_in_the_configuration_folder_survives_the_refresh_of_the_folder(self) -> None:
        self.sealed_state(serial=4)
        self.configuration_folder().mkdir(parents=True)
        (self.configuration_folder() / "errored.tfstate").write_text("newer state")
        with self.assertRaisesRegex(LocalStateError, "make state-adopt"):
            save_plan(self.run_binding(), CONFIGURATION, "apply")
        (kept,) = self.recovery_files()
        self.assertEqual("newer state", kept.read_text())
        self.assertEqual([], self.calls())

    def test_a_run_with_its_own_state_file_keeps_an_errored_file_too(self) -> None:
        own = self.root / "runs" / "20260101t0000-abcdef" / "terraform.tfstate"
        run = self.run_binding()
        run = RunBinding(run.run_id, run.commit, "local", run.region, run.bucket, run.workspace, [str(own)], "verified")
        self.configuration_folder().mkdir(parents=True)
        (self.configuration_folder() / "errored.tfstate").write_text("newer state")
        with self.assertRaisesRegex(LocalStateError, "make state-adopt"):
            terraform_wrapper.prepare_configuration(run)
            terraform_wrapper.initialise(run, CONFIGURATION)
        self.assertEqual(["newer state"], [item.read_text() for item in (own.parent / local_state.RECOVERY_FOLDER).glob("errored.*")])


class LostWriterTest(StateWrapperCase):
    """A wrapper that is killed during an apply leaves its Terraform child running, and the child can still write the state."""

    def test_the_terraform_child_keeps_the_lock_after_the_wrapper_is_gone_and_the_state_it_wrote_is_then_refused_until_it_is_sealed(self) -> None:
        self.sealed_state(serial=4)
        self.setup_standin(slow_apply=1.5)
        run = self.run_binding()
        save_plan(run, CONFIGURATION, "apply")
        lock = local_state.StateLock(self.folder, deadline_seconds=2, holder="apply").__enter__()
        failures: list[BaseException] = []

        def apply() -> None:
            try:
                terraform_wrapper.terraform(run, ["apply", "-input=false", "-no-color", "plan"], 30)
            except BaseException as error:  # noqa: BLE001 - the thread reports to the test
                failures.append(error)

        writer = threading.Thread(target=apply)
        writer.start()
        deadline = time.monotonic() + 10
        while "apply" not in self.commands() and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertIn("apply", self.commands(), "the stand-in Terraform started its apply")
        os.close(lock.descriptor)
        lock.descriptor = -1
        with self.assertRaisesRegex(LocalStateError, "held"), local_state.StateLock(self.folder, deadline_seconds=0.3, holder="retry"):
            self.fail("the lock was free while the Terraform child was still running")
        writer.join(30)
        self.assertEqual([], failures)
        with local_state.StateLock(self.folder, deadline_seconds=2, holder="after"):
            problem = local_state.state_problem(self.folder) or ""
        self.assertIn("newer than the sealed state", problem)

    def test_leaving_the_lock_while_a_copy_of_its_descriptor_lives_keeps_the_lock(self) -> None:
        self.sealed_state(serial=4)
        lock = local_state.StateLock(self.folder, deadline_seconds=2, holder="apply")
        with lock:
            copy = os.dup(lock.descriptor)
        try:
            with self.assertRaisesRegex(LocalStateError, "held"), local_state.StateLock(self.folder, deadline_seconds=0.3, holder="retry"):
                self.fail("the lock was released while a copy of its descriptor was open")
        finally:
            os.close(copy)
        with local_state.StateLock(self.folder, deadline_seconds=2, holder="after"):
            pass

    def test_the_wrapper_hands_the_lock_descriptor_to_every_terraform_call_it_makes_under_the_lock(self) -> None:
        self.sealed_state(serial=4)
        seen: list[tuple[int, ...]] = []
        real = process.run_bytes

        def spy(program: str, arguments: list[str], **options: Any) -> Any:
            seen.append(tuple(options.get("pass_fds", ())))
            return real(program, arguments, **options)

        with mock.patch.object(terraform_wrapper, "run_bytes", spy):
            state_json(self.run_binding(), CONFIGURATION)
        self.assertTrue(seen)
        self.assertTrue(all(len(fds) == 1 for fds in seen), seen)


class LockTest(StateWrapperCase):
    def test_the_project_lock_is_held_during_every_terraform_call(self) -> None:
        self.sealed_state()
        self.plan_and_apply(self.run_binding())
        calls = self.calls()
        self.assertTrue(calls)
        self.assertEqual([], [call["arguments"] for call in calls if not call["lock_held"]])

    def test_the_lock_is_free_after_each_command_even_when_it_fails(self) -> None:
        self.sealed_state()
        self.setup_standin(fail_apply=True)
        with self.assertRaises(WrapperError):
            self.plan_and_apply(self.run_binding())
        with local_state.StateLock(self.folder, deadline_seconds=0.2, holder="check"):
            pass

    def test_a_command_waits_for_a_holder_to_its_deadline_and_runs_no_terraform_call(self) -> None:
        self.sealed_state()
        with (
            mock.patch.object(terraform_wrapper, "LOCK_DEADLINE_SECONDS", 0.2),
            local_state.StateLock(self.folder, deadline_seconds=5, holder="another command"),
            self.assertRaisesRegex(LocalStateError, "another command"),
        ):
            state_json(self.run_binding(), CONFIGURATION)
        self.assertEqual([], self.calls())


if __name__ == "__main__":
    unittest.main()
