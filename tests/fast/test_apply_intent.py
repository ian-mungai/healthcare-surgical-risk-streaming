"""What an apply created stays findable, however the apply ends.

Failure modes, listed on Dec 23 2026 before the code:

- An apply creates the host and then fails, times out or is interrupted, and the run's creation record never names the host: the teardown refuses it and it
  goes on costing money.
- The command is killed between Terraform's write and the record, and the next command judges ownership from the old record.
- A resource that was there before the apply, that the plan did not create or that is not in the state is recorded as created.
- A failure while the record is written hides the apply's own error, or drops the intent that the next command needs.
- A run settles or overwrites the intent of another run, and so claims or loses its resources.
- A host that Terraform left tainted, with no volume or network interface yet, stops the record of everything else.

Added on Dec 23 2026 after the first review, before the code:

- Terraform's reply for the state is empty or partial, counts as an empty state, and the intent is written or removed on it.
- A second checkout with the same binding settles the intent into its own runs folder, so the first checkout's record never names the host; or it refuses for
  ever after the first checkout is gone.
- The state that Terraform could not save cannot be moved after a failed apply, and that second error replaces the apply's own.
- The saved apply is started again after a killed one and refused as outdated before the record is complete.
- The host's parts, which the state named only later, and a resource with no service ID are missing from the inventory without a word.

Added on Dec 23 2026 after the second review, before the code:

- The record lies in the run folder of one checkout, so a second checkout completes it from the older shared state while the newer state that Terraform
  could not save waits in the first checkout's configuration folder, and the paid host is in no record.
- The run folder is removed between two applies, and the record that is made again names only what the later apply created.
- A run destroyed a resource whose service ID is its name, another run made it again under that name, and the first run's old entry claims it.
- The JSON of a saved apply plan lacks its resource changes, passes every check and records nothing as created.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import shutil
import stat
import tempfile
import unittest
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infra import host as host_module
from scripts.infra import inventory, local_state, teardown, terraform_wrapper
from scripts.infra.created import managed_resources
from scripts.infra.local_state import LocalStateError
from scripts.infra.state_bootstrap import RunBinding, state_file
from scripts.infra.terraform_wrapper import WrapperError
from scripts.ingestion.notice import Refusal
from scripts.process import TimeoutExpired

SETTINGS = {
    "S3_BUCKET": "example-project",
    "ENVIRONMENT": "dev",
    "AWS_ACCOUNT_ID": "example-account",
    "AWS_REGION": "us-west-2",
    "AWS_PROFILE": "no-such-profile",
    "TAILSCALE_CLIENT_ID": "id",
    "TAILSCALE_AUDIENCE": "audience",
}
HOST = "module.host[0].aws_instance.host"
ROLE = "module.host[0].aws_iam_role.host"
GROUP = "module.host[0].aws_security_group.host"
DEPLOY = "module.host[0].aws_iam_role.deploy"
RECORD = "creation_record.json"
PLAN = b"plan"
CODE = hashlib.sha256(PLAN).hexdigest()[:12]


def resource(address: str, identifier: str | None, **values: object) -> dict[str, Any]:
    return {"address": address, "mode": "managed", "type": address.split(".")[-2], "values": {"id": identifier, **values}}


def host(identifier: str = "i-0aaa") -> dict[str, Any]:
    return resource(HOST, identifier, root_block_device=[{"volume_id": f"vol-{identifier}"}], primary_network_interface_id=f"eni-{identifier}")


def in_file(item: dict[str, Any]) -> dict[str, Any]:
    """The entry of the state file for a resource that ``terraform show -json`` prints as ``item``."""
    module, kind, name = item["address"].rsplit(".", 2) if item["address"].count(".") > 1 else ("", *item["address"].split("."))
    return {**({"module": module} if module else {}), "mode": item["mode"], "type": kind, "name": name, "instances": [{"attributes": item["values"]}]}


class ApplyCase(unittest.TestCase):
    """A run on a scratch state folder with a Terraform that keeps its resources in memory and writes the state file as Terraform does."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "repository"
        self.checkout = self.root
        self.enterContext(mock.patch.dict(os.environ, {"HOME": str(self.root.parent)}))
        for module in (terraform_wrapper, inventory, teardown):
            self.enterContext(mock.patch.object(module, "ROOT", self.root))
        self.run_binding = RunBinding(
            "20260101t0000-abcdef", "c0ffee", "environment", "us-west-2", "example-project", "default", [str(state_file("dev"))], "verified"
        )
        self.state_folder = local_state.state_folder("dev")
        local_state.ensure_folder(self.state_folder)
        self.serial = 0
        self.resources: list[dict[str, Any]] = [resource(ROLE, "example_host")]
        self.write_state()
        local_state.seal(self.state_folder)
        self.creates = [HOST, GROUP]
        self.seen_intents: list[dict[str, Any]] = []
        self.shown_state: str | None = None
        self.shown_plan: str | None = None
        self.destroys = False
        self.gone: list[str] = []
        self.refreshing = False
        self.refreshes = 0
        self.shown_refresh: str | None = None
        self.on_apply: Callable[[], None] = lambda: None
        for name, value in (
            ("bucket_problem", None),
            ("stale_inputs_problem", None),
            ("plan_region_problem", None),
            ("stale_pin_problem", None),
            ("overridden_inputs_problem", None),
            ("environment_override_problems", []),
            ("heavy_inputs", "{}"),
            ("preflight", None),
            ("initialise", None),
        ):
            self.enterContext(mock.patch.object(terraform_wrapper, name, return_value=value))
        self.enterContext(mock.patch.object(terraform_wrapper, "terraform", side_effect=self.terraform))
        self.enterContext(mock.patch.object(inventory, "load_configuration", return_value=SETTINGS))
        self.enterContext(mock.patch.object(inventory, "load_run", side_effect=lambda _: self.run_binding))
        self.printed = self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.save_apply_plan(self.run_binding)

    def save_apply_plan(self, run: RunBinding) -> None:
        plans = self.checkout / "runs" / run.run_id / "plans"
        plans.mkdir(parents=True, exist_ok=True)
        (plans / "apply.tfplan").write_bytes(PLAN)
        saved = terraform_wrapper.plan_binding(run, PLAN, "apply") | {"state_sha256": terraform_wrapper.state_sha256(run)}
        (plans / "apply_binding.json").write_text(json.dumps(saved))
        terraform_wrapper.configuration_folder(run).mkdir(parents=True, exist_ok=True)

    def state_document(self) -> str:
        return json.dumps({"version": 4, "serial": self.serial, "lineage": "line", "resources": [in_file(item) for item in self.resources]})

    def write_state(self) -> None:
        self.serial += 1
        (self.state_folder / local_state.STATE_NAME).write_text(self.state_document())

    def terraform(self, run: RunBinding, arguments: list[str], timeout: float) -> str:
        if arguments[0] == "apply":
            if (intent := self.intent()) is not None:
                self.assertEqual(0o600, stat.S_IMODE((self.state_folder / RECORD).stat().st_mode))
                self.seen_intents.append(intent)
            self.on_apply()
            return "Apply complete! Resources: 1 added, 0 changed, 0 destroyed."
        if arguments[0] == "plan":
            self.destroys, self.refreshing = "-destroy" in arguments, "-refresh-only" in arguments
            self.refreshes += self.refreshing
            Path(next(part for part in arguments if part.startswith("-out=")).removeprefix("-out=")).write_bytes(b"plan")
            return ""
        if arguments[:2] == ["show", "-json"] and len(arguments) == 2:
            return self.shown_state or self.whole_state()
        if self.refreshing:
            self.refreshing = False
            return self.shown_refresh or json.dumps(self.refresh_plan())
        return self.shown_plan or json.dumps(self.whole_plan())

    def drift(self) -> list[dict[str, Any]]:
        """Terraform's word for each resource of the state that was deleted outside it, as an apply plan and a refresh-only plan of Terraform 1.16 hold it."""
        return [
            {"address": item["address"], "mode": "managed", "type": item["type"], "change": {"actions": ["delete"], "before": item["values"], "after": None}}
            for item in self.resources
            if item["address"] in self.gone
        ]

    def refresh_plan(self) -> dict[str, Any]:
        """The JSON of a saved refresh-only plan: no resource change, and the drift."""
        plan = {name: value for name, value in self.whole_plan().items() if name != "resource_changes"}
        return plan | {"planned_values": {"root_module": {}}} | ({"resource_drift": self.drift()} if self.gone else {})

    def whole_plan(self) -> dict[str, Any]:
        """The JSON of a saved plan as Terraform 1.16 writes it: a change for each object of the state, which a destroy plan deletes and any other plan keeps
        or, for a planned create that the state holds unfinished, replaces; a create for each other planned create; and the planned result. A resource that
        was deleted outside Terraform is in no prior state: a destroy plan says nothing of it, and any other plan names it as drift and creates it again."""
        there = [item for item in self.resources if item["address"] not in self.gone]
        held = {item["address"] for item in there}
        creates = [] if self.destroys else [address for address in [*self.creates, *self.gone] if address not in held]

        def actions(item: dict[str, Any]) -> list[str]:
            if self.destroys:
                return ["delete"]
            return ["delete", "create"] if item["address"] in self.creates else ["no-op"]

        changes = [
            {"address": item["address"], "mode": "managed", "type": item["type"], "change": {"actions": actions(item), "before": item["values"]}}
            for item in there
        ]
        changes += [
            {"address": address, "mode": "managed", "type": address.split(".")[-2], "change": {"actions": ["create"], "before": None}} for address in creates
        ]
        planned = [] if self.destroys else [{"address": address, "mode": "managed", "type": address.split(".")[-2]} for address in sorted(held | set(creates))]
        drift = {"resource_drift": self.drift()} if self.gone and not self.destroys else {}
        return {
            "format_version": "1.2",
            "terraform_version": "1.16.4",
            "timestamp": "2026-01-01T00:00:00Z",
            "applyable": True,
            "complete": True,
            "errored": False,
            "configuration": {},
            "planned_values": {"root_module": {"resources": planned}},
            "prior_state": json.loads(self.whole_state(there)),
            "resource_changes": changes,
        } | drift

    def whole_state(self, resources: list[dict[str, Any]] | None = None) -> str:
        held = self.resources if resources is None else resources
        values = {"values": {"root_module": {"resources": held}}} if held else {}
        return json.dumps({"format_version": "1.0", "terraform_version": "1.16.4"} | values)

    def ends(self, *added: dict[str, Any], error: BaseException | None = None) -> Callable[[], None]:
        """An apply that adds resources to the state and then ends with ``error``."""

        def apply() -> None:
            self.resources += added
            self.write_state()
            if error is not None:
                raise error

        return apply

    def apply(self) -> int:
        """Save the plan for the state as it is now and apply it."""
        self.save_apply_plan(self.run_binding)
        return self.apply_saved()

    def apply_saved(self) -> int:
        return terraform_wrapper.apply_plan(self.run_binding, CODE, SETTINGS)

    def killed(self, apply: Callable[[], object]) -> None:
        """The apply in a process that dies inside Terraform, right after ``apply``."""

        def dies() -> None:
            apply()
            os._exit(9)

        child = os.fork()
        if child == 0:
            self.on_apply = dies
            with contextlib.suppress(BaseException):
                self.apply()
            os._exit(8)
        self.assertEqual(9, os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]))

    def killed_apply(self, *added: dict[str, Any]) -> None:
        """The apply in a process that dies right after Terraform's write, then the owner's ``make state-adopt`` of the newer state."""
        self.killed(self.ends(*added))
        self.resources += added
        self.serial += 1
        local_state.adopt(self.state_folder, len(self.resources))

    def record(self) -> dict[str, Any]:
        """The creation record beside the state, read without any command."""
        path = self.state_folder / RECORD
        found: dict[str, Any] = json.loads(path.read_text()) if path.is_file() else {"created": [], "intent": None}
        return found

    def intent(self) -> dict[str, Any] | None:
        found: dict[str, Any] | None = self.record()["intent"]
        return found

    def created(self, run: RunBinding | None = None) -> dict[str, str]:
        """What the record holds for the run, by address."""
        run_id = (run or self.run_binding).run_id
        return {found["address"]: found["service_id"] for found in self.record()["created"] if found["run_id"] == run_id}

    def listed(self) -> dict[str, Any]:
        """The inventory that ``make inventory`` writes for the run of the case."""
        found: dict[str, Any] = json.loads(inventory.write_inventory(Path("binding.json")).read_text())
        return found

    def owned(self) -> dict[str, str]:
        return {entry["address"]: entry["service_id"] for entry in self.listed()["created"]}

    def intent_is_there(self) -> bool:
        return self.intent() is not None

    def second_checkout(self) -> Path:
        """Another checkout with a copy of the run's binding, on the same state folder."""
        second = self.checkout = self.root.parent / "second"
        (second / "runs").mkdir(parents=True)
        for module in (terraform_wrapper, inventory, teardown):
            self.enterContext(mock.patch.object(module, "ROOT", second))
        terraform_wrapper.configuration_folder(self.run_binding).mkdir(parents=True)
        return second

    HOST_ENTRIES = {HOST: "i-0aaa", f"{HOST} root volume": "vol-i-0aaa", f"{HOST} network interface": "eni-i-0aaa"}


class RecordAfterApplyTest(ApplyCase):
    def test_an_apply_that_creates_the_host_and_then_fails_times_out_or_is_interrupted_still_records_the_host(self) -> None:
        errors = (WrapperError("terraform apply failed"), TimeoutExpired("terraform apply", 1800), KeyboardInterrupt("stopped"))
        for error in errors:
            with self.subTest(error=type(error).__name__):
                self.resources = [resource(ROLE, "example_host")]
                self.write_state()
                local_state.seal(self.state_folder)
                self.on_apply = self.ends(host(), error=error)
                with self.assertRaises(type(error)) as raised:
                    self.apply()
                self.assertIs(error, raised.exception)
                self.assertEqual({HOST: "i-0aaa"}, self.created())
                self.assertFalse(self.intent_is_there())
                self.assertIsNone(local_state.state_problem(self.state_folder))
                self.assertEqual(self.HOST_ENTRIES, self.owned())

    def test_the_intent_is_on_disk_before_terraform_applies_and_gone_after_the_record_is_complete(self) -> None:
        self.on_apply = self.ends(host())
        self.assertEqual(0, self.apply())
        self.assertEqual(
            [
                {
                    "run_id": self.run_binding.run_id,
                    "configuration": str(terraform_wrapper.configuration_folder(self.run_binding)),
                    "creates": sorted(self.creates),
                    "before": [[ROLE, "example_host"]],
                }
            ],
            self.seen_intents,
        )
        self.assertFalse(self.intent_is_there())
        self.assertEqual({HOST: "i-0aaa"}, self.created())

    def test_only_a_planned_create_that_was_absent_before_and_is_there_now_is_recorded(self) -> None:
        self.creates = [HOST, GROUP, ROLE]
        self.on_apply = self.ends(host(), resource("aws_iam_role.other", "other"))
        self.apply()
        self.assertEqual({HOST: "i-0aaa"}, self.created())

    def test_a_replaced_host_is_recorded_with_its_new_identity_and_no_part_of_the_old_one_stays(self) -> None:
        self.on_apply = self.ends(host())
        self.apply()
        self.resources = [resource(ROLE, "example_host")]
        self.write_state()
        local_state.seal(self.state_folder)
        self.on_apply = self.ends(resource(HOST, "i-0bbb"), error=WrapperError("terraform apply failed"))
        with self.assertRaises(WrapperError):
            self.apply()
        self.assertEqual({HOST: "i-0bbb"}, self.created())
        self.assertEqual({HOST: "i-0bbb"}, self.owned())

    def test_an_apply_that_created_nothing_leaves_an_empty_record_and_a_later_one_does_not_rewrite_it(self) -> None:
        self.apply()
        self.assertEqual({"created": [], "intent": None}, self.record())
        path = self.state_folder / RECORD
        self.apply()
        self.assertEqual({"created": [], "intent": None}, json.loads(path.read_text()))

    def test_a_tainted_host_with_no_parts_and_a_resource_with_no_id_stop_no_other_entry(self) -> None:
        tainted = resource(HOST, "i-0aaa", root_block_device=[], primary_network_interface_id=None)
        self.on_apply = self.ends(tainted, resource(GROUP, None), error=WrapperError("terraform apply failed"))
        with self.assertRaisesRegex(WrapperError, "terraform apply failed"):
            self.apply()
        self.assertEqual({HOST: "i-0aaa"}, self.created())

    def test_a_deposed_object_keeps_its_entry_beside_the_one_that_replaced_it(self) -> None:
        """Terraform keeps an object that it could not destroy after its replacement as a second object of the address, with a deposed key."""
        self.on_apply = self.ends(host())
        self.apply()
        self.resources[-1] = host("i-0bbb")
        self.resources.append(host() | {"deposed_key": "0a1b2c3d"})
        self.write_state()
        document = json.loads((self.state_folder / local_state.STATE_NAME).read_text())
        document["resources"][-1]["instances"][0]["deposed"] = "0a1b2c3d"
        (self.state_folder / local_state.STATE_NAME).write_text(json.dumps(document))
        local_state.seal(self.state_folder)
        intent = {"run_id": self.run_binding.run_id, "configuration": "/srv/config", "creates": [HOST], "before": [[ROLE, "example_host"], [HOST, "i-0aaa"]]}
        (self.state_folder / RECORD).write_text(json.dumps(self.record() | {"intent": intent}))
        self.assertEqual({"i-0aaa", "i-0bbb"}, {entry["service_id"] for entry in self.listed()["created"] if entry["type"] == "aws_instance"})


class FailureWhileRecordingTest(ApplyCase):
    def failed_apply(self) -> None:
        with self.assertRaisesRegex(WrapperError, "^terraform apply failed$"):
            self.apply()

    def test_a_state_that_cannot_be_read_after_a_failed_apply_hides_no_error_and_the_next_inventory_finishes_the_record(self) -> None:
        def apply() -> None:
            self.shown_state = "not json"
            self.ends(host(), error=WrapperError("terraform apply failed"))()

        self.on_apply = apply
        self.failed_apply()
        self.assertEqual({}, self.created())
        self.assertTrue(self.intent_is_there())
        self.shown_state = None
        self.assertEqual(self.HOST_ENTRIES, self.owned())
        self.assertFalse(self.intent_is_there())

    def test_a_seal_that_fails_after_a_failed_apply_hides_no_error_and_keeps_the_intent(self) -> None:
        self.on_apply = self.ends(host(), error=WrapperError("terraform apply failed"))
        with mock.patch.object(terraform_wrapper, "seal_applied_state", side_effect=OSError("disk full")):
            self.failed_apply()
        self.assertTrue(self.intent_is_there())
        self.assertEqual({}, self.created())

    def test_a_seal_that_fails_after_a_failed_destroy_hides_no_error(self) -> None:
        with (
            mock.patch.object(teardown, "terraform", side_effect=WrapperError("terraform apply failed")),
            mock.patch.object(terraform_wrapper, "seal_applied_state", side_effect=OSError("disk full")),
            self.assertRaisesRegex(WrapperError, "^terraform apply failed$"),
        ):
            teardown.apply_destroy(self.run_binding, Path("approved.tfplan"), lambda _: None)

    def test_an_errored_state_keeps_the_intent_until_the_owner_has_recovered_the_state(self) -> None:
        def apply() -> None:
            (terraform_wrapper.configuration_folder(self.run_binding) / local_state.ERRORED_NAME).write_text("{}")
            raise WrapperError("terraform apply failed")

        self.on_apply = apply
        self.failed_apply()
        self.assertTrue(self.intent_is_there())
        self.assertEqual({}, self.created())

    def test_a_record_that_is_not_strict_json_of_its_form_is_refused_and_kept(self) -> None:
        intent = {"run_id": "r", "configuration": "/srv/config", "creates": ["a"], "before": []}
        entry = {"address": "a", "type": "t", "service_id": "s", "run_id": "r"}
        whole = {"created": [entry], "intent": intent}
        others: tuple[dict[str, Any], ...] = (
            {"intent": intent | {"run_id": 7}},
            {"intent": intent | {"before": [["a"]]}},
            {"intent": intent | {"configuration": None}},
            {"intent": intent | {"configuration": "config"}},
            {"intent": intent | {"folder": "/srv/runs/r"}},
            {"created": [entry | {"service_id": 7}]},
            {"created": [{"address": "a"}]},
            {"created": None},
            {"other": []},
        )
        for content in ("not json", "[]", "{}", json.dumps({"created": []}), *(json.dumps(whole | other) for other in others)):
            with self.subTest(content=content):
                (self.state_folder / RECORD).write_text(content)
                with self.assertRaisesRegex(WrapperError, "the creation record beside the state is not strict.*restore creation_record.json"):
                    self.apply()
                self.assertEqual(content, (self.state_folder / RECORD).read_text())


class KilledApplyTest(ApplyCase):
    """A process that dies between Terraform's write and the record: the next command finishes the record before anything judges ownership."""

    def setUp(self) -> None:
        super().setUp()
        self.killed_apply(host())
        self.assertEqual({}, self.created())
        self.assertTrue(self.intent_is_there())

    def test_the_inventory_finishes_the_record_and_lists_the_host_as_created(self) -> None:
        found = self.listed()
        self.assertEqual(self.HOST_ENTRIES, {entry["address"]: entry["service_id"] for entry in found["created"]})
        self.assertEqual([ROLE], [entry["address"] for entry in found["not_created_by_this_run"]])
        self.assertFalse(self.intent_is_there())

    def test_the_next_plan_finishes_the_record(self) -> None:
        terraform_wrapper.save_plan(self.run_binding, SETTINGS, "apply")
        self.assertEqual({HOST: "i-0aaa"}, self.created())
        self.assertFalse(self.intent_is_there())

    def test_the_next_apply_finishes_the_record_before_it_writes_its_own_intent(self) -> None:
        self.creates = []
        self.apply()
        self.assertEqual({HOST: "i-0aaa"}, self.created())
        self.assertEqual([[ROLE, "example_host"], [HOST, "i-0aaa"]], self.seen_intents[-1]["before"])

    def test_the_teardown_plan_finishes_the_record_and_writes_the_inventory_again_before_it_judges(self) -> None:
        folder = self.root / "runs" / self.run_binding.run_id
        (folder / "inventory.json").write_text(json.dumps({"created": []}))
        with (
            mock.patch.object(teardown, "bucket_entries", return_value=[]),
            mock.patch.object(teardown, "read_json", side_effect=lambda path, what: {"plan_sha256": "0" * 64}),
        ):
            self.assertEqual(0, teardown.plan_teardown(mock.Mock(), SETTINGS, self.run_binding))
        listed = json.loads((folder / "inventory.json").read_text())["created"]
        self.assertEqual(self.HOST_ENTRIES, {entry["address"]: entry["service_id"] for entry in listed})

    def test_a_destroy_is_refused_before_its_guards_while_the_record_is_not_complete(self) -> None:
        folder = self.root / "runs" / self.run_binding.run_id
        (folder / "teardown").mkdir()
        for name in ("inventory.json", "plans/destroy_binding.json", "teardown/approved_inventory.json"):
            (folder / name).write_text(json.dumps({"created": [], "application": []}))
        (folder / "plans" / "destroy.tfplan").write_bytes(b"plan")
        pending = self.record()
        for applied_by in (self.run_binding.run_id, "20260102t0000-fedcba"):
            (self.state_folder / RECORD).write_text(json.dumps(pending | {"intent": pending["intent"] | {"run_id": applied_by}}))
            with (
                self.subTest(applied_by=applied_by),
                mock.patch.object(teardown, "owner_problem", return_value=None),
                mock.patch.object(teardown, "guard_problems") as guards,
                mock.patch.object(teardown, "apply_destroy") as applied,
                self.assertRaisesRegex(teardown.TeardownRefused, "make inventory, then make teardown-plan again"),
            ):
                teardown.destroy(mock.Mock(), SETTINGS, self.run_binding, "code")
            guards.assert_not_called()
            applied.assert_not_called()

    def test_a_command_of_another_run_finishes_the_record_in_the_name_of_the_run_that_applied(self) -> None:
        first = self.run_binding
        self.run_binding = replace(first, run_id="20260102t0000-fedcba")
        terraform_wrapper.configuration_folder(self.run_binding).mkdir(parents=True)
        found = self.listed()
        self.assertEqual([], found["created"])
        self.assertEqual({HOST: "i-0aaa", ROLE: "example_host"}, {entry["address"]: entry["service_id"] for entry in found["not_created_by_this_run"]})
        self.assertEqual({HOST: "i-0aaa"}, self.created(first))
        self.assertFalse(self.intent_is_there())
        self.creates = []
        self.assertEqual(0, self.apply())
        self.run_binding = first
        self.assertEqual(self.HOST_ENTRIES, self.owned())

    def test_a_state_read_that_judges_no_ownership_leaves_the_intent_alone(self) -> None:
        """``host stop`` stops the cost first: a record that cannot be finished never keeps it from the state."""
        terraform_wrapper.state_json(self.run_binding, SETTINGS)
        self.assertTrue(self.intent_is_there())

    def test_the_saved_apply_that_is_started_again_completes_the_record_and_is_then_refused_as_outdated(self) -> None:
        with self.assertRaisesRegex(WrapperError, "the state changed after this plan was saved"):
            self.apply_saved()
        self.assertEqual({HOST: "i-0aaa"}, self.created())
        self.assertFalse(self.intent_is_there())


class OtherCheckoutTest(ApplyCase):
    """A second checkout with a copy of the run's binding, after an apply of the first one was killed. The record lies beside the state, so no checkout owns
    it: each command there completes it and goes on, and both checkouts read the same record."""

    def setUp(self) -> None:
        super().setUp()
        self.killed_apply(host())
        self.second = self.second_checkout()

    def test_every_command_there_completes_the_one_record_and_goes_on(self) -> None:
        def plan_teardown() -> object:
            with (
                mock.patch.object(teardown, "bucket_entries", return_value=[]),
                mock.patch.object(teardown, "read_json", side_effect=lambda path, what: {"plan_sha256": "0" * 64}),
            ):
                return teardown.plan_teardown(mock.Mock(), SETTINGS, self.run_binding)

        commands: tuple[Callable[[], object], ...] = (
            lambda: inventory.write_inventory(Path("binding.json")),
            lambda: terraform_wrapper.save_plan(self.run_binding, SETTINGS, "apply"),
            self.apply_saved,
            plan_teardown,
        )
        pending = (self.state_folder / RECORD).read_bytes()
        self.save_apply_plan(self.run_binding)
        self.creates = []
        for command in commands:
            (self.state_folder / RECORD).write_bytes(pending)
            command()
            self.assertEqual({HOST: "i-0aaa"}, self.created())
            self.assertFalse(self.intent_is_there())
        self.assertEqual([], sorted(path.name for path in (self.root / "runs" / self.run_binding.run_id).iterdir() if path.name != "plans"))

    def test_both_checkouts_list_the_same_host_as_created(self) -> None:
        self.assertEqual(self.HOST_ENTRIES, self.owned())
        with mock.patch.object(terraform_wrapper, "ROOT", self.root), mock.patch.object(inventory, "ROOT", self.root):
            self.assertEqual(self.HOST_ENTRIES, self.owned())

    def test_the_record_is_complete_also_when_the_first_checkout_is_gone(self) -> None:
        shutil.rmtree(self.root)
        self.assertEqual(self.HOST_ENTRIES, self.owned())
        self.assertFalse(self.intent_is_there())


class ErroredElsewhereTest(ApplyCase):
    """T1. An apply in the first checkout creates the host, Terraform cannot save its state and the command is killed: the newer state waits as
    ``errored.tfstate`` in that checkout's configuration folder, and the shared state file is the older one."""

    def setUp(self) -> None:
        super().setUp()
        self.errored = terraform_wrapper.configuration_folder(self.run_binding) / local_state.ERRORED_NAME
        self.resources.append(host())
        self.serial += 1
        newer = self.state_document()
        self.resources.pop()
        self.serial -= 1
        self.killed(lambda: self.errored.write_text(newer))
        self.assertTrue(self.errored.is_file())
        self.second_checkout()

    def recovered(self) -> Iterator[Path]:
        return (self.state_folder / local_state.RECOVERY_FOLDER).glob("errored.*")

    def test_a_command_in_another_checkout_keeps_the_newer_state_and_the_intent_and_the_host_is_recorded_after_the_recovery(self) -> None:
        commands: tuple[Callable[[], object], ...] = (
            lambda: inventory.write_inventory(Path("binding.json")),
            lambda: terraform_wrapper.save_plan(self.run_binding, SETTINGS, "apply"),
            self.apply,
            lambda: terraform_wrapper.state_json(self.run_binding, SETTINGS),
        )
        for command in commands:
            with self.assertRaisesRegex(LocalStateError, "left newer state in the recovery folder.*make state-adopt"):
                command()
            self.assertTrue(self.intent_is_there())
            self.assertEqual({}, self.created())
        self.assertFalse(self.errored.exists())
        (kept,) = self.recovered()
        # The owner's recovery, as the refusal lists it: the newer state over the state file, make state-adopt, the file out of the recovery folder.
        shutil.copy2(kept, self.state_folder / local_state.STATE_NAME)
        self.resources.append(host())
        self.serial += 1
        local_state.adopt(self.state_folder, len(self.resources))
        kept.rename(self.root.parent / "kept.tfstate")
        self.assertEqual(self.HOST_ENTRIES, self.owned())
        self.assertFalse(self.intent_is_there())

    def test_a_configuration_folder_that_cannot_be_entered_stops_the_command_and_the_intent_stays(self) -> None:
        """Review 3. Whether the newer state waits there cannot be seen, so nothing is completed from the older state file."""
        self.errored.parent.chmod(0)
        self.addCleanup(self.errored.parent.chmod, 0o700)
        commands: tuple[Callable[[], object], ...] = (
            lambda: inventory.write_inventory(Path("binding.json")),
            lambda: terraform_wrapper.save_plan(self.run_binding, SETTINGS, "apply"),
            self.apply,
        )
        for command in commands:
            with self.assertRaises(PermissionError):
                command()
            self.assertTrue(self.intent_is_there())
            self.assertEqual({}, self.created())
        self.assertEqual([], list(self.recovered()))
        self.assertNotIn("is lost", self.printed.getvalue())

    def test_a_configuration_folder_that_is_gone_is_said_and_the_record_is_completed_from_the_state_file(self) -> None:
        shutil.rmtree(self.root)
        self.assertEqual({}, self.owned())
        self.assertFalse(self.intent_is_there())
        self.assertIn("a state that Terraform could not save there is lost", self.printed.getvalue())
        self.assertEqual([], list(self.recovered()))


class RunFolderGoneTest(ApplyCase):
    """T2. An earlier apply made the host, the run's folder was removed, and a later apply that made a security group was killed."""

    def test_the_inventory_lists_the_host_of_the_earlier_apply_and_the_group_of_the_later_one(self) -> None:
        self.on_apply = self.ends(host())
        self.apply()
        shutil.rmtree(self.root / "runs" / self.run_binding.run_id)
        self.creates = [GROUP]
        self.killed_apply(resource(GROUP, "sg-1"))
        self.assertEqual(self.HOST_ENTRIES | {GROUP: "sg-1"}, self.owned())


class SameNameTest(ApplyCase):
    """T3. A role's service ID is its name. One run made and destroyed a role, and another run made a role of that name at the same address."""

    def test_the_run_that_destroyed_its_role_claims_nothing_and_the_run_that_made_it_again_owns_it(self) -> None:
        first, second = self.run_binding, replace(self.run_binding, run_id="20260102t0000-fedcba")
        self.creates = [DEPLOY]
        self.on_apply = self.ends(resource(DEPLOY, "example_deploy"))
        self.apply()
        self.assertEqual({DEPLOY: "example_deploy"}, self.owned())
        # The first run's destroy: Terraform drops the role from the state, which is sealed, and the command is gone before anything else is recorded.
        self.resources.pop()
        self.write_state()
        local_state.seal(self.state_folder)
        self.run_binding = second
        self.apply()
        self.assertEqual({DEPLOY: "example_deploy"}, self.owned())
        self.run_binding = first
        found = self.listed()
        self.assertEqual([], found["created"])
        self.assertIn(DEPLOY, [entry["address"] for entry in found["not_created_by_this_run"]])
        self.assertEqual({DEPLOY: "example_deploy"}, self.created(second))

    def test_a_run_that_destroyed_what_it_made_holds_no_entry_after_the_next_command(self) -> None:
        self.on_apply = self.ends(host())
        self.apply()
        self.resources.pop()
        self.write_state()
        local_state.seal(self.state_folder)
        self.assertEqual({}, self.owned())
        self.assertEqual({"created": [], "intent": None}, self.record())


class OtherRunTest(ApplyCase):
    """Review 3. One run made a role and failed, and a second run on the same state plans the host. Each run's teardown refuses the other's resource, so
    no command could destroy a state that both created in: the second run may not create while the state holds what the first one made."""

    ADVICE = "use that run's binding, or destroy that run first with its binding .make teardown-plan, then make host-destroy., then save a new plan$"

    def setUp(self) -> None:
        super().setUp()
        self.first, self.second = self.run_binding, replace(self.run_binding, run_id="20260102t0000-fedcba")
        self.creates = [DEPLOY]
        self.on_apply = self.ends(resource(DEPLOY, "example_deploy"))
        self.apply()
        self.applied: list[str] = []
        self.on_apply = lambda: self.applied.append("applied")
        self.run_binding = self.second
        self.creates = [HOST]

    def test_a_plan_that_creates_gets_no_code_and_is_not_saved(self) -> None:
        with self.assertRaisesRegex(WrapperError, f"^no confirmation code: the plan creates a resource while the state holds .*another run.*{self.ADVICE}"):
            terraform_wrapper.save_plan(self.second, SETTINGS, "apply")
        plans = self.root / "runs" / self.second.run_id / "plans"
        self.assertEqual([], [name for name in ("apply.tfplan", "apply.json", "apply_binding.json") if (plans / name).exists()])

    def test_the_apply_of_such_a_plan_is_refused_before_any_change(self) -> None:
        record = self.record()
        with self.assertRaisesRegex(WrapperError, f"^refused before any change: the plan creates .*{self.ADVICE}"):
            self.apply()
        self.assertEqual(([], record), (self.applied, self.record()))

    def test_a_replacement_creates_too(self) -> None:
        self.creates = []
        plan = self.whole_plan()
        plan["resource_changes"] = [change | {"change": change["change"] | {"actions": ["delete", "create"]}} for change in plan["resource_changes"]]
        self.shown_plan = json.dumps(plan)
        with self.assertRaisesRegex(WrapperError, f"^refused before any change: the plan creates .*{self.ADVICE}"):
            self.apply()
        self.assertEqual([], self.applied)

    def test_a_plan_with_no_create_stays_allowed(self) -> None:
        self.creates = []
        self.assertEqual(0, terraform_wrapper.save_plan(self.second, SETTINGS, "apply"))
        self.assertEqual(0, self.apply())

    def test_the_run_that_created_may_create_more_and_a_resource_that_no_record_names_refuses_nothing(self) -> None:
        self.run_binding = self.first
        self.on_apply = self.ends(host())
        self.assertEqual(0, self.apply())
        self.assertEqual({DEPLOY: "example_deploy"} | {HOST: "i-0aaa"}, {address: found for address, found in self.created().items() if " " not in address})

    def test_a_state_that_is_split_already_is_torn_down_by_the_run_that_the_owner_gives_every_entry_to(self) -> None:
        """The README's step for a state that two runs created in before this rule: the owner sets the run ID of the other run's entries by hand."""
        self.resources.append(host())
        self.write_state()
        local_state.seal(self.state_folder)
        record = self.record()
        record["created"].append(record["created"][0] | {"address": HOST, "type": "aws_instance", "service_id": "i-0aaa", "run_id": self.second.run_id})
        (self.state_folder / RECORD).write_text(json.dumps(record))
        targets = [(DEPLOY, "aws_iam_role", "example_deploy"), (HOST, "aws_instance", "i-0aaa")]

        def outside(run: RunBinding) -> list[str]:
            self.run_binding = run
            problems = teardown.target_problems(targets, self.listed()["created"], run, [])
            return [str(problem) for problem in problems if problem.code == Refusal.TARGET_OUTSIDE_INVENTORY]

        self.assertEqual([f"delete target outside this run's inventory: {HOST}"], outside(self.first))
        self.assertEqual([f"delete target outside this run's inventory: {DEPLOY}"], outside(self.second))
        (self.state_folder / RECORD).write_text(json.dumps(record | {"created": [found | {"run_id": self.second.run_id} for found in record["created"]]}))
        self.assertEqual([], outside(self.second))

    def test_a_pending_intent_is_settled_before_the_owner_gives_the_entries_away_and_a_fresh_run_that_holds_every_entry_may_create(self) -> None:
        """Review 4, the README's procedure for a state that is split already. An intent that is still pending brings its run's ownership back at the next
        inventory, so the inventory comes before the owner's edit. A fresh binding that every entry was given to meets no refusal of a create."""
        self.run_binding = self.first
        self.creates = [HOST]
        self.killed_apply(host())
        self.assertTrue(self.intent_is_there())
        fresh = replace(self.first, run_id="20260103t0000-0a0b0c")
        self.run_binding = fresh

        def give_every_entry() -> None:
            record = self.record()
            (self.state_folder / RECORD).write_text(json.dumps(record | {"created": [found | {"run_id": fresh.run_id} for found in record["created"]]}))

        give_every_entry()
        self.listed()
        self.assertEqual({HOST: "i-0aaa"}, self.created(self.first))
        self.assertFalse(self.intent_is_there())
        give_every_entry()
        self.listed()
        self.assertEqual(({}, {DEPLOY, HOST}), (self.created(self.first), set(self.created(fresh))))
        self.creates = [GROUP]
        self.assertEqual(1, terraform_wrapper.save_plan(fresh, SETTINGS, "apply"))

    def test_the_second_run_creates_after_the_first_one_is_destroyed(self) -> None:
        self.resources.pop()
        self.write_state()
        local_state.seal(self.state_folder)
        self.on_apply = self.ends(host())
        self.assertEqual(0, self.apply())
        self.assertIn(HOST, self.created(self.second))
        self.assertEqual({}, self.created(self.first))


class OtherRunObjectTest(OtherRunTest):
    """Review 4. A second run on the same state, bound to a host that is given, plans no create and deletes or replaces what the first run created. No run
    deletes what another run created: at the plan and at the apply."""

    def changed(self, actions: list[str]) -> str:
        """The plan of the second run with ``actions`` for the role that the first run created."""
        self.creates = []
        plan = self.whole_plan()
        role = next(change for change in plan["resource_changes"] if change["address"] == DEPLOY)
        role["change"]["actions"] = actions
        if actions == ["delete"]:
            plan["planned_values"]["root_module"]["resources"] = [
                item for item in plan["planned_values"]["root_module"]["resources"] if item["address"] != DEPLOY
            ]
        return json.dumps(plan)

    def test_a_delete_or_a_replacement_of_what_another_run_created_gets_no_code_and_is_never_applied(self) -> None:
        for actions in (["delete"], ["delete", "create"], ["create", "delete"]):
            self.shown_plan = self.changed(actions)
            with self.subTest(actions=actions):
                with self.assertRaisesRegex(WrapperError, f"^no confirmation code: the plan .*another run.*{self.ADVICE}"):
                    terraform_wrapper.save_plan(self.second, SETTINGS, "apply")
                with self.assertRaisesRegex(WrapperError, f"^refused before any change: the plan .*another run.*{self.ADVICE}"):
                    self.apply()
                self.assertFalse(self.intent_is_there())
        self.assertEqual([], self.applied)

    def test_the_destroy_plan_of_a_run_is_refused_while_the_state_holds_what_another_run_created(self) -> None:
        with self.assertRaisesRegex(WrapperError, f"^no confirmation code: the plan .*another run.*{self.ADVICE}"):
            terraform_wrapper.save_plan(self.second, SETTINGS, "destroy")
        self.assertFalse((self.root / "runs" / self.second.run_id / "plans" / "destroy.tfplan").exists())
        self.assertEqual(len(self.resources), terraform_wrapper.save_plan(self.first, SETTINGS, "destroy"))

    def test_a_plan_that_drops_a_missing_resource_of_another_run_is_refused_whether_or_not_it_makes_it_again(self) -> None:
        """Review 5. Someone deleted the first run's role by hand. A second run whose configuration has the role makes it again, and one whose
        configuration has it no more drops it from the state, and the first run's teardown would then ask its service about it no more."""
        self.creates, self.gone = [], [DEPLOY]
        again = self.whole_plan()
        self.assertEqual([["create"]], [change["change"]["actions"] for change in again["resource_changes"] if change["address"] == DEPLOY])
        dropped = again | {"resource_changes": [change for change in again["resource_changes"] if change["address"] != DEPLOY]}
        dropped["planned_values"] = {
            "root_module": {"resources": [found for found in again["planned_values"]["root_module"]["resources"] if found["address"] != DEPLOY]}
        }
        for label, plan in (("made again", again), ("dropped", dropped)):
            self.shown_plan = json.dumps(plan)
            with self.subTest(label):
                with self.assertRaisesRegex(WrapperError, f"^no confirmation code: the plan .*another run.*{self.ADVICE}"):
                    terraform_wrapper.save_plan(self.second, SETTINGS, "apply")
                with self.assertRaisesRegex(WrapperError, f"^refused before any change: the plan .*another run.*{self.ADVICE}"):
                    self.apply()
        self.shown_plan = None
        with self.assertRaisesRegex(WrapperError, f"^no confirmation code: the plan .*another run.*{self.ADVICE}"):
            terraform_wrapper.save_plan(self.second, SETTINGS, "destroy")
        self.assertEqual(([], {DEPLOY: "example_deploy"}), (self.applied, self.created(self.first)))

    def test_what_the_first_run_created_stays_its_own_after_a_second_run_applied_a_move_of_it(self) -> None:
        """Review 5. A ``moved`` block renames the role: its entry keeps the run and takes the new address, so no other run deletes or replaces it."""
        renamed = "module.host[0].aws_iam_role.renamed"
        self.creates = []
        plan = self.whole_plan()
        for change in plan["resource_changes"]:
            if change["address"] == DEPLOY:
                change |= {"address": renamed, "previous_address": DEPLOY}
        for found in [*plan["planned_values"]["root_module"]["resources"], *plan["prior_state"]["values"]["root_module"]["resources"]]:
            found["address"] = renamed if found["address"] == DEPLOY else found["address"]
        self.shown_plan = json.dumps(plan)

        def moves() -> None:
            self.resources = [item | {"address": renamed} if item["address"] == DEPLOY else item for item in self.resources]
            self.write_state()

        self.on_apply = moves
        self.assertEqual(0, self.apply())
        self.assertEqual(({renamed: "example_deploy"}, {}), (self.created(self.first), self.created(self.second)))
        self.on_apply = lambda: self.applied.append("applied")
        for actions in (["delete"], ["delete", "create"]):
            self.shown_plan = None
            plan = self.whole_plan()
            next(change for change in plan["resource_changes"] if change["address"] == renamed)["change"]["actions"] = actions
            if actions == ["delete"]:
                planned = plan["planned_values"]["root_module"]
                planned["resources"] = [found for found in planned["resources"] if found["address"] != renamed]
            self.shown_plan = json.dumps(plan)
            with self.subTest(actions=actions), self.assertRaisesRegex(WrapperError, f"^refused before any change: the plan .*another run.*{self.ADVICE}"):
                self.apply()
        self.assertEqual([], self.applied)
        self.run_binding = self.first
        self.assertEqual({renamed: "example_deploy"}, self.owned())

    def test_an_update_of_what_another_run_created_stays_allowed(self) -> None:
        self.shown_plan = self.changed(["update"])
        self.assertEqual(1, terraform_wrapper.save_plan(self.second, SETTINGS, "apply"))
        self.assertEqual(0, self.apply())


class ActionsFitTest(ApplyCase):
    """Review 4. The actions that a reply gives an object must fit the state before and the planned result: a create only for an object that the state does
    not hold, and no-op, update and delete only for one that it holds. A reply that names a newly planned host with no-op would make it with no owner."""

    def unfit_plans(self) -> dict[str, dict[str, Any]]:
        whole = self.whole_plan()
        role, new_host, group = whole["resource_changes"]
        planned = whole["planned_values"]["root_module"]["resources"]
        there = {"id": "i-0new"}

        def of(change: dict[str, Any], actions: list[str], before: dict[str, Any] | None) -> dict[str, Any]:
            return change | {"change": {"actions": actions, "before": before}}

        def without(address: str) -> dict[str, Any]:
            return {"planned_values": {"root_module": {"resources": [item for item in planned if item["address"] != address]}}}

        return {
            "a planned host that the state does not hold, named with no-op": whole | {"resource_changes": [role, of(new_host, ["no-op"], None), group]},
            "the same in the form of a host that is there": whole | {"resource_changes": [role, of(new_host, ["no-op"], there), group]},
            "an update of an object that the state does not hold": whole | {"resource_changes": [role, of(new_host, ["update"], there), group]},
            "a replacement of an object that the state does not hold": whole | {"resource_changes": [role, of(new_host, ["delete", "create"], there), group]},
            "a delete of an object that the state does not hold": whole | {"resource_changes": [role, of(new_host, ["delete"], there), group]} | without(HOST),
            "a create of an object that the state holds": whole | {"resource_changes": [of(role, ["create"], None), new_host, group]},
            "a kept object that the planned result does not hold": whole | without(ROLE),
            "a delete of an object that the planned result holds": whole
            | {"resource_changes": [of(role, ["delete"], role["change"]["before"]), new_host, group]},
            "a create that the planned result does not hold": whole | without(GROUP),
            "two changes for one object": whole | {"resource_changes": [role, role, new_host, group]},
            "a change of a managed object that only reads": whole | {"resource_changes": [of(role, ["read"], role["change"]["before"]), new_host, group]},
        }

    def test_no_code_is_given_no_apply_starts_and_no_intent_is_written(self) -> None:
        applied: list[str] = []
        self.on_apply = lambda: applied.append("applied")
        for label, plan in self.unfit_plans().items():
            self.shown_plan = json.dumps(plan)
            with self.subTest(label):
                with self.assertRaisesRegex(WrapperError, "^no confirmation code: .*does not show the whole plan"):
                    terraform_wrapper.save_plan(self.run_binding, SETTINGS, "apply")
                with self.assertRaisesRegex(WrapperError, "^refused before any change: .*does not show the whole plan.*save a new plan$"):
                    self.apply()
                self.assertFalse(self.intent_is_there())
        self.assertEqual([], applied)


class DeletedOutsideTest(ApplyCase):
    """Review 4. Someone removed a resource of the state by hand. Terraform 1.16 then leaves it out of the prior state. An apply plan names it as deleted
    drift and creates it again. A destroy plan says nothing of it at all (``tests/slow/test_plan_kinds.py`` proves both forms), so the teardown plan
    asks a refresh-only plan, which names it. Only that word makes an object of the state with no change of its own acceptable."""

    def setUp(self) -> None:
        super().setUp()
        self.on_apply = self.ends(host(), resource(GROUP, "sg-1"))
        self.apply()
        self.creates = []
        self.gone = [GROUP]
        self.plans = self.root / "runs" / self.run_binding.run_id / "plans"

    def test_an_apply_plan_makes_again_what_its_own_drift_names_as_deleted(self) -> None:
        self.assertEqual(1, terraform_wrapper.save_plan(self.run_binding, SETTINGS, "apply"))
        self.assertEqual(0, self.refreshes)

        def makes_again() -> None:
            self.resources.pop()
            self.gone.clear()
            self.ends(resource(GROUP, "sg-2"))()

        self.on_apply = makes_again
        self.assertEqual(0, self.apply_saved())
        self.assertEqual("sg-2", self.created()[GROUP])

    def test_an_apply_plan_whose_drift_does_not_name_the_object_is_refused(self) -> None:
        for label, drift in (
            ("no drift", {}),
            ("an update", {"resource_drift": [self.drift()[0] | {"change": {"actions": ["update"], "before": {"id": "sg-1"}}}]}),
        ):
            plan = {name: value for name, value in self.whole_plan().items() if name != "resource_drift"} | drift
            self.shown_plan = json.dumps(plan)
            with self.subTest(label), self.assertRaisesRegex(WrapperError, "^no confirmation code: .*does not show the whole plan"):
                terraform_wrapper.save_plan(self.run_binding, SETTINGS, "apply")

    def test_the_destroy_plan_is_saved_with_the_word_of_a_refresh_only_plan_and_the_inventory_still_names_the_resource(self) -> None:
        self.assertEqual(2, terraform_wrapper.save_plan(self.run_binding, SETTINGS, "destroy"))
        self.assertEqual(1, self.refreshes)
        self.assertEqual([["aws_security_group", "sg-1", ""]], json.loads((self.plans / "destroy_binding.json").read_text())["gone"])
        self.assertIn(
            f"deleted outside Terraform, so the destroy plan leaves it out and the teardown still checks that it is gone: {GROUP}\n", self.printed.getvalue()
        )
        self.assertEqual("sg-1", self.owned()[GROUP])
        self.assertEqual([], [path.name for path in self.plans.iterdir() if "refresh" in path.name])

    def test_a_destroy_plan_that_deletes_every_object_asks_no_refresh_only_plan(self) -> None:
        self.gone = []
        self.assertEqual(3, terraform_wrapper.save_plan(self.run_binding, SETTINGS, "destroy"))
        self.assertEqual(0, self.refreshes)
        self.assertEqual([], json.loads((self.plans / "destroy_binding.json").read_text())["gone"])

    def test_a_destroy_plan_is_refused_when_the_refresh_only_plan_does_not_name_the_object_or_is_not_whole(self) -> None:
        whole = self.refresh_plan()
        replies = {
            "no drift": {name: value for name, value in whole.items() if name != "resource_drift"},
            "another object": whole | {"resource_drift": [self.drift()[0] | {"change": {"actions": ["delete"], "before": {"id": "sg-9"}}}]},
            "an update": whole | {"resource_drift": [self.drift()[0] | {"change": {"actions": ["update"], "before": {"id": "sg-1"}}}]},
            "not complete": whole | {"complete": False},
            "only a format version": {"format_version": "1.2"},
            "a plan that changes a resource": whole | {"resource_changes": self.whole_plan()["resource_changes"]},
        }
        for label, reply in replies.items():
            self.shown_refresh = json.dumps(reply)
            with self.subTest(label), self.assertRaisesRegex(WrapperError, "^no confirmation code: .*does not show the whole plan"):
                terraform_wrapper.save_plan(self.run_binding, SETTINGS, "destroy")
            self.assertFalse((self.plans / "destroy.tfplan").exists())


class PartialPlanTest(ApplyCase):
    """T5. The checks of an apply read the JSON of the saved plan, so a JSON that is not the whole plan is refused before any change."""

    def partial_plans(self) -> dict[str, dict[str, Any]]:
        whole = self.whole_plan()
        some = {name: value for name, value in whole.items() if name != "resource_changes"}
        first = whole["resource_changes"][0]
        return {
            "only a format version": {"format_version": "1.2"},
            "no resource changes": some,
            "resource changes that are no list": whole | {"resource_changes": None},
            "a change short": whole | {"resource_changes": whole["resource_changes"][:-1]},
            "a change of another form": whole | {"resource_changes": [*whole["resource_changes"], {"address": HOST}]},
            "not complete": whole | {"complete": False},
            "errored": whole | {"errored": True},
            "no word on errors": {name: value for name, value in whole.items() if name != "errored"},
            "no planned values": {name: value for name, value in whole.items() if name != "planned_values"},
            "a prior state with no format": whole | {"prior_state": {"values": whole["prior_state"]["values"]}},
            "neither resource changes nor a prior state": {name: value for name, value in some.items() if name != "prior_state"},
            "no word on a resource of the state": whole | {"prior_state": {"format_version": "1.0"}, "resource_changes": whole["resource_changes"][1:]},
            "an empty action list": whole | {"resource_changes": [first | {"change": {"actions": []}}, *whole["resource_changes"][1:]]},
            "an action that Terraform does not write": whole
            | {"resource_changes": [first | {"change": {"actions": ["keep"]}}, *whole["resource_changes"][1:]]},
            "actions that are no list": whole | {"resource_changes": [first | {"change": {"actions": "no-op"}}, *whole["resource_changes"][1:]]},
            "no change for a planned output": whole | {"planned_values": whole["planned_values"] | {"outputs": {"heavy_memory_mib": {"value": 1}}}},
            "an output change with no action": whole | {"output_changes": {"heavy_memory_mib": {"actions": []}}},
        }

    def test_no_apply_starts_and_no_intent_is_written_on_a_plan_that_is_not_whole(self) -> None:
        applied: list[str] = []
        self.on_apply = lambda: applied.append("applied")
        for label, plan in self.partial_plans().items():
            self.shown_plan = json.dumps(plan)
            with self.subTest(label), self.assertRaisesRegex(WrapperError, "^refused before any change: .*does not show the whole plan.*save a new plan$"):
                self.apply()
            self.assertFalse(self.intent_is_there())
        self.assertEqual([], applied)

    def test_no_confirmation_code_is_given_for_a_plan_that_is_not_whole(self) -> None:
        self.shown_plan = json.dumps({"format_version": "1.2"})
        with self.assertRaisesRegex(WrapperError, "^no confirmation code: .*does not show the whole plan"):
            terraform_wrapper.save_plan(self.run_binding, SETTINGS, "apply")

    def test_the_whole_plan_of_nothing_on_an_empty_state_is_read_as_terraform_writes_it(self) -> None:
        """Terraform 1.16 leaves ``resource_changes`` and ``prior_state`` out of a plan that changes nothing on a state that holds nothing."""
        self.resources, self.creates = [], []
        self.write_state()
        local_state.seal(self.state_folder)
        empty = {name: value for name, value in self.whole_plan().items() if name not in ("resource_changes", "prior_state")}
        self.shown_plan = json.dumps(empty | {"applyable": False, "planned_values": {"root_module": {}}})
        self.assertEqual(0, self.apply())

    def test_each_form_in_which_terraform_names_a_resource_of_the_state_is_read(self) -> None:
        """Terraform 1.16 names a resource that a ``moved`` block renames by its new address and its earlier one, an object that it keeps beside its
        replacement by its deposed key, a data source that it reads during the apply with the mode ``data``, and each output with its own actions."""
        moved = "module.host[0].aws_iam_role.renamed"
        self.resources.append(host() | {"deposed_key": "0a1b2c3d"})
        self.resources.append(host("i-0bbb"))
        self.write_state()
        document = json.loads((self.state_folder / local_state.STATE_NAME).read_text())
        document["resources"][1]["instances"][0]["deposed"] = "0a1b2c3d"
        (self.state_folder / local_state.STATE_NAME).write_text(json.dumps(document))
        local_state.seal(self.state_folder)
        self.creates = []
        plan = self.whole_plan()
        plan["resource_changes"][0] |= {"address": moved, "previous_address": ROLE}
        plan["resource_changes"][1] |= {"deposed": "0a1b2c3d", "change": plan["resource_changes"][1]["change"] | {"actions": ["delete"]}}
        plan["resource_changes"].append({"address": "data.aws_vpc.default", "mode": "data", "type": "aws_vpc", "change": {"actions": ["read"]}})
        plan["prior_state"]["values"]["root_module"]["resources"][0]["address"] = moved
        planned = [item | {"address": moved} if item["address"] == ROLE else item for item in plan["planned_values"]["root_module"]["resources"]]
        plan |= {"planned_values": {"root_module": {"resources": planned}, "outputs": {"o": {"value": 1}}}, "output_changes": {"o": {"actions": ["update"]}}}
        self.shown_plan = json.dumps(plan)
        self.assertEqual(0, self.apply())
        before = plan["resource_changes"][2]["change"]["before"]
        for actions in (["update"], ["delete", "create"], ["create", "delete"]):
            plan["resource_changes"][2]["change"] = {"actions": actions, "before": before}
            self.shown_plan = json.dumps(plan)
            with self.subTest(actions=actions):
                self.assertEqual(0, self.apply())
        # Review 4. The actions agree with the state before: an object that the state holds is never created, and Terraform never forgets one.
        for label, change in (
            ("a create of an object that the state holds", {"actions": ["create"], "before": before}),
            ("a create with no state before, at the address of an object that the state holds", {"actions": ["create"], "before": None}),
            ("an object that Terraform forgets", {"actions": ["forget"], "before": before}),
            ("an update with no state before", {"actions": ["update"]}),
        ):
            plan["resource_changes"][2]["change"] = change
            self.shown_plan = json.dumps(plan)
            with self.subTest(label), self.assertRaisesRegex(WrapperError, "^refused before any change: .*does not show the whole plan.*save a new plan$"):
                self.apply()


class WholeStateReplyTest(ApplyCase):
    """An intent is written or settled only on a whole reply of Terraform: its format version, and exactly the resources that the state file holds."""

    def partial_replies(self) -> dict[str, str]:
        whole = json.loads(self.whole_state())
        fewer = {"root_module": {"resources": whole["values"]["root_module"]["resources"][:-1]}}
        return {
            "empty": "{}",
            "no version": json.dumps({"values": whole["values"]}),
            "a version that is no text": json.dumps(whole | {"format_version": 1}),
            "no values": json.dumps({"format_version": "1.0"}),
            "a resource short": json.dumps(whole | {"values": fewer}),
        }

    def test_no_apply_starts_and_no_intent_is_written_on_a_partial_reply(self) -> None:
        for label, reply in self.partial_replies().items():
            self.shown_state = reply
            with self.subTest(label), self.assertRaisesRegex(WrapperError, "does not show the whole state"):
                self.apply()
            self.assertFalse(self.intent_is_there())
        self.assertEqual([], self.seen_intents)

    def test_the_intent_stays_on_a_partial_reply_after_a_killed_apply_and_no_inventory_is_written(self) -> None:
        self.killed_apply(host())
        for label, reply in self.partial_replies().items():
            self.shown_state = reply
            with self.subTest(label), self.assertRaisesRegex(WrapperError, "does not show the whole state"):
                inventory.write_inventory(Path("binding.json"))
            self.assertTrue(self.intent_is_there())
            self.assertEqual({}, self.created())
            self.assertFalse((self.root / "runs" / self.run_binding.run_id / "inventory.json").exists())
        self.shown_state = None
        self.assertEqual(self.HOST_ENTRIES, self.owned())

    def test_a_command_that_only_looks_for_the_host_can_stop_it_whatever_else_the_reply_leaves_out(self) -> None:
        self.killed_apply(host())
        self.shown_state = json.dumps({"values": {"root_module": {"resources": [host()]}}})
        self.assertEqual("i-0aaa", host_module.instance_id(terraform_wrapper.state_json(self.run_binding, SETTINGS)))
        self.assertTrue(self.intent_is_there())
        self.shown_state = "{}"
        with self.assertRaisesRegex(host_module.HostError, "does not hold exactly one host instance"):
            host_module.instance_id(terraform_wrapper.state_json(self.run_binding, SETTINGS))

    def test_a_partial_reply_after_a_failed_apply_hides_no_error_and_keeps_the_intent(self) -> None:
        def apply() -> None:
            self.shown_state = "{}"
            self.ends(host(), error=WrapperError("terraform apply failed"))()

        self.on_apply = apply
        with self.assertRaisesRegex(WrapperError, "^terraform apply failed$"):
            self.apply()
        self.assertTrue(self.intent_is_there())

    def test_the_whole_reply_of_an_empty_state_and_of_each_form_of_address_is_read(self) -> None:
        self.resources = []
        self.write_state()
        local_state.seal(self.state_folder)
        self.assertEqual([], managed_resources(terraform_wrapper.shown_state(self.run_binding)))
        data = {"mode": "data", "type": "aws_vpc", "name": "default", "instances": [{"attributes": {"id": "vpc-1"}}]}
        keyed = {"module": "module.roles[0]", "mode": "managed", "type": "aws_iam_role", "name": "workload"}
        instances = [{"index_key": "bronze", "attributes": {"id": "b"}}, {"index_key": 1, "attributes": {"id": "c"}, "deposed": "0a1b"}]
        document = {"version": 4, "serial": 9, "lineage": "line", "resources": [data, keyed | {"instances": instances}]}
        (self.state_folder / local_state.STATE_NAME).write_text(json.dumps(document))
        addresses = ['module.roles[0].aws_iam_role.workload["bronze"]', "module.roles[0].aws_iam_role.workload[1]"]
        self.resources = [resource(addresses[0], "b"), resource(addresses[1], "c"), resource("data.aws_vpc.default", "vpc-1") | {"mode": "data"}]
        self.assertEqual(addresses, [item["address"] for item in managed_resources(terraform_wrapper.shown_state(self.run_binding))])


class ErroredStateNotKeptTest(ApplyCase):
    """The newer state that Terraform left cannot be moved into the recovery folder."""

    def setUp(self) -> None:
        super().setUp()
        self.enterContext(mock.patch.object(local_state, "keep_errored", side_effect=self.keep))
        self.fails = False

    def keep(self, source: Path, folder: Path) -> None:
        if self.fails:
            raise OSError("disk full")

    def test_after_a_failed_apply_the_applys_own_error_is_raised_and_the_second_one_is_in_the_private_note(self) -> None:
        for backend in ("environment", "local"):
            with self.subTest(backend=backend):
                self.fails = False
                self.run_binding = replace(self.run_binding, backend=backend)

                def apply() -> None:
                    self.fails = True
                    raise WrapperError("terraform apply failed")

                self.on_apply = apply
                with self.assertRaisesRegex(WrapperError, "^terraform apply failed$"):
                    self.apply()
                note = self.root / "runs" / self.run_binding.run_id / "raw" / "errored_state_not_kept.txt"
                self.assertIn("OSError", note.read_text())
                note.unlink()

    def test_with_no_apply_error_the_failure_to_keep_it_is_raised(self) -> None:
        for backend in ("environment", "local"):
            self.fails = False
            with (
                self.subTest(backend=backend),
                self.assertRaisesRegex(OSError, "disk full"),
                terraform_wrapper.state_session(replace(self.run_binding, backend=backend), "test"),
            ):
                self.fails = True

    def test_an_approved_plan_copy_that_cannot_be_removed_hides_no_apply_error(self) -> None:
        self.on_apply = self.ends(error=WrapperError("terraform apply failed"))
        real = Path.unlink

        def unlink(path: Path, missing_ok: bool = False) -> None:
            if path.name.startswith("approved_"):
                raise OSError("read-only")
            real(path, missing_ok=missing_ok)

        with mock.patch.object(Path, "unlink", unlink), self.assertRaisesRegex(WrapperError, "^terraform apply failed$"):
            self.apply()


class UnfinishedResourceTest(ApplyCase):
    """The inventory of a run whose state named a host's parts late, or holds a resource with no service ID."""

    def test_a_host_that_was_recorded_without_its_parts_gets_them_from_the_state_of_the_inventory(self) -> None:
        self.on_apply = self.ends(resource(HOST, "i-0aaa", root_block_device=[], primary_network_interface_id=None), error=WrapperError("failed"))
        with self.assertRaises(WrapperError):
            self.apply()
        self.assertEqual({HOST: "i-0aaa"}, self.created())
        self.assertEqual([HOST], [entry["address"] for entry in self.listed()["created"]])
        self.resources[-1] = host()
        self.write_state()
        local_state.seal(self.state_folder)
        for _ in range(2):
            self.assertEqual(self.HOST_ENTRIES, self.owned())

    def test_the_parts_of_a_host_go_with_it(self) -> None:
        self.on_apply = self.ends(host())
        self.apply()
        self.assertEqual(self.HOST_ENTRIES, self.owned())
        self.resources[-1] = host("i-0bbb")
        self.write_state()
        local_state.seal(self.state_folder)
        found = self.listed()
        self.assertEqual([], found["created"])
        self.assertEqual({ROLE: "example_host", HOST: "i-0bbb"}, {entry["address"]: entry["service_id"] for entry in found["not_created_by_this_run"]})

    def test_a_resource_with_no_id_is_named_as_unfinished_and_the_teardown_is_refused_with_the_way_out(self) -> None:
        self.on_apply = self.ends(host(), resource(GROUP, None), error=WrapperError("terraform apply failed"))
        with self.assertRaises(WrapperError):
            self.apply()
        found = self.listed()
        self.assertEqual([{"address": GROUP, "type": "aws_security_group", "service_id": ""}], found["unfinished"])
        self.assertNotIn(GROUP, [entry["address"] for entry in [*found["created"], *found["not_created_by_this_run"]]])
        with self.assertRaisesRegex(teardown.TeardownRefused, "no service ID.*save a new plan and apply it.*make teardown-plan"):
            teardown.plan_teardown(mock.Mock(), SETTINGS, self.run_binding)
        # The way out: an apply that makes the resource anew gives it an ID, and the run is proven to have created it.
        self.creates = [GROUP]
        self.on_apply = lambda: (self.resources.pop(), self.ends(resource(GROUP, "sg-1"))())[1]
        self.apply()
        found = self.listed()
        self.assertEqual([], found["unfinished"])
        self.assertIn((GROUP, "sg-1"), [(entry["address"], entry["service_id"]) for entry in found["created"]])

    def test_a_host_with_no_id_is_refused_by_the_commands_that_need_the_instance(self) -> None:
        self.resources.append(resource(HOST, None))
        with self.assertRaisesRegex(host_module.HostError, "does not hold exactly one host instance"):
            host_module.instance_id(json.loads(self.whole_state()))


if __name__ == "__main__":
    unittest.main()
