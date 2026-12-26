"""The one judge of plans reads each kind of plan that the pinned Terraform saves, as that Terraform writes it.

Each case saves a real plan with the pinned Terraform, offline, on a configuration that uses only Terraform's built-in provider, and reads Terraform's own
JSON of the plan with Terraform's own JSON of the state that the plan was saved for. The cases cover what the built-in provider gives: each action list, a
module with a count, a key with a space and a quote, a tainted object, an object that Terraform keeps beside its replacement, a ``moved`` block, a
``removed`` block, an ``import`` block, a data source that is read during the apply, a changed and a removed output, and a destroy of nothing. They prove
the form of the plan and never what a cloud provider plans. A plan that forgets a resource and a plan that imports one are read and refused: the table of
the judge has no row for them.

The built-in provider reads no service, so it cannot lose a resource. ``DeletedOutsideFormTest`` proves the form for a resource that was deleted outside
Terraform with the pinned AWS provider against a stand-in on the loopback address that answers "no such entity": no cloud is reached.
"""

from __future__ import annotations

import copy
import http.server
import json
import tempfile
import threading
import unittest
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from scripts.infra.created import Record, intent_of, run_inventory, settled
from scripts.infra.plan_judge import ACCEPTED, NOT_WHOLE, OTHER_RUN, PLAN_ACTIONS, deleted_outside, judge
from scripts.infra.state_bootstrap import RunBinding
from tests.slow.terraform_support import PROVIDERS, Terraform

RUN_ID = "20260101t0000-abcdef"
SECOND_RUN = "20260102t0000-fedcba"

SECONDS = 120
DEPOSED = "0a1b2c3d"
RESOURCES = {
    "plain": 'resource "terraform_data" "plain" {\n  input = var.word\n}\n',
    "keyed": 'resource "terraform_data" "keyed" {\n  for_each = toset(["a b", "c\\"d"])\n  input    = each.key\n}\n',
    "first": (
        'resource "terraform_data" "first" {\n  triggers_replace = var.generation\n  input            = var.generation\n'
        "  lifecycle {\n    create_before_destroy = true\n  }\n}\n"
    ),
    "last": 'resource "terraform_data" "last" {\n  triggers_replace = var.generation\n}\n',
    "module": 'module "inner" {\n  count  = 2\n  source = "./modules/inner"\n}\n',
    "peer": (
        'data "terraform_remote_state" "peer" {\n  backend = "local"\n  config = {\n    path = "${path.module}/peer.tfstate"\n  }\n'
        "  depends_on = [terraform_data.plain]\n}\n"
    ),
    "output": 'output "first" {\n  value = terraform_data.first.id\n}\n',
}
VARIABLES = 'variable "generation" {\n  type    = string\n  default = "1"\n}\nvariable "word" {\n  type    = string\n  default = "x"\n}\n'
MOVED = "moved {\n  from = terraform_data.plain\n  to   = terraform_data.renamed\n}\n"
REMOVED = "removed {\n  from = terraform_data.last\n  lifecycle {\n    destroy = false\n  }\n}\n"
IMPORTED = 'resource "terraform_data" "imported" {}\nimport {\n  to = terraform_data.imported\n  id = "00000000-0000-0000-0000-000000000001"\n}\n'
EXTRA = {"address": "terraform_data.extra", "mode": "managed", "type": "terraform_data", "values": {"id": "extra"}}


class PlanKindsTest(unittest.TestCase):
    def setUp(self) -> None:
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        source = scratch / "source"
        (source / "modules" / "inner").mkdir(parents=True)
        (source / "modules" / "inner" / "main.tf").write_text('resource "terraform_data" "inner" {\n  count = 1\n  input = "y"\n}\n')
        peer = {"version": 4, "terraform_version": "1.16.4", "serial": 1, "lineage": "peer", "outputs": {}, "resources": []}
        (source / "peer.tfstate").write_text(json.dumps(peer))
        self.terraform = Terraform(scratch, source)
        self.configure()
        self.terraform.init()
        self.seen: set[tuple[str, ...]] = set()

    def configure(self, *added: str, without: tuple[str, ...] = (), renamed: bool = False) -> None:
        text = VARIABLES + "".join(block for name, block in RESOURCES.items() if name not in without) + "".join(added)
        if renamed:
            text = text.replace('"terraform_data" "plain"', '"terraform_data" "renamed"').replace("terraform_data.plain]", "terraform_data.renamed]")
        (self.terraform.config / "main.tf").write_text(text)

    def shown(self, *arguments: str) -> dict[str, Any]:
        result = self.terraform.run("show", "-json", *arguments, seconds=SECONDS)
        self.assertEqual(0, result.returncode, result.stderr[-2000:])
        document: dict[str, Any] = json.loads(result.stdout)
        return document

    def plan(
        self, label: str, *arguments: str, destroys: bool = False, verdict: str = ACCEPTED, created: Sequence[dict[str, str]] = (), run_id: str = RUN_ID
    ) -> dict[str, Any]:
        """Save the plan and judge it with the state it was saved for: accepted for that state, or the verdict given, and not whole for a state that holds
        one object more."""
        state = self.shown()
        result = self.terraform.run("plan", "-input=false", "-no-color", *(["-destroy"] if destroys else []), *arguments, "-out=saved.tfplan", seconds=SECONDS)
        self.assertEqual(0, result.returncode, result.stderr[-2000:])
        plan = self.shown("saved.tfplan")
        more = copy.deepcopy(state)
        more.setdefault("values", {}).setdefault("root_module", {}).setdefault("resources", []).append(EXTRA)
        with self.subTest(label):
            self.assertEqual(verdict, judge(plan, state, [*created], run_id, destroys=destroys))
            self.assertEqual(NOT_WHOLE, judge(plan, more, [*created], run_id, destroys=destroys))
        self.seen |= {tuple(change["change"]["actions"]) for change in plan.get("resource_changes", [])}
        return plan

    def apply(self) -> None:
        result = self.terraform.run("apply", "-input=false", "-no-color", "saved.tfplan", seconds=SECONDS)
        self.assertEqual(0, result.returncode, result.stderr[-2000:])

    def keep_beside(self, name: str) -> None:
        """Write into the state file what a failed delete after a replacement leaves: a second object of the resource, with a deposed key."""
        path = self.terraform.config / "terraform.tfstate"
        state = json.loads(path.read_text())
        (resource,) = [item for item in state["resources"] if item["mode"] == "managed" and item["name"] == name and "module" not in item]
        (current,) = resource["instances"]
        kept = copy.deepcopy(current) | {"deposed": DEPOSED}
        kept["attributes"]["id"] = "00000000-0000-0000-0000-00000000000d"
        resource["instances"].append(kept)
        path.write_text(json.dumps(state | {"serial": state["serial"] + 1}))

    def test_each_kind_of_plan_is_whole_for_its_state_and_not_for_a_state_with_one_object_more(self) -> None:
        empty = self.plan("a destroy of nothing", destroys=True)
        self.assertEqual([], [name for name in ("prior_state", "resource_changes", "output_changes") if name in empty])
        self.plan("a create on an empty state, with a data source that is read during the apply")
        self.apply()
        self.assertEqual(0, self.terraform.run("taint", "terraform_data.plain", seconds=SECONDS).returncode)
        self.plan("a tainted object")
        self.apply()
        self.plan("no change")
        self.plan("an update", "-var", "word=z")
        self.plan("a replacement in each order", "-var", "generation=2")
        self.keep_beside("first")
        self.plan("a destroy with an object that is kept beside its replacement", destroys=True)
        kept = self.plan("an object that is kept beside its replacement")
        self.assertIn(DEPOSED, [change.get("deposed") for change in kept["resource_changes"]])
        self.apply()
        self.plan("no refresh", "-refresh=false")
        self.configure(MOVED, renamed=True)
        moved = self.plan("a move")
        self.assertIn("terraform_data.plain", [change.get("previous_address") for change in moved["resource_changes"]])
        self.plan("a destroy with a move that is not applied", destroys=True)
        self.configure(REMOVED, without=("last",))
        self.plan("a resource that Terraform forgets", verdict=NOT_WHOLE)
        self.plan("a destroy of a resource that an apply would forget", destroys=True)
        self.configure(without=("last",))
        self.plan("a delete in a plan that is no destroy plan")
        self.configure(without=("output",))
        self.plan("an output that is removed")
        self.configure(IMPORTED)
        self.plan("an import", verdict=NOT_WHOLE)
        self.configure()
        self.plan("a destroy", destroys=True)
        self.apply()
        self.plan("a destroy after the destroy", destroys=True)
        self.assertEqual({tuple(actions) for actions in PLAN_ACTIONS}, self.seen)

    def test_what_a_run_created_stays_its_own_after_another_run_applied_a_move_of_it(self) -> None:
        """Review 5. The record of two runs through a real move: the entry keeps its run and its service ID and takes the new address."""
        folder = self.terraform.config
        first = intent_of(RUN_ID, folder, self.plan("a create on an empty state"), self.shown())
        self.apply()
        record = settled(Record([], first), self.shown())
        (before,) = [found for found in record.created if found["address"] == "terraform_data.plain"]
        self.configure(MOVED, renamed=True)
        move = self.plan("a move by a second run", created=record.created, run_id=SECOND_RUN)
        second = intent_of(SECOND_RUN, folder, move, self.shown())
        self.apply()
        moved = settled(Record(record.created, second), self.shown())
        expected = before | {"address": "terraform_data.renamed"}
        self.assertEqual({RUN_ID}, {found["run_id"] for found in moved.created})
        self.assertEqual(len(record.created), len(moved.created))
        self.assertIn(expected, moved.created)
        self.plan("a replacement by the second run", "-replace=terraform_data.renamed", verdict=OTHER_RUN, created=moved.created, run_id=SECOND_RUN)
        self.configure(without=("plain", "peer"))
        self.plan("a delete by the second run", verdict=OTHER_RUN, created=moved.created, run_id=SECOND_RUN)
        run = RunBinding(RUN_ID, "c0ffee", "environment", "us-west-2", "example-project", "default", [str(folder / "terraform.tfstate")], "verified")
        listed, others, _ = run_inventory(moved.created, self.shown(), run)
        self.assertIn(("terraform_data.renamed", before["service_id"]), [(found["address"], found["service_id"]) for found in listed])
        self.assertEqual([], others)


NO_SUCH_ENTITY = (
    b'<ErrorResponse xmlns="https://iam.amazonaws.com/doc/2010-05-08/"><Error><Type>Sender</Type><Code>NoSuchEntity</Code>'
    b"<Message>not found</Message></Error><RequestId>00000000-0000-0000-0000-000000000000</RequestId></ErrorResponse>"
)
PROVIDER = """terraform {
  required_providers {
    aws = { source = "hashicorp/aws" }
  }
}
provider "aws" {
  region                      = "us-west-2"
  profile                     = "example"
  shared_config_files         = ["FOLDER/config"]
  shared_credentials_files    = ["FOLDER/credentials"]
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  skip_region_validation      = true
  endpoints {
    iam = "http://127.0.0.1:PORT"
    sts = "http://127.0.0.1:PORT"
  }
}
resource "aws_iam_role" "gone" {
  name               = "example-role"
  assume_role_policy = "{}"
}
"""
STAY = 'resource "terraform_data" "stay" {}\n'
ROLE = {
    "mode": "managed",
    "type": "aws_iam_role",
    "name": "gone",
    "provider": 'provider["registry.terraform.io/hashicorp/aws"]',
    "instances": [{"schema_version": 0, "attributes": {"id": "example-role", "name": "example-role", "assume_role_policy": "{}"}}],
}
STAYS = {
    "mode": "managed",
    "type": "terraform_data",
    "name": "stay",
    "provider": 'provider["terraform.io/builtin/terraform"]',
    "instances": [{"schema_version": 0, "attributes": {"id": "00000000-0000-0000-0000-00000000000a", "input": None, "output": None, "triggers_replace": None}}],
}
ROLE_WORD = ["aws_iam_role", "example-role", ""]
OF_SECOND_RUN = [{"address": "aws_iam_role.gone", "type": "aws_iam_role", "service_id": "example-role", "run_id": SECOND_RUN}]


class NoSuchEntity(http.server.BaseHTTPRequestHandler):
    """The answer of a service for a resource that someone deleted by hand."""

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.send_response(404)
        self.send_header("Content-Type", "text/xml")
        self.send_header("Content-Length", str(len(NO_SUCH_ENTITY)))
        self.end_headers()
        self.wfile.write(NO_SUCH_ENTITY)

    def log_message(self, format: str, *arguments: object) -> None:
        return


class DeletedOutsideFormTest(unittest.TestCase):
    """Review 4. How the pinned Terraform names a resource of the state that was deleted outside it: an apply plan names it as deleted drift, leaves it
    out of the prior state and creates it again. A destroy plan writes no drift and says nothing of it. A refresh-only plan names it as deleted drift and
    changes nothing. The judge accepts the object only on that word."""

    def setUp(self) -> None:
        self.assertTrue(PROVIDERS.is_dir(), "the pinned providers are missing: run make check-terraform")
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), NoSuchEntity)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 30)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        # The provider reads a synthetic profile of the scratch folder alone: the environment of the run names a profile that does not exist.
        (scratch / "config").write_text("[profile example]\nregion = us-west-2\n")
        (scratch / "credentials").write_text("[example]\naws_access_key_id = example\naws_secret_access_key = example\n")
        self.provider = PROVIDER.replace("PORT", str(server.server_address[1])).replace("FOLDER", str(scratch))
        (scratch / "source").mkdir()
        (scratch / "source" / "main.tf").write_text(self.provider + STAY)
        self.terraform = Terraform(scratch, scratch / "source")
        self.terraform.init()

    def hold(self, *resources: dict[str, Any]) -> dict[str, Any]:
        """Write the state file with the given resources and return Terraform's JSON of it."""
        state = {"version": 4, "terraform_version": "1.16.4", "serial": 3, "lineage": "example", "outputs": {}, "resources": list(resources)}
        (self.terraform.config / "terraform.tfstate").write_text(json.dumps(state))
        return self.shown()

    def shown(self, *arguments: str) -> dict[str, Any]:
        result = self.terraform.run("show", "-json", *arguments, seconds=SECONDS)
        self.assertEqual(0, result.returncode, result.stderr[-2000:])
        document: dict[str, Any] = json.loads(result.stdout)
        return document

    def plan(self, *arguments: str) -> dict[str, Any]:
        result = self.terraform.run("plan", "-input=false", "-no-color", *arguments, "-out=saved.tfplan", seconds=SECONDS)
        self.assertEqual(0, result.returncode, result.stderr[-2000:])
        return self.shown("saved.tfplan")

    def test_each_plan_names_the_deleted_resource_in_its_own_form_and_is_accepted_only_on_terraforms_word(self) -> None:
        state = self.hold(ROLE, STAYS)
        self.assertEqual(["aws_iam_role.gone", "terraform_data.stay"], sorted(item["address"] for item in state["values"]["root_module"]["resources"]))

        made_again = self.plan()
        self.assertEqual([("aws_iam_role.gone", ["delete"])], [(entry["address"], entry["change"]["actions"]) for entry in made_again["resource_drift"]])
        self.assertEqual(["terraform_data.stay"], [item["address"] for item in made_again["prior_state"]["values"]["root_module"]["resources"]])
        changes = {change["address"]: change["change"] for change in made_again["resource_changes"]}
        self.assertEqual((["create"], None), (changes["aws_iam_role.gone"]["actions"], changes["aws_iam_role.gone"]["before"]))
        self.assertEqual(ACCEPTED, judge(made_again, state, [], RUN_ID, destroys=False))
        self.assertEqual(OTHER_RUN, judge(made_again, state, OF_SECOND_RUN, RUN_ID, destroys=False))
        no_word = {name: value for name, value in made_again.items() if name != "resource_drift"}
        self.assertEqual(NOT_WHOLE, judge(no_word, state, [], RUN_ID, destroys=False))

        destroy = self.plan("-destroy")
        self.assertNotIn("resource_drift", destroy)
        self.assertEqual(["terraform_data.stay"], [change["address"] for change in destroy["resource_changes"]])
        self.assertEqual(NOT_WHOLE, judge(destroy, state, [], RUN_ID, destroys=True))
        refreshed = self.plan("-refresh-only")
        self.assertNotIn("resource_changes", refreshed)
        self.assertEqual([ROLE_WORD], deleted_outside(refreshed))
        self.assertEqual(ACCEPTED, judge(destroy, state, [], RUN_ID, destroys=True, gone=[ROLE_WORD]))
        self.assertEqual(OTHER_RUN, judge(destroy, state, OF_SECOND_RUN, RUN_ID, destroys=True, gone=[ROLE_WORD]))

    def test_an_apply_plan_whose_configuration_has_the_deleted_resource_no_more_only_drops_it_from_the_state(self) -> None:
        """Review 5. Terraform names it as deleted drift and plans no change for it, so the apply takes it out of the state."""
        state = self.hold(ROLE, STAYS)
        (self.terraform.config / "main.tf").write_text(self.provider.split('resource "aws_iam_role"')[0] + STAY)
        plan = self.plan()
        self.assertEqual([("aws_iam_role.gone", ["delete"])], [(entry["address"], entry["change"]["actions"]) for entry in plan["resource_drift"]])
        self.assertEqual(["terraform_data.stay"], [change["address"] for change in plan["resource_changes"]])
        self.assertEqual(ACCEPTED, judge(plan, state, [], RUN_ID, destroys=False))
        self.assertEqual(OTHER_RUN, judge(plan, state, OF_SECOND_RUN, RUN_ID, destroys=False))

    def test_a_destroy_plan_of_a_state_whose_every_resource_was_deleted_says_nothing_at_all(self) -> None:
        (self.terraform.config / "main.tf").write_text(self.provider)
        state = self.hold(ROLE)
        destroy = self.plan("-destroy")
        self.assertEqual([], [name for name in ("prior_state", "resource_changes", "resource_drift") if name in destroy])
        self.assertEqual(NOT_WHOLE, judge(destroy, state, [], RUN_ID, destroys=True))
        self.assertEqual([ROLE_WORD], deleted_outside(self.plan("-refresh-only")))
        self.assertEqual(ACCEPTED, judge(destroy, state, [], RUN_ID, destroys=True, gone=[ROLE_WORD]))


if __name__ == "__main__":
    unittest.main()
