"""The one table that judges every object of a plan reply: the table in the module's text is the table that the code reads, each row gives its verdict,
no two rows name the same object, and whatever no row names is refused.

Run from the repository root: ``.venv/bin/python -m unittest tests.fast.test_plan_judge``
"""

from __future__ import annotations

import itertools
import unittest
from collections import Counter
from typing import Any

from scripts.infra import plan_judge
from scripts.infra.plan_judge import ACCEPTED, NOT_WHOLE, OTHER_RUN, ROWS, VALUES, deleted_outside, judge, verdict

EXPECTED_VALUES = {
    "Plan": ("destroy", "apply"),
    "In the state": ("yes", "no"),
    "In the planned result": ("yes", "no"),
    "Actions": ("none", "no-op", "update", "create", "replace", "delete", "other"),
    "Deleted outside": ("yes", "no"),
    "Owner": ("this run", "another run", "nobody"),
    "Another run in the state": ("yes", "no"),
}
# One object for each row of the table, and its verdict, written out by hand.
ROW_CASES = (
    (("destroy", "yes", "no", "none", "yes", "nobody", "yes"), "accept"),
    (("apply", "yes", "no", "none", "yes", "another run", "yes"), "other run"),
    (("apply", "yes", "no", "delete", "no", "this run", "yes"), "accept"),
    (("destroy", "yes", "no", "delete", "no", "another run", "no"), "other run"),
    (("apply", "yes", "yes", "update", "no", "another run", "yes"), "accept"),
    (("apply", "yes", "yes", "replace", "no", "nobody", "no"), "accept"),
    (("apply", "yes", "yes", "replace", "no", "this run", "yes"), "other run"),
    (("apply", "yes", "yes", "replace", "no", "another run", "no"), "other run"),
    (("apply", "no", "yes", "create", "no", "nobody", "no"), "accept"),
    (("apply", "no", "yes", "create", "no", "nobody", "yes"), "other run"),
)
REFUSED = {
    "a planned object that the state does not hold, with no change": ("apply", "no", "yes", "no-op", "no", "nobody", "no"),
    "a create of an object that the state holds": ("apply", "yes", "yes", "create", "no", "this run", "no"),
    "an object of the state that the reply does not name": ("apply", "yes", "no", "none", "no", "this run", "no"),
    "an object that a destroy plan keeps": ("destroy", "yes", "yes", "no-op", "no", "this run", "no"),
    "a create in a destroy plan": ("destroy", "no", "yes", "create", "no", "nobody", "no"),
    "a delete of an object that the planned result holds": ("apply", "yes", "yes", "delete", "no", "this run", "no"),
    "a delete of an object that was deleted outside": ("destroy", "yes", "no", "delete", "yes", "this run", "no"),
    "an object that Terraform forgets": ("apply", "yes", "no", "other", "no", "this run", "no"),
    "a new object that a run owns": ("apply", "no", "yes", "create", "no", "this run", "no"),
    "a delete of an object that the state does not hold": ("apply", "no", "no", "delete", "no", "nobody", "no"),
}


def matches(row: tuple[str, ...], facts: tuple[str, ...]) -> bool:
    return all(cell == "any" or fact in cell.split(", ") for cell, fact in zip(row[:-1], facts, strict=True))


class TableTest(unittest.TestCase):
    def test_the_table_in_the_text_of_the_module_is_the_table_that_the_code_reads(self) -> None:
        lines = [[cell.strip() for cell in line.strip().strip("|").split("|")] for line in (plan_judge.__doc__ or "").splitlines() if line.startswith("|")]
        self.assertEqual([*EXPECTED_VALUES, "Verdict"], lines[0])
        self.assertEqual([list(row) for row in ROWS], lines[2:])
        self.assertEqual(EXPECTED_VALUES, VALUES)
        self.assertEqual(len(ROW_CASES), len(ROWS))

    def test_each_row_gives_its_verdict(self) -> None:
        for (facts, expected), row in zip(ROW_CASES, ROWS, strict=True):
            with self.subTest(row):
                self.assertTrue(matches(row, facts))
                self.assertEqual(expected, verdict(facts))

    def test_whatever_no_row_names_is_refused(self) -> None:
        for label, facts in REFUSED.items():
            with self.subTest(label):
                self.assertEqual("refuse", verdict(facts))
        every = list(itertools.product(*EXPECTED_VALUES.values()))
        self.assertEqual({"accept": 31, "other run": 13, "refuse": 628}, dict(Counter(verdict(facts) for facts in every)))

    def test_no_two_rows_name_the_same_object(self) -> None:
        for facts in itertools.product(*EXPECTED_VALUES.values()):
            self.assertLessEqual(sum(matches(row, facts) for row in ROWS), 1, facts)

    def test_a_value_that_the_table_does_not_know_is_refused(self) -> None:
        self.assertEqual("refuse", verdict(("apply", "yes", "yes", "import", "no", "this run", "no")))
        self.assertEqual("refuse", verdict(("refresh", "yes", "no", "delete", "no", "this run", "no")))


WHOLE = {
    "format_version": "1.2",
    "terraform_version": "1.16.4",
    "timestamp": "2026-01-01T00:00:00Z",
    "applyable": False,
    "complete": True,
    "errored": False,
    "configuration": {},
    "planned_values": {"root_module": {}},
}


def drift(kind: str, identifier: str, actions: list[str], *, mode: str = "managed", deposed: str | None = None) -> dict[str, object]:
    entry: dict[str, object] = {"address": f"{kind}.name", "mode": mode, "type": kind}
    entry["change"] = {"actions": actions, "before": {"id": identifier}, "after": None}
    return entry if deposed is None else entry | {"deposed": deposed}


class DeletedOutsideTest(unittest.TestCase):
    """What the JSON of a refresh-only plan says was deleted outside Terraform, as the pinned Terraform writes it (``tests/slow/test_plan_kinds.py``)."""

    def test_the_managed_objects_that_the_drift_names_as_deleted_are_returned(self) -> None:
        reply = WHOLE | {
            "resource_drift": [
                drift("aws_iam_role", "example_host", ["delete"]),
                drift("aws_security_group", "sg-1", ["update"]),
                drift("aws_ami", "ami-1", ["delete"], mode="data"),
                drift("aws_instance", "i-1", ["delete"], deposed="0a1b2c3d"),
            ]
        }
        self.assertEqual([["aws_iam_role", "example_host", ""], ["aws_instance", "i-1", "0a1b2c3d"]], deleted_outside(reply))
        self.assertEqual([], deleted_outside(WHOLE))

    def test_a_reply_that_is_not_whole_gives_no_word(self) -> None:
        cases = {
            "an empty object": {},
            "not complete": WHOLE | {"complete": False},
            "with an error": WHOLE | {"errored": True},
            "no format": {name: value for name, value in WHOLE.items() if name != "format_version"},
            "a drift that is no list": WHOLE | {"resource_drift": {}},
            "a drift entry of another form": WHOLE | {"resource_drift": [{"mode": "managed"}]},
            "a deleted object with no state before": WHOLE | {"resource_drift": [drift("aws_iam_role", "x", ["delete"]) | {"change": {"actions": ["delete"]}}]},
        }
        for label, reply in cases.items():
            with self.subTest(label):
                self.assertIsNone(deleted_outside(reply))


ROLE_ITEM: dict[str, Any] = {"address": "aws_iam_role.name", "mode": "managed", "type": "aws_iam_role", "values": {"id": "example_host"}}
ROLE_WORD = ["aws_iam_role", "example_host", ""]
RUN_ID, SECOND_RUN = "20260101t0000-abcdef", "20260102t0000-fedcba"


def holding(*items: dict[str, Any]) -> dict[str, Any]:
    return {"format_version": "1.0", "values": {"root_module": {"resources": list(items)}}}


class JudgeTest(unittest.TestCase):
    def test_a_planned_object_that_only_a_change_of_a_data_source_names_is_not_named(self) -> None:
        """Review 5. A planned managed object needs a managed change: no other change stands for it."""
        planned = {"planned_values": {"root_module": {"resources": [{"address": "aws_iam_role.name", "mode": "managed", "type": "aws_iam_role"}]}}}
        create = {"address": "aws_iam_role.name", "mode": "managed", "type": "aws_iam_role", "change": {"actions": ["create"], "before": None}}
        self.assertEqual(ACCEPTED, judge(WHOLE | planned | {"resource_changes": [create]}, holding(), [], RUN_ID, destroys=False))
        for label, read in (
            ("its address", {"address": "aws_iam_role.name"}),
            ("its previous address", {"address": "data.aws_ami.name", "previous_address": "aws_iam_role.name"}),
        ):
            change = {"mode": "data", "type": "aws_ami", "change": {"actions": ["read"], "before": None}} | read
            with self.subTest(label):
                self.assertEqual(NOT_WHOLE, judge(WHOLE | planned | {"resource_changes": [change]}, holding(), [], RUN_ID, destroys=False))

    def test_a_missing_object_of_another_run_is_that_runs_in_each_plan(self) -> None:
        """Review 5. Terraform drops such an object from the state, and then its own run asks its service about it no more."""
        state, dropped = holding(ROLE_ITEM), WHOLE | {"resource_drift": [drift("aws_iam_role", "example_host", ["delete"])]}
        for owner, expected in ((None, ACCEPTED), (RUN_ID, ACCEPTED), (SECOND_RUN, OTHER_RUN)):
            created = [{"address": "aws_iam_role.name", "type": "aws_iam_role", "service_id": "example_host", "run_id": owner}] if owner else []
            with self.subTest(owner=owner):
                self.assertEqual(expected, judge(WHOLE, state, created, RUN_ID, destroys=True, gone=[ROLE_WORD]))
                self.assertEqual(expected, judge(dropped, state, created, RUN_ID, destroys=False))

    def test_a_destroy_reply_that_holds_a_deletion_in_its_drift_is_not_whole(self) -> None:
        """Review 5. The pinned Terraform writes no drift into a destroy plan, so the word for a missing object comes from the refresh-only plan alone."""
        dropped = WHOLE | {"resource_drift": [drift("aws_iam_role", "example_host", ["delete"])]}
        self.assertEqual(NOT_WHOLE, judge(dropped, holding(ROLE_ITEM), [], RUN_ID, destroys=True))


if __name__ == "__main__":
    unittest.main()
