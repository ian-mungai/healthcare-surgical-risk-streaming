"""The one judge of Terraform's JSON of a saved plan: the infrastructure plan, its apply, the destroy plan, the teardown and the storage plan all use it.

Every object of the reply and of the state gets one verdict from the table below. An object that no row names is refused, and so is the whole reply. What
the JSON does not say is never read as "nothing changes".

| Plan | In the state | In the planned result | Actions | Deleted outside | Owner | Another run in the state | Verdict |
| --- | --- | --- | --- | --- | --- | --- | --- |
| any | yes | no | none | yes | this run, nobody | any | accept |
| any | yes | no | none | yes | another run | any | other run |
| any | yes | no | delete | no | this run, nobody | any | accept |
| any | yes | no | delete | no | another run | any | other run |
| apply | yes | yes | no-op, update | no | any | any | accept |
| apply | yes | yes | replace | no | this run, nobody | no | accept |
| apply | yes | yes | replace | no | this run, nobody | yes | other run |
| apply | yes | yes | replace | no | another run | any | other run |
| apply | no | yes | create | no | nobody | no | accept |
| apply | no | yes | create | no | nobody | yes | other run |

Plan: ``destroy`` for a destroy plan and ``apply`` for any other. In the state: the whole state that the command read under its lock holds the object,
found by the type, the service ID and the deposed key that the change names as its state before; Terraform names the object of a pending ``moved`` block
only by its new address, and an object that it keeps beside its replacement is a second object of its address. In the planned result: the change is for
the current object of an address that the planned values hold. Actions: ``none`` when no change names the object, ``replace`` for a delete and a create in
either order, and ``other`` for any other list, for a create that names a state before and for any other action that names none. Deleted outside: the
``resource_drift`` of an apply plan names the object with the action delete. The pinned Terraform writes no drift into a destroy plan and leaves such an
object out of it, so for a destroy plan the word comes from the refresh-only plan that was saved with it (``deleted_outside``) and a destroy reply that
holds such a drift is not whole. Owner: the run that the creation record names for the address and the service ID of the object. Another run in the state:
the record names a resource of another run that the state holds.

``other run`` refuses with the advice to use that run's binding: no run deletes or replaces what another run created, and no run creates in a state that
another run created in, because each run's teardown refuses what another run created and no command could then destroy that state. No run drops an object of
another run that was deleted outside either: an apply plan creates it again, which is refused as a create already, or, when its configuration has the object
no more, takes it out of the state, and the teardown of its own run would then ask no service about it. Terraform's ``forget`` and ``import`` have no row:
the first leaves a resource in the service that no command destroys, and the second puts one into the state that no run created.

A reply is whole only when, besides a verdict for each object, it holds every member that the pinned Terraform always writes, is complete and without an
error, names each change once in its form, has a change for each object of its prior state and of its planned values and for each output of the planned
values and of the state, and when each word for a deleted object names one object of the state that no change names.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Sequence
from typing import Any

from scripts.infra.created import identifier, identity_of, managed_resources, module_resources

FORMAT_VERSION = re.compile(r"\d+\.\d+")
# The members that the pinned Terraform writes into the JSON of every saved plan. It leaves out ``resource_changes`` and ``prior_state`` when they are empty.
PLAN_MEMBERS = (
    ("format_version", str),
    ("terraform_version", str),
    ("timestamp", str),
    ("planned_values", dict),
    ("configuration", dict),
    ("applyable", bool),
    ("complete", bool),
    ("errored", bool),
)
# The action lists that the pinned Terraform writes for a resource or an output of a saved plan. Any other list, the empty one too, is not its plan.
PLAN_ACTIONS = (["no-op"], ["create"], ["read"], ["update"], ["delete", "create"], ["create", "delete"], ["delete"], ["forget"])
ACTION_NAMES = {
    ("no-op",): "no-op",
    ("update",): "update",
    ("create",): "create",
    ("delete",): "delete",
    ("delete", "create"): "replace",
    ("create", "delete"): "replace",
}
VALUES = {
    "Plan": ("destroy", "apply"),
    "In the state": ("yes", "no"),
    "In the planned result": ("yes", "no"),
    "Actions": ("none", "no-op", "update", "create", "replace", "delete", "other"),
    "Deleted outside": ("yes", "no"),
    "Owner": ("this run", "another run", "nobody"),
    "Another run in the state": ("yes", "no"),
}
ROWS = (
    ("any", "yes", "no", "none", "yes", "this run, nobody", "any", "accept"),
    ("any", "yes", "no", "none", "yes", "another run", "any", "other run"),
    ("any", "yes", "no", "delete", "no", "this run, nobody", "any", "accept"),
    ("any", "yes", "no", "delete", "no", "another run", "any", "other run"),
    ("apply", "yes", "yes", "no-op, update", "no", "any", "any", "accept"),
    ("apply", "yes", "yes", "replace", "no", "this run, nobody", "no", "accept"),
    ("apply", "yes", "yes", "replace", "no", "this run, nobody", "yes", "other run"),
    ("apply", "yes", "yes", "replace", "no", "another run", "any", "other run"),
    ("apply", "no", "yes", "create", "no", "nobody", "no", "accept"),
    ("apply", "no", "yes", "create", "no", "nobody", "yes", "other run"),
)
ACCEPTED, NOT_WHOLE, OTHER_RUN = "accepted", "not whole", "other run"
YES_NO = {True: "yes", False: "no"}
Key = tuple[str, str, str]
# The word of a refresh-only plan for each object that was deleted outside Terraform: its type, service ID and deposed key.
Gone = Sequence[Sequence[str]]


def names_format(document: dict[str, Any]) -> bool:
    """Whether a JSON document of ``terraform show`` names its format version, which each whole one does, also that of an empty state."""
    version = document.get("format_version")
    return isinstance(version, str) and FORMAT_VERSION.fullmatch(version) is not None


def verdict(facts: Sequence[str]) -> str:
    """The table's verdict for one object, whose facts are given in the order of the table's columns: ``accept``, ``other run`` or ``refuse``."""
    if not all(fact in known for fact, known in zip(facts, VALUES.values(), strict=True)):
        return "refuse"
    return next((row[-1] for row in ROWS if all(cell == "any" or fact in cell.split(", ") for cell, fact in zip(row, facts, strict=False))), "refuse")


def is_whole(document: dict[str, Any]) -> bool:
    """Whether a plan document holds every member that the pinned Terraform always writes, is complete and names no error."""
    members = all(isinstance(document.get(name), kind) for name, kind in PLAN_MEMBERS)
    return members and names_format(document) and document["complete"] and not document["errored"]


def drift_deletes(reply: dict[str, Any]) -> list[Key] | None:
    """The type, service ID and deposed key of each managed object that the reply's drift names as deleted, or ``None`` for a drift of another form."""
    drift = reply.get("resource_drift", [])
    if not isinstance(drift, list):
        return None
    deleted = [entry for entry in drift if entry["mode"] == "managed" and entry["change"]["actions"] == ["delete"]]
    keys = [(entry["type"], str(entry["change"]["before"].get("id") or ""), entry.get("deposed", "")) for entry in deleted]
    return keys if all(isinstance(text, str) for key in keys for text in key) else None


def deleted_outside(reply: dict[str, Any]) -> list[list[str]] | None:
    """What the JSON of a saved refresh-only plan says was deleted outside Terraform: the type, service ID and deposed key of each such managed object.
    ``None`` for a reply that is not a whole refresh-only plan, which changes no resource."""
    try:
        keys = drift_deletes(reply) if is_whole(reply) and not reply.get("resource_changes") else None
    except KeyError, TypeError, AttributeError:
        return None
    return None if keys is None else [list(key) for key in keys]


def object_verdicts(plan: dict[str, Any], state: dict[str, Any], created: list[dict[str, str]], run_id: str, destroys: bool, gone: Gone) -> list[str] | None:
    """The verdict of each object of the plan and of the state, or ``None`` for a reply that is not whole whatever its objects are."""
    changes, prior, outputs = plan.get("resource_changes", []), plan.get("prior_state", {}), plan.get("output_changes", {})
    if not is_whole(plan) or not isinstance(changes, list) or not isinstance(outputs, dict) or ("prior_state" in plan and not names_format(prior)):
        return None
    shown = {*plan["planned_values"].get("outputs", {}), *state.get("values", {}).get("outputs", {})}
    if not shown <= outputs.keys() or not all(change["actions"] in PLAN_ACTIONS for change in outputs.values()):
        return None
    planned = {item["address"] for item in module_resources(plan["planned_values"].get("root_module", {})) if item["mode"] == "managed"}
    held: dict[Key, list[str]] = {}
    for item in managed_resources(state):
        held.setdefault((item["type"], identifier(item), item.get("deposed_key", "")), []).append(item["address"])
    drifted, words = drift_deletes(plan), [tuple(word) for word in gone]
    if drifted is None or (destroys and drifted) or not all(len(word) == 3 and all(isinstance(text, str) for text in word) for word in words):
        return None
    deleted: Counter[tuple[str, ...]] = Counter([*drifted, *words])
    owners = {identity_of(found): found["run_id"] for found in created}
    shared = "yes" if any(owner != run_id for owner in owners.values()) else "no"
    verdicts: list[str] = []

    def judge_object(key: Key | None, address: str | None, in_result: bool, actions: str) -> None:
        outside = key is not None and deleted[key] > 0
        if key is not None and outside:
            deleted[key] -= 1
        owner = owners.get((address, key[1])) if key is not None and address is not None else None
        who = "nobody" if owner is None else "this run" if owner == run_id else "another run"
        verdicts.append(verdict(("destroy" if destroys else "apply", YES_NO[address is not None], YES_NO[in_result], actions, YES_NO[outside], who, shared)))

    seen: set[tuple[str, str]] = set()
    named: set[tuple[str, str]] = set()
    for change in changes:
        deposed, actions, before = change.get("deposed", ""), change["change"]["actions"], change["change"].get("before")
        texts = [change["address"], change.get("previous_address", ""), change["type"], change["mode"], deposed]
        if actions not in PLAN_ACTIONS or not all(isinstance(text, str) for text in texts) or (texts[0], deposed) in seen:
            return None
        seen.add((texts[0], deposed))
        if change["mode"] != "managed":
            continue
        named |= {(address, deposed) for address in texts[:2]}
        name = ACTION_NAMES.get(tuple(actions), "other")
        key = None if before is None else (change["type"], str(before.get("id") or ""), deposed)
        addresses = held.get(key, []) if key is not None else []
        address = next((found for found in addresses if found in texts[:2]), addresses[0] if addresses else None)
        if address is not None:
            addresses.remove(address)
        judge_object(key, address, not deposed and texts[0] in planned, name if (name == "create") == (before is None) else "other")
    for key, addresses in held.items():
        for address in addresses:
            judge_object(key, address, False, "none")
    objects = {(item["address"], item.get("deposed_key", "")) for item in managed_resources(prior)} | {(address, "") for address in planned}
    return verdicts if objects <= named and not any(deleted.values()) else None


def judge(plan: dict[str, Any], state: dict[str, Any], created: list[dict[str, str]], run_id: str, *, destroys: bool, gone: Gone = ()) -> str:
    """Judge Terraform's JSON of a saved plan against the whole ``state`` that the command holds and the creation record's ``created`` entries.

    Returns ``ACCEPTED``, ``NOT_WHOLE`` when the reply is not the whole plan for the state or holds an object that the table refuses, or ``OTHER_RUN``
    when a whole plan deletes, replaces or drops what another run created or creates beside it. ``gone`` is the word of a refresh-only plan for a destroy
    plan."""
    try:
        verdicts = object_verdicts(plan, state, created, run_id, destroys, gone)
    except KeyError, TypeError, AttributeError, ValueError:
        return NOT_WHOLE
    if verdicts is None or "refuse" in verdicts:
        return NOT_WHOLE
    return OTHER_RUN if "other run" in verdicts else ACCEPTED
