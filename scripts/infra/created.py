"""The record of what each run created in an environment's state, completed after each apply of an approved plan, and the inventory built from it.

The record is one document beside the state file, which every run and checkout of the environment shares. ``created`` names each resource that an apply
is proven to have created and that the state still holds, with the run that applied. ``intent`` is what an apply is about to create and what the state
held, written before the apply. An entry counts as created only with that proof: the plan creates it, its identity (its address and service ID) was not in
the state before the apply and is in the state now. An entry whose identity the state no longer holds leaves the record, so a resource that another run
makes later at the same address and under the same name is never the first run's. The one exception is a resource that a ``moved`` block renamed: its entry
keeps its run and takes the new address (``moved_entry``). A resource that was already in the state, a permanent bucket and a bucket this run did not
create are never listed as created, so the teardown cannot be given them as a target. A managed resource with no service ID, which a failed create can
leave, is listed as unfinished: no service can be asked about it, so the teardown refuses it.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Collection
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from scripts.infra.strict_reply import is_file, read_json
from scripts.ingestion.output_file import replace_owned_file

BUCKET_ADDRESS = "project bucket"
DEVICE_FILE = "tailscale_device.json"
RECORD_FILE = "creation_record.json"
OLDER_RECORD_FILE = "created.json"
DEVICE_TYPE = "tailscale_device"
HOST_PARTS = (("root volume", "aws_ebs_volume"), ("network interface", "aws_network_interface"))
ENTRY_FIELDS = ("address", "type", "service_id", "run_id")
Identity = tuple[str, str]


@dataclass(frozen=True)
class Intent:
    """What an apply is about to create, the address and service ID of each managed resource in the state before it, the run that applies and the
    configuration folder that its Terraform works in, where Terraform leaves a state that it cannot save."""

    run_id: str
    configuration: str
    creates: list[str]
    before: list[list[str]]


@dataclass(frozen=True)
class Record:
    """What the runs of an environment created and its state still holds, and the intent of an apply whose creations the record does not hold yet."""

    created: list[dict[str, str]]
    intent: Intent | None = None


def module_resources(module: dict[str, Any]) -> list[dict[str, Any]]:
    found = list(module.get("resources", []))
    for child in module.get("child_modules", []):
        found += module_resources(child)
    return found


def managed_resources(state: dict[str, Any]) -> list[dict[str, Any]]:
    return [item for item in module_resources(state.get("values", {}).get("root_module", {})) if item["mode"] == "managed"]


def entry(address: str, kind: str, service_id: object) -> dict[str, str]:
    return {"address": address, "type": kind, "service_id": str(service_id)}


def identifier(item: dict[str, Any]) -> str:
    """The service ID of a resource in the state, or an empty text when a failed create left none."""
    return str(item["values"].get("id") or "")


def identity_of(found: dict[str, str]) -> Identity:
    return found["address"], found["service_id"]


def held_resources(state: dict[str, Any]) -> dict[Identity, dict[str, Any]]:
    """Each managed object of the state that has a service ID, by its identity. An object that Terraform keeps beside its replacement has the same address
    and its own ID."""
    return {(item["address"], identifier(item)): item for item in managed_resources(state) if identifier(item)}


def intent_of(run_id: str, configuration: Path, plan: dict[str, Any], state: dict[str, Any]) -> Intent:
    """The intent of applying the whole ``plan`` to ``state`` from the configuration folder of the run."""
    creates = sorted({change["address"] for change in plan.get("resource_changes", []) if "create" in change["change"]["actions"]})
    return Intent(run_id, str(configuration), creates, sorted([item["address"], identifier(item)] for item in managed_resources(state)))


def read_record(document: dict[str, Any], refusal: Callable[[], Exception]) -> Record:
    """The record that a document holds, or ``refusal`` when the document has any other form."""
    try:
        created = document["created"]
        intent = None if document["intent"] is None else Intent(**document["intent"])
        texts = [found[name] for found in created for name in ENTRY_FIELDS]
        exact = len(document) == 2 and isinstance(created, list) and all(len(found) == len(ENTRY_FIELDS) for found in created)
        if intent is not None:
            texts += [intent.run_id, intent.configuration, *intent.creates, *(text for address, service_id in intent.before for text in (address, service_id))]
            lists = [intent.creates, intent.before, *intent.before]
            exact = exact and all(isinstance(found, list) for found in lists) and Path(intent.configuration).is_absolute()
    except KeyError, TypeError, ValueError:
        raise refusal() from None
    if not exact or not all(isinstance(text, str) for text in texts):
        raise refusal()
    return Record(created, intent)


def record_at(folder: Path, refusal: Callable[[], Exception]) -> Record:
    """The record beside the state in ``folder``: an empty one when no apply has written it, and ``refusal`` for a file of another form."""
    path = folder / RECORD_FILE
    return read_record(read_json(path, refusal, dict), refusal) if is_file(path) else Record([])


def write_record(folder: Path, record: Record) -> None:
    """Replace the record beside the state in ``folder`` whole, readable by its owner alone. The caller holds the lock of the state folder."""
    document = {"created": record.created, "intent": None if record.intent is None else asdict(record.intent)}
    replace_owned_file(folder / RECORD_FILE, json.dumps(document, indent=2) + "\n", state_root=folder, mode=0o600)


def moved_entry(found: dict[str, str], record: Record, state: dict[str, Any]) -> dict[str, str] | None:
    """The entry at the new address of its resource, or ``None`` when the state does not prove that it moved: exactly one managed object has its type and
    service ID, no other entry has them, and the pending apply does not create at that address, where a service ID that is a name can be a new resource."""
    named = found["type"], found["service_id"]
    addresses = [item["address"] for item in managed_resources(state) if (item["type"], identifier(item)) == named]
    entries = [other for other in record.created if (other["type"], other["service_id"]) == named]
    if len(addresses) != 1 or len(entries) != 1 or (record.intent is not None and addresses[0] in record.intent.creates):
        return None
    return found | {"address": addresses[0]}


def settled(record: Record, state: dict[str, Any]) -> Record:
    """The record for the whole ``state``, with no intent left: each entry whose identity the state still holds, each entry whose resource moved at its new
    address, and an entry under the intent's run for each resource that its apply is proven to have created. A planned create that the state held with no
    service ID and holds with one now is the apply's own: what had no ID named no resource."""
    held = held_resources(state)
    kept = [found if identity_of(found) in held else moved_entry(found, record, state) for found in record.created]
    created = [found for found in kept if found is not None]
    if record.intent is not None:
        known = {(address, service_id) for address, service_id in record.intent.before} | {identity_of(found) for found in created}
        created += [
            entry(address, item["type"], service_id) | {"run_id": record.intent.run_id}
            for (address, service_id), item in held.items()
            if address in record.intent.creates and (address, service_id) not in known
        ]
    return Record(sorted(created, key=identity_of))


def with_older(record: Record, older: list[Any], run_id: str, held: Collection[Identity], refusal: Callable[[], Exception]) -> Record:
    """The record with the entries of a run's older record, which lay in the run's folder and named no run, that the state holds and the record does not
    name. ``refusal`` for an older record of another form."""
    wanted = set(held) - {identity_of(found) for found in record.created}
    try:
        added = [{name: found[name] for name in ENTRY_FIELDS[:3]} | {"run_id": run_id} for found in older if identity_of(found) in wanted]
    except KeyError, TypeError:
        raise refusal() from None
    if not all(isinstance(text, str) for found in added for text in found.values()):
        raise refusal()
    return Record(sorted([*record.created, *added], key=identity_of), record.intent)


def host_parts(item: dict[str, Any]) -> list[dict[str, str]]:
    """The entries of the root volume and the network interface that the state names for a host, which a failed create can leave out."""
    volumes = item["values"].get("root_block_device") or [{}]
    parts = (volumes[0].get("volume_id"), item["values"].get("primary_network_interface_id"))
    return [entry(f"{item['address']} {name}", kind, part) for (name, kind), part in zip(HOST_PARTS, parts, strict=True) if part]


def run_inventory(created: list[dict[str, str]], state: dict[str, Any], run: Any) -> tuple[list[dict[str, str]], list[dict[str, str]], list[dict[str, str]]]:
    """What the run created and the state still holds, with its own short-lived bucket, the managed resources it did not create and the unfinished ones,
    which have no service ID. ``created`` is the record's list for every run. The parts of a host come from the state as it is now."""
    held = held_resources(state)
    own = sorted((found for found in created if found["run_id"] == run.run_id and identity_of(found) in held), key=identity_of)
    kept = []
    for found in own:
        item = held[identity_of(found)]
        kept.append(entry(found["address"], item["type"], found["service_id"]))
        if item["type"] == "aws_instance":
            kept += sorted(host_parts(item), key=identity_of)
    if run.removes_bucket:
        kept.append(entry(BUCKET_ADDRESS, "aws_s3_bucket", run.bucket))
    theirs = held.keys() - {identity_of(found) for found in own}
    not_created = [entry(address, held[address, service_id]["type"], service_id) for address, service_id in sorted(theirs)]
    unfinished = sorted((entry(item["address"], item["type"], "") for item in managed_resources(state) if not identifier(item)), key=identity_of)
    return kept, not_created, unfinished


def device_entries(created: list[dict[str, str]], device: dict[str, str] | None) -> list[dict[str, str]]:
    """The entry for the host's Tailscale device, when one is recorded and this run created the host."""
    if device is None or not any(found["type"] == "aws_instance" for found in created):
        return []
    return [entry("tailscale device", DEVICE_TYPE, device["device_id"]) | {"host_name": device["host_name"]}]
