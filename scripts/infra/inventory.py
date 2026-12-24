"""Record the service ID of every resource this run created.

Run from the repository root under the project profile in ``.env``:

``.venv/bin/python -m scripts.infra.inventory``

It reads the run's Terraform state from its bound backend and writes ``runs/<RUN_ID>/inventory.json``: one entry for
each resource that an applied plan of this run created and the state still holds, with its address, type and service ID, one for the run's own short-lived
bucket, one for the host's Tailscale device, the managed resources this run did not create, the unfinished ones, which have no service ID and stop a
teardown, and the items the owner authorized to retain.
Resources without tags are listed like any other, because the list comes from the creation record beside the state and from the state. A creation record
that a stopped apply of any run left incomplete is completed first.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from scripts.held_output import show_error
from scripts.infra.created import DEVICE_FILE, device_entries, run_inventory
from scripts.infra.local_state import LocalStateError
from scripts.infra.state_bootstrap import DEFAULT_BINDING, RunBinding
from scripts.infra.strict_reply import is_file, read_json
from scripts.infra.terraform_wrapper import FixedWrapperError, WrapperError, load_run, settled_state
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.output_file import replace_owned_file
from scripts.operator_output import operator_command
from scripts.project_config import ROOT, ConfigurationError, load_configuration


def read_record(path: Path, what: str, kind: type, absent: Any) -> Any:
    """The strict UTF-8 JSON record at ``path``, or ``absent`` when there is no such file. A record of another form is refused with a fixed text."""
    if not is_file(path):
        return absent
    return read_json(path, lambda: FixedWrapperError(f"the {what} of the run is not strict UTF-8 JSON of its expected form, so it was not used"), kind)


def write_inventory(binding: Path) -> Path:
    return write_run_inventory(load_run(binding), load_configuration())


def write_run_inventory(run: RunBinding, configuration: dict[str, str]) -> Path:
    folder = ROOT / "runs" / run.run_id
    folder.mkdir(parents=True, exist_ok=True)
    retained_file = folder / "retained.json"
    retained = read_record(retained_file, "record of retained items", list, [])
    state, recorded = settled_state(run, configuration)
    created, not_created, unfinished = run_inventory(recorded, state, run)
    device_file = folder / DEVICE_FILE
    created += device_entries(created, read_record(device_file, "record of the host's Tailscale device", dict, None))
    inventory = {
        "run_id": run.run_id,
        "commit": run.commit,
        "created": created,
        "not_created_by_this_run": not_created,
        "unfinished": unfinished,
        "authorized_retained": retained,
    }
    target = folder / "inventory.json"
    replace_owned_file(target, json.dumps(inventory, indent=2) + "\n", state_root=folder, mode=0o644)
    return target


@operator_command
def main() -> int:
    """Write the inventory, print its size and return a non-zero code on a failure."""
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--binding", type=Path, default=DEFAULT_BINDING, help="the run binding file; the default is runs/run_binding.json")
    try:
        target = write_inventory(parser.parse_args().binding)
    except (ConfigurationError, WrapperError, LocalStateError) as error:
        return show_error(error)
    try:
        inventory = read_record(target, "inventory", dict, {})
    except FixedWrapperError as error:
        return show_error(error)
    counts = f"{len(inventory['created'])} created resources and {len(inventory['authorized_retained'])} retained items"
    if inventory["unfinished"]:
        counts += f" and {len(inventory['unfinished'])} unfinished resources with no service ID"
    sys.stdout.write(f"run {inventory['run_id']}: {counts} recorded in {target.relative_to(ROOT)}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
