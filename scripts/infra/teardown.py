"""Plan and run the guarded teardown of the resources this run created, at the end of the project.

Run from the repository root under the project profile in ``.env``, through ``make``:

``make teardown-plan`` saves the destroy plan and records the approved inventory: every object version and delete
marker under the data prefixes, and the lineage, serial and SHA-256 of the local state file. It refuses when the state
changed while the plan was saved. It prints a confirmation code for the owner. ``make host-destroy CONFIRM=<CODE>`` runs every guard
first and refuses, before any deletion, when one fails:

1. The owner's signed receipt must cover the current evidence of this run and commit, and the approval files that
   were checked must be the files the evidence lists.
2. The saved destroy plan must be the reviewed one, saved for this run's state location.
3. Every delete target must be a resource in this run's inventory and never a bucket. A host that existed before the
   run is refused, and so is any host in a run that was given its host, a host with no recorded Tailscale device and
   a bucket in the inventory that is not a short-lived bucket this run is proven to have created. A target with no service ID is refused too, and so is a
   plan whose JSON is not the whole plan that deletes exactly the objects of the run's whole state (``plan_judge``). An object of the state that the
   plan leaves out is accepted only with the word of the refresh-only plan that the binding of the plan keeps: it was deleted outside Terraform. Each
   such word must name a resource in this run's inventory, so the teardown still asks its service whether it is gone. A plan that deletes what another
   run created, or leaves it out on such a word, is refused.
4. Every entry under the data prefixes must match an approved key and version ID.
5. The local state file must be the state file that the destroy plan was saved for: the same bytes as the approved inventory records, and a seal that
   accepts it.
6. A short-lived bucket this run created must hold nothing else. Terraform's state is never in the bucket. The old state objects that an earlier release
   kept under ``state/`` are the owner's to delete: they are never approved or deleted by any run, they are left alone in a bucket that is kept, and they
   keep a short-lived bucket from being removed.
7. The account in the settings must own the bucket. This is checked first, on every run of the command.

The guards also refuse an approved entry in another bucket or outside the data prefixes. ``make teardown-plan`` writes the inventory again before it saves
the plan, which completes a creation record that a stopped apply left incomplete, and ``make host-destroy`` refuses while one is incomplete.

It then logs the host out of Tailscale and waits until its device has left the network, applies the exact plan bytes it checked under the project lock of
the state folder, seals the state file the apply left and keeps one backup of it, records that stage at once, and only then deletes the approved data
entries by key and version ID. Every delete call names this account as the bucket's expected owner. It removes the empty bucket last when it is a
short-lived one that this run created and this account still owns. A permanent bucket is kept whoever made it, and the record of what is kept names it. The
state file and its backups stay: nothing deletes them. It checks each removal through its service within one deadline, where only the service's own absence
code or the state ``terminated`` counts as gone; a resource with no check is verified only through a parent that is gone. Each finished stage is recorded
by a file rename, so a stopped write leaves the earlier record whole. A second run checks the bucket's owner and does nothing else, while the run holds
nothing: when the state holds a resource that the creation record names as this run's, or an apply of the run was stopped before the record was complete,
the next teardown is a new round with its own plan, approval, evidence and checks. Each round keeps a copy of what it was approved with in its removal
folder, and the folder of an earlier round is kept beside it as ``removal_<NUMBER>``. A new round also checks every removal of the rounds before it whose
checks did not all pass, so no failed check is put away with its round. Until the apply stage is recorded, a rerun runs every guard again. With the
same code it continues its round. Another approval starts a new round, because the apply may have run all the same: after the guards pass, the earlier
round is set aside and its removals are carried. The approval of a round is kept before its record is written, and both before the apply starts. The
command does not recover by itself from an apply whose reply was lost: the state has then moved, the guards refuse before any deletion,
and the owner saves a new destroy plan, exports and verifies the evidence again and runs the command with the new code; the host is not released a second
time. After the apply stage, a rerun finishes the round with the plan, inventory, approved inventory and receipt that the round kept, whatever the run's
folder holds by then, and only with the code that the round started with.
"""

from __future__ import annotations

import contextlib
import hashlib
import itertools
import json
import os
import re
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from scripts.aws_cli import Aws, AwsError
from scripts.evidence.manifest import build_manifest, manifest_problems, manifest_sha256
from scripts.evidence.receipt import receipt_problems, signature_is_valid, trusted_signers
from scripts.held_output import show_error
from scripts.infra import host, strict_reply
from scripts.infra.created import BUCKET_ADDRESS, DEVICE_TYPE, identity_of
from scripts.infra.inventory import write_run_inventory
from scripts.infra.local_state import LocalStateError, identity, managed_identities
from scripts.infra.plan_judge import Gone
from scripts.infra.state_bootstrap import DEFAULT_BINDING, MISSING_BUCKET, RunBinding, bucket_exists, bucket_problem, owned
from scripts.infra.terraform_wrapper import (
    APPLY_TIMEOUT_SECONDS,
    OTHER_RUN,
    PLAN_TIMEOUT_SECONDS,
    WrapperError,
    approved_plan_copy,
    binding_problems,
    close_failed_apply,
    creation_record,
    kept_note,
    load_run,
    read_plan,
    save_plan,
    seal_applied_state,
    shown_state,
    state_session,
    terraform,
    write_private,
)
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.folder import list_folder
from scripts.ingestion.notice import FixedTextError, Problem, Refusal, RefusalCoded, describe_error
from scripts.operator_output import operator_command
from scripts.process import TimeoutExpired
from scripts.project_config import ROOT, ConfigurationError, load_configuration

GONE_DEADLINE_SECONDS = 120
GONE_POLL_SECONDS = 5
CHECK_TIMEOUT_SECONDS = 30
STAGES = ("release", "apply", "purge", "state", "checks")
DATA_PREFIXES = ("landing/", "warehouse/")
EXPORT_FILES = ("manifest.json", "evidence.tar.gz", "receipt.json", "receipt.json.sig")
RAW_DESTROY = "destroy_apply.txt"
APPROVAL_FILES = ("inventory.json", "plans/destroy_binding.json", "teardown/approved_inventory.json")
PARENT_TYPES = {"aws_iam_role_policy": "aws_iam_role"}
LEGACY_STATE_PREFIX = "state/"
PROCESS_TIMEOUT_SECONDS = 10
DESTROYED = re.compile(r"Resources: \d+ added, \d+ changed, (\d+) destroyed")
Target = tuple[str, str, str]


class TeardownRefused(RefusalCoded, RuntimeError):
    """A guard failed before any deletion, or a later check stopped the teardown. Its text can hold a key or an address, so a command shows its type name and
    its codes."""


class FixedTeardownRefused(TeardownRefused, FixedTextError):
    """A teardown refusal whose whole text is fixed advice: constants, a count and the fixed name of a run file that holds the reasons with their keys and
    addresses. A command shows it, with the closed code of each reason when it holds them."""


GUARD_REFUSAL = "refused before any deletion"


def delete_targets(plan: dict[str, Any]) -> list[Target]:
    """The address, type and service ID of every resource the plan deletes."""
    changes = [change for change in plan.get("resource_changes", []) if "delete" in change["change"]["actions"]]
    return [(change["address"], change["type"], str((change["change"].get("before") or {}).get("id", ""))) for change in changes]


def saved_targets(run: RunBinding, approved_plan: Path, gone: Gone) -> list[Target]:
    """The delete targets of the saved destroy plan, from Terraform's own JSON of the checked bytes. A JSON that is not the whole plan, or does not delete
    exactly the objects of the run's whole state, is refused: a target that the guards never saw would be deleted unchecked. ``gone`` is the word that the
    plan's binding keeps for each object that was deleted outside Terraform, which the plan leaves out."""
    partial = f"{GUARD_REFUSAL}: the JSON of the saved destroy plan does not show the whole plan, so it was not used: run make teardown-plan again"
    reply = terraform(run, ["show", "-json", str(approved_plan)], PLAN_TIMEOUT_SECONDS)
    created = creation_record(run).created
    plan, other = read_plan(reply, lambda: FixedTeardownRefused(partial), shown_state(run), created, run.run_id, destroys=True, gone=gone)
    if other:
        raise FixedTeardownRefused(f"{GUARD_REFUSAL}: {OTHER_RUN}")
    return delete_targets(plan)


def target_problems(targets: list[Target], inventory: list[dict[str, str]], run: RunBinding, pre_provisioned: list[str], gone: Gone = ()) -> list[Problem]:
    """Each delete target that this run does not own, each object deleted outside Terraform (``gone``) that its inventory does not name, which no check
    would ask about, and a bucket named for removal that is not this run's own short-lived one."""
    owned = {(entry["type"], entry["service_id"]) for entry in inventory}
    listed = [entry["service_id"] for entry in inventory if entry["address"] == BUCKET_ADDRESS]
    problems: list[Problem] = []
    for address, kind, identifier in targets:
        if kind == "aws_s3_bucket":
            problems.append(Problem(Refusal.TARGET_BUCKET, f"delete target is a bucket, and Terraform manages no bucket: {address}"))
        elif kind == "aws_instance" and not run.provision_host:
            problems.append(Problem(Refusal.TARGET_HOST_NOT_CREATED, f"delete target is a host in a run that did not create its host: {address}"))
        elif kind == "aws_instance" and identifier in pre_provisioned:
            problems.append(Problem(Refusal.TARGET_PRE_PROVISIONED, f"delete target is a host that existed before this run: {address}"))
        elif not identifier:
            problems.append(Problem(Refusal.TARGET_UNFINISHED, f"delete target with no service ID: {address}"))
        elif (kind, identifier) not in owned:
            problems.append(Problem(Refusal.TARGET_OUTSIDE_INVENTORY, f"delete target outside this run's inventory: {address}"))
    problems += [
        Problem(Refusal.TARGET_OUTSIDE_INVENTORY, f"object deleted outside Terraform and outside this run's inventory: {kind} {identifier}")
        for kind, identifier, _ in gone
        if (kind, identifier) not in owned
    ]
    deletes_host = any(kind == "aws_instance" for _, kind, _ in targets)
    if deletes_host and run.provision_host and not any(entry["type"] == DEVICE_TYPE for entry in inventory):
        problems.append(
            Problem(
                Refusal.DEVICE_NOT_RECORDED,
                "the plan deletes a host and the run has no record of its Tailscale device: run make host-start or make host-up first",
            )
        )
    if listed != ([run.bucket] if run.removes_bucket else []):
        problems.append(Problem(Refusal.BUCKET_NOT_CREATED, "the bucket in this run's inventory is not a short-lived bucket that this run created"))
    return problems


def bucket_entry_problems(bucket: str, entries: list[dict[str, Any]], approved: list[list[str]]) -> list[Problem]:
    """Each data object version or delete marker in the bucket with no approved bucket, key and version ID match."""
    allowed = {(item[0], item[1], item[2]) for item in approved}
    problems: list[Problem] = []
    for entry in entries:
        if entry["VersionId"] in ("", "null"):
            problems.append(Problem(Refusal.ENTRY_NO_VERSION, f"{bucket}: entry with no version ID: {entry['Key']}"))
        elif (bucket, entry["Key"], entry["VersionId"]) not in allowed:
            problems.append(Problem(Refusal.ENTRY_NOT_APPROVED, f"{bucket}: entry outside the approved inventory: {entry['Key']}"))
    return problems


def bucket_entries(aws: Aws, bucket: str) -> list[dict[str, Any]]:
    listing = aws.call("s3api", "list-object-versions", "--bucket", bucket)
    return [*listing.get("Versions", []), *listing.get("DeleteMarkers", [])]


def classify_entries(entries: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The bucket's entries as data and as everything else. Only the data prefixes hold data."""
    data = [entry for entry in entries if entry["Key"].startswith(DATA_PREFIXES)]
    return data, [entry for entry in entries if entry not in data]


def other_entry_problems(other: list[dict[str, Any]], run: RunBinding) -> list[Problem]:
    """Entries that are not data are never approved or deleted, and they stop the teardown.

    The old Terraform state objects under ``state/`` belong to the owner: in a bucket that is kept they are left alone and are no problem. In a bucket
    that the teardown removes they are a problem, because it cannot be removed while they are in it.
    """
    keys = sorted({entry["Key"] for entry in other})
    if not run.removes_bucket:
        keys = [key for key in keys if not key.startswith(LEGACY_STATE_PREFIX)]
    return [Problem(Refusal.ENTRY_OUTSIDE_DATA, f"bucket: entry outside the data prefixes, kept for the owner to delete: {key}") for key in keys]


def owner_problem(aws: Aws, run: RunBinding, account: str) -> str | None:
    """Why the configured account may not delete from the bucket, checked before the first stage. A bucket that is already gone has no owner to check."""
    if bucket_exists(aws, run.bucket) and not owned(aws, run.bucket, account):
        return "the bucket is not owned by the account in AWS_ACCOUNT_ID"
    return None


def approved_problems(approved: dict[str, Any], run: RunBinding) -> list[Problem]:
    """Each approved entry that this run may never delete: in another bucket or outside the data prefixes."""
    problems: list[Problem] = []
    for bucket, key, _ in approved["application"]:
        if bucket != run.bucket:
            problems.append(Problem(Refusal.APPROVED_OTHER_BUCKET, f"the approved inventory lists an entry in another bucket: {key}"))
        elif not key.startswith(DATA_PREFIXES):
            problems.append(Problem(Refusal.APPROVED_OUTSIDE_DATA, f"the approved inventory lists an entry outside the data prefixes: {key}"))
    return problems


def state_identity(state_file: Path) -> Any:
    """The numbers of the run's local state file, or a refusal that names the missing file."""
    try:
        return identity(state_file)
    except LocalStateError as error:
        raise FixedTeardownRefused(f"the run's local state file cannot be used: {describe_error(error)}") from None


def teardown_code(plan_hash: str, approved: dict[str, Any]) -> str:
    return hashlib.sha256((plan_hash + json.dumps(approved, sort_keys=True)).encode()).hexdigest()[:12]


def read_json(path: Path, what: str) -> Any:
    if not strict_reply.is_file(path):
        raise FixedTeardownRefused(f"{what} is missing from the run's folder")
    return strict_reply.read_json(path, lambda: FixedTeardownRefused(f"{what} is not strict UTF-8 JSON"))


def approval_json(files: dict[str, bytes], name: str) -> dict[str, Any]:
    """The JSON object of one approval file, from the bytes that every check uses, or a fixed refusal."""
    found: dict[str, Any] = strict_reply.decode_json(files[name], lambda: FixedTeardownRefused("an approval file is not strict UTF-8 JSON of an object"), dict)
    return found


def plan_teardown(aws: Aws, configuration: dict[str, str], run: RunBinding) -> int:
    """Write the run's inventory from the state as it is now, save the destroy plan and record what is approved, all for one state: a state that changes
    on the way is refused."""
    folder = ROOT / "runs" / run.run_id
    state_file = Path(run.state_keys[0])
    before = state_identity(state_file)
    write_run_inventory(run, configuration)
    if any(not service_id for _, service_id in managed_identities(state_file)):
        raise FixedTeardownRefused(
            "the state holds a resource with no service ID, which a failed create left: save a new plan and apply it, so that Terraform finishes or replaces "
            "the resource, then run make inventory and make teardown-plan again"
        )
    save_plan(run, configuration, "destroy")
    data, _ = classify_entries(bucket_entries(aws, run.bucket))
    if state_identity(state_file) != before:
        raise FixedTeardownRefused("the state changed while the destroy plan was saved: run make teardown-plan again")
    approved: dict[str, Any] = {
        "application": [[run.bucket, entry["Key"], entry["VersionId"]] for entry in data],
        "state_lineage": before.lineage,
        "state_serial": before.serial,
        "state_sha256": before.sha256,
    }
    (folder / "teardown").mkdir(exist_ok=True)
    (folder / "teardown" / "approved_inventory.json").write_text(json.dumps(approved, indent=2) + "\n")
    plan_hash = read_json(folder / "plans" / "destroy_binding.json", "the destroy plan's binding")["plan_sha256"]
    counts = f"{len(approved['application'])} application entries and the local state file at serial {before.serial}"
    sys.stdout.write(f"run {run.run_id}: approved inventory recorded: {counts}\n")
    sys.stdout.write(
        f"after the evidence is exported and verified, destroy exactly this with: make host-destroy CONFIRM={teardown_code(plan_hash, approved)}\n"
    )
    return 0


def local_state_problem(state_file: Path, approved_hash: str) -> Problem | None:
    """Why the bound local state is not the state the destroy plan was saved for, or None when it is."""
    if not strict_reply.is_file(state_file):
        return Problem(Refusal.STATE_FILE_MISSING, "the bound local state file does not exist")
    if hashlib.sha256(state_file.read_bytes()).hexdigest() != approved_hash:
        return Problem(
            Refusal.STATE_CHANGED,
            "the local state changed after the destroy plan was saved: run make teardown-plan again, "
            "export and verify the evidence again, then run make host-destroy with the new code",
        )
    return None


def remaining_stages(finished: list[str]) -> list[str]:
    return [stage for stage in STAGES if stage not in finished]


def parent_check(entry: dict[str, str], reported: dict[tuple[str, str], str]) -> str:
    """The result for a part with no service check of its own: verified only when its parent was checked and is gone."""
    parent_type = PARENT_TYPES.get(entry["type"])
    if parent_type is None:
        return "unverified: no check for this type"
    parent = reported.get((parent_type, entry["service_id"].split(":")[0]))
    if parent is None:
        return "unverified: its parent was not checked"
    return "gone with its parent" if parent.startswith("gone") else "still exists: its parent remains"


def read_bytes(path: Path) -> bytes | None:
    return path.read_bytes() if strict_reply.is_file(path) else None


def approval_bytes(folder: Path) -> dict[str, bytes]:
    """Each approval file, read once. Every check uses these bytes, and the signed manifest must carry their hashes."""
    found = {}
    for name in APPROVAL_FILES:
        data = read_bytes(folder / name)
        if data is None:
            raise FixedTeardownRefused("an approval file of the run is missing; run make teardown-plan")
        found[name] = data
    return found


def consumed_problems(manifest: dict[str, Any], files: dict[str, bytes]) -> list[Problem]:
    """Each approval file whose checked bytes are not the bytes the manifest lists."""
    listed = {item["path"]: item["sha256"] for item in manifest["files"]}
    return [
        Problem(Refusal.APPROVAL_FILE_CHANGED, f"an approval file changed while it was checked: {name}")
        for name, data in files.items()
        if listed.get(name) != hashlib.sha256(data).hexdigest()
    ]


def approval_binding(confirm: str, files: dict[str, bytes], plan: bytes, receipt: bytes | None) -> dict[str, str]:
    """What a teardown starts with: the code, the approved inventory, the plan, the inventory and the receipt. A rerun must carry the same."""
    return {
        "code": confirm,
        "approved_sha256": hashlib.sha256(files["teardown/approved_inventory.json"]).hexdigest(),
        "plan_sha256": hashlib.sha256(plan).hexdigest(),
        "inventory_sha256": hashlib.sha256(files["inventory.json"]).hexdigest(),
        "receipt_sha256": hashlib.sha256(receipt or b"").hexdigest(),
    }


def guard_problems(
    aws: Aws, run: RunBinding, folder: Path, confirm: str, plan: bytes, approved_plan: Path, files: dict[str, bytes], receipt: bytes | None
) -> list[Problem]:
    inventory_record = approval_json(files, "inventory.json")
    inventory = inventory_record["created"]
    approved = approval_json(files, "teardown/approved_inventory.json")
    saved = approval_json(files, "plans/destroy_binding.json")
    signature = read_bytes(folder / "export" / "receipt.json.sig")
    evidence = build_manifest(folder, run.run_id, run.commit)
    problems = manifest_problems(evidence) + consumed_problems(evidence, files)
    problems += receipt_problems(receipt, signature_is_valid(receipt, signature, trusted_signers()), run, manifest_sha256(evidence))
    problems += binding_problems(run, saved, plan, saved["plan_sha256"][:12], "destroy")
    if confirm != teardown_code(saved["plan_sha256"], approved):
        problems.append(Problem(Refusal.TEARDOWN_CODE_DIFFERS, "the confirmation code does not equal the reviewed destroy plan and approved inventory"))
    if inventory_record.get("authorized_retained"):
        problems.append(Problem(Refusal.RETAINED_ITEMS, "this teardown does not yet keep retained items: remove them from the destroy plan first"))
    pre_file = folder / "pre_provisioned.json"
    pre_provisioned = (
        strict_reply.read_json(pre_file, lambda: FixedTeardownRefused("the pre-provisioned record is not strict UTF-8 JSON of a list"), list)
        if strict_reply.is_file(pre_file)
        else []
    )
    gone = saved.get("gone", [])
    problems += target_problems(saved_targets(run, approved_plan, gone), inventory, run, pre_provisioned, gone)
    data, other = classify_entries(bucket_entries(aws, run.bucket))
    problems += approved_problems(approved, run)
    problems += bucket_entry_problems(run.bucket, data, approved["application"])
    problems += other_entry_problems(other, run)
    if problem := local_state_problem(Path(run.state_keys[0]), approved["state_sha256"]):
        problems.append(problem)
    return problems


def delete_entry(aws: Aws, bucket: str, key: str, version: str, account: str) -> None:
    """Delete one entry by key and version ID. S3 refuses the call when the bucket is not this account's."""
    aws.call("s3api", "delete-object", "--bucket", bucket, "--key", key, "--version-id", version, "--expected-bucket-owner", account)


def purge(aws: Aws, bucket: str, approved: list[tuple[str, str]], account: str) -> int:
    """Delete, by key and version ID, each approved entry that the bucket still holds, and return how many."""
    present = {(entry["Key"], entry["VersionId"]) for entry in bucket_entries(aws, bucket)}
    for key, version in sorted(present & set(approved)):
        delete_entry(aws, bucket, key, version, account)
    return len(present & set(approved))


def wait_gone(aws: Aws, bucket: str) -> bool:
    deadline = time.monotonic() + GONE_DEADLINE_SECONDS
    while (remaining := deadline - time.monotonic()) > 0:
        if not bucket_exists(aws, bucket, remaining):
            return True
        time.sleep(min(GONE_POLL_SECONDS, max(deadline - time.monotonic(), 0)))
    return False


def clean_bucket(aws: Aws, run: RunBinding, account: str) -> str:
    """Stop on any entry that is not data, then remove the run's own short-lived bucket and keep any other. Return what is kept. Terraform's state is never in
    the bucket and is never touched here."""
    if not bucket_exists(aws, run.bucket):
        if run.removes_bucket:
            return "none: no resource is retained"
        raise FixedTeardownRefused("the bucket, which this teardown keeps, no longer exists")
    listing = aws.call("s3api", "list-object-versions", "--bucket", run.bucket)
    data, other = classify_entries([*listing.get("Versions", []), *listing.get("DeleteMarkers", [])])
    foreign = other_entry_problems(other, run)
    if run.removes_bucket:
        foreign += [Problem(Refusal.ENTRY_NOT_APPROVED, f"bucket: data entry that was not approved: {key}") for key in sorted({entry["Key"] for entry in data})]
    if foreign:
        kept = kept_note(run.run_id, "bucket_kept.txt", "the bucket is kept because:\n" + "\n".join(sorted(set(foreign))) + "\n", "list of reasons")
        raise FixedTeardownRefused(f"the environment is gone, and the bucket is kept: it holds entries that this teardown may not delete; {kept}").coded(
            *(problem.code for problem in foreign)
        )
    if run.bucket_mode != "short_lived":
        return "the permanent bucket is kept"
    if not run.removes_bucket:
        return "the bucket is kept: the run's binding holds no proof that this run created it"
    if not owned(aws, run.bucket, account):
        raise FixedTeardownRefused("the bucket is not owned by this account any more; it is kept")
    aws.call("s3api", "delete-bucket", "--bucket", run.bucket, "--expected-bucket-owner", account)
    if not wait_gone(aws, run.bucket):
        raise FixedTeardownRefused(f"S3 still reports the bucket {GONE_DEADLINE_SECONDS} seconds after its deletion")
    return "none: no resource is retained"


def device_check(entry: dict[str, str], status: Callable[[], dict[str, Any]]) -> str:
    """What the Tailscale network reports for the host's device: neither the recorded device nor a tagged device with the host's name may remain."""
    try:
        return "gone" if host.device_gone(status(), entry["host_name"], entry["service_id"]) else "still exists"
    except host.HostError:
        return "unverified: the Tailscale network could not be read"


CHECKS: dict[str, tuple[list[str], tuple[str, ...]]] = {
    "aws_s3_bucket": (["s3api", "head-bucket", "--bucket"], MISSING_BUCKET),
    "aws_security_group": (["ec2", "describe-security-groups", "--group-ids"], ("InvalidGroup.NotFound",)),
    "aws_iam_role": (["iam", "get-role", "--role-name"], ("NoSuchEntity",)),
    "aws_iam_instance_profile": (["iam", "get-instance-profile", "--instance-profile-name"], ("NoSuchEntity",)),
    "aws_ebs_volume": (["ec2", "describe-volumes", "--volume-ids"], ("InvalidVolume.NotFound",)),
    "aws_network_interface": (["ec2", "describe-network-interfaces", "--network-interface-ids"], ("InvalidNetworkInterfaceID.NotFound",)),
}
CHECKED_TYPES = {*CHECKS, "aws_instance", DEVICE_TYPE}
# Where the reply of each check names the resource that was asked for: the member of the reply and the member of the resource that holds its service ID.
REPLY_NAMES = {
    "aws_security_group": ("SecurityGroups", "GroupId"),
    "aws_iam_role": ("Role", "RoleName"),
    "aws_iam_instance_profile": ("InstanceProfile", "InstanceProfileName"),
    "aws_ebs_volume": ("Volumes", "VolumeId"),
    "aws_network_interface": ("NetworkInterfaces", "NetworkInterfaceId"),
}
INSTANCE_STATES = ("pending", "running", "shutting-down", "terminated", "stopping", "stopped")
NO_ANSWER = "unverified: its service gave no answer that this check reads"


def names_resource(reply: object, kind: str, identifier: str) -> bool:
    """Whether a successful reply shows exactly the one resource of ``kind`` that was asked for."""
    if kind == "aws_s3_bucket":
        return isinstance(reply, dict)
    member, name = REPLY_NAMES[kind]
    held = reply.get(member) if isinstance(reply, dict) else None
    (item,) = held if isinstance(held, list) and len(held) == 1 else (held,)
    return isinstance(item, dict) and item.get(name) == identifier


def removal_check(aws: Aws, entry: dict[str, str], remaining: float) -> str:
    """What the service reports for one inventory entry of a checked type after the teardown, within the time that is left."""
    kind, identifier = entry["type"], entry["service_id"]
    timeout = min(CHECK_TIMEOUT_SECONDS, remaining)
    if kind == DEVICE_TYPE:
        return device_check(entry, lambda: host.tailscale_status(timeout))
    if kind == "aws_instance":
        query = ["ec2", "describe-instances", "--instance-ids", identifier, "--query", "Reservations[].Instances[].[InstanceId,State.Name]"]
        found = aws.answer(*query, absent=("InvalidInstanceID.NotFound",), timeout=timeout)
        if found.absent or found.reply == [[identifier, "terminated"]]:
            return "gone"
        return next((f"still exists: {state}" for state in INSTANCE_STATES if found.reply == [[identifier, state]]), NO_ANSWER)
    arguments, absent = CHECKS[kind]
    found = aws.answer(*arguments, identifier, absent=absent, timeout=timeout)
    if found.absent:
        return "gone"
    return "still exists" if names_resource(found.reply, kind, identifier) else NO_ANSWER


def removed(entry: dict[str, str]) -> tuple[str, str]:
    """What names one removal for its service: its type and service ID. Two objects can have one address, a host and the one that replaced it."""
    return entry["type"], entry["service_id"]


def checked_removals(aws: Aws, inventory: list[dict[str, str]]) -> list[dict[str, str]]:
    """Every inventory entry with its result: a service check where one exists, else its parent's, else unverified. All checks share one deadline."""
    direct = [entry for entry in inventory if entry["type"] in CHECKED_TYPES]

    def check(entry: dict[str, str], remaining: float) -> str:
        try:
            return removal_check(aws, entry, remaining)
        except TimeoutExpired:
            return "still exists: its service did not answer in time"
        except AwsError:
            return "unverified: its service could not be read"

    settled = settled_checks(check, direct, deadline_seconds=GONE_DEADLINE_SECONDS, pause_seconds=GONE_POLL_SECONDS)
    reported = {removed(found): found["reported"] for found in settled}
    return [entry | {"reported": reported.get(removed(entry)) or parent_check(entry, reported)} for entry in inventory]


def read_progress(removal: Path) -> dict[str, Any] | None:
    progress = removal / "progress.json"
    if not strict_reply.is_file(progress):
        return None
    record: dict[str, Any] = strict_reply.read_json(
        progress, lambda: TeardownRefused("the teardown's progress record is not strict UTF-8 JSON of an object"), dict
    )
    return record


def holds_again(run: RunBinding) -> bool:
    """Whether the run holds something after a teardown destroyed what it held: the intent of its own stopped apply, a resource that the creation record names
    as this run's and the state holds, or a resource with no service ID, which no record can name. A state file that is not there proves nothing and is
    refused."""
    record = creation_record(run)
    if record.intent is not None and record.intent.run_id == run.run_id:
        return True
    state_identity(Path(run.state_keys[0]))
    own = {identity_of(found) for found in record.created if found["run_id"] == run.run_id}
    return any(not service_id or (address, service_id) in own for address, service_id in managed_identities(Path(run.state_keys[0])))


def earlier_rounds(folder: Path, removal: Path) -> list[Path]:
    """The removal folders of the rounds that were set aside, the newest first. A run folder that cannot be listed is an error, never a run with no round."""
    numbered = {int(number): path for path in list_folder(folder, f"{removal.name}_*") if (number := path.name.removeprefix(f"{removal.name}_")).isdecimal()}
    return [numbered[number] for number in sorted(numbered, reverse=True)]


def taken_over(rounds: list[Path], inventory: list[dict[str, str]]) -> list[dict[str, str]]:
    """The removals that a round checks for the rounds before it, given the newest first: each removal of every earlier round, back to the last one whose
    checks all passed, that the round does not remove itself. They come from what each round was approved with, so no record of the round needs to hold
    them and a failed check is never put away with its round. Only a record that names the stage is proof that the checks passed: a round with no record
    is carried too."""
    found: dict[tuple[str, str], dict[str, str]] = {}
    for earlier in rounds:
        progress = read_progress(earlier)
        if progress is not None and "checks" in progress["finished"]:
            break
        for entry in approval_json(approval_bytes(earlier / "approval"), "inventory.json")["created"]:
            found.setdefault(removed(entry), entry)
    own = {removed(entry) for entry in inventory}
    return [entry for key, entry in found.items() if key not in own]


def set_aside(folder: Path, removal: Path) -> None:
    """Move the records of an earlier round beside the new round's, under the first free number, with the raw output of its apply. Nothing is overwritten."""
    raw = folder / "raw" / RAW_DESTROY
    if strict_reply.is_file(raw):
        os.replace(raw, removal / RAW_DESTROY)
    number = next(count for count in itertools.count(1) if not strict_reply.exists(folder / f"{removal.name}_{count}"))
    os.rename(removal, folder / f"{removal.name}_{number}")


def keep_approval(folder: Path, removal: Path, files: dict[str, bytes], plan: bytes) -> None:
    """Keep what this round is approved with in its removal folder: the checked approval files and plan and the exported evidence, readable by the owner only.
    A later round saves another plan, approval and export under the same names in the run's folder."""
    export = {f"export/{name}": data for name in EXPORT_FILES if (data := read_bytes(folder / "export" / name)) is not None}
    for name, data in (files | {"plans/destroy.tfplan": plan} | export).items():
        target = removal / "approval" / name
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        write_private(target.parent, target.name, data)


def write_progress(removal: Path, binding: dict[str, str], finished: list[str], released: Sequence[str] = ()) -> None:
    """Record the finished stages and the devices that were logged out. A new file is written and renamed over the old one, so a stopped write leaves the
    earlier record whole."""
    removal.mkdir(exist_ok=True)
    pending = removal / "progress.json.pending"
    pending.write_text(json.dumps(binding | {"finished": finished, "released": [*released]}, indent=2) + "\n")
    try:
        os.replace(pending, removal / "progress.json")
    finally:
        with contextlib.suppress(OSError):
            pending.unlink(missing_ok=True)


def settled_checks(
    check: Callable[[dict[str, str], float], str],
    inventory: list[dict[str, str]],
    *,
    deadline_seconds: float,
    pause_seconds: float,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> list[dict[str, str]]:
    """Each entry with what its service reports. A removal still reported as existing is asked again until one deadline that all checks share."""
    deadline = clock() + deadline_seconds
    reported: dict[int, str] = {}
    pending = list(range(len(inventory)))
    while pending:
        for index in pending:
            remaining = deadline - clock()
            if remaining <= 0:
                break
            reported[index] = check(inventory[index], remaining)
        pending = [index for index in pending if reported.get(index, "still exists").startswith("still exists")]
        if not pending or deadline - clock() <= pause_seconds:
            break
        sleep(pause_seconds)
    return [entry | {"reported": reported.get(index, "unverified: not checked before the deadline")} for index, entry in enumerate(inventory)]


def apply_destroy(run: RunBinding, approved_plan: Path, finish: Callable[[str], None]) -> None:
    """Apply the checked plan and record the stage at once, so that a failed write of the raw output cannot make a rerun apply again."""
    try:
        output = terraform(run, ["apply", "-input=false", "-no-color", str(approved_plan)], APPLY_TIMEOUT_SECONDS)
    except BaseException:
        close_failed_apply(run)
        raise
    seal_applied_state(run)
    finish("apply")
    destroyed = DESTROYED.search(output)
    sys.stdout.write(f"run {run.run_id}: the destroy plan is applied; resources destroyed: {destroyed.group(1) if destroyed else 'see the raw output'}\n")
    sys.stdout.write(f"run {run.run_id}: {kept_note(run.run_id, RAW_DESTROY, output, 'raw destroy output')}\n")


OTHER_CODE = (
    f"{GUARD_REFUSAL}: this teardown is past its apply and is finished only with the code that it started with, which progress.json in the removal folder "
    "of the run records: run make host-destroy with that code"
)
UNFINISHED_APPLY = (
    f"{GUARD_REFUSAL}: an apply on this state was stopped before its creation record was complete: run make inventory, then make teardown-plan again"
)


def destroy(aws: Aws, configuration: dict[str, str], run: RunBinding, confirm: str) -> int:
    """Run the stages that are left. A finished teardown does nothing while the run holds nothing. One that was stopped after its apply is finished with
    the approval that it kept. A new round starts when the run holds something again after the apply stage, and when another approval comes for a round
    whose record does not name the apply stage: its apply may have run all the same. The new round passes the guards first, then the earlier one is set
    aside, and it also checks the removals of the rounds before it whose checks did not all pass. The same code continues its own round.

    The approval of a round is kept before its record is written, and both before a device is released and before the apply starts, so a round that may
    have destroyed something always has a record and the approval that names its removals."""
    folder = ROOT / "runs" / run.run_id
    removal = folder / "removal"
    progress = read_progress(removal)
    past_apply = progress is not None and "apply" in progress["finished"]
    new_round = progress is not None and (holds_again(run) if past_apply else confirm != progress["code"])
    rounds = [*([removal] if new_round else []), *earlier_rounds(folder, removal)]
    # A record of an earlier release names its devices. One that names none is no proof for the device of this inventory, so the release runs again. The
    # devices that a round released before its apply are not released again by the round that takes it over.
    released: list[str] = progress.get("released", []) if progress and not (new_round and past_apply) else []
    if new_round:
        progress = None
    finished: list[str] = progress["finished"] if progress else []
    left = remaining_stages(finished)
    if not left:
        if problem := owner_problem(aws, run, configuration["AWS_ACCOUNT_ID"]):
            raise FixedTeardownRefused(f"refused: {problem}")
        sys.stdout.write(f"run {run.run_id}: the teardown is already complete; nothing was changed\n")
        return 0
    source = folder
    if progress is not None and "apply" in finished:
        # The round is past its guards. A later plan, inventory or export in the run's folder is not what it was approved with, so it reads its own copy.
        source = removal / "approval"
        if confirm != progress["code"]:
            raise FixedTeardownRefused(OTHER_CODE)
    files = approval_bytes(source)
    plan = read_bytes(source / "plans" / "destroy.tfplan")
    if plan is None:
        raise FixedTeardownRefused("the saved destroy plan is missing: run make teardown-plan")
    receipt = read_bytes(source / "export" / "receipt.json")
    binding = approval_binding(confirm, files, plan, receipt)
    if problem := owner_problem(aws, run, configuration["AWS_ACCOUNT_ID"]):
        raise FixedTeardownRefused(f"{GUARD_REFUSAL}: {problem}")
    inventory = approval_json(files, "inventory.json")["created"]
    approved = approval_json(files, "teardown/approved_inventory.json")
    carried = taken_over(rounds, inventory)

    def finish(stage: str) -> None:
        finished.append(stage)
        write_progress(removal, binding, finished, released)

    if "apply" in left:
        approved_plan = approved_plan_copy(run, plan)
        try:
            with state_session(run, "destroy"):
                if creation_record(run).intent is not None:
                    raise FixedTeardownRefused(UNFINISHED_APPLY)
                problems = guard_problems(aws, run, folder, confirm, plan, approved_plan, files, receipt)
                if problems:
                    # The kept list holds the codes of the reasons alone, each a row of the result table, one a line (owner, Dec 5 2026: kept files
                    # hold only table codes); the screen shows the row of the first.
                    codes = sorted({problem.code.value for problem in problems})
                    kept = kept_note(run.run_id, "teardown_refusal.txt", "".join(f"{code}\n" for code in codes), "list of reasons")
                    raise FixedTeardownRefused(f"{GUARD_REFUSAL}; {kept}").coded(*(problem.code for problem in problems))
                if new_round:
                    set_aside(folder, removal)
                # A retry of the approval that the round was started with keeps the approval that is on disk: it writes none of its files again.
                if progress is None or any(progress.get(name) != value for name, value in binding.items()):
                    keep_approval(folder, removal, files, plan)
                write_progress(removal, binding, finished, released)
                instances = [entry["service_id"] for entry in inventory if entry["type"] == "aws_instance"]
                for device in (entry for entry in inventory if entry["type"] == DEVICE_TYPE and entry["service_id"] not in released):
                    if len(instances) != 1:
                        raise FixedTeardownRefused(f"{GUARD_REFUSAL}: the inventory lists a Tailscale device and not exactly one host instance")
                    host.release_tailscale_device(run.run_id, device["host_name"], device["service_id"], instances[0])
                    released.append(device["service_id"])
                if "release" in left:
                    finished.append("release")
                write_progress(removal, binding, finished, released)
                apply_destroy(run, approved_plan, finish)
        finally:
            # A copy that cannot be removed hides no error of the apply. The next command that prepares the folder removes it.
            with contextlib.suppress(OSError):
                approved_plan.unlink(missing_ok=True)
    if "purge" in left:
        purge(aws, run.bucket, [(item[1], item[2]) for item in approved["application"] if item[0] == run.bucket], configuration["AWS_ACCOUNT_ID"])
        finish("purge")
    if "state" in left:
        retained = clean_bucket(aws, run, configuration["AWS_ACCOUNT_ID"])
        (removal / "retained.json").write_text(json.dumps(retained) + "\n")
        finish("state")
        sys.stdout.write(f"run {run.run_id}: retained: {retained}\n")
    checks = checked_removals(aws, [*inventory, *carried])
    report = {
        "run_id": run.run_id,
        "checks": checks[: len(inventory)],
        "carried": checks[len(inventory) :],
        "retained_cost": read_json(removal / "retained.json", "the record of what is kept"),
    }
    (removal / "checks.json").write_text(json.dumps(report, indent=2) + "\n")
    for check in report["checks"]:
        sys.stdout.write(f"{check['reported']}: {check['address']}\n")
    for check in report["carried"]:
        sys.stdout.write(
            f"{check['reported']}: {check['address']} with the ID {check['service_id']}, a removal of an earlier round whose checks did not all pass\n"
        )
    failed = [check for check in checks if not check["reported"].startswith("gone")]
    if failed:
        raise FixedTeardownRefused("some removals are not confirmed; see checks.json in the removal folder of the run")
    finish("checks")
    kinds = {entry["type"] for entry in inventory}
    if "aws_instance" in kinds and DEVICE_TYPE not in kinds:
        name = f"platform-{configuration['ENVIRONMENT']}"
        sys.stdout.write(
            f"run {run.run_id}: every removal of the inventory is confirmed; not checked: the host's Tailscale device, which no record of the run names: "
            f"remove {name} on the Machines page of the Tailscale admin console when it is still there\n"
        )
        return 0
    sys.stdout.write(f"run {run.run_id}: every removal is confirmed through its service\n")
    return 0


@operator_command
def main() -> int:
    """Plan or run the teardown and return a non-zero code on a refusal or a failure."""
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=["plan", "destroy"])
    parser.add_argument("--confirm", default="", help="destroy: the confirmation code that plan printed")
    parser.add_argument("--binding", type=Path, default=DEFAULT_BINDING, help="the run binding file; the default is runs/run_binding.json")
    arguments = parser.parse_args()
    try:
        configuration = load_configuration()
        aws = Aws(configuration["AWS_PROFILE"], configuration["AWS_REGION"], keeps_errors=True)
        run = load_run(arguments.binding)
        mode_problem = bucket_problem(run, configuration)
        if mode_problem:
            raise FixedTeardownRefused(f"{GUARD_REFUSAL}: {mode_problem}")
        return plan_teardown(aws, configuration, run) if arguments.command == "plan" else destroy(aws, configuration, run, arguments.confirm)
    except (ConfigurationError, WrapperError, LocalStateError, TeardownRefused, AwsError, host.HostError) as error:
        return show_error(error)


if __name__ == "__main__":
    sys.exit(main())
