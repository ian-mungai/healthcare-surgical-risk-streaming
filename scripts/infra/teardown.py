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
   a bucket this run did not create.
4. Every entry under the data prefixes must match an approved key and version ID.
5. The local state file must be the state file that the destroy plan was saved for: the same bytes as the approved inventory records, and a seal that
   accepts it.
6. A bucket this run created must hold nothing else. Terraform's state is never in the bucket. The old state objects that an earlier release kept
   under ``state/`` are the owner's to delete: they are never approved or deleted by any run, they are left alone in a bucket this run did not create,
   and they keep a bucket this run created from being removed.
7. The account in the settings must own the bucket. This is checked first, on every run of the command.

The guards also refuse an approved entry in another bucket or outside the data prefixes.

It then logs the host out of Tailscale and waits until its device has left the network, applies the exact plan
bytes it checked under the project lock of the state folder, seals the state file the apply left and keeps one backup of it, records that stage at
once, and only then deletes the approved data entries by key and version ID. Every delete call names this account as the bucket's expected owner. It
removes the empty bucket last when this run created it and this account still owns it. The state file and its backups stay: nothing deletes them. It
checks each removal through its service within one deadline; a resource with no check is verified only through a parent that is gone. Each finished
stage is recorded by a file rename, so a stopped write leaves the earlier record whole. A second run checks the bucket's owner and does nothing else.
Until the apply stage is recorded, a rerun runs every guard again and so accepts a new approval. The command does not recover by itself from an apply
whose reply was lost: the state has then moved, the guards refuse before any deletion, and the owner saves a new destroy plan, exports and verifies the
evidence again and runs the command with the new code; the host is not released a second time. After the apply stage, a rerun resumes only with the
code, plan, inventory, approved inventory and receipt it started with.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.aws_cli import Aws, AwsError
from scripts.evidence.manifest import build_manifest, manifest_problems, manifest_sha256
from scripts.evidence.receipt import receipt_problems, signature_is_valid, trusted_signers
from scripts.held_output import show_error
from scripts.infra import host, strict_reply
from scripts.infra.created import BUCKET_ADDRESS, DEVICE_TYPE
from scripts.infra.local_state import LocalStateError, identity
from scripts.infra.state_bootstrap import DEFAULT_BINDING, MISSING_BUCKET, RunBinding, bucket_exists, bucket_problem, location_names, owned
from scripts.infra.terraform_wrapper import (
    APPLY_TIMEOUT_SECONDS,
    PLAN_TIMEOUT_SECONDS,
    WrapperError,
    approved_plan_copy,
    binding_problems,
    kept_note,
    load_run,
    save_plan,
    seal_applied_state,
    state_session,
    terraform,
)
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.notice import FixedTextError, Problem, Refusal, RefusalCoded, describe_error
from scripts.operator_output import operator_command
from scripts.process import TimeoutExpired
from scripts.project_config import ROOT, ConfigurationError, load_configuration

GONE_DEADLINE_SECONDS = 120
GONE_POLL_SECONDS = 5
CHECK_TIMEOUT_SECONDS = 30
STAGES = ("release", "apply", "purge", "state", "checks")
DATA_PREFIXES = ("landing/", "warehouse/")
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


def target_problems(targets: list[Target], inventory: list[dict[str, str]], run: RunBinding, pre_provisioned: list[str]) -> list[Problem]:
    """Each delete target that this run does not own, and a bucket named for removal that this run did not create."""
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
        elif (kind, identifier) not in owned:
            problems.append(Problem(Refusal.TARGET_OUTSIDE_INVENTORY, f"delete target outside this run's inventory: {address}"))
    deletes_host = any(kind == "aws_instance" for _, kind, _ in targets)
    if deletes_host and run.provision_host and not any(entry["type"] == DEVICE_TYPE for entry in inventory):
        problems.append(
            Problem(
                Refusal.DEVICE_NOT_RECORDED,
                "the plan deletes a host and the run has no record of its Tailscale device: run make host-start or make host-up first",
            )
        )
    if listed != ([run.bucket] if run.bucket_creation == "created" else []):
        problems.append(Problem(Refusal.BUCKET_NOT_CREATED, "the bucket in this run's inventory is not the bucket this run created"))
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

    The old Terraform state objects under ``state/`` belong to the owner: in a bucket this run did not create they are left alone and are no problem.
    In a bucket this run created they are a problem, because the bucket cannot be removed while they are in it.
    """
    keys = sorted({entry["Key"] for entry in other})
    if run.bucket_creation != "created":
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
    if not path.is_file():
        raise FixedTeardownRefused(f"{what} is missing from the run's folder")
    return strict_reply.read_json(path, lambda: FixedTeardownRefused(f"{what} is not strict UTF-8 JSON"))


def approval_json(files: dict[str, bytes], name: str) -> dict[str, Any]:
    """The JSON object of one approval file, from the bytes that every check uses, or a fixed refusal."""
    found: dict[str, Any] = strict_reply.decode_json(files[name], lambda: FixedTeardownRefused("an approval file is not strict UTF-8 JSON of an object"), dict)
    return found


def plan_teardown(aws: Aws, configuration: dict[str, str], run: RunBinding) -> int:
    folder = ROOT / "runs" / run.run_id
    read_json(folder / "inventory.json", "the run's inventory")
    state_file = Path(run.state_keys[0])
    before = state_identity(state_file)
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
    if not state_file.is_file():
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
    return path.read_bytes() if path.is_file() else None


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


def progress_problem(recorded: dict[str, Any], current: dict[str, str]) -> str | None:
    for name, value in current.items():
        if recorded.get(name) != value:
            return f"this teardown started with another {name}: a rerun must use the approval it started with"
    return None


def resume_problem(recorded: dict[str, Any] | None, current: dict[str, str]) -> str | None:
    """Why a rerun may not continue. Before the apply stage is recorded every guard runs again, so a new approval is accepted; after it, only the same one."""
    if recorded is None or "apply" not in recorded["finished"]:
        return None
    return progress_problem(recorded, current)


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
        if pre_file.is_file()
        else []
    )
    saved_plan = strict_reply.decode_json(
        terraform(run, ["show", "-json", str(approved_plan)], PLAN_TIMEOUT_SECONDS),
        lambda: FixedTeardownRefused("the saved destroy plan's JSON is not strict UTF-8 JSON of an object"),
        dict,
    )
    problems += target_problems(delete_targets(saved_plan), inventory, run, pre_provisioned)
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
        if aws.call("s3api", "head-bucket", "--bucket", bucket, missing=MISSING_BUCKET, timeout=remaining) is None:
            return True
        time.sleep(min(GONE_POLL_SECONDS, max(deadline - time.monotonic(), 0)))
    return False


def clean_bucket(aws: Aws, run: RunBinding, account: str) -> str:
    """Stop on any entry that is not data, then remove the bucket this run created. Terraform's state is never in the bucket and is never touched here."""
    created = run.bucket_creation == "created"
    if aws.call("s3api", "head-bucket", "--bucket", run.bucket, missing=MISSING_BUCKET) is None:
        if created:
            return "none: no resource is retained"
        raise FixedTeardownRefused("the bucket, which this run did not create, no longer exists")
    listing = aws.call("s3api", "list-object-versions", "--bucket", run.bucket)
    data, other = classify_entries([*listing.get("Versions", []), *listing.get("DeleteMarkers", [])])
    foreign = other_entry_problems(other, run)
    if created:
        foreign += [Problem(Refusal.ENTRY_NOT_APPROVED, f"bucket: data entry that was not approved: {key}") for key in sorted({entry["Key"] for entry in data})]
    if foreign:
        kept = kept_note(run.run_id, "bucket_kept.txt", "the bucket is kept because:\n" + "\n".join(sorted(set(foreign))) + "\n", "list of reasons")
        raise FixedTeardownRefused(f"the environment is gone, and the bucket is kept: it holds entries that this teardown may not delete; {kept}").coded(
            *(problem.code for problem in foreign)
        )
    if not created:
        return "the bucket is kept: this run did not create it"
    if not location_names(run.bucket_location, run.bucket):
        # The field ``bucket_creation`` alone proves nothing: only the identity that the create call's own reply gave (``bucket_location``) ties the binding
        # to the bucket that the run made (card "deletions without a creation proof", round 3).
        raise FixedTeardownRefused(
            "the bucket is kept: the run's binding holds no identity of it from its create call's own reply; the owner deletes it by hand once it is empty"
        )
    if aws.call("s3api", "head-bucket", "--bucket", run.bucket, "--expected-bucket-owner", account, missing=("(403)", "AccessDenied")) is None:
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


def removal_check(aws: Aws, entry: dict[str, str], remaining: float) -> str:
    """What the service reports for one inventory entry of a checked type after the teardown, within the time that is left."""
    kind, identifier = entry["type"], entry["service_id"]
    timeout = min(CHECK_TIMEOUT_SECONDS, remaining)
    if kind == DEVICE_TYPE:
        return device_check(entry, lambda: host.tailscale_status(timeout))
    if kind == "aws_instance":
        query = ["ec2", "describe-instances", "--instance-ids", identifier, "--query", "Reservations[].Instances[].State.Name"]
        state = aws.call(*query, missing=("InvalidInstanceID.NotFound",), timeout=timeout)
        return "gone" if state in (None, [], ["terminated"]) else f"still exists: {state}"
    arguments, missing = CHECKS[kind]
    return "gone" if aws.call(*arguments, identifier, missing=missing, timeout=timeout) is None else "still exists"


def checked_removals(aws: Aws, inventory: list[dict[str, str]]) -> list[dict[str, str]]:
    """Every inventory entry with its result: a service check where one exists, else its parent's, else unverified. All checks share one deadline."""
    direct = [entry for entry in inventory if entry["type"] in CHECKED_TYPES]

    def check(entry: dict[str, str], remaining: float) -> str:
        try:
            return removal_check(aws, entry, remaining)
        except TimeoutExpired:
            return "still exists: its service did not answer in time"

    settled = settled_checks(check, direct, deadline_seconds=GONE_DEADLINE_SECONDS, pause_seconds=GONE_POLL_SECONDS)
    reported = {(found["type"], found["service_id"]): found["reported"] for found in settled}
    by_address = {found["address"]: found for found in settled}
    return [by_address.get(entry["address"]) or entry | {"reported": parent_check(entry, reported)} for entry in inventory]


def read_progress(removal: Path) -> dict[str, Any] | None:
    progress = removal / "progress.json"
    if not progress.is_file():
        return None
    record: dict[str, Any] = strict_reply.read_json(
        progress, lambda: TeardownRefused("the teardown's progress record is not strict UTF-8 JSON of an object"), dict
    )
    return record


def write_progress(removal: Path, binding: dict[str, str], finished: list[str]) -> None:
    """Record the finished stages by writing a new file and renaming it over the old one, so a stopped write leaves the earlier record whole."""
    removal.mkdir(exist_ok=True)
    pending = removal / "progress.json.pending"
    pending.write_text(json.dumps(binding | {"finished": finished}, indent=2) + "\n")
    try:
        os.replace(pending, removal / "progress.json")
    finally:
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
    reported: dict[str, str] = {}
    pending = list(inventory)
    while pending:
        for entry in pending:
            remaining = deadline - clock()
            if remaining <= 0:
                break
            reported[entry["address"]] = check(entry, remaining)
        pending = [entry for entry in pending if reported.get(entry["address"], "still exists").startswith("still exists")]
        if not pending or deadline - clock() <= pause_seconds:
            break
        sleep(pause_seconds)
    return [entry | {"reported": reported.get(entry["address"], "unverified: not checked before the deadline")} for entry in inventory]


def apply_destroy(run: RunBinding, approved_plan: Path, finish: Callable[[str], None]) -> None:
    """Apply the checked plan and record the stage at once, so that a failed write of the raw output cannot make a rerun apply again."""
    try:
        output = terraform(run, ["apply", "-input=false", "-no-color", str(approved_plan)], APPLY_TIMEOUT_SECONDS)
    finally:
        seal_applied_state(run)
    finish("apply")
    destroyed = DESTROYED.search(output)
    sys.stdout.write(f"run {run.run_id}: the destroy plan is applied; resources destroyed: {destroyed.group(1) if destroyed else 'see the raw output'}\n")
    sys.stdout.write(f"run {run.run_id}: {kept_note(run.run_id, 'destroy_apply.txt', output, 'raw destroy output')}\n")


def destroy(aws: Aws, configuration: dict[str, str], run: RunBinding, confirm: str) -> int:
    """Run the stages that are left. A finished teardown does nothing. An interrupted one resumes only with the approval it started with."""
    folder = ROOT / "runs" / run.run_id
    removal = folder / "removal"
    progress = read_progress(removal)
    finished: list[str] = progress["finished"] if progress else []
    left = remaining_stages(finished)
    if not left:
        if problem := owner_problem(aws, run, configuration["AWS_ACCOUNT_ID"]):
            raise FixedTeardownRefused(f"refused: {problem}")
        sys.stdout.write(f"run {run.run_id}: the teardown is already complete; nothing was changed\n")
        return 0
    files = approval_bytes(folder)
    plan = read_bytes(folder / "plans" / "destroy.tfplan")
    if plan is None:
        raise FixedTeardownRefused("the saved destroy plan is missing: run make teardown-plan")
    receipt = read_bytes(folder / "export" / "receipt.json")
    binding = approval_binding(confirm, files, plan, receipt)
    if problem := resume_problem(progress, binding) or owner_problem(aws, run, configuration["AWS_ACCOUNT_ID"]):
        raise FixedTeardownRefused(f"{GUARD_REFUSAL}: {problem}")
    inventory = approval_json(files, "inventory.json")["created"]
    approved = approval_json(files, "teardown/approved_inventory.json")

    def finish(stage: str) -> None:
        finished.append(stage)
        write_progress(removal, binding, finished)

    if "apply" in left:
        approved_plan = approved_plan_copy(run, plan)
        try:
            with state_session(run, "destroy"):
                problems = guard_problems(aws, run, folder, confirm, plan, approved_plan, files, receipt)
                if problems:
                    # The kept list holds the codes of the reasons alone, each a row of the result table, one a line (owner, Dec 5 2026: kept files
                    # hold only table codes); the screen shows the row of the first.
                    codes = sorted({problem.code.value for problem in problems})
                    kept = kept_note(run.run_id, "teardown_refusal.txt", "".join(f"{code}\n" for code in codes), "list of reasons")
                    raise FixedTeardownRefused(f"{GUARD_REFUSAL}; {kept}").coded(*(problem.code for problem in problems))
                write_progress(removal, binding, finished)
                if "release" in left:
                    instances = [entry["service_id"] for entry in inventory if entry["type"] == "aws_instance"]
                    for device in (entry for entry in inventory if entry["type"] == DEVICE_TYPE):
                        if len(instances) != 1:
                            raise FixedTeardownRefused(f"{GUARD_REFUSAL}: the inventory lists a Tailscale device and not exactly one host instance")
                        host.release_tailscale_device(run.run_id, device["host_name"], device["service_id"], instances[0])
                    finish("release")
                apply_destroy(run, approved_plan, finish)
        finally:
            approved_plan.unlink(missing_ok=True)
    if "purge" in left:
        purge(aws, run.bucket, [(item[1], item[2]) for item in approved["application"] if item[0] == run.bucket], configuration["AWS_ACCOUNT_ID"])
        finish("purge")
    if "state" in left:
        (removal / "retained.json").write_text(json.dumps(clean_bucket(aws, run, configuration["AWS_ACCOUNT_ID"])) + "\n")
        finish("state")
    checks = checked_removals(aws, inventory)
    (removal / "checks.json").write_text(
        json.dumps({"run_id": run.run_id, "checks": checks, "retained_cost": read_json(removal / "retained.json", "the record of what is kept")}, indent=2)
        + "\n"
    )
    for check in checks:
        sys.stdout.write(f"{check['reported']}: {check['address']}\n")
    failed = [check for check in checks if not check["reported"].startswith("gone")]
    if failed:
        raise FixedTeardownRefused("some removals are not confirmed; see checks.json in the removal folder of the run")
    finish("checks")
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
