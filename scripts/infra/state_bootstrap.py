"""Create and verify the project's one S3 bucket and bind this run to its Terraform state file.

Run from the repository root under the project profile in ``.env``:

``.venv/bin/python -m scripts.infra.state_bootstrap create``

The project has one bucket, named by ``S3_BUCKET`` in ``.env``, that holds the data under its own prefixes. The Terraform state is a local file and never
lives in the bucket. The default backend ``environment`` keeps one state file for the environment in the private folder of ``scripts.infra.local_state``,
which every run and worktree shares. ``--backend local`` keeps a state file of the run alone: with ``--given-host`` for a host that already exists, and
without it for a dry run that plans a host in an empty state. A binding for the S3 backend that an earlier release wrote is refused.
``create`` binds a new run ID, the bucket, the workspace and the state file in
the binding file before it creates anything, so an interrupted run is never left with an unrecorded bucket. It
creates the bucket when it is absent, uses the project's bucket when this account already owns it, and sets only
what differs: all four public access blocks, versioning and the tags. Only the call that created the bucket marks
it as created by this run, and the teardown removes no other bucket. ``create --short-lived-bucket`` gives a test
its own bucket, named with the suffix ``-test-`` and the run, which must not exist yet. ``create --new-state`` marks a run for an environment whose state
file does not exist yet, and is refused when a state file or a seal exists. A second run changes
nothing. ``verify`` reads the settings back and exits 1 naming each one that differs. Neither command writes an
object to the bucket.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import sys
from collections.abc import Mapping
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scripts.aws_cli import AWS_TIMEOUT_SECONDS, Aws, AwsError
from scripts.held_output import advise, show_advice
from scripts.infra import local_state
from scripts.infra.created import OLDER_RECORD_FILE, record_at, with_older, write_record
from scripts.infra.strict_reply import is_file, read_json
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.notice import FixedTextError
from scripts.ingestion.output_file import replace_owned_file
from scripts.operator_output import operator_command, show_error
from scripts.process import run_command
from scripts.project_config import ROOT, ConfigurationError, load_configuration

RUNS = ROOT / "runs"
DEFAULT_BINDING = RUNS / "run_binding.json"
BUCKET_NAME_LIMIT = 63
WORKSPACE = "default"
BACKENDS = ("environment", "local")
BLOCK_NAMES = ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets")
MISSING_BUCKET = ("(404)", "NoSuchBucket")
GIT_TIMEOUT_SECONDS = 60
# The refusal of a binding to the other backend than the command's, by the command's backend.
OTHER_BACKEND = {"environment": "the run is bound to another backend than environment", "local": "the run is bound to another backend than local"}
BINDING_REFUSED = "the run binding file must lie directly inside the runs folder of the repository; nothing was written"
# A binding file that is not JSON, not an object or holds other keys than a binding has: the text names no key, value or path of the file.
BINDING_UNREADABLE = "the run binding file cannot be read as a run binding of this project: check it, or bind the run again"


@dataclass
class RunBinding:
    run_id: str
    commit: str
    backend: str
    region: str
    bucket: str
    workspace: str
    state_keys: list[str]
    status: str
    provision_host: bool = True
    bucket_creation: str = "none"
    bucket_mode: str = "permanent"
    # The Location that this run's own create call answered for the bucket (``location_names``), the bucket's creation identity from that reply. Empty
    # when this run's create did not answer for it: a bucket that was there, adopted or not, or a binding written before the field.
    bucket_location: str = ""

    @property
    def removes_bucket(self) -> bool:
        """Whether a teardown of this run may remove the bucket and lists it for removal (``removal_proven``)."""
        return removal_proven(asdict(self))

    def write(self, path: Path, *, state_root: Path = RUNS) -> None:
        """Replace the binding file, which must lie directly inside ``state_root`` (the runs folder unless a caller names its own state folder)."""
        if path.parent == state_root:
            state_root.mkdir(parents=True, exist_ok=True)
        replace_owned_file(path, json.dumps(asdict(self), indent=2) + "\n", state_root=state_root, mode=0o644)


class BindingError(ValueError, FixedTextError):
    """A run binding file is not strict UTF-8 JSON of an object with exactly the fields of a run binding. Every command that reads one shows the row of
    ``BINDING_UNREADABLE``, a fixed text that holds no value of the file."""


def read_binding_record(path: Path) -> dict[str, Any]:
    """The JSON object of a run binding file, read as bytes, decoded as strict UTF-8 and refused with ``BindingError`` when it is anything else."""
    try:
        record: dict[str, Any] = read_json(path, lambda: BindingError(BINDING_UNREADABLE), dict)
    except OSError:
        raise BindingError(BINDING_UNREADABLE) from None
    return record


def read_binding(path: Path) -> RunBinding:
    """The run binding that the file at ``path`` holds, or ``BindingError`` when it is not strict UTF-8 JSON of an object with the binding's fields."""
    try:
        return RunBinding(**read_binding_record(path))
    except TypeError:
        raise BindingError(BINDING_UNREADABLE) from None


def state_file(environment: str) -> Path:
    """The state file of one environment: in its private state folder, outside the repository."""
    return local_state.state_folder(environment) / local_state.STATE_NAME


def run_suffix(run_id: str) -> str:
    """The run ID without its year and separators: the part that names a test run's own bucket and deploy role."""
    return run_id[4:].replace("t", "").replace("-", "")


def short_lived_bucket_name(project_bucket: str, run_id: str) -> str:
    """A test's own bucket: the project's bucket name, the test suffix and the run ID without its year and separators, to fit an S3 name."""
    name = f"{project_bucket}-test-{run_suffix(run_id)}"
    if len(name) > BUCKET_NAME_LIMIT:
        raise ConfigurationError(f"the test bucket name would be longer than {BUCKET_NAME_LIMIT} characters; shorten S3_BUCKET")
    return name


def new_binding(configuration: dict[str, str], backend: str = "environment", provision_host: bool = True, short_lived: bool = False) -> RunBinding:
    run_id = datetime.now(UTC).strftime("%Y%m%dt%H%M") + "-" + secrets.token_hex(3)
    commit = run_command("git", ["rev-parse", "HEAD"], cwd=ROOT, timeout=GIT_TIMEOUT_SECONDS, check=True).stdout.strip()
    bucket = short_lived_bucket_name(configuration["S3_BUCKET"], run_id) if short_lived else configuration["S3_BUCKET"]
    region = configuration["AWS_REGION"]
    mode = "short_lived" if short_lived else "permanent"
    if backend == "local":
        keys = [str(ROOT / "runs" / run_id / "terraform.tfstate")]
        return RunBinding(run_id, commit, "local", region, bucket, WORKSPACE, keys, "planned", provision_host=provision_host, bucket_mode=mode)
    keys = [str(state_file(configuration["ENVIRONMENT"]))]
    return RunBinding(run_id, commit, "environment", region, bucket, WORKSPACE, keys, "planned", provision_host=provision_host, bucket_mode=mode)


def bucket_problem(binding: RunBinding, configuration: dict[str, str], *, short_lived: bool | None = None) -> str | None:
    """Why the binding's bucket may not be used: it does not fit its recorded mode, or the caller asked for the other mode. Checked before any S3 call."""
    if binding.backend == "s3":
        return "the run is bound to the S3 backend, which this project no longer uses; bind the run again"
    if binding.backend not in BACKENDS:
        return "the binding's backend is neither environment nor local"
    if binding.bucket_mode not in ("permanent", "short_lived"):
        return "the binding's bucket mode is neither permanent nor short_lived"
    if short_lived is True and binding.bucket_mode == "permanent":
        return "the run is bound to the permanent bucket, and a short-lived test bucket was asked for"
    if short_lived is False and binding.bucket_mode == "short_lived":
        return "the run is bound to a short-lived test bucket, and the permanent bucket was asked for"
    if binding.bucket_mode == "permanent" and binding.bucket != configuration["S3_BUCKET"]:
        return "the binding's permanent bucket is not the bucket named by S3_BUCKET"
    if binding.bucket_mode == "short_lived" and binding.bucket != short_lived_bucket_name(configuration["S3_BUCKET"], binding.run_id):
        return "the binding's test bucket is not the short-lived bucket of this run"
    if binding.backend == "environment" and binding.state_keys != [str(state_file(configuration["ENVIRONMENT"]))]:
        return "the binding's state file is not this environment's local state file"
    return None


def adoption_problem(creation: str, *, exists: bool, owned: bool, empty: bool, short_lived: bool) -> str | None:
    """Why this run may not use the bucket with its bucket name, or None when it may create it, keep using it or share the project's."""
    if creation == "none" and exists and short_lived:
        return "a bucket with this test's bucket name already exists and this run did not create it"
    if creation == "none" and exists and not owned:
        return "the project's bucket name belongs to a bucket this account does not own"
    if creation == "attempted" and exists and not (owned and empty):
        return "the bucket from this run's interrupted creation is not an empty bucket of this account"
    if creation == "created" and not exists:
        return "this run's bucket no longer exists"
    if creation == "created" and not owned:
        return "this run's bucket is not owned by this account any more"
    return None


def head_answers(aws: Aws, bucket: str, *options: str, absent: tuple[str, ...], timeout: float) -> bool:
    """Whether S3 answered a head-bucket call with the bucket. False only on one of its own codes ``absent``: a reply of another form raises ``AwsError``."""
    found = aws.answer("s3api", "head-bucket", "--bucket", bucket, *options, absent=absent, timeout=timeout)
    if not found.absent and not isinstance(found.reply, dict):
        raise AwsError("aws s3api head-bucket gave a reply of another form")
    return not found.absent


def owned(aws: Aws, bucket: str, account: str) -> bool:
    return head_answers(aws, bucket, "--expected-bucket-owner", account, absent=("(403)", "AccessDenied"), timeout=AWS_TIMEOUT_SECONDS)


def empty(aws: Aws, bucket: str) -> bool:
    listing = aws.call("s3api", "list-object-versions", "--bucket", bucket, "--max-items", "1")
    return not listing.get("Versions") and not listing.get("DeleteMarkers")


def required_tags(configuration: dict[str, str]) -> dict[str, str]:
    return {"Project": configuration["PROJECT_NAME"], "Environment": configuration["ENVIRONMENT"]}


def bucket_exists(aws: Aws, bucket: str, timeout: float = AWS_TIMEOUT_SECONDS) -> bool:
    return head_answers(aws, bucket, absent=MISSING_BUCKET, timeout=timeout)


def read_settings(aws: Aws, bucket: str) -> dict[str, Any]:
    blocks = aws.call("s3api", "get-public-access-block", "--bucket", bucket, missing=("NoSuchPublicAccessBlockConfiguration",)) or {}
    tags = aws.call("s3api", "get-bucket-tagging", "--bucket", bucket, missing=("NoSuchTagSet",)) or {}
    return {
        "blocks": blocks.get("PublicAccessBlockConfiguration", {}),
        "versioning": aws.call("s3api", "get-bucket-versioning", "--bucket", bucket).get("Status", "never enabled"),
        "tags": {tag["Key"]: tag["Value"] for tag in tags.get("TagSet", [])},
    }


def problems(settings: dict[str, Any], tags: dict[str, str]) -> dict[str, str]:
    """Each required setting that S3 does not report, by the name of its repair."""
    found = {}
    off = [name for name in BLOCK_NAMES if settings["blocks"].get(name) is not True]
    if off:
        found["blocks"] = "a public access block of the bucket is not enabled"
    if settings["versioning"] != "Enabled":
        found["versioning"] = "versioning is not Enabled"
    if settings["tags"] != tags:
        found["tags"] = "the bucket tags differ from the required tags"
    return found


def repair(aws: Aws, bucket: str, name: str, tags: dict[str, str]) -> None:
    if name == "blocks":
        aws.call(
            "s3api", "put-public-access-block", "--bucket", bucket, "--public-access-block-configuration", ",".join(f"{block}=true" for block in BLOCK_NAMES)
        )
    elif name == "versioning":
        aws.call("s3api", "put-bucket-versioning", "--bucket", bucket, "--versioning-configuration", "Status=Enabled")
    elif name == "tags":
        tag_set = json.dumps({"TagSet": [{"Key": key, "Value": value} for key, value in tags.items()]})
        aws.call("s3api", "put-bucket-tagging", "--bucket", bucket, "--tagging", tag_set)


def location_names(location: object, bucket: str) -> bool:
    """Whether ``location``, the Location of a create-bucket reply, names exactly ``bucket``: the virtual-hosted address of S3 for it
    (``http://<bucket>.s3.amazonaws.com/``, with or without a region, by HTTP or HTTPS) or its path (``/<bucket>``). Anything else names no bucket of this
    run. A runner deletes a test bucket only when its binding holds such a Location (card "deletions without a creation proof", round 2)."""
    if not isinstance(location, str) or not bucket:
        return False
    name = re.escape(bucket)
    return re.fullmatch(rf"https?://{name}\.s3(?:[.-][a-z0-9-]+)?\.amazonaws\.com/|/{name}", location) is not None


def removal_proven(binding: Mapping[str, Any]) -> bool:
    """Whether a binding proves that its bucket may be removed: a short-lived bucket, made by this run, whose create call's own reply named it. This is the one
    rule of the teardown and of every clean-up helper of a runner. A field that says "created" with no such reply proves nothing."""
    created = binding.get("bucket_mode") == "short_lived" and binding.get("bucket_creation") == "created"
    return created and location_names(binding.get("bucket_location"), str(binding.get("bucket") or ""))


def binding_path(path: Path) -> Path | None:
    """The binding file that ``path`` names: a relative path is read from the repository root, never from the working folder, and ``..`` parts are folded
    out. None when the file does not lie directly inside the runs folder, the only place a binding is written."""
    resolved = Path(os.path.normpath(ROOT / path))
    return resolved if resolved.parent == RUNS else None


def create(
    aws: Aws,
    configuration: dict[str, str],
    path: Path,
    backend: str = "environment",
    provision_host: bool = True,
    short_lived: bool = False,
    new_state: bool = False,
) -> int:
    named = binding_path(path)
    if named is None:
        advise(f"{BINDING_REFUSED}\n")
        return 1
    path = named
    try:
        binding = read_binding(path) if is_file(path) else new_binding(configuration, backend, provision_host, short_lived)
    except BindingError as error:
        return show_error(error)
    if binding.backend != backend:
        return show_advice(OTHER_BACKEND[backend])
    mode_problem = bucket_problem(binding, configuration, short_lived=short_lived)
    if mode_problem:
        return show_advice(mode_problem)
    if new_state and binding.backend == "environment":
        try:
            local_state.approve_new_state(Path(binding.state_keys[0]).parent)
        except local_state.LocalStateError as error:
            return show_error(error)
    if not is_file(path):
        binding.write(path)
    tags = required_tags(configuration)
    changes = []
    exists = bucket_exists(aws, binding.bucket)
    is_owned = exists and owned(aws, binding.bucket, configuration["AWS_ACCOUNT_ID"])
    is_empty = is_owned and binding.bucket_creation == "attempted" and empty(aws, binding.bucket)
    problem = adoption_problem(binding.bucket_creation, exists=exists, owned=is_owned, empty=is_empty, short_lived=binding.bucket_mode == "short_lived")
    if problem:
        return show_advice(problem)
    if not exists:
        binding.bucket_creation = "attempted"
        binding.write(path)
        reply = aws.call("s3api", "create-bucket", "--bucket", binding.bucket, "--create-bucket-configuration", f"LocationConstraint={binding.region}")
        location = reply.get("Location") if isinstance(reply, dict) else None
        binding.bucket_location = location if isinstance(location, str) and location_names(location, binding.bucket) else ""
        changes.append("bucket created")
    if binding.bucket_creation == "attempted":
        binding.bucket_creation = "created"
        binding.write(path)
    for name in problems(read_settings(aws, binding.bucket), tags):
        repair(aws, binding.bucket, name, tags)
        changes.append(f"{name} set")
    left = problems(read_settings(aws, binding.bucket), tags)
    if left:
        return show_advice(next(iter(left.values())))
    if binding.status != "verified":
        binding.status = "verified"
        binding.write(path)
    state = "state of this run alone" if binding.backend == "local" else "state in the environment's local state folder"
    sys.stdout.write(
        f"run {binding.run_id}: {', '.join(changes) if changes else 'no change'}; {state}; S3 reports all four public access blocks and versioning enabled\n"
    )
    return 0


OLDER_NOT_STRICT = (
    "the run's older creation record created.json or the creation record beside the state is not strict UTF-8 JSON of its expected form, so the binding "
    "was not moved: restore the file from your own backup"
)


def bring_older_record(folder: Path, older: Path, run_id: str) -> None:
    """Copy the entries of the run's older creation record that the state file holds into the creation record beside the state, under the state lock. The
    S3 release kept that record in the run's folder. This move of the binding is the one command that reads it there."""

    def refusal() -> Exception:
        return local_state.LocalStateError(OLDER_NOT_STRICT)

    with local_state.StateLock(folder, holder="binding move"):
        record = record_at(folder, refusal)
        held = local_state.managed_identities(folder / local_state.STATE_NAME)
        merged = with_older(record, read_json(older, refusal, list), run_id, held, refusal)
        if merged != record:
            write_record(folder, merged)


def migrate_binding(path: Path, configuration: dict[str, str]) -> int:
    """Move the run binding that an S3 release wrote to the environment's local state file, keeping the run's identity (its ID, commit, region, bucket and
    workspace) and its ownership records (the bucket creation and mode, the status, the host and what the run created). It runs only once the local state
    file is sealed, so a binding never points at a state file that no migration has put there."""
    named = binding_path(path)
    if named is None:
        advise(f"{BINDING_REFUSED}\n")
        return 1
    if not is_file(named):
        advise("no run binding to move\n")
        return 1
    try:
        record = read_binding(named)
    except BindingError as error:
        return show_error(error)
    if record.backend != "s3":
        advise("the run binding is not bound to the S3 backend, so there is nothing to move\n")
        return 1
    folder = state_file(configuration["ENVIRONMENT"]).parent
    if problem := local_state.state_problem(folder):
        return show_advice(problem)
    # A first-use approval alone passes the state check, but there is no state yet for the binding to name.
    if not is_file(folder / local_state.STATE_NAME) or local_state.read_seal(folder) is None:
        advise("the local state file is not there and sealed yet: migrate the state first, then move the binding\n")
        return 1
    older = ROOT / "runs" / record.run_id / OLDER_RECORD_FILE
    if local_state.identity(folder / local_state.STATE_NAME).resources and not is_file(older):
        return show_advice(
            "the state holds resources and the run's creation record created.json is not in this checkout, so nothing would count as created by the run: copy "
            "the run's files from the checkout that made it, as step 5 of the README's state migration lists them; a run that never applied has none, so bind "
            "the run again"
        )
    moved = replace(record, backend="environment", state_keys=[str(state_file(configuration["ENVIRONMENT"]))])
    if mode_problem := bucket_problem(moved, configuration):
        return show_advice(mode_problem)
    if is_file(older):
        try:
            bring_older_record(folder, older, record.run_id)
        except local_state.LocalStateError as error:
            return show_error(error)
    moved.write(named)
    sys.stdout.write(f"run {moved.run_id}: the binding now names the local state file; its run identity and ownership records are unchanged\n")
    return 0


def verify(aws: Aws, configuration: dict[str, str], path: Path) -> int:
    if not is_file(path):
        advise("no run binding: run create first\n")
        return 1
    try:
        binding = read_binding(path)
    except BindingError as error:
        return show_error(error)
    mode_problem = bucket_problem(binding, configuration)
    if mode_problem:
        return show_advice(mode_problem)
    if not bucket_exists(aws, binding.bucket):
        advise("the bound bucket does not exist\n")
        return 1
    found = problems(read_settings(aws, binding.bucket), required_tags(configuration))
    if found:
        return show_advice(next(iter(found.values())))
    sys.stdout.write(f"run {binding.run_id}: the bucket has every required setting\n")
    return 0


@operator_command
def main() -> int:
    """Run create or verify and return a non-zero code on a difference or a failure."""
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=["create", "verify", "migrate-binding"])
    parser.add_argument("--binding", type=Path, default=DEFAULT_BINDING, help="the run binding file; the default is runs/run_binding.json")
    parser.add_argument(
        "--backend",
        choices=list(BACKENDS),
        default="environment",
        help="create: environment keeps the state file of the environment, local keeps one for this run alone (add --given-host for a host that exists)",
    )
    parser.add_argument("--new-state", action="store_true", help="create: the environment has no state file yet; refused when a state file or a seal exists")
    parser.add_argument("--given-host", action="store_true", help="create: the host already exists, so Terraform plans and removes no host")
    parser.add_argument("--short-lived-bucket", action="store_true", help="create: a test's own bucket, named with the test suffix and the run")
    arguments = parser.parse_args()
    try:
        configuration = load_configuration()
        aws = Aws(configuration["AWS_PROFILE"], configuration["AWS_REGION"], keeps_errors=True)
        if arguments.command == "create":
            return create(aws, configuration, arguments.binding, arguments.backend, not arguments.given_host, arguments.short_lived_bucket, arguments.new_state)
        if arguments.command == "migrate-binding":
            return migrate_binding(arguments.binding, configuration)
        return verify(aws, configuration, arguments.binding)
    except (ConfigurationError, AwsError, local_state.LocalStateError, BindingError) as error:
        show_error(error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
