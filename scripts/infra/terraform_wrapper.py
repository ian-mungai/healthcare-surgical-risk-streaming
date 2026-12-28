"""Save a Terraform plan for this run and apply exactly the plan that was reviewed.

Run from the repository root under the project profile in ``.env``:

``.venv/bin/python -m scripts.infra.terraform_wrapper plan``
``.venv/bin/python -m scripts.infra.terraform_wrapper apply --confirm <CODE>``

``plan`` initialises Terraform on the run's local state file, saves the plan under ``runs/<RUN_ID>/plans/`` with its readable text and its JSON form and
binds the plan file's hash to the run's state location and to the state file's hash. It prints the resource changes and a confirmation code. ``apply``
refuses a changed plan file, a wrong code, a plan saved for another state location and a plan saved before the state file changed, then applies the exact
bytes it checked. An environment's state file lies in the private folder of ``scripts.infra.local_state``. Every command that reads or changes it holds the
project lock for its whole run (it waits up to ``LOCK_DEADLINE_SECONDS`` and then fails naming the holder), and refuses before Terraform starts when the seal
does not accept the file: missing, older, edited or of another lineage. An apply, also a failed one, seals the state it left and keeps one backup of it.
The creation record lies beside the state file as ``creation_record.json`` and is replaced whole under the same lock. Before an apply its intent is written
there: what the plan creates, what the state held and the configuration folder that Terraform works in. After the apply, also a failed, timed-out or
interrupted one, what it is proven to have created is recorded under its run and the intent is removed, in one write. The intent of a command that was killed
stays, and the next plan, apply, inventory or teardown plan of any run in any checkout completes the record first, in the name of the run that applied. A
state that Terraform could not save in the intent's configuration folder is moved to the recovery folder first, and the record is not completed while one
waits there. When that folder is gone, such a state is lost: the command says so and completes the record from the state file. A folder that cannot be
entered is not gone: its error stops the command and the intent stays. An entry leaves the record
when the state no longer holds its address and service ID, unless a ``moved`` block gave its resource a new address: the entry then takes that address and
keeps its run. Terraform's reply for the state is used only when it is whole: it names its format version
and shows exactly the managed resources that the state file holds. The JSON of a saved plan is used only when it is the whole plan for that whole state,
as the pinned Terraform writes it. One function judges every object of such a reply from one written table, for the plan, the apply, the destroy plan,
the teardown and the storage plan (``plan_judge``). A plan that deletes, replaces or drops what another run created, or that creates a resource while the
record names a resource of another run that the state holds, is refused, and so is its apply (``OTHER_RUN``): each run's teardown refuses what another run
created. A resource that was deleted outside Terraform is accepted only on Terraform's own word: the drift of an apply plan, which creates it again or,
without it in the configuration, drops it from the state, and for a destroy plan, which leaves it out, the drift of a refresh-only plan that is saved with it
and kept in the plan's binding as ``gone``. When another run created it, neither plan is accepted. Each run has its own copy of the configuration, and no
Terraform variable of the caller reaches Terraform. The three heavy-job inputs come from the limits loader and are staged in the copy of a call that makes a
plan, and of no other call, so a limits file that the loader refuses stops a plan and never a read of the state. The wrapper reads no variable file. Before it
applies a plan it reads that plan's own JSON, and a plan whose three heavy inputs are not the whole numbers that the loader gives is refused. A plan that was
made with other numbers gets no confirmation code when it is saved, as a courtesy that writes no state. A destroy plan is not checked: the figure has no
effect when the host is destroyed. Terraform gets the run's bound region as ``aws_region`` after the variable file, which names no region, and ``.env``'s
AWS_REGION must equal it. Before it applies a plan that creates the host, the wrapper also refuses a plan whose AMI is not the one ``infra/ubuntu_build.json``
names now for the plan's region. A change of a root output counts as a change of the plan. ``plan --destroy`` saves a destroy plan the same way; this command
never applies one.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
from collections.abc import Callable, Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

from scripts.held_output import show_error
from scripts.infra import local_state
from scripts.infra.created import Intent, Record, identifier, intent_of, managed_resources, record_at, settled, write_record
from scripts.infra.local_state import LOCK_DEADLINE_SECONDS, LocalStateError, StateLock
from scripts.infra.plan_judge import ACCEPTED, NOT_WHOLE, Gone, deleted_outside, judge, names_format
from scripts.infra.state_bootstrap import BINDING_UNREADABLE, DEFAULT_BINDING, BindingError, RunBinding, bucket_problem, read_binding, run_suffix
from scripts.infra.strict_reply import decode_json, exists, is_file, is_folder, mode_at, read_json, strict_text
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.folder import list_folder
from scripts.ingestion.notice import FixedTextError, Problem, Refusal, RefusalCoded, describe_error
from scripts.ingestion.output_file import replace_owned_file
from scripts.operator_output import operator_command
from scripts.process import TimeoutExpired, partial_text, run_bytes, timeout_text
from scripts.project_config import ROOT, ConfigurationError, load_configuration
from scripts.stack.heavy_inputs import heavy_inputs_text
from scripts.stack.limits import LimitsError, load_limits

INIT_TIMEOUT_SECONDS = 600
PLAN_TIMEOUT_SECONDS = 900
APPLY_TIMEOUT_SECONDS = 1800
TAILSCALE_KEYS = ("TAILSCALE_CLIENT_ID", "TAILSCALE_AUDIENCE")


PRIVATE_VALUES = ((re.compile(r"\b\d{12}\b"), "<ACCOUNT>"), (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"), "<ADDRESS>"))


def sanitized(text: str) -> str:
    """The text with account numbers and network addresses replaced, for printing and for error messages."""
    for pattern, replacement in PRIVATE_VALUES:
        text = pattern.sub(replacement, text)
    return text


def save_raw(run_id: str, name: str, text: str) -> None:
    """Keep raw tool output in an owner-only file that the evidence export leaves out."""
    raw = ROOT / "runs" / run_id / "raw"
    raw.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor = os.open(raw / name, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w") as handle:
        handle.write(text)


def kept_note(run_id: str, name: str, text: str, what: str) -> str:
    """Keep ``text`` privately as ``name`` and return the clause that tells where it is, or that it could not be kept. A failed write hides no error.

    The clause names the file by its fixed name in the run's raw folder and never by the run id, which a command reads from the binding file, an input."""
    try:
        save_raw(run_id, name, text)
    except OSError:
        return f"its {what} could not be kept"
    return f"its {what} is in the run's raw folder as {name}"


class WrapperError(RefusalCoded, RuntimeError):
    """The wrapper refused to continue or a Terraform call failed. Its text can hold a value of a file, a plan or the limits, so a command shows only its type
    name."""


class FixedWrapperError(WrapperError, FixedTextError):
    """A refusal whose whole text is fixed advice: constants, the run's names and counts, the fixed name of a run file that holds the figures, and never a
    value of a file, a plan, the limits or Terraform's output. A command shows it, with its closed codes when it holds them."""


STALE_LIMITS = "the limits changed after this plan was saved; save a new plan"
# The run file of the action that a refused saved plan was saved for.
PLAN_ACTION_FILE = "plan_action.txt"
STALE_PIN = "the Ubuntu pin changed after this plan was saved; save a new plan"
OTHER_REGION = "the plan was made for another region than the run is bound to; save a new plan"
OVERRIDDEN = "a variable file, a TF_VAR variable or a -var overrode a heavy input; the plan is refused"
OTHER_RUN = (
    "the plan creates a resource while the state holds a resource that another run created, or deletes, replaces or drops a resource that another run created, "
    "and no run deletes what another run created: use that run's binding, or destroy that run first with its binding (make teardown-plan, then make "
    "host-destroy), then save a new plan"
)
OTHER_LOCATION = "Terraform's backend or workspace is not this run's binding; bind the run again"


PINNED_TERRAFORM = ".tools/bin/terraform"


def pinned_terraform() -> Path:
    """The project's own pinned Terraform, the only Terraform this project runs. A missing copy is never replaced by the computer's."""
    path = ROOT / PINNED_TERRAFORM
    if not is_file(path) or not os.access(path, os.X_OK):
        raise FixedWrapperError(f"the pinned Terraform is missing or not an executable file at {PINNED_TERRAFORM}; run `make setup` to install it")
    return path


CONFIGURATION_PARTS = ("modules", "environments")
UBUNTU_BUILD_FILE = "ubuntu_build.json"
HEAVY_INPUTS_FILE = "heavy_inputs.tfvars.json"
HEAVY_INPUT_NAMES = ("host_reserve_mib", "always_on_limits_mib", "spark_limit_mib")


def run_variables(run: RunBinding, configuration: dict[str, str]) -> dict[str, str]:
    """The Terraform variables that come from the run and not from the environment's variable file."""
    values = {
        "data_bucket_name": run.bucket,
        "aws_profile": configuration["AWS_PROFILE"],
        "provision_host": "true" if run.provision_host else "false",
        "aws_region": run.region,
    }
    if run.bucket_mode == "short_lived":
        values["test_run_id"] = run_suffix(run.run_id)
    return values


def region_problem(run: RunBinding, configuration: dict[str, str]) -> str | None:
    """Why the run may not go on: its bound region is not the AWS_REGION of ``.env``. The binding's region is the one that Terraform and the backend get."""
    if run.region != configuration["AWS_REGION"]:
        return "the run is bound to a region other than the AWS_REGION of .env; bind the run again or correct AWS_REGION"
    return None


def backend_arguments(run: RunBinding) -> list[str]:
    """The one backend setting that ``infra/versions.tf`` leaves open: the path of the run's local state file."""
    return [f"-backend-config=path={run.state_keys[0]}"]


def state_location(run: RunBinding) -> dict[str, Any]:
    return {"backend": run.backend, "bucket": run.bucket, "workspace": run.workspace, "keys": run.state_keys, "region": run.region}


def state_folder_of(run: RunBinding) -> Path:
    return Path(run.state_keys[0]).parent


@contextlib.contextmanager
def errored_state_kept(run: RunBinding) -> Iterator[None]:
    """Keep the state that Terraform could not save when the block ends. After an error in the block a failure to keep it goes into the private note and the
    block's own error is raised; without one the failure is raised."""
    try:
        yield
    except BaseException:
        try:
            preserve_errored(run)
        except Exception as error:
            kept_note(run.run_id, "errored_state_not_kept.txt", f"{describe_error(error)}\n", "reason why the newer state was not moved")
        raise
    preserve_errored(run)


@contextlib.contextmanager
def state_session(run: RunBinding, holder: str) -> Iterator[Path]:
    """Hold the project lock on the environment's state folder and refuse a state file that the seal does not accept, before Terraform starts.

    A run bound to ``local`` keeps a state file of its own that no other run reads, so it takes neither the lock nor the seal.
    """
    folder = state_folder_of(run)
    if run.backend != "environment":
        preserve_errored(run)
        problem = local_state.errored_problem(folder)
        if problem:
            raise LocalStateError(f"refused before Terraform starts: {problem}")
        with errored_state_kept(run):
            yield folder
        return
    local_state.ensure_folder(folder)
    with StateLock(folder, deadline_seconds=LOCK_DEADLINE_SECONDS, holder=holder):
        preserve_errored(run)
        problem = local_state.state_problem(folder)
        if problem:
            raise LocalStateError(f"refused before Terraform starts: {problem}")
        with errored_state_kept(run):
            yield folder


def preserve_errored(run: RunBinding) -> None:
    """Keep the ``errored.tfstate`` that Terraform left in the run's configuration folder in the recovery folder of the state folder, before anything else
    can refresh the folder."""
    local_state.keep_errored(configuration_folder(run), state_folder_of(run))


def seal_applied_state(run: RunBinding) -> None:
    """Seal the state that an apply left and keep one backup of it. A state file that is not there leaves nothing to seal, and neither does a run whose
    Terraform could not save its state: its newer state is kept for the owner and the older file is not sealed again."""
    folder = state_folder_of(run)
    preserve_errored(run)
    if local_state.errored_problem(folder) is not None:
        return
    if run.backend == "environment" and exists(folder / local_state.STATE_NAME):
        local_state.seal(folder)
        local_state.back_up(folder)


def state_sha256(run: RunBinding) -> str:
    """The SHA-256 of the run's state file, or an empty string when it does not exist."""
    path = Path(run.state_keys[0])
    return hashlib.sha256(path.read_bytes()).hexdigest() if is_file(path) else ""


def state_moved_problem(run: RunBinding, saved: dict[str, Any]) -> str | None:
    """The refusal for a plan saved before the state file changed, or None. A run with a state file of its own is not checked."""
    if run.backend == "environment" and saved.get("state_sha256") != state_sha256(run):
        return "the state changed after this plan was saved; save a new plan"
    return None


def clean_environment(environment: Mapping[str, str]) -> dict[str, str]:
    """The caller's environment without any Terraform variable, so none can change the workspace, the inputs or the arguments."""
    return {name: value for name, value in environment.items() if not name.startswith("TF_")} | {"TF_IN_AUTOMATION": "1"}


def effective_location_problems(run: RunBinding, backend_record: dict[str, Any], workspace: str) -> list[str]:
    """Each difference between the backend and workspace Terraform initialised and this run's binding."""
    backend = backend_record.get("backend", {})
    kind = backend.get("type", "missing")
    if kind != "local":
        return [f"Terraform's backend type is {kind}, not local"]
    problems = ["Terraform's backend path differs from this run's binding"] if backend.get("config", {}).get("path") != run.state_keys[0] else []
    if workspace != run.workspace:
        problems.append(f"Terraform selected the workspace {workspace}, not {run.workspace}")
    return problems


def configuration_folder(run: RunBinding) -> Path:
    return ROOT / ".tools" / "terraform" / run.run_id / "config"


def configuration_files(source: Path) -> list[Path]:
    """The top-level files a run's copy takes: the Terraform files, the pinned Ubuntu build and the provider lock, and no unasked variable file. A folder
    that cannot be listed is an error, never a folder with no Terraform file."""
    return [*(item for item in list_folder(source, "*.tf") if item.name != "backend_override.tf"), source / UBUNTU_BUILD_FILE, source / ".terraform.lock.hcl"]


def not_strict(what: str) -> Callable[[], Exception]:
    """The refusal of ``what`` when it is not strict UTF-8 JSON of its form: a fixed text that names the document and holds no value of it."""
    return lambda: FixedWrapperError(f"{what} is not strict UTF-8 JSON of its expected form, so it was not used")


def heavy_inputs() -> str:
    """The three numbers of the heavy-job figure, from the limits loader, the one validated reader of the limits file. A refused file stops the run."""
    try:
        return heavy_inputs_text(load_limits(ROOT / "compose" / "limits.yml"))
    except LimitsError as error:
        raise FixedWrapperError(f"refused before Terraform starts: the limits file cannot give the heavy-job inputs: {describe_error(error)}") from error


def inputs_difference(plan: object) -> tuple[dict[str, object], dict[str, Any]] | None:
    """The heavy inputs that a plan's JSON records and the loader's current ones, or None when they are equal.

    A document of any other shape than ``{"variables": {name: {"value": whole number}}}`` for the three names differs, and none of its parts raises.
    """
    variables = plan.get("variables") if isinstance(plan, dict) else None
    recorded = variables if isinstance(variables, dict) else {}
    planned = {name: recorded[name].get("value") if isinstance(recorded.get(name), dict) else None for name in HEAVY_INPUT_NAMES}
    current = decode_json(heavy_inputs(), not_strict("the heavy-job inputs of the limits loader"), dict)
    exact = all(isinstance(value, int) and not isinstance(value, bool) for value in planned.values())
    return None if exact and planned == current else (planned, current)


def stale_inputs_problem(plan: object) -> str | None:
    """The refusal for a plan made with other heavy inputs than the limits file gives now, or None."""
    difference = inputs_difference(plan)
    if difference is None:
        return None
    planned, current = difference
    return f"{STALE_LIMITS}: the plan was made with {planned} and the limits now give {current}"


def pinned_ami(region: object) -> str | None:
    """The AMI that the Ubuntu pin file names now for ``region``, or None when the file, the region or the AMI is missing or not text."""
    try:
        amis = read_json(ROOT / "infra" / UBUNTU_BUILD_FILE, lambda: ValueError("not strict UTF-8 JSON"), dict).get("amis")
        ami = amis.get(region) if isinstance(amis, dict) and isinstance(region, str) else None
    except OSError, ValueError, AttributeError:
        return None
    return ami if isinstance(ami, str) else None


def planned_host_image(plan: object) -> tuple[bool, object, object]:
    """Whether the plan creates the host, the AMI that it gives the host and the region it was made for. A document of any other shape creates no host."""
    if not isinstance(plan, dict):
        return False, None, None
    changes = plan.get("resource_changes")
    for change in changes if isinstance(changes, list) else []:
        if not isinstance(change, dict) or change.get("type") != "aws_instance" or change.get("name") != "host":
            continue
        inner = change.get("change")
        actions = inner.get("actions") if isinstance(inner, dict) else None
        if not isinstance(actions, list) or "create" not in actions:
            continue
        after = inner.get("after") if isinstance(inner, dict) else None
        variables = plan.get("variables")
        region = variables.get("aws_region") if isinstance(variables, dict) else None
        return True, after.get("ami") if isinstance(after, dict) else None, region.get("value") if isinstance(region, dict) else None
    return False, None, None


def stale_pin_problem(plan: object) -> str | None:
    """The refusal for a plan that creates the host with another AMI than the Ubuntu pin names now for the plan's region, or None.

    A host that already exists ignores a later AMI, so only a plan that creates the host is checked, and only an apply asks: a deploy to a host that was
    created has no use for the pin.
    """
    creates, planned, region = planned_host_image(plan)
    if not creates:
        return None
    current = pinned_ami(region)
    if isinstance(planned, str) and planned == current:
        return None
    return f"{STALE_PIN}: the plan creates the host from {planned!r} and the pin now gives {current!r}"


def plan_region_problem(run: RunBinding, plan: object) -> str | None:
    """The refusal for a plan whose own ``aws_region`` variable is not the run's bound region, or has no text value, or None."""
    variables = plan.get("variables") if isinstance(plan, dict) else None
    entry = variables.get("aws_region") if isinstance(variables, dict) else None
    planned = entry.get("value") if isinstance(entry, dict) else None
    if planned == run.region:
        return None
    return f"the plan was made for the region {planned!r} and the run is bound to {run.region!r}; save a new plan"


def environment_override_problems(environment: Mapping[str, str]) -> list[str]:
    """Each TF_VAR variable that names a heavy input, found by its name alone. The limits loader alone gives them."""
    return [
        f"the environment variable TF_VAR_{name} sets {name}, which only the limits file gives" for name in HEAVY_INPUT_NAMES if f"TF_VAR_{name}" in environment
    ]


def overridden_inputs_problem(plan: object) -> str | None:
    """The refusal for a saved plan that Terraform made with other heavy inputs than the loader gives, whatever overrode them, or None."""
    difference = inputs_difference(plan)
    if difference is None:
        return None
    planned, current = difference
    return (
        "a variable file, a TF_VAR variable or a -var overrode a heavy input: "
        f"the plan was made with {planned} and the limits file gives {current}; the plan is refused"
    )


def prepare_configuration(run: RunBinding, inputs: str | None = None) -> Path:
    """Give the run its own copy of the Terraform configuration with its own backend override, apart from every other run.

    ``inputs`` is the heavy-job inputs text of a call that makes a plan. It is staged under a name that Terraform does not load unasked, and the plan
    command passes it as its last variable file. A call that only reads state gets none, so a limits file that the loader refuses never stops it.
    """
    target = configuration_folder(run)
    target.mkdir(parents=True, exist_ok=True)
    preserve_errored(run)
    for stale in target.iterdir():
        if stale.name != ".terraform":
            shutil.rmtree(stale) if is_folder(stale) else stale.unlink()
    source = ROOT / "infra"
    for item in configuration_files(source):
        shutil.copy2(item, target / item.name)
    for part in CONFIGURATION_PARTS:
        shutil.copytree(source / part, target / part, ignore=shutil.ignore_patterns("*.auto.tfvars", "*.auto.tfvars.json"))
    if inputs is not None:
        (target / HEAVY_INPUTS_FILE).write_text(inputs)
    return target


def plan_binding(run: RunBinding, plan: bytes, action: str) -> dict[str, Any]:
    """The record that ties a saved plan file to its action, its run and the state location it was saved for."""
    return {"plan_sha256": hashlib.sha256(plan).hexdigest(), "action": action, "run_id": run.run_id, "state_location": state_location(run)}


def binding_problems(run: RunBinding, saved: dict[str, Any], plan: bytes, code: str, action: str) -> list[Problem]:
    """Each reason to refuse the saved plan, checked before Terraform runs. Each text is fixed advice."""
    problems = []
    if run.status != "verified":
        problems.append(Problem(Refusal.RUN_NOT_VERIFIED, "the run's state location is not verified"))
    if saved["action"] != action:
        problems.append(Problem(Refusal.PLAN_OTHER_ACTION, "the plan was saved for another action; save a plan for this one"))
    if saved["state_location"] != state_location(run) or saved["run_id"] != run.run_id:
        problems.append(Problem(Refusal.PLAN_OTHER_LOCATION, "the plan was saved for a different state location than this run's"))
    if hashlib.sha256(plan).hexdigest() != saved["plan_sha256"]:
        problems.append(Problem(Refusal.PLAN_FILE_CHANGED, "the saved plan file differs from the plan that was reviewed"))
    elif code != saved["plan_sha256"][:12]:
        problems.append(Problem(Refusal.PLAN_CODE_DIFFERS, "the confirmation code does not equal the reviewed plan"))
    return problems


def terraform(run: RunBinding, arguments: list[str], timeout: float) -> str:
    command = [f"-chdir={configuration_folder(run)}", *arguments]
    name = f"terraform_{arguments[0]}_failure.txt"
    program = pinned_terraform()
    try:
        # The child inherits the project lock, so a Terraform that outlives a killed wrapper keeps the state locked until it has stopped writing.
        # Read as the bytes Terraform wrote: no locale decoder sits between them and the strict UTF-8 check.
        result = run_bytes(
            str(program), command, cwd=ROOT, env=clean_environment(os.environ), timeout=timeout, pass_fds=local_state.held_descriptors(state_folder_of(run))
        )
    except TimeoutExpired as error:
        partial = partial_text(error.stdout) + partial_text(error.stderr)
        note = f"; {kept_note(run.run_id, name, partial, 'partial output')}" if partial else ""
        raise FixedWrapperError(timeout_text(f"terraform {arguments[0]}", timeout) + note) from None
    stdout, whole = strict_text(result.stdout), strict_text(result.stdout + result.stderr)
    if result.returncode != 0:
        kept = kept_note(run.run_id, name, whole, "full output") if whole is not None else "its full output is not UTF-8 text and was not kept"
        raise FixedWrapperError(f"terraform {arguments[0]} failed; {kept}")
    if stdout is None:
        raise FixedWrapperError(f"terraform {arguments[0]} wrote output that is not UTF-8 text")
    return stdout


def load_run(path: Path) -> RunBinding:
    if not is_file(path):
        raise FixedWrapperError("no run binding: run the state bootstrap step first")
    try:
        return read_binding(path)
    except BindingError:
        raise FixedWrapperError(BINDING_UNREADABLE) from None


def preflight(run: RunBinding, configuration: dict[str, str]) -> None:
    """Refuse a binding that does not fit ``.env`` before the lock is taken or Terraform starts."""
    mode_problem = bucket_problem(run, configuration)
    if mode_problem:
        raise FixedWrapperError(f"refused before any plan or change: {mode_problem}")
    mismatch = region_problem(run, configuration)
    if mismatch:
        raise FixedWrapperError(f"refused before any plan or change: {mismatch}")


def initialise(run: RunBinding, configuration: dict[str, str], inputs: str | None = None) -> None:
    """Initialise the run's own configuration copy and refuse when Terraform's backend or workspace is not the bound one. ``inputs`` is for a plan only."""
    preflight(run, configuration)
    folder = prepare_configuration(run, inputs)
    problem = local_state.errored_problem(state_folder_of(run))
    if problem:
        raise LocalStateError(f"refused before Terraform starts: {problem}")
    terraform(run, ["init", "-input=false", "-reconfigure", *backend_arguments(run)], INIT_TIMEOUT_SECONDS)
    record_file = folder / ".terraform" / "terraform.tfstate"
    record = read_json(record_file, not_strict("Terraform's record of the run's backend"), dict) if is_file(record_file) else {}
    problems = effective_location_problems(run, record, terraform(run, ["workspace", "show"], PLAN_TIMEOUT_SECONDS).strip())
    if problems:
        kept = kept_note(run.run_id, "terraform_location.txt", "; ".join(problems), "record of the figures")
        raise FixedWrapperError(f"refused before any plan or change: {OTHER_LOCATION}; {kept}")


def approved_plan_copy(run: RunBinding, plan: bytes) -> Path:
    """Write the exact bytes that were checked to an owner-only file of this invocation alone, so the plan shown and applied is the plan checked."""
    descriptor, name = tempfile.mkstemp(dir=configuration_folder(run), prefix="approved_", suffix=".tfplan")
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(plan)
    return Path(name)


def write_private(folder: Path, name: str, content: str | bytes) -> None:
    """Write a raw plan file in ``folder`` that only its owner can read, whatever mode an earlier file had. An earlier file is replaced only by a whole new
    one, so a write that fails leaves it as it was."""
    replace_owned_file(folder / name, content, state_root=folder, mode=0o600)


RECORD_NOT_STRICT = (
    "the creation record beside the state is not strict UTF-8 JSON of its expected form, so it was not used: restore creation_record.json from your own "
    "backup of the state folder"
)


def read_plan(
    text: str, refusal: Callable[[], Exception], state: dict[str, Any], created: list[dict[str, str]], run_id: str, *, destroys: bool, gone: Gone = ()
) -> tuple[dict[str, Any], bool]:
    """The one reader of Terraform's JSON of a saved plan, for a plan, an apply and a destroy: the document when the one judge (``plan_judge``) finds it
    whole for ``state``, the whole state that the command read under its lock, else ``refusal``. The second value says whether the whole plan touches what
    another run created by the record's ``created`` entries, which each caller refuses in its own words (``OTHER_RUN``)."""
    plan: dict[str, Any] = decode_json(text, refusal, dict)
    verdict = judge(plan, state, created, run_id, destroys=destroys, gone=gone)
    if verdict == NOT_WHOLE:
        raise refusal()
    return plan, verdict != ACCEPTED


def read_state(run: RunBinding) -> dict[str, Any]:
    """Terraform's reply for the run's state, for a caller that only looks for the host."""
    state: dict[str, Any] = decode_json(terraform(run, ["show", "-json"], PLAN_TIMEOUT_SECONDS), not_strict("the run's state JSON"), dict)
    return state


def shown_state(run: RunBinding) -> dict[str, Any]:
    """The run's whole state as Terraform shows it, for a caller that judges what a run created. A reply that does not show exactly the managed resources of
    the state file is refused, so a partial one is never read as "nothing is there"."""
    state = read_state(run)
    whole = names_format(state)
    if not whole or sorted((item["address"], identifier(item)) for item in managed_resources(state)) != local_state.managed_identities(Path(run.state_keys[0])):
        raise FixedWrapperError("Terraform's reply does not show the whole state that the state file holds, so it was not used: run the command again")
    return state


def state_json(run: RunBinding, configuration: dict[str, str]) -> dict[str, Any]:
    """The run's current Terraform state, read from its local state file, for a caller that must reach the host whatever the creation record holds, to stop
    it for example."""
    preflight(run, configuration)
    with state_session(run, "state read"):
        initialise(run, configuration)
        return read_state(run)


def settled_state(run: RunBinding, configuration: dict[str, str]) -> tuple[dict[str, Any], list[dict[str, str]]]:
    """The run's whole state and what each run created in it, after the creation record is completed, for a caller that judges ownership."""
    preflight(run, configuration)
    with state_session(run, "state read"):
        initialise(run, configuration)
        return settle_record(run)


def creation_record(run: RunBinding) -> Record:
    """The creation record beside the run's state file, which every run and checkout of the environment shares."""
    return record_at(state_folder_of(run), lambda: FixedWrapperError(RECORD_NOT_STRICT))


def pending_intent(run: RunBinding) -> Intent | None:
    """The intent of an apply whose creations the record does not hold yet."""
    return creation_record(run).intent


def settle_record(run: RunBinding) -> tuple[dict[str, Any], list[dict[str, str]]]:
    """Complete the creation record from the whole state and return both: the entries that the state no longer holds leave it, the entry of a moved resource
    takes its new address, what the pending intent is proven to have created is added under the run that applied, and the intent is removed, in one write.
    The caller holds the state lock.

    A state that Terraform could not save where the intent's apply ran is moved to the recovery folder first, whichever checkout that was, and the record is
    not completed while a state waits there: the state file is then the older one. When that configuration folder is gone, such a state is lost. A folder
    that cannot be read is not gone: its error stops the command and the intent stays."""
    folder, record = state_folder_of(run), creation_record(run)
    lost = False
    if record.intent is not None:
        source = Path(record.intent.configuration)
        lost = mode_at(source, follow=False) is None
        local_state.keep_errored(source, folder)
    problem = local_state.errored_problem(folder)
    if problem:
        raise LocalStateError(f"refused before Terraform starts: {problem}")
    state = shown_state(run)
    complete = settled(record, state)
    if complete != record:
        write_record(folder, complete)
    if lost:
        sys.stdout.write(
            f"run {run.run_id}: the configuration folder of an apply that was stopped is gone, so a state that Terraform could not save there is lost: "
            "the creation record was completed from the state file\n"
        )
    return state, complete.created


def write_intent(run: RunBinding, plan: dict[str, Any], state: dict[str, Any]) -> None:
    """Record what the apply of the whole ``plan`` to ``state`` is about to create. The caller has completed the record of an earlier apply."""
    intent = intent_of(run.run_id, configuration_folder(run), plan, state)
    write_record(state_folder_of(run), replace(creation_record(run), intent=intent))


def close_failed_apply(run: RunBinding) -> None:
    """Seal the state that a failed, timed-out or interrupted apply left and complete the creation record. What fails here is kept privately and never
    replaces the apply's own error: the intent stays, and the next command completes the record."""
    try:
        seal_applied_state(run)
        if pending_intent(run) is not None:
            settle_record(run)
    except Exception as error:
        kept_note(run.run_id, "failed_apply_record.txt", f"{describe_error(error)}\n", "reason why the creation record is not complete")


def refreshed_deletes(run: RunBinding, variables: list[str], folder: Path, refusal: Callable[[], Exception]) -> list[list[str]]:
    """What a refresh-only plan says was deleted outside Terraform, as the type, service ID and deposed key of each object. The pinned Terraform leaves
    such an object out of a destroy plan and writes no drift into it, so this is its only word for an object of the state that the destroy plan does not
    delete. The plan changes nothing and is not kept."""
    candidate = folder / "destroy_refresh_candidate.tfplan"
    try:
        terraform(run, ["plan", "-refresh-only", "-input=false", "-no-color", *variables, f"-out={candidate}"], PLAN_TIMEOUT_SECONDS)
        reply = terraform(run, ["show", "-json", str(candidate)], PLAN_TIMEOUT_SECONDS)
    finally:
        candidate.unlink(missing_ok=True)
    gone = deleted_outside(decode_json(reply, refusal, dict))
    if gone is None:
        raise refusal()
    return gone


def plan_label(action: str, *, changes: int, reviewed_exists: bool) -> str:
    """The name a saved plan gets: a later apply plan with no change is kept beside the reviewed plan, not over it.

    A destroy plan always takes the name the teardown's approval and apply read, so a new approval never names an earlier plan.
    """
    return f"{action}_check" if action == "apply" and changes == 0 and reviewed_exists else action


def plan_changes(plan: dict[str, Any]) -> list[tuple[str, str]]:
    """Each resource and each root output that the plan changes, as its actions and its address, in plan order. A change of an output alone counts: its new
    value reaches the deploy only when the plan is applied."""
    resources = [(change["change"]["actions"], change["address"]) for change in plan.get("resource_changes", [])]
    outputs = [(change["actions"], f"output.{name}") for name, change in sorted(plan.get("output_changes", {}).items())]
    return [("/".join(actions), address) for actions, address in [*resources, *outputs] if actions != ["no-op"]]


def save_plan(run: RunBinding, configuration: dict[str, str], action: str) -> int:
    """Save the plan with its text, JSON and binding, print its changes and return how many resources and outputs change. The binding of a destroy plan
    also keeps, as ``gone``, each object of the state that a refresh-only plan names as deleted outside Terraform."""
    if run.status != "verified":
        raise FixedWrapperError("the run's bucket is not verified: run the state bootstrap step")
    inputs = heavy_inputs()
    overrides = environment_override_problems(os.environ)
    if overrides:
        raise FixedWrapperError("refused before Terraform starts: " + "; ".join(overrides))
    preflight(run, configuration)
    with state_session(run, "plan"):
        folder = ROOT / "runs" / run.run_id / "plans"
        folder.mkdir(parents=True, exist_ok=True)
        folder.chmod(0o700)
        candidate = folder / f"{action}_candidate.tfplan"
        initialise(run, configuration, inputs)
        state, created = settle_record(run)
        missing = sorted(key for key in TAILSCALE_KEYS if not configuration.get(key))
        if missing:
            raise FixedWrapperError(f".env: missing values for: {', '.join(missing)}")
        values = run_variables(run, configuration) | {key.lower(): configuration[key] for key in TAILSCALE_KEYS}
        # The limits loader's file is the last variable file, so no other source of a heavy input can win over it.
        variables = [
            f"-var-file=environments/{configuration['ENVIRONMENT']}.tfvars",
            *[f"-var={name}={value}" for name, value in values.items()],
            f"-var-file={HEAVY_INPUTS_FILE}",
        ]
        terraform(
            run, ["plan", "-input=false", "-no-color", *(["-destroy"] if action == "destroy" else []), *variables, f"-out={candidate}"], PLAN_TIMEOUT_SECONDS
        )
        plan_json = terraform(run, ["show", "-json", str(candidate)], PLAN_TIMEOUT_SECONDS)
        destroys = action == "destroy"
        partial = "no confirmation code: the JSON of the saved plan does not show the whole plan, so it was not used: save the plan again"
        gone: list[list[str]] = []
        if destroys and judge(decode_json(plan_json, lambda: FixedWrapperError(partial), dict), state, created, run.run_id, destroys=True) == NOT_WHOLE:
            gone = refreshed_deletes(run, variables, folder, lambda: FixedWrapperError(partial))
        plan_document, other = read_plan(plan_json, lambda: FixedWrapperError(partial), state, created, run.run_id, destroys=destroys, gone=gone)
        if other:
            raise FixedWrapperError(f"no confirmation code: {OTHER_RUN}")
        for item in managed_resources(state):
            if [item["type"], identifier(item), item.get("deposed_key", "")] in gone:
                sys.stdout.write(
                    f"deleted outside Terraform, so the destroy plan leaves it out and the teardown still checks that it is gone: {item['address']}\n"
                )
        # The figure has no effect when the host is destroyed, so a destroy plan is not checked. For an up plan this notice only spares a confirmation code that
        # apply_plan would refuse. It writes no state: the check that matters runs on the plan that is applied.
        overridden = overridden_inputs_problem(plan_document) if action == "apply" else None
        if overridden:
            kept = kept_note(run.run_id, "overridden_inputs.txt", overridden, "record of the figures")
            raise FixedWrapperError(f"no confirmation code: {OVERRIDDEN}; {kept}")
        counts: dict[str, int] = {}
        for actions, address in plan_changes(plan_document):
            counts[actions] = counts.get(actions, 0) + 1
            sys.stdout.write(f"{actions}: {address}\n")
        label = plan_label(action, changes=sum(counts.values()), reviewed_exists=is_file(folder / f"{action}.tfplan"))
        plan_file = folder / f"{label}.tfplan"
        plan = candidate.read_bytes()
        candidate.unlink()
        write_private(folder, f"{label}.tfplan", plan)
        write_private(folder, f"{label}.txt", terraform(run, ["show", "-no-color", str(plan_file)], PLAN_TIMEOUT_SECONDS))
        write_private(folder, f"{label}.json", plan_json)
        saved = plan_binding(run, plan, action) | {"state_sha256": state_sha256(run)} | ({"gone": gone} if destroys else {})
        write_private(folder, f"{label}_binding.json", json.dumps(saved, indent=2) + "\n")
        summary = ", ".join(f"{count} to {name}" for name, count in sorted(counts.items())) or "no change"
        sys.stdout.write(f"run {run.run_id}, {action} plan: {summary}\nfull plan text: {(folder / f'{label}.txt').relative_to(ROOT)}\n")
        if counts and action == "apply":
            sys.stdout.write(f"to apply exactly this plan after review: apply --confirm {saved['plan_sha256'][:12]}\n")
        return sum(counts.values())


def apply_plan(run: RunBinding, code: str, configuration: dict[str, str] | None = None) -> int:
    configuration = configuration or load_configuration()
    mode_problem = bucket_problem(run, configuration)
    if mode_problem:
        raise FixedWrapperError(f"refused before any change: {mode_problem}")
    mismatch = region_problem(run, configuration)
    if mismatch:
        raise FixedWrapperError(f"refused before any change: {mismatch}; then save a new plan")
    with state_session(run, "apply"):
        folder = ROOT / "runs" / run.run_id / "plans"
        plan_file = folder / "apply.tfplan"
        binding_file = folder / "apply_binding.json"
        if not is_file(plan_file) or not is_file(binding_file):
            raise FixedWrapperError("no saved apply plan for this run: run plan first")
        plan = plan_file.read_bytes()
        saved = read_json(binding_file, not_strict("the saved apply binding"), dict)
        problems = binding_problems(run, saved, plan, code, "apply")
        if problems:
            note = ""
            if any(problem.code == Refusal.PLAN_OTHER_ACTION for problem in problems):
                action = f"the saved plan is for the action {saved['action']!r}, and this command applies\n"
                note = "; " + kept_note(run.run_id, PLAN_ACTION_FILE, action, "record of the plan's action")
            raise FixedWrapperError("refused before any change: " + "; ".join(problems) + note).coded(*(problem.code for problem in problems))
        # The state of a killed apply has moved, so its record is completed before the plan can be refused as outdated.
        state, created = settle_record(run)
        changed = state_moved_problem(run, saved)
        if changed:
            raise FixedWrapperError(f"refused before any change: {changed}")
        approved = approved_plan_copy(run, plan)
        try:
            # The checks on the plan that is applied read its own JSON, from the exact bytes that were checked: the three numbers the loader gives now, the
            # pinned image of a created host and the region of the run's binding.
            partial = "refused before any change: the JSON of the saved plan does not show the whole plan, so it was not used: save a new plan"
            reply = terraform(run, ["show", "-json", str(approved)], PLAN_TIMEOUT_SECONDS)
            applied_plan, other = read_plan(reply, lambda: FixedWrapperError(partial), state, created, run.run_id, destroys=False)
            if other:
                raise FixedWrapperError(f"refused before any change: {OTHER_RUN}")
            stale = stale_inputs_problem(applied_plan)
            if stale:
                kept = kept_note(run.run_id, "stale_limits.txt", stale, "record of the figures")
                raise FixedWrapperError(f"refused before any change: {STALE_LIMITS}; {kept}")
            # The region comes before the pinned image: a plan made for another region names that cause, even where the pin has no image for that region.
            elsewhere = plan_region_problem(run, applied_plan)
            if elsewhere:
                kept = kept_note(run.run_id, "plan_region.txt", elsewhere, "record of the figures")
                raise FixedWrapperError(f"refused before any change: {OTHER_REGION}; {kept}")
            moved = stale_pin_problem(applied_plan)
            if moved:
                kept = kept_note(run.run_id, "stale_pin.txt", moved, "record of the figures")
                raise FixedWrapperError(f"refused before any change: {STALE_PIN}; {kept}")
            write_intent(run, applied_plan, state)
            try:
                output = terraform(run, ["apply", "-input=false", "-no-color", str(approved)], APPLY_TIMEOUT_SECONDS)
            except BaseException:
                close_failed_apply(run)
                raise
            seal_applied_state(run)
            kept = kept_note(run.run_id, "apply_output.txt", output, "raw output")
            sys.stdout.write(next((line for line in output.splitlines() if line.startswith("Apply complete")), "the apply finished") + f"; {kept}\n")
        finally:
            # A copy that cannot be removed hides no error of the apply. The next command that prepares the folder removes it.
            with contextlib.suppress(OSError):
                approved.unlink(missing_ok=True)
        settle_record(run)
        return 0


@operator_command
def main() -> int:
    """Save a plan or apply the reviewed plan and return a non-zero code on a refusal or a failure."""
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=["plan", "apply"])
    parser.add_argument("--destroy", action="store_true", help="plan: save a destroy plan")
    parser.add_argument("--confirm", default="", help="apply: the confirmation code that plan printed")
    parser.add_argument("--binding", type=Path, default=DEFAULT_BINDING, help="the run binding file; the default is runs/run_binding.json")
    arguments = parser.parse_args()
    try:
        configuration = load_configuration()
        run = load_run(arguments.binding)
        if arguments.command == "plan":
            save_plan(run, configuration, "destroy" if arguments.destroy else "apply")
            return 0
        return apply_plan(run, arguments.confirm, configuration)
    except (ConfigurationError, WrapperError, LocalStateError) as error:
        return show_error(error)


if __name__ == "__main__":
    sys.exit(main())
