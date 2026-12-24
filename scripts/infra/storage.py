"""Make the project's bucket on AIStor with Terraform: save a plan, stop for review and apply exactly the reviewed plan.

Run from the repository root under the project profile in ``.env``, through ``make``:

``make storage-up`` finds the host over Tailscale, reads the project user's name and password from the host's OpenBao into memory, saves a Terraform
plan of ``infra/storage`` and, when it changes anything, prints the changes and a confirmation code and stops for the owner's review.
``make storage-up CONFIRM=<CODE>`` applies exactly the reviewed plan. A run with nothing to change goes straight to the checks, so a second run changes nothing.
After a plan with no change or an apply, the command refuses a state file that holds either credential and asks AIStor, through the AWS command line,
whether the bucket's versioning is Enabled.

Before it reads anything from the host it refuses a provider lock (``infra/storage/.terraform.lock.hcl``) that holds no registry hashes: the owner's provider
lock step adds them, and Terraform would otherwise trust what it downloads. It also refuses a sign-in in OpenBao for any account but the project user that the
deploy makes (``compose_stack_aistor_project_user``), before Terraform starts.

The command signs in as the project user and never as root: AIStor's root pair stays in root-only files on the host, is used by the deploy only when the
project user's own sign-in is refused and is not read here. The read goes through the gateway's OpenBao route with the ``aistor`` service's own AppRole: the
command reads that role's secret ID over SSH (a root-only file on the host) and asks OpenBao for the secret at ``secret/services/aistor/aistor``, which only
that role reads. The two credentials reach Terraform only as the environment of its own process (the provider reads ``MINIO_USER`` and ``MINIO_PASSWORD``, and
takes them in no other form without writing them to the plan), and the AWS command line takes them only as ``AWS_ACCESS_KEY_ID`` and ``AWS_SECRET_ACCESS_KEY``
in the environment of its one call (the profile files stay off), never as an argument, a variable, a plan, a state or a printed line.
The state is the local file ``runs/<RUN_ID>/storage/terraform.tfstate``. Every wait has a deadline.
"""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import json
import os
import platform
import re
import shutil
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from scripts.exact_framing import WholeResponse, whole_reply
from scripts.held_output import show_error
from scripts.infra import local_state
from scripts.infra.host import HostError, host_peer, ssh_output
from scripts.infra.plan_judge import ACCEPTED, judge, names_format
from scripts.infra.state_bootstrap import DEFAULT_BINDING, RunBinding
from scripts.infra.strict_reply import decode_json, is_file, is_folder, read_json, strict_text
from scripts.infra.terraform_wrapper import (
    APPLY_TIMEOUT_SECONDS,
    INIT_TIMEOUT_SECONDS,
    OTHER_LOCATION,
    PLAN_TIMEOUT_SECONDS,
    WrapperError,
    clean_environment,
    kept_note,
    load_run,
    pinned_terraform,
    plan_changes,
    plan_label,
    sanitized,
    write_private,
)
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.folder import list_folder
from scripts.ingestion.notice import FixedTextError, describe_error
from scripts.operator_output import operator_command
from scripts.process import TimeoutExpired, partial_text, run_bytes, timeout_text
from scripts.project_config import ROOT, ConfigurationError, load_configuration
from scripts.stack.caddy import RoutesError, load_routes
from scripts.stack.yaml_text import load_yaml

SECRETS_DIRECTORY = "/opt/platform/secrets"
STATE_FILE = "/opt/platform/compose/aistor.state"
STORAGE_ROUTE = "aistor"
STORAGE_REGION = "us-east-1"
OPENBAO_ROUTE = "openbao"
OPENBAO_ROLE = "aistor"
OPENBAO_PATH = f"secret/data/services/{OPENBAO_ROLE}/aistor"
LOGIN_FORM = re.compile(r"[A-Za-z0-9_-]{16,128}")
TOKEN_FORM = re.compile(r"[A-Za-z0-9\-._~+/]+=*")
USER_FORM = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{2,63}")
PASSWORD_FORM = re.compile(r"[A-Za-z0-9_-]{16,128}")
GROUP_VARIABLES = Path(__file__).resolve().parents[2] / "ansible" / "group_vars" / "all.yml"
PROVIDER_BLOCK = re.compile(r'provider "registry\.terraform\.io/aminueza/minio" \{(.*?)^\}', re.DOTALL | re.MULTILINE)
HASH_LIST = re.compile(r"^\s*hashes\s*=\s*\[(.*?)^\s*\]", re.DOTALL | re.MULTILINE)
REGISTRY_HASH = re.compile(r'^\s*"zh:[0-9a-f]{64}",?\s*$', re.MULTILINE)
SSH_SECONDS = 30
OPENBAO_SECONDS = 15
CHECK_SECONDS = 60
WORKSPACE = "default"
SOURCE_FOLDER = Path("infra") / "storage"


# The fixed refusals of a reply or a record that is not strict UTF-8 JSON of its form. None holds a byte or a value of it.
MESSAGES = {
    "openbao_not_json": "OpenBao through the gateway answered with something that is not strict UTF-8 JSON of an object, so nothing in it was used",
    "backend_record": "Terraform's record of the run's backend is not strict UTF-8 JSON of an object, so the backend cannot be checked",
    "plan_json": "the JSON of the saved plan is not strict UTF-8 JSON of an object, so its changes cannot be listed",
    "apply_binding": "the saved apply binding of the run is not strict UTF-8 JSON of an object: run the command without a code first",
}


PLAN_PARTIAL = "no confirmation code: the JSON of the saved plan does not show the whole plan for the storage state, so it was not used: run the command again"


class StorageError(RuntimeError):
    """The storage command refused to continue, a wait passed its deadline or a call failed. A message holds no credential. Every raise is of the fixed
    subclass; this class is the one that callers catch."""


class FixedStorageError(StorageError, FixedTextError):
    """A storage refusal whose whole text is fixed advice: constants, a fixed reason, the type name of a cause and the name of the run file that holds a
    status, a bucket, a workspace or a path. A command shows it."""


FIGURES = "record of the figures"


@dataclass(frozen=True)
class Credentials:
    """The project user's name and password, read from the host's OpenBao. Neither is in the text form of the object."""

    user: str = field(repr=False)
    password: str = field(repr=False)


def expected_user() -> str:
    """The name of the project user that the deploy makes, from the group variables of the playbooks: the one account that this command signs in as."""
    try:
        document = load_yaml(GROUP_VARIABLES.read_text())
    except OSError:
        raise FixedStorageError("the group variables of the playbooks cannot be read") from None
    name = document.get("compose_stack_aistor_project_user") if isinstance(document, dict) else None
    if not (isinstance(name, str) and USER_FORM.fullmatch(name)):
        raise FixedStorageError("the group variables name no project user of the expected form")
    return name


def running_platform() -> str:
    """The platform of this computer in the form that ``terraform providers lock -platform`` takes."""
    system = platform.system().lower()
    machine = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine().lower(), platform.machine().lower())
    return f"{system}_{machine}"


def lock_problem(text: str) -> str | None:
    """Why the provider lock cannot be trusted, or None. It must hold, for the minio provider, the registry's hashes of the provider's packages (``zh:``)."""
    block = PROVIDER_BLOCK.search(text)
    listed = HASH_LIST.search(block.group(1)) if block else None
    if listed is not None and REGISTRY_HASH.search(listed.group(1)):
        return None
    return (
        "the provider lock infra/storage/.terraform.lock.hcl holds no hashes that the registry signed for the minio provider, so Terraform would trust what it "
        "downloads: the owner runs the provider lock step first "
        f"(.tools/bin/terraform -chdir=infra/storage providers lock -platform={running_platform()} -platform=linux_amd64) and commits the file"
    )


def require_provider_hashes(lock: Path) -> None:
    try:
        text = lock.read_text()
    except OSError:
        text = ""
    if (problem := lock_problem(text)) is not None:
        raise FixedStorageError(problem)


def endpoint(address: str, route: str = STORAGE_ROUTE) -> str:
    """The host name and the port of one route of the gateway (the AIStor route by default, the address of the S3 API over Tailscale)."""
    try:
        routes = [item for item in load_routes() if item.name == route]
    except RoutesError as error:
        raise FixedStorageError(f"the gateway's route list cannot be read: {describe_error(error)}") from None
    if len(routes) != 1:
        raise FixedStorageError(f"the gateway's route list must hold exactly one route named {route}")
    return f"{address}:{routes[0].port}"


def openbao_call(host: str, port: int, method: str, path: str, body: dict[str, Any] | None = None, token: str | None = None) -> tuple[int, dict[str, Any]]:
    """One call to OpenBao through the gateway over HTTPS. A failure to answer is a fixed message: the library's text may hold an address or a value."""
    if token is not None and TOKEN_FORM.fullmatch(token) is None:
        raise FixedStorageError("OpenBao gave a token of a form that a header cannot carry")
    connection = http.client.HTTPSConnection(host, port, timeout=OPENBAO_SECONDS)
    connection.response_class = WholeResponse
    try:
        connection.request(method, path, json.dumps(body) if body is not None else None, {"X-Vault-Token": token} if token else {})
        with connection.getresponse() as response:
            status, answer = whole_reply(response)
    except OSError, http.client.HTTPException:
        raise FixedStorageError("OpenBao through the gateway gave no answer: is the host up, and does the gateway's certificate match its name?") from None
    finally:
        connection.close()
    if not answer:
        return status, {}
    document: dict[str, Any] = decode_json(answer, lambda: StorageError(MESSAGES["openbao_not_json"]), dict)
    return status, document


def read_credentials(run_id: str, address: str) -> Credentials:
    """Read the project user's name and password from OpenBao as the ``aistor`` role, whose secret ID comes over SSH. A refusal is a fixed message.

    No file of AIStor's root pair is read. The secret ID file is the role's own, root-only on the host, and the role reads only the project user's path.
    """
    answer = ssh_output(run_id, address, f"sudo -n cat {SECRETS_DIRECTORY}/openbao/{OPENBAO_ROLE}.secret_id", SSH_SECONDS)
    login_id = (answer or "").removesuffix("\n")
    if LOGIN_FORM.fullmatch(login_id) is None:
        raise FixedStorageError("the host gave no valid OpenBao secret ID for the aistor role: the deploy creates the file, so run make host-up first")
    host, _, port = endpoint(address, OPENBAO_ROUTE).rpartition(":")
    status, document = openbao_call(host, int(port), "POST", "/v1/auth/approle/login", {"role_id": OPENBAO_ROLE, "secret_id": login_id})
    token = (document.get("auth") or {}).get("client_token")
    if status != 200 or not isinstance(token, str) or not token:
        kept = kept_note(run_id, "storage_openbao.txt", f"the login of the {OPENBAO_ROLE} role: HTTP {status}\n", FIGURES)
        raise FixedStorageError(f"OpenBao refused the login of the {OPENBAO_ROLE} role: the deploy makes the role, so run make host-up first; {kept}")
    try:
        status, document = openbao_call(host, int(port), "GET", f"/v1/{OPENBAO_PATH}", token=token)
    finally:
        with contextlib.suppress(StorageError):
            openbao_call(host, int(port), "POST", "/v1/auth/token/revoke-self", token=token)
    stored = (document.get("data") or {}).get("data") if status == 200 else None
    stored = stored if isinstance(stored, dict) else {}
    user, password = stored.get("user"), stored.get("password")
    if status != 200:
        kept = kept_note(run_id, "storage_openbao.txt", f"the read of the project user's sign-in: HTTP {status}\n", FIGURES)
        raise FixedStorageError(f"OpenBao holds no project user sign-in for the {OPENBAO_ROLE} role: the deploy makes it, so run make host-up first; {kept}")
    if not (isinstance(user, str) and USER_FORM.fullmatch(user) and isinstance(password, str) and PASSWORD_FORM.fullmatch(password)):
        raise FixedStorageError("the project user's sign-in in OpenBao is not of the expected form")
    if user != expected_user():
        raise FixedStorageError("the sign-in in OpenBao is for an account that is not the project user that the deploy makes: Terraform is not started with it")
    return Credentials(user, password)


def redact(text: str, credentials: Credentials) -> str:
    """The text with each credential, and each address, replaced."""
    for value in (credentials.password, credentials.user):
        text = text.replace(value, "<CREDENTIAL>")
    return sanitized(text)


def environment_for(credentials: Credentials) -> dict[str, str]:
    """The environment of a Terraform call: the caller's without any Terraform, MinIO or AWS variable, and with the provider's two."""
    kept = {name: value for name, value in clean_environment(os.environ).items() if not name.startswith(("MINIO_", "AWS_"))}
    return kept | {"MINIO_USER": credentials.user, "MINIO_PASSWORD": credentials.password}


def configuration_folder(run: RunBinding) -> Path:
    return ROOT / ".tools" / "terraform" / run.run_id / "storage"


def state_file(run: RunBinding) -> Path:
    return ROOT / "runs" / run.run_id / "storage" / "terraform.tfstate"


def plans_folder(run: RunBinding) -> Path:
    return ROOT / "runs" / run.run_id / "storage" / "plans"


ERRORED_STATE = "Terraform could not save the storage state and left newer state in a recovery folder, and no command deletes it"


def errored_advice(run: RunBinding) -> str:
    """The storage state has no seal, so its advice names its own state file and no state-adopt step."""
    state = state_file(run).relative_to(ROOT)
    return (
        f"Terraform could not save the storage state and left newer state in {state.parent / local_state.RECOVERY_FOLDER}: review it with terraform state list "
        f"on a copy, copy it over {state}, then move the file out of the recovery folder to a place of your own; no command deletes it"
    )


def prepare_configuration(run: RunBinding) -> Path:
    """Give the run its own copy of the storage root: its Terraform files and its provider lock, and no test folder."""
    require_provider_hashes(ROOT / SOURCE_FOLDER / ".terraform.lock.hcl")
    target = configuration_folder(run)
    target.mkdir(parents=True, exist_ok=True)
    local_state.keep_errored(target, state_file(run).parent)
    if local_state.errored_problem(state_file(run).parent) is not None:
        kept = kept_note(run.run_id, "storage_errored_state.txt", errored_advice(run) + "\n", "recovery advice")
        raise FixedStorageError(f"refused before any plan or change: {ERRORED_STATE}; {kept}")
    for stale in list_folder(target):
        if stale.name != ".terraform":
            shutil.rmtree(stale) if is_folder(stale) else stale.unlink()
    source = ROOT / SOURCE_FOLDER
    require_provider_hashes(source / ".terraform.lock.hcl")
    for item in [*list_folder(source, "*.tf"), source / ".terraform.lock.hcl"]:
        shutil.copy2(item, target / item.name)
    return target


def terraform(run: RunBinding, arguments: list[str], timeout: float, credentials: Credentials) -> str:
    """One call of the pinned Terraform in the run's copy. A failure keeps its output privately with the credentials replaced and names the file."""
    action = arguments[0]
    try:
        # Read as the bytes Terraform wrote: no locale decoder sits between them and the strict UTF-8 check.
        result = run_bytes(
            str(pinned_terraform()), [f"-chdir={configuration_folder(run)}", *arguments], cwd=ROOT, env=environment_for(credentials), timeout=timeout
        )
    except TimeoutExpired as error:
        partial = redact(partial_text(error.stdout) + partial_text(error.stderr), credentials)
        note = f"; {kept_note(run.run_id, f'storage_terraform_{action}_failure.txt', partial, 'partial output')}" if partial else ""
        raise FixedStorageError(timeout_text(f"terraform {action}", timeout) + note) from None
    stdout, whole = strict_text(result.stdout), strict_text(result.stdout + result.stderr)
    if result.returncode != 0:
        name = f"storage_terraform_{action}_failure.txt"
        kept = (
            kept_note(run.run_id, name, redact(whole, credentials), "full output")
            if whole is not None
            else "its full output is not UTF-8 text and was not kept"
        )
        raise FixedStorageError(f"terraform {action} failed; {kept}")
    if stdout is None:
        raise FixedStorageError(f"terraform {action} wrote output that is not UTF-8 text")
    return stdout


def initialise(run: RunBinding, credentials: Credentials) -> None:
    """Initialise the run's copy with its local state file and refuse when Terraform's backend or workspace is not the bound one. The lock file is read-only."""
    folder = prepare_configuration(run)
    state = state_file(run)
    state.parent.mkdir(parents=True, exist_ok=True)
    state.parent.chmod(0o700)
    terraform(run, ["init", "-input=false", "-reconfigure", "-lockfile=readonly", f"-backend-config=path={state}"], INIT_TIMEOUT_SECONDS, credentials)
    record_file = folder / ".terraform" / "terraform.tfstate"
    record = read_json(record_file, lambda: StorageError(MESSAGES["backend_record"]), dict) if is_file(record_file) else {}
    backend = record.get("backend", {})
    workspace = terraform(run, ["workspace", "show"], PLAN_TIMEOUT_SECONDS, credentials).strip()
    problems = []
    if backend.get("type") != "local" or backend.get("config", {}).get("path") != str(state):
        problems.append("Terraform's backend is not this run's local state file")
    if workspace != WORKSPACE:
        problems.append(f"Terraform selected the workspace {workspace}, not {WORKSPACE}")
    if problems:
        kept = kept_note(run.run_id, "storage_terraform_location.txt", "\n".join(problems) + "\n", FIGURES)
        raise FixedStorageError(f"refused before any plan or change: {OTHER_LOCATION}; {kept}")


def binding_record(run: RunBinding, plan: bytes, configuration: dict[str, str], address: str) -> dict[str, str]:
    """The record that ties a saved plan to its run, its endpoint and its bucket."""
    return {
        "plan_sha256": hashlib.sha256(plan).hexdigest(),
        "action": "apply",
        "run_id": run.run_id,
        "endpoint": endpoint(address),
        "bucket_name": configuration["S3_BUCKET"],
    }


def save_plan(run: RunBinding, configuration: dict[str, str], address: str, credentials: Credentials) -> int:
    """Save the plan with its text, JSON and binding, print its changes and return how many resources change. The JSON of the plan is used only when the
    one judge of every plan accepts it for the storage state (``plan_judge``): an empty or partial reply is never a plan that changes nothing. The storage
    state is this run's own, so its record of what each run created is empty."""
    folder = plans_folder(run)
    folder.mkdir(parents=True, exist_ok=True)
    folder.chmod(0o700)
    candidate = folder / "apply_candidate.tfplan"
    initialise(run, credentials)
    state = decode_json(terraform(run, ["show", "-json"], PLAN_TIMEOUT_SECONDS, credentials), lambda: FixedStorageError(PLAN_PARTIAL), dict)
    variables = [f"-var=endpoint={endpoint(address)}", f"-var=bucket_name={configuration['S3_BUCKET']}"]
    terraform(run, ["plan", "-input=false", "-no-color", *variables, f"-out={candidate}"], PLAN_TIMEOUT_SECONDS, credentials)
    plan_json = terraform(run, ["show", "-json", str(candidate)], PLAN_TIMEOUT_SECONDS, credentials)
    plan_document = decode_json(plan_json, lambda: StorageError(MESSAGES["plan_json"]), dict)
    if not names_format(state) or judge(plan_document, state, [], run.run_id, destroys=False) != ACCEPTED:
        raise FixedStorageError(PLAN_PARTIAL)
    counts: dict[str, int] = {}
    for actions, name in plan_changes(plan_document):
        counts[actions] = counts.get(actions, 0) + 1
        sys.stdout.write(f"{actions}: {name}\n")
    label = plan_label("apply", changes=sum(counts.values()), reviewed_exists=is_file(folder / "apply.tfplan"))
    plan = candidate.read_bytes()
    candidate.unlink()
    write_private(folder, f"{label}.tfplan", plan)
    write_private(folder, f"{label}.txt", terraform(run, ["show", "-no-color", str(folder / f"{label}.tfplan")], PLAN_TIMEOUT_SECONDS, credentials))
    write_private(folder, f"{label}.json", plan_json)
    saved = binding_record(run, plan, configuration, address)
    write_private(folder, f"{label}_binding.json", json.dumps(saved, indent=2) + "\n")
    summary = ", ".join(f"{count} to {name}" for name, count in sorted(counts.items())) or "no change"
    sys.stdout.write(f"run {run.run_id}, storage plan: {summary}\nfull plan text: {(folder / f'{label}.txt').relative_to(ROOT)}\n")
    if counts:
        sys.stdout.write(f"to apply exactly this plan after review: apply --confirm {saved['plan_sha256'][:12]}\n")
    return sum(counts.values())


def binding_problems(run: RunBinding, saved: dict[str, Any], plan: bytes, code: str, configuration: dict[str, str], address: str) -> list[str]:
    """Each reason to refuse the saved plan, checked before Terraform runs."""
    problems = []
    if saved.get("run_id") != run.run_id:
        problems.append("the plan was saved for another run")
    if saved.get("endpoint") != endpoint(address) or saved.get("bucket_name") != configuration["S3_BUCKET"]:
        problems.append("the plan was saved for another endpoint or bucket than this run's")
    if hashlib.sha256(plan).hexdigest() != saved.get("plan_sha256"):
        problems.append("the saved plan file differs from the plan that was reviewed")
    elif code != str(saved["plan_sha256"])[:12]:
        problems.append("the confirmation code does not equal the reviewed plan")
    return problems


def state_leaks(text: str, credentials: Credentials) -> list[str]:
    """The names of the project user's credentials that a state file's text holds, in the plain, JSON-escaped or hexadecimal form."""
    found = []
    for name, value in (("user", credentials.user), ("password", credentials.password)):
        if any(form in text for form in (value, json.dumps(value)[1:-1], value.encode().hex(), value.encode().hex().upper())):
            found.append(name)
    return found


def check_state(run: RunBinding, credentials: Credentials) -> None:
    """Refuse a state file that holds a credential. The message names no value and the state file stays for the owner's review."""
    state = state_file(run)
    leaks = state_leaks(state.read_text(), credentials) if is_file(state) else []
    if leaks:
        raise FixedStorageError(
            f"the Terraform state of this run holds the project user's {' and '.join(leaks)}: do not use it; the file is terraform.tfstate in the run's "
            "storage folder"
        )


def apply_plan(run: RunBinding, code: str, configuration: dict[str, str], address: str, credentials: Credentials) -> int:
    """Apply the saved plan by its own bytes after the checks, and refuse a state that holds a credential afterwards."""
    folder = plans_folder(run)
    plan_file, binding_file = folder / "apply.tfplan", folder / "apply_binding.json"
    if not is_file(plan_file) or not is_file(binding_file):
        raise FixedStorageError("no saved apply plan for this run: run the command without a code first")
    plan = plan_file.read_bytes()
    saved = read_json(binding_file, lambda: StorageError(MESSAGES["apply_binding"]), dict)
    problems = binding_problems(run, saved, plan, code, configuration, address)
    if problems:
        raise FixedStorageError("refused before any change: " + "; ".join(problems))
    approved = folder / f"approved_{os.getpid()}.tfplan"
    write_private(folder, approved.name, plan)
    try:
        initialise(run, credentials)
        output = terraform(run, ["apply", "-input=false", "-no-color", str(approved)], APPLY_TIMEOUT_SECONDS, credentials)
        kept = kept_note(run.run_id, "storage_apply_output.txt", redact(output, credentials), "raw output")
        sys.stdout.write(next((line for line in output.splitlines() if line.startswith("Apply complete")), "the apply finished") + f"; {kept}\n")
    finally:
        approved.unlink(missing_ok=True)
        local_state.keep_errored(configuration_folder(run), state_file(run).parent)
    check_state(run, credentials)
    return 0


def check_versioning(run_id: str, address: str, bucket: str, credentials: Credentials) -> None:
    """Ask AIStor through the AWS command line and refuse any answer but Enabled.

    The project user is in the call's environment only: the AWS command line takes a sign-in no other way unless a profile file holds it.
    """
    kept = {name: value for name, value in os.environ.items() if not name.startswith(("AWS_", "MINIO_", "TF_"))}
    environment = kept | {
        "AWS_ACCESS_KEY_ID": credentials.user,
        "AWS_SECRET_ACCESS_KEY": credentials.password,
        "AWS_CONFIG_FILE": "/dev/null",
        "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
        "AWS_EC2_METADATA_DISABLED": "true",
    }
    arguments = [
        "s3api",
        "get-bucket-versioning",
        "--bucket",
        bucket,
        "--endpoint-url",
        f"https://{endpoint(address)}",
        "--region",
        STORAGE_REGION,
        "--output",
        "json",
    ]
    try:
        result = run_bytes("aws", arguments, env=environment, timeout=CHECK_SECONDS)
    except FileNotFoundError:
        raise FixedStorageError("the AWS command line is not installed or not on PATH, so the bucket's versioning cannot be read") from None
    except TimeoutExpired:
        raise FixedStorageError(timeout_text("the versioning check", CHECK_SECONDS)) from None
    if result.returncode != 0:
        raise FixedStorageError("the AWS command line could not read the versioning of the run's bucket; are the licence and AIStor in place?")
    unreadable = FixedStorageError("the run's bucket answers versioning no status, not Enabled")
    document = decode_json(result.stdout, lambda: unreadable, dict)
    status = document.get("Status")
    if status != "Enabled":
        shown = repr(status) if isinstance(status, str) and status else "no status"
        note = kept_note(run_id, "storage_versioning.txt", f"the bucket {bucket} answers versioning {shown}, not Enabled\n", FIGURES)
        raise FixedStorageError(f"the run's bucket does not answer versioning Enabled; {note}")
    sys.stdout.write(f"versioning of the bucket {bucket} is Enabled\n")


def require_started(run_id: str, address: str) -> None:
    """Refuse a host whose AIStor step did not start the server. The step records ``started`` or ``skipped`` (for want of a licence) in a file of the host.
    Only the one record ``started`` and its line end counts: a copy with a second record, other text or a CR says more than one thing."""
    state = ssh_output(run_id, address, f"cat {STATE_FILE}", SSH_SECONDS, keep_newlines=True) or ""
    if state.startswith("skipped"):
        raise FixedStorageError(
            "AIStor is not running on the host: the last deploy skipped it because no licence file was there. Store the licence at secret/aistor_licence "
            "in this computer's OpenBao (references/local_machine.md, Local secrets) and run make host-up again"
        )
    if state != "started\n":
        raise FixedStorageError("the host holds no record that AIStor started (or SSH did not answer): run make host-up first")


def storage_up(configuration: dict[str, str], binding: Path, confirm: str) -> int:
    require_provider_hashes(ROOT / SOURCE_FOLDER / ".terraform.lock.hcl")
    run = load_run(binding)
    host_name = f"platform-{configuration['ENVIRONMENT']}"
    try:
        address = host_peer(host_name).address
    except HostError as error:
        raise FixedStorageError(f"the host {host_name} is not reachable over Tailscale: {describe_error(error)}") from None
    require_started(run.run_id, address)
    credentials = read_credentials(run.run_id, address)
    if confirm:
        apply_plan(run, confirm, configuration, address, credentials)
    elif save_plan(run, configuration, address, credentials):
        sys.stdout.write("stopped for review: read the full plan text, then run make storage-up CONFIRM=<the code above>\n")
        return 0
    else:
        check_state(run, credentials)
    check_versioning(run.run_id, address, configuration["S3_BUCKET"], credentials)
    sys.stdout.write(f"run {run.run_id}: the bucket {configuration['S3_BUCKET']} on AIStor is up with versioning Enabled\n")
    return 0


@operator_command
def main() -> int:
    """Plan or apply the storage root and return a non-zero code on a refusal, an expired deadline or a failure."""
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=["up"])
    parser.add_argument("--confirm", default="", help="up: the confirmation code of the reviewed plan")
    parser.add_argument("--binding", type=Path, default=DEFAULT_BINDING, help="the run binding file; the default is runs/run_binding.json")
    arguments = parser.parse_args()
    try:
        return storage_up(load_configuration(), arguments.binding, arguments.confirm)
    except (ConfigurationError, WrapperError, HostError, StorageError) as error:
        return show_error(error)


if __name__ == "__main__":
    sys.exit(main())
