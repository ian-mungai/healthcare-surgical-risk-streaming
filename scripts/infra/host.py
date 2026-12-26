"""Create, stop and start the build and test host.

Run from the repository root under the project profile in ``.env``, through ``make``:

``make host-up`` creates the project's bucket when it is absent and saves a Terraform plan. When the plan changes
anything, it prints the changes and a confirmation code and stops for the owner's review.
``make host-up CONFIRM=<CODE>`` applies exactly the reviewed plan, waits for the instance, for its Tailscale peer and
for SSH, runs the Ansible host setup (up to the host's OpenBao), gives that OpenBao the external secrets that it still lacks (the intake), runs the stack
deployment, places AIStor's licence and runs the AIStor step, runs the connection step and writes the inventory. A run with
nothing to change goes straight to those checks, so a second run changes nothing.
``make host-stop`` stops the instance, keeps its disk and prints what still bills.
``make host-start`` starts it and waits until it answers over Tailscale. It refuses a host that no deploy has cut over from the Airbyte record load, because
that host's old services start at boot. For that host's first boot, ``.venv/bin/python -m scripts.infra.host start --legacy-key-retired=1`` says that the
project access key which the host holds is deactivated; ``make host-start`` never says so (README, "Cut a host over from the Airbyte record load"). A
deploy whose every playbook passed marks the run's host as cut over.
``make host-runners-place RUNNERS="..."`` (``scripts/infra/runner_place.py``) places named Git-ignored runner files in the runner folder that the deploy made.
``host check --host-name <NAME> --instance-id <ID>`` is the check that ``.github/workflows/deploy.yml`` runs, which deploys nothing: the peer
with that name and tag must answer over SSH as the instance with that ID.

Every wait has a deadline and fails with a message that names what did not happen.
"""

from __future__ import annotations

import functools
import hashlib
import json
import os
import re
import shlex
import shutil
import sys
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, NamedTuple

from scripts.aws_cli import Aws, AwsError
from scripts.held_output import show_advice, show_error
from scripts.infra import aistor_licence, external_intake, state_bootstrap, strict_reply
from scripts.infra.created import DEVICE_FILE, identifier, managed_resources
from scripts.infra.inventory import write_inventory
from scripts.infra.local_state import LocalStateError
from scripts.infra.terraform_wrapper import STALE_LIMITS, WrapperError, apply_plan, kept_note, load_run, save_plan, stale_inputs_problem, state_json
from scripts.ingestion.closed import QuietParser, strict_json
from scripts.ingestion.notice import FixedTextError, describe_error
from scripts.ingestion.output_file import replace_owned_file
from scripts.operator_output import operator_command
from scripts.process import Deadline, TimeoutExpired, partial_text, run_after_ready, run_bytes, run_command, timeout_text
from scripts.project_config import ENVIRONMENTS, OPTIONAL_PATTERNS, ROOT, ConfigurationError, load_configuration
from scripts.stack.warehouse import WarehouseError, warehouse_location

TAILSCALE_APP = "/Applications/Tailscale.app/Contents/MacOS/Tailscale"
HOST_TAG = "tag:surgical-host"
HOST_USER = "ubuntu"
INSTANCE_ID_COMMAND = "cat /var/lib/cloud/data/instance-id"
INSTANCE_ID_FORM = re.compile(r"i-[0-9a-f]{8,17}")
HOST_NAME_FORM = re.compile("platform-(?:" + "|".join(ENVIRONMENTS) + ")")
RECAP_LINE = re.compile(r"platform +: ok=\d+( +\w+=\d+)+ *")
INSTANCE_DEADLINE_SECONDS = 600
PEER_DEADLINE_SECONDS = 600
SSH_DEADLINE_SECONDS = 300
POLL_SECONDS = 10
SSH_ATTEMPT_SECONDS = 30
# The host setup may take the sum of the deadlines of every task on the path of ansible/host.yml (each include counted once per call, each retried task once
# per attempt, each loop once per item) plus a tenth, in whole five minutes. tests/fast/test_host_budget.py walks the playbook, works the sum out from the task
# files and fails when this figure is lower. The stack deployment (ansible/stack.yml, after the launcher's intake of the external secrets), the AIStor step
# (ansible/storage.yml: the licence check, the start of AIStor and its project user) and the connection step (ansible/connection.yml: the Airbyte connection
# step, the stop of Airbyte's ingestion group and the starts of Trino, the replay, the orchestration services and the streaming job) each have their own budget
# from the same sum.
HOST_SETUP_TIMEOUT_SECONDS = 12600
STACK_TIMEOUT_SECONDS = 22200
CONNECTION_TIMEOUT_SECONDS = 12900
STORAGE_TIMEOUT_SECONDS = 3600
PLAYBOOKS = {
    "host.yml": ("host setup", "ansible_output.txt", HOST_SETUP_TIMEOUT_SECONDS),
    "stack.yml": ("stack deployment", "ansible_stack_output.txt", STACK_TIMEOUT_SECONDS),
    "storage.yml": ("AIStor step", "ansible_storage_output.txt", STORAGE_TIMEOUT_SECONDS),
    "connection.yml": ("connection step", "ansible_connection_output.txt", CONNECTION_TIMEOUT_SECONDS),
}
# What the raw connection selects on each host, by the project's environment (``airbyte_connection_scope`` of ansible/group_vars/all.yml).
CONNECTION_SCOPES = {"dev": "fixed_sample", "prod": "full_release"}
# The intake of external secrets goes by one SSH command: the host's interpreter in isolated mode and the installed script, with a sudoers drop-in that turns
# input recording off for exactly that command line (compared by SHA-256 before any value is read).
INTAKE_SCRIPT = "/opt/platform/bin/external_secret_intake"
INTAKE_COMMAND = ["/usr/bin/python3", "-I", INTAKE_SCRIPT]
INTAKE_SUDOERS = "/etc/sudoers.d/external_secret_intake"
INTAKE_POLICY_SOURCE = Path(__file__).resolve().parents[2] / "ansible" / "roles" / "openbao" / "files" / "external_secret_intake.sudoers"
INTAKE_SEND_SECONDS = 60
# The value of an external secret may be typed at a prompt in the session, so its session gets the time of a person.
INTAKE_VALUE_SECONDS = 300
# Each script prints its ready line before it reads standard input (a refusal that needs no input, an owner option that is not valid, comes before it). The
# launcher gives a credential only after that exact first line, so a login startup file that reads standard input finds it empty and a sudo that refuses the
# command gets nothing. The same words are in the scripts of the roles (a fast test holds them equal).
LICENCE_READY = "ready_for_licence\n"
INTAKE_READY = "ready_for_intake\n"
READY_SECONDS = 30
BEFORE_READY_REFUSALS = ("bad_owner",)
INTAKE_FAILURE_FILE = "external_intake_failure.txt"
INTAKE_POLICY_MESSAGES = {
    "ssh_failed": "the intake of external secrets could not reach the host",
    "ssh_timeout": "the intake of external secrets did not finish within {seconds} seconds",
    "policy_missing": "the sudo policy file for the intake script is missing or cannot be read on the host; the host playbook installs it, so run it first",
    "policy_differs": "the sudo policy file for the intake script on the host is not the repository's; the host playbook installs the right one, run it first",
}
POLICY_CHECK_SECONDS = 60
# AIStor's licence is placed the same way: the launcher reads it from this computer's OpenBao (scripts/infra/aistor_licence.py), only after the script's
# ready line, and sends it on standard input of one SSH command to a root-owned script that the host playbook installs, with its own sudoers drop-in that turns
# off sudo's recording for that command line.
LICENCE_SCRIPT = "/opt/platform/bin/aistor_licence_install"
LICENCE_COMMAND = ["/usr/bin/python3", "-I", LICENCE_SCRIPT]
LICENCE_SUDOERS_FILE = "/etc/sudoers.d/aistor_licence_install"
LICENCE_POLICY_SOURCE = Path(__file__).resolve().parents[2] / "ansible" / "roles" / "compose_stack" / "files" / "aistor_licence_install.sudoers"
LICENCE_SEND_SECONDS = 60
LICENCE_REFUSALS = ("oversized", "empty", "bad_form", "bad_owner", "cannot_write")
LICENCE_MESSAGES = {
    "policy_missing": "the sudo policy file for the licence script is missing or cannot be read on the host; the host playbook installs it, so run it first",
    "policy_differs": "the sudo policy file for the licence script on the host is not the repository's; the host playbook installs the right one, run it first",
    "ssh_failed": "the licence could not be sent to the host",
    "ssh_timeout": "sending the licence to the host did not finish within {seconds} seconds",
    "no_ready": (
        "the licence script on the host did not say it was ready, so no licence was read or sent: check that the login user may run it "
        "with sudo without a password (the host playbook installs the policy), then run the command again"
    ),
    "script_oversized": "the licence script on the host refused the licence: it is larger than the script accepts",
    "script_empty": "the licence script on the host refused the licence: it is empty",
    "script_bad_form": "the licence script on the host refused the licence: it is not ASCII text without control characters",
    "script_bad_owner": "the licence script on the host refused its owner option: it is not a numeric uid:gid that the system takes",
    "script_cannot_write": "the licence script on the host could not write the licence file under the secrets folder; check the folder's owner and free space",
    "script_unknown": "the licence script on the host answered with something that this program does not know",
}
LICENCE_ABSENT_NOTICE = (
    "AIStor is skipped: this computer's OpenBao holds no AIStor licence at secret/aistor_licence (field value), so the host has none to start the server with. "
    "The deploy goes on with everything else (Airbyte, the connection step and the rest). Store the licence at that path (references/local_machine.md, "
    "Local secrets) and run make host-up again: AIStor then starts."
)
LICENCE_NO_SOURCE_NOTICE = (
    f"AIStor is skipped: {aistor_licence.SETUP_MESSAGE}. The deploy goes on with everything else (Airbyte, the connection step and the rest). "
    "After the owner's step is done and the licence is stored, run make host-up again: AIStor then starts."
)
LICENCE_KEPT_NOTICE = (
    "AIStor started with the licence file that was already on the host: this computer sent no licence this time "
    "(it has no licence source, or its OpenBao holds none)."
)
LEGACY_KEY_VALUE_REFUSAL = "--legacy-key-retired must be exactly 1 or unset: nothing was started\n"
LICENCE_UNCONFIRMED_NOTICE = (
    "AIStor: could not confirm from the host whether the server started or was skipped for want of a licence; "
    "make storage-up reads the host's record and says which."
)
AISTOR_STATE_FILE = "/opt/platform/compose/aistor.state"
# What the launcher tells the AIStor playbook about the licence: ``placed`` (the licence is on the host, new or unchanged) or ``absent`` (none was sent).
PLACEMENT_FACTS = {"placed": "placed", "unchanged": "placed", "absent": "absent", "no_source": "absent"}
GIT_TIMEOUT_SECONDS = 30
RELEASE_DEADLINE_SECONDS = 300
PROJECT_WORKLOAD_GIDS = {
    "ingestion_check": 20101,
    "trino": 20103,
    "replay": 20104,
    "orchestrator": 20105,
    "bronze": 20106,
    "silver": 20107,
    "gold": 20108,
    "stream": 20109,
    "maintenance": 20110,
    "records": 20111,
}
WORKLOAD_GRANTS = ROOT / "compose" / "workload_grants.json"
# The region that AIStor signs for: its default, which the S3 client libraries of the workloads are given.
AISTOR_REGION = "us-east-1"
STOPPED_BILLING = "still billed while stopped: the host's 200 GiB disk and the objects in the project's buckets; not billed: the instance's hours"


class HostError(RuntimeError):
    """A host command refused to continue, a wait passed its deadline or a call failed. Its text can hold a value of the state, a plan or a reply, so a
    command shows its type name."""


class FixedHostError(HostError, FixedTextError):
    """A host refusal whose whole text is fixed advice: constants, the host's name and counts, and never the run's ID or a value of the state, a plan, a
    file or a reply. A command shows it."""


class IntakeRefusal(FixedHostError):
    """The intake of an external secret refused. Its text is fixed: the intake's own message, which names the secret, is kept in the run's raw folder as
    ``INTAKE_FAILURE_FILE``."""


class LicenceRefusal(FixedHostError):
    """The read of AIStor's licence refused. Its text is the reader's fixed advice, or the type name of an error that is not fixed advice; it names the
    failed step and never a status or a value."""


class NoPeerError(FixedHostError):
    """The Tailscale network shows no online peer with the host's name and tag yet."""


class Peer(NamedTuple):
    address: str
    device_id: str


def wait_for[T](
    what: str,
    probe: Callable[[float], T | None],
    deadline_seconds: float,
    *,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call ``probe`` until it returns a value, within one absolute deadline.

    Each probe gets the seconds that remain and must stay inside them. A probe call that times out counts as not ready.
    A result that comes after the deadline is no result.

    A call that is killed at its timeout can raise PermissionError on macOS when its process has just exited, so that counts as a timeout too.
    """
    deadline = clock() + deadline_seconds
    while True:
        remaining = deadline - clock()
        if remaining <= 0:
            raise FixedHostError(f"deadline of {deadline_seconds} seconds passed while waiting for {what}")
        try:
            found = probe(remaining)
        except TimeoutExpired, PermissionError:
            found = None
        if clock() > deadline:
            raise FixedHostError(f"deadline of {deadline_seconds} seconds passed while waiting for {what}")
        if found is not None:
            sys.stdout.write(f"ready: {what}\n")
            return found
        sleep(min(POLL_SECONDS, max(deadline - clock(), 0)))


def select_peer(status: dict[str, Any], host_name: str, tag: str) -> Peer:
    """The one online peer that has the host's name and tag. Two such peers are refused, because either could be the host."""
    peers = [
        peer for peer in (status.get("Peer") or {}).values() if peer.get("HostName") == host_name and peer.get("Online") and tag in (peer.get("Tags") or [])
    ]
    if not peers:
        raise NoPeerError(f"no online peer named {host_name} with {tag} in the Tailscale network")
    if len(peers) > 1:
        raise FixedHostError(
            f"more than one online peer is named {host_name} with {tag}: remove the extra devices in the Tailscale console, then run the command again"
        )
    return Peer(str(peers[0]["DNSName"]).rstrip("."), str(peers[0]["ID"]))


def tailscale_status(timeout: float, environment: Mapping[str, str] | None = None) -> dict[str, Any]:
    program = "tailscale" if shutil.which("tailscale") else TAILSCALE_APP
    try:
        result = run_bytes(program, ["status", "--json"], env=environment, timeout=min(timeout, SSH_ATTEMPT_SECONDS))
    except FileNotFoundError:
        raise FixedHostError("the Tailscale client is not installed on this computer") from None
    except TimeoutExpired:
        raise NoPeerError(timeout_text("tailscale status", min(timeout, SSH_ATTEMPT_SECONDS))) from None
    if result.returncode != 0:
        raise FixedHostError("tailscale status failed: check that Tailscale runs and is logged in on this computer")
    try:
        status = strict_json(result.stdout.decode("utf-8"))
    except ValueError:
        status = None
    if not isinstance(status, dict):
        raise FixedHostError("the Tailscale status of this computer is not a JSON object that this program reads")
    return status


def host_peer(host_name: str, timeout: float = SSH_ATTEMPT_SECONDS) -> Peer:
    return select_peer(tailscale_status(timeout), host_name, HOST_TAG)


def tailscale_device_id(host_name: str) -> str:
    """The Tailscale device ID of the host's one online peer, as this computer's Tailscale status shows it."""
    return host_peer(host_name).device_id


def record_tailscale_device(run_id: str, host_name: str, device_id: str) -> Path:
    """Write the host's current Tailscale device to the run folder, over any earlier record: a host that left the network and rejoined has a new device."""
    folder = ROOT / "runs" / run_id
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / DEVICE_FILE
    replace_owned_file(target, json.dumps({"host_name": host_name, "device_id": device_id}, indent=2) + "\n", state_root=folder, mode=0o644)
    return target


def names_itself(peer: object) -> bool:
    """Whether a peer of the status holds what tells it from the host's device: its ID and its host name as text, and its tags as a list of text or none."""
    if not isinstance(peer, dict):
        return False
    device, tags = peer.get("ID"), peer.get("Tags")
    named = isinstance(device, str) and device != "" and isinstance(peer.get("HostName"), str)
    return named and (tags is None or (isinstance(tags, list) and all(isinstance(tag, str) for tag in tags)))


def require_connected(status: dict[str, Any]) -> None:
    """Refuse a status that says nothing about the host's device: from a client that is not running and connected, with no peer list, or with a peer that
    does not name itself. Tailscale prints ``"Peer": null`` when there is no peer, so that is an empty list, and leaves ``Tags`` out of a peer with none."""
    if status.get("BackendState") != "Running":
        raise FixedHostError("the Tailscale client on this computer is not running and connected, so the host's device cannot be checked")
    peers = status.get("Peer", "absent")
    if peers is not None and not (isinstance(peers, dict) and all(names_itself(peer) for peer in peers.values())):
        raise FixedHostError("the Tailscale status of this computer holds no list of peers that this program reads, so the host's device cannot be checked")


def device_gone(status: dict[str, Any], host_name: str, device_id: str) -> bool:
    """Whether no peer is the recorded device or has the host's name and tag, online or not. A client that is not running and connected raises HostError."""
    require_connected(status)
    return not any(
        peer.get("ID") == device_id or (peer.get("HostName") == host_name and HOST_TAG in (peer.get("Tags") or []))
        for peer in (status.get("Peer") or {}).values()
    )


def release_tailscale_device(run_id: str, host_name: str, device_id: str, instance_id: str, deadline_seconds: float = RELEASE_DEADLINE_SECONDS) -> None:
    """Log the host out of Tailscale over SSH, then wait until its recorded device and any device with its name and tag are gone from the network.

    Run before the instance is destroyed. The peer is logged out only after it has answered over SSH with ``instance_id``, the run's instance;
    any other answer, or none, raises HostError and sends no logout. A client that is not running and connected raises HostError. A device that
    is already gone needs no logout. An ephemeral device that is offline cannot be logged out and leaves the network on its own only after a
    while, so the wait may end at its deadline.
    """
    try:
        status = tailscale_status(SSH_ATTEMPT_SECONDS)
        require_connected(status)
        peer = select_peer(status, host_name, HOST_TAG)
    except NoPeerError:
        peer = None
    if peer is not None:
        keep_host_keys_of(run_id, instance_id)
        found = ssh_output(run_id, peer.address, INSTANCE_ID_COMMAND, SSH_ATTEMPT_SECONDS)
        if found is None:
            raise FixedHostError(f"the Tailscale peer {host_name} did not tell its instance over SSH: no logout was sent")
        require_instance(found, instance_id, host_name)
        ssh_output(run_id, peer.address, "sudo -n tailscale logout", SSH_ATTEMPT_SECONDS)

    def gone(budget: float) -> bool | None:
        try:
            return device_gone(tailscale_status(budget), host_name, device_id) or None
        except NoPeerError:
            return None

    wait_for(f"the Tailscale device of {host_name} to leave the network", gone, deadline_seconds)


def peer_online(host_name: str, timeout: float) -> bool:
    try:
        host_peer(host_name, timeout)
    except NoPeerError:
        return False
    return True


class Connection(NamedTuple):
    """How a deploy reaches a machine that is no EC2 host: the login user, the file that holds the one approved SSH host key, the Ansible inventory and the
    environment settings that its Ansible runs take over this computer's.

    Every SSH and Ansible call with a connection trusts that one key and nothing else, so an approved fingerprint binds the connection itself. A call without a
    connection (the EC2 host's) behaves as before."""

    user: str
    pinned_known_hosts: Path
    inventory: str
    environment: Mapping[str, str]


def login_user(connection: Connection | None) -> str:
    return HOST_USER if connection is None else connection.user


def child_environment(connection: Connection | None) -> dict[str, str] | None:
    """The environment of a program that a call starts: this computer's environment with the connection's settings over it, or None (this process's own)
    without a connection, as the EC2 host's calls have it."""
    return None if connection is None else dict(os.environ) | dict(connection.environment)


def ssh_arguments(run_id: str, connection: Connection | None = None) -> list[str]:
    if connection is not None:
        return [
            "-F",
            "/dev/null",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            "-o",
            "NoHostAuthenticationForLocalhost=no",
            "-o",
            f"UserKnownHostsFile={connection.pinned_known_hosts}",
            "-o",
            "GlobalKnownHostsFile=/dev/null",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "HostKeyAlgorithms=ssh-ed25519",
            "-o",
            "UpdateHostKeys=no",
            "-o",
            "VerifyHostKeyDNS=no",
            "-o",
            "KnownHostsCommand=none",
            "-o",
            "CheckHostIP=no",
            "-o",
            "ControlMaster=no",
            "-o",
            "ControlPath=none",
        ]
    known_hosts = ROOT / "runs" / run_id / "known_hosts"
    known_hosts.parent.mkdir(parents=True, exist_ok=True)
    # LogLevel=ERROR keeps SSH's host-key note and any banner off standard error, which a reader of the host takes as part of the command's answer; a real
    # SSH error still reaches it.
    return [
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=10",
        "-o",
        f"UserKnownHostsFile={known_hosts}",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-o",
        "LogLevel=ERROR",
    ]


def keep_host_keys_of(run_id: str, instance: str) -> None:
    # A replaced host answers at the same Tailscale name with new host keys, and OpenSSH refuses a name whose saved key changed.
    folder = ROOT / "runs" / run_id
    owner = folder / "known_hosts_instance"
    if strict_reply.is_file(owner) and owner.read_text().strip() == instance:
        return
    (folder / "known_hosts").unlink(missing_ok=True)
    folder.mkdir(parents=True, exist_ok=True)
    replace_owned_file(owner, f"{instance}\n", state_root=folder, mode=0o644)


def ssh_output(run_id: str, address: str, command: str, timeout: float, *, keep_newlines: bool = False, connection: Connection | None = None) -> str | None:
    """The output of one command on the host over SSH, or None when SSH does not answer. ``keep_newlines`` keeps its line ends as they came (a CR too)."""
    try:
        target = [*ssh_arguments(run_id, connection), f"{login_user(connection)}@{address}", command]
        result = run_command("ssh", target, env=child_environment(connection), timeout=min(timeout, SSH_ATTEMPT_SECONDS), keep_newlines=keep_newlines)
    except TimeoutExpired:
        return None
    return result.stdout if result.returncode == 0 else None


def instance_id(state: dict[str, Any]) -> str:
    found = [identifier(item) for item in managed_resources(state) if item["type"] == "aws_instance" and identifier(item)]
    if len(found) != 1:
        raise FixedHostError("the run's state does not hold exactly one host instance: run make host-up first")
    return found[0]


def instance_state(aws: Aws, instance: str, timeout: float) -> str:
    return str(aws.call("ec2", "describe-instances", "--instance-ids", instance, "--query", "Reservations[0].Instances[0].State.Name", timeout=timeout))


def wait_until_reachable(aws: Aws, run_id: str, instance: str, host_name: str) -> Peer:
    """Wait for the instance, its Tailscale peer and SSH, then require that the peer is this run's instance."""
    wait_for("the instance to run", lambda budget: instance_state(aws, instance, budget) == "running" or None, INSTANCE_DEADLINE_SECONDS)
    wait_for(f"the Tailscale peer {host_name} to be online", lambda budget: peer_online(host_name, budget) or None, PEER_DEADLINE_SECONDS)
    peer = host_peer(host_name)
    keep_host_keys_of(run_id, instance)
    found = wait_for("SSH over Tailscale", lambda budget: ssh_output(run_id, peer.address, INSTANCE_ID_COMMAND, budget), SSH_DEADLINE_SECONDS)
    require_instance(found, instance, host_name)
    return peer


def require_instance(found: str, expected: str, host_name: str) -> None:
    """Refuse a peer that answered with another instance ID. The message names no ID."""
    if found.strip() != expected:
        raise FixedHostError(
            f"the Tailscale peer {host_name} belongs to a different instance than this run's: remove the other device, then run the command again"
        )


def workload_variables(state: dict[str, Any], region: str) -> dict[str, Any]:
    """The Ansible variables for workload access: the storage service's region and each workload of the grants file with its fixed group ID.

    The workloads are the ones that ``compose/workload_grants.json`` names, each with its own AIStor user. The Terraform state is not read. ``region`` is the
    run's AWS region, which Airbyte uses for its destination while that is AWS S3; the workloads' region is the storage service's.
    """
    # ``state`` is unused: slice 6 (host role and workload STS removed) drops it and its place in the call in host_up.
    try:
        names = sorted(strict_reply.read_json(WORKLOAD_GRANTS, lambda: ValueError("not strict UTF-8 JSON"), dict)["workloads"])
    except OSError, ValueError, KeyError, TypeError:
        raise FixedHostError("the workload grants file compose/workload_grants.json cannot be read as a mapping of workloads") from None
    missing = [name for name in names if name not in PROJECT_WORKLOAD_GIDS]
    if missing:
        raise FixedHostError("a workload of the grants file has no group ID in PROJECT_WORKLOAD_GIDS, so its credential folder cannot be given to a group")
    return {
        "workload_access_region": AISTOR_REGION,
        "airbyte_aws_region": region,
        "workload_access_workloads": [{"name": name, "gid": PROJECT_WORKLOAD_GIDS[name]} for name in names],
    }


def saved_plan(run_id: str, *, applied: bool) -> dict[str, Any]:
    """The JSON of the saved plan that the deploy follows.

    After an apply of the reviewed plan, that plan is ``apply.json``. After a run with no change, it is the newest plan the run saved: ``apply.json`` for a
    first plan and ``apply_check.json`` for a later one.
    """
    folder = ROOT / "runs" / run_id / "plans"
    found = [folder / name for name in (("apply.json",) if applied else ("apply.json", "apply_check.json")) if strict_reply.is_file(folder / name)]
    if not found:
        raise FixedHostError("no saved plan JSON of the run gives the planned heavy_memory_mib: run make host-up again to plan first")
    unreadable = FixedHostError("the saved plan JSON of the run is not strict UTF-8 JSON of an object: run make host-up again to plan first")
    document: dict[str, Any] = strict_reply.read_json(max(found, key=lambda path: path.stat().st_mtime_ns), lambda: unreadable, dict)
    return document


def planned_heavy_figure(plan: dict[str, Any]) -> object:
    """The heavy-job figure that the saved plan gave to the output."""
    entry = plan.get("planned_values", {}).get("outputs", {}).get("heavy_memory_mib")
    return entry.get("value") if isinstance(entry, dict) else None


def require_current_inputs(run_id: str, plan: dict[str, Any]) -> None:
    """Refuse a deploy when the limits file now gives other heavy inputs than the plan was made with: the deploy places the current checkout. The figures
    of a refusal go to the run's raw folder."""
    try:
        problem = stale_inputs_problem(plan)
    except WrapperError as error:
        raise FixedHostError(describe_error(error)) from error
    if problem:
        kept = kept_note(run_id, "stale_limits.txt", problem, "record of the figures")
        raise FixedHostError(f"{STALE_LIMITS}; {kept}")


def heavy_memory_variables(run_id: str, state: dict[str, Any], planned: object) -> dict[str, Any]:
    """The Ansible variable for the heavy-job figure that Terraform calculated, in MiB, once the state holds the planned figure.

    The orchestrator has no default, so a missing or bad figure is refused. A state figure that is not the planned one is stale: the plan was not applied,
    so the deploy would give the host an old figure. The figures of a refusal go to the run's raw folder.
    """
    outputs = state.get("values", {}).get("outputs", {})
    if "heavy_memory_mib" not in outputs:
        raise FixedHostError("the run's state has no heavy_memory_mib output: it is missing, so run make host-up to plan and apply the current Terraform first")
    figure = outputs["heavy_memory_mib"].get("value")
    if not isinstance(figure, int) or isinstance(figure, bool) or figure <= 0:
        kept = kept_note(run_id, "heavy_memory.txt", f"the state gives {figure!r}", "record of the figures")
        raise FixedHostError(
            "the heavy_memory_mib output of the run's state is not a positive whole number of MiB: run make host-up to plan and apply the current "
            f"Terraform; {kept}"
        )
    if figure != planned or type(planned) is not int:
        kept = kept_note(run_id, "heavy_memory.txt", f"the state gives {figure!r} and the plan gave {planned!r}", "record of the figures")
        raise FixedHostError(
            "the heavy_memory_mib of the run's state is not the figure that the plan gave: the state is stale, so the plan was not applied; run make host-up "
            f"to plan and apply again; {kept}"
        )
    return {"compose_stack_heavy_memory_mib": figure}


def platform_commit(environment: Mapping[str, str] | None = None) -> str:
    """The commit of the checkout that the deploy places on the host."""
    return run_command("git", ["rev-parse", "HEAD"], cwd=ROOT, env=environment, timeout=GIT_TIMEOUT_SECONDS, check=True).stdout.strip()


def registry_user(configuration: dict[str, str]) -> str:
    """The Docker Hub account of IMAGE_REPOSITORY (``<account>/<repository>``), which the host pulls as. A bad value is refused by the key's name."""
    repository = configuration.get("IMAGE_REPOSITORY", "")
    if not repository:
        raise FixedHostError("IMAGE_REPOSITORY is missing in .env: copy the line from .env.example and fill it in")
    if OPTIONAL_PATTERNS["IMAGE_REPOSITORY"].fullmatch(repository) is None:
        raise FixedHostError("IMAGE_REPOSITORY in .env is malformed: it must be <account>/<repository>, lowercase, with no registry host, tag or digest")
    return repository.partition("/")[0]


def deploy_variables(configuration: dict[str, str], commit: str) -> dict[str, Any]:
    """The Ansible variables of the stack's host settings: the deployed commit (the stack's and the name of the runner folder), the warehouse location of the
    configured bucket, the bucket that Airbyte's connection copies into and what that connection selects, the bucket that the AIStor project user's policy
    reaches and the Docker Hub account that the host pulls the project's images as. The dev host copies the fixed sample and only the prod host copies the full
    release (owner, Nov 25 2026: "the full 84 day run will be production only. for development a sample should be enough"). No variable holds the AWS profile or
    the key: the launcher reads the key itself and sends it to the host without Ansible."""
    return {
        "compose_stack_platform_commit": commit,
        "runner_checkout_commit": commit,
        "compose_stack_warehouse_location": warehouse_location(configuration["S3_BUCKET"]),
        "airbyte_landing_bucket": configuration["S3_BUCKET"],
        "airbyte_connection_scope": CONNECTION_SCOPES[configuration["ENVIRONMENT"]],
        "aistor_bucket": configuration["S3_BUCKET"],
        "compose_stack_registry_user": registry_user(configuration),
    }


def ansible_recap(stdout: str) -> str:
    """The count lines of the playbook's recap for the host group, and nothing else: task output can hold variable values."""
    recap = stdout[stdout.rfind("PLAY RECAP") :].splitlines()[1:] if "PLAY RECAP" in stdout else []
    return "".join(f"{line.strip()}\n" for line in recap if RECAP_LINE.fullmatch(line.strip()))


def ansible_environment(run_id: str, address: str, connection: Connection | None) -> dict[str, str]:
    """The environment of one playbook run. A connection's run starts from this computer's environment without any ``ANSIBLE_`` setting, so an inherited
    inventory, plugin list or other setting cannot change which machine or which plays run, and it names its login user and inventory itself."""
    home = ROOT / ".tools" / "ansible"
    settings = {"ANSIBLE_CONFIG": "ansible.cfg", "ANSIBLE_HOME": str(home), "ANSIBLE_LOCAL_TEMP": str(home / "tmp")}
    if connection is None:
        return dict(os.environ) | settings | {"PLATFORM_HOST": address, "ANSIBLE_SSH_COMMON_ARGS": " ".join(ssh_arguments(run_id))}
    common = {"PLATFORM_HOST": address, "ANSIBLE_SSH_COMMON_ARGS": shlex.join(ssh_arguments(run_id, connection))}
    inherited = {name: value for name, value in os.environ.items() if not name.startswith("ANSIBLE_")}
    return inherited | settings | common | dict(connection.environment) | {"PLATFORM_USER": connection.user}


def require_recap(stdout: str, stderr: str) -> None:
    """Positive evidence that a playbook ran on the machine: a recap line of the host that counts a task and no failed or unreachable one, and no warning that
    a play matched no host. A playbook that matched no host exits with status 0, and that is no deploy."""
    if "no hosts matched" in stdout + stderr or "Could not match supplied host pattern" in stdout + stderr:
        raise FixedHostError("a play of the Ansible run matched no host: nothing was deployed, check the inventory and the host's name")
    lines = ansible_recap(stdout).splitlines()
    if not lines or any(re.search(r"(?:failed|unreachable)=[1-9]", line) for line in lines) or not any(re.search(r"ok=[1-9]", line) for line in lines):
        raise FixedHostError("the Ansible run shows no recap of the host with a passed task: nothing was deployed")


def run_ansible(run_id: str, address: str, variables: dict[str, Any], playbook: str = "host.yml", connection: Connection | None = None) -> None:
    """Run one playbook on the host and keep its whole output privately. Only the recap counts of a playbook that passed are printed, because task output can
    hold variable values; a failure prints nothing of it. With a connection, a run without a passed task of the host is a failure too."""
    label, output_name, budget = PLAYBOOKS[playbook]
    environment = ansible_environment(run_id, address, connection)
    inventory = [] if connection is None else ["--inventory", connection.inventory]
    try:
        result = run_command(
            str(ROOT / ".venv" / "bin" / "ansible-playbook"),
            [*inventory, playbook, "--extra-vars", json.dumps(variables)],
            cwd=ROOT / "ansible",
            env=environment,
            timeout=budget,
        )
    except TimeoutExpired as error:
        partial = partial_text(error.stdout) + partial_text(error.stderr)
        note = f"; {kept_note(run_id, output_name, partial, 'partial output')}" if partial else ""
        raise FixedHostError(timeout_text(f"ansible-playbook {playbook}", budget) + note) from None
    kept = kept_note(run_id, output_name, result.stdout + result.stderr, "full output")
    if result.returncode != 0:
        raise FixedHostError(f"the Ansible {label} failed; {kept}")
    if connection is not None:
        require_recap(result.stdout, result.stderr)
    # The recap's counts are shown only for a playbook that passed: a failure shows fixed text (lead rule E3), and the kept output holds the recap.
    sys.stdout.write(ansible_recap(result.stdout))
    sys.stdout.write(f"the Ansible {label} passed; {kept}\n")


class Session(NamedTuple):
    """What one SSH session to a root script gave: whether the script's ready line came and the answer was written, its exit status and its output."""

    answered: bool
    returncode: int
    output: str


def secret_session(
    run_id: str, address: str, command: list[str], ready: str, answer: Callable[[Deadline], bytes], seconds: float, connection: Connection | None = None
) -> Session:
    """Run ``sudo <command>`` on the host over SSH and give ``answer(deadline)`` to its standard input only after its first line is exactly ``ready``.

    Nothing is written at the start of the session: a login startup file that reads standard input finds it empty, and a sudo that refuses the command (so
    no script runs and no ready line comes) leaves ``answer`` uncalled, so a credential that ``answer`` reads is not read. ``seconds`` is the deadline from the
    ready line, which covers ``answer``, the write and the script's reply. A session that ran out of time has the status ``external_intake.TIMED_OUT``. The
    script's output is decoded as strict UTF-8, and one that is not UTF-8 is empty, so the caller finds no known code in it."""
    try:
        answered, result = run_after_ready(
            "ssh",
            [*ssh_arguments(run_id, connection), f"{login_user(connection)}@{address}", "sudo", *command],
            env=child_environment(connection),
            ready=ready.encode(),
            answer=answer,
            ready_timeout=READY_SECONDS,
            timeout=seconds,
        )
    except TimeoutExpired:
        return Session(False, external_intake.TIMED_OUT, "")
    try:
        output = result.stdout.decode("utf-8")
    except UnicodeDecodeError:
        output = ""
    return Session(answered, result.returncode, output)


def sudo_policy_problem(run_id: str, address: str, source: Path, target: str, seconds: float, connection: Connection | None = None) -> str | None:
    """The code of a problem with a sudo drop-in on the host, or None when the host's file is the repository's file.

    The check reads the file's SHA-256 with one remote call (``sudo -n sha256sum <file>``). The codes are ``ssh_timeout``, ``ssh_failed``,
    ``policy_missing`` and ``policy_differs``."""
    expected = hashlib.sha256(source.read_bytes()).hexdigest()
    try:
        result = run_command(
            "ssh",
            [*ssh_arguments(run_id, connection), f"{login_user(connection)}@{address}", "sudo", "-n", "/usr/bin/sha256sum", target],
            env=child_environment(connection),
            timeout=seconds,
        )
    except TimeoutExpired:
        return "ssh_timeout"
    if result.returncode == 255:
        return "ssh_failed"
    if result.returncode != 0:
        return "policy_missing"
    words = result.stdout.split()
    return None if words and words[0] == expected else "policy_differs"


def licence_fact(code: str) -> str:
    """The non-secret fact for the AIStor playbook that a placement code stands for: ``placed`` or ``absent``."""
    if not isinstance(code, str) or code not in PLACEMENT_FACTS:
        raise ValueError("the licence placement is not one of placed, unchanged, absent and no_source")
    return PLACEMENT_FACTS[code]


def place_aistor_licence(run_id: str, address: str, connection: Connection | None = None) -> str:
    """Read AIStor's licence from this computer's OpenBao and place it on the host through one SSH session.

    Return ``placed``, ``unchanged``, ``absent`` or ``no_source``.

    The sudo policy file is checked first (its SHA-256 on the host). Then one session runs ``ssh <host> sudo /usr/bin/python3 -I <the licence script>``. Only
    after the script's ready line, which a sudo that refuses the command never lets come, is the licence read (``scripts/infra/aistor_licence.py``) and written
    to the session's standard input, where the script writes the one root-only file. It is never in an argument list, an environment variable, a file on this
    computer, an output or an error text; every failure is a fixed message. A licence that this computer's OpenBao does not hold (its 404) is ``absent``, and a
    computer with no Keychain item for the licence token or no ``security`` command is ``no_source``: neither is a failure, the script gets no input and no
    notice is printed here, because only the host can confirm that it has no licence (``report_aistor_state``)."""
    problem = sudo_policy_problem(run_id, address, LICENCE_POLICY_SOURCE, LICENCE_SUDOERS_FILE, POLICY_CHECK_SECONDS, connection)
    if problem is not None:
        raise FixedHostError(LICENCE_MESSAGES[problem].format(seconds=POLICY_CHECK_SECONDS))
    outcome: dict[str, Any] = {}

    def read_licence(deadline: Deadline) -> bytes:
        try:
            licence = aistor_licence.read_licence(environment=child_environment(connection))
        except aistor_licence.NoLicenceSource:
            outcome["placement"] = "no_source"
            return b""
        except aistor_licence.LicenceError as error:
            outcome["error"] = error
            return b""
        if licence is None:
            outcome["placement"] = "absent"
            return b""
        return licence.encode("ascii")

    sent = secret_session(run_id, address, LICENCE_COMMAND, LICENCE_READY, read_licence, LICENCE_SEND_SECONDS, connection)
    # A session that ran out of time says so first: the end of its time also stops the licence read, whose failure is then no cause.
    if sent.returncode == external_intake.TIMED_OUT:
        raise FixedHostError(LICENCE_MESSAGES["ssh_timeout"].format(seconds=LICENCE_SEND_SECONDS))
    if "error" in outcome:
        raise LicenceRefusal(describe_error(outcome["error"])) from None
    if "placement" in outcome:
        return str(outcome["placement"])
    code = sent.output.strip()
    if not sent.answered:
        if sent.returncode == 3 and code in BEFORE_READY_REFUSALS:
            raise FixedHostError(LICENCE_MESSAGES[f"script_{code}"])
        raise FixedHostError(LICENCE_MESSAGES["no_ready"])
    if sent.returncode == 0 and code in ("placed", "unchanged"):
        sys.stdout.write("the AIStor licence is placed on the host\n" if code == "placed" else "the AIStor licence is in place on the host and unchanged\n")
        return code
    if sent.returncode == 3 and code in LICENCE_REFUSALS:
        raise FixedHostError(LICENCE_MESSAGES[f"script_{code}"])
    if sent.returncode not in (0, 3):
        raise FixedHostError(LICENCE_MESSAGES["ssh_failed"])
    raise FixedHostError(LICENCE_MESSAGES["script_unknown"])


def report_aistor_state(run_id: str, address: str, placement: str, connection: Connection | None = None) -> None:
    """After the AIStor playbook: say whether AIStor was skipped, only when this computer sent no licence and the host's own record confirms the skip.

    The record is the file that the playbook writes (``skipped: ...`` or ``started``), read with one fixed read-only command. When it cannot be read or is not a
    known record, the notice says that the state is unconfirmed and claims no skip."""
    if licence_fact(placement) == "placed":
        return
    state = ssh_output(run_id, address, f"cat {AISTOR_STATE_FILE}", SSH_ATTEMPT_SECONDS, connection=connection)
    record = state.strip() if state else ""
    if record.startswith("skipped:"):
        sys.stdout.write(f"{LICENCE_NO_SOURCE_NOTICE if placement == 'no_source' else LICENCE_ABSENT_NOTICE}\n")
    elif record == "started":
        sys.stdout.write(f"{LICENCE_KEPT_NOTICE}\n")
    else:
        sys.stdout.write(f"{LICENCE_UNCONFIRMED_NOTICE}\n")


def place_external_secrets(run_id: str, address: str, configuration: dict[str, str], connection: Connection | None = None) -> None:
    """Give the host's OpenBao each external secret that is still empty there (``scripts/infra/external_intake.py``), through one SSH session for each call.

    A value travels on standard input of ``ssh <host> sudo /usr/bin/python3 -I <the intake script>`` and nowhere else, and only after that script's ready line:
    the value is read from the source only then. The source on this computer is the kind that ``EXTERNAL_SECRETS_SOURCE`` names in ``.env`` (``openbao``, or the
    default ``prompt``). Every failure is a fixed message that names the secret and never a value; the command shows fixed text and keeps that message in the
    run's raw folder."""
    problem = sudo_policy_problem(run_id, address, INTAKE_POLICY_SOURCE, INTAKE_SUDOERS, INTAKE_SEND_SECONDS, connection)
    if problem is not None:
        raise FixedHostError(INTAKE_POLICY_MESSAGES[problem].format(seconds=INTAKE_SEND_SECONDS))

    def session(name: str, document: Callable[[Deadline], str], seconds: float) -> tuple[int, str]:
        refused: list[external_intake.IntakeError] = []

        def give(deadline: Deadline) -> bytes:
            try:
                return document(deadline).encode()
            except external_intake.IntakeError as error:
                refused.append(error)
                return b""

        sent = secret_session(run_id, address, INTAKE_COMMAND, INTAKE_READY, give, seconds, connection)
        # A session that ran out of time is a timeout, whatever its stopped source then said.
        if refused and sent.returncode != external_intake.TIMED_OUT:
            raise refused[0]
        if not sent.answered and sent.returncode != external_intake.TIMED_OUT:
            return external_intake.NOT_READY, ""
        return sent.returncode, sent.output

    def ask_host(name: str, document: Callable[[Deadline], str]) -> tuple[int, str]:
        return session(name, document, INTAKE_SEND_SECONDS)

    def send_value(name: str, document: Callable[[Deadline], str]) -> tuple[int, str]:
        return session(name, document, INTAKE_VALUE_SECONDS)

    keychain = functools.partial(external_intake.keychain_token, child_environment(connection))
    source = (
        external_intake.openbao_within(token=keychain) if configuration.get("EXTERNAL_SECRETS_SOURCE") == "openbao" else external_intake.timed_prompt_source()
    )
    # Each secret's line names it, so the lines are written only after the whole intake passed; a refused intake keeps them with its reason (lead rule E3).
    lines: list[str] = []
    try:
        external_intake.run_intake(external_intake.declared_secrets(), ask_host, send_value, source, lines.append)
    except external_intake.IntakeError as error:
        kept = kept_note(run_id, INTAKE_FAILURE_FILE, "".join(f"{line}\n" for line in [*lines, str(error)]), "reason")
        raise IntakeRefusal(f"the intake of the external secrets stopped and sent nothing more; {kept}") from None
    for line in lines:
        external_intake.write_line(line)


CUTOVER_MARKER = "record_cutover_done"


def record_cutover(run_id: str) -> None:
    """Keep, in the run's folder, that a whole deploy of this release has cut the run's host over."""
    folder = ROOT / "runs" / run_id
    folder.mkdir(parents=True, exist_ok=True)
    replace_owned_file(folder / CUTOVER_MARKER, "cut over\n", state_root=folder, mode=0o644)


def host_up(
    aws: Aws,
    configuration: dict[str, str],
    binding: Path,
    confirm: str,
    *,
    aistor_repair: bool = False,
    aistor_workload_repair: bool = False,
    new_state: bool = False,
) -> int:
    existing = load_run(binding) if strict_reply.is_file(binding) else None
    backend, provision_host = (existing.backend, existing.provision_host) if existing else ("environment", True)
    if backend != "local" and provision_host:
        registry_user(configuration)
    if state_bootstrap.create(aws, configuration, binding, backend, provision_host, new_state=new_state) != 0:
        raise FixedHostError("the state bootstrap step failed")
    run = load_run(binding)
    if confirm:
        apply_plan(run, confirm)
    elif save_plan(run, configuration, "apply"):
        sys.stdout.write("stopped for review: read the full plan text, then run make host-up CONFIRM=<the code above>\n")
        return 0
    host_name = f"platform-{configuration['ENVIRONMENT']}"
    if run.backend == "local" or not run.provision_host:
        sys.stdout.write(f"run {run.run_id}: the host already exists and Terraform does not touch it, so this run deploys nothing to it\n")
        write_inventory(binding)
        return 0
    state = state_json(run, configuration)
    plan = saved_plan(run.run_id, applied=bool(confirm))
    require_current_inputs(run.run_id, plan)
    heavy_memory = heavy_memory_variables(run.run_id, state, planned_heavy_figure(plan))
    deployment = deploy_variables(configuration, platform_commit())
    peer = wait_until_reachable(aws, run.run_id, instance_id(state), host_name)
    address = peer.address
    record_tailscale_device(run.run_id, host_name, peer.device_id)
    require_current_inputs(run.run_id, plan)
    variables = workload_variables(state, configuration["AWS_REGION"]) | heavy_memory | deployment
    run_ansible(run.run_id, address, variables)
    place_external_secrets(run.run_id, address, configuration)
    run_ansible(run.run_id, address, variables, "stack.yml")
    placement = place_aistor_licence(run.run_id, address)
    storage_variables = (
        variables
        | {"aistor_licence_placement": licence_fact(placement)}
        | {"aistor_repair_once": aistor_repair, "aistor_workload_repair_once": aistor_workload_repair}
    )
    run_ansible(run.run_id, address, storage_variables, "storage.yml")
    report_aistor_state(run.run_id, address, placement)
    run_ansible(run.run_id, address, variables, "connection.yml")
    record_cutover(run.run_id)
    write_inventory(binding)
    sys.stdout.write(f"run {run.run_id}: the host {host_name} is up and its inventory is written\n")
    return 0


def host_stop(aws: Aws, configuration: dict[str, str], binding: Path) -> int:
    run = load_run(binding)
    instance = instance_id(state_json(run, configuration))
    aws.call("ec2", "stop-instances", "--instance-ids", instance)
    wait_for("the instance to stop", lambda budget: instance_state(aws, instance, budget) == "stopped" or None, INSTANCE_DEADLINE_SECONDS)
    sys.stdout.write(f"run {run.run_id}: the host is stopped and its disk is kept\n{STOPPED_BILLING}\n")
    return 0


def host_start(aws: Aws, configuration: dict[str, str], binding: Path, *, legacy_key_retired: bool = False) -> int:
    run = load_run(binding)
    if not legacy_key_retired and not strict_reply.is_file(ROOT / "runs" / run.run_id / CUTOVER_MARKER):
        raise FixedHostError(
            "this host has not been cut over from the Airbyte record load, and its old services start at boot, where an interrupted record sync can write"
            " Nessie main before any deploy step runs: first deactivate the project access key that the host holds, as the README section"
            " 'Cut a host over from the Airbyte record load' says, then run .venv/bin/python -m scripts.infra.host start --legacy-key-retired=1"
        )
    instance = instance_id(state_json(run, configuration))
    aws.call("ec2", "start-instances", "--instance-ids", instance)
    host_name = f"platform-{configuration['ENVIRONMENT']}"
    peer = wait_until_reachable(aws, run.run_id, instance, host_name)
    record_tailscale_device(run.run_id, host_name, peer.device_id)
    write_inventory(binding)
    sys.stdout.write(f"run {run.run_id}: the host {host_name} is started and answers over Tailscale\n")
    return 0


def host_check(host_name: str, instance: str) -> int:
    """Succeed only when the peer with the host's name and tag answers over SSH as the instance with the given ID."""
    address = host_peer(host_name).address
    keep_host_keys_of("deploy", instance)
    found = wait_for("SSH over Tailscale", lambda budget: ssh_output("deploy", address, INSTANCE_ID_COMMAND, budget), SSH_DEADLINE_SECONDS)
    require_instance(found, instance, host_name)
    sys.stdout.write(f"the host answers over Tailscale SSH as {host_name}\n")
    return 0


@operator_command
def main() -> int:
    """Run one host command and return a non-zero code on a refusal, an expired deadline or a failure."""
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=["up", "stop", "start", "check"])
    parser.add_argument("--host-name", default="", help="check: the host's Tailscale name, for example platform-dev")
    parser.add_argument("--instance-id", default="", help="check: the EC2 instance ID that the host must answer with")
    parser.add_argument("--confirm", default="", help="up: the confirmation code of the reviewed plan")
    parser.add_argument(
        "--aistor-repair",
        action="store_true",
        help="up: let this one run repair AIStor's accounts with the root pair (python -m scripts.infra.host up --aistor-repair; make never passes it)",
    )
    parser.add_argument(
        "--new-state",
        action="store_true",
        help="up: the environment has no state file yet and has never been applied (python -m scripts.infra.host up --new-state; make never passes it)",
    )
    parser.add_argument(
        "--aistor-workload-repair",
        action="store_true",
        help="up: let this one run make or repair the AIStor accounts of the workloads alone with the root pair, never the project user or the audit identity",
    )
    parser.add_argument(
        "--legacy-key-retired",
        default="",
        help="start: 1 says that the project access key that a host not yet cut over holds is deactivated, so its old record sync can write nothing",
    )
    parser.add_argument("--binding", type=Path, default=state_bootstrap.DEFAULT_BINDING, help="the run binding file; the default is runs/run_binding.json")
    arguments = parser.parse_args()
    if arguments.legacy_key_retired and arguments.command != "start":
        parser.error("--legacy-key-retired belongs to start alone")
    if arguments.legacy_key_retired not in ("", "1"):
        return show_advice(LEGACY_KEY_VALUE_REFUSAL)
    if arguments.aistor_repair and arguments.command != "up":
        parser.error("--aistor-repair belongs to up alone")
    if arguments.new_state and arguments.command != "up":
        parser.error("--new-state belongs to up alone")
    if arguments.aistor_workload_repair and arguments.command != "up":
        parser.error("--aistor-workload-repair belongs to up alone")
    if arguments.command == "check" and HOST_NAME_FORM.fullmatch(arguments.host_name) is None:
        parser.error("check needs --host-name, the host's Tailscale name: platform- and the environment")
    if arguments.command == "check" and INSTANCE_ID_FORM.fullmatch(arguments.instance_id) is None:
        parser.error("check needs --instance-id, an EC2 instance ID: the letters i- and 8 to 17 hexadecimal digits")
    try:
        if arguments.command == "check":
            return host_check(arguments.host_name, arguments.instance_id)
        configuration = load_configuration()
        aws = Aws(configuration["AWS_PROFILE"], configuration["AWS_REGION"], keeps_errors=True)
        if arguments.command == "up":
            return host_up(
                aws,
                configuration,
                arguments.binding,
                arguments.confirm,
                aistor_repair=arguments.aistor_repair,
                aistor_workload_repair=arguments.aistor_workload_repair,
                new_state=arguments.new_state,
            )
        if arguments.command == "stop":
            return host_stop(aws, configuration, arguments.binding)
        return host_start(aws, configuration, arguments.binding, legacy_key_retired=arguments.legacy_key_retired == "1")
    except (ConfigurationError, WrapperError, LocalStateError, HostError, AwsError, WarehouseError) as error:
        return show_error(error)


if __name__ == "__main__":
    sys.exit(main())
