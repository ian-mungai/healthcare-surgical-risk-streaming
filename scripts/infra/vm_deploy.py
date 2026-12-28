"""The existing-machine adapter of the self-host migration (slice 2): deploy the platform to a Linux machine that the owner provides, with no cloud API.

Run from the repository root, through ``.venv/bin/python -m scripts.infra.vm_deploy <command> --address NAME --user LOGIN [--host-key-fingerprint SHA256:...]``.
The machine is the module-test VM now and the home server later. The owner gives its address (its Tailscale name) and its login user as arguments: no tracked
file names a machine. The adapter's operations are the slice 2 contract's:

``create`` does nothing: the machine exists. ``start`` and ``stop`` refuse with a fixed message: the owner starts and stops the machine.
``check`` is ``state``. It finds the machine over Tailscale by its name (no tag is assumed) and reads its SSH host key with ``ssh-keyscan`` without trusting it.
Without ``--host-key-fingerprint`` it prints that fingerprint and stops there, with no login. With the fingerprint that the owner read on the machine it pins
that one key for every SSH and Ansible connection of the invocation: a file that only this invocation made, with a name of its own and no write permission, that
holds only that key. SSH takes the key from it with ``StrictHostKeyChecking=yes`` and from no other place (no global file, no known-hosts command, no address
check) and shares no connection with another run, so a second approval cannot change the key that a first connection reads, the approval binds the connection
and a rebuilt machine is refused until the owner approves its new key. The invocation removes its pin when it ends. It then logs in as the given user and
reports the machine's opaque ID (hashed on the machine), real memory and real disk. It refuses:

- a machine that is not x86-64 Ubuntu 24.04, or whose login has no passwordless sudo (README, "Deploy to a machine without AWS");
- a machine that holds AWS state: credential files or a renewal unit that are not this deploy's own AIStor sessions, AWS environment files, an AWS key or its
  secret in the current or the retired folder of the secrets, AWS credentials or configuration in the login's or root's ``.aws`` folder or a reachable
  instance-metadata address;
- a machine whose Docker cannot list its containers or holds one that is not of this deploy's Compose project, marked or not, because the Docker role
  restarts the daemon and with it every container;
- a machine without this deploy's ownership marker that holds k3s, Airbyte objects or forwarders of an earlier release.

It names each finding and removes or stops nothing of its own accord. ``up`` needs the fingerprint. It runs ``check``, writes the marker on a clean machine,
then runs the host playbook, the intake of the external secrets, the stack playbook, the placement of AIStor's licence, the AIStor step and the connection
playbook through ``ansible/inventory_vm.yml`` with ``deploy_target=vm``.

What a later slice of the migration still replaces is named in ``SLICE_SKIPS`` and printed by ``up``. The launcher
calls no AWS API and no Terraform. Its Ansible runs and its own programs get AWS_PROFILE=no-such-profile and AWS_CONFIG_FILE and AWS_SHARED_CREDENTIALS_FILE
at /dev/null, and it refuses to start when this computer's environment holds an AWS credential or another profile or credential file. The machine holds no
AWS identity. The launcher changes no state of the host module: each call gets its connection, and every program that a call starts gets that environment.

Every wait has a deadline and fails with a message that names what did not happen. A message names no value of the machine's answer. Every line on standard
error is a row of the closed result table (``scripts.results``): each thing that a check found has its own row, shown before the row of the refusal.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import os
import re
import secrets
import shlex
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, NamedTuple

from scripts.held_output import show, show_advice, show_error
from scripts.infra import aistor_licence, host
from scripts.infra.host import Connection, FixedHostError, HostError, NoPeerError, Peer
from scripts.ingestion.closed import ClosedInputError, QuietParser
from scripts.ingestion.output_file import write_new_file
from scripts.operator_output import operator_command
from scripts.process import TimeoutExpired, run_command
from scripts.project_config import ENV_FILE, ROOT, ConfigurationError, load_configuration
from scripts.stack.heavy_inputs import heavy_inputs_document
from scripts.stack.limits import LIMITS_FILE, LimitsError, load_limits
from scripts.stack.warehouse import WarehouseError

VM_RUN_ID = "vm"
INVENTORY = "inventory_vm.yml"
DEPLOY_TARGET = "vm"
NO_CLOUD = {"AWS_PROFILE": "no-such-profile", "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null"}
# Names of the variables that hold or select an AWS credential. Any of them set to a value is refused, except the three of NO_CLOUD at their own values. Each
# has its own row of the result table (its names are ``results.CLOUD_VARIABLES``; a test holds the two equal), so a refusal names the variables that it found.
CREDENTIAL_ROWS = {
    "AWS_ACCESS_KEY_ID": "vm_deploy_unset_aws_access_key_id",
    "AWS_SECRET_ACCESS_KEY": "vm_deploy_unset_aws_secret_access_key",
    "AWS_SESSION_TOKEN": "vm_deploy_unset_aws_session_token",
    "AWS_SECURITY_TOKEN": "vm_deploy_unset_aws_security_token",
    "AWS_WEB_IDENTITY_TOKEN_FILE": "vm_deploy_unset_aws_web_identity_token_file",
    "AWS_ROLE_ARN": "vm_deploy_unset_aws_role_arn",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI": "vm_deploy_unset_aws_container_credentials_full_uri",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "vm_deploy_unset_aws_container_credentials_relative_uri",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN": "vm_deploy_unset_aws_container_authorization_token",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": "vm_deploy_unset_aws_container_authorization_token_file",
    "AWS_DEFAULT_PROFILE": "vm_deploy_unset_aws_default_profile",
    "AWS_PROFILE": "vm_deploy_unset_aws_profile",
    "AWS_CONFIG_FILE": "vm_deploy_unset_aws_config_file",
    "AWS_SHARED_CREDENTIALS_FILE": "vm_deploy_unset_aws_shared_credentials_file",
}
PROBE_SECONDS = 60
# The exit status of ssh itself when it fails; any other status is the probe's own.
SSH_FAILURE = 255
SCAN_SECONDS = 20
# The marker of this deploy on a machine (ansible/group_vars/all.yml holds the same two values; a test keeps them equal).
MARKER_PATH = "/etc/surgical_platform_owner"
MARKER_CONTENT = "surgical-risk-streaming platform deploy"
METADATA_ADDRESS = "169.254.169.254"
AIRBYTE_PORT = 8000
# The Compose project of compose/compose.yml (a test keeps the name equal to the file's). A container with this label is the deploy's own only on a machine
# with the deploy's marker: a label alone proves nothing, because anyone who runs Docker can set it.
COMPOSE_PROJECT = "surgical_risk"
# The probe runs in /bin/sh with an empty environment and this PATH, whatever the login shell is. Ubuntu 24.04 keeps /bin and /sbin as links to these.
PROBE_PATH = "/usr/sbin:/usr/bin"
# The folders where a Docker client or daemon is looked for, as files: a lookup on one PATH would miss a client that another PATH finds.
DOCKER_FOLDERS = ("/usr/local/sbin", "/usr/local/bin", "/usr/sbin", "/usr/bin", "/snap/bin")
DOCKER_SOCKETS = ("/run/docker.sock", "/var/run/docker.sock")
DOCKER_UNITS = ("docker.service", "docker.socket")
# The daemon that the Docker role configures and restarts: the list names it, so no Docker context or other host is read instead.
LOCAL_DOCKER_HOST = "unix:///var/run/docker.sock"
# The label is printed as JSON, so it is compared exactly: a newline or a space in it cannot change the rows.
DOCKER_FORMAT = '{{.ID}} {{json (.Label "com.docker.compose.project")}}'
# The shell builds the format's double braces from octal escapes, so the script holds no template mark and Ansible passes it to the machine unchanged.
SHELL_FORMAT = DOCKER_FORMAT.replace('"', '\\"').replace("{{", "${open}").replace("}}", "${shut}")
FOREIGN_TEXTS = {
    "foreign_k3s": "k3s (the deploy would write its configuration and restart it)",
    "foreign_forwarder": "the forwarder units airbyte-nessie-route of an earlier release (the deploy would stop and remove them)",
    "foreign_airbyte": (
        f"an Airbyte folder or a TCP listener on port {AIRBYTE_PORT} (the deploy would cancel its jobs and delete its connections, sources and destinations)"
    ),
}
DOCKER_TEXTS = {
    "unreadable": (
        "Docker that the deploy cannot read in full as root (no confirmed absence of the client, no complete list of its containers or a row that is not an ID "
        "and a label), so it cannot tell whether a container is there that it did not make"
    ),
    "foreign": (
        f"Docker containers that are not of the Compose project {COMPOSE_PROJECT} (the deploy would change the daemon's configuration and restart it, "
        "and with it every container)"
    ),
    "stopped": (
        "Docker that is installed but whose service is not running: its containers cannot be read without starting it, and the deploy would start it and "
        "with it every container set to restart (the owner starts Docker and removes the containers that are not this deploy's, or uses another machine)"
    ),
    "ours_without_marker": (
        f"Docker containers of the Compose project {COMPOSE_PROJECT} on a machine without this deploy's marker (a label alone does not show that this deploy "
        "made them, and the first deploy claims only a machine with no container)"
    ),
}
# The AWS keys that no deploy of this project may leave on a machine, in the current and in the retired folder of the secrets: the key and its secret each.
KEY_FILES = tuple(f"/opt/platform/secrets/{folder}/{name}" for folder in ("airbyte", "airbyte_api") for name in ("aws_access_key_id", "aws_secret_access_key"))
AWS_TEXTS = {
    "aws_credentials": (
        "credential files under /run/workload_access or /etc/workload_access that are not the AIStor sessions of a machine with this deploy's marker: the "
        "owner removes the files"
    ),
    "aws_renewal": (
        "a workload-credentials service or timer that is not the AIStor renewal of a machine with this deploy's marker: the owner stops, disables and removes "
        "the units"
    ),
    "aws_environment": (
        "AWS settings in /etc/environment, /etc/environment.d, /etc/profile.d or the credentials or config file of the .aws folder of the login user or of "
        "root: the owner removes them"
    ),
    "aws_key": (
        "an AWS access key or its secret under /opt/platform/secrets/airbyte or the retired /opt/platform/secrets/airbyte_api: the owner removes the files"
    ),
    "aws_metadata": f"a reachable instance-metadata address {METADATA_ADDRESS}: the owner blocks it on the machine or uses another machine",
}
# Each text is a warning row of the result table, which the launcher shows before the row of its refusal. The two texts of a missing figure are refusals.
FIGURE_TEXTS = {
    "memory_kib": "the machine's memory figure is missing or not a positive whole number: nothing was started",
    "disk_kib": "the machine's disk figure is missing or not a positive whole number: nothing was started",
}
REFUSALS = (*FOREIGN_TEXTS.values(), *DOCKER_TEXTS.values(), *AWS_TEXTS.values(), *FIGURE_TEXTS.values())
# The two fields that this project's helper writes into each credential file (ansible/roles/workload_access/files/workload_credentials.py, BINDING_FIELDS):
# an AWS session of an earlier release holds neither. The unit of the renewal names AIStor in its description, and the AWS one of an earlier release does not.
SESSION_FIELDS = ("Issuer", "Workload")
RENEWAL_UNIT = "/etc/systemd/system/workload-credentials.service"
# Read the Docker of the machine as root and print one state. Absent needs proof that no local daemon is there: no client or daemon file in any of the
# folders, no socket and both units unknown to systemd. A daemon whose service is not running is stopped and never asked, because a request to its socket
# would start it. A client lists the containers of the local daemon. The list reaches awk as decimal byte numbers from od, so no shell variable or tool
# drops a NUL byte. Each of the three commands (the list, od and awk) prints its own exit status on descriptor 3, which none of them can write, and a state
# counts only when all three ended with status 0: the shell has no pipefail, and the status of a pipeline is that of its last command alone. No byte is no
# container. Otherwise each row is 12 lowercase hexadecimal digits, a space and the label as a JSON string, and ends with a newline. A control byte other
# than the newline, a blank row, a last row without its newline, any other row, a command that failed, a missing status or an unknown state is unreadable.
HEX_BYTES = "".join(f" {byte}" for byte in b"0123456789abcdef")
DOCKER_CLASSIFY = f"""function row(first, last,   i, label) {{
  if (last - first < 14 || byte[first + 12] != 32 || byte[first + 13] != 34 || byte[last] != 34) {{ bad = 1; return }}
  for (i = first; i < first + 12; i++) if (!index("{HEX_BYTES} ", " " byte[i] " ")) {{ bad = 1; return }}
  label = ""
  for (i = first + 13; i <= last; i++) label = label " " byte[i]
  if (label == own) ours++
  else other++
}}
{{ for (i = 1; i <= NF; i++) byte[++count] = $i + 0 }}
END {{
  if (count == 0) {{ print "none"; exit }}
  if (byte[count] != 10) {{ print "unreadable"; exit }}
  first = 1
  for (i = 1; i <= count; i++) {{
    if (byte[i] == 10) {{ row(first, i - 1); first = i + 1 }}
    else if (byte[i] < 32 || byte[i] == 127) bad = 1
  }}
  if (bad) print "unreadable"
  else if (other) print "foreign"
  else if (ours) print "ours"
  else print "none"
}}
"""
# The project label as awk builds it from the byte numbers of a row: a space before each byte number of the JSON string.
OWN_LABEL = "".join(f" {byte}" for byte in f'"{COMPOSE_PROJECT}"'.encode())
DOCKER_SCRIPT = f"""client=
for folder in {" ".join(DOCKER_FOLDERS)}; do
  if [ -z "$client" ] && [ -f "$folder/docker" ] && [ -x "$folder/docker" ]; then client=$folder/docker; fi
done
if [ -z "$client" ]; then
  daemon=
  for folder in {" ".join(DOCKER_FOLDERS)}; do
    if [ -e "$folder/docker" ] || [ -e "$folder/dockerd" ]; then daemon=found; fi
  done
  for socket in {" ".join(DOCKER_SOCKETS)}; do
    if [ -e "$socket" ] || [ -L "$socket" ]; then daemon=found; fi
  done
  for unit in {" ".join(DOCKER_UNITS)}; do
    if ! unit_absent "$unit"; then daemon=found; fi
  done
  if [ -z "$daemon" ]; then echo docker=absent; else echo docker=unreadable; fi
elif ! systemctl is-active --quiet docker.service; then
  echo docker=stopped
else
  open=$(printf '\\173\\173')
  shut=$(printf '\\175\\175')
  format="{SHELL_FORMAT}"
  report=$( {{
    {{ if env -u DOCKER_CONTEXT DOCKER_HOST={LOCAL_DOCKER_HOST} "$client" ps -a --format "$format" 3>&-; then code=0; else code=$?; fi
      echo "list_exit=$code" >&3; }} |
      {{ if od -An -v -tu1 3>&-; then code=0; else code=$?; fi; echo "bytes_exit=$code" >&3; }} |
      {{ if awk -v own='{OWN_LABEL}' '{DOCKER_CLASSIFY}' 3>&-; then code=0; else code=$?; fi; echo "filter_exit=$code"; }}
  }} 3>&1 )
  lines=0; listed=; converted=; filtered=; state=
  while IFS= read -r line; do
    lines=$((lines + 1))
    case "$line" in
      list_exit=0) listed=1 ;;
      bytes_exit=0) converted=1 ;;
      filter_exit=0) filtered=1 ;;
      none|ours|foreign) state=$line ;;
    esac
  done <<REPORT
$report
REPORT
  if [ "$lines" -ne 4 ] || [ -z "$listed" ] || [ -z "$converted" ] || [ -z "$filtered" ]; then state=; fi
  case "$state" in
    none) echo docker=none ;;
    ours) echo docker=ours ;;
    foreign) echo docker=foreign ;;
    *) echo docker=unreadable ;;
  esac
fi
"""
# The functions of the root script. A unit is absent only when systemd answers not-found; a TCP test that cannot run stops the probe.
ROOT_FUNCTIONS = """found() { printf '%s=found\\n' "$1"; }
load_state() { if state=$(systemctl show -p LoadState --value "$1"); then printf '%s\\n' "$state"; else echo unknown; fi; }
unit_absent() { [ "$(load_state "$1")" = not-found ]; }
reach() {
  if timeout 2 bash -c "exec 3<>/dev/tcp/$1/$2" 2>/dev/null; then return 0; else code=$?; fi
  case "$code" in 1|124) return 1 ;; *) exit 5 ;; esac
}
"""


# A TCP socket that listens on the Airbyte port, read from the kernel's tables without a connection, which socket activation could answer by starting a
# service. A missing IPv4 table stops the probe.
AIRBYTE_LISTENER = f'FNR != 1 && $4 == "0A" && $2 ~ /:{AIRBYTE_PORT:04X}$/ {{ print "listen" }}'
# The controlled shell of every part that runs as root: an empty environment but for a fixed PATH, the C locale and root's home.
ROOT_SHELL = ("/usr/bin/env", "-i", f"PATH={PROBE_PATH}", "LC_ALL=C", "HOME=/root", "/bin/sh", "-c")


def docker_inventory_command() -> list[str]:
    """The Docker part of the probe on its own, as one argument list that prints one line ``docker=<state>``.

    The Docker role runs it as root before it writes any configuration, before its package step and before its restart. Each of the three checks stops the
    role unless the command ends well and prints one of the states that the check accepts."""
    return [*ROOT_SHELL, f"set -eu\n{ROOT_FUNCTIONS}{DOCKER_SCRIPT}"]


def root_script() -> str:
    """The part of the probe that runs as root, as the playbooks do: system, figures, hashed machine ID, marker, foreign state, AWS state and Docker.

    It runs with ``set -eu``: a command that fails stops it before its output is read, and the SSH command then ends with that failure."""
    keys = " || ".join(f"[ -e {path} ]" for path in KEY_FILES)
    not_ours = " -o ".join(f"! -exec grep -q '\"{field}\"' {{}} ';'" for field in SESSION_FIELDS)
    return f"""set -eu
login=$1
{ROOT_FUNCTIONS}. /etc/os-release
arch=$(uname -m)
printf 'arch=%s\\nos=%s-%s\\n' "$arch" "$ID" "$VERSION_ID"
memory=$(awk '/^MemTotal:/ {{print $2}}' /proc/meminfo)
printf 'memory_kib=%s\\n' "$memory"
sizes=$(df -k --output=size /)
disk=$(awk 'NR == 2 {{print $1}}' <<SIZES
$sizes
SIZES
)
printf 'disk_kib=%s\\n' "$disk"
digest=$(sha256sum /etc/machine-id)
printf 'machine_id=%.12s\\n' "$digest"
owned=
if [ -e {MARKER_PATH} ] || [ -L {MARKER_PATH} ]; then
  content=$(cat {MARKER_PATH})
  if [ "$content" = "{MARKER_CONTENT}" ]; then echo marker=ours; owned=yes; else echo marker=other; fi
else
  echo marker=absent
fi
if [ -e /etc/rancher/k3s/config.yaml ] || [ -e /usr/local/bin/k3s ] || ! unit_absent k3s.service; then found foreign_k3s; fi
if [ -e /etc/systemd/system/airbyte-nessie-route.socket ] || [ -e /etc/systemd/system/airbyte-nessie-route.service ]; then found foreign_forwarder; fi
listener=$(awk '{AIRBYTE_LISTENER}' /proc/net/tcp)
if [ -e /proc/net/tcp6 ]; then listener=$listener$(awk '{AIRBYTE_LISTENER}' /proc/net/tcp6); fi
if [ -e /opt/platform/airbyte ] || [ -n "$listener" ]; then found foreign_airbyte; fi
credentials=
for folder in /run/workload_access /etc/workload_access; do
  if [ -d "$folder" ]; then
    if [ -n "$owned" ]; then listing=$(find "$folder" -name credentials.json '(' {not_ours} ')' -print)
    else listing=$(find "$folder" -name credentials.json); fi
    credentials=$credentials$listing
  fi
done
if [ -n "$credentials" ]; then found aws_credentials; fi
if ! unit_absent workload-credentials.service || ! unit_absent workload-credentials.timer; then
  if [ -z "$owned" ] || ! grep -q '^Description=.*AIStor' {RENEWAL_UNIT}; then found aws_renewal; fi
fi
entry=$(getent passwd "$login")
home=$(cut -d: -f6 <<ENTRY
$entry
ENTRY
)
settings=
for file in /etc/environment /etc/environment.d/* /etc/profile.d/*; do
  if [ -f "$file" ]; then
    if grep -Eq '^[[:space:]]*(export[[:space:]]+)?AWS_' "$file"; then settings=found; else code=$?; [ "$code" -eq 1 ] || exit 4; fi
  fi
done
for file in "$home/.aws/credentials" "$home/.aws/config" /root/.aws/credentials /root/.aws/config; do
  if [ -e "$file" ]; then settings=found; fi
done
if [ -n "$settings" ]; then found aws_environment; fi
if {keys}; then found aws_key; fi
if reach {METADATA_ADDRESS} 80; then found aws_metadata; fi
{DOCKER_SCRIPT}"""


def login_script() -> str:
    """The part of the probe that runs as the login user: its name and group, then the root part through passwordless sudo when the login has it."""
    root = shlex.join(["sudo", "-n", *ROOT_SHELL, root_script(), "probe"])
    return f"""set -eu
user=$(id -un)
group=$(id -gn)
printf 'user=%s\\ngroup=%s\\n' "$user" "$group"
if sudo -n true 2>/dev/null; then
  report=$({root} "$user")
  printf 'sudo=ok\\n%s\\n' "$report"
fi
"""


def probe_command() -> str:
    """The one read-only SSH command: the login part in /bin/sh with an empty environment, so the login shell only starts it."""
    return shlex.join(["/usr/bin/env", "-i", f"PATH={PROBE_PATH}", "LC_ALL=C", "/bin/sh", "-c", login_script()])


PROBE_COMMAND = probe_command()
WHOLE_NUMBER = re.compile(r"[1-9][0-9]{0,15}")
FINGERPRINT_FORM = re.compile(r"SHA256:[A-Za-z0-9+/]{43}")
MACHINE_ID_FORM = re.compile(r"[0-9a-f]{12}")
ADDRESS_FORM = re.compile(r"[A-Za-z0-9][A-Za-z0-9.-]{0,252}")
USER_FORM = re.compile(r"[a-z_][a-z0-9_-]{0,31}")
GROUP_FORM = USER_FORM
# What a later slice of the self-host migration (board card PVTI_lAHOAb09Tc4BsZ8KzhLoowA) still replaces on this target: a step that this program leaves
# out, which the slice's join removes here.
SLICE_SKIPS = {
    "6": "the owner joins the machine to Tailscale by hand: the join with a tagged auth key (scripts/infra/tailscale_key.py) is not a step of this deploy yet, "
    "so no tag is assumed",
}


class MachineState(NamedTuple):
    """What an existing machine says about itself: its address, approved SSH host key fingerprint, opaque ID, figures and whether the deploy owns it."""

    address: str
    host_key: str
    machine_id: str
    memory_mib: int
    disk_gib: int
    ownership: str


class Probe:
    """What the machine said about itself: its login user and group, architecture, system, sudo, figures, hashed machine ID, marker, foreign and AWS state."""

    def __init__(self, fields: Mapping[str, str]) -> None:
        self.fields = dict(fields)

    @property
    def memory_mib(self) -> int:
        return self.number("memory_kib") // 1024

    @property
    def disk_gib(self) -> int:
        return self.number("disk_kib") // 1024**2

    def number(self, name: str) -> int:
        text = self.fields.get(name, "")
        if WHOLE_NUMBER.fullmatch(text) is None:
            raise FixedHostError(FIGURE_TEXTS[name])
        return int(text)

    @property
    def machine_id(self) -> str:
        """An opaque ID: the first 12 hexadecimal digits of the SHA-256 of the machine's own ID, made on the machine, so its ID never crosses SSH."""
        found = self.fields.get("machine_id", "")
        if MACHINE_ID_FORM.fullmatch(found) is None:
            raise FixedHostError("the machine reports no opaque machine ID of 12 hexadecimal digits: nothing was started")
        return found

    @property
    def group(self) -> str:
        found = self.fields.get("group", "")
        if GROUP_FORM.fullmatch(found) is None:
            raise FixedHostError("the machine reports no login group in a usual form: nothing was started")
        return found

    def found(self, texts: Mapping[str, str]) -> list[str]:
        """The fixed text of each finding in ``texts`` that the machine reported, in the order of ``texts``."""
        return [text for name, text in texts.items() if self.fields.get(name) == "found"]


def visible_credentials(environment: Mapping[str, str]) -> list[str]:
    """The names of the variables in ``environment`` that hold or select an AWS credential. A no-cloud variable at its own value is not one."""
    return [name for name in CREDENTIAL_ROWS if environment.get(name) and environment[name] != NO_CLOUD.get(name)]


def refuse_credentials(environment: Mapping[str, str]) -> None:
    """Refuse a start when ``environment`` holds an AWS credential or another profile or file. Each variable has its own row, which never holds a value."""
    names = visible_credentials(environment)
    for name in names:
        show(CREDENTIAL_ROWS[name])
    if names:
        raise FixedHostError(
            "this computer's environment holds an AWS credential or another AWS profile or file: the VM deploy refuses to start; unset the variables that the "
            "lines above name"
        )


def no_cloud_environment(environment: Mapping[str, str]) -> dict[str, str]:
    """The environment of every program that the launcher starts: ``environment`` with the three no-cloud values over it."""
    return dict(environment) | NO_CLOUD


def select_vm_peer(status: Mapping[str, Any], host_name: str) -> Peer:
    """The one online peer named ``host_name``. A peer that is offline or absent, or two online peers of that name, is refused."""
    host.require_connected(dict(status))
    peers = [item for item in (status.get("Peer") or {}).values() if item.get("HostName") == host_name and item.get("Online")]
    if not peers:
        raise NoPeerError("no online peer in the Tailscale network has the name that --address gives")
    if len(peers) > 1:
        raise FixedHostError(
            "more than one online peer has the name that --address gives: remove the extra devices in the Tailscale console, then run the command again"
        )
    return Peer(str(peers[0]["DNSName"]).rstrip("."), str(peers[0]["ID"]))


def fingerprint_of(key_blob: bytes) -> str:
    """The SHA-256 fingerprint of a public key in the form ``ssh-keygen -l`` prints."""
    return "SHA256:" + base64.b64encode(hashlib.sha256(key_blob).digest()).decode().rstrip("=")


def scan_host_key(address: str) -> tuple[str, str]:
    """The machine's ed25519 host key as it presents it now, and its fingerprint. The key is read, not trusted: ``pin_host_key`` checks it."""
    try:
        result = run_command("ssh-keyscan", ["-T", "10", "-t", "ed25519", address], env=no_cloud_environment(os.environ), timeout=SCAN_SECONDS)
    except TimeoutExpired:
        raise FixedHostError(f"the machine did not present an SSH host key within {SCAN_SECONDS} seconds") from None
    keys = [line.split() for line in result.stdout.splitlines() if line and not line.startswith("#")]
    keys = [parts for parts in keys if len(parts) == 3 and parts[1] == "ssh-ed25519"]
    if result.returncode != 0 or len(keys) != 1:
        raise FixedHostError("the machine presents no single ed25519 SSH host key: nothing was started")
    try:
        blob = base64.b64decode(keys[0][2], validate=True)
    except binascii.Error:
        raise FixedHostError("the machine presents an SSH host key that is not valid: nothing was started") from None
    return keys[0][2], fingerprint_of(blob)


def run_folder() -> Path:
    return ROOT / "runs" / VM_RUN_ID


def pin_host_key(address: str, approved: str, user: str) -> Connection:
    """Pin the machine's host key for every connection of this invocation, when it is the one the owner approved.

    The pin is a file that only this call makes, under a name of its own (a new file that no other file replaces), with no write permission. It holds that
    one key and nothing else, so a second approval of the same address, in this process or in another, cannot change what a first connection reads.
    Every SSH and Ansible call uses it with StrictHostKeyChecking=yes and no other lookup of a host key, so a machine that presents another key at any later
    moment is refused by SSH itself, with no gap between this check and the connection. The caller removes the pin when its invocation ends."""
    blob, found = scan_host_key(address)
    if found != approved:
        raise FixedHostError("the machine presents another SSH host key than the one the owner gave: nothing was started")
    folder = run_folder()
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"known_hosts_pinned_{secrets.token_hex(16)}"
    try:
        write_new_file(path, f"{address} ssh-ed25519 {blob}\n", mode=0o444)
    except ClosedInputError:
        raise FixedHostError("the file that pins the approved SSH host key could not be made: nothing was started") from None
    return Connection(user, path, INVENTORY, NO_CLOUD)


def probe_machine(address: str, connection: Connection) -> Probe:
    """Read the machine's figures and state with one SSH command. A failed login, a timeout, a probe that stopped or an empty answer is a refusal that names no
    text of the answer: the answer is read only when the command ended well."""
    try:
        result = run_command(
            "ssh",
            [*host.ssh_arguments(VM_RUN_ID, connection), f"{connection.user}@{address}", PROBE_COMMAND],
            env=no_cloud_environment(os.environ),
            timeout=PROBE_SECONDS,
        )
    except TimeoutExpired:
        raise FixedHostError(f"the machine did not answer over SSH within {PROBE_SECONDS} seconds") from None
    if result.returncode == SSH_FAILURE:
        raise FixedHostError(
            f"SSH to the machine failed (exit status {SSH_FAILURE}): check the SSH access of the machine's user and that its host key is the approved one"
        )
    if result.returncode != 0:
        raise FixedHostError("the machine's probe stopped with a failure before it read the machine in full: nothing was started")
    fields = {key: value for key, _, value in (line.partition("=") for line in result.stdout.splitlines())}
    return Probe(fields)


def docker_problems(state: str | None, marked: bool) -> list[str]:
    """The fixed texts that refuse the machine's Docker. Only a Docker that was read in full passes: absent or empty on every machine, and containers of
    this deploy's project only on a machine with its marker."""
    if state in ("absent", "none"):
        return []
    if state == "ours":
        return [] if marked else [DOCKER_TEXTS["ours_without_marker"]]
    if state in ("foreign", "stopped"):
        return [DOCKER_TEXTS[state]]
    return [DOCKER_TEXTS["unreadable"]]


def show_findings(texts: Sequence[str]) -> None:
    """Show each finding as its own row, before the row of the refusal that follows."""
    for text in texts:
        show_advice(text)


def require_machine(probe: Probe, user: str) -> str:
    """Refuse a machine that is not the supported target or that this deploy must not change. Return ``marked`` or ``clean``.

    The system test is the host playbook's, so a wrong machine stops before any playbook. AWS state is refused on every machine. So is a Docker that was not
    read in full as root, or that holds a container of another Compose project, because the Docker role restarts the daemon. Containers of this deploy's
    project pass only on a machine with its marker: the first deploy claims a machine with no container. On a machine without this deploy's marker, the deploy
    may change only what it makes: any k3s, Airbyte object or forwarder there is refused by name."""
    if probe.fields.get("user") != user:
        raise FixedHostError("SSH to the machine logs in as another user than the one given")
    if probe.fields.get("arch") != "x86_64":
        raise FixedHostError("the machine is not x86-64: the platform supports x86-64 only")
    if probe.fields.get("os") != "ubuntu-24.04":
        raise FixedHostError("the machine is not Ubuntu 24.04: the platform supports Ubuntu 24.04 only")
    if probe.fields.get("sudo") != "ok":
        raise FixedHostError("the machine's login user has no passwordless sudo: the owner's one-time step is in the README, Deploy to a machine without AWS")
    probe.number("memory_kib")
    probe.number("disk_kib")
    _ = (probe.machine_id, probe.group)
    problems = probe.found(AWS_TEXTS)
    if problems:
        show_findings(problems)
        raise FixedHostError("the machine holds AWS state that this deploy never makes or uses and removes nothing of: the lines above name each thing")
    marker = probe.fields.get("marker")
    problems = docker_problems(probe.fields.get("docker"), marker == "ours")
    if problems:
        show_findings(problems)
        raise FixedHostError("the machine's Docker is not the deploy's own to restart and the deploy changes nothing on the machine: the line above says why")
    if marker == "ours":
        return "marked"
    if marker == "other":
        raise FixedHostError("the machine holds an ownership marker file with other content than this deploy's: the deploy changes nothing on it")
    problems = probe.found(FOREIGN_TEXTS)
    if problems:
        show_findings(problems)
        raise FixedHostError(
            "the machine holds what this deploy did not make and has no ownership marker: the lines above name each thing; "
            "the deploy changes nothing on it; the owner removes these, or uses a clean machine"
        )
    if marker != "absent":
        raise FixedHostError("the machine's ownership marker is not readable: nothing was started")
    return "clean"


class ExistingMachine:
    """The slice 2 adapter for a machine that already exists: the module-test VM now, the home server later.

    The owner gives the address (the machine's Tailscale name), the login user and, for a deploy, the SSH host key fingerprint. ``create`` does nothing,
    ``start`` and ``stop`` refuse, and ``state`` reads the machine over SSH with the approved host key pinned."""

    def __init__(self, address: str = "", user: str = "", host_key_fingerprint: str = "") -> None:
        self.address = address
        self.user = user
        self.host_key_fingerprint = host_key_fingerprint
        self.pins: list[Path] = []

    def create(self) -> None:
        """The machine exists: nothing to create."""
        return None

    def start(self) -> None:
        raise FixedHostError("this deploy does not start or stop the machine: the owner starts and stops this machine")

    def stop(self) -> None:
        raise FixedHostError("this deploy does not start or stop the machine: the owner starts and stops this machine")

    def peer(self) -> Peer:
        return select_vm_peer(host.tailscale_status(host.SSH_ATTEMPT_SECONDS, no_cloud_environment(os.environ)), self.address)

    def release(self) -> None:
        """Remove the pins that this object made, and only those. The caller ends every invocation with it, whatever happened."""
        while self.pins:
            self.pins.pop().unlink(missing_ok=True)

    def state(self) -> tuple[Peer, MachineState, Probe, Connection]:
        peer = self.peer()
        connection = pin_host_key(peer.address, self.host_key_fingerprint, self.user)
        self.pins.append(connection.pinned_known_hosts)
        probe = probe_machine(peer.address, connection)
        ownership = require_machine(probe, self.user)
        state = MachineState(peer.address, self.host_key_fingerprint, probe.machine_id, probe.memory_mib, probe.disk_gib, ownership)
        return peer, state, probe, connection


def vm_heavy_inputs() -> dict[str, int]:
    """The three limits figures of this checkout's limits file, as Terraform gets them for the EC2 host: a machine starts every always-on service too."""
    return heavy_inputs_document(load_limits(LIMITS_FILE))


def heavy_memory_mib(memory_mib: int, inputs: Mapping[str, int]) -> int:
    """The heavy-job figure for a machine: its real memory less the host reserve, the always-on limits that it starts and one Spark job's limit, as
    ``infra/heavy_memory.tf`` works it out for an instance type. A machine with nothing left for a heavy job is refused as Terraform refuses one."""
    figure = memory_mib - inputs["host_reserve_mib"] - inputs["always_on_limits_mib"] - inputs["spark_limit_mib"]
    if figure <= 0:
        raise FixedHostError(
            "the machine's memory, less the reserve, the always-on limits and one Spark job's limit, leaves no memory for a heavy job: "
            "give the machine more memory or lower the limits in compose/limits.yml"
        )
    return figure


def vm_variables(configuration: Mapping[str, str], commit: str, heavy_memory: int, user: str, group: str) -> dict[str, Any]:
    """The extra variables of every playbook run on the machine: the host's deployment variables, the workload access, the heavy figure, the target, the
    Docker role's inventory command and the owner of the unlock key's and the runner checkout's files, which is the machine's own login user and group."""
    deployment = host.deploy_variables(dict(configuration), commit)
    owners = {"unlock_key_owner": user, "unlock_key_group": group, "runner_checkout_owner": user, "runner_checkout_group": group}
    machine = {"compose_stack_heavy_memory_mib": heavy_memory, "deploy_target": DEPLOY_TARGET, "deploy_docker_inventory_command": docker_inventory_command()}
    return host.workload_variables({}, configuration["AWS_REGION"]) | deployment | owners | machine


def vm_configuration(path: Path = ENV_FILE) -> dict[str, str]:
    """The project configuration of ``.env``. Its AWS profile name is read and never used."""
    return load_configuration(path)


def claim_machine(address: str, connection: Connection) -> None:
    """Write the ownership marker on a clean machine, before any playbook changes it. An answer other than success stops the deploy."""
    try:
        result = run_command(
            "ssh",
            [*host.ssh_arguments(VM_RUN_ID, connection), f"{connection.user}@{address}", "sudo", "-n", "tee", MARKER_PATH],
            input_text=f"{MARKER_CONTENT}\n",
            env=no_cloud_environment(os.environ),
            timeout=PROBE_SECONDS,
        )
    except TimeoutExpired:
        raise FixedHostError(f"the machine did not take the ownership marker within {PROBE_SECONDS} seconds") from None
    if result.returncode != 0:
        raise FixedHostError("the machine did not take the ownership marker: nothing was changed")


def check_machine(machine: ExistingMachine) -> tuple[Peer, Probe, MachineState, Connection]:
    peer, state, probe, connection = machine.state()
    sys.stdout.write(f"the machine {machine.address} answers over SSH as {machine.user} with the approved host key {state.host_key}\n")
    sys.stdout.write(f"machine {state.machine_id}\n")
    sys.stdout.write(f"memory {state.memory_mib} MiB\ndisk {state.disk_gib} GiB\n")
    sys.stdout.write(
        "ownership: this deploy's marker is on the machine\n"
        if state.ownership == "marked"
        else "ownership: clean machine, the first deploy writes this deploy's marker\n"
    )
    return peer, probe, state, connection


def show_unapproved_key(machine: ExistingMachine) -> int:
    """Without the owner's fingerprint: print the key that the machine presents now, trust it for nothing and make no login."""
    peer = machine.peer()
    _, found = scan_host_key(peer.address)
    sys.stdout.write(f"the machine {machine.address} presents the SSH host key {found}\n")
    sys.stdout.write(
        "it is not approved: compare it with the key on the machine (ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub), "
        "then run again with --host-key-fingerprint\n"
    )
    return 0


def vm_up(machine: ExistingMachine) -> int:
    configuration = vm_configuration()
    peer, probe, state, connection = check_machine(machine)
    address = peer.address
    commit = host.platform_commit(no_cloud_environment(os.environ))
    variables = vm_variables(configuration, commit, heavy_memory_mib(probe.memory_mib, vm_heavy_inputs()), machine.user, probe.group)
    if state.ownership == "clean":
        claim_machine(address, connection)
    for slice_name, notice in SLICE_SKIPS.items():
        sys.stdout.write(f"skipped until slice {slice_name}: {notice}\n")
    host.run_ansible(VM_RUN_ID, address, variables, connection=connection)
    host.place_external_secrets(VM_RUN_ID, address, configuration, connection)
    host.run_ansible(VM_RUN_ID, address, variables, "stack.yml", connection)
    placement = host.place_aistor_licence(VM_RUN_ID, address, connection)
    repairs = {"aistor_repair_once": False, "aistor_workload_repair_once": False}
    storage_variables = variables | {"aistor_licence_placement": host.licence_fact(placement)} | repairs
    host.run_ansible(VM_RUN_ID, address, storage_variables, "storage.yml", connection)
    host.report_aistor_state(VM_RUN_ID, address, placement, connection)
    host.run_ansible(VM_RUN_ID, address, variables, "connection.yml", connection)
    sys.stdout.write(f"the machine {machine.address} is deployed\n")
    return 0


@operator_command
def main() -> int:
    """Run one command of the existing-machine adapter and return a non-zero code on a refusal, an expired deadline or a failure."""
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=["up", "check", "start", "stop"])
    parser.add_argument("--address", default="", help="the machine's Tailscale name")
    parser.add_argument("--user", default="", help="the machine's login user")
    parser.add_argument(
        "--host-key-fingerprint",
        default="",
        help="the machine's SSH host key fingerprint, SHA256:<43 characters>; up needs it, check prints the machine's key without it",
    )
    arguments = parser.parse_args()
    machine = ExistingMachine(arguments.address, arguments.user, arguments.host_key_fingerprint)
    try:
        refuse_credentials(os.environ)
        if arguments.command == "start":
            machine.start()
        if arguments.command == "stop":
            machine.stop()
        if ADDRESS_FORM.fullmatch(arguments.address) is None or USER_FORM.fullmatch(arguments.user) is None:
            raise FixedHostError("--address (the machine's Tailscale name) and --user (its login user) are needed, each in a usual form: nothing was started")
        if arguments.host_key_fingerprint and FINGERPRINT_FORM.fullmatch(arguments.host_key_fingerprint) is None:
            raise FixedHostError("--host-key-fingerprint is not in the form SHA256:<43 characters>: nothing was started")
        if not arguments.host_key_fingerprint:
            if arguments.command == "up":
                raise FixedHostError("up needs --host-key-fingerprint, the machine's SSH host key that the owner read on the machine; run check to see it")
            return show_unapproved_key(machine)
        if arguments.command == "up":
            return vm_up(machine)
        check_machine(machine)
        return 0
    except (ConfigurationError, HostError, LimitsError, WarehouseError, aistor_licence.LicenceError) as error:
        return show_error(error)
    finally:
        machine.release()


if __name__ == "__main__":
    sys.exit(main())
