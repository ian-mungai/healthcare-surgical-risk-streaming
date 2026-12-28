"""Join a machine that is reached by address to the Tailscale network with a tagged auth key from the external secrets source.

An EC2 host joins at its first boot with its AWS role (``infra/modules/host``). A machine with no AWS identity (the home server, the VM) cannot, and
host.yml cannot run on it before it has a Tailscale address (its pod guard reads one). So the launcher joins it first: it reads the machine's Tailscale
status over SSH and acts on one of four states. A machine already joined with the host's tag and name needs nothing, and the source is not touched. A machine
joined without the tag, or under another name, is refused with the owner's fix, and is never re-joined. A machine that is not joined gets the key: it is read
from the source that ``.env`` names (``EXTERNAL_SECRETS_SOURCE``, the same sources as the OpenBao intake), checked against its named form, and sent on standard
input of one SSH session to ``scripts/infra/tailscale_join.sh``, which writes it to a mode 0400 file in memory-backed ``/run`` for ``tailscale up`` and removes
it at its end. The key is read from the source and written only after the first line of that session is the exact ready line, and one deadline from that
line covers reading the key and writing it. What the ready line does and does not prove: a login startup file that only reads standard input finds it empty,
and one that prints anything else first makes the line differ, so nothing is read or sent; but nothing proves that the line came from the privileged join
script, so a startup file or another program of the login user that prints exactly the ready line first and then reads standard input would get the key
(an open owner decision, stated in the README's limits). Every reply of the machine is read from its bytes, decoded once as strict UTF-8, and compared as
the bytes it is (a carriage return or a space is not the word), and every refusal is a fixed message that names no value.

The machine kind is the switch: ``existing`` runs this join and ``ec2`` refuses it, because an EC2 host joins through its role. The declaration of the key is in
``compose/external_secrets.txt`` with the sink word ``file``.
"""

from __future__ import annotations

import re
import shlex
from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.infra import external_intake
from scripts.infra.host import HOST_TAG, HOST_USER, ssh_arguments
from scripts.ingestion.closed import strict_json
from scripts.process import Deadline, TimeoutExpired, run_after_ready, run_bytes
from scripts.project_config import ROOT

SCRIPT = ROOT / "scripts" / "infra" / "tailscale_join.sh"
CLIENT_VERSION = "1.104.7"
RUN_FOLDER = "/run"
AUTH_KEY_NAME = "tailscale_auth_key"
AUTH_KEY_CHECK = "tailscale_auth_key"
STATUS_SECONDS = 30
JOIN_SECONDS = 240
# The closed list of states that `tailscale status --json` names in BackendState. A state outside it is refused and never printed.
NOT_JOINED_STATES = ("NoClient", "NeedsLogin")
LEFT_ALONE_STATES = ("Stopped", "Starting", "NeedsMachineAuth", "NoState")
KNOWN_STATES = ("Running", *NOT_JOINED_STATES, *LEFT_ALONE_STATES)
VERSION_FORM = re.compile(r"[0-9]+[.][0-9]+[.][0-9]+")
KEY_FOLDER = f"{RUN_FOLDER}/tailscale_join"
CLEAN_PATH = "/usr/sbin:/usr/bin:/sbin:/bin"
# sudo as root (never the policy's default user), then a clean shell: env -i keeps only PATH and LC_ALL, so no BASH_ENV, exported function or shell option of
# the login reaches the script.
PRIVILEGED_PREFIX = ("sudo", "-n", "-u", "root", "/usr/bin/env", "-i", f"PATH={CLEAN_PATH}", "LC_ALL=C", "/bin/bash", "--noprofile", "--norc", "-c")
SCRIPT_NAME = "tailscale_join"
# The line that the join mode prints once it runs as root in a clean shell, and before it reads the key.
JOIN_READY = "ready_for_key\n"
OWNER_FIX = (
    "Fix it in the Tailscale admin console: open the machine's menu, choose Edit ACL tags, add {tag} and save, then on the machine run: "
    "sudo tailscale set --hostname={host_name}"
)
MESSAGES = {
    "ec2": "this machine kind joins Tailscale at its first boot through its AWS role: the Tailscale auth key is for machines of kind existing only",
    "no_declaration": (
        "the list of external secrets declares no Tailscale auth key (the name tailscale_auth_key with the check tailscale_auth_key) for this machine kind"
    ),
    "no_root": (
        "the machine did not run the join command as root without a password over SSH, in its {mode} mode ({detail}), so nothing was read or sent: allow "
        "the login user to run it as root with sudo without a password, then run the command again"
    ),
    "ssh_failed": "the Tailscale status of the machine could not be read over SSH",
    "ssh_timeout": "the Tailscale status of the machine was not read within {seconds} seconds",
    "status_unreadable": "the machine's Tailscale status is not a JSON object that this program reads",
    "unknown_state": (
        "the machine's Tailscale status names a state that this program does not know, so nothing was sent: read the status on the machine by hand"
    ),
    "unknown_state_after_send": (
        "the key was sent, and then the machine's Tailscale status named a state that this program does not know, so the join is not confirmed: read the "
        "status on the machine by hand"
    ),
    "untagged": "the machine is on the Tailscale network without the tag {tag}, so it is not joined again. " + OWNER_FIX,
    "other_name": "the machine is on the Tailscale network with the tag {tag} but not under the name {host_name}, so it is not joined again. "
    "On the machine run: sudo tailscale set --hostname={host_name}",
    "other_state": "the machine's Tailscale state is {state}, which this program does not change: bring it to a joined or a logged-out state by hand",
    "wrong_version": (
        "the machine has a Tailscale client that is not the pinned version {version}, so nothing was read or sent: install that version or remove the client, "
        "then run the command again"
    ),
    "version_unreadable": "the version of the machine's Tailscale client could not be read, so nothing was read or sent",
    "bad_form": "the Tailscale auth key from the source is not in the form of its check, so nothing was sent",
    "send_failed": "the Tailscale auth key could not be sent to the machine",
    "send_timeout": "joining the machine to Tailscale did not finish within {seconds} seconds",
    "key_timeout": (
        "the join was ready, but the Tailscale auth key was not read from the source and sent within {seconds} seconds of that, so nothing was sent and "
        "the session was ended: run the command again and answer the prompt in time"
    ),
    "reply_not_utf8": "a reply of the machine is not UTF-8 text, so this program did not read it and stopped: read the machine's Tailscale status by hand",
    "script_unknown": "the join script on the machine answered with something that this program does not know",
    "script_bad_arguments": "the join script on the machine refused its arguments",
    "script_not_root": "the join script on the machine did not run as root (its effective user ID is not 0), so it read nothing and answered nothing",
    "script_unsafe_shell": "the join script on the machine did not start in a clean shell (a startup file, function or trap was present), so it read nothing",
    "script_run_folder": (
        "the join script on the machine found that {folder} is a link, or not a root-owned folder that only root can write, so it used nothing in it"
    ),
    "script_client_lookup": (
        "the join script on the machine could not prove whether a Tailscale client is installed (a PATH folder that cannot be searched, a relative one, "
        "or one that holds something named tailscale that is not a program it can run), so it installed nothing and joined nothing"
    ),
    "script_stopped": (
        "the join script on the machine was told to stop while tailscale up ran, so the join is not reported: read the machine's Tailscale status by hand"
    ),
    "script_bad_form": "the join script on the machine refused the Tailscale auth key: it is not in the form of an auth key",
    "script_cannot_write": "the join script on the machine could not write the key file under {folder}",
    "script_cannot_remove": (
        "the join script on the machine could not remove the key file or its folder, so the key may still be on the machine: remove {folder}/tailscale_join as "
        "root, then run the command again"
    ),
    "script_foreign_folder": (
        "the join script on the machine found at {folder}/tailscale_join something that is not a key folder of its own (a link, a file, a folder that is not "
        "root-owned with mode 0700, or one that holds another file), so it removed nothing and joined nothing: look at it as root, remove it if it is yours, "
        "then run the command again"
    ),
    "script_client_version": "the join script on the machine found a Tailscale client that is not the pinned version {version}, so it joined nothing",
    "script_install_failed": "the join script on the machine could not install the pinned Tailscale client",
    "script_join_failed": (
        "Tailscale did not accept the auth key on the machine: check in the admin console that the key is not expired or used up, is tagged {tag} "
        "and is pre-approved"
    ),
    "unconfirmed": "the join script answered joined but the machine's Tailscale status does not show it joined with the tag {tag} and the name {host_name}",
    "joined": "the machine joined the Tailscale network as {host_name} with the tag {tag}",
    "key_left": (
        "the folder {folder} is on the machine, or could not be checked, so the machine is not reported as joined: look at it as root, remove it if a killed "
        "earlier run left a key in it, then run the command again"
    ),
    "already": "the machine is already on the Tailscale network as {host_name} with the tag {tag}: nothing was read or changed",
}
SCRIPT_REFUSALS = {
    "bad_arguments",
    "not_root",
    "unsafe_shell",
    "run_folder",
    "client_lookup",
    "stopped",
    "bad_form",
    "cannot_write",
    "cannot_remove",
    "foreign_folder",
    "client_version",
    "install_failed",
    "join_failed",
}
# Refusals that the join mode can say before its ready line: the key was not read. After the ready line every refusal word keeps its message.
BEFORE_READY = {"bad_arguments", "not_root", "unsafe_shell", "run_folder", "client_lookup"}
# A command on the machine and its reply: the exit status and the output as the bytes on the wire (RawAsk), or as text after its one strict decode (Ask).
RawAsk = Callable[[str], tuple[int, bytes]]
Ask = Callable[[str], tuple[int, str]]
# One join session: the privileged command and the function that gives the key, which the session calls only after the ready line.
Send = Callable[[str, Callable[[Deadline], str]], tuple[int, bytes]]


class TailscaleKeyRefusal(RuntimeError):
    """A refusal with a fixed message. It names the machine's host name, a state word from a closed list or an exit status and never a value."""


def refuse(code: str, **names: object) -> TailscaleKeyRefusal:
    return TailscaleKeyRefusal(MESSAGES[code].format(**names))


def join_state(status_text: str, host_name: str, tag: str = HOST_TAG, *, sent: bool = False) -> str:
    """One word for what a ``tailscale status --json`` shows: ``joined``, ``untagged``, ``other_name``, ``not_joined`` or ``other_state:<a known state>``."""
    try:
        status = strict_json(status_text)
    except ValueError:
        raise refuse("status_unreadable") from None
    if not isinstance(status, dict) or not isinstance(status.get("BackendState"), str):
        raise refuse("status_unreadable")
    state = status["BackendState"]
    if state not in KNOWN_STATES:
        raise refuse("unknown_state_after_send" if sent else "unknown_state")
    if state in NOT_JOINED_STATES:
        return "not_joined"
    if state != "Running":
        return f"other_state:{state}"
    own = status.get("Self")
    own = own if isinstance(own, dict) else {}
    tags = own.get("Tags")
    if not isinstance(tags, list) or tag not in tags:
        return "untagged"
    return "joined" if own.get("HostName") == host_name else "other_name"


def ask_checked(ask: Ask, command: str) -> str:
    """The standard output of one command on the machine, which must exit 0 within its time."""
    status, output = ask(command)
    if status == external_intake.TIMED_OUT:
        raise refuse("ssh_timeout", seconds=STATUS_SECONDS)
    if status != 0:
        raise refuse("ssh_failed")
    return output


def privileged(script: str, host_name: str, mode: str = "join") -> str:
    """The one form of every privileged command: the same sudo, clean shell, script text and arguments, and only the mode differs."""
    return shlex.join([*PRIVILEGED_PREFIX, script, SCRIPT_NAME, host_name, HOST_TAG, CLIENT_VERSION, RUN_FOLDER, mode])


def require_root(ask: Ask, script: str, host_name: str) -> None:
    """An early check that gives the owner the sudo advice: refuse unless the exact join command runs noninteractively as root in its probe mode, which
    answers ready and reads nothing. It proves nothing about the join mode, which a policy can still refuse: only the join's own ready line, in the session
    that takes the key, lets the key be read (``join_machine``)."""
    status, output = ask(privileged(script, host_name, "probe"))
    if status == external_intake.TIMED_OUT:
        raise refuse("no_root", mode="probe", detail=f"no answer within {STATUS_SECONDS} seconds")
    if status == 3 and output == "not_root\n":
        raise refuse("script_not_root")
    if status != 0 or output != "ready\n":
        raise refuse("no_root", mode="probe", detail="no ready answer")


def require_no_key_left(ask: Ask, script: str, host_name: str) -> None:
    """Refuse a success unless the listing of the run folder ran and showed no key folder. A listing that cannot run (a parent that denies search or
    reading) is a failure, never absence."""
    status, output = ask(privileged(script, host_name, "folder"))
    if status != 0 or output != "absent\n":
        raise refuse("key_left", folder=KEY_FOLDER)


def require_pinned_client(ask: Ask, script: str, host_name: str) -> None:
    """Refuse a machine whose installed client is not the pinned version. No client at all is fine: the script installs the pinned one.

    The client is found and run by its absolute path in the privileged command, so a client that only root's PATH holds is the one that is checked, and the
    exit status of its version command is kept."""
    status, output = ask(privileged(script, host_name, "version"))
    found = output.removesuffix("\n") if output.endswith("\n") else ""
    if status != 0 or (found != "none" and VERSION_FORM.fullmatch(found) is None):
        raise refuse("version_unreadable")
    if found not in ("none", CLIENT_VERSION):
        raise refuse("wrong_version", version=CLIENT_VERSION)


def select_declaration(declared: list[Any]) -> Any | None:
    """The one declaration of the Tailscale auth key, found by its exact name and its check and never by its place in the list."""
    found = [item for item in declared if item.name == AUTH_KEY_NAME and item.check == AUTH_KEY_CHECK]
    return found[0] if found else None


def utf8_reply(reply: tuple[int, bytes]) -> tuple[int, str]:
    """The reply's text: its bytes, as they came from the wire, decoded once as strict UTF-8."""
    try:
        return reply[0], reply[1].decode("utf-8")
    except UnicodeDecodeError:
        raise refuse("reply_not_utf8") from None


def join_machine(
    raw_ask: RawAsk,
    send_key: Send,
    source: external_intake.TimedSource,
    write: Callable[[str], None],
    host_name: str,
    machine_kind: str,
    declared: list[Any],
    script: str,
) -> str:
    """Bring one machine to a joined state, as far as its state allows. Returns the state it found: ``joined`` or ``not_joined``.

    ``script`` is the join script's text, read once: every privileged command, the probe and the send carry this same text. Every reply of ``raw_ask`` and
    ``send_key`` is read from its bytes, decoded once as strict UTF-8."""
    names = {"host_name": host_name, "tag": HOST_TAG}

    def ask(command: str) -> tuple[int, str]:
        return utf8_reply(raw_ask(command))

    if machine_kind != "existing":
        raise refuse("ec2")
    item = select_declaration(declared)
    if item is None:
        raise refuse("no_declaration")
    require_root(ask, script, host_name)
    status_command = privileged(script, host_name, "status")
    found = join_state(ask_checked(ask, status_command), host_name)
    if found == "joined":
        require_no_key_left(ask, script, host_name)
        write(MESSAGES["already"].format(**names))
        return found
    if found in ("untagged", "other_name"):
        raise refuse(found, **names)
    if found != "not_joined":
        raise refuse("other_state", state=found.split(":", 1)[1])
    require_pinned_client(ask, script, host_name)
    ready: list[bool] = []
    read: list[bool] = []

    def key_after_ready(deadline: Deadline) -> str:
        ready.append(True)
        value = source(item, deadline)
        if not external_intake.helper().form_ok(item.check, value):
            raise refuse("bad_form")
        read.append(True)
        return value

    status, output = utf8_reply(send_key(privileged(script, host_name, "join"), key_after_ready))
    words = {f"{word}\n": word for word in (SCRIPT_REFUSALS if ready else BEFORE_READY)}
    if status == 3 and output in words:
        raise refuse(f"script_{words[output]}", folder=RUN_FOLDER, version=CLIENT_VERSION, **names)
    if not ready:
        detail = f"no ready line within {STATUS_SECONDS} seconds" if status == external_intake.TIMED_OUT else "no ready line"
        raise refuse("no_root", mode="join", detail=detail)
    if not read:
        raise refuse("key_timeout", seconds=JOIN_SECONDS)
    if status == external_intake.TIMED_OUT:
        raise refuse("send_timeout", seconds=JOIN_SECONDS)
    if status != 0:
        raise refuse("send_failed")
    if output != "joined\n":
        raise refuse("script_unknown")
    if join_state(ask_checked(ask, status_command), host_name, sent=True) != "joined":
        raise refuse("unconfirmed", **names)
    require_no_key_left(ask, script, host_name)
    write(MESSAGES["joined"].format(**names))
    return found


def declared_files(machine_kind: str, path: Path = external_intake.LIST_FILE) -> list[Any]:
    """The file-sink secrets that the list declares for one machine kind."""
    try:
        text = path.read_text()
    except OSError, UnicodeDecodeError:
        raise external_intake.IntakeError("the list of external secrets cannot be read") from None
    try:
        return [item for item in external_intake.helper().parse_file_secrets(text) if item.machine_kind == machine_kind]
    except ValueError as error:
        raise external_intake.IntakeError(f"the list of external secrets cannot be used: {error}") from None


def place_tailscale_key(run_id: str, address: str, configuration: dict[str, str], machine_kind: str, user: str = HOST_USER) -> None:
    """Join the machine at ``address`` to Tailscale as ``platform-<ENVIRONMENT>``, with the key from the source that ``.env`` names, when it is not joined.

    The key travels on standard input of one SSH session, after the join command in it said it is ready, and nowhere else."""
    host_name = f"platform-{configuration['ENVIRONMENT']}"
    destination = f"{user}@{address}"

    def ask_status(command: str) -> tuple[int, bytes]:
        try:
            result = run_bytes("ssh", [*ssh_arguments(run_id), destination, command], timeout=STATUS_SECONDS)
        except TimeoutExpired:
            return external_intake.TIMED_OUT, b""
        return result.returncode, result.stdout

    def send_key(remote: str, key_after_ready: Callable[[Deadline], str]) -> tuple[int, bytes]:
        try:
            _, result = run_after_ready(
                "ssh",
                [*ssh_arguments(run_id), destination, remote],
                ready=JOIN_READY.encode(),
                answer=lambda deadline: f"{key_after_ready(deadline)}\n".encode(),
                ready_timeout=STATUS_SECONDS,
                timeout=JOIN_SECONDS,
            )
        except TimeoutExpired:
            return external_intake.TIMED_OUT, b""
        return result.returncode, result.stdout

    source = external_intake.openbao_within() if configuration.get("EXTERNAL_SECRETS_SOURCE") == "openbao" else external_intake.timed_prompt_source()
    script = SCRIPT.read_text()
    join_machine(ask_status, send_key, source, external_intake.write_line, host_name, machine_kind, declared_files(machine_kind), script)
