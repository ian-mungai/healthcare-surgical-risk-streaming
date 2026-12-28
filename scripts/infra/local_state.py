"""The project's rules for Terraform's local state file: its folder, the seal that refuses a stale or missing file, the lock and the backups.

Terraform keeps the state of an environment in one file, ``terraform.tfstate``, in a private folder outside the repository
(``~/.local/state/healthcare-surgical-risk-streaming/terraform/<ENVIRONMENT>/``). Every worktree of the project and every run reads that one folder, so a
run's own folder never holds the state of the host that outlives the run.

The folder holds four things:

* ``terraform.tfstate``, written by Terraform alone.
* ``terraform.seal``, written by this module after every apply and by ``adopt``: the SHA-256, serial, lineage and resource count of the state that was
  last accepted. A run refuses before Terraform starts when the file is missing while a seal exists, when its lineage differs, when its serial is older
  than the sealed one (a stale restore), when its bytes changed with the same serial (a hand edit) or when it is newer than the sealed one (a run
  stopped between Terraform's write and the seal; the owner checks it and seals it again with ``adopt``). A folder with no state and no seal is refused too,
  so a lost file never looks like a new environment that would create a second host: only ``--new-state`` accepts it, and only when nothing exists yet.
* ``terraform.lock``, held with ``flock`` for the whole of one command. A second command waits until its deadline and then fails naming the holder.
  The operating system frees the lock when its holder dies, so a stale lock needs no takeover rule.
* ``backups/``, one private copy of each state that an apply left, the newest thirty kept.

No message of this module holds a value of the state file.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import secrets
import stat
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any

from scripts.held_output import show_error
from scripts.infra.strict_reply import decode_json, exists, is_file, is_folder, mode_at
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.folder import list_folder
from scripts.ingestion.notice import FixedTextError
from scripts.ingestion.output_file import replace_owned_file, write_new_file
from scripts.operator_output import operator_command
from scripts.project_config import ConfigurationError, load_configuration

STATE_NAME = "terraform.tfstate"
SEAL_NAME = "terraform.seal"
LOCK_NAME = "terraform.lock"
BACKUP_FOLDER = "backups"
RECOVERY_FOLDER = "recovery"
ERRORED_NAME = "errored.tfstate"
NEW_STATE_MARKER = "new_state.approved"
BACKUPS_KEPT = 30
STATE_ROOT_PARTS = (".local", "state", "healthcare-surgical-risk-streaming", "terraform")
ENVIRONMENT_NAME = re.compile(r"[a-z0-9][a-z0-9_-]*")
LOCK_POLL_SECONDS = 0.05
LOCK_DEADLINE_SECONDS = 60.0


def not_strict() -> Exception:
    """The refusal of a record that is not strict UTF-8 JSON of an object. Each reader here catches it and gives its own fixed text."""
    return ValueError("not strict UTF-8 JSON of an object")


class LocalStateError(FixedTextError):
    """A rule of the local state file refused the command. The text is fixed advice: constants, the lock holder's name and its process ID, no state value."""


@dataclass(frozen=True)
class StateIdentity:
    """What the seal records about a state file."""

    sha256: str
    serial: int
    lineage: str
    resources: int


def state_folder(environment: str, home: Path | None = None) -> Path:
    """The folder of one environment's state: under the home folder of the user, outside every repository and worktree."""
    if not ENVIRONMENT_NAME.fullmatch(environment):
        raise LocalStateError("the environment name must be lower-case letters, digits, dashes and underscores, and start with a letter or a digit")
    return Path(home if home is not None else Path.home()).joinpath(*STATE_ROOT_PARTS, environment)


def ensure_folder(folder: Path) -> None:
    """Make the state folder private and owned by this user. A link, a file or a folder of another user is refused. A second call changes nothing."""
    if stat.S_ISLNK(mode_at(folder, follow=False) or 0):
        raise LocalStateError("the state folder is a link; replace it with a real folder")
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    found = folder.lstat()
    if not stat.S_ISDIR(found.st_mode) or found.st_uid != os.getuid():
        raise LocalStateError("the state folder is not a folder of this user")
    if stat.S_IMODE(found.st_mode) != 0o700:
        folder.chmod(0o700)


def identity(path: Path) -> StateIdentity:
    """The numbers of a state file. A file that is not a Terraform state document is refused without its text."""
    try:
        content = path.read_bytes()
    except FileNotFoundError:
        raise LocalStateError("the state file is missing") from None
    try:
        document: Any = decode_json(content, not_strict, dict)
        serial, lineage, resources = document["serial"], document["lineage"], document["resources"]
        valid = isinstance(serial, int) and not isinstance(serial, bool) and isinstance(lineage, str) and isinstance(resources, list)
    except ValueError, KeyError, TypeError:
        valid = False
    if not valid:
        raise LocalStateError("the state file is not a Terraform state document with a serial, a lineage and resources")
    count = sum(len(item["instances"]) if isinstance(item, dict) and isinstance(item.get("instances"), list) else 1 for item in resources)
    return StateIdentity(hashlib.sha256(content).hexdigest(), serial, lineage, count)


def managed_identities(path: Path) -> list[tuple[str, str]]:
    """The address and the service ID of each managed resource that the state file holds, sorted; the ID is empty where a failed create left none. A state
    file that does not exist holds none. The addresses are written as ``terraform show -json`` writes them, so a reply can be compared with the file."""
    if not exists(path):
        return []
    identity(path)
    found: list[tuple[str, str]] = []
    try:
        for item in decode_json(path.read_bytes(), not_strict, dict)["resources"]:
            if item["mode"] != "managed":
                continue
            address = f"{item['module']}." if item.get("module") else ""
            for instance in item["instances"]:
                key = instance.get("index_key")
                index = "" if key is None else f"[{json.dumps(key, ensure_ascii=False)}]"
                found.append((f"{address}{item['type']}.{item['name']}{index}", str((instance.get("attributes") or {}).get("id") or "")))
    except ValueError, KeyError, TypeError, AttributeError:
        raise LocalStateError("the state file is not a Terraform state document with a serial, a lineage and resources") from None
    return sorted(found)


def read_seal(folder: Path) -> dict[str, Any] | None:
    """The seal record, or None when there is none. A seal that cannot be read is refused: it is never taken for a missing one."""
    try:
        raw = (folder / SEAL_NAME).read_bytes()
    except FileNotFoundError:
        return None
    try:
        record = decode_json(raw, not_strict, dict)
        valid = isinstance(record["serial"], int) and isinstance(record["lineage"], str) and isinstance(record["sha256"], str)
    except ValueError, KeyError, TypeError:
        valid = False
    if not valid:
        raise LocalStateError("the seal file cannot be read; do not edit it, restore the state from the newest backup and seal it again with adopt")
    return dict(record)


def comparison_problem(found: StateIdentity, sealed: dict[str, Any]) -> str | None:
    """Why a state file is not the sealed one, or None when its bytes are the sealed bytes."""
    if found.sha256 == sealed["sha256"]:
        return None
    if found.lineage != sealed["lineage"]:
        return "the state file has another lineage than the sealed state: it is the state of another environment or another history"
    if found.serial < sealed["serial"]:
        return "the state file is older than the sealed state: a stale copy was restored; restore the newest backup instead"
    if found.serial == sealed["serial"]:
        return "the state file changed with the same serial as the sealed state: it was edited by hand"
    return (
        "the state file is newer than the sealed state: a command stopped between Terraform's write and the seal; "
        "check it with terraform state list and seal it with make state-adopt"
    )


ERRORED_ADVICE = (
    "Terraform could not save its state and left newer state in the recovery folder of the state folder: review it with terraform state list on a copy, "
    "copy it over terraform.tfstate, run make state-adopt RESOURCES=<the count that terraform state list printed>, then move the file out of the recovery "
    "folder to a place of your own; no command deletes it"
)


def keep_errored(source: Path, folder: Path, now: datetime | None = None) -> Path | None:
    """Move the ``errored.tfstate`` that Terraform leaves in its working folder ``source`` when it cannot save its state into the recovery folder of the
    state folder ``folder`` (mode 0600, a name of its own, never replacing another). None when there is no such file."""
    errored = source / ERRORED_NAME
    if not is_file(errored):
        return None
    content = errored.read_bytes()
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    target = folder / RECOVERY_FOLDER
    target.mkdir(mode=0o700, exist_ok=True)
    target.chmod(0o700)
    stamp = (now or datetime.now(UTC)).astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    kept = target / f"errored.{stamp}.{secrets.token_hex(3)}.tfstate"
    write_new_file(kept, content, mode=0o600)
    errored.unlink()
    return kept


def errored_problem(folder: Path) -> str | None:
    """The refusal while the recovery folder holds an errored state file: it is newer than the sealed state and nothing may run beside it."""
    recovery = folder / RECOVERY_FOLDER
    return ERRORED_ADVICE if is_folder(recovery) and list_folder(recovery, "errored.*") else None


def prior_use(folder: Path) -> bool:
    """Whether the state folder was used before: it holds a state file, a seal, a backup or a recovery file. Such a folder is never a new environment."""
    held = [folder / STATE_NAME, folder / SEAL_NAME]
    inside = [folder / BACKUP_FOLDER, folder / RECOVERY_FOLDER]
    return any(exists(item) for item in held) or any(is_folder(item) and list_folder(item) for item in inside)


def approve_new_state(folder: Path) -> None:
    """Approve one first use of this state folder, for ``host up --new-state``: a marker that the first sealed state consumes. A folder that was used before is
    refused, so a lost state file never becomes a new environment."""
    ensure_folder(folder)
    if prior_use(folder):
        raise LocalStateError("a state file, a seal, a backup or a recovery file already exists, so this is not a new environment")
    marker = folder / NEW_STATE_MARKER
    if not exists(marker):
        write_new_file(marker, "approved\n", mode=0o600)


def install(source: Path, folder: Path, expected_resources: int) -> None:
    """Put a migrated state file into an empty state folder, seal it and keep one backup. The copy never replaces a file, so a destination that holds any state,
    seal, backup, recovery file or approval is refused whatever its serial, and a newer destination state is never overwritten."""
    found = identity(source)
    if found.resources != expected_resources:
        raise LocalStateError("the state file does not hold the number of resources that --resources gives; nothing was installed")
    ensure_folder(folder)
    if prior_use(folder) or exists(folder / NEW_STATE_MARKER):
        raise LocalStateError("the state folder is not empty: a state file, a seal, a backup, a recovery file or an approval is there, so nothing was copied")
    write_new_file(folder / STATE_NAME, source.read_bytes(), mode=0o600)
    adopt(folder, expected_resources)
    back_up(folder)


def state_problem(folder: Path) -> str | None:
    """Why a command may not use this state folder, or None. Checked before Terraform starts."""
    if (problem := errored_problem(folder)) is not None:
        return problem
    path = folder / STATE_NAME
    sealed = read_seal(folder)
    present = exists(path)
    if not present and sealed is None:
        if prior_use(folder):
            return f"there is no state file and no seal, but the {BACKUP_FOLDER} folder holds backups: restore the newest copy, then run make state-adopt"
        if exists(folder / NEW_STATE_MARKER):
            return None
        return "there is no state file and no seal: run with --new-state only for an environment that was never applied, otherwise restore the state first"
    if not present:
        return f"the state file is missing but a seal exists: restore the newest copy from the {BACKUP_FOLDER} folder beside it, then run make state-adopt"
    if sealed is None:
        return "the state file has no seal: check it with terraform state list, then run make state-adopt"
    return comparison_problem(identity(path), sealed)


def seal(folder: Path) -> None:
    """Record the state file as the accepted one, and make it and Terraform's own copy readable by their owner only (Terraform writes them mode 0644).
    Sealing the same state again changes nothing."""
    found = identity(folder / STATE_NAME)
    for name in (STATE_NAME, f"{STATE_NAME}.backup"):
        if is_file(folder / name):
            (folder / name).chmod(0o600)
    (folder / NEW_STATE_MARKER).unlink(missing_ok=True)
    previous = read_seal(folder)
    if previous is not None and previous["sha256"] == found.sha256:
        return
    record = {
        "sha256": found.sha256,
        "serial": found.serial,
        "lineage": found.lineage,
        "resources": found.resources,
        "sealed_at": datetime.now(UTC).isoformat(),
    }
    replace_owned_file(folder / SEAL_NAME, json.dumps(record, indent=2) + "\n", state_root=folder, mode=0o600)


def adopt(folder: Path, expected_resources: int) -> None:
    """Seal a migrated or checked state file when its resource count is the one the owner read from ``terraform state list``.

    A seal that exists stays binding: another lineage, an older serial and a same-serial edit are refused, so a stale restore cannot be adopted.
    """
    found = identity(folder / STATE_NAME)
    sealed = read_seal(folder)
    if sealed is not None:
        problem = comparison_problem(found, sealed)
        if problem is not None and not problem.startswith("the state file is newer"):
            raise LocalStateError(problem)
    if found.resources != expected_resources:
        raise LocalStateError("the state file does not hold the number of resources that --resources gives; nothing was sealed")
    seal(folder)


HELD_LOCKS: dict[Path, int] = {}


def held_descriptors(folder: Path) -> tuple[int, ...]:
    """The descriptor of the lock that this process holds on ``folder``, for a child that must keep the lock after this process is gone. The child's copy of
    the descriptor shares the one open lock, so the system frees the lock only when this process and every such child have closed it."""
    return (HELD_LOCKS[folder],) if folder in HELD_LOCKS else ()


class StateLock:
    """The exclusive lock of one command on one state folder, with a deadline. It fails naming the holder when the deadline passes.

    Leaving the lock closes the descriptor and never unlocks it by hand, so a child process that inherited the descriptor (a Terraform that is still writing
    the state after the command was killed) keeps the lock until it exits."""

    def __init__(self, folder: Path, *, deadline_seconds: float = LOCK_DEADLINE_SECONDS, holder: str) -> None:
        if not deadline_seconds > 0:
            raise LocalStateError("the lock deadline must be a positive number of seconds")
        self.folder = folder
        self.deadline = deadline_seconds
        self.holder = holder
        self.descriptor = -1

    def __enter__(self) -> StateLock:
        descriptor = os.open(self.folder / LOCK_NAME, os.O_RDWR | os.O_CREAT, 0o600)
        end = time.monotonic() + self.deadline
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                remaining = end - time.monotonic()
                if remaining > 0:
                    time.sleep(min(LOCK_POLL_SECONDS, remaining))
                if remaining <= 0 or time.monotonic() >= end:
                    note = held_by(descriptor)
                    os.close(descriptor)
                    raise LocalStateError(f"the state lock is held and was not free within {self.deadline:g} seconds; {note}") from None
        os.fchmod(descriptor, 0o600)
        os.ftruncate(descriptor, 0)
        os.pwrite(descriptor, json.dumps({"holder": self.holder, "pid": os.getpid(), "since": datetime.now(UTC).isoformat()}).encode(), 0)
        self.descriptor = descriptor
        HELD_LOCKS[self.folder] = descriptor
        return self

    def __exit__(self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None) -> None:
        HELD_LOCKS.pop(self.folder, None)
        # After an error a child may still hold the inherited lock, so its holder stays named for the next command.
        if kind is None:
            os.ftruncate(self.descriptor, 0)
        os.close(self.descriptor)
        self.descriptor = -1


def held_by(descriptor: int) -> str:
    """The sentence that names the holder of a lock, from the record it keeps in the lock file."""
    try:
        record = decode_json(os.pread(descriptor, 4096, 0), not_strict, dict)
        return f"held by {record['holder']} (process {record['pid']} since {record['since']})"
    except ValueError, KeyError, TypeError:
        return "its holder has not written its name yet"


BACKUP_NAME = re.compile(rf"{re.escape(STATE_NAME)}\.[0-9]{{6,}}\.[0-9]{{8}}T[0-9]{{6}}Z")


def backups_in(target: Path) -> list[Path]:
    """The backups of the folder: only files in the backup name form, so another file there is never read, ordered or removed."""
    return [item for item in list_folder(target) if BACKUP_NAME.fullmatch(item.name)]


def backup_order(path: Path) -> tuple[int, str]:
    """The order of a backup: by the number of its serial, because a serial of seven digits sorts before one of six as text."""
    return int(path.name.split(".")[2]), path.name


def back_up(folder: Path, now: datetime | None = None) -> Path:
    """Keep a private copy of the state file named by its serial and the time, once for each state, and prune to the newest thirty."""
    path = folder / STATE_NAME
    found = identity(path)
    target = folder / BACKUP_FOLDER
    target.mkdir(mode=0o700, exist_ok=True)
    target.chmod(0o700)
    content = path.read_bytes()
    prefix = f"{STATE_NAME}.{found.serial:06d}."
    for existing in backups_in(target):
        if existing.name.startswith(prefix) and hashlib.sha256(existing.read_bytes()).hexdigest() == found.sha256:
            return existing
    stamp = (now or datetime.now(UTC)).astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    copy = target / f"{prefix}{stamp}"
    write_new_file(copy, content, mode=0o600)
    for old in sorted(backups_in(target), key=backup_order)[:-BACKUPS_KEPT]:
        old.unlink()
    return copy


def command(arguments: list[str], folder: Path) -> int:
    """Run ``adopt`` or ``status`` on one state folder. Return 0 when the state file is the accepted one, else 1 with the cause on standard error."""
    parser = QuietParser(description="Seal a migrated or checked Terraform state file, or report what the seal says.")
    parser.add_argument("action", choices=["adopt", "status", "install"])
    parser.add_argument("--resources", type=int, help="adopt, install: the number of lines that terraform state list printed for this state")
    parser.add_argument("--from", dest="source", type=Path, help="install: the migrated state file to copy into the empty state folder")
    options = parser.parse_args(arguments)
    try:
        if options.action == "status":
            if not is_folder(folder):
                problem = state_problem(folder)
                if problem is None:
                    problem = "the state folder does not exist"
                raise LocalStateError(problem)
            with StateLock(folder, deadline_seconds=LOCK_DEADLINE_SECONDS, holder="status"):
                problem = state_problem(folder)
                sealed = read_seal(folder)
            if problem:
                raise LocalStateError(problem)
            if sealed is None:
                raise LocalStateError("the first use of the state folder is approved and nothing is applied yet: there is no state file")
            sys.stdout.write(f"the state file is the sealed one: serial {sealed['serial']}, {sealed['resources']} resources\n")
            return 0
        if options.resources is None:
            raise LocalStateError("adopt and install need --resources, the number of lines that terraform state list printed")
        if options.action == "install":
            if options.source is None:
                raise LocalStateError("install needs --from, the migrated state file")
            ensure_folder(folder)
            with StateLock(folder, deadline_seconds=LOCK_DEADLINE_SECONDS, holder="install"):
                install(options.source, folder, options.resources)
            sealed = read_seal(folder) or {}
            sys.stdout.write(f"installed: serial {sealed['serial']}, {sealed['resources']} resources; sealed, one backup is kept\n")
            return 0
        ensure_folder(folder)
        with StateLock(folder, deadline_seconds=LOCK_DEADLINE_SECONDS, holder="adopt"):
            adopt(folder, options.resources)
            back_up(folder)
        sealed = read_seal(folder) or {}
        sys.stdout.write(f"sealed: serial {sealed['serial']}, {sealed['resources']} resources; one backup is kept\n")
        return 0
    except LocalStateError as error:
        return show_error(error)


@operator_command
def main() -> int:
    """Run the command on the environment of ``.env``. A missing or invalid setting stops it with the setting's own message."""
    try:
        environment = load_configuration()["ENVIRONMENT"]
        return command(sys.argv[1:], state_folder(environment))
    except (ConfigurationError, LocalStateError) as error:
        return show_error(error)


if __name__ == "__main__":
    sys.exit(main())
