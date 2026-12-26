"""The secret files of a local run, with the owner and mode that the host's deploy gives the same files.

On the host the deploy (``ansible/roles/compose_stack/library/postgres_accounts.py`` and ``ansible/roles/secret_files/module_utils/secret_files.py``) gives each
PostgreSQL password file to the numeric user of the container that reads it, with mode 0400: the line of the tool in ``compose/openbao_services.txt`` names that
user, and the administrator's file belongs to ``secret_files_root_owner`` of ``ansible/group_vars/all.yml``. A local run that writes the same files as its own
user with mode 0600 passes on Docker Desktop for macOS, which ignores the owner of a bind mount, and fails on Linux, where the container's user gets
"Permission denied". This module makes the local files as the host makes them, from the same lists and the host's own code (no second table), for a runner
that is not root:

1. ``LocalSecrets.create`` writes each file as the runner's own user (mode 0600, new, ``token_urlsafe`` value) and keeps each value in memory, because the
   runner cannot read a file after its owner changes.
2. ``LocalSecrets.give`` registers and runs one root one-off container, which gives only the plan's files to their owners and mode 0400 (``GIVE_SCRIPT``), and
   then reads each file's owner and mode on the host with the host's own comparison (``access_differs``). Only the exit of the container and the names of
   the accounts that differ come back, never a value. The runner's folders stay its own, so the registry's cleaner removes the files with their folder.
3. ``LocalSecrets.place`` adds the one fixed-text check of the record. A container that exits 0 and changes nothing fails this check.

A runner's data that a container reads through a read-only bind mount follows one rule too: ``readable_folder`` makes its folder new with mode 0755 and
``share_for_reading`` gives its files mode 0644, whatever the runner's umask, because the container runs as another user than the runner; ``unreadable``
names what such a user still cannot read, so the run fails at setup and names the file, never later with "Permission denied" inside a container.

Three kinds of file need more than a password of the account list:

- A service's file that is no PostgreSQL password (Grafana's password, OpenBao's admin secret ID and unlock key): ``service_plan`` takes its owner from the
  group variable that the host's deploy gives the same file with (``SERVICE_FILES``).
- A file whose text the runner already has, because a role step or OpenBao made it: ``create`` writes the given text, and ``copies`` the text of the same file
  of a role's own secrets folder. The role's own file stays the runner's, so the role can read it again.
- A file of k3s, Airbyte or AIStor that a service mounts and no case uses: ``place_stand_ins`` writes a fixed text that is no secret, readable by any user.
  A run that starts the service through the start guard gives each such file the container's user and mode 0400 instead (``stand_in_plan``).

``mounted_files`` reads, from the Compose files, the secret files that a runner's services mount, so a fast test proves that each runner's plan gives every
one of them an owner.
"""

from __future__ import annotations

import importlib.util
import os
import re
import secrets
import stat
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any

from scripts.project_config import ROOT
from scripts.stack.yaml_text import load_yaml
from tests.e2e.run_record import Record, strict_json
from tests.fast import admitted_launch, data_cache, docker_gate, proven_gate, run_minimal, run_registry
from tests.fast.ansible_paths import group_variables, shared_module

POSTGRES_ACCOUNTS = ROOT / "ansible" / "roles" / "compose_stack" / "library" / "postgres_accounts.py"
TOOLS_FILE = ROOT / "compose" / "postgres_tools.txt"
SERVICES_FILE = ROOT / "compose" / "openbao_services.txt"
ADMINISTRATOR = "postgres"
MOUNT = "/s"
LOST = run_registry.LOST_EXIT
PASSWORD_BYTES = 32
CREATE_MODE = 0o600
# A folder and a file that a container's user reads through a read-only mount: others read (and search the folder), nobody but the runner writes.
READ_FOLDER_MODE = 0o755
READ_FILE_MODE = 0o644
# The form of a secret file that the Compose files mount from the secrets folder, and of one that a setting of its own names.
IN_SECRETS = re.compile(r"\$\{SECRETS_DIR(?::[?-][^}]*)?\}/([a-z0-9_/.]+)")
OWN_SETTING = re.compile(r"\$\{([A-Z0-9_]+)(?::[?-][^}]*)?\}")
# The secret files of services that are no PostgreSQL password: the path in the secrets folder and the group variable that holds the owner that the host's
# deploy gives the file.
SERVICE_FILES = {
    "grafana": ("grafana/admin.password", "grafana_user"),
    "openbao": ("openbao/bootstrap.secret_id", "openbao_user"),
    "openbao_unlock_key": ("openbao/unlock.env", "openbao_user"),
}
# The files of k3s, Airbyte and AIStor that the Dagster code location mounts (of AIStor's state, the folder that holds the file). A local run has none of them,
# and no case of one reads them.
CODE_LOCATION_STAND_INS = (
    "k3s/dagster.token",
    "k3s/ca.crt",
    "airbyte_api/api_url",
    "airbyte_api/client_id",
    "airbyte_api/client_secret",
    "airbyte_api/aistor_endpoint",
    "airbyte_api/publisher_endpoint",
    "aistor_state/state",
)
# The one stand-in whose folder is mounted whole: no container's user owns it.
STATE_STAND_IN = "aistor_state/state"
STAND_IN_TEXT = "not used in this run\n"

# What the one-off container runs, with the mounted folder as its first argument and one ``uid:gid mode path`` line for each file on its standard input. It
# checks every line before it changes anything: the owner is two numbers, the mode is the host's, the path is ``folder/name.password`` or one of OpenBao's two
# files or a stand-in of the code location, with no dot, link or space, and the file is a regular file with one name (link count 1: a hard link would let
# ``chown`` and ``chmod`` change a file outside the folder) that is no link in a folder that is no link. It names no folder and takes no ``-R``.
GIVE_SCRIPT = r"""set -eu
umask 077
cd "$1"
list=$(cat)
[ -n "$list" ] || exit 64
while read -r owner mode path extra; do
  [ -z "$extra" ] || exit 64
  case "$owner" in [0-9]*:[0-9]*) ;; *) exit 64 ;; esac
  case "$owner" in *[!0-9:]*|*:*:*) exit 64 ;; esac
  [ "$mode" = 0400 ] || exit 64
  case "$path" in
    [a-z]*/[a-z]*.password|openbao/bootstrap.secret_id|openbao/unlock.env) ;;
    k3s/dagster.token|k3s/ca.crt|airbyte_api/api_url|airbyte_api/client_id|airbyte_api/client_secret) ;;
    airbyte_api/aistor_endpoint|airbyte_api/publisher_endpoint) ;;
    *) exit 64 ;;
  esac
  case "$path" in *[!a-z0-9_./]*|*..*|*/*/*|*//*) exit 64 ;; esac
  [ -f "$path" ] && [ ! -L "$path" ] && [ ! -L "${path%/*}" ] || exit 65
  links=$(ls -dn -- "$path" | { read -r _ count _; echo "$count"; })
  [ "$links" = 1 ] || exit 65
done <<LIST
$list
LIST
while read -r owner mode path; do
  chown "$owner" "$path"
  chmod "$mode" "$path"
done <<LIST
$list
LIST
"""

# One ``docker`` command with its standard input: the exit code, standard output and standard error.
Run = Callable[[list[str], str], tuple[int, str, str]]


class LocalSecretsError(RuntimeError):
    """A list, an account or a file is not usable. The message never holds a value."""


@dataclass(frozen=True)
class Host:
    """The host's own modules: its secret file code and its account step, loaded the way its tests load them."""

    store: ModuleType
    accounts: Any


_host: Host | None = None


def host() -> Host:
    global _host
    if _host is None:
        store = shared_module("secret_files")
        spec = importlib.util.spec_from_file_location("postgres_accounts_of_the_host", POSTGRES_ACCOUNTS)
        if spec is None or spec.loader is None:
            raise LocalSecretsError("the host's account step cannot be loaded")
        accounts = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = accounts
        spec.loader.exec_module(accounts)
        _host = Host(store, accounts)
    return _host


@dataclass(frozen=True)
class Secret:
    """One secret file: the account (or name of ``SERVICE_FILES``), the path in the secrets folder, the file and the owner and mode that the host gives it."""

    account: str
    relative: str
    path: Path
    owner: tuple[int, int]
    mode: int = 0o400

    @property
    def folder(self) -> Path:
        """The secrets folder that holds the file."""
        return self.path.parents[len(Path(self.relative).parts) - 1]


def plan_from(tools_text: str, services_text: str, root_owner: str, directory: Path, accounts: Sequence[str]) -> list[Secret]:
    """The host's plan for the administrator's file and the file of each tool in ``accounts``, in ``directory``: the owners come from the host's own
    ``password_owners`` over the same two lists, and the paths from the host's own password store."""
    modules = host()
    try:
        tools = modules.accounts.parse_tools(tools_text)
        services = modules.store.parse_entries(services_text, "service")
        owners = modules.accounts.password_owners(list(tools), services, modules.store.parse_owner(root_owner, allow_root=True))
    except (modules.accounts.AccountError, modules.store.SecretFileError) as error:
        raise LocalSecretsError(f"the host's lists give no owners: {error}") from error
    chosen = [ADMINISTRATOR, *[account for account in accounts if account != ADMINISTRATOR]]
    unknown = [account for account in chosen if account not in owners]
    if unknown:
        raise LocalSecretsError(f"the host has no password file for the account {unknown[0]!r}")
    store = modules.store.PasswordStore.in_secrets(directory)
    plan = [
        Secret(account, store.path(account).relative_to(directory).as_posix(), store.path(account), owners[account], modules.store.SECRET_FILE_MODE)
        for account in chosen
    ]
    return plan


def host_plan(directory: Path, accounts: Sequence[str]) -> list[Secret]:
    """``plan_from`` over the tracked lists and the group variable that the host's deploy reads."""
    root_owner = str(group_variables()["secret_files_root_owner"])
    return plan_from(TOOLS_FILE.read_text(), SERVICES_FILE.read_text(), root_owner, directory, accounts)


def service_plan(directory: Path, names: Sequence[str]) -> list[Secret]:
    """The plan of the files ``names`` of ``SERVICE_FILES``, each with the owner of its group variable and the mode of the host's secret files."""
    store, variables = host().store, group_variables()
    unknown = [name for name in names if name not in SERVICE_FILES]
    if unknown:
        raise LocalSecretsError(f"the host has no secret file for the service {unknown[0]!r}")
    chosen = [(name, *SERVICE_FILES[name]) for name in names]
    return [Secret(name, path, directory / path, store.parse_owner(str(variables[owner])), store.SECRET_FILE_MODE) for name, path, owner in chosen]


def start_owners() -> dict[str, Any]:
    """The deploy variables with which a start of the role checks the copies that ``host_plan`` and ``service_plan`` give: the same group variables that those
    two read, for a run whose other variables name its own user as the owner of the files that the role writes."""
    variables = group_variables()
    return {
        "compose_stack_start_root_owner": str(variables["secret_files_root_owner"]),
        "compose_stack_secret_users": {"grafana": str(variables[SERVICE_FILES["grafana"][1]])},
    }


def stand_in_plan(directory: Path) -> list[Secret]:
    """The plan of the stand-in files that the code location mounts one by one, each with the owner and mode of the same file on the host: the user of the
    container, which its Compose file names. A start through the guard takes a file of the secrets folder only so (compose_guard.py)."""
    store = host().store
    owner = store.parse_owner(str(compose_services(ROOT / "compose")[0]["dagster_code_location"]["user"]))
    return [Secret(name, name, directory / name, owner, store.SECRET_FILE_MODE) for name in CODE_LOCATION_STAND_INS if name != STATE_STAND_IN]


def place_stand_ins(directory: Path, relatives: Sequence[str]) -> None:
    """Write ``STAND_IN_TEXT`` to each of ``relatives`` in ``directory``, new, with mode 0644 in folders of mode 0755 whatever the umask."""
    for relative in relatives:
        path = directory / relative
        data_cache.make_folder(path.parent, READ_FOLDER_MODE, parents=True)
        data_cache.write_path(path.parent).chmod(READ_FOLDER_MODE)
        data_cache.write_text(path, STAND_IN_TEXT)
        data_cache.write_path(path).chmod(READ_FILE_MODE)


def compose_services(compose_directory: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    """The services and the secrets that the Compose files under ``compose_directory/services`` define, by name."""
    defined: dict[str, Any] = {}
    files: dict[str, Any] = {}
    for path in sorted((compose_directory / "services").glob("*.yml")):
        document: Any = load_yaml(path.read_text())
        defined.update((document or {}).get("services") or {})
        files.update((document or {}).get("secrets") or {})
    return defined, files


def mounted_files(compose_directory: Path, services: Sequence[str], settings: Mapping[str, str] | None = None) -> list[str]:
    """The secret files that the Compose files under ``compose_directory/services`` mount into ``services``, as sorted paths inside the secrets folder. A
    service that no file defines, or a secret file that is not in the secrets folder, is refused: no plan of the folder could give it an owner. ``settings``
    maps each file setting that the runner itself points into the secrets folder (OpenBao's unlock key) to the path there."""
    defined, files = compose_services(compose_directory)
    found: set[str] = set()
    for service in services:
        if service not in defined:
            raise LocalSecretsError(f"no Compose file defines the service {service!r}")
        for item in defined[service].get("secrets") or []:
            name = item["source"] if isinstance(item, dict) else item
            source = str((files.get(name) or {}).get("file", ""))
            own = OWN_SETTING.fullmatch(source)
            if own is not None and own[1] in (settings or {}):
                found.add((settings or {})[own[1]])
                continue
            match = IN_SECRETS.fullmatch(source)
            if match is None or ".." in match[1]:
                raise LocalSecretsError(f"the secret {name!r} of {service!r} is not a file in the secrets folder")
            found.add(match[1])
    return sorted(found)


def compose_image(service: str) -> str:
    """The pinned image of ``service`` in the tracked Compose files: a runner that builds no image of its own gives the files with the image that its stack
    runs anyway, so the one-off pulls nothing that the stack would not."""
    defined, _ = compose_services(ROOT / "compose")
    if service not in defined or not isinstance(defined[service].get("image"), str):
        raise LocalSecretsError(f"the Compose files give the service {service!r} no image")
    return str(defined[service]["image"])


def password_path(secrets_directory: str | Path, account: str) -> str:
    """The path of the password file of ``account`` in ``secrets_directory`` (a run's own folder or the host's), from the host's own password store, or of a
    file of ``SERVICE_FILES`` by its name."""
    if account in SERVICE_FILES:
        return str(Path(secrets_directory) / SERVICE_FILES[account][0])
    return str(host().store.PasswordStore.in_secrets(Path(secrets_directory)).path(account))


def readable_folder(parent: Path, name: str) -> Path:
    """A new folder ``parent/name`` for files that a container reads through a read-only bind mount, with mode 0755 whatever the umask. The folder above it
    may stay the run's private one: the engine mounts the folder by its path, and the container's user needs rights on the folder and its files only. An
    existing folder or link is refused and kept."""
    folder = parent / name
    data_cache.make_folder(folder, READ_FOLDER_MODE)
    data_cache.write_path(folder).chmod(READ_FOLDER_MODE)
    return folder


def share_for_reading(folder: Path) -> list[str]:
    """Give each regular file in ``folder`` and its folders mode 0644 and each folder mode 0755, and return ``unreadable(folder)``. A folder whose path holds
    a link, or that holds a link, another kind of entry or a file with another hard link, is refused before anything changes: a link or a second name would
    give the mode to a file outside it."""
    if not path_is_plain(folder):
        raise LocalSecretsError("the folder to share is no absolute path without a link")
    entries = whole_scan(folder)
    for path in entries:
        status = path.lstat()
        if not (stat.S_ISDIR(status.st_mode) or (stat.S_ISREG(status.st_mode) and status.st_nlink == 1)):
            raise LocalSecretsError(f"the folder to share holds a link or another kind of entry: {path.relative_to(folder).as_posix()}")
    data_cache.write_path(folder).chmod(READ_FOLDER_MODE)
    for path in entries:
        data_cache.write_path(path).chmod(READ_FOLDER_MODE if path.is_dir() else READ_FILE_MODE)
    return unreadable(folder)


def whole_scan(folder: Path) -> list[Path]:
    """Every entry in ``folder`` and its folders, sorted. A folder that cannot be listed (a mode without read, such as 0300) would hide what it holds, a
    hard link among it, from a scan that skips it: such a scan is refused, naming the folder, so nothing changes on a part of the tree."""
    found: list[Path] = []
    pending = [folder]
    while pending:
        current = pending.pop()
        try:
            with os.scandir(current) as listing:
                children = [Path(item.path) for item in listing]
        except OSError as error:
            raise LocalSecretsError(f"the folder to share holds a folder that cannot be listed: {current.relative_to(folder).as_posix()}") from error
        found += children
        pending += [child for child in children if stat.S_ISDIR(child.lstat().st_mode)]
    return sorted(found)


def unreadable(folder: Path) -> list[str]:
    """What a user who is neither the owner nor in the group of ``folder`` cannot read through a mount of it, as paths relative to it (``.`` for the folder
    itself): a folder needs read and search, a file read, and a link or any other kind of entry counts as unreadable. Nothing is read from a file."""
    try:
        top = folder.lstat()
    except OSError:
        return ["."]
    if not stat.S_ISDIR(top.st_mode) or top.st_mode & 0o005 != 0o005:
        return ["."]
    found: list[str] = []
    for path in sorted(folder.rglob("*")):
        try:
            status = path.lstat()
        except OSError:
            found.append(path.relative_to(folder).as_posix())
            continue
        # A folder needs read and search for others, a file read; any other kind of entry is never readable through the mount.
        held = status.st_mode & 0o005 == 0o005 if stat.S_ISDIR(status.st_mode) else stat.S_ISREG(status.st_mode) and bool(status.st_mode & 0o004)
        if not held:
            found.append(path.relative_to(folder).as_posix())
    return found


def readable_files(folder: Path, names: Sequence[str]) -> dict[str, bool]:
    """For each path of ``names``, relative to ``folder``: whether it is a regular file there that a user who is neither the owner nor in the group can read
    through a mount of ``folder``, through every folder on its path (``unreadable``). A missing file is not readable."""
    missing = set(unreadable(folder))
    found: dict[str, bool] = {}
    for name in names:
        parts = Path(name).parts
        on_path = [".", *("/".join(parts[: count + 1]) for count in range(len(parts)))]
        try:
            regular = stat.S_ISREG((folder / name).lstat().st_mode)
        except OSError:
            regular = False
        found[name] = regular and not missing & set(on_path)
    return found


def script_input(plan: Sequence[Any]) -> str:
    """The standard input of ``GIVE_SCRIPT``: ``uid:gid mode path`` for each file of the plan."""
    return "".join(f"{item.owner[0]}:{item.owner[1]} {item.mode:04o} {item.relative}\n" for item in plan)


def path_is_plain(path: Path) -> bool:
    """Whether ``path`` is absolute, is a folder, and names the same folder when every link in it is followed (it holds none)."""
    try:
        return path.is_absolute() and path.is_dir() and path.resolve(strict=True) == path
    except OSError:
        return False


def image_volumes(image: str, run: Run) -> list[str]:
    """The paths that ``image`` declares as volumes (``VOLUME``), read from the engine. The engine makes a volume with no label for each one that no mount
    covers, and no read-back by label sees it: the one-off covers each with a tmpfs mount, so it makes none. Only the image on this computer is read: a read
    that fails pulls nothing (a locally built image would be looked for in a registry) and is refused, naming the image. An answer that is not a map of
    absolute paths, each once, is refused too, before anything is registered or run."""
    words = ["image", "inspect", "--format", "{{json .Config.Volumes}}", image]
    try:
        code, out = run_registry.docker_answer(*run(words, ""))
        document = strict_json(out) if code == 0 else []
    except (*run_registry.NO_ANSWER, ValueError) as error:
        raise LocalSecretsError(f"the volumes of the image {image!r} cannot be read") from error
    if code != 0:
        raise LocalSecretsError(f"the image {image!r} is not on this computer or cannot be read: setup pulls no image")
    if document is None:
        return []
    if not isinstance(document, dict) or not all(
        isinstance(path, str) and path.startswith("/") and ".." not in path and ":" not in path and "," not in path for path in document
    ):
        raise LocalSecretsError(f"the volumes of the image {image!r} cannot be read")
    return sorted(document)


# The fixed case of the setup check of the one-off that gives a run's warehouse volume its owner.
VOLUME_OWNER = "warehouse volume owner"


def volume_owner_given(record: Record, read: object, volume: str, owner: str) -> bool:
    """The record's one check that the run's warehouse volume ``volume`` has the Spark user's owner ``owner``: only the owner that a one-off of the gate read
    on the volume's root (``proven_gate.volume_owner``) passes it, never the exit of the one-off that gave the owner. A failed read fails the setup here,
    before the secret files and the first service start."""
    expected = "a one-off of the gate reads the Spark user's owner on the root of the warehouse volume"
    given = isinstance(read, proven_gate.Owner)
    if not isinstance(record, run_minimal.MinimalRecord):
        return run_minimal.check(record, VOLUME_OWNER, "setup", expected, False, flags={"the owner was read": given})
    steps = (proven_gate.owner_step(volume, owner),)
    return record.proved(VOLUME_OWNER, "setup", expected, read, steps=steps, flags={"the owner was read": given})


def docker_run(run_command: Callable[..., Any], timeout: float) -> Run:
    """The ``docker`` of a runner for the one-off: ``run_command`` is the runner's own launcher, so a stand-in of the runner's tests reaches it too."""

    def call(words: list[str], stdin: str) -> tuple[int, str, str]:
        done = run_command("docker", words, input_text=stdin, timeout=timeout, env=run_registry.docker_env())
        return done.returncode, done.stdout, done.stderr

    return call


def gated_run(gate: docker_gate.Gate, timeout: float) -> Run:
    """``docker_run`` of a runner on the Docker step gate: ``gate`` starts the one-off and its reads (rule G1)."""

    def call(words: list[str], stdin: str) -> tuple[int, str, str]:
        done = gate.docker(*words, input_text=stdin, timeout=timeout)
        return done.returncode, done.stdout, done.stderr

    return call


class LocalSecrets:
    """The plan's files of one local run and the values that the runner made for them."""

    def __init__(self, plan: Sequence[Secret], values: dict[str, str]) -> None:
        self.plan = list(plan)
        self._values = values

    @classmethod
    def create(cls, directory: Path, plan: Sequence[Secret], texts: Mapping[str, str] | None = None) -> LocalSecrets:
        """Write each file of ``plan`` new, as the runner's own user, with mode 0600. An existing file or link is refused and kept. ``texts`` holds, by
        account, the text of a file that another step made; every other file gets a new random value."""
        given = dict(texts or {})
        if not given.keys() <= {item.account for item in plan}:
            raise LocalSecretsError("a text is given for a file that is not in the plan")
        values: dict[str, str] = {}
        for item in plan:
            if item.folder != directory:
                raise LocalSecretsError("a file of the plan is outside the secrets folder")
            data_cache.write_path(item.path.parent).mkdir(mode=0o700, parents=True, exist_ok=True)
            value = given[item.account] if item.account in given else secrets.token_urlsafe(PASSWORD_BYTES)
            taken = f"the password file of {item.account} is already there"
            if os.path.lexists(item.path):
                raise LocalSecretsError(taken)
            try:
                descriptor = data_cache.create_file(item.path, CREATE_MODE)
            except FileExistsError as error:
                raise LocalSecretsError(taken) from error
            with os.fdopen(descriptor, "w") as handle:
                handle.write(value)
            values[item.account] = value
        return cls(plan, values)

    @classmethod
    def copies(cls, directory: Path, plan: Sequence[Secret], source: Path) -> LocalSecrets:
        """``create`` with the text of the same files of ``source``, a secrets folder that a role step made and whose files stay the runner's own."""
        return cls.create(directory, plan, {item.account: (source / item.relative).read_text() for item in plan})

    def value(self, account: str) -> str:
        """The password that the runner made for ``account``. The file cannot be read after its owner changes: this is the one place a runner takes it from."""
        if account not in self._values:
            raise LocalSecretsError(f"the run holds no password of {account!r}")
        return self._values[account]

    def provision_input(self) -> str:
        """The standard input of the provisioning command that makes Nessie's role and database with the administrator's login."""
        admin, tool = self.value(ADMINISTRATOR), self.value("nessie")
        return f"127.0.0.1:5432:postgres:postgres:{admin}\ncreate role nessie login password '{tool}';\ncreate database nessie owner nessie;\n"

    def differing(self) -> list[str]:
        """The accounts whose file has another owner, group or mode than the host gives it, or is no regular file, is a link or has
        another hard link: read on the host with ``access_differs`` of the host's own code, which needs no read right on the file."""
        compare = host().store.access_differs
        found: list[str] = []
        for item in self.plan:
            try:
                regular = not item.path.is_symlink() and item.path.is_file() and item.path.lstat().st_nlink == 1
                if not regular or compare(item.path, item.owner):
                    found.append(item.account)
            except OSError:
                found.append(item.account)
        return found

    def own_folder(self, registry: run_registry.Registry) -> Path:
        """The plan's one secrets folder, when this run made it: it is, or is inside, a folder that the run recorded and proved it made, and its path holds no
        link (so the recorded folder's path holds none either), so what the engine mounts is what the registry names. Anything else is refused before the
        one-off is registered."""
        folders = {item.folder for item in self.plan}
        if len(folders) != 1:
            raise LocalSecretsError("the files of the plan are in more than one secrets folder")
        folder = folders.pop()
        if not path_is_plain(folder):
            raise LocalSecretsError("the secrets folder is no absolute path without a link")
        for entry in registry.entries("folder"):
            base = Path(entry.name)
            if registry.owns(entry) and (folder == base or base in folder.parents):
                return folder
        raise LocalSecretsError("the secrets folder is not a folder that this run made and recorded")

    def give(self, registry: run_registry.Registry, *, project: str, label: str, image: str, run: Run, timeout: float | None = None) -> tuple[int, list[str]]:
        """Give the files to their owners through one root one-off container, registered before it runs and launched only when its name is free, through the
        shared marked launch (``admitted_launch.settled_one_off``): a reply lost after its process started leaves it for the teardown's proof. Returns the
        container's exit code (``LOST`` when the command gave no answer) and the accounts that still differ on the host. A taken name raises
        ``admitted_launch.NameTaken``. A gated run's one-off runs through the gate (``proven_gate.one_off``) within ``timeout``."""
        folder = self.own_folder(registry)
        covered = [word for path in image_volumes(image, run) for word in ("--tmpfs", path)]
        name = f"{project}-secrets"
        entry = registry.add("container", name, label)
        words = ["run", "--rm", "--name", name, "--label", label, "-i", "--user", "0:0", "--entrypoint", "sh", "--volume", f"{folder}:{MOUNT}", *covered]
        words += [image, "-c", GIVE_SCRIPT, "sh", MOUNT]
        if registry.gated:
            if timeout is None:
                raise ValueError("a gated run gives its secret files within a deadline")
            return proven_gate.one_off(registry, entry, words, timeout=timeout, stdin=script_input(self.plan)).code, self.differing()
        # The shared launch: marked as its process starts, settled by its exit, and a survivor with the run's name and label is removed by the teardown.
        docker = run_registry.TwoStreams(lambda read, *_: run(read, ""))
        code = admitted_launch.settled_one_off(registry, entry, docker, lambda: run(words, script_input(self.plan))[0])
        return code, self.differing()

    def place(self, record: Record, registry: run_registry.Registry, *, project: str, label: str, image: str, run: Run, timeout: float | None = None) -> bool:
        """``give`` and the record's one check of the result: the container exited 0 and every file has the host's owner and mode."""
        code, differing = self.give(registry, project=project, label=label, image=image, run=run, timeout=timeout)
        held = code == 0 and not differing
        return run_minimal.check(
            record,
            "secret files",
            "setup",
            "each secret file has the owner and the mode that the host's deploy gives it, read on this computer after one root container gave them",
            held,
            flags={"every file has the host's owner and mode": not differing},
            exits={"exit of the container that gave the files": code},
        )
