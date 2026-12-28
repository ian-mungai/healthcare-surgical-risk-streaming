"""Docker's own read-back of what a run left, for the runner stop cases of the slow group: they run on the VM against its real Docker engine.

After a run's stop and cleanup, the engine must list no container, volume, network or image that carries the run's label (``surgical-risk.run=<token>``) or the
label of a Compose project that the run's registry records, none that holds a name the registry records, and the one Spark slot must hold no container that
carries the run's owner label (``spark_launch.RUN_OWNER``). The run's own record of what it removed proves nothing here: only what the engine lists counts.

The listings of names are read by the shared runner module's whole-reply parser (``run_registry.listed_names``, with its row forms). This module adds only
what it lacks: standard error must be empty, and each row must be the line as the engine wrote it (a blank line, or a line that the parser strips, is no row).
It does not use the parser of ``scripts/stack/spark_slot.py``, which takes an unterminated row.

Failure modes (written before the code), each with the rule that closes it.

1. No engine answers, and a case passes or skips. Closed: ``require_engine`` runs before each case's child and raises ``EngineRefused``, a failure with a named
   environment refusal. Nothing here skips for Docker.
2. A listing fails, times out, is cut or is incomplete, and the empty answer is taken for a clean read-back. Closed: a listing counts only when it is whole
   (``whole_lines``): exit 0, empty standard error, every row ends at a line break and is of its exact form (a blank row is of none). Anything else, and a
   timeout, fails the case. The container and image listings ask for every object (``--all``): a stopped container and an untagged image that a child image
   is built on are listed only so.
3. The run's token, its registry or its owner is missing, cut or invalid, another run's registry is read in its place, or what the run owns is guessed.
   Closed: ``read_back_of`` reads the one registry that lies in the run folder of the one saved record, through ``Registry.load``, and requires its token to be
   written as text; it reads the owner note whole; it raises ``ReadBackFailed`` unless that registry and a valid owner are read.
4. A resource of the run stays because it has only the Compose label, or only a name of the registry. Closed: each kind is listed by the run label, by every
   label that the registry records, and by one exact-name filter for each name that the registry records.
5. A listing by label reaches the objects of another run. Closed: each token is the whole token of one run, in the label's value.
6. A failure text shows a value of the engine. Closed: every failure text of this module is fixed.
7. A removal exits 0 and removes nothing, and the test that made the plant passes. Closed: ``absent`` reads a whole listing of the kind by ID after the removal;
   the plant fails unless its ID was listed before and is not listed after.
8. An object that is not the run's reaches the parser and fails or changes a read-back (an unrelated network named "unrelated demo"). Closed (rule
   SC-B4.1): every listing asks the engine for exactly the run's objects, by the run label, by a label of the registry, by one exact name or, for a plant's
   ID, by the plant's label. No listing is unfiltered, so no unrelated object is parsed.
9. A row of a form that Docker does not document is credited as clean (a container state "unfinished"). Closed (rule SC-B4.2): a container state is one of
   ``STATES``, in any container's row and whoever owns it; a row of the exact-name listing that is not that name is no answer.
10. A docker command that cannot start (no such program, no permission, not a program) shows its path or its operating system error number. Closed (rule
    SC-B4.4): every failure of ``engine`` to start a command is the one fixed ``REFUSAL`` text.

The stand-in engine of the tests (``tests/slow/docker_stand_in.py``) tests this parser only. It proves no behavior of Docker: the real engine of the VM does.
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path

from scripts.process import TimeoutExpired, run_command, timeout_text
from scripts.stack.spark_slot import LISTING, SLOT_NAME
from tests.fast.run_registry import LISTED_NAME, REGISTRY_FILE, RUN_HEX, RUN_LABEL, Registry, listed_names, read_lines
from tests.fast.run_registry import LISTINGS as FORMS
from tests.fast.run_save import RECORD

# The deadline of each command of the engine. The reads of one case are a few listings, so the whole read-back is bounded by their number.
ENGINE_SECONDS = 60
KINDS = ("container", "volume", "network", "image")
OWNER_NOTE = "spark_owner"
REFUSAL = "environment refusal: no Docker engine answered, and the runner stop cases need the real engine of the VM: start it and run again"
NOT_WHOLE = "a Docker listing of the read-back was not whole: it failed, wrote to standard error, or held a row that was cut or not in its form"
NO_AUTHORITY = "the run's registry or owner note was not read whole and valid, so the read-back cannot say what the run owns"

# The commands of the listings, with the format of each from the shared runner module. The container and image listings show every object: a stopped container
# and an untagged image that a child image is built on are listed only with ``--all``.
LISTINGS = {
    "container": (["container", "ls", "--all"], FORMS["container"][1]),
    "volume": (["volume", "ls"], FORMS["volume"][1]),
    "network": (["network", "ls"], FORMS["network"][1]),
    "image": (["image", "ls", "--all"], FORMS["image"][1]),
}
# The listing of the IDs of one kind, whole: a volume's ID is its name, and the others list the full ID with ``--no-trunc``.
IDENTITY = re.compile(r"[0-9a-f]{64}")
IDENTITIES = {
    "container": (["container", "ls", "--all", "--no-trunc"], "{{.ID}}", IDENTITY),
    "volume": (["volume", "ls"], "{{.Name}}", LISTED_NAME["volume"]),
    "network": (["network", "ls", "--no-trunc"], "{{.ID}}", IDENTITY),
    "image": (["image", "ls", "--all", "--no-trunc"], "{{.ID}}", re.compile(r"sha256:[0-9a-f]{64}")),
}
# The states of a container that Docker documents: any other value is no answer.
STATES = ("created", "restarting", "running", "removing", "paused", "exited", "dead")
# A row of the slot's listing: the full container ID, one documented state, and the owner label, which is a launch's 32 hexadecimal digits or empty.
SLOT_ROW = re.compile(rf"[0-9a-f]{{64}}\|(?:{'|'.join(STATES)})\|(?:[0-9a-f]{{32}})?")
OWNER_FORM = re.compile(r"[0-9a-f]{32}")

# The exit code, standard output and standard error of one docker command.
Reply = tuple[int, str, str]
Docker = Callable[[list[str]], Reply]


class EngineRefused(AssertionError):
    """No Docker engine answers: an environment refusal, which fails the case and is never a skip."""


class ReadBackFailed(AssertionError):
    """A listing failed, timed out or was not whole, or the run's authority was not read whole: the read-back says nothing about what the run left."""


def engine(environment: Mapping[str, str] | None = None, timeout: float = ENGINE_SECONDS) -> Docker:
    """The ``docker`` of this machine. ``environment`` adds to the environment of each command (a test points ``DOCKER_HOST`` at no engine with it)."""
    env = {**os.environ, **(environment or {})}

    def call(arguments: list[str]) -> Reply:
        try:
            done = run_command("docker", arguments, timeout=timeout, env=env)
        except TimeoutExpired:
            raise ReadBackFailed(timeout_text("docker", timeout)) from None
        except OSError, ValueError:
            raise EngineRefused(REFUSAL) from None
        return done.returncode, done.stdout, done.stderr

    return call


def require_engine(docker: Docker) -> None:
    """Raise ``EngineRefused`` unless the engine answers a version request with its server's version."""
    try:
        code, out, _ = docker(["version", "--format", "{{.Server.Version}}"])
    except ReadBackFailed:
        raise EngineRefused(REFUSAL) from None
    if code != 0 or not out.strip():
        raise EngineRefused(REFUSAL)


def whole_lines(reply: Reply) -> list[str]:
    """The rows of a listing that is whole: exit 0, empty standard error and every row ended by a line break. Anything else is a ``ReadBackFailed``: an
    empty answer with a diagnostic and a cut row are no answer. A row's form is read after, by ``whole_rows`` and ``whole_names``."""
    code, out, err = reply
    if code != 0 or err or (out and not out.endswith("\n")):
        raise ReadBackFailed(NOT_WHOLE)
    return out.split("\n")[:-1]


def whole_rows(reply: Reply, form: re.Pattern[str]) -> list[str]:
    """The rows of a whole listing, each of the exact form ``form``."""
    rows = whole_lines(reply)
    if not all(form.fullmatch(row) for row in rows):
        raise ReadBackFailed(NOT_WHOLE)
    return rows


def whole_names(reply: Reply, kind: str) -> list[str]:
    """The names of a whole listing of ``kind``, read by the shared runner module's parser: it rejects a name not of its form and a name that is twice."""
    rows = whole_lines(reply)
    if listed_names(kind, reply[0], reply[1]) != rows:
        raise ReadBackFailed(NOT_WHOLE)
    return rows


def exact(kind: str, name: str) -> str:
    """The filter that asks the engine for the one object of ``kind`` that holds exactly ``name``. A container name starts with a slash in the engine's own
    filter, a name filter is a regular expression, and an image is filtered by its reference."""
    if kind == "image":
        return f"reference={name}"
    return f"name=^/{re.escape(name)}$" if kind == "container" else f"name=^{re.escape(name)}$"


def is_name_of(kind: str, name: str, row: str) -> bool:
    """Whether ``row`` is what the engine lists for the exact-name filter of ``name``: the name, or for an image with no tag any tag of its repository."""
    if row == name:
        return True
    return kind == "image" and ":" not in name.rpartition("/")[2] and row.startswith(name + ":")


def listing(docker: Docker, kind: str, filters: Sequence[str] = ()) -> list[str]:
    """The names of ``kind`` that the engine lists under every filter in ``filters`` (each ``key=value``), from a whole listing."""
    words, form = LISTINGS[kind]
    options = [part for item in filters for part in ("--filter", item)]
    return whole_names(docker([*words, *options, "--format", form]), kind)


def absent(docker: Docker, kind: str, ident: str, label: str) -> bool:
    """Whether a whole listing of the IDs of ``kind`` that carry ``label`` (``key=value``, the plant's own) does not show ``ident``. A listing that is not whole
    is a ``ReadBackFailed``. The listing is filtered at the engine: an object that does not carry the label never reaches the parser."""
    words, form, shape = IDENTITIES[kind]
    return ident not in whole_rows(docker([*words, "--filter", f"label={label}", "--format", form]), shape)


def slot_rows(docker: Docker) -> list[str]:
    """The owner labels of the containers that have the slot's name, in any state, from a whole listing. One name is held by one container at most."""
    reply = docker(["container", "ls", "--all", "--no-trunc", "--filter", f"name=^/{SLOT_NAME}$", "--format", LISTING])
    rows = whole_rows(reply, SLOT_ROW)
    if len(rows) > 1:
        raise ReadBackFailed(NOT_WHOLE)
    return [row.split("|")[2] for row in rows]


def run_folder_of(root: Path) -> Path:
    """The run folder of the one saved record under ``root``: the folder that holds the registry of the run that this record says was interrupted."""
    records = sorted((root / "runs").rglob(RECORD))
    if len(records) != 1:
        raise ReadBackFailed(NO_AUTHORITY)
    return records[0].parent


def registry_of(folder: Path) -> Registry:
    """The registry in ``folder`` and no other, read whole through ``Registry.load``. Its token must be text, which ``Registry.load`` does not ask."""
    path = folder / REGISTRY_FILE
    try:
        if type(read_lines(path)[0]["token"]) is not str:
            raise ReadBackFailed(NO_AUTHORITY)
        return Registry.load(path)
    except ValueError, KeyError, TypeError, IndexError, OSError:
        raise ReadBackFailed(NO_AUTHORITY) from None


def owner_of(root: Path) -> str:
    """The text of the owner note of the run's Spark launch in ``root``. ``read_back`` refuses it unless it is exactly the owner's 32 hexadecimal digits."""
    try:
        text = (root / OWNER_NOTE).read_text()
    except OSError, ValueError:
        raise ReadBackFailed(NO_AUTHORITY) from None
    return text


def read_back(tokens: Iterable[str], owner: str, environment: Mapping[str, str] | None = None, registries: Iterable[Registry] = ()) -> list[str]:
    """What the engine lists of the run, as ``"<kind> <name>"``, and the slot as ``"spark slot <name>"`` if its container carries ``owner``. Empty means clean.

    Each kind is listed by the run label of each of ``tokens`` and by every label that ``registries`` record, and, whole, by the names that they record. A
    token or owner that is not of its form, or a listing that is not whole, raises ``ReadBackFailed``.
    """
    if OWNER_FORM.fullmatch(owner) is None:
        raise ReadBackFailed(NO_AUTHORITY)
    held = list(registries)
    labels = [f"{RUN_LABEL}={token}" for token in dict.fromkeys(tokens)]
    if any(RUN_HEX.fullmatch(label.partition("=")[2]) is None for label in labels):
        raise ReadBackFailed(NO_AUTHORITY)
    labels += [entry.label for registry in held for entry in registry.entries(*KINDS)]
    docker = engine(environment)
    found: list[str] = []
    for label in dict.fromkeys(labels):
        for kind in KINDS:
            found += [f"{kind} {name}" for name in listing(docker, kind, [f"label={label}"])]
    for kind in KINDS:
        for name in dict.fromkeys(entry.name for registry in held for entry in registry.entries(kind)):
            rows = listing(docker, kind, [exact(kind, name)])
            if not all(is_name_of(kind, name, row) for row in rows):
                raise ReadBackFailed(NOT_WHOLE)
            found += [f"{kind} {row}" for row in rows]
    found = list(dict.fromkeys(found))
    return found + ([f"spark slot {SLOT_NAME}"] if owner in slot_rows(docker) else [])


def read_back_of(root: Path, environment: Mapping[str, str] | None = None) -> list[str]:
    """``read_back`` of the run that left its record, its registry and its owner note in ``root``: it fails unless all three are read whole and valid, and the
    registry is the one of the record's own run folder."""
    registry = registry_of(run_folder_of(root))
    return read_back([registry.run], owner_of(root), environment, [registry])
