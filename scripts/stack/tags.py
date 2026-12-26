"""The tag step of a reported run, and the reads that table maintenance needs from Nessie's tags.

After a run's branch is merged, the merged hash gets a Nessie tag whose name holds the run ID, and the tag, the hash and the snapshot ID of each table at that
hash go into a record in the run's folder. The step is idempotent: a rerun with the same run ID and hash changes nothing, and the same tag name on another hash
is refused, in Nessie and in the folder, so a run's pin never moves. Table maintenance finds the tags and what each reads with ``list_tags`` and
``table_snapshots``.

The command line runs in a container that reaches Nessie at ``NESSIE_URI``:

``python -m scripts.stack.tags tag --run-id <id> --hash <merged hash> --run-folder <folder> [--trunk <default branch>] [--deadline-seconds 120]``

It says ``tagged`` when it made the tag or wrote the record, and ``unchanged`` when both were already as asked. Exit 0 is success, 1 is a refusal by Nessie
or by a record that holds another hash, and 2 is a bad argument. The step writes ``data_version.json`` into the folder it is given and makes the folder when
it is absent. A folder that the run folder writer would name ``*_<run id>`` must not exist before that writer runs, so give this step another folder.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
import re
import signal
import stat
import sys
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import FrameType
from typing import Any
from urllib.parse import quote

from scripts.deadline import Deadline
from scripts.exact_framing import json_value
from scripts.held_output import advise, show, show_error
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.notice import FixedTextError, Refusal, RefusalCoded
from scripts.operator_output import operator_command
from scripts.stack.nessie import (
    HASH,
    MAX_PAGES,
    OTHER_CREATION,
    OTHER_LOG,
    PAGE_SIZE,
    REFERENCE_NOT_FOUND,
    NessieClient,
    NessieConflict,
    NessieError,
    OtherAnswer,
    Reference,
    absent,
    log_entries,
    paged,
)

RUN_TAG_PREFIX = "run-"
RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,95}")
RECORD_NAME = "data_version.json"
DEFAULT_DEADLINE_SECONDS = 120.0
MAX_DEADLINE_SECONDS = 86_400.0
NO_SNAPSHOT = -1
CALL_SECONDS = 30.0
TABLE_TYPE = "ICEBERG_TABLE"
CONTENT_TYPES = frozenset(("ICEBERG_TABLE", "ICEBERG_VIEW", "NAMESPACE", "DELTA_LAKE_TABLE", "UDF"))


class TagError(FixedTextError, ValueError):
    """An argument is not one that a tag step can use."""


class NotOnTrunk(RefusalCoded, NessieError):
    """The hash is not in the history of the trunk, or the trunk is not a branch. No tag is made or accepted."""


class TrunkNotDefault(NotOnTrunk, FixedTextError):
    """The trunk that the arguments assert is not Nessie's default branch. Its text is constant and names neither branch."""


class RecordNotPublished(NessieError, FixedTextError):
    """The tag was made and the run folder's record could not be published. The tag is left in place. Its text is constant advice (``not_published_advice``)
    that holds no tag, hash, path or exception text."""


class TagConflict(RefusalCoded, NessieError):
    """A tag or a recorded version of this run is already at another hash. Nothing is changed."""


@dataclass(frozen=True)
class TableSnapshot:
    table: str
    snapshot_id: int | None
    metadata_location: str
    # The components of the table's key as Nessie names them. ``table`` joins them with dots for the record; a comparison of keys uses ``key``.
    key: tuple[str, ...] = field(default=(), compare=False)


@dataclass(frozen=True)
class TagResult:
    run_id: str
    tag: str
    hash: str
    trunk: str
    created: bool
    tables: tuple[TableSnapshot, ...]


class TagClient(NessieClient):
    """A Nessie client for the tag step: every call is a part of the run's one deadline, and every reply is read by the client's shared strict reader
    (``scripts.stack.wire`` under the exact-framing rule of ``NessieClient``), which refuses an answer over the byte cap, so a long inventory is never taken for
    a short one."""

    def __init__(self, base_url: str, deadline_seconds: float = DEFAULT_DEADLINE_SECONDS) -> None:
        super().__init__(base_url, min(CALL_SECONDS, deadline_seconds), deadline=Deadline(deadline_seconds))


class DeadlineExceeded(NessieError, FixedTextError):
    """The whole run passed its deadline."""


def tag_name(run_id: str) -> str:
    """The tag of a run: ``run-`` and the run ID, which is letters, digits, dashes and underscores, at most 96 characters."""
    if RUN_ID.fullmatch(run_id) is None:
        raise TagError("the run ID must be 1 to 96 letters, digits, dashes and underscores, starting with a letter or a digit")
    return f"{RUN_TAG_PREFIX}{run_id}"


def pinned(reference: str) -> tuple[str, str]:
    """The name and the commit hash of a reference that is given as ``name@hash``. A reference that is not given so is a ``NessieError``: a read names the
    commit that it is for."""
    name, at, held = reference.partition("@")
    if not name or not at or HASH.fullmatch(held) is None:
        raise NessieError("a reference is read at a name and a commit hash of 64 lower-case hexadecimal digits")
    return name, held


class EntryRefused(NessieError):
    """An entry of a listing is not of the checked form (``checked_entries``). None of the listing's entries is used."""


@dataclass(frozen=True)
class Listed:
    """One checked entry of a pinned listing: its key as components, its type, its content and, for a table, its metadata location and its snapshot ID
    (None for Nessie's no-snapshot value)."""

    key: tuple[str, ...]
    kind: str
    content: dict[str, Any]
    location: str | None = None
    snapshot_id: int | None = None


def entries(client: NessieClient, ref: str, at: str, kind: str = "BRANCH") -> list[Listed]:
    """Every entry, with its content, of the reference ``ref`` at the commit ``at``, checked whole before any is used.

    The listing is asked as ``ref@at`` with its content, and every page, an empty one included, must name exactly that reference of the type ``kind`` at that
    hash as its effective reference: a reply for another tag, branch or hash is a ``NessieError``. Every entry of every page is then checked
    (``checked_entries``) before the list is given, so no filter of a caller sees an unchecked entry.
    """
    pinned(f"{ref}@{at}")
    listed = paged(client, f"/trees/{quote(f'{ref}@{at}', safe='@')}/entries", "entries", {"content": "true"}, expected=Reference(kind, ref, at))
    return checked_entries(listed, f"{ref}@{at}")


def checked_entries(items: list[dict[str, Any]], reference: str) -> list[Listed]:
    """The entries of a listing, each checked: a type that Nessie names for a content, a content object of that same type (a namespace that holds a table
    content, or any other pair, is refused), a key of text components with none empty, kept as components, and no key twice, also not as two keys whose
    components join into one dotted name. A table needs a metadata location that is text and not empty and a snapshot ID that is a JSON integer, at least
    Nessie's no-snapshot value. Anything else is an ``EntryRefused``."""
    found: list[Listed] = []
    joined: set[str] = set()
    for item in items:
        key = entry_key(item)
        kind, content = item.get("type"), item.get("content")
        if not isinstance(kind, str) or kind not in CONTENT_TYPES or not isinstance(content, dict) or content.get("type") != kind:
            raise EntryRefused(f"the entry {'.'.join(key)} at {reference} has no content type, or a content of another type, in Nessie's answer")
        if ".".join(key) in joined:
            raise EntryRefused("Nessie answered with one key twice, or with two keys that read as one name")
        joined.add(".".join(key))
        found.append(listed_entry(key, kind, content, reference))
    return found


def listed_entry(key: tuple[str, ...], kind: str, content: dict[str, Any], reference: str) -> Listed:
    """The checked entry of one key: a table with its metadata location and snapshot ID, or any other content as it is."""
    if kind != TABLE_TYPE:
        return Listed(key, kind, content)
    table = ".".join(key)
    location = content.get("metadataLocation")
    if not isinstance(location, str) or not location:
        raise EntryRefused(f"the table {table} at {reference} has no metadata location in Nessie's answer")
    snapshot = content.get("snapshotId")
    if type(snapshot) is not int or snapshot < NO_SNAPSHOT:
        raise EntryRefused(f"the table {table} at {reference} has a snapshot ID that is not an integer or Nessie's no-snapshot value")
    return Listed(key, kind, content, location, None if snapshot == NO_SNAPSHOT else snapshot)


def tables_of(listed: list[Listed]) -> tuple[TableSnapshot, ...]:
    """The tables of a checked listing with their snapshot IDs and metadata files, in the order of their names."""
    found = [TableSnapshot(".".join(item.key), item.snapshot_id, item.location or "", item.key) for item in listed if item.kind == TABLE_TYPE]
    return tuple(sorted(found, key=lambda item: item.table))


def entry_key(entry: dict[str, Any]) -> tuple[str, ...]:
    """The components of the key of an entry, or ``NessieError`` when the entry has no name of one or more text elements, none of them empty."""
    elements = (entry.get("name") or {}).get("elements") if isinstance(entry.get("name"), dict) else None
    if not isinstance(elements, list) or not elements or not all(isinstance(item, str) and item for item in elements):
        raise EntryRefused("Nessie answered with a table entry that has no name made of text elements")
    return tuple(elements)


def inventory(entries: list[dict[str, Any]]) -> list[tuple[tuple[str, ...], dict[str, Any]]]:
    """Every entry of a listing with its key, each checked before any is used or left out: an object with a type that is text and not empty and a key of
    components (``entry_key``). A key that is there twice, or two keys whose components join into one dotted name, are a ``NessieError``: no entry is read
    as the last of its name, and no key of one component stands for a key of two."""
    found: list[tuple[tuple[str, ...], dict[str, Any]]] = []
    joined: set[str] = set()
    for entry in entries:
        kind = entry.get("type") if isinstance(entry, dict) else None
        if not isinstance(kind, str) or not kind:
            raise NessieError("Nessie answered with an entry that has no type")
        key = entry_key(entry)
        if ".".join(key) in joined:
            raise NessieError("Nessie answered with one key twice, or with two keys that read as one name")
        joined.add(".".join(key))
        found.append((key, entry))
    return found


def reference_items(client: NessieClient) -> dict[str, tuple[str, str]]:
    """Every reference of the repository as {name: (type, hash)}, from every page. Each item must name a type that is BRANCH or TAG, a name that is text and not
    empty, and a hash of 64 lower-case hexadecimal digits, and no name may be there twice: any other item is a ``NessieError``."""
    found: dict[str, tuple[str, str]] = {}
    for item in paged(client, "/trees", "references"):
        kind, name, held = json_value(item, str, "type"), json_value(item, str, "name"), json_value(item, str, "hash")
        if kind not in ("BRANCH", "TAG") or not name or held is None or HASH.fullmatch(held) is None or name in found:
            raise NessieError("Nessie listed a reference that has no type, name and hash of the form, or one name twice")
        found[name] = (kind, held)
    return found


def list_references(client: NessieClient, kind: str) -> dict[str, str]:
    """Every reference of the type ``kind`` (``TAG`` or ``BRANCH``) with the hash it points to. Every reference of the listing is checked
    (``reference_items``): any reference not of that form is a ``NessieError``, never a value turned into text."""
    return {name: held for name, (found, held) in reference_items(client).items() if found == kind}


def list_tags(client: NessieClient) -> dict[str, str]:
    """Every tag of the repository with the hash it points to."""
    return list_references(client, "TAG")


def table_snapshots(client: NessieClient, reference: str) -> tuple[TableSnapshot, ...]:
    """The Iceberg tables at the head of ``reference`` with the snapshot ID and metadata file that Nessie holds for each, in the order of their names.

    A ``reference`` that is given as ``name@hash``, a branch and its commit, is read at that commit through ``entries``: every page must name that branch at
    that hash, and every entry is checked before any table is taken from it. A bare name is read once for its head, and its listing is asked at that hash:
    every page must name that reference, its type, its name and its hash, and its entries are checked by ``inventory``.

    Every table entry must carry its content, with a metadata location that is non-empty text and a snapshot ID that is an integer. Nessie's explicit
    no-snapshot value, ``-1``, is recorded as None. Anything else is a ``NessieError`` that names the table: no incomplete entry is passed on as a verified one.
    """
    if "@" in reference:
        return tables_of(entries(client, *pinned(reference)))
    head = client.reference(reference)
    path = f"/trees/{quote(f'{reference}@{head.hash}', safe='@')}/entries"
    found = []
    for key, entry in inventory(paged(client, path, "entries", {"content": "true"}, expected=head)):
        if json_value(entry, str, "type") != TABLE_TYPE:
            continue
        table = ".".join(key)
        if json_value(entry, dict, "content") is None:
            raise NessieError(f"the table {table} at {reference} has no content in Nessie's answer")
        location = json_value(entry, str, "content", "metadataLocation")
        if not location:
            raise NessieError(f"the table {table} at {reference} has no metadata location in Nessie's answer")
        snapshot = json_value(entry, int, "content", "snapshotId")
        if snapshot is None or snapshot < NO_SNAPSHOT:
            raise NessieError(f"the table {table} at {reference} has a snapshot ID that is not an integer or Nessie's no-snapshot value")
        found.append(TableSnapshot(table, None if snapshot == NO_SNAPSHOT else snapshot, location, key))
    return tuple(sorted(found, key=lambda item: item.table))


def default_branch(client: NessieClient) -> str:
    """The default branch that Nessie's configuration names. It is the trunk of every tag, and a command never takes another one from its arguments."""
    name = json_value(client.config(), str, "defaultBranch")
    if not name:
        raise NessieError("Nessie's configuration answer names no default branch")
    return name


def require_on_trunk(client: NessieClient, trunk: str, merged_hash: str, verified: Reference | None = None) -> None:
    """Prove that ``merged_hash`` is a commit in the log of the branch ``trunk``, or raise ``NotOnTrunk``. ``verified`` is the head of the trunk that the caller
    has already read and checked: it is used as it is and the trunk is not read again. Without it, the trunk is read once, and its reply must be a branch of
    that name at a hash.

    Nessie makes a tag at any commit that exists, on any branch, so it accepts a hash from a branch that was never merged. The proof is the log of the trunk
    read from that head (``history``): the head itself is proved by the log too, so an empty trunk, or one at the hash of an empty history, is refused.
    """
    reference = verified if verified is not None else client.reference(trunk)
    if reference.kind != "BRANCH":
        raise NotOnTrunk(f"{trunk} is a {reference.kind.lower()}, not a branch: a run's tag is made on a hash of the trunk")
    if reference.name != trunk or HASH.fullmatch(reference.hash) is None:
        raise NessieError(f"the head of {trunk} is not a branch of that name at a commit hash")
    if not reaches(client, trunk, reference.hash, merged_hash):
        refusal = NotOnTrunk(f"{merged_hash} is not in the history of {trunk}: only a hash that was merged into {trunk} is tagged")
        raise refusal.coded(Refusal.HASH_NOT_ON_TRUNK)


@dataclass(frozen=True)
class Commit:
    hash: str
    parent: str


def empty_history_hash(client: NessieClient) -> str:
    """The hash that Nessie's configuration names for an empty history (``noAncestorHash``): the parent of a first commit, and never a commit itself."""
    held = json_value(client.config(), str, "noAncestorHash")
    if held is None or HASH.fullmatch(held) is None:
        raise NessieError("Nessie's configuration answer holds no hash of an empty history")
    return held


def verified_head(client: NessieClient, branch: str) -> str:
    """The head of the branch ``branch``, read once: the reply must be a branch of that name at a commit hash, or the call is a ``NessieError``."""
    found = client.reference(branch)
    if found.kind != "BRANCH":
        raise NessieError("a branch that a proof starts from is not a branch")
    return found.hash


def history(client: NessieClient, ref: str, head: str) -> Iterator[Commit]:
    """The commits of the log of the branch ``ref`` from ``head``, a head that the caller read and verified, newest first, each as one chain of parents.

    The log is read by the client's ``log_entries`` as ``ref@head`` with no filter, in pages of ``PAGE_SIZE``: each page is checked whole, its token
    included, and as a chain before any of its commits is given, so the first commit is ``head`` and each later one, across pages, the parent that the one
    before it named. Nessie 0.110.1 reads a continuation from the hash in its token, not from the pinned one, and names no reference in a log page, so the
    chain is the proof that each page is of this log. The hash of an empty history is no commit: a head at it, an entry that names it and an empty log are a
    ``NessieError``, as are a broken chain, a page or a token that the client refuses and more than ``MAX_PAGES`` pages.
    """
    empty = empty_history_hash(client)
    if HASH.fullmatch(head) is None or head == empty:
        raise NessieError(f"the head of {ref} that a proof starts from is not a commit")
    for entry in log_entries(client, ref, head, page_size=PAGE_SIZE, max_pages=MAX_PAGES):
        commit = Commit(entry["commitMeta"]["hash"], entry["parentCommitHash"])
        if commit.hash == empty:
            raise OtherAnswer(OTHER_LOG)
        yield commit


def reaches(client: NessieClient, ref: str, head: str, wanted: str) -> bool:
    """Whether ``wanted`` is a commit of the log of the branch ``ref`` from its verified ``head`` (``history``). A match counts only after its page was checked
    whole; a log that is not of the checked form is a ``NessieError`` and never an answer."""
    return any(commit.hash == wanted for commit in history(client, ref, head))


def prepare_tag(client: NessieClient, run_id: str, merged_hash: str, trunk: str | None = None) -> TagResult:
    """Make every Nessie read that the tag needs, and create nothing: the names, the default branch, the proof that the hash is in its log and the tables.

    The result holds the tables read at the exact merged hash, so the record that will be published is known before the tag is created. ``created`` is False.
    """
    name = tag_name(run_id)
    if HASH.fullmatch(merged_hash) is None:
        raise TagError("the hash must be 64 lower-case hexadecimal digits")
    default = default_branch(client)
    if trunk is not None and trunk != default:
        raise TrunkNotDefault("the trunk argument is not Nessie's default branch: a run's tag is made on a hash of the default branch")
    require_on_trunk(client, default, merged_hash)
    return TagResult(run_id, name, merged_hash, default, False, table_snapshots(client, f"{default}@{merged_hash}"))


def check_existing(existing: Reference, prepared: TagResult) -> None:
    """Refuse a reference of the tag's name that is not a tag at the prepared hash."""
    if existing.kind != "TAG" or existing.hash != prepared.hash:
        raise TagConflict(f"{prepared.tag} already exists as a {existing.kind.lower()} at {existing.hash}, not at {prepared.hash}: a run's tag never moves")


def find_tag(client: NessieClient, prepared: TagResult) -> Reference | None:
    """The tag of the prepared name when it exists at the prepared hash, None when Nessie says that there is none (``absent``: status 404 with its code
    ``REFERENCE_NOT_FOUND``), and ``TagConflict`` for anything else of that name. Any other refusal, a 404 of another form too, is raised."""
    try:
        existing = client.reference(prepared.tag)
    except NessieError as error:
        if not absent(error, REFERENCE_NOT_FOUND):
            raise
        return None
    check_existing(existing, prepared)
    return existing


def post_tag(client: NessieClient, prepared: TagResult) -> bool:
    """Create the prepared tag. True when this call made it, False when a tag of that name appeared first (a race the caller then judges).

    Nessie's answer to the call is checked by the client (a tag of that name at the prepared hash) and no read follows it: the call is the last operation on
    Nessie, so the publish of the record is the only step that can still fail after the tag is made. An answer of another tag is refused with the prepared
    tag and hash named, values of the request only, so an operator knows which name to look up.
    """
    try:
        client.create_tag(prepared.tag, prepared.hash, prepared.trunk)
    except NessieConflict:
        return False
    except NessieError as error:
        if str(error) != OTHER_CREATION:
            raise
        raise OtherAnswer(f"{prepared.tag} was sent for creation at {prepared.hash}: {OTHER_CREATION}") from None
    return True


def create_tag(client: NessieClient, prepared: TagResult) -> TagResult:
    """Make the prepared tag, or find it where it must be. A tag of that name at that hash stays, and one at another hash is refused."""
    made = False
    if find_tag(client, prepared) is None:
        made = post_tag(client, prepared)
        if not made:
            check_existing(client.reference(prepared.tag), prepared)
    return replace(prepared, created=made)


def tag_run(client: NessieClient, run_id: str, merged_hash: str, trunk: str | None = None) -> TagResult:
    """Tag ``merged_hash``, a hash in the history of Nessie's default branch, for ``run_id``: every read first, then the tag.

    A tag of that name at that hash stays, and one at another hash is refused. The trunk is the default branch that Nessie's configuration names, read first.
    ``trunk``, when given, only asserts it: another branch is refused before any other call.
    """
    return create_tag(client, prepare_tag(client, run_id, merged_hash, trunk))


def read_record(folder: Path) -> dict[str, Any] | None:
    """The record in ``folder``, or None when there is none. Anything at the record's path that is not a regular file, a link included, is refused.

    The path is examined with ``lstat``, which does not follow a link, so a dangling link or a link to a good record is not taken for an absent or good one.
    """
    target = folder / RECORD_NAME
    try:
        mode = os.lstat(target).st_mode
    except FileNotFoundError:
        return None
    except OSError as error:
        raise TagConflict(f"{target} cannot be examined ({type(error).__name__}): no tag was made") from error
    if not stat.S_ISREG(mode):
        raise TagConflict(f"{target} is not a regular file (it is a link, a folder or another kind of file): no tag was made")
    try:
        held = json.loads(target.read_text())
    except (OSError, ValueError) as error:
        raise TagConflict(f"{target} exists and cannot be read as JSON ({type(error).__name__}): no tag was made") from error
    if not isinstance(held, dict):
        raise TagConflict(f"{target} does not hold a JSON object: no tag was made")
    return held


def same_record(left: Any, right: Any) -> bool:
    """Whether two parsed JSON values are equal type for type: a Boolean is never an integer, an integer is never a float, and a list is never a tuple."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(same_record(left[key], right[key]) for key in left)
    if isinstance(left, list):
        return len(left) == len(right) and all(same_record(one, other) for one, other in zip(left, right, strict=True))
    return bool(left == right)


def judge_record(held: dict[str, Any] | None, folder: Path, run_id: str, tag: str, merged_hash: str) -> None:
    """Refuse a record that is not this run's at this hash. This is the cheap check that runs before any call to Nessie."""
    if held is not None and not same_record([held.get("run_id"), held.get("tag"), held.get("hash")], [run_id, tag, merged_hash]):
        refusal = TagConflict(f"{folder / RECORD_NAME} records {held.get('tag')} at {held.get('hash')}, not {tag} at {merged_hash}: no tag was made")
        raise refusal.coded(Refusal.RECORD_OTHER_RUN)


def tag_and_record(client: NessieClient, run_id: str, merged_hash: str, folder: Path, trunk: str | None = None) -> tuple[TagResult, bool]:
    """Check everything, prepare the record, then tag, then publish. Returns the result and whether the record was written now.

    The order: the record's path and its run, tag and hash (no call to Nessie yet); every Nessie read, including the tables at the exact merged hash; the whole
    record that would be published against an existing one, which must be equal type for type; the staging file of the record, made and synced in the run
    folder, so that every failure of the folder comes first; the look for an existing tag; and then the create call, the last operation on Nessie. After it the
    only step left is the atomic no-replace publish of the prepared file. Any failure from the create call on, a deadline included, prints only its one row;
    its exception says that the tag is left in place (or, when the create call itself did not answer, that it may have been made) and names no tag.
    A staging file that is left over is removed.
    """
    held = read_record(folder)
    judge_record(held, folder, run_id, tag_name(run_id), merged_hash)
    prepared = prepare_tag(client, run_id, merged_hash, trunk)
    record = version_record(prepared)
    if held is not None and not same_record(held, record):
        raise TagConflict(f"{folder / RECORD_NAME} does not equal the record of {prepared.tag} at {merged_hash} that Nessie's tables give: no tag was made")
    staging = stage_record(folder, record)
    stage, made = "before", False
    try:
        if find_tag(client, prepared) is None:
            stage = "posting"
            made = post_tag(client, prepared)
            if not made:
                stage = "before"
                check_existing(client.reference(prepared.tag), prepared)
        stage = "after"
        result = replace(prepared, created=made)
        return result, publish_record(staging, folder, record, result.tag, result.hash)
    except Exception as error:
        if stage == "before":
            raise
        raise RecordNotPublished(not_published_advice(stage, made=made)) from error
    finally:
        with contextlib.suppress(OSError):
            Path(staging).unlink(missing_ok=True)


def not_published_advice(stage: str, *, made: bool) -> str:
    """The constant advice of ``RecordNotPublished``: what the operator must know about the tag when the record could not be published."""
    if made:
        left = "the run's tag was made and is left in place"
    elif stage == "posting":
        left = "the run's tag may have been made and is left in place if it was"
    else:
        left = "the run's tag was already in place"
    return f"RecordNotPublished: the record could not be published; {left}"


def version_record(result: TagResult) -> dict[str, Any]:
    """The record of a run's data version: the tag, the hash and each table's snapshot ID."""
    return {
        "run_id": result.run_id,
        "tag": result.tag,
        "hash": result.hash,
        "trunk": result.trunk,
        "tables": [{"table": item.table, "snapshot_id": item.snapshot_id, "metadata_location": item.metadata_location} for item in result.tables],
    }


def stage_record(folder: Path, record: dict[str, Any]) -> str:
    """Write ``record`` whole into a staging file of ``folder``, synced, and return its path. The folder is made when it is absent.

    Every failure of the folder or of the write is a ``TagConflict`` that says no tag was made, and leaves no staging file.
    """
    staging = ""
    try:
        folder.mkdir(parents=True, exist_ok=True)
        descriptor, staging = tempfile.mkstemp(prefix=".writing_", dir=folder)
        with os.fdopen(descriptor, "w") as handle:
            handle.write(json.dumps(record, indent=2) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(staging, 0o644)
    except OSError as error:
        if staging:
            Path(staging).unlink(missing_ok=True)
        raise TagConflict(f"the run folder cannot be written ({type(error).__name__}): no tag was made") from error
    return staging


def publish_record(staging: str, folder: Path, record: dict[str, Any], tag: str, merged_hash: str) -> bool:
    """Publish the staged file as the run's record with ``os.link``, which fails when the name exists and never replaces a file.

    Returns False when the folder already holds this very record, compared type for type, and refuses one that holds another. A second writer that got past its
    own checks at the same time meets the first one's record and compares the whole of it.
    """
    target = folder / RECORD_NAME
    try:
        os.link(staging, target)
    except FileExistsError:
        try:
            held = json.loads(target.read_text())
        except (OSError, ValueError) as error:
            raise TagConflict(f"{target} exists and cannot be read as JSON ({type(error).__name__}): it is not replaced") from error
        if same_record(held, record):
            return False
        raise TagConflict(
            f"{target} already records {tag} at {held.get('hash') if isinstance(held, dict) else None}, not at {merged_hash}: it is kept"
        ) from None
    return True


def write_version_record(folder: Path, result: TagResult) -> bool:
    """Stage and publish the record of ``result`` in ``folder``. Returns False when the folder already holds this very record."""
    record = version_record(result)
    staging = stage_record(folder, record)
    try:
        return publish_record(staging, folder, record, result.tag, result.hash)
    finally:
        Path(staging).unlink(missing_ok=True)


@operator_command
def main(argv: list[str] | None = None) -> int:
    """Tag a run's merged hash and record it. Exit 0 when the tag and the record are as asked, 1 when Nessie or a record refuses, 2 for bad input."""
    parser = QuietParser(prog="scripts.stack.tags", description="Tag a run's merged hash and write the tag, hash and snapshot IDs into its run folder.")
    commands = parser.add_subparsers(dest="command", required=True)
    tag = commands.add_parser("tag")
    tag.add_argument("--run-id", required=True)
    tag.add_argument("--hash", required=True, help="the hash that the merge of the run's branch returned")
    tag.add_argument("--run-folder", required=True, type=Path)
    tag.add_argument("--trunk", default=None, help="an assertion: Nessie's default branch, which is always the trunk, must be this one")
    tag.add_argument("--deadline-seconds", type=float, default=DEFAULT_DEADLINE_SECONDS, help="one finite deadline for the whole run")
    arguments = parser.parse_args(argv)
    uri = os.environ.get("NESSIE_URI", "")
    if not uri:
        advise("NESSIE_URI is not set: it names Nessie's API, such as http://nessie:19120/api/v2\n")
        return 2
    try:
        tag_name(arguments.run_id)
    except TagError:
        return show("tags_usage_run_id")
    if HASH.fullmatch(arguments.hash) is None:
        return show("tags_usage_hash")
    if not math.isfinite(arguments.deadline_seconds) or not 0 < arguments.deadline_seconds <= MAX_DEADLINE_SECONDS:
        return show("the_deadline_must_be_a_finite")

    def expire(signal_number: int, frame: FrameType | None) -> None:
        raise DeadlineExceeded("the run passed its deadline and was stopped")

    previous = signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, arguments.deadline_seconds)
    try:
        result, written = tag_and_record(TagClient(uri, arguments.deadline_seconds), arguments.run_id, arguments.hash, arguments.run_folder, arguments.trunk)
    except NessieError as error:
        return show_error(error)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
    word = "tagged" if result.created or written else "unchanged"
    sys.stdout.write(f"{word}: {result.tag} is at {result.hash} with {len(result.tables)} tables, recorded in {arguments.run_folder / RECORD_NAME}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
