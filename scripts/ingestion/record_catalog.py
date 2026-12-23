"""The catalog calls of the record load, over the project's Nessie client (``scripts.stack.nessie``).

The load branch and each attempt's scratch branch are created at an exact hash of ``main``, and the load branch is then assigned to the scratch branch's checked
head on the condition of its expected hash (``assignReferenceV2``). A table's snapshot on a branch is the ``snapshotId`` of its Iceberg table content, read from
the content of the key ``raw_records.<table>`` at the branch's head; the snapshot -1, which Iceberg gives a table with no snapshot, is none. Iceberg writes its
Spark session's application ID on each commit to Nessie, as the commit property ``app-id`` (``allProperties`` of a log entry), so the load can require that
every commit above the hash its branch was made at is its job's own (measured on Iceberg 1.12.0 and Nessie 0.110.1 by the acceptance run).

Every answer that the load reads is read through a closed shape. A history is read at the head that the caller read (``name@hash``) by the client's
``log_entries``: a page must hold a list of log entries, each with a ``commitMeta`` that holds a text ``message`` and a commit hash and a
``parentCommitHash``, and a token that the client's ``next_token`` takes, and the commits must be one chain of parents from the head across the pages. A page
of any other shape, or a log of another head, cannot show that a commit is absent or present, so the scan refuses it (``cannot establish absence``).
The tables of a branch are read at the hash of its head, read once:
every page of the listing of entries (the client's ``listed_ids``) and every content answer (the client's ``content``) must name that branch at that hash,
each content must hold the content ID that the listing named, and an entries answer or a content answer of another shape is refused as well.
A reference is absent only by Nessie's own whole refusal of status 404 that names ``REFERENCE_NOT_FOUND`` (``absent``): a 404 whose body is not whole
JSON, or that names another code, is an error. No message holds a value of an answer.

A branch is deleted through the typed form of Nessie's API: ``DELETE /api/v2/trees/{name}@{hash}?type=BRANCH``. The query parameter ``type`` is the
"optional expected type of the reference being deleted" of ``deleteReferenceV2`` in ``api/model/src/main/java/org/projectnessie/api/v2/http/HttpTreeApi.java``
of ``projectnessie/nessie`` at the tag ``nessie-0.110.1``, the pinned version. A tag of the name is then refused by the call (status 400, measured on
the pinned server by the acceptance run), and nothing is deleted.

No failure of Nessie reaches a message as Nessie's own text: every call of this adapter that fails becomes ``catalog_error: <operation> failed``, and the
original exception is not chained (``from None``), because Nessie's answer can hold text that a caller or a proxy put there.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from scripts.ingestion.record_definitions import MAIN_BRANCH, NAMESPACE
from scripts.ingestion.record_load import BRANCH_KIND, BranchExists, BranchMoved, FixedLoadError, RefState, manifest_line, recorded_manifest
from scripts.stack.nessie import (
    REFERENCE_NOT_FOUND,
    TOO_MANY_PAGES,
    NessieClient,
    NessieConflict,
    NessieError,
    OtherAnswer,
    PageRefused,
    Reference,
    absent,
    log_entries,
)

BAD_REQUEST = 400
HISTORY_PAGE = 100
HISTORY_LIMIT = 5000
HASH = re.compile(r"[0-9a-f]{64}")
WRITER_PROPERTY = "app-id"


def writers_of(meta: Any) -> Any:
    """The application IDs that a log entry's commit carries, as Nessie gives them, or None when it has no such property."""
    properties = meta.get("allProperties") if isinstance(meta, dict) else None
    return properties.get(WRITER_PROPERTY) if isinstance(properties, dict) else None


def has_message(entry: dict[str, Any]) -> bool:
    """Whether a log entry's ``commitMeta`` holds a text ``message``, which the scan reads."""
    meta = entry.get("commitMeta")
    return isinstance(meta, dict) and type(meta.get("message")) is str


def not_established(what: str) -> FixedLoadError:
    return FixedLoadError(f"cannot establish absence: {what}")


class CatalogError(FixedLoadError):
    """A call to the catalog failed. The message is the fixed code ``catalog_error`` and the name of the operation, never a word of Nessie's answer."""


def catalog_error(operation: str) -> CatalogError:
    return CatalogError(f"catalog_error: {operation} failed")


class NessieCatalog:
    def __init__(self, client: NessieClient) -> None:
        self.client = client

    def read_reference(self, name: str, operation: str) -> Reference | None:
        """The one place a reference answer is read: None when there is no such reference, else the reference, which must be the one that was asked for.

        The client holds the answer to exactly ``name``, a kind of ``BRANCH`` or ``TAG`` and a hash of 64 lower case hexadecimal digits. Any other answer is
        ``catalog_error: <operation> failed``. For the ownership check (``reference``) that is before any write: no copy, settings change,
        sync or delete follows from it. It is not so for the read of ``main`` (``head``) that makes a new branch: the load makes it after it has deleted an
        owned leftover and cleared its entry, so an answer for ``main`` that is refused there leaves that deletion done.
        """
        try:
            found: Reference | None = self.client.reference(name)
        except NessieError as error:
            # Only Nessie's own whole refusal that names the missing reference is absence: a malformed or other 404 is an error.
            if absent(error, REFERENCE_NOT_FOUND):
                return None
            found = None
        # Raised after the handler, so no answer of Nessie is chained to the fixed error.
        if found is None:
            raise catalog_error(operation) from None
        return found

    def head(self, branch: str) -> str:
        """The hash that the branch points to. A reference that is not there, or is a tag, is ``catalog_error``."""
        found = self.read_reference(branch, "head")
        if found is None or found.kind != BRANCH_KIND:
            raise catalog_error("head")
        return found.hash

    def reference(self, name: str) -> RefState | None:
        """The kind and the hash of the reference ``name``, or None when there is none. A tag and a branch of one name are told apart by the kind."""
        found = self.read_reference(name, "reference")
        return None if found is None else RefState(found.kind, found.hash)

    def create_branch(self, branch: str, at: str) -> str:
        """Create the branch at exactly the hash ``at`` of main and return the hash it was made at.

        Raise ``BranchExists`` when the name is taken, and ``catalog_error`` when Nessie answers with another branch or hash than the one that was asked for.
        """
        if HASH.fullmatch(at) is None:
            raise ValueError("a branch is made at a hash of 64 lower case hexadecimal digits")
        try:
            return self.client.create_reference(BRANCH_KIND, branch, Reference(BRANCH_KIND, MAIN_BRANCH, at)).hash
        except NessieConflict:
            raise BranchExists("the branch exists") from None
        except NessieError:
            raise catalog_error("create_branch") from None

    def delete_branch(self, branch: str, head: str) -> None:
        """Delete the reference of the name, expected to be a branch, at exactly ``head``, through the typed form of the call.

        ``BranchMoved`` when it is at another hash; a branch that is already gone is not an error. A reference of another kind is refused by Nessie with status
        400 (``BAD_REQUEST``, "Expected reference type", measured on the pinned server) and nothing is deleted: that is a ``LoadError`` that says so, only for
        a whole refusal (a body that is strict JSON of an object). A 400 with any other body may follow a delete that was done, so its outcome stays unresolved
        (``catalog_error``).
        """
        try:
            self.client.delete_reference(branch, head, BRANCH_KIND)
        except NessieConflict:
            raise BranchMoved("the branch is no longer at the head that was read: it is refused and not deleted") from None
        except NessieError as error:
            if error.status == BAD_REQUEST and error.whole:
                raise FixedLoadError("the reference is not a branch: it is refused and not deleted") from None
            if not absent(error, REFERENCE_NOT_FOUND):
                raise catalog_error("delete_branch") from None

    def assign_branch(self, branch: str, expected_head: str, source: str, source_head: str) -> None:
        """Point the branch at exactly the commit ``source_head`` of the branch ``source`` while it is at ``expected_head``. Nessie makes no commit.

        ``BranchMoved`` when the branch is at another hash, and it is unchanged then; ``catalog_error`` when Nessie answers with another branch or hash.
        """
        try:
            self.client.assign_branch(branch, expected_head, Reference(BRANCH_KIND, source, source_head))
        except NessieConflict:
            raise BranchMoved("the branch is no longer at the head that it was made at: it is not assigned") from None
        except NessieError:
            raise catalog_error("assign_branch") from None

    def history(self, name: str, head: str, found: Callable[[str, str, Any], bool], what: str) -> bool:
        """Read the log of ``name`` from the commit ``head`` that the caller read through the client's ``log_entries``, newest first, for at most
        ``HISTORY_LIMIT`` commits, and return whether ``found(hash, message, writers)`` held for one, where ``writers`` is what ``writers_of`` reads. The scan
        stops at the first commit that holds, and a page is checked whole first, its token included, so a match never stands on a page that is refused.

        A history that ends inside the scan without one is False. A page that ``log_entries`` refuses (its form, a text ``message`` included, or its token), a
        log that is not one chain of parents from ``head`` (an empty log of a commit too), or a history that is longer than the scan and holds none inside it,
        raises ``LoadError`` (``cannot establish absence``): none proves an absence or a presence. A call that failed is ``catalog_error``.
        """
        pages = -(-HISTORY_LIMIT // HISTORY_PAGE)
        longer = f"{what} is longer than the {HISTORY_LIMIT} commits that are scanned"
        try:
            for number, entry in enumerate(log_entries(self.client, name, head, page_size=HISTORY_PAGE, max_pages=pages, form=has_message)):
                if number >= HISTORY_LIMIT:
                    raise not_established(longer)
                meta = entry["commitMeta"]
                if found(meta["hash"], meta["message"], writers_of(meta)):
                    return True
        except OtherAnswer:
            raise not_established(f"{what} is not one chain of parents from the head that was read") from None
        except PageRefused as refused:
            raise not_established(longer if str(refused) == TOO_MANY_PAGES else f"{what} gave a page that is not whole") from None
        except NessieError:
            raise catalog_error("history") from None
        return False

    def has_recorded_manifest(self, sha256: str) -> bool:
        """Whether any commit on main carries the ``records-manifest`` line for this manifest.

        The history is read through ``history`` from the head of main, read once: an absence is claimed only when it ended inside the scan and every page was
        well formed and of that head's log.
        """
        manifest_line(sha256)
        head = self.head(MAIN_BRANCH)
        return self.history(MAIN_BRANCH, head, lambda _commit, message, _writers: recorded_manifest(message) == sha256, f"the history of {MAIN_BRANCH}")

    def descends_from(self, branch: str, ancestor: str) -> bool:
        """Whether the commit ``ancestor`` is the head of the branch or in its history. False only when the whole history was read and does not hold it."""
        if HASH.fullmatch(ancestor) is None:
            raise ValueError("an ancestor is a hash of 64 lower case hexadecimal digits")
        head = self.head(branch)
        if head == ancestor:
            return True
        return self.history(branch, head, lambda commit, _message, _writers: commit == ancestor, "the history of the branch")

    def written_only_by(self, branch: str, head: str, base: str, writer: str) -> bool:
        """Whether the branch's history from ``head``, read at that commit, reaches ``base``, and every commit above ``base`` carries exactly the application
        ID ``writer``.

        False for a history that ends before ``base`` or holds a commit above it of another or of no writer. A page of another shape, a log that is not one
        chain of parents from ``head``, or a history longer than the scan before ``base``, raises ``LoadError``.
        """
        if HASH.fullmatch(head) is None or HASH.fullmatch(base) is None:
            raise ValueError("a head and a base are hashes of 64 lower case hexadecimal digits")
        only = False

        def ends(commit: str, _message: str, writers: Any) -> bool:
            nonlocal only
            if commit == base:
                only = True
                return True
            return bool(writers != [writer])

        self.history(branch, head, ends, "the history of the branch")
        return only

    def snapshot_ids(self, branch: str) -> dict[str, int]:
        """The snapshot of each Iceberg table of the raw namespace at the head of the branch, by table name. A table with no snapshot, which its content shows
        by no ``snapshotId`` or by a negative one (Iceberg's -1), is not listed.

        The head is read once, and every page of the listing and every content is read at its hash and must name the branch at it, and each content the ID
        that the listing named. An answer that is not in the documented shape, or that names another reference or content, is refused.
        """
        head = Reference(BRANCH_KIND, branch, self.head(branch))
        found: dict[str, int] = {}
        for key, content_id in sorted(self.keys_at(head).items()):
            try:
                content = self.client.content(head, key, content_id)
            except NessieError:
                raise catalog_error("contents") from None
            if content.get("type") != "ICEBERG_TABLE":
                continue
            snapshot = content.get("snapshotId")
            if "snapshotId" not in content:
                continue
            if type(snapshot) is not int:
                raise FixedLoadError("Nessie's content answer holds a snapshot that is not a whole number")
            if snapshot < 0:
                continue
            found[key.partition(".")[2]] = snapshot
        return found

    def table_keys(self, branch: str) -> list[str]:
        """The keys of the raw namespace's tables at the head of the branch, read once, as dotted names (``keys_at``)."""
        return sorted(self.keys_at(Reference(BRANCH_KIND, branch, self.head(branch))))

    def keys_at(self, head: Reference) -> dict[str, str]:
        """The keys of the raw namespace's tables at the branch ``head``, as dotted names, with the content ID that the listing names for each, from every
        page of its listing (the client's ``listed_ids``): a page that names another reference, holds an entry of another form or leaves the listing
        unfinished is no complete list, so it is never read as no tables."""
        try:
            listed = self.client.listed_ids(head)
        except NessieError:
            raise catalog_error("entries") from None
        keys: dict[str, str] = {}
        for key, content_id in listed.items():
            namespace, _, table = key.partition(".")
            if namespace == NAMESPACE and table and "." not in table:
                keys[key] = content_id
        return keys
