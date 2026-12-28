"""The one data cache of the runners' pinned public inputs: the two published tables and the development case files of the fixed sample.

The cache is one folder, on any machine: the setting ``VITALDB_DATA_CACHE`` names it, and with no setting it is
``~/.cache/healthcare-surgical-risk-streaming/vitaldb`` under the user's own home. It holds each file under its SHA-256 only (``sha256/<hex>``), and only
the explicit fill command writes it: ``python -m tests.fast.data_cache fill [CASE ...]`` (``DataCache.fill``) reads each pinned file from the publisher's
public bucket through ``scripts.sample.publisher`` (unsigned, with a deadline, with no AWS setting of the caller) into a new folder of its own, checks its size
and SHA-256 there, and links it under its digest name with a call that refuses a name that is there. A run never writes, renames, deletes or cleans anything
in the cache and never judges its state: ``DataCache.stage`` copies each pinned file that the run needs from ``sha256/<hex>`` into the run's own folder, in
the runners' layout (``clinical_data.csv``, ``lab_data.csv`` and ``vital_files/NNNN.vital``), and checks size and SHA-256 on the copy. Any error at any
step, and a copy that is not the pinned file, is a miss: the run downloads that file into its own folder and checks it there. A run's cleanup removes only
its own folder. The pins are the tracked ``release.json`` (the two tables, held to the release validator of ``scripts.sample.candidates``) and
``candidates.tsv`` (the case files) that every other reader of these files uses: this module holds no hash of its own.

Failure modes (written before the code), each with the rule that closes it:

1. The cache sits in a place that comes and goes. Closed: ``configured_folder`` refuses an agent scratch folder, a temporary folder, the repository (and the
   main checkout of a worktree), by the path as given and as resolved, also through ``..``, and a relative path. The setting is resolved with every lookup
   checked (``resolved``): only "not found" is absence, and any other error of a lookup is an error, never a path. A run whose setting is refused has no
   cache (``run_cache`` of its placement): every file is a miss; the fill refuses such a setting with one fixed text and exit 1 (``place``). A setting that
   cannot be resolved refuses the run and the fill alike (mode 11).
2. A hash table of its own drifts from the release, or two pins of one table or of one case give the first or the last one, or a case's row names the key of
   another case. Closed: ``real_pin`` reads the tracked files through the release validator and the candidate validator (one row for each case, its key the
   key of that case), takes the one row of the asked case, refuses a name that they do not pin, and a pin file that is missing, unreadable or not valid is one
   fixed refusal that names no path.
3. The fill: a short, changed or stand-in download gets a name, a failed or interrupted one leaves something in the cache, or a name that is there is
   replaced. Closed: each download goes to a new folder of the fill's own (a random ``.fill-`` name, made private inside the block that removes it, so an
   interrupt at once after its ``mkdir`` removes it too; a name that its ``mkdir`` did not make is never removed), is checked there, and only then gets its
   digest name by ``os.link``, which refuses a name that is there. A name that is there and pinned is not read again; one with other bytes, or that is not a
   regular file, is refused and kept as it is. A folder of the fill's own that cannot be removed adds the fixed notice ``NOT_REMOVED`` to the failure that
   ended the fill (the command prints each on its own line and exits 1), or to an interrupt as its note.
4. The fill writes behind a link or into a folder whose name differs only in letter case. Closed: a setting whose own path is a link, a cache or
   ``sha256`` folder that is a link or not a
   folder refuses the fill before any read, the listing of the cache folder must give ``sha256`` by that exact name, and a state that cannot be read refuses.
   Only a folder that the fill's own ``mkdir`` made gets a mode (0755).
5. A run writes or cleans the cache, or reads an error as absence or as a pass. Closed: a run only opens a cache file for reading (``O_NOFOLLOW``, so a link
   is a miss; ``O_NONBLOCK``, so a pipe never blocks) and reads at most one byte more than the pin's size from it; it reads no state or identity of the cache,
   so no such answer can pass it. Its check is the size and SHA-256 of its own copy, read back from the run folder: a folder, a pipe or any other kind at the
   digest name gives no pinned copy. Every error of the open, the read or the copy, a cache or ``sha256`` path that is missing or not a folder, a case variant
   of a folder and a copy that is not the pinned file are one answer: a miss, and a download into the run folder.
6. A run's file is bound into a container whose user cannot read it, or a folder check reads an error as readable. Closed: the run's copies get mode 0644 and
   the folders that the run makes 0755. ``spark_can_read`` applies the Linux rule to the Spark user of the containers (uid and gid 10100) with and without the
   file's group among its groups, as a service can add a group; ``spark_can_read_folder`` reads every listing and every kind in full, and any error is a no.
7. A test-set case file is read, or a case number is shown. Closed: only the candidates of development patients are pinned (``is_development_candidate``, the
   rule of the frozen split, not the slot label), and a refusal is one of the fixed texts below.
8. A message shows a folder, a key, a hash or a case. Closed: ``DataCacheError`` holds one of the fixed texts of ``REASONS`` and nothing else.
9. A file that the owner names for a run is written, or the owner's input makes the cache needed. Closed: the cache holds no rule about paths. A runner takes
   the owner's input first and stages only what the owner did not name.
10. An error is read as absence by a question such as ``exists`` or ``is_dir``. Closed: the cache code asks no such question (a fast test scans this source),
    and ``state`` (``lstat``) gives absence only for ``FileNotFoundError``.
11. A run or the fill writes in a place that lies inside the cache, or holds it. Closed by one placement check, ``place``: it resolves the folder that the
    setting names (also a refused one, and the default under the home folder when the setting is unset, the one home lookup of a run whose inputs the owner
    names), the temporary root (found as ``tempfile`` names it, with no write probe: ``temporary_root``) and ``runs/`` with every lookup checked, and compares
    them both ways (``overlap``): by path, by the device and inode of the folders that are there, and by each name below those, where names that differ only in
    letter case are one on a volume that does not tell them apart (``case_insensitive``). So a link, a ``..`` or a letter-case alias, also of a folder that is
    not there yet, cannot hide an overlap. Any lookup error refuses; the check is never skipped. Every runner and the fill start through one entry point,
    ``started``, which runs it first and turns any placement refusal (also one that the run raises later) into fixed lines and exit 1, never a traceback;
    ``minimal_run`` starts through it, and a fast source scan refuses a runner whose ``main`` does not. A Ctrl-C before the body of a run, and at any later
    point of the fill, is one fixed line and exit 1 too.
12. A write or a removal goes to a place that the check did not look at: made before it (also while a runner is imported), after a second check that fails,
    through a link, by a path that was built in another way, or by a placement that the check did not make. Closed: only ``place`` makes a ``Placement``,
    computed once and reused by every later step of the run (``reused``, which looks nothing up). Every write of the runner and cache modules takes its path
    from it (``Placement.write_path``, or ``write_path`` for the placement that admitted the folder): the path as it is named, before any link is followed,
    must be in its ``runs/`` folder, its temporary root or a folder that it admitted (a run folder, a scratch folder, a folder that the owner names for
    downloads: ``writable_folder``), and no name from there down may be a link. A folder is never admitted by a path through a link in an admitted folder
    (``linked_inside``), and a path with a ``..`` name is refused before that check. Every removal takes its path the same way (``removal_path``: the name
    itself may be a link, which a removal takes away and never follows). A run, its teardown and its save remove only a folder that the same run placed and
    admitted: the shared cleaner takes a recorded folder only through the placement of its own run's registry and only when that placement admitted exactly
    that folder, and a folder that an earlier or interrupted run recorded is left, named in the run's record (``left_for_owner``, the one report that
    ``run_minimal.leftover_report`` builds at the finalization from the folder entries of the registries that the run started or found, each named only
    by its registry's token and its basename, in the form of a scratch folder of the project) for the owner to remove by hand. What a save removes it decides
    by the creation journal of its own run alone (``CREATED``, rules D-N4.5 to D-N4.8): every file and folder that the save layer, the registry's scratch
    folders and the minimal finalization make is journaled after the exclusive create that made it returned, with its resolved path (one form), its device
    and inode and the token of its run (``create_file``, ``make_folder``, ``journal``), and never a name that the run did not make: no write adopts a file,
    and an existing file is written again only when this run journaled it or it lies in a folder that this run made. ``leave`` takes the run's entries off
    the journal, so a later run of the process meets them as foreign (``PRESENT``). A withheld save removes the entries of its run that are still there with
    that identity, deepest first and never through a link, and a folder that the run made whole, with what a started program wrote in it (a link inside
    stays); it gives the entries that it could not remove (``remove_created``), every caller checks that list, and a save that cannot remove all writes no
    record (``LEFT_BEHIND``). It reads no other registry and removes nothing outside a folder that the run made but what the run journaled.
    A verdict file is made only by an
    exclusive create (``publish``: one link that refuses a name that is there), and a name that the run did not make is never replaced (``PRESENT``). The fill's
    placement admits the cache folder and the folders above it only. A cache with no placement neither fills nor stages. A fast source scan fails on a write
    or a removal of those modules whose path does not come from one of these calls, also when it cannot find the path.
    ``stage_configured`` stages only into a folder that a placed run made, from the cache of that placement, never from a second reading of the setting, and
    ``DataCache.stage`` looks at the run folder and every target before its first write and refuses a run folder that overlaps its cache or the folder that
    the setting names, also a refused one.
13. A Ctrl-C at any point of the fill's own folder leaves that folder, or removes a name that it did not make. Closed: SIGINT is held (``HeldInterrupts``)
    from before the ``mkdir`` until the cleanup has ended or reported, the download alone excepted. In the main thread one handler stays set for the whole
    hold: it only notes a Ctrl-C, and raises only while the download is open, at most once, so no edge of the download can let a second Ctrl-C into the
    cleanup; a Ctrl-C that was held is raised when the hold ends. The command reads a Ctrl-C as its fixed line ``INTERRUPTED`` (with ``NOT_REMOVED`` when its
    folder stayed), exit 1 and no traceback.
14. A folder that one run admitted, or a file that it journaled, is still the run's for a later run of the same process. Closed: the admissions and the journal
    entries of a start end with it (``leave``). A save that prints or is made blocked after its run ended admits its own folder again, and has its own run's
    entries again, by its own placement, for that work only (``readmitted``).

Left behind: a folder of a fill that a kill cut off (``.fill-*``), which no run reads and no fill touches; the owner removes it.
Out of scope, by the project's test-runner threat model: another process that fills the same folder at the same moment.
"""

from __future__ import annotations

import contextlib
import ctypes
import dataclasses
import errno
import os
import re
import secrets
import shutil
import signal
import stat
import sys
import tempfile
import threading
import unicodedata
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, Protocol

from scripts.ingestion.closed import parse_json
from scripts.ingestion.notice import ClosedError, Subject
from scripts.project_config import ROOT
from scripts.sample import publisher
from scripts.sample.candidates import (
    CANDIDATES_FILE,
    RELEASE_FILE,
    Candidate,
    candidate_problems,
    case_key,
    is_development_candidate,
    read_candidates,
    read_text,
    release_problems,
)

ENVIRONMENT_VARIABLE = "VITALDB_DATA_CACHE"
DEFAULT_PARTS = (".cache", "healthcare-surgical-risk-streaming", "vitaldb")
CLINICAL = "clinical_data.csv"
LAB = "lab_data.csv"
TABLE_KEYS = {CLINICAL: publisher.CLINICAL_KEY, LAB: publisher.LAB_KEY}
SHA_FOLDER = "sha256"
FILL_PREFIX = ".fill-"
DIGEST = re.compile(r"[0-9a-f]{64}")
FROM_CACHE, DOWNLOADED = "cache", "download"
FOLDER, FILE, OTHER = "folder", "file", "other"
FOLDER_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
READ_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
COPY_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
BLOCK_BYTES = 1 << 20
SPARK_UID = SPARK_GID = 10100
RECORDING = re.compile(r"vital_files/([0-9]{4,})\.vital")
TEMPORARY_ROOTS = tuple(Path(os.sep, *parts) for parts in (("tmp",), ("var", "tmp"), ("var", "folders")))
# The settings and the platform folders that ``tempfile`` reads for its temporary folder, in its order.
TEMPORARY_VARIABLES = ("TMPDIR", "TEMP", "TMP")
PLATFORM_TEMPORARY = tuple(Path(os.sep, *parts) for parts in (("tmp",), ("var", "tmp"), ("usr", "tmp")))
INTERRUPT = {signal.SIGINT}
SCRATCH_PART = re.compile(r"scratchpad|claude-[0-9]+")

REFUSED_FOLDER = "the data cache folder is not allowed: name an absolute folder of your own, not a scratch folder, a temporary folder or the repository"
LINK = "the data cache folder or its sha256 folder is a link: name the folder by its own path and remove the link"
NOT_PINNED = "a file that the data cache was asked for is not a pinned input of the development data"
DIFFERENT = "a file of the data cache is not the pinned file: remove it and run the fill again"
NOT_A_FILE = "a name of the data cache is not of its kind (a folder where a folder is needed, a regular file where a file is): remove it and run again"
FETCH_FAILED = "a pinned file could not be read from the publisher or written"
DOWNLOAD_DIFFERENT = "a file read from the publisher is not the pinned file"
EXISTS = "a name of the data cache appeared while the fill ran and was kept as it is: run the fill again"
PIN_UNREADABLE = "the tracked pins of the data cache cannot be read or are not valid: run the project's fast checks"
NOT_REMOVED = "the fill could not remove its own folder in the data cache, manual cleanup needed: remove the .fill- folder by hand"
UNREADABLE = "a folder or a name of the data cache cannot be read, or its name differs from sha256 only in letter case: look at it and run the fill again"
OVERLAP = "a run's folder and the data cache folder lie one inside the other, or their places cannot be looked up: keep the data cache apart from every run"
INTERRUPTED = "the fill was interrupted"
STOPPED = "the run was stopped before its placement check ended: nothing was written"
PRESENT = "a file of the run folder was there before the run and the run did not write it: nothing was replaced or removed; remove it by hand and run again"
NOT_ADMITTED = "a write was refused: its place is not one that the placement check admitted, or goes through a link"
LEFT_BEHIND = "the run is withheld and files that it wrote could not be removed, so no record is written: remove the run folder by hand"
UNCOMPARED = "a place could not be compared with a folder by its path and its device and inode, so it is refused: look at both and run again"
FILLED = "the data cache holds the pinned files"
USAGE = "usage: python -m tests.fast.data_cache fill [CASE ...], each a case number of the development data"
REASONS = (
    REFUSED_FOLDER,
    LINK,
    NOT_PINNED,
    DIFFERENT,
    NOT_A_FILE,
    FETCH_FAILED,
    DOWNLOAD_DIFFERENT,
    EXISTS,
    PIN_UNREADABLE,
    NOT_REMOVED,
    UNREADABLE,
    OVERLAP,
    INTERRUPTED,
    NOT_ADMITTED,
    PRESENT,
    LEFT_BEHIND,
    UNCOMPARED,
)


class Status(Protocol):
    @property
    def st_mode(self) -> int: ...
    @property
    def st_uid(self) -> int: ...
    @property
    def st_gid(self) -> int: ...


def can_read(status: Status, uid: int, gids: set[int]) -> bool:
    """Whether the user ``uid`` with the groups ``gids`` reads a file, or lists a folder, under the Linux rule: the owner's bits when it owns it, else the
    group's bits when it is in the group, else the other bits. A folder needs read and execute."""
    shift = 6 if status.st_uid == uid else 3 if status.st_gid in gids else 0
    needed = 0o5 if stat.S_ISDIR(status.st_mode) else 0o4
    return (status.st_mode >> shift) & needed == needed


def spark_can_read(status: Status) -> bool:
    """Whether the Spark user of the containers reads the file, or lists the folder, whether or not its service adds the file's group to its groups."""
    return all(can_read(status, SPARK_UID, gids) for gids in ({SPARK_GID}, {SPARK_GID, status.st_gid}))


def spark_can_read_folder(folder: Path) -> bool:
    """Whether the Spark user of the containers lists ``folder`` and every folder in it and reads every file in it, at every depth (``spark_can_read``). Every
    listing is read in full with the kind of each entry (``kinds``): a link in it, a name that is neither a file nor a folder and any error are a no."""

    def readable(path: Path) -> bool:
        status = os.lstat(path)
        if not spark_can_read(status):
            return False
        if stat.S_ISREG(status.st_mode):
            return True
        if not stat.S_ISDIR(status.st_mode):
            return False
        names = kinds(path)
        return all(kind != OTHER and readable(path / name) for name, kind in names.items())

    try:
        return stat.S_ISDIR(os.lstat(folder).st_mode) and readable(folder)
    except OSError:
        return False


class DataCacheError(RuntimeError):
    """A refusal of the data cache. Its text is one of ``REASONS``: it names no folder, key, hash or case. ``earlier`` are the fixed texts of the failures
    that came before it in the same call, and ``reasons`` gives them all in order, ``reason`` last."""

    def __init__(self, reason: str, *earlier: str) -> None:
        if any(text not in REASONS for text in (*earlier, reason)):
            raise ValueError("a data cache refusal is one of the fixed texts")
        super().__init__(reason)
        self.reason = reason
        self.reasons = (*earlier, reason)


@dataclass(frozen=True, slots=True)
class Pin:
    key: str
    size_bytes: int
    sha256: str


def recording(case: int) -> str:
    """The name, in the cache, of the case file of a case."""
    return f"vital_files/{case:04d}.vital"


def release_tables() -> dict[str, dict[str, Any]]:
    """The two tables of the release pin by key, after the release validator of the candidate code accepted the whole pin. Any failure is one fixed refusal."""
    try:
        release = parse_json(read_text(RELEASE_FILE, Subject.RELEASE_PIN), Subject.RELEASE_PIN)
        if release_problems(release):
            raise DataCacheError(PIN_UNREADABLE)
        return {table["key"]: table for table in release["tables"]}
    except publisher.PublisherError, ClosedError, OSError, ValueError, KeyError, TypeError:
        raise DataCacheError(PIN_UNREADABLE) from None


def candidate_rows() -> list[Candidate]:
    """The rows of the candidate file after the candidate validator accepted them all (one row for each case, its key the key of that case), or one fixed
    refusal when the file cannot be read or is not valid."""
    try:
        rows = read_candidates(CANDIDATES_FILE)
    except publisher.PublisherError, ClosedError, OSError, ValueError:
        raise DataCacheError(PIN_UNREADABLE) from None
    if candidate_problems(rows):
        raise DataCacheError(PIN_UNREADABLE)
    return rows


def real_pin(relative: str) -> Pin:
    """The pin of a file of the cache, from the tracked release and candidate files, or a refusal when they do not pin the name, are not valid, or the case is a
    test case. A case is admitted by its patient (the rule of the frozen split) and never by its slot label alone."""
    if relative in TABLE_KEYS:
        table = release_tables().get(TABLE_KEYS[relative])
        if table is None:
            raise DataCacheError(PIN_UNREADABLE)
        return Pin(TABLE_KEYS[relative], table["size_bytes"], table["sha256"])
    found = RECORDING.fullmatch(relative)
    if found is not None and recording(case := int(found.group(1))) == relative:
        rows = [item for item in candidate_rows() if item.case == case]
        if len(rows) > 1 or any(item.key != case_key(case) for item in rows):
            raise DataCacheError(PIN_UNREADABLE)
        if rows and is_development_candidate(rows[0]) and not rows[0].slot.endswith("_test"):
            return Pin(rows[0].key, rows[0].size_bytes, rows[0].sha256)
    raise DataCacheError(NOT_PINNED)


def fetch_pinned(key: str, target: Path) -> None:
    """Read one pinned key through the publisher code: a table by ``download_key``, a case file by ``download_case_file``."""
    if key in publisher.KEY_READS:
        publisher.download_key(key, target)
    else:
        publisher.download_case_file(key, target)


def temporary_root() -> Path:
    """The temporary folder that ``tempfile`` names first, found with no write probe: ``tempfile.tempdir`` when it is set, else the first of ``TMPDIR``,
    ``TEMP`` and ``TMP`` that is set, else the first platform folder that is there, else the working folder. ``place`` checks it and the run makes its
    scratch folders only in it."""
    if tempfile.tempdir is not None:
        return Path(os.fsdecode(tempfile.tempdir))
    for name in TEMPORARY_VARIABLES:
        if given := os.environ.get(name):
            return Path(given)
    for folder in PLATFORM_TEMPORARY:
        if identity(folder) is not None:
            return folder
    return Path.cwd()


def refused_roots() -> tuple[Path, ...]:
    """The places that the cache is never in and never holds: the temporary folders of the system, the temporary root, the repository and, for a worktree,
    the main checkout that holds it. ``overlap`` compares each with the cache."""
    roots = [*TEMPORARY_ROOTS, temporary_root(), ROOT]
    if ROOT.parent.name == ".worktrees":
        roots.append(ROOT.parent.parent)
    return tuple(dict.fromkeys(roots))


def inside(path: Path, root: Path) -> bool:
    return path == root or root in path.parents


def resolved(path: Path) -> Path:
    """``path`` with each link and ``..`` resolved. A name that is not there is kept as it is; any other error of a lookup, a link loop too, raises
    ``OSError``."""
    return Path(os.path.realpath(path, strict=os.path.ALLOW_MISSING))


def named_folder(environ: Mapping[str, str] | None = None, home: Path | None = None) -> Path:
    """The folder that the setting names, resolved with every lookup checked: ``VITALDB_DATA_CACHE`` (a relative one against the working folder), or the
    default under the home folder when it is unset. A lookup error raises ``OSError``; a refused setting still names its folder."""
    given = (os.environ if environ is None else environ).get(ENVIRONMENT_VARIABLE, "")
    return resolved(Path(given) if given else (Path.home() if home is None else home).joinpath(*DEFAULT_PARTS))


def configured_folder(environ: Mapping[str, str] | None = None, home: Path | None = None, refused: Sequence[Path] | None = None) -> Path:
    """The cache folder: ``VITALDB_DATA_CACHE``, or the default under the home folder, resolved with every lookup checked. A relative path, an agent scratch
    path, or one that overlaps a refused place (``overlap``: in it or holding it, by path or identity) is a refusal; a lookup error raises ``OSError``."""
    given = (os.environ if environ is None else environ).get(ENVIRONMENT_VARIABLE, "")
    if given and not Path(given).is_absolute():
        raise DataCacheError(REFUSED_FOLDER)
    folder = named_folder(environ, home)
    roots = refused_roots() if refused is None else tuple(refused)
    if any(SCRATCH_PART.search(part) for part in (*Path(given).parts, *folder.parts)) or any(overlap(folder, root) for root in roots):
        raise DataCacheError(REFUSED_FOLDER)
    return folder


def digest_of(pin: Pin) -> str:
    """The digest name of a pin in the cache: its SHA-256 as 64 lowercase hexadecimal digits, or a refusal."""
    if not isinstance(pin.sha256, str) or DIGEST.fullmatch(pin.sha256) is None:
        raise DataCacheError(PIN_UNREADABLE)
    return pin.sha256


class DataCache:
    """The pinned files of one folder (``None``: no cache, every file a miss). ``fill`` is the only writer of the folder; ``stage`` is the run's reader.
    ``pin_for`` and ``fetch`` are the real ones (``real_pin``, ``fetch_pinned``, looked up when the cache is made) in every runner and stand-ins in the
    tests."""

    def __init__(
        self,
        folder: Path | None,
        pin_for: Callable[[str], Pin] | None = None,
        fetch: Callable[[str, Path], None] | None = None,
        placement: Placement | None = None,
    ) -> None:
        self.folder = folder
        # The one placement by which ``fill`` and ``stage`` write: with none, neither writes.
        self.writes = placement
        self.pin_for = real_pin if pin_for is None else pin_for
        self.fetch = fetch_pinned if fetch is None else fetch
        self.left = False

    def pins(self, relatives: Sequence[str]) -> dict[str, Pin]:
        """The pin of each named file, once each, every one read and checked before anything is read or written."""
        pins = {relative: self.pin_for(relative) for relative in dict.fromkeys(relatives)}
        for pin in pins.values():
            digest_of(pin)
        return pins

    def fill(self, *relatives: str) -> list[str]:
        """Make each named file present under its digest name and give the names that this fill downloaded, or raise a ``DataCacheError``. A name that is
        there is checked and kept; nothing of a failed or interrupted download is left."""
        if self.folder is None:
            raise DataCacheError(REFUSED_FOLDER)
        if self.writes is None:
            raise DataCacheError(NOT_ADMITTED)
        pins = self.pins(relatives)
        shelf = self.make_shelf(self.writes, self.folder)
        fetched = []
        for relative, pin in pins.items():
            if not self.held(shelf / digest_of(pin), pin):
                self.fetch_into(self.writes, self.folder, shelf / digest_of(pin), pin)
                fetched.append(relative)
        return fetched

    @staticmethod
    def make_shelf(writes: Placement, folder: Path) -> Path:
        """The ``sha256`` folder of the cache, made when it is not there. The cache folder and that folder must be real folders, and the cache folder's listing
        must give ``sha256`` by that exact name. Only a folder that this call's ``mkdir`` made gets mode 0755."""
        shelf = folder / SHA_FOLDER
        try:
            os.makedirs(writes.write_path(folder.parent), exist_ok=True)
            for path in (folder, shelf):
                if state(path) is None:
                    try:
                        os.mkdir(writes.write_path(path), 0o755)
                    except FileExistsError:
                        pass
                    else:
                        set_mode(path, 0o755)
                status = os.lstat(path)
                if stat.S_ISLNK(status.st_mode):
                    raise DataCacheError(LINK)
                if not stat.S_ISDIR(status.st_mode):
                    raise DataCacheError(NOT_A_FILE)
            listed = SHA_FOLDER in os.listdir(folder)
        except OSError:
            raise DataCacheError(UNREADABLE) from None
        if not listed:
            raise DataCacheError(UNREADABLE)
        return shelf

    @staticmethod
    def held(target: Path, pin: Pin) -> bool:
        """Whether the digest name is there and holds the pinned file. Only "not found" is absent; a state or bytes that cannot be read refuse, and a name that
        is not a regular file or holds other bytes is refused and kept as it is."""
        try:
            status = state(target)
            if status is None:
                return False
            if not stat.S_ISREG(status.st_mode):
                raise DataCacheError(NOT_A_FILE)
            same = matches(target, pin)
        except OSError:
            raise DataCacheError(UNREADABLE) from None
        if not same:
            raise DataCacheError(DIFFERENT)
        return True

    def fetch_into(self, writes: Placement, folder: Path, target: Path, pin: Pin) -> None:
        """Read one file into a new folder of this fill's own in the cache folder, check its size and SHA-256 there, and link it under its digest name with a
        call that refuses a name that is there. SIGINT is held (``HeldInterrupts``) from before the folder's ``mkdir`` until its cleanup has ended, and is let
        through only while the download runs. So a Ctrl-C at any point either lets the cleanup remove the folder or, when the removal fails, sets ``left``
        (``NOT_REMOVED``), and it then ends the fill (``KeyboardInterrupt``); a name that the ``mkdir`` did not make is never removed."""
        own = folder / f"{FILL_PREFIX}{secrets.token_hex(16)}"
        made = False
        held = HeldInterrupts()
        try:
            with held:
                try:
                    try:
                        os.mkdir(writes.write_path(own), 0o700)
                    except OSError:
                        raise DataCacheError(FETCH_FAILED) from None
                    made = True
                    self.link_checked(writes, own / "download", target, pin, held)
                finally:
                    if made:
                        self.clean_up(writes, own, held)
        finally:
            if held.pending:
                raise KeyboardInterrupt

    def clean_up(self, writes: Placement, own: Path, held: HeldInterrupts) -> None:
        """Remove the fill's own folder with SIGINT blocked; when that fails, set ``left`` and add ``NOT_REMOVED`` to what ended the fill (a refusal, or a note
        on any other exception)."""
        held.block()
        if removed_folder(writes, own):
            return
        self.left = True
        ended = sys.exception()
        if ended is None:
            raise DataCacheError(NOT_REMOVED)
        if isinstance(ended, DataCacheError):
            raise DataCacheError(NOT_REMOVED, *ended.reasons) from None
        ended.add_note(NOT_REMOVED)

    def link_checked(self, writes: Placement, path: Path, target: Path, pin: Pin, held: HeldInterrupts) -> None:
        """Read the pinned file to ``path`` (the one step in which a Ctrl-C is let through, ``held.download``), check it, and link it under ``target`` with a
        call that refuses a name that is there."""
        try:
            held.download(lambda: self.fetch(pin.key, writes.write_path(path)))
        except publisher.PublisherError, OSError, KeyError:
            raise DataCacheError(FETCH_FAILED) from None
        try:
            if not stat.S_ISREG(os.lstat(path).st_mode) or not matches(path, pin):
                raise DataCacheError(DOWNLOAD_DIFFERENT)
            os.chmod(writes.write_path(path), 0o644)
            os.link(writes.write_path(path), writes.write_path(target))
        except FileExistsError:
            raise DataCacheError(EXISTS) from None
        except OSError:
            raise DataCacheError(FETCH_FAILED) from None

    def stage(self, run_folder: Path, *relatives: str) -> dict[str, str]:
        """Put each named file, checked, at its relative path in ``run_folder`` and say where each came from (``FROM_CACHE`` or ``DOWNLOADED``), or raise a
        ``DataCacheError`` when a pin refuses, there is no placement, the run folder overlaps the cache or the folder that the setting names (also a refused
        one), the run folder or a target is not a place that the placement admits, or a download fails or is not the pinned file. The run folder and every
        target are looked at as they are named, before any link is followed and before the first write. Nothing in the cache folder is written, renamed or
        removed."""
        pins = self.pins(relatives)
        writes = self.writes
        if writes is None:
            raise DataCacheError(NOT_ADMITTED)
        for cache in (writes.named, self.folder):
            apart(cache, run_folder)
        for path in (run_folder, *(run_folder / relative for relative in pins)):
            writes.write_path(path)
        came = {}
        for relative, pin in pins.items():
            target = run_folder / relative
            try:
                make_run_folders(writes, run_folder, target.parent)
            except OSError:
                raise DataCacheError(FETCH_FAILED) from None
            came[relative] = FROM_CACHE if self.copied(writes, pin, target) else self.downloaded(writes, pin, target)
        return came

    def copied(self, writes: Placement, pin: Pin, target: Path) -> bool:
        """Copy the cache's ``sha256/<hex>`` file of the pin to ``target`` (a new name in the run folder) and say whether the copy, read back from ``target``,
        is the pinned file. Any error is a no, and a copy that is not the pinned file is removed."""
        if self.folder is None:
            return False
        made = False
        try:
            source = os.open(self.folder / SHA_FOLDER / digest_of(pin), READ_FLAGS)
            try:
                copy = os.open(writes.write_path(target), COPY_FLAGS, 0o644)
                made = True
                journal(target, os.fstat(copy), writes)
                try:
                    copy_bytes(source, copy, pin.size_bytes + 1)
                    os.fchmod(copy, 0o644)
                finally:
                    os.close(copy)
            finally:
                os.close(source)
            if matches(target, pin):
                return True
        except OSError:
            pass
        if made:
            try:
                os.unlink(writes.removal_path(target))
            except OSError:
                raise DataCacheError(FETCH_FAILED) from None
            forget(target, writes)
        return False

    def downloaded(self, writes: Placement, pin: Pin, target: Path) -> str:
        """Read the pinned file from the publisher to ``target`` in the run folder and check it there."""
        try:
            # The name is made empty, exclusively and journaled, before the publisher's program writes it; what that program leaves there is claimed after it.
            descriptor = os.open(writes.write_path(target), COPY_FLAGS, 0o644)
            try:
                journal(target, os.fstat(descriptor), writes)
            finally:
                os.close(descriptor)
            try:
                self.fetch(pin.key, writes.write_path(target))
            finally:
                with contextlib.suppress(OSError):
                    claim(target, writes)
            same = stat.S_ISREG(os.lstat(target).st_mode) and matches(target, pin)
        except publisher.PublisherError, OSError, KeyError:
            raise DataCacheError(FETCH_FAILED) from None
        if not same:
            raise DataCacheError(DOWNLOAD_DIFFERENT)
        try:
            os.chmod(writes.write_path(target), 0o644)
        except OSError:
            raise DataCacheError(FETCH_FAILED) from None
        return DOWNLOADED


def copy_bytes(source: int, target: int, limit: int) -> None:
    """Copy at most ``limit`` bytes from one descriptor to another, every block written in whole."""
    left = limit
    while left > 0 and (block := os.read(source, min(BLOCK_BYTES, left))):
        left -= len(block)
        view = memoryview(block)
        while view:
            view = view[os.write(target, view) :]


def make_run_folders(writes: Placement, run_folder: Path, folder: Path) -> None:
    """Make ``run_folder`` and each folder of it down to ``folder``, one name at a time; only a folder that this call made gets mode 0755, so that the Spark
    user of a container can list it through a mount."""
    for depth in range(len(run_folder.parts), len(folder.parts) + 1):
        path = Path(*folder.parts[:depth])
        try:
            os.mkdir(writes.write_path(path), 0o755)
        except FileExistsError:
            continue
        journal_folder(path, writes)
        set_mode(path, 0o755)


def removed_folder(writes: Placement, folder: Path) -> bool:
    """Remove a folder that this fill made, and say whether it is gone: a folder that is not there (an interrupt came before its ``mkdir``) is gone. A
    removal that the placement refuses leaves it."""
    try:
        shutil.rmtree(writes.removal_path(folder))
    except FileNotFoundError:
        return True
    except OSError, DataCacheError:
        return False
    return True


def identity(path: Path) -> tuple[int, int] | None:
    """The device and inode of ``path``, looked up through links, or None when nothing is there. Any other error raises ``OSError``."""
    try:
        status = os.stat(path)
    except FileNotFoundError:
        return None
    return status.st_dev, status.st_ino


def folded(name: str) -> str:
    return unicodedata.normalize("NFD", name).casefold()


def case_insensitive(folder: Path) -> bool:
    """Whether the volume of ``folder`` (a resolved folder that is there) does not tell letter cases apart, asked without a write: a name on the way to it on
    that volume is looked up with its cases swapped and gives the same device and inode. With no name to ask with, the answer is yes, which refuses more. A
    lookup error raises ``OSError``."""
    device = os.stat(folder).st_dev
    for each in (folder, *folder.parents):
        if each == each.parent or os.stat(each.parent).st_dev != device:
            break
        swapped = each.name.swapcase()
        if swapped != each.name:
            return identity(each.parent / swapped) == identity(each)
    return True


def same_name(first: str, second: str, folder: Path) -> bool:
    """Whether two names below ``folder`` name one thing: the same, or equal under case folding where the volume does not tell them apart."""
    return first == second or (folded(first) == folded(second) and case_insensitive(folder))


def holds(outer: Path, inner: Path) -> bool:
    """Whether the resolved ``inner`` is the resolved ``outer`` or lies in it: by path, or by the device and inode of the deepest part of ``outer`` that is
    there and then by each name of ``outer`` below it (``same_name``), so that a folder that is not there yet cannot hide under another letter case."""
    if inside(inner, outer):
        return True
    there = next((each for each in (outer, *outer.parents) if identity(each) is not None), None)
    if there is None:
        return False
    wanted, names = identity(there), outer.relative_to(there).parts
    for each in (inner, *inner.parents):
        if identity(each) != wanted:
            continue
        below = inner.relative_to(each).parts[: len(names)]
        if len(below) == len(names) and all(same_name(one, two, there) for one, two in zip(names, below, strict=True)):
            return True
    return False


def overlap(first: Path, second: Path) -> bool:
    """Whether two places lie one inside the other (or are one): both resolved with every lookup checked (``resolved``) and compared both ways (``holds``), so
    a link, a ``..`` or a letter-case alias cannot hide it. A lookup error raises ``OSError``."""
    one, two = resolved(first), resolved(second)
    return holds(one, two) or holds(two, one)


def lies_in(path: Path, folder: Path) -> bool:
    """Whether ``path`` is ``folder`` or lies in it, both resolved with every lookup checked (``resolved``) and compared by path and then by device and inode
    (``holds``), so that a link, a ``..`` or a letter-case alias cannot hide it: the one check of a runner whether a source lies inside the repository or
    another folder. A lookup error, of a resolution or of an identity, is no answer and never "not inside": it refuses (``UNCOMPARED``), and so does the
    caller that asked."""
    try:
        return holds(resolved(folder), resolved(path))
    except OSError, RuntimeError, ValueError:
        raise DataCacheError(UNCOMPARED) from None


def checked_folder(path: Path) -> Path:
    """``path`` resolved with every lookup checked, which must be a folder that is there: a missing one, or one that is not a folder, raises ``OSError``."""
    found = resolved(path)
    if not stat.S_ISDIR(os.stat(found).st_mode):
        raise NotADirectoryError(errno.ENOTDIR, "not a folder")
    return found


def apart(folder: Path | None, run_folder: Path) -> None:
    """A refusal (``OVERLAP``) when the run folder overlaps ``folder`` or a lookup fails. No folder is apart from every run. It gives no path back: a write
    takes the run folder as it is named."""
    try:
        clash = folder is not None and overlap(run_folder, folder)
    except OSError, RuntimeError, ValueError:
        raise DataCacheError(OVERLAP) from None
    if clash:
        raise DataCacheError(OVERLAP)


def linked_below(folder: Path, names: Sequence[str]) -> bool:
    """Whether a name from ``folder`` down along ``names`` is a link, as far as the names are there. A state that cannot be read raises ``OSError``."""
    path = folder
    for name in names:
        path = path / name
        status = state(path)
        if status is None:
            return False
        if stat.S_ISLNK(status.st_mode):
            return True
    return False


def in_folders(path: Path, folders: Sequence[Path]) -> bool:
    """Whether ``path`` is one of ``folders`` or lies in one, with no link from that folder down. A path that is under none by name may name one through a link
    above it: the first part of it that is that folder (device and inode), and is no link itself, then stands for the folder. A lookup that fails raises
    ``OSError``."""
    named = [folder for folder in folders if inside(path, folder)]
    if named:
        return all(not linked_below(folder.parent, (folder.name, *path.relative_to(folder).parts)) for folder in named)
    for folder in folders:
        wanted = identity(folder)
        if wanted is None:
            continue
        at = next((each for each in reversed((path, *path.parents)) if identity(each) == wanted), None)
        if at is not None and not linked_below(at.parent, (at.name, *path.relative_to(at).parts)):
            return True
    return False


def linked_inside(path: Path, folders: Sequence[Path]) -> bool:
    """Whether the lookup of ``path``, name by name as it is given, meets a link whose own name lies in one of ``folders`` or is one of them, as far as the
    names are there. The caller refuses a path with a ``..`` name first (``Placement.admit``). A link above every folder is not met. A state that cannot be
    read raises ``OSError``."""
    given = path.absolute()
    for each in reversed((given, *given.parents)):
        status = state(each)
        if status is None:
            return False
        if stat.S_ISLNK(status.st_mode):
            where = resolved(each.parent) / each.name
            if any(holds(folder, where) for folder in folders):
                return True
    return False


@dataclass(frozen=True, slots=True)
class Placement:
    """Where a run or the fill may write, as ``place`` checked it: the resolved folder that the cache setting names (``named``, also a refused one), the cache
    of a run (``cache``: ``named`` when the setting is allowed, else None), the resolved temporary root, the resolved ``runs/`` folder of a run and the
    ``runs/`` folder as it was asked for (``asked``). A run writes in ``runs``, in the temporary root and in the folders that it admitted (``added``); the fill
    (``fill``) writes in ``named``, in the folders above it and nowhere else. ``write_path`` is the one way a write gets its path, ``removal_path`` the one
    way a removal does. ``found`` are the registries of earlier runs that the run loaded (``run_registry.kept_registry``), so that the one report of what a
    run leaves for its owner names their folders whatever fails later. Only ``place`` makes one."""

    named: Path
    cache: Path | None
    temporary: Path
    runs: Path | None
    fill: bool = False
    asked: Path | None = None
    added: list[Path] = field(default_factory=list, compare=False, repr=False)
    found: list[Any] = field(default_factory=list, compare=False, repr=False)
    # The token of the run that this placement belongs to: every entry of the creation journal holds it (rule D-N4.5). ``closed`` holds the entries of the
    # run after its start ended (``leave``), for the saves of that run only (``readmitted``).
    token: str = field(default_factory=lambda: secrets.token_hex(8), compare=False, repr=False)
    closed: list[Created] = field(default_factory=list, compare=False, repr=False)

    def folders(self) -> tuple[Path, ...]:
        if self.fill:
            return (self.named, *self.added)
        return tuple(folder for folder in (self.temporary, self.runs, *self.added) if folder is not None)

    def write_path(self, path: Path) -> Path:
        """``path``, when this placement admits it: an absolute path with no ``..``, in one of its folders with no link from that folder down
        (``in_folders``), or for the fill a folder above the cache folder. Anything else, and a lookup that fails, is a refusal (``NOT_ADMITTED``)."""
        given = Path(path)
        try:
            if given.is_absolute() and ".." not in given.parts and ((self.fill and given in self.named.parents) or in_folders(given, self.folders())):
                return given
        except OSError, ValueError:
            pass
        raise DataCacheError(NOT_ADMITTED)

    def removal_path(self, path: Path) -> Path:
        """``path``, when this placement may remove it: an absolute path with no ``..`` whose folder is in one of its folders with no link from that folder
        down. The name itself may be a link: a removal takes the link away and never follows it. Anything else, and a lookup that fails, is a refusal."""
        given = Path(path)
        try:
            if given.is_absolute() and ".." not in given.parts and in_folders(given.parent, self.folders()):
                return given
        except OSError, ValueError:
            pass
        raise DataCacheError(NOT_ADMITTED)

    def admit(self, root: Path, *, missing: bool = False) -> Path:
        """A further folder of the run (a scratch root, or with ``missing`` a folder that may not be there yet), checked as it is named before any link is
        followed (a path that meets a link in a folder of this placement is refused, ``NOT_ADMITTED``), then resolved and checked as ``place`` checks its
        places: apart from ``named``, and then admitted for writes. A path with a ``..`` name is refused first: the lookup that checks for a link stops at the
        first name that is not there, and the resolution that follows would collapse the ``..`` and follow a link that the check never met."""
        try:
            if ".." in Path(root).parts or linked_inside(Path(root), self.folders()):
                raise DataCacheError(NOT_ADMITTED)
            found = resolved(root) if missing else checked_folder(root)
            clash = overlap(found, self.named)
        except DataCacheError:
            raise
        except OSError, RuntimeError, ValueError:
            raise DataCacheError(OVERLAP) from None
        if clash:
            raise DataCacheError(OVERLAP)
        admit(found, self)
        return found


def linked_setting(home: Path | None) -> bool:
    """Whether the cache setting, or with no setting the default place under ``home``, is itself a link. A state that cannot be read raises ``OSError``."""
    given = os.environ.get(ENVIRONMENT_VARIABLE, "")
    status = state(Path(given) if given else (Path.home() if home is None else home).joinpath(*DEFAULT_PARTS))
    return status is not None and stat.S_ISLNK(status.st_mode)


def place(runs: Path | None = None, *, fill: bool = False) -> Placement:
    """The one placement check, before any write of a run (its folder under ``runs``, registry, scratch and staging) and of the fill. The folder that the
    setting names, the temporary root and ``runs`` (whose parent must be a folder that is there) are resolved with every lookup checked and must not overlap
    (``overlap``). A lookup error refuses (``OVERLAP``, or ``UNREADABLE`` for the fill); it is never skipped. The fill also refuses a setting that is not
    allowed (``REFUSED_FOLDER``) and a setting whose own path is a link (``LINK``)."""
    lookup = UNREADABLE if fill else OVERLAP
    try:
        home = None if os.environ.get(ENVIRONMENT_VARIABLE) else Path.home()
        named = named_folder(home=home)
        try:
            cache: Path | None = configured_folder(home=home)
        except DataCacheError:
            if fill:
                raise
            cache = None
        if fill and linked_setting(home):
            raise DataCacheError(LINK)
        temporary = checked_folder(temporary_root())
        folder_of_runs = None if runs is None else checked_folder(resolved(runs).parent) / resolved(runs).name
        clash = overlap(temporary, named) or (folder_of_runs is not None and overlap(folder_of_runs, named))
    except DataCacheError:
        raise
    except OSError, RuntimeError, ValueError:
        raise DataCacheError(lookup) from None
    if clash:
        raise DataCacheError(OVERLAP)
    return Placement(named, cache, temporary, folder_of_runs, fill=fill, asked=runs)


# The placement of each run whose body runs now, through ``started`` (a start inside a started body uses the outer one for the same ``runs/`` folder).
ACTIVE: list[Placement] = []


def started(body: Callable[[Placement], int], runs: Path, *, fill: bool = False, name: str = "") -> int:
    """The one entry point of every runner and of the fill (``minimal_run`` starts through it, and so does each runner that saves in another way). The
    placement check (``place``) runs first, before any write: a refusal or a lookup error ends the run with fixed lines on standard error and exit 1, and
    ``body`` does not run. A Ctrl-C before the body of a run, and at any point of the fill, ends the same way; a later Ctrl-C of a run is its body's to take.
    A placement refusal that ``body`` raises later (the check of a run folder, a write that is not admitted) ends it with its fixed lines too, never with a
    traceback. A start inside a started body for the same ``runs/`` folder uses the placement of the outer one, so a run is placed once. ``name`` (a run's
    slug), when given, starts each line as ``name: reason``."""
    depth = len(ACTIVE)
    entered = False
    try:
        try:
            placement = place(runs, fill=True) if fill else reused(ACTIVE[-1] if ACTIVE else None, runs)
            ACTIVE.append(placement)
            entered = True
            return body(placement)
        finally:
            leave(depth)
    except DataCacheError as refused:
        return refusal_lines(refused.reasons, name)
    except KeyboardInterrupt:
        # A Ctrl-C can also cut the line above that takes the placement off.
        leave(depth)
        if entered and not fill:
            raise
        return refusal_lines((INTERRUPTED if fill else STOPPED,), name)


def leave(depth: int) -> None:
    """Take the placements of a start (``ACTIVE`` from ``depth`` on) off, take the creation journal's entries of each of those runs off the journal (``retire``:
    a later run of the process meets that run's files as foreign), and forget every folder that no placement that is still under way admitted."""
    left = ACTIVE[depth:]
    del ACTIVE[depth:]
    for placement in left:
        # A start inside a started body for the same ``runs/`` folder holds the placement of the outer one: that run is not over.
        if not any(placement is each for each in ACTIVE):
            retire(placement)
    if not ACTIVE:
        STANDALONE.clear()
    for folder, placement in list(ADMITTED.items()):
        if not any(placement is each for each in ACTIVE):
            del ADMITTED[folder]


def retire(placement: Placement) -> None:
    """Move the journal entries that hold the token of ``placement`` off the process-wide journal onto the placement itself: only a save of that same run,
    through ``readmitted``, sees them again."""
    mine = [each for each in CREATED if each.token == placement.token]
    if mine:
        placement.closed.extend(mine)
        CREATED[:] = [each for each in CREATED if each.token != placement.token]


@contextlib.contextmanager
def readmitted(folder: Path | None, placement: Placement | None) -> Iterator[None]:
    """Admit ``folder`` by ``placement``, its own, while the block runs: for the work of a save that goes on after its run's start ended (its verdict is
    printed, or made blocked, after that), and for a save that no start holds (``save_run`` called by itself). The entries that the run journaled before its
    start ended are its own again meanwhile, and no other run's. When ``placement`` is not under way, the block ends what it admitted and journaled with it,
    also with no ``folder`` (a save that makes its own folder): every admission is as it was before the block, and the entries leave the process-wide journal
    for the placement itself (``retire``). With no placement nothing is admitted or ended. Nothing is looked up."""
    if placement is None:
        yield
        return
    before = dict(ADMITTED)
    if folder is not None:
        ADMITTED[folder] = placement
    under_way = any(placement is each for each in ACTIVE)
    if not under_way and placement.closed:
        CREATED.extend(placement.closed)
        placement.closed.clear()
    try:
        yield
    finally:
        # With the run under way the admissions are its own; else the block's, also a folder that it made, end here.
        if not any(placement is each for each in ACTIVE):
            retire(placement)
            ADMITTED.clear()
            ADMITTED.update(before)


def reused(placement: Placement | None, runs: Path) -> Placement:
    """``placement`` when it is the placement of ``runs`` (asked for by that path, or its resolved ``runs`` folder), with nothing looked up again; otherwise a
    check of ``runs`` (``place``)."""
    if placement is not None and runs in (placement.asked, placement.runs):
        return placement
    return place(runs)


# The placement that a module of a run used by itself (outside any started run) took last: a later look-up that gives an equal placement uses it, so the
# journal entries of that use hold one token.
STANDALONE: list[Placement] = []


def current() -> Placement:
    """The placement of the run that is under way, or outside any run (a module of a run used by itself) a check made here, which is the one of the last such
    use when it gives an equal placement."""
    if ACTIVE:
        return ACTIVE[-1]
    fresh = place()
    if STANDALONE and STANDALONE[0] == fresh:
        return STANDALONE[0]
    STANDALONE[:] = [fresh]
    return fresh


def admission(path: Path) -> Placement:
    """The placement that admitted a folder that holds ``path``, else the placement of the run under way (``current``)."""
    found = admitted(path)
    return current() if found is None else found


def write_path(path: Path) -> Path:
    """``path`` as the placement that holds it admits it (``admission``, ``Placement.write_path``), or a refusal before the caller writes."""
    return admission(path).write_path(path)


def removal_path(path: Path) -> Path:
    """``path`` as the placement that holds it admits its removal (``admission``, ``Placement.removal_path``), or a refusal before the caller removes."""
    return admission(path).removal_path(path)


def remove_tree(path: Path, writes: Placement | None = None) -> None:
    """Remove the folder ``path`` as ``writes``, else the placement that holds it, admits. A removal that is refused or fails leaves it: the caller's check of
    absence says so."""
    with contextlib.suppress(DataCacheError):
        shutil.rmtree((admission(path) if writes is None else writes).removal_path(path), ignore_errors=True)


def keep(folder: Path) -> None:
    """Admit ``folder``, which the placement of the run already admits, by that placement from here on, so that later writes into it look up no other."""
    if admitted(folder) is None:
        placement = current()
        admit(placement.write_path(folder), placement)


def writable_folder(folder: Path) -> Path:
    """A folder that the owner names for a run's own downloads, which may not be there yet: resolved, apart from the data cache (else ``OVERLAP``) and
    admitted for the run's writes."""
    return current().admit(folder, missing=True)


def refusal_lines(reasons: Sequence[str], name: str = "") -> int:
    """Print each fixed reason on its own line on standard error (after ``name: `` when a name is given) and give exit 1."""
    start = f"{name}: " if name else ""
    with contextlib.suppress(OSError, ValueError):
        sys.stderr.write("".join(f"{start}{reason}\n" for reason in reasons))
    return 1


ADMITTED: dict[Path, Placement] = {}


def admit(folder: Path, placement: Placement) -> None:
    """Record ``folder`` (a resolved folder that a placed run made or admitted) with its placement: writes and staging into it use that placement."""
    placement.added.append(folder)
    ADMITTED[folder] = placement


def admitted(folder: Path) -> Placement | None:
    """The placement of the admitted folder that holds ``folder`` by name, or None. It says which placement to ask, never that a write is allowed: that is
    ``write_path`` of the placement, which looks at every name for a link."""
    return next((ADMITTED[each] for each in (folder, *folder.parents) if each in ADMITTED), None)


@dataclass(frozen=True, slots=True)
class Created:
    """One file or folder that a run made, journaled after the exclusive create that made it returned: its resolved path (the one form in which the journal
    stores and compares a path), the device and inode that it was made with, and the token of the run that made it (rule D-N4.5)."""

    path: Path
    device: int
    inode: int
    folder: bool
    token: str
    # The birth time that the filesystem gives the name (``birth_ns``), or None where it gives none: a filesystem that hands a freed inode number to the
    # next file at once (Linux ext4, the VM's fast suite of Dec 16 2026) makes the device and inode alone no identity.
    born: int | None = None


# The creation journal of the runs under way in the process: every file and folder that a run's save layer, its scratch folders and its minimal finalization
# made, in order, each with the token of its run. ``leave`` takes a run's entries off it. A removal of what a run made (``remove_created``) takes only an entry
# of its own token that is still there with the identity that it was made with, and drops the entry.
CREATED: list[Created] = []
FRESH_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC


def canonical(path: Path) -> Path:
    """The one form in which the journal stores and compares a path: its folder resolved (every link and ``..`` followed, a name that is not there kept) and
    its own name as it is, so that a path that is named through a link and the same path resolved are one. A lookup error raises ``OSError``."""
    given = Path(path)
    return resolved(given.parent) / given.name


def acting(path: Path) -> Placement:
    """The placement of the run that a path belongs to: the placement that admitted a folder that holds it (by its name, or resolved), else the one of the run
    under way (``current``)."""
    found = admitted(path)
    if found is None:
        found = admitted(canonical(path))
    return current() if found is None else found


def journal(path: Path, status: os.stat_result, placement: Placement | None = None) -> None:
    """Journal what ``status`` (an ``lstat`` or ``fstat`` of the new name) says is at ``path``, under the token of ``placement`` (else the run that the path
    belongs to, ``acting``). It is called after the exclusive create that made the name returned, never before, and never for a name that this run did not
    make (rule D-N4.6). A lookup error raises ``OSError``."""
    where = canonical(path)
    token = (acting(path) if placement is None else placement).token
    CREATED.append(Created(where, status.st_dev, status.st_ino, stat.S_ISDIR(status.st_mode), token, birth_ns(where)))


# ``statx`` of Linux (glibc 2.28 and later), for the birth time that ``os.stat`` does not give there: the mask bit of the birth time, the flag that reads a
# link itself, the directory of a relative name, and the offset of ``stx_btime`` in ``struct statx`` (256 bytes).
STATX_BTIME = 0x800
AT_SYMLINK_NOFOLLOW = 0x100
STATX_SIZE = 256
STATX_BTIME_OFFSET = 80


def birth_ns(path: Path) -> int | None:
    """The birth time of the name ``path`` itself (a link is not followed), in nanoseconds, or None where the system or the filesystem gives none. macOS
    gives it in ``st_birthtime``; Linux through ``statx``. Only "not found" is absence and gives None too; any other error raises ``OSError``."""
    try:
        status = os.stat(path, follow_symlinks=False)
    except FileNotFoundError:
        return None
    birth = getattr(status, "st_birthtime", None)
    if isinstance(birth, float):
        return round(birth * 1_000_000_000)
    call = getattr(LIBC, "statx", None) if LIBC is not None else None
    if call is None:
        return None
    buffer = ctypes.create_string_buffer(STATX_SIZE)
    if call(AT_FDCWD, os.fsencode(path), AT_SYMLINK_NOFOLLOW, STATX_BTIME, buffer) != 0:
        number = ctypes.get_errno()
        if number == errno.ENOENT:
            return None
        if number in (errno.ENOSYS, errno.EINVAL):
            return None
        raise OSError(number, os.strerror(number))
    mask = int.from_bytes(buffer.raw[0:4], sys.byteorder)
    if not mask & STATX_BTIME:
        return None
    seconds = int.from_bytes(buffer.raw[STATX_BTIME_OFFSET : STATX_BTIME_OFFSET + 8], sys.byteorder, signed=True)
    nanoseconds = int.from_bytes(buffer.raw[STATX_BTIME_OFFSET + 8 : STATX_BTIME_OFFSET + 12], sys.byteorder)
    return seconds * 1_000_000_000 + nanoseconds


def load_libc() -> ctypes.CDLL | None:
    try:
        return ctypes.CDLL(None, use_errno=True) if sys.platform.startswith("linux") else None
    except OSError:
        return None


LIBC = load_libc()
AT_FDCWD = -100


def journaled_as(where: Path, token: str) -> Created | None:
    """The latest entry of the run with ``token`` for exactly this resolved path, or None."""
    return next((each for each in reversed(CREATED) if each.token == token and each.path == where), None)


def owns_as(where: Path, token: str) -> bool:
    """Whether the resolved ``where`` is a file or folder that the run with ``token`` journaled, with the identity that it was made with. A name that is gone,
    a link and a name that took the place of a journaled one are not. A look-up that fails for any other reason raises ``OSError``: it is never "not owned"."""
    entry = journaled_as(where, token)
    if entry is None:
        return False
    try:
        status = os.lstat(where)
    except FileNotFoundError:
        return False
    if stat.S_ISLNK(status.st_mode) or (status.st_dev, status.st_ino, stat.S_ISDIR(status.st_mode)) != (entry.device, entry.inode, entry.folder):
        return False
    # The same device and inode number can be a later file that got the freed number: the birth time that the run's own create read must hold too.
    return entry.born is None or birth_ns(where) == entry.born


def retimed(path: Path, placement: Placement | None = None) -> None:
    """Take the birth time again into the journal entry of ``path`` after the run itself set its times (``shutil.copystat``): macOS moves a name's birth time
    back when its time of change is set earlier. Only an entry of this run whose name still has the device, inode and kind that it was made with is changed;
    any other name is left as it is, and ``owns`` keeps refusing it. A look-up that fails raises ``OSError``."""
    where = canonical(path)
    token = (acting(path) if placement is None else placement).token
    entry = journaled_as(where, token)
    if entry is None:
        return
    status = os.lstat(where)
    if stat.S_ISLNK(status.st_mode) or (status.st_dev, status.st_ino, stat.S_ISDIR(status.st_mode)) != (entry.device, entry.inode, entry.folder):
        return
    CREATED[len(CREATED) - 1 - CREATED[::-1].index(entry)] = dataclasses.replace(entry, born=birth_ns(where))


def owns(path: Path, placement: Placement | None = None) -> bool:
    """Whether ``path`` is a file or folder that this run (``placement``, else the run that the path belongs to) journaled (``owns_as``). A look-up that fails
    raises ``OSError``."""
    return owns_as(canonical(path), (acting(path) if placement is None else placement).token)


def in_made_folder(path: Path) -> bool:
    """Whether ``path`` lies in a folder that this run made and journaled, with the identity that it was made with: the whole content of such a folder is the
    run's own (rule D-N4.6), also a file that a program of the run wrote there. A look-up that fails raises ``OSError``."""
    where, token = canonical(path), acting(path).token
    return any(journaled_as(each, token) is not None and owns_as(each, token) for each in where.parents)


def claim(path: Path, placement: Placement | None = None) -> None:
    """Journal a name that this call's own write just made, with its identity as it is now, when the journal has not got it with that identity (a write that
    a hook made, or a download that replaced a name that the run made first). The caller proved the name absent before the write, or made it exclusively
    first, so what is there now is its own. A link is never claimed."""
    if not owns(path, placement):
        status = os.lstat(path)
        if stat.S_ISREG(status.st_mode) or stat.S_ISDIR(status.st_mode):
            journal(path, status, placement)


def absent(path: Path) -> bool:
    """Whether nothing is at ``path`` (a link too counts as something): only "not found" is absence, and any other error raises ``OSError``."""
    return state(path) is None


def foreign(path: Path) -> bool:
    """Whether something is at ``path`` that this run did not journal: a link, a file, a folder or a name whose look-up fails."""
    try:
        there = not absent(path)
        return there and not owns(path)
    except OSError:
        return True


def create_file(path: Path, mode: int = 0o600) -> int:
    """Make the new file ``path`` with ``O_EXCL`` and ``O_NOFOLLOW`` in a place that the placement of its folder admits, journal its identity as soon as the
    create returned, before any content is written, and give the open descriptor. A name that is there, a link included, raises ``FileExistsError`` and is not
    touched and not journaled."""
    path = Path(path)
    descriptor = os.open(write_path(path), FRESH_FLAGS, mode)
    try:
        journal(path, os.fstat(descriptor))
    except BaseException:
        os.close(descriptor)
        with contextlib.suppress(OSError, DataCacheError):
            removal_path(path).unlink()
        raise
    return descriptor


def write_all(descriptor: int, data: bytes) -> None:
    """Write every byte of ``data`` to the descriptor and close it."""
    try:
        view = memoryview(data)
        while view:
            view = view[os.write(descriptor, view) :]
    finally:
        os.close(descriptor)


def write_new(path: Path, text: str, mode: int = 0o644) -> None:
    """Make the new file ``path`` (``create_file``) and write ``text`` to it."""
    write_all(create_file(path, mode), text.encode())


def open_for_write(path: Path, *, mode: int = 0o666) -> int:
    """The open descriptor of the file ``path`` for a run's write, in a place that the placement of its folder admits, journaled. A name that is not there is
    made (``create_file``). A regular file that is there is written again in place (``O_TRUNC``, its identity checked on the descriptor) only when this run
    journaled it with that identity, or it lies in a folder that this run made and journaled (what a program of the run wrote there is the run's own); any
    other file, a file that cannot be opened too, is refused (``PRESENT``) and never journaled. A link is never followed (rule D-N4.6)."""
    path = Path(path)
    try:
        return create_file(path, mode)
    except FileExistsError:
        pass
    status = os.lstat(path)
    if not stat.S_ISREG(status.st_mode) or not (owns(path) or in_made_folder(path)):
        raise DataCacheError(PRESENT)
    descriptor = os.open(write_path(path), os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        again = os.fstat(descriptor)
        if (again.st_dev, again.st_ino) != (status.st_dev, status.st_ino):
            raise DataCacheError(PRESENT)
        if not owns(path):
            journal(path, again)
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def write_bytes(path: Path, data: bytes) -> int:
    """Write ``data`` to ``path`` as a run's own file (``open_for_write``) and give the count of bytes."""
    write_all(open_for_write(path), data)
    return len(data)


def write_text(path: Path, text: str, *, encoding: str = "utf-8") -> int:
    """Write ``text`` to ``path`` as a run's own file (``open_for_write``) and give the count of characters."""
    write_bytes(path, text.encode(encoding))
    return len(text)


def open_file(path: Path, mode: str = "x", *, encoding: str | None = None, newline: str | None = None) -> IO[Any]:
    """The file object of a run's own file for ``mode`` (``x`` or ``w``, with or without ``b``): ``x`` makes a new file, ``w`` writes it again when the run
    made it (or it lies in a folder that the run made), and both journal it as ``open_for_write`` does. Appending is not offered."""
    kind = mode.removesuffix("b")
    if kind not in ("x", "w"):
        raise ValueError("a run's file is opened to be made or written again")
    descriptor = create_file(path, 0o666) if kind == "x" else open_for_write(path)
    return os.fdopen(descriptor, mode.replace("x", "w"), encoding=encoding, newline=newline)


def replace_file(source: Path, target: Path) -> None:
    """Give the file ``source``, which the run made, the name ``target`` (``os.replace``), which is not there or is a file that the run made, and journal
    the new name. A ``target`` that the run did not make is refused (``PRESENT``) and nothing changes."""
    source, target = Path(source), Path(target)
    if not owns(source) or foreign(target) and not owns(target):
        raise DataCacheError(PRESENT)
    os.replace(write_path(source), write_path(target))
    forget(source)
    forget(target)
    journal(target, os.lstat(target))


def copy_file(source: Path | str, target: Path | str, *, metadata: str = "") -> Path:
    """Copy the bytes of ``source`` to ``target`` as a run's own file (``open_for_write``). ``metadata`` is ``mode`` (as ``shutil.copy``) or ``all`` (as
    ``shutil.copy2``) to copy the mode, or the mode and the times too, and empty for the bytes alone (as ``shutil.copyfile``)."""
    with open(source, "rb") as origin:
        descriptor = open_for_write(Path(target))
        try:
            while block := origin.read(BLOCK_BYTES):
                view = memoryview(block)
                while view:
                    view = view[os.write(descriptor, view) :]
        finally:
            os.close(descriptor)
    if metadata == "all":
        shutil.copystat(source, target)
        retimed(Path(target))
    elif metadata == "mode":
        shutil.copymode(source, target)
    return Path(target)


def made_below(folder: Path) -> list[Path]:
    """Every folder at any depth below ``folder``, never through a link. A listing that fails raises ``OSError``."""
    found: list[Path] = []
    for name, kind in kinds(folder).items():
        if kind == FOLDER:
            found.append(folder / name)
            found.extend(made_below(folder / name))
    return found


def copy_tree(source: Path | str, target: Path | str, *, symlinks: bool = False, ignore: Callable[..., Any] | None = None, dirs_exist_ok: bool = False) -> Path:
    """Copy the tree ``source`` to ``target``, each file as a run's own file (``copy_file`` with the times and the mode) and each folder that the copy makes
    journaled, ``target`` first (with each missing folder above it, as ``shutil.copytree`` makes them). The destination must be new or a folder that this run
    made (rule D-N4.6): a place that the placement does not admit, a destination that is there and that the run did not make, and a file that is there and that
    the run did not make refuse (``NOT_ADMITTED``, ``PRESENT``)."""
    source, target = Path(source), Path(target)
    write_path(target)
    if absent(target):
        make_folder(target, 0o777, parents=True)
    elif not dirs_exist_ok:
        raise FileExistsError(errno.EEXIST, "the destination is there")
    elif not stat.S_ISDIR(os.lstat(target).st_mode) or not (owns(target) or in_made_folder(target)):
        raise DataCacheError(PRESENT)
    before = set(made_below(target))
    try:
        shutil.copytree(
            source,
            target,
            symlinks=symlinks,
            ignore=ignore,
            dirs_exist_ok=True,
            copy_function=lambda one, two: copy_file(Path(one), Path(two), metadata="all"),
        )
    finally:
        # ``copytree`` sets the times of every folder, the destination and each folder that was there too, after its files: their entries take the birth
        # time again (``retimed``) before the folders that it made are journaled.
        for folder in [target, *before]:
            retimed(folder)
        for folder in made_below(target):
            if folder not in before and not owns(folder):
                journal(folder, os.lstat(folder))
    return target


def journal_folder(path: Path, placement: Placement | None = None) -> None:
    """Journal the folder that was just made at ``path``, after its ``mkdir`` returned. When that fails the empty folder is removed, so that none is left that
    no removal can take."""
    try:
        status = os.lstat(path)
        if not stat.S_ISDIR(status.st_mode):
            raise NotADirectoryError(errno.ENOTDIR, "not a folder")
        journal(path, status, placement)
    except BaseException:
        with contextlib.suppress(OSError, DataCacheError):
            removal_path(path).rmdir()
        raise


def make_folder(path: Path, mode: int = 0o700, *, parents: bool = False) -> None:
    """Make the new folder ``path`` in a place that the placement of its parent admits and journal it. A name that is there raises ``FileExistsError``. With
    ``parents`` each missing folder above it is made and journaled too, and a folder that is there at ``path`` is no error and is not journaled; a link there
    (also to a folder) refuses (``NOT_ADMITTED``), and so does another kind of name (``FileExistsError``)."""
    path = Path(path)
    if parents:
        found = state(path)
        if found is not None:
            if stat.S_ISLNK(found.st_mode):
                raise DataCacheError(NOT_ADMITTED)
            if not stat.S_ISDIR(found.st_mode):
                raise FileExistsError(errno.EEXIST, "there and not a folder")
            return
        for each in reversed([above for above in path.parents if absent(above)]):
            os.mkdir(write_path(each), mode)
            journal_folder(each)
    os.mkdir(write_path(path), mode)
    journal_folder(path)


def publish(staged: Path, final: Path) -> None:
    """Give the file ``staged`` the name ``final`` with a hard link, which refuses a name that is there (a link too, which it never follows), journal the
    new name, then drop the staged one. The whole file is there under its name or the name is not made. A staged name that cannot be removed raises
    ``OSError``."""
    os.link(write_path(staged), write_path(final), follow_symlinks=False)
    try:
        journal(final, os.lstat(final))
    except BaseException:
        with contextlib.suppress(OSError, DataCacheError):
            removal_path(final).unlink()
        raise
    if remove_created(staged):
        raise OSError(errno.EIO, "the staged file cannot be removed")


def forget(path: Path, placement: Placement | None = None) -> None:
    """Take every entry of this run for exactly this path off the journal."""
    where = canonical(path)
    token = (acting(path) if placement is None else placement).token
    CREATED[:] = [each for each in CREATED if not (each.token == token and each.path == where)]


def sweep(folder: Path, placement: Placement, protected: Collection[Path], failed: list[Path], *, links: bool = False) -> None:
    """Remove everything below ``folder``, a folder that this run made and journaled, at any depth: every regular file and every folder, never through a link.
    A link, a name that is neither a file nor a folder, a name that the placement does not admit and any error leave the name and add it to ``failed``. A name
    in ``protected``, and a folder that holds one, stays. A folder that its ``rmdir`` took away held nothing more, so what its sweep gave as failed (a folder
    that could not be listed) is no failure. With ``links`` a link goes too, as the name that it is: what it names is neither read nor touched."""
    try:
        names = kinds(folder)
    except OSError:
        failed.append(folder)
        return
    for name, kind in names.items():
        path = folder / name
        if path in protected:
            continue
        try:
            if kind == FOLDER:
                below: list[Path] = []
                try:
                    sweep(path, placement, protected, below, links=links)
                    if not any(each == path or path in each.parents for each in protected):
                        placement.removal_path(path).rmdir()
                        below.clear()
                finally:
                    failed.extend(below)
            elif kind == FILE or (links and stat.S_ISLNK(os.lstat(path).st_mode)):
                placement.removal_path(path).unlink()
            else:
                failed.append(path)
        except OSError, DataCacheError:
            failed.append(path)


def remove_created(root: Path, *, keep: Collection[Path] = (), links: bool = False) -> list[Path]:
    """Remove ``root`` and every entry of this run's journal below it that is still there with its journaled identity, deepest first and never through a link,
    and give the entries that could not be removed (rule D-N4.8): empty when every one is gone. A folder that this run made is removed whole (rule D-N4.7):
    every regular file and every folder at any depth inside it goes, also what a program of the run wrote there, and a link inside stays and is given back. A
    name that holds another thing now is not the run's: it is left and given back, refused (a deletion whose identity no longer matches is refused and listed),
    and its entry stays in the journal, so a retry refuses it again; no sweep of a folder above it takes it, and that folder stays and is given back too (round
    3, Sol P3). A name that is gone is not given back and leaves the journal. An entry that another run journaled is not touched. A look-up that fails (also of
    an entry's own name) is a failure, never "not owned": the name stays, with every folder above it. So is a folder that is left not empty. ``keep`` names what
    stays, and the folders above it. ``links`` is for a folder in which the run's own programs make links (a copied source tree, a tool's cache): there a link
    that no journal entry refuses goes with the folder, and what it names stays untouched. Nothing is swept, read or looked up beyond the journal and the
    folders that the run made, and a removal is only of a place that the placement of its folder admits."""
    failed: list[Path] = []
    try:
        where, placement = canonical(root), acting(root)
        protected = {canonical(each) for each in keep}
    except OSError, DataCacheError:
        return [Path(root)]
    token = placement.token

    def fail(path: Path) -> None:
        if path not in failed:
            failed.append(path)

    # The journaled names that hold another thing now, or whose look-up failed: refused, listed, and never swept with a folder above them.
    refused: set[Path] = set()

    for entry in [each for each in reversed(CREATED) if each.token == token and (each.path == where or where in each.path.parents)]:
        if journaled_as(entry.path, token) is not entry:
            continue
        try:
            mine = owns_as(entry.path, token)
        except OSError:
            # No look-up says whose the name is, so no sweep of a folder above it takes it either (review of Dec 22 2026, 1).
            refused.add(entry.path)
            fail(entry.path)
            continue
        if not mine:
            # Not the run's any more. A name that is gone needs nothing and leaves the journal; a name that holds another thing now (another file or
            # folder, or a link) is refused and listed: the deletion has no creation proof (card "deletions without a creation proof"). The refused entry
            # stays in the journal, so a retry refuses it again, and no sweep of a folder above it takes it (round 3, Sol P3).
            try:
                taken = state(entry.path) is not None
            except OSError:
                taken = True
            if taken:
                refused.add(entry.path)
                fail(entry.path)
            else:
                forget(entry.path, placement)
            continue
        try:
            if entry.folder:
                found: list[Path] = []
                try:
                    sweep(entry.path, placement, protected | refused, found, links=links)
                    if any(entry.path == each or entry.path in each.parents for each in refused):
                        # A refused name inside: the folder stays, and is listed, for nothing of another actor is swept with it.
                        fail(entry.path)
                        continue
                    if entry.path in protected or any(entry.path in each.parents for each in protected):
                        continue
                    placement.removal_path(entry.path).rmdir()
                    # The folder is gone, so it held nothing more: a listing of it that failed is no failure.
                    found.clear()
                finally:
                    for each in found:
                        fail(each)
            elif entry.path not in protected:
                placement.removal_path(entry.path).unlink()
            else:
                continue
        except OSError, DataCacheError:
            fail(entry.path)
        else:
            forget(entry.path, placement)
    return failed


def remove_own(path: Path) -> bool:
    """Remove ``path`` only when the run proved that it made it, and say whether nothing is left at its name: the one removal of a single file or folder of a
    runner (card "deletions without a creation proof"). The proof is the journal: ``path`` is an entry of this run with the identity that it was made with
    (``owns``), removed with ``remove_created``; or it lies in a folder that this run made and journaled (``in_made_folder``, rule D-N4.6), as a file that
    a program of the run wrote there and that the journal holds no other identity for, removed through the placement that admits it and never through a
    link (a folder whole, ``sweep``). A name that is gone is True. Anything else is refused and left, False: a name that the run did not make, one that
    another thing took the place of, a link, and any lookup error."""
    try:
        found = state(path)
        if found is None:
            return True
        if stat.S_ISLNK(found.st_mode):
            return False
        if owns(path):
            return not remove_created(path) and absent(path)
        if journaled_as(canonical(path), acting(path).token) is not None or not in_made_folder(path):
            return False
        placement = acting(path)
        if stat.S_ISDIR(found.st_mode):
            failed: list[Path] = []
            # A journaled name below that holds another thing now stays refused: no sweep takes it (round 3, Sol P3).
            where = canonical(path)
            refused = {
                each.path for each in CREATED if each.token == placement.token and where in each.path.parents and not owns_as(each.path, placement.token)
            }
            sweep(where, placement, refused, failed)
            if refused:
                return False
            if failed:
                return False
            placement.removal_path(path).rmdir()
        elif stat.S_ISREG(found.st_mode):
            placement.removal_path(path).unlink()
        else:
            return False
        return absent(path)
    except OSError, DataCacheError:
        return False


# The bound-file rule (lead, Dec 16 2026, answer Q2 (a)). A binding file of a runner is written by the project's own command (``state_bootstrap`` or the
# Terraform wrapper), not through the journal, so it has no journal entry. Its proof of creation is its name and its run record together: the runner found the
# name free before its command ran, the name ends with ``_<run token>.json``, and the file holds one run record (``run_id`` of the project's form). The files
# that the project's commands write in that run record's own folder (``runs/<run_id>/``, such as ``export/receipt.json.sig``) share that proof.
BOUND_RUN = re.compile(r"[0-9]{8}t[0-9]{4}-[0-9a-f]{6}")
BOUND_TOKEN = re.compile(r"[0-9a-f]{8}")
# The run ID of a copy of a live run that a runner staged itself (``teardown_fixtures.stage_live``): ``<live run ID>-live_<the runner's token>``. Its binding
# is written by the runner, through the journal, so it is the run's own only when the journal holds it with the identity that it was made with (round 3,
# Sol P2).
BOUND_LIVE_RUN = re.compile(rf"(?:{BOUND_RUN.pattern})-live_({BOUND_TOKEN.pattern})")


def bound_run(binding: Path, token: str) -> str | None:
    """The run record that ``binding`` names, when the binding is the run's own by the bound-file rule (``BOUND_RUN``): a regular file, read without
    following a link, whose name ends with ``_<token>.json`` and that holds a JSON object with one ``run_id`` of the project's form, or of the form of a live
    run's copy that this runner staged (``BOUND_LIVE_RUN``, with ``token``) when the journal holds the binding as the run's own (``owns``). None otherwise,
    and for any lookup or read error."""
    if BOUND_TOKEN.fullmatch(token) is None or not binding.name.endswith(f"_{token}.json"):
        return None
    try:
        descriptor = os.open(binding, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return None
    with os.fdopen(descriptor, "rb") as handle:
        try:
            if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                return None
            loaded = parse_json(handle.read(), Subject.RUN_RECORD)
        except OSError, ValueError, UnicodeDecodeError, ClosedError:
            return None
    run = loaded.get("run_id") if isinstance(loaded, dict) else None
    if not isinstance(run, str):
        return None
    if BOUND_RUN.fullmatch(run) is not None:
        return run
    live = BOUND_LIVE_RUN.fullmatch(run)
    try:
        return run if live is not None and live.group(1) == token and owns(binding) else None
    except OSError, DataCacheError:
        return None


def remove_bound(path: Path, binding: Path, token: str) -> bool:
    """Remove ``path`` only by the bound-file rule (``BOUND_RUN``), and say whether nothing is left at its name. ``path`` is the binding itself or a regular
    file inside the folder of the run record that the binding names, next to the binding (``runs/<run_id>/``); the binding must be the run's own
    (``bound_run``). A name that is gone is True. Anything else is refused and left, False: a binding without the token or a run record, a place outside the
    run record's folder, a link, a folder, and any lookup error."""
    try:
        if state(path) is None:
            return True
        run = bound_run(binding, token)
        if run is None:
            return False
        if path != binding and not lies_in(path, binding.parent / run):
            return False
        found = state(path)
        if found is None:
            return True
        if not stat.S_ISREG(found.st_mode):
            return False
        if owns(path):
            # A file that the run journaled leaves the journal with its removal (``remove_created``).
            return not remove_created(path) and absent(path)
        # Through the placement that admits the name, never through a link (``Placement.removal_path``), as ``remove_own`` removes.
        acting(path).removal_path(path).unlink()
        return absent(path)
    except OSError, DataCacheError:
        return False


class HeldInterrupts:
    """SIGINT held for the fill's own folder. It is blocked (``pthread_sigmask``) and, in the main thread, one handler stays set for the whole hold: a Ctrl-C
    that reaches it is noted (``pending``) and raises nothing, except while ``download`` is open, when it raises ``KeyboardInterrupt`` once and closes the
    download first. So no edge of the download is left in which a second Ctrl-C can raise. The handler is set before the signal is blocked and put back after
    it is unblocked."""

    def __init__(self) -> None:
        self.pending = False
        self.open = False
        self.main = threading.current_thread() is threading.main_thread()
        self.handler: Any = signal.SIG_DFL
        self.mask: set[int | signal.Signals] = set()

    def note(self, _number: int, _frame: Any) -> None:
        self.pending = True
        if self.open and self.handler != signal.SIG_IGN:
            self.open = False
            raise KeyboardInterrupt

    def block(self) -> None:
        signal.pthread_sigmask(signal.SIG_BLOCK, INTERRUPT)

    def __enter__(self) -> HeldInterrupts:
        self.mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
        if self.main:
            found = signal.getsignal(signal.SIGINT)
            self.handler = signal.SIG_DFL if found is None else found
            signal.signal(signal.SIGINT, self.note)
        self.block()
        return self

    def __exit__(self, *_: object) -> None:
        signal.pthread_sigmask(signal.SIG_SETMASK, self.mask)
        if self.main:
            signal.signal(signal.SIGINT, self.handler)

    def download(self, step: Callable[[], None]) -> None:
        """Run ``step`` with SIGINT let through, and hold it again. A Ctrl-C noted before raises at once and the step does not start."""
        if self.pending:
            raise KeyboardInterrupt
        try:
            self.open = True
            signal.pthread_sigmask(signal.SIG_SETMASK, self.mask)
            step()
        finally:
            self.open = False
            self.block()


def state(path: Path) -> os.stat_result | None:
    """The state of ``path`` itself (``lstat``: a link is not followed), or None when nothing is there. Only "not found" is absence: any other failure raises
    ``OSError``."""
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None


def kind_of(entry: os.DirEntry[str]) -> str:
    """The kind of a listed entry, never through a link. A failure to read it raises ``OSError``, which every caller treats as a no."""
    if entry.is_dir(follow_symlinks=False):
        return FOLDER
    if entry.is_file(follow_symlinks=False):
        return FILE
    return OTHER


def kinds(folder: Path) -> dict[str, str]:
    """Every name of a folder, exactly as its listing gives it, with its kind, read in full in one step: a failure at any point, also after some entries or in
    the read of a kind, raises ``OSError``."""
    with os.scandir(folder) as entries:
        return {entry.name: kind_of(entry) for entry in entries}


def set_mode(folder: Path, mode: int) -> None:
    """Give a folder that this run made ``mode``, through a descriptor that no link leads elsewhere."""
    descriptor = os.open(folder, FOLDER_FLAGS)
    try:
        os.fchmod(descriptor, mode)
    finally:
        os.close(descriptor)


def matches(path: Path, pin: Pin) -> bool:
    """Whether the file is the pinned one: its size and its SHA-256."""
    return path.stat().st_size == pin.size_bytes and publisher.file_sha256(path) == pin.sha256


def configured_cache(placement: Placement) -> DataCache:
    """The cache of the fill command, from its checked placement (``place(ROOT / "runs", fill=True)``, which refused a setting that is not allowed or is a
    link, an error of any lookup and a temporary root or ``runs/`` folder that overlaps the cache), by which every write of the fill goes."""
    return DataCache(placement.cache, placement=placement)


def run_cache(placement: Placement) -> DataCache:
    """The cache of a run: the cache folder of its placement, or no folder when the setting is refused, so that every file is then a miss. It stages by that
    placement."""
    return DataCache(placement.cache, placement=placement)


def stage_configured(run_folder: Path, *relatives: str) -> dict[str, str] | None:
    """Stage the named files into ``run_folder``, which must lie in a folder that a placed run made (``admitted``), from the cache of that placement
    (``DataCache.stage``), and give where each came from, or None when the folder was not admitted, a pin refuses or a download fails. Nothing is raised, so
    that a run records one failing observation of fixed text and starts nothing."""
    placement = admitted(run_folder)
    if placement is None:
        return None
    try:
        return run_cache(placement).stage(run_folder, *relatives)
    except DataCacheError:
        return None


def main(arguments: Sequence[str]) -> int:
    """``fill [CASE ...]``: fill the configured cache with both tables and the named development cases, and print fixed lines only: the cache holds the
    files, or why it cannot (a Ctrl-C too), with exit 1. The fill starts through the one entry point (``started``), whose placement check also looks up
    the repository's ``runs/`` folder."""
    cases = list(arguments[1:])
    if list(arguments[:1]) != ["fill"] or any(re.fullmatch(r"[0-9]{1,6}", argument, re.ASCII) is None for argument in cases):
        sys.stderr.write(f"{USAGE}\n")
        return 2
    return started(lambda placement: fill_command(placement, cases), ROOT / "runs", fill=True)


def fill_command(placement: Placement, cases: Sequence[str]) -> int:
    """The fill of the command, from its checked placement."""
    cache: DataCache | None = None
    try:
        cache = configured_cache(placement)
        cache.fill(CLINICAL, LAB, *(recording(int(argument)) for argument in cases))
    except DataCacheError as refusal:
        reasons = refusal.reasons
    except KeyboardInterrupt:
        reasons = (INTERRUPTED, NOT_REMOVED) if cache is not None and cache.left else (INTERRUPTED,)
    else:
        sys.stdout.write(f"{FILLED}\n")
        return 0
    sys.stderr.write("".join(f"{reason}\n" for reason in reasons))
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
