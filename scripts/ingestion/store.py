"""The object store the ingestion checks read and write, with object versions as the unit.

``ObjectStore`` is what the checks need. ``S3Store`` implements it with the project's AWS helper, so the caller's own credentials and profile apply. A write
checks that versioning is enabled and creates its key with ``If-None-Match: *``, so the command line's retry of a lost reply cannot add a second version.
A payload is read in ranges of ``RANGE_BYTES`` into a temporary file and handed on in blocks of ``BLOCK_BYTES``, so a file of any size is never held whole.

Each temporary file is in a staging folder (``staging_folder``) that is removed when the read or write ends. A hard stop skips that removal, so each
ingestion job calls ``remove_leftover_staging`` when it starts. A folder is removed only when no process holds its ``flock``. The holder locks the folder and
gives the AWS program the descriptor that holds the lock, so the kernel keeps the lock while either of them runs, also when the holder is killed and the
program, which runs in a session of its own, goes on. The holder writes ``STAGING_MARKER`` into the folder only after the lock is held, and a cleanup does not
touch a folder without it, so no cleanup takes a folder that its holder has not locked yet. A hard stop before the marker is written leaves a folder that
holds no data and is not removed. The rule covers every process that shares the temporary directory, a Dagster run and a command that is run by hand in the
same container. It reads no run status, which can say that a run ended while its process still runs.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import re
import shutil
import stat
import tempfile
from collections.abc import Generator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple, Protocol

from scripts.ingestion.notice import ClosedError, Code, Notice, Subject
from scripts.ingestion.output_file import write_new_file

RANGE_BYTES = 64 * 1024 * 1024
BLOCK_BYTES = 1024 * 1024
LIST_TIMEOUT_SECONDS = 300
READ_TIMEOUT_SECONDS = 600
WRITE_TIMEOUT_SECONDS = 120
NO_SUCH_VERSION = ("NoSuchVersion", "NoSuchKey", "(404)")
NULL_VERSION_IDS = ("", "null")
RANGE_FOLDER = "ingestion_range_"
OBJECT_FOLDER = "ingestion_object_"
PUT_FOLDER = "ingestion_put_"
# The empty file that a holder writes into its folder after it holds the folder's lock.
STAGING_MARKER = ".locked"
# A staging folder's name: one of the three starts and the eight characters that ``tempfile.mkdtemp`` ends a name with.
STAGING_NAME = re.compile(r"ingestion_(?:range|object|put)_[a-z0-9_]{8}")


class StoreError(ClosedError, RuntimeError):
    """A read or write of the object store failed or returned something other than what was asked for."""


@dataclass(frozen=True, slots=True)
class ObjectVersion:
    key: str
    version_id: str
    size: int
    last_modified: str
    is_latest: bool
    is_delete_marker: bool


class ObjectStore(Protocol):
    bucket: str

    def list_versions(self, prefix: str) -> list[ObjectVersion]:
        """Every object version and delete marker whose key starts with ``prefix``."""
        ...

    def iter_version(self, version: ObjectVersion) -> Iterator[bytes]:
        """The bytes of exactly this version, in blocks. Raise ``StoreError`` when the version does not exist or the reply is for another."""
        ...

    def get_version_bytes(self, version: ObjectVersion, limit: int) -> bytes:
        """The whole of a small version. Raise ``StoreError`` when it is larger than ``limit`` bytes."""
        ...

    def create_object(self, key: str, data: bytes) -> ObjectVersion:
        """Create the first version of ``key`` and return it, or return its current version when that already holds exactly ``data``.

        Raise ``StoreError`` when versioning is not enabled, when the key holds other bytes or when the store gives the write no version ID. A second
        call with the same arguments, also after a lost reply, never adds a version.
        """
        ...


class AwsCaller(Protocol):
    def call(self, *arguments: str, missing: tuple[str, ...] = (), timeout: float = ..., pass_fds: tuple[int, ...] = ()) -> Any:
        """One AWS command. The program that runs it inherits the descriptors of ``pass_fds`` and keeps them until it ends."""
        ...


def utc_text(stamp: str) -> str:
    return datetime.fromisoformat(stamp).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def reply_object(reply: Any, call: Subject) -> dict[str, Any]:
    """The reply of an AWS call as the JSON object it documents. Raise ``StoreError``, which names the call only, for any other reply."""
    if type(reply) is not dict:
        raise StoreError(Notice(Code.REPLY_FORM, subject=call))
    return reply


def listed_version(entry: Any, *, marker: bool) -> ObjectVersion:
    """One entry of a version listing. Raise ``StoreError`` unless it has its key, version ID, latest flag and time, and a size unless it is a marker."""
    try:
        key, version_id, latest, stamp = entry["Key"], entry["VersionId"], entry["IsLatest"], utc_text(entry["LastModified"])
        size = 0 if marker else entry["Size"]
    except KeyError, TypeError, ValueError:
        raise StoreError(Notice(Code.LISTING_ENTRY_FORM)) from None
    if type(key) is not str or type(version_id) is not str or type(latest) is not bool or type(size) is not int:
        raise StoreError(Notice(Code.LISTING_ENTRY_FORM))
    return ObjectVersion(key, version_id, size, stamp, latest, marker)


def listed_entries(listing: dict[str, Any], name: str) -> list[Any]:
    """The entries of one part of a listing. An absent part has none; a part that is present and not a list is refused."""
    entries = listing.get(name, [])
    if type(entries) is not list:
        raise StoreError(Notice(Code.LISTING_FORM))
    return entries


class StagingFolder(NamedTuple):
    """A staging folder and the descriptor that holds its lock. A program that inherits the descriptor holds the same lock until it ends."""

    path: Path
    descriptor: int


@contextlib.contextmanager
def staging_folder(prefix: str) -> Generator[StagingFolder]:
    """A new private temporary folder that stays locked while this process, or a program that it gave the descriptor to, still runs.

    ``mkdtemp`` creates the folder with ``mkdir``, which never takes over a name in use, and tries a fresh name after a collision. At the end the holder
    closes its descriptor and then removes the folder as a cleanup does, which needs a new lock. A program that inherited the descriptor and still runs
    keeps the old lock, whatever the launcher could tell about it, so the folder then stays for a later job.
    """
    path = Path(tempfile.mkdtemp(prefix=prefix))
    made = path.lstat()
    descriptor = None
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        write_new_file(path / STAGING_MARKER, b"")
        yield StagingFolder(path, descriptor)
    finally:
        if descriptor is not None:
            os.close(descriptor)
        remove_if_unheld(path, made)


def names_the_folder(path: Path, held: os.stat_result) -> bool:
    try:
        return os.path.samestat(path.lstat(), held)
    except FileNotFoundError:
        return False


def remove_if_unheld(path: Path, found: os.stat_result) -> bool:
    """Remove the folder that ``found`` describes when no process holds its lock, and return True.

    After the lock, the locked descriptor must show this user and the device and inode of ``found``, and the name must still stand for that folder. Each
    entry is removed relative to the locked descriptor, so a folder that takes the name later loses no file. The marker is removed last, so a removal that
    stops part way is tried again. The name is removed after one more look, with ``rmdir``, which removes only an empty folder. Return False for a held
    folder and for one that is gone or replaced. Raise ``OSError`` when the folder cannot be opened or removed.
    """
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return False
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        held = os.fstat(descriptor)
        if held.st_uid != os.geteuid() or not os.path.samestat(held, found) or not names_the_folder(path, held):
            return False
        for name in sorted(os.listdir(descriptor), key=STAGING_MARKER.__eq__):
            if stat.S_ISDIR(os.stat(name, dir_fd=descriptor, follow_symlinks=False).st_mode):
                shutil.rmtree(name, dir_fd=descriptor)
            else:
                os.unlink(name, dir_fd=descriptor)
        if not names_the_folder(path, held):
            return False
        os.rmdir(path)
        return True
    finally:
        os.close(descriptor)


def remove_leftover(path: Path) -> bool:
    """Remove ``path`` and return True when it is a leftover: a folder of this user that holds the marker and that no process holds.

    A link, a file, another user's folder, a folder without the marker and a folder that is gone stay. The marker is looked for before any lock is taken,
    so the lock of a holder that has not locked its folder yet is never taken from it.
    """
    try:
        found = path.lstat()
        if not stat.S_ISDIR(found.st_mode) or found.st_uid != os.geteuid():
            return False
        (path / STAGING_MARKER).lstat()
    except FileNotFoundError:
        return False
    return remove_if_unheld(path, found)


def remove_leftover_staging(directory: Path | None = None) -> int:
    """Remove the leftover staging folders from ``directory``, the temporary directory by default, and return how many were removed.

    Only an entry with the exact name form of a staging folder is looked at, and no link is followed. Raise ``StoreError``, whose text holds a count and no
    name, after every other leftover was tried when one could not be removed, and when the temporary directory cannot be found or listed.
    """
    try:
        root = Path(tempfile.gettempdir()) if directory is None else directory
        names = sorted(os.listdir(root))
    except OSError:
        raise StoreError(Notice(Code.STAGING_UNLISTED)) from None
    removed = failed = 0
    for name in names:
        if STAGING_NAME.fullmatch(name):
            try:
                removed += remove_leftover(root / name)
            except OSError:
                failed += 1
    if failed:
        raise StoreError(Notice(Code.STAGING_NOT_REMOVED, count=failed)) from None
    return removed


class S3Store:
    def __init__(self, aws: AwsCaller, bucket: str, *, range_bytes: int = RANGE_BYTES, block_bytes: int = BLOCK_BYTES) -> None:
        self.aws = aws
        self.bucket = bucket
        self.range_bytes = range_bytes
        self.block_bytes = block_bytes

    def list_versions(self, prefix: str) -> list[ObjectVersion]:
        reply = self.aws.call("s3api", "list-object-versions", "--bucket", self.bucket, "--prefix", prefix, timeout=LIST_TIMEOUT_SECONDS)
        listing = reply_object(reply, Subject.LIST_CALL)
        found = [listed_version(entry, marker=False) for entry in listed_entries(listing, "Versions")]
        found += [listed_version(entry, marker=True) for entry in listed_entries(listing, "DeleteMarkers")]
        return sorted(found, key=lambda item: (item.key, item.last_modified, not item.is_latest))

    def fetch(self, version: ObjectVersion, staging: StagingFolder, target: Path, byte_range: tuple[int, int] | None) -> int:
        """Read the range of exactly this version into ``target``, in ``staging``, and return the byte count. The reply must name the requested version."""
        arguments = ["s3api", "get-object", "--bucket", self.bucket, "--key", version.key, "--version-id", version.version_id]
        if byte_range is not None:
            arguments += ["--range", f"bytes={byte_range[0]}-{byte_range[1]}"]
        reply = self.aws.call(*arguments, str(target), missing=NO_SUCH_VERSION, timeout=READ_TIMEOUT_SECONDS, pass_fds=(staging.descriptor,))
        if reply is None:
            raise StoreError(Notice(Code.VERSION_MISSING))
        if reply_object(reply, Subject.GET_CALL).get("VersionId") != version.version_id:
            raise StoreError(Notice(Code.OTHER_VERSION))
        length = reply.get("ContentLength")
        if type(length) is not int:
            raise StoreError(Notice(Code.NO_BYTE_COUNT))
        return length

    def iter_version(self, version: ObjectVersion) -> Generator[bytes]:
        with staging_folder(RANGE_FOLDER) as staging:
            target = staging.path / "range"
            for start in range(0, version.size, self.range_bytes):
                end = min(start + self.range_bytes, version.size) - 1
                length = self.fetch(version, staging, target, (start, end))
                if not target.is_file() or length != end - start + 1 or target.stat().st_size != length:
                    raise StoreError(Notice(Code.SHORT_REPLY))
                with target.open("rb") as handle:
                    while block := handle.read(self.block_bytes):
                        yield block
                target.unlink()

    def get_version_bytes(self, version: ObjectVersion, limit: int) -> bytes:
        if version.size > limit:
            raise StoreError(Notice(Code.TOO_LARGE, count=limit))
        with staging_folder(OBJECT_FOLDER) as staging:
            target = staging.path / "object"
            self.fetch(version, staging, target, None)
            if not target.is_file():
                raise StoreError(Notice(Code.NO_DATA))
            return target.read_bytes()

    def create_object(self, key: str, data: bytes) -> ObjectVersion:
        status = reply_object(
            self.aws.call("s3api", "get-bucket-versioning", "--bucket", self.bucket, timeout=LIST_TIMEOUT_SECONDS), Subject.VERSIONING_CALL
        ).get("Status")
        if status != "Enabled":
            raise StoreError(Notice(Code.VERSIONING_OFF))
        with staging_folder(PUT_FOLDER) as staging:
            source = staging.path / "object"
            write_new_file(source, data)
            reply = self.aws.call(
                "s3api",
                "put-object",
                "--bucket",
                self.bucket,
                "--key",
                key,
                "--body",
                str(source),
                "--content-type",
                "application/json",
                "--if-none-match",
                "*",
                missing=("PreconditionFailed",),
                timeout=WRITE_TIMEOUT_SECONDS,
                pass_fds=(staging.descriptor,),
            )
        if reply is None:
            return self.existing_version(key, data)
        version_id = reply_object(reply, Subject.PUT_CALL).get("VersionId")
        if type(version_id) is not str or version_id in NULL_VERSION_IDS:
            raise StoreError(Notice(Code.NO_VERSION_ID))
        for version in self.list_versions(key):
            if version.key == key and version.version_id == version_id:
                return version
        raise StoreError(Notice(Code.NOT_LISTED))

    def existing_version(self, key: str, data: bytes) -> ObjectVersion:
        """The current version of a key that refused the conditional write, once its bytes are confirmed to be ``data``: the write of an earlier try."""
        current = [version for version in self.list_versions(key) if version.key == key and version.is_latest and not version.is_delete_marker]
        if not current:
            raise StoreError(Notice(Code.EXISTS_UNLISTED))
        if current[0].version_id in NULL_VERSION_IDS:
            raise StoreError(Notice(Code.NULL_HELD))
        if current[0].size != len(data) or self.get_version_bytes(current[0], len(data)) != data:
            raise StoreError(Notice(Code.OTHER_CONTENT))
        return current[0]
