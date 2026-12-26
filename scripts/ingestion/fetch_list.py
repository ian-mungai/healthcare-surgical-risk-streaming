"""Fetch the publisher's checksum list as verification metadata: pinned by its release path, size and SHA-256, and kept apart from the payloads.

The list is read without credentials from the pinned key of the publisher's bucket into a private temporary folder. It is created at the target through
``write_new_file`` only after its size and SHA-256 equal the tracked pin's, so an unverified byte is never at the target and no existing path is replaced. A
correct list that is already at the target, as a file of its own, is read to verify its digest. The download is then skipped and the file is left as it is.
Only a file of its own of the pinned size that is no compressed file, as a recording is, is read to see whether it is the list. A target that holds anything
else is refused and nothing is downloaded. Before anything is read, the release pin included, downloaded or made, each part of the target as written, made
absolute and not normalized, is looked at: a link on the way to its folder or at the target is refused (on macOS, ``/tmp`` and ``/var`` are links). So is a
``..`` after a part that is not there, because what it leads to cannot be looked at. The check
reads the list from this file and verifies it again against the same pin. The file is a local verification record and never lands in the project's bucket
among the payloads: the manifest of a passed check records the list's key and SHA-256.

``.venv/bin/python -m scripts.ingestion.fetch_list --output runs/ingestion/SHA256SUMS.txt``
"""

from __future__ import annotations

import hashlib
import os
import stat
import sys
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from scripts.held_output import show_notices
from scripts.ingestion.closed import ClosedInputError, QuietParser, parse_json
from scripts.ingestion.notice import ClosedError, Code, Notice, Subject, render
from scripts.ingestion.output_file import check_new_output, write_new_file
from scripts.operator_output import operator_command
from scripts.sample.candidates import INPUT_FILE_LIMIT_BYTES, RELEASE_FILE, read_own_file, release_problems
from scripts.sample.publisher import PublisherError, download_key, read_pinned

PROGRAM = "scripts.ingestion.fetch_list"


@dataclass(frozen=True, slots=True)
class ListPin:
    key: str
    size_bytes: int
    sha256: str


def tracked_list_pin() -> ListPin:
    """The key, size and SHA-256 of the checksum list in the tracked release pin. Raise ``PublisherError`` when the pin is not valid."""
    try:
        pin = parse_json(read_own_file(RELEASE_FILE, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True).decode("utf-8"), Subject.TRACKED_PIN)
    except ClosedInputError, OSError, UnicodeDecodeError:
        raise PublisherError(Notice(Code.PIN_UNREADABLE)) from None
    if release_problems(pin):
        raise PublisherError(Notice(Code.PIN_INVALID))
    listed = pin["checksum_list"]
    return ListPin(listed["key"], listed["size_bytes"], listed["sha256"])


def require_unlinked_output(target: Path) -> None:
    """Raise ``ClosedInputError`` for a link at any part of ``target`` as written, and for a ``..`` after a part that is not there. Each part is looked at with
    ``lstat``, from the first, and nothing is normalized first: ``link/..`` read as text names another folder than the one the system opens. Nothing is read or
    made. Raise ``OSError`` for a part that cannot be looked at."""
    parts = target.absolute().parts
    missing = False
    for end in range(2, len(parts) + 1):
        if missing:
            if parts[end - 1] == "..":
                raise ClosedInputError(Notice(Code.OUTPUT_LINKED))
            continue
        try:
            status = os.lstat(Path(*parts[:end]))
        except FileNotFoundError:
            missing = True
            continue
        if stat.S_ISLNK(status.st_mode):
            raise ClosedInputError(Notice(Code.OUTPUT_EXISTS if end == len(parts) else Code.OUTPUT_LINKED))


def holds_pinned_list(target: Path, pin: ListPin) -> bool:
    """True when ``target`` is the command's own file, a text file of its own of the pinned size, and holds the pinned list. Nothing else is read."""
    try:
        data = read_own_file(target, size_bytes=pin.size_bytes, text=True)
    except OSError:
        return False
    return hashlib.sha256(data).hexdigest() == pin.sha256


def fetch_checksum_list(target: Path, pin: ListPin, download: Callable[[str, Path], None] = download_key) -> bool:
    """Create the pinned list at ``target`` and return True, or return False when it is already there. Raise ``PublisherError`` or ``ClosedInputError`` and keep
    nothing otherwise."""
    require_unlinked_output(target)
    if holds_pinned_list(target, pin):
        return False
    target.parent.mkdir(parents=True, exist_ok=True)
    check_new_output(target)
    with tempfile.TemporaryDirectory(prefix="checksum_list_") as scratch:
        partial = Path(scratch) / "SHA256SUMS.txt"
        download(pin.key, partial)
        read_pinned(Subject.READING_LIST, partial, pin.size_bytes, pin.sha256)
        write_new_file(target, partial.read_bytes())
    return True


@operator_command
def main(argv: list[str] | None = None) -> int:
    parser = QuietParser(prog=PROGRAM, description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--output", type=Path, required=True, help="where to keep the verified list")
    arguments = parser.parse_args(argv)
    try:
        require_unlinked_output(arguments.output)
        fetched = fetch_checksum_list(arguments.output, tracked_list_pin(), download_key)
    except ClosedError as error:
        return show_notices(error.notices)
    except OSError:
        return show_notices((Notice(Code.CANNOT_WRITE, subject=Subject.CHECKSUM_LIST),))
    sys.stdout.write(f"{render(Notice(Code.LIST_FETCHED if fetched else Code.LIST_PRESENT))}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
