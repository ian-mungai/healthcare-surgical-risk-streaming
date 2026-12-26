"""The pinned track list: the row count and the digest of its rows, and the check of a file against them.

The track list is the publisher's table of every track of every case (``caseid``, ``tname``, ``tid``). The record job reads it from the publisher's address,
requires the pinned size and SHA-256 of the file and loads its rows as the table ``track_list``. The pin in ``tests/fixtures/vitaldb/release.json`` also holds
the row count and the digest that the loaded rows must equal. The digest is the
SHA-256 over the rows sorted by their full text, each row as its fields joined by a tab, the lines joined by a newline with none after the last line. The
header is not a row. A field with a tab or a line break is refused, because the joiners would make the text ambiguous.

``.venv/bin/python -m scripts.ingestion.track_list check --file track_list.csv`` checks a downloaded file against the pin and exits 1 on any difference.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path

from scripts.ingestion.closed import QuietParser
from scripts.ingestion.notice import FixedTextError, Problem, Refusal
from scripts.operator_output import keep_problems, operator_command, show, show_error
from scripts.sample.candidates import INPUT_FILE_LIMIT_BYTES, RELEASE_FILE, read_own_file, release_problems
from scripts.sample.publisher import TRACK_LIST_COLUMNS

PROGRAM = "scripts.ingestion.track_list"
# The list of problems is kept in runs/local and the command shows fixed text. Each problem is a fixed line that names no count of the file.
PROBLEMS_FILE = "track_list_problems.txt"
# The one problem of a file that cannot be read: fixed text, so the command shows it.
UNREADABLE = "the file cannot be read as CSV text"
# The most that a track list file may hold, about twice the 30.6 MB of the pinned download.
TRACK_LIST_LIMIT_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class PinnedTrackList:
    url: str
    rows: int
    rows_sha256: str
    size_bytes: int
    sha256: str


class TrackListPinError(FixedTextError, ValueError):
    """The tracked release pin is not valid, so it holds no usable row count and digest."""


class TrackListRowError(ValueError):
    """A row holds a field with a tab or a line break, which the digest's joiners would make ambiguous. The message names the row and never a value."""


def row_text(fields: Sequence[str]) -> str:
    return "\t".join(fields)


def rows_digest(rows: Iterable[Sequence[str]]) -> tuple[int, str]:
    """The number of rows and the digest of the rows. Rows are compared as a multiset: the order they come in does not matter.

    Raise ``TrackListRowError`` for a field with a tab or a line break (a newline or a carriage return): the tab joins a row's fields and the newline
    joins the lines, so such a field would make the text ambiguous.
    """
    checked = list(rows)
    for fields in checked:
        if any(character in field for field in fields for character in ("\t", "\n", "\r")):
            raise TrackListRowError("a row holds a field with a tab or a line break")
    lines = sorted(row_text(fields) for fields in checked)
    return len(lines), hashlib.sha256("\n".join(lines).encode()).hexdigest()


def pinned_track_list() -> PinnedTrackList:
    """The pinned address, row count, rows digest, size and SHA-256 of the tracked release pin. Raise ``TrackListPinError`` when the pin is not valid."""
    try:
        release = json.loads(read_own_file(RELEASE_FILE, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True).decode("utf-8"))
    except OSError, ValueError:
        raise TrackListPinError("the tracked release pin cannot be read") from None
    if release_problems(release):
        raise TrackListPinError("the tracked release pin is not valid")
    pin = release["track_list"]
    return PinnedTrackList(pin["url"], pin["rows"], pin["rows_sha256"], pin["size_bytes"], pin["sha256"])


def file_problems(path: Path, pin: PinnedTrackList) -> list[str]:
    """What differs between the file and the pin, or nothing. The file has the header ``caseid,tname,tid`` and a row of three fields on every line. A file that
    is not a text file of its own of at most ``TRACK_LIST_LIMIT_BYTES``, such as a recording or a link to one, is refused before it is read."""
    try:
        text = read_own_file(path, limit_bytes=TRACK_LIST_LIMIT_BYTES, text=True).decode("utf-8-sig")
        reader = csv.reader(io.StringIO(text, newline=""))
        header = next(reader, [])
        if tuple(header) != TRACK_LIST_COLUMNS:
            return [Problem(Refusal.TRACK_LIST_HEADER_DIFFERS, "the header is not caseid, tname, tid")]
        rows: list[list[str]] = []
        for row in reader:
            if len(row) != len(TRACK_LIST_COLUMNS):
                return [Problem(Refusal.TRACK_LIST_ROW_FIELDS_DIFFER, "a row does not have the three fields caseid, tname, tid")]
            rows.append(row)
    except OSError, UnicodeDecodeError, csv.Error:
        return [UNREADABLE]
    try:
        count, digest = rows_digest(rows)
    except TrackListRowError as error:
        return [Problem(Refusal.TRACK_LIST_ROW_HAS_BREAK, str(error))]
    problems: list[str] = []
    if count != pin.rows:
        problems.append(Problem(Refusal.TRACK_LIST_ROW_COUNT_DIFFERS, "the file's row count differs from the pin"))
    if digest != pin.rows_sha256:
        problems.append(Problem(Refusal.TRACK_LIST_DIGEST_DIFFERS, "the digest of the rows differs from the pin"))
    return problems


@operator_command
def main(argv: list[str] | None = None) -> int:
    parser = QuietParser(prog=PROGRAM, description="Check a track list file against the pinned row count and digest.")
    commands = parser.add_subparsers(dest="command", required=True)
    checker = commands.add_parser("check")
    checker.add_argument("--file", type=Path, required=True)
    arguments = parser.parse_args(argv)
    try:
        problems = file_problems(arguments.file, pinned_track_list())
    except TrackListPinError as error:
        return show_error(error)
    if problems == [UNREADABLE]:
        return show("the_file_cannot_be_read_as")
    if problems:
        keep_problems(PROBLEMS_FILE, [problem for problem in problems if isinstance(problem, Problem)])
        return show("track_list_rows_differ")
    sys.stdout.write("the file's rows equal the pinned row count and digest\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
