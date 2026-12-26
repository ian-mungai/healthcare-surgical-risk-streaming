"""Build and check the candidate cases for the fixed sample, from the publisher's files and the frozen patient assignment rule.

The candidates are plain data in ``tests/fixtures/vitaldb/candidates.tsv`` (one line for each case) and the publisher's release is pinned in
``release.json`` next to it. The repository holds keys, case numbers, sizes and checksums only, never a recording or a copy of a table. A candidate is
a case that a later step may use, once it has verified the copy, as part of the fixed sample. The choice follows the rules in ``SLOTS`` and uses neither
an outcome nor a hand-picked number. Training and validation are development data.

``SLOTS`` choose from the publisher's web track list, which can name a waveform that a case file does not hold. A development case whose verified entry
contradicts the list takes no slot of the list's kind: the slot goes to the next case in its order, and no order changes. The ``arterial_waveform`` flag of a
development candidate is the value in ``verified_tracks.tsv``, which ``tracks`` derives from the case file whose SHA-256 is the candidate's, and never the web
list's: ``build`` applies it to the rebuild and writes nothing unless every rebuilt development row has exactly one entry at its checksum, and ``check`` and
the replay plan check refuse a development row that disagrees with it. A test patient's case file is never opened, so the flag of a test row stays the web
list's, unverified: ``check`` leaves it out of its comparison, and no check relies on it. Run from the repository root:

    mkdir -p runs/sample
    .venv/bin/python -m scripts.sample.candidates build --output runs/sample/candidates_new.tsv
    diff tests/fixtures/vitaldb/candidates.tsv runs/sample/candidates_new.tsv
    .venv/bin/python -m scripts.sample.candidates check
    .venv/bin/python -m scripts.sample.candidates tracks --case-files <folder of NNNN.vital files> --output runs/sample/verified_tracks_new.tsv

``build`` never replaces a path, so it writes to a fresh path. A change of the tracked file is made by hand after the diff above is reviewed: copy the new
file over ``tests/fixtures/vitaldb/candidates.tsv`` yourself and commit it. ``build`` writes the candidate file only after the pinned checksum list, the
clinical table and the track list match their pins. ``check`` also compares the tracked file with a rebuild and with the checksum list. Each run reads into
a new temporary folder and removes it. ``tracks`` reads no network. It believes the tracked candidate file only at its reviewed digest,
``FIXED_SAMPLE_SHA256`` in this module, which a meant edit of the file updates through review. It opens only the files that a development row of
that file names, with the same case, patient and checksum: a ``--candidates`` file can narrow those rows and never add one. It follows no link anywhere on
the path of ``--case-files`` and opens no case file that is a link, has a second name, is no regular file or does not have the size that the tracked file gives
its row. It checks each file against its row's SHA-256 and then reads the track names from the file's header packets, decoding no record. A plain copy of
another file of that size under a case's name is caught only by the SHA-256 check, after it was read, so the folder must be trusted and hold development case
files only. ``verified_tracks.tsv`` is changed by hand too, after the same diff. Every command reads the candidate file, the verified track file and the
release pin only when each is a regular file with one name and at most ``INPUT_FILE_LIMIT_BYTES`` long, judged before it is opened, never through a link
at that name, and no compressed file, as every case file is, judged from its first two bytes. The read takes from the file at most one byte more than the size
that was judged, through reads on the descriptor with no buffer above them, and refuses a file that changed its size. The ingestion and Bronze entry points,
the release pin readers and the replay's manifest reference readers read their text inputs with the same reader, ``read_own_file`` with ``text``, each at the
limit of its role. Every line
a command writes is a ``Notice``: a candidate is named by its line in the candidate file or its place in the rebuild, never by its case number, key or size.

VitalDB credit: Lee, H., & Jung, C. (2022). VitalDB, a high-fidelity multi-parameter vital signs database in surgical patients (version 1.0.0). PhysioNet.
https://doi.org/10.13026/czw8-9p62. Source: https://physionet.org/content/vitaldb/1.0.0/. Licence: https://creativecommons.org/licenses/by/4.0/.
Changes: the publisher's files are not changed. This module reads them and writes keys, case numbers, sizes and checksums only.
"""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import io
import os
import re
import shutil
import stat
import struct
import sys
import tempfile
import zlib
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

from scripts.held_output import show_notices
from scripts.ingestion.closed import QuietParser, one_row_per_key, parse_json
from scripts.ingestion.notice import ClosedError, Code, Notice, Subject, render
from scripts.ingestion.output_file import check_new_output, write_new_file
from scripts.operator_output import operator_command
from scripts.project_config import ROOT
from scripts.sample.publisher import (
    BUCKET,
    CASE_PREFIX,
    CHECKSUM_LIST_KEY,
    CLINICAL_KEY,
    LAB_KEY,
    REGION,
    RELEASE_PREFIX,
    SHA256,
    TRACK_LIST_URL,
    PublisherError,
    download_key,
    download_url,
    list_release,
    parse_checksum_list,
    parse_clinical_table,
    parse_track_list,
    read_pinned,
)
from scripts.sample.split import SEED, is_development

PROGRAM = "scripts.sample.candidates"
FIXTURES = ROOT / "tests" / "fixtures" / "vitaldb"
CANDIDATES_FILE = FIXTURES / "candidates.tsv"
RELEASE_FILE = FIXTURES / "release.json"
VERIFIED_TRACKS_FILE = FIXTURES / "verified_tracks.tsv"
VERIFIED_HEADER = ("case", "sha256", "arterial_waveform")
# The reviewed SHA-256 of the whole candidate file. A change of the file updates it through review. spark/split_table.py imports it for the job's own gate.
FIXED_SAMPLE_SHA256 = "54a93fc88944041020724fd38451bb982ea0c1153dc86b24eeddc8d9ad960161"
# The parts of a case file's format that name its tracks. The settings between a track's unit and its device number are fixed in size.
CASE_FILE_SIGN = b"VITA"
TRACK_PACKET, DEVICE_PACKET = 0, 9
HEADER_PACKET_LIMIT_BYTES = 1_000_000
SAMPLE_TRACK_TYPES, SAMPLE_FORMATS = (1, 2), range(1, 9)
TRACK_SETTINGS_BYTES = struct.calcsize("<ffIfddb")
TOTAL_SIZE_LIMIT_BYTES = 1 << 30
# The most that a candidate file, a verified track file or a release pin may hold: far above the tracked files and far below the pinned recordings.
INPUT_FILE_LIMIT_BYTES = 64 * 1024
# The first bytes of a gzip stream, which every case file of the release is and no text input is.
GZIP_SIGN = b"\x1f\x8b"
ARTERIAL_TRACK = "SNUADC/ART"
HEADER = ("case", "patient", "key", "size_bytes", "sha256", "arterial_waveform", "slot")
INTEGER = re.compile(r"[0-9]+")
RELEASE_FIELDS: Mapping[str, type] = MappingProxyType({"source": dict, "checksum_list": dict, "tables": list, "track_list": dict, "credit": dict})
SOURCE_FIELDS: Mapping[str, type] = MappingProxyType({"bucket": str, "region": str, "release_path": str, "page": str})
FILE_PIN_FIELDS: Mapping[str, type] = MappingProxyType({"key": str, "size_bytes": int, "sha256": str})
TRACK_LIST_FIELDS: Mapping[str, type] = MappingProxyType({"url": str, "size_bytes": int, "sha256": str, "rows": int, "rows_sha256": str})
CREDIT_FIELDS: Mapping[str, type] = MappingProxyType({"citation": str, "source": str, "licence": str, "changes": str})
SOURCE_VALUES: Mapping[str, str] = MappingProxyType({"bucket": BUCKET, "region": REGION, "release_path": RELEASE_PREFIX})
TABLE_SUBJECTS: Mapping[str, Subject] = MappingProxyType({CLINICAL_KEY: Subject.CLINICAL_TABLE, LAB_KEY: Subject.LAB_TABLE})


class CandidateError(ClosedError, ValueError):
    """The tracked candidate file or the verified track file is not a header and its lines."""


@dataclass(frozen=True, slots=True)
class Slot:
    name: str
    rule: str


SLOTS = (
    Slot(
        "repeat_development",
        "2 development patients with exactly two cases, both with the arterial waveform, the smallest combined file size first; both cases of each",
    ),
    Slot("repeat_test", "1 test patient with exactly two cases, both with the arterial waveform, the smallest combined file size first; both cases"),
    Slot(
        "no_arterial_development",
        "2 development patients with one case and no arterial waveform, the smallest file first, and each development patient with one case whose verified "
        "file lacks the arterial waveform that the publisher's track list names, because such a case takes no arterial slot",
    ),
    Slot("no_arterial_test", "1 test patient with one case and no arterial waveform, the smallest file first"),
    Slot("arterial_test", "1 test patient with one case and the arterial waveform, the smallest file first"),
    Slot("short_development", "the development patient with one case and the arterial waveform whose case is the shortest, by the publisher's case end time"),
    Slot("median_development", "the development patient with one case and the arterial waveform whose file is in the middle of the size order"),
    Slot("largest_development", "the development patient with one case and the arterial waveform whose file is the largest"),
)


@dataclass(frozen=True, slots=True)
class Candidate:
    case: int
    patient: int
    key: str
    size_bytes: int
    sha256: str
    arterial_waveform: bool
    slot: str


@dataclass(frozen=True, slots=True)
class VerifiedTracks:
    """What the tracks of one case file hold: the case, the SHA-256 of the file whose tracks were read and whether one of them is ``ARTERIAL_TRACK``."""

    case: int
    sha256: str
    arterial_waveform: bool


@dataclass(frozen=True, slots=True)
class CaseFacts:
    case: int
    patient: int
    duration_seconds: int
    size_bytes: int
    sha256: str
    arterial_waveform: bool


def is_development_candidate(item: Candidate) -> bool:
    """True for a candidate of a development patient. Every selection of the fixed sample's cases uses this one definition."""
    return is_development(item.patient)


def development_candidates(items: Sequence[Candidate]) -> list[Candidate]:
    """The candidates of development patients, in the order given."""
    return [item for item in items if is_development_candidate(item)]


def verified_entries(verified: Sequence[VerifiedTracks]) -> dict[int, VerifiedTracks]:
    """The entry of each case that has exactly one. A case listed twice has none."""
    listed = Counter(entry.case for entry in verified)
    return {entry.case: entry for entry in verified if listed[entry.case] == 1}


def verified_flag(item: Candidate | CaseFacts, entries: Mapping[int, VerifiedTracks]) -> bool | None:
    """Whether the file with the case's SHA-256 holds the arterial waveform, or None when no entry was read from that file."""
    entry = entries.get(item.case)
    return entry.arterial_waveform if entry is not None and entry.sha256 == item.sha256 else None


def plan_case_problems(
    cases: Sequence[int], candidates: Sequence[Candidate], *, arterial: bool = True, verified: Sequence[VerifiedTracks] | None = None
) -> list[str]:
    """The reasons a replay plan cannot stand as the streaming control, as messages that name a case but never a fact of a test patient.

    Every case is a development candidate whose row agrees with its hash-verified case file, as the verified track file holds it (``verified``, read from the
    tracked file when not given), and, unless ``arterial`` is false, at least one of those files holds ``SNUADC/ART``: with none, no compared window holds an
    invalid arterial second and the parity gate cannot pass. A row's own flag never counts for that. A case with a second row refuses the whole list
    (``one_row_per_key``): no row of it may decide the plan.
    """
    known = one_row_per_key(candidates, lambda item: item.case, Subject.CANDIDATE_FILE)
    problems = [f"case {case} is not a candidate of the fixed sample" for case in cases if case not in known]
    members = [known[case] for case in cases if case in known]
    problems += [f"case {item.case} is not a development case" for item in members if not is_development_candidate(item)]
    entries = verified_entries(read_verified_tracks(VERIFIED_TRACKS_FILE) if verified is None else verified)
    held = False
    for item in development_candidates(members):
        flag = verified_flag(item, entries)
        if flag is None:
            problems.append(f"case {item.case}: the verified track file does not hold exactly one entry for it at its checksum")
        elif flag != item.arterial_waveform:
            problems.append(f"case {item.case}: its {ARTERIAL_TRACK} flag disagrees with its hash-verified case file")
        held = held or flag is True
    if arterial and not held:
        problems.append(f"no development case of the plan has {ARTERIAL_TRACK}")
    return problems


def case_key(case: int) -> str:
    return f"{CASE_PREFIX}{case:04d}.vital"


def read_text(path: Path, role: Subject, *, limit_bytes: int | None = INPUT_FILE_LIMIT_BYTES) -> str:
    """The text of a file the command reads: a file of its own (``read_own_file``) of at most ``limit_bytes``. A ``PublisherError`` names only its role."""
    try:
        return read_own_file(path, limit_bytes=limit_bytes, text=True).decode("utf-8")
    except OSError, UnicodeDecodeError:
        raise PublisherError(Notice(Code.CANNOT_READ, subject=role)) from None


def shape_problems(label: Subject, value: Any, fields: Mapping[str, type], index: int | None = None) -> list[Notice]:
    """The problem of an object that must hold exactly ``fields``, each of exactly its type. Names the object only, never a field it holds or a value."""
    if value is None:
        return [Notice(Code.SHAPE_MISSING, subject=label, index=index)]
    if type(value) is not dict or set(value) != set(fields) or any(type(value[name]) is not kind for name, kind in fields.items()):
        return [Notice(Code.SHAPE, subject=label, index=index, fields=tuple(sorted(fields)))]
    return []


def format_candidates(candidates: Sequence[Candidate]) -> str:
    lines = ["\t".join(HEADER)]
    for item in candidates:
        fields = (item.case, item.patient, item.key, item.size_bytes, item.sha256, "true" if item.arterial_waveform else "false", item.slot)
        lines.append("\t".join(str(field) for field in fields))
    return "\n".join(lines) + "\n"


def read_candidates(path: Path) -> list[Candidate]:
    """Read the tracked candidate file. A malformed line is an error that names the line by its number, never the file by its path."""
    return parse_candidates(read_text(path, Subject.CANDIDATE_FILE))


def parse_candidates(text: str) -> list[Candidate]:
    """The candidates of a candidate file's text, or a ``CandidateError`` that names a malformed line by its number."""
    lines = text.splitlines()
    if not lines or tuple(lines[0].split("\t")) != HEADER:
        raise CandidateError(Notice(Code.CANDIDATE_HEADER))
    candidates = []
    for number, line in enumerate(lines[1:], 2):
        fields = line.split("\t")
        if len(fields) != len(HEADER) or fields[5] not in ("true", "false") or not all(INTEGER.fullmatch(fields[position]) for position in (0, 1, 3)):
            raise CandidateError(Notice(Code.CANDIDATE_LINE, position=number))
        try:
            case, patient, size = int(fields[0]), int(fields[1]), int(fields[3])
        except ValueError:
            raise CandidateError(Notice(Code.CANDIDATE_LINE, position=number)) from None
        candidates.append(Candidate(case, patient, fields[2], size, fields[4], fields[5] == "true", fields[6]))
    return candidates


def read_verified_tracks(path: Path) -> list[VerifiedTracks]:
    """Read the verified track file. A malformed line is an error that names the line by its number, never the file by its path."""
    lines = read_text(path, Subject.VERIFIED_FILE).splitlines()
    if not lines or tuple(lines[0].split("\t")) != VERIFIED_HEADER:
        raise CandidateError(Notice(Code.VERIFIED_HEADER))
    entries = []
    for number, line in enumerate(lines[1:], 2):
        fields = line.split("\t")
        if len(fields) != len(VERIFIED_HEADER) or not INTEGER.fullmatch(fields[0]) or not SHA256.fullmatch(fields[1]) or fields[2] not in ("true", "false"):
            raise CandidateError(Notice(Code.VERIFIED_LINE_FORM, position=number))
        try:
            case = int(fields[0])
        except ValueError:
            raise CandidateError(Notice(Code.VERIFIED_LINE_FORM, position=number)) from None
        entries.append(VerifiedTracks(case, fields[1], fields[2] == "true"))
    return entries


def format_verified_tracks(entries: Sequence[VerifiedTracks]) -> str:
    lines = ["\t".join(VERIFIED_HEADER)]
    lines += ["\t".join((str(entry.case), entry.sha256, "true" if entry.arterial_waveform else "false")) for entry in entries]
    return "\n".join(lines) + "\n"


def packet_text(packet: bytes, start: int) -> tuple[str, int]:
    """The text at ``start`` of a header packet, a length of four bytes and that many bytes, and the position after it."""
    end = start + 4 + int.from_bytes(packet[start : start + 4], "little")
    if end > len(packet):
        raise ValueError("a header packet of the case file is cut off")
    return packet[start + 4 : end].decode("utf-8"), end


def declared_tracks(stream: gzip.GzipFile) -> frozenset[str]:
    """The track names that the header packets of an open case file declare, each after its device's name and a slash when it has a device, as the
    publisher's library names them. Every other packet is read past by its length."""

    def take(size: int) -> bytes:
        block = stream.read(size)
        if len(block) != size:
            raise ValueError("the case file is cut off")
        return block

    if take(len(CASE_FILE_SIGN)) != CASE_FILE_SIGN:
        raise ValueError("not a case file")
    take(4)
    take(int.from_bytes(take(2), "little"))
    devices: dict[int, str] = {}
    names: set[str] = set()
    while start := stream.read(1):
        kind, size = start[0], int.from_bytes(take(4), "little")
        if kind not in (TRACK_PACKET, DEVICE_PACKET):
            while size:
                size -= len(take(min(size, 1 << 20)))
            continue
        if size > HEADER_PACKET_LIMIT_BYTES:
            raise ValueError("a header packet of the case file is too large")
        packet = take(size)
        if kind == DEVICE_PACKET:
            kind_name, position = packet_text(packet, 4)
            name, _ = packet_text(packet, position)
            devices[int.from_bytes(packet[:4], "little")] = name or kind_name
            continue
        _, track_type, sample_format = struct.unpack_from("<HBB", packet)
        if track_type in SAMPLE_TRACK_TYPES and sample_format not in SAMPLE_FORMATS:
            continue
        name, position = packet_text(packet, 4)
        if len(packet) > position:
            _, position = packet_text(packet, position)
        device = 0
        if len(packet) > position + TRACK_SETTINGS_BYTES:
            (device,) = struct.unpack_from("<I", packet, position + TRACK_SETTINGS_BYTES)
        names.add(f"{devices[device]}/{name}" if device and device in devices else name)
    if not names:
        raise ValueError("the case file declares no track")
    return frozenset(names)


def case_file_tracks(data: bytes) -> frozenset[str]:
    """The track names of a case file's bytes. Raise ``ValueError`` for bytes that are no case file, are cut off or declare no track."""
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
            return declared_tracks(stream)
    except (OSError, EOFError, zlib.error, struct.error) as error:
        raise ValueError(f"not a whole case file: {type(error).__name__}") from None


def about(code: Code, label: Subject, position: int) -> Notice:
    """A notice about the candidate at ``position`` in its list: named by its line in the candidate file, below the header, or its place in the rebuild."""
    return Notice(code, subject=label, position=position + 1 if label is Subject.CANDIDATE_LINE else position)


def candidate_problems(candidates: Sequence[Candidate], label: Subject = Subject.CANDIDATE_LINE) -> list[Notice]:
    """The problems in the form of a candidate list: a key outside the release or naming another case, a bad checksum, a repeated case, a bad size."""
    problems = []
    seen: set[int] = set()
    for position, item in enumerate(candidates, 1):
        if not item.key.startswith(RELEASE_PREFIX):
            problems.append(about(Code.CANDIDATE_KEY_OUTSIDE, label, position))
        elif item.key != case_key(item.case):
            problems.append(about(Code.CANDIDATE_KEY_OTHER_CASE, label, position))
        if SHA256.fullmatch(item.sha256) is None:
            problems.append(about(Code.CANDIDATE_CHECKSUM_FORM, label, position))
        if item.size_bytes <= 0:
            problems.append(about(Code.CANDIDATE_SIZE, label, position))
        if item.case in seen:
            problems.append(about(Code.CANDIDATE_TWICE, label, position))
        seen.add(item.case)
    return problems


def development_roster() -> dict[tuple[int, int, str], int]:
    """The size in bytes of each development row of the tracked candidate file, by the patient split rule, under its case, patient and checksum. No other row
    names a case file that may be opened, whatever candidate file a command is given.

    The tracked file is believed only at its reviewed digest, ``FIXED_SAMPLE_SHA256``, and its rows are read from the bytes that have it: the split rule alone
    cannot tell that a test patient's number was edited into a development patient's. A case with a second row refuses the file (``one_row_per_key``)."""
    try:
        data = read_own_file(CANDIDATES_FILE, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True)
        text = data.decode("utf-8")
    except OSError, UnicodeDecodeError:
        raise PublisherError(Notice(Code.CANNOT_READ, subject=Subject.CANDIDATE_FILE)) from None
    if hashlib.sha256(data).hexdigest() != FIXED_SAMPLE_SHA256:
        raise CandidateError(Notice(Code.ROSTER_PIN))
    rows = one_row_per_key(parse_candidates(text), lambda item: item.case, Subject.CANDIDATE_FILE).values()
    return {(item.case, item.patient, item.sha256): item.size_bytes for item in development_candidates(list(rows))}


def open_folder(path: Path) -> int:
    """A descriptor of the folder at ``path``, opened one name at a time so that no link anywhere on the path is followed. The caller closes it. Raise
    ``OSError``."""
    descriptor = os.open(path.anchor or ".", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        for name in path.parts[1 if path.anchor else 0 :]:
            child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
    except OSError:
        os.close(descriptor)
        raise
    return descriptor


def require_own_file(status: os.stat_result, size_bytes: int | None, limit_bytes: int | None) -> None:
    """Raise ``OSError`` for anything but a regular file with one name and, when each is given, for a file of another size or over the limit."""
    if not stat.S_ISREG(status.st_mode) or status.st_nlink != 1:
        raise OSError("not a regular file with one name")
    if size_bytes is not None and status.st_size != size_bytes:
        raise OSError("the file does not have its pinned size")
    if limit_bytes is not None and status.st_size > limit_bytes:
        raise OSError("the file is over its size limit")


@contextlib.contextmanager
def open_own_file(
    path: str | Path, *, folder: int | None = None, size_bytes: int | None = None, limit_bytes: int | None = None, text: bool = False
) -> Iterator[tuple[int, os.stat_result]]:
    """A descriptor of the file at ``path``, a name in the open folder when one is given, open for reading, with the status that was judged. A link at that
    name, a file with a second name, anything but a regular file, a file that does not have ``size_bytes`` and a file over ``limit_bytes``, each when given, are
    refused before the file is opened. The file that is opened must pass the same checks and be the one that was looked at, so one swapped in between is not
    read. With ``text``, a file that starts as a gzip stream does, as every case file does, is refused from its first two bytes, so a recording given as a
    text input is not read. A file whose judged size is shorter than those two bytes is not probed. The caller reads through ``read_up_to``, with a ceiling
    taken from the status's size. Raise ``OSError``."""
    before = os.stat(path, dir_fd=folder, follow_symlinks=False)
    require_own_file(before, size_bytes, limit_bytes)
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=folder)
    try:
        after = os.fstat(descriptor)
        require_own_file(after, size_bytes, limit_bytes)
        if (after.st_dev, after.st_ino) != (before.st_dev, before.st_ino):
            raise OSError("the file changed between the look and the open")
        if text and after.st_size >= len(GZIP_SIGN) and os.pread(descriptor, len(GZIP_SIGN), 0) == GZIP_SIGN:
            raise OSError("a compressed file is no text input")
        yield descriptor, after
    finally:
        os.close(descriptor)


def read_up_to(descriptor: int, ceiling: int, block_bytes: int | None = None) -> Iterator[bytes]:
    """The bytes of the open ``descriptor`` from its position to its end, at most ``block_bytes`` in each when that is given, and never more than ``ceiling``
    in all: each ``os.read`` asks for no more than what is left of the ceiling and nothing reads ahead, so no byte past the ceiling is taken from the file."""
    left = ceiling
    while left and (block := os.read(descriptor, left if block_bytes is None else min(block_bytes, left))):
        left -= len(block)
        yield block


def read_own_file(path: str | Path, *, folder: int | None = None, size_bytes: int | None = None, limit_bytes: int | None = None, text: bool = False) -> bytes:
    """The bytes of a file that ``open_own_file`` accepts with these checks. At most one byte more than the size that was judged is taken from the file, and a
    file that does not give exactly that size, because it grew or shrank after the check, is refused. So the bytes returned always have a size that passed.
    Raise ``OSError``."""
    with open_own_file(path, folder=folder, size_bytes=size_bytes, limit_bytes=limit_bytes, text=text) as (descriptor, status):
        data = b"".join(read_up_to(descriptor, status.st_size + 1))
    if len(data) != status.st_size:
        raise OSError("the file changed its size while it was read")
    return data


def derive_verified_tracks(candidates: Sequence[Candidate], case_files: Path) -> list[VerifiedTracks]:
    """The entry of every development candidate, each from its file in ``case_files``, which must have the size that the tracked file gives its row before it is
    read and the candidate's SHA-256 before it is parsed.

    ``candidates`` may narrow the development rows of the tracked file and never add to them: a development row that is not one of them, with the same case,
    patient and checksum, refuses the whole derivation before any case file is opened, and so does a link on the path of ``case_files``."""
    roster = development_roster()
    wanted = [(position, item) for position, item in enumerate(candidates, 1) if is_development_candidate(item)]
    added = [about(Code.NOT_IN_ROSTER, Subject.CANDIDATE_LINE, position) for position, item in wanted if (item.case, item.patient, item.sha256) not in roster]
    if added:
        raise CandidateError(*added)
    try:
        folder = open_folder(case_files)
    except OSError:
        raise CandidateError(Notice(Code.CASE_FOLDER)) from None
    try:
        return read_entries([(position, replace(item, size_bytes=roster[item.case, item.patient, item.sha256])) for position, item in wanted], folder)
    finally:
        os.close(folder)


def read_entries(wanted: Sequence[tuple[int, Candidate]], folder: int) -> list[VerifiedTracks]:
    """The entry of each rostered row, given with its place in the candidate list, from its file in the open folder."""
    entries: list[VerifiedTracks] = []
    problems: list[Notice] = []
    for position, item in wanted:
        try:
            data = read_own_file(f"{item.case:04d}.vital", folder=folder, size_bytes=item.size_bytes)
        except OSError:
            problems.append(about(Code.CASE_FILE_UNREADABLE, Subject.CANDIDATE_LINE, position))
            continue
        if hashlib.sha256(data).hexdigest() != item.sha256:
            problems.append(about(Code.CASE_FILE_DIGEST, Subject.CANDIDATE_LINE, position))
            continue
        try:
            tracks = case_file_tracks(data)
        except ValueError:
            problems.append(about(Code.CASE_FILE_FORM, Subject.CANDIDATE_LINE, position))
            continue
        entries.append(VerifiedTracks(item.case, item.sha256, ARTERIAL_TRACK in tracks))
    if problems:
        raise CandidateError(*problems)
    return entries


def verified_track_problems(candidates: Sequence[Candidate], verified: Sequence[VerifiedTracks]) -> list[Notice]:
    """The problems of the verified track file and of the candidates against it: an entry for a case that is no development candidate or listed twice, a
    development row with no entry at its checksum and a development row whose arterial flag disagrees with its entry."""
    development = {item.case for item in development_candidates(candidates)}
    problems = []
    seen: set[int] = set()
    for number, entry in enumerate(verified, 2):
        if entry.case in seen:
            problems.append(Notice(Code.CANDIDATE_TWICE, subject=Subject.VERIFIED_LINE, position=number))
        elif entry.case not in development:
            problems.append(Notice(Code.VERIFIED_NOT_DEVELOPMENT, subject=Subject.VERIFIED_LINE, position=number))
        seen.add(entry.case)
    entries: dict[int, VerifiedTracks] = {}
    for entry in verified:
        entries.setdefault(entry.case, entry)
    for position, item in enumerate(candidates, 1):
        if not is_development_candidate(item):
            continue
        flag = verified_flag(item, entries)
        if flag is None:
            problems.append(about(Code.UNVERIFIED, Subject.CANDIDATE_LINE, position))
        elif flag != item.arterial_waveform:
            problems.append(about(Code.VERIFIED_FLAG, Subject.CANDIDATE_LINE, position))
    return problems


def unverified_rows(candidates: Sequence[Candidate], verified: Sequence[VerifiedTracks], label: Subject) -> list[Notice]:
    """Each development candidate that does not have exactly one verified entry, at its checksum."""
    entries = verified_entries(verified)
    return [
        about(Code.UNVERIFIED, label, position)
        for position, item in enumerate(candidates, 1)
        if is_development_candidate(item) and verified_flag(item, entries) is None
    ]


def with_verified_flags(candidates: Sequence[Candidate], verified: Sequence[VerifiedTracks]) -> list[Candidate]:
    """The candidates, each development candidate with the arterial flag of its hash-verified file where an entry holds it."""
    entries = verified_entries(verified)
    flags = [verified_flag(item, entries) if is_development_candidate(item) else None for item in candidates]
    return [item if flag is None else replace(item, arterial_waveform=flag) for item, flag in zip(candidates, flags, strict=True)]


def pin_problems(label: Subject, pin: Any, fields: Mapping[str, type], index: int | None = None) -> list[Notice]:
    """The problems of a pinned file: its shape first, then a key outside the release, a checksum that is not 64 hex digits and a size that is not positive."""
    problems = shape_problems(label, pin, fields, index)
    if problems:
        return problems
    if "key" in fields and not pin["key"].startswith(RELEASE_PREFIX):
        problems.append(Notice(Code.PIN_KEY_OUTSIDE, subject=label, index=index))
    if SHA256.fullmatch(pin["sha256"]) is None:
        problems.append(Notice(Code.PIN_CHECKSUM_FORM, subject=label, index=index))
    if pin["size_bytes"] <= 0:
        problems.append(Notice(Code.PIN_SIZE, subject=label, index=index))
    return problems


def source_problems(source: Any) -> list[Notice]:
    """The pin names the bucket, region and release path that every read of this package uses, and no others."""
    shape = shape_problems(Subject.PIN_SOURCE, source, SOURCE_FIELDS)
    if shape:
        return shape
    return [Notice(Code.SOURCE_VALUE, fields=(name,)) for name, used in SOURCE_VALUES.items() if source.get(name) != used]


def release_problems(release: Any) -> list[Notice]:
    """The problems in the form of the release pin: the checksum list, the two tables and the track list. The pin names exactly the files the code reads.

    The pin is closed: each object holds exactly its known fields, each of its type. A problem names the object, never a field it holds or a value.
    """
    if type(release) is not dict:
        return [Notice(Code.PIN_NOT_OBJECT)]
    problems = [] if set(release) == set(RELEASE_FIELDS) else [Notice(Code.PIN_TOP_FIELDS, fields=tuple(sorted(RELEASE_FIELDS)))]
    problems += source_problems(release.get("source"))
    problems += pin_problems(Subject.PIN_LIST, release.get("checksum_list"), FILE_PIN_FIELDS)
    if not shape_problems(Subject.PIN_LIST, release.get("checksum_list"), FILE_PIN_FIELDS) and release["checksum_list"]["key"] != CHECKSUM_LIST_KEY:
        problems.append(Notice(Code.LIST_KEY_PIN))
    tables = release.get("tables")
    if type(tables) is not list:
        problems.append(Notice(Code.TABLES_NOT_LIST))
        tables = []
    for position, table in enumerate(tables):
        problems += pin_problems(Subject.PIN_TABLE, table, FILE_PIN_FIELDS, position)
    keys = sorted(table["key"] for table in tables if not shape_problems(Subject.PIN_TABLE_ENTRY, table, FILE_PIN_FIELDS))
    if len(tables) != 2 or keys != sorted(TABLE_SUBJECTS):
        problems.append(Notice(Code.TABLES_NAMES))
    problems += pin_problems(Subject.PIN_TRACKS, release.get("track_list"), TRACK_LIST_FIELDS)
    if not shape_problems(Subject.PIN_TRACKS, release.get("track_list"), TRACK_LIST_FIELDS):
        track_list = release["track_list"]
        if track_list["url"] != TRACK_LIST_URL:
            problems.append(Notice(Code.TRACK_URL))
        if track_list["rows"] <= 0 or SHA256.fullmatch(track_list["rows_sha256"]) is None:
            problems.append(Notice(Code.PIN_ROWS, subject=Subject.PIN_TRACKS))
    return problems + shape_problems(Subject.PIN_CREDIT, release.get("credit"), CREDIT_FIELDS)


def select_candidates(facts: Sequence[CaseFacts], verified: Sequence[VerifiedTracks]) -> list[Candidate]:
    """Apply the rules in ``SLOTS``, in that order, to every case of the release. The order inside a rule is the size or length, then the case number, and the
    kinds of case are the publisher's track list's. A development case whose entry in ``verified`` contradicts the list takes no slot of the list's kind, so the
    slot goes to the next case in its order and no order changes. The returned flags are the list's: ``with_verified_flags`` replaces them."""
    entries = verified_entries(verified)
    cases: dict[int, list[CaseFacts]] = {}
    for item in facts:
        cases.setdefault(item.patient, []).append(item)
    chosen: dict[int, Candidate] = {}

    def take(item: CaseFacts, slot: str) -> None:
        chosen.setdefault(item.case, Candidate(item.case, item.patient, case_key(item.case), item.size_bytes, item.sha256, item.arterial_waveform, slot))

    def contradicted(item: CaseFacts) -> bool:
        flag = verified_flag(item, entries) if is_development(item.patient) else None
        return flag is not None and flag != item.arterial_waveform

    def agreeing(ordered: Sequence[CaseFacts]) -> list[CaseFacts]:
        return [item for item in ordered if not contradicted(item)]

    def repeat(slot: str, development: bool, count: int) -> None:
        pairs = [
            group
            for group in cases.values()
            if len(group) == 2 and all(item.arterial_waveform and not contradicted(item) for item in group) and is_development(group[0].patient) == development
        ]
        for group in sorted(pairs, key=lambda group: (sum(item.size_bytes for item in group), group[0].patient))[:count]:
            for item in group:
                take(item, slot)

    def single(development: bool, arterial: bool) -> list[CaseFacts]:
        pool = [
            group[0]
            for group in cases.values()
            if len(group) == 1 and group[0].arterial_waveform == arterial and is_development(group[0].patient) == development
        ]
        return sorted(pool, key=lambda item: (item.size_bytes, item.case))

    repeat("repeat_development", True, 2)
    repeat("repeat_test", False, 1)
    arterial = single(True, True)
    for item in agreeing(single(True, False))[:2] + [item for item in arterial if contradicted(item)]:
        take(item, "no_arterial_development")
    for item in single(False, False)[:1]:
        take(item, "no_arterial_test")
    for item in single(False, True)[:1]:
        take(item, "arterial_test")
    orders = {
        "short_development": sorted(arterial, key=lambda item: (item.duration_seconds, item.case)),
        "median_development": arterial[len(arterial) // 2 :],
        "largest_development": sorted(arterial, key=lambda item: (-item.size_bytes, item.case)),
    }
    for slot, ordered in orders.items():
        next_in_order = agreeing(ordered)[:1]
        if not next_in_order:
            raise PublisherError(Notice(Code.NO_ARTERIAL_DEVELOPMENT))
        take(next_in_order[0], slot)
    return sorted(chosen.values(), key=lambda item: item.case)


def case_facts(rows: Sequence[tuple[int, int, int]], sums: dict[str, str], sizes: dict[str, int], arterial: set[int]) -> list[CaseFacts]:
    """Bind each case of the table to the publisher's checksum and size. A case with no checksum or file, or a waveform case the table lacks, is an error."""
    known = {case for case, _, _ in rows}
    if arterial - known:
        raise PublisherError(Notice(Code.STRAY_TRACK))
    facts = []
    for position, (case, patient, duration) in enumerate(rows, 1):
        key = case_key(case)
        if key not in sums or key not in sizes:
            raise PublisherError(Notice(Code.CASE_UNLISTED, position=position))
        facts.append(CaseFacts(case, patient, duration, sizes[key], sums[key], case in arterial))
    return facts


def read_inputs(release: dict[str, Any], workdir: Path) -> tuple[list[CaseFacts], dict[str, str], dict[str, int]]:
    """Read the publisher's files into ``workdir`` and return the facts of every case, the checksum list and the sizes of the keys.

    The checksum list, the clinical table and the track list must match their pins, and the pinned tables must be the ones in the checksum list.
    """
    checksum_list = release["checksum_list"]
    sums_path = workdir / "SHA256SUMS.txt"
    download_key(checksum_list["key"], sums_path)
    read_pinned(Subject.CHECKSUM_LIST, sums_path, checksum_list["size_bytes"], checksum_list["sha256"])
    sums = parse_checksum_list(read_text(sums_path, Subject.CHECKSUM_LIST, limit_bytes=None))
    for table in release["tables"]:
        if sums.get(table["key"]) != table["sha256"]:
            raise PublisherError(Notice(Code.TABLE_NOT_IN_LIST, subject=TABLE_SUBJECTS[table["key"]]))
    sizes = list_release()
    clinical_path = workdir / "clinical_data.csv"
    clinical_pin = next(table for table in release["tables"] if table["key"] == CLINICAL_KEY)
    download_key(CLINICAL_KEY, clinical_path)
    read_pinned(Subject.CLINICAL_TABLE, clinical_path, clinical_pin["size_bytes"], clinical_pin["sha256"])
    tracks_path = workdir / "track_list.csv"
    download_url(release["track_list"]["url"], tracks_path)
    read_pinned(Subject.TRACK_LIST, tracks_path, release["track_list"]["size_bytes"], release["track_list"]["sha256"])
    facts = case_facts(parse_clinical_table(clinical_path), sums, sizes, parse_track_list(tracks_path, ARTERIAL_TRACK))
    return facts, sums, sizes


def listing_problems(candidates: Sequence[Candidate], sums: dict[str, str], sizes: dict[str, int]) -> list[Notice]:
    """The problems of the tracked candidates against the publisher's checksum list and key listing, each named by its line."""
    problems = []
    for position, item in enumerate(candidates, 1):
        if sums.get(item.key) != item.sha256:
            problems.append(about(Code.LISTING_CHECKSUM, Subject.CANDIDATE_LINE, position))
        if sizes.get(item.key) != item.size_bytes:
            problems.append(about(Code.LISTING_SIZE, Subject.CANDIDATE_LINE, position))
    return problems


def compared_row(item: Candidate) -> Candidate:
    """The row as ``check`` compares it. The arterial flag of a test patient's row is the publisher's web claim, which nothing verifies, so it is left out and
    decides nothing. The Spark job's checksum of the whole candidate file still refuses a changed one."""
    return item if is_development_candidate(item) else replace(item, arterial_waveform=False)


def difference_problems(tracked: Sequence[Candidate], rebuilt: Sequence[Candidate]) -> list[Notice]:
    """How the tracked candidates differ from the rebuild: a tracked line by its number, a rebuilt candidate by its place in the rebuild."""
    tracked_cases = {item.case: item for item in tracked}
    rebuilt_cases = {item.case: item for item in rebuilt}
    problems = []
    for position, item in enumerate(tracked, 1):
        if item.case not in rebuilt_cases:
            problems.append(about(Code.TRACKED_NOT_CHOSEN, Subject.CANDIDATE_LINE, position))
        elif compared_row(rebuilt_cases[item.case]) != compared_row(item):
            problems.append(about(Code.LINE_DIFFERS, Subject.CANDIDATE_LINE, position))
    problems += [
        Notice(Code.CHOSEN_NOT_TRACKED, subject=Subject.REBUILT_CANDIDATE, position=position)
        for position, item in enumerate(rebuilt, 1)
        if item.case not in tracked_cases
    ]
    return problems


def rebuild(release_path: Path, verified: Sequence[VerifiedTracks] | None = None) -> tuple[list[Candidate], dict[str, str], dict[str, int]]:
    verified = read_verified_tracks(VERIFIED_TRACKS_FILE) if verified is None else verified
    release = parse_json(read_text(release_path, Subject.RELEASE_PIN), Subject.RELEASE_PIN)
    problems = release_problems(release)
    if problems:
        raise PublisherError(*problems)
    workdir = Path(tempfile.mkdtemp(prefix="fixed_sample_"))
    try:
        facts, sums, sizes = read_inputs(release, workdir)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    candidates = with_verified_flags(select_candidates(facts, verified), verified)
    problems = candidate_problems(candidates, Subject.REBUILT_CANDIDATE) + unverified_rows(candidates, verified, Subject.REBUILT_CANDIDATE)
    if sum(item.size_bytes for item in candidates) >= TOTAL_SIZE_LIMIT_BYTES:
        problems.append(Notice(Code.OVER_LIMIT, count=TOTAL_SIZE_LIMIT_BYTES))
    if problems:
        raise PublisherError(*problems)
    return candidates, sums, sizes


def report(notices: Sequence[Notice]) -> int:
    """End the command with the row of its first notice (``held_output.show_notices``), or 0 when there is none."""
    return show_notices(notices) if notices else 0


@operator_command
def main(argv: Sequence[str] | None = None) -> int:
    """Run ``build``, ``check`` or ``tracks`` and return 1 on any problem, with its cause on standard error."""
    parser = QuietParser(prog=PROGRAM, description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=["build", "check", "tracks"])
    parser.add_argument("--release", type=Path, default=RELEASE_FILE, help="the release pin")
    parser.add_argument("--candidates", type=Path, default=CANDIDATES_FILE, help="check and tracks: the tracked candidate file")
    parser.add_argument("--tracks", type=Path, default=VERIFIED_TRACKS_FILE, help="build and check: the verified track file")
    parser.add_argument("--case-files", type=Path, help="tracks: the folder that holds the case files of the development candidates")
    parser.add_argument("--output", type=Path, help="build and tracks: where to write the new file")
    args = parser.parse_args(argv)
    if args.command == "build" and args.output is None:
        return show_notices((Notice(Code.BUILD_NEEDS_OUTPUT),))
    if args.command == "tracks" and (args.output is None or args.case_files is None):
        return show_notices((Notice(Code.TRACKS_NEEDS),))
    try:
        if args.command != "check":
            check_new_output(args.output)
        if args.command == "tracks":
            listed = read_candidates(args.candidates)
            if problems := candidate_problems(listed):
                return report(problems)
            entries = derive_verified_tracks(listed, args.case_files)
            write_new_file(args.output, format_verified_tracks(entries))
            sys.stdout.write(f"{render(Notice(Code.VERIFIED_WROTE, count=len(entries)))}\n")
            return 0
        tracked = read_candidates(args.candidates) if args.command == "check" else []
        verified = read_verified_tracks(args.tracks)
        candidates, sums, sizes = rebuild(args.release, verified)
        if args.command == "build":
            write_new_file(args.output, format_candidates(candidates))
            sys.stdout.write(f"{render(Notice(Code.WROTE, count=len(candidates)))}\n")
            return 0
        problems = candidate_problems(tracked) + listing_problems(tracked, sums, sizes) + difference_problems(tracked, candidates)
        problems += verified_track_problems(tracked, verified)
    except ClosedError as error:
        return report(error.notices)
    if not problems:
        sys.stdout.write(f"{render(Notice(Code.CHECKED, count=len(tracked), total=SEED))}\n")
    return report(problems)


if __name__ == "__main__":
    sys.exit(main())
