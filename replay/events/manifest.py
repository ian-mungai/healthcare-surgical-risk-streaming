"""The manifest of expected events, and its comparison with what Kafka and the replay's admissions hold.

The manifest is derived from the decoded case files and the frozen schedule only. It never reads what the replay sent or admitted. It has its own code for the
waveform seconds (sample by sample, from the exact encoded values) and for the payloads, so a mistake in the replay's code is not a mistake in the manifest.
It lists every event of every admitted occurrence with its ID, its due replay time, whether it is due inside the half-open window and the digest of its
decoded payload. A string event and a marker keep their payload too, so their text and their kind can be read in a report.

The number of events and of occurrences grows with the length of a run. The ``manifest`` and ``compare`` commands therefore keep both in a private database
on disk: ``spooled_manifest`` derives and writes the file one case at a time, and ``spool_manifest_file`` reads it back piece by piece and keeps only what the
comparison uses. ``build_manifest`` and ``Manifest`` hold every event in memory, for a short run. There is one comparison, over such a database, for both.

An event is due inside its case, as ``replay/events/stream.py`` says. An admitted occurrence plays in full, also after the window ends (the drain). So the
manifest lists every event of every admitted occurrence, flags each by whether it is due inside the window, and ``compare`` can check all of them or only those
due inside the window.
"""

from __future__ import annotations

import math
import sqlite3
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from fractions import Fraction
from itertools import groupby
from operator import itemgetter
from typing import Any, TextIO

from features.sampling import ANONYMISED_START
from replay.events.errors import EventModelError
from replay.events.identity import Marker, Occurrence, marker_event_id, source_event_id
from replay.events.json_stream import JsonStream, array_pieces, json_text, member_pieces, object_pieces
from replay.events.payload import is_digest, payload_digest
from replay.events.recording import CaseRecording, CaseTimes, WaveformTrack
from replay.events.schedule import FrozenSchedule, ScheduledOccurrence, admitted_by_room, admitted_occurrences
from replay.events.spool import claimed_names, private_spool
from replay.events.waveform import MICROSECONDS, RATE_REFUSAL
from scripts.ingestion.closed import strict_json

MANIFEST_FORMAT = "replay_manifest_2"
REPORT_LINES_PER_KIND = 20
MANIFEST_SPOOL_REFUSAL = "the expected events cannot be spooled to disk"
COMPARISON_SPOOL_REFUSAL = "the manifest and the observed messages cannot be spooled to disk"
NOT_A_MANIFEST = "the manifest file is not a manifest of this format"
# The fields that a manifest file holds, and those of them whose values the comparison keeps while it reads the others piece by piece or lets them go.
FILE_FIELDS = ("format", "run_id", "schedule_sha256", "first_due_us", "window_start_us", "window_end_us", "occurrences", "events")
KEPT_FIELDS = ("format", "first_due_us")
# The expected events wait in the order of the manifest file, which is the primary key, and the unique index refuses an ID that comes twice.
ROW_TABLE = "CREATE TABLE ordered (due_us INTEGER NOT NULL, event_id TEXT NOT NULL, line TEXT NOT NULL, PRIMARY KEY (due_us, event_id)) WITHOUT ROWID"
ROW_IDS = "CREATE UNIQUE INDEX ordered_ids ON ordered (event_id)"
# The admitted occurrences wait in the order of their names, which is the order of the manifest file, and are read case by case in their play order.
PLAYED_TABLE = (
    "CREATE TABLE played (occurrence_id TEXT PRIMARY KEY, case_id INTEGER NOT NULL, repeat INTEGER NOT NULL, room INTEGER NOT NULL, start_us INTEGER NOT NULL, "
    "sequence INTEGER NOT NULL) WITHOUT ROWID"
)
PLAYED_ORDER = "CREATE UNIQUE INDEX played_order ON played (case_id, start_us, sequence)"
# The two sides of a comparison, each by event ID: what an event must be, and how often its ID was received, the first digest and whether another differed.
EXPECTED_TABLE = (
    "CREATE TABLE expected (event_id TEXT PRIMARY KEY, occurrence_id TEXT NOT NULL, due_us INTEGER NOT NULL, in_window INTEGER NOT NULL, "
    "digest TEXT NOT NULL) WITHOUT ROWID"
)
SEEN_TABLE = "CREATE TABLE seen (event_id TEXT PRIMARY KEY, copies INTEGER NOT NULL, digest TEXT, differs INTEGER NOT NULL) WITHOUT ROWID"
# The occurrences of the manifest, each with how many of its events are required and how many of those are missing, and the occurrences that were admitted.
LISTED_TABLE = "CREATE TABLE listed (occurrence_id TEXT PRIMARY KEY, required INTEGER NOT NULL, lost INTEGER NOT NULL) WITHOUT ROWID"
ADMITTED_TABLE = "CREATE TABLE admitted (occurrence_id TEXT PRIMARY KEY) WITHOUT ROWID"


class ManifestError(EventModelError):
    """The manifest cannot be built or read."""


@dataclass(frozen=True, slots=True)
class ExpectedEvent:
    event_id: str
    kind: str
    room: int
    occurrence_id: str
    due_us: int
    in_window: bool
    payload_sha256: str
    payload: dict[str, Any] | None


@dataclass(frozen=True, slots=True)
class ExpectedOccurrence:
    room: int
    start_us: int
    sequence: int


@dataclass(frozen=True, slots=True)
class Manifest:
    run_id: str
    schedule_sha256: str
    first_due_us: int
    window_start_us: int
    window_end_us: int
    occurrences: dict[str, ExpectedOccurrence]
    events: dict[str, ExpectedEvent]

    @property
    def first_due_event_ids(self) -> frozenset[str]:
        return frozenset(event.event_id for event in self.events.values() if event.due_us == self.first_due_us)

    def to_json(self) -> str:
        fields = manifest_fields(self.run_id, self.schedule_sha256, self.first_due_us, self.window_start_us, self.window_end_us)
        occurrences = (occurrence_member(key, value.room, value.start_us, value.sequence) for key, value in sorted(self.occurrences.items()))
        ordered = sorted(self.events.values(), key=lambda event: (event.due_us, event.event_id))
        return "".join(manifest_pieces(fields, occurrences, (event_row(event) for event in ordered)))

    @classmethod
    def from_json(cls, text: str) -> Manifest:
        try:
            document = strict_json(text)
            if document["format"] != MANIFEST_FORMAT:
                raise ManifestError("the manifest is not of this format")
            return cls(
                document["run_id"],
                document["schedule_sha256"],
                instant(document["first_due_us"]),
                document["window_start_us"],
                document["window_end_us"],
                {key: ExpectedOccurrence(*map(instant, value)) for key, value in document["occurrences"].items()},
                {row.event_id: row for row in map(expected_row, document["events"])},
            )
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            if isinstance(error, ManifestError):
                raise
            raise ManifestError(NOT_A_MANIFEST) from None


def instant(value: object) -> int:
    """A number of a manifest file that is a whole number, or the file is refused: its first due instant, which the report may name, and each of the three
    numbers of an occurrence."""
    if type(value) is not int:
        raise ManifestError(NOT_A_MANIFEST)
    return value


def expected_row(values: Any) -> ExpectedEvent:
    """One row of a manifest file as its event. A row whose compared fields are not of their types, or whose digest is not a digest, is refused."""
    row = ExpectedEvent(*values)
    if not (
        isinstance(row.event_id, str)
        and isinstance(row.occurrence_id, str)
        and type(row.due_us) is int
        and isinstance(row.in_window, bool)
        and is_digest(row.payload_sha256)
    ):
        raise ManifestError(NOT_A_MANIFEST)
    return row


def manifest_fields(run_id: str, schedule_sha256: str, first_due_us: int, window_start_us: int, window_end_us: int) -> dict[str, Any]:
    """The fields of the manifest file beside its occurrences and its events."""
    return {
        "format": MANIFEST_FORMAT,
        "run_id": run_id,
        "schedule_sha256": schedule_sha256,
        "first_due_us": first_due_us,
        "window_start_us": window_start_us,
        "window_end_us": window_end_us,
    }


def occurrence_member(occurrence_id: str, room: int, start_us: int, sequence: int) -> tuple[str, str]:
    return occurrence_id, json_text([room, start_us, sequence])


def event_row(event: ExpectedEvent) -> str:
    return json_text([event.event_id, event.kind, event.room, event.occurrence_id, event.due_us, event.in_window, event.payload_sha256, event.payload])


def manifest_pieces(fields: Mapping[str, Any], occurrences: Iterable[tuple[str, str]], rows: Iterable[str]) -> Iterator[str]:
    """The manifest file in pieces. ``occurrences`` are its occurrences in the order of their names (``occurrence_member``), and ``rows`` are the rows of its
    events, in the order of their due instant and then of their ID."""
    return object_pieces(fields, {"occurrences": member_pieces(occurrences), "events": array_pieces(rows)})


def reference_seconds(track: WaveformTrack) -> dict[int, tuple[int, list[float]]]:
    """Each second of a waveform as ``(offset of its first sample, its raw samples)``, derived sample by sample from the exact encoded values.

    The time of a sample is the packet's encoded start, minus the anonymised start, plus its index over the rate, with every term an exact fraction and nothing
    rounded before the floor. It shares no step with ``features.sampling.packet_pieces``, which cuts whole packets.
    """
    if not math.isfinite(track.sample_rate) or track.sample_rate <= 0:
        raise ManifestError(RATE_REFUSAL)
    rate, origin = Fraction(track.sample_rate), Fraction(ANONYMISED_START)
    seconds: dict[int, tuple[int, list[float]]] = {}
    for record in track.records:
        if not math.isfinite(record.start_s):
            raise ManifestError("a waveform packet's start must be a finite number")
        for index, raw in enumerate(record.samples):
            instant = Fraction(record.start_s) - origin + Fraction(index) / rate
            second = math.floor(instant)
            if second not in seconds:
                seconds[second] = (math.floor((instant - second) * MICROSECONDS), [])
            seconds[second][1].append(float(raw))
    return seconds


def expected_events(frozen: FrozenSchedule, scheduled: ScheduledOccurrence, recording: CaseRecording) -> Iterator[ExpectedEvent]:
    """The events one admitted occurrence must send, with the code of the manifest, each made when it is asked for."""
    run, occurrence = frozen.plan.run_id, scheduled.occurrence

    caseend = recording.times.caseend_us

    def expected(kind: str, event_id: str, due_offset_us: int, payload: dict[str, Any], *, keep: bool) -> ExpectedEvent:
        due = scheduled.start_us + (0 if due_offset_us < 0 else caseend if due_offset_us > caseend else due_offset_us)
        payload["event_id"] = event_id
        payload["replay_time_us"] = due
        in_window = frozen.window_start_us <= due < frozen.window_end_us
        return ExpectedEvent(event_id, kind, occurrence.room, occurrence.id, due, in_window, payload_digest(payload), payload if keep else None)

    def base() -> dict[str, Any]:
        return {"run_id": run, "room": occurrence.room, "occurrence_id": occurrence.id, "case_id": occurrence.case_id}

    for numeric in recording.numeric:
        seen: dict[int, int] = {}
        for time, value in numeric.readings:
            rank = seen.get(time, 0)
            seen[time] = rank + 1
            identity = source_event_id(run, occurrence.room, occurrence.id, numeric.name, time, rank)
            fields = {"track": numeric.name, "case_time_us": time, "discriminator": rank, "value": float(value)}
            yield expected("numeric", identity, time, base() | fields, keep=False)
    for strings in recording.strings:
        seen = {}
        for position, (time, text) in enumerate(strings.readings):
            rank = seen.get(time, 0)
            seen[time] = rank + 1
            identity = source_event_id(run, occurrence.room, occurrence.id, strings.name, time, rank)
            fields = {
                "track": strings.name,
                "case_time_us": time,
                "discriminator": rank,
                "text": text,
                "source_id": f"{occurrence.case_id}/{strings.name}/{position}",
            }
            yield expected("string", identity, time, base() | fields, keep=True)
    for waveform in recording.waveforms:
        for second, (offset, samples) in sorted(reference_seconds(waveform).items()):
            identity = source_event_id(run, occurrence.room, occurrence.id, waveform.name, second * MICROSECONDS, 0)
            fields = {
                "track": waveform.name,
                "case_time_us": second * MICROSECONDS,
                "discriminator": 0,
                "unit": waveform.unit,
                "sample_rate": float(waveform.sample_rate),
                "gain": float(waveform.gain),
                "offset": float(waveform.offset),
                "sample_format": int(waveform.sample_format),
                "start_offset_us": offset,
                "samples": samples,
            }
            yield expected("waveform", identity, (second + 1) * MICROSECONDS, base() | fields, keep=False)
    markers: tuple[tuple[Marker, int], ...] = (
        ("op_start", recording.times.opstart_us),
        ("final_score", recording.times.opend_us),
        ("case_end", recording.times.caseend_us),
    )
    for marker, time in markers:
        identity = marker_event_id(run, occurrence.room, occurrence.id, marker, time)
        yield expected(marker, identity, time, base() | {"marker": marker.upper(), "case_time_us": time}, keep=True)


def expected_occurrences(frozen: FrozenSchedule) -> dict[str, ExpectedOccurrence]:
    return {
        scheduled.occurrence.id: ExpectedOccurrence(scheduled.occurrence.room, scheduled.start_us, scheduled.occurrence.sequence)
        for scheduled in admitted_occurrences(frozen)
    }


def case_events(frozen: FrozenSchedule, played: Iterable[ScheduledOccurrence], recording: CaseRecording) -> Iterator[ExpectedEvent]:
    """The events of the admitted occurrences ``played`` of one case."""
    for scheduled in played:
        yield from expected_events(frozen, scheduled, recording)


def spool_played(spool: sqlite3.Connection, frozen: FrozenSchedule) -> int:
    """Keep every admitted occurrence in the ``played`` table of ``spool``, one at a time, and return their number."""
    spool.execute(PLAYED_TABLE)
    spool.execute(PLAYED_ORDER)
    count = 0
    for scheduled in admitted_by_room(frozen):
        made = scheduled.occurrence
        spool.execute("INSERT INTO played VALUES (?, ?, ?, ?, ?, ?)", (made.id, made.case_id, made.repeat, made.room, scheduled.start_us, made.sequence))
        count += 1
    return count


def played_of(spool: sqlite3.Connection, times: CaseTimes) -> Iterator[ScheduledOccurrence]:
    """The admitted occurrences of one case, in the order of their start, then of their place in the play order."""
    for repeat, room, start_us, sequence in spool.execute(
        "SELECT repeat, room, start_us, sequence FROM played WHERE case_id = ? ORDER BY start_us, sequence", (times.case_id,)
    ):
        yield ScheduledOccurrence(Occurrence(sequence, times.case_id, repeat, room), times, start_us)


def run_events(spool: sqlite3.Connection, frozen: FrozenSchedule, recording_of: Callable[[int], CaseRecording]) -> Iterator[ExpectedEvent]:
    """Every event of every occurrence in the ``played`` table of ``spool`` (``spool_played``), case by case in the order of the case numbers.
    ``recording_of`` is asked once for each case, and the recording of a case is let go before the next one is asked for, so one recording is held at a
    time."""
    times = {case.case_id: case for case in frozen.plan.cases}
    for (case,) in spool.execute("SELECT DISTINCT case_id FROM played ORDER BY case_id"):
        yield from case_events(frozen, played_of(spool, times[case]), recording_of(case))


def twice(event_id: str) -> ManifestError:
    return ManifestError(f"two expected events have the ID {event_id}")


def nothing_due_first(frozen: FrozenSchedule) -> ManifestError:
    return ManifestError(f"no expected event is due at the frozen first due instant {frozen.first_due_us}")


def build_manifest(frozen: FrozenSchedule, recordings: Mapping[int, CaseRecording]) -> Manifest:
    """The manifest of a frozen schedule over the decoded recordings of its cases, whole in memory."""

    def recording_of(case: int) -> CaseRecording:
        if case not in recordings:
            raise ManifestError(f"case {case} has no decoded recording")
        return recordings[case]

    events: dict[str, ExpectedEvent] = {}
    with private_spool(MANIFEST_SPOOL_REFUSAL) as spool:
        spool_played(spool, frozen)
        for event in run_events(spool, frozen, recording_of):
            if event.event_id in events:
                raise twice(event.event_id)
            events[event.event_id] = event
    occurrences = expected_occurrences(frozen)
    manifest = Manifest(frozen.plan.run_id, frozen.sha256, frozen.first_due_us, frozen.window_start_us, frozen.window_end_us, occurrences, events)
    if not manifest.first_due_event_ids:
        raise nothing_due_first(frozen)
    return manifest


@dataclass(frozen=True, slots=True)
class SpooledManifest:
    """A manifest whose events and occurrences wait on disk: how many events and occurrences it holds, and its file in pieces, which can be read once."""

    events: int
    occurrences: int
    pieces: Iterator[str]


@contextmanager
def spooled_manifest(frozen: FrozenSchedule, recording_of: Callable[[int], CaseRecording]) -> Iterator[SpooledManifest]:
    """The manifest of ``build_manifest``, with the same refusals, all made before it is given, and its file byte for byte, with its events and occurrences
    on disk.

    A failure of the scratch database, also while the pieces are read, is a ``SpoolError``."""
    with private_spool(MANIFEST_SPOOL_REFUSAL) as spool:
        spool.execute(ROW_TABLE)
        spool.execute(ROW_IDS)
        occurrences = spool_played(spool, frozen)
        count = 0
        for event in run_events(spool, frozen, recording_of):
            try:
                spool.execute("INSERT INTO ordered VALUES (?, ?, ?)", (event.due_us, event.event_id, event_row(event)))
            except sqlite3.IntegrityError:
                raise twice(event.event_id) from None
            count += 1
        if spool.execute("SELECT 1 FROM ordered WHERE due_us = ? LIMIT 1", (frozen.first_due_us,)).fetchone() is None:
            raise nothing_due_first(frozen)
        fields = manifest_fields(frozen.plan.run_id, frozen.sha256, frozen.first_due_us, frozen.window_start_us, frozen.window_end_us)
        members = (occurrence_member(*row) for row in spool.execute("SELECT occurrence_id, room, start_us, sequence FROM played ORDER BY occurrence_id"))
        rows = (line for (line,) in spool.execute("SELECT line FROM ordered ORDER BY due_us, event_id"))
        yield SpooledManifest(count, occurrences, manifest_pieces(fields, members, rows))


@dataclass(frozen=True, slots=True)
class Observed:
    """What a run left behind: the digests of the payloads received under each event ID, the occurrences the replay admitted and its first send."""

    events: Mapping[str, Sequence[str]]
    admitted: frozenset[str]
    first_send_event_id: str | None


@dataclass(frozen=True, slots=True)
class Report:
    missing_ids: tuple[str, ...]
    unexpected_ids: tuple[str, ...]
    payload_mismatches: tuple[tuple[str, str, str], ...]
    conflicting_duplicates: tuple[str, ...]
    duplicate_count: int
    missing_occurrences: tuple[str, ...]
    partial_occurrences: tuple[str, ...]
    missing_admissions: tuple[str, ...]
    unexpected_admissions: tuple[str, ...]
    first_send_ok: bool
    first_send_detail: str
    missing_count: int
    unexpected_count: int
    mismatch_count: int
    conflict_count: int

    @property
    def ok(self) -> bool:
        return (
            not (
                self.missing_ids
                or self.unexpected_ids
                or self.payload_mismatches
                or self.conflicting_duplicates
                or self.missing_admissions
                or self.unexpected_admissions
            )
            and self.first_send_ok
        )

    def failures(self) -> tuple[str, ...]:
        """One line for each failure, each naming IDs. A long list shows its first IDs and the count."""

        def listed(label: str, items: Sequence[str], total: int | None = None) -> list[str]:
            shown = list(items[:REPORT_LINES_PER_KIND])
            lines = [f"{label}: {item}" for item in shown]
            more = (len(items) if total is None else total) - len(shown)
            return lines + ([f"{label}: and {more} more"] if more > 0 else [])

        changed = [f"{key} expected {expected[:12]} observed {seen[:12]}" for key, expected, seen in self.payload_mismatches]
        lines = listed("missing occurrence", self.missing_occurrences)
        lines += listed("occurrence with missing events", self.partial_occurrences)
        lines += listed("missing event ID", self.missing_ids, self.missing_count)
        lines += listed("unexpected event ID", self.unexpected_ids, self.unexpected_count)
        lines += listed("payload differs", changed, self.mismatch_count)
        lines += listed("one ID with different payloads", self.conflicting_duplicates, self.conflict_count)
        lines += listed("occurrence not admitted", self.missing_admissions)
        lines += listed("occurrence admitted but not scheduled", self.unexpected_admissions)
        if not self.first_send_ok:
            lines.append(f"first send: {self.first_send_detail}")
        return tuple(lines)


class Listing[T]:
    """The items of one list of a report, in the order they come: how many there are, and the first ``limit`` of them, or all with no limit."""

    def __init__(self, limit: int | None) -> None:
        self.limit = limit
        self.kept: list[T] = []
        self.count = 0

    def add(self, item: T) -> None:
        if self.limit is None or self.count < self.limit:
            self.kept.append(item)
        self.count += 1


def comparison_tables(spool: sqlite3.Connection) -> None:
    for table in (EXPECTED_TABLE, SEEN_TABLE, LISTED_TABLE, ADMITTED_TABLE):
        spool.execute(table)


def spool_listed(spool: sqlite3.Connection, occurrence_id: str) -> None:
    """Keep one occurrence of the manifest."""
    spool.execute("INSERT INTO listed VALUES (?, 0, 0)", (occurrence_id,))


def spool_admitted(spool: sqlite3.Connection, occurrence_id: str) -> None:
    """Keep one occurrence that the replay admitted."""
    spool.execute("INSERT INTO admitted VALUES (?)", (occurrence_id,))


def listed_count(spool: sqlite3.Connection) -> int:
    return int(spool.execute("SELECT COUNT(*) FROM listed").fetchone()[0])


def spool_expected(spool: sqlite3.Connection, event_id: str, occurrence_id: str, due_us: int, in_window: bool, digest: str) -> None:
    """Keep what one event of the manifest must be. A later row of one ID takes the place of an earlier one."""
    spool.execute("INSERT OR REPLACE INTO expected VALUES (?, ?, ?, ?, ?)", (event_id, occurrence_id, due_us, in_window, digest))


def spool_seen(spool: sqlite3.Connection, event_id: str, digests: Iterable[str]) -> None:
    """Keep what the comparison needs of the digests received under one ID, which are read once."""
    copies, first, differs = 0, None, False
    for digest in digests:
        if copies == 0:
            first = digest
        elif digest != first:
            differs = True
        copies += 1
    spool.execute("INSERT INTO seen VALUES (?, ?, ?, ?)", (event_id, copies, first, differs))


def expected_count(spool: sqlite3.Connection) -> int:
    return int(spool.execute("SELECT COUNT(*) FROM expected").fetchone()[0])


def spool_manifest_file(spool: sqlite3.Connection, source: TextIO) -> int:
    """Read a manifest file piece by piece into the ``expected`` and ``listed`` tables of ``spool``, and return its first due instant. Refuse what
    ``Manifest.from_json`` refuses. A member that the comparison does not use is read and let go."""
    try:
        stream = JsonStream(source)
        present: set[str] = set()
        kept: dict[str, Any] = {}
        for name in stream.members(claimed_names(spool, "manifest")):
            if name == "events":
                spool_rows(spool, stream)
            elif name == "occurrences":
                spool_occurrences(spool, stream)
            else:
                value = stream.value()
                if name in KEPT_FIELDS:
                    kept[name] = value
            if name in FILE_FIELDS:
                present.add(name)
        stream.end()
        if kept["format"] != MANIFEST_FORMAT:
            raise ManifestError("the manifest is not of this format")
        if present != set(FILE_FIELDS):
            raise ManifestError(NOT_A_MANIFEST)
        return instant(kept["first_due_us"])
    except UnicodeDecodeError:
        raise
    except (ValueError, KeyError, TypeError, OverflowError) as error:
        if isinstance(error, ManifestError):
            raise
        raise ManifestError(NOT_A_MANIFEST) from None


def spool_rows(spool: sqlite3.Connection, stream: JsonStream) -> None:
    """The rows of the manifest's events, one at a time."""
    for _ in stream.elements():
        row = expected_row(stream.value())
        spool_expected(spool, row.event_id, row.occurrence_id, row.due_us, row.in_window, row.payload_sha256)


def spool_occurrences(spool: sqlite3.Connection, stream: JsonStream) -> None:
    """The occurrences of the manifest, one at a time."""
    for occurrence_id in stream.members(lambda name: spool.execute("SELECT 1 FROM listed WHERE occurrence_id = ?", (name,)).fetchone() is None):
        ExpectedOccurrence(*map(instant, stream.value()))
        spool_listed(spool, occurrence_id)


def spooled_report(
    spool: sqlite3.Connection,
    first_due_us: int,
    first_send_event_id: str | None,
    *,
    window_only: bool,
    limit: int | None,
) -> Report:
    """The comparison of the ``expected``, ``seen``, ``listed`` and ``admitted`` tables. Each list of events in the report holds its first ``limit`` items
    (all with no limit), in the order of the event IDs, beside its whole count. Each list of occurrences is whole, so memory holds those items and the names of
    the occurrences that the report names."""
    missing: Listing[str] = Listing(limit)
    unexpected: Listing[str] = Listing(limit)
    mismatches: Listing[tuple[str, str, str]] = Listing(limit)
    conflicts: Listing[str] = Listing(limit)
    duplicates = 0
    compared = spool.execute(
        "SELECT e.event_id, e.occurrence_id, e.in_window, s.event_id IS NULL FROM expected AS e LEFT JOIN seen AS s ON s.event_id = e.event_id "
        "ORDER BY e.event_id"
    )
    # The events of one occurrence stand together in the order of their IDs; an occurrence whose events do not is counted in more than one step.
    for occurrence_id, events in groupby((row for row in compared if row[2] or not window_only), key=itemgetter(1)):
        required = lost = 0
        for event_id, _, _, absent in events:
            if absent:
                missing.add(event_id)
            required += 1
            lost += absent
        spool.execute("UPDATE listed SET required = required + ?, lost = lost + ? WHERE occurrence_id = ?", (required, lost, occurrence_id))
    for event_id, copies, digest, differs, wanted in spool.execute(
        "SELECT s.event_id, s.copies, s.digest, s.differs, e.digest FROM seen AS s LEFT JOIN expected AS e ON e.event_id = s.event_id ORDER BY s.event_id"
    ):
        if wanted is None:
            unexpected.add(event_id)
        elif differs:
            conflicts.add(event_id)
        else:
            if copies > 1:
                duplicates += 1
            if copies and digest != wanted:
                mismatches.add((event_id, wanted, digest))

    def named(query: str) -> tuple[str, ...]:
        return tuple(name for (name,) in spool.execute(query))

    gone = named("SELECT occurrence_id FROM listed WHERE required > 0 AND lost = required ORDER BY occurrence_id")
    partial = named("SELECT occurrence_id FROM listed WHERE lost > 0 AND lost < required ORDER BY occurrence_id")
    not_admitted = named("SELECT occurrence_id FROM listed WHERE occurrence_id NOT IN (SELECT occurrence_id FROM admitted) ORDER BY occurrence_id")
    not_scheduled = named("SELECT occurrence_id FROM admitted WHERE occurrence_id NOT IN (SELECT occurrence_id FROM listed) ORDER BY occurrence_id")
    sent = spool.execute("SELECT due_us FROM expected WHERE event_id = ?", (first_send_event_id,)).fetchone()
    first_ok = bool(first_send_event_id) and sent is not None and sent[0] == first_due_us
    if first_send_event_id is None:
        detail = "no first send was recorded"
    elif first_ok:
        detail = "the first send is an event due at the first due instant"
    elif sent is not None:
        detail = f"{first_send_event_id} is not due at the first due instant {first_due_us}"
    else:
        detail = f"{first_send_event_id} is not an expected event"
    return Report(
        tuple(missing.kept),
        tuple(unexpected.kept),
        tuple(mismatches.kept),
        tuple(conflicts.kept),
        duplicates,
        gone,
        partial,
        not_admitted,
        not_scheduled,
        first_ok,
        detail,
        missing.count,
        unexpected.count,
        mismatches.count,
        conflicts.count,
    )


def compare(manifest: Manifest, observed: Observed, *, window_only: bool = False) -> Report:
    """Compare what a run left behind with the manifest. With ``window_only`` the events due after the window (the drain) are not required. Every list of
    the report is whole."""
    with private_spool(COMPARISON_SPOOL_REFUSAL) as spool:
        comparison_tables(spool)
        for key, event in manifest.events.items():
            spool_expected(spool, key, event.occurrence_id, event.due_us, event.in_window, event.payload_sha256)
        for key, digests in observed.events.items():
            spool_seen(spool, key, digests)
        for occurrence_id in manifest.occurrences:
            spool_listed(spool, occurrence_id)
        for occurrence_id in observed.admitted:
            spool_admitted(spool, occurrence_id)
        return spooled_report(spool, manifest.first_due_us, observed.first_send_event_id, window_only=window_only, limit=None)
