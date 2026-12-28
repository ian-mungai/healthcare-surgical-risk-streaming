"""The files of the check of what Kafka holds: the observed messages and their comparison with the manifest.

``observed_chunks`` is the digest of every payload read from the topics under its event ID, as the text of the observed file in pieces, and
``observed_document`` is that text whole. ``compare_files`` compares a manifest file, an observed file and the saved state file of the replay, which holds the
occurrences it admitted and its first send, without holding any of them whole. ``observed_from`` joins an observed text with a saved state into the
``Observed`` that ``compare`` takes, whole in memory. This module imports no Kafka library, so the acceptance test can plant a fault in the observed files on
the computer that runs it and compare again.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO

from replay.events.json_stream import JsonStream, json_text, object_pieces
from replay.events.manifest import (
    COMPARISON_SPOOL_REFUSAL,
    REPORT_LINES_PER_KIND,
    Observed,
    Report,
    comparison_tables,
    expected_count,
    listed_count,
    spool_admitted,
    spool_manifest_file,
    spool_seen,
    spooled_report,
)
from replay.events.payload import is_digest, payload_digest
from replay.events.run import NOT_A_STATE, STATE_FIELDS, FixedReplayError, ReplayError, RunState, saved_instant
from replay.events.spool import claimed_names, private_spool
from scripts.ingestion.closed import strict_json

OBSERVED_FORMAT = "replay_observed_1"
NOT_OBSERVED = "the observed file is not of this format"
OBSERVE_SPOOL_REFUSAL = "the digests of the observed messages cannot be spooled to disk"
# The digests wait on disk in the order of the observed file: by event ID, then by topic, partition and offset, which is the primary key.
SPOOL_TABLE = (
    "CREATE TABLE spool (event_id TEXT NOT NULL, topic TEXT NOT NULL, part INTEGER NOT NULL, position INTEGER NOT NULL, digest TEXT NOT NULL, "
    "PRIMARY KEY (event_id, topic, part, position)) WITHOUT ROWID"
)


@dataclass(frozen=True, slots=True)
class Received:
    """One message read back from a topic: where it was, the content ID in its first bytes and its decoded payload.

    ``appended_ms`` is the broker's own append time in milliseconds since the epoch, for a message of a topic that stamps it (``LogAppendTime``), and None for a
    message that carries its producer's time or none."""

    topic: str
    partition: int
    offset: int
    content_id: int
    record_name: str
    payload: dict[str, Any]
    appended_ms: int | None = None


def observed_document(received: Iterable[Received], run_id: str) -> str:
    """The whole text of ``observed_chunks``, for a short run: the text holds every digest."""
    return "".join(observed_chunks(received, run_id))


def observed_chunks(received: Iterable[Received], run_id: str) -> Iterator[str]:
    """The observed file for one run, as one JSON text in pieces: for each event ID, the digests of the payloads received under it, by partition and then by
    offset.

    It also holds the count of messages of each topic, the content IDs found in the first bytes of the messages of each record name, the partitions that each
    room's messages used and the number of times that the replay time went backwards between two messages of one partition in the order of their offsets.

    The messages are read once, as ``read_messages`` hands them over: those of one partition in the order of their offsets (any other order is refused),
    those of different partitions interleaved in any way. The first piece comes after the last message. No message and no payload is kept, and what grows with
    the messages, the digests, waits in a private database on disk (``private_spool``). Memory holds the counts, the last offset and replay time of each
    partition and the database's page cache.
    """
    with private_spool(OBSERVE_SPOOL_REFUSAL) as spool:
        spool.execute(SPOOL_TABLE)
        summary = spool_digests(spool, received, run_id)
        yield from object_pieces(summary, {"events": event_chunks(spool)})


def spool_digests(spool: sqlite3.Connection, received: Iterable[Received], run_id: str) -> dict[str, Any]:
    """Put the digest of every message of the run in the spool and return the rest of the observed file's fields."""
    topics: dict[str, int] = {}
    content_ids: dict[str, set[int]] = {}
    room_partitions: dict[str, set[int]] = {}
    offsets: dict[tuple[str, int], int] = {}
    last: dict[tuple[str, int], int] = {}
    regressions = 0
    for message in received:
        key = (message.topic, message.partition)
        if message.offset <= offsets.get(key, -1):
            raise ValueError("the messages of a partition did not come in the order of their offsets")
        offsets[key] = message.offset
        payload = message.payload
        if payload.get("run_id") != run_id:
            continue
        row = (str(payload["event_id"]), message.topic, message.partition, message.offset, payload_digest(payload))
        spool.execute("INSERT INTO spool VALUES (?, ?, ?, ?, ?)", row)
        topics[message.topic] = topics.get(message.topic, 0) + 1
        content_ids.setdefault(message.record_name, set()).add(message.content_id)
        room_partitions.setdefault(str(payload["room"]), set()).add(message.partition)
        if payload["replay_time_us"] < last.get(key, payload["replay_time_us"]):
            regressions += 1
        last[key] = payload["replay_time_us"]
    return {
        "format": OBSERVED_FORMAT,
        "run_id": run_id,
        "messages": sum(topics.values()),
        "topics": topics,
        "content_ids": {topic: sorted(ids) for topic, ids in content_ids.items()},
        "room_partitions": {room: sorted(partitions) for room, partitions in room_partitions.items()},
        "replay_time_regressions": regressions,
    }


def event_chunks(spool: sqlite3.Connection) -> Iterator[str]:
    """The object of the event IDs, each with the list of its digests, read from the spool in its key's order, one digest at a time."""
    yield "{"
    previous: str | None = None
    for event_id, digest in spool.execute("SELECT event_id, digest FROM spool ORDER BY event_id, topic, part, position"):
        if event_id == previous:
            yield "," + json_text(digest)
        else:
            yield ("" if previous is None else "],") + json_text(event_id) + ":[" + json_text(digest)
            previous = event_id
    yield "}" if previous is None else "]}"


def run_facts(state: RunState | None) -> tuple[frozenset[str], str | None]:
    """The occurrences that the saved state holds as admitted, and the event ID of its first send."""
    admitted = frozenset(state.admissions) if state is not None else frozenset()
    first = state.first_send.event_id if state is not None and state.first_send is not None else None
    return admitted, first


def observed_from(observed_text: str, state: RunState | None) -> Observed:
    document = strict_json(observed_text)
    if not isinstance(document, dict) or document.get("format") != OBSERVED_FORMAT:
        raise ValueError(NOT_OBSERVED)
    events = document.get("events")
    if not isinstance(events, dict) or not all(isinstance(digests, list) and all(map(is_digest, digests)) for digests in events.values()):
        raise ValueError(NOT_OBSERVED)
    admitted, first = run_facts(state)
    return Observed(events, admitted, first)


def spool_observed_file(spool: sqlite3.Connection, source: TextIO) -> None:
    """Read an observed file piece by piece into the ``seen`` table of ``spool``. A file whose ``events`` are not an object of lists of digests is refused, as
    is one of another format. A member that the comparison does not use is read and let go."""
    stream = JsonStream(source)
    found_format = None
    events_read = False
    for name in stream.members(claimed_names(spool, "observed")):
        if name == "events":
            spool_events(spool, stream)
            events_read = True
        elif name == "format":
            found_format = stream.value()
        else:
            stream.value()
    stream.end()
    if found_format != OBSERVED_FORMAT or not events_read:
        raise ValueError(NOT_OBSERVED)


def spool_events(spool: sqlite3.Connection, stream: JsonStream) -> None:
    """The digests of each event ID, one at a time."""
    if stream.peek() != "{":
        raise ValueError(NOT_OBSERVED)
    for event_id in stream.members(lambda name: spool.execute("SELECT 1 FROM seen WHERE event_id = ?", (name,)).fetchone() is None):
        if stream.peek() != "[":
            raise ValueError(NOT_OBSERVED)
        spool_seen(spool, event_id, digests_of(stream))


def digests_of(stream: JsonStream) -> Iterator[str]:
    for _ in stream.elements():
        digest = stream.value()
        if not is_digest(digest):
            raise ValueError(NOT_OBSERVED)
        yield digest


def spool_state_file(spool: sqlite3.Connection, saved: Path) -> str | None:
    """Keep the occurrences that the saved state file holds as admitted in the ``admitted`` table of ``spool``, one at a time, and return the event ID of its
    first send. The rest is read and checked as ``RunState.from_json`` does. Without the file, nothing was admitted."""
    if not saved.is_file():
        return None
    document: dict[str, Any] = {}
    try:
        with saved.open(newline="") as source:
            stream = JsonStream(source)
            for name in stream.members(claimed_names(spool, "state")):
                if name == "admissions":
                    spool_admissions(spool, stream)
                    document[name] = {}
                    continue
                value = stream.value()
                if name in STATE_FIELDS:
                    document[name] = value
            stream.end()
    except UnicodeDecodeError:
        raise
    except (ValueError, TypeError) as error:
        if isinstance(error, ReplayError):
            raise
        raise FixedReplayError(NOT_A_STATE) from None
    return run_facts(RunState.from_document(document))[1]


def spool_admissions(spool: sqlite3.Connection, stream: JsonStream) -> None:
    """The admitted occurrences of a saved state, each with the wall time of its admission, which is checked as ``RunState.from_json`` checks it."""
    for occurrence_id in stream.members(lambda name: spool.execute("SELECT 1 FROM admitted WHERE occurrence_id = ?", (name,)).fetchone() is None):
        saved_instant(stream.value())
        spool_admitted(spool, occurrence_id)


def compare_files(manifest: Path, observed: Path, saved: Path, *, window_only: bool) -> tuple[str, bool]:
    """Compare a manifest file, an observed file and the saved state file, which need not be there. Return the report's text and whether the run passed. What
    grows with the messages and the occurrences waits on disk, apart from the occurrences that the report names."""
    with private_spool(COMPARISON_SPOOL_REFUSAL) as spool:
        comparison_tables(spool)
        with manifest.open(newline="") as source:
            first_due_us = spool_manifest_file(spool, source)
        first = spool_state_file(spool, saved)
        with observed.open(newline="") as source:
            spool_observed_file(spool, source)
        report = spooled_report(spool, first_due_us, first, window_only=window_only, limit=REPORT_LINES_PER_KIND)
        text = report_document(expected_count(spool), listed_count(spool), report, window_only=window_only)
    return text, report.ok


def report_document(expected_events: int, expected_occurrences: int, report: Report, *, window_only: bool) -> str:
    return (
        json.dumps(
            {
                "ok": report.ok,
                "window_only": window_only,
                "expected_events": expected_events,
                "expected_occurrences": expected_occurrences,
                "missing_ids": report.missing_count,
                "unexpected_ids": report.unexpected_count,
                "payload_mismatches": report.mismatch_count,
                "conflicting_duplicates": report.conflict_count,
                "duplicate_ids": report.duplicate_count,
                "missing_occurrences": list(report.missing_occurrences),
                "partial_occurrences": list(report.partial_occurrences),
                "missing_admissions": list(report.missing_admissions),
                "unexpected_admissions": list(report.unexpected_admissions),
                "first_send_ok": report.first_send_ok,
                "first_send": report.first_send_detail,
                "failures": list(report.failures()),
            },
            indent=1,
            sort_keys=True,
        )
        + "\n"
    )
