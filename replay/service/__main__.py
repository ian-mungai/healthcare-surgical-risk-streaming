"""The replay service: one program, several commands, each safe to run again.

``freeze``    verify the inputs, freeze the schedule and its first due replay instant on the state volume, and stop. Nothing is sent.
``run``       freeze the schedule when it is not yet frozen, then replay into Kafka from the saved position until every admitted occurrence is complete.
``manifest``  derive the manifest of expected events from the verified files and the frozen schedule, and write it. One case is decoded at a time, and the
              events and occurrences wait on disk.
``observe``   read every message of the topics and write the digest of each payload under its event ID.
``compare``   compare the observed file and the saved state with the manifest, with all three read piece by piece onto disk. Exit 0 only when every
              expected ID is there with its payload; then the whole report is written. A run that did not pass writes no report, only the one fixed
              line of its row of the result table (lead rule E4).
``formats``   register the Avro formats in the registry, which must already hold its global compatibility rule.
``serve``     the always-on service: wait for a run record in the inbox, run it as ``run`` does, keep it with its result and return to waiting.
              A record whose ``state_dir`` is not the ``--state`` folder or a folder directly inside it is refused (exit code 2 in its result), so no
              queued run writes its saved position elsewhere; ``run`` takes the record's ``state_dir`` as it is. The same refusal covers a folder store
              read log (when non-empty) that is not directly inside that folder. A read log is always a new file, made once when the run opens its folder store
              (standalone or queued): a path that exists in any form is refused (exit code 2, ``cannot write an output file``) before any read, and
              what it names stays as it was.
``submit``    read a run record on standard input and put it in the inbox under its run ID, with the manifest reference file that ``--manifest-reference``
              names beside it, both as their exact bytes; the same record and reference again change nothing, other bytes under that run ID are
              refused (exit 2), as is a record or reference that is not valid UTF-8 text.
``health``    exit 0 when the service waits or runs and its health file is fresh: the container's health check.

Every command but the last three takes the run record (``--run-record``), which holds the settings of the run, the speed among them, and may take
``--inbox``: the inbox that a record from ``done/`` or ``failed/`` came from, so its relative ``state_dir`` and ``read_log`` are taken from the folder that
holds the resolved inbox, where the service ran it. A record whose paths the service refuses (a state folder that shares a place with the inbox, a read
log inside it) is refused with ``--inbox`` too, before the command starts, so no command writes into the inbox. Without ``--inbox`` the record is read
as it is. A run that ``serve``
takes reads its manifest reference from beside its record in the inbox, not from the record's ``manifest_reference`` field. Exit codes: 0 done,
1 the check failed or the service is not healthy, 3 the gate refused an object version, 2 anything else that stopped the command.

The log on standard error is one JSON object per line: its event and only the fields of ``LOG_FIELDS``, which hold fixed codes, closed causes and the shown
lines of a notice. No request name, run ID, exit value, count, place in a manifest or digest reaches it (lead rule E4, Dec 5 2026).
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

from replay.events.formats import COMPATIBILITY_RULE, FORMATS, REGISTRY_GROUP, schema_text
from replay.events.identity import partition_of
from replay.events.manifest import spooled_manifest
from replay.events.run import Replayer, RunSettings
from replay.events.schedule import FixedScheduleError, FrozenSchedule, first_due_instant, freeze
from replay.events.stream import earliest_due_offset_us
from replay.service.check import Received, compare_files, observed_chunks
from replay.service.inputs import InputError, VerifiedInputs, plan_of, verify_inputs
from replay.service.kafka_io import DeliveryError, KafkaSink, KafkaStartError, partition_count, read_messages
from replay.service.output_guard import refuse_inside_store
from replay.service.registry import FixedRegistryError, RegistryClient, RegistryError
from replay.service.run_record import HEALTH_NAME, RunRecord, RunRecordError, is_state_folder_name, parse_run_record
from replay.service.serve import Outcome, anchor_record, failed, healthy, path_refusal, queued_record, serve, stopped_row, submit_command
from replay.service.state_file import ScheduleFile, StateFile
from replay.service.stopping import StopFlag, SystemClock
from replay.service.wire_codec import FormatMismatch, Reader, Writer
from scripts import results
from scripts.held_output import describe, live, show
from scripts.ingestion.closed import ClosedInputError, QuietParser
from scripts.ingestion.gate import GateRefused
from scripts.ingestion.manifest import ManifestError
from scripts.ingestion.notice import Cause, ClosedError, Code, Notice, Subject
from scripts.ingestion.output_file import check_new_output, write_new_file
from scripts.ingestion.store import StoreError
from scripts.operator_output import operator_command

READ_DEADLINE_SECONDS = 600.0
INBOX = Path("/opt/replay/state/inbox")
STATE_FOLDER = Path("/opt/replay/state")
POLL_SECONDS = 1.0
STOPPED_CODE = 2
HEALTH_MAX_AGE_SECONDS = 600.0


# The fields that a log line may hold: closed outcomes and causes, type names and the fixed text of ``describe_error``. Any other field is dropped.
LOG_FIELDS = frozenset({"outcome", "error", "reason", "message", "causes", "finished"})


def event_line(event: str, **fields: Any) -> str:
    return json.dumps({"event": event, **{name: value for name, value in fields.items() if name in LOG_FIELDS}}, sort_keys=True) + "\n"


def log(event: str, **fields: Any) -> None:
    """An event of a run that goes on: held with the command's other output, shown after it succeeded (lead rule E7)."""
    sys.stderr.write(event_line(event, **fields))


class Frozen:
    """The frozen schedule of a run, with the first-occurrence recordings that freezing already decoded, so the run does not decode them twice."""

    def __init__(self, schedule: FrozenSchedule, decoded: dict[int, Any]) -> None:
        self.schedule = schedule
        self.decoded = decoded


def freeze_run(record: RunRecord, inputs: VerifiedInputs) -> Frozen:
    """Load the frozen schedule, or freeze one now from the verified inputs. A saved schedule that differs from the run record's plan is refused."""
    times = inputs.times()
    plan = plan_of(record, times)
    schedule_file = ScheduleFile(record.schedule_path)
    saved = schedule_file.load()
    if saved is not None:
        if saved.plan != plan:
            raise FixedScheduleError("the run record's plan differs from the frozen schedule on the volume; start a new run ID or restore the record")
        return Frozen(saved, {})
    decoded = {}
    first_cases = {plan.cases[room % len(plan.cases)].case_id for room in range(plan.rooms)}
    for case in sorted(first_cases):
        decoded[case] = inputs.decode(times[case])
    schedule = freeze(plan, first_due_instant(plan, lambda case: earliest_due_offset_us(decoded[case])))
    schedule_file.freeze(schedule)
    log("frozen")
    return Frozen(schedule, decoded)


def command_freeze(record: RunRecord, _: argparse.Namespace) -> int:
    frozen = freeze_run(record, verify_inputs(record))
    sys.stdout.write(
        json.dumps({"schedule_sha256": frozen.schedule.sha256, "first_due_us": frozen.schedule.first_due_us, "window_end_us": frozen.schedule.window_end_us})
        + "\n"
    )
    return 0


def replay_record(record: RunRecord, flag: StopFlag, beat: Callable[[], None]) -> int:
    """Replay one run record into Kafka from its saved position. ``beat`` is called as the run makes progress and ``flag`` ends every wait of the run when a
    stop is asked for. Return 0 when every occurrence is done and ``STOPPED_CODE`` when a stop ended it first.

    The stop flag is checked immediately before each start-up step (the Kafka lookup, the input verification, the freezing, the clinical table, the Kafka
    producer) and, inside the loop, before each event, after each wait and before each case is decoded. Limit: one operation that is already running when the
    stop arrives (a Kafka lookup, a verification, one case's decode) is not interrupted; if it outlasts the grace period of the container, the container is
    killed and that start counts as an attempt."""
    if flag.is_set():
        return STOPPED_CODE
    partitions = partition_count(record.kafka_bootstrap, record.input_topic)
    partition_of(record.rooms - 1, partitions)
    if flag.is_set():
        return STOPPED_CODE
    inputs = verify_inputs(record)
    beat()
    if flag.is_set():
        return STOPPED_CODE
    frozen = freeze_run(record, inputs)
    beat()
    if flag.is_set():
        return STOPPED_CODE
    times = inputs.times()
    if flag.is_set():
        return STOPPED_CODE
    writer = Writer(RegistryClient(record.registry_url))
    sink = KafkaSink(record.kafka_bootstrap, writer, partitions, input_topic=record.input_topic)
    prefetched = dict(frozen.decoded)

    def source(case_id: int) -> Any:
        recording = prefetched.pop(case_id) if case_id in prefetched else inputs.decode(times[case_id])
        beat()
        return recording

    def poll() -> None:
        sink.producer.poll(0)
        beat()

    def stop_requested() -> bool:
        beat()
        return flag.is_set()

    settings = RunSettings(record.speed, record.checkpoint_every, round(record.idle_checkpoint_seconds * 1_000_000), record.input_topic)
    replayer = Replayer(frozen.schedule, settings, source, sink, StateFile(Path(record.state_dir)), SystemClock(flag, poll), stop_requested)
    log("replay_start")
    result = replayer.run()
    log("replay_end", finished=result.finished)
    sys.stdout.write(json.dumps({"sent": result.sent, "finished": result.finished}) + "\n")
    return 0 if result.finished else STOPPED_CODE


def command_run(record: RunRecord, _: argparse.Namespace) -> int:
    flag = StopFlag()
    return replay_record(record, flag, lambda: None)


def command_manifest(record: RunRecord, arguments: argparse.Namespace) -> int:
    schedule = ScheduleFile(record.schedule_path).load()
    if schedule is None:
        raise FixedScheduleError("no schedule is frozen on the volume: run freeze or run first")
    inputs = verify_inputs(record)
    times = inputs.times()
    if schedule.plan != plan_of(record, times):
        raise FixedScheduleError("the run record's plan differs from the frozen schedule on the volume")
    with spooled_manifest(schedule, lambda case: inputs.decode(times[case])) as manifest:
        write_new_file(Path(arguments.out), manifest.pieces, mode=0o640)
        summary = {"events": manifest.events, "occurrences": manifest.occurrences, "schedule_sha256": schedule.sha256}
    sys.stdout.write(json.dumps(summary) + "\n")
    return 0


def command_observe(record: RunRecord, arguments: argparse.Namespace) -> int:
    reader = Reader(RegistryClient(record.registry_url))
    read = 0

    def counted() -> Iterator[Received]:
        nonlocal read
        for message in read_messages(record.kafka_bootstrap, reader, [record.input_topic], READ_DEADLINE_SECONDS):
            read += 1
            yield message

    write_new_file(Path(arguments.out), observed_chunks(counted(), record.run_id), mode=0o640)
    sys.stdout.write(json.dumps({"messages_read": read}) + "\n")
    return 0


def command_compare(record: RunRecord, arguments: argparse.Namespace) -> int:
    saved = StateFile(Path(record.state_dir)).path
    report, ok = compare_files(Path(arguments.manifest), Path(arguments.observed), saved, window_only=arguments.window_only)
    if ok:
        sys.stdout.write(report)
        return 0
    return show("replay_compare_failed")


def command_formats(record: RunRecord, _: argparse.Namespace) -> int:
    registry = RegistryClient(record.registry_url)
    held = registry.global_rule()
    if held != COMPATIBILITY_RULE:
        raise FixedRegistryError(f"the registry's global compatibility rule is not {COMPATIBILITY_RULE}: the stack's registry step sets it first")
    registered = {key: registry.register(REGISTRY_GROUP, format_.subject, schema_text(key)) for key, format_ in FORMATS.items()}
    sys.stdout.write(
        json.dumps(
            {key: {"subject": item.artifact_id, "version": item.version, "content_id": item.content_id} for key, item in registered.items()}, sort_keys=True
        )
        + "\n"
    )
    return 0


def inside_state(record: RunRecord, state: Path) -> RunRecord:
    """The record with its state folder resolved, which must be ``state`` or a folder directly inside it, and its folder store's read log, when it
    has a non-empty one, set directly inside that folder. Only the log's folder is resolved, never its last part, so a link in that place is left for the
    exclusive create to refuse and cannot lead the log to another name. A name that the replay writes in its state folder (``is_state_folder_name``) is
    refused, so a queued run keeps its saved position, its schedule and the health file. What is checked is what the run is given, so a link or a ``..`` part
    cannot lead the run out of the folder. Whether the path may be used is decided when the run opens its folder store (``open_store`` checks the name again,
    for the standalone commands too): the read log is always a new file, so a path that exists in any form is refused there. An empty read log
    means no log, as in the standalone run."""
    folder = Path(record.state_dir).resolve()
    root = state.resolve()
    if folder != root and folder.parent != root:
        raise ClosedInputError(Notice(Code.RUN_STATE_FOLDER))
    store = record.object_store
    if not store.read_log:
        return replace(record, state_dir=str(folder))
    named = Path(store.read_log)
    if named.parent.resolve() != folder or is_state_folder_name(named.name):
        raise ClosedInputError(Notice(Code.RUN_STATE_FOLDER))
    read_log = folder / named.name
    return replace(record, state_dir=str(folder), object_store=replace(store, read_log=str(read_log)))


# The row of each cause of a gate refusal (owner, Dec 8 2026): no position and no split between a requested key and a manifest entry.
GATE_ROWS: dict[Cause, str] = {
    Cause.MISSING: "replay_gate_missing",
    Cause.DUPLICATE_PAIRING: "replay_gate_duplicate_pairing",
    Cause.LANDED_OBJECT_MISSING: "replay_gate_landed_object_missing",
    Cause.PAIRING_SIZE_DIFFERS: "replay_gate_pairing_size_differs",
    Cause.CHECKSUM_DIFFERS: "replay_gate_checksum_differs",
    Cause.NOT_IN_CHECKSUM_LIST: "replay_gate_not_in_checksum_list",
    Cause.NULL_VERSION_ID: "replay_gate_null_version_id",
    Cause.NOT_IN_MANIFEST: "replay_gate_not_in_manifest",
    Cause.BUCKET_DIFFERS: "replay_gate_bucket_differs",
    Cause.VERSION_SUBSTITUTED: "replay_gate_version_substituted",
    Cause.SIZE_DIFFERS: "replay_gate_size_differs",
    Cause.LANDED_SHARED: "replay_gate_landed_shared",
}


def gate_row(refusal: GateRefused) -> str:
    """The row of a gate refusal: the row of its first problem's cause, or the row of a refusal that has no problem because the gate could not read the
    manifest or the versions."""
    return GATE_ROWS[refusal.problems[0].cause] if refusal.problems else "replay_gate_inputs_unread"


def run_request(path: Path, beat: Callable[[], None], flag: StopFlag, state: Path) -> Outcome:
    """One request of the inbox as an outcome: a stop before the end leaves it to run again, and every error that stops a run fails it with its code. A
    request whose state folder is not ``state`` or a folder directly inside it fails before anything starts. The request's standard output is held, as the
    output of ``run`` is: it is shown only when the request finished."""
    log("request_start")
    try:
        with contextlib.redirect_stdout(io.StringIO()) as held:
            code = replay_record(inside_state(queued_record(path), state), flag, beat)
        if code == 0:
            sys.stdout.write(held.getvalue())
        outcome = Outcome("finished", 0) if code == 0 else Outcome("stopped" if flag.is_set() else "failed", code)
    except GateRefused as refusal:
        outcome = failed(gate_row(refusal))
    except STOPPING_ERRORS as error:
        outcome = failed(stopped_row(describe(error)))
    log("request_end", outcome=outcome.kind, error=outcome.error)
    return outcome


def command_serve(arguments: argparse.Namespace) -> int:
    flag = StopFlag()
    # The inbox is a configured path, so the log names no path: the service's settings say where it is.
    # The always-on service's log is its output while it runs, so it is written at once, not held until the service stops.
    with live():
        return serve(
            arguments.inbox,
            arguments.state,
            lambda path, beat: run_request(path, beat, flag, arguments.state),
            flag.is_set,
            time.time,
            flag.wait,
            POLL_SECONDS,
            log,
        )


def command_submit(arguments: argparse.Namespace) -> int:
    return submit_command(arguments.inbox, arguments.manifest_reference, sys.stdin.buffer)


def command_health(arguments: argparse.Namespace) -> int:
    return 0 if healthy(arguments.state / HEALTH_NAME, time.time(), arguments.max_age) else 1


COMMANDS = {
    "freeze": command_freeze,
    "run": command_run,
    "manifest": command_manifest,
    "observe": command_observe,
    "compare": command_compare,
    "formats": command_formats,
}


STOPPING_ERRORS = (
    OSError,
    ValueError,
    ArithmeticError,
    RuntimeError,
    ManifestError,
    StoreError,
    InputError,
    RunRecordError,
    RegistryError,
    FormatMismatch,
    KafkaStartError,
    DeliveryError,
)


def read_run_record(path: Path) -> str:
    """The text of the run record file. A file that cannot be read is named by its role and never by its path."""
    try:
        return path.read_bytes().decode("utf-8")
    except OSError, UnicodeDecodeError:
        raise ClosedInputError(Notice(Code.CANNOT_READ, subject=Subject.RUN_RECORD)) from None


@operator_command
def main(argv: list[str] | None = None) -> int:
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("serve", "submit"):
        command = commands.add_parser(name)
        command.add_argument("--inbox", type=Path, default=INBOX)
        if name == "serve":
            command.add_argument("--state", type=Path, default=STATE_FOLDER, help="the state folder: the health file is health.json inside it")
        else:
            command.add_argument("--manifest-reference", type=Path, required=True, help="the file that holds the manifest reference of the run")
    health = commands.add_parser("health")
    health.add_argument("--state", type=Path, default=STATE_FOLDER, help="the state folder: the health file is health.json inside it")
    health.add_argument("--max-age", type=float, default=HEALTH_MAX_AGE_SECONDS, help="the age in seconds above which the health file is stale")
    for name in COMMANDS:
        command = commands.add_parser(name)
        command.add_argument("--run-record", type=Path, required=True)
        command.add_argument(
            "--inbox", type=Path, help="the inbox the record came from: its relative paths are taken from the folder that holds the resolved inbox"
        )
        if name == "manifest":
            command.add_argument("--out", type=Path, required=True)
        if name == "observe":
            command.add_argument("--out", type=Path, required=True)
        if name == "compare":
            command.add_argument("--manifest", type=Path, required=True)
            command.add_argument("--observed", type=Path, required=True)
            command.add_argument("--window-only", action="store_true")
    arguments = parser.parse_args(argv)
    service_commands = {"serve": command_serve, "submit": command_submit, "health": command_health}
    try:
        if arguments.command in service_commands:
            return service_commands[arguments.command](arguments)
        if getattr(arguments, "out", None) is not None:
            check_new_output(arguments.out)
        record = parse_run_record(read_run_record(arguments.run_record))
        if arguments.inbox is not None:
            if (refusal := path_refusal(record, arguments.inbox)) is not None:
                return show(results.BY_ADVICE[refusal].code)
            record = anchor_record(record, arguments.inbox)
        if getattr(arguments, "out", None) is not None and record.object_store.kind == "folder" and record.object_store.root is not None:
            refuse_inside_store(Path(record.object_store.root), arguments.out)
        return COMMANDS[arguments.command](record, arguments)
    except GateRefused as refusal:
        return show(gate_row(refusal))
    except (ClosedError, *STOPPING_ERRORS) as error:
        return show(stopped_row(describe(error)))


if __name__ == "__main__":
    sys.exit(main())
