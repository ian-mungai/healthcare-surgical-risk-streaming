"""One case occurrence: the late-event decision of each event, the buffers, the cutoffs and the feature rows.

**Lateness is on the replay time.** The watermark of an occurrence is the highest replay time among the events it has applied. An event whose
replay time is at most ``late_limit_us`` behind it is applied, and recorded as late when it is behind at all. An event further behind is recorded
with its decision and counted and is never applied. The watermark belongs to the occurrence: another room, or the next case of the same room, has
its own, so a room that starts its next case or is read ahead of another room discards no in-policy event of another occurrence. An event whose
ID the occurrence applied a moment ago is a duplicate: a replay that stopped after Kafka's acknowledgment and before its position write sends the
same IDs again, and they have no second effect.

**Features are on the case time.** A row is built at every ``cutoff_step_us`` of case time and at ``opend``, the case time of the final-score
marker. A cutoff is emitted once no in-policy event can still arrive for it: when the watermark is further than the limit past the cutoff, or at
the case-end marker. So a row does not depend on how the events were cut into batches. The values are ``features.row.build_row`` of the window of
the cutoff, and a window that the feature code refuses leaves an error record and does not stop the job.

**Source duplicates.** Two readings of one track and one case time keep the one first in the file, the lowest discriminator, whatever their
arrival order.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence

from features.batch import compute_rows, row_document
from features.eligibility import warning_eligibility
from features.model import ClinicalValue, FeatureInputError, Reading, WaveformSecond, WaveformWindow, WindowInput
from features.registry import ARTERIAL_SERIES, NUMERIC_TRACKS, NUMERIC_WINDOW_SECONDS, WAVEFORM_TRACKS, WAVEFORM_WINDOW_SECONDS, complete_seconds
from features.signal_validity import numeric_verdict
from spark.streaming.model import (
    AFTER_CASE_END,
    DUPLICATE,
    LATE_ACCEPTED,
    ON_TIME,
    SECOND,
    SOURCE_DUPLICATE,
    TOO_LATE,
    Context,
    DecisionRecord,
    ErrorRecord,
    Event,
    FeatureRecord,
    LedgerRecord,
    Record,
)
from spark.streaming.signals import ARTERIAL_WAVEFORM, art_second, physical_samples, second_valid, series_window
from spark.streaming.state import OccurrenceState, WaveSecondState
from spark.streaming.version import error_id, feature_id, ledger_id

PRUNE_SLACK_SECONDS = 2
"""The fixed reason codes of an error record. The text of a refusal can hold an input (a field name), so the record keeps the code and never the text."""
FEATURE_INPUT_REFUSED = "feature_input_refused"
FEATURE_VALUE_REFUSED = "feature_value_refused"


def new_state(event: Event) -> OccurrenceState:
    return OccurrenceState(event.run_id, event.room, event.occurrence_id, event.case_id)


def process(state: OccurrenceState | None, events: Sequence[Event], context: Context) -> tuple[OccurrenceState, list[Record]]:
    """Apply the events of one case occurrence, in the order of their Kafka offsets, to its state and return the new state and the records.

    The state is changed in place and returned. Every event must belong to the occurrence of the state, and the same input gives the same records.
    """
    if not events:
        raise ValueError("a call needs at least one event")
    if state is None:
        state = new_state(events[0])
    for event in events:
        if event.key != (state.run_id, state.room, state.occurrence_id):
            raise ValueError("every event of a call must belong to the occurrence of its state")
    records: list[Record] = []
    for event in sorted(events, key=lambda item: item.kafka_offset):
        decide(state, event, context, records)
    if not state.closed:
        emit_due(state, context, records, force_to=None)
    prune_recent(state, context)
    return state, records


def decision_record(state: OccurrenceState, event: Event, decision: str, lateness_us: int) -> DecisionRecord:
    return DecisionRecord(
        f"{event.event_id}#{event.kafka_partition}:{event.kafka_offset}",
        event.event_id,
        state.run_id,
        state.room,
        state.occurrence_id,
        event.kind,
        event.track,
        event.case_time_us,
        event.replay_time_us,
        state.high_water_us if state.high_water_us is not None else event.replay_time_us,
        lateness_us,
        decision,
        event.kafka_partition,
        event.kafka_offset,
    )


def decide(state: OccurrenceState, event: Event, context: Context, records: list[Record]) -> None:
    watermark = state.high_water_us
    lateness = 0 if watermark is None else max(0, watermark - event.replay_time_us)
    seen = event.suffix in state.recent
    if lateness > context.policy.late_limit_us:
        state.count(TOO_LATE)
        records.append(decision_record(state, event, TOO_LATE, lateness))
        return
    if state.closed:
        decision = DUPLICATE if seen else AFTER_CASE_END
        state.count(decision)
        records.append(decision_record(state, event, decision, lateness))
        state.recent.setdefault(event.suffix, event.replay_time_us)
        return
    if seen:
        state.count(DUPLICATE)
        records.append(decision_record(state, event, DUPLICATE, lateness))
        return
    state.recent[event.suffix] = event.replay_time_us
    if not apply(state, event, lateness, context, records):
        return
    if watermark is None or event.replay_time_us > watermark:
        state.high_water_us = event.replay_time_us
    if lateness > 0:
        state.count(LATE_ACCEPTED)
        records.append(decision_record(state, event, LATE_ACCEPTED, lateness))
    else:
        state.count(ON_TIME)
    if event.kind == "case_end":
        finish(state, event, context, records)


def apply(state: OccurrenceState, event: Event, lateness_us: int, context: Context, records: list[Record]) -> bool:
    """Put the event into the buffers. Returns False for an event that is dropped as a source duplicate (and recorded as one)."""
    if state.start_us is None and event.case_time_us >= 0:
        state.start_us = event.replay_time_us - event.due_offset_us
    if event.kind == "op_start":
        state.opstart_us = event.case_time_us
        wanted = (event.case_time_us, *(event.case_time_us + offset for offset in context.policy.risk_offsets_us))
        state.risk_pending = sorted({cutoff for cutoff in wanted if state.last_cutoff_us is None or cutoff > state.last_cutoff_us})
    elif event.kind == "final_score":
        state.opend_us = event.case_time_us
    elif event.kind == "string":
        state.count("string_events")
    elif event.kind == "numeric":
        if event.track not in NUMERIC_TRACKS or event.track == ARTERIAL_SERIES:
            state.count("ignored")
            return True
        readings = state.numeric.setdefault(event.track, {})
        held = readings.get(event.case_time_us)
        if held is not None and held[0] <= event.discriminator:
            state.count(SOURCE_DUPLICATE)
            records.append(decision_record(state, event, SOURCE_DUPLICATE, lateness_us))
            return False
        readings[event.case_time_us] = (event.discriminator, event.value)
    elif event.kind == "waveform":
        if event.track not in WAVEFORM_TRACKS:
            state.count("ignored")
            return True
        second = event.case_time_us // SECOND
        samples = physical_samples(event.samples, event.sample_format, event.gain, event.physical_offset)
        state.wave_samples.setdefault(event.track, {})[second] = WaveSecondState(event.sample_rate, event.start_offset_us, samples)
    return True


def next_cutoff(state: OccurrenceState, context: Context, bound_us: int | None) -> tuple[int, bool] | None:
    """The next cutoff to emit and whether it is the final one, or None.

    The cutoffs are the minute grid, the risk cutoffs that the start marker gave (``opstart`` and the frozen offsets after it) and ``opend``, the smallest
    first. A grid or risk cutoff at ``opend`` or after it is not built apart: ``opend`` is the final row. ``bound_us`` limits the cutoffs when ``opend``
    is not known.
    """
    grid = state.next_index * context.policy.cutoff_step_us
    opend = state.opend_us
    candidates = []
    if opend is None or grid < opend:
        candidates.append(grid)
    risk = [cutoff for cutoff in state.risk_pending if opend is None or cutoff < opend]
    if risk:
        candidates.append(min(risk))
    if opend is not None and not state.final_emitted:
        candidates.append(opend)
    if opend is None and bound_us is not None:
        candidates = [cutoff for cutoff in candidates if cutoff <= bound_us]
    if not candidates:
        return None
    cutoff = min(candidates)
    return cutoff, opend is not None and cutoff == opend and not state.final_emitted


def is_closed(state: OccurrenceState, context: Context, cutoff_us: int) -> bool:
    """No in-policy event can still arrive for the cutoff: every later applied event is due after it."""
    if state.start_us is None or state.high_water_us is None:
        return False
    return state.high_water_us - context.policy.late_limit_us > state.start_us + cutoff_us


def emit_due(state: OccurrenceState, context: Context, records: list[Record], force_to: int | None, *, force: bool = False) -> None:
    """Emit every cutoff that is closed, or every cutoff up to ``force_to`` (the case end) when forced, and drop what no later cutoff reads."""
    while (step := next_cutoff(state, context, force_to if force else None)) is not None:
        cutoff, final = step
        if not force and not is_closed(state, context, cutoff):
            break
        records.append(row_record(state, context, cutoff, final))
        if final:
            state.final_emitted = True
        while state.next_index * context.policy.cutoff_step_us <= cutoff:
            state.next_index += 1
        state.risk_pending = [pending for pending in state.risk_pending if pending > cutoff]
        state.last_cutoff_us = cutoff
    prune(state, context)


def row_record(state: OccurrenceState, context: Context, cutoff_us: int, final: bool) -> Record:
    identity = feature_id(state.run_id, state.room, state.occurrence_id, cutoff_us, context.version)
    judge_arterial(state, cutoff_us)
    window = window_at(state, cutoff_us, context)
    try:
        row = compute_rows([window])[0]
        series = window.numeric.get(ARTERIAL_SERIES, ())
        eligibility = warning_eligibility(cutoff_us, series, window.waveforms.get(ARTERIAL_WAVEFORM, WaveformWindow(1.0, ())))
        text = json.dumps(row_document(identity, row), sort_keys=True, allow_nan=False)
    except ValueError as error:
        reason = FEATURE_INPUT_REFUSED if isinstance(error, FeatureInputError) else FEATURE_VALUE_REFUSED
        return ErrorRecord(
            error_id(state.run_id, state.room, state.occurrence_id, cutoff_us, context.version),
            state.run_id,
            state.room,
            state.occurrence_id,
            cutoff_us,
            reason,
        )
    start = state.start_us if state.start_us is not None else 0
    return FeatureRecord(
        identity,
        state.run_id,
        state.room,
        state.occurrence_id,
        state.case_id,
        context.version,
        cutoff_us,
        start + cutoff_us,
        final,
        text,
        eligibility.eligible,
        eligibility.reasons,
    )


def judge_arterial(state: OccurrenceState, cutoff_us: int) -> None:
    """Judge each arterial second that is complete at the cutoff and has no record yet, oldest first, so a record is made once from the seconds before it.

    The cutoff is closed, so no in-policy event for a second before it can still arrive, and the buffers hold every second that is not yet judged (``prune``).
    """
    held = state.wave_samples.get(ARTERIAL_WAVEFORM, {})
    for second in sorted(held):
        if (second + 1) * SECOND > cutoff_us:
            break
        if second not in state.art:
            item = held[second]
            state.art[second] = art_second(second, item.samples, item.sample_rate, item.start_offset_us, state.art)


def window_at(state: OccurrenceState, cutoff_us: int, context: Context) -> WindowInput:
    """The window of a cutoff from the buffers: only what the feature code reads at that cutoff."""
    numeric: dict[str, list[Reading]] = {}
    lower = cutoff_us - NUMERIC_WINDOW_SECONDS * SECOND
    for track, readings in state.numeric.items():
        inside = sorted((time, value) for time, (_, value) in readings.items() if lower < time <= cutoff_us)
        numeric[track] = [Reading(time, value, numeric_verdict(track, value).valid) for time, value in inside]
    if state.art:
        numeric[ARTERIAL_SERIES] = series_window(state.art, cutoff_us)
    waveforms: dict[str, WaveformWindow] = {}
    span = complete_seconds(cutoff_us, WAVEFORM_WINDOW_SECONDS)
    for track, held in state.wave_samples.items():
        seconds = []
        for second in span:
            item = held.get(second)
            if item is None:
                continue
            arterial = track == ARTERIAL_WAVEFORM
            valid = state.art[second].valid if arterial else second_valid(track, item.samples, item.sample_rate, item.start_offset_us)
            samples = tuple(sample for sample in item.samples if sample is not None) if valid else ()
            seconds.append(WaveformSecond(second, samples, valid, item.start_offset_us))
        if not seconds:
            continue
        waveforms[track] = WaveformWindow(held[seconds[0].second].sample_rate, tuple(seconds))
    clinical: Mapping[str, ClinicalValue] = context.clinical(state.case_id)
    return WindowInput(cutoff_us, numeric, waveforms, dict(clinical))


def earliest_future_cutoff(state: OccurrenceState, context: Context, following_us: int) -> int | None:
    """The earliest case time at which a cutoff still to come can lie, or None when it cannot be told (nothing is pruned then).

    ``following_us`` is the next cutoff that the state already knows. A marker that is not read yet (the start marker adds the cutoff ``opstart`` and the
    frozen offsets after it, the final-score marker adds ``opend``) can still arrive as late as the limit allows, so it can add a cutoff as early as the
    case time of the highest applied replay time less the limit. That case time is the highest replay time less the start of the occurrence less the limit.
    """
    if state.opstart_us is not None and state.opend_us is not None:
        return following_us
    if state.start_us is None or state.high_water_us is None:
        return None
    return min(following_us, state.high_water_us - state.start_us - context.policy.late_limit_us)


def prune(state: OccurrenceState, context: Context) -> None:
    """Drop the buffered data that no cutoff still to come reads. After the final row nothing is read.

    An arterial second is kept until it is judged (``judge_arterial`` judges it at the first cutoff that reads it) and then until it lies outside the waveform
    window of the next cutoff. A cutoff can lie far after an unjudged second, for example when the job is started again on its checkpoint with a larger cutoff
    step, and the numeric window of 900 seconds still reads that second through the series. So an unjudged arterial second is dropped only when it lies before
    the first second that the series of the earliest cutoff to come and its lookback read (``first_series``). That cutoff is the next one that the state knows,
    or an earlier one that a marker not read yet can still add (``earliest_future_cutoff``). A judged record is kept for the same span.
    """
    following = next_cutoff(state, context, None)
    if following is None:
        state.numeric.clear()
        state.wave_samples.clear()
        state.art.clear()
        return
    earliest = earliest_future_cutoff(state, context, following[0])
    if earliest is None:
        return
    margin_us = context.policy.cutoff_step_us + context.policy.late_limit_us
    cutoff = earliest - margin_us
    lower_us = cutoff - NUMERIC_WINDOW_SECONDS * SECOND
    for readings in state.numeric.values():
        for time in [time for time in readings if time <= lower_us]:
            del readings[time]
    first_series = (cutoff // SECOND) - 1 - NUMERIC_WINDOW_SECONDS - PRUNE_SLACK_SECONDS
    for second in [second for second in state.art if second < first_series]:
        del state.art[second]
    first_wave = (cutoff // SECOND) - 1 - WAVEFORM_WINDOW_SECONDS - PRUNE_SLACK_SECONDS
    for track, seconds in state.wave_samples.items():
        for second in [second for second in seconds if second < first_series or (second < first_wave and (track != ARTERIAL_WAVEFORM or second in state.art))]:
            del seconds[second]


def prune_recent(state: OccurrenceState, context: Context) -> None:
    if state.high_water_us is None:
        return
    horizon = state.high_water_us - context.policy.late_limit_us
    for suffix in [suffix for suffix, time in state.recent.items() if time < horizon]:
        del state.recent[suffix]


def finish(state: OccurrenceState, event: Event, context: Context, records: list[Record]) -> None:
    """The case-end marker: every cutoff still to come is emitted, the ledger is written once and the buffers are cleared."""
    emit_due(state, context, records, event.case_time_us, force=True)
    counts = dict(sorted(state.counts.items())) | {"final_seen": state.opend_us is not None}
    records.append(
        LedgerRecord(
            ledger_id(state.run_id, state.room, state.occurrence_id),
            state.run_id,
            state.room,
            state.occurrence_id,
            state.case_id,
            json.dumps(counts, sort_keys=True),
        )
    )
    state.closed = True
    state.numeric.clear()
    state.wave_samples.clear()
    state.art.clear()
