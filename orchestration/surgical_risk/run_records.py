"""A sensor that writes the run folder of every Dagster run that ends, and the call that a job makes to report what it left running.

Dagster runs a sensor in the code location, so the folder is written under ``RUN_RECORDS_DIR``, a volume of that container. The sensor keeps a cursor of the
last update time it handled. A tick that cannot write or read a folder goes on with the other runs of its page, then fails and leaves the cursor where it was,
so the next tick tries the same runs again and no run is skipped. Dagster's own run status sensors move their cursor on after a failed handler, which would
skip the run. A run that has a folder with its record (``recorded_folders``) keeps it unchanged, so a repeated tick, an overlap of the query window or a
restart adds nothing. A tick lists the run folders once and reads only the records of the runs of its page. While one folder cannot be written, a pass goes no
further than its page: the ticks fail for an operator to see, and the daily job writes the folder of each later run before it removes the run.

A tick reads one page of at most ``BATCH_LIMIT`` runs, in the order in which Dagster stored them. The runs since the cursor's time can be more than one page,
also when they all share one time. The cursor then also holds the place that the pass over them has reached, and the next tick reads on from there. Its time
moves only at the end of the pass, and only to the newest update that was there before the pass's first page: a run that ends later, at a place that the pass
has left behind, is in the next pass.

The window starts ``OVERLAP_SECONDS``, one hour, before the cursor's time. A clock of the host that is set back, in one step or in several, by less than one
hour below the newest end that the sensor handled therefore hides no run. A step forward hides none either, and the correction of it is a step back. After a
larger step back the runs that end before the clock is within the hour again get no folder from the sensor: the daily job (``housekeeping.py``) writes the
folder of each run before it removes the run. The wide window costs only reading, one page for each tick. A pass ends when it reaches the newest stored run,
so it needs that fewer than ``BATCH_LIMIT`` runs end between two ticks.
"""

import os
import sys
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime
from importlib import metadata
from pathlib import Path

from dagster import (
    DagsterEventType,
    DagsterInstance,
    DagsterRun,
    DagsterRunStatus,
    DefaultSensorStatus,
    RunRecord,
    RunsFilter,
    SensorEvaluationContext,
    SkipReason,
    sensor,
)

from scripts.ingestion.folder import list_folder

from .retention import PRUNE_JOB, parse_removal
from .run_folder import LEFT_RUNNING_TAG, CheckFacts, RunFacts, StepFacts, build_record, left_running_tag_value, recorded_folders, write_record

RUNS_DIR = Path(os.environ.get("RUN_RECORDS_DIR", "/opt/dagster/runs"))
FAILURE_EVENTS = {DagsterEventType.STEP_FAILURE, DagsterEventType.RUN_FAILURE}
SENSOR_INTERVAL_SECONDS = 5
OVERLAP_SECONDS = 3600.0
BATCH_LIMIT = 500
ENDED = [DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED]


def report_left_running(instance: DagsterInstance, run_id: str, names: list[str]) -> None:
    """Record on the run which services its job left running. An empty list says that nothing was left."""
    instance.add_run_tags(run_id, {LEFT_RUNNING_TAG: left_running_tag_value(names)})


def error_text(instance: DagsterInstance, run_id: str) -> str:
    """The error of the first failure event of the run, from its root cause, or an empty text."""
    for entry in instance.all_logs(run_id, of_type=FAILURE_EVENTS):
        event = entry.dagster_event
        if event is None:
            continue
        info = event.step_failure_data.error if event.event_type == DagsterEventType.STEP_FAILURE else event.job_failure_data.error
        while info is not None and info.cause is not None:
            info = info.cause
        if info is not None:
            return str(info.message).strip()
    return ""


def removals(instance: DagsterInstance, run_id: str) -> tuple[tuple[str, float], ...]:
    """The run IDs and end times that the pruning run logged as removed."""
    found = (parse_removal(entry.user_message) for entry in instance.all_logs(run_id) if entry.dagster_event is None)
    return tuple(item for item in found if item is not None)


def run_facts(instance: DagsterInstance, run: DagsterRun) -> RunFacts:
    stats = instance.get_run_stats(run.run_id)
    steps = tuple(
        StepFacts(step.step_key, step.status.value if step.status else "UNKNOWN", step.start_time, step.end_time)
        for step in instance.get_run_step_stats(run.run_id)
    )
    checks = tuple(
        CheckFacts(data.check_name, data.asset_key.to_user_string(), data.passed)
        for entry in instance.all_logs(run.run_id, of_type=DagsterEventType.ASSET_CHECK_EVALUATION)
        if entry.dagster_event is not None
        for data in [entry.dagster_event.asset_check_evaluation_data]
    )
    return RunFacts(
        run_id=run.run_id,
        job_name=run.job_name,
        status=run.status.value,
        run_config=dict(run.run_config),
        tags=dict(run.tags),
        enqueued=stats.enqueued_time,
        launched=stats.launch_time,
        started=stats.start_time,
        ended=stats.end_time,
        steps=steps,
        checks=checks,
        error=error_text(instance, run.run_id),
        parent_run_id=run.parent_run_id,
        asset_selection=tuple(sorted(key.to_user_string() for key in run.asset_selection or ())),
        removed_runs=removals(instance, run.run_id) if run.job_name == PRUNE_JOB else (),
    )


def write_run_folder(instance: DagsterInstance, run: DagsterRun, runs: Path = RUNS_DIR) -> Path:
    environment = {"dagster": metadata.version("dagster"), "python": ".".join(map(str, sys.version_info[:3]))}
    record = build_record(run_facts(instance, run), commit=os.environ.get("PLATFORM_COMMIT", ""), environment=environment, recorded=datetime.now(UTC))
    return write_record(runs, record)


def ended_page(instance: DagsterInstance, place: str, **window: datetime) -> Sequence[RunRecord] | None:
    """The next ended runs of ``window`` (time filters of ``RunsFilter``) that Dagster stored after the run ``place``, or from the first one when it is
    empty: at most ``BATCH_LIMIT``, none at the end. None when the run ``place`` was deleted: Dagster then answers with no run, whatever comes after it."""
    page = instance.get_run_records(RunsFilter(statuses=ENDED, **window), limit=BATCH_LIMIT, ascending=True, cursor=place or None)
    if place and not page and instance.get_run_by_id(place) is None:
        return None
    return page


def read_cursor(cursor: str | None) -> tuple[float, float, str]:
    """The time up to which every run has its folder and, while a pass goes on, the time that it moves to at the end of the pass and the pass's place."""
    after, newest, place = (*(cursor or "0").split(" "), "0", "")[:3]
    return float(after), float(newest), place


@sensor(name="run_folders", minimum_interval_seconds=SENSOR_INTERVAL_SECONDS, default_status=DefaultSensorStatus.RUNNING)
def run_folders(context: SensorEvaluationContext) -> SkipReason:
    """Write the folder of every run of the next page of the pass over the runs that ended since the cursor's time. The place moves only after every folder
    of the page is written, and the time only after every page of the pass."""
    after, newest, place = read_cursor(context.cursor)
    since = datetime.fromtimestamp(max(after - OVERLAP_SECONDS, 0.0), UTC)
    if not place:
        latest = context.instance.get_run_records(RunsFilter(statuses=ENDED, updated_after=since), limit=1, order_by="update_timestamp")
        newest = max([after, *(entry.update_timestamp.timestamp() for entry in latest)])
    page = ended_page(context.instance, place, updated_after=since)
    if page is None:
        context.update_cursor(str(after))
        return SkipReason("the run at the place of the pass was removed: the next tick starts the pass again")
    entries = defaultdict(list)
    for path in list_folder(RUNS_DIR, "*_*"):
        entries[path.name.rsplit("_", 1)[-1]].append(path)
    written, failure = 0, None
    for run in (entry.dagster_run for entry in page):
        try:
            if not recorded_folders(entries[run.run_id], run.run_id, run.job_name):
                write_run_folder(context.instance, run)
                written += 1
        except OSError as error:
            failure = failure or error
    if failure is not None:
        raise failure
    context.update_cursor(f"{after} {newest} {page[-1].dagster_run.run_id}" if len(page) == BATCH_LIMIT else str(newest))
    return SkipReason(f"wrote {written} run folders of {len(page)} runs that ended")


run_folder_sensors = [run_folders]
