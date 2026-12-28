"""The daily job that removes Dagster's old runs, with their event records and compute logs, through Dagster's own API.

The rule is in ``retention.py``. This file gives it the runs of the instance and Dagster's deletion calls, and logs each removal in the run of the job, from
which ``run_records.py`` puts the run ID and end time into that run's folder. The job starts with the platform: removing old history is its own housekeeping.

A run is removed only when exactly one run folder holds its record (``recorded_folders``). A run without one, also one whose folder cannot be written or read,
keeps all that it has: the job goes on with the other runs and fails at its end. A pass that is not at its end after ``MAX_BATCHES`` pages fails too. The next
run of the job starts at the first stored run again and keeps no place: the removed runs are gone from the pages, and a run that fills them without being due
has ended, so it is due itself at the latest ``RUN_RETENTION_DAYS`` days later. So no due run is passed over for good while fewer than
``MAX_BATCHES * BATCH_LIMIT`` old runs lack a record that can be written: that many would fill every page of each pass.
"""

import time
from datetime import UTC, datetime
from pathlib import Path

from dagster import (
    Config,
    DagsterInstance,
    DefaultScheduleStatus,
    Definitions,
    Failure,
    OpExecutionContext,
    ScheduleDefinition,
    job,
    op,
)

from scripts.ingestion.folder import list_folder

from .op_failure import fixed_failure
from .retention import PRUNE_JOB, RUN_RETENTION_DAYS, SECONDS_PER_DAY, EndedRun, expired, prune, removal_message
from .run_folder import recorded_folders
from .run_records import BATCH_LIMIT, RUNS_DIR, ended_page, write_run_folder

MAX_BATCHES = 100
SCHEDULE_NAME = "prune_old_runs_daily"
SCHEDULE_CRON = "17 3 * * *"
RUN_WITHOUT_FOLDER = "an old run does not have exactly one readable run folder, so nothing of that run was removed"
REMOVAL_CUT_SHORT = "the job stopped before it read every old run: its next run goes on with the runs that are left"


class PruneConfig(Config):
    now: float | None = None


class DagsterRunStore:
    def __init__(self, instance: DagsterInstance, context: OpExecutionContext, runs: list[EndedRun]) -> None:
        self.instance = instance
        self.context = context
        self.runs = {run.run_id: run for run in runs}

    def ensure_folder(self, run_id: str) -> bool:
        """Whether Dagster still gives the run and exactly one folder holds its record, written now when there was none."""
        run = self.instance.get_run_by_id(run_id)
        if run is None:
            return False

        def recorded() -> list[Path]:
            return recorded_folders(list_folder(RUNS_DIR, f"*_{run_id}"), run_id, run.job_name)

        try:
            if not recorded():
                write_run_folder(self.instance, run)
            return len(recorded()) == 1
        except OSError:
            return False

    def delete_compute_logs(self, run_id: str) -> None:
        self.instance.compute_log_manager.delete_logs(prefix=[run_id])

    def delete_run(self, run_id: str) -> None:
        self.context.log.info(removal_message(self.runs[run_id]))
        self.instance.delete_run(run_id)


@op
@fixed_failure(Failure)
def prune_old_runs(context: OpExecutionContext, config: PruneConfig) -> None:
    now = config.now if config.now is not None else time.time()
    cutoff = datetime.fromtimestamp(now - RUN_RETENTION_DAYS * SECONDS_PER_DAY, UTC)
    # A run ends after it is created, so every due run was created before the cutoff. A tag that is written late changes only the time of the last update.
    place, ended, without_folder = "", False, False
    for _ in range(MAX_BATCHES):
        page = ended_page(context.instance, place, created_before=cutoff)
        if page is None:
            place = ""
            continue
        runs = [
            EndedRun(
                record.dagster_run.run_id,
                record.dagster_run.status.value,
                record.dagster_run.job_name,
                record.end_time or record.update_timestamp.timestamp(),
            )
            for record in page
        ]
        removed = prune(runs, now, DagsterRunStore(context.instance, context, runs))
        without_folder = without_folder or len(removed) < len(expired(runs, now))
        if len(page) < BATCH_LIMIT:
            ended = True
            break
        # The next page starts after a run that is still stored: Dagster gives no run after a removed one.
        place = next((run.run_id for run in reversed(runs) if run not in removed), place)
    if not ended:
        if without_folder:
            context.log.info(RUN_WITHOUT_FOLDER)
        raise Failure(description=REMOVAL_CUT_SHORT)
    if without_folder:
        raise Failure(description=RUN_WITHOUT_FOLDER)
    # Each removal is its own log line (removal_message), which run_records.py reads back; the summary is fixed text.
    context.log.info(f"the runs that ended more than {RUN_RETENTION_DAYS} days ago are removed, each on its own line above")


@job(name=PRUNE_JOB)
def prune_old_runs_job() -> None:
    prune_old_runs()


prune_old_runs_daily = ScheduleDefinition(name=SCHEDULE_NAME, job=prune_old_runs_job, cron_schedule=SCHEDULE_CRON, default_status=DefaultScheduleStatus.RUNNING)

defs = Definitions(jobs=[prune_old_runs_job], schedules=[prune_old_runs_daily])
