"""The Dagster job of the table checks: it runs after the load step and merges the load branch only when every loaded table matches its verified source.

The op first removes the staging folders that a hard stop of an earlier read or write left in the temporary directory (``remove_leftover_staging``). It
fails the run when one cannot be removed. No failure event, metadata or log line holds an exit value, a count, a branch, a hash or the manifest's SHA-256:
the files of the run folder hold them. The job's one op then reads the ``<run ID>.load_record.json`` file that the load step wrote and calls
``scripts.ingestion.table_checks.run_table_checks``, which holds the order (the gate, the Nessie branch at its recorded hash, the staged verified bytes,
the Spark job, the merge) and saves ``table_checks.json`` against the manifest's SHA-256 under ``results_root``. A failed check fails the run and merges
nothing. The track list's pin comes from the tracked release file only.
The environment names what differs between hosts: ``WAREHOUSE_LOCATION`` (the project's bucket), ``AWS_REGION`` and the workload's profile (``default``, or
``RECORD_AWS_PROFILE``) for the landing prefix, as the record load reads them, and ``NESSIE_URI``. The staged files
are in the Docker volume ``table_check_staging`` of the Compose project, mounted here at ``STAGING_DIRECTORY`` and read-only for the Spark job. The job uses
the in-process executor.
"""

import os
from pathlib import Path

from dagster import Config, Definitions, Failure, OpExecutionContext, in_process_executor, job, op

from scripts import results
from scripts.held_output import describe
from scripts.ingestion import table_checks as checks
from scripts.ingestion.record_load import current_load_record_text
from scripts.ingestion.record_run import project_store
from scripts.ingestion.store import StoreError, remove_leftover_staging
from scripts.stack.groups import settings_from_environment
from scripts.stack.nessie import NessieClient
from spark.table_checks import EMPTY_FORM

from .concurrency import job_tags
from .op_failure import fixed_failure

JOB = "table_checks_job"
DEFAULT_DEADLINE_SECONDS = 2400.0
NESSIE_TIMEOUT_SECONDS = 60.0


class TableChecksConfig(Config):
    load_record: str
    results_root: str
    empty_form: str = EMPTY_FORM
    deadline_seconds: float = DEFAULT_DEADLINE_SECONDS


def required(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        # The failure is fixed text (lead rule E4): the variables are the ones that this file names in its required() calls.
        raise Failure(description="a required environment variable is not set: the code location's service must set each one that table_checks.py requires")
    return value


@op
@fixed_failure(Failure)
def table_checks_step(context: OpExecutionContext, config: TableChecksConfig) -> None:
    try:
        remove_leftover_staging()
    except StoreError:
        raise Failure(description="the table checks did not start: a leftover staging folder of an earlier read could not be removed") from None
    context.log.info("the leftover staging folders of earlier reads are removed")
    try:
        record = checks.parse_load_record(current_load_record_text(Path(config.load_record)))
        pin = checks.read_track_pin()
        store = project_store(os.environ)
        settings = settings_from_environment()
        runner = checks.compose_runner(
            settings,
            volume=f"{settings.project}_{checks.STAGING_VOLUME}",
            directory=checks.STAGING_DIRECTORY,
            deadline_seconds=config.deadline_seconds,
        )
        outcome = checks.run_table_checks(
            store=store,
            nessie=NessieClient(required("NESSIE_URI"), NESSIE_TIMEOUT_SECONDS),
            record=record,
            track_pin=pin,
            staging=Path(checks.STAGING_DIRECTORY) / context.run_id,
            run_folder=Path(config.results_root) / record.manifest.sha256,
            runner=runner,
            empty_form=config.empty_form,
        )
    except Failure:
        raise
    except OSError:
        raise Failure(description=results.TABLE["table_checks_could_not_run_file"].advice) from None
    except Exception as error:  # noqa: BLE001 - Dagster shows what fails the op, so every other error is shown as the row of its class alone
        raise Failure(description=results.TABLE[describe(error)].advice) from None
    # The run folder is named by the manifest's SHA-256, which changes when a clinical outcome changes, so no event, metadata or log line names it, the
    # branch, a hash or a table: the result file in the run folder holds them.
    if not outcome.passed:
        raise Failure(description=results.TABLE["table_checks_check_failed"].advice)
    context.log.info(f"every check passed and the load branch is merged into the default branch; the merge is in {checks.RESULT_FILE} of the run folder")


@job(executor_def=in_process_executor, tags=job_tags(JOB))
def table_checks_job() -> None:
    table_checks_step()


defs = Definitions(jobs=[table_checks_job])
