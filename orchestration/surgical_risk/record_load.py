"""The Dagster step of the record load: it runs ``scripts.ingestion.record_load`` for one run and records the load branch, its head and each table's snapshot.

The step first removes the staging folders that a hard stop of an earlier read or write left in the temporary directory (``remove_leftover_staging``).
It fails the run when one cannot be removed.

The step takes the reference of the passed manifest as run configuration and runs the gate, the exact-version copy, the load branch and the Spark record job
in the order that ``record_load`` fixes. It never merges: the table checks run on the load branch after this step, and the merge follows only when they pass.
A job that composes the steps of ingestion makes this step depend on the manifest step and the table checks depend on this step, so the order copy, check,
manifest, load, table checks holds by the job's own edges.

What the step records, as run tags that the run folder keeps: ``surgical_risk/records/load_branch``, ``.../base_hash``, ``.../head_hash`` and
``.../snapshot_<table>``. The step's output is the same facts as a mapping for the next step. No log line or failure holds the count of removed staging
folders (lead rule E4), and no tag or log line repeats the manifest's SHA-256: the run configuration names the manifest, and its checksum may stay there
under the owner's provenance exception (Dec 5 2026). Its log lines are fixed text, and a failure leaves through ``fixed_failure``.

The job starts one Spark container, a one-off of the records service, in the one Spark slot, as the table checks job does: it holds no service group of its
own, it carries the Spark tag, and it must use the in-process executor, like every job that starts a container.
"""

import os
from collections.abc import Mapping
from typing import Any

from dagster import Config, Definitions, Failure, OpExecutionContext, in_process_executor, job, op

from scripts.ingestion.manifest import ManifestRef
from scripts.ingestion.record_load import LoadResult, result_tags
from scripts.ingestion.record_run import run_load, settings_from_environment
from scripts.ingestion.store import remove_leftover_staging

from .concurrency import job_tags
from .op_failure import fixed_failure

TAG_PREFIX = "surgical_risk/records"


class RecordLoadConfig(Config):
    run_id: str
    manifest_reference: str


def load_facts(result: LoadResult) -> dict[str, Any]:
    return {"run_id": result.run_id, "branch": result.branch, "head_hash": result.head_hash, "snapshots": dict(result.snapshots)}


@op
@fixed_failure(Failure)
def load_record_tables(context: OpExecutionContext, config: RecordLoadConfig) -> Mapping[str, Any]:
    remove_leftover_staging()
    context.log.info("the leftover staging folders of earlier reads are removed")
    result = run_load(settings_from_environment(os.environ), config.run_id, ManifestRef.from_json(config.manifest_reference))
    if context.dagster_run is not None and context.instance is not None:
        context.instance.add_run_tags(context.dagster_run.run_id, result_tags(result, TAG_PREFIX))
    context.log.info("the record tables are loaded on the load branch; the run's tags name the branch, its heads and each table's snapshot")
    return load_facts(result)


@job(executor_def=in_process_executor, tags=job_tags("record_load_job"))
def record_load_job() -> None:
    load_record_tables()


defs = Definitions(jobs=[record_load_job])
