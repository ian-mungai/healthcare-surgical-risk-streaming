import os
import time
from pathlib import Path

from dagster import (
    Config,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    Failure,
    OpExecutionContext,
    RunRequest,
    ScheduleDefinition,
    SensorEvaluationContext,
    SkipReason,
    in_process_executor,
    job,
    op,
    sensor,
)

from scripts.ingestion.folder import list_files

from . import housekeeping, lineage_sample, record_load, table_checks
from .concurrency import HEAVY_TAG_KEY, HEAVY_TAG_VALUE, heavy_memory_mib
from .groups import GroupResource, stop_service_group
from .op_failure import fixed_failure
from .run_records import run_folder_sensors

# The figure above which a job is heavy is read when the code location loads: a missing or invalid one fails the load with its reason, not a later launch.
heavy_memory_mib()

INBOX = Path(os.environ.get("DAGSTER_INBOX", "/opt/dagster/data/inbox"))
MARKER_SUFFIX = ".marker"
# The longest time that an operator can hold a probe, to see the run queue or a service group while it runs.
HOLD_LIMIT_SECONDS = 300
HOLD_OUT_OF_BOUNDS = "a probe is held for 0 to 300 whole seconds"


def hold(seconds: int) -> None:
    """Keep the step running for ``seconds``. A time outside the bounds fails the step before any wait."""
    if not 0 <= seconds <= HOLD_LIMIT_SECONDS:
        raise Failure(description=HOLD_OUT_OF_BOUNDS)
    if seconds:
        time.sleep(seconds)


class PingConfig(Config):
    fail: bool = False
    seconds: int = 0


@op
@fixed_failure(Failure)
def ping(context: OpExecutionContext, config: PingConfig) -> None:
    hold(config.seconds)
    if config.fail:
        raise RuntimeError("ping was asked to fail")
    context.log.info("ping")


@job
def ping_job() -> None:
    ping()


ping_every_minute = ScheduleDefinition(name="ping_every_minute", job=ping_job, cron_schedule="* * * * *", default_status=DefaultScheduleStatus.STOPPED)


class GroupProbeConfig(Config):
    fail: bool = False
    seconds: int = 0


GROUP_HEALTHY = "the group's services are running and healthy while the step runs"
GROUP_NOT_READY = "the step failed: a service of the group is not running and healthy while the step runs"


@op
@fixed_failure(Failure)
def group_probe(context: OpExecutionContext, config: GroupProbeConfig, group: GroupResource) -> None:
    # The probe checks the group's services while the step runs, so a read that fails or a service that is not ready fails the step; the log names no
    # group, service or state (lead rule E3).
    if not group.services_ready():
        raise Failure(description=GROUP_NOT_READY)
    context.log.info(GROUP_HEALTHY)
    hold(config.seconds)
    if config.fail:
        raise RuntimeError("group_probe was asked to fail")


# The probe takes its service group when it is launched, so its weight cannot be judged when it is defined: it carries the heavy tag unconditionally and is
# held like a heavy job, one at a time. A job with a fixed group takes its tag from that group instead: ``tags=job_tags("<job>")``, with the job in JOB_GROUPS.
@job(resource_defs={"group": GroupResource.configure_at_launch()}, executor_def=in_process_executor, tags={HEAVY_TAG_KEY: HEAVY_TAG_VALUE})
def group_probe_job() -> None:
    stop_service_group(after=group_probe())


@sensor(job=ping_job, minimum_interval_seconds=5, default_status=DefaultSensorStatus.RUNNING)
def marker_file_sensor(context: SensorEvaluationContext) -> RunRequest | SkipReason:
    markers = list_files(INBOX, f"*{MARKER_SUFFIX}")
    if not markers:
        return SkipReason(f"no {MARKER_SUFFIX} file in {INBOX}")
    marker = markers[0]
    return RunRequest(run_key=f"{marker.name}-{marker.stat().st_mtime_ns}", tags={"marker": marker.name})


# Dagster loads a code location from the one Definitions object at module scope, so the parts are merged here and none of them is a module-scope name.
defs = Definitions.merge(
    Definitions(jobs=[ping_job, group_probe_job], schedules=[ping_every_minute], sensors=[marker_file_sensor]),
    lineage_sample.defs,
    housekeeping.defs,
    record_load.defs,
    table_checks.defs,
    Definitions(sensors=run_folder_sensors),
)
