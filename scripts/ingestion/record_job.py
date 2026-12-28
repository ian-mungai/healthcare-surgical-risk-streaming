"""The launch of the record job from the code location: a one-off of the Spark service of its workload, in the one Spark slot.

The job (``spark/jobs/record_load.py``) starts as ``docker compose run`` in the service and profile that ``scripts/stack/job_workloads.py`` gives it, with no
service it depends on started and through the service's own entry point, as the table checks job does. Its plan is its one argument; it holds the run, the
branch, a hash and the bucket and keys of the copies, and no secret. The container takes the one Spark slot (``scripts/stack/spark_slot.py``), so no other
Spark job runs beside it, and it is removed when the job ends, also after its deadline. The environment of the command is the one of the group commands, with
the memory limits of the limits file.
"""

from __future__ import annotations

from collections.abc import Sequence

from scripts.ingestion.notice import Refusal, describe_error
from scripts.ingestion.record_load import FixedLoadError, JobReply
from scripts.process import TimeoutExpired
from scripts.reply_reader import Pass, process_reply
from scripts.stack.admission import AdmissionError
from scripts.stack.groups import GroupError, Settings, compose_arguments, rendered_environment, running_services
from scripts.stack.job_workloads import job_command, profile_of_job
from scripts.stack.limits import LimitsError, load_limits
from scripts.stack.spark_slot import (
    READ_SECONDS,
    Running,
    SlotBusy,
    SlotError,
    busy_message,
    local_docker,
    require_free,
    run_in_slot,
    spark_holders,
)

JOB = "record_load"


class ComposeRecordJob:
    """``record_load.RecordJob`` through the stack's Compose files. ``running`` reads the live services within the seconds it is given and defaults to the
    stack's own."""

    def __init__(self, settings: Settings, deadline_seconds: float, running: Running | None = None) -> None:
        self.settings = settings
        self.deadline_seconds = deadline_seconds
        self.running = running or (lambda timeout: running_services(settings, load_limits(settings.limits_file), timeout))

    def require_idle(self) -> None:
        try:
            holders = spark_holders(self.running(READ_SECONDS))
            if holders:
                raise SlotBusy(busy_message(holders)).coded(Refusal.SPARK_SLOT_BUSY)
            require_free(local_docker())
        except (SlotError, GroupError) as error:
            raise FixedLoadError(f"the record job cannot start: {describe_error(error)}") from None
        except (AdmissionError, LimitsError) as error:
            raise FixedLoadError(f"the record job cannot start: the stack cannot be read ({type(error).__name__})") from None

    def run(self, plan: str) -> JobReply:
        def arguments(options: Sequence[str]) -> list[str]:
            return compose_arguments(self.settings, profile_of_job(JOB), *["run", "--no-TTY", "--no-deps", *options], *job_command(JOB, "--plan", plan))

        try:
            environment = rendered_environment(self.settings, load_limits(self.settings.limits_file))
            result = run_in_slot(arguments, running=self.running, deadline_seconds=self.deadline_seconds, env=environment)
        except TimeoutExpired:
            return JobReply(124, "")
        except SlotBusy as error:
            raise FixedLoadError(f"the record job does not start: {describe_error(error)}") from None
        except (SlotError, GroupError) as error:
            raise FixedLoadError(f"the record job did not run to a clean end: {describe_error(error)}") from None
        except (AdmissionError, LimitsError) as error:
            raise FixedLoadError(f"the record job does not start: the stack cannot be read ({type(error).__name__})") from None
        verdict = process_reply(result.stdout, result.stderr, result.returncode)
        whole = isinstance(verdict, Pass) and verdict.whole_lines() is not None
        return JobReply(result.returncode, verdict.product if isinstance(verdict, Pass) and whole else "")
