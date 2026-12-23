"""Run one Spark job by hand through the one Spark slot: ``python -m scripts.stack.spark_run [--wait-seconds N] [--deadline-seconds N] <job> [arguments]``.

The job starts as ``docker compose run`` in the service and profile of its workload (``scripts/stack/job_workloads.py``), through the service's own entry
point, which refuses a job that is not mapped to its workload. The container is named ``spark_slot.SLOT_NAME``, which Docker allows once at a time on the
engine: the one Spark slot (``scripts/stack/spark_slot.py``) is held as long as that container exists, so the command does not start while any batch Spark
container (the table checks one-off, another ``spark_run``, a batch Spark service) is alive, whichever process or container started it. A job that passes its
deadline is stopped and its container removed before the command reports it. The command removes the container of a finished job too (no ``--rm``); one that
cannot be removed is reported with the closed code ``spark_slot_left`` on standard error, keeps the slot and leaves the exit status as the job's own.

Run it in the code location container, which reaches the Docker engine, from the host's compose folder with the deploy's env files (README, Retire an
unfinished Airbyte record load):

    cd /opt/platform/compose
    env -u IMAGE_DAGSTER -u IMAGE_REPLAY -u IMAGE_SPARK -u COMPOSE_PROFILES docker compose --env-file limits.env --env-file host.env --env-file profiles.env \
      exec dagster_code_location python -m scripts.stack.spark_run table_maintenance --dry-run

The command ends with one row of the result table (``scripts.results``; owner, Dec 5 2026: "Error messages use one closed result table") and that row's exit
status. The job's exit status decides the result: it is the command's status (owner, Dec 8 2026). The reply of the job is judged by
``scripts.reply_reader.process_reply`` (rule E9): its own row, which the launcher in the container ends with (its timeout, its refusal code or the row of its
exit status), passes only when it is the one terminal row besides warnings, its status is the job's, standard error holds no other line and a failure leaves
no product. For any other reply, a second terminal row, a progress line, a cut line, a killed job or a product beside a failure, the command ends with the row
of the status (``reply_invalid`` for the status 0, never ``exited_0``), or with ``unlisted_status`` for a status that the table does not name, keeps that
number and forwards no product. The job's warnings pass
before the last row only with a whole reply. A job that passed its deadline and whose container was removed is ``spark_run_the_job_passed_its`` (124), a
refusal is its row (the slot is taken or cannot be claimed, the container of a stopped job could not be removed, a setting is wrong or Docker failed) and wrong
usage is status 2 (no job, an unknown job, a job whose workload has no service, or a wait or a deadline that is not a finite number of seconds). The warning
``spark_slot_left`` is shown before the last row also when the job failed. The job's standard output is written only with a whole reply of the exit status 0.
Its other output is never forwarded or kept, because it can name a configured network, a path or a value of the data (lead rule E4, item 3): only the code of
the job's row is kept in ``runs/local/spark_run_output.txt`` (``OUTPUT_FILE``, through ``scripts.operator_output.keep_codes``).
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from scripts.ingestion.closed import QuietParser
from scripts.operator_output import keep_codes, operator_command, show, show_error
from scripts.process import TimeoutExpired
from scripts.reply_reader import Invalid, Pass, process_reply
from scripts.stack.admission import AdmissionError
from scripts.stack.groups import GroupError, compose_arguments, rendered_environment, running_services, settings_from_environment
from scripts.stack.job_workloads import JOB_WORKLOADS, JobWorkloadError, job_command, profile_of_job
from scripts.stack.limits import LimitsError, load_limits
from scripts.stack.spark_slot import Running, SlotError, finite_seconds, run_in_slot

DEADLINE_SECONDS = 3600.0
# The local file of the code of the job's row.
OUTPUT_FILE = "spark_run_output.txt"


def positive_seconds(value: str) -> float:
    seconds = finite_seconds(value)
    if seconds == 0:
        raise argparse.ArgumentTypeError("not more than 0 seconds")
    return seconds


def parser() -> argparse.ArgumentParser:
    command = QuietParser(prog="python -m scripts.stack.spark_run", description=__doc__.split("\n\n")[0] if __doc__ else None)
    command.add_argument("--wait-seconds", type=finite_seconds, default=0, help="how long to wait for a Spark job that runs to end (default 0: refuse)")
    command.add_argument("--deadline-seconds", type=positive_seconds, default=DEADLINE_SECONDS, help="how long the job has to end before it is stopped")
    command.add_argument("job", help="the job module in spark/jobs")
    command.add_argument("arguments", nargs=argparse.REMAINDER, help="the job's own arguments")
    return command


@operator_command
def main(argv: Sequence[str] | None = None, *, running: Running | None = None) -> int:
    """Run the job and return the exit status. ``running`` reads the running services and defaults to the stack's own."""
    arguments = parser().parse_args(argv)
    job: str = arguments.job
    try:
        if job not in JOB_WORKLOADS:
            return show("spark_run_unknown_job")
        words = job_command(job, *arguments.arguments)
        profile = profile_of_job(job)
    except JobWorkloadError:
        return show("spark_run_no_service")
    try:
        settings = settings_from_environment()
        limits = load_limits(settings.limits_file)
        environment = rendered_environment(settings, limits)
        result = run_in_slot(
            lambda options: compose_arguments(settings, profile, "run", "--no-TTY", "--no-deps", *options, *words),
            running=running or (lambda timeout: running_services(settings, limits, timeout)),
            deadline_seconds=arguments.deadline_seconds,
            env=environment,
            wait_seconds=arguments.wait_seconds,
        )
    except TimeoutExpired:
        return show("spark_run_the_job_passed_its")
    except (SlotError, GroupError, AdmissionError, LimitsError) as error:
        return show_error(error)
    # The job's own output other than its warnings and its row is neither forwarded nor kept: it can name a configured network, a path or a value of the data.
    verdict = process_reply(result.stdout, result.stderr, result.returncode)
    for warning in () if isinstance(verdict, Invalid) else verdict.warnings:
        show(warning)
    show(verdict.row)
    keep_codes(OUTPUT_FILE, [verdict.row])
    if isinstance(verdict, Pass):
        sys.stdout.write(verdict.product)
    return result.returncode


if __name__ == "__main__":
    sys.exit(main())
