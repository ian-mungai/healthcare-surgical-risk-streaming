"""The entry point of every Spark job service: run one job module, and only when the job is mapped to the service's workload.

``python -m spark.launcher <job> [job arguments]`` is the entry point of the services ``spark_records``, ``spark_bronze``, ``spark_silver``, ``spark_gold``,
``spark_maintenance`` and ``spark_stream``, whose command names the streaming job. Each service sets ``SPARK_WORKLOAD`` to its workload, which is the AWS
identity that its credentials hold. The launcher asks ``scripts.stack.job_workloads.refusal_of`` whether ``spark.jobs.<job>`` belongs to that workload. It
refuses before the job's module is imported, so Spark has not started and no job runs under the identity of another layer. With no job, as when a container of
an older version of the service starts again, it prints its usage and exits 2: nothing runs, so a start of the service never rewrites a table. A refusal is
one fixed code on standard error, with no argument.

Every launch runs inside the one output boundary (``scripts.held_output``; owner, Dec 5 2026: "Error messages use one closed result table") and ends with
exactly one row of the result table (``scripts.results``) and that row's exit status. While the job runs, descriptors 1 and 2 are ``/dev/null``: the JVM that
Spark starts inherits them, so no native output of Spark, its log included, reaches the service's streams. Everything that the job writes to ``sys.stdout``
and ``sys.stderr`` is held: it follows after a job that succeeded, and it is dropped when the job fails. A line that the job wrote without its line break is
released as it was written, cut (rule E9.5), and a reply that is no whole reply of the table beside the status 0 ends with the row ``reply_invalid`` (rule
E9.6). A row that the job shows, its timeout or its own refusal code, passes through unchanged with the job's exit status; a nonzero exit status of the
job that is not that row's wins, with the row of that status in its place. A job that showed none ends with the row of its exit status, and an exception
that left it with the row of its class (``held_output.describe``), never its text. A refusal of the launcher is one of its own rows, and an interrupt ends
with its row.
"""

from __future__ import annotations

import contextlib
import os
import runpy
import sys
from collections.abc import Iterator, Mapping, Sequence
from typing import TextIO

from scripts.held_output import run_held, show
from scripts.stack.job_workloads import refusal_of

WORKLOAD_VARIABLE = "SPARK_WORKLOAD"


def descriptor_of(stream: TextIO | None) -> int | None:
    try:
        return None if stream is None else stream.fileno()
    except AttributeError, OSError, ValueError:
        return None


@contextlib.contextmanager
def native_output_dropped() -> Iterator[None]:
    """Point descriptors 1 and 2 at ``/dev/null`` for the job, and ``sys.stdout`` and ``sys.stderr`` that wrote to them at streams of the saved descriptors,
    and give all of them back afterwards."""
    originals = {1: sys.stdout, 2: sys.stderr}
    saved: dict[int, int] = {}
    opened: list[TextIO] = []
    for stream in originals.values():
        if stream is not None:
            stream.flush()
    null = os.open(os.devnull, os.O_WRONLY)
    try:
        for descriptor in (1, 2):
            saved[descriptor] = os.dup(descriptor)
            os.dup2(null, descriptor)
    finally:
        os.close(null)
    for descriptor, stream in originals.items():
        if stream is None or descriptor_of(stream) == descriptor:
            target = os.fdopen(os.dup(saved[descriptor]), "w", encoding="utf-8", errors="strict")
            opened.append(target)
            setattr(sys, "stdout" if descriptor == 1 else "stderr", target)
    try:
        yield
    finally:
        for held in opened:
            held.flush()
        sys.stdout, sys.stderr = originals[1], originals[2]
        for descriptor, copy in saved.items():
            os.dup2(copy, descriptor)
            os.close(copy)
        for held in opened:
            held.close()


def launch(arguments: list[str], environment: Mapping[str, str]) -> int:
    """Run the job named first in ``arguments`` as the main program with the other arguments, or show the launcher's refusal row."""
    if not arguments:
        return show("spark_launcher_usage")
    job, *rest = arguments
    code = refusal_of(job, environment.get(WORKLOAD_VARIABLE))
    if code is not None:
        return show(f"spark_launcher_{code}")
    module = f"spark.jobs.{job}"
    sys.argv = [module, *rest]
    runpy.run_module(module, run_name="__main__", alter_sys=True)
    return 0


def main(argv: Sequence[str] | None = None, environment: Mapping[str, str] | None = None) -> int:
    """Launch the job inside the output boundary with its native output dropped, and give the status of the one row that the launch ended with."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    with native_output_dropped():
        return run_held(lambda: launch(arguments, os.environ if environment is None else environment))


if __name__ == "__main__":
    sys.exit(main())
