"""The admission check: whether a service group fits in the host's available memory before it starts.

The limits file (``compose/limits.yml``, read only through ``load_limits``) holds the reserve and, for each service of both runtimes, its group and its
memory limit. ``decide`` is a pure decision over stated figures. The group is admitted when

    reserve + limits of the supporting services not running + limits of the group's services not running <= available memory

and, for a Spark group (``batch_<workload>``), when no batch Spark service runs at all: the memory figure of the host assumes one batch Spark job, so a Spark
group waits for the one Spark slot (``scripts/stack/spark_slot.py``) while any batch Spark job runs, also a job of its own service. The always-on streaming job
(``spark_stream``) is a supporting service: it is counted as one and holds no slot.

A service that runs is left out of both sums, because its use is already inside the host's available figure. A service that does not run is counted by its
limit. A start that will start or replace a service names it as ``starting``: it is then counted by its limit also while it runs. The new container can use up
to that limit, and the memory that the old one gives back when it stops is not counted. Each such name must be a service of the group or a supporting service,
else the check is refused, because the name would count for nothing. A batch Spark service that runs still holds the slot when it is named. When every service
of the group and of the supporting group runs and none is named, nothing starts and the group is admitted. ``describe`` writes one message with the four
figures in MiB. A group that waits is not a failure of the program: it exits with ``EXIT_WAIT``.

``.venv/bin/python -m scripts.stack.admission <group> [--starting <names>]`` reads the host's available memory (``MemAvailable`` of ``/proc/meminfo``, Linux
only) and the running Compose services of the stack's project, then decides. The project is the one that ``COMPOSE_PROJECT_NAME`` names, else the one that
``compose.yml`` names: the code location's service sets the variable to the project that the deploy started it with. The test inputs ``--limits``,
``--available-mib`` and ``--running`` replace the limits file, the memory reading and the running-services reading. Names that ``--running`` gives and the
limits file does not hold are ignored. Exit status: 0 admitted, 75 the group waits, 1 refused (unknown group, invalid group name, a ``--starting`` name that
the check would not count, limits file that fails its checks, host that cannot be read), 2 wrong usage. An admitted group's decision is written to standard
output. A wait writes one fixed line to standard error and keeps the code of the wait in ``runs/local/admission_wait.txt``
(``WAIT_FILE``): a failure shows no configured group and no figure (lead rule E3).
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from pathlib import Path

from scripts.ingestion.closed import QuietParser
from scripts.ingestion.notice import FixedTextError, Refusal, RefusalCoded
from scripts.operator_output import keep_codes, operator_command, show, show_error
from scripts.process import TimeoutExpired, run_command, timeout_text
from scripts.stack.job_workloads import SPARK_GROUPS
from scripts.stack.limits import LIMITS_FILE, SERVICE_NAME, Limits, LimitsError, load_limits
from scripts.stack.spark_slot import spark_holders

EXIT_ADMITTED = 0
EXIT_REFUSED = 1
EXIT_WAIT = 75
# The local file of a wait, which holds only the wait's code: no command shows or keeps the group or its figures (lead rule E3).
WAIT_FILE = "admission_wait.txt"
# The fixed text of a wait (lead rule E3): a wait for the one Spark slot is never shown as a memory shortfall.
MEMORY_WAIT_ADVICE = "the group does not fit in the available memory"
SLOT_WAIT_ADVICE = "the group waits for the one Spark slot: one Spark job runs at a time; start it again after the running Spark job ends"
SUPPORTING_GROUP = "supporting"
# The service groups of this project, fixed here so that a refusal names them and never a group of a limits file that a user can edit. A fast test
# holds them equal to the groups of the tracked limits file.
PROJECT_GROUPS: tuple[str, ...] = (SUPPORTING_GROUP, "ingestion", *SPARK_GROUPS)
COMPOSE_PROJECT = "surgical_risk"
PROJECT_VARIABLE = "COMPOSE_PROJECT_NAME"
MEMINFO = Path("/proc/meminfo")
ASCII_DIGITS = re.compile(r"[0-9]+")
AVAILABLE_LINE = re.compile(r"^MemAvailable:\s+(\d+) kB$", re.MULTILINE)
DOCKER_DEADLINE_SECONDS = 30
KIB_PER_MIB = 1024


class AdmissionError(RefusalCoded, ValueError):
    """The group or the host cannot be judged, which is a refusal and not a wait. The class that callers catch; every raise is of the fixed subclass."""


class FixedAdmissionError(AdmissionError, FixedTextError):
    """An admission refusal whose whole text is fixed advice: constants and the groups of the limits file, never a typed name, a path or a reply. A command
    shows it."""


@dataclass(frozen=True)
class Decision:
    group: str
    reserve_mib: int
    supporting_mib: int
    group_mib: int
    available_mib: int
    slot_holders: tuple[str, ...] = ()

    @property
    def needed_mib(self) -> int:
        return self.reserve_mib + self.supporting_mib + self.group_mib

    @property
    def nothing_to_start(self) -> bool:
        return self.supporting_mib + self.group_mib == 0

    @property
    def admitted(self) -> bool:
        return not self.slot_holders and (self.nothing_to_start or self.needed_mib <= self.available_mib)


def not_running_mib(limits: Limits, group: str, running: Collection[str]) -> int:
    return sum(entry.memory_limit_mib for name, entry in limits.services.items() if entry.group == group and name not in running)


def decide(limits: Limits, group: str, running: Collection[str], available_mib: int, starting: Collection[str] = ()) -> Decision:
    """The decision for ``group`` over the limits, the names of the services that run, the host's available memory in MiB and the names of the services that
    the caller will start or replace."""
    if not SERVICE_NAME.fullmatch(group):
        raise FixedAdmissionError("the group name is not valid: it must be lower case letters, digits and underscores, starting with a letter")
    if group not in {entry.group for entry in limits.services.values()}:
        raise FixedAdmissionError(f"unknown group: the groups of this project are {', '.join(PROJECT_GROUPS)}")
    if not set(starting) <= {name for name, entry in limits.services.items() if entry.group in (group, SUPPORTING_GROUP)}:
        raise FixedAdmissionError("a service that is named as starting is neither in the group nor a supporting service, so it would count for nothing")
    holders = spark_holders(running) if group in SPARK_GROUPS else ()
    kept = set(running) - set(starting)
    supporting_mib = 0 if group == SUPPORTING_GROUP else not_running_mib(limits, SUPPORTING_GROUP, kept)
    return Decision(group, limits.host_reserve_mib, supporting_mib, not_running_mib(limits, group, kept), available_mib, holders)


def describe(decision: Decision) -> str:
    """The one message of a decision: the four figures with their names, and how far the group is from fitting."""
    verdict = "admitted" if decision.admitted else "waits"
    margin = decision.available_mib - decision.needed_mib
    if decision.slot_holders:
        return f"group {decision.group} waits: the one Spark slot is held by {', '.join(decision.slot_holders)}, and one Spark job runs at a time"
    ending = "nothing to start" if decision.nothing_to_start else (f"{margin} MiB spare" if decision.admitted else f"{-margin} MiB short")
    return (
        f"group {decision.group} {verdict}: reserve {decision.reserve_mib} MiB, supporting services {decision.supporting_mib} MiB, "
        f"group {decision.group_mib} MiB, available {decision.available_mib} MiB ({decision.needed_mib} MiB needed in all, {ending})"
    )


def parse_available_mib(text: str) -> int:
    """The ``MemAvailable`` figure of a ``/proc/meminfo`` text in whole MiB, rounded down."""
    match = AVAILABLE_LINE.search(text)
    if match is None:
        raise FixedAdmissionError("the memory report holds no MemAvailable line, so the available memory is unknown: state it with --available-mib")
    return int(match.group(1)) // KIB_PER_MIB


def read_available_mib(path: Path = MEMINFO) -> int:
    try:
        text = path.read_text()
    except OSError as error:
        raise FixedAdmissionError("cannot read the host's available memory from its memory report; state it with --available-mib") from error
    return parse_available_mib(text)


def parse_running(output: str) -> frozenset[str]:
    return frozenset(line.strip() for line in output.splitlines() if line.strip())


def read_running() -> frozenset[str]:
    """The service names of the running Compose containers of the stack's project."""
    project = os.environ.get(PROJECT_VARIABLE) or COMPOSE_PROJECT
    arguments = ["ps", "--filter", f"label=com.docker.compose.project={project}", "--format", '{{.Label "com.docker.compose.service"}}']
    try:
        result = run_command("docker", arguments, timeout=DOCKER_DEADLINE_SECONDS)
    except FileNotFoundError as error:
        raise FixedAdmissionError("cannot list the running services: docker is not installed; state them with --running") from error
    except TimeoutExpired as error:
        raise FixedAdmissionError(
            f"cannot list the running services: {timeout_text('docker ps', DOCKER_DEADLINE_SECONDS)}; state them with --running"
        ) from error
    if result.returncode != 0:
        raise FixedAdmissionError("cannot list the running services: docker ps failed; state them with --running").coded(Refusal.DOCKER_FAILED)
    return parse_running(result.stdout)


def check_group(
    group: str,
    *,
    limits_path: Path = LIMITS_FILE,
    available_mib: int | None = None,
    running: Collection[str] | None = None,
    starting: Collection[str] = (),
) -> Decision:
    """The decision for ``group`` with the figures not given read from the host. Raises ``AdmissionError`` or ``LimitsError`` for a refusal."""
    limits = load_limits(limits_path)
    known_running = read_running() if running is None else running
    return decide(limits, group, known_running, read_available_mib() if available_mib is None else available_mib, starting)


def whole_number(text: str) -> int:
    if not ASCII_DIGITS.fullmatch(text):
        raise argparse.ArgumentTypeError("the figure must be a whole number")
    return int(text)


def comma_names(text: str) -> frozenset[str]:
    return frozenset(name for name in text.split(",") if name)


def parser() -> argparse.ArgumentParser:
    command = QuietParser(prog="python -m scripts.stack.admission", description=__doc__.split("\n\n")[0] if __doc__ else None)
    command.add_argument("group", help="the service group to start")
    command.add_argument(
        "--starting", type=comma_names, default=frozenset(), help="services that this start will start or replace, comma separated, counted also while they run"
    )
    command.add_argument("--limits", type=Path, default=LIMITS_FILE, help="test input: a limits file in place of compose/limits.yml")
    command.add_argument("--available-mib", type=whole_number, help="test input: the host's available memory in MiB, in place of the reading of /proc/meminfo")
    command.add_argument("--running", type=comma_names, help="test input: the names of the running services, comma separated, in place of docker's list")
    return command


@operator_command
def main(argv: Sequence[str] | None = None) -> int:
    arguments = parser().parse_args(argv)
    try:
        decision = check_group(
            arguments.group,
            limits_path=arguments.limits,
            available_mib=arguments.available_mib,
            running=arguments.running,
            starting=arguments.starting,
        )
    except (AdmissionError, LimitsError) as error:
        show_error(error)
        return EXIT_REFUSED
    if decision.admitted:
        sys.stdout.write(f"admission: {describe(decision)}\n")
        return show("admission_admitted")
    # A wait shows no configured group and no figure (lead rule E3): only the wait's code is kept, in a local file.
    row = "admission_waits_slot" if decision.slot_holders else "admission_waits_memory"
    keep_codes(WAIT_FILE, [row])
    return show(row)


if __name__ == "__main__":
    sys.exit(main())
