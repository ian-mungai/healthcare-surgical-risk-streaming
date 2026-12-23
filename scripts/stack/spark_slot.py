"""The one Spark slot: one batch Spark job runs at a time on a Docker engine, whichever of the four Spark groups it belongs to and however it starts.

The always-on streaming job (``spark_stream``) holds no slot: its limit is part of the always-on sum, and it runs beside the one batch job. The host's memory
figure assumes the limit of one batch Spark job (``infra/heavy_memory.tf``), but each batch workload is its own service group, so the memory check
of one group cannot see another group's job. The slot is a container name that Docker itself keeps unique. Every supported launcher starts its Spark container
with ``--name SLOT_NAME`` (Docker: https://docs.docker.com/reference/cli/docker/container/run/#name and, for a one-off of a Compose service,
https://docs.docker.com/reference/cli/docker/compose/run/), so a second launch fails on the name and is reported as the slot being busy. No lock file stands
between the check and the start: the engine decides, once, when it creates the container.

The slot is held exactly as long as the container exists. A client that is killed, a restart of the code location container and a ``docker pause`` of the job
change nothing, because the container is the holder and not the process that started it. No launch uses ``--rm``: every launcher ends through ``run_owned``,
the one cleanup path, which after success, failure, a deadline or an interrupt stops and removes only its own container (the one that carries its own
``OWNER_LABEL`` value, by container ID), reads the engine again, removes again after a failure only once a newer listing names the container as its own
again, counts the slot as released only after a listing that worked before the deadline shows no container of its own, and reports a container that
survives: a ``SlotError`` that a launcher raises holds its ID and state and shows only its closed code, and a report that goes to standard error is the one
fixed line ``UNPROVEN_LINE`` with the closed code ``spark_slot_left``, which holds no value of the engine's replies. Every cleanup of one run (one owner value),
its launches, their retries, a stall watch, the final settlement and the read-back of its journal included, takes one state, the run's teardown of the one
cleanup engine (``scripts/cleanup_engine.py``,
``run_teardown``), made at the run's first launch and kept until its verdict: no cleanup of the run takes a fresh one. Each phase of it (a launch with its
cleanups, a settlement, a wait for pending launches) has one deadline, ``CLEANUP_SECONDS`` from the phase's first cleanup or the deadline that the caller
gives, that is checked before every call and that bounds the stop of each call's own processes too; an interrupt of one of its calls, raised after the
cleanup; ``CLEANUP_ATTEMPTS`` failed listings and ``CLEANUP_ATTEMPTS`` removals for the whole phase, with listings going on after the removals are used up.
For the whole run, each kept ID that a newer listing gives another owner is never removed and blocks the slot, and a stop of a command's processes that was
not confirmed stays; the verdict is clean only when a listing shows no container of this launch and every stop of a command's processes was confirmed. A
launch whose cleanup is not clean raises ``SlotError``, whatever its job returned. A container
with the slot's name that another launch started is never touched. A container that is left over (a launcher that was killed, or a removal that failed) keeps
the name, so the slot stays busy: remove that container by hand.

The container that stays after its job is also how a launcher knows whether the engine created it. A launch counts as refused at its create step only when the
command exited 1, wrote nothing on standard output, wrote the engine's whole refusal of the slot's name (``NAME_REFUSAL``) and the engine holds no container of
this launch under the name. A job whose container was created is therefore never started a second time, whatever it printed.

Before it starts a container, a launcher also reads which Spark services of its project are alive (running, paused or restarting): a service container that
does not carry the slot's name, such as one of an older version, holds the slot too. A wait is bounded by a deadline that every read before a start obeys: the
time that is left is computed before each one, none starts at or after the end of the wait, and a free reading at or after it admits nothing. The Dagster runs
of the Spark groups share the run tag ``surgical_risk/spark`` (``orchestration/surgical_risk/concurrency.py``), which the run queue limits to one.
``group-up`` starts no Spark group (``scripts/stack/groups.py``).
"""

from __future__ import annotations

import argparse
import functools
import math
import re
import sys
import threading
import time
import uuid
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from subprocess import CompletedProcess

from scripts import process
from scripts.cleanup_engine import Teardown, TimeUp
from scripts.ingestion.notice import FixedTextError, Refusal, RefusalCoded
from scripts.process import TimeoutExpired, run_command, timeout_text
from scripts.stack.job_workloads import SPARK_SERVICES

SLOT_NAME = "surgical-risk-spark-slot"
OWNER_LABEL = "surgical-risk.spark_slot_owner"
POLL_SECONDS = 5.0
# The most that one read of the engine may take, and the time that the stop of a container may take before it is removed by force.
READ_SECONDS = 60.0
STOP_SECONDS = 30
# The cleanup of a launch reads again after a failure and removes again after a listing that names its container, up to ``CLEANUP_ATTEMPTS`` failed listings
# and ``CLEANUP_ATTEMPTS`` removals with a pause before each retry, within the time that one read, a stop, a removal and a second read could already take: no
# call starts after it, each call gets at most the time that is left less the stop of its own processes, and a reply after it proves nothing.
CLEANUP_SECONDS = READ_SECONDS + (STOP_SECONDS + READ_SECONDS) + READ_SECONDS + READ_SECONDS
CLEANUP_ATTEMPTS = 3
# The actions whose attempts the teardown counts (``Teardown.count``).
FAILED_LISTING, REMOVAL = "failed listing", "removal"
RETRY_PAUSE_SECONDS = 0.5
# The whole refusal of Docker Engine 29.9.3 for the slot's name (``nameConflictError``), which Compose passes on from the create step of a one-off, and
# Compose's exit status then: https://github.com/moby/moby/blob/docker-v29.9.3/daemon/errors.go#L55-L63
# and https://github.com/docker/compose/blob/v5.8.0/pkg/compose/run.go#L197-L205
NAME_REFUSAL = re.compile(
    rf'Error response from daemon: Conflict\. The container name "/{SLOT_NAME}" is already in use by container "[0-9a-f]{{64}}"\. '
    r"You have to remove \(or rename\) that container to be able to reuse that name\."
)
REFUSED_STATUS = 1
# What standard error gets when a launch cannot prove its container gone: fixed text only, because the standard error of a run holds no value of a reply.
UNPROVEN_TEXT = f"this launch's container may still hold the one Spark slot ({SLOT_NAME}): check it with docker container ls --all"
# The line on standard error of a launch whose container may be left: the fixed text and its closed code, as the README names it.
UNPROVEN_LINE = f"spark_slot: {UNPROVEN_TEXT} [{Refusal.SPARK_SLOT_LEFT}]\n"
LIVE_STATES = frozenset({"running", "paused", "restarting"})
LISTING = '{{.ID}}|{{.State}}|{{.Label "' + OWNER_LABEL + '"}}'
# The full ID of a container, as ``--no-trunc`` lists it: the only ID that a removal of the slot takes.
FULL_ID = re.compile(r"[0-9a-f]{64}")

Docker = Callable[[Sequence[str], float], CompletedProcess[str]]
Running = Callable[[float], Collection[str]]
BuildArguments = Callable[[Sequence[str]], Sequence[str]]


class SlotError(RefusalCoded, RuntimeError):
    """The slot cannot be claimed. The message holds the reason and never the text of a container, but it can hold a container's ID and state or the exit
    value of ``docker``, so a command shows only its type name and the closed code that each raise gives it."""


class FixedSlotError(SlotError, FixedTextError):
    """A slot refusal whose whole text is fixed advice. A command shows it."""


class SlotBusy(SlotError):
    """The one Spark slot is taken. The message names the container or the Spark services that hold it, so each raise carries ``spark_slot_busy``."""


@dataclass(frozen=True, slots=True)
class SlotContainer:
    """The container that has the slot's name: its full ID, its state and the value of its owner label (empty when it has none)."""

    id: str
    state: str
    owner: str


def spark_holders(running: Collection[str]) -> tuple[str, ...]:
    """The Spark services among the live services, in name order."""
    return tuple(sorted(set(running) & set(SPARK_SERVICES)))


def busy_message(holders: Sequence[str]) -> str:
    return f"the one Spark slot is held by {', '.join(holders)}: one Spark job runs at a time"


def finite_seconds(value: str | float) -> float:
    """A number of seconds that is finite and not negative. Anything else (``nan``, ``inf``, a negative number, a word) is refused."""
    try:
        seconds = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError("not a number") from None
    if not math.isfinite(seconds) or seconds < 0:
        raise argparse.ArgumentTypeError("not a finite number of seconds that is 0 or more")
    return seconds


def checked_wait(wait_seconds: float) -> float:
    """``wait_seconds`` when it is a finite number of seconds that is 0 or more, else a ``SlotError``."""
    try:
        return finite_seconds(wait_seconds)
    except argparse.ArgumentTypeError:
        raise FixedSlotError("the wait for the one Spark slot must be a finite number of seconds that is 0 or more") from None


def new_owner() -> str:
    """The owner value of one launch: it tells this launch's container from every other container that has the slot's name."""
    return uuid.uuid4().hex


def slot_options(owner: str) -> list[str]:
    """The options of ``docker compose run`` that make a launch take the slot: the slot's name, and the label that marks the container as this launch's."""
    return ["--name", SLOT_NAME, "--label", f"{OWNER_LABEL}={owner}"]


def local_docker(env: dict[str, str] | None = None) -> Docker:
    """The ``docker`` of this machine: each call runs one command with a deadline and gives its output exactly as the process wrote it (rule E9.5): the reply of
    a job in the slot passes through it."""

    def call(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
        return run_command("docker", arguments, timeout=timeout, env=env, keep_newlines=True)

    return call


def slot_container(docker: Docker, timeout: float = READ_SECONDS) -> SlotContainer | None:
    """The container that has the slot's name in any state, or ``None``. A failed read is a ``SlotError``: a slot that cannot be read is not free. A listing
    with anything on standard error, or one whose last row has no line break, is a failed read too, because a diagnostic there can say that it was cut or stale
    and a cut row can hold a part of an owner label; the error does not repeat it."""
    try:
        result = docker(["container", "ls", "--all", "--no-trunc", "--filter", f"name=^/{SLOT_NAME}$", "--format", LISTING], timeout)
    except TimeoutExpired:
        raise SlotError(f"the container of the one Spark slot cannot be read: {timeout_text('docker', timeout)}").coded(Refusal.DOCKER_TIMED_OUT) from None
    except FileNotFoundError:
        raise FixedSlotError("the container of the one Spark slot cannot be read: docker is not installed or not on the path") from None
    if result.returncode != 0:
        raise SlotError(f"the container of the one Spark slot cannot be read: docker exited {result.returncode}").coded(Refusal.DOCKER_FAILED)
    if result.stderr:
        raise FixedSlotError("the container of the one Spark slot cannot be read: the listing came with a diagnostic")
    if result.stdout and not result.stdout.endswith("\n"):
        # A reply cut inside its last row (a cut owner label reads as another launch's) is no answer: the engine ends each row with its line break.
        raise FixedSlotError("the container of the one Spark slot cannot be read: the listing is not whole")
    found: SlotContainer | None = None
    for line in result.stdout.split("\n"):
        if not line.strip():
            continue
        parts = line.split("|", 2)
        if len(parts) != 3 or FULL_ID.fullmatch(parts[0]) is None or not parts[1]:
            # A listing that exited 0 with a line of another form is no answer: a slot that cannot be read is not free.
            raise FixedSlotError("the container of the one Spark slot cannot be read: the listing is not in its own form")
        if found is not None:
            # One name is held by one container at most: a second row is not the engine's answer, and no ID of either row is used.
            raise FixedSlotError("the container of the one Spark slot cannot be read: the listing holds more than one container")
        found = SlotContainer(*parts)
    return found


def require_free(docker: Docker, timeout: float = READ_SECONDS) -> None:
    """Raise ``SlotBusy``, with the container's ID and state, while any container has the slot's name. No launch or retry starts while one does."""
    held = slot_container(docker, timeout)
    if held is not None:
        raise SlotBusy(f"the one Spark slot is held by the container {SLOT_NAME}, ID {held.id} ({held.state}): one Spark job runs at a time").coded(
            Refusal.SPARK_SLOT_BUSY
        )


# The teardown of each run, by its owner value (``run_teardown``).
RUNS: dict[str, Teardown] = {}
RUNS_LOCK = threading.Lock()


def new_run(owner: str) -> Teardown:
    """Start the teardown of a new run under ``owner``, at the run's start and before its first launch: a teardown that an earlier run of the same owner in
    this process left (a test that runs several) is not the new run's."""
    with RUNS_LOCK:
        RUNS[owner] = Teardown(CLEANUP_SECONDS)
        return RUNS[owner]


def run_teardown(owner: str, clock: Callable[[], float] | None = None, sleep: Callable[[float], None] | None = None) -> Teardown:
    """The one teardown of the run whose launches carry ``owner``: made by its first call (with the launcher's clock, ``CLEANUP_SECONDS`` for a phase that
    names no deadline) and the same object for every later call, so what a cleanup of the run learned holds until the run's verdict."""
    with RUNS_LOCK:
        if owner not in RUNS:
            RUNS[owner] = Teardown(CLEANUP_SECONDS, clock=clock, sleep=sleep)
        return RUNS[owner]


def cleanup_call(teardown: Teardown, docker: Docker, words: list[str], limit: float) -> CompletedProcess[str] | None:
    """One command of the cleanup through the teardown (``Teardown.dispatch``), or ``None`` when it fails or is interrupted. The command leaves the time
    that the stop of its own processes may take (``Teardown.command_seconds`` with ``process.KILL_WAIT_SECONDS``); that stop takes the teardown too, so its
    deadline and its verdict hold it."""
    try:
        return teardown.dispatch(f"docker {words[1]}", lambda: docker(words, teardown.command_seconds(limit, process.KILL_WAIT_SECONDS)))
    except TimeUp:
        raise
    except Exception:
        return None


def read_slot(teardown: Teardown, docker: Docker, owner: str) -> bool | None:
    """``True`` when a listing works and shows no container of this launch, ``False`` when it shows one or a kept ID with another owner (``Teardown.listed``),
    ``None`` when it fails."""

    def through(words: Sequence[str], limit: float) -> CompletedProcess[str]:
        result = cleanup_call(teardown, docker, list(words), limit)
        if result is None:
            raise FixedSlotError("the container of the one Spark slot cannot be read")
        return result

    try:
        found = slot_container(through, READ_SECONDS)
    except SlotError:
        teardown.unlisted()
        return None
    return teardown.listed(None if found is None else (found.id, found.state, found.owner == owner))


def remove_fresh(teardown: Teardown, docker: Docker) -> None:
    """Stop the fresh container when the listing showed it live, then remove it by ID. A failed stop sends no removal: the next listing decides."""
    container_id = teardown.take_fresh()
    if container_id is None:
        return
    if teardown.containers.get(container_id) in LIVE_STATES:
        stopped = cleanup_call(teardown, docker, ["container", "stop", "--time", str(STOP_SECONDS), container_id], STOP_SECONDS + READ_SECONDS)
        if stopped is None or stopped.returncode != 0:
            return
    cleanup_call(teardown, docker, ["container", "rm", "--force", "--volumes", container_id], READ_SECONDS)


def clear_slot(teardown: Teardown, docker: Docker, owner: str) -> bool | None:
    """Read, and remove after each listing that shows a container of this launch, until a listing that worked before the deadline is clean.

    The failed listings and the removals of the whole teardown each have ``CLEANUP_ATTEMPTS`` (``Teardown.count``), with a pause before each retry; listings
    go on after the removals are used up. A conflict, recorded now or by an earlier cleanup of the teardown, ends it with nothing more sent. Gives ``True``
    when the slot is free, ``False`` when a container of this launch is there or its owner changed, ``None`` when the last listing failed."""
    if teardown.conflicts:
        return False
    teardown.expect_containers()
    clean: bool | None = None
    try:
        while teardown.used(FAILED_LISTING) < CLEANUP_ATTEMPTS:
            clean = read_slot(teardown, docker, owner)
            if clean or teardown.conflicts:
                return clean
            if clean is None:
                if teardown.count(FAILED_LISTING) < CLEANUP_ATTEMPTS:
                    teardown.pause(RETRY_PAUSE_SECONDS)
                continue
            if teardown.used(REMOVAL) >= CLEANUP_ATTEMPTS:
                return False
            if teardown.used(REMOVAL):
                teardown.pause(RETRY_PAUSE_SECONDS)
            teardown.count(REMOVAL)
            remove_fresh(teardown, docker)
        return None
    except TimeUp:
        return None if clean is None else False


def slot_report(teardown: Teardown, clean: bool | None) -> str | None:
    """``None`` when the teardown is clean (``Teardown.clean``), else the report of what is, or may be, still there, with an ID and a state only."""
    if clean and teardown.clean():
        return None
    if teardown.conflicts:
        return (
            f"the container of the one Spark slot ({SLOT_NAME}) was named as this launch's and then as another launch's: container {teardown.conflicts[0]} "
            f"was not removed and may still hold the slot: check it with docker container ls --all"
        )
    if clean:
        return (
            f"the container of the one Spark slot ({SLOT_NAME}) is gone, but a process of a command of its cleanup was not proved stopped and may be left: "
            "check the processes of docker"
        )
    if not teardown.named:
        return (
            f"the container of the one Spark slot cannot be read: this launch's container may still hold the slot ({SLOT_NAME}): "
            "check it with docker container ls --all"
        )
    last = list(teardown.named)[-1]
    state = teardown.named[last]
    if clean is None:
        return (
            f"the container of the one Spark slot cannot be read after its removal: container {last} (last read {state}) may still hold the slot "
            f"({SLOT_NAME}): check it with docker container ls --all"
        )
    return (
        f"the container of the one Spark slot ({SLOT_NAME}) is still there after it was stopped and removed: container {last} ({state}); "
        f"remove it with docker container rm --force {last}"
    )


def clear_owned(docker: Docker, owner: str, seen: list[str] | None = None, *, teardown: Teardown | None = None) -> str | None:
    """Stop and remove the container of this launch, by ID, and read the engine again. Another launch's container is left as it is.

    ``teardown`` is the one cleanup state of the run that this cleanup is part of (``run_teardown`` of ``owner`` when it is ``None``): every cleanup of one
    run takes the same one (``scripts/cleanup_engine.py``). The cleanup runs to its end with the stop signals held and under the deadline of the
    teardown's phase, which bounds every call, the last listing and the stop of each call's own processes included. Return ``None`` only when the teardown is
    clean: a listing that worked before the deadline shows no container of this launch and every stop of a command's processes of the run was confirmed.
    Else return the report of what is, or may be, left: the slot is not free. The report holds fixed words, the slot's name and the engine's ID and state
    only. Each ID of a container of this launch that a listing of the phase found (``Teardown.named``, never one of an earlier launch) goes into ``seen``.
    An interrupt of one of its calls is raised after the cleanup ends, after ``UNPROVEN_TEXT`` goes to standard error when a container may be left.
    """
    teardown = teardown if teardown is not None else run_teardown(owner)
    with teardown.held():
        report = slot_report(teardown, clear_slot(teardown, docker, owner))
        if seen is not None:
            seen.extend(found for found in teardown.named if found not in seen)
        interrupt = teardown.take_interrupt()
        if interrupt is not None:
            if report is not None:
                sys.stderr.write(UNPROVEN_LINE)
            raise interrupt
    return report


def slot_settled(teardown: Teardown) -> bool:
    """Whether no later cleanup of the teardown can free the slot: a conflict, an unconfirmed stop or failed listings that are used up."""
    return teardown.settled() or teardown.used(FAILED_LISTING) >= CLEANUP_ATTEMPTS


def remove_owned(docker: Docker, owner: str, *, teardown: Teardown | None = None) -> None:
    """``settle_owned``, or the ``SlotError`` that holds its report."""
    report = settle_owned(docker, owner, teardown=teardown)
    if report is not None:
        raise SlotError(report).coded(Refusal.SPARK_SLOT_LEFT)


def end_owned(docker: Docker, owner: str, seen: list[str] | None = None, *, teardown: Teardown | None = None) -> None:
    """``settle_owned`` for an ending that already has a result or an error: ``UNPROVEN_TEXT`` goes to standard error and hides neither."""
    if settle_owned(docker, owner, seen, teardown=teardown) is not None:
        sys.stderr.write(UNPROVEN_LINE)


def settle_owned(docker: Docker, owner: str, seen: list[str] | None = None, *, teardown: Teardown | None = None) -> str | None:
    """``clear_owned`` for the end of a launch: a failure of the cleanup itself is a report and never an exception. An interrupt is raised as
    ``clear_owned`` raises it."""
    try:
        return clear_owned(docker, owner, seen, teardown=teardown)
    except Exception:
        return f"the cleanup did not finish: the one Spark slot ({SLOT_NAME}) may still be held; check it with docker container ls --all"


def refused_by_name(result: CompletedProcess[str]) -> bool:
    """Whether the command's own result can be the engine's refusal to create the slot's container: its exit status, no output and the whole refusal as the
    last line of its errors, that line and nothing else. An error that quotes the refusal inside its own line, or ends with another line, is no refusal."""
    lines = [line.rstrip() for line in result.stderr.splitlines() if line.strip()]
    return result.returncode == REFUSED_STATUS and not result.stdout and bool(lines) and NAME_REFUSAL.fullmatch(lines[-1]) is not None


def lost_the_name(docker: Docker, result: CompletedProcess[str], owner: str, read_seconds: Callable[[], float] = lambda: READ_SECONDS) -> bool:
    """Whether the engine refused to create this launch's container: ``refused_by_name``, and the engine holds no container of this launch under the name.
    A created container stays until ``run_owned`` removes it, so its job is never taken for a refusal. The holder that won can be gone by this read."""
    if not refused_by_name(result):
        return False
    found = slot_container(docker, read_seconds())
    return found is None or found.owner != owner


def run_owned(
    docker: Docker,
    owner: str,
    start: Callable[[], CompletedProcess[str]],
    read_seconds: Callable[[], float] = lambda: READ_SECONDS,
    teardown: Teardown | None = None,
) -> tuple[CompletedProcess[str], bool]:
    """The one launch and cleanup path of every launcher: run ``start``, and whatever ends it, end the container of this launch.

    Return the result and whether the engine refused the create (no job ran). A result is returned only when the cleanup is clean, else a ``SlotError``
    names what may be left. A deadline is raised only when the cleanup is clean too. An interrupt or any other failure is raised as it is, after a surviving
    container is reported. When the owner check of a refusal cannot run (the wait is used up or the read fails), the result is the job's own if the cleanup
    finds this launch's container, else the check's error is raised. The launch and its cleanups are one phase of the run's teardown (``run_teardown`` of
    ``owner`` when ``teardown`` is ``None``); a launcher that cleans up again after it (a run over SSH that ended with no result of its own) opens the phase
    around both.
    """
    if teardown is None:
        teardown = run_teardown(owner)
    with teardown.phase():
        return owned_run(docker, owner, start, read_seconds, teardown)


def owned_run(
    docker: Docker, owner: str, start: Callable[[], CompletedProcess[str]], read_seconds: Callable[[], float], teardown: Teardown
) -> tuple[CompletedProcess[str], bool]:
    """``run_owned`` inside its phase."""
    unchecked: SlotError | None = None
    try:
        result = start()
        try:
            if lost_the_name(docker, result, owner, read_seconds):
                return result, True
        except SlotError as error:
            unchecked = error
    except TimeoutExpired:
        report = settle_owned(docker, owner, teardown=teardown)
        if report is not None:
            raise SlotError(report).coded(Refusal.SPARK_SLOT_LEFT) from None
        raise
    except BaseException:
        end_owned(docker, owner, teardown=teardown)
        raise
    seen: list[str] = []
    report = settle_owned(docker, owner, seen, teardown=teardown)
    if report is not None:
        raise SlotError(report).coded(Refusal.SPARK_SLOT_LEFT)
    if unchecked is not None and not seen:
        raise unchecked
    return result, False


def holder_text(docker: Docker, timeout: float) -> tuple[str, ...]:
    """The holder of the slot's name as a message word, empty when no container has the name."""
    found = slot_container(docker, timeout)
    return () if found is None else (f"the container {SLOT_NAME} ({found.state})",)


def run_in_slot(
    build: BuildArguments,
    *,
    running: Running,
    deadline_seconds: float,
    env: dict[str, str] | None = None,
    wait_seconds: float = 0,
    poll_seconds: float = POLL_SECONDS,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    docker: Docker | None = None,
) -> CompletedProcess[str]:
    """Start one Spark container in the slot and return its result, or raise ``SlotBusy`` when the slot stays taken for ``wait_seconds``.

    ``build`` returns the ``docker`` arguments of the launch from the slot's options (``slot_options``), which it puts before the service name. ``running``
    reads the live services within the seconds that it is given. A positive wait is a deadline for every read before a start: each read gets the time that is
    left, none starts at or after the end of the wait, a free reading at or after it admits nothing, and each sleep is cut to the time that is left. A launch's
    arguments are built before the last clock check: no launch is dispatched at or after the end of the wait. With no wait the first reading decides.

    A refused create is tried again only within the wait that is left. A job whose container was created is run once. ``run_owned`` ends the container: when
    it passes ``deadline_seconds``, its client is killed by ``run_command`` and it is stopped and removed before ``TimeoutExpired`` is raised, or a
    ``SlotError`` names it.
    """
    wait = checked_wait(wait_seconds)
    call = docker or local_docker(env)
    owner = new_owner()
    started = clock()
    holders: tuple[str, ...] = ()

    def read_seconds() -> float:
        """The seconds of the next admission read: what is left of the wait and at most ``READ_SECONDS``. No read starts at or after the end of the wait."""
        if wait == 0:
            return READ_SECONDS
        left = wait - (clock() - started)
        if left <= 0:
            raise SlotBusy(busy_message(holders) if holders else f"the wait of {wait:g} seconds ended before the slot was read as free").coded(
                Refusal.SPARK_SLOT_BUSY
            )
        return min(READ_SECONDS, left)

    while True:
        holders = spark_holders(running(read_seconds())) or holder_text(call, read_seconds())
        if not holders:
            arguments = build(slot_options(owner))
            if wait > 0 and clock() - started >= wait:
                raise SlotBusy(f"the wait of {wait:g} seconds ended before the slot was read as free").coded(Refusal.SPARK_SLOT_BUSY)
            result, refused = run_owned(call, owner, functools.partial(call, arguments, deadline_seconds), read_seconds, run_teardown(owner, clock, sleep))
            if not refused:
                return result
            holders = (f"the container {SLOT_NAME}",)
        remaining = wait - (clock() - started)
        if remaining <= 0:
            raise SlotBusy(busy_message(holders)).coded(Refusal.SPARK_SLOT_BUSY)
        sleep(min(poll_seconds, remaining))
