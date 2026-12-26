"""The host starter: run the code location's start and stop requests on the host (``scripts/stack/start_requests.py``).

Owner decision of Dec 5 2026 13:44 PST: guarded starts run on the host, not inside Dagster. The systemd path unit ``host-starter.path`` (Ansible role
``host_starter``) starts ``host-starter.service``, which runs this command, while the ready folder holds an entry (``DirectoryNotEmpty=``). A path unit can
watch that folder because the request volume is a local volume that binds a fixed host folder, so the code location's writes land in that host folder and
inotify sees them; ``DirectoryNotEmpty=`` is checked again when the service ends, so a request written during a run starts the next one. No timer is
needed.

One run, for each entry of the ready folder, oldest first:

1. Take it once: read a regular file of at most ``MAX_REQUEST_BYTES`` bytes, no link (``O_NOFOLLOW``), then remove it before anything runs. It runs only
   when this removal itself succeeds: an entry that is already gone was taken back by its caller, so nothing runs and no result is written. A link, a
   folder or a file of another name is removed and runs nothing.
2. Refuse a request of another form (``request``) and one older than ``STALE_SECONDS`` (``stale``).
3. Hold it to the limits file: the group must be a group of it (``unknown_group``) and every service that it names one of that group's Compose services
   (``request``). A start of a Spark group (``spark_group``) and a stop of the always-on group (``always_on``) are refused.
4. Run the step on the host: a start of exactly the services that the request names through the guard (``scripts/stack/guard/compose_guard.py``, with the
   host's own view of its files and the trial project). It is ``failed``, and nothing starts, when the host leaves one of them out: AIStor unless the
   AIStor step recorded its start and every service that uses the lake always (only the connection playbook starts them, on its own check of the bucket);
   a stop with Compose's stop of the alive services that are not kept and a read that confirms it.
   A guard refusal is ``guard_<code>``; a failed start is ``failed``, a failed stop ``stop`` and a stop whose read-back shows a service that still runs
   ``stop_not_confirmed``; any other error is ``failed`` and the next request still runs.
5. Write ``{"code": <code>}`` to the result folder with ``write_new_file`` (whole or not at all), mode 0640; the folder's set-group bit gives it the
   code location's group.

A hidden part of a request that is still being written is left alone while it is younger than ``PART_SECONDS`` and removed after. Last, the run removes
results and hidden parts of the result folder older than ``RESULT_KEEP_SECONDS``. The code location's wait for health and its
admission check stay in the code location, which reads the engine through its socket. A message names a group or a code, never a container's text.

With ``--one-offs`` one run takes the one-off job requests of ``jobs`` instead, in the same way, each with its input ``inputs/<id>.json``, which is taken
with it (owner decision of Dec 8 2026, Q9). A job with no batch Spark service is ``unknown_job``. For each job:

1. ``slot_busy`` while a batch Spark service is alive or any container holds the name of the one Spark slot (``scripts/stack/spark_slot.py``).
2. The guard's ``job`` step creates the job's service, with no service it depends on, and checks it; a container of that service that exists already
   refuses the job (``guard_exists``). Before the start, the container is renamed to the slot's name, which Docker gives once (``slot_busy`` when another
   took it), and ``{"job", "arguments"}`` is written as ``input.json`` into the host folder of the project's volume ``one_off_input``, which the container
   mounts read-only at ``/run/one_off``. The container's reply and the volume's reply must name the same plain folder, else nothing is written or removed
   there (``failed``).
3. ``docker wait`` gives the job its deadline (``deadline``); the job's standard output is read with ``docker logs``. Its standard error is not passed
   on and goes with the container.
4. In every ending, a termination signal too, the container is stopped and removed by its ID and read as gone, and the input is removed, so that no
   later start of the service runs it again; stop signals are held until that removal ends. Before the start is checked, the guard removes what its create
   made (``guard_removal`` when it cannot). A container that cannot be shown gone keeps the slot: the log says so and the code is ``not_removed``, except
   that a finished job keeps its own result.
5. A finished job's output is ``<id>.out`` and its result ``{"code": "done", "exit": <status>}``; every other result is ``{"code": <code>}``. A request is
   reported ``done`` only once its whole result is written; an output whose result cannot be written is removed.

The request folder is the code location's to write, so the starter takes it and its subfolders only as real folders, never links, and reads and removes
each entry relative to the folder it opened. The run removes each old result with its output, by the result's age, inputs older than ``STALE_SECONDS`` that
no request waits with, and old hidden parts of the inputs.
The jobs have their own units (``host-starter-jobs.path`` and ``.service``), so that a long job delays no group request. The two units' starts share the
guard's trial project, so each guard call, never a job's run, holds the lock ``GUARD_LOCK_NAME`` beside the request folder; a wait for it ends after
``GUARD_LOCK_SECONDS`` and the request fails.

``python -m scripts.stack.host_starter --requests DIR --results DIR [--one-offs]`` runs from the deployed commit's runner checkout. The compose folder and the
project come from ``STACK_COMPOSE_DIRECTORY`` and ``COMPOSE_PROJECT_NAME`` as for the group command, which the unit sets. Exit status 0, or 1 when a folder
cannot be read or the run is ended by a termination signal, with one row of the closed result table (``scripts/results.py``). The lines of the run are the
unit's log and are written while it runs.
"""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import json
import os
import re
import shutil
import signal
import stat
import sys
import time
from collections.abc import Callable, Collection, Iterator, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from types import FrameType

from scripts.ingestion.closed import ClosedInputError, QuietParser
from scripts.ingestion.notice import Refusal
from scripts.ingestion.output_file import write_new_file
from scripts.operator_output import live, operator_command, show, show_error
from scripts.process import CompletedProcess, TimeoutExpired, run_command
from scripts.stack.groups import (
    ALWAYS_ON_GROUPS,
    START_DEADLINE_SECONDS,
    FixedGroupError,
    Group,
    GroupError,
    Settings,
    bucket_gated_group,
    find_group,
    guarded_compose,
    guarded_start,
    licensed_group,
    no_log,
    running_services,
    settings_from_environment,
    start_request,
    stop_compose,
)
from scripts.stack.guard import compose_guard as guard
from scripts.stack.job_workloads import SPARK_GROUPS, JobWorkloadError, profile_of_job, service_of
from scripts.stack.limits import Limits, LimitsError, load_limits
from scripts.stack.spark_slot import (
    READ_SECONDS,
    SLOT_NAME,
    STOP_SECONDS,
    UNPROVEN_TEXT,
    Docker,
    SlotBusy,
    require_free,
    slot_container,
    spark_holders,
)
from scripts.stack.start_requests import (
    INPUTS_FOLDER,
    JOBS_FOLDER,
    MAX_INPUT_BYTES,
    MAX_OUTPUT_BYTES,
    MAX_REQUEST_BYTES,
    OUTPUT_FILE,
    PART_FILE,
    PART_SECONDS,
    READY_FOLDER,
    REQUEST_FILE,
    STALE_SECONDS,
    OneOffResult,
    parse_input,
    parse_job_request,
    parse_request,
    read_small,
)

RESULT_KEEP_SECONDS = 3600.0
# The volume that holds a one-off's input, where its container mounts it, and the input file in it.
INPUT_VOLUME = "one_off_input"
INPUT_TARGET = "/run/one_off"
INPUT_NAME = "input.json"
LOGS_SECONDS = 300.0
GUARD_LOCK_NAME = "guard.lock"
GUARD_LOCK_SECONDS = 300.0
LOCK_POLL_SECONDS = 1.0
EXIT_STATUS = re.compile(r"(0|[1-9][0-9]{0,2})\n?")
Log = Callable[[str], None]


def wait_for_exit(arguments: list[str], seconds: float) -> str | None:
    """The output of ``docker wait``, None when the deadline passes first, or no text when the command fails."""
    try:
        result = run_command(arguments[0], arguments[1:], timeout=seconds, env={})
    except TimeoutExpired:
        return None
    except FileNotFoundError:
        return ""
    return result.stdout if result.returncode == 0 and not result.stderr else ""


@dataclass(frozen=True)
class OneOffEngine:
    """What a one-off job run asks of the machine: the guard's runner of Docker commands, the wait for a container's end and the live services."""

    run: guard.Runner = guarded_compose
    wait: Callable[[list[str], float], str | None] = wait_for_exit
    running: Callable[[Settings, Limits], Collection[str]] = running_services


@contextlib.contextmanager
def guard_lock(path: Path) -> Iterator[None]:
    """Hold the one lock around a guard call, waiting at most ``GUARD_LOCK_SECONDS``. The lock ends with the process; its empty file stays."""
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        ends = time.monotonic() + GUARD_LOCK_SECONDS
        while True:
            if time.monotonic() >= ends:
                raise GroupError("another start held the guard's lock past its deadline")
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                time.sleep(min(LOCK_POLL_SECONDS, max(0.0, ends - time.monotonic())))
        yield
    finally:
        os.close(descriptor)


def slot_reader(run: guard.Runner, request: guard.Request) -> Docker:
    """The slot's reads of the engine through the guard's runner."""

    def call(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
        status, output, errors = run(guard.docker_call(request, *arguments), None, timeout)
        return CompletedProcess(list(arguments), status, output, errors)

    return call


def input_folder(run: guard.Runner, request: guard.Request, identifier: str) -> Path:
    """The host folder of the project's input volume, which the job's container must mount read-only at ``INPUT_TARGET``: a plain volume whose own reply
    names the same folder, a folder and no link, as the container's mount."""
    container = guard.inspect(run, request, ("inspect", "--type", "container"), [identifier], "Id")[identifier]
    name = f"{request.project}_{INPUT_VOLUME}"
    mounts = [mount for mount in container.get("Mounts") or [] if mount.get("Destination") == INPUT_TARGET]
    if len(mounts) == 1 and (mounts[0].get("Type"), mounts[0].get("Name"), mounts[0].get("RW")) == ("volume", name, False):
        volume = guard.inspect(run, request, ("volume", "inspect"), [name], "Name")[name]
        source = str(mounts[0].get("Source", ""))
        same = "Options" in volume and not volume["Options"] and volume.get("Mountpoint") == source
        if same and guard.plain_path(source) and stat.S_ISDIR(os.lstat(source).st_mode):
            return Path(source)
    raise GroupError("the job's container does not mount the project's own input volume read-only at the folder that the volume names")


def finished(engine: OneOffEngine, request: guard.Request, identifier: str, seconds: float) -> OneOffResult:
    """Wait for the job's container within the job's deadline: its exit status and standard output, or ``deadline``."""
    waited = engine.wait(guard.docker_call(request, "wait", "--", identifier), seconds)
    if waited is None:
        return OneOffResult("deadline")
    status = EXIT_STATUS.fullmatch(waited)
    if status is None or int(status.group(1)) > 255:
        raise GroupError("the wait for the job gave no exit status")
    read, output, _ = engine.run(guard.docker_call(request, "logs", "--", identifier), None, LOGS_SECONDS)
    if read != 0 or len(output.encode()) > MAX_OUTPUT_BYTES:
        raise GroupError("the job's output could not be read or is too large")
    return OneOffResult("done", int(status.group(1)), output)


def removed(run: guard.Runner, request: guard.Request, identifier: str) -> bool:
    """Stop and remove the job's container by its ID, and whether a read then shows it gone. The read judges a stop or removal that fails."""
    stop = (("stop", "--time", str(STOP_SECONDS)), STOP_SECONDS + READ_SECONDS)
    for words, seconds in (stop, (("rm", "--force", "--volumes"), READ_SECONDS)):
        with contextlib.suppress(OSError, RuntimeError, ValueError):
            run(guard.docker_call(request, *words, "--", identifier), None, seconds)
    listing = guard.docker_call(request, "ps", "--all", "--no-trunc", "--quiet", "--filter", f"id={identifier}")
    try:
        return run(listing, None, READ_SECONDS) == (0, "", "")
    except OSError, RuntimeError, ValueError:
        return False


def run_one_off(
    settings: Settings, limits: Limits, job: str, arguments: Sequence[str], seconds: float, lock: Path, engine: OneOffEngine, log: Log
) -> OneOffResult:
    """Run one job in the one Spark slot through the guard (the steps of the module's text) and remove its container in every ending."""
    group = Group(profile_of_job(job), (service_of(job),), ())
    request = replace(start_request(settings, limits, group, START_DEADLINE_SECONDS), step="job")
    docker = slot_reader(engine.run, request)
    if spark_holders(engine.running(settings, limits)) or slot_container(docker) is not None:
        return OneOffResult("slot_busy")
    created: list[str] = []
    written: list[Path] = []

    def claim(identifiers: Sequence[str]) -> None:
        created.extend(identifiers)
        (identifier,) = identifiers
        status, _, _ = engine.run(guard.docker_call(request, "rename", "--", identifier, SLOT_NAME), None, READ_SECONDS)
        if status != 0:
            require_free(docker)
            raise GroupError("the job's container could not take the Spark slot")
        path = input_folder(engine.run, request, identifier) / INPUT_NAME
        written.append(path)
        # The slot is this job's, so a file that is there is left from a run that was killed.
        path.unlink(missing_ok=True)
        write_new_file(path, json.dumps({"job": job, "arguments": list(arguments)}), mode=0o444)

    result = OneOffResult("failed")
    try:
        with guard_lock(lock):
            guard.start(engine.run, request, before_start=claim)
        result = finished(engine, request, created[0], seconds)
    except guard.Refusal as refusal:
        result = OneOffResult(f"guard_{refusal.code}")
    except SlotBusy:
        result = OneOffResult("slot_busy")
    except (ClosedInputError, OSError, RuntimeError, ValueError) as error:
        log(f"a job failed: {type(error).__name__}")
    finally:
        with guard.signals_held():
            gone = [removed(engine.run, request, identifier) for identifier in created]
            for path in written:
                path.unlink(missing_ok=True)
            if not all(gone):
                log(UNPROVEN_TEXT)
                if result.code != "done":
                    result = OneOffResult("not_removed")
    return result


@dataclass(frozen=True)
class Steps:
    """The steps that run on the host: the guarded start of a group, the stop of its alive services that are not kept, and a one-off job's run."""

    start: Callable[[Settings, Limits, Group], None]
    stop: Callable[[Settings, Limits, Group, Collection[str]], None]
    one_off: Callable[[Settings, Limits, str, tuple[str, ...], float], OneOffResult]


def host_steps(log: Log, lock: Path, engine: OneOffEngine | None = None) -> Steps:
    def start(settings: Settings, limits: Limits, group: Group) -> None:
        with guard_lock(lock):
            guarded_start(settings, limits, group, START_DEADLINE_SECONDS)

    def stop(settings: Settings, limits: Limits, group: Group, keep: Collection[str]) -> None:
        stop_compose(settings, limits, group, keep, log)

    def one_off(settings: Settings, limits: Limits, job: str, arguments: tuple[str, ...], seconds: float) -> OneOffResult:
        return run_one_off(settings, limits, job, arguments, seconds, lock, engine or OneOffEngine(), log)

    return Steps(start=start, stop=stop, one_off=one_off)


def handle(settings: Settings, data: bytes, steps: Steps, log: Log) -> str:
    """The result code of one request."""
    parsed = parse_request(data)
    if parsed is None:
        return "request"
    action, name, services = parsed
    limits = load_limits(settings.limits_file)
    try:
        group = find_group(limits, name)
    except GroupError:
        return "unknown_group"
    if not set(services) <= set(group.compose):
        return "request"
    if action == "up" and group.name in SPARK_GROUPS:
        return "spark_group"
    if action == "down" and group.name in ALWAYS_ON_GROUPS:
        return "always_on"
    try:
        if action == "down":
            steps.stop(settings, limits, group, services)
            return "done"
        named = replace(group, compose=tuple(name for name in group.compose if name in services))
        if bucket_gated_group(licensed_group(settings, named, log), log) != named:
            return "failed"
        steps.start(settings, limits, named)
    except guard.Refusal as refusal:
        return f"guard_{refusal.code}"
    except GroupError as error:
        if action == "up":
            return "failed"
        return "stop_not_confirmed" if Refusal.GROUP_SERVICE_NOT_STOPPED in error.refusal_codes else "stop"
    return "done"


def handle_job(settings: Settings, data: bytes, input_data: bytes | None, steps: Steps) -> OneOffResult:
    """How the job of one job request and its input ended."""
    job = parse_job_request(data)
    parsed = None if input_data is None else parse_input(input_data)
    if job is None or parsed is None:
        return OneOffResult("request")
    try:
        service_of(job)
    except JobWorkloadError:
        return OneOffResult("unknown_job")
    return steps.one_off(settings, load_limits(settings.limits_file), job, *parsed)


@contextlib.contextmanager
def held_folder(root: Path, name: str) -> Iterator[int]:
    """An open descriptor of the folder ``name`` of ``root``; neither may be a link (``OSError``). Entries are read and removed relative to it, so a link
    that takes the folder's place during a run leads nowhere else."""
    outer = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        inner = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=outer)
    finally:
        os.close(outer)
    try:
        yield inner
    finally:
        os.close(inner)


def take(name: str, folder: int, limit: int = MAX_REQUEST_BYTES) -> bytes | None:
    """The bytes of a whole request or input file of the open folder, removed before it runs; None for an entry of another kind, which is removed too.
    Raise ``FileNotFoundError`` when this call did not remove it, because it was gone."""
    try:
        data = read_small(name, limit, dir_fd=folder)
    except ValueError:
        data = None
    if stat.S_ISDIR(os.stat(name, dir_fd=folder, follow_symlinks=False).st_mode):
        shutil.rmtree(name, dir_fd=folder)
    else:
        os.unlink(name, dir_fd=folder)
    return data


def modified_times(folder: int) -> dict[str, tuple[float, int]]:
    """The time of writing and the mode of each entry of the open folder, no link followed."""
    found: dict[str, tuple[float, int]] = {}
    for name in os.listdir(folder):
        with contextlib.suppress(FileNotFoundError):
            status = os.stat(name, dir_fd=folder, follow_symlinks=False)
            found[name] = (status.st_mtime, status.st_mode)
    return found


def taken(folder: int, label: str, log: Log) -> Iterator[tuple[str, bytes | None, float]]:
    """Take each request of the open folder in turn, oldest first: its identifier, its bytes (None for an entry of another kind) and its time of writing.
    A part that is still being written stays; an entry of another name is removed and not returned; one that was gone before its removal is not
    returned."""
    for modified, name in sorted((entry[0], name) for name, entry in modified_times(folder).items()):
        if PART_FILE.fullmatch(name) and time.time() - modified <= PART_SECONDS:
            continue
        try:
            data = take(name, folder)
        except FileNotFoundError:
            continue
        matched = REQUEST_FILE.fullmatch(name)
        if matched is None:
            log(f"an entry of another name was removed from the {label} folder")
            continue
        yield matched.group(1), data, modified


def write_result(results: Path, identifier: str, document: dict[str, str | int], log: Log) -> bool:
    """Write the result file, whole or not at all, and whether it is written."""
    try:
        write_new_file(results / f"{identifier}.json", json.dumps(document), mode=0o640)
    except ClosedInputError:
        log(f"request {identifier}: its result could not be written")
        return False
    return True


def write_job_result(results: Path, identifier: str, result: OneOffResult, log: Log) -> str:
    """Write a finished job's output and then its result, any other ending its code alone, and return the code: ``done`` only when both are written."""
    document: dict[str, str | int] = {"code": result.code}
    output: Path | None = None
    if result.code == "done" and result.exit_status is not None:
        try:
            write_new_file(results / f"{identifier}.out", result.output, mode=0o640)
            output = results / f"{identifier}.out"
            document["exit"] = result.exit_status
        except ClosedInputError:
            document = {"code": "failed"}
    if not write_result(results, identifier, document, log):
        if output is not None:
            output.unlink(missing_ok=True)
        document = {"code": "failed"}
    log(f"request {identifier}: {document['code']}")
    return str(document["code"])


def remove_old(folder: int, names: Callable[[str], bool], age_seconds: float, now: float) -> None:
    for name, (modified, mode) in modified_times(folder).items():
        if names(name) and stat.S_ISREG(mode) and now - modified > age_seconds:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(name, dir_fd=folder)


def remove_old_results(results: Path) -> None:
    """Remove each result older than ``RESULT_KEEP_SECONDS`` together with its output, by the result's age, and an old output or part with no result."""
    forms = (REQUEST_FILE, OUTPUT_FILE, PART_FILE)
    with held_folder(results.parent, results.name) as folder:
        found = {name: modified for name, (modified, mode) in modified_times(folder).items() if stat.S_ISREG(mode)}
        now = time.time()
        # Sorted, so that a result goes before its output.
        for name, modified in sorted(found.items()):
            output = OUTPUT_FILE.fullmatch(name)
            written = found.get(f"{output.group(1)}.json", modified) if output else modified
            if any(form.fullmatch(name) for form in forms) and now - written > RESULT_KEEP_SECONDS:
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(name, dir_fd=folder)


def run_once(requests: Path, results: Path, settings: Settings, steps: Steps, log: Log = no_log) -> list[str]:
    """Run every group request of the ready folder, oldest first, and return the codes."""
    codes: list[str] = []
    with held_folder(requests, READY_FOLDER) as ready:
        for identifier, data, modified in taken(ready, READY_FOLDER, log):
            if data is None:
                code = "request"
            elif time.time() - modified > STALE_SECONDS:
                code = "stale"
            else:
                try:
                    code = handle(settings, data, steps, log)
                except (GroupError, LimitsError, OSError, RuntimeError, ValueError) as error:
                    log(f"a request failed: {type(error).__name__}")
                    code = "failed"
            if not write_result(results, identifier, {"code": code}, log):
                code = "failed"
            log(f"request {identifier}: {code}")
            codes.append(code)
    remove_old_results(results)
    return codes


def run_jobs_once(requests: Path, results: Path, settings: Settings, steps: Steps, log: Log = no_log) -> list[str]:
    """Run every job request of the jobs folder, oldest first, and return the codes. A result is written also when the run is ended during a job."""
    codes: list[str] = []
    with held_folder(requests, JOBS_FOLDER) as jobs, held_folder(requests, INPUTS_FOLDER) as inputs:
        for identifier, data, modified in taken(jobs, JOBS_FOLDER, log):
            try:
                input_data = take(f"{identifier}.json", inputs, MAX_INPUT_BYTES)
            except FileNotFoundError:
                input_data = None
            result = OneOffResult("failed")
            try:
                if data is None:
                    result = OneOffResult("request")
                elif time.time() - modified > STALE_SECONDS:
                    result = OneOffResult("stale")
                else:
                    result = handle_job(settings, data, input_data, steps)
            except (GroupError, LimitsError, OSError, RuntimeError, ValueError) as error:
                log(f"a request failed: {type(error).__name__}")
            finally:
                code = write_job_result(results, identifier, result, log)
            codes.append(code)
        waiting = set(os.listdir(jobs))
        remove_old(inputs, lambda name: REQUEST_FILE.fullmatch(name) is not None and name not in waiting, STALE_SECONDS, time.time())
        remove_old(inputs, lambda name: PART_FILE.fullmatch(name) is not None, PART_SECONDS, time.time())
    remove_old_results(results)
    return codes


def terminated(number: int, _frame: FrameType | None) -> None:
    """End the run through its cleanup at the first termination signal; a further one does not cut the cleanup short."""
    signal.signal(number, signal.SIG_IGN)
    sys.exit(1)


def say(message: str) -> None:
    sys.stdout.write(f"host_starter: {message}\n")


def parser() -> argparse.ArgumentParser:
    command = QuietParser(prog="python -m scripts.stack.host_starter", description=__doc__.split("\n\n")[0] if __doc__ else None)
    command.add_argument("--requests", type=Path, required=True, help="the request folder, whose subfolder ready holds the requests")
    command.add_argument("--results", type=Path, required=True, help="the result folder")
    command.add_argument("--one-offs", action="store_true", help="run the one-off job requests of the subfolder jobs instead of the group requests")
    return command


@operator_command
def main(argv: Sequence[str] | None = None) -> int:
    arguments = parser().parse_args(argv)
    try:
        settings = settings_from_environment()
        if settings.starter is not None:
            raise FixedGroupError("the host starter never sends requests to itself: unset the request folder settings")
        steps = host_steps(say, arguments.requests.parent / GUARD_LOCK_NAME)
        with live():
            if arguments.one_offs:
                signal.signal(signal.SIGTERM, terminated)
                run_jobs_once(arguments.requests, arguments.results, settings, steps, say)
            else:
                run_once(arguments.requests, arguments.results, settings, steps, say)
    except GroupError as error:
        return show_error(error)
    except OSError:
        return show("host_starter_folder_unreadable")
    return 0


if __name__ == "__main__":
    sys.exit(main())
