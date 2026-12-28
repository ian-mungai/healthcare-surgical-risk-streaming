"""The start requests between the code location and the host starter.

Owner decision of Dec 5 2026 13:44 PST: guarded starts run on the host, not inside Dagster. The code location never starts or stops a Compose service
itself: it asks the host starter (``scripts/stack/host_starter.py``, which the systemd path unit ``host-starter.path`` runs) through two folders on the
host, each bound into the code location by a named volume.

- The request folder (``START_REQUESTS_ACCESS_DIR`` on the host, ``STACK_START_REQUESTS`` in the code location) is the code location's only write access
  to the host. A request is ``ready/<id>.json``, written by ``write_new_file`` (``scripts/ingestion/output_file.py``): whole under a hidden name
  (``.<random>.part``) and then linked to its own name, so the starter only ever reads whole requests. The starter leaves a hidden part younger than
  ``PART_SECONDS`` alone and removes an older one.
- The result folder (``START_RESULTS_ACCESS_DIR``, ``STACK_START_RESULTS``) is read-only for the code location. The starter writes ``<id>.json`` there.

``id`` is 32 lowercase hexadecimal digits. A start is ``{"action": "up", "group": <group>, "only": [<service>, ...]}``: a group of the limits file and the
services of it to start, at least one. A stop is ``{"action": "down", "group": <group>, "keep": [<service>, ...]}``: a group and the services of it to leave
running. A request names no image, mount, path or argument. A result is ``{"code": <code>}``, with one code of ``RESULT_CODES``: ``done`` for a request
whose services were started or stopped, ``stop_not_confirmed`` for a stop that was sent and whose read-back showed a service that still runs, else why not
all was done. A file that names a key twice is no request and no result. The caller waits for the result until its deadline. At the deadline it gets a
fixed refusal, whatever the starter writes later. When the starter has not taken the request yet, the caller takes it back. Otherwise the request's
outcome is unknown. Every message is fixed text. Standard library only.

One-off Spark jobs (owner decision of Dec 8 2026, Q9) use the same two folders, with their own request folders so that a long job never delays a group:

- ``jobs/<id>.json`` is ``{"action": "run", "one_off": <job>}``: one job name, and no image, service, mount or path.
- ``inputs/<id>.json`` is ``{"arguments": [<text>, ...], "deadline_seconds": <number>}``: the job's own arguments and how long it has to end, above 0 and up
  to ``MAX_JOB_SECONDS``. The caller writes it before the request, so a request that the starter sees has its whole input.
- The result is ``{"code": "done", "exit": <the job's exit status>}`` with the job's standard output in ``<id>.out``, written before the result; any other
  code of ``RESULT_CODES`` has neither. The caller waits for the job's deadline and ``JOB_MARGIN_SECONDS``.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import stat
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from scripts.ingestion.closed import ClosedInputError, strict_json
from scripts.ingestion.output_file import write_new_file
from scripts.stack.guard.compose_guard import MESSAGES as GUARD_MESSAGES

REQUESTS_VARIABLE = "STACK_START_REQUESTS"
RESULTS_VARIABLE = "STACK_START_RESULTS"
READY_FOLDER = "ready"
JOBS_FOLDER = "jobs"
INPUTS_FOLDER = "inputs"
REQUEST_FILE = re.compile(r"([0-9a-f]{32})\.json")
OUTPUT_FILE = re.compile(r"([0-9a-f]{32})\.out")
# The hidden name of a file that ``write_new_file`` is still writing.
PART_FILE = re.compile(r"\.[0-9a-f]{8}\.part")
PART_SECONDS = 60.0
# The two actions of a request, each with the key that names its services: those that a start starts and those that a stop leaves running.
SERVICES_KEYS = {"up": "only", "down": "keep"}
NAME = re.compile(r"[a-z][a-z0-9_]{0,62}")
JOB_ACTION = "run"
JOB_KEYS = frozenset({"action", "one_off"})
INPUT_KEYS = frozenset({"arguments", "deadline_seconds"})
MAX_NAMES = 64
MAX_REQUEST_BYTES = 4096
MAX_RESULT_BYTES = 256
MAX_ARGUMENTS = 256
# Above what a command line can pass to a one-off (Linux holds one argument to 128 KiB), with room for its escapes.
MAX_INPUT_BYTES = 262144
MAX_OUTPUT_BYTES = 16 * 1024 * 1024
# The longest deadline that a Spark job's own settings take (spark/settings.py, MAX_DEADLINE_SECONDS).
MAX_JOB_SECONDS = 86400
POLL_SECONDS = 1.0
# A request older than this is refused as stale (code ``stale``). Every group caller's deadline is shorter, so its caller has given up. A job's caller
# waits longer, and its request that waited this long behind another job is refused too.
STALE_SECONDS = 900.0
# What a job's caller waits beyond the job's deadline: the wait until the request is stale, the guarded create and the removal.
JOB_MARGIN_SECONDS = 1800.0
RESULT_CODES = (
    "done",
    "request",
    "unknown_group",
    "spark_group",
    "always_on",
    "stale",
    "stop",
    "stop_not_confirmed",
    "failed",
    "unknown_job",
    "slot_busy",
    "deadline",
    "not_removed",
    *(f"guard_{code}" for code in GUARD_MESSAGES),
)
MESSAGES = {
    "request": "the start request is not an action, a group and services of that group to start or to keep, so it was not sent to the host starter",
    "job_request": "the job request is not a job name, its arguments and a deadline within bounds, so it was not sent to the host starter",
    "write": "the start request could not be written to the request folder, so the host starter was not asked",
    "result": "the host starter's result is not a whole result of the closed list, so the outcome of the request is unknown",
    "not_taken": "the host starter did not take the request before the deadline; the request was taken back and nothing ran",
    "unknown": "the host starter took the request and gave no result before the deadline; its outcome is unknown",
}


# What a result code but ``done``, a refusal of the guard and ``stop_not_confirmed`` (each has the row of its own cause) says to the caller.
REFUSED_CODES = tuple(code for code in RESULT_CODES if code not in ("done", "stop_not_confirmed") and not code.startswith("guard_"))
NOT_BOTH = f"set both {REQUESTS_VARIABLE} and {RESULTS_VARIABLE}, or neither"


def refused_text(code: str) -> str:
    """The fixed text of a result code of ``REFUSED_CODES``, a row of the closed result table (scripts/results.py)."""
    return f"the host starter did not do what was asked and gave the result {code}: read the host-starter unit's log on the host"


REFUSALS = (*MESSAGES.values(), *map(refused_text, REFUSED_CODES), NOT_BOTH)


class StarterError(RuntimeError):
    """The host starter was not asked or gave no usable result. The message is one of ``MESSAGES``."""


@dataclass(frozen=True)
class OneOffResult:
    """How a one-off job ended: the starter's code and, for ``done`` alone, the job's exit status and standard output."""

    code: str
    exit_status: int | None = None
    output: str = ""


def plain_names(value: Any) -> bool:
    return (
        isinstance(value, list)
        and len(value) <= MAX_NAMES
        and len(set(map(str, value))) == len(value)
        and all(isinstance(name, str) and NAME.fullmatch(name) for name in value)
    )


def checked(action: Any, group: Any, services: Any) -> tuple[str, str, tuple[str, ...]] | None:
    """The request's three parts, or None when they are not an action, a group name and plain service names, for a start at least one."""
    if action not in tuple(SERVICES_KEYS) or not isinstance(group, str) or not NAME.fullmatch(group) or not plain_names(services):
        return None
    if action == "up" and not services:
        return None
    return str(action), group, tuple(services)


def parsed_object(data: bytes, limit: int, keys: frozenset[str]) -> dict[str, Any] | None:
    """The JSON object of at most ``limit`` bytes with exactly ``keys``, each once, or None."""
    if len(data) > limit:
        return None
    try:
        document = strict_json(data.decode("utf-8"))
    except UnicodeDecodeError, ValueError:
        return None
    return document if isinstance(document, dict) and set(document) == keys else None


def parse_request(data: bytes) -> tuple[str, str, tuple[str, ...]] | None:
    """The action, the group and the services to start or to keep of a request file's bytes, or None for anything of another form."""
    for action, key in SERVICES_KEYS.items():
        document = parsed_object(data, MAX_REQUEST_BYTES, frozenset({"action", "group", key}))
        if document is not None and document["action"] == action:
            return checked(action, document["group"], document[key])
    return None


def parse_job_request(data: bytes) -> str | None:
    """The job of a job request file's bytes, or None for anything of another form."""
    document = parsed_object(data, MAX_REQUEST_BYTES, JOB_KEYS)
    if document is None or document["action"] != JOB_ACTION:
        return None
    name = document["one_off"]
    return name if isinstance(name, str) and NAME.fullmatch(name) else None


def parse_input(data: bytes) -> tuple[tuple[str, ...], float] | None:
    """The arguments and the deadline of an input file's bytes, or None for anything of another form or outside the bounds."""
    document = parsed_object(data, MAX_INPUT_BYTES, INPUT_KEYS)
    if document is None:
        return None
    arguments, seconds = document["arguments"], document["deadline_seconds"]
    if not isinstance(arguments, list) or len(arguments) > MAX_ARGUMENTS or not all(isinstance(item, str) and "\x00" not in item for item in arguments):
        return None
    # The bounds alone refuse NaN, the infinities and an integer of any size; no conversion of the value comes before them.
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not 0 < seconds <= MAX_JOB_SECONDS:
        return None
    return tuple(arguments), float(seconds)


def read_small(path: Path | str, limit: int, *, dir_fd: int | None = None) -> bytes | None:
    """The bytes of a regular file that is no link and holds at most ``limit`` bytes; None when there is no file. Anything else raises ``ValueError``.
    With ``dir_fd``, ``path`` is a name in that open folder."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    except FileNotFoundError:
        return None
    except OSError:
        raise ValueError("not_a_regular_file") from None
    if not stat.S_ISREG(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        raise ValueError("not_a_regular_file")
    with os.fdopen(descriptor, "rb") as handle:
        data = handle.read(limit + 1)
    if len(data) > limit:
        raise ValueError("too_large")
    return data


def result_document(path: Path) -> dict[str, Any] | None:
    """The object of a result file, whose ``code`` is one of ``RESULT_CODES``, or None while there is none. Anything else, a key that is there twice too,
    raises ``StarterError``."""
    try:
        data = read_small(path, MAX_RESULT_BYTES)
        if data is None:
            return None
        document = strict_json(data.decode("utf-8"))
    except UnicodeDecodeError, ValueError:
        raise StarterError(MESSAGES["result"]) from None
    if not isinstance(document, dict) or document.get("code") not in RESULT_CODES:
        raise StarterError(MESSAGES["result"])
    return document


def result_code(path: Path) -> str | None:
    """The code of a group's result file, or None while there is none. A result of another form raises ``StarterError``."""
    document = result_document(path)
    if document is None:
        return None
    if set(document) != {"code"}:
        raise StarterError(MESSAGES["result"])
    return str(document["code"])


def one_off_result(results: Path, identifier: str) -> OneOffResult | None:
    """The result of a job, with its output when it is done, or None while there is no result. A result or output of another form raises
    ``StarterError``."""
    document = result_document(results / f"{identifier}.json")
    if document is None:
        return None
    code = str(document["code"])
    if code != "done":
        if set(document) != {"code"}:
            raise StarterError(MESSAGES["result"])
        return OneOffResult(code)
    status = document.get("exit")
    if set(document) != {"code", "exit"} or type(status) is not int or not 0 <= status <= 255:
        raise StarterError(MESSAGES["result"])
    try:
        data = read_small(results / f"{identifier}.out", MAX_OUTPUT_BYTES)
        if data is None:
            raise StarterError(MESSAGES["result"])
        return OneOffResult(code, status, data.decode("utf-8"))
    except UnicodeDecodeError, ValueError:
        raise StarterError(MESSAGES["result"]) from None


@dataclass(frozen=True)
class StarterClient:
    """The code location's side: write one request and wait for its result within a deadline."""

    requests: Path
    results: Path
    clock: Callable[[], float] = field(default=time.monotonic, compare=False)
    pause: Callable[[float], None] = field(default=time.sleep, compare=False)

    def send(self, folder: str, identifier: str, document: dict[str, Any]) -> None:
        try:
            write_new_file(self.requests / folder / f"{identifier}.json", json.dumps(document))
        except ClosedInputError:
            raise StarterError(MESSAGES["write"]) from None

    def wait[Result](self, request: Path, read: Callable[[], Result | None], deadline_seconds: float, started: float) -> Result:
        """Read the result until the deadline: no read starts at or after it, and a result whose read ends then is not returned. At the deadline a request
        that the starter did not take is taken back; one that it took is unknown."""

        def left() -> float:
            return deadline_seconds - (self.clock() - started)

        while left() > 0:
            found = read()
            remaining = left()
            if remaining <= 0:
                break
            if found is not None:
                return found
            self.pause(min(POLL_SECONDS, remaining))
        try:
            request.unlink()
        except FileNotFoundError:
            raise StarterError(MESSAGES["unknown"]) from None
        raise StarterError(MESSAGES["not_taken"])

    def ask(self, action: str, group: str, services: Sequence[str], deadline_seconds: float) -> str:
        """Send the request, with the services to start or to keep, and return the starter's code. Raise ``StarterError`` when it is of another form,
        cannot be written, or has no result by the deadline."""
        parts = checked(action, group, list(services))
        if parts is None:
            raise StarterError(MESSAGES["request"])
        started = self.clock()
        identifier = secrets.token_hex(16)
        self.send(READY_FOLDER, identifier, {"action": parts[0], "group": parts[1], SERVICES_KEYS[parts[0]]: list(parts[2])})
        request = self.requests / READY_FOLDER / f"{identifier}.json"
        return self.wait(request, lambda: result_code(self.results / f"{identifier}.json"), deadline_seconds, started)

    def run(self, job: str, arguments: Sequence[str], deadline_seconds: float) -> OneOffResult:
        """Send the one-off job and return how it ended. ``deadline_seconds`` is the job's own: the wait also covers its start and removal. Raise
        ``StarterError`` as ``ask`` does."""
        document = {"arguments": list(arguments), "deadline_seconds": deadline_seconds}
        request = {"action": JOB_ACTION, "one_off": job}
        if parse_job_request(json.dumps(request).encode()) is None or parse_input(json.dumps(document).encode()) is None:
            raise StarterError(MESSAGES["job_request"])
        started = self.clock()
        identifier = secrets.token_hex(16)
        self.send(INPUTS_FOLDER, identifier, document)
        input_file = self.requests / INPUTS_FOLDER / f"{identifier}.json"
        try:
            self.send(JOBS_FOLDER, identifier, request)
        except StarterError:
            input_file.unlink(missing_ok=True)
            raise
        request_file = self.requests / JOBS_FOLDER / f"{identifier}.json"
        try:
            return self.wait(request_file, lambda: one_off_result(self.results, identifier), deadline_seconds + JOB_MARGIN_SECONDS, started)
        except StarterError as error:
            if str(error) == MESSAGES["not_taken"]:
                input_file.unlink(missing_ok=True)
            raise


def client_from_environment(environment: dict[str, str] | os._Environ[str]) -> StarterClient | None:
    """The client of the two folders that the code location's environment names, or None when it names neither. One alone raises ``ValueError``."""
    requests, results = environment.get(REQUESTS_VARIABLE), environment.get(RESULTS_VARIABLE)
    if not requests and not results:
        return None
    if not requests or not results:
        raise ValueError(NOT_BOTH)
    return StarterClient(Path(requests), Path(results))
