"""The sync of the raw copy, driven from the code location container on the host: start it only on the fixed sample, watch it, cancel it, read its record.

The raw connection (``scripts.ingestion.connection``) is made by the host's connection step with the selection that the host's environment names: the fixed
sample on a dev host and the full release on a prod host. Nothing else starts its sync. This module is that start, for the live batch of the ingestion phase.
It runs where Airbyte's client credentials are, which is the code location container, and it prints closed facts only (a job number, a status, two counts and
a duration): no glob, no ID of Airbyte, no credential and no text of an exception.

``start`` refuses first while Airbyte holds a connection, a source or the destination of the earlier release's record load (``legacy_record_objects``): the
deploy changes none of them; it stops while one is left, and the owner removes it by hand (README.md). It then refuses, before any job call, a connection whose
source selects any other set of files than the fixed sample's (so a dev host that still holds the full release's selection copies nothing), a connection whose
destination is not the project's bucket under the landing prefix at AIStor's route of this host (``destination_differs``: an AWS destination has no endpoint), a
connection whose source does not read through the publisher proxy of this host (``source_differs``: the default source signs with no key and cannot read the
publisher's bucket), a connection that is not active (``connection_inactive``), a host whose AIStor is not ready for writes now (``storage_not_serving``: the
AIStor step's authoritative record, ``AIRBYTE_AISTOR_STATE_FILE``, must say ``started``, and MinIO's write-quorum probe through that route must give a complete
200; the deploy changes no connection that is there, so a recorded licence skip leaves an earlier connection active and this check refuses it) and a connection
that has an active job in any of its reads (so no second copy runs beside the first). Both endpoints are the ones that the deploy wrote from the saved bridge
record (``AIRBYTE_AISTOR_ENDPOINT_FILE`` and ``AIRBYTE_PUBLISHER_ENDPOINT_FILE``), so a route port other than the default is the one required. ``status`` makes
the same checks and the same readiness read, and calls the destination correct only when all of them pass; it prints the same four fields as before. ``start``
reads the connection's sync jobs, and keeps the attempt (the connection, the time, their IDs, the run that sends it and the SHA-256 hash of the launching
command's secret) in the start record, in the state folder, before it sends the start. A listing that cannot be read, or that is not consistent (a job listed
twice), is ``jobs_unreadable`` and sends nothing.

Clean slate (owner, Dec 4 2026: "A"). The runner is one command: it makes a secret of 64 hexadecimal digits in its memory and gives it to each command of the
raw copy of its run on standard input only, never as an argument. ``wait``, ``cancel`` and ``record`` act only on a job that the start record names for the
run's token and that secret's hash (``JobLedger.jobs_of``); a missing or malformed secret, another secret, or a job that the start record does not name for
both is refused with ``not_this_command`` before anything is sent, so a later command, a later run or a command run by hand never acts on a job of an earlier
command. The start record is a start proof only: it does no recovery, and nothing reads it to resolve, cancel or credit a job of an earlier command.

A job counts as made by an attempt only when the start's own reply names it and the raw connection, its ID was not in the one listing before the start and is
newer than every listed one, the listing after the start holds every job of the listing before and exactly one new job, the reply's, Airbyte says that it
belongs to the raw connection and that it was made in a later second than the attempt's own, and the start record saved it beside its attempt with this
format's proof, which becomes visible only once it is durable (``JobLedger``). Any other start is ``start_unconfirmed`` or ``state_unwritable`` and nothing acts
on its job. A row of an earlier start record format carries no proof and no secret: it is kept when the file is written again and it is never acted on. Every
reply of Airbyte is strict JSON (``strict_json``): a field named twice is no answer. A read of Airbyte, its pages and its ownership reads included, is a part
of its operation's one deadline that keeps the operation's absolute end (``Deadline.within``). ``wait`` ends at its deadline: a job that is still running
then is cancelled and the cancellation is confirmed, a job whose success is read after the deadline is a ``deadline`` and not a success, and a job that cannot
be confirmed stopped is named ``job_still_active``. ``record --job N --run R`` prints the closed facts of the job.

A command acts only while every reply that it received was whole and accepted (``JobEvidence``). A request that was sent and whose whole reply the gate did not
accept (no reply at all, a reply that is not whole or late, a whole refusal, a reply that names a job other than the ones that it was about) ends the
command's clean state: it sends nothing more (no cancel, no retry, no lookup), credits nothing and refuses with ``run_in_doubt``. No ID is read from such a
reply, and nothing of it is written: the runner names the token and the jobs that it knows from accepted replies in its one fixed notice, and the operator
checks them by hand. A ``wait`` whose sync ended without success prints no report: it shows one line of fixed advice (lead rule E7).

From the host's compose folder (``/opt/platform/compose``), with the deploy's env files (README, Retire an unfinished Airbyte record load):

    env -u IMAGE_DAGSTER -u IMAGE_REPLAY -u IMAGE_SPARK -u COMPOSE_PROFILES docker compose --env-file limits.env --env-file host.env --env-file profiles.env \
      exec -T dagster_code_location python -m scripts.ingestion.raw_copy status --bucket B

``... raw_copy start --bucket B --run R``, ``... raw_copy wait --job N --run R --deadline-seconds S``, ``... raw_copy cancel --job N --run R``,
``... raw_copy record --job N --run R``, each with the run's secret and a newline as its whole standard input
"""

from __future__ import annotations

import argparse
import contextlib
import functools
import hashlib
import http.client
import json
import math
import os
import re
import secrets
import sys
import time
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, NamedTuple, Protocol, TypeVar
from urllib.parse import quote

from scripts.deadline import Deadline
from scripts.ingestion.airbyte_api import (
    JOB_STATUSES,
    SYNC,
    TERMINAL_STATUSES,
    UNSURE_JOB,
    AirbyteError,
    CheckedResponse,
    HttpAirbyteApi,
    NoReply,
    NotWholeAnswer,
    ReplyRefused,
    check_api_origin,
    fields,
    job_entry,
    named,
    text,
)
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.connection import CONNECTION_NAME, ENDPOINT_FORM, fixed_sample_selection
from scripts.ingestion.landing import LANDING_PREFIX
from scripts.ingestion.notice import FixedTextError
from scripts.ingestion.output_file import replace_owned_file
from scripts.ingestion.record_run import SettingsError, setting
from scripts.operator_output import operator_command, show_error
from scripts.operator_output import show as show_row
from scripts.stack import wire

SUCCEEDED = "succeeded"
DEFAULT_DEADLINE_SECONDS = 3600.0
DEFAULT_POLL_SECONDS = 10.0
DEFAULT_CONFIRM_SECONDS = 120.0
STATUS_READ_SECONDS = 30.0
START_SECONDS = 2 * DEFAULT_CONFIRM_SECONDS
RECORD_COUNTS = ("rowsSynced", "bytesSynced")
# An ISO 8601 duration of days and times as Airbyte writes it: at least one part, and after "T" at least one time part, each part at most once and in order.
JOB_DURATION = re.compile(r"P(?=[0-9]|T[0-9])(?:[0-9]{1,9}D)?(?:T(?=[0-9])(?:[0-9]{1,9}H)?(?:[0-9]{1,9}M)?(?:[0-9]{1,9}(?:\.[0-9]{1,9})?S)?)?")
LEGACY_RECORD_CONNECTIONS = ("vitaldb_clinical_data_records", "vitaldb_lab_data_records", "vitaldb_track_list_records")
LEGACY_RECORD_SOURCES = ("vitaldb_clinical_data_source", "vitaldb_lab_data_source", "vitaldb_track_list_source")
LEGACY_RECORD_DESTINATION = "vitaldb_records_destination"
LEDGER_FORMAT = "raw_copy_jobs_5"
FOURTH_LEDGER_FORMAT = "raw_copy_jobs_4"
THIRD_LEDGER_FORMAT = "raw_copy_jobs_3"
SECOND_LEDGER_FORMAT = "raw_copy_jobs_2"
FIRST_LEDGER_FORMAT = "raw_copy_jobs_1"
PROOF = re.compile(r"[0-9a-f]{64}")
LEDGER_FILE = "owned_jobs.json"
PENDING_FILE = "owned_jobs.pending"
PENDING_TOKEN = re.compile(r"[0-9a-f]{16}\n")
LEDGER_FOLDER_DEFAULT = "/opt/dagster/data/raw_copy"
LEDGER_FOLDER_VARIABLE = "RAW_COPY_STATE_DIR"
LEDGER_KEEPS = 20
# The secret of the launching command on standard input: 64 lowercase hexadecimal digits and a newline, nothing else.
SECRET_LINE = re.compile(r"[0-9a-f]{64}\n")
SECRET_HASH = re.compile(r"[0-9a-f]{64}")
# MinIO's documented probe of write readiness: 200 only while the server has write quorum (https://min.io/docs/minio/linux/operations/monitoring/healthcheck-probe.html).
AISTOR_HEALTH_PATH = "/minio/health/cluster"
AISTOR_STARTED = "started\n"
# The most of the probe's answer body that is read.
HEALTH_BODY_BYTES = 4096


class Endpoints(NamedTuple):
    """The endpoints that the deploy saved for this host: AIStor's route (the destination's) and the publisher proxy (the source's)."""

    aistor: str
    publisher: str


class ListingNotWhole(AirbyteError):
    """A job listing that was refused (a row of another form, a page that failed): it is not whole and never empty. ``named`` holds every job ID that any of
    its rows named as a whole number, so that the doubt keeps each of them, and ``UNSURE_JOB`` when a whole page was refused for its form: it may have named
    any job."""

    def __init__(self, named: Sequence[int]) -> None:
        super().__init__("GET jobs gave a listing that is not whole")
        self.named = tuple(sorted(set(named)))


class SendRefused(AirbyteError):
    """The gate sent nothing: a reply of the command was not whole and accepted, or a send was asked for outside the gate's request."""


class NoTimeLeft(NoReply):
    """A read that was not sent because its operation had no time left (``read_part``): nothing was sent."""


class StrayReply(AirbyteError):
    """A whole reply that names a job other than the ones that its request was about, or than its own result names: it may have named any job."""


Result = TypeVar("Result")


@dataclass
class PendingReply:
    """One request of Airbyte inside the gate (``JobEvidence.request``): ``accepted`` is set only once its whole reply was accepted, or once it is known
    that nothing of it was sent. ``sent`` counts the sends that the gate let through (a renewal of the token and each page included)."""

    accepted: bool = False
    sent: int = 0


class Transport:
    """The one path to Airbyte's wire, made for one request of the gate (``JobEvidence.request``), or for one command that runs under no run token
    (``tokenless``), and dropped when it ends: once dropped it sends nothing, so a name for it, or for the client's send, that was kept elsewhere cannot send.
    ``before`` runs right before each send: it may refuse it, and it gives the send's budget."""

    def __init__(self, api: HttpRawCopyApi, before: Callable[[float], float]) -> None:
        self.api, self.before, self.live = api, before, True

    def __call__(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        if not self.live:
            raise SendRefused("a send of Airbyte was asked for after its request ended")
        budget = self.before(budget)
        self.api.wiring = True
        try:
            return self.api.wire(method, target, payload, headers, budget)
        finally:
            self.api.wiring = False


@contextlib.contextmanager
def transported(api: object, before: Callable[[float], float]) -> Iterator[Transport | None]:
    """Give the client a transport (``Transport``) for the body and drop it at its end; a client without one (a stand-in) gets none."""
    if not isinstance(api, HttpRawCopyApi):
        yield None
        return
    transport = Transport(api, before)
    outer, api.transport = api.transport, transport
    try:
        yield transport
    finally:
        transport.live = False
        api.transport = outer


@contextlib.contextmanager
def tokenless(api: object) -> Iterator[None]:
    """The transport of a command that runs under no run token (``status``): it only reads and acts on no job. As the gate's, it is made for the command and
    dropped at its end."""
    with transported(api, lambda budget: budget):
        yield


class JobEvidence:
    """The one gate of every reply of Airbyte that a command of the raw copy reads for the run ``run``, and of every action and credit that rests on one.

    Clean slate (owner, Dec 4 2026): a command acts only while every reply that it received was whole and accepted. Every request is sent inside
    ``request``, and the gate owns the client's send through a transport that it makes for each request and drops at its end (``Transport``): before every
    send, each page of a listing and a renewal of the token included, it checks that the command is still clean and reads the time left (``ready``). A
    request that was sent and whose whole reply the gate did not accept (no reply at all, a reply that is not whole, a late reply, a whole refusal, a reply
    that names a job other than the ones that the request was about or than its own result names (``StrayReply``), or an exception) ends the command's clean
    state for good: the gate sends nothing more, acts on no job and credits nothing, and the command refuses with ``run_in_doubt`` (``command``). No job ID
    of such a reply is kept. Nothing of this state is written to disk: a later command starts with no knowledge of it and acts only on a job that the start
    record names for its own secret (``JobLedger.jobs_of``), so it never recovers or credits what an earlier command left."""

    def __init__(self, ledger: JobLedger, run: str | None, secret: str | None = None) -> None:
        self.ledger, self.run, self.secret = ledger, run, secret
        self.named: set[int] = set()
        self.doubt: set[int] = set()
        self.before: set[int] = set()
        self.proven: set[int] = set()
        self.reading: list[int] | None = None
        self.own: set[int] | None = None
        # Set once a request of the command that was sent ended without an accepted whole reply: the gate sends nothing more.
        self.clean = True
        # The request that the gate is reading now, the only one whose sends it lets through (``ready``).
        self.sending: PendingReply | None = None
        # The client whose transport the gate makes for each request (``watch``), and the command's operation, whose time is read before each send.
        self.api: HttpRawCopyApi | None = None
        self.deadline: Deadline | None = None

    def watch(self, api: object) -> JobEvidence:
        """Make the gate the observer of the client's every reply, when the client has one, and the maker of the client's transport (``Transport``): the
        client sends only through the transport of the gate's current request, which no one else holds."""
        if hasattr(api, "observer"):
            api.observer = self.saw
        if isinstance(api, HttpRawCopyApi):
            self.api = api
        return self

    def ready(self, pending: PendingReply, budget: float) -> float:
        """Let one send of the request ``pending`` through and give its budget: only while it is the gate's current request, while the command is clean and
        when the command's operation still has time left, with no more than that time as the send's budget. ``NoTimeLeft`` when none is left: nothing is
        sent."""
        if self.sending is not pending:
            raise SendRefused("a send of Airbyte was asked for outside the gate's request")
        self.check_clean()
        if self.deadline is not None:
            left = self.deadline.budget()
            if left is None:
                raise NoTimeLeft("a send had no time left")
            budget = min(budget, left)
        pending.sent += 1
        return budget

    def check_clean(self) -> None:
        """Refuse a send once the command is not clean: a reply of it was not accepted, or a reply put every job of the run in doubt."""
        if not self.clean or UNSURE_JOB in self.doubt:
            self.clean = False
            raise SendRefused("a reply of this command was not whole and accepted")

    def saw(self, found: Collection[int], refused: bool = False) -> None:
        """Collect every job that a reply names while the gate reads it (``read`` judges them once the call ends); no job of a refused reply is kept. A
        reply that names a job outside any read may have named any job: the command is no longer clean."""
        if self.reading is not None:
            self.reading.extend(found)
        elif found:
            self.contradict(UNSURE_JOB)

    def contradict(self, *jobs: int) -> None:
        """Put jobs in doubt for good, for a contradiction that a caller found in a reply that the gate let through. A whole reply that contradicts what was
        asked may have named any job: the caller names ``UNSURE_JOB`` too, which ends the command's clean state."""
        self.named |= set(jobs)
        self.doubt |= set(jobs)
        if UNSURE_JOB in self.doubt:
            self.clean = False

    def read(
        self,
        call: Callable[[], Result],
        about: Sequence[int] | None,
        names: Callable[[Result], Sequence[int]] = lambda _: (),
        deadline: Deadline | None = None,
    ) -> Result:
        """One read of Airbyte through the gate's request. ``about`` are the jobs that it asks about (None for a listing or a start, whose own result names
        its jobs, read by ``names``). The reply is accepted only when the call returns, in time when ``deadline`` is given, and its replies name no job other
        than the ones asked about (or, with no ``about``, than the result's own): only then are its jobs kept (``named``). Any other end of a request that was
        sent ends the command's clean state (``request``) and raises: a refusal or an exception as it came, a stray reply as ``StrayReply`` and a late one as
        ``NoReply``. No job ID of such a reply is kept."""
        asked = set(about or ())
        with self.request() as pending:
            self.reading = []
            try:
                result = call()
            except NoTimeLeft, SendRefused:
                # No time was left before a send, or the gate refused it: a request that sent nothing ends nothing, and one that sent a page before does.
                pending.accepted = pending.sent == 0
                raise
            finally:
                seen, self.reading = set(self.reading or ()), None
            if deadline is not None and not deadline.answered():
                raise NoReply("a read came back after the deadline of its operation")
            own = set(names(result))
            if (seen | own) - asked if about is not None else seen - own:
                raise StrayReply("a reply named a job other than the ones that it was about")
            self.named |= seen | own
            pending.accepted = True
            return result

    @contextlib.contextmanager
    def request(self) -> Iterator[PendingReply]:
        """The one way to send a request of Airbyte. The clean state is checked first and again by every send of the client (``ready``), through a transport
        that is made for this request and dropped at its end (``Transport``). A request that was sent and whose whole reply the caller did not accept
        (``PendingReply.accepted``), an exception included, ends the command's clean state at once. Only a request that is known to have sent nothing (no time
        was left before its first send, or the gate refused its first send) leaves it."""
        self.check_clean()
        pending = PendingReply()
        outer, self.sending = self.sending, pending
        try:
            with transported(self.api, functools.partial(self.ready, pending)):
                yield pending
        finally:
            self.sending = outer
            if not pending.accepted:
                self.clean = False

    def owned(self) -> set[int]:
        """The jobs that the start record names for this run and this command's secret (``JobLedger.jobs_of``), read once for the command."""
        if self.own is None:
            self.own = set(self.ledger.jobs_of(self.run, self.secret)) if self.run is not None and self.secret is not None else set()
        return self.own

    def found_doubt(self) -> set[int]:
        """The jobs that this command's replies put in doubt: each one in doubt and each named one that is neither proven nor held before the attempt."""
        return self.doubt | (self.named - self.before - self.proven - self.owned())

    def may_act(self, job: int) -> bool:
        """Whether the command may act on the job or credit it: only while it is clean, for a job of its own start record that no reply put in doubt."""
        return self.clean and job in self.owned() and job not in self.found_doubt()

    def permit(self, job: int) -> None:
        """Allow one send of an action on the job, or refuse it (``job_not_owned``)."""
        if not self.may_act(job):
            raise RawCopyError("job_not_owned")

    @contextlib.contextmanager
    def command(self) -> Iterator[JobEvidence]:
        """The command's body: when it ends with the command not clean, it refuses, so no result of a command whose replies were not all whole and
        accepted is ever printed or credited. A refusal of this module keeps its own word; any other exception and a body that returned refuse with
        ``run_in_doubt``."""
        try:
            yield self
        except RawCopyError:
            raise
        except Exception:
            if not self.clean:
                raise RawCopyError("run_in_doubt") from None
            raise
        if not self.clean:
            raise RawCopyError("run_in_doubt")


class RawCopyError(FixedTextError, RuntimeError):
    """A refusal of this module. ``error_code`` is one fixed word, and it is the only thing that a command shows of the refusal."""

    def __init__(self, error_code: str) -> None:
        super().__init__(error_code)
        self.error_code = error_code


@dataclass(frozen=True, slots=True)
class RawConnection:
    """The raw connection's ID, the globs that its source selects, in the order Airbyte keeps them, the bucket, the path and the endpoint that its destination
    writes (None for a destination that has none, which is an AWS destination), the endpoint that its source reads through (None for a source that has none,
    which signs with the default credentials) and the connection's status."""

    connection_id: str
    globs: tuple[str, ...]
    bucket: str
    landing_path: str
    endpoint: str | None
    source_endpoint: str | None
    status: str


RUN_TOKEN = re.compile(r"[0-9a-f]{8,32}")


@dataclass(frozen=True, slots=True)
class Attempt:
    """A start that was sent and whose job is not yet known: its token, the connection, the time of the attempt (epoch seconds) and the IDs of the connection's
    sync jobs that were read before the start (None for an attempt that an earlier build kept without them)."""

    token: str
    connection_id: str
    started: float
    before: tuple[int, ...] | None = None
    run: str | None = None


class JobLedger:
    """The start record: the attempts and the jobs that this tool started, kept in a file of the state folder (the latest ``LEDGER_KEEPS`` jobs and every
    open attempt), each with the run's token and the SHA-256 hash of the launching command's secret. It is a start proof only: no command reads it to recover,
    resolve, cancel or credit a job of an earlier command.

    An attempt is written before its start is sent and carries no job until its own confirmed start answer names it; nothing else ever resolves it. A job
    authorizes an action only when its row carries this format's proof (``proof_of``), names the command's run and secret hash, and the proof is durable:
    the row is first written and synced without it, then a pending file (``PENDING_FILE``) that names the attempt's token is written and synced, then the
    proof is written and synced, and only then is the pending file removed. While the pending file names a row, or cannot be read, that row's proof is not
    read (every proof, for a pending file that cannot be read), and the next write drops it for good; so a failure or an interruption before the proof's last
    sync leaves no proof that anything acts on. A job
    that is not in the ledger with its proof, its run and its secret's hash was not started by this command, so ``wait``, ``cancel`` and ``record`` refuse
    it. The file is replaced whole, never edited in place.
    """

    def __init__(self, directory: Path) -> None:
        self.directory = Path(directory)

    @property
    def path(self) -> Path:
        return self.directory / LEDGER_FILE

    @property
    def pending(self) -> Path:
        return self.directory / PENDING_FILE

    def pending_token(self) -> str | None:
        """The token of the row whose proof is not yet durable, None when no proof is pending, and ``"*"`` (every row) when the pending file cannot be read or
        is not of its form."""
        try:
            held = self.pending.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        except OSError, ValueError:
            return "*"
        return held[:-1] if PENDING_TOKEN.fullmatch(held) else "*"

    def rows(self) -> list[dict[str, Any]]:
        rows = self.read_rows()
        pending = self.pending_token()
        if pending is None:
            return rows
        return [{name: value for name, value in row.items() if name != "proof"} if pending in ("*", row["token"]) else row for row in rows]

    def read_rows(self) -> list[dict[str, Any]]:
        try:
            document = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return []
        except OSError, ValueError:
            raise RawCopyError("state_unreadable") from None
        rows = document.get("jobs") if isinstance(document, dict) else None
        if isinstance(document, dict) and document.get("format") == FIRST_LEDGER_FORMAT:
            if type(rows) is not list or any(not first_format_row(row) for row in rows):
                raise RawCopyError("state_unreadable")
            return [{"token": f"v1_{number}", "job": row["job"], "connection_id": row["connection_id"], "started": 0.0} for number, row in enumerate(rows)]
        earlier = (SECOND_LEDGER_FORMAT, THIRD_LEDGER_FORMAT, FOURTH_LEDGER_FORMAT)
        if type(rows) is not list or document.get("format") not in (LEDGER_FORMAT, *earlier) or any(not well_formed(row) for row in rows):
            raise RawCopyError("state_unreadable")
        if document["format"] in earlier:
            # An earlier build wrote these rows, with no secret's hash and a proof that may not be durable, so none is acted on.
            return [{name: value for name, value in row.items() if name != "proof"} for row in rows]
        return rows

    def entries(self) -> list[tuple[int, str]]:
        return [(row["job"], row["connection_id"]) for row in self.rows() if row["job"] is not None]

    def known(self) -> list[int]:
        """Every job that a row of the ledger names: the job that a start proved and each job that an attempt's row names as unproven."""
        return sorted({job for row in self.rows() for job in mentions(row)})

    def jobs_of(self, run: str | None, secret: str | None) -> list[int]:
        """The jobs that the run's own starts recorded for the command whose secret is ``secret`` and that are the run's alone: a job that another row of the
        ledger also names, or that the listing before its own start already held, is no job of the run. A row that names no run or no secret's hash (an
        earlier build's, or an operator's) belongs to no command."""
        if run is None or secret is None:
            return []
        rows = self.rows()
        named: dict[int, int] = {}
        for row in rows:
            for job in mentions(row):
                named[job] = named.get(job, 0) + 1
        return [
            row["job"]
            for row in rows
            if row["job"] is not None
            and row.get("run") == run
            and row.get("secret") == secret_hash(secret)
            and named[row["job"]] == 1
            and row["job"] not in row.get("before", [])
            and row.get("proof") == proof_of(row)
        ]

    def connection_of(self, job: int) -> str | None:
        found = [connection for kept, connection in self.entries() if kept == job]
        return found[-1] if found else None

    def save(self, rows: list[dict[str, Any]]) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        resolved = [row for row in rows if row["job"] is not None][-LEDGER_KEEPS:]
        kept = [row for row in rows if row["job"] is None or row in resolved]
        text = json.dumps({"format": LEDGER_FORMAT, "jobs": kept}, sort_keys=True) + "\n"
        replace_owned_file(self.path, text, state_root=self.directory, mode=0o600)
        # The write counts only once the file reads back as it was written: a write that did not land is a failed one.
        try:
            landed = self.path.read_text(encoding="utf-8") == text
        except OSError, ValueError:
            landed = False
        if not landed:
            raise RawCopyError("state_unwritable")

    def begin(self, connection_id: str, started: float, before: Sequence[int] = (), run: str | None = None, secret: str | None = None) -> str:
        """Keep an attempt that is about to be sent, with the IDs of the connection's jobs that were read before it, the run that sends it and the SHA-256 hash
        of the launching command's secret (never the secret), and return its token."""
        token = secrets.token_hex(8)
        row: dict[str, Any] = {"token": token, "job": None, "connection_id": connection_id, "started": started, "before": list(before)}
        if run is not None:
            row["run"] = run
        if secret is not None:
            row["secret"] = secret_hash(secret)
        self.save([*self.rows(), row])
        return token

    def resolve(self, token: str, job: int) -> None:
        """Name the job of an attempt, with this format's proof, which becomes visible only once it is durable: the row is written and synced without the proof,
        the pending file that names the token is written, synced and read back, the proof is written and synced, and the pending file is removed and read
        back as gone. A failure at any step is raised (``state_unwritable`` for a read-back) and leaves the proof unread."""
        unproved = [{**row, "job": job} if row["token"] == token else row for row in self.rows()]
        self.save(unproved)
        replace_owned_file(self.pending, f"{token}\n", state_root=self.directory, mode=0o600)
        # Each change of the proof marker reads back before the next step: a marker that did not land, or was not removed, is a failed write.
        if self.pending_token() != token:
            raise RawCopyError("state_unwritable")
        self.save([proven(row) if row["token"] == token else row for row in unproved])
        with contextlib.suppress(FileNotFoundError):
            os.unlink(self.pending)
        if self.pending_token() is not None:
            raise RawCopyError("state_unwritable")


def proof_of(row: Mapping[str, Any]) -> str:
    """The proof that this ledger format's own resolve wrote the row: a digest of the format and of every field that the row's authority rests on."""
    fields_of = [
        LEDGER_FORMAT,
        row.get("token"),
        row.get("job"),
        row.get("connection_id"),
        row.get("started"),
        row.get("before"),
        row.get("run"),
        row.get("secret"),
    ]
    return hashlib.sha256(json.dumps(fields_of, sort_keys=True).encode()).hexdigest()


def secret_hash(secret: str) -> str:
    """The SHA-256 hash of a command's secret, the only form of it that is written anywhere."""
    return hashlib.sha256(secret.encode()).hexdigest()


def proven(row: dict[str, Any]) -> dict[str, Any]:
    return {**row, "proof": proof_of(row)}


def well_formed(row: object) -> bool:
    return (
        type(row) is dict
        and type(row.get("token")) is str
        and type(row.get("connection_id")) is str
        and (row.get("job") is None or type(row.get("job")) is int)
        and type(row.get("started")) in (int, float)
        and ("before" not in row or (type(row["before"]) is list and all(type(job) is int for job in row["before"])))
        and ("run" not in row or (type(row["run"]) is str and RUN_TOKEN.fullmatch(row["run"]) is not None))
        and ("proof" not in row or (type(row["proof"]) is str and PROOF.fullmatch(row["proof"]) is not None))
        and ("secret" not in row or (type(row["secret"]) is str and SECRET_HASH.fullmatch(row["secret"]) is not None))
        and ("named" not in row or (named_form(row["named"]) and row["job"] is None))
    )


def named_form(named: object) -> bool:
    """The jobs that an earlier build's attempt named: a list of whole numbers that is not empty, or one whole number. No row of this format names any."""
    return type(named) is int or (type(named) is list and bool(named) and all(type(job) is int for job in named))


def mentions(row: Mapping[str, Any]) -> tuple[int, ...]:
    """Each job that a row names once: its proven job and every job that its attempt named as unproven."""
    return tuple(sorted({*([] if row["job"] is None else [row["job"]]), *(named_of(row) or ())}))


def named_of(row: Mapping[str, Any]) -> tuple[int, ...] | None:
    named = row.get("named")
    return None if named is None else (named,) if type(named) is int else tuple(named)


def first_format_row(row: object) -> bool:
    """A row of the ledger of the first format: a job and its connection, and nothing about an attempt."""
    return type(row) is dict and type(row.get("job")) is int and type(row.get("connection_id")) is str


class RawCopyApi(Protocol):
    def legacy_record_objects(self, *, deadline: Deadline | None = None) -> list[str]: ...

    def raw_connection(self, *, deadline: Deadline | None = None) -> RawConnection: ...

    def job_connection(self, job: int, *, deadline: Deadline | None = None) -> str: ...

    def running_jobs(self, connection_id: str, *, deadline: Deadline | None = None) -> list[int]: ...

    def storage_serves(self, endpoint: str, *, deadline: Deadline) -> bool: ...

    def job_listing(self, connection_id: str, *, deadline: Deadline | None = None) -> list[tuple[int, str]]: ...

    def job_origin(self, job: int, *, deadline: Deadline | None = None) -> tuple[str, float]: ...

    def start_sync(self, connection_id: str, *, deadline: Deadline | None = None) -> tuple[int, str | None]: ...

    def job_status(self, job: int, *, deadline: Deadline | None = None, connection_id: str | None = None) -> str: ...

    def cancel_job(self, job: int, *, deadline: Deadline | None = None, connection_id: str | None = None, gate: Callable[[], None] | None = None) -> None: ...

    def job_document(self, job: int, *, deadline: Deadline | None = None) -> Mapping[str, Any]: ...


def of_workspace(listed: Sequence[Mapping[str, Any]], workspace: str, what: str) -> None:
    """Refuse a list asked for one workspace that holds an object of another: the list is not the one that was asked for."""
    if any(text(item, "workspaceId", what) != workspace for item in listed):
        raise AirbyteError(f"{what} answered with an object of another workspace than the one that was asked for")


class HttpRawCopyApi(HttpAirbyteApi):
    """The Airbyte client with the reads that only the raw copy needs. It holds no path of its own to the wire: its send goes only through the
    transport of the gate's current request (``transport``, made and dropped by ``transported``), and its wire answers only that transport (``wiring``).
    A name for its send that was kept before or outside a request sends nothing (``SendRefused``)."""

    transport: Transport | None = None
    wiring = False

    def send(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        transport = self.transport
        if transport is None:
            raise SendRefused("a send of Airbyte was asked for outside the gate's request")
        return transport(method, target, payload, headers, budget)

    def wire(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        """The exchange on the wire (``HttpAirbyteApi.send``), for the transport alone."""
        if not self.wiring:
            raise SendRefused("the wire of Airbyte was asked for outside a transport")
        return HttpAirbyteApi.send(self, method, target, payload, headers, budget)

    def storage_serves(self, endpoint: str, *, deadline: Deadline) -> bool:
        """Whether AIStor is ready for writes now (``aistor_serves``), read inside the caller's ``deadline``. It is no request of Airbyte, so it goes to
        AIStor's route outside the gate and carries no credential."""
        return aistor_serves(endpoint, deadline=deadline)

    def legacy_record_objects(self, *, deadline: Deadline | None = None) -> list[str]:
        """The names of the connections, sources and destination of the earlier release's record load that the workspace still holds. All its reads are
        calls inside the caller's ``deadline``."""
        workspace = self.workspace_id(deadline=deadline)
        wanted = {"connections": LEGACY_RECORD_CONNECTIONS, "sources": LEGACY_RECORD_SOURCES, "destinations": (LEGACY_RECORD_DESTINATION,)}
        found: list[str] = []
        for kind, names in wanted.items():
            listed = self.listing(f"/{kind}?workspaceIds={quote(workspace, safe='')}", deadline=deadline)
            of_workspace(listed, workspace, f"GET {kind}")
            found += [item["name"] for item in listed if item.get("name") in names]
        return sorted(found)

    def raw_connection(self, *, deadline: Deadline | None = None) -> RawConnection:
        """The connection that the raw copy runs and the globs of its source. Nothing is created or changed. No connection of the name, two of the name,
        a listed connection of another workspace than the run's, a source or destination reply that names another ID or workspace than the one that was
        asked for, an endpoint that is not text, a source
        with other than one stream and a glob list of any other form are refused. All its reads are calls inside the caller's ``deadline``."""
        workspace = self.workspace_id(deadline=deadline)
        listed = self.listing(f"/connections?workspaceIds={quote(workspace, safe='')}", deadline=deadline)
        connection = named(listed, CONNECTION_NAME, "connection")
        if connection is None:
            raise AirbyteError("Airbyte holds no connection of the raw copy")
        what = "GET connections"
        if text(connection, "workspaceId", what) != workspace:
            raise AirbyteError("GET connections answered with a connection of the raw copy in another workspace than the run's")
        of_workspace(listed, workspace, what)
        source_id, destination_id = text(connection, "sourceId", what), text(connection, "destinationId", what)
        source = self.call("GET", f"/sources/{quote(source_id, safe='')}", deadline=deadline)
        if text(source, "sourceId", "GET sources") != source_id or text(source, "workspaceId", "GET sources") != workspace:
            raise AirbyteError("GET sources answered for another source than the one that was asked for")
        destination = self.call("GET", f"/destinations/{quote(destination_id, safe='')}", deadline=deadline)
        if text(destination, "destinationId", "GET destinations") != destination_id or text(destination, "workspaceId", "GET destinations") != workspace:
            raise AirbyteError("GET destinations answered for another destination than the one that was asked for")
        written = fields(destination, "configuration", "GET destinations")
        bucket, landing_path, endpoint = written.get("s3_bucket_name"), written.get("s3_bucket_path"), written.get("s3_endpoint")
        if type(bucket) is not str or type(landing_path) is not str:
            raise AirbyteError("the destination of the raw copy names no bucket and no path as text")
        if endpoint is not None and type(endpoint) is not str:
            raise AirbyteError("the destination of the raw copy names an endpoint that is not text")
        configured = fields(source, "configuration", "GET sources")
        source_endpoint = configured.get("endpoint")
        if source_endpoint is not None and type(source_endpoint) is not str:
            raise AirbyteError("the source of the raw copy names an endpoint that is not text")
        streams = configured.get("streams")
        if type(streams) is not list or len(streams) != 1 or type(streams[0]) is not dict:
            raise AirbyteError("the source of the raw copy does not have exactly one stream")
        globs = streams[0].get("globs")
        if type(globs) is not list or any(type(item) is not str or not item for item in globs):
            raise AirbyteError("the stream of the raw copy has no list of globs")
        return RawConnection(
            text(connection, "connectionId", what), tuple(globs), bucket, landing_path, endpoint, source_endpoint, text(connection, "status", what)
        )

    def job_connection(self, job: int, *, deadline: Deadline | None = None) -> str:
        """The connection that the sync job belongs to, read from the job's own document. A job of another type, another number or no connection is refused."""
        what = f"GET jobs/{job}"
        document = self.call("GET", f"/jobs/{job}", deadline=deadline)
        found, _ = job_entry(document, what, text(document, "connectionId", what))
        if found != job:
            raise AirbyteError(f"{what} gave another job than the one that was asked for")
        return text(document, "connectionId", what)

    def job_document(self, job: int, *, deadline: Deadline | None = None) -> dict[str, Any]:
        return self.call("GET", f"/jobs/{job}", deadline=deadline)

    def job_listing(self, connection_id: str, *, deadline: Deadline | None = None) -> list[tuple[int, str]]:
        """The ID and the status of every sync job of the connection. Every entry must be a sync job of the connection in the documented shape, or the lookup is
        refused with ``ListingNotWhole``, which names every job ID that any row read named. Each page is judged before the next page is asked for: a row of
        another form, a job named twice or a job ID that the page names outside its rows refuses the listing there. All its pages are calls inside
        ``deadline``."""
        seen: list[Any] = []

        def judge(rows: list[dict[str, Any]], named: frozenset[int]) -> None:
            # Each page is judged before the next one is asked for: a row of another form, a job named twice or a job that the page's reply
            # names outside its rows refuses the listing at once.
            jobs = [job_entry(entry, "GET jobs", connection_id)[0] for entry in rows]
            if len(set(jobs)) != len(jobs):
                raise AirbyteError("GET jobs named a job twice, so the listing is not consistent")
            if named - set(jobs):
                raise AirbyteError("GET jobs gave a page that names a job outside its rows")

        try:
            return [
                job_entry(entry, "GET jobs", connection_id)
                for entry in self.listing(f"/jobs?connectionId={quote(connection_id, safe='')}&jobType={SYNC}", deadline=deadline, seen=seen, check=judge)
            ]
        except AirbyteError as error:
            # A page that came back whole and was refused for its form may have named any job; a page that got no reply or was refused names its own.
            # A page that its declaration refuses names every job ID that it held, and ``UNSURE_JOB`` (``NotWholeAnswer``).
            unsure = list(error.named) if isinstance(error, NotWholeAnswer) else [] if isinstance(error, NoReply | ReplyRefused) else [UNSURE_JOB]
            raise ListingNotWhole([row["jobId"] for row in seen if type(row) is dict and type(row.get("jobId")) is int] + unsure) from None

    def job_origin(self, job: int, *, deadline: Deadline | None = None) -> tuple[str, float]:
        """The connection of the sync job and the time that Airbyte made it (its ``startTime``, in epoch seconds), from the job's own document. A job of another
        number, of no connection or with a time that is not an ISO 8601 time with its zone is refused."""
        what = f"GET jobs/{job}"
        document = self.call("GET", f"/jobs/{job}", deadline=deadline)
        connection = text(document, "connectionId", what)
        found, _ = job_entry(document, what, connection)
        if found != job:
            raise AirbyteError(f"{what} gave another job than the one that was asked for")
        try:
            made = datetime.fromisoformat(text(document, "startTime", what))
        except ValueError:
            raise AirbyteError(f"{what} gave a start time that is not an ISO 8601 time") from None
        if made.tzinfo is None:
            raise AirbyteError(f"{what} gave a start time without its zone")
        return connection, made.timestamp()


def check_selection(connection: RawConnection, wanted: Sequence[str]) -> None:
    """Refuse unless the source selects exactly the wanted files, each once. The order of the globs is not a difference."""
    if sorted(connection.globs) != sorted(wanted):
        raise RawCopyError("selection_differs")


def check_destination(connection: RawConnection, bucket: str, endpoints: Endpoints) -> None:
    """Refuse unless the destination writes the project's bucket under exactly the landing prefix, at AIStor's route of this host, the source reads through
    the publisher proxy of this host (both endpoints as the deploy saved them), and the connection is active. A destination with no endpoint is an AWS
    destination that an earlier deploy left, a source with no endpoint signs with the default credentials and cannot read the publisher's bucket on this
    host, and a connection that is not active was set so outside the deploy, which creates it active and never changes it: none of them copies anything."""
    if connection.bucket != bucket or connection.landing_path != LANDING_PREFIX.rstrip("/") or connection.endpoint != endpoints.aistor:
        raise RawCopyError("destination_differs")
    if connection.source_endpoint != endpoints.publisher:
        raise RawCopyError("source_differs")
    if connection.status != "active":
        raise RawCopyError("connection_inactive")


def aistor_serves(endpoint: str, *, deadline: Deadline) -> bool:
    """Whether AIStor at ``endpoint`` (a checked ``http://<private IPv4>:<port>``) is ready for writes now: its write-quorum probe through this host's route
    gives a whole 200 under the project's exact framing (``CheckedResponse``) and the shared wire reader, with one declared length of at most
    ``HEALTH_BODY_BYTES``, no chunks and all of the body read, all inside ``deadline``.

    A server that is live without write quorum, a stopped server and a route that is not there all answer otherwise. A refusal, a redirect (not followed),
    any other status, a reply with no declared length or cut short of it, a closed port and no answer inside ``deadline`` are False, and nothing is
    raised."""
    left = deadline.budget()
    if left is None:
        return False
    host, _, port = endpoint.removeprefix("http://").rpartition(":")
    connection = http.client.HTTPConnection(host, int(port), timeout=left)
    checked: list[CheckedResponse] = []
    connection.response_class = CheckedResponse.kept_in(checked, left)
    try:
        status, _ = wire.exchange(connection, "GET", AISTOR_HEALTH_PATH, None, {"Accept-Encoding": "identity"}, HEALTH_BODY_BYTES, deadline)
        return status == 200 and checked[-1].exact and not checked[-1].headers.get_all("Transfer-Encoding") and deadline.answered()
    except wire.WireRefused, wire.WireLost, OSError, http.client.HTTPException, ValueError:
        return False
    finally:
        connection.close()


def aistor_started(environment: Mapping[str, str]) -> bool:
    """Whether the AIStor step's authoritative record says ``started``: the file named by ``AIRBYTE_AISTOR_STATE_FILE``, which the AIStor step writes before
    the host's copy and removes after it when the step fails; no copy is read. The bytes are compared, so a record that ends in CRLF or CR is another
    record. A missing, unreadable or other record is False; a missing setting is ``SettingsError``."""
    try:
        return Path(setting(environment, "AIRBYTE_AISTOR_STATE_FILE")).read_bytes() == AISTOR_STARTED.encode()
    except OSError:
        return False


def start(
    api: RawCopyApi,
    wanted: Sequence[str],
    ledger: JobLedger,
    bucket: str,
    endpoints: Endpoints,
    *,
    deployed: bool,
    run: str | None = None,
    secret: str | None = None,
    now: Callable[[], float] = time.time,
    clock: Callable[[], float] | None = None,
) -> int:
    """Start one sync of the raw connection and return its job. The selection and the destination are checked first, and no job call is made when either
    differs or AIStor is not ready for writes now (``storage_not_serving``: ``deployed`` is whether the deploy's current record of the AIStor step says
    ``started``, and the write-quorum probe goes to the destination's own endpoint). The attempt is kept in the ledger before the start is sent (nothing is
    sent when it cannot be kept). The job of the start's reply is kept beside it, and returned, only when that ID was not in the one listing before the
    start, is newer than every listed one and is not in the ledger, the reply names the raw connection, Airbyte says that the job belongs to the raw
    connection and was made in a later second than the attempt's own, and no reply of the start named any other job in doubt (``JobEvidence``). Any doubt (a
    lost reply, another job or connection, an ownership that cannot be read or saved)
    leaves the attempt without a proven job and cancels nothing (``start_unconfirmed`` or ``state_unwritable``); a reply that was not whole and accepted
    refuses the command (``run_in_doubt``). Nothing is started while Airbyte holds an object of the earlier release's record load
    (``legacy_record_objects``). Every read and the start itself spend one deadline of ``START_SECONDS``: nothing is sent once it has passed
    (``deadline``), and a reply after it proves nothing."""
    deadline = Deadline(START_SECONDS, clock=clock)
    evidence = JobEvidence(ledger, run, secret).watch(api)
    evidence.deadline = deadline
    with evidence.command():
        return started_job(api, wanted, ledger, bucket, endpoints, deployed, evidence, deadline, run, now)


def started_job(
    api: RawCopyApi,
    wanted: Sequence[str],
    ledger: JobLedger,
    bucket: str,
    endpoints: Endpoints,
    deployed: bool,
    evidence: JobEvidence,
    deadline: Deadline,
    run: str | None,
    now: Callable[[], float],
) -> int:
    if evidence.read(lambda: api.legacy_record_objects(deadline=read_part(deadline)), ()):
        raise RawCopyError("legacy_record_objects")
    connection = evidence.read(lambda: api.raw_connection(deadline=read_part(deadline)), ())
    check_selection(connection, wanted)
    check_destination(connection, bucket, endpoints)
    if not deployed or not api.storage_serves(endpoints.aistor, deadline=read_part(deadline)):
        raise RawCopyError("storage_not_serving")
    try:
        # One listing before the start, every job of it kept with its status: a second listing that could omit a job the first showed would be an
        # observation the proof drops.
        listed = evidence.read(lambda: api.job_listing(connection.connection_id, deadline=read_part(deadline)), None, lambda rows: [job for job, _ in rows])
    except AirbyteError:
        raise RawCopyError("jobs_unreadable") from None
    before = tuple(sorted(job for job, _ in listed))
    if not deadline.answered() or len(set(before)) != len(before):
        # A listing that names a job twice is not consistent, so it cannot show that no other job exists: it is no listing.
        raise RawCopyError("jobs_unreadable")
    evidence.before = set(before)
    if any(status not in TERMINAL_STATUSES for _, status in listed):
        raise RawCopyError("job_active")
    if deadline.budget() is None:
        raise RawCopyError("deadline")
    started = now()
    try:
        attempt = Attempt(ledger.begin(connection.connection_id, started, before, run, evidence.secret), connection.connection_id, started, before, run)
    except RawCopyError:
        raise
    except Exception:
        raise RawCopyError("state_unwritable") from None
    job: int | None
    replied: str | None
    try:
        job, replied = evidence.read(lambda: api.start_sync(connection.connection_id, deadline=read_part(deadline)), None, lambda reply: [reply[0]])
    except AirbyteError:
        # A start whose reply names no job may still have made one: the listing after it is read all the same, so that the new job is named.
        job, replied = None, None
    proven = proven_start(api, evidence, connection.connection_id, ledger, attempt, job, deadline)
    if job is None or replied != connection.connection_id or not proven:
        raise RawCopyError("start_unconfirmed")
    try:
        ledger.resolve(attempt.token, job)
    except Exception:
        # A step of the proof failed or did not read back: the start is not proven, and nothing acts on its job.
        raise RawCopyError("state_unwritable") from None
    evidence.proven.add(job)
    return job


def proven_start(api: RawCopyApi, evidence: JobEvidence, connection_id: str, ledger: JobLedger, attempt: Attempt, job: int | None, deadline: Deadline) -> bool:
    """Whether the start's reply proves beyond doubt that the attempt made the job. The proof needs all of: the job is newer than every job of the listing
    before the start and in neither that listing nor the ledger; the listing after the start is whole and consistent, holds every job of the listing before
    and exactly one new job, the reply's; Airbyte says that the job belongs to the connection and was made in a later second than the attempt's own (in the
    same second, a job that Airbyte's own schedule made just before the start cannot be told apart); and no reply of the start put any job in doubt. The
    listing after the start is read on every path, a start without a readable job too, so that every new job is named. Both reads spend the start's one
    deadline: no read is sent when it has passed, and an answer that arrives after it proves nothing."""
    before = attempt.before or ()
    try:
        after = evidence.read(
            lambda: [listed for listed, _ in api.job_listing(connection_id, deadline=read_part(deadline, DEFAULT_CONFIRM_SECONDS))], None, lambda rows: rows
        )
    except AirbyteError:
        return False
    if job is None or not deadline.answered() or job in before or job in ledger.known() or job <= max(before, default=0):
        return False
    try:
        belongs, made = evidence.read(lambda: api.job_origin(job, deadline=read_part(deadline, DEFAULT_CONFIRM_SECONDS)), (job,))
    except AirbyteError:
        return False
    consistent = len(set(after)) == len(after) and set(after) == {*before, job}
    evidence.proven.add(job)
    clean = not evidence.found_doubt()
    evidence.proven.discard(job)
    return deadline.answered() and consistent and clean and belongs == connection_id and made >= math.floor(attempt.started) + 1


def read_part(deadline: Deadline, most: float = STATUS_READ_SECONDS) -> Deadline:
    """One read of the operation: a part of its ``deadline`` that ends ``most`` seconds from now or at the operation's end, whichever is earlier, with the
    operation's absolute end (``Deadline.within``). ``NoReply`` when nothing is left, so that no read is sent after it."""
    if deadline.budget() is None:
        raise NoTimeLeft("a read had no time left in the budget of its operation")
    return deadline.within(most)


def require_owned(api: RawCopyApi, evidence: JobEvidence, job: int, deadline: Deadline) -> None:
    """Refuse (``job_not_owned``) unless the gate lets the command act on the job (``JobEvidence.may_act``: a job of the command's start record and secret,
    in no doubt, while the command is clean), the ledger holds it with the raw connection's ID and Airbyte says that the job belongs to that same connection.
    A job that the gate refuses is refused before any read. Both
    reads spend what is left of the operation's ``deadline``: no read is sent when none is left, and an answer that arrives after it confirms nothing
    (``ownership_unconfirmed``)."""
    kept = evidence.ledger.connection_of(job) if evidence.may_act(job) else None
    if kept is None:
        raise RawCopyError("job_not_owned")
    try:
        current = evidence.read(lambda: api.raw_connection(deadline=read_part(deadline)), ()).connection_id
        belongs = evidence.read(lambda: api.job_connection(job, deadline=read_part(deadline)), (job,))
    except AirbyteError:
        raise RawCopyError("ownership_unconfirmed") from None
    if not deadline.answered():
        raise RawCopyError("ownership_unconfirmed")
    if kept != current or belongs != kept:
        evidence.contradict(job, UNSURE_JOB)
    if not evidence.may_act(job):
        raise RawCopyError("job_not_owned")


def timely_status(api: RawCopyApi, evidence: JobEvidence, job: int, deadline: Deadline) -> str | None:
    """The status of the job read through the gate before the deadline, or None: no read is sent when nothing is left, and an answer that arrives after the
    deadline, or that cannot be read, is no answer. A job that the gate no longer lets the run act on is refused (``job_not_owned``) before the read, so no
    poll follows a reply that put it in doubt."""
    if not evidence.may_act(job):
        raise RawCopyError("job_not_owned")
    if deadline.budget() is None:
        return None
    part = deadline.within(STATUS_READ_SECONDS)
    connection = evidence.ledger.connection_of(job)
    try:
        return evidence.read(lambda: api.job_status(job, deadline=part, connection_id=connection), (job,), deadline=deadline)
    except AirbyteError:
        return None


def credited(evidence: JobEvidence, job: int, status: str | None) -> bool:
    """Whether a terminal status counts: only for a job that the gate still lets the run act on. A job put in doubt by a reply is refused."""
    if status in TERMINAL_STATUSES and not evidence.may_act(job):
        raise RawCopyError("job_not_owned")
    return status in TERMINAL_STATUSES


def confirm_stopped(api: RawCopyApi, evidence: JobEvidence, job: int, deadline: Deadline, poll_seconds: float, sleep: Callable[[float], None]) -> str:
    """Read the job until it is terminal, before the deadline. Raise ``job_still_active`` when that is not confirmed: an unreadable status, or one whose
    answer arrived after the deadline, is no stop."""
    while True:
        status = timely_status(api, evidence, job, deadline)
        if credited(evidence, job, status):
            return str(status)
        if deadline.left() <= 0:
            raise RawCopyError("job_still_active")
        deadline.pause(poll_seconds, sleep)


def cancel(
    api: RawCopyApi,
    job: int,
    ledger: JobLedger,
    *,
    run: str,
    secret: str | None = None,
    confirm_seconds: float = DEFAULT_CONFIRM_SECONDS,
    poll_seconds: float = DEFAULT_POLL_SECONDS,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    deadline: Deadline | None = None,
    evidence: JobEvidence | None = None,
) -> str:
    """Cancel the job when it is active and return its terminal status. A job that has ended keeps its own status and is not cancelled. A job that the gate
    does not let the command act on (not of its start record and secret, or any reply of the command was not whole and accepted) is refused
    (``job_not_owned``) before any status read or cancel. Every read of the cancellation, the ownership reads included, spends one deadline (``deadline``, a
    caller's, or ``confirm_seconds`` from the call) and is checked against it when its answer arrives: a status read after it counts for nothing. A cancel
    whose reply was not whole and accepted ends the command there: the job is not read again."""
    deadline = deadline or Deadline(confirm_seconds, clock=clock)
    if evidence is None:
        evidence = JobEvidence(ledger, run, secret).watch(api)
        evidence.deadline = deadline
        with evidence.command():
            return cancelled(api, job, evidence, deadline, poll_seconds, sleep)
    # The cancel's own deadline is the time that each send reads, also for a cancel inside a wait.
    outer, evidence.deadline = evidence.deadline, deadline
    try:
        return cancelled(api, job, evidence, deadline, poll_seconds, sleep)
    finally:
        evidence.deadline = outer


def cancelled(api: RawCopyApi, job: int, evidence: JobEvidence, deadline: Deadline, poll_seconds: float, sleep: Callable[[float], None]) -> str:
    require_owned(api, evidence, job, deadline)
    status = timely_status(api, evidence, job, deadline)
    if credited(evidence, job, status):
        return str(status)
    if deadline.budget() is None:
        raise RawCopyError("job_still_active")
    connection = evidence.ledger.connection_of(job)
    evidence.permit(job)
    with contextlib.suppress(AirbyteError):
        evidence.read(lambda: api.cancel_job(job, deadline=deadline, connection_id=connection, gate=functools.partial(evidence.permit, job)), (job,))
    if not evidence.may_act(job):
        raise RawCopyError("job_not_owned")
    return confirm_stopped(api, evidence, job, deadline, poll_seconds, sleep)


def wait(
    api: RawCopyApi,
    job: int,
    ledger: JobLedger,
    *,
    run: str,
    secret: str | None = None,
    deadline_seconds: float = DEFAULT_DEADLINE_SECONDS,
    poll_seconds: float = DEFAULT_POLL_SECONDS,
    cancel_confirm_seconds: float = DEFAULT_CONFIRM_SECONDS,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> str:
    """The terminal status of the job, credited by the gate. At the deadline the job is cancelled and confirmed stopped, and the call raises ``deadline``; a
    stop that cannot be confirmed raises ``job_still_active`` instead. A status that is not sent because no time is left, or whose answer arrives after the
    deadline, is treated as the deadline: the job is cancelled too, inside its own deadline of ``cancel_confirm_seconds``. A status read whose reply was not
    whole and accepted ends the command: nothing more is sent, no cancel either, and the command refuses (``run_in_doubt``)."""
    deadline = Deadline(deadline_seconds, clock=clock)
    evidence = JobEvidence(ledger, run, secret).watch(api)
    evidence.deadline = deadline
    with evidence.command():
        require_owned(api, evidence, job, deadline)
        while True:
            status = timely_status(api, evidence, job, deadline)
            if not evidence.clean:
                raise RawCopyError("run_in_doubt")
            if credited(evidence, job, status):
                return str(status)
            if status is None or deadline.left() <= 0:
                cancel(
                    api, job, ledger, run=run, confirm_seconds=cancel_confirm_seconds, poll_seconds=poll_seconds, clock=clock, sleep=sleep, evidence=evidence
                )
                raise RawCopyError("deadline")
            deadline.pause(poll_seconds, sleep)


def record_facts(document: Mapping[str, Any], job: int) -> dict[str, Any]:
    """The closed facts of the job's record: its number, its status, the two counts and its duration when Airbyte gives one as text. Nothing else is kept.

    The duration is the one text of the reply that the record prints, so text that is not an ISO 8601 duration (``JOB_DURATION``) refuses the record before
    anything is printed."""
    if document.get("jobId") != job or type(document.get("jobId")) is not int or document.get("status") not in JOB_STATUSES:
        raise RawCopyError("bad_job_record")
    record: dict[str, Any] = {"jobId": job, "status": document["status"]}
    for name in RECORD_COUNTS:
        value = document.get(name)
        if type(value) is not int or value < 0:
            raise RawCopyError("bad_job_record")
        record[name] = value
    duration = document.get("duration")
    if type(duration) is str:
        if JOB_DURATION.fullmatch(duration) is None:
            raise RawCopyError("bad_job_record")
        record["duration"] = duration
    return record


def owned_record(
    api: RawCopyApi, job: int, ledger: JobLedger, *, run: str, secret: str | None = None, clock: Callable[[], float] | None = None
) -> dict[str, Any]:
    """The closed facts of the record of a job of the run's own (``record_facts``), read through the gate inside one deadline of
    ``DEFAULT_CONFIRM_SECONDS``. A job that the gate does not let the command act on (not of its start record and secret) is refused before the read
    (``job_not_owned``). A reply that names another connection or another job type, or a whole record that ``record_facts`` refuses, may have named any job:
    the command refuses (``run_in_doubt``); a reply that cannot be read, or that comes after the deadline, ends the command the same way."""
    deadline = Deadline(DEFAULT_CONFIRM_SECONDS, clock=clock)
    evidence = JobEvidence(ledger, run, secret).watch(api)
    evidence.deadline = deadline
    with evidence.command():
        connection = ledger.connection_of(job) if evidence.may_act(job) else None
        if connection is None:
            raise RawCopyError("job_not_owned")
        try:
            document = evidence.read(lambda: api.job_document(job, deadline=read_part(deadline)), (job,), deadline=deadline)
        except AirbyteError:
            raise RawCopyError("bad_job_record") from None
        if document.get("connectionId") != connection or document.get("jobType") != SYNC:
            evidence.contradict(job, UNSURE_JOB)
        if not evidence.may_act(job):
            raise RawCopyError("job_not_owned")
        try:
            return record_facts(document, job)
        except RawCopyError:
            evidence.contradict(job, UNSURE_JOB)
            raise


def open_ledger() -> JobLedger:
    """The ledger in the state folder of the code location container (``RAW_COPY_STATE_DIR`` when it is set)."""
    return JobLedger(Path(os.environ.get(LEDGER_FOLDER_VARIABLE) or LEDGER_FOLDER_DEFAULT))


def secret_file(environment: Mapping[str, str], name: str) -> str:
    path = Path(setting(environment, name))
    try:
        value = path.read_text(encoding="utf-8").strip()
    except OSError, UnicodeDecodeError:
        raise SettingsError(f"the file named by {name} cannot be read") from None
    if not value:
        raise SettingsError(f"the file named by {name} is empty")
    return value


def api_address(environment: Mapping[str, str]) -> str:
    """The Airbyte address from the file that the deploy wrote, and nowhere else. ``SettingsError`` unless it is ``http://<private IPv4>:<port>``."""
    try:
        address = Path(setting(environment, "AIRBYTE_API_URL_FILE")).read_text(encoding="utf-8").strip()
    except OSError, UnicodeDecodeError:
        raise SettingsError("the file named by AIRBYTE_API_URL_FILE cannot be read") from None
    try:
        check_api_origin(address)
    except AirbyteError:
        raise SettingsError("the address in the file named by AIRBYTE_API_URL_FILE must be http://<a private IPv4 address>:<port>, with no host name") from None
    return address


def api_from_environment(environment: Mapping[str, str]) -> HttpRawCopyApi:
    """The client from the files that the deploy wrote and the code location mounts as Compose secrets: ``AIRBYTE_API_URL_FILE``,
    ``AIRBYTE_CLIENT_ID_FILE`` and ``AIRBYTE_CLIENT_SECRET_FILE``. The address is read and checked before any secret file is read, because the credentials
    go to it."""
    address = api_address(environment)
    return HttpRawCopyApi(address, secret_file(environment, "AIRBYTE_CLIENT_ID_FILE"), secret_file(environment, "AIRBYTE_CLIENT_SECRET_FILE"))


def open_api() -> HttpRawCopyApi:
    """The client for the host, from the settings of the code location container."""
    return api_from_environment(os.environ)


def saved_endpoint(environment: Mapping[str, str], name: str, host: str) -> str:
    """One endpoint from the file that the deploy wrote from the saved bridge record: ``http://<host>:<port>`` with the host of Airbyte's API address (the
    k3s bridge address, where every route listens) and a port of 1 to 65535. ``SettingsError`` names the setting and never the value."""
    try:
        endpoint = Path(setting(environment, name)).read_text(encoding="utf-8").strip()
    except OSError, UnicodeDecodeError:
        raise SettingsError(f"the file named by {name} cannot be read") from None
    found = ENDPOINT_FORM.fullmatch(endpoint)
    if found is None or int(found.group(1)) > 65535 or endpoint.rpartition(":")[0] != host:
        raise SettingsError(f"the endpoint in the file named by {name} must be http://<the host of Airbyte's address>:<port>")
    return endpoint


def endpoints_from_environment(environment: Mapping[str, str]) -> Endpoints:
    """The endpoints that the destination and the source must have on this host, from the deploy's files (``AIRBYTE_AISTOR_ENDPOINT_FILE`` and
    ``AIRBYTE_PUBLISHER_ENDPOINT_FILE``) and nowhere else, each at the host of the checked API address."""
    host = api_address(environment).rpartition(":")[0]
    return Endpoints(saved_endpoint(environment, "AIRBYTE_AISTOR_ENDPOINT_FILE", host), saved_endpoint(environment, "AIRBYTE_PUBLISHER_ENDPOINT_FILE", host))


def open_endpoints() -> Endpoints:
    """The endpoints of this host, from the settings of the code location container."""
    return endpoints_from_environment(os.environ)


def run_token(value: str) -> str:
    """The token of the run that sends a start: lower case hexadecimal digits, as the runner makes it."""
    if RUN_TOKEN.fullmatch(value) is None:
        raise ValueError
    return value


def positive(value: str) -> float:
    number = float(value)
    if not 0 < number < 86400:
        raise ValueError
    return number


def status_report(
    api: RawCopyApi, wanted: Sequence[str], bucket: str, endpoints: Endpoints, *, deployed: bool, clock: Callable[[], float] | None = None
) -> dict[str, Any]:
    """Whether the raw connection holds the fixed sample, and whether a start would find its destination, its source, its status and AIStor's readiness as it
    needs them (``check_destination``, ``deployed`` and the write-quorum probe), with its count of globs and of active jobs, all read inside one deadline of
    ``DEFAULT_CONFIRM_SECONDS``."""
    deadline = Deadline(DEFAULT_CONFIRM_SECONDS, clock=clock)
    with tokenless(api):
        connection = api.raw_connection(deadline=deadline)
        try:
            check_destination(connection, bucket, endpoints)
            destination = True
        except RawCopyError:
            destination = False
        ready = deployed and api.storage_serves(endpoints.aistor, deadline=deadline.within(STATUS_READ_SECONDS))
        active = len(api.running_jobs(connection.connection_id, deadline=deadline))
    return {
        "selection_is_fixed_sample": sorted(connection.globs) == sorted(wanted),
        "destination_is_project_landing": destination and ready,
        "files": len(connection.globs),
        "active_jobs": active,
    }


def show(document: Mapping[str, Any]) -> None:
    sys.stdout.write(json.dumps(document, sort_keys=True) + "\n")


# The row of a wait whose sync ended without success: the command exits 1 and the row is all that it shows (owner, Dec 5 2026: "Error messages use one
# closed result table").
SYNC_FAILED = "raw_copy_the_sync_ended_without"


def read_secret() -> str | None:
    """The launching command's secret from standard input: exactly 64 lowercase hexadecimal digits and a newline, or None for anything else. A terminal
    gives none, so a command run by hand without the secret refuses at once and never waits for input."""
    try:
        if sys.stdin is None or sys.stdin.isatty():
            return None
        line = sys.stdin.read(len("0" * 64) + 2)
    except OSError, ValueError:
        return None
    return line[:-1] if SECRET_LINE.fullmatch(line) else None


def command(arguments: argparse.Namespace, api: RawCopyApi, ledger: JobLedger, secret: str | None = None) -> int:
    wanted = fixed_sample_selection().source_keys
    if arguments.command == "status":
        show(status_report(api, wanted, arguments.bucket, open_endpoints(), deployed=aistor_started(os.environ)))
        return 0
    if secret is None or (arguments.command != "start" and arguments.job not in ledger.jobs_of(arguments.run, secret)):
        # No send before this: a command without the launching command's secret, or for a job that its start record does not name, acts on nothing.
        raise RawCopyError("not_this_command")
    if arguments.command == "start":
        endpoints, deployed = open_endpoints(), aistor_started(os.environ)
        show({"job": start(api, wanted, ledger, arguments.bucket, endpoints, deployed=deployed, run=arguments.run, secret=secret)})
        return 0
    if arguments.command == "wait":
        status = wait(
            api, arguments.job, ledger, run=arguments.run, secret=secret, deadline_seconds=arguments.deadline_seconds, poll_seconds=arguments.poll_seconds
        )
        if status != SUCCEEDED:
            return show_row(SYNC_FAILED)
        show({"job": arguments.job, "status": status})
        return 0
    if arguments.command == "cancel":
        status = cancel(
            api, arguments.job, ledger, run=arguments.run, secret=secret, confirm_seconds=arguments.confirm_seconds, poll_seconds=arguments.poll_seconds
        )
        show({"job": arguments.job, "status": status})
        return 0
    show(owned_record(api, arguments.job, ledger, run=arguments.run, secret=secret))
    return 0


@operator_command
def main(argv: list[str] | None = None) -> int:
    parser = QuietParser(prog="scripts.ingestion.raw_copy", description=(__doc__ or "").splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status").add_argument("--bucket", required=True)
    starter = commands.add_parser("start")
    starter.add_argument("--bucket", required=True)
    starter.add_argument("--run", type=run_token, required=True)
    waiter = commands.add_parser("wait")
    waiter.add_argument("--job", type=int, required=True)
    waiter.add_argument("--run", type=run_token, required=True)
    waiter.add_argument("--deadline-seconds", type=positive, default=DEFAULT_DEADLINE_SECONDS)
    waiter.add_argument("--poll-seconds", type=positive, default=DEFAULT_POLL_SECONDS)
    canceller = commands.add_parser("cancel")
    canceller.add_argument("--job", type=int, required=True)
    canceller.add_argument("--run", type=run_token, required=True)
    canceller.add_argument("--confirm-seconds", type=positive, default=DEFAULT_CONFIRM_SECONDS)
    canceller.add_argument("--poll-seconds", type=positive, default=DEFAULT_POLL_SECONDS)
    recorder = commands.add_parser("record")
    recorder.add_argument("--job", type=int, required=True)
    recorder.add_argument("--run", type=run_token, required=True)
    arguments = parser.parse_args(argv)
    try:
        secret = read_secret() if arguments.command != "status" else None
        api, ledger = open_api(), open_ledger()
        return command(arguments, api, ledger, secret)
    except RawCopyError as error:
        return show_row(f"raw_copy_refused_{error.error_code}")
    except Exception as error:
        return show_error(error)


if __name__ == "__main__":
    sys.exit(main())
