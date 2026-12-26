"""The calls of the raw connection to Airbyte's public API, with the standard library.

``HttpAirbyteApi`` runs, watches and cancels a sync, and reads connections, jobs and their lists. The raw copy (``scripts/ingestion/raw_copy.py``) builds on
it; the connection itself is made by the deploy (``ansible/roles/airbyte/library/airbyte_connection.py``). It speaks the public API under ``/api/public/v1``
of Airbyte's server, with the access token that the instance's client credentials give: the same reading of the API that the deploy's module makes. The paths
and bodies are proven on the host, not here.

Every answer that a caller reads is taken only when the whole of it fits the one declaration of its kind (lead rule C11): the Airbyte declarations that the
deploy's connection step reads too (``ansible/roles/secret_files/module_utils/airbyte_replies.py``), checked by the shared strict validator
(``reply_schema.py`` beside it). Both files are loaded by their paths, here and in the code location's image, which holds them at the same place under its
application folder. The declaration of each call is chosen from its method and route (``reply_kind``) before the call is sent, so a call whose answer has
none is never sent. An ``error`` or ``errors`` key, an unknown field, a missing field or a field of another type or outside its closed set refuses the call
(``NotWholeAnswer``) with an error that names the call and the field by the declaration's own names, never the text of the answer. A job is read through the
shape of ``JobResponse`` (``jobId`` whole number, ``status`` one of ``JOB_STATUSES``, ``jobType``, ``startTime`` and ``connectionId``), and a status outside
the set, or a job entry outside the shape, is refused. The statuses are the ``JobStatusEnum`` of the public API in
``airbyte-api/server-api/src/main/openapi/api_documentation_jobs.yaml`` of ``airbytehq/airbyte-platform`` (main branch, read on Nov 22 2026): pending,
queued, running, incomplete, failed, succeeded and cancelled. A job is active while it is pending, queued or running.

Every call is a part of the caller's operation (``deadline``, a ``Deadline`` that the caller passes down): it ends at the client's own limit from the
call's start or at the operation's end, whichever is earlier (``Deadline.within``), so no call is given a fresh budget. A request is serialized first and
sent only when its part still has time left after that (the absolute end is checked at dispatch). A call that no operation governs (no ``deadline``) has
the client's own limit. The connection carries the time that is left as its socket timeout, and a watchdog timer shuts the socket at the deadline, which
bounds a server that trickles its headers or a line of its body.

One reader judges every reply before any caller reads it: the shared strict reader of the project's clients (``scripts.stack.wire``, on ``http.client``'s
parsing of the status line and the headers) reads the body, and ``HttpAirbyteApi.exchange`` judges the rest. A reply is whole only when it has exactly one
framing (one ``Content-Length``, or chunked to its last chunk and the end of its trailer; never a body that ends when the connection closes), is at most
``BODY_LIMIT_BYTES``, is UTF-8, answers with status 200 and is strict JSON (no field named twice) of an object. A reply that comes back after its part has
ended is ``LateReply``. Any other reply is a refusal (``ReplyRefused``) that still names every job ID that its raw bytes hold, a token reply's too, so the
raw copy's gate keeps each of them in doubt. A call that got no reply at all (no time left, no connection, nothing back by its deadline) is ``NoReply``.

A reply about a job must name the job as asked: a start reply must name a sync of the connection that was asked for, and a status or cancel reply the job
itself, of its connection and the type sync. Any other reply puts the job in doubt (``ReplyRefused`` that names it). An action (a cancel) asks its
``gate`` before every send, the repeat after a refused token too, so a send that the gate no longer allows is never made. Only a whole reply of status
401 whose body is strict JSON of an object and holds no ID-shaped value is a refused token that renews the token and repeats the call once, and, as the
owner's named exception (Dec 4 2026), so is one to a read of a job whose only ID-shaped value is that job's own self-link (``self_link_only``): any other
reply is never repeated.

No message holds a request body, a response body or a secret.

``.venv/bin/python -m scripts.ingestion.airbyte_api check --address http://10.42.0.1:8001`` says whether an address may receive the credentials (exit 0 or 1);
the deploy runs it, so that the client, the settings and the deploy share one definition of the allowed ranges.
"""

from __future__ import annotations

import contextlib
import http.client
import importlib.util
import ipaddress
import json
import re
import socket
import sys
import threading
from collections.abc import Callable, Mapping
from types import ModuleType
from typing import Any
from urllib.parse import quote

from scripts.deadline import Deadline
from scripts.exact_framing import AnswerNotWhole, WholeResponse, require_exact_framing
from scripts.held_output import show_error
from scripts.ingestion.closed import QuietParser, strict_json
from scripts.operator_output import operator_command
from scripts.project_config import ROOT
from scripts.stack import wire

DEFAULT_TIMEOUT_SECONDS = 60.0
BODY_LIMIT_BYTES = 8_000_000
API_PREFIX = "/api/public/v1"
OK = 200
UNAUTHORIZED = 401
REDIRECT_FIRST = 300
REDIRECT_END = 400
PAGE_SIZE = 100
MAX_PAGES = 1000
JOB_STATUSES = ("pending", "queued", "running", "incomplete", "failed", "succeeded", "cancelled")
ACTIVE_STATUSES = ("pending", "queued", "running")
TERMINAL_STATUSES = ("incomplete", "failed", "succeeded", "cancelled")
SYNC = "sync"
# The job ID that a refused reply names when it may have named any job (Airbyte's job IDs start at 1): a reply that is not whole, or a whole refused
# reply whose raw bytes hold an ID-shaped value. The raw copy's gate then holds every job of its run in doubt.
UNSURE_JOB = 0
# An ID-shaped value in the raw bytes of a refused reply: any digit (a job ID), a UUID (``wire.UUID_SHAPE``) or a JSON escape, which can spell either.
JOB_SHAPE = re.compile(rb"[0-9]|" + wire.UUID_SHAPE.pattern)
# The path of a read of one job, whose 401 may name the job's own self-link (``self_link_only``).
JOB_READ = re.compile(r"/jobs/[1-9][0-9]*")
# The addresses that the deploy can write: the bridge address that k3s gives the node is a private address, and the code location reaches it through the host.
PRIVATE_NETWORKS = tuple(ipaddress.IPv4Network(network) for network in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16"))
# The folder of the shared strict validator and of the Airbyte declarations: the shared module_utils of the Ansible role, at the same place under the code
# location's application folder.
SHARED_CHECKS = ROOT / "ansible" / "roles" / "secret_files" / "module_utils"


def shared_module(name: str) -> ModuleType:
    """A module of the shared checks, loaded by its path (it runs where no Ansible is installed); a missing file stops the import of this client."""
    spec = importlib.util.spec_from_file_location(f"shared_checks_{name}", SHARED_CHECKS / f"{name}.py")
    if spec is None or spec.loader is None:
        raise ImportError(f"the shared check {name} cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    # The validator's dataclasses look their module up by its name while it loads.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


REPLY_SCHEMA = shared_module("reply_schema")
AIRBYTE_REPLIES = shared_module("airbyte_replies")
REPLIES: dict[str, Any] = AIRBYTE_REPLIES.declarations(REPLY_SCHEMA).replies
# The lists that the client pages and the objects that it reads by their ID, by the first part of the route.
PAGED_ROUTES = {"workspaces": "workspaces", "sources": "sources", "destinations": "destinations", "connections": "connections", "jobs": "jobs"}
READ_ROUTES = {"sources": "source", "destinations": "destination", "connections": "connection", "jobs": "job"}
# The words of a start whose answer is not the whole job, or that names another connection or another job type.
START_NOT_CONFIRMED = (
    "POST jobs has no whole number field jobId in an answer that is the whole job: a job may have started that cannot be named, so this tool cannot cancel "
    "it: look for it in Airbyte"
)
START_OF_ANOTHER = (
    "POST jobs gave a job that is not a sync of the connection that was asked for: a job may have started that cannot be named by its jobId, so this tool "
    "cannot cancel it: look for it in Airbyte"
)
ORIGIN = re.compile(r"http://([0-9]{1,3}(?:\.[0-9]{1,3}){3}):([0-9]{1,5})")
# The fixed words of the API's routes. A route's label names only these, and any other part of a path (an ID, which a reply can give) as {id}.
ROUTE_WORDS = frozenset({"applications", "token", "workspaces", "connections", "sources", "destinations", "jobs"})


class AirbyteError(RuntimeError):
    """A call did not complete, was refused or answered with something else than was asked. The message names the call or a field and never an answer."""


class NoReply(AirbyteError):
    """A call that got no reply: nothing was sent because no time was left, Airbyte could not be reached, or the reply did not come back by the deadline."""


class ReplyRefused(AirbyteError):
    """A reply that came back and is refused (a status other than 200, a redirect, a body shorter than its framing, text that is not strict JSON or not an
    object). ``named`` holds the job IDs that the gate keeps in doubt: ``UNSURE_JOB`` alone for a reply that may have named any job (``doubt_in``), else
    none; a reply about a job that the client refuses names the job too. No ID is read from a refused reply. ``status`` is the reply's status, None when
    unknown."""

    def __init__(self, message: str, status: int | None, named: set[int] | tuple[int, ...]) -> None:
        super().__init__(message)
        self.status = status
        self.named = tuple(sorted(set(named)))


class LateReply(ReplyRefused):
    """A reply that came back, in part or whole, after its deadline: no answer, and every job of the run is in doubt."""


class RefusedToken(ReplyRefused):
    """A whole reply of status 401, in time, whose body is strict JSON of an object and holds no ID-shaped value, or, to a read of a job, none but the
    job's own self-link (``self_link_only``): the server refused the bearer token, so the call may be repeated once with a new token. Any other 401 is
    never this: it may hide a call that was done, so it is not repeated."""


class NotWholeAnswer(ReplyRefused):
    """A whole reply of status 200 whose answer its declaration does not accept. It may have named any job, so ``UNSURE_JOB`` is among its ``named``."""


def reply_kind(method: str, path: str) -> str:
    """The declared reply of a call, from its method and route, or ``AirbyteError`` for a call whose answer has no declaration."""
    parts = path.partition("?")[0].strip("/").split("/")
    if method == "GET" and len(parts) == 1 and parts[0] in PAGED_ROUTES:
        return f"airbyte.{PAGED_ROUTES[parts[0]]}_page"
    if method == "GET" and len(parts) == 2 and parts[0] in READ_ROUTES:
        return f"airbyte.{READ_ROUTES[parts[0]]}"
    if (method, parts) == ("POST", ["jobs"]) or (method == "DELETE" and len(parts) == 2 and parts[0] == "jobs"):
        return "airbyte.job"
    raise AirbyteError(f"{method} {'/'.join(parts)} has no declared answer, so it is not sent")


def accepted_answer(kind: str, label: str, document: Any, named_ids: set[int] | frozenset[int] = frozenset()) -> dict[str, Any]:
    """The answer, once the whole of it fits the declaration of ``kind``; ``NotWholeAnswer`` names the call and the field, never a value."""
    try:
        found: dict[str, Any] = REPLY_SCHEMA.accepted(REPLIES[kind], document)
    except REPLY_SCHEMA.ReplyError as error:
        raise NotWholeAnswer(f"{label} gave an answer that is not of the documented form: {error}", OK, {UNSURE_JOB, *named_ids}) from None
    return found


def check_api_origin(address: str) -> tuple[str, int]:
    """The host and the port of an address that may receive the client's credentials, or ``AirbyteError``.

    The credentials go to this address, so it is exactly ``http://<IPv4 literal>:<port>`` and nothing after the port (no
    slash, no query delimiter, no fragment, no user information, no host name that could resolve elsewhere), with an address in ``PRIVATE_NETWORKS``.
    """
    found = ORIGIN.fullmatch(address)
    try:
        ip = ipaddress.IPv4Address(found.group(1)) if found else None
        port = int(found.group(2)) if found else 0
    except ValueError:
        ip, port = None, 0
    if found is None or ip is None or not 1 <= port <= 65535 or str(port) != found.group(2) or not any(ip in network for network in PRIVATE_NETWORKS):
        raise AirbyteError("the Airbyte address must be exactly http://<a private IPv4 address>:<port>, with nothing after the port")
    return str(ip), port


class CheckedResponse(WholeResponse):
    """A reply whose lines before the body are judged by the exact-framing rule (``WholeResponse`` and ``require_exact_framing``) without ending its read:
    ``exact`` is False for a reply that fails it, and ``send`` refuses that reply only after the shared wire reader has read what came of its body, so the
    refusal reaches the gate and every job of the run stays in doubt."""

    exact = True

    @classmethod
    def kept_in(cls, found: list[CheckedResponse], seconds: float) -> type[CheckedResponse]:
        """A class of this one that reads within ``seconds`` and appends each reply that it parsed to ``found``."""
        timed = cls.within(seconds)

        def begin(self: CheckedResponse) -> None:
            timed.begin(self)
            found.append(self)

        return type(cls.__name__, (timed,), {"begin": begin})

    def begin(self) -> None:
        try:
            super().begin()
            require_exact_framing(self.status, self.headers)
        except AnswerNotWhole:
            self.exact = False


def remaining(deadline: Deadline, label: str) -> float:
    """The time that one send of an operation may take: what is left of its ``deadline``. ``AirbyteError`` when nothing is left, so nothing is sent."""
    left = deadline.budget()
    if left is None:
        raise NoReply(f"{label} had no time left in the budget of its operation")
    return left


def text(entry: Mapping[str, Any], name: str, what: str) -> str:
    value = entry.get(name)
    if type(value) is not str or not value:
        raise AirbyteError(f"{what} has no text field {name}")
    return value


def whole(entry: Mapping[str, Any], name: str, what: str) -> int:
    value = entry.get(name)
    if type(value) is not int:
        raise AirbyteError(f"{what} has no whole number field {name}")
    return value


def fields(entry: Mapping[str, Any], name: str, what: str) -> dict[str, Any]:
    value = entry.get(name)
    if type(value) is not dict:
        raise AirbyteError(f"{what} has no object field {name}")
    return value


def job_entry(entry: object, what: str, connection_id: str | None = None) -> tuple[int, str]:
    """The ID and the status of a job read in the documented shape of ``JobResponse``, or ``AirbyteError``."""
    if type(entry) is not dict:
        raise AirbyteError(f"{what} gave a job entry that is not an object")
    job = whole(entry, "jobId", what)
    status = text(entry, "status", what)
    if status not in JOB_STATUSES:
        raise AirbyteError(f"{what} gave a job status outside the statuses of the API")
    if connection_id is not None and (text(entry, "connectionId", what) != connection_id or text(entry, "jobType", what) != SYNC):
        raise AirbyteError(f"{what} gave a job that is not a sync of the connection that was asked for")
    return job, status


def job_ids_named(document: Any) -> set[int]:
    """Every job ID that a reply names, at any depth and in any shape, beside an error too: each whole number under a ``jobId`` key."""
    found: set[int] = set()
    stack = [document]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            for key, value in item.items():
                if key == "jobId" and type(value) is int:
                    found.add(value)
                stack.append(value)
        elif isinstance(item, list):
            stack.extend(item)
    return found


def doubt_in(raw: bytes, part: Deadline) -> set[int]:
    """The job IDs in doubt for a whole reply that the client refuses: ``UNSURE_JOB`` when its raw bytes hold an ID-shaped value anywhere (``JOB_SHAPE``,
    by ``wire.holds_id``, which answers yes once the call's deadline has passed) or are not strict JSON of an object, so they could spell an ID in another
    form; else none. No ID is read from it."""
    if wire.holds_id(raw, JOB_SHAPE, lambda: not part.answered()) or strict_object(raw) is None:
        return {UNSURE_JOB}
    return set()


def self_link_only(raw: bytes, method: str, path: str, part: Deadline) -> bool:
    """The owner's named exception (Dec 4 2026: "A"): whether a whole reply to a read of one job (``GET /jobs/<job>``) is strict JSON of an object whose
    only ID-shaped value is the job's own self-link, the text ``/api/public/v1/jobs/<job>`` as one string value of the object, spelled once in its raw bytes
    and with no escape. Any other ID-shaped value, a link that is spelled another way, held twice or held as a key, or a reply to any other call is not."""
    if method != "GET" or JOB_READ.fullmatch(path) is None:
        return False
    own = f"{API_PREFIX}{path}"
    link = json.dumps(own).encode()
    document = strict_object(raw)
    if document is None or raw.count(link) != 1 or own not in string_values(document):
        return False
    return not wire.holds_id(raw.replace(link, b'""'), JOB_SHAPE, lambda: not part.answered())


def string_values(document: Any) -> list[str]:
    """Every string value of a document at any depth, never a key."""
    found: list[str] = []
    stack = [document]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            stack.extend(item.values())
        elif isinstance(item, list):
            stack.extend(item)
        elif isinstance(item, str):
            found.append(item)
    return found


def strict_object(raw: bytes) -> dict[str, Any] | None:
    """The object of a body that is strict JSON of an object in UTF-8 (``strict_json``), or None for any other body."""
    try:
        document = strict_json(raw.decode("utf-8"))
    except ValueError, RecursionError:
        return None
    return document if isinstance(document, dict) else None


def named(objects: list[dict[str, Any]], name: str, what: str) -> dict[str, Any] | None:
    matches = [item for item in objects if item.get("name") == name]
    if len(matches) > 1:
        raise AirbyteError(f"more than one {what} object is named like this tool's own; Airbyte must hold one")
    return matches[0] if matches else None


def route(method: str, path: str) -> str:
    """The label of a call in errors: the method and the route's fixed words, with any other part of the path as ``{id}`` and no query, so that no ID or
    other value that a reply gave reaches an error's text."""
    parts = [part if part in ROUTE_WORDS else "{id}" for part in path.partition("?")[0].strip("/").split("/") if part]
    return f"{method} {'/'.join(parts)}"


class HttpAirbyteApi:
    """One Airbyte server at ``base_url``, which ``check_api_origin`` accepts. ``observer``, when it is set, is given the job IDs that every reply of a call
    names and whether the reply was refused, whatever its status and shape, before the call judges it: the raw copy's evidence gate keeps every one."""

    observer: Callable[[set[int], bool], None] | None = None
    # The job IDs that the last accepted reply named (``job_ids_named``): a listing's caller judges each page by them before the next page is asked for.
    named_last: frozenset[int] = frozenset()

    def __init__(self, base_url: str, client_id: str, client_secret: str, timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS) -> None:
        self.host, self.port = check_api_origin(base_url)
        self.timeout_seconds = timeout_seconds
        self.credentials = {"client_id": client_id, "client_secret": client_secret}
        self.token: str | None = None
        self.workspace: str | None = None

    def send(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], budget: float) -> tuple[int, bytes]:
        """One HTTP exchange on the wire that ends within ``budget`` seconds: the status and the whole body, read by the shared strict reader
        (``scripts.stack.wire``). A caller with no direct route overrides this one method.

        The budget is the socket's timeout, and a watchdog shuts the socket when it passes, so a trickled header cannot hold the exchange. The reader sets the
        socket's timeout to the time that is left before each read of the body and reads the clock after it, so a body that trickles ends at the deadline
        (``wire.WireLate``). A reply that is not whole is ``wire.WireRefused``; no reply is ``wire.WireLost``. No byte of a refused reply is kept.
        A reply whose lines before the body are not whole or do not frame the body exactly under ``scripts/exact_framing.py`` (``CheckedResponse``) is
        ``wire.WireRefused`` too, after its body is read, so every job of the run stays in doubt. A connection whose ``getresponse`` makes no
        ``CheckedResponse`` (a stand-in of a test) is read by the wire reader alone.
        """
        deadline = Deadline(budget)
        connection = http.client.HTTPConnection(self.host, self.port, timeout=budget)
        checked: list[CheckedResponse] = []
        connection.response_class = CheckedResponse.kept_in(checked, budget)
        expired = threading.Event()
        saved: list[socket.socket | None] = [None]

        def keep(sock: socket.socket | None) -> None:
            saved[0] = sock

        def shut() -> None:
            expired.set()
            sock = saved[0] if saved[0] is not None else connection.sock
            if sock is not None:
                with contextlib.suppress(OSError):
                    sock.shutdown(socket.SHUT_RDWR)
                sock.close()

        watchdog = threading.Timer(budget, shut)
        watchdog.daemon = True
        watchdog.start()
        try:
            status, body = wire.exchange(connection, method, target, payload, headers, BODY_LIMIT_BYTES, deadline, keep)
            if checked and not checked[-1].exact:
                raise wire.WireRefused("headers", status)
        except wire.WireRefused as refused:
            if expired.is_set() and not isinstance(refused, wire.WireLate):
                raise wire.WireLate("late", refused.status, came=refused.came) from None
            raise
        except wire.WireLost:
            if expired.is_set():
                raise wire.WireLate("late", came=False) from None
            raise
        finally:
            watchdog.cancel()
            connection.close()
        if expired.is_set():
            raise wire.WireLate("late", status)
        return status, body.encode()

    def exchange(
        self, method: str, path: str, body: Mapping[str, Any] | None, part: Deadline, *, authorized: bool = True
    ) -> tuple[int, dict[str, Any], set[int]]:
        """The one reader of every reply: the status, the document and the job IDs that it names of a whole reply (status 200, exact framing, UTF-8,
        strict JSON of an object), or ``ReplyRefused``, or ``NoReply`` when nothing came back in time. A reply that is not whole, or late, names
        ``UNSURE_JOB`` alone; a whole refused reply names what ``doubt_in`` gives. The request is serialized first and sent only when ``part`` still has time
        left after it: the absolute end is checked at dispatch. Every refused reply's job IDs reach the observer as refused before the call raises."""
        label = route(method, path)
        headers = {"Accept": "application/json"}
        payload = None if body is None else json.dumps(body).encode()
        if body is not None:
            headers["Content-Type"] = "application/json"
        if authorized:
            headers["Authorization"] = f"Bearer {self.token}"
        try:
            status, raw = self.send(method, f"{API_PREFIX}{path}", payload, headers, remaining(part, label))
        except wire.WireLate as late:
            if not late.came:
                raise NoReply(f"{label} did not finish within its deadline") from None
            raise self.refused(LateReply(f"{label} answered after its deadline", late.status, {UNSURE_JOB})) from None
        except wire.WireRefused as refused:
            raise self.refused(ReplyRefused(f"{label} gave a reply that is not whole", refused.status, {UNSURE_JOB})) from None
        except wire.WireLost, TimeoutError:
            raise NoReply(f"{label} could not reach Airbyte or got no reply") from None
        except OSError, http.client.HTTPException:
            raise NoReply(f"{label} could not reach Airbyte") from None
        if not part.answered():
            raise self.refused(LateReply(f"{label} answered after its deadline", status, {UNSURE_JOB})) from None
        if REDIRECT_FIRST <= status < REDIRECT_END:
            raise self.refused(
                ReplyRefused(f"{label} answered with a redirect, which is refused: the credentials go to one address only", status, doubt_in(raw, part))
            )
        if status != OK:
            # A refused token is a 401 that names no job (``doubt_in``), or, to a read of a job, none but the job's own self-link (``self_link_only``):
            # any other body may hide a start that was made.
            doubt = doubt_in(raw, part)
            if status == UNAUTHORIZED and (not doubt or self_link_only(raw, method, path, part)):
                raise self.refused(RefusedToken(f"{label} answered with status {status}, not 200", status, ()))
            raise self.refused(ReplyRefused(f"{label} answered with status {status}, not 200", status, doubt))
        try:
            document = strict_json(raw.decode("utf-8"))
        except ValueError, RecursionError:
            raise self.refused(ReplyRefused(f"{label} gave an answer that is not strict JSON in UTF-8", status, doubt_in(raw, part))) from None
        if not isinstance(document, dict):
            raise self.refused(ReplyRefused(f"{label} gave an answer that is not an object", status, doubt_in(raw, part)))
        return status, document, job_ids_named(document)

    def refused(self, refusal: ReplyRefused) -> ReplyRefused:
        self.observed(set(refusal.named), True)
        return refusal

    def renew_token(self, part: Deadline) -> None:
        """A new access token, from an answer that fits the whole of its declaration (``airbyte.token``). A refused reply keeps the job IDs that it named, as
        refused, and a token reply that names any job ID is no token reply: it puts every job of the run in doubt. A token with a line break or another
        control character makes the HTTP library's header error carry the token's text, so a token that is not of the declared bearer form is refused before
        it is kept or sent."""
        try:
            _, document, named_ids = self.exchange("POST", "/applications/token", self.credentials, part, authorized=False)
        except ReplyRefused as refused:
            if refused.status is not None and REDIRECT_FIRST <= refused.status < REDIRECT_END:
                raise
            raise ReplyRefused(f"POST applications/token was refused or gave no token (status {refused.status})", refused.status, refused.named) from None
        if named_ids:
            raise self.refused(ReplyRefused("POST applications/token named a job", OK, {UNSURE_JOB, *named_ids}))
        token = document.get("access_token")
        if type(token) is str and token and re.fullmatch(AIRBYTE_REPLIES.BEARER_PATTERN, token) is None:
            raise AirbyteError("POST applications/token gave a token that is not of the bearer token form")
        try:
            self.token = str(accepted_answer("airbyte.token", "POST applications/token", document)["access_token"])
        except NotWholeAnswer:
            raise AirbyteError(f"POST applications/token was refused or gave no token (status {OK})") from None

    def call(
        self, method: str, path: str, body: Mapping[str, Any] | None = None, *, deadline: Deadline | None = None, gate: Callable[[], None] | None = None
    ) -> dict[str, Any]:
        """One call with the bearer token, which is fetched on first use and renewed once when the server refuses it. Returns the answer, an object that
        fits the whole of its declaration (``reply_kind``, chosen before anything is sent); any other object is ``NotWholeAnswer``, which reaches the
        observer as refused.

        ``deadline`` is the caller's operation. The call, with its token renewal and its repeat, is a part of it that ends at the client's own limit or at the
        operation's end, whichever is earlier; a call with no operation has the client's own limit. No request is sent once the part has ended, and a reply
        that comes back after it is refused (``LateReply``), whose job IDs the observer gets as refused. ``gate``, for an action, is asked before every send
        of the request, the repeat after a refused token too: it raises to stop the send, so a send that the gate no longer allows is never made.

        Only a whole reply of status 401 whose body is strict JSON of an object and holds no ID-shaped value, or, to a read of a job, none but the job's own
        self-link (``self_link_only``), is a refused token (``RefusedToken``), and the token is renewed once: a second refused token, a reply that is not
        whole or late, whatever its status, or a 401 whose body is anything else, is not repeated, so a start that it may hide stays in doubt and no second
        start is sent.
        """
        kind = reply_kind(method, path)
        label = route(method, path)
        part = Deadline(self.timeout_seconds) if deadline is None else deadline.within(self.timeout_seconds)
        for attempt in (1, 2):
            if self.token is None or attempt == 2:
                self.renew_token(part)
            if gate is not None:
                gate()
            try:
                _, document, named_ids = self.exchange(method, path, body, part)
            except ReplyRefused as refused:
                if isinstance(refused, RefusedToken) and attempt == 1:
                    continue
                raise
            self.named_last = frozenset(named_ids)
            self.observed(named_ids, False)
            try:
                return accepted_answer(kind, label, document, named_ids)
            except NotWholeAnswer as refusal:
                raise self.refused(refusal) from None
        raise AirbyteError(f"{label} was refused twice")

    def observed(self, named_ids: set[int], refused: bool) -> None:
        if self.observer is not None:
            self.observer(named_ids, refused)

    def listing(
        self,
        path: str,
        *,
        deadline: Deadline | None = None,
        seen: list[Any] | None = None,
        check: Callable[[list[dict[str, Any]], frozenset[int]], None] | None = None,
    ) -> list[dict[str, Any]]:
        """Every object of a list call, page by page, by the client's own offset.

        The offset starts at 0 and grows by ``PAGE_SIZE`` after each page, on the same route and with the same filters. Airbyte gives a ``next`` on every
        page that holds objects and clears it only on an empty page (PaginationMapper.getNextOffset), so the list ends at the first empty page, whose
        ``next`` is empty text: ``next`` only shows whether another page exists, and its text is never read, so a link of any form can send neither the
        offset nor the request elsewhere. A page without ``next``, with one that is not text, with objects and an empty ``next`` or empty with a ``next`` is
        not whole, and it refuses the call, as an entry that is not of its declaration and more than ``MAX_PAGES`` pages do. The definitions lists, which are
        not paged and carry no ``next``, are not read by this client. ``deadline`` is the operation of all the pages together: each page is a call inside
        it, and a page is not asked for when none of it is left. ``seen``, when given, gets every row of every page that fits its declaration, before the page
        is judged further: a caller that must keep what a listing named when the listing is refused reads it there, and in the refusal's ``named`` for a
        page that its declaration refuses. ``check``, when given, judges each page before the next one is asked for: it gets every row read so far and the
        job IDs that the page's reply named, and it raises to refuse the listing, so no page is asked for after a page that it refuses.
        """
        label = route("GET", path)
        found: list[dict[str, Any]] = []
        separator = "&" if "?" in path else "?"
        offset = 0
        for _ in range(MAX_PAGES):
            reply = self.call("GET", f"{path}{separator}limit={PAGE_SIZE}&offset={offset}", deadline=deadline)
            data, following = reply["data"], reply["next"]
            if seen is not None:
                seen.extend(data)
            if bool(data) != bool(following):
                raise self.refused(NotWholeAnswer(f"{label} gave a page that is not of the documented form", OK, {UNSURE_JOB, *self.named_last}))
            found += data
            if check is not None:
                check(found, self.named_last)
            if not data:
                return found
            offset += PAGE_SIZE
        raise AirbyteError(f"{label} has more pages than {MAX_PAGES}")

    def workspace_id(self, *, deadline: Deadline | None = None) -> str:
        if self.workspace is None:
            workspaces = self.listing("/workspaces", deadline=deadline)
            if len(workspaces) != 1:
                raise AirbyteError("GET workspaces does not give exactly one workspace")
            self.workspace = text(workspaces[0], "workspaceId", "GET workspaces")
        return self.workspace

    def running_jobs(self, connection_id: str, *, deadline: Deadline | None = None) -> list[int]:
        """The IDs of the sync jobs of the connection that are active (pending, queued or running). Every entry must be a job in the documented shape, and
        the whole listing must name each job once, an ended one too, before any entry is filtered."""
        what = "GET jobs"
        jobs = self.listing(f"/jobs?connectionId={quote(connection_id, safe='')}&jobType={SYNC}", deadline=deadline)
        read = [job_entry(entry, what, connection_id) for entry in jobs]
        if len({job for job, _ in read}) != len(read):
            raise AirbyteError(f"{what} named a job twice, so the listing is not consistent")
        return [job for job, status in read if status in ACTIVE_STATUSES]

    def start_sync(self, connection_id: str, *, deadline: Deadline | None = None) -> tuple[int, str | None]:
        """Start a sync and return the ID of the job and the connection that the answer names, from an answer that is the whole job (``JobResponse``). The
        answer must name the job as a sync of the connection that was asked for: a job of another type or another connection is refused (``ReplyRefused``
        that names the job, so the caller's gate keeps it in doubt).

        Any other answer, one with no job ID, an error beside the job or a status that is missing or outside the set included, is refused, and puts every job
        of the run in doubt: a job may then have started that this tool cannot name, so it cannot cancel it: the message says so.
        """
        try:
            answer = self.call("POST", "/jobs", {"connectionId": connection_id, "jobType": SYNC}, deadline=deadline)
        except NotWholeAnswer as refusal:
            # The refusal reached the observer in ``call``; only its words are changed here. An ID that the answer gave stays in doubt with the others.
            raise NotWholeAnswer(START_NOT_CONFIRMED, OK, refusal.named) from None
        value = int(answer["jobId"])
        if answer.get("jobType") != SYNC or answer.get("connectionId") != connection_id:
            raise self.refused(ReplyRefused(START_OF_ANOTHER, OK, {value, UNSURE_JOB}))
        return value, connection_id

    def job_status(self, job: int, *, deadline: Deadline | None = None, connection_id: str | None = None) -> str:
        """The status of the job, one of ``JOB_STATUSES``, read inside ``deadline`` when it is given. With ``connection_id``, a reply that names another
        connection or a job that is not a sync is refused, so that no status of another job is credited."""
        return self.job_reply(self.call("GET", f"/jobs/{job}", deadline=deadline), f"GET jobs/{job}", job, connection_id)

    def job_reply(self, document: dict[str, Any], what: str, job: int, connection_id: str | None) -> str:
        """The status of a reply about ``job`` whose every identifying field is the job's own (its ID, and with ``connection_id`` its connection and the type
        sync), or ``ReplyRefused`` that names the job and ``UNSURE_JOB``, so the gate keeps every job of the run in doubt."""
        try:
            found, status = job_entry(document, what, connection_id)
        except AirbyteError as wrong:
            # job_entry's message is fixed text that names the call and the field, never a value of the reply.
            raise self.refused(ReplyRefused(str(wrong), OK, {job, UNSURE_JOB})) from None
        if found != job:
            raise self.refused(ReplyRefused(f"{what} gave another job than the one that was asked for", OK, {job, UNSURE_JOB}))
        return status

    def cancel_job(self, job: int, *, deadline: Deadline | None = None, connection_id: str | None = None, gate: Callable[[], None] | None = None) -> None:
        """Cancel the job. ``gate`` is asked before every send of the cancel, the repeat after a refused token too. The answer must be the job itself, of the
        connection ``connection_id`` and the type sync when it is given: any other answer is ``ReplyRefused`` that names the jobs."""
        self.job_reply(self.call("DELETE", f"/jobs/{job}", deadline=deadline, gate=gate), f"DELETE jobs/{job}", job, connection_id)


@operator_command
def main(argv: list[str] | None = None) -> int:
    parser = QuietParser(prog="scripts.ingestion.airbyte_api", description="Check an address that may receive the Airbyte credentials.")
    commands = parser.add_subparsers(dest="command", required=True)
    checker = commands.add_parser("check")
    checker.add_argument("--address", required=True)
    arguments = parser.parse_args(argv)
    try:
        check_api_origin(arguments.address)
    except AirbyteError as error:
        return show_error(error)
    return 0


if __name__ == "__main__":
    sys.exit(main())
