"""Ansible module: create the raw connection in a running Airbyte where it does not exist, and never change an object that is there.

The document is what ``scripts.ingestion.connection render`` prints: a pinned connector image and tag for the source and for the destination, a source and a
destination, and one connection. The module reads the instance administrator's client credentials from the namespace's secret, asks Airbyte's public API for
a token, and then works in two phases.

The read phase reads every object and sends no write. It lists the workspace's sources, destinations and connections and reads each object that decides the
run, the workspace and the two definitions included, by its own ID, from replies that come whole (class rule A9: each header line in the field form, one
framing, the whole body, chunks with the trailer's empty line, and JSON of one meaning, no key twice and no NaN). Every reply, kubectl's of the auth secret
included, is taken only when the whole of it fits the one declaration of its kind (``REPLIES``, lead rule C11): exactly its fields, each of its type, no
error beside them. The run stops here, before any write, with one fixed notice (``NOTICE``) that names the kind of object to check or remove by hand and
holds no ID, value or path, when Airbyte holds:

- an object of the earlier release's record load (``LEGACY_RECORD_OBJECTS``), in any workspace;
- a destination that writes to AWS (an S3 destination whose ``s3_endpoint`` is missing, empty or an amazonaws.com address, as a read of its ID shows it);
- a source, a destination or a connection of the raw connection's names that a read of its own ID does not show exactly as the deploy makes it: its name, its
  pinned definition, exactly the configuration that the deploy sends (no field more; each secret as Airbyte's mask), and for the connection its two actors,
  no tag, no status reason, the streams of the document and each other setting as the server gives it when none is sent (``CONNECTION_DEFAULTS``);
- a connection of the raw connection's name while its source or destination is missing, or another connection that joins the raw connection's source or
  destination;
- a job of the raw connection that has not ended, as a read of the job's own ID shows it (a list only names the jobs to read);
- two or more objects of one of the raw connection's names;
- anything that a list or a read did not answer whole, or answered 404 for an object that a list shows: then something may exist that the run cannot see;
- sources, destinations or connections that a second read, made before any create, does not show as the first did.

One stale list shows an object that is there as absent, so before any create the sources, destinations and connections are read whole a second time and must
be the same records as in the first read (lead rule C10 c).

The write phase only creates what is missing, in the order source, destination, connection. Each create is one POST whose whole answer must name the new
object by an ID in the documented form, and then a read of that ID must show the object exactly as it was sent. A create whose answer is not whole or not
accepted, or whose read differs, stops the run at once with the fixed notice ``CREATED_NOTICE``, which names the kind of object that may exist: no retry
and no other write follows. After the last create, each kind is listed again, whole and by the same rules, every listed object is read by its own ID and
must be the same record as its row, and each kind must hold exactly one object of its project name, the one that the run took or created, its read equal to
the read that confirmed it; else the run stops with the same notice for that kind. So a second run on the objects as the first made them sends no write.
The module sends no PUT, PATCH or DELETE and cancels no job; an object that differs is the owner's to remove by hand (README.md), and the next deploy creates
it again.

With ``operation: health`` the module makes one read of Airbyte's health call, with no token, and nothing else: only a whole answer whose ``available`` is
true passes.

With ``operation: check`` the module runs only the read phase's checks for objects of the earlier release and AWS destinations, across every workspace, and
writes nothing: the Airbyte role runs it once Airbyte answers.

The module creates no connector definition and updates none. Airbyte 2.5.0 refuses a custom definition for an image that one of its built-in definitions uses
(it answers 409), and its workspace already holds the built-in definition of each pinned image. The module takes the definition of the image by its
``dockerRepository`` (exactly one among the listed definitions) and requires its ``dockerImageTag`` to equal the pinned tag, so the connection runs exactly the
pinned connector version. Airbyte takes the versions from the list inside its own images (``connectorRegistry`` in the role's values.yaml), so they do not
move while the chart stays the same. A listing with none or with several definitions of the image, or one at another tag, is refused with a fixed message
that names no value: the operator upgrades Airbyte or changes the pin.

The source reads the publisher's bucket through the keyless proxy of the host (``publisher_proxy.py``). The pinned connector signs every request and has no
unsigned mode, so it is given the fixed key ``SOURCE_KEY``, which is a constant of the module, is not a secret and opens nothing, and its endpoint is the proxy,
which takes each request without its signature. The document's source credentials must be exactly ``SOURCE_CREDENTIALS`` (the key's field names are not in
it). The destination takes the one static key of AIStor's account for Airbyte, which is never in the document, which holds no ``secret_fields`` and no value at
a key field. The AIStor step placed that key as two root-only files on the host, outside Ansible. The module holds one closed table (``CONNECTOR_KEY_FIELDS``):
for each of the two pinned connectors, the image and the exact two field paths that receive the key ID and the secret. Before any call it checks that the
outgoing configuration differs from the document at exactly those paths and nowhere else. The key is sent once, in the create of the destination. Airbyte
answers every secret field as the mask ``**********``, so no read shows which key a destination holds, and a rotated key reaches Airbyte only when the owner
removes the destination by hand and the next deploy creates it (README.md). Only the host's live sync, a write to AIStor with that key, proves the stored key.

Every exchange with Airbyte has one elapsed deadline, enforced by a timer that shuts the socket down at the deadline, and the whole run has one
(``Budget``), so no exchange and no kubectl call runs past it. The token, the client credentials, the key and every body of a call stay out of every
message: a failed call names its method, its path and its status.

Accepted limit (owner decision, Nov 22 2026): the kill grace of the ``timeout`` program around kubectl is outside the run budget.

The module uses only the standard library and runs on the host's Python.
"""

from __future__ import annotations

import base64
import contextlib
import copy
import functools
import http.client
import json
import math
import socket
import threading
import time
import urllib.parse
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from ansible.module_utils import reply_schema
from ansible.module_utils.airbyte_replies import ENDED_JOB_STATUSES, declarations
from ansible.module_utils.basic import AnsibleModule
from ansible.module_utils.exact_framing import json_value
from ansible.module_utils.http_reply import IncompleteReply, WholeReply, whole_body
from ansible.module_utils.kubernetes_values import BASE64, canonical_base64
from ansible.module_utils.reply_schema import (
    Boolean,
    Choice,
    ListOf,
    Record,
    ReplyError,
    Table,
    Text,
    accepted,
    accepted_json,
    load_json,
)

AUTH_OBJECT = "airbyte-auth-secrets"
ID_FIELD = "instance-admin-client-id"
KEY_FIELD = "instance-admin-client-secret"
LOCAL_ADDRESSES = ("127.0.0.1", "localhost")
KEY_FOLDER = "airbyte"
KEY_FILES = {"access_key_id": "access_key_id", "secret_access_key": "secret_access_key"}
SOURCE_IMAGE = "airbyte/source-s3"
SOURCE_CREDENTIALS = {"auth_type": "iam_user"}
# The pinned source builds every client signed and has no unsigned mode, so it is given this fixed key, which is not a secret and opens nothing: its endpoint is
# the keyless proxy of the publisher's bucket, which takes the request without its signature. The key is a constant of the module and is in no file or document.
SOURCE_KEY = {"aws_access_key_id": "anonymous", "aws_secret_access_key": "anonymous"}
# The type that Airbyte gives a destination of the pinned S3 connector (``destinationType``). The raw connection's destination of any other type is not the one
# that the deploy makes: it stops the run before any connection is written to it.
DESTINATION_TYPE = "s3"
# What a read of an actor answers for each secret field, whatever it holds (Airbyte's SECRETS_MASK).
MASK = "**********"
# The fields that an S3 destination needs to say where and how it writes: the bucket, the path in it, the region and the format.
S3_FIELDS = ("s3_bucket_name", "s3_bucket_path", "s3_bucket_region", "format")
CONNECTOR_KEY_FIELDS: dict[str, dict[str, Any]] = {
    "source": {
        "image": SOURCE_IMAGE,
        "fields": {"credentials.aws_access_key_id": "aws_access_key_id", "credentials.aws_secret_access_key": "aws_secret_access_key"},
    },
    "destination": {
        "image": "airbyte/destination-s3",
        "fields": {"access_key_id": "access_key_id", "secret_access_key": "secret_access_key"},
    },
}
LEGACY_RECORD_OBJECTS: dict[str, tuple[str, ...]] = {
    "connection": ("vitaldb_clinical_data_records", "vitaldb_lab_data_records", "vitaldb_track_list_records"),
    "source": ("vitaldb_clinical_data_source", "vitaldb_lab_data_source", "vitaldb_track_list_source"),
    "destination": ("vitaldb_records_destination",),
}

# Lead rule C11 (a): each reply kind that the module reads is declared once. Airbyte's replies are declared in the shared airbyte_replies, which the raw
# copy's client reads too; kubectl's reply of the auth secret is declared here, as the Kubernetes API prints the Secret and its metadata. A field is optional
# only where its schema does not require it.
AIRBYTE = declarations(reply_schema)
UUID = AIRBYTE.uuid
ITEMS: dict[str, Record] = AIRBYTE.items
AUTH_SECRET = Record(
    required={
        "apiVersion": Choice(("v1",)),
        "kind": Choice(("Secret",)),
        "type": Choice(("Opaque",)),
        "metadata": Record(
            required={"name": Choice((AUTH_OBJECT,)), "namespace": Text(nonempty=True)},
            optional={
                "uid": Text(),
                "resourceVersion": Text(),
                "creationTimestamp": Text(),
                "labels": Table(Text()),
                "annotations": Table(Text()),
                "ownerReferences": ListOf(
                    Record(
                        required={"apiVersion": Text(), "kind": Text(), "name": Text(), "uid": Text()},
                        optional={"controller": Boolean(), "blockOwnerDeletion": Boolean()},
                    )
                ),
            },
        ),
        # Airbyte adds keys of its own to the secret; the module reads the two that it needs.
        "data": Table(Text(pattern=BASE64), required=(ID_FIELD, KEY_FIELD)),
    },
    optional={"immutable": Boolean()},
)
REPLIES: dict[str, Any] = {"airbyte.auth_secret": AUTH_SECRET, **AIRBYTE.replies}
ID_OF: dict[str, str] = {
    "workspace": "workspaceId",
    "source_definition": "id",
    "destination_definition": "id",
    "source": "sourceId",
    "destination": "destinationId",
    "connection": "connectionId",
    "job": "jobId",
}
# What a read of a connection gives for a field that the create does not send (ConnectionCreateMapper and ConnectionReadMapper): no prefix, the default
# namespace format, which a destination namespace does not use, and no change to the schema by itself. notifySchemaChanges and createdAt are the server's own.
CONNECTION_DEFAULTS: dict[str, tuple[str, ...]] = {
    "prefix": ("",),
    "namespaceFormat": ("", "${SOURCE_NAMESPACE}"),
    "nonBreakingSchemaUpdatesBehavior": ("ignore",),
}
# The same for a stream. The cursor and the primary key come from the source's catalog (AirbyteCatalogHelper), and the destination name is the stream's.
STREAM_DEFAULTS: dict[str, Any] = {"namespace": "", "mappers": [], "selectedFields": []}
STREAM_FROM_SOURCE = ("cursorField", "primaryKey")
# Every write that the module makes: a create. It sends no PUT, PATCH or DELETE and cancels no job.
WRITE_CALLS: tuple[tuple[str, str], ...] = (("POST", "source"), ("POST", "destination"), ("POST", "connection"))
ACTORS = ("source", "destination")
KUBECTL_SECONDS = 60
KUBECTL_KILL_SECONDS = 5
TIMED_OUT = (124, 137)
PAGE_SIZE = 100
MAX_PAGES = 1000
DEFINITION_FIELDS = ("dockerRepository", "dockerImageTag")
CONNECTION_FIELDS = ("name", "status", "schedule", "namespaceDefinition", "configurations")
Runner = Callable[[list[str]], "tuple[int, str, str]"]
MANUAL_STEP = 'README.md, "Airbyte objects that the deploy does not change"'
NOTICE = (
    "the deploy stopped before any write to it: Airbyte holds {what}. The deploy creates the raw connection's objects only where none exist and never"
    f" changes one that is there, so check it in Airbyte and remove it by hand ({MANUAL_STEP}), then run the deploy again"
)
CREATED_NOTICE = (
    "the deploy stopped at a create: Airbyte may hold a {kind} that this run created and could not confirm by a whole answer and a read of its ID. Check it"
    f" in Airbyte and remove it by hand ({MANUAL_STEP}), then run the deploy again"
)
# What the notice names for each reason to stop. Each is a kind of object and holds no ID, value or path.
FOUND = {
    "earlier": "an object of the earlier record load",
    "aws": "a destination that writes to AWS and not to AIStor",
    "partial": "a destination with no type, or an S3 destination whose configuration is empty or partial, so the deploy cannot tell where it writes",
    "source": "a source of the raw connection's name that is not exactly the one that the deploy makes",
    "destination": "a destination of the raw connection's name that is not exactly the one that the deploy makes",
    "connection": "a connection of the raw connection's name that is not exactly the one that the deploy makes, or whose source or destination is missing",
    "joined": "another connection that joins the raw connection's source or destination",
    "job": "a job of the raw connection that has not ended",
    "twice": "two or more objects of one of the raw connection's names",
    "unread": "objects that a list or a read did not answer whole, so an object may exist that the deploy cannot see",
    "disagree": "an object that a list and a read of its own ID answer differently, so the deploy cannot tell which is true",
    "changed": "objects that two reads before a create answer differently, so the deploy cannot tell which is absent",
}


class ApiError(RuntimeError):
    """A call or an object is not usable. The message holds a method, a path, a status or an object's name, and never a token, a secret or a body."""


class NotFound(ApiError):
    """A read of one object by its ID answered 404: Airbyte holds no object of that ID."""


class Budget:
    """The time left in the run. Every exchange and every call of another program takes its deadline from it."""

    def __init__(self, seconds: float, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock = clock
        self.deadline = clock() + seconds

    def remaining(self) -> float:
        return self.deadline - self.clock()


class Api:
    """What the plan and the steps need: one call that returns the JSON object of the reply."""

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        raise NotImplementedError


class HttpApi(Api):
    """Calls over plain HTTP to Airbyte's local address only, so the bearer token never leaves the host.

    One exchange (connect, send, read the whole answer) has one deadline: the smaller of ``timeout_seconds`` and the time left in the run's budget. A
    timer shuts the socket down when it expires, so any read that is pending fails at once, however slowly the server sends its headers or its body
    (under ``Connection: close`` too, and in a chunk size line), and an exchange that ended after the deadline is a timeout too."""

    def __init__(
        self,
        base_url: str,
        token: Callable[[], str] | None,
        *,
        timeout_seconds: float,
        budget: Budget | None = None,
        connect: Callable[..., Any] = http.client.HTTPConnection,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        address = urllib.parse.urlsplit(base_url)
        if address.scheme != "http" or address.hostname not in LOCAL_ADDRESSES or address.port is None:
            raise ApiError("the Airbyte address must be http on the host's local address with a port")
        self.host, self.port, self.prefix = address.hostname, address.port, address.path.rstrip("/")
        self.token = token
        self.timeout_seconds = timeout_seconds
        self.budget = budget
        self.connect = connect
        self.clock = clock

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        return parse_reply(method, path, *self.exchange(method, path, body))

    def exchange(self, method: str, path: str, body: dict[str, Any] | None) -> tuple[int, str]:
        """The transport (lead rule C10 a, round 16): one exchange, and its raw status and body text. Nothing of the reply is parsed here."""
        allowed = self.timeout_seconds
        if self.budget is not None:
            left = self.budget.remaining()
            if left <= 0:
                raise ApiError(f"{method} {path} was not made: the run deadline has passed")
            allowed = min(allowed, left)
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if self.token is not None:
            headers["Authorization"] = f"Bearer {self.token()}"
        data = None if body is None else json.dumps(body).encode()
        started = self.clock()
        expired = threading.Event()
        connection = self.connect(self.host, self.port, timeout=allowed)
        connection.response_class = WholeReply.within(allowed)
        # The socket is saved once the connect is made: under Connection: close the HTTP library drops its own reference before the body is read, and the
        # timer must still be able to shut the socket that a pending read waits on.
        saved: list[Any] = [None]

        def stop() -> None:
            expired.set()
            with contextlib.suppress(OSError, AttributeError):
                (saved[0] if saved[0] is not None else connection.sock).shutdown(socket.SHUT_RDWR)

        timer = threading.Timer(allowed, stop)
        timer.daemon = True
        timer.start()
        late = ApiError(f"{method} {path} did not answer within {allowed:g} seconds")
        try:
            # The connect is made first so that a request is never sent after the deadline: a connect that ended late, which the timer could not
            # shut because there was no socket yet, stops here.
            connection.connect()
            sock = saved[0] = getattr(connection, "sock", None)
            if expired.is_set() or self.clock() - started > allowed:
                raise TimeoutError
            connection.request(method, f"{self.prefix}{path}", body=data, headers=headers)
            if sock is not None:
                sock.settimeout(max(allowed - (self.clock() - started), 0.001))
            reply = connection.getresponse()
            status, text = reply.status, whole_body(reply).decode()
        except TimeoutError:
            raise late from None
        except IncompleteReply:
            if expired.is_set():
                raise late from None
            raise ApiError(f"{method} {path} answered a reply that did not come whole") from None
        except (http.client.HTTPException, OSError, UnicodeDecodeError):
            if expired.is_set():
                raise late from None
            raise ApiError(f"{method} {path} could not reach Airbyte") from None
        finally:
            timer.cancel()
            connection.close()
        if expired.is_set() or self.clock() - started > allowed:
            raise late
        return status, text


def parser[Parsed](function: Callable[..., Parsed]) -> Callable[..., Parsed]:
    """Lead rules C10 (a) and C11: the decorator of every parser of a reply (a function named ``parse_*``). Every reply of Airbyte or kubectl is read only by
    a parser,
    and a parser's every error, ``TypeError``, ``ValueError``, ``KeyError`` and the JSON library's included, becomes the fixed notice of a reply that is
    not whole (``unread``), so no error of the library's own and no text of the reply reaches a message. A refusal of the module's own passes as it is."""

    @functools.wraps(function)
    def parse(*arguments: Any, **keywords: Any) -> Parsed:
        try:
            return function(*arguments, **keywords)
        except ApiError:
            raise
        except Exception:
            raise unread("an answer is not in the documented form") from None

    return parse


@parser
def parse_reply(method: str, path: str, status: int, text: str) -> dict[str, Any]:
    """The JSON object of a whole 200 reply, which the declaration of its kind then checks. A 404 of a read is ``NotFound``; any other status, text that
    is not JSON of one meaning and JSON that is not an object are refused with the call and the status, never the text."""
    if method == "GET" and status == http.client.NOT_FOUND:
        raise NotFound(f"{method} {path} answered {status}")
    if status != http.client.OK:
        raise ApiError(f"{method} {path} answered {status}")
    try:
        parsed = load_json(text)
    except ReplyError:
        raise ApiError(f"{method} {path} answered with text that is not JSON of one meaning") from None
    if not isinstance(parsed, dict):
        raise ApiError(f"{method} {path} answered with JSON that is not an object")
    return parsed


@parser
def parse_object(reply: Any) -> dict[str, Any]:
    """The reply of the read phase when it is a JSON object; its caller's parser checks it by its declaration."""
    if not isinstance(reply, dict):
        raise unread("an answer is not a JSON object")
    return reply


def same(left: Any, right: Any) -> bool:
    """Whether two answers are the same record: every field present in either, at every depth, with the same value and the same JSON type (a true is
    never a number, a number never text), and each list item by item in its order."""
    if isinstance(left, dict):
        return isinstance(right, dict) and set(left) == set(right) and all(same(value, right[name]) for name, value in left.items())
    if isinstance(left, list):
        return isinstance(right, list) and len(left) == len(right) and all(same(one, other) for one, other in zip(left, right, strict=True))
    return type(left) is type(right) and bool(left == right)


def unread(reason: str) -> Stopped:
    """The fixed notice for an answer that did not come whole, with the reason: a kind and a field, never an ID, a value or a path."""
    return Stopped(f"{NOTICE.format(what=FOUND['unread'])}. Not whole: {reason}")


def listing(api: Api, path: str, kind: str) -> list[dict[str, Any]]:
    """Every object of a paged list call (workspaces, sources, destinations, connections, jobs), page by page, each by the declaration of its page.
    Each page holds ``data``, a list, and ``next``, text. Airbyte gives a ``next`` on every page that holds objects and clears it only on an empty page
    (airbyte-platform, PaginationMapper.getNextOffset), so the list ends at the first empty page with an empty ``next``. A page without ``next``, with a
    null or another type, with objects and an empty ``next``, or empty with a ``next``, is not whole and stops the run with the fixed notice. A definitions
    list is not paged (``definition_list``)."""
    found: list[dict[str, Any]] = []
    separator = "&" if "?" in path else "?"
    for page in range(MAX_PAGES):
        data = parse_page(api.request("GET", f"{path}{separator}limit={PAGE_SIZE}&offset={page * PAGE_SIZE}"), kind)
        if not data:
            return found
        found += data
    raise unread(f"a list of {kind} objects has more pages than {MAX_PAGES}")


@parser
def parse_page(reply: Any, kind: str) -> list[dict[str, Any]]:
    """The objects of one page of a paged list, by the declaration of that page; an empty list is the last page."""
    try:
        page = accepted(REPLIES[f"airbyte.{kind}s_page"], reply)
    except ReplyError as error:
        raise unread(f"a list of {kind} objects answered, and {error}") from None
    data: list[dict[str, Any]] = page["data"]
    if bool(data) != bool(page["next"]):
        raise unread(f"a list of {kind} objects answered a page whose next does not match it: Airbyte clears next only on an empty page")
    return data


def definition_list(api: Api, workspace: str, kind: str) -> list[dict[str, Any]]:
    """Every definition of one kind (``source`` or ``destination``) that the workspace can use. Airbyte answers this list in one reply: it takes no limit or
    offset, and its reply holds ``data`` alone (DefinitionsResponse sets no next)."""
    return parse_definitions(api.request("GET", f"/workspaces/{workspace}/definitions/{kind}s"), kind)


@parser
def parse_definitions(reply: Any, kind: str) -> list[dict[str, Any]]:
    """The definitions of one reply of the definitions list, by its declaration."""
    try:
        data: list[dict[str, Any]] = accepted(REPLIES[f"airbyte.{kind}_definitions"], reply)["data"]
    except ReplyError as error:
        raise unread(f"a list of {kind}_definition objects answered, and {error}") from None
    return data


def written(api: Api, method: str, path: str, body: dict[str, Any], kind: str) -> dict[str, Any]:
    """Make one write and return its answer, accepted by the same declaration as a read of the kind.

    An answer that fails is an error that names the call. Every write of the module goes through this function (``WRITE_CALLS``).
    """
    try:
        item = parse_written(api.request(method, path, body), kind)
    except ApiError as error:
        raise ApiError(f"{method} {path} answered, and {error}") from None
    return item


@parser
def parse_written(reply: Any, kind: str) -> dict[str, Any]:
    """The answer of a create, by the declaration of its kind."""
    try:
        found: dict[str, Any] = accepted(REPLIES[f"airbyte.{kind}"], reply)
    except ReplyError as error:
        raise ApiError(f"a {kind} in an answer is not whole: {error}") from None
    return found


def check_document(wanted: dict[str, Any]) -> None:
    """Refuse a document that is not in the documented form, that names a key field, or whose configuration already holds a value at a key field."""
    try:
        for part in ("source", "destination"):
            if not all(isinstance(wanted[part][field], dict if field != "name" else str) for field in ("name", "definition", "configuration")):
                raise KeyError(part)
            if set(wanted[part]["definition"]) != set(DEFINITION_FIELDS) or any(
                not isinstance(wanted[part]["definition"][field], str) for field in DEFINITION_FIELDS
            ):
                raise KeyError(part)
        if any(field not in wanted["connection"] for field in CONNECTION_FIELDS):
            raise KeyError("connection")
    except (KeyError, TypeError, AttributeError) as error:
        raise ApiError(f"the document does not hold its {error.args[0] if error.args else 'parts'} in the documented form") from None
    for part in ("source", "destination"):
        if "secret_fields" in wanted[part]:
            raise ApiError(f"the {part} names secret_fields; the module holds the one table of the fields that take the key")
    if wanted["source"]["definition"]["dockerRepository"] != SOURCE_IMAGE:
        raise ApiError("the source is not the pinned connector image that the module knows")
    if wanted["source"]["configuration"].get("credentials") != SOURCE_CREDENTIALS:
        raise ApiError("the source's credentials are not the default ones; the publisher's bucket is read with no key")
    for part, table in CONNECTOR_KEY_FIELDS.items():
        if wanted[part]["definition"]["dockerRepository"] != table["image"]:
            raise ApiError(f"the {part} is not the pinned connector image that the module knows")
        for path in table["fields"]:
            *parents, last = path.split(".")
            node: Any = wanted[part]["configuration"]
            for step in parents:
                node = node.get(step) if isinstance(node, dict) else None
            if not isinstance(node, dict):
                raise ApiError(f"the {part}'s configuration lacks the object that holds a key field")
            if last in node:
                raise ApiError(f"the {part}'s configuration already holds a value at a key field")


def one_workspace(api: Api) -> str:
    workspaces = listing(api, "/workspaces", "workspace")
    if len(workspaces) != 1:
        raise ApiError(f"Airbyte holds {len(workspaces)} workspaces, and the connection needs exactly one")
    return str(read_back(api, "/workspaces", "workspace", workspaces[0])["workspaceId"])


def read_key_files(directory: Path) -> dict[str, str]:
    """The two key files under ``<directory>/airbyte``. A missing or empty file stops the run and is named by its file name, never by a value."""
    values: dict[str, str] = {}
    for name, file_name in KEY_FILES.items():
        try:
            text = (directory / KEY_FOLDER / file_name).read_text().strip()
        except OSError:
            raise ApiError(f"the key file {file_name} cannot be read; the launcher places it before the connection is applied") from None
        if not text:
            raise ApiError(f"the key file {file_name} is empty")
        values[name] = text
    return values


class Stopped(ApiError):
    """The run stops with one of the fixed notices. A caller passes it on as it is, so no path or ID is added to it."""


def stop(what: str) -> Stopped:
    """The fixed notice of the read phase for one reason to stop (``FOUND``)."""
    return Stopped(NOTICE.format(what=FOUND[what]))


class Reads(Api):
    """The API as the read phase uses it: only GET, and a call that fails or a reply that is not whole (a 404 of an object that a list shows included)
    stops the run with the fixed notice, since an object may exist that the run cannot see. An answer that came whole is checked by its caller."""

    def __init__(self, api: Api) -> None:
        self.api = api

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        if method != "GET" or body is not None:
            raise ApiError("the read phase sends no write")
        try:
            return parse_object(self.api.request(method, path))
        except ApiError:
            raise stop("unread") from None


def key_of(kind: str, secrets: Mapping[str, str]) -> Mapping[str, str]:
    """The key that an actor is given: the source's fixed public key, and for the destination the one that the AIStor step placed in the files."""
    return SOURCE_KEY if kind == "source" else secrets


def configured(found: Any, sent: Any, keys: frozenset[str], path: str = "") -> bool:
    """Whether a configuration that a read shows is exactly the one that the deploy sends: the same fields at every depth, each value of the same JSON type
    and equal, and each key field (``keys``, dotted paths) holding Airbyte's mask or the value sent. No field more, one of Airbyte's own included."""
    if path in keys:
        return type(found) is str and found in (MASK, sent)
    if isinstance(sent, dict):
        if type(found) is not dict or set(found) != set(sent):
            return False
        return all(configured(found[name], value, keys, f"{path}.{name}" if path else name) for name, value in sent.items())
    if isinstance(sent, list):
        if type(found) is not list or len(found) != len(sent):
            return False
        return all(configured(left, right, keys, f"{path}[]") for left, right in zip(found, sent, strict=True))
    return type(found) is type(sent) and bool(found == sent)


def read_by_id(api: Api, kind: str, identifier: str, path: str | None = None) -> dict[str, Any]:
    """The object of the kind as a read of its own ID answers it, accepted by its declaration and required to be the object of that ID. ``NotFound`` when
    Airbyte holds no object of the ID."""
    return parse_read(api.request("GET", f"{path or f'/{kind}s'}/{identifier}"), kind, identifier)


@parser
def parse_read(reply: Any, kind: str, identifier: str) -> dict[str, Any]:
    """The answer of a read by ID when it is whole and of that ID."""
    try:
        found: dict[str, Any] = accepted(REPLIES[f"airbyte.{kind}"], reply)
    except ReplyError as error:
        raise unread(f"a read of a {kind} by its ID answered, and {error}") from None
    if str(found[ID_OF[kind]]) != identifier:
        raise unread(f"a read of a {kind} by its ID answered for another {kind}")
    return found


def read_back(api: Api, path: str, kind: str, row: dict[str, Any]) -> dict[str, Any]:
    """Lead rule C11 (d): the object of a list row as a read of its own ID answers it, when the two are the same record (``same``)."""
    found = read_by_id(api, kind, str(row[ID_OF[kind]]), path)
    if not same(found, row):
        raise stop("disagree")
    return found


def read_job(api: Api, job: int) -> dict[str, Any]:
    """The job as a read of its own ID gives it."""
    return parse_job(api.request("GET", f"/jobs/{job}"), job)


@parser
def parse_job(reply: Any, job: int) -> dict[str, Any]:
    """The answer of a read of a job by its number when it is whole and of that job."""
    try:
        found: dict[str, Any] = accepted(REPLIES["airbyte.job"], reply)
    except ReplyError as error:
        raise unread(f"a read of a job by its number answered, and {error}") from None
    if found["jobId"] != job:
        raise unread("a read of a job by its number answered for another job")
    return found


def inject(configuration: dict[str, Any], fields: Mapping[str, str], secrets: Mapping[str, str]) -> dict[str, Any]:
    """A copy of the configuration with each secret put at its path. The document's own configuration is not changed."""
    filled = copy.deepcopy(configuration)
    for path, name in fields.items():
        *parents, last = path.split(".")
        node = filled
        for step in parents:
            node = node[step]
        node[last] = secrets[name]
    return filled


def differences(left: Any, right: Any, prefix: str = "") -> set[str]:
    """The dotted paths at which two configurations differ: a value that differs, and a key that only one of them holds. A list is one value."""
    if isinstance(left, dict) and isinstance(right, dict):
        found: set[str] = set()
        for name in set(left) | set(right):
            path = f"{prefix}.{name}" if prefix else str(name)
            if name not in left or name not in right:
                found.add(path)
            else:
                found |= differences(left[name], right[name], path)
        return found
    return set() if type(left) is type(right) and left == right else {prefix}


def outgoing_configuration(kind: str, wanted: dict[str, Any], secrets: Mapping[str, str]) -> dict[str, Any]:
    """The configuration that is sent for the source or the destination, once it is shown to differ from the document at exactly the key fields of its table."""
    fields = CONNECTOR_KEY_FIELDS[kind]["fields"]
    sent = inject(wanted["configuration"], fields, secrets)
    if differences(wanted["configuration"], sent) != set(fields):
        raise ApiError(f"the outgoing {kind} configuration differs from the document outside the key fields")
    return sent


def built_in(objects: list[dict[str, Any]], wanted: dict[str, Any], kind: str) -> dict[str, Any]:
    """The one definition that Airbyte holds for the pinned image, when its tag is the pinned one. Nothing is created or updated.

    A custom definition cannot be made for an image that a built-in definition uses, so the definition is taken by its ``dockerRepository`` and not by a name.
    None or several of the image, and a tag other than the pin, are refused with a fixed message: it names no image, tag, ID or count.
    """
    matches = [item for item in objects if item["dockerRepository"] == wanted["dockerRepository"]]
    if len(matches) != 1:
        raise ApiError(f"Airbyte does not hold exactly one {kind} definition of the pinned image; the connection needs the one that Airbyte provides")
    if matches[0]["dockerImageTag"] != wanted["dockerImageTag"]:
        raise ApiError(f"the {kind} definition of the pinned image is at another version than the pin; upgrade Airbyte or change the pin")
    return matches[0]


def writes_to_aws(configuration: Mapping[str, Any]) -> bool:
    """Whether an S3 destination writes to AWS: it names a bucket as text and no endpoint, an empty one or an amazonaws.com address. The AIStor destination
    names this host's endpoint. A bucket or an endpoint that is not text shows nothing; ``s3_whole`` stops on it."""
    bucket, endpoint = configuration.get("s3_bucket_name"), configuration.get("s3_endpoint", "")
    if type(bucket) is not str or not bucket or type(endpoint) is not str:
        return False
    return not endpoint.strip() or "amazonaws.com" in endpoint.lower()


def s3_whole(destination: Mapping[str, Any]) -> bool:
    """Whether a destination shows where it writes: it has a type (``destinationType``, text that is not empty, which every destination of the API has); one
    of another type passes, and an S3 destination (of type ``s3``, or whose configuration names an ``s3_`` field) must hold the whole S3 configuration: its
    bucket, path and region as text (the bucket and the path not empty), its format as an object, and its endpoint, when it names one, as text."""
    configuration, kind = destination.get("configuration"), destination.get("destinationType")
    if not isinstance(configuration, Mapping) or type(kind) is not str or not kind.strip():
        return False
    if kind != "s3" and not any(name.startswith("s3_") for name in configuration):
        return True
    bucket, path, region, form = (configuration.get(name) for name in S3_FIELDS)
    texts = all(type(value) is str for value in (bucket, path, region)) and type(configuration.get("s3_endpoint", "")) is str
    return texts and bool(bucket) and bool(path) and isinstance(form, Mapping)


def agreed(api: Api, kind: str, row: dict[str, Any], workspace: str) -> dict[str, Any]:
    """The object of a list row as a read of its own ID answers it, when the two agree (lead rule C7 b): the row is of the listed workspace and the row and
    the read are the same record (``read_back``): every field present in either, each nested field included, with the same values and JSON types."""
    if row["workspaceId"] != workspace:
        raise stop("disagree")
    return read_back(api, f"/{kind}s", kind, row)


def survey(api: Api, workspaces: list[str]) -> dict[str, list[dict[str, Any]]]:
    """Every source, destination and connection of the workspaces as a read of its own ID answers it, when each agrees with its list row, none is an object
    of the earlier record load, every S3 destination shows where it writes (``s3_whole``) and none writes to AWS. Anything else stops the run with the
    fixed notice."""
    found = {
        kind: [agreed(api, kind, row, workspace) for workspace in workspaces for row in listing(api, f"/{kind}s?workspaceIds={workspace}", kind)]
        for kind in LEGACY_RECORD_OBJECTS
    }
    problem = earlier_problem(found)
    if problem:
        raise stop(problem)
    return found


def earlier_problem(found: Mapping[str, list[dict[str, Any]]]) -> str | None:
    """The reason to stop that the sources, destinations and connections give, as ``FOUND`` names it, or None: an object of the earlier record load, a
    destination that writes to AWS, or one that does not show where it writes (``s3_whole``)."""
    if any(item["name"] in LEGACY_RECORD_OBJECTS[kind] for kind, items in found.items() for item in items):
        return "earlier"
    if any(isinstance(item.get("configuration"), Mapping) and writes_to_aws(item["configuration"]) for item in found["destination"]):
        return "aws"
    if not all(s3_whole(item) for item in found["destination"]):
        return "partial"
    return None


def check_earlier(api: Api) -> list[str]:
    """The role's check once Airbyte answers: stop, with no write, while any workspace holds an object of the earlier record load or a destination that
    writes to AWS. It changes nothing, so it returns no change."""
    reads = Reads(api)
    workspaces = [read_back(reads, "/workspaces", "workspace", row) for row in listing(reads, "/workspaces", "workspace")]
    survey(reads, [str(workspace["workspaceId"]) for workspace in workspaces])
    return []


def absent_twice(api: Api, workspace: str, first: Mapping[str, list[dict[str, Any]]]) -> None:
    """Before any create (lead rule C10 c): a second whole read of the sources, destinations and connections (``survey``) must show the records of the first
    one, in any order, so one read alone never makes an object absent. Any difference stops the run with no write."""
    second = survey(api, [workspace])
    for kind, items in first.items():
        before, after = (sorted(rows, key=lambda item: str(item[ID_OF[kind]])) for rows in (items, second[kind]))
        if not same(before, after):
            raise stop("changed")


def one_named(objects: list[dict[str, Any]], name: str) -> dict[str, Any] | None:
    matches = [item for item in objects if item["name"] == name]
    if len(matches) > 1:
        raise stop("twice")
    return matches[0] if matches else None


def actor_is_made(kind: str, found: dict[str, Any], wanted: dict[str, Any], sent: dict[str, Any], definition: str, workspace: str) -> bool:
    """Whether a read of an actor's ID shows it exactly as the deploy makes it: its name, the workspace, the pinned definition, no resource settings and
    exactly the configuration that the deploy sends (``configured``); a destination is of the pinned S3 type (``DESTINATION_TYPE``). An answer masks each
    secret, so a key is compared by its field and its mask."""
    return (
        (kind != "destination" or found["destinationType"] == DESTINATION_TYPE)
        and found["name"] == wanted["name"]
        and found["workspaceId"] == workspace
        and found["definitionId"] == definition
        and not found.get("resourceAllocation")
        and configured(found["configuration"], sent, frozenset(CONNECTOR_KEY_FIELDS[kind]["fields"]))
    )


def stream_is_made(found: dict[str, Any], wanted: dict[str, Any]) -> bool:
    """Whether a read of a stream shows every value that was sent and, for each other field, the value that the server gives a stream that was sent none."""
    if not all(name in found and same(found[name], value) for name, value in wanted.items()):
        return False
    for name, value in found.items():
        if name in wanted or name in STREAM_FROM_SOURCE or (name == "destinationObjectName" and value == wanted["name"]):
            continue
        if name not in STREAM_DEFAULTS or not same(value, STREAM_DEFAULTS[name]):
            return False
    return True


def connection_is_made(found: dict[str, Any], expected: dict[str, Any]) -> bool:
    """Whether a read of the connection's ID shows it exactly as the deploy makes it: every value of the document and the two actors of the raw connection,
    no tag and no status reason, each other setting as the server gives it when none is sent, and the streams of the document alone."""
    if not all(name in found and same(found[name], value) for name, value in expected.items() if name != "configurations"):
        return False
    if found["tags"] or "statusReason" in found or any(name in found and found[name] not in values for name, values in CONNECTION_DEFAULTS.items()):
        return False
    wanted = expected["configurations"]["streams"]
    shown = found["configurations"]
    if set(shown) != {"streams"} or len(shown["streams"]) != len(wanted):
        return False
    return all(stream_is_made(left, right) for left, right in zip(shown["streams"], wanted, strict=True))


def jobs_ended(api: Api, connection_id: str) -> None:
    """Stop unless each job that a list gives for the connection is, as a read of its own ID shows it, a job of that connection that has ended, and the read
    is the same record as the list's row."""
    for job in listing(api, f"/jobs?connectionId={connection_id}", "job"):
        found = read_job(api, job["jobId"])
        if job["connectionId"] != connection_id or found["connectionId"] != connection_id or found["status"] not in ENDED_JOB_STATUSES:
            raise stop("job")
        if not same(found, job):
            raise stop("disagree")


def created(api: Api, kind: str, body: dict[str, Any], made: Callable[[dict[str, Any]], bool]) -> dict[str, Any]:
    """Create one object and return the read of its ID once that read shows it as it was sent. Any failure stops the run with ``CREATED_NOTICE``."""
    try:
        identifier = str(written(api, "POST", f"/{kind}s", body, kind)[ID_OF[kind]])
        found = read_by_id(api, kind, identifier)
    except ApiError:
        raise Stopped(CREATED_NOTICE.format(kind=kind)) from None
    if not made(found):
        raise Stopped(CREATED_NOTICE.format(kind=kind))
    return found


def reconcile(api: Api, wanted: dict[str, Any], secrets: Mapping[str, str]) -> list[str]:
    """Create what the raw connection lacks and return what was created, in order. A run on the objects as the deploy made them returns nothing and writes
    nothing. Every reason to stop is found by reads before the first write. A connection that is there passes only with both its actors, so a run creates
    something only when the connection is missing, and then ``absent_twice`` comes first."""
    check_document(wanted)
    if any(name not in secrets or not secrets[name] for name in KEY_FILES):
        raise ApiError("the access key is not available to the module")
    sent = {kind: outgoing_configuration(kind, wanted[kind], key_of(kind, secrets)) for kind in ACTORS}
    fields = {field: wanted["connection"][field] for field in CONNECTION_FIELDS}
    reads = Reads(api)
    workspace = one_workspace(reads)
    definitions: dict[str, str] = {}
    for kind in ACTORS:
        row = built_in(definition_list(reads, workspace, kind), wanted[kind]["definition"], kind)
        definitions[kind] = str(read_back(reads, f"/workspaces/{workspace}/definitions/{kind}s", f"{kind}_definition", row)["id"])
    found = survey(reads, [workspace])
    current = {kind: one_named(found[kind], wanted[kind]["name"]) for kind in (*ACTORS, "connection")}
    # A connection takes its workspace from its source: the create does not send it, and a read of it must show it.
    shown = {"workspaceId": workspace}
    checks: dict[str, Callable[[dict[str, Any]], bool]] = {
        kind: lambda item, kind=kind: actor_is_made(kind, item, wanted[kind], sent[kind], definitions[kind], workspace) for kind in ACTORS
    }
    # Each object of the raw connection as a read of its ID confirmed it: the one that is there, or the one that this run created.
    confirmed: dict[str, dict[str, Any]] = {}
    ids: dict[str, str] = {}
    for kind in ACTORS:
        actor = current[kind]
        if actor is not None:
            ids[kind], confirmed[kind] = str(actor[ID_OF[kind]]), actor
            if not checks[kind](actor):
                raise stop(kind)
    connection = current["connection"]
    if connection is not None:
        if set(ids) != set(ACTORS):
            raise stop("connection")
        ends = {"sourceId": ids["source"], "destinationId": ids["destination"]}
        confirmed["connection"] = connection
        if not connection_is_made(connection, fields | ends | shown):
            raise stop("connection")
        jobs_ended(reads, str(connection["connectionId"]))
    for item in found["connection"]:
        joins = item["sourceId"] == ids.get("source") or item["destinationId"] == ids.get("destination")
        if joins and (connection is None or item["connectionId"] != connection["connectionId"]):
            raise stop("joined")
    if connection is None:
        absent_twice(reads, workspace, found)
    changes: list[str] = []
    for kind in ACTORS:
        if kind not in ids:
            body = {"name": wanted[kind]["name"], "workspaceId": workspace, "definitionId": definitions[kind], "configuration": sent[kind]}
            confirmed[kind] = created(api, kind, body, checks[kind])
            ids[kind] = str(confirmed[kind][ID_OF[kind]])
            changes.append(kind)
    ends = {"sourceId": ids["source"], "destinationId": ids["destination"]}
    if connection is None:
        confirmed["connection"] = created(api, "connection", fields | ends, lambda item: connection_is_made(item, fields | ends | shown))
        changes.append("connection")
    if changes:
        recount(api, workspace, {kind: (wanted[kind]["name"], confirmed[kind]) for kind in (*ACTORS, "connection")})
    return changes


def recount(api: Api, workspace: str, objects: Mapping[str, tuple[str, dict[str, Any]]]) -> None:
    """After the last create, list each kind again, whole, unfiltered and by the same strict rules, read every listed object by its own ID (lead rule C11 d)
    and stop with ``CREATED_NOTICE`` on any contradiction:

    1. Every listed source, destination and connection, each one that the run did not take or create included, is the same record as a read of its own ID
       (``agreed``), so a list row cannot hide a name, what a connection joins or where a destination writes.
    2. Each kind holds exactly one object of its project name, the one that the run took or created, and its read is the same record as the read that
       confirmed it (``same``). The confirmed read passed the deploy's own check, so the object is exactly as the deploy makes it too.
    3. No ID is listed twice, so no source, destination or connection is shown under two names.
    4. Exactly one connection joins the project's source or destination, as the reads show them: the project connection.
    5. No object of the earlier record load, no destination that writes to AWS and none that does not show where it writes (``earlier_problem``), as the
       reads show them.
    6. Each job that the list gives for the project connection has ended, as a read of its own ID shows it (``jobs_ended``).

    A list that looked whole and left out an object made the run create a second one; this list shows both."""
    reads: dict[str, list[dict[str, Any]]] = {}
    for kind in objects:
        try:
            reads[kind] = [agreed(api, kind, row, workspace) for row in listing(api, f"/{kind}s?workspaceIds={workspace}", kind)]
        except ApiError:
            raise Stopped(CREATED_NOTICE.format(kind=kind)) from None
    for kind, (name, found) in objects.items():
        named = [read for read in reads[kind] if read["name"] == name]
        identifiers = [str(read[ID_OF[kind]]) for read in reads[kind]]
        if len(named) != 1 or not same(found, named[0]) or len(identifiers) != len(set(identifiers)):
            raise Stopped(CREATED_NOTICE.format(kind=kind))
    source, destination = (str(objects[kind][1][ID_OF[kind]]) for kind in ACTORS)
    joined = [read for read in reads["connection"] if str(read["sourceId"]) == source or str(read["destinationId"]) == destination]
    if [str(read["connectionId"]) for read in joined] != [str(objects["connection"][1]["connectionId"])]:
        raise Stopped(CREATED_NOTICE.format(kind="connection"))
    problem = earlier_problem(reads)
    if problem:
        raise Stopped(CREATED_NOTICE.format(kind="destination"))
    try:
        jobs_ended(api, str(objects["connection"][1]["connectionId"]))
    except ApiError:
        raise Stopped(CREATED_NOTICE.format(kind="connection")) from None


def client_credentials(run: Runner, kubectl: list[str], namespace: str, budget: Budget) -> tuple[str, str]:
    """The administrator's client id and secret from the namespace's auth secret.

    The call runs under the ``timeout`` program with the smaller of its own limit and the time left in the run, and carries kubectl's own request
    timeout. A failure of any kind, a timeout included, names the secret and the namespace and never shows the program's text or a value."""
    left = budget.remaining()
    if left <= 0:
        raise ApiError(f"the secret {AUTH_OBJECT} was not read: the run deadline has passed")
    seconds = max(1, math.ceil(min(KUBECTL_SECONDS, left)))
    arguments = ["timeout", f"--kill-after={KUBECTL_KILL_SECONDS}s", f"{seconds}s", *kubectl]
    code, output, _ = run([*arguments, "get", "secret", AUTH_OBJECT, "--namespace", namespace, "--output", "json", f"--request-timeout={seconds}s"])
    if code in TIMED_OUT:
        raise ApiError(f"reading the secret {AUTH_OBJECT} in {namespace} did not finish within {seconds} seconds")
    if code != 0:
        raise ApiError(f"the secret {AUTH_OBJECT} cannot be read in {namespace}")
    try:
        return parse_client_secret(output, namespace)
    except ApiError:
        raise ApiError(f"the secret {AUTH_OBJECT} holds no {ID_FIELD} and {KEY_FIELD} yet; Airbyte writes them when it first starts") from None


@parser
def parse_client_secret(output: str, namespace: str) -> tuple[str, str]:
    """The client id and secret of kubectl's JSON reply of the auth secret, accepted whole by its declaration and of the namespace that was asked for,
    every value of its data as exactly the base64 text that the API prints (the shared ``kubernetes_values``)."""
    document = accepted_json(REPLIES["airbyte.auth_secret"], output)
    if document["metadata"]["namespace"] != namespace:
        raise ValueError("another namespace")
    data = document["data"]
    if not all(map(canonical_base64, data.values())):
        raise ValueError("a value that is not the API's base64")
    values = tuple(base64.b64decode(data[field], validate=True).decode() for field in (ID_FIELD, KEY_FIELD))
    if not all(values):
        raise ValueError("an empty field")
    return values[0], values[1]


def access_token(base_url: str, client_id: str, client_secret: str, timeout_seconds: float, budget: Budget | None = None) -> str:
    return parse_token(
        HttpApi(base_url, None, timeout_seconds=timeout_seconds, budget=budget).request(
            "POST", "/applications/token", {"client_id": client_id, "client_secret": client_secret}
        )
    )


@parser
def parse_token(reply: Any) -> str:
    """The bearer token of the token call's answer (PublicAccessTokenResponse), in the form of RFC 6750."""
    try:
        return str(accepted(REPLIES["airbyte.token"], reply)["access_token"])
    except ReplyError:
        raise ApiError("POST /applications/token answered with a reply that is not the token reply") from None


@parser
def parse_health(reply: Any) -> None:
    """The answer of the health call: ``available`` must be there and true."""
    if json_value(reply, bool, "available") is not True:
        raise ApiError("GET /health answered without available set to true")


def main() -> None:
    module = AnsibleModule(
        argument_spec={
            "operation": {"type": "str", "default": "apply", "choices": ["apply", "check", "health"]},
            "document": {"type": "dict"},
            "base_url": {"type": "str", "default": "http://127.0.0.1:8000/api/public/v1"},
            "namespace": {"type": "str", "default": "airbyte"},
            "kubectl": {"type": "list", "elements": "str", "default": ["k3s", "kubectl"]},
            "timeout_seconds": {"type": "int", "default": 600},
            "run_seconds": {"type": "int", "default": 1800},
            "secrets_directory": {"type": "path"},
        },
        required_if=[("operation", "apply", ["document", "secrets_directory"])],
        supports_check_mode=False,
    )
    params = module.params
    budget = Budget(params["run_seconds"])
    try:
        if params["operation"] == "health":
            parse_health(HttpApi(params["base_url"], None, timeout_seconds=params["timeout_seconds"], budget=budget).request("GET", "/health"))
            module.exit_json(changed=False)
        client_id, client_secret = client_credentials(
            lambda arguments: module.run_command(arguments, check_rc=False), params["kubectl"], params["namespace"], budget
        )
        token = access_token(params["base_url"], client_id, client_secret, params["timeout_seconds"], budget)
        api = HttpApi(params["base_url"], lambda: token, timeout_seconds=params["timeout_seconds"], budget=budget)
        if params["operation"] == "check":
            changes = check_earlier(api)
        else:
            changes = reconcile(api, params["document"], read_key_files(Path(params["secrets_directory"])))
        module.exit_json(changed=bool(changes), changes=changes)
    except ApiError as error:
        module.fail_json(msg=str(error))


if __name__ == "__main__":
    main()
