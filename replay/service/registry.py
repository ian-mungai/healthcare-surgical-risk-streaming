"""The calls to Apicurio Registry's core API version 3 that the replay needs, with the standard library.

``register`` puts a format in the registry under its subject. A format that is already registered with the same bytes gives the same version and the same
content ID, so a rerun adds nothing. ``new_version`` adds a version and is refused by the registry's rule when the change is not compatible. The rule is
the registry's one global rule, which ``global_rule`` reads and which the stack's own registry step sets. An answer about a version or an artifact counts only
when it names the group, the artifact and, when the request named one, the version that was asked for (``OTHER_ARTIFACT``). Every call
has one deadline from its start, over the lookup of its address, its connection, its request and the whole reply. An answer counts only when it is whole
under the shared rule of ``scripts/exact_framing.py``, with a body of at most ``BODY_LIMIT_BYTES``. The registry in the project has no sign-in, so no
credential is sent.
"""

from __future__ import annotations

import contextlib
import http.client
import json
import socket
import threading
import time
from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlsplit

from scripts import exact_framing
from scripts.exact_framing import WholeResponse, json_value
from scripts.ingestion.closed import strict_json
from scripts.ingestion.notice import FixedTextError, Refusal, RefusalCoded

DEFAULT_TIMEOUT_SECONDS = 30.0
BODY_LIMIT_BYTES = 4_000_000
ADDRESS_TEXT = (
    "the registry address must be a plain http URL with a host and a port from 0 to 65535 if it has one, such as http://127.0.0.1:8080/apis/registry/v3"
)
RULE_VIOLATION = "RuleViolationException"
ARTIFACT_TYPE = "AVRO"
COMPATIBILITY = "COMPATIBILITY"
# Fixed texts of an answer for another artifact, type or rule: they quote nothing of the answer.
OTHER_ARTIFACT = "the registry's answer names another group, artifact or version than the one that was asked for"
OTHER_TYPE = f"the registry's answer names another artifact type than {ARTIFACT_TYPE}, the one that was asked for"
OTHER_RULE = f"the registry's answer for its {COMPATIBILITY} rule names another rule type"
OK = http.client.OK
NO_CONTENT = http.client.NO_CONTENT


class RegistryError(RefusalCoded, RuntimeError):
    """A call did not complete, or the registry refused it. The message names the call and its status and is fixed text otherwise: no word of the reply
    and never a schema. The registry's own error name stays an attribute (``name``). A command shows only its type name and its closed code."""

    def __init__(self, message: str, *, status: int | None = None, name: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.name = name


class RegistryRefused(RegistryError):
    """The registry's compatibility rule refused a new version."""


class FixedRegistryError(RegistryError, FixedTextError):
    """A registry refusal whose whole text is fixed advice: constants alone. A command shows it."""


def addresses_of(host: str, port: int, ends: float) -> list[Any]:
    """What ``socket.getaddrinfo`` gives for a stream to ``host`` and ``port``, or ``TimeoutError`` when it has not answered by ``ends``, a
    ``time.monotonic`` value. The lookup takes no timeout, so it runs on a thread of its own, which does nothing but the lookup and ends when it does."""
    found: Future[list[Any]] = Future()

    def look_up() -> None:
        try:
            found.set_result(socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM))
        except Exception as error:
            found.set_exception(error)

    threading.Thread(target=look_up, name="registry_address_lookup", daemon=True).start()
    return found.result(timeout=max(0.0, ends - time.monotonic()))


def connected_socket(host: str, port: int, ends: float) -> socket.socket:
    """A socket connected to ``host`` and ``port`` by ``ends``: each address of the lookup in turn, every attempt with only the time that is left when its
    socket is made. Raise ``TimeoutError`` when no time is left, else the error of the last attempt."""
    failure = OSError("the lookup gave no address")
    for family, kind, protocol, _, address in addresses_of(host, port, ends):
        require_time_left(ends)
        try:
            attempt = socket.socket(family, kind, protocol)
        except OSError as error:
            failure = error
            continue
        left = ends - time.monotonic()
        if left <= 0:
            attempt.close()
            raise TimeoutError
        try:
            attempt.settimeout(left)
            attempt.connect(address)
            # As ``http.client`` sets it on a connection that it makes.
            attempt.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError as error:
            failure = error
            attempt.close()
            continue
        return attempt
    raise failure


def whole_reply(response: http.client.HTTPResponse) -> tuple[int, bytes]:
    """The status and the body of a reply under the shared rule for a whole reply, at most ``BODY_LIMIT_BYTES`` long."""
    return exact_framing.whole_reply(response, BODY_LIMIT_BYTES)


def shut_down(wire: list[socket.socket]) -> None:
    """Shut the socket in ``wire``, when there is one, so that a wait on it ends."""
    for held in wire:
        with contextlib.suppress(OSError):
            held.shutdown(socket.SHUT_RDWR)


def require_time_left(ends: float) -> None:
    """Raise ``TimeoutError`` at or after ``ends``, a ``time.monotonic`` value. A shut socket reads as the end of the stream, so the clock decides."""
    if time.monotonic() >= ends:
        raise TimeoutError


@dataclass(frozen=True, slots=True)
class Registered:
    group: str
    artifact_id: str
    version: str
    content_id: int
    global_id: int


class RegistryClient:
    """Calls to one registry. ``base_url`` ends in ``/apis/registry/v3``."""

    def __init__(self, base_url: str, timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS) -> None:
        try:
            parts = urlsplit(base_url)
            port = parts.port
        except ValueError:
            raise FixedRegistryError(ADDRESS_TEXT) from None
        if parts.scheme != "http" or not parts.hostname or parts.query or parts.fragment:
            raise FixedRegistryError(ADDRESS_TEXT)
        self.host = parts.hostname
        self.port = port or 80
        self.prefix = parts.path.rstrip("/")
        self.timeout_seconds = timeout_seconds

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        headers = {"Accept": "application/json", **({"Content-Type": "application/json"} if payload is not None else {})}
        ends = time.monotonic() + self.timeout_seconds
        connection = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_seconds)
        # The socket's timeout bounds each of its waits alone, so a watchdog shuts the socket when the time of the whole call is up. The socket is kept here,
        # because a reply that says ``Connection: close`` clears ``connection.sock`` before its body is read.
        wire: list[socket.socket] = []
        watchdog = threading.Timer(self.timeout_seconds, shut_down, (wire,))
        watchdog.daemon = True
        watchdog.start()
        try:
            # ``connection.connect`` would look the address up with no deadline and give each address the whole timeout.
            connection.sock = connected_socket(self.host, self.port, ends)
            wire.append(connection.sock)
            require_time_left(ends)
            connection.response_class = WholeResponse.within(ends - time.monotonic())
            connection.request(method, target, body=payload, headers=headers)
            # A reply that says ``Connection: close`` holds the socket itself, and the traceback of its refusal would keep it open.
            with connection.getresponse() as response:
                status, answer = whole_reply(response)
        except OSError, http.client.HTTPException:
            require_time_left(ends)
            raise
        finally:
            watchdog.cancel()
            connection.close()
        require_time_left(ends)
        return status, answer

    def request(self, method: str, path: str, body: dict[str, Any] | None = None, *, allowed: tuple[int, ...] = ()) -> tuple[int, Any]:
        """One call. Only a 200, or a status in ``allowed`` (a write that may answer 204 names it there), stands: any other status is an error, a 206,
        another 2xx and a redirect too. So is an answer that would otherwise stand and whose body cannot be read. Returns the status and the decoded answer."""
        label = f"{method} {self.prefix}{path.split('?')[0]}"
        try:
            status, raw = self.send(method, f"{self.prefix}{path}", None if body is None else json.dumps(body).encode())
        except TimeoutError as error:
            raise RegistryError(f"{label} did not finish within {self.timeout_seconds:g} seconds").coded(Refusal.REGISTRY_NO_ANSWER) from error
        except (OSError, http.client.HTTPException) as error:
            raise RegistryError(f"{label} failed: {type(error).__name__}").coded(Refusal.REGISTRY_NO_ANSWER) from error
        try:
            document: Any = strict_json(raw) if raw else None
        except ValueError:
            if status == OK or status in allowed:
                raise RegistryError(f"{label} answered with status {status} and a body that cannot be read", status=status).coded(
                    Refusal.REGISTRY_ANSWER_UNREADABLE
                ) from None
            document = None
        if status != OK and status not in allowed:
            name = json_value(document, str, "name")
            kind = RegistryRefused if name == RULE_VIOLATION else RegistryError
            reason = ": the compatibility rule refused the change" if kind is RegistryRefused else ""
            raise kind(f"{label} was refused with status {status}{reason}", status=status, name=name).coded(Refusal.REGISTRY_REFUSED)
        return status, document

    def artifact_path(self, group: str, artifact_id: str) -> str:
        return f"/groups/{quote(group, safe='')}/artifacts/{quote(artifact_id, safe='')}"

    @staticmethod
    def registered(group: str, artifact_id: str, version: Any, asked: str | None = None) -> Registered:
        """The version that an answer names, which must name ``group`` and ``artifact_id`` and, with ``asked``, that version name (``OTHER_ARTIFACT``), and
        the artifact type ``ARTIFACT_TYPE`` that every registration asks for (``OTHER_TYPE``)."""
        if (json_value(version, str, "groupId"), json_value(version, str, "artifactId")) != (group, artifact_id):
            raise FixedRegistryError(OTHER_ARTIFACT)
        if json_value(version, str, "artifactType") != ARTIFACT_TYPE:
            raise FixedRegistryError(OTHER_TYPE)
        name = json_value(version, str, "version")
        if name is None:
            raise FixedRegistryError("the registry's answer holds no version with a name")
        if asked is not None and name != asked:
            raise FixedRegistryError(OTHER_ARTIFACT)
        content_id, global_id = json_value(version, int, "contentId"), json_value(version, int, "globalId")
        if content_id is None or global_id is None:
            raise FixedRegistryError("the registry's answer holds no version with a content ID and a global ID")
        return Registered(group, artifact_id, name, content_id, global_id)

    def register(self, group: str, artifact_id: str, schema_text: str) -> Registered:
        """Create the artifact with this schema, or find the version that holds exactly these bytes, or add the schema as the next version.

        The request names no version: the registry gives the first one the name 1 and each later one the next name. A name in the request would be refused
        for a changed format, because the registry creates the new version under that name (Apicurio Registry 3.3.5, ``GroupsResourceImpl``).
        """
        body = {
            "artifactId": artifact_id,
            "artifactType": ARTIFACT_TYPE,
            "firstVersion": {"content": {"content": schema_text, "contentType": "application/json"}},
        }
        _, document = self.request("POST", f"/groups/{quote(group, safe='')}/artifacts?ifExists=FIND_OR_CREATE_VERSION", body)
        if (json_value(document, str, "artifact", "groupId"), json_value(document, str, "artifact", "artifactId")) != (group, artifact_id):
            raise FixedRegistryError(OTHER_ARTIFACT)
        if json_value(document, str, "artifact", "artifactType") != ARTIFACT_TYPE:
            raise FixedRegistryError(OTHER_TYPE)
        return self.registered(group, artifact_id, json_value(document, dict, "version"))

    def global_rule(self) -> str | None:
        """The registry's global compatibility rule, or None when it has none. An answer for another rule type is refused (``OTHER_RULE``)."""
        status, document = self.request("GET", f"/admin/rules/{COMPATIBILITY}", allowed=(404,))
        if status == 404:
            return None
        if json_value(document, str, "ruleType") != COMPATIBILITY:
            raise FixedRegistryError(OTHER_RULE, status=status)
        config = json_value(document, str, "config")
        if config is None:
            raise RegistryError(f"GET {self.prefix}/admin/rules/COMPATIBILITY answered with no rule text", status=status).coded(
                Refusal.REGISTRY_ANSWER_UNREADABLE
            )
        return config

    def set_global_rule(self, rule: str) -> None:
        """Set the global compatibility rule. The stack's registry step does this on the host. A test's own registry needs it too."""
        status, _ = self.request("POST", "/admin/rules", {"ruleType": "COMPATIBILITY", "config": rule}, allowed=(409, NO_CONTENT))
        if status == 409:
            self.request("PUT", "/admin/rules/COMPATIBILITY", {"ruleType": "COMPATIBILITY", "config": rule}, allowed=(NO_CONTENT,))

    def new_version(self, group: str, artifact_id: str, version: str, schema_text: str) -> Registered:
        """Add a version. A change that the compatibility rule refuses raises ``RegistryRefused``."""
        body = {"version": version, "content": {"content": schema_text, "contentType": "application/json"}}
        _, document = self.request("POST", self.artifact_path(group, artifact_id) + "/versions", body)
        return self.registered(group, artifact_id, document, version)

    def latest(self, group: str, artifact_id: str) -> Registered | None:
        """The latest version of an artifact, or None when the artifact does not exist."""
        status, document = self.request("GET", self.artifact_path(group, artifact_id) + "/versions/branch=latest", allowed=(404,))
        return None if status == 404 else self.registered(group, artifact_id, document)

    def schema_by_content_id(self, content_id: int) -> str:
        """The schema text that the registry holds under a content ID."""
        label = f"GET {self.prefix}/ids/contentIds/{content_id}"
        try:
            status, raw = self.send("GET", f"{self.prefix}/ids/contentIds/{content_id}", None)
        except TimeoutError as error:
            raise RegistryError(f"{label} did not finish within {self.timeout_seconds:g} seconds").coded(Refusal.REGISTRY_NO_ANSWER) from error
        except (OSError, http.client.HTTPException) as error:
            raise RegistryError(f"{label} failed: {type(error).__name__}").coded(Refusal.REGISTRY_NO_ANSWER) from error
        if status != 200:
            raise RegistryError(f"{label} was refused with status {status}", status=status).coded(Refusal.REGISTRY_REFUSED)
        return raw.decode()
