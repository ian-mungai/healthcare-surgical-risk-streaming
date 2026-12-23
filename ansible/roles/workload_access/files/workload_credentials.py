"""Renew each workload's short-lived AIStor credentials on the host.

A systemd timer runs this as root. For each workload in ``/etc/workload_access/workloads.json`` it keeps ``/run/workload_access/<name>/credentials.json``
fresh: it reads the workload's own AIStor user from OpenBao (its own AppRole, whose secret ID is a root-only file), asks AIStor's STS for a session with that
user's key (``AssumeRole``, signed with the key, no other identity) and writes the result in the format of the ``credential_process`` setting of the S3 client
libraries, readable by the workload's group only, with the AIStor address that issued the session and the workload it was made for in the same document.
The session holds the user's policy, so a workload reaches only its own prefixes. It renews a file that is
missing, malformed or within thirty minutes of expiry, so a workload always holds credentials that are valid and never the user's own key. It makes no call
but these two, to OpenBao and to the AIStor address of the configuration. It takes a session only through the check that the deploy's sign-in check uses
too (``sts_session.py``, which the role installs beside this script), against the time at which the reply was read. It uses only the standard library and runs
on the host's Python.
"""

from __future__ import annotations

import hashlib
import hmac
import http.client
import importlib.util
import json
import os
import re
import sys
import urllib.parse
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any
from xml.parsers import expat

CONFIGURATION = Path("/etc/workload_access/workloads.json")
TARGET = Path("/run/workload_access")
RENEW_BEFORE = timedelta(minutes=30)
SESSION_SECONDS = 3600
# The fields of the credential document that bind the session to its issuer and workload. They are written with the session in one file, so a session that
# another writer put in its place (the earlier AWS helper on a rollback) holds none of them and is renewed.
BINDING_FIELDS = ("Issuer", "Workload")
USER_PREFIX = "workload_"
REQUEST_TIMEOUT_SECONDS = 20
CREDENTIAL_FIELDS = ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")
STS_PATH = ("AssumeRoleResponse", "AssumeRoleResult", "Credentials")
# The S3 error codes of a refused session that a message may name. Any other code is not shown: the message gives the HTTP status instead.
REFUSAL_CODES = frozenset({"AccessDenied", "SignatureDoesNotMatch", "Invalid" + "Access" + "KeyId", "InvalidClientTokenId", "ExpiredToken"})
# The form of a credential value that goes into a header or a credential file: the characters of a bearer token (RFC 6750, b64token) and nothing else. A
# control character such as a line break makes the HTTP library's header error carry the value's text. The expiration is a time of its own form: the time of
# AWS Query (ISO 8601 in UTC) with optional fractions of a second.
USER_FORM = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{2,63}")
SECRET_FORM = re.compile(r"[A-Za-z0-9_-]{16,128}")
ENDPOINT_FORM = re.compile(r"([a-z0-9][a-z0-9.-]*|[0-9.]+):([0-9]{2,5})")


class CredentialError(RuntimeError):
    """OpenBao or STS did not return usable credentials. The message never holds a value of an answer or of the library's error."""


def load_session_check() -> ModuleType:
    """The session check shared with the deploy's sign-in check, which the role installs beside this script. It is loaded by its path, because the service
    runs this file by its path and the check is not a package."""
    path = Path(__file__).resolve().parent / "sts_session.py"
    spec = importlib.util.spec_from_file_location("sts_session", path)
    if spec is None or spec.loader is None:
        raise ImportError("sts_session")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


sts_session = load_session_check()
VALUE_FORM: re.Pattern[str] = sts_session.VALUE_FORM
parse_expiration = sts_session.parse_expiration
checked_session = sts_session.checked_session


def received_time() -> datetime:
    """The time at which a reply has been read whole, which decides whether its session is still ahead."""
    return datetime.now(UTC)


def needs_renewal(document: dict[str, Any] | None, now: datetime) -> bool:
    """Whether the stored credentials are missing, malformed or within the renewal window."""
    if not document or any(not document.get(field) for field in CREDENTIAL_FIELDS):
        return True
    expiration = parse_expiration(str(document["Expiration"]))
    return expiration is None or expiration - now < RENEW_BEFORE


def signing_key(secret: str, date: str, region: str, service: str) -> bytes:
    key = ("AWS4" + secret).encode()
    for part in (date, region, service, "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return key


def key_value(key: dict[str, Any], field: str, form: re.Pattern[str]) -> str:
    """The ``field`` of a workload's AIStor key when it is text of the closed form, or ``CredentialError`` that never holds the value."""
    value = key.get(field)
    if not isinstance(value, str) or form.fullmatch(value) is None:
        raise CredentialError(f"the workload's AIStor {field} is not a valid credential value")
    return value


def signed_headers(key: dict[str, Any], region: str, host: str, body: str, now: datetime) -> dict[str, str]:
    """The headers of a Signature Version 4 POST to AIStor's STS, signed with the workload's own key. ``host`` is the address with its port."""
    user = key_value(key, "user", USER_FORM)
    secret = key_value(key, "password", SECRET_FORM)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    headers = {"content-type": "application/x-www-form-urlencoded; charset=utf-8", "host": host, "x-amz-date": stamp}
    names = ";".join(headers)
    canonical = "\n".join(["POST", "/", "", *[f"{name}:{value}" for name, value in headers.items()], "", names, hashlib.sha256(body.encode()).hexdigest()])
    scope = f"{stamp[:8]}/{region}/sts/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    signature = hmac.new(signing_key(secret, stamp[:8], region, "sts"), to_sign.encode(), hashlib.sha256).hexdigest()
    return {
        "Content-Type": headers["content-type"],
        "Host": host,
        "X-Amz-Date": stamp,
        "Authorization": f"AWS4-HMAC-SHA256 Credential={user}/{scope}, SignedHeaders={names}, Signature={signature}",
    }


class Element:
    """One element of a parsed reply: its local name (without the namespace that the server gives it), its elements and its text."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.children: list[Element] = []
        self.text: list[str] = []


class Refused(Exception):
    """A document type or an entity declaration, which a reply of STS never holds: it is refused before any entity is expanded."""


def parsed_reply(body: str) -> Element | None:
    """The root element of a reply that parses to its end as one XML document with no document type and no entity, or None. No part of the reply or of the
    parser's error is kept."""
    parser = expat.ParserCreate(namespace_separator=" ")
    top = Element("")
    stack = [top]

    def start(name: str, _attributes: dict[str, str]) -> None:
        element = Element(name.rpartition(" ")[2])
        stack[-1].children.append(element)
        stack.append(element)

    def end(_name: str) -> None:
        stack.pop()

    def refuse(*_arguments: object) -> None:
        raise Refused

    parser.StartElementHandler = start
    parser.EndElementHandler = end
    parser.CharacterDataHandler = lambda data: stack[-1].text.append(data)
    parser.StartDoctypeDeclHandler = refuse
    parser.EntityDeclHandler = refuse
    try:
        parser.Parse(body, True)
    except (expat.ExpatError, Refused):
        return None
    return top.children[0] if len(top.children) == 1 else None


def sts_credentials(body: str) -> dict[str, str]:
    """The four credential fields of a whole AssumeRole response: the document parses to its end, its root is ``AssumeRoleResponse`` and it holds one
    ``AssumeRoleResult`` with one ``Credentials`` that holds each field once, as text with no element in it."""
    element = parsed_reply(body)
    if element is None or element.name != STS_PATH[0]:
        raise CredentialError("the STS response holds no credentials")
    for name in STS_PATH[1:]:
        found = [child for child in element.children if child.name == name]
        if len(found) != 1:
            raise CredentialError("the STS response holds no credentials")
        element = found[0]
    fields: dict[str, str] = {}
    for name in CREDENTIAL_FIELDS:
        found = [child for child in element.children if child.name == name]
        if len(found) != 1 or found[0].children or not "".join(found[0].text):
            raise CredentialError("the STS response holds no credentials")
        fields[name] = "".join(found[0].text)
    return fields


def credential_document(body: str, received_at: datetime) -> dict[str, Any]:
    """The ``credential_process`` document from a whole STS AssumeRole response whose session passes the shared check at ``received_at``, the time at which
    the reply was read."""
    try:
        session: dict[str, str] = checked_session(sts_credentials(body), received_at)
    except sts_session.SessionError as error:
        raise CredentialError(str(error)) from None
    return {"Version": 1, **session}


def decoded(body: bytes, source: str) -> str:
    """The text of an answer of ``source``, or ``CredentialError`` that holds no part of the answer: the decoding error holds its bytes, so it is left first."""
    try:
        return body.decode()
    except UnicodeDecodeError:
        text = None
    if text is None:
        raise CredentialError(f"{source} answered text that is not UTF-8")
    return text


def json_object(text: str, source: str) -> dict[str, Any]:
    """The JSON object of an answer of ``source``, or ``CredentialError`` that holds no part of the document: the JSON error holds the document."""
    try:
        document = json.loads(text)
    except ValueError:
        document = None
    if not isinstance(document, dict):
        raise CredentialError(f"{source} answered a document that is not a JSON object")
    return document


def openbao_call(address: str, method: str, path: str, token: str | None = None, body: dict[str, Any] | None = None) -> dict[str, Any]:
    """One request to OpenBao's HTTP API, answered by its JSON object. A failure is a fixed message with the status, never a part of an answer."""
    parts = urllib.parse.urlsplit(address)
    if parts.scheme != "http" or not parts.hostname:
        raise CredentialError("the OpenBao address must be an http address")
    if token is not None and VALUE_FORM.fullmatch(token) is None:
        raise CredentialError("OpenBao answered a token that is not a valid token")
    connection = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=REQUEST_TIMEOUT_SECONDS)
    received: tuple[int, bytes] | None = None
    try:
        connection.request(method, f"/v1/{path}", json.dumps(body) if body is not None else None, {"X-Vault-Token": token} if token else {})
        response = connection.getresponse()
        received = (response.status, response.read())
    except (OSError, http.client.HTTPException):
        received = None
    finally:
        connection.close()
    if received is None:
        # Raised outside the handler, so the library's text, which can repeat a part of the reply, is not chained to the message.
        raise CredentialError(f"OpenBao gave no usable answer to {method} {path.split('/')[0]}")
    status, answer = received
    if status != http.client.OK:
        raise CredentialError(f"OpenBao answered {status} for {method} {path.split('/')[0]}")
    return json_object(decoded(answer, "OpenBao"), "OpenBao")


def read_keys(configuration: dict[str, Any], names: list[str]) -> dict[str, dict[str, Any]]:
    """The AIStor key of each named workload, read as the AppRole of the helper. A workload whose entry cannot be read is left out of the result."""
    try:
        secret_id = Path(configuration["secret_id_file"]).read_text().rstrip("\n")
    except OSError as error:
        raise CredentialError(f"the OpenBao secret ID file cannot be read: {error.strerror}") from None
    login = openbao_call(
        configuration["openbao_address"], "POST", "auth/approle/login", body={"role_id": configuration["openbao_role"], "secret_id": secret_id}
    )
    auth = login.get("auth")
    token = auth.get("client_token") if isinstance(auth, dict) else None
    if not isinstance(token, str):
        raise CredentialError("OpenBao answered a login with no token")
    keys: dict[str, dict[str, Any]] = {}
    for name in names:
        try:
            answer = openbao_call(configuration["openbao_address"], "GET", f"secret/data/services/{configuration['openbao_role']}/{name}", token)
        except CredentialError as error:
            sys.stderr.write(f"{name}: {error}\n")
            continue
        outer = answer.get("data")
        inner = outer.get("data") if isinstance(outer, dict) else None
        if isinstance(inner, dict):
            keys[name] = inner
    return keys


def assume_role(configuration: dict[str, Any], key: dict[str, Any], now: datetime) -> dict[str, Any]:
    """The credentials of one session of the workload's AIStor user, from AIStor's STS ``AssumeRole`` signed with that user's key at ``now``. The session is
    checked against the time at which its reply was read, not ``now``."""
    endpoint = str(configuration["endpoint"])
    match = ENDPOINT_FORM.fullmatch(endpoint)
    if match is None:
        raise CredentialError("the AIStor address of the configuration is not a host and a port")
    form = {"Action": "AssumeRole", "Version": "2011-06-15", "DurationSeconds": str(SESSION_SECONDS)}
    body = urllib.parse.urlencode(form)
    connection = http.client.HTTPConnection(match.group(1), int(match.group(2)), timeout=REQUEST_TIMEOUT_SECONDS)
    headers = signed_headers(key, str(configuration["region"]), endpoint, body, now)
    received: tuple[int, bytes] | None = None
    try:
        connection.request("POST", "/", body=body, headers=headers)
        response = connection.getresponse()
        received = (response.status, response.read())
    except (OSError, http.client.HTTPException):
        received = None
    finally:
        connection.close()
    if received is None:
        raise CredentialError("STS gave no usable answer")
    status, body_bytes = received
    text = decoded(body_bytes, "STS")
    if status != http.client.OK:
        code = re.search(r"<Code>([A-Za-z]+)</Code>", text)
        named = code.group(1) if code else None
        # Only a code of the fixed list is named; any other code is a value of the reply, so the message gives the status number instead.
        raise CredentialError(f"STS refused the session: {named}" if named in REFUSAL_CODES else f"STS refused the session with HTTP status {int(status)}")
    return credential_document(text, received_time())


def write_group_file(name: str, group_id: int, filename: str, document: dict[str, Any]) -> None:
    folder = TARGET / name
    folder.mkdir(mode=0o750, parents=True, exist_ok=True)
    os.chown(folder, 0, group_id)
    partial = folder / f"{filename}.partial"
    # A file or link that an earlier run left is removed (a link itself, never what it points to). The new file is created exclusively with its final mode and
    # given to the group through its descriptor: the credentials never go to a file that this run did not create or that other users can read.
    partial.unlink(missing_ok=True)
    descriptor = os.open(partial, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o640)
    try:
        with os.fdopen(descriptor, "w") as handle:
            os.fchown(handle.fileno(), 0, group_id)
            os.fchmod(handle.fileno(), 0o640)
            handle.write(json.dumps(document))
        partial.replace(folder / filename)
    except BaseException:
        partial.unlink(missing_ok=True)
        raise


def binding_of(name: str, configuration: dict[str, Any]) -> dict[str, str]:
    """What a session of ``name`` is bound to: the AIStor address that issued it and the workload it was made for."""
    return dict(zip(BINDING_FIELDS, (str(configuration["endpoint"]), name), strict=True))


def write_credentials(name: str, group_id: int, document: dict[str, Any], configuration: dict[str, Any]) -> None:
    """Write the session with its binding in one document and one rename, so the session and its provenance never part."""
    write_group_file(name, group_id, "credentials.json", document | binding_of(name, configuration))


def is_bound(document: dict[str, Any] | None, name: str, configuration: dict[str, Any]) -> bool:
    """Whether the stored session itself names this configuration's AIStor and this workload. A session that another writer made (the earlier AWS helper,
    before or after a rollback) names neither, so it is not."""
    if document is None:
        return False
    return all(document.get(field) == value for field, value in binding_of(name, configuration).items())


def stored(name: str) -> dict[str, Any] | None:
    path = TARGET / name / "credentials.json"
    try:
        document: dict[str, Any] = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return document


def main() -> int:
    """Renew every workload that needs it and return 1 when one could not be renewed."""
    os.umask(0o027)
    configuration = json.loads(CONFIGURATION.read_text())
    now = datetime.now(UTC)
    due = [
        workload
        for workload in configuration["workloads"]
        for document in [stored(workload["name"])]
        if needs_renewal(document, now) or not is_bound(document, workload["name"], configuration)
    ]
    if not due:
        sys.stdout.write("no workload needs new credentials\n")
        return 0
    try:
        keys = read_keys(configuration, [workload["name"] for workload in due])
    except (CredentialError, OSError) as error:
        sys.stderr.write(f"cannot read the workload keys: {error}\n")
        return 1
    failed = 0
    for workload in due:
        try:
            if workload["name"] not in keys:
                raise CredentialError("OpenBao holds no key of this workload")
            if keys[workload["name"]].get("user") != USER_PREFIX + workload["name"]:
                raise CredentialError("the key that OpenBao holds for this workload belongs to another user")
            write_credentials(workload["name"], int(workload["gid"]), assume_role(configuration, keys[workload["name"]], now), configuration)
            sys.stdout.write(f"renewed: {workload['name']}\n")
        except (CredentialError, OSError) as error:
            failed += 1
            sys.stderr.write(f"{workload['name']}: {error}\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
