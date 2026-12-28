"""A small OpenBao HTTP client for a module that reads or writes one secret: fixed diagnostics only.

Every request of this client carries a secret (a secret ID in a login, a token in a header or a password in a write body), and an answer can repeat what it was
sent. So no failure holds any part of an answer or of the HTTP library's text: each is a fixed message with the name of the call and, where there is one, the
status. A token goes into a header only when it has the form of a token, so a line break cannot add a header or put the token into the library's error.

Each reply is read through the shared rule of a whole HTTP reply (``http_reply``: a header block that ended, one framing, all of the body), and each
answer is taken only when the whole of it fits its one declaration (``REPLIES``, lead rule C11) through the shared strict validator (``reply_schema``):
exactly the fields of OpenBao's answer, each of its type, no key twice and no ``error`` or ``errors`` key beside them. The declarations follow OpenBao 2.7.3,
the pinned release: the answer of every call is ``HTTPResponse`` (sdk/logical/translate_response.go), whose fields are always present (a nil value is
null), with ``HTTPAuth`` for a login, the version metadata of the KV version 2 engine (internal/builtin/logical/kv/path_data.go) for a read and a write,
and ``{"errors": []}`` (sdk/logical/response_util.go, ``RespondError`` with no error) for the 404 of a path that holds no secret.

It uses only the standard library and runs on the host's Python. The address is plain HTTP, as the host's OpenBao listens on its own loopback address.
"""

from __future__ import annotations

import http.client
import json
import re
from typing import Any
from urllib.parse import urlsplit

from ansible.module_utils.http_reply import IncompleteReply, WholeReply, whole_body
from ansible.module_utils.reply_schema import Boolean, Either, Integer, ListOf, Nothing, Record, ReplyError, Table, Text, accepted_json

HTTP_SECONDS = 10
# The characters of OpenBao's tokens and of a bearer token (RFC 6750, b64token), and nothing else.
TOKEN_FORM = re.compile(r"[A-Za-z0-9\-._~+/]+=*")
TEXTS = Either((Nothing(), ListOf(Text())))
# A second factor that is still required (mfa_requirement) means that the login gave no usable token, so only null is declared there.
AUTH = Record(
    required={
        "client_token": Text(pattern=TOKEN_FORM.pattern),
        "accessor": Text(),
        "policies": TEXTS,
        "metadata": Either((Nothing(), Table(Text()))),
        "lease_duration": Integer(minimum=0),
        "renewable": Boolean(),
        "entity_id": Text(),
        "token_type": Text(),
        "orphan": Boolean(),
        "mfa_requirement": Nothing(),
        "num_uses": Integer(minimum=0),
    },
    optional={"token_policies": ListOf(Text()), "identity_policies": ListOf(Text())},
)
VERSION = Record(
    required={
        "version": Integer(minimum=1),
        "created_time": Text(nonempty=True),
        "deletion_time": Text(),
        "destroyed": Boolean(),
        "custom_metadata": Either((Nothing(), Table(Text()))),
    }
)


def answer_of(data: Any, auth: Any) -> Record:
    """OpenBao's answer to a call (HTTPResponse): every field present, no wrapping."""
    return Record(
        required={
            "request_id": Text(),
            "lease_id": Text(),
            "renewable": Boolean(),
            "lease_duration": Integer(minimum=0),
            "data": data,
            "wrap_info": Nothing(),
            "warnings": TEXTS,
            "auth": auth,
        }
    )


REPLIES: dict[str, Any] = {
    "openbao.login": answer_of(Nothing(), AUTH),
    # The secret's own data: the AIStor step stores text values only.
    "openbao.secret": answer_of(Record(required={"data": Table(Text()), "metadata": VERSION}), Nothing()),
    "openbao.written": answer_of(VERSION, Nothing()),
    "openbao.absent": Record(required={"errors": ListOf(Text())}),
}


class OpenBaoError(RuntimeError):
    """A call failed or an answer was not usable. The message never holds a secret, an answer's text or the library's text."""


class OpenBaoClient:
    def __init__(self, address: str) -> None:
        parts = urlsplit(address)
        if parts.scheme != "http" or not parts.hostname:
            raise OpenBaoError("the OpenBao address must be an http address")
        self.host = parts.hostname
        self.port = parts.port or 80

    def call(self, name: str, method: str, path: str, token: str | None = None, body: dict[str, Any] | None = None) -> tuple[int, bytes]:
        """One request. ``name`` is what the caller says in a failure: the call's own name, never a value."""
        if token is not None and TOKEN_FORM.fullmatch(token) is None:
            raise OpenBaoError("the token that OpenBao gave is not a valid token")
        connection = http.client.HTTPConnection(self.host, self.port, timeout=HTTP_SECONDS)
        connection.response_class = WholeReply
        answer = None
        refusal = None
        try:
            connection.request(method, f"/v1/{path}", json.dumps(body) if body is not None else None, {"X-Vault-Token": token} if token else {})
            response = connection.getresponse()
            # The shared rule of a whole reply (http_reply): the header block and the framing before any read of the body, so the body of a refused reply
            # is never read, then all of the body; a refused reply is closed there with its socket.
            raw = whole_body(response)
            answer = (response.status, raw)
        except IncompleteReply as error:
            refusal = str(error)
        except (OSError, http.client.HTTPException):
            answer = None
        finally:
            connection.close()
        if refusal is not None:
            # The shared reader's messages are fixed texts that hold no part of the reply.
            raise OpenBaoError(f"OpenBao gave no answer to the {name} that came whole: {refusal}")
        if answer is None:
            # Raised outside the handler, so the library's text (which can repeat the request) is not chained to the message.
            raise OpenBaoError(f"OpenBao gave no answer to the {name}")
        return answer

    @staticmethod
    def whole(kind: str, raw: bytes) -> Any:
        """The answer, once the whole of it fits the declaration of ``kind``; None for any other answer. Nothing of the answer is kept in an error."""
        try:
            return accepted_json(REPLIES[kind], raw.decode())
        except (ReplyError, UnicodeDecodeError):
            return None

    def login(self, role: str, secret_id: str) -> str:
        status, raw = self.call("login", "POST", "auth/approle/login", body={"role_id": role, "secret_id": secret_id})
        found = self.whole("openbao.login", raw) if status == 200 else None
        if found is None:
            raise OpenBaoError(f"OpenBao refused the login of the role {role} (HTTP {status})")
        return str(found["auth"]["client_token"])

    def read(self, token: str, path: str) -> dict[str, Any] | None:
        """The data of a version 2 secret, or None when OpenBao says by its 404 with no error text that the secret does not exist. A 404 with an error
        text (a path that no mount serves) or in another form, and any other status, is a failure."""
        status, raw = self.call("read of a secret", "GET", path, token)
        if status == 404:
            if self.whole("openbao.absent", raw) != {"errors": []}:
                raise OpenBaoError("OpenBao answered the read of a secret with a 404 that does not say that the secret does not exist")
            return None
        if status != 200:
            raise OpenBaoError(f"OpenBao refused the read of a secret (HTTP {status})")
        found = self.whole("openbao.secret", raw)
        if found is None:
            raise OpenBaoError("OpenBao answered the read of a secret in a form that is not a secret")
        return dict(found["data"]["data"])

    def write(self, token: str, path: str, data: dict[str, Any]) -> None:
        """Write a version 2 secret. The write counts only when its whole answer is the new version (200), or the empty answer of a 204."""
        status, raw = self.call("write of a secret", "POST", path, token, {"data": data})
        if status not in (200, 204):
            raise OpenBaoError(f"OpenBao refused the write of a secret (HTTP {status})")
        written = not raw if status == 204 else self.whole("openbao.written", raw) is not None
        if not written:
            raise OpenBaoError("OpenBao answered the write of a secret in a form that is not a written secret")
