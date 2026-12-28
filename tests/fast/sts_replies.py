"""Replies of AIStor's STS ``AssumeRole`` for the two parsers that read them: the credential helper and the sign-in check of the workload users' module.

Both must take a reply only when it is a whole document of the documented form whose session has not ended, so both tests read the same replies. Every value
is synthetic.
"""

from __future__ import annotations

from datetime import UTC, datetime

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
NAMESPACE = "https://sts.example/doc/2011-06-15/"
FIELDS = {
    "AccessKeyId": "ASIAEXAMPLE",
    "SecretAccessKey": "example-session-secret",
    "SessionToken": "example-session-token",
    "Expiration": "2026-01-01T13:00:00Z",
}


def reply(fields: dict[str, str] | None = None, *, namespace: str | None = NAMESPACE, credentials: str | None = None) -> str:
    """A reply of the form that the server gives: the credentials in ``AssumeRoleResult``, beside the assumed user and the request's metadata."""
    inner = credentials if credentials is not None else "".join(f"<{name}>{value}</{name}>" for name, value in (FIELDS if fields is None else fields).items())
    space = f' xmlns="{namespace}"' if namespace is not None else ""
    return (
        f"<AssumeRoleResponse{space}><AssumeRoleResult><Credentials>{inner}</Credentials><AssumedRoleUser><Arn></Arn></AssumedRoleUser></AssumeRoleResult>"
        "<ResponseMetadata><RequestId>example-request</RequestId></ResponseMetadata></AssumeRoleResponse>"
    )


def without(name: str) -> dict[str, str]:
    return {key: value for key, value in FIELDS.items() if key != name}


WHOLE = {"with a namespace": reply(), "with no namespace": reply(namespace=None)}
NOT_WHOLE = {
    "cut right after the four fields": reply().split("</Credentials>")[0],
    "cut inside the result": reply().split("</AssumeRoleResult>")[0],
    "cut before its last character": reply()[:-1],
    "empty": "",
    "not XML": "ok",
    "a field missing": reply(without("SessionToken")),
    "a field that is empty": reply(FIELDS | {"SessionToken": ""}),
    "a session token of white space only": reply(FIELDS | {"SessionToken": "   "}),
    "an access key with a space inside": reply(FIELDS | {"AccessKeyId": "ASIA EXAMPLE"}),
    "a secret key that ends with a line break": reply(FIELDS | {"SecretAccessKey": "example-session-secret\n"}),
    "a field twice": reply(credentials="".join(f"<{name}>{value}</{name}>" for name, value in FIELDS.items()) + "<SessionToken>more</SessionToken>"),
    "a field that holds an element": reply(FIELDS | {"SessionToken": "<Part>example</Part>"}),
    "another root": reply().replace("AssumeRoleResponse", "AssumeRoleAnswer"),
    "the credentials outside the result": reply().replace("<AssumeRoleResult>", "").replace("</AssumeRoleResult>", ""),
    "the result twice": reply().replace("<ResponseMetadata>", "<AssumeRoleResult></AssumeRoleResult><ResponseMetadata>"),
    "a document type with an entity": '<!DOCTYPE AssumeRoleResponse [<!ENTITY e "example">]>' + reply(FIELDS | {"SessionToken": "&e;"}),
    "two documents": reply() + reply(),
    "text after the document": reply() + "tail",
    "an expiration that has passed": reply(FIELDS | {"Expiration": "2026-01-01T11:59:59Z"}),
    "an expiration of the present second": reply(FIELDS | {"Expiration": "2026-01-01T12:00:00Z"}),
    "an expiration that is no time": reply(FIELDS | {"Expiration": "soon"}),
}
