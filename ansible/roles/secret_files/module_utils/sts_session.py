"""One check of the session that AIStor's STS ``AssumeRole`` gives, shared by the credential helper on the host and the deploy's sign-in check.

Each reader parses the reply as one whole document and gives this check the text of the four fields. The check takes a session only when the access key, the
secret key and the session token have the form of a bearer token (RFC 6750 ``b64token``: no white space and no control character), the expiration is a time
of the form of AWS Query in UTC, and the session ends after the time at which the reply was received, never only after the time at which the call was signed.
The role ``workload_access`` installs this file beside the helper, and the workload users' module imports it as a module utility, so the two paths cannot
differ. Its messages are fixed texts that hold no value of the reply. It uses only the standard library and runs on the host's Python.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, datetime

FIELDS = ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")
VALUE_FORM = re.compile(r"[A-Za-z0-9\-._~+/]+=*")
EXPIRATION_FORM = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.([0-9]{1,9}))?Z")


class SessionError(ValueError):
    """The fields are not a usable session. The message is a fixed text."""


def parse_expiration(text: str) -> datetime | None:
    """The time of an expiration in the form of AWS Query, with or without fractions of a second, or None when it is no such time or no date."""
    match = EXPIRATION_FORM.fullmatch(text)
    if match is None:
        return None
    year, month, day, hour, minute, second = (int(part) for part in match.groups()[:6])
    microsecond = int((match.group(7) or "").ljust(6, "0")[:6])
    try:
        return datetime(year, month, day, hour, minute, second, microsecond, tzinfo=UTC)
    except ValueError:
        return None


def checked_session(fields: Mapping[str, str | None], received_at: datetime) -> dict[str, str]:
    """The four fields of a usable session, or ``SessionError``. ``received_at`` is the time at which the whole reply had been read."""
    session: dict[str, str] = {}
    for name in FIELDS:
        text = fields.get(name)
        if not text:
            raise SessionError("the STS response holds no credentials")
        if (parse_expiration(text) is None) if name == "Expiration" else (VALUE_FORM.fullmatch(text) is None):
            raise SessionError(f"the STS response's {name} is not a valid credential value")
        session[name] = text
    expiration = parse_expiration(session["Expiration"])
    if expiration is None or expiration <= received_at:
        raise SessionError("the STS response's session has already ended")
    return session
