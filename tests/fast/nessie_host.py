"""The one Nessie client of the end-to-end runners for a host whose Nessie port only the host can reach (``HostNessie``), shared by the ingestion runner,
the catalog proof and the Nessie stack runner.

Each call runs the host helper ``NESSIE_SCRIPT`` with the host's own Python: the shared strict reader (``scripts.stack.wire``, sent as its text), with
the reply's lines before its body checked by the exact-framing rule as ``scripts.stack.nessie.FramedResponse`` checks them (``scripts.exact_framing``,
sent as its text and run in its own namespace), against Nessie's port on the host's loopback address, within the time that is left of the call.
The helper writes one of: ``<status>\\njson\\n<the fields that the call reads>``, ``<status>\\ntext`` for a whole reply whose body is not strict JSON
as ``strict_json`` reads it (a field named twice or a number that is not finite is no strict JSON; no word of it), ``refused\\n<a fixed reason>``,
``late`` or ``lost``, and nothing to its standard error. The fields that a call reads are the top-level keys that ``CALLS`` gives its method and path,
each value checked against its form (``FIELDS`` in the helper) with every nested key that is not read dropped, and a commit message cut to the one
``records-manifest`` line that it holds (the only part of a message that a runner reads); a refusal keeps only its ``errorCode`` and, in place of its
message, the one fixed reason of ``KNOWN_REFUSALS`` that the message holds. A value of another form refuses the reply (``reply_form``), and so does a
refusal whose body is JSON of no object: only a whole refusal may become a conflict, a definite outcome, in the client. A call that ``CALLS`` does not
list is never sent. The client reads the answer in those forms only: anything else is no reply.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from pathlib import Path

from scripts import exact_framing
from scripts.ingestion.record_load import MANIFEST_LINE
from scripts.stack import wire
from scripts.stack.nessie import BODY_LIMIT_BYTES, KNOWN_REFUSALS, NessieClient, NessieError, read_status

# The runner's command on the host: the command line, the text on its standard input and its time limit, and the exit code and the standard output alone.
HostCommand = Callable[[list[str], str, float], tuple[int, str]]

NESSIE_DRIVER = r"""
import json
import math

NESSIE_CAP = __CAP__
KNOWN_REFUSALS = __KNOWN__
HASH = re.compile(r"[0-9a-f]{16,64}")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9./_-]{0,255}")
KIND = re.compile(r"[A-Z][A-Z_]{0,63}")
TOKEN = re.compile(r"[\x21-\x7e]{1,1024}")
ELEMENT = re.compile(r"[\x20-\x7e]{1,255}")
MANIFEST_LINE = re.compile(__MANIFEST__, re.MULTILINE)


class NotWhole(Exception):
    pass


def formed(value, form):
    if type(value) is not str or form.fullmatch(value) is None:
        raise NotWhole
    return value


def of_type(kind):
    def check(value):
        if type(value) is not kind:
            raise NotWhole
        return value

    return check


def text(form, empty=False):
    return lambda value: None if empty and value is None else formed(value, form)


def listed(read, empty=False):
    return lambda value: None if empty and value is None else [read(item) for item in of_type(list)(value)]


def pick(fields):
    def read(value):
        found = of_type(dict)(value)
        return {key: check(found[key]) for key, check in fields.items() if key in found}

    return read


def manifest(value):
    found = MANIFEST_LINE.search(of_type(str)(value))
    return found.group(0) if found else ""


REFERENCE = pick({"type": text(KIND), "name": text(NAME), "hash": text(HASH)})
KEY = pick({"elements": listed(text(ELEMENT))})


def branch(value):
    return formed(value, NAME) if type(value) is str else REFERENCE(value)


FIELDS = {
    "defaultBranch": text(NAME), "noAncestorHash": text(HASH), "actualApiVersion": of_type(int), "maxSupportedApiVersion": of_type(int),
    "reference": REFERENCE, "effectiveReference": REFERENCE, "targetBranch": branch, "expectedHash": text(HASH), "references": listed(REFERENCE),
    "hasMore": of_type(bool), "token": text(TOKEN, empty=True), "entries": listed(pick({"type": text(KIND), "name": KEY, "contentId": text(TOKEN)})),
    "addedContents": listed(pick({"key": KEY, "contentId": text(TOKEN)}), empty=True), "resultantTargetHash": text(HASH), "wasApplied": of_type(bool),
    "logEntries": listed(pick({
        "commitMeta": pick({"hash": text(HASH), "message": manifest, "allProperties": pick({"app-id": listed(text(TOKEN))})}),
        "parentCommitHash": text(HASH), "operations": listed(pick({"type": text(KIND), "key": KEY})),
    })),
    "content": pick({"type": text(KIND), "id": text(TOKEN), "snapshotId": of_type(int)}), "errorCode": text(KIND),
}


def project(status, document, keys):
    if status >= 400:
        refusal = of_type(dict)(document)
        found = {}
        if "errorCode" in refusal:
            found["errorCode"] = FIELDS["errorCode"](refusal["errorCode"])
        message = refusal.get("message")
        known = [reason for reason in KNOWN_REFUSALS if type(message) is str and reason in message]
        return {**found, **({"message": known[0]} if known else {})}
    found = of_type(dict)(document)
    return {key: FIELDS[key](found[key]) for key in keys if key in found}


class Until:
    def __init__(self, seconds):
        self.ends = time.monotonic() + seconds

    def budget(self, most=None):
        left = self.ends - time.monotonic()
        return None if left <= 0 else left if most is None else min(left, most)

    def answered(self):
        return time.monotonic() <= self.ends


def unique(pairs):
    if len({name for name, _ in pairs}) != len(pairs):
        raise ValueError
    return dict(pairs)


EXACT = {"__name__": "exact_framing"}
exec(compile(__EXACT__, "exact_framing", "exec"), EXACT)


class FramedResponse(EXACT["WholeResponse"]):
    def begin(self):
        super().begin()
        EXACT["require_exact_framing"](self.status, self.headers)


def no_constant(name):
    raise ValueError


def finite(number):
    value = float(number)
    if not math.isfinite(value):
        raise ValueError
    return value


def answer():
    try:
        seconds = float(sys.argv[2])
        ends = time.monotonic() + seconds
        connection = http.client.HTTPConnection("127.0.0.1", int(sys.argv[1]), timeout=seconds)
        connection.response_class = FramedResponse.ending(ends)
        payload = sys.stdin.read().encode() or None
        headers = {"Accept": "application/json", **({"Content-Type": "application/json"} if payload is not None else {})}
        keys = json.loads(sys.argv[5])
        status, body = exchange(connection, sys.argv[3], sys.argv[4], payload, headers, NESSIE_CAP, Until(seconds))
    except WireLate:
        return 1, "late"
    except WireRefused as refused:
        return 1, "refused\n" + refused.reason
    except Exception:
        return 1, "lost"
    if not body.strip():
        return 0, f"{status}\njson\n"
    try:
        document = json.loads(body, object_pairs_hook=unique, parse_constant=no_constant, parse_float=finite)
    except Exception:
        return 0, f"{status}\ntext"
    try:
        return 0, f"{status}\njson\n" + json.dumps(project(status, document, keys))
    except Exception:
        return 1, "refused\nreply_form"


import sys
import time

code, out = answer()
sys.stdout.write(out)
sys.exit(code)
"""
NESSIE_SCRIPT = wire.source() + NESSIE_DRIVER.replace("__EXACT__", repr(Path(exact_framing.__file__).read_text(encoding="utf-8"))).replace(
    "__CAP__", str(BODY_LIMIT_BYTES)
).replace("__KNOWN__", repr(KNOWN_REFUSALS)).replace("__MANIFEST__", repr(MANIFEST_LINE.pattern))
# Nessie's port on the host's loopback address, where its Compose service publishes it (``compose/services/nessie.yml``).
NESSIE_HOST_PORT = "19120"
# The fixed words of the shared reader's refusals, the only text of a refused reply that the helper's answer may carry.
WIRE_REASONS = frozenset(
    {"two_lengths", "length_and_chunked", "coding", "length_form", "close_delimited", "short", "chunk_framing", "over_cap", "not_utf8", "transport",
     "status_line", "headers"}
)  # fmt: skip
# The fixed reason of the helper for a reply that holds a field that the call reads in another form.
REPLY_FORM = "reply_form"
# Each call of Nessie's API that the runners send through the helper, by its method and its path after the API prefix, with the top-level fields of its
# reply that the client and the runners read. A call that is not listed is never sent.
CALLS = (
    ("GET", re.compile(r"/config"), ("defaultBranch", "noAncestorHash", "actualApiVersion", "maxSupportedApiVersion")),
    ("GET", re.compile(r"/trees"), ("references", "hasMore", "token")),
    ("POST", re.compile(r"/trees"), ("reference",)),
    ("GET", re.compile(r"/trees/[^/]+"), ("reference",)),
    ("PUT", re.compile(r"/trees/[^/]+"), ("reference",)),
    ("DELETE", re.compile(r"/trees/[^/]+"), ("reference",)),
    ("GET", re.compile(r"/trees/[^/]+/entries"), ("entries", "hasMore", "token", "effectiveReference")),
    ("GET", re.compile(r"/trees/[^/]+/contents/[^/]+"), ("content", "effectiveReference")),
    ("GET", re.compile(r"/trees/[^/]+/history"), ("logEntries", "hasMore", "token")),
    ("POST", re.compile(r"/trees/[^/]+/history/commit"), ("targetBranch", "addedContents")),
    ("POST", re.compile(r"/trees/[^/]+/history/merge"), ("targetBranch", "expectedHash", "resultantTargetHash", "wasApplied")),
)
UNLISTED_CALL = "the call is not one that the Nessie host helper reads, so it was not sent"
NESSIE_ANSWER = re.compile(r"(?P<status>[1-5][0-9]{2})\n(?:json\n(?P<body>.*)|text)", re.DOTALL)
# What the client is given for a whole reply whose body is not strict JSON: a fixed text that the client reads as no JSON, and no word of the body.
NOT_JSON = b"a body that is not JSON"


class HostNessie(NessieClient):
    """Nessie's client for a host whose port only the host can reach. ``command`` runs a command on the host (``HostCommand``); ``python`` is the host's
    Python and ``port`` Nessie's port on the host's loopback address."""

    def __init__(self, command: HostCommand, timeout_seconds: float, *, python: str = "python3", port: str = NESSIE_HOST_PORT) -> None:
        super().__init__(f"http://127.0.0.1:{port}/api/v2", timeout_seconds)
        self.command, self.python, self.helper_port = command, python, port

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        """One call of at most the time that is left of the client's call (``call_timeout``), for the helper and the command alike: no call is sent when
        no time is left, and the client refuses a reply that arrives after the call's end."""
        keys = read_fields(method, target[len(self.prefix) :].partition("?")[0] if target.startswith(self.prefix) else "")
        seconds = self.call_timeout()
        code, out = self.command(
            [self.python, "-c", NESSIE_SCRIPT, self.helper_port, f"{max(seconds, 0.001):.3f}", method, target, json.dumps(keys)],
            "" if payload is None else payload.decode(),
            seconds,
        )
        return answer_of(code, out)


def read_fields(method: str, path: str) -> list[str]:
    """The top-level fields of the reply that the call of ``method`` on ``path`` reads, or ``NessieError`` for a call that ``CALLS`` does not list."""
    for listed_method, form, keys in CALLS:
        if method == listed_method and form.fullmatch(path) is not None:
            return list(keys)
    raise NessieError(UNLISTED_CALL)


def answer_of(code: int, out: str) -> tuple[int, bytes]:
    """The reply of one helper answer: its status and its strict JSON (or ``NOT_JSON``), or the reader's refusal, late or lost for any other answer."""
    if code == 0:
        found = NESSIE_ANSWER.fullmatch(out)
        if found is not None and read_status(int(found["status"])):
            return int(found["status"]), NOT_JSON if found["body"] is None else found["body"].encode()
    word, _, reason = out.partition("\n")
    if code == 1 and word == "late" and not reason:
        raise wire.WireLate("late")
    if code == 1 and word == "refused" and (reason in WIRE_REASONS or reason == REPLY_FORM):
        raise wire.WireRefused(reason)
    raise wire.WireLost("no reply came back")
