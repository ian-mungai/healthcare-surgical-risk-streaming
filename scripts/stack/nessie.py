"""The Nessie operations the project needs, over Nessie's HTTP API version 2 with the standard library.

A batch run writes to a private branch and merges it after its checks pass. A reported run tags the hash of the merged data. A training run reads a reference's
hash. Every call has a deadline. A refusal is an error that carries Nessie's own error code, and a refusal caused by a hash that no longer matches is a
``NessieConflict``. The answers to a read of a reference, to a creation and to a commit are bound to what was asked for: an answer that names another reference,
or another type, is a ``NessieError`` whose message quotes nothing of it; so is the answer to an assignment that names another branch or hash, to a merge
that names another target branch or expected hash, to a deletion that names another reference, type or hash, and a page of a listing or a content that names
another reference than the one that was read, or a content of another ID than the listing named. A paged listing is read to its end (``paged``): every page,
with a bound on their count, and a token that is missing, seen before or not text that a request can carry is refused. A log is read at the head that was
asked for (``log_entries``), as one chain of parents from that head across its pages. Nessie's free edition as deployed here has no sign-in, so the client
sends no credential.

The command line is the deploy's step that gives main its first commit, which every later merge needs. It runs in the code location container, which
reaches Nessie on the Compose network at ``NESSIE_URI``:

``python -m scripts.stack.nessie initialise --namespace surgical_risk``

It checks that the configuration answer holds a default branch and a hash of an empty history, and refuses anything else. The branch is that default
branch: a ``--branch`` that names another one is refused with no word of the reply. It reads the namespace at the exact hash it observed, so an answer that
names another reference, or a listing of entries that is not whole, is refused. It commits the namespace when the history is empty or the head does not hold the
namespace, reads it back at the commit's returned hash, and says ``initialised``. It says ``unchanged`` only when the namespace is already at the head of
the default branch, so a second run changes nothing. Its output and its errors are fixed text: no branch or hash of a reply is in them. The whole command
has one deadline, ``INITIALISE_SECONDS``.

``NessieClient.request`` is the one reader of every reply: a reply is an answer only when its status is 200 (or 204 for a call that is not a GET) and it
is whole. Its lines before the body are checked by the exact-framing rule (``FramedResponse``: a whole header block of field lines with no control byte
that frames the body exactly), and its body by the shared strict wire reader (``scripts.stack.wire``: one framing, read to the end of its
``Content-Length`` or its last chunk, no larger than ``BODY_LIMIT_BYTES``, UTF-8, within the call's deadline). Any other status is a refusal. A
transport error reaches no error text, cause or traceback.
"""

from __future__ import annotations

import http.client
import json
import os
import re
import sys
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlsplit

from scripts.deadline import Deadline
from scripts.exact_framing import WholeResponse, json_absent, json_value, require_exact_framing
from scripts.held_output import advise, show_error
from scripts.ingestion.closed import QuietParser, RepeatedFieldError, strict_json
from scripts.operator_output import operator_command
from scripts.stack import wire

DEFAULT_TIMEOUT_SECONDS = 30.0
# The deadline of the command line's one command: five calls of the client's own limit, the most that ``initialise`` sends.
INITIALISE_SECONDS = 5 * DEFAULT_TIMEOUT_SECONDS
# A reference in a request's path: the label of an error names the route with this fixed word in its place, never a branch or a hash.
REFERENCE_IN_PATH = re.compile(r"^/trees/[^/]+")
NAMESPACE = re.compile(r"[a-z][a-z0-9_]{0,63}")
HASH = re.compile(r"[0-9a-f]{64}")
CONFLICT_STATUS = 409
OK_STATUS = 200
NO_CONTENT_STATUS = 204
PARTIAL_CONTENT = 206
# The refusals of Nessie that a caller tells apart by their reason. A refusal whose message holds one of these phrases is named by the phrase alone, fixed text
# of this module; nothing else of the message is kept.
KNOWN_REFUSALS = ("No common ancestor", "Could not find commit")
CONFLICT_TEXT = "Nessie refused the branch: the reference or its content changed (a conflict)"
BODY_LIMIT_BYTES = 1_000_000
PAGE_SIZE = 100
MAX_PAGES = 1000
REFERENCE_KINDS = ("BRANCH", "TAG")
# Fixed texts of an answer that is not for what was asked: they quote nothing of the answer.
OTHER_REFERENCE = "Nessie's answer names another reference than the one that was asked for"
OTHER_CREATION = "Nessie's answer to a creation names another reference, another type or another hash than the one that was asked for"
OTHER_ASSIGNMENT = "Nessie's answer to an assignment names another branch or another hash than the one that was asked for"
OTHER_PAGE = "Nessie answered a page of a listing or a content whose effective reference is not the type, name and hash that were read"
OTHER_CONTENT = "Nessie answered a content whose ID is not the one that the listing named"
OTHER_MERGE = "Nessie's answer to a merge names another target branch or another expected hash than the ones that were asked for"
OTHER_DELETION = "Nessie's answer to a deletion names another reference, another type or another hash than the one that was asked for"
# Fixed texts of a log that is not the log of the head that was asked for: none names a hash, a token or a value of the reply.
NOT_LOG_PAGE = "Nessie answered a page of a log that holds no list of entries that each name a commit and its parent"
OTHER_LOG = "Nessie answered a log that is not one chain of parents from the head that was asked for"
EMPTY_LOG = "Nessie answered an empty log for a head that is a commit"
REPEATED_KEY = "Nessie's answer holds a key twice in one object"
OTHER_COMMIT = "Nessie's answer to a commit names another reference than the branch of the commit"
PARTIAL_ENTRIES = "Nessie's listing of entries is not whole: a page lacks its entries or holds an entry of another form"
# Fixed texts of a paged listing that is not whole: none names the path, a token or a value of the reply.
PAGE_NOT_LISTED = "Nessie answered a page of a listing that holds no list of objects"
PAGE_END_UNCLEAR = "Nessie answered a page of a listing that does not say with true or false whether more pages follow"
LAST_PAGE_NAMES_NEXT = "Nessie answered a last page of a listing that still names a next page"
NEXT_PAGE_UNNAMED = "Nessie answered a page of a listing that says more pages follow and gives no token"
PAGE_REPEATED = "Nessie answered a page of a listing with a token that was given before: the listing does not advance"
PAGE_NOT_CARRIED = "Nessie answered a page of a listing with a token that is not text that a request can carry"
TOO_MANY_PAGES = f"Nessie's listing has more than {MAX_PAGES} pages"
NOT_FOUND_STATUS = 404
# Nessie's own codes of the refusal that says a reference, or a content key on it, is not there (``ErrorCode`` of its REST API v2).
REFERENCE_NOT_FOUND = "REFERENCE_NOT_FOUND"
CONTENT_NOT_FOUND = "CONTENT_NOT_FOUND"
ADDRESS_TEXT = "the Nessie address must be a plain http URL with a host and a port from 0 to 65535 if it has one, such as http://127.0.0.1:19120/api/v2"


class PlainText(str):
    """The start of an answer body that is not JSON."""


class RepeatedKey(PlainText):
    """A body that names a key twice in one object, at any depth: no answer, and, in a refusal, no error code. It holds no text of the body."""


class NessieError(RuntimeError):
    """A call did not complete or Nessie refused it. The message names the call and never holds a request body. ``whole`` says that the refusal's body is
    strict JSON of an object: only such a refusal is a definite outcome that a caller may choose by its status."""

    def __init__(self, message: str, *, status: int | None = None, error_code: str | None = None, whole: bool = False) -> None:
        super().__init__(message)
        self.status = status
        self.error_code = error_code
        self.whole = whole


class NessieConflict(NessieError):
    """Nessie refused the call because the reference is no longer at the hash the caller expected, or the content changed under it."""


class OtherAnswer(NessieError):
    """Nessie answered for another reference, type, hash, content or log than the one that was asked for. Its message is one of the fixed ``OTHER_`` texts
    (or ``EMPTY_LOG``). A caller that reads a refusal as an absence re-raises this one: an answer for something else proves no absence."""


class PageRefused(NessieError):
    """A page of a log that ``log_entries`` refuses: not a list of whole entries, a token that ``next_token`` refuses or more pages than its bound. Its
    message is fixed text. A call that failed stays a plain ``NessieError``, so a caller can tell a refused page from a failed call."""


@dataclass(frozen=True)
class Initialised:
    """The default branch that ``initialise`` made sure holds the namespace, and whether it had to commit."""

    branch: str
    committed: bool


@dataclass(frozen=True)
class Reference:
    kind: str
    name: str
    hash: str


def absent(error: NessieError, code: str) -> bool:
    """Whether a refusal is Nessie's own word that the thing is not there: status 404 with a whole JSON error body that names ``code``. A 404 whose body is
    not whole JSON, or names another code or none, and every other refusal, is no evidence of absence: the caller treats it as an error."""
    return error.status == NOT_FOUND_STATUS and error.error_code == code


def read_status(status: int) -> bool:
    """Whether an answer of ``status`` is read at all: a whole answer (2xx other than 206) or a refusal (400 and above). A partial answer, a redirect and
    an interim status are no answer. The host helper's client (``tests.fast.nessie_host``) reads by this, and ``NessieClient.request`` then holds every
    answer below 400 to a success of its method: a read to 200 and a write to 200 or 204."""
    return status >= 400 or (200 <= status < 300 and status != PARTIAL_CONTENT)


def reference_from(document: Any) -> Reference:
    kind, name, hash_value = (json_value(document, str, key) for key in ("type", "name", "hash"))
    if kind is None or name is None or hash_value is None or HASH.fullmatch(hash_value) is None:
        raise NessieError("Nessie's answer holds no reference with a type, a name and a hash of 64 lower-case hexadecimal digits")
    return Reference(kind, name, hash_value)


def name_of(entry: Any) -> str | None:
    """The dotted name of an entry of a listing when it names itself by non-empty text elements, else None."""
    elements = json_value(entry, list, "name", "elements")
    if not elements or not all(json_value(item, str) for item in elements):
        return None
    return ".".join(elements)


def answered_reference(document: Any) -> Any:
    """The reference of an answer to a creation or an assignment: the object under ``reference``, or the answer itself when it names none."""
    return json_value(document, dict, "reference") if type(document) is dict and "reference" in document else document


def entry_of(entry: Any) -> tuple[str, list[str]]:
    """The type and the name elements of one entry of a listing of entries: an object with a type and a name of non-empty text elements (``name_of``), read
    only in their exact JSON types. Any other entry is refused (``PARTIAL_ENTRIES``)."""
    kind, elements = json_value(entry, str, "type"), json_value(entry, list, "name", "elements")
    if kind is None or elements is None or name_of(entry) is None:
        raise NessieError(PARTIAL_ENTRIES)
    return kind, elements


def named_reference(document: Any) -> Reference | None:
    """The reference that a page or a content names as its ``effectiveReference``, or None when it names none in the form of a reference."""
    try:
        return reference_from(json_value(document, dict, "effectiveReference"))
    except NessieError:
        return None


def next_token(document: Any, token: str, seen: set[str]) -> str | None:
    """The token of the page after the page ``document``, which was asked with ``token``, or None when it is the last. ``seen`` holds the tokens given
    before, and the new one is added to it.

    A ``hasMore`` that is not a boolean, more pages with no token, a last page that names a token, a token that was given before and a token that is not
    text a request can carry (an unpaired surrogate has no UTF-8 form) are errors of fixed text that names no token: none is taken for the end of a list.
    """
    more = json_value(document, bool, "hasMore")
    if more is False:
        if not json_absent(document, "token"):
            raise NessieError(LAST_PAGE_NAMES_NEXT)
        return None
    if more is None:
        raise NessieError(PAGE_END_UNCLEAR)
    following = json_value(document, str, "token")
    if not following:
        raise NessieError(NEXT_PAGE_UNNAMED)
    if following == token or following in seen:
        raise NessieError(PAGE_REPEATED)
    try:
        following.encode("utf-8")
    except UnicodeEncodeError:
        raise NessieError(PAGE_NOT_CARRIED) from None
    seen.add(following)
    return following


def paged(client: NessieClient, path: str, field: str, query: dict[str, str] | None = None, expected: Reference | None = None) -> list[dict[str, Any]]:
    """Every item of the list ``field`` in an answer that Nessie pages with ``token``, in order. With ``expected``, every page, an empty one included, must name
    exactly that reference as its effective reference: its type, its name and its hash (``OTHER_PAGE``).

    The pinned server's version 2 names its parameters ``max-records`` and ``page-token``. A page that holds no list of objects, a token that ``next_token``
    refuses and more than ``MAX_PAGES`` pages are errors: none is taken for the end of the list. Every error is fixed text that names no path, token or value
    of the reply.
    """
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    token = ""
    for _ in range(MAX_PAGES):
        document = client.request("GET", path, None, {**(query or {}), "max-records": str(PAGE_SIZE), **({"page-token": token} if token else {})})
        page = json_value(document, list, field)
        objects = [] if page is None else [found for item in page if (found := json_value(item, dict)) is not None]
        if page is None or len(objects) != len(page):
            raise NessieError(PAGE_NOT_LISTED)
        if expected is not None and named_reference(document) != expected:
            raise OtherAnswer(OTHER_PAGE)
        items.extend(objects)
        following = next_token(document, token, seen)
        if following is None:
            return items
        token = following
    raise NessieError(TOO_MANY_PAGES)


class LogChain:
    """The commits of a log read from ``head``, checked as one chain: the first is ``head`` and each later one, on its page or the next, is the parent that
    the one before it named. Nessie 0.110.1 names no reference in a log page and reads a continuation from the hash in its token, so the chain is the proof
    that a commit is of this log."""

    def __init__(self, client: NessieClient, head: str) -> None:
        self.client, self.head, self.expected, self.given = client, head, head, False

    def step(self, commit: str, parent: str) -> None:
        """Take the next commit of the log, or ``OTHER_LOG`` when it is not the one that the chain names next."""
        if commit != self.expected:
            raise OtherAnswer(OTHER_LOG)
        self.expected, self.given = parent, True

    def end(self) -> None:
        """Close a log that has no more pages: a log with no commit is whole only when ``head`` is Nessie's hash of an empty history (``EMPTY_LOG``)."""
        if not self.given and json_value(self.client.config(), str, "noAncestorHash") != self.head:
            raise OtherAnswer(EMPTY_LOG)


def log_entries(
    client: NessieClient,
    name: str,
    head: str,
    query: dict[str, str] | None = None,
    *,
    page_size: int = PAGE_SIZE,
    max_pages: int = MAX_PAGES,
    form: Callable[[dict[str, Any]], bool] | None = None,
) -> Iterator[dict[str, Any]]:
    """Each entry of the log of the branch or tag ``name`` from the commit ``head``, newest first, read as ``name@head`` in pages of ``page_size``.

    A page is checked whole before any entry of it is given: a list of entries that each name a commit and a parent hash and that ``form`` takes, when it is
    given (``NOT_LOG_PAGE``), one chain of parents from ``head`` across the pages (``LogChain``, an ``OtherAnswer``) and a token that ``next_token`` takes.
    A page of another form, a token that ``next_token`` refuses and more than ``max_pages`` pages are ``PageRefused``; an empty log of a commit is an
    ``OtherAnswer``. ``query`` adds parameters, such as ``fetch``. Every error is fixed text that names no hash, token or value of the reply.
    """
    path = f"/trees/{quote(f'{name}@{head}', safe='@')}/history"
    chain = LogChain(client, head)
    seen: set[str] = set()
    token = ""
    for _ in range(max_pages):
        document = client.request("GET", path, None, {**(query or {}), "max-records": str(page_size), **({"page-token": token} if token else {})})
        page = json_value(document, list, "logEntries")
        entries = [] if page is None else [found for item in page if (found := json_value(item, dict)) is not None]
        if page is None or len(entries) != len(page):
            raise PageRefused(NOT_LOG_PAGE)
        for entry in entries:
            commit, parent = json_value(entry, str, "commitMeta", "hash"), json_value(entry, str, "parentCommitHash")
            if commit is None or parent is None or HASH.fullmatch(commit) is None or HASH.fullmatch(parent) is None or (form is not None and not form(entry)):
                raise PageRefused(NOT_LOG_PAGE)
            chain.step(commit, parent)
        try:
            following = next_token(document, token, seen)
        except NessieError as error:
            raise PageRefused(str(error)) from None
        if following is None:
            chain.end()
        yield from entries
        if following is None:
            return
        token = following
    raise PageRefused(TOO_MANY_PAGES)


class FramedResponse(WholeResponse):
    """A reply whose header block is whole (``WholeResponse``) and frames its body exactly (``require_exact_framing``: one framing header, and a 1xx, 204 or
    304 with no length but 0 and no coding). The shared wire reader then reads the body by its own rules, so a reply stands only when both rules hold."""

    def begin(self) -> None:
        super().begin()
        require_exact_framing(self.status, self.headers)


def put_namespace(*elements: str) -> dict[str, Any]:
    """The commit operation that creates the namespace with these name elements."""
    return {"type": "PUT", "key": {"elements": list(elements)}, "content": {"type": "NAMESPACE", "elements": list(elements)}}


class NessieClient:
    """Calls to one Nessie server. ``base_url`` ends in ``/api/v2``. Every call ends within ``timeout_seconds``.

    ``deadline`` is the one deadline of the caller's command or run (a client without one has no end of its own); a caller whose run's end was fixed at its
    start passes ``Deadline.at`` of that end, so no call gets a fresh budget from the time that is left. Each call is a part of that deadline that ends
    ``timeout_seconds`` from the call's start or at the command's end, whichever is earlier (``Deadline.within``), and no call is sent, and no transport
    opened, once that part has ended. A reply that arrives after its call's time, or after the command's deadline, is refused, whether or not the caller has
    more time.
    """

    def __init__(
        self,
        base_url: str,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        *,
        deadline: Deadline | None = None,
    ) -> None:
        try:
            parts = urlsplit(base_url)
            port = parts.port
        except ValueError:
            raise NessieError(ADDRESS_TEXT) from None
        if parts.scheme != "http" or not parts.hostname or parts.query or parts.fragment:
            raise NessieError(ADDRESS_TEXT)
        self.host = parts.hostname
        self.port = port or 80
        self.prefix = parts.path.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.deadline = deadline if deadline is not None else Deadline(None)
        self.sending: Deadline | None = None

    def open_call(self) -> Deadline:
        """The deadline of the call that starts now: ``timeout_seconds`` from now or the command's end, whichever is earlier, a part of the command's one
        deadline with its absolute end. Raises ``NessieError`` when the call has no time left, so nothing is sent."""
        call = self.deadline.within(self.timeout_seconds)
        if call.budget() is None:
            raise NessieError("the deadline of the run passed before the call was sent")
        self.sending = call
        return call

    def call_timeout(self) -> float:
        """The seconds that are left of the call that is being sent, for a ``send`` that passes them on. Raises ``NessieError`` when none are left."""
        budget = (self.sending or self.open_call()).budget()
        if budget is None:
            raise NessieError("the deadline of the run passed before the call was sent")
        return budget

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        """One HTTP exchange on the wire: the status and the whole body, read by the shared strict reader (``scripts.stack.wire``) within the time that is
        left of the call. A reply that is not whole is ``wire.WireRefused``; no reply is ``wire.WireLost``. A caller that cannot reach the server directly
        overrides this one method."""
        timeout = self.call_timeout()
        # The reader of the reply's lines ends with the call's part of the deadline (its absolute end on the monotonic clock), so the time that sending
        # took is not given to the reply again; a part on another clock keeps the call's budget from the start of the reply.
        call = self.sending
        reader = FramedResponse.ending(call.ends) if call is not None and call.clock is None else FramedResponse.within(timeout)
        headers = {"Accept": "application/json", **({"Content-Type": "application/json"} if payload is not None else {})}
        connection = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        connection.response_class = reader
        try:
            status, body = wire.exchange(connection, method, target, payload, headers, BODY_LIMIT_BYTES, self.sending)
        finally:
            connection.close()
        return status, body.encode()

    def request(self, method: str, path: str, body: dict[str, Any] | None = None, query: dict[str, str] | None = None) -> Any:
        """One call. ``path`` follows the API prefix. Returns the decoded answer, or None for an answer with no body."""
        target = f"{self.prefix}{path}" + ("?" + "&".join(f"{quote(key)}={quote(value, safe='')}" for key, value in query.items()) if query else "")
        # Fixed words: a reference in the path can be a value of a reply (the default branch, a head hash), so it never reaches an error.
        label = f"{method} {self.prefix}{REFERENCE_IN_PATH.sub('/trees/{reference}', path)}"
        payload = None if body is None else json.dumps(body).encode()
        call = self.open_call()
        try:
            status, raw = self.send(method, target, payload)
        except TimeoutError, wire.WireLate:
            raise NessieError(f"{label} did not finish within {self.timeout_seconds:g} seconds") from None
        except wire.WireRefused as refused:
            if refused.reason == "over_cap":
                # An answer over the cap is never read in part, so a long inventory is never taken for a short one. A refused body is no reply: its status
                # is dropped with it, so no caller reads a 404 of a body it never read as absence (``absent``).
                too_large = f"{label}, an answer larger than {BODY_LIMIT_BYTES} bytes that is not read in part, gave a reply that is not whole: over_cap"
                raise NessieError(too_large) from None
            raise NessieError(f"{label} gave a reply that is not whole: {refused.reason}") from None
        except (OSError, http.client.HTTPException, wire.WireLost) as error:
            # Fixed text: the class name only, and no cause, because a transport error can carry the text of a reply (a status line).
            raise NessieError(f"{label} failed: {type(error).__name__}") from None
        finally:
            self.sending = None
        if not call.answered():
            raise NessieError(f"{label} answered after its deadline")
        try:
            document = self.read(raw.decode("utf-8"))
        except UnicodeDecodeError:
            raise NessieError(f"{label} answered with a body that is not UTF-8") from None
        if status < 400 and isinstance(document, RepeatedKey):
            raise NessieError(REPEATED_KEY)
        # A read stands on a 200 only and a write on a 200 or a 204: a partial answer, another success or a redirect is no answer.
        if status < 400 and status not in (OK_STATUS, *([] if method == "GET" else [NO_CONTENT_STATUS])):
            raise NessieError(f"{label} answered with status {status}, which is no success of a {method}", status=status)
        if status < 400 and isinstance(document, PlainText):
            raise NessieError(f"{label} answered with status {status} and a body that is not JSON")
        if status >= 400:
            code = json_value(document, str, "errorCode")
            message = json_value(document, str, "message")
            known = next((reason for reason in KNOWN_REFUSALS if message is not None and reason in message), None)
            # A conflict is a definite outcome (the name is taken, the branch moved, nothing was done) only from a whole refusal: a body that is strict JSON
            # of an object. Any other 409 may follow a call that was done, so it is an error whose outcome is unresolved.
            kind = NessieConflict if status == CONFLICT_STATUS and isinstance(document, dict) else NessieError
            # The text names the call, the status and at most one fixed reason of KNOWN_REFUSALS: no word of the reply body (its message, its code or a body
            # that is not JSON) reaches it. The code stays an attribute for the caller to choose a fixed outcome by.
            text = f"{label} was refused with status {status}" + (f": {known}" if known else "")
            raise kind(text, status=status, error_code=code if isinstance(code, str) else None, whole=isinstance(document, dict))
        return document

    @staticmethod
    def decode(raw: str | bytes) -> Any:
        """The JSON of an answer, None for an empty one, or ``PlainText`` with the start of a body that is not strict JSON. An object that holds a key twice,
        at any depth, is a ``NessieError`` (``REPEATED_KEY``): the last value is never taken for the answer."""
        document = NessieClient.read(raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw)
        if isinstance(document, RepeatedKey):
            raise NessieError(REPEATED_KEY)
        return document

    @staticmethod
    def read(raw: str) -> Any:
        """The JSON of an answer, None for an empty one, ``RepeatedKey`` for one that names a key twice in one object, or ``PlainText`` with the start of a
        body that is not strict JSON.

        The body is read with the project's strict reader (``strict_json``), which also refuses a number that is not finite. ``request`` raises for a success
        answer that is ``PlainText`` (``RepeatedKey`` too), so a truncated, plain-text or repeated-key success answer is never read as an answer. A refusal
        that names its ``errorCode`` twice, with one value or two, carries no error code and proves nothing, and its error text holds no word of the body.
        """
        if not raw.strip():
            return None
        try:
            return strict_json(raw)
        except RepeatedFieldError:
            return RepeatedKey()
        except ValueError:
            return PlainText(raw[:200])

    def reference(self, name: str) -> Reference:
        """The branch or tag ``name`` with the hash it points to now. An answer that is not a JSON object, or that names another reference or a type that is
        neither a branch nor a tag, is a ``NessieError``: a caller that needs one of the two checks the type."""
        document = self.request("GET", f"/trees/{quote(name, safe='')}")
        if json_value(document, dict) is None:
            raise NessieError("Nessie's reference answer is not an object")
        found = reference_from(json_value(document, dict, "reference"))
        if found.name != name or found.kind not in REFERENCE_KINDS:
            raise OtherAnswer(OTHER_REFERENCE)
        return found

    def config(self) -> dict[str, Any]:
        """The server's configuration: the API versions it serves, its default branch and the hash of an empty history."""
        document = self.request("GET", "/config")
        found = json_value(document, dict)
        if found is None:
            raise NessieError("Nessie's configuration answer is not an object")
        return found

    def has_namespace(self, branch: str, hash_value: str, namespace: str) -> bool:
        """Whether ``branch`` at exactly ``hash_value`` holds a content of the type namespace under this one name, from every page of the listing
        (``listed``)."""
        return any(kind == "NAMESPACE" and elements == [namespace] for kind, elements in self.listed(Reference("BRANCH", branch, hash_value)))

    def listed(self, at: Reference) -> list[tuple[str, list[str]]]:
        """The type and the name elements of every entry of the reference ``at``, from every page (``paged``). The listing is asked as ``name@hash``, and
        every page must name exactly ``at``, its type, its name and its hash, and hold entries of the checked form (``entry_of``)."""
        path = f"/trees/{quote(f'{at.name}@{at.hash}', safe='@')}/entries"
        return [entry_of(entry) for entry in paged(self, path, "entries", expected=at)]

    def listed_ids(self, at: Reference) -> dict[str, str]:
        """The content ID of every entry of the reference ``at`` by its dotted name, from every page of its listing as ``listed`` reads it: each entry must
        name its content ID as text (``PARTIAL_ENTRIES``)."""
        path = f"/trees/{quote(f'{at.name}@{at.hash}', safe='@')}/entries"
        found: dict[str, str] = {}
        for entry in paged(self, path, "entries", expected=at):
            _, elements = entry_of(entry)
            content_id = json_value(entry, str, "contentId")
            if not content_id:
                raise NessieError(PARTIAL_ENTRIES)
            found[".".join(elements)] = content_id
        return found

    def pinned(self, reference: str) -> Reference:
        """The reference that ``reference`` names, a branch or tag name or ``name@hash``: the head of the name, read once, or the name's type at that hash."""
        name, at, hash_value = reference.partition("@")
        found = self.reference(name)
        if not at:
            return found
        if HASH.fullmatch(hash_value) is None:
            raise ValueError("a pinned reference names a hash of 64 lower-case hex digits")
        return Reference(found.kind, name, hash_value)

    def entries(self, name: str) -> list[str]:
        """The content keys of the branch or tag ``name``, as dotted names in order: the head of ``name`` is read once, and every page of its listing must name
        that reference at that hash (``listed``). A listing that is not whole is a ``NessieError``, never an empty list."""
        return sorted(".".join(elements) for _, elements in self.listed(self.reference(name)))

    def content(self, at: Reference, key: str, content_id: str | None = None) -> Any:
        """The content of the dotted ``key`` at the reference ``at``, read as ``name@hash``. The answer must name exactly ``at`` as its effective reference
        (``OTHER_PAGE``) and hold a content object, with ``content_id`` as its ID when it is given (``OTHER_CONTENT``); a refusal, a 404 that names
        ``CONTENT_NOT_FOUND`` too (``absent``), is raised as it is."""
        document = self.request("GET", f"/trees/{quote(f'{at.name}@{at.hash}', safe='@')}/contents/{quote(key, safe='')}")
        if named_reference(document) != at:
            raise OtherAnswer(OTHER_PAGE)
        found = json_value(document, dict, "content")
        if found is None:
            raise NessieError("Nessie's content answer holds no content object")
        if content_id is not None and json_value(found, str, "id") != content_id:
            raise OtherAnswer(OTHER_CONTENT)
        return found

    def commit(self, branch: str, expected_hash: str, message: str, operations: Sequence[dict[str, Any]]) -> Reference:
        """Commit ``operations`` to ``branch``, which must still be at ``expected_hash``. Returns the branch at its new hash."""
        document = self.request(
            "POST",
            f"/trees/{quote(f'{branch}@{expected_hash}', safe='@')}/history/commit",
            {"commitMeta": {"message": message}, "operations": list(operations)},
        )
        moved = reference_from(json_value(document, dict, "targetBranch"))
        if (moved.kind, moved.name) != ("BRANCH", branch):
            raise OtherAnswer(OTHER_COMMIT)
        return moved

    def initialise(self, branch: str | None, namespace: str) -> Initialised:
        """Make sure the head of the default branch holds ``namespace``, and say which branch that is and whether a commit was needed.

        Nessie cannot merge into a branch that has no commit, and an empty commit is refused, so a repository needs one commit before the first merge. The
        configuration answer must name a default branch and give the hash of an empty history, else the call is refused. The branch is that default branch: a
        ``branch`` that names another one is refused. The namespace is read at the exact hash that was observed, and after a commit at the hash that the
        commit returned.
        """
        config = self.config()
        default_branch = json_value(config, str, "defaultBranch")
        empty = json_value(config, str, "noAncestorHash")
        if not default_branch or empty is None or not HASH.fullmatch(empty):
            raise NessieError("Nessie's configuration answer holds no default branch and no hash of an empty history")
        if branch is not None and branch != default_branch:
            # The default branch is a value of the reply, so the text names only the branch that the caller gave.
            raise NessieError(f"the branch {branch} is not Nessie's default branch: the namespace belongs on the default branch")
        head = self.reference(default_branch)
        if head.kind != "BRANCH":
            raise OtherAnswer(OTHER_REFERENCE)
        if head.hash != empty and self.has_namespace(default_branch, head.hash, namespace):
            return Initialised(default_branch, False)
        committed = self.commit(default_branch, head.hash, f"create namespace {namespace}", [put_namespace(namespace)])
        if not HASH.fullmatch(committed.hash) or not self.has_namespace(default_branch, committed.hash, namespace):
            raise NessieError(f"the namespace {namespace} is not at the head of the default branch after its commit")
        return Initialised(default_branch, True)

    def create_branch(self, name: str, from_name: str = "main") -> Reference:
        """Create the branch ``name`` at the hash that ``from_name`` has now. A branch of that name that exists is a conflict."""
        source = self.reference(from_name)
        return self.create_reference("BRANCH", name, source)

    def create_tag(self, name: str, hash_value: str, from_name: str = "main") -> Reference:
        """Create the tag ``name`` on the exact hash ``hash_value``, which must be in the history of ``from_name``."""
        return self.create_reference("TAG", name, Reference("BRANCH", from_name, hash_value))

    def create_reference(self, kind: str, name: str, source: Reference) -> Reference:
        document = self.request("POST", "/trees", {"type": source.kind, "name": source.name, "hash": source.hash}, {"name": name, "type": kind})
        if json_value(document, dict) is None:
            raise NessieError("Nessie's answer to a reference creation is not an object")
        made = reference_from(answered_reference(document))
        if made != Reference(kind, name, source.hash):
            raise OtherAnswer(OTHER_CREATION)
        return made

    def delete_reference(self, name: str, hash_value: str, kind: str | None = None) -> None:
        """Delete the branch or tag ``name`` when it is still at ``hash_value``.

        With ``kind`` (``BRANCH`` or ``TAG``) a reference of the other kind is refused with status 400 and nothing is deleted. The answer must name the
        deleted reference: ``name`` at ``hash_value``, of ``kind`` when it is given and else a branch or a tag (``OTHER_DELETION``), as the pinned server's
        ``SingleReferenceResponse`` does.
        """
        document = self.request("DELETE", f"/trees/{quote(f'{name}@{hash_value}', safe='@')}", None, None if kind is None else {"type": kind})
        deleted = reference_from(json_value(document, dict, "reference"))
        if (deleted.name, deleted.hash) != (name, hash_value) or deleted.kind not in ((kind,) if kind is not None else REFERENCE_KINDS):
            raise OtherAnswer(OTHER_DELETION)

    def assign_branch(self, name: str, expected_hash: str, source: Reference) -> Reference:
        """Assign the branch ``name`` to the commit that ``source`` names while the branch is still at ``expected_hash``. Returns the branch as Nessie answers.

        Nessie 0.110.1, API version 2, ``PUT /trees/{name}@{hash}?type=BRANCH`` with the reference to assign to as the body (``assignReferenceV2`` in its
        OpenAPI file: "The specified 'hash' must be the value of the current HEAD of the branch ... at execution time"). Nessie applies it at once or refuses
        with status 409, which is a ``NessieConflict``, and then the branch is as it was. The commit that ``source`` names becomes the branch's head as it
        is: no commit is made. An answer that names another branch, a tag or another hash than the one of ``source`` is refused (``OTHER_ASSIGNMENT``).
        """
        if not HASH.fullmatch(expected_hash) or not HASH.fullmatch(source.hash):
            raise ValueError("the expected hash and the hash to assign must be 64 lower-case hex digits")
        document = self.request(
            "PUT",
            f"/trees/{quote(f'{name}@{expected_hash}', safe='@')}",
            {"type": source.kind, "name": source.name, "hash": source.hash},
            {"type": "BRANCH"},
        )
        assigned = reference_from(answered_reference(document))
        if assigned != Reference("BRANCH", name, source.hash):
            raise OtherAnswer(OTHER_ASSIGNMENT)
        return assigned

    def merge(self, source: str, target: str, expected_target_hash: str, message: str, *, source_hash: str) -> str:
        """Merge ``source`` as it was at ``source_hash`` into ``target``, which the caller expects at ``expected_target_hash``. Returns ``target``'s new hash.

        The caller names the source hash, usually the one it checked, and the client never looks the head of ``source`` up. Nessie merges the commits of
        ``source`` up to ``source_hash`` and no later one, so a branch that has moved since is merged at the named hash only. The expected target hash is a
        guard and not a guarantee: Nessie 0.110.1 can accept an older expected hash after a compatible commit on ``target``, so a caller that must know what
        happened reads the history of ``target``. The answer (``MergeResponse``) must name ``target`` as its target branch and ``expected_target_hash`` as its
        expected hash (``OTHER_MERGE``).
        """
        if not HASH.fullmatch(source_hash):
            raise ValueError("the source hash must be 64 lower-case hex digits")
        document = self.request(
            "POST",
            f"/trees/{quote(f'{target}@{expected_target_hash}', safe='@')}/history/merge",
            {"fromRefName": source, "fromHash": source_hash, "message": message},
        )
        if (json_value(document, str, "targetBranch"), json_value(document, str, "expectedHash")) != (target, expected_target_hash):
            raise OtherAnswer(OTHER_MERGE)
        applied, new_hash = json_value(document, bool, "wasApplied"), json_value(document, str, "resultantTargetHash")
        if applied is not True or new_hash is None or not HASH.fullmatch(new_hash):
            # Fixed text: the target is often a branch that a reply gave (the default branch), and no value of the reply reaches the error.
            raise NessieError("the merge was not applied")
        return new_hash


@operator_command
def main(argv: list[str] | None = None) -> int:
    """Give the default branch the project namespace when its head lacks it. Exit 0 when it holds it, 1 when Nessie fails or refuses, 2 for bad input."""
    parser = QuietParser(prog="scripts.stack.nessie", description="Give Nessie's default branch its first commit, a namespace, once.")
    commands = parser.add_subparsers(dest="command", required=True)
    initialise = commands.add_parser("initialise")
    initialise.add_argument("--namespace", required=True, help="the namespace of the first commit: lower-case letters, digits and underscores")
    initialise.add_argument("--branch", default=None, help="the default branch of Nessie, when given: another branch is refused")
    arguments = parser.parse_args(argv)
    uri = os.environ.get("NESSIE_URI", "")
    if not uri:
        advise("NESSIE_URI is not set: it names Nessie's API, such as http://nessie:19120/api/v2\n")
        return 2
    if not NAMESPACE.fullmatch(arguments.namespace):
        advise("the namespace must be lower-case letters, digits and underscores, starting with a letter\n")
        return 2
    try:
        done = NessieClient(uri, deadline=Deadline(INITIALISE_SECONDS)).initialise(arguments.branch, arguments.namespace)
    except NessieError as error:
        return show_error(error)
    # Fixed text: the default branch is a value of Nessie's reply, so the output names only the namespace that the caller gave.
    if done.committed:
        sys.stdout.write(f"initialised: the default branch holds the namespace {arguments.namespace}, committed now\n")
    else:
        sys.stdout.write(f"unchanged: the default branch already holds the namespace {arguments.namespace}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
