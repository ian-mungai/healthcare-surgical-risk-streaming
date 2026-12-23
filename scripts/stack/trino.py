"""The one way the project asks Trino a question: its statement protocol over HTTP with the standard library.

Trino as deployed here has no sign-in and its access control is ``read-only``, so a statement that would write is refused by the server with the error
name ``PERMISSION_DENIED``. A query gives rows only when each of its pages came with status 200, named no key twice in any object, carried the first page's
query ID and held no ``error`` field, each next address is that query's queued or executing statement path in its canonical form, with no query, fragment,
blank or control character, and the last page says that the query finished. A failed query carries an error name of Trino's in one case only: a page of
status 200 with the query's ID holds an ``error`` object whose ``errorName`` is a non-empty text, and its next address, if it has one, has that form. Every
other failed call has no name, one with another status or an error in another form among them. Every query ends within its deadline. A caller that cannot
reach the server directly overrides ``send``, the one method that touches the wire.
"""

from __future__ import annotations

import http.client
import json
import re
import time
from typing import Any
from urllib.parse import urlsplit

from scripts.exact_framing import WholeResponse, whole_reply
from scripts.ingestion.closed import RepeatedFieldError, reject_repeats

DEFAULT_DEADLINE_SECONDS = 120.0
CALL_TIMEOUT_SECONDS = 30.0
POLL_SECONDS = 0.2
BODY_LIMIT_BYTES = 50_000_000
ADDRESS_TEXT = "the Trino address must be a plain http URL with a host, no path and a port from 0 to 65535 if it has one, such as http://127.0.0.1:8080"
DEFAULT_USER = "catalog_proof"
QUERY_ID = re.compile(r"[A-Za-z0-9_]+")
# The path of a query's next page, with its ID in the gap. Each part after the ID holds letters, digits, _ and - alone, so no part is empty, . or .., none is
# encoded and a program that reads the path as part of a URL, as curl does, cannot take it out of the query's own path.
PAGE_PATH = r"/v1/statement/(?:queued|executing)/{}(?:/[A-Za-z0-9_-]+)+"
# Code points 0 to 32 and 127. urlsplit drops or trims some of them and leaves others in the host, so an address is searched as it came, before it is parsed.
BLANK_OR_CONTROL = re.compile(r"[\x00-\x20\x7f]")


class TrinoError(RuntimeError):
    """A query did not finish or Trino refused it. The message names the call and holds Trino's own message, never a request body."""

    def __init__(self, message: str, *, error_name: str | None = None) -> None:
        super().__init__(message)
        self.error_name = error_name


class TrinoClient:
    """Queries to one Trino server whose ``base_url`` is a plain http address such as ``http://127.0.0.1:8080``."""

    def __init__(self, base_url: str, user: str = DEFAULT_USER, deadline_seconds: float = DEFAULT_DEADLINE_SECONDS) -> None:
        try:
            parts = urlsplit(base_url)
            port = parts.port
        except ValueError:
            raise TrinoError(ADDRESS_TEXT) from None
        if parts.scheme != "http" or not parts.hostname or parts.path not in ("", "/") or parts.query or parts.fragment:
            raise TrinoError(ADDRESS_TEXT)
        self.host = parts.hostname
        self.port = port or 80
        self.user = user
        self.deadline_seconds = deadline_seconds

    def send(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], timeout_seconds: float) -> tuple[int, bytes]:
        """One HTTP exchange on the wire: the status and the body."""
        connection = http.client.HTTPConnection(self.host, self.port, timeout=timeout_seconds)
        connection.response_class = WholeResponse.within(timeout_seconds)
        try:
            connection.request(method, target, body=payload, headers=headers)
            with connection.getresponse() as response:
                return whole_reply(response, BODY_LIMIT_BYTES)
        finally:
            connection.close()

    def call(self, method: str, target: str, payload: bytes | None, deadline: float) -> dict[str, Any]:
        label = f"{method} {target.partition('?')[0].rsplit('/', 2)[0]} on {self.host}:{self.port}"
        headers = {"X-Trino-User": self.user, "X-Trino-Source": "catalog_proof", "Accept": "application/json"}
        timeout = max(0.1, min(CALL_TIMEOUT_SECONDS, deadline - time.monotonic()))
        try:
            status, raw = self.send(method, target, payload, headers, timeout)
        except TimeoutError as error:
            raise TrinoError(f"{label} did not answer within {timeout:g} seconds") from error
        except (OSError, http.client.HTTPException) as error:
            raise TrinoError(f"{label} failed: {type(error).__name__}") from error
        # Every page comes with status 200. Any other status is a failed call, whatever its body says, so it carries no error name of Trino's.
        if status != 200:
            raise TrinoError(f"{label} was refused with status {status}")
        try:
            document = json.loads(raw, object_pairs_hook=reject_repeats) if raw.strip() else {}
        except RepeatedFieldError:
            # The decoder alone keeps the last value, so a page could name another query's ID before this one.
            raise TrinoError(f"{label} answered with an object that names a key twice") from None
        except ValueError as error:
            raise TrinoError(f"{label} answered with something that is not JSON (status {status})") from error
        if not isinstance(document, dict):
            raise TrinoError(f"{label} answered with something that is not an object")
        return document

    def query(self, sql: str) -> list[list[Any]]:
        """Run one statement and return its rows. The statement follows the server's access control: Trino here refuses a write."""
        deadline = time.monotonic() + self.deadline_seconds
        document = self.call("POST", "/v1/statement", sql.encode(), deadline)
        query_id = document.get("id")
        if not isinstance(query_id, str) or QUERY_ID.fullmatch(query_id) is None:
            raise TrinoError("Trino answered with no query ID")
        page_path = re.compile(PAGE_PATH.format(query_id))
        rows: list[list[Any]] = []
        while True:
            if document.get("id") != query_id:
                raise TrinoError("Trino answered with a page of another query")
            # A next address is checked before anything else of its page is taken: a page with one in another form is no answer, so its error is not Trino's.
            path: str | None = None
            if "nextUri" in document:
                next_uri = document["nextUri"]
                try:
                    target = urlsplit(next_uri) if isinstance(next_uri, str) and BLANK_OR_CONTROL.search(next_uri) is None else None
                except ValueError:
                    raise TrinoError("Trino answered with a next address that cannot be read") from None
                # The marks are looked for in the address itself: the parsed parts do not show an empty query or fragment.
                if target is None or "?" in next_uri or "#" in next_uri or page_path.fullmatch(target.path) is None:
                    raise TrinoError("Trino answered with a next address that is not one of the query's pages")
                path = target.path
            # An error field in any form ends the query before this page's rows are taken.
            if "error" in document:
                error = document["error"]
                if not isinstance(error, dict):
                    raise TrinoError("Trino answered with an error in another form")
                name = error.get("errorName")
                if not isinstance(name, str) or not name:
                    raise TrinoError("Trino answered with an error that has no error name")
                raise TrinoError(f"Trino refused the statement: {error.get('message')}", error_name=name)
            data = document.get("data")
            if data is not None and not (isinstance(data, list) and all(isinstance(row, list) for row in data)):
                raise TrinoError("Trino answered with rows in another form")
            rows.extend(data or [])
            if path is None:
                stats = document.get("stats")
                if not isinstance(stats, dict) or stats.get("state") != "FINISHED":
                    raise TrinoError("Trino's last reply does not say that the query finished")
                return rows
            if time.monotonic() >= deadline:
                self.cancel(path)
                raise TrinoError(f"the query did not finish within {self.deadline_seconds:g} seconds and was cancelled")
            time.sleep(POLL_SECONDS)
            document = self.call("GET", path, None, deadline)

    def cancel(self, path: str) -> None:
        """Ask Trino to stop the query behind ``path``. A failure to cancel is not raised: the query already failed its deadline."""
        try:
            self.call("DELETE", path, None, time.monotonic() + CALL_TIMEOUT_SECONDS)
        except TrinoError:
            return
