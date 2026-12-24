#!/usr/bin/python3 -I
"""
A keyless, read-only proxy of the publisher's public bucket, for the pods of Airbyte's S3 source.

The pinned source connector builds every S3 client with the default signer and has no unsigned mode, so on a host with no AWS key its first request
fails for want of a credential. The source is given a fixed public key that means nothing, and its endpoint is this proxy: each request that arrives
is checked against a closed list, stripped of everything but a few plain headers (so no signature, token or cookie goes on) and asked of the
publisher's bucket as an unsigned request, which a public bucket answers. The proxy holds no key and signs nothing.

What it forwards is one bucket and one release: ``GET`` and ``HEAD`` of a key under ``vitaldb/1.0.0/``, and a listing of the bucket whose prefix lies
under it. The connector's one-key check (a listing with ``max-keys=1`` and no prefix) is asked with the release as its prefix, so no listing and no page
of one reaches another folder. Every other method, bucket, key, query name, path form and ``max-keys`` that is not 0 to 1000 in ASCII digits is
refused before the publisher is asked, with a fixed status. A body is streamed in chunks and never held whole. The upstream is asked with a timeout,
and one that does not answer is a 502 that names nothing.

The listening socket is the one that systemd passes (``LISTEN_FDS``): the socket unit listens on the k3s bridge address, which may not exist yet when
the host boots, and starts this service on the first connection. It uses only the standard library and runs on the host's Python.
"""

from __future__ import annotations

import http.client
import http.server
import os
import re
import socket
import sys
from collections.abc import Mapping
from typing import NamedTuple
from urllib.parse import parse_qsl, quote, unquote, urlsplit

BUCKET = "physionet-open"
RELEASE_PREFIX = "vitaldb/1.0.0/"
UPSTREAM_HOST = f"{BUCKET}.s3.amazonaws.com"
UPSTREAM_TIMEOUT_SECONDS = 60.0
CHUNK_BYTES = 64 * 1024
MAX_TARGET_BYTES = 2048
KEY_FORM = re.compile(r"vitaldb/1\.0\.0/[A-Za-z0-9._/-]*")
MAX_KEYS_FORM = re.compile(r"[0-9]{1,4}", re.ASCII)
LISTING_QUERY_NAMES = frozenset({"list-type", "prefix", "delimiter", "max-keys", "continuation-token", "start-after", "encoding-type", "fetch-owner"})
FORWARDED_REQUEST_HEADERS = ("range", "if-match", "if-none-match", "if-modified-since", "if-unmodified-since")
FORWARDED_RESPONSE_HEADERS = ("content-type", "content-length", "content-range", "etag", "last-modified", "accept-ranges", "content-encoding")
REFUSED = 403
NOT_ALLOWED = 405
# On each refusal of the proxy itself and on no answer of the bucket, so the deploy's check knows that this script answered (verify_publisher_route.yml).
REFUSAL_HEADER = ("X-Publisher-Proxy", "refused")
BAD_GATEWAY = 502


class ActivationError(RuntimeError):
    """The socket that systemd passes is not there or is not for this process."""


class Upstream(NamedTuple):
    host: str = UPSTREAM_HOST
    port: int = 443
    secure: bool = True
    timeout: float = UPSTREAM_TIMEOUT_SECONDS


def listen_fd(environment: Mapping[str, str]) -> int:
    """The number of the one socket that systemd passed to this process, or ``ActivationError``."""
    try:
        count, owner = int(environment["LISTEN_FDS"]), int(environment["LISTEN_PID"])
    except (KeyError, ValueError):
        raise ActivationError("no socket was passed to this process") from None
    if count != 1 or owner != os.getpid():
        raise ActivationError("the socket that was passed is not one socket for this process")
    return 3


def valid_key(key: str) -> bool:
    return KEY_FORM.fullmatch(key) is not None and ".." not in key.split("/") and "//" not in key


def decide(method: str, target: str) -> tuple[int, str]:
    """The status that a request gets before the publisher is asked, and the target to ask when that status is 0.

    ``target`` is the request line's target in path style (``/<bucket>/<key>?<query>``). A key is asked as ``/<key>`` of the bucket's own host."""
    if method not in ("GET", "HEAD"):
        return NOT_ALLOWED, ""
    if len(target) > MAX_TARGET_BYTES or "#" in target or not target.startswith("/") or target.startswith("//"):
        return REFUSED, ""
    parts = urlsplit(target)
    path = unquote(parts.path)
    if parts.fragment or ";" in parts.path or "\x00" in path or parts.netloc:
        return REFUSED, ""
    head, _, key = path.removeprefix("/").partition("/")
    if head != BUCKET:
        return REFUSED, ""
    try:
        pairs = parse_qsl(parts.query, keep_blank_values=True, strict_parsing=bool(parts.query), max_num_fields=12)
    except ValueError:
        return REFUSED, ""
    names = [name for name, _ in pairs]
    if len(names) != len(set(names)):
        return REFUSED, ""
    query = dict(pairs)
    if key:
        if pairs or not valid_key(key):
            return REFUSED, ""
        return 0, "/" + quote(key, safe="/")
    if not set(query) <= LISTING_QUERY_NAMES:
        return REFUSED, ""
    if "max-keys" in query and (MAX_KEYS_FORM.fullmatch(query["max-keys"]) is None or int(query["max-keys"]) > 1000):
        return REFUSED, ""
    prefix = query.get("prefix")
    if prefix is None:
        # The connector's one-key check has no prefix. Every listing is asked under the release, so no page of it (a continuation or a start-after) reaches
        # a key of another folder.
        if query.get("max-keys") != "1":
            return REFUSED, ""
        pairs.append(("prefix", RELEASE_PREFIX))
    elif not valid_key(prefix) and prefix != RELEASE_PREFIX:
        return REFUSED, ""
    return 0, "/?" + "&".join(f"{quote(name, safe='')}={quote(value, safe='')}" for name, value in pairs)


def make_handler(upstream: Upstream) -> type[http.server.BaseHTTPRequestHandler]:
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        timeout = upstream.timeout

        def log_message(self, format: str, *arguments: object) -> None:
            return

        def refuse(self, status: int) -> None:
            self.send_response(status)
            self.send_header(*REFUSAL_HEADER)
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True

        def forward(self) -> None:
            raw = self.requestline.split(" ")
            status, target = decide(self.command, raw[1] if len(raw) == 3 else "")
            if status:
                self.refuse(status)
                return
            headers = {
                "Host": upstream.host if upstream.secure else f"{upstream.host}:{upstream.port}",
                "Accept-Encoding": "identity",
                "User-Agent": "publisher-proxy",
            }
            headers |= {name: value for name, value in self.headers.items() if name.lower() in FORWARDED_REQUEST_HEADERS}
            connection_class = http.client.HTTPSConnection if upstream.secure else http.client.HTTPConnection
            connection = connection_class(upstream.host, upstream.port, timeout=upstream.timeout)
            try:
                connection.request(self.command, target, headers=headers)
                reply = connection.getresponse()
                self.send_response(reply.status)
                for name, value in reply.getheaders():
                    if name.lower() in FORWARDED_RESPONSE_HEADERS:
                        self.send_header(name, value)
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                if self.command == "GET":
                    while chunk := reply.read(CHUNK_BYTES):
                        self.wfile.write(chunk)
            except (OSError, http.client.HTTPException):
                if not self.wfile.closed and not getattr(self, "_headers_buffer", None) and not self.headers_sent():
                    self.refuse(BAD_GATEWAY)
                self.close_connection = True
            finally:
                connection.close()

        def headers_sent(self) -> bool:
            return getattr(self, "_sent", False)

        def end_headers(self) -> None:
            self._sent = True
            super().end_headers()

        def do_GET(self) -> None:
            self.forward()

        def do_HEAD(self) -> None:
            self.forward()

        def do_PUT(self) -> None:
            self.refuse(NOT_ALLOWED)

        do_POST = do_DELETE = do_PATCH = do_OPTIONS = do_PUT

    return Handler


def make_server(listener: socket.socket, upstream: Upstream) -> http.server.ThreadingHTTPServer:
    """A server on the given listening socket. It is started by ``serve_forever``, and ``shutdown`` stops it."""
    server = http.server.ThreadingHTTPServer(listener.getsockname()[:2], make_handler(upstream), bind_and_activate=False)
    server.socket.close()
    server.socket = listener
    server.daemon_threads = True
    return server


def main() -> int:
    try:
        listener = socket.socket(fileno=listen_fd(os.environ))
    except (ActivationError, OSError) as error:
        sys.stderr.write(f"publisher_proxy: {error}\n")
        return 2
    make_server(listener, Upstream()).serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
