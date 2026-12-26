"""The total deadline of a reply, proved against a loopback server that sends the reply a piece at a time (``scripts/exact_framing.py`` and its clients).

These tests bind a loopback port, so they are slow tests: the fast group opens no port.

Failure modes covered here:

- A body or a header block that trickles in, a byte in each wait, holds a read past its deadline, because each wait alone is bounded.
- The registry step of the stack role, the cutover guard and the Kafka runner's loopback read are held past their own total time by a reply that trickles.
"""

from __future__ import annotations

import contextlib
import http.client
import socket
import threading
import time
import unittest
from unittest import mock

from scripts.exact_framing import WholeResponse, whole_reply
from tests.fast.framing_wire import head
from tests.fast.runner_import import import_runner
from tests.fast.test_exact_framing_clients import ROLES, load_ansible


def trickle_server(pieces: list[bytes], gap: float) -> tuple[int, threading.Thread]:
    """A local server that answers its one connection with ``pieces``, one each ``gap`` seconds, and returns the port and its thread."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)

    def run() -> None:
        with listener:
            client, _ = listener.accept()
            with client, contextlib.suppress(OSError):
                client.recv(65536)
                for piece in pieces:
                    client.sendall(piece)
                    time.sleep(gap)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return int(listener.getsockname()[1]), thread


def trickled(kind: str) -> list[bytes]:
    """The pieces of a whole 200 whose twelve bytes of body come one at a time, with a length (``length``) or as chunks (``chunked``)."""
    body = b"x" * 12
    if kind == "length":
        return [head(200, f"Content-Length: {len(body)}", "Connection: close"), *(bytes([byte]) for byte in body)]
    return [head(200, "Transfer-Encoding: chunked", "Connection: close"), *(f"1\r\n{chr(byte)}\r\n".encode() for byte in body), b"0\r\n\r\n"]


class TotalDeadline(unittest.TestCase):
    """A reply is read within one total time, not only within a time for each wait: a body that arrives a byte at a time is cut at the deadline."""

    def read(self, port: int, seconds: float | None) -> object:
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        connection.response_class = WholeResponse if seconds is None else WholeResponse.within(seconds)
        try:
            connection.request("GET", "/")
            with connection.getresponse() as response:
                return whole_reply(response)
        except OSError as error:
            return error
        finally:
            connection.close()

    def test_a_body_that_trickles_is_cut_at_the_total_deadline_for_each_kind_of_framing(self) -> None:
        for kind in ("length", "chunked"):
            port, thread = trickle_server(trickled(kind), 0.3)
            started = time.monotonic()
            found = self.read(port, 1.0)
            elapsed = time.monotonic() - started
            thread.join(timeout=10)
            with self.subTest(kind):
                self.assertIsInstance(found, TimeoutError)
                self.assertLess(elapsed, 2.2)

    def test_the_same_reply_within_the_deadline_is_read_whole(self) -> None:
        for kind in ("length", "chunked"):
            port, thread = trickle_server(trickled(kind), 0.0)
            found = self.read(port, 5.0)
            thread.join(timeout=10)
            with self.subTest(kind):
                self.assertEqual((200, b"x" * 12), found)

    def test_a_header_block_that_trickles_is_cut_at_the_total_deadline_too(self) -> None:
        pieces = [bytes([byte]) for byte in head(200, "Content-Length: 2", "Connection: close")] + [b"{}"]
        port, thread = trickle_server(pieces, 0.1)
        found = self.read(port, 1.0)
        thread.join(timeout=10)
        self.assertIsInstance(found, TimeoutError)


class ClientDeadlines(unittest.TestCase):
    """Each client that names its own total time cuts a reply that trickles at that time."""

    def test_a_reply_that_trickles_is_cut_at_the_total_deadline_of_the_step(self) -> None:
        module = load_ansible(ROLES / "compose_stack" / "library" / "registry_rules.py", "registry_rules_deadline")
        for kind in ("length", "chunked"):
            port, thread = trickle_server(trickled(kind), 0.3)
            started = time.monotonic()
            with self.subTest(kind), mock.patch.object(module, "TIMEOUT_SECONDS", 1.0), self.assertRaises(module.RuleError):
                module.Registry("127.0.0.1", port).request("GET", "/apis/registry/v3/admin/rules/COMPATIBILITY", None)
            thread.join(timeout=10)
            self.assertLess(time.monotonic() - started, 2.5)

    def test_a_reply_that_trickles_is_cut_at_the_total_deadline_of_a_request(self) -> None:
        guard = load_ansible(ROLES / "airbyte" / "files" / "nessie_main_guard.py", "nessie_main_guard_deadline")
        for kind in ("length", "chunked"):
            port, thread = trickle_server(trickled(kind), 0.3)
            fetch = guard.http_fetch(f"http://127.0.0.1:{port}/api/v2", 0.0)
            started = time.monotonic()
            with self.subTest(kind), mock.patch.object(guard, "REQUEST_SECONDS", 1.0), self.assertRaises(guard.GuardError):
                fetch("/trees/main")
            thread.join(timeout=10)
            self.assertLess(time.monotonic() - started, 2.5)

    def test_the_loopback_read_is_cut_at_its_total_deadline(self) -> None:
        module = import_runner("stack_kafka")
        for kind in ("length", "chunked"):
            port, thread = trickle_server(trickled(kind), 0.3)
            started = time.monotonic()
            with self.subTest(kind), mock.patch.object(module, "CONNECT_SECONDS", 1.0):
                self.assertEqual("no answer (TimeoutError)", module.http_status("127.0.0.1", port))
            thread.join(timeout=10)
            self.assertLess(time.monotonic() - started, 2.5)


if __name__ == "__main__":
    unittest.main()
