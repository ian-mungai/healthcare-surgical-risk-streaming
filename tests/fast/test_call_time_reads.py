"""Every read of a Nessie reply waits at most the time that is left of the call, and absence is read only from a whole ``REFERENCE_NOT_FOUND`` reply.

No test opens a socket: a stand-in socket on a stand-in clock gives each read's wait and the clock when the call returns.

Failure modes covered here:

- The exact-framing reader (``scripts.exact_framing``) of a reply's lines took its own deadline from the time that the reply started to be read, so a call
  that spent part of its time on sending gave its header read the call's full time again.
- The exact-framing reader set the socket's timeout back to the call's full time after each read, and set it so before each read, so the shared reader's
  shorter wait for the body (``scripts.stack.wire``) was lengthened: a body read of a 1 second call returned at 1.3 seconds.
- A 404 whose body was refused for its size kept its status, so a runner that read absence from the status alone took the branch or tag for absent and
  used, recorded or skipped it: a refused body is no reply, and only a whole 404 that names ``REFERENCE_NOT_FOUND`` is absence.
"""

from __future__ import annotations

import http.client
import io
import json
import time
import unittest
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.stack import nessie
from scripts.stack.nessie import NessieClient, NessieError, absent
from tests.fast.runner_import import import_runner, present

URL = "http://127.0.0.1:19120/api/v2"
REAL_CONNECTION = http.client.HTTPConnection
ABSENT = "the runner is Git-ignored and not in this checkout"


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def read(self) -> float:
        return self.now


class Blocks(io.RawIOBase):
    """The reply in blocks: each read waits its block's delay, or raises ``TimeoutError`` when the socket's timeout is shorter."""

    def __init__(self, sock: TimedSocket) -> None:
        super().__init__()
        # The name of the socket in ``socket.SocketIO``, which the exact-framing reader looks for to set each read's wait.
        self._sock = sock

    def readable(self) -> bool:
        return True

    def readinto(self, target: Any) -> int:
        if not self._sock.blocks:
            return 0
        delay, block = self._sock.blocks[0]
        offered = self._sock.timeout
        self._sock.waits.append((offered, self._sock.clock.now))
        self._sock.clock.now += min(delay, offered)
        if delay > offered:
            raise TimeoutError
        self._sock.blocks.pop(0)
        target[: len(block)] = block
        return len(block)


class TimedSocket:
    """A socket whose sending takes ``send_seconds`` of the stand-in clock and whose reply comes as ``blocks`` of (delay, bytes)."""

    def __init__(self, clock: Clock, timeout: float, send_seconds: float, blocks: list[tuple[float, bytes]]) -> None:
        self.clock, self.timeout, self.send_seconds, self.blocks = clock, timeout, send_seconds, blocks
        self.waits: list[tuple[float, float]] = []

    def makefile(self, _mode: str) -> io.BufferedReader:
        return io.BufferedReader(Blocks(self))

    def gettimeout(self) -> float:
        return self.timeout

    def settimeout(self, seconds: float) -> None:
        self.timeout = seconds

    def sendall(self, _body: bytes) -> None:
        self.clock.now += self.send_seconds

    def close(self) -> None:
        return


@contextmanager
def timed_call(sock: TimedSocket) -> Iterator[None]:
    class TimedConnection(REAL_CONNECTION):
        def connect(self) -> None:
            self.sock = sock
            sock.timeout = 0.0 if self.timeout is None else self.timeout

    with mock.patch.object(http.client, "HTTPConnection", TimedConnection), mock.patch.object(time, "monotonic", sock.clock.read):
        yield


HEAD = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n"


class CallTimeReadTest(unittest.TestCase):
    """A 1 second call whose sending takes 0.8 seconds has 0.2 seconds left for its reply."""

    def call(self, blocks: list[tuple[float, bytes]]) -> tuple[TimedSocket, Any]:
        clock = Clock()
        sock = TimedSocket(clock, 1.0, 0.8, blocks)
        with timed_call(sock):
            try:
                found: Any = NessieClient(URL, 1.0).request("GET", "/config")
            except NessieError as error:
                found = error
        return sock, found

    def assert_within_the_call(self, sock: TimedSocket) -> None:
        for offered, at in sock.waits:
            self.assertLessEqual(offered, round(1.0 - at, 9) + 1e-9, f"a read at {at:g} s waited {offered:g} s of a call that ends at 1 s")
        self.assertLessEqual(sock.clock.now, 1.0 + 1e-9)

    def test_a_body_that_comes_after_the_calls_end_is_refused_at_the_calls_end(self) -> None:
        sock, found = self.call([(0.0, HEAD), (0.5, b"{}")])
        self.assert_within_the_call(sock)
        self.assertIsInstance(found, NessieError)

    def test_headers_that_come_after_the_calls_end_are_refused_at_the_calls_end(self) -> None:
        sock, found = self.call([(0.5, HEAD + b"{}")])
        self.assert_within_the_call(sock)
        self.assertIsInstance(found, NessieError)

    def test_control_a_reply_inside_the_time_left_is_the_answer(self) -> None:
        sock, found = self.call([(0.05, HEAD), (0.05, b"{}")])
        self.assert_within_the_call(sock)
        self.assertEqual({}, found)


def oversized_404() -> NessieError:
    """The error of a 404 whose body, which names ``REFERENCE_NOT_FOUND``, is over the cap and so refused unread."""
    body = json.dumps({"errorCode": "REFERENCE_NOT_FOUND", "message": "x" * 64}).encode()
    reply = b"HTTP/1.1 404 Not Found\r\nContent-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body
    sock = TimedSocket(Clock(), 5.0, 0.0, [(0.0, reply)])
    with timed_call(sock), mock.patch.object(nessie, "BODY_LIMIT_BYTES", 8):
        try:
            NessieClient(URL, 5.0).reference("work")
        except NessieError as error:
            return error
    raise AssertionError("an oversized 404 was taken as an answer")


class RefusedBodyTest(unittest.TestCase):
    def test_a_refused_body_keeps_no_status_and_is_no_absence(self) -> None:
        error = oversized_404()
        self.assertIsNone(error.status)
        self.assertFalse(absent(error, nessie.REFERENCE_NOT_FOUND))


class Refusing:
    """A catalog client whose every read of a reference raises ``error``."""

    def __init__(self, error: NessieError) -> None:
        self.error = error

    def reference(self, _name: str) -> Any:
        raise self.error


WHOLE_ABSENCE = NessieError("x", status=404, error_code=nessie.REFERENCE_NOT_FOUND)
NOT_ABSENCE = {
    "a 404 whose body was refused for its size": NessieError("x", status=404),
    "a 404 with no error code": NessieError("x", status=404),
    "a 404 that names another code": NessieError("x", status=404, error_code=nessie.CONTENT_NOT_FOUND),
}


def reads_absent(read: Callable[[Refusing], bool], error: NessieError) -> bool:
    return read(Refusing(error))


class RunnerAbsenceTest(unittest.TestCase):
    """Each runner's read of whether a branch or tag is absent counts only a whole ``REFERENCE_NOT_FOUND`` reply."""

    def readers(self) -> dict[str, Callable[[Refusing], bool]]:
        found: dict[str, Callable[[Refusing], bool]] = {}
        if present("stream_host"):
            module = import_runner("stream_host")

            def free(client: Refusing) -> bool:
                try:
                    module.HostStack.require_free(SimpleNamespace(nessie=client), "work")
                except module.Blocked:
                    return False
                return True

            def gone(client: Refusing) -> bool:
                registry = SimpleNamespace(entries=lambda *kinds: [SimpleNamespace(name="work")])
                return not module.existing_references(registry, client)

            found["stream_host require_free"] = free
            found["stream_host existing_references"] = gone
        if present("bronze_host"):
            module_b = import_runner("bronze_host")

            def missing(client: Refusing) -> bool:
                try:
                    return module_b.lookup(client, "work") is None
                except NessieError:
                    return False

            found["bronze_host lookup"] = missing
        return found

    def test_only_a_whole_reference_not_found_reply_is_absence(self) -> None:
        readers = self.readers()
        if not readers:
            self.skipTest(ABSENT)
        for name, read in readers.items():
            with self.subTest(name, reply="a whole REFERENCE_NOT_FOUND"):
                self.assertTrue(reads_absent(read, WHOLE_ABSENCE))
            for reply, error in NOT_ABSENCE.items():
                with self.subTest(name, reply=reply):
                    self.assertFalse(reads_absent(read, error))

    def test_an_oversized_404_is_no_absence_for_any_runner(self) -> None:
        readers = self.readers()
        if not readers:
            self.skipTest(ABSENT)
        error = oversized_404()
        for name, read in readers.items():
            with self.subTest(name):
                self.assertFalse(reads_absent(read, error))


if __name__ == "__main__":
    unittest.main()
