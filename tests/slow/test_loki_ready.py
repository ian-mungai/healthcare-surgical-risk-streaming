"""The deploy goes on only when Loki itself answers that it is ready (``ansible/roles/compose_stack/tasks/loki_ready.yml``).

The role's task file runs with Ansible against a stand-in server on this computer. No Docker, no host and no Loki runs here.

Failure modes covered here:

- Loki's container is healthy, because its health check only prints the binary's version, while Loki serves nothing, and the deploy ends as if it did.
- The deploy stops on a Loki that is still starting: Loki answers 503 for some seconds after its start.
- The wait has no end, or a server that accepts a connection and never answers holds it.
- A server that sends its answer piece by piece, each one within the read's own limit, holds the wait past its deadline.
- The wait counts its reads as time, so a Loki that refuses each read at once ends it long before its deadline.
- A check mode run, which starts nothing, waits for a Loki that is not there and fails.
- A failed wait prints what the server answered.
"""

from __future__ import annotations

import http.server
import socket
import threading
import time
import unittest
from collections.abc import Iterator
from itertools import chain, repeat
from typing import Any

from tests.slow.test_compose_stack_start import run_tasks

BODY = "synthetic-reply-of-the-server"
FAILURE = "Loki did not answer its readiness path with 200 on the host's local address before the deadline, so the deploy stops."


class LokiReadyTest(unittest.TestCase):
    def serve(self, statuses: Iterator[int]) -> tuple[int, list[str]]:
        """A server that answers each request with the next of ``statuses``: its port and the paths that it was asked for."""
        asked: list[str] = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                asked.append(self.path)
                self.send_response(next(statuses))
                self.send_header("Content-Length", str(len(BODY)))
                self.end_headers()
                self.wfile.write(BODY.encode())

            def log_message(self, format: str, *args: Any) -> None:
                return None

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        self.addCleanup(thread.join, 10)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return int(server.server_address[1]), asked

    def wait(self, port: int, deadline: int = 10, options: tuple[str, ...] = ()) -> tuple[int, str]:
        values: dict[str, object] = {"compose_stack_loki_port": port, "compose_stack_loki_ready_deadline_seconds": deadline}
        code, output = run_tasks("loki_ready.yml", values, options=options)
        self.assertNotIn(BODY, output)
        return code, " ".join(output.split())

    def test_a_ready_loki_is_read_once(self) -> None:
        port, asked = self.serve(repeat(200))
        self.assertEqual(0, self.wait(port)[0])
        self.assertEqual(["/ready"], asked)

    def test_a_loki_that_still_starts_is_asked_again(self) -> None:
        port, asked = self.serve(chain([503], repeat(200)))
        self.assertEqual(0, self.wait(port)[0])
        self.assertEqual(["/ready"] * 2, asked)

    def test_a_loki_that_never_gets_ready_stops_the_deploy_with_the_fixed_text(self) -> None:
        for status in (503, 404, 204, 302):
            with self.subTest(status=status):
                port, asked = self.serve(repeat(status))
                code, output = self.wait(port)
                self.assertNotEqual(0, code)
                self.assertIn(FAILURE, output)
                self.assertEqual(["/ready"] * 2, asked)

    def test_a_loki_that_answers_503_at_once_is_asked_until_the_deadline(self) -> None:
        port, asked = self.serve(repeat(503))
        began = time.monotonic()
        code, output = self.wait(port, deadline=30)
        self.assertNotEqual(0, code)
        self.assertIn(FAILURE, output)
        # The last read ends less than one delay of 5 seconds before the deadline.
        self.assertGreaterEqual(time.monotonic() - began, 25)
        self.assertGreater(len(asked), 2)

    def test_a_check_mode_run_asks_nothing(self) -> None:
        port, asked = self.serve(repeat(503))
        self.assertEqual(0, self.wait(port, options=("--check",))[0])
        self.assertEqual([], asked)

    def test_a_port_that_refuses_or_never_answers_stops_the_deploy_within_the_bound(self) -> None:
        with socket.socket() as closed, socket.create_server(("127.0.0.1", 0)) as silent:
            closed.bind(("127.0.0.1", 0))
            for name, port in (("refuses", closed.getsockname()[1]), ("never answers", silent.getsockname()[1])):
                with self.subTest(name):
                    began = time.monotonic()
                    code, output = self.wait(port)
                    self.assertNotEqual(0, code)
                    self.assertIn(FAILURE, output)
                    self.assertLess(time.monotonic() - began, 90)

    def test_an_answer_that_arrives_piece_by_piece_ends_the_wait_within_the_bound(self) -> None:
        stop = threading.Event()
        pieces: list[float] = []
        with socket.create_server(("127.0.0.1", 0)) as listener:

            def drip() -> None:
                connection, _ = listener.accept()
                with connection:
                    connection.sendall(b"HTTP/1.1 200 OK\r\n")
                    # One header line each second: no single read waits for 5 seconds and the answer never ends.
                    while not stop.wait(1):
                        try:
                            connection.sendall(b"X-Piece: 1\r\n")
                        except OSError:
                            return
                        pieces.append(time.monotonic())

            thread = threading.Thread(target=drip)
            thread.start()
            self.addCleanup(thread.join, 10)
            self.addCleanup(stop.set)
            began = time.monotonic()
            code, output = self.wait(listener.getsockname()[1])
            ended = time.monotonic()
        self.assertNotEqual(0, code)
        self.assertIn(FAILURE, output)
        self.assertGreater(pieces[-1] - pieces[0], 5, "the answer ran past the limit of one read")
        self.assertLess(ended - began, 60)


if __name__ == "__main__":
    unittest.main()
