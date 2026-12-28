"""The deploy goes on only when Loki itself answers that it is ready (``ansible/roles/compose_stack/tasks/loki_ready.yml``).

The role's task file runs with Ansible against a stand-in server on this computer. No Docker, no host and no Loki runs here.

Failure modes covered here:

- Loki's container is healthy, because its health check only prints the binary's version, while Loki serves nothing, and the deploy ends as if it did.
- The deploy stops on a Loki that is still starting: Loki answers 503 for some seconds after its start.
- The wait has no end, or a server that accepts a connection and never answers holds it.
- A server that sends its answer piece by piece holds the wait past its deadline, or uses up the task's timeout, after which Ansible asks no more.
- The wait counts its reads as time, so a Loki that refuses each read at once ends it long before its deadline.
- A check mode run, which starts nothing, waits for a Loki that is not there and fails.
- A proxy or a curl settings file of the login answers in Loki's place.
- A redirect to a server that is ready, or a 200 whose body is cut, passes for Loki's answer.
- A failed wait prints what the server answered.
"""

from __future__ import annotations

import http.server
import socket
import tempfile
import threading
import time
import unittest
from collections.abc import Iterator
from itertools import chain, repeat
from pathlib import Path
from typing import Any

from tests.slow.test_compose_stack_start import run_tasks

BODY = "synthetic-reply-of-the-server"
FAILURE = "Loki did not answer its readiness path with 200 on the host's local address before the deadline, so the deploy stops."


class LokiReadyTest(unittest.TestCase):
    def serve(self, statuses: Iterator[int], headers: dict[str, str] | None = None) -> tuple[int, list[str]]:
        """A server that answers each request with the next of ``statuses`` and ``headers``: its port and the paths that it was asked for."""
        asked: list[str] = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                asked.append(self.path)
                self.send_response(next(statuses))
                for name, value in ({"Content-Length": str(len(BODY))} | (headers or {})).items():
                    self.send_header(name, value)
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

    def wait(self, port: int, deadline: int = 10, options: tuple[str, ...] = (), environment: dict[str, str] | None = None) -> tuple[int, str]:
        values: dict[str, object] = {"compose_stack_loki_port": port, "compose_stack_loki_ready_deadline_seconds": deadline}
        code, output = run_tasks("loki_ready.yml", values, environment, options)
        self.assertNotIn(BODY, output)
        return code, " ".join(output.split())

    def test_a_ready_loki_is_read_once(self) -> None:
        port, asked = self.serve(repeat(200))
        self.assertEqual(0, self.wait(port)[0])
        self.assertEqual(["/ready"], asked)

    def test_no_proxy_and_no_settings_file_of_the_login_takes_part_in_the_read(self) -> None:
        port, asked = self.serve(repeat(200))
        other, passed = self.serve(repeat(503))
        with tempfile.TemporaryDirectory() as home:
            (Path(home) / ".curlrc").write_text(f'url = "http://127.0.0.1:{other}/from_the_settings"\n')
            code, output = self.wait(port, environment={"HOME": home, "http_proxy": f"http://127.0.0.1:{other}"})
        self.assertEqual((0, ["/ready"], []), (code, asked, passed), output)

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

    def test_a_redirect_to_a_ready_server_and_a_200_with_a_cut_body_stop_the_deploy(self) -> None:
        ready, followed = self.serve(repeat(200))
        for name, status, headers in (
            ("redirect", 302, {"Location": f"http://127.0.0.1:{ready}/ready"}),
            ("cut body", 200, {"Content-Length": str(len(BODY) + 1)}),
        ):
            with self.subTest(name):
                port, _ = self.serve(repeat(status), headers)
                code, output = self.wait(port, deadline=1)
                self.assertNotEqual(0, code)
                self.assertIn(FAILURE, output)
        self.assertEqual([], followed)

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

    def drip_once(self, then: bytes | None) -> tuple[int, str, float]:
        """The wait on a server whose first answer never ends (one header line each second), and which sends ``then`` to each later request, or drips again."""
        stop = threading.Event()
        threads: list[threading.Thread] = []

        def answer(connection: socket.socket, whole: bytes | None) -> None:
            with connection:
                connection.recv(65536)
                connection.sendall(whole or b"HTTP/1.1 200 OK\r\n")
                while whole is None and not stop.wait(1):
                    try:
                        connection.sendall(b"X-Piece: 1\r\n")
                    except OSError:
                        return

        def accept(listener: socket.socket) -> None:
            while not stop.is_set():
                try:
                    connection, _ = listener.accept()
                except TimeoutError:
                    continue
                threads.append(threading.Thread(target=answer, args=(connection, then if threads else None)))
                threads[-1].start()

        with socket.create_server(("127.0.0.1", 0)) as listener:
            listener.settimeout(0.2)
            accepting = threading.Thread(target=accept, args=(listener,))
            accepting.start()
            began = time.monotonic()
            try:
                code, output = self.wait(listener.getsockname()[1], deadline=20)
                seconds = time.monotonic() - began
            finally:
                stop.set()
                for thread in (accepting, *threads):
                    thread.join(10)
        self.assertGreater(len(threads), 1, output)
        return code, output, seconds

    def test_an_answer_that_arrives_piece_by_piece_is_ended_and_loki_is_asked_again(self) -> None:
        code, output, _ = self.drip_once(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        self.assertEqual(0, code, output)

    def test_a_loki_whose_every_answer_arrives_piece_by_piece_stops_the_deploy_at_the_deadline(self) -> None:
        code, output, seconds = self.drip_once(None)
        self.assertNotEqual(0, code)
        self.assertIn(FAILURE, output)
        self.assertLess(seconds, 60)


if __name__ == "__main__":
    unittest.main()
