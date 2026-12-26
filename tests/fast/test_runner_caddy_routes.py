"""The Caddy runner's control of its route list takes the expected interfaces from the tracked routes file. A route added there needs one edit of the runner:
its health path and the documented status of that path in the status table (``HEALTH_STATUSES``).

The runner stays untracked, so each test skips where it is absent. No Docker runs here.

Failure modes covered here:

- The expected list is typed in the runner, so a route that the tracked file gains (the AIStor route of slice 3) fails the control "tracked list" on a live
  run, and a route that the runner lists and the file lost passes.
- A running route answers 404 on a wrong health path, 406 or a redirect, and the check takes it because the status is below 500.
- A stopped route passes with a foreign 502 whose text holds the route's name, with another route's error, or with the same text from the service itself.
- The gateway passes with a body that a service behind the proxy sent, or that only begins like its own.
- A route is given another health path, which answers 200 on a page of the tool that proves nothing, and no one looks its status up.
"""

from __future__ import annotations

import dataclasses
import socket
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.stack.caddy import Route, load_routes, parse_routes
from tests.e2e.run_record import Record
from tests.fast.test_runner_stdout_alone import runner

ROUTES_FILE = Path(__file__).resolve().parents[2] / "compose" / "caddy" / "routes.txt"
EXTRA = "extra         9459        127.0.0.1:9100   /health\n"


class TrackedRoutes(unittest.TestCase):
    def test_the_routes_of_the_tracked_file_are_the_expected_list_and_hold_the_aistor_route(self) -> None:
        module = runner("stack_caddy")
        routes = load_routes()
        self.assertIn("aistor", [route.name for route in routes])
        self.assertTrue(module.tracked_routes_listed(routes, ROUTES_FILE.read_text()))

    def test_a_route_that_the_file_gains_is_expected_with_no_second_list_of_the_names(self) -> None:
        module = runner("stack_caddy")
        text = ROUTES_FILE.read_text() + EXTRA
        self.assertTrue(module.tracked_routes_listed(parse_routes(text), text))

    def test_a_list_that_differs_from_the_file_in_a_name_or_in_the_order_fails(self) -> None:
        module = runner("stack_caddy")
        routes = load_routes()
        text = ROUTES_FILE.read_text()
        self.assertFalse(module.tracked_routes_listed(routes[:-1], text), "a route that the list lacks")
        self.assertFalse(module.tracked_routes_listed(routes, text + EXTRA), "a route that the file gained")
        self.assertFalse(module.tracked_routes_listed([*routes[1:], routes[0]], text), "the same routes in another order")
        self.assertFalse(module.tracked_routes_listed([], "# only comments\n"), "an empty file is no list")


class RunningRouteStatus(unittest.TestCase):
    """A running route passes only with the status that its health path is documented to answer when the service serves."""

    def held(self, route: Route, status: int) -> bool:
        module: Any = runner("stack_caddy")
        record = Record(feature="x", slug="x", rerun="x")

        def answer(_address: str, port: int, _name: str, _path: str, *, verify: bool) -> Any:
            self.assertTrue(verify)
            return module.Answer(200, "gateway ok", "c", True) if port == module.GATEWAY_PORT else module.Answer(status, "", "c", False)

        with mock.patch.object(module, "try_get", answer):
            module.reach_checks(record, "name", "192.0.2.1", [route], {route.name}, expect="allowed", verify=True, where="this device")
        gateway, observed = record.observations
        self.assertTrue(gateway.passed)
        return bool(observed.passed)

    def test_each_tracked_route_passes_with_its_documented_status_alone(self) -> None:
        for route in load_routes():
            with self.subTest(route=route.name):
                self.assertTrue(self.held(route, 200))
                for status in (204, 301, 302, 401, 403, 404, 406, 429, 499, 500, 502, 503):
                    self.assertFalse(self.held(route, status), status)

    def test_a_route_with_another_path_than_the_table_s_does_not_pass(self) -> None:
        for route in load_routes():
            with self.subTest(route=route.name):
                self.assertFalse(self.held(dataclasses.replace(route, health_path="/"), 200))

    def test_the_table_holds_exactly_the_tracked_routes(self) -> None:
        module: Any = runner("stack_caddy")
        self.assertEqual({(route.name, route.health_path) for route in load_routes()}, set(module.HEALTH_STATUSES))


def stopped_text(name: str) -> str:
    """The gateway error of a stopped route, written out here: a text built from the runner's own reader would agree with itself."""
    return f"Gateway error 502: the service behind {name} is not running or does not answer."


class AnswerOfTheGatewayItself(unittest.TestCase):
    """A stopped route and the gateway pass only with Caddy's own whole answer: the status, the exact body of the tracked Caddy file and Caddy's own header."""

    def setUp(self) -> None:
        self.module: Any = runner("stack_caddy")

    def judged(self, stopped: Any, gateway: Any = None) -> list[bool]:
        """Whether the gateway and the one stopped route pass, for these two answers."""
        record, route = Record(feature="x", slug="x", rerun="x"), next(route for route in load_routes() if route.name == "grafana")
        first = self.module.Answer(200, "gateway ok", "c", True) if gateway is None else gateway
        answers = {self.module.GATEWAY_PORT: first, route.port: stopped}
        with mock.patch.object(self.module, "try_get", lambda _address, port, _name, _path, *, verify: answers[port]):
            self.module.reach_checks(record, "name", "192.0.2.1", [route], set(), expect="allowed", verify=True, where="this device")
        return [item.passed for item in record.observations]

    def test_a_stopped_route_passes_with_the_whole_error_of_the_tracked_file_alone(self) -> None:
        text = stopped_text("grafana")
        wrong = {
            "a foreign text that holds the route's name": (502, "Gateway error 502: an error page of the service behind grafana that runs", True),
            "the error of another route": (502, stopped_text("trino"), True),
            "a part of the error": (502, text.removesuffix("."), True),
            "the error and a line break": (502, f"{text}\n", True),
            "a text before the error": (502, f"x{text}", True),
            "another status": (503, text, True),
            "the same text from the service behind the proxy": (502, text, False),
        }
        self.assertEqual([True, True], self.judged(self.module.Answer(502, text, "c", True)))
        for label, (status, body, own) in wrong.items():
            with self.subTest(label):
                self.assertEqual([True, False], self.judged(self.module.Answer(status, body, "c", own)))

    def test_the_gateway_passes_with_its_own_whole_body_alone(self) -> None:
        stopped = self.module.Answer(502, stopped_text("grafana"), "c", True)
        for status, body, own in ((200, "gateway ok\n", True), (200, "gateway ok", False), (503, "gateway ok", True), (200, "gateway ok not", True)):
            with self.subTest(status=status, body=body, own=own):
                self.assertEqual([False, True], self.judged(stopped, self.module.Answer(status, body, "c", own)))

    def test_the_local_run_judges_its_stopped_route_and_its_gateway_by_the_same_rule(self) -> None:
        routes = load_routes()
        down, *others = routes
        published = {port: port for port in (self.module.GATEWAY_PORT, *(route.port for route in routes))}
        good = {route.port: self.module.Answer(200, f"standin:{route.name}", "c", False) for route in others}
        good |= {
            self.module.GATEWAY_PORT: self.module.Answer(200, "gateway ok", "c", True),
            down.port: self.module.Answer(502, stopped_text(down.name), "c", True),
        }
        for label, changed, failed in (
            ("all as they must be", {}, []),
            ("a foreign error", {down.port: self.module.Answer(502, f"Gateway error 502 of a page behind {down.name} here", "c", True)}, [down.port]),
            ("an error of the service itself", {down.port: self.module.Answer(502, stopped_text(down.name), "c", False)}, [down.port]),
            ("a proxied gateway body", {self.module.GATEWAY_PORT: self.module.Answer(200, "gateway ok", "c", False)}, [self.module.GATEWAY_PORT]),
        ):
            answers, record = good | changed, Record(feature="x", slug="x", rerun="x")
            with (
                self.subTest(label),
                mock.patch.object(self.module, "try_get", lambda _address, port, _name, _path, answers=answers, *, verify: answers[port]),
            ):
                self.module.forwarding_cases(SimpleNamespace(record=record), routes, published, down)
                ports = [*(route.port for route in routes), self.module.GATEWAY_PORT]
                self.assertEqual(failed, [port for port, item in zip(ports, record.observations, strict=True) if not item.passed])

    def test_only_an_answer_with_caddy_s_server_header_and_no_via_header_is_caddy_s_own(self) -> None:
        for lines, own in (
            (["Server: Caddy"], True),
            (["Via: 1.1 Caddy"], False),
            (["Server: Caddy", "Via: 1.1 Caddy"], False),
            (["Server: synthetic"], False),
            (["Server: Caddy", "Server: synthetic"], False),
            ([], False),
        ):
            reply = "\r\n".join(["HTTP/1.1 502 Bad Gateway", *lines, "Content-Length: 4", "Connection: close", "", "text"]).encode()
            here, there = socket.socketpair()
            with self.subTest(lines=lines), here, there:
                there.sendall(reply)
                there.shutdown(socket.SHUT_WR)
                raw, link = mock.MagicMock(), mock.MagicMock()
                link.makefile = here.makefile
                link.getpeercert.return_value = b"synthetic"
                context = mock.MagicMock()
                context.wrap_socket.return_value.__enter__.return_value = link
                with (
                    mock.patch.object(self.module.socket, "create_connection", return_value=raw),
                    mock.patch.object(self.module.ssl, "create_default_context", return_value=context),
                ):
                    answer = self.module.https_get("192.0.2.1", 9440, "name", "/", verify=True)
                self.assertEqual((502, "text", own), (answer.status, answer.body, answer.own))


if __name__ == "__main__":
    unittest.main()
