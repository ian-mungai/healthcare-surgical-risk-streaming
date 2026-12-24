"""The Caddy runner's control of its route list takes the expected interfaces from the tracked routes file. A route added there needs one edit of the runner:
its health path and the documented status of that path in the status table (``HEALTH_STATUSES``).

The runner stays untracked, so each test skips where it is absent. No Docker runs here.

Failure modes covered here:

- The expected list is typed in the runner, so a route that the tracked file gains (the AIStor route of slice 3) fails the control "tracked list" on a live
  run, and a route that the runner lists and the file lost passes.
- A running route answers 404 on a wrong health path, 406 or a redirect, and the check takes it because the status is below 500.
- A route is given another health path, which answers 200 on a page of the tool that proves nothing, and no one looks its status up.
"""

from __future__ import annotations

import dataclasses
import unittest
from pathlib import Path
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
            return module.Answer(200, "gateway ok", "c") if port == module.GATEWAY_PORT else module.Answer(status, "", "c")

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


if __name__ == "__main__":
    unittest.main()
