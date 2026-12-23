"""The Caddy runner's control of its route list takes the expected interfaces from the tracked routes file, so a route added there needs no second edit.

The runner stays untracked, so each test skips where it is absent. No Docker runs here.

Failure modes covered here:

- The expected list is typed in the runner, so a route that the tracked file gains (the AIStor route of slice 3) fails the control "tracked list" on a live
  run, and a route that the runner lists and the file lost passes.
"""

from __future__ import annotations

import unittest
from pathlib import Path

from scripts.stack.caddy import load_routes, parse_routes
from tests.fast.test_runner_stdout_alone import runner

ROUTES_FILE = Path(__file__).resolve().parents[2] / "compose" / "caddy" / "routes.txt"
EXTRA = "extra         9459        127.0.0.1:9100   /health\n"


class TrackedRoutes(unittest.TestCase):
    def test_the_routes_of_the_tracked_file_are_the_expected_list_and_hold_the_aistor_route(self) -> None:
        module = runner("stack_caddy")
        routes = load_routes()
        self.assertIn("aistor", [route.name for route in routes])
        self.assertTrue(module.tracked_routes_listed(routes, ROUTES_FILE.read_text()))

    def test_a_route_that_the_file_gains_needs_no_edit_of_the_runner(self) -> None:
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


if __name__ == "__main__":
    unittest.main()
