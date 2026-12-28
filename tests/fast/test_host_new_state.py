"""``host up --new-state`` marks the run for an environment that has no state file yet, and nothing else asks for it.

The flag is typed on the one command, like the AIStor repair: ``make`` never passes it, because a new environment is a rare act of the owner and a state
file that is lost must never look like one.
"""

from __future__ import annotations

import contextlib
import io
import sys
import unittest
from pathlib import Path
from unittest import mock

from scripts.infra import host, state_bootstrap

CONFIGURATION = {"ENVIRONMENT": "dev", "AWS_REGION": "us-west-2", "AWS_PROFILE": "example_project_dev"}


class NewStateFlagTest(unittest.TestCase):
    def run_main(self, *arguments: str) -> tuple[int, mock.Mock]:
        called = mock.Mock(return_value=0)
        with (
            mock.patch.object(sys, "argv", ["host", *arguments]),
            mock.patch.object(host, "load_configuration", return_value=CONFIGURATION),
            mock.patch.object(host, "Aws"),
            mock.patch.object(host, "host_up", called),
            mock.patch.object(host, "host_stop", called),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            return host.main(), called

    def test_up_passes_the_flag_to_the_host_up_step(self) -> None:
        code, called = self.run_main("up", "--new-state")
        self.assertEqual(0, code)
        self.assertTrue(called.call_args.kwargs["new_state"])

    def test_up_without_the_flag_asks_for_no_new_state(self) -> None:
        _, called = self.run_main("up")
        self.assertFalse(called.call_args.kwargs["new_state"])

    def test_the_flag_belongs_to_up_alone(self) -> None:
        code, called = self.run_main("stop", "--new-state")
        self.assertEqual(2, code)
        called.assert_not_called()

    def test_make_never_passes_the_flag(self) -> None:
        text = (Path(__file__).resolve().parents[2] / "Makefile").read_text()
        self.assertNotIn("new-state", text)
        self.assertNotIn("NEW_STATE", text)

    def test_the_host_up_step_hands_the_flag_to_the_state_bootstrap_by_keyword_beside_the_backend_and_the_host(self) -> None:
        create = mock.Mock(return_value=1)
        with (
            mock.patch.object(state_bootstrap, "create", create),
            mock.patch.object(host, "registry_user"),
            self.assertRaises(host.FixedHostError),
        ):
            host.host_up(mock.Mock(), CONFIGURATION, Path("absent_binding.json"), "", new_state=True)
        self.assertEqual(("environment", True), create.call_args.args[3:])
        self.assertTrue(create.call_args.kwargs["new_state"])


if __name__ == "__main__":
    unittest.main()
