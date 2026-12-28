"""The Caddy runner's local memory preflight asks the Docker daemon for the Caddy limit plus the host reserve (owner, Nov 29 2026).

The runner stays untracked, so each test skips when it is not on this machine. No Docker runs here.

Failure modes covered here, each with a passing control:

- The check asks for twice the limit, so a daemon that holds twice the limit and not the host reserve passes.
- ``docker info`` fails, prints nothing or prints no whole number, and the check passes.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.process import CompletedProcess
from scripts.stack.limits import load_limits
from tests.e2e.run_record import Record
from tests.fast import run_registry
from tests.fast.gate_stand_in import bare
from tests.fast.runner_import import ABSENT, import_runner, present

RUN = "0a1b2c3d"


class SetupReached(Exception):
    """The run went past its preflight."""


@unittest.skipUnless(present("stack_caddy"), ABSENT)
class MemoryPreflight(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_caddy")
        limits = load_limits()
        self.limit = limits.services["caddy"].memory_limit_mib * 2**20
        self.needed = self.limit + limits.host_reserve_mib * 2**20

    def preflight(self, code: int, printed: str, errors: str = "") -> tuple[list[bool], bool]:
        """Whether each preflight observation passed, and whether the run went on to its setup, with ``docker info`` as given."""

        def docker(program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
            if (program, args[:2]) == ("docker", ["image", "inspect"]):
                return CompletedProcess([program, *args], 0, "sha256:" + "c3" * 32 + "\n", "")
            if (program, args[0]) != ("docker", "info"):
                raise AssertionError("the preflight runs docker info and reads the pinned image only")
            return CompletedProcess([program, *args], code, printed, errors)

        record = Record(feature="fast test", slug="fast_test", rerun="none")
        reached = False

        def scratch(*_: object, **__: object) -> None:
            raise SetupReached

        with (
            mock.patch.object(self.runner, "run_command", bare(docker)),
            mock.patch.object(self.runner.run_minimal, "new_names", return_value=True),
            mock.patch.object(self.runner.run_registry, "scratch_folder", scratch),
        ):
            try:
                # The preflight's read goes through the Docker step gate, which takes the run record (rule G1).
                folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_memory_")))
                self.runner.run_local(SimpleNamespace(record=record, token=RUN, registry=run_registry.Registry(folder, RUN)))
            except SetupReached:
                reached = True
        return [item.passed for item in record.observations if item.case == "preflight"], reached

    def test_control_a_daemon_that_holds_the_limit_and_the_host_reserve_passes(self) -> None:
        self.assertEqual(([True], True), self.preflight(0, f"{self.needed}\n"))

    def test_a_daemon_one_byte_short_of_the_limit_and_the_host_reserve_fails(self) -> None:
        self.assertLess(2 * self.limit, self.needed - 1, "twice the limit alone is not enough")
        for total in (2 * self.limit, self.needed - 1):
            with self.subTest(total=total):
                self.assertEqual(([False], False), self.preflight(0, f"{total}\n"))

    def test_a_docker_info_that_fails_or_cannot_be_read_fails(self) -> None:
        for label, code, printed in (
            ("a failed command that prints enough", 1, f"{self.needed}\n"),
            ("nothing", 0, ""),
            ("a message", 0, "Cannot connect to the Docker daemon\n"),
            ("a number with a unit", 0, f"{self.needed}B\n"),
            ("two numbers", 0, f"{self.needed}\n{self.needed}\n"),
        ):
            with self.subTest(label):
                self.assertEqual(([False], False), self.preflight(code, printed))

    def test_a_number_that_is_cut_or_beside_standard_error_is_not_credited(self) -> None:
        """The preflight took the stripped output (rule E9.9): a number with no line break is a cut reply, and a number beside a word on standard error is no
        whole reply of the probe (exit 0, one whole number line, empty standard error)."""
        for label, printed, errors in (
            ("a cut number", f"{self.needed}", ""),
            ("a number beside a warning", f"{self.needed}\n", "WARNING: a synthetic notice\n"),
            ("a number with a leading space", f" {self.needed}\n", ""),
            ("a number with a carriage return", f"{self.needed}\r\n", ""),
        ):
            with self.subTest(label):
                self.assertEqual(([False], False), self.preflight(0, printed, errors))


if __name__ == "__main__":
    unittest.main()
