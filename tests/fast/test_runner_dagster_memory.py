"""The memory preflight of the two Dagster runners that start a local project: the Docker daemon holds the memory limits of the services that the run starts
plus the host reserve of ``compose/limits.yml``, the memory rule of every runner (owner, Nov 29 2026).

The runners stay untracked, so each test skips when it is not on this machine. Docker is a stand-in.

Failure modes covered here:

- The preflight asks twice the limits: it refuses a daemon that holds the limits plus the reserve, or passes one that does not.
- ``docker info`` fails, or prints no number, and the preflight passes.
- The listing of the memory that other containers use fails, and the preflight counts nothing as used and passes.
- The heavy figure that the local code location gets is one of an earlier memory layout, not the one of the tracked limits.
- A row of that listing is not a whole usage and limit, such as ``0B`` alone, and the preflight counts it and passes.
"""

from __future__ import annotations

import dataclasses
import os
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.stack.heavy_inputs import heavy_inputs_document
from scripts.stack.limits import load_limits
from tests.fast import run_minimal, run_registry
from tests.fast.dagster_state_support import launches_bytes
from tests.fast.gate_stand_in import bare
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import ABSENT, import_runner, present

MIB = 1024 * 1024


def required_mib() -> int:
    limits = load_limits()
    started = ("postgres", "dagster_code_location", "dagster_daemon", "dagster_webserver")
    return sum(limits.services[name].memory_limit_mib for name in started) + limits.host_reserve_mib


def docker(info: tuple[int, str], stats: tuple[int, str] = (0, "")) -> Callable[..., Any]:
    def run(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
        code, output = info if arguments[0] == "info" else stats
        return SimpleNamespace(returncode=code, stdout=output, stderr="")

    return run


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class DagsterPreflight(unittest.TestCase):
    def test_the_heavy_figure_of_a_local_run_is_the_one_of_the_tracked_limits_on_the_32_gib_host(self) -> None:
        self.assertEqual(32768 - sum(heavy_inputs_document(load_limits()).values()), import_runner("stack_dagster").HEAVY_MEMORY_MIB)

    def preflight(self, info: tuple[int, str]) -> bool:
        runner: Any = import_runner("stack_dagster")
        minimal = run_minimal.MinimalRecord(feature="fast test", slug="stack_dagster", rerun="none", sources=())
        with mock.patch.object(runner, "run_bytes", launches_bytes(bare(docker(info)))):
            return bool(runner.preflight(minimal, gate_record()))

    def test_the_daemon_holds_the_limits_plus_the_host_reserve_and_no_less(self) -> None:
        self.assertTrue(self.preflight((0, f"{required_mib() * MIB}\n")))
        self.assertFalse(self.preflight((0, f"{required_mib() * MIB - 1}\n")))

    def test_a_daemon_memory_that_cannot_be_read_fails_the_check(self) -> None:
        for what, info in (("a failed docker info", (1, f"{required_mib() * MIB}\n")), ("no number", (0, "unknown\n")), ("nothing", (0, ""))):
            with self.subTest(what):
                self.assertFalse(self.preflight(info))

    def test_the_number_is_read_from_the_bytes_that_docker_wrote_and_no_line_break_is_translated(self) -> None:
        """Round 4: the preflight launched ``docker info`` with the launcher's default form, which converts every line ending, so a bare carriage return or a
        carriage return with a line feed after the number was the one line break of a whole number line. A stand-in ``docker`` (a program on the path, which
        writes the bytes below) is launched for real, and the number counts only with its own line feed."""
        runner: Any = import_runner("stack_dagster")
        enough = str(required_mib() * MIB)
        for label, written, passes in (
            ("the number and its line feed", f"{enough}\\n", True),
            ("a bare carriage return for the line break", f"{enough}\\r", False),
            ("a carriage return and a line feed", f"{enough}\\r\\n", False),
            ("two lines", f"{enough}\\n{enough}\\n", False),
        ):
            with self.subTest(label), tempfile.TemporaryDirectory() as folder:
                program = Path(folder) / "docker"
                program.write_text(f"#!/bin/sh\nprintf '{written}'\n")
                program.chmod(0o755)
                minimal = run_minimal.MinimalRecord(feature="fast test", slug="stack_dagster", rerun="none", sources=())
                # The path of the run's context, which the Docker step gate gives each command.
                context = dataclasses.replace(run_registry.CONTEXT, path=f"{folder}{os.pathsep}{os.environ['PATH']}")
                with mock.patch.object(run_registry, "CONTEXT", context):
                    self.assertEqual(passes, bool(runner.preflight(minimal, gate_record())))


@unittest.skipUnless(present("stack_jobs_records"), ABSENT)
class JobsRecordsPreflight(unittest.TestCase):
    def preflight(self, info: tuple[int, str], stats: tuple[int, str] = (0, "")) -> bool:
        runner: Any = import_runner("stack_jobs_records")
        minimal = run_minimal.MinimalRecord(feature="fast test", slug="stack_jobs_records", rerun="none", sources=())
        with mock.patch.object(import_runner("stack_dagster"), "run_bytes", launches_bytes(bare(docker(info, stats)))):
            return bool(runner.preflight(minimal, runner.Local(Path(), Path(), "synthetic", gate_record())))

    def test_the_memory_that_other_containers_leave_holds_the_limits_plus_the_host_reserve_and_no_less(self) -> None:
        total = (required_mib() + 100) * MIB
        self.assertTrue(self.preflight((0, f"{total}\n"), (0, "100MiB / 2GiB\n")))
        self.assertFalse(self.preflight((0, f"{total}\n"), (0, "101MiB / 2GiB\n")))

    def test_a_daemon_memory_that_cannot_be_read_fails_the_check(self) -> None:
        total = f"{(required_mib() + 100) * MIB * 4}\n"
        cases = (
            ("a failed docker info", (1, total), (0, "")),
            ("no number", (0, "unknown\n"), (0, "")),
            ("nothing", (0, ""), (0, "")),
            ("a failed listing of the memory in use", (0, total), (1, "")),
        )
        for what, info, stats in cases:
            with self.subTest(what):
                self.assertFalse(self.preflight(info, stats))

    def test_each_row_of_the_memory_in_use_has_to_be_a_whole_usage_and_limit(self) -> None:
        total = f"{required_mib() * MIB}\n"
        self.assertTrue(self.preflight((0, total), (0, "0B / 0B\n0B / 15.6GiB\n")), "whole rows at the exact threshold")
        rows = ("0B", "0B /", "/ 2GiB", "0B / 2GB", "0B / 2GiB / 1GiB", "0B / --", "-- / --", "0B 2GiB", "0B / 2GiB extra", "0 / 2GiB", "..B / 2GiB")
        for row in rows:
            with self.subTest(row=row):
                self.assertFalse(self.preflight((0, total), (0, f"0B / 2GiB\n{row}\n")))


if __name__ == "__main__":
    unittest.main()
