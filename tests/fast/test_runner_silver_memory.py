"""The memory preflight of the Silver signal runners: the Docker daemon holds the memory limits of the services that the run starts plus the host reserve of
``compose/limits.yml``, never twice the limits.

The runners are Git-ignored, so each case skips a runner that is not here. Docker is a stand-in: nothing runs.

Failure modes covered here:

- A preflight asked the daemon for twice the limits, so it refused a computer that holds what the run starts and the reserve.
- A preflight passed a daemon that holds less than the limits and the reserve.
- A ``docker info`` that failed, or that answered no whole number, passed the check or stopped the run with an error instead of a failing check.
- A preflight of a runner with a host mode left the reserve out of the shared rule, or its text still said twice the limits.
"""

from __future__ import annotations

import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.stack.limits import load_limits
from tests.fast import run_minimal
from tests.fast.runner_import import import_runner

MIB = 1024 * 1024
RESERVE = load_limits().host_reserve_mib * MIB
NOWHERE = Path("/nonexistent")


def limits_of(module: ModuleType) -> int:
    services = load_limits().services
    return sum(services[name].memory_limit_mib for name in ("postgres", "nessie", *module.service_names(module.SPARK_JOBS))) * MIB


def preflight_case(record: Any) -> Any:
    """The one observation of the memory preflight."""
    (found,) = [item for item in record.observations if item.case == "preflight"]
    return found


class OwnRule(unittest.TestCase):
    """The runners whose preflight judges the daemon's memory itself."""

    def judged(self, name: str, code: int, out: str) -> bool:
        module = import_runner(name)
        answer = SimpleNamespace(returncode=code, stdout=out, stderr="")
        with mock.patch.object(module, "run_command", lambda *_, **__: answer):
            record: Any = run_minimal.MinimalRecord(feature="test", slug=name, rerun="none", sources=(Path(str(module.__file__)),))
            module.preflight(record, *((NOWHERE,) if name == "signal_profile" else (NOWHERE, NOWHERE)))
        passed: bool = preflight_case(record).passed
        self.assertNotIn("twice", preflight_case(record).expected)
        self.assertIn("plus the host reserve", preflight_case(record).expected)
        return passed

    def test_the_daemon_needs_the_limits_and_the_host_reserve_and_not_one_byte_less(self) -> None:
        for name in ("signal_profile", "silver_cases"):
            wanted = limits_of(import_runner(name)) + RESERVE
            self.assertLess(wanted, 2 * limits_of(import_runner(name)), "the case no longer tells the two rules apart")
            for total, passes in ((wanted, True), (wanted - 1, False)):
                with self.subTest(runner=name, passes=passes):
                    self.assertIs(passes, self.judged(name, 0, f"{total}\n"))

    def test_a_docker_info_that_failed_or_answered_no_whole_number_fails_the_check(self) -> None:
        large = str(1 << 50)
        for name in ("signal_profile", "silver_cases"):
            for label, code, out in (("a failure", 1, large), ("no answer", 0, ""), ("a text", 0, "lots\n"), ("a negative number", 0, "-1\n")):
                with self.subTest(runner=name, answer=label):
                    self.assertFalse(self.judged(name, code, out))


class GoldOwnRule(unittest.TestCase):
    """The Gold run judges the daemon's memory for the services that it starts, the Gold job's too, which no preflight that it shares counts."""

    def judged(self, code: int, out: str) -> bool:
        module = import_runner("gold_dimensions")
        record = run_minimal.MinimalRecord(feature="test", slug="gold_dimensions", rerun="none", sources=(Path(str(module.__file__)),))
        passed: bool = module.memory_check(record, SimpleNamespace(run=lambda *_, **__: (code, out, "")))
        self.assertIs(passed, preflight_case(record).passed)
        self.assertIn("plus the host reserve", preflight_case(record).expected)
        return passed

    def test_the_daemon_needs_the_limits_of_the_gold_run_s_services_and_the_host_reserve_and_not_one_byte_less(self) -> None:
        wanted = limits_of(import_runner("gold_dimensions")) + RESERVE
        self.assertLess(limits_of(import_runner("silver_cases")) + RESERVE, wanted, "the case no longer tells the Gold services apart")
        for total, passes in ((wanted, True), (wanted - 1, False), (limits_of(import_runner("silver_cases")) + RESERVE, False)):
            with self.subTest(total=total, passes=passes):
                self.assertIs(passes, self.judged(0, f"{total}\n"))

    def test_a_docker_info_that_failed_or_answered_no_whole_number_fails_the_check(self) -> None:
        for label, code, out in (("a failure", 1, str(1 << 50)), ("no answer", 0, ""), ("a text", 0, "lots\n"), ("a negative number", 0, "-1\n")):
            with self.subTest(answer=label):
                self.assertFalse(self.judged(code, out))


class SharedRule(unittest.TestCase):
    """The runners with a host mode judge the memory by ``host_mode.memory_problem``: each gives it what the run starts and the host reserve."""

    def asked(self, name: str, code: int, out: str, problem: str | None) -> tuple[list[tuple[Any, ...]], Any, Any]:
        module = import_runner(name)
        record: Any = run_minimal.MinimalRecord(feature="test", slug=name, rerun="none", sources=(Path(str(module.__file__)),))
        calls: list[tuple[Any, ...]] = []

        def judge(*given: Any) -> str | None:
            calls.append(given)
            return problem

        stack = SimpleNamespace(run=lambda *_, **__: (code, out, ""))
        with mock.patch.object(module.host_mode, "memory_problem", judge):
            if name == "silver_signals":
                module.preflight(record, NOWHERE, NOWHERE, [], stack)
            else:
                with mock.patch.object(module, "read_candidates", lambda _: []):
                    module.preflight(record, NOWHERE, NOWHERE, stack)
        return calls, preflight_case(record), module

    def test_each_gives_the_shared_rule_the_daemon_s_total_the_limits_and_the_host_reserve(self) -> None:
        for name in ("silver_signals", "silver_hypotension"):
            for problem in (None, "daemon_memory"):
                with self.subTest(runner=name, problem=problem):
                    calls, observed, module = self.asked(name, 0, "123456\n", problem)
                    needed, reserve = module.memory_need()
                    self.assertEqual(RESERVE, reserve)
                    self.assertEqual([(123456, None, needed, False, RESERVE)], calls)
                    self.assertIs(problem is None, observed.passed)
                    self.assertNotIn("twice", observed.expected)
                    self.assertIn("plus the host reserve", observed.expected)

    def test_a_docker_info_that_failed_or_answered_no_whole_number_gives_the_shared_rule_no_memory(self) -> None:
        for name in ("silver_signals", "silver_hypotension"):
            for label, code, out in (("a failure", 1, "123456"), ("no answer", 0, ""), ("a text", 0, "lots\n"), ("a negative number", 0, "-1\n")):
                with self.subTest(runner=name, answer=label):
                    calls, _, _ = self.asked(name, code, out, "daemon_memory")
                    self.assertEqual([0], [given[0] for given in calls])


if __name__ == "__main__":
    unittest.main()
